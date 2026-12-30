//! Coordinates automatic rollout migration with interactive thread loads.
//!
//! App-server startup enables migration without inventorying rollout files. A request that loads
//! one Legacy or `RolloutReference`-backed Paginated thread migrates that thread and waits for the
//! shared attempt. A metadata-only read of a verified Paginated fork root may defer inspection of
//! inherited history until a history-bearing request. Native thread loads, list operations, and
//! search operations do not start unrelated migration work.
//!
//! The older creation-ordered Legacy cursor remains below for compatibility with the explicit
//! startup migration entry point and its persisted skip fingerprints. Automatic native
//! `history_base` conversion does not trust that cursor because it may predate Paginated reference
//! conversion.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;

use chrono::NaiveDateTime;
use codex_protocol::ThreadId;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::StateDbHandle;
use codex_state::RolloutMigrationCursor;
use codex_state::RolloutMigrationSkippedRollout;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;
use tokio::sync::Notify;
use tokio::sync::watch;
use tracing::warn;

use super::LocalThreadStore;
use super::RolloutMigrationMode;
use super::RolloutMigrationOptions;
use super::RolloutMigrationReport;
use super::RolloutMigrationStatus;
use super::dependencies::MigrationAdmission;
use super::dependencies::discover_dependencies;
use super::find_all_rollout_paths;
use super::lineage::LineageInspectionCache;
use super::lineage::contains_convertible_rollout_reference_with_cache;
use super::lineage::has_leading_filtered_rollout_reference;
use super::migration_error;
use super::publish::migration_journal_path;
use super::publish::pending_migration_thread_ids;
use super::telemetry::RolloutMigrationTrigger;
use crate::ReadThreadParams;
use crate::StoredThread;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;
use crate::local::live_writer;
use crate::local::thread_rollout_resolver;

const LEGACY_TO_PAGINATED_MIGRATION_ID: &str = "legacy_to_paginated_v1";
const NATIVE_HISTORY_BASE_MIGRATION_ID: &str = "native_history_base_v2_mixed_rollback";
const EMPTY_SKIP_REASON: &str = "empty";
const FAILED_SKIP_REASON: &str = "failed";
const BUSY_SKIP_REASON: &str = "busy";
const MALFORMED_SESSION_META_SKIP_REASON: &str = "malformed_session_meta";
const NATIVE_OR_COMPATIBLE_REASON: &str = "native_or_compatible";
const CURSOR_LOOKBACK_SECONDS: i64 = 48 * 60 * 60;
const MAINTENANCE_RETRY_DELAY: Duration = Duration::from_secs(1);

#[path = "recent_failures.rs"]
mod recent_failures;

/// Bounds migration workers and joins concurrent loads of the same thread.
#[derive(Default)]
pub(crate) struct StartupMigrationCoordinator {
    enabled: AtomicBool,
    state: Mutex<CoordinatorState>,
    ready: Notify,
    #[cfg(test)]
    processed: Mutex<Vec<ThreadId>>,
    /// Tests pause after durable journal creation without holding a coordinator mutex.
    #[cfg(test)]
    pub(super) journal_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
    #[cfg(test)]
    metadata_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
    #[cfg(test)]
    pub(super) prepublication_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
    #[cfg(test)]
    native_scan_reservation_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
    #[cfg(test)]
    native_scan_prepared_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
    #[cfg(test)]
    native_scan_publish_barriers: Mutex<HashMap<ThreadId, Arc<tokio::sync::Barrier>>>,
}

#[derive(Default)]
struct CoordinatorState {
    workers: usize,
    /// Retain compression priority even while every conflicting attempt is waiting to retry.
    foreground: Option<Arc<codex_rollout::RolloutMaintenanceIntentGuard>>,
    priority: VecDeque<ThreadId>,
    entries: HashMap<ThreadId, MigrationEntry>,
    recent_failures: recent_failures::RecentFailures,
}

struct MigrationEntry {
    path: PathBuf,
    rollout_id: codex_protocol::RolloutId,
    source_fingerprint: RolloutFingerprint,
    modified_at: SystemTime,
    status: MigrationEntryStatus,
    completion: watch::Sender<MigrationCompletion>,
    admission: MigrationAdmission,
    not_before: tokio::time::Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MigrationEntryStatus {
    Pending,
    Running,
    Complete,
}

#[derive(Clone, Debug)]
enum MigrationCompletion {
    Pending,
    Complete(Result<(), String>),
}

struct MigrationWork {
    thread_id: ThreadId,
    path: PathBuf,
    rollout_id: codex_protocol::RolloutId,
    source_fingerprint: RolloutFingerprint,
    admission: MigrationAdmission,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct RolloutFingerprint {
    size_bytes: i64,
    modified_at_ns: i64,
}

enum StartupInspection {
    Paginated,
    Compatible,
    Legacy,
    NeedsMigration,
    ReferenceBacked,
    Skipped,
    Unresolved,
}

pub(super) fn start_automatic_rollout_migration(store: LocalThreadStore) {
    store
        .rollout_migration_coordinator
        .enabled
        .store(true, Ordering::Release);
}

pub(super) fn automatic_migration_enabled(store: &LocalThreadStore) -> bool {
    store
        .rollout_migration_coordinator
        .enabled
        .load(Ordering::Acquire)
}

#[cfg(test)]
pub(in crate::local) async fn pause_paginated_fork_metadata_read(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Arc<tokio::sync::Barrier> {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    store
        .rollout_migration_coordinator
        .metadata_barriers
        .lock()
        .await
        .insert(thread_id, barrier.clone());
    barrier
}

/// Pauses before expanding a native scan's root reservation to every discovered source.
#[cfg(test)]
pub(in crate::local) async fn pause_native_scan_reservation(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Arc<tokio::sync::Barrier> {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    store
        .rollout_migration_coordinator
        .native_scan_reservation_barriers
        .lock()
        .await
        .insert(thread_id, barrier.clone());
    barrier
}

/// Pauses with the complete source reservation before the native decision.
#[cfg(test)]
pub(in crate::local) async fn pause_prepared_native_scan(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Arc<tokio::sync::Barrier> {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    store
        .rollout_migration_coordinator
        .native_scan_prepared_barriers
        .lock()
        .await
        .insert(thread_id, barrier.clone());
    barrier
}

/// Pauses after releasing the coordinator mutex while source reservations are still held.
#[cfg(test)]
pub(in crate::local) async fn pause_native_scan_publish(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Arc<tokio::sync::Barrier> {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    store
        .rollout_migration_coordinator
        .native_scan_publish_barriers
        .lock()
        .await
        .insert(thread_id, barrier.clone());
    barrier
}

/// Reads only selected-root metadata without classifying inherited history.
///
/// History-bearing requests still await migration. A journal, changed root or selected path, or
/// an active migration falls back to the normal migration path rather than returning this read.
pub(in crate::local) async fn try_read_paginated_fork_metadata(
    store: &LocalThreadStore,
    params: &ReadThreadParams,
) -> Option<StoredThread> {
    if params.include_history
        || !store
            .rollout_migration_coordinator
            .enabled
            .load(Ordering::Acquire)
        || store
            .rollout_migration_coordinator
            .state
            .lock()
            .await
            .entries
            .contains_key(&params.thread_id)
    {
        return None;
    }
    let resolved =
        thread_rollout_resolver::resolve_current_including_archived(store, params.thread_id)
            .await
            .ok()??;
    let metadata = resolved.authenticated_session_meta.as_ref()?;
    if metadata.id != params.thread_id
        || metadata.history_mode != ThreadHistoryMode::Paginated
        || resolved
            .path
            .extension()
            .and_then(|extension| extension.to_str())
            != Some("jsonl")
        || metadata.history_base.is_none()
        || metadata.forked_from_id.is_none()
        || metadata.attached_thread
        || metadata.subagent_history_start_ordinal.is_some()
    {
        return None;
    }
    // A converter can begin before creating its journal. Reserve both identities until the
    // metadata read finishes, so cross-process migration cannot publish in that interval.
    let _migration_guard = codex_rollout::try_acquire_rollout_migration_dependency_lock(
        &store.config.codex_home,
        &[params.thread_id, resolved.rollout_id],
    )
    .ok()??;
    let ids = [params.thread_id, resolved.rollout_id];
    no_pending_migration_journals(&store.config.codex_home, &ids).await?;
    let identity = crate::local::thread_history::projection_leaf_identity(&resolved.path).await?;
    let head_meta = read_unreferenced_root_head(&resolved.path).await?;
    if head_meta.id != params.thread_id
        || head_meta.history_mode != ThreadHistoryMode::Paginated
        || head_meta.history_base != metadata.history_base
        || head_meta.forked_from_id != metadata.forked_from_id
        || head_meta.attached_thread
        || head_meta.subagent_history_start_ordinal.is_some()
    {
        return None;
    }
    let projection = crate::local::thread_history::projection_state(store, resolved.rollout_id)
        .await
        .ok()??;
    if !projection.lineage_complete
        || tokio::fs::metadata(&resolved.path).await.ok()?.len() != projection.next_byte_offset
    {
        return None;
    }
    let thread = crate::local::read_thread::read_thread(store, params.clone())
        .await
        .ok()?;
    #[cfg(test)]
    {
        let barrier = store
            .rollout_migration_coordinator
            .metadata_barriers
            .lock()
            .await
            .remove(&params.thread_id);
        if let Some(barrier) = barrier {
            barrier.wait().await;
            barrier.wait().await;
        }
    }
    if thread.thread_id != params.thread_id
        || thread.history_mode != ThreadHistoryMode::Paginated
        || !codex_rollout::rollout_paths_match(thread.rollout_path.as_deref()?, &resolved.path)
            .await
        || crate::local::thread_history::projection_leaf_identity(&resolved.path)
            .await
            .as_ref()
            != Some(&identity)
        || store
            .rollout_migration_coordinator
            .state
            .lock()
            .await
            .entries
            .contains_key(&params.thread_id)
    {
        return None;
    }
    no_pending_migration_journals(&store.config.codex_home, &ids).await?;
    let current =
        thread_rollout_resolver::resolve_current_including_archived(store, params.thread_id)
            .await
            .ok()??;
    if current.rollout_id != resolved.rollout_id || current.path != resolved.path {
        return None;
    }
    let current_projection =
        crate::local::thread_history::projection_state(store, resolved.rollout_id)
            .await
            .ok()??;
    if !current_projection.lineage_complete
        || current_projection.next_byte_offset != projection.next_byte_offset
        || current_projection.next_ordinal != projection.next_ordinal
        || crate::local::thread_history::projection_leaf_identity(&resolved.path)
            .await
            .as_ref()
            != Some(&identity)
    {
        return None;
    }
    no_pending_migration_journals(&store.config.codex_home, &ids).await?;
    Some(thread)
}

/// Reads the complete first local record so an ordinal-less reference cannot appear native.
async fn read_unreferenced_root_head(path: &Path) -> Option<codex_protocol::protocol::SessionMeta> {
    let file = tokio::fs::File::open(path).await.ok()?;
    let mut reader = tokio::io::BufReader::new(file);
    let mut first = Vec::new();
    (&mut reader)
        .take(64 * 1024)
        .read_until(b'\n', &mut first)
        .await
        .ok()?;
    if first.last() != Some(&b'\n') {
        return None;
    }
    let first = codex_rollout::RolloutRecorder::parse_rollout_line_bytes(&first).ok()??;
    let codex_rollout::RolloutItem::SessionMeta(head) = first.item else {
        return None;
    };
    let mut local = Vec::new();
    let count = (&mut reader)
        .take(crate::local::model_context::MAX_INTERACTIVE_MODEL_CONTEXT_SCAN_BYTES)
        .read_until(b'\n', &mut local)
        .await
        .ok()?;
    if count != 0 {
        if local.last() != Some(&b'\n') {
            return None;
        }
        let line = codex_rollout::RolloutRecorder::parse_rollout_line_bytes(&local).ok()??;
        if matches!(
            line.item,
            codex_rollout::RolloutItem::RolloutReference(_)
                | codex_rollout::RolloutItem::SessionMeta(_)
        ) {
            return None;
        }
    }
    Some(head.meta)
}

async fn no_pending_migration_journals(home: &Path, ids: &[ThreadId]) -> Option<()> {
    for id in ids {
        if tokio::fs::try_exists(migration_journal_path(home, *id))
            .await
            .ok()?
        {
            return None;
        }
    }
    Some(())
}

/// Holds migration admission while a newly prepared source scan is checked for a native read.
struct PreparedNativeLineage {
    _guard: codex_rollout::RolloutMaintenanceJobGuard,
    /// Waiters may use the cutoffs only after successful publication.
    index: Option<tokio::sync::OwnedMutexGuard<crate::local::PageIndexSlot>>,
    scan: crate::local::thread_history::PreparedNativeLineageScan,
    ids: Vec<ThreadId>,
    rollout_id: ThreadId,
    path: PathBuf,
}

enum NativeHistoryPreparation {
    Ready(PreparedNativeLineage),
    Pending(Vec<ThreadId>),
    Failed(ThreadStoreError),
}

/// Shares a page's verified predecessor scan with the migration decision.
async fn prepare_native_history_page(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Option<NativeHistoryPreparation> {
    if !store
        .rollout_migration_coordinator
        .enabled
        .load(Ordering::Acquire)
        || live_writer::rollout_path(store, thread_id).await.is_ok()
        || store
            .rollout_migration_coordinator
            .state
            .lock()
            .await
            .entries
            .contains_key(&thread_id)
    {
        return None;
    }
    let resolved = thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
        .await
        .ok()??;
    let metadata = resolved.authenticated_session_meta.as_ref()?;
    if metadata.id != thread_id
        || metadata.history_mode != ThreadHistoryMode::Paginated
        || metadata.history_base.is_none()
        || metadata.attached_thread
        || metadata.subagent_history_start_ordinal.is_some()
        || resolved.path.extension().and_then(|value| value.to_str()) != Some("jsonl")
    {
        return None;
    }
    let single_owner_miss = metadata.forked_from_id.is_none();
    // Acquire before reserving any migrations. Otherwise a competing reader
    // can miss the reservation and repeat the full lineage resolution.
    let index = if single_owner_miss {
        let guard = store.page_index_build(thread_id).await.lock_owned().await;
        if live_writer::rollout_path(store, thread_id).await.is_ok()
            || store
                .rollout_migration_coordinator
                .state
                .lock()
                .await
                .entries
                .contains_key(&thread_id)
        {
            return None;
        }
        let current = thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
            .await
            .ok()??;
        if current.path != resolved.path || current.rollout_id != resolved.rollout_id {
            return None;
        }
        Some(guard)
    } else {
        None
    };
    // Do not parse a potentially large first local record just to republish an
    // existing scan. The ordinary decision rechecks the certificate or scan.
    if single_owner_miss
        && (crate::local::thread_history::has_complete_root_projection_for_resolved(
            store,
            thread_id,
            resolved.clone(),
        )
        .await
        .ok()?
            || crate::local::thread_history::has_current_cached_native_lineage(
                store,
                thread_id,
                resolved.rollout_id,
                &resolved.path,
            )
            .await)
    {
        return None;
    }
    // A converter may have reserved the root without having created its journal yet.
    let ids = [thread_id, resolved.rollout_id];
    let root_guard = codex_rollout::try_acquire_rollout_migration_dependency_lock(
        &store.config.codex_home,
        &ids,
    )
    .ok()??;
    no_pending_migration_journals(&store.config.codex_home, &ids).await?;
    let identity = crate::local::thread_history::projection_leaf_identity(&resolved.path).await?;
    let head = read_unreferenced_root_head(&resolved.path).await?;
    if head.id != thread_id
        || head.history_mode != ThreadHistoryMode::Paginated
        || head.history_base != metadata.history_base
        || head.forked_from_id != metadata.forked_from_id
        || head.attached_thread
        || head.subagent_history_start_ordinal.is_some()
    {
        return None;
    }
    let projection = crate::local::thread_history::projection_state(store, resolved.rollout_id)
        .await
        .ok()??;
    if !projection.lineage_complete
        || tokio::fs::metadata(&resolved.path).await.ok()?.len() != projection.next_byte_offset
    {
        return None;
    }
    let scan = crate::local::thread_history::prepare_native_lineage_scan(
        store,
        thread_id,
        resolved.rollout_id,
        &resolved.path,
        single_owner_miss,
    )
    .await?;
    // Reserve every discovered owner and physical rollout before relying on the scan. A converter
    // can win while the reservation expands, so revalidate the complete scan after acquiring it.
    drop(root_guard);
    #[cfg(test)]
    {
        let barrier = store
            .rollout_migration_coordinator
            .native_scan_reservation_barriers
            .lock()
            .await
            .remove(&thread_id);
        if let Some(barrier) = barrier {
            barrier.wait().await;
            barrier.wait().await;
        }
    }
    let ids = scan.ids.clone();
    let guard = codex_rollout::try_acquire_rollout_migration_dependency_lock(
        &store.config.codex_home,
        &ids,
    )
    .ok()??;
    match super::archive_gate::pending_for_history(store, thread_id, &scan.paths).await {
        Ok(pending) if !pending.is_empty() => {
            return Some(NativeHistoryPreparation::Pending(pending));
        }
        Err(error) => return Some(NativeHistoryPreparation::Failed(error)),
        Ok(_) => {}
    }
    if !crate::local::thread_history::prepared_native_lineage_is_current(
        store,
        thread_id,
        resolved.rollout_id,
        &resolved.path,
        &scan,
    )
    .await
    {
        return None;
    }
    let current = thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
        .await
        .ok()??;
    let current_projection =
        crate::local::thread_history::projection_state(store, resolved.rollout_id)
            .await
            .ok()??;
    if current.path != resolved.path
        || current.rollout_id != resolved.rollout_id
        || crate::local::thread_history::projection_leaf_identity(&resolved.path)
            .await
            .as_ref()
            != Some(&identity)
        || !current_projection.lineage_complete
        || current_projection.next_byte_offset != projection.next_byte_offset
        || current_projection.next_ordinal != projection.next_ordinal
        || store
            .rollout_migration_coordinator
            .state
            .lock()
            .await
            .entries
            .contains_key(&thread_id)
    {
        return None;
    }
    match super::archive_gate::pending_for_history(store, thread_id, &scan.paths).await {
        Ok(pending) if !pending.is_empty() => {
            return Some(NativeHistoryPreparation::Pending(pending));
        }
        Err(error) => return Some(NativeHistoryPreparation::Failed(error)),
        Ok(_) => {}
    }
    Some(NativeHistoryPreparation::Ready(PreparedNativeLineage {
        _guard: guard,
        index,
        scan,
        ids,
        rollout_id: resolved.rollout_id,
        path: resolved.path,
    }))
}

#[cfg(test)]
pub(in crate::local) async fn can_prepare_native_fork_history(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> bool {
    matches!(
        prepare_native_history_page(store, thread_id).await,
        Some(NativeHistoryPreparation::Ready(_))
    )
}

pub(super) async fn await_thread_migration(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    await_thread_migration_with_prepared(store, thread_id, None).await
}

pub(super) async fn await_thread_migration_for_history_page(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    for _ in 0..4 {
        let prepared = match prepare_native_history_page(store, thread_id).await {
            Some(NativeHistoryPreparation::Ready(prepared)) => Some(prepared),
            Some(NativeHistoryPreparation::Pending(pending)) => {
                recover_history_migrations(store, &pending).await?;
                continue;
            }
            Some(NativeHistoryPreparation::Failed(error)) => return Err(error),
            None => None,
        };
        #[cfg(test)]
        if prepared.is_some() {
            let barrier = store
                .rollout_migration_coordinator
                .native_scan_prepared_barriers
                .lock()
                .await
                .remove(&thread_id);
            if let Some(barrier) = barrier {
                barrier.wait().await;
                barrier.wait().await;
            }
        }
        let pending = if let Some(prepared) = prepared.as_ref() {
            super::archive_gate::pending_for_history(store, thread_id, &prepared.scan.paths).await?
        } else {
            Vec::new()
        };
        if !pending.is_empty() {
            drop(prepared);
            recover_history_migrations(store, &pending).await?;
            continue;
        }
        return await_thread_migration_with_prepared(store, thread_id, prepared).await;
    }
    Err(migration_error(
        "history migration dependencies changed repeatedly",
    ))
}

async fn recover_history_migrations(
    store: &LocalThreadStore,
    pending: &[ThreadId],
) -> ThreadStoreResult<()> {
    for owner in pending {
        let state = store.state_db().await.ok_or_else(|| {
            migration_error("cannot recover a history migration without SQLite metadata")
        })?;
        if state
            .get_thread(*owner)
            .await
            .map_err(migration_error)?
            .is_none()
        {
            return Err(migration_error(format!(
                "pending history migration {owner} has no selected SQLite rollout"
            )));
        }
        await_thread_migration(store, *owner).await?;
        if tokio::fs::try_exists(migration_journal_path(&store.config.codex_home, *owner))
            .await
            .map_err(migration_error)?
        {
            return Err(migration_error(format!(
                "pending history migration {owner} was not recovered"
            )));
        }
    }
    Ok(())
}

async fn await_thread_migration_with_prepared(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    mut prepared: Option<PreparedNativeLineage>,
) -> ThreadStoreResult<()> {
    if live_writer::rollout_path(store, thread_id).await.is_ok() {
        return Ok(());
    }
    let enabled = store
        .rollout_migration_coordinator
        .enabled
        .load(Ordering::Acquire);
    if !enabled {
        return Ok(());
    }

    let existing_receiver = {
        let mut state = store.rollout_migration_coordinator.state.lock().await;
        subscribe_to_existing(&mut state, thread_id)
    };
    let mut receiver = if let Some(receiver) = existing_receiver {
        // The worker must be able to acquire the migration guard we held while indexing.
        drop(prepared.take());
        receiver
    } else {
        if recent_failures::should_defer_retry(store, thread_id).await {
            return Ok(());
        }
        let Some(mut resolved) =
            thread_rollout_resolver::resolve_current_including_archived(store, thread_id).await?
        else {
            return Ok(());
        };
        let journal = migration_journal_path(&store.config.codex_home, thread_id);
        let mut before = rollout_fingerprint(&resolved.path).await?;
        // A complete native root projection already covers its immutable predecessors. Walking
        // those predecessors again made every nonresident page inventory the entire home.
        // Leading RolloutReference roots still require classification and automatic conversion.
        let complete_native_root =
            resolved
                .authenticated_session_meta
                .as_ref()
                .is_some_and(|metadata| {
                    metadata.history_mode == ThreadHistoryMode::Paginated
                        && metadata.history_base.is_some()
                })
                && crate::local::thread_history::has_complete_root_projection_for_resolved(
                    store,
                    thread_id,
                    resolved.clone(),
                )
                .await?;
        let prepared_native_lineage = if let Some(prepared) = prepared.as_ref() {
            super::ensure_no_pending_history_migration(store, thread_id, &prepared.scan.paths)
                .await?;
            prepared.rollout_id == resolved.rollout_id
                && prepared.path == resolved.path
                && prepared.ids == prepared.scan.ids
                && crate::local::thread_history::prepared_native_lineage_is_current(
                    store,
                    thread_id,
                    resolved.rollout_id,
                    &resolved.path,
                    &prepared.scan,
                )
                .await
        } else {
            false
        };
        // The prepared scan is not published until the native decision succeeds. A cached scan
        // still requires the independent SQLite projection check below.
        let cached_native_lineage = !complete_native_root
            && resolved
                .authenticated_session_meta
                .as_ref()
                .is_some_and(|metadata| {
                    metadata.history_mode == ThreadHistoryMode::Paginated
                        && metadata.history_base.is_some()
                        && !metadata.attached_thread
                        && metadata.subagent_history_start_ordinal.is_none()
                })
            && !tokio::fs::try_exists(&journal)
                .await
                .map_err(migration_error)?
            && (prepared_native_lineage
                || (prepared.is_none()
                    && crate::local::thread_history::has_current_cached_native_lineage(
                        store,
                        thread_id,
                        resolved.rollout_id,
                        &resolved.path,
                    )
                    .await));
        let inspection = if complete_native_root || cached_native_lineage {
            Ok(StartupInspection::Paginated)
        } else {
            #[cfg(test)]
            crate::local::thread_history::test_observation::inspected(thread_id);
            inspect_rollout_path(store, &resolved.path).await
        };
        let inspection = match inspection {
            Ok(inspection) => inspection,
            Err(error) => {
                if tokio::fs::try_exists(&journal)
                    .await
                    .map_err(migration_error)?
                {
                    warn!(
                        thread_id = %thread_id,
                        path = %resolved.path.display(),
                        "automatic rollout migration inspection failed with a pending journal; attempting recovery: {error}"
                    );
                    StartupInspection::Unresolved
                } else {
                    warn!(
                        thread_id = %thread_id,
                        path = %resolved.path.display(),
                        "automatic rollout migration inspection failed; using the selected rollout's supported reader: {error}"
                    );
                    return Ok(());
                }
            }
        };
        if matches!(
            inspection,
            StartupInspection::Legacy | StartupInspection::ReferenceBacked
        ) && let Some(_migration_guard) =
            codex_rollout::try_acquire_rollout_migration_dependency_lock(
                &store.config.codex_home,
                &[thread_id],
            )
            .map_err(migration_error)?
        {
            // With migration excluded for this task, a busy writer belongs to an active session,
            // not a competing converter. Report that conflict instead of retrying indefinitely.
            drop(store.acquire_writer_lock(thread_id)?);
        }
        let mut native_history_ready = match inspection {
            StartupInspection::Paginated => {
                complete_native_root
                    || store
                        .has_history_projection_with_verified_native_lineage(
                            thread_id,
                            prepared_native_lineage
                                .then_some((resolved.rollout_id, resolved.path.as_path())),
                        )
                        .await?
            }
            StartupInspection::Compatible => true,
            StartupInspection::Legacy
            | StartupInspection::NeedsMigration
            | StartupInspection::ReferenceBacked
            | StartupInspection::Skipped
            | StartupInspection::Unresolved => false,
        };
        if matches!(inspection, StartupInspection::Paginated)
            && !native_history_ready
            && !tokio::fs::try_exists(&journal)
                .await
                .map_err(migration_error)?
        {
            drop(prepared.take());
            // Projection repair has its own writer reservations. It must not queue behind a
            // different thread's Legacy conversion or acquire that conversion's home-wide job.
            match store.try_complete_history_projection(thread_id).await {
                Ok(true) => {
                    let Some(current) =
                        thread_rollout_resolver::resolve_current_including_archived(
                            store, thread_id,
                        )
                        .await?
                    else {
                        return Ok(());
                    };
                    // Ordinal recovery can select a corrected sibling during projection repair.
                    resolved = current;
                    before = rollout_fingerprint(&resolved.path).await?;
                    native_history_ready = store.has_history_projection(thread_id).await?;
                }
                result => {
                    native_history_ready = retained_selected_source_is_unchanged(
                        store,
                        thread_id,
                        &resolved.path,
                        resolved.rollout_id,
                        before,
                    )
                    .await?;
                    if native_history_ready && let Err(error) = result {
                        warn!(
                            thread_id = %thread_id,
                            path = %resolved.path.display(),
                            "native projection repair retained the selected source; using its supported reader: {error}"
                        );
                    }
                }
            }
        }
        let prepared_current = if let Some(prepared) = prepared.as_ref() {
            super::ensure_no_pending_history_migration(store, thread_id, &prepared.scan.paths)
                .await?;
            prepared.rollout_id == resolved.rollout_id
                && prepared.path == resolved.path
                && prepared.ids == prepared.scan.ids
                && crate::local::thread_history::prepared_native_lineage_is_current(
                    store,
                    thread_id,
                    resolved.rollout_id,
                    &resolved.path,
                    &prepared.scan,
                )
                .await
        } else {
            true
        };
        let already_native = prepared_current
            && !tokio::fs::try_exists(&journal)
                .await
                .map_err(migration_error)?
            && native_history_ready
            && rollout_fingerprint(&resolved.path).await? == before
            && !tokio::fs::try_exists(&journal)
                .await
                .map_err(migration_error)?
            && thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
                .await?
                .is_some_and(|current| {
                    current.rollout_id == resolved.rollout_id && current.path == resolved.path
                });
        let modified_at = rollout_modified_at(resolved.path.as_path()).await?;
        let admission = if already_native {
            MigrationAdmission::Exclusive
        } else {
            // A failed revalidation must release admission before scheduling recovery.
            drop(prepared.take());
            match discover_dependencies(&store.config.codex_home, &resolved.path).await {
                Ok(Some(dependencies)) => MigrationAdmission::Shared(Arc::new(dependencies)),
                Ok(None) | Err(_) => MigrationAdmission::Exclusive,
            }
        };
        let mut state = store.rollout_migration_coordinator.state.lock().await;
        if let Some(receiver) = subscribe_to_existing(&mut state, thread_id) {
            drop(prepared.take());
            receiver
        } else if already_native {
            // Native reads must not join a worker that is converting an unrelated Legacy thread.
            let Some(prepared) = prepared.take() else {
                return Ok(());
            };
            drop(state);
            #[cfg(test)]
            {
                let barrier = store
                    .rollout_migration_coordinator
                    .native_scan_publish_barriers
                    .lock()
                    .await
                    .remove(&thread_id);
                if let Some(barrier) = barrier {
                    barrier.wait().await;
                    barrier.wait().await;
                }
            }
            let PreparedNativeLineage {
                _guard,
                mut index,
                scan,
                rollout_id,
                path,
                ..
            } = prepared;
            // Cancellation must not release source reservations before stale-cache cleanup.
            let publishing_store = store.clone();
            let published = tokio::spawn(async move {
                let result = crate::local::thread_history::publish_native_lineage_scan(
                    &publishing_store,
                    thread_id,
                    rollout_id,
                    &path,
                    scan,
                    index.as_deref_mut(),
                )
                .await;
                drop(_guard);
                drop(index);
                result
            })
            .await
            .map_err(migration_error)??;
            if published {
                return Ok(());
            }
            return Box::pin(await_thread_migration(store, thread_id)).await;
        } else {
            let (completion, receiver) = watch::channel(MigrationCompletion::Pending);
            state.entries.insert(
                thread_id,
                MigrationEntry {
                    path: resolved.path,
                    rollout_id: resolved.rollout_id,
                    source_fingerprint: before,
                    modified_at,
                    status: MigrationEntryStatus::Pending,
                    completion,
                    admission,
                    not_before: tokio::time::Instant::now(),
                },
            );
            state.priority.push_back(thread_id);
            receiver
        }
    };
    ensure_worker(store).await?;

    loop {
        let completion = receiver.borrow().clone();
        match completion {
            MigrationCompletion::Pending => {
                receiver.changed().await.map_err(|_| {
                    migration_error(format!(
                        "automatic rollout migration stopped before thread {thread_id} completed"
                    ))
                })?;
            }
            MigrationCompletion::Complete(Ok(())) => return Ok(()),
            MigrationCompletion::Complete(Err(message)) => {
                return Err(migration_error(message));
            }
        }
    }
}

fn subscribe_to_existing(
    state: &mut CoordinatorState,
    thread_id: ThreadId,
) -> Option<watch::Receiver<MigrationCompletion>> {
    let entry = state.entries.get_mut(&thread_id)?;
    let pending = entry.status == MigrationEntryStatus::Pending;
    let receiver = entry.completion.subscribe();
    if pending && !state.priority.contains(&thread_id) {
        state.priority.push_back(thread_id);
    }
    Some(receiver)
}

async fn rollout_modified_at(path: &Path) -> ThreadStoreResult<SystemTime> {
    tokio::fs::metadata(path)
        .await
        .and_then(|metadata| metadata.modified())
        .map_err(migration_error)
}

async fn ensure_worker(store: &LocalThreadStore) -> ThreadStoreResult<()> {
    let foreground = Arc::new(
        codex_rollout::acquire_rollout_maintenance_intent(&store.config.codex_home)
            .await
            .map_err(migration_error)?,
    );
    let count = {
        let mut state = store.rollout_migration_coordinator.state.lock().await;
        state.foreground.get_or_insert(foreground);
        let pending = state
            .entries
            .values()
            .filter(|entry| entry.status == MigrationEntryStatus::Pending)
            .count();
        let count = pending.min(codex_rollout::MAX_CONCURRENT_ROLLOUT_MIGRATIONS - state.workers);
        state.workers += count;
        if state.workers == 0 {
            state.foreground = None;
        }
        count
    };
    store.rollout_migration_coordinator.ready.notify_one();
    for _ in 0..count {
        let store = store.clone();
        tokio::spawn(async move { run_worker(store).await });
    }
    Ok(())
}

async fn run_worker(store: LocalThreadStore) {
    loop {
        let Some(mut work) = next_work(&store).await else {
            return;
        };
        #[cfg(test)]
        store
            .rollout_migration_coordinator
            .processed
            .lock()
            .await
            .push(work.thread_id);
        let result = store
            .migrate_rollout_path_on_demand(work.path.clone(), &mut work.admission)
            .await;
        let result = match result {
            Ok(Some(outcome)) if outcome.status == RolloutMigrationStatus::Failed => {
                let message = outcome.message.clone().unwrap_or_else(|| {
                    format!(
                        "automatic rollout migration failed for {}",
                        work.path.display()
                    )
                });
                match retained_selected_source_is_unchanged(
                    &store,
                    work.thread_id,
                    &work.path,
                    work.rollout_id,
                    work.source_fingerprint,
                )
                .await
                {
                    Ok(true) => {
                        warn!(
                            thread_id = %work.thread_id,
                            path = %work.path.display(),
                            message = %message,
                            "automatic rollout migration left the selected source unchanged; using its supported reader"
                        );
                        Ok(Some(outcome))
                    }
                    Ok(false) => Err(migration_error(format!(
                        "{message}; automatic rollout migration did not retain an unchanged selected source"
                    ))),
                    Err(error) => Err(error),
                }
            }
            result => result,
        };
        if let Ok(Some(outcome)) = &result
            && matches!(
                outcome.status,
                RolloutMigrationStatus::Migrated | RolloutMigrationStatus::AlreadyPaginated
            )
            && let Ok(fingerprint) = rollout_fingerprint(outcome.rollout_path.as_path()).await
            && let Err(error) =
                record_terminal_inspection(&store, outcome.rollout_path.as_path(), fingerprint)
                    .await
        {
            warn!(
                thread_id = %work.thread_id,
                path = %outcome.rollout_path.display(),
                "failed to record automatic rollout migration fingerprint: {error}"
            );
        }
        {
            let mut state = store.rollout_migration_coordinator.state.lock().await;
            if matches!(&result, Ok(Some(outcome)) if outcome.status == RolloutMigrationStatus::Failed)
            {
                state.recent_failures.record(&work);
            }
            let Some(entry) = state.entries.get_mut(&work.thread_id) else {
                continue;
            };
            entry.admission = work.admission;
            match result {
                Ok(Some(outcome)) if outcome.status == RolloutMigrationStatus::SkippedBusy => {
                    entry.status = MigrationEntryStatus::Pending;
                    entry.not_before =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(50);
                    state.priority.push_back(work.thread_id);
                }
                Ok(Some(_)) => {
                    finish_entry(entry, Ok(()));
                }
                Ok(None) => {
                    finish_entry(entry, Ok(()));
                }
                Err(crate::ThreadStoreError::Conflict { .. }) => {
                    entry.status = MigrationEntryStatus::Pending;
                    entry.not_before =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(250);
                    state.priority.push_back(work.thread_id);
                }
                Err(error) => {
                    finish_entry(entry, Err(error.to_string()));
                }
            }
            // Receivers retain the terminal watch value. Do not cache completed attempts forever:
            // a repaired or replaced source must be inspected on its next request.
            if state
                .entries
                .get(&work.thread_id)
                .is_some_and(|entry| entry.status == MigrationEntryStatus::Complete)
            {
                state.entries.remove(&work.thread_id);
            }
        }
        store.rollout_migration_coordinator.ready.notify_one();
    }
}

async fn next_work(store: &LocalThreadStore) -> Option<MigrationWork> {
    loop {
        let retry_at = {
            let mut state = store.rollout_migration_coordinator.state.lock().await;
            let mut priority_thread = None;
            for _ in 0..state.priority.len() {
                let thread_id = state.priority.pop_front()?;
                if state.entries.get(&thread_id).is_some_and(|entry| {
                    entry.status == MigrationEntryStatus::Pending
                        && entry.not_before <= tokio::time::Instant::now()
                }) {
                    priority_thread = Some(thread_id);
                    break;
                }
                state.priority.push_back(thread_id);
            }
            let thread_id = priority_thread.or_else(|| {
                state
                    .entries
                    .iter()
                    .filter(|(_, entry)| {
                        entry.status == MigrationEntryStatus::Pending
                            && entry.not_before <= tokio::time::Instant::now()
                    })
                    .max_by(|left, right| {
                        left.1
                            .modified_at
                            .cmp(&right.1.modified_at)
                            .then_with(|| right.1.path.cmp(&left.1.path))
                    })
                    .map(|(thread_id, _)| *thread_id)
            });
            if let Some(thread_id) = thread_id {
                let entry = state.entries.get_mut(&thread_id)?;
                entry.status = MigrationEntryStatus::Running;
                return Some(MigrationWork {
                    thread_id,
                    path: entry.path.clone(),
                    rollout_id: entry.rollout_id,
                    source_fingerprint: entry.source_fingerprint,
                    admission: entry.admission.clone(),
                });
            }
            let next = state
                .entries
                .values()
                .filter(|entry| entry.status == MigrationEntryStatus::Pending)
                .map(|entry| entry.not_before)
                .min();
            if let Some(next) = next {
                next
            } else {
                state.workers -= 1;
                if state.workers == 0 {
                    state.foreground = None;
                }
                return None;
            }
        };
        tokio::select! {
            _ = tokio::time::sleep_until(retry_at) => {},
            _ = store.rollout_migration_coordinator.ready.notified() => {},
        }
    }
}

/// A failed conversion may fall back only when no publication or recovery state escaped.
async fn retained_selected_source_is_unchanged(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    path: &Path,
    rollout_id: codex_protocol::RolloutId,
    source_fingerprint: RolloutFingerprint,
) -> ThreadStoreResult<bool> {
    let journal = migration_journal_path(&store.config.codex_home, thread_id);
    if tokio::fs::try_exists(&journal)
        .await
        .map_err(migration_error)?
    {
        return Ok(false);
    }
    if rollout_fingerprint(path).await? != source_fingerprint {
        return Ok(false);
    }
    let selected =
        thread_rollout_resolver::resolve_current_including_archived(store, thread_id).await?;
    if !selected.is_some_and(|current| current.rollout_id == rollout_id && current.path == path) {
        return Ok(false);
    }
    Ok(rollout_fingerprint(path).await? == source_fingerprint
        && !tokio::fs::try_exists(&journal)
            .await
            .map_err(migration_error)?)
}

fn finish_entry(entry: &mut MigrationEntry, result: Result<(), String>) {
    entry.status = MigrationEntryStatus::Complete;
    entry
        .completion
        .send_replace(MigrationCompletion::Complete(result));
}

async fn record_terminal_inspection(
    store: &LocalThreadStore,
    path: &Path,
    fingerprint: RolloutFingerprint,
) -> ThreadStoreResult<()> {
    startup_state_db(store)?
        .record_rollout_migration_skip(
            NATIVE_HISTORY_BASE_MIGRATION_ID,
            &RolloutMigrationSkippedRollout {
                rollout_path: relative_rollout_path(store, path),
                rollout_size_bytes: fingerprint.size_bytes,
                rollout_modified_at_ns: fingerprint.modified_at_ns,
                skip_reason: NATIVE_OR_COMPATIBLE_REASON.to_string(),
            },
        )
        .await
        .map_err(migration_error)
}

#[cfg(test)]
pub(super) async fn processed_thread_ids(store: &LocalThreadStore) -> Vec<ThreadId> {
    store
        .rollout_migration_coordinator
        .processed
        .lock()
        .await
        .clone()
}

#[cfg(test)]
pub(super) async fn automatic_migration_idle(store: &LocalThreadStore) -> bool {
    let state = store.rollout_migration_coordinator.state.lock().await;
    state.workers == 0
        && state.entries.values().all(|entry| {
            !matches!(
                entry.status,
                MigrationEntryStatus::Pending | MigrationEntryStatus::Running
            )
        })
}

pub(super) async fn migrate_rollouts_on_startup(store: &LocalThreadStore) -> ThreadStoreResult<()> {
    let Some(state_db) = store.state_db.as_ref() else {
        return Ok(());
    };
    let paths = find_all_rollout_paths(&store.config.codex_home).await?;
    let mut skipped_rollouts = state_db
        .list_rollout_migration_skipped_rollouts(LEGACY_TO_PAGINATED_MIGRATION_ID)
        .await
        .map_err(migration_error)?;
    retry_busy_rollouts(store, skipped_rollouts.as_slice(), paths.as_slice()).await?;
    skipped_rollouts = state_db
        .list_rollout_migration_skipped_rollouts(LEGACY_TO_PAGINATED_MIGRATION_ID)
        .await
        .map_err(migration_error)?;
    if !pending_migration_thread_ids(&store.config.codex_home)
        .await?
        .is_empty()
    {
        return migrate_all_rollouts(store, paths, skipped_rollouts.as_slice()).await;
    }
    let skipped_file_names = skipped_rollout_file_names(store, skipped_rollouts.as_slice());
    let state = state_db
        .get_rollout_migration_state(LEGACY_TO_PAGINATED_MIGRATION_ID)
        .await
        .map_err(migration_error)?;

    if state.is_none() {
        return migrate_all_rollouts(store, paths, skipped_rollouts.as_slice()).await;
    }

    let last_checked_thread = state.and_then(|state| state.last_checked_thread);
    let lookback_created_at = last_checked_thread.as_ref().map(|cursor| {
        cursor
            .thread_created_at
            .saturating_sub(CURSOR_LOOKBACK_SECONDS)
    });
    let candidates = paths
        .iter()
        .filter(|path| {
            !plain_rollout_file_name(path)
                .is_some_and(|file_name| skipped_file_names.contains(&file_name))
                && thread_creation_cursor(path).is_none_or(|cursor| {
                    lookback_created_at.is_none_or(|lookback_created_at| {
                        cursor.thread_created_at >= lookback_created_at
                    })
                })
        })
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return Ok(());
    }

    let mut unresolved = false;
    let mut lineage_cache = LineageInspectionCache::default();
    for path in candidates {
        match inspect_rollout_path_with_cache(store, path, Some(&mut lineage_cache)).await? {
            StartupInspection::Paginated
            | StartupInspection::Compatible
            | StartupInspection::Skipped => {}
            StartupInspection::Legacy
            | StartupInspection::ReferenceBacked
            | StartupInspection::NeedsMigration => {
                return migrate_all_rollouts(store, paths, skipped_rollouts.as_slice()).await;
            }
            StartupInspection::Unresolved => unresolved = true,
        }
    }
    if unresolved {
        return Ok(());
    }

    advance_last_checked_thread(store, paths.as_slice()).await
}

async fn migrate_all_rollouts(
    store: &LocalThreadStore,
    paths_before_migration: Vec<PathBuf>,
    existing_skips: &[RolloutMigrationSkippedRollout],
) -> ThreadStoreResult<()> {
    let skipped_file_names = skipped_rollout_file_names(store, existing_skips);
    let pending_thread_ids = pending_migration_thread_ids(&store.config.codex_home).await?;
    let paths_to_migrate = paths_before_migration
        .iter()
        .filter(|path| {
            !plain_rollout_file_name(path)
                .is_some_and(|file_name| skipped_file_names.contains(&file_name))
                || codex_rollout::thread_id_from_path(path)
                    .is_some_and(|thread_id| pending_thread_ids.contains(&thread_id))
        })
        .cloned()
        .collect();
    let report = run_startup_migration(store, paths_to_migrate).await?;
    let mut unresolved_lineage = false;
    for outcome in &report.outcomes {
        if outcome.status == RolloutMigrationStatus::Failed
            && codex_rollout::read_session_meta_line(&outcome.rollout_path)
                .await
                .is_ok_and(|meta| meta.meta.history_base.is_some())
        {
            // A missing or repaired ancestor can change eligibility without changing this file.
            // Do not let a permanent skip or the creation cursor suppress that retry.
            unresolved_lineage = true;
            continue;
        }
        update_skip_after_outcome(store, outcome).await?;
    }
    if unresolved_lineage {
        return Ok(());
    }
    // Only mark the pre-migration snapshot; newer rollouts wait for the next startup check.
    advance_last_checked_thread(store, paths_before_migration.as_slice()).await
}

async fn retry_busy_rollouts(
    store: &LocalThreadStore,
    skipped_rollouts: &[RolloutMigrationSkippedRollout],
    discovered_paths: &[PathBuf],
) -> ThreadStoreResult<()> {
    let mut paths = Vec::new();
    let mut moved_skip_paths = Vec::new();
    for skipped_rollout in skipped_rollouts
        .iter()
        .filter(|skipped_rollout| skipped_rollout.skip_reason == BUSY_SKIP_REASON)
    {
        let stored_path = store.config.codex_home.join(&skipped_rollout.rollout_path);
        let path = if tokio::fs::try_exists(&stored_path)
            .await
            .map_err(migration_error)?
        {
            Some(stored_path.clone())
        } else {
            // Archive/unarchive moves one rollout between roots, while compression swaps between
            // its plain and compressed filenames. Match the plain basename across both.
            let file_name = plain_rollout_file_name(&stored_path);
            discovered_paths
                .iter()
                .find(|path| plain_rollout_file_name(path) == file_name)
                .cloned()
        };
        let Some(path) = path else {
            continue;
        };
        if path != stored_path {
            moved_skip_paths.push(skipped_rollout.rollout_path.as_str());
        }
        paths.push(path);
    }
    if paths.is_empty() {
        return Ok(());
    }
    let report = run_startup_migration(store, paths).await?;
    for moved_skip_path in moved_skip_paths {
        remove_skip(store, moved_skip_path).await?;
    }
    for outcome in &report.outcomes {
        update_skip_after_outcome(store, outcome).await?;
    }
    Ok(())
}

async fn run_startup_migration(
    store: &LocalThreadStore,
    paths: Vec<PathBuf>,
) -> ThreadStoreResult<RolloutMigrationReport> {
    loop {
        let Some(maintenance_guard) =
            codex_rollout::try_acquire_rollout_maintenance_lock(&store.config.codex_home)
                .map_err(migration_error)?
        else {
            #[cfg(test)]
            if let Some(gate) = &store.startup_migration_retry_gate {
                gate.retry_started.notify_one();
                gate.retry_allowed.notified().await;
                continue;
            }
            tokio::time::sleep(MAINTENANCE_RETRY_DELAY).await;
            continue;
        };
        // Avoid counting expected compression contention as a failed migration run. The migration
        // path takes the real lock below, so retry if another maintainer wins this small gap.
        drop(maintenance_guard);
        match store
            .migrate_rollouts_with_progress_for_trigger(
                RolloutMigrationOptions {
                    mode: RolloutMigrationMode::Apply,
                    thread_ids: Vec::new(),
                    max_mib_per_second: None,
                },
                |_| {},
                RolloutMigrationTrigger::Startup,
                super::RolloutMigrationPaths::Known(paths.clone()),
            )
            .await
        {
            Err(ThreadStoreError::Conflict { .. }) => continue,
            result => return result,
        }
    }
}

async fn update_skip_after_outcome(
    store: &LocalThreadStore,
    outcome: &super::RolloutMigrationOutcome,
) -> ThreadStoreResult<()> {
    let relative_path = relative_rollout_path(store, &outcome.rollout_path);
    match outcome.status {
        RolloutMigrationStatus::Migrated | RolloutMigrationStatus::AlreadyPaginated => {
            remove_skip(store, relative_path.as_str()).await
        }
        RolloutMigrationStatus::SkippedEmpty => {
            record_current_skip(store, &outcome.rollout_path, EMPTY_SKIP_REASON).await
        }
        RolloutMigrationStatus::SkippedBusy => {
            record_current_skip(store, &outcome.rollout_path, BUSY_SKIP_REASON).await
        }
        RolloutMigrationStatus::Failed => {
            if outcome.thread_id.is_some_and(|thread_id| {
                migration_journal_path(&store.config.codex_home, thread_id).exists()
            }) {
                return Ok(());
            }
            record_current_skip(store, &outcome.rollout_path, FAILED_SKIP_REASON).await
        }
        RolloutMigrationStatus::Eligible => Ok(()),
    }
}

async fn inspect_rollout_path(
    store: &LocalThreadStore,
    path: &Path,
) -> ThreadStoreResult<StartupInspection> {
    inspect_rollout_path_with_cache(store, path, None).await
}

async fn inspect_rollout_path_with_cache(
    store: &LocalThreadStore,
    path: &Path,
    cache: Option<&mut LineageInspectionCache>,
) -> ThreadStoreResult<StartupInspection> {
    let before = rollout_fingerprint(path).await?;
    match codex_rollout::read_session_meta_line(path).await {
        Ok(metadata) if metadata.meta.history_mode == ThreadHistoryMode::Legacy => {
            Ok(StartupInspection::Legacy)
        }
        Ok(_) => {
            if contains_convertible_rollout_reference_with_cache(
                store.config.codex_home.as_path(),
                path,
                cache,
            )
            .await?
            {
                Ok(StartupInspection::ReferenceBacked)
            } else if has_leading_filtered_rollout_reference(path).await? {
                Ok(StartupInspection::Compatible)
            } else {
                Ok(StartupInspection::Paginated)
            }
        }
        Err(_error) => {
            let after = rollout_fingerprint(path).await?;
            if before != after {
                return Ok(StartupInspection::Unresolved);
            }
            // The migration path re-reads empty files under the writer lock before deciding
            // whether they are terminally empty or just waiting for SessionMeta.
            if before.size_bytes == 0 {
                return Ok(StartupInspection::NeedsMigration);
            }
            record_skip(store, path, before, MALFORMED_SESSION_META_SKIP_REASON).await?;
            Ok(StartupInspection::Skipped)
        }
    }
}

async fn record_current_skip(
    store: &LocalThreadStore,
    path: &Path,
    skip_reason: &str,
) -> ThreadStoreResult<()> {
    // These fields remain in the generic schema, but background skips are permanent now. Keep
    // recording the best available fingerprint for humans inspecting SQLite.
    let fingerprint = rollout_fingerprint(path).await.unwrap_or_default();
    record_skip(store, path, fingerprint, skip_reason).await
}

async fn record_skip(
    store: &LocalThreadStore,
    path: &Path,
    fingerprint: RolloutFingerprint,
    skip_reason: &str,
) -> ThreadStoreResult<()> {
    let state_db = startup_state_db(store)?;
    let skipped_rollout = RolloutMigrationSkippedRollout {
        rollout_path: relative_rollout_path(store, path),
        rollout_size_bytes: fingerprint.size_bytes,
        rollout_modified_at_ns: fingerprint.modified_at_ns,
        skip_reason: skip_reason.to_string(),
    };
    state_db
        .record_rollout_migration_skip(LEGACY_TO_PAGINATED_MIGRATION_ID, &skipped_rollout)
        .await
        .map_err(migration_error)
}

async fn remove_skip(store: &LocalThreadStore, rollout_path: &str) -> ThreadStoreResult<()> {
    startup_state_db(store)?
        .remove_rollout_migration_skip(LEGACY_TO_PAGINATED_MIGRATION_ID, rollout_path)
        .await
        .map_err(migration_error)
}

async fn advance_last_checked_thread(
    store: &LocalThreadStore,
    paths: &[PathBuf],
) -> ThreadStoreResult<()> {
    let last_checked_thread = paths
        .iter()
        .filter_map(|path| thread_creation_cursor(path))
        .max();
    startup_state_db(store)?
        .advance_rollout_migration_state(
            LEGACY_TO_PAGINATED_MIGRATION_ID,
            last_checked_thread.as_ref(),
        )
        .await
        .map_err(migration_error)
}

fn startup_state_db(store: &LocalThreadStore) -> ThreadStoreResult<&StateDbHandle> {
    store
        .state_db
        .as_ref()
        .ok_or_else(|| migration_error("startup migration requires state db"))
}

fn thread_creation_cursor(path: &Path) -> Option<RolloutMigrationCursor> {
    let name = path.file_name()?.to_str()?;
    let stem = name
        .strip_suffix(".jsonl.zst")
        .or_else(|| name.strip_suffix(".jsonl"))?
        .strip_prefix("rollout-")?;
    let separator = stem.len().checked_sub(37)?;
    let thread_id = stem.get(separator + 1..)?;
    ThreadId::from_string(thread_id).ok()?;
    let timestamp = NaiveDateTime::parse_from_str(stem.get(..separator)?, "%Y-%m-%dT%H-%M-%S")
        .ok()?
        .and_utc()
        .timestamp();
    Some(RolloutMigrationCursor {
        thread_created_at: timestamp,
        thread_id: thread_id.to_string(),
    })
}

fn relative_rollout_path(store: &LocalThreadStore, path: &Path) -> String {
    path.strip_prefix(&store.config.codex_home)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn skipped_rollout_file_names(
    store: &LocalThreadStore,
    skipped_rollouts: &[RolloutMigrationSkippedRollout],
) -> HashSet<OsString> {
    skipped_rollouts
        .iter()
        .filter_map(|skipped_rollout| {
            plain_rollout_file_name(&store.config.codex_home.join(&skipped_rollout.rollout_path))
        })
        .collect()
}

fn plain_rollout_file_name(path: &Path) -> Option<OsString> {
    codex_rollout::plain_rollout_path(path)
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
}

async fn rollout_fingerprint(path: &Path) -> ThreadStoreResult<RolloutFingerprint> {
    let metadata = tokio::fs::metadata(path).await.map_err(migration_error)?;
    let size_bytes = i64::try_from(metadata.len()).map_err(migration_error)?;
    let modified_at_ns = metadata
        .modified()
        .map_err(migration_error)?
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(migration_error)?
        .as_nanos();
    let modified_at_ns = i64::try_from(modified_at_ns).map_err(migration_error)?;
    Ok(RolloutFingerprint {
        size_bytes,
        modified_at_ns,
    })
}

#[cfg(test)]
#[path = "startup_tests.rs"]
mod tests;
