mod archive_thread;
mod create_thread;
mod delete_thread;
mod fork_handoff;
mod goal_supervisor_history_repair;
mod goal_supervisor_runtime_repair;
#[cfg(test)]
mod goal_supervisor_runtime_repair_tests;
mod helpers;
mod history_revision;
mod list_threads;
mod live_writer;
mod model_context;
mod move_thread_to_section;
mod ordinal_recovery;
mod original_history;
mod paginated_fork;
mod pending_thread_metadata;
mod projection_rebuild;
mod projects;
mod prune_archived;
mod read_thread;
mod revert_thread;
mod rollout_image_hydration;
mod rollout_migration;
// This lands before the reader PRs that consume the shared lineage resolver.
#[allow(dead_code)]
mod rollout_lineage;
mod search_threads;
mod segment;
mod thread_attachments;
mod thread_history;
mod thread_history_materialization;
#[cfg(test)]
#[path = "thread_image_cleanup_tests.rs"]
mod thread_image_cleanup_tests;
mod thread_rollout_resolver;
mod thread_sections;
mod unarchive_thread;
mod update_thread_metadata;

pub use thread_history::ImageHydration;
pub use thread_history::turn_sources::TurnChange;

#[cfg(test)]
#[path = "compression_writer_tests.rs"]
mod compression_writer_tests;
#[cfg(test)]
#[path = "daybreak_metadata_tests.rs"]
mod daybreak_metadata_tests;
#[cfg(test)]
#[path = "pending_thread_metadata_tests.rs"]
mod pending_thread_metadata_tests;
#[cfg(test)]
#[path = "read_thread_tests.rs"]
mod read_thread_tests;
#[cfg(all(test, unix))]
mod realtime_input_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
#[path = "timestamp_metadata_tests.rs"]
mod timestamp_metadata_tests;

use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_protocol::RolloutId;
use codex_protocol::ThreadId;
use codex_protocol::protocol::GitInfo;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::realtime::RealtimeItem;
use codex_rollout::ResponseItemEnvelope;
use codex_rollout::RolloutGitInfo;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutRecorder;
use codex_rollout::StateDbHandle;
use codex_rollout::WriterLockCoordinator;
use codex_state::SqliteConfig;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tokio::sync::Mutex;
use tokio::sync::OnceCell;
use tokio::sync::OwnedMutexGuard;
use tokio::sync::OwnedRwLockReadGuard;
use tokio::sync::OwnedRwLockWriteGuard;
use tokio::sync::RwLock;
use tokio::sync::Semaphore;

use crate::AddThreadAttachmentOutcome;
use crate::AddThreadAttachmentParams;
use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::ArchiveThreadsParams;
use crate::CreateProjectParams;
use crate::CreateThreadParams;
use crate::CreateThreadSectionParams;
use crate::CreatedProject;
use crate::DeleteThreadParams;
use crate::DeleteThreadSectionParams;
use crate::DeleteThreadsOutcome;
use crate::DeleteThreadsParams;
use crate::DeletedProject;
use crate::FreezeRolloutSegmentParams;
use crate::FrozenRolloutSegment;
use crate::ItemPage;
use crate::ListItemsParams;
use crate::ListProjectsParams;
use crate::ListThreadAttachmentThreadsParams;
use crate::ListThreadAttachmentsParams;
use crate::ListThreadSectionsParams;
use crate::ListThreadsParams;
use crate::ListTimelineParams;
use crate::ListTurnsParams;
use crate::LoadThreadHistoryParams;
use crate::MoveProjectParams;
use crate::MoveThreadToSectionParams;
use crate::PersistContext;
use crate::PrepareForkParams;
use crate::PreparedFork;
use crate::ProjectMoveOutcome;
use crate::ReadThreadByRolloutPathParams;
use crate::ReadThreadParams;
use crate::ReadThreadsParams;
use crate::RemoveThreadAttachmentOutcome;
use crate::RemoveThreadAttachmentParams;
use crate::RenameThreadSectionParams;
use crate::ResumeThreadParams;
use crate::RevertThreadParams;
use crate::SearchThreadOccurrencesParams;
use crate::SearchThreadsParams;
use crate::SegmentCheckpointPersistenceOutcome;
use crate::StoredModelContext;
use crate::StoredProject;
use crate::StoredProjectsPage;
use crate::StoredThread;
use crate::StoredThreadHistory;
use crate::StoredThreadSection;
use crate::StoredThreadSectionsPage;
use crate::StoredTurnItemsView;
use crate::ThreadAttachmentOwnerPage;
use crate::ThreadAttachmentPage;
use crate::ThreadHistoryHead;
use crate::ThreadMetadataPatch;
use crate::ThreadOccurrenceSearchPage;
use crate::ThreadPage;
use crate::ThreadPersistenceMode;
use crate::ThreadSearchPage;
use crate::ThreadStore;
use crate::ThreadStoreError;
use crate::ThreadStoreFuture;
use crate::ThreadStoreResult;
use crate::TimelinePage;
use crate::TouchRootThreadRecencyParams;
use crate::TurnPage;
use crate::UpdateProjectParams;
use crate::UpdateThreadMetadataParams;
use crate::UpdatedProject;

pub use prune_archived::ArchivedRetentionReport;
pub use rollout_migration::RolloutMigrationAdditionalFreeSpace;
pub use rollout_migration::RolloutMigrationFailureReason;
pub use rollout_migration::RolloutMigrationHistoryBaseDependency;
pub use rollout_migration::RolloutMigrationLineagePredecessor;
pub use rollout_migration::RolloutMigrationLineageSource;
pub use rollout_migration::RolloutMigrationLineageTarget;
pub use rollout_migration::RolloutMigrationManifest;
pub use rollout_migration::RolloutMigrationManifestKind;
pub use rollout_migration::RolloutMigrationMode;
pub use rollout_migration::RolloutMigrationOptions;
pub use rollout_migration::RolloutMigrationOutcome;
pub use rollout_migration::RolloutMigrationProgress;
pub use rollout_migration::RolloutMigrationPublicationPhase;
pub use rollout_migration::RolloutMigrationReferenceBoundary;
pub use rollout_migration::RolloutMigrationReferenceDependency;
pub use rollout_migration::RolloutMigrationReport;
pub use rollout_migration::RolloutMigrationStatus;

/// A resume keeps this slot alive through migration. Another thread can
/// replace the shared cutoff cache but cannot evict an in-flight result.
type PageIndexSlot = Option<Arc<thread_history::VerifiedCutoffs>>;

/// Local filesystem/SQLite-backed implementation of [`ThreadStore`].
///
/// Local storage has two compatibility surfaces. Rollout JSONL files are the
/// durable replay format and remain readable without SQLite, including older
/// files that encode metadata in `SessionMeta` items and name-index entries.
/// The SQLite state DB, when available, is the queryable metadata index used by
/// list/read paths for fast lookup.
///
/// Live appends still write canonical JSONL history, but append-derived
/// metadata is observed above the store and applied through
/// [`ThreadStore::update_thread_metadata`]. This implementation applies that
/// patch literally to SQLite while keeping the JSONL/name-index compatibility
/// behavior needed for SQLite-less reads, repair, and old local rollout files.
#[derive(Clone)]
pub struct LocalThreadStore {
    pub(super) config: LocalThreadStoreConfig,
    live_recorders: Arc<Mutex<HashMap<ThreadId, LiveRecorderEntry>>>,
    pending_thread_metadata: pending_thread_metadata::PendingThreadMetadataRegistry,
    live_writer_locks: Arc<LiveWriterLocks>,
    writer_lock_coordinator: Arc<WriterLockCoordinator>,
    state_db: Option<StateDbHandle>,
    thread_history_db: Arc<OnceCell<sqlx::SqlitePool>>,
    /// Queue local history writers before they take a pool connection so readers
    /// can use the other connections while SQLite's single writer is busy.
    thread_history_writer: Arc<Semaphore>,
    pub(crate) turn_changes:
        Arc<std::sync::OnceLock<Box<thread_history::turn_sources::Subscriber>>>,
    thread_data_cleanup: Option<Arc<ThreadDataCleanup>>,
    realtime_frames_local_enabled: Arc<AtomicBool>,
    #[cfg(test)]
    startup_migration_retry_gate: Option<Arc<StartupMigrationRetryGate>>,
    projection_rebuilds: Arc<StdMutex<HashSet<ThreadId>>>,
    projection_rebuild_schedules: Arc<StdMutex<projection_rebuild::ScheduledProjectionRebuilds>>,
    /// Avoids repeatedly rebuilding an unchanged rollout that cannot be certified.
    projection_certificate_attempts: Arc<
        StdMutex<HashMap<ThreadId, (RolloutId, u64, std::time::SystemTime, std::time::Instant)>>,
    >,
    /// Bounds complete-lineage projection repair to one disk- and memory-intensive scan.
    projection_rebuild_gate: Arc<Mutex<()>>,
    /// Shares source-only ancestor scans between concurrent turn-item requests.
    uncertified_item_scans:
        Arc<Mutex<HashMap<ThreadId, Arc<Mutex<Option<Arc<thread_history::UncertifiedItemScan>>>>>>>,
    /// Keep at most one temporary item database for overlapping history pages.
    overflow_history: Arc<Mutex<Option<Arc<thread_history::OverflowHistory>>>>,
    /// Last sealed single-owner history too large for the item index. Its
    /// cutoffs cannot answer item queries or authorize SQLite rows.
    overflow_cutoffs: Arc<Mutex<Option<Arc<thread_history::VerifiedCutoffs>>>>,
    /// Readers of one thread share overflow verification even after its
    /// in-memory predecessor scan has been discarded.
    page_index_builds: Arc<Mutex<HashMap<ThreadId, std::sync::Weak<Mutex<PageIndexSlot>>>>>,
    /// Coordinates first-request rollout conversion with thread-specific reads.
    rollout_migration_coordinator: Arc<rollout_migration::StartupMigrationCoordinator>,
}

type ThreadDataCleanup = dyn Fn(Vec<ThreadId>) -> ThreadStoreFuture<'static, ()> + Send + Sync;

type WriterLockGuard = Arc<codex_rollout::WriterLockGuard>;

/// Identifies one local writer across segment rotations without keeping it open.
#[derive(Clone)]
pub(crate) struct LocalWriterId {
    lock: std::sync::Weak<codex_rollout::WriterLockGuard>,
    /// Sticky for this writer's lifetime, shared with every clone of LiveThread.
    pub(crate) write_failed: tokio::sync::watch::Sender<bool>,
}

fn writer_lock_error(error: std::io::Error) -> ThreadStoreError {
    if error.kind() == std::io::ErrorKind::WouldBlock {
        ThreadStoreError::Conflict {
            message: error.to_string(),
        }
    } else {
        ThreadStoreError::Internal {
            message: error.to_string(),
        }
    }
}

struct LiveRecorderEntry {
    recorder: RolloutRecorder,
    /// Reopens the committed stable rollout before the next live operation.
    ///
    /// Segment rotation installs this before shutting down the previous recorder so cancellation
    /// or a transient post-commit reopen failure cannot reuse a recorder whose task has exited.
    recovery: Option<LiveRecorderRecovery>,
    /// A paginated append or a rollout publication could not be confirmed.
    write_failed: tokio::sync::watch::Sender<bool>,
    // Rollout projection rows are keyed by immutable rollout ID, not the stable thread ID used
    // to find this live writer.
    rollout_id: ThreadId,
    // Local rollout files are materialized lazily, but metadata updates can arrive before the
    // canonical SessionMeta is durable. Retain the mode captured when live persistence was opened
    // so missing SQLite rows can still be seeded.
    history_mode: ThreadHistoryMode,
    writer_lock: WriterLockGuard,
    realtime_seals: Arc<Mutex<RealtimeSeals>>,
    /// Whether the recorder may materialize its canonical in-memory queue.
    persistence_mode: ThreadPersistenceMode,
    // Legacy rollout records do not contain canonical projected items or ordinals.
    // Keep the reducer across appends and physical rotation so indexed visible
    // history retains the same generated item and turn identities as JSONL replay.
    legacy_history_builder: Arc<Mutex<ThreadHistoryBuilder>>,
    // Resuming a recorder does not restore the legacy reducer. Do not extend an
    // existing projection with generated item identities from a fresh reducer.
    legacy_history_projection_enabled: bool,
    // A resumed legacy writer rebuilds reducer state from complete canonical
    // lineage before its first append, not from bounded model context.
    legacy_history_builder_needs_rebuild: bool,
}

impl LiveRecorderEntry {
    fn check_writer_failure(&self) -> ThreadStoreResult<()> {
        if *self.write_failed.borrow() {
            return Err(ThreadStoreError::Conflict {
                message: "rollout publication is indeterminate. Preserve history and restart before continuing".to_owned(),
            });
        }
        self.recorder
            .check_writer_failure()
            .inspect_err(|_| {
                if self.history_mode == ThreadHistoryMode::Paginated {
                    self.write_failed.send_replace(true);
                }
            })
            .map_err(|error| ThreadStoreError::Internal {
                message: error.to_string(),
            })
    }
}

#[derive(Default)]
struct RealtimeSeals {
    pending: Option<String>,
    committed: HashSet<String>,
}

/// Information needed to reopen a live recorder after active-rollout replacement.
#[derive(Clone)]
struct LiveRecorderRecovery {
    config: codex_rollout::RolloutConfig,
    rollout_path: PathBuf,
}

/// Exclusive ownership of the mutable rollout files for a set of stable thread IDs.
///
/// Callers acquire the in-process mutexes first and the cross-process writer locks second, both in
/// stable thread-ID order. A same-store live recorder already owns its cross-process lock, so its
/// entry supplies that half of the reservation until the in-process mutex is released.
/// Publication tasks clone the reservation so cancellation cannot release either lock early.
#[derive(Clone)]
struct RolloutWriterReservation {
    store_identity: usize,
    thread_ids: Vec<ThreadId>,
    _in_process_guards: Arc<Vec<(ThreadId, OwnedMutexGuard<u64>)>>,
    cross_process_guards: Vec<(ThreadId, WriterLockGuard)>,
}

impl RolloutWriterReservation {
    fn set_next_ordinal(&mut self, thread_id: ThreadId, next: u64) -> bool {
        // A detached publication may still hold a reservation clone; do not change its cursor.
        let Some(guards) = Arc::get_mut(&mut self._in_process_guards) else {
            return false;
        };
        let Some((_, guard)) = guards
            .iter_mut()
            .find(|(candidate, _)| *candidate == thread_id)
        else {
            return false;
        };
        **guard = next;
        true
    }

    fn contains(&self, thread_id: ThreadId) -> bool {
        self.thread_ids.contains(&thread_id)
    }

    fn take_writer_lock(&mut self, thread_id: ThreadId) -> Option<WriterLockGuard> {
        self.take_cross_process_guard(thread_id)
    }

    fn take_cross_process_guard(&mut self, thread_id: ThreadId) -> Option<WriterLockGuard> {
        let index = self
            .cross_process_guards
            .iter()
            .position(|(candidate, _)| *candidate == thread_id)?;
        Some(self.cross_process_guards.swap_remove(index).1)
    }
}

#[derive(Default)]
struct LiveWriterLocks {
    // Keep per-thread locks after a writer goes idle. Removing one while another caller is about
    // to acquire it could let two operations for the same thread run at once.
    by_thread: Mutex<HashMap<ThreadId, Arc<ThreadCoordination>>>,
}

#[derive(Default)]
struct ThreadCoordination {
    // A skipped line may belong to a later turn. Keep indexing history, but stop
    // notifying for this thread so subscribers cannot mistake a partial turn for a complete one.
    turn_change_notifications_stopped: AtomicBool,
    // Serializes writes and holds the next item ordinal observed in this writer’s rollout.
    writer: Arc<Mutex<u64>>,
    // Forks hold a shared lease until their child reference is durable; deletion, archive, and
    // unarchive require exclusive access. Keeping this separate from `writer` lets the source
    // accept writes during child initialization, including MCP startup that can take 30 seconds.
    // Operations that need both locks must acquire `lifecycle` before `writer`.
    lifecycle: Arc<RwLock<()>>,
}

impl LiveWriterLocks {
    async fn coordination(&self, thread_id: ThreadId) -> Arc<ThreadCoordination> {
        self.by_thread
            .lock()
            .await
            .entry(thread_id)
            .or_default()
            .clone()
    }

    async fn lock(&self, thread_id: ThreadId) -> OwnedMutexGuard<u64> {
        self.coordination(thread_id)
            .await
            .writer
            .clone()
            .lock_owned()
            .await
    }

    async fn try_lock(&self, thread_id: ThreadId) -> ThreadStoreResult<OwnedMutexGuard<u64>> {
        self.coordination(thread_id)
            .await
            .writer
            .clone()
            .try_lock_owned()
            .map_err(|_| ThreadStoreError::Conflict {
                message: format!("thread {thread_id} has an active rollout operation"),
            })
    }

    async fn reserve_lifecycle(&self, thread_id: ThreadId) -> OwnedRwLockReadGuard<()> {
        self.coordination(thread_id)
            .await
            .lifecycle
            .clone()
            .read_owned()
            .await
    }

    async fn lock_lifecycle(&self, thread_id: ThreadId) -> OwnedRwLockWriteGuard<()> {
        self.coordination(thread_id)
            .await
            .lifecycle
            .clone()
            .write_owned()
            .await
    }
}

// Per-store synchronization for exercising startup contention through the public entry point.
#[cfg(test)]
#[derive(Default)]
struct StartupMigrationRetryGate {
    retry_started: tokio::sync::Notify,
    retry_allowed: tokio::sync::Notify,
}

/// Process-scoped configuration for local thread storage.
///
/// This describes where local storage lives. New-thread rollout metadata such
/// as cwd, provider, and memory mode is supplied when live persistence is opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalThreadStoreConfig {
    pub codex_home: PathBuf,
    pub sqlite: SqliteConfig,
    /// Provider used only when older local metadata does not contain one.
    pub default_model_provider_id: String,
}

impl LocalThreadStoreConfig {
    pub fn from_config(config: &impl codex_rollout::RolloutConfigView) -> Self {
        Self {
            codex_home: config.codex_home().to_path_buf(),
            sqlite: config.sqlite_config().clone(),
            default_model_provider_id: config.model_provider_id().to_string(),
        }
    }
}

impl std::fmt::Debug for LocalThreadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalThreadStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl LocalThreadStore {
    /// Create a local store using an already initialized state DB handle.
    pub fn new(config: LocalThreadStoreConfig, state_db: Option<StateDbHandle>) -> Self {
        let writer_lock_coordinator = Arc::new(WriterLockCoordinator::new(&config.codex_home));
        Self {
            config,
            live_recorders: Arc::new(Mutex::new(HashMap::new())),
            pending_thread_metadata:
                pending_thread_metadata::PendingThreadMetadataRegistry::default(),
            live_writer_locks: Arc::new(LiveWriterLocks::default()),
            writer_lock_coordinator,
            state_db,
            thread_history_db: Arc::new(OnceCell::new()),
            thread_history_writer: Arc::new(Semaphore::new(/* permits */ 1)),
            turn_changes: Default::default(),
            thread_data_cleanup: None,
            realtime_frames_local_enabled: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            startup_migration_retry_gate: None,
            projection_rebuilds: Arc::new(StdMutex::new(HashSet::new())),
            projection_rebuild_schedules: Arc::new(StdMutex::new(HashMap::new())),
            projection_certificate_attempts: Arc::new(StdMutex::new(HashMap::new())),
            projection_rebuild_gate: Arc::new(Mutex::new(())),
            uncertified_item_scans: Arc::new(Mutex::new(HashMap::new())),
            overflow_history: Arc::new(Mutex::new(None)),
            overflow_cutoffs: Arc::default(),
            page_index_builds: Arc::default(),
            rollout_migration_coordinator: Arc::new(
                rollout_migration::StartupMigrationCoordinator::default(),
            ),
        }
    }

    /// Adds cleanup for host-owned durable data when threads are permanently deleted.
    /// Runs after reference and writer checks, under the lifecycle locks, before deleting rollouts.
    /// Cleanup must be idempotent: later deletion steps can fail and the caller may retry.
    pub fn with_thread_data_cleanup(
        mut self,
        cleanup: impl Fn(Vec<ThreadId>) -> ThreadStoreFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        self.thread_data_cleanup = Some(Arc::new(cleanup));
        self
    }

    /// Controls new realtime-frame enrollment without changing existing enrolled threads.
    pub fn set_realtime_frames_local_enabled(&self, enabled: bool) {
        self.realtime_frames_local_enabled
            .store(enabled, Ordering::Relaxed);
    }

    /// Return the state DB handle used by local rollout writers.
    pub async fn state_db(&self) -> Option<StateDbHandle> {
        self.state_db.clone()
    }

    // Optional metadata must not compete with ordinary history on shared NFS storage.
    pub async fn turn_metadata_enabled(&self) -> bool {
        self.state_db.is_some() && matches!(self.config.sqlite.is_nfs().await, Ok(false))
    }

    /// Finds existing turns for saved-runtime recovery without loading their items.
    /// An incomplete projection cannot prove absence, so repair it once before querying.
    pub async fn existing_history_turns(
        &self,
        thread_id: ThreadId,
        turn_ids: &[String],
    ) -> ThreadStoreResult<HashSet<String>> {
        if !self.has_history_projection(thread_id).await?
            && !self.rebuild_history_projection(thread_id).await?
        {
            return Err(ThreadStoreError::Unsupported {
                operation: "existing_history_turns",
            });
        }
        let lineage = match thread_history::indexed_same_thread_lineage(self, thread_id).await? {
            Some(lineage) => lineage,
            None => self.resolve_rollout_lineage(thread_id).await?,
        };
        let pool = self.thread_history_db().await?;
        let mut existing = HashSet::new();
        for turn_id in turn_ids {
            match thread_history::find_visible_turn(pool, &lineage, turn_id).await {
                Ok(_) => {
                    existing.insert(turn_id.clone());
                }
                Err(ThreadStoreError::InvalidRequest { message })
                    if message == format!("turn not found: {turn_id}") => {}
                Err(error) => return Err(error),
            }
        }
        Ok(existing)
    }

    /// Migration and page reads share the work for a single thread. Keep
    /// only active locks: idle threads should not retain a scan or waiter.
    async fn page_index_build(&self, id: ThreadId) -> Arc<Mutex<PageIndexSlot>> {
        let mut builds = self.page_index_builds.lock().await;
        if let Some(build) = builds.get(&id).and_then(std::sync::Weak::upgrade) {
            return build;
        }
        builds.retain(|_, lock| lock.strong_count() != 0);
        let cached = self
            .overflow_cutoffs
            .lock()
            .await
            .clone()
            .filter(|scan| scan.owner == id);
        let build = Arc::new(Mutex::new(cached));
        builds.insert(id, Arc::downgrade(&build));
        build
    }

    /// Returns whether the projected visible history can satisfy paginated reads.
    pub async fn has_history_projection(&self, thread_id: ThreadId) -> ThreadStoreResult<bool> {
        self.has_history_projection_with_verified_native_lineage(thread_id, None)
            .await
    }

    async fn has_history_projection_with_verified_native_lineage(
        &self,
        thread_id: ThreadId,
        verified_native_lineage: Option<(ThreadId, &Path)>,
    ) -> ThreadStoreResult<bool> {
        let Some(mut resolved) =
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        else {
            return Ok(false);
        };
        // The live writer supplies only a path. Check its owner before the
        // certificate lookup, or an ascending page walks every predecessor
        // while the same page on a cold store uses the certified projection.
        let physical_history_mode = match resolved.authenticated_session_meta.as_ref() {
            Some(session_meta) => session_meta.history_mode,
            None => {
                let meta = codex_rollout::read_session_meta_line(resolved.path.as_path())
                    .await
                    .map_err(|error| ThreadStoreError::Internal {
                        message: format!(
                            "failed to read selected rollout metadata {}: {error}",
                            resolved.path.display()
                        ),
                    })?
                    .meta;
                let mode = meta.history_mode;
                if meta.id == thread_id {
                    resolved.authenticated_session_meta = Some(meta);
                }
                mode
            }
        };
        if physical_history_mode != ThreadHistoryMode::Paginated {
            return Ok(false);
        }
        if thread_history::has_complete_root_projection_for_resolved(
            self,
            thread_id,
            resolved.clone(),
        )
        .await?
        {
            return Ok(true);
        }
        let Some(projection_state) =
            thread_history::projection_state(self, resolved.rollout_id).await?
        else {
            return Ok(false);
        };
        if !projection_state.lineage_complete {
            return Ok(false);
        }
        if resolved.path.extension().and_then(|value| value.to_str()) == Some("jsonl")
            && tokio::fs::metadata(resolved.path.as_path())
                .await
                .map_err(|error| ThreadStoreError::Internal {
                    message: format!(
                        "failed to read selected rollout metadata {}: {error}",
                        resolved.path.display()
                    ),
                })?
                .len()
                != projection_state.next_byte_offset
        {
            return Ok(false);
        }
        // The root checkpoint covers same-thread predecessors. Other histories still need their
        // cross-thread ancestry authenticated, even when the selected file is fully projected.
        thread_history::validate_thread_for_paginated_reads(
            self,
            thread_id,
            /*include_archived*/ true,
            "has_history_projection",
        )
        .await?;
        let verified_native_lineage = verified_native_lineage.is_some_and(|(rollout_id, path)| {
            resolved.rollout_id == rollout_id && resolved.path.as_path() == path
        });
        if !verified_native_lineage
            && !thread_history::has_current_cached_native_lineage(
                self,
                thread_id,
                resolved.rollout_id,
                resolved.path.as_path(),
            )
            .await
        {
            #[cfg(test)]
            thread_history::test_observation::resolved_projection(thread_id);
            self.resolve_rollout_lineage(thread_id).await?;
        }
        // A complete turn can contain only tool or reasoning items, so its display summary
        // may legitimately be empty. Completeness comes from the durable projection boundary.
        Ok(true)
    }

    /// Checks the selected rollout against a current complete-history certificate.
    pub async fn has_current_history_certificate(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<bool> {
        let Some(resolved) =
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        else {
            return Ok(false);
        };
        thread_history::certificate_is_current(self, resolved.rollout_id, &resolved.path).await
    }

    /// Checks only the selected active rollout before a bounded descending history page.
    ///
    /// This is not a complete-lineage guarantee. The page reader must resolve each older
    /// segment it actually needs; complete-history operations use `has_history_projection`.
    pub async fn has_bounded_history_root_projection(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<bool> {
        Ok(self
            .paginated_root_projection_sizes(thread_id)
            .await?
            .is_some_and(|(actual, projected)| actual == projected))
    }

    /// Attempts a source-backed page when a complete root projection checkpoint exists.
    ///
    /// The source reader validates the referenced lineage rather than trusting the checkpoint.
    /// `None` leaves compatibility histories and roots without a checkpoint to their existing
    /// readers.
    pub async fn try_list_projected_source_turns(
        &self,
        params: &crate::ListTurnsParams,
    ) -> ThreadStoreResult<Option<crate::TurnPage>> {
        if self
            .paginated_root_projection_sizes(params.thread_id)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        thread_history::try_list_source_backed_turns(self, params).await
    }

    /// Attempts a source-verified item page when a complete root checkpoint exists.
    pub async fn try_list_projected_source_items(
        &self,
        params: &crate::ListItemsParams,
    ) -> ThreadStoreResult<Option<crate::ItemPage>> {
        if self
            .paginated_root_projection_sizes(params.thread_id)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        thread_history::try_list_uncertified_turn_items(self, params).await
    }

    /// Attempts one source-verified item snapshot for all selected turns.
    pub async fn try_source_backed_full_turn_items(
        &self,
        thread_id: ThreadId,
        turn_ids: &[String],
    ) -> ThreadStoreResult<Option<HashMap<String, Vec<crate::StoredThreadItem>>>> {
        thread_history::try_source_backed_full_turn_items(self, thread_id, turn_ids).await
    }

    /// Attempts to derive both resume cursors from the same verified source lineage.
    pub async fn try_projected_source_resume_backwards_cursors(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Option<(Option<String>, Option<String>)>> {
        if self
            .paginated_root_projection_sizes(thread_id)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        thread_history::try_source_resume_backwards_cursors(self, thread_id).await
    }

    async fn paginated_root_projection_sizes(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Option<(u64, u64)>> {
        let Some(resolved) =
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        else {
            return Ok(None);
        };
        let Some(projection) = thread_history::projection_state(self, resolved.rollout_id).await?
        else {
            return Ok(None);
        };
        if !projection.lineage_complete
            || resolved
                .path
                .extension()
                .and_then(|extension| extension.to_str())
                != Some("jsonl")
        {
            return Ok(None);
        }
        let session_meta = match resolved.authenticated_session_meta {
            Some(meta) => meta,
            None => {
                codex_rollout::read_session_meta_line_exact(&resolved.path)
                    .await
                    .map_err(|error| ThreadStoreError::Internal {
                        message: format!("failed to read selected rollout metadata: {error}"),
                    })?
                    .meta
            }
        };
        if session_meta.id != thread_id
            || session_meta.history_mode != ThreadHistoryMode::Paginated
            || session_meta.attached_thread
        {
            return Ok(None);
        }
        Ok(tokio::fs::metadata(&resolved.path)
            .await
            .ok()
            .map(|metadata| (metadata.len(), projection.next_byte_offset)))
    }

    /// Attempts a source-verified, turn-specific page without rebuilding history projections.
    pub async fn try_list_uncertified_turn_items(
        &self,
        params: &crate::ListItemsParams,
    ) -> ThreadStoreResult<Option<crate::ItemPage>> {
        thread_history::try_list_uncertified_turn_items(self, params).await
    }

    /// Returns whether the already-validated Paginated rollout has a complete projection at the
    /// supplied durable byte boundary.
    pub(super) async fn has_complete_history_projection_at(
        &self,
        rollout_id: RolloutId,
        end_byte_offset: u64,
    ) -> ThreadStoreResult<bool> {
        let Some(projection_state) = thread_history::projection_state(self, rollout_id).await?
        else {
            return Ok(false);
        };
        Ok(projection_state.lineage_complete
            && projection_state.next_byte_offset == end_byte_offset)
    }

    /// Rebuilds one complete same-thread Paginated projection and publishes it atomically.
    ///
    /// Callers that serve interactive requests should use
    /// [`Self::schedule_history_projection_rebuild`] instead. This method waits for the complete
    /// lineage scan and exists for startup maintenance, explicit repair, and deterministic tests.
    pub async fn rebuild_history_projection(&self, thread_id: ThreadId) -> ThreadStoreResult<bool> {
        projection_rebuild::rebuild_waiting(self, thread_id).await
    }

    /// Rebuilds the complete graph so its optional item-coverage certificate can be published.
    pub async fn rebuild_history_projection_with_certificate(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<bool> {
        projection_rebuild::rebuild_waiting_with_certificate(self, thread_id).await
    }

    /// Prepares a full-graph certificate after the initial bounded page has returned.
    pub fn schedule_history_projection_certificate(&self, thread_id: ThreadId) {
        let store = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            let result = async {
                let Some(selected) =
                    thread_rollout_resolver::resolve_current_including_archived(&store, thread_id)
                        .await?
                else {
                    return Ok::<_, ThreadStoreError>(());
                };
                if thread_history::certificate_is_current(
                    &store,
                    selected.rollout_id,
                    &selected.path,
                )
                .await?
                {
                    return Ok(());
                }
                let metadata = tokio::fs::metadata(&selected.path).await.map_err(|error| {
                    ThreadStoreError::Internal {
                        message: format!("failed to inspect certificate source: {error}"),
                    }
                })?;
                let modified = metadata
                    .modified()
                    .map_err(|error| ThreadStoreError::Internal {
                        message: format!("failed to inspect certificate source time: {error}"),
                    })?;
                let generation = (selected.rollout_id, metadata.len(), modified);
                {
                    let mut attempts = store
                        .projection_certificate_attempts
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if attempts.get(&thread_id).is_some_and(|attempt| {
                        (attempt.0, attempt.1, attempt.2) == generation
                            && attempt.3.elapsed() < std::time::Duration::from_secs(60)
                    }) {
                        return Ok(());
                    }
                    attempts.insert(
                        thread_id,
                        (
                            generation.0,
                            generation.1,
                            generation.2,
                            std::time::Instant::now(),
                        ),
                    );
                }
                if let Err(error) =
                    projection_rebuild::rebuild_waiting_with_certificate(&store, thread_id).await
                {
                    store
                        .projection_certificate_attempts
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&thread_id);
                    return Err(error);
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%thread_id, %error, "background history certificate rebuild failed");
            }
        });
    }

    /// Starts a single delayed projection rebuild without blocking the current request.
    pub async fn schedule_history_projection_rebuild(&self, thread_id: ThreadId) {
        projection_rebuild::schedule(self.clone(), thread_id).await;
    }

    /// Returns the exact durable ordinal and byte offset of a projected thread.
    pub async fn projected_history_position(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Option<HistoryPosition>> {
        let Some(resolved) =
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        else {
            return Ok(None);
        };
        Ok(thread_history::projection_state(self, resolved.rollout_id)
            .await?
            .map(|state| HistoryPosition {
                thread_id: resolved.rollout_id,
                end_ordinal_exclusive: state.next_ordinal,
                end_byte_offset: state.next_byte_offset,
            }))
    }

    /// Finds images owned by a thread even when an earlier deletion already removed its rollout.
    pub async fn has_owned_thread_images(&self, thread_id: ThreadId) -> ThreadStoreResult<bool> {
        codex_rollout::has_thread_images(self.config.codex_home.as_path(), &[thread_id])
            .await
            .map_err(|err| ThreadStoreError::Internal {
                message: format!("failed to inspect thread images: {err}"),
            })
    }

    async fn thread_history_db(&self) -> ThreadStoreResult<&sqlx::SqlitePool> {
        if self.state_db.is_none() {
            return Err(ThreadStoreError::Unsupported {
                operation: "paginated_history",
            });
        }
        self.thread_history_db
            .get_or_try_init(|| async {
                let pool = codex_state::open_thread_history_db(&self.config.sqlite)
                    .await
                    .map_err(|err| ThreadStoreError::Internal {
                        message: format!("failed to open thread history database: {err}"),
                    })?;
                thread_history::ensure_projection_integrity_triggers(&pool).await?;
                Ok(pool)
            })
            .await
    }

    /// Read a local rollout-backed thread by path.
    pub async fn read_thread_by_rollout_path(
        &self,
        rollout_path: PathBuf,
        include_archived: bool,
        include_history: bool,
    ) -> ThreadStoreResult<StoredThread> {
        read_thread::read_thread_by_rollout_path(
            self,
            rollout_path,
            include_archived,
            include_history,
        )
        .await
    }

    /// Return the live local rollout path for legacy local-only code paths.
    pub async fn live_rollout_path(&self, thread_id: ThreadId) -> ThreadStoreResult<PathBuf> {
        live_writer::rollout_path(self, thread_id).await
    }

    /// Returns a new live writer's creation timestamp without materializing its rollout.
    pub(crate) async fn live_creation_timestamp(&self, thread_id: ThreadId) -> Option<String> {
        self.live_recorders
            .lock()
            .await
            .get(&thread_id)?
            .recorder
            .creation_timestamp()
            .map(str::to_owned)
    }

    /// Select only materialized rollout inputs without creating a file for untouched threads.
    pub(crate) async fn feedback_rollout_path(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Option<PathBuf>> {
        let (recorder, _, _, _) = live_writer::live_writer_parts(self, thread_id).await?;
        if recorder
            .unpersisted_session_meta()
            .await
            .map_err(|error| ThreadStoreError::Internal {
                message: error.to_string(),
            })?
            .is_some()
        {
            return Ok(None);
        }
        // Keep the path even if a materialized file was deleted: collection must report that error.
        Ok(Some(recorder.rollout_path().to_path_buf()))
    }

    /// Avoids history preflight when another process already owns the source. This check is
    /// advisory: repair and freezing still acquire their own authoritative writer reservation.
    async fn check_snapshot_writer_available(&self, thread_id: ThreadId) -> ThreadStoreResult<()> {
        let _writer = self.live_writer_locks.lock(thread_id).await;
        if !self.live_recorders.lock().await.contains_key(&thread_id) {
            drop(self.acquire_writer_lock(thread_id)?);
        }
        Ok(())
    }

    /// Freezes the thread's current prefix and installs a reference-backed continuation.
    pub async fn freeze_thread_segment(
        &self,
        thread_id: ThreadId,
        params: FreezeRolloutSegmentParams,
    ) -> ThreadStoreResult<FrozenRolloutSegment> {
        if params.is_snapshot() {
            self.check_snapshot_writer_available(thread_id).await?;
        }
        let source = if params.is_snapshot() {
            thread_rollout_resolver::resolve_current_including_archived_read_only(self, thread_id)
                .await?
        } else {
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        };
        let Some(source) = source else {
            // A deferred live recorder is intentionally pathless until the freeze operation makes
            // it durable. The segment implementation already owns that transition; there is no
            // persisted history to inspect for the compatibility repair beforehand.
            return segment::freeze_thread_segment(self, thread_id, params).await;
        };
        // Rotation stabilizes the active rollout's bounded reference window. History-base
        // ancestors are repaired by operations that replay them; traversing the complete lineage
        // here makes repeated rotations rescan every older immutable segment.
        let history_access = goal_supervisor_runtime_repair::repair_selected_history_before_access(
            self,
            thread_id,
            source.path.as_path(),
            goal_supervisor_runtime_repair::RepairAccess::Recent,
        )
        .await?;
        match history_access.writer_reservation() {
            Some(reservation) => {
                segment::freeze_thread_segment_reserved(
                    self,
                    thread_id,
                    params,
                    /*expected_rollout_id*/ None,
                    reservation,
                )
                .await
            }
            None => segment::freeze_thread_segment(self, thread_id, params).await,
        }
    }

    /// Freezes a thread only while the expected physical rollout remains selected.
    pub async fn freeze_thread_segment_for_rollout(
        &self,
        thread_id: ThreadId,
        expected_rollout_id: codex_protocol::RolloutId,
        params: FreezeRolloutSegmentParams,
    ) -> ThreadStoreResult<FrozenRolloutSegment> {
        if params.is_snapshot() {
            self.check_snapshot_writer_available(thread_id).await?;
        }
        let source = if params.is_snapshot() {
            thread_rollout_resolver::resolve_current_including_archived_read_only(self, thread_id)
                .await?
        } else {
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id).await?
        }
        .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if source.rollout_id != expected_rollout_id {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "rollout path does not select the current rollout for thread {thread_id}"
                ),
            });
        }
        let history_access = goal_supervisor_runtime_repair::repair_selected_history_before_access(
            self,
            thread_id,
            source.path.as_path(),
            goal_supervisor_runtime_repair::RepairAccess::Recent,
        )
        .await?;
        match history_access.writer_reservation() {
            Some(reservation) => {
                segment::freeze_thread_segment_reserved(
                    self,
                    thread_id,
                    params,
                    Some(expected_rollout_id),
                    reservation,
                )
                .await
            }
            None => {
                segment::freeze_thread_segment_for_rollout(
                    self,
                    thread_id,
                    params,
                    Some(expected_rollout_id),
                )
                .await
            }
        }
    }

    /// Freezes a paginated fork without reading history excluded from its response.
    pub async fn prepare_fork_without_response_history(
        &self,
        params: PrepareForkParams,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_without_response_history(self, params).await
    }

    /// Prepares the selected paginated fork without reading history excluded from its response.
    /// Ephemeral context-only forks do not freeze the source rollout.
    pub async fn prepare_fork_without_response_history_for_rollout(
        &self,
        params: PrepareForkParams,
        expected_rollout_id: codex_protocol::RolloutId,
        ephemeral_context_only: bool,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_without_response_history_for_rollout(
            self,
            params,
            expected_rollout_id,
            ephemeral_context_only,
        )
        .await
    }

    /// Captures model context for an ephemeral child without preparing response history.
    ///
    /// The caller must not use `response_history` to synthesize a fork interruption or persist a
    /// child reference. The returned reservation keeps the source alive while it starts.
    pub async fn prepare_ephemeral_model_context_for_rollout(
        &self,
        thread_id: ThreadId,
        expected_rollout_id: codex_protocol::RolloutId,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(thread_id).await?;
        paginated_fork::prepare_ephemeral_model_context_for_rollout(
            self,
            PrepareForkParams {
                thread_id,
                boundary: crate::ForkBoundary::Latest,
            },
            expected_rollout_id,
        )
        .await
    }

    /// Prepares a latest fork using a verified complete, in-memory source model context.
    pub async fn prepare_fork_with_model_context(
        &self,
        params: PrepareForkParams,
        model_context: Arc<Vec<ResponseItemEnvelope>>,
        expected_position: HistoryPosition,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_with_model_context(self, params, model_context, expected_position)
            .await
    }

    /// Prepares the selected latest fork using a verified in-memory source model context.
    pub async fn prepare_fork_with_model_context_for_rollout(
        &self,
        params: PrepareForkParams,
        model_context: Arc<Vec<ResponseItemEnvelope>>,
        expected_position: HistoryPosition,
        expected_rollout_id: codex_protocol::RolloutId,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_with_model_context_for_rollout(
            self,
            params,
            model_context,
            expected_position,
            expected_rollout_id,
        )
        .await
    }

    /// Prepares a latest side fork without materializing projected response turns.
    pub async fn prepare_fork_without_response_history_with_model_context(
        &self,
        params: PrepareForkParams,
        model_context: Arc<Vec<ResponseItemEnvelope>>,
        expected_position: HistoryPosition,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_without_response_history_with_model_context(
            self,
            params,
            model_context,
            expected_position,
        )
        .await
    }

    /// Prepares the selected latest side fork without materializing projected response turns.
    /// Ephemeral context-only forks do not freeze the source rollout.
    pub async fn prepare_fork_without_response_history_with_model_context_for_rollout(
        &self,
        params: PrepareForkParams,
        model_context: Arc<Vec<ResponseItemEnvelope>>,
        expected_position: HistoryPosition,
        expected_rollout_id: codex_protocol::RolloutId,
        ephemeral_context_only: bool,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_without_response_history_with_model_context_for_rollout(
            self,
            params,
            model_context,
            expected_position,
            expected_rollout_id,
            ephemeral_context_only,
        )
        .await
    }

    /// Discard a derived legacy projection without modifying canonical rollout history.
    pub async fn discard_segmented_legacy_projection(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<()> {
        let resolved = thread_rollout_resolver::resolve_current_including_archived(self, thread_id)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        thread_history::delete_thread(self, resolved.rollout_id).await
    }

    /// Returns the selected physical rollout ID while callers hold any required lifecycle guard.
    pub async fn current_rollout_id(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<Option<codex_protocol::RolloutId>> {
        Ok(
            thread_rollout_resolver::resolve_current_including_archived(self, thread_id)
                .await?
                .map(|resolved| resolved.rollout_id),
        )
    }

    /// Prepares a fork only if `expected_rollout_id` remains selected under the lifecycle guard.
    pub async fn prepare_fork_for_rollout(
        &self,
        params: PrepareForkParams,
        expected_rollout_id: codex_protocol::RolloutId,
    ) -> ThreadStoreResult<PreparedFork> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        paginated_fork::prepare_for_rollout(self, params, expected_rollout_id).await
    }

    /// Captures owned Legacy records without taking the selected source's writer lease.
    /// This fallback does not migrate, persist, or publish metadata for the source.
    pub async fn capture_external_legacy_fork(
        &self,
        thread_id: ThreadId,
        expected_rollout_id: Option<codex_protocol::RolloutId>,
    ) -> ThreadStoreResult<PreparedFork> {
        segment::capture_external_legacy_fork(self, thread_id, expected_rollout_id).await
    }

    /// Copies a Latest Paginated fork after the caller observes the selected source's writer
    /// conflict. Unlike normal fork preparation, this reads every selected finite lineage prefix
    /// without repairing, publishing, or acquiring writer ownership for the source.
    pub async fn capture_external_paginated_fork(
        &self,
        thread_id: ThreadId,
        expected_rollout_id: codex_protocol::RolloutId,
        include_turns: bool,
    ) -> ThreadStoreResult<PreparedFork> {
        segment::capture_external_paginated_fork(
            self,
            thread_id,
            expected_rollout_id,
            include_turns,
        )
        .await
    }

    /// Prevents deletion, archive, and unarchive while a new child reference is initialized.
    pub async fn reserve_thread_lifecycle(
        &self,
        thread_id: ThreadId,
    ) -> crate::ThreadLifecycleReservation {
        crate::ThreadLifecycleReservation::new(
            self.live_writer_locks.reserve_lifecycle(thread_id).await,
        )
    }

    /// Keeps a prepared source alive across processes without transferring write authority.
    /// The caller must already retain its `PreparedFork` lifecycle reservation. Only the process
    /// owning the live source may admit fork readers; ordinary writers still require exclusivity.
    pub async fn reserve_exported_fork(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<impl std::fmt::Debug + Send + 'static> {
        let _writer = self.live_writer_locks.lock(thread_id).await;
        let (recorder, _, _, _) = live_writer::live_writer_parts(self, thread_id).await?;
        // Drain even commands left behind by a cancelled append before a fallible conversion.
        recorder
            .flush()
            .await
            .map_err(|error| ThreadStoreError::Internal {
                message: format!(
                    "failed to flush fork source before sharing its reservation: {error}"
                ),
            })?;
        let (result, unreserved) = {
            let mut recorders = self.live_recorders.lock().await;
            let entry = recorders
                .get(&thread_id)
                .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
            let result = entry.writer_lock.share_for_fork();
            let unreserved = if entry.writer_lock.is_reserved() {
                None
            } else {
                recorders.remove(&thread_id)
            };
            (result, unreserved)
        };
        if let Some(entry) = unreserved {
            // Keep per-thread serialization until the unauthorized recorder has stopped. The
            // registry mutex is released before waiting so unrelated writers remain available.
            entry
                .recorder
                .discard()
                .await
                .map_err(|error| ThreadStoreError::Internal {
                    message: error.to_string(),
                })?;
        }
        result.map_err(writer_lock_error)?;
        self.writer_lock_coordinator
            .acquire_fork_reader(thread_id)
            .map_err(writer_lock_error)
    }

    /// Acquires independent deletion protection before validating an imported immutable snapshot.
    /// The returned lease must survive until the new child's history reference has been flushed.
    pub async fn reserve_imported_fork(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<impl std::fmt::Debug + Send + 'static> {
        let lifecycle = self.reserve_thread_lifecycle(thread_id).await;
        let reader = self
            .writer_lock_coordinator
            .acquire_fork_reader(thread_id)
            .map_err(writer_lock_error)?;
        Ok((lifecycle, reader))
    }

    pub(crate) async fn create_live_thread(
        &self,
        params: CreateThreadParams,
        git_info: Option<GitInfo>,
    ) -> ThreadStoreResult<(Option<chrono::DateTime<chrono::Utc>>, LocalWriterId)> {
        let thread_id = params.thread_id;
        let writer =
            live_writer::create_thread(self, params, RolloutGitInfo::Captured(git_info)).await?;
        let created_at = self
            .live_creation_timestamp(thread_id)
            .await
            .as_deref()
            .and_then(crate::thread_metadata_sync::parse_session_timestamp);
        Ok((created_at, writer))
    }

    pub(crate) async fn resume_live_thread(
        &self,
        params: ResumeThreadParams,
    ) -> ThreadStoreResult<(Arc<Vec<RolloutItem>>, LocalWriterId)> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        live_writer::resume_thread(self, params).await
    }

    pub(crate) async fn append_live_items(
        &self,
        params: AppendThreadItemsParams,
        writer: &LocalWriterId,
    ) -> ThreadStoreResult<()> {
        live_writer::append_items(self, params, Some(writer)).await
    }

    pub(crate) async fn live_persistence_mode(
        &self,
        thread_id: ThreadId,
    ) -> Option<ThreadPersistenceMode> {
        self.live_recorders
            .lock()
            .await
            .get(&thread_id)
            .map(|entry| entry.persistence_mode)
    }

    pub(super) async fn ensure_live_recorder_absent(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<()> {
        if self.live_recorders.lock().await.contains_key(&thread_id) {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!("thread {thread_id} already has a live local writer"),
            });
        }
        Ok(())
    }

    fn acquire_writer_lock(&self, thread_id: ThreadId) -> ThreadStoreResult<WriterLockGuard> {
        self.writer_lock_coordinator
            .acquire(thread_id)
            .map(Arc::new)
            .map_err(writer_lock_error)
    }

    async fn acquire_writer_locks(
        &self,
        thread_ids: &[ThreadId],
    ) -> ThreadStoreResult<Vec<WriterLockGuard>> {
        let mut writer_locks = Vec::with_capacity(thread_ids.len());
        for &thread_id in thread_ids {
            if self.live_recorders.lock().await.contains_key(&thread_id) {
                continue;
            }
            writer_locks.push(self.acquire_writer_lock(thread_id)?);
        }
        Ok(writer_locks)
    }

    async fn acquire_destructive_writer_locks(
        &self,
        thread_ids: &[ThreadId],
    ) -> ThreadStoreResult<Vec<WriterLockGuard>> {
        for &thread_id in thread_ids {
            let recorder = match live_writer::live_writer_parts(self, thread_id).await {
                Ok((recorder, _, _, _)) => recorder,
                Err(ThreadStoreError::ThreadNotFound { thread_id: _ }) => continue,
                Err(error) => return Err(error),
            };
            recorder
                .flush()
                .await
                .map_err(|error| ThreadStoreError::Internal {
                    message: format!("failed to flush thread before exclusive deletion: {error}"),
                })?;
            let (result, unreserved) = {
                let mut recorders = self.live_recorders.lock().await;
                let entry = recorders
                    .get(&thread_id)
                    .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
                let result = entry.writer_lock.require_exclusive();
                let unreserved = if entry.writer_lock.is_reserved() {
                    None
                } else {
                    recorders.remove(&thread_id)
                };
                (result, unreserved)
            };
            if let Some(entry) = unreserved {
                // The caller retains this thread's writer mutex through recorder shutdown.
                entry
                    .recorder
                    .discard()
                    .await
                    .map_err(|error| ThreadStoreError::Internal {
                        message: error.to_string(),
                    })?;
            }
            result.map_err(|error| {
                if error.kind() == std::io::ErrorKind::WouldBlock {
                    ThreadStoreError::Conflict {
                        message: "thread history is reserved by an initializing fork".to_string(),
                    }
                } else {
                    writer_lock_error(error)
                }
            })?;
        }
        self.acquire_writer_locks(thread_ids).await
    }

    async fn reserve_rollout_writers(
        &self,
        thread_ids: &[ThreadId],
    ) -> ThreadStoreResult<RolloutWriterReservation> {
        let mut thread_ids = thread_ids.to_vec();
        thread_ids.sort_unstable_by_key(ThreadId::to_string);
        thread_ids.dedup();
        let mut in_process_guards = Vec::with_capacity(thread_ids.len());
        for &thread_id in &thread_ids {
            in_process_guards.push((thread_id, self.live_writer_locks.lock(thread_id).await));
        }
        let mut cross_process_guards = Vec::with_capacity(thread_ids.len());
        for &thread_id in &thread_ids {
            if self.live_recorders.lock().await.contains_key(&thread_id) {
                continue;
            }
            cross_process_guards.push((thread_id, self.acquire_writer_lock(thread_id)?));
        }
        Ok(RolloutWriterReservation {
            store_identity: Arc::as_ptr(&self.live_writer_locks) as usize,
            thread_ids,
            _in_process_guards: Arc::new(in_process_guards),
            cross_process_guards,
        })
    }

    /// Reserve newly discovered ancestors without waiting while another thread is already locked.
    async fn try_reserve_rollout_writers(
        &self,
        thread_ids: &[ThreadId],
    ) -> ThreadStoreResult<RolloutWriterReservation> {
        let mut thread_ids = thread_ids.to_vec();
        thread_ids.sort_unstable_by_key(ThreadId::to_string);
        thread_ids.dedup();
        let mut in_process_guards = Vec::with_capacity(thread_ids.len());
        for &thread_id in &thread_ids {
            in_process_guards.push((thread_id, self.live_writer_locks.try_lock(thread_id).await?));
        }
        let mut cross_process_guards = Vec::with_capacity(thread_ids.len());
        for &thread_id in &thread_ids {
            let recorder = self
                .live_recorders
                .lock()
                .await
                .get(&thread_id)
                .map(|entry| entry.recorder.clone());
            if let Some(recorder) = recorder {
                recorder
                    .flush()
                    .await
                    .map_err(|error| ThreadStoreError::Internal {
                        message: format!("failed to flush reserved rollout: {error}"),
                    })?;
                continue;
            }
            cross_process_guards.push((thread_id, self.acquire_writer_lock(thread_id)?));
        }
        Ok(RolloutWriterReservation {
            store_identity: Arc::as_ptr(&self.live_writer_locks) as usize,
            thread_ids,
            _in_process_guards: Arc::new(in_process_guards),
            cross_process_guards,
        })
    }

    async fn insert_live_recorder(
        &self,
        thread_id: ThreadId,
        recorder: RolloutRecorder,
        rollout_id: ThreadId,
        history_mode: ThreadHistoryMode,
        writer_lock: WriterLockGuard,
        persistence_mode: ThreadPersistenceMode,
    ) -> ThreadStoreResult<LocalWriterId> {
        match self.live_recorders.lock().await.entry(thread_id) {
            Entry::Occupied(entry) => Err(ThreadStoreError::InvalidRequest {
                message: format!("thread {} already has a live local writer", entry.key()),
            }),
            Entry::Vacant(entry) => {
                let writer_id = LocalWriterId {
                    lock: Arc::downgrade(&writer_lock),
                    write_failed: tokio::sync::watch::Sender::new(false),
                };
                entry.insert(LiveRecorderEntry {
                    recorder,
                    recovery: None,
                    write_failed: writer_id.write_failed.clone(),
                    rollout_id,
                    history_mode,
                    writer_lock,
                    realtime_seals: Arc::new(Mutex::new(RealtimeSeals::default())),
                    persistence_mode,
                    legacy_history_builder: Arc::new(Mutex::new(ThreadHistoryBuilder::new())),
                    legacy_history_projection_enabled: true,
                    legacy_history_builder_needs_rebuild: false,
                });
                Ok(writer_id)
            }
        }
    }

    async fn load_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreResult<StoredThreadHistory> {
        if let Ok(rollout_path) = live_writer::rollout_path(self, params.thread_id).await {
            if !params.include_archived
                && helpers::rollout_path_is_archived(
                    self.config.codex_home.as_path(),
                    rollout_path.as_path(),
                )
            {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!("thread {} is archived", params.thread_id),
                });
            }
            return read_thread::read_thread_by_rollout_path(
                self,
                rollout_path,
                /*include_archived*/ true,
                /*include_history*/ true,
            )
            .await?
            .history
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!("failed to load history for thread {}", params.thread_id),
            });
        }

        read_thread::read_thread(
            self,
            ReadThreadParams {
                thread_id: params.thread_id,
                include_archived: params.include_archived,
                include_history: true,
            },
        )
        .await?
        .history
        .ok_or_else(|| ThreadStoreError::Internal {
            message: format!("failed to load history for thread {}", params.thread_id),
        })
    }

    async fn read_thread_by_rollout_path_params(
        &self,
        params: ReadThreadByRolloutPathParams,
    ) -> ThreadStoreResult<StoredThread> {
        if params.include_history {
            let metadata = read_thread::read_thread_by_rollout_path(
                self,
                params.rollout_path.clone(),
                params.include_archived,
                false,
            )
            .await?;
            if let Some(selected) = thread_rollout_resolver::resolve_current_including_archived(
                self,
                metadata.thread_id,
            )
            .await?
                && let Some(requested_path) = metadata.rollout_path.as_deref()
                && codex_rollout::rollout_paths_match(requested_path, &selected.path).await
            {
                // Migration can change both the selected filename and its history format. Read
                // the resume snapshot after conversion, not before opening the migrated writer.
                self.await_automatic_rollout_migration(metadata.thread_id)
                    .await?;
                return read_thread::read_thread(
                    self,
                    ReadThreadParams {
                        thread_id: metadata.thread_id,
                        include_archived: params.include_archived,
                        include_history: true,
                    },
                )
                .await;
            }
        }
        read_thread::read_thread_by_rollout_path(
            self,
            params.rollout_path,
            params.include_archived,
            params.include_history,
        )
        .await
    }

    /// Both resume anchors refer to one validated rollout lineage. The page readers
    /// still enforce segment boundaries, item visibility and cursor encoding.
    pub async fn resume_backwards_cursors(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<(Option<String>, Option<String>)> {
        let head = self.read_history_head(thread_id).await?;
        Ok((head.turns_backwards_cursor, head.items_backwards_cursor))
    }

    /// The app-server checks the history mode before listing turns. Let this first
    /// migration decision prepare the same verified scan the page will need.
    pub async fn read_thread_metadata_for_turn_page(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<StoredThread> {
        let params = ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        };
        if let Some(thread) =
            rollout_migration::try_read_paginated_fork_metadata(self, &params).await
        {
            return Ok(thread);
        }
        self.await_automatic_rollout_migration_for_history_page(thread_id)
            .await?;
        read_thread::read_thread(self, params).await
    }

    /// Lists projection-backed turns without enabling app-server routing yet.
    pub async fn list_turns(&self, params: ListTurnsParams) -> ThreadStoreResult<TurnPage> {
        self.await_automatic_rollout_migration_for_history_page(params.thread_id)
            .await?;
        thread_history::list_turns(self, params, thread_history::TurnReadOptions::default()).await
    }

    /// Reads each completed turn's source position in the same snapshot as its summary.
    pub async fn list_turns_with_sources(
        &self,
        params: ListTurnsParams,
        turn_id: Option<&str>,
        images: ImageHydration,
    ) -> ThreadStoreResult<TurnPage> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        let options = thread_history::TurnReadOptions {
            include_sources: true,
            turn_id,
            images,
        };
        thread_history::list_turns(self, params, options).await
    }

    /// Reads each completed turn's source position in the same snapshot as its summary.
    pub async fn list_turns_with_sources(
        &self,
        params: ListTurnsParams,
        turn_id: Option<&str>,
    ) -> ThreadStoreResult<TurnPage> {
        self.await_automatic_rollout_migration_for_history_page(params.thread_id)
            .await?;
        let options = thread_history::TurnReadOptions {
            include_sources: self.turn_metadata_enabled().await,
            turn_id,
        };
        let page = thread_history::list_turns_with_options(self, params, options).await?;
        if let Some(turn_id) = turn_id
            && page.turns.is_empty()
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!("turn not found: {turn_id}"),
            });
        }
        Ok(page)
    }

    /// Prepares migration and the history index used by Paginated resume cursors.
    pub async fn prepare_paginated_resume_history(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<()> {
        let build = self.page_index_build(thread_id).await;
        self.await_automatic_rollout_migration_for_history_page(thread_id)
            .await?;
        let cutoffs = build.lock().await;
        thread_history::verify_overflow_before_resume(self, thread_id, &cutoffs).await
    }

    /// Read indexed segmented legacy turns without changing the legacy cursor.
    pub async fn list_segmented_legacy_turns(
        &self,
        params: ListTurnsParams,
    ) -> ThreadStoreResult<Option<TurnPage>> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        thread_history::list_segmented_legacy_turns(self, params).await
    }

    /// Read an existing legacy index without backfilling history during initial navigation.
    pub async fn list_existing_segmented_legacy_turns(
        &self,
        params: ListTurnsParams,
    ) -> ThreadStoreResult<Option<TurnPage>> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        thread_history::list_existing_segmented_legacy_turns(self, params).await
    }

    /// Reports whether a complete legacy index exists without triggering a history backfill.
    pub async fn has_complete_segmented_legacy_projection(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreResult<bool> {
        thread_history::has_complete_segmented_legacy_projection(self, thread_id).await
    }

    /// Lists items with all image references resolved.
    pub async fn list_items(&self, params: ListItemsParams) -> ThreadStoreResult<ItemPage> {
        self.list_items_with_images(params, ImageHydration::Eager)
            .await
    }

    /// Selects which images to load before projecting an item page or reading a single image.
    /// Only eager pages can be returned to a client without further processing.
    pub async fn list_items_with_images(
        &self,
        params: ListItemsParams,
        images: ImageHydration,
    ) -> ThreadStoreResult<ItemPage> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        thread_history::list_items(self, params, images).await
    }

    /// Reads the independent realtime projection without starting a runtime.
    pub async fn list_realtime(
        &self,
        params: crate::ListRealtimeParams,
    ) -> ThreadStoreResult<crate::RealtimePage> {
        thread_history::list_realtime(self, params).await
    }

    /// Lists bounded ordinary and realtime items from the rollout projection.
    pub async fn list_timeline(
        &self,
        params: ListTimelineParams,
    ) -> ThreadStoreResult<TimelinePage> {
        thread_history::list_timeline(self, params).await
    }

    /// Hydrate indexed segmented legacy items without exposing paginated history.
    pub async fn list_segmented_legacy_items(
        &self,
        params: ListItemsParams,
    ) -> ThreadStoreResult<Option<ItemPage>> {
        self.await_automatic_rollout_migration(params.thread_id)
            .await?;
        thread_history::list_segmented_legacy_items(self, params).await
    }

    /// Searches projection-backed visible messages within one paginated thread.
    pub async fn search_thread_occurrences(
        &self,
        params: SearchThreadOccurrencesParams,
    ) -> ThreadStoreResult<ThreadOccurrenceSearchPage> {
        thread_history::search_thread_occurrences(self, params).await
    }
}

impl ThreadStore for LocalThreadStore {
    fn seal_realtime_items(
        &self,
        thread_id: ThreadId,
        items: Vec<RealtimeItem>,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { live_writer::seal_realtime_items(self, thread_id, items).await })
    }

    fn seal_realtime_input(
        &self,
        thread_id: ThreadId,
        frames: Vec<RealtimeItem>,
        input: ResponseItemEnvelope,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(
            async move { live_writer::seal_realtime_input(self, thread_id, frames, input).await },
        )
    }

    fn model_ids(&self) -> ThreadStoreResult<Arc<dyn codex_state::SessionModelIdStore>> {
        let state_db = self
            .state_db
            .clone()
            .ok_or_else(|| ThreadStoreError::Internal {
                message: "session model IDs require an initialized state database".into(),
            })?;
        Ok(state_db)
    }

    fn default_history_mode(&self) -> ThreadHistoryMode {
        ThreadHistoryMode::Paginated
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn create_thread(&self, params: CreateThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            live_writer::create_thread(self, params, RolloutGitInfo::CollectOnWrite)
                .await
                .map(drop)
        })
    }

    fn create_thread_with_git_info(
        &self,
        params: CreateThreadParams,
        git_info: Option<GitInfo>,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            live_writer::create_thread(self, params, RolloutGitInfo::Captured(git_info))
                .await
                .map(drop)
        })
    }

    fn create_thread_with_created_at(
        &self,
        params: CreateThreadParams,
        git_info: Option<GitInfo>,
    ) -> ThreadStoreFuture<'_, Option<chrono::DateTime<chrono::Utc>>> {
        Box::pin(async move {
            self.create_live_thread(params, git_info)
                .await
                .map(|(time, _)| time)
        })
    }

    fn stage_pending_thread_metadata(
        &self,
        thread_id: ThreadId,
        patch: ThreadMetadataPatch,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            if self.state_db.is_none() {
                return Err(ThreadStoreError::InvalidRequest {
                    message: "pending thread metadata requires a state db".to_string(),
                });
            }
            if patch.rollout_path.is_some() {
                return Err(ThreadStoreError::InvalidRequest {
                    message: "pending thread metadata cannot set rollout_path".to_string(),
                });
            }
            self.pending_thread_metadata.stage(thread_id, patch).await
        })
    }

    fn read_pending_thread_metadata(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreFuture<'_, Option<ThreadMetadataPatch>> {
        Box::pin(async move {
            Ok(self
                .pending_thread_metadata
                .lock(thread_id)
                .await
                .and_then(|metadata| metadata.clone()))
        })
    }

    fn remove_pending_thread_metadata(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            self.pending_thread_metadata.remove(thread_id).await;
            Ok(())
        })
    }

    fn resume_thread(
        &self,
        params: ResumeThreadParams,
    ) -> ThreadStoreFuture<'_, Arc<Vec<RolloutItem>>> {
        Box::pin(async move {
            self.resume_live_thread(params)
                .await
                .map(|(history, _)| history)
        })
    }

    fn append_items(&self, params: AppendThreadItemsParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { live_writer::append_items(self, params, None).await })
    }

    fn persist_segment_checkpoint(
        &self,
        thread_id: ThreadId,
        params: FreezeRolloutSegmentParams,
    ) -> Pin<Box<dyn Future<Output = SegmentCheckpointPersistenceOutcome> + Send + '_>> {
        Box::pin(async move { segment::persist_segment_checkpoint(self, thread_id, params).await })
    }

    fn persist_thread(
        &self,
        thread_id: ThreadId,
        context: PersistContext,
    ) -> ThreadStoreFuture<'_, ()> {
        if context == PersistContext::SubagentSpawn {
            return Box::pin(async { Ok(()) });
        }
        Box::pin(async move {
            if context == PersistContext::ThreadPreparation {
                live_writer::flush_thread(self, thread_id).await
            } else {
                live_writer::persist_thread(self, thread_id).await
            }
        })
    }

    fn flush_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { live_writer::flush_thread(self, thread_id).await })
    }

    fn shutdown_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { live_writer::shutdown_thread(self, thread_id).await })
    }

    fn discard_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { live_writer::discard_thread(self, thread_id).await })
    }

    fn load_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, StoredThreadHistory> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            LocalThreadStore::load_history(self, params).await
        })
    }

    fn read_session_meta(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, SessionMeta> {
        Box::pin(read_thread::read_session_meta(self, params))
    }

    fn load_latest_model_context(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, StoredModelContext> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            model_context::load_latest_model_context(self, params).await
        })
    }

    fn load_latest_fork_settings(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreFuture<'_, Vec<RolloutItem>> {
        Box::pin(model_context::load_latest_fork_settings(self, thread_id))
    }

    fn read_original_history(
        &self,
        thread_id: ThreadId,
        request: crate::OriginalHistoryRequest,
    ) -> ThreadStoreFuture<'_, crate::OriginalHistoryRead> {
        Box::pin(original_history::read(self, thread_id, request))
    }

    fn is_model_context_current(
        &self,
        params: LoadThreadHistoryParams,
        revision: String,
    ) -> ThreadStoreFuture<'_, bool> {
        Box::pin(async move {
            let resolved = if params.include_archived {
                thread_rollout_resolver::resolve_current_including_archived(self, params.thread_id)
                    .await?
            } else {
                thread_rollout_resolver::resolve_current(self, params.thread_id).await?
            };
            let Some(resolved) = resolved else {
                return Ok(false);
            };
            Ok(history_revision::read(&resolved.path).await.as_ref() == Some(&revision))
        })
    }

    fn prepare_fork(&self, params: PrepareForkParams) -> ThreadStoreFuture<'_, PreparedFork> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            paginated_fork::prepare(self, params).await
        })
    }

    fn revert_thread(&self, params: RevertThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            revert_thread::revert(self, params).await
        })
    }

    fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move {
            if !params.include_history
                && let Some(thread) =
                    rollout_migration::try_read_paginated_fork_metadata(self, &params).await
            {
                return Ok(thread);
            }
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            read_thread::read_thread(self, params).await
        })
    }

    fn read_threads(&self, params: ReadThreadsParams) -> ThreadStoreFuture<'_, Vec<StoredThread>> {
        Box::pin(async move { read_thread::read_threads(self, params).await })
    }

    fn read_thread_by_rollout_path(
        &self,
        params: ReadThreadByRolloutPathParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(LocalThreadStore::read_thread_by_rollout_path_params(
            self, params,
        ))
    }

    fn list_threads(&self, params: ListThreadsParams) -> ThreadStoreFuture<'_, ThreadPage> {
        Box::pin(async move { list_threads::list_threads(self, params).await })
    }

    fn supports_thread_sections(&self) -> bool {
        self.state_db.is_some()
    }

    fn list_thread_sections(
        &self,
        params: ListThreadSectionsParams,
    ) -> ThreadStoreFuture<'_, StoredThreadSectionsPage> {
        Box::pin(async move { thread_sections::list_thread_sections(self, params).await })
    }

    fn create_thread_section(
        &self,
        params: CreateThreadSectionParams,
    ) -> ThreadStoreFuture<'_, StoredThreadSection> {
        Box::pin(async move { thread_sections::create_thread_section(self, params).await })
    }

    fn rename_thread_section(
        &self,
        params: RenameThreadSectionParams,
    ) -> ThreadStoreFuture<'_, Option<StoredThreadSection>> {
        Box::pin(async move { thread_sections::rename_thread_section(self, params).await })
    }

    fn delete_thread_section(
        &self,
        params: DeleteThreadSectionParams,
    ) -> ThreadStoreFuture<'_, bool> {
        Box::pin(async move { thread_sections::delete_thread_section(self, params).await })
    }

    fn supports_thread_attachments(&self) -> bool {
        self.state_db.is_some()
    }

    fn copy_thread_attachments(
        &self,
        source_thread_id: ThreadId,
        destination_thread_id: ThreadId,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            thread_attachments::copy_thread_attachments(
                self,
                source_thread_id,
                destination_thread_id,
            )
            .await
        })
    }

    fn add_thread_attachment(
        &self,
        params: AddThreadAttachmentParams,
    ) -> ThreadStoreFuture<'_, AddThreadAttachmentOutcome> {
        Box::pin(async move { thread_attachments::add_thread_attachment(self, params).await })
    }

    fn list_thread_attachments(
        &self,
        params: ListThreadAttachmentsParams,
    ) -> ThreadStoreFuture<'_, ThreadAttachmentPage> {
        Box::pin(async move { thread_attachments::list_thread_attachments(self, params).await })
    }

    fn list_thread_attachment_threads(
        &self,
        params: ListThreadAttachmentThreadsParams,
    ) -> ThreadStoreFuture<'_, ThreadAttachmentOwnerPage> {
        Box::pin(
            async move { thread_attachments::list_thread_attachment_threads(self, params).await },
        )
    }

    fn remove_thread_attachment(
        &self,
        params: RemoveThreadAttachmentParams,
    ) -> ThreadStoreFuture<'_, RemoveThreadAttachmentOutcome> {
        Box::pin(async move { thread_attachments::remove_thread_attachment(self, params).await })
    }

    fn supports_projects(&self) -> bool {
        self.state_db.is_some()
    }

    fn list_projects(
        &self,
        params: ListProjectsParams,
    ) -> ThreadStoreFuture<'_, StoredProjectsPage> {
        Box::pin(async move { projects::list_projects(self, params).await })
    }

    fn read_project(&self, project_id: String) -> ThreadStoreFuture<'_, Option<StoredProject>> {
        Box::pin(async move { projects::read_project(self, project_id).await })
    }

    fn create_project(&self, params: CreateProjectParams) -> ThreadStoreFuture<'_, CreatedProject> {
        Box::pin(async move { projects::create_project(self, params).await })
    }

    fn update_project(
        &self,
        params: UpdateProjectParams,
    ) -> ThreadStoreFuture<'_, Option<UpdatedProject>> {
        Box::pin(async move { projects::update_project(self, params).await })
    }

    fn move_project(
        &self,
        params: MoveProjectParams,
    ) -> ThreadStoreFuture<'_, Option<ProjectMoveOutcome>> {
        Box::pin(async move { projects::move_project(self, params).await })
    }

    fn delete_project(&self, project_id: String) -> ThreadStoreFuture<'_, Option<DeletedProject>> {
        Box::pin(async move { projects::delete_project(self, project_id).await })
    }

    fn realtime_frames_enabled(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, bool> {
        Box::pin(async move {
            if self.state_db.is_none() {
                return Ok(false);
            }
            // Legacy rollout migration rewrites rolled-back history. Enroll only once
            // the live thread is already paginated, so the realtime stream stays intact.
            let history_mode = self
                .live_recorders
                .lock()
                .await
                .get(&thread_id)
                .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?
                .history_mode;
            if history_mode != ThreadHistoryMode::Paginated {
                return Ok(false);
            }
            if self.realtime_frames_local_enabled.load(Ordering::Relaxed) {
                return Ok(true);
            }
            thread_history::has_canonical_realtime_session(self, thread_id).await
        })
    }

    fn supports_paginated_history_lists(&self) -> bool {
        self.state_db.is_some()
    }

    fn read_history_head(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ThreadHistoryHead> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(thread_id).await?;
            thread_history::read_history_head(self, thread_id).await
        })
    }

    fn list_turns(&self, params: ListTurnsParams) -> ThreadStoreFuture<'_, TurnPage> {
        Box::pin(LocalThreadStore::list_turns(self, params))
    }

    fn list_items(&self, params: ListItemsParams) -> ThreadStoreFuture<'_, ItemPage> {
        Box::pin(LocalThreadStore::list_items(self, params))
    }

    fn list_timeline(&self, params: ListTimelineParams) -> ThreadStoreFuture<'_, TimelinePage> {
        Box::pin(LocalThreadStore::list_timeline(self, params))
    }

    fn list_realtime(
        &self,
        params: crate::ListRealtimeParams,
    ) -> ThreadStoreFuture<'_, crate::RealtimePage> {
        Box::pin(LocalThreadStore::list_realtime(self, params))
    }

    fn load_realtime_session(
        &self,
        thread_id: ThreadId,
        realtime_session_id: String,
    ) -> ThreadStoreFuture<'_, Option<Vec<codex_protocol::realtime::RealtimeItem>>> {
        Box::pin(thread_history::load_realtime_session(
            self,
            thread_id,
            realtime_session_id,
        ))
    }

    fn load_realtime_session_head(
        &self,
        thread_id: ThreadId,
    ) -> ThreadStoreFuture<'_, Option<String>> {
        Box::pin(thread_history::load_realtime_session_head(self, thread_id))
    }

    fn search_threads(
        &self,
        params: SearchThreadsParams,
    ) -> ThreadStoreFuture<'_, ThreadSearchPage> {
        Box::pin(async move { search_threads::search_threads(self, params).await })
    }

    fn search_threads_observed(
        &self,
        params: SearchThreadsParams,
        observer: crate::ThreadSearchObserver,
    ) -> ThreadStoreFuture<'_, ThreadSearchPage> {
        Box::pin(search_threads::search_threads_observed(
            self, params, observer,
        ))
    }

    fn search_thread_occurrences(
        &self,
        params: SearchThreadOccurrencesParams,
    ) -> ThreadStoreFuture<'_, ThreadOccurrenceSearchPage> {
        Box::pin(LocalThreadStore::search_thread_occurrences(self, params))
    }

    fn update_thread_metadata(
        &self,
        params: UpdateThreadMetadataParams,
    ) -> ThreadStoreFuture<'_, Option<StoredThread>> {
        Box::pin(async move {
            update_thread_metadata::update_thread_metadata(self, params)
                .await
                .map(Some)
        })
    }

    fn touch_root_thread_recency(
        &self,
        params: TouchRootThreadRecencyParams,
    ) -> ThreadStoreFuture<'_, Option<std::time::Duration>> {
        Box::pin(async move {
            let Some(state_db) = self.state_db().await else {
                return Ok(None);
            };
            state_db
                .touch_root_thread_recency_for_descendant(
                    params.descendant_thread_id,
                    params.activity_at,
                    params.minimum_interval,
                )
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to advance root thread recency: {err}"),
                })
        })
    }

    fn move_thread_to_section(
        &self,
        params: MoveThreadToSectionParams,
    ) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { move_thread_to_section::move_thread_to_section(self, params).await })
    }

    fn archive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            archive_thread::archive_threads(
                self,
                ArchiveThreadsParams {
                    thread_ids: vec![params.thread_id],
                    writer_lock_thread_ids: Vec::new(),
                },
            )
            .await
            .map(|_| ())
        })
    }

    fn archive_threads(
        &self,
        params: ArchiveThreadsParams,
    ) -> ThreadStoreFuture<'_, Vec<ThreadId>> {
        Box::pin(async move { archive_thread::archive_threads(self, params).await })
    }

    fn unarchive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            unarchive_thread::unarchive_threads(self, params, Vec::new())
                .await
                .map(|(thread, _)| thread)
        })
    }

    fn unarchive_threads(
        &self,
        params: ArchiveThreadParams,
        descendant_thread_ids: Vec<ThreadId>,
    ) -> ThreadStoreFuture<'_, (StoredThread, Vec<ThreadId>)> {
        Box::pin(async move {
            self.await_automatic_rollout_migration(params.thread_id)
                .await?;
            unarchive_thread::unarchive_threads(self, params, descendant_thread_ids).await
        })
    }

    fn delete_thread(&self, params: DeleteThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { delete_thread::delete_thread(self, params).await })
    }

    fn delete_threads(&self, params: DeleteThreadsParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move { delete_thread::delete_threads(self, params).await })
    }

    fn delete_threads_with_outcome(
        &self,
        params: DeleteThreadsParams,
    ) -> ThreadStoreFuture<'_, DeleteThreadsOutcome> {
        Box::pin(async move { delete_thread::delete_threads_with_outcome(self, params).await })
    }
}

#[cfg(test)]
mod tests {
    #[path = "acquisition_tests.rs"]
    mod acquisition_tests;
    #[path = "delegated_preview_tests.rs"]
    mod delegated_preview_tests;
    #[path = "external_legacy_fork_tests.rs"]
    mod external_legacy_fork_tests;
    #[path = "live_writer_tests.rs"]
    mod live_writer_tests;
    use std::sync::Arc;

    use codex_protocol::ThreadId;
    use codex_protocol::config_types::ReasoningSummary;
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::models::BaseInstructions;
    use codex_protocol::models::ContentItem;
    use codex_protocol::models::FunctionCallOutputPayload;
    use codex_protocol::models::MessagePhase;
    use codex_protocol::models::ResponseItem;
    use codex_protocol::protocol::AgentMessageEvent;
    use codex_protocol::protocol::AskForApproval;
    use codex_protocol::protocol::EventMsg;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::protocol::SessionSource;
    use codex_protocol::protocol::ThreadHistoryMode;
    use codex_protocol::protocol::ThreadMemoryMode;
    use codex_protocol::protocol::TurnCompleteEvent;
    use codex_protocol::protocol::TurnContextItem;
    use codex_protocol::protocol::TurnStartedEvent;
    use codex_protocol::protocol::UserMessageEvent;
    use codex_rollout::RolloutImageMode;
    use codex_rollout::RolloutItem;
    use pretty_assertions::assert_eq;
    use tempfile::TempDir;

    use super::*;
    use crate::LiveThread;
    use crate::ThreadPersistenceMetadata;
    use crate::local::test_support::test_config;
    use crate::local::test_support::write_archived_session_file;
    use crate::local::test_support::write_session_file;
    use crate::local::test_support::write_session_file_with_history_mode;

    #[tokio::test]
    async fn realtime_frames_require_enabled_paginated_local_history() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime)));

        for (history_mode, expected) in [
            (ThreadHistoryMode::Legacy, false),
            (ThreadHistoryMode::Paginated, true),
        ] {
            let thread_id = ThreadId::default();
            let mut params = create_thread_params(thread_id);
            params.history_mode = history_mode;
            let live_thread = LiveThread::create(store.clone(), params)
                .await
                .expect("create live thread");
            assert!(!store.realtime_frames_enabled(thread_id).await.unwrap());
            store.set_realtime_frames_local_enabled(/*enabled*/ true);
            assert_eq!(
                store.realtime_frames_enabled(thread_id).await.unwrap(),
                expected
            );
            if expected {
                live_thread
                    .append_items(&[RolloutItem::RealtimeItem(RealtimeItem {
                        id: "realtime-session-start:call-1".to_string(),
                        realtime_session_id: "call-1".to_string(),
                        observed_at_ms: Some(1),
                        content:
                            codex_protocol::realtime::RealtimeItemContent::RealtimeSessionStarted,
                    })])
                    .await
                    .unwrap();
                live_thread.persist(PersistContext::Standard).await.unwrap();
                live_thread.flush().await.unwrap();
            }
            store.set_realtime_frames_local_enabled(/*enabled*/ false);
            assert_eq!(
                store.realtime_frames_enabled(thread_id).await.unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn try_reserving_writers_retains_cloned_locks_and_reports_conflicts() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let other_store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::new();
        let reservation = store
            .try_reserve_rollout_writers(&[thread_id])
            .await
            .expect("reserve writer without waiting");
        let retained = reservation.clone();
        drop(reservation);

        assert!(matches!(
            store.try_reserve_rollout_writers(&[thread_id]).await,
            Err(ThreadStoreError::Conflict { .. })
        ));
        assert!(matches!(
            other_store.try_reserve_rollout_writers(&[thread_id]).await,
            Err(ThreadStoreError::Conflict { .. })
        ));

        drop(retained);
        let in_process_guard = store
            .live_writer_locks
            .try_lock(thread_id)
            .await
            .expect("last reservation releases the in-process lock");
        let other_reservation = other_store
            .try_reserve_rollout_writers(&[thread_id])
            .await
            .expect("last reservation releases cross-process writer ownership");
        drop(other_reservation);
        drop(in_process_guard);
    }

    #[tokio::test]
    async fn live_writer_lifecycle_writes_and_closes() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();

        store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create live thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("load rollout path");

        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("first live write")],
            })
            .await
            .expect("append live item");
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist live thread");
        store
            .flush_thread(thread_id)
            .await
            .expect("flush live thread");

        assert_rollout_contains_message(rollout_path.as_path(), "first live write").await;

        store
            .shutdown_thread(thread_id)
            .await
            .expect("shutdown live thread");
        let err = store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("write after shutdown")],
            })
            .await
            .expect_err("shutdown should remove the live thread writer");
        assert!(
            matches!(err, ThreadStoreError::ThreadNotFound { thread_id: missing } if missing == thread_id)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recovered_recorder_retains_writer_lock_after_store_drop() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();
        let params = create_thread_params(thread_id);
        let config = codex_rollout::RolloutConfig {
            codex_home: home.path().to_path_buf(),
            sqlite: store.config.sqlite.clone(),
            cwd: params.metadata.cwd.clone().expect("cwd"),
            model_provider_id: params.metadata.model_provider.clone(),
            generate_memories: matches!(params.metadata.memory_mode, ThreadMemoryMode::Enabled),
        };
        store.create_thread(params).await.expect("create thread");
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist thread");
        let previous = store
            .live_recorders
            .lock()
            .await
            .get(&thread_id)
            .expect("live writer")
            .recorder
            .clone();
        let rollout_path = previous.rollout_path().to_path_buf();
        previous.shutdown().await.expect("stop previous recorder");
        drop(previous);
        store
            .live_recorders
            .lock()
            .await
            .get_mut(&thread_id)
            .expect("live writer")
            .recovery = Some(LiveRecorderRecovery {
            config,
            rollout_path: rollout_path.clone(),
        });
        let (recorder, _, _, _) = live_writer::live_writer_parts(&store, thread_id)
            .await
            .expect("recover recorder");
        drop(store);

        let locks = Arc::new(WriterLockCoordinator::new(home.path()));
        assert!(
            matches!(locks.acquire(thread_id), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        recorder
            .record_canonical_items(&[user_message_item("recovered write")])
            .await
            .expect("enqueue recovered write");
        drop(recorder);
        // The current-thread runtime cannot run the queued write between drop and this check.
        assert!(
            matches!(locks.acquire(thread_id), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match locks.acquire(thread_id) {
                    Ok(guard) => break guard,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("writer lock failed: {error}"),
                }
            }
        })
        .await
        .expect("recovered writer must release its lock after draining queued writes");
        assert_rollout_contains_message(&rollout_path, "recovered write").await;
    }

    #[tokio::test]
    async fn raw_append_items_does_not_update_sqlite_metadata() {
        // This pins the ThreadStore contract: raw appends are history-only. Callers that need
        // metadata updates must use LiveThread or call update_thread_metadata explicitly.
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = LocalThreadStore::new(config, Some(runtime.clone()));
        let thread_id = ThreadId::default();

        store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create live thread");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("raw append")],
            })
            .await
            .expect("append raw item");
        store.flush_thread(thread_id).await.expect("flush thread");

        assert_eq!(
            runtime
                .get_thread(thread_id)
                .await
                .expect("sqlite metadata read"),
            None
        );
    }

    #[tokio::test]
    async fn live_thread_observes_appended_items_into_sqlite_metadata() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let live_thread = LiveThread::create(store.clone(), create_thread_params(thread_id))
            .await
            .expect("create live thread");

        live_thread
            .append_items(&[user_message_item("observed append")])
            .await
            .expect("append observed item");
        live_thread.flush().await.expect("flush thread");

        let metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(
            metadata.first_user_message.as_deref(),
            Some("observed append")
        );
        assert_eq!(metadata.preview.as_deref(), Some("observed append"));
        assert_eq!(metadata.title, "observed append");
    }

    #[tokio::test]
    async fn descendant_activity_advances_root_recency_with_persisted_debounce() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let root_id = ThreadId::new();
        let child_id = ThreadId::new();
        let root = LiveThread::create(store.clone(), create_thread_params(root_id))
            .await
            .expect("create root thread");
        let mut child_params = create_thread_params(child_id);
        child_params.parent_thread_id = Some(root_id);
        child_params.history_mode = ThreadHistoryMode::Paginated;
        let child = LiveThread::create(store.clone(), child_params)
            .await
            .expect("create child thread");
        let initial_recency_at =
            chrono::DateTime::<chrono::Utc>::from_timestamp(1_700_000_000, 0).expect("timestamp");

        for (thread_id, rollout_path) in [
            (
                root_id,
                root.local_rollout_path()
                    .await
                    .expect("root rollout path")
                    .expect("local root rollout"),
            ),
            (
                child_id,
                child
                    .local_rollout_path()
                    .await
                    .expect("child rollout path")
                    .expect("local child rollout"),
            ),
        ] {
            let mut builder = codex_state::ThreadMetadataBuilder::new(
                thread_id,
                rollout_path,
                initial_recency_at,
                SessionSource::Exec,
            );
            builder = builder.with_cwd(home.path().to_path_buf());
            runtime
                .upsert_thread(&builder.build("test-provider"))
                .await
                .expect("thread metadata should persist");
        }
        runtime
            .upsert_thread_spawn_edge(
                root_id,
                child_id,
                codex_state::DirectionalThreadSpawnEdgeStatus::Open,
            )
            .await
            .expect("spawn edge should persist");

        child
            .append_items(&[response_user_message_item("background child output")])
            .await
            .expect("child activity should persist");
        let first_root = runtime
            .get_thread(root_id)
            .await
            .expect("root should load")
            .expect("root should exist");
        assert!(first_root.recency_at > initial_recency_at);
        assert_eq!(first_root.updated_at, initial_recency_at);

        child.shutdown().await.expect("shutdown child thread");
        let (resumed_child, _history) = LiveThread::resume(
            store,
            ThreadHistoryMode::Paginated,
            ResumeThreadParams {
                thread_id: child_id,
                history_revision: None,
                rollout_path: None,
                history: Some(Arc::new(vec![response_user_message_item(
                    "bounded context without session metadata",
                )])),
                include_archived: false,
                metadata: thread_metadata(),
            },
            /*resume_preparation*/ None,
        )
        .await
        .expect("resume child thread");
        resumed_child
            .append_items(&[response_user_message_item("more background child output")])
            .await
            .expect("resumed child activity should persist");
        assert_eq!(
            runtime
                .get_thread(root_id)
                .await
                .expect("root should load")
                .expect("root should exist")
                .recency_at,
            first_root.recency_at
        );
    }

    #[tokio::test]
    async fn paginated_resume_rejects_explicit_rollout_path_over_stale_sqlite_path() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let uuid = uuid::Uuid::from_u128(228);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("paginated session file");
        let stale_rollout_path = home.path().join("stale-rollout.jsonl");
        tokio::fs::write(&stale_rollout_path, "malformed session metadata\n")
            .await
            .expect("write stale rollout");
        let builder = codex_state::ThreadMetadataBuilder::new(
            thread_id,
            stale_rollout_path,
            chrono::Utc::now(),
            SessionSource::Cli,
        )
        .with_history_mode(ThreadHistoryMode::Paginated)
        .with_cwd(home.path().to_path_buf());
        let mut metadata = builder.build("test-provider");
        metadata.preview = Some("original user message".to_string());
        metadata.first_user_message = Some("original user message".to_string());
        metadata.title = "original user message".to_string();
        runtime
            .upsert_thread(&metadata)
            .await
            .expect("update stale sqlite rollout path");

        let history = Arc::new(vec![user_message_item("bounded suffix")]);
        let error = match LiveThread::resume(
            store,
            ThreadHistoryMode::Paginated,
            ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path.clone()),
                history: Some(Arc::clone(&history)),
                include_archived: false,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "test-provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: RolloutImageMode::Inline,
                },
            },
            /*resume_preparation*/ None,
        )
        .await
        {
            Ok(_) => panic!("requested rollout that is not selected by sqlite must fail"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("rollout path does not select the current rollout")
        );

        let metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(
            (
                metadata.preview.as_deref(),
                metadata.title.as_str(),
                metadata.first_user_message.as_deref(),
            ),
            (
                Some("original user message"),
                "original user message",
                Some("original user message"),
            )
        );
    }

    #[tokio::test]
    async fn live_thread_does_not_derive_metadata_from_inherited_items() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config.clone(), Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let mut params = create_thread_params(thread_id);
        params.history_mode = ThreadHistoryMode::Paginated;
        let cwd = std::env::current_dir().expect("current directory");
        let turn_context = |model: &str, approval_policy| {
            RolloutItem::TurnContext(TurnContextItem {
                turn_id: Some("turn-1".to_string()),
                root_turn_id: None,
                direct_only_tool_namespaces: None,
                disabled_plugin_ids: None,
                cwd: serde_json::from_value(serde_json::json!(cwd)).expect("absolute cwd"),
                approval_policy,
                approvals_reviewer: None,
                permission_profile: codex_protocol::models::PermissionProfile::Disabled,
                active_permission_profile: None,
                model: model.to_string(),
                comp_hash: None,
                collaboration_mode: None,
                multi_agent_version: None,
                realtime_active: None,
                cyber_access_program: None,
                effort: None,
                service_tier: None,
                model_profile: None,
                summary: Some(ReasoningSummary::Auto),
            })
        };

        let parent = turn_context("parent-model", AskForApproval::Never);
        let child = turn_context("child-model", AskForApproval::OnRequest);
        let mut guard = crate::LiveThreadInitGuard::default();
        let live_thread = LiveThread::create_with_inherited_model_context(
            store,
            params,
            &[user_message_item("legacy-only event"), parent.clone()],
            /*create_preparation*/ None,
            &mut guard,
        )
        .await
        .expect("create live thread with inherited context");
        guard.commit();
        live_thread
            .persist(PersistContext::Standard)
            .await
            .expect("persist thread");
        let inherited_metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(inherited_metadata.model, None);

        live_thread
            .append_items(std::slice::from_ref(&child))
            .await
            .expect("append child context");
        let child_metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(child_metadata.model.as_deref(), Some("child-model"));
        assert_eq!(child_metadata.approval_mode, "on-request");

        let path = live_thread.local_rollout_path().await.unwrap().unwrap();
        live_thread.shutdown().await.expect("close child writer");
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        let mut lines = raw
            .lines()
            .map(|line| codex_rollout::parse_rollout_line(line).unwrap());
        let header = lines.next().expect("session metadata");
        let RolloutItem::SessionMeta(meta) = &header.item else {
            panic!("expected session metadata");
        };
        // Just the persisted parent record precedes the first child record at ordinal 2.
        assert_eq!(meta.meta.subagent_history_start_ordinal, Some(2));
        let records: Vec<_> = lines
            .map(|line| (line.ordinal, serde_json::json!(line.item)))
            .collect();
        assert_eq!(
            records,
            vec![
                (Some(1), serde_json::json!(parent)),
                (Some(2), serde_json::json!(child))
            ]
        );

        let cold_store = LocalThreadStore::new(config, Some(runtime));
        let replay = cold_store
            .resume_thread(ResumeThreadParams {
                thread_id,
                rollout_path: Some(path),
                history: None,
                history_revision: None,
                include_archived: false,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume from disk");
        assert_eq!(
            serde_json::json!(*replay),
            serde_json::json!([header.item, parent, child])
        );
        cold_store.shutdown_thread(thread_id).await.unwrap();
    }

    #[tokio::test]
    async fn inherited_model_context_boundary_uses_absolute_rollout_ordinals() {
        let home = TempDir::new().expect("temp dir");
        let store = Arc::new(LocalThreadStore::new(
            test_config(home.path()),
            /*state_db*/ None,
        ));
        let thread_id = ThreadId::default();
        let mut params = create_thread_params(thread_id);
        params.history_mode = ThreadHistoryMode::Paginated;
        params.initial_rollout_ordinal = 41;
        let message = |text: &str| {
            RolloutItem::ResponseItem(
                ResponseItem::Message {
                    id: None,
                    role: "developer".to_string(),
                    content: vec![ContentItem::InputText {
                        text: text.to_string(),
                    }],
                    phase: None,
                    status: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            )
        };

        let mut guard = crate::LiveThreadInitGuard::default();
        let live_thread = LiveThread::create_with_inherited_model_context(
            store.clone(),
            params,
            &[message("inherited")],
            /*create_preparation*/ None,
            &mut guard,
        )
        .await
        .expect("create live thread with inherited context");
        guard.commit();
        live_thread
            .append_items(&[message("child")])
            .await
            .expect("append child context");
        live_thread.flush().await.expect("flush thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("live rollout path");
        let (lines, _, _) = RolloutRecorder::load_rollout_lines(&rollout_path)
            .await
            .expect("load rollout lines");

        let RolloutItem::SessionMeta(meta_line) = &lines[0].item else {
            panic!("rollout should start with session metadata");
        };
        assert_eq!(meta_line.meta.subagent_history_start_ordinal, Some(43));
        assert_eq!(
            lines
                .iter()
                .map(|line| line.ordinal.expect("line should have an ordinal"))
                .collect::<Vec<_>>(),
            vec![41, 42, 43]
        );
    }

    #[tokio::test]
    async fn fork_cutoff_provenance_survives_cold_resume() {
        for (history_mode, has_parent, explicit_cutoff, initial_ordinal, expected_cutoff) in [
            (ThreadHistoryMode::Paginated, true, None, 41, Some(41)),
            (ThreadHistoryMode::Paginated, true, Some(7), 41, Some(7)),
            (ThreadHistoryMode::Paginated, true, Some(1), 41, Some(1)),
            (ThreadHistoryMode::Paginated, true, Some(0), 41, Some(0)),
            (ThreadHistoryMode::Paginated, true, None, 0, None),
            (ThreadHistoryMode::Legacy, true, None, 7, None),
            (ThreadHistoryMode::Legacy, true, None, 0, None),
            (ThreadHistoryMode::Paginated, false, None, 41, None),
        ] {
            let home = TempDir::new().expect("temp dir");
            let config = test_config(home.path());
            let first_store = LocalThreadStore::new(config.clone(), /*state_db*/ None);
            let thread_id = ThreadId::default();
            let parent_id = ThreadId::default();
            let mut params = create_thread_params(thread_id);
            params.history_mode = history_mode;
            params.forked_from_id = has_parent.then_some(parent_id);
            if let Some(end_ordinal_exclusive) = explicit_cutoff {
                let mut parent = create_thread_params(parent_id);
                parent.history_mode = ThreadHistoryMode::Paginated;
                first_store.create_thread(parent).await.unwrap();
                if end_ordinal_exclusive > 1 {
                    first_store
                        .append_items(AppendThreadItemsParams {
                            thread_id: parent_id,
                            items: vec![
                                response_user_message_item("parent");
                                end_ordinal_exclusive as usize - 1
                            ],
                        })
                        .await
                        .unwrap();
                }
                first_store
                    .persist_thread(parent_id, PersistContext::Standard)
                    .await
                    .unwrap();
                let parent_path = first_store.live_rollout_path(parent_id).await.unwrap();
                first_store.shutdown_thread(parent_id).await.unwrap();
                params.history_base = Some(codex_protocol::protocol::HistoryPosition {
                    thread_id: parent_id,
                    end_ordinal_exclusive,
                    end_byte_offset: if end_ordinal_exclusive == 0 {
                        0
                    } else {
                        std::fs::metadata(parent_path).unwrap().len()
                    },
                });
            }
            params.initial_rollout_ordinal = initial_ordinal;
            first_store
                .create_thread(params)
                .await
                .expect("create thread with fork provenance");
            first_store
                .persist_thread(thread_id, PersistContext::Standard)
                .await
                .expect("persist fork provenance");
            let rollout_path = first_store
                .live_rollout_path(thread_id)
                .await
                .expect("rollout path");
            first_store
                .shutdown_thread(thread_id)
                .await
                .expect("shutdown initial writer");
            drop(first_store);

            let resumed_store = LocalThreadStore::new(config, /*state_db*/ None);
            let resumed = resumed_store
                .resume_thread(ResumeThreadParams {
                    history_revision: None,
                    thread_id,
                    rollout_path: Some(rollout_path.clone()),
                    history: None,
                    include_archived: false,
                    metadata: thread_metadata(),
                })
                .await;
            // An explicit zero still takes precedence over the initial ordinal,
            // but cannot describe a readable prefix containing SessionMeta.
            if explicit_cutoff == Some(0) {
                assert!(matches!(
                    resumed,
                    Err(ThreadStoreError::InvalidRequest { .. })
                ));
            } else {
                resumed.expect("cold resume preserves fork provenance");
            }
            let session_meta = codex_rollout::read_session_meta_line(&rollout_path)
                .await
                .expect("read durable fork provenance");
            pretty_assertions::assert_eq!(
                (
                    session_meta.meta.forked_from_id,
                    session_meta.meta.forked_from_ordinal_exclusive,
                    codex_rollout::forked_from_ordinal_exclusive(
                        &session_meta.meta,
                        Some(&rollout_path),
                    ),
                ),
                (
                    has_parent.then_some(parent_id),
                    expected_cutoff,
                    expected_cutoff
                )
            );
            if explicit_cutoff != Some(0) {
                resumed_store
                    .shutdown_thread(thread_id)
                    .await
                    .expect("shutdown resumed writer");
            }
        }
    }

    #[tokio::test]
    async fn live_thread_output_advances_updated_at_but_not_recency_at() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let live_thread = LiveThread::create(store, create_thread_params(thread_id))
            .await
            .expect("create live thread");

        live_thread
            .append_items(&[user_message_item("start thread")])
            .await
            .expect("append initial user message");
        live_thread.flush().await.expect("flush thread");
        let before_turn_start = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");

        live_thread
            .append_items(&[RolloutItem::EventMsg(EventMsg::TurnStarted(
                TurnStartedEvent {
                    turn_attribution: None,
                    turn_id: "turn-1".to_string(),
                    client_turn_id: None,
                    root_turn_id: None,
                    trace_id: None,
                    started_at: None,
                    model_context_window: None,
                    collaboration_mode_kind: Default::default(),
                },
            ))])
            .await
            .expect("append turn start");
        live_thread.flush().await.expect("flush thread");
        let after_turn_start = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert!(after_turn_start.recency_at > before_turn_start.recency_at);

        live_thread
            .append_items(&[
                RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                    file_environment: None,
                    moderation: None,
                    message: "commentary".to_string(),
                    phase: Some(MessagePhase::Commentary),
                    memory_citation: None,
                    delivery: None,
                    questions: None,
                })),
                RolloutItem::ResponseItem(
                    ResponseItem::FunctionCallOutput {
                        id: None,
                        call_id: Some("call-1".to_string()),
                        name: None,
                        namespace: None,
                        output: FunctionCallOutputPayload::from_text("tool output".to_string()),
                        internal_chat_message_metadata_passthrough: None,
                    }
                    .into(),
                ),
                RolloutItem::EventMsg(EventMsg::TokenCount(
                    codex_protocol::protocol::TokenCountEvent {
                        info: None,
                        rate_limits: None,
                    },
                )),
                RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                    root_turn_id: None,
                    turn_id: "turn-1".to_string(),
                    client_turn_id: None,
                    started_at: None,
                    last_agent_message: None,
                    error: None,
                    completed_at: None,
                    duration_ms: None,
                    time_to_first_token_ms: None,
                })),
            ])
            .await
            .expect("append post-start items");
        live_thread.flush().await.expect("flush thread");
        let completed = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");

        assert!(completed.updated_at > after_turn_start.updated_at);
        assert_eq!(completed.recency_at, after_turn_start.recency_at);
    }

    #[tokio::test]
    async fn live_thread_shutdown_does_not_materialize_empty_thread_metadata() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let live_thread = LiveThread::create(store.clone(), create_thread_params(thread_id))
            .await
            .expect("create live thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("live rollout path");

        live_thread.shutdown().await.expect("shutdown thread");

        assert!(
            !tokio::fs::try_exists(rollout_path.as_path())
                .await
                .expect("rollout path should be checkable")
        );
        assert_eq!(
            runtime
                .get_thread(thread_id)
                .await
                .expect("sqlite metadata read"),
            None
        );
    }

    #[tokio::test]
    async fn live_thread_memory_mode_update_before_rollout_materializes_keeps_history_mode() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let live_thread = LiveThread::create(store.clone(), create_thread_params(thread_id))
            .await
            .expect("create live thread");

        live_thread
            .update_memory_mode(ThreadMemoryMode::Disabled, /*include_archived*/ false)
            .await
            .expect("update memory mode");

        assert_eq!(
            runtime
                .get_thread(thread_id)
                .await
                .expect("sqlite metadata read")
                .expect("sqlite metadata")
                .history_mode,
            ThreadHistoryMode::Legacy
        );
        assert_eq!(
            runtime
                .get_thread_memory_mode(thread_id)
                .await
                .expect("thread memory mode should be readable")
                .as_deref(),
            Some("disabled")
        );
    }

    #[tokio::test]
    async fn live_thread_shutdown_with_buffered_items_materializes_before_metadata_read() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let thread_id = ThreadId::default();
        let live_thread = LiveThread::create(store.clone(), create_thread_params(thread_id))
            .await
            .expect("create live thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("live rollout path");

        live_thread
            .append_items(&[RolloutItem::EventMsg(EventMsg::TokenCount(
                codex_protocol::protocol::TokenCountEvent {
                    info: None,
                    rate_limits: None,
                },
            ))])
            .await
            .expect("append metadata-only item");
        live_thread.shutdown().await.expect("shutdown thread");

        assert!(
            tokio::fs::try_exists(rollout_path.as_path())
                .await
                .expect("rollout path should be checkable")
        );
        let metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(metadata.rollout_path, rollout_path);
    }

    #[tokio::test]
    async fn live_thread_resume_loads_history_before_observing_metadata() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let uuid = uuid::Uuid::from_u128(401);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path =
            write_session_file(home.path(), "2025-01-03T17-00-00", uuid).expect("session file");
        let (live_thread, _history) = LiveThread::resume(
            store,
            ThreadHistoryMode::Legacy,
            ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: false,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "different-provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: RolloutImageMode::Inline,
                },
            },
            /*resume_preparation*/ None,
        )
        .await
        .expect("resume live thread");

        live_thread
            .append_items(&[user_message_item("new live append")])
            .await
            .expect("append after resume");

        let metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(
            metadata.created_at.to_rfc3339(),
            "2025-01-03T17:00:00+00:00"
        );
        assert_eq!(metadata.model_provider, "test-provider");
        assert_eq!(
            metadata.first_user_message.as_deref(),
            Some("Hello from user")
        );
    }

    #[tokio::test]
    async fn live_thread_resume_loads_history_from_explicit_external_rollout_path() {
        let home = TempDir::new().expect("temp dir");
        let external_home = TempDir::new().expect("external temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
        let uuid = uuid::Uuid::from_u128(402);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file(external_home.path(), "2025-01-03T17-30-00", uuid)
            .expect("external session file");
        let (live_thread, _history) = LiveThread::resume(
            store,
            ThreadHistoryMode::Legacy,
            ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: false,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "different-provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: RolloutImageMode::Inline,
                },
            },
            /*resume_preparation*/ None,
        )
        .await
        .expect("resume external live thread");

        live_thread
            .append_items(&[user_message_item("new external append")])
            .await
            .expect("append after external resume");

        let metadata = runtime
            .get_thread(thread_id)
            .await
            .expect("sqlite metadata read")
            .expect("sqlite metadata");
        assert_eq!(
            metadata.created_at.to_rfc3339(),
            "2025-01-03T17:30:00+00:00"
        );
        assert_eq!(metadata.model_provider, "test-provider");
        assert_eq!(
            metadata.first_user_message.as_deref(),
            Some("Hello from user")
        );
    }

    #[tokio::test]
    async fn create_thread_rejects_missing_cwd() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let competing_store =
            LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
            let thread_id = ThreadId::default();
            let mut params = create_thread_params(thread_id);
            params.history_mode = history_mode;
            params.metadata.cwd = None;

            let err = store
                .create_thread(params)
                .await
                .expect_err("local thread store should require cwd");

            assert!(matches!(
                err,
                ThreadStoreError::InvalidRequest { message }
                    if message == "local thread store requires a cwd"
            ));

            let mut valid_params = create_thread_params(thread_id);
            valid_params.history_mode = history_mode;
            competing_store
                .create_thread(valid_params)
                .await
                .expect("failed initialization should release cross-process writer ownership");
        }
    }

    #[tokio::test]
    async fn discard_thread_drops_unmaterialized_live_writer() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
            let thread_id = ThreadId::default();
            let mut params = create_thread_params(thread_id);
            params.history_mode = history_mode;

            store
                .create_thread(params)
                .await
                .expect("create live thread");
            let rollout_path = store
                .live_rollout_path(thread_id)
                .await
                .expect("load rollout path");
            {
                let recorder = store
                    .live_recorders
                    .lock()
                    .await
                    .get(&thread_id)
                    .expect("live recorder")
                    .recorder
                    .clone();
                recorder
                    .record_canonical_items(&[user_message_item("deferred item to discard")])
                    .await
                    .expect("queue deferred item without materializing it");
            }
            assert!(!rollout_path.exists());

            let lock_path = home
                .path()
                .join("thread-writer-locks")
                .join(format!("{thread_id}.lock"));
            assert!(lock_path.exists());
            store
                .discard_thread(thread_id)
                .await
                .expect("discard live thread");

            assert!(!rollout_path.exists());
            assert!(!lock_path.exists());
            let err = store
                .append_items(AppendThreadItemsParams {
                    thread_id,
                    items: vec![user_message_item("write after discard")],
                })
                .await
                .expect_err("discard should remove the live thread writer");
            assert!(
                matches!(err, ThreadStoreError::ThreadNotFound { thread_id: missing } if missing == thread_id)
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deferred_shutdown_discards_queued_items_and_releases_writer_lock() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
            let thread_id = ThreadId::default();
            let mut params = create_thread_params(thread_id);
            params.history_mode = history_mode;
            params.persistence_mode = ThreadPersistenceMode::Deferred;
            store
                .create_thread(params)
                .await
                .expect("create deferred thread");
            let recorder = store
                .live_recorders
                .lock()
                .await
                .get(&thread_id)
                .expect("live recorder")
                .recorder
                .clone();
            let rollout_path = recorder.rollout_path().to_path_buf();
            recorder
                .record_canonical_items(&[user_message_item("discard on deferred shutdown")])
                .await
                .expect("queue deferred item");
            store
                .shutdown_thread(thread_id)
                .await
                .expect("shutdown must discard the deferred recorder");
            drop(recorder);

            // Reacquire before yielding: shutdown must await the task, not merely drop its entry.
            let locks = Arc::new(WriterLockCoordinator::new(home.path()));
            let _guard = locks
                .acquire(thread_id)
                .expect("writer lock must be released");
            assert!(
                !rollout_path.exists(),
                "deferred shutdown must not materialize queued items"
            );
        }
    }

    #[tokio::test]
    async fn attached_creation_and_deletion_coordinate_across_stores() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("initialize state db");
        let first = LocalThreadStore::new(config.clone(), Some(runtime.clone()));
        let second = LocalThreadStore::new(config, Some(runtime.clone()));
        let parent_uuid = uuid::Uuid::new_v4();
        let parent = ThreadId::from_u128(parent_uuid.as_u128());
        let parent_path = write_session_file(home.path(), "2025-01-03T00-00-00", parent_uuid)
            .expect("write parent");
        let child = ThreadId::new();
        let mut params = create_thread_params(child);
        params.attached_thread = true;
        assert!(matches!(
            second.create_thread(params.clone()).await,
            Err(ThreadStoreError::InvalidRequest { .. })
        ));
        params.forked_from_id = Some(parent);
        let parent_guard = first.acquire_writer_lock(parent).expect("lock parent");
        assert!(matches!(
            second.create_thread(params.clone()).await,
            Err(ThreadStoreError::Conflict { .. })
        ));
        drop(parent_guard);
        let pool = runtime
            .sqlite()
            .open_read_write_pool(&runtime.sqlite().state_db_path())
            .await
            .expect("open state db");
        sqlx::query(
            "CREATE TRIGGER fail_attached_index BEFORE UPDATE OF memory_mode ON threads WHEN NEW.attached_thread_parent_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'index failed'); END",
        )
        .execute(&pool)
        .await
        .expect("inject index failure");
        let mut failing_params = params.clone();
        failing_params.metadata.memory_mode = ThreadMemoryMode::Disabled;
        second
            .create_thread(failing_params)
            .await
            .expect_err("indexing must fail");
        first
            .preflight_delete_threads(&[parent], /*include_fork_references*/ false)
            .await
            .expect("failed creation must not leave an attached rollout");
        assert!(
            runtime
                .get_thread(child)
                .await
                .expect("read index")
                .is_none()
        );
        sqlx::query("DROP TRIGGER fail_attached_index")
            .execute(&pool)
            .await
            .expect("remove index failure");
        second
            .create_thread(params.clone())
            .await
            .expect("create child");
        assert_eq!(
            runtime
                .delete_thread(child)
                .await
                .expect("remove index row"),
            1
        );
        assert!(matches!(
            first
                .delete_threads(DeleteThreadsParams {
                    thread_ids: vec![parent]
                })
                .await,
            Err(ThreadStoreError::InvalidRequest { .. })
        ));
        assert!(
            parent_path.exists(),
            "refused deletion must preserve parent"
        );
        second
            .discard_thread(child)
            .await
            .expect("release child writer");
        assert!(matches!(
            first
                .delete_threads(DeleteThreadsParams {
                    thread_ids: vec![parent]
                })
                .await,
            Err(ThreadStoreError::InvalidRequest { .. })
        ));
        first
            .delete_thread(DeleteThreadParams { thread_id: child })
            .await
            .expect("delete child");
        first
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![parent],
            })
            .await
            .expect("parent can be deleted after its child");
        assert!(!parent_path.exists());
        assert!(matches!(
            second.create_thread(params).await,
            Err(ThreadStoreError::ThreadNotFound { thread_id }) if thread_id == parent
        ));
    }

    #[tokio::test]
    async fn resume_thread_reopens_live_writer_and_appends_with_stale_sqlite_path() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("state db should initialize");
        let thread_id = ThreadId::default();

        let first_store = LocalThreadStore::new(config.clone(), Some(runtime.clone()));
        first_store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create initial thread");
        first_store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("before resume")],
            })
            .await
            .expect("append initial item");
        first_store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist initial thread");
        first_store
            .flush_thread(thread_id)
            .await
            .expect("flush initial thread");
        let rollout_path = first_store
            .live_rollout_path(thread_id)
            .await
            .expect("load rollout path");
        first_store
            .shutdown_thread(thread_id)
            .await
            .expect("shutdown initial writer");

        let builder = codex_state::ThreadMetadataBuilder::new(
            thread_id,
            home.path().join("missing-rollout.jsonl"),
            chrono::Utc::now(),
            SessionSource::Exec,
        )
        .with_history_mode(ThreadHistoryMode::Legacy)
        .with_cwd(home.path().to_path_buf());
        let metadata = builder.build("test-provider");
        runtime
            .upsert_thread(&metadata)
            .await
            .expect("store stale sqlite path");

        let resumed_store = LocalThreadStore::new(config, Some(runtime));
        resumed_store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: None,
                history: None,
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume live thread");
        resumed_store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("after resume")],
            })
            .await
            .expect("append resumed item");
        resumed_store
            .flush_thread(thread_id)
            .await
            .expect("flush resumed thread");

        assert_rollout_contains_message(rollout_path.as_path(), "before resume").await;
        assert_rollout_contains_message(rollout_path.as_path(), "after resume").await;
    }

    #[tokio::test]
    async fn resume_thread_rejects_supplied_history_mode_that_disagrees_with_rollout() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(410);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let legacy_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-04T12-00-00",
            uuid,
            ThreadHistoryMode::Legacy,
        )
        .expect("legacy session file");
        let paginated_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-04T12-01-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("paginated session file");
        let history = Arc::new(
            RolloutRecorder::load_rollout_items(legacy_path.as_path())
                .await
                .expect("legacy supplied history")
                .0,
        );

        let original = std::fs::read(&paginated_path).expect("original native file");
        let error = store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(paginated_path.clone()),
                history: Some(history),
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect_err("supplied legacy history must not configure a native writer");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { message }
            if message.contains("history format changed before resume")));
        assert_eq!(
            std::fs::read(paginated_path).expect("unchanged native file"),
            original
        );
    }

    #[tokio::test]
    async fn resume_thread_supplied_history_does_not_mask_malformed_rollout() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(411);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let history_uuid = uuid::Uuid::from_u128(412);
        let legacy_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-04T12-02-00",
            history_uuid,
            ThreadHistoryMode::Legacy,
        )
        .expect("legacy session file");
        let history = Arc::new(
            RolloutRecorder::load_rollout_items(legacy_path.as_path())
                .await
                .expect("legacy supplied history")
                .0,
        );
        let malformed_path = home.path().join("malformed-rollout.jsonl");
        std::fs::write(&malformed_path, "not a rollout line\n").expect("malformed rollout");

        let error = store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(malformed_path),
                history: Some(history),
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect_err("malformed nonempty rollout should fail");

        assert!(
            error
                .to_string()
                .contains("failed to resume local thread recorder")
        );
    }

    #[tokio::test]
    async fn live_writers_reject_cross_process_create_and_resume() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let primary = LocalThreadStore::new(config.clone(), /*state_db*/ None);
        let secondary = LocalThreadStore::new(config, /*state_db*/ None);

        for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
            let thread_id = ThreadId::default();
            let mut create_params = create_thread_params(thread_id);
            create_params.history_mode = history_mode;

            primary
                .create_thread(create_params.clone())
                .await
                .expect("create live thread");
            primary
                .persist_thread(thread_id, PersistContext::Standard)
                .await
                .expect("persist thread for resume");
            let rollout_path = primary
                .live_rollout_path(thread_id)
                .await
                .expect("load rollout path");
            let snapshot = primary
                .load_latest_model_context(LoadThreadHistoryParams {
                    thread_id,
                    include_archived: true,
                })
                .await
                .expect("load initial snapshot");
            let mut expected = snapshot.items;
            let resume_params = ResumeThreadParams {
                history_revision: snapshot.revision,
                thread_id,
                rollout_path: Some(rollout_path),
                history: Some(Arc::new(expected.clone())),
                include_archived: true,
                metadata: thread_metadata(),
            };

            let error = secondary
                .create_thread(create_params)
                .await
                .expect_err("competing create should fail");
            assert!(matches!(error, ThreadStoreError::Conflict { .. }));

            let error = secondary
                .resume_thread(resume_params.clone())
                .await
                .expect_err("competing resume should fail");
            assert!(matches!(error, ThreadStoreError::Conflict { .. }));

            primary
                .shutdown_thread(thread_id)
                .await
                .expect("release writer");
            let unchanged = secondary
                .resume_thread(resume_params.clone())
                .await
                .expect("resume unchanged snapshot");
            assert!(Arc::ptr_eq(
                &unchanged,
                resume_params.history.as_ref().unwrap()
            ));

            let late_edit = RolloutItem::ResponseItem(
                ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "edit after the initial snapshot".to_string(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            );
            secondary
                .append_items(AppendThreadItemsParams {
                    thread_id,
                    items: vec![late_edit.clone()],
                })
                .await
                .expect("append before handing off writer ownership");
            expected.push(late_edit);
            secondary
                .shutdown_thread(thread_id)
                .await
                .expect("shutdown should release writer ownership");
            let resumed = primary
                .resume_thread(resume_params)
                .await
                .expect("resume after shutdown should acquire writer ownership");
            assert_eq!(serde_json::json!(*resumed), serde_json::json!(expected));
        }
    }

    #[tokio::test]
    async fn create_thread_rejects_duplicate_live_writer() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();

        store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create live thread");

        let err = store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect_err("duplicate live writer should fail");

        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
        assert!(err.to_string().contains("already has a live local writer"));
    }

    #[tokio::test]
    async fn resume_thread_rejects_duplicate_live_writer() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();

        store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create live thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("live rollout path");
        let err = store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect_err("duplicate live resume should fail");
        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
        assert!(err.to_string().contains("already has a live local writer"));
    }

    #[tokio::test]
    async fn resume_thread_rejects_missing_cwd() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let competing_store =
            LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(408);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-04T11-30-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("session file");
        let err = store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path.clone()),
                history: None,
                include_archived: true,
                metadata: ThreadPersistenceMetadata {
                    cwd: None,
                    model_provider: "test-provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: RolloutImageMode::Inline,
                },
            })
            .await
            .expect_err("missing cwd should fail");

        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
        assert!(err.to_string().contains("requires a cwd"));

        competing_store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect("failed initialization should release cross-process writer ownership");
    }

    #[tokio::test]
    async fn load_history_uses_live_writer_rollout_path() {
        let home = TempDir::new().expect("temp dir");
        let external_home = TempDir::new().expect("external temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(404);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file(external_home.path(), "2025-01-04T10-00-00", uuid)
            .expect("external session file");

        store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume live thread");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("external history item")],
            })
            .await
            .expect("append live item");
        store
            .flush_thread(thread_id)
            .await
            .expect("flush live thread");

        let history = store
            .load_history(LoadThreadHistoryParams {
                thread_id,
                include_archived: false,
            })
            .await
            .expect("load external live history");

        assert!(history.items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. } if event.message == "external history item"
            )
        }));
    }

    #[tokio::test]
    async fn read_thread_uses_live_writer_rollout_path_for_external_resume() {
        let home = TempDir::new().expect("temp dir");
        let external_home = TempDir::new().expect("external temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(406);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file(external_home.path(), "2025-01-04T11-00-00", uuid)
            .expect("external session file");

        store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path.clone()),
                history: None,
                include_archived: true,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume live thread");

        let thread = store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: true,
            })
            .await
            .expect("read external live thread");

        assert_eq!(
            thread.rollout_path,
            Some(std::fs::canonicalize(rollout_path).expect("canonical rollout path"))
        );
        assert!(thread.history.expect("history").items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. } if event.message == "Hello from user"
            )
        }));

        let error = store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary: crate::ForkBoundary::Latest,
            })
            .await
            .expect_err("external rollouts cannot be referenced by thread id");
        assert!(
            error.to_string().contains("must be in Codex home"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn load_history_uses_live_writer_rollout_path_for_archived_source() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(405);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_archived_session_file(home.path(), "2025-01-04T10-30-00", uuid)
            .expect("archived session file");
        #[cfg(unix)]
        let rollout_path = {
            let alias = home.path().join("active-alias.jsonl");
            std::os::unix::fs::symlink(&rollout_path, &alias).expect("symlink archived rollout");
            alias
        };

        let mut resume_params = ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(rollout_path),
            history: None,
            include_archived: false,
            metadata: thread_metadata(),
        };
        let err = store
            .resume_thread(resume_params.clone())
            .await
            .expect_err("active-only resume should reject archived rollout targets");
        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
        assert!(err.to_string().contains("archived"));
        resume_params.include_archived = true;
        store
            .resume_thread(resume_params)
            .await
            .expect("resume live archived thread");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("archived live history item")],
            })
            .await
            .expect("append live item");
        store
            .flush_thread(thread_id)
            .await
            .expect("flush live thread");

        let err = store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await
            .expect_err("active-only read should reject archived live thread");
        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));

        let err = store
            .load_history(LoadThreadHistoryParams {
                thread_id,
                include_archived: false,
            })
            .await
            .expect_err("active-only history should reject archived live thread");
        assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
        assert!(err.to_string().contains("archived"));

        let history = store
            .load_history(LoadThreadHistoryParams {
                thread_id,
                include_archived: true,
            })
            .await
            .expect("load archived live history");

        assert!(history.items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. } if event.message == "archived live history item"
            )
        }));
    }

    #[tokio::test]
    async fn read_thread_by_rollout_path_includes_history() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();

        store
            .create_thread(create_thread_params(thread_id))
            .await
            .expect("create thread");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![user_message_item("path read")],
            })
            .await
            .expect("append item");
        store.flush_thread(thread_id).await.expect("flush thread");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("load rollout path");

        let thread = store
            .read_thread_by_rollout_path(
                rollout_path,
                /*include_archived*/ true,
                /*include_history*/ true,
            )
            .await
            .expect("read thread by rollout path");

        assert_eq!(thread.thread_id, thread_id);
        assert_eq!(thread.history_mode, ThreadHistoryMode::Legacy);
        assert_eq!(
            thread
                .history
                .as_ref()
                .expect("history")
                .items
                .iter()
                .filter(|item| matches!(
                    item,
                    RolloutItem::EventMsg {
                        event: EventMsg::UserMessage(_),
                        ..
                    }
                ))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn paginated_threads_allow_history_reads_and_resume() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = uuid::Uuid::from_u128(408);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-04T12-00-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("session file");

        let thread = store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await
            .expect("metadata read");
        assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
        assert!(thread.history.is_none());

        let thread = store
            .read_thread_by_rollout_path(
                rollout_path.clone(),
                /*include_archived*/ true,
                /*include_history*/ false,
            )
            .await
            .expect("metadata path read");
        assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
        assert!(thread.history.is_none());

        let thread = store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: true,
            })
            .await
            .expect("full history read");
        assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
        assert!(thread.history.is_some());

        let thread = store
            .read_thread_by_rollout_path(
                rollout_path.clone(),
                /*include_archived*/ true,
                /*include_history*/ true,
            )
            .await
            .expect("full history path read");
        assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
        assert!(thread.history.is_some());

        let history = store
            .load_history(LoadThreadHistoryParams {
                thread_id,
                include_archived: false,
            })
            .await
            .expect("history load");
        assert_eq!(history.thread_id, thread_id);

        store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: false,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume should succeed");
    }

    #[tokio::test]
    async fn paginated_live_appends_use_paginated_history_mode() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();
        let mut create_params = create_thread_params(thread_id);
        create_params.history_mode = ThreadHistoryMode::Paginated;
        store
            .create_thread(create_params)
            .await
            .expect("create paginated thread");
        let paginated_item = RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id,
            turn_id: "turn-1".to_string(),
            item: TurnItem::UserMessage(UserMessageItem {
                id: "item-1".to_string(),
                client_id: None,
                content: Vec::new(),
            }),
            started_at_ms: Some(0),
            completed_at_ms: 1,
        }));
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    user_message_item("legacy event should not persist"),
                    paginated_item,
                ],
            })
            .await
            .expect("append paginated item");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("paginated rollout path");
        let (items, _, _) = RolloutRecorder::load_rollout_items(rollout_path.as_path())
            .await
            .expect("load paginated rollout");
        assert!(items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
                    if event.turn_id == "turn-1"
            )
        }));
        assert!(!items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. }
                    if event.message == "legacy event should not persist"
            )
        }));
        store
            .shutdown_thread(thread_id)
            .await
            .expect("shutdown paginated thread");
        store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path),
                history: None,
                include_archived: false,
                metadata: thread_metadata(),
            })
            .await
            .expect("resume paginated thread");
    }

    fn create_thread_params(thread_id: ThreadId) -> CreateThreadParams {
        CreateThreadParams {
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Legacy,
            history_base: None,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: ThreadPersistenceMode::Durable,
            initial_rollout_ordinal: 0,
            initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: thread_metadata(),
        }
    }

    fn thread_metadata() -> ThreadPersistenceMetadata {
        ThreadPersistenceMetadata {
            cwd: Some(std::env::current_dir().expect("cwd")),
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
            rollout_image_mode: RolloutImageMode::Inline,
        }
    }

    fn user_message_item(message: &str) -> RolloutItem {
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            client_id: None,
            message: message.to_string(),
            images: None,
            local_images: Vec::new(),
            text_elements: Vec::new(),
            ..Default::default()
        }))
    }

    fn response_user_message_item(message: &str) -> RolloutItem {
        RolloutItem::ResponseItem(
            ResponseItem::Message {
                id: None,
                role: "user".to_string(),
                content: vec![ContentItem::InputText {
                    text: message.to_string(),
                }],
                phase: None,
                status: None,
                encrypted_content: None,
                internal_chat_message_metadata_passthrough: None,
            }
            .into(),
        )
    }

    async fn assert_rollout_contains_message(path: &std::path::Path, expected: &str) {
        let (items, _, _) = RolloutRecorder::load_rollout_items(path)
            .await
            .expect("load rollout items");
        assert!(items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. } if event.message == expected
            )
        }));
    }
}
