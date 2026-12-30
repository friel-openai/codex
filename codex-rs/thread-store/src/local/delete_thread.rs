//! Local hard-delete support for persisted threads.
//!
//! Existing rollout files are deleted before this operation reports success. A rollout file that
//! vanishes after discovery counts as already deleted. Main state DB rows are deleted after every
//! associated rollout is removed, under the same lifecycle lock, so queued artifact mutations cannot
//! use deleted thread metadata. Host-owned data is cleaned after reference and writer checks,
//! before removing rollouts, so cleanup failures remain retryable even without a state DB.
//! Known diagnostic database failures must be rejected before any destructive cleanup.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::Path;

use codex_protocol::RolloutId;
use codex_protocol::ThreadId;
use codex_rollout::ARCHIVED_SESSIONS_SUBDIR;
use codex_rollout::RolloutReferenceIndex;
use codex_rollout::SESSIONS_SUBDIR;
use codex_rollout::find_all_rollout_paths_by_thread_id;
use codex_rollout::remove_thread_name_entries;

use super::LocalThreadStore;
use super::helpers::matching_rollout_file_name;
use super::helpers::scoped_rollout_path;
use crate::DeleteThreadParams;
use crate::DeleteThreadsFailure;
use crate::DeleteThreadsOutcome;
use crate::DeleteThreadsParams;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

impl LocalThreadStore {
    /// Check dependencies before stopping live threads. The store rechecks under writer ownership.
    pub async fn preflight_delete_threads(
        &self,
        thread_ids: &[ThreadId],
        include_fork_references: bool,
    ) -> ThreadStoreResult<()> {
        ensure_diagnostic_logs_available(self)?;
        if include_fork_references {
            checked_owned_rollouts(self, thread_ids).await?;
        } else {
            check_attached_children(self, &scan_reference_index(self).await?, thread_ids).await?;
        }
        self.image_db_for_delete(thread_ids).await?;
        Ok(())
    }

    pub(super) async fn image_db_for_delete(
        &self,
        thread_ids: &[ThreadId],
    ) -> ThreadStoreResult<Option<codex_rollout::RolloutImageDb>> {
        codex_rollout::RolloutImageDb::open_for_deletion(
            &self.config.codex_home,
            &self.config.sqlite,
            thread_ids,
        )
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to prepare thread image cleanup: {err}"),
        })
    }
}

fn ensure_diagnostic_logs_available(store: &LocalThreadStore) -> ThreadStoreResult<()> {
    if let Some(error) = store
        .state_db
        .as_ref()
        .and_then(|db| db.diagnostic_logs_error())
    {
        return Err(ThreadStoreError::Internal {
            message: format!("cannot delete thread while diagnostic logs are unavailable: {error}"),
        });
    }
    Ok(())
}

async fn check_attached_children(
    store: &LocalThreadStore,
    reference_index: &RolloutReferenceIndex,
    thread_ids: &[ThreadId],
) -> ThreadStoreResult<()> {
    let attached_child_error = |child: ThreadId| ThreadStoreError::InvalidRequest {
        message: format!(
            "cannot delete thread while attached thread {child} exists; delete the attached thread first"
        ),
    };
    if let Some(child) = reference_index.external_attached_child(thread_ids) {
        return Err(attached_child_error(child));
    }
    // A failed cleanup can leave an attached thread's state and images after its
    // rollout is gone. The parent must still be deleted together with that child.
    if let Some(state) = &store.state_db {
        let deleting: HashSet<_> = thread_ids.iter().copied().collect();
        for &parent in thread_ids {
            let children = state
                .list_attached_thread_ids(parent)
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to list attached threads for {parent}: {err}"),
                })?;
            if let Some(child) = children.into_iter().find(|child| !deleting.contains(child)) {
                return Err(attached_child_error(child));
            }
        }
    }
    Ok(())
}

async fn checked_owned_rollouts(
    store: &LocalThreadStore,
    thread_ids: &[ThreadId],
) -> ThreadStoreResult<HashMap<ThreadId, Vec<OwnedRollout>>> {
    let mut owned = HashMap::new();
    let mut targets = HashSet::new();
    for &thread_id in thread_ids {
        if let std::collections::hash_map::Entry::Vacant(entry) = owned.entry(thread_id) {
            let rollouts = owned_rollouts_for_thread(store, thread_id).await?;
            targets.extend(rollouts.iter().map(|rollout| rollout.rollout_id));
            entry.insert(rollouts);
        }
    }
    let index = scan_reference_index(store).await?;
    check_attached_children(store, &index, thread_ids).await?;
    // Plain, compressed and archived copies share one set of outgoing references.
    // Discount each source only once, and only when this request also removes it.
    let mut internal = HashMap::<RolloutId, usize>::new();
    for &source in &targets {
        if let Some(references) = index.direct_references(source) {
            for &target in references {
                if source != target && targets.contains(&target) {
                    *internal.entry(target).or_default() += 1;
                }
            }
        }
    }
    for &thread_id in thread_ids {
        for rollout in &owned[&thread_id] {
            if index.reference_count(rollout.rollout_id)
                > internal
                    .get(&rollout.rollout_id)
                    .copied()
                    .unwrap_or_default()
            {
                return Err(referenced_thread_error(thread_id));
            }
        }
    }
    Ok(owned)
}

/// A physical rollout whose ownership has been checked before any deletion-side effects.
#[derive(Clone)]
pub(super) struct OwnedRollout {
    pub(super) path: std::path::PathBuf,
    rollout_id: RolloutId,
    /// Noncanonical files are authenticated individually and must not authorize sibling deletion.
    authenticated_noncanonical: bool,
}

pub(super) async fn delete_thread(
    store: &LocalThreadStore,
    params: DeleteThreadParams,
) -> ThreadStoreResult<()> {
    let thread_id = params.thread_id;
    let (outcome, found) = delete_threads_with_pre_delete(
        store,
        DeleteThreadsParams {
            thread_ids: vec![thread_id],
        },
        |_| Ok(()),
    )
    .await?;
    if let Some(failure) = outcome.failure {
        return Err(failure.error);
    }
    if found {
        Ok(())
    } else {
        Err(ThreadStoreError::ThreadNotFound { thread_id })
    }
}

pub(super) async fn delete_threads(
    store: &LocalThreadStore,
    params: DeleteThreadsParams,
) -> ThreadStoreResult<()> {
    let outcome = delete_threads_with_outcome(store, params).await?;
    match outcome.failure {
        Some(failure) => Err(failure.error),
        None => Ok(()),
    }
}

pub(super) async fn delete_threads_with_outcome(
    store: &LocalThreadStore,
    params: DeleteThreadsParams,
) -> ThreadStoreResult<DeleteThreadsOutcome> {
    let (outcome, _) = delete_threads_with_pre_delete(store, params, |_| Ok(())).await?;
    Ok(outcome)
}

/// Also report whether any rollout, image owner or state row existed. A single deletion
/// distinguishes a missing thread from success, while a batch counts it as already deleted.
async fn delete_threads_with_pre_delete<F>(
    store: &LocalThreadStore,
    params: DeleteThreadsParams,
    mut pre_delete: F,
) -> ThreadStoreResult<(DeleteThreadsOutcome, bool)>
where
    F: FnMut(ThreadId) -> ThreadStoreResult<()>,
{
    let thread_ids = params.thread_ids;
    let mut outcome = DeleteThreadsOutcome {
        deleted_thread_ids: Vec::new(),
        failure: None,
    };
    if thread_ids.is_empty() {
        return Ok((outcome, false));
    }

    ensure_diagnostic_logs_available(store)?;
    let deletion_set: HashSet<_> = thread_ids.iter().copied().collect();
    let mut lock_thread_ids: Vec<_> = deletion_set.iter().copied().collect();
    lock_thread_ids.sort_unstable_by_key(ToString::to_string);
    let mut _lifecycle_guards = Vec::with_capacity(lock_thread_ids.len());
    for thread_id in &lock_thread_ids {
        _lifecycle_guards.push(store.live_writer_locks.lock_lifecycle(*thread_id).await);
    }
    let mut _live_writer_guards = Vec::with_capacity(lock_thread_ids.len());
    for &thread_id in &lock_thread_ids {
        _live_writer_guards.push(store.live_writer_locks.lock(thread_id).await);
    }
    let mut writer_guards = store
        .acquire_destructive_writer_locks(&lock_thread_ids)
        .await?;
    let mut owned_rollouts_by_thread = checked_owned_rollouts(store, &thread_ids).await?;
    // An existing history database must be accessible before any rollout is removed.
    let _ = super::thread_history::history_db_for_delete(store).await?;
    let mut image_db = store.image_db_for_delete(&lock_thread_ids).await?;
    if let Some(cleanup) = &store.thread_data_cleanup {
        cleanup(thread_ids.clone()).await?;
    }
    let mut stopped_writer = false;
    for &thread_id in &lock_thread_ids {
        let live_entry = store.live_recorders.lock().await.remove(&thread_id);
        if let Some(entry) = live_entry {
            stopped_writer = true;
            writer_guards.push(entry.writer_lock);
            entry
                .recorder
                .discard()
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to stop thread writer before deletion: {err}"),
                })?;
        }
    }
    // A queued write may have saved the thread's first image during shutdown.
    if stopped_writer && image_db.is_none() {
        image_db = store.image_db_for_delete(&lock_thread_ids).await?;
    }
    let mut found = false;
    for &thread_id in &thread_ids {
        if let Err(error) = pre_delete(thread_id) {
            outcome.failure = Some(DeleteThreadsFailure {
                thread_id: Some(thread_id),
                error,
            });
            return Ok((outcome, found));
        }
        let rollouts = owned_rollouts_by_thread
            .remove(&thread_id)
            .unwrap_or_default();
        found |= !rollouts.is_empty();
        if let Err(failure) = delete_thread_after_reference_check(store, thread_id, rollouts).await
        {
            if failure.thread_unavailable {
                outcome.deleted_thread_ids.push(thread_id);
            }
            outcome.failure = Some(DeleteThreadsFailure {
                thread_id: Some(thread_id),
                error: failure.error,
            });
            return Ok((outcome, found));
        }
        outcome.deleted_thread_ids.push(thread_id);
    }

    // Retain the retry graph until every rollout has been removed. Even if cleanup fails,
    // the caller needs to know which threads no longer have readable rollouts.
    match finish_delete_threads(store, &lock_thread_ids, image_db.as_ref(), found).await {
        Ok(found) => Ok((outcome, found)),
        Err(error) => {
            outcome.failure = Some(DeleteThreadsFailure {
                thread_id: None,
                error,
            });
            Ok((outcome, found))
        }
    }
}

pub(super) async fn finish_delete_threads(
    store: &LocalThreadStore,
    thread_ids: &[ThreadId],
    image_db: Option<&codex_rollout::RolloutImageDb>,
    mut found: bool,
) -> ThreadStoreResult<bool> {
    // Keep saved threads and their incoming spawn edges discoverable until
    // their images are gone. Only an unindexed thread needs its last image
    // owner to survive a failure while cleaning up residual state.
    let image_only = match (thread_ids, &store.state_db) {
        ([id], Some(state)) if !found || image_db.is_some() => {
            let has_state = state.has_thread_deletion_state(*id).await.map_err(|err| {
                ThreadStoreError::Internal {
                    message: format!("failed to inspect thread deletion state: {err}"),
                }
            })?;
            found |= has_state;
            !has_state && image_db.is_some()
        }
        _ => false,
    };
    if image_only {
        found |= delete_state_rows(store, thread_ids).await? > 0;
    }
    if let Some(db) = image_db {
        found |= db.delete_thread_images(thread_ids).await.map_err(|err| {
            ThreadStoreError::Internal {
                message: format!("failed to delete thread images: {err}"),
            }
        })?;
    }
    if !image_only {
        found |= delete_state_rows(store, thread_ids).await? > 0;
    }
    Ok(found)
}

pub(super) async fn delete_state_rows(
    store: &LocalThreadStore,
    thread_ids: &[ThreadId],
) -> ThreadStoreResult<u64> {
    let Some(state_db) = store.state_db.as_ref() else {
        return Ok(0);
    };
    state_db
        .delete_threads_strict(thread_ids)
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to delete thread state: {err}"),
        })
}

async fn scan_reference_index(
    store: &LocalThreadStore,
) -> ThreadStoreResult<RolloutReferenceIndex> {
    RolloutReferenceIndex::scan(store.config.codex_home.as_path())
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to scan fork history references: {err}"),
        })
}

fn referenced_thread_error(thread_id: codex_protocol::ThreadId) -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: format!("cannot delete thread {thread_id}: forked history still references it"),
    }
}

pub(super) async fn owned_rollouts_for_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Vec<OwnedRollout>> {
    let mut owned_rollouts =
        find_all_rollout_paths_by_thread_id(store.config.codex_home.as_path(), thread_id)
            .await
            .map_err(|err| ThreadStoreError::InvalidRequest {
                message: format!("failed to enumerate rollout files for thread {thread_id}: {err}"),
            })?
            .into_iter()
            .filter_map(|path| {
                codex_rollout::rollout_id_from_path(path.as_path()).map(|rollout_id| OwnedRollout {
                    path,
                    rollout_id,
                    authenticated_noncanonical: false,
                })
            })
            .collect::<Vec<_>>();

    if let Some(state_db) = store.state_db().await
        && let Some(selected_path) = state_db
            .find_rollout_path_by_id(thread_id, /*archived_only*/ None)
            .await
            .map_err(|err| ThreadStoreError::Internal {
                message: format!("failed to read selected rollout for {thread_id}: {err}"),
            })?
    {
        let Some(existing_path) =
            codex_rollout::existing_rollout_path(selected_path.as_path()).await
        else {
            // A failed batch retains state rows for already-removed rollouts. Only a missing
            // canonical selection with no remaining history can authorize that retry.
            if owned_rollouts.is_empty()
                && codex_rollout::thread_id_from_path(&selected_path) == Some(thread_id)
                && let Some(parent) = selected_path.parent()
            {
                scoped_rollout_path(
                    store.config.codex_home.join(SESSIONS_SUBDIR),
                    parent,
                    "sessions",
                )
                .or_else(|_| {
                    scoped_rollout_path(
                        store.config.codex_home.join(ARCHIVED_SESSIONS_SUBDIR),
                        parent,
                        "archived sessions",
                    )
                })?;
                return Ok(owned_rollouts);
            }
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "selected rollout `{}` for thread {thread_id} does not exist",
                    selected_path.display()
                ),
            });
        };
        let canonical_path = scoped_rollout_path(
            store.config.codex_home.join(SESSIONS_SUBDIR),
            existing_path.as_path(),
            "sessions",
        )
        .or_else(|_| {
            scoped_rollout_path(
                store.config.codex_home.join(ARCHIVED_SESSIONS_SUBDIR),
                existing_path.as_path(),
                "archived sessions",
            )
        })?;
        if let Some(encoded_thread_id) = codex_rollout::thread_id_from_path(&canonical_path) {
            if encoded_thread_id != thread_id {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!(
                        "selected rollout `{}` encodes thread {encoded_thread_id}, not {thread_id}",
                        existing_path.display()
                    ),
                });
            }
        } else {
            let mut sibling_paths = vec![codex_rollout::plain_rollout_path(&canonical_path)];
            sibling_paths.push(sibling_paths[0].with_extension("jsonl.zst"));
            for sibling_path in sibling_paths {
                if !sibling_path.exists() {
                    continue;
                }
                let sibling_path = scoped_rollout_path(
                    store.config.codex_home.join(SESSIONS_SUBDIR),
                    sibling_path.as_path(),
                    "sessions",
                )
                .or_else(|_| {
                    scoped_rollout_path(
                        store.config.codex_home.join(ARCHIVED_SESSIONS_SUBDIR),
                        sibling_path.as_path(),
                        "archived sessions",
                    )
                })?;
                let metadata = codex_rollout::read_session_meta_line_exact(sibling_path.as_path())
                    .await
                    .map_err(|err| ThreadStoreError::InvalidRequest {
                        message: format!(
                            "selected noncanonical rollout `{}` could not be authenticated: {err}",
                            sibling_path.display()
                        ),
                    })?;
                if metadata.meta.id != thread_id {
                    return Err(ThreadStoreError::InvalidRequest {
                        message: format!(
                            "selected noncanonical rollout `{}` belongs to thread {}, not {thread_id}",
                            sibling_path.display(),
                            metadata.meta.id
                        ),
                    });
                }
                if !owned_rollouts
                    .iter()
                    .any(|rollout| rollout.path == sibling_path)
                {
                    owned_rollouts.push(OwnedRollout {
                        path: sibling_path,
                        rollout_id: thread_id,
                        authenticated_noncanonical: true,
                    });
                }
            }
        }
        if codex_rollout::thread_id_from_path(&canonical_path).is_none()
            && !owned_rollouts
                .iter()
                .any(|rollout| rollout.authenticated_noncanonical)
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "selected noncanonical rollout `{}` has no readable representation",
                    existing_path.display()
                ),
            });
        }
    }

    owned_rollouts.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(owned_rollouts)
}

pub(super) async fn delete_thread_after_reference_check(
    store: &LocalThreadStore,
    thread_id: codex_protocol::ThreadId,
    owned_rollouts: Vec<OwnedRollout>,
) -> Result<(), DeleteThreadFailure> {
    let mut rollout_ids = owned_rollouts
        .iter()
        .map(|rollout| rollout.rollout_id)
        .collect::<HashSet<_>>();
    // Remove rows created before rollout replacement used the physical rollout ID as its key.
    rollout_ids.insert(thread_id);
    for rollout in &owned_rollouts {
        if let Err(error) = delete_owned_rollout_file(store, rollout, thread_id) {
            return Err(DeleteThreadFailure {
                error,
                thread_unavailable: !owned_rollouts_have_readable_representation(&owned_rollouts)
                    .await,
            });
        }
    }
    // History readers can project while a thread is live. Unlink the rollouts before
    // clearing the projection checkpoint so queued batches cannot recreate deleted rows.
    super::thread_history::delete_threads(store, &rollout_ids.into_iter().collect::<Vec<_>>())
        .await
        .map_err(|error| DeleteThreadFailure {
            error,
            thread_unavailable: true,
        })?;
    remove_thread_name_entries(store.config.codex_home.as_path(), thread_id)
        .await
        .map_err(|err| DeleteThreadFailure {
            error: ThreadStoreError::Internal {
                message: format!(
                    "failed to delete thread name index entries for {thread_id}: {err}"
                ),
            },
            thread_unavailable: true,
        })?;
    Ok(())
}

/// Records whether a failed deletion has already removed the thread's readable rollout data.
pub(super) struct DeleteThreadFailure {
    pub(super) error: ThreadStoreError,
    pub(super) thread_unavailable: bool,
}

async fn owned_rollouts_have_readable_representation(owned_rollouts: &[OwnedRollout]) -> bool {
    for rollout in owned_rollouts {
        if codex_rollout::existing_rollout_path(rollout.path.as_path())
            .await
            .is_some()
        {
            return true;
        }
    }
    false
}

pub(super) fn delete_rollout_file(
    store: &LocalThreadStore,
    rollout_path: &Path,
) -> ThreadStoreResult<bool> {
    let thread_id = codex_rollout::thread_id_from_path(rollout_path).ok_or_else(|| {
        ThreadStoreError::InvalidRequest {
            message: format!(
                "rollout path `{}` has an invalid filename",
                rollout_path.display()
            ),
        }
    })?;
    delete_owned_rollout_file(
        store,
        &OwnedRollout {
            path: rollout_path.to_path_buf(),
            rollout_id: codex_rollout::rollout_id_from_path(rollout_path).unwrap_or(thread_id),
            authenticated_noncanonical: false,
        },
        thread_id,
    )
}

fn delete_owned_rollout_file(
    store: &LocalThreadStore,
    rollout: &OwnedRollout,
    thread_id: codex_protocol::ThreadId,
) -> ThreadStoreResult<bool> {
    if rollout.authenticated_noncanonical {
        return delete_rollout_path(
            store,
            rollout.path.as_path(),
            thread_id,
            /*authenticated_noncanonical*/ true,
        );
    }
    let plain_path = codex_rollout::plain_rollout_path(rollout.path.as_path());
    let compressed_path = plain_path.with_extension("jsonl.zst");
    let deleted_plain = delete_rollout_path(
        store,
        plain_path.as_path(),
        thread_id,
        rollout.authenticated_noncanonical,
    )?;
    let deleted_compressed = delete_rollout_path(
        store,
        compressed_path.as_path(),
        thread_id,
        rollout.authenticated_noncanonical,
    )?;
    Ok(deleted_plain || deleted_compressed)
}

fn delete_rollout_path(
    store: &LocalThreadStore,
    rollout_path: &Path,
    thread_id: codex_protocol::ThreadId,
    authenticated_noncanonical: bool,
) -> ThreadStoreResult<bool> {
    let canonical_rollout_path = scoped_rollout_path(
        store.config.codex_home.join(SESSIONS_SUBDIR),
        rollout_path,
        "sessions",
    )
    .or_else(|_| {
        scoped_rollout_path(
            store.config.codex_home.join(ARCHIVED_SESSIONS_SUBDIR),
            rollout_path,
            "archived sessions",
        )
    })
    .or_else(|err| match rollout_path.try_exists() {
        Ok(false) => Ok(rollout_path.to_path_buf()),
        Ok(true) | Err(_) => Err(err),
    })?;
    if !authenticated_noncanonical {
        matching_rollout_file_name(&canonical_rollout_path, thread_id, rollout_path)?;
    }
    match std::fs::remove_file(&canonical_rollout_path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(ThreadStoreError::Internal {
            message: format!(
                "failed to delete rollout file `{}`: {err}",
                canonical_rollout_path.display()
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use codex_protocol::ThreadId;
    use codex_protocol::protocol::HistoryPosition;
    use codex_protocol::protocol::RolloutReferenceItem;
    use codex_protocol::protocol::ThreadHistoryMode;
    use codex_protocol::protocol::ThreadMemoryMode;
    use codex_rollout::RolloutImageMode;
    use codex_rollout::RolloutImageOwner;
    use codex_rollout::RolloutItem;
    use codex_rollout::RolloutLine;
    use codex_utils_absolute_path::test_support::PathExt;
    use pretty_assertions::assert_eq;
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::*;
    use crate::ResumeThreadParams;
    use crate::ThreadPersistenceMetadata;
    use crate::ThreadStore;
    use crate::local::LocalThreadStore;
    use crate::local::test_support::test_config;
    use crate::local::test_support::write_archived_session_file;
    use crate::local::test_support::write_session_file;
    use crate::local::test_support::write_session_file_with;
    use crate::local::test_support::write_session_file_with_history_mode;

    #[tokio::test]
    async fn delete_thread_removes_active_and_archived_rollouts() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let active_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", Uuid::from_u128(301))
                .expect("session file");
        let compressed_path = active_path.with_extension("jsonl.zst");
        std::fs::write(&compressed_path, b"compressed sibling").expect("compressed sibling");
        let cases = [
            (Uuid::from_u128(301), active_path),
            (
                Uuid::from_u128(302),
                write_archived_session_file(
                    home.path(),
                    "2025-01-03T12-00-00",
                    Uuid::from_u128(302),
                )
                .expect("archived session file"),
            ),
        ];

        for (uuid, path) in cases {
            let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
            store
                .delete_thread(DeleteThreadParams { thread_id })
                .await
                .expect("delete thread");

            assert!(!path.exists());
        }
        assert!(!compressed_path.exists());
    }

    #[tokio::test]
    async fn delete_threads_reports_removed_rollouts_when_image_cleanup_needs_retry()
    -> Result<(), Box<dyn std::error::Error>> {
        let home = TempDir::new()?;
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::from_u128(332);
        let path = write_session_file(home.path(), "2025-01-03T12-00-00", Uuid::from_u128(332))?;
        crate::local::test_support::store_image(
            home.path(),
            RolloutImageOwner::new(thread_id.into(), thread_id),
            "data:image/png;base64,YQ==",
        )
        .await;
        let db = store
            .config
            .sqlite
            .open_read_write_pool(&codex_rollout::image_db_path(home.path()))
            .await?;
        sqlx::query(
            "CREATE TRIGGER fail BEFORE DELETE ON image_owners
             BEGIN SELECT RAISE(ABORT, 'blocked'); END",
        )
        .execute(&db)
        .await?;
        let thread_ids = vec![thread_id, ThreadId::new()];
        let outcome = store
            .delete_threads_with_outcome(DeleteThreadsParams {
                thread_ids: thread_ids.clone(),
            })
            .await?;
        assert_eq!(outcome.deleted_thread_ids, thread_ids);
        let failure = outcome.failure.expect("image cleanup failure");
        assert_eq!(failure.thread_id, None);
        assert!(failure.error.to_string().contains("blocked"));
        assert!(!path.exists());
        assert!(store.has_owned_thread_images(thread_id).await?);

        sqlx::query("DROP TRIGGER fail").execute(&db).await?;
        store
            .delete_threads(DeleteThreadsParams { thread_ids })
            .await?;
        assert!(!store.has_owned_thread_images(thread_id).await?);
        Ok(())
    }

    #[tokio::test]
    async fn delete_threads_reports_exact_prefix_before_member_failure() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let state_db = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("initialize state database");
        let store = LocalThreadStore::new(config, Some(state_db.clone()));
        let first_uuid = Uuid::from_u128(320);
        let first_thread_id =
            ThreadId::from_string(&first_uuid.to_string()).expect("valid first thread id");
        let first_path = write_session_file(home.path(), "2025-01-03T12-00-00", first_uuid)
            .expect("first session file");
        let failed_uuid = Uuid::from_u128(321);
        let failed_thread_id =
            ThreadId::from_string(&failed_uuid.to_string()).expect("valid failed thread id");
        let failed_path = write_session_file(home.path(), "2025-01-03T12-00-01", failed_uuid)
            .expect("failed session file");
        let suffix_uuid = Uuid::from_u128(322);
        let suffix_thread_id =
            ThreadId::from_string(&suffix_uuid.to_string()).expect("valid suffix thread id");
        let suffix_path = write_session_file(home.path(), "2025-01-03T12-00-02", suffix_uuid)
            .expect("suffix session file");
        let thread_ids = vec![first_thread_id, failed_thread_id, suffix_thread_id];
        for (thread_id, path) in [
            (first_thread_id, &first_path),
            (failed_thread_id, &failed_path),
            (suffix_thread_id, &suffix_path),
        ] {
            let mut metadata = codex_state::ThreadMetadataBuilder::new(
                thread_id,
                path.clone(),
                chrono::Utc::now(),
                codex_protocol::protocol::SessionSource::Cli,
            )
            .build("test-provider");
            metadata.cwd = home.path().to_path_buf();
            state_db
                .upsert_thread(&metadata)
                .await
                .expect("insert thread");
        }
        for child_id in [first_thread_id, failed_thread_id] {
            state_db
                .upsert_thread_spawn_edge(
                    suffix_thread_id,
                    child_id,
                    codex_state::DirectionalThreadSpawnEdgeStatus::Open,
                )
                .await
                .expect("insert retry graph edge");
        }
        let descendants = state_db
            .list_thread_spawn_descendants(suffix_thread_id)
            .await
            .expect("read retry graph");
        assert_eq!(descendants.len(), 2);

        let (outcome, _) = delete_threads_with_pre_delete(
            &store,
            DeleteThreadsParams {
                thread_ids: thread_ids.clone(),
            },
            |thread_id| {
                if thread_id == failed_thread_id {
                    return Err(ThreadStoreError::Internal {
                        message: "injected second-member failure".to_string(),
                    });
                }
                Ok(())
            },
        )
        .await
        .expect("batch outcome");

        assert_eq!(outcome.deleted_thread_ids, vec![first_thread_id]);
        let failure = outcome.failure.expect("injected failure");
        assert_eq!(failure.thread_id, Some(failed_thread_id));
        assert!(matches!(failure.error, ThreadStoreError::Internal { .. }));
        assert!(!first_path.exists());
        assert!(failed_path.exists());
        assert!(suffix_path.exists());
        for &thread_id in &thread_ids {
            assert!(
                state_db
                    .get_thread(thread_id)
                    .await
                    .expect("read retained metadata")
                    .is_some()
            );
        }
        assert_eq!(
            state_db
                .list_thread_spawn_descendants(suffix_thread_id)
                .await
                .expect("read retained retry graph"),
            descendants
        );

        let retry = store
            .delete_threads_with_outcome(DeleteThreadsParams {
                thread_ids: thread_ids.clone(),
            })
            .await
            .expect("retry batch including already-removed canonical rollout");
        assert!(retry.failure.is_none());
        assert_eq!(retry.deleted_thread_ids, thread_ids);
        assert!(!failed_path.exists());
        assert!(!suffix_path.exists());
        for thread_id in thread_ids {
            assert!(
                state_db
                    .get_thread(thread_id)
                    .await
                    .expect("read deleted metadata")
                    .is_none()
            );
        }
        assert!(
            state_db
                .list_thread_spawn_descendants(suffix_thread_id)
                .await
                .expect("read deleted retry graph")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn delete_thread_rejects_referenced_paginated_history() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let source_uuid = Uuid::from_u128(303);
        let source_thread_id =
            ThreadId::from_string(&source_uuid.to_string()).expect("valid source thread id");
        let source_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            source_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("source session file");
        let child_path = write_session_file_with(
            home.path(),
            home.path().join(ARCHIVED_SESSIONS_SUBDIR),
            "2025-01-03T12-00-01",
            Uuid::from_u128(304),
            "Archived user message",
            Some("test-provider"),
            ThreadHistoryMode::Paginated,
        )
        .expect("child session file");
        set_history_base(
            child_path.as_path(),
            HistoryPosition {
                thread_id: source_thread_id,
                end_ordinal_exclusive: 1,
                end_byte_offset: std::fs::metadata(source_path.as_path())
                    .expect("source rollout metadata")
                    .len(),
            },
        );

        let err = store
            .delete_thread(DeleteThreadParams {
                thread_id: source_thread_id,
            })
            .await
            .expect_err("referenced source should not be deleted");

        assert_eq!(
            err.to_string(),
            format!(
                "invalid thread-store request: cannot delete thread {source_thread_id}: forked history still references it"
            )
        );
        assert!(source_path.exists());
    }

    #[tokio::test]
    async fn delete_thread_rejects_reference_to_reverted_rollout() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_uuid = Uuid::from_u128(320);
        let thread_id = ThreadId::from_string(&thread_uuid.to_string()).expect("thread id");
        let source_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            thread_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("source session file");
        let replacement_uuid = Uuid::from_u128(321);
        let replacement_rollout_id =
            ThreadId::from_string(&replacement_uuid.to_string()).expect("replacement rollout id");
        let replacement_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-01",
            replacement_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("replacement session file");
        set_thread_id(replacement_path.as_path(), thread_id);
        set_history_base(
            replacement_path.as_path(),
            HistoryPosition {
                thread_id,
                end_ordinal_exclusive: 1,
                end_byte_offset: std::fs::metadata(source_path.as_path())
                    .expect("source rollout metadata")
                    .len(),
            },
        );
        let child_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-02",
            Uuid::from_u128(322),
            ThreadHistoryMode::Paginated,
        )
        .expect("child session file");
        set_history_base(
            child_path.as_path(),
            HistoryPosition {
                thread_id: replacement_rollout_id,
                end_ordinal_exclusive: 1,
                end_byte_offset: std::fs::metadata(replacement_path.as_path())
                    .expect("replacement rollout metadata")
                    .len(),
            },
        );

        let err = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("referenced replacement should not be deleted");

        assert_eq!(
            err.to_string(),
            format!(
                "invalid thread-store request: cannot delete thread {thread_id}: forked history still references it"
            )
        );
        assert!(source_path.exists());
        assert!(replacement_path.exists());
    }

    #[tokio::test]
    async fn delete_thread_ignores_unreadable_reference_metadata() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let source_uuid = Uuid::from_u128(305);
        let source_thread_id =
            ThreadId::from_string(&source_uuid.to_string()).expect("valid source thread id");
        let source_path = write_session_file(home.path(), "2025-01-03T12-00-00", source_uuid)
            .expect("source session file");
        let unreadable_path = source_path.with_file_name(format!(
            "rollout-2025-01-03T12-00-01-{}.jsonl",
            Uuid::from_u128(306)
        ));
        std::fs::write(unreadable_path, "{not json}\n").expect("unreadable rollout metadata");

        store
            .delete_thread(DeleteThreadParams {
                thread_id: source_thread_id,
            })
            .await
            .expect("unreadable metadata should not block delete");

        assert!(!source_path.exists());
    }

    #[tokio::test]
    async fn delete_threads_allows_internal_history_references() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let source_uuid = Uuid::from_u128(307);
        let source_thread_id =
            ThreadId::from_string(&source_uuid.to_string()).expect("valid source thread id");
        let source_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            source_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("source session file");
        let child_uuid = Uuid::from_u128(308);
        let child_thread_id =
            ThreadId::from_string(&child_uuid.to_string()).expect("valid child thread id");
        let child_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-01",
            child_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("child session file");
        set_history_base(
            child_path.as_path(),
            HistoryPosition {
                thread_id: source_thread_id,
                end_ordinal_exclusive: 1,
                end_byte_offset: std::fs::metadata(source_path.as_path())
                    .expect("source rollout metadata")
                    .len(),
            },
        );

        store
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![child_thread_id, source_thread_id],
            })
            .await
            .expect("internal references should not block batch delete");

        assert!(!source_path.exists());
        assert!(!child_path.exists());
    }

    #[tokio::test]
    async fn delete_thread_checks_every_physical_rollout_reference_before_deleting() {
        let home = TempDir::new().expect("temp dir");
        let thread_uuid = Uuid::from_u128(320);
        let thread_id = ThreadId::from_string(&thread_uuid.to_string()).expect("thread id");
        let first_rollout_id =
            ThreadId::from_string(&Uuid::from_u128(321).to_string()).expect("first rollout id");
        let second_rollout_id =
            ThreadId::from_string(&Uuid::from_u128(322).to_string()).expect("second rollout id");
        let source = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            thread_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("source session file");
        let first_path = source.with_file_name(format!(
            "rollout-2025-01-03T12-00-00-{thread_id}_{first_rollout_id}.jsonl"
        ));
        std::fs::rename(&source, &first_path).expect("rename first physical rollout");
        let archived_root = home.path().join(ARCHIVED_SESSIONS_SUBDIR);
        std::fs::create_dir_all(&archived_root).expect("archived root");
        let second_path = archived_root.join(format!(
            "rollout-2025-01-03T12-00-01-{thread_id}_{second_rollout_id}.jsonl"
        ));
        std::fs::copy(&first_path, &second_path).expect("copy second physical rollout");

        let child_uuid = Uuid::from_u128(323);
        let child_id = ThreadId::from_string(&child_uuid.to_string()).expect("child id");
        let child_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-02",
            child_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("child session file");
        let reference = RolloutLine {
            timestamp: "2025-01-03T12:00:02Z".to_string(),
            ordinal: Some(1),
            item: RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_path: first_path.clone(),
                thread_id: Some(thread_id),
                rollout_id: Some(first_rollout_id),
                rollout_timestamp: None,
                segment_id: None,
                max_depth: 2,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
        };
        let contents = std::fs::read_to_string(&child_path).expect("read child rollout");
        let (head, tail) = contents
            .split_once('\n')
            .expect("child rollout has session metadata");
        std::fs::write(
            &child_path,
            format!(
                "{head}\n{}\n{tail}",
                serde_json::to_string(&reference).expect("serialize reference")
            ),
        )
        .expect("insert child reference");
        let archived_child_path =
            archived_root.join(child_path.file_name().expect("child rollout filename"));
        std::fs::copy(&child_path, &archived_child_path)
            .expect("copy duplicate child physical rollout");
        let external_uuid = Uuid::from_u128(325);
        let external_id = ThreadId::from_string(&external_uuid.to_string()).expect("external id");
        let external_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-03",
            external_uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("external child session file");
        let contents = std::fs::read_to_string(&external_path).expect("read external rollout");
        let (head, tail) = contents
            .split_once('\n')
            .expect("external rollout has session metadata");
        std::fs::write(
            &external_path,
            format!(
                "{head}\n{}\n{tail}",
                serde_json::to_string(&reference).expect("serialize external reference")
            ),
        )
        .expect("insert external reference");
        let config = test_config(home.path());
        let rollout_config = codex_rollout::RolloutConfig {
            codex_home: config.codex_home.clone(),
            sqlite: config.sqlite.clone(),
            cwd: home.path().to_path_buf(),
            model_provider_id: config.default_model_provider_id.clone(),
            generate_memories: false,
        };
        let state_db = codex_rollout::state_db::try_init(&rollout_config)
            .await
            .expect("backfill physical rollouts");
        let cleanup_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = LocalThreadStore::new(config, Some(state_db)).with_thread_data_cleanup({
            let cleanup_calls = cleanup_calls.clone();
            let first_path = first_path.clone();
            let second_path = second_path.clone();
            move |thread_ids| {
                assert_eq!(thread_ids, vec![thread_id, child_id, external_id]);
                assert!(first_path.exists());
                assert!(second_path.exists());
                cleanup_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        });
        for rollout_id in [thread_id, first_rollout_id, second_rollout_id] {
            super::super::thread_history::apply_projection(
                &store,
                rollout_id,
                /*rollout_path*/ None,
                /*start_offset*/ 0,
                /*next_offset*/ 0,
                /*initial_ordinal*/ 0,
                Vec::new(),
            )
            .await
            .expect("seed physical projection");
        }

        let error = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("old physical rollout reference must block deletion");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert_eq!(cleanup_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(first_path.exists());
        assert!(second_path.exists());
        assert!(child_path.exists());

        let error = store
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![thread_id, child_id],
            })
            .await
            .expect_err("external reference must survive duplicate internal child subtraction");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert_eq!(cleanup_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(first_path.exists());
        assert!(second_path.exists());
        assert!(child_path.exists());
        assert!(archived_child_path.exists());

        store
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![thread_id, child_id, external_id],
            })
            .await
            .expect("batch deletion should discount each direct reference once");
        assert_eq!(cleanup_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!first_path.exists());
        assert!(!second_path.exists());
        assert!(!child_path.exists());
        assert!(!archived_child_path.exists());
        assert!(!external_path.exists());
        for rollout_id in [thread_id, first_rollout_id, second_rollout_id] {
            assert!(
                super::super::thread_history::projection_state(&store, rollout_id)
                    .await
                    .expect("read deleted projection")
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn delete_thread_accepts_authenticated_selected_noncanonical_rollout() {
        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(324);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
        let canonical_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        let imported_path = canonical_path.with_file_name("rollout-imported.jsonl");
        std::fs::rename(&canonical_path, &imported_path).expect("rename imported rollout");
        let config = test_config(home.path());
        let rollout_config = codex_rollout::RolloutConfig {
            codex_home: config.codex_home.clone(),
            sqlite: config.sqlite.clone(),
            cwd: home.path().to_path_buf(),
            model_provider_id: config.default_model_provider_id.clone(),
            generate_memories: false,
        };
        let state_db = codex_rollout::state_db::try_init(&rollout_config)
            .await
            .expect("backfill imported rollout");
        let store = LocalThreadStore::new(config, Some(state_db));

        store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect("delete authenticated imported rollout");

        assert!(!imported_path.exists());
    }

    #[tokio::test]
    async fn delete_thread_rejects_mismatched_noncanonical_sibling_before_mutation() {
        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(326);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
        let canonical_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        let imported_path = canonical_path.with_file_name("rollout-imported.jsonl");
        std::fs::rename(&canonical_path, &imported_path).expect("rename imported rollout");
        let config = test_config(home.path());
        let rollout_config = codex_rollout::RolloutConfig {
            codex_home: config.codex_home.clone(),
            sqlite: config.sqlite.clone(),
            cwd: home.path().to_path_buf(),
            model_provider_id: config.default_model_provider_id.clone(),
            generate_memories: false,
        };
        let state_db = codex_rollout::state_db::try_init(&rollout_config)
            .await
            .expect("backfill imported rollout");

        let sibling_uuid = Uuid::from_u128(327);
        let sibling_source = write_session_file(home.path(), "2025-01-03T12-00-01", sibling_uuid)
            .expect("sibling session file");
        let compressed_sibling = imported_path.with_extension("jsonl.zst");
        let sibling_bytes = std::fs::read(&sibling_source).expect("read sibling rollout");
        std::fs::write(
            &compressed_sibling,
            zstd::stream::encode_all(sibling_bytes.as_slice(), 3).expect("compress sibling"),
        )
        .expect("write mismatched compressed sibling");
        let store = LocalThreadStore::new(config, Some(state_db));

        let error = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("mismatched sibling must fail before deletion");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert!(imported_path.exists());
        assert!(compressed_sibling.exists());
    }

    #[tokio::test]
    async fn delete_thread_rejects_missing_selected_rollout_before_mutation() {
        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(328);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
        let rollout_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        let config = test_config(home.path());
        let rollout_config = codex_rollout::RolloutConfig {
            codex_home: config.codex_home.clone(),
            sqlite: config.sqlite.clone(),
            cwd: home.path().to_path_buf(),
            model_provider_id: config.default_model_provider_id.clone(),
            generate_memories: false,
        };
        let state_db = codex_rollout::state_db::try_init(&rollout_config)
            .await
            .expect("backfill rollout");
        let mut metadata = state_db
            .get_thread(thread_id)
            .await
            .expect("read selected rollout")
            .expect("thread metadata");
        metadata.rollout_path = rollout_path.with_file_name("rollout-missing.jsonl");
        state_db
            .upsert_thread(&metadata)
            .await
            .expect("select missing rollout");
        let store = LocalThreadStore::new(config, Some(state_db.clone()));

        let error = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("missing selected rollout must fail before deletion");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert!(rollout_path.exists());

        let missing_canonical = write_session_file(home.path(), "2025-01-04T12-00-00", uuid)
            .expect("canonical sibling");
        std::fs::remove_file(&missing_canonical).expect("remove selected sibling");
        metadata.rollout_path = missing_canonical;
        state_db
            .upsert_thread(&metadata)
            .await
            .expect("select missing sibling");
        assert!(matches!(
            store.delete_thread(DeleteThreadParams { thread_id }).await,
            Err(ThreadStoreError::InvalidRequest { .. })
        ));
        assert!(rollout_path.exists());

        std::fs::remove_file(&rollout_path).expect("remove remaining owned rollout");
        std::fs::create_dir_all(home.path().join(ARCHIVED_SESSIONS_SUBDIR))
            .expect("create archived sessions root");
        let outside = TempDir::new().expect("outside temp dir");
        let mismatched =
            write_session_file(home.path(), "2025-01-04T12-00-00", Uuid::from_u128(330))
                .expect("mismatched canonical rollout");
        std::fs::remove_file(&mismatched).expect("remove mismatched rollout");
        for selected_path in [
            outside
                .path()
                .join(rollout_path.file_name().expect("canonical filename")),
            mismatched,
            rollout_path.with_file_name("rollout-missing.jsonl"),
        ] {
            metadata.rollout_path = selected_path;
            state_db
                .upsert_thread(&metadata)
                .await
                .expect("select untrusted missing rollout");
            assert!(matches!(
                store.delete_thread(DeleteThreadParams { thread_id }).await,
                Err(ThreadStoreError::InvalidRequest { .. })
            ));
            assert!(
                state_db
                    .get_thread(thread_id)
                    .await
                    .expect("read retained thread")
                    .is_some()
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_thread_rejects_out_of_scope_noncanonical_sibling_before_mutation() {
        use std::os::unix::fs::symlink;

        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(329);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
        let canonical_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        let imported_path = canonical_path.with_file_name("rollout-imported.jsonl");
        std::fs::rename(&canonical_path, &imported_path).expect("rename imported rollout");
        let config = test_config(home.path());
        let rollout_config = codex_rollout::RolloutConfig {
            codex_home: config.codex_home.clone(),
            sqlite: config.sqlite.clone(),
            cwd: home.path().to_path_buf(),
            model_provider_id: config.default_model_provider_id.clone(),
            generate_memories: false,
        };
        let state_db = codex_rollout::state_db::try_init(&rollout_config)
            .await
            .expect("backfill imported rollout");
        let outside_sibling = home.path().join("outside-rollout.jsonl.zst");
        std::fs::create_dir_all(home.path().join(ARCHIVED_SESSIONS_SUBDIR))
            .expect("create archived sessions root");
        std::fs::write(
            &outside_sibling,
            zstd::stream::encode_all(
                std::fs::read(&imported_path)
                    .expect("read imported rollout")
                    .as_slice(),
                3,
            )
            .expect("compress outside sibling"),
        )
        .expect("write outside sibling");
        let sibling_link = imported_path.with_extension("jsonl.zst");
        symlink(&outside_sibling, &sibling_link).expect("link outside sibling");
        let store = LocalThreadStore::new(config, Some(state_db));
        super::super::thread_history::apply_projection(
            &store,
            thread_id,
            /*rollout_path*/ None,
            /*start_offset*/ 0,
            /*next_offset*/ 0,
            /*initial_ordinal*/ 0,
            Vec::new(),
        )
        .await
        .expect("seed projection");

        let error = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("out-of-scope sibling must fail before deletion");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert!(imported_path.exists());
        assert!(
            super::super::thread_history::projection_state(&store, thread_id)
                .await
                .expect("read projection")
                .is_some()
        );
    }

    #[tokio::test]
    async fn delete_threads_rejects_owned_descendants_before_deleting_anything() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let owner = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        for (parent_uuid, child_uuid, history_mode) in [
            (
                Uuid::from_u128(309),
                Uuid::from_u128(310),
                ThreadHistoryMode::Legacy,
            ),
            (
                Uuid::from_u128(312),
                Uuid::from_u128(313),
                ThreadHistoryMode::Paginated,
            ),
        ] {
            let parent_thread_id =
                ThreadId::from_string(&parent_uuid.to_string()).expect("valid parent thread id");
            let parent_path = write_session_file_with_history_mode(
                home.path(),
                "2025-01-03T12-00-00",
                parent_uuid,
                history_mode,
            )
            .expect("parent session file");
            let child_thread_id =
                ThreadId::from_string(&child_uuid.to_string()).expect("valid child thread id");
            let child_path = write_session_file_with_history_mode(
                home.path(),
                "2025-01-03T12-00-01",
                child_uuid,
                history_mode,
            )
            .expect("child session file");
            let _owner_guard = owner
                .acquire_writer_lock(child_thread_id)
                .expect("acquire child writer lock");

            let error = store
                .delete_threads(DeleteThreadsParams {
                    thread_ids: vec![parent_thread_id, child_thread_id],
                })
                .await
                .expect_err("owned descendant should block deletion");

            assert!(matches!(error, ThreadStoreError::Conflict { .. }));
            assert!(parent_path.exists());
            assert!(child_path.exists());
        }
    }

    #[tokio::test]
    async fn delete_threads_rejects_owned_thread_before_rollout_materializes() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let owner = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();
        let _owner_guard = owner
            .acquire_writer_lock(thread_id)
            .expect("acquire writer lock before rollout exists");

        let error = store
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![thread_id],
            })
            .await
            .expect_err("owned thread should block deletion before rollout exists");

        assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    }

    #[tokio::test]
    async fn delete_threads_removes_rollout_with_unreadable_metadata() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = Uuid::from_u128(311);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        crate::local::test_support::store_image(
            home.path(),
            RolloutImageOwner::new(thread_id.into(), thread_id),
            "data:image/png;base64,YQ==",
        )
        .await;
        std::fs::write(&rollout_path, "{not json}\n").expect("damage rollout metadata");

        store
            .delete_threads(DeleteThreadsParams {
                thread_ids: vec![thread_id],
            })
            .await
            .expect("delete rollout with unreadable metadata");

        assert!(!rollout_path.exists());
        assert!(!store.has_owned_thread_images(thread_id).await.unwrap());
    }

    #[tokio::test]
    async fn delete_rollout_file_treats_vanished_path_as_already_deleted() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let uuid = Uuid::from_u128(305);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let path =
            write_session_file(home.path(), "2025-01-03T12-00-00", uuid).expect("session file");
        std::fs::remove_file(&path).expect("remove session file");

        assert!(
            !delete_owned_rollout_file(
                &store,
                &OwnedRollout {
                    path,
                    rollout_id: thread_id,
                    authenticated_noncanonical: false,
                },
                thread_id,
            )
            .expect("delete rollout")
        );
    }

    #[tokio::test]
    async fn delete_thread_without_state_db_preserves_materialized_thread_history() {
        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let store = LocalThreadStore::new(config.clone(), /*state_db*/ None);
        let uuid = Uuid::from_u128(312);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("session file");
        let pool = codex_state::open_thread_history_db(&config.sqlite)
            .await
            .expect("open existing thread history database");
        let thread_id_string = thread_id.to_string();
        sqlx::query(
            "INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status) VALUES (?, 'turn-1', 1, 'completed')",
        )
        .bind(thread_id_string.as_str())
        .execute(&pool)
        .await
        .expect("insert turn");
        sqlx::query(
            "INSERT INTO thread_items (thread_id, turn_id, item_id, rollout_ordinal, created_at_ms, item_json) VALUES (?, 'turn-1', 'item-1', 2, 1, '{}')",
        )
        .bind(thread_id_string.as_str())
        .execute(&pool)
        .await
        .expect("insert item");
        sqlx::query(
            "INSERT INTO thread_realtime_items (thread_id, item_id, rollout_ordinal, created_at_ms, item_type, item_json) VALUES (?, 'realtime-1', 3, 1, 'realtime_session_started', '{}')",
        )
        .bind(thread_id_string.as_str())
        .execute(&pool)
        .await
        .expect("insert realtime item");
        sqlx::query(
            "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, 3, 3)",
        )
        .bind(thread_id_string.as_str())
        .execute(&pool)
        .await
        .expect("insert projection state");

        let error = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("projected history without a state database should prevent deletion");

        assert!(matches!(
            error,
            ThreadStoreError::Unsupported {
                operation: "paginated_history"
            }
        ));
        assert!(rollout_path.exists());
        let counts = sqlx::query_as::<_, (i64, i64, i64, i64)>(
            r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?)
            "#,
        )
        .bind(thread_id_string.as_str())
        .bind(thread_id_string.as_str())
        .bind(thread_id_string.as_str())
        .bind(thread_id_string.as_str())
        .fetch_one(&pool)
        .await
        .expect("read preserved history rows");
        assert_eq!(counts, (1, 1, 1, 1));
    }

    #[tokio::test]
    async fn delete_thread_removes_materialized_thread_history() {
        use codex_protocol::items::AgentMessageContent;
        use codex_protocol::items::AgentMessageItem;
        use codex_protocol::items::TurnItem;
        use codex_protocol::protocol::EventMsg;
        use codex_protocol::protocol::ItemCompletedEvent;
        use codex_protocol::protocol::TurnCompleteEvent;
        use codex_protocol::protocol::TurnStartedEvent;
        use codex_protocol::realtime::RealtimeItem;
        use codex_protocol::realtime::RealtimeItemContent;

        use crate::AppendThreadItemsParams;

        let home = TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let state_db = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("initialize state database for materialized history");
        let store = LocalThreadStore::new(config, Some(state_db));
        let uuid = Uuid::from_u128(306);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("valid thread id");
        let rollout_path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            uuid,
            ThreadHistoryMode::Paginated,
        )
        .expect("session file");
        let pool = codex_state::open_thread_history_db(
            &codex_state::SqliteConfig::new_for_testing(home.path().abs()),
        )
        .await
        .expect("open thread history db");
        let thread_id_string = thread_id.to_string();
        let history_counts = || {
            sqlx::query_as::<_, (i64, i64, i64, i64)>(
                r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?1),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?1),
    (SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ?1),
    (SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?1)
                "#,
            )
            .bind(thread_id_string.as_str())
            .fetch_one(&pool)
        };

        store
            .resume_thread(ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(rollout_path.clone()),
                history: None,
                include_archived: false,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "test-provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: RolloutImageMode::Inline,
                },
            })
            .await
            .expect("resume paginated writer before deletion");
        // The checkpoint and its projected rows must describe the same durable rollout.
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                        turn_attribution: None,
                        turn_id: "turn-1".into(),
                        client_turn_id: None,
                        root_turn_id: None,
                        trace_id: None,
                        started_at: Some(10),
                        model_context_window: None,
                        collaboration_mode_kind: Default::default(),
                    })),
                    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                        thread_id,
                        turn_id: "turn-1".into(),
                        item: TurnItem::AgentMessage(AgentMessageItem {
                            id: "item-1".into(),
                            content: vec![AgentMessageContent::Text {
                                text: "answer".into(),
                            }],
                            file_environment: None,
                            moderation: None,
                            phase: None,
                            memory_citation: None,
                            delivery: None,
                            questions: None,
                        }),
                        started_at_ms: Some(10_000),
                        completed_at_ms: 11_000,
                        content_token_count: None,
                    })),
                    RolloutItem::RealtimeItem(RealtimeItem {
                        id: "realtime-1".into(),
                        realtime_session_id: "voice".into(),
                        observed_at_ms: Some(12_000),
                        content: RealtimeItemContent::RealtimeSessionStarted,
                    }),
                    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                        root_turn_id: None,
                        turn_id: "turn-1".into(),
                        client_turn_id: None,
                        last_agent_message: None,
                        error: None,
                        started_at: Some(10),
                        completed_at: Some(20),
                        duration_ms: Some(10_000),
                        time_to_first_token_ms: None,
                    })),
                ],
            })
            .await
            .expect("write materialized history");
        store.flush_thread(thread_id).await.expect("flush rollout");
        assert_eq!(history_counts().await.expect("seed history"), (1, 1, 1, 1));
        let lock_path = home
            .path()
            .join("thread-writer-locks")
            .join(format!("{thread_id}.lock"));
        assert!(lock_path.exists());

        store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect("delete thread");
        assert!(!lock_path.exists());

        let stale_projection = super::super::thread_history::apply_projection(
            &store,
            thread_id,
            Some(rollout_path.as_path()),
            /*start_offset*/ 0,
            /*next_offset*/ 3,
            /*initial_ordinal*/ 0,
            Vec::new(),
        )
        .await;
        assert!(matches!(
            stale_projection,
            Err(ThreadStoreError::ThreadNotFound { thread_id: deleted }) if deleted == thread_id
        ));

        let counts = history_counts().await.expect("read remaining history rows");
        assert_eq!(counts, (0, 0, 0, 0));
    }

    #[tokio::test]
    async fn delete_thread_reports_missing_thread() {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id =
            ThreadId::from_string("00000000-0000-0000-0000-000000000304").expect("valid thread id");

        let err = store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
            .expect_err("missing thread should fail");
        assert_eq!(
            err.to_string(),
            "thread 00000000-0000-0000-0000-000000000304 not found"
        );
    }

    fn set_history_base(path: &Path, history_base: HistoryPosition) {
        let mut session_meta: serde_json::Value = serde_json::from_str(
            std::fs::read_to_string(path)
                .expect("read session file")
                .lines()
                .next()
                .expect("session metadata"),
        )
        .expect("parse session metadata");
        session_meta["payload"]["history_base"] =
            serde_json::to_value(history_base).expect("serialize history base");
        std::fs::write(path, format!("{session_meta}\n")).expect("write session file");
    }

    fn set_thread_id(path: &Path, thread_id: ThreadId) {
        let mut session_meta: serde_json::Value = serde_json::from_str(
            std::fs::read_to_string(path)
                .expect("read session file")
                .lines()
                .next()
                .expect("session metadata"),
        )
        .expect("parse session metadata");
        session_meta["payload"]["id"] = serde_json::to_value(thread_id).expect("thread id");
        std::fs::write(path, format!("{session_meta}\n")).expect("write session file");
    }
}
