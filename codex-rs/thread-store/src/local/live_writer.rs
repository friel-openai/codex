use std::collections::HashSet;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;

use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_protocol::RolloutId;
use codex_protocol::ThreadId;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_rollout::RolloutConfig;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutRecorder;
use codex_rollout::RolloutRecorderParams;
use codex_rollout::into_persisted_rollout_items;
use tracing::warn;

use super::LocalThreadStore;
use super::create_thread;
use crate::AppendThreadItemsParams;
use crate::CreateThreadParams;
use crate::InheritedHistoryVisibility;
use crate::ResumeThreadParams;
use crate::ThreadPersistenceMode;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;
use crate::types::canonical_history_mode_from_rollout_items;

const ROLLOUT_SIZE_BYTES_METRIC: &str = "codex.rollout.size_bytes";

#[cfg(test)]
#[path = "live_writer_selection_tests.rs"]
mod selection_tests;

pub(super) async fn create_thread(
    store: &LocalThreadStore,
    params: CreateThreadParams,
    git_info: codex_rollout::RolloutGitInfo,
) -> ThreadStoreResult<super::LocalWriterId> {
    if params.inherited_history_visibility == InheritedHistoryVisibility::ModelContextOnly {
        return Err(ThreadStoreError::Unsupported {
            operation: "model_context_only_inherited_history",
        });
    }
    let thread_id = params.thread_id;
    let inherited_cursor = if params.initial_window_id.allocation().is_some()
        && let (Some(parent), Some(base)) = (params.forked_from_id, params.history_base)
    {
        let (lineage, _reservation, _) = store
            .resolve_rollout_lineage_for_reference(parent, None)
            .await?;
        let prefix = super::model_context::load_for_fork(lineage, Some(base)).await?;
        codex_rollout::next_model_id_ordinals(&prefix).0
    } else {
        0
    };
    let attachment = if params.attached_thread {
        let parent = params
            .forked_from_id
            .filter(|parent| *parent != thread_id)
            .ok_or_else(|| ThreadStoreError::InvalidRequest {
                message: "attached threads require a distinct fork source".to_string(),
            })?;
        let state = store
            .state_db
            .as_ref()
            .ok_or(ThreadStoreError::Unsupported {
                operation: "attached_threads",
            })?;
        // Keep parent deletion out until the child's canonical metadata is durable.
        let source_ownership = (
            store.live_writer_locks.lock(parent).await,
            store.acquire_writer_locks(&[parent]).await?,
        );
        super::thread_rollout_resolver::resolve_current_including_archived(store, parent)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id: parent })?;
        Some((state, source_ownership))
    } else {
        None
    };
    let mut cursor = store.live_writer_locks.lock(thread_id).await;
    let history_mode = params.history_mode;
    let persistence_mode = params.persistence_mode;
    let inherited_legacy_history =
        matches!(history_mode, ThreadHistoryMode::Legacy) && params.forked_from_id.is_some();
    store.ensure_live_recorder_absent(thread_id).await?;
    let writer_lock = store.acquire_writer_lock(thread_id)?;
    let recorder =
        create_thread::create_thread(store, params, git_info, writer_lock.clone()).await?;
    if let Some((state, _source_ownership)) = attachment {
        recorder.persist().await.map_err(thread_store_io_error)?;
        if let Err(error) = index_attached_thread(store, state, recorder.rollout_path()).await {
            recorder.discard().await.map_err(thread_store_io_error)?;
            super::delete_thread::delete_rollout_file(store, recorder.rollout_path())?;
            super::delete_thread::delete_state_rows(store, &[thread_id]).await?;
            return Err(error);
        }
    }
    let writer_id = store
        .insert_live_recorder(
            thread_id,
            recorder,
            thread_id,
            history_mode,
            writer_lock,
            persistence_mode,
        )
        .await?;
    if inherited_legacy_history
        && let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id)
    {
        // A fork can retain parent-owned history after later rotations replace its leading
        // cross-thread reference with a same-thread reference.
        entry.legacy_history_projection_enabled = false;
        entry.legacy_history_builder_needs_rebuild = false;
    }
    *cursor = inherited_cursor;
    Ok(writer_id)
}

/// Recent model context can start after an interrupted write. Inspect only the active
/// physical file; ask the indexed reader to reconcile SQLite evidence if it contains NUL.
pub(super) async fn check_active_resume_padding(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    path: &std::path::Path,
) -> ThreadStoreResult<bool> {
    let source = path.to_path_buf();
    let contains_nul = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
        let file = std::fs::File::open(&source)?;
        let mut reader: Box<dyn Read> = if source.extension().is_some_and(|ext| ext == "zst") {
            Box::new(zstd::stream::read::Decoder::new(file)?)
        } else {
            Box::new(file)
        };
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let n = reader.read(&mut buffer)?;
            if n == 0 {
                return Ok(false);
            }
            if buffer[..n].contains(&0) {
                return Ok(true);
            }
        }
    })
    .await
    .map_err(|err| thread_store_io_error(std::io::Error::other(err)))?
    .map_err(thread_store_io_error)?;
    if contains_nul {
        super::thread_history::verify_active_rollout_padding(store, thread_id, path).await?;
    }
    Ok(contains_nul)
}

pub(super) async fn resume_thread(
    store: &LocalThreadStore,
    params: ResumeThreadParams,
) -> ThreadStoreResult<(Arc<Vec<RolloutItem>>, super::LocalWriterId)> {
    // Keep the duplicate-writer error ahead of history inspection.
    store.ensure_live_recorder_absent(params.thread_id).await?;
    if let Some(history) = params.history.as_deref() {
        super::goal_supervisor_runtime_repair::reject_malformed_supplied_history(history)?;
    }
    let has_requested_path = params.rollout_path.is_some();
    let has_supplied_history = params.history.is_some();
    let rollout_path = match params.rollout_path {
        Some(rollout_path) => rollout_path,
        None => {
            let resolved = if params.include_archived {
                super::thread_rollout_resolver::resolve_current_including_archived(
                    store,
                    params.thread_id,
                )
                .await?
            } else {
                super::thread_rollout_resolver::resolve_current(store, params.thread_id).await?
            };
            resolved
                .ok_or(ThreadStoreError::ThreadNotFound {
                    thread_id: params.thread_id,
                })?
                .path
        }
    };
    let rollout_path =
        super::read_thread::resolve_requested_rollout_path(store, rollout_path).await?;
    if !params.include_archived
        && super::helpers::rollout_path_is_archived(&store.config.codex_home, &rollout_path)
    {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!("thread {} is archived", params.thread_id),
        });
    }
    if has_requested_path
        && let Some(selected_path) = selected_rollout_path(store, params.thread_id).await?
    {
        let selected_path = codex_rollout::existing_rollout_path(&selected_path)
            .await
            .unwrap_or(selected_path);
        let selected_path = tokio::fs::canonicalize(&selected_path)
            .await
            .unwrap_or(selected_path);
        if codex_rollout::plain_rollout_path(&rollout_path)
            != codex_rollout::plain_rollout_path(&selected_path)
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "rollout path does not select the current rollout for thread {}",
                    params.thread_id
                ),
            });
        }
    }
    let supplied_empty_placeholder = has_supplied_history
        && std::fs::metadata(rollout_path.as_path()).is_ok_and(|metadata| metadata.len() == 0);
    #[cfg(test)]
    selection_tests::pause_before_history_access(params.thread_id).await;
    let history_mode = if !supplied_empty_placeholder {
        let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
            .await
            .map_err(|error| ThreadStoreError::Internal {
                message: format!("failed to resume local thread recorder: {error}"),
            })?;
        if let Some(history) = params.history.as_deref().filter(|history| {
            history
                .iter()
                .any(|item| matches!(item, RolloutItem::SessionMeta(_)))
        }) && session_meta.meta.history_mode
            != canonical_history_mode_from_rollout_items(history)
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "thread {} history format changed before resume; reload the thread",
                    params.thread_id
                ),
            });
        }
        session_meta.meta.history_mode
    } else {
        canonical_history_mode_from_rollout_items(
            params
                .history
                .as_deref()
                .expect("supplied placeholder history"),
        )
    };
    #[cfg(test)]
    selection_tests::pause_before_writer_lock(params.thread_id).await;
    let paginated = matches!(history_mode, ThreadHistoryMode::Paginated);
    let mut checked_revision = None;
    let mut contains_nul = false;
    if paginated && !supplied_empty_placeholder {
        checked_revision = super::history_revision::read(&rollout_path).await;
        contains_nul = check_active_resume_padding(store, params.thread_id, &rollout_path).await?;
    }
    let (rollout_path, mut history_access) = if !supplied_empty_placeholder {
        super::model_context::prepare_history_access(store, params.thread_id, rollout_path).await?
    } else {
        (
            rollout_path,
            super::goal_supervisor_runtime_repair::GoalSupervisorHistoryAccess::clean(),
        )
    };
    let mut live_writer_guard = if history_access.is_reserved() {
        None
    } else {
        Some(store.live_writer_locks.lock(params.thread_id).await)
    };
    store.ensure_live_recorder_absent(params.thread_id).await?;
    let writer_lock = if history_access.is_reserved() {
        history_access
            .take_writer_lock(params.thread_id)
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!(
                    "goal-supervisor repair did not retain writer ownership for thread {}",
                    params.thread_id
                ),
            })?
    } else {
        store.acquire_writer_lock(params.thread_id)?
    };
    // Repair may have waited for a concurrent rotation. Validate selection again while owned.
    require_selected_rollout_path(store, params.thread_id, rollout_path.as_path()).await?;
    if paginated && !supplied_empty_placeholder {
        if checked_revision.is_none()
            || checked_revision != super::history_revision::read(&rollout_path).await
        {
            check_active_resume_padding(store, params.thread_id, &rollout_path).await?;
        } else if contains_nul {
            // The file identity did not change, but SQLite can commit independently.
            super::thread_history::verify_active_rollout_padding(
                store,
                params.thread_id,
                &rollout_path,
            )
            .await?;
        }
    }
    // Snapshot the physical key under writer ownership. A predecessor's projection
    // is not a lower bound on the active segment's byte length.
    let checkpoint = if matches!(history_mode, ThreadHistoryMode::Paginated) {
        let rollout_id =
            codex_rollout::rollout_id_from_path(&rollout_path).unwrap_or(params.thread_id);
        history_checkpoint(store, rollout_id).await?
    } else {
        None
    };
    let inherited_history = if !supplied_empty_placeholder {
        let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
            .await
            .map_err(thread_store_io_error)?;
        if session_meta.meta.history_mode != history_mode {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "thread {} history format changed before resume; reload the thread",
                    params.thread_id
                ),
            });
        }
        session_meta.meta.history_base.is_some() || session_meta.meta.forked_from_id.is_some()
    } else {
        false
    };
    let history = match params.history {
        Some(history)
            if !matches!(
                history.first(),
                Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == params.thread_id
            ) =>
        {
            history
        }
        Some(history)
            if !inherited_history
                && params.history_revision.is_some()
                && params.history_revision
                    == super::history_revision::read(&rollout_path).await =>
        {
            history
        }
        _ => Arc::new(
            super::model_context::load_from_rollout_path(
                store,
                params.thread_id,
                &rollout_path,
                history_access.take_certified_active_snapshot(),
            )
            .await?
            .items,
        ),
    };
    // Migration can replace the same filename while resume waits for writer ownership.
    // Path selection alone does not establish that the supplied history still matches its format.
    if !supplied_empty_placeholder {
        let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
            .await
            .map_err(thread_store_io_error)?;
        if session_meta.meta.history_mode != history_mode {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "thread {} history format changed before resume; reload the thread",
                    params.thread_id
                ),
            });
        }
    }
    super::segment::cleanup_stale_staged_rollouts(rollout_path.as_path()).await?;
    let cwd = params
        .metadata
        .cwd
        .clone()
        .ok_or_else(|| ThreadStoreError::InvalidRequest {
            message: "local thread store requires a cwd".to_string(),
        })?;
    let config = RolloutConfig {
        codex_home: store.config.codex_home.clone(),
        sqlite: store.config.sqlite.clone(),
        cwd,
        model_provider_id: params.metadata.model_provider.clone(),
        generate_memories: matches!(params.metadata.memory_mode, ThreadMemoryMode::Enabled),
    };
    let recorder = RolloutRecorder::new_with_writer_lock(
        &config,
        RolloutRecorderParams::Resume {
            path: rollout_path,
            checkpoint,
        },
        writer_lock.clone(),
    )
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to resume local thread recorder: {err}"),
    })?;
    let rollout_path = recorder.rollout_path().to_path_buf();
    let noncanonical_session_meta =
        if codex_rollout::rollout_id_from_path(rollout_path.as_path()).is_none() {
            Some(
                codex_rollout::read_session_meta_line(rollout_path.as_path())
                    .await
                    .map_err(thread_store_io_error)?,
            )
        } else {
            None
        };
    let segmented_rollout = matches!(history_mode, ThreadHistoryMode::Legacy)
        && match noncanonical_session_meta.as_ref() {
            Some(metadata) => metadata.meta.segment_id.is_some(),
            None => codex_rollout::read_session_meta_line(rollout_path.as_path())
                .await
                .is_ok_and(|metadata| metadata.meta.segment_id.is_some()),
        };
    let rollout_id = match codex_rollout::rollout_id_from_path(rollout_path.as_path()) {
        Some(rollout_id) => rollout_id,
        None => {
            let authenticated_thread_id = noncanonical_session_meta
                .as_ref()
                .map(|metadata| metadata.meta.id)
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: format!(
                        "noncanonical rollout metadata is missing for {}",
                        rollout_path.display()
                    ),
                })?;
            super::thread_rollout_resolver::rollout_id_from_path_or_authenticated_thread_id(
                rollout_path.as_path(),
                params.thread_id,
                authenticated_thread_id,
            )?
        }
    };
    let segmented_legacy_projection_complete = if segmented_rollout {
        Some(if store.state_db().await.is_none() {
            has_supplied_history
        } else {
            let rollout_len = tokio::fs::metadata(recorder.rollout_path())
                .await
                .map_err(thread_store_io_error)?
                .len();
            super::thread_history::projection_state(store, rollout_id)
                .await?
                .is_some_and(|state| state.next_byte_offset == rollout_len)
        })
    } else {
        None
    };
    let next_ordinal = codex_rollout::next_model_id_ordinals(&history).0;
    if let Some(cursor) = live_writer_guard.as_mut() {
        **cursor = next_ordinal;
    } else if !history_access.set_next_ordinal(params.thread_id, next_ordinal) {
        return Err(ThreadStoreError::Internal {
            message: format!(
                "missing live writer ordinal reservation for {}",
                params.thread_id
            ),
        });
    }
    let writer_id = store
        .insert_live_recorder(
            params.thread_id,
            recorder,
            rollout_id,
            history_mode,
            writer_lock,
            ThreadPersistenceMode::Durable,
        )
        .await?;
    if let Some(projection_complete) = segmented_legacy_projection_complete
        && let Some(entry) = store.live_recorders.lock().await.get_mut(&params.thread_id)
    {
        entry.legacy_history_projection_enabled = projection_complete;
        entry.legacy_history_builder_needs_rebuild = projection_complete;
    }
    Ok((history, writer_id))
}

/// Returns the committed boundary for this physical rollout, independent of the stable thread ID.
pub(super) async fn history_checkpoint(
    store: &LocalThreadStore,
    rollout_id: RolloutId,
) -> ThreadStoreResult<Option<HistoryPosition>> {
    Ok(super::thread_history::projection_state(store, rollout_id)
        .await?
        .map(|state| HistoryPosition {
            thread_id: rollout_id,
            end_byte_offset: state.next_byte_offset,
            end_ordinal_exclusive: state.next_ordinal,
        }))
}

/// Returns the authoritative selected path without requiring a paginated rollout to parse first.
/// The caller must retain writer ownership while consuming the checked selection.
pub(super) async fn require_selected_rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    expected: &std::path::Path,
) -> ThreadStoreResult<()> {
    if let Some(selected) = selected_rollout_path(store, thread_id).await?
        && !codex_rollout::rollout_paths_match(expected, &selected).await
    {
        return Err(ThreadStoreError::Conflict {
            message: format!(
                "selected rollout changed while acquiring history access for thread {thread_id}; reload the thread before retrying"
            ),
        });
    }
    Ok(())
}

async fn selected_rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<PathBuf>> {
    if let Some(state_db) = store.state_db().await.as_deref()
        && let Some(metadata) =
            state_db
                .get_thread(thread_id)
                .await
                .map_err(|error| ThreadStoreError::Internal {
                    message: format!("failed to read thread metadata for {thread_id}: {error}"),
                })?
        && metadata.history_mode == ThreadHistoryMode::Paginated
    {
        return Ok(Some(metadata.rollout_path));
    }
    Ok(
        super::thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
            .await?
            .map(|selected| selected.path),
    )
}

pub(super) async fn restore_segmented_legacy_history_builder_if_needed(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &std::path::Path,
) -> ThreadStoreResult<()> {
    let needs_rebuild = store
        .live_recorders
        .lock()
        .await
        .get(&thread_id)
        .is_some_and(|entry| entry.legacy_history_builder_needs_rebuild);
    if !needs_rebuild {
        return Ok(());
    }
    match build_segmented_legacy_history_projection(store, thread_id, rollout_path).await {
        Ok(builder) => {
            if let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id) {
                entry.legacy_history_builder = Arc::new(tokio::sync::Mutex::new(builder));
                entry.legacy_history_projection_enabled = true;
                entry.legacy_history_builder_needs_rebuild = false;
            }
        }
        Err(error) => {
            warn!(
                "cannot restore complete segmented legacy history for thread {thread_id}; continuing without history projection: {error}"
            );
            if let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id) {
                entry.legacy_history_projection_enabled = false;
                entry.legacy_history_builder_needs_rebuild = true;
            }
        }
    }
    Ok(())
}

/// Build the existing visible-history index from complete same-thread rollout segments.
pub(super) async fn backfill_segmented_legacy_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &std::path::Path,
) -> ThreadStoreResult<()> {
    let builder = build_segmented_legacy_history_projection(store, thread_id, rollout_path).await?;
    if let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id) {
        entry.legacy_history_builder = Arc::new(tokio::sync::Mutex::new(builder));
        entry.legacy_history_projection_enabled = true;
        entry.legacy_history_builder_needs_rebuild = false;
    }
    Ok(())
}

async fn build_segmented_legacy_history_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &std::path::Path,
) -> ThreadStoreResult<ThreadHistoryBuilder> {
    let session_meta = codex_rollout::read_session_meta_line(rollout_path)
        .await
        .map_err(thread_store_io_error)?;
    if session_meta.meta.id != thread_id
        || session_meta.meta.history_mode != ThreadHistoryMode::Legacy
        || session_meta.meta.segment_id.is_none()
        || session_meta.meta.history_base.is_some()
    {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!("thread {thread_id} does not have segmented legacy history"),
        });
    }

    let lineage = segmented_legacy_rollout_paths(store, thread_id, rollout_path).await?;

    let rollout_id = super::thread_rollout_resolver::rollout_id_from_path_or_legacy_thread_id(
        rollout_path,
        thread_id,
        ThreadHistoryMode::Legacy,
    )?;
    let projection = super::thread_history::projection_state(store, rollout_id).await?;
    let active_rollout_len = legacy_rollout_jsonl_len(rollout_path)
        .await
        .map_err(thread_store_io_error)?;
    if projection
        .is_some_and(|state| state.next_ordinal > 0 && state.next_byte_offset == active_rollout_len)
    {
        return stream_segmented_legacy_history_builder(
            &lineage,
            RolloutItem::SessionMeta(Box::new(session_meta)),
        )
        .await;
    }

    super::thread_history::delete_thread(store, rollout_id).await?;
    super::thread_history::begin_legacy_projection_backfill(store, rollout_id).await?;
    let mut builder = ThreadHistoryBuilder::new();
    let result: ThreadStoreResult<()> = async {
        for (index, segment) in lineage.iter().enumerate() {
            if index != 0 {
                let next_ordinal = super::thread_history::projection_state(store, rollout_id)
                    .await?
                    .ok_or_else(|| ThreadStoreError::Internal {
                        message: format!(
                            "segmented legacy history projection for {thread_id} has no checkpoint"
                        ),
                    })?
                    .next_ordinal;
                super::thread_history::reset_projection_for_replacement(
                    store,
                    rollout_id,
                    next_ordinal,
                )
                .await?;
            }
            super::thread_history_materialization::materialize_legacy_to_sqlite_backfill(
                store,
                rollout_id,
                segment.as_path(),
                &mut builder,
                index + 1 == lineage.len(),
            )
            .await?;
        }
        let projection = super::thread_history::projection_state(store, rollout_id)
            .await?
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!(
                    "segmented legacy history projection for {thread_id} has no checkpoint"
                ),
            })?;
        if projection.next_ordinal == 0 || projection.next_byte_offset != active_rollout_len {
            return Err(ThreadStoreError::Internal {
                message: format!(
                    "segmented legacy history projection for {thread_id} does not include the complete active rollout"
                ),
            });
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        if let Err(delete_error) = super::thread_history::delete_thread(store, rollout_id).await {
            warn!(
                "failed to discard an incomplete segmented legacy projection for {thread_id}: {delete_error}"
            );
        }
        return Err(error);
    }
    Ok(builder)
}

/// Projection offsets address JSONL bytes, including for a compressed active rollout.
pub(super) async fn legacy_rollout_jsonl_len(path: &std::path::Path) -> std::io::Result<u64> {
    let path = path.to_path_buf();
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let length = tokio::task::spawn_blocking(move || {
        // A pledged frame size is only a lower bound when zstd frames are concatenated.
        // The existing reader decodes every frame without replacing the durable rollout.
        let mut reader = codex_rollout::open_rollout_seekable_reader(&path, || stop.is_closed())?;
        reader.seek(SeekFrom::End(0))
    })
    .await
    .map_err(std::io::Error::other)?;
    drop(keep_running);
    length
}

async fn segmented_legacy_rollout_paths(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &std::path::Path,
) -> ThreadStoreResult<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let mut visited_paths = HashSet::new();
    let mut visited_segment_ids = HashSet::new();
    let mut current_path = rollout_path.to_path_buf();

    loop {
        current_path = codex_rollout::existing_rollout_path(current_path.as_path())
            .await
            .ok_or_else(|| ThreadStoreError::InvalidRequest {
                message: format!("segmented legacy history for {thread_id} has a missing rollout"),
            })?;
        if !visited_paths.insert(current_path.clone()) {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!("segmented legacy history for {thread_id} contains a cycle"),
            });
        }

        let session_meta = codex_rollout::read_session_meta_line(current_path.as_path())
            .await
            .map_err(thread_store_io_error)?;
        if session_meta.meta.id != thread_id
            || session_meta.meta.history_mode != ThreadHistoryMode::Legacy
            || session_meta.meta.history_base.is_some()
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "segmented legacy history for {thread_id} contains another thread or history mode"
                ),
            });
        }
        if !visited_segment_ids.insert((session_meta.meta.id, session_meta.meta.segment_id)) {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!("segmented legacy history for {thread_id} contains a cycle"),
            });
        }

        let mut reader = codex_rollout::open_rollout_line_reader(current_path.as_path())
            .await
            .map_err(thread_store_io_error)?;
        let mut seen_session_meta = false;
        let mut seen_non_metadata_record = false;
        let mut leading_reference = None;
        let is_active_rollout = paths.is_empty();
        while let Some(line) = reader.next_line().await.map_err(thread_store_io_error)? {
            if line.trim().is_empty() {
                continue;
            }
            let line = match RolloutRecorder::parse_rollout_line_bytes(line.as_bytes()) {
                Ok(Some(line)) => line,
                Ok(None) => continue,
                Err(_error)
                    if is_active_rollout && seen_session_meta && seen_non_metadata_record =>
                {
                    continue;
                }
                Err(error) => {
                    return Err(ThreadStoreError::Internal {
                        message: format!(
                            "failed to decode segmented legacy rollout {}: {error}",
                            current_path.display()
                        ),
                    });
                }
            };
            if !seen_session_meta {
                if !matches!(line.item, RolloutItem::SessionMeta(_)) {
                    return Err(ThreadStoreError::InvalidRequest {
                        message: format!(
                            "segmented legacy rollout {} does not start with session metadata",
                            current_path.display()
                        ),
                    });
                }
                seen_session_meta = true;
                continue;
            }
            if let RolloutItem::RolloutReference(reference) = line.item {
                if seen_non_metadata_record {
                    return Err(ThreadStoreError::Unsupported {
                        operation: "non_leading_legacy_history_reference_projection",
                    });
                }
                leading_reference = Some(reference);
            }
            seen_non_metadata_record = true;
        }
        paths.push(current_path);

        let Some(reference) = leading_reference else {
            break;
        };
        if reference.thread_id != Some(thread_id)
            || reference.nth_user_message.is_some()
            || reference
                .compacted_replacement_history_filter_texts
                .as_ref()
                .is_some_and(|filters| !filters.is_empty())
        {
            return Err(ThreadStoreError::Unsupported {
                operation: "inherited_legacy_history_projection",
            });
        }
        current_path = codex_rollout::resolve_rollout_reference_path(
            store.config.codex_home.as_path(),
            &reference,
        )
        .await
        .map_err(thread_store_io_error)?;
    }

    paths.reverse();
    Ok(paths)
}

async fn stream_segmented_legacy_history_builder(
    lineage: &[PathBuf],
    canonical_session_meta: RolloutItem,
) -> ThreadStoreResult<ThreadHistoryBuilder> {
    let mut builder = ThreadHistoryBuilder::new();
    builder.handle_rollout_item_with_changes(&canonical_session_meta);
    for rollout_path in lineage {
        // The reducer needs complete history even when SQLite is current. Decode immutable
        // compressed segments without replacing their files, and bound reads in JSONL bytes.
        let Some(mut reader) =
            super::thread_history_materialization::open_legacy_projection_reader(
                rollout_path,
                /*start_offset*/ 0,
            )
            .await
            .map_err(thread_store_io_error)?
        else {
            continue;
        };
        while let Some(line_bytes) = reader.next_line().await.map_err(thread_store_io_error)? {
            if line_bytes.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let Some(line) =
                RolloutRecorder::parse_rollout_line_bytes(&line_bytes).map_err(|error| {
                    ThreadStoreError::Internal {
                        message: format!(
                            "failed to decode segmented legacy rollout {}: {error}",
                            rollout_path.display()
                        ),
                    }
                })?
            else {
                continue;
            };
            if !matches!(
                line.item,
                RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
            ) && let Some(item) =
                codex_rollout::persisted_rollout_item(&line.item, ThreadHistoryMode::Legacy)
            {
                builder.handle_rollout_item_with_changes(&item);
            }
        }
    }
    Ok(builder)
}

#[tracing::instrument(
    level = "trace",
    skip_all,
    fields(item_count = params.items.len())
)]
pub(super) async fn append_items(
    store: &LocalThreadStore,
    params: AppendThreadItemsParams,
    expected_writer: Option<&super::LocalWriterId>,
) -> ThreadStoreResult<()> {
    let thread_id = params.thread_id;
    let mut cursor = store.live_writer_locks.lock(thread_id).await;
    write_and_project_reserved(
        store,
        thread_id,
        RolloutWriteOp::AppendItems(params.items),
        Some(&mut cursor),
        expected_writer,
    )
    .await
}

pub(super) async fn seal_realtime_items(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    items: Vec<codex_protocol::realtime::RealtimeItem>,
) -> ThreadStoreResult<()> {
    let id = items
        .last()
        .filter(|item| {
            matches!(
                item.content,
                codex_protocol::realtime::RealtimeItemContent::SessionInputSaved {
                    reason: codex_protocol::realtime::SessionInputReason::SessionEnd,
                    ..
                }
            )
        })
        .map(|item| item.id.clone());
    let records = items.into_iter().map(RolloutItem::RealtimeItem).collect();
    if let Some(id) = id {
        seal_realtime_records(store, thread_id, id, records).await
    } else {
        append_items(
            store,
            AppendThreadItemsParams {
                thread_id,
                items: records,
            },
            None,
        )
        .await?;
        flush_thread(store, thread_id).await
    }
}

pub(super) async fn seal_realtime_input(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    frames: Vec<codex_protocol::realtime::RealtimeItem>,
    input: codex_rollout::ResponseItemEnvelope,
) -> ThreadStoreResult<()> {
    let id = input
        .realtime_handoff_item()
        .ok_or_else(|| ThreadStoreError::InvalidRequest {
            message: "realtime input is missing handoff metadata".to_owned(),
        })?
        .id;
    let records = frames
        .into_iter()
        .map(RolloutItem::RealtimeItem)
        .chain(std::iter::once(RolloutItem::ResponseItem(input)))
        .collect();
    seal_realtime_records(store, thread_id, id, records).await
}

/// An uncertain flush keeps ownership of the already queued model-facing seal.
/// Retrying confirms that batch instead of appending it again.
async fn seal_realtime_records(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    id: String,
    items: Vec<RolloutItem>,
) -> ThreadStoreResult<()> {
    let mut cursor = store.live_writer_locks.lock(thread_id).await;
    let (recorder, _, history_mode, persistence_mode) = live_writer_parts(store, thread_id).await?;
    let seals = {
        let entries = store.live_recorders.lock().await;
        let entry = entries
            .get(&thread_id)
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        Arc::clone(&entry.realtime_seals)
    };
    let mut seals = seals.lock_owned().await;
    if let Some(pending) = seals.pending.clone() {
        write_and_project_reserved(store, thread_id, RolloutWriteOp::Flush, None, None).await?;
        seals.pending = None;
        seals.committed.insert(pending);
    }
    if !seals.committed.contains(&id) {
        if history_mode == ThreadHistoryMode::Legacy
            && persistence_mode == ThreadPersistenceMode::Durable
        {
            restore_segmented_legacy_history_builder_if_needed(
                store,
                thread_id,
                recorder.rollout_path(),
            )
            .await?;
        }
        let mut items = into_persisted_rollout_items(items, history_mode);
        let next = codex_rollout::stamp_item_ordinals(*cursor, &mut items);
        recorder
            .record_canonical_items(&items)
            .await
            .map_err(thread_store_io_error)?;
        *cursor = next;
        seals.pending = Some(id.clone());
        write_and_project_reserved(store, thread_id, RolloutWriteOp::Flush, None, None).await?;
        seals.pending = None;
        seals.committed.insert(id);
    }
    Ok(())
}

pub(super) async fn persist_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    write_and_project(store, thread_id, RolloutWriteOp::Persist).await
}

pub(super) async fn persist_thread_reserved(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    write_and_project_reserved(store, thread_id, RolloutWriteOp::Persist, None, None).await
}

pub(super) async fn flush_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    write_and_project(store, thread_id, RolloutWriteOp::Flush).await
}

pub(super) async fn shutdown_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    let mut pending_metadata = store.pending_thread_metadata.lock(thread_id).await;
    let _live_writer_guard = store.live_writer_locks.lock(thread_id).await;
    let (recorder, rollout_id, history_mode, persistence_mode) =
        live_writer_parts(store, thread_id).await?;
    if matches!(persistence_mode, ThreadPersistenceMode::Deferred) {
        store.live_recorders.lock().await.remove(&thread_id);
        return recorder.discard().await.map_err(thread_store_io_error);
    }
    let rollout_path = recorder.rollout_path().to_path_buf();
    if matches!(history_mode, ThreadHistoryMode::Legacy) {
        recorder.shutdown().await.map_err(thread_store_io_error)?;
        if let Err(error) = project_segmented_legacy_rollout(store, thread_id, &recorder).await {
            warn!(
                "failed to project segmented legacy history during shutdown for {thread_id}: {error}"
            );
        }
    } else {
        recorder.shutdown().await.map_err(thread_store_io_error)?;
        if let Err(err) = super::thread_history_materialization::materialize_to_sqlite(
            store,
            rollout_id,
            rollout_path.as_path(),
        )
        .await
        {
            warn!("failed to project durable rollout during shutdown for {thread_id}: {err}");
        }
    }
    // The recorder has stopped, so metadata errors must not retain its writer ownership.
    let metadata_sync_result =
        sync_materialized_rollout_path(store, thread_id, rollout_path.as_path()).await;
    if let Some(metrics) = codex_otel::global()
        && let Ok(metadata) = tokio::fs::metadata(&rollout_path).await
    {
        let size_bytes = i64::try_from(metadata.len()).unwrap_or(i64::MAX);
        let _ = metrics.histogram(ROLLOUT_SIZE_BYTES_METRIC, size_bytes, &[]);
    }
    let rollout_exists = match tokio::fs::try_exists(&rollout_path).await {
        Ok(rollout_exists) => rollout_exists,
        Err(err) => {
            warn!(
                "failed to check rollout path after shutdown for {thread_id}; preserving pending metadata: {err}"
            );
            true
        }
    };
    store.live_recorders.lock().await.remove(&thread_id);
    drop(_live_writer_guard);
    if !rollout_exists && pending_metadata.take().is_some() {
        store.pending_thread_metadata.remove(thread_id).await;
    }
    metadata_sync_result
}

pub(super) async fn discard_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    let mut pending_metadata = store.pending_thread_metadata.lock(thread_id).await;
    let _live_writer_guard = store.live_writer_locks.lock(thread_id).await;
    if pending_metadata.take().is_some() {
        store.pending_thread_metadata.remove(thread_id).await;
    }
    let entry = store
        .live_recorders
        .lock()
        .await
        .remove(&thread_id)
        .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
    entry
        .recorder
        .discard()
        .await
        .map_err(thread_store_io_error)
}

async fn index_attached_thread(
    store: &LocalThreadStore,
    state: &codex_state::StateRuntime,
    path: &std::path::Path,
) -> ThreadStoreResult<()> {
    let meta = codex_rollout::read_session_meta_line(path)
        .await
        .map_err(thread_store_io_error)?;
    let memory_mode = meta.meta.memory_mode.clone();
    let items = [RolloutItem::SessionMeta(Box::new(meta))];
    let builder = codex_rollout::builder_from_items(&items, path).ok_or_else(|| {
        ThreadStoreError::Internal {
            message: format!("invalid attached thread metadata at {}", path.display()),
        }
    })?;
    let mut metadata = Box::new(state.build_thread_metadata(&builder));
    if super::helpers::rollout_path_is_archived(&store.config.codex_home, path) {
        metadata.archived_at = Some(metadata.created_at);
    }
    state
        .apply_rollout_items(
            metadata,
            &items,
            memory_mode.as_deref(),
            /*updated_at_override*/ None,
        )
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!(
                "failed to index attached thread at {}: {err}",
                path.display()
            ),
        })
}

pub(super) async fn rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<PathBuf> {
    let live_recorders = store.live_recorders.lock().await;
    let entry = live_recorders
        .get(&thread_id)
        .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
    Ok(entry
        .recovery
        .as_ref()
        .map(|recovery| recovery.rollout_path.clone())
        .unwrap_or_else(|| entry.recorder.rollout_path().to_path_buf()))
}

pub(super) async fn sync_materialized_rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &std::path::Path,
) -> ThreadStoreResult<()> {
    if codex_rollout::existing_rollout_path(rollout_path)
        .await
        .is_none()
    {
        return Ok(());
    }
    let Some(state_db) = store.state_db().await else {
        return Ok(());
    };
    let result: ThreadStoreResult<()> = async {
        let Some(mut metadata) =
            state_db
                .get_thread(thread_id)
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to read thread metadata for {thread_id}: {err}"),
                })?
        else {
            return Ok(());
        };
        if metadata.rollout_path != rollout_path {
            metadata.rollout_path = rollout_path.to_path_buf();
            state_db
                .upsert_thread(&metadata)
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to update thread metadata for {thread_id}: {err}"),
                })?;
        }
        Ok(())
    }
    .await;
    result
}

fn thread_store_io_error(err: std::io::Error) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: err.to_string(),
    }
}

/// The rollout writer has three distinct lifecycle moments:
/// - `AppendItems` is normal turn/event persistence and adds new rollout records.
/// - `Persist` makes the thread durable before any turn items exist; locally this can write the
///   initial `SessionMeta`.
/// - `Flush` writes any rollout records already queued in the recorder and ensures they are
///   durably persisted.
///
/// Each can advance the rollout JSONL file on disk, so we need to make sure we materialize the
/// new data into the SQLite history tables (turns and items) as necessary.
enum RolloutWriteOp {
    AppendItems(Vec<RolloutItem>),
    Persist,
    Flush,
}

pub(super) async fn live_writer_parts(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<(
    RolloutRecorder,
    RolloutId,
    ThreadHistoryMode,
    ThreadPersistenceMode,
)> {
    live_writer_parts_for(store, thread_id, None).await
}

async fn live_writer_parts_for(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    expected_writer: Option<&super::LocalWriterId>,
) -> ThreadStoreResult<(
    RolloutRecorder,
    RolloutId,
    ThreadHistoryMode,
    ThreadPersistenceMode,
)> {
    let (recovery, writer_lock) = {
        let live_recorders = store.live_recorders.lock().await;
        let entry = live_recorders
            .get(&thread_id)
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        // Shutdown and reopen reuse the thread ID. Check the writer while holding
        // the same per-thread lock that protects enqueue, before recovering it.
        if let Some(expected) = expected_writer
            && !expected.lock.ptr_eq(&Arc::downgrade(&entry.writer_lock))
        {
            return Err(ThreadStoreError::Conflict {
                message: format!(
                    "refusing to append to a replacement writer for thread {thread_id}"
                ),
            });
        }
        entry.check_writer_failure()?;
        match entry.recovery.clone() {
            Some(recovery) => (recovery, Arc::clone(&entry.writer_lock)),
            None => {
                return Ok((
                    entry.recorder.clone(),
                    entry.rollout_id,
                    entry.history_mode,
                    entry.persistence_mode,
                ));
            }
        }
    };

    let recorder = RolloutRecorder::new_with_writer_lock(
        &recovery.config,
        RolloutRecorderParams::resume(recovery.rollout_path),
        writer_lock,
    )
    .await
    .map_err(thread_store_io_error)?;
    let mut live_recorders = store.live_recorders.lock().await;
    let entry = live_recorders
        .get_mut(&thread_id)
        .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
    entry.recorder = recorder.clone();
    entry.recovery = None;
    Ok((
        recorder,
        entry.rollout_id,
        entry.history_mode,
        entry.persistence_mode,
    ))
}

/// Uses the writer's creation record only until its rollout has been materialized.
pub(super) async fn unpersisted_session_meta(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Option<(PathBuf, SessionMeta)> {
    let (recorder, _, _, _) = live_writer_parts(store, thread_id).await.ok()?;
    // Materialized reads should not queue behind unrelated transcript writes.
    if codex_rollout::existing_rollout_path(recorder.rollout_path())
        .await
        .is_some()
    {
        return None;
    }
    // A writer may finish shutdown after lookup; durable reads remain the fallback.
    let meta = recorder.unpersisted_session_meta().await.ok()??;
    Some((recorder.rollout_path().to_path_buf(), meta))
}

async fn write_and_project(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    write_op: RolloutWriteOp,
) -> ThreadStoreResult<()> {
    // Every live write should have a recorder: create/resume installs one, while
    // shutdown/discard/delete removes it. Keep the lookup defensive so late writes fail after
    // teardown.
    let mut cursor = store.live_writer_locks.lock(thread_id).await;
    write_and_project_reserved(store, thread_id, write_op, Some(&mut cursor), None).await
}

async fn write_and_project_reserved(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    write_op: RolloutWriteOp,
    cursor: Option<&mut u64>,
    expected_writer: Option<&super::LocalWriterId>,
) -> ThreadStoreResult<()> {
    let (recorder, rollout_id, history_mode, persistence_mode) =
        live_writer_parts_for(store, thread_id, expected_writer).await?;
    let sync_rollout_path = matches!(&write_op, RolloutWriteOp::Persist | RolloutWriteOp::Flush);
    let is_flush = matches!(&write_op, RolloutWriteOp::Flush);
    let write_op = match write_op {
        RolloutWriteOp::AppendItems(items) => {
            let items = into_persisted_rollout_items(items, history_mode);
            if items.is_empty() {
                return Ok(());
            }
            RolloutWriteOp::AppendItems(items)
        }
        RolloutWriteOp::Persist => RolloutWriteOp::Persist,
        RolloutWriteOp::Flush => RolloutWriteOp::Flush,
    };
    let inherited_legacy_reference = matches!(history_mode, ThreadHistoryMode::Legacy)
        && matches!(&write_op, RolloutWriteOp::AppendItems(items) if items.iter().any(|item| {
            matches!(item, RolloutItem::RolloutReference(reference)
                if reference.thread_id != Some(thread_id)
                    || reference.nth_user_message.is_some()
                    || reference
                        .compacted_replacement_history_filter_texts
                        .as_ref()
                        .is_some_and(|filters| !filters.is_empty()))
        }));
    if matches!(persistence_mode, ThreadPersistenceMode::Deferred) {
        match write_op {
            RolloutWriteOp::AppendItems(mut items) => {
                let cursor = cursor.expect("appending requires the live writer lock");
                let next = codex_rollout::stamp_item_ordinals(*cursor, &mut items);
                recorder
                    .record_canonical_items(items.as_slice())
                    .await
                    .map_err(thread_store_io_error)?;
                *cursor = next;
                if inherited_legacy_reference {
                    disable_inherited_legacy_history_projection(store, thread_id, rollout_id)
                        .await?;
                }
                return Ok(());
            }
            RolloutWriteOp::Flush => return Ok(()),
            RolloutWriteOp::Persist => {
                if let Err(error) = recorder.persist().await {
                    mark_paginated_write_failure(store, thread_id).await;
                    return Err(thread_store_io_error(error));
                }
                let mut live_recorders = store.live_recorders.lock().await;
                let entry = live_recorders
                    .get_mut(&thread_id)
                    .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
                entry.persistence_mode = ThreadPersistenceMode::Durable;
            }
        }
    } else {
        if matches!(history_mode, ThreadHistoryMode::Legacy)
            && matches!(&write_op, RolloutWriteOp::AppendItems(_))
        {
            restore_segmented_legacy_history_builder_if_needed(
                store,
                thread_id,
                recorder.rollout_path(),
            )
            .await?;
        }
        if let Err(error) = durable_write(&recorder, write_op, cursor).await {
            // Realtime seals can retry the same flush if opening a directory
            // failed. A rejected append or failed writeback is never retryable.
            if !is_flush || recorder.check_writer_failure().is_err() {
                mark_paginated_write_failure(store, thread_id).await;
            }
            return Err(error);
        }
    }
    if inherited_legacy_reference {
        disable_inherited_legacy_history_projection(store, thread_id, rollout_id).await?;
    }
    if matches!(history_mode, ThreadHistoryMode::Legacy) {
        if let Err(error) = project_segmented_legacy_rollout(store, thread_id, &recorder).await {
            warn!("failed to project segmented legacy history for {thread_id}: {error}");
        }
    } else if !store.config.sqlite.prefers_rollback_journal().await {
        // SQLite is a rebuildable view and must never get ahead of canonical history.
        let rollout_path = recorder.rollout_path();
        // Only the plain file's length is a decoded JSONL byte offset.
        let flushed_len = if is_flush && store.state_db.is_some() {
            tokio::fs::metadata(codex_rollout::plain_rollout_path(rollout_path))
                .await
                .ok()
                .filter(std::fs::Metadata::is_file)
                .map(|file| file.len())
        } else {
            None
        };
        if let Err(err) = super::thread_history_materialization::materialize_durable_suffix(
            store,
            rollout_id,
            rollout_path,
            flushed_len,
        )
        .await
        {
            warn!("failed to project durable rollout for {thread_id}: {err}");
        }
    }
    if sync_rollout_path {
        sync_materialized_rollout_path(store, thread_id, recorder.rollout_path()).await?;
    }
    Ok(())
}

async fn disable_inherited_legacy_history_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_id: RolloutId,
) -> ThreadStoreResult<()> {
    if let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id) {
        // Parent-owned history stays inherited after later same-thread segment rotations.
        entry.legacy_history_projection_enabled = false;
        entry.legacy_history_builder_needs_rebuild = false;
    }
    super::thread_history::delete_thread(store, rollout_id).await
}

pub(super) async fn project_segmented_legacy_rollout(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    recorder: &RolloutRecorder,
) -> ThreadStoreResult<()> {
    let (builder, rollout_id) = {
        let live_recorders = store.live_recorders.lock().await;
        let entry = live_recorders
            .get(&thread_id)
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if !entry.legacy_history_projection_enabled || entry.legacy_history_builder_needs_rebuild {
            return Ok(());
        }
        (Arc::clone(&entry.legacy_history_builder), entry.rollout_id)
    };
    let rollout_path = recorder.rollout_path();
    let session_meta = codex_rollout::read_session_meta_line(rollout_path)
        .await
        .map_err(thread_store_io_error)?;
    if session_meta.meta.segment_id.is_none() {
        return Ok(());
    }

    let mut builder = builder.lock_owned().await;
    if let Err(error) = super::thread_history_materialization::materialize_legacy_to_sqlite(
        store,
        rollout_id,
        rollout_path,
        &mut builder,
    )
    .await
    {
        builder.reset();
        drop(builder);
        invalidate_segmented_legacy_projection(store, thread_id, rollout_id).await;
        return Err(error);
    }
    Ok(())
}

pub(super) async fn invalidate_segmented_legacy_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_id: RolloutId,
) {
    if let Err(error) = super::thread_history::delete_thread(store, rollout_id).await {
        warn!(
            "failed to discard an incomplete segmented legacy projection for {thread_id}: {error}"
        );
    }
    if let Some(entry) = store.live_recorders.lock().await.get_mut(&thread_id) {
        entry.legacy_history_projection_enabled = false;
        entry.legacy_history_builder_needs_rebuild = true;
    }
}

/// Called under the per-thread writer reservation, before any SQLite metadata updates.
async fn mark_paginated_write_failure(store: &LocalThreadStore, thread_id: ThreadId) {
    if let Some(entry) = store.live_recorders.lock().await.get(&thread_id)
        && entry.history_mode == ThreadHistoryMode::Paginated
    {
        entry.write_failed.send_replace(true);
    }
}

async fn durable_write(
    recorder: &RolloutRecorder,
    write: RolloutWriteOp,
    cursor: Option<&mut u64>,
) -> ThreadStoreResult<()> {
    match write {
        RolloutWriteOp::AppendItems(mut items) => {
            let cursor = cursor.expect("appending requires the live writer lock");
            let next = codex_rollout::stamp_item_ordinals(*cursor, &mut items);
            recorder
                .record_canonical_items(items.as_slice())
                .await
                .map_err(thread_store_io_error)?;
            // The recorder owns the queued batch even if flush is cancelled or retried.
            *cursor = next;
            recorder.flush().await.map_err(thread_store_io_error)
        }
        RolloutWriteOp::Persist => recorder.persist().await.map_err(thread_store_io_error),
        RolloutWriteOp::Flush => recorder.flush().await.map_err(thread_store_io_error),
    }
}
