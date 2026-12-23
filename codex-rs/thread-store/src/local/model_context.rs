//! Reconstructs model context and preserves source runtime metadata across fork cutoffs.

use std::fs::File;
use std::fs::Metadata;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use codex_protocol::ThreadId;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::ModelContextScan;
use codex_rollout::ModelContextScanProgress;
use codex_rollout::ReverseJsonlScanner;
use codex_rollout::RolloutItem;
use codex_rollout::ScanOutcome;

use super::LocalThreadStore;
use super::read_thread;
use super::read_thread::read_required_session_meta_line;
use super::rollout_image_hydration;
use super::rollout_lineage::RolloutLineage;
use crate::LoadThreadHistoryParams;
use crate::StoredModelContext;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

#[cfg(test)]
#[path = "model_context_tests.rs"]
mod tests;

/// Loads rollout items needed to reconstruct the latest model-visible context.
///
/// Paginated JSONL rollouts use a reverse scan to find replacement history and its resume
/// metadata, or the surviving turn-context baseline required by older compactions. The returned
/// replay starts with canonical head `SessionMeta`. When no bounded cutoff is available, the
/// scan returns the complete replay it already accumulated.
///
/// Compressed segments are decoded before applying their original JSONL offsets.
/// Indexed segmented legacy rollouts with complete compaction checkpoints use the same bounded
/// active scan. Unindexed or inherited rollouts still replay all canonical history.
pub(super) async fn load_latest_model_context(
    store: &LocalThreadStore,
    params: LoadThreadHistoryParams,
) -> ThreadStoreResult<StoredModelContext> {
    let resolved = if params.include_archived {
        super::thread_rollout_resolver::resolve_current_including_archived(store, params.thread_id)
            .await?
    } else {
        super::thread_rollout_resolver::resolve_current(store, params.thread_id).await?
    }
    .ok_or_else(|| ThreadStoreError::InvalidRequest {
        message: format!("no rollout found for thread id {}", params.thread_id),
    })?;
    let (path, _history_access) =
        prepare_history_access(store, params.thread_id, resolved.path).await?;
    load_from_rollout_path(store, params.thread_id, &path).await
}

/// Retains repair ownership until the reader finishes or transfers the writer to a recorder.
pub(super) async fn prepare_history_access(
    store: &LocalThreadStore,
    thread_id: codex_protocol::ThreadId,
    mut path: std::path::PathBuf,
) -> ThreadStoreResult<(
    std::path::PathBuf,
    super::goal_supervisor_runtime_repair::GoalSupervisorHistoryAccess,
)> {
    let mut session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to read session metadata {}: {err}", path.display()),
        })?;
    if session_meta.meta.id != thread_id {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!(
                "rollout at {} belongs to thread {}, not {}",
                path.display(),
                session_meta.meta.id,
                thread_id
            ),
        });
    }

    let rollout_id =
        super::thread_rollout_resolver::rollout_id_from_path_or_authenticated_thread_id(
            &path,
            thread_id,
            session_meta.meta.id,
        )?;
    let projected_active =
        scan_projected_active_model_context(store, rollout_id, &path, &session_meta).await?;
    let used_active_checkpoint = projected_active.is_some();
    let mut history_access = if used_active_checkpoint {
        super::goal_supervisor_runtime_repair::repair_active_history_before_access(
            store,
            thread_id,
            path.as_path(),
        )
        .await?
    } else {
        super::goal_supervisor_runtime_repair::repair_compatibility_history_before_access(
            store,
            thread_id,
            path.as_path(),
        )
        .await?
    };
    path = codex_rollout::existing_rollout_path(path.as_path())
        .await
        .ok_or_else(|| ThreadStoreError::Internal {
            message: format!(
                "rollout {} disappeared after history repair",
                path.display()
            ),
        })?;
    session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to read session metadata {}: {err}", path.display()),
        })?;

    let projected_after_repair =
        scan_projected_active_model_context(store, rollout_id, &path, &session_meta).await?;
    if used_active_checkpoint && projected_after_repair.is_none() {
        drop(history_access);
        history_access =
            super::goal_supervisor_runtime_repair::repair_compatibility_history_before_access(
                store,
                thread_id,
                path.as_path(),
            )
            .await?;
        path = codex_rollout::existing_rollout_path(path.as_path())
            .await
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!(
                    "rollout {} disappeared after compatibility repair",
                    path.display()
                ),
            })?;
    }
    Ok((path, history_access))
}

/// Reads the exact selected rollout while the caller retains writer or repair ownership.
pub(super) async fn load_from_rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    path: &Path,
) -> ThreadStoreResult<StoredModelContext> {
    let before = super::history_revision::read(path).await;
    let session_meta = read_required_session_meta_line(path).await?;
    if session_meta.meta.id != thread_id {
        return Err(ThreadStoreError::InvalidRequest {
            message: format!(
                "rollout at {} belongs to thread {}, not {}",
                path.display(),
                session_meta.meta.id,
                thread_id
            ),
        });
    }
    let rollout_id =
        super::thread_rollout_resolver::rollout_id_from_path_or_authenticated_thread_id(
            path,
            thread_id,
            session_meta.meta.id,
        )?;
    let items = if matches!(session_meta.meta.history_mode, ThreadHistoryMode::Paginated)
        || (matches!(session_meta.meta.history_mode, ThreadHistoryMode::Legacy)
            && session_meta.meta.segment_id.is_some())
    {
        if let Some(items) =
            scan_projected_active_model_context(store, rollout_id, path, &session_meta).await?
        {
            items
        } else if matches!(session_meta.meta.history_mode, ThreadHistoryMode::Legacy) {
            read_thread::load_history_items(store.config.codex_home.as_path(), path).await?
        } else {
            let lineage = store
                .resolve_rollout_lineage_from_path(thread_id, path)
                .await?;
            let mut items = lineage
                .read_with_fallback(store, |lineage| {
                    scan_model_context_from_lineage(store.config.codex_home.as_path(), lineage, &session_meta)
                })
                .await?;
            items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
            items
        }
    } else {
        read_thread::load_history_items(store.config.codex_home.as_path(), path).await?
    };

    let after = super::history_revision::read(path).await;
    Ok(StoredModelContext {
        revision: before.filter(|revision| Some(revision) == after.as_ref()),
        thread_id,
        items,
    })
}

/// Recover settings from the latest context without resolving images past the fork cutoff.
pub(super) async fn load_latest_fork_settings(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let lineage = store.resolve_rollout_lineage(thread_id).await?;
    let mut meta = fork_source_meta(&lineage).await?;
    let (mut items, _) = lineage
        .read_with_fallback(store, |lineage| scan_stored_context(lineage, &meta))
        .await?;
    // A compaction can carry the version even when there is no later TurnContext.
    meta.meta.multi_agent_version = meta.meta.multi_agent_version.or_else(|| {
        items
            .iter()
            .rev()
            .find_map(codex_rollout::resume_multi_agent_version)
    });
    items.retain(|item| {
        matches!(
            item,
            RolloutItem::TurnContext(_)
                | RolloutItem::EventMsg {
                    event: EventMsg::ThreadSettingsApplied(_),
                    ..
                }
        )
    });
    items.insert(0, RolloutItem::SessionMeta(Box::new(meta)));
    Ok(items)
}

/// Recover the allocation cursor from stored IDs without restoring the prepared images again.
pub(super) async fn next_fork_item_ordinal(
    lineage: RolloutLineage,
    base: HistoryPosition,
) -> ThreadStoreResult<u64> {
    let meta = fork_source_meta(&lineage).await?;
    let (items, _) = scan_stored_context(lineage.truncate_at(base).await?, &meta).await?;
    Ok(codex_rollout::next_model_id_ordinals(&items).0)
}

/// Uses an indexed active checkpoint without traversing immutable same-thread predecessors.
///
/// The SQLite projection proves that the active file was fully indexed. A completed
/// `ModelContextScan` then proves the active segment contains all checkpoint and turn metadata
/// needed for resume. Any unprojected, inherited, incomplete, or concurrently replaced rollout
/// preserves the existing complete-lineage implementation.
pub(super) async fn scan_projected_active_model_context(
    store: &LocalThreadStore,
    rollout_id: codex_protocol::RolloutId,
    path: &Path,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<Option<Vec<RolloutItem>>> {
    if (matches!(session_meta.meta.history_mode, ThreadHistoryMode::Paginated)
        && session_meta.meta.forked_from_id.is_some())
        || session_meta.meta.history_base.is_some()
        || session_meta.meta.subagent_history_start_ordinal.is_some()
        || path.extension().and_then(|extension| extension.to_str()) != Some("jsonl")
    {
        return Ok(None);
    }

    let before = tokio::fs::metadata(path)
        .await
        .map_err(thread_store_io_error)?;
    let Some(projection_state) = super::thread_history::projection_state(store, rollout_id).await?
    else {
        return Ok(None);
    };
    if projection_state.next_byte_offset != before.len() {
        return Ok(None);
    }

    let path_for_scan = path.to_path_buf();
    let meta_for_scan = session_meta.clone();
    let (items, reference) = tokio::task::spawn_blocking(move || {
        scan_projected_active_model_context_blocking(&path_for_scan, meta_for_scan)
    })
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to join indexed model context scan: {err}"),
    })?
    .map_err(thread_store_io_error)?;
    let Some(mut items) = items else {
        return Ok(None);
    };

    if let Some(reference) = reference {
        if reference.thread_id != Some(session_meta.meta.id)
            || reference.nth_user_message.is_some()
            || reference
                .compacted_replacement_history_filter_texts
                .is_some()
        {
            return Ok(None);
        }
        codex_rollout::resolve_rollout_reference_path(
            store.config.codex_home.as_path(),
            &reference,
        )
        .await
        .map_err(thread_store_io_error)?;
    }

    rollout_image_hydration::hydrate_history_images(
        store.config.codex_home.as_path(),
        path,
        &mut items,
        &super::rollout_lineage::AncestorReads::default(),
    )
    .await?;
    let after = tokio::fs::metadata(path)
        .await
        .map_err(thread_store_io_error)?;
    if !unchanged_active_rollout(&before, &after).map_err(thread_store_io_error)? {
        return Ok(None);
    }

    Ok(Some(items))
}

fn scan_projected_active_model_context_blocking(
    path: &Path,
    session_meta: SessionMetaLine,
) -> io::Result<(Option<Vec<RolloutItem>>, Option<RolloutReferenceItem>)> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    line.clear();
    let reference = if reader.read_line(&mut line)? == 0 {
        None
    } else {
        let item = codex_rollout::parse_rollout_line(&line)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
            .item;
        match item {
            RolloutItem::RolloutReference(reference) => Some(reference),
            _ => None,
        }
    };

    let mut scanner = ReverseJsonlScanner::new(reader.into_inner())?;
    let mut scan = ModelContextScan::default();
    while let Some(outcome) = scanner.scan_next_rollout_line()? {
        let ScanOutcome::Parsed(line) = outcome else {
            continue;
        };
        if matches!(
            line.item,
            RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
        ) {
            continue;
        }
        if matches!(scan.push(line.item), ModelContextScanProgress::Complete) {
            let mut items = scan.finish();
            items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
            return Ok((Some(items), reference));
        }
    }
    Ok((None, reference))
}

fn unchanged_active_rollout(before: &Metadata, after: &Metadata) -> io::Result<bool> {
    if before.len() != after.len() || before.modified()? != after.modified()? {
        return Ok(false);
    }
    #[cfg(unix)]
    if before.dev() != after.dev()
        || before.ino() != after.ino()
        || before.ctime() != after.ctime()
        || before.ctime_nsec() != after.ctime_nsec()
    {
        return Ok(false);
    }
    Ok(true)
}

/// The source must be the same physical file whose frozen prefix was selected.
async fn fork_source_meta(lineage: &RolloutLineage) -> ThreadStoreResult<SessionMetaLine> {
    let source_path = &lineage.fork_source()?.rollout_path;
    codex_rollout::read_session_meta_line_exact(source_path)
        .await
        .map_err(|err| {
            lineage.reads.record_failure(source_path);
            thread_store_io_error(err)
        })
}

/// Loads startup context from a fork's frozen inherited prefix.
/// Each inherited image is read under the ownership of its source rollout.
pub(super) async fn load_for_fork(
    codex_home: &Path,
    lineage: RolloutLineage,
    history_base: Option<HistoryPosition>,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let mut session_meta = fork_source_meta(&lineage).await?;
    if session_meta.meta.multi_agent_version.is_none() {
        // Recover only the runtime version before applying the fork cutoff. Stop at the
        // newest version-bearing context instead of retaining the source's full replay.
        let (version, _) = scan_lineage(lineage.clone(), &session_meta, /*state*/ None, |version, item| {
            *version = codex_rollout::resume_multi_agent_version(&item);
            version.is_some()
        })
        .await?;
        session_meta.meta.multi_agent_version = version;
    }
    let mut items = match history_base {
        Some(history_base) => {
            let lineage = lineage.truncate_at(history_base).await?;
            scan_model_context_from_lineage(codex_home, lineage, &session_meta).await?
        }
        None => Vec::new(),
    };
    items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
    Ok(items)
}

/// A historical fork takes settings from the latest context, but never needs the
/// contents of images recorded after the requested boundary.
pub(super) async fn load_stored_fork_context(
    lineage: RolloutLineage,
    latest: HistoryPosition,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let mut meta = fork_source_meta(&lineage).await?;
    let (mut items, _) = scan_stored_context(lineage.truncate_at(latest).await?, &meta).await?;
    meta.meta.multi_agent_version = meta.meta.multi_agent_version.or_else(|| {
        items
            .iter()
            .rev()
            .find_map(codex_rollout::resume_multi_agent_version)
    });
    items.insert(0, RolloutItem::SessionMeta(Box::new(meta)));
    Ok(items)
}

/// Loads the complete logical prefix selected for a prepared fork.
///
/// Unlike [`load_for_fork`], this is response hydration rather than model input, so it must not
/// stop at a replacement-history checkpoint.
pub(super) async fn load_full_for_fork(
    codex_home: &Path,
    lineage: RolloutLineage,
    history_base: Option<HistoryPosition>,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let session_meta = fork_source_meta(&lineage).await?;
    let Some(history_base) = history_base else {
        return Ok(vec![RolloutItem::SessionMeta(Box::new(session_meta))]);
    };
    let lineage = lineage.truncate_at(history_base).await?;
    let mut items = vec![RolloutItem::SessionMeta(Box::new(session_meta))];
    for segment in lineage.segments() {
        let end = if let Some(end) = segment.jsonl_end_byte_offset {
            end
        } else if let Some(ordinal) = segment.end_ordinal_exclusive {
            super::rollout_lineage::exact_byte_offset_for_ordinal(&segment.rollout_path, ordinal).await.map_err(|error| {
                lineage.reads.record_failure(&segment.rollout_path);
                error
            })?
                .ok_or_else(|| ThreadStoreError::Internal { message: "prepared fork history is missing an ordinal boundary".to_string() })?
        } else {
            return Err(ThreadStoreError::Internal { message: "prepared fork history is missing a byte boundary".to_string() });
        };
        let (lines, _, parse_errors) = codex_rollout::RolloutRecorder::load_rollout_lines_exact_bounded(segment.rollout_path.as_path(), end)
            .await.map_err(|err| {
                lineage.reads.record_failure(&segment.rollout_path);
                thread_store_io_error(err)
            })?;
        if parse_errors != 0 {
            lineage.reads.record_failure(&segment.rollout_path);
            return Err(ThreadStoreError::Internal {
                message: format!(
                    "failed to load prepared fork history: {} contains {parse_errors} invalid record(s)",
                    segment.rollout_path.display()
                ),
            });
        }
        let first = items.len();
        let mut in_range = segment.start_ordinal == segment.physical_start_ordinal;
        for line in lines {
            if matches!(&line.item, RolloutItem::SessionMeta(_)) {
                continue;
            }
            if let Some(ordinal) = line.ordinal {
                in_range = ordinal >= segment.start_ordinal
                    && segment.end_ordinal_exclusive.is_none_or(|end| ordinal < end);
                if !in_range { continue; }
            } else if !in_range {
                continue;
            }
            let mut item = line.item;
            if matches!(
                item,
                RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
            ) || !segment.filter_rollout_item(&mut item)
            {
                continue;
            }
            items.push(item);
        }
        rollout_image_hydration::hydrate_history_images(
            codex_home,
            &segment.rollout_path,
            &mut items[first..],
            &lineage.reads,
        )
        .await?;
    }
    Ok(items)
}

/// Scan a fork lineage and hydrate each item using its source rollout's ownership.
async fn scan_model_context_from_lineage(
    codex_home: &Path,
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let reads = lineage.reads.clone();
    let (mut items, segments) = scan_stored_context(lineage, session_meta).await?;
    let mut remaining = items.as_mut_slice();
    for (path, count) in segments.into_iter().rev() {
        let (batch, rest) = remaining.split_at_mut(count);
        rollout_image_hydration::hydrate_history_images(codex_home, &path, batch, &reads).await?;
        remaining = rest;
    }
    Ok(items)
}

/// Physical rollout paths and item counts in reverse scan order.
type ScannedSegments = Vec<(std::path::PathBuf, usize)>;

async fn scan_stored_context(
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<(Vec<RolloutItem>, ScannedSegments)> {
    let (scan, segments) = scan_lineage(lineage, session_meta, ModelContextScan::default(), |scan, item| {
        scan.push(item) == ModelContextScanProgress::Complete
    })
    .await?;
    Ok((scan.finish(), segments))
}

/// Visit local deltas newest first, stopping at the requested version or context boundary.
/// Each scan honors the same frozen offsets and cancellation signal.
async fn scan_lineage<T: Send + 'static>(
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
    mut state: T,
    mut visit: impl FnMut(&mut T, RolloutItem) -> bool + Send + 'static,
) -> ThreadStoreResult<(T, ScannedSegments)> {
    let supervisor = (session_meta.meta.source.get_agent_role().as_deref() == Some("goal_supervisor"))
        .then_some((session_meta.meta.id, session_meta.meta.multi_agent_version));
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let scan = tokio::task::spawn_blocking(move || {
        let mut segments = Vec::new();
        'segments: for segment in lineage.segments().iter().rev() {
            let (path, count) = segments.push_mut((segment.rollout_path.clone(), 0));
            let file = lineage.reads.open(path, || stop.is_closed())?;
            let mut scanner = match segment.jsonl_end_byte_offset {
                Some(end) => ReverseJsonlScanner::new_at(file, end)?,
                None => ReverseJsonlScanner::new(file)?,
            };
            while let Some(outcome) = scanner.scan_next_rollout_line().inspect_err(|_| {
                lineage.reads.record_failure(path);
            })? {
                let ScanOutcome::Parsed(line) = outcome else {
                    continue;
                };
                let mut item = line.item;
                if matches!(item, RolloutItem::SessionMeta(_)) {
                    break;
                }
                if line.ordinal.is_some_and(|ordinal| !segment.contains_ordinal(ordinal))
                    || matches!(item, RolloutItem::RolloutReference(_))
                    || !segment.filter_rollout_item(&mut item)
                    || supervisor.is_some_and(|(id, version)| {
                        segment.thread_id != id
                            && !codex_history::retain_inherited_supervisor_rollout_item(&mut item, version)
                    })
                {
                    continue;
                }
                *count += 1;
                if visit(&mut state, item) {
                    break 'segments;
                }
            }
        }
        Ok::<_, io::Error>((state, segments))
    })
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to join model context scan: {err}"),
    })?;
    drop(keep_running);
    scan.map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to scan paginated model context lineage: {err}"),
    })
}

#[allow(dead_code)]
async fn scan_loaded_model_context_from_lineage(
    lineage: &RolloutLineage,
    session_meta: SessionMetaLine,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let mut scan = ModelContextScan::default();
    let is_goal_supervisor =
        session_meta.meta.source.get_agent_role().as_deref() == Some("goal_supervisor");
    'segments: for segment in lineage.segments().iter().rev() {
        let (lines, _, parse_errors) =
            codex_rollout::RolloutRecorder::load_rollout_lines_exact(segment.rollout_path.as_path())
                .await
                .map_err(thread_store_io_error)?;
        if parse_errors != 0 {
            return Err(ThreadStoreError::Internal {
                message: format!(
                    "failed to scan paginated model context lineage: {} contains {parse_errors} invalid record(s)",
                    segment.rollout_path.display()
                ),
            });
        }
        for line in lines.into_iter().rev() {
            if let Some(ordinal) = line.ordinal
                && (ordinal < segment.start_ordinal
                    || segment
                        .end_ordinal_exclusive
                        .is_some_and(|end| ordinal >= end))
            {
                continue;
            }
            let mut item = line.item;
            if matches!(&item, RolloutItem::SessionMeta(_)) {
                break;
            }
            if matches!(&item, RolloutItem::RolloutReference(_))
                || !segment.filter_rollout_item(&mut item)
                || (is_goal_supervisor
                    && segment.thread_id != session_meta.meta.id
                    && !codex_history::retain_inherited_supervisor_rollout_item(
                        &mut item,
                        session_meta.meta.multi_agent_version,
                    ))
            {
                continue;
            }
            match scan.push(item) {
                ModelContextScanProgress::Continue => {}
                ModelContextScanProgress::Complete => break 'segments,
            }
        }
    }
    let mut items = scan.finish();
    items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
    Ok(items)
}

fn thread_store_io_error(err: io::Error) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to scan paginated model context lineage: {err}"),
    }
}
