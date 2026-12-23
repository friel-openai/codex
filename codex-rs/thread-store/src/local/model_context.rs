//! Reconstructs model context and preserves source runtime metadata across fork cutoffs.

use std::fs::File;
use std::fs::Metadata;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use codex_protocol::ThreadId;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::ModelContextScan;
use codex_rollout::ModelContextScanProgress;
use codex_rollout::ReverseJsonlScanner;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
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

/// Maximum source bytes an interactive latest-state request may scan for model context.
///
/// Valid segmented histories place a certified checkpoint inside the bounded active segment.
/// When an older one-file history exceeds this limit, the bounded checkpoint probe yields to the
/// complete compatibility reader rather than rejecting an otherwise valid rollout.
pub(super) const MAX_INTERACTIVE_MODEL_CONTEXT_SCAN_BYTES: u64 = 64 * 1024 * 1024;
// `MAX_USER_INPUT_TEXT_CHARS` permits one mebibyte of characters. Eight mebibytes leaves room
// for four-byte UTF-8 plus JSON escaping and record metadata without admitting an unbounded line.
pub(super) const MAX_INTERACTIVE_MODEL_CONTEXT_RECORD_BYTES: usize =
    codex_protocol::user_input::MAX_USER_INPUT_TEXT_CHARS * 8;
const MODEL_CONTEXT_SCAN_LIMIT_EXCEEDED: &str =
    "latest model context exceeds the bounded active scan limit";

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
/// A certified checkpoint can bound the active scan without opening predecessors. Uncertified
/// rollouts retain their compatibility replay, including inherited history.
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
    let (path, mut history_access) =
        prepare_history_access(store, params.thread_id, resolved.path).await?;
    load_from_rollout_path(
        store,
        params.thread_id,
        &path,
        history_access.take_certified_active_snapshot(),
    )
    .await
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
    let mut history_access =
        super::goal_supervisor_runtime_repair::repair_selected_history_before_access(
            store,
            thread_id,
            path.as_path(),
            super::goal_supervisor_runtime_repair::RepairAccess::ActiveOnly,
        )
        .await?;
    path = codex_rollout::existing_rollout_path(path.as_path())
        .await
        .ok_or_else(|| ThreadStoreError::Internal {
            message: format!(
                "rollout {} disappeared after history repair",
                path.display()
            ),
        })?;
    if !history_access.has_certified_active_snapshot(&path) {
        drop(history_access);
        history_access =
            super::goal_supervisor_runtime_repair::repair_selected_history_before_access(
                store,
                thread_id,
                path.as_path(),
                super::goal_supervisor_runtime_repair::RepairAccess::Compatibility,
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
    certified_snapshot: Option<
        super::goal_supervisor_runtime_repair::CertifiedActiveHistorySnapshot,
    >,
) -> ThreadStoreResult<StoredModelContext> {
    let before = super::history_revision::read(path).await;
    let (session_meta, certified_items) = match certified_snapshot
        .filter(|snapshot| snapshot.rollout_path == path)
    {
        Some(snapshot) => (snapshot.head.session_meta, Some(snapshot.scan.items)),
        None => (read_required_session_meta_line(path).await?, None),
    };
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
    let items = if let Some(mut items) = certified_items {
        hydrate_checkpoint(store, path, &mut items).await?;
        items
    } else if let Some(items) =
        scan_projected_active_model_context(store, rollout_id, path, &session_meta).await?
    {
        items
    } else if matches!(session_meta.meta.history_mode, ThreadHistoryMode::Paginated)
        || (matches!(session_meta.meta.history_mode, ThreadHistoryMode::Legacy)
            && session_meta.meta.segment_id.is_some())
    {
        if matches!(session_meta.meta.history_mode, ThreadHistoryMode::Legacy) {
            read_thread::load_history_items(store.config.codex_home.as_path(), path).await?
        } else {
            let lineage = store
                .resolve_rollout_lineage_from_path(thread_id, path)
                .await?;
            let mut items = lineage
                .read_with_fallback(store, |lineage| {
                    scan_model_context_with_source_validation(store.config.codex_home.as_path(), lineage, &session_meta)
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
            .flatten()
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
/// `ModelContextScan` must certify the complete ordered checkpoint, independently of SQLite
/// projection freshness. Incomplete or concurrently replaced rollouts preserve the existing
/// compatibility replay.
pub(super) async fn scan_projected_active_model_context(
    store: &LocalThreadStore,
    _rollout_id: codex_protocol::RolloutId,
    path: &Path,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<Option<Vec<RolloutItem>>> {
    let compressed_active = path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".jsonl.zst"));
    if path.extension().and_then(|extension| extension.to_str()) != Some("jsonl")
        && !compressed_active
    {
        return Ok(None);
    }

    let before = tokio::fs::metadata(path)
        .await
        .map_err(thread_store_io_error)?;
    let active_scan = if compressed_active {
        let path_for_scan = path.to_path_buf();
        let meta_for_scan = session_meta.clone();
        let result = tokio::task::spawn_blocking(move || {
            scan_compressed_active_model_context_blocking(&path_for_scan, meta_for_scan)
        })
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to join compressed active model context scan: {err}"),
        })?;
        active_model_context_scan_or_fallback(result)?
    } else {
        let path_for_scan = path.to_path_buf();
        let meta_for_scan = session_meta.clone();
        let result = tokio::task::spawn_blocking(move || {
            scan_projected_active_model_context_blocking(&path_for_scan, meta_for_scan)
        })
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to join active model context scan: {err}"),
        })?;
        active_model_context_scan_or_fallback(result)?
    };
    let Some(mut active_scan) = active_scan else {
        return Ok(None);
    };
    if !active_scan.segment_checkpoint {
        return Ok(None);
    }

    hydrate_checkpoint(store, path, &mut active_scan.items).await?;
    let after = tokio::fs::metadata(path)
        .await
        .map_err(thread_store_io_error)?;
    if !unchanged_active_rollout(&before, &after).map_err(thread_store_io_error)? {
        return Ok(None);
    }

    tracing::debug!(
        outcome = "active_checkpoint_hit",
        active_segments_opened = 1_u64,
        referenced_segments_opened = 0_u64,
        active_segment_bytes = before.len(),
        records_scanned = active_scan.records_scanned,
        compressed_active,
        "loaded latest model context from the active rollout segment"
    );

    Ok(Some(active_scan.items))
}

/// A certified checkpoint and its suffix belong to a single verified physical rollout.
pub(super) async fn hydrate_checkpoint(
    store: &LocalThreadStore,
    path: &Path,
    items: &mut [RolloutItem],
) -> ThreadStoreResult<()> {
    rollout_image_hydration::hydrate_history_images(
        store.config.codex_home.as_path(),
        path,
        items,
        &super::rollout_lineage::AncestorReads::default(),
    )
    .await
}

pub(super) struct ActiveModelContextScan {
    /// Logical JSONL length when scanned from a file, never the compressed byte count.
    pub(super) source_end_byte_offset: Option<u64>,
    pub(super) items: Vec<RolloutItem>,
    pub(super) suffix_lines: Vec<RolloutLine>,
    pub(super) segment_checkpoint: bool,
    pub(super) records_scanned: u64,
    pub(super) latest_ordinal: Option<u64>,
}

fn scan_loaded_active_model_context(
    lines: Vec<RolloutLine>,
    session_meta: SessionMetaLine,
) -> Option<ActiveModelContextScan> {
    let mut scan = ModelContextScan::default();
    let mut suffix_lines = Vec::new();
    let mut latest_ordinal = None;
    for (index, line) in lines.into_iter().rev().enumerate() {
        let records_scanned = u64::try_from(index).unwrap_or(u64::MAX).saturating_add(1);
        latest_ordinal = latest_ordinal.max(line.ordinal);
        if matches!(
            line.item,
            RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
        ) {
            continue;
        }
        let complete = scan.push(line.item.clone()).is_complete();
        suffix_lines.push(line);
        if complete {
            let segment_checkpoint = scan.completed_at_segment_checkpoint();
            let mut items = scan.finish();
            items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
            suffix_lines.reverse();
            return Some(ActiveModelContextScan {
                source_end_byte_offset: None,
                items,
                suffix_lines,
                segment_checkpoint,
                records_scanned,
                latest_ordinal,
            });
        }
    }
    None
}

fn scan_projected_active_model_context_blocking(
    path: &Path,
    session_meta: SessionMetaLine,
) -> io::Result<Option<ActiveModelContextScan>> {
    scan_projected_active_model_context_blocking_with_limit(
        path,
        session_meta,
        MAX_INTERACTIVE_MODEL_CONTEXT_SCAN_BYTES,
    )
}

fn scan_projected_active_model_context_blocking_with_limit(
    path: &Path,
    session_meta: SessionMetaLine,
    max_scan_bytes: u64,
) -> io::Result<Option<ActiveModelContextScan>> {
    let file = File::open(path)?;
    let source_end_byte_offset = file.metadata()?.len();
    let mut scanner = ReverseJsonlScanner::new(file)?
        .with_max_record_bytes(MAX_INTERACTIVE_MODEL_CONTEXT_RECORD_BYTES);
    let mut scan = ModelContextScan::default();
    let mut suffix_lines = Vec::new();
    let mut records_scanned = 0_u64;
    let mut latest_ordinal = None;
    loop {
        let outcome = scanner.scan_next::<serde_json::Value>()?;
        if scanner.oversized_records_skipped() != 0 {
            return Err(interactive_model_context_too_large());
        }
        if scanner.bytes_scanned() > max_scan_bytes {
            return Err(interactive_model_context_too_large());
        }
        let Some(outcome) = outcome else {
            break;
        };
        let value = match outcome {
            ScanOutcome::Parsed(value) => value,
            ScanOutcome::Rejected(err) => {
                return Err(io::Error::new(io::ErrorKind::InvalidData, err));
            }
        };
        let Some(line) = RolloutRecorder::parse_rollout_line_value(value)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
        else {
            continue;
        };
        records_scanned = records_scanned.saturating_add(1);
        latest_ordinal = latest_ordinal.max(line.ordinal);
        if matches!(
            line.item,
            RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
        ) {
            continue;
        }
        let complete = scan.push(line.item.clone()).is_complete();
        suffix_lines.push(line);
        if complete {
            let segment_checkpoint = scan.completed_at_segment_checkpoint();
            let mut items = scan.finish();
            items.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
            suffix_lines.reverse();
            return Ok(Some(ActiveModelContextScan {
                source_end_byte_offset: Some(source_end_byte_offset),
                items,
                suffix_lines,
                segment_checkpoint,
                records_scanned,
                latest_ordinal,
            }));
        }
    }
    Ok(None)
}

fn scan_compressed_active_model_context_blocking(
    path: &Path,
    session_meta: SessionMetaLine,
) -> io::Result<Option<ActiveModelContextScan>> {
    scan_compressed_active_model_context_blocking_with_limit(
        path,
        session_meta,
        MAX_INTERACTIVE_MODEL_CONTEXT_SCAN_BYTES,
        MAX_INTERACTIVE_MODEL_CONTEXT_RECORD_BYTES,
    )
}

fn scan_compressed_active_model_context_blocking_with_limit(
    path: &Path,
    session_meta: SessionMetaLine,
    max_scan_bytes: u64,
    max_record_bytes: usize,
) -> io::Result<Option<ActiveModelContextScan>> {
    let input = File::open(path)?;
    let decoder = zstd::stream::read::Decoder::new(input)?;
    let mut reader = BufReader::new(decoder);
    let mut lines = Vec::new();
    let mut decoded_bytes = 0_u64;
    loop {
        let mut record = Vec::new();
        let read = reader
            .by_ref()
            .take(max_record_bytes.saturating_add(1) as u64)
            .read_until(b'\n', &mut record)?;
        if read == 0 {
            break;
        }
        if read > max_record_bytes {
            return Err(interactive_model_context_too_large());
        }
        decoded_bytes = decoded_bytes.saturating_add(read as u64);
        if decoded_bytes > max_scan_bytes {
            return Err(interactive_model_context_too_large());
        }
        if record.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let value = serde_json::from_slice(record.as_slice())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if let Some(line) = RolloutRecorder::parse_rollout_line_value(value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
        {
            lines.push(line);
        }
    }
    Ok(
        scan_loaded_active_model_context(lines, session_meta).map(|mut scan| {
            scan.source_end_byte_offset = Some(decoded_bytes);
            scan
        }),
    )
}

fn interactive_model_context_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        MODEL_CONTEXT_SCAN_LIMIT_EXCEEDED,
    )
}

fn active_model_context_scan_or_fallback(
    result: io::Result<Option<ActiveModelContextScan>>,
) -> ThreadStoreResult<Option<ActiveModelContextScan>> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::FileTooLarge => {
            tracing::debug!(
                outcome = "active_checkpoint_scan_limit",
                "bounded active model-context scan yielded to complete compatibility reconstruction"
            );
            Ok(None)
        }
        Err(error)
            if error.kind() == io::ErrorKind::InvalidData
                && error.get_ref().is_some_and(
                    <dyn std::error::Error + std::marker::Send + std::marker::Sync + 'static>::is::<
                        serde_json::Error,
                    >,
                ) =>
        {
            // A rejected record cannot certify a checkpoint. Preserve the existing reader's
            // handling of malformed JSON without rewriting the source or hiding I/O failures.
            tracing::warn!(
                outcome = "active_checkpoint_parse_rejected",
                %error,
                "active checkpoint scan yielded to complete compatibility reconstruction"
            );
            Ok(None)
        }
        Ok(scan) => Ok(scan),
        Err(error) => Err(thread_store_io_error(error)),
    }
}

pub(super) fn interactive_model_context_scan_error(error: io::Error) -> ThreadStoreError {
    if error.kind() == io::ErrorKind::FileTooLarge {
        ThreadStoreError::InvalidRequest {
            message: MODEL_CONTEXT_SCAN_LIMIT_EXCEEDED.to_string(),
        }
    } else {
        thread_store_io_error(error)
    }
}

/// Reads only the certified suffix of a plain active rollout.
///
/// Indexed latest-fork preparation uses the same reverse scan as resume. Keeping this helper in
/// the model-context module prevents fork preparation from buffering the complete active JSONL.
pub(super) async fn scan_plain_active_model_context_snapshot(
    path: &Path,
    session_meta: SessionMetaLine,
) -> ThreadStoreResult<Option<ActiveModelContextScan>> {
    let path = path.to_path_buf();
    let result = tokio::task::spawn_blocking(move || {
        scan_projected_active_model_context_blocking(path.as_path(), session_meta)
    })
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to join active model context scan: {err}"),
    })?;
    active_model_context_scan_or_fallback(result)
}

/// Certifies one physical segment without resolving its historical predecessors.
/// Compressed input must be decoded through its end: a later rollback can invalidate an earlier
/// checkpoint. The decoder uses the same byte and record limits as the plain reverse scan.
pub(super) async fn scan_active_model_context_snapshot(
    path: &Path,
    session_meta: SessionMetaLine,
) -> ThreadStoreResult<Option<ActiveModelContextScan>> {
    if codex_rollout::plain_rollout_path(path) == path {
        return scan_plain_active_model_context_snapshot(path, session_meta).await;
    }
    let path = path.to_path_buf();
    let result = tokio::task::spawn_blocking(move || {
        scan_compressed_active_model_context_blocking(&path, session_meta)
    })
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to join compressed active model context scan: {err}"),
    })?;
    active_model_context_scan_or_fallback(result)
}

pub(super) fn unchanged_active_rollout(before: &Metadata, after: &Metadata) -> io::Result<bool> {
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
        let (version, _) = scan_lineage(
            lineage.clone(),
            &session_meta,
            /*state*/ None,
            |version, item, _| {
                *version = codex_rollout::resume_multi_agent_version(&item);
                version.is_some()
            },
        )
        .await?;
        session_meta.meta.multi_agent_version = version.flatten();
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
            .flatten()
    });
    items.insert(0, RolloutItem::SessionMeta(Box::new(meta)));
    Ok(items)
}

/// Loads a fork boundary only when its selected physical segment contains a certified checkpoint.
///
/// This is the proof required by bounded explicit-fork preparation: a single physical segment is
/// sufficient only when its checkpoint replaces all older model-visible context.
pub(super) fn load_certified_prefix_for_fork(
    lines: &[RolloutLine],
) -> ThreadStoreResult<Option<Vec<RolloutItem>>> {
    let Some(RolloutItem::SessionMeta(session_meta)) = lines.first().map(|line| &line.item) else {
        return Err(ThreadStoreError::Internal {
            message: "bounded fork prefix does not start with session metadata".to_string(),
        });
    };
    let Some(scan) =
        scan_loaded_active_model_context(lines.to_vec(), session_meta.as_ref().clone())
    else {
        return Ok(None);
    };
    let items = scan.items;
    let certified = items.iter().enumerate().any(|(index, item)| {
        let RolloutItem::Compacted(compacted) = item else {
            return false;
        };
        codex_rollout::validated_segment_state_checkpoint(compacted, &items[index + 1..]).is_some()
    });
    Ok(certified.then_some(items))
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
    load_full_for_fork_with_session_meta(codex_home, lineage, history_base, session_meta).await
}

/// Loads complete fork history when the caller already authenticated the source metadata.
pub(super) async fn load_full_for_fork_with_session_meta(
    codex_home: &Path,
    lineage: RolloutLineage,
    history_base: Option<HistoryPosition>,
    session_meta: SessionMetaLine,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    let Some(history_base) = history_base else {
        return Ok(vec![RolloutItem::SessionMeta(Box::new(session_meta))]);
    };
    let lineage = lineage.truncate_at(history_base).await?;
    let mut items = vec![RolloutItem::SessionMeta(Box::new(session_meta))];
    for segment in lineage.segments() {
        let end = if let Some(end) = segment.jsonl_end_byte_offset {
            end
        } else if let Some(ordinal) = segment.end_ordinal_exclusive {
            super::rollout_lineage::exact_byte_offset_for_ordinal(&segment.rollout_path, ordinal)
                .await
                .map_err(|error| {
                    lineage.reads.record_failure(&segment.rollout_path);
                    error
                })?
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: "prepared fork history is missing an ordinal boundary".to_string(),
                })?
        } else {
            return Err(ThreadStoreError::Internal {
                message: "prepared fork history is missing a byte boundary".to_string(),
            });
        };
        let (lines, _, parse_errors) =
            codex_rollout::RolloutRecorder::load_rollout_lines_exact_bounded(
                segment.rollout_path.as_path(),
                end,
            )
            .await
            .map_err(|err| {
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
                    && segment
                        .end_ordinal_exclusive
                        .is_none_or(|end| ordinal < end);
                if !in_range {
                    continue;
                }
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
    hydrate_context_segments(codex_home, &mut items, segments, &reads).await?;
    Ok(items)
}

/// Reverse scans visit the newest segment first, but the replay starts at the oldest.
pub(super) async fn hydrate_context_segments(
    codex_home: &Path,
    items: &mut [RolloutItem],
    segments: ScannedSegments,
    reads: &super::rollout_lineage::AncestorReads,
) -> ThreadStoreResult<()> {
    let retained = segments
        .iter()
        .try_fold(0_usize, |total, (_, count)| total.checked_add(*count));
    if retained != Some(items.len()) {
        return Err(ThreadStoreError::Internal {
            message: "retained model context does not match its rollout ranges".to_string(),
        });
    }
    let mut remaining = items;
    for (path, count) in segments.into_iter().rev() {
        let (batch, rest) = remaining.split_at_mut(count);
        rollout_image_hydration::hydrate_history_images(codex_home, &path, batch, reads).await?;
        remaining = rest;
    }
    Ok(())
}

/// Physical rollout paths and item counts in reverse scan order.
type ScannedSegments = Vec<(std::path::PathBuf, usize)>;

async fn scan_stored_context(
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<(Vec<RolloutItem>, ScannedSegments)> {
    let (scan, segments) = scan_lineage(
        lineage,
        session_meta,
        ModelContextScan::default(),
        |scan, item, count| {
            let before = scan.retained_item_count();
            let progress = scan.push(item);
            *count += scan.retained_item_count() - before;
            progress == ModelContextScanProgress::Complete
        },
    )
    .await?;
    Ok((scan.finish(), segments))
}

/// Visit local deltas newest first, stopping at the requested version or context boundary.
/// Each scan honors the same frozen offsets and cancellation signal.
async fn scan_lineage<T: Send + 'static>(
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
    mut state: T,
    mut visit: impl FnMut(&mut T, RolloutItem, &mut usize) -> bool + Send + 'static,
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
                if visit(&mut state, item, count) {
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

async fn scan_model_context_with_source_validation(
    codex_home: &Path,
    lineage: RolloutLineage,
    session_meta: &SessionMetaLine,
) -> ThreadStoreResult<Vec<RolloutItem>> {
    if session_meta.meta.history_base.is_none() && session_meta.meta.forked_from_id.is_none() {
        return scan_model_context_from_lineage(codex_home, lineage, session_meta).await;
    }
    let mut revisions = Vec::new();
    for segment in lineage.segments() {
        let revision = super::history_revision::read(&segment.rollout_path)
            .await
            .ok_or_else(|| ThreadStoreError::Internal {
                message: format!(
                    "cannot verify inherited rollout {}",
                    segment.rollout_path.display()
                ),
            })?;
        revisions.push((segment.rollout_path.clone(), revision));
    }
    let reads = lineage.reads.clone();
    let items = scan_model_context_from_lineage(codex_home, lineage, session_meta).await?;
    #[cfg(test)]
    if let Ok(pause) = TEST_INHERITED_SCAN_PAUSE.try_with(std::sync::Arc::clone) {
        pause.0.notify_one();
        pause.1.notified().await;
    }
    for (path, revision) in revisions {
        if super::history_revision::read(&path).await.as_ref() != Some(&revision) {
            reads.prevent_retry();
            return Err(ThreadStoreError::Internal {
                message: format!("inherited rollout changed while reading {}", path.display()),
            });
        }
    }
    Ok(items)
}

#[cfg(test)]
tokio::task_local! {
    static TEST_INHERITED_SCAN_PAUSE: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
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
        let (lines, _, parse_errors) = codex_rollout::RolloutRecorder::load_rollout_lines_exact(
            segment.rollout_path.as_path(),
        )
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
