//! Reads durable history into bounded batches ending at complete records, each with a checkpoint.

use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::path::PathBuf;

use chrono::DateTime;
use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_app_server_protocol::ThreadHistoryChangeSet;
use codex_app_server_protocol::project_rollout_line;
use codex_protocol::ThreadId;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::RolloutItem;
use sha2::Digest;
use tracing::warn;

use super::LocalThreadStore;
use super::rollout_lineage::AncestorReads;
use super::rollout_lineage::RolloutLineage;
use super::thread_history::ProjectedRolloutLine;
use super::thread_history::RolloutProjectionStep;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

#[path = "thread_history_materialization_pipeline.rs"]
mod pipeline;

const SQLITE_PROJECTION_METRIC: &str = "codex.thread_history.sqlite_projection";
const SQLITE_PROJECTION_ANOMALY_METRIC: &str = "codex.thread_history.sqlite_projection.anomaly";
const BATCH_SOURCE_BYTES: u64 = 1024 * 1024;
const BATCH_STEPS: usize = 256;

/// Do not resume a previous SQLite prefix from a copy changed during this operation.
///
/// Legacy checkpoints do not identify their source bytes. A copy selected on a later invocation
/// cannot be distinguished from the copy that produced an existing checkpoint.
pub(super) async fn ensure_fallback_projection_compatible(
    store: &LocalThreadStore,
    lineage: &RolloutLineage,
) -> ThreadStoreResult<()> {
    if !lineage.has_exclusions() {
        return Ok(());
    }
    for segment in lineage.segments() {
        let Some(_original) = lineage.excluded_copy_for(&segment.rollout_path) else {
            continue;
        };
        if let Some(state) =
            super::thread_history::projection_state(store, segment.rollout_id()).await?
            && (state.next_byte_offset != 0 || state.next_ordinal != 0)
        {
            return Err(ThreadStoreError::Conflict { message: "cannot resume an existing projection from an alternate ancestor without verified prefix equality".to_string() });
        }
    }
    Ok(())
}

struct ProjectionRollout {
    path: PathBuf,
    reads: AncestorReads,
    /// Identity captured before the live writer's durable suffix is read.
    participating_leaf: Option<super::thread_history::ProjectionLeafIdentity>,
}

pub(super) async fn materialize_to_sqlite(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
) -> ThreadStoreResult<()> {
    materialize_to_sqlite_with_reads(store, thread_id, rollout_path, &AncestorReads::default())
        .await
}

/// Project this rollout and identify an unreadable ancestor before committing a batch.
pub(super) async fn materialize_to_sqlite_with_reads(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    reads: &AncestorReads,
) -> ThreadStoreResult<()> {
    materialize_projection(
        store,
        thread_id,
        ProjectionRollout {
            path: rollout_path.to_owned(),
            reads: reads.clone(),
            participating_leaf: None,
        },
        /*flushed_len*/ None,
        /*end*/ None,
    )
    .await
}

pub(super) async fn materialize_durable_suffix(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    flushed_len: Option<u64>,
) -> ThreadStoreResult<()> {
    let participating_leaf = super::thread_history::projection_leaf_identity(rollout_path).await;
    materialize_projection(
        store,
        thread_id,
        ProjectionRollout {
            path: rollout_path.to_owned(),
            reads: AncestorReads::default(),
            participating_leaf,
        },
        flushed_len,
        /*end*/ None,
    )
    .await
}

/// Project an authenticated decoded prefix without consuming a fork ancestor's later records.
pub(super) async fn materialize_prefix_to_sqlite(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    end: HistoryPosition,
) -> ThreadStoreResult<()> {
    materialize_projection(
        store,
        thread_id,
        ProjectionRollout {
            path: rollout_path.to_owned(),
            reads: AncestorReads::default(),
            participating_leaf: None,
        },
        /*flushed_len*/ None,
        Some(end),
    )
    .await
}

async fn materialize_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout: ProjectionRollout,
    flushed_len: Option<u64>,
    end: Option<HistoryPosition>,
) -> ThreadStoreResult<()> {
    if store.state_db.is_none() {
        return Ok(());
    }
    let reads = rollout.reads.clone();
    let before = if reads.has_tracked() {
        Some(super::thread_history::projection_state(store, thread_id).await)
    } else {
        None
    };
    // A later ancestor can fail after this projection has committed. Remember progress even
    // when this call succeeds, so the entire operation cannot retry with another copy.
    let result =
        materialize_to_sqlite_with_state_db(store, thread_id, rollout, flushed_len, end).await;
    if reads.has_tracked() {
        let after = super::thread_history::projection_state(store, thread_id).await;
        let position = |state: Option<super::thread_history::RolloutProjectionState>| {
            state.map(|state| (state.next_byte_offset, state.next_ordinal))
        };
        let before = before.and_then(Result::ok).map(position);
        let after = after.ok().map(position);
        let changed_or_unknown = before.is_none() || after.is_none() || before != after;
        let failed_with_existing_state =
            result.is_err() && before.flatten().is_some_and(|state| state != (0, 0));
        if changed_or_unknown || failed_with_existing_state {
            reads.prevent_retry();
        }
    }
    record_projection_outcome(&result);
    result
}

async fn materialize_to_sqlite_with_state_db(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout: ProjectionRollout,
    flushed_len: Option<u64>,
    end: Option<HistoryPosition>,
) -> ThreadStoreResult<()> {
    let projection_state = super::thread_history::projection_state(store, thread_id).await?;
    let mut start_offset = projection_state
        .as_ref()
        .map_or(0, |state| state.next_byte_offset);
    if start_offset > 0 && Some(start_offset) == flushed_len {
        return Ok(());
    }
    if rollout
        .reads
        .cutoff(&rollout.path)
        .is_some_and(|end| start_offset >= end.end_byte_offset)
    {
        return Ok(());
    }
    if end.is_none()
        && projection_state.is_none()
        && !rollout.reads.tracks(&rollout.path)
        && codex_rollout::existing_rollout_path(&rollout.path)
            .await
            .is_none()
    {
        return Ok(());
    }
    let session_meta = if rollout.reads.tracks(&rollout.path) {
        codex_rollout::read_session_meta_line_exact(&rollout.path).await
    } else {
        codex_rollout::read_session_meta_line(&rollout.path).await
    }
    .map_err(|err| {
        rollout.reads.record_failure(&rollout.path);
        ThreadStoreError::Internal {
            message: format!(
                "failed to read rollout metadata {}: {err}",
                rollout.path.display()
            ),
        }
    })?
    .meta;
    if rollout.participating_leaf.is_none()
        && let Some(entry) = store.live_recorders.lock().await.get(&session_meta.id)
        && entry.recorder.rollout_path() == rollout.path
    {
        entry.check_writer_failure()?;
    }
    if let Some(state) = projection_state.as_ref()
        && !rollout.reads.tracks(&rollout.path)
        && start_offset != 0
        && first_rollout_ordinal(&rollout.path, false).await? == Some(state.next_ordinal)
    {
        // The stable rollout was replaced after its immutable prefix was projected. Recover the
        // physical cursor without changing the lineage ordinal or deleting the existing rows.
        #[cfg(unix)]
        if rollout.participating_leaf.is_none() {
            let path = rollout.path.clone();
            tokio::task::spawn_blocking(move || codex_rollout::sync_rollout_directories(&path))
                .await
                .map_err(|error| thread_store_io_error(io::Error::other(error)))?
                .map_err(thread_store_io_error)?;
        }
        super::thread_history::reset_projection_for_replacement(
            store,
            thread_id,
            state.next_ordinal,
        )
        .await?;
        start_offset = 0;
    }
    let initial_ordinal = match session_meta.history_base {
        Some(base) => base.end_ordinal_exclusive,
        None => first_rollout_ordinal(&rollout.path, rollout.reads.tracks(&rollout.path))
            .await
            .map_err(|err| {
                rollout.reads.record_failure(&rollout.path);
                err
            })?
            .unwrap_or(0),
    };
    if projection_state.is_none()
        && (session_meta.history_base.is_some()
            || super::rollout_lineage::leading_same_thread_reference_ordinal(
                &rollout.path,
                session_meta.id,
            )
            .await?
            .is_some())
    {
        super::thread_history::begin_incomplete_paginated_projection(
            store,
            thread_id,
            initial_ordinal,
        )
        .await?;
    }
    let subagent_history_start_ordinal = session_meta.subagent_history_start_ordinal;
    let expected_ordinal = projection_state
        .as_ref()
        .map_or(initial_ordinal, |state| state.next_ordinal);
    pipeline::read_and_apply(
        store,
        thread_id,
        rollout,
        start_offset,
        expected_ordinal,
        initial_ordinal,
        subagent_history_start_ordinal,
        end,
    )
    .await
}

/// Project legacy-visible history without changing canonical rollout records or their ordinals.
pub(super) async fn materialize_legacy_to_sqlite(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    builder: &mut ThreadHistoryBuilder,
) -> ThreadStoreResult<()> {
    materialize_legacy_to_sqlite_backfill(
        store,
        thread_id,
        rollout_path,
        builder,
        /*complete*/ true,
    )
    .await
}

pub(super) async fn materialize_legacy_to_sqlite_backfill(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    builder: &mut ThreadHistoryBuilder,
    complete: bool,
) -> ThreadStoreResult<()> {
    let result =
        materialize_legacy_to_sqlite_inner(store, thread_id, rollout_path, builder, complete).await;
    if result.is_err() {
        builder.reset();
    }
    result
}

async fn materialize_legacy_to_sqlite_inner(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    builder: &mut ThreadHistoryBuilder,
    complete: bool,
) -> ThreadStoreResult<()> {
    const MAX_PROJECTION_BATCH_RECORDS: usize = 256;
    const MAX_PROJECTION_BATCH_BYTES: u64 = 4 * 1024 * 1024;

    let projection_state = super::thread_history::projection_state(store, thread_id).await?;
    let mut batch_start_offset = projection_state.as_ref().map_or(0, |state| {
        if state.next_byte_offset
            == super::thread_history::INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET.unsigned_abs()
        {
            0
        } else {
            state.next_byte_offset
        }
    });
    let mut next_rollout_ordinal = projection_state
        .as_ref()
        .map_or(0, |state| state.next_ordinal);
    let initial_ordinal = next_rollout_ordinal;
    let mut reader = match open_legacy_projection_reader(rollout_path, batch_start_offset).await {
        Ok(Some(reader)) => reader,
        Ok(None) => return Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && batch_start_offset == 0 => {
            return Ok(());
        }
        Err(err) => return Err(thread_store_io_error(err)),
    };
    let mut next_offset = batch_start_offset;
    let mut projections = Vec::with_capacity(MAX_PROJECTION_BATCH_RECORDS);

    while let Some(line_bytes) = reader.next_line().await.map_err(thread_store_io_error)? {
        let start_byte_offset = next_offset;
        next_offset = next_offset
            .checked_add(u64::try_from(line_bytes.len()).map_err(|_| {
                ThreadStoreError::Internal {
                    message: "legacy rollout line exceeds addressable range".to_string(),
                }
            })?)
            .ok_or_else(|| ThreadStoreError::Internal {
                message: "legacy rollout byte offset overflow".to_string(),
            })?;

        if !line_bytes.iter().all(u8::is_ascii_whitespace) {
            match codex_rollout::RolloutRecorder::parse_rollout_line_bytes(&line_bytes) {
                Ok(Some(line)) => {
                    let created_at_ms = DateTime::parse_from_rfc3339(line.timestamp.as_str())
                        .map(|timestamp| timestamp.timestamp_millis())
                        .map_err(thread_history_error)?;
                    let is_physical_rollout_record =
                        matches!(&line.item, RolloutItem::SessionMeta(_))
                            && next_rollout_ordinal != 0
                            || matches!(&line.item, RolloutItem::RolloutReference(_));
                    let changes = if !is_physical_rollout_record
                        && let Some(item) = codex_rollout::persisted_rollout_item(
                            &line.item,
                            ThreadHistoryMode::Legacy,
                        ) {
                        builder.handle_rollout_item_with_changes(item.as_ref())
                    } else {
                        ThreadHistoryChangeSet::default()
                    };
                    projections.push(RolloutProjectionStep::Line(Box::new(
                        ProjectedRolloutLine {
                            verifiable: false,
                            ordinal: next_rollout_ordinal,
                            start_byte_offset,
                            end_byte_offset: next_offset,
                            fallback_created_at_ms: Some(created_at_ms),
                            changes,
                            realtime_item: line
                                .item
                                .realtime_item()
                                .map(std::borrow::Cow::into_owned),
                        },
                    )));
                    next_rollout_ordinal =
                        next_rollout_ordinal.checked_add(1).ok_or_else(|| {
                            ThreadStoreError::Internal {
                                message: "legacy rollout projection ordinal overflow".to_string(),
                            }
                        })?;
                }
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        "skipping rejected legacy rollout line while projecting {rollout_path:?}: {err}"
                    );
                }
            }
        }

        if projections.len() >= MAX_PROJECTION_BATCH_RECORDS
            || next_offset - batch_start_offset >= MAX_PROJECTION_BATCH_BYTES
        {
            let batch = std::mem::replace(
                &mut projections,
                Vec::with_capacity(MAX_PROJECTION_BATCH_RECORDS),
            );
            super::thread_history::apply_legacy_projection(
                store,
                thread_id,
                rollout_path,
                batch_start_offset,
                next_offset,
                initial_ordinal,
                batch,
                /*complete*/ false,
            )
            .await?;
            batch_start_offset = next_offset;
        }
    }

    if next_offset != batch_start_offset || complete {
        super::thread_history::apply_legacy_projection(
            store,
            thread_id,
            rollout_path,
            batch_start_offset,
            next_offset,
            initial_ordinal,
            projections,
            complete,
        )
        .await?;
    }

    Ok(())
}

async fn first_rollout_ordinal(rollout_path: &Path, exact: bool) -> ThreadStoreResult<Option<u64>> {
    let mut reader = if exact {
        codex_rollout::open_rollout_line_reader_exact(rollout_path).await
    } else {
        codex_rollout::open_rollout_line_reader(rollout_path).await
    }
    .map_err(thread_store_io_error)?;
    while let Some(line) = reader.next_line().await.map_err(thread_store_io_error)? {
        if line.trim().is_empty() {
            continue;
        }
        return codex_rollout::rollout_ordinal_from_slice(line.as_bytes())
            .map_err(thread_history_error);
    }
    Ok(None)
}

/// Read and project the complete durable prefix in one blocking task.
fn read_projection_batches(
    rollout: &ProjectionRollout,
    start_offset: u64,
    expected_ordinal: u64,
    thread_id: ThreadId,
    subagent_history_start_ordinal: Option<u64>,
    end: Option<HistoryPosition>,
    is_cancelled: impl Fn() -> bool,
    mut emit: impl FnMut(Vec<RolloutProjectionStep>, u64, Option<[u8; 32]>) -> ThreadStoreResult<()>,
) -> ThreadStoreResult<()> {
    let rollout_path = &rollout.path;
    let mut file = match rollout.reads.open(rollout_path, &is_cancelled) {
        Ok(file) => file,
        Err(err)
            if err.kind() == std::io::ErrorKind::NotFound
                && start_offset == 0
                && !rollout.reads.tracks(rollout_path)
                && end.is_none() =>
        {
            return Ok(());
        }
        Err(err) => return Err(thread_store_io_error(err)),
    };
    let file_len = file.seek(SeekFrom::End(0)).map_err(thread_store_io_error)?;
    let tracked_end = rollout.reads.cutoff(rollout_path);
    if tracked_end.is_some() && end.is_some() && tracked_end != end {
        return Err(thread_history_error(
            "conflicting tracked and requested rollout boundaries".to_string(),
        ));
    }
    let file_end_offset = end
        .or(tracked_end)
        .map_or(file_len, |end| end.end_byte_offset);
    if file_end_offset > file_len {
        rollout.reads.record_failure(rollout_path);
        return Err(thread_history_error(format!(
            "rollout {} ends at byte {file_len}, before selected byte {file_end_offset}",
            rollout_path.display()
        )));
    }
    let byte_count = file_end_offset.checked_sub(start_offset).ok_or_else(|| {
        rollout.reads.record_failure(rollout_path);
        ThreadStoreError::Internal {
            message: format!(
                "durable rollout shrank before projection: {}",
                rollout_path.display()
            ),
        }
    })?;
    // Recovery may observe complete cache pages left by an interrupted writer.
    // Freeze EOF first, then sync the same inode before committing any of those
    // records. Live batches have already crossed the recorder's disk barrier.
    #[cfg(unix)]
    if byte_count > 0 && rollout.participating_leaf.is_none() {
        if !rollout_path.extension().is_some_and(|ext| ext == "zst") {
            file.as_ref().sync_data().map_err(thread_store_io_error)?;
        }
        if start_offset == 0 {
            codex_rollout::sync_rollout_directories(rollout_path).map_err(thread_store_io_error)?;
        }
    }
    // An older projector could checkpoint the separator without the successor.
    // Starting there must not create apparent coverage of an unverified gap.
    if start_offset >= 2 && byte_count != 0 {
        file.seek(SeekFrom::Start(start_offset - 2))
            .map_err(thread_store_io_error)?;
        let mut preceding = [0; 2];
        file.read_exact(&mut preceding)
            .map_err(thread_store_io_error)?;
        if preceding[1] != b'\n'
            || (preceding[0] == 0 && !(start_offset - 1).is_multiple_of(ZERO_PADDING_ALIGNMENT))
        {
            return Err(thread_history_error(format!(
                "unverified record boundary at JSONL byte {start_offset}; preserve rollout {thread_id}"
            )));
        }
    } else {
        file.seek(SeekFrom::Start(start_offset))
            .map_err(thread_store_io_error)?;
    }
    // Freeze this pass at the captured end, without retaining the entire durable suffix.
    let mut reader = BufReader::new(file.take(byte_count));
    let mut line_bytes = Vec::new();
    // Only project the newline-terminated prefix; leave a trailing partial record for the next
    // pass.
    let mut next_ordinal = expected_ordinal;
    let mut next_offset = start_offset;
    let mut line_start_offset = start_offset;
    let mut batch_start_offset = start_offset;
    let mut batch = Vec::new();
    let mut batch_digest = rollout
        .participating_leaf
        .as_ref()
        .map(|_| sha2::Sha256::new());
    loop {
        if is_cancelled() {
            return Err(thread_store_io_error(std::io::Error::other(
                "rollout read cancelled",
            )));
        }
        // Flush only between complete records: an ordinal gap and its following line must
        // share a checkpoint. Byte-only progress from skipped records also bounds batches.
        if next_offset - batch_start_offset >= BATCH_SOURCE_BYTES || batch.len() >= BATCH_STEPS {
            emit(
                std::mem::take(&mut batch),
                next_offset,
                batch_digest
                    .as_mut()
                    .map(|digest| digest.finalize_reset().into()),
            )?;
            batch_start_offset = next_offset;
        }
        line_bytes.clear();
        if reader
            .read_until(b'\n', &mut line_bytes)
            .map_err(thread_store_io_error)?
            == 0
        {
            break;
        }
        if !line_bytes.ends_with(b"\n") {
            break;
        }
        if let Some(digest) = &mut batch_digest {
            digest.update(&line_bytes);
        }
        let line_end_offset = line_start_offset
            .checked_add(u64::try_from(line_bytes.len()).map_err(|_| {
                ThreadStoreError::Internal {
                    message: "durable rollout byte offset overflow".to_string(),
                }
            })?)
            .ok_or_else(|| ThreadStoreError::Internal {
                message: "durable rollout byte offset overflow".to_string(),
            })?;
        if line_bytes.iter().all(u8::is_ascii_whitespace) {
            next_offset = line_end_offset;
            line_start_offset = line_end_offset;
            continue;
        }
        let value = match serde_json::from_slice::<serde_json::Value>(&line_bytes) {
            Ok(value) => value,
            Err(err) => {
                // The reader uses preexisting projection coverage to corroborate
                // unaligned gaps. Never manufacture that coverage by skipping one.
                let body = &line_bytes[..line_bytes.len() - 1];
                if body.contains(&0) && !aligned_zero_padding(body, line_end_offset - 1) {
                    return Err(thread_history_error(format!(
                        "unverified zero bytes at JSONL byte {line_start_offset}; preserve rollout {thread_id}"
                    )));
                }
                warn!(
                    thread_id = %thread_id,
                    rollout_path = %rollout_path.display(),
                    line_start_byte_offset = line_start_offset,
                    line_end_byte_offset = line_end_offset,
                    expected_ordinal = next_ordinal,
                    error = %err,
                    "skipping malformed rollout line during projection"
                );
                record_projection_anomaly(ProjectionAnomaly::MalformedJson);
                next_offset = line_end_offset;
                line_start_offset = line_end_offset;
                continue;
            }
        };
        let raw_ordinal = value.get("ordinal").and_then(serde_json::Value::as_u64);
        let line = match codex_rollout::RolloutRecorder::parse_rollout_line_value(value) {
            Ok(Some(line)) => line,
            Ok(None) => {
                next_offset = line_end_offset;
                line_start_offset = line_end_offset;
                continue;
            }
            Err(err) => {
                warn!(
                    thread_id = %thread_id,
                    rollout_path = %rollout_path.display(),
                    line_start_byte_offset = line_start_offset,
                    line_end_byte_offset = line_end_offset,
                    expected_ordinal = next_ordinal,
                    line_ordinal = ?raw_ordinal,
                    error = %err,
                    "skipping unknown rollout line during projection"
                );
                record_projection_anomaly(ProjectionAnomaly::UnknownLine);
                // Unknown records only advance the byte checkpoint. A writer that could not
                // decode this line may have reused its ordinal, so let the next decoded line
                // resolve reuse versus a gap.
                next_offset = line_end_offset;
                line_start_offset = line_end_offset;
                continue;
            }
        };
        let ordinal = match line.ordinal {
            Some(ordinal) => ordinal,
            None => {
                warn!(
                    thread_id = %thread_id,
                    rollout_path = %rollout_path.display(),
                    line_start_byte_offset = line_start_offset,
                    line_end_byte_offset = line_end_offset,
                    expected_ordinal = next_ordinal,
                    "skipping paginated rollout line without an ordinal"
                );
                record_projection_anomaly(ProjectionAnomaly::MissingOrdinal);
                next_offset = line_end_offset;
                line_start_offset = line_end_offset;
                continue;
            }
        };
        if start_offset != 0 && line_start_offset == start_offset && ordinal != expected_ordinal {
            // Normal projection tolerates missing or repeated ordinals. At a
            // checkpoint after a hole that would erase evidence of a conflict.
            // Inspect the same open file only on this anomalous first record.
            let source = reader.get_mut().get_mut();
            let resume = source.stream_position().map_err(thread_store_io_error)?;
            source.rewind().map_err(thread_store_io_error)?;
            let mut prefix = source.take(start_offset);
            let mut chunk = [0; 8192];
            while prefix.limit() != 0 {
                if is_cancelled() {
                    return Err(thread_history_error("rollout read cancelled"));
                }
                let n = prefix.read(&mut chunk).map_err(thread_store_io_error)?;
                if n == 0 || chunk[..n].contains(&0) {
                    return Err(thread_history_error(format!(
                        "checkpoint ordinal {expected_ordinal} conflicts with ordinal {ordinal} at JSONL byte {start_offset} after a damaged prefix; preserve rollout {thread_id}"
                    )));
                }
            }
            prefix
                .into_inner()
                .seek(SeekFrom::Start(resume))
                .map_err(thread_store_io_error)?;
        }
        if ordinal < next_ordinal {
            warn!(
                thread_id = %thread_id,
                rollout_path = %rollout_path.display(),
                line_start_byte_offset = line_start_offset,
                line_end_byte_offset = line_end_offset,
                expected_ordinal = next_ordinal,
                line_ordinal = ordinal,
                "skipping duplicate or regressed rollout ordinal during projection"
            );
            record_projection_anomaly(ProjectionAnomaly::DuplicateOrRegressedOrdinal);
            next_offset = line_end_offset;
            line_start_offset = line_end_offset;
            continue;
        }
        let is_inherited_subagent_history =
            subagent_history_start_ordinal.is_some_and(|start| ordinal < start);
        let changes = if is_inherited_subagent_history {
            ThreadHistoryChangeSet::default()
        } else {
            // Older files can claim Paginated while retaining legacy-only presentation events.
            // The stateless projector ignores those events; blessing its checkpoint would hide
            // their history, even if canonical ItemCompleted records were appended afterward.
            if codex_rollout::persisted_rollout_item(&line.item, ThreadHistoryMode::Legacy)
                .is_some()
                && codex_rollout::persisted_rollout_item(&line.item, ThreadHistoryMode::Paginated)
                    .is_none()
            {
                return Err(ThreadStoreError::Unsupported {
                    operation: "materialize_paginated_legacy_event",
                });
            }
            project_rollout_line(&line)
        };
        let realtime_item = if is_inherited_subagent_history {
            None
        } else {
            line.item.realtime_item().map(std::borrow::Cow::into_owned)
        };
        let fallback_created_at_ms = if changes
            .changed_items
            .iter()
            .any(|change| change.item.started_at_ms.is_none())
            || realtime_item.is_some()
        {
            match DateTime::parse_from_rfc3339(line.timestamp.as_str()) {
                Ok(timestamp) => Some(timestamp.timestamp_millis()),
                Err(err) => {
                    warn!(
                        thread_id = %thread_id,
                        rollout_path = %rollout_path.display(),
                        line_start_byte_offset = line_start_offset,
                        line_end_byte_offset = line_end_offset,
                        expected_ordinal = next_ordinal,
                        line_ordinal = ordinal,
                        error = %err,
                        "skipping rollout line with invalid timestamp during projection"
                    );
                    record_projection_anomaly(ProjectionAnomaly::InvalidTimestamp);
                    let end_ordinal_exclusive =
                        ordinal
                            .checked_add(1)
                            .ok_or_else(|| ThreadStoreError::Internal {
                                message: "rollout ordinal exceeds SQLite integer range".to_string(),
                            })?;
                    batch.push(RolloutProjectionStep::SkippedOrdinalRange {
                        start_ordinal: next_ordinal,
                        end_ordinal_exclusive,
                    });
                    next_ordinal = end_ordinal_exclusive;
                    next_offset = line_end_offset;
                    line_start_offset = line_end_offset;
                    continue;
                }
            }
        } else {
            None
        };
        if ordinal > next_ordinal {
            warn!(
                thread_id = %thread_id,
                rollout_path = %rollout_path.display(),
                line_start_byte_offset = line_start_offset,
                line_end_byte_offset = line_end_offset,
                expected_ordinal = next_ordinal,
                line_ordinal = ordinal,
                skipped_ordinal_start = next_ordinal,
                skipped_ordinal_end_exclusive = ordinal,
                "skipping missing rollout ordinal range during projection"
            );
            record_projection_anomaly(ProjectionAnomaly::ForwardOrdinalGap);
            batch.push(RolloutProjectionStep::SkippedOrdinalRange {
                start_ordinal: next_ordinal,
                end_ordinal_exclusive: ordinal,
            });
        }
        let next_line_ordinal =
            ordinal
                .checked_add(1)
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: "rollout ordinal exceeds SQLite integer range".to_string(),
                })?;
        batch.push(RolloutProjectionStep::Line(Box::new(
            ProjectedRolloutLine {
                ordinal,
                start_byte_offset: line_start_offset,
                end_byte_offset: line_end_offset,
                verifiable: !is_inherited_subagent_history
                    && !matches!(line.item.event_msg(), Some(EventMsg::ThreadRolledBack(_))),
                fallback_created_at_ms,
                changes,
                realtime_item,
            },
        )));
        next_ordinal = next_line_ordinal;
        next_offset = line_end_offset;
        line_start_offset = line_end_offset;
    }
    if reader.get_ref().limit() != 0 {
        return Err(thread_store_io_error(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "durable rollout shrank during projection",
        )));
    }
    if let Some(end) = end
        && (next_offset != end.end_byte_offset || next_ordinal != end.end_ordinal_exclusive)
    {
        return Err(thread_history_error(format!(
            "rollout {} projected through byte {next_offset}, ordinal {next_ordinal}; expected byte {}, ordinal {}",
            rollout_path.display(),
            end.end_byte_offset,
            end.end_ordinal_exclusive
        )));
    }
    if next_offset != batch_start_offset {
        emit(
            batch,
            next_offset,
            batch_digest.map(|digest| digest.finalize().into()),
        )?;
    }
    Ok(())
}

/// Rejected records and ordinal gaps observed while projecting persisted history.
#[derive(Clone, Copy)]
enum ProjectionAnomaly {
    MalformedJson,
    UnknownLine,
    MissingOrdinal,
    DuplicateOrRegressedOrdinal,
    ForwardOrdinalGap,
    InvalidTimestamp,
}

impl ProjectionAnomaly {
    fn tag(self) -> &'static str {
        match self {
            Self::MalformedJson => "malformed_json",
            Self::UnknownLine => "unknown_line",
            Self::MissingOrdinal => "missing_ordinal",
            Self::DuplicateOrRegressedOrdinal => "duplicate_or_regressed_ordinal",
            Self::ForwardOrdinalGap => "forward_ordinal_gap",
            Self::InvalidTimestamp => "invalid_timestamp",
        }
    }
}

fn record_projection_outcome(result: &ThreadStoreResult<()>) {
    let Some(metrics) = codex_otel::global() else {
        return;
    };
    let outcome = if result.is_ok() { "success" } else { "error" };
    let _ = metrics.counter(
        SQLITE_PROJECTION_METRIC,
        /*inc*/ 1,
        &[("outcome", outcome)],
    );
}

fn record_projection_anomaly(anomaly: ProjectionAnomaly) {
    let Some(metrics) = codex_otel::global() else {
        return;
    };
    let _ = metrics.counter(
        SQLITE_PROJECTION_ANOMALY_METRIC,
        /*inc*/ 1,
        &[("kind", anomaly.tag())],
    );
}

const ZERO_PADDING_ALIGNMENT: u64 = 4096;

pub(super) fn aligned_zero_padding(body: &[u8], newline: u64) -> bool {
    !body.is_empty()
        && body.len() < ZERO_PADDING_ALIGNMENT as usize
        && newline.is_multiple_of(ZERO_PADDING_ALIGNMENT)
        && body.iter().all(|byte| *byte == 0)
}

fn thread_history_error(err: impl std::fmt::Display) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to project thread history: {err}"),
    }
}

pub(super) struct LegacyProjectionReader {
    batches: tokio::sync::mpsc::Receiver<Vec<Vec<u8>>>,
    pending_lines: std::vec::IntoIter<Vec<u8>>,
    worker: Option<tokio::task::JoinHandle<io::Result<()>>>,
    _keep_running: tokio::sync::oneshot::Receiver<()>,
}

impl LegacyProjectionReader {
    pub(super) async fn next_line(&mut self) -> io::Result<Option<Vec<u8>>> {
        loop {
            if let Some(line) = self.pending_lines.next() {
                return Ok(Some(line));
            }
            match self.batches.recv().await {
                Some(lines) => self.pending_lines = lines.into_iter(),
                None => {
                    // A closed channel is not proof of a complete read: join before allowing
                    // the consumer to publish projection-complete metadata.
                    if let Some(worker) = self.worker.take() {
                        worker.await.map_err(io::Error::other)??;
                    }
                    return Ok(None);
                }
            }
        }
    }
}

pub(super) async fn open_legacy_projection_reader(
    path: &Path,
    start_offset: u64,
) -> io::Result<Option<LegacyProjectionReader>> {
    let path = path.to_path_buf();
    let (sender, batches) = tokio::sync::mpsc::channel(2);
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let (ready, opened) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || -> io::Result<()> {
        let is_cancelled = || stop.is_closed();
        let mut file = codex_rollout::open_rollout_seekable_reader(&path, &is_cancelled)?;
        let end_offset = file.seek(SeekFrom::End(0))?;
        let byte_count = end_offset
            .checked_sub(start_offset)
            .ok_or_else(|| io::Error::other("durable rollout shrank before legacy projection"))?;
        file.seek(SeekFrom::Start(start_offset))?;
        ready
            .send(byte_count)
            .map_err(|_| io::Error::other("legacy projection consumer stopped"))?;
        let mut reader = BufReader::new(file.take(byte_count));
        let mut batch = Vec::new();
        let mut batch_bytes = 0_u64;
        loop {
            if is_cancelled() {
                return Err(io::Error::other("rollout read cancelled"));
            }
            if batch_bytes >= BATCH_SOURCE_BYTES || batch.len() >= BATCH_STEPS {
                sender
                    .blocking_send(std::mem::take(&mut batch))
                    .map_err(|_| io::Error::other("legacy projection consumer stopped"))?;
                batch_bytes = 0;
            }
            let mut line_bytes = Vec::new();
            if reader.read_until(b'\n', &mut line_bytes)? == 0 || !line_bytes.ends_with(b"\n") {
                break;
            }
            batch_bytes = batch_bytes.saturating_add(line_bytes.len() as u64);
            batch.push(line_bytes);
        }
        if reader.get_ref().limit() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "durable rollout shrank during legacy projection",
            ));
        }
        if !batch.is_empty() {
            sender
                .blocking_send(batch)
                .map_err(|_| io::Error::other("legacy projection consumer stopped"))?;
        }
        Ok(())
    });
    let byte_count = match opened.await {
        Ok(byte_count) => byte_count,
        Err(_) => {
            worker.await.map_err(io::Error::other)??;
            return Err(io::Error::other(
                "legacy projection reader stopped before initialization",
            ));
        }
    };
    if byte_count == 0 {
        worker.await.map_err(io::Error::other)??;
        return Ok(None);
    }
    Ok(Some(LegacyProjectionReader {
        batches,
        pending_lines: Vec::new().into_iter(),
        worker: Some(worker),
        _keep_running: keep_running,
    }))
}

fn thread_store_io_error(err: std::io::Error) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: err.to_string(),
    }
}

#[cfg(test)]
#[path = "thread_history_materialization_tests.rs"]
mod tests;
