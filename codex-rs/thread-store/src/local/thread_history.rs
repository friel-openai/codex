use std::path::Path;
use std::sync::atomic::Ordering;

use codex_app_server_protocol::ThreadHistoryChangeSet;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::TurnItemsView;
use codex_app_server_protocol::TurnStatus;
use codex_protocol::ThreadId;
use codex_protocol::models::MessagePhase;
use codex_protocol::realtime::RealtimeItem;
use codex_state::SqlitePoolWriteExt;

use super::LocalThreadStore;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

mod bulk_projection;
mod images;
mod projection_certificate;
mod read;
mod realtime;
mod realtime_stream;
mod search;
mod segment_paging;
mod turn_lookup;
pub(super) mod turn_sources;
mod uncertified_items;
mod uncertified_root_head;

pub(super) use bulk_projection::BulkProjection;
pub use images::ImageHydration;
pub(super) use projection_certificate::FileIdentity as ProjectionLeafIdentity;
pub(super) use projection_certificate::ProjectionCertificate;
pub(super) use projection_certificate::certificate_is_current;
pub(super) use projection_certificate::certificate_is_current_for_single_owner;
pub(super) use projection_certificate::leaf_identity as projection_leaf_identity;

pub(super) use read::fork_pages;
pub(super) use read::has_complete_root_projection_for_resolved;
pub(super) use read::has_complete_segmented_legacy_projection;
pub(super) use read::indexed_same_thread_lineage;
pub(super) use read::list_existing_segmented_legacy_turns;
pub(super) use read::list_items;
pub(super) use read::list_segmented_legacy_items;
pub(super) use read::list_segmented_legacy_turns;
pub(super) use read::list_turns;
pub(super) use read::list_turns_with_options;
pub(super) use read::read_history_head;
pub(super) use read::try_list_source_backed_turns;
pub(super) use read::try_source_backed_full_turn_items;
pub(super) use read::try_source_resume_backwards_cursors;
pub(super) use read::validate_thread_for_paginated_reads;
pub(super) use realtime::list_timeline;
pub(super) use realtime_stream::has_canonical_realtime_session;
pub(super) use realtime_stream::list_realtime;
pub(super) use realtime_stream::load_realtime_session;
pub(super) use realtime_stream::load_realtime_session_head;
pub(super) use search::search_thread_occurrences;
pub(super) use turn_lookup::find_projected_turn;
pub(super) use turn_lookup::find_source_turn;
pub(super) use turn_lookup::find_visible_turn;
pub(super) use turn_lookup::first_message_preview;
pub(super) use uncertified_items::OverflowHistory;
pub(super) use uncertified_items::PreparedNativeLineageScan;
pub(super) use uncertified_items::UncertifiedItemScan;
pub(super) use uncertified_items::VerifiedCutoffs;
pub(super) use uncertified_items::has_current_cached_native_lineage;
pub(super) use uncertified_items::native_replay_lineage;
pub(super) use uncertified_items::prepare_native_lineage_scan;
pub(super) use uncertified_items::prepared_native_lineage_is_current;
pub(super) use uncertified_items::publish_native_lineage_scan;
pub(super) use uncertified_items::try_list_uncertified_turn_items;
pub(super) use uncertified_items::verify_active_rollout_padding;
pub(super) use uncertified_items::verify_overflow_before_resume;
pub(super) use uncertified_root_head::read_deferred_compacted_head;

/// Request-scoped counters for source opens and migration decisions in history tests.
#[cfg(test)]
pub(in crate::local) mod test_observation {
    use std::collections::HashMap;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::LazyLock;
    use std::sync::Mutex;

    use codex_protocol::ThreadId;

    #[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
    pub(in crate::local) struct Stages {
        pub inspections: usize,
        pub projection_resolutions: usize,
    }

    static OPENS: LazyLock<Mutex<HashMap<PathBuf, usize>>> = LazyLock::new(Default::default);
    static STAGES: LazyLock<Mutex<HashMap<ThreadId, Stages>>> = LazyLock::new(Default::default);

    pub(in crate::local) fn watch(id: ThreadId, paths: &[PathBuf]) {
        STAGES.lock().unwrap().insert(id, Stages::default());
        let mut opens = OPENS.lock().unwrap();
        for path in paths {
            opens.insert(path.clone(), 0);
        }
    }

    pub(in crate::local) fn opened(path: &Path) {
        if let Some(count) = OPENS.lock().unwrap().get_mut(path) {
            *count += 1;
        }
    }

    pub(in crate::local) fn inspected(id: ThreadId) {
        if let Some(stages) = STAGES.lock().unwrap().get_mut(&id) {
            stages.inspections += 1;
        }
    }

    pub(in crate::local) fn resolved_projection(id: ThreadId) {
        if let Some(stages) = STAGES.lock().unwrap().get_mut(&id) {
            stages.projection_resolutions += 1;
        }
    }

    pub(in crate::local) fn take(id: ThreadId, paths: &[PathBuf]) -> (Stages, Vec<usize>) {
        let stages = STAGES.lock().unwrap().remove(&id).unwrap();
        let mut opens = OPENS.lock().unwrap();
        let counts = paths
            .iter()
            .map(|path| opens.remove(path).unwrap())
            .collect();
        (stages, counts)
    }
}

#[cfg(test)]
static LEAF_TRANSACTION_TIMINGS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<std::time::Duration>>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn start_leaf_transaction_timings(thread_id: ThreadId) {
    LEAF_TRANSACTION_TIMINGS
        .lock()
        .unwrap()
        .insert(thread_id.to_string(), Vec::new());
}

#[cfg(test)]
fn take_leaf_transaction_timings(thread_id: ThreadId) -> Vec<std::time::Duration> {
    LEAF_TRANSACTION_TIMINGS
        .lock()
        .unwrap()
        .remove(&thread_id.to_string())
        .unwrap()
}

#[derive(Clone, Copy, Default)]
pub(super) struct TurnReadOptions<'a> {
    pub include_sources: bool,
    pub images: ImageHydration,
    pub turn_id: Option<&'a str>,
}

/// A valid complete rollout line with its absolute byte span in durable JSONL.
///
/// `start_byte_offset..end_byte_offset` includes the terminating newline.
#[derive(Clone)]
pub(super) struct ProjectedRolloutLine {
    pub ordinal: u64,
    pub start_byte_offset: u64,
    pub end_byte_offset: u64,
    pub verifiable: bool,
    pub fallback_created_at_ms: Option<i64>,
    pub changes: ThreadHistoryChangeSet,
    pub realtime_item: Option<RealtimeItem>,
}

/// One ordered update to apply while advancing a rollout projection checkpoint.
///
/// Skipped ordinal ranges keep the byte and ordinal checkpoints describing the same durable
/// prefix even when a complete rollout line cannot be projected.
#[derive(Clone)]
pub(super) enum RolloutProjectionStep {
    Line(Box<ProjectedRolloutLine>),
    SkippedOrdinalRange {
        start_ordinal: u64,
        end_ordinal_exclusive: u64,
    },
}

pub(super) struct RolloutProjectionState {
    pub next_byte_offset: u64,
    pub next_ordinal: u64,
    /// Whether this projection includes every selected same-thread predecessor.
    pub lineage_complete: bool,
}

/// An existing SQLite offset reserved until every legacy predecessor has been indexed.
///
/// A crash during a predecessor transaction must not make an incomplete projection appear current
/// merely because that predecessor has the same byte length as the active rollout.
pub(super) const INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET: i64 = i64::MAX;

/// Installs guards that invalidate a published projection when rows change outside its writer.
///
/// Projection writers update the rows and checkpoint in one transaction, so their final
/// checkpoint restores the intended completeness marker. An out-of-band row mutation has no
/// matching checkpoint update and leaves the reversible negative marker for canonical fallback
/// and rebuild. The triggers live in the rebuildable history database rather than a numbered
/// state migration.
/// A stock writer can overwrite invalidation with its own positive checkpoint after adoption;
/// these guards do not identify writers sharing the database.
pub(super) async fn ensure_projection_integrity_triggers(
    pool: &sqlx::SqlitePool,
) -> ThreadStoreResult<()> {
    let mut transaction = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(thread_history_error)?;
    let installed_guards = sqlx::query_scalar::<_, i64>(
        r#"
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'trigger' AND name IN (
    'frodex_thread_turns_projection_insert',
    'frodex_thread_turns_projection_update',
    'frodex_thread_turns_projection_delete',
    'frodex_thread_items_projection_insert',
    'frodex_thread_items_projection_update',
    'frodex_thread_items_projection_delete'
)
        "#,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if installed_guards != 6 {
        // Stock .156 checkpoints cover only the active rollout, even with history_base. Adopt
        // them as incomplete before installing the guards; existing Frodex projections retain
        // their completeness and avoid a lineage rescan. This marker identifies adoption, not
        // the implementation of a later writer sharing the database.
        sqlx::query(
            r#"
UPDATE thread_history_projection_state
SET next_rollout_byte_offset = -1 - next_rollout_byte_offset
WHERE next_rollout_byte_offset >= 0
  AND next_rollout_byte_offset < 9223372036854775807
            "#,
        )
        .execute(&mut *transaction)
        .await
        .map_err(thread_history_error)?;
    }
    let publication_trigger_exists = sqlx::query_scalar::<_, i64>(
        r#"
SELECT EXISTS (
    SELECT 1 FROM sqlite_schema
    WHERE type = 'trigger'
      AND name = 'frodex_thread_history_projection_publish_realtime'
)
        "#,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if publication_trigger_exists == 0 {
        let orphan_realtime_rows_exist = sqlx::query_scalar::<_, i64>(
            r#"
SELECT EXISTS (
    SELECT 1
    FROM thread_realtime_items AS realtime
    LEFT JOIN thread_history_projection_state AS projection
        ON projection.thread_id = realtime.thread_id
    WHERE projection.thread_id IS NULL
)
            "#,
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(thread_history_error)?;
        if orphan_realtime_rows_exist != 0 {
            // Older publication moved the checkpoint but left realtime rows under a random
            // staging ID. Their root IDs cannot be recovered after successful guard cleanup.
            // Invalidate complete checkpoints once, preserving their offsets for canonical
            // fallback and rebuild. The publication trigger records this upgrade atomically.
            sqlx::query(
                r#"
UPDATE thread_history_projection_state
SET next_rollout_byte_offset = -1 - next_rollout_byte_offset
WHERE next_rollout_byte_offset >= 0
  AND next_rollout_byte_offset < 9223372036854775807
                "#,
            )
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_error)?;
        }
    }
    for statement in [
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_turns_projection_insert
AFTER INSERT ON thread_turns
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_turns_projection_update
AFTER UPDATE ON thread_turns
WHEN OLD.thread_id = NEW.thread_id
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_turns_projection_delete
AFTER DELETE ON thread_turns
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = OLD.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_items_projection_insert
AFTER INSERT ON thread_items
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_items_projection_update
AFTER UPDATE ON thread_items
WHEN OLD.thread_id = NEW.thread_id
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_items_projection_delete
AFTER DELETE ON thread_items
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = OLD.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_realtime_items_projection_insert
AFTER INSERT ON thread_realtime_items
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_realtime_items_projection_update
AFTER UPDATE ON thread_realtime_items
WHEN OLD.thread_id = NEW.thread_id
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = NEW.thread_id;
END
        "#,
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_realtime_items_projection_delete
AFTER DELETE ON thread_realtime_items
BEGIN
    UPDATE thread_history_projection_state
    SET next_rollout_byte_offset = CASE
        WHEN next_rollout_byte_offset >= 0
             AND next_rollout_byte_offset < 9223372036854775807
            THEN -1 - next_rollout_byte_offset
        ELSE next_rollout_byte_offset
    END
    WHERE thread_id = OLD.thread_id;
END
        "#,
        // Older publishers move the staging checkpoint last. Moving its realtime rows here
        // keeps those publishers correct; publishers that move realtime explicitly leave none.
        r#"
CREATE TRIGGER IF NOT EXISTS frodex_thread_history_projection_publish_realtime
AFTER UPDATE OF thread_id ON thread_history_projection_state
WHEN OLD.thread_id != NEW.thread_id
BEGIN
    UPDATE thread_realtime_items
    SET thread_id = NEW.thread_id
    WHERE thread_id = OLD.thread_id;
END
        "#,
    ] {
        sqlx::query(statement)
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_error)?;
    }
    projection_certificate::install_tables_and_triggers(&mut transaction).await?;
    transaction.commit().await.map_err(thread_history_error)
}

pub(super) async fn projection_state(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<RolloutProjectionState>> {
    if store.state_db.is_none() {
        return Ok(None);
    }
    let db_path = store.config.sqlite.thread_history_db_path();
    if !tokio::fs::try_exists(db_path.as_path())
        .await
        .map_err(thread_history_error)?
    {
        return Ok(None);
    }

    let pool = store.thread_history_db().await?;
    let state = sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT next_rollout_byte_offset, next_rollout_ordinal
FROM thread_history_projection_state
WHERE thread_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_optional(pool)
    .await
    .map_err(thread_history_error)?;
    state
        .map(|(next_byte_offset, next_ordinal)| {
            let (next_byte_offset, lineage_complete) =
                decode_paginated_projection_offset(next_byte_offset)?;
            Ok(RolloutProjectionState {
                next_byte_offset,
                next_ordinal: u64::try_from(next_ordinal).map_err(|_| {
                    ThreadStoreError::Internal {
                        message: format!(
                            "thread history projection for {thread_id} has a negative ordinal"
                        ),
                    }
                })?,
                lineage_complete,
            })
        })
        .transpose()
}

/// Marks a new active-only projection incomplete before any of its rows become visible.
pub(super) async fn begin_incomplete_paginated_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    initial_ordinal: u64,
) -> ThreadStoreResult<()> {
    let pool = store.thread_history_db().await?;
    sqlx::query(
        r#"
INSERT INTO thread_history_projection_state (
    thread_id,
    next_rollout_byte_offset,
    next_rollout_ordinal
) VALUES (?, -1, ?)
ON CONFLICT(thread_id) DO NOTHING
        "#,
    )
    .bind(thread_id.to_string())
    .bind(sqlite_integer(initial_ordinal, "rollout ordinal")?)
    .execute(pool)
    .await
    .map_err(thread_history_error)?;
    Ok(())
}

pub(super) async fn reset_projection_for_replacement(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    next_rollout_ordinal: u64,
) -> ThreadStoreResult<()> {
    reset_projection_for_replacement_inner(store, thread_id, next_rollout_ordinal, None).await
}

pub(super) async fn reset_projection_for_native_rotation(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    root_path: &std::path::Path,
    previous_identity: &ProjectionLeafIdentity,
    previous_file: &tokio::fs::File,
    frozen_path: &std::path::Path,
    boundary: codex_protocol::protocol::HistoryPosition,
) -> ThreadStoreResult<()> {
    reset_projection_for_replacement_inner(
        store,
        thread_id,
        boundary.end_ordinal_exclusive,
        Some((
            root_path,
            previous_identity,
            previous_file,
            frozen_path,
            boundary,
        )),
    )
    .await
}

async fn reset_projection_for_replacement_inner(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    next_rollout_ordinal: u64,
    rotation: Option<(
        &std::path::Path,
        &ProjectionLeafIdentity,
        &tokio::fs::File,
        &std::path::Path,
        codex_protocol::protocol::HistoryPosition,
    )>,
) -> ThreadStoreResult<()> {
    let pool = store.thread_history_db().await?;
    let _writer = store
        .thread_history_writer
        .acquire()
        .await
        .map_err(thread_history_error)?;
    let mut transaction = pool.begin_immediate().await.map_err(thread_history_error)?;
    let thread_id_string = thread_id.to_string();
    let next_rollout_ordinal = sqlite_integer(next_rollout_ordinal, "rollout ordinal")?;
    let existing_state = sqlx::query_as::<_, (i64, i64)>(
        "SELECT next_rollout_byte_offset, next_rollout_ordinal FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(thread_id_string.as_str())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if existing_state
        .as_ref()
        .is_some_and(|(_, ordinal)| *ordinal != next_rollout_ordinal)
    {
        return Err(ThreadStoreError::Conflict {
            message: format!(
                "thread history projection for {thread_id_string} does not end at ordinal {next_rollout_ordinal}"
            ),
        });
    }
    let pending = if let (Some((root, old_identity, old_file, frozen, boundary)), Some((offset, _))) =
        (rotation, existing_state)
        && decode_paginated_projection_offset(offset)? == (old_identity.size(), true)
        && super::live_writer::require_selected_rollout_path(store, thread_id, root)
            .await
            .is_ok()
    {
        projection_certificate::prepare_rotation(
            &mut transaction,
            thread_id,
            root,
            old_identity,
            old_file,
            frozen,
            boundary,
        )
        .await
        .unwrap_or(None)
    } else {
        None
    };
    let lineage_complete = existing_state
        .map(|(encoded_offset, _)| decode_paginated_projection_offset(encoded_offset))
        .transpose()?
        .is_none_or(|(_, lineage_complete)| lineage_complete);
    sqlx::query(
        r#"
INSERT INTO thread_history_projection_state (
    thread_id,
    next_rollout_byte_offset,
    next_rollout_ordinal
) VALUES (?, ?, ?)
ON CONFLICT(thread_id) DO UPDATE SET
    next_rollout_byte_offset = excluded.next_rollout_byte_offset,
    next_rollout_ordinal = excluded.next_rollout_ordinal
        "#,
    )
    .bind(thread_id_string)
    .bind(encode_paginated_projection_offset(
        /*offset*/ 0,
        lineage_complete,
    )?)
    .bind(next_rollout_ordinal)
    .execute(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if let Some(pending) = pending {
        projection_certificate::publish(&mut transaction, &pending).await?;
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(())
}

pub(super) async fn clear_projection_cursor(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    let pool = store.thread_history_db().await?;
    sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(pool)
        .await
        .map_err(thread_history_error)?;
    Ok(())
}

/// Atomically replaces a visible projection with rows prepared under a staging identity.
pub(super) async fn publish_staged_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    staging_thread_id: ThreadId,
    certificate: Option<&ProjectionCertificate>,
) -> ThreadStoreResult<()> {
    if thread_id == staging_thread_id {
        return Err(ThreadStoreError::Internal {
            message: "staged history projection reuses the selected rollout identity".to_string(),
        });
    }
    let preservation = if let Some(permit) = uncertified_items::try_reserve_projection_swap() {
        let captured = tokio::time::timeout(std::time::Duration::from_millis(250), async {
            let scan = uncertified_items::scan_for_projection_swap(store, thread_id).await?;
            let rowid = scan.rowid_before(store).await?;
            Some((scan, rowid))
        })
        .await
        .ok()
        .flatten();
        drop(permit);
        captured
    } else {
        None
    };
    #[cfg(test)]
    if preservation.is_some() {
        uncertified_items::pause_after_swap_capture(thread_id).await;
    }
    let pool = store.thread_history_db().await?;
    let mut transaction = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(thread_history_error)?;
    #[cfg(test)]
    let selected_thread_id = thread_id;
    let thread_id = thread_id.to_string();
    let staging_thread_id = staging_thread_id.to_string();
    let staged_state_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(staging_thread_id.as_str())
    .fetch_one(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if staged_state_count != 1 {
        return Err(ThreadStoreError::Internal {
            message: format!(
                "staged history projection for {thread_id} has {staged_state_count} checkpoints"
            ),
        });
    }
    let certify = match certificate {
        Some(certificate) => {
            projection_certificate::coverage_is_complete(
                &mut transaction,
                certificate,
                thread_id.as_str(),
                staging_thread_id.as_str(),
            )
            .await?
        }
        None => false,
    };
    // The checkpoint covers every timeline table, including voice-session boundaries.
    // Publish their staged rows together so complete-root reads cannot omit realtime history.
    for statement in [
        "DELETE FROM thread_realtime_items WHERE thread_id = ?",
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(thread_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_error)?;
    }
    install_staged_rows(&mut transaction, &thread_id, &staging_thread_id).await?;
    if certify && let Some(certificate) = certificate {
        projection_certificate::publish(&mut transaction, certificate).await?;
    }
    #[cfg(test)]
    super::projection_rebuild::crash_at_boundary(selected_thread_id, "before_projection_commit");
    transaction.commit().await.map_err(thread_history_error)?;
    #[cfg(test)]
    super::projection_rebuild::crash_at_boundary(selected_thread_id, "after_projection_commit");
    if let Some((scan, rowid)) = preservation
        && let Some(permit) = uncertified_items::try_reserve_projection_swap()
    {
        let restore_store = store.clone();
        let restore = tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                uncertified_items::restore_projection_swap_scan(&restore_store, scan, rowid),
            )
            .await;
            #[cfg(test)]
            uncertified_items::notify_swap_completion(selected_thread_id);
        });
        // The optional cache write cannot change the already committed projection result.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(50), restore).await;
    }
    Ok(())
}

/// The caller has established that the destination is empty in this transaction.
async fn install_staged_rows(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    thread_id: &str,
    staging_thread_id: &str,
) -> ThreadStoreResult<()> {
    for statement in [
        "UPDATE thread_turns SET thread_id = ? WHERE thread_id = ?",
        "UPDATE thread_items SET thread_id = ? WHERE thread_id = ?",
        "UPDATE thread_realtime_items SET thread_id = ? WHERE thread_id = ?",
        "UPDATE thread_history_projection_state SET thread_id = ? WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(thread_id)
            .bind(staging_thread_id)
            .execute(&mut **transaction)
            .await
            .map_err(thread_history_error)?;
    }
    Ok(())
}

pub(super) async fn begin_legacy_projection_backfill(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    let pool = store.thread_history_db().await?;
    sqlx::query(
        r#"
INSERT INTO thread_history_projection_state (
    thread_id,
    next_rollout_byte_offset,
    next_rollout_ordinal
) VALUES (?, ?, 0)
ON CONFLICT(thread_id) DO UPDATE SET
    next_rollout_byte_offset = excluded.next_rollout_byte_offset,
    next_rollout_ordinal = 0
        "#,
    )
    .bind(thread_id.to_string())
    .bind(INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET)
    .execute(pool)
    .await
    .map_err(thread_history_error)?;
    Ok(())
}

pub(super) async fn apply_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: Option<&Path>,
    start_offset: u64,
    next_offset: u64,
    initial_ordinal: u64,
    projections: Vec<RolloutProjectionStep>,
) -> ThreadStoreResult<()> {
    apply_projection_inner(
        store,
        thread_id,
        rollout_path,
        start_offset,
        next_offset,
        initial_ordinal,
        projections,
        /*legacy_backfill_complete*/ None,
        /*participating_leaf*/ None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_projection_with_leaf_proof(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    start_offset: u64,
    next_offset: u64,
    initial_ordinal: u64,
    projections: Vec<RolloutProjectionStep>,
    leaf_path: &std::path::Path,
    leaf_identity: &ProjectionLeafIdentity,
    source_sha256: [u8; 32],
) -> ThreadStoreResult<()> {
    apply_projection_inner(
        store,
        thread_id,
        Some(leaf_path),
        start_offset,
        next_offset,
        initial_ordinal,
        projections,
        /*legacy_backfill_complete*/ None,
        Some((leaf_path, leaf_identity, source_sha256)),
    )
    .await
}

pub(super) async fn apply_legacy_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: &Path,
    start_offset: u64,
    next_offset: u64,
    initial_ordinal: u64,
    projections: Vec<RolloutProjectionStep>,
    complete: bool,
) -> ThreadStoreResult<()> {
    apply_projection_inner(
        store,
        thread_id,
        Some(rollout_path),
        start_offset,
        next_offset,
        initial_ordinal,
        projections,
        Some(complete),
        /*participating_leaf*/ None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn apply_projection_inner(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: Option<&Path>,
    start_offset: u64,
    next_offset: u64,
    initial_ordinal: u64,
    projections: Vec<RolloutProjectionStep>,
    legacy_backfill_complete: Option<bool>,
    participating_leaf: Option<(&std::path::Path, &ProjectionLeafIdentity, [u8; 32])>,
) -> ThreadStoreResult<()> {
    let pool = store.thread_history_db().await?;
    // Write the projected rows and advance the JSONL offset and ordinal in one transaction. If
    // SQLite fails, it stays behind the durable rollout instead of claiming data it did not
    // materialize.
    let _writer = store
        .thread_history_writer
        .acquire()
        .await
        .map_err(thread_history_error)?;
    let subscriber =
        if let Some(sender) = store.turn_changes.get().filter(|_| rollout_path.is_some()) {
            let coordination = store.live_writer_locks.coordination(thread_id).await;
            (!coordination
                .turn_change_notifications_stopped
                .load(Ordering::Relaxed))
            .then_some((sender, coordination))
        } else {
            None
        };
    let mut transaction = pool.begin_immediate().await.map_err(thread_history_error)?;
    #[cfg(test)]
    let leaf_transaction_started = participating_leaf.is_some().then(std::time::Instant::now);
    let thread_id_string = thread_id.to_string();
    let projection_state = sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT next_rollout_byte_offset, next_rollout_ordinal
FROM thread_history_projection_state
WHERE thread_id = ?
        "#,
    )
    .bind(thread_id_string.as_str())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    let fresh_projection = projection_state.is_none_or(|state| state == (0, 0));
    // Deletion removes the rollout before clearing this checkpoint. Once the checkpoint
    // is gone, a batch already read from the deleted file must not recreate history.
    if projection_state.is_none()
        && let Some(rollout_path) = rollout_path
        && codex_rollout::existing_rollout_path(rollout_path)
            .await
            .is_none()
    {
        return Err(ThreadStoreError::ThreadNotFound { thread_id });
    }
    let rollout = thread_id;
    let mut changed = Vec::new();
    let thread_id = thread_id_string;
    let (expected_offset, committed_ordinal, lineage_complete) = match projection_state {
        Some((encoded_offset, next_ordinal)) => {
            let (expected_offset, lineage_complete) =
                decode_paginated_projection_offset(encoded_offset)?;
            (
                sqlite_integer(expected_offset, "rollout byte offset")?,
                next_ordinal,
                lineage_complete,
            )
        }
        None => (0, sqlite_integer(initial_ordinal, "rollout ordinal")?, true),
    };
    let start_offset_sqlite = sqlite_integer(start_offset, "rollout byte offset")?;
    let mut verified = subscriber.is_some() && legacy_backfill_complete.is_none();
    let mut verified_end = expected_offset;
    // During a legacy backfill this sentinel spans batches and physical files.
    // It certifies no byte prefix, so treating it as an offset would skip every batch.
    let incomplete_legacy = expected_offset == INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET;
    if expected_offset < start_offset_sqlite
        || (incomplete_legacy && legacy_backfill_complete.is_none())
    {
        return Err(ThreadStoreError::Internal {
            message: format!("thread history projection for {thread_id} is behind durable rollout"),
        });
    }

    let replaying = !incomplete_legacy && expected_offset > start_offset_sqlite;
    if replaying && expected_offset >= sqlite_integer(next_offset, "rollout byte offset")? {
        return transaction.rollback().await.map_err(thread_history_error);
    }

    let mut items_changed = false;
    let mut next_ordinal = committed_ordinal;
    let mut refreshed_proof = if !replaying
        && lineage_complete
        && legacy_backfill_complete.is_none()
    {
        match participating_leaf {
            Some((path, identity, source_sha256)) => projection_certificate::prepare_leaf_refresh(
                store,
                &mut transaction,
                &thread_id,
                path,
                start_offset,
                next_offset,
                &projections,
                identity,
                source_sha256,
            )
            .await
            .unwrap_or(None),
            None => None,
        }
    } else {
        None
    };
    if refreshed_proof.is_none()
        && fresh_projection
        && initial_ordinal == 0
        && lineage_complete
        && legacy_backfill_complete.is_none()
        && let Some((path, identity, source_sha256)) = participating_leaf
        && let Ok(id) = ThreadId::from_string(&thread_id)
    {
        refreshed_proof = projection_certificate::prepare_initial_root(
            store,
            &mut transaction,
            id,
            path,
            start_offset,
            next_offset,
            &projections,
            identity,
            source_sha256,
        )
        .await
        .unwrap_or(None);
    }

    let mut pending = Vec::new();
    for projection in projections {
        match projection {
            RolloutProjectionStep::Line(projection) => {
                let line_end = sqlite_integer(projection.end_byte_offset, "rollout byte offset")?;
                if replaying && line_end <= expected_offset {
                    continue;
                }
                let ordinal = sqlite_integer(projection.ordinal, "rollout ordinal")?;
                if ordinal != next_ordinal {
                    return Err(ThreadStoreError::Internal {
                        message: format!(
                            "thread history projection for {thread_id} expected ordinal {next_ordinal}, got {ordinal}"
                        ),
                    });
                }
                let line_start =
                    sqlite_integer(projection.start_byte_offset, "rollout byte offset")?;
                verified &= projection.verifiable && verified_end == line_start;
                verified_end = line_end;
                items_changed |= !projection.changes.changed_items.is_empty();
                apply_change_set(
                    &mut transaction,
                    &mut pending,
                    thread_id.as_str(),
                    ordinal,
                    line_start,
                    line_end,
                    &projection,
                )
                .await?;
                if verified && !projection.changes.is_empty() {
                    changed.push((ordinal, projection.changes));
                }
                if let Some(item) = projection.realtime_item {
                    flush_items(&mut transaction, &thread_id, &mut pending).await?;
                    let item_json = serde_json::to_string(&item).map_err(thread_history_error)?;
                    sqlx::query(
                        r#"
INSERT INTO thread_realtime_items (
    thread_id,
    item_id,
    rollout_ordinal,
    created_at_ms,
    item_type,
    item_json
) VALUES (?, ?, ?, ?, json_extract(?, '$.type'), ?)
ON CONFLICT(thread_id, item_id) DO NOTHING
                        "#,
                    )
                    .bind(thread_id.as_str())
                    .bind(item.id.as_str())
                    .bind(ordinal)
                    .bind(projection.fallback_created_at_ms.ok_or_else(|| {
                        ThreadStoreError::Internal {
                            message: "realtime rollout item is missing its timestamp".to_string(),
                        }
                    })?)
                    .bind(item_json.as_str())
                    .bind(item_json.as_str())
                    .execute(&mut *transaction)
                    .await
                    .map_err(thread_history_error)?;
                }
                next_ordinal =
                    next_ordinal
                        .checked_add(1)
                        .ok_or_else(|| ThreadStoreError::Internal {
                            message: "rollout ordinal exceeds SQLite integer range".to_string(),
                        })?;
            }
            RolloutProjectionStep::SkippedOrdinalRange {
                start_ordinal,
                end_ordinal_exclusive,
            } => {
                let start_ordinal = sqlite_integer(start_ordinal, "rollout ordinal")?;
                let end_ordinal_exclusive =
                    sqlite_integer(end_ordinal_exclusive, "rollout ordinal")?;
                // skip ranges that the checkpoint already covers
                if replaying && end_ordinal_exclusive <= committed_ordinal {
                    continue;
                }
                if start_ordinal != next_ordinal {
                    return Err(ThreadStoreError::Internal {
                        message: format!(
                            "thread history projection for {thread_id} expected ordinal {next_ordinal}, got {start_ordinal}"
                        ),
                    });
                }
                if end_ordinal_exclusive <= start_ordinal {
                    return Err(ThreadStoreError::Internal {
                        message: format!(
                            "thread history projection for {thread_id} has an empty skipped ordinal range"
                        ),
                    });
                }
                verified = false;
                next_ordinal = end_ordinal_exclusive;
            }
        }
    }

    flush_items(&mut transaction, &thread_id, &mut pending).await?;

    // Compare with the committed offset, not the negative marker installed by
    // the integrity triggers while this transaction updated the turn rows.
    sqlx::query(
        r#"
INSERT INTO thread_history_projection_state (
    thread_id,
    next_rollout_byte_offset,
    next_rollout_ordinal,
    items_revision,
    items_revision_byte_offset
) VALUES (?1, ?2, ?3, hex(randomblob(16)), ?2)
ON CONFLICT(thread_id) DO UPDATE SET
    items_revision = CASE
        WHEN ?4 OR items_revision_byte_offset IS NOT ?5 OR items_revision IS NULL
        THEN excluded.items_revision
        ELSE items_revision
    END,
    items_revision_byte_offset = excluded.next_rollout_byte_offset,
    next_rollout_byte_offset = excluded.next_rollout_byte_offset,
    next_rollout_ordinal = excluded.next_rollout_ordinal
        "#,
    )
    .bind(thread_id.as_str())
    .bind(match legacy_backfill_complete {
        Some(false) => INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET,
        _ => encode_paginated_projection_offset(next_offset, lineage_complete)?,
    })
    .bind(next_ordinal)
    .bind(items_changed)
    .bind(projection_state.map(|(offset, _)| offset))
    .execute(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if let Some(proof) = refreshed_proof {
        projection_certificate::publish(&mut transaction, &proof).await?;
    }
    transaction.commit().await.map_err(thread_history_error)?;
    #[cfg(test)]
    if let Some(started) = leaf_transaction_started
        && let Some(timings) = LEAF_TRANSACTION_TIMINGS.lock().unwrap().get_mut(&thread_id)
    {
        timings.push(started.elapsed());
    }
    if let Some((sender, coordination)) = subscriber {
        if !verified || u64::try_from(verified_end).ok() != Some(next_offset) {
            coordination
                .turn_change_notifications_stopped
                .store(true, Ordering::Relaxed);
        } else {
            sender(crate::TurnChange::Updated {
                rollout,
                range: expected_offset..verified_end,
                changes: changed,
            });
        }
    }
    Ok(())
}

pub(super) async fn history_db_for_delete(
    store: &LocalThreadStore,
) -> ThreadStoreResult<Option<&sqlx::SqlitePool>> {
    let db_path = store.config.sqlite.thread_history_db_path();
    if !tokio::fs::try_exists(db_path.as_path())
        .await
        .map_err(thread_history_delete_error)?
    {
        return Ok(None);
    }
    store.thread_history_db().await.map(Some)
}

pub(super) async fn delete_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<()> {
    delete_threads(store, &[thread_id]).await
}

/// Deletes every projection for the supplied physical rollout IDs in one transaction.
pub(super) async fn delete_threads(
    store: &LocalThreadStore,
    thread_ids: &[ThreadId],
) -> ThreadStoreResult<()> {
    if thread_ids.is_empty() {
        return Ok(());
    }
    let Some(pool) = history_db_for_delete(store).await? else {
        return Ok(());
    };
    let _writer = store
        .thread_history_writer
        .acquire()
        .await
        .map_err(thread_history_delete_error)?;
    let mut transaction = pool
        .begin_immediate()
        .await
        .map_err(thread_history_delete_error)?;
    for thread_id in thread_ids {
        let thread_id = thread_id.to_string();
        sqlx::query("DELETE FROM thread_realtime_items WHERE thread_id = ?")
            .bind(thread_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_delete_error)?;
        sqlx::query("DELETE FROM thread_items WHERE thread_id = ?")
            .bind(thread_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_delete_error)?;
        sqlx::query("DELETE FROM thread_turns WHERE thread_id = ?")
            .bind(thread_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_delete_error)?;
        sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
            .bind(thread_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(thread_history_delete_error)?;
    }
    transaction
        .commit()
        .await
        .map_err(thread_history_delete_error)?;
    if let Some(sender) = store.turn_changes.get() {
        for &rollout in thread_ids {
            sender(crate::TurnChange::Deleted(rollout));
        }
    }
    Ok(())
}

/// An ordered item upsert waiting for the next turn or summary boundary.
struct PendingItem {
    turn_id: String,
    item_id: String,
    ordinal: i64,
    created_at_ms: i64,
    started_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
    json: String,
    summary: ItemSummary,
}

/// The summary effect at the time of the event, before any duplicate replaces its payload.
#[derive(PartialEq, Eq)]
enum ItemSummary {
    User,
    DeliveredPrompt,
    FinalAnswer,
    None,
}

async fn apply_change_set(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    pending: &mut Vec<PendingItem>,
    thread_id: &str,
    rollout_ordinal: i64,
    rollout_byte_offset: i64,
    rollout_end_byte_offset: i64,
    projection: &ProjectedRolloutLine,
) -> ThreadStoreResult<()> {
    let ThreadHistoryChangeSet {
        changed_turns,
        changed_items,
        removed_turn_ids,
    } = &projection.changes;

    if !removed_turn_ids.is_empty() || !changed_turns.is_empty() {
        flush_items(transaction, thread_id, pending).await?;
    }
    for turn_id in removed_turn_ids {
        sqlx::query("DELETE FROM thread_items WHERE thread_id = ? AND turn_id = ?")
            .bind(thread_id)
            .bind(turn_id.as_str())
            .execute(&mut **transaction)
            .await
            .map_err(thread_history_error)?;
        sqlx::query("DELETE FROM thread_turns WHERE thread_id = ? AND turn_id = ?")
            .bind(thread_id)
            .bind(turn_id.as_str())
            .execute(&mut **transaction)
            .await
            .map_err(thread_history_error)?;
    }

    for turn in changed_turns {
        let turn_id = &turn.turn_id;
        let error_json = turn
            .error
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(thread_history_error)?;
        let (terminal_ordinal, terminal_byte_offset) = match &turn.status {
            TurnStatus::Completed | TurnStatus::Interrupted | TurnStatus::Failed => {
                (Some(rollout_ordinal), Some(rollout_end_byte_offset))
            }
            TurnStatus::InProgress => (None, None),
        };
        // The same turn can appear again as it moves from started to completed. Update its latest
        // status, error, and timestamps, but keep the rollout ordinal from the first record that
        // created it. Older terminal events omit started_at, so retain the start event's value.
        sqlx::query(
            r#"
INSERT INTO thread_turns (
    thread_id,
    turn_id,
    client_turn_id,
    root_turn_id,
    rollout_ordinal,
    rollout_byte_offset,
    rollout_end_ordinal,
    rollout_end_byte_offset,
    status,
    error_json,
    started_at,
    completed_at,
    duration_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(thread_id, turn_id) DO UPDATE SET
    root_turn_id = COALESCE(thread_turns.root_turn_id, excluded.root_turn_id),
    rollout_end_ordinal = excluded.rollout_end_ordinal,
    rollout_end_byte_offset = excluded.rollout_end_byte_offset,
    status = excluded.status,
    error_json = excluded.error_json,
    started_at = COALESCE(excluded.started_at, thread_turns.started_at),
    completed_at = excluded.completed_at,
    duration_ms = excluded.duration_ms
WHERE thread_turns.rollout_end_ordinal IS NULL
  AND thread_turns.status = 'inProgress'
            "#,
        )
        .bind(thread_id)
        .bind(turn_id.as_str())
        .bind(turn.client_turn_id.as_deref())
        .bind(turn.root_turn_id.as_deref())
        .bind(rollout_ordinal)
        .bind(rollout_byte_offset)
        .bind(terminal_ordinal)
        .bind(terminal_byte_offset)
        .bind(turn_status(&turn.status))
        .bind(error_json)
        .bind(turn.started_at)
        .bind(turn.completed_at)
        .bind(turn.duration_ms)
        .execute(&mut **transaction)
        .await
        .map_err(thread_history_error)?;

        // Review turns can persist completed items before their turn lifecycle record. Fill the
        // summary IDs from those older item rows when the turn row finally arrives.
        sqlx::query(
            r#"
UPDATE thread_turns
SET
    first_user_item_id = COALESCE(
        first_user_item_id,
        (
            SELECT item_id
            FROM thread_items
            WHERE thread_id = ?
              AND turn_id = ?
              AND (
                item_type = 'userMessage'
                OR (item_type = '' AND json_extract(item_json, '$.type') = 'userMessage')
              )
            ORDER BY rollout_ordinal
            LIMIT 1
        )
    ),
    final_agent_item_id = COALESCE(
        (
            SELECT item_id
            FROM thread_items
            WHERE thread_id = ?
              AND turn_id = ?
              AND (
                item_type = 'agentMessage'
                OR (item_type = '' AND json_extract(item_json, '$.type') = 'agentMessage')
              )
              AND json_extract(item_json, '$.phase') = 'final_answer'
            ORDER BY rollout_ordinal DESC
            LIMIT 1
        ),
        CASE
            WHEN status IN ('completed', 'interrupted', 'failed') THEN (
                SELECT item_id
                FROM thread_items
                WHERE thread_id = ?
                  AND turn_id = ?
                  AND (
                    item_type = 'agentMessage'
                    OR (item_type = '' AND json_extract(item_json, '$.type') = 'agentMessage')
                  )
                  AND json_extract(item_json, '$.phase') IS NULL
                ORDER BY rollout_ordinal DESC
                LIMIT 1
            )
        END,
        final_agent_item_id
    )
WHERE thread_id = ?
  AND turn_id = ?
  AND (
    rollout_end_ordinal = ?
    OR status = 'inProgress'
  )
            "#,
        )
        .bind(thread_id)
        .bind(turn_id.as_str())
        .bind(thread_id)
        .bind(turn_id.as_str())
        .bind(thread_id)
        .bind(turn_id.as_str())
        .bind(thread_id)
        .bind(turn_id.as_str())
        .bind(rollout_ordinal)
        .execute(&mut **transaction)
        .await
        .map_err(thread_history_error)?;
    }

    for change in changed_items {
        let item = &change.item;
        let created_at_ms =
            item.started_at_ms
                .or(projection.fallback_created_at_ms)
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: format!(
                        "thread history projection for {thread_id} is missing an item creation timestamp"
                    ),
                })?;
        let summary = match &item.payload {
            ThreadItemPayload::UserMessage { .. } => ItemSummary::User,
            ThreadItemPayload::FunctionCallOutput { .. }
                if TurnItemsView::is_delivered_prompt(&item.payload) =>
            {
                ItemSummary::DeliveredPrompt
            }
            ThreadItemPayload::AgentMessage {
                phase: Some(MessagePhase::FinalAnswer),
                ..
            } => ItemSummary::FinalAnswer,
            ThreadItemPayload::AgentMessage {
                phase: Some(MessagePhase::Commentary | MessagePhase::PartialAnswer) | None,
                ..
            }
            | ThreadItemPayload::FunctionCallOutput { .. }
            | ThreadItemPayload::HookPrompt { .. }
            | ThreadItemPayload::InterAgentCommunication { .. }
            | ThreadItemPayload::RawResponseItem { .. }
            | ThreadItemPayload::Plan { .. }
            | ThreadItemPayload::Reasoning { .. }
            | ThreadItemPayload::CommandExecution { .. }
            | ThreadItemPayload::FileChange { .. }
            | ThreadItemPayload::McpToolCall { .. }
            | ThreadItemPayload::DynamicToolCall { .. }
            | ThreadItemPayload::CollabAgentToolCall { .. }
            | ThreadItemPayload::SubAgentActivity { .. }
            | ThreadItemPayload::WebSearch(_)
            | ThreadItemPayload::ImageView { .. }
            | ThreadItemPayload::Sleep(_)
            | ThreadItemPayload::ImageGeneration(_)
            | ThreadItemPayload::EnteredReviewMode { .. }
            | ThreadItemPayload::ExitedReviewMode { .. }
            | ThreadItemPayload::ContextCompaction { .. } => ItemSummary::None,
        };
        // A delivered prompt queries the earlier item types. A later duplicate
        // can change those types, so evaluate it on its own at its ordinal.
        let delivered = summary == ItemSummary::DeliveredPrompt;
        if delivered
            || pending
                .first()
                .is_some_and(|row| row.turn_id != change.turn_id)
        {
            flush_items(transaction, thread_id, pending).await?;
        }
        pending.push(PendingItem {
            turn_id: change.turn_id.clone(),
            item_id: item.id().to_string(),
            ordinal: rollout_ordinal,
            created_at_ms,
            started_at_ms: item.started_at_ms,
            completed_at_ms: item.completed_at_ms,
            json: serde_json::to_string(&item.payload).map_err(thread_history_error)?,
            summary,
        });
        // Ten bindings per row fit below even SQLite's older 999-variable limit.
        if delivered || pending.len() == 64 {
            flush_items(transaction, thread_id, pending).await?;
        }
    }
    Ok(())
}

async fn flush_items(
    transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    thread_id: &str,
    pending: &mut Vec<PendingItem>,
) -> ThreadStoreResult<()> {
    let Some(first) = pending.first() else {
        return Ok(());
    };
    // Keep duplicates in order: the first ordinal and creation time survive,
    // but each timestamp independently takes its first non-NULL value.
    let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
        "INSERT INTO thread_items (thread_id, turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json, item_type) ",
    );
    query.push_values(pending.iter(), |mut row, item| {
        row.push_bind(thread_id)
            .push_bind(&item.turn_id)
            .push_bind(&item.item_id)
            .push_bind(item.ordinal)
            .push_bind(item.ordinal)
            .push_bind(item.created_at_ms)
            .push_bind(item.started_at_ms)
            .push_bind(item.completed_at_ms)
            .push_bind(&item.json)
            .push("json_extract(")
            .push_bind_unseparated(&item.json)
            .push_unseparated(", '$.type')");
    });
    query
        .push(
            r#"
ON CONFLICT(thread_id, turn_id, item_id) DO UPDATE SET
    updated_at_ordinal = excluded.updated_at_ordinal,
    started_at_ms = COALESCE(thread_items.started_at_ms, excluded.started_at_ms),
    completed_at_ms = COALESCE(thread_items.completed_at_ms, excluded.completed_at_ms),
    item_type = excluded.item_type,
    item_json = excluded.item_json
            "#,
        )
        .build()
        .execute(&mut **transaction)
        .await
        .map_err(thread_history_error)?;

    // No lifecycle change or other turn intervenes. The first user fills
    // an empty pointer and only the last final answer remains visible.
    if let Some(prompt) = pending.iter().find(|row| {
        matches!(
            row.summary,
            ItemSummary::User | ItemSummary::DeliveredPrompt
        )
    }) {
        sqlx::query(
            r#"
UPDATE thread_turns
SET first_user_item_id = ?1
WHERE thread_id = ?2
  AND turn_id = ?3
  AND first_user_item_id IS NULL
  AND (
    (rollout_end_ordinal IS NULL AND status = 'inProgress')
    OR (rollout_end_ordinal = rollout_ordinal AND status = 'completed')
  )
  AND (?4 OR NOT EXISTS (
    SELECT 1 FROM thread_items
    WHERE thread_id = ?2 AND turn_id = ?3 AND rollout_ordinal < ?5
      AND item_type <> 'contextCompaction'
  ))
            "#,
        )
        .bind(&prompt.item_id)
        .bind(thread_id)
        .bind(&first.turn_id)
        .bind(prompt.summary == ItemSummary::User)
        .bind(prompt.ordinal)
        .execute(&mut **transaction)
        .await
        .map_err(thread_history_error)?;
    }
    if let Some(answer) = pending
        .iter()
        .rfind(|row| row.summary == ItemSummary::FinalAnswer)
    {
        sqlx::query(
            r#"
UPDATE thread_turns
SET final_agent_item_id = ?
WHERE thread_id = ?
  AND turn_id = ?
  AND (
    (rollout_end_ordinal IS NULL AND status = 'inProgress')
    OR (rollout_end_ordinal = rollout_ordinal AND status = 'completed')
  )
            "#,
        )
        .bind(&answer.item_id)
        .bind(thread_id)
        .bind(&first.turn_id)
        .execute(&mut **transaction)
        .await
        .map_err(thread_history_error)?;
    }
    pending.clear();
    Ok(())
}

fn turn_status(status: &TurnStatus) -> &'static str {
    match status {
        TurnStatus::Completed => "completed",
        TurnStatus::Interrupted => "interrupted",
        TurnStatus::Failed => "failed",
        TurnStatus::InProgress => "inProgress",
    }
}

fn sqlite_integer(value: u64, field: &str) -> ThreadStoreResult<i64> {
    i64::try_from(value).map_err(|_| ThreadStoreError::Internal {
        message: format!("{field} exceeds SQLite integer range"),
    })
}

/// Stores active-only projection offsets as `-1 - offset` without changing the SQLite schema.
fn encode_paginated_projection_offset(
    offset: u64,
    lineage_complete: bool,
) -> ThreadStoreResult<i64> {
    let offset = sqlite_integer(offset, "rollout byte offset")?;
    if lineage_complete {
        Ok(offset)
    } else {
        Ok(-1 - offset)
    }
}

fn decode_paginated_projection_offset(encoded: i64) -> ThreadStoreResult<(u64, bool)> {
    let (offset, lineage_complete) = if encoded < 0 {
        (
            encoded
                .checked_neg()
                .and_then(|value| value.checked_sub(1))
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: "thread history projection has an invalid incomplete byte offset"
                        .to_string(),
                })?,
            false,
        )
    } else {
        (encoded, true)
    };
    u64::try_from(offset)
        .map(|offset| (offset, lineage_complete))
        .map_err(|_| ThreadStoreError::Internal {
            message: "thread history projection has an invalid byte offset".to_string(),
        })
}

fn thread_history_error(err: impl std::fmt::Display) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to access thread history: {err}"),
    }
}

impl From<sqlx::Error> for ThreadStoreError {
    fn from(err: sqlx::Error) -> Self {
        thread_history_error(err)
    }
}

fn thread_history_delete_error(err: impl std::fmt::Display) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to delete thread history: {err}"),
    }
}
