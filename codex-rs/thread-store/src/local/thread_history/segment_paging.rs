use std::collections::HashMap;

use codex_protocol::RolloutId;
use codex_protocol::ThreadId;
use futures::TryStreamExt;
use sqlx::FromRow;
use sqlx::QueryBuilder;
use sqlx::Row;
use sqlx::Sqlite;
use sqlx::sqlite::SqliteRow;

use super::super::rollout_lineage::HistoryPageWalk;
use super::super::rollout_lineage::RolloutLineage;
use super::super::rollout_lineage::RolloutLineageSegment;
use super::super::rollout_lineage::WalkStep;
use super::TurnReadOptions;
use super::images::ImageHydration;
use super::images::hydrate_stored_items;
use super::projection_certificate::certified_item_lower_bound;
use super::read::CursorScope;
use super::read::HistoryCursor;
use super::read::PhysicalHistoryPosition;
use super::read::StoredSummaryColumns;
use super::read::StoredThreadItemRow;
use super::read::StoredTurnRow;
use super::read::invalid_cursor;
use super::read::parse_cursor;
use super::read::serialize_cursor;
use super::read::stored_thread_item_row;
use super::read::stored_turn_row;
use super::thread_history_error;
use crate::ItemSortKey;
use crate::ListItemsParams;
use crate::ListItemsPosition;
use crate::ListTurnsParams;
use crate::SortDirection;
use crate::StoredThreadItem;
use crate::StoredTurnItemsView;
use crate::StoredTurnStatus;
use crate::ThreadHistoryHead;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

pub(super) struct SegmentPage<T> {
    pub rows: Vec<T>,
    /// Only standalone turn pages can certify the revision of all persisted items.
    pub items_revision: Option<String>,
    pub next_cursor: Option<String>,
    pub backwards_cursor: Option<String>,
}

/// A page from a native history-base walk, or the complete compatibility lineage.
pub(super) enum LazyPage<T> {
    Page(SegmentPage<T>, RolloutLineage),
    Full(RolloutLineage),
}

fn certified_root_lineage(walk: &HistoryPageWalk<'_>, owner: ThreadId) -> RolloutLineage {
    RolloutLineage::from_segments(
        owner,
        walk.root_rollout_id(),
        walk.root_path().to_path_buf(),
        vec![RolloutLineageSegment {
            thread_id: owner,
            rollout_id: walk.root_rollout_id(),
            segment_id: None,
            rollout_path: walk.root_path().to_path_buf(),
            start_ordinal: 0,
            physical_start_ordinal: 0,
            history_page_visible: true,
            history_page_start: None,
            end_ordinal_exclusive: None,
            jsonl_end_byte_offset: None,
            end_byte_offset: None,
            byte_boundary_recorded: false,
            physical_size: None,
            filter_texts: Vec::new(),
            goal_supervisor_provenance: Default::default(),
            uses_history_base: false,
            uses_fork_boundary: false,
        }],
    )
}

/// Reads both resume cursors from the same certified projection snapshot.
pub(super) async fn certified_history_head(
    store: &super::super::LocalThreadStore,
    params: &ListItemsParams,
) -> ThreadStoreResult<Option<ThreadHistoryHead>> {
    let walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let Some(proof) = certified_item_lower_bound(
        &mut transaction,
        walk.root_rollout_id(),
        walk.root_path(),
        "",
    )
    .await?
    else {
        return Ok(None);
    };
    if !proof.is_single_owner(params.thread_id) {
        return Ok(None);
    }
    let lineage = certified_root_lineage(&walk, params.thread_id);
    let head = history_head_from_lineage(&mut transaction, &lineage, params).await?;
    if !proof
        .page_is_current(store, params.thread_id, &walk)
        .await?
    {
        return Ok(None);
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(Some(head))
}

/// Reads a complete same-owner projection in one SQLite snapshot when certified.
pub(super) async fn page_certified_single_owner_turn_rows(
    store: &super::super::LocalThreadStore,
    params: &crate::ListTurnsParams,
    options: TurnReadOptions<'_>,
) -> ThreadStoreResult<Option<LazyPage<StoredTurnRow>>> {
    let walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let Some(proof) = certified_item_lower_bound(
        &mut transaction,
        walk.root_rollout_id(),
        walk.root_path(),
        "",
    )
    .await?
    else {
        return Ok(None);
    };
    if !proof.is_single_owner(params.thread_id) {
        return Ok(None);
    }
    let cursor = parse_cursor(
        params.cursor.as_deref(),
        params.thread_id,
        walk.root_rollout_id(),
        CursorScope::Turns,
    )?;
    if cursor
        .as_ref()
        .is_some_and(|cursor| !proof.contains_unambiguous_ordinal(cursor.rollout_ordinal))
    {
        return Err(invalid_cursor(
            "position outside or ambiguous in thread lineage",
        ));
    }
    let lineage = certified_root_lineage(&walk, params.thread_id);
    let page = page_turn_rows_with_connection(&mut transaction, &lineage, params, options).await?;
    // An interrupted turn can have no prompt. The single-owner proof above
    // excludes fork boundaries with a summary inherited from a different owner.
    if !proof
        .page_is_current(store, params.thread_id, &walk)
        .await?
    {
        drop(transaction);
        return Ok(Some(LazyPage::Full(walk.resolve_full().await?)));
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(Some(LazyPage::Page(page, lineage)))
}

/// Read all requested turns in one SQLite snapshot so a full thread read verifies
/// the source files once, not once per turn. Cross-owner items still need the
/// per-row source checks in `page_certified_item_rows`.
pub(super) async fn certified_full_turn_items(
    store: &super::super::LocalThreadStore,
    mut params: ListItemsParams,
    turn_ids: &[String],
) -> ThreadStoreResult<Option<HashMap<String, Vec<StoredThreadItem>>>> {
    let walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let Some(proof) = certified_item_lower_bound(
        &mut transaction,
        walk.root_rollout_id(),
        walk.root_path(),
        "",
    )
    .await?
    else {
        return Ok(None);
    };
    if !proof.is_single_owner(params.thread_id) {
        return Ok(None);
    }
    let lineage = certified_root_lineage(&walk, params.thread_id);
    let mut items = HashMap::<_, Vec<_>>::with_capacity(turn_ids.len());
    for turn_id in turn_ids {
        if params.page_size == 0 {
            return Ok(None);
        }
        params.turn_id = Some(turn_id.clone());
        let page = page_item_rows_with_connection(&mut transaction, &lineage, &params).await?;
        if page.next_cursor.is_some() || page.rows.is_empty() {
            return Ok(None);
        }
        params.page_size -= page.rows.len();
        items.insert(
            turn_id.clone(),
            page.rows.into_iter().map(|row| row.item).collect(),
        );
    }
    if !proof
        .page_is_current(store, params.thread_id, &walk)
        .await?
    {
        return Ok(None);
    }
    transaction.commit().await.map_err(thread_history_error)?;
    hydrate_stored_items(
        store,
        &lineage,
        items.values_mut().flatten(),
        ImageHydration::Eager,
    )
    .await?;
    Ok(Some(items))
}

/// Pages a root projection whose certificate authenticates all contributing sources.
pub(super) async fn page_certified_item_rows(
    store: &super::super::LocalThreadStore,
    params: &ListItemsParams,
) -> ThreadStoreResult<Option<LazyPage<StoredThreadItemRow>>> {
    let walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let Some(proof) = certified_item_lower_bound(
        &mut transaction,
        walk.root_rollout_id(),
        walk.root_path(),
        params.turn_id.as_deref().unwrap_or(""),
    )
    .await?
    else {
        return Ok(None);
    };
    let single_owner = proof.is_single_owner(params.thread_id);
    // Cross-owner cursors cannot use item anchors or update ordering without retaining the
    // physical source of each item. Creation ordinals must identify exactly one source range.
    if !single_owner
        && (params.sort_key != ItemSortKey::CreatedAtOrdinal
            || params.after_updated_at_ordinal.is_some()
            || params.before_updated_at_ordinal.is_some()
            || params.item_ids.is_some()
            || matches!(
                params.position.as_ref(),
                Some(ListItemsPosition::ItemAnchor { .. })
            ))
    {
        return Ok(None);
    }
    let scope = match params.sort_key {
        ItemSortKey::CreatedAtOrdinal => CursorScope::ItemsByCreatedAtOrdinal,
        ItemSortKey::UpdatedAtOrdinal => CursorScope::ItemsByUpdatedAtOrdinal,
    };
    let cursor_text = match params.position.as_ref() {
        Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
        Some(ListItemsPosition::ItemAnchor { .. }) | None => None,
    };
    let cursor = parse_cursor(cursor_text, params.thread_id, walk.root_rollout_id(), scope)?;
    if cursor
        .as_ref()
        .is_some_and(|cursor| !proof.contains_unambiguous_ordinal(cursor.rollout_ordinal))
    {
        return Err(invalid_cursor(
            "position outside or ambiguous in thread lineage",
        ));
    }
    let lineage = certified_root_lineage(&walk, params.thread_id);
    let page = page_item_rows_with_connection(&mut transaction, &lineage, params).await?;
    if !single_owner {
        for row in &page.rows {
            let Some((owner, source_id)) = u64::try_from(row.position.rollout_ordinal)
                .ok()
                .and_then(|ordinal| proof.source_for_ordinal(ordinal))
            else {
                return Ok(None);
            };
            if proof
                .source_for_ordinal(row.item.updated_at_ordinal)
                .map(|(id, _)| id)
                != Some(owner)
            {
                return Ok(None);
            }
            if owner != params.thread_id {
                let item = &row.item;
                let Ok(updated_at_ordinal) = i64::try_from(item.updated_at_ordinal) else {
                    return Ok(None);
                };
                // Compare the stored bytes, not a reserialization of the decoded page.
                let matches_source: i64 = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM thread_items WHERE thread_id = ? \
                     AND turn_id = ? AND item_id = ? AND rollout_ordinal = ? \
                     AND updated_at_ordinal = ? AND created_at_ms = ? \
                     AND started_at_ms IS ? AND completed_at_ms IS ? AND item_json = (\
                         SELECT item_json FROM thread_items WHERE thread_id = ? \
                         AND turn_id = ? AND item_id = ?))",
                )
                .bind(source_id.to_string())
                .bind(&item.turn_id)
                .bind(&item.item_id)
                .bind(row.position.rollout_ordinal)
                .bind(updated_at_ordinal)
                .bind(item.created_at_ms)
                .bind(item.started_at_ms)
                .bind(item.completed_at_ms)
                .bind(walk.root_rollout_id().to_string())
                .bind(&item.turn_id)
                .bind(&item.item_id)
                .fetch_one(&mut *transaction)
                .await
                .map_err(thread_history_error)?;
                if matches_source == 0 {
                    return Ok(None);
                }
            }
        }
    }
    if !proof
        .page_is_current(store, params.thread_id, &walk)
        .await?
    {
        drop(transaction);
        return Ok(Some(LazyPage::Full(walk.resolve_full().await?)));
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(Some(LazyPage::Page(page, lineage)))
}

/// Pages a descending native history without opening unrelated older ancestors.
pub(super) async fn page_lazy_turn_rows(
    store: &super::super::LocalThreadStore,
    requested_thread_id: ThreadId,
    cursor_text: Option<&str>,
    page_size: usize,
    items_view: StoredTurnItemsView,
    options: TurnReadOptions<'_>,
    require_lookahead: bool,
) -> ThreadStoreResult<LazyPage<StoredTurnRow>> {
    // Resume needs only the newest backwards cursor, not a next-page cursor.
    debug_assert!(require_lookahead || page_size == 1);
    let mut walk = HistoryPageWalk::new(store, requested_thread_id).await?;
    let root_rollout_id = walk.root_rollout_id();
    let cursor = parse_cursor(
        cursor_text,
        requested_thread_id,
        root_rollout_id,
        CursorScope::Turns,
    )?;
    let pool = store.thread_history_db().await?;
    let mut found_cursor = cursor.is_none();
    let mut queried_segment = false;
    let mut rows = Vec::new();
    let mut items_revision = None;
    loop {
        match walk.next_older().await? {
            WalkStep::FullResolution => return Ok(LazyPage::Full(walk.resolve_full().await?)),
            WalkStep::End => break,
            WalkStep::Segment => {}
        }
        let segment = walk.current();
        if !found_cursor {
            if !segment.contains_ordinal(cursor.as_ref().expect("cursor exists").rollout_ordinal) {
                continue;
            }
            found_cursor = true;
        }
        let Some(segment_cursor) = lazy_segment_cursor(
            segment,
            requested_thread_id,
            root_rollout_id,
            CursorScope::Turns,
            if queried_segment { None } else { cursor_text },
        )?
        else {
            continue;
        };
        let lineage = walk.snapshot();
        let remaining = page_size + 1 - rows.len();
        let page = page_turn_rows(
            pool,
            &lineage,
            &ListTurnsParams {
                thread_id: requested_thread_id,
                include_archived: true,
                cursor: segment_cursor,
                page_size: remaining,
                sort_direction: SortDirection::Desc,
                items_view,
            },
            options,
        )
        .await?;
        queried_segment = true;
        items_revision = page.items_revision;
        rows.extend(page.rows);
        if rows.len() > page_size
            || ((!require_lookahead || options.turn_id.is_some()) && !rows.is_empty())
        {
            break;
        }
    }
    if !found_cursor {
        return Err(invalid_cursor("position outside thread lineage"));
    }
    if matches!(items_view, StoredTurnItemsView::Summary)
        && !walk.complete()
        && rows.iter().any(|turn| {
            matches!(turn.status, StoredTurnStatus::Interrupted)
                && turn.first_user_item_id.is_none()
                && turn.final_agent_item_id.is_none()
        })
    {
        return Ok(LazyPage::Full(walk.resolve_full().await?));
    }
    let mut page = finish_page(
        requested_thread_id,
        root_rollout_id,
        CursorScope::Turns,
        rows,
        page_size,
        Ok,
    )?;
    page.items_revision = items_revision;
    Ok(LazyPage::Page(page, walk.into_lineage()))
}

/// Pages creation-ordered items across native history-base segments on demand.
pub(super) async fn page_lazy_item_rows(
    store: &super::super::LocalThreadStore,
    params: &ListItemsParams,
    require_lookahead: bool,
) -> ThreadStoreResult<LazyPage<StoredThreadItemRow>> {
    debug_assert!(require_lookahead || params.page_size == 1);
    let mut walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let root_rollout_id = walk.root_rollout_id();
    let cursor_text = match params.position.as_ref() {
        Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
        Some(ListItemsPosition::ItemAnchor { .. }) => {
            return Ok(LazyPage::Full(walk.resolve_full().await?));
        }
        None => None,
    };
    let cursor = parse_cursor(
        cursor_text,
        params.thread_id,
        root_rollout_id,
        CursorScope::ItemsByCreatedAtOrdinal,
    )?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let certificate = match params.turn_id.as_deref() {
        Some(turn_id) => {
            certified_item_lower_bound(&mut transaction, root_rollout_id, walk.root_path(), turn_id)
                .await?
        }
        None => None,
    };
    let mut found_cursor = cursor.is_none();
    let mut queried_segment = false;
    let mut rows = Vec::new();
    loop {
        match walk.next_older().await? {
            WalkStep::FullResolution => {
                drop(transaction);
                return Ok(LazyPage::Full(walk.resolve_full().await?));
            }
            WalkStep::End => break,
            WalkStep::Segment => {}
        }
        let segment = walk.current();
        if !found_cursor {
            if !segment.contains_ordinal(cursor.as_ref().expect("cursor exists").rollout_ordinal) {
                continue;
            }
            found_cursor = true;
        }
        let Some(segment_cursor) = lazy_segment_cursor(
            segment,
            params.thread_id,
            root_rollout_id,
            CursorScope::ItemsByCreatedAtOrdinal,
            if queried_segment { None } else { cursor_text },
        )?
        else {
            continue;
        };
        let lineage = walk.snapshot();
        let mut segment_params = params.clone();
        segment_params.position = segment_cursor.map(ListItemsPosition::Cursor);
        segment_params.page_size = params.page_size + 1 - rows.len();
        let page =
            page_item_rows_with_connection(&mut transaction, &lineage, &segment_params).await?;
        queried_segment = true;
        rows.extend(page.rows);
        if rows.len() > params.page_size || (!require_lookahead && !rows.is_empty()) {
            break;
        }
        if certificate.as_ref().is_some_and(|proof| {
            proof
                .minimum
                .is_none_or(|minimum| minimum >= segment.start_ordinal())
        }) {
            break;
        }
    }
    if !found_cursor {
        return Err(invalid_cursor("position outside thread lineage"));
    }
    if let Some(proof) = &certificate
        && !proof
            .page_is_current(store, params.thread_id, &walk)
            .await?
    {
        drop(transaction);
        return Ok(LazyPage::Full(walk.resolve_full().await?));
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(LazyPage::Page(
        finish_page(
            params.thread_id,
            root_rollout_id,
            CursorScope::ItemsByCreatedAtOrdinal,
            rows,
            params.page_size,
            Ok,
        )?,
        walk.into_lineage(),
    ))
}

/// Uses a complete root certificate to seek an ascending turn page without older files.
pub(super) async fn page_certified_ascending_item_rows(
    store: &super::super::LocalThreadStore,
    params: &ListItemsParams,
) -> ThreadStoreResult<LazyPage<StoredThreadItemRow>> {
    let mut walk = HistoryPageWalk::new(store, params.thread_id).await?;
    let root_rollout_id = walk.root_rollout_id();
    let cursor_text = match params.position.as_ref() {
        Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
        Some(ListItemsPosition::ItemAnchor { .. }) => {
            return Ok(LazyPage::Full(walk.resolve_full().await?));
        }
        None => None,
    };
    let cursor = parse_cursor(
        cursor_text,
        params.thread_id,
        root_rollout_id,
        CursorScope::ItemsByCreatedAtOrdinal,
    )?;
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let Some(proof) = certified_item_lower_bound(
        &mut transaction,
        root_rollout_id,
        walk.root_path(),
        params.turn_id.as_deref().expect("turn-filtered page"),
    )
    .await?
    else {
        drop(transaction);
        return Ok(LazyPage::Full(walk.resolve_full().await?));
    };
    let seek = cursor
        .as_ref()
        .map(|cursor| cursor.rollout_ordinal)
        .or(proof.minimum);
    loop {
        match walk.next_older().await? {
            WalkStep::FullResolution => {
                drop(transaction);
                return Ok(LazyPage::Full(walk.resolve_full().await?));
            }
            WalkStep::End => break,
            WalkStep::Segment => {}
        }
        if seek.is_none_or(|ordinal| walk.current().start_ordinal() <= ordinal) {
            break;
        }
    }
    let lineage = walk.snapshot();
    let page = page_item_rows_with_connection(&mut transaction, &lineage, params).await?;
    if !proof
        .page_is_current(store, params.thread_id, &walk)
        .await?
    {
        drop(transaction);
        return Ok(LazyPage::Full(walk.resolve_full().await?));
    }
    transaction.commit().await.map_err(thread_history_error)?;
    Ok(LazyPage::Page(page, walk.into_lineage()))
}

// The temporary lineage contains this segment and its newer shadowing segments only.
// Positioning at its upper bound makes the existing SQL query exactly this segment.
fn lazy_segment_cursor(
    segment: &RolloutLineageSegment,
    requested_thread_id: ThreadId,
    root_rollout_id: RolloutId,
    scope: CursorScope,
    original: Option<&str>,
) -> ThreadStoreResult<Option<Option<String>>> {
    if let Some(original) = original {
        return Ok(Some(Some(original.to_string())));
    }
    let Some(end) = segment.end_ordinal() else {
        return Ok(Some(None));
    };
    let Some(last) = end
        .checked_sub(1)
        .filter(|last| *last >= segment.start_ordinal())
    else {
        return Ok(None);
    };
    Ok(Some(Some(serialize_cursor(
        requested_thread_id,
        root_rollout_id,
        scope,
        sqlite_integer(last)?,
        /*include_anchor*/ true,
    )?)))
}

#[derive(Clone, Copy)]
enum UpdateOrdinalBoundary {
    After(u64),
    Before(u64),
}

#[derive(Clone, Copy)]
enum HistoryOrdinalColumn {
    Rollout,
    UpdatedAt,
}

impl HistoryOrdinalColumn {
    fn push(self, query: &mut QueryBuilder<Sqlite>) {
        query.push(match self {
            Self::Rollout => "rollout_ordinal",
            Self::UpdatedAt => "updated_at_ordinal",
        });
    }
}

fn push_update_ordinal_boundary(
    query: &mut QueryBuilder<Sqlite>,
    boundary: UpdateOrdinalBoundary,
) -> ThreadStoreResult<()> {
    match boundary {
        UpdateOrdinalBoundary::After(ordinal) => {
            query
                .push(" AND updated_at_ordinal > ")
                .push_bind(sqlite_integer(ordinal)?);
        }
        UpdateOrdinalBoundary::Before(ordinal) => {
            query
                .push(" AND updated_at_ordinal < ")
                .push_bind(sqlite_integer(ordinal)?);
        }
    }
    Ok(())
}

pub(super) fn validate_page_size(page_size: usize) -> ThreadStoreResult<()> {
    if page_size == 0 {
        return Err(ThreadStoreError::InvalidRequest {
            message: "page size must be positive".to_string(),
        });
    }
    let limit = page_size.checked_add(1).ok_or_else(page_size_too_large)?;
    i64::try_from(limit).map_err(|_| page_size_too_large())?;
    Ok(())
}

fn push_items_revision(query: &mut QueryBuilder<Sqlite>, segment: &RolloutLineageSegment) {
    // Realtime history disqualifies saved metadata even when ordinary items are unchanged.
    query
        .push(
            r#"(SELECT items_revision || CASE WHEN EXISTS (
                    SELECT 1 FROM thread_realtime_items WHERE thread_id = s.thread_id
                ) THEN ':r' ELSE '' END
                FROM thread_history_projection_state AS s
                WHERE items_revision_byte_offset = next_rollout_byte_offset
                  AND next_rollout_byte_offset >= 0 AND next_rollout_byte_offset < "#,
        )
        .push_bind(super::INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET)
        .push(" AND thread_id = ")
        .push_bind(segment.rollout_id().to_string())
        .push(") AS items_revision");
}

/// Both cursors use one SQLite snapshot. Only a standalone rollout can use
/// unfiltered ordinal seeks; shared sources need the page readers' visibility checks.
pub(super) async fn history_head_from_lineage(
    connection: &mut sqlx::SqliteConnection,
    lineage: &RolloutLineage,
    params: &ListItemsParams,
) -> ThreadStoreResult<ThreadHistoryHead> {
    let thread_id = params.thread_id;
    if standalone_metadata_source(lineage, thread_id).await {
        let segment = &lineage.segments()[0];
        let mut query = QueryBuilder::new(
            "SELECT (SELECT MAX(rollout_ordinal) FROM thread_turns WHERE thread_id = ",
        );
        query.push_bind(segment.rollout_id().to_string());
        push_segment_range(&mut query, segment, HistoryOrdinalColumn::Rollout)?;
        query
            .push("), (SELECT MAX(rollout_ordinal) FROM thread_items WHERE thread_id = ")
            .push_bind(segment.rollout_id().to_string());
        push_segment_range(&mut query, segment, HistoryOrdinalColumn::Rollout)?;
        query.push("), ");
        push_items_revision(&mut query, segment);
        let (turn, item, revision) = query
            .build_query_as::<(Option<i64>, Option<i64>, Option<String>)>()
            .fetch_one(&mut *connection)
            .await?;
        let cursor = |scope, ordinal| {
            serialize_cursor(
                thread_id,
                lineage.root_rollout_id(),
                scope,
                ordinal,
                /*include_anchor*/ true,
            )
        };
        return Ok(ThreadHistoryHead {
            turns_backwards_cursor: turn
                .map(|ordinal| cursor(CursorScope::Turns, ordinal))
                .transpose()?,
            items_backwards_cursor: item
                .map(|ordinal| cursor(CursorScope::ItemsByCreatedAtOrdinal, ordinal))
                .transpose()?,
            items_revision: turn.and(revision),
        });
    }
    let turns = page_turn_rows_with_connection(
        connection,
        lineage,
        &ListTurnsParams {
            thread_id,
            include_archived: params.include_archived,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::NotLoaded,
        },
        TurnReadOptions::default(),
    )
    .await?;
    let items = page_item_rows_with_connection(connection, lineage, params).await?;
    Ok(ThreadHistoryHead {
        turns_backwards_cursor: turns.backwards_cursor,
        items_backwards_cursor: items.backwards_cursor,
        items_revision: None,
    })
}

pub(super) async fn page_turn_rows(
    pool: &sqlx::SqlitePool,
    lineage: &RolloutLineage,
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
) -> ThreadStoreResult<SegmentPage<StoredTurnRow>> {
    let mut connection = pool.acquire().await.map_err(thread_history_error)?;
    page_turn_rows_with_connection(&mut connection, lineage, params, options).await
}

/// A certified projection can combine several physical sources into one synthetic segment.
/// Only expose a metadata position when the physical head itself is standalone.
async fn standalone_metadata_source(lineage: &RolloutLineage, thread_id: ThreadId) -> bool {
    let path = lineage.leaf_path();
    let [segment] = lineage.segments() else {
        return false;
    };
    if lineage.root_rollout_id() != thread_id
        || segment.rollout_id() != thread_id
        || lineage.has_attached_visibility
        || segment.filters_items()
        || segment.uses_fork_boundary
        || segment.uses_history_base
        || segment.start_ordinal() > 1
        || segment.end_ordinal().is_some()
        || path.extension().is_none_or(|ext| ext != "jsonl")
    {
        return false;
    }
    let Ok(head) = super::super::rollout_lineage::read_native_rollout_head(path).await else {
        return false;
    };
    let meta = &head.session_meta.meta;
    meta.id == thread_id
        && head.session_meta_ordinal == Some(0)
        && head.leading_reference.is_none()
        && meta.history_base.is_none()
        && meta.forked_from_id.is_none()
        && !meta.attached_thread
        && meta.subagent_history_start_ordinal.is_none()
        && !matches!(
            meta.source,
            codex_protocol::protocol::SessionSource::SubAgent(_)
        )
}

async fn page_turn_rows_with_connection(
    connection: &mut sqlx::SqliteConnection,
    lineage: &RolloutLineage,
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
) -> ThreadStoreResult<SegmentPage<StoredTurnRow>> {
    let ListTurnsParams {
        thread_id: requested_thread_id,
        page_size,
        sort_direction: direction,
        items_view,
        ..
    } = *params;
    let turn_id = options.turn_id;
    let read_revision = (options.include_sources
        || matches!(items_view, StoredTurnItemsView::NotLoaded))
        && standalone_metadata_source(lineage, requested_thread_id).await;
    let include_metadata = options.include_sources && read_revision;
    let ordinal_column = HistoryOrdinalColumn::Rollout;
    let root_rollout_id = lineage.root_rollout_id();
    let cursor = parse_cursor(
        params.cursor.as_deref(),
        requested_thread_id,
        lineage.root_rollout_id(),
        CursorScope::Turns,
    )?;
    let mut rows = Vec::new();
    let mut items_revision = None;
    for (segment_index, segment, segment_cursor) in
        segments_from_cursor(lineage, direction, cursor.as_ref())?
    {
        let remaining = remaining_limit(page_size, rows.len())?;
        if remaining == 0 {
            break;
        }
        let mut query = QueryBuilder::<Sqlite>::new("");
        if matches!(items_view, StoredTurnItemsView::Summary) {
            query.push("WITH page_turns AS (");
        }
        query.push(
            r#"SELECT
    turn_id,
    client_turn_id,
    root_turn_id,
    rollout_ordinal,
    status,
    error_json,
    started_at,
    completed_at,
    duration_ms,
    first_user_item_id,
    final_agent_item_id,
"#,
        );
        if include_metadata {
            // Match metadata to the same projected history as the turn summary.
            query.push(
                "CASE WHEN status = 'completed' AND rollout_ordinal < rollout_end_ordinal
                  AND NOT EXISTS (SELECT 1 FROM thread_realtime_items WHERE thread_id = thread_turns.thread_id)
                  AND NOT EXISTS (SELECT 1 FROM thread_items
                                  WHERE thread_id = thread_turns.thread_id AND turn_id = thread_turns.turn_id
                                    AND updated_at_ordinal > thread_turns.rollout_end_ordinal)
                  THEN rollout_end_ordinal END",
            );
        } else {
            query.push("NULL");
        }
        query.push(" AS metadata_position");
        if read_revision {
            // SQLite evaluates this uncorrelated lookup once, in the turn rows' read snapshot.
            query.push(", ");
            push_items_revision(&mut query, segment);
        }
        query
            .push(" FROM thread_turns WHERE thread_id = ")
            .push_bind(segment.rollout_id().to_string());
        if let Some(turn_id) = turn_id {
            query.push(" AND turn_id = ").push_bind(turn_id);
        }
        push_segment_range(&mut query, segment, ordinal_column)?;
        push_newer_turn_shadow_predicates(
            &mut query,
            segment,
            &lineage.segments()[segment_index + 1..],
        )?;
        push_cursor_clause(&mut query, direction, segment_cursor, ordinal_column)?;
        push_order_and_limit(&mut query, direction, remaining, ordinal_column);
        if matches!(items_view, StoredTurnItemsView::Summary) {
            query.push(
                r#"
)
SELECT
    page_turns.*,
    first_user.turn_id AS summary_first_user_turn_id,
    first_user.item_id AS summary_first_user_item_id,
    first_user.rollout_ordinal AS summary_first_user_rollout_ordinal,
    first_user.updated_at_ordinal AS summary_first_user_updated_at_ordinal,
    first_user.created_at_ms AS summary_first_user_created_at_ms,
    first_user.started_at_ms AS summary_first_user_started_at_ms,
    first_user.completed_at_ms AS summary_first_user_completed_at_ms,
    first_user.item_json AS summary_first_user_item_json,
    final_agent.turn_id AS summary_final_agent_turn_id,
    final_agent.item_id AS summary_final_agent_item_id,
    final_agent.rollout_ordinal AS summary_final_agent_rollout_ordinal,
    final_agent.updated_at_ordinal AS summary_final_agent_updated_at_ordinal,
    final_agent.created_at_ms AS summary_final_agent_created_at_ms,
    final_agent.started_at_ms AS summary_final_agent_started_at_ms,
    final_agent.completed_at_ms AS summary_final_agent_completed_at_ms,
    final_agent.item_json AS summary_final_agent_item_json
FROM page_turns
LEFT JOIN thread_items AS first_user
  ON first_user.thread_id =
                "#,
            );
            push_summary_item_join(&mut query, segment, "first_user", "first_user_item_id")?;
            query.push(
                r#"
LEFT JOIN thread_items AS final_agent
  ON final_agent.thread_id =
                "#,
            );
            push_summary_item_join(&mut query, segment, "final_agent", "final_agent_item_id")?;
            let order = match direction {
                SortDirection::Asc => "ASC",
                SortDirection::Desc => "DESC",
            };
            query
                .push(" ORDER BY page_turns.rollout_ordinal ")
                .push(order);
        }
        let segment_rows = query
            .build()
            .fetch_all(&mut *connection)
            .await
            .map_err(thread_history_error)?;
        if read_revision && let Some(row) = segment_rows.first() {
            items_revision = row.try_get("items_revision")?;
        }
        rows.extend(segment_rows.into_iter().map(|row| (segment, row)));
        if turn_id.is_some() && !rows.is_empty() {
            break;
        }
    }
    let mut page = finish_page(
        requested_thread_id,
        root_rollout_id,
        CursorScope::Turns,
        rows,
        page_size,
        |(segment, row)| {
            let summary_items = if matches!(items_view, StoredTurnItemsView::Summary) {
                StoredSummaryColumns::from_row(&row)?.into_stored_items()?
            } else {
                Vec::new()
            };
            for item in &summary_items {
                validate_update_owner(lineage, segment, item.updated_at_ordinal)?;
            }
            let mut turn = stored_turn_row(row)?;
            turn.summary_items = summary_items
                .into_iter()
                .filter_map(|item| match segment.allows_stored_item(&item) {
                    Ok(true) => Some(Ok(item)),
                    Ok(false) => None,
                    Err(err) => Some(Err(err)),
                })
                .collect::<ThreadStoreResult<Vec<_>>>()?;
            Ok(turn)
        },
    )?;
    page.items_revision = items_revision;
    Ok(page)
}

/// Reads a complete legacy projection without resolving its immutable predecessors.
pub(super) async fn page_indexed_turn_rows(
    pool: &sqlx::SqlitePool,
    requested_thread_id: ThreadId,
    cursor: Option<&str>,
    page_size: usize,
    direction: SortDirection,
) -> ThreadStoreResult<SegmentPage<StoredTurnRow>> {
    let cursor = parse_cursor(
        cursor,
        requested_thread_id,
        requested_thread_id,
        CursorScope::Turns,
    )?;
    if !cursor_belongs_to_requested_projection(
        pool,
        requested_thread_id,
        CursorScope::Turns,
        cursor.as_ref(),
    )
    .await?
    {
        return Err(invalid_cursor("unknown projected turn"));
    }

    let mut query = QueryBuilder::<Sqlite>::new(
        r#"
SELECT
    turn_id,
    client_turn_id,
    NULL AS metadata_position,
    root_turn_id,
    rollout_ordinal,
    status,
    error_json,
    started_at,
    completed_at,
    duration_ms,
    first_user_item_id,
    final_agent_item_id
FROM thread_turns
WHERE thread_id =
        "#,
    );
    query.push_bind(requested_thread_id.to_string());
    query.push(
        r#"
 AND (
    turn_id NOT LIKE 'rollout-%'
    OR rollout_end_ordinal IS NOT NULL
    OR EXISTS (
        SELECT 1
        FROM thread_items
        WHERE thread_items.thread_id = thread_turns.thread_id
          AND thread_items.turn_id = thread_turns.turn_id
    )
 )
        "#,
    );
    push_cursor_clause(
        &mut query,
        direction,
        cursor.as_ref(),
        HistoryOrdinalColumn::Rollout,
    )?;
    push_order_and_limit(
        &mut query,
        direction,
        remaining_limit(page_size, /*row_count*/ 0)?,
        HistoryOrdinalColumn::Rollout,
    );
    let rows = query
        .build()
        .fetch_all(pool)
        .await
        .map_err(thread_history_error)?;
    finish_page(
        requested_thread_id,
        requested_thread_id,
        CursorScope::Turns,
        rows,
        page_size,
        stored_turn_row,
    )
}

/// Reads items belonging to a complete legacy projection without expanding its lineage.
pub(super) async fn page_indexed_item_rows(
    pool: &sqlx::SqlitePool,
    rollout_id: RolloutId,
    params: &ListItemsParams,
) -> ThreadStoreResult<SegmentPage<StoredThreadItemRow>> {
    if params.sort_key != ItemSortKey::CreatedAtOrdinal
        || params.after_updated_at_ordinal.is_some()
        || params.before_updated_at_ordinal.is_some()
        || params.item_ids.is_some()
    {
        return Err(ThreadStoreError::InvalidRequest {
            message: "legacy projected items support creation-order paging without update boundaries or item IDs".to_string(),
        });
    }
    let scope = CursorScope::ItemsByCreatedAtOrdinal;
    let cursor = if let Some((turn_id, item_id)) = item_anchor(params)? {
        let ordinal = sqlx::query_scalar::<_, i64>(
            "SELECT rollout_ordinal FROM thread_items WHERE thread_id = ? AND turn_id = ? AND item_id = ?",
        )
        .bind(rollout_id.to_string())
        .bind(turn_id)
        .bind(item_id)
        .fetch_optional(pool)
        .await
        .map_err(thread_history_error)?
        .ok_or_else(invalid_item_anchor)?;
        Some(HistoryCursor {
            requested_thread_id: params.thread_id,
            root_rollout_id: rollout_id,
            rollout_ordinal: u64::try_from(ordinal).map_err(thread_history_error)?,
            include_anchor: false,
            scope: scope.clone(),
        })
    } else {
        let cursor = match params.position.as_ref() {
            Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
            Some(ListItemsPosition::ItemAnchor { .. }) | None => None,
        };
        parse_cursor(cursor, params.thread_id, rollout_id, scope.clone())?
    };
    if !cursor_belongs_to_requested_projection(pool, rollout_id, scope, cursor.as_ref()).await? {
        return Err(invalid_cursor("unknown projected item"));
    }

    let mut query = QueryBuilder::<Sqlite>::new(
        r#"
SELECT turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json
FROM thread_items
WHERE thread_id =
        "#,
    );
    query.push_bind(rollout_id.to_string());
    if let Some(turn_id) = params.turn_id.as_deref() {
        query.push(" AND turn_id = ").push_bind(turn_id);
    }
    push_cursor_clause(
        &mut query,
        params.sort_direction,
        cursor.as_ref(),
        HistoryOrdinalColumn::Rollout,
    )?;
    push_order_and_limit(
        &mut query,
        params.sort_direction,
        remaining_limit(params.page_size, /*row_count*/ 0)?,
        HistoryOrdinalColumn::Rollout,
    );
    let rows = query
        .build()
        .fetch_all(pool)
        .await
        .map_err(thread_history_error)?;
    finish_page(
        params.thread_id,
        rollout_id,
        CursorScope::ItemsByCreatedAtOrdinal,
        rows,
        params.page_size,
        stored_thread_item_row,
    )
}

async fn cursor_belongs_to_requested_projection(
    pool: &sqlx::SqlitePool,
    requested_thread_id: ThreadId,
    scope: CursorScope,
    cursor: Option<&HistoryCursor>,
) -> ThreadStoreResult<bool> {
    let Some(cursor) = cursor else {
        return Ok(true);
    };
    let query = match scope {
        CursorScope::Turns => {
            "SELECT 1 FROM thread_turns WHERE thread_id = ? AND rollout_ordinal = ? LIMIT 1"
        }
        CursorScope::ItemsByCreatedAtOrdinal => {
            "SELECT 1 FROM thread_items WHERE thread_id = ? AND rollout_ordinal = ? LIMIT 1"
        }
        CursorScope::ItemsByUpdatedAtOrdinal => {
            "SELECT 1 FROM thread_items WHERE thread_id = ? AND updated_at_ordinal = ? LIMIT 1"
        }
    };
    Ok(sqlx::query_scalar::<_, i64>(query)
        .bind(requested_thread_id.to_string())
        .bind(sqlite_integer(cursor.rollout_ordinal)?)
        .fetch_optional(pool)
        .await
        .map_err(thread_history_error)?
        .is_some())
}

fn push_newer_turn_shadow_predicates(
    query: &mut QueryBuilder<Sqlite>,
    segment: &RolloutLineageSegment,
    newer_segments: &[RolloutLineageSegment],
) -> ThreadStoreResult<()> {
    for newer_segment in newer_segments {
        // One thread cannot shadow itself because `(thread_id, turn_id)` is unique in SQLite.
        if newer_segment.rollout_id() == segment.rollout_id() {
            continue;
        }
        query
            .push(" AND NOT EXISTS (SELECT 1 FROM thread_turns AS newer_turn WHERE newer_turn.thread_id = ")
            .push_bind(newer_segment.rollout_id().to_string())
            .push(" AND newer_turn.turn_id = thread_turns.turn_id AND newer_turn.rollout_ordinal >= ")
            .push_bind(sqlite_integer(newer_segment.start_ordinal())?);
        if let Some(end_ordinal) = newer_segment.end_ordinal() {
            query
                .push(" AND newer_turn.rollout_ordinal < ")
                .push_bind(sqlite_integer(end_ordinal)?);
        }
        query.push(")");
    }
    Ok(())
}

fn push_summary_item_join(
    query: &mut QueryBuilder<Sqlite>,
    segment: &RolloutLineageSegment,
    alias: &str,
    item_id_column: &str,
) -> ThreadStoreResult<()> {
    query
        .push_bind(segment.rollout_id().to_string())
        .push(" AND ")
        .push(alias)
        .push(".turn_id = page_turns.turn_id AND ")
        .push(alias)
        .push(".item_id = page_turns.")
        .push(item_id_column)
        .push(" AND ")
        .push(alias)
        .push(".rollout_ordinal >= ")
        .push_bind(sqlite_integer(segment.start_ordinal())?);
    if let Some(end_ordinal) = segment.end_ordinal() {
        query
            .push(" AND ")
            .push(alias)
            .push(".rollout_ordinal < ")
            .push_bind(sqlite_integer(end_ordinal)?);
    }
    Ok(())
}

pub(super) async fn page_item_rows(
    pool: &sqlx::SqlitePool,
    lineage: &RolloutLineage,
    params: &ListItemsParams,
) -> ThreadStoreResult<SegmentPage<StoredThreadItemRow>> {
    let mut connection = pool.acquire().await.map_err(thread_history_error)?;
    page_item_rows_with_connection(&mut connection, lineage, params).await
}

pub(super) async fn page_item_rows_with_connection(
    connection: &mut sqlx::SqliteConnection,
    lineage: &RolloutLineage,
    params: &ListItemsParams,
) -> ThreadStoreResult<SegmentPage<StoredThreadItemRow>> {
    let anchor = item_anchor(params)?;
    let cursor = match params.position.as_ref() {
        Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
        Some(ListItemsPosition::ItemAnchor { .. }) | None => None,
    };
    let update_boundary = match (
        params.after_updated_at_ordinal,
        params.before_updated_at_ordinal,
    ) {
        (Some(_), Some(_)) => {
            return Err(ThreadStoreError::InvalidRequest {
                message: "after and before update ordinals are mutually exclusive".to_string(),
            });
        }
        (Some(ordinal), None) => Some(UpdateOrdinalBoundary::After(ordinal)),
        (None, Some(ordinal)) => Some(UpdateOrdinalBoundary::Before(ordinal)),
        (None, None) => None,
    };
    if anchor.is_some()
        && (params.sort_key != ItemSortKey::CreatedAtOrdinal || update_boundary.is_some())
    {
        return Err(ThreadStoreError::InvalidRequest {
            message: "item anchors require creation-order paging without an update boundary"
                .to_string(),
        });
    }
    if matches!(params.sort_key, ItemSortKey::UpdatedAtOrdinal) {
        let Some(update_boundary) = update_boundary else {
            return Err(ThreadStoreError::InvalidRequest {
                message: "update-ordinal item sorting requires an update boundary".to_string(),
            });
        };
        return page_updated_item_rows(connection, lineage, params, cursor, update_boundary).await;
    }
    let cursor = if let Some((turn_id, anchor_item_id)) = anchor {
        let mut anchor = None;
        for segment in lineage.segments() {
            let mut query = QueryBuilder::<Sqlite>::new(
                "SELECT turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json FROM thread_items WHERE thread_id = ",
            );
            query.push_bind(segment.rollout_id().to_string());
            query.push(" AND item_id = ").push_bind(anchor_item_id);
            push_segment_range(&mut query, segment, HistoryOrdinalColumn::Rollout)?;
            query.push(" AND turn_id = ").push_bind(turn_id);
            if let Some(row) = query
                .build()
                .fetch_optional(&mut *connection)
                .await
                .map_err(thread_history_error)?
            {
                let row = stored_thread_item_row(row)?;
                validate_update_owner(lineage, segment, row.item.updated_at_ordinal)?;
                // Fork filters hide items as well as their eligibility as pagination anchors.
                if segment.allows_stored_item(&row.item)? {
                    anchor = Some(row.position.rollout_ordinal);
                    break;
                }
            }
        }
        Some(HistoryCursor {
            requested_thread_id: params.thread_id,
            root_rollout_id: lineage.root_rollout_id(),
            rollout_ordinal: u64::try_from(anchor.ok_or_else(invalid_item_anchor)?)
                .map_err(thread_history_error)?,
            include_anchor: false,
            scope: CursorScope::ItemsByCreatedAtOrdinal,
        })
    } else {
        parse_cursor(
            cursor,
            params.thread_id,
            lineage.root_rollout_id(),
            CursorScope::ItemsByCreatedAtOrdinal,
        )?
    };
    let ordinal_column = HistoryOrdinalColumn::Rollout;
    let mut rows = Vec::new();
    for (_, segment, segment_cursor) in
        segments_from_cursor(lineage, params.sort_direction, cursor.as_ref())?
    {
        let remaining = remaining_limit(params.page_size, rows.len())?;
        if remaining == 0 {
            break;
        }
        let mut query = QueryBuilder::<Sqlite>::new(
            r#"
SELECT turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json
FROM thread_items"#,
        );
        if params.item_ids.is_some() {
            // Seek each requested ID instead of scanning the turn in rollout order.
            query.push(" INDEXED BY sqlite_autoindex_thread_items_1");
        } else if params.turn_id.is_some() && update_boundary.is_none() {
            // A thread-wide index can scan earlier turns when a turn's final page is underfilled.
            query.push(" INDEXED BY idx_thread_items_by_turn_page");
        }
        query
            .push(" WHERE thread_id = ")
            .push_bind(segment.rollout_id().to_string());
        push_segment_range(&mut query, segment, ordinal_column)?;
        if let Some(update_boundary) = update_boundary {
            push_segment_range(&mut query, segment, HistoryOrdinalColumn::UpdatedAt)?;
            push_update_ordinal_boundary(&mut query, update_boundary)?;
        }
        if let Some(turn_id) = params.turn_id.as_deref() {
            query.push(" AND turn_id = ").push_bind(turn_id);
        }
        if let Some(item_ids) = params.item_ids.as_deref() {
            query.push(" AND item_id IN (");
            let mut ids = query.separated(", ");
            for item_id in item_ids {
                ids.push_bind(item_id);
            }
            ids.push_unseparated(")");
        }
        push_cursor_clause(
            &mut query,
            params.sort_direction,
            segment_cursor,
            ordinal_column,
        )?;
        push_order_and_limit(
            &mut query,
            params.sort_direction,
            if segment.filters_items() {
                i64::MAX
            } else {
                remaining
            },
            ordinal_column,
        );
        append_visible_items(
            connection,
            &mut query,
            lineage,
            segment,
            params.page_size,
            &mut rows,
        )
        .await?;
    }
    finish_page(
        params.thread_id,
        lineage.root_rollout_id(),
        CursorScope::ItemsByCreatedAtOrdinal,
        rows,
        params.page_size,
        stored_thread_item_row,
    )
}

async fn page_updated_item_rows(
    connection: &mut sqlx::SqliteConnection,
    lineage: &RolloutLineage,
    params: &ListItemsParams,
    cursor: Option<&str>,
    update_boundary: UpdateOrdinalBoundary,
) -> ThreadStoreResult<SegmentPage<StoredThreadItemRow>> {
    let cursor = parse_cursor(
        cursor,
        params.thread_id,
        lineage.root_rollout_id(),
        CursorScope::ItemsByUpdatedAtOrdinal,
    )?;
    let ordinal_column = HistoryOrdinalColumn::UpdatedAt;
    let mut rows = Vec::new();
    for (_, segment, segment_cursor) in
        segments_from_cursor(lineage, params.sort_direction, cursor.as_ref())?
    {
        let remaining = remaining_limit(params.page_size, rows.len())?;
        if remaining == 0 {
            break;
        }
        let mut query = QueryBuilder::<Sqlite>::new(
            r#"
SELECT turn_id, item_id, updated_at_ordinal AS rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json
FROM thread_items
WHERE thread_id =
        "#,
        );
        query.push_bind(segment.rollout_id().to_string());
        push_segment_range(&mut query, segment, ordinal_column)?;
        push_update_ordinal_boundary(&mut query, update_boundary)?;
        if let Some(turn_id) = params.turn_id.as_deref() {
            query.push(" AND turn_id = ").push_bind(turn_id);
        }
        push_cursor_clause(
            &mut query,
            params.sort_direction,
            segment_cursor,
            ordinal_column,
        )?;
        push_order_and_limit(
            &mut query,
            params.sort_direction,
            if segment.filters_items() {
                i64::MAX
            } else {
                remaining
            },
            ordinal_column,
        );
        append_visible_items(
            connection,
            &mut query,
            lineage,
            segment,
            params.page_size,
            &mut rows,
        )
        .await?;
    }
    finish_page(
        params.thread_id,
        lineage.root_rollout_id(),
        CursorScope::ItemsByUpdatedAtOrdinal,
        rows,
        params.page_size,
        stored_thread_item_row,
    )
}

/// A projected payload may have changed after its creation segment rotated.
/// An ordinal past a fork cutoff, however, could select another owner's images.
pub(super) fn validate_update_owner(
    lineage: &RolloutLineage,
    source: &RolloutLineageSegment,
    updated_at_ordinal: u64,
) -> ThreadStoreResult<()> {
    if source.contains_ordinal(updated_at_ordinal)
        || lineage
            .segment_index_for_ordinal(updated_at_ordinal)
            .is_some_and(|index| lineage.segments()[index].thread_id() == source.thread_id())
    {
        return Ok(());
    }
    Err(ThreadStoreError::Conflict {
        message: "projected item update is outside its owner's selected history".to_string(),
    })
}

/// Fork filters can hide rows before the next visible item. Stream those rows
/// rather than fetching the entire segment for a single page.
async fn append_visible_items(
    connection: &mut sqlx::SqliteConnection,
    query: &mut QueryBuilder<Sqlite>,
    lineage: &RolloutLineage,
    segment: &RolloutLineageSegment,
    page_size: usize,
    rows: &mut Vec<SqliteRow>,
) -> ThreadStoreResult<()> {
    let mut cursor = query.build().fetch(connection);
    while let Some(row) = cursor.try_next().await.map_err(thread_history_error)? {
        if segment.filters_items() {
            let payload = serde_json::from_str(row.try_get::<&str, _>("item_json")?)
                .map_err(thread_history_error)?;
            if !segment.allows_thread_item(&payload) {
                continue;
            }
        }
        let updated_at_ordinal = row.try_get::<i64, _>("updated_at_ordinal")?;
        validate_update_owner(
            lineage,
            segment,
            u64::try_from(updated_at_ordinal).map_err(thread_history_error)?,
        )?;
        rows.push(row);
        if rows.len() > page_size {
            break;
        }
    }
    Ok(())
}

fn segments_from_cursor<'a>(
    lineage: &'a RolloutLineage,
    direction: SortDirection,
    cursor: Option<&'a HistoryCursor>,
) -> ThreadStoreResult<Vec<(usize, &'a RolloutLineageSegment, Option<&'a HistoryCursor>)>> {
    let segments = lineage.segments();
    if segments.is_empty() {
        return if cursor.is_some() {
            Err(invalid_cursor("position outside thread lineage"))
        } else {
            Ok(Vec::new())
        };
    }
    let cursor_index = cursor
        .map(|cursor| {
            let mut matching_indexes =
                segments.iter().enumerate().filter_map(|(index, segment)| {
                    segment
                        .contains_ordinal(cursor.rollout_ordinal)
                        .then_some(index)
                });
            let Some(index) = matching_indexes.next() else {
                return Err(invalid_cursor("position outside thread lineage"));
            };
            if matching_indexes.next().is_some() {
                return Err(invalid_cursor("ambiguous physical segment"));
            }
            Ok(index)
        })
        .transpose()?;
    let indexes: Vec<usize> = match direction {
        SortDirection::Asc => (cursor_index.unwrap_or(0)..segments.len()).collect(),
        SortDirection::Desc => {
            let end = cursor_index.unwrap_or_else(|| segments.len().saturating_sub(1));
            (0..=end).rev().collect()
        }
    };
    Ok(indexes
        .into_iter()
        .map(|index| {
            let segment_cursor = if Some(index) == cursor_index {
                cursor
            } else {
                None
            };
            (index, &segments[index], segment_cursor)
        })
        .collect())
}

fn push_segment_range(
    query: &mut QueryBuilder<Sqlite>,
    segment: &RolloutLineageSegment,
    ordinal_column: HistoryOrdinalColumn,
) -> ThreadStoreResult<()> {
    query.push(" AND ");
    ordinal_column.push(query);
    query
        .push(" >= ")
        .push_bind(sqlite_integer(segment.start_ordinal())?);
    if let Some(end_ordinal) = segment.end_ordinal() {
        query.push(" AND ");
        ordinal_column.push(query);
        query.push(" < ").push_bind(sqlite_integer(end_ordinal)?);
    }
    Ok(())
}

fn push_cursor_clause(
    query: &mut QueryBuilder<Sqlite>,
    direction: SortDirection,
    cursor: Option<&HistoryCursor>,
    ordinal_column: HistoryOrdinalColumn,
) -> ThreadStoreResult<()> {
    if let Some(cursor) = cursor {
        let comparator = match (direction, cursor.include_anchor) {
            (SortDirection::Asc, true) => ">=",
            (SortDirection::Asc, false) => ">",
            (SortDirection::Desc, true) => "<=",
            (SortDirection::Desc, false) => "<",
        };
        query.push(" AND ");
        ordinal_column.push(query);
        query
            .push(" ")
            .push(comparator)
            .push(" ")
            .push_bind(sqlite_integer(cursor.rollout_ordinal)?);
    }
    Ok(())
}

fn push_order_and_limit(
    query: &mut QueryBuilder<Sqlite>,
    direction: SortDirection,
    limit: i64,
    ordinal_column: HistoryOrdinalColumn,
) {
    let order = match direction {
        SortDirection::Asc => "ASC",
        SortDirection::Desc => "DESC",
    };
    query.push(" ORDER BY ");
    ordinal_column.push(query);
    query.push(" ").push(order).push(" LIMIT ").push_bind(limit);
}

fn remaining_limit(page_size: usize, row_count: usize) -> ThreadStoreResult<i64> {
    let limit = page_size
        .checked_add(1)
        .and_then(|limit| limit.checked_sub(row_count))
        .ok_or_else(page_size_too_large)?;
    i64::try_from(limit).map_err(|_| page_size_too_large())
}

fn finish_page<R, T: HasPosition>(
    requested_thread_id: ThreadId,
    root_rollout_id: RolloutId,
    scope: CursorScope,
    mut rows: Vec<R>,
    page_size: usize,
    decode: impl Fn(R) -> ThreadStoreResult<T>,
) -> ThreadStoreResult<SegmentPage<T>> {
    let has_more = rows.len() > page_size;
    // A lookahead payload can use a newer schema than the requested page.
    rows.truncate(page_size);
    let rows = rows
        .into_iter()
        .map(decode)
        .collect::<ThreadStoreResult<Vec<_>>>()?;
    let backwards_cursor = rows
        .first()
        .map(|row| {
            serialize_cursor(
                requested_thread_id,
                root_rollout_id,
                scope.clone(),
                row.position().rollout_ordinal,
                /*include_anchor*/ true,
            )
        })
        .transpose()?;
    let next_cursor = if has_more {
        rows.last()
            .map(|row| {
                serialize_cursor(
                    requested_thread_id,
                    root_rollout_id,
                    scope,
                    row.position().rollout_ordinal,
                    /*include_anchor*/ false,
                )
            })
            .transpose()?
    } else {
        None
    };
    Ok(SegmentPage {
        rows,
        items_revision: None,
        next_cursor,
        backwards_cursor,
    })
}

trait HasPosition {
    fn position(&self) -> PhysicalHistoryPosition;
}

impl HasPosition for StoredTurnRow {
    fn position(&self) -> PhysicalHistoryPosition {
        self.position
    }
}

impl HasPosition for StoredThreadItemRow {
    fn position(&self) -> PhysicalHistoryPosition {
        self.position
    }
}

fn sqlite_integer(value: u64) -> ThreadStoreResult<i64> {
    i64::try_from(value).map_err(|_| ThreadStoreError::InvalidRequest {
        message: "rollout ordinal exceeds SQLite integer range".to_string(),
    })
}

fn page_size_too_large() -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: "page size is too large".to_string(),
    }
}

fn item_anchor(params: &ListItemsParams) -> ThreadStoreResult<Option<(&str, &str)>> {
    let Some(ListItemsPosition::ItemAnchor { item_id }) = params.position.as_ref() else {
        return Ok(None);
    };
    if params.sort_key != ItemSortKey::CreatedAtOrdinal
        || params.after_updated_at_ordinal.is_some()
        || params.before_updated_at_ordinal.is_some()
    {
        return Err(ThreadStoreError::InvalidRequest {
            message: "item anchors require creation-order paging without an update watermark"
                .to_string(),
        });
    }
    let turn_id = params
        .turn_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ThreadStoreError::InvalidRequest {
            message: "turnId is required when cursor is an item anchor".to_string(),
        })?;
    if item_id.is_empty() {
        return Err(invalid_item_anchor());
    }
    Ok(Some((turn_id, item_id)))
}

fn invalid_item_anchor() -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: "cursor.itemId does not identify an item in the requested history scope"
            .to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn same_thread_segments_do_not_add_turn_shadow_queries() {
        let thread_id = ThreadId::new();
        let oldest = segment(thread_id, "oldest", /*start_ordinal*/ 1, Some(10));
        let newer = [
            segment(thread_id, "middle", /*start_ordinal*/ 10, Some(20)),
            segment(
                thread_id, "newest", /*start_ordinal*/ 20, /*end_ordinal_exclusive*/ None,
            ),
        ];
        let mut query = QueryBuilder::<Sqlite>::new("SELECT * FROM thread_turns WHERE 1 = 1");

        push_newer_turn_shadow_predicates(&mut query, &oldest, &newer)
            .expect("same-thread shadow predicates");

        assert_eq!(
            query.sql().as_str(),
            "SELECT * FROM thread_turns WHERE 1 = 1"
        );
    }

    #[test]
    fn forked_thread_segments_retain_turn_shadow_queries() {
        let parent_thread_id = ThreadId::new();
        let child_thread_id = ThreadId::new();
        let parent = segment(
            parent_thread_id,
            "parent",
            /*start_ordinal*/ 1,
            Some(10),
        );
        let newer = [
            segment(
                parent_thread_id,
                "parent-rotation",
                /*start_ordinal*/ 10,
                Some(20),
            ),
            segment(
                child_thread_id,
                "child",
                /*start_ordinal*/ 20,
                /*end_ordinal_exclusive*/ None,
            ),
        ];
        let mut query = QueryBuilder::<Sqlite>::new("SELECT * FROM thread_turns WHERE 1 = 1");

        push_newer_turn_shadow_predicates(&mut query, &parent, &newer)
            .expect("forked-thread shadow predicates");

        assert_eq!(query.sql().as_str().matches("NOT EXISTS").count(), 1);
        assert!(
            query
                .sql()
                .as_str()
                .contains("newer_turn.turn_id = thread_turns.turn_id")
        );
    }

    #[test]
    fn cursor_selects_same_thread_segment_by_ordinal_range() {
        let thread_id = ThreadId::default();
        let lineage = RolloutLineage::from_segments(
            thread_id,
            thread_id,
            PathBuf::from("second"),
            vec![
                segment(thread_id, "first", /*start_ordinal*/ 1, Some(10)),
                segment(thread_id, "second", /*start_ordinal*/ 10, Some(20)),
            ],
        );
        let cursor = HistoryCursor {
            requested_thread_id: thread_id,
            root_rollout_id: thread_id,
            rollout_ordinal: 12,
            include_anchor: false,
            scope: CursorScope::ItemsByCreatedAtOrdinal,
        };

        let segments =
            segments_from_cursor(&lineage, SortDirection::Asc, Some(&cursor)).expect("segments");

        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].1.rollout_path, PathBuf::from("second"));
        assert!(segments[0].2.is_some());
    }

    #[test]
    fn cursor_rejects_overlapping_same_thread_segments() {
        let thread_id = ThreadId::default();
        let lineage = RolloutLineage::from_segments(
            thread_id,
            thread_id,
            PathBuf::from("second"),
            vec![
                segment(thread_id, "first", /*start_ordinal*/ 1, Some(20)),
                segment(thread_id, "second", /*start_ordinal*/ 10, Some(30)),
            ],
        );
        let cursor = HistoryCursor {
            requested_thread_id: thread_id,
            root_rollout_id: thread_id,
            rollout_ordinal: 12,
            include_anchor: false,
            scope: CursorScope::ItemsByCreatedAtOrdinal,
        };

        let error = match segments_from_cursor(&lineage, SortDirection::Asc, Some(&cursor)) {
            Ok(_) => panic!("overlapping segments must be ambiguous"),
            Err(error) => error,
        };

        assert!(error.to_string().contains("ambiguous physical segment"));
    }

    fn segment(
        thread_id: ThreadId,
        path: &str,
        start_ordinal: u64,
        end_ordinal_exclusive: Option<u64>,
    ) -> RolloutLineageSegment {
        RolloutLineageSegment {
            thread_id,
            rollout_id: thread_id,
            segment_id: None,
            rollout_path: PathBuf::from(path),
            start_ordinal,
            physical_start_ordinal: start_ordinal,
            history_page_visible: true,
            history_page_start: None,
            end_ordinal_exclusive,
            jsonl_end_byte_offset: None,
            end_byte_offset: None,
            byte_boundary_recorded: false,
            physical_size: None,
            filter_texts: Vec::new(),
            goal_supervisor_provenance: Default::default(),
            uses_history_base: false,
            uses_fork_boundary: false,
        }
    }
}
