use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use codex_app_server_protocol::ThreadHistoryTurnMetadata;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::TurnStatus;
use codex_protocol::RolloutId;
use codex_protocol::ThreadId;
use codex_protocol::models::MessagePhase;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::RolloutItem;
use futures::TryStreamExt;
use serde::Deserialize;
use serde::Serialize;
use sqlx::Row;

use super::super::LocalThreadStore;
use super::super::rollout_lineage::RolloutLineage;
use super::super::rollout_lineage::RolloutLineageSegment;
use super::ImageHydration;
use super::TurnReadOptions;
use super::images::hydrate_projected_payloads;
use super::super::thread_rollout_resolver::ResolvedThreadRollout;
use super::TurnReadOptions;
use super::segment_paging::LazyPage;
use super::segment_paging::SegmentPage;
use super::segment_paging::certified_full_turn_items;
use super::segment_paging::certified_history_head;
use super::segment_paging::history_head_from_lineage;
use super::segment_paging::page_certified_ascending_item_rows;
use super::segment_paging::page_certified_item_rows;
use super::segment_paging::page_certified_single_owner_turn_rows;
use super::segment_paging::page_indexed_item_rows;
use super::segment_paging::page_indexed_turn_rows;
use super::segment_paging::page_item_rows;
use super::segment_paging::page_lazy_item_rows;
use super::segment_paging::page_lazy_turn_rows;
use super::segment_paging::page_turn_rows;
use super::segment_paging::validate_page_size;
use super::sqlite_integer;
use super::turn_lookup::find_source_turn;
use super::uncertified_items;
use super::uncertified_items::DiscoveredLineage;
use super::uncertified_items::ItemPayloads;
use super::uncertified_items::PageIndex;
use super::uncertified_items::SourceItemAnchor;
use super::uncertified_items::SourceScan;
use super::uncertified_items::SourceTurnEvent;
use super::uncertified_items::UncertifiedItemScan;
use super::uncertified_items::overflow::AnchorQuery;
use crate::ItemPage;
use crate::ListItemsParams;
use crate::ListItemsPosition;
use crate::ListTurnsParams;
use crate::StoredThreadItem;
use crate::StoredTurn;
use crate::StoredTurnError;
use crate::StoredTurnItemsView;
use crate::StoredTurnStatus;
use crate::ThreadHistoryHead;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;
use crate::TurnPage;

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;

#[cfg(test)]
static SOURCE_ITEM_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, std::sync::Arc<SourceItemPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

/// A one-shot barrier before validating the sources used for an item page.
#[cfg(test)]
struct SourceItemPause {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(test)]
fn inject_source_item_pause(thread_id: ThreadId) -> std::sync::Arc<SourceItemPause> {
    let pause = std::sync::Arc::new(SourceItemPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    SOURCE_ITEM_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, pause.clone());
    pause
}

#[cfg(test)]
async fn pause_source_item_before_revalidation(thread_id: ThreadId) {
    let pause = SOURCE_ITEM_PAUSES.lock().unwrap().remove(&thread_id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(super) enum CursorScope {
    Turns,
    ItemsByCreatedAtOrdinal,
    ItemsByUpdatedAtOrdinal,
}

/// A history position bound to one logical thread and its selected physical rollout.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HistoryCursor {
    pub requested_thread_id: ThreadId,
    pub root_rollout_id: RolloutId,
    pub rollout_ordinal: u64,
    pub include_anchor: bool,
    pub scope: CursorScope,
}

#[derive(Clone, Copy)]
pub(super) struct PhysicalHistoryPosition {
    pub rollout_ordinal: i64,
}

pub(super) struct StoredTurnRow {
    pub metadata_position: Option<i64>,
    pub position: PhysicalHistoryPosition,
    pub turn_id: String,
    pub client_turn_id: Option<String>,
    pub root_turn_id: Option<String>,
    pub status: StoredTurnStatus,
    pub error: Option<StoredTurnError>,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub duration_ms: Option<i64>,
    pub first_user_item_id: Option<String>,
    pub final_agent_item_id: Option<String>,
    pub summary_items: Vec<StoredThreadItem>,
}

#[derive(sqlx_macros::FromRow)]
pub(super) struct StoredSummaryColumns {
    summary_first_user_turn_id: Option<String>,
    summary_first_user_item_id: Option<String>,
    summary_first_user_rollout_ordinal: Option<i64>,
    summary_first_user_updated_at_ordinal: Option<i64>,
    summary_first_user_created_at_ms: Option<i64>,
    summary_first_user_started_at_ms: Option<i64>,
    summary_first_user_completed_at_ms: Option<i64>,
    summary_first_user_item_json: Option<String>,
    summary_final_agent_turn_id: Option<String>,
    summary_final_agent_item_id: Option<String>,
    summary_final_agent_rollout_ordinal: Option<i64>,
    summary_final_agent_updated_at_ordinal: Option<i64>,
    summary_final_agent_created_at_ms: Option<i64>,
    summary_final_agent_started_at_ms: Option<i64>,
    summary_final_agent_completed_at_ms: Option<i64>,
    summary_final_agent_item_json: Option<String>,
}

struct StoredSummaryItemColumns {
    turn_id: Option<String>,
    item_id: Option<String>,
    rollout_ordinal: Option<i64>,
    updated_at_ordinal: Option<i64>,
    created_at_ms: Option<i64>,
    started_at_ms: Option<i64>,
    completed_at_ms: Option<i64>,
    item_json: Option<String>,
}

pub(super) struct StoredThreadItemRow {
    pub position: PhysicalHistoryPosition,
    pub item: StoredThreadItem,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct LegacyProjectionCursor {
    turn_id: String,
    include_anchor: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LegacyProjectionLookup {
    ExistingOnly,
    Backfill,
}

pub(in crate::local) async fn list_turns(
    store: &LocalThreadStore,
    params: ListTurnsParams,
) -> ThreadStoreResult<TurnPage> {
    list_turns_with_options(store, params, TurnReadOptions::default()).await
}

pub(in crate::local) async fn list_turns_with_options(
    store: &LocalThreadStore,
    params: ListTurnsParams,
    options: TurnReadOptions<'_>,
) -> ThreadStoreResult<TurnPage> {
    prepare_paginated_read(
        store,
        params.thread_id,
        params.include_archived,
        "list_turns",
        /*project_unindexed*/ true,
    )
    .await?;
    validate_page_size(params.page_size)?;
    if let Some(page) = page_certified_single_owner_turn_rows(store, &params, options).await? {
        return match page {
            LazyPage::Page(page, lineage) => {
                turns_from_page(store, &params, options, &lineage, page).await
            }
            LazyPage::Full(lineage) => {
                list_turns_from_lineage(store, params, options, &lineage).await
            }
        };
    }
    if let Some(page) = source_backed_turns(store, &params, options).await? {
        return Ok(page);
    }
    if let Some(lineage) = indexed_same_thread_lineage(store, params.thread_id).await? {
        return list_turns_from_lineage(store, params, options, &lineage).await;
    }
    if matches!(params.sort_direction, crate::SortDirection::Desc)
        && params.page_size < i64::MAX as usize - 1
    {
        return match page_lazy_turn_rows(
            store,
            params.thread_id,
            params.cursor.as_deref(),
            params.page_size,
            params.items_view,
            options,
            /*require_lookahead*/ true,
        )
        .await?
        {
            LazyPage::Page(page, lineage) => {
                turns_from_page(store, &params, options, &lineage, page).await
            }
            LazyPage::Full(lineage) => {
                list_turns_from_lineage(store, params, options, &lineage).await
            }
        };
    }
    let lineage = store
        .resolve_rollout_lineage_for_history_page(params.thread_id)
        .await?;
    list_turns_from_lineage(store, params, options, &lineage).await
}

/// Summary pointers and terminal state reconstructed from the selected rollout records.
struct AggregateTurn {
    ordinal: u64,
    owner: ThreadId,
    metadata: ThreadHistoryTurnMetadata,
    terminal_ordinal: Option<u64>,
    first_user: Option<String>,
    final_agent: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SummaryKind {
    User,
    FinalAgent,
    LegacyAgent,
    Other,
}

/// The first creation position and latest canonical snapshot of a summary candidate.
struct AggregateItem {
    ordinal: u64,
    item: StoredThreadItem,
    kind: SummaryKind,
}

pub(super) fn summary_kind(item: &ThreadItem) -> SummaryKind {
    match &item.payload {
        ThreadItemPayload::UserMessage { .. } => SummaryKind::User,
        ThreadItemPayload::AgentMessage {
            phase: Some(MessagePhase::FinalAnswer),
            ..
        } => SummaryKind::FinalAgent,
        ThreadItemPayload::AgentMessage { phase: None, .. } => SummaryKind::LegacyAgent,
        _ => SummaryKind::Other,
    }
}

fn latest_summary_id(items: &HashMap<String, AggregateItem>, kind: SummaryKind) -> Option<String> {
    items
        .iter()
        .filter(|(_, item)| item.kind == kind)
        .max_by_key(|(_, item)| item.ordinal)
        .map(|(id, _)| id.clone())
}

/// A turn ID can occur under multiple owners in one history.
type SourceItems = HashMap<(ThreadId, String), HashMap<String, AggregateItem>>;

fn reduce_aggregate_sources(
    events: Vec<SourceTurnEvent>,
) -> ThreadStoreResult<(HashMap<String, AggregateTurn>, SourceItems)> {
    let mut turns = HashMap::new();
    let mut items = HashMap::new();
    merge_source_events(&mut turns, &mut items, events)?;
    Ok((turns, items))
}

fn merge_source_events(
    turns: &mut HashMap<String, AggregateTurn>,
    items: &mut SourceItems,
    events: Vec<SourceTurnEvent>,
) -> ThreadStoreResult<()> {
    for event in events {
        match event {
            SourceTurnEvent::Turn(ordinal, owner, turn) => {
                let id = turn.turn_id.clone();
                let terminal = (turn.status != TurnStatus::InProgress).then_some(ordinal);
                let current = match turns.entry(id.clone()) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(AggregateTurn {
                            ordinal,
                            owner,
                            metadata: turn,
                            terminal_ordinal: terminal,
                            first_user: None,
                            final_agent: None,
                        })
                    }
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        let current = entry.into_mut();
                        if current.owner != owner {
                            *current = AggregateTurn {
                                ordinal,
                                owner,
                                metadata: turn,
                                terminal_ordinal: terminal,
                                first_user: None,
                                final_agent: None,
                            };
                        } else {
                            if current.metadata.status != TurnStatus::InProgress {
                                continue;
                            }
                            current.metadata.root_turn_id =
                                current.metadata.root_turn_id.clone().or(turn.root_turn_id);
                            current.metadata.status = turn.status;
                            current.metadata.error = turn.error;
                            current.metadata.started_at =
                                turn.started_at.or(current.metadata.started_at);
                            current.metadata.completed_at = turn.completed_at;
                            current.metadata.duration_ms = turn.duration_ms;
                            current.terminal_ordinal = terminal;
                        }
                        current
                    }
                };
                if let Some(found) = items.get(&(owner, id.clone())) {
                    if current.first_user.is_none() {
                        current.first_user = found
                            .iter()
                            .filter(|(_, item)| item.kind == SummaryKind::User)
                            .min_by_key(|(_, item)| item.ordinal)
                            .map(|(id, _)| id.clone());
                    }
                    let final_agent =
                        latest_summary_id(found, SummaryKind::FinalAgent).or_else(|| {
                            (current.metadata.status != TurnStatus::InProgress)
                                .then(|| latest_summary_id(found, SummaryKind::LegacyAgent))
                                .flatten()
                        });
                    if final_agent.is_some() {
                        current.final_agent = final_agent;
                    }
                }
            }
            SourceTurnEvent::SummaryItem(ordinal, owner, turn_id, item, timestamp) => {
                let id = item.id().to_string();
                let kind = summary_kind(&item);
                let json =
                    serde_json::to_vec(&item.payload).map_err(super::thread_history_error)?;
                let entry = items
                    .entry((owner, turn_id.clone()))
                    .or_default()
                    .entry(id.clone())
                    .or_insert_with(|| AggregateItem {
                        ordinal,
                        item: StoredThreadItem {
                            turn_id: turn_id.clone(),
                            item_id: id.clone(),
                            updated_at_ordinal: ordinal,
                            created_at_ms: item.started_at_ms.unwrap_or(timestamp),
                            started_at_ms: item.started_at_ms,
                            completed_at_ms: item.completed_at_ms,
                            item_json: json.clone(),
                        },
                        kind,
                    });
                entry.item.updated_at_ordinal = ordinal;
                entry.item.started_at_ms = entry.item.started_at_ms.or(item.started_at_ms);
                entry.item.completed_at_ms = entry.item.completed_at_ms.or(item.completed_at_ms);
                entry.item.item_json = json;
                entry.kind = kind;
                if let Some(turn) = turns.get_mut(&turn_id)
                    && turn.owner == owner
                    && (turn.metadata.status == TurnStatus::InProgress
                        || (turn.metadata.status == TurnStatus::Completed
                            && turn.terminal_ordinal == Some(turn.ordinal)))
                {
                    if kind == SummaryKind::User && turn.first_user.is_none() {
                        turn.first_user = Some(id.clone());
                    }
                    if kind == SummaryKind::FinalAgent {
                        turn.final_agent = Some(id);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Charge the verification budget to event payloads, not a turn, item or
/// response. A long-running command can have more than one window of updates.
/// Merge in source order so its creation time and position survive later
/// changes. The caller still checks the complete source snapshot at the end.
async fn read_event_windows(
    graph: &DiscoveredLineage,
    scan: &UncertifiedItemScan,
    root: &SourceScan,
    selected_turns: &HashSet<String>,
    payloads: ItemPayloads,
    metadata: Vec<SourceTurnEvent>,
) -> ThreadStoreResult<(HashMap<String, AggregateTurn>, SourceItems)> {
    let limit = uncertified_items::summary_source_limit();
    let mut windows = Vec::new();
    let mut ids = HashSet::new();
    let mut bytes = 0usize;
    let mut charge = |a: &SourceItemAnchor| {
        if selected_turns.contains(&a.turn_id) && payloads.includes_anchor(a) {
            if bytes != 0 && bytes.saturating_add(a.payload_bytes) > limit {
                windows.push((std::mem::take(&mut ids), Some(a.ordinal)));
                bytes = 0;
            }
            ids.insert(a.turn_id.clone());
            bytes = bytes.saturating_add(a.payload_bytes);
        }
    };
    if let Some(index) = &root.overflow {
        let page = if let ItemPayloads::Page(ids) = &payloads {
            Some(ids)
        } else {
            None
        };
        index
            .visit(AnchorQuery::Events(page), |a| {
                charge(&a);
                true
            })
            .await?;
    } else {
        let mut anchors: Vec<_> = scan.anchors.iter().chain(&root.anchors).collect();
        anchors.sort_unstable_by_key(|anchor| anchor.ordinal);
        anchors.into_iter().for_each(charge);
    }
    if ids.is_empty() {
        ids.clone_from(selected_turns);
    }
    windows.push((ids, None));
    let payloads = Arc::new(payloads);
    let mut metadata = metadata.into_iter().peekable();
    let mut turns = HashMap::new();
    let mut items = HashMap::new();
    let mut start = 0;
    for (ids, next) in windows {
        let end = next.map_or(u64::MAX, |ordinal| ordinal.saturating_sub(1));
        let Some(mut window) = uncertified_items::scan_selected_items(
            graph,
            scan,
            ids,
            Arc::clone(&payloads),
            start..=end,
            root.root_snapshot.as_ref(),
        )
        .await?
        else {
            return Err(ThreadStoreError::Conflict {
                message: "could not read selected turn items".to_string(),
            });
        };
        if metadata.peek().is_some() {
            while let Some(event) = metadata.next_if(|e| e.ordinal() <= end) {
                window.push(event);
            }
            window.sort_by_key(SourceTurnEvent::ordinal);
        }
        merge_source_events(&mut turns, &mut items, window)?;
        let Some(next) = next else { break };
        start = next;
    }
    Ok((turns, items))
}

/// Preserve the inherited start position only for a verified fork interruption.
fn normalize_inherited_fork_interruptions(
    events: &mut [SourceTurnEvent],
    segments: &[RolloutLineageSegment],
    predecessor_anchors: &[SourceItemAnchor],
    root_anchors: &[SourceItemAnchor],
) -> bool {
    let mut active: HashMap<String, (ThreadId, ThreadHistoryTurnMetadata)> = HashMap::new();
    let mut seen_owners = HashSet::new();
    let mut last_event: Option<(ThreadId, String)> = None;
    for event in events {
        let SourceTurnEvent::Turn(ordinal, owner, turn) = event else {
            continue;
        };
        let physical_owner = *owner;
        let first_for_owner = seen_owners.insert(physical_owner);
        if turn.status == TurnStatus::Interrupted
            && let Some((previous_owner, previous)) = active.get(&turn.turn_id)
            && *previous_owner != physical_owner
        {
            let mut matching = segments.iter().enumerate().filter(|(_, segment)| {
                segment.thread_id() == physical_owner && segment.contains_ordinal(*ordinal)
            });
            let segment = matching.next();
            let verified = matching.next().is_none()
                && segment.is_some_and(|(index, segment)| {
                    segment.uses_history_base
                        && index > 0
                        && segments[index - 1].thread_id() != physical_owner
                        && segment.history_page_start.is_none()
                        && segment.start_ordinal == segment.physical_start_ordinal
                        && !segment.filters_items()
                })
                && first_for_owner
                && last_event.as_ref() == Some(&(*previous_owner, turn.turn_id.clone()))
                && previous.started_at == turn.started_at
                && previous.root_turn_id == turn.root_turn_id
                && !predecessor_anchors
                    .iter()
                    .chain(root_anchors)
                    .any(|anchor| anchor.owner == physical_owner && anchor.ordinal < *ordinal);
            if !verified {
                return false;
            }
            // The child persisted the abort before any local turn or item. Its start and
            // summary items remain in the source turn, as in ThreadHistoryBuilder.
            *owner = *previous_owner;
        }
        if turn.status == TurnStatus::InProgress {
            active.insert(turn.turn_id.clone(), (*owner, turn.clone()));
        } else {
            active.remove(&turn.turn_id);
        }
        last_event = Some((physical_owner, turn.turn_id.clone()));
    }
    true
}

fn changed_during_certified_read() -> ThreadStoreError {
    ThreadStoreError::Conflict {
        message: "could not revalidate the certified rotated history page".to_string(),
    }
}

/// Pages canonical turn records when SQLite projections span multiple physical rollout IDs.
async fn source_backed_turns(
    store: &LocalThreadStore,
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
) -> ThreadStoreResult<Option<TurnPage>> {
    let (graph, scan, root) = match uncertified_items::page_index(store, params.thread_id).await? {
        None => return Ok(None),
        Some(PageIndex::Sources(index)) => *index,
        Some(PageIndex::Certified) => {
            let Some(LazyPage::Page(page, lineage)) =
                page_certified_single_owner_turn_rows(store, params, options).await?
            else {
                return Err(changed_during_certified_read());
            };
            return turns_from_page(store, params, options, &lineage, page)
                .await
                .map(Some);
        }
    };
    let Some(page) = turns_from_sources(store, params, options, &graph, &scan, &root).await? else {
        return Ok(None);
    };
    #[cfg(test)]
    pause_source_item_before_revalidation(params.thread_id).await;
    if !uncertified_items::sources_still_current(
        store,
        params.thread_id,
        &graph,
        &scan,
        root.root_snapshot.as_ref(),
    )
    .await?
    {
        return Err(ThreadStoreError::Conflict {
            message: "rotated thread sources changed while listing turns".to_string(),
        });
    }
    Ok(Some(page))
}

/// The caller must revalidate the selected sources after assembling the response.
async fn turns_from_sources(
    store: &LocalThreadStore,
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
    graph: &DiscoveredLineage,
    scan: &UncertifiedItemScan,
    root: &SourceScan,
) -> ThreadStoreResult<Option<TurnPage>> {
    let mut events = scan.turn_events.clone();
    events.extend_from_slice(&root.turns);
    events.sort_by_key(SourceTurnEvent::ordinal);
    if !normalize_inherited_fork_interruptions(
        &mut events,
        graph.lineage.segments(),
        &scan.anchors,
        &root.anchors,
    ) {
        return Ok(None);
    }
    let (initial, _) = reduce_aggregate_sources(events.clone())?;
    if initial.is_empty() && !scan.attached && !scan.subagent {
        if graph.lineage.segments().len() > 900 {
            return Ok(None);
        }
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT EXISTS(SELECT 1 FROM thread_turns WHERE thread_id IN (",
        );
        let mut ids = query.separated(", ");
        for segment in graph.lineage.segments() {
            ids.push_bind(segment.rollout_id().to_string());
        }
        ids.push_unseparated("))");
        let has_rows: i64 = query
            .build_query_scalar()
            .fetch_one(store.thread_history_db().await?)
            .await
            .map_err(super::thread_history_error)?;
        if has_rows != 0 {
            // The compatibility reader may use SQLite; this does not certify its freshness.
            return Ok(None);
        }
    }
    let cursor = parse_cursor(
        params.cursor.as_deref(),
        params.thread_id,
        graph.lineage.root_rollout_id(),
        CursorScope::Turns,
    )?;
    if cursor.as_ref().is_some_and(|cursor| {
        graph
            .lineage
            .segments()
            .iter()
            .filter(|segment| segment.contains_ordinal(cursor.rollout_ordinal))
            .count()
            != 1
    }) {
        return Err(invalid_cursor(
            "position outside or ambiguous in thread lineage",
        ));
    }
    let mut selected = initial
        .iter()
        .filter(|(id, _)| {
            options
                .turn_id
                .is_none_or(|requested| requested == id.as_str())
        })
        .filter(|(_, turn)| {
            cursor.as_ref().is_none_or(|cursor| {
                match (params.sort_direction, cursor.include_anchor) {
                    (crate::SortDirection::Asc, true) => turn.ordinal >= cursor.rollout_ordinal,
                    (crate::SortDirection::Asc, false) => turn.ordinal > cursor.rollout_ordinal,
                    (crate::SortDirection::Desc, true) => turn.ordinal <= cursor.rollout_ordinal,
                    (crate::SortDirection::Desc, false) => turn.ordinal < cursor.rollout_ordinal,
                }
            })
        })
        .map(|(id, turn)| (id.clone(), turn.ordinal))
        .collect::<Vec<_>>();
    selected.sort_by_key(|(_, ordinal)| *ordinal);
    if params.sort_direction == crate::SortDirection::Desc {
        selected.reverse();
    }
    let has_more = selected.len() > params.page_size;
    selected.truncate(params.page_size);
    let backwards_cursor = selected
        .first()
        .map(|(_, ordinal)| {
            serialize_cursor(
                params.thread_id,
                graph.lineage.root_rollout_id(),
                CursorScope::Turns,
                sqlite_integer(*ordinal, "rollout ordinal")?,
                true,
            )
        })
        .transpose()?;
    let next_cursor = if has_more {
        selected
            .last()
            .map(|(_, ordinal)| {
                serialize_cursor(
                    params.thread_id,
                    graph.lineage.root_rollout_id(),
                    CursorScope::Turns,
                    sqlite_integer(*ordinal, "rollout ordinal")?,
                    false,
                )
            })
            .transpose()?
    } else {
        None
    };
    let (turns, items) = if params.items_view == StoredTurnItemsView::Summary
        && !selected.is_empty()
    {
        let ids: HashSet<_> = selected.iter().map(|(id, _)| id.clone()).collect();
        let matches_owner = |a: &SourceItemAnchor| {
            !ids.contains(&a.turn_id) || initial.get(&a.turn_id).is_some_and(|t| t.owner == a.owner)
        };
        let payloads = if let Some(index) = &root.overflow {
            let mut valid = true;
            index
                .visit(AnchorQuery::Owners, |a| {
                    valid = matches_owner(&a);
                    valid
                })
                .await?;
            if !valid {
                return Ok(None);
            }
            ItemPayloads::Page(index.summary_ids(&ids, &events).await?)
        } else {
            let mut seen = HashSet::new();
            let mut repeated = HashSet::new();
            for anchor in scan.anchors.iter().chain(root.anchors.iter()) {
                if !matches_owner(anchor) {
                    return Ok(None);
                }
                if ids.contains(&anchor.turn_id) && !seen.insert((&anchor.turn_id, &anchor.item_id))
                {
                    repeated.insert(anchor.item_id.clone());
                }
            }
            ItemPayloads::Summary(repeated)
        };
        read_event_windows(graph, scan, root, &ids, payloads, events).await?
    } else {
        (initial, HashMap::new())
    };
    let mut output = Vec::with_capacity(selected.len());
    for (id, _) in selected {
        let Some(source) = turns.get(&id) else {
            return Err(ThreadStoreError::Conflict {
                message: "selected source turn changed".to_string(),
            });
        };
        let mut summary = Vec::new();
        if let Some(found) = items.get(&(source.owner, id.clone())) {
            for item_id in [&source.first_user, &source.final_agent]
                .into_iter()
                .flatten()
            {
                if let Some(item) = found.get(item_id) {
                    summary.push((item.ordinal, item.item.clone()));
                }
            }
        }
        summary.sort_by_key(|(ordinal, _)| *ordinal);
        let metadata = &source.metadata;
        let status = match &metadata.status {
            TurnStatus::Completed => StoredTurnStatus::Completed,
            TurnStatus::Interrupted => StoredTurnStatus::Interrupted,
            TurnStatus::Failed => StoredTurnStatus::Failed,
            TurnStatus::InProgress => StoredTurnStatus::InProgress,
        };
        output.push(StoredTurn {
            metadata_position: None,
            cursor: metadata_cursor(
                params,
                options,
                &graph.lineage,
                sqlite_integer(source.ordinal, "rollout ordinal")?,
            )?,
            turn_id: id,
            client_turn_id: metadata.client_turn_id.clone(),
            root_turn_id: metadata.root_turn_id.clone(),
            items: summary.into_iter().map(|(_, item)| item).collect(),
            items_view: params.items_view,
            status,
            error: metadata.error.as_ref().map(|error| StoredTurnError {
                message: error.message.clone(),
                codex_error_info: error.codex_error_info.clone(),
                additional_details: error.additional_details.clone(),
            }),
            started_at: metadata.started_at,
            completed_at: metadata.completed_at,
            duration_ms: metadata.duration_ms,
        });
    }
    Ok(Some(TurnPage {
        turns: output,
        items_revision: None,
        next_cursor,
        backwards_cursor,
    }))
}

pub(in crate::local) async fn try_list_source_backed_turns(
    store: &LocalThreadStore,
    params: &ListTurnsParams,
) -> ThreadStoreResult<Option<TurnPage>> {
    validate_thread_for_paginated_reads(
        store,
        params.thread_id,
        params.include_archived,
        "list_turns",
    )
    .await?;
    validate_page_size(params.page_size)?;
    source_backed_turns(store, params, TurnReadOptions::default()).await
}

pub(in crate::local) async fn read_history_head(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<ThreadHistoryHead> {
    prepare_paginated_read(
        store,
        thread_id,
        /*include_archived*/ true,
        "read_history_head",
        /*project_unindexed*/ true,
    )
    .await?;
    let item_params = history_head_params(thread_id);
    if let Some(head) = certified_history_head(store, &item_params).await? {
        return Ok(head);
    }
    if let Some((turns_backwards_cursor, items_backwards_cursor)) =
        source_resume_cursors(store, thread_id).await?
    {
        return Ok(ThreadHistoryHead {
            turns_backwards_cursor,
            items_backwards_cursor,
            items_revision: None,
        });
    }
    let pool = store.thread_history_db().await?;
    let lineage = if let Some(lineage) = indexed_same_thread_lineage(store, thread_id).await? {
        lineage
    } else {
        match page_lazy_turn_rows(
            store,
            thread_id,
            None,
            1,
            StoredTurnItemsView::NotLoaded,
            TurnReadOptions::default(),
            /*require_lookahead*/ false,
        )
        .await?
        {
            LazyPage::Full(lineage) => lineage,
            LazyPage::Page(_, turn_lineage) => {
                match page_lazy_item_rows(store, &item_params, /*require_lookahead*/ false).await? {
                    LazyPage::Page(_, item_lineage) => {
                        if !same_walked_prefix(&turn_lineage, &item_lineage) {
                            return Err(ThreadStoreError::Conflict {
                                message: "history changed while preparing resume cursors"
                                    .to_string(),
                            });
                        }
                        if turn_lineage.segments().len() >= item_lineage.segments().len() {
                            turn_lineage
                        } else {
                            item_lineage
                        }
                    }
                    LazyPage::Full(lineage) => {
                        if lineage.root_rollout_id() != turn_lineage.root_rollout_id()
                            || lineage.leaf_path() != turn_lineage.leaf_path()
                        {
                            return Err(ThreadStoreError::Conflict {
                                message: "selected rollout changed while preparing resume cursors"
                                    .to_string(),
                            });
                        }
                        lineage
                    }
                }
            }
        }
    };
    let mut transaction = pool.begin().await.map_err(super::thread_history_error)?;
    let head = history_head_from_lineage(&mut transaction, &lineage, &item_params).await?;
    transaction
        .commit()
        .await
        .map_err(super::thread_history_error)?;
    Ok(head)
}

fn history_head_params(thread_id: ThreadId) -> ListItemsParams {
    ListItemsParams {
        item_ids: None,
        thread_id,
        turn_id: None,
        include_archived: true,
        position: None,
        page_size: 1,
        sort_direction: crate::SortDirection::Desc,
        sort_key: crate::ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    }
}

/// Derives both resume cursors from the same verified source lineage.
async fn source_resume_cursors(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<(Option<String>, Option<String>)>> {
    let (graph, scan, root) = match uncertified_items::page_index(store, thread_id).await? {
        None => return Ok(None),
        Some(PageIndex::Sources(index)) => *index,
        Some(PageIndex::Certified) => {
            let head = certified_history_head(store, &history_head_params(thread_id))
                .await?
                .ok_or_else(changed_during_certified_read)?;
            return Ok(Some((
                head.turns_backwards_cursor,
                head.items_backwards_cursor,
            )));
        }
    };
    let mut events = scan.turn_events.clone();
    events.extend(root.turns);
    events.sort_by_key(SourceTurnEvent::ordinal);
    if !normalize_inherited_fork_interruptions(
        &mut events,
        graph.lineage.segments(),
        &scan.anchors,
        &root.anchors,
    ) {
        return Ok(None);
    }
    let (turns, _) = reduce_aggregate_sources(events)?;
    let newest_turn = turns.values().map(|turn| turn.ordinal).max();
    let mut creations: HashMap<(ThreadId, &str, &str), u64> = HashMap::new();
    for anchor in scan.anchors.iter().chain(root.anchors.iter()) {
        creations
            .entry((
                anchor.owner,
                anchor.turn_id.as_str(),
                anchor.item_id.as_str(),
            ))
            .and_modify(|ordinal| *ordinal = (*ordinal).min(anchor.ordinal))
            .or_insert(anchor.ordinal);
    }
    let newest_item = if let Some(index) = &root.overflow {
        index.newest().await?
    } else {
        creations.values().copied().max()
    };
    if newest_turn.is_none() && newest_item.is_none() && !scan.attached && !scan.subagent {
        return Ok(None);
    }
    let turn_cursor = newest_turn
        .map(|ordinal| {
            serialize_cursor(
                thread_id,
                graph.lineage.root_rollout_id(),
                CursorScope::Turns,
                sqlite_integer(ordinal, "rollout ordinal")?,
                true,
            )
        })
        .transpose()?;
    let item_cursor = newest_item
        .map(|ordinal| {
            serialize_cursor(
                thread_id,
                graph.lineage.root_rollout_id(),
                CursorScope::ItemsByCreatedAtOrdinal,
                sqlite_integer(ordinal, "rollout ordinal")?,
                true,
            )
        })
        .transpose()?;
    if !uncertified_items::sources_still_current(
        store,
        thread_id,
        &graph,
        &scan,
        root.root_snapshot.as_ref(),
    )
    .await?
    {
        return Err(ThreadStoreError::Conflict {
            message: "rotated thread sources changed while preparing resume cursors".to_string(),
        });
    }
    Ok(Some((turn_cursor, item_cursor)))
}

pub(in crate::local) async fn try_source_resume_backwards_cursors(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<(Option<String>, Option<String>)>> {
    validate_thread_for_paginated_reads(store, thread_id, true, "list_turns").await?;
    source_resume_cursors(store, thread_id).await
}

fn same_walked_prefix(left: &RolloutLineage, right: &RolloutLineage) -> bool {
    left.root_rollout_id() == right.root_rollout_id()
        && left.leaf_path() == right.leaf_path()
        && left
            .segments()
            .iter()
            .rev()
            .zip(right.segments().iter().rev())
            .all(|(left, right)| left == right)
}

async fn list_turns_from_lineage(
    store: &LocalThreadStore,
    params: ListTurnsParams,
    options: TurnReadOptions<'_>,
    lineage: &RolloutLineage,
) -> ThreadStoreResult<TurnPage> {
    let pool = store.thread_history_db().await?;
    let page = page_turn_rows(pool, lineage, &params, options).await?;
    turns_from_page(store, &params, options, lineage, page).await
}

fn metadata_cursor(
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
    lineage: &RolloutLineage,
    ordinal: i64,
) -> ThreadStoreResult<Option<String>> {
    if options.include_sources
        && options.turn_id.is_none()
        && params.items_view == StoredTurnItemsView::NotLoaded
    {
        serialize_cursor(
            params.thread_id,
            lineage.root_rollout_id(),
            CursorScope::Turns,
            ordinal,
            true,
        )
        .map(Some)
    } else {
        Ok(None)
    }
}

async fn turns_from_page(
    store: &LocalThreadStore,
    params: &ListTurnsParams,
    options: TurnReadOptions<'_>,
    lineage: &RolloutLineage,
    page: SegmentPage<StoredTurnRow>,
) -> ThreadStoreResult<TurnPage> {
    let items_view = params.items_view;
    let pool = store.thread_history_db().await?;
    let mut turns = Vec::with_capacity(page.rows.len());
    for turn in page.rows {
        let (ordinal, items) = match params.items_view {
            StoredTurnItemsView::NotLoaded => (None, Vec::new()),
            StoredTurnItemsView::Summary
                if lineage.segments().len() > 1
                    && matches!(turn.status, StoredTurnStatus::Interrupted)
                    && turn.first_user_item_id.is_none()
                    && turn.final_agent_item_id.is_none() =>
            {
                // Synthetic fork-boundary rows are interrupted without local summary IDs.
                // Load their summary from the earliest visible source turn.
                load_inherited_summary_items(pool, lineage, &turn).await?
            }
            StoredTurnItemsView::Summary => (
                u64::try_from(turn.position.rollout_ordinal).ok(),
                turn.summary_items,
            ),
        };
        let cursor = metadata_cursor(params, options, lineage, turn.position.rollout_ordinal)?;
        turns.push((
            ordinal,
            StoredTurn {
                metadata_position: turn.metadata_position,
                cursor,
                turn_id: turn.turn_id,
                client_turn_id: turn.client_turn_id,
                root_turn_id: turn.root_turn_id,
                items,
                items_view: params.items_view,
                status: turn.status,
                error: turn.error,
                started_at: turn.started_at,
                completed_at: turn.completed_at,
                duration_ms: turn.duration_ms,
            },
        ));
    }
    let items = turns
        .iter_mut()
        .flat_map(|(ordinal, turn)| {
            turn.items
                .iter_mut()
                .map(move |item| (*ordinal, &mut item.payload))
        })
        .collect::<Vec<_>>();
    hydrate_projected_payloads(store, lineage, items, options.images).await?;

    Ok(TurnPage {
        turns: turns.into_iter().map(|(_, turn)| turn).collect(),
        items_revision: page.items_revision,
        next_cursor: page.next_cursor,
        backwards_cursor: page.backwards_cursor,
    })
}

pub(in crate::local) async fn list_items(
    store: &LocalThreadStore,
    params: ListItemsParams,
    images: ImageHydration,
) -> ThreadStoreResult<ItemPage> {
    list_items_with_request(store, params, images, SourceItemRequest::Page).await
}

/// Only ordinary pages have a caller that follows a continuation cursor.
/// A full-turn compatibility request can decline a batch. A fork cannot.
#[derive(Clone, Copy)]
enum SourceItemRequest<'a> {
    Page,
    FullTurns(&'a HashSet<String>),
    FullFork,
}

async fn list_items_with_request(
    store: &LocalThreadStore,
    mut params: ListItemsParams,
    images: ImageHydration,
    request: SourceItemRequest<'_>,
) -> ThreadStoreResult<ItemPage> {
    prepare_paginated_read(
        store,
        params.thread_id,
        params.include_archived,
        "list_items",
        /*project_unindexed*/ true,
    )
    .await?;
    if let Some(ids) = &params.item_ids {
        if params.turn_id.is_none()
            || params.position.is_some()
            || params.after_updated_at_ordinal.is_some()
            || params.before_updated_at_ordinal.is_some()
            || params.sort_key != crate::ItemSortKey::CreatedAtOrdinal
            || !(1..=100).contains(&ids.len())
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: "itemIds requires turnId, 1 to 100 IDs, and no cursor or update replay"
                    .to_string(),
            });
        }
        params.page_size = ids.len();
        params.sort_direction = crate::SortDirection::Asc;
    }
    validate_page_size(params.page_size)?;
    if let Some(page) = page_certified_item_rows(store, &params).await? {
        return match page {
            LazyPage::Page(page, _) => Ok(ItemPage {
                items: page.rows.into_iter().map(|row| row.item).collect(),
                next_cursor: page.next_cursor,
                backwards_cursor: page.backwards_cursor,
            }),
            LazyPage::Full(lineage) => {
                let pool = store.thread_history_db().await?;
                let page = page_item_rows(pool, &lineage, &params).await?;
                Ok(ItemPage {
                    items: page.rows.into_iter().map(|row| row.item).collect(),
                    next_cursor: page.next_cursor,
                    backwards_cursor: page.backwards_cursor,
                })
            }
        };
    }
    if let Some(page) = read_source_items(store, &params, request).await? {
        return Ok(page);
    }
    let lineage = if let Some(lineage) =
        indexed_same_thread_lineage(store, params.thread_id).await?
    {
        lineage
    } else if params.sort_key == crate::ItemSortKey::CreatedAtOrdinal
        && params.after_updated_at_ordinal.is_none()
        && params.before_updated_at_ordinal.is_none()
        && params.item_ids.is_none()
        && params.page_size < i64::MAX as usize - 1
        && (matches!(params.sort_direction, crate::SortDirection::Desc) || params.turn_id.is_some())
    {
        let page = if matches!(params.sort_direction, crate::SortDirection::Desc) {
            page_lazy_item_rows(store, &params, /*require_lookahead*/ true).await?
        } else {
            page_certified_ascending_item_rows(store, &params).await?
        };
        match page {
            LazyPage::Page(page, _) => {
                return Ok(ItemPage {
                    items: page.rows.into_iter().map(|row| row.item).collect(),
                    next_cursor: page.next_cursor,
                    backwards_cursor: page.backwards_cursor,
                });
            }
            LazyPage::Full(lineage) => lineage,
        }
    } else {
        store
            .resolve_rollout_lineage_for_history_page(params.thread_id)
            .await?
    };
    let pool = store.thread_history_db().await?;
    let mut page = page_item_rows(pool, &lineage, &params).await?;
    hydrate_projected_payloads(
        store,
        &lineage,
        page.rows.iter_mut().map(|row| {
            (
                u64::try_from(row.position.rollout_ordinal).ok(),
                &mut row.item.payload,
            )
        }),
        images,
    )
    .await?;

    Ok(ItemPage {
        items: page.rows.into_iter().map(|row| row.item).collect(),
        next_cursor: page.next_cursor,
        backwards_cursor: page.backwards_cursor,
    })
}

/// Pages turn items from selected source records rather than a partial SQLite key layout.
pub(super) async fn source_backed_items(
    store: &LocalThreadStore,
    params: &ListItemsParams,
) -> ThreadStoreResult<Option<ItemPage>> {
    read_source_items(store, params, SourceItemRequest::Page).await
}

pub(in crate::local) async fn fork_pages(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<(TurnPage, ItemPage)> {
    let page_size = usize::try_from(i64::MAX - 1).map_err(|_| ThreadStoreError::Internal {
        message: "projected fork history exceeds the supported page size".to_string(),
    })?;
    let turns = ListTurnsParams {
        thread_id,
        include_archived: false,
        cursor: None,
        page_size,
        sort_direction: crate::SortDirection::Asc,
        items_view: StoredTurnItemsView::NotLoaded,
    };
    let items = ListItemsParams {
        thread_id,
        turn_id: None,
        item_ids: None,
        include_archived: false,
        position: None,
        page_size,
        sort_direction: crate::SortDirection::Asc,
        sort_key: crate::ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    };
    if let Some(pages) = try_source_backed_fork_pages(store, &turns, &items).await? {
        return Ok(pages);
    }
    Ok((
        list_turns(store, turns).await?,
        list_items_with_request(store, items, ImageHydration::Eager, SourceItemRequest::FullFork).await?,
    ))
}

/// A Full fork needs turns and items at the same boundary. The item reader compares SQLite
/// rows and revalidates the shared sources after both pages have been assembled.
async fn try_source_backed_fork_pages(
    store: &LocalThreadStore,
    turns: &ListTurnsParams,
    items: &ListItemsParams,
) -> ThreadStoreResult<Option<(TurnPage, ItemPage)>> {
    let id = turns.thread_id;
    let Some(resolved) = super::super::thread_rollout_resolver::resolve_current(store, id).await?
    else {
        return Ok(None);
    };
    let Some(meta) = resolved.authenticated_session_meta.as_ref() else {
        return Ok(None);
    };
    if meta.forked_from_id.is_none()
        || meta.history_base.is_none()
        || meta.attached_thread
        || meta.subagent_history_start_ordinal.is_some()
        || super::certificate_is_current(store, resolved.rollout_id, &resolved.path).await?
    {
        return Ok(None);
    }
    validate_thread_for_paginated_reads(store, id, turns.include_archived, "list_turns").await?;
    let Some(PageIndex::Sources(index)) = uncertified_items::page_index(store, id).await? else {
        return Ok(None);
    };
    let (graph, scan, root) = *index;
    if graph.lineage.root_rollout_id() != resolved.rollout_id
        || graph.lineage.leaf_path() != resolved.path
    {
        return Err(ThreadStoreError::Conflict {
            message: "selected rollout changed while reading fork history".to_string(),
        });
    }
    let Some(turns) = turns_from_sources(
        store,
        turns,
        TurnReadOptions::default(),
        &graph,
        &scan,
        &root,
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(items) = items_from_sources(
        store,
        items,
        SourceItemRequest::FullFork,
        /*update_query*/ false,
        graph,
        scan,
        root,
    )
    .await?
    else {
        return Ok(None);
    };
    if super::certificate_is_current(store, resolved.rollout_id, &resolved.path).await? {
        return Ok(None);
    }
    Ok(Some((turns, items)))
}

/// Tries one source-verified snapshot for every turn in a Full compatibility page.
pub(in crate::local) async fn try_source_backed_full_turn_items(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    turn_ids: &[String],
) -> ThreadStoreResult<Option<HashMap<String, Vec<StoredThreadItem>>>> {
    let selected_turns: HashSet<String> = turn_ids.iter().cloned().collect();
    if selected_turns.is_empty() || selected_turns.len() != turn_ids.len() {
        return Ok(None);
    }
    validate_thread_for_paginated_reads(store, thread_id, true, "list_items").await?;
    let params = ListItemsParams {
        item_ids: None,
        thread_id,
        turn_id: None,
        include_archived: true,
        position: None,
        page_size: 40_000,
        sort_direction: crate::SortDirection::Asc,
        sort_key: crate::ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    };
    if store.has_current_history_certificate(thread_id).await? {
        return certified_full_turn_items(store, params, turn_ids).await;
    }
    let request = SourceItemRequest::FullTurns(&selected_turns);
    let page = match read_source_items(store, &params, request).await {
        Ok(Some(page)) if page.next_cursor.is_none() => page,
        // The first source lookup can certify an oversized same-owner history.
        Ok(None) => return certified_full_turn_items(store, params, turn_ids).await,
        Ok(_) => return Ok(None),
        Err(ThreadStoreError::Internal { message })
            if message == uncertified_items::SUMMARY_SOURCE_SIZE_LIMIT_ERROR
                || message
                    == format!(
                        "failed to access thread history: {}",
                        uncertified_items::SUMMARY_SOURCE_SIZE_LIMIT_ERROR
                    ) =>
        {
            // Individual-source and aggregate limits use different error wrappers. The
            // combined page can exceed either even when individual turns do not.
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    if store.has_current_history_certificate(thread_id).await? {
        return Ok(None);
    }
    let mut items = HashMap::new();
    for item in page.items {
        items
            .entry(item.turn_id.clone())
            .or_insert_with(Vec::new)
            .push(item);
    }
    Ok(Some(items))
}

async fn read_source_items(
    store: &LocalThreadStore,
    params: &ListItemsParams,
    request: SourceItemRequest<'_>,
) -> ThreadStoreResult<Option<ItemPage>> {
    if params.turn_id.as_deref() == Some("") {
        return Ok(None);
    }
    let update_query = params.sort_key != crate::ItemSortKey::CreatedAtOrdinal
        || params.after_updated_at_ordinal.is_some()
        || params.before_updated_at_ordinal.is_some();
    if update_query {
        if matches!(
            params.position.as_ref(),
            Some(ListItemsPosition::ItemAnchor { .. })
        ) {
            return Err(ThreadStoreError::InvalidRequest {
                message: "item anchors require creation-order paging without an update boundary"
                    .to_string(),
            });
        }
        if !uncertified_items::selected_has_subagent_boundary(store, params.thread_id).await? {
            return Ok(None);
        }
        if params.after_updated_at_ordinal.is_some() && params.before_updated_at_ordinal.is_some() {
            return Err(ThreadStoreError::InvalidRequest {
                message: "after and before update ordinals are mutually exclusive".to_string(),
            });
        }
        if params.sort_key == crate::ItemSortKey::UpdatedAtOrdinal
            && params.after_updated_at_ordinal.is_none()
            && params.before_updated_at_ordinal.is_none()
        {
            return Err(ThreadStoreError::InvalidRequest {
                message: "update-ordinal item sorting requires an update boundary".to_string(),
            });
        }
        for ordinal in [
            params.after_updated_at_ordinal,
            params.before_updated_at_ordinal,
        ]
        .into_iter()
        .flatten()
        {
            sqlite_integer(ordinal, "update ordinal")?;
        }
    }
    if let Some(ListItemsPosition::ItemAnchor { item_id }) = params.position.as_ref()
        && (params.turn_id.as_deref().is_none_or(str::is_empty) || item_id.is_empty())
    {
        // Preserve the compatibility reader's request validation for malformed anchors.
        return Ok(None);
    }
    let (graph, scan, root) = match uncertified_items::page_index(store, params.thread_id).await? {
        None => return Ok(None),
        Some(PageIndex::Sources(index)) => *index,
        Some(PageIndex::Certified) => {
            if matches!(request, SourceItemRequest::FullTurns(_)) {
                // A full-turn batch needs a scoped query, not an unfiltered page.
                return Ok(None);
            }
            let Some(LazyPage::Page(page, _)) = page_certified_item_rows(store, params).await?
            else {
                return Err(changed_during_certified_read());
            };
            return Ok(Some(ItemPage {
                items: page.rows.into_iter().map(|row| row.item).collect(),
                next_cursor: page.next_cursor,
                backwards_cursor: page.backwards_cursor,
            }));
        }
    };
    items_from_sources(store, params, request, update_query, graph, scan, root).await
}

async fn items_from_sources(
    store: &LocalThreadStore,
    params: &ListItemsParams,
    request: SourceItemRequest<'_>,
    update_query: bool,
    graph: DiscoveredLineage,
    scan: Arc<UncertifiedItemScan>,
    root: SourceScan,
) -> ThreadStoreResult<Option<ItemPage>> {
    let requested_turns = match request {
        SourceItemRequest::FullTurns(turns) => Some(turns),
        _ => None,
    };
    let turn_id = params.turn_id.as_deref();
    if update_query && !graph.subagent {
        return Err(ThreadStoreError::Conflict {
            message: "selected subagent rollout changed".to_string(),
        });
    }
    let scope = if params.sort_key == crate::ItemSortKey::UpdatedAtOrdinal {
        CursorScope::ItemsByUpdatedAtOrdinal
    } else {
        CursorScope::ItemsByCreatedAtOrdinal
    };
    let cursor_text = match params.position.as_ref() {
        Some(ListItemsPosition::Cursor(cursor)) => Some(cursor.as_str()),
        _ => None,
    };
    let cursor = parse_cursor(
        cursor_text,
        params.thread_id,
        graph.lineage.root_rollout_id(),
        scope.clone(),
    )?;
    if cursor.as_ref().is_some_and(|cursor| {
        graph
            .lineage
            .segments()
            .iter()
            .filter(|segment| segment.contains_ordinal(cursor.rollout_ordinal))
            .count()
            != 1
    }) {
        return Err(invalid_cursor(
            "position outside or ambiguous in thread lineage",
        ));
    }
    let mut payloads = ItemPayloads::All;
    let mut expected_items = None;
    let mut shortened = false;
    let selected_turns: HashSet<String> = if let Some(turns) = requested_turns {
        turns.clone()
    } else if let Some(turn) = turn_id.filter(|_| update_query) {
        [turn.to_string()].into_iter().collect()
    } else if update_query && let Some(index) = &root.overflow {
        let mut ids = HashSet::new();
        index
            .visit(AnchorQuery::Owners, |a| {
                ids.insert(a.turn_id);
                true
            })
            .await?;
        ids
    } else if update_query {
        scan.anchors
            .iter()
            .chain(root.anchors.iter())
            .map(|anchor| anchor.turn_id.clone())
            .collect()
    } else {
        let mut page = Vec::new();
        if let Some(index) = &root.overflow {
            let descending = params.sort_direction == crate::SortDirection::Desc;
            let mut boundary = None;
            if let Some(ListItemsPosition::ItemAnchor { item_id }) = &params.position {
                index
                    .visit(
                        AnchorQuery::Creations {
                            turn: turn_id,
                            item: Some(item_id),
                            descending,
                        },
                        |a| {
                            boundary = Some(a.ordinal);
                            page.push(a);
                            false
                        },
                    )
                    .await?;
            }
            let requested = params
                .item_ids
                .as_ref()
                .map(|ids| ids.iter().collect::<HashSet<_>>());
            let mut remaining = params.page_size.saturating_add(1);
            index
                .visit(
                    AnchorQuery::Creations {
                        turn: turn_id,
                        item: None,
                        descending,
                    },
                    |a| {
                        if requested
                            .as_ref()
                            .is_some_and(|ids| !ids.contains(&a.item_id))
                        {
                            return true;
                        }
                        let after = |pos: u64| {
                            if descending {
                                a.ordinal < pos
                            } else {
                                a.ordinal > pos
                            }
                        };
                        let include = if let Some(pos) = boundary {
                            after(pos)
                        } else {
                            cursor.as_ref().is_none_or(|c| {
                                after(c.rollout_ordinal)
                                    || (c.include_anchor && c.rollout_ordinal == a.ordinal)
                            })
                        };
                        if include {
                            page.push(a);
                            remaining -= 1;
                        }
                        remaining != 0
                    },
                )
                .await?;
        }
        let mut first = HashMap::new();
        let available = if root.overflow.is_some() {
            &page
        } else {
            &root.anchors
        };
        for anchor in scan.anchors.iter().chain(available) {
            if turn_id.is_some_and(|id| id != anchor.turn_id) {
                continue;
            }
            let key = (
                anchor.owner,
                anchor.turn_id.as_str(),
                anchor.item_id.as_str(),
            );
            let (ordinal, bytes) = first.entry(key).or_insert((anchor.ordinal, 0usize));
            *ordinal = (*ordinal).min(anchor.ordinal);
            *bytes = bytes.saturating_add(anchor.payload_bytes);
        }
        // Creation order depends on the first event, not the most recent
        // payload. An off-page update must follow its on-page original.
        let anchor = if let Some(ListItemsPosition::ItemAnchor { item_id }) = &params.position {
            first.iter().find_map(|((_, _, id), (ordinal, size))| {
                (*id == item_id.as_str()).then_some((item_id, *ordinal, *size))
            })
        } else {
            None
        };
        let requested_ids = params
            .item_ids
            .as_ref()
            .map(|ids| ids.iter().map(String::as_str).collect::<HashSet<_>>());
        let mut candidates = first
            .into_iter()
            .filter(|((_, _, item), (ordinal, _))| {
                if requested_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(*item))
                {
                    return false;
                }
                if let Some((_, boundary, _)) = anchor {
                    return match params.sort_direction {
                        crate::SortDirection::Asc => *ordinal > boundary,
                        crate::SortDirection::Desc => *ordinal < boundary,
                    };
                }
                cursor.as_ref().is_none_or(|cursor| {
                    match (params.sort_direction, cursor.include_anchor) {
                        (crate::SortDirection::Asc, true) => *ordinal >= cursor.rollout_ordinal,
                        (crate::SortDirection::Asc, false) => *ordinal > cursor.rollout_ordinal,
                        (crate::SortDirection::Desc, true) => *ordinal <= cursor.rollout_ordinal,
                        (crate::SortDirection::Desc, false) => *ordinal < cursor.rollout_ordinal,
                    }
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_by_key(|(_, (ordinal, _))| *ordinal);
        if params.sort_direction == crate::SortDirection::Desc {
            candidates.reverse();
        }
        let limit = uncertified_items::summary_source_limit();
        let mut bytes = 0usize;
        let mut count = 0usize;
        let mut turns = HashSet::new();
        let mut ids: HashMap<String, HashSet<String>> = HashMap::new();
        if let Some(turn) = turn_id {
            turns.insert(turn.to_owned());
            let scoped = ids.entry(turn.to_owned()).or_default();
            if let Some((item, _, size)) = anchor {
                scoped.insert(item.clone());
                bytes = size;
                count += 1;
            }
        }
        // Only cursor clients can accept fewer IDs. Verification windows
        // can still split the updates of one selected ID.
        for (index, ((_, turn, item), (_, size))) in candidates
            .into_iter()
            .take(params.page_size.saturating_add(1))
            .enumerate()
        {
            if index > 0
                && matches!(request, SourceItemRequest::Page)
                && params.item_ids.is_none()
                && bytes.saturating_add(size) > limit
            {
                shortened = true;
                break;
            }
            bytes = bytes.saturating_add(size);
            count += 1;
            turns.insert(turn.to_owned());
            ids.entry(turn.to_owned())
                .or_default()
                .insert(item.to_owned());
        }
        payloads = ItemPayloads::Page(ids);
        expected_items = Some(count);
        turns
    };
    if selected_turns.is_empty() {
        if scan.anchors.is_empty() && root.anchors.is_empty() && !scan.attached && !scan.subagent {
            return Ok(None);
        }
        if !uncertified_items::sources_still_current(
            store,
            params.thread_id,
            &graph,
            &scan,
            root.root_snapshot.as_ref(),
        )
        .await?
        {
            return Err(ThreadStoreError::Conflict {
                message: "rotated thread sources changed while listing items".to_string(),
            });
        }
        return Ok(Some(ItemPage {
            items: Vec::new(),
            next_cursor: None,
            backwards_cursor: None,
        }));
    }
    let mut owner_by_turn = HashMap::new();
    let mut accept_owner = |anchor: &SourceItemAnchor| {
        !selected_turns.contains(&anchor.turn_id)
            || owner_by_turn
                .insert(anchor.turn_id.clone(), anchor.owner)
                .is_none_or(|owner| owner == anchor.owner)
    };
    if let Some(index) = &root.overflow {
        let mut valid = true;
        index
            .visit(AnchorQuery::Owners, |a| {
                valid = accept_owner(&a);
                valid
            })
            .await?;
        if !valid {
            return Ok(None);
        }
    } else if !scan.anchors.iter().chain(&root.anchors).all(accept_owner) {
        return Ok(None);
    }
    let (_, items) =
        read_event_windows(&graph, &scan, &root, &selected_turns, payloads, Vec::new()).await?;
    let all: Vec<_> = items.into_values().flat_map(HashMap::into_values).collect();
    if expected_items.is_some_and(|count| all.len() != count) {
        return Err(ThreadStoreError::Conflict {
            message: "selected item page disagrees with source identities".to_string(),
        });
    }
    if let Some(requested_turns) = requested_turns {
        let present: HashSet<&str> = all.iter().map(|item| item.item.turn_id.as_str()).collect();
        if all.len() > params.page_size
            || requested_turns
                .iter()
                .any(|turn| !present.contains(turn.as_str()))
        {
            return Ok(None);
        }
    }
    if all.is_empty() && !scan.attached && !scan.subagent && owner_by_turn.is_empty() {
        // Only an active root-only turn with no SQLite items can be answered
        // from an empty source scan; other empty scans may hide legacy rows.
        if let Some(turn_id) = turn_id
            && graph.lineage.segments().len() < 900
            && root.turns.iter().any(|event| {
                matches!(event,
                SourceTurnEvent::Turn(_, _, turn)
                    if turn.turn_id == turn_id && turn.status == TurnStatus::InProgress)
            })
            && !root.turns.iter().any(|event| {
                matches!(event,
                SourceTurnEvent::Turn(_, _, turn)
                    if turn.turn_id == turn_id && turn.status != TurnStatus::InProgress)
            })
            && !scan.turn_events.iter().any(|event| {
                matches!(event,
                SourceTurnEvent::Turn(_, _, turn) if turn.turn_id == turn_id)
            })
        {
            let pool = store.thread_history_db().await?;
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "SELECT EXISTS(SELECT 1 FROM thread_items WHERE turn_id = ",
            );
            query.push_bind(turn_id).push(" AND thread_id IN (");
            let mut ids = query.separated(", ");
            ids.push_bind(params.thread_id.to_string());
            for segment in graph.lineage.segments() {
                ids.push_bind(segment.rollout_id().to_string());
            }
            ids.push_unseparated("))");
            let has_rows: i64 = query
                .build_query_scalar()
                .fetch_one(pool)
                .await
                .map_err(super::thread_history_error)?;
            if has_rows == 0 {
                // The SQLite query is the snapshot point only if no source changed
                // since the root scan. An append could otherwise precede the query
                // while its items are absent from the captured root snapshot.
                #[cfg(test)]
                pause_source_item_before_revalidation(params.thread_id).await;
                if !uncertified_items::sources_still_current(
                    store,
                    params.thread_id,
                    &graph,
                    &scan,
                    None,
                )
                .await?
                {
                    return Err(ThreadStoreError::Conflict {
                        message: "rotated thread sources changed while listing items".to_string(),
                    });
                }
                return Ok(Some(ItemPage {
                    items: Vec::new(),
                    next_cursor: None,
                    backwards_cursor: None,
                }));
            }
        }
        // No canonical items were found; the compatibility reader does not certify SQLite.
        return Ok(None);
    }
    let anchor_ordinal = if let Some(ListItemsPosition::ItemAnchor { item_id }) =
        params.position.as_ref()
    {
        match all.iter().find(|item| item.item.item_id == *item_id) {
            Some(item) => Some(item.ordinal),
            None => {
                if !uncertified_items::sources_still_current(
                    store,
                    params.thread_id,
                    &graph,
                    &scan,
                    root.root_snapshot.as_ref(),
                )
                .await?
                {
                    return Err(ThreadStoreError::Conflict {
                        message: "rotated thread sources changed while listing items".to_string(),
                    });
                }
                return Err(ThreadStoreError::InvalidRequest {
                    message:
                        "cursor.itemId does not identify an item in the requested history scope"
                            .to_string(),
                });
            }
        }
    } else {
        None
    };
    let by_ordinal: HashMap<u64, &AggregateItem> =
        all.iter().map(|item| (item.ordinal, item)).collect();
    if by_ordinal.len() != all.len() {
        return Err(ThreadStoreError::Conflict {
            message: "ambiguous source item positions".to_string(),
        });
    }
    // Bind each set once. A fork can cover more turns and segments than
    // SQLite allows individual parameters in a statement.
    let rollout_ids = graph
        .lineage
        .segments()
        .iter()
        .map(|segment| segment.rollout_id().to_string())
        .collect::<Vec<_>>();
    let pool = store.thread_history_db().await?;
    let mut transaction = pool.begin().await.map_err(super::thread_history_error)?;
    let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
        "SELECT turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json FROM thread_items WHERE turn_id IN (SELECT value FROM json_each(",
    );
    query
        .push_bind(serde_json::to_string(&selected_turns).map_err(super::thread_history_error)?)
        .push(")) AND thread_id IN (SELECT value FROM json_each(")
        .push_bind(serde_json::to_string(&rollout_ids).map_err(super::thread_history_error)?)
        .push("))");
    if expected_items.is_some() {
        // Only these original positions can match a canonical item below.
        // Don't read an oversized turn's entire SQLite payload for one page.
        if let (Some(low), Some(high)) = (by_ordinal.keys().min(), by_ordinal.keys().max()) {
            query
                .push(" AND rollout_ordinal BETWEEN ")
                .push_bind(sqlite_integer(*low, "rollout ordinal")?)
                .push(" AND ")
                .push_bind(sqlite_integer(*high, "rollout ordinal")?);
        } else {
            query.push(" AND 0");
        }
    }
    // Compare every matching row, including the tail of a large fork,
    // without retaining a second copy of the selected items in memory.
    let mut rows = query.build().fetch(&mut *transaction);
    while let Some(row) = rows.try_next().await.map_err(super::thread_history_error)? {
        let row = stored_thread_item_row(row)?;
        let Some(expected) = u64::try_from(row.position.rollout_ordinal)
            .ok()
            .and_then(|ordinal| by_ordinal.get(&ordinal))
        else {
            continue;
        };
        if row.item.turn_id == expected.item.turn_id
            && row.item.item_id == expected.item.item_id
            && row.item.updated_at_ordinal == expected.item.updated_at_ordinal
        {
            match uncertified_items::compare_item_json(
                &row.item.item_json,
                &expected.item.item_json,
            ) {
                uncertified_items::ItemComparison::Equivalent => {}
                uncertified_items::ItemComparison::Contradict => {
                    return Err(ThreadStoreError::Conflict {
                        message: "thread item projection disagrees with the selected rollout"
                            .to_string(),
                    });
                }
                uncertified_items::ItemComparison::Uncertain => {
                    tracing::warn!(thread_id = %params.thread_id, "thread item representation differs; returning source item")
                }
            }
        }
    }
    drop(rows);
    drop(by_ordinal);
    let mut selected = all
        .into_iter()
        .filter(|item| {
            if params
                .after_updated_at_ordinal
                .is_some_and(|ordinal| item.item.updated_at_ordinal <= ordinal)
                || params
                    .before_updated_at_ordinal
                    .is_some_and(|ordinal| item.item.updated_at_ordinal >= ordinal)
            {
                return false;
            }
            if params
                .item_ids
                .as_ref()
                .is_some_and(|ids| !ids.contains(&item.item.item_id))
            {
                return false;
            }
            if let Some(anchor) = anchor_ordinal {
                return match params.sort_direction {
                    crate::SortDirection::Asc => item.ordinal > anchor,
                    crate::SortDirection::Desc => item.ordinal < anchor,
                };
            }
            let ordinal = if params.sort_key == crate::ItemSortKey::UpdatedAtOrdinal {
                item.item.updated_at_ordinal
            } else {
                item.ordinal
            };
            cursor.as_ref().is_none_or(|cursor| {
                match (params.sort_direction, cursor.include_anchor) {
                    (crate::SortDirection::Asc, true) => ordinal >= cursor.rollout_ordinal,
                    (crate::SortDirection::Asc, false) => ordinal > cursor.rollout_ordinal,
                    (crate::SortDirection::Desc, true) => ordinal <= cursor.rollout_ordinal,
                    (crate::SortDirection::Desc, false) => ordinal < cursor.rollout_ordinal,
                }
            })
        })
        .collect::<Vec<_>>();
    let page_ordinal = |item: &AggregateItem| {
        if params.sort_key == crate::ItemSortKey::UpdatedAtOrdinal {
            item.item.updated_at_ordinal
        } else {
            item.ordinal
        }
    };
    selected.sort_by_key(|item| page_ordinal(item));
    if selected
        .windows(2)
        .any(|pair| page_ordinal(&pair[0]) == page_ordinal(&pair[1]))
    {
        return Err(ThreadStoreError::Conflict {
            message: "ambiguous source item positions".to_string(),
        });
    }
    if params.sort_direction == crate::SortDirection::Desc {
        selected.reverse();
    }
    let has_more = shortened || selected.len() > params.page_size;
    selected.truncate(params.page_size);
    let backwards_cursor = selected
        .first()
        .map(|item| {
            serialize_cursor(
                params.thread_id,
                graph.lineage.root_rollout_id(),
                scope.clone(),
                sqlite_integer(page_ordinal(item), "rollout ordinal")?,
                true,
            )
        })
        .transpose()?;
    let next_cursor = if has_more {
        selected
            .last()
            .map(|item| {
                serialize_cursor(
                    params.thread_id,
                    graph.lineage.root_rollout_id(),
                    scope.clone(),
                    sqlite_integer(page_ordinal(item), "rollout ordinal")?,
                    false,
                )
            })
            .transpose()?
    } else {
        None
    };
    #[cfg(test)]
    pause_source_item_before_revalidation(params.thread_id).await;
    if !uncertified_items::sources_still_current(
        store,
        params.thread_id,
        &graph,
        &scan,
        root.root_snapshot.as_ref(),
    )
    .await?
    {
        return Err(ThreadStoreError::Conflict {
            message: "rotated thread sources changed while listing items".to_string(),
        });
    }
    transaction
        .commit()
        .await
        .map_err(super::thread_history_error)?;
    Ok(Some(ItemPage {
        items: selected.into_iter().map(|item| item.item).collect(),
        next_cursor,
        backwards_cursor,
    }))
}

/// Treats a fully projected root thread as one logical ordinal range instead of its segments.
///
/// Immutable predecessors were validated when their SQLite rows were projected. Revalidating
/// every predecessor during an indexed page would make the request depend on thread length.
pub(in crate::local) async fn indexed_same_thread_lineage(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<RolloutLineage>> {
    let Some(resolved) =
        super::super::thread_rollout_resolver::resolve_current_including_archived(store, thread_id)
            .await?
    else {
        return Ok(None);
    };
    indexed_same_thread_lineage_from_resolved(store, thread_id, resolved).await
}

async fn indexed_same_thread_lineage_from_resolved(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    resolved: ResolvedThreadRollout,
) -> ThreadStoreResult<Option<RolloutLineage>> {
    let rollout_id = resolved.rollout_id;
    let rollout_path = resolved.path;
    let authenticated_session_meta = resolved.authenticated_session_meta;
    let Some(projection) = super::projection_state(store, rollout_id).await? else {
        return Ok(None);
    };
    if !projection.lineage_complete {
        return Ok(None);
    }
    let Some(state_db) = store.state_db().await else {
        return Ok(None);
    };
    let Some(metadata) =
        state_db
            .get_thread(thread_id)
            .await
            .map_err(|error| ThreadStoreError::Internal {
                message: format!("failed to read indexed thread metadata: {error}"),
            })?
    else {
        return Ok(None);
    };
    if metadata.archived_at.is_some() {
        return Ok(None);
    }

    let Ok(file_metadata) = tokio::fs::metadata(rollout_path.as_path()).await else {
        return Ok(None);
    };
    if file_metadata.len() != projection.next_byte_offset {
        return Ok(None);
    }

    let session_meta = match authenticated_session_meta {
        Some(session_meta) => session_meta,
        None => {
            let Ok(session_meta) =
                codex_rollout::read_session_meta_line_exact(rollout_path.as_path()).await
            else {
                return Ok(None);
            };
            session_meta.meta
        }
    };
    if session_meta.id != thread_id
        || session_meta.history_mode != ThreadHistoryMode::Paginated
        || session_meta.attached_thread
        || session_meta.forked_from_id.is_some()
        || session_meta.history_base.is_some()
        || session_meta.subagent_history_start_ordinal.is_some()
    {
        return Ok(None);
    }

    Ok(Some(RolloutLineage::from_segments(
        thread_id,
        rollout_id,
        rollout_path.clone(),
        vec![RolloutLineageSegment {
            thread_id,
            rollout_id,
            segment_id: session_meta.segment_id,
            rollout_path,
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
    )))
}

/// Checks the complete root checkpoint without resolving the selected rollout a second time.
///
/// Forked histories retain the caller's complete lineage check. A complete same-thread native
/// `history_base` projection is already one logical ordinal range. Empty turns are valid in any
/// status; out-of-band projection mutations invalidate the checkpoint through SQLite triggers.
pub(in crate::local) async fn has_complete_root_projection_for_resolved(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    resolved: ResolvedThreadRollout,
) -> ThreadStoreResult<bool> {
    let Some(meta) = resolved.authenticated_session_meta.as_ref() else {
        return Ok(false);
    };
    if meta.id != thread_id
        || meta.history_mode != ThreadHistoryMode::Paginated
        || meta.history_base.is_none()
        || meta.attached_thread
        || meta.forked_from_id.is_some()
        || meta.subagent_history_start_ordinal.is_some()
    {
        return Ok(false);
    }
    let Some(state_db) = store.state_db().await else {
        return Ok(false);
    };
    let Some(metadata) = state_db
        .get_thread(thread_id)
        .await
        .map_err(super::thread_history_error)?
    else {
        return Ok(false);
    };
    if metadata.archived_at.is_some()
        || !codex_rollout::rollout_paths_match(&metadata.rollout_path, &resolved.path).await
    {
        return Ok(false);
    }
    super::projection_certificate::certificate_is_current_for_single_owner(
        store,
        resolved.rollout_id,
        &resolved.path,
        thread_id,
    )
    .await
}

/// Read an existing segmented legacy projection without exposing indexed cursors.
pub(in crate::local) async fn list_segmented_legacy_turns(
    store: &LocalThreadStore,
    params: ListTurnsParams,
) -> ThreadStoreResult<Option<TurnPage>> {
    list_segmented_legacy_turns_with_lookup(store, params, LegacyProjectionLookup::Backfill).await
}

/// Reads a complete legacy projection without creating or rebuilding its history database.
pub(in crate::local) async fn list_existing_segmented_legacy_turns(
    store: &LocalThreadStore,
    params: ListTurnsParams,
) -> ThreadStoreResult<Option<TurnPage>> {
    list_segmented_legacy_turns_with_lookup(store, params, LegacyProjectionLookup::ExistingOnly)
        .await
}

/// Checks legacy projection completeness without starting an initial history backfill.
pub(in crate::local) async fn has_complete_segmented_legacy_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadStoreResult<bool> {
    Ok(
        existing_legacy_projection(store, thread_id, LegacyProjectionLookup::ExistingOnly)
            .await?
            .is_some(),
    )
}

async fn list_segmented_legacy_turns_with_lookup(
    store: &LocalThreadStore,
    params: ListTurnsParams,
    lookup: LegacyProjectionLookup,
) -> ThreadStoreResult<Option<TurnPage>> {
    validate_page_size(params.page_size)?;
    let _live_writer_guard = store.live_writer_locks.lock(params.thread_id).await;
    let Some((pool, rollout_id)) =
        existing_legacy_projection(store, params.thread_id, lookup).await?
    else {
        return Ok(None);
    };
    let indexed_cursor = match params.cursor.as_deref() {
        Some(cursor) => Some(legacy_turn_cursor_to_index(pool, rollout_id, cursor).await?),
        None => None,
    };
    let page = page_indexed_turn_rows(
        pool,
        rollout_id,
        indexed_cursor.as_deref(),
        params.page_size,
        params.sort_direction,
    )
    .await?;
    let mut turns = Vec::with_capacity(page.rows.len());
    for turn in page.rows {
        let items = match params.items_view {
            StoredTurnItemsView::NotLoaded => Vec::new(),
            StoredTurnItemsView::Summary => {
                load_legacy_summary_items(pool, rollout_id, &turn).await?
            }
        };
        turns.push(StoredTurn {
            metadata_position: None,
            cursor: None,
            turn_id: turn.turn_id,
            client_turn_id: turn.client_turn_id,
            root_turn_id: turn.root_turn_id,
            items,
            items_view: params.items_view,
            status: turn.status,
            error: turn.error,
            started_at: turn.started_at,
            completed_at: turn.completed_at,
            duration_ms: turn.duration_ms,
        });
    }
    Ok(Some(TurnPage {
        turns,
        items_revision: None,
        next_cursor: indexed_turn_cursor_to_legacy(pool, rollout_id, page.next_cursor.as_deref())
            .await?,
        backwards_cursor: indexed_turn_cursor_to_legacy(
            pool,
            rollout_id,
            page.backwards_cursor.as_deref(),
        )
        .await?,
    }))
}

/// Hydrate indexed items without changing the legacy public items API.
pub(in crate::local) async fn list_segmented_legacy_items(
    store: &LocalThreadStore,
    params: ListItemsParams,
) -> ThreadStoreResult<Option<ItemPage>> {
    validate_page_size(params.page_size)?;
    let _live_writer_guard = store.live_writer_locks.lock(params.thread_id).await;
    let Some((pool, rollout_id)) =
        existing_legacy_projection(store, params.thread_id, LegacyProjectionLookup::Backfill)
            .await?
    else {
        return Ok(None);
    };
    let page = page_indexed_item_rows(pool, rollout_id, &params).await?;
    Ok(Some(ItemPage {
        items: page.rows.into_iter().map(|row| row.item).collect(),
        next_cursor: page.next_cursor,
        backwards_cursor: page.backwards_cursor,
    }))
}

async fn existing_legacy_projection(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    lookup: LegacyProjectionLookup,
) -> ThreadStoreResult<Option<(&sqlx::SqlitePool, RolloutId)>> {
    let Some(state_db) = store.state_db().await else {
        return Ok(None);
    };
    let Some(metadata) = state_db
        .get_thread(thread_id)
        .await
        .map_err(super::thread_history_error)?
    else {
        return Ok(None);
    };
    if metadata.history_mode != ThreadHistoryMode::Legacy {
        return Ok(None);
    }
    let rollout_id =
        super::super::thread_rollout_resolver::rollout_id_from_path_or_legacy_thread_id(
            metadata.rollout_path.as_path(),
            thread_id,
            ThreadHistoryMode::Legacy,
        )?;

    let session_meta = match codex_rollout::read_session_meta_line(&metadata.rollout_path).await {
        Ok(session_meta) => session_meta.meta,
        Err(_) => return Ok(None),
    };
    if session_meta.id != thread_id
        || session_meta.history_mode != ThreadHistoryMode::Legacy
        || session_meta.segment_id.is_none()
        || session_meta.subagent_history_start_ordinal.is_some()
        || session_meta.history_base.is_some()
    {
        return Ok(None);
    }

    let mut reader = match codex_rollout::open_rollout_line_reader(&metadata.rollout_path).await {
        Ok(reader) => reader,
        Err(_) => return Ok(None),
    };
    let mut saw_session_meta = false;
    while let Some(line) = reader
        .next_line()
        .await
        .map_err(super::thread_history_error)?
    {
        if line.trim().is_empty() {
            continue;
        }
        let line = match codex_rollout::RolloutRecorder::parse_rollout_line_bytes(line.as_bytes()) {
            Ok(Some(line)) => line,
            Ok(None) => continue,
            Err(_) => return Ok(None),
        };
        if !saw_session_meta {
            if !matches!(line.item, RolloutItem::SessionMeta(_)) {
                return Ok(None);
            }
            saw_session_meta = true;
            continue;
        }
        if let RolloutItem::RolloutReference(reference) = line.item
            && (reference.thread_id != Some(thread_id)
                || reference.nth_user_message.is_some()
                || reference
                    .compacted_replacement_history_filter_texts
                    .as_ref()
                    .is_some_and(|filters| !filters.is_empty()))
        {
            return Ok(None);
        }
        break;
    }

    let rollout_len =
        match super::super::live_writer::legacy_rollout_jsonl_len(&metadata.rollout_path).await {
            Ok(len) => len,
            Err(_) => return Ok(None),
        };

    let db_path = store.config.sqlite.thread_history_db_path();
    let db_exists = tokio::fs::try_exists(db_path)
        .await
        .map_err(super::thread_history_error)?;
    if !db_exists && lookup == LegacyProjectionLookup::ExistingOnly {
        return Ok(None);
    }
    if !db_exists
        && let Err(error) = super::super::live_writer::backfill_segmented_legacy_projection(
            store,
            thread_id,
            metadata.rollout_path.as_path(),
        )
        .await
    {
        tracing::warn!("failed to backfill segmented legacy history for {thread_id}: {error}");
        return Ok(None);
    }

    let pool = store.thread_history_db().await?;
    let mut projected_len = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ? LIMIT 1",
    )
    .bind(rollout_id.to_string())
    .fetch_optional(pool)
    .await
    .map_err(super::thread_history_error)?;
    let projection_is_current = projected_len
        .and_then(|offset| u64::try_from(offset).ok())
        .is_some_and(|offset| offset == rollout_len);
    if !projection_is_current && lookup == LegacyProjectionLookup::Backfill {
        if let Err(error) = super::super::live_writer::backfill_segmented_legacy_projection(
            store,
            thread_id,
            metadata.rollout_path.as_path(),
        )
        .await
        {
            tracing::warn!("failed to backfill segmented legacy history for {thread_id}: {error}");
            return Ok(None);
        }
        projected_len = sqlx::query_scalar::<_, i64>(
            "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ? LIMIT 1",
        )
        .bind(rollout_id.to_string())
        .fetch_optional(pool)
        .await
        .map_err(super::thread_history_error)?;
    }
    Ok(projected_len
        .and_then(|offset| u64::try_from(offset).ok())
        .filter(|offset| *offset == rollout_len)
        .map(|_| (pool, rollout_id)))
}

async fn legacy_turn_cursor_to_index(
    pool: &sqlx::SqlitePool,
    thread_id: RolloutId,
    cursor: &str,
) -> ThreadStoreResult<String> {
    let legacy: LegacyProjectionCursor =
        serde_json::from_str(cursor).map_err(|_| invalid_cursor(cursor))?;
    let ordinal = sqlx::query_scalar::<_, i64>(
        "SELECT rollout_ordinal FROM thread_turns WHERE thread_id = ? AND turn_id = ? LIMIT 1",
    )
    .bind(thread_id.to_string())
    .bind(legacy.turn_id)
    .fetch_optional(pool)
    .await
    .map_err(super::thread_history_error)?
    .ok_or_else(|| invalid_cursor(cursor))?;
    serialize_cursor(
        thread_id,
        thread_id,
        CursorScope::Turns,
        ordinal,
        legacy.include_anchor,
    )
}

async fn indexed_turn_cursor_to_legacy(
    pool: &sqlx::SqlitePool,
    thread_id: ThreadId,
    cursor: Option<&str>,
) -> ThreadStoreResult<Option<String>> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let indexed = parse_cursor(Some(cursor), thread_id, thread_id, CursorScope::Turns)?
        .ok_or_else(|| invalid_cursor(cursor))?;
    let ordinal = i64::try_from(indexed.rollout_ordinal).map_err(|_| invalid_cursor(cursor))?;
    let turn_id = sqlx::query_scalar::<_, String>(
        "SELECT turn_id FROM thread_turns WHERE thread_id = ? AND rollout_ordinal = ? LIMIT 1",
    )
    .bind(thread_id.to_string())
    .bind(ordinal)
    .fetch_optional(pool)
    .await
    .map_err(super::thread_history_error)?
    .ok_or_else(|| invalid_cursor(cursor))?;
    serde_json::to_string(&LegacyProjectionCursor {
        turn_id,
        include_anchor: indexed.include_anchor,
    })
    .map(Some)
    .map_err(super::thread_history_error)
}

pub(in crate::local) async fn validate_thread_for_paginated_reads(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    include_archived: bool,
    operation: &'static str,
) -> ThreadStoreResult<()> {
    prepare_paginated_read(
        store,
        thread_id,
        include_archived,
        operation,
        /*project_unindexed*/ false,
    )
    .await
}

async fn prepare_paginated_read(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    include_archived: bool,
    operation: &'static str,
    project_unindexed: bool,
) -> ThreadStoreResult<()> {
    let Some(state_db) = store.state_db().await else {
        return Err(ThreadStoreError::Unsupported { operation });
    };
    let check_index = || async {
        let Some(metadata) =
            state_db
                .get_thread(thread_id)
                .await
                .map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to read thread metadata: {err}"),
                })?
        else {
            return Ok(false);
        };
        if metadata.archived_at.is_some() && !include_archived {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!("thread {thread_id} is archived"),
            });
        }
        match metadata.history_mode {
            ThreadHistoryMode::Legacy => Err(ThreadStoreError::Unsupported { operation }),
            ThreadHistoryMode::Paginated => Ok(true),
        }
    };
    if check_index().await? {
        return Ok(());
    }
    if project_unindexed && store.live_recorders.lock().await.contains_key(&thread_id) {
        // The index can appear even if projecting the first append failed. Recheck
        // access under the writer lock, then catch up the live rollout either way.
        let _guard = store.live_writer_locks.lock(thread_id).await;
        let indexed = check_index().await?;
        if let Ok((recorder, rollout_id, ThreadHistoryMode::Paginated, _)) =
            crate::local::live_writer::live_writer_parts(store, thread_id).await
            && recorder.has_flushed_creation_meta()
        {
            recorder
                .check_writer_failure()
                .map_err(super::thread_history_error)?;
            return crate::local::thread_history_materialization::materialize_to_sqlite(
                store,
                rollout_id,
                recorder.rollout_path(),
            )
            .await;
        }
        if indexed {
            return Ok(());
        }
    }
    Err(ThreadStoreError::Unsupported { operation })
}

async fn load_inherited_summary_items(
    pool: &sqlx::SqlitePool,
    lineage: &RolloutLineage,
    turn: &StoredTurnRow,
) -> ThreadStoreResult<(Option<u64>, Vec<StoredThreadItem>)> {
    let source = find_source_turn(pool, lineage, turn.turn_id.as_str()).await?;
    let segment = lineage.segment_for_position(
        source.rollout_id,
        u64::try_from(source.rollout_ordinal)
            .map_err(|_| invalid_cursor("negative rollout ordinal"))?,
    )?;
    let start_ordinal = sqlite_integer(segment.start_ordinal(), "rollout ordinal")?;
    let end_ordinal = segment
        .end_ordinal()
        .map(|ordinal| sqlite_integer(ordinal, "rollout ordinal"))
        .transpose()?;
    let rows = sqlx::query(
        r#"
SELECT turn_id, item_id, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json
FROM thread_items
WHERE thread_id = ?
  AND turn_id = ?
  AND rollout_ordinal >= ?
  AND (? IS NULL OR rollout_ordinal < ?)
  AND (item_id = ? OR item_id = ?)
ORDER BY rollout_ordinal ASC
        "#,
    )
    .bind(source.rollout_id.to_string())
    .bind(turn.turn_id.as_str())
    .bind(start_ordinal)
    .bind(end_ordinal)
    .bind(end_ordinal)
    .bind(source.first_user_item_id)
    .bind(source.final_agent_item_id)
    .fetch_all(pool)
    .await
    .map_err(super::thread_history_error)?;
    let items = rows
        .into_iter()
        .map(stored_thread_item)
        .collect::<ThreadStoreResult<Vec<_>>>()?;
    let items = items
        .into_iter()
        .filter_map(|item| match segment.allows_stored_item(&item) {
            Ok(true) => Some(Ok(item)),
            Ok(false) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<ThreadStoreResult<_>>()?;
    Ok((u64::try_from(source.rollout_ordinal).ok(), items))
}

/// Preserve legacy summaries, including commentary-only implicit turns.
async fn load_legacy_summary_items(
    pool: &sqlx::SqlitePool,
    thread_id: ThreadId,
    turn: &StoredTurnRow,
) -> ThreadStoreResult<Vec<StoredThreadItem>> {
    let thread_id = thread_id.to_string();
    let rows = sqlx::query(
        r#"
SELECT turn_id, item_id, updated_at_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json
FROM thread_items
WHERE thread_id = ?
  AND turn_id = ?
  AND (
    item_id = ?
    OR item_id = (
        SELECT item_id
        FROM thread_items
        WHERE thread_id = ?
          AND turn_id = ?
          AND item_type = 'userMessage'
        ORDER BY rollout_ordinal ASC
        LIMIT 1
    )
    OR item_id = (
        SELECT item_id
        FROM thread_items
        WHERE thread_id = ?
          AND turn_id = ?
          AND item_type = 'agentMessage'
        ORDER BY rollout_ordinal DESC
        LIMIT 1
    )
  )
ORDER BY rollout_ordinal ASC
        "#,
    )
    .bind(thread_id.as_str())
    .bind(turn.turn_id.as_str())
    .bind(turn.first_user_item_id.as_deref())
    .bind(thread_id.as_str())
    .bind(turn.turn_id.as_str())
    .bind(thread_id.as_str())
    .bind(turn.turn_id.as_str())
    .fetch_all(pool)
    .await
    .map_err(super::thread_history_error)?;
    rows.into_iter().map(stored_thread_item).collect()
}

pub(super) fn parse_cursor(
    cursor: Option<&str>,
    requested_thread_id: ThreadId,
    root_rollout_id: RolloutId,
    scope: CursorScope,
) -> ThreadStoreResult<Option<HistoryCursor>> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let cursor_value: HistoryCursor =
        serde_json::from_str(cursor).map_err(|_| invalid_cursor(cursor))?;
    if cursor_value.requested_thread_id != requested_thread_id
        || cursor_value.root_rollout_id != root_rollout_id
        || cursor_value.scope != scope
    {
        return Err(invalid_cursor(cursor));
    }
    Ok(Some(cursor_value))
}

pub(super) fn serialize_cursor(
    requested_thread_id: ThreadId,
    root_rollout_id: RolloutId,
    scope: CursorScope,
    rollout_ordinal: i64,
    include_anchor: bool,
) -> ThreadStoreResult<String> {
    let rollout_ordinal =
        u64::try_from(rollout_ordinal).map_err(|_| invalid_cursor("negative rollout ordinal"))?;
    serde_json::to_string(&HistoryCursor {
        requested_thread_id,
        root_rollout_id,
        rollout_ordinal,
        include_anchor,
        scope,
    })
    .map_err(super::thread_history_error)
}

pub(super) fn stored_turn_row(row: sqlx::sqlite::SqliteRow) -> ThreadStoreResult<StoredTurnRow> {
    let status = match row.try_get::<String, _>("status")?.as_str() {
        "completed" => StoredTurnStatus::Completed,
        "interrupted" => StoredTurnStatus::Interrupted,
        "failed" => StoredTurnStatus::Failed,
        "inProgress" => StoredTurnStatus::InProgress,
        status => {
            return Err(ThreadStoreError::Internal {
                message: format!("unknown stored turn status: {status}"),
            });
        }
    };
    let error_json = row.try_get::<Option<String>, _>("error_json")?;
    let error = error_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(super::thread_history_error)?;
    Ok(StoredTurnRow {
        metadata_position: row.try_get("metadata_position")?,
        position: PhysicalHistoryPosition {
            rollout_ordinal: row.try_get("rollout_ordinal")?,
        },
        turn_id: row.try_get("turn_id")?,
        client_turn_id: row.try_get("client_turn_id")?,
        root_turn_id: row.try_get("root_turn_id")?,
        status,
        error,
        started_at: row.try_get("started_at")?,
        completed_at: row.try_get("completed_at")?,
        duration_ms: row.try_get("duration_ms")?,
        first_user_item_id: row.try_get("first_user_item_id")?,
        final_agent_item_id: row.try_get("final_agent_item_id")?,
        summary_items: Vec::new(),
    })
}

impl StoredSummaryColumns {
    pub(super) fn into_stored_items(self) -> ThreadStoreResult<Vec<StoredThreadItem>> {
        let mut summary_items = [
            StoredSummaryItemColumns {
                turn_id: self.summary_first_user_turn_id,
                item_id: self.summary_first_user_item_id,
                rollout_ordinal: self.summary_first_user_rollout_ordinal,
                updated_at_ordinal: self.summary_first_user_updated_at_ordinal,
                created_at_ms: self.summary_first_user_created_at_ms,
                started_at_ms: self.summary_first_user_started_at_ms,
                completed_at_ms: self.summary_first_user_completed_at_ms,
                item_json: self.summary_first_user_item_json,
            }
            .into_stored_item()?,
            StoredSummaryItemColumns {
                turn_id: self.summary_final_agent_turn_id,
                item_id: self.summary_final_agent_item_id,
                rollout_ordinal: self.summary_final_agent_rollout_ordinal,
                updated_at_ordinal: self.summary_final_agent_updated_at_ordinal,
                created_at_ms: self.summary_final_agent_created_at_ms,
                started_at_ms: self.summary_final_agent_started_at_ms,
                completed_at_ms: self.summary_final_agent_completed_at_ms,
                item_json: self.summary_final_agent_item_json,
            }
            .into_stored_item()?,
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        summary_items.sort_by_key(|(rollout_ordinal, _)| *rollout_ordinal);
        Ok(summary_items.into_iter().map(|(_, item)| item).collect())
    }
}

impl StoredSummaryItemColumns {
    fn into_stored_item(self) -> ThreadStoreResult<Option<(i64, StoredThreadItem)>> {
        let Some(item_id) = self.item_id else {
            return Ok(None);
        };
        let (
            Some(turn_id),
            Some(rollout_ordinal),
            Some(updated_at_ordinal),
            Some(created_at_ms),
            Some(item_json),
        ) = (
            self.turn_id,
            self.rollout_ordinal,
            self.updated_at_ordinal,
            self.created_at_ms,
            self.item_json,
        )
        else {
            return Err(ThreadStoreError::Internal {
                message: "stored summary item is missing joined columns".to_string(),
            });
        };
        Ok(Some((
            rollout_ordinal,
            StoredThreadItem {
                turn_id,
                item_id,
                updated_at_ordinal: stored_updated_at_ordinal(updated_at_ordinal)?,
                created_at_ms,
                started_at_ms: self.started_at_ms,
                completed_at_ms: self.completed_at_ms,
                payload: serde_json::from_str(&item_json).map_err(super::thread_history_error)?,
            },
        )))
    }
}

pub(super) fn stored_thread_item_row(
    row: sqlx::sqlite::SqliteRow,
) -> ThreadStoreResult<StoredThreadItemRow> {
    let rollout_ordinal = row.try_get::<i64, _>("rollout_ordinal")?;
    if rollout_ordinal < 0 {
        return Err(ThreadStoreError::Internal {
            message: format!("invalid stored item rollout ordinal: {rollout_ordinal}"),
        });
    }
    Ok(StoredThreadItemRow {
        position: PhysicalHistoryPosition { rollout_ordinal },
        item: stored_thread_item(row)?,
    })
}

fn stored_thread_item(row: sqlx::sqlite::SqliteRow) -> ThreadStoreResult<StoredThreadItem> {
    let updated_at_ordinal = stored_updated_at_ordinal(row.try_get("updated_at_ordinal")?)?;
    Ok(StoredThreadItem {
        turn_id: row.try_get("turn_id")?,
        item_id: row.try_get("item_id")?,
        updated_at_ordinal,
        created_at_ms: row.try_get("created_at_ms")?,
        started_at_ms: row.try_get("started_at_ms")?,
        completed_at_ms: row.try_get("completed_at_ms")?,
        payload: serde_json::from_str(row.try_get::<&str, _>("item_json")?)
            .map_err(super::thread_history_error)?,
    })
}

fn stored_updated_at_ordinal(updated_at_ordinal: i64) -> ThreadStoreResult<u64> {
    u64::try_from(updated_at_ordinal).map_err(|_| ThreadStoreError::Internal {
        message: format!("invalid stored item updated-at ordinal: {updated_at_ordinal}"),
    })
}

pub(super) fn invalid_cursor(cursor: &str) -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: format!("invalid cursor: {cursor}"),
    }
}
