use std::fs;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use codex_app_server_protocol::CodexErrorInfo;
use codex_app_server_protocol::ImageReference;
use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadTimelineEntry;
use codex_app_server_protocol::UserInput;
use codex_protocol::SegmentId;
use codex_protocol::ThreadId;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use codex_protocol::realtime::BemItemPresentation;
use codex_protocol::realtime::RealtimeItem;
use codex_protocol::realtime::RealtimeItemContent;
use codex_protocol::realtime::RealtimeSessionOutcome;
use codex_protocol::realtime::RealtimeTranscriptRole;
use codex_rollout::CompactedItem;
use codex_rollout::RolloutImageOwner;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::UNAVAILABLE_IMAGE_TEXT;
use pretty_assertions::assert_eq;
use tempfile::TempDir;

use super::*;
use crate::ItemSortKey;
use crate::ListItemsPosition;
use crate::ListTimelineParams;
use crate::SearchThreadOccurrencesParams;
use crate::SortDirection;
use crate::StoredTurnError;
use crate::StoredTurnStatus;
use crate::ThreadHistoryHead;
use crate::ThreadStore;
use crate::local::test_support::test_config;
use crate::local::thread_history::projection_state;
use crate::local::thread_history::realtime;
use crate::local::thread_history_materialization::materialize_to_sqlite;

async fn assert_history_head_matches_pages(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> ThreadHistoryHead {
    let history_head = crate::ThreadStore::read_history_head(store, thread_id)
        .await
        .expect("read history head");
    let expected = crate::store::default_read_history_head(store, thread_id)
        .await
        .expect("read descending history pages");
    assert_eq!(history_head, expected);
    history_head
}

#[tokio::test]
async fn read_history_head_tracks_turn_and_item_cursors_independently() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    materialize_to_sqlite(&store, thread_id, &rollout_path(home.path(), thread_id))
        .await
        .expect("project empty rollout");
    let empty = assert_history_head_matches_pages(&store, thread_id).await;
    assert_eq!(empty.turns_backwards_cursor, None);
    assert_eq!(empty.items_backwards_cursor, None);
    assert_eq!(empty.items_revision, None);

    let db = history_db(&store).await;
    for (turn_id, ordinal) in [("first", 1), ("latest", 4)] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            "completed",
            /*error_json*/ None,
            /*first_user_item_id*/ None,
            /*final_agent_item_id*/ None,
        )
        .await;
    }
    let turns_only = assert_history_head_matches_pages(&store, thread_id).await;
    assert!(turns_only.turns_backwards_cursor.is_some());
    assert_eq!(turns_only.items_backwards_cursor, None);
    // Direct fixture inserts invalidate the checkpoint until the writer publishes it.
    assert_eq!(turns_only.items_revision, None);

    insert_item(db, thread_id, "first", "a", /*rollout_ordinal*/ 2).await;
    insert_item(db, thread_id, "first", "b", /*rollout_ordinal*/ 3).await;
    sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = items_revision_byte_offset, items_revision = hex(randomblob(16)) WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .execute(db)
    .await
    .expect("publish the seeded projection");
    let latest = assert_history_head_matches_pages(&store, thread_id).await;
    assert_eq!(
        latest.turns_backwards_cursor,
        turns_only.turns_backwards_cursor
    );
    assert!(latest.items_backwards_cursor.is_some());
    assert!(latest.items_revision.is_some());

    // An older writer can advance the checkpoint without updating its revision.
    sqlx::query(
        "UPDATE thread_history_projection_state SET items_revision_byte_offset = 0 WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .execute(db)
    .await
    .unwrap();
    let stale = assert_history_head_matches_pages(&store, thread_id).await;
    assert_eq!(
        stale,
        ThreadHistoryHead {
            items_revision: None,
            ..latest
        }
    );
}

#[tokio::test]
async fn read_history_head_includes_inherited_history() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::default();
    let path = rollout_path(home.path(), parent);
    write_rollout_with_end(
        &path, parent, /*history_base*/ None, /*next_ordinal*/ 4,
    );
    write_rollout(
        &rollout_path(home.path(), child),
        child,
        Some(history_position(
            &path, parent, /*end_ordinal_exclusive*/ 3,
        )),
    );
    let db = history_db(&store).await;
    insert_turn(
        db,
        parent,
        "inherited",
        /*rollout_ordinal*/ 1,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    insert_item(
        db,
        parent,
        "inherited",
        "visible",
        /*rollout_ordinal*/ 2,
    )
    .await;
    insert_item(
        db,
        parent,
        "inherited",
        "excluded",
        /*rollout_ordinal*/ 3,
    )
    .await;

    let history_head = assert_history_head_matches_pages(&store, child).await;
    assert!(history_head.turns_backwards_cursor.is_some());
    assert!(history_head.items_backwards_cursor.is_some());
    assert_eq!(history_head.items_revision, None);

    insert_turn(
        db,
        child,
        "child",
        /*rollout_ordinal*/ 4,
        "inProgress",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    let split = assert_history_head_matches_pages(&store, child).await;
    assert_ne!(
        split.turns_backwards_cursor,
        history_head.turns_backwards_cursor
    );
    assert_eq!(
        split.items_backwards_cursor,
        history_head.items_backwards_cursor
    );
    assert_eq!(split.items_revision, None);
}

#[test]
fn source_turns_preserve_inherited_abort_and_distinct_reused_turn() {
    let parent = ThreadId::new();
    let child = ThreadId::new();
    let segment = RolloutLineageSegment {
        thread_id: child,
        rollout_id: child,
        segment_id: None,
        rollout_path: "child.jsonl".into(),
        start_ordinal: 10,
        physical_start_ordinal: 10,
        history_page_visible: true,
        history_page_start: None,
        end_ordinal_exclusive: None,
        jsonl_end_byte_offset: Some(100),
        end_byte_offset: Some(100),
        byte_boundary_recorded: false,
        physical_size: Some(100),
        filter_texts: Vec::new(),
        goal_supervisor_provenance:
            crate::local::goal_supervisor_history_repair::GoalSupervisorLineageProvenance::Untrusted,
        uses_history_base: true,
        uses_fork_boundary: false,
    };
    let mut parent_segment = segment.clone();
    parent_segment.thread_id = parent;
    parent_segment.rollout_id = parent;
    parent_segment.start_ordinal = 1;
    parent_segment.physical_start_ordinal = 1;
    parent_segment.end_ordinal_exclusive = Some(10);
    parent_segment.uses_history_base = false;
    let segments = [parent_segment, segment.clone()];
    let turn = |status| ThreadHistoryTurnMetadata {
        client_turn_id: (status == TurnStatus::InProgress).then(|| "client".to_string()),
        turn_id: "shared".to_string(),
        root_turn_id: Some("root".to_string()),
        status,
        error: None,
        started_at: Some(123),
        completed_at: None,
        duration_ms: None,
    };
    let start = || SourceTurnEvent::Turn(3, parent, turn(TurnStatus::InProgress));
    let abort = || SourceTurnEvent::Turn(11, child, turn(TurnStatus::Interrupted));

    let mut inherited = vec![start(), abort()];
    assert!(normalize_inherited_fork_interruptions(
        &mut inherited,
        &segments,
        &[],
        &[],
    ));
    let (turns, _) = reduce_aggregate_sources(inherited).unwrap();
    let inherited = &turns["shared"];
    assert_eq!(inherited.ordinal, 3);
    assert_eq!(inherited.owner, parent);
    assert_eq!(inherited.metadata.status, TurnStatus::Interrupted);
    assert_eq!(inherited.metadata.started_at, Some(123));
    assert_eq!(inherited.metadata.client_turn_id.as_deref(), Some("client"));
    assert_eq!(inherited.metadata.root_turn_id.as_deref(), Some("root"));

    let mut reused = vec![
        start(),
        SourceTurnEvent::Turn(10, child, turn(TurnStatus::InProgress)),
        abort(),
    ];
    assert!(normalize_inherited_fork_interruptions(
        &mut reused,
        &segments,
        &[],
        &[],
    ));
    let (turns, _) = reduce_aggregate_sources(reused).unwrap();
    let reused = &turns["shared"];
    assert_eq!(reused.ordinal, 10);
    assert_eq!(reused.owner, child);
    assert_eq!(reused.metadata.status, TurnStatus::Interrupted);

    let local_item = SourceItemAnchor {
        ordinal: 10,
        owner: child,
        turn_id: "shared".to_string(),
        item_id: "item".to_string(),
        payload_bytes: 100,
    };
    assert!(!normalize_inherited_fork_interruptions(
        &mut [start(), abort()],
        &segments,
        &[],
        &[local_item],
    ));
    let mut trimmed = segment.clone();
    trimmed.history_page_start = Some(10);
    assert!(!normalize_inherited_fork_interruptions(
        &mut [start(), abort()],
        &[segments[0].clone(), trimmed],
        &[],
        &[],
    ));
    let mut same_owner = segments[0].clone();
    same_owner.thread_id = child;
    assert!(!normalize_inherited_fork_interruptions(
        &mut [start(), abort()],
        &[same_owner, segment],
        &[],
        &[],
    ));
}

async fn source_item_race_fixture() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    String,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout_with_end(&predecessor, thread_id, None, 6);
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 6)),
    );
    append_timeline_record(
        &root,
        7,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root,
        8,
        timeline_user_item(thread_id, "turn", "existing", "old"),
    );
    append_timeline_record(
        &root,
        9,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    let (_, item_cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    (
        home,
        store,
        thread_id,
        root,
        item_cursor.expect("existing item cursor"),
    )
}

async fn full_turn_batch_fixture() -> (TempDir, LocalThreadStore, ThreadId, std::path::PathBuf) {
    let (home, store, thread_id, root, _) = source_item_race_fixture().await;
    append_timeline_record(
        &root,
        10,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "second".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(30),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root,
        11,
        timeline_user_item(thread_id, "second", "second-item", "second"),
    );
    append_timeline_record(
        &root,
        12,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "second".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(30),
            completed_at: Some(40),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    (home, store, thread_id, root)
}

#[tokio::test]
async fn source_full_turn_batch_matches_individual_pages_and_rejects_incomplete_selection() {
    let (_home, store, thread_id, _root) = full_turn_batch_fixture().await;
    let turn_ids = vec!["turn".to_string(), "second".to_string()];
    let batch = try_source_backed_full_turn_items(&store, thread_id, &turn_ids)
        .await
        .unwrap()
        .expect("complete source batch");
    for turn in &turn_ids {
        let page = store
            .list_items(item_params(
                thread_id,
                Some(turn),
                None,
                100,
                SortDirection::Asc,
            ))
            .await
            .unwrap();
        assert!(page.next_cursor.is_none());
        assert_eq!(batch[turn], page.items);
    }
    assert!(
        try_source_backed_full_turn_items(
            &store,
            thread_id,
            &["turn".to_string(), "missing".to_string()],
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        try_source_backed_full_turn_items(
            &store,
            thread_id,
            &["turn".to_string(), "turn".to_string()],
        )
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn source_full_turn_batch_rejects_replaced_root_at_revalidation() {
    let (_home, store, thread_id, root) = full_turn_batch_fixture().await;
    let pause = inject_source_item_pause(thread_id);
    let reader = store.clone();
    let request = tokio::spawn(async move {
        try_source_backed_full_turn_items(
            &reader,
            thread_id,
            &["turn".to_string(), "second".to_string()],
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("batch reached source revalidation");
    let replacement = root.with_extension("replacement");
    fs::write(&replacement, fs::read(&root).unwrap()).unwrap();
    fs::rename(replacement, &root).unwrap();
    pause.release.notify_one();
    assert!(request.await.unwrap().is_err());
}

#[tokio::test]
async fn source_full_turn_batch_rejects_missing_predecessor() {
    let (_home, store, thread_id, _root) = full_turn_batch_fixture().await;
    let (graph, _) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .expect("predecessor source");
    let predecessor = graph.lineage.segments()[0].rollout_path().to_path_buf();
    fs::remove_file(predecessor).unwrap();
    assert!(
        try_source_backed_full_turn_items(
            &store,
            thread_id,
            &["turn".to_string(), "second".to_string()],
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn source_pages_only_resolve_images_from_the_rollout_envelope()
-> Result<(), Box<dyn std::error::Error>> {
    let image = "data:image/png;base64,c2NyZWVuc2hvdA==";
    for envelope in [true, false] {
        let (home, store, id, root, _) = source_item_race_fixture().await;
        let reference = crate::local::test_support::store_image(
            home.path(),
            RolloutImageOwner::new(id.into(), id),
            image,
        )
        .await;
        let RolloutItem::EventMsg {
            event: EventMsg::ItemCompleted(mut event),
            ..
        } = timeline_user_item(id, "turn", "existing", "")
        else {
            unreachable!();
        };
        let codex_protocol::items::TurnItem::UserMessage(message) = &mut event.item else {
            unreachable!();
        };
        message.content = vec![
            UserInput::Image {
                image: ImageReference::Inline { url: reference },
                detail: None,
            }
            .into_core(),
        ];
        let line = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(10),
            item: RolloutItem::EventMsg(EventMsg::ItemCompleted(event)),
        };
        let encoded = codex_rollout::encode_rollout_line(&line)?;
        let expected = if envelope {
            image.to_string()
        } else {
            // The encoder's compatibility image is also the decoder's safe
            // replacement for a raw token, even when the digest exists.
            let value: serde_json::Value = serde_json::from_str(&encoded)?;
            let pointer = value["images"][0]["pointer"].as_str().unwrap();
            let fallback = value.pointer(pointer).unwrap().as_str().unwrap();
            assert_ne!(fallback, image);
            fallback.to_string()
        };
        let record = if envelope {
            encoded
        } else {
            serde_json::to_string(&line)?
        };
        writeln!(fs::OpenOptions::new().append(true).open(&root)?, "{record}")?;
        let page = super::source_backed_items(
            &store,
            &item_params(id, Some("turn"), None, 1, SortDirection::Asc),
        )
        .await?
        .expect("uncertified item page");
        let summary = super::source_backed_turns(
            &store,
            &turn_params(
                id,
                None,
                1,
                SortDirection::Desc,
                StoredTurnItemsView::Summary,
            ),
            super::TurnReadOptions::default(),
        )
        .await?
        .expect("uncertified summary");
        assert_eq!(item_ids(&page), ["existing"]);
        assert_eq!(page.items[0].updated_at_ordinal, 10);
        assert_eq!(summary.turns[0].items, page.items);
        let ThreadItemPayload::UserMessage { content, .. } = &page.items[0].payload else {
            unreachable!();
        };
        assert_eq!(
            content,
            &[UserInput::Image {
                image: ImageReference::Inline {
                    url: expected.into()
                },
                detail: None,
            }]
        );
    }
    Ok(())
}

#[tokio::test]
async fn oversized_source_turn_can_page_updates_and_display_a_summary() {
    let (_home, store, thread_id, root, _) = source_item_race_fixture().await;
    for i in 0..5 {
        let id = format!("reason-{i}");
        let RolloutItem::EventMsg {
            event: EventMsg::ItemCompleted(mut event),
            ..
        } = timeline_user_item(thread_id, "turn", &id, "")
        else {
            unreachable!()
        };
        event.item =
            codex_protocol::items::TurnItem::Reasoning(codex_protocol::items::ReasoningItem {
                id,
                summary_text: vec!["x".repeat(1024)],
                raw_content: vec![],
            });
        append_timeline_record(
            &root,
            10 + i,
            RolloutItem::EventMsg(EventMsg::ItemCompleted(event)),
        );
    }
    append_timeline_record(
        &root,
        15,
        timeline_user_item(thread_id, "turn", "existing", "update"),
    );

    // Total payload exceeds the aggregate budget; no individual page does.
    uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, async {
            let get = async |params: &ListItemsParams| {
                super::source_backed_items(&store, params)
                    .await
                    .unwrap()
                    .unwrap()
            };
            let mut params = item_params(thread_id, Some("turn"), None, 1, SortDirection::Asc);
            let first = get(&params).await;
            assert_eq!(item_ids(&first), ["existing"]);
            assert_eq!(first.items[0].updated_at_ordinal, 15);
            params.position = first.next_cursor.map(ListItemsPosition::Cursor);
            assert_eq!(item_ids(&get(&params).await), ["reason-0"]);
            params.position = Some(ListItemsPosition::ItemAnchor {
                item_id: "existing".to_string(),
            });
            assert_eq!(item_ids(&get(&params).await), ["reason-0"]);
            let anchored = store
                .try_list_uncertified_turn_items(&params)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(item_ids(&anchored), ["reason-0"]);
            params.position = Some(ListItemsPosition::ItemAnchor {
                item_id: "missing".to_string(),
            });
            assert!(matches!(
                store.try_list_uncertified_turn_items(&params).await,
                Err(ThreadStoreError::InvalidRequest { .. })
            ));
            params.position = None;
            params.turn_id = None;
            params.sort_direction = SortDirection::Desc;
            assert_eq!(item_ids(&get(&params).await), ["reason-4"]);
            let summary = super::source_backed_turns(
                &store,
                &turn_params(
                    thread_id,
                    None,
                    1,
                    SortDirection::Desc,
                    StoredTurnItemsView::Summary,
                ),
                super::TurnReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(summary.turns[0].items.len(), 1);
            assert_eq!(summary.turns[0].items[0], first.items[0]);
            params.turn_id = Some("turn".to_string());
            params.page_size = 100;
            for direction in [SortDirection::Desc, SortDirection::Asc] {
                params.sort_direction = direction;
                params.position = None;
                let mut actual = Vec::new();
                loop {
                    let page = get(&params).await;
                    assert!(!page.items.is_empty());
                    actual.extend(page.items.into_iter().map(|item| item.item_id));
                    assert!(actual.len() <= 6);
                    let Some(cursor) = page.next_cursor else {
                        break;
                    };
                    params.position = Some(ListItemsPosition::Cursor(cursor));
                }
                if direction == SortDirection::Desc {
                    actual.reverse();
                }
                assert_eq!(
                    actual,
                    [
                        "existing", "reason-0", "reason-1", "reason-2", "reason-3", "reason-4"
                    ]
                );
            }
        })
        .await;
}

#[tokio::test]
async fn complete_fork_reads_one_oversized_turn_in_creation_order() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..12 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &format!("item-{n}"), &"x".repeat(1024)),
        );
    }
    append_timeline_record(
        &root,
        22,
        timeline_user_item(id, "turn", "existing", "latest"),
    );
    let params = item_params(id, None, None, 100, SortDirection::Asc);
    let expected = super::source_backed_items(&store, &params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(expected.items.len(), 13);
    assert_eq!(expected.items[0].updated_at_ordinal, 22);
    let (turns, items) = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, super::fork_pages(&store, id))
        .await
        .unwrap();
    assert_eq!(turn_ids(&turns), ["turn"]);
    assert!(items.next_cursor.is_none());
    assert_eq!(items.items, expected.items);
}

#[tokio::test]
async fn complete_fork_revalidates_the_predecessor_after_the_last_batch() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..6 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &format!("item-{n}"), &"x".repeat(1024)),
        );
    }
    let (graph, _) = uncertified_items::indexed_sources(&store, id)
        .await
        .unwrap()
        .unwrap();
    let predecessor = graph.lineage.segments()[0].rollout_path().to_path_buf();
    let pause = inject_source_item_pause(id);
    let request = tokio::spawn(async move {
        uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
            .scope(4096, super::fork_pages(&store, id))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("fork reached source revalidation");
    let replacement = predecessor.with_extension("replacement");
    fs::write(&replacement, fs::read(&predecessor).unwrap()).unwrap();
    fs::rename(replacement, &predecessor).unwrap();
    pause.release.notify_one();
    assert!(matches!(
        request.await.unwrap(),
        Err(ThreadStoreError::Conflict { .. })
    ));
}

#[tokio::test]
async fn complete_fork_reads_a_turn_larger_than_the_production_budget() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    let large = "x".repeat(9 * 1024 * 1024);
    for n in 0..8 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &format!("large-{n}"), &large),
        );
    }
    append_timeline_record(
        &root,
        18,
        timeline_user_item(id, "turn", "existing", "updated"),
    );
    let (turns, items) = super::fork_pages(&store, id).await.unwrap();
    assert_eq!(turn_ids(&turns), ["turn"]);
    assert_eq!(items.items.len(), 9);
    assert!(items.next_cursor.is_none());
    assert_eq!(items.items[0].item_id, "existing");
    assert_eq!(items.items[0].updated_at_ordinal, 18);
    for (index, item) in items.items.iter().skip(1).enumerate() {
        assert_eq!(item.item_id, format!("large-{index}"));
        assert!(
            serde_json::to_string(&item.payload)
                .unwrap()
                .contains(&large)
        );
    }
}

#[tokio::test]
async fn fork_and_item_anchor_cross_rotations_without_losing_updates() {
    let (home, store, id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let prior = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), id, prior);
    write_rollout(&predecessor, id, None);
    let large = "a".repeat(2600);
    for n in 0..3 {
        append_timeline_record(
            &predecessor,
            n + 1,
            timeline_user_item(id, "same", &format!("item-{n}"), &large),
        );
    }
    let root = rollout_path(home.path(), id);
    write_rollout(&root, id, Some(history_position(&predecessor, prior, 4)));
    for n in 3..6 {
        append_timeline_record(
            &root,
            n + 2,
            timeline_user_item(id, "same", &format!("item-{n}"), &large),
        );
    }
    append_timeline_record(
        &root,
        8,
        timeline_user_item(id, "same", "item-0", "last update"),
    );
    let mut params = item_params(id, Some("same"), None, 100, SortDirection::Asc);
    let reference = super::source_backed_items(&store, &params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reference.items.len(), 6);
    assert_eq!(reference.items[0].updated_at_ordinal, 8);
    uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, async {
            let (_, all) = super::fork_pages(&store, id).await.unwrap();
            assert!(all.next_cursor.is_none());
            assert_eq!(all.items, reference.items);
            for (direction, anchor) in [
                (SortDirection::Asc, "item-0"),
                (SortDirection::Desc, "item-5"),
            ] {
                params.sort_direction = direction;
                params.position = Some(ListItemsPosition::ItemAnchor {
                    item_id: anchor.to_string(),
                });
                let mut items = Vec::new();
                loop {
                    let page = super::source_backed_items(&store, &params)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(page.items.len(), 1);
                    items.extend(page.items);
                    assert!(items.len() < reference.items.len());
                    let Some(cursor) = page.next_cursor else {
                        break;
                    };
                    params.position = Some(ListItemsPosition::Cursor(cursor));
                }
                if direction == SortDirection::Desc {
                    items.reverse();
                    assert_eq!(items, reference.items[..5]);
                } else {
                    assert_eq!(items, reference.items[1..]);
                }
            }
        })
        .await;
}

#[tokio::test]
async fn complete_fork_has_no_fixed_batch_count() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..17 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &format!("item-{n}"), &"x".repeat(2600)),
        );
    }
    let (_, page) = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, super::fork_pages(&store, id))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 18);
    assert_eq!(page.items[17].item_id, "item-16");
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn complete_fork_compares_more_turns_than_one_bind_list() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..910 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, &format!("turn-{n}"), &format!("event-{n}"), "record"),
        );
    }
    let (_, page) = super::fork_pages(&store, id).await.unwrap();
    assert_eq!(page.items.len(), 911);
    assert_eq!(page.items[910].turn_id, "turn-909");
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn complete_fork_checks_projection_conflicts_past_forty_thousand_rows() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..40_001 {
        let name = format!("entry-{n}");
        append_timeline_record(&root, n + 10, timeline_user_item(id, "turn", &name, &name));
    }
    let db = history_db(&store).await;
    sqlx::query(
        "WITH RECURSIVE ids(n) AS (
            VALUES(0) UNION ALL SELECT n + 1 FROM ids WHERE n < 40000
         )
         INSERT INTO thread_items
            (thread_id, turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, item_type, item_json)
         SELECT ?, 'turn', 'entry-' || n, n + 10, n + 10, n * 1000, 'userMessage',
                json_object('type', 'userMessage', 'id', 'entry-' || n, 'content',
                    json_array(json_object('type', 'text', 'text', 'entry-' || n)))
         FROM ids",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    let (_, page) = super::fork_pages(&store, id).await.unwrap();
    assert_eq!(page.items.len(), 40_002);
    assert_eq!(page.items[40_001].item_id, "entry-40000");
    assert!(page.next_cursor.is_none());
    let updated = sqlx::query(
        "UPDATE thread_items SET item_json = json_set(item_json, '$.content[0].text', 'wrong')
            WHERE thread_id = ? AND item_id = 'entry-40000'",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    assert!(matches!(
        super::fork_pages(&store, id).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
}

#[tokio::test]
async fn event_window_reduces_multiple_updates_to_one_item() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..10 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", "existing", &"y".repeat(1024)),
        );
    }
    append_timeline_record(&root, 20, timeline_user_item(id, "turn", "other", "other"));
    append_timeline_record(
        &root,
        21,
        timeline_user_item(id, "turn", "existing", "last"),
    );
    let (_, expected) = super::fork_pages(&store, id).await.unwrap();
    let (_, received) = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, super::fork_pages(&store, id))
        .await
        .unwrap();
    assert_eq!(item_ids(&received), ["existing", "other"]);
    assert_eq!(received.items[0].updated_at_ordinal, 21);
    assert_eq!(received.items, expected.items);
    assert!(received.next_cursor.is_none());
}

#[tokio::test]
async fn event_window_returns_all_requested_ids_without_an_implicit_cursor() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    let mut ids = Vec::new();
    for n in 0..9 {
        let name = format!("entry-{n}");
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &name, &"z".repeat(1400)),
        );
        if n % 2 == 0 {
            ids.push(name);
        }
    }
    let mut params = item_params(id, Some("turn"), None, 100, SortDirection::Asc);
    params.item_ids = Some(ids.clone());
    let page = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, super::source_backed_items(&store, &params))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item_ids(&page), ids);
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn event_window_preserves_the_same_summary_across_many_updates() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..10 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", "existing", &"y".repeat(1024)),
        );
    }
    append_timeline_record(
        &root,
        20,
        timeline_user_item(id, "turn", "existing", "final"),
    );
    let params = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    let get = || super::source_backed_turns(&store, &params, super::TurnReadOptions::default());
    let expected = get().await.unwrap().unwrap();
    let actual = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, get())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual.turns[0].items.len(), 1);
    assert_eq!(actual.turns[0].items[0].updated_at_ordinal, 20);
    assert_eq!(actual.turns[0].items, expected.turns[0].items);
}

#[tokio::test]
async fn event_window_reads_complete_turns_without_falling_back_per_turn() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    for n in 0..10 {
        append_timeline_record(
            &root,
            n + 10,
            timeline_user_item(id, "turn", &format!("u{n}"), &"y".repeat(1024)),
        );
    }
    let ids = ["turn".to_string()];
    let expected = try_source_backed_full_turn_items(&store, id, &ids)
        .await
        .unwrap()
        .unwrap();
    let actual = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, try_source_backed_full_turn_items(&store, id, &ids))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual["turn"].len(), 11);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn complete_fork_rejects_an_indivisible_oversized_item() {
    let (_home, store, id, root, _) = source_item_race_fixture().await;
    append_timeline_record(
        &root,
        10,
        timeline_user_item(id, "turn", "huge", &"x".repeat(5000)),
    );
    let error = uncertified_items::TEST_SUMMARY_SOURCE_LIMIT
        .scope(4096, super::fork_pages(&store, id))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(uncertified_items::SUMMARY_SOURCE_SIZE_LIMIT_ERROR)
    );
}

#[tokio::test]
async fn source_full_turn_batch_verifies_large_combined_sources_in_order() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, None);
    let large = "x".repeat(9 * 1024 * 1024);
    for index in 0..4 {
        append_timeline_record(
            &predecessor,
            index + 1,
            timeline_user_item(thread_id, "older", &format!("older-{index}"), &large),
        );
    }
    let cutoff = history_position(&predecessor, predecessor_id, 5);
    let root = rollout_path(home.path(), thread_id);
    write_rollout(&root, thread_id, Some(cutoff));
    for index in 0..4 {
        append_timeline_record(
            &root,
            index + 6,
            timeline_user_item(thread_id, "newer", &format!("newer-{index}"), &large),
        );
    }
    let ids = ["older".to_string(), "newer".to_string()];
    let full = try_source_backed_full_turn_items(&store, thread_id, &ids)
        .await
        .unwrap()
        .unwrap();
    for turn in ["older", "newer"] {
        let page = store
            .list_items(item_params(
                thread_id,
                Some(turn),
                None,
                100,
                SortDirection::Asc,
            ))
            .await
            .unwrap();
        assert_eq!(
            item_ids(&page),
            (0..4)
                .map(|index| format!("{turn}-{index}"))
                .collect::<Vec<_>>()
        );
        assert!(page.next_cursor.is_none());
        assert_eq!(full[turn], page.items);
    }
}

#[tokio::test]
async fn source_full_turn_batch_rejects_replaced_predecessor_at_revalidation() {
    let (_home, store, thread_id, _root) = full_turn_batch_fixture().await;
    let (graph, _) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .expect("predecessor source");
    let predecessor = graph.lineage.segments()[0].rollout_path().to_path_buf();
    let pause = inject_source_item_pause(thread_id);
    let reader = store.clone();
    let request = tokio::spawn(async move {
        try_source_backed_full_turn_items(
            &reader,
            thread_id,
            &["turn".to_string(), "second".to_string()],
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("batch reached source revalidation");
    let replacement = predecessor.with_extension("replacement");
    fs::write(&replacement, fs::read(&predecessor).unwrap()).unwrap();
    fs::rename(replacement, &predecessor).unwrap();
    pause.release.notify_one();
    assert!(request.await.unwrap().is_err());
}

#[tokio::test]
async fn source_full_turn_batch_keeps_late_append_for_the_next_snapshot() {
    let (_home, store, thread_id, root) = full_turn_batch_fixture().await;
    let pause = inject_source_item_pause(thread_id);
    let reader = store.clone();
    let request = tokio::spawn(async move {
        try_source_backed_full_turn_items(
            &reader,
            thread_id,
            &["turn".to_string(), "second".to_string()],
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("batch reached source revalidation");
    append_timeline_record(
        &root,
        13,
        timeline_user_item(thread_id, "second", "late", "late"),
    );
    pause.release.notify_one();
    let captured = request.await.unwrap().unwrap().expect("captured batch");
    assert_eq!(
        captured["second"]
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["second-item"]
    );
    let fresh = try_source_backed_full_turn_items(
        &store,
        thread_id,
        &["turn".to_string(), "second".to_string()],
    )
    .await
    .unwrap()
    .expect("fresh batch");
    assert_eq!(
        fresh["second"]
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["second-item", "late"]
    );
}

#[tokio::test]
async fn source_full_turn_batch_respects_fork_cutoff_and_rejects_split_turn() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout(&parent_path, parent, None);
    append_timeline_record(
        &parent_path,
        1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "parent-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &parent_path,
        2,
        timeline_user_item(parent, "parent-turn", "inherited", "before"),
    );
    let cutoff = history_position(&parent_path, parent, 3);
    append_timeline_record(
        &parent_path,
        3,
        timeline_user_item(parent, "parent-turn", "after-cutoff", "after"),
    );
    let root = rollout_path(home.path(), child);
    write_rollout(&root, child, Some(cutoff));
    append_timeline_record(
        &root,
        4,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "child-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root,
        5,
        timeline_user_item(child, "child-turn", "local", "local"),
    );
    let ids = ["parent-turn".to_string(), "child-turn".to_string()];
    let batch = try_source_backed_full_turn_items(&store, child, &ids)
        .await
        .unwrap()
        .expect("distinct owners have a complete source batch");
    assert_eq!(
        batch["parent-turn"]
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["inherited"]
    );
    assert_eq!(
        batch["child-turn"]
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["local"]
    );

    append_timeline_record(
        &root,
        6,
        timeline_user_item(child, "parent-turn", "split", "split"),
    );
    assert!(
        try_source_backed_full_turn_items(&store, child, &ids)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn resume_item_cursor_depends_on_ancestor_creation_not_root_checkpoint() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, None);
    append_timeline_record(
        &predecessor,
        1,
        timeline_user_item(thread_id, "turn", "shared", "same"),
    );
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 2)),
    );
    append_timeline_record(
        &root,
        3,
        timeline_user_item(thread_id, "turn", "shared", "same"),
    );
    let root_before = fs::read(&root).unwrap();
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 4)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(root_before.len()).unwrap())
    .execute(db)
    .await
    .unwrap();

    let item_ordinal = |cursor: Option<String>| {
        parse_cursor(
            cursor.as_deref(),
            thread_id,
            thread_id,
            CursorScope::ItemsByCreatedAtOrdinal,
        )
        .unwrap()
        .unwrap()
        .rollout_ordinal
    };
    let (_, first) = store.resume_backwards_cursors(thread_id).await.unwrap();
    assert_eq!(item_ordinal(first), 1);

    // Keep the root, checkpoint and predecessor boundary unchanged. Only the predecessor's
    // item identity differs, so its record can no longer be the root item's creation.
    let before = fs::read_to_string(&predecessor).unwrap();
    let after = before.replace("shared", "otherx");
    assert_ne!(before, after);
    assert_eq!(before.len(), after.len());
    fs::write(&predecessor, after).unwrap();
    assert_eq!(fs::read(&root).unwrap(), root_before);

    let (_, second) = store.resume_backwards_cursors(thread_id).await.unwrap();
    assert_eq!(item_ordinal(second), 3);
}

#[tokio::test]
async fn descending_turn_page_depends_on_ancestor_start_not_root_checkpoint() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    let started = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    write_rollout(&predecessor, thread_id, None);
    append_timeline_record(&predecessor, 1, started("shared"));
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 2)),
    );
    append_timeline_record(&root, 3, started("newest"));
    append_timeline_record(&root, 4, started("shared"));
    let root_before = fs::read(&root).unwrap();
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 5)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(root_before.len()).unwrap())
    .execute(db)
    .await
    .unwrap();
    let params = turn_params(
        thread_id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let first = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(turn_ids(&first), ["newest"]);

    let before = fs::read_to_string(&predecessor).unwrap();
    let after = before.replace("shared", "otherx");
    assert_ne!(before, after);
    assert_eq!(before.len(), after.len());
    fs::write(&predecessor, after).unwrap();
    assert_eq!(fs::read(&root).unwrap(), root_before);

    let second = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&second), ["shared"]);
}

#[tokio::test]
async fn missing_predecessor_cannot_determine_descending_parent_page() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), parent, predecessor_id);
    let started = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    write_rollout(&predecessor, parent, None);
    append_timeline_record(&predecessor, 1, started("shared"));
    let parent_path = rollout_path(home.path(), parent);
    write_rollout(
        &parent_path,
        parent,
        Some(history_position(&predecessor, predecessor_id, 2)),
    );
    append_timeline_record(&parent_path, 3, started("middle"));
    append_timeline_record(&parent_path, 4, started("shared"));
    let child_path = rollout_path(home.path(), child);
    write_rollout(
        &child_path,
        child,
        Some(history_position(&parent_path, parent, 5)),
    );
    append_timeline_record(&child_path, 6, started("child"));
    let params = turn_params(
        child,
        None,
        2,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );

    let first = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(turn_ids(&first), ["child", "middle"]);
    let predecessor_before = fs::read_to_string(&predecessor).unwrap();
    let parent_before = fs::read(&parent_path).unwrap();
    let child_before = fs::read(&child_path).unwrap();
    fs::remove_file(&predecessor).unwrap();
    assert!(matches!(
        store.list_turns(params.clone()).await,
        Err(ThreadStoreError::Conflict { .. })
    ));

    // The same predecessor boundary can describe a different turn start. Without
    // that source, neither the parent nor child determines which page is correct.
    let predecessor_after = predecessor_before.replace("shared", "otherx");
    assert_ne!(predecessor_before, predecessor_after);
    assert_eq!(predecessor_before.len(), predecessor_after.len());
    fs::write(&predecessor, predecessor_after).unwrap();
    assert_eq!(fs::read(&parent_path).unwrap(), parent_before);
    assert_eq!(fs::read(&child_path).unwrap(), child_before);
    let second = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&second), ["child", "shared"]);
}

async fn missing_predecessor_item_fixture() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    std::path::PathBuf,
    HistoryPosition,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, None);
    append_timeline_record(
        &predecessor,
        1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &predecessor,
        2,
        timeline_user_item(thread_id, "turn", "shared", "same"),
    );
    let base = history_position(&predecessor, predecessor_id, 3);
    let root = rollout_path(home.path(), thread_id);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        4,
        timeline_user_item(thread_id, "turn", "middle", "middle"),
    );
    append_timeline_record(
        &root,
        5,
        timeline_user_item(thread_id, "turn", "shared", "same"),
    );
    (home, store, thread_id, predecessor, root, base)
}

#[tokio::test]
async fn explicit_rebuild_preserves_ahead_rows_after_aligned_padding() {
    let (_home, store, id, _predecessor, root, _) = missing_predecessor_item_fixture().await;
    let mut prefix = fs::read(&root).unwrap();
    let successor = timeline_user_item(id, "turn", "survivor", "survivor");
    append_timeline_record(&root, 6, successor.clone());
    append_timeline_record(
        &root,
        7,
        timeline_user_item(id, "turn", "retained", &"x".repeat(8192)),
    );
    assert!(store.rebuild_history_projection(id).await.unwrap());
    let before = projection_state(&store, id).await.unwrap().unwrap();
    let pool = store.thread_history_db().await.unwrap();
    let retained = || {
        sqlx::query_scalar::<_, String>(
            "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = 'retained'",
        )
        .bind(id.to_string())
        .fetch_one(pool)
    };
    let original_item = retained().await.unwrap();

    let expect_refusal = || async {
        let damaged = fs::read(&root).unwrap();
        let error = store.rebuild_history_projection(id).await.unwrap_err();
        assert!(
            matches!(error, ThreadStoreError::Conflict { .. }),
            "{error}"
        );
        let after = projection_state(&store, id).await.unwrap().unwrap();
        assert_eq!(after.next_byte_offset, before.next_byte_offset);
        assert_eq!(after.next_ordinal, before.next_ordinal);
        assert_eq!(after.lineage_complete, before.lineage_complete);
        assert_eq!(retained().await.unwrap(), original_item);
        assert_eq!(fs::read(&root).unwrap(), damaged);
    };

    // Neither a longer file nor a reused last ordinal proves that the
    // committed item survived. Neither case leaves literal NULs.
    fs::write(&root, &prefix).unwrap();
    append_timeline_record(
        &root,
        6,
        timeline_user_item(id, "turn", "survivor", &"y".repeat(16_384)),
    );
    assert!(fs::metadata(&root).unwrap().len() > before.next_byte_offset);
    expect_refusal().await;
    fs::write(&root, &prefix).unwrap();
    append_timeline_record(&root, 6, successor.clone());
    append_timeline_record(&root, 7, timeline_user_item(id, "turn", "other", "short"));
    assert!(fs::metadata(&root).unwrap().len() < before.next_byte_offset);
    expect_refusal().await;

    // The surviving records are consecutive across the aligned interior hole.
    assert_ne!(prefix.len() % 4096, 0);
    prefix.resize(prefix.len().next_multiple_of(4096), 0);
    prefix.push(b'\n');
    fs::write(&root, prefix).unwrap();
    append_timeline_record(&root, 6, successor);
    assert!(before.next_byte_offset > fs::metadata(&root).unwrap().len());
    assert_eq!(before.next_ordinal, 8);
    expect_refusal().await;
}

#[tokio::test]
async fn missing_predecessor_item_page_requires_canonical_creation_and_lookahead() {
    let (_home, store, thread_id, predecessor, root, _) = missing_predecessor_item_fixture().await;
    let root_before = fs::read(&root).unwrap();
    let predecessor_before = fs::read(&predecessor).unwrap();
    let params = item_params(thread_id, Some("turn"), None, 1, SortDirection::Desc);

    let first = store.list_items(params.clone()).await.unwrap();
    assert_eq!(item_ids(&first), ["middle"]);
    let next = first
        .next_cursor
        .clone()
        .expect("ancestor item is lookahead");
    let older_params = item_params(thread_id, Some("turn"), Some(next), 1, SortDirection::Desc);
    let older = store.list_items(older_params.clone()).await.unwrap();
    assert_eq!(item_ids(&older), ["shared"]);
    assert!(older.next_cursor.is_none());
    let after_root = serialize_cursor(
        thread_id,
        thread_id,
        CursorScope::ItemsByCreatedAtOrdinal,
        5,
        false,
    )
    .unwrap();
    let exhausted_params = item_params(
        thread_id,
        Some("turn"),
        Some(after_root),
        1,
        SortDirection::Asc,
    );
    let exhausted = store.list_items(exhausted_params.clone()).await.unwrap();
    assert!(exhausted.items.is_empty());
    assert!(exhausted.next_cursor.is_none());

    // A readable compressed copy is still a source, not an authority derived from SQLite.
    let compressed = predecessor.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(predecessor_before.as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(&predecessor).unwrap();
    let from_compressed = store.list_items(params.clone()).await.unwrap();
    assert_eq!(item_ids(&from_compressed), item_ids(&first));
    assert_eq!(from_compressed.next_cursor, first.next_cursor);
    assert_eq!(from_compressed.backwards_cursor, first.backwards_cursor);
    let from_compressed_older = store.list_items(older_params.clone()).await.unwrap();
    assert_eq!(item_ids(&from_compressed_older), item_ids(&older));
    assert_eq!(from_compressed_older.next_cursor, older.next_cursor);

    let wrong_scope = serialize_cursor(thread_id, thread_id, CursorScope::Turns, 4, false).unwrap();
    assert!(matches!(
        store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                Some(wrong_scope),
                1,
                SortDirection::Desc,
            ))
            .await,
        Err(ThreadStoreError::InvalidRequest { .. })
    ));
    let wrong_root = serialize_cursor(
        thread_id,
        ThreadId::new(),
        CursorScope::ItemsByCreatedAtOrdinal,
        4,
        false,
    )
    .unwrap();
    assert!(matches!(
        store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                Some(wrong_root),
                1,
                SortDirection::Desc,
            ))
            .await,
        Err(ThreadStoreError::InvalidRequest { .. })
    ));

    fs::remove_file(&compressed).unwrap();
    for (page, request) in [
        ("first", params.clone()),
        ("older", older_params),
        ("exhausted", exhausted_params),
    ] {
        let error = store
            .list_items(request)
            .await
            .expect_err("missing predecessor must not be served from cached rows");
        assert!(
            matches!(
                &error,
                ThreadStoreError::Conflict { message }
                    if message == "could not resolve rotated history sources"
            ),
            "{page} page returned an unexpected error: {error:?}"
        );
    }

    // Equal-length source records and the same cutoff can give a different creation position.
    let original_len = predecessor_before.len();
    let predecessor_after = String::from_utf8(predecessor_before)
        .unwrap()
        .replace("shared", "otherx");
    assert_eq!(predecessor_after.len(), original_len);
    fs::write(&predecessor, predecessor_after).unwrap();
    assert_eq!(fs::read(&root).unwrap(), root_before);
    let changed = store.list_items(params).await.unwrap();
    assert_eq!(item_ids(&changed), ["shared"]);
    assert!(changed.next_cursor.is_some());

    append_timeline_record(
        &root,
        6,
        RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
            codex_protocol::protocol::ThreadRolledBackEvent { num_turns: 1 },
        )),
    );
    let (graph, _) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        uncertified_items::scan_root_index(&graph, None)
            .await
            .unwrap()
            .is_none(),
        "rollback records cannot support a source-backed suffix proof"
    );
}

#[tokio::test]
async fn projected_root_reads_settings_after_zero_padding() {
    check_projected_settings_after_zeros(3_911_809, 3_915_776).await;
}

#[tokio::test]
async fn projected_root_rejects_unterminated_zeros_before_an_append() {
    check_projected_settings_after_zeros(6_650_746, 6_651_904).await;
    check_projected_settings_after_zeros(3_854_895, 3_856_473).await;
}

async fn check_projected_settings_after_zeros(start: usize, end: usize) {
    let (home, store, id, _predecessor, root, _) = missing_predecessor_item_fixture().await;
    let token = serde_json::json!({
        "timestamp": "2026-07-16T00:00:00.000Z", "ordinal": 6, "type": "event_msg",
        "payload": {"type": "token_count", "info": null, "rate_limits": null}
    });
    let settings = serde_json::json!({
        "timestamp": "2026-07-16T00:00:00.000Z", "ordinal": 7, "type": "event_msg",
        "payload": {"type": "thread_settings_applied", "thread_settings": {
            "model": "test", "model_provider_id": "test",
            "approval_policy": "never", "approvals_reviewer": "user",
            "permission_profile": codex_protocol::models::PermissionProfile::workspace_write(),
            "cwd": home.path(),
            "collaboration_mode": {"mode": "default", "settings": {"model": "test"}}
        }}
    });
    // The checkpoint covers the token count, not the later settings or item.
    let mut bytes = fs::read(&root).unwrap();
    serde_json::to_writer(&mut bytes, &token).unwrap();
    bytes.resize(start - 1, b' ');
    bytes.push(b'\n');
    fs::write(&root, bytes).unwrap();
    assert!(store.rebuild_history_projection(id).await.unwrap());
    let mut file = fs::OpenOptions::new().append(true).open(&root).unwrap();
    file.write_all(&vec![0; end - start]).unwrap();
    let params = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    let items = item_params(id, Some("turn"), None, 1, SortDirection::Desc);
    let before = fs::read(&root).unwrap();
    assert_eq!(before.len(), end);
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    for error in [
        store
            .try_list_projected_source_turns(&params)
            .await
            .unwrap_err(),
        store.list_turns(params.clone()).await.unwrap_err(),
        store.list_items(items.clone()).await.unwrap_err(),
    ] {
        assert!(
            matches!(&error, ThreadStoreError::Conflict { message } if
            message.contains(&format!("JSONL byte {start}"))
            && message.contains("unterminated zero bytes")
            && message.contains(&end.to_string())
            && !message.contains("token_count")),
            "{error:?}"
        );
    }
    assert_eq!(fs::read(&root).unwrap(), before);

    writeln!(file, "\n{settings}").unwrap();
    drop(file);
    append_timeline_record(&root, 8, timeline_user_item(id, "turn", "after", "after"));
    let before = fs::read(&root).unwrap();
    let page = store.try_list_projected_source_turns(&params).await;
    let items = store.list_items(items).await;
    if end.is_multiple_of(4096) {
        assert!(page.unwrap().is_some());
        assert_eq!(item_ids(&items.unwrap()), ["after"]);
    } else {
        for error in [page.unwrap_err(), items.unwrap_err()] {
            assert!(matches!(error, ThreadStoreError::Conflict { message } if
                message.contains(&format!("JSONL byte {start}"))
                && message.contains("not a blank line or aligned zero padding")));
        }
    }
    assert_eq!(fs::read(&root).unwrap(), before);
}

#[tokio::test]
async fn overflow_root_padding_rechecks_a_later_checkpoint() {
    let (_home, store, id, _, root, _) = missing_predecessor_item_fixture().await;
    assert!(store.rebuild_history_projection(id).await.unwrap());
    let (bytes, _) = padded_predecessor(&root, &[0; 915]);
    fs::write(&root, &bytes).unwrap();
    let params = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let read = || super::source_backed_turns(&store, &params, super::TurnReadOptions::default());
    let spill = &uncertified_items::TEST_CACHED_ANCHORS;
    let page = spill.scope(0, read()).await.unwrap().unwrap();
    assert_eq!(page.turns[0].turn_id, "turn");
    assert!(store.overflow_history.lock().await.is_none());
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(bytes.len() as i64 + 1)
        .bind(id.to_string())
        .execute(history_db(&store).await)
        .await.unwrap();
    assert!(matches!(
        spill.scope(0, read()).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
    assert_eq!(fs::read(root).unwrap(), bytes);
}

#[tokio::test]
async fn projected_root_pages_verify_padding_and_the_captured_prefix() {
    let (_home, store, id, _predecessor, root, _) = missing_predecessor_item_fixture().await;
    assert!(store.rebuild_history_projection(id).await.unwrap());
    let started = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(6),
        item: RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "new".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    };
    let mut bytes = fs::read(&root).unwrap();
    serde_json::to_writer(&mut bytes, &started).unwrap();
    let boundary = (bytes.len() + 916).next_multiple_of(4096);
    let start = boundary - 915;
    bytes.resize(start - 1, b' ');
    bytes.push(b'\n');
    bytes.resize(boundary, 0);
    bytes.push(b'\n');
    let successor = RolloutLine {
        ordinal: Some(7),
        item: timeline_user_item(id, "new", "after", "after"),
        ..started
    };
    let mut complete = bytes.clone();
    serde_json::to_writer(&mut complete, &successor).unwrap();
    complete.push(b'\n');
    fs::write(&root, &complete).unwrap();

    let params = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    let page = store
        .try_list_projected_source_turns(&params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.turns[0].turn_id, "new");
    let older = store
        .try_list_projected_source_turns(&ListTurnsParams {
            cursor: Some(page.next_cursor.unwrap()),
            ..params.clone()
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(older.turns[0].turn_id, "turn");
    assert!(older.next_cursor.is_none());
    let items = store
        .list_items(item_params(id, Some("new"), None, 1, SortDirection::Asc))
        .await
        .unwrap();
    assert_eq!(item_ids(&items), ["after"]);
    assert_eq!(fs::read(&root).unwrap(), complete);

    let (graph, scan, root_scan) = uncertified_items::indexed_sources_with_root(&store, id)
        .await
        .unwrap()
        .unwrap();
    let snapshot = root_scan.root_snapshot.as_ref().unwrap();
    append_timeline_record(&root, 8, timeline_user_item(id, "new", "later", "later"));
    assert!(
        uncertified_items::sources_still_current(&store, id, &graph, &scan, Some(snapshot))
            .await
            .unwrap()
    );
    // Both kinds of padding are independently valid. A rewrite plus append must
    // nevertheless invalidate the digest of the already selected prefix.
    let mut rewritten = fs::read(&root).unwrap();
    rewritten[start..boundary].fill(b' ');
    fs::write(&root, &rewritten).unwrap();
    assert!(
        !uncertified_items::sources_still_current(&store, id, &graph, &scan, Some(snapshot))
            .await
            .unwrap()
    );
    assert!(
        store
            .try_list_projected_source_turns(&params)
            .await
            .unwrap()
            .is_some()
    );

    for ordinal in [None, Some(6), Some(8)] {
        let mut invalid = bytes.clone();
        serde_json::to_writer(
            &mut invalid,
            &RolloutLine {
                ordinal,
                ..successor.clone()
            },
        )
        .unwrap();
        invalid.push(b'\n');
        fs::write(&root, invalid).unwrap();
        let error = store
            .try_list_projected_source_turns(&params)
            .await
            .unwrap_err();
        assert!(matches!(error, ThreadStoreError::Conflict { message } if
            message.contains("could not read the selected rollout")
            && message.contains(&format!("JSONL byte {start}"))
            && message.contains("next ordinal")));
    }
    fs::write(&root, bytes).unwrap();
    assert!(matches!(
        store.try_list_projected_source_turns(&params).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
}

#[tokio::test]
async fn unaligned_root_padding_requires_an_existing_exact_projection_checkpoint() {
    let (home, store, id, _, root, _) = missing_predecessor_item_fixture().await;
    let start = 1_738_568;
    let end = start + 1_244;
    append_timeline_record(
        &root,
        6,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "new".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let mut bytes = fs::read(&root).unwrap();
    assert_eq!(bytes.pop(), Some(b'\n'));
    bytes.resize(end, b' ');
    bytes.push(b'\n');
    fs::write(&root, bytes).unwrap();
    append_timeline_record(&root, 7, timeline_user_item(id, "new", "after", "after"));
    append_timeline_record(&root, 8, timeline_user_item(id, "new", "last", "last"));
    // Commit the projection before simulating damage. Neither listing nor a
    // restart may invent the checkpoint that authorizes this exception.
    assert!(store.rebuild_history_projection(id).await.unwrap());
    let mut bytes = fs::read(&root).unwrap();
    bytes[start - 1] = b'\n';
    bytes[start..end].fill(0);
    fs::write(&root, &bytes).unwrap();
    let params = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    let forced = uncertified_items::TEST_CACHED_ANCHORS
        .scope(
            0,
            super::source_backed_turns(&store, &params, super::TurnReadOptions::default()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(forced.turns[0].turn_id, "new");
    assert!(store.overflow_history.lock().await.is_none());
    let first = store
        .try_list_projected_source_turns(&params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.turns[0].turn_id, "new");
    let cursor = first.next_cursor.unwrap();
    drop(store);
    let store = reopen_history_store(home.path()).await;
    let older = store
        .try_list_projected_source_turns(&ListTurnsParams {
            cursor: Some(cursor),
            ..params.clone()
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(older.turns[0].turn_id, "turn");
    let items = store
        .list_items(item_params(id, Some("new"), None, 2, SortDirection::Asc))
        .await
        .unwrap();
    assert_eq!(item_ids(&items), ["after", "last"]);
    let window = LocalThreadStore::load_history_window_lines(&root, Some(&store))
        .await
        .unwrap();
    assert_eq!(window.last().unwrap().ordinal, Some(8));
    assert_eq!(fs::read(&root).unwrap(), bytes);
    let size = bytes.len() as i64;
    let (graph, scan, captured) = uncertified_items::indexed_sources_with_root(&store, id)
        .await
        .unwrap()
        .unwrap();
    for (offset, ordinal) in [
        (size, 8),
        (size - 1, 9),
        (size + 1, 10),
        (-size - 1, 9),
        (end as i64 + 1, 7),
    ] {
        sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ?, next_rollout_ordinal = ? WHERE thread_id = ?")
            .bind(offset).bind(ordinal).bind(id.to_string())
            .execute(store.thread_history_db().await.unwrap()).await.unwrap();
        assert!(
            !uncertified_items::sources_still_current(
                &store,
                id,
                &graph,
                &scan,
                captured.root_snapshot.as_ref()
            )
            .await
            .unwrap()
        );
        assert!(
            matches!(
                uncertified_items::indexed_sources_with_root(&store, id).await,
                Err(ThreadStoreError::Conflict { message }) if message.contains("checkpoint")
            ),
            "accepted checkpoint ({offset}, {ordinal})"
        );
    }
    // Older writers could publish a matching EOF while retaining a failed turn
    // ending inside the gap or an item the surviving ordinal cannot supply.
    let pool = store.thread_history_db().await.unwrap();
    for update in [
        "UPDATE thread_turns SET status = 'failed', rollout_end_ordinal = 8, rollout_end_byte_offset = 1739812 WHERE turn_id = 'new'",
        "UPDATE thread_items SET item_json = '{}' WHERE item_id = 'after'",
    ] {
        sqlx::query(update).execute(pool).await.unwrap();
        sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ?, next_rollout_ordinal = 9 WHERE thread_id = ?")
            .bind(size).bind(id.to_string()).execute(pool).await.unwrap();
        assert!(matches!(
            uncertified_items::indexed_sources_with_root(&store, id).await,
            Err(ThreadStoreError::Conflict { message }) if message.contains("committed history rows disagree")
        ));
        assert!(matches!(
            uncertified_items::verify_active_rollout_padding(&store, id, &root).await,
            Err(ThreadStoreError::Conflict { message }) if message.contains("committed history rows disagree")
        ));
        sqlx::query("UPDATE thread_turns SET status = 'inProgress', rollout_end_ordinal = NULL, rollout_end_byte_offset = NULL WHERE turn_id = 'new'")
            .execute(pool).await.unwrap();
    }
    assert_eq!(fs::read(&root).unwrap(), bytes);
}

#[tokio::test]
async fn aligned_root_padding_does_not_hide_a_checkpoint_beyond_eof() {
    let (_home, store, id, _, root, _) = missing_predecessor_item_fixture().await;
    let (bytes, _) = padded_predecessor(&root, &[0; 915]);
    fs::write(&root, &bytes).unwrap();
    append_timeline_record(&root, 6, timeline_user_item(id, "turn", "later", "later"));
    assert!(store.rebuild_history_projection(id).await.unwrap());
    fs::write(&root, &bytes).unwrap();
    assert!(matches!(
        uncertified_items::indexed_sources_with_root(&store, id).await,
        Err(ThreadStoreError::Conflict { message }) if message.contains("checkpoint extends beyond")
    ));
    assert!(matches!(
        LocalThreadStore::load_history_window_lines(&root, Some(&store)).await,
        Err(error) if error.to_string().contains("checkpoint extends beyond")
    ));
    // Invalidating the projection does not invalidate evidence of events
    // that may no longer be present in the file.
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?")
        .bind(id.to_string())
        .execute(store.thread_history_db().await.unwrap())
        .await
        .unwrap();
    assert!(matches!(
        uncertified_items::indexed_sources_with_root(&store, id).await,
        Err(ThreadStoreError::Conflict { message }) if message.contains("incomplete or unreadable root checkpoint")
    ));
    assert_eq!(fs::read(&root).unwrap(), bytes);
}

fn padded_predecessor(path: &std::path::Path, padding: &[u8]) -> (Vec<u8>, usize) {
    let original = fs::read(path).unwrap();
    let mut lines = original.split_inclusive(|byte| *byte == b'\n');
    let mut bytes = lines.next().unwrap().to_vec();
    bytes.extend_from_slice(lines.next().unwrap().strip_suffix(b"\n").unwrap());
    bytes.resize(4096 - 915 - 1, b' ');
    bytes.push(b'\n');
    let padding_offset = bytes.len();
    bytes.extend_from_slice(padding);
    bytes.push(b'\n');
    bytes.extend_from_slice(lines.next().unwrap());
    assert!(lines.next().is_none());
    (bytes, padding_offset)
}

#[tokio::test]
async fn rotated_history_keeps_item_ordinals_across_verified_padding() {
    for padding in [vec![0; 915], b" \t\r".to_vec(), Vec::new()] {
        let (_home, store, id, predecessor, root, mut base) =
            missing_predecessor_item_fixture().await;
        let (mut bytes, padding_offset) = padded_predecessor(&predecessor, &padding);
        fs::write(&predecessor, &bytes).unwrap();
        base.end_byte_offset = bytes.len() as u64;
        write_rollout(&root, id, Some(base));
        append_timeline_record(&root, 4, timeline_user_item(id, "turn", "middle", "middle"));

        let first = store
            .list_items(item_params(id, Some("turn"), None, 1, SortDirection::Asc))
            .await
            .unwrap();
        assert_eq!(item_ids(&first), ["shared"]);
        let next = store
            .list_items(item_params(
                id,
                Some("turn"),
                first.next_cursor,
                1,
                SortDirection::Asc,
            ))
            .await
            .unwrap();
        assert_eq!(item_ids(&next), ["middle"]);
        assert!(next.next_cursor.is_none());
        assert_eq!(fs::read(&predecessor).unwrap(), bytes);
        if padding.first() == Some(&0) {
            // Replacing padding with content at the same cutoff must invalidate
            // the cached scan without copying any of that content into the error.
            bytes[padding_offset..padding_offset + 7].copy_from_slice(b"private");
            fs::write(&predecessor, &bytes).unwrap();
            let error = store
                .list_items(item_params(id, Some("turn"), None, 1, SortDirection::Asc))
                .await
                .unwrap_err();
            let expected = format!(
                "could not verify rotated history sources: rollout {} at JSONL byte {padding_offset}: not a blank line or aligned zero padding",
                base.thread_id
            );
            assert!(matches!(error, ThreadStoreError::Conflict { message } if message == expected));
        }
    }
}

#[tokio::test]
async fn missing_predecessor_item_page_checks_both_history_base_coordinates() {
    for coordinate in ["ordinal", "byte"] {
        let (_home, store, thread_id, _predecessor, root, mut base) =
            missing_predecessor_item_fixture().await;
        let params = item_params(thread_id, Some("turn"), None, 1, SortDirection::Desc);
        assert_eq!(
            item_ids(&store.list_items(params.clone()).await.unwrap()),
            ["middle"]
        );
        match coordinate {
            "ordinal" => base.end_ordinal_exclusive -= 1,
            "byte" => base.end_byte_offset += 1,
            _ => unreachable!(),
        }
        let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&root)
            .await
            .unwrap()
            .0;
        let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
            panic!("root must start with metadata");
        };
        meta.meta.history_base = Some(base);
        let mut encoded = Vec::new();
        for line in lines {
            serde_json::to_writer(&mut encoded, &line).unwrap();
            encoded.push(b'\n');
        }
        fs::write(&root, encoded).unwrap();
        let error = store
            .list_items(params)
            .await
            .expect_err("invalid cutoff must not be served from cached rows");
        assert!(
            matches!(
                &error,
                ThreadStoreError::Conflict { message }
                    if message == "could not verify rotated history sources"
            ),
            "{coordinate} cutoff returned an unexpected error: {error:?}"
        );
    }
}

#[tokio::test]
async fn rotated_source_verification_distinguishes_valid_rollback_from_missing_and_malformed() {
    for case in ["normal", "rollback", "missing", "malformed"] {
        let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
        let predecessor_id = ThreadId::new();
        let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
        write_rollout(&predecessor, thread_id, None);
        append_timeline_record(
            &predecessor,
            1,
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: "turn".to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            })),
        );
        append_timeline_record(
            &predecessor,
            2,
            timeline_user_item(thread_id, "turn", "shared", "same"),
        );
        let end = if case == "rollback" {
            append_timeline_record(
                &predecessor,
                3,
                RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
                    codex_protocol::protocol::ThreadRolledBackEvent { num_turns: 1 },
                )),
            );
            let (lines, _, _) = codex_rollout::RolloutRecorder::load_rollout_lines(&predecessor)
                .await
                .expect("valid predecessor parses");
            assert!(lines.iter().any(|line| matches!(
                &line.item,
                RolloutItem::EventMsg {
                    event: EventMsg::ThreadRolledBack(_),
                    ..
                }
            )));
            4
        } else {
            3
        };
        let root = rollout_path(home.path(), thread_id);
        write_rollout(
            &root,
            thread_id,
            Some(history_position(&predecessor, predecessor_id, end)),
        );
        append_timeline_record(
            &root,
            end + 1,
            timeline_user_item(thread_id, "turn", "middle", "middle"),
        );
        append_timeline_record(
            &root,
            end + 2,
            timeline_user_item(thread_id, "turn", "shared", "same"),
        );
        let params = item_params(thread_id, Some("turn"), None, 1, SortDirection::Desc);
        match case {
            "missing" => {
                store.list_items(params.clone()).await.unwrap();
                fs::remove_file(&predecessor).unwrap();
            }
            "malformed" => {
                let original = fs::read_to_string(&predecessor).unwrap();
                assert_eq!(original.matches("\"shared\"").count(), 1);
                let damaged = original.replace("\"shared\"", "????????");
                assert_eq!(original.len(), damaged.len());
                fs::write(&predecessor, damaged).unwrap();
            }
            _ => {}
        }
        let result = store.list_items(params).await;
        match case {
            "normal" => assert!(result.is_ok(), "normal predecessor: {result:?}"),
            "missing" => assert!(matches!(
                result,
                Err(ThreadStoreError::Conflict { message })
                    if message == "could not resolve rotated history sources"
            )),
            "rollback" | "malformed" => assert!(
                matches!(
                    result,
                    Err(ThreadStoreError::Conflict { message })
                        if message == "could not verify rotated history sources"
                ),
                "{case}: expected the same verification conflict"
            ),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn fork_pages_survive_large_compacted_predecessor_and_restart() {
    use sha2::Digest;
    use sha2::Sha256;

    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout(&parent_path, parent, None);
    let mut compacted = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(1),
        item: RolloutItem::Compacted(Box::new(CompactedItem {
            message: String::new(),
            replacement_history: Some(Vec::new()),
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: None,
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
    };
    let empty_len = serde_json::to_vec(&compacted).unwrap().len() + 1;
    let RolloutItem::Compacted(payload) = &mut compacted.item else {
        unreachable!();
    };
    payload.message = "x".repeat(16 * 1024 * 1024 + 1 - empty_len);
    let encoded = serde_json::to_vec(&compacted).unwrap();
    assert_eq!(encoded.len() + 1, 16 * 1024 * 1024 + 1);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&parent_path)
        .unwrap();
    file.write_all(&encoded).unwrap();
    file.write_all(b"\n").unwrap();
    drop(file);
    drop(encoded);
    drop(compacted);
    let start = |name: &str| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: name.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    let finish = |name: &str| {
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: name.to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        }))
    };
    append_timeline_record(&parent_path, 2, start("older"));
    append_timeline_record(
        &parent_path,
        3,
        timeline_user_item(parent, "older", "older-item", "older"),
    );
    append_timeline_record(&parent_path, 4, finish("older"));
    let parent_hash = Sha256::digest(fs::read(&parent_path).unwrap());
    let child_path = rollout_path(home.path(), child);
    write_rollout(
        &child_path,
        child,
        Some(history_position(&parent_path, parent, 5)),
    );
    update_test_rollout_meta(&child_path, |meta| meta.forked_from_id = Some(parent)).await;
    append_timeline_record(&child_path, 6, start("latest"));
    append_timeline_record(
        &child_path,
        7,
        timeline_user_item(child, "latest", "latest-item", "latest"),
    );
    append_timeline_record(&child_path, 8, finish("latest"));
    let params = turn_params(
        child,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    for _ in 0..2 {
        assert_eq!(
            turn_ids(&store.list_turns(params.clone()).await.unwrap()),
            ["latest", "older"]
        );
        let items = store
            .list_items(item_params(
                child,
                Some("older"),
                None,
                5,
                SortDirection::Asc,
            ))
            .await
            .unwrap();
        assert_eq!(item_ids(&items), ["older-item"]);
    }
    drop(store);
    let reopened = reopen_history_store(home.path()).await;
    assert_eq!(
        turn_ids(&reopened.list_turns(params).await.unwrap()),
        ["latest", "older"]
    );
    assert_eq!(Sha256::digest(fs::read(&parent_path).unwrap()), parent_hash);
}

async fn persistent_source_scan_fixture(
    count: usize,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    Vec<std::path::PathBuf>,
) {
    persistent_source_scan_fixture_with_segments(count, None, None).await
}

async fn persistent_source_scan_fixture_with_segments(
    count: usize,
    root_segment: Option<SegmentId>,
    first_ancestor_segment: Option<SegmentId>,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    Vec<std::path::PathBuf>,
) {
    source_scan_fixture(count, count / 2, root_segment, first_ancestor_segment).await
}

async fn source_scan_fixture(
    count: usize,
    inherited_count: usize,
    root_segment: Option<SegmentId>,
    first_ancestor_segment: Option<SegmentId>,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    Vec<std::path::PathBuf>,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let inherited_owner = ThreadId::new();
    let started = |turn_id: String| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id,
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    let mut base: Option<HistoryPosition> = None;
    let mut ancestors = Vec::new();
    for index in 0..count {
        let owner = if index < inherited_count {
            inherited_owner
        } else {
            thread_id
        };
        let rollout_id = ThreadId::new();
        let path = selected_rollout_path(home.path(), owner, rollout_id);
        let ordinal = base.map_or(0, |position| position.end_ordinal_exclusive);
        write_rollout(&path, owner, base);
        if index == 0 && first_ancestor_segment.is_some() {
            set_source_segment_id(&path, first_ancestor_segment);
        }
        let turn = format!("turn-{index}");
        append_timeline_record(&path, ordinal + 1, started(turn.clone()));
        append_timeline_record(
            &path,
            ordinal + 2,
            timeline_user_item(owner, &turn, &format!("item-{index}"), "old"),
        );
        base = Some(history_position(&path, rollout_id, ordinal + 3));
        ancestors.push(path);
    }
    let root = rollout_path(home.path(), thread_id);
    let ordinal = base.map_or(0, |position| position.end_ordinal_exclusive);
    write_rollout(&root, thread_id, base);
    if root_segment.is_some() {
        set_source_segment_id(&root, root_segment);
    }
    append_timeline_record(&root, ordinal + 1, started("local".to_string()));
    append_timeline_record(
        &root,
        ordinal + 2,
        timeline_user_item(thread_id, "local", "local-item", "local"),
    );
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
    .bind(i64::try_from(ordinal + 3).unwrap())
    .execute(db)
    .await
    .unwrap();
    (home, store, thread_id, root, ancestors)
}

async fn reopen_history_store(home: &std::path::Path) -> LocalThreadStore {
    let config = test_config(home);
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("reopen state runtime");
    LocalThreadStore::new(config, Some(runtime))
}

#[cfg(target_os = "linux")]
async fn staged_scan_rows(store: &LocalThreadStore, root: ThreadId) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM frodex_source_scan_cache WHERE root_id = ?")
        .bind(root.to_string())
        .fetch_one(history_db(store).await)
        .await
        .unwrap()
}

#[cfg(target_os = "linux")]
async fn stage_scan_checkpoint(store: &LocalThreadStore, root: ThreadId) -> ThreadId {
    let staging = ThreadId::new();
    let result = sqlx::query(
        "INSERT INTO thread_history_projection_state \
         (thread_id, next_rollout_byte_offset, next_rollout_ordinal) \
         SELECT ?, next_rollout_byte_offset, next_rollout_ordinal \
         FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(staging.to_string())
    .bind(root.to_string())
    .execute(history_db(store).await)
    .await
    .unwrap();
    assert_eq!(result.rows_affected(), 1);
    staging
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn staged_scan_restart_observer_subprocess() {
    let Ok(home) = std::env::var("FRODEX_TEST_STAGED_SCAN_HOME") else {
        return;
    };
    let id =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_STAGED_SCAN_THREAD").unwrap()).unwrap();
    let root =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_STAGED_SCAN_ROOT").unwrap()).unwrap();
    let expected_rows: i64 = std::env::var("FRODEX_TEST_STAGED_SCAN_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    let changed = std::env::var("FRODEX_TEST_STAGED_SCAN_CHANGED").unwrap() == "1";
    let store = reopen_history_store(std::path::Path::new(&home)).await;
    assert_eq!(staged_scan_rows(&store, root).await, expected_rows);
    let (graph, scan) = uncertified_items::indexed_sources(&store, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(graph.lineage.root_rollout_id(), root);
    let inherited = if changed { "turn-x" } else { "turn-0" };
    assert!(
        scan.anchors
            .iter()
            .any(|anchor| { anchor.turn_id == inherited && anchor.item_id == "item-0" })
    );
    assert!(
        !scan
            .anchors
            .iter()
            .any(|anchor| { anchor.turn_id == if changed { "turn-0" } else { "turn-x" } })
    );
    assert!(
        !scan
            .anchors
            .iter()
            .any(|anchor| anchor.item_id == "after-cutoff")
    );
    assert_eq!(staged_scan_rows(&store, root).await, 1);
    println!("FRODEX_STAGED_SCAN_RESTART_OK");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn staged_projection_preserves_current_matching_persisted_scan() {
    use std::io::Read;
    use std::sync::Arc;

    for rotated in [false, true] {
        for changed in [false, true] {
            let (home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(4).await;
            let (_, original) = uncertified_items::indexed_sources(&store, thread_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(staged_scan_rows(&store, thread_id).await, 1);

            let RolloutItem::EventMsg { event: event, .. } =
                timeline_user_item(thread_id, "local", "after-append", "new")
            else {
                unreachable!();
            };
            append_with_leaf_proof(&store, thread_id, &root, 15, event).await;
            assert_eq!(staged_scan_rows(&store, thread_id).await, 1);

            let staging = ThreadId::new();
            let db = history_db(&store).await;
            for statement in [
                "INSERT INTO thread_turns \
                 (thread_id, turn_id, rollout_ordinal, status, error_json, started_at, \
                  completed_at, duration_ms, first_user_item_id, final_agent_item_id, \
                  rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset, root_turn_id) \
                 SELECT ?, turn_id, rollout_ordinal, status, error_json, started_at, \
                  completed_at, duration_ms, first_user_item_id, final_agent_item_id, \
                  rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset, root_turn_id \
                 FROM thread_turns WHERE thread_id = ?",
                "INSERT INTO thread_items \
                 (thread_id, turn_id, item_id, rollout_ordinal, created_at_ms, item_json, \
                  item_type, updated_at_ordinal, started_at_ms, completed_at_ms) \
                 SELECT ?, turn_id, item_id, rollout_ordinal, created_at_ms, item_json, \
                  item_type, updated_at_ordinal, started_at_ms, completed_at_ms \
                 FROM thread_items WHERE thread_id = ?",
                "INSERT INTO thread_realtime_items \
                 (thread_id, item_id, rollout_ordinal, created_at_ms, item_type, item_json) \
                 SELECT ?, item_id, rollout_ordinal, created_at_ms, item_type, item_json \
                 FROM thread_realtime_items WHERE thread_id = ?",
            ] {
                sqlx::query(statement)
                    .bind(staging.to_string())
                    .bind(thread_id.to_string())
                    .execute(db)
                    .await
                    .unwrap();
            }
            let staged = sqlx::query(
                "INSERT INTO thread_history_projection_state \
                 (thread_id, next_rollout_byte_offset, next_rollout_ordinal) \
                 SELECT ?, next_rollout_byte_offset, next_rollout_ordinal \
                 FROM thread_history_projection_state WHERE thread_id = ?",
            )
            .bind(staging.to_string())
            .bind(thread_id.to_string())
            .execute(db)
            .await
            .unwrap();
            assert_eq!(staged.rows_affected(), 1);

            let mut rollback = db.begin().await.unwrap();
            sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
                .bind(thread_id.to_string())
                .execute(&mut *rollback)
                .await
                .unwrap();
            let inside: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE root_id = ?",
            )
            .bind(thread_id.to_string())
            .fetch_one(&mut *rollback)
            .await
            .unwrap();
            assert_eq!(inside, 0, "the trigger runs inside the transaction");
            rollback.rollback().await.unwrap();
            assert_eq!(staged_scan_rows(&store, thread_id).await, 1);

            let completed = uncertified_items::inject_swap_completion(thread_id);
            super::super::publish_staged_projection(&store, thread_id, staging, None)
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), completed.notified())
                .await
                .expect("optional restoration completed");
            assert_eq!(staged_scan_rows(&store, thread_id).await, 1);
            if changed {
                rewrite_first_ancestor_in_place(&ancestors[0]);
            }

            let root_id = if rotated {
                let cutoff = history_position(&root, thread_id, 16);
                append_timeline_record(
                    &root,
                    16,
                    timeline_user_item(thread_id, "local", "after-cutoff", "excluded"),
                );
                let compressed = root.with_extension("jsonl.zst");
                fs::write(
                    &compressed,
                    zstd::stream::encode_all(fs::read(&root).unwrap().as_slice(), 0).unwrap(),
                )
                .unwrap();
                fs::remove_file(&root).unwrap();
                let root_id = ThreadId::new();
                let new_root = selected_rollout_path(home.path(), thread_id, root_id);
                write_rollout(&new_root, thread_id, Some(cutoff));
                append_timeline_record(
                    &new_root,
                    17,
                    timeline_user_item(thread_id, "local", "rotation-item", "new"),
                );
                select_rollout_path(&store, thread_id, new_root.clone()).await;
                sqlx::query(
                    "INSERT INTO thread_history_projection_state \
                     (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
                )
                .bind(root_id.to_string())
                .bind(i64::try_from(fs::metadata(&new_root).unwrap().len()).unwrap())
                .bind(18_i64)
                .execute(db)
                .await
                .unwrap();
                root_id
            } else {
                thread_id
            };

            let mut watch = watch_history_file_opens(&ancestors[0]);
            let (graph, current) = uncertified_items::indexed_sources(&store, thread_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(graph.lineage.root_rollout_id(), root_id);
            assert_eq!(Arc::ptr_eq(&original, &current), !rotated && !changed);
            let mut events = [0_u8; 1024];
            let observed = watch.read(&mut events);
            if changed {
                assert!(observed.unwrap() > 0, "changed ancestor must be rescanned");
            } else {
                assert_eq!(observed.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
            }
            let rows_before_restart = staged_scan_rows(&store, root_id).await;
            assert_eq!(rows_before_restart, 1);
            drop(current);
            drop(original);
            drop(store);

            let child = std::process::Command::new("timeout")
                .args(["--kill-after=5s", "60"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "local::thread_history::read::tests::staged_scan_restart_observer_subprocess",
                    "--nocapture",
                ])
                .env("FRODEX_TEST_STAGED_SCAN_HOME", home.path())
                .env("FRODEX_TEST_STAGED_SCAN_THREAD", thread_id.to_string())
                .env("FRODEX_TEST_STAGED_SCAN_ROOT", root_id.to_string())
                .env(
                    "FRODEX_TEST_STAGED_SCAN_ROWS",
                    rows_before_restart.to_string(),
                )
                .env(
                    "FRODEX_TEST_STAGED_SCAN_CHANGED",
                    if changed { "1" } else { "0" },
                )
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "rotated={rotated} changed={changed}: stdout={} stderr={}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(
                String::from_utf8_lossy(&child.stdout).contains("FRODEX_STAGED_SCAN_RESTART_OK")
            );
            let observed = watch.read(&mut events);
            assert_eq!(observed.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
            drop(watch);

            let restarted = reopen_history_store(home.path()).await;
            let page = restarted
                .list_items(item_params(
                    thread_id,
                    Some("local"),
                    None,
                    20,
                    SortDirection::Desc,
                ))
                .await
                .unwrap();
            let ids = item_ids(&page);
            assert!(ids.contains(&"after-append"));
            assert!(ids.contains(&"local-item"));
            assert_eq!(ids.contains(&"rotation-item"), rotated);
            assert!(!ids.contains(&"after-cutoff"));
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn staged_projection_does_not_preserve_missing_or_stale_scan() {
    for change in [
        "missing_row",
        "corrupt_digest",
        "unsupported_version",
        "different_row",
        "missing_source",
        "changed_source",
        "ordinal_cutoff",
        "byte_cutoff",
        "selected_root",
        "no_memory_scan",
        "incomplete_checkpoint",
    ] {
        let (home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged_scan_rows(&store, thread_id).await, 1);
        let db = history_db(&store).await;
        match change {
            "missing_row" => {
                sqlx::query("DELETE FROM frodex_source_scan_cache WHERE root_id = ?")
                    .bind(thread_id.to_string())
                    .execute(db)
                    .await
                    .unwrap();
            }
            "corrupt_digest" | "unsupported_version" => {
                let statement = if change == "corrupt_digest" {
                    "UPDATE frodex_source_scan_cache SET sha256 = X'00' WHERE root_id = ?"
                } else {
                    "UPDATE frodex_source_scan_cache SET version = 999 WHERE root_id = ?"
                };
                sqlx::query(statement)
                    .bind(thread_id.to_string())
                    .execute(db)
                    .await
                    .unwrap();
            }
            "different_row" => {
                use sha2::Digest;

                let bytes: Vec<u8> = sqlx::query_scalar(
                    "SELECT scan FROM frodex_source_scan_cache WHERE root_id = ?",
                )
                .bind(thread_id.to_string())
                .fetch_one(db)
                .await
                .unwrap();
                let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                value["anchors"][0]["item_id"] = serde_json::json!("different-item");
                let bytes = serde_json::to_vec(&value).unwrap();
                let digest = sha2::Sha256::digest(&bytes).to_vec();
                sqlx::query(
                    "UPDATE frodex_source_scan_cache SET scan = ?, sha256 = ? WHERE root_id = ?",
                )
                .bind(bytes)
                .bind(digest)
                .bind(thread_id.to_string())
                .execute(db)
                .await
                .unwrap();
            }
            "missing_source" => fs::remove_file(&ancestors[0]).unwrap(),
            "changed_source" => rewrite_first_ancestor_in_place(&ancestors[0]),
            "ordinal_cutoff" | "byte_cutoff" => {
                let contents = fs::read_to_string(&root).unwrap();
                let (head, rest) = contents.split_once('\n').unwrap();
                let mut head: serde_json::Value = serde_json::from_str(head).unwrap();
                let field = if change == "ordinal_cutoff" {
                    "end_ordinal_exclusive"
                } else {
                    "end_byte_offset"
                };
                let old = head["payload"]["history_base"][field].as_u64().unwrap();
                head["payload"]["history_base"][field] = serde_json::json!(old + 1);
                fs::write(
                    &root,
                    format!("{}\n{rest}", serde_json::to_string(&head).unwrap()),
                )
                .unwrap();
            }
            "selected_root" => {
                let replacement_id = ThreadId::new();
                let replacement = selected_rollout_path(home.path(), thread_id, replacement_id);
                fs::copy(&root, &replacement).unwrap();
                select_rollout_path(&store, thread_id, replacement).await;
            }
            "no_memory_scan" => store.uncertified_item_scans.lock().await.clear(),
            "incomplete_checkpoint" => {}
            _ => unreachable!(),
        }
        let staging = ThreadId::new();
        let staged_offset = if change == "incomplete_checkpoint" {
            -1_i64
        } else {
            i64::try_from(fs::metadata(&root).unwrap().len()).unwrap()
        };
        sqlx::query(
            "INSERT INTO thread_history_projection_state \
             (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
        )
        .bind(staging.to_string())
        .bind(staged_offset)
        .bind(15_i64)
        .execute(db)
        .await
        .unwrap();
        super::super::publish_staged_projection(&store, thread_id, staging, None)
            .await
            .unwrap();
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0, "{change}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn canceled_projection_caller_does_not_cancel_post_commit_scan_restore() {
    let (_home, store, thread_id, root, _) = persistent_source_scan_fixture(4).await;
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let db = history_db(&store).await;
    let before: (i64, Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT rowid, scan, sha256 FROM frodex_source_scan_cache WHERE root_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .unwrap();
    let staging = ThreadId::new();
    sqlx::query(
        "INSERT INTO thread_history_projection_state \
         (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(staging.to_string())
    .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
    .bind(15_i64)
    .execute(db)
    .await
    .unwrap();
    let pause = uncertified_items::inject_swap_restore_pause(thread_id);
    let worker_store = store.clone();
    let task = tokio::spawn(async move {
        super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
    });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .expect("projection committed before optional restoration");
    assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
    let staged_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(staging.to_string())
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(staged_rows, 0, "the projection was already committed");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    pause.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = staged_scan_rows(&store, thread_id).await;
            if rows == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("owned restoration continued after caller cancellation");
    let after: (i64, Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT rowid, scan, sha256 FROM frodex_source_scan_cache WHERE root_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(after, before);
    assert_eq!(staged_scan_rows(&store, thread_id).await, 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stalled_scan_preparation_does_not_block_projection_commit() {
    let (_home, store, thread_id, _root, _) = persistent_source_scan_fixture(4).await;
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let staging = stage_scan_checkpoint(&store, thread_id).await;
    let pause = uncertified_items::inject_swap_preparation_pause(thread_id);
    let worker_store = store.clone();
    let task = tokio::spawn(async move {
        super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
    });
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("preparation reached the controlled stall");
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("bounded preparation must let projection finish")
        .unwrap()
        .unwrap();
    assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn canceled_preparation_keeps_blocking_encoder_capacity_bounded() {
    struct ReleaseEncoder(std::sync::Arc<uncertified_items::SwapEncoderPause>);
    impl Drop for ReleaseEncoder {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    let mut fixtures = Vec::new();
    for _ in 0..4 {
        let (home, store, thread_id, _root, _) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let staging = stage_scan_checkpoint(&store, thread_id).await;
        fixtures.push((home, store, thread_id, staging));
    }
    let mut fixtures = fixtures.into_iter();
    let (_home, store, thread_id, staging) = fixtures.next().unwrap();
    let pause = uncertified_items::inject_swap_encoder_pause(thread_id);
    let release = ReleaseEncoder(pause.clone());
    let worker_store = store.clone();
    let task = tokio::spawn(async move {
        super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
    });
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("blocking encoder reached the controlled stall");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(!uncertified_items::swap_encoder_available());
    assert_eq!(staged_scan_rows(&store, thread_id).await, 1);
    for (_home, store, thread_id, staging) in fixtures {
        tokio::time::timeout(
            Duration::from_secs(5),
            super::super::publish_staged_projection(&store, thread_id, staging, None),
        )
        .await
        .expect("busy optional encoder must not block projection")
        .unwrap();
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        assert!(!uncertified_items::swap_encoder_available());
    }
    drop(release);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !uncertified_items::swap_encoder_available() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("blocking worker released its permit");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn canceled_projection_callers_cannot_accumulate_stalled_restore_tasks() {
    let mut fixtures = Vec::new();
    for _ in 0..3 {
        let (home, store, thread_id, _root, _) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let staging = stage_scan_checkpoint(&store, thread_id).await;
        fixtures.push((home, store, thread_id, staging));
    }
    let mut fixtures = fixtures.into_iter();
    let mut held = Vec::new();
    for _ in 0..2 {
        let (home, store, thread_id, staging) = fixtures.next().unwrap();
        let pause = uncertified_items::inject_swap_discovery_pause(thread_id);
        let completed = uncertified_items::inject_swap_completion(thread_id);
        let worker_store = store.clone();
        let task = tokio::spawn(async move {
            super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
        });
        tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
            .await
            .expect("restore reached the controlled stall");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        held.push((home, store, thread_id, completed));
    }
    let (_home, store, thread_id, staging) = fixtures.next().unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        super::super::publish_staged_projection(&store, thread_id, staging, None),
    )
    .await
    .expect("capacity exhaustion must not block projection")
    .unwrap();
    assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
    for (_home, store, thread_id, completed) in held {
        tokio::time::timeout(Duration::from_secs(5), completed.notified())
            .await
            .expect("stalled owned task reached its deadline");
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn runtime_shutdown_during_optional_restore_keeps_projection_recoverable() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (home, thread_id) = runtime.block_on(async {
        let (home, store, thread_id, _root, _) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let staging = stage_scan_checkpoint(&store, thread_id).await;
        let pause = uncertified_items::inject_swap_restore_pause(thread_id);
        let worker_store = store.clone();
        let task = tokio::spawn(async move {
            super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
        });
        tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
            .await
            .expect("restore reached the controlled stall");
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("response must not wait for a stalled restore")
            .unwrap()
            .unwrap();
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        (home, thread_id)
    });
    runtime.shutdown_timeout(Duration::from_secs(2));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = reopen_history_store(home.path()).await;
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
        assert_eq!(staged_scan_rows(&store, thread_id).await, 1);
    });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn optional_scan_restore_failure_cannot_roll_back_projection_and_restart_recovers() {
    for fault in ["before_insert", "after_insert", "sqlite_error"] {
        let (home, store, thread_id, root, _) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let db = history_db(&store).await;
        let staging = ThreadId::new();
        insert_item(db, staging, "staged-turn", "staged-item", 7).await;
        let expected: String = sqlx::query_scalar(
            "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
        )
        .bind(staging.to_string())
        .bind("staged-item")
        .fetch_one(db)
        .await
        .unwrap();
        let root_len = i64::try_from(fs::metadata(&root).unwrap().len()).unwrap();
        sqlx::query(
            "INSERT INTO thread_history_projection_state \
             (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
        )
        .bind(staging.to_string())
        .bind(root_len)
        .bind(15_i64)
        .execute(db)
        .await
        .unwrap();
        match fault {
            "before_insert" => uncertified_items::inject_swap_restore_fault(
                thread_id,
                uncertified_items::SwapRestoreFault::BeforeInsert,
            ),
            "after_insert" => uncertified_items::inject_swap_restore_fault(
                thread_id,
                uncertified_items::SwapRestoreFault::AfterInsert,
            ),
            "sqlite_error" => {
                sqlx::query(
                    "CREATE TRIGGER test_reject_scan_restore BEFORE INSERT ON frodex_source_scan_cache \
                     BEGIN SELECT RAISE(ABORT, 'injected cache write failure'); END",
                )
                .execute(db)
                .await
                .unwrap();
            }
            _ => unreachable!(),
        }
        let completed = uncertified_items::inject_swap_completion(thread_id);
        super::super::publish_staged_projection(&store, thread_id, staging, None)
            .await
            .expect("optional failure must not fail committed projection");
        tokio::time::timeout(Duration::from_secs(5), completed.notified())
            .await
            .expect("optional failure completed");
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        let actual: String = sqlx::query_scalar(
            "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
        )
        .bind(thread_id.to_string())
        .bind("staged-item")
        .fetch_one(db)
        .await
        .unwrap();
        assert_eq!(actual, expected);
        let state: (i64, i64) = sqlx::query_as(
            "SELECT next_rollout_byte_offset, next_rollout_ordinal \
             FROM thread_history_projection_state WHERE thread_id = ?",
        )
        .bind(thread_id.to_string())
        .fetch_one(db)
        .await
        .unwrap();
        assert_eq!(state, (root_len, 15));
        let staged: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
        )
        .bind(staging.to_string())
        .fetch_one(db)
        .await
        .unwrap();
        assert_eq!(staged, 0);
        if fault == "sqlite_error" {
            sqlx::query("DROP TRIGGER test_reject_scan_restore")
                .execute(db)
                .await
                .unwrap();
        }
        drop(store);
        let restarted = reopen_history_store(home.path()).await;
        let (_, scan) = uncertified_items::indexed_sources(&restarted, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
        assert_eq!(staged_scan_rows(&restarted, thread_id).await, 1);
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn optional_scan_restore_never_evicts_or_replaces_an_intervening_row() {
    for change in ["same_root", "rowid", "capacity"] {
        let (_home, store, thread_id, root, _) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let db = history_db(&store).await;
        let original_rowid: i64 =
            sqlx::query_scalar("SELECT rowid FROM frodex_source_scan_cache WHERE root_id = ?")
                .bind(thread_id.to_string())
                .fetch_one(db)
                .await
                .unwrap();
        let staging = ThreadId::new();
        sqlx::query(
            "INSERT INTO thread_history_projection_state \
             (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
        )
        .bind(staging.to_string())
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(15_i64)
        .execute(db)
        .await
        .unwrap();
        let pause = uncertified_items::inject_swap_restore_pause(thread_id);
        let completed = uncertified_items::inject_swap_completion(thread_id);
        let worker_store = store.clone();
        let task = tokio::spawn(async move {
            super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
        });
        tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
            .await
            .expect("projection committed before optional restoration");
        assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        let count = if change == "capacity" { 8 } else { 1 };
        for index in 0..count {
            let other = if change == "same_root" {
                thread_id
            } else {
                ThreadId::new()
            };
            let rowid = if change == "rowid" && index == 0 {
                original_rowid
            } else {
                original_rowid + 100 + index
            };
            sqlx::query(
                "INSERT INTO frodex_source_scan_cache \
                 (rowid, thread_id, root_id, version, scan, sha256) VALUES (?, ?, ?, 1, X'01', X'02')",
            )
            .bind(rowid)
            .bind(other.to_string())
            .bind(other.to_string())
            .execute(db)
            .await
            .unwrap();
        }
        pause.release.notify_one();
        task.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), completed.notified())
            .await
            .expect("optional restoration completed");
        let count_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM frodex_source_scan_cache")
            .fetch_one(db)
            .await
            .unwrap();
        assert_eq!(count_after, count, "{change} must not evict or add a row");
        if change == "same_root" {
            let bytes: Vec<u8> =
                sqlx::query_scalar("SELECT scan FROM frodex_source_scan_cache WHERE root_id = ?")
                    .bind(thread_id.to_string())
                    .fetch_one(db)
                    .await
                    .unwrap();
            assert_eq!(bytes, [1]);
        } else {
            assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn optional_scan_restore_revalidates_sources_and_can_resurrect_an_evicted_snapshot() {
    for change in ["evicted", "changed_source"] {
        let (_home, store, thread_id, _root, ancestors) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let db = history_db(&store).await;
        let before: (i64, Vec<u8>, Vec<u8>) = sqlx::query_as(
            "SELECT rowid, scan, sha256 FROM frodex_source_scan_cache WHERE root_id = ?",
        )
        .bind(thread_id.to_string())
        .fetch_one(db)
        .await
        .unwrap();
        let staging = stage_scan_checkpoint(&store, thread_id).await;
        let pause = uncertified_items::inject_swap_capture_pause(thread_id);
        let completed = uncertified_items::inject_swap_completion(thread_id);
        let worker_store = store.clone();
        let task = tokio::spawn(async move {
            super::super::publish_staged_projection(&worker_store, thread_id, staging, None).await
        });
        tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
            .await
            .expect("captured the exact row before projection transaction");
        if change == "evicted" {
            sqlx::query("DELETE FROM frodex_source_scan_cache WHERE root_id = ?")
                .bind(thread_id.to_string())
                .execute(db)
                .await
                .unwrap();
        } else {
            rewrite_first_ancestor_in_place(&ancestors[0]);
        }
        pause.release.notify_one();
        task.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), completed.notified())
            .await
            .expect("optional task completed");
        if change == "evicted" {
            let after: (i64, Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT rowid, scan, sha256 FROM frodex_source_scan_cache WHERE root_id = ?",
            )
            .bind(thread_id.to_string())
            .fetch_one(db)
            .await
            .unwrap();
            assert_eq!(after, before);
        } else {
            assert_eq!(staged_scan_rows(&store, thread_id).await, 0);
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn rollout_path_snapshot_tracks_collisions_compression_and_directory_replacement()
-> std::io::Result<()> {
    use std::collections::HashSet;

    let home = TempDir::new()?;
    let rollout_id = ThreadId::new();
    let ids = HashSet::from([rollout_id]);
    let filename = format!("rollout-2025-01-03T12-00-00-{rollout_id}.jsonl");
    let archive = home.path().join("archived_sessions/2025/01/03");
    let active = home.path().join("sessions/2025/01/03");
    fs::create_dir_all(&archive)?;
    let archived = archive.join(&filename);
    fs::write(&archived, b"archived")?;

    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&archived));
    assert!(snapshot.is_current().await);

    // An active copy wins over the archived copy even when the archived file is unchanged.
    fs::create_dir_all(&active)?;
    let plain = active.join(&filename);
    fs::write(&plain, b"active")?;
    assert!(!snapshot.is_current().await);
    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&plain));

    let compressed = active.join(format!("{filename}.zst"));
    fs::write(&compressed, b"compressed")?;
    assert!(!snapshot.is_current().await);
    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&plain));
    fs::remove_file(&plain)?;
    assert!(!snapshot.is_current().await);
    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&compressed));

    fs::write(&plain, b"active again")?;
    assert!(!snapshot.is_current().await);
    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&plain));

    // Replacing a directory with another directory must invalidate the old index.
    let old = home.path().join("old-directory");
    fs::rename(&active, &old)?;
    fs::create_dir(&active)?;
    assert!(!snapshot.is_current().await);
    let snapshot = codex_rollout::snapshot_rollout_paths_by_rollout_id(home.path(), &ids)
        .await?
        .unwrap();
    assert_eq!(snapshot.get(&rollout_id), Some(&archived));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn rollout_path_snapshot_falls_back_for_symlinked_storage_root() -> std::io::Result<()> {
    use std::collections::HashSet;
    use std::os::unix::fs::symlink;

    let home = TempDir::new()?;
    let actual = home.path().join("actual");
    fs::create_dir(&actual)?;
    symlink(&actual, home.path().join("sessions"))?;
    let rollout_id = ThreadId::new();
    let path = actual.join(format!("rollout-2025-01-03T12-00-00-{rollout_id}.jsonl"));
    fs::write(&path, b"")?;

    assert!(
        codex_rollout::snapshot_rollout_paths_by_rollout_id(
            home.path(),
            &HashSet::from([rollout_id])
        )
        .await?
        .is_none()
    );
    assert!(
        codex_rollout::index_rollout_paths_by_rollout_id(home.path())
            .await?
            .contains_key(&rollout_id)
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn verified_source_scan_survives_store_restart_and_root_append() {
    use std::io::Read;

    let (home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(348).await;
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let first = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(
        turn_ids(&first),
        ["local", "turn-347", "turn-346", "turn-345", "turn-344"]
    );
    let mut events = [0_u8; 256];
    assert!(
        watch.read(&mut events).unwrap() > 0,
        "bootstrap scans ancestors"
    );
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM frodex_source_scan_cache")
        .fetch_one(history_db(&store).await)
        .await
        .unwrap();
    assert_eq!(rows, 1);

    let last_ordinal = 348 * 3 + 3;
    append_timeline_record(
        &root,
        last_ordinal,
        timeline_user_item(thread_id, "turn-347", "late", "late"),
    );
    drop(store);
    let store = reopen_history_store(home.path()).await;
    let restarted = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&restarted), turn_ids(&first));
    let (_, cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    assert_eq!(
        parse_cursor(
            cursor.as_deref(),
            thread_id,
            thread_id,
            CursorScope::ItemsByCreatedAtOrdinal,
        )
        .unwrap()
        .unwrap()
        .rollout_ordinal,
        last_ordinal
    );
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "a process restart must not reopen verified predecessor contents"
    );
    let page = store
        .list_items(item_params(
            thread_id,
            Some("turn-347"),
            cursor,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["late", "item-347"]);
}

#[cfg(target_os = "linux")]
async fn compressed_fork_fixture(
    count: usize,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    ThreadId,
    std::path::PathBuf,
    Vec<std::path::PathBuf>,
    ThreadId,
) {
    let (home, store, thread_id, root, mut ancestors) = persistent_source_scan_fixture(count).await;
    let physical_root_id = ThreadId::new();
    let selected_root =
        codex_rollout::rollout_path_with_rollout_id(&root, physical_root_id).unwrap();
    fs::rename(&root, &selected_root).unwrap();
    select_rollout_path(&store, thread_id, selected_root.clone()).await;
    let root = selected_root;
    let ancestor_id = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let contents = fs::read_to_string(&root).unwrap();
    let mut lines = contents.lines();
    let mut meta: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    meta["payload"]["forked_from_id"] = serde_json::to_value(ancestor_id).unwrap();
    let mut updated = serde_json::to_string(&meta).unwrap();
    for line in lines {
        updated.push('\n');
        updated.push_str(line);
    }
    updated.push('\n');
    fs::write(&root, updated).unwrap();
    let root_len = fs::metadata(&root).unwrap().len();
    let updated = sqlx::query("UPDATE thread_history_projection_state SET thread_id = ?, next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(physical_root_id.to_string())
        .bind(i64::try_from(root_len).unwrap())
        .bind(thread_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    for path in &mut ancestors {
        let compressed = path.with_extension("jsonl.zst");
        fs::write(
            &compressed,
            zstd::encode_all(fs::read(path.as_path()).unwrap().as_slice(), 0).unwrap(),
        )
        .unwrap();
        fs::remove_file(path.as_path()).unwrap();
        *path = compressed;
    }
    (
        home,
        store,
        thread_id,
        physical_root_id,
        root,
        ancestors,
        ancestor_id,
    )
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn overflow_fork_pages_preserve_order_owners_and_cursors() {
    let (_home, store, id, _, _, ancestors, _) = compressed_fork_fixture(4).await;
    let pages = || async {
        let mut values = Vec::new();
        for direction in [SortDirection::Asc, SortDirection::Desc] {
            let items = item_params(id, None, None, 2, direction);
            for view in [StoredTurnItemsView::Summary, StoredTurnItemsView::NotLoaded] {
                let turns = turn_params(id, None, 3, direction, view);
                let both = try_source_backed_fork_pages(&store, &turns, &items)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(!both.1.items.is_empty());
                let item = &both.1.items[0];
                let mut request = item_params(id, Some(&item.turn_id), None, 2, direction);
                request.position = Some(ListItemsPosition::ItemAnchor {
                    item_id: item.item_id.clone(),
                });
                let anchored = store.list_items(request).await.unwrap();
                let head = super::source_resume_cursors(&store, id).await.unwrap();
                values.push(serde_json::to_value((both, anchored, head)).unwrap());
            }
        }
        values
    };
    let spill = &super::uncertified_items::TEST_CACHED_ANCHORS;
    let actual = spill.scope(0, pages()).await;
    assert!(
        store
            .uncertified_item_scans
            .lock()
            .await
            .get(&id)
            .unwrap()
            .lock()
            .await
            .is_none()
    );
    assert!(store.overflow_history.lock().await.take().is_some());
    assert_eq!(actual, pages().await);
    store.uncertified_item_scans.lock().await.clear();
    sqlx::query("DELETE FROM frodex_source_scan_cache")
        .execute(history_db(&store).await)
        .await
        .unwrap();
    assert_eq!(actual, spill.scope(0, pages()).await);
    assert!(store.overflow_history.lock().await.is_some());
    let path = &ancestors[0];
    let bytes = fs::read(path).unwrap();
    fs::write(path, &bytes[..bytes.len() / 2]).unwrap();
    let turns = turn_params(
        id,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let items = item_params(id, None, None, 2, SortDirection::Desc);
    assert!(!matches!(
        spill
            .scope(0, try_source_backed_fork_pages(&store, &turns, &items))
            .await,
        Ok(Some(_))
    ));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn full_fork_pages_match_independent_reads_and_reject_replaced_ancestor() {
    let (_home, store, id, _, _, ancestors, _) = compressed_fork_fixture(4).await;
    let turns = turn_params(
        id,
        None,
        100,
        SortDirection::Asc,
        StoredTurnItemsView::NotLoaded,
    );
    let items = item_params(id, None, None, 100, SortDirection::Asc);
    let expected_turns = store.list_turns(turns.clone()).await.unwrap();
    let expected_items = store.list_items(items.clone()).await.unwrap();
    assert!(!expected_items.items.is_empty());
    let (actual_turns, actual_items) = try_source_backed_fork_pages(&store, &turns, &items)
        .await
        .unwrap()
        .expect("the fork should share one source snapshot");
    assert_eq!(
        serde_json::to_value((actual_turns, actual_items)).unwrap(),
        serde_json::to_value((expected_turns, expected_items)).unwrap()
    );

    let pause = inject_source_item_pause(id);
    let request =
        tokio::spawn(async move { try_source_backed_fork_pages(&store, &turns, &items).await });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("fork reached source revalidation");
    let predecessor = &ancestors[0];
    let replacement = predecessor.with_extension("replacement");
    fs::copy(predecessor, &replacement).unwrap();
    fs::rename(replacement, predecessor).unwrap();
    pause.release.notify_one();
    assert!(matches!(
        request.await.unwrap(),
        Err(ThreadStoreError::Conflict { .. })
    ));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_owner_history_page_checks_padding_again_after_a_source_change() {
    use crate::local::thread_history::test_observation;

    let (_home, store, id, predecessor, root, mut base) = missing_predecessor_item_fixture().await;
    let (mut bytes, offset) = padded_predecessor(&predecessor, &[0; 915]);
    fs::write(&predecessor, &bytes).unwrap();
    base.end_byte_offset = bytes.len() as u64;
    write_rollout(&root, id, Some(base));
    append_timeline_record(&root, 4, timeline_user_item(id, "turn", "middle", "middle"));
    sqlx::query(
        "INSERT INTO thread_history_projection_state \
         (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 5)",
    )
    .bind(id.to_string())
    .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
    .execute(history_db(&store).await)
    .await
    .unwrap();
    let params = turn_params(
        id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let paths = std::slice::from_ref(&predecessor);
    store.start_automatic_rollout_migration();
    test_observation::watch(id, paths);
    store.read_thread_metadata_for_turn_page(id).await.unwrap();
    let page = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(turn_ids(&page), ["turn"]);
    assert_eq!(
        test_observation::take(id, paths).0,
        test_observation::Stages::default()
    );
    assert_eq!(fs::read(&predecessor).unwrap(), bytes);

    bytes[offset] = b'x';
    fs::write(&predecessor, &bytes).unwrap();
    let error = store.list_turns(params).await.unwrap_err();
    assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    assert_eq!(fs::read(&predecessor).unwrap(), bytes);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_owner_history_page_leaves_visible_prefix_validation_to_migration() {
    use crate::local::thread_history::test_observation;

    let (_home, store, id, _, ancestors) = source_scan_fixture(4, 0, None, None).await;
    append_timeline_record(
        &ancestors[0],
        3,
        timeline_user_item(id, "turn-0", "hidden", "hidden"),
    );
    store.start_automatic_rollout_migration();
    test_observation::watch(id, &ancestors);
    store
        .list_turns(turn_params(
            id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    let (stages, _) = test_observation::take(id, &ancestors);
    assert_eq!(stages.inspections, 1);
    assert_eq!(stages.projection_resolutions, 1);
    let items = store
        .list_items(item_params(id, Some("turn-0"), None, 5, SortDirection::Asc))
        .await
        .unwrap();
    assert_eq!(item_ids(&items), ["item-0"]);
}

#[cfg(target_os = "linux")]
async fn unproven_overflow_fixture() -> (
    TempDir,
    LocalThreadStore,
    ListTurnsParams,
    TurnPage,
    Vec<std::path::PathBuf>,
) {
    let (home, store, id, _, paths) = source_scan_fixture(4, 0, None, None).await;
    let params = turn_params(
        id,
        None,
        3,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let spill = &uncertified_items::TEST_CACHED_ANCHORS;
    // Keep the exact rows and frontier from a prior process, but no proof.
    sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
        .bind(id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    let expected = spill
        .scope(0, store.list_turns(params.clone()))
        .await
        .unwrap();
    assert!(store.has_current_history_certificate(id).await.unwrap());
    sqlx::query("DELETE FROM frodex_history_lineage_proofs WHERE root_id = ?")
        .bind(id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    drop(store);
    let store = reopen_history_store(home.path()).await;
    store.start_automatic_rollout_migration();
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    (home, store, params, expected, paths)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn resume_verifies_overflow_before_settings_can_append() {
    let (_home, store, params, expected, _) = unproven_overflow_fixture().await;
    let id = params.thread_id;
    let pause = crate::local::projection_rebuild::inject_projection_rebuild_pause(id);
    let spill = &uncertified_items::TEST_CACHED_ANCHORS;
    let mut resume = Box::pin(spill.scope(0, store.prepare_paginated_resume_history(id)));
    tokio::select! {
        result = &mut resume => panic!("resume skipped projection verification: {result:?}"),
        entered = tokio::time::timeout(Duration::from_secs(30), pause.entered.notified()) => entered.unwrap(),
    }
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    let release = async {
        pause.release.notify_one();
        resume.await.unwrap();
        assert!(store.has_current_history_certificate(id).await.unwrap());
    };
    let (page, ()) = tokio::join!(spill.scope(0, store.list_turns(params)), release);
    assert_eq!(
        serde_json::to_value(page.unwrap()).unwrap(),
        serde_json::to_value(expected).unwrap()
    );

    // A second chat can evict the last scan after migration publishes
    // but before the first chat resumes. Only its active slot survives.
    let (_other_home, store, params, _, _) = unproven_overflow_fixture().await;
    let id = params.thread_id;
    let in_flight = store.page_index_build(id).await;
    spill
        .scope(0, store.read_thread_metadata_for_turn_page(id))
        .await
        .unwrap();
    assert!(store.overflow_cutoffs.lock().await.take().is_some());
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    let pinned = in_flight.lock().await;
    super::super::verify_overflow_before_resume(&store, id, &pinned)
        .await
        .unwrap();
    assert!(store.has_current_history_certificate(id).await.unwrap());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_and_pages_share_overflow_verification() {
    use crate::local::thread_history::test_observation;

    let (_home, store, params, expected, paths) = unproven_overflow_fixture().await;
    let id = params.thread_id;
    let spill = &uncertified_items::TEST_CACHED_ANCHORS;
    test_observation::watch(id, &paths);
    let scans = &uncertified_items::TEST_PREDECESSOR_SCANS;
    let (pages, count) = scans
        .scope(
            std::cell::Cell::new(0),
            spill.scope(0, async {
                let metadata = || store.read_thread_metadata_for_turn_page(id);
                let (first, second, third) = tokio::join!(metadata(), metadata(), metadata());
                for result in [first, second, third] {
                    result.unwrap();
                }
                assert!(!store.has_current_history_certificate(id).await.unwrap());
                let read = || store.list_turns(params.clone());
                let (first, second, third) = tokio::join!(read(), read(), read());
                ([first, second, third], scans.with(std::cell::Cell::get))
            }),
        )
        .await;
    let (stages, opens) = test_observation::take(id, &paths);
    for page in pages {
        assert_eq!(
            serde_json::to_value(page.unwrap()).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }
    assert!(store.has_current_history_certificate(id).await.unwrap());
    assert_eq!(
        (count, stages),
        (1, test_observation::Stages::default()),
        "{opens:?}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn overflow_publication_rechecks_projection_after_reservation() {
    let (_home, store, id, root, _) = source_scan_fixture(4, 0, None, None).await;
    let prepared = uncertified_items::TEST_CACHED_ANCHORS
        .scope(
            0,
            super::super::prepare_native_lineage_scan(&store, id, id, &root, true),
        )
        .await
        .unwrap();
    let pause = uncertified_items::inject_native_publication_pause(id);
    let change = async {
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .unwrap();
        sqlx::query(
            "UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?",
        )
        .bind(id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
        pause.release.notify_one();
    };
    let (published, ()) = tokio::join!(
        super::super::publish_native_lineage_scan(&store, id, id, &root, prepared, None),
        change,
    );
    assert!(!published.unwrap());
    assert!(store.overflow_cutoffs.lock().await.is_none());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn overflow_cutoffs_do_not_authorize_rows_or_changed_sources() {
    use crate::local::thread_history::test_observation;

    let (home, store, id, root, paths) = source_scan_fixture(4, 0, None, None).await;
    store.start_automatic_rollout_migration();
    let spill = &uncertified_items::TEST_CACHED_ANCHORS;
    spill
        .scope(0, store.read_thread_metadata_for_turn_page(id))
        .await
        .unwrap();
    let current = || super::super::has_current_cached_native_lineage(&store, id, id, &root);
    test_observation::watch(id, &paths);
    assert!(current().await);
    assert_eq!(test_observation::take(id, &paths).1, vec![0; paths.len()]);
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    // The fixture has an EOF checkpoint but no projected rows.
    let resume = spill
        .scope(0, store.prepare_paginated_resume_history(id))
        .await;
    assert!(matches!(resume, Err(ThreadStoreError::Conflict { .. })));
    let params = turn_params(
        id,
        None,
        3,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let error = spill.scope(0, store.list_turns(params)).await.unwrap_err();
    assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    assert!(!store.has_current_history_certificate(id).await.unwrap());

    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    let journal = directory.join(format!("{id}.pending"));
    fs::write(&journal, b"invalid journal").unwrap();
    assert!(!current().await);
    fs::remove_file(&journal).unwrap();
    assert!(current().await);

    let replacement = paths[0].with_extension("replacement");
    fs::copy(&paths[0], &replacement).unwrap();
    fs::rename(replacement, &paths[0]).unwrap();
    assert!(!current().await);
    spill
        .scope(0, store.read_thread_metadata_for_turn_page(id))
        .await
        .unwrap();
    assert!(current().await);
    append_timeline_record(&root, 15, timeline_user_item(id, "local", "other", "new"));
    assert!(!current().await);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn concurrent_overflow_pages_share_verified_sources() {
    use crate::local::thread_history::test_observation;

    for inherited in [0, 2] {
        let (home, store, id, _, paths) = source_scan_fixture(4, inherited, None, None).await;
        // Start without a projection. A native chain can install one; a fork
        // must use a private index and must not certify the other owner's rows.
        sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
            .bind(id.to_string())
            .execute(history_db(&store).await)
            .await
            .unwrap();
        let params = turn_params(
            id,
            None,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        );
        let spill = &uncertified_items::TEST_CACHED_ANCHORS;
        let read = || spill.scope(0, store.list_turns(params.clone()));
        let scans = &uncertified_items::TEST_PREDECESSOR_SCANS;
        let ((first, second, third), count) = scans
            .scope(std::cell::Cell::new(0), async {
                let pages = tokio::join!(read(), read(), read());
                (pages, scans.with(std::cell::Cell::get))
            })
            .await;
        for page in [first, second, third] {
            let page = page.unwrap();
            let ids = page
                .turns
                .iter()
                .map(|t| t.turn_id.as_str())
                .collect::<Vec<_>>();
            assert_eq!(ids, ["local", "turn-3", "turn-2"]);
        }
        let native = inherited == 0;
        assert_eq!(
            store.has_current_history_certificate(id).await.unwrap(),
            native
        );
        // scan_predecessors runs once to detect overflow, and once more for
        // the private fork index, irrespective of the number of readers.
        assert_eq!(count, if native { 1 } else { 2 });
        if native {
            drop(store);
            let reopened = reopen_history_store(home.path()).await;
            test_observation::watch(id, &paths);
            let page = reopened.list_turns(params.clone()).await.unwrap();
            assert_eq!(page.turns.len(), 3);
            assert_eq!(test_observation::take(id, &paths).1, vec![0; paths.len()]);
            let items = item_params(id, Some("turn-3"), None, 1, SortDirection::Desc);
            test_observation::watch(id, &paths);
            spill
                .scope(0, async {
                    let turns = reopened
                        .try_list_projected_source_turns(&params)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(turns.turns[1].turn_id, "turn-3");
                    let page = reopened
                        .try_list_projected_source_items(&items)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(page.items[0].item_id, "item-3");
                    let cursors = reopened
                        .try_projected_source_resume_backwards_cursors(id)
                        .await
                        .unwrap();
                    assert!(cursors.is_some());
                })
                .await;
            let batch = ["turn-3".to_string()];
            let full = reopened
                .try_source_backed_full_turn_items(id, &batch)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(full["turn-3"][0].item_id, "item-3");
            assert_eq!(test_observation::take(id, &paths).1, vec![0; paths.len()]);

            // Even a current certificate must not bypass migration admission.
            let directory = home.path().join("rollout-migrations");
            fs::create_dir_all(&directory).unwrap();
            let journal = directory.join(format!("{id}.pending"));
            fs::write(&journal, b"invalid journal").unwrap();
            reopened.start_automatic_rollout_migration();
            let (turns, items, cursors, full) = tokio::join!(
                reopened.try_list_projected_source_turns(&params),
                reopened.try_list_projected_source_items(&items),
                reopened.try_projected_source_resume_backwards_cursors(id),
                reopened.try_source_backed_full_turn_items(id, &batch),
            );
            assert_eq!(
                [
                    turns.is_err(),
                    items.is_err(),
                    cursors.is_err(),
                    full.is_err()
                ],
                [true; 4],
            );

            // The migration coordinator itself must still be able to recover
            // a valid marker for a certified root before admitting readers.
            fs::write(&journal, b"").unwrap();
            reopened.prepare_paginated_resume_history(id).await.unwrap();
            assert!(!journal.exists());
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_owner_history_page_shares_one_cold_scan_and_preserves_warm_rows() {
    use crate::local::thread_history::test_observation;

    let (home, store, id, _, mut ancestors) =
        source_scan_fixture(12, 0, Some(SegmentId::new()), Some(SegmentId::new())).await;
    let compressed = ancestors[1].with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(fs::read(&ancestors[1]).unwrap().as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(&ancestors[1]).unwrap();
    ancestors[1] = compressed;
    let params = turn_params(
        id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    test_observation::watch(id, &ancestors);
    let expected = store.list_turns(params.clone()).await.unwrap();
    let (off_stages, off_opens) = test_observation::take(id, &ancestors);
    assert_eq!(off_stages, test_observation::Stages::default());
    assert!(off_opens.iter().all(|count| *count > 0));
    store.uncertified_item_scans.lock().await.clear();
    sqlx::query("DELETE FROM frodex_source_scan_cache")
        .execute(history_db(&store).await)
        .await
        .unwrap();

    store.start_automatic_rollout_migration();
    test_observation::watch(id, &ancestors);
    let metadata = store.read_thread_metadata_for_turn_page(id).await.unwrap();
    assert_eq!(metadata.history_mode, ThreadHistoryMode::Paginated);
    let original = saved_row(&store).await;
    let first = store.list_turns(params.clone()).await.unwrap();
    let (stages, opens) = test_observation::take(id, &ancestors);
    assert_eq!(stages, off_stages);
    assert_eq!(opens, off_opens);
    let expected = serde_json::to_value(expected).unwrap();
    assert_eq!(serde_json::to_value(first).unwrap(), expected);
    async fn saved_row(store: &LocalThreadStore) -> i64 {
        sqlx::query_scalar("SELECT rowid FROM frodex_source_scan_cache")
            .fetch_one(history_db(store).await)
            .await
            .unwrap()
    }
    assert_eq!(saved_row(&store).await, original);
    store.read_thread_metadata_for_turn_page(id).await.unwrap();
    store.list_turns(params.clone()).await.unwrap();
    assert_eq!(saved_row(&store).await, original);
    drop(store);

    let restarted = reopen_history_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    test_observation::watch(id, &ancestors);
    restarted
        .read_thread_metadata_for_turn_page(id)
        .await
        .unwrap();
    let restored = restarted.list_turns(params).await.unwrap();
    let (stages, opens) = test_observation::take(id, &ancestors);
    assert_eq!(stages, off_stages);
    assert!(opens.iter().all(|count| *count == 0));
    assert_eq!(serde_json::to_value(restored).unwrap(), expected);
    assert_eq!(saved_row(&restarted).await, original);

    rewrite_first_ancestor_in_place(&ancestors[0]);
    let changed = restarted
        .list_turns(turn_params(
            id,
            None,
            5,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&changed).contains(&"turn-x"));
    assert!(!turn_ids(&changed).contains(&"turn-0"));
    assert_ne!(saved_row(&restarted).await, original);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn first_fork_history_page_reuses_its_scan_for_migration_and_restart() {
    use crate::local::thread_history::test_observation;

    let (home, store, thread_id, physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(348).await;
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );

    // Use the same physical files and thread IDs for the migration-off baseline.
    test_observation::watch(thread_id, &ancestors);
    let baseline = store.list_turns(params.clone()).await.unwrap();
    let (off_stages, off_opens) = test_observation::take(thread_id, &ancestors);
    assert_eq!(off_stages, test_observation::Stages::default());
    assert!(off_opens.iter().all(|count| *count > 0));
    let baseline_json = serde_json::to_value(&baseline).unwrap();

    store.uncertified_item_scans.lock().await.clear();
    sqlx::query("DELETE FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?")
        .bind(thread_id.to_string())
        .bind(physical_root_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    store.start_automatic_rollout_migration();
    test_observation::watch(thread_id, &ancestors);
    let first = store.list_turns(params.clone()).await.unwrap();
    let (first_stages, first_opens) = test_observation::take(thread_id, &ancestors);
    assert_eq!(first_stages, test_observation::Stages::default());
    assert_eq!(first_opens, off_opens);
    assert_eq!(serde_json::to_value(&first).unwrap(), baseline_json);

    let continuation = store
        .list_turns(turn_params(
            thread_id,
            first.next_cursor.clone(),
            5,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    let continuation_json = serde_json::to_value(&continuation).unwrap();
    let cursors = store.resume_backwards_cursors(thread_id).await.unwrap();
    drop(store);

    let restarted = reopen_history_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    test_observation::watch(thread_id, &ancestors);
    let restarted_first = restarted.list_turns(params).await.unwrap();
    let (restart_stages, restart_opens) = test_observation::take(thread_id, &ancestors);
    assert_eq!(restart_stages, test_observation::Stages::default());
    assert!(restart_opens.iter().all(|count| *count == 0));
    assert_eq!(
        serde_json::to_value(&restarted_first).unwrap(),
        baseline_json
    );
    let restarted_continuation = restarted
        .list_turns(turn_params(
            thread_id,
            restarted_first.next_cursor.clone(),
            5,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&restarted_continuation).unwrap(),
        continuation_json
    );
    assert_eq!(
        restarted.resume_backwards_cursors(thread_id).await.unwrap(),
        cursors
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn resume_index_preparation_avoids_migration_walks_before_cursor_read() {
    use crate::local::thread_history::test_observation;

    let (_home, store, thread_id, _physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(12).await;
    store.start_automatic_rollout_migration();
    test_observation::watch(thread_id, &ancestors);
    store
        .prepare_paginated_resume_history(thread_id)
        .await
        .unwrap();
    // These are the separate migration checks made by context load and writer startup.
    store
        .await_automatic_rollout_migration(thread_id)
        .await
        .unwrap();
    store
        .await_automatic_rollout_migration(thread_id)
        .await
        .unwrap();
    let cursors = store.resume_backwards_cursors(thread_id).await.unwrap();
    assert!(cursors.0.is_some());
    assert!(cursors.1.is_some());
    let (stages, opens) = test_observation::take(thread_id, &ancestors);
    assert_eq!(stages, test_observation::Stages::default());
    assert!(opens.iter().all(|count| *count > 0 && *count <= 3));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn first_fork_scan_rejects_an_ancestor_replaced_during_validation() {
    let (_home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_index_pause(thread_id);
    let task_store = store.clone();
    let prepare = tokio::spawn(async move {
        crate::local::rollout_migration::can_prepare_native_fork_history(&task_store, thread_id)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    let replacement = ancestors[0].with_extension("replacement");
    fs::write(&replacement, fs::read(&ancestors[0]).unwrap()).unwrap();
    fs::rename(&replacement, &ancestors[0]).unwrap();
    pause.release.notify_one();
    assert!(!prepare.await.unwrap());
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await,
        "a replaced source must not publish a prepared scan"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_remains_unpublished_until_native_decision() {
    let (_home, store, thread_id, physical_root_id, root, _, _) = compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    assert!(
        crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await,
        "preparing and discarding a scan must not publish it"
    );
    store
        .prepare_paginated_resume_history(thread_id)
        .await
        .unwrap();
    assert!(
        super::super::has_current_cached_native_lineage(&store, thread_id, physical_root_id, &root)
            .await,
        "a successful native decision may publish the scan"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_revalidates_the_complete_dependency_ids() {
    let (_home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let mut scan = super::super::prepare_native_lineage_scan(
        &store,
        thread_id,
        physical_root_id,
        &root,
        /*single_owner_miss*/ false,
    )
    .await
    .unwrap();
    assert!(
        super::super::prepared_native_lineage_is_current(
            &store,
            thread_id,
            physical_root_id,
            &root,
            &scan,
        )
        .await
    );
    let physical_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    scan.ids.retain(|id| *id != physical_id);
    assert!(
        !super::super::prepared_native_lineage_is_current(
            &store,
            thread_id,
            physical_root_id,
            &root,
            &scan,
        )
        .await,
        "a reservation missing an ancestor's physical ID must not validate"
    );
    scan.ids.push(physical_id);
    scan.ids.sort_unstable_by_key(ThreadId::to_string);
    let owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    scan.ids.retain(|id| *id != owner);
    assert!(
        !super::super::prepared_native_lineage_is_current(
            &store,
            thread_id,
            physical_root_id,
            &root,
            &scan,
        )
        .await,
        "a reservation missing an ancestor owner must not validate"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_rejects_converter_during_reservation_expansion() {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let ancestor_rollout_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let ancestor_owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    for id in [ancestor_owner, ancestor_rollout_id] {
        let barrier =
            crate::local::rollout_migration::pause_native_scan_reservation(&store, thread_id).await;
        let task_store = store.clone();
        let preparing = tokio::spawn(async move {
            crate::local::rollout_migration::can_prepare_native_fork_history(&task_store, thread_id)
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), barrier.wait())
            .await
            .unwrap();
        let converter =
            codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[id])
                .unwrap()
                .unwrap();
        let directory = home.path().join("rollout-migrations");
        fs::create_dir_all(&directory).unwrap();
        let journal = directory.join(format!("{id}.pending"));
        fs::write(&journal, b"invalid journal").unwrap();
        barrier.wait().await;
        assert!(!preparing.await.unwrap());
        assert!(
            !super::super::has_current_cached_native_lineage(
                &store,
                thread_id,
                physical_root_id,
                &root,
            )
            .await,
            "a converter for {id} must prevent publication"
        );
        drop(converter);
        fs::remove_file(journal).unwrap();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_late_journal_does_not_publish_cache() {
    assert_late_ancestor_journal_fails_closed(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_late_owner_journal_fails_closed() {
    assert_late_ancestor_journal_fails_closed(true).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn late_ancestor_journal_fallback_cache_observation() {
    for use_owner in [true, false] {
        let (home, store, thread_id, physical_root_id, root, ancestors, _) =
            compressed_fork_fixture(4).await;
        store.start_automatic_rollout_migration();
        let owner = codex_rollout::read_session_meta_line(&ancestors[0])
            .await
            .unwrap()
            .meta
            .id;
        let physical_id = codex_rollout::rollout_id_from_path(
            codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
        )
        .unwrap();
        assert_ne!(owner, physical_id);
        let barrier =
            crate::local::rollout_migration::pause_prepared_native_scan(&store, thread_id).await;
        let task_store = store.clone();
        let preparing =
            tokio::spawn(
                async move { task_store.prepare_paginated_resume_history(thread_id).await },
            );
        tokio::time::timeout(Duration::from_secs(30), barrier.wait())
            .await
            .unwrap();
        let directory = home.path().join("rollout-migrations");
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join(format!(
                "{}.pending",
                if use_owner { owner } else { physical_id }
            )),
            b"invalid journal",
        )
        .unwrap();
        barrier.wait().await;
        let prepared = preparing.await.unwrap();
        let after_prepare = super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await;
        let page = store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await;
        let after_page = super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await;
        eprintln!(
            "owner_coordinate={use_owner} prepare_ok={} cache_after_prepare={after_prepare} page_ok={} cache_after_page={after_page}",
            prepared.is_ok(),
            page.is_ok(),
        );
        assert!(
            !after_prepare,
            "fallback must not publish the prepared scan"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preexisting_ancestor_owner_journal_fails_closed() {
    let (home, store, thread_id, _physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join(format!("{owner}.pending")),
        b"invalid journal",
    )
    .unwrap();
    store.start_automatic_rollout_migration();
    let result = store.prepare_paginated_resume_history(thread_id).await;
    assert!(
        result.is_err(),
        "a corrupt pre-existing ancestor-owner journal must not be treated as native"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preexisting_ancestor_physical_journal_fails_closed() {
    let (home, store, thread_id, _physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let physical_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join(format!("{physical_id}.pending")),
        b"invalid journal",
    )
    .unwrap();
    store.start_automatic_rollout_migration();
    assert!(
        store
            .prepare_paginated_resume_history(thread_id)
            .await
            .is_err(),
        "a corrupt pre-existing ancestor physical journal must not be treated as native"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn preexisting_ancestor_journal_fallback_cache_observation() {
    for use_owner in [true, false] {
        let (home, store, thread_id, physical_root_id, root, ancestors, _) =
            compressed_fork_fixture(4).await;
        let owner = codex_rollout::read_session_meta_line(&ancestors[0])
            .await
            .unwrap()
            .meta
            .id;
        let physical_id = codex_rollout::rollout_id_from_path(
            codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
        )
        .unwrap();
        assert_ne!(owner, physical_id);
        let directory = home.path().join("rollout-migrations");
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join(format!(
                "{}.pending",
                if use_owner { owner } else { physical_id }
            )),
            b"invalid journal",
        )
        .unwrap();
        store.start_automatic_rollout_migration();
        let prepared = store.prepare_paginated_resume_history(thread_id).await;
        let after_prepare = super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await;
        let page = store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await;
        let after_page = super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await;
        eprintln!(
            "owner_coordinate={use_owner} prepare_ok={} cache_after_prepare={after_prepare} page_ok={} cache_after_page={after_page}",
            prepared.is_ok(),
            page.is_ok(),
        );
        assert!(
            !after_prepare,
            "fallback must not publish the prepared scan"
        );
    }
}

#[cfg(target_os = "linux")]
async fn registered_ancestor_with_valid_marker() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    ThreadId,
    std::path::PathBuf,
) {
    let (home, store, thread_id, _physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let selected = ancestors[1].clone();
    let owner = codex_rollout::read_session_meta_line(&selected)
        .await
        .unwrap()
        .meta
        .id;
    let selected_id =
        codex_rollout::rollout_id_from_path(codex_rollout::plain_rollout_path(&selected).as_path())
            .unwrap();
    let decoded_len = zstd::decode_all(fs::read(&selected).unwrap().as_slice())
        .unwrap()
        .len();
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(selected_id.to_string())
    .bind(i64::try_from(decoded_len).unwrap())
    .bind(6_i64)
    .execute(history_db(&store).await)
    .await
    .unwrap();
    let metadata =
        codex_state::ThreadMetadataBuilder::new(owner, selected, Utc::now(), SessionSource::Cli)
            .with_history_mode(ThreadHistoryMode::Paginated)
            .build(store.config.default_model_provider_id.as_str());
    store
        .state_db()
        .await
        .unwrap()
        .upsert_thread(&metadata)
        .await
        .unwrap();
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    let journal = directory.join(format!("{owner}.pending"));
    fs::write(&journal, b"").unwrap();
    store.start_automatic_rollout_migration();
    (home, store, thread_id, owner, journal)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn selected_ancestor_owner_valid_marker_recovers_when_requested() {
    let (_home, store, thread_id, owner, journal) = registered_ancestor_with_valid_marker().await;
    store
        .await_automatic_rollout_migration(owner)
        .await
        .unwrap();
    assert!(!journal.exists(), "owner recovery must remove the marker");
    let page = store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-0"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn child_request_recovers_selected_ancestor_owner_marker() {
    let (_home, store, thread_id, _owner, journal) = registered_ancestor_with_valid_marker().await;
    store
        .prepare_paginated_resume_history(thread_id)
        .await
        .unwrap();
    assert!(
        !journal.exists(),
        "child access must recover the selected ancestor owner's pending marker"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn registered_selected_ancestor_corrupt_journal_fails_closed() {
    let (_home, store, thread_id, _owner, journal) = registered_ancestor_with_valid_marker().await;
    fs::write(&journal, b"invalid journal").unwrap();
    let result = store.prepare_paginated_resume_history(thread_id).await;
    assert!(
        result.is_err(),
        "a corrupt registered owner journal must fail closed"
    );
    assert!(journal.exists(), "corrupt recovery state must be preserved");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn selected_ancestor_owner_corrupt_journal_fails_closed_when_requested() {
    let (_home, store, _thread_id, owner, journal) = registered_ancestor_with_valid_marker().await;
    fs::write(&journal, b"invalid journal").unwrap();
    assert!(
        store
            .await_automatic_rollout_migration(owner)
            .await
            .is_err()
    );
    assert!(journal.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unrelated_selected_owner_marker_does_not_block_child_history() {
    let (home, store, thread_id, owner, journal) = registered_ancestor_with_valid_marker().await;
    let unrelated = selected_rollout_path(home.path(), owner, ThreadId::new());
    write_rollout(&unrelated, owner, None);
    select_rollout_path(&store, owner, unrelated).await;
    store
        .prepare_paginated_resume_history(thread_id)
        .await
        .unwrap();
    let page = store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-0"));
    assert!(
        journal.exists(),
        "the unrelated owner's marker remains pending"
    );
}

#[cfg(target_os = "linux")]
async fn assert_late_ancestor_journal_fails_closed(use_owner: bool) {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let ancestor_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let ancestor_owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let barrier =
        crate::local::rollout_migration::pause_prepared_native_scan(&store, thread_id).await;
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
        .await
        .unwrap();
    for id in [thread_id, physical_root_id, ancestor_owner, ancestor_id] {
        assert!(
            codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[id])
                .unwrap()
                .is_none(),
            "the prepared scan must reserve {id} through the native decision"
        );
    }
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await,
        "the prepared scan must remain unpublished"
    );
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    let journal_id = if use_owner {
        ancestor_owner
    } else {
        ancestor_id
    };
    let journal = directory.join(format!("{journal_id}.pending"));
    fs::write(&journal, b"invalid journal").unwrap();
    barrier.wait().await;
    let result = tokio::time::timeout(Duration::from_secs(30), preparing)
        .await
        .expect("fallback migration must finish")
        .unwrap();
    assert!(
        result.is_err(),
        "a corrupt pending ancestor journal must not be treated as a native history"
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await,
        "a late ancestor journal must not publish the prepared scan"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn prepared_fork_scan_late_projection_change_does_not_publish_cache() {
    let (_home, store, thread_id, physical_root_id, root, _, _) = compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let barrier =
        crate::local::rollout_migration::pause_prepared_native_scan(&store, thread_id).await;
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?",
    )
    .bind(physical_root_id.to_string())
    .execute(history_db(&store).await)
    .await
    .unwrap();
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await
    );
    barrier.wait().await;
    let _result = tokio::time::timeout(Duration::from_secs(30), preparing)
        .await
        .expect("projection recovery must finish")
        .unwrap();
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await,
        "a changed projection must not publish the prepared scan"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_scan_publish_retains_all_dependencies_before_converter_journal() {
    let (home, store, thread_id, physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let ancestor_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let ancestor_owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let barrier =
        crate::local::rollout_migration::pause_native_scan_publish(&store, thread_id).await;
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
        .await
        .unwrap();
    for id in [thread_id, physical_root_id, ancestor_owner, ancestor_id] {
        assert!(
            codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[id])
                .unwrap()
                .is_none(),
            "native publication must retain dependency {id}"
        );
    }
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    let journal = directory.join(format!("{ancestor_owner}.pending"));
    let converter_home = home.path().to_path_buf();
    let converter_journal = journal.clone();
    let (acquired, mut observed) = tokio::sync::oneshot::channel();
    let converter = tokio::spawn(async move {
        loop {
            if let Some(guard) = codex_rollout::try_acquire_rollout_migration_dependency_lock(
                &converter_home,
                &[ancestor_owner, ancestor_id],
            )
            .unwrap()
            {
                fs::write(converter_journal, b"converter journal").unwrap();
                let _ = acquired.send(());
                drop(guard);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut observed)
            .await
            .is_err()
    );
    assert!(!journal.exists());
    barrier.wait().await;
    preparing.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(30), observed)
        .await
        .expect("converter acquires its dependencies after publication")
        .unwrap();
    converter.await.unwrap();
    assert!(journal.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_dependency_reservation_subprocess() {
    let Ok(home) = std::env::var("FRODEX_TEST_CONVERTER_HOME") else {
        return;
    };
    let owner =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_CONVERTER_OWNER").unwrap()).unwrap();
    let physical =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_CONVERTER_PHYSICAL").unwrap()).unwrap();
    let journal = std::path::Path::new(&home)
        .join("rollout-migrations")
        .join(format!("{owner}.pending"));
    println!("FRODEX_CONVERTER_WAITING");
    std::io::stdout().flush().unwrap();
    let mut reported_blocked = false;
    loop {
        if let Some(guard) = codex_rollout::try_acquire_rollout_migration_dependency_lock(
            std::path::Path::new(&home),
            &[owner, physical],
        )
        .unwrap()
        {
            fs::create_dir_all(journal.parent().unwrap()).unwrap();
            fs::write(&journal, b"converter journal").unwrap();
            println!("FRODEX_CONVERTER_ACQUIRED");
            std::io::stdout().flush().unwrap();
            drop(guard);
            return;
        }
        if !reported_blocked {
            println!("FRODEX_CONVERTER_BLOCKED");
            std::io::stdout().flush().unwrap();
            reported_blocked = true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_scan_publication_blocks_cross_process_reservation_before_journal() {
    use std::process::Stdio;
    use tokio::io::AsyncBufReadExt;

    let (home, store, thread_id, _physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let physical = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let barrier =
        crate::local::rollout_migration::pause_native_scan_publish(&store, thread_id).await;
    let task_store = store.clone();
    let publishing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
        .await
        .unwrap();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "local::thread_history::read::tests::native_dependency_reservation_subprocess",
            "--nocapture",
        ])
        .env("FRODEX_TEST_CONVERTER_HOME", home.path())
        .env("FRODEX_TEST_CONVERTER_OWNER", owner.to_string())
        .env("FRODEX_TEST_CONVERTER_PHYSICAL", physical.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("FRODEX_CONVERTER_WAITING") {
                return;
            }
        }
        panic!("converter exited before attempting its reservation");
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("FRODEX_CONVERTER_BLOCKED") {
                return;
            }
            if line.contains("FRODEX_CONVERTER_ACQUIRED") {
                panic!("converter acquired its dependencies before publication");
            }
        }
        panic!("converter exited without reporting a blocked attempt");
    })
    .await
    .expect("converter must attempt and fail to acquire its dependencies");
    let journal = home
        .path()
        .join("rollout-migrations")
        .join(format!("{owner}.pending"));
    assert!(!journal.exists());
    barrier.wait().await;
    publishing.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("FRODEX_CONVERTER_ACQUIRED") {
                return;
            }
        }
        panic!("converter exited without acquiring its reservation");
    })
    .await
    .unwrap();
    assert!(child.wait().await.unwrap().success());
    assert!(journal.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_scan_publish_rechecks_a_replaced_ancestor_before_caching() {
    assert_native_scan_publish_rechecks_replaced_ancestor(false).await;
    assert_native_scan_publish_rechecks_replaced_ancestor(true).await;
}

#[cfg(target_os = "linux")]
async fn assert_native_scan_publish_rechecks_replaced_ancestor(after_save: bool) {
    let (_home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = if after_save {
        uncertified_items::inject_native_postsave_pause(thread_id)
    } else {
        uncertified_items::inject_native_publication_pause(thread_id)
    };
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    let decoded = zstd::decode_all(fs::read(&ancestors[0]).unwrap().as_slice()).unwrap();
    let contents = String::from_utf8(decoded)
        .unwrap()
        .replace("turn-0", "turn-x");
    let replacement = ancestors[0].with_extension("replacement");
    fs::write(
        &replacement,
        zstd::encode_all(contents.as_bytes(), 0).unwrap(),
    )
    .unwrap();
    fs::rename(&replacement, &ancestors[0]).unwrap();
    pause.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), preparing)
        .await
        .expect("fallback migration must finish")
        .unwrap()
        .unwrap();
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await,
        "the replaced ancestor must not be cached (after_save={after_save})"
    );
    let page = store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-x"));
    assert!(!turn_ids(&page).contains(&"turn-0"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_scan_publish_removes_its_cache_after_late_projection_change() {
    let (_home, store, thread_id, physical_root_id, root, _, _) = compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(thread_id);
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?",
    )
    .bind(physical_root_id.to_string())
    .execute(history_db(&store).await)
    .await
    .unwrap();
    pause.release.notify_one();
    let _result = tokio::time::timeout(Duration::from_secs(30), preparing)
        .await
        .expect("fallback migration must finish")
        .unwrap();
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(
        rows, 0,
        "the failed decision must remove its persisted scan"
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn canceled_native_scan_publication_keeps_reservations_until_cleanup() {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(thread_id);
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    preparing.abort();
    assert!(preparing.await.unwrap_err().is_cancelled());
    assert!(
        codex_rollout::try_acquire_rollout_migration_dependency_lock(
            home.path(),
            &[thread_id, physical_root_id],
        )
        .unwrap()
        .is_none(),
        "canceling the caller must not release publication's reservations"
    );
    let replacement = ancestors[0].with_extension("replacement");
    fs::write(&replacement, fs::read(&ancestors[0]).unwrap()).unwrap();
    fs::rename(&replacement, &ancestors[0]).unwrap();
    pause.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(guard) = codex_rollout::try_acquire_rollout_migration_dependency_lock(
                home.path(),
                &[thread_id, physical_root_id],
            )
            .unwrap()
            {
                drop(guard);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("publication releases reservations after cleanup");
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(rows, 0);
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await
    );
}

#[cfg(target_os = "linux")]
fn make_first_ancestor_plain(ancestors: &mut [std::path::PathBuf]) {
    let compressed = ancestors[0].clone();
    let plain = codex_rollout::plain_rollout_path(&compressed);
    let bytes = zstd::decode_all(fs::read(&compressed).unwrap().as_slice()).unwrap();
    fs::write(&plain, bytes).unwrap();
    fs::remove_file(compressed).unwrap();
    ancestors[0] = plain;
}

#[cfg(target_os = "linux")]
fn rewrite_first_ancestor_in_place(path: &std::path::Path) {
    use std::os::unix::fs::MetadataExt;

    let before = fs::metadata(path).unwrap();
    let contents = fs::read_to_string(path).unwrap();
    let changed = contents.replace("turn-0", "turn-x");
    assert_ne!(changed, contents);
    assert_eq!(changed.len(), contents.len());
    fs::write(path, changed).unwrap();
    let after = fs::metadata(path).unwrap();
    assert_eq!(
        (before.dev(), before.ino(), before.len()),
        (after.dev(), after.ino(), after.len())
    );
    assert_ne!(
        (before.ctime(), before.ctime_nsec()),
        (after.ctime(), after.ctime_nsec()),
        "the filesystem must expose the in-place rewrite"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn independent_store_revalidates_a_published_scan_during_late_same_inode_write() {
    let (home, store, thread_id, physical_root_id, _root, mut ancestors, _) =
        compressed_fork_fixture(4).await;
    make_first_ancestor_plain(&mut ancestors);
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(thread_id);
    let task_store = store.clone();
    let publishing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    let row_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(row_count, 1, "the observer must see the published row");
    let observer = reopen_history_store(home.path()).await;
    observer.start_automatic_rollout_migration();
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let before = observer.list_turns(params.clone()).await.unwrap();
    assert!(turn_ids(&before).contains(&"turn-0"));
    rewrite_first_ancestor_in_place(&ancestors[0]);
    let changed = observer.list_turns(params.clone()).await.unwrap();
    assert!(turn_ids(&changed).contains(&"turn-x"));
    assert!(!turn_ids(&changed).contains(&"turn-0"));
    pause.release.notify_one();
    publishing.await.unwrap().unwrap();
    let after = observer.list_turns(params).await.unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&changed).unwrap()
    );
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(rows, 1, "cleanup must retain the observer's newer scan");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn independent_store_rejects_journal_added_after_scan_save() {
    let (home, store, thread_id, physical_root_id, _root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(thread_id);
    let task_store = store.clone();
    let publishing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    let row_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(row_count, 1);
    let owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join(format!("{owner}.pending")),
        b"invalid journal",
    )
    .unwrap();
    let observer = reopen_history_store(home.path()).await;
    observer.start_automatic_rollout_migration();
    assert!(
        observer
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .is_err(),
        "the independent reader must not use the persisted scan"
    );
    pause.release.notify_one();
    assert!(publishing.await.unwrap().is_err());
    let row_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(row_count, 0, "the publisher must remove the exact scan");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn corrupt_ancestor_journal_blocks_turns_and_items_without_publishing_scan() {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let owner = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let directory = home.path().join("rollout-migrations");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join(format!("{owner}.pending")),
        b"invalid journal",
    )
    .unwrap();
    store.start_automatic_rollout_migration();
    assert!(
        store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .is_err()
    );
    assert!(
        store
            .list_items(item_params(thread_id, None, None, 5, SortDirection::Desc))
            .await
            .is_err()
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root
        )
        .await
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn scan_publisher_death_subprocess() {
    let Ok(home) = std::env::var("FRODEX_TEST_KILLED_SCAN_HOME") else {
        return;
    };
    let id =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_KILLED_SCAN_THREAD").unwrap()).unwrap();
    let store = reopen_history_store(std::path::Path::new(&home)).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(id);
    let task_store = store.clone();
    let _publishing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    println!("FRODEX_SCAN_PUBLISHER_SAVED");
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn independent_store_rejects_stale_scan_after_publisher_process_death() {
    use std::process::Stdio;
    use tokio::io::AsyncBufReadExt;

    let (home, store, thread_id, physical_root_id, _root, mut ancestors, _) =
        compressed_fork_fixture(4).await;
    make_first_ancestor_plain(&mut ancestors);
    drop(store);
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "local::thread_history::read::tests::scan_publisher_death_subprocess",
            "--nocapture",
        ])
        .env("FRODEX_TEST_KILLED_SCAN_HOME", home.path())
        .env("FRODEX_TEST_KILLED_SCAN_THREAD", thread_id.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let marker = async move {
        let mut lines = tokio::io::BufReader::new(stdout).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("FRODEX_SCAN_PUBLISHER_SAVED") {
                return true;
            }
        }
        false
    };
    assert!(
        tokio::time::timeout(Duration::from_secs(30), marker)
            .await
            .expect("publisher must signal after persistent save")
    );
    rewrite_first_ancestor_in_place(&ancestors[0]);
    child.kill().await.unwrap();
    assert!(!child.wait().await.unwrap().success());

    let observer = reopen_history_store(home.path()).await;
    observer.start_automatic_rollout_migration();
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(history_db(&observer).await)
    .await
    .unwrap();
    assert_eq!(rows, 1, "the killed publisher left a persisted scan");
    let page = observer
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-x"));
    assert!(!turn_ids(&page).contains(&"turn-0"));
}

#[cfg(unix)]
#[tokio::test]
async fn scan_save_reports_only_committed_inserts_and_keeps_the_previous_row() {
    let (home, store, id, _, _) = persistent_source_scan_fixture(4).await;
    let params = turn_params(
        id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let expected = store.list_turns(params.clone()).await.unwrap();
    let slot = store.uncertified_item_scans.lock().await[&id].clone();
    let scan = slot.lock().await.clone().unwrap();
    let save = || uncertified_items::save(&store, id, id, scan.clone());
    assert_eq!(save().await, "committed");
    let pool = history_db(&store).await;
    let row = || {
        sqlx::query_as::<_, (i64, Vec<u8>, Vec<u8>)>(
            "SELECT rowid, scan, sha256 FROM frodex_source_scan_cache WHERE root_id = ?",
        )
        .bind(id.to_string())
        .fetch_one(pool)
    };
    let original = row().await.unwrap();
    for (statement, drop_trigger, outcome) in [
        (
            "CREATE TRIGGER ignore_scan BEFORE INSERT ON frodex_source_scan_cache \
             BEGIN SELECT RAISE(IGNORE); END",
            "DROP TRIGGER ignore_scan",
            "not_inserted",
        ),
        (
            "CREATE TRIGGER reject_scan BEFORE INSERT ON frodex_source_scan_cache \
             BEGIN SELECT RAISE(ABORT, 'private error detail'); END",
            "DROP TRIGGER reject_scan",
            "write_error",
        ),
    ] {
        sqlx::query(statement).execute(pool).await.unwrap();
        assert_eq!(save().await, outcome);
        assert_eq!(row().await.unwrap(), original);
        sqlx::query(drop_trigger).execute(pool).await.unwrap();
    }
    // SQLite may reject a competing writer immediately. Pause after the insert
    // instead so this exercises the deadline, not SQLite's lock policy.
    let _pause = uncertified_items::inject_before_commit_pause(id);
    assert_eq!(save().await, "write_timeout");
    assert_eq!(
        uncertified_items::save(&store, id, ThreadId::new(), scan.clone()).await,
        "no_checkpoint"
    );
    assert_eq!(row().await.unwrap(), original);
    drop(store);
    let reopened = reopen_history_store(home.path()).await;
    let actual = reopened.list_turns(params).await.unwrap();
    assert_eq!(
        serde_json::to_value(actual).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn timed_out_scan_save_leaves_readable_history_and_rebuilds_after_restart() {
    let (home, store, thread_id, physical_root_id, _root, _ancestors, _) =
        compressed_fork_fixture(4).await;
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let expected = store.list_turns(params.clone()).await.unwrap();
    store.uncertified_item_scans.lock().await.clear();
    let pool = history_db(&store).await;
    sqlx::query("DELETE FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?")
        .bind(thread_id.to_string())
        .bind(physical_root_id.to_string())
        .execute(pool)
        .await
        .unwrap();
    let writer = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    store.start_automatic_rollout_migration();
    tokio::time::timeout(
        Duration::from_secs(30),
        store.prepare_paginated_resume_history(thread_id),
    )
    .await
    .expect("best-effort save must not wait indefinitely")
    .unwrap();
    writer.rollback().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(rows, 0, "a timed-out save must not commit later");
    drop(store);
    let restarted = reopen_history_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    let actual = restarted.list_turns(params).await.unwrap();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn scan_save_timeout_before_commit_does_not_publish_a_row() {
    let (home, store, thread_id, physical_root_id, _root, _, _) = compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_before_commit_pause(thread_id);
    let task_store = store.clone();
    let preparing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .expect("the scan insertion must reach the pre-commit pause");
    tokio::time::timeout(Duration::from_secs(30), preparing)
        .await
        .expect("the save timeout must release the request")
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let pool = history_db(&store).await;
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'frodex_source_scan_cache')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    if exists != 0 {
        let rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
        )
        .bind(thread_id.to_string())
        .bind(physical_root_id.to_string())
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(rows, 0, "the canceled transaction must not commit later");
    }
    drop(store);
    let restarted = reopen_history_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    let page = restarted
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-0"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn timed_out_stale_scan_cleanup_errors_and_observer_revalidates() {
    let (home, store, thread_id, physical_root_id, _root, mut ancestors, _) =
        compressed_fork_fixture(4).await;
    make_first_ancestor_plain(&mut ancestors);
    store.start_automatic_rollout_migration();
    let pause = uncertified_items::inject_native_postsave_pause(thread_id);
    let task_store = store.clone();
    let publishing =
        tokio::spawn(async move { task_store.prepare_paginated_resume_history(thread_id).await });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .unwrap();
    let pool = history_db(&store).await;
    let published: Vec<u8> = sqlx::query_scalar(
        "SELECT scan FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(pool)
    .await
    .expect("the candidate scan was published before the writer reservation");
    let mut writer = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    rewrite_first_ancestor_in_place(&ancestors[0]);
    pause.release.notify_one();
    let error = tokio::time::timeout(Duration::from_secs(30), publishing)
        .await
        .expect("timed-out cleanup must finish")
        .unwrap()
        .expect_err("unconfirmed cache cleanup must fail closed");
    assert!(
        error
            .to_string()
            .contains("failed to remove a stale prepared history scan")
    );
    let still_published: Vec<u8> = sqlx::query_scalar(
        "SELECT scan FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(&mut *writer)
    .await
    .expect("timed-out cleanup must not delete the reserved row");
    assert_eq!(still_published, published);
    writer.rollback().await.unwrap();
    let rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
    )
    .bind(thread_id.to_string())
    .bind(physical_root_id.to_string())
    .fetch_one(pool)
    .await
    .unwrap();
    eprintln!("persisted scan rows after timed-out cleanup: {rows}");
    let observer = reopen_history_store(home.path()).await;
    observer.start_automatic_rollout_migration();
    let page = observer
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(turn_ids(&page).contains(&"turn-x"));
    assert!(!turn_ids(&page).contains(&"turn-0"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn first_fork_scan_does_not_replace_projection_readiness() {
    let (_home, store, thread_id, physical_root_id, root, _ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let projection = history_db(&store).await;
    sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?",
    )
    .bind(physical_root_id.to_string())
    .execute(projection)
    .await
    .unwrap();
    assert!(
        !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await
    );
    sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?",
    )
    .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
    .bind(physical_root_id.to_string())
    .execute(projection)
    .await
    .unwrap();
    assert!(
        crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn first_fork_scan_does_not_publish_with_a_missing_source() {
    let (_home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    fs::remove_file(&ancestors[0]).unwrap();
    store.start_automatic_rollout_migration();
    assert!(
        !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn first_fork_scan_rejects_an_inherited_leading_reference() {
    for ordinal in [None, Some(10)] {
        let (_home, store, thread_id, physical_root_id, root, ancestors, ancestor_id) =
            compressed_fork_fixture(4).await;
        let ancestor = ancestors.last().unwrap();
        let decoded = zstd::decode_all(fs::read(ancestor).unwrap().as_slice()).unwrap();
        let contents = String::from_utf8(decoded).unwrap();
        let (head, rest) = contents.split_once('\n').unwrap();
        let reference = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal,
            item: RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(ancestor_id),
                rollout_path: ancestors[0].clone(),
                thread_id: Some(ancestor_id),
                rollout_timestamp: None,
                segment_id: None,
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
        };
        let changed = format!(
            "{head}\n{}\n{rest}",
            serde_json::to_string(&reference).unwrap()
        );
        fs::write(ancestor, zstd::encode_all(changed.as_bytes(), 0).unwrap()).unwrap();

        let root_contents = fs::read_to_string(&root).unwrap();
        let (head, rest) = root_contents.split_once('\n').unwrap();
        let mut head: serde_json::Value = serde_json::from_str(head).unwrap();
        head["payload"]["history_base"]["end_byte_offset"] = serde_json::json!(changed.len());
        fs::write(
            &root,
            format!("{}\n{rest}", serde_json::to_string(&head).unwrap()),
        )
        .unwrap();
        sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
            .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
            .bind(physical_root_id.to_string())
            .execute(history_db(&store).await)
            .await
            .unwrap();
        store.start_automatic_rollout_migration();
        assert!(
            !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id)
                .await,
            "an inherited reference with ordinal {ordinal:?} must not publish a native scan"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_enabled_metadata_read_reuses_persisted_compressed_fork_scan() {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    let (home, thread_id, physical_root_id, root, ancestors, ancestor_id, expected_turns) =
        std::thread::spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (home, store, thread_id, physical_root_id, root, ancestors, ancestor_id) =
                    compressed_fork_fixture(348).await;
                let params = turn_params(
                    thread_id,
                    None,
                    5,
                    SortDirection::Desc,
                    StoredTurnItemsView::NotLoaded,
                );
                let first = store.list_turns(params).await.unwrap();
                assert_eq!(
                    turn_ids(&first),
                    ["local", "turn-347", "turn-346", "turn-345", "turn-344"]
                );
                let rows: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM frodex_source_scan_cache WHERE thread_id = ? AND root_id = ?",
                )
                .bind(thread_id.to_string())
                .bind(physical_root_id.to_string())
                .fetch_one(history_db(&store).await)
                .await
                .unwrap();
                assert_eq!(rows, 1);
                let expected_turns = turn_ids(&first)
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                drop(store);
                (home, thread_id, physical_root_id, root, ancestors, ancestor_id, expected_turns)
            })
        })
        .join()
        .unwrap();

    let store = reopen_history_store(home.path()).await;
    store.start_automatic_rollout_migration();
    // SAFETY: The new descriptor is owned by `watch` and each path is NUL-terminated.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0);
    let mut watch = unsafe { fs::File::from_raw_fd(fd) };
    for path in &ancestors {
        let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert!(
            unsafe { libc::inotify_add_watch(watch.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) }
                >= 0
        );
    }
    let mut events = [0_u8; 65536];
    let before_validation = watch.read(&mut events);
    assert!(
        matches!(&before_validation, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "fixture produced ancestor opens before persisted-scan validation: {before_validation:?}"
    );
    assert!(
        super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await,
        "the persisted scan must validate after restart"
    );
    let after_validation = watch.read(&mut events);
    assert!(
        matches!(&after_validation, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "validating the persisted scan reopened compressed ancestors: {after_validation:?}"
    );
    drop(store);
    let child = std::process::Command::new("timeout")
        .args(["--kill-after=5s", "60"])
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "local::thread_history::read::tests::migration_enabled_metadata_read_subprocess",
            "--nocapture",
        ])
        .env("FRODEX_TEST_COLD_HOME", home.path())
        .env("FRODEX_TEST_COLD_THREAD", thread_id.to_string())
        .env("FRODEX_TEST_COLD_ANCESTOR", ancestor_id.to_string())
        .env("FRODEX_TEST_FORCE_MIGRATION_CHECK", "1")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "restart child failed: stdout={} stderr={}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(String::from_utf8_lossy(&child.stdout).contains("running 1 test"));
    let after_restart = watch.read(&mut events);
    assert!(
        matches!(&after_restart, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "migration-enabled metadata read reopened compressed ancestors: {after_restart:?}"
    );
    let store = reopen_history_store(home.path()).await;
    store.start_automatic_rollout_migration();
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let restarted = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(
        turn_ids(&restarted),
        expected_turns
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    );
    fs::remove_file(&ancestors[0]).unwrap();
    assert!(store.list_turns(params).await.is_err());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_enabled_metadata_read_without_persisted_compressed_fork_scan() {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    let (home, thread_id, ancestors, ancestor_id) = std::thread::spawn(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (home, store, thread_id, _, _, ancestors, ancestor_id) =
                compressed_fork_fixture(348).await;
            let tables: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'frodex_source_scan_cache'",
            )
                .fetch_one(history_db(&store).await)
                .await
                .unwrap();
            if tables != 0 {
                let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM frodex_source_scan_cache")
                    .fetch_one(history_db(&store).await)
                    .await
                    .unwrap();
                assert_eq!(rows, 0);
            }
            drop(store);
            (home, thread_id, ancestors, ancestor_id)
        })
    })
    .join()
    .unwrap();

    // SAFETY: The new descriptor is owned by `watch` and each path is NUL-terminated.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0);
    let mut watch = unsafe { fs::File::from_raw_fd(fd) };
    for path in &ancestors {
        let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert!(
            unsafe { libc::inotify_add_watch(watch.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) }
                >= 0
        );
    }
    let mut events = [0_u8; 65536];
    let before_read = watch.read(&mut events);
    assert!(
        matches!(&before_read, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "fixture produced ancestor opens before first metadata read: {before_read:?}"
    );
    let child = std::process::Command::new("timeout")
        .args(["--kill-after=5s", "60"])
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "local::thread_history::read::tests::migration_enabled_metadata_read_subprocess",
            "--nocapture",
        ])
        .env("FRODEX_TEST_COLD_HOME", home.path())
        .env("FRODEX_TEST_COLD_THREAD", thread_id.to_string())
        .env("FRODEX_TEST_COLD_ANCESTOR", ancestor_id.to_string())
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "first-read child failed: stdout={} stderr={}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(String::from_utf8_lossy(&child.stdout).contains("running 1 test"));
    let after_read = watch.read(&mut events);
    assert!(
        matches!(&after_read, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "first migration-enabled metadata read reopened compressed ancestors: {after_read:?}"
    );
    drop(watch);
    let store = reopen_history_store(home.path()).await;
    store.start_automatic_rollout_migration();
    let mut cursor = None;
    let mut actual = Vec::new();
    loop {
        let page = store
            .list_turns(turn_params(
                thread_id,
                cursor,
                100,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .unwrap();
        actual.extend(turn_ids(&page).into_iter().map(str::to_owned));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    let mut expected = vec!["local".to_string()];
    expected.extend((0..348).rev().map(|index| format!("turn-{index}")));
    assert_eq!(actual, expected);
    fs::remove_file(&ancestors[0]).unwrap();
    assert!(
        store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .is_err()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_enabled_metadata_read_subprocess() {
    use crate::ThreadStore;

    let Ok(home) = std::env::var("FRODEX_TEST_COLD_HOME") else {
        return;
    };
    let thread_id =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_COLD_THREAD").unwrap()).unwrap();
    let ancestor_id =
        ThreadId::from_string(&std::env::var("FRODEX_TEST_COLD_ANCESTOR").unwrap()).unwrap();
    let store = reopen_history_store(std::path::Path::new(&home)).await;
    store.start_automatic_rollout_migration();
    if std::env::var_os("FRODEX_TEST_FORCE_MIGRATION_CHECK").is_some() {
        store
            .await_automatic_rollout_migration(thread_id)
            .await
            .unwrap();
    }
    let metadata = store
        .read_thread(crate::ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await
        .unwrap();
    assert_eq!(metadata.forked_from_id, Some(ancestor_id));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_enabled_fork_pages_keep_split_turns_cutoffs_and_cursors() {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    let parent_id = codex_rollout::read_session_meta_line(&ancestors[0])
        .await
        .unwrap()
        .meta
        .id;
    let mut parent = zstd::decode_all(fs::read(&ancestors[0]).unwrap().as_slice()).unwrap();
    for (ordinal, item_id) in [(3, "after-ordinal"), (2, "after-byte")] {
        let line = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(ordinal),
            item: timeline_user_item(parent_id, "turn-0", item_id, "excluded"),
        };
        parent.extend(serde_json::to_vec(&line).unwrap());
        parent.push(b'\n');
    }
    fs::write(
        &ancestors[0],
        zstd::encode_all(parent.as_slice(), 0).unwrap(),
    )
    .unwrap();

    let contents = fs::read_to_string(&root).unwrap();
    let mut lines = contents
        .lines()
        .map(|line| codex_rollout::parse_rollout_line_bytes(line.as_bytes()).unwrap())
        .collect::<Vec<_>>();
    let base = match &lines[0].item {
        RolloutItem::SessionMeta(meta) => meta.meta.history_base.unwrap().end_ordinal_exclusive,
        _ => panic!("fixture starts with session metadata"),
    };
    for line in &mut lines {
        match &mut line.item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } => {
                event.turn_id = "turn-2".to_string();
            }
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => {
                event.turn_id = "turn-2".to_string();
            }
            _ => {}
        }
    }
    let mut root_bytes = Vec::new();
    for line in lines {
        root_bytes.extend(serde_json::to_vec(&line).unwrap());
        root_bytes.push(b'\n');
    }
    fs::write(&root, root_bytes).unwrap();
    append_timeline_record(
        &root,
        base + 3,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "later".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root,
        base + 4,
        timeline_user_item(thread_id, "later", "later-item", "later"),
    );
    let updated = sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ?, next_rollout_ordinal = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(i64::try_from(base + 5).unwrap())
        .bind(physical_root_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    store.start_automatic_rollout_migration();

    let first = store
        .list_turns(turn_params(
            thread_id,
            None,
            1,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&first), ["later"]);
    let (_, _, root_scan) = uncertified_items::indexed_sources_with_root(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let (root_only, _) = reduce_aggregate_sources(root_scan.turns).unwrap();
    let mut root_order = root_only
        .iter()
        .map(|(id, turn)| (id.as_str(), turn.ordinal))
        .collect::<Vec<_>>();
    root_order.sort_by_key(|(_, ordinal)| std::cmp::Reverse(*ordinal));
    assert_eq!(
        root_order.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        ["later", "turn-2"]
    );
    let canonical = store
        .list_turns(turn_params(
            thread_id,
            None,
            2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&canonical), ["later", "turn-3"]);
    let cursor = first.next_cursor.clone().unwrap();
    let second = store
        .list_turns(turn_params(
            thread_id,
            Some(cursor.clone()),
            1,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&second), ["turn-3"]);
    let third = store
        .list_turns(turn_params(
            thread_id,
            second.next_cursor,
            1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&third), ["turn-2"]);
    assert_eq!(third.turns[0].items[0].item_id, "item-2");

    let batch = store
        .try_source_backed_full_turn_items(thread_id, &["turn-2".to_string()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        batch["turn-2"]
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["item-2", "local-item"]
    );
    let partial = store
        .list_items(item_params(
            thread_id,
            Some("turn-2"),
            None,
            1,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&partial), ["item-2"]);
    let continued = store
        .list_items(item_params(
            thread_id,
            Some("turn-2"),
            partial.next_cursor,
            1,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&continued), ["local-item"]);
    let inherited = store
        .list_items(item_params(
            thread_id,
            Some("turn-0"),
            None,
            10,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&inherited), ["item-0"]);

    drop(store);
    let restarted = reopen_history_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    let second_after_restart = restarted
        .list_turns(turn_params(
            thread_id,
            Some(cursor),
            1,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&second_after_restart), ["turn-3"]);
    fs::remove_file(&ancestors[2]).unwrap();
    assert!(
        restarted
            .list_items(item_params(
                thread_id,
                Some("turn-2"),
                None,
                10,
                SortDirection::Asc,
            ))
            .await
            .is_err()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_revalidates_root_projection_selection_and_journal() {
    use crate::ThreadStore;

    for change in [
        "root",
        "projection",
        "selection",
        "logical journal",
        "physical journal",
    ] {
        let (home, store, thread_id, physical_root_id, root, _, _) =
            compressed_fork_fixture(4).await;
        store.start_automatic_rollout_migration();
        let params = crate::ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        };
        assert!(
            crate::local::rollout_migration::try_read_paginated_fork_metadata(&store, &params)
                .await
                .is_some(),
            "eligible fixture for {change}"
        );
        let barrier =
            crate::local::rollout_migration::pause_paginated_fork_metadata_read(&store, thread_id)
                .await;
        let reading_store = store.clone();
        let reading_params = params.clone();
        let read = tokio::spawn(async move {
            crate::local::rollout_migration::try_read_paginated_fork_metadata(
                &reading_store,
                &reading_params,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(10), barrier.wait())
            .await
            .expect("metadata read reached its validation pause");
        for id in [thread_id, physical_root_id] {
            assert!(
                codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[id])
                    .unwrap()
                    .is_none(),
                "metadata read must reserve {id}"
            );
        }
        assert!(
            codex_rollout::try_acquire_rollout_maintenance_job_lock(home.path())
                .unwrap()
                .is_none(),
            "metadata read must exclude an exclusive migration"
        );
        let unrelated = codex_rollout::try_acquire_rollout_migration_dependency_lock(
            home.path(),
            &[ThreadId::new()],
        )
        .unwrap()
        .expect("an unrelated dependency can use the other migration slot");
        drop(unrelated);
        match change {
            "root" => {
                let replacement = root.with_extension("replacement");
                fs::write(&replacement, fs::read(&root).unwrap()).unwrap();
                fs::rename(replacement, &root).unwrap();
            }
            "projection" => {
                sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 WHERE thread_id = ?")
                    .bind(physical_root_id.to_string())
                    .execute(history_db(&store).await)
                    .await
                    .unwrap();
            }
            "selection" => {
                let next =
                    codex_rollout::rollout_path_with_rollout_id(&root, ThreadId::new()).unwrap();
                fs::copy(&root, &next).unwrap();
                select_rollout_path(&store, thread_id, next).await;
            }
            "logical journal" | "physical journal" => {
                let directory = home.path().join("rollout-migrations");
                fs::create_dir_all(&directory).unwrap();
                let journal_id = if change == "logical journal" {
                    thread_id
                } else {
                    physical_root_id
                };
                fs::write(
                    directory.join(format!("{journal_id}.pending")),
                    b"invalid journal",
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        barrier.wait().await;
        assert!(
            read.await.unwrap().is_none(),
            "must fall back after {change}"
        );
        if change == "logical journal" {
            let result = tokio::time::timeout(Duration::from_secs(30), store.read_thread(params))
                .await
                .expect("pending-journal recovery completes");
            assert!(result.is_err(), "a corrupt journal must not be bypassed");
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_falls_back_for_busy_migration_dependency() {
    let (home, store, thread_id, physical_root_id, root, ancestors, _) =
        compressed_fork_fixture(4).await;
    store.start_automatic_rollout_migration();
    let params = crate::ReadThreadParams {
        thread_id,
        include_archived: true,
        include_history: false,
    };
    for id in [thread_id, physical_root_id] {
        let guard =
            codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[id])
                .unwrap()
                .unwrap();
        assert!(
            crate::local::rollout_migration::try_read_paginated_fork_metadata(&store, &params)
                .await
                .is_none(),
            "busy migration dependency {id} must use the normal path"
        );
        assert!(
            !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id)
                .await,
            "busy migration dependency {id} must prevent source-scan preparation"
        );
        drop(guard);
        let directory = home.path().join("rollout-migrations");
        fs::create_dir_all(&directory).unwrap();
        let journal = directory.join(format!("{id}.pending"));
        fs::write(&journal, b"invalid journal").unwrap();
        assert!(
            crate::local::rollout_migration::try_read_paginated_fork_metadata(&store, &params)
                .await
                .is_none(),
            "pre-existing journal {id} must use the normal path"
        );
        assert!(
            !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id)
                .await,
            "journal {id} must prevent source-scan preparation"
        );
        fs::remove_file(journal).unwrap();
    }
    let ancestor_id = codex_rollout::rollout_id_from_path(
        codex_rollout::plain_rollout_path(&ancestors[0]).as_path(),
    )
    .unwrap();
    let guard =
        codex_rollout::try_acquire_rollout_migration_dependency_lock(home.path(), &[ancestor_id])
            .unwrap()
            .unwrap();
    assert!(
        !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await,
        "a scan must not be published without all physical dependencies"
    );
    drop(guard);
    let journal = home
        .path()
        .join("rollout-migrations")
        .join(format!("{ancestor_id}.pending"));
    fs::write(&journal, b"invalid journal").unwrap();
    assert!(
        !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            physical_root_id,
            &root,
        )
        .await
    );
    fs::remove_file(journal).unwrap();
    assert!(
        crate::local::rollout_migration::try_read_paginated_fork_metadata(&store, &params)
            .await
            .is_some()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_rejects_leading_reference() {
    for ordinal in [None, Some(1)] {
        let (_home, store, thread_id, physical_root_id, root, ancestors, ancestor_id) =
            compressed_fork_fixture(4).await;
        let contents = fs::read_to_string(&root).unwrap();
        let (head, rest) = contents.split_once('\n').unwrap();
        let reference = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal,
            item: RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(ancestor_id),
                rollout_path: ancestors[0].clone(),
                thread_id: Some(ancestor_id),
                rollout_timestamp: None,
                segment_id: None,
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
        };
        fs::write(
            &root,
            format!(
                "{head}\n{}\n{rest}",
                serde_json::to_string(&reference).unwrap()
            ),
        )
        .unwrap();
        sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(physical_root_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
        store.start_automatic_rollout_migration();
        assert!(
            crate::local::rollout_migration::try_read_paginated_fork_metadata(
                &store,
                &crate::ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                },
            )
            .await
            .is_none(),
            "a leading reference with ordinal {ordinal:?} must use automatic migration"
        );
        assert!(
            !crate::local::rollout_migration::can_prepare_native_fork_history(&store, thread_id)
                .await,
            "a leading reference with ordinal {ordinal:?} must not publish a source scan"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_validates_large_compacted_head() {
    let (_home, store, thread_id, physical_root_id, root, _, _) = compressed_fork_fixture(4).await;
    let contents = fs::read_to_string(&root).unwrap();
    let (head, rest) = contents.split_once('\n').unwrap();
    let compacted = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(1),
        item: RolloutItem::Compacted(Box::new(CompactedItem {
            message: "x".repeat(3_260_000),
            replacement_history: None,
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: None,
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
    };
    fs::write(
        &root,
        format!(
            "{head}\n{}\n{rest}",
            serde_json::to_string(&compacted).unwrap()
        ),
    )
    .unwrap();
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(physical_root_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    store.start_automatic_rollout_migration();
    let start = std::time::Instant::now();
    assert!(
        crate::local::rollout_migration::try_read_paginated_fork_metadata(
            &store,
            &crate::ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            },
        )
        .await
        .is_some()
    );
    eprintln!("3.26 MB compacted metadata read: {:?}", start.elapsed());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_falls_back_for_oversized_metadata_record() {
    let (_home, store, thread_id, physical_root_id, root, _, _) = compressed_fork_fixture(4).await;
    let contents = fs::read_to_string(&root).unwrap();
    let (head, rest) = contents.split_once('\n').unwrap();
    let mut metadata: serde_json::Value = serde_json::from_str(head).unwrap();
    metadata["payload"]["originator"] = serde_json::json!("x".repeat(70_000));
    fs::write(
        &root,
        format!("{}\n{rest}", serde_json::to_string(&metadata).unwrap()),
    )
    .unwrap();
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(physical_root_id.to_string())
        .execute(history_db(&store).await)
        .await
        .unwrap();
    store.start_automatic_rollout_migration();
    assert!(
        crate::local::rollout_migration::try_read_paginated_fork_metadata(
            &store,
            &crate::ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            },
        )
        .await
        .is_none(),
        "an oversized metadata record must use the normal migration path"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_fork_read_rejects_unsupported_root_provenance() {
    for (field, value) in [
        ("attached_thread", serde_json::json!(true)),
        ("subagent_history_start_ordinal", serde_json::json!(1)),
        ("forked_from_id", serde_json::Value::Null),
        ("history_base", serde_json::Value::Null),
    ] {
        let (_home, store, thread_id, physical_root_id, root, _, _) =
            compressed_fork_fixture(4).await;
        let contents = fs::read_to_string(&root).unwrap();
        let (head, rest) = contents.split_once('\n').unwrap();
        let mut metadata: serde_json::Value = serde_json::from_str(head).unwrap();
        metadata["payload"][field] = value;
        fs::write(
            &root,
            format!("{}\n{rest}", serde_json::to_string(&metadata).unwrap()),
        )
        .unwrap();
        sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
            .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
            .bind(physical_root_id.to_string())
            .execute(history_db(&store).await)
            .await
            .unwrap();
        store.start_automatic_rollout_migration();
        assert!(
            crate::local::rollout_migration::try_read_paginated_fork_metadata(
                &store,
                &crate::ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                },
            )
            .await
            .is_none(),
            "unsupported {field} must use automatic migration"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cached_native_lineage_rejects_concurrent_ancestor_replacement() {
    let (_home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(4).await;
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let before = store.list_turns(params.clone()).await.unwrap();
    assert!(
        super::super::has_current_cached_native_lineage(&store, thread_id, thread_id, &root).await
    );
    let pause = uncertified_items::inject_index_pause(thread_id);
    let concurrent_store = store.clone();
    let concurrent_root = root.clone();
    let check = tokio::spawn(async move {
        super::super::has_current_cached_native_lineage(
            &concurrent_store,
            thread_id,
            thread_id,
            &concurrent_root,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("cached lineage reaches the validation pause");
    let replacement = ancestors[0].with_extension("replacement");
    fs::write(&replacement, fs::read(&ancestors[0]).unwrap()).unwrap();
    fs::rename(&replacement, &ancestors[0]).unwrap();
    pause.release.notify_one();
    assert!(!check.await.unwrap());
    let after = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&after), turn_ids(&before));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cached_native_lineage_rechecks_selection_and_both_root_cutoffs() {
    let (_home, store, thread_id, root, _ancestors) = persistent_source_scan_fixture(4).await;
    store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert!(
        super::super::has_current_cached_native_lineage(&store, thread_id, thread_id, &root).await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(&store, thread_id, ThreadId::new(), &root)
            .await
    );
    assert!(
        !super::super::has_current_cached_native_lineage(
            &store,
            thread_id,
            thread_id,
            &root.with_extension("other"),
        )
        .await
    );
    let original = fs::read_to_string(&root).unwrap();
    for field in ["end_ordinal_exclusive", "end_byte_offset"] {
        let mut lines = original.lines();
        let mut meta: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
        let cutoff = &mut meta["payload"]["history_base"][field];
        *cutoff = serde_json::Value::from(cutoff.as_u64().unwrap() + 1);
        let mut changed = serde_json::to_string(&meta).unwrap();
        for line in lines {
            changed.push('\n');
            changed.push_str(line);
        }
        changed.push('\n');
        fs::write(&root, changed).unwrap();
        assert!(
            !super::super::has_current_cached_native_lineage(&store, thread_id, thread_id, &root)
                .await,
            "changed {field} must invalidate the cached predecessor boundary"
        );
        fs::write(&root, &original).unwrap();
        assert!(
            super::super::has_current_cached_native_lineage(&store, thread_id, thread_id, &root)
                .await
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn persisted_source_scan_rejects_replaced_ancestor() {
    use std::io::Read;

    let (home, store, thread_id, _root, ancestors) = persistent_source_scan_fixture(4).await;
    let params = turn_params(
        thread_id,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let first = store.list_turns(params.clone()).await.unwrap();
    assert!(turn_ids(&first).contains(&"turn-0"));
    drop(store);
    let changed = fs::read_to_string(&ancestors[0])
        .unwrap()
        .replace("turn-0", "turn-x");
    let replacement = ancestors[0].with_extension("replacement");
    fs::write(&replacement, changed).unwrap();
    fs::rename(replacement, &ancestors[0]).unwrap();
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let store = reopen_history_store(home.path()).await;
    let page = store.list_turns(params).await.unwrap();
    assert!(turn_ids(&page).contains(&"turn-x"));
    assert!(!turn_ids(&page).contains(&"turn-0"));
    let mut events = [0_u8; 256];
    assert!(
        watch.read(&mut events).unwrap() > 0,
        "replacement requires a source scan"
    );
}

#[tokio::test]
async fn persisted_source_scan_is_removed_with_its_projection_row() {
    let (_home, store, thread_id, _root, _ancestors) = persistent_source_scan_fixture(2).await;
    store
        .list_turns(turn_params(
            thread_id,
            None,
            2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    let db = history_db(&store).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM frodex_source_scan_cache")
            .fetch_one(db)
            .await
            .unwrap(),
        1
    );
    sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(db)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM frodex_source_scan_cache")
            .fetch_one(db)
            .await
            .unwrap(),
        0
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn invalid_persisted_source_scan_falls_back_to_sources() {
    use std::io::Read;

    for corrupt in ["version", "digest", "payload"] {
        let (home, store, thread_id, _root, ancestors) = persistent_source_scan_fixture(2).await;
        let params = turn_params(
            thread_id,
            None,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        );
        let expected = store.list_turns(params.clone()).await.unwrap();
        if corrupt == "payload" {
            use sha2::Digest;
            let bytes = b"{}";
            let digest = sha2::Sha256::digest(bytes).to_vec();
            sqlx::query("UPDATE frodex_source_scan_cache SET scan = ?, sha256 = ?")
                .bind(bytes.as_slice())
                .bind(digest)
                .execute(history_db(&store).await)
                .await
                .unwrap();
        } else {
            let statement = if corrupt == "version" {
                "UPDATE frodex_source_scan_cache SET version = 999"
            } else {
                "UPDATE frodex_source_scan_cache SET sha256 = X'00'"
            };
            sqlx::query(statement)
                .execute(history_db(&store).await)
                .await
                .unwrap();
        }
        drop(store);
        let mut watch = watch_history_file_opens(&ancestors[0]);
        let store = reopen_history_store(home.path()).await;
        let actual = store.list_turns(params).await.unwrap();
        assert_eq!(turn_ids(&actual), turn_ids(&expected));
        let mut events = [0_u8; 256];
        assert!(
            watch.read(&mut events).unwrap() > 0,
            "{corrupt} requires a scan"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn persisted_source_scan_rejects_root_rotation() {
    use std::io::Read;

    let (home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(2).await;
    let params = turn_params(
        thread_id,
        None,
        4,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    store.list_turns(params.clone()).await.unwrap();
    drop(store);
    let prior_rollout_id = ThreadId::new();
    let prior = selected_rollout_path(home.path(), thread_id, prior_rollout_id);
    fs::rename(&root, &prior).unwrap();
    let base = history_position(&prior, prior_rollout_id, 9);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        10,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "new-root".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let store = reopen_history_store(home.path()).await;
    let page = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&page), ["new-root", "local", "turn-1", "turn-0"]);
    let mut events = [0_u8; 256];
    assert!(
        watch.read(&mut events).unwrap() > 0,
        "rotation requires a new scan"
    );
}

#[tokio::test]
async fn persisted_source_scan_does_not_hide_ancestor_truncation() {
    let (home, store, thread_id, _root, ancestors) = persistent_source_scan_fixture(2).await;
    let params = turn_params(
        thread_id,
        None,
        3,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    store.list_turns(params.clone()).await.unwrap();
    drop(store);
    fs::OpenOptions::new()
        .write(true)
        .open(&ancestors[0])
        .unwrap()
        .set_len(0)
        .unwrap();
    let store = reopen_history_store(home.path()).await;
    assert!(store.list_turns(params).await.is_err());
}

#[tokio::test]
async fn persisted_source_scan_reads_current_root_after_rewrite() {
    let (home, store, thread_id, root, _ancestors) = persistent_source_scan_fixture(2).await;
    let params = turn_params(
        thread_id,
        None,
        3,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let before = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(turn_ids(&before)[0], "local");
    drop(store);
    let before = fs::read_to_string(&root).unwrap();
    let after = before.replace("local", "newer");
    assert_eq!(before.len(), after.len());
    fs::write(&root, after).unwrap();
    let store = reopen_history_store(home.path()).await;
    let page = store.list_turns(params).await.unwrap();
    assert_eq!(turn_ids(&page), ["newer", "turn-1", "turn-0"]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn repeated_cursorless_turn_pages_reuse_scan_until_rotation() {
    use std::io::Read;

    let (home, store, thread_id, root, ancestors) = persistent_source_scan_fixture(348).await;
    let params = turn_params(
        thread_id,
        None,
        7,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let bootstrap_start = std::time::Instant::now();
    let first = store.list_turns(params.clone()).await.unwrap();
    let bootstrap = bootstrap_start.elapsed();
    assert_eq!(
        turn_ids(&first),
        [
            "local", "turn-347", "turn-346", "turn-345", "turn-344", "turn-343", "turn-342"
        ]
    );
    let expected = serde_json::to_value(&first).unwrap();
    let mut events = [0_u8; 256];
    assert!(watch.read(&mut events).unwrap() > 0);
    let mut next_ordinal = 348 * 3 + 3;
    let mut latencies = Vec::new();
    for request in 0..507 {
        if request % 20 == 0 {
            let RolloutItem::EventMsg { event: event, .. } =
                timeline_user_item(thread_id, "local", &format!("appended-{request}"), "new")
            else {
                unreachable!();
            };
            append_with_leaf_proof(&store, thread_id, &root, next_ordinal, event).await;
            next_ordinal += 1;
        }
        let start = std::time::Instant::now();
        let page = store.list_turns(params.clone()).await.unwrap();
        latencies.push(start.elapsed());
        assert_eq!(serde_json::to_value(&page).unwrap(), expected);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM frodex_source_scan_cache")
            .fetch_one(history_db(&store).await)
            .await
            .unwrap(),
        1,
        "participating root appends must retain the persisted predecessor scan"
    );
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "root appends must not cause predecessor content opens"
    );
    latencies.sort_unstable();
    let median = latencies[latencies.len() / 2];

    let prior_rollout_id = ThreadId::new();
    let prior = selected_rollout_path(home.path(), thread_id, prior_rollout_id);
    fs::rename(&root, &prior).unwrap();
    let base = history_position(&prior, prior_rollout_id, next_ordinal);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        next_ordinal + 1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "new-root".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let rotation_start = std::time::Instant::now();
    let rotated = store.list_turns(params).await.unwrap();
    let rotation = rotation_start.elapsed();
    assert_eq!(turn_ids(&rotated)[..2], ["new-root", "local"]);
    assert!(
        watch.read(&mut events).unwrap() > 0,
        "rotation currently invalidates the complete predecessor scan"
    );
    eprintln!(
        "348 synthetic predecessors: first bootstrap={bootstrap:?}, 507 cursorless descending \
         turn pages with 26 root appends median={median:?}, first page after rotation={rotation:?}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn rotated_source_index_extends_once_for_concurrent_readers() {
    use std::io::Read;

    let (home, store, thread_id, old_root, ancestors) = persistent_source_scan_fixture(8).await;
    let (_, original) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    append_timeline_record(
        &old_root,
        27,
        timeline_user_item(thread_id, "local", "old-late", "late"),
    );
    let old_base = history_position(&old_root, thread_id, 28);
    let compressed = old_root.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::stream::encode_all(fs::read(&old_root).unwrap().as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(&old_root).unwrap();

    let middle_id = ThreadId::new();
    let middle = selected_rollout_path(home.path(), thread_id, middle_id);
    write_rollout(&middle, thread_id, Some(old_base));
    append_timeline_record(
        &middle,
        29,
        timeline_user_item(thread_id, "local", "middle", "split"),
    );
    let middle_base = history_position(&middle, middle_id, 30);
    append_timeline_record(
        &middle,
        30,
        timeline_user_item(thread_id, "local", "excluded", "after cutoff"),
    );
    let new_id = ThreadId::new();
    let new_root = selected_rollout_path(home.path(), thread_id, new_id);
    write_rollout(&new_root, thread_id, Some(middle_base));
    append_timeline_record(
        &new_root,
        31,
        timeline_user_item(thread_id, "local", "new-root", "split"),
    );
    select_rollout_path(&store, thread_id, new_root).await;

    let mut watch = watch_history_file_opens(&ancestors[0]);
    let mut readers = Vec::new();
    for _ in 0..8 {
        let reader = store.clone();
        readers.push(tokio::spawn(async move {
            uncertified_items::indexed_sources(&reader, thread_id)
                .await
                .unwrap()
                .unwrap()
                .1
        }));
    }
    let mut scans = Vec::new();
    for reader in readers {
        scans.push(reader.await.unwrap());
    }
    assert!(!std::sync::Arc::ptr_eq(&original, &scans[0]));
    assert!(
        scans
            .iter()
            .all(|scan| std::sync::Arc::ptr_eq(scan, &scans[0]))
    );
    let mut events = [0; 1024];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "rotation must not reopen the already indexed ancestor"
    );
    let local = store
        .list_items(item_params(
            thread_id,
            Some("local"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(
        item_ids(&local),
        ["new-root", "middle", "old-late", "local-item"]
    );
    let inherited = store
        .list_items(item_params(
            thread_id,
            Some("turn-0"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&inherited), ["item-0"]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn rotated_source_index_rebuilds_for_changed_ancestor_or_cutoff() {
    use std::io::Read;

    for change in ["rewrite", "replacement", "collision", "cutoff"] {
        let (home, store, thread_id, old_root, ancestors) = persistent_source_scan_fixture(4).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        if change == "cutoff" {
            let original = fs::read_to_string(&old_root).unwrap();
            let (head, tail) = original.split_once('\n').unwrap();
            let mut head = codex_rollout::parse_rollout_line_bytes(head.as_bytes()).unwrap();
            let last = &ancestors[3];
            let cutoff =
                history_position(last, codex_rollout::rollout_id_from_path(last).unwrap(), 11);
            let RolloutItem::SessionMeta(meta) = &mut head.item else {
                panic!("expected session metadata");
            };
            meta.meta.history_base = Some(cutoff);
            fs::write(
                &old_root,
                format!("{}\n{tail}", serde_json::to_string(&head).unwrap()),
            )
            .unwrap();
        } else {
            let original = fs::read_to_string(&ancestors[0]).unwrap();
            let changed = original.replace("item-0", "item-x");
            assert_eq!(original.len(), changed.len());
            match change {
                "rewrite" => fs::write(&ancestors[0], changed).unwrap(),
                "replacement" => {
                    let replacement = home.path().join("replacement");
                    fs::write(&replacement, changed).unwrap();
                    fs::rename(replacement, &ancestors[0]).unwrap();
                }
                "collision" => {
                    let collision = home
                        .path()
                        .join("sessions")
                        .join(ancestors[0].file_name().unwrap());
                    fs::write(collision, changed).unwrap();
                }
                _ => unreachable!(),
            }
        }
        let base = history_position(&old_root, thread_id, 15);
        let new_id = ThreadId::new();
        let new_root = selected_rollout_path(home.path(), thread_id, new_id);
        write_rollout(&new_root, thread_id, Some(base));
        select_rollout_path(&store, thread_id, new_root).await;
        let watched = if change == "collision" {
            home.path()
                .join("sessions")
                .join(ancestors[0].file_name().unwrap())
        } else {
            ancestors[0].clone()
        };
        let mut watch = watch_history_file_opens(&watched);
        let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let mut events = [0; 1024];
        assert!(
            watch.read(&mut events).is_ok(),
            "{change} must rebuild the old index"
        );
        if change == "cutoff" {
            assert!(!scan.anchors.iter().any(|anchor| anchor.item_id == "item-3"));
            assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
        } else {
            assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-x"));
            assert!(!scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn rotated_source_index_after_restart_falls_back_to_full_scan() {
    use std::io::Read;

    let (home, store, thread_id, old_root, ancestors) = persistent_source_scan_fixture(4).await;
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let base = history_position(&old_root, thread_id, 15);
    let new_id = ThreadId::new();
    let new_root = selected_rollout_path(home.path(), thread_id, new_id);
    write_rollout(&new_root, thread_id, Some(base));
    select_rollout_path(&store, thread_id, new_root).await;
    drop(store);
    let reopened = reopen_history_store(home.path()).await;
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let (_, scan) = uncertified_items::indexed_sources(&reopened, thread_id)
        .await
        .unwrap()
        .unwrap();
    let mut events = [0; 1024];
    assert!(watch.read(&mut events).is_ok());
    assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
    assert!(
        scan.anchors
            .iter()
            .any(|anchor| anchor.item_id == "local-item")
    );
}

fn set_source_segment_id(path: &std::path::Path, segment_id: Option<SegmentId>) {
    let original = fs::read_to_string(path).unwrap();
    let (head, tail) = original.split_once('\n').unwrap();
    let mut head = codex_rollout::parse_rollout_line_bytes(head.as_bytes()).unwrap();
    let RolloutItem::SessionMeta(meta) = &mut head.item else {
        panic!("expected session metadata");
    };
    meta.meta.segment_id = segment_id;
    fs::write(
        path,
        format!("{}\n{tail}", serde_json::to_string(&head).unwrap()),
    )
    .unwrap();
}

fn copy_same_path_rotation(
    home: &std::path::Path,
    root: &std::path::Path,
    thread_id: ThreadId,
    end_ordinal: u64,
    next_segment_id: Option<SegmentId>,
) -> (ThreadId, std::path::PathBuf) {
    let predecessor_id = ThreadId::new();
    let named = codex_rollout::history_rollout_path_with_rollout_id(root, predecessor_id).unwrap();
    let (year, month, day) = codex_rollout::rollout_date_parts(named.file_name().unwrap()).unwrap();
    let predecessor = home
        .join("sessions")
        .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        .join(year)
        .join(month)
        .join(day)
        .join(named.file_name().unwrap());
    fs::create_dir_all(predecessor.parent().unwrap()).unwrap();
    fs::copy(root, &predecessor).unwrap();
    let base = history_position(&predecessor, predecessor_id, end_ordinal);
    let staged = root.with_extension("staged");
    write_rollout(&staged, thread_id, Some(base));
    set_source_segment_id(&staged, next_segment_id);
    fs::rename(staged, root).unwrap();
    (predecessor_id, predecessor)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_rotation_extends_source_index_without_archived_projection() {
    use std::io::Read;

    let original_segment = SegmentId::new();
    let (home, store, thread_id, root, ancestors) =
        persistent_source_scan_fixture_with_segments(8, Some(original_segment), None).await;
    let (_, original) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    append_timeline_record(
        &root,
        27,
        timeline_user_item(thread_id, "local", "old-late", "late"),
    );
    let (_, after_append) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(std::sync::Arc::ptr_eq(&original, &after_append));

    let (first_id, _) =
        copy_same_path_rotation(home.path(), &root, thread_id, 28, Some(SegmentId::new()));
    append_timeline_record(
        &root,
        29,
        timeline_user_item(thread_id, "local", "middle", "split"),
    );
    let (second_id, _) =
        copy_same_path_rotation(home.path(), &root, thread_id, 30, Some(SegmentId::new()));
    append_timeline_record(
        &root,
        31,
        timeline_user_item(thread_id, "local", "new-root", "split"),
    );
    for archived in [first_id, second_id] {
        let count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
        )
        .bind(archived.to_string())
        .fetch_one(history_db(&store).await)
        .await
        .unwrap();
        assert_eq!(count, 0, "no archived projection checkpoint");
    }
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let mut readers = Vec::new();
    for _ in 0..8 {
        let reader = store.clone();
        readers.push(tokio::spawn(async move {
            uncertified_items::indexed_sources(&reader, thread_id)
                .await
                .unwrap()
                .unwrap()
                .1
        }));
    }
    let mut scans = Vec::new();
    for reader in readers {
        scans.push(reader.await.unwrap());
    }
    assert!(!std::sync::Arc::ptr_eq(&original, &scans[0]));
    assert!(
        scans
            .iter()
            .all(|scan| std::sync::Arc::ptr_eq(scan, &scans[0]))
    );
    let mut events = [0; 1024];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let local = store
        .list_items(item_params(
            thread_id,
            Some("local"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(
        item_ids(&local),
        ["new-root", "middle", "old-late", "local-item"]
    );
    let inherited = store
        .list_items(item_params(
            thread_id,
            Some("turn-0"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&inherited), ["item-0"]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_rotation_rebuilds_when_segment_identity_is_ambiguous() {
    use std::io::Read;

    for case in [
        "missing-former",
        "missing-current",
        "same-segment",
        "duplicate-ancestor",
        "duplicate-new",
    ] {
        let former = SegmentId::new();
        let (home, store, thread_id, root, ancestors) =
            persistent_source_scan_fixture_with_segments(
                4,
                (case != "missing-former").then_some(former),
                (case == "duplicate-ancestor").then_some(former),
            )
            .await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let current = match case {
            "missing-current" => None,
            "same-segment" => Some(former),
            _ => Some(SegmentId::new()),
        };
        copy_same_path_rotation(home.path(), &root, thread_id, 15, current);
        if case == "duplicate-new" {
            append_timeline_record(
                &root,
                16,
                timeline_user_item(thread_id, "local", "intermediate", "split"),
            );
            copy_same_path_rotation(home.path(), &root, thread_id, 17, current);
        }
        let mut watch = watch_history_file_opens(&ancestors[0]);
        let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let mut events = [0; 1024];
        assert!(watch.read(&mut events).is_ok(), "{case} must rebuild");
        assert!(
            scan.anchors
                .iter()
                .any(|anchor| anchor.item_id == "local-item")
        );
        assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_rotation_revalidates_replaced_or_truncated_copy() {
    use std::io::Read;

    for case in ["replacement", "truncation"] {
        let original_segment = SegmentId::new();
        let (home, store, thread_id, root, ancestors) =
            persistent_source_scan_fixture_with_segments(4, Some(original_segment), None).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let (_, predecessor) =
            copy_same_path_rotation(home.path(), &root, thread_id, 15, Some(SegmentId::new()));
        let original = fs::read_to_string(&predecessor).unwrap();
        if case == "truncation" {
            fs::OpenOptions::new()
                .write(true)
                .open(&predecessor)
                .unwrap()
                .set_len(u64::try_from(original.len() - 1).unwrap())
                .unwrap();
            assert!(
                uncertified_items::indexed_sources(&store, thread_id)
                    .await
                    .is_err()
            );
            continue;
        }
        let changed = original.replace("local-item", "fresh-item");
        assert_eq!(original.len(), changed.len());
        let replacement = home.path().join("replacement");
        fs::write(&replacement, changed).unwrap();
        fs::rename(&replacement, &predecessor).unwrap();
        let mut watch = watch_history_file_opens(&ancestors[0]);
        let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            scan.anchors
                .iter()
                .any(|anchor| anchor.item_id == "fresh-item")
        );
        assert!(
            !scan
                .anchors
                .iter()
                .any(|anchor| anchor.item_id == "local-item")
        );
        let mut events = [0; 1024];
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );

        let changed = fs::read_to_string(&predecessor)
            .unwrap()
            .replace("fresh-item", "other-item");
        fs::write(&replacement, changed).unwrap();
        fs::rename(&replacement, &predecessor).unwrap();
        let (_, refreshed) = uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            watch.read(&mut events).is_ok(),
            "replaced indexed source requires a rebuild"
        );
        assert!(
            refreshed
                .anchors
                .iter()
                .any(|anchor| anchor.item_id == "other-item")
        );
        assert!(
            !refreshed
                .anchors
                .iter()
                .any(|anchor| anchor.item_id == "fresh-item")
        );
    }
}

#[tokio::test]
async fn same_path_rotation_revalidates_changes_during_extension() {
    for change in ["predecessor", "root"] {
        let (home, store, thread_id, root, _) =
            persistent_source_scan_fixture_with_segments(4, Some(SegmentId::new()), None).await;
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        let (_, predecessor) =
            copy_same_path_rotation(home.path(), &root, thread_id, 15, Some(SegmentId::new()));
        let first = uncertified_items::inject_index_pause(thread_id);
        let reader = store.clone();
        let request = tokio::spawn(async move {
            super::source_backed_items(
                &reader,
                &item_params(thread_id, Some("local"), None, 100, SortDirection::Desc),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(30), first.entered.notified())
            .await
            .expect("initial cached index validation");
        let final_validation = uncertified_items::inject_index_pause(thread_id);
        first.release.notify_one();
        tokio::time::timeout(Duration::from_secs(30), final_validation.entered.notified())
            .await
            .expect("extended index validation");
        if change == "predecessor" {
            let original = fs::read_to_string(&predecessor).unwrap();
            let changed = original.replace("local-item", "fresh-item");
            assert_eq!(original.len(), changed.len());
            let replacement = home.path().join("replacement");
            fs::write(&replacement, changed).unwrap();
            fs::rename(replacement, &predecessor).unwrap();
        } else {
            copy_same_path_rotation(home.path(), &root, thread_id, 16, Some(SegmentId::new()));
            append_timeline_record(
                &root,
                17,
                timeline_user_item(thread_id, "local", "new-root", "new"),
            );
        }
        final_validation.release.notify_one();
        match request.await.unwrap() {
            Err(ThreadStoreError::Conflict { .. }) => {}
            Ok(Some(page)) if change == "predecessor" => {
                assert_eq!(item_ids(&page), ["fresh-item"]);
            }
            Ok(Some(page)) => assert_eq!(item_ids(&page), ["new-root", "local-item"]),
            _ => panic!("{change} must return a current page or a conflict"),
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_rotation_respects_both_cutoff_coordinates() {
    use std::io::Read;

    let (home, store, thread_id, root, ancestors) =
        persistent_source_scan_fixture_with_segments(4, Some(SegmentId::new()), None).await;
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    append_timeline_record(
        &root,
        15,
        timeline_user_item(thread_id, "local", "excluded", "outside cutoff"),
    );
    copy_same_path_rotation(home.path(), &root, thread_id, 15, Some(SegmentId::new()));
    append_timeline_record(
        &root,
        16,
        timeline_user_item(thread_id, "local", "new-root", "new"),
    );
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !scan
            .anchors
            .iter()
            .any(|anchor| anchor.item_id == "excluded")
    );
    assert!(
        scan.anchors
            .iter()
            .any(|anchor| anchor.item_id == "local-item")
    );
    let mut events = [0; 1024];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let page = store
        .list_items(item_params(
            thread_id,
            Some("local"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["new-root", "local-item"]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_rotation_rebuilds_when_former_root_cutoff_changes() {
    use std::io::Read;

    let (home, store, thread_id, root, ancestors) =
        persistent_source_scan_fixture_with_segments(4, Some(SegmentId::new()), None).await;
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let original = fs::read_to_string(&root).unwrap();
    let (head, tail) = original.split_once('\n').unwrap();
    let mut head = codex_rollout::parse_rollout_line_bytes(head.as_bytes()).unwrap();
    let last = &ancestors[3];
    let cutoff = history_position(last, codex_rollout::rollout_id_from_path(last).unwrap(), 11);
    let RolloutItem::SessionMeta(meta) = &mut head.item else {
        panic!("expected session metadata");
    };
    meta.meta.history_base = Some(cutoff);
    fs::write(
        &root,
        format!("{}\n{tail}", serde_json::to_string(&head).unwrap()),
    )
    .unwrap();
    copy_same_path_rotation(home.path(), &root, thread_id, 15, Some(SegmentId::new()));
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let mut events = [0; 1024];
    assert!(
        watch.read(&mut events).is_ok(),
        "changed inherited cutoff requires a rebuild"
    );
    assert!(!scan.anchors.iter().any(|anchor| anchor.item_id == "item-3"));
    assert!(scan.anchors.iter().any(|anchor| anchor.item_id == "item-0"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn same_path_root_rewrite_does_not_masquerade_as_rotation() {
    use std::io::Read;

    let (_home, store, thread_id, root, ancestors) =
        persistent_source_scan_fixture_with_segments(4, Some(SegmentId::new()), None).await;
    let (_, original) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let meta = codex_rollout::read_session_meta_line_exact(&root)
        .await
        .unwrap();
    let staged = root.with_extension("staged");
    write_rollout(&staged, thread_id, meta.meta.history_base);
    set_source_segment_id(&staged, Some(SegmentId::new()));
    append_timeline_record(
        &staged,
        13,
        timeline_user_item(thread_id, "local", "rewritten", "new"),
    );
    fs::rename(staged, &root).unwrap();
    let mut watch = watch_history_file_opens(&ancestors[0]);
    let (graph, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!std::sync::Arc::ptr_eq(&original, &scan));
    let mut events = [0; 1024];
    assert!(
        watch.read(&mut events).is_ok(),
        "rewrite requires a full scan"
    );
    let root_scan = uncertified_items::scan_root_index(&graph, None)
        .await
        .unwrap()
        .unwrap();
    assert!(
        root_scan
            .anchors
            .iter()
            .any(|anchor| anchor.item_id == "rewritten")
    );
    assert!(
        !root_scan
            .anchors
            .iter()
            .any(|anchor| anchor.item_id == "local-item")
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn warm_source_pages_do_not_enumerate_unrelated_rollouts() {
    use std::io::Read;

    let (home, store, thread_id, _root, _cursor) = source_item_race_fixture().await;
    let unrelated = home.path().join("sessions/unrelated");
    fs::create_dir_all(&unrelated).unwrap();
    for _ in 0..512 {
        let id = ThreadId::new();
        fs::write(
            unrelated.join(format!("rollout-2025-01-03T12-00-00-{id}.jsonl.zst")),
            b"",
        )
        .unwrap();
    }
    let (_, initial_scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();

    let mut watch = watch_history_file_opens(&unrelated);
    for _ in 0..2 {
        let (turn_cursor, item_cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
        assert!(turn_cursor.is_some());
        assert!(item_cursor.is_some());
        let turns = store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .unwrap();
        assert_eq!(turn_ids(&turns), ["turn"]);
        let items = store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                None,
                5,
                SortDirection::Desc,
            ))
            .await
            .unwrap();
        assert_eq!(item_ids(&items), ["existing"]);
    }
    let mut events = [0; 1024];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "unchanged source reads must not open the unrelated directory"
    );

    let id = ThreadId::new();
    fs::write(
        unrelated.join(format!("rollout-2025-01-03T12-00-00-{id}.jsonl.zst")),
        b"",
    )
    .unwrap();
    while watch.read(&mut events).is_ok() {}
    let (_, refreshed_scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(std::sync::Arc::ptr_eq(&initial_scan, &refreshed_scan));
    assert!(
        watch.read(&mut events).is_ok(),
        "changed directory is reindexed"
    );
    uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "the refreshed filename snapshot is reused"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cached_source_selection_rechecks_collisions_and_file_replacement() {
    let (home, store, thread_id, _root, _cursor) = source_item_race_fixture().await;
    let (graph, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let ancestor = graph.lineage.segments()[0].rollout_path();
    let collision = home
        .path()
        .join("sessions")
        .join(ancestor.file_name().unwrap());

    // The index visits files in sessions before files in its child directories.
    fs::copy(ancestor, &collision).unwrap();
    assert!(
        uncertified_items::discover_cached(&store, thread_id, &scan)
            .await
            .unwrap()
            .is_none()
    );
    fs::remove_file(&collision).unwrap();
    assert!(
        uncertified_items::discover_cached(&store, thread_id, &scan)
            .await
            .unwrap()
            .is_some()
    );

    let replacement = home.path().join("replacement");
    fs::copy(ancestor, &replacement).unwrap();
    fs::rename(&replacement, ancestor).unwrap();
    assert!(
        uncertified_items::discover_cached(&store, thread_id, &scan)
            .await
            .unwrap()
            .is_none()
    );
    fs::remove_file(ancestor).unwrap();
    assert!(
        uncertified_items::discover_cached(&store, thread_id, &scan)
            .await
            .unwrap()
            .is_none()
    );
}

async fn paused_source_item_request(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    cursor: String,
) -> (
    std::sync::Arc<SourceItemPause>,
    tokio::task::JoinHandle<ThreadStoreResult<ItemPage>>,
) {
    let pause = inject_source_item_pause(thread_id);
    let store = store.clone();
    let request = tokio::spawn(async move {
        store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                Some(cursor),
                100,
                SortDirection::Desc,
            ))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("item request reached final source revalidation");
    (pause, request)
}

#[tokio::test]
async fn source_item_page_survives_append_after_snapshot() {
    let (_home, store, thread_id, root, cursor) = source_item_race_fixture().await;
    let (pause, request) = paused_source_item_request(&store, thread_id, cursor).await;
    append_timeline_record(
        &root,
        10,
        timeline_user_item(thread_id, "turn", "later", "new"),
    );
    pause.release.notify_one();
    let page = request
        .await
        .unwrap()
        .expect("append-only change preserves captured page");
    assert_eq!(item_ids(&page), ["existing"]);
    assert!(page.next_cursor.is_none());
    let fresh = store
        .list_items(item_params(
            thread_id,
            Some("turn"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .expect("fresh request observes appended item");
    assert_eq!(item_ids(&fresh), ["later", "existing"]);
}

#[tokio::test]
async fn source_index_survives_append_during_revalidation() {
    let (_home, store, thread_id, root, _cursor) = source_item_race_fixture().await;
    store.uncertified_item_scans.lock().await.clear();
    let pause = uncertified_items::inject_index_pause(thread_id);
    let indexing_store = store.clone();
    let request = tokio::spawn(async move {
        uncertified_items::indexed_sources(&indexing_store, thread_id).await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("indexing reached source revalidation");
    append_timeline_record(
        &root,
        10,
        timeline_user_item(thread_id, "turn", "later", "new"),
    );
    pause.release.notify_one();
    let (graph, scan) = request
        .await
        .unwrap()
        .expect("append does not invalidate the predecessor index")
        .expect("rotated history sources");
    let root_scan = uncertified_items::scan_root_index(&graph, None)
        .await
        .unwrap()
        .expect("root snapshot");
    let events = uncertified_items::scan_selected_items(
        &graph,
        &scan,
        ["turn".to_string()].into_iter().collect(),
        uncertified_items::ItemPayloads::All.into(),
        0..=u64::MAX,
        root_scan.root_snapshot.as_ref(),
    )
    .await
    .unwrap()
    .expect("selected items");
    let (_, items) = reduce_aggregate_sources(events).unwrap();
    let items = items.get(&(thread_id, "turn".to_string())).unwrap();
    assert!(items.contains_key("existing"));
    assert!(items.contains_key("later"));
}

#[cfg(unix)]
#[tokio::test]
async fn source_index_rechecks_paths_after_unrelated_directory_changes() {
    let (home, store, thread_id, _root, _cursor) = source_item_race_fixture().await;
    let sessions = home.path().join("sessions");
    let archive = home.path().join("archived_sessions");
    fs::create_dir_all(&archive).unwrap();
    let (graph, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();

    for (new_entry, expect_current) in [
        (sessions.join("unrelated-file"), true),
        (
            archive.join(
                graph.lineage.segments()[0]
                    .rollout_path()
                    .file_name()
                    .unwrap(),
            ),
            true,
        ),
        (
            sessions.join(
                graph.lineage.segments()[0]
                    .rollout_path()
                    .file_name()
                    .unwrap(),
            ),
            false,
        ),
    ] {
        let pause = uncertified_items::inject_index_pause(thread_id);
        let store = store.clone();
        let scan = scan.clone();
        let request = tokio::spawn(async move {
            uncertified_items::discover_cached(&store, thread_id, &scan).await
        });
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .expect("indexing reached source revalidation");
        fs::copy(graph.lineage.segments()[0].rollout_path(), &new_entry).unwrap();
        pause.release.notify_one();
        assert_eq!(request.await.unwrap().unwrap().is_some(), expect_current);
        fs::remove_file(new_entry).unwrap();
    }
}

#[tokio::test]
async fn source_index_reuses_ancestors_after_root_validation_fails() {
    let (_home, store, thread_id, root, _cursor) = source_item_race_fixture().await;
    store.uncertified_item_scans.lock().await.clear();
    let original = fs::read(&root).unwrap();
    let pause = uncertified_items::inject_index_pause(thread_id);
    let indexing_store = store.clone();
    let request = tokio::spawn(async move {
        uncertified_items::indexed_sources(&indexing_store, thread_id).await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("indexing reached source revalidation");
    fs::write(&root, b"").unwrap();
    pause.release.notify_one();
    assert!(request.await.unwrap().is_err());
    let slot = store
        .uncertified_item_scans
        .lock()
        .await
        .get(&thread_id)
        .cloned()
        .expect("index slot");
    let cached = slot.lock().await.clone().expect("cached ancestor scan");
    fs::write(&root, original).unwrap();
    let (_, reused) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .expect("restored root");
    assert!(std::sync::Arc::ptr_eq(&cached, &reused));
}

async fn large_source_item_race_fixture() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    String,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout_with_end(&predecessor, thread_id, None, 6);
    append_timeline_record(
        &predecessor,
        6,
        timeline_user_item(thread_id, "turn", "inherited", "ancestor"),
    );
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 7)),
    );
    let mut metadata = codex_rollout::RolloutRecorder::load_rollout_lines(&root)
        .await
        .unwrap()
        .0
        .remove(0);
    let RolloutItem::SessionMeta(meta) = &mut metadata.item else {
        panic!("expected session metadata");
    };
    meta.meta.originator = "x".repeat(12_000);
    fs::write(
        &root,
        format!("{}\n", serde_json::to_string(&metadata).unwrap()),
    )
    .unwrap();
    append_timeline_record(
        &root,
        8,
        RolloutItem::Compacted(Box::new(CompactedItem {
            message: "x".repeat(872_000),
            replacement_history: None,
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: None,
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
    );
    append_timeline_record(
        &root,
        9,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    for index in 0..7_u64 {
        append_timeline_record(
            &root,
            10 + index,
            timeline_user_item(thread_id, "turn", &format!("root-{index}"), "old"),
        );
    }
    append_timeline_record(
        &root,
        17,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    append_timeline_record(
        &root,
        18,
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "y".repeat(2_375_000),
            ..Default::default()
        })),
    );
    let size = fs::metadata(&root).unwrap().len();
    assert!((3_200_000..3_400_000).contains(&size));
    let (_, cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    (home, store, thread_id, root, cursor.unwrap())
}

fn append_verification_event(root: &std::path::Path, ordinal: u64) {
    append_timeline_record(
        root,
        ordinal,
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "neutral".to_string(),
            ..Default::default()
        })),
    );
}

#[tokio::test]
async fn source_page_refreshes_root_appended_before_scan() {
    let (_home, store, thread_id, root, _) = large_source_item_race_fixture().await;
    let pause = uncertified_items::inject_root_scan_pause(thread_id);
    let reading_store = store.clone();
    let request = tokio::spawn(async move {
        reading_store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                None,
                100,
                SortDirection::Desc,
            ))
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .expect("root scan reached pause");
    append_timeline_record(
        &root,
        19,
        timeline_user_item(thread_id, "turn", "late", "new"),
    );
    pause.release.notify_one();
    let page = request.await.unwrap().expect("root append is retried");
    assert_eq!(
        item_ids(&page),
        [
            "late",
            "root-6",
            "root-5",
            "root-4",
            "root-3",
            "root-2",
            "root-1",
            "root-0",
            "inherited"
        ]
    );
}

#[tokio::test]
async fn five_cold_item_pages_survive_two_appends_during_index_validation() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout_with_end(&predecessor, thread_id, None, 6);
    append_timeline_record(
        &predecessor,
        6,
        timeline_user_item(thread_id, "turn", "inherited", "old"),
    );
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 7)),
    );
    append_timeline_record(
        &root,
        8,
        timeline_user_item(thread_id, "turn", "root-a", "a"),
    );
    append_timeline_record(
        &root,
        9,
        timeline_user_item(thread_id, "turn", "root-b", "b"),
    );
    let pause = uncertified_items::inject_index_pause(thread_id);
    let mut requests = Vec::new();
    for _ in 0..5 {
        let store = store.clone();
        requests.push(tokio::spawn(async move {
            store
                .list_items(item_params(
                    thread_id,
                    Some("turn"),
                    None,
                    1,
                    SortDirection::Desc,
                ))
                .await
        }));
    }
    tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
        .await
        .expect("cold index validation reached pause");
    append_verification_event(&root, 10);
    append_verification_event(&root, 11);
    pause.release.notify_one();
    let mut expected = None;
    for request in requests {
        let page = request.await.unwrap().expect("concurrent page succeeds");
        assert_eq!(item_ids(&page), ["root-b"]);
        assert!(page.next_cursor.is_some());
        let actual = serde_json::to_value(page).unwrap();
        if let Some(expected) = &expected {
            assert_eq!(&actual, expected);
        } else {
            expected = Some(actual);
        }
    }
}

#[tokio::test]
async fn empty_active_root_turn_preserves_late_split_and_sqlite_items() {
    for case in ["late", "split", "sqlite"] {
        let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
        let predecessor_id = ThreadId::new();
        let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
        write_rollout_with_end(&predecessor, thread_id, None, 6);
        let started = || {
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: "turn".to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            }))
        };
        if case == "split" {
            append_timeline_record(&predecessor, 6, started());
        } else {
            append_verification_event(&predecessor, 6);
        }
        let physical_root_id = ThreadId::new();
        let root = selected_rollout_path(home.path(), thread_id, physical_root_id);
        write_rollout(
            &root,
            thread_id,
            Some(history_position(&predecessor, predecessor_id, 7)),
        );
        select_rollout_path(&store, thread_id, root.clone()).await;
        append_timeline_record(&root, 8, started());
        if case == "sqlite" {
            insert_item(history_db(&store).await, thread_id, "turn", "sqlite", 9).await;
        }
        let params = item_params(thread_id, Some("turn"), None, 100, SortDirection::Desc);
        let result = super::source_backed_items(&store, &params).await.unwrap();
        if case == "late" {
            let page = result.expect("empty active turn is source-backed");
            assert!(page.items.is_empty());
            assert!(page.next_cursor.is_none());
            assert!(page.backwards_cursor.is_none());
            append_timeline_record(
                &root,
                9,
                timeline_user_item(thread_id, "turn", "late", "new"),
            );
            let page = super::source_backed_items(&store, &params)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(item_ids(&page), ["late"]);
        } else {
            assert!(
                result.is_none(),
                "{case} must retain the compatibility reader"
            );
        }
    }
}

#[tokio::test]
async fn empty_active_turn_linearizes_at_sqlite_query() {
    for case in ["sqlite", "source"] {
        let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
        let predecessor_id = ThreadId::new();
        let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
        write_rollout_with_end(&predecessor, thread_id, None, 6);
        append_verification_event(&predecessor, 6);
        let physical_root_id = ThreadId::new();
        let root = selected_rollout_path(home.path(), thread_id, physical_root_id);
        write_rollout(
            &root,
            thread_id,
            Some(history_position(&predecessor, predecessor_id, 7)),
        );
        select_rollout_path(&store, thread_id, root.clone()).await;
        append_timeline_record(
            &root,
            8,
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: "turn".to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            })),
        );
        let pause = inject_source_item_pause(thread_id);
        let reader = store.clone();
        let params = item_params(thread_id, Some("turn"), None, 100, SortDirection::Desc);
        let reading_params = params.clone();
        let request =
            tokio::spawn(async move { super::source_backed_items(&reader, &reading_params).await });
        tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
            .await
            .expect("empty page reached post-query validation");
        if case == "sqlite" {
            insert_item(history_db(&store).await, thread_id, "turn", "sqlite", 9).await;
        } else {
            append_timeline_record(
                &root,
                9,
                timeline_user_item(thread_id, "turn", "late", "new"),
            );
        }
        pause.release.notify_one();
        let result = request.await.unwrap();
        if case == "sqlite" {
            assert!(result.unwrap().unwrap().items.is_empty());
            assert!(
                super::source_backed_items(&store, &params)
                    .await
                    .unwrap()
                    .is_none()
            );
        } else {
            assert!(matches!(result, Err(ThreadStoreError::Conflict { .. })));
            let page = super::source_backed_items(&store, &params)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(item_ids(&page), ["late"]);
        }
    }
}

#[tokio::test]
async fn empty_active_turn_old_cursor_excludes_late_item_and_fresh_cursor_includes_it() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout_with_end(&predecessor, thread_id, None, 6);
    append_timeline_record(
        &predecessor,
        6,
        timeline_user_item(thread_id, "older", "older-item", "old"),
    );
    let root_id = ThreadId::new();
    let root = selected_rollout_path(home.path(), thread_id, root_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 7)),
    );
    select_rollout_path(&store, thread_id, root.clone()).await;
    append_timeline_record(
        &root,
        8,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let (_, old_cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    let old_cursor = old_cursor.expect("predecessor item provides a cursor");
    let old_params = item_params(
        thread_id,
        Some("turn"),
        Some(old_cursor),
        100,
        SortDirection::Desc,
    );
    let empty = store.list_items(old_params.clone()).await.unwrap();
    assert!(empty.items.is_empty());
    append_timeline_record(
        &root,
        9,
        timeline_user_item(thread_id, "turn", "late", "new"),
    );
    assert!(store.list_items(old_params).await.unwrap().items.is_empty());
    let (_, fresh_cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    let fresh_cursor = fresh_cursor.expect("new item provides a cursor");
    let fresh = store
        .list_items(item_params(
            thread_id,
            Some("turn"),
            Some(fresh_cursor),
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&fresh), ["late"]);
}

#[tokio::test]
async fn cold_index_retries_when_root_grows_during_all_identity_attempts() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout_with_end(&predecessor, thread_id, None, 6);
    append_timeline_record(
        &predecessor,
        6,
        timeline_user_item(thread_id, "turn", "inherited", "old"),
    );
    let root = rollout_path(home.path(), thread_id);
    write_rollout(
        &root,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 7)),
    );
    append_timeline_record(
        &root,
        8,
        timeline_user_item(thread_id, "turn", "root", "new"),
    );
    let pause = uncertified_items::inject_root_identity_pauses(thread_id, 4);
    let reader = store.clone();
    let request = tokio::spawn(async move {
        reader
            .list_items(item_params(
                thread_id,
                Some("turn"),
                None,
                100,
                SortDirection::Desc,
            ))
            .await
    });
    for ordinal in 9..13 {
        tokio::time::timeout(Duration::from_secs(30), pause.entered.notified())
            .await
            .expect("root identity attempt paused");
        append_verification_event(&root, ordinal);
        pause.release.notify_one();
    }
    let page = request
        .await
        .unwrap()
        .expect("root growth retries cached discovery");
    assert_eq!(item_ids(&page), ["root", "inherited"]);
}

async fn paused_large_item_verification(
    point: uncertified_items::VerifyPausePoint,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    std::sync::Arc<uncertified_items::VerifyPause>,
    tokio::task::JoinHandle<ThreadStoreResult<ItemPage>>,
) {
    let (home, store, thread_id, root, cursor) = large_source_item_race_fixture().await;
    let (page_pause, request) = paused_source_item_request(&store, thread_id, cursor).await;
    append_verification_event(&root, 19);
    let verify_pause = uncertified_items::inject_verify_pause(&root, point);
    page_pause.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), verify_pause.entered.notified())
        .await
        .expect("final prefix verification reached the requested point");
    (home, store, thread_id, root, verify_pause, request)
}

async fn source_page_survives_eight_verification_appends(
    point: uncertified_items::VerifyPausePoint,
) {
    let (_home, store, thread_id, root, pause, request) =
        paused_large_item_verification(point).await;
    for index in 0..8_u64 {
        if index == 7 {
            append_timeline_record(
                &root,
                20 + index,
                timeline_user_item(thread_id, "turn", "late", "new"),
            );
        } else {
            append_verification_event(&root, 20 + index);
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    pause.release();
    let page = request
        .await
        .unwrap()
        .expect("append-only writes preserve the captured page");
    assert_eq!(
        item_ids(&page),
        [
            "root-6",
            "root-5",
            "root-4",
            "root-3",
            "root-2",
            "root-1",
            "root-0",
            "inherited",
        ]
    );
    assert!(page.next_cursor.is_none());
    let fresh = store
        .list_items(item_params(
            thread_id,
            Some("turn"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(
        item_ids(&fresh),
        [
            "late",
            "root-6",
            "root-5",
            "root-4",
            "root-3",
            "root-2",
            "root-1",
            "root-0",
            "inherited",
        ]
    );
}

#[tokio::test]
async fn source_page_survives_eight_appends_during_prefix_hash() {
    source_page_survives_eight_verification_appends(
        uncertified_items::VerifyPausePoint::AfterFirstChunk,
    )
    .await;
}

#[tokio::test]
async fn source_page_survives_eight_appends_after_prefix_hash() {
    source_page_survives_eight_verification_appends(uncertified_items::VerifyPausePoint::AfterHash)
        .await;
}

#[tokio::test]
async fn turn_page_survives_eight_appends_during_prefix_hash() {
    let (_home, store, thread_id, root, _) = large_source_item_race_fixture().await;
    let page_pause = inject_source_item_pause(thread_id);
    let reading_store = store.clone();
    let request = tokio::spawn(async move {
        reading_store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), page_pause.entered.notified())
        .await
        .expect("turn page reached final validation");
    append_verification_event(&root, 19);
    let verify_pause = uncertified_items::inject_verify_pause(
        &root,
        uncertified_items::VerifyPausePoint::AfterFirstChunk,
    );
    page_pause.release.notify_one();
    tokio::time::timeout(Duration::from_secs(30), verify_pause.entered.notified())
        .await
        .expect("turn page reached prefix hashing");
    for ordinal in 20..28 {
        append_verification_event(&root, ordinal);
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    verify_pause.release();
    let page = request
        .await
        .unwrap()
        .expect("append-only writes preserve the captured turn page");
    assert_eq!(page.turns.len(), 1);
    assert_eq!(page.turns[0].turn_id, "turn");
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn source_pages_with_live_120ms_writer() {
    source_pages_with_live_writer(120).await;
}

#[tokio::test]
async fn source_pages_with_live_12ms_writer() {
    source_pages_with_live_writer(12).await;
}

async fn source_pages_with_live_writer(interval_ms: u64) {
    let (_home, store, thread_id, root, cursor) = large_source_item_race_fixture().await;
    let (page_pause, request) = paused_source_item_request(&store, thread_id, cursor).await;
    let started = std::time::Instant::now();
    let (first_write, first_write_done) = tokio::sync::oneshot::channel();
    let writer = std::thread::spawn(move || {
        let mut first_write = Some(first_write);
        for index in 0..8_u64 {
            if index == 7 {
                append_timeline_record(
                    &root,
                    19 + index,
                    timeline_user_item(thread_id, "turn", "late", "new"),
                );
            } else {
                append_verification_event(&root, 19 + index);
            }
            eprintln!("live append {index}: {:?}", started.elapsed());
            if let Some(sender) = first_write.take() {
                sender.send(()).unwrap();
            }
            if index != 7 {
                std::thread::sleep(Duration::from_millis(interval_ms));
            }
        }
    });
    first_write_done.await.unwrap();
    tokio::time::sleep(Duration::from_millis(interval_ms / 2)).await;
    page_pause.release.notify_one();
    let mut errors = Vec::new();
    match request.await.unwrap() {
        Ok(page) => {
            let ids = item_ids(&page);
            if ids
                != [
                    "root-6",
                    "root-5",
                    "root-4",
                    "root-3",
                    "root-2",
                    "root-1",
                    "root-0",
                    "inherited",
                ]
            {
                errors.push(format!("captured item IDs: {ids:?}"));
            }
        }
        Err(error) => errors.push(format!("captured item page: {error:?}")),
    }
    eprintln!("captured page completed: {:?}", started.elapsed());
    let old_ids = [
        "root-6",
        "root-5",
        "root-4",
        "root-3",
        "root-2",
        "root-1",
        "root-0",
        "inherited",
    ];
    let new_ids = [
        "late",
        "root-6",
        "root-5",
        "root-4",
        "root-3",
        "root-2",
        "root-1",
        "root-0",
        "inherited",
    ];
    for index in 0..4 {
        let turns = store
            .list_turns(turn_params(
                thread_id,
                None,
                5,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await;
        eprintln!("turn page {index} completed: {:?}", started.elapsed());
        match turns {
            Ok(page) if turn_ids(&page) == ["turn"] => {}
            Ok(page) => errors.push(format!("turn page {index}: {:?}", turn_ids(&page))),
            Err(error) => errors.push(format!("turn page {index}: {error:?}")),
        }
        let items = store
            .list_items(item_params(
                thread_id,
                Some("turn"),
                None,
                100,
                SortDirection::Desc,
            ))
            .await;
        eprintln!("item page {index} completed: {:?}", started.elapsed());
        match items {
            Ok(page) => {
                let ids = item_ids(&page);
                if ids != old_ids && ids != new_ids {
                    errors.push(format!("item page {index}: {ids:?}"));
                }
            }
            Err(error) => errors.push(format!("item page {index}: {error:?}")),
        }
    }
    writer.join().unwrap();
    let fresh = store
        .list_items(item_params(
            thread_id,
            Some("turn"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&fresh), new_ids);
    assert!(errors.is_empty(), "live writer page failures: {errors:#?}");
}

#[tokio::test]
async fn source_page_rejects_destructive_changes_during_prefix_verification() {
    for change in ["truncate", "replace", "rewrite", "rewrite_and_append"] {
        let (_home, _store, _thread_id, root, pause, request) =
            paused_large_item_verification(uncertified_items::VerifyPausePoint::AfterFirstChunk)
                .await;
        let original = fs::read(&root).unwrap();
        match change {
            "truncate" => fs::OpenOptions::new()
                .write(true)
                .open(&root)
                .unwrap()
                .set_len(original.len() as u64 - 1)
                .unwrap(),
            "replace" => {
                let replacement = root.with_extension("replacement");
                fs::write(&replacement, &original).unwrap();
                fs::rename(replacement, &root).unwrap();
            }
            _ => {
                let offset = original
                    .windows(32)
                    .position(|window| window == [b'x'; 32])
                    .unwrap();
                assert!(offset < 64 * 1024);
                let mut file = fs::OpenOptions::new().write(true).open(&root).unwrap();
                file.seek(SeekFrom::Start(offset as u64)).unwrap();
                file.write_all(b"z").unwrap();
                assert_eq!(file.metadata().unwrap().len(), original.len() as u64);
                drop(file);
                if change == "rewrite_and_append" {
                    append_verification_event(&root, 20);
                }
            }
        }
        pause.release();
        assert!(
            request.await.unwrap().is_err(),
            "{change} must not return a captured stale page"
        );
    }
}

#[tokio::test]
async fn source_prefix_validation_reports_large_root_timing() {
    let (_home, store, thread_id, root, _) = large_source_item_race_fixture().await;
    let (graph, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let root_scan = uncertified_items::scan_root_index(&graph, None)
        .await
        .unwrap()
        .unwrap();
    for ordinal in 19..24 {
        append_verification_event(&root, ordinal);
        let started = std::time::Instant::now();
        assert!(
            uncertified_items::sources_still_current(
                &store,
                thread_id,
                &graph,
                &scan,
                root_scan.root_snapshot.as_ref(),
            )
            .await
            .unwrap()
        );
        eprintln!("source revalidation elapsed={:?}", started.elapsed());
    }
}

#[tokio::test]
async fn source_scan_rejects_invalid_compacted_payload_after_fast_head() {
    #[derive(serde::Serialize)]
    struct OrderedRecord {
        timestamp: &'static str,
        ordinal: u64,
        #[serde(rename = "type")]
        kind: &'static str,
        payload: serde_json::Value,
    }

    let (_home, store, thread_id, root, _) = source_item_race_fixture().await;
    let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&root)
        .await
        .unwrap()
        .0;
    for line in lines.iter_mut().skip(1) {
        line.ordinal = line.ordinal.map(|ordinal| ordinal + 1);
    }
    let compacted = CompactedItem {
        message: "x".repeat(70_000),
        replacement_history: None,
        retained_context: None,
        retained_context_replay: None,
        guardian_history: None,
        mcp_resource_origins: None,
        window_number: None,
        first_window_id: None,
        previous_window_id: None,
        window_id: None,
        compaction_response_id: None,
        latest_token_usage_record: None,
        resume_metadata: None,
        segment_state_checkpoint: None,
    };
    lines.insert(
        1,
        RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(7),
            item: RolloutItem::Compacted(Box::new(compacted.clone())),
        },
    );
    let serialize = |lines: &[RolloutLine]| {
        format!(
            "{}\n",
            lines
                .iter()
                .map(|line| serde_json::to_string(line).unwrap())
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    fs::write(&root, serialize(&lines)).unwrap();
    store.uncertified_item_scans.lock().await.clear();
    let (_, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    let cached_size = fs::metadata(&root).unwrap().len();
    let mut payload = serde_json::to_value(&compacted).unwrap();
    payload["message"] = serde_json::json!(1234567);
    let invalid = OrderedRecord {
        timestamp: "2026-07-16T00:00:00.000Z",
        ordinal: 7,
        kind: "compacted",
        payload,
    };
    let mut rewritten = vec![serde_json::to_string(&lines[0]).unwrap()];
    rewritten.push(serde_json::to_string(&invalid).unwrap());
    rewritten.extend(
        lines
            .iter()
            .skip(2)
            .map(|line| serde_json::to_string(line).unwrap()),
    );
    fs::write(&root, format!("{}\n", rewritten.join("\n"))).unwrap();
    assert!(
        super::super::uncertified_root_head::read_cached_compacted_head(&root, Some(cached_size))
            .await
            .unwrap()
            .is_some()
    );
    let graph = uncertified_items::discover_cached(&store, thread_id, &scan)
        .await
        .unwrap()
        .unwrap();
    assert!(
        uncertified_items::scan_root_index(&graph, None)
            .await
            .unwrap()
            .is_none()
    );
}

async fn compressed_compacted_predecessor_fixture() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    ThreadId,
    std::path::PathBuf,
    std::path::PathBuf,
    HistoryPosition,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, None);
    append_timeline_record(
        &predecessor,
        1,
        RolloutItem::Compacted(Box::new(CompactedItem {
            message: "x".repeat(2_000_000),
            replacement_history: None,
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: None,
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
    );
    append_timeline_record(
        &predecessor,
        2,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "ancestor".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &predecessor,
        3,
        timeline_user_item(thread_id, "ancestor", "shared", "original"),
    );
    let base = history_position(&predecessor, predecessor_id, 4);
    let compressed = predecessor.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(fs::read(&predecessor).unwrap().as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(&predecessor).unwrap();
    let root = rollout_path(home.path(), thread_id);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        5,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "root-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root,
        6,
        timeline_user_item(thread_id, "ancestor", "shared", "updated"),
    );
    append_timeline_record(
        &root,
        7,
        timeline_user_item(thread_id, "ancestor", "late", "late"),
    );
    (
        home,
        store,
        thread_id,
        predecessor_id,
        compressed,
        root,
        base,
    )
}

#[tokio::test]
async fn deferred_compressed_compacted_predecessor_preserves_late_items_and_cursors() {
    let (_home, store, thread_id, _id, predecessor, _root, _base) =
        compressed_compacted_predecessor_fixture().await;
    assert!(
        super::super::uncertified_root_head::read_deferred_compacted_head(&predecessor)
            .await
            .unwrap()
            .is_some()
    );
    let turns = store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&turns), ["root-turn", "ancestor"]);
    let first = store
        .list_items(item_params(
            thread_id,
            Some("ancestor"),
            None,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&first), ["late"]);
    let second = store
        .list_items(item_params(
            thread_id,
            Some("ancestor"),
            first.next_cursor,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&second), ["shared"]);
    let item = serde_json::to_value(&second.items[0].payload).unwrap();
    assert_eq!(item["content"][0]["text"], "updated");
    assert_eq!(second.items[0].updated_at_ordinal, 6);
    let (_, cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    assert_eq!(
        parse_cursor(
            cursor.as_deref(),
            thread_id,
            thread_id,
            CursorScope::ItemsByCreatedAtOrdinal,
        )
        .unwrap()
        .unwrap()
        .rollout_ordinal,
        7
    );
}

#[tokio::test]
async fn deferred_compressed_compacted_predecessor_preserves_inherited_cutoff() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent_id = ThreadId::new();
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), parent_id, predecessor_id);
    write_rollout(&predecessor, parent_id, None);
    append_timeline_record(
        &predecessor,
        1,
        RolloutItem::Compacted(Box::new(CompactedItem {
            message: "x".repeat(2_000_000),
            replacement_history: None,
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: None,
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
    );
    append_timeline_record(
        &predecessor,
        2,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "inherited".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &predecessor,
        3,
        timeline_user_item(parent_id, "inherited", "visible", "visible"),
    );
    let base = history_position(&predecessor, predecessor_id, 4);
    append_timeline_record(
        &predecessor,
        4,
        timeline_user_item(parent_id, "inherited", "excluded", "excluded"),
    );
    let compressed = predecessor.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(fs::read(&predecessor).unwrap().as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(predecessor).unwrap();
    let root = rollout_path(home.path(), thread_id);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        5,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "root-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(20),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let turns = store
        .list_turns(turn_params(
            thread_id,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&turns), ["root-turn", "inherited"]);
    let page = store
        .list_items(item_params(
            thread_id,
            Some("inherited"),
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["visible"]);
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn deferred_compressed_compacted_predecessor_enforces_selected_path_and_cutoff() {
    let (home, store, thread_id, _id, predecessor, root, mut base) =
        compressed_compacted_predecessor_fixture().await;
    let selected = home
        .path()
        .join("sessions")
        .join(predecessor.file_name().unwrap());
    fs::copy(&predecessor, &selected).unwrap();
    let graph = uncertified_items::discover(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(graph.lineage.segments()[0].rollout_path(), selected);
    assert!(
        uncertified_items::scan_ancestors(&graph)
            .await
            .unwrap()
            .is_some()
    );

    base.end_byte_offset += 1;
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        5,
        timeline_user_item(thread_id, "root", "root-item", "root"),
    );
    assert!(
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn deferred_compressed_compacted_predecessor_rejects_invalid_payload() {
    #[derive(serde::Serialize)]
    struct OrderedRecord {
        timestamp: &'static str,
        ordinal: u64,
        #[serde(rename = "type")]
        kind: &'static str,
        payload: serde_json::Value,
    }

    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, None);
    let invalid = OrderedRecord {
        timestamp: "2026-07-16T00:00:00.000Z",
        ordinal: 1,
        kind: "compacted",
        payload: serde_json::json!({"message": 7}),
    };
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&predecessor)
            .unwrap(),
        "{}",
        serde_json::to_string(&invalid).unwrap()
    )
    .unwrap();
    let base = HistoryPosition {
        thread_id: predecessor_id,
        end_ordinal_exclusive: 2,
        end_byte_offset: fs::metadata(&predecessor).unwrap().len(),
    };
    let compressed = predecessor.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(fs::read(&predecessor).unwrap().as_slice(), 0).unwrap(),
    )
    .unwrap();
    fs::remove_file(predecessor).unwrap();
    let root = rollout_path(home.path(), thread_id);
    write_rollout(&root, thread_id, Some(base));
    append_timeline_record(
        &root,
        3,
        timeline_user_item(thread_id, "root", "root-item", "root"),
    );
    assert!(
        super::super::uncertified_root_head::read_deferred_compacted_head(&compressed)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn deferred_compressed_compacted_predecessor_rejects_truncated_frame() {
    let (_home, store, thread_id, _id, predecessor, _root, _base) =
        compressed_compacted_predecessor_fixture().await;
    let len = fs::metadata(&predecessor).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(predecessor)
        .unwrap()
        .set_len(len - 1)
        .unwrap();
    assert!(
        uncertified_items::indexed_sources(&store, thread_id)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn source_item_scans_share_the_same_root_prefix_during_append() {
    let (_home, store, thread_id, root, _cursor) = source_item_race_fixture().await;
    let (graph, scan) = uncertified_items::indexed_sources(&store, thread_id)
        .await
        .unwrap()
        .expect("rotated history sources");
    let first = uncertified_items::scan_root_index(&graph, None)
        .await
        .unwrap()
        .expect("root snapshot");
    append_timeline_record(
        &root,
        10,
        timeline_user_item(thread_id, "turn", "later", "new"),
    );
    let events = uncertified_items::scan_selected_items(
        &graph,
        &scan,
        ["turn".to_string()].into_iter().collect(),
        uncertified_items::ItemPayloads::All.into(),
        0..=u64::MAX,
        first.root_snapshot.as_ref(),
    )
    .await
    .unwrap()
    .expect("selected items use captured root prefix");
    let (_, items) = reduce_aggregate_sources(events).unwrap();
    let items = items.get(&(thread_id, "turn".to_string())).unwrap();
    assert!(items.contains_key("existing"));
    assert!(!items.contains_key("later"));
    assert!(
        uncertified_items::sources_still_current(
            &store,
            thread_id,
            &graph,
            &scan,
            first.root_snapshot.as_ref(),
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn source_item_page_never_serves_stale_data_after_destructive_change() {
    for change in ["truncate", "rewrite", "replace", "rewrite_and_append"] {
        let (_home, store, thread_id, root, cursor) = source_item_race_fixture().await;
        let (pause, request) = paused_source_item_request(&store, thread_id, cursor).await;
        let original = fs::read(&root).unwrap();
        if change == "truncate" {
            fs::OpenOptions::new()
                .write(true)
                .open(&root)
                .unwrap()
                .set_len(u64::try_from(original.len() - 1).unwrap())
                .unwrap();
        } else {
            let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&root)
                .await
                .unwrap()
                .0;
            let mut changed = false;
            for line in &mut lines {
                if let RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(event),
                    ..
                } = &mut line.item
                    && let codex_protocol::items::TurnItem::UserMessage(message) = &mut event.item
                    && let codex_protocol::user_input::UserInput::Text { text, .. } =
                        &mut message.content[0]
                {
                    assert_eq!(text, "old");
                    *text = "new".to_string();
                    changed = true;
                }
            }
            assert!(changed);
            let rewritten = format!(
                "{}\n",
                lines
                    .iter()
                    .map(|line| serde_json::to_string(line).unwrap())
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            assert_eq!(rewritten.len(), original.len());
            if change == "replace" {
                let replacement = root.with_extension("replacement");
                fs::write(&replacement, rewritten).unwrap();
                fs::rename(replacement, &root).unwrap();
            } else {
                fs::write(&root, rewritten).unwrap();
            }
            if change == "rewrite_and_append" {
                append_timeline_record(
                    &root,
                    10,
                    timeline_user_item(thread_id, "turn", "later", "later"),
                );
            }
        }
        pause.release.notify_one();
        let outcome = request.await.unwrap();
        if change == "truncate" {
            assert!(
                outcome.is_err(),
                "truncated source must not return a captured page"
            );
        } else if let Ok(page) = outcome {
            assert_eq!(item_ids(&page), ["existing"]);
            let item = serde_json::to_value(&page.items[0].payload).unwrap();
            assert_eq!(
                item["content"][0]["text"], "new",
                "{change} must not return stale content"
            );
        }
    }
}

#[tokio::test]
async fn newest_indexed_pages_do_not_read_unused_ancestors() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent_id = ThreadId::default();
    let parent_path = rollout_path(home.path(), parent_id);
    write_rollout_with_end(
        &parent_path,
        parent_id,
        /*history_base*/ None,
        /*next_ordinal*/ 5,
    );
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(history_position(
            &parent_path,
            parent_id,
            /*end_ordinal_exclusive*/ 4,
        )),
        /*next_ordinal*/ 8,
    );
    let db = history_db(&store).await;
    for (turn_id, item_id, ordinal) in [("one", "a", 5), ("two", "b", 7), ("three", "c", 9)] {
        insert_turn(
            db,
            child_id,
            turn_id,
            ordinal,
            "completed",
            /*error_json*/ None,
            Some(item_id),
            /*final_agent_item_id*/ None,
        )
        .await;
        insert_item(db, child_id, turn_id, item_id, ordinal + 1).await;
    }
    let turns = turn_params(
        child_id,
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    let items = item_params(
        child_id,
        /*turn_id*/ None,
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Desc,
    );
    let expected_turns = store.list_turns(turns.clone()).await.unwrap();
    let expected_items = store.list_items(items.clone()).await.unwrap();
    fs::remove_file(parent_path).unwrap();
    assert_eq!(
        serde_json::to_value(store.list_turns(turns).await.unwrap()).unwrap(),
        serde_json::to_value(expected_turns).unwrap()
    );
    assert_eq!(
        serde_json::to_value(store.list_items(items).await.unwrap()).unwrap(),
        serde_json::to_value(expected_items).unwrap()
    );
    // At exactly the local row count the reader must still discover whether an ancestor
    // contributes another row, rather than incorrectly returning a terminal cursor.
    assert!(
        store
            .list_turns(turn_params(
                child_id,
                /*cursor*/ None,
                /*page_size*/ 3,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded
            ))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn resume_cursors_do_not_open_older_segments_after_the_first_rows() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent_id = ThreadId::default();
    let parent_path = rollout_path(home.path(), parent_id);
    write_rollout_with_end(&parent_path, parent_id, None, 4);
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(history_position(&parent_path, parent_id, 3)),
        4,
    );
    let db = history_db(&store).await;
    insert_turn(db, child_id, "latest", 4, "completed", None, None, None).await;
    insert_item(db, child_id, "latest", "latest-item", 5).await;
    fs::remove_file(parent_path).unwrap();

    let (turn_cursor, item_cursor) = store.resume_backwards_cursors(child_id).await.unwrap();
    let turn: HistoryCursor = serde_json::from_str(&turn_cursor.unwrap()).unwrap();
    let item: HistoryCursor = serde_json::from_str(&item_cursor.unwrap()).unwrap();
    assert_eq!(turn.requested_thread_id, child_id);
    assert_eq!(item.requested_thread_id, child_id);
    assert_eq!(turn.root_rollout_id, child_id);
    assert_eq!(item.root_rollout_id, child_id);
    assert_eq!(turn.rollout_ordinal, 4);
    assert_eq!(item.rollout_ordinal, 5);
    assert!(turn.include_anchor && item.include_anchor);
}

#[tokio::test]
async fn bounded_root_projection_rejects_stale_selected_rollout() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent_id = ThreadId::default();
    let parent_path = rollout_path(home.path(), parent_id);
    write_rollout_with_end(&parent_path, parent_id, None, 4);
    let child_path = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        &child_path,
        child_id,
        Some(history_position(&parent_path, parent_id, 3)),
        8,
    );
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(child_id.to_string())
    .bind(i64::try_from(fs::metadata(&child_path).unwrap().len()).unwrap())
    .bind(11_i64)
    .execute(db)
    .await
    .unwrap();
    fs::remove_file(&parent_path).unwrap();
    assert!(
        store
            .has_bounded_history_root_projection(child_id)
            .await
            .unwrap()
    );
    assert!(store.has_history_projection(child_id).await.is_err());
    fs::OpenOptions::new()
        .append(true)
        .open(child_path)
        .unwrap()
        .write_all(b"\n")
        .unwrap();
    assert!(
        !store
            .has_bounded_history_root_projection(child_id)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn deep_cross_thread_history_pages_survive_cold_store_and_unused_ancestor() {
    const DEPTH: usize = 32;
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let mut ids = (0..DEPTH - 1)
        .map(|_| ThreadId::default())
        .collect::<Vec<_>>();
    ids.push(child_id);
    let mut previous: Option<(std::path::PathBuf, ThreadId)> = None;
    for (index, id) in ids.iter().copied().enumerate() {
        let start = u64::try_from(index).expect("fixture depth fits u64") * 4;
        let path = rollout_path(home.path(), id);
        let base = previous
            .as_ref()
            .map(|(parent_path, parent_id)| history_position(parent_path, *parent_id, start));
        write_rollout_with_end(&path, id, base, /*next_ordinal*/ 4);
        previous = Some((path, id));
        let ordinal = i64::try_from(start + 1).expect("fixture ordinal fits i64");
        let turn_id = format!("turn-{index}");
        let item_id = format!("item-{index}");
        let db = history_db(&store).await;
        insert_turn(
            db,
            id,
            &turn_id,
            ordinal,
            "completed",
            /*error_json*/ None,
            Some(&item_id),
            /*final_agent_item_id*/ None,
        )
        .await;
        insert_item(db, id, &turn_id, &item_id, ordinal + 1).await;
    }

    // A new store must not rely on the original store's in-memory state.
    drop(store);
    let config = test_config(home.path());
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("reopen state runtime");
    let store = LocalThreadStore::new(config, Some(runtime));

    // Two three-row pages need at most six ancestors, including the lookahead row.
    fs::remove_file(rollout_path(home.path(), ids[DEPTH - 8]))
        .expect("remove the first unneeded ancestor");
    let first = store
        .list_turns(turn_params(
            child_id,
            /*cursor*/ None,
            /*page_size*/ 3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("newest turns do not open the unneeded ancestor");
    assert_eq!(turn_ids(&first), ["turn-31", "turn-30", "turn-29"]);
    let second = store
        .list_turns(turn_params(
            child_id,
            first.next_cursor,
            /*page_size*/ 3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("cursor resumes without opening the unneeded ancestor");
    assert_eq!(turn_ids(&second), ["turn-28", "turn-27", "turn-26"]);
}

#[tokio::test]
async fn turn_filtered_item_pages_cross_split_turn_and_exhaust() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let grandparent_id = ThreadId::default();
    let grandparent_path = rollout_path(home.path(), grandparent_id);
    write_rollout_with_end(&grandparent_path, grandparent_id, None, 4);
    let parent_id = ThreadId::default();
    let parent_path = rollout_path(home.path(), parent_id);
    write_rollout_with_end(
        &parent_path,
        parent_id,
        Some(history_position(&grandparent_path, grandparent_id, 3)),
        6,
    );
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(history_position(&parent_path, parent_id, 7)),
        6,
    );
    let db = history_db(&store).await;
    insert_turn(db, parent_id, "split", 4, "completed", None, None, None).await;
    insert_item(db, parent_id, "split", "parent-item", 5).await;
    insert_turn(db, child_id, "split", 8, "completed", None, None, None).await;
    insert_item(db, child_id, "split", "child-item", 9).await;
    insert_turn(db, child_id, "other", 10, "completed", None, None, None).await;
    insert_item(db, child_id, "other", "other-item", 11).await;

    let first = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            1,
            SortDirection::Desc,
        ))
        .await
        .expect("newest split-turn item");
    assert_eq!(item_ids(&first), ["child-item"]);
    let second = store
        .list_items(item_params(
            child_id,
            Some("split"),
            first.next_cursor,
            1,
            SortDirection::Desc,
        ))
        .await
        .expect("split-turn cursor reaches parent");
    assert_eq!(item_ids(&second), ["parent-item"]);
    assert!(second.next_cursor.is_none());

    let mut cursor: HistoryCursor = serde_json::from_str(
        second
            .backwards_cursor
            .as_deref()
            .expect("last item cursor"),
    )
    .expect("parse last item cursor");
    cursor.include_anchor = false;
    let exhausted = store
        .list_items(item_params(
            child_id,
            Some("split"),
            Some(serde_json::to_string(&cursor).expect("serialize cursor")),
            1,
            SortDirection::Desc,
        ))
        .await
        .expect("exhausted split-turn cursor");
    assert!(exhausted.items.is_empty());
    assert!(exhausted.next_cursor.is_none());

    // These seeded rows have no complete cross-thread projection checkpoint. A negative
    // index lookup therefore cannot prove that the unopened ancestor has no split-turn item.
    fs::remove_file(grandparent_path).expect("remove ancestor");
    assert!(
        store
            .list_items(item_params(
                child_id,
                Some("split"),
                Some(serde_json::to_string(&cursor).expect("serialize cursor")),
                1,
                SortDirection::Desc,
            ))
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn uncertified_turn_page_checks_sources_and_reuses_only_unchanged_ancestors() {
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;

    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout_with_end(&parent_path, parent, None, 2);
    let root = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        &root,
        child_id,
        Some(history_position(&parent_path, parent, 2)),
        2,
    );
    let db = history_db(&store).await;
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 4)")
        .bind(child_id.to_string())
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .execute(db)
        .await
        .unwrap();
    let completed = |turn: &str, id: &str| {
        EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id: child_id,
            turn_id: turn.to_string(),
            item: TurnItem::UserMessage(UserMessageItem {
                id: id.to_string(),
                client_id: None,
                content: vec![UserInput::Text {
                    text: id.to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: Some(1),
            completed_at_ms: 2,
        })
    };
    let started = |turn: &str| {
        EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: turn.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(1),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })
    };
    append_with_leaf_proof(&store, child_id, &root, 4, started("target")).await;
    append_with_leaf_proof(&store, child_id, &root, 5, completed("target", "first")).await;
    append_with_leaf_proof(
        &store,
        child_id,
        &root,
        6,
        EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "target".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(1),
            completed_at: Some(2),
            duration_ms: Some(1),
            time_to_first_token_ms: None,
        }),
    )
    .await;
    append_with_leaf_proof(&store, child_id, &root, 7, started("newer")).await;
    append_with_leaf_proof(&store, child_id, &root, 8, completed("target", "late")).await;
    let params = item_params(child_id, Some("target"), None, 100, SortDirection::Asc);
    let page = store
        .try_list_uncertified_turn_items(&params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item_ids(&page), ["first", "late"]);
    assert!(page.next_cursor.is_none());
    let (_, backwards) = store.resume_backwards_cursors(child_id).await.unwrap();
    let backwards = backwards.expect("resume item cursor");
    for cursor in [Some(backwards), None] {
        let params = item_params(child_id, Some("target"), cursor, 100, SortDirection::Desc);
        let page = store
            .try_list_uncertified_turn_items(&params)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item_ids(&page), ["late", "first"]);
        assert!(page.next_cursor.is_none());
    }
    let older = serialize_cursor(
        child_id,
        child_id,
        CursorScope::ItemsByCreatedAtOrdinal,
        1,
        true,
    )
    .unwrap();
    let older_params = item_params(
        child_id,
        Some("target"),
        Some(older),
        100,
        SortDirection::Desc,
    );
    assert!(
        store
            .try_list_uncertified_turn_items(&older_params)
            .await
            .unwrap()
            .unwrap()
            .items
            .is_empty()
    );
    assert!(store.list_items(older_params).await.is_ok());
    for (requested, rollout) in [(ThreadId::new(), child_id), (child_id, ThreadId::new())] {
        let wrong = serialize_cursor(
            requested,
            rollout,
            CursorScope::ItemsByCreatedAtOrdinal,
            8,
            true,
        )
        .unwrap();
        let wrong_params = item_params(
            child_id,
            Some("target"),
            Some(wrong),
            100,
            SortDirection::Desc,
        );
        assert!(
            store
                .try_list_uncertified_turn_items(&wrong_params)
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.list_items(wrong_params).await.is_err());
    }
    #[cfg(target_os = "linux")]
    let mut missing_watch = watch_history_file_opens(&parent_path);
    let missing = item_params(child_id, Some("missing"), None, 100, SortDirection::Asc);
    assert!(
        store
            .try_list_uncertified_turn_items(&missing)
            .await
            .unwrap()
            .is_none()
    );
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        let mut events = [0; 256];
        assert_eq!(
            missing_watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    // A live root append must not make the cached predecessor scan authoritative for stale rows.
    let before_append = super::super::uncertified_items::discover(&store, child_id)
        .await
        .unwrap()
        .unwrap();
    let appended = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(9),
        item: RolloutItem::EventMsg(completed("target", "later")),
    };
    writeln!(
        fs::OpenOptions::new().append(true).open(&root).unwrap(),
        "{}",
        serde_json::to_string(&appended).unwrap()
    )
    .unwrap();
    let scan = super::super::uncertified_items::scan_ancestors(&before_append)
        .await
        .unwrap()
        .expect("root-only append must not invalidate the predecessor scan");
    assert!(
        super::super::uncertified_items::discover_cached(&store, child_id, &scan)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        item_ids(
            &store
                .try_list_uncertified_turn_items(&params)
                .await
                .unwrap()
                .unwrap()
        ),
        ["first", "late", "later"]
    );
    crate::local::thread_history_materialization::materialize_durable_suffix(
        &store,
        child_id,
        &root,
        Some(fs::metadata(&root).unwrap().len()),
    )
    .await
    .unwrap();
    let page = store
        .try_list_uncertified_turn_items(&params)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item_ids(&page), ["first", "late", "later"]);

    // The changed predecessor contains an item that is deliberately absent from SQLite.
    let first_line = fs::read_to_string(&parent_path)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .to_string();
    let split = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(1),
        item: RolloutItem::EventMsg(completed("target", "older-unprojected")),
    };
    fs::write(
        &parent_path,
        format!("{first_line}\n{}\n", serde_json::to_string(&split).unwrap()),
    )
    .unwrap();
    assert!(
        store
            .try_list_uncertified_turn_items(&params)
            .await
            .is_err()
    );

    // Update the recorded boundary, keeping the older target item unprojected.
    let old_root = fs::read_to_string(&root).unwrap();
    let (_, rest) = old_root.split_once('\n').unwrap();
    let meta = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(2),
        item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
            meta: SessionMeta {
                session_id: child_id.into(),
                id: child_id,
                history_mode: ThreadHistoryMode::Paginated,
                history_base: Some(history_position(&parent_path, parent, 2)),
                ..SessionMeta::default()
            },
            git: None,
        })),
    };
    fs::write(
        &root,
        format!("{}\n{rest}", serde_json::to_string(&meta).unwrap()),
    )
    .unwrap();
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(child_id.to_string())
        .execute(db)
        .await
        .unwrap();
    assert!(
        store
            .try_list_uncertified_turn_items(&params)
            .await
            .unwrap()
            .is_none()
    );
    fs::remove_file(&parent_path).unwrap();
    assert!(
        store
            .try_list_uncertified_turn_items(&params)
            .await
            .is_err()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn uncertified_mixed_owner_348_segment_item_pages_stream_once() {
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;

    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root = rollout_path(home.path(), child_id);
    let mut previous: Option<(std::path::PathBuf, ThreadId, u64)> = None;
    let mut ancestors = Vec::new();
    for index in 0..348_u64 {
        let physical_id = if index == 347 {
            child_id
        } else {
            ThreadId::new()
        };
        let owner = if index < 16 { physical_id } else { child_id };
        let path = if index < 16 {
            rollout_path(home.path(), physical_id)
        } else if index == 347 {
            root.clone()
        } else {
            codex_rollout::rollout_path_with_rollout_id(&root, physical_id).unwrap()
        };
        let base = previous
            .as_ref()
            .map(|(path, id, end)| history_position(path, *id, *end));
        let initial = base.map_or(0, |position| position.end_ordinal_exclusive);
        write_rollout_with_end(&path, owner, base, 2);
        let mut end = initial + 2;
        if index < 347 {
            let line = RolloutLine {
                timestamp: "2026-07-16T00:00:00.000Z".to_string(),
                ordinal: Some(initial + 2),
                item: RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                    content_token_count: None,
                    thread_id: owner,
                    turn_id: format!("old-{index}"),
                    item: TurnItem::UserMessage(UserMessageItem {
                        id: format!("old-item-{index}"),
                        client_id: None,
                        content: vec![UserInput::Text {
                            text: "synthetic history ".repeat(4096),
                            text_elements: Vec::new(),
                        }],
                    }),
                    started_at_ms: Some(1),
                    completed_at_ms: 2,
                })),
            };
            let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
            writeln!(file, "{}", serde_json::to_string(&line).unwrap()).unwrap();
            end += 1;
            let (first, count) = match index {
                345 => (0, 171),
                346 => (171, 29),
                _ => (0, 0),
            };
            for number in first..first + count {
                let line = RolloutLine {
                    timestamp: "2026-07-16T00:00:00.000Z".to_string(),
                    ordinal: Some(end),
                    item: RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                        content_token_count: None,
                        thread_id: owner,
                        turn_id: "split".to_string(),
                        item: TurnItem::UserMessage(UserMessageItem {
                            id: format!("split-{number:03}"),
                            client_id: None,
                            content: vec![UserInput::Text {
                                text: format!("split {number}"),
                                text_elements: Vec::new(),
                            }],
                        }),
                        started_at_ms: Some(1),
                        completed_at_ms: 2,
                    })),
                };
                writeln!(file, "{}", serde_json::to_string(&line).unwrap()).unwrap();
                end += 1;
            }
            ancestors.push(path.clone());
        }
        previous = Some((path, physical_id, end));
    }
    let next = previous.unwrap().2;
    let db = history_db(&store).await;
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)")
        .bind(child_id.to_string())
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(i64::try_from(next).unwrap())
        .execute(db)
        .await
        .unwrap();
    for index in 0..5_u64 {
        let event = EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id: child_id,
            turn_id: format!("target-{index}"),
            item: TurnItem::UserMessage(UserMessageItem {
                id: format!("target-item-{index}"),
                client_id: None,
                content: vec![UserInput::Text {
                    text: format!("target {index}"),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: Some(1),
            completed_at_ms: 2,
        });
        append_with_leaf_proof(&store, child_id, &root, next + index, event).await;
    }
    for path in &ancestors {
        let compressed = path.with_extension("jsonl.zst");
        fs::write(
            &compressed,
            zstd::encode_all(fs::read(path).unwrap().as_slice(), 0).unwrap(),
        )
        .unwrap();
        fs::remove_file(path).unwrap();
    }
    fn io_counts() -> (u64, u64) {
        let io = fs::read_to_string("/proc/self/io").unwrap();
        let get = |name: &str| {
            io.lines()
                .find_map(|line| {
                    line.strip_prefix(name)
                        .and_then(|value| value.trim().parse().ok())
                })
                .unwrap()
        };
        (get("rchar:"), get("wchar:"))
    }
    let mut watch = {
        use std::os::fd::AsRawFd;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        // SAFETY: The new descriptor is transferred to File exactly once.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0);
        let watch = unsafe { fs::File::from_raw_fd(fd) };
        for path in &ancestors {
            let compressed = path.with_extension("jsonl.zst");
            let name = std::ffi::CString::new(compressed.as_os_str().as_bytes()).unwrap();
            // SAFETY: The descriptor is live and name is NUL-terminated.
            assert!(
                unsafe { libc::inotify_add_watch(watch.as_raw_fd(), name.as_ptr(), libc::IN_OPEN) }
                    >= 0
            );
        }
        watch
    };
    fn observed_opens(watch: &mut fs::File) -> (usize, usize) {
        use std::io::Read;
        let mut bytes = [0_u8; 16384];
        let mut events = 0;
        let mut paths = std::collections::HashSet::new();
        loop {
            let count = match watch.read(&mut bytes) {
                Ok(count) => count,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("read inotify: {error}"),
            };
            if count == 0 {
                break;
            }
            let mut offset = 0;
            while offset < count {
                let wd = i32::from_ne_bytes(bytes[offset..offset + 4].try_into().unwrap());
                let length = u32::from_ne_bytes(bytes[offset + 12..offset + 16].try_into().unwrap())
                    as usize;
                paths.insert(wd);
                events += 1;
                offset += 16 + length;
            }
        }
        (events, paths.len())
    }
    async fn run(store: &LocalThreadStore, child_id: ThreadId, cursor: Option<String>) {
        let requests = (0..5).map(|index| {
            let params = item_params(
                child_id,
                Some(&format!("target-{index}")),
                cursor.clone(),
                100,
                SortDirection::Desc,
            );
            let store = store.clone();
            async move {
                store
                    .try_list_uncertified_turn_items(&params)
                    .await
                    .unwrap()
                    .unwrap()
            }
        });
        let pages = futures::future::join_all(requests).await;
        for (index, page) in pages.iter().enumerate() {
            assert_eq!(item_ids(page), [format!("target-item-{index}")]);
            assert!(page.next_cursor.is_none());
        }
    }
    let backwards = serialize_cursor(
        child_id,
        child_id,
        CursorScope::ItemsByCreatedAtOrdinal,
        i64::try_from(next + 4).unwrap(),
        true,
    )
    .unwrap();
    let split_start = std::time::Instant::now();
    let split = store
        .try_list_uncertified_turn_items(&item_params(
            child_id,
            Some("split"),
            Some(backwards.clone()),
            250,
            SortDirection::Desc,
        ))
        .await
        .unwrap()
        .expect("split source page");
    assert_eq!(split.items.len(), 200);
    assert_eq!(*item_ids(&split).first().unwrap(), "split-199");
    assert_eq!(*item_ids(&split).last().unwrap(), "split-000");
    assert!(split.next_cursor.is_none());
    let split_opens = observed_opens(&mut watch);
    eprintln!(
        "348 sources, 171+29 split turn: first exhausted page {:?}, ancestor opens/paths={split_opens:?}",
        split_start.elapsed()
    );
    let all_first = store
        .try_list_uncertified_turn_items(&item_params(
            child_id,
            None,
            Some(backwards.clone()),
            5,
            SortDirection::Desc,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        item_ids(&all_first),
        [
            "target-item-4",
            "target-item-3",
            "target-item-2",
            "target-item-1",
            "target-item-0"
        ]
    );
    let all_older = store
        .try_list_uncertified_turn_items(&item_params(
            child_id,
            None,
            all_first.next_cursor,
            5,
            SortDirection::Desc,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        item_ids(&all_older),
        [
            "split-199",
            "split-198",
            "split-197",
            "split-196",
            "split-195"
        ]
    );
    let before = io_counts();
    let start = std::time::Instant::now();
    run(&store, child_id, Some(backwards)).await;
    let first = start.elapsed();
    let after = io_counts();
    let first_opens = observed_opens(&mut watch);
    let start = std::time::Instant::now();
    run(&store, child_id, None).await;
    let repeat = start.elapsed();
    let final_io = io_counts();
    let repeat_opens = observed_opens(&mut watch);
    eprintln!(
        "348 sources (332 same owner, 16 inherited): five after split index={first:?}, rchar={}, wchar={}, inotify opens/paths={first_opens:?}; repeat five={repeat:?}, rchar={}, wchar={}, inotify opens/paths={repeat_opens:?} (inotify can coalesce opens)",
        after.0 - before.0,
        after.1 - before.1,
        final_io.0 - after.0,
        final_io.1 - after.1
    );
}

#[cfg(unix)]
async fn certified_split_fixture(
    include_grandparent_checkpoint: bool,
    include_parent_in_staging: bool,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    ThreadId,
    std::path::PathBuf,
) {
    certified_split_fixture_with_extra(
        include_grandparent_checkpoint,
        include_parent_in_staging,
        false,
        None,
    )
    .await
}

async fn certified_split_fixture_with_extra(
    include_grandparent_checkpoint: bool,
    include_parent_in_staging: bool,
    include_extra_in_staging: bool,
    parent_image: Option<&str>,
) -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    ThreadId,
    std::path::PathBuf,
) {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let grandparent = ThreadId::new();
    let grandparent_path = rollout_path(home.path(), grandparent);
    write_rollout_with_end(&grandparent_path, grandparent, None, 4);
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout_with_end(
        &parent_path,
        parent,
        Some(history_position(&grandparent_path, grandparent, 3)),
        6,
    );
    let child_path = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        &child_path,
        child_id,
        Some(history_position(&parent_path, parent, 7)),
        6,
    );
    let staging = ThreadId::new();
    let db = history_db(&store).await;
    insert_item(db, parent, "split", "parent-item", 5).await;
    insert_item(db, child_id, "split", "child-item", 9).await;
    if include_parent_in_staging {
        insert_item(db, staging, "split", "parent-item", 5).await;
    }
    if include_extra_in_staging {
        insert_item(db, staging, "split", "extra-item", 6).await;
    }
    insert_item(db, staging, "split", "child-item", 9).await;
    if let Some(image) = parent_image {
        let reference = crate::local::test_support::store_image(
            home.path(),
            RolloutImageOwner::new(parent.into(), parent),
            image,
        )
        .await;
        sqlx::query(
            "UPDATE thread_items SET item_json = json_insert(item_json, '$.content[#]', json_object('type', 'image', 'url', ?)) WHERE thread_id IN (?, ?) AND item_id = 'parent-item'",
        )
        .bind(reference.as_ref())
        .bind(parent.to_string())
        .bind(staging.to_string())
        .execute(db)
        .await
        .unwrap();
    }
    for (id, path) in [
        (grandparent, &grandparent_path),
        (parent, &parent_path),
        (child_id, &child_path),
        (staging, &child_path),
    ] {
        if id == grandparent && !include_grandparent_checkpoint {
            continue;
        }
        sqlx::query(
            "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
        )
        .bind(id.to_string())
        .bind(i64::try_from(fs::metadata(path).unwrap().len()).unwrap())
        .bind(if id == child_id || id == staging { 13_i64 } else { 100_i64 })
        .execute(db)
        .await
        .unwrap();
    }
    let lineage = store
        .resolve_rollout_lineage_for_history_page(child_id)
        .await
        .unwrap();
    let stamps = lineage.projection_source_stamps().await.unwrap();
    let certificate = super::super::ProjectionCertificate::capture(&lineage, &stamps)
        .await
        .unwrap();
    super::super::publish_staged_projection(&store, child_id, staging, certificate.as_ref())
        .await
        .unwrap();
    (home, store, child_id, parent, grandparent_path)
}

#[tokio::test]
async fn certified_multi_owner_item_page_rejects_unmatched_root_row() {
    let (_home, store, child_id, _parent, _grandparent) =
        certified_split_fixture_with_extra(true, true, true, None).await;
    let params = item_params(child_id, Some("split"), None, 10, SortDirection::Desc);
    assert!(
        super::super::segment_paging::page_certified_item_rows(&store, &params)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn certified_multi_owner_page_loads_images_from_the_parent() {
    let image = "data:image/png;base64,c2NyZWVuc2hvdA==";
    let (_home, store, child, _, _) =
        certified_split_fixture_with_extra(true, true, false, Some(image)).await;
    let params = item_params(child, Some("split"), None, 10, SortDirection::Asc);
    assert!(matches!(
        page_certified_item_rows(&store, &params).await.unwrap(),
        Some(LazyPage::Page(_, _))
    ));
    let page = store.list_items(params).await.unwrap();
    assert_eq!(item_ids(&page), ["parent-item", "child-item"]);
    let ThreadItemPayload::UserMessage { content, .. } = &page.items[0].payload else {
        panic!("expected a user message");
    };
    assert!(matches!(
        &content[1],
        UserInput::Image { image: ImageReference::Inline { url }, .. } if url.as_ref() == image
    ));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn certified_multi_owner_items_use_materialized_sources_and_cutoff() {
    use std::io::Read;

    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent_id = ThreadId::new();
    let parent = rollout_path(home.path(), parent_id);
    write_rollout(&parent, parent_id, None);
    append_timeline_record(
        &parent,
        1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "split".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &parent,
        2,
        timeline_user_item(parent_id, "split", "parent-item", "parent"),
    );
    let cutoff = history_position(&parent, parent_id, 3);
    append_timeline_record(
        &parent,
        3,
        timeline_user_item(parent_id, "split", "late-item", "late"),
    );
    let root = rollout_path(home.path(), child_id);
    write_rollout_with_end(&root, child_id, Some(cutoff), 1);
    append_timeline_record(
        &root,
        4,
        timeline_user_item(child_id, "split", "child-item", "child"),
    );

    crate::local::thread_history_materialization::materialize_to_sqlite(&store, parent_id, &parent)
        .await
        .unwrap();
    super::super::reset_projection_for_replacement(&store, child_id, 3)
        .await
        .unwrap();
    crate::local::thread_history_materialization::materialize_to_sqlite(&store, child_id, &root)
        .await
        .unwrap();
    let lineage = store
        .resolve_rollout_lineage_for_history_page(child_id)
        .await
        .unwrap();
    let stamps = lineage.projection_source_stamps().await.unwrap();
    assert!(
        super::super::ProjectionCertificate::capture(&lineage, &stamps)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .rebuild_history_projection_with_certificate(child_id)
            .await
            .unwrap()
    );
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );

    let mut watch = watch_history_file_opens(&parent);
    let first = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&first), ["child-item"]);
    let second = store
        .list_items(item_params(
            child_id,
            Some("split"),
            first.next_cursor,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&second), ["parent-item"]);
    assert!(second.next_cursor.is_none());
    let all = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            10,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&all), ["parent-item", "child-item"]);
    let mut events = [0; 256];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    append_timeline_record(
        &parent,
        4,
        timeline_user_item(parent_id, "split", "later-item", "later"),
    );
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    fs::rename(&parent, parent.with_extension("jsonl.unavailable")).unwrap();
    assert!(
        store
            .list_items(item_params(
                child_id,
                Some("split"),
                None,
                10,
                SortDirection::Asc
            ))
            .await
            .is_err()
    );
}

#[cfg(unix)]
async fn append_with_leaf_proof(
    store: &LocalThreadStore,
    child_id: ThreadId,
    path: &std::path::Path,
    ordinal: u64,
    event: EventMsg,
) {
    let line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(ordinal),
        item: RolloutItem::EventMsg(event),
    };
    let bytes = format!("{}\n", serde_json::to_string(&line).unwrap());
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes.as_bytes())
        .unwrap();
    let end = fs::metadata(path).unwrap().len();
    crate::local::thread_history_materialization::materialize_durable_suffix(
        store,
        child_id,
        path,
        Some(end),
    )
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_survives_participating_leaf_append() {
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;

    let (home, store, child_id, _parent, grandparent) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    #[cfg(target_os = "linux")]
    let mut watch = watch_history_file_opens(&grandparent);
    append_with_leaf_proof(
        &store,
        child_id,
        &root,
        13,
        EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "new-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: None,
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }),
    )
    .await;
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    let count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_turns WHERE thread_id = ? AND turn_id = 'new-turn'",
    )
    .bind(child_id.to_string())
    .fetch_one(history_db(&store).await)
    .await
    .unwrap();
    assert_eq!(count, 1);
    append_with_leaf_proof(
        &store,
        child_id,
        &root,
        14,
        EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id: child_id,
            turn_id: "new-turn".to_string(),
            item: TurnItem::UserMessage(UserMessageItem {
                id: "new-item".to_string(),
                client_id: None,
                content: vec![UserInput::Text {
                    text: "new text".to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: None,
            completed_at_ms: 1,
        }),
    )
    .await;
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    let new_page = store
        .list_items(item_params(
            child_id,
            Some("new-turn"),
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&new_page), ["new-item"]);
    let page = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["child-item", "parent-item"]);
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        let mut events = [0; 256];
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn mixed_owner_348_segment_certificate_survives_leaf_append_without_ancestor_opens() {
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;
    use codex_state::SqlitePoolWriteExt;
    use std::io::Read;

    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root = rollout_path(home.path(), child_id);
    let db = history_db(&store).await;
    let mut previous: Option<(std::path::PathBuf, ThreadId, u64)> = None;
    let mut inherited = None;
    let mut same_owner = None;
    for index in 0..348_u64 {
        let physical_id = if index == 347 {
            child_id
        } else {
            ThreadId::new()
        };
        let owner = if index < 16 { physical_id } else { child_id };
        let path = if index < 16 {
            rollout_path(home.path(), physical_id)
        } else if index == 347 {
            root.clone()
        } else {
            codex_rollout::rollout_path_with_rollout_id(&root, physical_id).unwrap()
        };
        let base = previous
            .as_ref()
            .map(|(path, id, end)| history_position(path, *id, *end));
        write_rollout_with_end(&path, owner, base, 2);
        let end = (index + 1) * 2;
        if index == 0 {
            insert_item(db, physical_id, "inherited-turn", "inherited-item", 1).await;
        }
        if index < 16 {
            sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)")
                .bind(physical_id.to_string())
                .bind(i64::try_from(fs::metadata(&path).unwrap().len()).unwrap())
                .bind(i64::try_from(end).unwrap())
                .execute(db)
                .await
                .unwrap();
        }
        if index == 0 {
            inherited = Some(path.clone());
        }
        if index == 160 {
            same_owner = Some(path.clone());
        }
        previous = Some((path, physical_id, end));
    }
    let inherited_path = inherited.unwrap();
    let staging = ThreadId::new();
    for id in [child_id, staging] {
        insert_item(db, id, "inherited-turn", "inherited-item", 1).await;
        insert_item(db, id, "leaf-turn", "leaf-item", 695).await;
        sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 696)")
            .bind(id.to_string())
            .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
            .execute(db)
            .await
            .unwrap();
    }
    let lineage = store
        .resolve_rollout_lineage_for_history_page(child_id)
        .await
        .unwrap();
    assert_eq!(lineage.segments().len(), 348);
    assert_eq!(
        lineage
            .segments()
            .iter()
            .filter(|segment| segment.thread_id() == child_id)
            .count(),
        332
    );
    let stamps = lineage.projection_source_stamps().await.unwrap();
    let certificate = super::super::ProjectionCertificate::capture(&lineage, &stamps)
        .await
        .unwrap()
        .unwrap();
    super::super::publish_staged_projection(&store, child_id, staging, Some(&certificate))
        .await
        .unwrap();
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    let mut inherited_watch = watch_history_file_opens(&inherited_path);
    let mut same_owner_watch = watch_history_file_opens(&same_owner.unwrap());
    append_with_leaf_proof(&store, child_id, &root, 696, EventMsg::ShutdownComplete).await;
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    let page = store
        .list_items(item_params(
            child_id,
            Some("leaf-turn"),
            None,
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["leaf-item"]);
    assert!(page.next_cursor.is_none());

    let pool = history_db(&store).await.clone();
    let baseline_start = std::time::Instant::now();
    pool.begin_immediate()
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();
    let baseline_wait = baseline_start.elapsed();
    super::super::start_leaf_transaction_timings(child_id);
    let barrier = tokio::sync::Barrier::new(2);
    let (append_elapsed, writer_waits) = tokio::join!(
        async {
            barrier.wait().await;
            let mut elapsed = Vec::new();
            for ordinal in 697..713_u64 {
                let event = EventMsg::ItemCompleted(ItemCompletedEvent {
                    content_token_count: None,
                    thread_id: child_id,
                    turn_id: format!("cost-turn-{ordinal}"),
                    item: TurnItem::UserMessage(UserMessageItem {
                        id: format!("cost-item-{ordinal}"),
                        client_id: None,
                        content: vec![UserInput::Text {
                            text: "x".repeat(128 * 1024),
                            text_elements: Vec::new(),
                        }],
                    }),
                    started_at_ms: None,
                    completed_at_ms: 1,
                });
                let start = std::time::Instant::now();
                append_with_leaf_proof(&store, child_id, &root, ordinal, event).await;
                elapsed.push(start.elapsed());
                assert!(
                    store
                        .has_current_history_certificate(child_id)
                        .await
                        .unwrap()
                );
            }
            elapsed
        },
        async {
            barrier.wait().await;
            let mut waits = Vec::new();
            for _ in 0..128 {
                tokio::time::sleep(Duration::from_millis(2)).await;
                let start = std::time::Instant::now();
                let transaction = pool.begin_immediate().await.unwrap();
                waits.push(start.elapsed());
                transaction.rollback().await.unwrap();
            }
            waits
        },
    );
    let holds = super::super::take_leaf_transaction_timings(child_id);
    assert_eq!(holds.len(), 16);
    eprintln!(
        "348-segment proof: 16 appends of 128 KiB, final leaf {} bytes; append elapsed {:?}; SQLite write-transaction holds {:?}; competing writer waits {:?}; uncontended writer baseline {:?}",
        fs::metadata(&root).unwrap().len(),
        append_elapsed,
        holds,
        writer_waits,
        baseline_wait,
    );
    for watch in [&mut inherited_watch, &mut same_owner_watch] {
        let mut events = [0; 256];
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_leaf_refresh_rejects_rewritten_leaf_or_changed_ancestor() {
    let (home, store, child_id, _parent, _) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let mut bytes = fs::read(&root).unwrap();
    let index = bytes
        .windows(4)
        .position(|window| window == b"2026")
        .unwrap();
    bytes[index + 3] = b'7';
    fs::write(&root, bytes).unwrap();
    append_with_leaf_proof(&store, child_id, &root, 13, EventMsg::ShutdownComplete).await;
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );

    let (home, store, child_id, _parent, grandparent) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let mut bytes = fs::read(&grandparent).unwrap();
    let index = bytes
        .windows(4)
        .position(|window| window == b"2026")
        .unwrap();
    bytes[index + 3] = b'7';
    fs::write(grandparent, bytes).unwrap();
    append_with_leaf_proof(&store, child_id, &root, 13, EventMsg::ShutdownComplete).await;
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_leaf_refresh_rejects_ancestor_item_update() {
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;

    let (home, store, child_id, _parent, _) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let event = EventMsg::ItemCompleted(ItemCompletedEvent {
        content_token_count: None,
        thread_id: child_id,
        turn_id: "split".to_string(),
        item: TurnItem::UserMessage(UserMessageItem {
            id: "parent-item".to_string(),
            client_id: None,
            content: vec![UserInput::Text {
                text: "updated".to_string(),
                text_elements: Vec::new(),
            }],
        }),
        started_at_ms: None,
        completed_at_ms: 1,
    });
    append_with_leaf_proof(&store, child_id, &root, 13, event).await;
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_rejects_leaf_change_after_writer_preflight() {
    use sha2::Digest;

    let (home, store, child_id, _parent, _) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let start = fs::metadata(&root).unwrap().len();
    let line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(13),
        item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
    };
    let encoded = format!("{}\n", serde_json::to_string(&line).unwrap());
    fs::OpenOptions::new()
        .append(true)
        .open(&root)
        .unwrap()
        .write_all(encoded.as_bytes())
        .unwrap();
    let end = fs::metadata(&root).unwrap().len();
    let captured = super::super::projection_leaf_identity(&root).await.unwrap();
    let mut bytes = fs::read(&root).unwrap();
    let index = usize::try_from(start).unwrap() + encoded.find("2026").unwrap();
    bytes[index + 3] = b'7';
    fs::write(&root, bytes).unwrap();
    let projection = super::super::ProjectedRolloutLine {
        verifiable: false,
        ordinal: 13,
        start_byte_offset: start,
        end_byte_offset: end,
        fallback_created_at_ms: Some(0),
        changes: codex_app_server_protocol::project_rollout_line(&line),
        realtime_item: None,
    };
    super::super::apply_projection_with_leaf_proof(
        &store,
        child_id,
        start,
        end,
        7,
        vec![super::super::RolloutProjectionStep::Line(Box::new(
            projection,
        ))],
        &root,
        &captured,
        sha2::Sha256::digest(encoded.as_bytes()).into(),
    )
    .await
    .unwrap();
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn nonparticipating_leaf_projection_invalidates_lineage_certificate() {
    let (home, store, child_id, _parent, _) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(13),
        item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
    };
    fs::OpenOptions::new()
        .append(true)
        .open(&root)
        .unwrap()
        .write_all(format!("{}\n", serde_json::to_string(&line).unwrap()).as_bytes())
        .unwrap();
    crate::local::thread_history_materialization::materialize_to_sqlite(&store, child_id, &root)
        .await
        .unwrap();
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_rejects_projection_bytes_that_differ_from_leaf() {
    let (home, store, child_id, _parent, _) = certified_split_fixture(true, true).await;
    let root = rollout_path(home.path(), child_id);
    let start = fs::metadata(&root).unwrap().len();
    let line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(13),
        item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
    };
    fs::OpenOptions::new()
        .append(true)
        .open(&root)
        .unwrap()
        .write_all(format!("{}\n", serde_json::to_string(&line).unwrap()).as_bytes())
        .unwrap();
    let end = fs::metadata(&root).unwrap().len();
    let captured = super::super::projection_leaf_identity(&root).await.unwrap();
    let projection = super::super::ProjectedRolloutLine {
        verifiable: false,
        ordinal: 13,
        start_byte_offset: start,
        end_byte_offset: end,
        fallback_created_at_ms: Some(0),
        changes: codex_app_server_protocol::project_rollout_line(&line),
        realtime_item: None,
    };
    super::super::apply_projection_with_leaf_proof(
        &store,
        child_id,
        start,
        end,
        7,
        vec![super::super::RolloutProjectionStep::Line(Box::new(
            projection,
        ))],
        &root,
        &captured,
        [0; 32],
    )
    .await
    .unwrap();
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
}

#[cfg(target_os = "linux")]
fn watch_history_file_opens(path: &std::path::Path) -> std::fs::File {
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    // SAFETY: The descriptor is new and becomes owned by the returned File.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(
        fd >= 0,
        "inotify_init1: {}",
        std::io::Error::last_os_error()
    );
    let watch = unsafe { std::fs::File::from_raw_fd(fd) };
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: The descriptor is live and the path is NUL-terminated.
    assert!(
        unsafe { libc::inotify_add_watch(watch.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) } >= 0
    );
    watch
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn certified_split_turn_pages_do_not_open_unneeded_ancestors() {
    use std::io::Read;

    let (_home, store, child_id, _parent, grandparent_path) =
        certified_split_fixture(true, true).await;
    let child_path = rollout_path(_home.path(), child_id);
    assert!(
        super::super::certificate_is_current(&store, child_id, &child_path)
            .await
            .unwrap()
    );
    assert!(
        !super::super::projection_certificate::certificate_is_current_for_single_owner(
            &store,
            child_id,
            &child_path,
            child_id,
        )
        .await
        .unwrap()
    );
    let mut watch = watch_history_file_opens(&grandparent_path);
    let first = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&first), ["child-item"]);
    let second = store
        .list_items(item_params(
            child_id,
            Some("split"),
            first.next_cursor,
            1,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&second), ["parent-item"]);
    assert!(second.next_cursor.is_none());
    let ascending = store
        .list_items(item_params(
            child_id,
            Some("split"),
            None,
            1,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&ascending), ["parent-item"]);
    let next = store
        .list_items(item_params(
            child_id,
            Some("split"),
            ascending.next_cursor,
            1,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&next), ["child-item"]);
    assert!(next.next_cursor.is_none());
    let mut events = [0; 256];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn certified_same_thread_rotations_use_complete_root_projection() {
    use std::io::Read;

    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor_path = rollout_path(home.path(), predecessor_id);
    write_rollout_with_end(&predecessor_path, thread_id, None, 4);
    let root_path = rollout_path(home.path(), thread_id);
    write_rollout_with_end(
        &root_path,
        thread_id,
        Some(history_position(&predecessor_path, predecessor_id, 3)),
        6,
    );
    let staging = ThreadId::new();
    let db = history_db(&store).await;
    for id in [thread_id, staging] {
        insert_turn(db, id, "older", 1, "completed", None, None, None).await;
        insert_item(db, id, "older", "older-item", 2).await;
        insert_turn(db, id, "newer", 4, "completed", None, None, None).await;
        insert_item(db, id, "newer", "newer-item", 5).await;
        sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 100)")
            .bind(id.to_string())
            .bind(i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
            .execute(db)
            .await
            .unwrap();
    }
    let lineage = store
        .resolve_rollout_lineage_for_history_page(thread_id)
        .await
        .unwrap();
    let stamps = lineage.projection_source_stamps().await.unwrap();
    let certificate = super::super::ProjectionCertificate::capture(&lineage, &stamps)
        .await
        .unwrap();
    super::super::publish_staged_projection(&store, thread_id, staging, certificate.as_ref())
        .await
        .unwrap();
    assert!(
        super::super::certificate_is_current(&store, thread_id, &root_path)
            .await
            .unwrap()
    );
    let resolved =
        super::super::super::thread_rollout_resolver::resolve_current_including_archived(
            &store, thread_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        super::has_complete_root_projection_for_resolved(&store, thread_id, resolved.clone())
            .await
            .unwrap()
    );
    let mut watch = watch_history_file_opens(&predecessor_path);
    let turns = store
        .list_turns(turn_params(
            thread_id,
            None,
            10,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&turns), ["older", "newer"]);
    let items = store
        .list_items(item_params(
            thread_id,
            Some("older"),
            None,
            10,
            SortDirection::Asc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&items), ["older-item"]);
    let last_turn = store
        .list_turns(turn_params(
            thread_id,
            None,
            1,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    let last_item = store
        .list_items(item_params(thread_id, None, None, 1, SortDirection::Desc))
        .await
        .unwrap();
    assert_eq!(
        store.resume_backwards_cursors(thread_id).await.unwrap(),
        (last_turn.backwards_cursor, last_item.backwards_cursor)
    );
    store.start_automatic_rollout_migration();
    store
        .read_thread_metadata_for_turn_page(thread_id)
        .await
        .unwrap();
    let mut events = [0; 256];
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    use std::io::Write;
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&predecessor_path)
            .unwrap(),
        " "
    )
    .unwrap();
    assert!(
        !super::has_complete_root_projection_for_resolved(&store, thread_id, resolved)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn descending_turns_include_uncertified_aggregate_projection_across_rotations() {
    use codex_protocol::items::AgentMessageContent;
    use codex_protocol::items::AgentMessageItem;
    use codex_protocol::items::TurnItem;
    use codex_protocol::items::UserMessageItem;
    use codex_protocol::models::MessagePhase;
    use codex_protocol::protocol::ItemCompletedEvent;
    use codex_protocol::user_input::UserInput;

    fn fill_ordinal_gap(path: &std::path::Path, start: u64, end: u64) {
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        for ordinal in start..end {
            let line = RolloutLine {
                timestamp: "2026-07-16T00:00:00.000Z".to_string(),
                ordinal: Some(ordinal),
                item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
            };
            writeln!(file, "{}", serde_json::to_string(&line).unwrap()).unwrap();
        }
    }

    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_ids = [ThreadId::new(), ThreadId::new(), ThreadId::new()];
    let mut history_base = None;
    for (index, predecessor_id) in predecessor_ids.iter().copied().enumerate() {
        let path = selected_rollout_path(home.path(), thread_id, predecessor_id);
        let mut next = history_base
            .as_ref()
            .map_or(0, |base: &HistoryPosition| base.end_ordinal_exclusive)
            + 1;
        write_rollout(&path, thread_id, history_base);
        let turns: &[(&str, u64, Option<u64>)] = match index {
            0 => &[("turn-1", 1, Some(2)), ("turn-2", 400, Some(401))],
            1 => &[("turn-3", 900, Some(901))],
            2 => &[("turn-4", 1800, Some(1801)), ("turn-5", 2813, None)],
            _ => unreachable!(),
        };
        for &(turn_id, start, completed) in turns {
            fill_ordinal_gap(&path, next, start);
            append_timeline_record(
                &path,
                start,
                RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                    client_turn_id: None,
                    turn_id: turn_id.to_string(),
                    root_turn_id: None,
                    turn_attribution: None,
                    trace_id: None,
                    started_at: Some(10),
                    model_context_window: None,
                    collaboration_mode_kind: Default::default(),
                })),
            );
            next = start + 1;
            if turn_id == "turn-5" {
                append_timeline_record(
                    &path,
                    next,
                    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                        content_token_count: None,
                        thread_id,
                        turn_id: turn_id.to_string(),
                        item: TurnItem::UserMessage(UserMessageItem {
                            id: "user-5".to_string(),
                            client_id: None,
                            content: vec![UserInput::Text {
                                text: "question".to_string(),
                                text_elements: Vec::new(),
                            }],
                        }),
                        started_at_ms: Some(1000),
                        completed_at_ms: 1100,
                    })),
                );
                next += 1;
            }
            if let Some(completed) = completed {
                fill_ordinal_gap(&path, next, completed);
                append_timeline_record(
                    &path,
                    completed,
                    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                        client_turn_id: None,
                        turn_id: turn_id.to_string(),
                        root_turn_id: None,
                        last_agent_message: None,
                        error: None,
                        started_at: Some(10),
                        completed_at: Some(20),
                        duration_ms: Some(10_000),
                        time_to_first_token_ms: None,
                    })),
                );
                next = completed + 1;
            }
        }
        fill_ordinal_gap(&path, next, [600, 1200, 3010][index]);
        history_base = Some(history_position(
            &path,
            predecessor_id,
            [600, 1200, 3010][index],
        ));
    }
    let root_path = rollout_path(home.path(), thread_id);
    write_rollout(&root_path, thread_id, history_base);
    fill_ordinal_gap(&root_path, 3011, 3703);
    let agent = |text: &str| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id,
            turn_id: "turn-5".to_string(),
            item: TurnItem::AgentMessage(AgentMessageItem {
                moderation: None,
                id: "agent-5".to_string(),
                file_environment: None,
                content: vec![AgentMessageContent::Text {
                    text: text.to_string(),
                }],
                phase: Some(MessagePhase::FinalAnswer),
                memory_citation: None,
                delivery: None,
                questions: None,
            }),
            started_at_ms: Some(1200),
            completed_at_ms: 1300,
        }))
    };
    append_timeline_record(&root_path, 3703, agent("initial answer"));
    append_timeline_record(
        &root_path,
        3704,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "turn-5".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    append_timeline_record(&root_path, 3705, agent("late answer"));

    select_rollout_path(&store, thread_id, root_path.clone()).await;
    let selected = store
        .state_db()
        .await
        .unwrap()
        .get_thread(thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(selected.rollout_path, root_path);

    let db = history_db(&store).await;
    for (turn_id, ordinal) in [
        ("turn-1", 1),
        ("turn-2", 400),
        ("turn-3", 900),
        ("turn-4", 1800),
        ("turn-5", 2813),
    ] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            "completed",
            None,
            None,
            None,
        )
        .await;
    }
    sqlx::query("UPDATE thread_turns SET started_at = 10, completed_at = 20, duration_ms = 10000 WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 3706)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
    .execute(db)
    .await
    .unwrap();
    for predecessor_id in predecessor_ids {
        let rows =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?")
                .bind(predecessor_id.to_string())
                .fetch_one(db)
                .await
                .unwrap();
        let checkpoints = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
        )
        .bind(predecessor_id.to_string())
        .fetch_one(db)
        .await
        .unwrap();
        assert_eq!((rows, checkpoints), (0, 0));
    }
    assert!(
        projection_state(&store, thread_id)
            .await
            .unwrap()
            .unwrap()
            .lineage_complete
    );

    let page = store
        .list_turns(turn_params(
            thread_id,
            None,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("list turns across same-thread rotations");
    assert_eq!(turn_ids(&page), ["turn-5", "turn-4", "turn-3"]);
    assert!(page.next_cursor.is_some());
    let older = store
        .list_turns(turn_params(
            thread_id,
            page.next_cursor,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("continue descending turns across same-thread rotations");
    assert_eq!(turn_ids(&older), ["turn-2", "turn-1"]);
    assert!(older.next_cursor.is_none());

    let summary = store
        .list_turns(turn_params(
            thread_id,
            None,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&summary), ["turn-5", "turn-4", "turn-3"]);
    assert_eq!(
        summary.turns[0]
            .items
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        ["user-5", "agent-5"]
    );
    assert!(
        serde_json::to_string(&summary.turns[0].items[1].payload)
            .unwrap()
            .contains("late answer")
    );
    assert_eq!(summary.turns[0].items[1].updated_at_ordinal, 3705);
    let summary_older = store
        .list_turns(turn_params(
            thread_id,
            summary.next_cursor,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&summary_older), ["turn-2", "turn-1"]);
    let stored_items =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_items WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .fetch_one(db)
            .await
            .unwrap();
    assert_eq!(stored_items, 0);

    let (turn_cursor, item_cursor) = store.resume_backwards_cursors(thread_id).await.unwrap();
    let turn_cursor = turn_cursor.expect("source-backed turn resume cursor");
    let item_cursor = item_cursor.expect("source-backed item resume cursor");
    assert_eq!(
        parse_cursor(Some(&turn_cursor), thread_id, thread_id, CursorScope::Turns)
            .unwrap()
            .unwrap()
            .rollout_ordinal,
        2813
    );
    assert_eq!(
        parse_cursor(
            Some(&item_cursor),
            thread_id,
            thread_id,
            CursorScope::ItemsByCreatedAtOrdinal
        )
        .unwrap()
        .unwrap()
        .rollout_ordinal,
        3703
    );
    let resumed = store
        .list_items(item_params(
            thread_id,
            Some("turn-5"),
            Some(item_cursor),
            100,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&resumed), ["agent-5", "user-5"]);

    // A second writer may also have left rows under a physical predecessor key.
    insert_turn(
        db,
        predecessor_ids[0],
        "turn-1",
        1,
        "completed",
        None,
        None,
        None,
    )
    .await;
    let old_path = selected_rollout_path(home.path(), thread_id, predecessor_ids[0]);
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 600)")
        .bind(predecessor_ids[0].to_string())
        .bind(-1 - i64::try_from(fs::metadata(old_path).unwrap().len()).unwrap())
        .execute(db).await.unwrap();
    let mixed = store
        .list_turns(turn_params(
            thread_id,
            None,
            3,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&mixed), ["turn-5", "turn-4", "turn-3"]);

    // An older writer can restore a positive checkpoint after changing a projected row.
    sqlx::query(
        "UPDATE thread_turns SET status = 'inProgress' WHERE thread_id = ? AND turn_id = 'turn-5'",
    )
    .bind(thread_id.to_string())
    .execute(db)
    .await
    .unwrap();
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
        .bind(thread_id.to_string()).execute(db).await.unwrap();

    let params = turn_params(
        thread_id,
        None,
        3,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let corrected = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(corrected.turns[0].status, StoredTurnStatus::Completed);
    let retained_status = sqlx::query_scalar::<_, String>(
        "SELECT status FROM thread_turns WHERE thread_id = ? AND turn_id = 'turn-5'",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(retained_status, "inProgress");
    sqlx::query(
        "UPDATE thread_turns SET status = 'completed' WHERE thread_id = ? AND turn_id = 'turn-5'",
    )
    .bind(thread_id.to_string())
    .execute(db)
    .await
    .unwrap();
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
        .bind(thread_id.to_string()).execute(db).await.unwrap();

    // A negative checkpoint does not make matching canonical turn records disappear.
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(-1 - i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
        .bind(thread_id.to_string()).execute(db).await.unwrap();
    assert_eq!(
        turn_ids(&store.list_turns(params.clone()).await.unwrap()),
        ["turn-5", "turn-4", "turn-3"]
    );

    sqlx::query("DELETE FROM thread_turns WHERE thread_id = ? AND turn_id = 'turn-4'")
        .bind(thread_id.to_string())
        .execute(db)
        .await
        .unwrap();
    assert_eq!(
        turn_ids(&store.list_turns(params.clone()).await.unwrap()),
        ["turn-5", "turn-4", "turn-3"]
    );
    let missing_row = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_turns WHERE thread_id = ? AND turn_id = 'turn-4'",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(missing_row, 0);
    insert_turn(db, thread_id, "turn-4", 1800, "completed", None, None, None).await;
    sqlx::query("UPDATE thread_turns SET started_at = 10, completed_at = 20, duration_ms = 10000 WHERE thread_id = ? AND turn_id = 'turn-4'")
        .bind(thread_id.to_string()).execute(db).await.unwrap();

    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_ids[1]);
    let original = fs::read_to_string(&predecessor).unwrap();
    let changed = original.replace("turn-3", "turn-x");
    assert_ne!(original, changed);
    assert_eq!(original.len(), changed.len());
    fs::write(&predecessor, changed).unwrap();
    assert_eq!(
        turn_ids(&store.list_turns(params.clone()).await.unwrap()),
        ["turn-5", "turn-4", "turn-x"]
    );
    fs::write(&predecessor, original).unwrap();

    let failure = codex_protocol::protocol::ErrorEvent {
        message: "synthetic failure".to_string(),
        codex_error_info: None,
        misalignment: None,
    };
    append_timeline_record(
        &root_path,
        3706,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "failed-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(30),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root_path,
        3707,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "failed-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: Some(failure.clone()),
            started_at: Some(30),
            completed_at: Some(40),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    insert_turn(
        db,
        thread_id,
        "failed-turn",
        3706,
        "failed",
        None,
        None,
        None,
    )
    .await;
    sqlx::query("UPDATE thread_turns SET started_at = 30, completed_at = 40, duration_ms = 10000, error_json = ? WHERE thread_id = ? AND turn_id = 'failed-turn'")
        .bind(serde_json::to_string(&codex_app_server_protocol::TurnError::from(failure)).unwrap())
        .bind(thread_id.to_string()).execute(db).await.unwrap();
    let failed_page = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(failed_page.turns[0].turn_id, "failed-turn");
    assert_eq!(failed_page.turns[0].status, StoredTurnStatus::Failed);
    assert_eq!(
        failed_page.turns[0].error.as_ref().unwrap().message,
        "synthetic failure"
    );
    fs::remove_file(&predecessor).unwrap();
    assert!(store.list_turns(params).await.is_err());
}

#[tokio::test]
async fn descending_aggregate_turns_exclude_attached_foreign_history() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout(&parent_path, parent, None);
    append_timeline_record(
        &parent_path,
        1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "foreign-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &parent_path,
        2,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "foreign-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    for ordinal in 3..6 {
        append_timeline_record(
            &parent_path,
            ordinal,
            RolloutItem::EventMsg(EventMsg::ShutdownComplete),
        );
    }
    let root_path = rollout_path(home.path(), child);
    write_rollout(
        &root_path,
        child,
        Some(history_position(&parent_path, parent, 6)),
    );
    let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&root_path)
        .await
        .unwrap()
        .0;
    let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
        panic!("root must start with metadata");
    };
    meta.meta.attached_thread = true;
    meta.meta.forked_from_id = Some(parent);
    meta.meta.forked_from_ordinal_exclusive = Some(6);
    fs::write(
        &root_path,
        format!("{}\n", serde_json::to_string(&lines[0]).unwrap()),
    )
    .unwrap();
    append_timeline_record(
        &root_path,
        7,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "child-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &root_path,
        8,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "child-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    let db = history_db(&store).await;
    insert_turn(db, child, "foreign-turn", 1, "completed", None, None, None).await;
    insert_turn(db, child, "child-turn", 7, "completed", None, None, None).await;
    sqlx::query("UPDATE thread_turns SET started_at = 10, completed_at = 20, duration_ms = 10000 WHERE thread_id = ?")
        .bind(child.to_string())
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 9)",
    )
    .bind(child.to_string())
    .bind(i64::try_from(fs::metadata(&root_path).unwrap().len()).unwrap())
    .execute(db)
    .await
    .unwrap();

    let page = store
        .list_turns(turn_params(
            child,
            None,
            10,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("list attached thread turns");
    assert_eq!(turn_ids(&page), ["child-turn"]);
}

#[cfg(unix)]
#[tokio::test]
async fn incomplete_or_changed_lineage_certificate_falls_back() {
    let (home, store, child_id, _parent, grandparent) = certified_split_fixture(false, true).await;
    let root_path = rollout_path(home.path(), child_id);
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
    fs::remove_file(&grandparent).unwrap();
    assert!(
        store
            .list_items(item_params(
                child_id,
                Some("split"),
                None,
                10,
                SortDirection::Desc
            ))
            .await
            .is_err()
    );

    let (home, store, child_id, _parent, grandparent) = certified_split_fixture(true, true).await;
    let root_path = rollout_path(home.path(), child_id);
    assert!(
        super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
    assert!(
        store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    let mut bytes = fs::read(&grandparent).unwrap();
    let index = bytes
        .windows(4)
        .position(|window| window == b"2026")
        .unwrap();
    bytes[index + 3] = b'7';
    fs::write(&grandparent, bytes).unwrap();
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
    assert!(
        !store
            .has_current_history_certificate(child_id)
            .await
            .unwrap()
    );
    fs::remove_file(&grandparent).unwrap();
    assert!(
        store
            .list_items(item_params(
                child_id,
                Some("split"),
                None,
                10,
                SortDirection::Desc
            ))
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn lineage_certificate_rejects_missing_staged_rows_and_invalid_proof() {
    let (home, store, child_id, _parent, _grandparent) = certified_split_fixture(true, false).await;
    let root_path = rollout_path(home.path(), child_id);
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );

    let (home, store, child_id, _parent, _grandparent) = certified_split_fixture(true, true).await;
    let root_path = rollout_path(home.path(), child_id);
    let db = history_db(&store).await;
    sqlx::query("UPDATE frodex_history_lineage_proofs SET proof_json = '{}' WHERE root_id = ?")
        .bind(child_id.to_string())
        .execute(db)
        .await
        .unwrap();
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );

    let (home, store, child_id, parent, _grandparent) = certified_split_fixture(true, true).await;
    let root_path = rollout_path(home.path(), child_id);
    let db = history_db(&store).await;
    sqlx::query(
        "DELETE FROM frodex_history_lineage_proof_sources WHERE root_id = ? AND source_id = ?",
    )
    .bind(child_id.to_string())
    .bind(parent.to_string())
    .execute(db)
    .await
    .unwrap();
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );

    let (home, store, child_id, _parent, _grandparent) = certified_split_fixture(true, true).await;
    let root_path = rollout_path(home.path(), child_id);
    let db = history_db(&store).await;
    sqlx::query("DROP TRIGGER frodex_lineage_proof_thread_items_insert")
        .execute(db)
        .await
        .unwrap();
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn external_sqlite_writer_invalidates_lineage_certificate() {
    let (home, store, child_id, parent, _grandparent) = certified_split_fixture(true, true).await;
    let root_path = rollout_path(home.path(), child_id);
    assert!(
        super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
    let coordinator = std::sync::Arc::new(codex_rollout::WriterLockCoordinator::new(home.path()));
    let _writer = coordinator
        .acquire(parent)
        .expect("reserve the historical writer lock");
    let history_db = history_db(&store).await;
    let mut snapshot = history_db.begin().await.unwrap();
    let bound = super::super::projection_certificate::certified_item_lower_bound(
        &mut snapshot,
        child_id,
        &root_path,
        "split",
    )
    .await
    .unwrap()
    .expect("complete lineage proof");
    assert_eq!(bound.minimum, Some(5));
    let external_pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .unwrap();
    let mut old_writer = external_pool.begin().await.unwrap();
    let (item_type, item_json) = fixture_item("later-item");
    sqlx::query(
        "INSERT INTO thread_items (thread_id, turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, item_type, item_json) VALUES (?, 'split', 'later-item', 6, 6, 6000, ?, ?)",
    )
    .bind(parent.to_string())
    .bind(item_type)
    .bind(item_json)
    .execute(&mut *old_writer)
    .await
    .unwrap();
    // A pre-certificate writer may restore its positive checkpoint in the same transaction.
    sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(i64::try_from(fs::metadata(rollout_path(home.path(), parent)).unwrap().len()).unwrap())
        .bind(parent.to_string())
        .execute(&mut *old_writer)
        .await
        .unwrap();
    old_writer.commit().await.unwrap();
    let rows_in_snapshot = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_items WHERE thread_id = ? AND turn_id = 'split'",
    )
    .bind(parent.to_string())
    .fetch_one(&mut *snapshot)
    .await
    .unwrap();
    assert_eq!(rows_in_snapshot, 1);
    assert!(bound.files_unchanged().await);
    snapshot.commit().await.unwrap();
    assert!(
        !super::super::certificate_is_current(&store, child_id, &root_path)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn descending_pages_stop_in_the_parent_even_when_resuming_there() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root = ThreadId::default();
    let parent = ThreadId::default();
    let root_path = rollout_path(home.path(), root);
    let parent_path = rollout_path(home.path(), parent);
    write_rollout_with_end(
        &root_path, root, /*history_base*/ None, /*next_ordinal*/ 4,
    );
    write_rollout_with_end(
        &parent_path,
        parent,
        Some(history_position(
            &root_path, root, /*end_ordinal_exclusive*/ 3,
        )),
        /*next_ordinal*/ 12,
    );
    write_rollout_with_end(
        &rollout_path(home.path(), child),
        child,
        Some(history_position(
            &parent_path,
            parent,
            /*end_ordinal_exclusive*/ 13,
        )),
        /*next_ordinal*/ 4,
    );
    let db = history_db(&store).await;
    for (id, turn_id, ordinal) in [
        (root, "child", 1),
        (parent, "oldest", 4),
        (parent, "older", 5),
        (parent, "child", 7),
        (parent, "middle", 9),
        (parent, "newest", 11),
        (child, "child", 14),
    ] {
        insert_turn(
            db,
            id,
            turn_id,
            ordinal,
            if id == child {
                "interrupted"
            } else {
                "completed"
            },
            /*error_json*/ None,
            (id == root).then_some("item-1"),
            /*final_agent_item_id*/ None,
        )
        .await;
        insert_item(db, id, turn_id, &format!("item-{ordinal}"), ordinal + 1).await;
    }

    let mut turns = turn_params(
        child,
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    // The leaf and parent fill the page, but only the grandparent has the original summary.
    let summary = store
        .list_turns(ListTurnsParams {
            items_view: StoredTurnItemsView::Summary,
            page_size: 1,
            ..turns.clone()
        })
        .await
        .unwrap();
    assert_eq!(
        summary.turns[0].items,
        [expected_item("child", "item-1", /*rollout_ordinal*/ 2)]
    );

    fs::remove_file(root_path).unwrap();
    let first = store.list_turns(turns.clone()).await.unwrap();
    assert_eq!(turn_ids(&first), ["child", "newest"]);
    turns.cursor = Some(first.next_cursor.unwrap());
    let second = store.list_turns(turns).await.unwrap();
    // The cursor skipped the leaf, but its copy of "child" must still shadow the parent's.
    assert_eq!(turn_ids(&second), ["middle", "older"]);
    assert!(second.next_cursor.is_some());

    let mut items = item_params(
        child,
        /*turn_id*/ None,
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Desc,
    );
    let first = store.list_items(items.clone()).await.unwrap();
    assert_eq!(item_ids(&first), ["item-14", "item-11"]);
    items.position = Some(ListItemsPosition::Cursor(first.next_cursor.unwrap()));
    let second = store.list_items(items).await.unwrap();
    assert_eq!(item_ids(&second), ["item-9", "item-7"]);
    assert!(second.next_cursor.is_some());
}

#[tokio::test]
async fn post_adoption_stock_checkpoint_can_restore_positive_completeness() {
    let home = TempDir::new().expect("temp dir");
    let pool = codex_state::open_thread_history_db(&test_config(home.path()).sqlite)
        .await
        .expect("open stock thread history database");
    for statement in [
        "INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status) VALUES ('stock', 'turn', 1, 'inProgress')",
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES ('stock', 42, 2)",
    ] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .expect("seed stock projection");
    }
    super::super::ensure_projection_integrity_triggers(&pool)
        .await
        .expect("adopt stock checkpoint");
    let adopted = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = 'stock'",
    )
    .fetch_one(&pool)
    .await
    .expect("read adopted checkpoint");
    assert_eq!(adopted, -43);

    // Stock .156 writes a positive active-rollout checkpoint after its row updates. All six
    // guards remain installed, so subsequent adoption cannot distinguish this stock writer.
    let mut transaction = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .expect("start stock writer transaction");
    for statement in [
        "UPDATE thread_turns SET status = 'completed' WHERE thread_id = 'stock'",
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = 84, next_rollout_ordinal = 3 WHERE thread_id = 'stock'",
    ] {
        sqlx::query(statement)
            .execute(&mut *transaction)
            .await
            .expect("write stock projection");
    }
    transaction.commit().await.expect("commit stock projection");
    super::super::ensure_projection_integrity_triggers(&pool)
        .await
        .expect("reopen adopted projection database");
    let checkpoint = sqlx::query_as::<_, (i64, i64)>(
        "SELECT next_rollout_byte_offset, next_rollout_ordinal FROM thread_history_projection_state WHERE thread_id = 'stock'",
    )
    .fetch_one(&pool)
    .await
    .expect("read post-adoption stock checkpoint");
    assert_eq!(checkpoint, (84, 3));
}

#[tokio::test]
async fn list_turns_pages_projected_rows_and_applies_item_views() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    for (turn_id, ordinal, status, error, first_user, final_agent) in [
        (
            "turn-1",
            10,
            "completed",
            None,
            Some("user-1"),
            Some("agent-1"),
        ),
        (
            "turn-2",
            20,
            "failed",
            Some(
                r#"{"message":"turn failed","codexErrorInfo":"serverOverloaded","additionalDetails":"retry later"}"#,
            ),
            None,
            None,
        ),
        ("turn-3", 30, "inProgress", None, Some("future"), None),
    ] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            status,
            error,
            first_user,
            final_agent,
        )
        .await;
    }
    sqlx::query("UPDATE thread_turns SET root_turn_id = 'root-1' WHERE thread_id = ? AND turn_id IN ('turn-1', 'turn-3')")
        .bind(thread_id.to_string())
        .execute(db)
        .await
        .expect("record known causal roots");
    for (turn_id, item_id, ordinal) in [
        ("turn-1", "user-1", 11),
        ("turn-1", "middle-1", 12),
        ("turn-1", "agent-1", 13),
        ("turn-3", "future", 31),
    ] {
        insert_item(db, thread_id, turn_id, item_id, ordinal).await;
    }

    // Lookahead rows may contain a future item type. Decode only the requested page.
    sqlx::query(
        r#"UPDATE thread_items SET item_json = '{"type":"futureItem","id":"future"}' WHERE item_id = 'future'"#,
    )
    .execute(db)
    .await
    .unwrap();
    let mut turns = turn_params(
        thread_id,
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Asc,
        StoredTurnItemsView::Summary,
    );
    let first_page = store
        .list_turns(turns.clone())
        .await
        .expect("first turns page");
    assert_eq!(turn_ids(&first_page), vec!["turn-1", "turn-2"]);
    assert_eq!(
        first_page
            .turns
            .iter()
            .map(|turn| turn.root_turn_id.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("root-1"), None],
    );
    assert_eq!(
        first_page.turns[0].items,
        vec![
            expected_item("turn-1", "user-1", /*rollout_ordinal*/ 11),
            expected_item("turn-1", "agent-1", /*rollout_ordinal*/ 13),
        ]
    );
    assert_eq!(
        first_page.turns[1].error,
        Some(StoredTurnError {
            message: "turn failed".to_string(),
            codex_error_info: Some(CodexErrorInfo::ServerOverloaded),
            additional_details: Some("retry later".to_string()),
        })
    );
    turns.cursor = first_page.next_cursor;
    assert!(store.list_turns(turns.clone()).await.is_err());
    turns.items_view = StoredTurnItemsView::NotLoaded;
    let second_page = store.list_turns(turns).await.expect("second turns page");
    assert_eq!(turn_ids(&second_page), vec!["turn-3"]);
    assert_eq!(second_page.turns[0].root_turn_id.as_deref(), Some("root-1"));
    assert_eq!(second_page.turns[0].items, Vec::new());
    assert_eq!(second_page.turns[0].status, StoredTurnStatus::InProgress);
    let backwards_page = store
        .list_turns(turn_params(
            thread_id,
            second_page.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("backwards turns page");
    assert_eq!(turn_ids(&backwards_page), vec!["turn-3", "turn-2"]);

    for mut items in [
        item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 3,
            SortDirection::Asc,
        ),
        ListItemsParams {
            page_size: 3,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        },
    ] {
        let page = store.list_items(items.clone()).await.unwrap();
        assert_eq!(item_ids(&page), ["user-1", "middle-1", "agent-1"]);
        items.position = Some(ListItemsPosition::Cursor(page.next_cursor.unwrap()));
        assert!(store.list_items(items).await.is_err());
    }
}

#[tokio::test]
async fn indexed_paginated_reads_do_not_traverse_same_thread_segments() {
    assert_indexed_paginated_segment_count(/*segment_count*/ 1_025).await;
}

#[tokio::test]
async fn indexed_paginated_reads_remain_bounded_across_ten_thousand_segments() {
    assert_indexed_paginated_segment_count(/*segment_count*/ 10_001).await;
}

#[tokio::test]
async fn indexed_paginated_reads_trust_current_projection_for_immutable_predecessors() {
    assert_indexed_paginated_segment_count_with_missing_predecessor(
        /*segment_count*/ 4, /*remove_projected_predecessor*/ true,
    )
    .await;
}

#[tokio::test]
async fn fork_marked_projection_requires_ancestry_without_history_base() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let active_path = write_projected_same_thread_segments(home.path(), thread_id, 2);
    let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&active_path)
        .await
        .expect("read active segment")
        .0;
    let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
        panic!("active segment must start with metadata");
    };
    // Older fork headers lack history_base and must use the ancestry-validating fallback.
    meta.meta.forked_from_id = Some(ThreadId::new());
    meta.meta.history_base = None;
    let predecessor = match &mut lines[1].item {
        RolloutItem::RolloutReference(reference) => {
            // The bounded-read fixture uses a placeholder filename because it never resolves
            // predecessors. This test exercises resolution and needs a canonical rollout name.
            let path = reference
                .rollout_path
                .with_file_name(active_path.file_name().expect("rollout filename"));
            fs::rename(&reference.rollout_path, &path).expect("name resolvable predecessor");
            reference.rollout_path = path.clone();
            path
        }
        _ => panic!("active segment must retain its predecessor reference"),
    };
    let mut encoded = Vec::new();
    for line in &lines {
        serde_json::to_writer(&mut encoded, line).expect("encode active record");
        encoded.push(b'\n');
    }
    fs::write(&active_path, &encoded).expect("write old fork header");
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(encoded.len()).expect("byte offset"))
    .bind(i64::try_from(lines.last().expect("last record").ordinal.expect("ordinal") + 1).expect("next ordinal"))
    .execute(history_db(&store).await)
    .await
    .expect("seed complete projection checkpoint");
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("valid ancestry")
    );

    fs::remove_file(predecessor).expect("remove required predecessor");
    store
        .has_history_projection(thread_id)
        .await
        .expect_err("a complete fallback checkpoint does not authenticate missing ancestry");
}

#[tokio::test]
async fn indexed_paginated_cursor_pages_never_open_projected_predecessors() {
    assert_indexed_cursor_pages_ignore_missing_predecessors(ThreadHistoryMode::Paginated).await;
}

#[tokio::test]
async fn indexed_legacy_cursor_pages_never_open_projected_predecessors() {
    assert_indexed_cursor_pages_ignore_missing_predecessors(ThreadHistoryMode::Legacy).await;
}

async fn assert_indexed_cursor_pages_ignore_missing_predecessors(history_mode: ThreadHistoryMode) {
    const SEGMENT_COUNT: usize = 65;
    const TURN_COUNT: usize = 6;

    let (home, store, thread_id) = store_with_mode(history_mode).await;
    let active_path = write_projected_same_thread_segments_with_mode(
        home.path(),
        thread_id,
        SEGMENT_COUNT,
        history_mode,
    );
    let db = history_db(&store).await;
    let next_ordinal = i64::try_from(SEGMENT_COUNT).expect("segment count fits ordinal") * 4;

    for index in 0..TURN_COUNT {
        let segment_index = SEGMENT_COUNT - TURN_COUNT + index;
        let ordinal = i64::try_from(segment_index).expect("turn segment fits ordinal") * 4;
        let turn_id = format!("turn-{index}");
        let user_id = format!("user-{index}");
        let agent_id = format!("agent-{index}");
        insert_turn(
            db,
            thread_id,
            turn_id.as_str(),
            ordinal,
            "completed",
            /*error_json*/ None,
            Some(user_id.as_str()),
            Some(agent_id.as_str()),
        )
        .await;
        insert_item(
            db,
            thread_id,
            turn_id.as_str(),
            user_id.as_str(),
            ordinal + 1,
        )
        .await;
        insert_item(
            db,
            thread_id,
            turn_id.as_str(),
            agent_id.as_str(),
            ordinal + 2,
        )
        .await;
    }
    sqlx::query("UPDATE thread_turns SET root_turn_id = 'causal-root' WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(db)
        .await
        .expect("retain turn ancestry in indexed rows before publishing completeness");
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(
        i64::try_from(
            fs::metadata(active_path.as_path())
                .expect("active segment metadata")
                .len(),
        )
        .expect("active segment length fits SQLite integer"),
    )
    .bind(next_ordinal)
    .execute(db)
    .await
    .expect("publish current projected history after its rows");

    let immutable_directory = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string());
    let mut deleted_predecessors = 0;
    for segment in fs::read_dir(immutable_directory).expect("list immutable predecessor segments") {
        let segment = segment.expect("read immutable segment directory");
        fs::remove_file(segment.path().join("segment.jsonl"))
            .expect("remove already projected immutable predecessor");
        deleted_predecessors += 1;
    }
    assert_eq!(deleted_predecessors, SEGMENT_COUNT - 1);
    assert!(
        store.resolve_rollout_lineage(thread_id).await.is_err(),
        "the deleted predecessors must reject any complete physical lineage traversal"
    );

    let first_turn_page = indexed_projected_turn_page(
        &store,
        history_mode,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await;
    assert_eq!(turn_ids(&first_turn_page), vec!["turn-5", "turn-4"]);
    assert!(
        first_turn_page
            .turns
            .iter()
            .all(|turn| turn.root_turn_id.as_deref() == Some("causal-root"))
    );
    assert_eq!(
        first_turn_page.turns[0].items,
        vec![
            expected_item("turn-5", "user-5", /*rollout_ordinal*/ 257),
            expected_item("turn-5", "agent-5", /*rollout_ordinal*/ 258),
        ]
    );

    let older_turn_page = indexed_projected_turn_page(
        &store,
        history_mode,
        turn_params(
            thread_id,
            first_turn_page.next_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ),
    )
    .await;
    assert_eq!(turn_ids(&older_turn_page), vec!["turn-3", "turn-2"]);
    assert!(
        older_turn_page
            .turns
            .iter()
            .all(|turn| turn.root_turn_id.as_deref() == Some("causal-root"))
    );
    assert!(older_turn_page.turns[0].items.is_empty());

    let oldest_turn_page = indexed_projected_turn_page(
        &store,
        history_mode,
        turn_params(
            thread_id,
            older_turn_page.next_cursor.clone(),
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await;
    assert_eq!(turn_ids(&oldest_turn_page), vec!["turn-1", "turn-0"]);
    assert!(oldest_turn_page.next_cursor.is_none());

    let backwards_turn_page = indexed_projected_turn_page(
        &store,
        history_mode,
        turn_params(
            thread_id,
            older_turn_page.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ),
    )
    .await;
    assert_eq!(turn_ids(&backwards_turn_page), vec!["turn-3", "turn-4"]);

    let first_item_page = indexed_projected_item_page(
        &store,
        history_mode,
        item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 3,
            SortDirection::Asc,
        ),
    )
    .await;
    assert_eq!(
        item_ids(&first_item_page),
        vec!["user-0", "agent-0", "user-1"]
    );

    let second_item_page = indexed_projected_item_page(
        &store,
        history_mode,
        item_params(
            thread_id,
            /*turn_id*/ None,
            first_item_page.next_cursor,
            /*page_size*/ 3,
            SortDirection::Asc,
        ),
    )
    .await;
    assert_eq!(
        item_ids(&second_item_page),
        vec!["agent-1", "user-2", "agent-2"]
    );

    let backwards_item_page = indexed_projected_item_page(
        &store,
        history_mode,
        item_params(
            thread_id,
            /*turn_id*/ None,
            second_item_page.backwards_cursor,
            /*page_size*/ 3,
            SortDirection::Desc,
        ),
    )
    .await;
    assert_eq!(
        item_ids(&backwards_item_page),
        vec!["agent-1", "user-1", "agent-0"]
    );

    let first_turn_items = indexed_projected_item_page(
        &store,
        history_mode,
        item_params(
            thread_id,
            Some("turn-4"),
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
        ),
    )
    .await;
    assert_eq!(item_ids(&first_turn_items), vec!["user-4"]);

    let second_turn_items = indexed_projected_item_page(
        &store,
        history_mode,
        item_params(
            thread_id,
            Some("turn-4"),
            first_turn_items.next_cursor,
            /*page_size*/ 1,
            SortDirection::Asc,
        ),
    )
    .await;
    assert_eq!(item_ids(&second_turn_items), vec!["agent-4"]);
    assert!(second_turn_items.next_cursor.is_none());

    for (item_id, direction, expected) in [
        ("user-4", SortDirection::Asc, "agent-4"),
        ("agent-4", SortDirection::Desc, "user-4"),
    ] {
        let mut params = item_params(
            thread_id,
            Some("turn-4"),
            /*cursor*/ None,
            /*page_size*/ 1,
            direction,
        );
        params.position = Some(ListItemsPosition::ItemAnchor {
            item_id: item_id.to_string(),
        });
        let page = indexed_projected_item_page(&store, history_mode, params).await;
        assert_eq!(item_ids(&page), vec![expected]);
    }

    if history_mode == ThreadHistoryMode::Legacy {
        let latest_turn_page = list_segmented_legacy_turns(
            &store,
            turn_params(
                thread_id,
                /*cursor*/ None,
                /*page_size*/ 1,
                SortDirection::Desc,
                StoredTurnItemsView::Summary,
            ),
        )
        .await
        .expect("read current indexed legacy projection")
        .expect("complete legacy projection remains available");
        assert_eq!(turn_ids(&latest_turn_page), vec!["turn-5"]);
    }

    fs::OpenOptions::new()
        .append(true)
        .open(active_path.as_path())
        .expect("open active projected segment")
        .write_all(b"\n")
        .expect("invalidate active projection checkpoint");

    let params = turn_params(
        thread_id,
        /*cursor*/ None,
        /*page_size*/ 1,
        SortDirection::Desc,
        StoredTurnItemsView::Summary,
    );
    match history_mode {
        ThreadHistoryMode::Paginated => {
            let error = store
                .list_turns(params)
                .await
                .expect_err("stale paginated projection must inspect the missing predecessor");
            assert!(
                error.to_string().contains("rollout reference")
                    || error.to_string().contains("referenced rollout"),
                "stale paginated projection must reject missing immutable history: {error}"
            );
        }
        ThreadHistoryMode::Legacy => {
            let page = list_existing_segmented_legacy_turns(&store, params)
                .await
                .expect("inspect stale legacy projection");
            assert!(
                page.is_none(),
                "a stale legacy projection must not expose outdated indexed turns"
            );
        }
    }
}

async fn indexed_projected_turn_page(
    store: &LocalThreadStore,
    history_mode: ThreadHistoryMode,
    params: ListTurnsParams,
) -> TurnPage {
    match history_mode {
        ThreadHistoryMode::Paginated => store
            .list_turns(params)
            .await
            .expect("read projected paginated turn page"),
        ThreadHistoryMode::Legacy => list_existing_segmented_legacy_turns(store, params)
            .await
            .expect("read projected legacy turn page")
            .expect("complete legacy projection remains available"),
    }
}

async fn indexed_projected_item_page(
    store: &LocalThreadStore,
    history_mode: ThreadHistoryMode,
    params: ListItemsParams,
) -> ItemPage {
    match history_mode {
        ThreadHistoryMode::Paginated => store
            .list_items(params)
            .await
            .expect("read projected paginated item page"),
        ThreadHistoryMode::Legacy => list_segmented_legacy_items(store, params)
            .await
            .expect("read projected legacy item page")
            .expect("complete legacy projection remains available"),
    }
}

async fn assert_indexed_paginated_segment_count(segment_count: usize) {
    assert_indexed_paginated_segment_count_with_missing_predecessor(
        segment_count,
        /*remove_projected_predecessor*/ false,
    )
    .await;
}

async fn assert_indexed_paginated_segment_count_with_missing_predecessor(
    segment_count: usize,
    remove_projected_predecessor: bool,
) {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let active_path = write_projected_same_thread_segments(home.path(), thread_id, segment_count);
    let db = history_db(&store).await;
    let newest_ordinal = i64::try_from(segment_count).expect("segment count fits ordinal") * 4;

    insert_turn(
        db,
        thread_id,
        "newest-turn",
        newest_ordinal,
        "completed",
        /*error_json*/ None,
        Some("newest-user"),
        Some("newest-agent"),
    )
    .await;
    insert_item(
        db,
        thread_id,
        "newest-turn",
        "newest-user",
        newest_ordinal + 1,
    )
    .await;
    insert_item(
        db,
        thread_id,
        "newest-turn",
        "newest-agent",
        newest_ordinal + 2,
    )
    .await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(
        i64::try_from(
            fs::metadata(active_path.as_path())
                .expect("active metadata")
                .len(),
        )
        .expect("byte offset"),
    )
    .bind(newest_ordinal + 3)
    .execute(db)
    .await
    .expect("seed current projection checkpoint");

    if remove_projected_predecessor {
        let segment_directory = fs::read_dir(
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string()),
        )
        .expect("list projected immutable segments")
        .next()
        .expect("projected immutable predecessor")
        .expect("read projected immutable predecessor")
        .path();
        fs::remove_file(segment_directory.join("segment.jsonl"))
            .expect("remove already projected immutable predecessor");
    }

    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("indexed same-thread history projection"),
        "an indexed projected thread must not resolve all immutable predecessors"
    );

    let turns = store
        .list_turns(turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .expect("indexed latest turn beyond the physical segment limit");
    assert_eq!(turn_ids(&turns), vec!["newest-turn"]);
    assert_eq!(turns.turns[0].items.len(), 2);

    let items = store
        .list_items(item_params(
            thread_id,
            Some("newest-turn"),
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("indexed latest items beyond the physical segment limit");
    assert_eq!(item_ids(&items), vec!["newest-user", "newest-agent"]);

    if remove_projected_predecessor {
        fs::OpenOptions::new()
            .append(true)
            .open(active_path.as_path())
            .expect("open active projected segment")
            .write_all(b"\n")
            .expect("invalidate active projection checkpoint");
        let error = store
            .list_turns(turn_params(
                thread_id,
                /*cursor*/ None,
                /*page_size*/ 1,
                SortDirection::Desc,
                StoredTurnItemsView::Summary,
            ))
            .await
            .expect_err("stale projection must validate the missing immutable predecessor");
        assert!(
            error.to_string().contains("rollout reference")
                || error.to_string().contains("referenced rollout"),
            "stale projected history must reject missing immutable predecessors: {error}"
        );
    }
}

#[tokio::test]
async fn list_items_pages_whole_thread_and_per_turn_rows() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    for (turn_id, ordinal) in [("turn-1", 10), ("turn-2", 20)] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            "completed",
            /*error_json*/ None,
            /*first_user_item_id*/ None,
            /*final_agent_item_id*/ None,
        )
        .await;
    }
    for (turn_id, item_id, ordinal) in [
        ("turn-1", "item-1", 11),
        ("turn-1", "item-2", 12),
        ("turn-2", "item-3", 21),
        ("turn-2", "item-4", 22),
        ("turn-2", "item-5", 23),
    ] {
        insert_item(db, thread_id, turn_id, item_id, ordinal).await;
    }

    let first_page = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("first item page");
    assert_eq!(
        first_page.items,
        vec![
            expected_item("turn-1", "item-1", /*rollout_ordinal*/ 11),
            expected_item("turn-1", "item-2", /*rollout_ordinal*/ 12),
        ]
    );
    let second_page = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            first_page.next_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("second item page");
    assert_eq!(item_ids(&second_page), vec!["item-3", "item-4"]);
    let backwards_page = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            second_page.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
        ))
        .await
        .expect("backwards item page");
    assert_eq!(item_ids(&backwards_page), vec!["item-3", "item-2"]);

    let turn_page = store
        .list_items(item_params(
            thread_id,
            Some("turn-2"),
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
        ))
        .await
        .expect("turn item page");
    assert_eq!(item_ids(&turn_page), vec!["item-5", "item-4"]);
    let whole_thread_from_turn_cursor = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            turn_page.backwards_cursor.clone(),
            /*page_size*/ 2,
            SortDirection::Desc,
        ))
        .await
        .expect("whole-thread page from turn cursor");
    assert_eq!(
        item_ids(&whole_thread_from_turn_cursor),
        vec!["item-5", "item-4"]
    );
    let next_turn_page = store
        .list_items(item_params(
            thread_id,
            Some("turn-2"),
            turn_page.next_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
        ))
        .await
        .expect("next turn item page");
    assert_eq!(item_ids(&next_turn_page), vec!["item-3"]);
}

#[tokio::test]
async fn item_anchors_page_exclusively_while_the_turn_grows() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    insert_turn(
        db,
        thread_id,
        "turn",
        /*rollout_ordinal*/ 1,
        "inProgress",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    for (id, ordinal) in [
        ("one", 2),
        ("two", 3),
        ("anchor", 4),
        ("four", 5),
        ("five", 6),
    ] {
        insert_item(db, thread_id, "turn", id, ordinal).await;
    }
    insert_item(
        db,
        thread_id,
        "other-turn",
        "anchor",
        /*rollout_ordinal*/ 8,
    )
    .await;
    for (direction, expected) in [
        (SortDirection::Asc, vec!["four", "five", "new"]),
        (SortDirection::Desc, vec!["two", "one"]),
    ] {
        let mut params = item_params(
            thread_id,
            Some("turn"),
            /*cursor*/ None,
            /*page_size*/ 1,
            direction,
        );
        params.position = Some(ListItemsPosition::ItemAnchor {
            item_id: "anchor".to_string(),
        });
        let first = store.list_items(params.clone()).await.expect("anchor page");
        assert_eq!(item_ids(&first), vec![expected[0]]);
        if direction == SortDirection::Asc {
            insert_item(db, thread_id, "turn", "new", /*rollout_ordinal*/ 7).await;
        }
        let mut ids = vec![first.items[0].item_id.clone()];
        params.position = first.next_cursor.map(ListItemsPosition::Cursor);
        while params.position.is_some() {
            let page = store
                .list_items(params.clone())
                .await
                .expect("continuation");
            ids.extend(page.items.into_iter().map(|item| item.item_id));
            params.position = page.next_cursor.map(ListItemsPosition::Cursor);
        }
        assert_eq!(ids, expected);
        params.position = first.backwards_cursor.map(ListItemsPosition::Cursor);
        params.sort_direction = match direction {
            SortDirection::Asc => SortDirection::Desc,
            SortDirection::Desc => SortDirection::Asc,
        };
        let backwards = store.list_items(params).await.expect("reverse page");
        assert_eq!(item_ids(&backwards), vec![expected[0]]);
    }
    for (id, direction) in [("one", SortDirection::Desc), ("new", SortDirection::Asc)] {
        let mut params = item_params(
            thread_id,
            Some("turn"),
            /*cursor*/ None,
            /*page_size*/ 2,
            direction,
        );
        params.position = Some(ListItemsPosition::ItemAnchor {
            item_id: id.to_string(),
        });
        let page = store.list_items(params).await.expect("edge anchor");
        assert!(page.items.is_empty());
        assert_eq!((page.next_cursor, page.backwards_cursor), (None, None));
    }
}

#[tokio::test]
async fn item_anchors_require_creation_order_without_an_update_boundary() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    insert_item(
        history_db(&store).await,
        thread_id,
        "turn",
        "anchor",
        /*rollout_ordinal*/ 1,
    )
    .await;
    for (sort_key, after_updated_at_ordinal, before_updated_at_ordinal) in [
        (ItemSortKey::UpdatedAtOrdinal, None, None),
        (ItemSortKey::CreatedAtOrdinal, Some(0), None),
        (ItemSortKey::CreatedAtOrdinal, None, Some(2)),
    ] {
        let params = ListItemsParams {
            position: Some(ListItemsPosition::ItemAnchor {
                item_id: "anchor".to_string(),
            }),
            sort_key,
            after_updated_at_ordinal,
            before_updated_at_ordinal,
            ..item_params(
                thread_id,
                Some("turn"),
                /*cursor*/ None,
                /*page_size*/ 1,
                SortDirection::Asc,
            )
        };
        let error = store
            .list_items(params)
            .await
            .expect_err("invalid anchor paging mode");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { message }
            if message == "item anchors require creation-order paging without an update boundary"));
    }
}

#[tokio::test]
async fn item_anchors_reject_items_outside_the_requested_scope() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    insert_item(
        db,
        thread_id,
        "other-turn",
        "other-turn-item",
        /*rollout_ordinal*/ 2,
    )
    .await;
    insert_item(
        db,
        ThreadId::default(),
        "turn",
        "other-thread-item",
        /*rollout_ordinal*/ 2,
    )
    .await;
    for anchor in ["", "unknown", "other-turn-item", "other-thread-item"] {
        let mut params = item_params(
            thread_id,
            Some("turn"),
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
        );
        params.position = Some(ListItemsPosition::ItemAnchor {
            item_id: anchor.to_string(),
        });
        let error = store.list_items(params).await.expect_err("invalid anchor");
        assert!(
            matches!(error, ThreadStoreError::InvalidRequest { message } if message == "cursor.itemId does not identify an item in the requested history scope")
        );
    }
}

#[tokio::test]
async fn item_anchors_reject_developer_messages_hidden_by_fork_filters() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root_id = ThreadId::new();
    let db = history_db(&store).await;
    for (item_id, ordinal) in [("before", 2), ("hidden", 3), ("after", 4)] {
        insert_item(db, root_id, "turn", item_id, ordinal).await;
    }
    let hidden_response = ResponseItem::Message {
        id: None,
        role: "developer".to_string(),
        content: vec![ContentItem::InputText {
            text: "parent-only instructions".to_string(),
        }],
        phase: None,
        status: None,
        encrypted_content: None,
        internal_chat_message_metadata_passthrough: None,
    };
    // RawResponseItem is deserialize-only; seed the legacy stored JSON directly.
    let hidden = serde_json::json!({
        "type": "rawResponseItem",
        "id": "hidden",
        "item": serde_json::to_value(&hidden_response).expect("serialize developer response"),
    });
    assert_eq!(
        serde_json::from_value::<ThreadItemPayload>(hidden.clone())
            .expect("decode legacy raw item"),
        ThreadItemPayload::RawResponseItem {
            id: "hidden".to_string(),
            item: hidden_response,
        }
    );
    sqlx::query(
        "UPDATE thread_items SET item_type = ?, item_json = ? WHERE thread_id = ? AND item_id = ?",
    )
    .bind("rawResponseItem")
    .bind(serde_json::to_string(&hidden).expect("serialize filtered developer message"))
    .bind(root_id.to_string())
    .bind("hidden")
    .execute(db)
    .await
    .expect("project filtered developer message");
    let lineage = RolloutLineage::from_segments(
        child_id,
        child_id,
        rollout_path(home.path(), child_id),
        vec![
            RolloutLineageSegment {
                thread_id: root_id,
                rollout_id: root_id,
                segment_id: None,
                rollout_path: rollout_path(home.path(), root_id),
                start_ordinal: 0,
                physical_start_ordinal: 0,
                history_page_visible: true,
                history_page_start: None,
                end_ordinal_exclusive: Some(5),
                jsonl_end_byte_offset: None,
                end_byte_offset: None,
                byte_boundary_recorded: false,
                physical_size: None,
                filter_texts: vec!["parent-only instructions".to_string()],
                goal_supervisor_provenance: Default::default(),
                uses_history_base: false,
                uses_fork_boundary: false,
            },
            RolloutLineageSegment {
                thread_id: child_id,
                rollout_id: child_id,
                segment_id: None,
                rollout_path: rollout_path(home.path(), child_id),
                start_ordinal: 5,
                physical_start_ordinal: 5,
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
                uses_fork_boundary: true,
            },
        ],
    );
    let mut params = item_params(
        child_id,
        Some("turn"),
        /*cursor*/ None,
        /*page_size*/ 3,
        SortDirection::Asc,
    );
    let page = page_item_rows(db, &lineage, &params)
        .await
        .expect("list inherited items with fork filters");
    assert_eq!(
        page.rows
            .into_iter()
            .map(|row| row.item)
            .collect::<Vec<_>>(),
        vec![
            expected_item("turn", "before", /*rollout_ordinal*/ 2),
            expected_item("turn", "after", /*rollout_ordinal*/ 4),
        ]
    );
    params.position = Some(ListItemsPosition::ItemAnchor {
        item_id: "hidden".to_string(),
    });
    assert!(matches!(
        page_item_rows(db, &lineage, &params).await,
        Err(ThreadStoreError::InvalidRequest { message })
            if message == "cursor.itemId does not identify an item in the requested history scope"
    ));
}

#[tokio::test]
async fn timeline_interleaves_items_and_restores_page_boundary_session_state() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    for (item_id, ordinal) in [
        ("before", 10),
        ("middle", 20),
        ("after", 30),
        ("closed", 40),
    ] {
        insert_item(db, thread_id, "turn-1", item_id, ordinal).await;
    }
    for (ordinal, item) in [
        (
            11,
            RealtimeItem {
                id: "voice-1:started".to_string(),
                realtime_session_id: "voice-1".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionStarted,
            },
        ),
        (
            12,
            RealtimeItem {
                id: "voice-1:source:0".to_string(),
                realtime_session_id: "voice-1".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::TranscriptSegment {
                    role: RealtimeTranscriptRole::Assistant,
                    text: "Before the artifact".to_string(),
                },
            },
        ),
        (
            21,
            RealtimeItem {
                id: "artifact".to_string(),
                realtime_session_id: "voice-1".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::BemItemPromoted {
                    turn_id: "turn-1".to_string(),
                    item_id: "middle".to_string(),
                    presentation: BemItemPresentation::InlineMarkdown,
                },
            },
        ),
        (
            31,
            RealtimeItem {
                id: "voice-1:closed".to_string(),
                realtime_session_id: "voice-1".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionClosed {
                    final_frame_sequence: None,
                    outcome: RealtimeSessionOutcome::Ended,
                },
            },
        ),
    ] {
        let item_json = serde_json::to_string(&item).expect("serialize realtime item");
        sqlx::query(
            r#"
INSERT INTO thread_realtime_items (
    thread_id, item_id, rollout_ordinal, created_at_ms, item_type, item_json
) VALUES (?, ?, ?, ?, json_extract(?, '$.type'), ?)
            "#,
        )
        .bind(thread_id.to_string())
        .bind(&item.id)
        .bind(ordinal)
        .bind(ordinal * 1_000)
        .bind(&item_json)
        .bind(&item_json)
        .execute(db)
        .await
        .expect("insert realtime item");
    }

    complete_timeline_fixture(&store, home.path(), thread_id).await;
    let latest = store
        .list_timeline(ListTimelineParams {
            thread_id,
            cursor: None,
            page_size: 3,
        })
        .await
        .expect("list latest timeline page");
    assert_eq!(
        latest
            .items
            .iter()
            .map(|item| match item {
                ThreadTimelineEntry::Item { position, .. }
                | ThreadTimelineEntry::Realtime { position, .. }
                | ThreadTimelineEntry::TurnStarted { position, .. }
                | ThreadTimelineEntry::TurnCompleted { position, .. } => *position,
            })
            .collect::<Vec<_>>(),
        vec![30, 31, 40]
    );
    assert_eq!(
        latest.active_realtime_session_at_page_start,
        Some("voice-1".to_string())
    );
    let older = store
        .list_timeline(ListTimelineParams {
            thread_id,
            cursor: latest.next_cursor,
            page_size: 3,
        })
        .await
        .expect("list older timeline page");
    assert_eq!(
        older
            .items
            .iter()
            .map(|item| match item {
                ThreadTimelineEntry::Item { position, .. }
                | ThreadTimelineEntry::Realtime { position, .. }
                | ThreadTimelineEntry::TurnStarted { position, .. }
                | ThreadTimelineEntry::TurnCompleted { position, .. } => *position,
            })
            .collect::<Vec<_>>(),
        vec![12, 20, 21]
    );
    assert_eq!(
        older.active_realtime_session_at_page_start,
        Some("voice-1".to_string())
    );
    let oldest = store
        .list_timeline(ListTimelineParams {
            thread_id,
            cursor: older.next_cursor,
            page_size: 3,
        })
        .await
        .expect("list oldest timeline page");
    assert_eq!(oldest.active_realtime_session_at_page_start, None);
    assert!(matches!(
        oldest.items.as_slice(),
        [
            ThreadTimelineEntry::Item { position: 10, .. },
            ThreadTimelineEntry::Realtime { position: 11, .. }
        ]
    ));

    let ordinary_items = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 10,
            SortDirection::Asc,
        ))
        .await
        .expect("existing item API excludes realtime facts");
    assert_eq!(
        item_ids(&ordinary_items),
        vec!["before", "middle", "after", "closed"]
    );
}

#[tokio::test]
async fn timeline_turn_boundaries_page_through_shared_ordinals() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    let error = r#"{"message":"failed","codexErrorInfo":null,"additionalDetails":null}"#;
    for (turn_id, start, end, status, error_json) in [
        ("complete", 10, Some(20), "completed", None),
        ("interrupt", 20, Some(30), "interrupted", None),
        ("failed", 30, Some(40), "failed", Some(error)),
        ("running", 40, None, "inProgress", None),
    ] {
        insert_turn(
            db, thread_id, turn_id, start, status, error_json, /*first_user_item_id*/ None,
            /*final_agent_item_id*/ None,
        )
        .await;
        sqlx::query("UPDATE thread_turns SET rollout_end_ordinal = ?, started_at = ?, completed_at = ?, duration_ms = ? WHERE thread_id = ? AND turn_id = ?")
            .bind(end)
            .bind(start)
            .bind(end)
            .bind(end.map(|end| (end - start) * 1000))
            .bind(thread_id.to_string())
            .bind(turn_id)
            .execute(db)
            .await
            .expect("set turn boundary");
    }
    insert_item(
        db, thread_id, "complete", "item", /*rollout_ordinal*/ 20,
    )
    .await;

    complete_timeline_fixture(&store, home.path(), thread_id).await;
    let all = store
        .list_timeline(ListTimelineParams {
            thread_id,
            cursor: None,
            page_size: 20,
        })
        .await
        .expect("full timeline");
    let mut cursor = None;
    let mut paged = Vec::new();
    loop {
        let page = store
            .list_timeline(ListTimelineParams {
                thread_id,
                cursor,
                page_size: 1,
            })
            .await
            .expect("single-entry timeline page");
        assert_eq!(page.items.len(), 1);
        paged.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    paged.reverse();
    assert_eq!(paged, all.items);
    assert_eq!(
        all.items
            .iter()
            .map(crate::local::thread_history::realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![
            (10, 0, "complete"),
            (20, 0, "interrupt"),
            (20, 1, "item"),
            (20, 3, "complete"),
            (30, 0, "failed"),
            (30, 3, "interrupt"),
            (40, 0, "running"),
            (40, 3, "failed")
        ]
    );
    let completed = all
        .items
        .into_iter()
        .filter(|entry| matches!(entry, ThreadTimelineEntry::TurnCompleted { .. }))
        .collect::<Vec<_>>();
    let expected = [
        ("complete", 10, 20, "completed", serde_json::Value::Null),
        ("interrupt", 20, 30, "interrupted", serde_json::Value::Null),
        (
            "failed",
            30,
            40,
            "failed",
            serde_json::from_str(error).expect("error"),
        ),
    ]
    .into_iter()
    .map(|(id, start, end, status, error)| {
        serde_json::from_value(
            serde_json::json!({"type":"turnCompleted", "position":end, "turnId":id,
                "status":status, "error":error, "startedAt":start, "completedAt":end,
                "durationMs":10000}),
        )
        .expect("expected boundary")
    })
    .collect::<Vec<ThreadTimelineEntry>>();
    assert_eq!(completed, expected);
}

#[tokio::test]
async fn timeline_page_state_excludes_realtime_events_after_fork_cutoff() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let source_path = rollout_path(home.path(), source_id);
    write_rollout_with_end(
        source_path.as_path(),
        source_id,
        /*history_base*/ None,
        /*next_ordinal*/ 5,
    );
    write_rollout_with_end(
        rollout_path(home.path(), child_id).as_path(),
        child_id,
        Some(history_position(
            source_path.as_path(),
            source_id,
            /*end_ordinal_exclusive*/ 3,
        )),
        /*next_ordinal*/ 2,
    );

    let db = history_db(&store).await;
    insert_turn(
        db,
        source_id,
        "source-turn",
        /*rollout_ordinal*/ 1,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    sqlx::query("UPDATE thread_turns SET rollout_end_ordinal = 4 WHERE thread_id = ?")
        .bind(source_id.to_string())
        .execute(db)
        .await
        .expect("source turn end");
    insert_item(
        db,
        child_id,
        "child-turn",
        "child-item",
        /*rollout_ordinal*/ 4,
    )
    .await;
    for (ordinal, item) in [
        (
            1,
            RealtimeItem {
                id: "voice:started".to_string(),
                realtime_session_id: "voice".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionStarted,
            },
        ),
        (
            3,
            RealtimeItem {
                id: "voice:closed".to_string(),
                realtime_session_id: "voice".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionClosed {
                    final_frame_sequence: None,
                    outcome: RealtimeSessionOutcome::Ended,
                },
            },
        ),
    ] {
        let item_json = serde_json::to_string(&item).expect("serialize realtime item");
        sqlx::query(
            r#"
INSERT INTO thread_realtime_items (
    thread_id, item_id, rollout_ordinal, created_at_ms, item_type, item_json
) VALUES (?, ?, ?, ?, json_extract(?, '$.type'), ?)
            "#,
        )
        .bind(source_id.to_string())
        .bind(&item.id)
        .bind(ordinal)
        .bind(ordinal * 1_000)
        .bind(&item_json)
        .bind(&item_json)
        .execute(db)
        .await
        .expect("insert realtime boundary");
    }

    // Unmarked SQL rows are not authoritative for an immutable canonical prefix.
    write_rollout_with_end(
        &source_path,
        source_id,
        /*history_base*/ None,
        /*next_ordinal*/ 1,
    );
    append_timeline_record(
        &source_path,
        /*ordinal*/ 1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "source-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: None,
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    for (ordinal, content, id) in [
        (
            2,
            RealtimeItemContent::RealtimeSessionStarted,
            "voice:started",
        ),
        (
            4,
            RealtimeItemContent::RealtimeSessionClosed {
                outcome: RealtimeSessionOutcome::Ended,
                final_frame_sequence: None,
            },
            "voice:closed",
        ),
    ] {
        append_timeline_record(
            &source_path,
            ordinal,
            RolloutItem::RealtimeItem(RealtimeItem {
                id: id.to_string(),
                realtime_session_id: "voice".to_string(),
                observed_at_ms: None,
                content,
            }),
        );
    }
    let child_path = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        &child_path,
        child_id,
        Some(history_position(
            &source_path,
            source_id,
            /*end_ordinal_exclusive*/ 4,
        )),
        /*next_ordinal*/ 1,
    );
    append_timeline_record(
        &child_path,
        /*ordinal*/ 5,
        timeline_user_item(child_id, "child-turn", "child-item", "child-item"),
    );
    let page = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 1,
        })
        .await
        .expect("list forked timeline page");

    assert_eq!(
        page.active_realtime_session_at_page_start,
        Some("voice".to_string())
    );
    let inherited = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: page.next_cursor,
            page_size: 10,
        })
        .await
        .expect("inherited timeline");
    assert_eq!(
        inherited
            .items
            .iter()
            .map(crate::local::thread_history::realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![(1, 0, "source-turn"), (2, 2, "voice:started")]
    );
}

#[tokio::test]
async fn timeline_reads_unprojected_native_snapshot_and_keeps_first_item_ordinal() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let snapshot_id = ThreadId::default();
    let snapshot = selected_rollout_path(home.path(), source_id, snapshot_id);
    write_rollout_with_end(
        &snapshot, source_id, /*history_base*/ None, /*next_ordinal*/ 1,
    );
    let item = |text: &str| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(
            codex_protocol::protocol::ItemCompletedEvent {
                thread_id: source_id,
                turn_id: "recent-turn".to_string(),
                content_token_count: None,
                item: codex_protocol::items::TurnItem::UserMessage(
                    codex_protocol::items::UserMessageItem {
                        id: "recent-user".to_string(),
                        client_id: None,
                        content: vec![codex_protocol::user_input::UserInput::Text {
                            text: text.to_string(),
                            text_elements: Vec::new(),
                        }],
                    },
                ),
                started_at_ms: Some(10),
                completed_at_ms: 11,
            },
        ))
    };
    let records = [
        RolloutItem::RealtimeItem(RealtimeItem {
            id: "voice:started".to_string(),
            realtime_session_id: "voice".to_string(),
            observed_at_ms: None,
            content: RealtimeItemContent::RealtimeSessionStarted,
        }),
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "recent-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
        item("original text"),
        item("updated recent text"),
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "recent-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(12),
            duration_ms: Some(2_000),
            time_to_first_token_ms: None,
        })),
    ];
    for (index, item) in records.iter().cloned().enumerate() {
        append_timeline_record(&snapshot, index as u64 + 1, item);
    }
    let cutoff = history_position(&snapshot, snapshot_id, /*end_ordinal_exclusive*/ 6);
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(cutoff),
        /*next_ordinal*/ 2,
    );
    // The immutable cutoff must remain independent of later source appends.
    let original = fs::read(&snapshot).expect("snapshot bytes");
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&snapshot)
        .expect("snapshot");
    writeln!(
        file,
        "{}",
        serde_json::to_string(&RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(6),
            item: item("after fork, excluded"),
        })
        .expect("encode post-cutoff record")
    )
    .expect("append post-cutoff record");
    drop(file);
    let page = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 2,
        })
        .await
        .expect("latest inherited timeline");
    let RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(updated),
        ..
    } = item("updated recent text")
    else {
        panic!("canonical item");
    };
    assert_eq!(
        page.items,
        vec![
            ThreadTimelineEntry::Item {
                position: 3,
                turn_id: "recent-turn".to_string(),
                item: Box::new(codex_app_server_protocol::ThreadItem::from(&updated)),
            },
            ThreadTimelineEntry::TurnCompleted {
                position: 5,
                turn_id: "recent-turn".to_string(),
                status: codex_app_server_protocol::TurnStatus::Completed,
                error: None,
                started_at: Some(10),
                completed_at: Some(12),
                duration_ms: Some(2_000),
            },
        ]
    );
    assert_eq!(
        page.active_realtime_session_at_page_start.as_deref(),
        Some("voice")
    );
    let older = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: page.next_cursor,
            page_size: 2,
        })
        .await
        .expect("older inherited timeline");
    assert_eq!(
        older
            .items
            .iter()
            .map(crate::local::thread_history::realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![(1, 2, "voice:started"), (2, 0, "recent-turn")]
    );
    assert!(older.next_cursor.is_none());
    assert!(older.active_realtime_session_at_page_start.is_none());
    assert_eq!(
        &fs::read(&snapshot).expect("snapshot unchanged")[..original.len()],
        original.as_slice()
    );
    store
        .rebuild_history_projection(child_id)
        .await
        .expect("flatten child history projection");
    let db = history_db(&store).await;
    let old_guard_statements = [
        "DROP TRIGGER IF EXISTS frodex_thread_realtime_items_projection_insert",
        "DROP TRIGGER IF EXISTS frodex_thread_realtime_items_projection_update",
        "DROP TRIGGER IF EXISTS frodex_thread_realtime_items_projection_delete",
        "DROP TRIGGER IF EXISTS frodex_thread_history_projection_publish_realtime",
    ];
    for statement in old_guard_statements {
        sqlx::query(statement)
            .execute(db)
            .await
            .expect("emulate the previous installed projection guards");
    }
    crate::local::thread_history::ensure_projection_integrity_triggers(db)
        .await
        .expect("upgrade an unaffected complete projection");
    assert!(
        projection_state(&store, child_id)
            .await
            .expect("unaffected checkpoint")
            .expect("preserved complete checkpoint")
            .lineage_complete
    );
    for statement in old_guard_statements {
        sqlx::query(statement)
            .execute(db)
            .await
            .expect("emulate the previous installed guards with orphan rows");
    }
    let old_staging_id = ThreadId::new();
    sqlx::query("UPDATE thread_realtime_items SET thread_id = ? WHERE thread_id = ?")
        .bind(old_staging_id.to_string())
        .bind(child_id.to_string())
        .execute(db)
        .await
        .expect("emulate old publication's stranded realtime rows");
    assert!(
        projection_state(&store, child_id)
            .await
            .expect("old checkpoint")
            .expect("complete old checkpoint")
            .lineage_complete
    );
    crate::local::thread_history::ensure_projection_integrity_triggers(db)
        .await
        .expect("upgrade existing projection guards");
    assert!(
        !projection_state(&store, child_id)
            .await
            .expect("upgraded checkpoint")
            .expect("preserved old checkpoint")
            .lineage_complete
    );
    let upgraded = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 2,
        })
        .await
        .expect("canonical voice recovery after guard upgrade");
    assert_eq!(upgraded.items, page.items);
    assert_eq!(
        upgraded.active_realtime_session_at_page_start,
        page.active_realtime_session_at_page_start
    );
    store
        .rebuild_history_projection(child_id)
        .await
        .expect("repair the old complete projection");
    crate::local::thread_history::ensure_projection_integrity_triggers(db)
        .await
        .expect("reopen installed guards without repeated invalidation");
    assert!(
        projection_state(&store, child_id)
            .await
            .expect("reopened checkpoint")
            .expect("complete rebuilt checkpoint")
            .lineage_complete
    );

    // A still-running older writer relocates the checkpoint without moving realtime rows.
    // Its selected-root checkpoint is absent at publication, after its normal delete step.
    let staging_id = ThreadId::new();
    sqlx::query("UPDATE thread_realtime_items SET thread_id = ? WHERE thread_id = ?")
        .bind(staging_id.to_string())
        .bind(child_id.to_string())
        .execute(db)
        .await
        .expect("stage realtime rows for the old writer");
    sqlx::query("UPDATE thread_history_projection_state SET thread_id = ? WHERE thread_id = ?")
        .bind(staging_id.to_string())
        .bind(child_id.to_string())
        .execute(db)
        .await
        .expect("stage the old writer checkpoint");
    sqlx::query("UPDATE thread_history_projection_state SET thread_id = ? WHERE thread_id = ?")
        .bind(child_id.to_string())
        .bind(staging_id.to_string())
        .execute(db)
        .await
        .expect("publish via the old writer checkpoint rename");
    assert!(
        projection_state(&store, child_id)
            .await
            .expect("old writer publication")
            .expect("complete published checkpoint")
            .lineage_complete
    );
    let staged_realtime = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ?",
    )
    .bind(staging_id.to_string())
    .fetch_one(db)
    .await
    .expect("staging rows moved");
    assert_eq!(staged_realtime, 0);
    let deleted = sqlx::query(
        "DELETE FROM thread_realtime_items WHERE thread_id = ? AND item_id = 'voice:started'",
    )
    .bind(child_id.to_string())
    .execute(history_db(&store).await)
    .await
    .expect("simulate a missing projected realtime record");
    assert_eq!(deleted.rows_affected(), 1);
    assert!(
        !projection_state(&store, child_id)
            .await
            .expect("invalidated child projection")
            .expect("child projection state")
            .lineage_complete
    );
    let recovered = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 2,
        })
        .await
        .expect("canonical voice state after projection invalidation");
    assert_eq!(recovered.items, page.items);
    assert_eq!(
        recovered.active_realtime_session_at_page_start,
        page.active_realtime_session_at_page_start
    );
    store
        .rebuild_history_projection(child_id)
        .await
        .expect("restore complete realtime projection");
    let params = ListTimelineParams {
        thread_id: child_id,
        cursor: None,
        page_size: 2,
    };
    let (inherited, stats) = realtime::list_timeline_with_read_stats(&store, params.clone())
        .await
        .expect("rebuilt fork timeline");
    assert_eq!(inherited.items, page.items);
    assert_eq!(
        inherited.active_realtime_session_at_page_start,
        page.active_realtime_session_at_page_start
    );
    assert_eq!(stats.canonical_segments, 1);
    assert_eq!(
        stats.canonical_bytes,
        fs::metadata(&snapshot).unwrap().len()
    );

    // Rebuilding SQLite does not remove the child's history_base or authorize a missing source.
    fs::remove_file(&snapshot).expect("remove immutable predecessor");
    assert!(matches!(
        store.list_timeline(params.clone()).await,
        Err(ThreadStoreError::InvalidRequest { message }) if message.contains("missing source rollout")
    ));

    // A self-contained rollout can serve the same timeline from SQLite alone.
    let flattened = selected_rollout_path(home.path(), child_id, ThreadId::new());
    write_rollout(&flattened, child_id, None);
    for (index, item) in records.into_iter().enumerate() {
        append_timeline_record(&flattened, index as u64 + 1, item);
    }
    select_rollout_path(&store, child_id, flattened).await;
    assert!(
        store
            .rebuild_history_projection(child_id)
            .await
            .expect("project self-contained rollout")
    );
    let (rebuilt, stats) = realtime::list_timeline_with_read_stats(&store, params)
        .await
        .expect("flattened root timeline");
    assert_eq!(rebuilt.items, page.items);
    assert_eq!(
        rebuilt.active_realtime_session_at_page_start,
        page.active_realtime_session_at_page_start
    );
    assert_eq!((stats.canonical_segments, stats.canonical_bytes), (0, 0));
}

#[tokio::test]
async fn timeline_unprojected_tail_keeps_ordinal_gaps_without_reading_old_checkpoint() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let snapshot_id = ThreadId::default();
    let older = rollout_path(home.path(), source_id);
    write_rollout_with_end(
        &older, source_id, /*history_base*/ None, /*next_ordinal*/ 2,
    );
    let checkpoint = serde_json::json!({
        "timestamp": "2026-07-16T00:00:00.000Z", "ordinal": 2, "type": "compacted",
        "payload": { "message": "x".repeat(2_000_000), "replacement_history": null }
    });
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&older)
        .expect("older segment");
    writeln!(file, "{checkpoint}").expect("old large checkpoint");
    drop(file);
    let snapshot = selected_rollout_path(home.path(), source_id, snapshot_id);
    write_rollout_with_end(
        &snapshot,
        source_id,
        Some(history_position(
            &older, source_id, /*end_ordinal_exclusive*/ 3,
        )),
        /*next_ordinal*/ 1,
    );
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 4,
        RolloutItem::RealtimeItem(RealtimeItem {
            id: "voice:started".to_string(),
            realtime_session_id: "voice".to_string(),
            observed_at_ms: None,
            content: RealtimeItemContent::RealtimeSessionStarted,
        }),
    );
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 5,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "recent-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 6,
        timeline_user_item(source_id, "recent-turn", "before", "before damaged line"),
    );
    let token_count = serde_json::json!({
        "timestamp": "2026-07-16T00:00:00.000Z", "ordinal": 7, "type": "event_msg",
        "payload": { "type": "token_count", "info": null,
            "rate_limits": { "primary": { "used_percent": 12.5, "window_minutes": 60, "resets_at": 42 } }
        }
    });
    assert!(
        codex_rollout::RolloutRecorder::parse_rollout_line_value(token_count.clone())
            .expect("valid arbitrary-precision fixture")
            .is_some()
    );
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&snapshot)
        .expect("snapshot");
    writeln!(file, "{token_count}").expect("numeric ordinary record");
    writeln!(
        file,
        "{{\"timestamp\":\"broken\",\"ordinal\":8,\"type\":\"event_msg\",\"payload\":\"truncated"
    )
    .expect("damaged ordinary record");
    drop(file);
    let after = serde_json::to_value(timeline_user_item(
        source_id,
        "recent-turn",
        "after",
        "after damaged line",
    ))
    .expect("completed item value");
    let payload = serde_json::to_string(after.get("payload").expect("completed item payload"))
        .expect("encode payload");
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&snapshot)
        .expect("snapshot");
    writeln!(file, r#"{{"timestamp":"2026-07-16T00:00:00.000Z","ordinal":9,"type":"event_msg","type":"event_msg","payload":{payload}}}"#)
        .expect("compatible duplicate envelope keys");
    drop(file);
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 10,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "recent-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: None,
            completed_at: Some(12),
            duration_ms: Some(2_000),
            time_to_first_token_ms: None,
        })),
    );
    let child = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        &child,
        child_id,
        Some(HistoryPosition {
            thread_id: snapshot_id,
            end_ordinal_exclusive: 11,
            end_byte_offset: fs::metadata(&snapshot).expect("snapshot metadata").len(),
        }),
        /*next_ordinal*/ 2,
    );
    let (page, stats) = realtime::list_timeline_with_read_stats(
        &store,
        ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 2,
        },
    )
    .await
    .expect("canonical bounded page");
    let RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(after),
        ..
    } = timeline_user_item(source_id, "recent-turn", "after", "after damaged line")
    else {
        panic!("completed user item");
    };
    assert_eq!(
        page.items,
        vec![
            ThreadTimelineEntry::Item {
                position: 9,
                turn_id: "recent-turn".to_string(),
                item: Box::new(codex_app_server_protocol::ThreadItem::from(&after))
            },
            ThreadTimelineEntry::TurnCompleted {
                position: 10,
                turn_id: "recent-turn".to_string(),
                status: codex_app_server_protocol::TurnStatus::Completed,
                error: None,
                started_at: Some(10),
                completed_at: Some(12),
                duration_ms: Some(2_000)
            },
        ]
    );
    assert_eq!(
        page.active_realtime_session_at_page_start,
        Some("voice".to_string())
    );
    assert_eq!(stats.canonical_segments, 2);
    assert_eq!(
        stats.canonical_bytes,
        fs::metadata(&child).expect("child metadata").len()
            + fs::metadata(&snapshot).expect("snapshot metadata").len()
    );
    assert!(stats.canonical_bytes < fs::metadata(&older).expect("older metadata").len() / 100);
    let older_page = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: page.next_cursor,
            page_size: 100,
        })
        .await
        .expect("older canonical page");
    assert_eq!(
        older_page
            .items
            .iter()
            .map(realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![
            (4, 2, "voice:started"),
            (5, 0, "recent-turn"),
            (6, 1, "before")
        ]
    );
    assert!(older_page.next_cursor.is_none());
}

#[tokio::test]
async fn timeline_reasoning_updates_across_rotation_keep_first_position_on_older_pages() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let snapshot_id = ThreadId::default();
    let older = rollout_path(home.path(), source_id);
    write_rollout_with_end(
        &older, source_id, /*history_base*/ None, /*next_ordinal*/ 1,
    );
    append_timeline_record(
        &older,
        /*ordinal*/ 1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    let reasoning = |summary_text: Vec<String>| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(
            codex_protocol::protocol::ItemCompletedEvent {
                thread_id: source_id,
                turn_id: "turn".to_string(),
                content_token_count: None,
                item: codex_protocol::items::TurnItem::Reasoning(
                    codex_protocol::items::ReasoningItem {
                        id: "stable-reasoning".to_string(),
                        summary_text,
                        raw_content: Vec::new(),
                    },
                ),
                started_at_ms: Some(10),
                completed_at_ms: 11,
            },
        ))
    };
    append_timeline_record(
        &older,
        /*ordinal*/ 2,
        reasoning(vec!["first".to_string()]),
    );
    append_timeline_record(
        &older,
        /*ordinal*/ 3,
        RolloutItem::RealtimeItem(RealtimeItem {
            id: "voice:started".to_string(),
            realtime_session_id: "voice".to_string(),
            observed_at_ms: None,
            content: RealtimeItemContent::RealtimeSessionStarted,
        }),
    );
    let snapshot = selected_rollout_path(home.path(), source_id, snapshot_id);
    write_rollout_with_end(
        &snapshot,
        source_id,
        Some(history_position(
            &older, source_id, /*end_ordinal_exclusive*/ 4,
        )),
        /*next_ordinal*/ 1,
    );
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 5,
        reasoning(vec!["first".to_string(), "second".to_string()]),
    );
    append_timeline_record(
        &snapshot,
        /*ordinal*/ 6,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: None,
            completed_at: Some(12),
            duration_ms: Some(2_000),
            time_to_first_token_ms: None,
        })),
    );
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(history_position(
            &snapshot,
            snapshot_id,
            /*end_ordinal_exclusive*/ 7,
        )),
        /*next_ordinal*/ 2,
    );
    let params = ListTimelineParams {
        thread_id: child_id,
        cursor: None,
        page_size: 2,
    };
    let latest = store
        .list_timeline(params.clone())
        .await
        .expect("latest reasoning page");
    assert_eq!(
        latest
            .items
            .iter()
            .map(realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![(3, 2, "voice:started"), (6, 3, "turn")]
    );
    let oldest = store
        .list_timeline(ListTimelineParams {
            cursor: latest.next_cursor.clone(),
            ..params.clone()
        })
        .await
        .expect("older reasoning page retains newer cumulative payload");
    let RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(completed),
        ..
    } = reasoning(vec!["first".to_string(), "second".to_string()])
    else {
        panic!("completed reasoning");
    };
    assert_eq!(
        oldest.items,
        vec![
            ThreadTimelineEntry::TurnStarted {
                position: 1,
                turn_id: "turn".to_string(),
                started_at: Some(10)
            },
            ThreadTimelineEntry::Item {
                position: 2,
                turn_id: "turn".to_string(),
                item: Box::new(codex_app_server_protocol::ThreadItem::from(&completed))
            },
        ]
    );
    assert!(oldest.next_cursor.is_none());
    let all = store
        .list_timeline(ListTimelineParams {
            page_size: 20,
            ..params.clone()
        })
        .await
        .expect("complete canonical reasoning timeline");
    assert_eq!(
        all.items,
        [oldest.items.clone(), latest.items.clone()].concat()
    );
    for projection in [
        "canonical",
        "complete first-owner SQL",
        "complete updated-ancestor SQL",
        "complete child SQL",
    ] {
        if projection == "complete first-owner SQL" {
            let builder = codex_state::ThreadMetadataBuilder::new(
                source_id,
                older.clone(),
                Utc::now(),
                SessionSource::Cli,
            )
            .with_history_mode(ThreadHistoryMode::Paginated);
            store
                .state_db()
                .await
                .expect("state runtime")
                .upsert_thread(&builder.build(store.config.default_model_provider_id.as_str()))
                .await
                .expect("seed rotated source metadata");
            store
                .rebuild_history_projection(source_id)
                .await
                .expect("flatten only the first-owner SQL prefix");
            assert!(
                projection_state(&store, source_id)
                    .await
                    .expect("owner state")
                    .expect("owner projection")
                    .lineage_complete
            );
        } else if projection == "complete updated-ancestor SQL" {
            select_rollout_path(&store, source_id, snapshot.clone()).await;
            store
                .rebuild_history_projection(source_id)
                .await
                .expect("flatten only the updated ancestor SQL prefix");
            assert!(
                projection_state(&store, snapshot_id)
                    .await
                    .expect("ancestor state")
                    .expect("ancestor projection")
                    .lineage_complete
            );
            assert!(
                projection_state(&store, child_id)
                    .await
                    .expect("child state")
                    .is_none()
            );
        } else if projection == "complete child SQL" {
            store
                .rebuild_history_projection(child_id)
                .await
                .expect("flatten reasoning history");
        }
        let projected = store
            .list_timeline(ListTimelineParams {
                page_size: 20,
                ..params.clone()
            })
            .await
            .expect("complete reasoning timeline");
        assert_eq!(projected, all, "{projection}");
        for page_size in [1, 2] {
            let mut cursor = None;
            let mut descending_pages = Vec::new();
            loop {
                let page = store
                    .list_timeline(ListTimelineParams {
                        cursor,
                        page_size,
                        ..params.clone()
                    })
                    .await
                    .expect("reasoning pages");
                descending_pages.push(page.items);
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            descending_pages.reverse();
            assert_eq!(
                descending_pages.concat(),
                all.items,
                "{projection} page size {page_size}"
            );
        }
    }
}

#[tokio::test]
async fn timeline_distinguishes_shared_rollout_ids_and_skips_newer_ordinary_segments() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let active =
        write_projected_same_thread_segments(home.path(), source_id, /*segment_count*/ 2);
    let builder = codex_state::ThreadMetadataBuilder::new(
        source_id,
        active.clone(),
        Utc::now(),
        SessionSource::Cli,
    )
    .with_history_mode(ThreadHistoryMode::Paginated);
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&builder.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("seed rotated source metadata");
    let (lines, _, _) = codex_rollout::RolloutRecorder::load_rollout_lines(&active)
        .await
        .expect("rotated source head");
    let recorded_older = lines
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::RolloutReference(reference) => Some(reference.rollout_path),
            _ => None,
        })
        .expect("same-thread predecessor");
    let older =
        recorded_older.with_file_name(format!("rollout-2026-07-16T00-00-00-{source_id}.jsonl"));
    fs::rename(&recorded_older, &older)
        .expect("give the immutable predecessor its authenticated rollout filename");
    append_timeline_record(
        &older,
        /*ordinal*/ 3,
        timeline_user_item(source_id, "turn", "older-item", "older"),
    );
    append_timeline_record(
        &active,
        /*ordinal*/ 7,
        timeline_user_item(source_id, "turn", "newer-item", "newer"),
    );
    write_rollout_with_end(
        &rollout_path(home.path(), child_id),
        child_id,
        Some(history_position(
            &active, source_id, /*end_ordinal_exclusive*/ 8,
        )),
        /*next_ordinal*/ 2,
    );
    let page = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 20,
        })
        .await
        .expect("two files with one rollout ID");
    assert_eq!(
        page.items
            .iter()
            .map(realtime::entry_key)
            .collect::<Vec<_>>(),
        vec![(3, 1, "older-item"), (7, 1, "newer-item")]
    );
    // An ordinal cursor in the gap selects only the older physical segment.
    let cursor =
        serde_json::json!({ "threadId": child_id, "position": 4, "kind": 0, "id": "" }).to_string();
    let (older_page, stats) = realtime::list_timeline_with_read_stats(
        &store,
        ListTimelineParams {
            thread_id: child_id,
            cursor: Some(cursor),
            page_size: 20,
        },
    )
    .await
    .expect("old ordinary page");
    assert_eq!(older_page.items, page.items[..1]);
    assert_eq!(stats.canonical_segments, 1);
    assert_eq!(
        stats.canonical_bytes,
        fs::metadata(&older).expect("older file metadata").len()
    );
}

#[tokio::test]
async fn list_items_filters_exclusive_update_ordinals_across_pages_and_turns() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let db = history_db(&store).await;
    for (turn_id, item_id, ordinal) in [
        ("turn-1", "item-1", 1),
        ("turn-2", "item-2", 2),
        ("turn-2", "item-3", 3),
    ] {
        insert_item(db, thread_id, turn_id, item_id, ordinal).await;
    }
    sqlx::query(
        "UPDATE thread_items SET updated_at_ordinal = 4 WHERE thread_id = ? AND item_id = 'item-1'",
    )
    .bind(thread_id.to_string())
    .execute(db)
    .await
    .expect("advance first item update ordinal");

    let item_1 = StoredThreadItem {
        updated_at_ordinal: 4,
        ..expected_item("turn-1", "item-1", /*rollout_ordinal*/ 1)
    };
    let item_2 = expected_item("turn-2", "item-2", /*rollout_ordinal*/ 2);
    let item_3 = expected_item("turn-2", "item-3", /*rollout_ordinal*/ 3);
    let creation_page = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("creation-ordered item page");
    assert_eq!(creation_page.items, vec![item_1.clone(), item_2.clone()]);
    for (sort_direction, expected) in [
        (SortDirection::Asc, vec![item_1.clone(), item_3.clone()]),
        (SortDirection::Desc, vec![item_3.clone(), item_1.clone()]),
    ] {
        let page = store
            .list_items(ListItemsParams {
                after_updated_at_ordinal: Some(2),
                ..item_params(
                    thread_id,
                    /*turn_id*/ None,
                    /*cursor*/ None,
                    /*page_size*/ 2,
                    sort_direction,
                )
            })
            .await
            .expect("creation-ordered filtered item page");
        assert_eq!(page.items, expected);
    }
    for (sort_direction, expected) in [
        (SortDirection::Asc, vec![item_2.clone(), item_3.clone()]),
        (SortDirection::Desc, vec![item_3.clone(), item_2.clone()]),
    ] {
        let page = store
            .list_items(ListItemsParams {
                before_updated_at_ordinal: Some(4),
                ..item_params(
                    thread_id,
                    /*turn_id*/ None,
                    /*cursor*/ None,
                    /*page_size*/ 2,
                    sort_direction,
                )
            })
            .await
            .expect("creation-ordered before-filtered item page");
        assert_eq!(page.items, expected);
    }

    let first_page = store
        .list_items(updated_item_params(
            thread_id, /*after_updated_at_ordinal*/ 0,
        ))
        .await
        .expect("first filtered item page");
    assert_eq!(first_page.items, vec![item_2.clone(), item_3.clone()]);
    for params in [
        ListItemsParams {
            position: creation_page.next_cursor.map(ListItemsPosition::Cursor),
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        },
        item_params(
            thread_id,
            /*turn_id*/ None,
            first_page.next_cursor.clone(),
            /*page_size*/ 2,
            SortDirection::Asc,
        ),
    ] {
        let error = store
            .list_items(params)
            .await
            .expect_err("creation and update cursors should not be interchangeable");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    }

    let second_page = store
        .list_items(ListItemsParams {
            position: first_page.next_cursor.map(ListItemsPosition::Cursor),
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("second filtered item page");
    assert_eq!(second_page.items, vec![item_1.clone()]);
    assert!(second_page.next_cursor.is_none());

    let exclusive_page = store
        .list_items(ListItemsParams {
            turn_id: Some("turn-2".to_string()),
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 2)
        })
        .await
        .expect("exclusive filtered turn page");
    assert_eq!(exclusive_page.items, vec![item_3.clone()]);

    let descending_page = store
        .list_items(ListItemsParams {
            sort_direction: SortDirection::Desc,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("descending update-ordered item page");
    assert_eq!(descending_page.items, vec![item_1, item_3.clone()]);
    let descending_next_page = store
        .list_items(ListItemsParams {
            position: descending_page.next_cursor.map(ListItemsPosition::Cursor),
            sort_direction: SortDirection::Desc,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("next descending update-ordered item page");
    assert_eq!(descending_next_page.items, vec![item_2.clone()]);

    let before_descending_page = store
        .list_items(ListItemsParams {
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: Some(4),
            page_size: 1,
            sort_direction: SortDirection::Desc,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("descending before-filtered item page");
    assert_eq!(before_descending_page.items, vec![item_3.clone()]);
    let before_descending_next_page = store
        .list_items(ListItemsParams {
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: Some(4),
            position: before_descending_page
                .next_cursor
                .map(ListItemsPosition::Cursor),
            page_size: 1,
            sort_direction: SortDirection::Desc,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("next descending before-filtered item page");
    assert_eq!(before_descending_next_page.items, vec![item_2]);
    assert!(before_descending_next_page.next_cursor.is_none());

    let error = store
        .list_items(ListItemsParams {
            before_updated_at_ordinal: Some(4),
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect_err("after and before update ordinals should be mutually exclusive");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));

    let error = store
        .list_items(ListItemsParams {
            sort_key: ItemSortKey::UpdatedAtOrdinal,
            ..item_params(
                thread_id,
                /*turn_id*/ None,
                /*cursor*/ None,
                /*page_size*/ 2,
                SortDirection::Asc,
            )
        })
        .await
        .expect_err("update-ordinal sorting should require a watermark");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
}

#[tokio::test]
async fn list_items_rejects_update_ordinals_outside_sqlite_integer_range() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;

    for (after_updated_at_ordinal, before_updated_at_ordinal) in
        [(Some(u64::MAX), None), (None, Some(u64::MAX))]
    {
        for sort_key in [ItemSortKey::CreatedAtOrdinal, ItemSortKey::UpdatedAtOrdinal] {
            let error = store
                .list_items(ListItemsParams {
                    sort_key,
                    after_updated_at_ordinal,
                    before_updated_at_ordinal,
                    ..item_params(thread_id, None, None, 2, SortDirection::Asc)
                })
                .await
                .expect_err("out-of-range SQLite update ordinal should fail");
            assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        }
    }
}

#[tokio::test]
async fn list_items_update_ordinals_use_selected_rollout_id() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let rollout_id = ThreadId::new();
    let selected_rollout_path = home.path().join(format!(
        "sessions/2026/07/16/rollout-2026-07-16T00-00-00-{thread_id}_{rollout_id}.jsonl"
    ));
    write_rollout(
        selected_rollout_path.as_path(),
        thread_id,
        /*history_base*/ None,
    );
    let state_db = store.state_db().await.expect("state runtime");
    let mut metadata = state_db
        .get_thread(thread_id)
        .await
        .expect("read metadata")
        .expect("thread metadata");
    metadata.rollout_path = selected_rollout_path;
    state_db
        .upsert_thread(&metadata)
        .await
        .expect("select replacement rollout");
    insert_item(
        history_db(&store).await,
        rollout_id,
        "turn-1",
        "item-1",
        /*rollout_ordinal*/ 1,
    )
    .await;

    let page = store
        .list_items(updated_item_params(
            thread_id, /*after_updated_at_ordinal*/ 0,
        ))
        .await
        .expect("update-ordered item page");

    assert_eq!(
        page.items,
        vec![expected_item(
            "turn-1", "item-1", /*rollout_ordinal*/ 1
        )]
    );
    let descending_page = store
        .list_items(item_params(thread_id, None, None, 1, SortDirection::Desc))
        .await
        .expect("creation-ordered selected rollout page");
    assert_eq!(descending_page.items, page.items);
}

#[tokio::test]
async fn cursors_are_bound_to_the_selected_rollout_generation() {
    async fn check_resume_anchors(store: &LocalThreadStore, id: ThreadId) {
        let turns = store
            .list_turns(turn_params(
                id,
                None,
                1,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .unwrap();
        let items = store
            .list_items(item_params(id, None, None, 1, SortDirection::Desc))
            .await
            .unwrap();
        assert_eq!(
            store.resume_backwards_cursors(id).await.unwrap(),
            (turns.backwards_cursor, items.backwards_cursor)
        );
    }

    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let first_rollout_id = ThreadId::new();
    let second_rollout_id = ThreadId::new();
    let first_path = selected_rollout_path(home.path(), thread_id, first_rollout_id);
    let second_path = selected_rollout_path(home.path(), thread_id, second_rollout_id);
    write_rollout(first_path.as_path(), thread_id, /*history_base*/ None);
    write_rollout(second_path.as_path(), thread_id, /*history_base*/ None);
    select_rollout_path(&store, thread_id, first_path).await;
    check_resume_anchors(&store, thread_id).await;

    let db = history_db(&store).await;
    for (rollout_id, prefix) in [(first_rollout_id, "first"), (second_rollout_id, "second")] {
        for (index, ordinal) in [(1, 10), (2, 20)] {
            let turn_id = format!("{prefix}-turn-{index}");
            let item_id = format!("{prefix}-item-{index}");
            insert_turn(
                db,
                rollout_id,
                turn_id.as_str(),
                ordinal,
                "completed",
                /*error_json*/ None,
                Some(item_id.as_str()),
                /*final_agent_item_id*/ None,
            )
            .await;
            insert_item(
                db,
                rollout_id,
                turn_id.as_str(),
                item_id.as_str(),
                ordinal + 1,
            )
            .await;
        }
    }

    check_resume_anchors(&store, thread_id).await;
    let first_turn_page = store
        .list_turns(turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("first-generation turn page");
    let first_item_page = store
        .list_items(item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
        ))
        .await
        .expect("first-generation item page");
    let mut indexed_params = item_params(
        thread_id,
        /*turn_id*/ None,
        /*cursor*/ None,
        /*page_size*/ 1,
        SortDirection::Asc,
    );
    let indexed_page = page_indexed_item_rows(db, first_rollout_id, &indexed_params)
        .await
        .expect("indexed first-generation item page");
    assert_eq!(
        indexed_page.rows[0].item,
        expected_item("first-turn-1", "first-item-1", /*rollout_ordinal*/ 11)
    );
    for cursor in [&indexed_page.next_cursor, &indexed_page.backwards_cursor] {
        let cursor: HistoryCursor =
            serde_json::from_str(cursor.as_deref().expect("indexed item cursor"))
                .expect("decode indexed item cursor");
        assert_eq!(
            (cursor.requested_thread_id, cursor.root_rollout_id),
            (thread_id, first_rollout_id)
        );
    }
    indexed_params.position = indexed_page.next_cursor.map(ListItemsPosition::Cursor);
    let indexed_continuation = page_indexed_item_rows(db, first_rollout_id, &indexed_params)
        .await
        .expect("continue indexed first-generation items");
    assert_eq!(
        indexed_continuation.rows[0].item,
        expected_item("first-turn-2", "first-item-2", /*rollout_ordinal*/ 21)
    );
    let first_updated_item_page = store
        .list_items(ListItemsParams {
            page_size: 1,
            ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
        })
        .await
        .expect("first-generation updated-item page");
    let first_search_page = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id,
            search_term: "item".to_string(),
            cursor: None,
            page_size: 1,
        })
        .await
        .expect("first-generation search page");

    let first_turn_next = first_turn_page
        .next_cursor
        .clone()
        .expect("first turn page should continue");
    let decoded: HistoryCursor =
        serde_json::from_str(first_turn_next.as_str()).expect("decode generated history cursor");
    assert_eq!(decoded.requested_thread_id, thread_id);
    assert_eq!(decoded.root_rollout_id, first_rollout_id);
    let first_search_next = first_search_page
        .next_cursor
        .clone()
        .expect("first search page should continue");
    let search_cursor_json = serde_json::from_str::<serde_json::Value>(first_search_next.as_str())
        .expect("decode generated search cursor");
    assert_eq!(
        search_cursor_json
            .get("threadId")
            .and_then(|value| value.as_str()),
        Some(thread_id.to_string().as_str())
    );
    assert_eq!(
        search_cursor_json
            .get("rootRolloutId")
            .and_then(|value| value.as_str()),
        Some(first_rollout_id.to_string().as_str())
    );

    // Appending under one selected rollout does not change its cursor generation.
    insert_turn(
        db,
        first_rollout_id,
        "first-turn-3",
        /*rollout_ordinal*/ 30,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    let continued_first_generation = store
        .list_turns(turn_params(
            thread_id,
            Some(first_turn_next.clone()),
            /*page_size*/ 3,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("same-generation cursor should survive append");
    assert_eq!(
        turn_ids(&continued_first_generation),
        vec!["first-turn-2", "first-turn-3"]
    );

    let mut history_cursors = vec![
        first_turn_next,
        first_turn_page
            .backwards_cursor
            .expect("turn backwards cursor"),
        first_item_page.next_cursor.expect("item next cursor"),
        first_item_page
            .backwards_cursor
            .expect("item backwards cursor"),
        first_updated_item_page
            .next_cursor
            .expect("updated-item next cursor"),
        first_updated_item_page
            .backwards_cursor
            .expect("updated-item backwards cursor"),
        first_search_page.items[0].turn_cursor.clone(),
    ];
    let missing_generation_cursor = {
        let mut value = serde_json::to_value(&decoded).expect("encode history cursor");
        value
            .as_object_mut()
            .expect("history cursor object")
            .remove("rootRolloutId");
        serde_json::to_string(&value).expect("encode pre-generation cursor")
    };
    let error = store
        .list_turns(turn_params(
            thread_id,
            Some(missing_generation_cursor),
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect_err("cursor without rollout generation must fail closed");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    let missing_search_generation_cursor = {
        let mut value = search_cursor_json;
        value
            .as_object_mut()
            .expect("search cursor object")
            .remove("rootRolloutId");
        serde_json::to_string(&value).expect("encode pre-generation search cursor")
    };
    let error = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id,
            search_term: "item".to_string(),
            cursor: Some(missing_search_generation_cursor),
            page_size: 1,
        })
        .await
        .expect_err("search cursor without rollout generation must fail closed");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));

    select_rollout_path(&store, thread_id, second_path).await;
    check_resume_anchors(&store, thread_id).await;

    for cursor in history_cursors.drain(..2) {
        let error = store
            .list_turns(turn_params(
                thread_id,
                Some(cursor),
                /*page_size*/ 1,
                SortDirection::Asc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .expect_err("turn cursor from replaced rollout must fail");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    }
    for cursor in history_cursors.drain(..2) {
        let error = store
            .list_items(item_params(
                thread_id,
                /*turn_id*/ None,
                Some(cursor),
                /*page_size*/ 1,
                SortDirection::Asc,
            ))
            .await
            .expect_err("item cursor from replaced rollout must fail");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    }
    for cursor in history_cursors.drain(..2) {
        let error = store
            .list_items(ListItemsParams {
                position: Some(ListItemsPosition::Cursor(cursor)),
                page_size: 1,
                ..updated_item_params(thread_id, /*after_updated_at_ordinal*/ 0)
            })
            .await
            .expect_err("updated-item cursor from replaced rollout must fail");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    }
    let error = store
        .list_turns(turn_params(
            thread_id,
            history_cursors.pop(),
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect_err("search turn cursor from replaced rollout must fail");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    let error = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id,
            search_term: "item".to_string(),
            cursor: Some(first_search_next),
            page_size: 1,
        })
        .await
        .expect_err("search cursor from replaced rollout must fail");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
    let second_turn_page = store
        .list_turns(turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("fresh second-generation cursor");
    assert_eq!(turn_ids(&second_turn_page), vec!["second-turn-1"]);
    let second_cursor: HistoryCursor = serde_json::from_str(
        second_turn_page
            .next_cursor
            .as_deref()
            .expect("second generation should continue"),
    )
    .expect("decode second-generation cursor");
    assert_eq!(second_cursor.requested_thread_id, thread_id);
    assert_eq!(second_cursor.root_rollout_id, second_rollout_id);
}

#[tokio::test]
async fn list_history_keeps_legacy_threads_unsupported() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;

    let error = store
        .list_turns(turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .expect_err("legacy turns remain unsupported");
    assert!(matches!(
        error,
        ThreadStoreError::Unsupported {
            operation: "list_turns"
        }
    ));

    let error = store
        .list_turns(turn_params(
            ThreadId::default(),
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .expect_err("unindexed threads remain unsupported");
    assert!(matches!(
        error,
        ThreadStoreError::Unsupported {
            operation: "list_turns"
        }
    ));
}

#[tokio::test]
async fn segmented_legacy_reads_without_projection_return_none() {
    let (_home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;

    let turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("check for existing legacy turn projection");
    assert!(turns.is_none());

    let items = list_segmented_legacy_items(
        &store,
        item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
        ),
    )
    .await
    .expect("check for existing legacy item projection");
    assert!(items.is_none());
    assert!(
        !tokio::fs::try_exists(store.config.sqlite.thread_history_db_path())
            .await
            .expect("inspect history database path"),
        "checking for a legacy projection must not create a history database"
    );
}

#[tokio::test]
async fn segmented_legacy_projection_preserves_legacy_turn_cursors() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let rollout_len = write_segmented_legacy_rollout(home.path(), thread_id);
    let db = history_db(&store).await;
    for index in 1_i64..=5 {
        let turn_id = format!("turn-{index}");
        let user_id = format!("user-{index}");
        let agent_id = format!("agent-{index}");
        let ordinal = index * 10;
        insert_turn(
            db,
            thread_id,
            turn_id.as_str(),
            ordinal,
            "completed",
            /*error_json*/ None,
            Some(user_id.as_str()),
            Some(agent_id.as_str()),
        )
        .await;
        insert_item(
            db,
            thread_id,
            turn_id.as_str(),
            user_id.as_str(),
            ordinal + 1,
        )
        .await;
        insert_item(
            db,
            thread_id,
            turn_id.as_str(),
            agent_id.as_str(),
            ordinal + 2,
        )
        .await;
    }
    insert_turn(
        db,
        thread_id,
        "rollout-45",
        /*rollout_ordinal*/ 45,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("publish legacy projection state after its rows");

    let first_page = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("read indexed legacy first page")
    .expect("legacy projection exists");
    assert_eq!(turn_ids(&first_page), vec!["turn-5", "turn-4"]);
    assert_eq!(
        first_page.turns[0].items,
        vec![
            expected_item("turn-5", "user-5", /*rollout_ordinal*/ 51),
            expected_item("turn-5", "agent-5", /*rollout_ordinal*/ 52),
        ]
    );

    let next_cursor = first_page
        .next_cursor
        .expect("indexed first page has older turns");
    let cursor = serde_json::from_str::<serde_json::Value>(&next_cursor)
        .expect("parse public legacy turn cursor");
    let fields = cursor.as_object().expect("legacy cursor is an object");
    assert_eq!(fields.len(), 2);
    assert!(fields.contains_key("turnId"));
    assert!(fields.contains_key("includeAnchor"));

    let second_page = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            Some(next_cursor),
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ),
    )
    .await
    .expect("read indexed legacy second page")
    .expect("legacy projection exists");
    assert_eq!(turn_ids(&second_page), vec!["turn-3", "turn-2"]);
    assert!(second_page.turns[0].items.is_empty());

    let backwards_page = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            second_page.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ),
    )
    .await
    .expect("read indexed legacy backwards page")
    .expect("legacy projection exists");
    assert_eq!(turn_ids(&backwards_page), vec!["turn-3", "turn-4"]);
}

#[tokio::test]
async fn segmented_legacy_projection_pages_full_turn_items() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let rollout_len = write_segmented_legacy_rollout(home.path(), thread_id);
    let db = history_db(&store).await;
    insert_turn(
        db,
        thread_id,
        "turn-1",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;
    for (item_id, ordinal) in [("item-1", 11), ("item-2", 12), ("item-3", 13)] {
        insert_item(db, thread_id, "turn-1", item_id, ordinal).await;
    }
    sqlx::query(
        "UPDATE thread_items SET started_at_ms = created_at_ms + 100, completed_at_ms = created_at_ms + 200 WHERE thread_id = ? AND turn_id = ? AND rollout_ordinal >= 12",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .execute(db)
    .await
    .expect("set legacy item timestamps");
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("publish legacy projection state after its rows");

    let first_page = list_segmented_legacy_items(
        &store,
        item_params(
            thread_id,
            Some("turn-1"),
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ),
    )
    .await
    .expect("read indexed legacy turn items")
    .expect("legacy projection exists");
    assert_eq!(item_ids(&first_page), vec!["item-1", "item-2"]);
    assert_eq!(
        first_page
            .items
            .iter()
            .map(|item| (item.started_at_ms, item.completed_at_ms))
            .collect::<Vec<_>>(),
        vec![(None, None), (Some(12_100), Some(12_200))]
    );

    let second_page = list_segmented_legacy_items(
        &store,
        item_params(
            thread_id,
            Some("turn-1"),
            first_page.next_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
        ),
    )
    .await
    .expect("read indexed legacy remaining turn items")
    .expect("legacy projection exists");
    assert_eq!(item_ids(&second_page), vec!["item-3"]);
    assert_eq!(second_page.items[0].started_at_ms, Some(13_100));
    assert_eq!(second_page.items[0].completed_at_ms, Some(13_200));

    let base = item_params(
        thread_id,
        Some("turn-1"),
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Asc,
    );
    let mut by_id = base.clone();
    by_id.item_ids = Some(vec!["item-1".to_string()]);
    let mut by_update = base.clone();
    by_update.sort_key = ItemSortKey::UpdatedAtOrdinal;
    let mut after_update = base.clone();
    after_update.after_updated_at_ordinal = Some(11);
    let mut before_update = base;
    before_update.before_updated_at_ordinal = Some(13);
    for params in [by_id, by_update, after_update, before_update] {
        assert!(matches!(
            list_segmented_legacy_items(&store, params).await,
            Err(ThreadStoreError::InvalidRequest { .. })
        ));
    }
}

#[tokio::test]
async fn segmented_legacy_summary_uses_last_agent_message_after_final_answer() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let rollout_len = write_segmented_legacy_rollout(home.path(), thread_id);
    let db = history_db(&store).await;
    insert_turn(
        db,
        thread_id,
        "turn-1",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        Some("user-1"),
        Some("agent-final"),
    )
    .await;
    for (item_id, ordinal) in [
        ("user-1", 11),
        ("agent-final", 12),
        ("agent-commentary", 13),
    ] {
        insert_item(db, thread_id, "turn-1", item_id, ordinal).await;
    }
    sqlx::query(
        "UPDATE thread_items SET started_at_ms = created_at_ms + 100, completed_at_ms = created_at_ms + 200 WHERE thread_id = ? AND turn_id = ? AND rollout_ordinal >= 12",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .execute(db)
    .await
    .expect("set legacy summary item timestamps");
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("publish current legacy projection state after its rows");

    let page = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("read completed legacy turn summary")
    .expect("current legacy projection exists");
    let summary_ids = page.turns[0]
        .items
        .iter()
        .map(|item| item.item_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(summary_ids, vec!["user-1", "agent-commentary"]);
    assert_eq!(
        page.turns[0]
            .items
            .iter()
            .map(|item| (item.started_at_ms, item.completed_at_ms))
            .collect::<Vec<_>>(),
        vec![(None, None), (Some(13_100), Some(13_200))]
    );
}

#[tokio::test]
async fn segmented_legacy_reads_reject_stale_projection_offsets() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    write_segmented_legacy_rollout(home.path(), thread_id);
    let rollout_len = append_segmented_legacy_turn(home.path(), thread_id, "turn-1");
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len - 1).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("insert stale legacy projection state");
    insert_turn(
        db,
        thread_id,
        "turn-1",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;

    let turns = list_existing_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("inspect stale legacy projection");
    assert!(
        turns.is_none(),
        "a projection behind the active rollout must use canonical history"
    );

    let turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("recover stale legacy projection")
    .expect("recovered legacy projection exists");
    assert_eq!(turn_ids(&turns), vec!["turn-1"]);
    let projected_offset = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .expect("read recovered legacy projection state");
    assert_eq!(projected_offset, i64::try_from(rollout_len).unwrap());
}

#[tokio::test]
async fn segmented_legacy_reads_reject_interrupted_backfill_until_projection_is_current() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    write_segmented_legacy_rollout(home.path(), thread_id);
    let rollout_len = append_segmented_legacy_turn(home.path(), thread_id, "turn-1");
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::MAX)
    .bind(100_i64)
    .execute(db)
    .await
    .expect("insert interrupted legacy projection state");
    insert_turn(
        db,
        thread_id,
        "turn-1",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        Some("item-1"),
        /*final_agent_item_id*/ None,
    )
    .await;
    insert_item(
        db, thread_id, "turn-1", "item-1", /*rollout_ordinal*/ 11,
    )
    .await;

    let turns = list_existing_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("inspect interrupted legacy projection");
    assert!(
        turns.is_none(),
        "interrupted backfill must not expose partial turns"
    );

    let turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("read completed legacy projection")
    .expect("completed projection must expose indexed turns");
    assert_eq!(turn_ids(&turns), vec!["turn-1"]);

    let items = list_segmented_legacy_items(
        &store,
        item_params(
            thread_id,
            Some("turn-1"),
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Asc,
        ),
    )
    .await
    .expect("read recovered legacy item projection")
    .expect("recovered projection must expose indexed items");
    assert_eq!(item_ids(&items), vec!["item-1"]);

    let projected_offset = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(db)
    .await
    .expect("read recovered legacy projection state");
    assert_eq!(projected_offset, i64::try_from(rollout_len).unwrap());
}

#[tokio::test]
async fn segmented_legacy_reads_accept_historical_fork_and_parent_metadata() {
    for (forked_from_id, parent_thread_id) in [
        (Some(ThreadId::new()), None),
        (None, Some(ThreadId::new())),
        (Some(ThreadId::new()), Some(ThreadId::new())),
    ] {
        let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
        let rollout_len = write_segmented_legacy_rollout_with_origin(
            home.path(),
            thread_id,
            /*history_base*/ None,
            forked_from_id,
            parent_thread_id,
        );
        let db = history_db(&store).await;
        insert_turn(
            db,
            thread_id,
            "turn-1",
            /*rollout_ordinal*/ 10,
            "completed",
            /*error_json*/ None,
            Some("item-1"),
            /*final_agent_item_id*/ None,
        )
        .await;
        insert_item(
            db, thread_id, "turn-1", "item-1", /*rollout_ordinal*/ 11,
        )
        .await;
        sqlx::query(
            "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
        )
        .bind(thread_id.to_string())
        .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
        .bind(100_i64)
        .execute(db)
        .await
        .expect("publish complete same-thread legacy projection after its rows");

        let turns = list_segmented_legacy_turns(
            &store,
            turn_params(
                thread_id,
                /*cursor*/ None,
                /*page_size*/ 1,
                SortDirection::Desc,
                StoredTurnItemsView::Summary,
            ),
        )
        .await
        .expect("read indexed history for a historically forked same-thread rollout")
        .expect("historical origin metadata must not exclude same-thread history");
        assert_eq!(turn_ids(&turns), vec!["turn-1"]);

        let items = list_segmented_legacy_items(
            &store,
            item_params(
                thread_id,
                Some("turn-1"),
                /*cursor*/ None,
                /*page_size*/ 1,
                SortDirection::Asc,
            ),
        )
        .await
        .expect("read items for a historically forked same-thread rollout")
        .expect("historical origin metadata must not exclude same-thread items");
        assert_eq!(item_ids(&items), vec!["item-1"]);
    }
}

#[tokio::test]
async fn segmented_legacy_index_preserves_implicit_compaction_only_turn() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    write_segmented_legacy_rollout(home.path(), thread_id);
    let path = rollout_path(home.path(), thread_id);
    let session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .expect("read canonical legacy session metadata");
    let compacted = RolloutItem::Compacted(Box::new(CompactedItem {
        message: String::new(),
        replacement_history: None,
        retained_context: None,
        retained_context_replay: None,
        guardian_history: None,
        mcp_resource_origins: None,
        window_number: None,
        first_window_id: None,
        previous_window_id: None,
        window_id: None,
        compaction_response_id: None,
        latest_token_usage_record: None,
        resume_metadata: None,
        segment_state_checkpoint: None,
    }));
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(path.as_path())
        .expect("open segmented legacy rollout");
    writeln!(
        file,
        "{}",
        serde_json::to_string(&RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: None,
            item: compacted.clone(),
        })
        .expect("serialize legacy compaction marker")
    )
    .expect("append legacy compaction marker");
    file.flush().expect("flush legacy compaction marker");

    let mut canonical = ThreadHistoryBuilder::new();
    canonical.handle_rollout_item_with_changes(&RolloutItem::SessionMeta(Box::new(session_meta)));
    canonical.handle_rollout_item_with_changes(&compacted);
    let canonical_turns = canonical.finish();
    assert_eq!(canonical_turns.len(), 1);
    assert_eq!(canonical_turns[0].id, "rollout-1");
    assert!(canonical_turns[0].items.is_empty());

    let indexed_turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("read indexed compaction-only legacy history")
    .expect("compaction-only legacy history must have a complete projection");
    assert_eq!(
        turn_ids(&indexed_turns),
        vec![canonical_turns[0].id.as_str()]
    );
    assert!(indexed_turns.turns[0].items.is_empty());
}

#[tokio::test]
async fn segmented_legacy_reads_reject_active_cross_thread_rollout_references() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let parent_id = ThreadId::new();
    write_segmented_legacy_rollout_with_origin(
        home.path(),
        child_id,
        /*history_base*/ None,
        Some(parent_id),
        /*parent_thread_id*/ None,
    );
    let child_path = rollout_path(home.path(), child_id);
    let reference = RolloutLine {
        timestamp: "2026-07-16T00:00:01.000Z".to_string(),
        ordinal: None,
        item: RolloutItem::RolloutReference(RolloutReferenceItem {
            rollout_id: Some(parent_id),
            rollout_path: rollout_path(home.path(), parent_id),
            thread_id: Some(parent_id),
            rollout_timestamp: None,
            segment_id: None,
            max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
            nth_user_message: None,
            compacted_replacement_history_filter_texts: None,
        }),
    };
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(child_path.as_path())
        .expect("open forked legacy rollout");
    writeln!(
        file,
        "{}",
        serde_json::to_string(&reference).expect("serialize inherited rollout reference")
    )
    .expect("append inherited rollout reference");
    file.flush().expect("flush inherited rollout reference");
    let rollout_len = fs::metadata(child_path.as_path())
        .expect("read forked legacy rollout length")
        .len();

    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(child_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("insert complete child projection state");
    insert_turn(
        db,
        parent_id,
        "parent-turn",
        /*rollout_ordinal*/ 1,
        "completed",
        /*error_json*/ None,
        Some("parent-item"),
        /*final_agent_item_id*/ None,
    )
    .await;
    insert_item(
        db,
        parent_id,
        "parent-turn",
        "parent-item",
        /*rollout_ordinal*/ 2,
    )
    .await;

    let turns = list_existing_segmented_legacy_turns(
        &store,
        turn_params(
            child_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("inspect inherited legacy turn projection");
    assert!(
        turns.is_none(),
        "child-only rows cannot replace an inherited parent rollout"
    );

    let items = list_segmented_legacy_items(
        &store,
        item_params(
            child_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
        ),
    )
    .await
    .expect("inspect inherited legacy item projection");
    assert!(items.is_none(), "inherited items remain parent-owned");

    let owners = sqlx::query_scalar::<_, String>(
        "SELECT thread_id FROM thread_items WHERE item_id = ? ORDER BY thread_id",
    )
    .bind("parent-item")
    .fetch_all(db)
    .await
    .expect("inspect inherited item ownership");
    assert_eq!(owners, vec![parent_id.to_string()]);
}

#[tokio::test]
async fn segmented_legacy_reads_reject_cross_thread_history_bases() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let parent_id = ThreadId::new();
    let rollout_len = write_segmented_legacy_rollout_with_history_base(
        home.path(),
        thread_id,
        Some(HistoryPosition {
            thread_id: parent_id,
            end_ordinal_exclusive: 5,
            end_byte_offset: 128,
        }),
    );
    let db = history_db(&store).await;
    insert_turn(
        db,
        parent_id,
        "parent-turn",
        /*rollout_ordinal*/ 1,
        "completed",
        /*error_json*/ None,
        Some("parent-item"),
        /*final_agent_item_id*/ None,
    )
    .await;
    insert_item(
        db,
        parent_id,
        "parent-turn",
        "parent-item",
        /*rollout_ordinal*/ 2,
    )
    .await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("insert cross-thread legacy projection state");
    insert_turn(
        db,
        thread_id,
        "child-turn",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;

    let turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("inspect inherited legacy projection");
    assert!(
        turns.is_none(),
        "child-only projected rows cannot replace inherited parent history"
    );

    let inherited_item_owners = sqlx::query_scalar::<_, String>(
        "SELECT thread_id FROM thread_items WHERE item_id = ? ORDER BY thread_id",
    )
    .bind("parent-item")
    .fetch_all(db)
    .await
    .expect("inspect physical ownership of inherited items");
    assert_eq!(
        inherited_item_owners,
        vec![parent_id.to_string()],
        "inherited parent items must not be copied into the child projection"
    );
}

#[tokio::test]
async fn segmented_legacy_reads_reject_same_thread_history_bases() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Legacy).await;
    let rollout_len = write_segmented_legacy_rollout_with_history_base(
        home.path(),
        thread_id,
        Some(HistoryPosition {
            thread_id,
            end_ordinal_exclusive: 5,
            end_byte_offset: 128,
        }),
    );
    let db = history_db(&store).await;
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(rollout_len).expect("rollout length fits SQLite integer"))
    .bind(100_i64)
    .execute(db)
    .await
    .expect("insert same-thread inherited legacy projection state");
    insert_turn(
        db,
        thread_id,
        "child-turn",
        /*rollout_ordinal*/ 10,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ None,
        /*final_agent_item_id*/ None,
    )
    .await;

    let turns = list_segmented_legacy_turns(
        &store,
        turn_params(
            thread_id,
            /*cursor*/ None,
            /*page_size*/ 1,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ),
    )
    .await
    .expect("inspect same-thread inherited legacy projection");
    assert!(
        turns.is_none(),
        "a frozen history-base cutoff cannot be replaced by unfiltered indexed rows"
    );
}

#[tokio::test]
async fn source_history_preserves_attached_visibility() {
    for attached in [false, true] {
        let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
        let parent = ThreadId::new();
        let parent_path = rollout_path(home.path(), parent);
        write_rollout(&parent_path, parent, None);
        let started = |id: &str| {
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: id.to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            }))
        };
        append_timeline_record(&parent_path, 1, started("parent-turn"));
        append_timeline_record(
            &parent_path,
            2,
            timeline_user_item(parent, "parent-turn", "parent-item", "parent text"),
        );
        let child_path = rollout_path(home.path(), child);
        write_rollout(
            &child_path,
            child,
            Some(history_position(&parent_path, parent, 3)),
        );
        let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(&child_path)
            .await
            .unwrap()
            .0;
        let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
            panic!("child must start with metadata");
        };
        meta.meta.attached_thread = attached;
        meta.meta.forked_from_id = Some(parent);
        meta.meta.forked_from_ordinal_exclusive = Some(3);
        fs::write(
            &child_path,
            format!("{}\n", serde_json::to_string(&lines[0]).unwrap()),
        )
        .unwrap();
        append_timeline_record(&child_path, 4, started("child-turn"));
        append_timeline_record(
            &child_path,
            5,
            timeline_user_item(child, "child-turn", "child-item", "child text"),
        );

        let turns = store
            .list_turns(turn_params(
                child,
                None,
                10,
                SortDirection::Asc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .unwrap();
        let items = store
            .list_items(item_params(child, None, None, 10, SortDirection::Asc))
            .await
            .unwrap();
        if attached {
            assert_eq!(turn_ids(&turns), ["child-turn"]);
            assert_eq!(item_ids(&items), ["child-item"]);
        } else {
            assert_eq!(turn_ids(&turns), ["parent-turn", "child-turn"]);
            assert_eq!(item_ids(&items), ["parent-item", "child-item"]);
        }
    }
}

/// Three same-owner physical rollouts with two turns spanning both rotation boundaries.
struct ChildLookupFixture {
    home: TempDir,
    store: LocalThreadStore,
    child: ThreadId,
    parent: ThreadId,
    oldest: std::path::PathBuf,
    middle: std::path::PathBuf,
    middle_id: ThreadId,
    root: std::path::PathBuf,
    unrelated_dir: std::path::PathBuf,
}

async fn child_lookup_fixture() -> ChildLookupFixture {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let oldest_id = ThreadId::new();
    let middle_id = ThreadId::new();
    let oldest = selected_rollout_path(home.path(), child, oldest_id);
    write_rollout(&oldest, child, None);
    update_test_rollout_meta(&oldest, |meta| {
        meta.forked_from_id = Some(parent);
        meta.subagent_history_start_ordinal = Some(3);
    })
    .await;
    let start = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    let complete = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        }))
    };
    append_timeline_record(&oldest, 1, start("inherited"));
    append_timeline_record(
        &oldest,
        2,
        timeline_user_item(child, "inherited", "inherited-item", "inherited"),
    );
    append_timeline_record(&oldest, 3, start("split"));
    append_timeline_record(
        &oldest,
        4,
        timeline_user_item(child, "split", "first-item", "first"),
    );
    let middle = selected_rollout_path(home.path(), child, middle_id);
    write_rollout(
        &middle,
        child,
        Some(history_position(&oldest, oldest_id, 5)),
    );
    update_test_rollout_meta(&middle, |meta| {
        meta.forked_from_id = Some(parent);
        meta.subagent_history_start_ordinal = Some(3);
    })
    .await;
    append_timeline_record(
        &middle,
        6,
        timeline_user_item(child, "split", "middle-item", "middle"),
    );
    append_timeline_record(&middle, 7, complete("split"));
    append_timeline_record(&middle, 8, start("latest"));
    append_timeline_record(
        &middle,
        9,
        timeline_user_item(child, "latest", "latest-item", "latest"),
    );
    let root = rollout_path(home.path(), child);
    write_rollout(&root, child, Some(history_position(&middle, middle_id, 10)));
    update_test_rollout_meta(&root, |meta| {
        meta.forked_from_id = Some(parent);
        meta.subagent_history_start_ordinal = Some(3);
    })
    .await;
    append_timeline_record(&root, 11, complete("latest"));
    let unrelated_dir = home.path().join("sessions/2024/01/01");
    fs::create_dir_all(&unrelated_dir).unwrap();
    ChildLookupFixture {
        home,
        store,
        child,
        parent,
        oldest,
        middle,
        middle_id,
        root,
        unrelated_dir,
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn child_source_snapshot_reuses_directory_selection_until_rename_or_replacement() {
    use std::io::Read;

    let fixture = child_lookup_fixture().await;
    let mut watch = watch_history_file_opens(&fixture.unrelated_dir);
    let turns = turn_params(
        fixture.child,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let first = fixture.store.list_turns(turns.clone()).await.unwrap();
    assert_eq!(turn_ids(&first), ["latest", "split"]);
    // The first persistent scan creates its table in the same transaction as the row.
    let has_cache: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'frodex_source_scan_cache')",
    )
    .fetch_one(history_db(&fixture.store).await)
    .await
    .unwrap();
    if has_cache {
        assert_eq!(staged_scan_rows(&fixture.store, fixture.child).await, 0);
    }
    let mut events = [0_u8; 4096];
    assert!(watch.read(&mut events).unwrap() > 0);
    let warm = fixture.store.list_turns(turns.clone()).await.unwrap();
    assert_eq!(
        serde_json::to_value(&warm).unwrap(),
        serde_json::to_value(&first).unwrap()
    );
    let items = fixture
        .store
        .list_items(item_params(
            fixture.child,
            None,
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(
        item_ids(&items),
        ["latest-item", "middle-item", "first-item"]
    );
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let held = fixture.home.path().join("held-middle.jsonl");
    fs::rename(&fixture.middle, &held).unwrap();
    assert!(fixture.store.list_turns(turns.clone()).await.is_err());
    let renamed_dir = fixture.home.path().join("sessions/2027/01/01");
    fs::create_dir_all(&renamed_dir).unwrap();
    let renamed = renamed_dir.join(fixture.middle.file_name().unwrap());
    fs::rename(&held, &renamed).unwrap();
    let recovered = fixture.store.list_turns(turns.clone()).await.unwrap();
    assert_eq!(turn_ids(&recovered), ["latest", "split"]);
    assert!(watch.read(&mut events).unwrap() > 0);
    let warm = fixture.store.list_turns(turns).await.unwrap();
    assert_eq!(turn_ids(&warm), ["latest", "split"]);
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let bytes = fs::read_to_string(&renamed).unwrap();
    let replacement = renamed.with_extension("replacement");
    let changed = bytes.replace("middle-item", "reword-item");
    assert_eq!(changed.len(), bytes.len());
    fs::write(&replacement, changed).unwrap();
    fs::rename(&replacement, &renamed).unwrap();
    let items = fixture
        .store
        .list_items(item_params(
            fixture.child,
            None,
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(
        item_ids(&items),
        ["latest-item", "reword-item", "first-item"]
    );
    assert_eq!(
        fs::read_to_string(&fixture.oldest).unwrap().lines().count(),
        5
    );
}

#[tokio::test]
async fn child_source_snapshot_revalidates_cutoff_and_selected_root() {
    let fixture = child_lookup_fixture().await;
    let turns = turn_params(
        fixture.child,
        None,
        1,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let first = fixture.store.list_turns(turns).await.unwrap();
    let old_cursor = first.next_cursor.unwrap();
    let cutoff = history_position(&fixture.middle, fixture.middle_id, 7);
    let original = fs::read_to_string(&fixture.root).unwrap();
    let (_, continuation) = original.split_once('\n').unwrap();
    let mut header = codex_rollout::RolloutRecorder::load_rollout_lines(&fixture.root)
        .await
        .unwrap()
        .0
        .remove(0);
    header.ordinal = Some(7);
    let RolloutItem::SessionMeta(meta) = &mut header.item else {
        panic!("expected session metadata");
    };
    meta.meta.history_base = Some(cutoff);
    let mut rewritten = Vec::new();
    serde_json::to_writer(&mut rewritten, &header).unwrap();
    rewritten.push(b'\n');
    for ordinal in 8..11 {
        serde_json::to_writer(
            &mut rewritten,
            &RolloutLine {
                timestamp: "2026-07-16T00:00:00.000Z".to_string(),
                ordinal: Some(ordinal),
                item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
            },
        )
        .unwrap();
        rewritten.push(b'\n');
    }
    rewritten.extend_from_slice(continuation.as_bytes());
    fs::write(&fixture.root, rewritten).unwrap();
    let items = fixture
        .store
        .list_items(item_params(
            fixture.child,
            None,
            None,
            10,
            SortDirection::Desc,
        ))
        .await
        .unwrap();
    assert_eq!(item_ids(&items), ["middle-item", "first-item"]);
    let replacement_id = ThreadId::new();
    let replacement = selected_rollout_path(fixture.home.path(), fixture.child, replacement_id);
    write_rollout_with_end(&replacement, fixture.child, None, 3);
    update_test_rollout_meta(&replacement, |meta| {
        meta.forked_from_id = Some(fixture.parent);
        meta.subagent_history_start_ordinal = Some(3);
    })
    .await;
    append_timeline_record(
        &replacement,
        3,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "replacement".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    select_rollout_path(&fixture.store, fixture.child, replacement).await;
    let page = fixture
        .store
        .list_turns(turn_params(
            fixture.child,
            None,
            5,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&page), ["replacement"]);
    let stale = fixture
        .store
        .list_turns(turn_params(
            fixture.child,
            Some(old_cursor),
            1,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await;
    assert!(matches!(
        stale,
        Err(ThreadStoreError::InvalidRequest { .. })
    ));
}

#[tokio::test]
async fn canceling_child_source_page_releases_cached_scan() {
    let fixture = child_lookup_fixture().await;
    let params = turn_params(
        fixture.child,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    fixture.store.list_turns(params.clone()).await.unwrap();
    let pause = uncertified_items::inject_root_scan_pause(fixture.child);
    let worker = fixture.store.clone();
    let task_params = params.clone();
    let task = tokio::spawn(async move { worker.list_turns(task_params).await });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let page = tokio::time::timeout(Duration::from_secs(10), fixture.store.list_turns(params))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(turn_ids(&page), ["latest", "split"]);
}

#[tokio::test]
async fn child_source_snapshot_rechecks_external_replacement_during_validation() {
    for in_place in [false, true] {
        let fixture = child_lookup_fixture().await;
        let params = item_params(fixture.child, None, None, 10, SortDirection::Desc);
        let before = fixture.store.list_items(params.clone()).await.unwrap();
        assert_eq!(
            item_ids(&before),
            ["latest-item", "middle-item", "first-item"]
        );
        let pause = uncertified_items::inject_index_pause(fixture.child);
        let worker = fixture.store.clone();
        let task = tokio::spawn(async move { worker.list_items(params).await });
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .unwrap();
        let old = fs::read_to_string(&fixture.middle).unwrap();
        let changed = old.replace("middle-item", "reword-item");
        assert_eq!(old.len(), changed.len());
        if in_place {
            fs::write(&fixture.middle, changed).unwrap();
        } else {
            let replacement = fixture.middle.with_extension("replacement");
            fs::write(&replacement, changed).unwrap();
            fs::rename(&replacement, &fixture.middle).unwrap();
        }
        pause.release.notify_one();
        let result = task.await.unwrap();
        match result {
            Ok(page) => assert_eq!(
                item_ids(&page),
                ["latest-item", "reword-item", "first-item"]
            ),
            Err(ThreadStoreError::Conflict { .. }) => {}
            Err(error) => panic!("unexpected error after replacement: {error}"),
        }
    }
}

#[tokio::test]
async fn child_source_snapshot_preserves_pages_with_automatic_migration() {
    let fixture = child_lookup_fixture().await;
    let turns = turn_params(
        fixture.child,
        None,
        5,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let before = fixture.store.list_turns(turns.clone()).await.unwrap();
    let items = item_params(fixture.child, None, None, 10, SortDirection::Desc);
    let before_items = fixture.store.list_items(items.clone()).await.unwrap();
    fixture.store.start_automatic_rollout_migration();
    let after = fixture.store.list_turns(turns).await.unwrap();
    let after_items = fixture.store.list_items(items).await.unwrap();
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    assert_eq!(
        serde_json::to_value(after_items).unwrap(),
        serde_json::to_value(before_items).unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn child_source_snapshot_falls_back_for_symlinked_storage() {
    use std::os::unix::fs::symlink;

    let fixture = child_lookup_fixture().await;
    let sessions = fixture.home.path().join("sessions");
    let target = fixture.home.path().join("sessions-real");
    fs::rename(&sessions, &target).unwrap();
    symlink(&target, &sessions).unwrap();
    let params = item_params(fixture.child, None, None, 10, SortDirection::Desc);
    let first = fixture.store.list_items(params.clone()).await.unwrap();
    assert_eq!(
        item_ids(&first),
        ["latest-item", "middle-item", "first-item"]
    );
    let old = fs::read_to_string(&fixture.middle).unwrap();
    let changed = old.replace("middle-item", "reword-item");
    assert_eq!(old.len(), changed.len());
    let replacement = fixture.middle.with_extension("replacement");
    fs::write(&replacement, changed).unwrap();
    fs::rename(&replacement, &fixture.middle).unwrap();
    let next = fixture.store.list_items(params).await.unwrap();
    assert_eq!(
        item_ids(&next),
        ["latest-item", "reword-item", "first-item"]
    );
}

async fn update_test_rollout_meta(path: &std::path::Path, update: impl FnOnce(&mut SessionMeta)) {
    let mut lines = codex_rollout::RolloutRecorder::load_rollout_lines(path)
        .await
        .unwrap()
        .0;
    let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
        panic!("rollout must start with metadata");
    };
    update(&mut meta.meta);
    let mut encoded = Vec::new();
    for line in lines {
        serde_json::to_writer(&mut encoded, &line).unwrap();
        encoded.push(b'\n');
    }
    fs::write(path, encoded).unwrap();
}

async fn attached_rotated_visibility_fixture() -> (
    TempDir,
    LocalThreadStore,
    ThreadId,
    std::path::PathBuf,
    std::path::PathBuf,
    std::path::PathBuf,
    HistoryPosition,
) {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let hidden = rollout_path(home.path(), parent);
    let started = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        }))
    };
    let completed = |id: &str| {
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: id.to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        }))
    };
    write_rollout(&hidden, parent, None);
    append_timeline_record(&hidden, 1, started("parent-turn"));
    append_timeline_record(
        &hidden,
        2,
        timeline_user_item(parent, "parent-turn", "parent-item", "hidden"),
    );
    append_timeline_record(&hidden, 3, completed("parent-turn"));
    let parent_base = history_position(&hidden, parent, 4);

    let visible_id = ThreadId::new();
    let visible = selected_rollout_path(home.path(), child, visible_id);
    write_rollout(&visible, child, Some(parent_base));
    update_test_rollout_meta(&visible, |meta| {
        meta.attached_thread = true;
        meta.forked_from_id = Some(parent);
        meta.forked_from_ordinal_exclusive = Some(parent_base.end_ordinal_exclusive);
    })
    .await;
    append_timeline_record(&visible, 5, started("older-turn"));
    append_timeline_record(
        &visible,
        6,
        timeline_user_item(child, "older-turn", "older-item", "older"),
    );
    append_timeline_record(&visible, 7, completed("older-turn"));
    let visible_base = history_position(&visible, visible_id, 8);
    append_timeline_record(
        &visible,
        8,
        timeline_user_item(child, "older-turn", "excluded-item", "after cutoff"),
    );

    let root = rollout_path(home.path(), child);
    write_rollout(&root, child, Some(visible_base));
    update_test_rollout_meta(&root, |meta| {
        meta.attached_thread = true;
        meta.forked_from_id = Some(parent);
        meta.forked_from_ordinal_exclusive = Some(parent_base.end_ordinal_exclusive);
    })
    .await;
    for (ordinal, id, item) in [
        (9, "first-turn", "first-item"),
        (12, "last-turn", "last-item"),
    ] {
        append_timeline_record(&root, ordinal, started(id));
        append_timeline_record(
            &root,
            ordinal + 1,
            timeline_user_item(child, id, item, item),
        );
        append_timeline_record(&root, ordinal + 2, completed(id));
    }
    (home, store, child, hidden, visible, root, visible_base)
}

#[tokio::test]
async fn attached_rotated_pages_exclude_missing_parent_and_preserve_cursors() {
    let (_home, store, child, hidden, _visible, _root, _) =
        attached_rotated_visibility_fixture().await;
    let turn_request = turn_params(
        child,
        None,
        2,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let item_request = item_params(child, None, None, 2, SortDirection::Desc);
    let turns = store.list_turns(turn_request.clone()).await.unwrap();
    assert_eq!(turn_ids(&turns), ["last-turn", "first-turn"]);
    let older_turn_request = turn_params(
        child,
        turns.next_cursor.clone(),
        2,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    assert!(older_turn_request.cursor.is_some());
    let older_turns = store.list_turns(older_turn_request.clone()).await.unwrap();
    assert_eq!(turn_ids(&older_turns), ["older-turn"]);
    assert!(older_turns.next_cursor.is_none());
    let reverse_turn_request = turn_params(
        child,
        older_turns.backwards_cursor.clone(),
        2,
        SortDirection::Asc,
        StoredTurnItemsView::NotLoaded,
    );
    assert!(reverse_turn_request.cursor.is_some());
    let reverse_turns = store
        .list_turns(reverse_turn_request.clone())
        .await
        .unwrap();
    assert_eq!(turn_ids(&reverse_turns), ["older-turn", "first-turn"]);

    let items = store.list_items(item_request.clone()).await.unwrap();
    assert_eq!(item_ids(&items), ["last-item", "first-item"]);
    let older_item_request = item_params(
        child,
        None,
        items.next_cursor.clone(),
        2,
        SortDirection::Desc,
    );
    assert!(older_item_request.position.is_some());
    let older_items = store.list_items(older_item_request.clone()).await.unwrap();
    assert_eq!(item_ids(&older_items), ["older-item"]);
    assert!(older_items.next_cursor.is_none());
    let reverse_item_request = item_params(
        child,
        None,
        older_items.backwards_cursor.clone(),
        2,
        SortDirection::Asc,
    );
    assert!(reverse_item_request.position.is_some());
    let reverse_items = store
        .list_items(reverse_item_request.clone())
        .await
        .unwrap();
    assert_eq!(item_ids(&reverse_items), ["older-item", "first-item"]);

    fs::remove_file(hidden).unwrap();
    for (request, expected) in [
        (turn_request, turns),
        (older_turn_request, older_turns),
        (reverse_turn_request, reverse_turns),
    ] {
        let page = store.list_turns(request).await.unwrap();
        assert_eq!(
            serde_json::to_value(page).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }
    for (request, expected) in [
        (item_request, items),
        (older_item_request, older_items),
        (reverse_item_request, reverse_items),
    ] {
        let page = store.list_items(request).await.unwrap();
        assert_eq!(
            serde_json::to_value(page).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }
    assert!(matches!(
        store.resolve_rollout_lineage(child).await,
        Err(ThreadStoreError::InvalidRequest { message }) if message.contains("missing source rollout")
    ));
}

#[tokio::test]
async fn attached_rotated_pages_reject_missing_visible_source_and_invalid_cursor() {
    let (_home, store, child, hidden, visible, _root, _) =
        attached_rotated_visibility_fixture().await;
    fs::remove_file(hidden).unwrap();
    let turns = turn_params(
        child,
        None,
        2,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let items = item_params(child, None, None, 2, SortDirection::Desc);
    store.list_turns(turns.clone()).await.unwrap();
    store.list_items(items.clone()).await.unwrap();
    let wrong_root =
        serialize_cursor(child, ThreadId::new(), CursorScope::Turns, 9, false).unwrap();
    assert!(matches!(
        store
            .list_turns(turn_params(
                child,
                Some(wrong_root),
                2,
                SortDirection::Desc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await,
        Err(ThreadStoreError::InvalidRequest { .. })
    ));
    fs::remove_file(visible).unwrap();
    for error in [
        store.list_turns(turns).await.unwrap_err(),
        store.list_items(items).await.unwrap_err(),
    ] {
        assert!(
            matches!(&error, ThreadStoreError::InvalidRequest { message } if message.contains("missing source rollout")),
            "unexpected missing-visible-source error: {error:?}"
        );
    }
}

#[tokio::test]
async fn non_attached_rotated_pages_reject_missing_inherited_source() {
    let (_home, store, child, hidden, visible, root, visible_base) =
        attached_rotated_visibility_fixture().await;
    update_test_rollout_meta(&visible, |meta| meta.attached_thread = false).await;
    let base = history_position(
        &visible,
        visible_base.thread_id,
        visible_base.end_ordinal_exclusive,
    );
    update_test_rollout_meta(&root, |meta| {
        meta.attached_thread = false;
        meta.history_base = Some(base);
    })
    .await;
    let params = turn_params(
        child,
        None,
        10,
        SortDirection::Desc,
        StoredTurnItemsView::NotLoaded,
    );
    let page = store.list_turns(params.clone()).await.unwrap();
    assert_eq!(
        turn_ids(&page),
        ["last-turn", "first-turn", "older-turn", "parent-turn"]
    );
    fs::remove_file(hidden).unwrap();
    let error = store.list_turns(params).await;
    eprintln!("missing inherited source result: {error:?}");
    assert!(matches!(
        error,
        Err(ThreadStoreError::Conflict { message }) if message == "could not resolve rotated history sources"
    ));
}

#[tokio::test]
async fn non_attached_corrupt_inherited_source_is_not_reported_missing() {
    let (_home, store, child, hidden, visible, root, visible_base) =
        attached_rotated_visibility_fixture().await;
    update_test_rollout_meta(&visible, |meta| meta.attached_thread = false).await;
    let base = history_position(
        &visible,
        visible_base.thread_id,
        visible_base.end_ordinal_exclusive,
    );
    update_test_rollout_meta(&root, |meta| {
        meta.attached_thread = false;
        meta.history_base = Some(base);
    })
    .await;
    fs::write(hidden, b"not a rollout\n").unwrap();
    let error = store
        .list_turns(turn_params(
            child,
            None,
            10,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect_err("corrupt source must fail closed");
    assert!(
        !matches!(&error, ThreadStoreError::Conflict { message } if message == "could not resolve rotated history sources"),
        "corruption must not be normalized as a missing source: {error:?}"
    );
}

#[tokio::test]
async fn reference_backed_fork_reselects_each_same_rollout_segment() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let root = rollout_path(home.path(), child);
    let parent_root = rollout_path(home.path(), parent);
    let ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let paths = [0, 1].map(|index| {
        home.path()
            .join("rotated_rollout_segments")
            .join(parent.to_string())
            .join(ids[index].to_string())
            .join(parent_root.file_name().unwrap())
    });
    let starts = [0, 4, 9];
    for index in 0..3 {
        let path = if index == 2 {
            &parent_root
        } else {
            &paths[index]
        };
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let meta = SessionMeta {
            id: parent,
            session_id: parent.into(),
            history_mode: ThreadHistoryMode::Paginated,
            segment_id: Some(ids[index]),
            ..Default::default()
        };
        let line = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(starts[index]),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine { meta, git: None })),
        };
        fs::write(path, format!("{}\n", serde_json::to_string(&line).unwrap())).unwrap();
        let start = if index == 0 {
            1
        } else {
            append_timeline_record(
                path,
                starts[index] + 1,
                RolloutItem::RolloutReference(RolloutReferenceItem {
                    rollout_id: Some(parent),
                    rollout_path: paths[index - 1].clone(),
                    thread_id: Some(parent),
                    rollout_timestamp: None,
                    segment_id: Some(ids[index - 1]),
                    max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                    nth_user_message: None,
                    compacted_replacement_history_filter_texts: None,
                }),
            );
            starts[index] + 2
        };
        let turn_id = format!("turn-{index}");
        append_timeline_record(
            path,
            start,
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: turn_id.clone(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            })),
        );
        append_timeline_record(
            path,
            start + 1,
            timeline_user_item(parent, &turn_id, &format!("item-{index}"), "visible"),
        );
        append_timeline_record(
            path,
            start + 2,
            RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                client_turn_id: None,
                turn_id,
                root_turn_id: None,
                last_agent_message: None,
                error: None,
                started_at: Some(10),
                completed_at: Some(20),
                duration_ms: Some(10_000),
                time_to_first_token_ms: None,
            })),
        );
    }
    let base = history_position(&parent_root, parent, 14);
    write_rollout(&root, child, Some(base));
    update_test_rollout_meta(&root, |meta| meta.forked_from_id = Some(parent)).await;
    for path in &paths {
        let compressed = path.with_extension("jsonl.zst");
        fs::write(
            &compressed,
            zstd::encode_all(fs::read(path).unwrap().as_slice(), 0).unwrap(),
        )
        .unwrap();
        fs::remove_file(path).unwrap();
    }
    let (graph, scan) = uncertified_items::indexed_sources(&store, child)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(graph.lineage.segments().len(), 4);
    assert_eq!(graph.lineage.segments()[0].rollout_id(), parent);
    assert_eq!(graph.lineage.segments()[1].rollout_id(), parent);
    assert_ne!(
        graph.lineage.segments()[0].segment_id,
        graph.lineage.segments()[1].segment_id
    );
    let page = store
        .list_turns(turn_params(
            child,
            None,
            2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&page), ["turn-2", "turn-1"]);
    let older = store
        .list_turns(turn_params(
            child,
            page.next_cursor,
            2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .unwrap();
    assert_eq!(turn_ids(&older), ["turn-0"]);
    assert!(older.next_cursor.is_none());
    let collision = home
        .path()
        .join("sessions")
        .join(parent_root.file_name().unwrap());
    fs::copy(&parent_root, &collision).unwrap();
    assert_eq!(
        codex_rollout::find_rollout_path_by_rollout_id(home.path(), parent)
            .await
            .unwrap(),
        Some(collision.clone())
    );
    assert!(
        uncertified_items::discover_cached(&store, child, &scan)
            .await
            .unwrap()
            .is_none(),
        "a new selected root candidate must invalidate the scan"
    );
    fs::remove_file(collision).unwrap();
    let pause = uncertified_items::inject_index_pause(child);
    let concurrent_store = store.clone();
    let check = tokio::spawn(async move {
        uncertified_items::discover_cached(&concurrent_store, child, &scan).await
    });
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    let selected = paths[1].with_extension("jsonl.zst");
    let replacement = home.path().join("replacement.zst");
    fs::copy(&selected, &replacement).unwrap();
    fs::rename(&replacement, &selected).unwrap();
    pause.release.notify_one();
    assert!(
        check.await.unwrap().unwrap().is_none(),
        "a replaced physical segment must invalidate the scan"
    );
}

#[tokio::test]
async fn attached_rotated_pages_reject_invalid_visible_cutoff_coordinates() {
    for coordinate in ["ordinal", "byte"] {
        let (_home, store, child, hidden, _visible, root, mut visible_base) =
            attached_rotated_visibility_fixture().await;
        fs::remove_file(hidden).unwrap();
        let params = turn_params(
            child,
            None,
            2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        );
        store.list_turns(params.clone()).await.unwrap();
        match coordinate {
            "ordinal" => visible_base.end_ordinal_exclusive -= 1,
            "byte" => visible_base.end_byte_offset += 1,
            _ => unreachable!(),
        }
        update_test_rollout_meta(&root, |meta| meta.history_base = Some(visible_base)).await;
        let error = store.list_turns(params).await.unwrap_err();
        assert!(
            matches!(&error, ThreadStoreError::InvalidRequest { message } if message.contains("cutoff")),
            "unexpected {coordinate} cutoff error: {error:?}"
        );
    }
}

#[tokio::test]
async fn attached_rotated_pages_reject_visible_source_replacement_during_read() {
    let (_home, store, child, hidden, visible, _root, _) =
        attached_rotated_visibility_fixture().await;
    fs::remove_file(hidden).unwrap();
    let pause = inject_source_item_pause(child);
    let reader = store.clone();
    let request = tokio::spawn(async move {
        reader
            .list_items(item_params(child, None, None, 2, SortDirection::Desc))
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("page reached source revalidation");
    let replacement = visible.with_extension("replacement");
    fs::write(&replacement, fs::read(&visible).unwrap()).unwrap();
    fs::rename(replacement, visible).unwrap();
    pause.release.notify_one();
    assert!(matches!(
        request.await.unwrap(),
        Err(ThreadStoreError::Conflict { message }) if message == "rotated thread sources changed while listing items"
    ));
}

#[tokio::test]
async fn attached_rotated_pages_reject_cycles_at_the_visibility_boundary() {
    for target_root in [false, true] {
        let (_home, store, child, hidden, visible, _root, visible_base) =
            attached_rotated_visibility_fixture().await;
        fs::remove_file(hidden).unwrap();
        let target = if target_root {
            child
        } else {
            visible_base.thread_id
        };
        update_test_rollout_meta(&visible, |meta| {
            meta.history_base.as_mut().unwrap().thread_id = target;
        })
        .await;
        assert_eq!(
            rollout_end_byte_offset(&visible, visible_base.end_ordinal_exclusive),
            visible_base.end_byte_offset,
        );
        let error = store
            .resolve_rollout_lineage_for_history_page(child)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ThreadStoreError::InvalidRequest { message } if message.contains("cycle detected")),
            "unexpected direct cycle error: {error:?}"
        );
        for error in [
            store
                .list_turns(turn_params(
                    child,
                    None,
                    2,
                    SortDirection::Desc,
                    StoredTurnItemsView::NotLoaded,
                ))
                .await
                .unwrap_err(),
            store
                .list_items(item_params(child, None, None, 2, SortDirection::Desc))
                .await
                .unwrap_err(),
            store.resolve_rollout_lineage(child).await.unwrap_err(),
        ] {
            assert!(
                matches!(&error, ThreadStoreError::InvalidRequest { message } if message.contains("cycle detected")),
                "unexpected direct cycle error: {error:?}"
            );
        }
    }
}

#[tokio::test]
async fn attached_visibility_boundary_uses_selected_path_for_duplicate_rollout_id() {
    let (home, store, child, hidden, visible, _root, visible_base) =
        attached_rotated_visibility_fixture().await;
    let parent = codex_rollout::read_session_meta_line_exact(&hidden)
        .await
        .unwrap()
        .meta
        .id;
    let duplicate = home.path().join("sessions").join(format!(
        "rollout-2026-07-16T00-00-00-{parent}_{child}.jsonl"
    ));
    fs::copy(&hidden, &duplicate).unwrap();
    assert_eq!(
        codex_rollout::find_rollout_path_by_rollout_id(home.path(), child)
            .await
            .unwrap(),
        Some(duplicate.clone())
    );
    update_test_rollout_meta(&visible, |meta| {
        meta.history_base.as_mut().unwrap().thread_id = child;
    })
    .await;
    assert_eq!(
        rollout_end_byte_offset(&visible, visible_base.end_ordinal_exclusive),
        visible_base.end_byte_offset,
    );
    let page = store
        .resolve_rollout_lineage_for_history_page(child)
        .await
        .unwrap();
    assert_eq!(page.segments().len(), 2);
    let complete = store.resolve_rollout_lineage(child).await.unwrap();
    assert_eq!(complete.segments()[0].rollout_path(), duplicate);
}

#[tokio::test]
async fn indexed_native_history_admission_preserves_attached_visibility() {
    let (root_home, root_store, root_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root_offset = i64::try_from(
        fs::metadata(rollout_path(root_home.path(), root_id))
            .unwrap()
            .len(),
    )
    .expect("root byte offset fits SQLite");
    sqlx::query(
        "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 1)",
    )
    .bind(root_id.to_string())
    .bind(root_offset)
    .execute(history_db(&root_store).await)
    .await
    .expect("seed complete root projection");
    assert!(
        super::indexed_same_thread_lineage(&root_store, root_id)
            .await
            .expect("inspect root indexed admission")
            .is_some(),
        "a complete root without a fork remains eligible"
    );

    for attached in [false, true] {
        let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
        let parent_id = ThreadId::new();
        let parent_path = rollout_path(home.path(), parent_id);
        let started = |turn_id: &str| {
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: turn_id.to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: Some(10),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            }))
        };
        let completed = |turn_id: &str| {
            RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                client_turn_id: None,
                turn_id: turn_id.to_string(),
                root_turn_id: None,
                last_agent_message: None,
                error: None,
                started_at: Some(10),
                completed_at: Some(20),
                duration_ms: Some(10_000),
                time_to_first_token_ms: None,
            }))
        };
        write_rollout(&parent_path, parent_id, /*history_base*/ None);
        append_timeline_record(&parent_path, 1, started("parent-turn"));
        append_timeline_record(
            &parent_path,
            2,
            timeline_user_item(parent_id, "parent-turn", "parent-item", "parent-item"),
        );
        append_timeline_record(&parent_path, 3, completed("parent-turn"));
        for ordinal in 4..6 {
            append_timeline_record(
                &parent_path,
                ordinal,
                RolloutItem::EventMsg(EventMsg::ShutdownComplete),
            );
        }
        append_timeline_record(&parent_path, 6, started("late-parent-turn"));
        append_timeline_record(
            &parent_path,
            7,
            timeline_user_item(
                parent_id,
                "late-parent-turn",
                "late-parent-item",
                "late-parent-item",
            ),
        );
        append_timeline_record(&parent_path, 8, completed("late-parent-turn"));
        let path = rollout_path(home.path(), thread_id);
        let line = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(6),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    session_id: thread_id.into(),
                    id: thread_id,
                    history_mode: ThreadHistoryMode::Paginated,
                    history_base: Some(history_position(
                        parent_path.as_path(),
                        parent_id,
                        /*end_ordinal_exclusive*/ 6,
                    )),
                    forked_from_id: Some(parent_id),
                    forked_from_ordinal_exclusive: Some(6),
                    attached_thread: attached,
                    ..SessionMeta::default()
                },
                git: None,
            })),
        };
        fs::write(
            path.as_path(),
            format!(
                "{}\n",
                serde_json::to_string(&line).expect("serialize native history")
            ),
        )
        .expect("write native history with an attached presentation boundary");
        append_timeline_record(&path, 7, started("child-turn"));
        append_timeline_record(
            &path,
            8,
            timeline_user_item(thread_id, "child-turn", "child-item", "child-item"),
        );
        append_timeline_record(&path, 9, completed("child-turn"));
        append_timeline_record(&path, 10, RolloutItem::EventMsg(EventMsg::ShutdownComplete));
        assert!(
            store
                .rebuild_history_projection_with_certificate(thread_id)
                .await
                .expect("rebuild the selected history"),
            "the fixture must have a complete root projection"
        );
        assert!(
            projection_state(&store, thread_id)
                .await
                .expect("read projection state")
                .expect("root projection exists")
                .lineage_complete
        );
        let db = history_db(&store).await;
        let (root_parent_items, physical_parent_items): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM thread_items WHERE thread_id = ? AND item_id = 'parent-item'), (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)",
        )
        .bind(thread_id.to_string())
        .bind(parent_id.to_string())
        .fetch_one(db)
        .await
        .expect("inspect projection ownership");
        assert_eq!((root_parent_items, physical_parent_items), (1, 0));
        let indexed = super::indexed_same_thread_lineage(&store, thread_id)
            .await
            .expect("inspect indexed admission");
        assert!(
            indexed.is_none(),
            "forked histories require lineage resolution"
        );
        let expected_turns = if attached {
            vec!["child-turn"]
        } else {
            vec!["parent-turn", "child-turn"]
        };
        let expected_items = if attached {
            vec!["child-item"]
        } else {
            vec!["parent-item", "child-item"]
        };
        let turns = store
            .list_turns(turn_params(
                thread_id,
                None,
                10,
                SortDirection::Asc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await
            .expect("list native history turns");
        assert_eq!(turn_ids(&turns), expected_turns);
        let items = store
            .list_items(item_params(thread_id, None, None, 10, SortDirection::Asc))
            .await
            .expect("list native history items");
        assert_eq!(item_ids(&items), expected_items);
        let occurrences = store
            .search_thread_occurrences(SearchThreadOccurrencesParams {
                thread_id,
                search_term: "item".to_string(),
                cursor: None,
                page_size: 10,
            })
            .await
            .expect("search native history");
        assert_eq!(
            occurrences
                .items
                .iter()
                .map(|item| item.item_id.as_str())
                .collect::<Vec<_>>(),
            expected_items
        );
        let lookup = store
            .list_items(item_lookup_params(
                thread_id,
                "parent-turn",
                &["parent-item"],
            ))
            .await
            .expect("lookup inherited parent item");
        assert_eq!(
            item_ids(&lookup),
            if attached {
                Vec::<&str>::new()
            } else {
                vec!["parent-item"]
            }
        );
        let mut missing_anchor =
            item_params(thread_id, Some("child-turn"), None, 10, SortDirection::Asc);
        missing_anchor.position = Some(ListItemsPosition::ItemAnchor {
            item_id: "missing-item".to_string(),
        });
        assert!(matches!(
            store.list_items(missing_anchor).await,
            Err(ThreadStoreError::InvalidRequest { message })
                if message == "cursor.itemId does not identify an item in the requested history scope"
        ));
        let mut missing_turn = item_params(thread_id, None, None, 10, SortDirection::Asc);
        missing_turn.position = Some(ListItemsPosition::ItemAnchor {
            item_id: "child-item".to_string(),
        });
        assert!(matches!(
            store.list_items(missing_turn).await,
            Err(ThreadStoreError::InvalidRequest { message })
                if message == "turnId is required when cursor is an item anchor"
        ));
        let mut anchor = item_params(thread_id, Some("parent-turn"), None, 10, SortDirection::Asc);
        anchor.position = Some(ListItemsPosition::ItemAnchor {
            item_id: "parent-item".to_string(),
        });
        let anchored = store.list_items(anchor).await;
        let cursor = serialize_cursor(
            thread_id,
            thread_id,
            CursorScope::Turns,
            1,
            /*include_anchor*/ true,
        )
        .expect("serialize inherited parent cursor");
        let from_cursor = store
            .list_turns(turn_params(
                thread_id,
                Some(cursor),
                1,
                SortDirection::Asc,
                StoredTurnItemsView::NotLoaded,
            ))
            .await;
        if attached {
            assert!(matches!(
                anchored,
                Err(ThreadStoreError::InvalidRequest { message })
                    if message == "cursor.itemId does not identify an item in the requested history scope"
            ));
            assert!(matches!(
                from_cursor,
                Err(ThreadStoreError::InvalidRequest { .. })
            ));
        } else {
            assert!(
                anchored
                    .expect("ordinary parent anchor remains eligible")
                    .items
                    .is_empty()
            );
            assert_eq!(
                turn_ids(&from_cursor.expect("ordinary parent cursor remains eligible")),
                vec!["parent-turn"]
            );

            sqlx::query("UPDATE thread_history_projection_state SET next_rollout_byte_offset = -1 - next_rollout_byte_offset WHERE thread_id = ?")
                .bind(thread_id.to_string())
                .execute(db)
                .await
                .expect("mark root projection incomplete");
            let incomplete = store
                .search_thread_occurrences(SearchThreadOccurrencesParams {
                    thread_id,
                    search_term: "item".to_string(),
                    cursor: None,
                    page_size: 10,
                })
                .await
                .expect("search incomplete physical projections");
            assert_eq!(
                incomplete
                    .items
                    .iter()
                    .map(|item| item.item_id.as_str())
                    .collect::<Vec<_>>(),
                ["child-item"],
                "an incomplete root cannot supply inherited rows"
            );
        }
    }
}

#[tokio::test]
async fn complete_root_search_finds_item_after_turn_start_segment() {
    let (home, store, thread_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let predecessor_id = ThreadId::new();
    let predecessor = selected_rollout_path(home.path(), thread_id, predecessor_id);
    write_rollout(&predecessor, thread_id, /*history_base*/ None);
    append_timeline_record(
        &predecessor,
        1,
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: "shared-turn".to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    );
    append_timeline_record(
        &predecessor,
        2,
        timeline_user_item(thread_id, "shared-turn", "early-item", "early text"),
    );
    let active = rollout_path(home.path(), thread_id);
    write_rollout(
        &active,
        thread_id,
        Some(history_position(&predecessor, predecessor_id, 3)),
    );
    append_timeline_record(
        &active,
        4,
        timeline_user_item(thread_id, "shared-turn", "late-item", "late-match"),
    );
    append_timeline_record(
        &active,
        5,
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: "shared-turn".to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    );
    assert!(
        store
            .rebuild_history_projection_with_certificate(thread_id)
            .await
            .expect("rebuild split turn")
    );
    assert!(
        store
            .rebuild_history_projection_with_certificate(thread_id)
            .await
            .expect("certify split turn")
    );
    assert!(
        super::super::certificate_is_current(&store, thread_id, active.as_path())
            .await
            .expect("inspect split-turn certificate")
    );
    let occurrences = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id,
            search_term: "late-match".to_string(),
            cursor: None,
            page_size: 10,
        })
        .await
        .expect("search the later segment");
    assert_eq!(occurrences.items.len(), 1);
    assert_eq!(occurrences.items[0].item_id, "late-item");
    let turn = store
        .list_turns(turn_params(
            thread_id,
            Some(occurrences.items[0].turn_cursor.clone()),
            1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("navigate to the earlier turn start");
    assert_eq!(turn_ids(&turn), ["shared-turn"]);
}

#[tokio::test]
async fn complete_root_search_preserves_latest_visible_duplicate_turn() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let middle = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout_with_end(&parent_path, parent, None, 3);
    let middle_path = rollout_path(home.path(), middle);
    write_rollout_with_end(
        &middle_path,
        middle,
        Some(history_position(&parent_path, parent, 3)),
        3,
    );
    let child_path = rollout_path(home.path(), child);
    write_rollout_with_end(
        &child_path,
        child,
        Some(history_position(&middle_path, middle, 6)),
        2,
    );
    let db = history_db(&store).await;
    // A flattened root can retain the earlier row while a physical successor has a newer turn.
    for (owner, ordinal) in [(parent, 1), (middle, 4), (child, 1)] {
        insert_turn(db, owner, "shared", ordinal, "completed", None, None, None).await;
    }
    insert_item(db, child, "shared", "shared-item", 2).await;
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 8)")
        .bind(child.to_string())
        .bind(i64::try_from(fs::metadata(&child_path).unwrap().len()).unwrap())
        .execute(db)
        .await
        .expect("seed complete root projection");

    let occurrences = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id: child,
            search_term: "shared-item".to_string(),
            cursor: None,
            page_size: 10,
        })
        .await
        .expect("search inherited item");
    assert_eq!(occurrences.items.len(), 1);
    let cursor: HistoryCursor =
        serde_json::from_str(&occurrences.items[0].turn_cursor).expect("decode turn cursor");
    assert_eq!(cursor.rollout_ordinal, 4);
}

#[tokio::test]
async fn visible_fork_lookup_does_not_select_an_older_foreign_duplicate() {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let middle = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    write_rollout_with_end(&parent_path, parent, None, 3);
    let middle_path = rollout_path(home.path(), middle);
    write_rollout_with_end(
        &middle_path,
        middle,
        Some(history_position(&parent_path, parent, 3)),
        3,
    );
    let child_path = rollout_path(home.path(), child);
    write_rollout_with_end(
        &child_path,
        child,
        Some(history_position(&middle_path, middle, 6)),
        2,
    );
    let db = history_db(&store).await;
    insert_turn(db, parent, "shared", 1, "inProgress", None, None, None).await;
    insert_turn(db, middle, "shared", 4, "completed", None, None, None).await;
    insert_turn(db, child, "shared", 1, "interrupted", None, None, None).await;
    sqlx::query("UPDATE thread_turns SET rollout_end_ordinal = 7, rollout_end_byte_offset = 1 WHERE thread_id = ? AND turn_id = 'shared'")
        .bind(child.to_string()).execute(db).await.expect("seed interrupted root row");
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 8)")
        .bind(child.to_string()).bind(i64::try_from(fs::metadata(&child_path).unwrap().len()).unwrap())
        .execute(db).await.expect("seed complete projection");
    let lineage = store
        .resolve_rollout_lineage_for_history_page(child)
        .await
        .expect("lineage");
    let selected = super::super::turn_lookup::find_visible_turn(db, &lineage, "shared")
        .await
        .expect("visible duplicate");
    assert_eq!(selected.rollout_id, middle);
    assert_eq!(selected.rollout_ordinal, 4);
    assert_eq!(selected.status, "completed");
}

#[tokio::test]
async fn lineage_reads_page_across_parent_and_child_segments() {
    assert_native_lineage_pagination(
        /*adopt_stock_projection*/ false, /*same_thread_history_base*/ false,
    )
    .await;
}

#[tokio::test]
async fn stock_projection_adoption_preserves_native_fork_pagination() {
    assert_native_lineage_pagination(
        /*adopt_stock_projection*/ true, /*same_thread_history_base*/ false,
    )
    .await;
}

#[tokio::test]
async fn stock_projection_adoption_preserves_native_same_thread_revert_pagination() {
    assert_native_lineage_pagination(
        /*adopt_stock_projection*/ true, /*same_thread_history_base*/ true,
    )
    .await;
}

async fn assert_native_lineage_pagination(
    adopt_stock_projection: bool,
    same_thread_history_base: bool,
) {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root_id = ThreadId::default();
    let root_path = if same_thread_history_base {
        selected_rollout_path(home.path(), child_id, root_id)
    } else {
        rollout_path(home.path(), root_id)
    };
    let child_path = rollout_path(home.path(), child_id);
    write_rollout_with_end(
        root_path.as_path(),
        if same_thread_history_base {
            child_id
        } else {
            root_id
        },
        /*history_base*/ None,
        /*next_ordinal*/ 8,
    );
    write_rollout_with_end(
        child_path.as_path(),
        child_id,
        Some(history_position(
            root_path.as_path(),
            root_id,
            /*end_ordinal_exclusive*/ 6,
        )),
        /*next_ordinal*/ 3,
    );
    let db = history_db(&store).await;
    if adopt_stock_projection {
        for statement in [
            "DROP TRIGGER frodex_thread_turns_projection_insert",
            "DROP TRIGGER frodex_thread_turns_projection_update",
            "DROP TRIGGER frodex_thread_turns_projection_delete",
            "DROP TRIGGER frodex_thread_items_projection_insert",
            "DROP TRIGGER frodex_thread_items_projection_update",
            "DROP TRIGGER frodex_thread_items_projection_delete",
        ] {
            sqlx::query(statement)
                .execute(db)
                .await
                .expect("remove Frodex guards to reproduce a stock projection database");
        }
    }
    for (thread_id, turn_id, ordinal, first_user, final_agent) in [
        (root_id, "root-1", 1, Some("root-user"), Some("root-agent")),
        (root_id, "root-2", 4, None, None),
        (root_id, "excluded-root", 6, None, None),
        (child_id, "child-1", 7, None, None),
    ] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            "completed",
            /*error_json*/ None,
            first_user,
            final_agent,
        )
        .await;
    }
    for (thread_id, turn_id, item_id, ordinal) in [
        (root_id, "root-1", "root-user", 2),
        (root_id, "root-1", "root-agent", 3),
        (root_id, "root-2", "root-2-item", 5),
        (root_id, "excluded-root", "excluded-item", 7),
        (child_id, "child-1", "child-item", 8),
    ] {
        insert_item(db, thread_id, turn_id, item_id, ordinal).await;
    }

    if adopt_stock_projection {
        // Stock checkpoints cover one physical rollout, not the inherited rows owned by its parent.
        for (rollout_id, path, next_ordinal) in [
            (root_id, root_path.as_path(), 8_i64),
            (child_id, child_path.as_path(), 9_i64),
        ] {
            let byte_offset = i64::try_from(fs::metadata(path).expect("rollout metadata").len())
                .expect("rollout byte offset fits SQLite integer");
            sqlx::query(
                "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
            )
            .bind(rollout_id.to_string())
            .bind(byte_offset)
            .bind(next_ordinal)
            .execute(db)
            .await
            .expect("seed a positive stock projection checkpoint");
        }
        super::super::ensure_projection_integrity_triggers(db)
            .await
            .expect("adopt stock projections before native lineage reads");
    }

    let first_turns = store
        .list_turns(turn_params(
            child_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .expect("first lineage turns page");
    assert_eq!(turn_ids(&first_turns), vec!["root-1", "root-2"]);
    assert_eq!(
        first_turns.turns[0].items,
        vec![
            expected_item("root-1", "root-user", /*rollout_ordinal*/ 2),
            expected_item("root-1", "root-agent", /*rollout_ordinal*/ 3),
        ]
    );
    let second_turns = store
        .list_turns(turn_params(
            child_id,
            first_turns.next_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("second lineage turns page");
    assert_eq!(turn_ids(&second_turns), vec!["child-1"]);
    let backwards_turns = store
        .list_turns(turn_params(
            child_id,
            second_turns.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("backwards lineage turns page");
    assert_eq!(turn_ids(&backwards_turns), vec!["child-1", "root-2"]);

    let first_items = store
        .list_items(item_params(
            child_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("first lineage items page");
    assert_eq!(item_ids(&first_items), vec!["root-user", "root-agent"]);
    let second_items = store
        .list_items(item_params(
            child_id,
            /*turn_id*/ None,
            first_items.next_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("second lineage items page");
    assert_eq!(item_ids(&second_items), vec!["root-2-item", "child-item"]);
    let descending_items = store
        .list_items(item_params(
            child_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
        ))
        .await
        .expect("descending lineage items page");
    assert_eq!(
        item_ids(&descending_items),
        vec!["child-item", "root-2-item"]
    );
    let inherited_turn_items = store
        .list_items(item_params(
            child_id,
            Some("root-1"),
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect("inherited turn item page");
    assert_eq!(
        item_ids(&inherited_turn_items),
        vec!["root-user", "root-agent"]
    );

    let mut anchored = item_params(
        child_id,
        Some("root-1"),
        /*cursor*/ None,
        /*page_size*/ 2,
        SortDirection::Desc,
    );
    anchored.position = Some(ListItemsPosition::ItemAnchor {
        item_id: "root-agent".to_string(),
    });
    let page = store
        .list_items(anchored.clone())
        .await
        .expect("inherited anchor");
    assert_eq!(item_ids(&page), vec!["root-user"]);
    anchored.turn_id = Some("excluded-root".to_string());
    anchored.position = Some(ListItemsPosition::ItemAnchor {
        item_id: "excluded-item".to_string(),
    });
    assert!(
        matches!(store.list_items(anchored).await, Err(ThreadStoreError::InvalidRequest { message }) if message == "cursor.itemId does not identify an item in the requested history scope")
    );

    for compressed in [false, true] {
        let preserved = if compressed {
            [&root_path, &child_path]
                .map(|path| {
                    let bytes = fs::read(path).expect("read plain lineage fixture");
                    let encoded = zstd::stream::encode_all(bytes.as_slice(), 0)
                        .expect("compress lineage fixture");
                    let compressed_path = path.with_extension("jsonl.zst");
                    fs::write(&compressed_path, &encoded).expect("write compressed lineage");
                    fs::remove_file(path).expect("remove plain lineage fixture");
                    (compressed_path, encoded)
                })
                .into_iter()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        // Item-ID lookups normalize both caller directions to canonical ascending order.
        for direction in [SortDirection::Asc, SortDirection::Desc] {
            let mut params =
                item_lookup_params(child_id, "root-1", &["root-agent", "root-user", "missing"]);
            params.sort_direction = direction;
            let inherited_lookup = store
                .list_items(params)
                .await
                .expect("lookup inherited items");
            assert_eq!(
                item_ids(&inherited_lookup),
                vec!["root-user", "root-agent"],
                "compressed={compressed}"
            );
        }
        let excluded_lookup = item_lookup_params(child_id, "excluded-root", &["excluded-item"]);
        assert!(
            store
                .list_items(excluded_lookup)
                .await
                .expect("exclude source item after fork cutoff")
                .items
                .is_empty()
        );
        for (path, encoded) in preserved {
            assert_eq!(
                fs::read(&path).expect("unchanged compressed lineage"),
                encoded
            );
            assert!(
                !path.with_extension("").exists(),
                "lookup must not materialize the plain rollout"
            );
        }
    }

    let mut creation_order_params =
        updated_item_params(child_id, /*after_updated_at_ordinal*/ 0);
    creation_order_params.page_size = 10;
    creation_order_params.sort_key = ItemSortKey::CreatedAtOrdinal;
    let creation_order_update_filter = store
        .list_items(creation_order_params)
        .await
        .expect("creation-ordered lineage items with update filter");
    assert_eq!(
        item_ids(&creation_order_update_filter),
        vec!["root-user", "root-agent", "root-2-item", "child-item"]
    );

    let first_updated_page = store
        .list_items(updated_item_params(
            child_id, /*after_updated_at_ordinal*/ 0,
        ))
        .await
        .expect("first update-ordered lineage page");
    assert_eq!(
        item_ids(&first_updated_page),
        vec!["root-user", "root-agent"]
    );
    let mut second_updated_params =
        updated_item_params(child_id, /*after_updated_at_ordinal*/ 0);
    second_updated_params.position = Some(ListItemsPosition::Cursor(
        first_updated_page
            .next_cursor
            .expect("first update-ordered page has a cursor"),
    ));
    let second_updated_page = store
        .list_items(second_updated_params)
        .await
        .expect("second update-ordered lineage page");
    assert_eq!(
        item_ids(&second_updated_page),
        vec!["root-2-item", "child-item"]
    );
    assert!(second_updated_page.next_cursor.is_none());

    let mut backward_updated_params =
        updated_item_params(child_id, /*after_updated_at_ordinal*/ 0);
    backward_updated_params.after_updated_at_ordinal = None;
    backward_updated_params.before_updated_at_ordinal = Some(9);
    backward_updated_params.sort_direction = SortDirection::Desc;
    let first_backward_updated_page = store
        .list_items(backward_updated_params.clone())
        .await
        .expect("first backward update-ordered lineage page");
    assert_eq!(
        item_ids(&first_backward_updated_page),
        vec!["child-item", "root-2-item"]
    );
    backward_updated_params.position = Some(ListItemsPosition::Cursor(
        first_backward_updated_page
            .next_cursor
            .expect("first backward update-ordered page has a cursor"),
    ));
    let second_backward_updated_page = store
        .list_items(backward_updated_params)
        .await
        .expect("second backward update-ordered lineage page");
    assert_eq!(
        item_ids(&second_backward_updated_page),
        vec!["root-agent", "root-user"]
    );
    assert!(second_backward_updated_page.next_cursor.is_none());
    let owner_counts = sqlx::query_as::<_, (i64, i64, i64, i64)>(
        "SELECT (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?), (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?), (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?), (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)",
    )
    .bind(root_id.to_string())
    .bind(root_id.to_string())
    .bind(child_id.to_string())
    .bind(child_id.to_string())
    .fetch_one(db)
    .await
    .expect("inspect parent and child history row owners");
    assert_eq!(
        owner_counts,
        (3, 4, 1, 1),
        "inherited pagination must leave parent turns and items parent-owned"
    );

    // An older writer omitted the item type when it saved this inherited answer.
    sqlx::query("UPDATE thread_items SET item_type = '' WHERE item_id = 'root-agent'")
        .execute(db)
        .await
        .expect("set legacy item type");
    let first_occurrences = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id: child_id,
            search_term: "item".to_string(),
            cursor: None,
            page_size: 2,
        })
        .await
        .expect("first inherited occurrence page");
    assert_eq!(
        first_occurrences
            .items
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["root-agent", "root-2-item"]
    );
    let inherited_turn = store
        .list_turns(turn_params(
            child_id,
            Some(first_occurrences.items[0].turn_cursor.clone()),
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect("navigate to inherited occurrence turn");
    assert_eq!(turn_ids(&inherited_turn), vec!["root-1"]);
    let child_occurrences = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id: child_id,
            search_term: "item".to_string(),
            cursor: first_occurrences.next_cursor,
            page_size: 2,
        })
        .await
        .expect("continue inherited occurrence search");
    assert_eq!(child_occurrences.items[0].item_id, "child-item");
    assert_eq!(child_occurrences.next_cursor, None);

    let gap_cursor = serde_json::to_string(&HistoryCursor {
        requested_thread_id: child_id,
        root_rollout_id: child_id,
        rollout_ordinal: 6,
        include_anchor: true,
        scope: CursorScope::Turns,
    })
    .expect("serialize cursor in metadata gap");
    let error = store
        .list_turns(turn_params(
            child_id,
            Some(gap_cursor),
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await
        .expect_err("cursor cannot point to segment metadata");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));

    let (_other_home, other_store, other_thread_id) =
        store_with_mode(ThreadHistoryMode::Paginated).await;
    let error = other_store
        .list_items(item_params(
            other_thread_id,
            /*turn_id*/ None,
            second_items.backwards_cursor,
            /*page_size*/ 2,
            SortDirection::Asc,
        ))
        .await
        .expect_err("lineage cursor belongs to requested thread");
    assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
}

#[tokio::test]
async fn inherited_search_excludes_turns_created_after_the_fork() {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let source_id = ThreadId::default();
    let source_path = rollout_path(home.path(), source_id);
    write_rollout_with_end(
        source_path.as_path(),
        source_id,
        /*history_base*/ None,
        /*next_ordinal*/ 5,
    );
    write_rollout_with_end(
        rollout_path(home.path(), child_id).as_path(),
        child_id,
        Some(history_position(
            source_path.as_path(),
            source_id,
            /*end_ordinal_exclusive*/ 3,
        )),
        /*next_ordinal*/ 2,
    );
    let db = history_db(&store).await;
    insert_turn(
        db,
        source_id,
        "hidden-turn",
        /*rollout_ordinal*/ 3,
        "completed",
        /*error_json*/ None,
        /*first_user_item_id*/ Some("hidden-item"),
        /*final_agent_item_id*/ None,
    )
    .await;
    insert_item(
        db,
        source_id,
        "hidden-turn",
        "hidden-item",
        /*rollout_ordinal*/ 2,
    )
    .await;

    let occurrences = store
        .search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id: child_id,
            search_term: "hidden".to_string(),
            cursor: None,
            page_size: 1,
        })
        .await
        .expect("search inherited history");

    assert!(occurrences.items.is_empty());
    assert_eq!(occurrences.next_cursor, None);
}

#[tokio::test]
async fn lineage_reads_nested_forks() -> Result<(), Box<dyn std::error::Error>> {
    let (home, store, child_id) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let root_id = ThreadId::default();
    let middle_id = ThreadId::default();
    let root_path = rollout_path(home.path(), root_id);
    write_rollout_with_end(
        root_path.as_path(),
        root_id,
        /*history_base*/ None,
        /*next_ordinal*/ 5,
    );
    let middle_path = rollout_path(home.path(), middle_id);
    write_rollout_with_end(
        middle_path.as_path(),
        middle_id,
        Some(history_position(
            root_path.as_path(),
            root_id,
            /*end_ordinal_exclusive*/ 4,
        )),
        /*next_ordinal*/ 3,
    );
    write_rollout_with_end(
        rollout_path(home.path(), child_id).as_path(),
        child_id,
        Some(history_position(
            middle_path.as_path(),
            middle_id,
            /*end_ordinal_exclusive*/ 7,
        )),
        /*next_ordinal*/ 2,
    );
    let db = history_db(&store).await;
    for (thread_id, turn_id, ordinal, status, first_user_item_id) in [
        (root_id, "root", 1, "completed", None),
        (root_id, "shared", 2, "completed", Some("before-fork")),
        (root_id, "child", 4, "completed", None),
        (middle_id, "child", 3, "completed", None),
        (middle_id, "shared", 5, "interrupted", None),
        (middle_id, "middle", 6, "completed", None),
        (child_id, "child", 8, "completed", None),
    ] {
        insert_turn(
            db,
            thread_id,
            turn_id,
            ordinal,
            status,
            /*error_json*/ None,
            first_user_item_id,
            /*final_agent_item_id*/ None,
        )
        .await;
    }
    sqlx::query("UPDATE thread_turns SET root_turn_id = 'causal-root' WHERE thread_id = ? AND turn_id = 'shared'")
        .bind(middle_id.to_string())
        .execute(db)
        .await?;
    insert_item(
        db,
        root_id,
        "shared",
        "before-fork",
        /*rollout_ordinal*/ 3,
    )
    .await;
    insert_item(
        db,
        root_id,
        "shared",
        "after-fork",
        /*rollout_ordinal*/ 4,
    )
    .await;

    let image = "data:image/png;base64,c2NyZWVuc2hvdA==";
    let reference = crate::local::test_support::store_image(
        home.path(),
        RolloutImageOwner::new(root_id.into(), root_id),
        image,
    )
    .await;
    sqlx::query(
        "UPDATE thread_items SET item_json = json_insert(item_json, '$.content[#]', json_object('type', 'image', 'url', ?)) WHERE thread_id = ? AND item_id = 'before-fork'",
    )
    .bind(reference.as_ref())
    .bind(root_id.to_string())
    .execute(db)
    .await?;

    let before_fork = |attachment| {
        let mut item = expected_item("shared", "before-fork", /*rollout_ordinal*/ 3);
        let ThreadItemPayload::UserMessage { content, .. } = &mut item.payload else {
            unreachable!();
        };
        content.push(attachment);
        item
    };
    let with_image = before_fork(UserInput::Image {
        image: ImageReference::Inline {
            url: Arc::from(image),
        },
        detail: None,
    });

    let first_descending_page = store
        .list_turns(turn_params(
            child_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await?;
    assert_eq!(turn_ids(&first_descending_page), vec!["child", "middle"]);
    assert_eq!(first_descending_page.turns[0].root_turn_id, None);
    let second_descending_page = store
        .list_turns(turn_params(
            child_id,
            first_descending_page.next_cursor,
            /*page_size*/ 2,
            SortDirection::Desc,
            StoredTurnItemsView::Summary,
        ))
        .await?;
    assert_eq!(turn_ids(&second_descending_page), vec!["shared", "root"]);
    assert_eq!(
        second_descending_page.turns[0].root_turn_id.as_deref(),
        Some("causal-root")
    );
    assert_eq!(
        second_descending_page.turns[0].status,
        StoredTurnStatus::Interrupted
    );
    assert_eq!(
        second_descending_page.turns[0].items,
        std::slice::from_ref(&with_image)
    );
    let inherited = store
        .list_items(item_params(
            child_id,
            Some("shared"),
            /*cursor*/ None,
            /*page_size*/ 10,
            SortDirection::Asc,
        ))
        .await?;
    assert_eq!(inherited.items, std::slice::from_ref(&with_image));
    let lookup = item_lookup_params(child_id, "shared", &["before-fork"]);
    let single = store
        .list_items_with_images(lookup.clone(), ImageHydration::Single(1))
        .await?;
    assert_eq!(single.items, [with_image]);

    let image_db = store
        .config
        .sqlite
        .open_read_write_pool(&codex_rollout::image_db_path(home.path()))
        .await?;
    sqlx::query("DELETE FROM image_owners")
        .execute(&image_db)
        .await?;
    let deferred = before_fork(UserInput::Image {
        image: ImageReference::Inline { url: reference },
        detail: None,
    });
    for images in [ImageHydration::DeferDisplay, ImageHydration::Single(0)] {
        let page = store.list_items_with_images(lookup.clone(), images).await?;
        assert_eq!(page.items, std::slice::from_ref(&deferred));
    }
    let missing = before_fork(UserInput::Text {
        text: String::from(UNAVAILABLE_IMAGE_TEXT),
        text_elements: Vec::new(),
    });
    let eager = store.list_items(lookup.clone()).await?;
    assert_eq!(eager.items, [missing]);
    // No checkpoint authenticates these SQL-only fixtures. The canonical
    // timeline contains only session headers and shutdown records.
    let timeline = store
        .list_timeline(ListTimelineParams {
            thread_id: child_id,
            cursor: None,
            page_size: 20,
        })
        .await?;
    assert_eq!(timeline.items, Vec::new());

    let ascending_page = store
        .list_turns(turn_params(
            child_id,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
            StoredTurnItemsView::Summary,
        ))
        .await?;
    assert_eq!(turn_ids(&ascending_page), vec!["root", "shared"]);

    // The same digest is available to the middle thread. The parent row
    // cannot claim an update inside that thread's range after the fork.
    crate::local::test_support::store_image(
        home.path(),
        RolloutImageOwner::new(middle_id.into(), middle_id),
        image,
    )
    .await;
    sqlx::query(
        "UPDATE thread_items SET updated_at_ordinal = 5 WHERE thread_id = ? AND item_id = 'before-fork'",
    )
    .bind(root_id.to_string())
    .execute(db)
    .await?;
    let assert_outside_owner = |err| {
        assert!(matches!(
            err,
            ThreadStoreError::Conflict { message }
                if message == "projected item update is outside its owner's selected history"
        ));
    };
    for images in [ImageHydration::Single(1), ImageHydration::DeferDisplay] {
        let err = store
            .list_items_with_images(lookup.clone(), images)
            .await
            .unwrap_err();
        assert_outside_owner(err);
    }
    let err = store
        .list_turns(turn_params(
            child_id,
            None,
            2,
            SortDirection::Asc,
            StoredTurnItemsView::Summary,
        ))
        .await
        .unwrap_err();
    assert_outside_owner(err);
    sqlx::query(
        "UPDATE thread_items SET updated_at_ordinal = 3 WHERE thread_id = ? AND item_id = 'before-fork'",
    )
    .bind(root_id.to_string())
    .execute(db)
    .await?;

    let mut held_connections = Vec::new();
    for _ in 0..4 {
        held_connections.push(db.acquire().await?);
    }
    let occurrences = tokio::time::timeout(
        Duration::from_secs(5),
        store.search_thread_occurrences(SearchThreadOccurrencesParams {
            thread_id: child_id,
            search_term: "o".to_string(),
            cursor: None,
            page_size: 1,
        }),
    )
    .await
    .expect("inherited search releases its row connection")?;
    assert_eq!(occurrences.items[0].item_id, "before-fork");
    assert!(occurrences.next_cursor.is_some());

    let occurrence_turn = store
        .list_turns(turn_params(
            child_id,
            Some(occurrences.items[0].turn_cursor.clone()),
            /*page_size*/ 1,
            SortDirection::Asc,
            StoredTurnItemsView::NotLoaded,
        ))
        .await?;
    assert_eq!(turn_ids(&occurrence_turn), vec!["shared"]);
    assert_eq!(
        occurrence_turn.turns[0].root_turn_id.as_deref(),
        Some("causal-root")
    );

    // Cursor-only reads need no access to the ancestor's images.
    sqlx::query("DROP TABLE image_owners")
        .execute(&image_db)
        .await?;
    let head = store.read_history_head(child_id).await?;
    assert_eq!(head.items_backwards_cursor, inherited.backwards_cursor);
    Ok(())
}

#[tokio::test]
async fn projected_image_can_be_updated_across_same_owner_rotation()
-> Result<(), Box<dyn std::error::Error>> {
    let (home, store, id, _, _) = source_item_race_fixture().await;
    let (graph, _) = uncertified_items::indexed_sources(&store, id)
        .await?
        .expect("segmented history");
    let predecessor = &graph.lineage.segments()[0];
    assert_ne!(predecessor.rollout_id(), id);
    let image = "data:image/png;base64,c2NyZWVuc2hvdA==";
    let reference = crate::local::test_support::store_image(
        home.path(),
        RolloutImageOwner::new(id.into(), id),
        image,
    )
    .await;
    let db = history_db(&store).await;
    insert_item(db, predecessor.rollout_id(), "turn", "rotated", 3).await;
    sqlx::query(
        "UPDATE thread_items SET updated_at_ordinal = 8, item_json = json_insert(item_json, '$.content[#]', json_object('type', 'image', 'url', ?)) WHERE thread_id = ? AND item_id = 'rotated'",
    )
    .bind(reference.as_ref())
    .bind(predecessor.rollout_id().to_string())
    .execute(db)
    .await?;
    let params = item_lookup_params(id, "turn", &["rotated"]);
    let rows = super::page_item_rows(db, &graph.lineage, &params).await?;
    let page =
        super::items_from_page(&store, &graph.lineage, rows, ImageHydration::Single(1)).await?;
    assert_eq!(item_ids(&page), ["rotated"]);
    let ThreadItemPayload::UserMessage { content, .. } = &page.items[0].payload else {
        unreachable!();
    };
    assert!(matches!(
        &content[1],
        UserInput::Image { image: ImageReference::Inline { url }, .. } if url.as_ref() == image
    ));
    Ok(())
}

#[tokio::test]
async fn inherited_timeline_image_requires_the_parent_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let (home, store, child) = store_with_mode(ThreadHistoryMode::Paginated).await;
    let parent = ThreadId::new();
    let parent_path = rollout_path(home.path(), parent);
    let image = "data:image/png;base64,c2NyZWVuc2hvdA==";
    let reference = crate::local::test_support::store_image(
        home.path(),
        RolloutImageOwner::new(parent.into(), parent),
        image,
    )
    .await;
    let message = |attachment: UserInput| codex_protocol::protocol::ItemCompletedEvent {
        thread_id: parent,
        turn_id: "shared".to_string(),
        content_token_count: None,
        item: codex_protocol::items::TurnItem::UserMessage(
            codex_protocol::items::UserMessageItem {
                id: "before-fork".to_string(),
                client_id: None,
                content: vec![attachment.into_core()],
            },
        ),
        started_at_ms: Some(10),
        completed_at_ms: 11,
    };
    let attachment = |url| UserInput::Image {
        image: ImageReference::Inline { url },
        detail: None,
    };
    write_rollout(&parent_path, parent, None);
    append_timeline_record(
        &parent_path,
        1,
        RolloutItem::EventMsg(EventMsg::ItemCompleted(message(attachment(reference)))),
    );
    write_rollout(
        &rollout_path(home.path(), child),
        child,
        Some(history_position(&parent_path, parent, 2)),
    );
    let read = || {
        store.list_timeline(ListTimelineParams {
            thread_id: child,
            cursor: None,
            page_size: 10,
        })
    };
    let expected = |input| ThreadTimelineEntry::Item {
        position: 1,
        turn_id: "shared".to_string(),
        item: Box::new(ThreadItem::from(&message(input))),
    };
    assert_eq!(
        read().await?.items,
        [expected(attachment(Arc::from(image)))]
    );

    // Identical bytes still exist, but only the child owns them now.
    let db = store
        .config
        .sqlite
        .open_read_write_pool(&codex_rollout::image_db_path(home.path()))
        .await?;
    sqlx::query("DELETE FROM image_owners").execute(&db).await?;
    crate::local::test_support::store_image(
        home.path(),
        RolloutImageOwner::new(child.into(), child),
        image,
    )
    .await;
    assert_eq!(
        read().await?.items,
        [expected(UserInput::Text {
            text: UNAVAILABLE_IMAGE_TEXT.to_string(),
            text_elements: Vec::new(),
        })]
    );
    Ok(())
}

async fn store_with_mode(history_mode: ThreadHistoryMode) -> (TempDir, LocalThreadStore, ThreadId) {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let thread_id = ThreadId::default();
    let rollout_path = rollout_path(home.path(), thread_id);
    if history_mode == ThreadHistoryMode::Paginated {
        write_rollout(
            rollout_path.as_path(),
            thread_id,
            /*history_base*/ None,
        );
    }
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("state runtime");
    let builder = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        rollout_path,
        Utc::now(),
        SessionSource::Cli,
    )
    .with_history_mode(history_mode);
    runtime
        .upsert_thread(&builder.build(config.default_model_provider_id.as_str()))
        .await
        .expect("seed thread metadata");
    let store = LocalThreadStore::new(config, Some(runtime));
    (home, store, thread_id)
}

fn selected_rollout_path(
    home: &std::path::Path,
    thread_id: ThreadId,
    rollout_id: ThreadId,
) -> std::path::PathBuf {
    home.join(format!(
        "sessions/2026/07/16/rollout-2026-07-16T00-00-00-{thread_id}_{rollout_id}.jsonl"
    ))
}

async fn select_rollout_path(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    rollout_path: std::path::PathBuf,
) {
    let state_db = store.state_db().await.expect("state runtime");
    let mut metadata = state_db
        .get_thread(thread_id)
        .await
        .expect("read metadata")
        .expect("thread metadata");
    metadata.rollout_path = rollout_path;
    state_db
        .upsert_thread(&metadata)
        .await
        .expect("select rollout generation");
}

fn write_rollout(
    path: &std::path::Path,
    thread_id: ThreadId,
    history_base: Option<HistoryPosition>,
) {
    write_rollout_with_end(path, thread_id, history_base, /*next_ordinal*/ 1);
}

fn write_segmented_legacy_rollout(home: &std::path::Path, thread_id: ThreadId) -> u64 {
    write_segmented_legacy_rollout_with_history_base(home, thread_id, /*history_base*/ None)
}

fn append_segmented_legacy_turn(home: &std::path::Path, thread_id: ThreadId, turn_id: &str) -> u64 {
    let path = rollout_path(home, thread_id);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(path.as_path())
        .expect("open segmented legacy rollout");
    let items = [
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: turn_id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "indexed legacy message".to_string(),
            ..Default::default()
        })),
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: turn_id.to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    ];
    for item in items {
        let line = RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: None,
            item,
        };
        writeln!(
            file,
            "{}",
            serde_json::to_string(&line).expect("serialize legacy rollout item")
        )
        .expect("append legacy rollout item");
    }
    file.flush().expect("flush segmented legacy rollout");
    fs::metadata(path)
        .expect("read segmented legacy rollout metadata")
        .len()
}

fn write_segmented_legacy_rollout_with_history_base(
    home: &std::path::Path,
    thread_id: ThreadId,
    history_base: Option<HistoryPosition>,
) -> u64 {
    write_segmented_legacy_rollout_with_origin(
        home,
        thread_id,
        history_base,
        /*forked_from_id*/ None,
        /*parent_thread_id*/ None,
    )
}

fn write_segmented_legacy_rollout_with_origin(
    home: &std::path::Path,
    thread_id: ThreadId,
    history_base: Option<HistoryPosition>,
    forked_from_id: Option<ThreadId>,
    parent_thread_id: Option<ThreadId>,
) -> u64 {
    let path = rollout_path(home, thread_id);
    fs::create_dir_all(path.parent().expect("rollout parent"))
        .expect("create legacy rollout parent");
    let line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: None,
        item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
            meta: SessionMeta {
                session_id: thread_id.into(),
                id: thread_id,
                segment_id: Some(SegmentId::new()),
                history_mode: ThreadHistoryMode::Legacy,
                history_base,
                forked_from_id,
                parent_thread_id,
                ..SessionMeta::default()
            },
            git: None,
        })),
    };
    fs::write(
        path.as_path(),
        format!(
            "{}\n",
            serde_json::to_string(&line).expect("serialize segmented legacy rollout")
        ),
    )
    .expect("write segmented legacy rollout");
    fs::metadata(path)
        .expect("read segmented legacy rollout metadata")
        .len()
}

fn write_rollout_with_end(
    path: &std::path::Path,
    thread_id: ThreadId,
    history_base: Option<HistoryPosition>,
    next_ordinal: u64,
) {
    fs::create_dir_all(path.parent().expect("rollout parent")).expect("create rollout parent");
    let initial_ordinal = history_base.map_or(0, |base| base.end_ordinal_exclusive);
    let mut lines = vec![RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(initial_ordinal),
        item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
            meta: SessionMeta {
                session_id: thread_id.into(),
                id: thread_id,
                history_mode: ThreadHistoryMode::Paginated,
                history_base,
                ..SessionMeta::default()
            },
            git: None,
        })),
    }];
    for offset in 1..next_ordinal {
        let ordinal = initial_ordinal
            .checked_add(offset)
            .expect("fixture ordinal");
        lines.push(RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(ordinal),
            item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
        });
    }
    fs::write(
        path,
        format!(
            "{}\n",
            lines
                .iter()
                .map(|line| serde_json::to_string(line).expect("serialize rollout"))
                .collect::<Vec<_>>()
                .join("\n")
        ),
    )
    .expect("write rollout");
}

fn write_projected_same_thread_segments(
    home: &std::path::Path,
    thread_id: ThreadId,
    segment_count: usize,
) -> std::path::PathBuf {
    write_projected_same_thread_segments_with_mode(
        home,
        thread_id,
        segment_count,
        ThreadHistoryMode::Paginated,
    )
}

fn write_projected_same_thread_segments_with_mode(
    home: &std::path::Path,
    thread_id: ThreadId,
    segment_count: usize,
    history_mode: ThreadHistoryMode,
) -> std::path::PathBuf {
    let segment_ids = (0..segment_count)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let active_path = rollout_path(home, thread_id);
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, segment_id)| {
            if index + 1 == segment_count {
                active_path.clone()
            } else {
                home.join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(thread_id.to_string())
                    .join(segment_id.to_string())
                    .join("segment.jsonl")
            }
        })
        .collect::<Vec<_>>();

    for index in 0..segment_count {
        let ordinal = u64::try_from(index).expect("fixture ordinal") * 4;
        let mut lines = vec![RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(ordinal),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    session_id: thread_id.into(),
                    id: thread_id,
                    segment_id: Some(segment_ids[index]),
                    history_mode,
                    ..SessionMeta::default()
                },
                git: None,
            })),
        }];
        if let Some(previous_index) = index.checked_sub(1) {
            lines.push(RolloutLine {
                timestamp: "2026-07-16T00:00:00.000Z".to_string(),
                ordinal: Some(ordinal + 1),
                item: RolloutItem::RolloutReference(RolloutReferenceItem {
                    rollout_id: Some(thread_id),
                    rollout_path: paths[previous_index].clone(),
                    thread_id: Some(thread_id),
                    rollout_timestamp: None,
                    segment_id: Some(segment_ids[previous_index]),
                    max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                    nth_user_message: None,
                    compacted_replacement_history_filter_texts: None,
                }),
            });
        }
        lines.push(RolloutLine {
            timestamp: "2026-07-16T00:00:00.000Z".to_string(),
            ordinal: Some(ordinal + 2),
            item: RolloutItem::EventMsg(EventMsg::ShutdownComplete),
        });
        let path = &paths[index];
        fs::create_dir_all(path.parent().expect("segment parent"))
            .expect("create segment directory");
        let encoded = lines
            .iter()
            .map(|line| serde_json::to_string(line).expect("serialize segment line"))
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{encoded}\n")).expect("write physical segment");
    }

    active_path
}

fn rollout_path(home: &std::path::Path, thread_id: ThreadId) -> std::path::PathBuf {
    home.join(format!(
        "sessions/2026/07/16/rollout-2026-07-16T00-00-00-{thread_id}.jsonl"
    ))
}

fn append_timeline_record(path: &std::path::Path, ordinal: u64, item: RolloutItem) {
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open timeline fixture");
    let mut line = RolloutLine {
        timestamp: "2026-07-16T00:00:00.000Z".to_string(),
        ordinal: Some(ordinal),
        item,
    };
    let bytes =
        codex_rollout::encode_rollout_line_bytes(&mut line).expect("encode timeline record");
    file.write_all(&bytes).expect("append timeline record");
    writeln!(file).expect("terminate timeline record");
}

fn timeline_user_item(thread_id: ThreadId, turn_id: &str, id: &str, text: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(
        codex_protocol::protocol::ItemCompletedEvent {
            thread_id,
            turn_id: turn_id.to_string(),
            content_token_count: None,
            item: codex_protocol::items::TurnItem::UserMessage(
                codex_protocol::items::UserMessageItem {
                    id: id.to_string(),
                    client_id: None,
                    content: vec![codex_protocol::user_input::UserInput::Text {
                        text: text.to_string(),
                        text_elements: Vec::new(),
                    }],
                },
            ),
            started_at_ms: Some(10),
            completed_at_ms: 11,
        },
    ))
}

// These SQL-only fixtures test cursor ordering, so mark their seeded rows authoritative.
async fn complete_timeline_fixture(
    store: &LocalThreadStore,
    home: &std::path::Path,
    thread_id: ThreadId,
) {
    let length = fs::metadata(rollout_path(home, thread_id))
        .expect("fixture metadata")
        .len();
    sqlx::query("INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, 100)")
        .bind(thread_id.to_string()).bind(length as i64)
        .execute(history_db(store).await).await.expect("complete timeline fixture projection");
}

fn history_position(
    path: &std::path::Path,
    thread_id: ThreadId,
    end_ordinal_exclusive: u64,
) -> HistoryPosition {
    HistoryPosition {
        thread_id,
        end_ordinal_exclusive,
        end_byte_offset: rollout_end_byte_offset(path, end_ordinal_exclusive),
    }
}

fn rollout_end_byte_offset(path: &std::path::Path, end_ordinal_exclusive: u64) -> u64 {
    let bytes = fs::read(path).expect("read rollout");
    let end_byte_offset = bytes
        .split_inclusive(|byte| *byte == b'\n')
        .take_while(|line| {
            codex_rollout::parse_rollout_line_bytes(line)
                .expect("parse rollout fixture")
                .ordinal
                .expect("paginated rollout ordinal")
                < end_ordinal_exclusive
        })
        .map(<[u8]>::len)
        .sum::<usize>();
    u64::try_from(end_byte_offset).expect("rollout byte offset fits u64")
}

async fn history_db(store: &LocalThreadStore) -> &sqlx::SqlitePool {
    store
        .thread_history_db()
        .await
        .expect("open history fixture database")
}

#[allow(clippy::too_many_arguments)]
async fn insert_turn(
    db: &sqlx::SqlitePool,
    thread_id: ThreadId,
    turn_id: &str,
    rollout_ordinal: i64,
    status: &str,
    error_json: Option<&str>,
    first_user_item_id: Option<&str>,
    final_agent_item_id: Option<&str>,
) {
    sqlx::query(
        r#"
INSERT INTO thread_turns (
    thread_id,
    turn_id,
    rollout_ordinal,
    status,
    error_json,
    first_user_item_id,
    final_agent_item_id
) VALUES (?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(thread_id.to_string())
    .bind(turn_id)
    .bind(rollout_ordinal)
    .bind(status)
    .bind(error_json)
    .bind(first_user_item_id)
    .bind(final_agent_item_id)
    .execute(db)
    .await
    .expect("insert turn fixture");
}

async fn insert_item(
    db: &sqlx::SqlitePool,
    thread_id: ThreadId,
    turn_id: &str,
    item_id: &str,
    rollout_ordinal: i64,
) {
    let (item_type, item_json) = fixture_item(item_id);
    sqlx::query(
        "INSERT INTO thread_items (thread_id, turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, item_type, item_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(turn_id)
    .bind(item_id)
    .bind(rollout_ordinal)
    .bind(rollout_ordinal)
    .bind(rollout_ordinal * 1_000)
    .bind(item_type)
    .bind(item_json)
    .execute(db)
    .await
    .expect("insert item fixture");
}

fn turn_params(
    thread_id: ThreadId,
    cursor: Option<String>,
    page_size: usize,
    sort_direction: SortDirection,
    items_view: StoredTurnItemsView,
) -> ListTurnsParams {
    ListTurnsParams {
        thread_id,
        include_archived: false,
        cursor,
        page_size,
        sort_direction,
        items_view,
    }
}

fn item_params(
    thread_id: ThreadId,
    turn_id: Option<&str>,
    cursor: Option<String>,
    page_size: usize,
    sort_direction: SortDirection,
) -> ListItemsParams {
    ListItemsParams {
        item_ids: None,
        thread_id,
        turn_id: turn_id.map(str::to_owned),
        include_archived: false,
        position: cursor.map(ListItemsPosition::Cursor),
        page_size,
        sort_direction,
        sort_key: ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    }
}

fn updated_item_params(thread_id: ThreadId, after_updated_at_ordinal: u64) -> ListItemsParams {
    ListItemsParams {
        sort_key: ItemSortKey::UpdatedAtOrdinal,
        after_updated_at_ordinal: Some(after_updated_at_ordinal),
        ..item_params(
            thread_id,
            /*turn_id*/ None,
            /*cursor*/ None,
            /*page_size*/ 2,
            SortDirection::Asc,
        )
    }
}

fn item_lookup_params(thread_id: ThreadId, turn_id: &str, item_ids: &[&str]) -> ListItemsParams {
    ListItemsParams {
        item_ids: Some(item_ids.iter().map(ToString::to_string).collect()),
        ..item_params(
            thread_id,
            Some(turn_id),
            /*cursor*/ None,
            item_ids.len(),
            SortDirection::Asc,
        )
    }
}

fn expected_item(turn_id: &str, item_id: &str, rollout_ordinal: u64) -> StoredThreadItem {
    StoredThreadItem {
        turn_id: turn_id.to_string(),
        item_id: item_id.to_string(),
        updated_at_ordinal: rollout_ordinal,
        created_at_ms: i64::try_from(rollout_ordinal).expect("fixture ordinal fits i64") * 1_000,
        started_at_ms: None,
        completed_at_ms: None,
        payload: serde_json::from_str(&fixture_item(item_id).1).expect("parse fixture item"),
    }
}

fn fixture_item(item_id: &str) -> (&'static str, String) {
    if item_id.contains("agent") {
        (
            "agentMessage",
            format!(r#"{{"type":"agentMessage","id":"{item_id}","text":"{item_id} item"}}"#),
        )
    } else {
        (
            "userMessage",
            format!(
                r#"{{"type":"userMessage","id":"{item_id}","content":[{{"type":"text","text":"{item_id}"}}]}}"#
            ),
        )
    }
}

fn turn_ids(page: &TurnPage) -> Vec<&str> {
    page.turns
        .iter()
        .map(|turn| turn.turn_id.as_str())
        .collect()
}

fn item_ids(page: &ItemPage) -> Vec<&str> {
    page.items
        .iter()
        .map(|item| item.item_id.as_str())
        .collect()
}
