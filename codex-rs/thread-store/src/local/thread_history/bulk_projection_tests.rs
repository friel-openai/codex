use codex_app_server_protocol::ThreadHistoryChangeSet;
use codex_app_server_protocol::ThreadHistoryItemChange;
use codex_app_server_protocol::ThreadItem;
use codex_protocol::realtime::RealtimeItem;
use codex_protocol::realtime::RealtimeItemContent;
use codex_protocol::realtime::RealtimeTranscriptRole;
use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;
use crate::local::test_support::test_config;
use crate::local::thread_history;
use crate::local::thread_history::RolloutProjectionStep;

fn turn(id: &str, status: TurnStatus) -> ThreadHistoryChangeSet {
    ThreadHistoryChangeSet {
        changed_turns: vec![ThreadHistoryTurnMetadata {
            client_turn_id: (status == TurnStatus::InProgress).then(|| format!("client-{id}")),
            turn_id: id.to_string(),
            root_turn_id: (status == TurnStatus::InProgress).then(|| format!("root-{id}")),
            status,
            error: None,
            started_at: Some(1),
            completed_at: Some(2),
            duration_ms: Some(1000),
        }],
        ..Default::default()
    }
}

fn item(turn_id: &str, id: &str, kind: &str, phase: Option<&str>) -> ThreadHistoryChangeSet {
    let value = if kind == "userMessage" {
        json!({"type":kind,"id":id,"clientId":null,"content":[]})
    } else {
        json!({"type":kind,"id":id,"text":"message","phase":phase,"memoryCitation":null})
    };
    ThreadHistoryChangeSet {
        changed_items: vec![ThreadHistoryItemChange {
            turn_id: turn_id.to_string(),
            item: ThreadItem::untimed(serde_json::from_value(value).expect("test item")),
        }],
        ..Default::default()
    }
}

async fn rows(store: &LocalThreadStore, id: ThreadId) -> Vec<Vec<String>> {
    let pool = store
        .thread_history_db()
        .await
        .expect("projection database");
    let mut result = Vec::new();
    for query in [
        "SELECT json_array(turn_id, client_turn_id, root_turn_id, rollout_ordinal, status, error_json, started_at, completed_at, duration_ms, first_user_item_id, final_agent_item_id, rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset) FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
        "SELECT json_array(turn_id, item_id, rollout_ordinal, created_at_ms, started_at_ms, completed_at_ms, item_json, item_type, updated_at_ordinal) FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
        "SELECT json_array(item_id, rollout_ordinal, created_at_ms, item_type, item_json) FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
        "SELECT json_array(next_rollout_byte_offset, next_rollout_ordinal) FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        result.push(
            sqlx::query_scalar::<_, String>(query)
                .bind(id.to_string())
                .fetch_all(pool)
                .await
                .expect("complete projection rows"),
        );
    }
    result
}

async fn projection_store(home: &std::path::Path) -> LocalThreadStore {
    let config = test_config(home);
    let rollout_config = codex_rollout::RolloutConfig {
        codex_home: config.codex_home.clone(),
        sqlite: config.sqlite.clone(),
        cwd: home.to_path_buf(),
        model_provider_id: config.default_model_provider_id.clone(),
        generate_memories: false,
    };
    let db = codex_rollout::state_db::try_init(&rollout_config)
        .await
        .expect("state database");
    LocalThreadStore::new(config, Some(db))
}

#[tokio::test]
async fn item_batches_match_separate_commits_across_summary_boundaries() {
    let home = tempfile::tempdir().expect("Codex home");
    let store = projection_store(home.path()).await;
    let mut compaction = item("first", "before", "userMessage", None);
    compaction.changed_items[0].item = ThreadItem::untimed(ThreadItemPayload::ContextCompaction {
        id: "before".into(),
    });
    let mut prompt = item("first", "opening", "userMessage", None);
    prompt.changed_items[0].item = ThreadItem::untimed(
        serde_json::from_value(json!({
            "type": "functionCallOutput", "id": "opening", "namespace": "agent",
            "name": "automation_run", "output": "scheduled prompt"
        }))
        .unwrap(),
    );
    let mut changes = vec![
        turn("first", TurnStatus::InProgress),
        compaction,
        prompt,
        // A later replacement of the compaction must not disqualify the opening prompt.
        item("first", "before", "userMessage", None),
        item("first", "one", "agentMessage", Some("final_answer")),
        item("first", "two", "agentMessage", Some("final_answer")),
        turn("second", TurnStatus::InProgress),
    ];
    for n in 0..130 {
        let mut change = item("second", &format!("user-{}", n % 60), "userMessage", None);
        change.changed_items[0].item.started_at_ms = (n >= 60).then_some(n);
        change.changed_items[0].item.completed_at_ms = (n >= 120).then_some(n);
        changes.push(change);
    }
    changes.extend([
        item("first", "three", "agentMessage", Some("final_answer")),
        item("second", "final", "agentMessage", Some("final_answer")),
        turn("second", TurnStatus::Completed),
        item("second", "late", "agentMessage", Some("final_answer")),
    ]);
    let lines = changes
        .into_iter()
        .enumerate()
        .map(|(index, changes)| {
            let ordinal = index as u64;
            RolloutProjectionStep::Line(Box::new(ProjectedRolloutLine {
                verifiable: true,
                ordinal,
                start_byte_offset: ordinal,
                end_byte_offset: ordinal + 1,
                fallback_created_at_ms: Some(index as i64),
                changes,
                realtime_item: None,
            }))
        })
        .collect::<Vec<_>>();
    let reference = ThreadId::new();
    let batched = ThreadId::new();
    for (index, line) in lines.iter().enumerate() {
        let offset = index as u64;
        thread_history::apply_projection(
            &store,
            reference,
            None,
            offset,
            offset + 1,
            0,
            vec![line.clone()],
        )
        .await
        .unwrap();
    }
    thread_history::apply_projection(&store, batched, None, 0, lines.len() as u64, 0, lines)
        .await
        .unwrap();
    assert_eq!(rows(&store, reference).await, rows(&store, batched).await);
}

#[tokio::test]
async fn bulk_projection_matches_ordered_sql_for_late_and_duplicate_events() {
    let home = tempfile::tempdir().expect("Codex home");
    let store = projection_store(home.path()).await;
    let mut legacy_completion = turn("a", TurnStatus::Completed);
    legacy_completion.changed_turns[0].started_at = None;
    let mut changes = vec![
        item("a", "user", "userMessage", /*phase*/ None),
        item("a", "unphased", "agentMessage", /*phase*/ None),
        turn("a", TurnStatus::InProgress),
        item("a", "final", "agentMessage", Some("final_answer")),
        legacy_completion,
        item("a", "final", "userMessage", /*phase*/ None),
        item("a", "late", "agentMessage", Some("final_answer")),
        turn("a", TurnStatus::Failed),
        turn("b", TurnStatus::Completed),
        item("b", "late-user", "userMessage", /*phase*/ None),
        item("b", "late-final", "agentMessage", Some("final_answer")),
        turn("removed", TurnStatus::InProgress),
        item("removed", "discard", "userMessage", /*phase*/ None),
        ThreadHistoryChangeSet {
            removed_turn_ids: vec!["removed".to_string()],
            ..Default::default()
        },
        turn("removed", TurnStatus::Interrupted),
    ];
    for (started_at_ms, completed_at_ms) in [
        (None, None),
        (Some(100), Some(120)),
        (Some(90), Some(110)),
        (None, None),
    ] {
        let mut change = item("a", "lifecycle", "agentMessage", /*phase*/ None);
        change.changed_items[0].item.started_at_ms = started_at_ms;
        change.changed_items[0].item.completed_at_ms = completed_at_ms;
        changes.push(change);
    }
    let mut seeded = item("a", "seeded-lifecycle", "agentMessage", /*phase*/ None);
    seeded.changed_items[0].item.started_at_ms = Some(300);
    seeded.changed_items[0].item.completed_at_ms = Some(400);
    changes.push(seeded);
    let mut lines = changes
        .into_iter()
        .enumerate()
        .map(|(index, changes)| ProjectedRolloutLine {
            verifiable: false,
            ordinal: index as u64,
            start_byte_offset: index as u64 * 100,
            end_byte_offset: (index as u64 + 1) * 100,
            fallback_created_at_ms: Some(index as i64),
            changes,
            realtime_item: None,
        })
        .collect::<Vec<_>>();
    for text in ["first transcript", "duplicate transcript"] {
        let ordinal = lines.len() as u64;
        lines.push(ProjectedRolloutLine {
            verifiable: false,
            ordinal,
            start_byte_offset: ordinal * 100,
            end_byte_offset: (ordinal + 1) * 100,
            fallback_created_at_ms: Some(ordinal as i64),
            changes: ThreadHistoryChangeSet::default(),
            realtime_item: Some(RealtimeItem {
                id: "transcript".to_string(),
                realtime_session_id: "voice".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::TranscriptSegment {
                    role: RealtimeTranscriptRole::Assistant,
                    text: text.to_string(),
                },
            }),
        });
    }
    for complete in [false, true] {
        let reference = ThreadId::new();
        let actual = ThreadId::new();
        if !complete {
            thread_history::begin_incomplete_paginated_projection(
                &store, reference, /*initial_ordinal*/ 0,
            )
            .await
            .expect("incomplete reference");
        }
        thread_history::apply_projection(
            &store,
            reference,
            /*rollout_path*/ None,
            /*start_offset*/ 0,
            lines.last().expect("last line").end_byte_offset,
            /*initial_ordinal*/ 0,
            lines
                .iter()
                .cloned()
                .map(|line| RolloutProjectionStep::Line(Box::new(line)))
                .collect(),
        )
        .await
        .expect("ordered SQL reference");
        let mut bulk = BulkProjection::new(/*initial_ordinal*/ 0);
        bulk.begin_segment(/*initial_ordinal*/ 0)
            .expect("first segment");
        for line in &lines {
            bulk.apply(line).expect("reduce projection");
        }
        bulk.replace_unpublished(&store, actual, complete)
            .await
            .expect("bulk insert");
        for id in [reference, actual] {
            for (item_id, expected) in [
                ("lifecycle", (Some(100), Some(120))),
                ("seeded-lifecycle", (Some(300), Some(400))),
                ("user", (None, None)),
            ] {
                let timestamps = sqlx::query_as::<_, (Option<i64>, Option<i64>)>(
                    "SELECT started_at_ms, completed_at_ms FROM thread_items WHERE thread_id = ? AND turn_id = 'a' AND item_id = ?",
                )
                .bind(id.to_string())
                .bind(item_id)
                .fetch_one(
                    store
                        .thread_history_db()
                        .await
                        .expect("projection database"),
                )
                .await
                .expect("projected item lifecycle timestamps");
                assert_eq!(timestamps, expected);
            }
        }
        assert_eq!(rows(&store, actual).await, rows(&store, reference).await);
        for id in [reference, actual] {
            let started_at = sqlx::query_scalar::<_, Option<i64>>(
                "SELECT started_at FROM thread_turns WHERE thread_id = ? AND turn_id = 'a'",
            )
            .bind(id.to_string())
            .fetch_one(
                store
                    .thread_history_db()
                    .await
                    .expect("projection database"),
            )
            .await
            .expect("completed legacy turn");
            assert_eq!(started_at, Some(1));
        }
    }
}
