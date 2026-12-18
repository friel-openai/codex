use codex_app_server_protocol::project_rollout_line;
use codex_protocol::ThreadId;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use pretty_assertions::assert_eq;
use serde_json::json;

use super::project_canonical_record;
use crate::local::rollout_migration::line_parser::parse_paginated_rollout_line;

fn assert_matches_full_parser(value: serde_json::Value) {
    let bytes = serde_json::to_vec(&value).expect("serialize record");
    let full = parse_paginated_rollout_line(&bytes).expect("parse complete record");
    let projected = project_canonical_record(&bytes).expect("project record");
    assert_eq!(
        (
            projected.timestamp.as_ref(),
            Some(projected.ordinal),
            projected.changes
        ),
        (
            full.timestamp.as_str(),
            full.ordinal,
            project_rollout_line(&full)
        )
    );
}

#[test]
fn selective_projection_matches_lifecycle_aliases_and_completed_items() {
    for kind in [
        "task_started",
        "turn_started",
        "task_complete",
        "turn_complete",
        "turn_aborted",
    ] {
        assert_matches_full_parser(json!({
            "timestamp": "2026-08-20T00:00:00Z", "ordinal": 42,
            "type": "event_msg", "payload": {
                "type": kind, "turn_id": "turn-1", "reason": "interrupted",
                "started_at": 10, "completed_at": 20, "duration_ms": 10000,
            }
        }));
    }
    assert_matches_full_parser(
        serde_json::to_value(RolloutLine {
            timestamp: "2026-08-20T00:00:00Z".into(),
            ordinal: Some(43),
            item: RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                thread_id: ThreadId::default(),
                turn_id: "turn-1".into(),
                item: TurnItem::UserMessage(UserMessageItem {
                    id: "user-1".into(),
                    client_id: None,
                    content: Vec::new(),
                }),
                content_token_count: None,
                started_at_ms: Some(100),
                completed_at_ms: 200,
            })),
        })
        .expect("serialize completed item"),
    );
}

#[test]
fn projection_includes_realtime_frames_from_response_metadata() {
    use super::candidate_spans;
    use crate::local::rollout_migration::jsonl_spans::JsonlSpanKind;
    use codex_protocol::ResponseItemId;
    use codex_protocol::models::ContentItem;
    use codex_protocol::models::ResponseItem;
    use codex_rollout::ResponseItemEnvelope;

    for metadata in [
        json!({"realtime_handoff": {
            "event_id": "event", "realtime_session_id": "session", "observed_at_ms": 1,
            "handoff_id": "handoff", "mode": "start", "source_event_ids": []
        }}),
        json!({"realtime_session_input": {
            "event_id": "event", "realtime_session_id": "session", "observed_at_ms": 1,
            "source_event_ids": []
        }}),
    ] {
        let mut item = ResponseItem::Message {
            id: Some(ResponseItemId::from_server("msg_input".into())),
            role: "user".into(),
            content: vec![ContentItem::InputText {
                text: "voice input".into(),
            }],
            encrypted_content: None,
            status: None,
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        };
        item.set_turn_id_if_missing("turn");
        let line = RolloutLine {
            timestamp: "2026-08-20T00:00:00Z".into(),
            ordinal: Some(42),
            item: RolloutItem::ResponseItem(ResponseItemEnvelope {
                item,
                metadata: Some(serde_json::from_value(metadata).unwrap()),
            }),
        };
        let mut bytes = serde_json::to_vec(&line).unwrap();
        bytes.push(b'\n');
        let mut spans = candidate_spans(&bytes).unwrap();
        assert!(matches!(
            spans.next().unwrap().kind,
            JsonlSpanKind::Candidate
        ));
        let projected = project_canonical_record(&bytes).unwrap();
        assert_eq!(
            projected.realtime_item.unwrap(),
            line.item.realtime_item().unwrap().into_owned()
        );
    }
}

#[test]
fn selective_projection_matches_large_ignored_payloads_and_numeric_events() {
    let text = "tool output\n".repeat(100_000);
    for (kind, payload) in [
        (
            "response_item",
            json!({"type": "function_call_output", "call_id": "call-1", "output": text}),
        ),
        (
            "compacted",
            json!({"message": "summary", "replacement_history": [
                {"type": "function_call_output", "call_id": "call-1", "output": text}
            ]}),
        ),
        (
            "event_msg",
            json!({"type": "token_count", "info": null, "rate_limits": {
                "primary": {"used_percent": 2.5, "window_minutes": 300, "resets_at": 1770414841}
            }}),
        ),
    ] {
        assert_matches_full_parser(json!({
            "timestamp": "2026-08-20T00:00:00Z", "ordinal": 44,
            "type": kind, "payload": payload,
        }));
    }
}

#[test]
fn selective_projection_rejects_invalid_json_coordinates_and_visible_events() {
    for record in [
        r#"{"timestamp":"now","ordinal":1,"type":"response_item","payload":{"a":]}"#,
        r#"{"timestamp":"now","type":"response_item","payload":{}}"#,
        r#"{"timestamp":"now","ordinal":-1,"type":"response_item","payload":{}}"#,
        r#"{"timestamp":"now","ordinal":1,"type":"event_msg","payload":{"type":"item_completed"}}"#,
        r#"{"timestamp":"now","ordinal":1,"type":"unknown","payload":{}}"#,
    ] {
        assert!(
            project_canonical_record(record.as_bytes()).is_err(),
            "{record}"
        );
    }
}

#[tokio::test]
async fn regex_spans_preserve_all_projection_changes_across_read_chunks() {
    use super::candidate_spans;
    use super::read_canonical_chunk;
    use crate::local::rollout_migration::jsonl_spans::JsonlSpanKind;

    let ignored = json!({"timestamp":"2026-08-20T00:00:00Z","ordinal":0,
        "type":"response_item","payload":{"type":"function_call_output",
        "call_id":"call","output":"unchanged bytes".repeat(50_000)}});
    let mut bytes = serde_json::to_vec(&ignored).expect("large record");
    bytes.push(b'\n');
    for (ordinal, kind) in [
        (1, "task_started"),
        (2, "turn_complete"),
        (3, "turn_aborted"),
    ] {
        serde_json::to_writer(
            &mut bytes,
            &json!({"timestamp":"2026-08-20T00:00:00Z",
            "ordinal":ordinal,"type":"event_msg","payload":{"type":kind,"turn_id":"turn",
            "reason":"interrupted"}}),
        )
        .expect("event");
        bytes.push(b'\n');
    }
    // An escaped JSON key is conservatively parsed rather than silently skipped.
    bytes.extend_from_slice(br#"{"timestamp":"2026-08-20T00:00:00Z","ordinal":4,"type":"event_msg","payload":{"\u0074ype":"turn_complete","turn_id":"turn"}}"#);
    bytes.push(b'\n');
    let nonempty = |record: &[u8]| {
        let line = project_canonical_record(record).expect("canonical projection");
        (!line.changes.is_empty()).then_some((line.ordinal, line.changes))
    };
    let expected = bytes
        .split_inclusive(|byte| *byte == b'\n')
        .filter_map(nonempty)
        .collect::<Vec<_>>();
    let mut reader = bytes.as_slice();
    let mut chunk = Vec::new();
    let mut actual = Vec::new();
    let mut copied_bytes = 0;
    let mut newlines = 0;
    while read_canonical_chunk(&mut reader, &mut chunk)
        .await
        .expect("read chunk")
    {
        for span in candidate_spans(&chunk).expect("candidate regex") {
            newlines += span.newline_count;
            match span.kind {
                JsonlSpanKind::Copy => copied_bytes += span.range.len(),
                JsonlSpanKind::Candidate => actual.extend(
                    chunk[span.range]
                        .split_inclusive(|byte| *byte == b'\n')
                        .filter_map(nonempty),
                ),
            }
        }
    }
    assert_eq!(actual, expected);
    assert_eq!(newlines, 5);
    assert!(copied_bytes > 500_000);
}

fn canonical_compaction_larger_than_legacy_recovery_limit() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "timestamp": "2026-08-20T00:00:00Z", "ordinal": 1,
        "type": "compacted", "payload": {
            "message": "x".repeat(crate::local::rollout_migration::MAX_ROLLOUT_LINE_BYTES),
            "replacement_history": [],
        },
    }))
    .expect("large canonical compaction")
}

#[tokio::test]
async fn canonical_chunk_reads_records_larger_than_legacy_recovery_limit() {
    use super::read_canonical_chunk;
    use crate::local::rollout_migration::MAX_ROLLOUT_LINE_BYTES;

    let mut bytes = serde_json::to_vec(&json!({
        "timestamp": "2026-08-20T00:00:00Z", "ordinal": 0,
        "type": "event_msg", "payload": {"type": "turn_started", "turn_id": "turn"},
    }))
    .expect("turn started");
    bytes.push(b'\n');
    let compaction = canonical_compaction_larger_than_legacy_recovery_limit();
    assert!(compaction.len() > MAX_ROLLOUT_LINE_BYTES);
    bytes.extend_from_slice(&compaction);
    bytes.push(b'\n');
    serde_json::to_writer(
        &mut bytes,
        &json!({
            "timestamp": "2026-08-20T00:00:00Z", "ordinal": 2,
            "type": "event_msg", "payload": {"type": "turn_complete", "turn_id": "turn"},
        }),
    )
    .expect("turn complete");
    bytes.push(b'\n');

    let expected = bytes
        .split_inclusive(|byte| *byte == b'\n')
        .map(|record| {
            let line = parse_paginated_rollout_line(record).expect("parse complete record");
            (
                line.ordinal.expect("canonical ordinal"),
                project_rollout_line(&line),
            )
        })
        .collect::<Vec<_>>();
    let mut reader = bytes.as_slice();
    let mut chunk = Vec::new();
    let mut actual = Vec::new();
    let mut offset = 0;
    let mut read_large_chunk = false;
    while read_canonical_chunk(&mut reader, &mut chunk)
        .await
        .expect("read canonical chunk")
    {
        let next_offset = offset + chunk.len();
        assert_eq!(chunk.as_slice(), &bytes[offset..next_offset]);
        assert!(chunk.ends_with(b"\n"));
        read_large_chunk |= chunk.len() > MAX_ROLLOUT_LINE_BYTES;
        actual.extend(chunk.split_inclusive(|byte| *byte == b'\n').map(|record| {
            let line = project_canonical_record(record).expect("project canonical record");
            (line.ordinal, line.changes)
        }));
        offset = next_offset;
    }
    assert!(read_large_chunk);
    assert_eq!(offset, bytes.len());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn canonical_chunk_rejects_incomplete_large_record() {
    use super::read_canonical_chunk;
    use crate::local::rollout_migration::MAX_ROLLOUT_LINE_BYTES;

    let mut bytes = serde_json::to_vec(&json!({
        "timestamp": "2026-08-20T00:00:00Z", "ordinal": 0,
        "type": "event_msg", "payload": {"type": "turn_started", "turn_id": "turn"},
    }))
    .expect("turn started");
    bytes.push(b'\n');
    let compaction = canonical_compaction_larger_than_legacy_recovery_limit();
    assert!(compaction.len() > MAX_ROLLOUT_LINE_BYTES);
    project_canonical_record(&compaction).expect("valid canonical compaction");
    bytes.extend_from_slice(&compaction);

    let mut reader = bytes.as_slice();
    let mut chunk = Vec::new();
    let error = read_canonical_chunk(&mut reader, &mut chunk)
        .await
        .expect_err("canonical records require a final newline");
    assert!(
        error
            .to_string()
            .contains("canonical rollout has an incomplete record")
    );
}
