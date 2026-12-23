use std::cell::Cell;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use codex_app_server_protocol::McpToolCallResult;
use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_app_server_protocol::ThreadHistoryChangeSet;
use codex_app_server_protocol::ThreadHistoryItemChange;
use codex_app_server_protocol::ThreadHistoryTurnMetadata;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::TurnStatus;
use codex_protocol::AgentPath;
use codex_protocol::ResponseItemId;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::Settings;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::items::AgentMessageContent;
use codex_protocol::items::AgentMessageItem;
use codex_protocol::items::CommandExecutionItem;
use codex_protocol::items::CommandExecutionStatus;
use codex_protocol::items::ContextCompactionItem;
use codex_protocol::items::FunctionCallOutputItem;
use codex_protocol::items::FunctionCallOutputKind;
use codex_protocol::items::McpToolCallItem;
use codex_protocol::items::McpToolCallStatus;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::mcp::CallToolResult;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::FunctionCallOutputBody;
use codex_protocol::models::ImageReference;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::parse_command::ParsedCommand;
use codex_protocol::protocol::AgentMessageEvent;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ExecCommandSource;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::RateLimitSnapshot;
use codex_protocol::protocol::RateLimitWindow;
use codex_protocol::protocol::SegmentPreviousTurnSettings;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::ThreadRolledBackEvent;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use codex_protocol::realtime::BemItemPresentation;
use codex_protocol::realtime::RealtimeItem;
use codex_protocol::realtime::RealtimeItemContent;
use codex_protocol::realtime::RealtimeSessionOutcome;
use codex_protocol::realtime::RealtimeTranscriptRole;
use codex_protocol::user_input::UserInput;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::CompactedItem;
use codex_rollout::ResponseItemEnvelope;
use codex_rollout::RolloutConfig;
use codex_rollout::RolloutImageMode;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
use codex_rollout::RolloutRecorderParams;
use codex_rollout::WriterLockCoordinator;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use tempfile::TempDir;

use super::super::LocalThreadStore;
use super::super::LocalThreadStoreConfig;
use super::super::paginated_fork::inject_certified_context_pause;
use super::super::paginated_fork::inject_lineage_persistence_pause;
use super::super::test_support::test_config;
use crate::AppendThreadItemsParams;
use crate::CreateThreadParams;
use crate::DeleteThreadParams;
use crate::ForkBoundary;
use crate::FreezeRolloutSegmentParams;
use crate::ListThreadsParams;
use crate::ListTurnsParams;
use crate::LoadThreadHistoryParams;
use crate::PersistContext;
use crate::PrepareForkParams;
use crate::PreparedFork;
use crate::ResumeThreadParams;
use crate::SortDirection;
use crate::StoredTurnItemsView;
use crate::StoredTurnStatus;
use crate::ThreadPersistenceMetadata;
use crate::ThreadSortKey;
use crate::ThreadStore;
use crate::ThreadStoreError;

#[tokio::test]
async fn paginated_history_without_state_db_does_not_initialize_sqlite() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let sqlite = config.sqlite.clone();
    let store = LocalThreadStore::new(config, /*state_db*/ None);
    let thread_id = ThreadId::default();

    assert!(!store.supports_paginated_history_lists());
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append paginated rollout");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated rollout");
    store
        .flush_thread(thread_id)
        .await
        .expect("flush paginated rollout");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown paginated rollout");

    for runtime_db in sqlite.runtime_db_paths() {
        assert!(
            !runtime_db.path.exists(),
            "expected no SQLite initialization for {}",
            runtime_db.path.display()
        );
    }
}

/// Separate Codex and SQLite homes must work together across startup backfill,
/// thread listing, and projection-backed paginated history reads.
#[tokio::test]
async fn split_homes_support_backfill_listing_and_paginated_history() {
    let root = TempDir::new().expect("temp dir");
    let codex_home = root.path().join("codex");
    let sqlite_home = root.path().join("sqlite");
    let thread_id = ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(sqlite_home.as_path().abs());
    let rollout_config = RolloutConfig {
        codex_home: codex_home.clone(),
        sqlite: sqlite.clone(),
        cwd: codex_home.clone(),
        model_provider_id: "test-provider".to_string(),
        generate_memories: false,
    };
    let recorder = RolloutRecorder::new(
        &rollout_config,
        RolloutRecorderParams::new(
            thread_id,
            /*forked_from_id*/ None,
            /*parent_thread_id*/ None,
            SessionSource::Exec,
            /*thread_source*/ None,
            "test-originator".to_string(),
            BaseInstructions::default(),
            Vec::new(),
        )
        .with_history_mode(ThreadHistoryMode::Paginated)
        .with_initial_window_id(codex_protocol::ContextWindowId::new_uuid_v7()),
    )
    .await
    .expect("create paginated rollout");
    recorder
        .record_canonical_items(&[
            turn_started("existing-turn"),
            completed_item(
                thread_id,
                "existing-turn",
                TurnItem::UserMessage(UserMessageItem {
                    id: "existing-user".to_string(),
                    client_id: None,
                    content: vec![codex_protocol::user_input::UserInput::Text {
                        text: "existing thread".to_string(),
                        text_elements: Vec::new(),
                    }],
                }),
            ),
            turn_completed("existing-turn"),
        ])
        .await
        .expect("record existing user message");
    recorder.persist().await.expect("persist paginated rollout");
    let rollout_path = recorder.rollout_path().to_path_buf();
    recorder.shutdown().await.expect("close paginated rollout");

    let runtime = codex_rollout::state_db::try_init(&rollout_config)
        .await
        .expect("backfill state from Codex home");
    assert!(
        runtime
            .get_thread(thread_id)
            .await
            .expect("read backfilled thread")
            .is_some(),
        "startup backfill should index the rollout"
    );
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&rollout_config),
        Some(runtime),
    );

    let threads = store
        .list_threads(ListThreadsParams {
            included_thread_ids: None,
            page_size: 10,
            cursor: None,
            sort_key: ThreadSortKey::CreatedAt,
            sort_direction: SortDirection::Desc,
            allowed_sources: Vec::new(),
            model_providers: None,
            cwd_filters: None,
            archived: false,
            search_term: None,
            relation_filter: None,
            section: None,
            project_id: None,
            use_state_db_only: true,
        })
        .await
        .expect("list backfilled threads");
    assert_eq!(threads.items.len(), 1);
    assert_eq!(
        (
            threads.items[0].thread_id,
            threads.items[0].rollout_path.as_deref(),
            threads.items[0].history_mode,
        ),
        (
            thread_id,
            Some(rollout_path.as_path()),
            ThreadHistoryMode::Paginated,
        )
    );

    store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(rollout_path),
            history: None,
            include_archived: false,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.clone()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await
        .expect("resume backfilled thread");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "agent-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "done".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append paginated history");

    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("list paginated history");
    assert_eq!(
        turns
            .turns
            .iter()
            .map(|turn| {
                (
                    turn.turn_id.as_str(),
                    turn.status,
                    turn.items
                        .iter()
                        .map(|item| item.item_id.as_str())
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>(),
        vec![
            (
                "existing-turn",
                StoredTurnStatus::Completed,
                vec!["existing-user"]
            ),
            (
                "turn-1",
                StoredTurnStatus::Completed,
                vec!["user-1", "agent-1"]
            ),
        ]
    );

    let state_db_path = sqlite.state_db_path();
    let thread_history_db_path = sqlite.thread_history_db_path();
    for sqlite_path in [&state_db_path, &thread_history_db_path] {
        assert!(
            sqlite_path.exists(),
            "expected SQLite database at {}",
            sqlite_path.display()
        );
        let filename = sqlite_path.file_name().expect("SQLite database filename");
        assert!(
            !codex_home.join(filename).exists(),
            "SQLite database should not be created under Codex home"
        );
    }
}

#[tokio::test]
async fn paginated_live_append_materializes_turn_items_and_state_original_fixture() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started_with_root("turn-1", "root-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "agent-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "done".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append paginated items");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (turn_start_byte_offset, _) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 1);
    let (_, turn_end_byte_offset) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 4);
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turn = sqlx::query_as::<
        _,
        (
            i64,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            String,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<String>,
        ),
    >(
        r#"
SELECT
    rollout_ordinal,
    rollout_byte_offset,
    rollout_end_ordinal,
    rollout_end_byte_offset,
    status,
    started_at,
    completed_at,
    duration_ms,
    first_user_item_id,
    final_agent_item_id,
    root_turn_id
FROM thread_turns
WHERE thread_id = ? AND turn_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turn");
    assert_eq!(
        turn,
        (
            1,
            Some(turn_start_byte_offset),
            Some(4),
            Some(turn_end_byte_offset),
            "completed".to_string(),
            Some(10),
            Some(20),
            Some(10_000),
            Some("user-1".to_string()),
            Some("agent-1".to_string()),
            Some("root-1".to_string()),
        )
    );

    let items = sqlx::query_as::<_, (String, i64)>(
        r#"
SELECT item_id, rollout_ordinal
FROM thread_items
WHERE thread_id = ?
ORDER BY rollout_ordinal
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected items");
    assert_eq!(
        items,
        vec![("user-1".to_string(), 2), ("agent-1".to_string(), 3)]
    );

    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    let projection_state = sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT next_rollout_byte_offset, next_rollout_ordinal
FROM thread_history_projection_state
WHERE thread_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read projection state");
    assert_eq!(projection_state, (rollout_len, 5));
}

#[tokio::test]
async fn paginated_command_history_caps_aggregated_output_original_fixture() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let output = format!("head\n{}\ntail", "x".repeat(128 * 1024));
    let command = CommandExecutionItem {
        sandbox_type: None,
        executor_environment_id: None,
        model_context: None,
        id: "exec-1".to_string(),
        plugin_id: None,
        script_path: None,
        process_id: None,
        command: vec!["echo".to_string(), "hello".to_string()],
        cwd: home.path().abs().into(),
        parsed_cmd: vec![ParsedCommand::Unknown {
            cmd: "echo hello".to_string(),
        }],
        source: ExecCommandSource::Agent,
        interaction_input: None,
        status: CommandExecutionStatus::Completed,
        aggregated_output: Some(output),
        exit_code: Some(0),
        duration: Some(Duration::from_millis(12)),
    };

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(thread_id, "turn-1", TurnItem::CommandExecution(command)),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append command history");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let item_json = sqlx::query_scalar::<_, String>(
        "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("exec-1")
    .fetch_one(&pool)
    .await
    .expect("read projected command");
    let projected: ThreadItemPayload =
        serde_json::from_str(&item_json).expect("deserialize projected command");
    let ThreadItemPayload::CommandExecution {
        aggregated_output: Some(output),
        ..
    } = projected
    else {
        panic!("expected projected command output");
    };
    assert_eq!(output.len(), 64 * 1024);
    assert!(output.starts_with("head\n"));
    assert!(output.ends_with("\ntail"));
    assert!(output.contains("command output truncated for persistence"));
}

#[tokio::test]
async fn paginated_mcp_history_caps_large_results_original_fixture() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let arguments = serde_json::json!({"query": "large result"});
    let tool_call = McpToolCallItem {
        id: "mcp-1".to_string(),
        server: "test".to_string(),
        environment_id: None,
        tool: "large_result".to_string(),
        arguments: arguments.clone(),
        connector_id: None,
        mcp_app_resource_uri: None,
        mcp_app_ui: None,
        link_id: None,
        app_name: None,
        action_name: None,
        plugin_id: None,
        read_only_hint: None,
        status: McpToolCallStatus::Failed,
        result: Some(CallToolResult {
            content: vec![serde_json::json!({
                "type": "text",
                "text": format!("head\n{}\ntail", "x".repeat(200_000)),
            })],
            structured_content: None,
            is_error: Some(true),
            meta: None,
        }),
        error: None,
        duration: Some(Duration::from_millis(25)),
    };

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(thread_id, "turn-1", TurnItem::McpToolCall(tool_call)),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append MCP history");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let item_json = sqlx::query_scalar::<_, String>(
        "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("mcp-1")
    .fetch_one(&pool)
    .await
    .expect("read projected MCP tool call");
    let projected: ThreadItemPayload =
        serde_json::from_str(&item_json).expect("deserialize projected MCP tool call");
    let ThreadItemPayload::McpToolCall {
        arguments: projected_arguments,
        result: Some(result),
        ..
    } = projected
    else {
        panic!("expected projected MCP tool call");
    };
    assert_eq!(projected_arguments, arguments);
    let preview = result.content[0]["text"]
        .as_str()
        .expect("persisted MCP result preview");
    assert_eq!(
        *result,
        McpToolCallResult {
            content: vec![serde_json::json!({
                "type": "text",
                "text": preview,
            })],
            structured_content: None,
            meta: None,
        }
    );
    assert!(preview.len() < 65 * 1024);
    assert!(preview.contains("head"));
    assert!(preview.contains("chars truncated"));
    assert!(preview.contains("tail"));
}

#[tokio::test]
async fn paginated_realtime_items_materialize_separately_in_rollout_order_original_fixture() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread metadata");

    let mut handoff_input = ResponseItem::Message {
        encrypted_content: None,
        status: None,
        id: Some(ResponseItemId::from_server("msg_input_handoff".to_string())),
        role: "user".to_string(),
        content: vec![ContentItem::InputText {
            text: "use the smaller logo".to_string(),
        }],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    };
    handoff_input.set_turn_id_if_missing("turn-1");
    let handoff_input = RolloutItem::ResponseItem(ResponseItemEnvelope {
        item: handoff_input,
        metadata: Some(
            serde_json::from_value(serde_json::json!({
                "realtime_handoff": {
                    "event_id": "voice:handoff",
                    "realtime_session_id": "voice",
                    "observed_at_ms": 42,
                    "handoff_id": "handoff",
                    "mode": "start",
                    "source_event_ids": ["voice:transcript:0"]
                }
            }))
            .expect("deserialize handoff provenance"),
        ),
    });

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:started".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionStarted,
                }),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:transcript:0".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::TranscriptSegment {
                        role: RealtimeTranscriptRole::Assistant,
                        text: "Here is the result.".to_string(),
                    },
                }),
                turn_started("turn-1"),
                handoff_input,
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:promoted:agent-1".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::BemItemPromoted {
                        turn_id: "turn-1".to_string(),
                        item_id: "agent-1".to_string(),
                        presentation: BemItemPresentation::InlineMarkdown,
                    },
                }),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "agent-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "Result".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:closed".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionClosed {
                        final_frame_sequence: None,
                        outcome: RealtimeSessionOutcome::Ended,
                    },
                }),
            ],
        })
        .await
        .expect("append interleaved realtime and ordinary rollout items");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let expected_rows = fs::read_to_string(rollout_path.as_path())
        .expect("read canonical rollout")
        .lines()
        .map(|line| codex_rollout::parse_rollout_line(line).expect("parse rollout line"))
        .filter_map(|line| {
            line.item.realtime_item().map(|item| {
                (
                    item.id.clone(),
                    i64::try_from(line.ordinal.expect("paginated rollout ordinal"))
                        .expect("ordinal fits SQLite integer"),
                    chrono::DateTime::parse_from_rfc3339(line.timestamp.as_str())
                        .expect("valid rollout timestamp")
                        .timestamp_millis(),
                    serde_json::to_value(&item.content)
                        .expect("serialize realtime content")
                        .get("type")
                        .and_then(serde_json::Value::as_str)
                        .expect("realtime content discriminator")
                        .to_string(),
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        expected_rows
            .iter()
            .map(|(id, ordinal, _, item_type)| (id.as_str(), *ordinal, item_type.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("voice:started", 1, "realtime_session_started"),
            ("voice:transcript:0", 2, "transcript_segment"),
            ("voice:handoff", 4, "turn_input_accepted"),
            ("voice:promoted:agent-1", 5, "bem_item_promoted"),
            ("voice:closed", 7, "realtime_session_closed"),
        ]
    );

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let projected_rows = sqlx::query_as::<_, (String, i64, i64, String)>(
        "SELECT item_id, rollout_ordinal, created_at_ms, item_type FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read separately projected realtime items");
    assert_eq!(projected_rows, expected_rows);

    let ordinary_items = sqlx::query_as::<_, (String, String)>(
        "SELECT turn_id, item_id FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read ordinary turn items");
    assert_eq!(
        ordinary_items,
        vec![("turn-1".to_string(), "agent-1".to_string())]
    );

    let revision = items_revision(&store, thread_id)
        .await
        .expect("initial revision");
    sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("rewind projection checkpoint");
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("replay canonical rollout");
    assert_ne!(
        items_revision(&store, thread_id)
            .await
            .expect("rebuilt revision"),
        revision
    );

    let replayed_rows = sqlx::query_as::<_, (String, i64, i64, String)>(
        "SELECT item_id, rollout_ordinal, created_at_ms, item_type FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read replayed realtime items");
    assert_eq!(replayed_rows, expected_rows);

    let legacy_thread_id = ThreadId::new();
    store
        .create_thread(CreateThreadParams {
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: legacy_thread_id.into(),
            thread_id: legacy_thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Legacy,
            history_base: None,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: crate::ThreadPersistenceMode::Durable,
            initial_rollout_ordinal: 0,
            initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await
        .expect("create legacy thread");
    store
        .persist_thread(legacy_thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy thread metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: legacy_thread_id,
            items: vec![RolloutItem::RealtimeItem(RealtimeItem {
                id: "legacy:started".to_string(),
                realtime_session_id: "legacy".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionStarted,
            })],
        })
        .await
        .expect("ignore realtime item for legacy rollout");
    let legacy_rollout_path = store
        .live_rollout_path(legacy_thread_id)
        .await
        .expect("legacy rollout path");
    let (legacy_items, _, _) = RolloutRecorder::load_rollout_items(legacy_rollout_path.as_path())
        .await
        .expect("load legacy rollout");
    assert!(
        !legacy_items
            .iter()
            .any(|item| matches!(item, RolloutItem::RealtimeItem(_)))
    );
    let legacy_realtime_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ?",
    )
    .bind(legacy_thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count legacy realtime items");
    assert_eq!(legacy_realtime_count, 0);
}

#[tokio::test]
async fn imported_legacy_fork_validation_preserves_missing_and_stale_source_metadata() {
    let home = TempDir::new().expect("temp dir");
    let source = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&source, thread_id).await;
    source
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![user_message("legacy handoff source")],
        })
        .await
        .expect("append source context");
    source
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy source");
    let prepared = source
        .prepare_legacy_fork_handoff(thread_id)
        .await
        .expect("prepare legacy snapshot");
    assert_eq!(prepared.source_end_ordinal_exclusive, None);
    assert!(contains_user_message(
        &prepared.model_context,
        "legacy handoff source"
    ));
    let frozen = prepared
        .frozen_segment
        .as_ref()
        .expect("frozen legacy prefix");
    assert_eq!(frozen.history_mode, ThreadHistoryMode::Legacy);
    assert_eq!(frozen.history_base, None);
    let _export = source
        .reserve_exported_fork(thread_id)
        .await
        .expect("export source lease");
    let source_path = source
        .live_rollout_path(thread_id)
        .await
        .expect("source path");
    let source_bytes = fs::read(&source_path).expect("source bytes before import");
    let frozen_bytes =
        fs::read(&frozen.reference.rollout_path).expect("frozen bytes before import");
    let receiver = projection_store(home.path()).await;
    let state_db = receiver.state_db().await.expect("receiver state database");
    for stale in [false, true] {
        state_db
            .delete_thread(thread_id)
            .await
            .expect("remove source index fixture");
        if stale {
            let mut metadata = codex_state::ThreadMetadataBuilder::new(
                thread_id,
                home.path().join("missing-source.jsonl"),
                Utc::now(),
                SessionSource::Exec,
            );
            metadata = metadata.with_history_mode(ThreadHistoryMode::Legacy);
            state_db
                .upsert_thread(&metadata.build("test-provider"))
                .await
                .expect("install stale source index fixture");
        }
        let before = state_db
            .get_thread(thread_id)
            .await
            .expect("source metadata before validation");
        assert_eq!(before.is_some(), stale);
        let _import = receiver
            .reserve_imported_fork(thread_id)
            .await
            .expect("receiver source lease");
        receiver
            .validate_imported_fork(thread_id, frozen)
            .await
            .expect("validate legacy snapshot through filesystem fallback");
        assert_eq!(
            state_db
                .get_thread(thread_id)
                .await
                .expect("source metadata after validation"),
            before,
            "receiver validation must not backfill or repair the source index"
        );
        assert_eq!(
            fs::read(&source_path).expect("source bytes after validation"),
            source_bytes
        );
        assert_eq!(
            fs::read(&frozen.reference.rollout_path).expect("frozen bytes after validation"),
            frozen_bytes
        );
    }
}

#[tokio::test]
async fn legacy_backfill_sentinel_does_not_skip_later_segments_as_replay() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    let first = home.path().join("first.jsonl");
    let second = home.path().join("second.jsonl");
    fs::write(
        &first,
        format!(
            "{}\n{}\n",
            rollout_line(/*ordinal*/ None, turn_started("turn-1")),
            rollout_line(/*ordinal*/ None, legacy_user_message("question")),
        ),
    )
    .expect("write first segment");
    fs::write(
        &second,
        format!(
            "{}\n{}\n",
            rollout_line(/*ordinal*/ None, legacy_agent_message("answer")),
            rollout_line(/*ordinal*/ None, turn_completed("turn-1")),
        ),
    )
    .expect("write second segment");

    crate::local::thread_history::begin_legacy_projection_backfill(&store, thread_id)
        .await
        .expect("begin backfill");
    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite_backfill(
        &store,
        thread_id,
        &first,
        &mut builder,
        /*complete*/ false,
    )
    .await
    .expect("project predecessor");
    super::materialize_legacy_to_sqlite(&store, thread_id, &second, &mut builder)
        .await
        .expect("finish backfill");
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open history");
    let size = fs::metadata(&second)
        .expect("second segment metadata")
        .len();
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (i64::try_from(size).unwrap(), 4)
    );
}

#[tokio::test]
async fn legacy_projection_materializes_visible_messages_without_rollout_ordinals() {
    assert_legacy_projection_materializes_visible_messages_without_rollout_ordinals(false).await;
}

#[tokio::test]
async fn compressed_legacy_projection_materializes_visible_messages_without_rollout_ordinals() {
    assert_legacy_projection_materializes_visible_messages_without_rollout_ordinals(true).await;
}

async fn assert_legacy_projection_materializes_visible_messages_without_rollout_ordinals(
    compressed: bool,
) {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    if compressed {
        // Shutdown can project history, so stop the writer before adding the visible suffix.
        store
            .shutdown_thread(thread_id)
            .await
            .expect("stop legacy writer before compression");
    }
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n{}\n{}\n",
            rollout_line(/*ordinal*/ None, turn_started("turn-1")),
            rollout_line(/*ordinal*/ None, legacy_user_message("first question")),
            rollout_line(/*ordinal*/ None, legacy_agent_message("first answer")),
            rollout_line(/*ordinal*/ None, turn_completed("turn-1")),
        ),
    );
    let projection_path = if compressed {
        compress_rollout(rollout_path.as_path());
        rollout_path.as_path().with_extension("jsonl.zst")
    } else {
        rollout_path.as_path().to_path_buf()
    };
    let canonical_bytes = fs::read(&projection_path).expect("read canonical legacy bytes");

    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, &projection_path, &mut builder)
        .await
        .expect("project legacy-visible history");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let items = sqlx::query_as::<_, (String, String, i64)>(
        "SELECT item_id, turn_id, rollout_ordinal FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected legacy items");
    assert_eq!(
        items,
        vec![
            ("item-1".to_string(), "turn-1".to_string(), 2),
            ("item-2".to_string(), "turn-1".to_string(), 3),
        ]
    );
    let turn = sqlx::query_as::<_, (String, Option<String>, Option<String>)>(
        "SELECT status, first_user_item_id, final_agent_item_id FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected legacy turn");
    assert_eq!(
        turn,
        (
            "completed".to_string(),
            Some("item-1".to_string()),
            Some("item-2".to_string()),
        )
    );
    assert_eq!(
        fs::read(&projection_path).expect("read canonical legacy bytes after projection"),
        canonical_bytes,
        "legacy projection must not rewrite canonical rollout bytes"
    );
    let canonical_jsonl = if compressed {
        assert!(
            !rollout_path.as_path().exists(),
            "legacy projection must not materialize a plain sibling"
        );
        zstd::stream::decode_all(canonical_bytes.as_slice())
            .expect("decode canonical legacy rollout")
    } else {
        canonical_bytes
    };
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (
            i64::try_from(canonical_jsonl.len()).expect("decoded byte count fits i64"),
            5,
        ),
        "legacy projection checkpoints use decoded JSONL bytes and record ordinals"
    );
    assert!(
        String::from_utf8(canonical_jsonl)
            .expect("canonical legacy rollout is UTF-8")
            .lines()
            .map(|line| codex_rollout::parse_rollout_line(line)
                .expect("parse canonical legacy line"))
            .all(|line| line.ordinal.is_none()),
        "legacy projection must not add ordinals to canonical rollout records"
    );
}

#[tokio::test]
async fn dropping_legacy_projection_reader_reaps_a_backpressured_producer() {
    let home = TempDir::new().expect("temp dir");
    let rollout_path = home.path().join("rollout.jsonl");
    let line = format!(
        "{}\n",
        rollout_line(/*ordinal*/ None, legacy_user_message("queued message")),
    );
    fs::write(&rollout_path, line.repeat(super::BATCH_STEPS * 4))
        .expect("write more records than the bounded queue can hold");
    let mut reader = super::open_legacy_projection_reader(&rollout_path, 0)
        .await
        .expect("open legacy projection reader")
        .expect("nonempty legacy rollout");
    tokio::time::timeout(Duration::from_secs(5), async {
        while reader.batches.len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fill both bounded queue slots without consuming records");
    let worker = reader.worker.take().expect("real legacy reader worker");
    assert!(
        !worker.is_finished(),
        "a full queue must hold the remaining producer work back"
    );

    drop(reader);
    let error = tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .expect("dropped reader must stop its backpressured producer")
        .expect("reap the real blocking worker")
        .expect_err("dropped consumer must cancel the unfinished read");
    assert!(
        matches!(
            error.to_string().as_str(),
            "legacy projection consumer stopped" | "rollout read cancelled"
        ),
        "unexpected worker failure: {error}"
    );
}

#[tokio::test]
async fn legacy_projection_reader_propagates_closed_channel_worker_failures() {
    for panic_in_worker in [false, true] {
        let (sender, batches) = tokio::sync::mpsc::channel(2);
        let (_stop, keep_running) = tokio::sync::oneshot::channel::<()>();
        let (release, fail_now) = std::sync::mpsc::channel::<()>();
        let worker = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            sender
                .blocking_send(vec![b"durable prefix\n".to_vec()])
                .expect("send prefix before worker failure");
            drop(sender);
            let _ = fail_now.recv();
            if panic_in_worker {
                panic!("injected legacy projection worker panic");
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "injected legacy projection read failure",
            ))
        });
        let mut reader = super::LegacyProjectionReader {
            batches,
            pending_lines: Vec::new().into_iter(),
            worker: Some(worker),
            _keep_running: keep_running,
        };
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), reader.next_line())
                .await
                .expect("receive prefix before worker failure")
                .expect("prefix remains readable"),
            Some(b"durable prefix\n".to_vec()),
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), reader.batches.recv())
                .await
                .expect("worker closes its channel before failing")
                .is_none()
        );
        let mut next_line = Box::pin(reader.next_line());
        assert!(
            futures::poll!(&mut next_line).is_pending(),
            "channel closure must wait for the worker, not report successful EOF"
        );
        release.send(()).expect("release worker failure");
        let error = tokio::time::timeout(Duration::from_secs(5), next_line)
            .await
            .expect("observe terminal worker failure")
            .expect_err("worker failure must not become successful EOF");
        assert!(reader.worker.is_none(), "terminal worker must be joined");
        if panic_in_worker {
            let join_error = error
                .get_ref()
                .and_then(|source| source.downcast_ref::<tokio::task::JoinError>())
                .expect("worker panic remains a join failure");
            assert!(join_error.is_panic());
        } else {
            assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
            assert_eq!(error.to_string(), "injected legacy projection read failure");
        }
    }
}

#[tokio::test]
async fn legacy_projection_materializes_inter_agent_communication() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    let communication = InterAgentCommunication::new(
        AgentPath::try_from("/root/worker").expect("valid agent path"),
        AgentPath::root(),
        Vec::new(),
        "ready for review".to_string(),
        /*trigger_turn*/ true,
    );
    let policy_rejected_item = completed_item(
        thread_id,
        "turn-1",
        TurnItem::UserMessage(UserMessageItem {
            id: "must-not-project".to_string(),
            client_id: None,
            content: Vec::new(),
        }),
    );
    assert!(
        codex_rollout::persisted_rollout_item(&policy_rejected_item, ThreadHistoryMode::Legacy)
            .is_none(),
        "historical item-completed user messages are excluded from legacy history"
    );
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n{}\n{}\n{}\n",
            rollout_line(/*ordinal*/ None, turn_started("turn-1")),
            rollout_line(/*ordinal*/ None, legacy_user_message("first question")),
            rollout_line(/*ordinal*/ None, policy_rejected_item),
            rollout_line(
                /*ordinal*/ None,
                RolloutItem::InterAgentCommunication(communication.clone()),
            ),
            rollout_line(/*ordinal*/ None, turn_completed("turn-1")),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project legacy inter-agent communication");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let projected_items = sqlx::query_as::<_, (String, String)>(
        "SELECT item_id, item_json FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected legacy items");
    assert_eq!(projected_items.len(), 2);
    assert_eq!(projected_items[0].0, "item-1");
    assert_eq!(projected_items[1].0, "item-2");
    let projected_communication = serde_json::from_str::<ThreadItemPayload>(&projected_items[1].1)
        .expect("decode projected inter-agent communication");
    assert_eq!(
        projected_communication,
        ThreadItemPayload::InterAgentCommunication {
            id: "item-2".to_string(),
            communication,
        }
    );
}

#[tokio::test]
async fn legacy_projection_preserves_item_ids_across_streaming_batches() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");

    let mut suffix = String::new();
    for index in 1..=70 {
        let turn_id = format!("turn-{index}");
        for item in [
            turn_started(&turn_id),
            legacy_user_message(&format!("question {index}")),
            legacy_agent_message(&format!("answer {index}")),
            turn_completed(&turn_id),
        ] {
            suffix.push_str(&rollout_line(/*ordinal*/ None, item));
            suffix.push('\n');
        }
    }
    append_suffix(rollout_path.as_path(), &suffix);

    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project legacy history across streaming batches");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let counts = sqlx::query_as::<_, (i64, i64)>(
        "SELECT (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?), (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)",
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read legacy projection counts");
    assert_eq!(counts, (70, 140));
    let final_items = sqlx::query_as::<_, (String, i64)>(
        "SELECT item_id, rollout_ordinal FROM thread_items WHERE thread_id = ? AND turn_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .bind("turn-70")
    .fetch_all(&pool)
    .await
    .expect("read final projected legacy turn");
    assert_eq!(
        final_items,
        vec![("item-139".to_string(), 278), ("item-140".to_string(), 279)]
    );
    let rollout_len = i64::try_from(
        fs::metadata(rollout_path.as_path())
            .expect("legacy rollout metadata")
            .len(),
    )
    .expect("legacy rollout length fits SQLite");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 281));
}

#[tokio::test]
async fn paginated_command_history_caps_aggregated_output() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let output = format!("head\n{}\ntail", "x".repeat(128 * 1024));
    let command = CommandExecutionItem {
        sandbox_type: None,
        executor_environment_id: None,
        model_context: None,
        id: "exec-1".to_string(),
        plugin_id: None,
        script_path: None,
        process_id: None,
        command: vec!["echo".to_string(), "hello".to_string()],
        cwd: home.path().abs().into(),
        parsed_cmd: vec![ParsedCommand::Unknown {
            cmd: "echo hello".to_string(),
        }],
        source: ExecCommandSource::Agent,
        interaction_input: None,
        status: CommandExecutionStatus::Completed,
        aggregated_output: Some(output),
        exit_code: Some(0),
        duration: Some(Duration::from_millis(12)),
    };

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(thread_id, "turn-1", TurnItem::CommandExecution(command)),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append command history");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let item_json = sqlx::query_scalar::<_, String>(
        "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("exec-1")
    .fetch_one(&pool)
    .await
    .expect("read projected command");
    let projected: ThreadItemPayload =
        serde_json::from_str(&item_json).expect("deserialize projected command");
    let ThreadItemPayload::CommandExecution {
        aggregated_output: Some(output),
        ..
    } = projected
    else {
        panic!("expected projected command output");
    };
    assert_eq!(output.len(), 64 * 1024);
    assert!(output.starts_with("head\n"));
    assert!(output.ends_with("\ntail"));
    assert!(output.contains("command output truncated for persistence"));
}

#[tokio::test]
async fn paginated_mcp_history_caps_large_results() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let arguments = serde_json::json!({"query": "large result"});
    let tool_call = McpToolCallItem {
        id: "mcp-1".to_string(),
        server: "test".to_string(),
        environment_id: None,
        tool: "large_result".to_string(),
        arguments: arguments.clone(),
        connector_id: None,
        mcp_app_resource_uri: None,
        mcp_app_ui: None,
        link_id: None,
        app_name: None,
        action_name: None,
        plugin_id: None,
        read_only_hint: None,
        status: McpToolCallStatus::Failed,
        result: Some(CallToolResult {
            content: vec![serde_json::json!({
                "type": "text",
                "text": format!("head\n{}\ntail", "x".repeat(200_000)),
            })],
            structured_content: None,
            is_error: Some(true),
            meta: None,
        }),
        error: None,
        duration: Some(Duration::from_millis(25)),
    };

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(thread_id, "turn-1", TurnItem::McpToolCall(tool_call)),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append MCP history");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let item_json = sqlx::query_scalar::<_, String>(
        "SELECT item_json FROM thread_items WHERE thread_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("mcp-1")
    .fetch_one(&pool)
    .await
    .expect("read projected MCP tool call");
    let projected: ThreadItemPayload =
        serde_json::from_str(&item_json).expect("deserialize projected MCP tool call");
    let ThreadItemPayload::McpToolCall {
        arguments: projected_arguments,
        result: Some(result),
        ..
    } = projected
    else {
        panic!("expected projected MCP tool call");
    };
    assert_eq!(projected_arguments, arguments);
    let preview = result.content[0]["text"]
        .as_str()
        .expect("persisted MCP result preview");
    assert_eq!(
        *result,
        McpToolCallResult {
            content: vec![serde_json::json!({
                "type": "text",
                "text": preview,
            })],
            structured_content: None,
            meta: None,
        }
    );
    assert!(preview.len() < 65 * 1024);
    assert!(preview.contains("head"));
    assert!(preview.contains("chars truncated"));
    assert!(preview.contains("tail"));
}

#[tokio::test]
async fn legacy_projection_materializes_implicit_completed_turn_summary() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n",
            rollout_line(
                /*ordinal*/ None,
                legacy_user_message("implicit question")
            ),
            rollout_line(
                /*ordinal*/ None,
                legacy_agent_message("implicit answer")
            ),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
        .await
        .expect("read canonical session metadata");
    builder.handle_rollout_item_with_changes(&RolloutItem::SessionMeta(Box::new(session_meta)));
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project implicitly completed legacy turn");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turn = sqlx::query_as::<_, (String, String, Option<String>, Option<String>)>(
        "SELECT turn_id, status, first_user_item_id, final_agent_item_id FROM thread_turns WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read implicitly completed legacy turn");
    assert_eq!(
        turn,
        (
            "rollout-1".to_string(),
            "completed".to_string(),
            Some("item-1".to_string()),
            Some("item-2".to_string()),
        )
    );
}

#[tokio::test]
async fn legacy_projection_materializes_implicit_commentary_without_a_final_answer() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n",
            rollout_line(
                /*ordinal*/ None,
                legacy_user_message("implicit question")
            ),
            rollout_line(
                /*ordinal*/ None,
                RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                    message: "implicit commentary".to_string(),
                    file_environment: None,
                    moderation: None,
                    phase: Some(MessagePhase::Commentary),
                    memory_citation: None,
                    delivery: None,
                    questions: None,
                })),
            ),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
        .await
        .expect("read canonical session metadata");
    builder.handle_rollout_item_with_changes(&RolloutItem::SessionMeta(Box::new(session_meta)));
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project implicitly completed legacy commentary");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turn = sqlx::query_as::<_, (String, String, Option<String>, Option<String>)>(
        "SELECT turn_id, status, first_user_item_id, final_agent_item_id FROM thread_turns WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read implicitly completed commentary turn");
    assert_eq!(
        turn,
        (
            "rollout-1".to_string(),
            "completed".to_string(),
            Some("item-1".to_string()),
            None,
        )
    );
    let commentary = sqlx::query_as::<_, (String, String)>(
        "SELECT item_id, json_extract(item_json, '$.phase') FROM thread_items WHERE thread_id = ? AND turn_id = ? AND item_type = 'agentMessage'",
    )
    .bind(thread_id.to_string())
    .bind("rollout-1")
    .fetch_one(&pool)
    .await
    .expect("read implicit legacy commentary");
    assert_eq!(commentary, ("item-2".to_string(), "commentary".to_string()));
}

#[tokio::test]
async fn legacy_projection_does_not_report_commentary_as_a_final_answer() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n{}\n{}\n",
            rollout_line(/*ordinal*/ None, turn_started("turn-1")),
            rollout_line(/*ordinal*/ None, legacy_user_message("question")),
            rollout_line(
                /*ordinal*/ None,
                RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                    message: "progress update".to_string(),
                    file_environment: None,
                    moderation: None,
                    phase: Some(MessagePhase::Commentary),
                    memory_citation: None,
                    delivery: None,
                    questions: None,
                })),
            ),
            rollout_line(/*ordinal*/ None, turn_completed("turn-1")),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project legacy commentary");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turn = sqlx::query_as::<_, (String, Option<String>, Option<String>)>(
        "SELECT status, first_user_item_id, final_agent_item_id FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected commentary-only turn");
    assert_eq!(
        turn,
        ("completed".to_string(), Some("item-1".to_string()), None,)
    );
    let commentary = sqlx::query_scalar::<_, String>(
        "SELECT json_extract(item_json, '$.phase') FROM thread_items WHERE thread_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("item-2")
    .fetch_one(&pool)
    .await
    .expect("read projected legacy commentary phase");
    assert_eq!(commentary, "commentary");
}

#[tokio::test]
async fn legacy_projection_skips_repeated_segment_metadata() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    let segment_metadata = fs::read_to_string(rollout_path.as_path())
        .expect("read canonical session metadata")
        .lines()
        .next()
        .expect("session metadata line")
        .to_string();
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}\n{}\n",
            rollout_line(/*ordinal*/ None, legacy_user_message("first segment")),
            segment_metadata,
            rollout_line(/*ordinal*/ None, legacy_user_message("next segment")),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
        .await
        .expect("read canonical session metadata");
    builder.handle_rollout_item_with_changes(&RolloutItem::SessionMeta(Box::new(session_meta)));
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project legacy history without replaying segment metadata");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turns = sqlx::query_scalar::<_, String>(
        "SELECT turn_id FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read legacy synthetic turn ids");
    assert_eq!(
        turns,
        vec!["rollout-1".to_string(), "rollout-2".to_string()]
    );
    let items = sqlx::query_as::<_, (String, String)>(
        "SELECT item_id, turn_id FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read legacy items across segment metadata");
    assert_eq!(
        items,
        vec![
            ("item-1".to_string(), "rollout-1".to_string()),
            ("item-2".to_string(), "rollout-2".to_string()),
        ]
    );
    assert_eq!(projection_state(&pool, thread_id).await.1, 4);
}

#[tokio::test]
async fn legacy_projection_waits_for_complete_rollout_lines() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n{}",
            rollout_line(/*ordinal*/ None, turn_started("turn-1")),
            rollout_line(
                /*ordinal*/ None,
                legacy_user_message("partial message")
            ),
        ),
    );

    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project complete legacy lines");
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    let visible_items =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_items WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .fetch_one(&pool)
            .await
            .expect("count legacy items before line completion");
    assert_eq!(visible_items, 0);

    append_suffix(rollout_path.as_path(), "\n");
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project completed legacy line");
    let visible_items = sqlx::query_as::<_, (String, String)>(
        "SELECT item_id, turn_id FROM thread_items WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read completed legacy item");
    assert_eq!(
        visible_items,
        vec![("item-1".to_string(), "turn-1".to_string())]
    );
    let after = projection_state(&pool, thread_id).await;
    assert!(after.0 > before.0);
    assert_eq!(after.1, before.1 + 1);
}

#[tokio::test]
async fn legacy_projection_removes_rolled_back_turns_and_items_transactionally() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_legacy_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("legacy rollout path");
    let mut suffix = String::new();
    for (turn_id, message) in [("turn-1", "keep"), ("turn-2", "remove")] {
        for item in [
            turn_started(turn_id),
            legacy_user_message(message),
            legacy_agent_message(message),
            turn_completed(turn_id),
        ] {
            suffix.push_str(&rollout_line(/*ordinal*/ None, item));
            suffix.push('\n');
        }
    }
    append_suffix(rollout_path.as_path(), &suffix);
    let mut builder = ThreadHistoryBuilder::new();
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project both legacy turns");

    append_suffix(
        rollout_path.as_path(),
        &format!(
            "{}\n",
            rollout_line(
                /*ordinal*/ None,
                RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                    num_turns: 1,
                })),
            )
        ),
    );
    super::materialize_legacy_to_sqlite(&store, thread_id, rollout_path.as_path(), &mut builder)
        .await
        .expect("project legacy rollback");

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turns = sqlx::query_scalar::<_, String>(
        "SELECT turn_id FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read remaining legacy turns");
    assert_eq!(turns, vec!["turn-1".to_string()]);
    let items = sqlx::query_as::<_, (String, String)>(
        "SELECT item_id, turn_id FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read remaining legacy items");
    assert_eq!(
        items,
        vec![
            ("item-1".to_string(), "turn-1".to_string()),
            ("item-2".to_string(), "turn-1".to_string()),
        ]
    );
    assert_eq!(projection_state(&pool, thread_id).await.1, 10);
}

#[tokio::test]
async fn removed_turn_projection_deletes_only_the_requested_thread_turn_and_items() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::new();
    let other_thread_id = ThreadId::new();

    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "retained-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("turn-1"),
                turn_started("turn-2"),
                completed_item(
                    thread_id,
                    "turn-2",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "removed-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("turn-2"),
            ],
        })
        .await
        .expect("project retained and removed turns");

    create_paginated_thread(&store, other_thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: other_thread_id,
            items: vec![
                turn_started("turn-2"),
                completed_item(
                    other_thread_id,
                    "turn-2",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "other-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
            ],
        })
        .await
        .expect("project another thread with the same turn ID");

    apply_history_changes(
        &store,
        thread_id,
        ThreadHistoryChangeSet {
            removed_turn_ids: vec!["turn-2".to_string()],
            ..Default::default()
        },
    )
    .await;

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turns = sqlx::query_as::<_, (String, String)>(
        "SELECT thread_id, turn_id FROM thread_turns ORDER BY thread_id, turn_id",
    )
    .fetch_all(&pool)
    .await
    .expect("read projected turns after rollback");
    let mut expected_turns = vec![
        (thread_id.to_string(), "turn-1".to_string()),
        (other_thread_id.to_string(), "turn-2".to_string()),
    ];
    expected_turns.sort();
    assert_eq!(turns, expected_turns);

    let items = sqlx::query_as::<_, (String, String, String)>(
        "SELECT thread_id, turn_id, item_id FROM thread_items ORDER BY thread_id, turn_id, item_id",
    )
    .fetch_all(&pool)
    .await
    .expect("read projected items after rollback");
    let mut expected_items = vec![
        (
            thread_id.to_string(),
            "turn-1".to_string(),
            "retained-user".to_string(),
        ),
        (
            other_thread_id.to_string(),
            "turn-2".to_string(),
            "other-user".to_string(),
        ),
    ];
    expected_items.sort();
    assert_eq!(items, expected_items);
}

#[tokio::test]
async fn removed_turn_projection_deletes_old_items_before_recreating_the_turn() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::new();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "removed-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("project original completed turn");

    apply_history_changes(
        &store,
        thread_id,
        ThreadHistoryChangeSet {
            removed_turn_ids: vec!["turn-1".to_string()],
            changed_turns: vec![ThreadHistoryTurnMetadata {
                client_turn_id: None,
                turn_id: "turn-1".to_string(),
                root_turn_id: None,
                status: TurnStatus::InProgress,
                error: None,
                started_at: Some(30),
                completed_at: None,
                duration_ms: None,
            }],
            changed_items: vec![ThreadHistoryItemChange {
                turn_id: "turn-1".to_string(),
                item: ThreadItem::untimed(ThreadItemPayload::UserMessage {
                    id: "replacement-user".to_string(),
                    client_id: None,
                    content: Vec::new(),
                }),
            }],
        },
    )
    .await;

    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open thread history db");
    let turn = sqlx::query_as::<_, (String, i64, Option<String>)>(
        "SELECT status, started_at, first_user_item_id FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read recreated turn");
    assert_eq!(
        turn,
        (
            "inProgress".to_string(),
            30,
            Some("replacement-user".to_string()),
        )
    );

    let items = sqlx::query_scalar::<_, String>(
        "SELECT item_id FROM thread_items WHERE thread_id = ? AND turn_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_all(&pool)
    .await
    .expect("read recreated turn items");
    assert_eq!(items, vec!["replacement-user".to_string()]);
}

#[tokio::test]
async fn paginated_live_append_materializes_turn_items_and_state() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started_with_root("turn-1", "root-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::AgentMessage(AgentMessageItem {
                        id: "agent-1".to_string(),
                        file_environment: None,
                        moderation: None,
                        content: vec![AgentMessageContent::Text {
                            text: "done".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append paginated items");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (turn_start_byte_offset, _) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 1);
    let (_, turn_end_byte_offset) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 4);
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turn = sqlx::query_as::<
        _,
        (
            i64,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            String,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<String>,
        ),
    >(
        r#"
SELECT
    rollout_ordinal,
    rollout_byte_offset,
    rollout_end_ordinal,
    rollout_end_byte_offset,
    status,
    started_at,
    completed_at,
    duration_ms,
    first_user_item_id,
    final_agent_item_id,
    root_turn_id
FROM thread_turns
WHERE thread_id = ? AND turn_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turn");
    assert_eq!(
        turn,
        (
            1,
            Some(turn_start_byte_offset),
            Some(4),
            Some(turn_end_byte_offset),
            "completed".to_string(),
            Some(10),
            Some(20),
            Some(10_000),
            Some("user-1".to_string()),
            Some("agent-1".to_string()),
            Some("root-1".to_string()),
        )
    );

    let items = sqlx::query_as::<_, (String, i64)>(
        r#"
SELECT item_id, rollout_ordinal
FROM thread_items
WHERE thread_id = ?
ORDER BY rollout_ordinal
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected items");
    assert_eq!(
        items,
        vec![("user-1".to_string(), 2), ("agent-1".to_string(), 3)]
    );

    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    let projection_state = sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT next_rollout_byte_offset, next_rollout_ordinal
FROM thread_history_projection_state
WHERE thread_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read projection state");
    assert_eq!(projection_state, (rollout_len, 5));
}

#[tokio::test]
async fn paginated_realtime_items_materialize_separately_in_rollout_order() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread metadata");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:started".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionStarted,
                }),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:transcript:0".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::TranscriptSegment {
                        role: RealtimeTranscriptRole::Assistant,
                        text: "Here is the result.".to_string(),
                    },
                }),
                turn_started("turn-1"),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:promoted:agent-1".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::BemItemPromoted {
                        turn_id: "turn-1".to_string(),
                        item_id: "agent-1".to_string(),
                        presentation: BemItemPresentation::InlineMarkdown,
                    },
                }),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::AgentMessage(AgentMessageItem {
                        id: "agent-1".to_string(),
                        file_environment: None,
                        moderation: None,
                        content: vec![AgentMessageContent::Text {
                            text: "Result".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "voice:closed".to_string(),
                    realtime_session_id: "voice".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionClosed {
                        outcome: RealtimeSessionOutcome::Ended,
                        final_frame_sequence: None,
                    },
                }),
            ],
        })
        .await
        .expect("append interleaved realtime and ordinary rollout items");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let expected_rows = fs::read_to_string(rollout_path.as_path())
        .expect("read canonical rollout")
        .lines()
        .map(|line| codex_rollout::parse_rollout_line(line).expect("parse rollout line"))
        .filter_map(|line| match line.item {
            RolloutItem::RealtimeItem(item) => Some((
                item.id,
                i64::try_from(line.ordinal.expect("paginated rollout ordinal"))
                    .expect("ordinal fits SQLite integer"),
                chrono::DateTime::parse_from_rfc3339(line.timestamp.as_str())
                    .expect("valid rollout timestamp")
                    .timestamp_millis(),
                serde_json::to_value(item.content)
                    .expect("serialize realtime content")
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .expect("realtime content discriminator")
                    .to_string(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        expected_rows
            .iter()
            .map(|(id, ordinal, _, item_type)| (id.as_str(), *ordinal, item_type.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("voice:started", 1, "realtime_session_started"),
            ("voice:transcript:0", 2, "transcript_segment"),
            ("voice:promoted:agent-1", 4, "bem_item_promoted"),
            ("voice:closed", 6, "realtime_session_closed"),
        ]
    );

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let projected_rows = sqlx::query_as::<_, (String, i64, i64, String)>(
        "SELECT item_id, rollout_ordinal, created_at_ms, item_type FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read separately projected realtime items");
    assert_eq!(projected_rows, expected_rows);

    let ordinary_items = sqlx::query_as::<_, (String, String)>(
        "SELECT turn_id, item_id FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read ordinary turn items");
    assert_eq!(
        ordinary_items,
        vec![("turn-1".to_string(), "agent-1".to_string())]
    );

    sqlx::query("DELETE FROM thread_history_projection_state WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("rewind projection checkpoint");
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("replay canonical rollout");

    let replayed_rows = sqlx::query_as::<_, (String, i64, i64, String)>(
        "SELECT item_id, rollout_ordinal, created_at_ms, item_type FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read replayed realtime items");
    assert_eq!(replayed_rows, expected_rows);

    sqlx::query("DELETE FROM thread_realtime_items WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("remove realtime projection before rebuilding");
    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild realtime and ordinary history")
    );
    let rebuilt_rows = sqlx::query_as::<_, (String, i64, i64, String)>(
        "SELECT item_id, rollout_ordinal, created_at_ms, item_type FROM thread_realtime_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read rebuilt realtime items");
    assert_eq!(rebuilt_rows, expected_rows);
    let staged_realtime_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id != ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count unpublished realtime rows");
    assert_eq!(staged_realtime_count, 0);

    let legacy_thread_id = ThreadId::new();
    store
        .create_thread(CreateThreadParams {
            last_inherited_turn_id: None,
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: legacy_thread_id.into(),
            thread_id: legacy_thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Legacy,
            initial_rollout_ordinal: 0,
            persistence_mode: crate::ThreadPersistenceMode::Durable,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            initial_window_id: codex_protocol::ContextWindowId::Text("window-1".to_string()),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await
        .expect("create legacy thread");
    store
        .persist_thread(legacy_thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy thread metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: legacy_thread_id,
            items: vec![RolloutItem::RealtimeItem(RealtimeItem {
                id: "legacy:started".to_string(),
                realtime_session_id: "legacy".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionStarted,
            })],
        })
        .await
        .expect("ignore realtime item for legacy rollout");
    let legacy_rollout_path = store
        .live_rollout_path(legacy_thread_id)
        .await
        .expect("legacy rollout path");
    let (legacy_items, _, _) = RolloutRecorder::load_rollout_items(legacy_rollout_path.as_path())
        .await
        .expect("load legacy rollout");
    assert!(
        !legacy_items
            .iter()
            .any(|item| matches!(item, RolloutItem::RealtimeItem(_)))
    );
    let legacy_realtime_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ?",
    )
    .bind(legacy_thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count legacy realtime items");
    assert_eq!(legacy_realtime_count, 0);
}

#[tokio::test]
async fn paginated_projection_streams_across_multiple_byte_batches() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let payload = "x".repeat(20 * 1024);
    let mut items = Vec::with_capacity(302);
    items.push(turn_started("large-turn"));
    for index in 0..300 {
        items.push(completed_item(
            thread_id,
            "large-turn",
            TurnItem::AgentMessage(AgentMessageItem {
                id: format!("large-agent-{index:03}"),
                file_environment: None,
                moderation: None,
                content: vec![AgentMessageContent::Text {
                    text: format!("{index:03}:{payload}"),
                }],
                phase: Some(MessagePhase::Commentary),
                memory_citation: None,
                delivery: None,
                questions: None,
            }),
        ));
    }
    items.push(turn_completed("large-turn"));
    store
        .append_items(AppendThreadItemsParams { thread_id, items })
        .await
        .expect("append multi-batch paginated history");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("large rollout path");
    let rollout_len = fs::metadata(rollout_path)
        .expect("large rollout metadata")
        .len();
    assert!(
        rollout_len > 4 * 1024 * 1024,
        "fixture must cross the projection byte-batch boundary"
    );
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let projected_items = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_items WHERE thread_id = ? AND turn_id = 'large-turn'",
    )
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("count multi-batch projected items");
    assert_eq!(projected_items, 300);
    let item_ids = sqlx::query_scalar::<_, String>(
        "SELECT item_id FROM thread_items WHERE thread_id = ? AND turn_id = 'large-turn' ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read multi-batch projected item ids");
    assert_eq!(
        item_ids.first().map(String::as_str),
        Some("large-agent-000")
    );
    assert_eq!(item_ids.last().map(String::as_str), Some("large-agent-299"));
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (
            i64::try_from(rollout_len).expect("rollout length fits SQLite"),
            303,
        )
    );
}

#[tokio::test]
async fn referenced_paginated_rollout_projects_inherited_ordinal_range() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let source_id = ThreadId::default();
    create_paginated_thread(&store, source_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_id,
            items: vec![
                turn_started("source-turn"),
                user_message("source message"),
                turn_completed("source-turn"),
            ],
        })
        .await
        .expect("append source history");
    let source_path = store
        .live_rollout_path(source_id)
        .await
        .expect("source rollout path");
    let (_, source_end_byte_offset) =
        rollout_line_byte_offsets(source_path.as_path(), /*ordinal*/ 3);
    let child_id = ThreadId::default();
    let history_base = HistoryPosition {
        thread_id: source_id,
        end_ordinal_exclusive: 4,
        end_byte_offset: u64::try_from(source_end_byte_offset).expect("source byte offset"),
    };
    create_paginated_subagent_thread(
        &store,
        child_id,
        Some(history_base),
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child metadata");
    assert_eq!(
        prepare_paginated_fork(&store, child_id, ForkBoundary::Latest)
            .await
            .history_base,
        Some(history_base)
    );
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![
                turn_started("child-turn"),
                user_message("child message"),
                turn_completed("child-turn"),
            ],
        })
        .await
        .expect("append child history");
    assert_eq!(items_revision(&store, child_id).await, None);
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_id,
            items: vec![
                turn_started("source-after-fork"),
                user_message("source message after child boundary"),
                turn_completed("source-after-fork"),
            ],
        })
        .await
        .expect("append source history after child boundary");
    let latest_prepared = prepare_paginated_fork(&store, child_id, ForkBoundary::Latest).await;
    assert!(contains_user_message(
        latest_prepared.response_history.as_slice(),
        "source message"
    ));
    assert!(contains_user_message(
        latest_prepared.response_history.as_slice(),
        "child message"
    ));
    assert!(!contains_user_message(
        latest_prepared.response_history.as_slice(),
        "source message after child boundary"
    ));
    let latest_history_base = latest_prepared.history_base;
    let latest_frozen_bytes = fs::read(
        &latest_prepared
            .frozen_segment
            .as_ref()
            .expect("latest immutable prefix")
            .reference
            .rollout_path,
    )
    .expect("read latest immutable prefix");
    for (boundary, expected_base) in [
        (ForkBoundary::Latest, latest_history_base),
        (
            ForkBoundary::ThroughTurn("source-turn".to_string()),
            Some(history_base),
        ),
        (
            ForkBoundary::BeforeTurn("child-turn".to_string()),
            Some(history_base),
        ),
        (
            ForkBoundary::ThroughTurn("child-turn".to_string()),
            latest_history_base,
        ),
        (ForkBoundary::BeforeTurn("source-turn".to_string()), None),
    ] {
        let prepared = prepare_paginated_fork(&store, child_id, boundary).await;
        if expected_base.is_some() && expected_base == latest_history_base {
            let frozen = prepared.frozen_segment.as_ref().expect("immutable prefix");
            let position = prepared.history_base.expect("frozen boundary");
            store
                .resolve_rollout_lineage_at(position)
                .await
                .expect("compatibility position resolves to an exact source boundary");
            let frozen_position = frozen.history_base.expect("immutable boundary");
            assert_eq!(
                position.end_ordinal_exclusive,
                latest_history_base
                    .expect("latest boundary")
                    .end_ordinal_exclusive
            );
            assert_eq!(
                frozen_position.end_ordinal_exclusive,
                position.end_ordinal_exclusive
            );
            assert_eq!(
                frozen_position.end_byte_offset,
                latest_frozen_bytes.len() as u64
            );
            assert_eq!(
                fs::read(&frozen.reference.rollout_path).expect("read immutable prefix"),
                latest_frozen_bytes
            );
        } else {
            assert_eq!(prepared.history_base, expected_base);
        }
        assert!(matches!(
            prepared.model_context.first(),
            Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == child_id
        ));
        assert_eq!(
            contains_user_message(&prepared.model_context, "source message"),
            expected_base.is_some()
        );
        assert_eq!(
            contains_user_message(&prepared.model_context, "child message"),
            expected_base == latest_history_base
        );
    }

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turn_ordinal = sqlx::query_scalar::<_, i64>(
        "SELECT rollout_ordinal FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(child_id.to_string())
    .bind("child-turn")
    .fetch_one(&pool)
    .await
    .expect("read child turn ordinal");
    let next_ordinal = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_ordinal FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(child_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read child projection ordinal");
    assert_eq!((turn_ordinal, next_ordinal), (5, 8));
}

#[tokio::test]
async fn latest_fork_reads_frozen_ancestor_cutoff_owned_by_another_store() {
    let home = TempDir::new().expect("temp dir");
    let parent_store = projection_store(home.path()).await;
    let parent_id = ThreadId::default();
    create_paginated_thread(&parent_store, parent_id).await;
    parent_store
        .append_items(AppendThreadItemsParams {
            thread_id: parent_id,
            items: vec![
                user_message("inherited message"),
                user_message("after the inherited boundary"),
            ],
        })
        .await
        .expect("append parent messages");
    let frozen = parent_store
        .freeze_thread_segment(parent_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze parent prefix");
    let frozen_path = frozen.reference.rollout_path.clone();
    let frozen_bytes = fs::read(&frozen_path).expect("read frozen prefix");

    let middle_id = ThreadId::default();
    create_paginated_subagent_thread(
        &parent_store,
        middle_id,
        frozen.history_base,
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    let mut reference = frozen.reference;
    reference.nth_user_message = Some(1);
    parent_store
        .append_items(AppendThreadItemsParams {
            thread_id: middle_id,
            items: vec![
                RolloutItem::RolloutReference(reference),
                user_message("middle message"),
            ],
        })
        .await
        .expect("append old reference and local message");
    let middle_path = parent_store
        .live_rollout_path(middle_id)
        .await
        .expect("middle path");
    parent_store
        .shutdown_thread(middle_id)
        .await
        .expect("close middle writer");
    let (mut lines, _, parse_errors) =
        codex_rollout::RolloutRecorder::load_rollout_lines(&middle_path)
            .await
            .expect("read middle rollout");
    assert_eq!(parse_errors, 0);
    let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
        panic!("middle rollout must start with metadata");
    };
    // Older forks recorded this boundary only in the leading RolloutReference.
    meta.meta.history_base = None;
    rewrite_legacy_reference_header(&middle_path, &lines[0]);
    let middle = parent_store
        .freeze_thread_segment(middle_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze mixed-history prefix");
    // Separate stores reproduce independent live sessions: the child cannot reserve the
    // parent's writer, but its immutable snapshot does not depend on that writer.
    let child_store = projection_store(home.path()).await;
    let child_id = ThreadId::default();
    create_paginated_subagent_thread(
        &child_store,
        child_id,
        middle.history_base,
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    child_store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![user_message("child message")],
        })
        .await
        .expect("append child message");
    let prepared = prepare_paginated_fork(&child_store, child_id, ForkBoundary::Latest).await;
    for history in [&prepared.model_context, &prepared.response_history] {
        assert_eq!(
            serde_json::to_value(
                history
                    .iter()
                    .filter(|item| matches!(item, RolloutItem::ResponseItem(_)))
                    .collect::<Vec<_>>()
            )
            .expect("serialize inherited messages"),
            serde_json::to_value([
                user_message("inherited message"),
                user_message("middle message"),
                user_message("child message")
            ])
            .expect("serialize expected messages")
        );
    }
    assert_eq!(
        fs::read(frozen_path).expect("read unchanged prefix"),
        frozen_bytes
    );
    assert_eq!(
        prepared
            .frozen_segment
            .as_ref()
            .expect("frozen child prefix")
            .source_session_meta
            .meta
            .id,
        child_id
    );
}

#[tokio::test]
async fn bounded_cross_thread_fork_reserves_every_mutable_lineage_owner_in_uuid_order() {
    let low = ThreadId::from_string("00000000-0000-4000-8000-000000000001").expect("low thread id");
    let high =
        ThreadId::from_string("ffffffff-ffff-4fff-bfff-ffffffffffff").expect("high thread id");
    for (source_id, child_id) in [(low, high), (high, low)] {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        create_paginated_thread(&store, source_id).await;
        store
            .persist_thread(source_id, PersistContext::Standard)
            .await
            .expect("persist source metadata");
        store
            .append_items(AppendThreadItemsParams {
                thread_id: source_id,
                items: vec![
                    turn_started("source-turn"),
                    user_message("source message"),
                    turn_completed("source-turn"),
                ],
            })
            .await
            .expect("append source turn");
        store.flush_thread(source_id).await.expect("flush source");
        let source_path = store
            .live_rollout_path(source_id)
            .await
            .expect("source rollout path");
        let (_, source_end_byte_offset) =
            rollout_line_byte_offsets(source_path.as_path(), /*ordinal*/ 3);
        create_paginated_subagent_thread(
            &store,
            child_id,
            Some(HistoryPosition {
                thread_id: source_id,
                end_ordinal_exclusive: 4,
                end_byte_offset: u64::try_from(source_end_byte_offset).expect("source byte offset"),
            }),
            /*subagent_history_start_ordinal*/ None,
            RolloutImageMode::Inline,
        )
        .await;
        store
            .persist_thread(child_id, PersistContext::Standard)
            .await
            .expect("persist child metadata");
        store
            .shutdown_thread(source_id)
            .await
            .expect("release source writer");
        store
            .shutdown_thread(child_id)
            .await
            .expect("release child writer");

        let competing = Arc::new(WriterLockCoordinator::new(home.path()));
        let _source_writer = competing
            .acquire(source_id)
            .expect("acquire external source writer");
        let error = store
            .prepare_fork(PrepareForkParams {
                thread_id: child_id,
                boundary: ForkBoundary::ThroughTurn("source-turn".to_string()),
            })
            .await
            .expect_err("external prefix writer must reject bounded fork publication");
        assert!(matches!(error, ThreadStoreError::Conflict { .. }));
        assert!(
            !tokio::fs::try_exists(
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            )
            .await
            .expect("check immutable root"),
            "fork conflict must occur before immutable publication"
        );
    }
}

#[tokio::test]
async fn named_fork_boundaries_reject_invisible_and_noncanonical_turns() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let source_id = ThreadId::default();
    create_paginated_thread(&store, source_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_id,
            items: vec![turn_started("inherited-turn"), user_message("before fork")],
        })
        .await
        .expect("append inherited active turn");

    let history_base = prepare_paginated_fork(&store, source_id, ForkBoundary::Latest)
        .await
        .history_base;
    let child_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        child_id,
        history_base,
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![turn_started("child-turn"), turn_completed("child-turn")],
        })
        .await
        .expect("append child turn after inherited active turn");
    let error = store
        .prepare_fork(PrepareForkParams {
            thread_id: child_id,
            boundary: ForkBoundary::ThroughTurn("inherited-turn".to_string()),
        })
        .await
        .expect_err("cannot fork through an inherited active turn");
    assert!(matches!(
        error,
        crate::ThreadStoreError::InvalidRequest { message }
            if message == "lastTurnId 'inherited-turn' identifies an in-progress turn"
    ));
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_id,
            items: vec![
                user_message("after fork"),
                turn_completed("inherited-turn"),
                turn_started("stale-turn"),
                turn_started("replacement-turn"),
                turn_completed("replacement-turn"),
                completed_item(
                    source_id,
                    "review-turn",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "review-message".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("review-turn"),
            ],
        })
        .await
        .expect("append invisible, stale, and terminal-only turns");

    for (thread_id, boundary, expected_error) in [
        (
            child_id,
            ForkBoundary::ThroughTurn("inherited-turn".to_string()),
            "lastTurnId 'inherited-turn' identifies an in-progress turn",
        ),
        (
            source_id,
            ForkBoundary::ThroughTurn("stale-turn".to_string()),
            "lastTurnId 'stale-turn' identifies an in-progress turn",
        ),
        (
            source_id,
            ForkBoundary::BeforeTurn("review-turn".to_string()),
            "turn review-turn does not have a persisted start boundary",
        ),
    ] {
        let error = store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary,
            })
            .await
            .expect_err("reject an invalid fork boundary");
        assert!(
            matches!(
                &error,
                crate::ThreadStoreError::InvalidRequest { message } if message == expected_error
            ),
            "expected {expected_error:?}, got {error:?}"
        );
    }
}

#[tokio::test]
async fn active_turn_stores_only_its_start_position() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append active turn");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (turn_start_byte_offset, _) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 1);
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turn_position = sqlx::query_as::<_, (Option<i64>, Option<i64>, Option<i64>)>(
        "SELECT rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read active turn position");
    assert_eq!(turn_position, (Some(turn_start_byte_offset), None, None));

    let (_, latest_ordinal) = projection_state(&pool, thread_id).await;
    let prepared = prepare_paginated_fork(&store, thread_id, ForkBoundary::Latest).await;
    let frozen = prepared.frozen_segment.as_ref().expect("immutable prefix");
    let frozen_path = &frozen.reference.rollout_path;
    let (_, frozen_end) = rollout_line_byte_offsets(frozen_path, /*ordinal*/ 1);
    assert_eq!(
        prepared.history_base,
        Some(HistoryPosition {
            thread_id: frozen.reference.rollout_id.expect("immutable rollout ID"),
            end_ordinal_exclusive: u64::try_from(latest_ordinal).expect("latest ordinal"),
            end_byte_offset: u64::try_from(frozen_end).expect("frozen byte offset"),
        })
    );
    assert_ne!(frozen_path, &rollout_path);
    assert_eq!(
        fs::metadata(frozen_path).expect("frozen metadata").len(),
        frozen_end as u64
    );
    assert!(prepared.model_context.iter().any(|item| {
        matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(event), .. } if event.turn_id == "turn-1")
    }));
    // The writer exports the immutable prefix; another store imports it without acquiring
    // mutable ownership. App-server fork handoff uses this protocol for an active source.
    let other_store = projection_store(home.path()).await;
    let export = store
        .reserve_exported_fork(thread_id)
        .await
        .expect("export immutable prefix");
    let import = other_store
        .reserve_imported_fork(thread_id)
        .await
        .expect("import source lease");
    other_store
        .validate_imported_fork(thread_id, frozen)
        .await
        .expect("validate imported snapshot");
    drop(import);
    drop(export);
    let before_first_turn = prepare_paginated_fork(
        &store,
        thread_id,
        ForkBoundary::BeforeTurn("turn-1".to_string()),
    )
    .await;
    assert_eq!(before_first_turn.history_base, None);
    assert_eq!(before_first_turn.source_end_ordinal_exclusive, Some(1));
}

#[tokio::test]
async fn latest_paginated_fork_reuses_latest_model_context() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("first-turn"),
                user_message("first message"),
                turn_completed("first-turn"),
                turn_started("second-turn"),
                user_message("second message"),
                turn_completed("second-turn"),
            ],
        })
        .await
        .expect("append source history");

    let latest = prepare_paginated_fork(&store, thread_id, ForkBoundary::Latest).await;
    assert!(
        Arc::ptr_eq(&latest.model_context, &latest.latest_model_context),
        "a latest-boundary fork should scan its frozen model context only once"
    );
    assert!(contains_user_message(
        latest.model_context.as_slice(),
        "second message"
    ));
    drop(latest);

    let historical = prepare_paginated_fork(
        &store,
        thread_id,
        ForkBoundary::BeforeTurn("second-turn".to_string()),
    )
    .await;
    assert!(
        !Arc::ptr_eq(&historical.model_context, &historical.latest_model_context),
        "a historical boundary must retain its distinct frozen model context"
    );
    assert!(contains_user_message(
        historical.model_context.as_slice(),
        "first message"
    ));
    assert!(!contains_user_message(
        historical.model_context.as_slice(),
        "second message"
    ));
    assert!(contains_user_message(
        historical.latest_model_context.as_slice(),
        "second message"
    ));
}

#[tokio::test]
async fn paginated_fork_without_response_history_reuses_bounded_model_context() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("first-turn"),
                user_message("first message"),
                turn_completed("first-turn"),
                turn_started("second-turn"),
                user_message("second message"),
                turn_completed("second-turn"),
            ],
        })
        .await
        .expect("append source history");

    let latest = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::Latest,
        })
        .await
        .expect("prepare bounded latest fork");
    assert_eq!(latest.source_thread_id, thread_id);
    assert!(latest.interrupt_if_open);
    assert!(
        Arc::ptr_eq(&latest.response_history, &latest.model_context),
        "a fork excluding turns must not materialize full source response history"
    );
    assert!(Arc::ptr_eq(
        &latest.model_context,
        &latest.latest_model_context
    ));
    assert!(contains_user_message(
        latest.model_context.as_slice(),
        "second message"
    ));
    drop(latest);

    let historical = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::BeforeTurn("second-turn".to_string()),
        })
        .await
        .expect("prepare bounded historical fork");
    assert_eq!(historical.source_thread_id, thread_id);
    assert!(!historical.interrupt_if_open);
    assert!(Arc::ptr_eq(
        &historical.response_history,
        &historical.model_context
    ));
    assert!(!Arc::ptr_eq(
        &historical.model_context,
        &historical.latest_model_context
    ));
    assert!(contains_user_message(
        historical.model_context.as_slice(),
        "first message"
    ));
    assert!(!contains_user_message(
        historical.model_context.as_slice(),
        "second message"
    ));
    assert!(contains_user_message(
        historical.latest_model_context.as_slice(),
        "second message"
    ));
}

#[tokio::test]
async fn explicit_fork_preview_uses_first_visible_user_before_compaction() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let item = |turn_id: &str, text: &str| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id,
            turn_id: turn_id.to_string(),
            item: TurnItem::UserMessage(UserMessageItem {
                id: format!("{turn_id}-item"),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: text.to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: None,
            completed_at_ms: 0,
        }))
    };
    let compacted = RolloutItem::Compacted(
        serde_json::from_value(serde_json::json!({
            "message": "summary", "replacement_history": [], "window_number": 1
        }))
        .expect("compaction"),
    );
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("first"),
                user_message("first message"),
                item("first", "first message"),
                turn_completed("first"),
                turn_started("second"),
                user_message("second message"),
                item("second", "second message"),
                turn_completed("second"),
                compacted,
                turn_started("after-compaction"),
            ],
        })
        .await
        .expect("append history");
    store.shutdown_thread(thread_id).await.expect("shutdown");
    let prepared = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::BeforeTurn("after-compaction".to_string()),
        })
        .await
        .expect("prepare fork");
    assert_eq!(
        prepared.preview_before_compaction.as_deref(),
        Some("first message")
    );
    drop(prepared);
    let empty = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::BeforeTurn("first".to_string()),
        })
        .await
        .expect("prepare empty fork");
    assert!(empty.preview_before_compaction.is_none());
}

#[tokio::test]
async fn segmented_paginated_explicit_fork_fails_closed_without_a_recent_checkpoint() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;

    for index in 0..7 {
        let turn_id = format!("turn-{index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id.as_str()),
                    user_message(format!("message {index}").as_str()),
                    turn_completed(turn_id.as_str()),
                ],
            })
            .await
            .expect("append segmented turn");
        if index < 6 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate without a checkpoint");
        }
    }
    store
        .freeze_thread_segment(
            thread_id,
            FreezeRolloutSegmentParams::rotate_checkpoint(certified_test_checkpoint(
                "active checkpoint",
            )),
        )
        .await
        .expect("publish a certified active checkpoint");

    let missing_checkpoint = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::ThroughTurn("turn-3".to_string()),
        })
        .await
        .expect_err("an explicit fork must not replay an uncheckpointed lineage");
    assert!(
        matches!(
            missing_checkpoint,
            ThreadStoreError::InvalidRequest { ref message }
                if message.contains("migrate the history before forking at that boundary")
        ),
        "unexpected error: {missing_checkpoint:?}"
    );

    let ancient_boundary = store
        .prepare_fork_without_response_history(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::ThroughTurn("turn-0".to_string()),
        })
        .await
        .expect_err("an explicit fork must not scan beyond the recent segment window");
    assert!(
        matches!(
            ancient_boundary,
            ThreadStoreError::InvalidRequest { ref message }
                if message.contains("migrate the history before forking at that boundary")
        ),
        "unexpected error: {ancient_boundary:?}"
    );
}

#[tokio::test]
async fn indexed_latest_fork_preserves_authoritative_context_and_projected_parent_turns() {
    for segment_count in [8, 32, 128] {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        let thread_id = ThreadId::default();
        create_paginated_thread(&store, thread_id).await;
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist paginated source metadata");

        let mut source_context = Vec::with_capacity(segment_count);
        let mut immutable_predecessors = Vec::with_capacity(segment_count - 1);
        for index in 0..segment_count {
            let turn_id = format!("turn-{index}");
            let message = format!("source message {index}");
            let user_item = UserMessageItem {
                id: format!("item-{index}"),
                client_id: None,
                content: Vec::new(),
            };
            let RolloutItem::ResponseItem(item) = user_message(message.as_str()) else {
                panic!("source model history must contain canonical response items");
            };
            source_context.push(item);
            store
                .append_items(AppendThreadItemsParams {
                    thread_id,
                    items: vec![
                        turn_started(turn_id.as_str()),
                        user_message(message.as_str()),
                        completed_item(
                            thread_id,
                            turn_id.as_str(),
                            TurnItem::UserMessage(user_item),
                        ),
                        turn_completed(turn_id.as_str()),
                    ],
                })
                .await
                .expect("append projected source turn");
            if index + 1 < segment_count {
                let immutable = store
                    .freeze_thread_segment(
                        thread_id,
                        FreezeRolloutSegmentParams::rotate(Vec::new()),
                    )
                    .await
                    .expect("rotate projected source segment");
                immutable_predecessors.push(immutable.reference.rollout_path);
            }
        }

        let source_context = Arc::new(source_context);
        index_paginated_source_metadata(&store, thread_id).await;
        let pool = store
            .thread_history_db()
            .await
            .expect("open projected history");
        let before_reinstall = projection_state(pool, thread_id).await;
        super::super::thread_history::ensure_projection_integrity_triggers(pool)
            .await
            .expect("retain existing Frodex projection guards");
        assert_eq!(projection_state(pool, thread_id).await, before_reinstall);
        let expected_position = store
            .projected_history_position(thread_id)
            .await
            .expect("read projected source position")
            .expect("projected source position");
        // Shared model context does not certify the raw ancestry of a durable fork.
        let oldest = &immutable_predecessors[0];
        let held = home.path().join("held-predecessor");
        fs::rename(oldest, &held).expect("hide selected predecessor");
        let rejected = store
            .prepare_fork_with_model_context(
                PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::Latest,
                },
                Arc::clone(&source_context),
                expected_position,
            )
            .await
            .expect_err("durable fork must not reference a missing selected predecessor");
        assert!(
            rejected.to_string().contains("missing source rollout"),
            "{rejected}"
        );
        fs::rename(&held, oldest).expect("restore selected predecessor");
        let prepared = store
            .prepare_fork_with_model_context(
                PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::Latest,
                },
                Arc::clone(&source_context),
                expected_position,
            )
            .await
            .expect("prepare indexed latest fork with complete ancestry");

        assert!(matches!(
            prepared.model_context.first(),
            Some(RolloutItem::SessionMeta(_))
        ));
        assert!(Arc::ptr_eq(
            prepared
                .shared_model_response_items
                .as_ref()
                .expect("preserve shared parent model history"),
            &source_context
        ));
        assert_eq!(source_context.len(), segment_count);
        assert!(Arc::ptr_eq(
            &prepared.model_context,
            &prepared.latest_model_context
        ));
        let projected_turns = prepared
            .projected_response_turns
            .as_ref()
            .expect("preserve complete parent-owned projected response turns");
        assert_eq!(projected_turns.len(), segment_count);
        for (index, turn) in projected_turns.iter().enumerate() {
            assert_eq!(turn.turn_id, format!("turn-{index}"));
            assert_eq!(turn.items.len(), 1);
            assert_eq!(turn.items[0].item_id, format!("item-{index}"));
        }
        assert_eq!(
            prepared
                .frozen_segment
                .as_ref()
                .expect("durable fork freezes its source")
                .reference
                .thread_id,
            Some(thread_id)
        );

        let side = store
            .prepare_fork_without_response_history_with_model_context(
                PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::Latest,
                },
                Arc::clone(&source_context),
                expected_position,
            )
            .await
            .expect("prepare side with shared model context");
        assert!(side.projected_response_turns.is_none());
        assert!(Arc::ptr_eq(
            side.shared_model_response_items
                .as_ref()
                .expect("share parent context with side"),
            &source_context
        ));

        let pool = codex_state::open_thread_history_db(
            &codex_state::SqliteConfig::new_for_testing(home.path().abs()),
        )
        .await
        .expect("open projected parent history");
        let parent_rows = sqlx::query_as::<_, (i64, i64)>(
            r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)
            "#,
        )
        .bind(thread_id.to_string())
        .bind(thread_id.to_string())
        .fetch_one(&pool)
        .await
        .expect("read parent-owned projected turns and items");
        let count = i64::try_from(segment_count).expect("segment count");
        assert_eq!(parent_rows, (count, count));
    }
}

#[tokio::test]
async fn indexed_latest_fork_replays_uncompacted_model_context_once() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");

    for index in 0..4 {
        let turn_id = format!("turn-{index}");
        let message = format!("uncompacted message {index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id.as_str()),
                    user_message(message.as_str()),
                    completed_item(
                        thread_id,
                        turn_id.as_str(),
                        TurnItem::UserMessage(UserMessageItem {
                            id: format!("item-{index}"),
                            client_id: None,
                            content: Vec::new(),
                        }),
                    ),
                    turn_completed(turn_id.as_str()),
                ],
            })
            .await
            .expect("append uncompacted source turn");
        if index < 3 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate uncompacted source segment");
        }
    }
    index_paginated_source_metadata(&store, thread_id).await;

    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::Latest,
        })
        .await
        .expect("prepare complete uncompacted source history");

    assert!(prepared.shared_model_response_items.is_none());
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "uncompacted message 0"
    ));
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "uncompacted message 3"
    ));
    assert!(prepared.projected_response_turns.is_none());
    assert!(prepared.copied_history.is_none());
}

#[tokio::test]
async fn indexed_latest_fork_rejects_stale_authoritative_model_snapshot() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("first-turn"),
                user_message("first source message"),
                turn_completed("first-turn"),
            ],
        })
        .await
        .expect("append first source turn");
    index_paginated_source_metadata(&store, thread_id).await;
    let stale_position = store
        .projected_history_position(thread_id)
        .await
        .expect("read projected source position")
        .expect("projected source position");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("later-turn"),
                user_message("later source message"),
                turn_completed("later-turn"),
            ],
        })
        .await
        .expect("advance source after model snapshot");

    let stale_context = Arc::new(vec![match user_message("first source message") {
        RolloutItem::ResponseItem(item) => item,
        _ => panic!("expected canonical source response item"),
    }]);
    let prepared = store
        .prepare_fork_with_model_context(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            stale_context,
            stale_position,
        )
        .await
        .expect("reload exact context after stale snapshot");

    assert!(prepared.shared_model_response_items.is_none());
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "later source message"
    ));
}

#[tokio::test]
async fn indexed_latest_fork_rebuilds_history_when_projection_disappears_before_persist() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");
    let mut source_context = Vec::new();
    for index in 0..3 {
        let turn_id = format!("turn-{index}");
        let message = format!("projected message {index}");
        let RolloutItem::ResponseItem(response) = user_message(message.as_str()) else {
            panic!("expected canonical source response");
        };
        source_context.push(response);
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id.as_str()),
                    user_message(message.as_str()),
                    completed_item(
                        thread_id,
                        turn_id.as_str(),
                        TurnItem::UserMessage(UserMessageItem {
                            id: format!("item-{index}"),
                            client_id: None,
                            content: Vec::new(),
                        }),
                    ),
                    turn_completed(turn_id.as_str()),
                ],
            })
            .await
            .expect("append projected source turn");
        if index < 2 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projected source segment");
        }
    }
    index_paginated_source_metadata(&store, thread_id).await;
    let expected_position = store
        .projected_history_position(thread_id)
        .await
        .expect("read projected source position")
        .expect("projected source position");
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open projected thread history");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(expected_position.thread_id.to_string())
            .execute(&pool)
            .await
            .expect("remove complete projected source history");
    }

    let prepared = store
        .prepare_fork_with_model_context(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            Arc::new(source_context),
            expected_position,
        )
        .await
        .expect("reload complete canonical ancestry after projection disappears");

    assert!(prepared.shared_model_response_items.is_none());
    assert!(prepared.projected_response_turns.is_none());
    assert!(contains_user_message(
        prepared.response_history.as_slice(),
        "projected message 0"
    ));
    assert!(contains_user_message(
        prepared.response_history.as_slice(),
        "projected message 2"
    ));
}

#[tokio::test]
async fn ephemeral_latest_side_uses_certified_active_context_without_freezing_source() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");

    let mut immutable_predecessors = Vec::new();
    for index in 0..8 {
        let turn_id = format!("turn-{index}");
        let message = format!("bounded side message {index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id.as_str()),
                    user_message(message.as_str()),
                    completed_item(
                        thread_id,
                        turn_id.as_str(),
                        TurnItem::UserMessage(UserMessageItem {
                            id: format!("item-{index}"),
                            client_id: None,
                            content: Vec::new(),
                        }),
                    ),
                    turn_completed(turn_id.as_str()),
                ],
            })
            .await
            .expect("append source turn");
        immutable_predecessors.push(
            store
                .freeze_thread_segment(
                    thread_id,
                    FreezeRolloutSegmentParams::rotate_checkpoint(certified_test_checkpoint(
                        format!("checkpoint {index}").as_str(),
                    )),
                )
                .await
                .expect("rotate source segment")
                .reference
                .rollout_path,
        );
    }
    index_paginated_source_metadata(&store, thread_id).await;
    let projected = store
        .projected_history_position(thread_id)
        .await
        .expect("read projected position")
        .expect("projected position");
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open projected thread history");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(projected.thread_id.to_string())
            .execute(&pool)
            .await
            .expect("remove projected source history");
    }
    for predecessor in immutable_predecessors
        .iter()
        .take(immutable_predecessors.len().saturating_sub(1))
    {
        fs::remove_file(predecessor).expect("remove obsolete immutable predecessor");
    }

    let prepared = store
        .prepare_fork_without_response_history_for_rollout(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            projected.thread_id,
            /*ephemeral_context_only*/ true,
        )
        .await
        .expect("prepare bounded side without projection or old predecessors");

    assert!(prepared.projected_response_turns.is_none());
    assert!(prepared.model_context.iter().any(|item| {
        matches!(
            item,
            RolloutItem::Compacted(compacted) if compacted.message == "checkpoint 7"
        )
    }));
    assert!(
        prepared.frozen_segment.is_none(),
        "an ephemeral side must not snapshot or copy the source rollout"
    );
}

async fn certified_supervisor_source(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> (codex_protocol::RolloutId, Vec<std::path::PathBuf>) {
    create_paginated_thread(store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist source metadata");
    let mut predecessors = Vec::new();
    for index in 0..8 {
        let turn = format!("turn-{index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(&turn),
                    user_message(&format!("ancestor message {index}")),
                    turn_completed(&turn),
                ],
            })
            .await
            .expect("append ancestor turn");
        predecessors.push(
            store
                .freeze_thread_segment(
                    thread_id,
                    FreezeRolloutSegmentParams::rotate_checkpoint(certified_test_checkpoint(
                        &format!("checkpoint {index}"),
                    )),
                )
                .await
                .expect("rotate certified source")
                .reference
                .rollout_path,
        );
    }
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("current-turn"),
                user_message("current message"),
            ],
        })
        .await
        .expect("append open current turn");
    index_paginated_source_metadata(store, thread_id).await;
    let path = store
        .live_rollout_path(thread_id)
        .await
        .expect("active source path");
    (
        codex_rollout::rollout_id_from_path(&path).expect("active source rollout ID"),
        predecessors,
    )
}

#[cfg(target_os = "linux")]
/// Counts opens of selected rollout files without instrumenting the production readers.
struct RolloutOpenWatch(std::fs::File);

#[cfg(target_os = "linux")]
impl RolloutOpenWatch {
    fn new(paths: &[std::path::PathBuf]) -> Self {
        use std::os::fd::AsRawFd;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        // The descriptor is immediately owned by File and closed on drop.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(
            fd >= 0,
            "create inotify descriptor: {}",
            std::io::Error::last_os_error()
        );
        // inotify_init1 returned a new owned descriptor.
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        for path in paths {
            let path = std::ffi::CString::new(path.as_os_str().as_bytes()).expect("rollout path");
            // The C string is NUL-terminated and lives through the call.
            let watch =
                unsafe { libc::inotify_add_watch(file.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) };
            assert!(
                watch >= 0,
                "watch rollout opens: {}",
                std::io::Error::last_os_error()
            );
        }
        Self(file)
    }

    fn open_events(&mut self) -> usize {
        use std::io::Read;
        let mut buffer = [0_u8; 4096];
        let mut count = 0;
        loop {
            match self.0.read(&mut buffer) {
                Ok(0) => break,
                Ok(bytes) => {
                    let event_size = std::mem::size_of::<libc::inotify_event>();
                    assert_eq!(bytes % event_size, 0, "file-watch events have no names");
                    count += bytes / event_size;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("read rollout open events: {error}"),
            }
        }
        count
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn ephemeral_supervisor_context_does_not_open_older_predecessors() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::new();
    let (rollout_id, predecessors) = certified_supervisor_source(&store, thread_id).await;
    let latest = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("warm source-backed latest-turn read");
    assert_eq!(latest.turns[0].turn_id, "current-turn");
    let mut watch = RolloutOpenWatch::new(&predecessors[..predecessors.len() - 1]);

    let prepared = store
        .prepare_ephemeral_model_context_for_rollout(thread_id, rollout_id)
        .await
        .expect("prepare supervisor model context");
    assert_eq!(
        watch.open_events(),
        0,
        "certified context must not open older predecessors"
    );
    assert!(prepared.frozen_segment.is_none());
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "current message"
    ));
    assert!(prepared.model_context.iter().any(|item| {
        matches!(item, RolloutItem::Compacted(checkpoint) if checkpoint.message == "checkpoint 7")
    }));
    drop(prepared);

    let ordinary = store
        .prepare_fork_without_response_history_for_rollout(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            rollout_id,
            /*ephemeral_context_only*/ true,
        )
        .await
        .expect("prepare ordinary ephemeral fork");
    assert_eq!(
        watch.open_events(),
        0,
        "ephemeral fork must reuse the source-backed latest turn"
    );
    assert!(ordinary.response_history.iter().any(|item| {
        matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(start), .. } if start.turn_id == "current-turn")
    }), "ordinary forks retain the in-progress-turn seed");
    drop(ordinary);

    let durable = store
        .prepare_fork_without_response_history_for_rollout(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            rollout_id,
            /*ephemeral_context_only*/ false,
        )
        .await
        .expect("prepare durable fork");
    assert_eq!(
        watch.open_events(),
        0,
        "durable fork must reuse the source-backed latest turn"
    );
    assert!(durable.frozen_segment.is_some());
    assert!(durable.response_history.iter().any(|item| {
        matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(start), .. } if start.turn_id == "current-turn")
    }));
    drop(durable);

    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("check complete projection")
    );
    assert_eq!(
        watch.open_events(),
        0,
        "a loaded projection check must reuse its current certificate"
    );

    // A valid certificate now avoids the walk even with a live writer.
    // Remove only the proof to exercise the watch against a real full walk.
    let removed = sqlx::query("DELETE FROM frodex_history_lineage_proofs WHERE root_id = ?")
        .bind(thread_id.to_string())
        .execute(store.thread_history_db().await.expect("history database"))
        .await
        .expect("invalidate the test certificate");
    assert_eq!(removed.rows_affected(), 1);
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("check projection without a certificate")
    );
    assert!(
        watch.open_events() > 0,
        "uncertified projection check must open older predecessors"
    );
}

#[tokio::test]
async fn latest_context_snapshots_release_writer_and_retain_lifecycle_reservation() {
    for mode in ["helper", "ephemeral", "durable"] {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        let thread_id = ThreadId::new();
        let (rollout_id, _) = certified_supervisor_source(&store, thread_id).await;
        store
            .list_turns(ListTurnsParams {
                thread_id,
                include_archived: false,
                cursor: None,
                page_size: 1,
                sort_direction: SortDirection::Desc,
                items_view: StoredTurnItemsView::NotLoaded,
            })
            .await
            .expect("warm source-backed latest turn");
        let pause = inject_certified_context_pause(thread_id);
        let preparation_store = store.clone();
        let preparation = tokio::spawn(async move {
            if mode == "helper" {
                preparation_store
                    .prepare_ephemeral_model_context_for_rollout(thread_id, rollout_id)
                    .await
            } else {
                preparation_store
                    .prepare_fork_without_response_history_for_rollout(
                        PrepareForkParams {
                            thread_id,
                            boundary: ForkBoundary::Latest,
                        },
                        rollout_id,
                        mode == "ephemeral",
                    )
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .expect("preparation reaches the reserved snapshot");
        let mut append = Box::pin(store.append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![user_message("after snapshot")],
        }));
        tokio::select! {
            biased;
            result = &mut append => panic!("writer passed the snapshot reservation: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        let mut resume = Box::pin(store.load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        }));
        tokio::select! {
            biased;
            result = &mut resume => panic!("resume passed the snapshot reservation: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        pause.release.notify_one();
        let prepared = preparation
            .await
            .expect("join preparation")
            .expect("capture snapshot");
        tokio::time::timeout(Duration::from_secs(10), append)
            .await
            .expect("writer must resume after snapshot capture")
            .expect("append after snapshot");
        tokio::time::timeout(Duration::from_secs(10), resume)
            .await
            .expect("resume must not wait for the prepared child")
            .expect("resume source after snapshot");
        assert!(!contains_user_message(
            prepared.model_context.as_slice(),
            "after snapshot"
        ));

        let mut delete = Box::pin(store.delete_thread(DeleteThreadParams { thread_id }));
        tokio::select! {
            biased;
            result = &mut delete => panic!("source deletion outlived no reservation: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        drop(prepared);
        delete
            .await
            .expect("delete after releasing the prepared snapshot");
    }
}

#[tokio::test]
async fn latest_context_forks_preserve_turn_started_before_checkpoint_and_child_boundary() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::new();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist source");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("ancestor-turn"),
                user_message("ancestor"),
                turn_completed("ancestor-turn"),
                turn_started_with_root("open-turn", "root-turn"),
                user_message("open message"),
            ],
        })
        .await
        .expect("append inherited and open turns");
    store
        .freeze_thread_segment(
            thread_id,
            FreezeRolloutSegmentParams::rotate_checkpoint(certified_test_checkpoint(
                "open checkpoint",
            )),
        )
        .await
        .expect("rotate after open turn started");
    index_paginated_source_metadata(&store, thread_id).await;
    let path = store
        .live_rollout_path(thread_id)
        .await
        .expect("active path");
    let rollout_id = codex_rollout::rollout_id_from_path(&path).expect("active rollout ID");
    let mut frozen_base = None;
    for ephemeral in [true, false] {
        let prepared = store
            .prepare_fork_without_response_history_for_rollout(
                PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::Latest,
                },
                rollout_id,
                ephemeral,
            )
            .await
            .expect("prepare latest context fork");
        assert!(prepared.response_history.iter().any(|item| matches!(item,
            RolloutItem::EventMsg { event: EventMsg::TurnStarted(event), .. }
                if event.turn_id == "open-turn" && event.root_turn_id.as_deref() == Some("root-turn")
        )), "fork must seed the open turn even when its start precedes the checkpoint");
        if !ephemeral {
            frozen_base = prepared
                .frozen_segment
                .as_ref()
                .and_then(|frozen| frozen.history_base);
        }
    }
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_completed("open-turn"),
                turn_started("later-turn"),
                user_message("later"),
            ],
        })
        .await
        .expect("append after durable fork snapshot");
    let child_id = ThreadId::new();
    create_paginated_subagent_thread(&store, child_id, frozen_base, None, RolloutImageMode::Inline).await;
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child");
    index_paginated_source_metadata(&store, child_id).await;
    let child = store
        .list_turns(ListTurnsParams {
            thread_id: child_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("read inherited child turns");
    let ids = child
        .turns
        .iter()
        .map(|turn| turn.turn_id.as_str())
        .collect::<Vec<_>>();
    assert!(ids.contains(&"ancestor-turn"));
    assert!(ids.contains(&"open-turn"));
    assert!(
        !ids.contains(&"later-turn"),
        "parent appends after the snapshot must not leak into the child"
    );
}

#[tokio::test]
async fn latest_context_snapshot_rejects_replaced_or_deleted_active_source() {
    for mode in ["helper", "ephemeral", "durable"] {
        for replace in [true, false] {
            let home = TempDir::new().expect("temp dir");
            let store = projection_store(home.path()).await;
            let thread_id = ThreadId::new();
            let (rollout_id, _) = certified_supervisor_source(&store, thread_id).await;
            let path = store
                .live_rollout_path(thread_id)
                .await
                .expect("active source path");
            let pause = inject_certified_context_pause(thread_id);
            let preparation_store = store.clone();
            let preparation = tokio::spawn(async move {
                if mode == "helper" {
                    preparation_store
                        .prepare_ephemeral_model_context_for_rollout(thread_id, rollout_id)
                        .await
                } else {
                    preparation_store
                        .prepare_fork_without_response_history_for_rollout(
                            PrepareForkParams {
                                thread_id,
                                boundary: ForkBoundary::Latest,
                            },
                            rollout_id,
                            mode == "ephemeral",
                        )
                        .await
                }
            });
            tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
                .await
                .expect("preparation reaches the reserved snapshot");
            if replace {
                let replacement = path.with_extension("replacement");
                fs::copy(&path, &replacement).expect("copy same-size replacement");
                fs::rename(replacement, &path).expect("replace selected source");
            } else {
                fs::remove_file(&path).expect("delete selected source");
            }
            pause.release.notify_one();
            let result = preparation.await.expect("join preparation");
            assert!(
                result.is_err(),
                "changed source must not produce a snapshot"
            );
        }
    }
}

fn certified_test_checkpoint(message: &str) -> CertifiedSegmentStateCheckpoint {
    let window_id = codex_protocol::ContextWindowId::new_uuid_v7();
    let cwd: AbsolutePathBuf =
        serde_json::from_value(serde_json::json!("/tmp")).expect("absolute test cwd");
    CertifiedSegmentStateCheckpoint::new(
        CompactedItem {
            message: message.to_string(),
            replacement_history: Some(vec![
                ResponseItem::Message {
                    id: None,
                    role: "developer".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "bounded checkpoint history".to_string(),
                    }],
                    phase: None,
                    status: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            ]),
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: Some(1),
            first_window_id: Some(window_id.clone()),
            previous_window_id: None,
            window_id: Some(window_id),
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        },
        Some(SegmentPreviousTurnSettings {
            model: "test-model".to_string(),
            cyber_access_program: None,
            comp_hash: None,
            realtime_active: None,
        }),
        /*world_state*/ None,
        /*reference_context*/ None,
        ThreadSettingsAppliedEvent {
            thread_id: None,
            thread_settings: ThreadSettingsSnapshot {
                spawn_environment_ids: None,
                spawn_service_tier_override: None,
                model: "test-model".to_string(),
                model_provider_id: "test-provider".to_string(),
                service_tier: None,
                approval_policy: AskForApproval::Never,
                approvals_reviewer: ApprovalsReviewer::User,
                requested_approvals_reviewer: None,
                permission_profile: PermissionProfile::workspace_write(),
                active_permission_profile: None,
                cwd: cwd.clone(),
                runtime_workspace_roots: Some(Vec::new()),
                environments: Some(TurnEnvironmentSelections::new(cwd, Vec::new()).into()),
                workspace_roots: Some(Vec::new()),
                profile_workspace_roots: Some(Vec::new()),
                windows_sandbox_level: Some(WindowsSandboxLevel::Disabled),
                disabled_plugin_ids: Vec::new(),
                guardian_retention: None,
                reasoning_effort: None,
                reasoning_summary: None,
                personality: None,
                collaboration_mode: CollaborationMode {
                    mode: ModeKind::Default,
                    settings: Settings {
                        model: "test-model".to_string(),
                        reasoning_effort: None,
                        developer_instructions: None,
                    },
                },
            },
        },
        TokenCountEvent {
            info: None,
            rate_limits: None,
        },
    )
    .expect("valid certified checkpoint")
}

#[tokio::test]
async fn indexed_latest_fork_preserves_same_thread_nested_user_cutoff() {
    check_nested_user_cutoff(/*filter_text*/ None).await;
}

#[tokio::test]
async fn filtered_native_fork_copy_is_self_contained_without_reintroducing_ancestors() {
    check_nested_user_cutoff(Some("filtered inherited developer message")).await;
}

async fn check_nested_user_cutoff(filter_text: Option<&str>) {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");
    let mut predecessor_reference = None;
    if let Some(text) = filter_text {
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![RolloutItem::ResponseItem(
                    ResponseItem::Message {
                        id: None,
                        role: "developer".to_string(),
                        content: vec![ContentItem::InputText {
                            text: text.to_string(),
                        }],
                        phase: None,
                        status: None,
                        encrypted_content: None,
                        internal_chat_message_metadata_passthrough: None,
                    }
                    .into(),
                )],
            })
            .await
            .expect("append filtered predecessor message");
    }
    for index in 0..3 {
        let turn_id = format!("turn-{index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id.as_str()),
                    user_message(format!("cutoff message {index}").as_str()),
                    completed_item(
                        thread_id,
                        turn_id.as_str(),
                        TurnItem::UserMessage(UserMessageItem {
                            id: format!("cutoff-item-{index}"),
                            client_id: None,
                            content: Vec::new(),
                        }),
                    ),
                    turn_completed(turn_id.as_str()),
                ],
            })
            .await
            .expect("append projected source turn");
        if index < 2 {
            let frozen = store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projected source segment");
            if predecessor_reference.is_none() {
                predecessor_reference = Some((
                    frozen.reference,
                    frozen
                        .next_rollout_ordinal
                        .expect("sealed predecessor ordinal boundary"),
                ));
            }
        }
    }
    index_paginated_source_metadata(&store, thread_id).await;
    let active_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read active rollout path");
    let source = fs::read_to_string(active_path.as_path()).expect("read canonical source rollout");
    let mut lines = source
        .lines()
        .map(codex_rollout::parse_rollout_line)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse canonical source rollout");
    match &mut lines[0].item {
        RolloutItem::SessionMeta(session_meta) => session_meta
            .meta
            .history_base
            .take()
            .expect("native same-thread history base"),
        _ => panic!("expected leading session metadata"),
    };
    let (mut predecessor_reference, predecessor_end_ordinal) =
        predecessor_reference.expect("sealed predecessor reference");
    predecessor_reference.nth_user_message = Some(1);
    predecessor_reference.compacted_replacement_history_filter_texts =
        filter_text.map(|text| vec![text.to_string()]);
    lines[0].ordinal = Some(predecessor_end_ordinal);
    for (offset, line) in lines[1..].iter_mut().enumerate() {
        let offset = u64::try_from(offset).expect("compatibility ordinal offset");
        line.ordinal = Some(
            predecessor_end_ordinal
                .checked_add(offset)
                .and_then(|ordinal| ordinal.checked_add(2))
                .expect("compatibility ordinal overflow"),
        );
    }
    lines.insert(
        1,
        RolloutLine {
            timestamp: lines[0].timestamp.clone(),
            ordinal: Some(
                predecessor_end_ordinal
                    .checked_add(1)
                    .expect("compatibility reference ordinal overflow"),
            ),
            item: RolloutItem::RolloutReference(predecessor_reference),
        },
    );
    let encoded = lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .expect("encode source rollout with inherited user cutoff")
        .join("\n")
        + "\n";
    fs::write(active_path.as_path(), encoded.as_bytes())
        .expect("replace source rollout with inherited user cutoff");
    if filter_text.is_none() {
        // This fixture deliberately replaces and renumbers the active segment.
        // A rebuild must not infer that an ahead checkpoint is safe to discard.
        assert!(matches!(
            store.rebuild_history_projection(thread_id).await,
            Err(crate::ThreadStoreError::Conflict { .. })
        ));
    }
    // Neither filtered nor unfiltered ancestry may freeze this renumbered
    // fixture until we retire the projection of the deliberately replaced bytes.
    assert!(matches!(
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
            .await,
        Err(crate::ThreadStoreError::Conflict { .. })
    ));
    let rollout_id = codex_rollout::rollout_id_from_path(&active_path).expect("active rollout ID");
    crate::local::thread_history::delete_thread(&store, rollout_id)
        .await
        .expect("retire the replaced fixture's projection");
    assert_eq!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild filtered compatibility projection"),
        filter_text.is_none(),
        "filtered ancestry uses the compatibility reader rather than a SQLite projection"
    );

    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::Latest,
        })
        .await
        .expect("honor inherited same-thread user cutoff");

    assert!(prepared.projected_response_turns.is_none());
    assert!(!contains_user_message(
        prepared.response_history.as_slice(),
        "cutoff message 1"
    ));
    assert!(contains_user_message(
        prepared.response_history.as_slice(),
        "cutoff message 2"
    ));
    if let Some(filter_text) = filter_text {
        let frozen_position = prepared
            .frozen_segment
            .as_ref()
            .expect("filtered source freezes its selected prefix")
            .history_base
            .expect("native frozen source position");
        drop(prepared);
        let child_id = ThreadId::new();
        create_paginated_subagent_thread(
            &store,
            child_id,
            Some(frozen_position),
            /*subagent_history_start_ordinal*/ None,
            RolloutImageMode::Inline,
        )
        .await;
        store
            .append_items(AppendThreadItemsParams {
                thread_id: child_id,
                items: vec![
                    turn_started("child-turn"),
                    user_message("native child suffix"),
                    turn_completed("child-turn"),
                ],
            })
            .await
            .expect("append native child suffix");
        store
            .persist_thread(child_id, PersistContext::Standard)
            .await
            .expect("persist native child");
        index_paginated_source_metadata(&store, child_id).await;
        let prepared = store
            .prepare_fork(PrepareForkParams {
                thread_id: child_id,
                boundary: ForkBoundary::Latest,
            })
            .await
            .expect("prepare native descendant of filtered source");
        assert!(
            prepared.history_base.is_some(),
            "source boundary stays authenticated"
        );
        assert!(
            prepared.frozen_segment.is_some(),
            "source reservation stays frozen"
        );
        let copied = prepared
            .copied_history
            .as_ref()
            .expect("filtered ancestry requires a complete copy");
        assert!(
            matches!(copied.first(), Some(RolloutItem::SessionMeta(meta)) if meta.meta.history_base.is_none())
        );
        assert!(
            !copied
                .iter()
                .any(|item| matches!(item, RolloutItem::RolloutReference(_)))
        );
        assert!(
            !serde_json::to_string(copied.as_ref())
                .unwrap()
                .contains(filter_text)
        );
        for text in [
            "cutoff message 0",
            "cutoff message 2",
            "native child suffix",
        ] {
            assert_eq!(copied.iter().filter(|item| matches!(item,
                RolloutItem::ResponseItem(envelope) if matches!(&envelope.item,
                    ResponseItem::Message { role, content, .. } if role == "user"
                        && content == &vec![ContentItem::InputText { text: text.to_string() }])
            )).count(), 1, "retained message appears once: {text}");
        }
        assert!(!contains_user_message(
            copied.as_slice(),
            "cutoff message 1"
        ));
    }
}

#[tokio::test]
async fn explicit_fork_rejects_missing_or_replaced_checkpoint_source() {
    for replace in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        let thread_id = ThreadId::new();
        let (rollout_id, predecessors) = certified_supervisor_source(&store, thread_id).await;
        let path = store
            .live_rollout_path(thread_id)
            .await
            .expect("active source");
        let before = codex_rollout::read_session_meta_line(&path)
            .await
            .expect("read active metadata")
            .meta
            .history_base
            .expect("history base");
        let predecessor = predecessors.last().expect("immediate predecessor");
        if replace {
            let mut bytes = fs::read(predecessor).expect("read predecessor");
            bytes[0] = b'!';
            let replacement = predecessor.with_extension("replacement");
            fs::write(&replacement, bytes).expect("write replacement");
            fs::rename(replacement, predecessor).expect("replace predecessor");
        } else {
            fs::remove_file(predecessor).expect("remove predecessor");
        }
        let result = store
            .prepare_fork_without_response_history_for_rollout(
                PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::BeforeTurn("current-turn".to_string()),
                },
                rollout_id,
                false,
            )
            .await;
        assert!(
            result.is_err(),
            "missing or changed predecessor must not produce a fork"
        );
        let after = codex_rollout::read_session_meta_line(&path)
            .await
            .expect("read unchanged active metadata")
            .meta
            .history_base
            .expect("history base");
        assert_eq!(after.end_ordinal_exclusive, before.end_ordinal_exclusive);
        assert_eq!(after.end_byte_offset, before.end_byte_offset);
    }
}

#[tokio::test]
async fn explicit_fork_rejects_concurrent_replaced_inherited_source() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let ancestor = ThreadId::new();
    create_paginated_thread(&store, ancestor).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: ancestor,
            items: vec![
                turn_started("ancestor-turn"),
                user_message("ancestor message"),
                turn_completed("ancestor-turn"),
            ],
        })
        .await
        .expect("append ancestor");
    let snapshot = prepare_paginated_fork(&store, ancestor, ForkBoundary::Latest).await;
    let base = snapshot.history_base.expect("ancestor boundary");
    let predecessor = snapshot
        .frozen_segment
        .as_ref()
        .expect("frozen source")
        .reference
        .rollout_path
        .clone();
    drop(snapshot);
    let source = ThreadId::new();
    create_paginated_subagent_thread(&store, source, Some(base), None, RolloutImageMode::Inline).await;
    store
        .persist_thread(source, PersistContext::Standard)
        .await
        .expect("persist source");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![
                turn_started("source-turn"),
                user_message("source message"),
                turn_completed("source-turn"),
            ],
        })
        .await
        .expect("append source");
    let source_path = store.live_rollout_path(source).await.expect("source path");
    let pause = inject_lineage_persistence_pause(source);
    let fork_store = store.clone();
    let task = tokio::spawn(async move {
        fork_store
            .prepare_fork(PrepareForkParams {
                thread_id: source,
                boundary: ForkBoundary::BeforeTurn("source-turn".to_string()),
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("lineage resolved");
    let mut bytes = fs::read(&predecessor).expect("read predecessor");
    bytes[0] = b'!';
    let replacement = predecessor.with_extension("replacement");
    fs::write(&replacement, bytes).expect("write replacement");
    fs::rename(replacement, predecessor).expect("replace predecessor after lineage resolution");
    pause.release.notify_one();
    assert!(
        task.await.expect("join preparation").is_err(),
        "changed predecessor must not produce a fork"
    );
    let after = codex_rollout::read_session_meta_line(&source_path)
        .await
        .expect("source metadata")
        .meta
        .history_base
        .expect("source boundary");
    assert_eq!(after.end_ordinal_exclusive, base.end_ordinal_exclusive);
    assert_eq!(after.end_byte_offset, base.end_byte_offset);
}

#[tokio::test]
async fn explicit_fork_uses_latest_visible_duplicate_from_mixed_owners() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let ancestor = ThreadId::new();
    create_paginated_thread(&store, ancestor).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: ancestor,
            items: vec![
                turn_started("shared"),
                user_message("ancestor message"),
                turn_completed("shared"),
            ],
        })
        .await
        .expect("append ancestor");
    let snapshot = prepare_paginated_fork(&store, ancestor, ForkBoundary::Latest).await;
    let base = snapshot.history_base.expect("ancestor boundary");
    drop(snapshot);
    let source = ThreadId::new();
    create_paginated_subagent_thread(&store, source, Some(base), None, RolloutImageMode::Inline).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source,
            items: vec![
                turn_started("shared"),
                user_message("newer owner message"),
                turn_completed("shared"),
                turn_started("later"),
                user_message("excluded later message"),
                turn_completed("later"),
            ],
        })
        .await
        .expect("append source");
    let fork = store
        .prepare_fork(PrepareForkParams {
            thread_id: source,
            boundary: ForkBoundary::ThroughTurn("shared".to_string()),
        })
        .await
        .expect("prepare fork");
    assert!(contains_user_message(
        &fork.model_context,
        "newer owner message"
    ));
    assert!(!contains_user_message(
        &fork.model_context,
        "excluded later message"
    ));
    let boundary = fork.history_base.expect("selected boundary");
    assert_ne!(boundary.thread_id, base.thread_id);
    assert!(boundary.end_ordinal_exclusive > base.end_ordinal_exclusive);
}

#[tokio::test]
async fn indexed_latest_fork_rejects_missing_immediate_immutable_predecessor() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("first-turn"),
                user_message("first message"),
                turn_completed("first-turn"),
            ],
        })
        .await
        .expect("append first source segment");
    let predecessor = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotate immutable predecessor");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("latest-turn"),
                user_message("latest message"),
                turn_completed("latest-turn"),
            ],
        })
        .await
        .expect("append latest source segment");
    let expected_position = store
        .projected_history_position(thread_id)
        .await
        .expect("read projected source position")
        .expect("projected source position");
    fs::remove_file(predecessor.reference.rollout_path)
        .expect("remove immediate immutable predecessor");

    let error = store
        .prepare_fork_with_model_context(
            PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            },
            Arc::new(Vec::new()),
            expected_position,
        )
        .await
        .expect_err("missing immediate immutable predecessor must not create a child reference");
    assert!(matches!(
        error,
        crate::ThreadStoreError::Internal { .. } | crate::ThreadStoreError::InvalidRequest { .. }
    ));
}

#[tokio::test]
async fn paginated_fork_persists_empty_source() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    assert!(!rollout_path.exists());

    let prepared = prepare_paginated_fork(&store, thread_id, ForkBoundary::Latest).await;

    assert!(rollout_path.exists());
    assert_eq!(prepared.history_base, None);
    assert!(matches!(
        prepared.model_context.as_slice(),
        [RolloutItem::SessionMeta(meta)] if meta.meta.id == thread_id
    ));
}

#[tokio::test]
async fn paginated_fork_reads_compressed_shared_lineage_without_materializing()
-> Result<(), Box<dyn std::error::Error>> {
    let home = TempDir::new()?;
    let store = projection_store(home.path()).await;
    let ancestor_thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        ancestor_thread_id,
        /*history_base*/ None,
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::BlobReferences,
    )
    .await;
    store
        .persist_thread(ancestor_thread_id, PersistContext::Standard)
        .await?;
    let image_url = format!("data:image/png;base64,{}", "abcd".repeat(2048));
    let input = UserInput::Image {
        image: ImageReference::Inline {
            image_url: image_url.clone().into(),
        },
        detail: None,
    };
    let expected_content = serde_json::json!([
        {"type": "input_text", "text": "inherited ancestor message"},
        {"type": "input_image", "image_url": image_url},
    ]);
    let message: ResponseItem = serde_json::from_value(serde_json::json!({
        "type": "message", "role": "user", "content": expected_content,
    }))?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: ancestor_thread_id,
            items: vec![
                turn_started("ancestor-turn"),
                RolloutItem::ResponseItem(message.into()),
                completed_item(
                    ancestor_thread_id,
                    "ancestor-turn",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: vec![input.clone()],
                    }),
                ),
                turn_completed("ancestor-turn"),
            ],
        })
        .await?;
    let ancestor_path = store.live_rollout_path(ancestor_thread_id).await?;
    let original_end = store
        .projected_history_position(ancestor_thread_id)
        .await?
        .expect("original ancestor prefix");
    let ancestor_prepared =
        prepare_paginated_fork(&store, ancestor_thread_id, ForkBoundary::Latest).await;
    let ancestor_base = ancestor_prepared.history_base.expect("ancestor prefix");
    let inherited_path = ancestor_prepared
        .frozen_segment
        .as_ref()
        .expect("immutable ancestor")
        .reference
        .rollout_path
        .clone();
    drop(ancestor_prepared);
    assert!(!fs::read_to_string(&ancestor_path)?.contains(&image_url));
    let summary = store
        .list_turns(ListTurnsParams {
            thread_id: ancestor_thread_id,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await?;
    assert_eq!(
        summary.turns[0].items[0].payload,
        ThreadItemPayload::UserMessage {
            id: "user-1".to_string(),
            client_id: None,
            content: vec![input.into()],
        }
    );

    store.shutdown_thread(ancestor_thread_id).await?;
    // Readers restore existing images even after new writes are disabled.
    let store = projection_store(home.path()).await;
    let original = store
        .read_original_history(
            ancestor_thread_id,
            crate::OriginalHistoryRequest::Range {
                start: HistoryPosition {
                    thread_id: ancestor_thread_id,
                    end_byte_offset: 0,
                    end_ordinal_exclusive: 0,
                },
                end: original_end,
            },
        )
        .await?;
    assert_eq!(
        serde_json::to_value(&original.items[2].item)?["payload"]["content"],
        expected_content
    );

    // A standalone source still becomes plain before its first shared reference, so the default
    // mode does not introduce compressed lineages that older readers cannot follow.
    compress_rollout(ancestor_path.as_path());
    let compressed_ancestor_prepared =
        prepare_paginated_fork(&store, ancestor_thread_id, ForkBoundary::Latest).await;
    let compressed_ancestor_base = compressed_ancestor_prepared
        .history_base
        .expect("materialized ancestor prefix");
    // Frodex freezes a new immutable segment instead of referencing the live source itself.
    assert_eq!(
        compressed_ancestor_base.end_ordinal_exclusive,
        ancestor_base.end_ordinal_exclusive
    );
    assert!(contains_user_message(
        &compressed_ancestor_prepared.model_context,
        "inherited ancestor message"
    ));
    drop(compressed_ancestor_prepared);
    assert!(ancestor_path.exists());

    let source_thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        source_thread_id,
        Some(ancestor_base),
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![
                turn_started("source-turn"),
                user_message("inherited source message"),
                turn_completed("source-turn"),
            ],
        })
        .await?;
    let source_path = store.live_rollout_path(source_thread_id).await?;
    store.shutdown_thread(source_thread_id).await?;
    let ancestor_compressed_path = inherited_path.with_extension("jsonl.zst");
    let source_compressed_path = source_path.with_extension("jsonl.zst");
    compress_rollout(inherited_path.as_path());
    compress_rollout(source_path.as_path());
    let ancestor_modified = fs::metadata(&ancestor_compressed_path)?.modified()?;
    let source_modified = fs::metadata(&source_compressed_path)?.modified()?;

    let (first, second) = tokio::join!(
        prepare_paginated_fork(&store, source_thread_id, ForkBoundary::Latest),
        prepare_paginated_fork(&store, source_thread_id, ForkBoundary::Latest),
    );
    assert!(ancestor_path.exists());
    assert!(!inherited_path.exists());
    assert!(!source_path.exists());
    assert!(ancestor_compressed_path.exists());
    assert!(source_compressed_path.exists());
    assert_eq!(
        fs::metadata(&ancestor_compressed_path)?.modified()?,
        ancestor_modified
    );
    assert_eq!(
        fs::metadata(&source_compressed_path)?.modified()?,
        source_modified
    );
    for prepared in [first, second] {
        assert_eq!(
            serde_json::to_value(&prepared.model_context[2])?["payload"]["content"],
            expected_content
        );
        assert!(matches!(
            prepared.model_context.first(),
            Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == source_thread_id
        ));
        for message in ["inherited ancestor message", "inherited source message"] {
            assert!(contains_user_message(
                prepared.model_context.as_slice(),
                message
            ));
        }
    }

    // Skipping materialization must not allow a reference that cannot be resolved inside this home.
    let external_home = TempDir::new()?;
    let external_path = external_home.path().join(
        source_compressed_path
            .file_name()
            .expect("source rollout filename"),
    );
    fs::rename(&source_compressed_path, &external_path).expect("move shared source outside home");
    let external_bytes = fs::read(&external_path).expect("read external compressed source");
    let error = store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id: source_thread_id,
            rollout_path: Some(external_path.clone()),
            history: None,
            include_archived: true,
            metadata: ThreadPersistenceMetadata {
                rollout_image_mode: RolloutImageMode::Inline,
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
            },
        })
        .await
        .expect_err("external path cannot replace the selected shared source");
    assert!(
        matches!(
            &error,
            crate::ThreadStoreError::InvalidRequest { message }
                if message == &format!("rollout path does not select the current rollout for thread {source_thread_id}")
        ),
        "unexpected selection error: {error:?}"
    );

    let state_db = store.state_db().await.expect("state database");
    let mut selected = state_db
        .get_thread(source_thread_id)
        .await
        .expect("read selected source")
        .expect("source metadata");
    selected.rollout_path = external_path.clone();
    state_db
        .upsert_thread(&selected)
        .await
        .expect("select the external source in fixture metadata");
    let error = store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id: source_thread_id,
            rollout_path: Some(external_path.clone()),
            history: None,
            include_archived: true,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await
        .expect_err("even a selected shared source must stay within the home");
    assert!(
        matches!(
            &error,
            crate::ThreadStoreError::InvalidRequest { message }
                if message == &format!("rollout {} is not inside a canonical rollout directory", external_path.display())
        ),
        "unexpected containment error: {error:?}"
    );
    assert!(
        !store
            .live_recorders
            .lock()
            .await
            .contains_key(&source_thread_id)
    );
    assert_eq!(
        fs::read(&external_path).expect("external source remains readable"),
        external_bytes
    );
    assert!(!codex_rollout::plain_rollout_path(&external_path).exists());
    assert!(!source_path.exists());
    assert!(ancestor_path.exists());
    assert!(!inherited_path.exists());
    assert!(ancestor_compressed_path.exists());
    Ok(())
}

#[tokio::test]
async fn history_projection_requires_visible_items_for_projected_turns() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let thread_id = ThreadId::new();
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("state runtime");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        home.path().join("missing-rollout.jsonl"),
        Utc::now(),
        SessionSource::Cli,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    runtime
        .upsert_thread(&metadata.build(config.default_model_provider_id.as_str()))
        .await
        .expect("seed paginated thread metadata");
    let store = LocalThreadStore::new(config.clone(), Some(runtime));
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated thread");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("agent-1", MessagePhase::FinalAnswer),
                ),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("project complete turn and visible items");

    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("check complete history projection"),
        "a projected turn with its user and assistant items must remain usable"
    );

    let pool = codex_state::open_thread_history_db(&config.sqlite)
        .await
        .expect("open existing thread history database");
    sqlx::query("DELETE FROM thread_items WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("remove only projected item rows");
    let remaining_rows = sqlx::query_as::<_, (i64, i64, i64)>(
        r#"
SELECT
    (SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)
        "#,
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("inspect remaining history projection rows");
    assert_eq!(remaining_rows, (1, 1, 0));
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("check incomplete history projection"),
        "projected turns without their visible items must use canonical rollout history"
    );
}

#[tokio::test]
async fn named_fork_rebuilds_projection_across_same_thread_rotations() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist source metadata");

    for (turn_id, message) in [
        ("turn-1", "first segment"),
        ("turn-2", "second segment"),
        ("turn-3", "third segment"),
    ] {
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    turn_started(turn_id),
                    user_message(message),
                    turn_completed(turn_id),
                ],
            })
            .await
            .expect("append rotated turn");
        if turn_id != "turn-3" {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate paginated rollout");
        }
    }

    let source_rollout_id = store
        .projected_history_position(thread_id)
        .await
        .expect("read source projection position")
        .expect("source projection position")
        .thread_id;

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(source_rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projected history");
    }

    let prepared = tokio::time::timeout(
        Duration::from_secs(10),
        store.prepare_fork(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::ThroughTurn("turn-2".to_string()),
        }),
    )
    .await
    .expect("same-thread rotation must not deadlock")
    .expect("prepare named fork across rotations");
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "first segment"
    ));
    assert!(contains_user_message(
        prepared.model_context.as_slice(),
        "second segment"
    ));
    assert!(!contains_user_message(
        prepared.model_context.as_slice(),
        "third segment"
    ));
}

#[tokio::test]
async fn cancelled_fork_keeps_source_reserved_until_lineage_materialization_finishes() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let ancestor_thread_id = ThreadId::default();
    create_paginated_thread(&store, ancestor_thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: ancestor_thread_id,
            items: vec![
                turn_started("ancestor-turn"),
                turn_completed("ancestor-turn"),
            ],
        })
        .await
        .expect("append ancestor history");
    let ancestor_base = prepare_paginated_fork(&store, ancestor_thread_id, ForkBoundary::Latest)
        .await
        .history_base
        .expect("ancestor prefix");

    let source_thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        source_thread_id,
        Some(ancestor_base),
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await
        .expect("persist source metadata");
    let source_path = store
        .live_rollout_path(source_thread_id)
        .await
        .expect("source rollout path");
    store
        .shutdown_thread(source_thread_id)
        .await
        .expect("shutdown source");
    compress_rollout(source_path.as_path());

    let pause = inject_lineage_persistence_pause(source_thread_id);
    let preparation_store = store.clone();
    let preparation = tokio::spawn(async move {
        preparation_store
            .prepare_fork(PrepareForkParams {
                thread_id: source_thread_id,
                boundary: ForkBoundary::Latest,
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("detached lineage task should prepare the source");
    assert!(
        !source_path.exists() && source_path.with_extension("jsonl.zst").exists(),
        "lineage owner must retain the shared compressed source"
    );
    preparation.abort();
    assert!(
        preparation
            .await
            .expect_err("fork preparation should be cancelled")
            .is_cancelled()
    );

    let mut delete = Box::pin(store.delete_thread(DeleteThreadParams {
        thread_id: source_thread_id,
    }));
    tokio::select! {
        biased;
        result = &mut delete => {
            panic!("source deletion completed while lineage resolution was active: {result:?}")
        }
        _ = tokio::task::yield_now() => {}
    }
    pause.release.notify_one();
    delete
        .await
        .expect("delete source after lineage resolution finishes");
}

#[tokio::test]
async fn prepared_fork_reserves_source_until_child_reference_is_durable() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let source_thread_id = ThreadId::default();
    create_paginated_thread(&store, source_thread_id).await;
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await
        .expect("persist source metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![turn_started("source-turn"), turn_completed("source-turn")],
        })
        .await
        .expect("append source turn");
    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id: source_thread_id,
            boundary: ForkBoundary::Latest,
        })
        .await
        .expect("prepare referenced fork");
    let history_base = prepared.history_base.expect("source history base");

    let mut delete = Box::pin(store.delete_thread(DeleteThreadParams {
        thread_id: source_thread_id,
    }));
    tokio::select! {
        biased;
        result = &mut delete => {
            panic!("source deletion completed before its child reference was durable: {result:?}")
        }
        _ = tokio::task::yield_now() => {}
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        store.append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![
                turn_started("later-turn"),
                user_message("later source message"),
                turn_completed("later-turn"),
            ],
        }),
    )
    .await
    .expect("source write should not wait behind deletion")
    .expect("source writes remain available during fork preparation");
    assert_eq!(prepared.history_base, Some(history_base));
    assert!(!contains_user_message(
        prepared.model_context.as_slice(),
        "later source message"
    ));
    assert!(!contains_user_message(
        prepared.response_history.as_slice(),
        "later source message"
    ));
    let frozen_items = super::super::read_thread::load_history_items(
        home.path(),
        prepared
            .frozen_segment
            .as_ref()
            .expect("durable prepared fork freezes its source")
            .reference
            .rollout_path
            .as_path(),
    )
    .await
    .expect("materialize the exact prepared reference");
    assert!(!contains_user_message(
        frozen_items.as_slice(),
        "later source message"
    ));

    let child_thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        child_thread_id,
        Some(history_base),
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(child_thread_id, PersistContext::Standard)
        .await
        .expect("persist child history reference");
    drop(prepared);

    let error = delete
        .await
        .expect_err("durable child reference protects its source");
    assert!(
        error
            .to_string()
            .contains("forked history still references")
    );
}

#[tokio::test]
async fn subagent_prefix_advances_projection_without_materializing_history() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        thread_id,
        /*history_base*/ None,
        /*subagent_history_start_ordinal*/ Some(5),
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "parent:started".to_string(),
                    realtime_session_id: "parent".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionStarted,
                }),
                turn_started("parent-turn"),
                completed_item(
                    thread_id,
                    "parent-turn",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "parent-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("parent-turn"),
                turn_started("child-turn"),
                RolloutItem::RealtimeItem(RealtimeItem {
                    id: "child:started".to_string(),
                    realtime_session_id: "child".to_string(),
                    observed_at_ms: None,
                    content: RealtimeItemContent::RealtimeSessionStarted,
                }),
                completed_item(
                    thread_id,
                    "child-turn",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "child-user".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                turn_completed("child-turn"),
            ],
        })
        .await
        .expect("append inherited prefix and child history");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (child_start_byte_offset, _) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 5);
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turns = sqlx::query_as::<_, (String, i64, Option<i64>)>(
        "SELECT turn_id, rollout_ordinal, rollout_byte_offset FROM thread_turns WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected turns");
    assert_eq!(
        turns,
        vec![("child-turn".to_string(), 5, Some(child_start_byte_offset))]
    );
    let items = sqlx::query_as::<_, (String, i64)>(
        "SELECT item_id, rollout_ordinal FROM thread_items WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected items");
    assert_eq!(items, vec![("child-user".to_string(), 7)]);
    let realtime_items = sqlx::query_as::<_, (String, i64)>(
        "SELECT item_id, rollout_ordinal FROM thread_realtime_items WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected realtime items");
    assert_eq!(realtime_items, vec![("child:started".to_string(), 6)]);
    assert_eq!(projection_state(&pool, thread_id).await.1, 9);
}

#[tokio::test]
async fn projection_preserves_exact_lifecycle_timestamps() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let timestamps = [
        (Some(1_789_855_978_123), Some(1_789_855_979_456)),
        (Some(1_789_855_978_123), Some(1_789_855_978_123)),
        (None, Some(1_789_855_979_456)),
        (None, None),
    ];
    let mut items = vec![turn_started("turn-1")];
    for (index, (started_at_ms, completed_at_ms)) in timestamps.iter().enumerate() {
        items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
            ItemCompletedEvent {
                content_token_count: None,
                thread_id,
                turn_id: "turn-1".to_string(),
                item: TurnItem::UserMessage(UserMessageItem {
                    id: format!("user-{index}"),
                    client_id: None,
                    content: Vec::new(),
                }),
                started_at_ms: *started_at_ms,
                completed_at_ms: completed_at_ms.unwrap_or_default(),
            },
        )));
    }
    store
        .append_items(AppendThreadItemsParams { thread_id, items })
        .await
        .expect("append lifecycle records");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown thread");
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let actual = sqlx::query_as::<_, (Option<i64>, Option<i64>)>(
        "SELECT started_at_ms, completed_at_ms FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read persisted lifecycle timestamps");
    assert_eq!(actual, timestamps);
}

#[tokio::test]
async fn unexpected_duplicate_item_completion_does_not_poison_projection() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
            ],
        })
        .await
        .expect("append completed item");
    let revision = items_revision(&store, thread_id)
        .await
        .expect("initial revision");
    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let first_created_at_ms = sqlx::query_scalar::<_, i64>(
        "SELECT created_at_ms FROM thread_items WHERE thread_id = ? AND turn_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .bind("user-1")
    .fetch_one(&pool)
    .await
    .expect("read first item timestamp");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![completed_item(
                thread_id,
                "turn-1",
                TurnItem::UserMessage(UserMessageItem {
                    id: "user-1".to_string(),
                    client_id: Some("updated".to_string()),
                    content: Vec::new(),
                }),
            )],
        })
        .await
        .expect("append unexpected duplicate item completion");
    assert_ne!(
        items_revision(&store, thread_id)
            .await
            .expect("updated revision"),
        revision
    );

    let item = sqlx::query_as::<_, (i64, i64, i64, String)>(
        r#"
SELECT rollout_ordinal, updated_at_ordinal, created_at_ms, item_json
FROM thread_items
WHERE thread_id = ? AND turn_id = ? AND item_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .bind("user-1")
    .fetch_one(&pool)
    .await
    .expect("read projected item");
    assert_eq!((item.0, item.1, item.2), (2, 3, first_created_at_ms));
    assert_eq!(
        serde_json::from_str::<ThreadItemPayload>(item.3.as_str()).expect("parse projected item"),
        ThreadItemPayload::UserMessage {
            id: "user-1".to_string(),
            client_id: Some("updated".to_string()),
            content: Vec::new(),
        }
    );
}

#[tokio::test]
async fn completing_a_turn_preserves_the_standalone_item_revision() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("start turn");
    let revision = items_revision(&store, thread_id)
        .await
        .expect("standalone revision");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_completed("turn-1")],
        })
        .await
        .expect("complete turn without changing items");
    assert_eq!(items_revision(&store, thread_id).await, Some(revision));
}

#[tokio::test]
async fn realtime_only_append_invalidates_the_completed_turn_revision() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1"), turn_completed("turn-1")],
        })
        .await
        .expect("complete turn");
    let revision = items_revision(&store, thread_id)
        .await
        .expect("initial revision");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![RolloutItem::RealtimeItem(RealtimeItem {
                id: "voice:started".to_string(),
                realtime_session_id: "voice".to_string(),
                observed_at_ms: None,
                content: RealtimeItemContent::RealtimeSessionStarted,
            })],
        })
        .await
        .expect("append realtime history");
    assert_ne!(
        items_revision(&store, thread_id)
            .await
            .expect("updated revision"),
        revision
    );
}

#[tokio::test]
async fn item_revision_recovers_after_an_older_writer_advances_the_checkpoint() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1"), user_message("original")],
        })
        .await
        .expect("append original items");
    let revision = items_revision(&store, thread_id)
        .await
        .expect("initial revision");
    let pool = store
        .thread_history_db()
        .await
        .expect("open thread history db");
    let (offset, _) = projection_state(pool, thread_id).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![user_message("added")],
        })
        .await
        .expect("append another item");
    // Simulate the columns an older writer leaves untouched when advancing the checkpoint.
    sqlx::query("UPDATE thread_history_projection_state SET items_revision = ?, items_revision_byte_offset = ? WHERE thread_id = ?")
        .bind(&revision)
        .bind(offset)
        .bind(thread_id.to_string())
        .execute(pool)
        .await
        .expect("restore old revision columns");
    assert_eq!(items_revision(&store, thread_id).await, None);

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_completed("turn-1")],
        })
        .await
        .expect("append a turn-only update");
    assert_ne!(
        items_revision(&store, thread_id)
            .await
            .expect("recovered revision"),
        revision
    );
}

#[tokio::test]
async fn committed_projection_delivers_all_items_in_one_batch() {
    let home = TempDir::new().unwrap();
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let (tx, mut changes) = tokio::sync::mpsc::channel(1);
    store.subscribe_turn_changes(move |change| tx.try_send(change).unwrap());
    let mut items = vec![turn_started("turn")];
    items.extend((0..40).map(|n| {
        completed_item(
            thread_id,
            "turn",
            agent_message(&n.to_string(), MessagePhase::Commentary),
        )
    }));
    items.push(completed_item(
        thread_id,
        "turn",
        agent_message("answer", MessagePhase::FinalAnswer),
    ));
    items.push(turn_completed("turn"));
    store
        .append_items(AppendThreadItemsParams { thread_id, items })
        .await
        .unwrap();
    let crate::TurnChange::Updated { changes, .. } = changes.try_recv().unwrap() else {
        panic!("expected a batch")
    };
    let ordinals: Vec<_> = changes.into_iter().map(|(ordinal, _)| ordinal).collect();
    assert_eq!(ordinals, (1..=43).collect::<Vec<_>>());
    assert_eq!(
        store
            .completed_turn_metadata(
                thread_id, "turn", /*start*/ 1, /*end*/ 43, /*count*/ 41,
                /*prompt_id*/ None
            )
            .await
            .unwrap(),
        Some((43, Some(42)))
    );
}

#[tokio::test]
async fn terminal_turn_does_not_change_after_later_records() {
    let home = TempDir::new().expect("temp dir");
    let (store, thread_id) = readable_projection_store(home.path()).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started_with_root("turn-1", "root-1"),
                turn_completed("turn-1"),
            ],
        })
        .await
        .expect("append terminal turn");
    let metadata_position = async || {
        store
            .list_turns_with_sources(
                ListTurnsParams {
                    thread_id,
                    include_archived: false,
                    cursor: None,
                    page_size: 1,
                    sort_direction: SortDirection::Asc,
                    items_view: StoredTurnItemsView::Summary,
                },
                /*turn_id*/ None,
                crate::ImageHydration::Eager,
            )
            .await
            .unwrap()
            .turns[0]
            .metadata_position
    };
    assert_eq!(metadata_position().await, Some(2));
    // Persist the edit before projecting it, as can happen while the writer is busy.
    let (recorder, _, _, _) = crate::local::live_writer::live_writer_parts(&store, thread_id)
        .await
        .expect("live recorder");
    recorder
        .record_canonical_items(&[
            turn_started_with_root("turn-1", "wrong-root"),
            completed_item(
                thread_id,
                "turn-1",
                TurnItem::UserMessage(UserMessageItem {
                    id: "late-user".to_string(),
                    client_id: None,
                    content: Vec::new(),
                }),
            ),
        ])
        .await
        .expect("append later records");
    recorder.flush().await.expect("flush unprojected history");
    assert_eq!(metadata_position().await, Some(2));
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("project later records");
    assert_eq!(metadata_position().await, None);

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let (turn_start_byte_offset, _) =
        rollout_line_byte_offsets(recorder.rollout_path(), /*ordinal*/ 1);
    let (_, turn_end_byte_offset) =
        rollout_line_byte_offsets(recorder.rollout_path(), /*ordinal*/ 2);
    let turn = sqlx::query_as::<
        _,
        (
            i64,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            String,
            Option<String>,
            Option<String>,
        ),
    >(
        r#"
SELECT
    rollout_ordinal,
    rollout_byte_offset,
    rollout_end_ordinal,
    rollout_end_byte_offset,
    status,
    first_user_item_id,
    root_turn_id
FROM thread_turns
WHERE thread_id = ? AND turn_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turn");
    assert_eq!(
        turn,
        (
            1,
            Some(turn_start_byte_offset),
            Some(2),
            Some(turn_end_byte_offset),
            "completed".to_string(),
            None,
            Some("root-1".to_string()),
        )
    );
}

async fn readable_projection_store(home: &Path) -> (LocalThreadStore, ThreadId) {
    let config = test_config(home);
    let thread_id = ThreadId::default();
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("state runtime");
    let builder = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        home.join("missing-rollout.jsonl"),
        Utc::now(),
        SessionSource::Cli,
    )
    .with_history_mode(ThreadHistoryMode::Paginated);
    runtime
        .upsert_thread(&builder.build(config.default_model_provider_id.as_str()))
        .await
        .expect("seed thread metadata");
    let store = LocalThreadStore::new(config, Some(runtime));
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    (store, thread_id)
}

#[tokio::test]
async fn summary_items_use_final_answers_and_ignore_nonterminal_messages() {
    let home = TempDir::new().expect("temp dir");
    let (store, thread_id) = readable_projection_store(home.path()).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                completed_item(
                    thread_id,
                    "turn-1",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("commentary-1", MessagePhase::Commentary),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("partial-1", MessagePhase::PartialAnswer),
                ),
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("final-1", MessagePhase::FinalAnswer),
                ),
            ],
        })
        .await
        .expect("append items before turn lifecycle");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    sqlx::query(
        r#"
INSERT OR REPLACE INTO thread_items (
    thread_id,
    turn_id,
    item_id,
    rollout_ordinal,
    created_at_ms,
    item_json
)
SELECT thread_id, turn_id, item_id, rollout_ordinal, created_at_ms, item_json
FROM thread_items
WHERE thread_id = ? AND turn_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .execute(&pool)
    .await
    .expect("older writers can append items without a stored item type");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1"), turn_completed("turn-1")],
        })
        .await
        .expect("append delayed turn lifecycle");
    let (_, start) = projection_state(&pool, thread_id).await;
    let output = |turn_id: &str, id: &str, text: &str, kind| {
        completed_item(
            thread_id,
            turn_id,
            TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                id: id.into(),
                kind: Some(kind),
                is_steer: false,
                namespace: Some("codex_app".into()),
                name: "send_message_to_thread".into(),
                output: FunctionCallOutputBody::Text(text.into()),
            }),
        )
    };
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-2"),
                // Neither an ordinary receipt nor a later delivery opens the turn.
                output(
                    "turn-2",
                    "receipt",
                    "<codex_delegation><source_thread_id>source</source_thread_id><input>Message delivered.</input></codex_delegation>",
                    FunctionCallOutputKind::ToolResult,
                ),
                output("turn-2", "later", "Hi", FunctionCallOutputKind::Delegation),
                completed_item(
                    thread_id,
                    "turn-2",
                    TurnItem::UserMessage(UserMessageItem {
                        id: "user-2".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                completed_item(
                    thread_id,
                    "turn-2",
                    agent_message("commentary-2", MessagePhase::Commentary),
                ),
                completed_item(
                    thread_id,
                    "turn-2",
                    agent_message("partial-2", MessagePhase::PartialAnswer),
                ),
                turn_completed("turn-2"),
                turn_started("turn-3"),
                completed_item(
                    thread_id,
                    "turn-3",
                    TurnItem::ContextCompaction(ContextCompactionItem::new()),
                ),
                completed_item(
                    thread_id,
                    "turn-3",
                    TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                        id: "scheduled".into(),
                        kind: None,
                        is_steer: false,
                        namespace: Some("agent".into()),
                        name: "automation_run".into(),
                        output: FunctionCallOutputBody::Text(
                            "<heartbeat>Prepare Monday's report.</heartbeat>".into(),
                        ),
                    }),
                ),
                turn_completed("turn-3"),
                turn_started("turn-4"),
                output("turn-4", "automation", "Run checks.", FunctionCallOutputKind::Automation),
                turn_completed("turn-4"),
                turn_started("turn-5"),
                output("turn-5", "assignment", "Review results.", FunctionCallOutputKind::Delegation),
                turn_completed("turn-5"),
            ],
        })
        .await
        .expect("append turns without final answers");

    // The worker may skip the first tool output only if the summary actually includes it.
    let count = 5;
    let end = start + count + 1;
    let completion = |prompt_id| {
        store.completed_turn_metadata(thread_id, "turn-2", start, end, count, Some(prompt_id))
    };
    assert_eq!(completion("user-2").await.unwrap(), Some((end, None)));
    assert_eq!(completion("receipt").await.unwrap(), None);

    let summary = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 5,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("list turn summaries");
    assert_eq!(
        summary
            .turns
            .iter()
            .map(|turn| {
                (
                    turn.turn_id.as_str(),
                    turn.items
                        .iter()
                        .map(|item| item.item_id.as_str())
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>(),
        vec![
            ("turn-1", vec!["user-1", "final-1"]),
            ("turn-2", vec!["user-2"]),
            ("turn-3", vec!["scheduled"]),
            ("turn-4", vec!["automation"]),
            ("turn-5", vec!["assignment"]),
        ]
    );
}

#[tokio::test]
async fn paginated_projection_accepts_float_rate_limits_and_later_final_answers() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append projected turn start");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let checkpoint = projection_state(&pool, thread_id).await;
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let token_count = |primary: Option<f64>, secondary: Option<f64>| {
        RolloutItem::EventMsg(EventMsg::TokenCount(TokenCountEvent {
            info: None,
            rate_limits: Some(RateLimitSnapshot {
                limit_id: None,
                limit_name: None,
                normal_model_slug: None,
                primary: primary.map(|used_percent| RateLimitWindow {
                    used_percent,
                    window_minutes: Some(60),
                    resets_at: Some(1_800_000_000),
                }),
                secondary: secondary.map(|used_percent| RateLimitWindow {
                    used_percent,
                    window_minutes: Some(10_080),
                    resets_at: Some(1_800_100_000),
                }),
                credits: None,
                individual_limit: None,
                spend_control_reached: None,
                plan_type: None,
                rate_limit_reached_type: None,
            }),
        }))
    };

    let recorder = store
        .live_recorders
        .lock()
        .await
        .get(&thread_id)
        .expect("live recorder")
        .recorder
        .clone();
    recorder
        .record_canonical_items(&[
            token_count(Some(0.0), Some(1.0)),
            completed_item(
                thread_id,
                "turn-1",
                agent_message("final-1", MessagePhase::FinalAnswer),
            ),
            token_count(Some(12.5), None),
            turn_completed("turn-1"),
        ])
        .await
        .expect("queue unprojected history");
    recorder.flush().await.expect("flush unprojected history");
    assert_eq!(projection_state(&pool, thread_id).await, checkpoint);
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("project floating-point rate limits");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-2"),
                token_count(None, Some(87.25)),
                completed_item(
                    thread_id,
                    "turn-2",
                    agent_message("final-2", MessagePhase::FinalAnswer),
                ),
                token_count(Some(1e-12), Some(1_000_000.0)),
                turn_completed("turn-2"),
            ],
        })
        .await
        .expect("append history after unprojected floating-point rate limits");

    let final_answers = sqlx::query_as::<_, (String, String, String, i64)>(
        r#"
SELECT turns.turn_id, items.item_id, turns.status, items.rollout_ordinal
FROM thread_turns AS turns
JOIN thread_items AS items
  ON items.thread_id = turns.thread_id
 AND items.turn_id = turns.turn_id
 AND items.item_id = turns.final_agent_item_id
WHERE turns.thread_id = ?
ORDER BY turns.rollout_ordinal
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected final answers");
    assert_eq!(
        final_answers,
        vec![
            (
                "turn-1".to_string(),
                "final-1".to_string(),
                "completed".to_string(),
                3,
            ),
            (
                "turn-2".to_string(),
                "final-2".to_string(),
                "completed".to_string(),
                8,
            ),
        ]
    );

    let rollout_len = i64::try_from(
        fs::metadata(rollout_path.as_path())
            .expect("rollout metadata")
            .len(),
    )
    .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 11));
}

#[tokio::test]
async fn next_write_catches_up_unprojected_durable_suffix() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let checkpoint = projection_state(&pool, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append turn start");

    let thread_id_string = thread_id.to_string();
    sqlx::query("DELETE FROM thread_turns WHERE thread_id = ?")
        .bind(thread_id_string.as_str())
        .execute(&pool)
        .await
        .expect("remove projected turn");
    sqlx::query(
        r#"
UPDATE thread_history_projection_state
SET next_rollout_byte_offset = ?, next_rollout_ordinal = ?
WHERE thread_id = ?
        "#,
    )
    .bind(checkpoint.0)
    .bind(checkpoint.1)
    .bind(thread_id_string.as_str())
    .execute(&pool)
    .await
    .expect("rewind projection state");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![completed_item(
                thread_id,
                "turn-1",
                TurnItem::UserMessage(UserMessageItem {
                    id: "user-1".to_string(),
                    client_id: None,
                    content: Vec::new(),
                }),
            )],
        })
        .await
        .expect("append after simulated projection failure");

    let rows = sqlx::query_as::<_, (String, String)>(
        r#"
SELECT
    (SELECT status FROM thread_turns WHERE thread_id = ? AND turn_id = 'turn-1'),
    (SELECT item_id FROM thread_items WHERE thread_id = ? AND turn_id = 'turn-1')
        "#,
    )
    .bind(thread_id_string.as_str())
    .bind(thread_id_string.as_str())
    .fetch_one(&pool)
    .await
    .expect("read recovered rows");
    assert_eq!(rows, ("inProgress".to_string(), "user-1".to_string()));

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 3));
}

#[tokio::test]
async fn projection_guard_adoption_preserves_rows_ordinals_and_legacy_sentinel() {
    for partially_installed in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let pool = codex_state::open_thread_history_db(
            &codex_state::SqliteConfig::new_for_testing(home.path().abs()),
        )
        .await
        .expect("open stock thread history db");
        if partially_installed {
            super::super::thread_history::ensure_projection_integrity_triggers(&pool)
                .await
                .expect("install projection guards");
            sqlx::query("DROP TRIGGER frodex_thread_items_projection_delete")
                .execute(&pool)
                .await
                .expect("simulate partial guard installation");
        }
        sqlx::query(
            "INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status) VALUES ('positive', 'turn-1', 1, 'completed')",
        )
        .execute(&pool)
        .await
        .expect("seed projected turn");
        sqlx::query(
            "INSERT INTO thread_items (thread_id, turn_id, item_id, rollout_ordinal, created_at_ms, item_json) VALUES ('positive', 'turn-1', 'item-1', 2, 10, '{}')",
        )
        .execute(&pool)
        .await
        .expect("seed projected item");
        sqlx::query(
            "INSERT INTO thread_history_projection_state (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES ('positive', 42, 7), ('zero', 0, 0), ('incomplete', -15, 6), ('legacy', 9223372036854775807, 9)",
        )
        .execute(&pool)
        .await
        .expect("seed stock projection checkpoints");

        super::super::thread_history::ensure_projection_integrity_triggers(&pool)
            .await
            .expect("adopt existing projection checkpoints");
        let expected = vec![
            ("incomplete".to_string(), -15, 6),
            ("legacy".to_string(), i64::MAX, 9),
            ("positive".to_string(), -43, 7),
            ("zero".to_string(), -1, 0),
        ];
        for reinstall in [false, true] {
            if reinstall {
                super::super::thread_history::ensure_projection_integrity_triggers(&pool)
                    .await
                    .expect("reinstall all guards without adopting twice");
            }
            let checkpoints = sqlx::query_as::<_, (String, i64, i64)>(
                "SELECT thread_id, next_rollout_byte_offset, next_rollout_ordinal FROM thread_history_projection_state ORDER BY thread_id",
            )
            .fetch_all(&pool)
            .await
            .expect("read adopted projection checkpoints");
            assert_eq!(checkpoints, expected);
        }
        let projected_row = sqlx::query_as::<_, (String, i64, String, i64, String)>(
            "SELECT turns.status, turns.rollout_ordinal, items.item_id, items.rollout_ordinal, items.item_json FROM thread_turns AS turns JOIN thread_items AS items ON turns.thread_id = items.thread_id AND turns.turn_id = items.turn_id",
        )
        .fetch_one(&pool)
        .await
        .expect("read preserved turn and item");
        assert_eq!(
            projected_row,
            (
                "completed".to_string(),
                1,
                "item-1".to_string(),
                2,
                "{}".to_string()
            )
        );
    }
}

#[tokio::test]
async fn out_of_band_projection_update_requires_canonical_rebuild() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append turn start");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    sqlx::query("UPDATE thread_turns SET status = 'sentinel' WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("mark projected turn");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("catch up synchronized rollout");

    assert_eq!(
        projection_state(&pool, thread_id).await,
        (-1 - before.0, before.1)
    );
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("reject externally modified projection")
    );
    let status =
        sqlx::query_scalar::<_, String>("SELECT status FROM thread_turns WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .fetch_one(&pool)
            .await
            .expect("read projected turn");
    assert_eq!(status, "sentinel");
    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild externally modified projection")
    );
    assert_eq!(projection_state(&pool, thread_id).await, before);
    let status =
        sqlx::query_scalar::<_, String>("SELECT status FROM thread_turns WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .fetch_one(&pool)
            .await
            .expect("read rebuilt turn");
    assert_eq!(status, "inProgress");
}

#[tokio::test]
async fn flush_projects_only_the_durable_suffix() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("append turn start");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    sqlx::query("UPDATE thread_turns SET status = 'sentinel' WHERE thread_id = ?")
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("mark projected turn");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    store
        .flush_thread(thread_id)
        .await
        .expect("catch up synchronized rollout");

    // Projecting the suffix cannot repair the sentinel edit in the prefix.
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (-1 - before.0, before.1)
    );
    let status =
        sqlx::query_scalar::<_, String>("SELECT status FROM thread_turns WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .fetch_one(&pool)
            .await
            .expect("read projected turn");
    assert_eq!(status, "sentinel");

    // The writer can flush without new items while the projector is behind on disk.
    for (ordinal, item, compress) in [
        (2, user_message("suffix"), false),
        (3, turn_completed("turn-1"), true),
    ] {
        append_suffix(
            &rollout_path,
            &format!("{}\n", rollout_line(Some(ordinal), item)),
        );
        let end = fs::metadata(&rollout_path).expect("metadata").len();
        if compress {
            compress_rollout(&rollout_path);
        }
        store
            .flush_thread(thread_id)
            .await
            .expect("flush durable suffix");
        assert_eq!(
            projection_state(&pool, thread_id).await,
            (
                -1 - i64::try_from(end).unwrap(),
                i64::try_from(ordinal + 1).unwrap()
            )
        );
    }
}
/// Large records keep their byte positions and remain pending until their newline is durable.
#[tokio::test]
async fn catch_up_preserves_trailing_partial_line_boundaries() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    let padding = " ".repeat(64 * 1024);
    let complete_line = format!("{}{padding}", rollout_line(Some(1), turn_started("turn-1")));
    let partial_line = format!(
        "{}{padding}",
        rollout_line(Some(2), turn_completed("turn-1"))
    );
    let complete_suffix = format!("{complete_line}\n");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    append_suffix(
        rollout_path.as_path(),
        format!("{complete_suffix}{partial_line}").as_str(),
    );

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("catch up complete suffix");

    let expected_offset =
        before.0 + i64::try_from(complete_suffix.len()).expect("complete suffix byte count");
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (expected_offset, 2)
    );
    append_suffix(rollout_path.as_path(), "\n");
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("catch up completed partial suffix");

    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    let turn_position = sqlx::query_as::<_, (Option<i64>, Option<i64>, Option<i64>)>(
        "SELECT rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read completed turn position");
    assert_eq!(turn_position, (Some(before.0), Some(2), Some(rollout_len)));
}

#[tokio::test]
async fn catch_up_skips_invalid_complete_suffixes_and_projects_later_history() {
    assert_invalid_suffix_projection(false).await;
}

#[tokio::test]
async fn authenticated_prefix_skips_invalid_records_without_reading_later_history() {
    assert_invalid_suffix_projection(true).await;
}

async fn assert_invalid_suffix_projection(authenticated_prefix: bool) {
    let cases = [
        (
            "missing ordinal",
            format!(
                "{}\n",
                rollout_line(/*ordinal*/ None, turn_started("turn-1"))
            ),
            1,
            Vec::new(),
        ),
        (
            "duplicate ordinal",
            format!(
                "{}\n{}\n{}\n",
                rollout_line(Some(1), turn_started("turn-1")),
                rollout_line(Some(1), turn_started("skipped-turn")),
                rollout_line(Some(2), turn_started("turn-2")),
            ),
            3,
            vec!["turn-1", "turn-2"],
        ),
        (
            "forward ordinal gap",
            format!("{}\n", rollout_line(Some(2), turn_started("turn-1"))),
            3,
            vec!["turn-1"],
        ),
    ];
    for (name, suffix, expected_next_ordinal, expected_turn_ids) in cases {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        let thread_id = ThreadId::default();
        create_paginated_thread(&store, thread_id).await;
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist session metadata");

        let pool = codex_state::open_thread_history_db(
            &codex_state::SqliteConfig::new_for_testing(home.path().abs()),
        )
        .await
        .expect("open thread history db");
        let before = projection_state(&pool, thread_id).await;
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("rollout path");
        append_suffix(rollout_path.as_path(), suffix.as_str());

        let expected_offset = before.0 + i64::try_from(suffix.len()).expect("suffix byte count");
        if authenticated_prefix {
            let end = HistoryPosition {
                thread_id,
                end_ordinal_exclusive: u64::try_from(expected_next_ordinal)
                    .expect("prefix ordinal"),
                end_byte_offset: u64::try_from(expected_offset).expect("prefix byte offset"),
            };
            append_suffix(
                rollout_path.as_path(),
                &format!(
                    "{}\n",
                    rollout_line(
                        Some(end.end_ordinal_exclusive),
                        turn_started("outside-prefix")
                    )
                ),
            );
            super::materialize_prefix_to_sqlite(&store, thread_id, rollout_path.as_path(), end)
                .await
                .expect(name);
            super::materialize_prefix_to_sqlite(
                &store,
                thread_id,
                rollout_path.as_path(),
                HistoryPosition {
                    end_ordinal_exclusive: end.end_ordinal_exclusive + 1,
                    ..end
                },
            )
            .await
            .expect_err("a matching byte boundary cannot authorize a different ordinal");
        } else {
            super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
                .await
                .expect(name);
        }
        assert_eq!(
            projection_state(&pool, thread_id).await,
            (expected_offset, expected_next_ordinal),
            "{name} should advance projection state"
        );
        let turn_ids = sqlx::query_scalar::<_, String>(
            "SELECT turn_id FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
        )
        .bind(thread_id.to_string())
        .fetch_all(&pool)
        .await
        .expect("read projected turns");
        assert_eq!(turn_ids, expected_turn_ids, "{name}");
    }
}

#[tokio::test]
async fn stateful_legacy_projection_removes_rolled_back_turns_and_items() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    let mut builder = ThreadHistoryBuilder::new();
    let items = [
        turn_started("retained-turn"),
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "retained user".to_string(),
            ..Default::default()
        })),
        turn_completed("retained-turn"),
        turn_started("removed-turn"),
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "removed user".to_string(),
            ..Default::default()
        })),
        RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
            num_turns: 1,
        })),
    ];
    let projections = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let ordinal = u64::try_from(index).expect("fixture ordinal");
            super::super::thread_history::RolloutProjectionStep::Line(Box::new(
                super::super::thread_history::ProjectedRolloutLine {
                    verifiable: false,
                    ordinal,
                    start_byte_offset: ordinal,
                    end_byte_offset: ordinal + 1,
                    fallback_created_at_ms: Some(1),
                    changes: builder.handle_rollout_item_with_changes(item),
                    realtime_item: None,
                },
            ))
        })
        .collect();

    super::super::thread_history::apply_projection(
        &store,
        thread_id,
        /*rollout_path*/ None,
        /*start_offset*/ 0,
        u64::try_from(items.len()).expect("fixture length"),
        /*initial_ordinal*/ 0,
        projections,
    )
    .await
    .expect("project stateful legacy events");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let turns = sqlx::query_as::<_, (String,)>(
        "SELECT turn_id FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected turns");
    assert_eq!(turns, [("retained-turn".to_string(),)]);

    let items = sqlx::query_as::<_, (String, String)>(
        "SELECT turn_id, item_json FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected legacy items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].0, "retained-turn");
    assert!(items[0].1.contains("retained user"));
}

#[tokio::test]
async fn jsonl_failure_does_not_create_projection_database() {
    let home = TempDir::new().expect("temp dir");
    fs::write(home.path().join("sessions"), "not a directory").expect("block sessions dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect_err("JSONL append should fail");

    assert!(
        !codex_state::SqliteConfig::new_for_testing(home.path().abs())
            .thread_history_db_path()
            .exists()
    );
}

/// A failed batch rolls back atomically; retries start after the last committed complete record.
#[tokio::test]
async fn catch_up_preserves_committed_batches_on_reader_or_writer_failure() {
    enum Failure {
        Reader,
        Writer,
    }

    for failure in [Failure::Reader, Failure::Writer] {
        let home = TempDir::new().expect("temp dir");
        let store = projection_store(home.path()).await;
        let thread_id = ThreadId::default();
        create_paginated_thread(&store, thread_id).await;
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist session metadata");
        let pool = codex_state::open_thread_history_db(
            &codex_state::SqliteConfig::new_for_testing(home.path().abs()),
        )
        .await
        .expect("open thread history db");
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("rollout path");
        // More than the producer, queue and consumer can hold: failures exercise backpressure.
        append_suffix(rollout_path.as_path(), "\nnot-json\n");
        for index in 1..=2049 {
            // The gap and following record cross the step limit, but must commit together.
            let ordinal = if index >= 256 { index + 1 } else { index };
            append_suffix(
                rollout_path.as_path(),
                &format!(
                    "{}\n",
                    rollout_line(Some(ordinal), turn_started(&format!("turn-{index}")))
                ),
            );
        }
        append_suffix(rollout_path.as_path(), "\n");
        let valid_len = fs::metadata(rollout_path.as_path())
            .expect("rollout metadata")
            .len();
        match failure {
            Failure::Reader => append_suffix(
                rollout_path.as_path(),
                &format!(
                    "{}\n",
                    rollout_line(Some(u64::MAX), turn_started("overflow"))
                ),
            ),
            Failure::Writer => {
                sqlx::query(
                    "CREATE TRIGGER reject_projection BEFORE INSERT ON thread_turns
                     WHEN NEW.turn_id = 'turn-300'
                     BEGIN SELECT RAISE(FAIL, 'reject projection'); END",
                )
                .execute(&pool)
                .await
                .expect("reject a later batch");
            }
        }
        super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
            .await
            .expect_err("failed batch must not commit");
        let turn_count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?")
                .bind(thread_id.to_string())
                .fetch_one(&pool)
                .await
                .expect("count committed turns");
        let committed_turns = match failure {
            Failure::Reader => 2048,
            Failure::Writer => 256,
        };
        let committed_ordinal = committed_turns + 1;
        let (_, committed_offset) =
            rollout_line_byte_offsets(rollout_path.as_path(), committed_ordinal);
        assert_eq!(
            (projection_state(&pool, thread_id).await, turn_count),
            (
                (committed_offset, committed_ordinal as i64 + 1),
                committed_turns as i64
            )
        );

        match failure {
            Failure::Reader => fs::OpenOptions::new()
                .write(true)
                .open(rollout_path.as_path())
                .expect("open rollout")
                .set_len(valid_len)
                .expect("remove invalid suffix"),
            Failure::Writer => {
                sqlx::query("DROP TRIGGER reject_projection")
                    .execute(&pool)
                    .await
                    .expect("allow retry");
            }
        }
        sqlx::query(
            "CREATE TRIGGER reject_replay BEFORE INSERT ON thread_turns
             WHEN NEW.turn_id = 'turn-1'
             BEGIN SELECT RAISE(FAIL, 'replayed committed prefix'); END",
        )
        .execute(&pool)
        .await
        .expect("reject replay of committed rows");
        super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
            .await
            .expect("retry uncommitted suffix");
        let turn_count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?")
                .bind(thread_id.to_string())
                .fetch_one(&pool)
                .await
                .expect("count committed turns");
        assert_eq!(
            (projection_state(&pool, thread_id).await, turn_count),
            (
                (i64::try_from(valid_len).expect("rollout length"), 2051),
                2049
            )
        );
    }
}

#[tokio::test]
async fn paused_projection_releases_writer_and_retains_progress_when_stopped() {
    enum Stop {
        Disconnect,
        Cancel,
    }

    for stop in [Stop::Disconnect, Stop::Cancel] {
        let home = TempDir::new().expect("temp dir");
        let store = Arc::new(projection_store(home.path()).await);
        let thread_id = ThreadId::default();
        let other_thread_id = ThreadId::default();
        for id in [thread_id, other_thread_id] {
            create_paginated_thread(&store, id).await;
            store
                .persist_thread(id, PersistContext::Standard)
                .await
                .expect("persist session metadata");
        }
        let pool = store.thread_history_db().await.expect("history db");
        let before = projection_state(pool, thread_id).await;
        let rollout_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("rollout path");
        append_suffix(
            rollout_path.as_path(),
            &format!("{}\n", rollout_line(Some(1), turn_started("turn-1"))),
        );
        let (_, next_offset) =
            rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 1);
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        super::read_projection_batches(
            &super::ProjectionRollout {
                path: rollout_path.clone(),
                reads: Default::default(),
                participating_leaf: None,
            },
            before.0 as u64,
            before.1 as u64,
            thread_id,
            /*subagent_history_start_ordinal*/ None,
            /*end*/ None,
            || false,
            |projections, next_offset, source_sha256| {
                assert!(
                    sender
                        .try_send(super::pipeline::ProjectionMessage::Batch {
                            projections,
                            next_offset,
                            source_sha256,
                        })
                        .is_ok(),
                    "queue the complete record"
                );
                Ok(())
            },
        )
        .expect("read batch");
        let consumer_store = Arc::clone(&store);
        let consumer_path = rollout_path.clone();
        let consumer = tokio::spawn(async move {
            super::pipeline::apply_batches(
                &consumer_store,
                thread_id,
                consumer_path.as_path(),
                before.0 as u64,
                /*initial_ordinal*/ 0,
                receiver,
                &super::super::rollout_lineage::AncestorReads::default(),
                /*participating_leaf*/ None,
            )
            .await
        });
        // Keep the producer connected but idle until its first batch is visibly committed.
        while projection_state(pool, thread_id).await == before {
            tokio::task::yield_now().await;
        }
        assert_eq!(projection_state(pool, thread_id).await, (next_offset, 2));
        store
            .append_items(AppendThreadItemsParams {
                thread_id: other_thread_id,
                items: vec![turn_started("unrelated-turn")],
            })
            .await
            .expect("append while the reader is idle");
        store
            .flush_thread(other_thread_id)
            .await
            .expect("flush unrelated writer");
        assert_eq!(projection_state(pool, other_thread_id).await.1, 2);

        match stop {
            Stop::Disconnect => {
                drop(sender);
                consumer
                    .await
                    .expect("join consumer")
                    .expect_err("missing completion");
            }
            Stop::Cancel => {
                consumer.abort();
                assert!(
                    consumer
                        .await
                        .expect_err("cancelled consumer")
                        .is_cancelled()
                );
                sender.closed().await;
            }
        }
        assert_eq!(projection_state(pool, thread_id).await, (next_offset, 2));
        super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
            .await
            .expect("resume after stopped producer");
        assert_eq!(projection_state(pool, thread_id).await, (next_offset, 2));
    }
}

#[tokio::test]
async fn catch_up_rejects_missing_rollout_after_projection() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("close rollout");
    fs::remove_file(rollout_path.as_path()).expect("remove rollout");

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect_err("missing projected rollout should fail");
}

#[tokio::test]
async fn sqlite_failure_does_not_fail_durable_jsonl_write() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    fs::create_dir(store.config.sqlite.thread_history_db_path())
        .expect("block thread history database");
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![turn_started("turn-1")],
        })
        .await
        .expect("durable JSONL append should succeed");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (items, _, _) = RolloutRecorder::load_rollout_items(rollout_path.as_path())
        .await
        .expect("load durable rollout");
    assert!(items.iter().any(|item| {
        matches!(
            item,
            RolloutItem::EventMsg { event: EventMsg::TurnStarted(event), .. }
                if event.turn_id == "turn-1"
        )
    }));
}

#[tokio::test]
async fn blank_and_rejected_rollout_lines_advance_projection() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(rollout_path.as_path())
        .expect("open rollout for rejected line");
    file.write_all(b"{not json}\n\n")
        .expect("append blank and rejected lines");
    file.flush().expect("flush rejected line");
    let rejected_tail_len = i64::try_from(
        fs::metadata(rollout_path.as_path())
            .expect("rollout metadata")
            .len(),
    )
    .expect("rollout length");
    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("skip rejected tail");
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (rejected_tail_len, before.1)
    );

    let recorder = store
        .live_recorders
        .lock()
        .await
        .get(&thread_id)
        .expect("live recorder")
        .recorder
        .clone();
    recorder
        .record_canonical_items(&[turn_started("turn-1")])
        .await
        .expect("queue valid retry");
    recorder.flush().await.expect("flush valid retry");

    // Replay this small file, cancelling between records.
    let checks = Cell::new(0);
    assert!(
        super::read_projection_batches(
            &super::ProjectionRollout {
                path: rollout_path.clone(),
                reads: Default::default(),
                participating_leaf: None,
            },
            /*start_offset*/ 0,
            /*expected_ordinal*/ 0,
            thread_id,
            /*subagent_history_start_ordinal*/ None,
            /*end*/ None,
            || checks.replace(checks.get() + 1) >= 6,
            |_batch, _next_offset, _source_sha256| Ok(()),
        )
        .is_err()
    );

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("project valid retry after rejected line");

    let (expected_start_byte_offset, _) =
        rollout_line_byte_offsets(rollout_path.as_path(), /*ordinal*/ 1);
    let start_byte_offset = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT rollout_byte_offset FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turn byte offset");
    assert_eq!(start_byte_offset, Some(expected_start_byte_offset));
    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 2));
}

#[tokio::test]
async fn unknown_rollout_lines_leave_ordinals_pending_for_valid_retries() {
    let unknown_line = |ordinal| {
        format!(
            concat!(
                "{{\"timestamp\":\"2025-01-01T00:00:00.000Z\",\"ordinal\":{ordinal},",
                "\"type\":\"future_item\",\"payload\":{{}}}}"
            ),
            ordinal = ordinal
        )
    };
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let before = projection_state(&pool, thread_id).await;
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    let (tx, mut changes) = tokio::sync::mpsc::channel(1);
    store.subscribe_turn_changes(move |change| tx.try_send(change).unwrap());
    let pending_line = unknown_line(1);
    append_suffix(rollout_path.as_path(), format!("{pending_line}\n").as_str());

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("skip unknown tail");
    let expected_pending_offset =
        before.0 + i64::try_from(pending_line.len() + 1).expect("pending line byte count");
    assert_eq!(
        projection_state(&pool, thread_id).await,
        (expected_pending_offset, 1)
    );

    append_suffix(
        rollout_path.as_path(),
        format!(
            "{}\n{}\n{}\n{}\n",
            rollout_line(Some(1), turn_started("retry-turn")),
            unknown_line(2),
            rollout_line(Some(3), turn_started("turn-1")),
            rollout_line(Some(4), turn_completed("turn-1")),
        )
        .as_str(),
    );

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("project valid retry and later history");

    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 5));
    let turn_ordinals = sqlx::query_as::<_, (String, i64)>(
        "SELECT turn_id, rollout_ordinal FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(thread_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected turns");
    assert_eq!(
        turn_ordinals,
        vec![("retry-turn".to_string(), 1), ("turn-1".to_string(), 3)]
    );
    assert!(changes.try_recv().is_err());
}

#[tokio::test]
async fn event_timestamps_allow_invalid_rollout_timestamps() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let invalid_timestamp_line = |ordinal, item| {
        rollout_line(Some(ordinal), item).replace("2025-01-01T00:00:00.000Z", "not-a-timestamp")
    };
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    append_suffix(
        rollout_path.as_path(),
        format!(
            "{}\n{}\n",
            invalid_timestamp_line(1, turn_started("turn-1")),
            invalid_timestamp_line(
                2,
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("agent-1", MessagePhase::FinalAnswer),
                ),
            ),
        )
        .as_str(),
    );

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("project records with event timestamps");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let created_at_ms = sqlx::query_scalar::<_, i64>(
        "SELECT created_at_ms FROM thread_items WHERE thread_id = ? AND turn_id = ? AND item_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .bind("agent-1")
    .fetch_one(&pool)
    .await
    .expect("read projected item timestamp");
    assert_eq!(created_at_ms, 0);
    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 3));
}

#[tokio::test]
async fn projection_never_creates_coverage_for_an_unaligned_zero_line() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    let pool = store.thread_history_db().await.expect("history db");
    let before = projection_state(pool, thread_id).await;
    let path = store.live_rollout_path(thread_id).await.expect("rollout");
    let start = fs::metadata(&path).expect("metadata").len();
    let count = if (start + 1244).is_multiple_of(4096) {
        1245
    } else {
        1244
    };
    append_suffix(
        &path,
        &format!(
            "{}\n{}\n",
            "\0".repeat(count),
            rollout_line(Some(1), turn_started("after"))
        ),
    );
    let bytes = fs::read(&path).expect("rollout");
    for _ in 0..2 {
        let error = super::materialize_to_sqlite(&store, thread_id, &path)
            .await
            .expect_err("an unverified gap cannot certify its successor");
        assert!(error.to_string().contains("unverified zero bytes"));
        assert_eq!(projection_state(pool, thread_id).await, before);
    }
    let rollout = super::ProjectionRollout {
        path: path.clone(),
        reads: Default::default(),
        participating_leaf: None,
    };
    for offset in [start + count as u64, start + count as u64 + 1] {
        let error = super::read_projection_batches(
            &rollout,
            offset,
            /*expected_ordinal*/ 1,
            thread_id,
            /*subagent_history_start_ordinal*/ None,
            /*end*/ None,
            || false,
            |_, _, _| panic!("must not publish a checkpoint"),
        )
        .expect_err("an old cursor at the separator must not certify the successor");
        assert!(error.to_string().contains("unverified record boundary"));
    }
    assert_eq!(fs::read(&path).expect("rollout"), bytes);
    append_suffix(
        &path,
        &format!("{}\n", rollout_line(Some(2), turn_started("later"))),
    );
    for expected_ordinal in [1, 3] {
        let error = super::read_projection_batches(
            &rollout,
            bytes.len() as u64,
            expected_ordinal,
            thread_id,
            /*subagent_history_start_ordinal*/ None,
            /*end*/ None,
            || false,
            |_, _, _| panic!("must not replace the mismatched checkpoint"),
        )
        .expect_err("an inconsistent frontier must not become a matching one");
        assert!(error.to_string().contains("checkpoint ordinal"));
    }
}

#[tokio::test]
async fn malformed_rollout_lines_skip_inferred_ordinal_gaps() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");

    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    append_suffix(
        rollout_path.as_path(),
        format!(
            "{{not json}}\n{}\n",
            rollout_line(Some(2), turn_started("turn-1"))
        )
        .as_str(),
    );

    super::materialize_to_sqlite(&store, thread_id, rollout_path.as_path())
        .await
        .expect("skip malformed gap and project later history");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let rollout_len = i64::try_from(fs::metadata(rollout_path).expect("rollout metadata").len())
        .expect("rollout length");
    assert_eq!(projection_state(&pool, thread_id).await, (rollout_len, 3));
    let turn_ordinal = sqlx::query_scalar::<_, i64>(
        "SELECT rollout_ordinal FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turn");
    assert_eq!(turn_ordinal, 2);
}

#[tokio::test]
async fn shutdown_materializes_items_queued_without_a_flush() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let recorder = store
        .live_recorders
        .lock()
        .await
        .get(&thread_id)
        .expect("live recorder")
        .recorder
        .clone();
    recorder
        .record_canonical_items(&[turn_started("turn-1")])
        .await
        .expect("queue rollout item");

    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown live thread");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let projected_turns = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_turns WHERE thread_id = ? AND turn_id = ?",
    )
    .bind(thread_id.to_string())
    .bind("turn-1")
    .fetch_one(&pool)
    .await
    .expect("read projected turns");
    assert_eq!(projected_turns, 1);
}

#[tokio::test]
async fn delete_waits_for_in_flight_projection_before_removing_rows() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    let write_permit = store.live_writer_locks.lock(thread_id).await;

    let append_store = store.clone();
    let append = tokio::spawn(async move {
        append_store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![turn_started("turn-1")],
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(/*millis*/ 10)).await;
    let delete_store = store.clone();
    let delete = tokio::spawn(async move {
        delete_store
            .delete_thread(DeleteThreadParams { thread_id })
            .await
    });
    tokio::time::sleep(Duration::from_millis(/*millis*/ 10)).await;
    assert!(!delete.is_finished());

    drop(write_permit);
    append
        .await
        .expect("join append")
        .expect("finish in-flight append");
    delete.await.expect("join delete").expect("delete thread");

    let pool = codex_state::open_thread_history_db(&codex_state::SqliteConfig::new_for_testing(
        home.path().abs(),
    ))
    .await
    .expect("open thread history db");
    let counts = sqlx::query_as::<_, (i64, i64, i64)>(
        r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?)
        "#,
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read history row counts");
    assert_eq!(counts, (0, 0, 0));
}

/// Preserve committed byte offsets when simulating a metadata-only format change.
fn rewrite_legacy_reference_header(path: &Path, header: &RolloutLine) {
    let mut bytes = fs::read(path).expect("read fixture");
    let end = bytes
        .iter()
        .position(|&byte| byte == b'\n')
        .expect("header line");
    let replacement = serde_json::to_vec(header).expect("encode legacy header");
    assert!(replacement.len() <= end);
    bytes[..end].fill(b' ');
    bytes[..replacement.len()].copy_from_slice(&replacement);
    fs::write(path, bytes).expect("update reference header");
}

async fn projection_store(codex_home: &Path) -> LocalThreadStore {
    let config = test_config(codex_home);
    let state_db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state database for paginated history");
    LocalThreadStore::new(config, Some(state_db))
}

async fn index_paginated_source_metadata(store: &LocalThreadStore, thread_id: ThreadId) {
    let active_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("active paginated rollout");
    let state_db = store.state_db().await.expect("state database");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        active_path,
        Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    state_db
        .upsert_thread(&metadata.build("test-provider"))
        .await
        .expect("index projected paginated root metadata");
}

async fn create_paginated_thread(store: &LocalThreadStore, thread_id: ThreadId) {
    create_paginated_subagent_thread(
        store,
        thread_id,
        /*history_base*/ None,
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
}

async fn prepare_paginated_fork(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    boundary: ForkBoundary,
) -> PreparedFork {
    store
        .prepare_fork(PrepareForkParams {
            thread_id,
            boundary,
        })
        .await
        .expect("prepare paginated fork")
}

async fn create_legacy_thread(store: &LocalThreadStore, thread_id: ThreadId) {
    store
        .create_thread(CreateThreadParams {
            last_inherited_turn_id: None,
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: crate::ThreadPersistenceMode::Durable,
            initial_rollout_ordinal: 0,
            initial_window_id: codex_protocol::ContextWindowId::Text("window-1".to_string()),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(std::env::current_dir().expect("cwd")),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await
        .expect("create legacy thread");
}

async fn create_paginated_subagent_thread(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    history_base: Option<HistoryPosition>,
    subagent_history_start_ordinal: Option<u64>,
    rollout_image_mode: RolloutImageMode,
) {
    store
        .create_thread(CreateThreadParams {
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Paginated,
            history_base,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal,
            initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
            persistence_mode: crate::ThreadPersistenceMode::Durable,
            initial_rollout_ordinal: 0,
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(std::env::current_dir().expect("cwd")),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode,
            },
        })
        .await
        .expect("create paginated thread");
}

fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        root_turn_id: None,
        trace_id: None,
        started_at: Some(10),
        model_context_window: None,
        collaboration_mode_kind: Default::default(),
    }))
}

fn turn_started_with_root(turn_id: &str, root_turn_id: &str) -> RolloutItem {
    let mut item = turn_started(turn_id);
    if let RolloutItem::EventMsg {
        event: EventMsg::TurnStarted(event),
        ..
    } = &mut item
    {
        event.root_turn_id = Some(root_turn_id.to_string());
    }
    item
}

fn turn_completed(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        root_turn_id: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        last_agent_message: None,
        error: None,
        started_at: Some(10),
        completed_at: Some(20),
        duration_ms: Some(10_000),
        time_to_first_token_ms: None,
    }))
}

fn user_message(message: &str) -> RolloutItem {
    RolloutItem::ResponseItem(
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: message.to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        }
        .into(),
    )
}

fn contains_user_message(items: &[RolloutItem], expected: &str) -> bool {
    items.iter().any(|item| {
        let RolloutItem::ResponseItem(response_item) = item else {
            return false;
        };
        let ResponseItem::Message { content, .. } = &response_item.item else {
            return false;
        };
        content
            .iter()
            .any(|content| matches!(content, ContentItem::InputText { text } if text == expected))
    })
}

fn legacy_user_message(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
        message: message.to_string(),
        ..Default::default()
    }))
}

fn legacy_agent_message(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
        message: message.to_string(),
        file_environment: None,
        moderation: None,
        phase: Some(MessagePhase::FinalAnswer),
        memory_citation: None,
        delivery: None,
        questions: None,
    }))
}

fn completed_item(thread_id: ThreadId, turn_id: &str, item: TurnItem) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
        content_token_count: None,
        thread_id,
        turn_id: turn_id.to_string(),
        item,
        started_at_ms: Some(0),
        completed_at_ms: 1,
    }))
}

fn agent_message(id: &str, phase: MessagePhase) -> TurnItem {
    TurnItem::AgentMessage(AgentMessageItem {
        file_environment: None,
        moderation: None,
        id: id.to_string(),
        content: vec![AgentMessageContent::Text {
            text: id.to_string(),
        }],
        phase: Some(phase),
        memory_citation: None,
        delivery: None,
        questions: None,
    })
}

fn rollout_line_byte_offsets(path: &std::path::Path, ordinal: u64) -> (i64, i64) {
    let bytes = fs::read(path).expect("read rollout");
    let mut start_byte_offset = 0;
    for line in bytes.split_inclusive(|byte| *byte == b'\n') {
        let end_byte_offset = start_byte_offset + line.len();
        if codex_rollout::parse_rollout_line_bytes(line)
            .ok()
            .and_then(|line| line.ordinal)
            == Some(ordinal)
        {
            return (
                i64::try_from(start_byte_offset).expect("start byte offset fits i64"),
                i64::try_from(end_byte_offset).expect("end byte offset fits i64"),
            );
        }
        start_byte_offset = end_byte_offset;
    }
    panic!("missing rollout ordinal {ordinal}");
}

fn compress_rollout(path: &Path) {
    let mut compressed_path = path.as_os_str().to_os_string();
    compressed_path.push(".zst");
    let compressed = zstd::stream::encode_all(
        fs::File::open(path).expect("open rollout for compression"),
        /*level*/ 0,
    )
    .expect("compress rollout");
    fs::write(compressed_path, compressed).expect("write compressed rollout");
    fs::remove_file(path).expect("remove plain rollout");
}

async fn items_revision(store: &LocalThreadStore, thread_id: ThreadId) -> Option<String> {
    // These projection fixtures write the rollout directly. Register it for paginated reads.
    index_paginated_source_metadata(store, thread_id).await;
    let page = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("list latest turn");
    assert_eq!(page.turns.len(), 1);
    page.items_revision
}

async fn projection_state(pool: &sqlx::SqlitePool, thread_id: ThreadId) -> (i64, i64) {
    sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT next_rollout_byte_offset, next_rollout_ordinal
FROM thread_history_projection_state
WHERE thread_id = ?
        "#,
    )
    .bind(thread_id.to_string())
    .fetch_one(pool)
    .await
    .expect("read projection state")
}

async fn apply_history_changes(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    changes: ThreadHistoryChangeSet,
) {
    let state = super::super::thread_history::projection_state(store, thread_id)
        .await
        .expect("read existing projection state")
        .expect("history projection exists");
    let start_byte_offset = state.next_byte_offset;
    let ordinal = state.next_ordinal;
    let end_byte_offset = start_byte_offset
        .checked_add(1)
        .expect("advance projection byte offset");
    super::super::thread_history::apply_projection(
        store,
        thread_id,
        /*rollout_path*/ None,
        start_byte_offset,
        end_byte_offset,
        ordinal,
        vec![super::super::thread_history::RolloutProjectionStep::Line(
            Box::new(super::super::thread_history::ProjectedRolloutLine {
                verifiable: false,
                ordinal,
                start_byte_offset,
                end_byte_offset,
                fallback_created_at_ms: Some(1),
                changes,
                realtime_item: None,
            }),
        )],
    )
    .await
    .expect("apply history changes");
}

fn rollout_line(ordinal: Option<u64>, item: RolloutItem) -> String {
    serde_json::to_string(&RolloutLine {
        timestamp: "2025-01-01T00:00:00.000Z".to_string(),
        ordinal,
        item,
    })
    .expect("serialize rollout line")
}

fn append_suffix(rollout_path: &std::path::Path, suffix: &str) {
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(rollout_path)
        .expect("open rollout suffix");
    file.write_all(suffix.as_bytes()).expect("append suffix");
    file.flush().expect("flush suffix");
}

#[tokio::test]
async fn paginated_legacy_events_never_publish_a_complete_stateless_projection() {
    let home = TempDir::new().expect("temporary home");
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::new();
    create_paginated_thread(&store, thread_id).await;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist metadata");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rollout path");
    append_suffix(
        &rollout_path,
        &format!(
            "{}\n",
            rollout_line(
                Some(1),
                RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                    message: "legacy history must remain visible".to_string(),
                    ..Default::default()
                }))
            )
        ),
    );
    let mut expected_bytes = fs::read(&rollout_path).expect("legacy event bytes");
    for append_canonical in [false, true] {
        if append_canonical {
            let suffix = format!(
                "{}\n{}\n{}\n",
                rollout_line(Some(2), turn_started("canonical-suffix")),
                rollout_line(
                    Some(3),
                    completed_item(
                        thread_id,
                        "canonical-suffix",
                        agent_message("canonical-item", MessagePhase::FinalAnswer),
                    ),
                ),
                rollout_line(Some(4), turn_completed("canonical-suffix"))
            );
            append_suffix(&rollout_path, &suffix);
            expected_bytes.extend_from_slice(suffix.as_bytes());
        }
        assert!(matches!(
            super::materialize_to_sqlite(&store, thread_id, &rollout_path).await,
            Err(ThreadStoreError::Unsupported {
                operation: "materialize_paginated_legacy_event"
            })
        ));
        assert!(matches!(
            store.rebuild_history_projection(thread_id).await,
            Err(ThreadStoreError::Unsupported {
                operation: "materialize_paginated_legacy_event"
            })
        ));
        assert!(
            !store
                .has_history_projection(thread_id)
                .await
                .expect("projection remains incomplete")
        );
        assert_eq!(
            fs::read(&rollout_path).expect("source unchanged"),
            expected_bytes
        );
    }
}

#[tokio::test]
async fn paginated_fork_reads_compressed_legacy_reference_without_materializing() {
    let home = TempDir::new().expect("temp dir");
    let store = projection_store(home.path()).await;
    let ancestor_thread_id = ThreadId::default();
    create_paginated_thread(&store, ancestor_thread_id).await;
    store
        .persist_thread(ancestor_thread_id, PersistContext::Standard)
        .await
        .expect("persist ancestor meta");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: ancestor_thread_id,
            items: vec![
                turn_started("ancestor-turn"),
                user_message("inherited ancestor message"),
                turn_completed("ancestor-turn"),
            ],
        })
        .await
        .expect("append ancestor turn");
    let ancestor_path = store
        .live_rollout_path(ancestor_thread_id)
        .await
        .expect("ancestor rollout path");
    let ancestor_prepared =
        prepare_paginated_fork(&store, ancestor_thread_id, ForkBoundary::Latest).await;
    let ancestor_base = ancestor_prepared.history_base.expect("ancestor prefix");
    let ancestor_reference = ancestor_prepared
        .frozen_segment
        .as_ref()
        .expect("immutable ancestor")
        .reference
        .clone();
    let inherited_path = ancestor_prepared
        .frozen_segment
        .as_ref()
        .expect("immutable ancestor")
        .reference
        .rollout_path
        .clone();
    drop(ancestor_prepared);
    store
        .shutdown_thread(ancestor_thread_id)
        .await
        .expect("shutdown ancestor");

    let source_thread_id = ThreadId::default();
    create_paginated_subagent_thread(
        &store,
        source_thread_id,
        Some(ancestor_base),
        /*subagent_history_start_ordinal*/ None,
        RolloutImageMode::Inline,
    )
    .await;
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await
        .expect("persist source meta");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![
                RolloutItem::RolloutReference(ancestor_reference),
                turn_started("source-turn"),
                user_message("inherited source message"),
                turn_completed("source-turn"),
            ],
        })
        .await
        .expect("append source turn");
    let source_path = store
        .live_rollout_path(source_thread_id)
        .await
        .expect("source rollout path");
    store
        .shutdown_thread(source_thread_id)
        .await
        .expect("shutdown source");
    let (mut lines, _, errors) = codex_rollout::RolloutRecorder::load_rollout_lines(&source_path)
        .await
        .expect("read source");
    assert_eq!(errors, 0);
    let RolloutItem::SessionMeta(meta) = &mut lines[0].item else {
        panic!("source must start with metadata");
    };
    meta.meta.history_base = None;
    rewrite_legacy_reference_header(&source_path, &lines[0]);
    let ancestor_compressed_path = inherited_path.with_extension("jsonl.zst");
    let source_compressed_path = source_path.with_extension("jsonl.zst");
    compress_rollout(inherited_path.as_path());
    compress_rollout(source_path.as_path());
    let ancestor_modified = fs::metadata(&ancestor_compressed_path)
        .and_then(|metadata| metadata.modified())
        .expect("read compressed ancestor timestamp");
    let source_modified = fs::metadata(&source_compressed_path)
        .and_then(|metadata| metadata.modified())
        .expect("read compressed source timestamp");

    let (first, second) = tokio::join!(
        prepare_paginated_fork(&store, source_thread_id, ForkBoundary::Latest),
        prepare_paginated_fork(&store, source_thread_id, ForkBoundary::Latest),
    );
    assert!(
        ancestor_path.exists(),
        "the original ancestor remains untouched"
    );
    assert!(!inherited_path.exists());
    assert!(!source_path.exists());
    assert!(ancestor_compressed_path.exists());
    assert!(source_compressed_path.exists());
    assert_eq!(
        fs::metadata(&ancestor_compressed_path)
            .and_then(|metadata| metadata.modified())
            .expect("read materialized ancestor timestamp"),
        ancestor_modified
    );
    assert_eq!(
        fs::metadata(&source_compressed_path)
            .and_then(|metadata| metadata.modified())
            .expect("read materialized source timestamp"),
        source_modified
    );
    for prepared in [first, second] {
        assert!(matches!(
            prepared.model_context.first(),
            Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == source_thread_id
        ));
        for message in ["inherited ancestor message", "inherited source message"] {
            assert!(contains_user_message(
                prepared.model_context.as_slice(),
                message
            ));
        }
    }
}

#[tokio::test]
async fn live_paginated_history_is_readable_before_metadata_is_indexed()
-> Result<(), Box<dyn std::error::Error>> {
    let home = TempDir::new()?;
    let store = projection_store(home.path()).await;
    let thread_id = ThreadId::default();
    create_paginated_thread(&store, thread_id).await;
    let turns = ListTurnsParams {
        thread_id,
        include_archived: false,
        cursor: None,
        page_size: 1,
        sort_direction: SortDirection::Desc,
        items_view: StoredTurnItemsView::Summary,
    };
    let items = crate::ListItemsParams {
        item_ids: None,
        thread_id,
        turn_id: None,
        include_archived: false,
        position: None,
        page_size: 1,
        sort_direction: SortDirection::Desc,
        sort_key: crate::ItemSortKey::CreatedAtOrdinal,
        after_updated_at_ordinal: None,
        before_updated_at_ordinal: None,
    };
    assert!(matches!(
        store.list_turns(turns.clone()).await,
        Err(crate::ThreadStoreError::Unsupported {
            operation: "list_turns"
        })
    ));

    // Exercise the store between writing the rollout and LiveThread's metadata update.
    crate::local::live_writer::persist_thread(&store, thread_id).await?;
    let runtime = store.state_db().await.unwrap();
    assert_eq!(runtime.get_thread(thread_id).await?, None);
    assert!(store.list_turns(turns.clone()).await?.turns.is_empty());
    assert!(store.list_items(items.clone()).await?.items.is_empty());

    let pool = store.thread_history_db().await?;
    sqlx::query(
        "CREATE TRIGGER reject_projection BEFORE INSERT ON thread_turns
         WHEN NEW.turn_id = 'turn-1'
         BEGIN SELECT RAISE(FAIL, 'reject projection'); END",
    )
    .execute(pool)
    .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("turn-1"),
                completed_item(
                    thread_id,
                    "turn-1",
                    agent_message("item-1", MessagePhase::Commentary),
                ),
            ],
        })
        .await?;
    let path = store.live_rollout_path(thread_id).await?;
    let durable = std::fs::read_to_string(&path)?;
    assert!(durable.contains("turn-1") && durable.contains("item-1"));
    assert_eq!(runtime.get_thread(thread_id).await?, None);
    let turn_result = store.list_turns(turns.clone()).await;
    let item_result = store.list_items(items.clone()).await;
    assert!(
        turn_result.is_err() && item_result.is_err(),
        "{turn_result:?}, {item_result:?}"
    );
    for error in [turn_result.unwrap_err(), item_result.unwrap_err()] {
        assert!(error.to_string().contains("reject projection"), "{error}");
    }

    // The reader clones the writer lock only after its first index lookup misses.
    let writer = store.live_writer_locks.lock(thread_id).await;
    let lock = tokio::sync::OwnedMutexGuard::mutex(&writer);
    let owners = Arc::strong_count(lock);
    let mut read = std::pin::pin!(store.list_turns(turns.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(lock) == owners {
            assert!(futures::poll!(&mut read).is_pending());
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let metadata =
        codex_state::ThreadMetadataBuilder::new(thread_id, path, Utc::now(), SessionSource::Exec)
            .with_history_mode(ThreadHistoryMode::Paginated)
            .build("test-provider");
    runtime.upsert_thread(&metadata).await?;
    drop(writer);
    let error = read
        .await
        .expect_err("new metadata must not hide a projection error");
    assert!(error.to_string().contains("reject projection"), "{error}");
    runtime.delete_thread(thread_id).await?;

    sqlx::query("DROP TRIGGER reject_projection")
        .execute(pool)
        .await?;
    assert_eq!(runtime.get_thread(thread_id).await?, None);
    assert_eq!(
        store.list_turns(turns.clone()).await?.turns[0].turn_id,
        "turn-1"
    );
    assert_eq!(
        store.list_items(items.clone()).await?.items[0].item_id,
        "item-1"
    );

    // A resumed archive cannot use the creation-time fallback to bypass archive filtering.
    let path = store.live_rollout_path(thread_id).await?;
    store.shutdown_thread(thread_id).await?;
    let archive = home.path().join(codex_rollout::ARCHIVED_SESSIONS_SUBDIR);
    std::fs::create_dir_all(&archive)?;
    let archived_path = archive.join(path.file_name().unwrap());
    std::fs::rename(path, &archived_path)?;
    store
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(archived_path),
            history: None,
            include_archived: true,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    assert_eq!(runtime.get_thread(thread_id).await?, None);
    assert!(matches!(
        store.list_turns(turns).await,
        Err(crate::ThreadStoreError::Unsupported {
            operation: "list_turns"
        })
    ));
    assert!(matches!(
        store.list_items(items).await,
        Err(crate::ThreadStoreError::Unsupported {
            operation: "list_items"
        })
    ));
    Ok(())
}
