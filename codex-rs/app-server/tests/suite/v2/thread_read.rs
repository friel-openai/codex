use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_fake_paginated_rollout;
use app_test_support::create_fake_rollout_with_text_elements;
use app_test_support::create_mock_responses_server_repeating_assistant;
use app_test_support::rollout_path;
use app_test_support::test_absolute_path;
use app_test_support::to_response;
use codex_app_server::in_process;
use codex_app_server::in_process::InProcessStartArgs;
use codex_app_server_protocol::AccountRateLimitsUpdatedNotification;
use codex_app_server_protocol::ClientInfo;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::CodexErrorInfo;
use codex_app_server_protocol::DeprecationNoticeNotification;
use codex_app_server_protocol::ErrorNotification;
use codex_app_server_protocol::ImageReference;
use codex_app_server_protocol::InitializeCapabilities;
use codex_app_server_protocol::InitializeParams;
use codex_app_server_protocol::JSONRPCError;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::SessionSource;
use codex_app_server_protocol::SortDirection;
use codex_app_server_protocol::ThreadForkParams;
use codex_app_server_protocol::ThreadForkResponse;
use codex_app_server_protocol::ThreadHistoryMode;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemEntry;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadItemsListAnchor;
use codex_app_server_protocol::ThreadItemsListCursor;
use codex_app_server_protocol::ThreadItemsListParams;
use codex_app_server_protocol::ThreadItemsListResponse;
use codex_app_server_protocol::ThreadItemsReadParams;
use codex_app_server_protocol::ThreadItemsReadResponse;
use codex_app_server_protocol::ThreadListParams;
use codex_app_server_protocol::ThreadListResponse;
use codex_app_server_protocol::ThreadMetadataUpdateParams;
use codex_app_server_protocol::ThreadMetadataUpdateResponse;
use codex_app_server_protocol::ThreadNameUpdatedNotification;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeInitialTurnsPageParams;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadSearchOccurrencesParams;
use codex_app_server_protocol::ThreadSearchOccurrencesResponse;
use codex_app_server_protocol::ThreadSetNameParams;
use codex_app_server_protocol::ThreadSetNameResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadStatus;
use codex_app_server_protocol::ThreadTurnsListParams;
use codex_app_server_protocol::ThreadTurnsListResponse;
use codex_app_server_protocol::Turn;
use codex_app_server_protocol::TurnCompletedNotification;
use codex_app_server_protocol::TurnItemsView;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::TurnsPage;
use codex_app_server_protocol::UserInput;
use codex_arg0::Arg0DispatchPaths;
use codex_config::CloudConfigBundleLoader;
use codex_config::LoaderOverrides;
use codex_core::ARCHIVED_SESSIONS_SUBDIR;
use codex_core::config::ConfigBuilder;
use codex_exec_server::EnvironmentManager;
use codex_features::Feature;
use codex_feedback::CodexFeedback;
use codex_protocol::AgentPath;
use codex_protocol::ContextWindowId;
use codex_protocol::SegmentId;
use codex_protocol::config_types::ApprovalsReviewer as ProtocolApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::ReasoningSummary;
use codex_protocol::config_types::Settings;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::items::AgentMessageContent;
use codex_protocol::items::AgentMessageItem;
use codex_protocol::items::CommandExecutionItem;
use codex_protocol::items::PlanItem;
use codex_protocol::items::TurnItem as CoreTurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::openai_models::ReasoningEffort;
use codex_protocol::protocol::AgentMessageEvent;
use codex_protocol::protocol::AgentStatus as CoreAgentStatus;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::CollabAgentSpawnEndEvent;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ExecCommandSource;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SegmentPreviousTurnSettings;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::SessionSource as ProtocolSessionSource;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnContextItem;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use codex_protocol::user_input::ByteRange;
use codex_protocol::user_input::TextElement;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::CompactedItem;
use codex_rollout::RolloutImageMode;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
use codex_thread_store::AppendThreadItemsParams;
use codex_thread_store::CreateThreadParams;
use codex_thread_store::FreezeRolloutSegmentParams;
use codex_thread_store::InMemoryThreadStore;
use codex_thread_store::ItemSortKey;
use codex_thread_store::ListItemsParams as StoreListItemsParams;
use codex_thread_store::ListTurnsParams as StoreListTurnsParams;
use codex_thread_store::LocalThreadStore;
use codex_thread_store::LocalThreadStoreConfig;
use codex_thread_store::PersistContext;
use codex_thread_store::ReadThreadParams as StoreReadThreadParams;
use codex_thread_store::SortDirection as StoreSortDirection;
use codex_thread_store::StoredTurnItemsView;
use codex_thread_store::ThreadMetadataPatch;
use codex_thread_store::ThreadPersistenceMetadata;
use codex_thread_store::ThreadStore;
use codex_thread_store::UpdateThreadMetadataParams;
use codex_utils_absolute_path::test_support::PathExt;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::time::timeout;
use uuid::Uuid;

#[cfg(windows)]
const DEFAULT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(25);
#[cfg(not(windows))]
const DEFAULT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[path = "thread_read_warm.rs"]
mod warm;

fn certified_recent_history_checkpoint(codex_home: &Path) -> CertifiedSegmentStateCheckpoint {
    let window_id = ContextWindowId::new_uuid_v7();
    let cwd = codex_home.abs();
    CertifiedSegmentStateCheckpoint::new(
        CompactedItem {
            compaction_response_id: None,
            guardian_history: None,
            latest_token_usage_record: None,
            message: "latest certified history checkpoint".to_string(),
            replacement_history: Some(vec![
                ResponseItem::Message {
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "checkpoint replacement history".to_string(),
                    }],
                    status: None,
                    encrypted_content: None,
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            ]),
            retained_context: None,
            retained_context_replay: None,
            mcp_resource_origins: None,
            window_number: Some(1),
            first_window_id: Some(window_id.clone()),
            previous_window_id: None,
            window_id: Some(window_id),
            resume_metadata: None,
            segment_state_checkpoint: None,
        },
        Some(SegmentPreviousTurnSettings {
            model: "mock-model".to_string(),
            comp_hash: None,
            realtime_active: None,
            cyber_access_program: None,
        }),
        /*world_state*/ None,
        /*reference_context*/ None,
        ThreadSettingsAppliedEvent {
            thread_id: None,
            thread_settings: ThreadSettingsSnapshot {
                spawn_environment_ids: None,
                spawn_service_tier_override: None,
                guardian_retention: None,
                model: "mock-model".to_string(),
                model_provider_id: "mock_provider".to_string(),
                service_tier: None,
                approval_policy: AskForApproval::Never,
                approvals_reviewer: ProtocolApprovalsReviewer::User,
                requested_approvals_reviewer: None,
                permission_profile: PermissionProfile::workspace_write(),
                active_permission_profile: None,
                cwd: cwd.clone(),
                runtime_workspace_roots: None,
                environments: Some(TurnEnvironmentSelections::new(cwd, Vec::new()).into()),
                workspace_roots: Some(Vec::new()),
                profile_workspace_roots: Some(Vec::new()),
                windows_sandbox_level: Some(WindowsSandboxLevel::Disabled),
                reasoning_effort: None,
                reasoning_summary: None,
                personality: None,
                collaboration_mode: CollaborationMode {
                    mode: ModeKind::Default,
                    settings: Settings {
                        model: "mock-model".to_string(),
                        reasoning_effort: None,
                        developer_instructions: None,
                    },
                },
                disabled_plugin_ids: Vec::new(),
            },
        },
        TokenCountEvent {
            info: None,
            rate_limits: None,
        },
    )
    .expect("valid recent history checkpoint")
}

#[tokio::test]
async fn thread_read_returns_summary_without_turns() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let preview = "Saved user message";
    let text_elements = [TextElement::new(
        ByteRange { start: 0, end: 5 },
        Some("<note>".into()),
    )];
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        preview,
        text_elements
            .iter()
            .map(|elem| serde_json::to_value(elem).expect("serialize text element"))
            .collect(),
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: false,
        })
        .await?;
    let response: Value = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(response["thread"].get("model"), Some(&Value::Null));
    assert_eq!(
        response["thread"].get("reasoningEffort"),
        Some(&Value::Null)
    );
    let ThreadReadResponse { thread, .. } = serde_json::from_value(response)?;

    assert_eq!(thread.id, conversation_id);
    assert_eq!(thread.preview, preview);
    assert_eq!(thread.model_provider, "mock_provider");
    assert!(!thread.ephemeral, "stored rollouts should not be ephemeral");
    assert!(thread.path.as_ref().expect("thread path").is_absolute());
    assert_eq!(thread.cwd, test_absolute_path("/").into());
    assert_eq!(thread.cli_version, "0.0.0");
    assert_eq!(thread.source, SessionSource::Cli);
    assert_eq!(thread.git_info, None);
    assert_eq!(thread.turns.len(), 0);
    assert_eq!(thread.status, ThreadStatus::NotLoaded);

    let list_id = mcp.send_raw_request("thread/list", Some(json!({}))).await?;
    let response: Value = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(list_id)).await??;
    let listed = response["data"]
        .as_array()
        .expect("thread list")
        .iter()
        .find(|listed| listed["id"] == conversation_id)
        .expect("stored thread should be listed");
    assert_eq!(listed.get("model"), Some(&Value::Null));
    assert_eq!(listed.get("reasoningEffort"), Some(&Value::Null));

    Ok(())
}

#[tokio::test]
async fn thread_read_can_include_turns() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let preview = "Saved user message";
    let text_elements = vec![TextElement::new(
        ByteRange { start: 0, end: 5 },
        Some("<note>".into()),
    )];
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        preview,
        text_elements
            .iter()
            .map(|elem| serde_json::to_value(elem).expect("serialize text element"))
            .collect(),
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;

    assert_eq!(thread.turns.len(), 1);
    let turn = &thread.turns[0];
    assert_eq!(turn.status, TurnStatus::Completed);
    assert_eq!(turn.root_turn_id, None);
    assert_eq!(turn.items_view, TurnItemsView::Full);
    assert_eq!(turn.items.len(), 1, "expected user message item");
    match &turn.items[0].payload {
        ThreadItemPayload::UserMessage { content, .. } => {
            assert_eq!(
                content,
                &vec![UserInput::Text {
                    text: preview.to_string(),
                    text_elements: text_elements.clone().into_iter().map(Into::into).collect(),
                }]
            );
        }
        other => panic!("expected user message item, got {other:?}"),
    }
    assert_eq!(thread.status, ThreadStatus::NotLoaded);
    assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
    assert!(
        mcp.pending_notification_methods()
            .contains(&"deprecationNotice".to_string())
    );

    Ok(())
}

/// Preserves a file-backed image and causal root across completion and a cold history read.
#[test_case::test_case(ThreadHistoryMode::Legacy; "legacy")]
#[test_case::test_case(ThreadHistoryMode::Paginated; "paginated")]
#[tokio::test]
async fn thread_read_preserves_file_id_and_root_from_completed_turn(
    history_mode: ThreadHistoryMode,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            model: Some("mock-model".to_string()),
            history_mode: Some(history_mode),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let image = UserInput::Image {
        image: ImageReference::File {
            file_id: "file_123".to_string(),
        },
        detail: None,
    };

    let completed = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread.id.clone(),
            input: vec![image.clone()],
            root_turn_id: Some("causal-root".to_string()),
            ..Default::default()
        }),
    )
    .await??;
    let expected_root = "causal-root";
    assert_eq!(completed.turn.root_turn_id.as_deref(), Some(expected_root));

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread.id.clone(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse {
        thread: loaded_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    let ThreadItemPayload::UserMessage { content, .. } = &loaded_thread.turns[0].items[0].payload
    else {
        panic!("expected completed turn to start with a user message");
    };
    assert_eq!(content, &vec![image.clone()]);
    assert_eq!(
        loaded_thread.turns[0].root_turn_id.as_deref(),
        Some(expected_root)
    );

    timeout(DEFAULT_READ_TIMEOUT, mcp.shutdown_gracefully()).await??;
    drop(mcp);

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread.id.clone(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse {
        thread: restarted_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    let ThreadItemPayload::UserMessage { content, .. } =
        &restarted_thread.turns[0].items[0].payload
    else {
        panic!("expected persisted turn to start with a user message");
    };
    assert_eq!(content, &vec![image]);
    assert_eq!(
        restarted_thread.turns[0].root_turn_id.as_deref(),
        Some(expected_root)
    );
    let page_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread.id,
            defer_images: false,
            cursor: None,
            limit: Some(1),
            sort_direction: Some(SortDirection::Asc),
            items_view: None,
        })
        .await?;
    let page: TurnsPage = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(page_id)).await??;
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].id, completed.turn.id);
    assert_eq!(page.data[0].root_turn_id.as_deref(), Some(expected_root));

    Ok(())
}

#[tokio::test]
async fn paginated_stored_thread_reads_unprojected_turns_through_read_apis() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_paginated_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    app_test_support::append_fake_paginated_user_message(
        &rollout_path(codex_home.path(), "2025-01-05T12-00-00", &conversation_id),
        &conversation_id,
        "Saved user message",
    )
    .await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: false,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
    assert!(thread.turns.is_empty());
    assert!(
        !mcp.pending_notification_methods()
            .contains(&"deprecationNotice".to_string())
    );

    let full_read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: true,
        })
        .await?;
    let notice: DeprecationNoticeNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_notification("deprecationNotice"),
    )
    .await??;
    assert_eq!(
        notice,
        DeprecationNoticeNotification {
            summary: "Full-history hydration is deprecated for paginated threads; omit `includeTurns` or set it to `false`, then page with `thread/turns/list` and `thread/items/list`.".to_string(),
            details: None,
        }
    );
    let _: ThreadReadResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(full_read_id)).await??;

    let list_id = mcp
        .send_thread_list_request(ThreadListParams {
            include_attached_threads: false,
            current_account_only: false,
            included_thread_ids: None,
            excluded_thread_ids: None,
            attached_to_thread_id: None,
            originators: None,
            cursor: None,
            limit: Some(50),
            sort_key: None,
            sort_direction: None,
            model_providers: Some(vec!["mock_provider".to_string()]),
            source_kinds: None,
            archived: None,
            section_id: None,
            project_id: None,
            cwd: None,
            use_state_db_only: false,
            search_term: None,
            parent_thread_id: None,
            ancestor_thread_id: None,
        })
        .await?;
    let ThreadListResponse { data, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(list_id)).await??;
    let listed = data
        .iter()
        .find(|thread| thread.id == conversation_id)
        .expect("thread/list should include paginated thread");
    assert_eq!(listed.history_mode, ThreadHistoryMode::Paginated);

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
    assert_eq!(turn_user_texts(&thread.turns), vec!["Saved user message"]);

    let turns_list_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: None,
            limit: None,
            sort_direction: None,
            items_view: None,
        })
        .await?;
    let turns_list_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(turns_list_id)),
    )
    .await??;
    let turns = to_response::<TurnsPage>(turns_list_resp)?;
    assert_eq!(turn_user_texts(&turns.data), vec!["Saved user message"]);
    assert_eq!(turns.next_cursor, None);
    assert!(turns.backwards_cursor.is_some());

    Ok(())
}

#[tokio::test]
async fn unprojected_pages_refuse_unverified_zero_bytes() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(home.path())?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    for (stamp, aligned) in [
        ("2025-01-05T12-00-00", true),
        ("2025-01-05T12-00-01", false),
    ] {
        let id = create_fake_paginated_rollout(
            home.path(),
            stamp,
            "2025-01-05T12:00:00Z",
            "saved",
            Some("mock_provider"),
            None,
        )?;
        let root = rollout_path(home.path(), stamp, &id);
        let mut bytes = std::fs::read(&root)?;
        app_test_support::append_fake_paginated_user_message(&root, &id, "after").await?;
        let later = std::fs::read(&root)?.split_off(bytes.len());
        let start = bytes.len();
        let end = (start + 1).next_multiple_of(4096) + usize::from(!aligned);
        bytes.resize(end, 0);
        for appended in [false, true] {
            if appended {
                bytes.push(b'\n');
                bytes.extend_from_slice(&later);
            }
            std::fs::write(&root, &bytes)?;
            if appended && aligned {
                let page = read_turns_page(
                    &mut mcp,
                    codex_protocol::ThreadId::from_string(&id)?,
                    None,
                    Some(10),
                    SortDirection::Asc,
                    Some(TurnItemsView::Full),
                )
                .await?;
                assert_eq!(turn_user_texts(&page.data), vec!["after"]);
            } else {
                let cursor =
                    serde_json::json!({"turnId":"saved-turn","includeAnchor":true}).to_string();
                for (direction, cursor) in [
                    (SortDirection::Asc, None),
                    (SortDirection::Desc, None),
                    (SortDirection::Asc, Some(cursor)),
                ] {
                    let request = mcp
                        .send_thread_turns_list_request(ThreadTurnsListParams {
                            thread_id: id.clone(),
                            defer_images: false,
                            cursor,
                            limit: Some(10),
                            sort_direction: Some(direction),
                            items_view: Some(TurnItemsView::NotLoaded),
                        })
                        .await?;
                    let error = timeout(
                        DEFAULT_READ_TIMEOUT,
                        mcp.read_stream_until_error_message(RequestId::Integer(request)),
                    )
                    .await??
                    .error;
                    assert_eq!(error.code, -32603);
                    assert!(
                        error.message.contains(&format!("JSONL byte {start}")),
                        "{error:?}"
                    );
                }
            }
            assert_eq!(std::fs::read(&root)?, bytes);
        }
    }
    Ok(())
}

#[tokio::test]
async fn direct_items_page_reads_compressed_leaf_at_recorded_plain_path() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let stamp = "2025-01-05T12-00-00";
    let id = create_fake_paginated_rollout(
        home.path(),
        stamp,
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        None,
    )?;
    let plain = rollout_path(home.path(), stamp, &id);
    app_test_support::append_fake_paginated_user_message(&plain, &id, "Saved user message").await?;
    // A rejected record keeps this fixture on the unprojected reader.
    let original = std::fs::read_to_string(&plain)?;
    let (meta, records) = original.split_once('\n').expect("session metadata");
    let mut meta: serde_json::Value = serde_json::from_str(meta)?;
    meta["payload"]["segment_id"] = serde_json::json!(Uuid::now_v7());
    std::fs::write(&plain, format!("{meta}\n{{truncated\n{records}"))?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let req = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: id.clone(),
            include_turns: false,
        })
        .await?;
    let _: ThreadReadResponse = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(req)).await??;
    let compressed = plain.with_extension("jsonl.zst");
    std::fs::write(
        &compressed,
        zstd::stream::encode_all(std::fs::File::open(&plain)?, 1)?,
    )?;
    std::fs::remove_file(&plain)?;

    let thread_id = codex_protocol::ThreadId::from_string(&id)?;
    let turns = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(10),
        SortDirection::Asc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(turns.data.len(), 1);
    let page = read_items_page(
        &mut mcp,
        thread_id,
        Some("saved-turn"),
        None,
        Some(25),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].turn_id, "saved-turn");
    assert_eq!(page.data[0].item.id(), "saved-user");
    assert!(page.next_cursor.is_none());
    assert!(!plain.exists());
    Ok(())
}

#[tokio::test]
async fn paginated_stale_root_checkpoint_keeps_cursorless_turn_pages_complete() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let store = create_paginated_thread(codex_home.path(), thread_id).await?;

    let mut turn_index = 0;
    let mut required_segment = None;
    for segment in 0..24 {
        let count = if segment < 14 {
            5
        } else if segment < 20 {
            4
        } else {
            1
        };
        let mut items = Vec::new();
        for _ in 0..count {
            let turn_id = format!("turn-{turn_index:02}");
            items.push(paginated_turn_started(&turn_id));
            if turn_index == 91 {
                items.push(paginated_completed_item(
                    thread_id,
                    &turn_id,
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "late-user".to_string(),
                        client_id: None,
                        content: vec![codex_protocol::user_input::UserInput::Text {
                            text: "original".to_string(),
                            text_elements: Vec::new(),
                        }],
                    }),
                ));
                items.push(paginated_completed_item(
                    thread_id,
                    &turn_id,
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "older-user".to_string(),
                        client_id: None,
                        content: vec![codex_protocol::user_input::UserInput::Text {
                            text: "older item".to_string(),
                            text_elements: Vec::new(),
                        }],
                    }),
                ));
            }
            items.push(paginated_turn_completed(&turn_id));
            turn_index += 1;
        }
        store
            .append_items(AppendThreadItemsParams { thread_id, items })
            .await?;
        let frozen = store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?;
        if segment == 19 {
            required_segment = Some(frozen.reference.rollout_path);
        }
    }
    assert_eq!(turn_index, 98);
    let mut root_items = certified_recent_history_checkpoint(codex_home.path()).into_items();
    root_items.push(paginated_completed_item(
        thread_id,
        "turn-91",
        CoreTurnItem::UserMessage(UserMessageItem {
            id: "late-user".to_string(),
            client_id: None,
            content: vec![codex_protocol::user_input::UserInput::Text {
                text: "updated after rotation".to_string(),
                text_elements: Vec::new(),
            }],
        }),
    ));
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: root_items,
        })
        .await?;
    let root = store
        .read_thread(StoreReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await?
        .rollout_path
        .expect("active rollout");
    store.shutdown_thread(thread_id).await?;
    assert!(store.rebuild_history_projection(thread_id).await?);
    assert!(store.has_bounded_history_root_projection(thread_id).await?);

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let first = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(first.data.len(), 7);
    assert_eq!(
        first
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "turn-97", "turn-96", "turn-95", "turn-94", "turn-93", "turn-92", "turn-91"
        ]
    );
    assert!(first.next_cursor.is_some());
    let backwards = first.backwards_cursor.clone().expect("head cursor");

    append_neutral_token_count(&root).await?;
    assert!(!store.has_bounded_history_root_projection(thread_id).await?);

    let cursorless = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    let from_backwards = read_turns_page(
        &mut mcp,
        thread_id,
        Some(backwards),
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(cursorless.data, first.data);
    assert_eq!(cursorless.data, from_backwards.data);
    assert_eq!(cursorless.next_cursor, from_backwards.next_cursor);
    assert!(cursorless.next_cursor.is_some());

    let default_view = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        None,
    )
    .await?;
    assert_eq!(default_view.data.len(), 7);
    assert_eq!(
        default_view
            .data
            .iter()
            .map(|turn| &turn.id)
            .collect::<Vec<_>>(),
        first.data.iter().map(|turn| &turn.id).collect::<Vec<_>>()
    );
    assert_eq!(default_view.next_cursor, from_backwards.next_cursor);
    assert_eq!(
        turn_user_texts(&default_view.data),
        vec!["updated after rotation"]
    );

    let required_segment = required_segment.expect("segment needed by the first page");
    let unavailable = required_segment.with_extension("jsonl.unavailable");
    std::fs::rename(&required_segment, &unavailable)?;
    let missing_request = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: None,
            limit: Some(7),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::NotLoaded),
        })
        .await?;
    let missing = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(missing_request)),
    )
    .await??;
    assert_eq!(missing.error.code, -32603);
    std::fs::rename(&unavailable, &required_segment)?;

    let invalid_cursor_request = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: Some("invalid-cursor".to_string()),
            limit: Some(7),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::NotLoaded),
        })
        .await?;
    let invalid_cursor = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(invalid_cursor_request)),
    )
    .await??;
    assert_eq!(invalid_cursor.error.code, -32600);

    // Simulate an earlier request that had no complete checkpoint and selected the compatibility
    // reader. Its per-process marker must not keep selecting that reader after a rebuild.
    let history_db = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs())
        .thread_history_db_path();
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(history_db),
    )
    .await?;
    sqlx::query("DELETE FROM thread_history_projection_state")
        .execute(&pool)
        .await?;
    pool.close().await;
    assert!(!store.has_bounded_history_root_projection(thread_id).await?);
    let unprojected = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    let unprojected_cursor: Value = serde_json::from_str(
        unprojected
            .backwards_cursor
            .as_deref()
            .expect("compatibility head cursor"),
    )?;
    assert_eq!(unprojected_cursor["turnId"], "turn-97");
    assert!(store.rebuild_history_projection(thread_id).await?);
    assert!(store.has_bounded_history_root_projection(thread_id).await?);
    let after_catchup = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(after_catchup.data, first.data);
    assert_eq!(after_catchup.next_cursor, from_backwards.next_cursor);
    let inherited_items = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-91"),
        None,
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(inherited_items.data.len(), 1);
    assert_eq!(inherited_items.data[0].item.id(), "late-user");
    assert!(matches!(
        &inherited_items.data[0].item.payload,
        ThreadItemPayload::UserMessage { content, .. }
            if matches!(&content[..], [UserInput::Text { text, .. }] if text == "updated after rotation")
    ));
    let older_items = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-91"),
        Some(inherited_items.next_cursor.expect("older item cursor")),
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(older_items.data.len(), 1);
    assert_eq!(older_items.data[0].item.id(), "older-user");
    assert!(older_items.next_cursor.is_none());

    let request = mcp
        .send_thread_items_list_request(ThreadItemsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            turn_id: Some("turn-91".to_string()),
            cursor: Some(ThreadItemsListCursor::Anchor(ThreadItemsListAnchor::Item {
                item_id: "older-user".to_string(),
            })),
            limit: Some(1),
            sort_direction: Some(SortDirection::Desc),
            defer_output: None,
        })
        .await?;
    let anchored: ThreadItemsListResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
    assert_eq!(anchored.data, inherited_items.data);

    append_neutral_token_count(&root).await?;
    assert!(!store.has_bounded_history_root_projection(thread_id).await?);
    let stale_items = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-91"),
        None,
        Some(10),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(
        stale_items
            .data
            .iter()
            .map(|entry| entry.item.id())
            .collect::<Vec<_>>(),
        vec!["late-user", "older-user"]
    );
    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(7),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::NotLoaded),
            }),
            ..Default::default()
        })
        .await?;
    let resumed: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    let initial = resumed.initial_turns_page.expect("initial page");
    assert_eq!(initial.data, first.data);
    assert_eq!(initial.next_cursor, from_backwards.next_cursor);
    let resumed_head = read_turns_page(
        &mut mcp,
        thread_id,
        Some(resumed.turns_backwards_cursor.expect("resume head cursor")),
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(resumed_head.data, first.data);
    assert_eq!(resumed_head.next_cursor, from_backwards.next_cursor);
    append_neutral_token_count(&root).await?;
    assert!(!store.has_bounded_history_root_projection(thread_id).await?);
    let active_page = read_turns_page(
        &mut mcp,
        thread_id,
        None,
        Some(7),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(active_page.data, first.data);
    assert_eq!(active_page.next_cursor, from_backwards.next_cursor);

    Ok(())
}

async fn append_neutral_token_count(root: &Path) -> Result<()> {
    let (lines, _, _) = RolloutRecorder::load_rollout_lines(root).await?;
    let inherited_end = codex_rollout::read_session_meta_line_exact(root)
        .await?
        .meta
        .history_base
        .expect("rotated root has a history base")
        .end_ordinal_exclusive;
    let ordinal = lines
        .iter()
        .filter_map(|line| line.ordinal)
        .max()
        .map_or(inherited_end, |ordinal| (ordinal + 1).max(inherited_end));
    writeln!(
        OpenOptions::new().append(true).open(root)?,
        "{}",
        serde_json::to_string(&RolloutLine {
            timestamp: "2026-11-20T00:00:00Z".to_string(),
            ordinal: Some(ordinal),
            item: RolloutItem::EventMsg(EventMsg::TokenCount(TokenCountEvent {
                info: None,
                rate_limits: None,
            })),
        })?
    )?;
    Ok(())
}

#[tokio::test]
async fn paginated_segmented_history_without_index_returns_latest_five_turns() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let history_db_path = sqlite.thread_history_db_path();
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite: sqlite.clone(),
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Paginated,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;

    for index in 0..8 {
        let turn_id = format!("turn-{index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    paginated_turn_started(&turn_id),
                    paginated_completed_item(
                        thread_id,
                        &turn_id,
                        CoreTurnItem::UserMessage(UserMessageItem {
                            id: format!("user-{index}"),
                            client_id: None,
                            content: vec![codex_protocol::user_input::UserInput::Text {
                                text: format!("user {index}"),
                                text_elements: Vec::new(),
                            }],
                        }),
                    ),
                    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                        content_token_count: None,
                        thread_id,
                        turn_id: turn_id.clone(),
                        item: CoreTurnItem::AgentMessage(AgentMessageItem {
                            file_environment: None,
                            moderation: None,
                            questions: None,
                            id: format!("agent-{index}"),
                            content: vec![AgentMessageContent::Text {
                                text: format!("answer {index}"),
                            }],
                            phase: None,
                            delivery: None,
                            memory_citation: None,
                        }),
                        started_at_ms: match index {
                            4 => Some(40),
                            5 | 6 => None,
                            _ => Some(0),
                        },
                        completed_at_ms: match index {
                            4 | 6 => 0,
                            5 => 51,
                            _ => 1,
                        },
                    })),
                    paginated_turn_completed(&turn_id),
                ],
            })
            .await?;
        if index < 7 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await?;
        }
    }
    // These updates arrive after newer turns complete. Unknown timestamps must not clear known
    // timestamps, and later snapshots must not replace the first known producer timestamp.
    for (index, started_at_ms, completed_at_ms) in [
        (4, None, 41),
        (4, Some(400), 400),
        (4, None, 0),
        (5, Some(50), 500),
        (5, None, 0),
        (6, None, 0),
    ] {
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![RolloutItem::EventMsg(EventMsg::ItemCompleted(
                    ItemCompletedEvent {
                        content_token_count: None,
                        thread_id,
                        turn_id: format!("turn-{index}"),
                        item: CoreTurnItem::AgentMessage(AgentMessageItem {
                            file_environment: None,
                            moderation: None,
                            questions: None,
                            id: format!("agent-{index}"),
                            content: vec![AgentMessageContent::Text {
                                text: if index == 5 {
                                    "answer 5 updated".to_string()
                                } else {
                                    format!("answer {index}")
                                },
                            }],
                            phase: None,
                            delivery: None,
                            memory_citation: None,
                        }),
                        started_at_ms,
                        completed_at_ms,
                    },
                ))],
            })
            .await?;
    }
    store.shutdown_thread(thread_id).await?;
    drop(store);

    let history_db_name = history_db_path
        .file_name()
        .expect("thread history database filename")
        .to_string_lossy();
    for path in [
        history_db_path.clone(),
        history_db_path.with_file_name(format!("{history_db_name}-wal")),
        history_db_path.with_file_name(format!("{history_db_name}-shm")),
    ] {
        if path.exists() {
            std::fs::remove_file(path)?;
        }
    }
    assert!(!history_db_path.exists());

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let first_page = read_turns_page(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        first_page
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-7", "turn-6", "turn-5", "turn-4", "turn-3"]
    );
    assert_eq!(
        turn_user_texts(&first_page.data),
        vec!["user 7", "user 6", "user 5", "user 4", "user 3"]
    );
    assert_eq!(
        turn_agent_texts(&first_page.data),
        vec![
            "answer 7",
            "answer 6",
            "answer 5 updated",
            "answer 4",
            "answer 3",
        ]
    );

    let first_items_page = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-7"),
        /*cursor*/ None,
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(first_items_page.data.len(), 1);
    assert_eq!(first_items_page.data[0].turn_id, "turn-7");
    assert_eq!(first_items_page.data[0].item.id(), "user-7");
    let next_item_cursor = first_items_page
        .next_cursor
        .expect("user item should have an assistant item after it");

    let second_items_page = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-7"),
        Some(next_item_cursor),
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(second_items_page.data.len(), 1);
    assert_eq!(second_items_page.data[0].turn_id, "turn-7");
    assert_eq!(second_items_page.data[0].item.id(), "agent-7");
    assert!(second_items_page.next_cursor.is_none());

    let latest_items_page = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        /*cursor*/ None,
        Some(8),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(
        latest_items_page
            .data
            .iter()
            .map(|entry| {
                (
                    entry.turn_id.as_str(),
                    entry.item.id(),
                    entry.started_at_ms,
                    entry.completed_at_ms,
                )
            })
            .collect::<Vec<_>>(),
        vec![
            ("turn-7", "agent-7", Some(0), Some(1)),
            ("turn-7", "user-7", Some(0), Some(1)),
            ("turn-6", "agent-6", None, None),
            ("turn-6", "user-6", Some(0), Some(1)),
            ("turn-5", "agent-5", Some(50), Some(51)),
            ("turn-5", "user-5", Some(0), Some(1)),
            ("turn-4", "agent-4", Some(40), Some(41)),
            ("turn-4", "user-4", Some(0), Some(1)),
        ]
    );
    assert_eq!(
        latest_items_page.data,
        first_page
            .data
            .iter()
            .take(4)
            .flat_map(|turn| {
                turn.items.iter().rev().cloned().map(move |item| {
                    let (started_at_ms, completed_at_ms) = match item.id() {
                        "agent-4" => (Some(40), Some(41)),
                        "agent-5" => (Some(50), Some(51)),
                        "agent-6" => (None, None),
                        _ => (Some(0), Some(1)),
                    };
                    ThreadItemEntry {
                        turn_id: turn.id.clone(),
                        item,
                        output_deferred: false,
                        started_at_ms,
                        completed_at_ms,
                    }
                })
            })
            .collect::<Vec<_>>()
    );
    let global_items_cursor = latest_items_page
        .next_cursor
        .expect("latest global item page should have a cursor");
    let filtered_items_page = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-3"),
        Some(global_items_cursor),
        Some(2),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(
        filtered_items_page
            .data
            .iter()
            .map(|entry| (entry.turn_id.as_str(), entry.item.id()))
            .collect::<Vec<_>>(),
        vec![("turn-3", "agent-3"), ("turn-3", "user-3")]
    );

    let anchor_params = ThreadItemsListParams {
        thread_id: thread_id.to_string(),
        defer_images: false,
        defer_output: None,
        turn_id: Some("turn-4".to_string()),
        cursor: None,
        limit: Some(1),
        sort_direction: None,
    };
    for direction in [None, Some(SortDirection::Desc)] {
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                limit: Some(10),
                sort_direction: direction,
                ..anchor_params.clone()
            })
            .await?;
        let ordinary: ThreadItemsListResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
        assert_eq!(ordinary.data.len(), 2);
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                cursor: Some(ThreadItemsListCursor::Anchor(ThreadItemsListAnchor::Item {
                    item_id: ordinary.data[0].item.id().to_string(),
                })),
                sort_direction: direction,
                ..anchor_params.clone()
            })
            .await?;
        let anchored: ThreadItemsListResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
        assert_eq!(anchored.data, ordinary.data[1..]);
        assert_eq!(anchored.next_cursor, None);
    }
    for (turn_id, item_id, message) in [
        (
            None,
            "user-4",
            "turnId is required when cursor is an item anchor",
        ),
        (
            Some(""),
            "user-4",
            "turnId is required when cursor is an item anchor",
        ),
        (Some("turn-4"), "", "item anchor must not be empty"),
        (
            Some("turn-4"),
            "missing",
            "invalid cursor: anchor item is no longer present",
        ),
        (
            Some("turn-4"),
            "user-7",
            "invalid cursor: anchor item is no longer present",
        ),
    ] {
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                turn_id: turn_id.map(str::to_string),
                cursor: Some(ThreadItemsListCursor::Anchor(ThreadItemsListAnchor::Item {
                    item_id: item_id.to_string(),
                })),
                ..anchor_params.clone()
            })
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(request)),
        )
        .await??;
        assert_eq!(
            (error.error.code, error.error.message.as_str()),
            (-32602, message)
        );
    }

    let second_page = read_turns_page(
        &mut mcp,
        thread_id,
        first_page.next_cursor.clone(),
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        second_page
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-2", "turn-1", "turn-0"]
    );
    assert!(second_page.next_cursor.is_none());

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(5),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        turns_backwards_cursor,
        items_backwards_cursor,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    assert!(thread.turns.is_empty());
    let resumed_page = initial_turns_page.expect("resume should return the latest five turns");
    assert_eq!(resumed_page.data, first_page.data);
    let turns_backwards_cursor = turns_backwards_cursor.expect("unprojected turn head cursor");
    let items_backwards_cursor = items_backwards_cursor.expect("unprojected item head cursor");
    let resumed_head_turns = read_turns_page(
        &mut mcp,
        thread_id,
        Some(turns_backwards_cursor),
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(resumed_head_turns.data[0].id, "turn-7");
    let resumed_head_items = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        Some(items_backwards_cursor),
        Some(1),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(resumed_head_items.data[0].turn_id, "turn-7");
    assert_eq!(resumed_head_items.data[0].item.id(), "agent-7");

    let post_resume_page = read_turns_page(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(post_resume_page.data, first_page.data);
    assert_eq!(post_resume_page.next_cursor, first_page.next_cursor);

    let projection_state =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let projection_inspector = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(projection_state),
    );
    timeout(DEFAULT_READ_TIMEOUT, async {
        loop {
            if projection_inspector
                .has_history_projection(thread_id)
                .await
                .expect("inspect rebuilt projection")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await?;
    // A cursor from the rebuilt index must override this process's earlier fallback read.
    let indexed_items = projection_inspector
        .list_items(StoreListItemsParams {
            thread_id,
            turn_id: Some("turn-7".to_string()),
            item_ids: None,
            include_archived: true,
            position: None,
            page_size: 1,
            sort_direction: StoreSortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await?;
    let continued_with_indexed_cursor = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-7"),
        Some(indexed_items.next_cursor.expect("indexed next-item cursor")),
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(continued_with_indexed_cursor.data, second_items_page.data);
    let indexed_latest_items = projection_inspector
        .list_items(StoreListItemsParams {
            thread_id,
            turn_id: None,
            item_ids: None,
            include_archived: true,
            position: None,
            page_size: 8,
            sort_direction: StoreSortDirection::Desc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await?;
    let continued_with_indexed_head = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        Some(
            indexed_latest_items
                .backwards_cursor
                .expect("indexed item head cursor"),
        ),
        Some(8),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(continued_with_indexed_head.data, latest_items_page.data);
    drop(projection_inspector);

    let saved_fallback_cursor = first_page
        .next_cursor
        .clone()
        .expect("fallback first page should have an older cursor");
    drop(mcp);
    let mut restarted = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let continued_after_restart = read_turns_page(
        &mut restarted,
        thread_id,
        Some(saved_fallback_cursor),
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        continued_after_restart
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-2", "turn-1", "turn-0"]
    );
    drop(restarted);
    let mut indexed_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let indexed_after_restart = read_turns_page(
        &mut indexed_server,
        thread_id,
        /*cursor*/ None,
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(indexed_after_restart.data, first_page.data);
    let indexed_items_after_restart = read_items_page(
        &mut indexed_server,
        thread_id,
        /*turn_id*/ None,
        /*cursor*/ None,
        Some(8),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(indexed_items_after_restart.data, latest_items_page.data);
    assert!(
        indexed_after_restart
            .next_cursor
            .as_deref()
            .is_some_and(|cursor| cursor.contains("rolloutOrdinal")),
        "a fresh process should use the atomically published SQLite projection"
    );

    Ok(())
}

#[tokio::test]
async fn paginated_resume_without_index_does_not_open_obsolete_predecessor() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let history_db_path = sqlite.thread_history_db_path();
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Paginated,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;

    let mut oldest_segment = None;
    for index in 0..8 {
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![RolloutItem::EventMsg(EventMsg::AgentMessage(
                    AgentMessageEvent {
                        file_environment: None,
                        moderation: None,
                        questions: None,
                        message: format!("obsolete {index}"),
                        phase: None,
                        delivery: None,
                        memory_citation: None,
                    },
                ))],
            })
            .await?;
        let frozen = store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?;
        oldest_segment.get_or_insert(frozen.reference.rollout_path);
    }
    let mut latest = certified_recent_history_checkpoint(codex_home.path()).into_items();
    latest.extend([
        paginated_turn_started("latest-turn"),
        paginated_completed_item(
            thread_id,
            "latest-turn",
            CoreTurnItem::UserMessage(UserMessageItem {
                id: "latest-user".to_string(),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: "latest user".to_string(),
                    text_elements: Vec::new(),
                }],
            }),
        ),
        paginated_completed_item(
            thread_id,
            "latest-turn",
            CoreTurnItem::AgentMessage(AgentMessageItem {
                file_environment: None,
                moderation: None,
                questions: None,
                id: "latest-agent".to_string(),
                content: vec![AgentMessageContent::Text {
                    text: "latest answer".to_string(),
                }],
                phase: None,
                delivery: None,
                memory_citation: None,
            }),
        ),
        paginated_turn_completed("latest-turn"),
    ]);
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: latest,
        })
        .await?;
    store.shutdown_thread(thread_id).await?;
    drop(store);

    let history_db_name = history_db_path
        .file_name()
        .expect("thread history database filename")
        .to_string_lossy();
    for path in [
        history_db_path.clone(),
        history_db_path.with_file_name(format!("{history_db_name}-wal")),
        history_db_path.with_file_name(format!("{history_db_name}-shm")),
    ] {
        if path.exists() {
            std::fs::remove_file(path)?;
        }
    }
    let oldest_segment = oldest_segment.expect("oldest predecessor");
    let unavailable = oldest_segment.with_extension("jsonl.unavailable");
    std::fs::rename(oldest_segment.as_path(), unavailable.as_path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(1),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        turns_backwards_cursor,
        items_backwards_cursor,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    assert!(thread.turns.is_empty());
    let page = initial_turns_page.expect("bounded initial page");
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].id, "latest-turn");
    assert!(turns_backwards_cursor.is_some());
    assert!(items_backwards_cursor.is_some());

    std::fs::rename(unavailable, oldest_segment)?;
    Ok(())
}

#[tokio::test]
async fn thread_turns_list_can_page_backward_and_forward() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "first",
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let rollout_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    append_user_message(rollout_path.as_path(), "2025-01-05T12:01:00Z", "second")?;
    append_user_message(rollout_path.as_path(), "2025-01-05T12:02:00Z", "third")?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: None,
            limit: Some(2),
            sort_direction: Some(SortDirection::Desc),
            items_view: None,
        })
        .await?;
    let TurnsPage {
        data,
        next_cursor,
        backwards_cursor,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(turn_user_texts(&data), vec!["third", "second"]);
    assert!(
        data.iter()
            .all(|turn| turn.items_view == TurnItemsView::Summary)
    );
    let next_cursor = next_cursor.expect("expected nextCursor for older turns");
    let backwards_cursor = backwards_cursor.expect("expected backwardsCursor for newest turn");

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: Some(next_cursor),
            limit: Some(10),
            sort_direction: Some(SortDirection::Desc),
            items_view: None,
        })
        .await?;
    let TurnsPage { data, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(turn_user_texts(&data), vec!["first"]);

    append_user_message(rollout_path.as_path(), "2025-01-05T12:03:00Z", "fourth")?;

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: Some(backwards_cursor),
            limit: Some(10),
            sort_direction: Some(SortDirection::Asc),
            items_view: None,
        })
        .await?;
    let TurnsPage { data, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(turn_user_texts(&data), vec!["third", "fourth"]);

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_pages_complete_turns_across_rollout_segments() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        /*state_db*/ None,
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![RolloutItem::EventMsg(EventMsg::AgentMessage(
                AgentMessageEvent {
                    file_environment: None,
                    moderation: None,
                    questions: None,
                    message: "must not be read".to_string(),
                    phase: None,
                    delivery: None,
                    memory_citation: None,
                },
            ))],
        })
        .await?;
    let malformed_segment = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await?
        .reference
        .rollout_path;
    for _ in 0..2 {
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?;
    }
    let mut recent_items = certified_recent_history_checkpoint(codex_home.path()).into_items();
    recent_items.extend([
        paginated_turn_started("previous-turn"),
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "previous user".to_string(),
            ..Default::default()
        })),
        RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
            file_environment: None,
            moderation: None,
            questions: None,
            message: "previous answer".to_string(),
            phase: None,
            delivery: None,
            memory_citation: None,
        })),
        paginated_turn_completed("previous-turn"),
        paginated_turn_started("latest-turn"),
        RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "latest user".to_string(),
            ..Default::default()
        })),
    ]);
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: recent_items,
        })
        .await?;
    // Keep the split turn inside the shipped five-segment fallback window. A projection may span
    // arbitrary history, but an unprojected normal read must not open a sixth predecessor.
    for _ in 0..3 {
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?;
    }
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                    file_environment: None,
                    moderation: None,
                    questions: None,
                    message: "latest answer".to_string(),
                    phase: None,
                    delivery: None,
                    memory_citation: None,
                })),
                paginated_turn_completed("latest-turn"),
            ],
        })
        .await?;
    store.shutdown_thread(thread_id).await?;
    writeln!(
        OpenOptions::new().append(true).open(malformed_segment)?,
        "{{malformed rollout line"
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build()
        .await?;
    timeout(DEFAULT_READ_TIMEOUT, mcp.initialize()).await??;

    let TurnsPage {
        data,
        next_cursor,
        backwards_cursor,
    } = read_turns_page(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(
        data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
        vec!["latest-turn"]
    );
    assert_eq!(turn_user_texts(&data), vec!["latest user"]);
    assert_eq!(turn_agent_texts(&data), vec!["latest answer"]);
    let next_cursor = next_cursor.expect("older referenced history should have a cursor");
    let backwards_cursor =
        backwards_cursor.expect("the latest referenced turn should have a backwards cursor");

    let TurnsPage { data, .. } = read_turns_page(
        &mut mcp,
        thread_id,
        Some(backwards_cursor),
        Some(1),
        SortDirection::Asc,
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(
        data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
        vec!["latest-turn"]
    );

    let TurnsPage { data, .. } = read_turns_page(
        &mut mcp,
        thread_id,
        Some(next_cursor),
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(
        data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
        vec!["previous-turn"]
    );
    assert_eq!(turn_user_texts(&data), vec!["previous user"]);
    assert_eq!(turn_agent_texts(&data), vec!["previous answer"]);

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let fork_response: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(fork_id)),
    )
    .await??;
    let ThreadForkResponse { thread: fork, .. } = to_response::<ThreadForkResponse>(fork_response)?;
    assert!(fork.turns.is_empty());
    let fork_path = fork.path.as_ref().expect("fork should have a rollout path");
    let fork_physical_items = RolloutRecorder::load_rollout_items(fork_path.as_path())
        .await?
        .0;
    assert!(matches!(
        fork_physical_items.as_slice(),
        [
            RolloutItem::SessionMeta(_),
            RolloutItem::RolloutReference(_),
            RolloutItem::Compacted(compacted),
            RolloutItem::EventMsg { event: EventMsg::ThreadSettingsApplied(_), .. },
            RolloutItem::EventMsg { event: EventMsg::TokenCount(_), .. }
        ] if compacted.segment_state_checkpoint.is_some()
    ));
    assert!(
        !std::fs::read_to_string(fork_path.as_path())?.contains("latest user"),
        "forked rollout must not copy inherited source messages"
    );
    let fork_thread_id = codex_protocol::ThreadId::from_string(&fork.id)?;
    let TurnsPage {
        data, next_cursor, ..
    } = read_turns_page(
        &mut mcp,
        fork_thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(
        data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
        vec!["latest-turn"]
    );
    assert_eq!(turn_user_texts(&data), vec!["latest user"]);
    assert_eq!(turn_agent_texts(&data), vec!["latest answer"]);
    assert!(next_cursor.is_some());

    Ok(())
}

#[tokio::test]
async fn rotated_legacy_fork_turns_list_preserves_inherited_parent_turns() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
    let create_params = |thread_id: codex_protocol::ThreadId,
                         forked_from_id: Option<codex_protocol::ThreadId>| {
        CreateThreadParams {
            last_inherited_turn_id: None,
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id,
            parent_thread_id: None,
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        }
    };

    let parent_id = codex_protocol::ThreadId::new();
    store.create_thread(create_params(parent_id, None)).await?;
    store
        .persist_thread(parent_id, PersistContext::Standard)
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id: parent_id,
            items: vec![
                paginated_turn_started("inherited-parent-turn"),
                RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                    message: "inherited parent user".to_string(),
                    ..Default::default()
                })),
                RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                    file_environment: None,
                    moderation: None,
                    questions: None,
                    message: "inherited parent answer".to_string(),
                    phase: None,
                    delivery: None,
                    memory_citation: None,
                })),
                paginated_turn_completed("inherited-parent-turn"),
            ],
        })
        .await?;
    let inherited_parent = store
        .freeze_thread_segment(parent_id, FreezeRolloutSegmentParams::snapshot())
        .await?
        .reference;

    let mut child_ids = Vec::new();
    for forked_from_id in [Some(parent_id), None] {
        let child_id = codex_protocol::ThreadId::new();
        store
            .create_thread(create_params(child_id, forked_from_id))
            .await?;
        store
            .persist_thread(child_id, PersistContext::Standard)
            .await?;
        store
            .append_items(AppendThreadItemsParams {
                thread_id: child_id,
                items: vec![RolloutItem::RolloutReference(inherited_parent.clone())],
            })
            .await?;
        store
            .freeze_thread_segment(child_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?;
        store.shutdown_thread(child_id).await?;
        child_ids.push(child_id);
    }
    store.shutdown_thread(parent_id).await?;

    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    for child_id in child_ids {
        let TurnsPage { data, .. } = read_turns_page(
            &mut app_server,
            child_id,
            /*cursor*/ None,
            Some(1),
            SortDirection::Desc,
            Some(TurnItemsView::Full),
        )
        .await?;

        assert_eq!(
            data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
            vec!["inherited-parent-turn"],
            "an empty child-local projection must not hide an inherited parent turn after rotation"
        );
        assert_eq!(turn_user_texts(&data), vec!["inherited parent user"]);
        assert_eq!(turn_agent_texts(&data), vec!["inherited parent answer"]);
    }

    Ok(())
}

#[tokio::test]
async fn frodex_running_legacy_resume_returns_newest_five_segments_only() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        /*state_db*/ None,
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![RolloutItem::EventMsg(EventMsg::AgentMessage(
                AgentMessageEvent {
                    file_environment: None,
                    moderation: None,
                    questions: None,
                    message: "must not be read".to_string(),
                    phase: None,
                    delivery: None,
                    memory_citation: None,
                },
            ))],
        })
        .await?;
    let malformed_segment = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await?
        .reference
        .rollout_path;

    for index in 0..8 {
        let turn_id = format!("turn-{index}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    paginated_turn_started(&turn_id),
                    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                        message: format!("user {index}"),
                        ..Default::default()
                    })),
                    RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                        file_environment: None,
                        moderation: None,
                        questions: None,
                        message: format!("answer {index}"),
                        phase: None,
                        delivery: None,
                        memory_citation: None,
                    })),
                    paginated_turn_completed(&turn_id),
                ],
            })
            .await?;
        if index < 7 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await?;
        }
    }
    store.shutdown_thread(thread_id).await?;
    writeln!(
        OpenOptions::new().append(true).open(malformed_segment)?,
        "{{malformed rollout line"
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let initial_resume = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(initial_resume)).await??;

    let direct_items = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-7"),
        /*cursor*/ None,
        Some(20),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(direct_items.data.len(), 2);
    assert!(
        direct_items
            .data
            .iter()
            .all(|item| item.turn_id == "turn-7")
    );

    let expected_page = read_turns_page(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        expected_page
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-7", "turn-6", "turn-5", "turn-4", "turn-3"]
    );
    let newest_turn = &expected_page.data[0];
    let newest_items = read_items_page(
        &mut mcp,
        thread_id,
        Some(newest_turn.id.as_str()),
        /*cursor*/ None,
        Some(20),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(
        newest_items.data,
        newest_turn
            .items
            .iter()
            .cloned()
            .map(|item| ThreadItemEntry {
                turn_id: newest_turn.id.clone(),
                item,
                output_deferred: false,
                started_at_ms: None,
                completed_at_ms: None,
            })
            .collect::<Vec<_>>(),
        "thread/items/list must preserve the IDs already returned for a bounded Legacy turn"
    );
    // The initial Desktop request remains bounded to five segments. An explicit cursor may page
    // farther back, and corruption outside the initial window is reported only when the client
    // reaches it.
    let older_cursor = expected_page
        .next_cursor
        .clone()
        .expect("bounded latest history advertises explicit older paging");
    let older_page = read_turns_page(
        &mut mcp,
        thread_id,
        Some(older_cursor),
        Some(5),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        older_page
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-2", "turn-1", "turn-0"]
    );
    let corrupt_cursor = older_page
        .next_cursor
        .expect("the malformed predecessor remains beyond the valid older page");
    let corrupt_request_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: Some(corrupt_cursor),
            limit: Some(5),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Full),
        })
        .await?;
    let corrupt_error: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(corrupt_request_id)),
    )
    .await??;
    assert!(
        corrupt_error.error.message.contains("invalid record")
            || corrupt_error
                .error
                .message
                .contains("anchor turn is no longer present"),
        "the cursor beyond the last valid page must fail explicitly: {corrupt_error:?}"
    );

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(5),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;

    assert!(thread.turns.is_empty());
    assert_eq!(initial_turns_page, Some(expected_page));
    Ok(())
}

#[tokio::test]
async fn frodex_thread_turns_list_stays_bounded_with_258_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH + 2,
        /*expected_error*/ None,
    )
    .await
}

#[tokio::test]
async fn frodex_thread_turns_list_stays_bounded_with_512_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        /*segment_count*/ 512, /*expected_error*/ None,
    )
    .await
}

#[tokio::test]
async fn frodex_thread_turns_list_stays_bounded_with_513_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        /*segment_count*/ 513, /*expected_error*/ None,
    )
    .await
}

#[tokio::test]
async fn frodex_thread_turns_list_stays_bounded_with_1025_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        /*segment_count*/ 1025, /*expected_error*/ None,
    )
    .await
}

#[tokio::test]
async fn frodex_thread_turns_list_stays_bounded_with_4097_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        /*segment_count*/ 4097, /*expected_error*/ None,
    )
    .await
}

#[tokio::test]
#[ignore = "manual five-figure same-thread segment scaling validation"]
async fn frodex_thread_turns_list_stays_bounded_with_10001_segments() -> Result<()> {
    assert_thread_turns_list_same_thread_segment_limit(
        /*segment_count*/ 10001, /*expected_error*/ None,
    )
    .await
}

async fn assert_thread_turns_list_same_thread_segment_limit(
    segment_count: usize,
    expected_error: Option<&str>,
) -> Result<()> {
    let read_timeout = if segment_count >= 4_096 {
        DEFAULT_READ_TIMEOUT.saturating_mul(12)
    } else {
        DEFAULT_READ_TIMEOUT
    };
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    // Measure the Legacy reader, not the blocking conversion before a default first read.
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let segment_ids = (0..segment_count)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let active_path = rollout_path(
        codex_home.path(),
        "2026-08-03T00-00-00",
        thread_id.to_string().as_str(),
    );
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, segment_id)| {
            if index + 1 == segment_count {
                active_path.clone()
            } else {
                codex_home
                    .path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(thread_id.to_string())
                    .join(segment_id.to_string())
                    .join(active_path.file_name().expect("active rollout filename"))
            }
        })
        .collect::<Vec<_>>();

    for index in 0..segment_count {
        let mut items = vec![RolloutItem::SessionMeta(Box::new(SessionMetaLine {
            meta: SessionMeta {
                session_id: thread_id.into(),
                id: thread_id,
                segment_id: Some(segment_ids[index]),
                timestamp: "2026-08-03T00:00:00Z".to_string(),
                cwd: codex_home.path().to_path_buf(),
                originator: "same-thread-reference-test".to_string(),
                cli_version: "0.147.0-alpha.4".to_string(),
                source: ProtocolSessionSource::Cli,
                model_provider: Some("mock_provider".to_string()),
                history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
                ..SessionMeta::default()
            },
            git: None,
        }))];
        if let Some(previous_index) = index.checked_sub(1) {
            items.push(RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_path: paths[previous_index].clone(),
                thread_id: Some(thread_id),
                rollout_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[previous_index]),
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }));
        }
        if index + 1 == paths.len() {
            items.extend(certified_recent_history_checkpoint(codex_home.path()).into_items());
        }
        let turn_id = format!("turn-{index}");
        items.extend([
            paginated_turn_started(turn_id.as_str()),
            RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                message: format!("user {index}"),
                ..Default::default()
            })),
            RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                file_environment: None,
                moderation: None,
                questions: None,
                message: format!("answer {index}"),
                phase: None,
                delivery: None,
                memory_citation: None,
            })),
            paginated_turn_completed(turn_id.as_str()),
        ]);

        let base_ordinal = u64::try_from(index)? * 8;
        let records = items
            .into_iter()
            .enumerate()
            .map(|(item_index, item)| {
                serde_json::to_string(&RolloutLine {
                    timestamp: "2026-08-03T00:00:00Z".to_string(),
                    ordinal: Some(base_ordinal + u64::try_from(item_index).expect("item ordinal")),
                    item,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(parent) = paths[index].parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(paths[index].as_path(), format!("{}\n", records.join("\n")))?;
    }

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let request_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: None,
            limit: Some(1),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Summary),
        })
        .await?;
    if let Some(expected_error) = expected_error {
        let error: JSONRPCError = timeout(
            read_timeout,
            mcp.read_stream_until_error_message(RequestId::Integer(request_id)),
        )
        .await??;
        assert!(
            error.error.message.contains(expected_error),
            "unexpected error: {}",
            error.error.message
        );
        return Ok(());
    }

    let TurnsPage { data, .. } = timeout(read_timeout, mcp.read_response(request_id)).await??;
    let newest_index = segment_count - 1;
    assert_eq!(
        data.iter().map(|turn| turn.id.as_str()).collect::<Vec<_>>(),
        vec![format!("turn-{newest_index}")]
    );
    assert_eq!(turn_user_texts(&data), vec![format!("user {newest_index}")]);
    assert_eq!(
        turn_agent_texts(&data),
        vec![format!("answer {newest_index}")]
    );
    Ok(())
}

// LOAD BEARING: normal Frodex history APIs MUST NOT open the sixth-newest rollout segment.
// Removing this bound made Desktop "Continue in new chat" take tens of seconds on long threads.
#[tokio::test]
async fn frodex_history_apis_ignore_deleted_sixth_segment() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let segment_ids = (0..codex_rollout::FRODEX_RECENT_ROLLOUT_SEGMENTS + 1)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let active_path = rollout_path(
        codex_home.path(),
        "2026-08-11T00-00-00",
        thread_id.to_string().as_str(),
    );
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, segment_id)| {
            if index + 1 == segment_ids.len() {
                active_path.clone()
            } else {
                codex_home
                    .path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(thread_id.to_string())
                    .join(segment_id.to_string())
                    .join(active_path.file_name().expect("active rollout filename"))
            }
        })
        .collect::<Vec<_>>();

    for index in 0..paths.len() {
        let mut items = vec![RolloutItem::SessionMeta(Box::new(SessionMetaLine {
            meta: SessionMeta {
                session_id: thread_id.into(),
                id: thread_id,
                segment_id: Some(segment_ids[index]),
                timestamp: "2026-08-11T00:00:00Z".to_string(),
                cwd: codex_home.path().to_path_buf(),
                originator: "frodex-five-segment-test".to_string(),
                cli_version: "test".to_string(),
                source: ProtocolSessionSource::Cli,
                model_provider: Some("mock_provider".to_string()),
                history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
                ..SessionMeta::default()
            },
            git: None,
        }))];
        if let Some(previous_index) = index.checked_sub(1) {
            items.push(RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_path: paths[previous_index].clone(),
                thread_id: Some(thread_id),
                rollout_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[previous_index]),
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }));
        }
        if index + 1 == paths.len() {
            items.extend(certified_recent_history_checkpoint(codex_home.path()).into_items());
        }
        let turn_id = format!("turn-{index}");
        items.extend([
            paginated_turn_started(turn_id.as_str()),
            RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                message: format!("user {index}"),
                ..Default::default()
            })),
            RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                file_environment: None,
                moderation: None,
                questions: None,
                message: format!("answer {index}"),
                phase: None,
                delivery: None,
                memory_citation: None,
            })),
            paginated_turn_completed(turn_id.as_str()),
        ]);
        let records = items
            .into_iter()
            .map(|item| {
                serde_json::to_string(&RolloutLine {
                    timestamp: "2026-08-11T00:00:00Z".to_string(),
                    ordinal: None,
                    item,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(parent) = paths[index].parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(paths[index].as_path(), format!("{}\n", records.join("\n")))?;
    }
    std::fs::remove_file(paths[0].as_path())?;

    let expected_user_texts = (1..=5)
        .map(|index| format!("user {index}"))
        .collect::<Vec<_>>();
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(turn_user_texts(&thread.turns), expected_user_texts);

    let turns_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: None,
            limit: Some(100),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Full),
        })
        .await?;
    let TurnsPage {
        data, next_cursor, ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turns_id)).await??;
    assert_eq!(
        turn_user_texts(&data),
        expected_user_texts
            .iter()
            .rev()
            .cloned()
            .collect::<Vec<_>>()
    );
    assert_eq!(next_cursor, None);

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    assert_eq!(turn_user_texts(&thread.turns), expected_user_texts);

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
    assert!(thread.turns.is_empty());

    let complete_fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread_id.to_string(),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(complete_fork_id)).await??;
    assert_eq!(turn_user_texts(&thread.turns), expected_user_texts);

    let side_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread_id.to_string(),
            ephemeral: true,
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(side_id)).await??;
    assert!(thread.ephemeral);
    assert!(thread.turns.is_empty());
    Ok(())
}

#[tokio::test]
async fn segmented_legacy_index_preserves_full_items_cursors_and_restart() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
    store
        .create_thread(CreateThreadParams {
            last_inherited_turn_id: None,
            attached_thread: false,
            creator_user_id: None,
            creator_account_id: None,
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: Some(codex_protocol::ThreadId::new()),
            parent_thread_id: None,
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;

    let mut oldest_segment_path = None;
    let active_path = store.live_rollout_path(thread_id).await?;
    for (index, text) in ["first", "second", "third", "fourth"].iter().enumerate() {
        let turn_id = format!("{text}-turn");
        let mut items = Vec::new();
        if *text != "second" {
            items.push(paginated_turn_started(&turn_id));
        }
        if *text == "third" {
            items.push(RolloutItem::Compacted(Box::new(CompactedItem {
                compaction_response_id: None,
                guardian_history: None,
                latest_token_usage_record: None,
                message: "indexed Legacy resume checkpoint".to_string(),
                replacement_history: Some(Vec::new()),
                retained_context: None,
                retained_context_replay: None,
                mcp_resource_origins: None,
                window_number: Some(1),
                first_window_id: None,
                previous_window_id: None,
                window_id: None,
                resume_metadata: None,
                segment_state_checkpoint: None,
            })));
            items.push(RolloutItem::TurnContext(TurnContextItem {
                turn_id: Some(turn_id.clone()),
                root_turn_id: None,
                direct_only_tool_namespaces: None,
                disabled_plugin_ids: None,
                cyber_access_program: None,
                cwd: codex_home.path().abs(),
                approval_policy: AskForApproval::Never,
                approvals_reviewer: None,
                permission_profile: PermissionProfile::read_only(),
                active_permission_profile: None,
                model: "mock-model".to_string(),
                comp_hash: None,
                collaboration_mode: None,
                multi_agent_version: None,
                realtime_active: None,
                effort: None,
                service_tier: None,
                model_profile: None,
                summary: Some(ReasoningSummary::Auto),
            }));
        }
        items.extend([
            RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                message: (*text).to_string(),
                ..Default::default()
            })),
            RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                file_environment: None,
                moderation: None,
                questions: None,
                message: format!("{text} answer"),
                phase: None,
                delivery: None,
                memory_citation: None,
            })),
        ]);
        if *text == "fourth" {
            items.push(RolloutItem::InterAgentCommunication(
                InterAgentCommunication::new(
                    AgentPath::try_from("/root/worker").expect("valid worker agent path"),
                    AgentPath::root(),
                    Vec::new(),
                    "worker completed".to_string(),
                    /*trigger_turn*/ false,
                ),
            ));
        }
        if *text != "second" {
            items.push(paginated_turn_completed(&turn_id));
        }
        store
            .append_items(AppendThreadItemsParams { thread_id, items })
            .await?;
        if index < 2 {
            let frozen = store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await?;
            if index == 0 {
                oldest_segment_path = Some(frozen.reference.rollout_path);
            }
        }
    }
    store.shutdown_thread(thread_id).await?;
    let excluded_historical_event = RolloutLine {
        timestamp: "2026-08-03T00:00:00Z".to_string(),
        ordinal: None,
        item: RolloutItem::EventMsg(EventMsg::CollabAgentSpawnEnd(CollabAgentSpawnEndEvent {
            call_id: "historically-excluded-spawn".to_string(),
            completed_at_ms: 0,
            sender_thread_id: thread_id,
            new_thread_id: Some(codex_protocol::ThreadId::new()),
            new_agent_nickname: None,
            new_agent_role: None,
            prompt: "historical transient event".to_string(),
            model: "mock-model".to_string(),
            reasoning_effort: ReasoningEffort::Medium,
            status: CoreAgentStatus::Completed(None),
        })),
    };
    writeln!(
        OpenOptions::new().append(true).open(&active_path)?,
        "{}",
        serde_json::to_string(&excluded_historical_event)?
    )?;
    store.discard_segmented_legacy_projection(thread_id).await?;
    let indexed_page_params = || StoreListTurnsParams {
        thread_id,
        include_archived: true,
        cursor: None,
        page_size: 2,
        sort_direction: StoreSortDirection::Desc,
        items_view: StoredTurnItemsView::Summary,
    };
    assert!(
        store
            .list_existing_segmented_legacy_turns(indexed_page_params())
            .await?
            .is_none()
    );

    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let initial_resume_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(1),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        ..
    } = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_response(initial_resume_id),
    )
    .await??;
    assert!(thread.turns.is_empty());
    let bounded_page = initial_turns_page.expect("Legacy resume returns the requested latest page");
    assert_eq!(turn_user_texts(&bounded_page.data), vec!["fourth"]);
    assert!(
        store
            .list_existing_segmented_legacy_turns(indexed_page_params())
            .await?
            .is_none(),
        "the latest Legacy page must not synchronously backfill complete history"
    );

    let second_page = read_turns_page(
        &mut app_server,
        thread_id,
        bounded_page.next_cursor.clone(),
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(turn_user_texts(&second_page.data), vec!["third"]);
    assert!(
        store
            .list_existing_segmented_legacy_turns(indexed_page_params())
            .await?
            .is_some(),
        "an explicit older Legacy page backfills the complete history index"
    );
    let third_page = read_turns_page(
        &mut app_server,
        thread_id,
        second_page.next_cursor,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(turn_user_texts(&third_page.data), vec!["second"]);
    assert!(third_page.data[0].id.starts_with("rollout-"));
    let bounded_page_again = read_turns_page(
        &mut app_server,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(bounded_page_again.data)?,
        serde_json::to_value(&bounded_page.data)?,
        "indexing older Legacy turns must not rewrite an already displayed latest turn"
    );
    let canonical_read_id = app_server
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_response(canonical_read_id),
    )
    .await??;
    let canonical_latest_turn = thread
        .turns
        .last()
        .expect("full Legacy replay includes the newest turn")
        .clone();
    let canonical_implicit_turn = thread
        .turns
        .iter()
        .find(|turn| turn_user_texts(std::slice::from_ref(*turn)) == vec!["second"])
        .expect("full Legacy replay includes the historical implicit turn")
        .clone();
    assert!(canonical_implicit_turn.id.starts_with("rollout-"));

    drop(app_server);
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let indexed_resume_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(2),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        ..
    } = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_response(indexed_resume_id),
    )
    .await??;
    assert!(thread.turns.is_empty());
    let latest_page =
        initial_turns_page.expect("projected Legacy resume returns the complete indexed page");
    assert_eq!(turn_user_texts(&latest_page.data), vec!["fourth", "third"]);
    let hot_resume_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(2),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        initial_turns_page, ..
    } = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_response(hot_resume_id),
    )
    .await??;
    let hot_resume_page =
        initial_turns_page.expect("running Legacy resume preserves its indexed history");
    assert_eq!(
        serde_json::to_value(&hot_resume_page.data)?,
        serde_json::to_value(&latest_page.data)?,
        "a hot indexed Legacy resume must preserve cold-resume item identifiers"
    );
    let hot_list_page = read_turns_page(
        &mut app_server,
        thread_id,
        /*cursor*/ None,
        Some(2),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(&hot_list_page.data)?,
        serde_json::to_value(&latest_page.data)?,
        "a running indexed Legacy thread must not revert to bounded synthetic item identifiers"
    );
    assert_eq!(
        latest_page.data[0].id, canonical_latest_turn.id,
        "indexed Legacy history must preserve the canonical full-replay implicit turn ID"
    );
    assert_eq!(
        serde_json::to_value(&latest_page.data[0].items)?,
        serde_json::to_value(&canonical_latest_turn.items)?,
        "indexed Legacy history must preserve every canonical implicit-turn item"
    );
    assert_eq!(
        turn_agent_texts(&latest_page.data),
        vec!["fourth answer", "third answer"]
    );
    let item_ids = latest_page
        .data
        .iter()
        .flat_map(|turn| turn.items.iter().map(ThreadItem::id))
        .collect::<Vec<_>>();
    assert_eq!(
        item_ids,
        vec!["item-7", "item-8", "item-9", "item-5", "item-6"]
    );
    assert!(matches!(
        &latest_page.data[0].items[2].payload,
        ThreadItemPayload::InterAgentCommunication { communication, .. }
            if communication.content == "worker completed"
    ));

    let older_page = read_turns_page(
        &mut app_server,
        thread_id,
        latest_page.next_cursor.clone(),
        Some(2),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(turn_user_texts(&older_page.data), vec!["second", "first"]);
    assert_eq!(
        older_page.data[0].id, canonical_implicit_turn.id,
        "indexed Legacy history must preserve canonical implicit historical turn IDs"
    );
    let indexed_item_ids = latest_page
        .data
        .iter()
        .chain(older_page.data.iter())
        .flat_map(|turn| turn.items.iter().map(ThreadItem::id))
        .collect::<Vec<_>>();
    let unique_indexed_item_ids = indexed_item_ids
        .iter()
        .copied()
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        unique_indexed_item_ids.len(),
        indexed_item_ids.len(),
        "indexed Legacy pages must not reuse synthetic item identifiers"
    );

    std::fs::remove_file(oldest_segment_path.expect("the first immutable segment exists"))?;
    drop(app_server);
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let restarted_page = read_turns_page(
        &mut app_server,
        thread_id,
        /*cursor*/ None,
        Some(2),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(
        serde_json::to_value(restarted_page.data)?,
        serde_json::to_value(latest_page.data)?
    );

    let read_id = app_server
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: false,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(read_id)).await??;
    assert_eq!(thread.history_mode, ThreadHistoryMode::Legacy);

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_reuses_legacy_reference_depths_without_changing_history() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        /*state_db*/ None,
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
            history_base: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;

    const TURN_COUNT: usize = 12;
    let mut recent_immutable_segment = None;
    for index in 0..TURN_COUNT {
        let turn_id = format!("turn-{index:02}");
        store
            .append_items(AppendThreadItemsParams {
                thread_id,
                items: vec![
                    paginated_turn_started(turn_id.as_str()),
                    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                        message: format!("user-{index}"),
                        ..Default::default()
                    })),
                    RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
                        file_environment: None,
                        moderation: None,
                        questions: None,
                        message: "x".repeat(1024),
                        phase: None,
                        delivery: None,
                        memory_citation: None,
                    })),
                    paginated_turn_completed(turn_id.as_str()),
                ],
            })
            .await?;
        if index + 1 != TURN_COUNT {
            recent_immutable_segment = Some(
                store
                    .freeze_thread_segment(
                        thread_id,
                        FreezeRolloutSegmentParams::rotate(Vec::new()),
                    )
                    .await?
                    .reference
                    .rollout_path,
            );
        }
    }
    let active_rollout_path = store
        .read_thread(StoreReadThreadParams {
            thread_id,
            include_archived: false,
            include_history: false,
        })
        .await?
        .rollout_path
        .expect("Legacy thread has an active rollout");
    store.shutdown_thread(thread_id).await?;

    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let first_page = read_turns_page(
        &mut app_server,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    let repeated_first_page = read_turns_page(
        &mut app_server,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(first_page.data, repeated_first_page.data);
    assert_eq!(first_page.next_cursor, repeated_first_page.next_cursor);
    assert_eq!(
        first_page.backwards_cursor,
        repeated_first_page.backwards_cursor
    );

    let mut cursor = None;
    let mut turn_ids = Vec::new();
    let mut item_ids = Vec::new();
    while turn_ids.len() < TURN_COUNT {
        let page = read_turns_page(
            &mut app_server,
            thread_id,
            cursor,
            Some(1),
            SortDirection::Desc,
            Some(TurnItemsView::Full),
        )
        .await?;
        assert_eq!(page.data.len(), 1);
        turn_ids.push(page.data[0].id.clone());
        item_ids.push(
            page.data[0]
                .items
                .iter()
                .map(|item| item.id().to_string())
                .collect::<Vec<_>>(),
        );
        cursor = page.next_cursor;
    }
    assert!(cursor.is_none());
    assert_eq!(
        turn_ids,
        (0..TURN_COUNT)
            .rev()
            .map(|index| format!("turn-{index:02}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        item_ids,
        vec![
            vec!["item-5", "item-6"],
            vec!["item-3", "item-4"],
            vec!["item-1", "item-2"],
            vec!["item-3", "item-4"],
            vec!["item-1", "item-2"],
            vec!["item-7", "item-8"],
            vec!["item-5", "item-6"],
            vec!["item-3", "item-4"],
            vec!["item-1", "item-2"],
            vec!["item-5", "item-6"],
            vec!["item-3", "item-4"],
            vec!["item-1", "item-2"],
        ]
    );

    let late_item = RolloutLine {
        timestamp: "2026-08-03T00:00:00.000Z".to_string(),
        ordinal: None,
        item: paginated_completed_item(
            thread_id,
            "turn-00",
            CoreTurnItem::Plan(PlanItem {
                id: "late-older-plan".to_string(),
                text: "older turn updated from a newer segment".to_string(),
            }),
        ),
    };
    writeln!(
        OpenOptions::new().append(true).open(active_rollout_path)?,
        "{}",
        serde_json::to_string(&late_item)?
    )?;

    let mut cursor = None;
    let mut cached_continuation = None;
    loop {
        let page = read_turns_page(
            &mut app_server,
            thread_id,
            cursor,
            Some(1),
            SortDirection::Desc,
            Some(TurnItemsView::Full),
        )
        .await?;
        if cached_continuation.is_none() {
            cached_continuation = page.next_cursor.clone();
        }
        if page.data[0].id == "turn-00" {
            assert!(page.data[0].items.iter().any(|item| matches!(
                &item.payload,
                ThreadItemPayload::Plan { id, text }
                    if id == "late-older-plan"
                        && text == "older turn updated from a newer segment"
            )));
            break;
        }
        cursor = page.next_cursor;
        assert!(cursor.is_some(), "the oldest turn must remain reachable");
    }

    writeln!(
        OpenOptions::new()
            .append(true)
            .open(recent_immutable_segment.expect("thread has immutable segments"))?,
        "{{malformed immutable rollout line"
    )?;
    let read_id = app_server
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: cached_continuation,
            limit: Some(1),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Full),
        })
        .await?;
    let read_error: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(read_id)),
    )
    .await??;
    assert_eq!(read_error.error.code, -32603);

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_supports_requested_items_view() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "first",
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let rollout_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    append_agent_message(rollout_path.as_path(), "2025-01-05T12:01:00Z", "draft")?;
    append_agent_message(rollout_path.as_path(), "2025-01-05T12:02:00Z", "final")?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let full = read_single_turn_items_view(
        &mut mcp,
        conversation_id.as_str(),
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(full.items_view, TurnItemsView::Full);
    assert_eq!(
        turn_agent_texts(std::slice::from_ref(&full)),
        vec!["draft", "final"]
    );

    let summary = read_single_turn_items_view(
        &mut mcp,
        conversation_id.as_str(),
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(summary.items_view, TurnItemsView::Summary);
    assert_eq!(
        turn_user_texts(std::slice::from_ref(&summary)),
        vec!["first"]
    );
    assert_eq!(
        turn_agent_texts(std::slice::from_ref(&summary)),
        vec!["final"]
    );

    let not_loaded = read_single_turn_items_view(
        &mut mcp,
        conversation_id.as_str(),
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(not_loaded.items_view, TurnItemsView::NotLoaded);
    assert!(not_loaded.items.is_empty());
    assert_eq!(not_loaded.id, full.id);
    assert_eq!(not_loaded.status, full.status);
    assert_eq!(not_loaded.started_at, full.started_at);
    assert_eq!(not_loaded.completed_at, full.completed_at);
    assert_eq!(not_loaded.duration_ms, full.duration_ms);

    Ok(())
}

#[tokio::test]
async fn thread_search_occurrences_reads_paginated_projection() -> Result<()> {
    let partial_answer = "😀 ΟΣ ß partial ꟒";
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::default();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Paginated,
            history_base: None,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.path().to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                paginated_turn_started("turn-1"),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: vec![
                            codex_protocol::user_input::UserInput::Text {
                                text: "Nee".to_string(),
                                text_elements: Vec::new(),
                            },
                            codex_protocol::user_input::UserInput::Text {
                                text: "dle needle needle [needle](https://example.com/needle)  end\n\n```\na  b\n```"
                                    .to_string(),
                                text_elements: Vec::new(),
                            },
                        ],
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "steer-1".to_string(),
                        client_id: None,
                        content: vec![codex_protocol::user_input::UserInput::Text {
                            text: "steer [label](https://example.com/needle)".to_string(),
                            text_elements: vec![TextElement::new(ByteRange { start: 0, end: 5 }, /*placeholder*/ None)],
                        }],
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "commentary-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "commentary needle".to_string(),
                        }],
                        phase: Some(MessagePhase::Commentary),
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "partial-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: partial_answer.to_string(),
                        }],
                        phase: Some(MessagePhase::PartialAnswer),
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "final-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "😀 **Final**  \nneedle".to_string(),
                        }],
                        phase: Some(MessagePhase::FinalAnswer),
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                paginated_turn_completed("turn-1"),
            ],
        })
        .await?;
    store.shutdown_thread(thread_id).await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let request_id = mcp
        .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
            thread_id: thread_id.to_string(),
            search_term: "needle".to_string(),
            cursor: None,
            limit: Some(3),
        })
        .await?;
    let response: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await??;
    let ThreadSearchOccurrencesResponse { data, next_cursor } = to_response(response)?;

    assert_eq!(
        data.iter()
            .map(|occurrence| occurrence.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["user-1", "user-1", "user-1"]
    );
    assert_eq!(
        data.iter()
            .map(|occurrence| occurrence.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-1", "turn-1", "turn-1"]
    );
    assert_eq!(
        data.iter()
            .map(|occurrence| occurrence.snippet_match_range.start)
            .collect::<Vec<_>>(),
        vec![0, 7, 14]
    );
    assert_eq!(
        data[0].snippet,
        "Needle needle needle needle  end\n\n```\na  b\n```"
    );
    let next_cursor = next_cursor.expect("first page should have another occurrence");

    // A raw-text index may count a URL before a visible hit. Reject it rather than skipping that hit.
    let old_cursor = serde_json::json!({
        "threadId": thread_id.to_string(), "searchTerm": "needle",
        "nextRolloutOrdinal": 2, "nextOccurrenceIndex": 1
    });
    let request_id = mcp
        .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
            thread_id: thread_id.to_string(),
            search_term: "needle".to_string(),
            cursor: Some(old_cursor.to_string()),
            limit: Some(3),
        })
        .await?;
    let error = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(request_id)),
    )
    .await??;
    assert!(error.error.message.contains("invalid cursor"));

    let request_id = mcp
        .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
            thread_id: thread_id.to_string(),
            search_term: "needle".to_string(),
            cursor: Some(next_cursor),
            limit: Some(3),
        })
        .await?;
    let response: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await??;
    let ThreadSearchOccurrencesResponse { data, next_cursor } = to_response(response)?;

    assert_eq!(
        data.iter()
            .map(|occurrence| occurrence.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["user-1", "steer-1", "final-1"]
    );
    assert_eq!(
        data.iter()
            .map(|occurrence| occurrence.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-1", "turn-1", "turn-1"]
    );
    assert_eq!(data[2].snippet, "😀 Final needle");
    assert_eq!(data[2].snippet_match_range.start, 9);
    assert_eq!(data[2].snippet_match_range.end, 15);
    assert_eq!(next_cursor, None);

    for (term, expected_range) in [
        ("partial", 8..15),
        ("Σ", 4..5),
        ("σ", 4..5),
        ("ς", 4..5),
        ("ΟΣ", 3..5),
        ("ss", 6..7),
        ("ꟓ", 16..17),
    ] {
        let request_id = mcp
            .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
                thread_id: thread_id.to_string(),
                search_term: term.to_string(),
                cursor: None,
                limit: Some(3),
            })
            .await?;
        let ThreadSearchOccurrencesResponse { data, next_cursor } =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request_id)).await??;
        let [hit] = data.as_slice() else {
            panic!("expected one match for {term}, got {data:?}");
        };
        assert_eq!(hit.item_id, "partial-1");
        assert_eq!(hit.snippet, partial_answer);
        let range = &hit.snippet_match_range;
        assert_eq!(range.start..range.end, expected_range, "search term {term}");
        assert_eq!(next_cursor, None);
    }

    let fork_request_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread_id.to_string(),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_request_id)).await??;
    let forked_thread_id = thread.id;
    let source_resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(source_resume_id)).await??;
    for (target_thread_id, text) in [
        (thread_id.to_string(), "excluded parent needle"),
        (forked_thread_id.clone(), "child needle"),
    ] {
        let turn_id = mcp
            .send_turn_start_request(TurnStartParams {
                thread_id: target_thread_id,
                input: vec![UserInput::Text {
                    text: text.to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        let _: TurnStartResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_id)).await??;
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("turn/completed"),
        )
        .await??;
    }
    let request_id = mcp
        .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
            thread_id: forked_thread_id.clone(),
            search_term: "needle".to_string(),
            cursor: None,
            limit: Some(6),
        })
        .await?;
    let ThreadSearchOccurrencesResponse { data, next_cursor } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request_id)).await??;
    assert_eq!(data.len(), 6);
    assert!(
        data.iter()
            .all(|occurrence| !occurrence.snippet.contains("excluded parent needle"))
    );
    let next_cursor = next_cursor.expect("search should continue into child history");
    let request_id = mcp
        .send_thread_search_occurrences_request(ThreadSearchOccurrencesParams {
            thread_id: forked_thread_id,
            search_term: "needle".to_string(),
            cursor: Some(next_cursor),
            limit: Some(6),
        })
        .await?;
    let ThreadSearchOccurrencesResponse { data, next_cursor } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request_id)).await??;
    assert_eq!(data.len(), 1);
    assert!(data[0].snippet.contains("child needle"));
    assert_eq!(next_cursor, None);

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_reads_store_history_without_rollout_path() -> Result<()> {
    let codex_home = TempDir::new()?;
    let thread_id = codex_protocol::ThreadId::from_string("00000000-0000-4000-8000-000000000123")?;
    let store_id = Uuid::new_v4().to_string();
    MockResponsesConfig::new("http://127.0.0.1:1")
        .with_root_config(&format!(
            r#"experimental_thread_store = {{ type = "in_memory", id = "{store_id}" }}"#
        ))
        .write(codex_home.path())?;
    let store = InMemoryThreadStore::for_id(store_id.clone());
    let _in_memory_store = InMemoryThreadStoreId { store_id };
    seed_pathless_store_thread(&store, thread_id).await?;

    let loader_overrides = LoaderOverrides::without_managed_config_for_tests();
    let config = ConfigBuilder::default()
        .codex_home(codex_home.path().to_path_buf())
        .fallback_cwd(Some(codex_home.path().to_path_buf()))
        .loader_overrides(loader_overrides.clone())
        .build()
        .await?;
    let client = in_process::start(InProcessStartArgs {
        arg0_paths: Arg0DispatchPaths::default(),
        config: Arc::new(config),
        cli_overrides: Vec::new(),
        loader_overrides,
        strict_config: false,
        cloud_config_bundle: CloudConfigBundleLoader::default(),
        embedded_network_policy: Default::default(),
        thread_config_loader: Arc::new(codex_config::NoopThreadConfigLoader),
        feedback: CodexFeedback::new(),
        log_db: None,
        state_db: None,
        environment_manager: Arc::new(EnvironmentManager::default_for_tests()),
        config_warnings: Vec::new(),
        session_source: SessionSource::Cli.into(),
        enable_codex_api_key_env: false,
        initialize: InitializeParams {
            client_info: ClientInfo {
                name: "codex-app-server-tests".to_string(),
                title: None,
                version: "0.1.0".to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: true,
                ..Default::default()
            }),
        },
        channel_capacity: in_process::DEFAULT_IN_PROCESS_CHANNEL_CAPACITY,
    })
    .await?;

    let result = client
        .request(ClientRequest::ThreadTurnsList {
            request_id: RequestId::Integer(1),
            params: ThreadTurnsListParams {
                thread_id: thread_id.to_string(),
                defer_images: false,
                cursor: None,
                limit: Some(10),
                sort_direction: Some(SortDirection::Asc),
                items_view: None,
            },
        })
        .await?
        .expect("thread/turns/list should succeed");
    let TurnsPage { data, .. } = serde_json::from_value(result)?;

    assert_eq!(turn_user_texts(&data), vec!["history from store"]);

    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn thread_read_loaded_reads_stored_title_and_requested_history_without_rollout_path()
-> Result<()> {
    let codex_home = TempDir::new()?;
    let store_id = Uuid::new_v4().to_string();
    MockResponsesConfig::new("http://127.0.0.1:1")
        .with_root_config(&format!(
            r#"experimental_thread_store = {{ type = "in_memory", id = "{store_id}" }}"#
        ))
        .write(codex_home.path())?;
    let store = InMemoryThreadStore::for_id(store_id.clone());
    let _in_memory_store = InMemoryThreadStoreId { store_id };

    let loader_overrides = LoaderOverrides::without_managed_config_for_tests();
    let config = ConfigBuilder::default()
        .codex_home(codex_home.path().to_path_buf())
        .fallback_cwd(Some(codex_home.path().to_path_buf()))
        .loader_overrides(loader_overrides.clone())
        .build()
        .await?;
    let client = in_process::start(InProcessStartArgs {
        arg0_paths: Arg0DispatchPaths::default(),
        config: Arc::new(config),
        cli_overrides: Vec::new(),
        loader_overrides,
        strict_config: false,
        cloud_config_bundle: CloudConfigBundleLoader::default(),
        embedded_network_policy: Default::default(),
        thread_config_loader: Arc::new(codex_config::NoopThreadConfigLoader),
        feedback: CodexFeedback::new(),
        log_db: None,
        state_db: None,
        environment_manager: Arc::new(EnvironmentManager::default_for_tests()),
        config_warnings: Vec::new(),
        session_source: SessionSource::Cli.into(),
        enable_codex_api_key_env: false,
        initialize: InitializeParams {
            client_info: ClientInfo {
                name: "codex-app-server-tests".to_string(),
                title: None,
                version: "0.1.0".to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: true,
                ..Default::default()
            }),
        },
        channel_capacity: in_process::DEFAULT_IN_PROCESS_CHANNEL_CAPACITY,
    })
    .await?;

    let result = client
        .request(ClientRequest::ThreadStart {
            request_id: RequestId::Integer(1),
            params: ThreadStartParams {
                model: Some("mock-model".to_string()),
                ..Default::default()
            },
        })
        .await?
        .expect("thread/start should succeed");
    let ThreadStartResponse { thread, .. } = serde_json::from_value(result)?;
    assert_eq!(thread.path, None);

    let thread_id = codex_protocol::ThreadId::from_string(&thread.id)?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: store_history_items(),
        })
        .await?;
    store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id,
            patch: ThreadMetadataPatch {
                daybreak_enabled: Some(false),
                name: Some(Some("  Stored title  ".to_string())),
                ..Default::default()
            },
            include_archived: false,
        })
        .await?;

    let reads_before = store.calls().await.read_thread;
    let metadata = client
        .request(ClientRequest::ThreadRead {
            request_id: RequestId::Integer(2),
            params: ThreadReadParams {
                thread_id: thread.id.clone(),
                include_turns: false,
            },
        })
        .await?
        .expect("metadata-only thread/read should succeed");
    let metadata: ThreadReadResponse = serde_json::from_value(metadata)?;
    assert_eq!(metadata.thread.name.as_deref(), Some("Stored title"));
    assert_eq!(store.calls().await.read_thread - reads_before, 1);

    let result = client
        .request(ClientRequest::ThreadRead {
            request_id: RequestId::Integer(3),
            params: ThreadReadParams {
                thread_id: thread.id,
                include_turns: true,
            },
        })
        .await?
        .expect("thread/read should succeed");
    let ThreadReadResponse { thread, .. } = serde_json::from_value(result)?;

    assert_eq!(thread.daybreak_enabled, Some(false));
    assert_eq!(thread.status, ThreadStatus::Idle);
    assert_eq!(turn_user_texts(&thread.turns), vec!["history from store"]);
    let [
        codex_app_server_protocol::ThreadItem {
            payload: ThreadItemPayload::UserMessage { content, .. },
            ..
        },
    ] = thread.turns[0].items.as_slice()
    else {
        panic!("expected one user message item");
    };
    assert_eq!(
        content,
        &vec![
            UserInput::Text {
                text: "history from store".to_string(),
                text_elements: Vec::new(),
            },
            UserInput::Audio {
                audio: codex_app_server_protocol::AudioReference::Inline {
                    url: "https://example.com/recording.mp3".to_string()
                }
            },
            UserInput::LocalAudio {
                path: "recording.wav".into(),
            },
        ]
    );

    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn thread_list_includes_store_thread_without_rollout_path() -> Result<()> {
    let codex_home = TempDir::new()?;
    let thread_id = codex_protocol::ThreadId::from_string("00000000-0000-4000-8000-000000000124")?;
    let store_id = Uuid::new_v4().to_string();
    MockResponsesConfig::new("http://127.0.0.1:1")
        .with_root_config(&format!(
            r#"experimental_thread_store = {{ type = "in_memory", id = "{store_id}" }}"#
        ))
        .write(codex_home.path())?;
    let store = InMemoryThreadStore::for_id(store_id.clone());
    let _in_memory_store = InMemoryThreadStoreId { store_id };
    seed_pathless_store_thread(&store, thread_id).await?;

    let loader_overrides = LoaderOverrides::without_managed_config_for_tests();
    let config = ConfigBuilder::default()
        .codex_home(codex_home.path().to_path_buf())
        .fallback_cwd(Some(codex_home.path().to_path_buf()))
        .loader_overrides(loader_overrides.clone())
        .build()
        .await?;
    let client = in_process::start(InProcessStartArgs {
        arg0_paths: Arg0DispatchPaths::default(),
        config: Arc::new(config),
        cli_overrides: Vec::new(),
        loader_overrides,
        strict_config: false,
        cloud_config_bundle: CloudConfigBundleLoader::default(),
        embedded_network_policy: Default::default(),
        thread_config_loader: Arc::new(codex_config::NoopThreadConfigLoader),
        feedback: CodexFeedback::new(),
        log_db: None,
        state_db: None,
        environment_manager: Arc::new(EnvironmentManager::default_for_tests()),
        config_warnings: Vec::new(),
        session_source: SessionSource::Cli.into(),
        enable_codex_api_key_env: false,
        initialize: InitializeParams {
            client_info: ClientInfo {
                name: "codex-app-server-tests".to_string(),
                title: None,
                version: "0.1.0".to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: true,
                ..Default::default()
            }),
        },
        channel_capacity: in_process::DEFAULT_IN_PROCESS_CHANNEL_CAPACITY,
    })
    .await?;

    let result = client
        .request(ClientRequest::ThreadList {
            request_id: RequestId::Integer(1),
            params: ThreadListParams {
                include_attached_threads: false,
                current_account_only: false,
                included_thread_ids: None,
                excluded_thread_ids: None,
                attached_to_thread_id: None,
                originators: None,
                cursor: None,
                limit: Some(10),
                sort_key: None,
                sort_direction: None,
                model_providers: Some(Vec::new()),
                source_kinds: None,
                archived: None,
                section_id: None,
                project_id: None,
                cwd: None,
                use_state_db_only: false,
                search_term: None,
                parent_thread_id: None,
                ancestor_thread_id: None,
            },
        })
        .await?
        .expect("thread/list should succeed");
    let ThreadListResponse { data, .. } = serde_json::from_value(result)?;

    assert_eq!(data.len(), 1);
    let thread = &data[0];
    assert_eq!(thread.id, thread_id.to_string());
    assert_eq!(thread.path, None);
    assert_eq!(thread.preview, "");
    assert_eq!(thread.name.as_deref(), Some("named pathless thread"));

    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn thread_read_can_return_archived_threads_by_id() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let preview = "Archived saved user message";
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        preview,
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let active_rollout_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    let archived_dir = codex_home.path().join(ARCHIVED_SESSIONS_SUBDIR);
    std::fs::create_dir_all(&archived_dir)?;
    let archived_rollout_path =
        archived_dir.join(active_rollout_path.file_name().expect("rollout file name"));
    std::fs::rename(&active_rollout_path, &archived_rollout_path)?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: false,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;

    assert_eq!(thread.id, conversation_id);
    assert_eq!(thread.preview, preview);
    let path = thread.path.expect("thread path");
    assert_eq!(path.canonicalize()?, archived_rollout_path.canonicalize()?);

    Ok(())
}

#[tokio::test]
async fn cold_resume_pages_inherited_history_when_active_ancestor_is_short() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let filename_ts = "2025-01-05T12-00-00";
    let parent_id = create_fake_paginated_rollout(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let active = rollout_path(codex_home.path(), filename_ts, &parent_id);
    for item in [
        paginated_turn_started("turn-1"),
        paginated_completed_item(
            codex_protocol::ThreadId::from_string(&parent_id)?,
            "turn-1",
            CoreTurnItem::UserMessage(UserMessageItem {
                id: "user-1".to_string(),
                client_id: None,
                content: Vec::new(),
            }),
        ),
        paginated_turn_completed("turn-1"),
    ] {
        codex_rollout::append_rollout_item_to_path(&active, &item).await?;
    }

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let fork: ThreadForkResponse = app
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: parent_id,
                ..Default::default()
            },
        })
        .await?;
    timeout(DEFAULT_READ_TIMEOUT, app.shutdown_gracefully()).await??;

    // Leave the preferred copy readable, but shorter than the child's inherited bookmark.
    let archive = codex_home.path().join(ARCHIVED_SESSIONS_SUBDIR);
    std::fs::create_dir_all(&archive)?;
    let filename = active.file_name().expect("rollout filename");
    std::fs::copy(&active, archive.join(filename))?;
    let contents = std::fs::read_to_string(&active)?;
    let (header, _) = contents.split_once('\n').expect("rollout body");
    std::fs::write(&active, format!("{header}\n"))?;

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let child_id = codex_protocol::ThreadId::from_string(&fork.thread.id)?;
    let resumed: ThreadResumeResponse = app
        .request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: fork.thread.id,
                exclude_turns: true,
                ..Default::default()
            },
        })
        .await?;
    assert!(resumed.thread.turns.is_empty());
    let turn_cursor = resumed.turns_backwards_cursor.expect("turn cursor");
    let item_cursor = resumed.items_backwards_cursor.expect("item cursor");
    let turns = read_turns_page(
        &mut app,
        child_id,
        Some(turn_cursor),
        Some(1),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    let items = read_items_page(
        &mut app,
        child_id,
        /*turn_id*/ None,
        Some(item_cursor),
        Some(1),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(turns.data[0].id, "turn-1");
    assert_eq!(items.data[0].turn_id, "turn-1");
    assert_eq!(items.data[0].item.id(), "user-1");
    Ok(())
}

#[tokio::test]
async fn thread_resume_initial_turns_page_matches_requested_turns_list_page() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "first",
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let rollout_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    append_user_message(rollout_path.as_path(), "2025-01-05T12:01:00Z", "second")?;
    append_user_message(rollout_path.as_path(), "2025-01-05T12:02:00Z", "third")?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let turns_list_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: None,
            limit: Some(2),
            sort_direction: Some(SortDirection::Asc),
            items_view: Some(TurnItemsView::NotLoaded),
        })
        .await?;
    let turns_list_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(turns_list_id)),
    )
    .await??;
    let expected_page = to_response::<TurnsPage>(turns_list_resp)?;

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: conversation_id.clone(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(2),
                sort_direction: Some(SortDirection::Asc),
                items_view: Some(TurnItemsView::NotLoaded),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;

    assert!(thread.turns.is_empty());
    assert_eq!(initial_turns_page, Some(expected_page.clone()));

    let post_resume_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: None,
            limit: Some(2),
            sort_direction: Some(SortDirection::Asc),
            items_view: Some(TurnItemsView::NotLoaded),
        })
        .await?;
    let post_resume_page: TurnsPage =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(post_resume_id)).await??;
    assert_eq!(post_resume_page, expected_page);

    let full_page = read_turns_page(
        &mut mcp,
        codex_protocol::ThreadId::from_string(&conversation_id)?,
        /*cursor*/ None,
        Some(1),
        SortDirection::Asc,
        Some(TurnItemsView::Full),
    )
    .await?;
    let turn = full_page.data.first().expect("one full turn");
    let items_page = read_items_page(
        &mut mcp,
        codex_protocol::ThreadId::from_string(&conversation_id)?,
        Some(turn.id.as_str()),
        /*cursor*/ None,
        Some(20),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(
        items_page.data,
        turn.items
            .iter()
            .cloned()
            .map(|item| ThreadItemEntry {
                turn_id: turn.id.clone(),
                item,
                output_deferred: false,
                started_at_ms: None,
                completed_at_ms: None,
            })
            .collect::<Vec<_>>()
    );

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_rejects_cursor_when_anchor_turn_is_rolled_back() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "first",
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let rollout_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    append_user_message(rollout_path.as_path(), "2025-01-05T12:01:00Z", "second")?;
    append_user_message(rollout_path.as_path(), "2025-01-05T12:02:00Z", "third")?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id.clone(),
            defer_images: false,
            cursor: None,
            limit: Some(2),
            sort_direction: Some(SortDirection::Desc),
            items_view: None,
        })
        .await?;
    let TurnsPage {
        backwards_cursor, ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    let backwards_cursor = backwards_cursor.expect("expected backwardsCursor for newest turn");

    append_thread_rollback(
        rollout_path.as_path(),
        "2025-01-05T12:03:00Z",
        /*num_turns*/ 1,
    )?;

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: conversation_id,
            defer_images: false,
            cursor: Some(backwards_cursor),
            limit: Some(10),
            sort_direction: Some(SortDirection::Asc),
            items_view: None,
        })
        .await?;
    let read_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(read_id)),
    )
    .await??;

    assert_eq!(
        read_err.error.message,
        "invalid cursor: anchor turn is no longer present"
    );

    Ok(())
}

#[tokio::test]
async fn thread_read_returns_forked_from_id_for_forked_threads() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_rollout_with_text_elements(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        vec![],
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread: forked, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: forked.id,
            include_turns: false,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;

    assert_eq!(thread.forked_from_id, Some(conversation_id));

    Ok(())
}

#[tokio::test]
async fn thread_read_loaded_thread_returns_precomputed_path_before_materialization() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            model: Some("mock-model".to_string()),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let thread_path = thread.path.clone().expect("thread path");
    assert!(
        !thread_path.exists(),
        "fresh thread rollout should not be materialized yet"
    );

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread.id.clone(),
            include_turns: false,
        })
        .await?;
    let ThreadReadResponse { thread: read, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;

    assert_eq!(read.id, thread.id);
    assert_eq!(read.path, Some(thread_path));
    assert!(read.preview.is_empty());
    assert_eq!(read.turns.len(), 0);
    assert_eq!(read.status, ThreadStatus::Idle);

    Ok(())
}

#[tokio::test]
async fn paginated_thread_name_set_is_reflected_in_read_list_and_metadata_resume() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_paginated_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    app_test_support::append_fake_paginated_user_message(
        &rollout_path(codex_home.path(), "2025-01-05T12-00-00", &conversation_id),
        &conversation_id,
        "Saved user message",
    )
    .await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    // Set a user-facing thread title.
    let new_name = "Custom saved name";
    let set_id = mcp
        .send_thread_set_name_request(ThreadSetNameParams {
            thread_id: conversation_id.clone(),
            name: new_name.to_string(),
        })
        .await?;
    let _: ThreadSetNameResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(set_id)).await??;
    let notification = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("thread/name/updated"),
    )
    .await??;
    let notification: ThreadNameUpdatedNotification =
        serde_json::from_value(notification.params.expect("thread/name/updated params"))?;
    assert_eq!(notification.thread_id, conversation_id);
    assert_eq!(notification.thread_name.as_deref(), Some(new_name));

    // Read should now surface `thread.name`, and the wire payload must include `name`.
    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: conversation_id.clone(),
            include_turns: false,
        })
        .await?;
    let read_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(read_id)),
    )
    .await??;
    let read_result = read_resp.result.clone();
    let ThreadReadResponse { thread, .. } = to_response::<ThreadReadResponse>(read_resp)?;
    assert_eq!(thread.id, conversation_id);
    assert_eq!(thread.name.as_deref(), Some(new_name));
    assert_eq!(thread.history_mode, ThreadHistoryMode::Paginated);
    let thread_json = read_result
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/read result.thread must be an object");
    assert_eq!(
        thread_json.get("name").and_then(Value::as_str),
        Some(new_name),
        "thread/read must serialize `thread.name` on the wire"
    );
    assert_eq!(
        thread_json.get("ephemeral").and_then(Value::as_bool),
        Some(false),
        "thread/read must serialize `thread.ephemeral` on the wire"
    );

    // List should also surface the name.
    let list_id = mcp
        .send_thread_list_request(ThreadListParams {
            include_attached_threads: false,
            current_account_only: false,
            included_thread_ids: None,
            excluded_thread_ids: None,
            attached_to_thread_id: None,
            originators: None,
            cursor: None,
            limit: Some(50),
            sort_key: None,
            sort_direction: None,
            model_providers: Some(vec!["mock_provider".to_string()]),
            source_kinds: None,
            archived: None,
            section_id: None,
            project_id: None,
            cwd: None,
            use_state_db_only: true,
            search_term: None,
            parent_thread_id: None,
            ancestor_thread_id: None,
        })
        .await?;
    let list_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(list_id)),
    )
    .await??;
    let list_result = list_resp.result.clone();
    let ThreadListResponse { data, .. } = to_response::<ThreadListResponse>(list_resp)?;
    let listed = data
        .iter()
        .find(|t| t.id == conversation_id)
        .expect("thread/list should include the created thread");
    assert_eq!(listed.name.as_deref(), Some(new_name));
    let listed_json = list_result
        .get("data")
        .and_then(Value::as_array)
        .expect("thread/list result.data must be an array")
        .iter()
        .find(|t| t.get("id").and_then(Value::as_str) == Some(&conversation_id))
        .and_then(Value::as_object)
        .expect("thread/list should include the created thread as an object");
    assert_eq!(
        listed_json.get("name").and_then(Value::as_str),
        Some(new_name),
        "thread/list must serialize `thread.name` on the wire"
    );
    assert_eq!(
        listed_json.get("ephemeral").and_then(Value::as_bool),
        Some(false),
        "thread/list must serialize `thread.ephemeral` on the wire"
    );

    // Resume should also surface the name.
    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: conversation_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let resume_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(resume_id)),
    )
    .await??;
    let resume_result = resume_resp.result.clone();
    let ThreadResumeResponse {
        thread: resumed, ..
    } = to_response::<ThreadResumeResponse>(resume_resp)?;
    assert_eq!(resumed.id, conversation_id);
    assert_eq!(resumed.name.as_deref(), Some(new_name));
    let resumed_json = resume_result
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/resume result.thread must be an object");
    assert_eq!(
        resumed_json.get("name").and_then(Value::as_str),
        Some(new_name),
        "thread/resume must serialize `thread.name` on the wire"
    );
    assert_eq!(
        resumed_json.get("ephemeral").and_then(Value::as_bool),
        Some(false),
        "thread/resume must serialize `thread.ephemeral` on the wire"
    );

    Ok(())
}

#[tokio::test]
async fn thread_created_at_is_stable_before_and_after_materialization() -> Result<()> {
    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        let server = create_mock_responses_server_repeating_assistant("Done").await;
        let codex_home = TempDir::new()?;
        MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
        let mut app = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .build_initialized()
            .await?;
        let ThreadStartResponse { thread, .. } = app
            .start_thread(ThreadStartParams {
                model: Some("mock-model".to_string()),
                history_mode: Some(history_mode),
                ..Default::default()
            })
            .await?;
        let id = Uuid::parse_str(&thread.id)?;
        assert_eq!(id.get_version_num(), 7);
        let (allocated_seconds, _) = id.get_timestamp().expect("UUIDv7 timestamp").to_unix();
        assert!(thread.created_at >= allocated_seconds as i64);
        let path = thread.path.clone().expect("local rollout path");
        assert!(!path.exists());

        // A fresh wall-clock value for each read would cross this second boundary.
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        for _ in 0..2 {
            let request_id = app
                .send_thread_read_request(ThreadReadParams {
                    thread_id: thread.id.clone(),
                    include_turns: false,
                })
                .await?;
            let read: ThreadReadResponse =
                timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
            assert_eq!(read.thread.created_at, thread.created_at);
            assert!(!path.exists(), "metadata reads must not create a rollout");
        }
        let request_id = app
            .send_thread_metadata_update_request(ThreadMetadataUpdateParams {
                thread_id: thread.id.clone(),
                project_id: None,
                git_info: None,
                daybreak_enabled: Some(false),
            })
            .await?;
        let updated: ThreadMetadataUpdateResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
        assert_eq!(updated.thread.created_at, thread.created_at);
        assert!(!path.exists(), "metadata update must not create a rollout");
        let request_id = app
            .send_thread_read_request(ThreadReadParams {
                thread_id: thread.id.clone(),
                include_turns: false,
            })
            .await?;
        let read: ThreadReadResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
        assert_eq!(read.thread.created_at, thread.created_at);

        timeout(
            DEFAULT_READ_TIMEOUT,
            app.start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: thread.id.clone(),
                input: vec![UserInput::Text {
                    text: "Materialize this thread".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            }),
        )
        .await??;
        assert!(path.exists());
        let request_id = app
            .send_thread_read_request(ThreadReadParams {
                thread_id: thread.id.clone(),
                include_turns: false,
            })
            .await?;
        let read: ThreadReadResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
        assert_eq!(read.thread.created_at, thread.created_at);
        app.shutdown_gracefully().await?;

        let mut restarted = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .build_initialized()
            .await?;
        let request_id = restarted
            .send_thread_read_request(ThreadReadParams {
                thread_id: thread.id.clone(),
                include_turns: false,
            })
            .await?;
        let read: ThreadReadResponse =
            timeout(DEFAULT_READ_TIMEOUT, restarted.read_response(request_id)).await??;
        assert_eq!(read.thread.created_at, thread.created_at);
        let request_id = restarted
            .send_thread_list_request(ThreadListParams {
                include_attached_threads: false,
                current_account_only: false,
                included_thread_ids: None,
                excluded_thread_ids: None,
                cursor: None,
                limit: Some(50),
                sort_key: None,
                sort_direction: None,
                model_providers: None,
                source_kinds: None,
                archived: None,
                project_id: None,
                cwd: None,
                use_state_db_only: false,
                search_term: None,
                parent_thread_id: None,
                ancestor_thread_id: None,
                attached_to_thread_id: None,
                section_id: None,
                originators: None,
            })
            .await?;
        let listed: ThreadListResponse =
            timeout(DEFAULT_READ_TIMEOUT, restarted.read_response(request_id)).await??;
        let listed_thread = listed
            .data
            .iter()
            .find(|candidate| candidate.id == thread.id)
            .expect("materialized thread is listed");
        assert_eq!(listed_thread.created_at, thread.created_at);
    }
    Ok(())
}

#[tokio::test]
async fn ephemeral_thread_created_at_is_stable_without_a_rollout() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    for thread_source in [
        None,
        Some(codex_app_server_protocol::ThreadSource::Feature(
            "system".to_string(),
        )),
    ] {
        let ThreadStartResponse { thread, .. } = app
            .start_thread(ThreadStartParams {
                model: Some("mock-model".to_string()),
                ephemeral: Some(true),
                thread_source,
                ..Default::default()
            })
            .await?;
        assert!(thread.ephemeral);
        assert!(thread.path.is_none());
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        for _ in 0..2 {
            let request_id = app
                .send_thread_read_request(ThreadReadParams {
                    thread_id: thread.id.clone(),
                    include_turns: false,
                })
                .await?;
            let read: ThreadReadResponse =
                timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
            assert_eq!(read.thread.created_at, thread.created_at);
            assert!(read.thread.path.is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn thread_read_include_turns_rejects_unmaterialized_loaded_thread() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            model: Some("mock-model".to_string()),
            history_mode: Some(ThreadHistoryMode::Legacy),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let thread_path = thread.path.clone().expect("thread path");
    assert!(
        !thread_path.exists(),
        "fresh thread rollout should not be materialized yet"
    );

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread.id.clone(),
            include_turns: true,
        })
        .await?;
    let read_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(read_id)),
    )
    .await??;

    assert!(
        read_err
            .error
            .message
            .contains("includeTurns is unavailable before first user message"),
        "unexpected error: {}",
        read_err.error.message
    );

    Ok(())
}

#[tokio::test]
async fn thread_turns_list_rejects_unmaterialized_loaded_thread() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            model: Some("mock-model".to_string()),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let thread_path = thread.path.clone().expect("thread path");
    assert!(
        !thread_path.exists(),
        "fresh thread rollout should not be materialized yet"
    );

    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread.id,
            defer_images: false,
            cursor: None,
            limit: None,
            sort_direction: None,
            items_view: None,
        })
        .await?;
    let read_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(read_id)),
    )
    .await??;

    assert!(
        read_err
            .error
            .message
            .contains("thread/turns/list is unavailable before first user message"),
        "unexpected error: {}",
        read_err.error.message
    );

    Ok(())
}

#[tokio::test]
async fn paginated_history_defers_and_reads_blob_backed_user_images() -> Result<()> {
    use codex_protocol::models::ImageReference as CoreImageReference;
    use codex_protocol::user_input::UserInput as CoreUserInput;

    let home = TempDir::new()?;
    let thread_id = codex_protocol::ThreadId::new();
    let store = create_paginated_thread_with_images(
        home.path(),
        thread_id,
        RolloutImageMode::BlobReferences,
    )
    .await?;
    let url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAMAAAACCAIAAAASFvFNAAAAC0lEQVR4nGNgwAQAABQAAX3+Hu4AAAAASUVORK5CYII=";
    let image = |image| CoreUserInput::Image {
        image,
        detail: None,
    };
    let message = CoreTurnItem::UserMessage(UserMessageItem {
        id: "user".into(),
        client_id: Some("upload".into()),
        content: vec![
            CoreUserInput::Text {
                text: "Compare these".into(),
                text_elements: Vec::new(),
            },
            image(CoreImageReference::File {
                file_id: "file_123".into(),
            }),
            // The missing blob must still count toward the next image's source key.
            image(CoreImageReference::Inline {
                image_url: "data:image/png;base64,YQ==".into(),
            }),
            image(CoreImageReference::Inline {
                image_url: url.into(),
            }),
        ],
    });
    let items = vec![
        paginated_turn_started("turn"),
        paginated_completed_item(thread_id, "turn", message),
        paginated_turn_completed("turn"),
    ];
    store
        .append_items(AppendThreadItemsParams { thread_id, items })
        .await?;
    store.shutdown_thread(thread_id).await?;

    let db_path = codex_rollout::image_db_path(home.path());
    let pool = codex_state::SqliteConfig::new_for_testing(home.path().abs())
        .open_read_write_pool(&db_path)
        .await?;
    let removed = sqlx::query(
        "DELETE FROM image_owners WHERE digest IN (SELECT digest FROM images WHERE bytes = X'61')",
    )
    .execute(&pool)
    .await?;
    assert_eq!(removed.rows_affected(), 1);
    pool.close().await;

    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    // Listing must not need the blob. On Unix we can move the database even if
    // SQLite is still closing the writer. Restore it only for the targeted read.
    #[cfg(unix)]
    let (image_db, offline) = {
        let image_db = codex_rollout::image_db_path(home.path());
        let offline = home.path().join("offline.sqlite");
        std::fs::rename(&image_db, &offline)?;
        (image_db, offline)
    };
    // The text takes a content slot. The file and missing image each take an attachment slot.
    let expected = json!({
        "type": "image",
        "detail": null,
        "imageRef": {
            "turnId": "turn", "itemId": "user", "index": 3,
            "width": 3, "height": 2, "sourceKey": "upload:2",
        }
    });
    for (method, path) in [
        ("thread/items/list", "/data/0/item/content/3"),
        ("thread/items/read", "/data/0/item/content/3"),
        ("thread/turns/list", "/data/0/items/0/content/3"),
    ] {
        let mut params = json!({"threadId": thread_id, "deferImages": true});
        if method == "thread/items/read" {
            params["turnId"] = "turn".into();
            params["itemIds"] = json!(["user"]);
        }
        let id = app.send_request(method, Some(params)).await?;
        let page: Value = timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
        assert_eq!(page.pointer(path), Some(&expected), "{method}");
    }
    #[cfg(unix)]
    std::fs::rename(offline, image_db)?;

    let id = app
        .send_request(
            "thread/images/read",
            Some(json!({
                "threadId": thread_id, "turnId": "turn", "itemId": "user",
                "index": 3, "sourceKey": "upload:2",
            })),
        )
        .await?;
    let image: Value = timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    assert_eq!(image, json!({"url": url}));
    Ok(())
}

#[tokio::test]
async fn compatibility_cursors_keep_images_inline_when_deferral_is_requested() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(home.path())?;
    let thread_id = codex_protocol::ThreadId::new();
    let store = create_paginated_thread(home.path(), thread_id).await?;
    let url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let photo = paginated_completed_item(
        thread_id,
        "turn",
        CoreTurnItem::UserMessage(UserMessageItem {
            id: "photo".to_string(),
            client_id: Some("message".to_string()),
            content: vec![codex_protocol::user_input::UserInput::Image {
                image: codex_protocol::models::ImageReference::Inline {
                    image_url: url.into(),
                },
                detail: None,
            }],
        }),
    );
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                paginated_turn_started("turn"),
                photo,
                paginated_turn_completed("turn"),
            ],
        })
        .await?;
    store.shutdown_thread(thread_id).await?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    // A compatibility cursor selects rollout reconstruction even when an index exists.
    let item_cursor = json!({"turnId": "turn", "itemId": "photo", "includeAnchor": true});
    let turn_cursor = json!({"turnId": "turn", "includeAnchor": true});
    for (method, cursor, image_path) in [
        ("thread/items/list", item_cursor, "/data/0/item/content/0"),
        (
            "thread/turns/list",
            turn_cursor,
            "/data/0/items/0/content/0",
        ),
    ] {
        let id = mcp
            .send_request(
                method,
                Some(json!({
                    "threadId": thread_id,
                    "cursor": cursor.to_string(),
                    "deferImages": true,
                })),
            )
            .await?;
        let page: Value = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(id)).await??;
        let returned: Value = serde_json::from_str(page["backwardsCursor"].as_str().unwrap())?;
        assert_eq!(returned, cursor);
        let image = page.pointer(image_path).expect("inline user image");
        assert_eq!(image["url"], url);
        assert!(image.get("imageRef").is_none());
    }
    Ok(())
}

#[tokio::test]
async fn thread_items_list_and_read_defer_requested_outputs_and_images() -> Result<()> {
    use codex_protocol::items::CommandExecutionStatus::Completed;
    use codex_protocol::items::CommandExecutionStatus::Declined;
    use codex_protocol::items::CommandExecutionStatus::Failed;
    use codex_protocol::items::CommandExecutionStatus::InProgress;

    async fn list(server: &mut TestAppServer, mut params: Value) -> Result<Value> {
        // Compare all fixture items on one page.
        params["limit"] = json!(100);
        let id = server
            .send_request("thread/items/list", Some(params))
            .await?;
        timeout(DEFAULT_READ_TIMEOUT, server.read_response(id)).await?
    }

    async fn read(server: &mut TestAppServer, mut params: Value) -> Result<Value> {
        // Request a subset in reverse order. Reads still return it in stored order.
        params["itemIds"] = json!(["photo", "large-mcp", "large"]);
        let id = server
            .send_request("thread/items/read", Some(params))
            .await?;
        timeout(DEFAULT_READ_TIMEOUT, server.read_response(id)).await?
    }

    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::default();
    let store = create_paginated_thread(codex_home.path(), thread_id).await?;
    let large = "é".repeat(2048);
    let small = "x".to_owned();
    let empty = String::new();
    let commands = [
        ("large", Completed, Some(0), Some(&large)),
        ("small", Completed, Some(0), Some(&small)),
        ("empty", Completed, Some(0), Some(&empty)),
        ("missing-output", Completed, Some(0), None),
        ("missing-exit", Completed, None, Some(&large)),
        ("nonzero", Completed, Some(1), Some(&large)),
        ("failed", Failed, Some(0), Some(&large)),
        ("declined", Declined, Some(0), Some(&large)),
        ("running", InProgress, Some(0), Some(&large)),
    ];
    let mut items = vec![paginated_turn_started("turn")];
    for (id, status, exit_code, output) in commands {
        items.push(paginated_completed_item(
            thread_id,
            "turn",
            CoreTurnItem::CommandExecution(CommandExecutionItem {
                id: id.to_string(),
                command: vec!["ls".to_string()],
                cwd: codex_home.path().abs().into(),
                parsed_cmd: Vec::new(),
                source: ExecCommandSource::Agent,
                status,
                aggregated_output: output.cloned(),
                exit_code,
                sandbox_type: None,
                executor_environment_id: None,
                model_context: None,
                plugin_id: None,
                script_path: None,
                process_id: None,
                interaction_input: None,
                duration: None,
            }),
        ));
    }
    let mcp_items = mcp_output_deferral_items(thread_id)?;
    let image_index = commands.len() + mcp_items.len();
    items.extend(mcp_items);
    let url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    items.push(paginated_completed_item(
        thread_id,
        "turn",
        CoreTurnItem::UserMessage(UserMessageItem {
            id: "photo".to_string(),
            client_id: Some("message".to_string()),
            content: vec![codex_protocol::user_input::UserInput::Image {
                image: codex_protocol::models::ImageReference::Inline {
                    image_url: url.into(),
                },
                detail: None,
            }],
        }),
    ));
    store
        .append_items(AppendThreadItemsParams { thread_id, items })
        .await?;
    store.shutdown_thread(thread_id).await?;

    let mut stable = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build()
        .await?;
    stable
        .initialize_with_capabilities(
            ClientInfo {
                name: "stable-history-client".to_string(),
                title: None,
                version: "1".to_string(),
            },
            /*capabilities*/ None,
        )
        .await?;
    let mut params = json!({"threadId": thread_id, "turnId": "turn"});
    let full = list(&mut stable, params.clone()).await?;
    let entries = full["data"].as_array().expect("list entries");
    assert_eq!(entries.len(), image_index + 1);
    assert_eq!(entries[image_index]["item"]["content"][0]["url"], url);
    let mcp_index = commands.len();
    let selected = |page: &Value| {
        let rows = &page["data"];
        json!({"data": [rows[0], rows[mcp_index], rows[image_index]]})
    };
    assert_eq!(entries[mcp_index]["item"]["id"], "large-mcp");
    let saved = &entries[mcp_index]["item"]["result"];
    let preview = saved["content"][0]["text"].as_str().expect("saved preview");
    assert!(preview.contains("truncated"));
    assert!(preview.contains("end of plain output"));
    assert!(preview.len() < 64 * 1024);
    let connector = entries
        .iter()
        .find(|entry| entry["item"]["id"] == "connector-mcp")
        .expect("hosted connector");
    assert_eq!(
        connector["item"]["appContext"]["connectorId"],
        "fixture-connector"
    );
    let empty = entries
        .iter()
        .find(|entry| entry["item"]["id"] == "empty-result")
        .expect("empty MCP result");
    assert_eq!(empty["item"]["result"]["content"], json!([]));
    assert!(empty.get("outputDeferred").is_none());
    for (entry, (id, _, _, output)) in entries.iter().zip(commands) {
        assert_eq!(entry["item"]["id"], id);
        assert_eq!(
            entry["item"]["aggregatedOutput"],
            json!(output.filter(|text| !text.is_empty()))
        );
        assert!(entry.get("outputDeferred").is_none());
    }

    for options in [
        Value::Null,
        json!({}),
        json!({"commandExecution": false, "mcpToolCall": false}),
        json!({"unknownItemKind": true}),
    ] {
        params["deferOutput"] = options;
        assert_eq!(list(&mut stable, params.clone()).await?, full);
    }

    for option in ["commandExecution", "mcpToolCall"] {
        params["deferOutput"] = json!({(option): true});
        let id = stable
            .send_request("thread/items/list", Some(params.clone()))
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            stable.read_stream_until_error_message(RequestId::Integer(id)),
        )
        .await??;
        assert_eq!(error.error.code, -32600);
    }

    let mut experimental = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    assert_eq!(
        list(
            &mut experimental,
            json!({"threadId": thread_id, "turnId": "turn", "deferLargeCommandOutput": true}),
        )
        .await?,
        full
    );
    for (commands, mcp) in [(true, false), (false, true), (true, true)] {
        params["deferOutput"] =
            json!({"commandExecution": commands, "mcpToolCall": mcp, "unknownItemKind": true});
        let mut expected = full.clone();
        let mut originals = Vec::new();
        if commands {
            for (i, original) in entries.iter().take(2).enumerate() {
                originals.push(original);
                expected["data"][i]["outputDeferred"] = json!(true);
                expected["data"][i]["item"]["aggregatedOutput"] = Value::Null;
            }
        }
        if mcp {
            for (entry, original) in expected["data"]
                .as_array_mut()
                .expect("list entries")
                .iter_mut()
                .zip(entries)
            {
                if matches!(
                    entry["item"]["id"].as_str(),
                    Some("large-mcp" | "connector-mcp" | "small-mcp")
                ) {
                    entry["outputDeferred"] = json!(true);
                    entry["item"]["result"]["content"] = json!([]);
                    originals.push(original);
                }
            }
        }
        let response = list(&mut experimental, params.clone()).await?;
        assert_eq!(response, expected);

        assert_eq!(
            read(&mut experimental, params.clone()).await?,
            selected(&response)
        );

        let page: ThreadItemsListResponse = serde_json::from_value(response)?;
        let deferred: Vec<_> = page
            .data
            .into_iter()
            .filter_map(|entry| ThreadItem::try_from(entry).err())
            .collect();
        let exact: Value = experimental
            .request(|request_id| ClientRequest::ThreadItemsRead {
                request_id,
                params: ThreadItemsReadParams {
                    thread_id: thread_id.to_string(),
                    turn_id: deferred
                        .first()
                        .expect("each opt-in defers an item")
                        .turn_id
                        .clone(),
                    item_ids: deferred.into_iter().map(|item| item.item_id).collect(),
                    defer_images: false,
                    defer_output: None,
                },
            })
            .await?;
        assert_eq!(exact, json!({"data": originals}));
    }

    let mut params = json!({"threadId": thread_id, "turnId": "turn", "deferImages": true});
    let projected = list(&mut experimental, params.clone()).await?;
    let by_id = read(&mut experimental, params.clone()).await?;
    assert_eq!(by_id, selected(&projected));
    let image = &by_id["data"][2]["item"]["content"][0];
    assert!(image.get("url").is_none());
    let mut reference = image["imageRef"].clone();
    assert_eq!(reference["sourceKey"], "message:0");
    reference["threadId"] = json!(thread_id);
    let id = experimental
        .send_request("thread/images/read", Some(reference))
        .await?;
    let recovered: Value = timeout(DEFAULT_READ_TIMEOUT, experimental.read_response(id)).await??;
    assert_eq!(recovered, json!({"url": url}));

    params["deferOutput"] = json!({"commandExecution": true, "mcpToolCall": true});
    let projected = list(&mut experimental, params.clone()).await?;
    assert_eq!(read(&mut experimental, params).await?, selected(&projected));
    assert_eq!(
        read(
            &mut experimental,
            json!({"threadId": thread_id, "turnId": "turn"})
        )
        .await?,
        selected(&full)
    );

    let across_turns = list(
        &mut experimental,
        json!({"threadId": thread_id, "deferOutput": {"commandExecution": true, "mcpToolCall": true}}),
    )
    .await?;
    assert_eq!(across_turns["data"], full["data"]);
    Ok(())
}

fn mcp_output_deferral_items(thread_id: codex_protocol::ThreadId) -> Result<Vec<RolloutItem>> {
    let text = |text: &str| json!({"type": "text", "text": text});
    let content = |blocks: Vec<Value>| json!({"result": {"content": blocks}});
    let oversized = "é".repeat(40 * 1024);
    let large = "x".repeat(4096);
    let plain = || text(&large);
    let notion = json!({"results": [{"object": "page", "url": "https://www.notion.so/page", "title": large}]}).to_string();
    let cases = [
        (
            "large-mcp",
            content(vec![text(&oversized), text("end of plain output")]),
        ),
        (
            "connector-mcp",
            json!({"server": "codex_apps", "connectorId": "fixture-connector", "linkId": "link-1"}),
        ),
        (
            "builtin-terminal",
            json!({"server": "codex_app", "tool": "read_thread_terminal"}),
        ),
        ("small-mcp", content(vec![text("x"), text("")])),
        ("empty-text", content(vec![text("")])),
        ("empty-result", content(vec![])),
        (
            "failed-mcp",
            json!({"status": "failed", "error": {"message": "tool failed"}}),
        ),
        ("running-mcp", json!({"status": "inProgress"})),
        ("missing-result", json!({"result": null})),
        (
            "annotated",
            content(vec![
                plain(),
                json!({"type": "text", "text": "caption", "annotations": {"audience": ["user"]}}),
            ]),
        ),
        (
            "image-result",
            content(vec![
                plain(),
                json!({"type": "image", "mimeType": "image/png", "data": "YQ=="}),
            ]),
        ),
        (
            "structured-result",
            json!({"result": {"content": [plain()], "structuredContent": {"title": "Source"}}}),
        ),
        (
            "metadata-result",
            json!({"result": {"content": [plain()], "_meta": {"uri": "ui://result"}}}),
        ),
        (
            "app-resource",
            json!({"server": "codex_apps", "connectorId": "fixture-connector", "mcpAppResourceUri": "ui://panel"}),
        ),
        ("legacy-app-ui", json!({"mcpAppResourceUri": "ui://panel"})),
        (
            "app-ui",
            json!({"mcpAppUi": {"resourceUri": "ui://panel", "preferredModelDisplayMode": "inline"}}),
        ),
        (
            "json-result",
            content(vec![text(&format!("\u{feff} {notion}"))]),
        ),
        (
            "mixed-json",
            content(vec![text(&oversized), text(" \n []")]),
        ),
        (
            "fenced-result",
            content(vec![plain(), text(" \n ```json\n{}\n```")]),
        ),
        (
            "tilde-fence",
            content(vec![plain(), text("~~~json\n{}\n~~~")]),
        ),
    ];
    let mut items = Vec::new();
    for (id, overrides) in cases {
        let mut call = json!({
            "id": id, "server": "fixture", "tool": "lookup", "status": "completed",
            "arguments": {"query": "saved"}, "pluginId": "fixture@local", "readOnlyHint": true,
            "result": {"content": [plain()]},
        });
        for (field, value) in overrides.as_object().expect("fixture overrides") {
            call[field] = value.clone();
        }
        items.push(paginated_completed_item(
            thread_id,
            "turn",
            CoreTurnItem::McpToolCall(serde_json::from_value(call)?),
        ));
    }
    Ok(items)
}

#[tokio::test]
async fn paginated_history_lists_and_legacy_reads_use_projected_turns_and_items() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = codex_protocol::ThreadId::default();
    let store = create_paginated_thread(codex_home.path(), thread_id).await?;
    let client_turn_id = "caller:history-turn/01";
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                    turn_attribution: None,
                    turn_id: "turn-1".to_string(),
                    client_turn_id: Some(client_turn_id.to_string()),
                    root_turn_id: None,
                    trace_id: None,
                    started_at: Some(10),
                    model_context_window: None,
                    collaboration_mode_kind: Default::default(),
                })),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "user-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "steer-1".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::AgentMessage(AgentMessageItem {
                        file_environment: None,
                        moderation: None,
                        id: "agent-1".to_string(),
                        content: vec![AgentMessageContent::Text {
                            text: "first".to_string(),
                        }],
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    }),
                ),
                paginated_completed_item(
                    thread_id,
                    "turn-1",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "steer-1".to_string(),
                        client_id: Some("updated-steer".to_string()),
                        content: Vec::new(),
                    }),
                ),
                RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                    root_turn_id: None,
                    turn_id: "turn-1".to_string(),
                    client_turn_id: Some(client_turn_id.to_string()),
                    last_agent_message: None,
                    error: None,
                    started_at: Some(10),
                    completed_at: Some(20),
                    duration_ms: Some(10_000),
                    time_to_first_token_ms: None,
                })),
                paginated_turn_started("turn-2"),
                paginated_completed_item(
                    thread_id,
                    "turn-2",
                    CoreTurnItem::UserMessage(UserMessageItem {
                        id: "user-2".to_string(),
                        client_id: None,
                        content: Vec::new(),
                    }),
                ),
            ],
        })
        .await?;
    store.shutdown_thread(thread_id).await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let expected_turn_1_full = Turn {
        id: "turn-1".to_string(),
        client_turn_id: Some(client_turn_id.to_string()),
        root_turn_id: None,
        items: vec![
            ThreadItemPayload::UserMessage {
                id: "user-1".to_string(),
                client_id: None,
                content: Vec::new(),
            },
            ThreadItemPayload::UserMessage {
                id: "steer-1".to_string(),
                client_id: Some("updated-steer".to_string()),
                content: Vec::new(),
            },
            ThreadItemPayload::AgentMessage {
                file_environment: None,
                moderation: None,
                id: "agent-1".to_string(),
                text: "first".to_string(),
                phase: None,
                memory_citation: None,
                delivery: None,
                questions: None,
            },
        ]
        .into_iter()
        .map(|payload| codex_app_server_protocol::ThreadItem {
            payload,
            started_at_ms: Some(0),
            completed_at_ms: Some(1),
        })
        .collect(),
        items_view: TurnItemsView::Full,
        status: TurnStatus::Completed,
        error: None,
        started_at: Some(10),
        completed_at: Some(20),
        duration_ms: Some(10_000),
    };
    let expected_turn_2_full = Turn {
        id: "turn-2".to_string(),
        client_turn_id: None,
        root_turn_id: None,
        items: vec![ThreadItemPayload::UserMessage {
            id: "user-2".to_string(),
            client_id: None,
            content: Vec::new(),
        }]
        .into_iter()
        .map(|payload| codex_app_server_protocol::ThreadItem {
            payload,
            started_at_ms: Some(0),
            completed_at_ms: Some(1),
        })
        .collect(),
        items_view: TurnItemsView::Full,
        status: TurnStatus::Interrupted,
        error: None,
        started_at: Some(10),
        completed_at: None,
        duration_ms: None,
    };
    let expected_full_turns = vec![expected_turn_1_full.clone(), expected_turn_2_full.clone()];

    let preview = read_turns_page_with_metadata(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(2),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert!(preview.items_revision.is_some());

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse {
        thread: unloaded_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(unloaded_thread.turns, expected_full_turns);

    let legacy_resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread: legacy_thread,
        items_revision,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(legacy_resume_id)).await??;
    assert_eq!(legacy_thread.turns, expected_full_turns);
    assert_eq!(items_revision, preview.items_revision);

    let loaded_read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let loaded_read_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(loaded_read_id)),
    )
    .await??;
    let ThreadReadResponse {
        thread: loaded_read_thread,
        ..
    } = to_response::<ThreadReadResponse>(loaded_read_resp)?;
    assert_eq!(loaded_read_thread.turns, expected_full_turns);

    let initial_page_resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(1),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread: initial_page_thread,
        initial_turns_page,
        ..
    } = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_response(initial_page_resume_id),
    )
    .await??;
    assert!(initial_page_thread.turns.is_empty());
    assert_eq!(
        initial_turns_page.expect("initial turns page").data,
        vec![expected_turn_2_full]
    );

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        turns_backwards_cursor,
        items_backwards_cursor,
        items_revision,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    assert!(thread.turns.is_empty());
    assert_eq!(items_revision, preview.items_revision);
    let turns_backwards_cursor =
        turns_backwards_cursor.expect("resume should return a turn head cursor");
    let items_backwards_cursor =
        items_backwards_cursor.expect("resume should return an item head cursor");

    let rejoin_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        turns_backwards_cursor: rejoin_turns_backwards_cursor,
        items_backwards_cursor: rejoin_items_backwards_cursor,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(rejoin_id)).await??;
    assert_eq!(
        rejoin_turns_backwards_cursor.as_deref(),
        Some(turns_backwards_cursor.as_str())
    );
    assert_eq!(
        rejoin_items_backwards_cursor.as_deref(),
        Some(items_backwards_cursor.as_str())
    );

    let ThreadTurnsListResponse {
        data,
        items_revision,
        ..
    } = read_turns_page_with_metadata(
        &mut mcp,
        thread_id,
        Some(turns_backwards_cursor),
        Some(2),
        SortDirection::Desc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(items_revision, preview.items_revision);
    assert_eq!(
        data.into_iter()
            .map(|entry| entry.turn.id)
            .collect::<Vec<_>>(),
        vec!["turn-2", "turn-1"]
    );

    let ThreadItemsListResponse { data, .. } = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        Some(items_backwards_cursor.clone()),
        Some(3),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(
        data.into_iter()
            .map(|entry| entry.item.id().to_string())
            .collect::<Vec<_>>(),
        vec!["user-2", "agent-1", "steer-1"]
    );

    let ThreadItemsListResponse { data, .. } = read_items_page(
        &mut mcp,
        thread_id,
        Some("turn-1"),
        Some(items_backwards_cursor),
        Some(2),
        SortDirection::Desc,
    )
    .await?;
    assert_eq!(
        data.into_iter()
            .map(|entry| entry.item.id().to_string())
            .collect::<Vec<_>>(),
        vec!["agent-1", "steer-1"]
    );

    let first_page = read_turns_page_with_metadata(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Asc,
        Some(TurnItemsView::Summary),
    )
    .await?;
    assert_eq!(first_page.items_revision, preview.items_revision);
    assert!(first_page.data[0].metadata.is_none());
    let first_page = TurnsPage::from(first_page);
    assert_eq!(
        first_page.data,
        vec![Turn {
            id: "turn-1".to_string(),
            client_turn_id: Some(client_turn_id.to_string()),
            root_turn_id: None,
            items: vec![
                ThreadItemPayload::UserMessage {
                    id: "user-1".to_string(),
                    client_id: None,
                    content: Vec::new(),
                },
                ThreadItemPayload::AgentMessage {
                    file_environment: None,
                    moderation: None,
                    id: "agent-1".to_string(),
                    text: "first".to_string(),
                    phase: None,
                    memory_citation: None,
                    delivery: None,
                    questions: None,
                },
            ]
            .into_iter()
            .map(|payload| codex_app_server_protocol::ThreadItem {
                payload,
                started_at_ms: Some(0),
                completed_at_ms: Some(1)
            })
            .collect(),
            items_view: TurnItemsView::Summary,
            status: TurnStatus::Completed,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
        }]
    );
    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(1),
                sort_direction: Some(SortDirection::Asc),
                items_view: Some(TurnItemsView::Summary),
            }),
            ..Default::default()
        })
        .await?;
    let resumed: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;
    assert_eq!(
        resumed.initial_turns_page.expect("summary page").data,
        first_page.data
    );
    let next_cursor = first_page.next_cursor.expect("next turn cursor");
    let second_page = read_turns_page(
        &mut mcp,
        thread_id,
        Some(next_cursor),
        Some(1),
        SortDirection::Asc,
        Some(TurnItemsView::NotLoaded),
    )
    .await?;
    assert_eq!(
        second_page.data,
        vec![Turn {
            id: "turn-2".to_string(),
            client_turn_id: None,
            root_turn_id: None,
            items: Vec::new(),
            items_view: TurnItemsView::NotLoaded,
            status: TurnStatus::Interrupted,
            error: None,
            started_at: Some(10),
            completed_at: None,
            duration_ms: None,
        }]
    );

    let full_page = read_turns_page(
        &mut mcp,
        thread_id,
        /*cursor*/ None,
        Some(1),
        SortDirection::Asc,
        Some(TurnItemsView::Full),
    )
    .await?;
    assert_eq!(full_page.data, vec![expected_turn_1_full]);

    let first_items_page = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        /*cursor*/ None,
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(
        first_items_page.data,
        vec![ThreadItemEntry {
            turn_id: "turn-1".to_string(),
            output_deferred: false,
            item: codex_app_server_protocol::ThreadItem {
                payload: ThreadItemPayload::UserMessage {
                    id: "user-1".to_string(),
                    client_id: None,
                    content: Vec::new(),
                },
                started_at_ms: Some(0),
                completed_at_ms: Some(1)
            },
            started_at_ms: Some(0),
            completed_at_ms: Some(1),
        }]
    );
    let second_items_page = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        Some(first_items_page.next_cursor.expect("next item cursor")),
        Some(1),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(second_items_page.data.len(), 1);
    assert_eq!(second_items_page.data[0].turn_id, "turn-1");
    assert_eq!(second_items_page.data[0].item.id(), "steer-1");
    let third_items_page = read_items_page(
        &mut mcp,
        thread_id,
        /*turn_id*/ None,
        Some(second_items_page.next_cursor.expect("next item cursor")),
        Some(2),
        SortDirection::Asc,
    )
    .await?;
    assert_eq!(third_items_page.data.len(), 2);
    assert_eq!(third_items_page.data[0].turn_id, "turn-1");
    assert_eq!(third_items_page.data[0].item.id(), "agent-1");
    assert_eq!(third_items_page.data[1].turn_id, "turn-2");
    assert_eq!(third_items_page.data[1].item.id(), "user-2");

    let anchor_params = ThreadItemsListParams {
        thread_id: thread_id.to_string(),
        defer_images: false,
        turn_id: Some("turn-1".to_string()),
        cursor: None,
        limit: Some(1),
        sort_direction: None,
        defer_output: None,
    };
    for direction in [None, Some(SortDirection::Desc)] {
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                limit: Some(10),
                sort_direction: direction,
                ..anchor_params.clone()
            })
            .await?;
        let ordinary: ThreadItemsListResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
        assert_eq!(ordinary.data.len(), 3);
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                cursor: Some(ThreadItemsListCursor::Anchor(ThreadItemsListAnchor::Item {
                    item_id: ordinary.data[0].item.id().to_string(),
                })),
                sort_direction: direction,
                ..anchor_params.clone()
            })
            .await?;
        let anchored: ThreadItemsListResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
        assert_eq!(anchored.data, ordinary.data[1..2]);
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                cursor: Some(ThreadItemsListCursor::Opaque(
                    anchored
                        .next_cursor
                        .expect("anchored page has a continuation"),
                )),
                sort_direction: direction,
                ..anchor_params.clone()
            })
            .await?;
        let continued: ThreadItemsListResponse =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request)).await??;
        assert_eq!(continued.data, ordinary.data[2..]);
        assert_eq!(continued.next_cursor, None);
    }
    for (turn_id, anchor, message) in [
        (
            None,
            "steer-1",
            "turnId is required when cursor is an item anchor",
        ),
        (
            Some("turn-1"),
            "missing",
            "cursor.itemId does not identify an item in the requested history scope",
        ),
    ] {
        let request = mcp
            .send_thread_items_list_request(ThreadItemsListParams {
                turn_id: turn_id.map(str::to_string),
                cursor: Some(ThreadItemsListCursor::Anchor(ThreadItemsListAnchor::Item {
                    item_id: anchor.to_string(),
                })),
                ..anchor_params.clone()
            })
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(request)),
        )
        .await??;
        assert_eq!(
            (error.error.code, error.error.message.as_str()),
            (-32602, message)
        );
    }
    let read_id = mcp
        .send_thread_items_read_request(ThreadItemsReadParams {
            thread_id: thread_id.to_string(),
            item_ids: vec![
                "agent-1".to_string(),
                "steer-1".to_string(),
                "user-2".to_string(),
                "missing".to_string(),
            ],
            turn_id: "turn-1".to_string(),
            defer_images: false,
            defer_output: None,
        })
        .await?;
    let read: ThreadItemsReadResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(
        read.data,
        vec![
            ThreadItemEntry {
                turn_id: "turn-1".to_string(),
                output_deferred: false,
                item: codex_app_server_protocol::ThreadItem {
                    payload: ThreadItemPayload::UserMessage {
                        id: "steer-1".to_string(),
                        client_id: Some("updated-steer".to_string()),
                        content: Vec::new(),
                    },
                    started_at_ms: Some(0),
                    completed_at_ms: Some(1)
                },
                started_at_ms: Some(0),
                completed_at_ms: Some(1),
            },
            ThreadItemEntry {
                turn_id: "turn-1".to_string(),
                output_deferred: false,
                item: codex_app_server_protocol::ThreadItem {
                    payload: ThreadItemPayload::AgentMessage {
                        file_environment: None,
                        moderation: None,
                        id: "agent-1".to_string(),
                        text: "first".to_string(),
                        phase: None,
                        memory_citation: None,
                        delivery: None,
                        questions: None,
                    },
                    started_at_ms: Some(0),
                    completed_at_ms: Some(1)
                },
                started_at_ms: Some(0),
                completed_at_ms: Some(1),
            },
        ]
    );

    let turn_start_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: thread_id.to_string(),
            client_user_message_id: None,
            input: vec![UserInput::Text {
                text: "continue after legacy resume".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_start_id)).await??;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse {
        thread: loaded_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(&loaded_thread.turns[..2], expected_full_turns);
    assert_eq!(
        turn_user_texts(&loaded_thread.turns),
        vec!["continue after legacy resume"]
    );

    Ok(())
}

#[tokio::test]
async fn thread_items_read_validates_ids_before_history_access() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let read_id = mcp
        .send_thread_items_list_request(ThreadItemsListParams {
            thread_id: "00000000-0000-4000-8000-000000000123".to_string(),
            defer_images: false,
            turn_id: None,
            cursor: None,
            limit: None,
            sort_direction: None,
            defer_output: None,
        })
        .await?;
    let read_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(read_id)),
    )
    .await??;

    assert_eq!(read_err.error.code, -32601);
    assert_eq!(
        read_err.error.message,
        "thread/items/list is not supported yet"
    );

    let read = ThreadItemsReadParams {
        thread_id: "00000000-0000-4000-8000-000000000123".to_string(),
        item_ids: vec!["item".to_string()],
        turn_id: "turn".to_string(),
        defer_images: false,
        defer_output: None,
    };
    for item_ids in [
        Vec::new(),
        (0..101).map(|index| index.to_string()).collect(),
    ] {
        let id = mcp
            .send_thread_items_read_request(ThreadItemsReadParams {
                item_ids,
                ..read.clone()
            })
            .await?;
        let error: JSONRPCError = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(id)),
        )
        .await??;
        assert_eq!(error.error.code, -32600);
        assert_eq!(error.error.message, "itemIds must contain 1 to 100 IDs");
    }

    let max_read_id = mcp
        .send_thread_items_read_request(ThreadItemsReadParams {
            item_ids: (0..100).map(|index| index.to_string()).collect(),
            ..read
        })
        .await?;
    let max_read_error: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(max_read_id)),
    )
    .await??;
    assert_eq!(max_read_error.error.code, -32601);

    Ok(())
}

#[test_case::test_case("spend_limit_reached", CodexErrorInfo::GatewaySpendLimitExceeded, "Ask in #ai-access.", "Ask in #ai-access."; "gateway_spend_limit_reached")]
#[test_case::test_case("api_key_spend_limit_exceeded", CodexErrorInfo::ApiKeySpendLimitExceeded, "Request denied", "Your API key has reached its spend limit."; "api_key_spend_limit_exceeded")]
#[test_case::test_case("project_spend_limit_exceeded", CodexErrorInfo::ProjectSpendLimitExceeded, "Request denied", "Your API project has reached its spend limit."; "project_spend_limit_exceeded")]
#[test_case::test_case("organization_spend_limit_exceeded", CodexErrorInfo::OrganizationSpendLimitExceeded, "Request denied", "Your API organization has reached its spend limit."; "organization_spend_limit_exceeded")]
#[test_case::test_case("model_not_found", CodexErrorInfo::ModelNotFound, "Access to this deployment ended.", "Access to this deployment ended."; "model_not_found")]
#[test_case::test_case("inference_hook_denied", CodexErrorInfo::InferenceHookDenied, "Blocked by the workspace hook.", "Blocked by the workspace hook."; "inference_hook_denied")]
#[tokio::test]
async fn thread_read_preserves_provider_error_after_failed_turn(
    code: &str,
    expected: CodexErrorInfo,
    provider_message: &str,
    expected_message: &str,
) -> Result<()> {
    let server = responses::start_mock_server().await;
    let response = if code == "spend_limit_reached" {
        wiremock::ResponseTemplate::new(429)
            .insert_header("x-codex-primary-used-percent", "100")
            .set_body_json(json!({"error": {
                "type": "usage_limit_reached",
                "code": code,
                "message": provider_message,
            }}))
    } else {
        responses::sse_response(responses::sse_failed("resp-1", code, provider_message))
    };
    let response_mock = responses::mount_response_once(&server, response).await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let ThreadStartResponse { thread, .. } = mcp
        .start_thread(ThreadStartParams {
            model: Some("mock-model".to_string()),
            ..Default::default()
        })
        .await?;

    let turn_start_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: thread.id.clone(),
            client_user_message_id: None,
            input: vec![UserInput::Text {
                text: "fail this turn".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_start_id)).await??;
    if code == "spend_limit_reached" {
        let update: AccountRateLimitsUpdatedNotification = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_notification("account/rateLimits/updated"),
        )
        .await??;
        assert_eq!(
            update.rate_limits.primary.map(|window| window.used_percent),
            Some(100)
        );
    }
    let live: ErrorNotification =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_notification("error")).await??;
    assert!(!live.will_retry);
    assert_eq!(live.error.codex_error_info, Some(expected));
    assert_eq!(live.error.message, expected_message);
    let completed: TurnCompletedNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_notification("turn/completed"),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Failed);
    assert_eq!(completed.turn.error.as_ref(), Some(&live.error));

    let read_id = mcp
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread.id,
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;

    assert_eq!(thread.status, ThreadStatus::SystemError);
    assert_eq!(
        thread.turns.last().and_then(|turn| turn.error.as_ref()),
        Some(&live.error)
    );
    assert_eq!(response_mock.requests().len(), 1);

    let recovered = responses::mount_sse_once(
        &server,
        responses::sse(vec![
            responses::ev_response_created("recovered"),
            responses::ev_completed("recovered"),
        ]),
    )
    .await;
    let next = mcp
        .start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread.id,
            input: vec![UserInput::Text {
                text: "try again".into(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    assert_ne!(next.turn.id, completed.turn.id);
    assert_eq!(next.turn.status, TurnStatus::Completed);
    recovered.single_request();
    Ok(())
}

fn append_user_message(path: &Path, timestamp: &str, text: &str) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    writeln!(
        file,
        "{}",
        json!({
            "timestamp": timestamp,
            "type":"event_msg",
            "payload": {
                "type":"user_message",
                "message": text,
                "text_elements": [],
                "local_images": []
            }
        })
    )
}

fn append_agent_message(path: &Path, timestamp: &str, text: &str) -> anyhow::Result<()> {
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    writeln!(
        file,
        "{}",
        json!({
            "timestamp": timestamp,
            "type": "event_msg",
            "payload": serde_json::to_value(EventMsg::AgentMessage(AgentMessageEvent {
                file_environment: None,
                moderation: None,
                message: text.to_string(),
                phase: None,
                memory_citation: None,
                delivery: None,
                questions: None,
            }))?,
        })
    )?;
    Ok(())
}

fn append_thread_rollback(path: &Path, timestamp: &str, num_turns: u32) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    writeln!(
        file,
        "{}",
        json!({
            "timestamp": timestamp,
            "type":"event_msg",
            "payload": {
                "type":"thread_rolled_back",
                "num_turns": num_turns
            }
        })
    )
}

async fn read_single_turn_items_view(
    mcp: &mut TestAppServer,
    thread_id: &str,
    items_view: Option<TurnItemsView>,
) -> anyhow::Result<codex_app_server_protocol::Turn> {
    let read_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor: None,
            limit: Some(10),
            sort_direction: Some(SortDirection::Asc),
            items_view,
        })
        .await?;
    let read_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(read_id)),
    )
    .await??;
    let TurnsPage { mut data, .. } = to_response::<TurnsPage>(read_resp)?;
    assert_eq!(data.len(), 1);
    Ok(data.remove(0))
}

async fn read_turns_page(
    mcp: &mut TestAppServer,
    thread_id: codex_protocol::ThreadId,
    cursor: Option<String>,
    limit: Option<u32>,
    sort_direction: SortDirection,
    items_view: Option<TurnItemsView>,
) -> Result<TurnsPage> {
    read_turns_page_with_metadata(mcp, thread_id, cursor, limit, sort_direction, items_view)
        .await
        .map(Into::into)
}

async fn read_turns_page_with_metadata(
    mcp: &mut TestAppServer,
    thread_id: codex_protocol::ThreadId,
    cursor: Option<String>,
    limit: Option<u32>,
    sort_direction: SortDirection,
    items_view: Option<TurnItemsView>,
) -> Result<ThreadTurnsListResponse> {
    let request_id = mcp
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            cursor,
            limit,
            sort_direction: Some(sort_direction),
            items_view,
        })
        .await?;
    let response: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await??;
    to_response(response)
}

async fn read_items_page(
    mcp: &mut TestAppServer,
    thread_id: codex_protocol::ThreadId,
    turn_id: Option<&str>,
    cursor: Option<String>,
    limit: Option<u32>,
    sort_direction: SortDirection,
) -> Result<ThreadItemsListResponse> {
    let request_id = mcp
        .send_thread_items_list_request(ThreadItemsListParams {
            thread_id: thread_id.to_string(),
            defer_images: false,
            turn_id: turn_id.map(str::to_string),
            cursor: cursor.map(ThreadItemsListCursor::Opaque),
            limit,
            sort_direction: Some(sort_direction),
            defer_output: None,
        })
        .await?;
    let response: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await??;
    to_response(response)
}

async fn create_paginated_thread(
    codex_home: &Path,
    thread_id: codex_protocol::ThreadId,
) -> Result<LocalThreadStore> {
    create_paginated_thread_with_images(codex_home, thread_id, RolloutImageMode::Inline).await
}

async fn create_paginated_thread_with_images(
    codex_home: &Path,
    thread_id: codex_protocol::ThreadId,
    rollout_image_mode: RolloutImageMode,
) -> Result<LocalThreadStore> {
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.abs());
    let state_db =
        codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: codex_protocol::protocol::ThreadHistoryMode::Paginated,
            history_base: None,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(codex_home.to_path_buf()),
                model_provider: "mock_provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode,
            },
        })
        .await?;
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await?;
    Ok(store)
}

fn paginated_turn_started(turn_id: &str) -> RolloutItem {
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

fn paginated_turn_completed(turn_id: &str) -> RolloutItem {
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

fn paginated_completed_item(
    thread_id: codex_protocol::ThreadId,
    turn_id: &str,
    item: CoreTurnItem,
) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
        content_token_count: None,
        thread_id,
        turn_id: turn_id.to_string(),
        item,
        started_at_ms: Some(0),
        completed_at_ms: 1,
    }))
}

fn turn_user_texts(turns: &[codex_app_server_protocol::Turn]) -> Vec<&str> {
    turns
        .iter()
        .filter_map(|turn| match &turn.items.first()?.payload {
            ThreadItemPayload::UserMessage { content, .. } => match content.first()? {
                UserInput::Text { text, .. } => Some(text.as_str()),
                UserInput::Image { .. }
                | UserInput::LocalImage { .. }
                | UserInput::Audio { .. }
                | UserInput::LocalAudio { .. }
                | UserInput::Skill { .. }
                | UserInput::Mention { .. } => None,
            },
            _ => None,
        })
        .collect()
}

fn turn_agent_texts(turns: &[codex_app_server_protocol::Turn]) -> Vec<&str> {
    turns
        .iter()
        .flat_map(Turn::item_payloads)
        .filter_map(|item| match item {
            ThreadItemPayload::AgentMessage { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

struct InMemoryThreadStoreId {
    store_id: String,
}

impl Drop for InMemoryThreadStoreId {
    fn drop(&mut self) {
        InMemoryThreadStore::remove_id(&self.store_id);
    }
}

async fn seed_pathless_store_thread(
    store: &InMemoryThreadStore,
    thread_id: codex_protocol::ThreadId,
) -> Result<()> {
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
            source: ProtocolSessionSource::Cli,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: Default::default(),
            history_base: None,
            last_inherited_turn_id: None,
            inherited_history_visibility: Default::default(),
            subagent_history_start_ordinal: None,
            persistence_mode: Default::default(),
            initial_rollout_ordinal: 0,
            initial_window_id: ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: None,
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Disabled,
                rollout_image_mode: RolloutImageMode::Inline,
            },
        })
        .await?;
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: store_history_items(),
        })
        .await?;
    store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id,
            patch: ThreadMetadataPatch {
                name: Some(Some("named pathless thread".to_string())),
                ..Default::default()
            },
            include_archived: true,
        })
        .await?;
    Ok(())
}

fn store_history_items() -> Vec<RolloutItem> {
    vec![RolloutItem::EventMsg(EventMsg::UserMessage(
        UserMessageEvent {
            client_id: None,
            message: "history from store".to_string(),
            images: None,
            local_images: Vec::new(),
            audio: Some(vec!["https://example.com/recording.mp3".to_string()]),
            local_audio: vec!["recording.wav".into()],
            text_elements: Vec::new(),
            ..Default::default()
        },
    ))]
}
