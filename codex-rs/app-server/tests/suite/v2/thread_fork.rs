use anyhow::Result;
use app_test_support::ChatGptAuthFixture;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_fake_paginated_rollout;
use app_test_support::create_fake_rollout;
use app_test_support::create_fake_rollout_with_token_usage;
use app_test_support::create_mock_responses_server_repeating_assistant;
use app_test_support::create_mock_responses_server_sequence_unchecked;
use app_test_support::rollout_path;
use app_test_support::to_response;
use app_test_support::write_chatgpt_auth;
use app_test_support::write_models_cache;
use codex_app_server_protocol::ActivePermissionProfile;
use codex_app_server_protocol::ApprovalsReviewer;
use codex_app_server_protocol::AskForApproval;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::DeprecationNoticeNotification;
use codex_app_server_protocol::DynamicToolFunctionSpec;
use codex_app_server_protocol::DynamicToolSpec;
use codex_app_server_protocol::FunctionCallOutputKind;
use codex_app_server_protocol::JSONRPCError;
use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::McpServerRefreshResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::SandboxMode;
use codex_app_server_protocol::SandboxPolicy;
use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::SessionSource;
use codex_app_server_protocol::SortDirection;
use codex_app_server_protocol::ThreadAttachmentAddParams;
use codex_app_server_protocol::ThreadAttachmentAddResponse;
use codex_app_server_protocol::ThreadAttachmentListParams;
use codex_app_server_protocol::ThreadAttachmentListResponse;
use codex_app_server_protocol::ThreadAttachmentRemoveParams;
use codex_app_server_protocol::ThreadAttachmentRemoveResponse;
use codex_app_server_protocol::ThreadClosedNotification;
use codex_app_server_protocol::ThreadForkParams;
use codex_app_server_protocol::ThreadForkResponse;
use codex_app_server_protocol::ThreadHistoryMode;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadListParams;
use codex_app_server_protocol::ThreadListResponse;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadSearchOccurrencesParams;
use codex_app_server_protocol::ThreadSearchOccurrencesResponse;
use codex_app_server_protocol::ThreadSource;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadStartedNotification;
use codex_app_server_protocol::ThreadStatus;
use codex_app_server_protocol::ThreadStatusChangedNotification;
use codex_app_server_protocol::ThreadTurnsListParams;
use codex_app_server_protocol::ThreadUnsubscribeParams;
use codex_app_server_protocol::ThreadUnsubscribeResponse;
use codex_app_server_protocol::TurnItemsView;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::TurnToolOutput;
use codex_app_server_protocol::TurnsPage;
use codex_app_server_protocol::UserInput;
use codex_config::types::AuthCredentialsStoreMode;
use codex_core::config::ConfigBuilder;
use codex_core::test_support::all_model_presets;
use codex_core::test_support::construct_model_info_offline;
use codex_features::Feature;
use codex_login::REFRESH_TOKEN_URL_OVERRIDE_ENV_VAR;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ApprovalsReviewer as ProtocolApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::Settings;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::items::AgentMessageContent;
use codex_protocol::items::AgentMessageItem;
use codex_protocol::items::ReasoningItem;
use codex_protocol::items::TurnItem as CoreTurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::FunctionCallOutputBody;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::openai_models::ReasoningEffort;
use codex_protocol::protocol::AskForApproval as ProtocolAskForApproval;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SegmentPreviousTurnSettings;
use codex_protocol::protocol::SessionSource as ProtocolSessionSource;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::CompactedItem;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
use codex_rollout::append_rollout_item_to_path;
use codex_rollout::append_thread_name;
use codex_rollout::materialize_rollout_items;
use codex_rollout::read_session_meta_line;
use codex_state::StateRuntime;
use codex_thread_store::AppendThreadItemsParams;
use codex_thread_store::CreateThreadParams;
use codex_thread_store::FreezeRolloutSegmentParams;
use codex_thread_store::LocalThreadStore;
use codex_thread_store::LocalThreadStoreConfig;
use codex_thread_store::PersistContext;
use codex_thread_store::ThreadPersistenceMetadata;
use codex_thread_store::ThreadStore;
use codex_utils_absolute_path::test_support::PathExt;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use tempfile::TempDir;
use test_case::test_case;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

use super::analytics::assert_basic_thread_initialized_event;
use super::analytics::mount_analytics_capture;
use super::analytics::thread_initialized_event;
use super::analytics::wait_for_analytics_payload;

#[cfg(windows)]
const DEFAULT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(25);
#[cfg(not(windows))]
const DEFAULT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

fn assert_reference_backed_fork_checkpoint(items: &[RolloutItem]) {
    assert!(matches!(items.first(), Some(RolloutItem::SessionMeta(_))));
    assert!(matches!(
        items.get(1),
        Some(RolloutItem::RolloutReference(_))
    ));
    assert_eq!(
        items
            .iter()
            .filter(|item| matches!(item, RolloutItem::RolloutReference(_)))
            .count(),
        1,
        "a persistent fork must contain exactly one inherited-history reference"
    );
    codex_rollout::validate_certified_segment_state_checkpoint(&items[2..])
        .expect("fork-local records must form one certified state checkpoint");
    assert!(
        !items.iter().any(|item| matches!(
            item,
            RolloutItem::ResponseItem(_)
                | RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_),
                    ..
                }
        )),
        "a completed fork must not copy canonical parent activity rows"
    );
}

fn assert_history_base_backed_fork_checkpoint(items: &[RolloutItem]) {
    let Some(RolloutItem::SessionMeta(metadata)) = items.first() else {
        panic!("history-base-backed fork must start with session metadata");
    };
    assert!(
        metadata.meta.history_base.is_some(),
        "Paginated fork must persist its inherited boundary in SessionMeta.history_base"
    );
    assert!(
        items
            .iter()
            .all(|item| !matches!(item, RolloutItem::RolloutReference(_))),
        "Paginated fork must not retain a compatibility RolloutReference"
    );
    let checkpoint_start = items
        .iter()
        .position(|item| matches!(item, RolloutItem::Compacted(_)))
        .expect("history-base-backed fork must contain a compacted checkpoint");
    assert_eq!(
        checkpoint_start,
        1,
        "checkpoint must immediately follow session metadata; prefix: {:#?}",
        &items[..checkpoint_start]
    );
    codex_rollout::validate_certified_segment_state_checkpoint(&items[checkpoint_start..])
        .expect("fork-local records must form one certified state checkpoint");
    assert!(
        !items.iter().any(|item| matches!(
            item,
            RolloutItem::ResponseItem(_)
                | RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_),
                    ..
                }
        )),
        "a completed fork must not copy canonical parent activity rows"
    );
}

async fn list_threads(mcp: &mut TestAppServer) -> Result<ThreadListResponse> {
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
            model_providers: None,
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
    let list_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(list_id)),
    )
    .await??;
    to_response::<ThreadListResponse>(list_resp)
}

#[tokio::test]
async fn thread_fork_creates_new_thread_and_emits_started() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let preview = "Saved user message";
    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        preview,
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let original_path = codex_home
        .path()
        .join("sessions")
        .join("2025")
        .join("01")
        .join("05")
        .join(format!(
            "rollout-2025-01-05T12-00-00-{conversation_id}.jsonl"
        ));
    assert!(
        original_path.exists(),
        "expected original rollout to exist at {}",
        original_path.display()
    );
    let mut session_meta = read_session_meta_line(&original_path).await?;
    session_meta.meta.multi_agent_version = Some(MultiAgentVersion::V1);
    append_rollout_item_to_path(
        &original_path,
        &RolloutItem::SessionMeta(Box::new(session_meta)),
    )
    .await?;
    let original_contents = std::fs::read_to_string(&original_path)?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            thread_source: Some(ThreadSource::User),
            ..Default::default()
        })
        .await?;
    let fork_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(fork_id)),
    )
    .await??;
    let fork_result = fork_resp.result.clone();
    let ThreadForkResponse { thread, .. } = to_response::<ThreadForkResponse>(fork_resp)?;

    // Wire contract: thread title field is `name`, serialized as null when unset.
    let thread_json = fork_result
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/fork result.thread must be an object");
    assert_eq!(
        thread_json.get("sessionId").and_then(Value::as_str),
        Some(thread.session_id.as_str()),
        "forked threads should serialize `sessionId` on the thread object"
    );
    assert_eq!(
        thread_json.get("name"),
        Some(&Value::Null),
        "forked threads do not inherit a name; expected `name: null`"
    );
    assert_eq!(
        fork_result.get("sessionId"),
        None,
        "thread/fork should not serialize a top-level `sessionId`"
    );

    let after_contents = std::fs::read_to_string(&original_path)?;
    assert_eq!(
        after_contents, original_contents,
        "fork should not mutate the original rollout file"
    );

    assert_ne!(thread.id, conversation_id);
    assert_eq!(thread.session_id, thread.id);
    assert_eq!(thread.forked_from_id, Some(conversation_id.clone()));
    assert_eq!(thread.model_provider, "mock_provider");
    assert_eq!(thread.status, ThreadStatus::Idle);
    let thread_path = thread.path.clone().expect("thread path");
    assert!(thread_path.as_path().is_absolute());
    assert_ne!(thread_path.as_path(), original_path);
    assert_eq!(
        (
            read_session_meta_line(&original_path)
                .await?
                .meta
                .account_scoped,
            read_session_meta_line(thread_path.as_path())
                .await?
                .meta
                .account_scoped,
        ),
        (false, true),
        "forking legacy history creates a newly account-scoped thread"
    );
    let physical_items = RolloutRecorder::load_rollout_items(thread_path.as_path())
        .await?
        .0;
    assert!(matches!(
        physical_items.as_slice(),
        [
            RolloutItem::SessionMeta(_),
            RolloutItem::RolloutReference(_),
            ..
        ]
    ));
    let RolloutItem::RolloutReference(reference) = &physical_items[1] else {
        unreachable!("physical fork layout checked above")
    };
    assert_eq!(reference.nth_user_message, None);
    assert_eq!(thread.preview, preview);
    assert!(
        !physical_items.iter().any(|item| {
            matches!(item, RolloutItem::ResponseItem(_))
                && serde_json::to_string(item).is_ok_and(|serialized| serialized.contains(preview))
        }),
        "forked rollout must not copy the inherited source message as an activity record"
    );
    assert!(thread.cwd.as_path().is_absolute());
    assert_eq!(thread.source, SessionSource::VsCode);
    assert_eq!(thread.thread_source, Some(ThreadSource::User));
    assert_eq!(thread.name, None);

    assert_eq!(
        thread.turns.len(),
        1,
        "expected forked thread to include one turn"
    );
    let turn = &thread.turns[0];
    assert_eq!(turn.status, TurnStatus::Interrupted);
    assert_eq!(turn.items.len(), 1, "expected user message item");
    match &turn.items[0].payload {
        ThreadItemPayload::UserMessage { content, .. } => {
            assert_eq!(
                content,
                &vec![UserInput::Text {
                    text: preview.to_string(),
                    text_elements: Vec::new(),
                }]
            );
        }
        other => panic!("expected user message item, got {other:?}"),
    }

    // A corresponding thread/started notification should arrive.
    let deadline = tokio::time::Instant::now() + DEFAULT_READ_TIMEOUT;
    let notif = loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = timeout(remaining, mcp.read_next_message()).await??;
        let JSONRPCMessage::Notification(notif) = message else {
            continue;
        };
        if notif.method == "thread/status/changed" {
            let status_changed: ThreadStatusChangedNotification =
                serde_json::from_value(notif.params.expect("params must be present"))?;
            if status_changed.thread_id == thread.id {
                anyhow::bail!(
                    "thread/fork should introduce the thread without a preceding thread/status/changed"
                );
            }
            continue;
        }
        if notif.method == "thread/started" {
            break notif;
        }
    };
    let started_params = notif.params.clone().expect("params must be present");
    let started_thread_json = started_params
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/started params.thread must be an object");
    assert_eq!(
        started_thread_json.get("name"),
        Some(&Value::Null),
        "thread/started must serialize `name: null` when unset"
    );
    assert_eq!(
        started_thread_json.get("turns"),
        Some(&json!([])),
        "thread/started must not emit copied fork turns"
    );
    assert_eq!(
        started_thread_json
            .get("threadSource")
            .and_then(Value::as_str),
        Some("user"),
        "thread/started should preserve the caller-supplied fork origin"
    );
    let started: ThreadStartedNotification =
        serde_json::from_value(notif.params.expect("params must be present"))?;
    let mut expected_started_thread = thread;
    expected_started_thread.turns.clear();
    assert_eq!(started.thread, expected_started_thread);

    Ok(())
}

#[tokio::test]
async fn thread_fork_preserves_persisted_approvals_reviewer() -> Result<()> {
    assert_thread_fork_preserves_persisted_approvals_reviewer(ThreadHistoryMode::Legacy).await
}

#[tokio::test]
async fn paginated_thread_fork_preserves_persisted_approvals_reviewer() -> Result<()> {
    assert_thread_fork_preserves_persisted_approvals_reviewer(ThreadHistoryMode::Paginated).await
}

#[test_case::test_case(true; "warm_parent")]
#[test_case::test_case(false; "cold_parent")]
#[tokio::test]
async fn bounded_paginated_fork_preserves_latest_multi_agent_version(
    resume_parent: bool,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    let fixture_home = TempDir::new()?;
    for home in [&codex_home, &fixture_home] {
        MockResponsesConfig::new(&server.uri())
            .disable_feature(Feature::MultiAgentV2)
            .write(home.path())?;
    }
    let mut mcp = TestAppServer::builder()
        .with_codex_home(fixture_home.path())
        .build_initialized()
        .await?;
    let parent = mcp
        .start_thread(ThreadStartParams {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..Default::default()
        })
        .await?
        .thread;
    let mut turn_ids = Vec::new();
    for text in ["included versioned source", "excluded versioned source"] {
        let completed = mcp
            .start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: parent.id.clone(),
                input: vec![UserInput::Text {
                    text: text.to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        turn_ids.push(completed.turn.id);
    }
    mcp.shutdown_gracefully().await?;

    // Old session metadata can omit the version while a later TurnContext selects V2.
    // The requested fork prefix retains V1, so version recovery must use the full source.
    let recorded_path = parent.path.as_ref().expect("parent rollout");
    let (mut source_lines, ..) =
        RolloutRecorder::load_rollout_lines(recorded_path.as_path()).await?;
    let mut context_versions = Vec::new();
    for line in &mut source_lines {
        match &mut line.item {
            RolloutItem::SessionMeta(meta) => meta.meta.multi_agent_version = None,
            RolloutItem::TurnContext(context) => {
                let version = if context.turn_id.as_ref() == Some(&turn_ids[0]) {
                    MultiAgentVersion::V1
                } else {
                    assert_eq!(context.turn_id.as_ref(), Some(&turn_ids[1]));
                    MultiAgentVersion::V2
                };
                context.multi_agent_version = Some(version);
                context_versions.push(version);
            }
            _ => {}
        }
    }
    assert_eq!(
        context_versions,
        vec![MultiAgentVersion::V1, MultiAgentVersion::V2]
    );
    let fixture = source_lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()?
        .join("\n");
    // Do not reuse byte-offset projections recorded before the fixture rewrite.
    let source_path = codex_home
        .path()
        .join(recorded_path.as_path().strip_prefix(fixture_home.path())?);
    std::fs::create_dir_all(source_path.parent().expect("rollout directory"))?;
    std::fs::write(source_path.as_path(), format!("{fixture}\n"))?;
    mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    if resume_parent {
        let _: ThreadResumeResponse = mcp
            .request(|request_id| ClientRequest::ThreadResume {
                request_id,
                params: ThreadResumeParams {
                    thread_id: parent.id.clone(),
                    exclude_turns: true,
                    ..Default::default()
                },
            })
            .await?;
    }
    assert_eq!(
        read_session_meta_line(source_path.as_path())
            .await?
            .meta
            .multi_agent_version,
        None
    );
    let source_before_forks = std::fs::read_to_string(source_path.as_path())?;
    let mut children = Vec::new();
    for (last_turn_id, before_turn_id) in [
        (Some(turn_ids[0].clone()), None),
        (None, Some(turn_ids[1].clone())),
    ] {
        for exclude_turns in [false, true] {
            let ThreadForkResponse { thread: child, .. } = mcp
                .request(|request_id| ClientRequest::ThreadFork {
                    request_id,
                    params: ThreadForkParams {
                        thread_id: parent.id.clone(),
                        last_turn_id: last_turn_id.clone(),
                        before_turn_id: before_turn_id.clone(),
                        exclude_turns,
                        approval_policy: Some(AskForApproval::Never),
                        approvals_reviewer: Some(ApprovalsReviewer::User),
                        sandbox: Some(SandboxMode::ReadOnly),
                        ..Default::default()
                    },
                })
                .await?;
            assert_eq!(
                child.turns.iter().map(|turn| &turn.id).collect::<Vec<_>>(),
                if exclude_turns {
                    Vec::new()
                } else {
                    vec![&turn_ids[0]]
                }
            );
            assert_eq!(
                read_session_meta_line(child.path.as_ref().expect("fork rollout").as_path())
                    .await?
                    .meta
                    .multi_agent_version,
                Some(MultiAgentVersion::V2),
                "fork version must survive lastTurnId={last_turn_id:?}, beforeTurnId={before_turn_id:?}, excludeTurns={exclude_turns}"
            );
            assert_eq!(
                std::fs::read_to_string(source_path.as_path())?,
                source_before_forks,
                "forking must not rewrite source version metadata or history"
            );
            mcp.start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: child.id.clone(),
                input: vec![UserInput::Text {
                    text: "first fork request".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
            children.push(child);
        }
    }
    mcp.shutdown_gracefully().await?;
    mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    // One restart covers persistence; every fork above already checked its stored version.
    for child in children.into_iter().take(1) {
        let _: ThreadResumeResponse = mcp
            .request(|request_id| ClientRequest::ThreadResume {
                request_id,
                params: ThreadResumeParams {
                    thread_id: child.id.clone(),
                    exclude_turns: true,
                    ..Default::default()
                },
            })
            .await?;
        assert_eq!(
            read_session_meta_line(child.path.as_ref().expect("fork rollout").as_path())
                .await?
                .meta
                .multi_agent_version,
            Some(MultiAgentVersion::V2)
        );
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: child.id,
            input: vec![UserInput::Text {
                text: "resumed fork request".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    }
    let requests = server.received_requests().await.expect("response requests");
    let child_requests = requests
        .iter()
        .filter(|request| request.url.path().ends_with("/responses"))
        .skip(2)
        .collect::<Vec<_>>();
    assert_eq!(child_requests.len(), 5);
    for request in child_requests {
        let body = request.body_json::<Value>()?;
        let namespaces = body["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .filter(|name| matches!(*name, "collaboration" | "multi_agent_v1"))
            .collect::<Vec<_>>();
        assert_eq!(namespaces, vec!["collaboration"]);
        let input = serde_json::to_string(&body["input"])?;
        assert!(input.contains("included versioned source"));
        assert!(!input.contains("excluded versioned source"));
    }
    Ok(())
}

#[tokio::test]
async fn thread_fork_preserves_persisted_permission_profile_and_honors_overrides() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;

    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        let codex_home = TempDir::new()?;
        MockResponsesConfig::new(&server.uri())
            .with_root_config("default_permissions = \":danger-full-access\"")
            .with_extra_config("[permissions.dev]\nextends = \":read-only\"")
            .write(codex_home.path())?;

        let source_thread_id = {
            let mut mcp = TestAppServer::builder()
                .with_codex_home(codex_home.path())
                .without_managed_config()
                .build_initialized()
                .await?;
            let start_id = mcp
                .send_thread_start_request_with_auto_env(ThreadStartParams {
                    history_mode: Some(history_mode),
                    approval_policy: Some(AskForApproval::OnRequest),
                    permissions: Some("dev".to_string()),
                    ..Default::default()
                })
                .await?;
            let ThreadStartResponse { thread, .. } =
                timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
            timeout(
                DEFAULT_READ_TIMEOUT,
                mcp.start_turn_and_wait_for_completion(TurnStartParams {
                    thread_id: thread.id.clone(),
                    input: vec![UserInput::Text {
                        text: "persist permission profile".to_string(),
                        text_elements: Vec::new(),
                    }],
                    ..Default::default()
                }),
            )
            .await??;
            thread.id
        };

        let mut mcp = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .without_managed_config()
            .build_initialized()
            .await?;
        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread_id.clone(),
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            approval_policy,
            sandbox,
            active_permission_profile,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
        assert!(matches!(sandbox, SandboxPolicy::ReadOnly { .. }));
        assert_eq!(approval_policy, AskForApproval::OnRequest);
        assert_eq!(
            active_permission_profile,
            Some(ActivePermissionProfile {
                id: "dev".to_string(),
                extends: Some(":read-only".to_string()),
            })
        );

        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread_id.clone(),
                approval_policy: Some(AskForApproval::Never),
                sandbox: Some(SandboxMode::DangerFullAccess),
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            approval_policy,
            sandbox,
            active_permission_profile,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
        assert!(matches!(sandbox, SandboxPolicy::DangerFullAccess));
        assert_eq!(approval_policy, AskForApproval::Never);
        assert_eq!(active_permission_profile, None);

        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread_id,
                permissions: Some(":workspace".to_string()),
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            sandbox,
            active_permission_profile,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
        assert!(matches!(sandbox, SandboxPolicy::WorkspaceWrite { .. }));
        assert_eq!(
            active_permission_profile,
            Some(ActivePermissionProfile::new(":workspace"))
        );
    }

    Ok(())
}

async fn assert_thread_fork_preserves_persisted_approvals_reviewer(
    history_mode: ThreadHistoryMode,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let (source_thread_id, source_turn_id, rollout_path) = {
        let mut mcp = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .build_initialized()
            .await?;

        let start_id = mcp
            .send_thread_start_request_with_auto_env(ThreadStartParams {
                history_mode: Some(history_mode),
                permissions: Some(":workspace".to_string()),
                ..Default::default()
            })
            .await?;
        let start_resp: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_response_message(RequestId::Integer(start_id)),
        )
        .await??;
        let ThreadStartResponse { thread, .. } = to_response(start_resp)?;

        let turn_id = mcp
            .send_turn_start_request(TurnStartParams {
                thread_id: thread.id.clone(),
                input: vec![UserInput::Text {
                    text: "materialize this thread".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        let turn_resp: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_response_message(RequestId::Integer(turn_id)),
        )
        .await??;
        let TurnStartResponse { turn } = to_response(turn_resp)?;
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("turn/completed"),
        )
        .await??;

        let second_turn_id = mcp
            .send_turn_start_request(TurnStartParams {
                thread_id: thread.id.clone(),
                input: vec![UserInput::Text {
                    text: "switch to auto-review".to_string(),
                    text_elements: Vec::new(),
                }],
                approval_policy: Some(AskForApproval::OnRequest),
                approvals_reviewer: Some(ApprovalsReviewer::AutoReview),
                permissions: Some(":read-only".to_string()),
                ..Default::default()
            })
            .await?;
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_response_message(RequestId::Integer(second_turn_id)),
        )
        .await??;
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("turn/completed"),
        )
        .await??;

        if matches!(history_mode, ThreadHistoryMode::Paginated) {
            let fork_id = mcp
                .send_thread_fork_request(ThreadForkParams {
                    thread_id: thread.id.clone(),
                    last_turn_id: Some(turn.id.clone()),
                    ..Default::default()
                })
                .await?;
            let ThreadForkResponse {
                approval_policy,
                approvals_reviewer,
                active_permission_profile,
                ..
            } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
            assert_eq!(approval_policy, AskForApproval::OnRequest);
            assert_eq!(approvals_reviewer, ApprovalsReviewer::AutoReview);
            assert_eq!(
                active_permission_profile,
                Some(ActivePermissionProfile::new(":read-only"))
            );
        }

        (
            thread.id,
            turn.id,
            thread.path.expect("source rollout path"),
        )
    };

    // The first turn records its workspace permissions after the source switched to read-only.
    let (items, _, _) = RolloutRecorder::load_rollout_items(&rollout_path).await?;
    let frozen_context = items.into_iter().find(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some(&source_turn_id))
    }).expect("first turn context");
    append_rollout_item_to_path(&rollout_path, &frozen_context).await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread_id.clone(),
            last_turn_id: Some(source_turn_id.clone()),
            ..Default::default()
        })
        .await?;
    let fork_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(fork_id)),
    )
    .await??;
    let ThreadForkResponse {
        approval_policy,
        approvals_reviewer,
        active_permission_profile,
        ..
    } = to_response(fork_resp)?;

    assert_eq!(approval_policy, AskForApproval::OnRequest);
    assert_eq!(approvals_reviewer, ApprovalsReviewer::AutoReview);
    assert_eq!(
        active_permission_profile,
        Some(ActivePermissionProfile::new(":read-only"))
    );

    if matches!(history_mode, ThreadHistoryMode::Paginated) {
        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread_id,
                last_turn_id: Some(source_turn_id),
                approval_policy: Some(AskForApproval::Never),
                approvals_reviewer: Some(ApprovalsReviewer::User),
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            approval_policy,
            approvals_reviewer,
            active_permission_profile,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
        assert_eq!(approval_policy, AskForApproval::Never);
        assert_eq!(approvals_reviewer, ApprovalsReviewer::User);
        assert_eq!(
            active_permission_profile,
            Some(ActivePermissionProfile::new(":read-only"))
        );
    }

    Ok(())
}

const HEARTBEAT: &str = "<heartbeat>
  <automation_id>daily</automation_id>
  <current_time_iso>2026-12-14T12:00:00Z</current_time_iso>
  <instructions>
Check the build.
  </instructions>
</heartbeat>
";

#[test_case(FunctionCallOutputKind::Delegation, "Check the build.", Some("Check the build."); "delegation")]
#[test_case(FunctionCallOutputKind::Automation, HEARTBEAT, Some("Check the build."); "heartbeat")]
#[test_case(FunctionCallOutputKind::Automation, "Check the build.", None; "unrecognized automation")]
#[test_case(FunctionCallOutputKind::ToolResult, HEARTBEAT, None; "tool result")]
#[tokio::test]
async fn paginated_thread_fork_previews_only_retained_prompts(
    kind: FunctionCallOutputKind,
    output: &str,
    expected_preview: Option<&str>,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let ThreadStartResponse { thread, .. } = mcp
        .start_thread(ThreadStartParams {
            use_search_mcp: None,
            model: None,
            model_provider: None,
            allow_provider_model_fallback: false,
            service_tier: None,
            cwd: None,
            runtime_workspace_roots: None,
            approval_policy: None,
            approvals_reviewer: None,
            sandbox: None,
            permissions: None,
            config: None,
            service_name: None,
            base_instructions: None,
            developer_instructions: None,
            personality: None,
            multi_agent_mode: None,
            ephemeral: None,
            history_mode: Some(ThreadHistoryMode::Paginated),
            session_start_source: None,
            thread_source: None,
            project_id: None,
            daybreak_enabled: None,
            daybreak_program_propagation_enrolled: None,
            environments: None,
            isolated_dynamic_tools: false,
            dynamic_tools: None,
            selected_capability_roots: None,
            mock_experimental_field: None,
            experimental_raw_events: false,
        })
        .await?;
    let completed = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread.id.clone(),
            disabled_plugin_ids: None,
            client_user_message_id: None,
            input: Vec::new(),
            turn_trigger: None,
            parent_turn_id: None,
            root_turn_id: None,
            tool_output: Some(Box::new(TurnToolOutput {
                name: "assign".to_string(),
                namespace: Some("tasks".to_string()),
                output: FunctionCallOutputBody::Text(output.to_string()),
                kind: Some(kind),
                retain: true,
            })),
            responsesapi_client_metadata: None,
            responsesapi_client_metadata_patch: None,
            additional_context: None,
            environments: None,
            cwd: None,
            runtime_workspace_roots: None,
            approval_policy: None,
            approvals_reviewer: None,
            sandbox_policy: None,
            permissions: None,
            model: None,
            service_tier: None,
            service_tier_for_turn: None,
            effort: None,
            summary: None,
            personality: None,
            output_schema: None,
            collaboration_mode: None,
            multi_agent_mode: None,
            cyber_access_program: None,
        }),
    )
    .await??;

    let fork_params = |last_turn_id, before_turn_id| ThreadForkParams {
        use_search_mcp: None,
        thread_id: thread.id.clone(),
        experimental_prediction_mode: false,
        experimental_disable_prediction_mcp: false,
        last_turn_id,
        before_turn_id,
        path: None,
        model: None,
        model_provider: None,
        service_tier: None,
        cwd: None,
        runtime_workspace_roots: None,
        approval_policy: None,
        approvals_reviewer: None,
        sandbox: None,
        permissions: None,
        config: None,
        base_instructions: None,
        developer_instructions: None,
        ephemeral: false,
        attach_to_source: false,
        thread_source: None,
        exclude_turns: true,
        defer_goal_continuation: false,
    };
    let fork: ThreadForkResponse = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: fork_params(
                Some(completed.turn.id.clone()),
                /*before_turn_id*/ None,
            ),
        })
        .await?;
    assert_eq!(fork.thread.preview, expected_preview.unwrap_or_default());
    let listed = list_threads(&mut mcp).await?;
    let listed_preview = |id: &str| {
        listed
            .data
            .iter()
            .find(|thread| thread.id == id)
            .map(|thread| thread.preview.as_str())
    };
    // A fork can be listed with an empty preview even when the source is omitted.
    assert_eq!(listed_preview(&thread.id), expected_preview);
    assert_eq!(
        listed_preview(&fork.thread.id),
        Some(fork.thread.preview.as_str())
    );

    let before: ThreadForkResponse = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: fork_params(/*last_turn_id*/ None, Some(completed.turn.id)),
        })
        .await?;
    assert_eq!(before.thread.preview, "");
    Ok(())
}

#[tokio::test]
async fn thread_fork_at_last_turn_id_keeps_only_terminal_prefix() -> Result<()> {
    assert_thread_fork_at_named_boundary_keeps_only_terminal_prefix(ThreadHistoryMode::Legacy).await
}

#[tokio::test]
async fn paginated_thread_fork_at_named_boundaries_keeps_only_terminal_prefix() -> Result<()> {
    assert_thread_fork_at_named_boundary_keeps_only_terminal_prefix(ThreadHistoryMode::Paginated)
        .await
}

#[tokio::test]
async fn bounded_ephemeral_subagent_fork_never_publishes_a_rollout() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    let start = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..Default::default()
        })
        .await?;
    let parent: ThreadStartResponse = mcp.read_response(start).await?;
    let turn = |thread_id: &str, text: &str| TurnStartParams {
        thread_id: thread_id.to_string(),
        input: vec![UserInput::Text {
            text: text.to_string(),
            text_elements: Vec::new(),
        }],
        ..Default::default()
    };
    let first = mcp
        .start_turn_and_wait_for_completion(turn(&parent.thread.id, "first"))
        .await?;
    mcp.start_turn_and_wait_for_completion(turn(&parent.thread.id, "second"))
        .await?;
    let fork: ThreadForkResponse = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: parent.thread.id,
                thread_source: Some(ThreadSource::Subagent),
                last_turn_id: Some(first.turn.id),
                ephemeral: true,
                exclude_turns: true,
                ..Default::default()
            },
        })
        .await?;
    assert!(fork.thread.ephemeral);
    assert_eq!(fork.thread.path, None);
    // The response path is captured before the startup persistence barrier.
    let id = ThreadId::from_string(&fork.thread.id)?;
    let sqlite = codex_state::SqliteConfig::new_for_testing(home.path().abs());
    let pool = sqlite.open_read_write_pool(&sqlite.state_db_path()).await?;
    let assert_not_saved = async || -> Result<()> {
        let paths = codex_rollout::find_all_rollout_paths_by_thread_id(home.path(), id).await?;
        assert!(paths.is_empty(), "ephemeral fork wrote {paths:?}");
        let saved: Option<String> = sqlx::query_scalar("SELECT id FROM threads WHERE id = ?")
            .bind(&fork.thread.id)
            .fetch_optional(&pool)
            .await?;
        assert_eq!(saved, None);
        Ok(())
    };
    assert_not_saved().await?;
    let completed = mcp
        .start_turn_and_wait_for_completion(turn(&fork.thread.id, "private"))
        .await?;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    assert_not_saved().await?;
    mcp.shutdown_gracefully().await?;
    assert_not_saved().await?;
    pool.close().await;
    Ok(())
}

async fn assert_thread_fork_at_named_boundary_keeps_only_terminal_prefix(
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
            history_mode: Some(history_mode),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse {
        thread: source_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let source_thread_id = source_thread.id.clone();
    let source_path = source_thread.path.expect("source thread path");

    let mut turn_ids = Vec::new();
    for text in ["first", "second", "third"] {
        let turn_request_id = mcp
            .send_turn_start_request(TurnStartParams {
                thread_id: source_thread_id.clone(),
                client_user_message_id: None,
                input: vec![UserInput::Text {
                    text: text.to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        let TurnStartResponse { turn } =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_request_id)).await??;
        turn_ids.push(turn.id);
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("turn/completed"),
        )
        .await??;
    }

    let original_contents = std::fs::read_to_string(source_path.as_path())?;
    // Membership added after the requested history cutoff must still be inherited.
    let attachment: ThreadAttachmentAddResponse = mcp
        .request(|request_id| ClientRequest::ThreadAttachmentAdd {
            request_id,
            params: ThreadAttachmentAddParams {
                thread_id: source_thread_id.clone(),
                attachment_type: "pull_request".to_string(),
                identity_key: "openai/codex#123".to_string(),
                payload: json!({"url": "https://github.com/openai/codex/pull/123"}),
            },
        })
        .await?;
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let pool = sqlite.open_read_write_pool(&sqlite.state_db_path()).await?;
    sqlx::query(
        "CREATE TRIGGER fail_fork_attachment_copy BEFORE INSERT ON thread_attachments \
         BEGIN SELECT RAISE(FAIL, 'attachment copy failure'); END",
    )
    .execute(&pool)
    .await?;
    let fork_without_attachments: ThreadForkResponse = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: source_thread_id.clone(),
                last_turn_id: Some(turn_ids[1].clone()),
                ..Default::default()
            },
        })
        .await?;
    assert_eq!(
        fork_without_attachments
            .thread
            .turns
            .iter()
            .map(|turn| turn.id.clone())
            .collect::<Vec<_>>(),
        turn_ids[..2]
    );
    assert!(
        fork_without_attachments
            .thread
            .path
            .as_ref()
            .expect("durable fork path")
            .exists()
    );
    let without_attachments: ThreadAttachmentListResponse = mcp
        .request(|request_id| ClientRequest::ThreadAttachmentList {
            request_id,
            params: ThreadAttachmentListParams {
                thread_id: fork_without_attachments.thread.id.clone(),
                cursor: None,
                limit: None,
            },
        })
        .await?;
    assert!(without_attachments.data.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT id FROM threads WHERE id = ?")
            .bind(&fork_without_attachments.thread.id)
            .fetch_one(&pool)
            .await?,
        fork_without_attachments.thread.id
    );
    sqlx::query("DROP TRIGGER fail_fork_attachment_copy")
        .execute(&pool)
        .await?;
    pool.close().await;
    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread_id.clone(),
            last_turn_id: Some(turn_ids[1].clone()),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    let started = loop {
        let notification = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("thread/started"),
        )
        .await??;
        let started: ThreadStartedNotification =
            serde_json::from_value(notification.params.expect("params must be present"))?;
        if started.thread.id == forked_thread.id {
            break started;
        }
    };
    assert!(started.thread.turns.is_empty());
    assert_eq!(
        started.thread.forked_from_id,
        Some(source_thread_id.clone())
    );

    let copied: ThreadAttachmentListResponse = mcp
        .request(|request_id| ClientRequest::ThreadAttachmentList {
            request_id,
            params: ThreadAttachmentListParams {
                thread_id: started.thread.id,
                cursor: None,
                limit: None,
            },
        })
        .await?;
    assert_eq!(copied.data.len(), 1);
    assert_ne!(copied.data[0].id, attachment.attachment.id);
    assert_eq!(
        copied.data[0],
        codex_app_server_protocol::ThreadAttachment {
            id: copied.data[0].id.clone(),
            created_at: copied.data[0].created_at,
            ..attachment.attachment.clone()
        }
    );
    let _: ThreadAttachmentRemoveResponse = mcp
        .request(|request_id| ClientRequest::ThreadAttachmentRemove {
            request_id,
            params: ThreadAttachmentRemoveParams {
                thread_id: forked_thread.id.clone(),
                attachment_type: attachment.attachment.attachment_type.clone(),
                identity_key: attachment.attachment.identity_key.clone(),
            },
        })
        .await?;
    let parent_attachments: ThreadAttachmentListResponse = mcp
        .request(|request_id| ClientRequest::ThreadAttachmentList {
            request_id,
            params: ThreadAttachmentListParams {
                thread_id: source_thread_id.clone(),
                cursor: None,
                limit: None,
            },
        })
        .await?;
    assert_eq!(parent_attachments.data, vec![attachment.attachment]);

    assert_eq!(
        forked_thread
            .turns
            .iter()
            .map(|turn| turn.id.clone())
            .collect::<Vec<_>>(),
        turn_ids[..2]
    );
    assert!(
        forked_thread
            .turns
            .iter()
            .all(|turn| turn.status == TurnStatus::Completed)
    );
    assert_eq!(forked_thread.forked_from_id, Some(source_thread_id.clone()));
    assert_eq!(forked_thread.preview, "first");
    assert_eq!(
        std::fs::read_to_string(source_path.as_path())?,
        original_contents,
        "forking at a turn must not mutate the source rollout"
    );

    let forked_path = forked_thread.path.clone().expect("forked thread path");
    let forked_physical_items = RolloutRecorder::load_rollout_items(forked_path.as_path())
        .await?
        .0;
    if history_mode == ThreadHistoryMode::Paginated {
        assert_history_base_backed_fork_checkpoint(forked_physical_items.as_slice());
    } else {
        assert_reference_backed_fork_checkpoint(forked_physical_items.as_slice());
        let RolloutItem::RolloutReference(reference) = &forked_physical_items[1] else {
            unreachable!("physical fork layout checked above")
        };
        assert_eq!(reference.nth_user_message, Some(2));
    }
    assert_eq!(forked_thread.preview, "first");
    let forked_logical_items =
        materialize_rollout_items(codex_home.path(), forked_path.as_path()).await?;
    let forked_logical_json = serde_json::to_string(&forked_logical_items)?;
    assert!(forked_logical_json.contains(turn_ids[1].as_str()));
    assert!(!forked_logical_json.contains(turn_ids[2].as_str()));
    let forked_history_base = read_session_meta_line(forked_path.as_path())
        .await?
        .meta
        .history_base;
    assert_eq!(
        forked_history_base.is_some(),
        history_mode == ThreadHistoryMode::Paginated
    );

    if history_mode == ThreadHistoryMode::Paginated {
        let before_fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread_id.clone(),
                before_turn_id: Some(turn_ids[2].clone()),
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            thread: before_fork,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(before_fork_id)).await??;
        assert_eq!(
            before_fork
                .turns
                .iter()
                .map(|turn| turn.id.clone())
                .collect::<Vec<_>>(),
            turn_ids[..2]
        );

        let completed = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: forked_thread.id.clone(),
                input: vec![UserInput::Text {
                    text: "private child prompt".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            }),
        )
        .await??;
        let ThreadForkResponse {
            thread: ephemeral_fork,
            ..
        } = mcp
            .request(|request_id| ClientRequest::ThreadFork {
                request_id,
                params: ThreadForkParams {
                    thread_id: forked_thread.id.clone(),
                    before_turn_id: Some(completed.turn.id),
                    ephemeral: true,
                    exclude_turns: true,
                    ..Default::default()
                },
            })
            .await?;
        assert_eq!(ephemeral_fork.preview, "first");
    }

    let ephemeral_fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread_id,
            last_turn_id: Some(turn_ids[1].clone()),
            ephemeral: true,
            exclude_turns: history_mode == ThreadHistoryMode::Paginated,
            ..Default::default()
        })
        .await?;
    let ephemeral_fork_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(ephemeral_fork_id)),
    )
    .await??;
    let ThreadForkResponse {
        thread: ephemeral_fork,
        ..
    } = to_response::<ThreadForkResponse>(ephemeral_fork_resp)?;
    assert!(ephemeral_fork.ephemeral);
    assert_eq!(ephemeral_fork.path, None);
    if history_mode == ThreadHistoryMode::Paginated {
        assert!(ephemeral_fork.turns.is_empty());
    } else {
        assert_eq!(
            ephemeral_fork
                .turns
                .iter()
                .map(|turn| turn.id.clone())
                .collect::<Vec<_>>(),
            turn_ids[..2],
            "a bounded ephemeral fork must not expose the excluded source suffix"
        );
    }
    assert_eq!(ephemeral_fork.preview, "first");

    // Resuming a fork must not copy its parent's attachments again after an explicit removal.
    mcp.shutdown_gracefully().await?;
    let mut resumed = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let reopened: ThreadResumeResponse = resumed
        .request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: forked_thread.id.clone(),
                ..Default::default()
            },
        })
        .await?;
    let after_resume: ThreadAttachmentListResponse = resumed
        .request(|request_id| ClientRequest::ThreadAttachmentList {
            request_id,
            params: ThreadAttachmentListParams {
                thread_id: forked_thread.id,
                cursor: None,
                limit: None,
            },
        })
        .await?;
    assert!(after_resume.data.is_empty());

    if history_mode == ThreadHistoryMode::Paginated {
        assert_eq!(reopened.thread.preview, "first");
        // The source is closed. Place the next fork boundary immediately after a compaction
        // whose replacement history no longer contains the opening user message.
        for item in [
            RolloutItem::Compacted(serde_json::from_value(json!({
                "message": "summary", "replacement_history": [], "window_number": 1
            }))?),
            RolloutItem::EventMsg(EventMsg::TurnStarted(serde_json::from_value(json!({
                "turn_id": "after-compaction"
            }))?)),
        ] {
            append_rollout_item_to_path(&source_path, &item).await?;
        }
        let fork: ThreadForkResponse = resumed
            .request(|request_id| ClientRequest::ThreadFork {
                request_id,
                params: ThreadForkParams {
                    thread_id: source_thread.id,
                    before_turn_id: Some("after-compaction".to_string()),
                    exclude_turns: true,
                    ..Default::default()
                },
            })
            .await?;
        assert_eq!(fork.thread.preview, "first");
    }

    Ok(())
}

#[tokio::test]
async fn thread_fork_defers_inherited_active_goal_until_next_turn() -> Result<()> {
    let server = create_mock_responses_server_sequence_unchecked(vec![
        responses::sse(vec![
            responses::ev_response_created("first-source-turn"),
            responses::ev_completed("first-source-turn"),
        ]),
        responses::sse(vec![
            responses::ev_response_created("second-source-turn"),
            responses::ev_completed("second-source-turn"),
        ]),
        responses::sse(vec![
            responses::ev_response_created("explicit-fork-turn"),
            responses::ev_completed_with_tokens("explicit-fork-turn", /*total_tokens*/ 20),
        ]),
        responses::sse(vec![
            responses::ev_response_created("goal-continuation"),
            responses::ev_completed_with_tokens("goal-continuation", /*total_tokens*/ 100),
        ]),
    ])
    .await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let config_path = codex_home.path().join("config.toml");
    let config = std::fs::read_to_string(&config_path)?;
    std::fs::write(
        &config_path,
        format!("{config}\n[features]\ngoals = true\n"),
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_managed_config()
        .build_initialized()
        .await?;

    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams::default())
        .await?;
    let ThreadStartResponse {
        thread: source_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;
    let source_thread_id = ThreadId::from_string(&source_thread.id)?;

    let mut turn_ids = Vec::new();
    for text in ["first", "second"] {
        let completed = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: source_thread.id.clone(),
                input: vec![UserInput::Text {
                    text: text.to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            }),
        )
        .await??;
        turn_ids.push(completed.turn.id);
    }
    // Stop the source before its active goal exists so a late idle hook cannot continue it.
    timeout(DEFAULT_READ_TIMEOUT, mcp.shutdown_gracefully()).await??;
    drop(mcp);
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_managed_config()
        .build_initialized()
        .await?;

    let state_db = StateRuntime::init(
        codex_state::SqliteConfig::new_for_testing(codex_home.path().abs()),
        "mock_provider".into(),
    )
    .await?;
    let source_goal = state_db
        .thread_goals()
        .replace_thread_goal(
            source_thread_id,
            "continue after the retry",
            codex_state::ThreadGoalStatus::Active,
            /*token_budget*/ Some(150),
        )
        .await?;
    state_db
        .thread_goals()
        .account_thread_goal_usage(
            source_thread_id,
            /*time_delta_seconds*/ 11,
            /*token_delta*/ 37,
            codex_state::GoalAccountingMode::ActiveOnly,
            Some(source_goal.goal_id.as_str()),
        )
        .await?;
    let source_goal = state_db
        .thread_goals()
        .get_thread_goal(source_thread_id)
        .await?
        .expect("source goal");
    // Keep the source goal deferred while this test exercises the inherited
    // child's independent deferral. Otherwise graceful app-server shutdown can
    // let the active source consume the child's deterministic mock responses.
    state_db
        .thread_goals()
        .replace_thread_goal_snapshot(&source_goal)
        .await?;

    let mut forked_threads = Vec::new();
    for (last_turn_id, before_turn_id, expected_turn_count) in [
        (None, None, 2),
        (Some(turn_ids[0].clone()), None, 1),
        (None, Some(turn_ids[0].clone()), 0),
    ] {
        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: source_thread.id.clone(),
                last_turn_id,
                before_turn_id,
                defer_goal_continuation: true,
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse {
            thread: forked_thread,
            ..
        } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
        let forked_thread_id = ThreadId::from_string(&forked_thread.id)?;
        assert_eq!(forked_thread.turns.len(), expected_turn_count);
        let mut expected_goal = source_goal.clone();
        expected_goal.thread_id = forked_thread_id;
        assert_eq!(
            state_db
                .thread_goals()
                .get_thread_goal(forked_thread_id)
                .await?,
            Some(expected_goal)
        );
        assert!(
            state_db
                .thread_goals()
                .has_thread_goal_continuation_deferral(forked_thread_id)
                .await?
        );
        forked_threads.push(forked_thread);
    }

    assert_eq!(
        state_db
            .thread_goals()
            .get_thread_goal(source_thread_id)
            .await?,
        Some(source_goal.clone())
    );
    assert!(
        !mcp.pending_notification_methods()
            .iter()
            .any(|method| method == "turn/started"),
        "deferred goal should not start a turn while forking"
    );
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("wiremock requests")
            .iter()
            .filter(|request| request.url.path().ends_with("/responses"))
            .count(),
        2,
        "deferred goal should not issue a model request while forking"
    );

    let forked_thread = forked_threads.pop().expect("empty-prefix fork");
    let forked_thread_id = ThreadId::from_string(&forked_thread.id)?;
    drop(mcp);
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_managed_config()
        .build_initialized()
        .await?;
    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: forked_thread.id.clone(),
            ..Default::default()
        })
        .await?;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(resume_id)),
    )
    .await??;
    assert!(
        !mcp.pending_notification_methods()
            .iter()
            .any(|method| method == "turn/started"),
        "deferred goal should remain deferred after app-server restart"
    );
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: forked_thread.id,
            input: vec![UserInput::Text {
                text: "retry the interrupted prompt".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        }),
    )
    .await??;

    assert!(
        !state_db
            .thread_goals()
            .has_thread_goal_continuation_deferral(forked_thread_id)
            .await?,
        "first explicit turn should consume the deferred-goal marker"
    );
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/started"),
    )
    .await??;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;

    let forked_goal = state_db
        .thread_goals()
        .get_thread_goal(forked_thread_id)
        .await?
        .expect("forked goal");
    assert_eq!(forked_goal.goal_id, source_goal.goal_id);
    assert_eq!(forked_goal.objective, source_goal.objective);
    assert_eq!(forked_goal.token_budget, Some(150));
    // The explicit turn is charged to the fork. Frodex's supervisor check is a separate task.
    assert_eq!(forked_goal.tokens_used, 57);
    assert!(forked_goal.time_used_seconds >= source_goal.time_used_seconds);
    assert_eq!(forked_goal.status, codex_state::ThreadGoalStatus::Active);
    assert_eq!(
        state_db
            .thread_goals()
            .get_thread_goal(source_thread_id)
            .await?,
        Some(source_goal)
    );

    Ok(())
}

#[tokio::test]
async fn thread_fork_inherits_explicit_source_name_from_session_index() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let source_thread_id = ThreadId::from_string(&conversation_id)?;
    let source_name = "Renamed parent thread";
    append_thread_name(codex_home.path(), source_thread_id, source_name).await?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    let ThreadListResponse { data, .. } = list_threads(&mut mcp).await?;
    let listed = data
        .iter()
        .find(|candidate| candidate.id == thread.id)
        .expect("thread/list should include the forked thread");
    assert_eq!(listed.name.as_deref(), Some(source_name));

    Ok(())
}

#[tokio::test]
async fn thread_fork_can_load_source_by_path() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let preview = "Saved user message";
    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        preview,
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let original_path = codex_home
        .path()
        .join("sessions")
        .join("2025")
        .join("01")
        .join("05")
        .join(format!(
            "rollout-2025-01-05T12-00-00-{conversation_id}.jsonl"
        ));

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: "not-a-valid-thread-id".to_string(),
            path: Some(original_path),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    assert_ne!(thread.id, conversation_id);
    assert_eq!(thread.forked_from_id, Some(conversation_id));
    assert_eq!(thread.preview, preview);
    assert_eq!(thread.model_provider, "mock_provider");
    assert_eq!(thread.turns.len(), 1, "expected copied fork history");

    Ok(())
}

#[tokio::test]
async fn thread_fork_can_cut_before_unfinished_stored_turn() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let filename_ts = "2025-01-05T12-00-00";
    let conversation_id = create_fake_rollout(
        codex_home.path(),
        filename_ts,
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let source_path = rollout_path(codex_home.path(), filename_ts, &conversation_id);
    let unfinished_turn_id = "unfinished-turn";
    append_rollout_item_to_path(
        &source_path,
        &RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            turn_attribution: None,
            turn_id: unfinished_turn_id.to_string(),
            client_turn_id: None,
            root_turn_id: None,
            trace_id: None,
            started_at: None,
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    )
    .await?;
    append_rollout_item_to_path(
        &source_path,
        &RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
            message: "Unfinished user message".to_string(),
            ..Default::default()
        })),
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
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse {
        thread: source_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(read_id)).await??;
    assert_eq!(source_thread.turns.len(), 2);
    assert_eq!(source_thread.turns[1].id, unfinished_turn_id);
    assert_eq!(source_thread.turns[1].status, TurnStatus::Interrupted);

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            before_turn_id: Some(unfinished_turn_id.to_string()),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
    assert_eq!(forked_thread.turns.len(), 1);
    assert_eq!(forked_thread.preview, "Saved user message");

    Ok(())
}

#[tokio::test]
async fn thread_fork_emits_restored_token_usage_before_next_turn() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_rollout_with_token_usage(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            thread_source: Some(ThreadSource::User),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    let note = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("thread/tokenUsage/updated"),
    )
    .await??;
    let parsed: ServerNotification = note.try_into()?;
    let ServerNotification::ThreadTokenUsageUpdated(notification) = parsed else {
        panic!("expected thread/tokenUsage/updated notification");
    };

    assert_eq!(notification.thread_id, thread.id);
    assert_eq!(notification.turn_id, thread.turns[0].id);
    assert_eq!(notification.token_usage.total.total_tokens, 150);
    assert_eq!(notification.token_usage.total.input_tokens, 120);
    assert_eq!(notification.token_usage.total.cached_input_tokens, 20);
    assert_eq!(notification.token_usage.total.output_tokens, 30);
    assert_eq!(notification.token_usage.total.reasoning_output_tokens, 10);
    assert_eq!(notification.token_usage.last.total_tokens, 90);
    assert_eq!(notification.token_usage.model_context_window, Some(200_000));

    Ok(())
}

#[tokio::test]
async fn live_paginated_fork_preserves_model_history_and_token_usage() -> Result<()> {
    let server = create_mock_responses_server_sequence_unchecked(vec![
        responses::sse(vec![
            responses::ev_response_created("live-parent-first"),
            responses::ev_assistant_message("live-parent-first-message", "first parent answer"),
            responses::ev_completed_with_tokens("live-parent-first", /*total_tokens*/ 120),
        ]),
        responses::sse(vec![
            responses::ev_response_created("live-parent-second"),
            responses::ev_assistant_message("live-parent-second-message", "second parent answer"),
            responses::ev_completed_with_tokens("live-parent-second", /*total_tokens*/ 30),
        ]),
        responses::sse(vec![
            responses::ev_response_created("live-fork-child"),
            responses::ev_assistant_message("live-fork-child-message", "child answer"),
            responses::ev_completed_with_tokens("live-fork-child", /*total_tokens*/ 5),
        ]),
    ])
    .await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let start_id = mcp
        .send_thread_start_request_with_auto_env(ThreadStartParams {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..Default::default()
        })
        .await?;
    let ThreadStartResponse {
        thread: source_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(start_id)).await??;

    let mut parent_token_usage = None;
    let mut latest_parent_turn_id = None;
    for message in [
        "oldest continuously live parent",
        "newest continuously live parent",
    ] {
        let turn_request_id = mcp
            .send_turn_start_request(TurnStartParams {
                thread_id: source_thread.id.clone(),
                input: vec![UserInput::Text {
                    text: message.to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        let TurnStartResponse { turn } =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_request_id)).await??;
        latest_parent_turn_id = Some(turn.id);

        let notification = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("thread/tokenUsage/updated"),
        )
        .await??;
        let ServerNotification::ThreadTokenUsageUpdated(notification) = notification.try_into()?
        else {
            panic!("expected parent thread/tokenUsage/updated notification");
        };
        assert_eq!(notification.thread_id, source_thread.id);
        parent_token_usage = Some(notification.token_usage);
        timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_notification_message("turn/completed"),
        )
        .await??;
    }
    let parent_token_usage = parent_token_usage.expect("completed live parent token usage");
    assert_eq!(parent_token_usage.total.total_tokens, 150);
    assert_eq!(parent_token_usage.last.total_tokens, 30);

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread.id.clone(),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
    assert_eq!(forked_thread.turns.len(), 2);

    let notification = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("thread/tokenUsage/updated"),
    )
    .await??;
    let ServerNotification::ThreadTokenUsageUpdated(notification) = notification.try_into()? else {
        panic!("expected inherited child thread/tokenUsage/updated notification");
    };
    assert_eq!(notification.thread_id, forked_thread.id);
    assert_eq!(
        notification.turn_id,
        latest_parent_turn_id.expect("latest live parent turn")
    );
    assert_eq!(notification.token_usage, parent_token_usage);

    let child_rollout_path = forked_thread.path.as_ref().expect("forked rollout path");
    let child_rollout_items = RolloutRecorder::load_rollout_items(child_rollout_path.as_path())
        .await?
        .0;
    assert_history_base_backed_fork_checkpoint(child_rollout_items.as_slice());
    assert!(
        !child_rollout_items.iter().any(|item| {
            matches!(
                item,
                RolloutItem::ResponseItem(_)
                    | RolloutItem::EventMsg {
                        event: EventMsg::ItemCompleted(_),
                        ..
                    }
            )
        }),
        "live fork must not copy inherited model or visible parent messages into child storage"
    );

    let child_turn_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: forked_thread.id.clone(),
            input: vec![UserInput::Text {
                text: "child follow-up".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(child_turn_id)).await??;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    let model_requests = server
        .received_requests()
        .await
        .expect("mock model requests");
    let child_request = model_requests
        .iter()
        .filter(|request| request.url.path().ends_with("/responses"))
        .nth(2)
        .expect("live child model request");
    let child_request_body: Value = serde_json::from_slice(&child_request.body)?;
    let child_model_input = serde_json::to_string(&child_request_body["input"])?;
    assert!(
        child_model_input.contains("oldest continuously live parent"),
        "live fork model request must retain the oldest parent message"
    );
    assert!(
        child_model_input.contains("newest continuously live parent"),
        "live fork model request must retain the newest parent message"
    );

    Ok(())
}

#[tokio::test]
async fn thread_fork_can_exclude_turns_and_skip_restored_token_usage() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_rollout_with_token_usage(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    assert_eq!(thread.forked_from_id, Some(conversation_id));
    assert_eq!(thread.preview, "Saved user message");
    assert!(thread.turns.is_empty());

    mcp.assert_no_notification("thread/tokenUsage/updated", DEFAULT_READ_TIMEOUT)
        .await?;

    Ok(())
}

#[tokio::test]
async fn thread_fork_tracks_thread_initialized_analytics() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;

    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .with_root_config(&format!(r#"chatgpt_base_url = "{}""#, server.uri()))
        .write(codex_home.path())?;
    mount_analytics_capture(&server, codex_home.path()).await?;

    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .without_managed_config()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            thread_source: Some(ThreadSource::User),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    let payload = wait_for_analytics_payload(&server, DEFAULT_READ_TIMEOUT).await?;
    let event = thread_initialized_event(&payload)?;
    assert_basic_thread_initialized_event(
        event,
        &thread.id,
        &thread.session_id,
        "codex",
        "mock-model",
        "forked",
        "user",
    );
    assert_eq!(
        event["event_params"]["forked_from_thread_id"],
        thread
            .forked_from_id
            .as_deref()
            .expect("forked thread has a source thread")
    );
    Ok(())
}

#[test_case(ThreadHistoryMode::Legacy; "legacy")]
#[test_case(ThreadHistoryMode::Paginated; "paginated")]
#[tokio::test]
async fn thread_fork_rejects_unmaterialized_thread(history_mode: ThreadHistoryMode) -> Result<()> {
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

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: thread.id,
            ..Default::default()
        })
        .await?;
    let fork_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;
    assert!(
        fork_err
            .error
            .message
            .contains("no rollout found for thread id"),
        "unexpected fork error: {}",
        fork_err.error.message
    );

    Ok(())
}

#[tokio::test]
async fn thread_fork_preserves_reference_backed_paginated_history() -> Result<()> {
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
    let source_path = rollout_path(
        codex_home.path(),
        "2025-01-05T12-00-00",
        conversation_id.as_str(),
    );
    for item in [
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            turn_attribution: None,
            turn_id: "turn-1".to_string(),
            client_turn_id: None,
            root_turn_id: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            root_turn_id: None,
            turn_id: "turn-1".to_string(),
            client_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    ] {
        append_rollout_item_to_path(source_path.as_path(), &item).await?;
    }
    let expected_forked_from_ordinal_exclusive =
        RolloutRecorder::load_rollout_lines(source_path.as_path())
            .await?
            .0
            .into_iter()
            .filter_map(|line| line.ordinal)
            .max()
            .and_then(|ordinal| ordinal.checked_add(1))
            .expect("paginated source has a next ordinal");
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            config: Some([("thread_unload_delay_secs".into(), json!(0))].into()),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
    assert_eq!(forked_thread.forked_from_id, Some(conversation_id.clone()));
    assert_eq!(forked_thread.turns.len(), 1);
    let forked_thread_id = forked_thread.id.clone();
    let listed = list_threads(&mut mcp).await?;
    assert_eq!(
        listed
            .data
            .iter()
            .find(|thread| thread.id == forked_thread_id)
            .map(|thread| thread.preview.as_str()),
        Some("Saved user message")
    );
    let forked_path = forked_thread.path.expect("forked rollout path");
    let meta = read_session_meta_line(forked_path.as_path()).await?;
    assert!(meta.meta.history_base.is_some());
    let forked_physical_items = RolloutRecorder::load_rollout_items(forked_path.as_path())
        .await?
        .0;
    assert_history_base_backed_fork_checkpoint(forked_physical_items.as_slice());
    assert!(
        !forked_physical_items.iter().any(|item| {
            matches!(item, RolloutItem::ResponseItem(_))
                && serde_json::to_string(item)
                    .is_ok_and(|serialized| serialized.contains("Saved user message"))
        }),
        "forked rollout must not copy the inherited source message as an activity record"
    );

    let turn_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: forked_thread_id.clone(),
            input: vec![UserInput::Text {
                text: "Continue from the fork".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_id)).await??;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    let listed = list_threads(&mut mcp).await?;
    assert_eq!(
        listed
            .data
            .iter()
            .find(|thread| thread.id == forked_thread_id)
            .map(|thread| thread.preview.as_str()),
        Some("Saved user message")
    );
    let requests = server.received_requests().await.expect("wiremock requests");
    let response_request = requests
        .iter()
        .find(|request| request.url.path().ends_with("/responses"))
        .expect("forked turn response request");
    let request_body = response_request.body_json::<Value>()?;
    let turn_metadata: Value = serde_json::from_str(
        request_body["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .expect("forked turn metadata"),
    )?;
    assert_eq!(
        turn_metadata["forked_from_thread_id"].as_str(),
        Some(conversation_id.as_str())
    );
    assert_eq!(
        turn_metadata["forked_from_ordinal_exclusive"].as_u64(),
        Some(expected_forked_from_ordinal_exclusive)
    );
    let model_input = request_body["input"]
        .as_array()
        .expect("response input array");
    let model_input = serde_json::to_string(model_input)?;
    assert!(model_input.contains("Saved user message"));
    assert!(model_input.contains("Continue from the fork"));

    // excludeTurns only controls response hydration; it must not change the inherited prefix.
    let exclude_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse {
        thread: excluded_turns_thread,
        ..
    } = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(exclude_id)).await??;
    assert!(excluded_turns_thread.turns.is_empty());
    let excluded_turns_path = excluded_turns_thread.path.expect("forked rollout path");
    let excluded_turns_meta = read_session_meta_line(excluded_turns_path.as_path()).await?;
    assert!(excluded_turns_meta.meta.history_base.is_some());
    let excluded_physical_items =
        RolloutRecorder::load_rollout_items(excluded_turns_path.as_path())
            .await?
            .0;
    assert_history_base_backed_fork_checkpoint(excluded_physical_items.as_slice());

    let ThreadForkResponse {
        thread: nested_thread,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: forked_thread_id.clone(),
                exclude_turns: true,
                ..ThreadForkParams::default()
            },
        })
        .await?;
    assert_eq!(nested_thread.forked_from_id, Some(forked_thread_id.clone()));
    assert_eq!(nested_thread.history_mode, ThreadHistoryMode::Paginated);
    assert!(nested_thread.turns.is_empty());
    let nested_path = nested_thread.path.expect("nested fork rollout path");
    let nested_meta = read_session_meta_line(nested_path.as_path()).await?;
    assert!(nested_meta.meta.history_base.is_some());
    let nested_physical_items = RolloutRecorder::load_rollout_items(nested_path.as_path())
        .await?
        .0;
    assert_history_base_backed_fork_checkpoint(nested_physical_items.as_slice());
    let _: ThreadUnsubscribeResponse = mcp
        .request(|request_id| ClientRequest::ThreadUnsubscribe {
            request_id,
            params: ThreadUnsubscribeParams {
                thread_id: forked_thread_id.clone(),
            },
        })
        .await?;
    let closed: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_notification("thread/closed")).await??;
    assert_eq!(
        closed,
        ThreadClosedNotification {
            thread_id: forked_thread_id
        }
    );

    // The nested fork did not inherit its parent's unload delay.
    let _: ThreadUnsubscribeResponse = mcp
        .request(|request_id| ClientRequest::ThreadUnsubscribe {
            request_id,
            params: ThreadUnsubscribeParams {
                thread_id: nested_thread.id,
            },
        })
        .await?;
    mcp.assert_no_notification("thread/closed", std::time::Duration::from_millis(250))
        .await?;
    Ok(())
}

#[tokio::test]
async fn paginated_thread_fork_preserves_completed_items_and_updated_item_snapshots() -> Result<()>
{
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let source_thread_id = create_fake_paginated_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let source_path = rollout_path(
        codex_home.path(),
        "2025-01-05T12-00-00",
        source_thread_id.as_str(),
    );
    let source_id = ThreadId::from_string(source_thread_id.as_str())?;

    for index in 0..101 {
        let turn_id = format!("turn-{index}");
        let started_at = 100 + index;
        append_rollout_item_to_path(
            source_path.as_path(),
            &RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_attribution: None,
                turn_id: turn_id.clone(),
                root_turn_id: None,
                trace_id: None,
                started_at: Some(started_at),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            })),
        )
        .await?;

        let user_item = CoreTurnItem::UserMessage(UserMessageItem {
            id: format!("user-{index}"),
            client_id: None,
            content: vec![codex_protocol::user_input::UserInput::Text {
                text: format!("question {index}"),
                text_elements: Vec::new(),
            }],
        });
        let draft_agent_item = CoreTurnItem::AgentMessage(AgentMessageItem {
            file_environment: None,
            moderation: None,
            questions: None,
            id: format!("agent-{index}"),
            content: vec![AgentMessageContent::Text {
                text: format!("draft answer {index}"),
            }],
            phase: Some(MessagePhase::Commentary),
            delivery: None,
            memory_citation: None,
        });
        let final_agent_item = CoreTurnItem::AgentMessage(AgentMessageItem {
            file_environment: None,
            moderation: None,
            questions: None,
            id: format!("agent-{index}"),
            content: vec![AgentMessageContent::Text {
                text: format!("final answer {index}"),
            }],
            phase: Some(MessagePhase::FinalAnswer),
            delivery: None,
            memory_citation: None,
        });
        let reasoning_item = CoreTurnItem::Reasoning(ReasoningItem {
            id: format!("reasoning-{index}"),
            summary_text: vec![format!("reasoning summary {index}")],
            raw_content: Vec::new(),
        });

        for (item_index, item) in [
            user_item,
            reasoning_item,
            draft_agent_item,
            final_agent_item,
        ]
        .into_iter()
        .enumerate()
        {
            append_rollout_item_to_path(
                source_path.as_path(),
                &RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                    content_token_count: None,
                    thread_id: source_id,
                    turn_id: turn_id.clone(),
                    item,
                    started_at_ms: Some(started_at * 1_000),
                    completed_at_ms: started_at * 1_000 + item_index as i64 + 1,
                })),
            )
            .await?;
        }

        append_rollout_item_to_path(
            source_path.as_path(),
            &RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
                client_turn_id: None,
                turn_id,
                root_turn_id: None,
                last_agent_message: None,
                error: None,
                started_at: Some(started_at),
                completed_at: Some(started_at + 1),
                duration_ms: Some(1_000),
                time_to_first_token_ms: None,
            })),
        )
        .await?;
    }

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_env_overrides(&[("FRODEX_HISTORY_IO_TRACE", Some("1"))])
        .with_json_logging("warn,codex_history_io=trace")
        .build_initialized()
        .await?;
    let mut source_turns = Vec::new();
    let mut cursor = None;
    loop {
        let response: TurnsPage = mcp
            .request(|request_id| ClientRequest::ThreadTurnsList {
                request_id,
                params: ThreadTurnsListParams {
                    defer_images: false,
                    thread_id: source_thread_id.clone(),
                    cursor: cursor.clone(),
                    limit: Some(100),
                    sort_direction: Some(SortDirection::Asc),
                    items_view: Some(TurnItemsView::Full),
                },
            })
            .await?;
        source_turns.extend(response.data);
        let Some(next_cursor) = response.next_cursor else {
            break;
        };
        cursor = Some(next_cursor);
    }
    assert_eq!(source_turns.len(), 101);
    assert!(source_turns.iter().all(|turn| turn.items.len() == 3));

    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: source_thread_id,
                ..Default::default()
            },
        })
        .await?;

    assert_eq!(forked_thread.turns, source_turns);

    mcp.wait_for_json_log_event(
        "codex.history.fork.complete",
        std::time::Duration::from_secs(10),
    )
    .await?;
    let events = mcp.json_log_events()?;
    let item_reads = events
        .iter()
        .filter(|event| {
            event["fields"]["event.name"] == "codex.history.turn_items.read"
                && event["fields"]["thread.id"] == forked_thread.id
        })
        .count();
    assert_eq!(
        item_reads, 0,
        "full Paginated forks must reuse prepared history instead of loading every child turn"
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn thread_fork_accepts_resumed_rollout_under_symlinked_sessions_root() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    let external = TempDir::new()?;
    let external_sessions = external.path().join("sessions");
    std::fs::create_dir_all(external_sessions.as_path())?;
    std::os::unix::fs::symlink(
        external_sessions.as_path(),
        codex_home.path().join("sessions"),
    )?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_paginated_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let source_path = rollout_path(
        codex_home.path(),
        "2025-01-05T12-00-00",
        conversation_id.as_str(),
    );
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let resume_id = mcp
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: conversation_id.clone(),
            path: Some(source_path),
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(resume_id)).await??;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    assert_eq!(thread.forked_from_id, Some(conversation_id));
    Ok(())
}

const MAX_INDEXED_FORK_ROLLOUT_READER_OPENS: usize = 48;
// A latest durable fork persists and reopens the child checkpoint; this budget remains independent
// of the parent history_base lineage depth.
const MAX_NATIVE_HISTORY_BASE_FORK_ROLLOUT_READER_OPENS: usize = 96;

/// Describes whether complete model context is already available without old rollout files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IndexedForkSource {
    ColdUncompacted,
    ResumedUncompacted,
    ColdCompacted,
    /// A native fork retains provenance across subsequent checkpoint rotations.
    ColdCompactedFork,
    /// The final turn starts in the previous segment and has no terminal event.
    ColdCompactedActiveTurn,
}

/// Selects the public durable fork or the ephemeral side-thread presentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IndexedForkPresentation {
    Durable,
    DurableWithoutTurnsAfterWarmup,
    Ephemeral,
}

pub(super) fn certified_indexed_fork_checkpoint(
    codex_home: &std::path::Path,
) -> CertifiedSegmentStateCheckpoint {
    let window_id = codex_protocol::ContextWindowId::new_uuid_v7();
    let cwd = codex_home.abs();
    CertifiedSegmentStateCheckpoint::new(
        CompactedItem {
            message: "latest indexed parent checkpoint".to_string(),
            replacement_history: Some(vec![
                ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "checkpoint replacement history".to_string(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            ]),
            guardian_history: None,
            retained_context: None,
            retained_context_replay: None,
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
            model: "mock-model".to_string(),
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
                guardian_retention: None,
                model: "mock-model".to_string(),
                model_provider_id: "mock_provider".to_string(),
                service_tier: None,
                approval_policy: ProtocolAskForApproval::Never,
                approvals_reviewer: ProtocolApprovalsReviewer::User,
                requested_approvals_reviewer: None,
                permission_profile: PermissionProfile::workspace_write(),
                active_permission_profile: None,
                cwd: cwd.clone(),
                runtime_workspace_roots: Some(Vec::new()),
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
    .expect("valid indexed-fork checkpoint")
}

#[tokio::test]
async fn compacted_paginated_fork_rollout_file_opens_are_bounded() -> Result<()> {
    assert_indexed_paginated_fork_rollout_file_opens_are_bounded(IndexedForkSource::ColdCompacted)
        .await
}

#[test_case::test_case(8; "segments_8")]
#[test_case::test_case(32; "segments_32")]
#[test_case::test_case(128; "segments_128")]
#[tokio::test]
async fn precertified_compacted_fork_rollout_file_opens_are_bounded(
    segment_count: usize,
) -> Result<()> {
    let count = paginated_fork_rollout_file_open_count_with_boundary(
        segment_count,
        IndexedForkSource::ColdCompacted,
        IndexedForkPresentation::Durable,
        /*boundary_from_tip*/ None,
        /*production_checkpoints*/ false,
        /*precertify*/ true,
    )
    .await?;
    assert!(
        count <= MAX_INDEXED_FORK_ROLLOUT_READER_OPENS,
        "precertified durable fork with {segment_count} segments opened {count} rollout files; \
         limit is {MAX_INDEXED_FORK_ROLLOUT_READER_OPENS}"
    );
    Ok(())
}

#[test_case::test_case(8, IndexedForkPresentation::Durable; "durable_8")]
#[test_case::test_case(32, IndexedForkPresentation::Durable; "durable_32")]
#[test_case::test_case(128, IndexedForkPresentation::Durable; "durable_128")]
#[test_case::test_case(8, IndexedForkPresentation::Ephemeral; "ephemeral_8")]
#[test_case::test_case(32, IndexedForkPresentation::Ephemeral; "ephemeral_32")]
#[test_case::test_case(128, IndexedForkPresentation::Ephemeral; "ephemeral_128")]
#[test_case::test_case(8, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_8")]
#[test_case::test_case(32, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_32")]
#[test_case::test_case(128, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_128")]
#[tokio::test]
async fn native_fork_of_fork_rollout_file_opens_are_bounded(
    segment_count: usize,
    presentation: IndexedForkPresentation,
) -> Result<()> {
    assert_indexed_paginated_fork_rollout_file_open_bound(
        segment_count,
        IndexedForkSource::ColdCompactedFork,
        presentation,
    )
    .await
}

#[test_case::test_case(8, IndexedForkPresentation::Durable; "durable_8")]
#[test_case::test_case(32, IndexedForkPresentation::Durable; "durable_32")]
#[test_case::test_case(128, IndexedForkPresentation::Durable; "durable_128")]
#[test_case::test_case(8, IndexedForkPresentation::Ephemeral; "ephemeral_8")]
#[test_case::test_case(32, IndexedForkPresentation::Ephemeral; "ephemeral_32")]
#[test_case::test_case(128, IndexedForkPresentation::Ephemeral; "ephemeral_128")]
#[test_case::test_case(8, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_8")]
#[test_case::test_case(32, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_32")]
#[test_case::test_case(128, IndexedForkPresentation::DurableWithoutTurnsAfterWarmup; "durable_without_turns_after_warmup_128")]
#[tokio::test]
async fn native_active_turn_fork_rollout_file_opens_are_bounded(
    segment_count: usize,
    presentation: IndexedForkPresentation,
) -> Result<()> {
    assert_indexed_paginated_fork_rollout_file_open_bound(
        segment_count,
        IndexedForkSource::ColdCompactedActiveTurn,
        presentation,
    )
    .await
}

#[test_case::test_case(32, IndexedForkPresentation::Durable; "durable_32")]
#[test_case::test_case(128, IndexedForkPresentation::Durable; "durable_128")]
#[test_case::test_case(1_000, IndexedForkPresentation::Durable; "durable_1000")]
#[test_case::test_case(32, IndexedForkPresentation::Ephemeral; "ephemeral_32")]
#[test_case::test_case(128, IndexedForkPresentation::Ephemeral; "ephemeral_128")]
#[test_case::test_case(1_000, IndexedForkPresentation::Ephemeral; "ephemeral_1000")]
#[tokio::test]
async fn segmented_paginated_explicit_fork_near_tip_opens_are_bounded(
    segment_count: usize,
    presentation: IndexedForkPresentation,
) -> Result<()> {
    let file_open_count = paginated_fork_rollout_file_open_count_with_boundary(
        segment_count,
        IndexedForkSource::ColdCompacted,
        presentation,
        Some(5),
        /*production_checkpoints*/ true,
        /*precertify*/ false,
    )
    .await?;
    assert!(
        file_open_count <= MAX_INDEXED_FORK_ROLLOUT_READER_OPENS,
        "{presentation:?} explicit fork five turns from the tip with {segment_count} \
                 physical segments opened {file_open_count} rollout files; bounded explicit \
                 fork preparation must require at most \
                 {MAX_INDEXED_FORK_ROLLOUT_READER_OPENS} opens regardless of total lineage depth"
    );
    Ok(())
}

#[tokio::test]
async fn native_history_base_latest_fork_without_turns_opens_are_bounded() -> Result<()> {
    for segment_count in [32, 128, 1_000] {
        let file_open_count = paginated_fork_rollout_file_open_count_with_boundary(
            segment_count,
            IndexedForkSource::ColdCompacted,
            IndexedForkPresentation::DurableWithoutTurnsAfterWarmup,
            /*boundary_from_tip*/ None,
            /*production_checkpoints*/ true,
            /*precertify*/ false,
        )
        .await?;
        assert!(
            file_open_count <= MAX_NATIVE_HISTORY_BASE_FORK_ROLLOUT_READER_OPENS,
            "durable latest excludeTurns fork with {segment_count} native history_base segments \
             opened {file_open_count} rollout files after startup indexing; latest fork \
             preparation must require at most \
             {MAX_NATIVE_HISTORY_BASE_FORK_ROLLOUT_READER_OPENS} opens regardless of lineage \
             depth"
        );
    }
    Ok(())
}

async fn assert_indexed_paginated_fork_rollout_file_opens_are_bounded(
    source: IndexedForkSource,
) -> Result<()> {
    for segment_count in [8, 32, 128] {
        for presentation in [
            IndexedForkPresentation::Durable,
            IndexedForkPresentation::Ephemeral,
            IndexedForkPresentation::DurableWithoutTurnsAfterWarmup,
        ] {
            assert_indexed_paginated_fork_rollout_file_open_bound(
                segment_count,
                source,
                presentation,
            )
            .await?;
        }
    }
    Ok(())
}

async fn assert_indexed_paginated_fork_rollout_file_open_bound(
    segment_count: usize,
    source: IndexedForkSource,
    presentation: IndexedForkPresentation,
) -> Result<()> {
    let file_open_count =
        paginated_fork_rollout_file_open_count(segment_count, source, presentation).await?;
    assert!(
        file_open_count <= MAX_INDEXED_FORK_ROLLOUT_READER_OPENS,
        "{source:?} {presentation:?} fork with {segment_count} physical segments \
         opened {file_open_count} rollout files; indexed history must require at most \
         {MAX_INDEXED_FORK_ROLLOUT_READER_OPENS} opens regardless of segment count"
    );
    Ok(())
}

#[tokio::test]
async fn cold_uncompacted_paginated_fork_rollout_file_opens_grow_linearly() -> Result<()> {
    assert_uncompacted_paginated_fork_rollout_file_opens_grow_linearly(
        IndexedForkSource::ColdUncompacted,
    )
    .await
}

#[tokio::test]
async fn resumed_uncompacted_paginated_fork_rollout_file_opens_grow_linearly() -> Result<()> {
    assert_uncompacted_paginated_fork_rollout_file_opens_grow_linearly(
        IndexedForkSource::ResumedUncompacted,
    )
    .await
}

async fn assert_uncompacted_paginated_fork_rollout_file_opens_grow_linearly(
    source: IndexedForkSource,
) -> Result<()> {
    let mut violations = Vec::new();
    for segment_count in [8, 32, 128] {
        for presentation in [
            IndexedForkPresentation::Durable,
            IndexedForkPresentation::Ephemeral,
        ] {
            let file_open_count =
                paginated_fork_rollout_file_open_count(segment_count, source, presentation).await?;
            // An uncompacted durable fork resolves the source, resolves the frozen snapshot,
            // then materializes that snapshot's projection. Each may visit every segment once.
            let limit = 3 * segment_count + 48;
            if file_open_count > limit {
                violations.push(format!(
                    "{source:?} {presentation:?} fork with {segment_count} physical segments \
                     opened {file_open_count} rollout files; limit is {limit}"
                ));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "reconstructing complete model history must not repeatedly reopen each immutable \
         segment:\n{}",
        violations.join("\n")
    );
    Ok(())
}

async fn paginated_fork_rollout_file_open_count(
    segment_count: usize,
    source: IndexedForkSource,
    presentation: IndexedForkPresentation,
) -> Result<usize> {
    paginated_fork_rollout_file_open_count_with_boundary(
        segment_count,
        source,
        presentation,
        /*boundary_from_tip*/ None,
        /*production_checkpoints*/ false,
        /*precertify*/ false,
    )
    .await
}

async fn paginated_fork_rollout_file_open_count_with_boundary(
    segment_count: usize,
    source: IndexedForkSource,
    presentation: IndexedForkPresentation,
    boundary_from_tip: Option<usize>,
    production_checkpoints: bool,
    precertify: bool,
) -> Result<usize> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let mut source_thread_id = ThreadId::new();
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
    let state_db = StateRuntime::init(sqlite.clone(), "mock_provider".to_string()).await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: codex_home.path().to_path_buf(),
            sqlite,
            default_model_provider_id: "mock_provider".to_string(),
        },
        Some(state_db),
    );
    let create_params = CreateThreadParams {
        last_inherited_turn_id: None,
        attached_thread: false,
        creator_user_id: None,
        creator_account_id: None,
        session_id: source_thread_id.into(),
        thread_id: source_thread_id,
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
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: None,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(codex_home.path().to_path_buf()),
            model_provider: "mock_provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
            rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
        },
    };
    store.create_thread(create_params.clone()).await?;
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await?;

    for index in 0..segment_count {
        let turn_id = format!("turn-{index}");
        let started_at = i64::try_from(index)? + 100;
        let user_item = CoreTurnItem::UserMessage(UserMessageItem {
            id: format!("user-{index}"),
            client_id: None,
            content: vec![codex_protocol::user_input::UserInput::Text {
                text: format!("user {index}"),
                text_elements: Vec::new(),
            }],
        });
        let agent_item = CoreTurnItem::AgentMessage(AgentMessageItem {
            file_environment: None,
            moderation: None,
            questions: None,
            id: format!("agent-{index}"),
            content: vec![AgentMessageContent::Text {
                text: format!("answer {index}"),
            }],
            phase: Some(MessagePhase::FinalAnswer),
            delivery: None,
            memory_citation: None,
        });
        let mut items = vec![RolloutItem::EventMsg(EventMsg::TurnStarted(
            TurnStartedEvent {
                client_turn_id: None,
                turn_id: turn_id.clone(),
                turn_attribution: None,
                root_turn_id: None,
                trace_id: None,
                started_at: Some(started_at),
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            },
        ))];
        if source == IndexedForkSource::ColdCompactedActiveTurn && index + 1 == segment_count {
            store
                .append_items(AppendThreadItemsParams {
                    thread_id: source_thread_id,
                    items: std::mem::take(&mut items),
                })
                .await?;
            store
                .freeze_thread_segment(
                    source_thread_id,
                    FreezeRolloutSegmentParams::rotate_checkpoint(
                        certified_indexed_fork_checkpoint(codex_home.path()),
                    ),
                )
                .await?;
        } else if matches!(
            source,
            IndexedForkSource::ColdCompacted | IndexedForkSource::ColdCompactedFork
        ) && index + 1 == segment_count
        {
            items.extend(certified_indexed_fork_checkpoint(codex_home.path()).into_items());
        }
        for (item_index, item) in [user_item, agent_item].into_iter().enumerate() {
            items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
                ItemCompletedEvent {
                    content_token_count: None,
                    thread_id: source_thread_id,
                    turn_id: turn_id.clone(),
                    item,
                    started_at_ms: Some(started_at * 1_000),
                    completed_at_ms: started_at * 1_000 + i64::try_from(item_index)? + 1,
                },
            )));
        }
        if source != IndexedForkSource::ColdCompactedActiveTurn || index + 1 < segment_count {
            items.push(RolloutItem::EventMsg(EventMsg::TurnComplete(
                TurnCompleteEvent {
                    client_turn_id: None,
                    turn_id,
                    root_turn_id: None,
                    last_agent_message: None,
                    error: None,
                    started_at: Some(started_at),
                    completed_at: Some(started_at + 1),
                    duration_ms: Some(1_000),
                    time_to_first_token_ms: None,
                },
            )));
        }
        store
            .append_items(AppendThreadItemsParams {
                thread_id: source_thread_id,
                items,
            })
            .await?;
        if source == IndexedForkSource::ColdCompactedFork && index == 0 {
            let ancestor_id = source_thread_id;
            let frozen = store
                .freeze_thread_segment(ancestor_id, FreezeRolloutSegmentParams::snapshot())
                .await?;
            store.shutdown_thread(ancestor_id).await?;
            source_thread_id = ThreadId::new();
            store
                .create_thread(CreateThreadParams {
                    session_id: source_thread_id.into(),
                    thread_id: source_thread_id,
                    forked_from_id: Some(ancestor_id),
                    history_base: frozen.history_base,
                    initial_rollout_ordinal: frozen.next_rollout_ordinal.expect("frozen ordinal"),
                    ..create_params.clone()
                })
                .await?;
            store
                .persist_thread(source_thread_id, PersistContext::Standard)
                .await?;
        } else if index + 1 < segment_count {
            let params = if production_checkpoints
                || matches!(
                    source,
                    IndexedForkSource::ColdCompactedFork
                        | IndexedForkSource::ColdCompactedActiveTurn
                ) {
                FreezeRolloutSegmentParams::rotate_checkpoint(certified_indexed_fork_checkpoint(
                    codex_home.path(),
                ))
            } else {
                FreezeRolloutSegmentParams::rotate(Vec::new())
            };
            store
                .freeze_thread_segment(source_thread_id, params)
                .await?;
        }
    }
    store.shutdown_thread(source_thread_id).await?;
    if precertify {
        assert!(
            store
                .rebuild_history_projection_with_certificate(source_thread_id)
                .await?
        );
        assert!(
            store
                .has_current_history_certificate(source_thread_id)
                .await?
        );
    }
    drop(store);

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_env_overrides(&[("FRODEX_HISTORY_IO_TRACE", Some("1"))])
        .with_json_logging("warn,codex_history_io=trace")
        .build_initialized()
        .await?;
    let source_response: ThreadReadResponse = mcp
        .request(|request_id| ClientRequest::ThreadRead {
            request_id,
            params: ThreadReadParams {
                thread_id: source_thread_id.to_string(),
                include_turns: matches!(
                    source,
                    IndexedForkSource::ColdCompactedFork
                        | IndexedForkSource::ColdCompactedActiveTurn
                ),
            },
        })
        .await?;
    if source == IndexedForkSource::ResumedUncompacted {
        let _: ThreadResumeResponse = mcp
            .request(|request_id| ClientRequest::ThreadResume {
                request_id,
                params: ThreadResumeParams {
                    thread_id: source_thread_id.to_string(),
                    ..Default::default()
                },
            })
            .await?;
    }
    if presentation == IndexedForkPresentation::DurableWithoutTurnsAfterWarmup {
        if matches!(
            source,
            IndexedForkSource::ColdCompactedFork | IndexedForkSource::ColdCompactedActiveTurn
        ) {
            let _: ThreadResumeResponse = mcp
                .request(|request_id| ClientRequest::ThreadResume {
                    request_id,
                    params: ThreadResumeParams {
                        thread_id: source_thread_id.to_string(),
                        exclude_turns: true,
                        ..Default::default()
                    },
                })
                .await?;
        }
        let _: ThreadForkResponse = mcp
            .request(|request_id| ClientRequest::ThreadFork {
                request_id,
                params: ThreadForkParams {
                    thread_id: source_thread_id.to_string(),
                    ephemeral: false,
                    exclude_turns: true,
                    ..Default::default()
                },
            })
            .await?;
    }
    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: source_thread_id.to_string(),
                ephemeral: presentation == IndexedForkPresentation::Ephemeral,
                exclude_turns: presentation != IndexedForkPresentation::Durable
                    || boundary_from_tip.is_some(),
                last_turn_id: boundary_from_tip
                    .map(|from_tip| format!("turn-{}", segment_count.saturating_sub(from_tip))),
                ..Default::default()
            },
        })
        .await?;
    match presentation {
        IndexedForkPresentation::Durable
        | IndexedForkPresentation::DurableWithoutTurnsAfterWarmup => {
            if boundary_from_tip.is_some()
                || presentation == IndexedForkPresentation::DurableWithoutTurnsAfterWarmup
            {
                assert!(forked_thread.turns.is_empty());
            } else {
                assert_eq!(forked_thread.turns.len(), segment_count);
                for (index, turn) in forked_thread.turns.iter().enumerate() {
                    assert_eq!(turn.id, format!("turn-{index}"));
                    assert_eq!(turn.items.len(), 2);
                }
                if matches!(
                    source,
                    IndexedForkSource::ColdCompactedFork
                        | IndexedForkSource::ColdCompactedActiveTurn
                ) {
                    assert_eq!(forked_thread.turns, source_response.thread.turns);
                }
            }
            let child_rollout_path = forked_thread.path.as_ref().expect("forked rollout path");
            let child_rollout_items =
                RolloutRecorder::load_rollout_items(child_rollout_path.as_path())
                    .await?
                    .0;
            if source != IndexedForkSource::ColdCompactedActiveTurn {
                assert_history_base_backed_fork_checkpoint(child_rollout_items.as_slice());
            }
            let child_meta = read_session_meta_line(child_rollout_path.as_path()).await?;
            assert_eq!(child_meta.meta.forked_from_id, Some(source_thread_id));
            if source == IndexedForkSource::ColdCompactedActiveTurn {
                assert!(child_rollout_items.iter().any(|item| matches!(item,
                    RolloutItem::EventMsg { event: EventMsg::TurnAborted(event), .. }
                        if event.turn_id.as_deref() == Some(format!("turn-{}", segment_count - 1).as_str())
                )), "the child must persist the original active turn's interruption");
            }
        }
        IndexedForkPresentation::Ephemeral => {
            assert!(forked_thread.ephemeral);
            assert!(forked_thread.path.is_none());
            assert!(forked_thread.turns.is_empty());
        }
    }

    mcp.wait_for_json_log_event(
        "codex.history.fork.complete",
        std::time::Duration::from_secs(10),
    )
    .await?;
    let events = mcp.json_log_events()?;
    let fork_start_index = events
        .iter()
        .rposition(|event| {
            event["fields"]["event.name"] == "codex.history.fork.start"
                && event["fields"]["source_thread.id"] == source_thread_id.to_string()
        })
        .expect("fork start event for source thread");
    assert!(
        events[..fork_start_index].iter().any(|event| {
            event["fields"]["event.name"] == "codex.history.rollout.open"
                && event["fields"]["rollout_path"]
                    .as_str()
                    .is_some_and(|rollout_path| {
                        rollout_path.contains(source_thread_id.to_string().as_str())
                    })
        }),
        "thread/read must prove rollout reader observation is active before fork measurement"
    );
    let fork_complete_index = events
        .iter()
        .position(|event| {
            event["fields"]["event.name"] == "codex.history.fork.complete"
                && event["fields"]["thread.id"] == forked_thread.id
        })
        .expect("fork completion event for child thread");
    if source == IndexedForkSource::ColdCompactedActiveTurn {
        assert!(
            events[..fork_start_index].iter().any(|event| {
                event["fields"]["event.name"] == "codex.history.turn_items.batch"
                    && event["fields"]["thread.id"] == source_thread_id.to_string()
            }),
            "thread/read must not revalidate every source separately for each turn"
        );
    }
    let fork_events = &events[fork_start_index..=fork_complete_index];

    let item_reads = fork_events
        .iter()
        .filter(|event| {
            event["fields"]["event.name"] == "codex.history.turn_items.read"
                && event["fields"]["thread.id"] == forked_thread.id
        })
        .count();
    assert_eq!(
        item_reads, 0,
        "forking {segment_count} physical segments must not read each inherited child turn"
    );
    let file_open_count = fork_events
        .iter()
        .filter(|event| {
            event["fields"]["event.name"] == "codex.history.rollout.open"
                && (matches!(
                    source,
                    IndexedForkSource::ColdCompactedFork
                        | IndexedForkSource::ColdCompactedActiveTurn
                ) || event["fields"]["rollout_path"]
                    .as_str()
                    .is_some_and(|path| {
                        path.contains(source_thread_id.to_string().as_str())
                            || path.contains(forked_thread.id.as_str())
                    }))
        })
        .count();
    if matches!(
        source,
        IndexedForkSource::ColdCompactedFork | IndexedForkSource::ColdCompactedActiveTurn
    ) {
        if presentation != IndexedForkPresentation::Ephemeral {
            mcp.shutdown_gracefully().await?;
            mcp = TestAppServer::builder()
                .with_codex_home(codex_home.path())
                .without_auto_env()
                .build_initialized()
                .await?;
            let mut cursor = None;
            let mut turns = Vec::new();
            loop {
                let page: TurnsPage = mcp
                    .request(|request_id| ClientRequest::ThreadTurnsList {
                        request_id,
                        params: ThreadTurnsListParams {
                            defer_images: false,
                            thread_id: forked_thread.id.clone(),
                            cursor: cursor.clone(),
                            limit: Some(100),
                            sort_direction: Some(SortDirection::Asc),
                            items_view: Some(TurnItemsView::Full),
                        },
                    })
                    .await?;
                turns.extend(page.data);
                if page.next_cursor.is_none() {
                    break;
                }
                assert_ne!(page.next_cursor, cursor);
                cursor = page.next_cursor;
            }
            assert_eq!(turns, source_response.thread.turns);
            if source == IndexedForkSource::ColdCompactedActiveTurn {
                let mut next_cursor = None;
                let mut next_ids = Vec::new();
                loop {
                    let page: TurnsPage = mcp
                        .request(|request_id| ClientRequest::ThreadTurnsList {
                            request_id,
                            params: ThreadTurnsListParams {
                                defer_images: false,
                                thread_id: forked_thread.id.clone(),
                                cursor: next_cursor.clone(),
                                limit: Some(1),
                                sort_direction: Some(SortDirection::Asc),
                                items_view: Some(TurnItemsView::NotLoaded),
                            },
                        })
                        .await?;
                    assert_eq!(
                        page.data.len(),
                        1,
                        "next cursor must reach one inherited turn"
                    );
                    let expected = &source_response.thread.turns[next_ids.len()];
                    assert_eq!(page.data[0].id, expected.id);
                    assert_eq!(page.data[0].root_turn_id, expected.root_turn_id);
                    assert_eq!(page.data[0].status, expected.status);
                    assert_eq!(page.data[0].started_at, expected.started_at);
                    assert_eq!(page.data[0].completed_at, expected.completed_at);
                    assert_eq!(page.data[0].duration_ms, expected.duration_ms);
                    next_ids.push(page.data[0].id.clone());
                    if page.next_cursor.is_none() {
                        break;
                    }
                    assert_ne!(page.next_cursor, next_cursor);
                    next_cursor = page.next_cursor;
                }
                assert_eq!(
                    next_ids,
                    source_response
                        .thread
                        .turns
                        .iter()
                        .map(|turn| turn.id.clone())
                        .collect::<Vec<_>>()
                );
                let mut cursor = None;
                let mut ids = Vec::new();
                loop {
                    let page: TurnsPage = mcp
                        .request(|request_id| ClientRequest::ThreadTurnsList {
                            request_id,
                            params: ThreadTurnsListParams {
                                defer_images: false,
                                thread_id: forked_thread.id.clone(),
                                cursor: cursor.clone(),
                                limit: Some(1),
                                sort_direction: Some(SortDirection::Asc),
                                items_view: Some(TurnItemsView::NotLoaded),
                            },
                        })
                        .await?;
                    assert_eq!(
                        page.data.len(),
                        1,
                        "each cursor must reach one inherited turn"
                    );
                    let anchor = page.backwards_cursor.clone().expect("page anchor");
                    let anchored: TurnsPage = mcp
                        .request(|request_id| ClientRequest::ThreadTurnsList {
                            request_id,
                            params: ThreadTurnsListParams {
                                defer_images: false,
                                thread_id: forked_thread.id.clone(),
                                cursor: Some(anchor),
                                limit: Some(1),
                                sort_direction: Some(SortDirection::Asc),
                                items_view: Some(TurnItemsView::NotLoaded),
                            },
                        })
                        .await?;
                    assert_eq!(
                        anchored.data, page.data,
                        "backwards cursor must retain the turn"
                    );
                    ids.push(page.data[0].id.clone());
                    if page.next_cursor.is_none() {
                        break;
                    }
                    assert_ne!(page.next_cursor, cursor);
                    cursor = page.next_cursor;
                }
                assert_eq!(
                    ids,
                    source_response
                        .thread
                        .turns
                        .iter()
                        .map(|turn| turn.id.clone())
                        .collect::<Vec<_>>()
                );
            }
            let resumed: ThreadResumeResponse = mcp
                .request(|request_id| ClientRequest::ThreadResume {
                    request_id,
                    params: ThreadResumeParams {
                        thread_id: forked_thread.id.clone(),
                        exclude_turns: true,
                        ..Default::default()
                    },
                })
                .await?;
            if source == IndexedForkSource::ColdCompactedActiveTurn {
                let resume_cursor = resumed
                    .turns_backwards_cursor
                    .expect("resumed active fork must expose a turn cursor");
                let head: TurnsPage = mcp
                    .request(|request_id| ClientRequest::ThreadTurnsList {
                        request_id,
                        params: ThreadTurnsListParams {
                            defer_images: false,
                            thread_id: forked_thread.id.clone(),
                            cursor: None,
                            limit: Some(1),
                            sort_direction: Some(SortDirection::Desc),
                            items_view: Some(TurnItemsView::NotLoaded),
                        },
                    })
                    .await?;
                assert_eq!(
                    head.backwards_cursor.as_deref(),
                    Some(resume_cursor.as_str())
                );
                let anchored: TurnsPage = mcp
                    .request(|request_id| ClientRequest::ThreadTurnsList {
                        request_id,
                        params: ThreadTurnsListParams {
                            defer_images: false,
                            thread_id: forked_thread.id.clone(),
                            cursor: Some(resume_cursor),
                            limit: Some(1),
                            sort_direction: Some(SortDirection::Desc),
                            items_view: Some(TurnItemsView::NotLoaded),
                        },
                    })
                    .await?;
                assert_eq!(anchored.data, head.data);
                assert_eq!(anchored.next_cursor, head.next_cursor);
            }
        }
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: forked_thread.id,
            input: vec![UserInput::Text {
                text: "Continue from the frozen checkpoint".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
        let requests = server.received_requests().await.expect("model requests");
        let input = requests
            .iter()
            .rev()
            .find(|request| request.url.path().ends_with("/responses"))
            .expect("fork model request")
            .body_json::<Value>()?["input"]
            .clone();
        let text = serde_json::to_string(&input)?;
        assert!(text.contains("checkpoint replacement history"));
        if source == IndexedForkSource::ColdCompactedActiveTurn {
            assert!(
                text.contains("<turn_aborted>"),
                "child context must include interruption"
            );
        }
    }
    Ok(file_open_count)
}

#[tokio::test]
async fn thread_fork_warns_for_paginated_full_history_hydration() -> Result<()> {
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
    let _: DeprecationNoticeNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_notification("deprecationNotice"),
    )
    .await??;
    let _: ThreadForkResponse = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    mcp.clear_message_buffer();
    let metadata_fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let _: ThreadForkResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(metadata_fork_id)).await??;
    assert!(
        !mcp.pending_notification_methods()
            .contains(&"deprecationNotice".to_string())
    );

    mcp.clear_message_buffer();
    let invalid_fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            last_turn_id: Some("turn-1".to_string()),
            before_turn_id: Some("turn-1".to_string()),
            ..Default::default()
        })
        .await?;
    let _: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(invalid_fork_id)),
    )
    .await??;
    assert!(
        !mcp.pending_notification_methods()
            .contains(&"deprecationNotice".to_string())
    );

    Ok(())
}

#[test_case::test_case(MultiAgentVersion::V1, false; "ordinary v1")]
#[test_case::test_case(MultiAgentVersion::V2, false; "ordinary v2")]
#[test_case::test_case(MultiAgentVersion::V1, true; "attached")]
#[tokio::test]
async fn thread_fork_freezes_active_paginated_turn_as_interrupted(
    multi_agent_version: MultiAgentVersion,
    attach_to_source: bool,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    let config = MockResponsesConfig::new(&server.uri());
    let (config, expected_marker_role, thread_source) = match multi_agent_version {
        MultiAgentVersion::V2 | MultiAgentVersion::V3 => (
            config.enable_feature(Feature::MultiAgentV2),
            "developer",
            Some(ThreadSource::Subagent),
        ),
        MultiAgentVersion::V1 => (config.disable_feature(Feature::MultiAgentV2), "user", None),
        MultiAgentVersion::Disabled => unreachable!("interruption markers require agent support"),
    };
    config.write(codex_home.path())?;
    let source_thread_id = create_fake_paginated_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let source_path = rollout_path(codex_home.path(), "2025-01-05T12-00-00", &source_thread_id);
    let source_id = ThreadId::from_string(source_thread_id.as_str())?;
    // The source is itself a fork. Its ancestor boundary must not become the new child's cutoff.
    let mut source_lines = RolloutRecorder::load_rollout_lines(source_path.as_path())
        .await?
        .0;
    let ancestor_id = ThreadId::new();
    let ancestor_path = rollout_path(
        codex_home.path(),
        "2025-01-05T11-00-00",
        ancestor_id.to_string().as_str(),
    );
    let mut ancestor_line = source_lines[0].clone();
    let RolloutItem::SessionMeta(ancestor_meta) = &mut ancestor_line.item else {
        panic!("paginated source starts with session metadata");
    };
    ancestor_meta.meta.id = ancestor_id;
    let mut ancestor_bytes = serde_json::to_vec(&ancestor_line)?;
    ancestor_bytes.push(b'\n');
    std::fs::write(ancestor_path, &ancestor_bytes)?;
    let ancestor_position = HistoryPosition {
        thread_id: ancestor_id,
        end_ordinal_exclusive: 1,
        end_byte_offset: ancestor_bytes.len() as u64,
    };
    let RolloutItem::SessionMeta(source_meta) = &mut source_lines[0].item else {
        panic!("paginated source starts with session metadata");
    };
    source_meta.meta.history_base = Some(ancestor_position);
    source_meta.meta.forked_from_id = Some(ancestor_id);
    source_meta.meta.forked_from_ordinal_exclusive = Some(ancestor_position.end_ordinal_exclusive);
    let mut source_bytes = Vec::new();
    for line in &mut source_lines {
        line.ordinal = line.ordinal.map(|ordinal| ordinal + 1);
        serde_json::to_writer(&mut source_bytes, line)?;
        source_bytes.push(b'\n');
    }
    std::fs::write(source_path.as_path(), source_bytes)?;
    let user_response_item = |id: &str| {
        RolloutItem::ResponseItem(
            ResponseItem::Message {
                status: None,
                encrypted_content: None,
                id: None,
                role: "user".to_string(),
                content: vec![ContentItem::InputText {
                    text: format!("{id} model input"),
                }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }
            .into(),
        )
    };
    let completed_user_item = |id: &str, completed_at_ms| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id: source_id,
            turn_id: "active-turn".to_string(),
            item: CoreTurnItem::UserMessage(UserMessageItem {
                id: id.to_string(),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: format!("{id} needle"),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: Some(0),
            completed_at_ms,
        }))
    };
    append_rollout_item_to_path(
        source_path.as_path(),
        &RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            turn_attribution: None,
            turn_id: "active-turn".to_string(),
            client_turn_id: None,
            root_turn_id: Some("causal-root".to_string()),
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
    )
    .await?;
    append_rollout_item_to_path(source_path.as_path(), &user_response_item("before-fork")).await?;
    append_rollout_item_to_path(
        source_path.as_path(),
        &completed_user_item("before-fork", /*completed_at_ms*/ 1),
    )
    .await?;
    let pending_call = serde_json::from_value(json!({
        "type": "response_item",
        "payload": {"type": "custom_tool_call", "call_id": "pending", "name": "apply_patch", "input": "patch"}
    }))?;
    append_rollout_item_to_path(&source_path, &pending_call).await?;
    let expected_forked_from_ordinal_exclusive =
        RolloutRecorder::load_rollout_lines(source_path.as_path())
            .await?
            .0
            .into_iter()
            .filter_map(|line| line.ordinal)
            .max()
            .and_then(|ordinal| ordinal.checked_add(1))
            .expect("paginated source has a next ordinal");
    assert_ne!(
        expected_forked_from_ordinal_exclusive, ancestor_position.end_ordinal_exclusive,
        "the source's inherited boundary differs from the selected source prefix"
    );
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    let ThreadForkResponse {
        thread: ephemeral_fork,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: source_thread_id.clone(),
                thread_source: thread_source.clone(),
                ephemeral: true,
                exclude_turns: true,
                ..Default::default()
            },
        })
        .await?;

    let invalid_fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread_id.clone(),
            last_turn_id: Some("active-turn".to_string()),
            ..Default::default()
        })
        .await?;
    let invalid_fork = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(invalid_fork_id)),
    )
    .await??;
    assert_eq!(
        invalid_fork.error.message,
        "lastTurnId 'active-turn' identifies an in-progress turn"
    );

    let ThreadForkResponse {
        thread: forked_thread,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: source_thread_id.clone(),
                thread_source,
                attach_to_source,
                ..Default::default()
            },
        })
        .await?;
    let forked_thread_id = forked_thread.id.clone();
    let forked_path = forked_thread.path.expect("forked rollout path");
    let forked_meta = read_session_meta_line(forked_path.as_path()).await?.meta;
    assert!(forked_meta.history_base.is_some());
    assert_eq!(
        forked_meta.forked_from_ordinal_exclusive,
        Some(expected_forked_from_ordinal_exclusive)
    );
    let child_rollout = std::fs::read_to_string(forked_path.as_path())?
        .lines()
        .map(codex_rollout::parse_rollout_line)
        .collect::<Result<Vec<_>, _>>()?;
    let Some(RolloutLine {
        item: RolloutItem::SessionMeta(metadata),
        ..
    }) = child_rollout.first()
    else {
        panic!("forked rollout must start with session metadata");
    };
    assert!(
        metadata.meta.history_base.is_some(),
        "Paginated fork must persist inherited history in SessionMeta.history_base"
    );
    assert!(
        child_rollout
            .iter()
            .all(|line| !matches!(line.item, RolloutItem::RolloutReference(_))),
        "Paginated fork must not retain a compatibility RolloutReference"
    );
    let materialized_child =
        materialize_rollout_items(codex_home.path(), forked_path.as_path()).await?;
    assert!(materialized_child.iter().any(|item| matches!(
        item,
        RolloutItem::ResponseItem(response_item)
            if matches!(
                &response_item.item,
                codex_protocol::models::ResponseItem::Message { role, content, .. }
                    if role == expected_marker_role
                        && content.iter().any(|item| matches!(
                            item,
                            ContentItem::InputText { text }
                                if text.contains("<turn_aborted>")
                        ))
            )
    )));
    assert!(materialized_child.iter().any(|item| matches!(
        item,
        RolloutItem::EventMsg { event: EventMsg::TurnAborted(aborted), .. }
            if aborted.turn_id.as_deref() == Some("active-turn")
    )));

    append_rollout_item_to_path(source_path.as_path(), &user_response_item("after-fork")).await?;
    append_rollout_item_to_path(
        source_path.as_path(),
        &completed_user_item("after-fork", /*completed_at_ms*/ 2),
    )
    .await?;
    append_rollout_item_to_path(
        source_path.as_path(),
        &RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            root_turn_id: None,
            turn_id: "active-turn".to_string(),
            client_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    )
    .await?;

    let _: TurnStartResponse = mcp
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: ephemeral_fork.id,
                input: vec![UserInput::Text {
                    text: "Continue in an ephemeral fork".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            },
        })
        .await?;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    let requests = server.received_requests().await.expect("response requests");
    let request_body = requests
        .iter()
        .rev()
        .find(|request| request.url.path().ends_with("/responses"))
        .expect("ephemeral fork model request")
        .body_json::<Value>()?;
    let turn_metadata: Value = serde_json::from_str(
        request_body["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .expect("ephemeral fork turn metadata"),
    )?;
    assert_eq!(
        turn_metadata["forked_from_thread_id"].as_str(),
        Some(source_thread_id.as_str())
    );
    assert_eq!(
        turn_metadata["forked_from_ordinal_exclusive"].as_u64(),
        Some(expected_forked_from_ordinal_exclusive)
    );
    let input = &request_body["input"];
    let serialized_input = serde_json::to_string(&input)?;
    assert!(input.as_array().expect("model input").iter().any(|item| {
        item["type"] == "custom_tool_call_output"
            && item["call_id"] == "pending"
            && item["output"] == "aborted"
    }));
    assert!(serialized_input.contains("before-fork model input"));
    assert!(!serialized_input.contains("after-fork model input"));
    assert!(input.as_array().is_some_and(|items| {
        items.iter().any(|item| {
            item["role"] == expected_marker_role
                && item["content"].as_array().is_some_and(|content| {
                    content.iter().any(|fragment| {
                        fragment["text"]
                            .as_str()
                            .is_some_and(|text| text.contains("<turn_aborted>"))
                    })
                })
        })
    }));

    let TurnsPage { data: turns, .. } = mcp
        .request(|request_id| ClientRequest::ThreadTurnsList {
            request_id,
            params: ThreadTurnsListParams {
                thread_id: forked_thread_id.clone(),
                defer_images: false,
                cursor: None,
                limit: None,
                sort_direction: None,
                items_view: None,
            },
        })
        .await?;
    if attach_to_source {
        assert!(turns.is_empty());
        for (method, field) in [
            ("thread/revert", "beforeTurnId"),
            ("thread/fork", "lastTurnId"),
            ("thread/fork", "beforeTurnId"),
        ] {
            let id = mcp
                .send_raw_request(
                    method,
                    Some(json!({"threadId": forked_thread_id, (field): "active-turn"})),
                )
                .await?;
            let error = mcp
                .read_stream_until_error_message(RequestId::Integer(id))
                .await?;
            assert!(error.error.message.contains("turn not found: active-turn"));
        }
        return Ok(());
    }
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].id, "active-turn");
    assert_eq!(turns[0].root_turn_id.as_deref(), Some("causal-root"));
    assert_eq!(turns[0].status, TurnStatus::Interrupted);
    assert_eq!(turns[0].items.len(), 1);
    assert!(matches!(
        &turns[0].items[0].payload,
        ThreadItemPayload::UserMessage { id, .. } if id == "before-fork"
    ));

    let search: ThreadSearchOccurrencesResponse = mcp
        .request(|request_id| ClientRequest::ThreadSearchOccurrences {
            request_id,
            params: ThreadSearchOccurrencesParams {
                thread_id: forked_thread_id.clone(),
                search_term: "needle".to_string(),
                cursor: None,
                limit: Some(1),
            },
        })
        .await?;
    assert_eq!(search.data.len(), 1);
    assert_eq!(search.data[0].item_id, "before-fork");
    assert!(search.next_cursor.is_none());
    let searched_turns: TurnsPage = mcp
        .request(|request_id| ClientRequest::ThreadTurnsList {
            request_id,
            params: ThreadTurnsListParams {
                thread_id: forked_thread_id.clone(),
                defer_images: false,
                cursor: Some(search.data[0].turn_cursor.clone()),
                limit: Some(1),
                sort_direction: None,
                items_view: None,
            },
        })
        .await?;
    assert_eq!(searched_turns.data, turns);

    let ThreadForkResponse {
        thread: nested_fork,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: forked_thread_id.clone(),
                last_turn_id: Some("active-turn".to_string()),
                ..Default::default()
            },
        })
        .await?;
    let TurnsPage {
        data: nested_turns, ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadTurnsList {
            request_id,
            params: ThreadTurnsListParams {
                thread_id: nested_fork.id,
                defer_images: false,
                cursor: None,
                limit: None,
                sort_direction: None,
                items_view: None,
            },
        })
        .await?;
    assert_eq!(nested_turns, turns);

    let ThreadForkResponse {
        thread: nested_before,
        ..
    } = mcp
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: forked_thread_id.clone(),
                before_turn_id: Some("active-turn".to_string()),
                ..Default::default()
            },
        })
        .await?;
    assert!(nested_before.turns.is_empty());

    drop(mcp);
    let mut resumed_app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let ThreadResumeResponse {
        thread: resumed_thread,
        ..
    } = resumed_app_server
        .request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: forked_thread_id,
                ..Default::default()
            },
        })
        .await?;
    let mut expected_resumed_turns = turns;
    for turn in &mut expected_resumed_turns {
        turn.items_view = TurnItemsView::Full;
    }
    assert_eq!(resumed_thread.turns, expected_resumed_turns);

    let _: TurnStartResponse = resumed_app_server
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: resumed_thread.id,
                input: vec![UserInput::Text {
                    text: "Continue after cold resume".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            },
        })
        .await?;
    timeout(
        DEFAULT_READ_TIMEOUT,
        resumed_app_server.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    let requests = server.received_requests().await.expect("response requests");
    let request_body = requests
        .iter()
        .rev()
        .find(|request| request.url.path().ends_with("/responses"))
        .expect("cold-resumed model request")
        .body_json::<Value>()?;
    let turn_metadata: Value = serde_json::from_str(
        request_body["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .expect("cold-resumed turn metadata"),
    )?;
    assert_eq!(
        turn_metadata["forked_from_thread_id"].as_str(),
        Some(source_thread_id.as_str())
    );
    assert_eq!(
        turn_metadata["forked_from_ordinal_exclusive"].as_u64(),
        Some(expected_forked_from_ordinal_exclusive)
    );
    let model_input = request_body["input"].as_array().expect("model input");
    assert!(model_input.iter().any(|item| {
        item["role"] == expected_marker_role
            && item["content"].as_array().is_some_and(|content| {
                content.iter().any(|fragment| {
                    fragment["text"]
                        .as_str()
                        .is_some_and(|text| text.to_ascii_lowercase().contains("interrupt"))
                })
            })
    }));
    let serialized_input = serde_json::to_string(model_input)?;
    assert!(serialized_input.contains("Saved user message"));
    assert!(serialized_input.contains("before-fork model input"));
    assert!(!serialized_input.contains("after-fork model input"));
    assert!(serialized_input.contains("Continue after cold resume"));
    Ok(())
}

#[tokio::test]
async fn thread_fork_with_empty_path_uses_thread_id() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;

    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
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
            path: Some(std::path::PathBuf::new()),
            thread_source: Some(ThreadSource::User),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;

    assert_eq!(
        thread.forked_from_id.as_deref(),
        Some(conversation_id.as_str())
    );
    Ok(())
}

#[tokio::test]
async fn thread_fork_surfaces_cloud_config_bundle_load_errors() -> Result<()> {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/config/bundle"))
        .respond_with(
            ResponseTemplate::new(401)
                .insert_header("content-type", "text/html")
                .set_body_string("<html>nope</html>"),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({
            "error": { "code": "refresh_token_invalidated" }
        })))
        .mount(&server)
        .await;

    let codex_home = TempDir::new()?;
    let model_server = create_mock_responses_server_repeating_assistant("Done").await;
    let chatgpt_base_url = format!("{}/backend-api", server.uri());
    MockResponsesConfig::new(&model_server.uri())
        .with_root_config(&format!(r#"chatgpt_base_url = "{chatgpt_base_url}""#))
        .write(codex_home.path())?;
    write_chatgpt_auth(
        codex_home.path(),
        ChatGptAuthFixture::new("chatgpt-token")
            .refresh_token("stale-refresh-token")
            .plan_type("business")
            .chatgpt_user_id("user-123")
            .chatgpt_account_id("account-123")
            .account_id("account-123"),
        AuthCredentialsStoreMode::File,
    )?;

    let conversation_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let refresh_token_url = format!("{}/oauth/token", server.uri());
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        // Startup falls back to defaults after the 401 and ignores config.toml.
        .with_args(&["-c", &format!("chatgpt_base_url={chatgpt_base_url:?}")])
        .without_auto_env()
        .with_env_overrides(&[
            ("OPENAI_API_KEY", None),
            (
                REFRESH_TOKEN_URL_OVERRIDE_ENV_VAR,
                Some(refresh_token_url.as_str()),
            ),
        ])
        .build_initialized()
        .await?;

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id,
            ..Default::default()
        })
        .await?;
    let fork_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;

    assert!(
        fork_err
            .error
            .message
            .contains("failed to load configuration"),
        "unexpected fork error: {}",
        fork_err.error.message
    );
    assert_eq!(
        fork_err.error.data,
        Some(json!({
            "reason": "cloudConfigBundle",
            "errorCode": "Auth",
            "action": "relogin",
            "statusCode": 401,
            "detail": "Your access token could not be refreshed because your refresh token was revoked. Please log out and sign in again.",
        }))
    );

    Ok(())
}

#[tokio::test]
async fn thread_fork_ephemeral_remains_pathless_and_omits_listing() -> Result<()> {
    assert_thread_fork_ephemeral_remains_pathless_and_omits_listing(ThreadHistoryMode::Legacy).await
}

#[tokio::test]
async fn paginated_thread_fork_ephemeral_remains_pathless_and_omits_listing() -> Result<()> {
    assert_thread_fork_ephemeral_remains_pathless_and_omits_listing(ThreadHistoryMode::Paginated)
        .await
}

async fn assert_thread_fork_ephemeral_remains_pathless_and_omits_listing(
    history_mode: ThreadHistoryMode,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let preview = "Saved user message";
    let create_rollout = match history_mode {
        ThreadHistoryMode::Legacy => create_fake_rollout,
        ThreadHistoryMode::Paginated => create_fake_paginated_rollout,
    };
    let conversation_id = create_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        preview,
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    if history_mode == ThreadHistoryMode::Paginated {
        let path = rollout_path(codex_home.path(), "2025-01-05T12-00-00", &conversation_id);
        app_test_support::append_fake_paginated_user_message(&path, &conversation_id, preview)
            .await?;
    }

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    if history_mode == ThreadHistoryMode::Paginated {
        let fork_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: conversation_id.clone(),
                ephemeral: true,
                ..Default::default()
            })
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
        )
        .await??;
        assert_eq!(
            error.error.message,
            "ephemeral paginated thread/fork requires `excludeTurns: true`"
        );
    }

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: conversation_id.clone(),
            ephemeral: true,
            exclude_turns: history_mode == ThreadHistoryMode::Paginated,
            ..Default::default()
        })
        .await?;
    let fork_resp: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(fork_id)),
    )
    .await??;
    let fork_result = fork_resp.result.clone();
    let ThreadForkResponse { thread, .. } = to_response::<ThreadForkResponse>(fork_resp)?;
    let fork_thread_id = thread.id.clone();

    assert!(
        thread.ephemeral,
        "ephemeral forks should be marked explicitly"
    );
    assert_eq!(
        thread.path, None,
        "ephemeral forks should not expose a path"
    );
    assert_eq!(thread.preview, preview);
    assert_eq!(thread.status, ThreadStatus::Idle);
    assert_eq!(thread.name, None);
    if history_mode == ThreadHistoryMode::Paginated {
        assert!(thread.turns.is_empty());
    } else {
        assert_eq!(thread.turns.len(), 1, "expected copied fork history");

        let turn = &thread.turns[0];
        assert_eq!(turn.status, TurnStatus::Interrupted);
        assert_eq!(turn.items.len(), 1, "expected user message item");
        match &turn.items[0].payload {
            ThreadItemPayload::UserMessage { content, .. } => {
                assert_eq!(
                    content,
                    &vec![UserInput::Text {
                        text: preview.to_string(),
                        text_elements: Vec::new(),
                    }]
                );
            }
            other => panic!("expected user message item, got {other:?}"),
        }
    }

    let thread_json = fork_result
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/fork result.thread must be an object");
    assert_eq!(
        thread_json.get("ephemeral").and_then(Value::as_bool),
        Some(true),
        "ephemeral forks should serialize `ephemeral: true`"
    );

    let deadline = tokio::time::Instant::now() + DEFAULT_READ_TIMEOUT;
    let notif = loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = timeout(remaining, mcp.read_next_message()).await??;
        let JSONRPCMessage::Notification(notif) = message else {
            continue;
        };
        if notif.method == "thread/status/changed" {
            let status_changed: ThreadStatusChangedNotification =
                serde_json::from_value(notif.params.expect("params must be present"))?;
            if status_changed.thread_id == fork_thread_id {
                anyhow::bail!(
                    "thread/fork should introduce the thread without a preceding thread/status/changed"
                );
            }
            continue;
        }
        if notif.method == "thread/started" {
            break notif;
        }
    };
    let started_params = notif.params.clone().expect("params must be present");
    let started_thread_json = started_params
        .get("thread")
        .and_then(Value::as_object)
        .expect("thread/started params.thread must be an object");
    assert_eq!(
        started_thread_json
            .get("ephemeral")
            .and_then(Value::as_bool),
        Some(true),
        "thread/started should serialize `ephemeral: true` for ephemeral forks"
    );
    assert_eq!(
        started_thread_json.get("turns"),
        Some(&json!([])),
        "thread/started must not emit copied ephemeral fork turns"
    );
    let started: ThreadStartedNotification =
        serde_json::from_value(notif.params.expect("params must be present"))?;
    let mut expected_started_thread = thread;
    expected_started_thread.turns.clear();
    assert_eq!(started.thread, expected_started_thread);

    let ThreadListResponse { data, .. } = list_threads(&mut mcp).await?;
    assert!(
        data.iter().all(|candidate| candidate.id != fork_thread_id),
        "ephemeral forks should not appear in thread/list"
    );
    assert!(
        data.iter().any(|candidate| candidate.id == conversation_id),
        "persistent source thread should remain listed"
    );

    let turn_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: fork_thread_id.clone(),
            client_user_message_id: None,
            input: vec![UserInput::Text {
                text: "continue".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse = timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(turn_id)).await??;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;

    let requests = server.received_requests().await.expect("response requests");
    let model_input = requests
        .iter()
        .find(|request| request.url.path().ends_with("/responses"))
        .expect("ephemeral fork model request")
        .body_json::<Value>()?["input"]
        .to_string();
    assert!(model_input.contains(preview));
    assert!(model_input.contains("continue"));

    let ThreadListResponse { data, .. } = list_threads(&mut mcp).await?;
    assert!(data.iter().all(|thread| thread.id != fork_thread_id));

    Ok(())
}

#[tokio::test]
async fn thread_fork_system_ephemeral_stays_unpersisted_with_debug_materialization() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let source_thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .with_env_overrides(&[("CODEX_MATERIALIZE_EPHEMERAL_ROLLOUTS", Some("1"))])
        .build_initialized()
        .await?;

    let request_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: source_thread_id.clone(),
            ephemeral: true,
            thread_source: Some(ThreadSource::Feature("system".to_string())),
            ..Default::default()
        })
        .await?;
    let ThreadForkResponse { thread, .. } =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(request_id)).await??;

    assert!(thread.ephemeral);
    assert_eq!(thread.path, None);

    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread.id.clone(),
            input: vec![UserInput::Text {
                text: "Generate a task title".to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        }),
    )
    .await??;

    let state_db = StateRuntime::init(
        codex_state::SqliteConfig::new_for_testing(codex_home.path().abs()),
        "mock_provider".to_string(),
    )
    .await?;
    assert_eq!(
        state_db
            .get_thread(ThreadId::from_string(&thread.id)?)
            .await?,
        None,
        "a system ephemeral fork must not create a persisted thread"
    );

    for archived in [false, true] {
        let list_id = mcp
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
                archived: Some(archived),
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
        let ThreadListResponse { data, .. } =
            timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(list_id)).await??;
        assert!(
            data.iter().all(|candidate| candidate.id != thread.id),
            "a system ephemeral fork must not appear in the archived={archived} list"
        );
        if !archived {
            assert!(
                data.iter()
                    .any(|candidate| candidate.id == source_thread_id),
                "the persistent source thread must remain listed"
            );
        }
    }

    Ok(())
}

#[tokio::test]
async fn thread_fork_rejects_incompatible_boundaries_and_ephemeral_goal_deferral() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    let thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;

    for (params, expected_message) in [
        (
            ThreadForkParams {
                thread_id: thread_id.clone(),
                last_turn_id: Some("turn-1".to_string()),
                before_turn_id: Some("turn-2".to_string()),
                ..Default::default()
            },
            "`beforeTurnId` cannot be combined with `lastTurnId`",
        ),
        (
            ThreadForkParams {
                thread_id: thread_id.clone(),
                ephemeral: true,
                defer_goal_continuation: true,
                ..Default::default()
            },
            "`deferGoalContinuation` cannot be combined with `ephemeral`",
        ),
    ] {
        let fork_id = mcp.send_thread_fork_request(params).await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
        )
        .await??;
        assert_eq!(error.error.message, expected_message);
    }

    Ok(())
}

#[tokio::test]
async fn pathless_ephemeral_thread_rejects_codex_home_path_after_reload() -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .disable_feature(Feature::BackgroundPaginatedRolloutMigration)
        .write(codex_home.path())?;

    let parent_thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Parent message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;

    let side_thread_id = {
        let mut app_server = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .without_auto_env()
            .build_initialized()
            .await?;

        let fork_id = app_server
            .send_thread_fork_request(ThreadForkParams {
                thread_id: parent_thread_id,
                ephemeral: true,
                ..Default::default()
            })
            .await?;
        let ThreadForkResponse { thread, .. } =
            timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(fork_id)).await??;
        assert!(thread.ephemeral);
        assert_eq!(thread.path, None);

        let turn_id = app_server
            .send_turn_start_request(TurnStartParams {
                thread_id: thread.id.clone(),
                client_user_message_id: None,
                input: vec![UserInput::Text {
                    text: "continue".to_string(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            })
            .await?;
        let _: TurnStartResponse =
            timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(turn_id)).await??;
        timeout(
            DEFAULT_READ_TIMEOUT,
            app_server.read_stream_until_notification_message("turn/completed"),
        )
        .await??;

        thread.id
    };

    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let codex_home_path = codex_home.path().to_path_buf();

    let resume_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: side_thread_id.clone(),
            path: Some(codex_home_path.clone()),
            ..Default::default()
        })
        .await?;
    let resume_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(resume_id)),
    )
    .await??;
    assert!(
        resume_err.error.message.contains("path is a directory"),
        "unexpected resume error: {}",
        resume_err.error.message
    );
    assert!(
        !resume_err.error.message.contains("Is a directory"),
        "resume should reject the directory before rollout reading: {}",
        resume_err.error.message
    );

    let fork_id = app_server
        .send_thread_fork_request(ThreadForkParams {
            thread_id: side_thread_id,
            path: Some(codex_home_path),
            ..Default::default()
        })
        .await?;
    let fork_err: JSONRPCError = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;
    assert!(
        fork_err.error.message.contains("path is a directory"),
        "unexpected fork error: {}",
        fork_err.error.message
    );
    assert!(
        !fork_err.error.message.contains("Is a directory"),
        "fork should reject the directory before rollout reading: {}",
        fork_err.error.message
    );

    Ok(())
}

#[test_case(ThreadHistoryMode::Legacy; "legacy")]
#[test_case(ThreadHistoryMode::Paginated; "paginated")]
#[tokio::test]
async fn inheriting_fork_preserves_parent_config(history_mode: ThreadHistoryMode) -> Result<()> {
    let server = responses::start_mock_server().await;
    let mock = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_reasoning_item("reasoning", &["A summary"], &["Private reasoning"]),
                responses::ev_assistant_message("answer", "Done"),
                responses::ev_completed("initial"),
            ]),
            responses::sse(vec![responses::ev_completed("child")]),
            responses::sse(vec![responses::ev_completed("parent")]),
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    write_models_cache(codex_home.path()).await?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let model = all_model_presets()
        .iter()
        .find(|model| model.show_in_picker && !model.service_tiers.is_empty())
        .expect("a bundled model supports service tiers");
    let tier = &model.service_tiers[0].id;
    let parent = mcp
        .start_thread(ThreadStartParams {
            history_mode: Some(history_mode),
            base_instructions: Some("Retain these base instructions.".into()),
            developer_instructions: Some("Retain this system policy context.".into()),
            dynamic_tools: Some(vec![DynamicToolSpec::Function(DynamicToolFunctionSpec {
                name: "parent_tool".into(),
                description: "The parent's client-provided tool description.".into(),
                input_schema: json!({"type": "object", "properties": {}}),
                output_schema: None,
                defer_loading: false,
            })]),
            ..Default::default()
        })
        .await?;
    mcp.start_turn_and_wait_for_completion(TurnStartParams {
        thread_id: parent.thread.id.clone(),
        input: vec![UserInput::Text {
            text: "Initial turn".into(),
            text_elements: vec![],
        }],
        service_tier: Some(Some(tier.clone())),
        collaboration_mode: Some(CollaborationMode {
            mode: ModeKind::Plan,
            settings: Settings {
                model: model.id.clone(),
                reasoning_effort: Some(ReasoningEffort::High),
                developer_instructions: Some("Keep the parent's planning instructions.".into()),
            },
        }),
        disabled_plugin_ids: Some(vec!["unused@plugin".into()]),
        ..Default::default()
    })
    .await?;

    for (delay, message) in [
        (
            json!(-1),
            "`thread_unload_delay_secs` must be a non-negative integer",
        ),
        (json!(u64::MAX), "`thread_unload_delay_secs` is too large"),
    ] {
        let request_id = mcp
            .send_thread_fork_request(ThreadForkParams {
                thread_id: parent.thread.id.clone(),
                experimental_prediction_mode: true,
                ephemeral: true,
                config: Some([("thread_unload_delay_secs".into(), delay)].into()),
                ..Default::default()
            })
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(request_id)),
        )
        .await??;
        assert_eq!(error.error.message, message);
    }

    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: parent.thread.id.clone(),
            experimental_prediction_mode: true,
            ephemeral: true,
            exclude_turns: true,
            config: Some([("thread_unload_delay_secs".into(), json!(0))].into()),
            ..Default::default()
        })
        .await?;
    let child: ThreadForkResponse =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_response(fork_id)).await??;
    assert_eq!(
        (
            &child.model,
            &child.reasoning_effort,
            &child.service_tier,
            &child.disabled_plugin_ids
        ),
        (
            &model.id,
            &Some(ReasoningEffort::High),
            &Some(tier.clone()),
            &vec!["unused@plugin".to_string()]
        ),
    );
    assert!(child.thread.path.is_none());
    for id in [&child.thread.id, &parent.thread.id] {
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: id.clone(),
            input: vec![UserInput::Text {
                text: "Continue identically".into(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    }
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    let comparable = |index: usize| {
        let body = requests[index].body_json();
        responses::strip_response_item_ids_from_json(json!({
            "input": body["input"],
            "instructions": body["instructions"],
            "tools": body["tools"],
            "model": body["model"],
            "reasoning": body["reasoning"],
            "service_tier": body["service_tier"],

        }))
    };
    assert_eq!(comparable(1), comparable(2));
    assert_eq!(
        requests[1].body_json()["prompt_cache_key"],
        requests[2].body_json()["prompt_cache_key"]
    );
    assert!(
        requests[1].body_json()["tools"]
            .to_string()
            .contains("parent_tool")
    );
    let _: ThreadUnsubscribeResponse = mcp
        .request(|request_id| ClientRequest::ThreadUnsubscribe {
            request_id,
            params: ThreadUnsubscribeParams {
                thread_id: child.thread.id.clone(),
            },
        })
        .await?;
    let closed: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, mcp.read_notification("thread/closed")).await??;
    assert_eq!(
        closed,
        ThreadClosedNotification {
            thread_id: child.thread.id
        }
    );
    Ok(())
}

#[test_case(ThreadHistoryMode::Legacy, false, true, true; "prediction fork retains MCPs")]
#[test_case(ThreadHistoryMode::Legacy, true, true, true; "disable MCPs in prediction fork")]
#[test_case(ThreadHistoryMode::Paginated, true, true, true; "disable MCPs in paginated fork")]
#[test_case(ThreadHistoryMode::Legacy, true, false, true; "retain MCPs without incremental tools")]
#[test_case(ThreadHistoryMode::Legacy, true, true, false; "retain MCPs without Responses Lite")]
#[tokio::test]
async fn fork_option_disables_mcp_servers(
    history_mode: ThreadHistoryMode,
    disable_mcp: bool,
    incremental_tools: bool,
    responses_lite: bool,
) -> Result<()> {
    let server = responses::start_mock_server().await;
    let mock = responses::mount_sse_sequence(
        &server,
        ["parent", "prediction", "continued-parent"]
            .into_iter()
            .map(|id| responses::sse(vec![responses::ev_completed(id)]))
            .collect(),
    )
    .await;
    let mcp_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(|request: &wiremock::Request| {
            let request: Value =
                serde_json::from_slice(&request.body).expect("MCP request must be valid JSON");
            let result = match request["method"].as_str() {
                Some("initialize") => json!({
                    "protocolVersion": "2025-11-25",
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "fixture", "version": "1.0.0" }
                }),
                Some("tools/list") => json!({ "tools": [{
                    "name": "prediction_mcp_lookup",
                    "description": "Look up a test value.",
                    "inputSchema": { "type": "object", "properties": {} }
                }] }),
                Some("resources/list") => json!({ "resources": [] }),
                Some("resources/templates/list") => json!({ "resourceTemplates": [] }),
                _ => return ResponseTemplate::new(202),
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": result
            }))
        })
        .mount(&mcp_server)
        .await;
    let codex_home = TempDir::new()?;
    let config = ConfigBuilder::default()
        .codex_home(codex_home.path().to_path_buf())
        .loader_overrides(codex_config::LoaderOverrides::without_managed_config_for_tests())
        .build()
        .await?;
    let mut model = construct_model_info_offline("gpt-5.4", &config);
    model.use_responses_lite = responses_lite;
    model.supports_search_tool = false;
    model.tool_mode = Some(codex_protocol::openai_models::ToolMode::CodeMode);
    let catalog = codex_home.path().join("catalog.json");
    std::fs::write(
        &catalog,
        serde_json::to_string(&json!({"models": [model]}))?,
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_root_config(&format!("features.incremental_tools = {incremental_tools}"))
        .with_extra_config(&format!(
            "[mcp_servers.fixture]\nurl = \"{}/mcp\"\nrequired = true\n",
            mcp_server.uri()
        ))
        .write(codex_home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let parent = app
        .start_thread(ThreadStartParams {
            history_mode: Some(history_mode),
            // Only the parent catalog advertises the capability used by the prediction fork.
            config: Some([("model_catalog_json".into(), json!(catalog))].into()),
            ..Default::default()
        })
        .await?;
    app.start_turn_and_wait_for_completion(TurnStartParams {
        thread_id: parent.thread.id.clone(),
        input: vec![UserInput::Text {
            text: "Initial turn".into(),
            text_elements: vec![],
        }],
        ..Default::default()
    })
    .await?;
    let child: ThreadForkResponse = app
        .request(|request_id| ClientRequest::ThreadFork {
            request_id,
            params: ThreadForkParams {
                thread_id: parent.thread.id.clone(),
                experimental_prediction_mode: true,
                experimental_disable_prediction_mcp: disable_mcp,
                ephemeral: true,
                exclude_turns: true,
                ..Default::default()
            },
        })
        .await?;
    let disables_mcp = disable_mcp && incremental_tools && responses_lite;
    if disables_mcp {
        let initializations = mcp_server
            .received_requests()
            .await
            .expect("MCP request recording must be enabled")
            .iter()
            .filter(|request| request.method.as_str() == "POST")
            .filter(|request| {
                serde_json::from_slice::<Value>(&request.body)
                    .expect("MCP request must be valid JSON")["method"]
                    == "initialize"
            })
            .count();
        assert_eq!(initializations, 1, "disabled fork must not connect MCPs");
    }
    let _: McpServerRefreshResponse = app
        .request(|request_id| ClientRequest::McpServerRefresh {
            request_id,
            params: None,
        })
        .await?;
    for (thread_id, text) in [
        (&child.thread.id, "Predict the next message."),
        (&parent.thread.id, "Continue"),
    ] {
        app.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread_id.clone(),
            input: vec![UserInput::Text {
                text: text.into(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    }
    let requests = mock.requests();
    assert!(
        requests[0]
            .body_json()
            .to_string()
            .contains("prediction_mcp_lookup")
    );
    let declarations = requests[0].inputs_of_type("additional_tools");
    if disables_mcp {
        assert!(
            declarations
                .iter()
                .any(|item| responses::namespace_child_tool(item, "functions", "exec").is_some())
        );
    }
    let notice_counts: Vec<_> = requests
        .iter()
        .map(|request| {
            request
                .message_input_texts("developer")
                .iter()
                .filter(|text| text.contains("MCP tools are unavailable for this request."))
                .count()
        })
        .collect();
    assert_eq!(notice_counts, [0, usize::from(disables_mcp), 0]);
    for request in &requests[1..] {
        if disables_mcp {
            assert_eq!(request.inputs_of_type("additional_tools"), declarations);
        }
        assert!(
            !request
                .input()
                .iter()
                .any(|item| item.to_string().contains("no longer available"))
        );
    }
    Ok(())
}

#[test_case(ThreadHistoryMode::Legacy, false; "fresh persistent legacy")]
#[test_case(ThreadHistoryMode::Legacy, true; "ephemeral legacy")]
#[test_case(ThreadHistoryMode::Paginated, false; "fresh persistent paginated")]
#[test_case(ThreadHistoryMode::Paginated, true; "ephemeral paginated")]
#[tokio::test]
async fn inheriting_fork_requires_persisted_parent(
    history_mode: ThreadHistoryMode,
    ephemeral: bool,
) -> Result<()> {
    let server = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri()).write(codex_home.path())?;
    write_models_cache(codex_home.path()).await?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let parent = mcp
        .start_thread(ThreadStartParams {
            history_mode: Some(history_mode),
            ephemeral: Some(ephemeral),
            ..Default::default()
        })
        .await?;
    if ephemeral {
        mcp.start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: parent.thread.id.clone(),
            input: vec![UserInput::Text {
                text: "Complete an ephemeral turn".into(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    }
    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: parent.thread.id.clone(),
            experimental_prediction_mode: true,
            ephemeral: true,
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let error = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;
    assert!(
        error
            .error
            .message
            .contains("no rollout found for thread id"),
        "unexpected fork error: {}",
        error.error.message
    );
    if let Some(path) = parent.thread.path {
        assert!(!path.exists(), "forking should not materialize the parent");
    }
    Ok(())
}

#[tokio::test]
async fn inheriting_fork_requires_loaded_parent() -> Result<()> {
    let codex_home = TempDir::new()?;
    let thread_id = create_fake_rollout(
        codex_home.path(),
        "2025-01-05T12-00-00",
        "2025-01-05T12:00:00Z",
        "Saved user message",
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id,
            experimental_prediction_mode: true,
            ephemeral: true,
            ..Default::default()
        })
        .await?;
    let error = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;
    assert_eq!(
        error.error.message,
        "`experimentalPredictionMode` requires a loaded parent",
    );
    Ok(())
}

#[test_case(true, false, "`experimentalPredictionMode` requires `ephemeral: true`"; "ephemeral child")]
#[test_case(false, true, "`experimentalDisablePredictionMcp` requires `experimentalPredictionMode: true`"; "MCP disablement requires prediction mode")]
#[tokio::test]
async fn inheriting_fork_rejects_invalid_prediction_flags(
    prediction_mode: bool,
    disable_mcp: bool,
    expected_error: &str,
) -> Result<()> {
    let codex_home = TempDir::new()?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let fork_id = mcp
        .send_thread_fork_request(ThreadForkParams {
            thread_id: "not-loaded".into(),
            experimental_prediction_mode: prediction_mode,
            experimental_disable_prediction_mcp: disable_mcp,
            ..Default::default()
        })
        .await?;
    let error = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_error_message(RequestId::Integer(fork_id)),
    )
    .await??;
    assert_eq!(error.error.message, expected_error);
    Ok(())
}

#[tokio::test]
async fn inheriting_fork_rejects_configuration_overrides() -> Result<()> {
    let codex_home = TempDir::new()?;
    let mut mcp = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    for (key, value) in [
        ("model", json!("other-model")),
        ("modelProvider", json!("other-provider")),
        ("serviceTier", Value::Null),
        ("cwd", json!(codex_home.path())),
        ("runtimeWorkspaceRoots", json!([])),
        ("approvalPolicy", json!("never")),
        ("approvalsReviewer", json!("user")),
        ("sandbox", json!("read-only")),
        ("permissions", json!(":read-only")),
        ("baseInstructions", json!("override")),
        ("developerInstructions", json!("override")),
        ("config", json!({"model": "other-model"})),
        ("config", json!({"model_reasoning_effort": "low"})),
    ] {
        let mut params = json!({
            "threadId": "not-loaded", "experimentalPredictionMode": true, "ephemeral": true,
        });
        params[key] = value;
        let request = mcp.send_raw_request("thread/fork", Some(params)).await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            mcp.read_stream_until_error_message(RequestId::Integer(request)),
        )
        .await??;
        assert_eq!(
            error.error.message,
            "`experimentalPredictionMode` cannot be combined with configuration overrides",
            "override: {key}"
        );
    }
    Ok(())
}
