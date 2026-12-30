use super::*;
use crate::CodexThread;
use crate::StateDbHandle;
use crate::ThreadManager;
use crate::agent::agent_status_from_event;
use crate::agent::api::AgentControl;
use crate::agent::api::AgentInfo;
use crate::agent::api::AgentInput;
use crate::agent::api::AgentTarget;
use crate::agent::api::SendRequest;
use crate::agent::api::SpawnRequest;
use crate::agent::next_thread_spawn_depth;
use crate::agent::types::AgentMessage;
use crate::agent::types::LiveAgent;
use crate::agent::types::MessageDeliveryMode;
use crate::agent::types::ResolvedMultiAgentV2UsageHints;
use crate::agent::types::SpawnAgentForkMode;
use crate::agent::types::SpawnAgentOptions;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::agent_communication::SamplingPredecessor;
use crate::config::AgentRoleConfig;
use crate::config::Config;
use crate::config::ConfigBuilder;
use crate::context::BaseInstructionsFragment;
use crate::context::ContextualUserFragment;
use crate::context::ManagedDeveloperInstructions;
use crate::context::ModelInstructions;
use crate::context::MultiAgentRoleInstructions;
use crate::context::SubagentNotification;
use crate::context::world_state::IncrementalToolsUpdate;
use crate::init_state_db;
use crate::session::SessionSettingsUpdate;
use crate::session::step_context::StepContext;
use crate::session::step_settings::StepSettingsUpdate;
use crate::session::tests::update_selected_settings_for_test;
use crate::state::ActiveTurn;
use crate::thread_manager::StartThreadOptions;
use crate::tools::context::ToolCallSource;
use crate::tools::context::ToolInvocation;
use crate::tools::context::ToolPayload;
use crate::tools::handlers::multi_agents_common::thread_spawn_source;
use crate::tools::handlers::multi_agents_v2::SendMessageHandler;
use crate::tools::registry::ToolExecutor;
use assert_matches::assert_matches;
use codex_config::types::McpServerConfig;
use codex_config::types::McpServerTransportConfig;
use codex_extension_api::ExtensionDataInit;
use codex_extension_api::Instructions;
use codex_extension_api::LoadInstructionsFuture;
use codex_extension_api::LoadedUserInstructions;
use codex_extension_api::ThreadInstructionsProvider;
use codex_extension_api::UserInstructionsProvider;
use codex_extension_api::empty_extension_registry;
use codex_features::Feature;
use codex_history::CompactedItem;
use codex_history::InitialHistory;
use codex_history::ResumedHistory;
use codex_history::RolloutItem;
use codex_login::AuthManager;
use codex_login::CodexAuth;
use codex_models_manager::manager::ModelCatalogSettings;
use codex_models_manager::model_info::model_info_from_slug;
use codex_prompts::ResolvedIncrementalToolMessages;
use codex_protocol::AgentPath;
use codex_protocol::RequestCountry;
use codex_protocol::ResponseItemId;
use codex_protocol::capabilities::CapabilityRootLocation;
use codex_protocol::capabilities::SelectedCapabilityRoot;
use codex_protocol::config_types::ApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::ServiceTier;
use codex_protocol::config_types::Settings;
use codex_protocol::error::AgentErrorContext;
use codex_protocol::error::CodexErrKind;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::mcp::ClientMcpExtensions;
use codex_protocol::mcp::OPENAI_FORM_EXTENSION_ID;
use codex_protocol::models::AgentMessageInputContent;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use codex_protocol::models::FunctionCallOutputPayload;
use codex_protocol::models::InternalChatMessageMetadataPassthrough;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::openai_models::ModelsResponse;
use codex_protocol::openai_models::ReasoningEffort;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::ErrorEvent;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::SegmentPreviousTurnSettings;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadGoal;
use codex_protocol::protocol::ThreadGoalStatus;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsOverrides;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TokenUsage;
use codex_protocol::protocol::TokenUsageRecord;
use codex_protocol::protocol::TurnAbortReason;
use codex_protocol::protocol::TurnAbortedEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnEnvironmentRequests;
use codex_protocol::protocol::TurnEnvironmentSelection;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::WorldStateItem;
use codex_protocol_test_support::ContentItemTestExt;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::RolloutRecorder;
use codex_state::DirectionalThreadSpawnEdgeStatus;
use codex_thread_context_ids_test_support::thread_context_ids;
use codex_thread_store::AppendThreadItemsParams;
use codex_thread_store::ArchiveThreadParams;
use codex_thread_store::CreateThreadParams;
use codex_thread_store::FreezeRolloutSegmentParams;
use codex_thread_store::InMemoryThreadStore;
use codex_thread_store::InheritedHistoryVisibility;
use codex_thread_store::LoadThreadHistoryParams;
use codex_thread_store::LocalThreadStore;
use codex_thread_store::LocalThreadStoreConfig;
use codex_thread_store::PersistContext;
use codex_thread_store::ThreadPersistenceMetadata;
use codex_thread_store::ThreadPersistenceMode;
use codex_thread_store::ThreadStore;
use codex_utils_path_uri::PathUri;
use core_test_support::responses::assert_parent_turn;
use core_test_support::responses::assert_root_turn;
use core_test_support::responses::ev_completed;
use core_test_support::responses::ev_function_call_with_namespace;
use core_test_support::responses::ev_response_created;
use core_test_support::responses::mount_response_sequence;
use core_test_support::responses::mount_sse_once;
use core_test_support::responses::mount_sse_sequence;
use core_test_support::responses::sse;
use core_test_support::responses::sse_failed;
use core_test_support::responses::sse_response;
use core_test_support::responses::start_mock_server;
use core_test_support::responses::strip_response_item_ids;
use core_test_support::streaming_sse::StreamingSseChunk;
use core_test_support::streaming_sse::start_streaming_sse_server;
use futures::FutureExt;
use futures::StreamExt;
use pretty_assertions::assert_eq;
use serial_test::serial;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::future::Future;
use std::future::poll_fn;
use std::sync::RwLock;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use tempfile::TempDir;
use tokio::time::Duration;
use tokio::time::Instant;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use toml::Value as TomlValue;

#[path = "control/spawn_publication_tests.rs"]
mod spawn_publication;

#[path = "control/ownership_mail_tests.rs"]
mod ownership_mail_tests;

impl LocalAgentControl {
    async fn resume_agent_from_rollout(
        &self,
        config: Config,
        thread_id: ThreadId,
        source: SessionSource,
    ) -> CodexResult<ThreadId> {
        let session_id = self
            .resolve_agent_session_id(thread_id, /*resumed_meta*/ None)
            .await?
            .unwrap_or(self.session_id());
        self.runtime
            .control(session_id)
            .resume_owned_agent_from_rollout(config, thread_id, source)
            .await
    }

    /// Create a child fixture through the production spawn entry point.
    pub(crate) async fn spawn_agent_with_metadata(
        &self,
        config: Config,
        initial_input: Vec<ResolvedUserInput>,
        source: SessionSource,
        options: SpawnAgentOptions,
    ) -> CodexResult<LiveAgent> {
        let caller = source
            .parent_thread_id()
            .expect("child fixture has a parent");
        self.spawn(SpawnRequest {
            caller,
            config,
            input: AgentInput::UserInput(initial_input),
            source,
            options,
        })
        .await
        .map(|(agent, _)| agent)
    }
}

#[path = "control_metadata_tests.rs"]
mod metadata_tests;

#[path = "control_retirement_tests.rs"]
mod retirement_tests;

#[path = "control_retry_restoration_tests.rs"]
mod retry_restoration_tests;

#[path = "control_continuity_restoration_tests.rs"]
mod continuity_restoration_tests;

#[path = "control_request_restoration_tests.rs"]
mod request_restoration_tests;

async fn test_config_with_cli_overrides(
    cli_overrides: Vec<(String, TomlValue)>,
) -> (TempDir, Config) {
    let home = TempDir::new().expect("create temp dir");
    let config = test_config_for_home(home.path(), cli_overrides).await;
    (home, config)
}

async fn test_config_for_home(
    home: &std::path::Path,
    mut cli_overrides: Vec<(String, TomlValue)>,
) -> Config {
    cli_overrides.push((
        "model".to_string(),
        TomlValue::String("gpt-5.5".to_string()),
    ));
    // These fixtures use a dummy API key and the bundled catalog, not a discovery endpoint.
    cli_overrides.push((
        "features.api_key_model_discovery".to_string(),
        TomlValue::Boolean(false),
    ));
    ConfigBuilder::without_managed_config_for_tests()
        .codex_home(home.to_path_buf())
        .cli_overrides(cli_overrides)
        .build()
        .await
        .expect("load default test config")
}

async fn test_config() -> (TempDir, Config) {
    test_config_with_cli_overrides(Vec::new()).await
}

async fn create_active_thread_goal_for_test(
    state_db: &StateDbHandle,
    parent_thread_id: ThreadId,
    parent_session: &std::sync::Arc<crate::session::session::Session>,
    objective: &str,
) -> anyhow::Result<(String, ThreadGoal)> {
    let parent_metadata = codex_state::ThreadMetadataBuilder::new(
        parent_thread_id,
        parent_session
            .get_config()
            .await
            .codex_home
            .join(format!("{parent_thread_id}.jsonl"))
            .to_path_buf(),
        chrono::Utc::now(),
        SessionSource::Exec,
    )
    .build("openai");
    state_db.upsert_thread(&parent_metadata).await?;
    let state_goal = state_db
        .thread_goals()
        .replace_thread_goal(
            parent_thread_id,
            objective,
            codex_state::ThreadGoalStatus::Active,
            /*token_budget*/ None,
        )
        .await?;
    let protocol_goal = crate::goal_supervisor::protocol_goal_from_state(state_goal.clone());
    Ok((state_goal.goal_id, protocol_goal))
}

fn text_input(text: &str) -> Vec<ResolvedUserInput> {
    vec![ResolvedUserInput::Text {
        text: text.to_string(),
        text_elements: Vec::new(),
    }]
}

fn captured_op_matches(actual: &(ThreadId, Op), expected: &(ThreadId, Op)) -> bool {
    if actual.0 != expected.0 {
        return false;
    }
    match (&actual.1, &expected.1) {
        (
            Op::InterAgentCommunication {
                communication: actual,
                ..
            },
            Op::InterAgentCommunication {
                communication: expected,
                ..
            },
        ) => {
            let mut expected = expected.clone();
            if expected.id.is_none()
                && actual
                    .id
                    .as_deref()
                    .is_some_and(|id| id.starts_with("amsg_mail_"))
            {
                expected.id.clone_from(&actual.id);
            }
            actual == &expected
        }
        _ => false,
    }
}

fn rollout_response_item(item: ResponseItem) -> RolloutItem {
    RolloutItem::ResponseItem(item.into())
}

fn user_message(text: &str) -> ResponseItem {
    ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: "user".to_string(),
        content: vec![ContentItem::InputText {
            text: text.to_string(),
        }],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    }
}

fn assistant_message(text: &str, phase: Option<MessagePhase>) -> ResponseItem {
    ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: "assistant".to_string(),
        content: vec![ContentItem::OutputText {
            annotations: None,
            logprobs: None,
            text: text.to_string(),
        }],
        phase,
        internal_chat_message_metadata_passthrough: None,
    }
}

fn run_goal_supervisor_test<F, T>(name: &'static str, future: F) -> T
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let test_thread = std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build goal supervisor test runtime")
                .block_on(future)
        })
        .expect("spawn goal supervisor test thread");
    match test_thread.join() {
        Ok(result) => result,
        Err(err) => std::panic::resume_unwind(err),
    }
}

async fn spawned_thread_id_after(
    manager: &ThreadManager,
    before_thread_ids: &[ThreadId],
) -> ThreadId {
    let mut spawned_thread_ids = manager
        .list_thread_ids()
        .await
        .into_iter()
        .filter(|thread_id| !before_thread_ids.contains(thread_id))
        .collect::<Vec<_>>();
    spawned_thread_ids.sort_by_key(ToString::to_string);
    assert_eq!(
        spawned_thread_ids.len(),
        1,
        "spawn should add exactly one child thread"
    );
    spawned_thread_ids
        .pop()
        .expect("spawned thread id should be present")
}

fn goal_supervisor_continuity_from_history(
    history: &crate::context_manager::ContextManager,
) -> serde_json::Value {
    history
        .raw_items()
        .filter_map(|item| match item {
            ResponseItem::Message { content, .. } => {
                content.iter().find_map(|content| match content {
                    ContentItem::InputText { text } => text
                        .strip_prefix("# Goal Supervisor Continuity\n\n")
                        .and_then(|json| serde_json::from_str(json).ok()),
                    _ => None,
                })
            }
            _ => None,
        })
        .next_back()
        .expect("helper history should contain goal supervisor continuity")
}

async fn wait_for_turn_complete(thread: &CodexThread) {
    timeout(Duration::from_secs(5), async {
        loop {
            let event = thread
                .next_event()
                .await
                .expect("event channel should stay open");
            if matches!(event.msg, EventMsg::TurnComplete(_)) {
                break;
            }
        }
    })
    .await
    .expect("turn should complete");
}

fn request_tool_signatures(body: &serde_json::Value) -> std::collections::BTreeSet<String> {
    let mut signatures = std::collections::BTreeSet::new();
    let tools = body["tools"].as_array().expect("tools should be an array");
    for tool in tools {
        let tool_type = tool.get("type").and_then(serde_json::Value::as_str);
        let Some(name) = tool.get("name").and_then(serde_json::Value::as_str) else {
            continue;
        };
        if tool_type == Some("namespace") {
            let child_tools = tool
                .get("tools")
                .and_then(serde_json::Value::as_array)
                .expect("namespace tools should have child tools");
            for child_tool in child_tools {
                let child_name = child_tool
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .expect("child tool should have a name");
                signatures.insert(format!("{name}.{child_name}"));
            }
        } else {
            signatures.insert(name.to_string());
        }
    }
    signatures
}

#[test]
fn register_session_root_skips_threads_with_explicit_parent() {
    let control = LocalAgentControl::default();

    control
        .runtime
        .register_session_root(ThreadId::new(), Some(ThreadId::new()));

    assert_eq!(
        control
            .runtime
            .registry
            .agent_id_for_path(&AgentPath::root()),
        None
    );
}

#[test]
fn fork_previous_response_id_env_value_parses_truthy_values() {
    for value in ["1", "true", "TRUE", "yes", "on"] {
        assert!(
            fork_previous_response_id_value_enabled(value),
            "{value} should enable previous response forking"
        );
    }

    for value in ["", "0", "false", "off", "no", "enabled"] {
        assert!(
            !fork_previous_response_id_value_enabled(value),
            "{value} should not enable previous response forking"
        );
    }
}

#[tokio::test]
async fn goal_supervisor_helper_uses_full_history_fork_without_spawn_call_id() {
    let harness = AgentControlHarness::new().await;
    let mut parent_config = harness.config.clone();
    let _ = parent_config.features.enable(Feature::AgentPromptInjection);
    let _ = parent_config.features.enable(Feature::Goals);
    let _ = parent_config.features.enable(Feature::GoalSupervisor);
    let _ = parent_config.features.enable(Feature::MultiAgentV2);
    let parent = harness
        .manager
        .start_thread(StartThreadOptions::new(parent_config))
        .await
        .expect("start parent thread");
    parent
        .thread
        .session
        .inject_no_new_turn(vec![user_message("parent seed context")], None)
        .await;
    parent.thread.ensure_rollout_materialized().await;
    parent
        .thread
        .flush_rollout()
        .await
        .expect("parent rollout should flush");
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires state db");
    let (_goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent.thread_id,
        &parent.thread.session,
        "Ship the active user goal.",
    )
    .await
    .expect("active goal should persist");

    let helper_thread_id =
        crate::goal_supervisor::spawn_supervisor_helper_for_test(&parent.thread.session, &goal)
            .await
            .expect("goal supervisor helper should spawn without a parent tool-call id");
    let helper_thread = harness
        .manager
        .get_thread(helper_thread_id)
        .await
        .expect("supervisor helper should be registered");
    wait_for_recorded_user_message(helper_thread.as_ref(), "# Goal Supervisor Assignment").await;
    assert_eq!(
        helper_thread.session.prompt_cache_key(),
        parent.thread.session.prompt_cache_key(),
        "supervisor helper should retain the parent prompt-cache identity"
    );

    let helper_history = helper_thread.session.clone_history().await;
    assert!(
        history_contains_text(helper_history.raw_items(), "parent seed context"),
        "supervisor helper should inherit the parent conversation prefix"
    );
    let supervisor_prompt =
        crate::session::load_supervisor_agent_prompt(&harness.config.codex_home).await;
    assert_eq!(
        helper_history
            .raw_items()
            .filter(|item| {
                matches!(
                    item,
                    ResponseItem::Message { role, content, .. }
                        if role == "developer"
                            && content.iter().any(|content_item| matches!(
                                content_item,
                                ContentItem::InputText { text } if text == &supervisor_prompt
                            ))
                )
            })
            .count(),
        1,
        "supervisor role prompt should be installed exactly once"
    );
    for item in helper_history.raw_items() {
        if let ResponseItem::Message { content, .. } = item {
            for part in content {
                if let ContentItem::InputText { text } | ContentItem::OutputText { text, .. } = part
                    && text.contains("# Goal Supervisor Assignment")
                {
                    assert!(
                        !text.contains(&supervisor_prompt),
                        "assignment must not duplicate the supervisor role prompt"
                    );
                }
            }
        }
    }
    assert!(
        history_contains_text(helper_history.raw_items(), "# Goal Supervisor Continuity"),
        "supervisor helper should receive persisted goal continuity"
    );
    assert!(helper_history.raw_items().any(|item| matches!(
        item,
        ResponseItem::FunctionCall { name, call_id, .. }
            if name == "list_agents" && call_id == SUPERVISOR_BOOT_LIST_AGENTS_CALL_ID
    )));

    assert!(history_contains_text(
        helper_history.raw_items(),
        "# Goal Supervisor Assignment"
    ));
    assert!(history_contains_text(
        helper_history.raw_items(),
        "Ship the active user goal."
    ));
}

fn spawn_agent_call(call_id: &str) -> ResponseItem {
    ResponseItem::FunctionCall {
        status: None,
        encrypted_content: None,
        id: None,
        name: "spawn_agent".to_string(),
        namespace: None,
        arguments: "{}".to_string(),
        call_id: call_id.to_string(),
        encrypted_function_args: None,
        internal_chat_message_metadata_passthrough: None,
    }
}

struct AgentControlHarness {
    _home: TempDir,
    config: Config,
    state_db: Option<StateDbHandle>,
    manager: ThreadManager,
    control: LocalAgentControl,
}

impl AgentControlHarness {
    async fn new() -> Self {
        let (home, config) = test_config().await;
        Self::new_with_config(home, config).await
    }

    async fn new_with_multi_agent_v1() -> Self {
        let (home, mut config) = test_config().await;
        let _ = config.features.disable(Feature::MultiAgentV2);
        Self::new_with_config(home, config).await
    }

    async fn new_with_config(home: TempDir, config: Config) -> Self {
        let state_db = init_state_db(&config).await;
        let manager = ThreadManager::with_models_provider_home_and_state_for_tests(
            CodexAuth::from_api_key("dummy"),
            config.model_provider.clone(),
            config.codex_home.to_path_buf(),
            std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
            state_db.clone(),
        );
        let control = manager.agent_control();
        Self {
            _home: home,
            config,
            state_db,
            manager,
            control,
        }
    }

    async fn new_without_state_db() -> Self {
        let (home, config) = test_config().await;
        let manager = ThreadManager::with_models_provider_home_and_state_for_tests(
            CodexAuth::from_api_key("dummy"),
            config.model_provider.clone(),
            config.codex_home.to_path_buf(),
            std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
            /*state_db*/ None,
        );
        let control = manager.agent_control();
        Self {
            _home: home,
            config,
            state_db: None,
            manager,
            control,
        }
    }

    async fn start_thread(&self) -> (ThreadId, Arc<CodexThread>) {
        let new_thread = self
            .manager
            .start_thread(StartThreadOptions::new(self.config.clone()))
            .await
            .expect("start thread");
        (new_thread.thread_id, new_thread.thread)
    }

    async fn start_paginated_thread(&self) -> (ThreadId, Arc<CodexThread>) {
        let new_thread = self
            .manager
            .start_thread(StartThreadOptions {
                history_mode: Some(ThreadHistoryMode::Paginated),
                environments: Some(Vec::new()),
                ..StartThreadOptions::new(self.config.clone())
            })
            .await
            .expect("start paginated thread");
        (new_thread.thread_id, new_thread.thread)
    }

    async fn spawn_anonymous_child(
        &self,
        parent_thread_id: ThreadId,
        options: SpawnAgentOptions,
    ) -> ThreadId {
        self.control
            .spawn_agent_with_metadata(
                self.config.clone(),
                text_input("child task"),
                SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                    parent_thread_id,
                    depth: 1,
                    agent_path: None,
                    agent_nickname: None,
                    agent_role: None,
                }),
                options,
            )
            .await
            .expect("child spawn should succeed")
            .thread_id
    }
}

/// A fresh child inherits both the retained audio reference and its review evidence.
#[tokio::test]
async fn fresh_child_retains_the_transcript_with_an_inherited_tool_recording() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent) = harness.start_thread().await;
    let turn = parent.session.new_default_turn().await;
    let file_id = "file_parent_recording";
    let item = serde_json::from_value(serde_json::json!({
        "type": "function_call_output",
        "name": "recording",
        "output": [{ "type": "input_audio", "file_id": file_id }],
    }))
    .expect("tool output");
    let mut envelope = codex_history::ResponseItemEnvelope::new(item);
    let metadata = envelope.metadata.get_or_insert_default();
    metadata.retain_in_children = Some(true);
    metadata.history_truncation_token_limit = Some(50);
    metadata.tool_audio_budget_applied = true;
    metadata.file_audio_transcripts.insert(
        file_id.to_owned(),
        Arc::from("Speech from the retained recording."),
    );
    parent
        .session
        .record_annotated_conversation_items(turn.as_ref(), turn.model_info(), vec![envelope])
        .await;

    let child = harness
        .manager
        .start_thread(StartThreadOptions {
            session_source: Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start fresh child");

    let history = child.thread.session.clone_history().await;
    let inherited = history
        .annotated_items()
        .iter()
        .find(|item| item.child_retention() == Some(true))
        .expect("recorded inherited tool result");
    assert_eq!(
        inherited.item.file_audio_ids().next().map(String::as_str),
        Some(file_id)
    );
    let metadata = inherited.metadata.as_ref().expect("inherited metadata");
    assert!(metadata.tool_audio_budget_applied);
    assert_eq!(
        metadata
            .file_audio_transcripts
            .get(file_id)
            .map(AsRef::as_ref),
        Some("Speech from the retained recording."),
    );
}

struct EnvVarGuard {
    key: &'static str,
    original: Option<OsString>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &OsStr) -> Self {
        let original = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, original }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.original {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn assert_goal_supervisor_boot_history<'a>(
    history: impl Clone + IntoIterator<Item = &'a ResponseItem>,
    supervisor_prompt: &str,
    generic_subagent_hint: &str,
) {
    assert!(
        history_contains_text(history.clone(), "parent seed context"),
        "goal supervisor helper should inherit the parent conversation prefix"
    );
    let supervisor_prompt_count = history
        .clone()
        .into_iter()
        .filter(|item| {
            matches!(
                item,
                ResponseItem::Message { role, content, .. }
                    if role == "developer"
                        && content.iter().any(|content_item| matches!(
                            content_item,
                            ContentItem::InputText { text } if text == supervisor_prompt
                        ))
            )
        })
        .count();
    assert_eq!(
        supervisor_prompt_count, 1,
        "goal supervisor role prompt should be injected exactly once"
    );
    assert!(
        history_contains_text(history.clone(), "# Goal Supervisor Continuity"),
        "goal supervisor helper should receive durable continuity context"
    );
    assert!(
        history.clone().into_iter().any(|item| matches!(
            item,
            ResponseItem::FunctionCall { name, call_id, .. }
                if name == "list_agents" && call_id == "synthetic_supervisor_list_agents"
        )),
        "goal supervisor helper should receive a synthetic list_agents call"
    );
    assert!(
        history.clone().into_iter().any(|item| matches!(
            item,
            ResponseItem::FunctionCallOutput { call_id, .. }
                if call_id.as_deref() == Some("synthetic_supervisor_list_agents")
        )),
        "goal supervisor helper should receive the synthetic list_agents output"
    );
    assert!(
        !history_contains_text(history, generic_subagent_hint),
        "goal supervisor helper should not receive generic subagent usage guidance"
    );
}

#[test]
#[serial(fork_env)]
fn goal_supervisor_full_history_bootstrap_survives_cold_resume() {
    run_goal_supervisor_test(
        "goal_supervisor_full_history_bootstrap_survives_cold_resume",
        goal_supervisor_full_history_bootstrap_survives_cold_resume_inner(),
    );
}

async fn goal_supervisor_full_history_bootstrap_survives_cold_resume_inner() {
    const MATERIALIZE_EPHEMERAL_ROLLOUTS: &str = "CODEX_MATERIALIZE_EPHEMERAL_ROLLOUTS";
    const GENERIC_SUBAGENT_HINT: &str = "generic subagent guidance must not reach the supervisor";
    let _materialize_ephemeral_rollouts =
        EnvVarGuard::set(MATERIALIZE_EPHEMERAL_ROLLOUTS, OsStr::new("1"));

    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::AgentPromptInjection);
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    config.multi_agent_v2.subagent_usage_hint_text = Some(GENERIC_SUBAGENT_HINT.to_string());
    let harness = AgentControlHarness::new_with_config(home, config.clone()).await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .inject_no_new_turn(vec![user_message("parent seed context")], None)
        .await;
    parent_thread.ensure_rollout_materialized().await;
    parent_thread
        .flush_rollout()
        .await
        .expect("parent rollout should flush");

    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires state db");
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Ship the active user goal.",
    )
    .await
    .expect("active goal should persist");
    let before_thread_ids = harness.manager.list_thread_ids().await;

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await
    .expect("active goal should spawn a goal supervisor helper");

    let helper_thread_id = spawned_thread_id_after(&harness.manager, &before_thread_ids).await;
    let helper_thread = harness
        .manager
        .get_thread(helper_thread_id)
        .await
        .expect("goal supervisor helper should be registered");
    wait_for_recorded_user_message(helper_thread.as_ref(), "# Goal Supervisor Assignment").await;
    let helper_snapshot = helper_thread.config_snapshot().await;
    let helper_source = helper_snapshot.session_source.clone();
    let expected_path = AgentPath::root()
        .join(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME)
        .expect("canonical goal supervisor path");
    assert!(matches!(
        &helper_source,
        SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: source_parent_thread_id,
            agent_path: Some(agent_path),
            agent_role: Some(agent_role),
            ..
        }) if *source_parent_thread_id == parent_thread_id
            && agent_path == &expected_path
            && agent_role == crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME
    ));
    assert_eq!(
        helper_thread.session.prompt_cache_key(),
        parent_thread.session.prompt_cache_key(),
        "internal goal supervisor helper should reuse the parent prompt cache key"
    );

    let supervisor_prompt =
        crate::session::load_supervisor_agent_prompt(&harness.config.codex_home).await;
    let helper_history = helper_thread.session.clone_history().await;
    assert_goal_supervisor_boot_history(
        helper_history.raw_items(),
        &supervisor_prompt,
        GENERIC_SUBAGENT_HINT,
    );
    assert!(history_contains_text(
        helper_history.raw_items(),
        "# Goal Supervisor Assignment"
    ));
    assert!(history_contains_text(
        helper_history.raw_items(),
        "Ship the active user goal."
    ));
    assert!(
        history_text_match_count(helper_history.raw_items(), &supervisor_prompt) == 1,
        "role prompt should not be duplicated in the user assignment"
    );

    helper_thread
        .flush_rollout()
        .await
        .expect("materialized goal supervisor rollout should flush");
    assert!(
        helper_thread.rollout_path().is_some(),
        "debug materialization should give the ephemeral helper a durable rollout"
    );
    harness
        .control
        .shutdown_live_agent(helper_thread_id)
        .await
        .expect("goal supervisor helper should shut down before cold resume");

    let mut helper_config = config;
    helper_config.ephemeral = true;
    let resumed_helper_id = harness
        .control
        .resume_agent_from_rollout(helper_config, helper_thread_id, helper_source)
        .await
        .expect("materialized goal supervisor helper should cold resume");
    assert_eq!(resumed_helper_id, helper_thread_id);
    let resumed_helper = harness
        .manager
        .get_thread(resumed_helper_id)
        .await
        .expect("cold-resumed goal supervisor helper should be registered");
    assert!(resumed_helper.config_snapshot().await.ephemeral);
    let resumed_history = resumed_helper.session.clone_history().await;
    assert_goal_supervisor_boot_history(
        resumed_history.raw_items(),
        &supervisor_prompt,
        GENERIC_SUBAGENT_HINT,
    );
}

async fn persisted_originator(thread: &CodexThread) -> String {
    thread.ensure_rollout_materialized().await;
    thread
        .flush_rollout()
        .await
        .expect("thread rollout should flush");
    let stored_thread = thread
        .read_thread(
            /*include_archived*/ true, /*include_history*/ false,
        )
        .await
        .expect("thread should be readable");
    stored_thread
        .originator
        .expect("originator should be persisted")
}

fn has_subagent_notification<'a>(
    history_items: impl IntoIterator<Item = &'a ResponseItem>,
) -> bool {
    history_items.into_iter().any(|item| {
        let ResponseItem::Message { role, content, .. } = item else {
            return false;
        };
        if role != "user" {
            return false;
        }
        content.iter().any(|content_item| match content_item {
            ContentItem::InputText { text } | ContentItem::OutputText { text, .. } => {
                SubagentNotification::matches_text(text)
            }
            ContentItem::InputImage { .. } | ContentItem::InputAudio { .. } => false,
        })
    })
}

/// Returns true when any message item contains `needle` in a text span.
fn history_contains_text<'a>(
    history_items: impl IntoIterator<Item = &'a ResponseItem>,
    needle: &str,
) -> bool {
    history_items.into_iter().any(|item| {
        let ResponseItem::Message { content, .. } = item else {
            return false;
        };
        content.iter().any(|content_item| match content_item {
            ContentItem::InputText { text } | ContentItem::OutputText { text, .. } => {
                text.contains(needle)
            }
            ContentItem::InputImage { .. } | ContentItem::InputAudio { .. } => false,
        })
    })
}

async fn wait_for_recorded_user_message(thread: &CodexThread, needle: &str) -> String {
    timeout(Duration::from_secs(5), async {
        loop {
            let event = thread
                .next_event()
                .await
                .expect("event stream should stay open");
            if let EventMsg::ItemCompleted(ItemCompletedEvent {
                item: TurnItem::UserMessage(item),
                turn_id,
                ..
            }) = event.msg
                && item.content.iter().any(
                    |input| matches!(input, UserInput::Text { text, .. } if text.contains(needle)),
                )
            {
                return turn_id;
            }
        }
    })
    .await
    .expect("timed out waiting for user message recording")
}

fn history_text_match_count<'a>(
    history_items: impl IntoIterator<Item = &'a ResponseItem>,
    needle: &str,
) -> usize {
    history_items
        .into_iter()
        .filter(|item| {
            let ResponseItem::Message { content, .. } = item else {
                return false;
            };
            content.iter().any(|content_item| match content_item {
                ContentItem::InputText { text } | ContentItem::OutputText { text, .. } => {
                    text.contains(needle)
                }
                ContentItem::InputImage { .. } | ContentItem::InputAudio { .. } => false,
            })
        })
        .count()
}

fn history_contains_assistant_inter_agent_communication<'a>(
    history_items: impl IntoIterator<Item = &'a ResponseItem>,
    expected: &InterAgentCommunication,
) -> bool {
    history_items.into_iter().any(|item| {
        let ResponseItem::Message { role, content, .. } = item else {
            return false;
        };
        if role != "assistant" {
            return false;
        }
        content.iter().any(|content_item| match content_item {
            ContentItem::OutputText { text, .. } => {
                serde_json::from_str::<InterAgentCommunication>(text)
                    .ok()
                    .as_ref()
                    == Some(expected)
            }
            ContentItem::InputText { .. }
            | ContentItem::InputImage { .. }
            | ContentItem::InputAudio { .. } => false,
        })
    })
}

async fn wait_for_subagent_notification(parent_thread: &Arc<CodexThread>) -> bool {
    let wait = async {
        loop {
            let history = parent_thread.session.clone_history().await;
            if has_subagent_notification(history.raw_items()) {
                return true;
            }
            sleep(Duration::from_millis(25)).await;
        }
    };
    // CI can take several seconds to schedule the detached completion watcher,
    // especially on slower Windows runners.
    timeout(Duration::from_secs(10), wait).await.is_ok()
}

async fn wait_for_agent_status(
    control: &LocalAgentControl,
    thread_id: ThreadId,
    predicate: impl Fn(&AgentStatus) -> bool,
) {
    timeout(Duration::from_secs(10), async {
        loop {
            let status = control.get_status(thread_id).await;
            if predicate(&status) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("agent should reach the expected status");
}

async fn make_cold_multi_agent_v1_child(
    harness: &AgentControlHarness,
    parent_thread_id: ThreadId,
    agent_path: Option<AgentPath>,
) -> ThreadId {
    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            harness.config.clone(),
            text_input("initial v1 child task"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            }),
            SpawnAgentOptions {
                parent_thread_id: Some(parent_thread_id),
                ..Default::default()
            },
        )
        .await
        .expect("v1 child spawn should succeed")
        .thread_id;
    wait_for_agent_status(&harness.control, child_thread_id, |status| {
        matches!(status, AgentStatus::Completed(_))
    })
    .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("v1 child should be loaded before becoming cold");
    child_thread.ensure_rollout_materialized().await;
    child_thread
        .flush_rollout()
        .await
        .expect("v1 child rollout should flush");
    let lifecycle = harness
        .control
        .runtime
        .registry
        .agent_lifecycle(child_thread_id)
        .expect("v1 child should remain registered");
    lifecycle.wait_for_completion_watcher().await;
    child_thread
        .shutdown_and_wait()
        .await
        .expect("v1 child should shut down before cold reload");
    assert!(
        harness
            .manager
            .remove_thread(&child_thread_id)
            .await
            .is_some(),
        "v1 child should be removed from the live manager"
    );
    drop(child_thread);
    assert!(matches!(
        harness.manager.get_thread(child_thread_id).await,
        Err(err) if matches!(err.details(), CodexErrorDetails::ThreadNotFound(id) if *id == child_thread_id)
    ));
    child_thread_id
}

async fn persist_thread_for_tree_resume(thread: &Arc<CodexThread>, message: &str) {
    // These tests only need a durable resume fixture. Stop the child prompt
    // first so this marker records directly instead of waiting behind an
    // unrelated active turn.
    thread
        .session
        .abort_all_tasks(TurnAbortReason::Interrupted)
        .await;
    thread
        .inject_response_items(vec![user_message(message)])
        .await
        .expect("inject thread resume context");
    thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    thread
        .session
        .flush_rollout()
        .await
        .expect("test thread rollout should flush");
}

async fn persist_thread_environment_for_resume(
    thread: &Arc<CodexThread>,
    cwd: codex_utils_absolute_path::AbsolutePathBuf,
) -> codex_protocol::protocol::TurnEnvironmentSelection {
    let environment = codex_protocol::protocol::TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: codex_exec_server::LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: vec![PathUri::from_abs_path(&cwd)],
        config: codex_protocol::protocol::EnvironmentConfigState::FromThread,
    };
    // The settings acknowledgement follows interruption on the same submission queue.
    thread
        .submit(Op::Interrupt)
        .await
        .expect("interrupt the initial task before committing resume settings");
    thread
        .update_thread_settings(ThreadSettingsOverrides {
            environments: Some(TurnEnvironmentRequests::new(
                cwd.clone(),
                vec![codex_protocol::protocol::TurnEnvironmentRequest {
                    environment_id: environment.environment_id.clone(),
                    cwd: environment.cwd.clone(),
                    workspace_roots: environment.workspace_roots.clone(),
                    config: EnvironmentConfigState::FromThread,
                }],
            )),
            ..Default::default()
        })
        .await
        .expect("commit the environment through the submission loop");
    assert!(thread.session.active_turn.lock().await.is_none());
    assert_eq!(
        thread.environment_selections().await,
        vec![environment.clone()]
    );
    thread
        .session
        .try_ensure_rollout_materialized(PersistContext::Standard)
        .await
        .expect("materialize the resume fixture");
    thread
        .checkpoint_thread_settings()
        .await
        .expect("checkpoint committed settings");
    let history = RolloutRecorder::get_rollout_history(
        &thread.rollout_path().expect("checkpoint rollout path"),
    )
    .await
    .expect("independently read the committed checkpoint");
    let saved = history
        .get_rollout_items()
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(event),
                ..
            } => Some(&event.thread_settings),
            _ => None,
        })
        .expect("persisted thread settings");
    assert_eq!(saved.cwd, cwd);
    assert_eq!(
        saved.environments,
        Some(TurnEnvironmentSelections::new(cwd, vec![environment.clone()]).into())
    );
    environment
}

async fn wait_for_live_thread_spawn_children(
    control: &LocalAgentControl,
    parent_thread_id: ThreadId,
    expected_children: &[ThreadId],
) {
    let mut expected_children = expected_children.to_vec();
    expected_children.sort_by_key(std::string::ToString::to_string);

    timeout(Duration::from_secs(5), async {
        loop {
            let mut child_ids = control
                .runtime
                .open_thread_spawn_children(parent_thread_id)
                .await
                .expect("live child list should load")
                .into_iter()
                .map(|(thread_id, _)| thread_id)
                .collect::<Vec<_>>();
            child_ids.sort_by_key(std::string::ToString::to_string);
            if child_ids == expected_children {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected persisted child tree");
}

async fn assert_thread_not_loaded(manager: &ThreadManager, thread_id: ThreadId) {
    match manager.get_thread(thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(id) => assert_eq!(*id, thread_id),
            _ => panic!("expected ThreadNotFound, got {err:?}"),
        },
        Ok(_) => panic!("expected thread not to be loaded"),
    }
}

#[tokio::test]
async fn selected_v2_agent_metadata_uses_indexed_identity_without_reading_rollout() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _) = harness.start_thread().await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("metadata restoration requires state db");
    let indexed_thread_id = ThreadId::new();
    let indexed_path = AgentPath::root()
        .join("indexed_worker")
        .expect("indexed agent path");
    let source_path = AgentPath::root()
        .join("source_worker")
        .expect("source agent path");
    let malformed_rollout = harness.config.codex_home.join("malformed-rollout.jsonl");
    tokio::fs::write(&malformed_rollout, "not a rollout record\n")
        .await
        .expect("malformed rollout should exist");
    let source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: Some(source_path),
        agent_nickname: Some("source-name".to_string()),
        agent_role: Some("source-role".to_string()),
    });
    let builder = codex_state::ThreadMetadataBuilder::new(
        indexed_thread_id,
        malformed_rollout.to_path_buf(),
        chrono::Utc::now(),
        source,
    )
    .with_agent_path(Some(indexed_path.to_string()))
    .with_agent_nickname(Some("indexed-name".to_string()))
    .with_agent_role(Some("indexed-role".to_string()));
    state_db
        .upsert_thread(&builder.build("openai"))
        .await
        .expect("indexed metadata should persist");
    state_db
        .upsert_thread_spawn_edge(
            parent_thread_id,
            indexed_thread_id,
            DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("indexed spawn edge should persist");

    let anonymous_thread_id = ThreadId::new();
    let anonymous_rollout = harness.config.codex_home.join("anonymous-malformed.jsonl");
    tokio::fs::write(&anonymous_rollout, "not a rollout record\n")
        .await
        .expect("anonymous malformed rollout should exist");
    let anonymous_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: Some("anonymous-name".to_string()),
        agent_role: None,
    });
    let anonymous_metadata = codex_state::ThreadMetadataBuilder::new(
        anonymous_thread_id,
        anonymous_rollout.to_path_buf(),
        chrono::Utc::now(),
        anonymous_source,
    )
    .build("openai");
    state_db
        .upsert_thread(&anonymous_metadata)
        .await
        .expect("anonymous metadata should persist");
    state_db
        .upsert_thread_spawn_edge(
            parent_thread_id,
            anonymous_thread_id,
            DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("anonymous spawn edge should persist");

    harness
        .control
        .runtime
        .register_session_root(parent_thread_id, /*current_parent_thread_id*/ None);
    assert!(
        harness
            .control
            .runtime
            .registry
            .agent_metadata_for_thread(indexed_thread_id)
            .is_none()
    );
    harness
        .control
        .ensure_open_agent_known_by_id(parent_thread_id, indexed_thread_id)
        .await
        .expect("selected indexed agent should register lazily");

    let indexed_metadata = harness
        .control
        .runtime
        .registry
        .agent_metadata_for_thread(indexed_thread_id)
        .expect("indexed agent should be restored without reading its malformed rollout");
    assert_eq!(indexed_metadata.agent_path, Some(indexed_path));
    assert_eq!(indexed_metadata.agent_role.as_deref(), Some("indexed-role"));
    assert_eq!(
        indexed_metadata.agent_nickname.as_deref(),
        Some("indexed-name")
    );

    harness
        .control
        .ensure_open_agent_known_by_id(parent_thread_id, anonymous_thread_id)
        .await
        .expect("selected anonymous agent should register lazily");
    let anonymous_metadata = harness
        .control
        .runtime
        .registry
        .agent_metadata_for_thread(anonymous_thread_id)
        .expect("missing optional path and role should not require reading the rollout");
    assert_eq!(anonymous_metadata.agent_path, None);
    assert_eq!(anonymous_metadata.agent_role, None);
    assert_eq!(
        anonymous_metadata.agent_nickname.as_deref(),
        Some("anonymous-name")
    );
    assert_thread_not_loaded(&harness.manager, indexed_thread_id).await;
    assert_thread_not_loaded(&harness.manager, anonymous_thread_id).await;
}

#[tokio::test]
async fn send_input_errors_when_manager_dropped() {
    let control = LocalAgentControl::default();
    let err = control
        .send_input(ThreadId::new(), text_input("hello"), Default::default())
        .await
        .expect_err("send_input should fail without a manager");
    assert_eq!(
        err.to_string(),
        "unsupported operation: thread manager dropped"
    );
}

#[tokio::test]
async fn get_status_returns_not_found_without_manager() {
    let control = LocalAgentControl::default();
    let got = control.get_status(ThreadId::new()).await;
    assert_eq!(got, AgentStatus::NotFound);
}

#[tokio::test]
async fn list_agents_pages_are_byte_bounded_and_complete() {
    let harness = AgentControlHarness::new().await;
    let (root_thread_id, _) = harness.start_thread().await;
    harness
        .control
        .runtime
        .register_session_root(root_thread_id, /*current_parent_thread_id*/ None);

    let mut expected_ids = Vec::new();
    for index in 0..60 {
        let thread_id = ThreadId::new();
        expected_ids.push(thread_id);
        let agent_path = if index == 0 {
            Some(
                AgentPath::from_string(format!(
                    "/root/{}",
                    "legacy".repeat(LIST_AGENTS_MAX_SERIALIZED_BYTES)
                ))
                .expect("legacy overlong path"),
            )
        } else {
            Some(
                AgentPath::root()
                    .join(format!("worker_{index:02}").as_str())
                    .expect("agent path"),
            )
        };
        let metadata = AgentMetadata {
            agent_id: Some(thread_id),
            parent_thread_id: Some(root_thread_id),
            agent_path,
            last_task_message: Some("x".repeat(4096)),
            ..Default::default()
        };
        harness
            .control
            .runtime
            .registry
            .reserve_spawn_slot(/*max_threads*/ None)
            .expect("spawn slot")
            .commit(metadata);
        harness
            .control
            .runtime
            .registry
            .agent_lifecycle(thread_id)
            .expect("registered agent lifecycle")
            .remember_cold_terminal_status(
                if index % 2 == 0 {
                    AgentStatus::Completed(Some("done".repeat(4096)))
                } else {
                    AgentStatus::Errored("error".repeat(4096))
                },
                /*visible_when_cold*/ true,
            );
    }

    let dynamic_control: &dyn AgentControl = &harness.control;
    let loaded_agents = dynamic_control
        .list(
            root_thread_id,
            /*parent*/ None,
            &SessionSource::Cli,
            /*path_prefix*/ None,
        )
        .await
        .expect("dynamic list should return only loaded runtimes");
    assert_eq!(
        loaded_agents
            .iter()
            .map(|agent| agent.thread_id)
            .collect::<Vec<_>>(),
        vec![root_thread_id],
    );
    let mut canonical_ids = dynamic_control
        .list_canonical(
            root_thread_id,
            /*parent*/ None,
            &SessionSource::Cli,
            /*path_prefix*/ None,
        )
        .await
        .expect("canonical list should include loaded and cold agents")
        .into_iter()
        .map(|agent| agent.agent_id)
        .collect::<Vec<_>>();
    let mut expected_canonical_ids = expected_ids.clone();
    expected_canonical_ids.push(root_thread_id);
    canonical_ids.sort_by_key(ToString::to_string);
    expected_canonical_ids.sort_by_key(ToString::to_string);
    assert_eq!(canonical_ids, expected_canonical_ids);

    let mut cursor = None;
    let mut actual_ids = Vec::new();
    let mut first_page = None;
    loop {
        let page = harness
            .control
            .list_agents_page(
                &SessionSource::Cli,
                /*path_prefix*/ None,
                cursor.as_deref(),
                Some(LIST_AGENTS_MAX_LIMIT),
            )
            .await
            .expect("list_agents page");
        assert!(
            serde_json::to_vec(&page).expect("serialize page").len()
                <= LIST_AGENTS_MAX_SERIALIZED_BYTES
        );
        assert_eq!(page.total_count, expected_ids.len());
        assert!(page.agents.iter().all(|agent| {
            agent
                .last_task_message
                .as_ref()
                .is_none_or(|message| message.len() <= LIST_AGENTS_TASK_PREVIEW_BYTES)
        }));
        assert!(page.agents.iter().all(|agent| match &agent.agent_status {
            AgentStatus::Completed(Some(message)) | AgentStatus::Errored(message) => {
                message.len() <= 1024
            }
            AgentStatus::Completed(None)
            | AgentStatus::PendingInit
            | AgentStatus::Running
            | AgentStatus::Interrupted
            | AgentStatus::Shutdown
            | AgentStatus::NotFound => true,
        }));
        first_page.get_or_insert_with(|| page.clone());
        actual_ids.extend(page.agents.into_iter().map(|agent| agent.agent_id));
        let Some(next_cursor) = page.next_cursor else {
            break;
        };
        cursor = Some(next_cursor);
    }

    expected_ids.sort_by_key(ToString::to_string);
    actual_ids.sort_by_key(ToString::to_string);
    assert_eq!(actual_ids, expected_ids);

    let page = first_page.expect("list_agents should return a first page");
    let synthetic_items = synthetic_supervisor_list_agents_items(page.clone());
    let [
        RolloutItem::ResponseItem(call),
        RolloutItem::ResponseItem(result),
    ] = synthetic_items.as_slice()
    else {
        panic!("supervisor boot context should contain one list_agents call and output");
    };
    let ResponseItem::FunctionCall { arguments, .. } = &call.item else {
        panic!("supervisor boot context should start with list_agents");
    };
    let ResponseItem::FunctionCallOutput { output, .. } = &result.item else {
        panic!("supervisor boot context should contain list_agents output");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(arguments.as_str())
            .expect("list_agents arguments"),
        serde_json::json!({ "limit": LIST_AGENTS_MAX_LIMIT })
    );
    let output = output
        .text_content()
        .expect("synthetic list_agents output should be text");
    assert!(output.len() <= LIST_AGENTS_MAX_SERIALIZED_BYTES);
    let synthetic_page: ListedAgentsPage =
        serde_json::from_str(output).expect("synthetic list_agents page");
    assert_eq!(synthetic_page, page);
    assert!(!synthetic_page.agents.is_empty());
    assert!(synthetic_page.agents.len() <= LIST_AGENTS_MAX_LIMIT);
    assert!(synthetic_page.next_cursor.is_some());
    assert_eq!(synthetic_page.total_count, expected_ids.len());
    assert_eq!(
        harness.manager.list_thread_ids().await,
        vec![root_thread_id]
    );
}

#[tokio::test]
async fn on_event_updates_status_from_task_started() {
    let status = agent_status_from_event(&EventMsg::TurnStarted(TurnStartedEvent {
        turn_attribution: None,
        turn_id: "turn-1".to_string(),
        client_turn_id: None,
        root_turn_id: None,
        trace_id: None,
        started_at: None,
        model_context_window: None,
        collaboration_mode_kind: ModeKind::Default,
    }));
    assert_eq!(status, Some(AgentStatus::Running));
}

#[tokio::test]
async fn on_event_updates_status_from_task_complete() {
    for (error, expected) in [
        (None, AgentStatus::Completed(Some("done".to_string()))),
        (
            Some(ErrorEvent {
                misalignment: None,
                message: "denied".to_string(),
                codex_error_info: None,
            }),
            AgentStatus::Errored("denied".to_string()),
        ),
    ] {
        let status = agent_status_from_event(&EventMsg::TurnComplete(TurnCompleteEvent {
            root_turn_id: None,
            turn_id: "turn-1".to_string(),
            client_turn_id: None,
            started_at: None,
            last_agent_message: Some("done".to_string()),
            error,
            completed_at: None,
            duration_ms: None,
            time_to_first_token_ms: None,
        }));
        assert_eq!(status, Some(expected));
    }
}

#[tokio::test]
async fn on_event_updates_status_from_failed_task_complete() {
    let status = agent_status_from_event(&EventMsg::TurnComplete(TurnCompleteEvent {
        client_turn_id: None,
        root_turn_id: None,
        turn_id: "turn-1".to_string(),
        started_at: None,
        last_agent_message: None,
        error: Some(ErrorEvent {
            misalignment: None,
            message: "boom".to_string(),
            codex_error_info: None,
        }),
        completed_at: None,
        duration_ms: None,
        time_to_first_token_ms: None,
    }));
    assert_eq!(status, Some(AgentStatus::Errored("boom".to_string())));
}

#[tokio::test]
async fn on_event_updates_status_from_error() {
    let status = agent_status_from_event(&EventMsg::Error(ErrorEvent {
        misalignment: None,
        message: "boom".to_string(),
        codex_error_info: None,
    }));

    let expected = AgentStatus::Errored("boom".to_string());
    assert_eq!(status, Some(expected));
}

#[tokio::test]
async fn on_event_updates_status_from_turn_aborted() {
    let status = agent_status_from_event(&EventMsg::TurnAborted(TurnAbortedEvent {
        root_turn_id: None,
        turn_id: Some("turn-1".to_string()),
        client_turn_id: None,
        started_at: None,
        reason: TurnAbortReason::Interrupted,
        error: None,
        completed_at: None,
        duration_ms: None,
    }));

    let expected = AgentStatus::Interrupted;
    assert_eq!(status, Some(expected));
}

#[tokio::test]
async fn on_event_updates_status_from_shutdown_complete() {
    let status = agent_status_from_event(&EventMsg::ShutdownComplete);
    assert_eq!(status, Some(AgentStatus::Shutdown));
}

#[tokio::test]
async fn live_subagent_limit_controls_execution_and_residency_capacity() {
    let mut harness = AgentControlHarness::new().await;
    harness
        .config
        .multi_agent_v2
        .max_concurrent_threads_per_session = 2;
    harness
        .control
        .runtime
        .agent_execution_limiter
        .initialize(/*max_threads*/ 1);
    let source = SessionSource::SubAgent(SubAgentSource::Other("worker".to_string()));
    let running = harness
        .control
        .execution_guard(MultiAgentVersion::V2, &source);
    let execution_error = harness
        .control
        .ensure_execution_capacity(MultiAgentVersion::V2, &source)
        .expect_err("running turn fills execution capacity");
    let state = harness.control.runtime.upgrade().unwrap();
    let membership = harness.control.runtime.admit_start().unwrap();
    let first = harness
        .control
        .reserve_agent_residency_slot(
            &state,
            &harness.config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("first pending resident fits");
    let residency_error = match harness
        .control
        .reserve_agent_residency_slot(
            &state,
            &harness.config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
    {
        Ok(_) => panic!("pending resident fills residency capacity"),
        Err(err) => err,
    };
    assert_eq!(
        [execution_error, residency_error].map(|err| (
            err.agent_context(),
            CodexErrKind::from(&err),
            err.to_string(),
        )),
        [
            (
                Some(AgentErrorContext::ExecutionCapacity),
                CodexErrKind::AgentLimitReached,
                "agent thread limit reached".to_string()
            ),
            (
                Some(AgentErrorContext::ResidencyCapacity),
                CodexErrKind::AgentLimitReached,
                "agent thread limit reached".to_string()
            ),
        ],
    );

    first.commit();
    let runtime = harness.control.runtime.clone();
    runtime.set_subagent_limit(/*limit*/ 2).unwrap();
    let pending = harness
        .control
        .reserve_agent_residency_slot(
            &state,
            &harness.config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("a second resident slot is available");
    assert!(runtime.set_subagent_limit(/*limit*/ 1).is_err());
    harness
        .control
        .ensure_execution_capacity(MultiAgentVersion::V3, &source)
        .expect("the rejected change leaves room for a second worker");
    drop(pending);
    runtime.set_subagent_limit(/*limit*/ 1).unwrap();
    assert!(
        harness
            .control
            .ensure_execution_capacity(MultiAgentVersion::V2, &source)
            .is_err()
    );
    drop(running);
    harness
        .control
        .ensure_execution_capacity(MultiAgentVersion::V2, &source)
        .expect("execution capacity released");
}

#[tokio::test]
async fn spawn_failure_context_survives_manager_and_fork_errors() {
    let harness = AgentControlHarness::new().await;
    let manager_error = LocalAgentControl::default()
        .spawn_agent(
            harness.config.clone(),
            text_input("hello"),
            /*session_source*/ None,
        )
        .await
        .expect_err("missing manager");
    let fork_error = harness
        .control
        .spawn_agent_internal(
            harness.config.clone(),
            spawn::SpawnInitialInput::UserInput(text_input("hello")),
            Some(SessionSource::SubAgent(SubAgentSource::Other(
                "worker".to_string(),
            ))),
            SpawnAgentOptions {
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await
        .expect_err("fork requires a parent spawn call id");
    assert_eq!(
        [manager_error, fork_error].map(|err| (err.agent_context(), CodexErrKind::from(&err))),
        [
            (
                Some(AgentErrorContext::ManagerUnavailable),
                CodexErrKind::UnsupportedOperation
            ),
            (Some(AgentErrorContext::ForkHistory), CodexErrKind::Fatal),
        ],
    );
}

#[tokio::test]
async fn spawn_failure_context_preserves_shutdown_during_child_startup() {
    let harness = AgentControlHarness::new().await;
    let state = harness.control.runtime.upgrade().expect("live manager");
    let parent_id = ThreadId::new();
    let spawn = harness.control.spawn_agent(
        harness.config.clone(),
        text_input("hello"),
        Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: parent_id,
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: None,
        })),
    );
    tokio::pin!(spawn);
    let shutdown = {
        // Block parent lookup after outer admission. Poll synchronously so the guard
        // never crosses an await, including the one hidden inside futures::poll!.
        let _threads = state.threads.write().await;
        assert!(
            spawn
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        harness.control.runtime.request_shutdown()
    };
    let error = spawn
        .await
        .expect_err("child admission must reject shutdown");
    assert_eq!(
        (
            error.agent_context(),
            CodexErrKind::from(&error),
            error.to_string(),
        ),
        (
            Some(AgentErrorContext::RuntimeShutdown),
            CodexErrKind::InvalidRequest,
            "agent runtime is shutting down".to_string(),
        ),
    );
    shutdown
        .wait()
        .await
        .expect("spawn releases its membership");
    let closed_children = harness
        .state_db
        .as_ref()
        .expect("manager should retain state db")
        .list_thread_spawn_children_with_status(
            parent_id,
            codex_state::DirectionalThreadSpawnEdgeStatus::Closed,
        )
        .await
        .expect("closed child edges should load");
    assert_eq!(
        closed_children.len(),
        1,
        "failed startup closes its published edge"
    );
    assert_thread_not_loaded(&harness.manager, closed_children[0]).await;
}

#[tokio::test]
async fn cancelled_spawn_after_input_admission_discards_child() {
    let mut harness = AgentControlHarness::new().await;
    harness
        .config
        .features
        .enable(Feature::MultiAgentV2)
        .unwrap();
    harness
        .config
        .multi_agent_v2
        .max_concurrent_threads_per_session = 3;
    let state = harness.control.runtime.upgrade().expect("live manager");
    let parent_id = ThreadId::new();
    let mut spawn = harness.control.spawn(SpawnRequest {
        caller: parent_id,
        config: harness.config.clone(),
        input: AgentInput::UserInput(text_input("child task")),
        source: SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: parent_id,
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: None,
        }),
        options: SpawnAgentOptions::default(),
    });
    let child = poll_fn(|cx| {
        assert!(spawn.as_mut().poll(cx).is_pending());
        let threads = state.threads.state.try_read().expect("uncontended manager");
        // On this single-thread runtime the session loop cannot consume the first
        // input until this poll returns. Leave spawn waiting for its admission reply.
        match threads
            .threads
            .values()
            .find(|thread| !thread.io.tx_sub.is_empty())
        {
            Some(child) => Poll::Ready(Arc::clone(child)),
            None => Poll::Pending,
        }
    })
    .await;
    let child_id = child.session.thread_id();
    // This no-op goes through the same FIFO submission loop. Its receipt proves the
    // earlier input has been admitted, without polling the spawn future again.
    child
        .update_thread_settings(ThreadSettingsOverrides::default())
        .await
        .expect("input admission completed before the settings barrier");
    {
        // A delivery can pin the published child before spawn returns.
        let _pin = harness
            .control
            .runtime
            .pin_v2_residency(&child)
            .await
            .expect("pin published child")
            .expect("V2 worker has a residency pin");
        let membership = harness.control.runtime.admit_start().unwrap();
        harness
            .control
            .reserve_agent_residency_slot(
                &state,
                &harness.config,
                MultiAgentVersion::V2,
                &membership,
                ThreadId::new(),
                /*protected_thread_id*/ None,
            )
            .await
            .expect("the first delivery and the spawn reservation count the same worker");
    }
    {
        // Only the final status lookup now needs the manager lock. Cancel there,
        // after input admission but before the backend can return its receipt.
        let _threads = state.threads.write().await;
        assert!(
            spawn
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(spawn);
        // Cleanup is waiting for the registry lock and still owns the slot.
        assert!(
            harness
                .control
                .runtime
                .check_subagent_limit(/*limit*/ 0)
                .is_err()
        );
    }
    assert!(
        harness.control.get_agent_metadata(child_id).is_none(),
        "cancelled spawn must not leave an accepted child registered"
    );
    child.wait_until_terminated().await;
    assert_thread_not_loaded(&harness.manager, child_id).await;
    harness
        .control
        .runtime
        .request_shutdown()
        .wait()
        .await
        .expect("provisional cleanup releases tree membership");
    harness
        .control
        .runtime
        .check_subagent_limit(/*limit*/ 0)
        .expect("the cancelled worker no longer occupies a slot");
    assert_eq!(
        harness
            .state_db
            .as_ref()
            .expect("manager should retain state db")
            .list_thread_spawn_children_with_status(
                parent_id,
                codex_state::DirectionalThreadSpawnEdgeStatus::Closed,
            )
            .await
            .expect("closed child edge should load"),
        vec![child_id],
        "cancelled startup must close its published edge"
    );
}

#[tokio::test]
async fn spawn_agent_errors_when_manager_dropped() {
    let control = LocalAgentControl::default();
    let (_home, config) = test_config().await;
    let err = control
        .spawn_agent(config, text_input("hello"), /*session_source*/ None)
        .await
        .expect_err("spawn_agent should fail without a manager");
    assert_eq!(
        err.to_string(),
        "unsupported operation: thread manager dropped"
    );
}

#[tokio::test]
async fn resume_agent_errors_when_manager_dropped() {
    let control = LocalAgentControl::default();
    let (_home, config) = test_config().await;
    let err = control
        .resume_agent(config, ThreadId::new(), SessionSource::Exec)
        .await
        .expect_err("resume_agent should fail without a manager");
    assert_eq!(
        err.to_string(),
        "unsupported operation: thread manager dropped"
    );
}

#[tokio::test]
async fn send_input_errors_when_thread_missing() {
    let harness = AgentControlHarness::new().await;
    let thread_id = ThreadId::new();
    let err = harness
        .control
        .send_input(thread_id, text_input("hello"), Default::default())
        .await
        .expect_err("send_input should fail for missing thread");
    assert_matches!(
        err.details(),
        CodexErrorDetails::ThreadNotFound(id) if *id == thread_id
    );
}

#[tokio::test]
async fn get_status_returns_not_found_for_missing_thread() {
    let harness = AgentControlHarness::new().await;
    let status = harness.control.get_status(ThreadId::new()).await;
    assert_eq!(status, AgentStatus::NotFound);
}

#[tokio::test]
async fn status_and_subscription_retain_a_cold_terminal_agent() {
    let harness = AgentControlHarness::new().await;
    let thread_id = ThreadId::new();
    let metadata = AgentMetadata {
        agent_id: Some(thread_id),
        ..Default::default()
    };
    harness
        .control
        .runtime
        .registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("cold terminal agent slot")
        .commit(metadata);
    harness
        .control
        .runtime
        .registry
        .agent_lifecycle(thread_id)
        .expect("registered cold terminal agent lifecycle")
        .remember_cold_terminal_status(
            AgentStatus::Completed(Some("completed while loaded".to_string())),
            /*visible_when_cold*/ true,
        );

    let expected = AgentStatus::Completed(Some("completed while loaded".to_string()));
    assert_eq!(harness.control.get_status(thread_id).await, expected);
    let receiver = harness
        .control
        .subscribe_status_raw(thread_id)
        .await
        .expect("cold terminal agent must remain observable");
    assert_eq!(receiver.borrow().clone(), expected);
}

#[tokio::test]
async fn get_status_returns_pending_init_for_new_thread() {
    let harness = AgentControlHarness::new().await;
    let (thread_id, _) = harness.start_thread().await;
    let status = harness.control.get_status(thread_id).await;
    assert_eq!(status, AgentStatus::PendingInit);
}

#[tokio::test]
async fn subscribe_status_errors_for_missing_thread() {
    let harness = AgentControlHarness::new().await;
    let thread_id = ThreadId::new();
    let err = harness
        .control
        .subscribe_status(thread_id)
        .await
        .err()
        .expect("subscribe_status should fail for missing thread");
    assert_matches!(
        err.details(),
        CodexErrorDetails::ThreadNotFound(id) if *id == thread_id
    );
}

#[tokio::test]
async fn subscribe_status_updates_on_shutdown() {
    let harness = AgentControlHarness::new().await;
    let (thread_id, thread) = harness.start_thread().await;
    let mut status_rx = harness
        .control
        .subscribe_status(thread_id)
        .await
        .expect("subscribe_status should succeed");
    let _ = thread
        .submit(Op::Shutdown {})
        .await
        .expect("shutdown should submit");
    thread.wait_until_terminated().await;

    // The update arrives before the first poll, without replacing the initial snapshot.
    let initial = status_rx
        .next()
        .await
        .expect("initial snapshot")
        .expect("snapshot");
    assert_eq!(initial.status(), Some(&AgentStatus::PendingInit));
    let shutdown = status_rx
        .next()
        .await
        .expect("shutdown snapshot")
        .expect("snapshot");
    assert_eq!(shutdown.status(), Some(&AgentStatus::Shutdown));
}

#[tokio::test]
async fn send_input_submits_user_message() {
    let harness = AgentControlHarness::new().await;
    let (thread_id, thread) = harness.start_thread().await;

    let control = thread
        .session
        .services
        .local_agent_runtime
        .control(thread.session.session_id());
    let receipt = control
        .send(SendRequest {
            caller: ThreadId::new(),
            target: AgentTarget::Id(thread_id),
            resume_config: harness.config.clone(),
            input: AgentInput::UserInput(text_input("hello from tests")),
            start_options: Default::default(),
        })
        .await
        .expect("a live recipient does not require a registered sender");
    assert!(!receipt.submission_id.is_empty());
    wait_for_recorded_user_message(thread.as_ref(), "hello from tests").await;
}

#[tokio::test]
async fn rejected_native_mail_batch_publishes_no_prefix() -> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    config.features.enable(Feature::MultiAgentV2).unwrap();
    config.features.enable(Feature::Sqlite).unwrap();
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (id, recipient) = harness.start_paginated_thread().await;
    let message = |text: &str| {
        let mut mail = InterAgentCommunication::new(
            AgentPath::root().join("peer").unwrap(),
            AgentPath::root(),
            vec![],
            text.to_string(),
            false,
        );
        mail.id = Some(ResponseItemId::with_suffix("amsg", "one-call"));
        mail.to_model_input_item()
    };
    let db = recipient.session.state_db().unwrap();
    let mut old = assistant_message("prior response", None);
    let prior = ResponseItemId::with_suffix("msg", "existing");
    old.set_id(Some(prior.clone()));
    recipient.inject_response_items(vec![old]).await?;
    let mut collision = message("unrelated");
    collision.set_id(Some(prior));
    assert!(
        recipient
            .inject_response_items(vec![message("original"), collision])
            .await
            .unwrap_err()
            .to_string()
            .contains("conflicts with existing history")
    );
    assert!(db.thread_queue().pending_native_mail(id).await?.is_empty());
    assert!(
        recipient
            .inject_response_items(vec![message("original"), message("conflict")])
            .await
            .is_err()
    );
    assert!(db.thread_queue().pending_native_mail(id).await?.is_empty());
    recipient
        .inject_response_items(vec![message("original"), message("original")])
        .await?;
    recipient
        .inject_response_items(vec![message("original")])
        .await?;
    assert_eq!(db.thread_queue().pending_native_mail(id).await?.len(), 1);
    recipient.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test]
async fn native_mail_crash_after_ack_restores_paginated_recipient() -> anyhow::Result<()> {
    const CHILD_HOME: &str = "CODEX_TEST_NATIVE_INBOX_DIRECTORY";
    const EXIT_AFTER_ACK: i32 = 91;
    let mail = InterAgentCommunication::new(
        AgentPath::root().join("child").expect("path"),
        AgentPath::root(),
        vec![],
        "same body, two calls".into(),
        false,
    );
    let context = |sender, call: &str| AgentCommunicationContext {
        kind: AgentCommunicationKind::Message,
        sender_thread_id: sender,
        source_tool_call_id: Some(call.into()),
        predecessor: None,
    };
    if let Some(dir) = std::env::var_os(CHILD_HOME) {
        let dir = std::path::PathBuf::from(dir);
        let config = test_config_for_home(&dir, Vec::new()).await;
        let harness = AgentControlHarness::new_with_config(TempDir::new_in(&dir)?, config).await;
        let (id, recipient) = harness.start_paginated_thread().await;
        let session = &recipient.session;
        let control = session
            .services
            .local_agent_runtime
            .control(session.session_id());
        let sender = ThreadId::new();
        let mut receipts = Vec::new();
        for call in ["one", "two"] {
            receipts.push(
                control
                    .send_inter_agent_communication(
                        id,
                        mail.clone(),
                        context(sender, call),
                        Default::default(),
                    )
                    .await?,
            );
        }
        std::fs::write(
            dir.join("accepted.json"),
            serde_json::to_vec(&(id, sender, recipient.rollout_path().unwrap(), receipts))?,
        )?;
        // Deliberately skip session shutdown, destructor cleanup and queue drain.
        std::process::exit(EXIT_AFTER_ACK);
    }
    let home = TempDir::new()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "agent::control::tests::native_mail_crash_after_ack_restores_paginated_recipient",
        ])
        .env(CHILD_HOME, home.path())
        .status()?;
    assert_eq!(status.code(), Some(EXIT_AFTER_ACK));
    let (id, sender, path, receipts): (ThreadId, ThreadId, std::path::PathBuf, Vec<String>) =
        serde_json::from_slice(&std::fs::read(home.path().join("accepted.json"))?)?;
    assert_ne!(receipts[0], receipts[1]);
    let config = test_config_for_home(home.path(), Vec::new()).await;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let saved = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    )
    .load_latest_model_context(LoadThreadHistoryParams {
        thread_id: id,
        include_archived: false,
    })
    .await?;
    let reopened = harness
        .manager
        .resume_thread_with_history(
            harness.config.clone(),
            InitialHistory::Resumed(ResumedHistory {
                conversation_id: id,
                history_revision: saved.revision,
                history: Arc::new(saved.items),
                rollout_path: Some(path),
            }),
            AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy")),
            None,
            ClientMcpExtensions::default(),
        )
        .await?;
    let session = &reopened.thread.session;
    let control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    assert_eq!(
        control
            .send_inter_agent_communication(id, mail, context(sender, "one"), Default::default())
            .await?,
        receipts[0]
    );
    let pending = session.input_queue.drain_mailbox().await;
    assert_eq!(pending.len(), 2);
    assert_ne!(pending[0].communication.id, pending[1].communication.id);
    assert!(
        pending
            .iter()
            .all(|entry| !entry.communication.trigger_turn)
    );
    assert!(session.active_turn.lock().await.is_none());
    reopened.thread.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test]
async fn native_mail_restores_unread_once_after_losing_the_session_queue() -> anyhow::Result<()> {
    let harness = AgentControlHarness::new().await;
    let root = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Legacy),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await?;
    let id = root.thread_id;
    let session = &root.thread.session;
    let control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    let context = AgentCommunicationContext {
        kind: AgentCommunicationKind::Message,
        sender_thread_id: ThreadId::new(),
        source_tool_call_id: Some("one-call".into()),
        predecessor: Some(SamplingPredecessor(Some(
            "resp_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        ))),
    };
    let mail = InterAgentCommunication::new(
        AgentPath::root().join("worker").expect("path"),
        AgentPath::root(),
        vec![],
        "accepted before restart".to_string(),
        false,
    );
    let first = control
        .send_inter_agent_communication(id, mail.clone(), context.clone(), Default::default())
        .await?;
    let repeated = control
        .send_inter_agent_communication(id, mail.clone(), context.clone(), Default::default())
        .await?;
    assert_eq!(first, repeated);
    let db = session.state_db().expect("durable mailbox");
    let pending = db.thread_queue().pending_native_mail(id).await?;
    assert_eq!(pending.len(), 1);
    let path = root.thread.rollout_path().expect("materialized before ack");
    let mut conflict = mail.clone();
    conflict.content = "changed".into();
    assert!(
        control
            .send_inter_agent_communication(id, conflict, context.clone(), Default::default(),)
            .await
            .is_err()
    );
    // Lose the in-memory copy after drain, before any history write.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !session.input_queue.has_pending_mailbox_items().await {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let live = session.input_queue.drain_mailbox().await;
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].communication.predecessor, context.predecessor);
    drop(live);
    root.thread.shutdown_and_wait().await?;
    harness.manager.remove_thread(&id).await;
    let reopened = harness
        .manager
        .resume_legacy_thread_from_rollout(
            harness.config.clone(),
            path,
            AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy")),
            None,
            ClientMcpExtensions::default(),
        )
        .await?;
    assert_eq!(reopened.thread_id, id);
    let session = &reopened.thread.session;
    let mut restored = session.input_queue.drain_mailbox().await;
    assert_eq!(restored.len(), 1);
    let restored = restored.pop().unwrap().communication;
    assert_eq!(restored.content, mail.content);
    assert_eq!(restored.predecessor, Some(SamplingPredecessor(None)));
    assert_eq!(restored.id.as_deref(), Some(pending[0].0.as_str()));
    assert!(!restored.trigger_turn);
    assert!(session.active_turn.lock().await.is_none());
    let turn = session.new_default_turn().await;
    session
        .record_inter_agent_communication(&turn, turn.model_info(), restored)
        .await;
    assert!(db.thread_queue().pending_native_mail(id).await?.is_empty());
    let control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    assert_eq!(
        control
            .send_inter_agent_communication(id, mail, context, Default::default(),)
            .await?,
        first
    );
    assert!(!session.input_queue.has_pending_mailbox_items().await);
    reopened.thread.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test]
async fn send_inter_agent_communication_without_turn_queues_message_without_triggering_turn() {
    let harness = AgentControlHarness::new().await;
    let (thread_id, thread) = harness.start_thread().await;
    let communication = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::try_from("/root/worker").expect("agent path"),
        Vec::new(),
        "hello from tests".to_string(),
        /*trigger_turn*/ false,
    );

    let submission_id = thread
        .session
        .services
        .local_agent_runtime
        .control(thread.session.session_id())
        .send_inter_agent_communication(
            thread_id,
            communication.clone(),
            AgentCommunicationContext::new(AgentCommunicationKind::Message, ThreadId::new()),
            Default::default(),
        )
        .await
        .expect("send_inter_agent_communication should succeed");
    assert!(!submission_id.is_empty());

    let expected = (
        thread_id,
        Op::InterAgentCommunication {
            communication: communication.clone(),
            start_options: Default::default(),
        },
    );
    let captured = harness
        .manager
        .captured_ops()
        .into_iter()
        .find(|entry| captured_op_matches(entry, &expected));
    assert!(captured.is_some());

    timeout(Duration::from_secs(5), async {
        loop {
            if thread
                .session
                .input_queue
                .has_pending_input(&thread.session.active_turn)
                .await
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("inter-agent communication should stay pending");

    let history = thread.session.clone_history().await;
    assert!(!history_contains_assistant_inter_agent_communication(
        history.raw_items(),
        &communication
    ));
}

#[tokio::test]
async fn ensure_v2_agent_loaded_reloads_registered_unloaded_agent() {
    check_v2_agent_reload(V2ReloadRoute::Sender).await;
}

#[tokio::test]
async fn ensure_v2_child_loaded_preserves_saved_target_under_ephemeral_parent() {
    check_v2_agent_reload(V2ReloadRoute::EphemeralParent).await;
}

#[tokio::test]
async fn ensure_v2_child_loaded_preserves_evicted_parent_authority() {
    check_v2_agent_reload(V2ReloadRoute::NestedParent).await;
}

async fn evicted_v2_child() -> (AgentControlHarness, LocalAgentControl, ThreadId, LiveAgent) {
    let (home, mut config) = test_config().await;
    config.features.enable(Feature::MultiAgentV2).unwrap();
    config.features.enable(Feature::Sqlite).unwrap();
    config.service_tier = None;
    // The root leaves exactly one resident child slot available.
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_id, parent) = harness.start_paginated_thread().await;
    let control = parent
        .session
        .services
        .local_agent_runtime
        .control(parent.session.session_id());
    let child =
        spawn_v2_reload_test_child(&control, harness.config.clone(), &parent, "worker").await;
    let child_id = child.thread_id;
    let thread = harness.manager.get_thread(child_id).await.unwrap();
    thread
        .inject_response_items(vec![assistant_message(
            "child persisted",
            Some(MessagePhase::FinalAnswer),
        )])
        .await
        .unwrap();
    // The existing fixture has no task runner to finish its initial turn.
    thread.session.mark_interrupted();
    *thread.session.active_turn.lock().await = None;
    assert_eq!(
        harness.manager.try_evict_v2_thread(thread).await.unwrap(),
        ThreadEvictionOutcome::Evicted,
    );
    assert!(
        control
            .runtime
            .registry
            .evicted_environments(child_id)
            .is_some()
    );

    (harness, control, parent_id, child)
}

#[tokio::test]
async fn closed_eviction_mailbox_keeps_committed_native_mail_receipt() -> anyhow::Result<()> {
    let (harness, control, parent_id, child) = evicted_v2_child().await;
    control.runtime.mailboxes.close();
    let request = || SendRequest {
        caller: parent_id,
        target: AgentTarget::Id(child.thread_id),
        resume_config: harness.config.clone(),
        input: AgentInput::Message {
            message: AgentMessage::Plaintext("accepted on shutdown".into()),
            mode: MessageDeliveryMode::QueueOnly,
            source_tool_call_id: Some("receipt-test".into()),
            source_response_id: None,
        },
        start_options: Default::default(),
    };
    let first = control.send(request()).await?;
    assert_eq!(
        control.send(request()).await?.submission_id,
        first.submission_id
    );
    let db = harness.state_db.as_ref().unwrap();
    assert_eq!(
        db.thread_queue()
            .pending_native_mail(child.thread_id)
            .await?
            .len(),
        1
    );
    assert_thread_not_loaded(&harness.manager, child.thread_id).await;
    Ok(())
}

#[tokio::test]
async fn queue_only_send_keeps_source_tool_call_id_in_evicted_mailbox() {
    let (harness, control, parent_id, child) = evicted_v2_child().await;
    let control: &dyn AgentControl = &control;
    let receipt = control
        .send(SendRequest {
            caller: parent_id,
            target: AgentTarget::Id(child.thread_id),
            resume_config: harness.config.clone(),
            input: AgentInput::Message {
                message: AgentMessage::Plaintext("queued".to_string()),
                mode: MessageDeliveryMode::QueueOnly,
                source_tool_call_id: Some("sending-call".into()),
                source_response_id: Some("resp_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            },
            start_options: Default::default(),
        })
        .await
        .expect("queue message without reloading the child");
    assert_eq!(receipt.thread_id, child.thread_id);
    assert_thread_not_loaded(&harness.manager, child.thread_id).await;
    let messages = control.take_mailbox(child.thread_id);
    assert_eq!(messages.len(), 1);
    assert!(!messages[0].trigger_turn);
    // A queued note to a child is neither a parent dispatch nor a report to the parent.
    assert_eq!(messages[0].predecessor, None);
    assert_eq!(
        messages[0]
            .delivery
            .as_ref()
            .and_then(|delivery| delivery.source_tool_call_id.as_deref()),
        Some("sending-call")
    );
}

#[tokio::test]
async fn cancelled_v2_send_finishes_reload_registration() {
    let (harness, control, parent_id, child) = evicted_v2_child().await;
    let child_id = child.thread_id;
    let mut sender_config = harness.config.clone();
    sender_config.approvals_reviewer = ApprovalsReviewer::AutoReview;
    sender_config.requested_approvals_reviewer = Some(ApprovalsReviewer::AutoReview);
    sender_config.service_tier = Some("priority".to_string());
    let followup_request = |message: &str| SendRequest {
        caller: parent_id,
        target: AgentTarget::Id(child_id),
        resume_config: sender_config.clone(),
        input: AgentInput::Message {
            message: AgentMessage::Plaintext(message.to_string()),
            mode: MessageDeliveryMode::TriggerTurn,
            source_tool_call_id: None,
            source_response_id: None,
        },
        start_options: Default::default(),
    };
    let mut created = harness.manager.subscribe_thread_created();
    let state = control.runtime.upgrade().unwrap();
    let mut send = Box::pin(control.send(followup_request("cancelled follow-up")));
    let (reloaded, pin_blocker) = poll_fn(|cx| {
        assert!(send.as_mut().poll(cx).is_pending());
        let Ok(threads) = state.threads.state.try_read() else {
            return Poll::Pending;
        };
        let Some(reloaded) = threads.threads.get(&child_id).cloned() else {
            return Poll::Pending;
        };
        // On this single-thread runtime, intercept publication before the detached
        // registration task can acquire its residency pin.
        let pin_blocker = Arc::clone(&reloaded.residency_gate)
            .try_write_owned()
            .expect("reload registration has not acquired its pin yet");
        Poll::Ready((reloaded, pin_blocker))
    })
    .await;
    tokio::task::yield_now().await;
    assert!(matches!(
        created.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    drop(send);
    drop(pin_blocker);

    assert_eq!(
        timeout(Duration::from_secs(5), created.recv())
            .await
            .expect("cancelled sender must not cancel reload registration")
            .unwrap(),
        child_id,
    );
    assert!(
        control
            .runtime
            .registry
            .evicted_environments(child_id)
            .is_none()
    );
    assert_eq!(
        reloaded.config_snapshot().await.approvals_reviewer,
        ApprovalsReviewer::User,
        "reload must preserve the worker's reviewer instead of inheriting its sender's request",
    );
    assert_eq!(
        reloaded.config_snapshot().await.service_tier,
        None,
        "reload must use the root tier instead of the sender's tier",
    );
    // Evict and reload again with the single child slot. This also catches a leaked
    // pin or pending residency reservation left behind by the cancelled sender.
    assert_eq!(reloaded.agent_status().await, AgentStatus::PendingInit);
    let membership = control.runtime.admit_start().unwrap();
    let slot = control
        .reserve_agent_residency_slot(
            &state,
            &harness.config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("an idle reloaded worker can give up its slot");
    drop(slot);
    let receipt = control
        .send(followup_request("follow-up after cancellation"))
        .await
        .expect("follow-up should reload the same child after cancellation");
    assert_eq!(receipt.thread_id, child_id);
    let messages: Vec<_> = harness
        .manager
        .captured_ops()
        .into_iter()
        .filter_map(|(thread_id, op)| match op {
            Op::InterAgentCommunication { communication, .. } if thread_id == child_id => {
                Some(communication)
            }
            _ => None,
        })
        .collect();
    let mut expected = InterAgentCommunication::new(
            AgentPath::root(),
            child.metadata.agent_path.unwrap(),
            Vec::new(),
            "Message Type: NEW_TASK\nTask name: /root/worker\nSender: /root\nPayload:\nfollow-up after cancellation".to_string(),
            /*trigger_turn*/ true,
    );
    expected.id = Some(ResponseItemId::with_suffix(
        "amsg_mail",
        &blake3::hash(receipt.submission_id.as_bytes()).to_hex()[..40],
    ));
    assert_eq!(messages, vec![expected]);
}

#[tokio::test]
async fn ensure_agent_loaded_preserves_evicted_parent_instructions() {
    check_v2_agent_reload(V2ReloadRoute::Generic).await;
}

/// Exercises both V2-specific loaders and the generic delivery loader.
#[derive(Clone, Copy)]
enum V2ReloadRoute {
    Sender,
    EphemeralParent,
    NestedParent,
    Generic,
}

async fn spawn_v2_reload_test_child(
    control: &LocalAgentControl,
    config: Config,
    parent: &CodexThread,
    task_name: &str,
) -> LiveAgent {
    let source = thread_spawn_source(
        parent.session.thread_id,
        &parent.session_source,
        next_thread_spawn_depth(&parent.session_source),
        /*agent_role*/ None,
        Some(task_name.to_string()),
    )
    .expect("child source");
    control
        .spawn_agent_with_metadata(
            config,
            text_input("hello child"),
            source,
            SpawnAgentOptions {
                request_country: parent.config_snapshot().await.request_country,
                parent_thread_id: Some(parent.session.thread_id),
                ..Default::default()
            },
        )
        .await
        .expect("spawn_agent should succeed")
}

async fn check_v2_agent_reload(route: V2ReloadRoute) {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    config.model = Some("gpt-5.6-sol".to_string());
    let germany = RequestCountry::from_iso_code("DE").unwrap();
    let united_states = RequestCountry::from_iso_code("US").unwrap();
    config.multi_agent_v2.max_concurrent_threads_per_session = 3;
    config.permissions.allow_login_shell = true;
    config
        .permissions
        .set_permission_profile(PermissionProfile::read_only())
        .expect("read-only parent profile");
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let client_mcp_extensions =
        ClientMcpExtensions::new([(OPENAI_FORM_EXTENSION_ID.to_string(), serde_json::json!({}))]);
    let mut root_config = harness.config.clone();
    root_config.ephemeral = matches!(route, V2ReloadRoute::EphemeralParent);
    let root = harness
        .manager
        .start_thread(StartThreadOptions {
            request_country: germany.clone(),
            history_mode: Some(ThreadHistoryMode::Paginated),
            client_mcp_extensions: client_mcp_extensions.clone(),
            user_instructions: Some(LoadedUserInstructions {
                instructions: Some(Instructions {
                    text: "global instructions survive parent eviction".to_string(),
                    source: None,
                }),
                warnings: Vec::new(),
            }),
            thread_instructions_provider: Some(Arc::new(TestThreadInstructionsProvider {
                text: "thread instructions survive parent eviction".into(),
                shared: false,
            })),
            ..StartThreadOptions::new(root_config)
        })
        .await
        .expect("start root thread");
    assert_eq!(root.thread.config_snapshot().await.request_country, germany);
    let control = root
        .thread
        .session
        .services
        .local_agent_runtime
        .control(root.thread.session.session_id());
    let parent_thread = match route {
        V2ReloadRoute::Sender | V2ReloadRoute::EphemeralParent => root.thread,
        V2ReloadRoute::NestedParent | V2ReloadRoute::Generic => {
            let parent = spawn_v2_reload_test_child(
                &control,
                harness.config.clone(),
                &root.thread,
                "parent",
            )
            .await;
            harness
                .manager
                .get_thread(parent.thread_id)
                .await
                .expect("nested parent should exist")
        }
    };
    let parent_thread_id = parent_thread.session.thread_id;
    let inherited_instructions = parent_thread.session.inherited_instructions().await;
    assert!(inherited_instructions.user.is_some());
    assert!(inherited_instructions.thread.is_some());
    let mut child_config = harness.config.clone();
    child_config.model = Some("gpt-5.6-luna".to_string());
    let spawned_agent =
        spawn_v2_reload_test_child(&control, child_config, &parent_thread, "worker").await;
    let agent_path = spawned_agent
        .metadata
        .agent_path
        .clone()
        .expect("agent path");
    let child_thread = harness
        .manager
        .get_thread(spawned_agent.thread_id)
        .await
        .expect("child thread should exist");
    child_thread
        .inject_response_items(vec![assistant_message(
            "child persisted",
            Some(MessagePhase::FinalAnswer),
        )])
        .await
        .expect("child rollout should persist with v2 metadata");
    child_thread
        .shutdown_and_wait()
        .await
        .expect("child thread should shut down");
    let stored_child = child_thread
        .read_thread(
            /*include_archived*/ true, /*include_history*/ false,
        )
        .await
        .expect("child metadata should be readable");
    assert_eq!(stored_child.history_mode, ThreadHistoryMode::Paginated);

    assert!(
        harness
            .manager
            .remove_thread(&spawned_agent.thread_id)
            .await
            .is_some()
    );
    assert_matches!(
        control
            .inspect_agent(spawned_agent.thread_id)
            .await
            .expect("inspect registered unloaded agent"),
        AgentInfo::Unloaded(_)
    );
    // Inspection must not restore the evicted runtime.
    match harness.manager.get_thread(spawned_agent.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(id) => assert_eq!(*id, spawned_agent.thread_id),
            _ => panic!("expected ThreadNotFound, got {err:?}"),
        },
        Ok(_) => panic!("expected thread to be removed"),
    }
    let child_lifecycle = control
        .runtime
        .registry
        .agent_lifecycle(spawned_agent.thread_id)
        .expect("cold child registration");
    child_lifecycle.remember_cold_terminal_status(
        AgentStatus::Completed(Some("completed before reload".to_string())),
        /*visible_when_cold*/ true,
    );
    assert_eq!(
        control.get_status(spawned_agent.thread_id).await,
        AgentStatus::Completed(Some("completed before reload".to_string()))
    );

    let mut sender_config = harness.config.clone();
    sender_config.ephemeral = true;
    sender_config.model_provider_id = "ollama".to_string();
    sender_config.model_provider = sender_config
        .model_providers
        .get("ollama")
        .cloned()
        .expect("ollama provider should be configured");

    let mut parent_turn = parent_thread.session.new_default_turn().await;
    let residency_pin = match route {
        V2ReloadRoute::Sender => control
            .ensure_v2_agent_loaded(
                sender_config.clone(),
                spawned_agent.thread_id,
                /*parent*/ None,
            )
            .await
            .expect("known v2 agent should reload"),
        V2ReloadRoute::EphemeralParent => {
            assert!(parent_thread.config_snapshot().await.ephemeral);
            control
                .ensure_v2_agent_loaded(
                    sender_config.clone(),
                    spawned_agent.thread_id,
                    Some(Arc::clone(&parent_thread)),
                )
                .await
                .expect("saved child should reload under an ephemeral parent")
        }
        V2ReloadRoute::NestedParent | V2ReloadRoute::Generic => {
            let environment = parent_turn
                .initial_environments
                .resolve_env(/*target*/ None)
                .expect("parent environment");
            let mut owner_config = environment.config().clone();
            owner_config.allow_login_shell = false;
            let mut selection = environment.selection();
            selection.config = EnvironmentConfigState::Ready(owner_config);
            parent_thread
                .session
                .update_settings(SessionSettingsUpdate {
                    environments: Some(TurnEnvironmentSelections::new(
                        parent_turn.config.cwd.clone(),
                        vec![selection],
                    )),
                    step_settings: StepSettingsUpdate {
                        request_country: Some(united_states.clone()),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .await
                .expect("save parent environments and country");
            parent_thread.session.mark_interrupted();
            // The fixture has no task runner to finish the turn or consume child results.
            *parent_thread.session.active_turn.lock().await = None;
            let _ = parent_thread
                .session
                .input_queue
                .drain_mailbox_input_items()
                .await;
            // Unloading the child freed its slot. Reserve it so both reload
            // routes must evict the parent after capturing its authority.
            let state = control.runtime.upgrade().unwrap();
            let membership = control.runtime.admit_start().unwrap();
            let _pending = control
                .reserve_agent_residency_slot(
                    &state,
                    &harness.config,
                    MultiAgentVersion::V2,
                    &membership,
                    ThreadId::new(),
                    /*protected_thread_id*/ None,
                )
                .await
                .unwrap();
            let residency_pin = match route {
                V2ReloadRoute::NestedParent => {
                    harness
                        .manager
                        .ensure_multi_agent_v2_child_loaded(spawned_agent.thread_id)
                        .await
                        .expect("known child should reload through its parent");
                    None
                }
                V2ReloadRoute::Generic => control
                    .ensure_agent_loaded(sender_config.clone(), spawned_agent.thread_id)
                    .await
                    .expect("generic delivery should reload through the captured parent"),
                V2ReloadRoute::Sender | V2ReloadRoute::EphemeralParent => unreachable!(),
            };
            parent_turn = parent_thread.session.new_default_turn().await;
            assert!(harness.manager.get_thread(parent_thread_id).await.is_err());
            residency_pin
        }
    };
    assert_eq!(child_lifecycle.cold_terminal_status(), None);
    let reloaded_child = harness
        .manager
        .get_thread(spawned_agent.thread_id)
        .await
        .expect("reloaded child thread should exist");
    assert_eq!(
        reloaded_child.config_snapshot().await.request_country,
        match route {
            V2ReloadRoute::Sender | V2ReloadRoute::EphemeralParent => germany,
            V2ReloadRoute::NestedParent | V2ReloadRoute::Generic => united_states,
        },
    );
    if matches!(route, V2ReloadRoute::Sender) {
        assert_eq!(
            harness
                .manager
                .try_evict_v2_thread(Arc::clone(&reloaded_child))
                .await
                .expect("attempt eviction before input submission"),
            crate::ThreadEvictionOutcome::Busy,
        );
    }
    assert!(sender_config.ephemeral);
    assert!(!reloaded_child.config_snapshot().await.ephemeral);
    assert!(reloaded_child.session.services.live_thread.is_some());
    assert!(reloaded_child.state_db().is_some());
    let reloaded_instructions = reloaded_child.session.inherited_instructions().await;
    assert_eq!(
        (reloaded_instructions.user, reloaded_instructions.thread),
        (inherited_instructions.user, inherited_instructions.thread),
        "reloading a child must retain both parent snapshots, even if residency evicts the parent",
    );
    if matches!(route, V2ReloadRoute::NestedParent | V2ReloadRoute::Generic) {
        let reloaded_turn = reloaded_child.session.new_default_turn().await;
        assert_eq!(
            (
                reloaded_turn.initial_environments.to_selections(),
                reloaded_turn.permission_profile(),
            ),
            (
                parent_turn.initial_environments.to_selections(),
                parent_turn.permission_profile(),
            ),
        );
        assert!(Arc::ptr_eq(
            &reloaded_child.session.services.exec_policy,
            &parent_thread.session.services.exec_policy,
        ));
    }
    if matches!(route, V2ReloadRoute::NestedParent) {
        assert_eq!(
            reloaded_child.client_mcp_extensions(),
            client_mcp_extensions
        );
    }
    assert_eq!(
        reloaded_child.config_snapshot().await.model,
        "gpt-5.6-luna",
        "residency reload must preserve the worker model instead of inheriting its parent model",
    );
    assert_eq!(
        (
            reloaded_child.config_snapshot().await.model_provider_id,
            reloaded_child
                .session
                .new_default_turn()
                .await
                .provider
                .info()
                .clone(),
        ),
        (
            stored_child.model_provider,
            harness.config.model_provider.clone()
        ),
        "residency reload must preserve the worker provider instead of inheriting its sender's provider",
    );

    let communication = InterAgentCommunication::new(
        AgentPath::root(),
        agent_path,
        Vec::new(),
        "hello after reload".to_string(),
        /*trigger_turn*/ false,
    );
    control
        .send_inter_agent_communication(
            spawned_agent.thread_id,
            communication.clone(),
            AgentCommunicationContext::new(AgentCommunicationKind::Message, ThreadId::new()),
            Default::default(),
        )
        .await
        .expect("send_inter_agent_communication should succeed after reload");
    drop(residency_pin);
    let expected = (
        spawned_agent.thread_id,
        Op::InterAgentCommunication {
            communication,
            start_options: Default::default(),
        },
    );
    let captured = harness
        .manager
        .captured_ops()
        .into_iter()
        .find(|entry| captured_op_matches(entry, &expected));
    assert!(captured.is_some());
    let mut persisted_marker = assistant_message("persisted after ephemeral sender reload", None);
    // Recording fills missing identity fields; fix them so the disk comparison stays exact.
    persisted_marker.set_id(Some(ResponseItemId::with_suffix(
        "msg",
        "persisted-after-reload",
    )));
    persisted_marker.set_turn_id_if_missing("persisted-after-reload");
    persisted_marker.set_create_time_if_missing(123.into());
    // History classifies unannotated message content as unknown.
    let content = codex_context_fragments::to_annotated_content(&mut persisted_marker)
        .expect("message content");
    codex_context_fragments::set_annotated_content(&mut persisted_marker, content)
        .expect("classified message content");
    reloaded_child
        .inject_response_items(vec![persisted_marker.clone()])
        .await
        .expect("resumed child should accept a durable message");
    reloaded_child
        .shutdown_and_wait()
        .await
        .expect("shutdown child");
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let persisted = store
        .load_history(LoadThreadHistoryParams {
            thread_id: spawned_agent.thread_id,
            include_archived: true,
        })
        .await
        .expect("independent store should reopen resumed history");
    let persisted_responses = persisted
        .items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(response) => Some(&response.item),
            _ => None,
        })
        .collect::<Vec<_>>();
    let persisted_markers = persisted_responses
        .iter()
        .copied()
        .filter(|item| history_contains_text([*item], "persisted after ephemeral sender reload"))
        .collect::<Vec<_>>();
    assert_eq!(persisted_markers, vec![&persisted_marker]);
}

#[tokio::test]
async fn read_saved_thread_repairs_ephemeral_runtime_without_losing_live_message() {
    check_saved_thread_read_repair(SavedThreadRepairRead::Single).await;
}

#[tokio::test]
async fn concurrent_saved_thread_reads_preserve_active_turn_and_messages() {
    check_saved_thread_read_repair(SavedThreadRepairRead::ConcurrentWithActiveTurn).await;
}

#[tokio::test]
async fn saved_thread_read_retries_after_writer_acquisition_conflict() {
    check_saved_thread_read_repair(SavedThreadRepairRead::WriterAcquisitionRetry).await;
}

/// Exercises saved/live divergence under ordinary reads, concurrency or writer conflict.
enum SavedThreadRepairRead {
    Single,
    ConcurrentWithActiveTurn,
    WriterAcquisitionRetry,
}

async fn check_saved_thread_read_repair(read: SavedThreadRepairRead) {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (thread_id, saved_thread) = harness.start_paginated_thread().await;
    let mut review_input_path = None;
    if matches!(&read, SavedThreadRepairRead::Single) {
        // Complete sender authorization requires the classification of admitted user input.
        let instruction = ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "Inspect staging, never production.".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: Some(
                InternalChatMessageMetadataPassthrough {
                    content_item_kinds: Some(vec![ContentItemKind("user.text".to_string())]),
                    ..Default::default()
                },
            ),
        };
        saved_thread
            .inject_response_items(vec![instruction])
            .await
            .expect("persist sender instruction");
    }
    let [
        saved_marker,
        live_marker,
        concurrent_marker,
        repaired_marker,
    ] = [
        "saved before accidental ephemeral resume",
        "accepted only in the accidentally ephemeral runtime",
        "accepted while saved-thread readers repair persistence",
        "accepted after saved-thread read repairs persistence",
    ]
    .map(|text| {
        let mut marker = assistant_message(text, Some(MessagePhase::FinalAnswer));
        marker.set_id(Some(ResponseItemId::with_suffix("msg", text)));
        marker.set_turn_id_if_missing(&format!("saved-thread-recovery-{text}"));
        marker.set_create_time_if_missing(123.into());
        let content =
            codex_context_fragments::to_annotated_content(&mut marker).expect("marker content");
        codex_context_fragments::set_annotated_content(&mut marker, content)
            .expect("classified marker content");
        marker
    });
    saved_thread
        .inject_response_items(vec![saved_marker.clone()])
        .await
        .expect("persist initial message");
    if matches!(&read, SavedThreadRepairRead::Single) {
        // .157 reconstruction requires resolving the selected checkpoint's review input.
        // The normal ephemeral resume resolves it too, but repair reads fresh stored records.
        let segment_id = ThreadId::new();
        let segment_path =
            codex_rollout::review_input_segment_path(&harness.config.codex_home, segment_id);
        review_input_path = Some(segment_path.clone());
        std::fs::create_dir_all(segment_path.parent().expect("review segment directory"))
            .expect("create review segment directory");
        let mut bytes = serde_json::to_vec(&codex_rollout::RolloutLine {
            timestamp: "2026-09-26T00:00:00Z".to_owned(),
            ordinal: Some(0),
            item: RolloutItem::SessionMeta(Box::new(codex_protocol::protocol::SessionMetaLine {
                meta: codex_rollout::SessionMeta {
                    id: segment_id,
                    session_id: segment_id.into(),
                    segment_id: Some(
                        codex_protocol::SegmentId::from_string(&segment_id.to_string())
                            .expect("review segment ID"),
                    ),
                    history_mode: ThreadHistoryMode::Paginated,
                    ..Default::default()
                },
                git: None,
            })),
        })
        .expect("serialize review segment header");
        bytes.push(b'\n');
        // Finite review prefixes end after rollback of an actual transcript boundary.
        let removed_boundary = user_message("review-only boundary removed before checkpoint");
        let records = [
            codex_history::ReviewInputRecord::Baseline {
                applicability: codex_history::ReviewTranscriptApplicability::Both,
                history: codex_history::GuardianHistoryCheckpoint(vec![
                    saved_marker.clone().into(),
                ]),
                root_retains_legacy_transcript: None,
            },
            codex_history::ReviewInputRecord::ResponseItem {
                response: removed_boundary.clone().into(),
            },
            codex_history::ReviewInputRecord::Rollback {
                boundary: removed_boundary,
                boundary_metadata: None,
            },
        ];
        for (index, record) in records.iter().enumerate() {
            serde_json::to_writer(
                &mut bytes,
                &serde_json::json!({"ordinal": index + 1, "record": record}),
            )
            .expect("serialize review input");
            bytes.push(b'\n');
        }
        std::fs::write(segment_path, &bytes).expect("persist referenced review input");
        let history = saved_thread.session.clone_history().await;
        assert!(
            saved_thread
                .session
                .persist_rollout_items(&[RolloutItem::Compacted(Box::new(CompactedItem {
                    message: String::new(),
                    replacement_history: Some(history.annotated_items().to_vec()),
                    guardian_history: history.guardian_history_checkpoint(),
                    retained_context: Some(history.retained_context().clone()),
                    retained_context_replay: Some(codex_history::RetainedContextReplay {
                        legacy: history.retained_context().clone(),
                        thread_owned_worker: history.retained_context().clone(),
                        thread_owned_root: history.retained_context().clone(),
                        review_input: Some(HistoryPosition {
                            thread_id: segment_id,
                            end_ordinal_exclusive: u64::try_from(records.len() + 1)
                                .expect("review input ordinal endpoint"),
                            end_byte_offset: u64::try_from(bytes.len()).expect("review input size"),
                        }),
                        resolved_review_input: None,
                    }),
                    mcp_resource_origins: None,
                    window_number: None,
                    first_window_id: None,
                    previous_window_id: None,
                    window_id: None,
                    compaction_response_id: None,
                    latest_token_usage_record: None,
                    resume_metadata: None,
                    segment_state_checkpoint: None,
                }))])
                .await,
        );
    }
    saved_thread.ensure_rollout_materialized().await;
    saved_thread
        .flush_rollout()
        .await
        .expect("flush saved task");
    let rollout_path = saved_thread.rollout_path().expect("selected saved rollout");
    saved_thread
        .shutdown_and_wait()
        .await
        .expect("stop original saved runtime");
    assert!(harness.manager.remove_thread(&thread_id).await.is_some());
    drop(saved_thread);

    if let Some(path) = review_input_path {
        let hidden = path.with_extension("unavailable-during-sender-read");
        std::fs::rename(&path, &hidden).expect("hide review transcript during sender inspection");
        let delivery = ResponseItem::FunctionCallOutput {
            id: Some(ResponseItemId::from_server("delivery".to_owned())),
            call_id: None,
            name: Some("send_message_to_thread".to_string()),
            namespace: Some("codex_app".to_string()),
            output: FunctionCallOutputPayload::from_text(format!(
                "<codex_delegation><source_thread_id>{thread_id}</source_thread_id><input>Inspect.</input></codex_delegation>"
            )),
            internal_chat_message_metadata_passthrough: None,
        };
        let context = harness
            .control
            .runtime
            .capture_sender_user_messages(&delivery, ThreadId::new())
            .await
            .expect("recognized delivery");
        assert!(context.from_storage);
        assert_eq!(context.source, Some(thread_id));
        assert_eq!(
            context
                .messages
                .iter()
                .filter_map(|exchange| exchange.user.as_deref())
                .collect::<Vec<_>>(),
            vec!["Inspect staging, never production."]
        );
        assert!(
            harness.manager.get_thread(thread_id).await.is_err(),
            "sender inspection must not reload the sender"
        );
        assert!(
            !path.exists(),
            "sender inspection must not materialize the separate review transcript"
        );
        std::fs::rename(hidden, path).expect("restore review transcript for Session repair");
    }

    // Bypass agent delivery's prevention fix to reproduce a runtime loaded by an old daemon.
    let mut broken_config = harness.config.clone();
    broken_config.ephemeral = true;
    let saved_context = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    )
    .load_latest_model_context(LoadThreadHistoryParams {
        thread_id,
        include_archived: true,
    })
    .await
    .expect("load saved paginated model context");
    let broken_thread = harness
        .manager
        .resume_thread_with_history(
            broken_config,
            InitialHistory::Resumed(ResumedHistory {
                conversation_id: thread_id,
                history_revision: saved_context.revision,
                history: Arc::new(saved_context.items),
                rollout_path: Some(rollout_path.clone()),
            }),
            AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy")),
            /*parent_trace*/ None,
            ClientMcpExtensions::default(),
        )
        .await
        .expect("direct resume reproduces the accidentally ephemeral saved task")
        .thread;
    assert_eq!(broken_thread.session.thread_id, thread_id);
    assert!(broken_thread.config_snapshot().await.ephemeral);
    assert!(broken_thread.session.services.live_thread.is_none());
    assert!(broken_thread.state_db().is_none());
    broken_thread
        .inject_response_items(vec![live_marker.clone()])
        .await
        .expect("broken runtime accepts a newer message without persisting it");
    let live_history_before_read = broken_thread.session.clone_history().await;
    for marker in [&saved_marker, &live_marker] {
        assert_eq!(
            live_history_before_read
                .raw_items()
                .filter(|item| *item == marker)
                .count(),
            1,
        );
    }

    let disk_before_read = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let selected = disk_before_read
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await
        .expect("independent store reads the valid selected saved task");
    assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
    assert_eq!(selected.rollout_path, Some(rollout_path));
    let saved_history = disk_before_read
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: true,
        })
        .await
        .expect("independent store reopens saved history");
    if matches!(&read, SavedThreadRepairRead::Single) {
        assert!(saved_history.items.iter().any(|item| matches!(
            item,
            RolloutItem::Compacted(compacted)
                if compacted.retained_context_replay.as_ref().is_some_and(|replay|
                    replay.review_input.is_some() && replay.resolved_review_input.is_none())
        )));
    }
    let persisted_markers = saved_history
        .items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(response)
                if response.item == saved_marker || response.item == live_marker =>
            {
                Some(&response.item)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(persisted_markers, vec![&saved_marker]);
    drop(disk_before_read);

    let mut expected_live = live_history_before_read
        .raw_items()
        .cloned()
        .collect::<Vec<_>>();
    let mut expected_persisted = vec![&saved_marker, &live_marker];
    // Recovery must act on the still-loaded runtime, not reload its older saved history.
    match read {
        SavedThreadRepairRead::Single => {
            broken_thread
                .read_thread(
                    /*include_archived*/ true, /*include_history*/ false,
                )
                .await
                .expect("reading a saved thread repairs accidental ephemerality");
        }
        SavedThreadRepairRead::WriterAcquisitionRetry => {
            // Reserve the writer through the same production store without attaching it to
            // the broken Session. Recovery must not steal or close this owner's writer.
            let (competing_writer, _history) = codex_thread_store::LiveThread::resume(
                Arc::clone(&broken_thread.session.services.thread_store),
                ThreadHistoryMode::Paginated,
                codex_thread_store::ResumeThreadParams {
                    thread_id,
                    history_revision: None,
                    rollout_path: selected.rollout_path.clone(),
                    history: None,
                    include_archived: true,
                    metadata: ThreadPersistenceMetadata {
                        cwd: Some(harness.config.cwd.to_path_buf()),
                        model_provider: harness.config.model_provider_id.clone(),
                        memory_mode: if harness.config.memories.generate_memories {
                            ThreadMemoryMode::Enabled
                        } else {
                            ThreadMemoryMode::Disabled
                        },
                        rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
                    },
                },
                /*resume_preparation*/ None,
            )
            .await
            .expect("reserve competing writer before recovery acquisition");
            let error = broken_thread
                .read_thread(
                    /*include_archived*/ true, /*include_history*/ false,
                )
                .await
                .expect_err("recovery must fail at duplicate writer acquisition");
            assert!(
                error.to_string().contains(&format!(
                    "thread {thread_id} already has a live local writer"
                )),
                "unexpected recovery failure: {error}"
            );
            assert!(!broken_thread.has_persistence());
            assert!(broken_thread.state_db().is_none());
            assert!(broken_thread.config_snapshot().await.ephemeral);
            assert_eq!(
                broken_thread
                    .session
                    .clone_history()
                    .await
                    .raw_items()
                    .collect::<Vec<_>>(),
                expected_live.iter().collect::<Vec<_>>(),
                "failed acquisition must preserve the newer live conversation",
            );
            competing_writer
                .flush()
                .await
                .expect("failed recovery must leave the competing writer owned and usable");
            competing_writer
                .shutdown()
                .await
                .expect("release the competing writer before retry");
            let retried = harness
                .manager
                .get_thread(thread_id)
                .await
                .expect("automatic recovery succeeds after writer ownership is released");
            assert!(Arc::ptr_eq(&retried, &broken_thread));
            assert!(Arc::ptr_eq(&retried.session, &broken_thread.session));
        }
        SavedThreadRepairRead::ConcurrentWithActiveTurn => {
            let active_turn = ActiveTurn::default();
            let turn_state = Arc::clone(&active_turn.turn_state);
            let (approval_tx, mut approval_rx) = tokio::sync::oneshot::channel();
            let approval_turn_id = "recovery-turn";
            turn_state.lock().await.insert_pending_approval(
                "pending during recovery".to_owned(),
                crate::state::PendingApproval {
                    sender: approval_tx,
                    kind: codex_protocol::approvals::ExecApprovalKind::Command,
                    turn_id: approval_turn_id.to_owned(),
                    command: Default::default(),
                },
                /*timeout_pause*/ None,
            );
            *broken_thread.session.active_turn.lock().await = Some(active_turn);
            let recording_context = broken_thread.session.new_inject_items_context().await;
            let recording_items = [concurrent_marker.clone()];
            let (read_result, lookup_result, ()) =
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    tokio::join!(
                        broken_thread.read_thread(
                            /*include_archived*/ true, /*include_history*/ true,
                        ),
                        harness.manager.get_thread(thread_id),
                        broken_thread.session.record_conversation_items(
                            &recording_context,
                            recording_context.model_info(),
                            &recording_items,
                        ),
                    )
                })
                .await
                .expect("concurrent repair must not deadlock");
            read_result.expect("direct read repairs persistence");
            let looked_up = lookup_result.expect("manager lookup repairs persistence");
            assert!(Arc::ptr_eq(&looked_up, &broken_thread));
            let active = broken_thread.session.active_turn.lock().await;
            assert!(Arc::ptr_eq(
                &active.as_ref().expect("active turn preserved").turn_state,
                &turn_state,
            ));
            assert!(matches!(
                approval_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            assert!(
                active
                    .as_ref()
                    .expect("active turn preserved")
                    .take_pending_approval("pending during recovery", Some(approval_turn_id))
                    .await
                    .is_some()
            );
            drop(active);
            *broken_thread.session.active_turn.lock().await = None;
            expected_live.push(concurrent_marker.clone());
            expected_persisted.push(&concurrent_marker);
        }
    }
    assert!(!broken_thread.config_snapshot().await.ephemeral);
    assert!(broken_thread.state_db().is_some());
    broken_thread
        .read_thread(
            /*include_archived*/ true, /*include_history*/ true,
        )
        .await
        .expect("repeated full read uses the repaired writer");
    assert_eq!(
        broken_thread
            .session
            .clone_history()
            .await
            .raw_items()
            .collect::<Vec<_>>(),
        expected_live.iter().collect::<Vec<_>>(),
        "reading the saved task must preserve its newer in-memory conversation",
    );
    broken_thread
        .inject_response_items(vec![repaired_marker.clone()])
        .await
        .expect("repaired task accepts another durable message");
    broken_thread
        .flush_rollout()
        .await
        .expect("repaired writer flushes without replacing the runtime");
    let history_before_shutdown = broken_thread.session.clone_history().await;
    broken_thread
        .shutdown_and_wait()
        .await
        .expect("release repaired writer before independent cold read");
    let disk_after_read = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let recovered_history = disk_after_read
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: true,
        })
        .await
        .expect("independent store reopens repaired history");
    let recovered_markers = recovered_history
        .items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(response)
                if response.item == saved_marker
                    || response.item == live_marker
                    || response.item == concurrent_marker
                    || response.item == repaired_marker =>
            {
                Some(&response.item)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    expected_persisted.push(&repaired_marker);
    assert_eq!(
        recovered_markers, expected_persisted,
        "repair persists the missing live message and new messages exactly once",
    );
    let mut desktop_history = codex_app_server_protocol::ThreadHistoryBuilder::new();
    for item in &recovered_history.items {
        desktop_history.handle_paginated_rollout_item(item);
    }
    let visible_message = |payload: &codex_app_server_protocol::ThreadItemPayload| match payload {
        codex_app_server_protocol::ThreadItemPayload::AgentMessage { id, text, .. }
            if Some(id.as_str()) == live_marker.id().map(std::convert::AsRef::as_ref) =>
        {
            Some(text.clone())
        }
        _ => None,
    };
    assert_eq!(
        desktop_history
            .finish()
            .iter()
            .flat_map(|turn| &turn.items)
            .filter_map(|item| visible_message(&item.payload))
            .collect::<Vec<_>>(),
        vec!["accepted only in the accidentally ephemeral runtime".to_owned()],
        "the recovered message must be visible in the full Desktop history",
    );
    let page = disk_after_read
        .list_items(codex_thread_store::ListItemsParams {
            thread_id,
            turn_id: None,
            item_ids: None,
            include_archived: true,
            position: None,
            page_size: 100,
            sort_direction: codex_thread_store::SortDirection::Asc,
            sort_key: codex_thread_store::ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("page repaired native history");
    assert!(page.next_cursor.is_none());
    assert_eq!(
        page.items
            .iter()
            .filter_map(|item| visible_message(&item.payload))
            .collect::<Vec<_>>(),
        vec!["accepted only in the accidentally ephemeral runtime".to_owned()],
        "the same recovered message must be visible through paginated history",
    );
    let turn_page = disk_after_read
        .list_turns(codex_thread_store::ListTurnsParams {
            thread_id,
            include_archived: true,
            cursor: None,
            page_size: 100,
            sort_direction: codex_thread_store::SortDirection::Asc,
            items_view: codex_thread_store::StoredTurnItemsView::Summary,
        })
        .await
        .expect("page repaired turns");
    assert!(turn_page.next_cursor.is_none());
    assert_eq!(
        turn_page
            .turns
            .iter()
            .flat_map(|turn| &turn.items)
            .filter_map(|item| visible_message(&item.payload))
            .collect::<Vec<_>>(),
        vec!["accepted only in the accidentally ephemeral runtime".to_owned()],
        "turn pagination must not drop an item whose original lifecycle event was unsaved",
    );
    let repaired_context = disk_after_read
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: true,
        })
        .await
        .expect("load repaired paginated model context");
    drop(disk_after_read);
    assert!(harness.manager.remove_thread(&thread_id).await.is_some());
    let resumed = harness
        .manager
        .resume_thread_with_history(
            harness.config.clone(),
            InitialHistory::Resumed(ResumedHistory {
                conversation_id: thread_id,
                history_revision: repaired_context.revision,
                history: Arc::new(repaired_context.items),
                rollout_path: Some(broken_thread.rollout_path().expect("repaired rollout path")),
            }),
            AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy")),
            /*parent_trace*/ None,
            ClientMcpExtensions::default(),
        )
        .await
        .expect("cold resume reopens the repaired checkpoint")
        .thread;
    assert!(!resumed.config_snapshot().await.ephemeral);
    assert_eq!(
        resumed
            .session
            .clone_history()
            .await
            .raw_items()
            .collect::<Vec<_>>(),
        history_before_shutdown.raw_items().collect::<Vec<_>>(),
        "cold resume preserves the entire surviving model history",
    );
    resumed
        .shutdown_and_wait()
        .await
        .expect("stop cold resumed task");
}

#[tokio::test]
async fn ensure_agent_loaded_preserves_materialized_ephemeral_target() {
    let harness = AgentControlHarness::new().await;
    let mut ephemeral_config = harness.config.clone();
    ephemeral_config.ephemeral = true;
    let thread_id = harness
        .control
        .spawn_agent(
            ephemeral_config,
            text_input("temporary task"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn temporary agent");
    let thread = harness
        .manager
        .get_thread(thread_id)
        .await
        .expect("temporary agent");
    persist_thread_for_tree_resume(&thread, "temporary context").await;
    thread
        .session
        .services
        .live_thread
        .as_ref()
        .expect("ephemeral new thread retains a deferred writer")
        .persist(PersistContext::Standard)
        .await
        .expect("materialize temporary context for debugging");
    let manager = harness.control.runtime.upgrade().expect("manager");
    assert!(
        harness
            .control
            .unload_agent_thread(&manager, thread_id)
            .await
            .expect("unload agent")
    );
    harness
        .control
        .ensure_agent_loaded(harness.config.clone(), thread_id)
        .await
        .expect("reload explicitly ephemeral target from persistent caller");
    let reloaded = harness
        .manager
        .get_thread(thread_id)
        .await
        .expect("reloaded temporary agent");
    assert!(!harness.config.ephemeral);
    assert!(reloaded.config_snapshot().await.ephemeral);
    assert!(reloaded.state_db().is_none());
    reloaded
        .shutdown_and_wait()
        .await
        .expect("shutdown temporary agent");
}

#[test_case::test_case(false; "concrete")]
#[test_case::test_case(true; "trait_send")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_agent_v1_cold_delivery_reloads_and_preserves_turn_ancestry(
    trait_send: bool,
) -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let responses = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("resp-v1-initial"),
                ev_completed("resp-v1-initial"),
            ]),
            sse(vec![
                ev_response_created("resp-v1-cold"),
                ev_completed("resp-v1-cold"),
            ]),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    config
        .features
        .disable(Feature::MultiAgentV2)
        .expect("test config should allow feature update");
    config
        .features
        .enable(Feature::Sqlite)
        .expect("test config should allow feature update");
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_reasoning_effort = Some(ReasoningEffort::High);
    config.model_providers.insert(
        config.model_provider_id.clone(),
        config.model_provider.clone(),
    );
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Paginated),
            thread_instructions_provider: Some(Arc::new(TestThreadInstructionsProvider {
                text: "preserve these inherited cold-delivery instructions".into(),
                shared: true,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await?;
    let parent_thread_id = parent.thread_id;
    let child_agent_path = trait_send.then(|| {
        AgentPath::root()
            .join("cold_v1_child")
            .expect("named message recipient")
    });
    let child_thread_id =
        make_cold_multi_agent_v1_child(&harness, parent_thread_id, child_agent_path.clone()).await;

    let parent_turn_id = "parent-turn-v1-cold";
    let root_turn_id = "root-turn-v1-cold";
    let mut sender_config = harness.config.clone();
    sender_config.ephemeral = true;
    if trait_send {
        // Trait dispatch must retain the concrete controller's lazy reload and delivery mode.
        let control: &dyn AgentControl = &harness.control;
        let mut resume_config = sender_config.clone();
        resume_config.model = Some("sender-model-must-not-replace-child".to_string());
        resume_config.model_reasoning_effort = Some(ReasoningEffort::Low);
        control
            .send(crate::SendRequest {
                caller: parent_thread_id,
                target: AgentTarget::Id(child_thread_id),
                resume_config: resume_config.clone(),
                input: AgentInput::Message {
                    message: AgentMessage::Plaintext("queued while cold".to_string()),
                    mode: MessageDeliveryMode::QueueOnly,
                    source_tool_call_id: None,
                    source_response_id: None,
                },
                start_options: TurnStartOptions::default(),
            })
            .await?;
        let reloaded = harness.manager.get_thread(child_thread_id).await?;
        let reloaded_turn = reloaded.session.new_default_turn().await;
        assert_eq!(
            reloaded_turn.model_info().slug,
            harness.config.model.as_deref().unwrap()
        );
        assert_eq!(
            reloaded_turn.reasoning_effort(),
            Some(&ReasoningEffort::High)
        );
        assert_eq!(
            reloaded.session.inherited_instructions().await.thread,
            parent.thread.session.inherited_instructions().await.thread,
        );
        assert_eq!(responses.requests().len(), 1);
        assert!(reloaded.session.active_turn.lock().await.is_none());
        let expected_communication = InterAgentCommunication::new(
            AgentPath::root(),
            child_agent_path.expect("trait delivery uses a named recipient"),
            Vec::new(),
            "Message Type: MESSAGE\nTask name: /root/cold_v1_child\nSender: /root\nPayload:\nqueued while cold"
                .to_string(),
            /*trigger_turn*/ false,
        );
        assert!(
            harness
                .manager
                .captured_ops()
                .iter()
                .any(|(thread_id, op)| {
                    *thread_id == child_thread_id
                        && matches!(op, Op::InterAgentCommunication { communication, .. }
                    if communication == &expected_communication)
                })
        );
        control
            .send(crate::SendRequest {
                caller: parent_thread_id,
                target: AgentTarget::Id(child_thread_id),
                resume_config,
                input: AgentInput::Message {
                    message: AgentMessage::Plaintext("cold v1 delivery".to_string()),
                    mode: MessageDeliveryMode::TriggerTurn,
                    source_tool_call_id: None,
                    source_response_id: None,
                },
                start_options: TurnStartOptions {
                    parent_turn_id: Some(parent_turn_id.to_string()),
                    root_turn_id: Some(root_turn_id.to_string()),
                    ..Default::default()
                },
            })
            .await?;
    } else {
        harness
            .control
            .deliver_input_to_agent(
                sender_config.clone(),
                child_thread_id,
                text_input("cold v1 delivery"),
                AgentInputDelivery::Queue,
                TurnStartOptions {
                    parent_turn_id: Some(parent_turn_id.to_string()),
                    root_turn_id: Some(root_turn_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("cold v1 delivery should reload and submit");
    }

    timeout(Duration::from_secs(10), async {
        loop {
            if responses.requests().len() == 2 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cold v1 delivery should reach the model");
    let requests = responses.requests();
    assert_eq!(requests.len(), 2);
    let cold_request = requests[1].body_json();
    assert_parent_turn(&cold_request, Some(parent_turn_id))?;
    assert_root_turn(&cold_request, Some(root_turn_id))?;
    if trait_send {
        assert_eq!(cold_request["model"], requests[0].body_json()["model"]);
        assert_eq!(cold_request["reasoning"]["effort"], "high");
        assert!(requests[1].body_contains_text("queued while cold"));
        assert!(
            requests[1].body_contains_text("preserve these inherited cold-delivery instructions")
        );
    }
    assert!(
        requests[1].body_contains_text("cold v1 delivery"),
        "the reloaded v1 agent should receive the submitted input"
    );
    assert!(
        harness.manager.get_thread(child_thread_id).await.is_ok(),
        "cold v1 delivery should restore the child in the live manager"
    );
    wait_for_agent_status(&harness.control, child_thread_id, |status| {
        matches!(status, AgentStatus::Completed(_))
    })
    .await;
    let reloaded_child = harness.manager.get_thread(child_thread_id).await?;
    assert!(sender_config.ephemeral);
    assert!(!reloaded_child.config_snapshot().await.ephemeral);
    assert!(reloaded_child.session.services.live_thread.is_some());
    assert!(reloaded_child.state_db().is_some());
    reloaded_child.shutdown_and_wait().await?;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let persisted = store
        .load_history(LoadThreadHistoryParams {
            thread_id: child_thread_id,
            include_archived: true,
        })
        .await?;
    if trait_send {
        // Trait delivery persists AgentMessage, not Message or a user-message event.
        let expected = "Message Type: NEW_TASK\nTask name: /root/cold_v1_child\nSender: /root\nPayload:\ncold v1 delivery";
        let persisted_deliveries = persisted
            .items
            .iter()
            .filter(|item| {
                let RolloutItem::ResponseItem(response) = item else {
                    return false;
                };
                let ResponseItem::AgentMessage { content, .. } = &response.item else {
                    return false;
                };
                matches!(content.as_slice(), [AgentMessageInputContent::InputText { text }] if text == expected)
            })
            .count();
        assert_eq!(persisted_deliveries, 1);
    } else {
        // Paginated rollouts persist ItemCompleted rather than legacy UserMessage events.
        let persisted_user_items = persisted
            .items
            .iter()
            .filter(|item| {
                matches!(
                    item,
                    RolloutItem::EventMsg { event: EventMsg::ItemCompleted(ItemCompletedEvent {
                        item: TurnItem::UserMessage(message),
                        ..
                    }), .. } if message.content == text_input("cold v1 delivery")
                        .iter().map(ResolvedUserInput::to_user_input).collect::<Vec<_>>()
                )
            })
            .count();
        assert_eq!(persisted_user_items, 1);
        let persisted_user_responses = persisted
            .items
            .iter()
            .filter(|item| {
                let RolloutItem::ResponseItem(response) = item else {
                    return false;
                };
                matches!(
                    &response.item,
                    ResponseItem::Message { role, content, .. }
                        if role == "user"
                            && matches!(content.as_slice(), [ContentItem::InputText { text }]
                                if text == "cold v1 delivery")
                )
            })
            .count();
        assert_eq!(persisted_user_responses, 1);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_agent_delivery_uses_captured_local_image_after_file_removal() -> anyhow::Result<()> {
    use base64::Engine;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let server = start_mock_server().await;
    let responses = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("initial"),
                ev_completed("initial"),
            ]),
            sse(vec![ev_response_created("image"), ev_completed("image")]),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    config.features.disable(Feature::MultiAgentV2)?;
    config.features.enable(Feature::Sqlite)?;
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_providers.insert(
        config.model_provider_id.clone(),
        config.model_provider.clone(),
    );
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions::new(harness.config.clone()))
        .await?;
    let child = make_cold_multi_agent_v1_child(&harness, parent.thread_id, None).await;
    let path = harness.config.codex_home.join("captured-attachment.png");
    tokio::fs::write(
        &path,
        base64::engine::general_purpose::STANDARD.decode(PNG)?,
    )
    .await?;
    let image = ResolvedUserInput::from_client(UserInput::LocalImage {
        path: path.to_path_buf(),
        detail: None,
    });
    tokio::fs::remove_file(&path).await?;
    harness
        .control
        .deliver_input_to_agent(
            harness.config.clone(),
            child,
            vec![ResolvedUserInput::text("captured image".to_string()), image],
            AgentInputDelivery::Queue,
            TurnStartOptions::default(),
        )
        .await?;
    timeout(Duration::from_secs(10), async {
        while responses.requests().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let requests = responses.requests();
    let images = requests[1].message_input_image_urls("user");
    assert_eq!(images, [format!("data:image/png;base64,{PNG}")]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_rollback_preserves_child_country_override() -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let _response = mount_sse_once(
        &server,
        sse(vec![
            ev_response_created("initial"),
            ev_completed("initial"),
        ]),
    )
    .await;
    let (home, mut config) = test_config().await;
    config.features.disable(Feature::MultiAgentV2)?;
    config.features.enable(Feature::Sqlite)?;
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_providers.insert(
        config.model_provider_id.clone(),
        config.model_provider.clone(),
    );
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            request_country: RequestCountry::from_iso_code("US")?,
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await?;
    let child_id = make_cold_multi_agent_v1_child(&harness, parent.thread_id, None).await;
    harness
        .control
        .ensure_agent_loaded(harness.config.clone(), child_id)
        .await?;
    let child = harness.manager.get_thread(child_id).await?;
    let child_country = RequestCountry::from_iso_code("CA")?;
    child
        .session
        .update_settings(SessionSettingsUpdate {
            step_settings: StepSettingsUpdate {
                request_country: Some(child_country.clone()),
                ..Default::default()
            },
            ..Default::default()
        })
        .await?;
    let source = child.session_source.clone();
    let config = child.config().await.as_ref().clone();
    let instructions = child.session.inherited_instructions().await;
    let lifecycle = harness.control.runtime.registry.agent_lifecycle(child_id);
    let state = harness.control.runtime.upgrade()?;
    assert!(
        harness
            .control
            .unload_agent_thread(&state, child_id)
            .await?
    );
    harness.control.forget_agent_residency(child_id);
    harness
        .control
        .runtime
        .registry
        .release_spawned_thread(child_id);
    harness
        .control
        .resume_agent_from_rollout_with_ownership_and_instructions(
            config,
            child_id,
            source,
            ownership::ResumedThreadOwnership::Transfer,
            Some(instructions),
            lifecycle,
            Some(child_country.clone()),
        )
        .await?;
    let restored = harness.manager.get_thread(child_id).await?;
    assert_eq!(
        restored.config_snapshot().await.request_country,
        child_country
    );
    assert_eq!(
        parent.thread.config_snapshot().await.request_country,
        RequestCountry::from_iso_code("US")?
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_delivery_waits_for_completion_cleanup_before_reloading() -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let _initial_response = mount_sse_once(
        &server,
        sse(vec![
            ev_response_created("resp-v1-race-initial"),
            ev_completed("resp-v1-race-initial"),
        ]),
    )
    .await;
    let (home, mut config) = test_config().await;
    config
        .features
        .disable(Feature::MultiAgentV2)
        .expect("test config should allow feature update");
    config
        .features
        .enable(Feature::Sqlite)
        .expect("test config should allow feature update");
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_providers.insert(
        config.model_provider_id.clone(),
        config.model_provider.clone(),
    );
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let child_thread_id =
        make_cold_multi_agent_v1_child(&harness, parent_thread_id, /*agent_path*/ None).await;
    let lifecycle = harness
        .control
        .runtime
        .registry
        .agent_lifecycle(child_thread_id)
        .expect("cold child should remain registered");
    let completion_registration = lifecycle
        .try_start_completion_watcher()
        .expect("test should own the simulated completion cleanup");
    let cleanup_transition = lifecycle.lock_transition().await;
    let communication = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::try_from("/root/cold_v1_child").expect("test agent path"),
        Vec::new(),
        "queue after completion cleanup".to_string(),
        /*trigger_turn*/ false,
    );
    let expected = (
        child_thread_id,
        Op::InterAgentCommunication {
            communication: communication.clone(),
            start_options: TurnStartOptions::default(),
        },
    );
    let control = harness.control.clone();
    let delivery_config = harness.config.clone();
    let mut delivery = tokio::spawn(async move {
        control
            .deliver_inter_agent_communication_to_agent(
                delivery_config,
                child_thread_id,
                communication,
                AgentCommunicationContext::new(AgentCommunicationKind::Message, parent_thread_id),
                AgentInputDelivery::Queue,
                TurnStartOptions::default(),
            )
            .await
    });

    assert!(
        timeout(Duration::from_millis(100), &mut delivery)
            .await
            .is_err(),
        "delivery must wait while completion cleanup owns the transition"
    );
    assert!(matches!(
        harness.manager.get_thread(child_thread_id).await,
        Err(err) if matches!(err.details(), CodexErrorDetails::ThreadNotFound(id) if *id == child_thread_id)
    ));
    drop(cleanup_transition);
    assert!(
        timeout(Duration::from_millis(100), &mut delivery)
            .await
            .is_err(),
        "delivery must still wait for the completion watcher to publish cleanup completion"
    );
    assert!(matches!(
        harness.manager.get_thread(child_thread_id).await,
        Err(err) if matches!(err.details(), CodexErrorDetails::ThreadNotFound(id) if *id == child_thread_id)
    ));

    drop(completion_registration);
    timeout(Duration::from_secs(10), delivery)
        .await
        .expect("delivery should finish after completion cleanup")
        .expect("delivery task should not panic")
        .expect("delivery should reload the child");
    assert!(
        harness
            .manager
            .captured_ops()
            .iter()
            .any(|entry| captured_op_matches(entry, &expected)),
        "delivery should submit exactly after the cold reload is admitted"
    );
    assert!(
        harness.manager.get_thread(child_thread_id).await.is_ok(),
        "delivery should reload the child once cleanup is complete"
    );
    harness
        .manager
        .get_thread(child_thread_id)
        .await?
        .shutdown_and_wait()
        .await?;
    Ok(())
}

#[tokio::test]
async fn resume_agent_from_rollout_does_not_reopen_v2_descendants() {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    let mut harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    harness.control = harness.control.runtime.control(parent_thread_id.into());
    let worker_path = AgentPath::root().join("worker").expect("worker path");
    let worker_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello worker"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(worker_path.clone()),
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("worker spawn should succeed");
    let reviewer_path = worker_path.join("reviewer").expect("reviewer path");
    let reviewer_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello reviewer"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: worker_thread_id,
                depth: 2,
                agent_path: Some(reviewer_path.clone()),
                agent_nickname: None,
                agent_role: Some("reviewer".to_string()),
            })),
        )
        .await
        .expect("reviewer spawn should succeed");
    let sibling_thread_id = harness
        .spawn_anonymous_child(parent_thread_id, SpawnAgentOptions::default())
        .await;

    let worker_thread = harness
        .manager
        .get_thread(worker_thread_id)
        .await
        .expect("worker thread should exist");
    let reviewer_thread = harness
        .manager
        .get_thread(reviewer_thread_id)
        .await
        .expect("reviewer thread should exist");
    let sibling_thread = harness
        .manager
        .get_thread(sibling_thread_id)
        .await
        .expect("sibling thread should exist");
    persist_thread_for_tree_resume(&parent_thread, "parent persisted").await;
    persist_thread_for_tree_resume(&worker_thread, "worker persisted").await;
    persist_thread_for_tree_resume(&reviewer_thread, "reviewer persisted").await;
    persist_thread_for_tree_resume(&sibling_thread, "sibling persisted").await;
    wait_for_live_thread_spawn_children(
        &harness.control,
        parent_thread_id,
        &[worker_thread_id, sibling_thread_id],
    )
    .await;
    wait_for_live_thread_spawn_children(&harness.control, worker_thread_id, &[reviewer_thread_id])
        .await;

    let report = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    assert_eq!(report.submit_failed, Vec::<ThreadId>::new());
    assert_eq!(report.timed_out, Vec::<ThreadId>::new());

    let resumed_manager = ThreadManager::with_models_provider_home_and_state_for_tests(
        CodexAuth::from_api_key("dummy"),
        harness.config.model_provider.clone(),
        harness.config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        harness.state_db.clone(),
    );
    let resumed_control = resumed_manager
        .agent_control()
        .runtime
        .control(parent_thread_id.into());
    let resumed_parent_thread_id = resumed_control
        .resume_agent_from_rollout(
            harness.config.clone(),
            parent_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("v2 root resume should succeed");
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    resumed_control
        .runtime
        .register_session_root(parent_thread_id, /*current_parent_thread_id*/ None);
    assert_ne!(
        resumed_control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_thread_not_loaded(&resumed_manager, worker_thread_id).await;
    assert_thread_not_loaded(&resumed_manager, reviewer_thread_id).await;
    assert_thread_not_loaded(&resumed_manager, sibling_thread_id).await;
    for thread_id in [worker_thread_id, sibling_thread_id] {
        resumed_control
            .ensure_open_agent_known_by_id(parent_thread_id, thread_id)
            .await
            .expect("selected persisted agent should register lazily");
    }

    resumed_control
        .close_agent(worker_thread_id)
        .await
        .expect("closing a restored sibling should succeed");

    let closed_worker = resumed_control.runtime.ensure_agent_known(worker_thread_id);
    let surviving_sibling = resumed_control
        .runtime
        .ensure_agent_known(sibling_thread_id);
    assert!(closed_worker.is_err());
    assert!(surviving_sibling.is_ok());
    assert_thread_not_loaded(&resumed_manager, sibling_thread_id).await;
}

/// Distinguishes global instructions from the thread provider in fork requests.
struct TestUserInstructionsProvider(&'static str);

impl UserInstructionsProvider for TestUserInstructionsProvider {
    fn load_user_instructions(&self) -> LoadInstructionsFuture<'_> {
        Box::pin(async move {
            LoadedUserInstructions {
                instructions: Some(Instructions {
                    text: self.0.to_string(),
                    source: None,
                }),
                warnings: Vec::new(),
            }
        })
    }
}

struct TestThreadInstructionsProvider {
    text: RwLock<&'static str>,
    shared: bool,
}

impl ThreadInstructionsProvider for TestThreadInstructionsProvider {
    fn share_with_subagents(&self) -> bool {
        self.shared
    }

    fn load_thread_instructions(&self) -> LoadInstructionsFuture<'_> {
        let instructions = Instructions {
            text: self
                .text
                .read()
                .expect("read thread instructions")
                .to_string(),
            source: None,
        };
        Box::pin(async move {
            LoadedUserInstructions {
                instructions: Some(instructions),
                warnings: Vec::new(),
            }
        })
    }
}

#[test_case::test_case(false, false; "snapshot")]
#[test_case::test_case(true, false; "shared")]
#[test_case::test_case(false, true; "unshared_grandchild_without_loaded_parent")]
#[test_case::test_case(true, true; "shared_grandchild_without_loaded_parent")]
#[tokio::test]
async fn cold_resume_with_thread_instructions_preserves_lazy_v2_child_inheritance(
    shared: bool,
    nested: bool,
) {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    let admitted_country = RequestCountry::from_iso_code("DE").unwrap();
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            request_country: admitted_country.clone(),
            history_mode: Some(ThreadHistoryMode::Legacy),
            thread_instructions_provider: Some(Arc::new(TestThreadInstructionsProvider {
                text: "initial thread instructions".into(),
                shared,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start parent with thread instructions");
    let parent_thread_id = parent.thread_id;
    let control = &parent
        .thread
        .session
        .services
        .local_agent_runtime
        .control(parent.thread.session.session_id());
    let worker_thread_id =
        spawn_v2_reload_test_child(control, harness.config.clone(), &parent.thread, "worker")
            .await
            .thread_id;
    let worker = harness
        .manager
        .get_thread(worker_thread_id)
        .await
        .expect("worker should be loaded");
    persist_thread_for_tree_resume(&parent.thread, "parent persisted").await;
    persist_thread_for_tree_resume(&worker, "worker persisted").await;
    wait_for_live_thread_spawn_children(control, parent_thread_id, &[worker_thread_id]).await;

    let target_thread_id = if nested {
        let grandchild_id =
            spawn_v2_reload_test_child(control, harness.config.clone(), &worker, "reviewer")
                .await
                .thread_id;
        let grandchild = harness
            .manager
            .get_thread(grandchild_id)
            .await
            .expect("grandchild is loaded");
        persist_thread_for_tree_resume(&grandchild, "grandchild persisted").await;
        wait_for_live_thread_spawn_children(control, worker_thread_id, &[grandchild_id]).await;
        grandchild_id
    } else {
        worker_thread_id
    };

    let stored_parent = parent
        .thread
        .read_thread(
            /*include_archived*/ true, /*include_history*/ true,
        )
        .await
        .expect("read parent history");
    let initial_history = InitialHistory::Resumed(ResumedHistory {
        history_revision: None,
        conversation_id: parent_thread_id,
        history: Arc::new(stored_parent.history.expect("parent history").items),
        rollout_path: stored_parent.rollout_path,
    });
    let report = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    assert_eq!(report.submit_failed, Vec::<ThreadId>::new());
    assert_eq!(report.timed_out, Vec::<ThreadId>::new());

    let resumed_manager = ThreadManager::with_models_provider_home_and_state_for_tests(
        CodexAuth::from_api_key("dummy"),
        harness.config.model_provider.clone(),
        harness.config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        harness.state_db.clone(),
    );
    let provider: Arc<dyn ThreadInstructionsProvider> = Arc::new(TestThreadInstructionsProvider {
        text: "resumed thread instructions".into(),
        shared,
    });
    let resumed_parent = resumed_manager
        .start_thread(StartThreadOptions {
            request_country: admitted_country.clone(),
            initial_history,
            session_source: Some(SessionSource::Exec),
            thread_instructions_provider: Some(provider.clone()),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("cold resume parent with updated thread instructions");
    let thread_instructions = Instructions {
        text: "resumed thread instructions".to_string(),
        source: None,
    };
    assert_eq!(
        resumed_parent
            .thread
            .session
            .inherited_instructions()
            .await
            .thread,
        Some(thread_instructions.clone()),
    );
    assert_thread_not_loaded(&resumed_manager, worker_thread_id).await;

    if nested {
        let session = &resumed_parent.thread.session;
        let turn = session.new_default_turn().await;
        session
            .services
            .local_agent_runtime
            .register_session_root(parent_thread_id, turn.parent_thread_id);
        assert_eq!(turn.request_country(), &admitted_country);
        let mut issuing_step = StepContext::for_test(Arc::clone(&turn));
        let issuing_country = RequestCountry::from_iso_code("US").unwrap();
        update_selected_settings_for_test(
            Arc::make_mut(&mut Arc::make_mut(&mut issuing_step).settings),
            |selected| selected.request_country = issuing_country,
        );
        SendMessageHandler
            .handle(ToolInvocation {
                session: Arc::clone(session),
                step_context: issuing_step,
                cancellation_token: CancellationToken::new(),
                tracker: Default::default(),
                call_id: "queue-only-cold-load".into(),
                tool_name: codex_tools::ToolName::plain("send_message"),
                source: ToolCallSource::DirectPlaintextMessage,
                payload: ToolPayload::Function {
                    arguments: serde_json::json!({
                        "target": target_thread_id.to_string(),
                        "message": "hello after resume",
                    })
                    .to_string(),
                },
                native_call: None,
                environments: Default::default(),
            })
            .await
            .expect("queue-only message should reload the grandchild");
        assert_thread_not_loaded(&resumed_manager, worker_thread_id).await;
    } else {
        resumed_manager
            .ensure_multi_agent_v2_child_loaded(worker_thread_id)
            .await
            .expect("resume v2 worker on demand");
    }
    let resumed_target = resumed_manager
        .get_thread(target_thread_id)
        .await
        .expect("resumed target should be loaded");
    assert_eq!(
        resumed_target.config_snapshot().await.request_country,
        if nested {
            RequestCountry::UNKNOWN
        } else {
            admitted_country
        },
    );
    let inherited = resumed_target.session.inherited_instructions().await;
    let root_provider = resumed_parent
        .thread
        .session
        .inherited_instructions()
        .await
        .thread_provider;
    assert_eq!(
        inherited
            .thread_provider
            .as_ref()
            .map(|inherited| root_provider
                .as_ref()
                .is_some_and(|root| Arc::ptr_eq(inherited, root))),
        shared.then_some(true),
    );
    assert_eq!(
        inherited.thread,
        (!nested || shared).then_some(thread_instructions),
    );
}

enum InstructionsReloadTarget {
    Sibling,
    Root,
}

#[test_case::test_case(false, InstructionsReloadTarget::Sibling; "snapshot_is_not_shared")]
#[test_case::test_case(true, InstructionsReloadTarget::Sibling; "shared_provider_survives")]
#[test_case::test_case(true, InstructionsReloadTarget::Root; "root_reuses_surviving_shared_provider")]
#[tokio::test]
async fn v2_reload_preserves_shared_instructions_after_root_unloads(
    shared: bool,
    reload_target: InstructionsReloadTarget,
) {
    let (home, mut config) = test_config().await;
    config
        .features
        .enable(Feature::MultiAgentV2)
        .expect("enable multi-agent v2");
    config
        .features
        .enable(Feature::Sqlite)
        .expect("enable SQLite");
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let provider = Arc::new(TestThreadInstructionsProvider {
        text: "initial thread instructions".into(),
        shared,
    });
    let root = harness
        .manager
        .start_thread(StartThreadOptions {
            thread_instructions_provider: Some(provider.clone()),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start root");
    let expected_provider = root
        .thread
        .session
        .inherited_instructions()
        .await
        .thread_provider;
    let control = &root
        .thread
        .session
        .services
        .local_agent_runtime
        .control(root.thread.session.session_id());
    let sender_id =
        spawn_v2_reload_test_child(control, harness.config.clone(), &root.thread, "sender")
            .await
            .thread_id;
    let target_id = match reload_target {
        InstructionsReloadTarget::Root => root.thread_id,
        InstructionsReloadTarget::Sibling => {
            spawn_v2_reload_test_child(control, harness.config.clone(), &root.thread, "target")
                .await
                .thread_id
        }
    };
    let sender = harness
        .manager
        .get_thread(sender_id)
        .await
        .expect("loaded sender");
    let target = harness
        .manager
        .get_thread(target_id)
        .await
        .expect("loaded target");
    persist_thread_for_tree_resume(&root.thread, "root persisted").await;
    persist_thread_for_tree_resume(&sender, "sender persisted").await;
    if matches!(reload_target, InstructionsReloadTarget::Sibling) {
        persist_thread_for_tree_resume(&target, "target persisted").await;
        target.shutdown_and_wait().await.expect("shut down target");
        assert!(harness.manager.remove_thread(&target_id).await.is_some());
    }
    root.thread
        .shutdown_and_wait()
        .await
        .expect("shut down root");
    assert!(
        harness
            .manager
            .remove_thread(&root.thread_id)
            .await
            .is_some()
    );
    assert_thread_not_loaded(&harness.manager, root.thread_id).await;
    drop(root);
    drop(target);

    *provider.text.write().expect("update thread instructions") =
        "updated while target was unloaded";
    let sender_turn = sender.session.new_default_turn().await;
    sender
        .session
        .services
        .agent_control
        .send(crate::SendRequest {
            caller: sender_id,
            target: crate::AgentTarget::Id(target_id),
            resume_config: crate::agent::child_config::build_agent_resume_config(&sender_turn)
                .expect("capture resume config"),
            input: crate::AgentInput::Message {
                message: AgentMessage::Plaintext("wake the unloaded target".to_string()),
                mode: MessageDeliveryMode::QueueOnly,
                source_tool_call_id: None,
                source_response_id: None,
            },
            start_options: TurnStartOptions {
                root_turn_id: sender_turn.turn_metadata_state.root_turn_id(),
                turn_trigger: sender_turn.turn_metadata_state.current_turn_trigger(),
                cyber_access_program: sender_turn.cyber_access_program,
                ..Default::default()
            },
        })
        .await
        .expect("reload target from a surviving child");
    let resumed = harness
        .manager
        .get_thread(target_id)
        .await
        .expect("reloaded target");
    let inherited = resumed.session.inherited_instructions().await;
    assert_eq!(
        inherited
            .thread_provider
            .as_ref()
            .map(|provider| expected_provider
                .as_ref()
                .is_some_and(|root| Arc::ptr_eq(provider, root))),
        shared.then_some(true)
    );
    assert_eq!(
        inherited.thread.map(|instructions| instructions.text),
        shared.then(|| "updated while target was unloaded".to_string())
    );

    *provider.text.write().expect("update thread instructions") =
        "updated after target was reloaded";
    resumed
        .session
        .capture_step_context(
            resumed.session.new_default_turn().await,
            &CancellationToken::new(),
        )
        .await
        .expect("capture next request");
    assert_eq!(
        resumed
            .session
            .inherited_instructions()
            .await
            .thread
            .map(|instructions| instructions.text),
        shared.then(|| "updated after target was reloaded".to_string())
    );
}

#[tokio::test]
async fn resumed_root_reuses_or_freezes_surviving_shared_instructions() {
    let harness = AgentControlHarness::new().await;
    let id = ThreadId::new();
    let original = Arc::new(TestThreadInstructionsProvider {
        text: "shared snapshot".into(),
        shared: true,
    });
    let shared = harness
        .manager
        .agent_control()
        .runtime
        .root_thread_instructions_provider(id, Some(original.clone()))
        .expect("shared provider");
    let snapshot = shared.load_thread_instructions().await;
    let reused = harness
        .manager
        .agent_control()
        .runtime
        .root_thread_instructions_provider(id, /*provider*/ None)
        .expect("reuse the live tree's provider");
    assert!(Arc::ptr_eq(&shared, &reused));
    assert_eq!(reused.load_thread_instructions().await, snapshot);

    let reused = harness
        .manager
        .agent_control()
        .runtime
        .root_thread_instructions_provider(id, Some(reused))
        .expect("reuse the shared wrapper supplied during root reload");
    assert!(Arc::ptr_eq(&shared, &reused));
    *original.text.write().expect("update shared provider") = "updated shared instructions";
    assert_eq!(
        reused.load_thread_instructions().await,
        original.load_thread_instructions().await
    );

    let replacement = Arc::new(TestThreadInstructionsProvider {
        text: "replacement shared instructions".into(),
        shared: true,
    });
    let replaced = harness
        .manager
        .agent_control()
        .runtime
        .root_thread_instructions_provider(id, Some(replacement.clone()))
        .expect("replace the underlying provider");
    assert!(Arc::ptr_eq(&shared, &replaced));
    let snapshot = replacement.load_thread_instructions().await;
    assert_eq!(reused.load_thread_instructions().await, snapshot);

    let private = Arc::new(TestThreadInstructionsProvider {
        text: "private replacement".into(),
        shared: false,
    });
    let root_only = harness
        .manager
        .agent_control()
        .runtime
        .root_thread_instructions_provider(id, Some(private.clone()))
        .expect("private root provider");
    *original.text.write().expect("update old provider") = "stale shared update";
    *replacement.text.write().expect("update replaced provider") = "another stale shared update";
    assert_eq!(shared.load_thread_instructions().await, snapshot);
    assert_eq!(
        root_only.load_thread_instructions().await,
        private.load_thread_instructions().await
    );
}

#[tokio::test]
async fn spawn_agent_creates_thread_and_sends_prompt() {
    let harness = AgentControlHarness::new().await;
    let thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("spawned"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed");
    let thread = harness
        .manager
        .get_thread(thread_id)
        .await
        .expect("thread should be registered");
    wait_for_recorded_user_message(thread.as_ref(), "spawned").await;
}

#[test_case::test_case(None, ReasoningEffort::Medium; "model default")]
#[test_case::test_case(Some(ReasoningEffort::Ultra), ReasoningEffort::XHigh; "resolved ultra")]
#[tokio::test]
async fn v2_spawn_resolves_reported_effort_without_changing_child_selection(
    selected_effort: Option<ReasoningEffort>,
    reported_effort: ReasoningEffort,
) {
    let (home, mut config) = test_config().await;
    config
        .features
        .enable(Feature::MultiAgentV2)
        .expect("enable v2");
    config.model_reasoning_effort = selected_effort.clone();
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_id, parent) = harness.start_thread().await;
    let source = thread_spawn_source(
        parent_id,
        &parent.session_source,
        next_thread_spawn_depth(&parent.session_source),
        /*agent_role*/ None,
        Some("worker".to_string()),
    )
    .expect("child source");
    let (agent, snapshot) = harness
        .control
        .spawn(SpawnRequest {
            caller: parent_id,
            config: harness.config.clone(),
            input: AgentInput::Message {
                message: AgentMessage::Plaintext("child task".to_string()),
                mode: MessageDeliveryMode::TriggerTurn,
                source_tool_call_id: None,
                source_response_id: None,
            },
            source,
            options: SpawnAgentOptions {
                parent_thread_id: Some(parent_id),
                ..Default::default()
            },
        })
        .await
        .expect("spawn child");
    let child = harness
        .manager
        .get_thread(agent.thread_id)
        .await
        .expect("child is registered");
    assert_eq!(
        (
            snapshot.reasoning_effort,
            child.config_snapshot().await.reasoning_effort,
        ),
        (Some(reported_effort), selected_effort),
    );
    child.shutdown_and_wait().await.expect("shutdown child");
    parent.shutdown_and_wait().await.expect("shutdown parent");
}

/// Pending configuration reaches descendants even when their root metadata differs.
#[tokio::test]
async fn pending_environment_failure_reaches_child_and_grandchild() {
    let (home, mut config) = test_config().await;
    for feature in [
        Feature::DeferredExecutor,
        Feature::MultiAgentV2,
        Feature::Sqlite,
    ] {
        config.features.enable(feature).expect("enable feature");
    }
    config.model = Some("gpt-5.6-sol".to_string());
    config.agent_max_depth = 2;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let cwd = PathUri::from_abs_path(&harness.config.codex_home);
    let pending = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: codex_exec_server::LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: cwd.clone(),
        workspace_roots: vec![cwd.clone()],
        config: EnvironmentConfigState::Pending,
    };
    // Only the second root's environment is selected. Inherited root lists can therefore
    // give this root a different position without changing which configuration to follow.
    let roots = ["unselected", codex_exec_server::LOCAL_ENVIRONMENT_ID]
        .into_iter()
        .map(|environment_id| SelectedCapabilityRoot {
            id: environment_id.to_string(),
            location: CapabilityRootLocation::Environment {
                environment_id: environment_id.to_string(),
                path: cwd.clone(),
            },
        })
        .collect::<Vec<_>>();
    let mut thread_extension_init = ExtensionDataInit::new();
    thread_extension_init.insert(roots);
    let root = harness
        .manager
        .start_thread(StartThreadOptions {
            environments: Some(vec![pending.clone().into_request()]),
            thread_extension_init,
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start root")
        .thread;
    let control = root
        .session
        .services
        .local_agent_runtime
        .control(root.session.session_id());
    let mut parent = Arc::clone(&root);
    let mut descendants = Vec::new();
    for name in ["child", "grandchild"] {
        let agent =
            spawn_v2_reload_test_child(&control, harness.config.clone(), &parent, name).await;
        let thread = harness
            .manager
            .get_thread(agent.thread_id)
            .await
            .expect("get descendant");
        let selections = thread.environment_selections().await;
        assert_eq!(
            selections
                .clone()
                .into_iter()
                .map(TurnEnvironmentSelection::into_request)
                .collect::<Vec<_>>(),
            vec![pending.clone().into_request()],
        );
        descendants.push((Arc::clone(&thread), selections));
        parent = thread;
    }

    let error = "root could not prepare the environment";
    root.environment_failed(&pending, error.to_string())
        .await
        .expect("fail root environment");
    timeout(Duration::from_secs(/*secs*/ 5), async {
        for (thread, mut expected) in descendants {
            for selection in &mut expected {
                selection.config = EnvironmentConfigState::Failed(error.to_string());
            }
            while thread.environment_selections().await != expected {
                sleep(Duration::from_millis(/*millis*/ 10)).await;
            }
        }
    })
    .await
    .expect("both descendants should receive the root failure");
}

/// A worker inherits its session’s alias store even when its own rollout has a different lifetime.
#[test_case::test_case(true; "ephemeral root with durable child")]
#[test_case::test_case(false; "durable root with ephemeral child")]
#[tokio::test]
async fn child_shares_model_id_mapping_with_root(ephemeral: bool) -> anyhow::Result<()> {
    use codex_protocol::protocol::InternalSessionSource;

    let mut harness = AgentControlHarness::new().await;
    harness.config.ephemeral = ephemeral;
    let (parent_id, parent) = harness.start_thread().await;
    let mut config = harness.config.clone();
    config.ephemeral = !ephemeral;
    let mut options = StartThreadOptions::new(config);
    options.session_source = Some(SessionSource::Internal(InternalSessionSource::Guardian));
    let child = harness
        .manager
        .spawn_internal_session(parent_id, options)
        .await?
        .thread;

    assert!(Arc::ptr_eq(
        &child.session.services.model_id_mapping,
        &parent.session.services.model_id_mapping
    ));
    child.shutdown_and_wait().await?;
    parent.shutdown_and_wait().await?;
    Ok(())
}

/// A hosted resume keeps its aliases when only a sibling still holds the session mapping.
#[tokio::test]
async fn hosted_child_reuses_live_ephemeral_mapping_on_resume() -> anyhow::Result<()> {
    use crate::agent::host::InheritedSessionId;
    use codex_environment_id::EnvironmentIdPair;
    use codex_environment_id::RegisteredEnvironmentId;

    let mut harness = AgentControlHarness::new().await;
    let child_config = harness.config.clone();
    harness.config.ephemeral = true;
    let (root_id, root) = harness.start_thread().await;
    let mut sibling_options = StartThreadOptions::new(harness.config.clone());
    sibling_options.session_source = Some(SessionSource::Custom("host".into()));
    sibling_options
        .thread_extension_init
        .insert(InheritedSessionId(root.session.session_id()));
    let sibling = harness.manager.start_thread(sibling_options).await?;
    let mut options = StartThreadOptions::new(child_config.clone());
    options.session_source = Some(SessionSource::Custom("host".into()));
    options
        .thread_extension_init
        .insert(InheritedSessionId(root.session.session_id()));
    let child = harness.manager.start_thread(options).await?;
    let ci = RegisteredEnvironmentId::new("ci");
    assert!(Arc::ptr_eq(
        &root.session.services.model_id_mapping,
        &child.thread.session.services.model_id_mapping
    ));
    let assigned = child
        .thread
        .session
        .services
        .model_id_mapping
        .get_or_assign::<EnvironmentIdPair>(ci.clone())
        .await?;
    child.thread.ensure_rollout_materialized().await;
    child.thread.flush_rollout().await?;
    let thread_id = child.thread_id;
    let rollout_path = child.thread.rollout_path();
    child.thread.shutdown_and_wait().await?;
    harness.manager.remove_thread(&thread_id).await;
    drop(child);
    root.shutdown_and_wait().await?;
    harness.manager.remove_thread(&root_id).await;
    drop(root);

    // Hosted resumes recover the session ID from the rollout. The host cannot supply it again.
    let history = harness
        .manager
        .thread_store()
        .load_latest_model_context(codex_thread_store::LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await?;
    let resumed = harness
        .manager
        .resume_thread_with_history(
            child_config,
            InitialHistory::Resumed(ResumedHistory {
                history_revision: history.revision,
                conversation_id: thread_id,
                history: Arc::new(history.items),
                rollout_path,
            }),
            harness.manager.auth_manager(),
            /*parent_trace*/ None,
            ClientMcpExtensions::default(),
        )
        .await?;
    let resumed_ids = &resumed.thread.session.services.model_id_mapping;
    assert_eq!(
        resumed_ids.get_or_assign::<EnvironmentIdPair>(ci).await?,
        assigned
    );
    assert!(Arc::ptr_eq(
        &sibling.thread.session.services.model_id_mapping,
        resumed_ids
    ));
    resumed.thread.shutdown_and_wait().await?;
    sibling.thread.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test]
async fn ephemeral_spawn_does_not_persist_agent_graph_edge() {
    let (home, mut config) = test_config().await;
    config.ephemeral = true;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("spawned"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            })),
        )
        .await
        .expect("ephemeral agent spawn should succeed");

    let persisted_children = harness
        .state_db
        .as_ref()
        .expect("manager should retain state db")
        .list_thread_spawn_children(parent_thread_id)
        .await
        .expect("persisted child list should load");
    assert_eq!(persisted_children, Vec::<ThreadId>::new());
    assert!(
        harness.manager.get_thread(child_thread_id).await.is_ok(),
        "ephemeral child should remain live"
    );
}

/// New children inherit omitted plugin choices independently of copied history;
/// explicit choices, including an empty list, override the parent's selection.
#[test_case::test_case(None, None, vec!["parent-plugin".to_string()]; "fresh inherits")]
#[test_case::test_case(None, Some(vec!["child-plugin".to_string()]), vec!["child-plugin".to_string()]; "fresh overrides")]
#[test_case::test_case(None, Some(Vec::new()), Vec::new(); "fresh clears")]
#[test_case::test_case(Some(SpawnAgentForkMode::FullHistory), None, vec!["parent-plugin".to_string()]; "fork inherits")]
#[test_case::test_case(Some(SpawnAgentForkMode::FullHistory), Some(vec!["child-plugin".to_string()]), vec!["child-plugin".to_string()]; "fork overrides")]
#[test_case::test_case(Some(SpawnAgentForkMode::FullHistory), Some(Vec::new()), Vec::new(); "fork clears")]
#[tokio::test]
async fn spawn_agent_disabled_plugins_follow_parent_unless_overridden(
    fork_mode: Option<SpawnAgentForkMode>,
    disabled_plugin_ids: Option<Vec<String>>,
    expected: Vec<String>,
) {
    let harness = AgentControlHarness::new().await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Paginated),
            environments: Some(Vec::new()),
            disabled_plugin_ids: Some(vec!["parent-plugin".to_string()]),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start parent with a disabled plugin");
    let parent_spawn_call_id = "spawn-plugin-child";
    let parent_turn = parent.thread.session.new_default_turn().await;
    parent
        .thread
        .session
        .record_conversation_items(
            parent_turn.as_ref(),
            parent_turn.model_info(),
            &[spawn_agent_call(parent_spawn_call_id)],
        )
        .await;
    let child_thread_id = harness
        .spawn_anonymous_child(
            parent.thread_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: fork_mode
                    .as_ref()
                    .map(|_| parent_spawn_call_id.to_string()),
                fork_mode,
                disabled_plugin_ids,
                ..Default::default()
            },
        )
        .await;
    let child = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child should be registered");
    assert_eq!(
        child.thread_settings_snapshot().await.disabled_plugin_ids,
        expected
    );

    harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("shut down child");
    parent
        .thread
        .shutdown_and_wait()
        .await
        .expect("shut down parent");
}

#[test_case::test_case(false; "parent in session source")]
#[test_case::test_case(true; "parent in session source and options")]
#[tokio::test]
async fn spawn_agent_fork_from_paginated_parent_uses_model_context_prefix(
    include_parent_in_options: bool,
) {
    let harness = AgentControlHarness::new().await;
    let client_mcp_extensions =
        ClientMcpExtensions::new([(OPENAI_FORM_EXTENSION_ID.to_string(), serde_json::json!({}))]);
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Paginated),
            environments: Some(Vec::new()),
            client_mcp_extensions: client_mcp_extensions.clone(),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start paginated parent");
    let parent_thread_id = parent.thread_id;
    let parent_thread = parent.thread;
    parent_thread
        .inject_response_items(vec![user_message("paginated parent context")])
        .await
        .expect("inject paginated parent context");
    let turn_context = parent_thread.session.new_default_turn().await;
    let parent_spawn_call_id = "spawn-call-paginated".to_string();
    parent_thread
        .session
        .record_conversation_items(
            turn_context.as_ref(),
            turn_context.model_info(),
            &[spawn_agent_call(&parent_spawn_call_id)],
        )
        .await;
    let mut inherited_context = ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: "developer".to_string(),
        content: vec![ContentItem::InputText {
            text: "id-less inherited context".to_string(),
        }],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    };
    parent_thread
        .session
        .persist_rollout_items(&[
            rollout_response_item(inherited_context.clone()),
            RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                content_token_count: None,
                thread_id: parent_thread_id,
                turn_id: "parent-turn".to_string(),
                item: TurnItem::UserMessage(UserMessageItem {
                    id: "parent-user".to_string(),
                    client_id: None,
                    content: Vec::new(),
                }),
                started_at_ms: Some(0),
                completed_at_ms: 1,
            })),
            RolloutItem::EventMsg(EventMsg::ThreadSettingsApplied(
                ThreadSettingsAppliedEvent {
                    thread_id: Some(parent_thread_id),
                    thread_settings: ThreadSettingsSnapshot {
                        spawn_environment_ids: None,
                        spawn_service_tier_override: None,
                        disabled_plugin_ids: Vec::new(),
                        guardian_retention: None,
                        model: "parent-only-model".to_string(),
                        model_provider_id: "parent-only-provider".to_string(),
                        service_tier: None,
                        approval_policy: AskForApproval::Never,
                        approvals_reviewer: ApprovalsReviewer::User,
                        requested_approvals_reviewer: None,
                        permission_profile: PermissionProfile::workspace_write(),
                        active_permission_profile: None,
                        cwd: harness.config.cwd.clone(),
                        runtime_workspace_roots: None,
                        environments: None,
                        workspace_roots: None,
                        profile_workspace_roots: None,
                        windows_sandbox_level: None,
                        reasoning_effort: None,
                        reasoning_summary: None,
                        personality: None,
                        collaboration_mode: CollaborationMode {
                            mode: ModeKind::Default,
                            settings: Settings {
                                model: "parent-only-model".to_string(),
                                reasoning_effort: None,
                                developer_instructions: None,
                            },
                        },
                    },
                },
            )),
        ])
        .await;

    let child_thread_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                // The source identifies the parent in both cases. Fork startup must
                // resolve it before inheriting client MCP settings, not just for metadata.
                parent_thread_id: include_parent_in_options.then_some(parent_thread_id),
                fork_parent_spawn_call_id: Some(parent_spawn_call_id),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let child_history = child_thread.session.clone_history().await;
    assert!(
        history_contains_text(child_history.raw_items(), "paginated parent context"),
        "bounded parent context should remain model-visible to the child"
    );
    child_thread.ensure_rollout_materialized().await;
    child_thread
        .flush_rollout()
        .await
        .expect("child rollout should flush");
    let rollout_path = child_thread
        .rollout_path()
        .expect("child rollout should exist");
    let lines = std::fs::read_to_string(&rollout_path)
        .expect("read child rollout")
        .lines()
        .map(|line| codex_rollout::parse_rollout_line(line).expect("parse rollout line"))
        .collect::<Vec<_>>();
    let RolloutItem::SessionMeta(meta_line) = &lines[0].item else {
        panic!("child rollout should start with session metadata");
    };
    assert_eq!(meta_line.meta.history_mode, ThreadHistoryMode::Paginated);
    assert_eq!(meta_line.meta.parent_thread_id, Some(parent_thread_id));
    assert_eq!(meta_line.meta.forked_from_id, Some(parent_thread_id));
    assert_eq!(child_thread.client_mcp_extensions(), client_mcp_extensions);
    let prefix_end = usize::try_from(
        meta_line
            .meta
            .subagent_history_start_ordinal
            .expect("paginated child should mark its local history boundary"),
    )
    .expect("history boundary should fit in usize");
    let copied_prefix = &lines[1..prefix_end];
    let copied_idless_context = copied_prefix
        .iter()
        .find_map(|line| match &line.item {
            RolloutItem::ResponseItem(response_item)
                if serde_json::to_string(&response_item.item)
                    .expect("serialize response item")
                    .contains("id-less inherited context") =>
            {
                Some(response_item)
            }
            _ => None,
        })
        .expect("copied prefix should contain inherited response item");
    assert!(
        copied_idless_context.id().is_some_and(|id| !id.is_empty()),
        "copied model context should receive response item ids before persistence"
    );
    inherited_context.set_id(copied_idless_context.id().cloned());
    assert_eq!(copied_idless_context.item, inherited_context);
    // Replay classifies unannotated legacy content without rewriting the copied record.
    let ResponseItem::Message {
        internal_chat_message_metadata_passthrough,
        ..
    } = &mut inherited_context
    else {
        unreachable!("inherited context is a message");
    };
    *internal_chat_message_metadata_passthrough = Some(InternalChatMessageMetadataPassthrough {
        content_item_kinds: Some(vec![ContentItemKind("unknown".to_string())]),
        ..Default::default()
    });
    assert_eq!(
        child_history
            .raw_items()
            .find(|item| item.id() == copied_idless_context.id()),
        Some(&inherited_context),
        "the child should see the backfilled item with its replay annotations"
    );
    let copied_parent_context_count = lines
        .iter()
        .filter(|line| {
            serde_json::to_string(&line.item)
                .expect("serialize rollout item")
                .contains("paginated parent context")
        })
        .count();
    assert_eq!(
        copied_parent_context_count, 1,
        "copied model context should be persisted once"
    );
    assert!(
        !copied_prefix.iter().any(|line| {
            matches!(
                &line.item,
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_) | EventMsg::ThreadSettingsApplied(_),
                    ..
                }
            )
        }),
        "copied non-structural presentation and metadata records should not enter the child rollout"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown before resume should submit");
    let resumed_thread_id = harness
        .control
        .resume_agent_from_rollout(harness.config.clone(), child_thread_id, SessionSource::Exec)
        .await
        .expect("self-contained copied-prefix child should resume");
    let resumed_thread = harness
        .manager
        .get_thread(resumed_thread_id)
        .await
        .expect("resumed copied-prefix child should be registered");
    let resumed_history = resumed_thread.session.clone_history().await;
    assert!(
        history_contains_text(resumed_history.raw_items(), "paginated parent context"),
        "resumed copied-prefix child should reconstruct inherited model context"
    );
    assert_eq!(
        resumed_history
            .raw_items()
            .find(|item| item.id() == copied_idless_context.id()),
        Some(&inherited_context),
        "cold resume should preserve the backfilled ID and replay annotations"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test]
async fn full_history_agent_fork_uses_nonlocal_thread_store() {
    let (home, config) = test_config().await;
    let store = Arc::new(InMemoryThreadStore::default());
    let auth_manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy"));
    let manager = ThreadManager::new(
        &config,
        crate::build_startup_models(
            &config,
            auth_manager,
            uuid::Uuid::new_v4().to_string(),
            Arc::new(ModelCatalogSettings::disk(config.codex_home.to_path_buf())),
        ),
        crate::CodexAppsToolsCache::default(),
        SessionSource::Exec,
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        empty_extension_registry(),
        Arc::new(crate::test_support::EmptyUserInstructionsProvider),
        /*analytics_events_client*/ None,
        crate::thread_manager::passthrough_image_store(),
        store.clone(),
        /*agent_graph_store*/ None,
        /*attestation_provider*/ None,
        /*external_time_provider*/ None,
    );
    let control = manager.agent_control();
    let harness = AgentControlHarness {
        _home: home,
        config,
        state_db: None,
        manager,
        control,
    };
    let (parent_id, parent) = harness.start_thread().await;
    parent
        .inject_response_items(vec![user_message("nonlocal source history")])
        .await
        .expect("record parent message");
    let spawn_call_id = "nonlocal-full-history-spawn";
    let turn = parent.session.new_default_turn().await;
    parent
        .session
        .record_conversation_items(&turn, turn.model_info(), &[spawn_agent_call(spawn_call_id)])
        .await;

    let child_id = harness
        .spawn_anonymous_child(
            parent_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(spawn_call_id.to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let child = harness.manager.get_thread(child_id).await.expect("child");
    assert!(history_contains_text(
        child.session.clone_history().await.raw_items(),
        "nonlocal source history",
    ));
    child.flush_rollout().await.expect("flush child history");
    let stored_child = store
        .read_thread(ReadThreadParams {
            thread_id: child_id,
            include_archived: false,
            include_history: true,
        })
        .await
        .expect("read copied child history");
    let items = stored_child.history.expect("child history").items;
    let response_items = items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(envelope) => Some(envelope.item.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(history_contains_text(
        &response_items,
        "nonlocal source history"
    ));
    assert!(
        items
            .iter()
            .all(|item| !matches!(item, RolloutItem::RolloutReference(_))),
        "nonlocal stores must not depend on local rollout segments",
    );
    child.shutdown_and_wait().await.expect("shutdown child");
    parent.shutdown_and_wait().await.expect("shutdown parent");
}

#[tokio::test]
async fn failed_fork_flush_shuts_down_and_unregisters_only_the_child() {
    let harness = AgentControlHarness::new().await;
    let (parent_id, parent) = harness.start_thread().await;
    let child = harness
        .manager
        .start_thread(StartThreadOptions {
            session_source: Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: parent_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start child before final durability barrier");
    child
        .thread
        .session
        .live_thread()
        .expect("child persistence")
        .discard()
        .await
        .expect("remove writer to inject a durability-barrier failure");
    let expected_error = child
        .thread
        .flush_rollout()
        .await
        .expect_err("missing writer");
    let state = harness.control.runtime.upgrade().expect("live manager");
    let error = state
        .flush_fork_or_shutdown(&child)
        .await
        .expect_err("fork must report its failed durability barrier");
    assert_eq!(
        error.to_string(),
        CodexErr::from(expected_error).to_string()
    );
    timeout(Duration::from_secs(5), child.thread.wait_until_terminated())
        .await
        .expect("failed child runtime should terminate");
    assert_thread_not_loaded(&harness.manager, child.thread_id).await;
    assert_eq!(harness.manager.list_thread_ids().await, vec![parent_id]);
    assert!(Arc::ptr_eq(
        &harness
            .manager
            .get_thread(parent_id)
            .await
            .expect("parent remains registered"),
        &parent,
    ));
    parent
        .flush_rollout()
        .await
        .expect("parent writer remains live");
    parent.shutdown_and_wait().await.expect("shutdown parent");
}

#[tokio::test]
async fn self_contained_paginated_forks_work_without_state_db() {
    let harness = AgentControlHarness::new_without_state_db().await;
    let (parent_thread_id, parent_thread) = harness.start_paginated_thread().await;
    parent_thread
        .inject_response_items(vec![user_message("paginated source without sqlite")])
        .await
        .expect("inject source message");
    let parent_spawn_call_id = "spawn-call-without-sqlite";
    let turn_context = parent_thread.session.new_default_turn().await;
    parent_thread
        .session
        .record_conversation_items(
            turn_context.as_ref(),
            turn_context.model_info(),
            &[spawn_agent_call(parent_spawn_call_id)],
        )
        .await;
    parent_thread.ensure_rollout_materialized().await;
    parent_thread
        .flush_rollout()
        .await
        .expect("parent rollout should flush");

    let full_history_child_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id.to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let full_history_child = harness
        .manager
        .get_thread(full_history_child_id)
        .await
        .expect("FullHistory child should exist");
    assert!(history_contains_text(
        full_history_child.session.clone_history().await.raw_items(),
        "paginated source without sqlite",
    ));

    let snapshot_child = harness
        .manager
        .spawn_legacy_subagent(
            parent_thread_id,
            StartThreadOptions::new(harness.config.clone()),
        )
        .await
        .expect("snapshot child should spawn without sqlite");
    assert!(history_contains_text(
        snapshot_child
            .thread
            .session
            .clone_history()
            .await
            .raw_items(),
        "paginated source without sqlite",
    ));
}

#[tokio::test]
async fn full_history_fork_copies_paginated_history_base_lineage_across_resume() {
    let harness = AgentControlHarness::new().await;
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let source_thread_id = ThreadId::new();
    let lineage_thread_id = ThreadId::new();
    let create_params =
        |thread_id: ThreadId, history_base: Option<HistoryPosition>| CreateThreadParams {
            creator_user_id: None,
            creator_account_id: None,
            session_id: source_thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: history_base.map(|_| source_thread_id),
            last_inherited_turn_id: None,
            attached_thread: false,
            parent_thread_id: history_base.map(|_| source_thread_id),
            source: SessionSource::Exec,
            thread_source: None,
            originator: "test_originator".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Paginated,
            history_base,
            inherited_history_visibility: InheritedHistoryVisibility::Full,
            subagent_history_start_ordinal: None,
            persistence_mode: ThreadPersistenceMode::Durable,
            initial_rollout_ordinal: 0,
            initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
            runtime_workspace_roots: None,
            metadata: ThreadPersistenceMetadata {
                cwd: Some(harness.config.cwd.to_path_buf()),
                model_provider: harness.config.model_provider_id.clone(),
                memory_mode: ThreadMemoryMode::Enabled,
                rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
            },
        };
    let user_item = |text: &str| {
        rollout_response_item(ResponseItem::Message {
            id: None,
            status: None,
            encrypted_content: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: text.to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        })
    };

    store
        .create_thread(create_params(source_thread_id, None))
        .await
        .expect("create history source");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![user_item("source before child boundary")],
        })
        .await
        .expect("append source prefix");
    store
        .persist_thread(source_thread_id, PersistContext::Standard)
        .await
        .expect("persist source prefix");
    let source_path = store
        .live_rollout_path(source_thread_id)
        .await
        .expect("source rollout path");
    let source_bytes = std::fs::read(&source_path).expect("read source prefix");
    let source_end_ordinal = source_bytes
        .split_inclusive(|byte| *byte == b'\n')
        .map(|line| {
            codex_rollout::parse_rollout_line_bytes(line)
                .expect("parse source rollout line")
                .ordinal
                .expect("paginated source ordinal")
        })
        .max()
        .expect("source rollout ordinal")
        + 1;
    let history_base = HistoryPosition {
        thread_id: source_thread_id,
        end_ordinal_exclusive: source_end_ordinal,
        end_byte_offset: u64::try_from(source_bytes.len()).expect("source prefix byte offset"),
    };

    store
        .create_thread(create_params(lineage_thread_id, Some(history_base)))
        .await
        .expect("create history-base child");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: lineage_thread_id,
            items: vec![user_item("history-base child suffix")],
        })
        .await
        .expect("append history-base child suffix");
    store
        .persist_thread(lineage_thread_id, PersistContext::Standard)
        .await
        .expect("persist history-base child suffix");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: source_thread_id,
            items: vec![user_item("source after child boundary")],
        })
        .await
        .expect("append source suffix after child boundary");
    store
        .shutdown_thread(source_thread_id)
        .await
        .expect("close history source");
    store
        .shutdown_thread(lineage_thread_id)
        .await
        .expect("close history-base child");

    let lineage_prepared = store
        .prepare_fork(codex_thread_store::PrepareForkParams {
            thread_id: lineage_thread_id,
            boundary: codex_thread_store::ForkBoundary::Latest,
        })
        .await
        .expect("freeze history-base child");
    let reference_thread_id = ThreadId::new();
    let mut reference_params = create_params(reference_thread_id, None);
    reference_params.forked_from_id = Some(lineage_thread_id);
    reference_params.parent_thread_id = Some(lineage_thread_id);
    reference_params.initial_rollout_ordinal = lineage_prepared
        .frozen_segment
        .as_ref()
        .expect("durable fork freezes its source")
        .next_rollout_ordinal
        .unwrap_or_default();
    store
        .create_thread(reference_params)
        .await
        .expect("create pre-fix reference-backed descendant");
    store
        .persist_thread(reference_thread_id, PersistContext::Standard)
        .await
        .expect("persist pre-fix reference-backed descendant");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: reference_thread_id,
            items: vec![RolloutItem::RolloutReference(
                lineage_prepared
                    .frozen_segment
                    .as_ref()
                    .expect("durable fork freezes its source")
                    .reference
                    .clone(),
            )],
        })
        .await
        .expect("append pre-fix reference-backed descendant");
    store
        .shutdown_thread(reference_thread_id)
        .await
        .expect("close pre-fix reference-backed descendant");
    drop(lineage_prepared);

    let prepared = store
        .prepare_fork_without_response_history(codex_thread_store::PrepareForkParams {
            thread_id: reference_thread_id,
            boundary: codex_thread_store::ForkBoundary::Latest,
        })
        .await
        .expect("prepare excludeTurns history-base child for thread/fork");
    assert!(
        prepared.frozen_segment.is_some(),
        "excludeTurns preparation must freeze the inherited boundary"
    );
    let (prepared_child, _) = harness
        .manager
        .fork_prepared_thread(
            StartThreadOptions::new(harness.config.clone()),
            prepared,
            InheritedHistoryVisibility::Full,
        )
        .await
        .expect("thread/fork should copy the complete history-base lineage");
    let prepared_child_history = prepared_child.thread.session.clone_history().await;
    assert!(history_contains_text(
        prepared_child_history.raw_items(),
        "source before child boundary"
    ));
    assert!(history_contains_text(
        prepared_child_history.raw_items(),
        "history-base child suffix"
    ));
    assert!(!history_contains_text(
        prepared_child_history.raw_items(),
        "source after child boundary"
    ));
    prepared_child.thread.ensure_rollout_materialized().await;
    prepared_child
        .thread
        .flush_rollout()
        .await
        .expect("persist prepared full-history child");
    let prepared_child_lines = std::fs::read_to_string(
        prepared_child
            .thread
            .rollout_path()
            .expect("prepared full-history child rollout path"),
    )
    .expect("read prepared full-history child rollout")
    .lines()
    .map(|line| codex_rollout::parse_rollout_line(line).expect("parse child rollout line"))
    .collect::<Vec<_>>();
    let persisted_history = codex_rollout::materialize_rollout_items(
        harness.config.codex_home.as_path(),
        &prepared_child
            .thread
            .rollout_path()
            .expect("prepared child rollout"),
    )
    .await
    .expect("resolve persisted prepared child");
    assert!(
        !serde_json::to_string(&persisted_history)
            .unwrap()
            .contains("source after child boundary")
    );
    assert!(prepared_child_lines.iter().any(|line| {
        serde_json::to_string(&line.item)
            .expect("serialize prepared child item")
            .contains("source before child boundary")
    }));
    assert!(prepared_child_lines.iter().any(|line| {
        serde_json::to_string(&line.item)
            .expect("serialize prepared child item")
            .contains("history-base child suffix")
    }));
    prepared_child
        .thread
        .submit(Op::Shutdown {})
        .await
        .expect("shutdown prepared full-history child");

    harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            reference_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("resume history-base child");
    let lineage_thread = harness
        .manager
        .get_thread(reference_thread_id)
        .await
        .expect("resumed history-base child should exist");
    let spawn_call_id = "spawn-call-history-base";
    let turn_context = lineage_thread.session.new_default_turn().await;
    lineage_thread
        .session
        .record_conversation_items(
            turn_context.as_ref(),
            turn_context.model_info(),
            &[spawn_agent_call(spawn_call_id)],
        )
        .await;
    let full_history_child_id = harness
        .spawn_anonymous_child(
            reference_thread_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(spawn_call_id.to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let full_history_child = harness
        .manager
        .get_thread(full_history_child_id)
        .await
        .expect("full-history child should exist");
    let child_history = full_history_child.session.clone_history().await;
    assert!(history_contains_text(
        child_history.raw_items(),
        "source before child boundary"
    ));
    assert!(history_contains_text(
        child_history.raw_items(),
        "history-base child suffix"
    ));
    assert!(!history_contains_text(
        child_history.raw_items(),
        "source after child boundary"
    ));
    full_history_child.ensure_rollout_materialized().await;
    full_history_child
        .flush_rollout()
        .await
        .expect("persist full-history child");
    let persisted_lines = std::fs::read_to_string(
        full_history_child
            .rollout_path()
            .expect("full-history child rollout path"),
    )
    .expect("read full-history child rollout")
    .lines()
    .map(|line| codex_rollout::parse_rollout_line(line).expect("parse child rollout line"))
    .collect::<Vec<_>>();
    assert!(
        persisted_lines
            .iter()
            .all(|line| !matches!(line.item, RolloutItem::RolloutReference(_)))
    );

    let spawned_child = harness
        .manager
        .spawn_legacy_subagent(
            reference_thread_id,
            StartThreadOptions::new(harness.config.clone()),
        )
        .await
        .expect("spawn_subagent should copy the complete history-base lineage");
    let spawned_history = spawned_child.thread.session.clone_history().await;
    assert!(history_contains_text(
        spawned_history.raw_items(),
        "source before child boundary"
    ));
    assert!(history_contains_text(
        spawned_history.raw_items(),
        "history-base child suffix"
    ));
    assert!(!history_contains_text(
        spawned_history.raw_items(),
        "source after child boundary"
    ));
    spawned_child.thread.ensure_rollout_materialized().await;
    spawned_child
        .thread
        .flush_rollout()
        .await
        .expect("persist spawn_subagent child");
    // Interrupted subagent forks share immutable history; FullHistory above copies it.
    let spawned_lines = codex_rollout::materialize_rollout_lines(
        harness.config.codex_home.as_path(),
        &spawned_child
            .thread
            .rollout_path()
            .expect("spawn_subagent child rollout path"),
    )
    .await
    .expect("materialize persisted subagent history");
    assert!(spawned_lines.iter().any(|line| {
        serde_json::to_string(&line.item)
            .expect("serialize spawn_subagent child item")
            .contains("source before child boundary")
    }));
    assert!(spawned_lines.iter().any(|line| {
        serde_json::to_string(&line.item)
            .expect("serialize spawn_subagent child item")
            .contains("history-base child suffix")
    }));
    spawned_child
        .thread
        .submit(Op::Shutdown {})
        .await
        .expect("shutdown spawn_subagent child");

    harness
        .control
        .shutdown_live_agent(full_history_child_id)
        .await
        .expect("shutdown full-history child");
    harness
        .control
        .shutdown_live_agent(reference_thread_id)
        .await
        .expect("shutdown reference-backed parent");
    harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            full_history_child_id,
            SessionSource::Exec,
        )
        .await
        .expect("reopen full-history child");
    let reopened_child = harness
        .manager
        .get_thread(full_history_child_id)
        .await
        .expect("reopened full-history child should exist");
    let reopened_history = reopened_child.session.clone_history().await;
    assert!(history_contains_text(
        reopened_history.raw_items(),
        "source before child boundary"
    ));
    assert!(history_contains_text(
        reopened_history.raw_items(),
        "history-base child suffix"
    ));
    assert!(!history_contains_text(
        reopened_history.raw_items(),
        "source after child boundary"
    ));
    harness
        .control
        .shutdown_live_agent(full_history_child_id)
        .await
        .expect("shutdown reopened full-history child");
}

#[test_case::test_case(false; "plain_messages")]
#[test_case::test_case(true; "compacted_messages")]
#[tokio::test]
async fn full_history_fork_persists_metadata_only_sanitization(compacted: bool) {
    let (home, mut config) = test_config().await;
    config.features.enable(Feature::MultiAgentV2).unwrap();
    config
        .features
        .enable(Feature::GuardianThreadContext)
        .unwrap();
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_id, parent) = harness.start_paginated_thread().await;
    let turn = parent.session.new_default_turn().await;
    let mut items = ["user", "assistant"].map(|role| codex_history::ResponseItemEnvelope {
        item: ResponseItem::Message {
            id: Some(ResponseItemId::from_server(format!("metadata-only-{role}"))),
            status: None,
            encrypted_content: None,
            role: role.to_string(),
            content: vec![ContentItem::InputText {
                text: format!("unchanged {role} payload"),
            }],
            phase: (role == "assistant").then_some(MessagePhase::FinalAnswer),
            internal_chat_message_metadata_passthrough: Some(
                InternalChatMessageMetadataPassthrough {
                    content_item_kinds: Some(vec![ContentItemKind("unknown".to_string())]),
                    ..Default::default()
                },
            ),
        },
        metadata: Some(codex_history::CodexHarnessMetadata {
            user_input_order: Some(7),
            sender_user_messages: Some(Box::new(codex_history::SenderUserMessages {
                receiver_turn_id: "parent-turn".to_string(),
                receiver_message_id: format!("metadata-only-{role}"),
                text: "Parent-only sender context".to_string(),
            })),
            history_truncation_token_limit: Some(8000),
            ..Default::default()
        }),
    });
    // Both persistence variants retain the same originating turn and creation time.
    for envelope in &mut items {
        crate::session::session::Session::stamp_response_item_for_history(
            &mut envelope.item,
            &turn.sub_id,
        );
    }
    if compacted {
        let step = parent
            .session
            .capture_step_context(
                Arc::clone(&turn),
                &tokio_util::sync::CancellationToken::new(),
            )
            .await
            .expect("capture compacted fixture step");
        let world_state = parent
            .session
            .build_world_state_for_step(&step, true)
            .await
            .expect("build compacted fixture world state");
        let prepared_window_advance = parent.session.prepare_auto_compact_window_advance().await;
        parent
            .session
            .replace_compacted_history(
                &turn,
                items.to_vec(),
                step.to_turn_context_item(),
                world_state.render_full().0,
                Default::default(),
                crate::compact::CompactedHistoryMetadata {
                    input_goal_ids: Default::default(),
                    message: String::new(),
                    compaction_response_id: None,
                    compaction_model_hash: None,
                    reviewer_compaction_hash: None,
                    prepared_window_advance,
                },
            )
            .await
            .expect("persist compacted metadata fixture");
    } else {
        parent
            .session
            .record_annotated_conversation_items(&turn, turn.model_info(), items.to_vec())
            .await;
    }
    let recorded_parent_items = parent
        .session
        .clone_history()
        .await
        .annotated_items()
        .iter()
        .filter(|envelope| {
            matches!(&envelope.item, ResponseItem::Message { id: Some(id), .. } if id.starts_with("metadata-only-"))
        })
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(recorded_parent_items.len(), items.len());
    for (index, expected) in items.iter_mut().enumerate() {
        let metadata = expected.metadata.as_mut().expect("source metadata");
        metadata.history_sequence = Some(index as u64 + 1);
        metadata.sampled_through_sequence = Some(0);
    }
    if !compacted {
        for (expected, recorded) in items.iter_mut().zip(&recorded_parent_items) {
            let source = recorded
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.retained_source.as_ref())
                .expect("ordinary parent messages capture retained-source provenance");
            let ResponseItem::Message {
                id: Some(id), role, ..
            } = &expected.item
            else {
                unreachable!("fixture contains identified messages");
            };
            assert_eq!(
                source.id,
                codex_history::RetainedSourceId {
                    message_id: id.to_string(),
                    turn_id: turn.sub_id.clone(),
                    role: if role == "user" {
                        codex_history::RetainedSourceRole::User
                    } else {
                        codex_history::RetainedSourceRole::Assistant
                    },
                }
            );
            assert_eq!(source.complete, role == "assistant");
            assert!(!source.revision.as_str().is_empty());
            expected
                .metadata
                .as_mut()
                .expect("source metadata")
                .retained_source = Some(source.clone());
        }
    }
    assert_eq!(recorded_parent_items, items.to_vec());
    let spawn_call_id = "spawn-metadata-only";
    parent
        .session
        .record_conversation_items(&turn, turn.model_info(), &[spawn_agent_call(spawn_call_id)])
        .await;
    let child_id = harness
        .spawn_anonymous_child(
            parent_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(spawn_call_id.to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let child = harness
        .manager
        .get_thread(child_id)
        .await
        .expect("forked child");
    let expected = items.map(|mut envelope| {
        let metadata = envelope.metadata.as_mut().expect("source metadata");
        metadata.sender_user_messages = None;
        metadata.user_input_order = None;
        metadata.inherited_user_message = true;
        envelope
    });
    let assert_model_history = |history: &crate::context_manager::ContextManager| {
        let selected = history.annotated_items().iter().filter(|envelope| {
            matches!(&envelope.item, ResponseItem::Message { id: Some(id), .. } if id.starts_with("metadata-only-"))
        }).cloned().collect::<Vec<_>>();
        assert_eq!(
            selected,
            expected.to_vec(),
            "fork must only change parent-scoped metadata"
        );
    };
    assert_model_history(&child.session.clone_history().await);
    let parent_after_fork = parent.session.clone_history().await;
    assert_eq!(
        parent_after_fork
            .annotated_items()
            .iter()
            .filter(|envelope| {
                matches!(&envelope.item, ResponseItem::Message { id: Some(id), .. } if id.starts_with("metadata-only-"))
            })
            .cloned()
            .collect::<Vec<_>>(),
        recorded_parent_items,
        "fork sanitization must not change the parent envelopes"
    );
    child.ensure_rollout_materialized().await;
    child.flush_rollout().await.expect("flush sanitized child");
    let child_path = child.rollout_path().expect("child rollout");
    let persisted = std::fs::read_to_string(&child_path)
        .expect("read child rollout")
        .lines()
        .map(|line| {
            codex_rollout::parse_rollout_line(line)
                .expect("decode child rollout")
                .item
        })
        .collect::<Vec<_>>();
    // Reusing either ancestor pointer would restore the original sender metadata on cold resume.
    assert!(persisted.iter().all(|item| match item {
        RolloutItem::SessionMeta(meta) => meta.meta.history_base.is_none(),
        RolloutItem::RolloutReference(_) => false,
        _ => true,
    }));
    let persisted_messages = persisted.iter().flat_map(|item| match item {
        RolloutItem::ResponseItem(envelope) => std::slice::from_ref(envelope),
        RolloutItem::Compacted(compaction) => compaction.replacement_history.as_deref().unwrap_or_default(),
        _ => &[],
    }).filter(|envelope| {
        matches!(&envelope.item, ResponseItem::Message { id: Some(id), .. } if id.starts_with("metadata-only-"))
    }).collect::<Vec<_>>();
    for envelope in &expected {
        assert!(
            persisted_messages.contains(&envelope),
            "sanitized metadata must be durable"
        );
    }
    assert!(
        persisted_messages
            .iter()
            .all(|envelope| expected.contains(envelope))
    );
    harness
        .control
        .shutdown_live_agent(child_id)
        .await
        .expect("unload child");
    harness
        .control
        .shutdown_live_agent(parent_id)
        .await
        .expect("unload parent");
    let cold_manager = ThreadManager::with_models_provider_home_and_state_for_tests(
        CodexAuth::from_api_key("dummy"),
        harness.config.model_provider.clone(),
        harness.config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        harness.state_db.clone(),
    );
    cold_manager
        .agent_control()
        .resume_agent_from_rollout(harness.config.clone(), child_id, SessionSource::Exec)
        .await
        .expect("cold resume sanitized child");
    let resumed = cold_manager.get_thread(child_id).await.expect("cold child");
    assert_model_history(&resumed.session.clone_history().await);
    cold_manager
        .agent_control()
        .shutdown_live_agent(child_id)
        .await
        .expect("close cold child");
}

#[test_case::test_case(MultiAgentVersion::V1, true, false; "v1_gate_enabled")]
#[test_case::test_case(MultiAgentVersion::V2, false, false; "v2_gate_disabled")]
#[test_case::test_case(MultiAgentVersion::V2, true, true; "v2_gate_enabled")]
#[tokio::test]
async fn spawn_agent_without_fork_from_paginated_parent_stays_fresh_and_paginated(
    multi_agent_version: MultiAgentVersion,
    dynamic_tools_enabled: bool,
    inherits_dynamic_tools: bool,
) {
    let mut harness = AgentControlHarness::new().await;
    harness.config.agent_max_depth = 2;
    harness
        .config
        .multi_agent_v2
        .max_concurrent_threads_per_session = 2;
    let features = &mut harness.config.features;
    features
        .disable(Feature::MultiAgentV2)
        .expect("disable raw v2 feature");
    if dynamic_tools_enabled {
        features.enable(Feature::MultiAgentV2DynamicTools)
    } else {
        features.disable(Feature::MultiAgentV2DynamicTools)
    }
    .expect("configure dynamic tool inheritance");
    let dynamic_tools = vec![codex_protocol::dynamic_tools::DynamicToolSpec::Function(
        codex_protocol::dynamic_tools::DynamicToolFunctionSpec {
            name: "echo".to_string(),
            description: "Return the supplied message.".to_string(),
            input_schema: serde_json::json!({"type": "object", "properties": {"message": {"type": "string"}}}),
            output_schema: None,
            defer_loading: false,
        },
    )];
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Paginated),
            environments: Some(Vec::new()),
            dynamic_tools: dynamic_tools.clone(),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start parent with dynamic tools");
    let root_thread = parent.thread;
    assert_eq!(
        root_thread
            .session
            .set_multi_agent_version_if_unset(multi_agent_version),
        multi_agent_version
    );
    let parent_thread = if multi_agent_version == MultiAgentVersion::V2 {
        let parent_id = harness
            .spawn_anonymous_child(root_thread.session.thread_id, SpawnAgentOptions::default())
            .await;
        let parent = harness
            .manager
            .get_thread(parent_id)
            .await
            .expect("resident parent");
        parent.session.mark_interrupted();
        *parent.session.active_turn.lock().await = None;
        let _ = parent.session.input_queue.drain_mailbox_input_items().await;
        parent
    } else {
        Arc::clone(&root_thread)
    };
    let parent_thread_id = parent_thread.session.thread_id;
    parent_thread
        .inject_response_items(vec![user_message("parent-only context")])
        .await
        .expect("inject parent-only context");

    let child_thread_id = spawn_v2_reload_test_child(
        &harness.control,
        harness.config.clone(),
        &parent_thread,
        "worker",
    )
    .await
    .thread_id;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    if multi_agent_version == MultiAgentVersion::V2 {
        assert!(
            harness.manager.get_thread(parent_thread_id).await.is_err(),
            "reserving the only resident slot must evict the idle non-root parent"
        );
    }
    let expected_dynamic_tools = if inherits_dynamic_tools {
        dynamic_tools
    } else {
        Vec::new()
    };
    assert_eq!(
        child_thread.session.dynamic_tools().await.as_ref(),
        expected_dynamic_tools.as_slice()
    );
    assert!(
        !history_contains_text(
            child_thread.session.clone_history().await.raw_items(),
            "parent-only context",
        ),
        "fork_turns=none should not copy parent context"
    );
    child_thread.ensure_rollout_materialized().await;
    child_thread
        .flush_rollout()
        .await
        .expect("child rollout should flush");
    let meta = codex_rollout::read_session_meta_line(
        &child_thread
            .rollout_path()
            .expect("child rollout should exist"),
    )
    .await
    .expect("read child session metadata");
    assert_eq!(meta.meta.history_mode, ThreadHistoryMode::Paginated);
    assert_eq!(meta.meta.subagent_history_start_ordinal, None);
    assert_eq!(
        meta.meta.dynamic_tools.unwrap_or_default(),
        expected_dynamic_tools
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let _ = root_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test]
async fn spawn_agent_fork_sanitizes_inherited_compaction_metadata() {
    let mut harness = AgentControlHarness::new().await;
    let _ = harness.config.features.disable(Feature::MultiAgentV2);

    let (parent_thread_id, parent_thread) = harness.start_paginated_thread().await;
    let parent_resume_metadata = codex_history::CompactionResumeMetadata {
        next_item_ordinal: None,
        rejected_audio_file_ids: Default::default(),
        spawn_environment_grant: None,
        dynamic_tools: None,
        observation_clock_floor_ms: None,
        multi_agent_version: Some(MultiAgentVersion::V2),
        last_started_turn_id: Some("parent-turn".to_string()),
        turn_attribution: Some(codex_history::TurnAttribution {
            turn_id: "parent-turn".to_string(),
            client_turn_id: None,
            turn_trigger: Some("automation".to_string()),
            parent_turn_id: Some("initiating-turn".to_string()),
            initiating_agent_path: Some(codex_protocol::AgentPath::root()),
            root_turn_id: Some("root-turn".to_string()),
        }),
        previous_turn_settings: Some(codex_history::PreviousTurnSettings {
            model: "parent-model".into(),
            comp_hash: None,
            cyber_access_program: None,
            realtime_active: None,
        }),
    };
    let parent_usage = TokenUsage {
        total_tokens: 120,
        ..TokenUsage::default()
    };
    let parent_record = TokenUsageRecord {
        thread_id: parent_thread_id,
        turn_id: "parent-turn".to_string(),
        session_id: parent_thread.session.session_id(),
        root_turn_id: "parent-turn".to_string(),
        response_id: "parent-response".to_string(),
        model: None,
        usage: parent_usage.clone(),
        turn_token_usage: parent_usage.clone(),
        thread_token_usage: parent_usage,
    };
    let parent_spawn_call_id = "spawn-call-token-usage".to_string();
    parent_thread
        .session
        .persist_rollout_items(&[
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: String::new(),
                replacement_history: Some(vec![user_message("compacted parent context").into()]),
                retained_context: None,
                retained_context_replay: None,
                guardian_history: None,
                mcp_resource_origins: None,
                window_number: Some(1),
                first_window_id: None,
                previous_window_id: None,
                window_id: None,
                compaction_response_id: None,
                latest_token_usage_record: Some(parent_record.clone()),
                resume_metadata: Some(parent_resume_metadata.clone()),
                segment_state_checkpoint: None,
            })),
            RolloutItem::TokenUsageRecord(parent_record),
            rollout_response_item(spawn_agent_call(&parent_spawn_call_id)),
        ])
        .await;

    let child_thread_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");

    let child_usage = TokenUsage {
        total_tokens: 80,
        ..TokenUsage::default()
    };
    assert!(
        !child_thread
            .session
            .clone_history()
            .await
            .retained_context()
            .user_messages_complete(),
        "V1 forks lack complete retained authorization in both context modes"
    );
    let turn_context = child_thread.session.new_default_turn().await;
    child_thread
        .session
        .record_observed_response_completed(
            turn_context.as_ref(),
            Some(&turn_context.initial_settings),
            "child-response",
            Some(&child_usage),
            /*usage_metadata*/ None,
        )
        .await;
    child_thread
        .flush_rollout()
        .await
        .expect("child rollout should flush");
    let rollout_path = child_thread
        .rollout_path()
        .expect("child rollout should exist");
    let lines = std::fs::read_to_string(&rollout_path)
        .expect("read child rollout")
        .lines()
        .map(|line| codex_rollout::parse_rollout_line(line).expect("parse rollout line"))
        .collect::<Vec<_>>();
    assert!(
        !lines.iter().any(|line| {
            matches!(
                &line.item,
                RolloutItem::TokenUsageRecord(record) if record.thread_id == parent_thread_id
            )
        }),
        "child rollout should not inherit parent token usage records"
    );
    assert!(
        lines.iter().all(|line| {
            !matches!(
                &line.item,
                RolloutItem::Compacted(compacted)
                    if compacted.latest_token_usage_record.is_some()
            )
        }),
        "child rollout should not inherit parent token usage checkpoints"
    );
    let inherited_resume_metadata = lines
        .iter()
        .find_map(|line| match &line.item {
            RolloutItem::Compacted(item) => item.resume_metadata.as_ref(),
            _ => None,
        })
        .expect("inherited checkpoint");
    assert_eq!(
        inherited_resume_metadata,
        &codex_history::CompactionResumeMetadata {
            multi_agent_version: Some(MultiAgentVersion::V1),
            turn_attribution: None,
            ..parent_resume_metadata
        }
    );
    let child_record = lines.iter().rev().find_map(|line| match &line.item {
        RolloutItem::TokenUsageRecord(record) => Some(record),
        _ => None,
    });
    assert_eq!(
        child_record,
        Some(&TokenUsageRecord {
            thread_id: child_thread_id,
            turn_id: turn_context.sub_id.clone(),
            session_id: child_thread.session.session_id(),
            root_turn_id: turn_context.sub_id.clone(),
            response_id: "child-response".to_string(),
            model: Some(turn_context.model_info().slug.clone()),
            usage: child_usage.clone(),
            turn_token_usage: child_usage.clone(),
            thread_token_usage: child_usage,
        })
    );
}

#[tokio::test]
async fn spawn_agent_full_history_fork_from_compacted_paginated_parent_preserves_summary() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_paginated_thread().await;
    let parent_spawn_call_id = "spawn-call-paginated-numeric".to_string();
    parent_thread
        .session
        .persist_rollout_items(&[
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: String::new(),
                replacement_history: Some(vec![
                    ResponseItem::Message {
                        id: None,
                        status: None,
                        encrypted_content: None,
                        role: "user".to_string(),
                        content: vec![ContentItem::InputText {
                            text: "compacted summary".to_string(),
                        }],
                        phase: None,
                        internal_chat_message_metadata_passthrough: None,
                    }
                    .into(),
                ]),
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
            rollout_response_item(ResponseItem::Message {
                id: None,
                status: None,
                encrypted_content: None,
                role: "user".to_string(),
                content: vec![ContentItem::InputText {
                    text: "recent parent turn".to_string(),
                }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }),
            rollout_response_item(spawn_agent_call(&parent_spawn_call_id)),
        ])
        .await;

    let child_thread_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("full-history child should be registered");
    let history = child_thread.session.clone_history().await;
    assert!(
        history_contains_text(history.raw_items(), "recent parent turn"),
        "full-history fork should keep the recent turn"
    );
    assert!(
        history_contains_text(history.raw_items(), "compacted summary"),
        "full-history fork should retain compacted parent context"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("full-history child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test]
async fn spawn_agent_can_fork_parent_thread_history_with_sanitized_items() {
    let managed_fragment = "<managed_developer_instructions>\nParent developer instructions.\n</managed_developer_instructions>";
    let persistent_fragment =
        "<persistent_mode>\nParent developer instructions.\n</persistent_mode>";
    let replacement_fragment = ModelInstructions {
        model: None,
        instructions: Some("Updated model instructions.".to_string()),
    }
    .render()
    .expect_text();
    let harness = AgentControlHarness::new().await;
    let mut parent_config = harness.config.clone();
    let _ = parent_config.features.enable(Feature::MultiAgentV2);
    parent_config.developer_instructions = Some("Parent developer instructions.".to_string());
    parent_config.multi_agent_v2.root_agent_usage_hint_text =
        Some("Parent root guidance.".to_string());
    parent_config.multi_agent_v2.subagent_usage_hint_text =
        Some("Parent subagent guidance.".to_string());
    let mut child_config = harness.config.clone();
    child_config.multi_agent_v2.preserve_fork_prefix = false;
    let _ = child_config.features.enable(Feature::MultiAgentV2);
    child_config.developer_instructions = Some("Child developer instructions.".to_string());
    child_config.multi_agent_v2.subagent_developer_instructions =
        Some("Child developer instructions.".to_string());
    child_config.multi_agent_v2.root_agent_usage_hint_text =
        Some("Child root guidance.".to_string());
    child_config.multi_agent_v2.subagent_usage_hint_text =
        Some("Child subagent guidance.".to_string());
    let new_thread = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Legacy),
            ..StartThreadOptions::new(parent_config.clone())
        })
        .await
        .expect("start parent thread");
    let parent_thread_id = new_thread.thread_id;
    let parent_thread = new_thread.thread;
    parent_thread
        .session
        .inject_no_new_turn(
            vec![user_message("parent seed context")],
            /*current_turn_context*/ None,
        )
        .await;
    let expected_parent_seed = parent_thread
        .session
        .clone_history()
        .await
        .raw_items()
        .next()
        .cloned()
        .expect("parent seed should be recorded");
    let turn_context = parent_thread.session.new_default_turn().await;
    let parent_spawn_call_id = "spawn-call-history".to_string();
    let trigger_message = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::try_from("/root/worker").expect("agent path"),
        Vec::new(),
        "parent trigger message".to_string(),
        /*trigger_turn*/ true,
    );
    let tool_declarations = ResponseItem::AdditionalTools {
        id: None,
        role: "developer".to_string(),
        tools: Arc::from([serde_json::json!({"type": "function", "name": "parent_tool"})]),
    };
    let tool_state = serde_json::json!({"top_level_tools": {"function:parent_tool": "hash"}})
        .as_object()
        .unwrap()
        .clone();
    let standalone_output = ResponseItem::FunctionCallOutput {
        id: None,
        call_id: None,
        name: Some("notifications".to_string()),
        namespace: Some("slack".to_string()),
        output: FunctionCallOutputPayload::from_text("parent notification".to_string()),
        internal_chat_message_metadata_passthrough: None,
    };
    parent_thread
        .session
        .record_conversation_items(
            turn_context.as_ref(), turn_context.model_info(),
            &[
                ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "developer".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "Parent root guidance.".to_string(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "developer".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "Parent subagent guidance.".to_string(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                ResponseItem::Message {
                    status: None,
                    encrypted_content: None,
                    id: None,
                    role: "developer".to_string(),
                    content: vec![
                        ContentItem::InputText {
                            text: "Developer context before.\nParent developer instructions.\nDeveloper context after."
                                .to_string(),
                        },
                        ContentItem::InputText {
                            text: "<multi_agent_mode>Proactive multi-agent delegation is active.</multi_agent_mode>"
                                .to_string(),
                        },
                        ContentItem::InputText {
                            text: "Preserved developer context.".to_string(),
                        },
                        ContentItem::InputText {
                            text: managed_fragment.to_string(),
                        },
                        ContentItem::InputText {
                            text: persistent_fragment.to_string(),
                        },
                        ContentItem::InputText {
                            text: replacement_fragment.clone(),
                        },
                    ],
                    phase: None,
                    internal_chat_message_metadata_passthrough: Some(
                        InternalChatMessageMetadataPassthrough {
                            content_item_kinds: Some(vec![
                                ContentItemKind("generic.developer_instructions".to_string()),
                                ContentItemKind("multi_agent.mode_instructions".to_string()),
                                ContentItemKind("generic.developer_policy".to_string()),
                                ContentItemKind("managed_config.developer_instructions".to_string()),
                                ContentItemKind("persistent_mode.instructions".to_string()),
                                ContentItemKind("model.instructions".to_string()),
                            ]),
                            ..Default::default()
                        },
                    ),
                },
                assistant_message("parent commentary", Some(MessagePhase::Commentary)),
                assistant_message("parent answer fragment", Some(MessagePhase::PartialAnswer)),
                assistant_message("parent final answer", Some(MessagePhase::FinalAnswer)),
                standalone_output,
                assistant_message("parent unknown phase", /*phase*/ None),
                ResponseItem::Reasoning {
                    id: Some(ResponseItemId::with_suffix("rs", "parent-reasoning")),
                    summary: Vec::new(),
                    content: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                },
                trigger_message.to_response_input_item().into(),
                tool_declarations.clone(),
                spawn_agent_call(&parent_spawn_call_id),
            ],
        )
        .await;
    let expected_standalone_output = parent_thread
        .session
        .clone_history()
        .await
        .raw_items()
        .find(|item| matches!(item, ResponseItem::FunctionCallOutput { call_id: None, .. }))
        .cloned()
        .expect("standalone output should be recorded");
    let parent_reference_context_item = turn_context.to_turn_context_item();
    parent_thread
        .session
        .persist_rollout_items(&[
            RolloutItem::WorldState(WorldStateItem::full(tool_state.clone())),
            RolloutItem::TurnContext(parent_reference_context_item.clone()),
        ])
        .await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");
    let child_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: None,
    });
    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            child_config.clone(),
            text_input("child task"),
            child_source.clone(),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id.clone()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                initial_task_message: Some("child task".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("forked spawn should succeed")
        .thread_id;

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    assert_ne!(child_thread_id, parent_thread_id);
    assert_eq!(
        child_thread.config_snapshot().await.history_mode,
        ThreadHistoryMode::Legacy
    );
    assert_eq!(
        child_thread.session.prompt_cache_key(),
        parent_thread.session.prompt_cache_key(),
    );
    let child_mcp_runtime = Arc::clone(&child_thread.session.services.mcp_runtime);
    let parent_mcp_runtime = Arc::clone(&parent_thread.session.services.mcp_runtime);
    assert!(!Arc::ptr_eq(&child_mcp_runtime, &parent_mcp_runtime));
    let mcp_tool_snapshot = child_thread
        .session
        .services
        .mcp_tool_snapshot
        .lock()
        .await
        .clone()
        .expect("forked child should inherit an MCP tool snapshot");
    let parent_binding = parent_mcp_runtime
        .current_binding()
        .await
        .expect("parent should have a published MCP binding");
    assert_eq!(
        serde_json::to_value(&mcp_tool_snapshot.tools).expect("serialize inherited MCP tools"),
        serde_json::to_value(parent_binding.tools()).expect("serialize parent MCP tools"),
    );
    let child_turn_id = wait_for_recorded_user_message(child_thread.as_ref(), "child task").await;
    // Spawn starts the child turn before returning, so the live baseline can already
    // have advanced beyond the inherited parent context.
    timeout(Duration::from_secs(5), async {
        loop {
            if child_thread
                .session
                .reference_context_item()
                .await
                .is_some_and(|context| context.turn_id.as_deref() == Some(child_turn_id.as_str()))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("child turn should establish its own reference context");
    let history = child_thread.session.clone_history().await;
    let history_items = history.raw_items().cloned().collect::<Vec<_>>();
    let assistant_position = |history: &crate::context_manager::ContextManager| {
        history.annotated_items().iter().find(|item| {
            matches!(&item.item, ResponseItem::Message { role, phase: Some(MessagePhase::FinalAnswer), .. } if role == "assistant")
        }).expect("recorded final answer").metadata.as_ref().and_then(|metadata| metadata.user_input_order)
    };
    assert!(assistant_position(&parent_thread.session.clone_history().await).is_some());
    assert_eq!(assistant_position(&history), None);
    let expected_partial_answer = parent_thread
        .session
        .clone_history()
        .await
        .raw_items()
        .find(|item| {
            matches!(
                item,
                ResponseItem::Message {
                    phase: Some(MessagePhase::PartialAnswer),
                    ..
                }
            )
        })
        .cloned()
        .expect("parent answer fragment should be recorded");
    let expected_final_answer = parent_thread
        .session
        .clone_history()
        .await
        .raw_items()
        .find(|item| {
            matches!(
                item,
                ResponseItem::Message {
                    role,
                    phase: Some(MessagePhase::FinalAnswer),
                    ..
                } if role == "assistant"
            )
        })
        .cloned()
        .expect("parent final answer should be recorded");
    let mut expected_developer_message = ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: "developer".to_string(),
        content: vec![
            ContentItem::InputText {
                text: "Developer context before.\nChild developer instructions.\nDeveloper context after."
                    .to_string(),
            },
            ContentItem::InputText {
                text: "Preserved developer context.".to_string(),
            },
            ContentItem::InputText {
                text: managed_fragment.to_string(),
            },
            ContentItem::InputText {
                text: persistent_fragment.to_string(),
            },
            ContentItem::InputText {
                text: replacement_fragment,
            },
        ],
        phase: None,
        internal_chat_message_metadata_passthrough: Some(
            InternalChatMessageMetadataPassthrough {
                content_item_kinds: Some(vec![
                    ContentItemKind("generic.developer_instructions".to_string()),
                    ContentItemKind("generic.developer_policy".to_string()),
                    ContentItemKind("managed_config.developer_instructions".to_string()),
                    ContentItemKind("persistent_mode.instructions".to_string()),
                    ContentItemKind("model.instructions".to_string()),
                ]),
                ..Default::default()
            },
        ),
    };
    expected_developer_message.set_turn_id_if_missing(&turn_context.sub_id);
    expected_developer_message.set_create_time_if_missing(
        history_items[1]
            .executed_tool_call_metadata()
            .and_then(|metadata| metadata.create_time.clone())
            .expect("recorded developer message should have a creation timestamp"),
    );
    let expected_history = [
        expected_parent_seed,
        expected_developer_message,
        expected_partial_answer,
        expected_final_answer,
        expected_standalone_output,
        tool_declarations,
        ContextualUserFragment::into(MultiAgentRoleInstructions::Configured(
            "Child subagent guidance.".to_string(),
        )),
        subagent_assignment_item(&child_source, "child task".to_string()),
    ];
    child_thread.ensure_rollout_materialized().await;
    child_thread
        .flush_rollout()
        .await
        .expect("sanitized child rollout should flush");
    let physical_items = RolloutRecorder::load_rollout_items(
        child_thread
            .rollout_path()
            .expect("sanitized child rollout should exist")
            .as_path(),
    )
    .await
    .expect("load sanitized child rollout")
    .0;
    assert!(
        physical_items
            .iter()
            .all(|item| !matches!(item, RolloutItem::RolloutReference(_))),
        "a changed parent prefix must be copied after sanitization instead of persisted by reference"
    );
    let first_child_context_index = physical_items
        .iter()
        .position(|item| {
            matches!(item, RolloutItem::TurnContext(context)
                if context.turn_id.as_deref() == Some(child_turn_id.as_str()))
        })
        .expect("child rollout should persist the synchronized child turn context");
    let first_child_turn_index = physical_items
        .iter()
        .position(|item| {
            matches!(item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(event), .. }
                if event.turn_id == child_turn_id)
        })
        .expect("child rollout should persist its turn-start boundary");
    assert!(first_child_turn_index < first_child_context_index);
    let inherited_items = &physical_items[..first_child_context_index];
    // Context response items are persisted before their TurnContext, but after TurnStarted.
    let inherited_history_items = physical_items[..first_child_turn_index]
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(envelope) => Some(envelope.item.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        strip_response_item_ids(&inherited_history_items),
        strip_response_item_ids(&expected_history),
        "the complete inherited prefix before the child's turn must preserve sanitized instructions, final answers, and assignment while filtering parent-only chatter"
    );
    assert_eq!(
        strip_response_item_ids(
            history_items
                .get(..inherited_history_items.len())
                .expect("live child history should retain the complete inherited prefix")
        ),
        strip_response_item_ids(&expected_history),
        "the live inherited prefix must match the persisted sanitized prefix independently of child turn progress"
    );
    let inherited_reference_context = inherited_items.iter().rev().find_map(|item| match item {
        RolloutItem::TurnContext(context) => Some(context),
        _ => None,
    });
    assert_eq!(
        inherited_reference_context,
        Some(&parent_reference_context_item),
        "the persisted inherited baseline must precede any context from the child's own turn"
    );
    let latest_child_context = physical_items[first_child_context_index..]
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::TurnContext(context)
                if context.turn_id.as_deref() == Some(child_turn_id.as_str()) =>
            {
                Some(context)
            }
            _ => None,
        })
        .expect("child rollout should contain its latest turn context");
    assert_eq!(
        child_thread.session.reference_context_item().await.as_ref(),
        Some(latest_child_context),
        "the live child baseline must match the latest persisted child context, not the inherited parent baseline"
    );

    let inherited_world_state = physical_items[..first_child_turn_index]
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::WorldState(snapshot) if snapshot.full => Some(snapshot),
            _ => None,
        })
        .expect("inherited catalog baseline");
    assert_eq!(
        inherited_world_state.state, tool_state,
        "the inherited catalog baseline must accompany its declarations before the child turn"
    );
    let mut restored_world_state = crate::context::world_state::WorldStateSnapshot::default();
    for item in &physical_items {
        if let RolloutItem::WorldState(snapshot) = item {
            if snapshot.full {
                restored_world_state = (&snapshot.state).into();
            } else {
                restored_world_state.apply_merge_patch(&snapshot.state);
            }
        }
    }
    assert_eq!(
        child_thread
            .session
            .clone_history()
            .await
            .world_state_checkpoint()
            .unwrap()
            .state,
        restored_world_state.into_object(),
        "the live baseline must include the child's persisted context updates"
    );

    let mut no_hint_child_config = harness.config.clone();
    no_hint_child_config.multi_agent_v2.preserve_fork_prefix = false;
    let _ = no_hint_child_config.features.enable(Feature::MultiAgentV2);
    no_hint_child_config.developer_instructions = Some(String::new());
    no_hint_child_config
        .multi_agent_v2
        .subagent_developer_instructions = Some(String::new());
    no_hint_child_config.multi_agent_v2.subagent_usage_hint_text = Some(String::new());
    let no_hint_child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            no_hint_child_config,
            text_input("child task without hints"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id.clone()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await
        .expect("forked spawn should honor an empty subagent usage hint")
        .thread_id;
    let no_hint_child_thread = harness
        .manager
        .get_thread(no_hint_child_thread_id)
        .await
        .expect("no-hint child thread should be registered");
    let no_hint_history = no_hint_child_thread.session.clone_history().await;
    assert!(
        !history_contains_text(no_hint_history.raw_items(), "Child subagent guidance.")
            && !history_contains_text(
                no_hint_history.raw_items(),
                "You are an agent in a team of agents"
            ),
        "full-history forked child should not add configured or bundled subagent guidance"
    );
    assert!(
        !history_contains_text(
            no_hint_history.raw_items(),
            "Developer context before.\nParent developer instructions."
        ),
        "empty child developer instructions should remove parent developer instructions"
    );
    assert!(
        history_contains_text(no_hint_history.raw_items(), managed_fragment)
            && history_contains_text(no_hint_history.raw_items(), persistent_fragment),
        "clearing child instructions must preserve overlapping managed and persistent instructions"
    );
    assert!(
        history_contains_text(
            no_hint_history.raw_items(),
            "Developer context before.\n\nDeveloper context after."
        ),
        "empty child developer instructions should preserve surrounding developer context"
    );
    assert!(
        history_contains_text(no_hint_history.raw_items(), "Preserved developer context."),
        "empty child developer instructions should preserve unrelated developer fragments"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let resumed_child_thread_id = harness
        .control
        .resume_agent_from_rollout(child_config, child_thread_id, child_source)
        .await
        .expect("sanitized child should resume from persisted history");
    let resumed_child_thread = harness
        .manager
        .get_thread(resumed_child_thread_id)
        .await
        .expect("resumed sanitized child should be registered");
    let resumed_history = resumed_child_thread.session.clone_history().await;
    for retained_text in [
        "parent seed context",
        "Child developer instructions.",
        "parent final answer",
        "Child subagent guidance.",
        "# Subagent Assignment",
        "Your direct assignment from your parent agent is:\n\nchild task",
    ] {
        assert!(
            history_contains_text(resumed_history.raw_items(), retained_text),
            "cold resume must retain sanitized inherited text {retained_text:?}"
        );
    }
    for excluded_text in [
        "Parent root guidance.",
        "Parent subagent guidance.",
        "Developer context before.\nParent developer instructions.",
        "parent commentary",
        "parent unknown phase",
        "parent trigger message",
        "parent-reasoning",
    ] {
        assert!(
            !history_contains_text(resumed_history.raw_items(), excluded_text),
            "cold resume must not restore parent-only text {excluded_text:?} through the old reference"
        );
    }
    let _ = harness
        .control
        .shutdown_live_agent(resumed_child_thread_id)
        .await
        .expect("resumed child shutdown should submit");
    let _ = harness
        .control
        .shutdown_live_agent(no_hint_child_thread_id)
        .await
        .expect("no-hint child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forked_spawn_first_request_uses_parent_cache_key_and_mcp_snapshot() -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let child_response_mock = mount_sse_once(
        &server,
        sse(vec![ev_response_created("resp-1"), ev_completed("resp-1")]),
    )
    .await;
    let (_home, mut config) = test_config().await;
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let mcp_server_path = config.codex_home.join("fake_mcp_server.py");
    std::fs::write(
        &mcp_server_path,
        r#"import json
import sys

def read_message():
    line = sys.stdin.buffer.readline()
    if not line:
        return None
    return json.loads(line)

def write_message(message):
    body = json.dumps(message).encode("utf-8")
    sys.stdout.buffer.write(body)
    sys.stdout.buffer.write(b"\n")
    sys.stdout.buffer.flush()

while True:
    message = read_message()
    if message is None:
        break
    method = message.get("method")
    request_id = message.get("id")
    if request_id is None:
        continue
    if method == "initialize":
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "fake-mcp", "version": "1.0.0"},
            },
        })
    elif method == "tools/list":
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "tools": [{
                    "name": "echo",
                    "description": "Echo from fake MCP",
                    "inputSchema": {
                        "type": "object",
                        "properties": {},
                        "additionalProperties": False,
                    },
                }],
            },
        })
    else:
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32601, "message": "method not found"},
        })
"#,
    )?;
    config
        .mcp_servers
        .set(std::collections::HashMap::from([(
            "rmcp".to_string(),
            McpServerConfig {
                auth: Default::default(),
                transport: McpServerTransportConfig::Stdio {
                    command: "python3".to_string(),
                    args: vec![mcp_server_path.to_string_lossy().to_string()],
                    env: None,
                    env_vars: Vec::new(),
                    cwd: None,
                },
                environment_id: codex_config::DEFAULT_MCP_SERVER_ENVIRONMENT_ID.to_string(),
                enabled: true,
                required: false,
                supports_parallel_tool_calls: false,
                omit_tools_from: None,
                disabled_reason: None,
                oauth: None,
                startup_timeout_sec: Some(Duration::from_secs(5)),
                startup_readiness: Default::default(),
                tool_timeout_sec: None,
                tool_input_schema_max_bytes: None,
                default_tools_approval_mode: None,
                enabled_tools: None,
                disabled_tools: None,
                scopes: None,
                oauth_resource: None,
                upstream_url: None,
                tools: std::collections::HashMap::new(),
            },
        )]))
        .expect("test config should allow MCP servers");

    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();
    let parent = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await?;
    let parent_thread_id = parent.thread_id;
    let parent_prompt_cache_key = parent.thread.session.prompt_cache_key();
    let mcp_runtime = Arc::clone(&parent.thread.session.services.mcp_runtime);
    assert!(
        mcp_runtime
            .latest_wait_for_server_ready("rmcp", Duration::from_secs(5))
            .await,
        "parent MCP server should become ready before forking"
    );
    let parent_mcp_tools = mcp_runtime.latest_list_all_tools().await;
    assert!(
        parent_mcp_tools
            .iter()
            .any(|tool| tool.server_name() == "rmcp" && tool.tool.name == "echo"),
        "parent MCP manager should expose live MCP tools before forking: tools={parent_mcp_tools:#?}"
    );
    parent
        .thread
        .inject_response_items(vec![user_message("parent seed")])
        .await?;
    parent
        .thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent.thread.session.flush_rollout().await?;

    // The child has no independently configured MCP servers. Its first request can only advertise
    // the parent's tool catalog if full-history fork inheritance applies the snapshot.
    config
        .mcp_servers
        .set(std::collections::HashMap::new())
        .expect("test config should allow clearing MCP servers");

    let child_thread_id = control
        .spawn_agent_with_metadata(
            config,
            text_input("child request boundary"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: Some("worker".to_string()),
                agent_role: None,
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some("spawn-call-request-boundary".to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await?
        .thread_id;
    let child_thread = manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");

    timeout(Duration::from_secs(5), async {
        loop {
            let event = child_thread
                .next_event()
                .await
                .expect("child event channel should stay open");
            if matches!(event.msg, EventMsg::TurnComplete(_)) {
                break;
            }
        }
    })
    .await
    .expect("child turn should complete");
    let request = child_response_mock.single_request();
    let body = request.body_json();
    let expected_prompt_cache_key = parent_prompt_cache_key.to_string();
    assert_eq!(
        body["prompt_cache_key"].as_str(),
        Some(expected_prompt_cache_key.as_str())
    );
    assert!(
        body["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["type"] == "tool_search")),
        "forked child request should expose tool discovery: {body:#}"
    );
    assert!(
        request.message_input_texts("developer").iter().any(|text| {
            text.strip_prefix("<tools>\nDeferred tool namespaces:\n")
                .and_then(|text| text.strip_suffix("\n</tools>"))
                .is_some_and(|namespaces| namespaces.lines().any(|line| line == "- mcp__rmcp"))
        }),
        "forked child request should advertise the inherited parent MCP tool catalog: {body:#}"
    );

    Ok(())
}

#[tokio::test]
async fn spawn_agent_fork_strips_parent_usage_hints_from_compacted_history() {
    let harness = AgentControlHarness::new().await;
    let mut parent_config = harness.config.clone();
    let _ = parent_config.features.enable(Feature::MultiAgentV2);
    parent_config.developer_instructions = Some("Parent developer instructions.".to_string());
    parent_config.multi_agent_v2.root_agent_usage_hint_text =
        Some("Parent root guidance.".to_string());
    parent_config.multi_agent_v2.subagent_usage_hint_text =
        Some("Parent subagent guidance.".to_string());
    let mut child_config = harness.config.clone();
    child_config.multi_agent_v2.preserve_fork_prefix = false;
    let _ = child_config.features.enable(Feature::MultiAgentV2);
    child_config.developer_instructions = Some("Child developer instructions.".to_string());
    child_config.multi_agent_v2.subagent_developer_instructions =
        Some("Child developer instructions.".to_string());
    child_config.multi_agent_v2.root_agent_usage_hint_text =
        Some("Child root guidance.".to_string());
    child_config.multi_agent_v2.subagent_usage_hint_text =
        Some("Child subagent guidance.".to_string());
    let new_thread = harness
        .manager
        .start_thread(StartThreadOptions::new(parent_config))
        .await
        .expect("start parent thread");
    let parent_thread_id = new_thread.thread_id;
    let parent_thread = new_thread.thread;
    let turn_context = parent_thread.session.new_default_turn().await;
    let parent_spawn_call_id = "spawn-call-compacted-usage-hints".to_string();
    let catalog_role = |base: &str| MultiAgentRoleInstructions::Composed {
        version: codex_protocol::protocol::MultiAgentVersion::V2,
        base: base.to_string(),
        omit_update_plan_instructions: false,
        max_concurrency: 2,
        config_tools_enabled: false,
        wait_agent_enabled: false,
        expose_model_overrides: false,
    };
    let parent_task = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::root().join("worker").expect("valid worker path"),
        Vec::new(),
        "compacted parent delegated task".to_string(),
        /*trigger_turn*/ true,
    );
    let tool_declarations = ResponseItem::AdditionalTools {
        id: None,
        role: "developer".to_string(),
        tools: Arc::from([serde_json::json!({"type": "function", "name": "compacted_tool"})]),
    };
    let tools_update = ContextualUserFragment::into(IncrementalToolsUpdate(
        ResolvedIncrementalToolMessages::default()
            .tool_update_hint
            .as_cow(),
    ));
    let replacement_history = vec![
        tools_update.clone(),
        tool_declarations.clone(),
        ContextualUserFragment::into(crate::context::GuardianApprovedAction::new("parent-private-release".to_owned())),
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "compacted parent summary".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
        ContextualUserFragment::into(catalog_role("Catalog parent root guidance.")),
        parent_task.to_model_input_item(),
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "developer".to_string(),
            content: vec![ContentItem::InputText {
                text: "Previous parent root guidance.".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: Some(
                InternalChatMessageMetadataPassthrough {
                    content_item_kinds: Some(vec![ContentItemKind("multi_agent.usage_hint".to_string())]),
                    ..Default::default()
                },
            ),
        },
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "developer".to_string(),
            content: vec![
                ContentItem::InputText {
                    text: "Compacted context before.\nParent developer instructions.\nCompacted context after."
                        .to_string(),
                },
                ContentItem::InputText {
                    text: "<multi_agent_mode>Proactive multi-agent delegation is active.</multi_agent_mode>"
                        .to_string(),
                },
                ContentItem::InputText {
                    text: "Preserved compacted developer context.".to_string(),
                },
            ],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
    ];
    let answer_event: codex_history::RetainedContextEvent = serde_json::from_value(serde_json::json!({
        "type": "verified_answer", "turn_id": "parent-answer-turn", "call_id": "parent-answer-call",
        "questions": [{"question": "Parent-local action?", "answer": "Parent only."}]
    })).expect("verified answer fixture");
    let delivery = codex_history::ResponseItemEnvelope {
        item: serde_json::from_value(serde_json::json!({
            "type": "function_call_output", "id": "parent-delivery",
            "name": "send_message_to_thread", "output": "Parent delivery"
        }))
        .unwrap(),
        metadata: Some(codex_history::CodexHarnessMetadata {
            user_input_order: Some(7),
            sender_user_messages: Some(Box::new(codex_history::SenderUserMessages {
                receiver_turn_id: "parent-turn".to_owned(),
                receiver_message_id: "parent-delivery".to_owned(),
                text: "Parent-only sender context".to_owned(),
            })),
            ..Default::default()
        }),
    };
    let mut retained_context = codex_history::RetainedContext::default();
    retained_context.record(&answer_event, &thread_context_ids());
    retained_context.record_sender_user_messages(delivery.metadata.as_ref().unwrap());
    parent_thread
        .session
        .persist_rollout_items(&[
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: String::new(),
                replacement_history: Some(
                    replacement_history
                        .into_iter()
                        .map(Into::into)
                        .chain([delivery.clone()])
                        .collect(),
                ),
                retained_context: Some(retained_context.clone()),
                retained_context_replay: Some(codex_history::RetainedContextReplay {
                    legacy: retained_context.clone(),
                    thread_owned_worker: retained_context.clone(),
                    thread_owned_root: retained_context,
                    // Sanitization must remove the parent-only reference before child loading.
                    review_input: Some(HistoryPosition {
                        thread_id: ThreadId::new(),
                        end_ordinal_exclusive: 3,
                        end_byte_offset: 4096,
                    }),
                    resolved_review_input: None,
                }),
                guardian_history: Some(codex_history::GuardianHistoryCheckpoint(vec![
                    user_message("Parent-local approval must not be inherited.").into(),
                ])),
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
            RolloutItem::RetainedContext(answer_event),
            RolloutItem::ResponseItem(delivery),
            RolloutItem::TurnContext(turn_context.to_turn_context_item()),
            rollout_response_item(spawn_agent_call(&parent_spawn_call_id)),
        ])
        .await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");

    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            child_config,
            text_input("child task"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                multi_agent_v2_usage_hints: Some(ResolvedMultiAgentV2UsageHints {
                    root: None,
                    subagent: Some(catalog_role("Catalog child subagent guidance.")),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("forked spawn should sanitize compacted usage hints")
        .thread_id;

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let history = child_thread.session.clone_history().await;
    assert_eq!(
        strip_response_item_ids(
            &history
                .raw_items()
                .filter(|item| {
                    matches!(item, ResponseItem::AdditionalTools { .. })
                        || matches!(item, ResponseItem::Message {
                            internal_chat_message_metadata_passthrough: Some(metadata), ..
                        } if metadata.content_item_kinds.as_ref().is_some_and(|kinds| {
                            kinds.iter().any(|kind| kind.as_str() == IncrementalToolsUpdate::KIND)
                        }))
                })
                .cloned()
                .collect::<Vec<_>>()
        ),
        vec![tools_update, tool_declarations],
        "full-history forks must retain tool update notices with declarations embedded in compaction checkpoints"
    );
    assert!(
        !history_contains_text(
            history.conversation_history_snapshot().review_items(),
            "Parent-local approval must not be inherited.",
        ),
        "a subagent must not inherit its parent review checkpoint",
    );
    assert!(
        !history_contains_text(history.raw_items(), "parent-private-release"),
        "a subagent must not inherit parent-local approval messages",
    );
    let mut inherited_context = history.retained_context().empty_with_same_limits();
    inherited_context.reserve_order();
    assert_eq!(history.retained_context(), &inherited_context);
    child_thread
        .flush_rollout()
        .await
        .expect("flush sanitized checkpoint");
    let (child_items, _, _) = codex_rollout::RolloutRecorder::load_rollout_items(
        &child_thread.rollout_path().expect("child rollout"),
    )
    .await
    .expect("read sanitized checkpoint");
    let child_checkpoints = child_items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::Compacted(compacted) => Some(compacted),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(!child_checkpoints.is_empty());
    assert!(
        child_checkpoints
            .iter()
            .all(|compacted| compacted.retained_context_replay.is_none())
    );
    assert!(
        history_contains_text(history.raw_items(), "compacted parent summary"),
        "forked child history should retain compacted non-hint content"
    );
    assert!(
        !history_contains_text(history.raw_items(), "Catalog parent root guidance."),
        "forked child history should strip the resolved parent hint from compacted replacement history"
    );
    assert!(
        history_contains_text(history.raw_items(), "Catalog child subagent guidance."),
        "full-history forked child should add the resolved child hint after compacted-history sanitization"
    );
    assert!(
        !history
            .raw_items()
            .any(|item| matches!(item, ResponseItem::AgentMessage { .. })),
        "forked child history should not inherit compacted parent agent messages"
    );
    assert!(
        !history_contains_text(history.raw_items(), "Previous parent root guidance."),
        "forked child history should strip stale parent hints from compacted replacement history"
    );
    assert!(
        !history_contains_text(
            history.raw_items(),
            "Proactive multi-agent delegation is active."
        ),
        "forked child history should strip stale policy fragments from compound compacted messages"
    );
    assert!(
        !history_contains_text(history.raw_items(), "Parent developer instructions."),
        "forked child history should replace parent instructions in compacted replacement history"
    );
    assert!(
        history_contains_text(
            history.raw_items(),
            "Compacted context before.\nChild developer instructions.\nCompacted context after."
        ),
        "forked child history should replace compacted parent instructions without removing surrounding context"
    );
    assert!(
        history_contains_text(
            history.raw_items(),
            "Preserved compacted developer context."
        ),
        "forked child history should preserve unrelated compacted developer fragments"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

/// Full-history forks must restore child instructions when compaction discarded
/// the only matching parent instruction fragment from effective history.
#[tokio::test]
async fn spawn_agent_full_fork_restores_instructions_after_compaction_discards_parent_fragment() {
    let harness = AgentControlHarness::new().await;
    let mut parent_config = harness.config.clone();
    let _ = parent_config.features.enable(Feature::MultiAgentV2);
    parent_config.developer_instructions = Some("Parent developer instructions.".to_string());
    let mut child_config = parent_config.clone();
    child_config.developer_instructions = Some("Child developer instructions.".to_string());
    child_config.multi_agent_v2.subagent_developer_instructions =
        Some("Child developer instructions.".to_string());

    let new_thread = harness
        .manager
        .start_thread(StartThreadOptions::new(parent_config))
        .await
        .expect("start parent thread");
    let parent_thread_id = new_thread.thread_id;
    let parent_thread = new_thread.thread;
    let turn_context = parent_thread.session.new_default_turn().await;
    let parent_spawn_call_id = "spawn-call-compacted-stale-instructions".to_string();
    let replacement_history = vec![
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "compacted parent summary".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "developer".to_string(),
            content: vec![ContentItem::InputText {
                text: "Preserved compacted developer context.".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
    ];

    // Preserve the parent's live baseline while its durable checkpoint omits the
    // developer fragment that appeared in obsolete pre-compaction history.
    parent_thread
        .session
        .replace_history(
            replacement_history.clone(),
            Some(turn_context.to_turn_context_item()),
        )
        .await;
    parent_thread
        .session
        .persist_rollout_items(&[
            rollout_response_item(ResponseItem::Message {
                status: None,
                encrypted_content: None,
                id: None,
                role: "developer".to_string(),
                content: vec![ContentItem::InputText {
                    text: "Parent developer instructions.".to_string(),
                }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }),
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: String::new(),
                replacement_history: Some(
                    replacement_history.into_iter().map(Into::into).collect(),
                ),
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
            RolloutItem::TurnContext(turn_context.to_turn_context_item()),
            rollout_response_item(spawn_agent_call(&parent_spawn_call_id)),
        ])
        .await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");

    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            child_config,
            text_input("child task"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await
        .expect("forked spawn should preserve effective compacted instructions")
        .thread_id;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let history = child_thread.session.clone_history().await;
    assert!(
        history_contains_text(
            history.raw_items(),
            "Preserved compacted developer context."
        ),
        "full-history fork should preserve unrelated compacted developer fragments"
    );
    assert!(
        !history_contains_text(history.raw_items(), "Parent developer instructions."),
        "full-history fork should not restore stale pre-compaction parent instructions"
    );
    assert!(
        history_contains_text(history.raw_items(), "Child developer instructions."),
        "full-history fork should append child instructions absent from effective compacted history"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

/// A legacy compaction clears the child's baseline, so its first turn must
/// rebuild configured developer instructions exactly once.
#[test_case::test_case(false; "filtered fork")]
#[test_case::test_case(true; "preserve prefix fallback")]
#[tokio::test]
async fn spawn_agent_full_fork_legacy_compaction_rebuilds_child_instructions_once(
    preserve_fork_prefix: bool,
) {
    let managed_policy = "Managed policy for every agent.";
    let current_managed_fragment = format!(
        "<managed_developer_instructions>\n{managed_policy}\n</managed_developer_instructions>"
    );
    let stale_managed_fragment =
        "<managed_developer_instructions>\nOld managed policy.\n</managed_developer_instructions>";
    for (case, parent_developer_instructions) in [
        ("without parent instructions", None),
        (
            "with parent instructions",
            Some("Parent developer instructions."),
        ),
    ] {
        let mut harness = AgentControlHarness::new().await;
        let mut parent_config = harness.config.clone();
        let _ = parent_config.features.enable(Feature::MultiAgentV2);
        let _ = parent_config.features.enable(Feature::IncrementalTools);
        let mut model = model_info_from_slug("gpt-5.5");
        model.use_responses_lite = true;
        parent_config.model_catalog = Some(ModelsResponse {
            models: vec![model],
        });
        parent_config.base_instructions = Some("Current model instructions.".to_string());
        parent_config.developer_instructions = parent_developer_instructions.map(str::to_string);
        let mut requirements = parent_config.config_layer_stack.requirements().clone();
        requirements.additional_developer_instructions = Some(codex_config::Sourced::new(
            managed_policy.to_string(),
            codex_config::RequirementSource::Unknown,
        ));
        let mut requirements_toml = parent_config.config_layer_stack.requirements_toml().clone();
        requirements_toml.additional_developer_instructions = Some(managed_policy.to_string());
        parent_config.config_layer_stack = codex_config::ConfigLayerStack::new(
            parent_config
                .config_layer_stack
                .all_layers_low_to_high()
                .cloned()
                .collect(),
            requirements,
            requirements_toml,
        )
        .expect("managed requirements stack");
        let auth_manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy"));
        harness.manager = ThreadManager::new(
            &parent_config,
            crate::build_startup_models(
                &parent_config,
                auth_manager.clone(),
                uuid::Uuid::new_v4().to_string(),
                Arc::new(ModelCatalogSettings::disk(
                    parent_config.codex_home.to_path_buf(),
                )),
            ),
            crate::CodexAppsToolsCache::default(),
            SessionSource::Exec,
            Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
            empty_extension_registry(),
            Arc::new(crate::test_support::EmptyUserInstructionsProvider),
            /*analytics_events_client*/ None,
            crate::thread_manager::passthrough_image_store(),
            crate::ThreadStoreBuilder::from_config(&parent_config, harness.state_db.clone())
                .build(),
            crate::thread_manager::local_agent_graph_store_from_state_db(harness.state_db.as_ref()),
            /*attestation_provider*/ None,
            /*external_time_provider*/ None,
        );
        harness.control = harness.manager.agent_control();
        let mut child_config = parent_config.clone();
        child_config.multi_agent_v2.preserve_fork_prefix = preserve_fork_prefix;
        child_config.developer_instructions = Some("Child developer instructions.".to_string());
        child_config.multi_agent_v2.subagent_developer_instructions =
            Some("Child developer instructions.".to_string());

        let new_thread = harness
            .manager
            .start_thread(StartThreadOptions::new(parent_config))
            .await
            .expect("start parent thread");
        let parent_thread_id = new_thread.thread_id;
        let parent_thread = new_thread.thread;
        let turn_context = parent_thread.session.new_default_turn().await;
        let parent_spawn_call_id = match parent_developer_instructions {
            Some(_) => "spawn-call-legacy-compact-with-parent",
            None => "spawn-call-legacy-compact-without-parent",
        };
        let parent_user_message = ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "parent task before legacy compaction".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        };

        // A live parent can reestablish its baseline after resuming a rollout
        // whose older compaction record cannot restore that baseline to a child.
        parent_thread
            .session
            .replace_history(
                vec![parent_user_message.clone()],
                Some(turn_context.to_turn_context_item()),
            )
            .await;
        let mut rollout_items = vec![
            rollout_response_item(parent_user_message),
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: "legacy compacted summary".to_string(),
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
                resume_metadata: Some(codex_history::CompactionResumeMetadata {
                    next_item_ordinal: None,
                    rejected_audio_file_ids: Default::default(),
                    spawn_environment_grant: None,
                    dynamic_tools: None,
                    observation_clock_floor_ms: None,
                    multi_agent_version: Some(MultiAgentVersion::V2),
                    last_started_turn_id: None,
                    turn_attribution: None,
                    previous_turn_settings: Some(codex_history::PreviousTurnSettings {
                        model: "parent-model".into(),
                        comp_hash: None,
                        cyber_access_program: None,
                        realtime_active: None,
                    }),
                }),
                segment_state_checkpoint: None,
            })),
        ];
        if let Some(instructions) = parent_developer_instructions {
            rollout_items.push(rollout_response_item(ResponseItem::Message {
                status: None,
                encrypted_content: None,
                id: None,
                role: "developer".to_string(),
                content: vec![ContentItem::InputText {
                    text: instructions.to_string(),
                }],
                phase: None,
                internal_chat_message_metadata_passthrough: None,
            }));
        }
        rollout_items.push(rollout_response_item(ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "developer".to_string(),
            content: vec![ContentItem::InputText {
                text: stale_managed_fragment.to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        }));
        rollout_items.extend([
            rollout_response_item(ContextualUserFragment::into(BaseInstructionsFragment(
                "Original model instructions.".to_string(),
            ))),
            rollout_response_item(ContextualUserFragment::into(ModelInstructions {
                model: None,
                instructions: Some("Updated model instructions.".to_string()),
            })),
        ]);
        rollout_items.push(rollout_response_item(ContextualUserFragment::into(
            IncrementalToolsUpdate(
                ResolvedIncrementalToolMessages::default()
                    .tool_update_hint
                    .as_cow(),
            ),
        )));
        rollout_items.push(rollout_response_item(ResponseItem::AdditionalTools {
            id: None,
            role: "developer".to_string(),
            tools: Arc::from([serde_json::json!({"type": "function", "name": "parent_tool"})]),
        }));
        rollout_items.push(RolloutItem::TurnContext(
            turn_context.to_turn_context_item(),
        ));
        rollout_items.push(rollout_response_item(spawn_agent_call(
            parent_spawn_call_id,
        )));
        parent_thread
            .session
            .persist_rollout_items(&rollout_items)
            .await;
        parent_thread
            .session
            .ensure_rollout_materialized(PersistContext::Standard)
            .await;
        parent_thread
            .session
            .flush_rollout()
            .await
            .expect("parent rollout should flush");

        let child_thread_id = harness
            .control
            .spawn_agent_with_metadata(
                child_config,
                text_input("child task"),
                SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                    parent_thread_id,
                    depth: 1,
                    agent_path: None,
                    agent_nickname: None,
                    agent_role: None,
                }),
                SpawnAgentOptions {
                    fork_parent_spawn_call_id: Some(parent_spawn_call_id.to_string()),
                    fork_mode: Some(SpawnAgentForkMode::FullHistory),
                    ..Default::default()
                },
            )
            .await
            .expect("forked spawn should preserve legacy compacted history")
            .thread_id;
        let child_thread = harness
            .manager
            .get_thread(child_thread_id)
            .await
            .expect("child thread should be registered");
        child_thread
            .flush_rollout()
            .await
            .expect("flush child checkpoint");
        let (items, _, _) = codex_rollout::RolloutRecorder::load_rollout_items(
            &child_thread.rollout_path().expect("child rollout"),
        )
        .await
        .expect("read child checkpoint");
        assert_eq!(
            items
                .iter()
                .filter_map(|item| match item {
                    RolloutItem::ResponseItem(envelope)
                        if matches!(&envelope.item, ResponseItem::Message {
                            internal_chat_message_metadata_passthrough: Some(metadata), ..
                        } if metadata.content_item_kinds.as_ref().is_some_and(|kinds| {
                            kinds.iter().any(|kind| kind.as_str() == IncrementalToolsUpdate::KIND)
                        })) =>
                        Some(envelope.item.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            Vec::<ResponseItem>::new(),
            "{case}: a legacy compaction fork must drop notices for tool declarations it rebuilds"
        );
        let inherited_state = items.into_iter().find_map(|item| match item {
            RolloutItem::Compacted(item) => item.resume_metadata,
            _ => None,
        });
        assert_eq!(
            inherited_state,
            Some(codex_history::CompactionResumeMetadata {
                next_item_ordinal: None,
                rejected_audio_file_ids: Default::default(),
                spawn_environment_grant: None,
                dynamic_tools: None,
                observation_clock_floor_ms: None,
                multi_agent_version: Some(MultiAgentVersion::V2),
                last_started_turn_id: None,
                turn_attribution: None,
                previous_turn_settings: None,
            })
        );
        while child_thread
            .session
            .reference_context_item()
            .await
            .is_none()
        {
            tokio::task::yield_now().await;
        }
        let history = child_thread.session.clone_history().await;
        let mut instruction_count = 0;
        let mut managed_instructions = Vec::new();
        let mut model_instructions = Vec::new();
        for item in history.raw_items() {
            if let Some(base) = BaseInstructionsFragment::text_from_item(item) {
                model_instructions.push(base);
            }
            let ResponseItem::Message { role, content, .. } = item else {
                continue;
            };
            if role != "developer" {
                continue;
            }
            for content_item in content {
                if let ContentItem::InputText { text } = content_item {
                    instruction_count += usize::from(text == "Child developer instructions.");
                    if ModelInstructions::matches_text(text) {
                        model_instructions.push(text.as_str());
                    }
                    if ManagedDeveloperInstructions::matches_text(text) {
                        managed_instructions.push(text.as_str());
                    }
                }
            }
        }
        assert_eq!(
            (instruction_count, managed_instructions, model_instructions),
            (
                1,
                vec![current_managed_fragment.as_str()],
                vec!["Current model instructions."],
            ),
            "{case}: canonical context reconstruction must keep only the current child, managed, and model instructions"
        );

        let _ = harness
            .control
            .shutdown_live_agent(child_thread_id)
            .await
            .expect("child shutdown should submit");
        let _ = parent_thread
            .submit(Op::Shutdown {})
            .await
            .expect("parent shutdown should submit");
    }
}

#[tokio::test]
async fn spawn_agent_fork_flushes_parent_rollout_before_loading_history() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    let turn_context = parent_thread.session.new_default_turn().await;
    let parent_spawn_call_id = "spawn-call-unflushed".to_string();
    parent_thread
        .session
        .record_conversation_items(
            turn_context.as_ref(),
            turn_context.model_info(),
            &[
                assistant_message("unflushed final answer", Some(MessagePhase::FinalAnswer)),
                spawn_agent_call(&parent_spawn_call_id),
            ],
        )
        .await;

    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            harness.config.clone(),
            text_input("child task"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some(parent_spawn_call_id.clone()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                initial_task_message: Some("child task".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("forked spawn should flush parent rollout before loading history")
        .thread_id;

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let history = child_thread.session.clone_history().await;
    assert!(
        history_contains_text(history.raw_items(), "unflushed final answer"),
        "forked child history should include unflushed assistant final answers after flushing the parent rollout"
    );
    assert_eq!(
        history_text_match_count(history.raw_items(), "# Subagent Assignment"),
        1,
        "forked child history should contain one explicit assignment"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test]
async fn reference_backed_fork_persists_assignment_after_settings_across_resume() {
    let harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Legacy),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start legacy thread");
    let (parent_thread_id, parent_thread) = (parent.thread_id, parent.thread);
    parent_thread
        .session
        .inject_no_new_turn(vec![user_message("parent seed context")], None)
        .await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");
    let child_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: None,
    });
    let child_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            harness.config.clone(),
            text_input("child task"),
            child_source.clone(),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some("synthetic-spawn-call".to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                initial_task_message: Some("child task".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("reference-backed fork should spawn")
        .thread_id;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    child_thread.ensure_rollout_materialized().await;
    child_thread
        .flush_rollout()
        .await
        .expect("child rollout should flush");

    let physical_items = RolloutRecorder::load_rollout_items(
        child_thread
            .rollout_path()
            .expect("child rollout should exist")
            .as_path(),
    )
    .await
    .expect("load child rollout")
    .0;
    let reference_index = physical_items
        .iter()
        .position(|item| matches!(item, RolloutItem::RolloutReference(_)))
        .expect("child should preserve the parent reference");
    let settings_index = physical_items
        .iter()
        .position(|item| {
            matches!(
                item,
                RolloutItem::EventMsg {
                    event: EventMsg::ThreadSettingsApplied(_),
                    ..
                }
            )
        })
        .expect("child should persist effective settings");
    let assignment_index = physical_items
        .iter()
        .position(|item| {
            matches!(
                item,
                RolloutItem::ResponseItem(envelope)
                    if history_contains_text([&envelope.item], "# Subagent Assignment")
            )
        })
        .expect("child should persist its assignment");
    assert!(reference_index < settings_index && settings_index < assignment_index);
    let live_history = child_thread.session.clone_history().await;
    assert_eq!(
        history_text_match_count(live_history.raw_items(), "# Subagent Assignment"),
        1
    );

    harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    harness
        .control
        .resume_agent_from_rollout(harness.config.clone(), child_thread_id, child_source)
        .await
        .expect("child should resume");
    let resumed_child = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("resumed child should be registered");
    let resumed_history = resumed_child.session.clone_history().await;
    assert_eq!(
        history_text_match_count(resumed_history.raw_items(), "# Subagent Assignment"),
        1,
        "cold resume should retain exactly one explicit assignment"
    );

    let _ = harness.control.shutdown_live_agent(child_thread_id).await;
    let _ = parent_thread.submit(Op::Shutdown {}).await;
}

#[tokio::test]
async fn spawn_agent_respects_legacy_max_threads_alias() {
    let max_threads = 1usize;
    let (_home, config) = test_config_with_cli_overrides(vec![(
        "agents.max_threads".to_string(),
        TomlValue::Integer(max_threads as i64),
    )])
    .await;
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();

    let _ = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start thread");

    let first_agent_id = control
        .spawn_agent(
            config.clone(),
            text_input("hello"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed");

    let err = control
        .spawn_agent(
            config,
            text_input("hello again"),
            /*session_source*/ None,
        )
        .await
        .expect_err("spawn_agent should respect max threads");
    let CodexErrorDetails::AgentLimitReached {
        max_threads: seen_max_threads,
    } = err.details()
    else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*seen_max_threads, max_threads);

    let _ = control
        .shutdown_live_agent(first_agent_id)
        .await
        .expect("shutdown agent");
}

#[tokio::test]
async fn spawn_agent_releases_slot_after_shutdown() {
    let max_threads = 1usize;
    let (_home, config) = test_config_with_cli_overrides(vec![(
        "agents.max_concurrent_threads_per_session".to_string(),
        TomlValue::Integer(max_threads as i64),
    )])
    .await;
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();

    let first_agent_id = control
        .spawn_agent(
            config.clone(),
            text_input("hello"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed");
    let _ = control
        .shutdown_live_agent(first_agent_id)
        .await
        .expect("shutdown agent");

    let second_agent_id = control
        .spawn_agent(
            config.clone(),
            text_input("hello again"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed after shutdown");

    // Close the writer before the runtime reports shutdown.
    manager
        .get_thread(second_agent_id)
        .await
        .expect("agent thread should be loaded")
        .session
        .live_thread()
        .expect("agent should have a rollout writer")
        .shutdown()
        .await
        .expect("close agent rollout writer");
    let _ = control
        .shutdown_live_agent(second_agent_id)
        .await
        .expect("finish agent cleanup after shutdown");
    let registry = &control.runtime.registry;
    assert!(registry.reserve_spawn_slot(Some(max_threads)).is_ok());
}

#[tokio::test]
async fn spawn_agent_limit_shared_across_clones() {
    let max_threads = 1usize;
    let (_home, config) = test_config_with_cli_overrides(vec![(
        "agents.max_concurrent_threads_per_session".to_string(),
        TomlValue::Integer(max_threads as i64),
    )])
    .await;
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();
    let cloned = control.clone();

    let first_agent_id = cloned
        .spawn_agent(
            config.clone(),
            text_input("hello"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed");

    let err = control
        .spawn_agent(
            config,
            text_input("hello again"),
            /*session_source*/ None,
        )
        .await
        .expect_err("spawn_agent should respect shared guard");
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    let _ = control
        .shutdown_live_agent(first_agent_id)
        .await
        .expect("shutdown agent");
}

#[tokio::test]
async fn resume_agent_respects_max_threads_limit() {
    let max_threads = 1usize;
    let (_home, config) = test_config_with_cli_overrides(vec![(
        "agents.max_concurrent_threads_per_session".to_string(),
        TomlValue::Integer(max_threads as i64),
    )])
    .await;
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();

    let resumable_id = control
        .spawn_agent(
            config.clone(),
            text_input("hello"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed");
    let _ = control
        .shutdown_live_agent(resumable_id)
        .await
        .expect("shutdown resumable thread");

    let active_id = control
        .spawn_agent(
            config.clone(),
            text_input("occupy"),
            /*session_source*/ None,
        )
        .await
        .expect("spawn_agent should succeed for active slot");

    let err = control
        .resume_agent_from_rollout(config, resumable_id, SessionSource::Exec)
        .await
        .expect_err("resume should respect max threads");
    let CodexErrorDetails::AgentLimitReached {
        max_threads: seen_max_threads,
    } = err.details()
    else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*seen_max_threads, max_threads);

    let _ = control
        .shutdown_live_agent(active_id)
        .await
        .expect("shutdown active thread");
}

#[tokio::test]
async fn resume_agent_releases_slot_after_resume_failure() {
    let max_threads = 1usize;
    let (_home, config) = test_config_with_cli_overrides(vec![(
        "agents.max_concurrent_threads_per_session".to_string(),
        TomlValue::Integer(max_threads as i64),
    )])
    .await;
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let control = manager.agent_control();

    let _ = control
        .resume_agent_from_rollout(config.clone(), ThreadId::new(), SessionSource::Exec)
        .await
        .expect_err("resume should fail for missing rollout path");

    let resumed_id = control
        .spawn_agent(config, text_input("hello"), /*session_source*/ None)
        .await
        .expect("spawn should succeed after failed resume");
    let _ = control
        .shutdown_live_agent(resumed_id)
        .await
        .expect("shutdown resumed thread");
}

#[tokio::test]
async fn spawn_child_completion_notifies_parent_history() {
    let harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let _ = child_thread
        .submit(Op::Shutdown {})
        .await
        .expect("child shutdown should submit");

    assert_eq!(wait_for_subagent_notification(&parent_thread).await, true);
}

#[tokio::test]
async fn multi_agent_v2_completion_ignores_dead_direct_parent() {
    let harness = AgentControlHarness::new().await;
    let mut config = harness.config.clone();
    let _ = config.features.enable(Feature::MultiAgentV2);
    let root = harness
        .manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("root thread should start");
    let root_thread_id = root.thread_id;
    let root_thread = root.thread;
    let worker_path = AgentPath::root().join("worker_a").expect("worker path");
    let worker_thread_id = harness
        .control
        .spawn_agent(
            config.clone(),
            text_input("hello worker"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: root_thread_id,
                depth: 1,
                agent_path: Some(worker_path.clone()),
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("worker spawn should succeed");
    let tester_path = worker_path.join("tester").expect("tester path");
    let tester_thread_id = harness
        .control
        .spawn_agent(
            config,
            text_input("hello tester"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: worker_thread_id,
                depth: 2,
                agent_path: Some(tester_path.clone()),
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("tester spawn should succeed");
    harness
        .control
        .shutdown_live_agent(worker_thread_id)
        .await
        .expect("worker shutdown should succeed");

    let tester_thread = harness
        .manager
        .get_thread(tester_thread_id)
        .await
        .expect("tester thread should exist");
    let tester_turn = tester_thread.session.new_default_turn().await;
    let writes = &harness.control.runtime.unconfirmed_results;
    let before = writes.load(std::sync::atomic::Ordering::Acquire);
    tester_thread
        .session
        .send_event(
            tester_turn.as_ref(),
            EventMsg::TurnComplete(TurnCompleteEvent {
                root_turn_id: None,
                turn_id: tester_turn.sub_id.clone(),
                client_turn_id: None,
                started_at: None,
                last_agent_message: Some("done".to_string()),
                error: None,
                completed_at: None,
                duration_ms: None,
                time_to_first_token_ms: None,
            }),
        )
        .await;

    assert_eq!(writes.load(std::sync::atomic::Ordering::Acquire), before);
    sleep(Duration::from_millis(100)).await;

    assert!(
        !harness
            .manager
            .captured_ops()
            .into_iter()
            .any(|(thread_id, op)| {
                thread_id == worker_thread_id
                    && matches!(
                        op,
                        Op::InterAgentCommunication { communication, .. }
                            if communication.author == tester_path
                                && communication.recipient == worker_path
                                && communication.content == "done"
                    )
            })
    );

    let root_history = root_thread.session.clone_history().await;
    assert!(!history_contains_assistant_inter_agent_communication(
        root_history.raw_items(),
        &InterAgentCommunication::new(
            tester_path,
            AgentPath::root(),
            Vec::new(),
            "done".to_string(),
            /*trigger_turn*/ true,
        )
    ));
    assert!(!has_subagent_notification(root_history.raw_items()));
}

#[test]
fn terminal_result_writes_require_confirmation_after_the_parent_claims_mail() {
    let count = Arc::new(std::sync::atomic::AtomicUsize::default());
    let publish = || {
        MessageDelivery::publish(
            &AgentCommunicationContext::new(AgentCommunicationKind::Result, ThreadId::new()),
            &[],
            Some(&count),
        )
    };
    let parent = ThreadId::new();
    drop(publish().consumed(parent));
    let saved = publish();
    saved.consumed(parent).unwrap().confirm();
    assert!(saved.consumed(parent).is_none());
    assert_eq!(count.load(std::sync::atomic::Ordering::Acquire), 1);
}

#[tokio::test]
async fn multi_agent_v2_completion_queues_message_for_direct_parent() {
    let harness = AgentControlHarness::new().await;
    let (_root_thread_id, root_thread) = harness.start_thread().await;
    let (worker_thread_id, worker_thread) = harness.start_thread().await;
    let mut tester_config = harness.config.clone();
    let _ = tester_config.features.enable(Feature::MultiAgentV2);
    let tester_thread_id = harness
        .manager
        .start_thread(StartThreadOptions::new(tester_config.clone()))
        .await
        .expect("tester thread should start")
        .thread_id;
    let tester_thread = harness
        .manager
        .get_thread(tester_thread_id)
        .await
        .expect("tester thread should exist");
    let worker_path = AgentPath::root().join("worker_a").expect("worker path");
    let tester_path = worker_path.join("tester").expect("tester path");
    let tester_turn = tester_thread.session.new_default_turn().await;
    worker_thread
        .session
        .services
        .local_agent_runtime
        .control(worker_thread.session.session_id())
        .notify_parent_of_terminal_turn(
            crate::agent::api::AgentTurnOutcome {
                thread_id: tester_thread_id,
                turn_id: tester_turn.sub_id.clone(),
                source: SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                    parent_thread_id: worker_thread_id,
                    depth: 2,
                    agent_path: Some(tester_path.clone()),
                    agent_nickname: None,
                    agent_role: Some("explorer".to_string()),
                }),
                parent_turn_id: None,
                initiating_agent_path: None,
                status: AgentStatus::Completed(Some("done".to_string())),
                error_info: None,
            },
            MultiAgentVersion::V2,
            Some("resp_cccccccccccccccccccccccccccccccc".into()),
            &codex_rollout_trace::ThreadTraceContext::disabled(),
        )
        .await;

    let expected_message = crate::session_prefix::format_inter_agent_completion_message(
        worker_path.clone(),
        tester_path.clone(),
        &AgentStatus::Completed(Some("done".to_string())),
    )
    .expect("completed status should render");
    let expected = (
        worker_thread_id,
        Op::InterAgentCommunication {
            communication: InterAgentCommunication::new(
                tester_path.clone(),
                worker_path.clone(),
                Vec::new(),
                expected_message.clone(),
                /*trigger_turn*/ false,
            ),
            start_options: Default::default(),
        },
    );

    timeout(Duration::from_secs(5), async {
        loop {
            let captured = harness
                .manager
                .captured_ops()
                .into_iter()
                .find(|entry| captured_op_matches(entry, &expected));
            if captured.is_some() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("captured terminal outcome should queue a direct-parent message");

    let root_history = root_thread.session.clone_history().await;
    assert!(!history_contains_assistant_inter_agent_communication(
        root_history.raw_items(),
        &InterAgentCommunication::new(
            tester_path,
            AgentPath::root(),
            Vec::new(),
            expected_message,
            /*trigger_turn*/ false,
        )
    ));
}

#[tokio::test]
async fn completion_watcher_notifies_parent_when_child_is_missing() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    let child_thread_id = ThreadId::new();

    harness.control.maybe_start_completion_watcher(
        child_thread_id,
        Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: Some("explorer".to_string()),
        })),
        child_thread_id.to_string(),
        /*child_agent_path*/ None,
    );

    assert_eq!(wait_for_subagent_notification(&parent_thread).await, true);

    let history = parent_thread.session.clone_history().await;
    assert_eq!(
        history_contains_text(
            history.raw_items(),
            &format!("\"agent_path\":\"{child_thread_id}\"")
        ),
        true
    );
    assert_eq!(
        history_contains_text(history.raw_items(), "\"status\":\"not_found\""),
        true
    );
}

#[tokio::test]
async fn completion_watcher_does_not_hide_tree_shutdown_failure() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let (child_thread_id, _child_thread) = harness.start_thread().await;

    harness.control.maybe_start_completion_watcher(
        child_thread_id,
        Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: Some("explorer".to_string()),
        })),
        child_thread_id.to_string(),
        /*child_agent_path*/ None,
    );
    harness.control.runtime.record_shutdown_failure(
        crate::thread_manager::AgentTreeShutdownFailure::operation_failed(
            "completion_watcher_test",
            "test",
            Some(parent_thread_id),
            "test_error",
        ),
    );
    let shutdown = harness.control.runtime.request_shutdown();

    timeout(Duration::from_secs(5), shutdown.wait())
        .await
        .expect("completion watcher should stop during tree shutdown")
        .expect_err("recorded tree shutdown failure should be returned");
}

#[tokio::test]
async fn spawn_thread_subagent_gets_random_nickname_in_session_source() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let snapshot = child_thread.config_snapshot().await;

    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: seen_parent_thread_id,
        depth,
        agent_nickname,
        agent_role,
        ..
    }) = snapshot.session_source
    else {
        panic!("expected thread-spawn sub-agent source");
    };
    assert_eq!(seen_parent_thread_id, parent_thread_id);
    assert_eq!(depth, 1);
    assert!(agent_nickname.is_some());
    assert_eq!(agent_role, Some("explorer".to_string()));
}

#[tokio::test]
async fn spawn_thread_subagents_persist_parent_originator_across_new_and_full_fork() {
    let harness = AgentControlHarness::new().await;
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            metrics_service_name: Some("codex_work_desktop".to_string()),
            environments: Some(Vec::new()),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("parent thread should start");
    let parent_originator = persisted_originator(&parent.thread).await;
    assert_eq!(parent_originator, "codex_work_desktop");

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: parent.thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let child_originator = persisted_originator(&child_thread).await;
    assert_eq!(child_originator, parent_originator);

    let child = harness
        .control
        .spawn_agent_with_metadata(
            harness.config.clone(),
            text_input("hello forked child"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: parent.thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            }),
            SpawnAgentOptions {
                fork_parent_spawn_call_id: Some("spawn-call-full-history".to_string()),
                fork_mode: Some(SpawnAgentForkMode::FullHistory),
                ..Default::default()
            },
        )
        .await
        .expect("forked child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child.thread_id)
        .await
        .expect("child thread should be registered");
    let child_originator = persisted_originator(&child_thread).await;
    assert_eq!(child_originator, parent_originator);
}

#[tokio::test]
async fn spawn_thread_subagent_uses_role_specific_nickname_candidates() {
    let mut harness = AgentControlHarness::new().await;
    harness.config.agent_roles.insert(
        "researcher".to_string(),
        AgentRoleConfig {
            description: Some("Research role".to_string()),
            config_file: None,
            nickname_candidates: Some(vec!["Atlas".to_string()]),
        },
    );
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("researcher".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let snapshot = child_thread.config_snapshot().await;

    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn { agent_nickname, .. }) =
        snapshot.session_source
    else {
        panic!("expected thread-spawn sub-agent source");
    };
    assert_eq!(agent_nickname, Some("Atlas".to_string()));
}

/// Resume restores the child's saved metadata and roots even after its parent deselects an environment.
#[tokio::test]
async fn resume_thread_subagent_restores_stored_metadata() {
    let (home, config) = test_config().await;
    let thread_store = Arc::new(InMemoryThreadStore::default());
    let auth_manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy"));
    let manager = ThreadManager::new(
        &config,
        crate::build_startup_models(
            &config,
            auth_manager.clone(),
            uuid::Uuid::new_v4().to_string(),
            Arc::new(ModelCatalogSettings::disk(config.codex_home.to_path_buf())),
        ),
        crate::CodexAppsToolsCache::default(),
        SessionSource::Exec,
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        empty_extension_registry(),
        Arc::new(crate::test_support::EmptyUserInstructionsProvider),
        /*analytics_events_client*/ None,
        crate::thread_manager::passthrough_image_store(),
        thread_store.clone(),
        /*agent_graph_store*/ None,
        /*attestation_provider*/ None,
        /*external_time_provider*/ None,
    );
    let control = manager.agent_control();
    let harness = AgentControlHarness {
        _home: home,
        config,
        state_db: None,
        manager,
        control,
    };
    let roots = vec![SelectedCapabilityRoot {
        id: "saved-root".to_string(),
        location: CapabilityRootLocation::Environment {
            environment_id: codex_exec_server::LOCAL_ENVIRONMENT_ID.to_string(),
            path: PathUri::from_abs_path(&harness.config.cwd),
        },
    }];
    let mut thread_extension_init = ExtensionDataInit::new();
    thread_extension_init.insert(roots.clone());
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            thread_extension_init,
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start parent with roots");
    let parent_thread_id = parent.thread_id;
    let parent_thread = parent.thread;
    let agent_path = AgentPath::from_string("/root/explorer".to_string())
        .expect("test agent path should be valid");

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(agent_path.clone()),
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    child_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    child_thread
        .session
        .flush_rollout()
        .await
        .expect("flush child rollout");
    let mut status_rx = child_thread.subscribe_status();
    if matches!(status_rx.borrow().clone(), AgentStatus::PendingInit) {
        timeout(Duration::from_secs(5), async {
            loop {
                status_rx
                    .changed()
                    .await
                    .expect("child status should advance past pending init");
                if !matches!(status_rx.borrow().clone(), AgentStatus::PendingInit) {
                    break;
                }
            }
        })
        .await
        .expect("child should initialize before shutdown");
    }
    let original_environments = child_thread.environment_selections().await;
    assert_eq!(
        child_thread.session.services.selected_capability_roots,
        roots
    );
    let original_snapshot = child_thread.config_snapshot().await;
    let original_nickname = original_snapshot
        .session_source
        .get_nickname()
        .expect("spawned sub-agent should have a nickname");
    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(stored_thread) = thread_store
                .read_thread(ReadThreadParams {
                    thread_id: child_thread_id,
                    include_archived: true,
                    include_history: false,
                })
                .await
                && stored_thread.agent_nickname.is_some()
                && stored_thread.agent_role.as_deref() == Some("explorer")
                && stored_thread.agent_path.as_deref() == Some(agent_path.as_str())
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child thread metadata should be persisted to sqlite before shutdown");

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");

    parent_thread
        .update_thread_settings(ThreadSettingsOverrides {
            request_country: Some(RequestCountry::from_iso_code("US").unwrap()),
            environments: Some(TurnEnvironmentRequests::new(
                harness.config.cwd.clone(),
                Vec::new(),
            )),
            ..Default::default()
        })
        .await
        .expect("deselect parent environment");
    // Resume inherits the parent's current attachments, so activate the accepted settings.
    let parent_turn = parent_thread
        .session
        .new_turn_with_default_settings("parent-deselected".to_string(), Default::default())
        .await;
    assert_eq!(
        parent_turn.initial_environments.selected_capability_roots(),
        Vec::new()
    );

    assert_eq!(
        original_snapshot.history_mode,
        codex_protocol::protocol::ThreadHistoryMode::Legacy
    );
    let before_resume = thread_store.calls().await;
    let resumed_thread_id = harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            child_thread_id,
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
        )
        .await
        .expect("resume should succeed");
    // Remote stores reject unbounded reads on their metadata API.
    let after_resume = thread_store.calls().await;
    assert_eq!(
        after_resume.read_thread_with_history,
        before_resume.read_thread_with_history
    );
    assert!(after_resume.load_history > before_resume.load_history);
    assert_eq!(resumed_thread_id, child_thread_id);

    let resumed_thread = harness
        .manager
        .get_thread(resumed_thread_id)
        .await
        .expect("resumed child thread should exist");
    assert_eq!(
        resumed_thread.session.services.selected_capability_roots,
        roots
    );
    resumed_thread
        .update_thread_settings(ThreadSettingsOverrides {
            environments: Some(TurnEnvironmentRequests::new(
                harness.config.cwd.clone(),
                original_environments
                    .clone()
                    .into_iter()
                    .map(TurnEnvironmentSelection::into_request)
                    .collect(),
            )),
            ..Default::default()
        })
        .await
        .expect("reselect child environment");
    assert_eq!(
        resumed_thread.environment_selections().await,
        original_environments
    );
    let child_turn = resumed_thread
        .session
        .new_turn_with_default_settings("child-reselected".to_string(), Default::default())
        .await;
    assert_eq!(
        child_turn.initial_environments.selected_capability_roots(),
        roots
    );
    assert_eq!(
        resumed_thread.session.prompt_cache_key(),
        resumed_thread_id,
        "resume should keep the resumed thread's own cache key"
    );
    assert_ne!(
        resumed_thread.session.prompt_cache_key(),
        parent_thread.session.prompt_cache_key(),
        "resume must not opportunistically inherit cache state from a live parent"
    );
    let resumed_snapshot = resumed_thread.config_snapshot().await;
    assert_eq!(
        resumed_snapshot.request_country,
        RequestCountry::from_iso_code("US").unwrap()
    );
    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: resumed_parent_thread_id,
        depth: resumed_depth,
        agent_path: resumed_agent_path,
        agent_nickname: resumed_nickname,
        agent_role: resumed_role,
        ..
    }) = resumed_snapshot.session_source
    else {
        panic!("expected thread-spawn sub-agent source");
    };
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    assert_eq!(resumed_depth, 1);
    assert_eq!(resumed_agent_path, Some(agent_path));
    assert_eq!(resumed_nickname, Some(original_nickname));
    assert_eq!(resumed_role, Some("explorer".to_string()));

    let _ = harness
        .control
        .shutdown_live_agent(resumed_thread_id)
        .await
        .expect("resumed child shutdown should submit");
}

#[tokio::test]
async fn resume_agent_from_rollout_reads_archived_rollout_path() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let child_thread_id = harness
        .spawn_anonymous_child(parent_thread_id, SpawnAgentOptions::default())
        .await;

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    persist_thread_for_tree_resume(&child_thread, "persist before archiving").await;
    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should succeed");
    let store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    store
        .archive_thread(ArchiveThreadParams {
            thread_id: child_thread_id,
        })
        .await
        .expect("child thread should archive");

    let mut sender_config = harness.config.clone();
    sender_config.ephemeral = true;
    let resumed_thread_id = harness
        .control
        .resume_agent_from_rollout(sender_config.clone(), child_thread_id, SessionSource::Exec)
        .await
        .expect("resume should find archived rollout");
    assert_eq!(resumed_thread_id, child_thread_id);
    let resumed_child = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("resumed child should be loaded");
    assert!(sender_config.ephemeral);
    assert!(!resumed_child.config_snapshot().await.ephemeral);
    assert!(resumed_child.session.services.live_thread.is_some());
    let mut persisted_marker = user_message("persist after ephemeral archived resume");
    // Recording fills missing identity fields; fix them so the disk comparison stays exact.
    persisted_marker.set_id(Some(ResponseItemId::with_suffix(
        "msg",
        "persisted-after-archive",
    )));
    persisted_marker.set_turn_id_if_missing("persisted-after-archive");
    persisted_marker.set_create_time_if_missing(123.into());
    // History classifies unannotated message content as unknown.
    let content = codex_context_fragments::to_annotated_content(&mut persisted_marker)
        .expect("message content");
    codex_context_fragments::set_annotated_content(&mut persisted_marker, content)
        .expect("classified message content");
    resumed_child
        .inject_response_items(vec![persisted_marker.clone()])
        .await
        .expect("resumed archived history should remain writable");

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("resumed child shutdown should succeed");
    let reopened_store = LocalThreadStore::new(
        LocalThreadStoreConfig::from_config(&harness.config),
        harness.state_db.clone(),
    );
    let persisted = reopened_store
        .load_history(LoadThreadHistoryParams {
            thread_id: child_thread_id,
            include_archived: true,
        })
        .await
        .expect("independent store should reopen archived history");
    let persisted_responses = persisted
        .items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::ResponseItem(response) => Some(&response.item),
            _ => None,
        })
        .collect::<Vec<_>>();
    let persisted_markers = persisted_responses
        .iter()
        .copied()
        .filter(|item| history_contains_text([*item], "persist after ephemeral archived resume"))
        .collect::<Vec<_>>();
    assert_eq!(persisted_markers, vec![&persisted_marker]);
}

#[tokio::test]
async fn resume_agent_from_rollout_uses_persisted_checkpoint_environment() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let child_thread_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                parent_thread_id: Some(parent_thread_id),
                ..Default::default()
            },
        )
        .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let persisted_cwd = harness.config.codex_home.join("resumed-agent-environment");
    std::fs::create_dir_all(persisted_cwd.as_path()).expect("create persisted agent environment");
    let persisted_environment =
        persist_thread_environment_for_resume(&child_thread, persisted_cwd).await;

    harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should submit");
    harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            child_thread_id,
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
        )
        .await
        .expect("child should resume");

    let resumed = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("resumed child should exist");
    assert_eq!(
        resumed.environment_selections().await,
        vec![persisted_environment]
    );
}

#[tokio::test]
async fn resume_root_from_rollout_uses_persisted_checkpoint_environment() {
    let harness = AgentControlHarness::new().await;
    let (thread_id, thread) = harness.start_thread().await;
    let persisted_cwd = harness.config.codex_home.join("resumed-root-environment");
    std::fs::create_dir_all(persisted_cwd.as_path()).expect("create persisted root environment");
    let persisted_environment = persist_thread_environment_for_resume(&thread, persisted_cwd).await;

    thread
        .submit(Op::Shutdown {})
        .await
        .expect("root shutdown should submit");
    harness
        .control
        .resume_agent_from_rollout(harness.config.clone(), thread_id, SessionSource::Exec)
        .await
        .expect("root should resume");

    let resumed = harness
        .manager
        .get_thread(thread_id)
        .await
        .expect("resumed root should exist");
    assert_eq!(
        resumed.environment_selections().await,
        vec![persisted_environment]
    );
}

#[test_case::test_case(vec!["child-plugin".to_string()]; "saved disabled plugin")]
#[test_case::test_case(Vec::new(); "saved empty selection")]
#[tokio::test]
async fn resume_agent_from_paginated_rollout_loads_model_context(disabled_plugin_ids: Vec<String>) {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_paginated_thread().await;
    let child_thread_id = harness
        .spawn_anonymous_child(
            parent_thread_id,
            SpawnAgentOptions {
                parent_thread_id: Some(parent_thread_id),
                disabled_plugin_ids: Some(disabled_plugin_ids.clone()),
                ..Default::default()
            },
        )
        .await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    assert_eq!(
        child_thread.config_snapshot().await.history_mode,
        ThreadHistoryMode::Paginated
    );
    persist_thread_for_tree_resume(&child_thread, "persist before resume").await;
    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("child shutdown should succeed");

    // Resuming restores the child's saved selection even after its parent changes.
    parent_thread
        .update_thread_settings(ThreadSettingsOverrides {
            disabled_plugin_ids: Some(vec!["parent-plugin".to_string()]),
            ..Default::default()
        })
        .await
        .expect("change parent plugin selection");

    let resumed_thread_id = harness
        .control
        .resume_agent_from_rollout(harness.config.clone(), child_thread_id, SessionSource::Exec)
        .await
        .expect("resume should load paginated model context");
    assert_eq!(resumed_thread_id, child_thread_id);
    let resumed_thread = harness
        .manager
        .get_thread(resumed_thread_id)
        .await
        .expect("resumed child thread should exist");
    assert_eq!(
        resumed_thread
            .thread_settings_snapshot()
            .await
            .disabled_plugin_ids,
        disabled_plugin_ids
    );
    assert!(
        history_contains_text(
            resumed_thread.session.clone_history().await.raw_items(),
            "persist before resume",
        ),
        "resumed child should keep its persisted model context"
    );

    let _ = harness
        .control
        .shutdown_live_agent(child_thread_id)
        .await
        .expect("resumed child shutdown should succeed");
    let _ = parent_thread
        .submit(Op::Shutdown {})
        .await
        .expect("parent shutdown should submit");
}

#[tokio::test]
async fn list_agent_subtree_thread_ids_includes_anonymous_and_closed_descendants() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;
    let worker_path = AgentPath::root().join("worker").expect("worker path");
    let reviewer_path = AgentPath::root().join("reviewer").expect("reviewer path");

    let worker_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello worker"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(worker_path.clone()),
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("worker spawn should succeed");
    let worker_child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello worker child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: worker_thread_id,
                depth: 2,
                agent_path: Some(
                    worker_path
                        .join("child")
                        .expect("worker child path should be valid"),
                ),
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("worker child spawn should succeed");
    let no_path_child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello anonymous child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: worker_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("no-path child spawn should succeed");
    let no_path_grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello anonymous grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: no_path_child_thread_id,
                depth: 3,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("no-path grandchild spawn should succeed");
    let _reviewer_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello reviewer"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(reviewer_path),
                agent_nickname: None,
                agent_role: Some("reviewer".to_string()),
            })),
        )
        .await
        .expect("reviewer spawn should succeed");

    let _ = harness
        .control
        .shutdown_live_agent(no_path_grandchild_thread_id)
        .await
        .expect("no-path grandchild shutdown should succeed");

    let mut worker_subtree_thread_ids = harness
        .manager
        .list_agent_subtree_thread_ids(worker_thread_id)
        .await
        .expect("worker subtree thread ids should load");
    worker_subtree_thread_ids.sort_by_key(ToString::to_string);
    let mut expected_worker_subtree_thread_ids = vec![
        worker_thread_id,
        worker_child_thread_id,
        no_path_child_thread_id,
        no_path_grandchild_thread_id,
    ];
    expected_worker_subtree_thread_ids.sort_by_key(ToString::to_string);
    assert_eq!(
        worker_subtree_thread_ids,
        expected_worker_subtree_thread_ids
    );

    let mut no_path_child_subtree_thread_ids = harness
        .manager
        .list_agent_subtree_thread_ids(no_path_child_thread_id)
        .await
        .expect("no-path subtree thread ids should load");
    no_path_child_subtree_thread_ids.sort_by_key(ToString::to_string);
    let mut expected_no_path_child_subtree_thread_ids =
        vec![no_path_child_thread_id, no_path_grandchild_thread_id];
    expected_no_path_child_subtree_thread_ids.sort_by_key(ToString::to_string);
    assert_eq!(
        no_path_child_subtree_thread_ids,
        expected_no_path_child_subtree_thread_ids
    );
}

#[tokio::test]
async fn list_agent_subtree_thread_ids_finds_live_descendants_of_unloaded_root() {
    let (_home, config) = test_config().await;
    let manager = ThreadManager::with_models_provider_home_and_state_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        /*state_db*/ None,
    );
    let control = manager.agent_control();
    let parent_thread_id = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("parent should start")
        .thread_id;

    let child_thread_id = control
        .spawn_agent(
            config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = control
        .spawn_agent(
            config,
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    manager.remove_thread(&parent_thread_id).await;

    let mut subtree_thread_ids = manager
        .list_agent_subtree_thread_ids(parent_thread_id)
        .await
        .expect("live subtree should load");
    subtree_thread_ids.sort_by_key(ToString::to_string);
    let mut expected_subtree_thread_ids =
        vec![parent_thread_id, child_thread_id, grandchild_thread_id];
    expected_subtree_thread_ids.sort_by_key(ToString::to_string);

    assert_eq!(subtree_thread_ids, expected_subtree_thread_ids);
}

#[tokio::test]
async fn registered_shutdown_refuses_a_foreign_session_or_replaced_tree() -> anyhow::Result<()> {
    let harness = AgentControlHarness::new().await;
    let (id, thread) = harness.start_thread().await;
    let session_id = thread.session.session_id();
    let runtime = &thread.session.services.local_agent_runtime;
    let owner = runtime.control(session_id);
    owner.register_session_root(id, /*current_parent_thread_id*/ None);
    let stale = harness.control.runtime.control(session_id);
    stale.register_session_root(id, /*current_parent_thread_id*/ None);

    for control in [runtime.control(ThreadId::new().into()), stale] {
        let error = control.shutdown_registered_agent(id).await.unwrap_err();
        assert!(matches!(
            error.details(),
            CodexErrorDetails::ThreadNotFound(target) if *target == id
        ));
        assert!(Arc::ptr_eq(&harness.manager.get_thread(id).await?, &thread));
        assert!(thread.is_running());
    }
    owner.shutdown_registered_agent(id).await?;
    assert_thread_not_loaded(&harness.manager, id).await;
    Ok(())
}

#[tokio::test]
async fn shutdown_owned_descendants_releases_unloaded_slots() -> anyhow::Result<()> {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let control = &harness.control;
    let descendants = control
        .runtime
        .live_thread_spawn_descendants(parent_thread_id)
        .await?;
    grandchild_thread.shutdown_and_wait().await?;
    harness.manager.remove_thread(&grandchild_thread_id).await;

    control.shutdown_live_agent(parent_thread_id).await?;
    control.shutdown_descendants(descendants).await?;

    assert_eq!(
        harness.control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(child_thread_id).await,
        AgentStatus::NotFound
    );
    let registry = &control.runtime.registry;
    assert!(registry.reserve_spawn_slot(/*max_threads*/ Some(1)).is_ok());

    let shutdown_ids = harness
        .manager
        .captured_ops()
        .into_iter()
        .filter_map(|(thread_id, op)| matches!(op, Op::Shutdown).then_some(thread_id))
        .collect::<Vec<_>>();
    let mut expected_shutdown_ids = vec![parent_thread_id, child_thread_id];
    expected_shutdown_ids.sort_by_key(std::string::ToString::to_string);
    let mut shutdown_ids = shutdown_ids;
    shutdown_ids.sort_by_key(std::string::ToString::to_string);
    assert_eq!(shutdown_ids, expected_shutdown_ids);
    Ok(())
}

#[tokio::test]
async fn shutdown_agent_tree_closes_descendants_when_started_at_child() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _parent_thread) = harness.start_thread().await;

    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let _ = harness
        .control
        .close_agent(child_thread_id)
        .await
        .expect("child close should succeed");

    let _ = harness
        .control
        .shutdown_agent_tree(parent_thread_id)
        .await
        .expect("tree shutdown should succeed");

    assert_eq!(
        harness.control.get_status(child_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(grandchild_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );

    let shutdown_ids = harness
        .manager
        .captured_ops()
        .into_iter()
        .filter_map(|(thread_id, op)| matches!(op, Op::Shutdown).then_some(thread_id))
        .collect::<Vec<_>>();
    let mut expected_shutdown_ids = vec![parent_thread_id, child_thread_id, grandchild_thread_id];
    expected_shutdown_ids.sort_by_key(std::string::ToString::to_string);
    let mut shutdown_ids = shutdown_ids;
    shutdown_ids.sort_by_key(std::string::ToString::to_string);
    assert_eq!(shutdown_ids, expected_shutdown_ids);
}

#[tokio::test]
async fn resume_agent_from_rollout_does_not_reopen_closed_descendants() {
    let mut harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;

    harness.control = harness.control.runtime.control(parent_thread_id.into());
    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&parent_thread, "parent persisted").await;
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let _ = harness
        .control
        .close_agent(child_thread_id)
        .await
        .expect("child close should succeed");
    let _ = harness
        .control
        .shutdown_live_agent(parent_thread_id)
        .await
        .expect("parent shutdown should succeed");

    let resumed_parent_thread_id = harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            parent_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("single-thread resume should succeed");
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    assert_ne!(
        harness.control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(child_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(grandchild_thread_id).await,
        AgentStatus::NotFound
    );

    let _ = harness
        .control
        .shutdown_agent_tree(parent_thread_id)
        .await
        .expect("tree shutdown after resume should succeed");
}

#[test]
fn goal_supervisor_spawn_reconciles_stale_persisted_state() {
    run_goal_supervisor_test(
        "goal_supervisor_spawn_reconciles_stale_persisted_state",
        goal_supervisor_spawn_reconciles_stale_persisted_state_inner(),
    );
}

async fn goal_supervisor_spawn_reconciles_stale_persisted_state_inner() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires state db");
    let goal = ThreadGoal {
        thread_id: parent_thread_id,
        objective: "Continue the daily release cycle.".to_string(),
        status: ThreadGoalStatus::Active,
        token_budget: None,
        tokens_used: 0,
        time_used_seconds: 0,
        created_at: 1,
        updated_at: 1,
    };
    let supervisor_path = AgentPath::root()
        .join("goal_supervisor")
        .expect("supervisor path");
    let stale_helper_thread_ids = [ThreadId::new(), ThreadId::new()];
    for stale_helper_thread_id in stale_helper_thread_ids {
        let stale_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            depth: 1,
            agent_path: Some(supervisor_path.clone()),
            agent_nickname: None,
            agent_role: Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME.to_string()),
        });
        let stale_metadata = codex_state::ThreadMetadataBuilder::new(
            stale_helper_thread_id,
            harness
                .config
                .codex_home
                .join(format!("{stale_helper_thread_id}.jsonl"))
                .to_path_buf(),
            chrono::Utc::now(),
            stale_source,
        )
        .build("openai");
        state_db
            .upsert_thread(&stale_metadata)
            .await
            .expect("stale supervisor metadata should persist");
        state_db
            .upsert_thread_spawn_edge(
                parent_thread_id,
                stale_helper_thread_id,
                DirectionalThreadSpawnEdgeStatus::Open,
            )
            .await
            .expect("stale supervisor edge should persist");
    }
    harness
        .control
        .runtime
        .register_session_root(parent_thread_id, /*current_parent_thread_id*/ None);
    for stale_helper_thread_id in stale_helper_thread_ids {
        assert!(
            harness
                .control
                .runtime
                .registry
                .agent_metadata_for_thread(stale_helper_thread_id)
                .is_none(),
            "persisted stale helpers must remain lazy"
        );
        assert_eq!(
            harness.control.get_status(stale_helper_thread_id).await,
            AgentStatus::NotFound,
            "restored supervisor metadata must not be mistaken for a live helper"
        );
    }

    let replacement_thread_id =
        crate::goal_supervisor::spawn_supervisor_helper_for_test(&parent_thread.session, &goal)
            .await
            .expect("new supervisor spawn should reconcile stale persisted state");

    assert!(!stale_helper_thread_ids.contains(&replacement_thread_id));
    let open_children = state_db
        .list_thread_spawn_children_with_status(
            parent_thread_id,
            DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("open child query should succeed");
    let closed_children = state_db
        .list_thread_spawn_children_with_status(
            parent_thread_id,
            DirectionalThreadSpawnEdgeStatus::Closed,
        )
        .await
        .expect("closed child query should succeed");
    for stale_helper_thread_id in stale_helper_thread_ids {
        assert!(!open_children.contains(&stale_helper_thread_id));
        assert!(closed_children.contains(&stale_helper_thread_id));
    }
}

#[test]
fn goal_supervisor_reconciliation_preserves_running_supervisor_and_worker() {
    run_goal_supervisor_test(
        "goal_supervisor_reconciliation_preserves_running_supervisor_and_worker",
        goal_supervisor_reconciliation_preserves_running_supervisor_and_worker_inner(),
    );
}

async fn goal_supervisor_reconciliation_preserves_running_supervisor_and_worker_inner() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, _) = harness.start_thread().await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires state db");
    let supervisor_path = AgentPath::root()
        .join("goal_supervisor")
        .expect("supervisor path");
    let mut helper_config = harness.config.clone();
    helper_config.ephemeral = true;
    let helper_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            helper_config,
            text_input("supervise"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(supervisor_path.clone()),
                agent_nickname: None,
                agent_role: Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME.to_string()),
            }),
            SpawnAgentOptions::default(),
        )
        .await
        .expect("supervisor helper should spawn")
        .thread_id;
    let worker_thread_id = harness
        .control
        .spawn_agent_with_metadata(
            harness.config.clone(),
            text_input("work"),
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: Some(AgentPath::root().join("worker").expect("worker path")),
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            }),
            SpawnAgentOptions::default(),
        )
        .await
        .expect("worker should spawn")
        .thread_id;
    for child_thread_id in [helper_thread_id, worker_thread_id] {
        state_db
            .upsert_thread_spawn_edge(
                parent_thread_id,
                child_thread_id,
                DirectionalThreadSpawnEdgeStatus::Open,
            )
            .await
            .expect("child edge should persist");
    }
    let foreign_supervisor_thread_id = ThreadId::new();
    let foreign_supervisor_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: ThreadId::new(),
        depth: 1,
        agent_path: Some(
            AgentPath::root()
                .join("foreign_goal_supervisor")
                .expect("foreign supervisor path"),
        ),
        agent_nickname: None,
        agent_role: Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME.to_string()),
    });
    let foreign_supervisor_metadata = codex_state::ThreadMetadataBuilder::new(
        foreign_supervisor_thread_id,
        harness
            .config
            .codex_home
            .join(format!("{foreign_supervisor_thread_id}.jsonl"))
            .to_path_buf(),
        chrono::Utc::now(),
        foreign_supervisor_source,
    )
    .build("openai");
    state_db
        .upsert_thread(&foreign_supervisor_metadata)
        .await
        .expect("foreign supervisor metadata should persist");
    state_db
        .upsert_thread_spawn_edge(
            parent_thread_id,
            foreign_supervisor_thread_id,
            DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("inaccurate foreign supervisor edge should persist");

    let first_result = harness
        .control
        .reconcile_goal_supervisor_state(parent_thread_id, &supervisor_path)
        .await
        .expect("first reconciliation should succeed");
    let second_result = harness
        .control
        .reconcile_goal_supervisor_state(parent_thread_id, &supervisor_path)
        .await
        .expect("second reconciliation should be idempotent");

    assert_eq!(first_result, Some(helper_thread_id));
    assert_eq!(second_result, Some(helper_thread_id));
    let open_children = state_db
        .list_thread_spawn_children_with_status(
            parent_thread_id,
            DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("open child query should succeed");
    assert!(open_children.contains(&helper_thread_id));
    assert!(open_children.contains(&worker_thread_id));
    assert!(
        open_children.contains(&foreign_supervisor_thread_id),
        "reconciliation must not trust an inaccurate edge over the stored supervisor parent"
    );
}

#[test]
fn goal_supervisor_waits_for_parent_turn_to_finish() {
    run_goal_supervisor_test(
        "goal_supervisor_waits_for_parent_turn_to_finish",
        goal_supervisor_waits_for_parent_turn_to_finish_inner(),
    );
}

async fn goal_supervisor_waits_for_parent_turn_to_finish_inner() {
    let harness = AgentControlHarness::new().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");
    let goal = ThreadGoal {
        thread_id: parent_thread_id,
        objective: "Wait for the parent turn, then continue.".to_string(),
        status: ThreadGoalStatus::Active,
        token_budget: None,
        tokens_used: 0,
        time_used_seconds: 0,
        created_at: 1,
        updated_at: 1,
    };
    let parent_only = harness.manager.list_thread_ids().await;
    *parent_thread.session.active_turn.lock().await = Some(ActiveTurn::default());

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        "goal-supervisor-busy-parent-test",
        &goal,
    )
    .await
    .expect("busy parent should defer the supervisor");

    assert_eq!(harness.manager.list_thread_ids().await, parent_only);

    *parent_thread.session.active_turn.lock().await = None;
    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        "goal-supervisor-busy-parent-test",
        &goal,
    )
    .await
    .expect("idle parent should start the deferred supervisor");

    let helper_thread_id = spawned_thread_id_after(&harness.manager, &parent_only).await;
    assert!(harness.manager.get_thread(helper_thread_id).await.is_ok());
}

#[test]
fn goal_supervisor_idle_shutdown_fence_defers_and_retries_checkin() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_idle_shutdown_fence_defers_and_retries_checkin",
        goal_supervisor_idle_shutdown_fence_defers_and_retries_checkin_inner(),
    )
}

async fn goal_supervisor_idle_shutdown_fence_defers_and_retries_checkin_inner() -> anyhow::Result<()>
{
    let server = start_mock_server().await;
    let request_log = mount_response_sequence(
        &server,
        vec![
            sse_response(sse(vec![
                ev_response_created("fenced-supervisor"),
                ev_completed("fenced-supervisor"),
            ]))
            .set_delay(Duration::from_secs(30)),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (thread_id, thread) = harness.start_thread().await;
    thread.ensure_rollout_materialized().await;
    thread.flush_rollout().await?;
    let db = harness.state_db.as_ref().expect("state db");
    let (goal_id, goal) =
        create_active_thread_goal_for_test(db, thread_id, &thread.session, "Retry check-in")
            .await?;
    let before = harness.manager.list_thread_ids().await;
    let fence = thread
        .try_fence_goal_supervisor_for_idle_shutdown()
        .await
        .expect("idle session should allow a shutdown fence");
    assert!(
        thread
            .try_fence_goal_supervisor_for_idle_shutdown()
            .await
            .is_none(),
        "two idle replacements must not own the same session"
    );
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
        .await?;
    assert_eq!(harness.manager.list_thread_ids().await, before);
    // Dropping the fence models cancellation or a failed shutdown submission.
    drop(fence);
    // This harness has no GoalExtension, so invoke its idle admission explicitly.
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
        .await?;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let helper_id = spawned_thread_id_after(&harness.manager, &before).await;
    assert!(
        thread
            .try_fence_goal_supervisor_for_idle_shutdown()
            .await
            .is_none(),
        "an owned supervisor must prevent replacement of its parent"
    );
    assert_eq!(
        crate::goal_supervisor::snooze_supervisor_helper(
            &thread.session,
            ThreadId::new(),
            60,
            None,
        )
        .await?,
        None,
        "a different helper must not snooze the current goal"
    );
    assert_eq!(
        crate::goal_supervisor::snooze_supervisor_helper(&thread.session, helper_id, 60, None)
            .await?,
        Some(60)
    );
    assert!(
        db.thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(thread_id, &goal_id)
            .await?
            .is_some_and(|deadline| deadline > chrono::Utc::now().timestamp_millis())
    );
    let _ = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    Ok(())
}

#[test]
fn goal_supervisor_deferred_checkin_observes_stop_pause_and_clear() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_deferred_checkin_observes_stop_pause_and_clear",
        goal_supervisor_deferred_checkin_observes_stop_pause_and_clear_inner(),
    )
}

async fn goal_supervisor_deferred_checkin_observes_stop_pause_and_clear_inner() -> anyhow::Result<()>
{
    for status in [
        Some(codex_state::ThreadGoalStatus::Paused),
        Some(codex_state::ThreadGoalStatus::Complete),
        None,
    ] {
        let (home, mut config) = test_config().await;
        let _ = config.features.enable(Feature::Goals);
        let _ = config.features.enable(Feature::GoalSupervisor);
        let _ = config.features.enable(Feature::MultiAgentV2);
        let _ = config.features.enable(Feature::Sqlite);
        let harness = AgentControlHarness::new_with_config(home, config).await;
        let (thread_id, thread) = harness.start_thread().await;
        thread.ensure_rollout_materialized().await;
        thread.flush_rollout().await?;
        let db = harness.state_db.as_ref().expect("state db");
        let (goal_id, goal) =
            create_active_thread_goal_for_test(db, thread_id, &thread.session, "Stop check-in")
                .await?;
        let before = harness.manager.list_thread_ids().await;
        let fence = thread
            .try_fence_goal_supervisor_for_idle_shutdown()
            .await
            .expect("idle session should allow a shutdown fence");
        crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
            .await?;
        if let Some(status) = status {
            db.thread_goals()
                .update_thread_goal(
                    thread_id,
                    codex_state::GoalUpdate {
                        objective: None,
                        status: Some(status),
                        token_budget: None,
                        expected_goal_id: Some(goal_id),
                    },
                )
                .await?;
        } else {
            db.thread_goals().delete_thread_goal(thread_id).await?;
        }
        drop(fence);
        assert!(
            timeout(Duration::from_millis(500), async {
                loop {
                    if harness
                        .manager
                        .list_thread_ids()
                        .await
                        .iter()
                        .any(|id| !before.contains(id))
                    {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_err(),
            "a deferred check-in must not revive a stopped, paused, or cleared goal"
        );
        let _ = thread.submit(Op::Shutdown {}).await;
    }
    Ok(())
}

#[test]
fn goal_supervisor_deferred_checkin_does_not_revive_shutdown_session() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_deferred_checkin_does_not_revive_shutdown_session",
        goal_supervisor_deferred_checkin_does_not_revive_shutdown_session_inner(),
    )
}

async fn goal_supervisor_deferred_checkin_does_not_revive_shutdown_session_inner()
-> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (thread_id, thread) = harness.start_thread().await;
    thread.ensure_rollout_materialized().await;
    thread.flush_rollout().await?;
    let db = harness.state_db.as_ref().expect("state db");
    let (goal_id, goal) =
        create_active_thread_goal_for_test(db, thread_id, &thread.session, "Do not revive").await?;
    let before = harness.manager.list_thread_ids().await;
    let fence = thread
        .try_fence_goal_supervisor_for_idle_shutdown()
        .await
        .expect("idle session should allow a shutdown fence");
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
        .await?;
    thread.shutdown_and_wait().await?;
    drop(fence);
    assert!(
        timeout(Duration::from_millis(500), async {
            loop {
                if harness
                    .manager
                    .list_thread_ids()
                    .await
                    .iter()
                    .any(|id| !before.contains(id))
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_err(),
        "a deferred check-in must not start on a shut down session"
    );
    Ok(())
}

#[test]
fn goal_supervisor_finish_serializes_with_the_next_start() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_finish_serializes_with_the_next_start",
        goal_supervisor_finish_serializes_with_the_next_start_inner(),
    )
}

async fn goal_supervisor_finish_serializes_with_the_next_start_inner() -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let delayed_response = Duration::from_secs(30);
    let request_log = mount_response_sequence(
        &server,
        vec![
            sse_response(sse(vec![
                ev_response_created("first-supervisor"),
                ev_completed("first-supervisor"),
            ]))
            .set_delay(delayed_response),
            sse_response(sse(vec![
                ev_response_created("replacement-supervisor"),
                ev_completed("replacement-supervisor"),
            ]))
            .set_delay(delayed_response),
            sse_response(sse(vec![
                ev_response_created("post-followup-supervisor"),
                ev_completed("post-followup-supervisor"),
            ]))
            .set_delay(delayed_response),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread.ensure_rollout_materialized().await;
    parent_thread.flush_rollout().await?;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires state db");
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Serialize supervisor retirement and replacement.",
    )
    .await?;
    let parent_only = harness.manager.list_thread_ids().await;
    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let first_helper_thread_id = spawned_thread_id_after(&harness.manager, &parent_only).await;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first supervisor request should start");

    let transition =
        crate::goal_supervisor::hold_supervisor_transition_for_test(&parent_thread.session).await;
    let finish_session = Arc::clone(&parent_thread.session);
    let finish_task = tokio::spawn(async move {
        crate::goal_supervisor::finish_supervisor_helper(&finish_session, first_helper_thread_id)
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !finish_task.is_finished(),
        "supervisor retirement must wait for the lifecycle transition lock"
    );
    drop(transition);
    assert!(
        finish_task.await.expect("finish task should not panic")?,
        "the active supervisor should retire"
    );

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let replacement_thread_id = spawned_thread_id_after(&harness.manager, &parent_only).await;
    assert_ne!(replacement_thread_id, first_helper_thread_id);
    timeout(Duration::from_secs(5), async {
        while request_log.requests().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("replacement supervisor request should start");

    crate::goal_supervisor::record_followup_action(
        &parent_thread.session,
        &InterAgentCommunication::new(
            AgentPath::root()
                .join("goal_supervisor")
                .expect("supervisor path"),
            AgentPath::root(),
            Vec::new(),
            "continue".to_string(),
            /*trigger_turn*/ true,
        ),
    )
    .await;
    assert!(
        crate::goal_supervisor::finish_supervisor_helper_after_followup(
            &parent_thread.session,
            replacement_thread_id,
        )
        .await?,
        "the replacement supervisor should retire after its followup"
    );
    timeout(Duration::from_secs(5), async {
        while request_log.requests().len() < 3 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle recheck should replace a supervisor after its delivered followup");

    let _ = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    Ok(())
}

#[test]
fn goal_supervisor_helper_does_not_consume_multi_agent_v2_thread_limit() {
    run_goal_supervisor_test(
        "goal_supervisor_helper_does_not_consume_multi_agent_v2_thread_limit",
        goal_supervisor_helper_does_not_consume_multi_agent_v2_thread_limit_inner(),
    );
}

async fn goal_supervisor_helper_does_not_consume_multi_agent_v2_thread_limit_inner() {
    let (home, mut config) = test_config().await;
    config
        .features
        .enable(Feature::MultiAgentV2)
        .expect("test config should allow multi-agent v2");
    config
        .features
        .enable(Feature::Goals)
        .expect("test config should allow goals");
    config
        .features
        .enable(Feature::GoalSupervisor)
        .expect("test config should allow goal supervisor");
    config.agent_max_threads = None;
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    assert_eq!(
        (
            config.agent_max_threads,
            config.multi_agent_v2.max_concurrent_threads_per_session,
            config.effective_agent_max_threads(MultiAgentVersion::V2),
        ),
        (None, 2, Some(1))
    );
    let harness = AgentControlHarness::new_with_config(home, config.clone()).await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    let worker_thread_id = ThreadId::new();
    harness
        .control
        .runtime
        .registry
        .reserve_spawn_slot(Some(1))
        .expect("the user-visible worker slot should be available")
        .commit(AgentMetadata {
            agent_id: Some(worker_thread_id),
            ..Default::default()
        });
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread
        .session
        .flush_rollout()
        .await
        .expect("parent rollout should flush");
    let before_thread_ids = harness.manager.list_thread_ids().await;
    let goal = ThreadGoal {
        thread_id: parent_thread_id,
        objective: "Verify supervisor thread accounting.".to_string(),
        status: ThreadGoalStatus::Active,
        token_budget: None,
        tokens_used: 0,
        time_used_seconds: 0,
        created_at: 1,
        updated_at: 1,
    };

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        "goal-supervisor-limit-test",
        &goal,
    )
    .await
    .expect("goal supervisor should bypass the user-visible agent limit");
    let helper_thread_id = spawned_thread_id_after(&harness.manager, &before_thread_ids).await;

    let err = match harness
        .control
        .runtime
        .registry
        .reserve_spawn_slot(config.effective_agent_max_threads(MultiAgentVersion::V2))
    {
        Ok(_) => panic!("the goal supervisor must not free the counted worker slot"),
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);
    assert!(harness.manager.get_thread(helper_thread_id).await.is_ok());

    harness
        .control
        .runtime
        .registry
        .release_spawned_thread(worker_thread_id);
    let _ = harness.control.shutdown_live_agent(helper_thread_id).await;
    let _ = parent_thread.submit(Op::Shutdown {}).await;
}

#[test]
fn goal_supervisor_invalidation_retry_stops_for_paused_or_missing_goal() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_invalidation_retry_stops_for_paused_or_missing_goal",
        goal_supervisor_invalidation_retry_stops_for_paused_or_missing_goal_inner(),
    )
}

async fn goal_supervisor_invalidation_retry_stops_for_paused_or_missing_goal_inner()
-> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let db = harness.state_db.as_ref().expect("sqlite state db");
    let (thread_id, thread) = harness.start_thread().await;
    thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    thread.session.flush_rollout().await?;
    let (goal_id, _) =
        create_active_thread_goal_for_test(db, thread_id, &thread.session, "Pause the goal")
            .await?;
    db.thread_goals()
        .update_thread_goal(
            thread_id,
            codex_state::GoalUpdate {
                objective: None,
                status: Some(codex_state::ThreadGoalStatus::Paused),
                token_budget: None,
                expected_goal_id: Some(goal_id.clone()),
            },
        )
        .await?
        .expect("goal is present");
    crate::goal_supervisor::set_pending_snooze_invalidation_for_test(
        &thread.session,
        goal_id.clone(),
    )
    .await;
    crate::goal_supervisor::schedule_pending_invalidation_retry_for_test(&thread.session).await;
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&thread.session).await;
    assert_eq!(
        None,
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
    );
    db.thread_goals().delete_thread_goal(thread_id).await?;
    crate::goal_supervisor::set_pending_snooze_invalidation_for_test(&thread.session, goal_id)
        .await;
    crate::goal_supervisor::schedule_pending_invalidation_retry_for_test(&thread.session).await;
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&thread.session).await;
    assert_eq!(
        None,
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
    );
    let _ = thread.submit(Op::Shutdown {}).await;
    Ok(())
}

#[test]
fn goal_supervisor_pending_clear_preserves_replacement_goal_snooze() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_pending_clear_preserves_replacement_goal_snooze",
        goal_supervisor_pending_clear_preserves_replacement_goal_snooze_inner(),
    )
}

async fn goal_supervisor_pending_clear_preserves_replacement_goal_snooze_inner()
-> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let db = harness.state_db.as_ref().expect("sqlite state db");
    let (thread_id, thread) = harness.start_thread().await;
    thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    thread.session.flush_rollout().await?;
    let (old_id, _) =
        create_active_thread_goal_for_test(db, thread_id, &thread.session, "Old goal").await?;
    crate::goal_supervisor::set_pending_snooze_invalidation_for_test(&thread.session, old_id).await;
    let (new_id, new_goal) =
        create_active_thread_goal_for_test(db, thread_id, &thread.session, "Replacement goal")
            .await?;
    let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
    db.thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(thread_id, &new_id, Some(deadline))
        .await?;
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &new_id, &new_goal)
        .await?;
    assert_eq!(
        Some(deadline),
        db.thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(thread_id, &new_id)
            .await?
    );
    crate::goal_supervisor::set_unknown_snooze_invalidation_for_test(&thread.session).await;
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &new_id, &new_goal)
        .await?;
    assert_eq!(
        Some(deadline),
        db.thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(thread_id, &new_id)
            .await?,
        "an unknown original goal must not clear the replacement's snooze"
    );
    let _ = thread.submit(Op::Shutdown {}).await;
    Ok(())
}

#[test]
fn goal_supervisor_new_turn_storage_failure_retries_without_resnoozing() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_new_turn_storage_failure_retries_without_resnoozing",
        goal_supervisor_new_turn_storage_failure_retries_without_resnoozing_inner(),
    )
}

async fn goal_supervisor_new_turn_storage_failure_retries_without_resnoozing_inner()
-> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness.state_db.as_ref().expect("sqlite state db");
    let (thread_id, thread) = harness.start_thread().await;
    thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        thread_id,
        &thread.session,
        "Retry the failed deletion.",
    )
    .await?;
    state_db
        .thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(
            thread_id,
            &goal_id,
            Some(chrono::Utc::now().timestamp_millis() + 3_600_000),
        )
        .await?;
    crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
        .await?;
    state_db.close().await;
    crate::goal_supervisor::invalidate_snooze_for_new_user_turn(&thread.session).await;
    let first_wake =
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
            .expect("turn-start storage failure must schedule a retry");
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&thread.session).await;
    let second_wake =
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
            .expect("outer idle storage failure must retain a retry");
    assert_ne!(first_wake, second_wake);
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&thread.session).await;
    assert!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
            .is_some(),
        "a prolonged storage failure must keep retrying"
    );
    assert!(
        crate::goal_supervisor::maybe_start_supervisor_checkin(&thread.session, &goal_id, &goal)
            .await
            .is_err()
    );
    assert!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&thread.session)
            .await
            .is_some(),
        "a failed clear must schedule a retry"
    );
    let _ = thread.submit(Op::Shutdown {}).await;
    Ok(())
}

#[test]
fn goal_supervisor_new_user_turn_clears_snooze() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_new_user_turn_clears_snooze",
        goal_supervisor_new_user_turn_clears_snooze_inner(),
    )
}

async fn goal_supervisor_new_user_turn_clears_snooze_inner() -> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness.state_db.as_ref().expect("sqlite state db");
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Continue after a new turn.",
    )
    .await?;
    state_db
        .thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(
            parent_thread_id,
            goal_id.as_str(),
            Some(chrono::Utc::now().timestamp_millis() + 60_000),
        )
        .await?;
    crate::goal_supervisor::maybe_start_supervisor_checkin(&parent_thread.session, &goal_id, &goal)
        .await?;
    assert!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session
        )
        .await
        .is_some()
    );
    parent_thread
        .start_or_steer_turn(TurnInputRequest::user_input(
            text_input("new user turn")
                .iter()
                .map(ResolvedUserInput::to_user_input)
                .collect(),
        ))
        .await?;
    assert_eq!(
        None,
        state_db
            .thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, &goal_id)
            .await?
    );
    assert_eq!(
        None,
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session
        )
        .await
    );
    let before_idle = harness.manager.list_thread_ids().await;
    parent_thread
        .session
        .abort_all_tasks(TurnAbortReason::Interrupted)
        .await;
    crate::goal_supervisor::maybe_start_supervisor_checkin(&parent_thread.session, &goal_id, &goal)
        .await?;
    let child_id = spawned_thread_id_after(&harness.manager, &before_idle).await;
    let child = harness.manager.get_thread(child_id).await?;
    assert_matches!(
        child.config_snapshot().await.session_source,
        SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            agent_role: Some(agent_role), ..
        }) if agent_role == crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME
    );
    let _ = parent_thread.submit(Op::Shutdown {}).await;
    Ok(())
}

#[test]
fn goal_supervisor_goal_resume_clears_snooze_and_spawns_helper() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_goal_resume_clears_snooze_and_spawns_helper",
        goal_supervisor_goal_resume_clears_snooze_and_spawns_helper_inner(),
    )
}

async fn goal_supervisor_goal_resume_clears_snooze_and_spawns_helper_inner() -> anyhow::Result<()> {
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("sqlite state db should be available");
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Resume the paused goal now.",
    )
    .await?;
    state_db
        .thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(
            parent_thread_id,
            goal_id.as_str(),
            Some(chrono::Utc::now().timestamp_millis() + 60_000),
        )
        .await?;

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let before_resume_thread_ids = harness.manager.list_thread_ids().await;
    assert_eq!(
        vec![parent_thread_id],
        before_resume_thread_ids,
        "plain idle continuation should honor the supervisor snooze"
    );

    parent_thread
        .maybe_start_goal_supervisor_checkin_after_goal_resume(goal_id.as_str(), &goal)
        .await?;

    let child_thread_id =
        spawned_thread_id_after(&harness.manager, &before_resume_thread_ids).await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("supervisor helper thread should be registered");
    let child_config = child_thread.config_snapshot().await;
    assert_matches!(
        child_config.session_source,
        SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            agent_role: Some(agent_role),
            ..
        }) if agent_role == crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME
    );
    assert_eq!(
        None,
        state_db
            .thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, goal_id.as_str())
            .await?,
        "manual goal resume should clear the persisted supervisor snooze"
    );
    let _ = parent_thread.submit(Op::Shutdown {}).await;
    Ok(())
}

#[test]
fn goal_supervisor_snooze_persists_wakes_and_invalidates_stale_generation() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_snooze_persists_wakes_and_invalidates_stale_generation",
        goal_supervisor_snooze_persists_wakes_and_invalidates_stale_generation_inner(),
    )
}

async fn goal_supervisor_snooze_persists_wakes_and_invalidates_stale_generation_inner()
-> anyhow::Result<()> {
    let server = start_mock_server().await;
    let delayed_response = Duration::from_secs(30);
    let request_log = mount_response_sequence(
        &server,
        (0..3)
            .map(|index| {
                let response_id = format!("goal-supervisor-snooze-{index}");
                sse_response(sse(vec![
                    ev_response_created(&response_id),
                    ev_completed(&response_id),
                ]))
                .set_delay(delayed_response)
            })
            .collect(),
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Sqlite);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires a state db");
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Resume the scheduled goal after each snooze.",
    )
    .await?;
    let before_thread_ids = harness.manager.list_thread_ids().await;

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let first_helper_id = spawned_thread_id_after(&harness.manager, &before_thread_ids).await;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first supervisor request should start");
    assert_eq!(
        harness
            .control
            .snooze_goal_supervisor_helper(
                first_helper_id,
                /*delay_seconds*/ 60,
                Some("external work is not ready"),
            )
            .await,
        Some(60)
    );

    let snoozed_until_ms = state_db
        .thread_goals()
        .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, goal_id.as_str())
        .await?
        .expect("snooze deadline should be persisted");
    assert!(snoozed_until_ms > chrono::Utc::now().timestamp_millis());
    let first_generation = crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
        &parent_thread.session,
    )
    .await
    .expect("snooze should schedule a wakeup");

    state_db
        .thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(
            parent_thread_id,
            goal_id.as_str(),
            /*snoozed_until_ms*/ None,
        )
        .await?;
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&parent_thread.session).await;
    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("scheduled wakeup should start exactly one replacement helper");
    let second_helper_id = spawned_thread_id_after(&harness.manager, &[parent_thread_id]).await;
    assert_ne!(second_helper_id, first_helper_id);
    assert_eq!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session,
        )
        .await,
        None
    );

    assert_eq!(
        harness
            .control
            .snooze_goal_supervisor_helper(
                second_helper_id,
                /*delay_seconds*/ 60,
                Some("still waiting for external work"),
            )
            .await,
        Some(60)
    );
    let stale_generation = crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
        &parent_thread.session,
    )
    .await
    .expect("second snooze should schedule a wakeup");
    assert_ne!(stale_generation, first_generation);
    let before_manual_resume = harness.manager.list_thread_ids().await;
    parent_thread
        .maybe_start_goal_supervisor_checkin_after_goal_resume(goal_id.as_str(), &goal)
        .await?;
    let third_helper_id = spawned_thread_id_after(&harness.manager, &before_manual_resume).await;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().len() < 3 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("manual resume should start one replacement helper");
    assert_ne!(third_helper_id, second_helper_id);
    assert_eq!(
        state_db
            .thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, goal_id.as_str())
            .await?,
        None
    );
    assert_eq!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session,
        )
        .await,
        None
    );

    let generation_after_resume =
        crate::goal_supervisor::supervisor_wakeup_generation_for_test(&parent_thread.session);
    assert_ne!(generation_after_resume, stale_generation);
    crate::goal_supervisor::fire_supervisor_wakeup_generation_for_test(
        &parent_thread.session,
        stale_generation,
    )
    .await;
    assert_eq!(
        crate::goal_supervisor::supervisor_wakeup_generation_for_test(&parent_thread.session),
        generation_after_resume,
        "an invalidated wakeup must not advance the current generation"
    );
    assert_eq!(request_log.requests().len(), 3);

    let third_helper = harness
        .manager
        .get_thread(third_helper_id)
        .await
        .expect("manual resume helper should remain loaded");
    let continuity =
        goal_supervisor_continuity_from_history(&third_helper.session.clone_history().await);
    assert_eq!(continuity["previous_supervisor_action"]["kind"], "snooze");
    assert_eq!(
        continuity["goal_timing"]["snooze_count_since_goal_created"],
        2
    );

    let _ = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    Ok(())
}

#[test]
fn goal_supervisor_execution_settings_change_restarts_running_helper() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_execution_settings_change_restarts_running_helper",
        goal_supervisor_execution_settings_change_restarts_running_helper_inner(),
    )
}

async fn goal_supervisor_execution_settings_change_restarts_running_helper_inner()
-> anyhow::Result<()> {
    let server = start_mock_server().await;
    let delayed_response = Duration::from_secs(30);
    let request_log = mount_response_sequence(
        &server,
        vec![
            sse_response(sse(vec![
                ev_response_created("resp-before-settings-change"),
                ev_completed("resp-before-settings-change"),
            ]))
            .set_delay(delayed_response),
            sse_response(sse(vec![
                ev_response_created("resp-after-settings-change"),
                ev_completed("resp-after-settings-change"),
            ]))
            .set_delay(delayed_response),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::FastMode);
    // Retired bundled models fall back to metadata with no service tiers. This test
    // requires both selected models to advertise priority routing explicitly.
    config.model = Some("gpt-5.2".to_string());
    config.model_catalog = Some(codex_protocol::openai_models::ModelsResponse {
        models: ["gpt-5.2", "gpt-5.4"]
            .into_iter()
            .map(|slug| {
                let mut model = codex_models_manager::model_info::model_info_from_slug(slug);
                model.service_tiers = vec![codex_protocol::openai_models::ModelServiceTier {
                    id: ServiceTier::Fast.request_value().to_string(),
                    name: "Fast".to_string(),
                    description: "Test priority routing".to_string(),
                }];
                model
            })
            .collect(),
    });
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    // The shared harness constructor intentionally uses the bundled catalog. Install
    // this test's explicit catalog in the manager that resolves every helper model.
    let state_db = init_state_db(&config).await;
    let auth_manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy"));
    crate::thread_manager::set_thread_manager_test_mode_for_tests(true);
    let manager = ThreadManager::new(
        &config,
        crate::build_startup_models(
            &config,
            auth_manager,
            uuid::Uuid::new_v4().to_string(),
            Arc::new(ModelCatalogSettings::disk(config.codex_home.to_path_buf())),
        ),
        crate::CodexAppsToolsCache::default(),
        SessionSource::Exec,
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        empty_extension_registry(),
        Arc::new(crate::test_support::EmptyUserInstructionsProvider),
        /*analytics_events_client*/ None,
        crate::thread_manager::passthrough_image_store(),
        crate::thread_manager::thread_store_from_config(&config, state_db.clone()),
        crate::thread_manager::local_agent_graph_store_from_state_db(state_db.as_ref()),
        /*attestation_provider*/ None,
        /*external_time_provider*/ None,
    );
    let control = manager.agent_control();
    let harness = AgentControlHarness {
        _home: home,
        config,
        state_db,
        manager,
        control,
    };
    let state_db = harness
        .state_db
        .as_ref()
        .expect("goal supervisor test requires a state db");
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Restart the supervisor when execution settings change.",
    )
    .await?;
    let before_thread_ids = harness.manager.list_thread_ids().await;

    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let first_helper_thread_id =
        spawned_thread_id_after(&harness.manager, &before_thread_ids).await;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first supervisor request should start");

    let original_model = parent_thread.session.thread_config_snapshot().await.model;
    let next_model = if original_model == "gpt-5.4" {
        "gpt-5.2"
    } else {
        "gpt-5.4"
    };
    let settings_changed_at = Instant::now();
    parent_thread
        .submit(Op::ThreadSettings {
            thread_settings: ThreadSettingsOverrides {
                model: Some(next_model.to_string()),
                effort: Some(Some(ReasoningEffort::High)),
                service_tier: Some(Some(ServiceTier::Fast.request_value().to_string())),
                ..Default::default()
            },
            reply: None,
        })
        .await?;
    timeout(Duration::from_secs(5), async {
        while !harness
            .manager
            .captured_ops()
            .into_iter()
            .any(|(thread_id, op)| {
                thread_id == first_helper_thread_id && matches!(op, Op::Shutdown)
            })
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("settings update should stop the running supervisor helper");
    timeout(Duration::from_secs(5), async {
        while request_log.requests().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("replacement supervisor should start before the old response finishes");
    assert!(settings_changed_at.elapsed() < delayed_response);

    let requests = request_log.requests();
    assert_eq!(requests.len(), 2);
    let replacement_body = requests[1].body_json();
    assert_eq!(replacement_body["model"].as_str(), Some(next_model));
    assert_eq!(
        replacement_body["reasoning"]["effort"].as_str(),
        Some("high")
    );
    assert_eq!(
        replacement_body["service_tier"].as_str(),
        Some(ServiceTier::Fast.request_value())
    );

    let _ = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    Ok(())
}

#[test]
fn tree_shutdown_cancels_goal_supervisor_without_failure_retry() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "tree_shutdown_cancels_goal_supervisor_without_failure_retry",
        tree_shutdown_cancels_goal_supervisor_without_failure_retry_inner(),
    )
}

async fn tree_shutdown_cancels_goal_supervisor_without_failure_retry_inner() -> anyhow::Result<()> {
    let server = start_mock_server().await;
    let request_log = mount_response_sequence(
        &server,
        vec![
            sse_response(sse(vec![
                ev_response_created("supervisor-shutdown"),
                ev_completed("supervisor-shutdown"),
            ]))
            .set_delay(Duration::from_secs(30)),
        ],
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness.state_db.as_ref().expect("goal state db");
    let (parent_id, parent) = harness.start_thread().await;
    let (other_id, other) = harness.start_thread().await;
    parent
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_id,
        &parent.session,
        "Continue after an intentional shutdown.",
    )
    .await?;
    let before = harness.manager.list_thread_ids().await;
    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    let helper_id = spawned_thread_id_after(&harness.manager, &before).await;
    let helper = harness.manager.get_thread(helper_id).await?;
    timeout(Duration::from_secs(5), async {
        while request_log.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let shutdown = harness
        .manager
        .request_agent_tree_shutdown(parent_id)
        .await?;
    timeout(Duration::from_secs(5), shutdown.wait()).await??;
    assert!(helper.wait_until_terminated().now_or_never().is_some());
    assert!(parent.wait_until_terminated().now_or_never().is_some());
    assert!(other.wait_until_terminated().now_or_never().is_none());
    assert_eq!(
        crate::goal_supervisor::supervisor_failure_count_for_test(&parent.session).await,
        0
    );
    assert_eq!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(&parent.session)
            .await,
        None
    );
    assert_eq!(
        state_db
            .thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(parent_id, &goal_id)
            .await?,
        None
    );
    assert_eq!(request_log.requests().len(), 1);
    timeout(
        Duration::from_secs(5),
        harness
            .manager
            .request_agent_tree_shutdown(other_id)
            .await?
            .wait(),
    )
    .await??;
    Ok(())
}

#[test]
fn rejected_supervisor_model_waits_for_manual_resume() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "rejected_supervisor_model_waits_for_manual_resume",
        failed_goal_supervisor_waits_for_one_persisted_retry_inner(
            SupervisorFailurePhase::RejectedModel,
        ),
    )
}

#[test]
fn failed_goal_supervisor_waits_for_one_persisted_retry() -> anyhow::Result<()> {
    for phase in [
        SupervisorFailurePhase::Startup,
        SupervisorFailurePhase::Running,
    ] {
        run_goal_supervisor_test(
            "failed_goal_supervisor_waits_for_one_persisted_retry",
            failed_goal_supervisor_waits_for_one_persisted_retry_inner(phase),
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
// Startup failures must persist the same retry state as failures after a helper starts.
enum SupervisorFailurePhase {
    Startup,
    Running,
    RejectedModel,
}

async fn failed_goal_supervisor_waits_for_one_persisted_retry_inner(
    phase: SupervisorFailurePhase,
) -> anyhow::Result<()> {
    let (initial_requests, retry_requests, expected_failure) = match phase {
        SupervisorFailurePhase::Startup => {
            (0, 1, "agent path `/root/goal_supervisor` already exists")
        }
        SupervisorFailurePhase::Running | SupervisorFailurePhase::RejectedModel => {
            (1, 2, "saved model unavailable")
        }
    };
    let server = start_mock_server().await;
    let request_log = mount_sse_sequence(
        &server,
        (0..retry_requests)
            .map(|index| {
                sse_failed(
                    &format!("supervisor-failure-{index}"),
                    if matches!(phase, SupervisorFailurePhase::RejectedModel) {
                        "model_not_found"
                    } else {
                        "server_error"
                    },
                    "saved model unavailable",
                )
            })
            .collect(),
    )
    .await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_provider.request_max_retries = Some(0);
    config.model_provider.stream_max_retries = Some(0);
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("sqlite state db should be available");
    let (parent_thread_id, parent_thread) = harness.start_thread().await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Keep retrying after transient supervisor failures.",
    )
    .await?;
    let before_segments = supervisor_test_segment_files(harness.config.codex_home.as_path())?;

    // Reserve in the parent's registry; the harness control owns a separate agent tree.
    let parent_control = parent_thread
        .session
        .services
        .local_agent_runtime
        .control(parent_thread.session.session_id());
    let blocking_agent_id = match phase {
        SupervisorFailurePhase::Startup => {
            let agent_id = ThreadId::new();
            parent_control
                .runtime
                .registry
                .reserve_spawn_slot(/*max_threads*/ None)
                .expect("blocking agent should reserve a slot")
                .commit(AgentMetadata {
                    agent_id: Some(agent_id),
                    parent_thread_id: Some(parent_thread_id),
                    depth: Some(1),
                    agent_path: Some(
                        AgentPath::root()
                            .join("goal_supervisor")
                            .expect("supervisor path"),
                    ),
                    agent_nickname: None,
                    agent_role: Some("worker".to_string()),
                    last_task_message: None,
                });
            Some(agent_id)
        }
        SupervisorFailurePhase::Running | SupervisorFailurePhase::RejectedModel => None,
    };
    let start_result = crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await;
    match phase {
        SupervisorFailurePhase::Startup => assert!(
            start_result
                .expect_err("occupied path should prevent supervisor startup")
                .to_string()
                .contains(expected_failure)
        ),
        SupervisorFailurePhase::Running | SupervisorFailurePhase::RejectedModel => start_result?,
    }
    if let Some(agent_id) = blocking_agent_id {
        parent_control
            .runtime
            .registry
            .release_spawned_thread(agent_id);
    }

    let first_deadline_ms = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(deadline_ms) = state_db
                .thread_goals()
                .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, goal_id.as_str())
                .await?
                && deadline_ms > chrono::Utc::now().timestamp_millis()
                && harness.manager.list_thread_ids().await == vec![parent_thread_id]
            {
                break Ok::<_, anyhow::Error>(deadline_ms);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    assert_eq!(request_log.requests().len(), initial_requests);
    if matches!(phase, SupervisorFailurePhase::RejectedModel) {
        assert_eq!(first_deadline_ms, i64::MAX);
        for _ in 0..3 {
            crate::goal_supervisor::maybe_start_supervisor_checkin(
                &parent_thread.session,
                &goal_id,
                &goal,
            )
            .await?;
        }
        assert_eq!(request_log.requests().len(), 1);
        assert_eq!(
            crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
                &parent_thread.session,
            )
            .await,
            None
        );
        assert_eq!(
            state_db
                .thread_goals()
                .get_thread_goal(parent_thread_id)
                .await?
                .unwrap()
                .status,
            codex_state::ThreadGoalStatus::Active
        );
        parent_thread
            .maybe_start_goal_supervisor_checkin_after_goal_resume(&goal_id, &goal)
            .await?;
        timeout(Duration::from_secs(5), async {
            loop {
                if request_log.requests().len() == 2
                    && harness.manager.list_thread_ids().await == vec![parent_thread_id]
                    && state_db
                        .thread_goals()
                        .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, &goal_id)
                        .await
                        .unwrap()
                        == Some(i64::MAX)
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        let mail = state_db
            .thread_queue()
            .pending_native_mail(parent_thread_id)
            .await?;
        assert_eq!(
            mail.len(),
            1,
            "two failed helpers should leave one unread error"
        );
        assert!(mail[0].2.contains(expected_failure));
        return Ok(());
    }
    assert_eq!(
        crate::goal_supervisor::supervisor_failure_count_for_test(&parent_thread.session).await,
        1
    );
    assert!(
        first_deadline_ms - chrono::Utc::now().timestamp_millis() <= 60_000,
        "first failure retry should use the one-minute backoff tier"
    );
    let persisted_goal = state_db
        .thread_goals()
        .get_thread_goal(parent_thread_id)
        .await?
        .expect("active goal should remain persisted");
    assert_eq!(
        persisted_goal.status,
        codex_state::ThreadGoalStatus::Active,
        "supervisor failure must not pause, block, or complete the goal"
    );
    let warning = timeout(Duration::from_secs(5), async {
        loop {
            let event = parent_thread
                .next_event()
                .await
                .expect("parent event channel should stay open");
            if let EventMsg::Warning(warning) = event.msg
                && warning.message.contains("Goal supervisor check-in failed")
            {
                break warning.message;
            }
        }
    })
    .await
    .expect("failed supervisor should warn the user");
    assert!(warning.contains(expected_failure));
    assert!(warning.contains("Retrying in"));

    let scheduled_generation =
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session,
        )
        .await
        .expect("failure should schedule one retry wakeup");
    for _ in 0..3 {
        crate::goal_supervisor::maybe_start_supervisor_checkin(
            &parent_thread.session,
            goal_id.as_str(),
            &goal,
        )
        .await?;
    }
    assert_eq!(
        request_log.requests().len(),
        initial_requests,
        "idle signals before the deadline must not replace the failed helper"
    );
    assert_eq!(
        crate::goal_supervisor::scheduled_supervisor_wakeup_generation_for_test(
            &parent_thread.session,
        )
        .await,
        Some(scheduled_generation),
        "idle signals for the same deadline must reuse the existing sleeping timer"
    );

    state_db
        .thread_goals()
        .set_thread_goal_supervisor_snoozed_until_ms(
            parent_thread_id,
            goal_id.as_str(),
            /*snoozed_until_ms*/ None,
        )
        .await?;
    crate::goal_supervisor::fire_scheduled_supervisor_wakeup_for_test(&parent_thread.session).await;
    for _ in 0..3 {
        crate::goal_supervisor::maybe_start_supervisor_checkin(
            &parent_thread.session,
            goal_id.as_str(),
            &goal,
        )
        .await?;
    }
    timeout(Duration::from_secs(5), async {
        loop {
            if request_log.requests().len() == retry_requests
                && harness.manager.list_thread_ids().await == vec![parent_thread_id]
                // Removing the helper precedes the parent's persisted retry update.
                && crate::goal_supervisor::supervisor_failure_count_for_test(&parent_thread.session).await == 2
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("second failed supervisor should finish");
    let requests_after_retry = request_log.requests();
    assert_eq!(
        requests_after_retry.len(),
        retry_requests,
        "one failure retry should run after the in-memory deadline; loaded threads: {:?}; captured ops: {:?}",
        harness.manager.list_thread_ids().await,
        harness.manager.captured_ops(),
    );
    assert_eq!(
        request_log.requests().len(),
        retry_requests,
        "duplicate idle signals must still produce exactly one retry"
    );
    assert_eq!(
        crate::goal_supervisor::supervisor_failure_count_for_test(&parent_thread.session).await,
        2,
        "the second implicit failure should advance the backoff tier"
    );
    assert_eq!(
        supervisor_test_segment_files(harness.config.codex_home.as_path())?,
        before_segments,
        "failed ephemeral supervisor attempts must not retain parent snapshots or installation temporaries"
    );
    Ok(())
}

#[test]
#[serial(fork_env)]
fn goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot",
        goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot_inner(
            ThreadHistoryMode::Legacy,
            false,
        ),
    )
}

#[test]
#[serial(fork_env)]
fn paginated_goal_supervisor_helper_preserves_parent_request_prefix() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "paginated_goal_supervisor_helper_preserves_parent_request_prefix",
        goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot_inner(
            ThreadHistoryMode::Paginated,
            false,
        ),
    )
}

#[test]
#[serial(fork_env)]
fn repeated_ephemeral_supervisors_do_not_publish_parent_snapshots() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "repeated_ephemeral_supervisors_do_not_publish_parent_snapshots",
        goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot_inner(
            ThreadHistoryMode::Paginated,
            true,
        ),
    )
}

fn supervisor_test_segment_files(
    home: &std::path::Path,
) -> anyhow::Result<Vec<std::path::PathBuf>> {
    let mut files = Vec::new();
    for root in [
        home.join(codex_rollout::SESSIONS_SUBDIR)
            .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR),
        home.join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR),
    ] {
        if !root.exists() {
            continue;
        }
        for entry in walkdir::WalkDir::new(root) {
            let entry = entry?;
            if entry.file_type().is_file() {
                files.push(entry.into_path());
            }
        }
    }
    files.sort();
    Ok(files)
}

#[test]
#[serial(fork_env)]
fn paginated_goal_supervisor_follows_up_after_corrupt_ordinary_record() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "paginated_goal_supervisor_follows_up_after_corrupt_ordinary_record",
        paginated_goal_supervisor_follows_up_after_corrupt_ordinary_record_inner(false),
    )
}

#[test]
#[serial(fork_env)]
fn paginated_goal_supervisor_follows_up_after_corrupt_rotated_ancestor() -> anyhow::Result<()> {
    run_goal_supervisor_test(
        "paginated_goal_supervisor_follows_up_after_corrupt_rotated_ancestor",
        paginated_goal_supervisor_follows_up_after_corrupt_ordinary_record_inner(true),
    )
}

async fn paginated_goal_supervisor_follows_up_after_corrupt_ordinary_record_inner(
    rotate_ancestor: bool,
) -> anyhow::Result<()> {
    const AGENTS_MARKER: &str = "corrupt-history-supervisor-parent-agents-marker";
    const FOLLOWUP_MARKER: &str = "Continue the goal after loading the damaged parent history.";
    let (parent_completion_tx, parent_completion_rx) = tokio::sync::oneshot::channel();
    let (server, _) = start_streaming_sse_server(vec![
        vec![StreamingSseChunk {
            gate: None,
            body: sse(vec![
                ev_response_created("corrupt-history-parent"),
                ev_completed("corrupt-history-parent"),
            ]),
        }],
        vec![StreamingSseChunk {
            gate: None,
            body: sse(vec![
                ev_response_created("corrupt-history-supervisor"),
                ev_function_call_with_namespace(
                    "corrupt-history-followup",
                    "supervisor",
                    "followup_parent",
                    &serde_json::json!({"message": FOLLOWUP_MARKER}).to_string(),
                ),
                ev_completed("corrupt-history-supervisor"),
            ]),
        }],
        vec![StreamingSseChunk {
            gate: Some(parent_completion_rx),
            body: sse(vec![
                ev_response_created("corrupt-history-parent-followup"),
                ev_completed("corrupt-history-parent-followup"),
            ]),
        }],
    ])
    .await;
    let (home, mut config) = test_config().await;
    for feature in [
        Feature::AgentPromptInjection,
        Feature::MultiAgentV2,
        Feature::Goals,
        Feature::GoalSupervisor,
        Feature::Sqlite,
    ] {
        let _ = config.features.enable(feature);
    }
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_provider.request_max_retries = Some(0);
    config.model_provider.stream_max_retries = Some(0);
    let workspace = home.path().join("workspace");
    std::fs::create_dir_all(&workspace)?;
    std::fs::write(workspace.join("AGENTS.md"), AGENTS_MARKER)?;
    config.cwd = workspace.try_into().expect("absolute test workspace");
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let state_db = harness
        .state_db
        .as_ref()
        .expect("isolated CODEX_HOME state db");
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start paginated parent with the workspace environment");
    let parent_thread_id = parent.thread_id;
    let parent_thread = parent.thread;
    parent_thread
        .start_or_steer_turn(TurnInputRequest::user_input(
            text_input("parent seed")
                .iter()
                .map(ResolvedUserInput::to_user_input)
                .collect(),
        ))
        .await?;
    wait_for_turn_complete(parent_thread.as_ref()).await;
    parent_thread.ensure_rollout_materialized().await;
    parent_thread.flush_rollout().await?;
    let source_path = parent_thread
        .session
        .current_rollout_path()
        .await?
        .expect("materialized paginated parent");
    let seed_source = std::fs::read_to_string(source_path.as_path())?;
    let mut seed_lines = seed_source.lines();
    assert!(matches!(
        codex_rollout::parse_rollout_line(seed_lines.next().expect("seed metadata"))?.item,
        RolloutItem::SessionMeta(_)
    ));
    assert!(!matches!(
        codex_rollout::parse_rollout_line(seed_lines.next().expect("first local seed record"))?
            .item,
        RolloutItem::SessionMeta(_)
    ));
    // Keep every committed offset intact. Reserve space at the old EOF before
    // writing the next ordinary event or freezing a history_base.
    let last = codex_rollout::parse_rollout_line(seed_source.lines().last().expect("seed tail"))?;
    let damaged_ordinal = last.ordinal.expect("explicit seed ordinal") + 1;
    let interrupted_record = format!(
        "{{\"timestamp\":\"2026-09-21T00:00:00Z\",\"ordinal\":{damaged_ordinal},\"type\":\"event_msg\",\"payload\":{{\"type\":\"agent_message\",\"message\":\"interrupted\n"
    );
    let placeholder = format!("{}\n", " ".repeat(interrupted_record.len() - 1));
    {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(source_path.as_path())?;
        file.write_all(placeholder.as_bytes())?;
    }
    let token_count = TokenCountEvent {
        info: parent_thread.session.token_usage_info().await,
        rate_limits: None,
    };
    parent_thread
        .session
        .persist_rollout_items(&[RolloutItem::EventMsg(EventMsg::TokenCount(token_count))])
        .await;
    parent_thread.flush_rollout().await?;

    // The current checkpoint is valid. Only an obsolete ordinary record is interrupted, so
    // interactive resume can load the checkpoint while the supervisor's FullHistory fork must
    // tolerate the same damage when it reads the complete parent history.
    let thread_settings = parent_thread.session.thread_settings_snapshot().await;
    let history = parent_thread.session.clone_history().await;
    let (_, window_number, window_id) = parent_thread.session.current_window().await;
    assert_eq!(
        window_number, 0,
        "the seed fixture has no previous compaction windows"
    );
    let info = parent_thread.session.token_usage_info().await;
    let reference_context = parent_thread.session.reference_context_item().await;
    let previous_turn_settings = SegmentPreviousTurnSettings {
        model: thread_settings.model.clone(),
        comp_hash: None,
        cyber_access_program: None,
        realtime_active: None,
    };
    let checkpoint = {
        CertifiedSegmentStateCheckpoint::new(
            CompactedItem {
                message: String::new(),
                replacement_history: Some(history.annotated_items().to_vec()),
                retained_context: Some(history.retained_context().clone()),
                retained_context_replay: None,
                guardian_history: history.guardian_history_checkpoint(),
                resume_metadata: None,
                mcp_resource_origins: None,
                compaction_response_id: None,
                latest_token_usage_record: None,
                window_number: Some(window_number),
                first_window_id: Some(window_id.clone()),
                previous_window_id: None,
                window_id: Some(window_id),
                segment_state_checkpoint: None,
            },
            Some(previous_turn_settings),
            None,
            reference_context,
            ThreadSettingsAppliedEvent {
                thread_id: Some(parent_thread_id),
                thread_settings,
            },
            TokenCountEvent {
                info,
                rate_limits: None,
            },
        )?
    };
    let damaged_path = if rotate_ancestor {
        parent_thread
            .session
            .services
            .live_thread
            .as_ref()
            .expect("paginated parent writer")
            .freeze_local_segment(FreezeRolloutSegmentParams::rotate_checkpoint(checkpoint))
            .await?
            .expect("rotated parent segment")
            .reference
            .rollout_path
    } else {
        parent_thread
            .session
            .persist_rollout_items(checkpoint.items())
            .await;
        source_path.as_path().to_path_buf()
    };
    parent_thread.flush_rollout().await?;
    let source = std::fs::read_to_string(&damaged_path)?;
    let valid_lines = source
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(codex_rollout::parse_rollout_line)
        .collect::<Result<Vec<_>, _>>()?;
    let valid_ordinals = valid_lines
        .iter()
        .map(|line| line.ordinal)
        .collect::<Vec<_>>();
    assert!(valid_ordinals.iter().all(Option::is_some));
    let active_path = parent_thread
        .session
        .current_rollout_path()
        .await?
        .expect("active rollout before damage");
    let active_source = std::fs::read_to_string(active_path.as_path())?;
    let head = codex_rollout::parse_rollout_line(active_source.lines().next().expect("metadata"))?;
    let RolloutItem::SessionMeta(meta) = head.item else {
        panic!("active rollout must start with session metadata");
    };
    let history_base_before = meta.meta.history_base;
    assert_eq!(history_base_before.is_some(), rotate_ancestor);
    assert!(source.starts_with(&seed_source));
    let start = seed_source.len();
    let end = start + placeholder.len();
    assert_eq!(&source[start..end], placeholder);
    let successor = codex_rollout::parse_rollout_line(
        source[end..].lines().next().expect("ordinary successor"),
    )?;
    assert_eq!(successor.ordinal, Some(damaged_ordinal));
    assert!(matches!(successor.item, RolloutItem::EventMsg { .. }));
    let mut damaged_source = source.clone();
    damaged_source.replace_range(start..end, &interrupted_record);
    assert_eq!(damaged_source.len(), source.len());
    std::fs::write(&damaged_path, &damaged_source)?;
    assert_eq!(
        damaged_source
            .lines()
            .filter(|line| codex_rollout::parse_rollout_line(line).is_ok())
            .collect::<Vec<_>>(),
        source
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect::<Vec<_>>(),
        "every complete source record must retain its exact bytes"
    );
    assert_eq!(
        damaged_source
            .lines()
            .filter_map(|line| codex_rollout::parse_rollout_line(line).ok())
            .map(|line| line.ordinal)
            .collect::<Vec<_>>(),
        valid_ordinals,
        "interruption must not delete, renumber, or rewrite any complete source record"
    );
    let persisted_parent = state_db
        .get_thread(parent_thread_id)
        .await?
        .expect("the materialized parent must already have thread metadata");
    assert_eq!(persisted_parent.history_mode, ThreadHistoryMode::Paginated);
    assert_eq!(persisted_parent.rollout_path, active_path.as_path());
    let state_goal = state_db
        .thread_goals()
        .replace_thread_goal(
            parent_thread_id,
            "Continue after an interrupted ordinary rollout record.",
            codex_state::ThreadGoalStatus::Active,
            None,
        )
        .await?;
    let goal_id = state_goal.goal_id.clone();
    let goal = crate::goal_supervisor::protocol_goal_from_state(state_goal);
    let parent_after_goal = state_db
        .get_thread(parent_thread_id)
        .await?
        .expect("goal setup must preserve the materialized parent");
    assert_eq!(
        parent_after_goal.history_mode,
        persisted_parent.history_mode
    );
    assert_eq!(
        parent_after_goal.rollout_path,
        persisted_parent.rollout_path
    );
    crate::goal_supervisor::maybe_start_supervisor_checkin(
        &parent_thread.session,
        goal_id.as_str(),
        &goal,
    )
    .await?;
    timeout(Duration::from_secs(5), server.wait_for_request_count(3))
        .await
        .expect("the real supervisor followup should start a parent request");

    let requests = server.requests().await;
    assert_eq!(
        requests.len(),
        3,
        "the real followup tool must start a parent turn"
    );
    let parent_body: serde_json::Value = serde_json::from_slice(&requests[0])?;
    let supervisor_body: serde_json::Value = serde_json::from_slice(&requests[1])?;
    let followup_body: serde_json::Value = serde_json::from_slice(&requests[2])?;
    let parent_input = parent_body["input"].as_array().expect("seed parent input");
    let supervisor_input = supervisor_body["input"]
        .as_array()
        .expect("supervisor input");
    assert!(
        parent_input
            .iter()
            .any(|item| item.to_string().contains(AGENTS_MARKER))
    );
    assert_eq!(supervisor_body["instructions"], parent_body["instructions"]);
    assert!(
        supervisor_input.starts_with(parent_input),
        "FullHistory must retain the exact parent instruction prefix and AGENTS.md order"
    );
    assert!(
        followup_body["input"].to_string().contains(FOLLOWUP_MARKER),
        "supervisor.followup_parent must deliver its message into the parent's actual request"
    );
    assert_eq!(
        crate::goal_supervisor::supervisor_failure_count_for_test(&parent_thread.session).await,
        0,
        "ordinary rollout damage must not start failure backoff"
    );
    assert_eq!(
        state_db
            .thread_goals()
            .get_thread_goal_supervisor_snoozed_until_ms(parent_thread_id, goal_id.as_str())
            .await?,
        None,
        "successful followup must not leave a persisted failure retry"
    );
    // This harness has no goal extension. Check delivery and retry state before updating the
    // fixture's goal directly, then release the parent's response. The response barrier prevents
    // helper retirement from launching an unmocked replacement check while assertions run.
    let completed_goal = state_db
        .thread_goals()
        .update_thread_goal(
            parent_thread_id,
            codex_state::GoalUpdate {
                objective: None,
                status: Some(codex_state::ThreadGoalStatus::Complete),
                token_budget: None,
                expected_goal_id: Some(goal_id.clone()),
            },
        )
        .await?
        .expect("fixture goal should complete after verified delivery");
    assert_eq!(completed_goal.goal_id, goal_id);
    assert_eq!(
        completed_goal.status,
        codex_state::ThreadGoalStatus::Complete
    );
    parent_completion_tx
        .send(())
        .expect("parent response should still be waiting at its completion barrier");
    wait_for_turn_complete(parent_thread.as_ref()).await;
    assert_eq!(server.requests().await.len(), 3);
    parent_thread.flush_rollout().await?;
    let source_after_followup = std::fs::read(&damaged_path)?;
    assert!(
        source_after_followup.starts_with(damaged_source.as_bytes()),
        "tolerant loading must preserve both interrupted bytes and every complete source record"
    );
    if rotate_ancestor {
        assert_eq!(source_after_followup, damaged_source.as_bytes());
    }
    let active_path = parent_thread
        .session
        .current_rollout_path()
        .await?
        .expect("active rollout after followup");
    let active_source = std::fs::read_to_string(active_path.as_path())?;
    let head = codex_rollout::parse_rollout_line(active_source.lines().next().expect("metadata"))?;
    let RolloutItem::SessionMeta(meta) = head.item else {
        panic!("active rollout must retain session metadata");
    };
    assert_eq!(
        meta.meta.history_base, history_base_before,
        "followup must preserve the exact native predecessor identity, ordinal, and byte boundary"
    );
    let _ = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    server.shutdown().await;
    Ok(())
}

async fn goal_supervisor_helper_request_uses_parent_cache_key_and_mcp_snapshot_inner(
    history_mode: ThreadHistoryMode,
    repeat_helper: bool,
) -> anyhow::Result<()> {
    const MATERIALIZE_EPHEMERAL_ROLLOUTS: &str = "CODEX_MATERIALIZE_EPHEMERAL_ROLLOUTS";
    const AGENTS_MARKER: &str =
        "goal-supervisor-parent-agents-marker-3b0ac7d8-55de-4cb7-a5b5-7c7ec44d9c7d";
    const USER_MARKER: &str = "goal-supervisor-global-user-instructions";
    const THREAD_MARKER: &str = "goal-supervisor-thread-provider-instructions";
    let _materialize_ephemeral_rollouts =
        EnvVarGuard::set(MATERIALIZE_EPHEMERAL_ROLLOUTS, OsStr::new("1"));
    // TurnComplete can retire the ephemeral helper and unregister its rollout writer.
    // Keep each helper live until the test has inspected it.
    let (child_tx, child_rx) = tokio::sync::oneshot::channel();
    let (repeat_tx, repeat_rx) = tokio::sync::oneshot::channel();
    let response = |id: &str, gate| {
        vec![StreamingSseChunk {
            gate,
            body: sse(vec![ev_response_created(id), ev_completed(id)]),
        }]
    };
    let mut responses = vec![
        response("resp-parent", None),
        response("resp-child", Some(child_rx)),
    ];
    if repeat_helper {
        responses.push(response("resp-child-repeat", Some(repeat_rx)));
    }
    let (server, _) = start_streaming_sse_server(responses).await;
    let (home, mut config) = test_config().await;
    let _ = config.features.enable(Feature::AgentPromptInjection);
    let _ = config.features.enable(Feature::MultiAgentV2);
    let _ = config.features.enable(Feature::Goals);
    let _ = config.features.enable(Feature::GoalSupervisor);
    let _ = config.features.enable(Feature::Sqlite);
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    let workspace = home.path().join("workspace");
    std::fs::create_dir_all(&workspace)?;
    std::fs::write(workspace.join("AGENTS.md"), AGENTS_MARKER)?;
    config.cwd = workspace
        .try_into()
        .expect("test workspace should be an absolute path");
    let mcp_server_path = config.codex_home.join("fake_mcp_server.py");
    std::fs::write(
        &mcp_server_path,
        r#"import json
import sys

def read_message():
    line = sys.stdin.buffer.readline()
    if not line:
        return None
    return json.loads(line)

def write_message(message):
    body = json.dumps(message).encode("utf-8")
    sys.stdout.buffer.write(body)
    sys.stdout.buffer.write(b"\n")
    sys.stdout.buffer.flush()

while True:
    message = read_message()
    if message is None:
        break
    method = message.get("method")
    request_id = message.get("id")
    if request_id is None:
        continue
    if method == "initialize":
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "fake-mcp", "version": "1.0.0"},
            },
        })
    elif method == "tools/list":
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "tools": [{
                    "name": "echo",
                    "description": "Echo from fake MCP",
                    "inputSchema": {
                        "type": "object",
                        "properties": {},
                        "additionalProperties": False,
                    },
                }],
            },
        })
    else:
        write_message({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32601, "message": "method not found"},
        })
"#,
    )?;
    config
        .mcp_servers
        .set(std::collections::HashMap::from([(
            "rmcp".to_string(),
            McpServerConfig {
                auth: Default::default(),
                transport: McpServerTransportConfig::Stdio {
                    command: "python3".to_string(),
                    args: vec![mcp_server_path.to_string_lossy().to_string()],
                    env: None,
                    env_vars: Vec::new(),
                    cwd: None,
                },
                environment_id: codex_config::DEFAULT_MCP_SERVER_ENVIRONMENT_ID.to_string(),
                enabled: true,
                required: false,
                supports_parallel_tool_calls: false,
                omit_tools_from: None,
                disabled_reason: None,
                oauth: None,
                startup_timeout_sec: Some(Duration::from_secs(5)),
                startup_readiness: Default::default(),
                tool_timeout_sec: None,
                tool_input_schema_max_bytes: None,
                default_tools_approval_mode: None,
                enabled_tools: None,
                disabled_tools: None,
                scopes: None,
                oauth_resource: None,
                upstream_url: None,
                tools: std::collections::HashMap::new(),
            },
        )]))
        .expect("test config should allow MCP servers");

    let state_db = init_state_db(&config).await;
    let store = Arc::new(LocalThreadStore::new(
        LocalThreadStoreConfig {
            codex_home: config.codex_home.to_path_buf(),
            sqlite: codex_state::SqliteConfig::new_for_testing(config.codex_home.clone()),
            default_model_provider_id: config.model_provider_id.clone(),
        },
        state_db.clone(),
    ));
    let auth_manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("dummy"));
    let manager = ThreadManager::new(
        &config,
        crate::build_startup_models(
            &config,
            auth_manager,
            uuid::Uuid::new_v4().to_string(),
            Arc::new(ModelCatalogSettings::disk(config.codex_home.to_path_buf())),
        ),
        crate::CodexAppsToolsCache::default(),
        SessionSource::Exec,
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        empty_extension_registry(),
        Arc::new(TestUserInstructionsProvider(USER_MARKER)),
        /*analytics_events_client*/ None,
        crate::thread_manager::passthrough_image_store(),
        store,
        crate::thread_manager::local_agent_graph_store_from_state_db(state_db.as_ref()),
        /*attestation_provider*/ None,
        /*external_time_provider*/ None,
    );
    let control = manager.agent_control();
    let harness = AgentControlHarness {
        _home: home,
        config,
        state_db,
        manager,
        control,
    };
    let state_db = harness
        .state_db
        .as_ref()
        .expect("sqlite state db should be available");
    let parent = harness
        .manager
        .start_thread(StartThreadOptions {
            history_mode: Some(history_mode),
            thread_instructions_provider: Some(Arc::new(TestThreadInstructionsProvider {
                text: THREAD_MARKER.into(),
                shared: false,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await?;
    let parent_thread_id = parent.thread_id;
    let parent_thread = parent.thread;
    let parent_prompt_cache_key = parent_thread.session.prompt_cache_key();
    let mcp_runtime = Arc::clone(&parent_thread.session.services.mcp_runtime);
    assert!(
        mcp_runtime
            .latest_wait_for_server_ready("rmcp", Duration::from_secs(5))
            .await,
        "parent MCP server should become ready before forking"
    );
    let parent_mcp_tools = mcp_runtime.latest_list_all_tools().await;
    assert!(
        parent_mcp_tools
            .iter()
            .any(|tool| tool.server_name() == "rmcp" && tool.tool.name == "echo"),
        "parent MCP manager should expose live MCP tools before forking: tools={parent_mcp_tools:#?}"
    );
    parent_thread
        .start_or_steer_turn(TurnInputRequest::user_input(
            text_input("parent seed")
                .iter()
                .map(ResolvedUserInput::to_user_input)
                .collect(),
        ))
        .await?;
    wait_for_turn_complete(parent_thread.as_ref()).await;
    parent_thread
        .session
        .ensure_rollout_materialized(PersistContext::Standard)
        .await;
    parent_thread.session.flush_rollout().await?;
    if history_mode == ThreadHistoryMode::Paginated {
        parent_thread
            .session
            .services
            .live_thread
            .as_ref()
            .expect("paginated parent persistence")
            .freeze_local_segment(FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await?
            .expect("rotated paginated parent segment");
        parent_thread.session.flush_rollout().await?;
    }
    let before_thread_ids = harness.manager.list_thread_ids().await;
    let before_segments = supervisor_test_segment_files(harness.config.codex_home.as_path())?;
    let parent_rollout_path = parent_thread
        .session
        .current_rollout_path()
        .await?
        .expect("materialized parent rollout");
    let parent_rollout_before = std::fs::read(parent_rollout_path.as_path())?;
    let (goal_id, goal) = create_active_thread_goal_for_test(
        state_db,
        parent_thread_id,
        &parent_thread.session,
        "Supervise the parent with inherited MCP tools.",
    )
    .await?;

    crate::goal_supervisor::maybe_start_supervisor_checkin(&parent_thread.session, &goal_id, &goal)
        .await?;
    let child_thread_id = spawned_thread_id_after(&harness.manager, &before_thread_ids).await;
    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should be registered");
    let child_mcp_tool_snapshot = child_thread
        .session
        .services
        .mcp_tool_snapshot
        .lock()
        .await
        .clone()
        .expect("goal supervisor helper should inherit the parent MCP tool snapshot");
    assert!(
        child_mcp_tool_snapshot
            .tools
            .iter()
            .any(|tool| tool.server_name() == "rmcp" && tool.tool.name == "echo"),
        "goal supervisor helper should inherit the parent MCP tool snapshot"
    );

    timeout(Duration::from_secs(5), server.wait_for_request_count(2))
        .await
        .expect("the supervisor should issue its request");
    if history_mode == ThreadHistoryMode::Paginated {
        child_thread.session.flush_rollout().await?;
        let child_rollout_path = child_thread
            .session
            .current_rollout_path()
            .await?
            .expect("paginated supervisor child should have a physical rollout");
        let InitialHistory::Resumed(child_rollout) =
            RolloutRecorder::get_rollout_history(child_rollout_path.as_path()).await?
        else {
            panic!("paginated supervisor child should load as resumed physical history");
        };
        let messages = child_rollout.history.iter().filter_map(|item| match item {
            RolloutItem::ResponseItem(response) => Some(&response.item),
            _ => None,
        });
        assert!(
            history_contains_text(messages, "# Goal Supervisor Continuity"),
            "the physical rollout must include the supervisor startup context"
        );
        assert!(
            !child_rollout.history.iter().any(|item| {
                matches!(item, RolloutItem::RolloutReference(_))
                    || matches!(
                        item,
                        RolloutItem::SessionMeta(meta) if meta.meta.history_base.is_some()
                    )
            }),
            "debug materialization of an ephemeral supervisor must be self-contained, not publish a parent snapshot reference"
        );
    }
    assert!(child_thread.config_snapshot().await.ephemeral);
    child_tx.send(()).expect("release the supervisor response");
    wait_for_turn_complete(child_thread.as_ref()).await;
    assert_eq!(
        supervisor_test_segment_files(harness.config.codex_home.as_path())?,
        before_segments,
        "an ephemeral supervisor must not install a parent snapshot or installation temporary"
    );
    let requests = server.requests().await;
    assert_eq!(requests.len(), 2);
    let parent_body: serde_json::Value = serde_json::from_slice(&requests[0])?;
    let child_body: serde_json::Value = serde_json::from_slice(&requests[1])?;
    let parent_input = parent_body["input"]
        .as_array()
        .expect("parent input should be an array");
    let child_input = child_body["input"]
        .as_array()
        .expect("child input should be an array");
    let parent_instruction_text = parent_input
        .iter()
        .flat_map(|item| item["content"].as_array().into_iter().flatten())
        .filter_map(|content_item| content_item["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    for marker in [USER_MARKER, THREAD_MARKER, AGENTS_MARKER] {
        assert_eq!(
            parent_instruction_text.matches(marker).count(),
            1,
            "the parent request must contain each instruction provider exactly once: {marker}",
        );
    }
    assert!(
        parent_instruction_text
            .find(USER_MARKER)
            .expect("global marker")
            < parent_instruction_text
                .find(THREAD_MARKER)
                .expect("thread marker")
            && parent_instruction_text
                .find(THREAD_MARKER)
                .expect("thread marker")
                < parent_instruction_text
                    .find(AGENTS_MARKER)
                    .expect("workspace marker"),
        "instruction order must remain global UserInstructionsProvider, ThreadInstructionsProvider, then workspace AGENTS.md",
    );
    let expected_prompt_cache_key = parent_prompt_cache_key.to_string();
    assert_eq!(
        child_body["prompt_cache_key"].as_str(),
        Some(expected_prompt_cache_key.as_str())
    );
    let base_instructions = parent_thread.session.get_prompt_base_instructions().await;
    assert!(
        !base_instructions.text.is_empty(),
        "the parent request must exercise nonempty base instructions"
    );
    for input in [parent_input, child_input] {
        let base_instruction_items = input
            .iter()
            .filter(|item| {
                item["role"] == "developer"
                    && item["content"].as_array().is_some_and(|content| {
                        content.len() == 1
                            && content[0]["text"].as_str() == Some(base_instructions.text.as_str())
                    })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            base_instruction_items,
            vec![&input[0]],
            "parent and supervisor requests must begin with exactly one unchanged base-instructions developer item"
        );
    }
    assert_eq!(
        &child_input[..parent_input.len()],
        parent_input,
        "goal supervisor helpers must preserve the exact parent request prefix, including both instruction providers and workspace AGENTS.md in their original order"
    );
    let child_suffix = &child_input[parent_input.len()..];
    let continuity_text = child_suffix
        .iter()
        .flat_map(|item| item["content"].as_array().into_iter().flatten())
        .filter_map(|item| item["text"].as_str())
        .find(|text| text.contains("last_parent_message_at_utc"))
        .expect("supervisor continuity context");
    assert!(
        !continuity_text.contains("\"last_parent_message_at_utc\": null"),
        "context-only preparation must retain the completed parent turn timestamp"
    );
    assert!(
        child_suffix.iter().all(|item| {
            item["content"]
                .as_array()
                .into_iter()
                .flatten()
                .all(|content_item| {
                    content_item["text"].as_str().is_none_or(|text| {
                        [USER_MARKER, THREAD_MARKER, AGENTS_MARKER]
                            .into_iter()
                            .all(|marker| !text.contains(marker))
                    })
                })
        }),
        "global, thread, and workspace instructions must remain exclusively in the exact parent prefix"
    );
    assert!(
        child_suffix.first().is_some_and(|item| {
            item["role"] == "developer"
                && item["content"].as_array().is_some_and(|content| {
                    content.iter().any(|content_item| {
                        content_item["text"]
                            .as_str()
                            .is_some_and(|text| text.contains("You are also a **goal supervisor**"))
                    })
                })
        }),
        "goal supervisor helpers should append the supervisor role prompt immediately after the inherited parent request prefix: suffix={child_suffix:#?}"
    );
    for unexpected_child_context in [
        "# AGENTS.md instructions",
        "<permissions instructions>",
        "<apps_instructions>",
        "<skills_instructions>",
        "<plugins_instructions>",
    ] {
        assert!(
            child_suffix.iter().all(|item| {
                item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .all(|content_item| {
                        content_item["text"]
                            .as_str()
                            .is_none_or(|text| !text.contains(unexpected_child_context))
                    })
            }),
            "goal supervisor helpers must not append fresh child startup context after forking: found {unexpected_child_context} in suffix={child_suffix:#?}"
        );
    }
    assert_eq!(
        child_body["parallel_tool_calls"], parent_body["parallel_tool_calls"],
        "goal supervisor helpers must keep the same parallel tool-call setting as their parent"
    );
    let parent_tool_signatures = request_tool_signatures(&parent_body);
    let child_tool_signatures = request_tool_signatures(&child_body);
    let non_agent_tools = |body: &serde_json::Value| {
        body["tools"]
            .as_array()
            .expect("serialized tools")
            .iter()
            .filter(|tool| {
                !matches!(
                    tool.get("name").and_then(serde_json::Value::as_str),
                    Some("collaboration" | "frodex" | "supervisor" | "list_agent_models")
                )
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        non_agent_tools(&child_body),
        non_agent_tools(&parent_body),
        "supervisor forks must preserve complete non-agent tool definitions"
    );
    let supervisor_tool_signatures = std::collections::BTreeSet::from([
        "supervisor.close_self".to_string(),
        "supervisor.snooze".to_string(),
        "supervisor.compact_parent_context".to_string(),
        "supervisor.followup_parent".to_string(),
    ]);
    let replaced_collaboration_tool_signatures = std::collections::BTreeSet::from([
        "list_agent_models".to_string(),
        "collaboration.spawn_agent".to_string(),
        "collaboration.send_message".to_string(),
        "collaboration.followup_task".to_string(),
        "collaboration.wait_agent".to_string(),
        "collaboration.list_agents".to_string(),
        "collaboration.interrupt_agent".to_string(),
        "frodex.close_agent".to_string(),
        "frodex.adopt_agent".to_string(),
        "frodex.promote_agent".to_string(),
    ]);
    assert_eq!(
        child_tool_signatures
            .difference(&supervisor_tool_signatures)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        parent_tool_signatures
            .difference(&replaced_collaboration_tool_signatures)
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        "goal supervisor helpers must inherit parent tools except the replaced collaboration contract"
    );
    assert!(
        parent_tool_signatures.is_disjoint(&supervisor_tool_signatures),
        "supervisor tools must not be exposed to the parent request: tools={parent_tool_signatures:#?}"
    );
    assert!(
        supervisor_tool_signatures.is_subset(&child_tool_signatures),
        "the exact goal supervisor helper must expose the supervisor tools: tools={child_tool_signatures:#?}"
    );
    for expected_tool in [
        "supervisor.close_self",
        "supervisor.followup_parent",
        "supervisor.snooze",
        "supervisor.compact_parent_context",
    ] {
        assert!(
            child_tool_signatures.contains(expected_tool),
            "expected forked child request to expose `{expected_tool}`; tools={child_tool_signatures:#?}"
        );
    }
    assert!(
        child_body["tools"].as_array().is_some_and(|tools| {
            tools
                .iter()
                .any(|tool| tool["type"].as_str() == Some("tool_search"))
        }),
        "the inherited MCP snapshot should be discoverable through tool_search: {child_body:#}"
    );

    if repeat_helper {
        timeout(Duration::from_secs(5), async {
            while harness.manager.get_thread(child_thread_id).await.is_ok() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("completed ephemeral supervisor must leave the live thread registry");
        let repeated_id =
            crate::goal_supervisor::spawn_supervisor_helper_for_test(&parent_thread.session, &goal)
                .await?;
        assert_ne!(repeated_id, child_thread_id);
        let repeated_thread = harness.manager.get_thread(repeated_id).await?;
        assert!(repeated_thread.config_snapshot().await.ephemeral);
        repeat_tx.send(()).expect("release the repeated response");
        wait_for_turn_complete(repeated_thread.as_ref()).await;
        let requests = server.requests().await;
        assert_eq!(requests.len(), 3);
        let repeated_body: serde_json::Value = serde_json::from_slice(&requests[2])?;
        let repeated_input = repeated_body["input"].as_array().expect("repeated input");
        assert_eq!(&repeated_input[..parent_input.len()], parent_input);
        assert_eq!(
            repeated_body["prompt_cache_key"],
            child_body["prompt_cache_key"]
        );
        assert_eq!(
            non_agent_tools(&repeated_body),
            non_agent_tools(&parent_body)
        );
        assert_eq!(
            supervisor_test_segment_files(harness.config.codex_home.as_path())?,
            before_segments,
            "repeated ephemeral check-ins must not retain additional parent snapshots"
        );
    }
    parent_thread.session.flush_rollout().await?;
    assert!(
        std::fs::read(parent_rollout_path.as_path())?.starts_with(&parent_rollout_before),
        "supervisor preparation must preserve the parent's persisted history"
    );

    Ok(())
}

#[tokio::test]
async fn resume_agent_from_rollout_refuses_foreign_descendants_after_manager_shutdown() {
    let mut harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;

    harness.control = harness.control.runtime.control(parent_thread_id.into());
    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&parent_thread, "parent persisted").await;
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let (foreign_thread_id, foreign_thread) = harness.start_thread().await;
    persist_thread_for_tree_resume(&foreign_thread, "foreign thread persisted").await;
    harness
        .state_db
        .as_ref()
        .expect("agent graph store")
        .upsert_thread_spawn_edge(
            child_thread_id,
            foreign_thread_id,
            codex_state::DirectionalThreadSpawnEdgeStatus::Open,
        )
        .await
        .expect("persist cross-session edge");

    let report = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    assert_eq!(report.submit_failed, Vec::<ThreadId>::new());
    assert_eq!(report.timed_out, Vec::<ThreadId>::new());

    let resumed_parent_thread_id = harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            parent_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("tree resume should succeed");
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    assert_ne!(
        harness.control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_thread_not_loaded(&harness.manager, child_thread_id).await;
    assert_thread_not_loaded(&harness.manager, grandchild_thread_id).await;

    assert_thread_not_loaded(&harness.manager, foreign_thread_id).await;
    let error = harness
        .control
        .resume_agent(
            harness.config.clone(),
            foreign_thread_id,
            child_thread.session_source().clone(),
        )
        .await
        .expect_err("cold resume must check the rollout's owner");
    assert!(matches!(
        error.details(),
        CodexErrorDetails::ThreadNotFound(id) if *id == foreign_thread_id
    ));
    assert_thread_not_loaded(&harness.manager, foreign_thread_id).await;

    let _ = harness
        .control
        .shutdown_agent_tree(parent_thread_id)
        .await
        .expect("tree shutdown after subtree resume should succeed");
}

#[tokio::test]
async fn resume_agent_from_rollout_uses_edge_data_when_descendant_metadata_source_is_stale() {
    let mut harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;

    harness.control = harness.control.runtime.control(parent_thread_id.into());
    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&parent_thread, "parent persisted").await;
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let state_db = grandchild_thread
        .state_db()
        .expect("sqlite state db should be available");
    let mut stale_metadata = state_db
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild metadata query should succeed")
        .expect("grandchild metadata should exist");
    stale_metadata.source =
        serde_json::to_string(&SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: ThreadId::new(),
            depth: 99,
            agent_path: None,
            agent_nickname: None,
            agent_role: Some("worker".to_string()),
        }))
        .expect("stale session source should serialize");
    state_db
        .upsert_thread(&stale_metadata)
        .await
        .expect("stale grandchild metadata should persist");

    let report = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    assert_eq!(report.submit_failed, Vec::<ThreadId>::new());
    assert_eq!(report.timed_out, Vec::<ThreadId>::new());

    let resumed_manager = ThreadManager::with_models_provider_home_and_state_for_tests(
        CodexAuth::from_api_key("dummy"),
        harness.config.model_provider.clone(),
        harness.config.codex_home.to_path_buf(),
        std::sync::Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        harness.state_db.clone(),
    );
    let resumed_control = resumed_manager
        .agent_control()
        .runtime
        .control(parent_thread_id.into());
    let resumed_parent_thread_id = resumed_control
        .resume_agent_from_rollout(
            harness.config.clone(),
            parent_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("tree resume should succeed");
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    resumed_control
        .runtime
        .register_session_root(parent_thread_id, /*current_parent_thread_id*/ None);
    assert_ne!(
        resumed_control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        resumed_control.get_status(child_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        resumed_control.get_status(grandchild_thread_id).await,
        AgentStatus::NotFound
    );
    assert!(
        resumed_control
            .get_agent_metadata(child_thread_id)
            .is_none()
    );
    let selected_grandchild = resumed_control
        .ensure_open_agent_known_by_id(parent_thread_id, grandchild_thread_id)
        .await
        .expect("selected grandchild should use graph-authoritative identity");
    assert_eq!(selected_grandchild.parent_thread_id, Some(child_thread_id));
    assert_eq!(selected_grandchild.depth, Some(2));
    assert!(
        resumed_control
            .get_agent_metadata(child_thread_id)
            .is_none(),
        "selecting a nested agent must not eagerly register its ancestor or sibling"
    );
    let repaired_grandchild = state_db
        .get_thread(grandchild_thread_id)
        .await
        .expect("repaired grandchild metadata query should succeed")
        .expect("repaired grandchild metadata should exist");
    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: repaired_parent_thread_id,
        depth: repaired_depth,
        agent_role: repaired_role,
        ..
    }) = serde_json::from_str::<SessionSource>(&repaired_grandchild.source)
        .expect("repaired session source should deserialize")
    else {
        panic!("expected repaired thread-spawn sub-agent source");
    };
    assert_eq!(repaired_parent_thread_id, child_thread_id);
    assert_eq!(repaired_depth, 2);
    assert_eq!(repaired_role.as_deref(), Some("worker"));
    assert_eq!(
        repaired_grandchild.thread_source,
        Some(codex_protocol::protocol::ThreadSource::Subagent)
    );

    resumed_control
        .deliver_inter_agent_communication_to_agent(
            harness.config.clone(),
            grandchild_thread_id,
            InterAgentCommunication::new(
                AgentPath::root(),
                AgentPath::root(),
                Vec::new(),
                "reload grandchild".to_string(),
                /*trigger_turn*/ false,
            ),
            AgentCommunicationContext::new(AgentCommunicationKind::Followup, parent_thread_id),
            AgentInputDelivery::Queue,
            TurnStartOptions::default(),
        )
        .await
        .expect("cold grandchild should reload");

    let resumed_grandchild_snapshot = resumed_manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("resumed grandchild thread should exist")
        .config_snapshot()
        .await;
    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: resumed_parent_thread_id,
        depth: resumed_depth,
        ..
    }) = resumed_grandchild_snapshot.session_source
    else {
        panic!("expected thread-spawn sub-agent source");
    };
    assert_eq!(resumed_parent_thread_id, child_thread_id);
    assert_eq!(resumed_depth, 2);

    let _ = resumed_control
        .shutdown_agent_tree(parent_thread_id)
        .await
        .expect("tree shutdown after subtree resume should succeed");
}

#[tokio::test]
async fn resume_agent_from_rollout_skips_descendants_when_parent_resume_fails() {
    let mut harness = AgentControlHarness::new_with_multi_agent_v1().await;
    let (parent_thread_id, parent_thread) = harness.start_thread().await;

    harness.control = harness.control.runtime.control(parent_thread_id.into());
    let child_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello child"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("explorer".to_string()),
            })),
        )
        .await
        .expect("child spawn should succeed");
    let grandchild_thread_id = harness
        .control
        .spawn_agent(
            harness.config.clone(),
            text_input("hello grandchild"),
            Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: child_thread_id,
                depth: 2,
                agent_path: None,
                agent_nickname: None,
                agent_role: Some("worker".to_string()),
            })),
        )
        .await
        .expect("grandchild spawn should succeed");

    let child_thread = harness
        .manager
        .get_thread(child_thread_id)
        .await
        .expect("child thread should exist");
    let grandchild_thread = harness
        .manager
        .get_thread(grandchild_thread_id)
        .await
        .expect("grandchild thread should exist");
    persist_thread_for_tree_resume(&parent_thread, "parent persisted").await;
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&grandchild_thread, "grandchild persisted").await;
    wait_for_live_thread_spawn_children(&harness.control, parent_thread_id, &[child_thread_id])
        .await;
    wait_for_live_thread_spawn_children(&harness.control, child_thread_id, &[grandchild_thread_id])
        .await;

    let child_rollout_path = child_thread
        .rollout_path()
        .expect("child thread should have rollout path");
    let report = harness
        .manager
        .shutdown_all_threads_bounded(Duration::from_secs(5))
        .await;
    assert_eq!(report.submit_failed, Vec::<ThreadId>::new());
    assert_eq!(report.timed_out, Vec::<ThreadId>::new());
    tokio::fs::remove_file(&child_rollout_path)
        .await
        .expect("child rollout path should be removable");

    let resumed_parent_thread_id = harness
        .control
        .resume_agent_from_rollout(
            harness.config.clone(),
            parent_thread_id,
            SessionSource::Exec,
        )
        .await
        .expect("root resume should succeed");
    assert_eq!(resumed_parent_thread_id, parent_thread_id);
    assert_ne!(
        harness.control.get_status(parent_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(child_thread_id).await,
        AgentStatus::NotFound
    );
    assert_eq!(
        harness.control.get_status(grandchild_thread_id).await,
        AgentStatus::NotFound
    );

    let _ = harness
        .control
        .shutdown_agent_tree(parent_thread_id)
        .await
        .expect("tree shutdown after partial subtree resume should succeed");
}

#[tokio::test]
async fn ownership_transfer_cold_reload_preserves_applied_instructions() {
    let server = start_mock_server().await;
    let _child_response = mount_sse_once(
        &server,
        sse(vec![
            ev_response_created("resp-ownership-transfer-child"),
            ev_completed("resp-ownership-transfer-child"),
        ]),
    )
    .await;
    let (home, mut config) = test_config().await;
    config.features.enable(Feature::MultiAgentV2).unwrap();
    config.features.enable(Feature::Sqlite).unwrap();
    config.model_provider.base_url = Some(format!("{}/v1", server.uri()));
    config.model_provider.supports_websockets = false;
    config.model_providers.insert(
        config.model_provider_id.clone(),
        config.model_provider.clone(),
    );
    let harness = AgentControlHarness::new_with_config(home, config).await;
    let original_provider = Arc::new(TestThreadInstructionsProvider {
        text: "child applied thread instructions".into(),
        shared: false,
    });
    let original = harness
        .manager
        .start_thread(StartThreadOptions {
            user_instructions: Some(LoadedUserInstructions {
                instructions: Some(Instructions {
                    text: "original applied user instructions".to_string(),
                    source: None,
                }),
                warnings: Vec::new(),
            }),
            thread_instructions_provider: Some(original_provider.clone()),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start independent source");
    let original_control = original
        .thread
        .session
        .services
        .local_agent_runtime
        .control(original.thread.session.session_id());
    let child = spawn_v2_reload_test_child(
        &original_control,
        harness.config.clone(),
        &original.thread,
        "worker",
    )
    .await;
    wait_for_agent_status(&original_control, child.thread_id, |status| {
        matches!(status, AgentStatus::Completed(_))
    })
    .await;
    let child_lifecycle = original_control
        .runtime
        .registry
        .agent_lifecycle(child.thread_id)
        .expect("registered child lifecycle");
    child_lifecycle.wait_for_completion_watcher().await;
    let completed_child_status = original_control.get_status(child.thread_id).await;
    assert!(matches!(completed_child_status, AgentStatus::Completed(_)));
    // This fixture has no parent turn to consume the child's queue-only completion notice.
    // Assert exactly that notice before testing adoption of an idle root.
    timeout(Duration::from_secs(5), async {
        while !original
            .thread
            .session
            .input_queue
            .has_pending_mailbox_items()
            .await
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child completion notice should reach the source root");
    let child_path = child.metadata.agent_path.clone().expect("child path");
    let completion_message = crate::session_prefix::format_inter_agent_completion_message(
        AgentPath::root(),
        child_path.clone(),
        &completed_child_status,
    )
    .expect("completed child status should render");
    let (completion_items, start_options) = original
        .thread
        .session
        .input_queue
        .drain_mailbox_input_items()
        .await;
    let db = original
        .thread
        .session
        .state_db()
        .expect("persistent queue");
    let committed = db
        .thread_queue()
        .pending_native_mail(original.thread_id)
        .await
        .unwrap();
    assert_eq!(committed.len(), 1);
    let mut expected_result = InterAgentCommunication::new(
        child_path,
        AgentPath::root(),
        Vec::new(),
        completion_message,
        /*trigger_turn*/ false,
    );
    let suffix = committed[0]
        .0
        .strip_prefix("amsg_result_")
        .expect("child result ID");
    expected_result.id = Some(ResponseItemId::with_suffix("amsg_result", suffix));
    assert_eq!(
        completion_items,
        vec![crate::session::TurnInput::InterAgentCommunication(
            expected_result.into()
        )]
    );
    db.thread_queue()
        .confirm_native_mail(original.thread_id, &committed[0].0)
        .await
        .unwrap();
    assert!(matches!(
        start_options,
        TurnStartOptions {
            client_turn_id: None,
            turn_trigger: None,
            inferred_workspace_kind: None,
            final_output_json_schema: None,
            direct_only_tool_namespaces: None,
            service_tier: None,
            prompt_cache_ttl: None,
            parent_turn_id: None,
            root_turn_id: None,
            cyber_access_program: None,
            initiating_agent_path: None,
            inherited_client_metadata,
        } if inherited_client_metadata.is_empty()
    ));
    let child_thread = harness.manager.get_thread(child.thread_id).await.unwrap();
    persist_thread_for_tree_resume(&child_thread, "child persisted").await;
    persist_thread_for_tree_resume(&original.thread, "original persisted").await;
    original.thread.session.mark_interrupted();
    wait_for_live_thread_spawn_children(&original_control, original.thread_id, &[child.thread_id])
        .await;

    // The child keeps its applied snapshot even when the source parent refreshes.
    *original_provider.text.write().unwrap() = "parent updated thread instructions";
    let environments = original
        .thread
        .session
        .services
        .turn_environments
        .snapshot()
        .await;
    original
        .thread
        .session
        .services
        .agents_md_manager
        .refresh(&harness.config, &environments)
        .await
        .0
        .expect("refresh source parent's thread instructions");
    let destination = harness
        .manager
        .start_thread(StartThreadOptions {
            user_instructions: Some(LoadedUserInstructions {
                instructions: Some(Instructions {
                    text: "destination user instructions".to_string(),
                    source: None,
                }),
                warnings: Vec::new(),
            }),
            thread_instructions_provider: Some(Arc::new(TestThreadInstructionsProvider {
                text: "destination thread instructions".into(),
                shared: false,
            })),
            ..StartThreadOptions::new(harness.config.clone())
        })
        .await
        .expect("start destination root");
    let destination_control = destination
        .thread
        .session
        .services
        .local_agent_runtime
        .control(destination.thread.session.session_id());
    let source = thread_spawn_source(
        destination.thread_id,
        &destination.thread.session_source,
        /*depth*/ 1,
        /*agent_role*/ None,
        Some("adopted".to_string()),
    )
    .unwrap();
    let communication = InterAgentCommunication::new(
        AgentPath::root(),
        source.get_agent_path().unwrap(),
        Vec::new(),
        "continue the transferred task".to_string(),
        /*trigger_turn*/ false,
    );
    let adopt = || {
        destination_control.adopt_agent_with_communication(
            harness.config.clone(),
            original.thread_id,
            communication.clone(),
            AgentCommunicationContext::new(
                crate::agent_communication::AgentCommunicationKind::Spawn,
                destination.thread_id,
            ),
            source.clone(),
            TurnStartOptions {
                parent_turn_id: Some("adoption-parent-turn".to_string()),
                root_turn_id: Some("adoption-root-turn".to_string()),
                turn_trigger: Some("adoption-trigger".to_string()),
                cyber_access_program: Some(
                    codex_protocol::turn_input::CyberAccessProgram::Standard,
                ),
                ..Default::default()
            },
        )
    };
    let pending_submission = Arc::clone(&original.thread.residency_gate)
        .read_owned()
        .await;
    assert!(
        adopt()
            .await
            .expect_err("pending submission prevents adoption")
            .to_string()
            .contains("pending delivery")
    );
    drop(pending_submission);
    let mut messages = ["first queued message", "second queued message"].map(|text| {
        InterAgentCommunication::new(
            AgentPath::root(),
            AgentPath::root(),
            Vec::new(),
            text.into(),
            false,
        )
    });
    for (index, message) in messages.iter_mut().enumerate() {
        message.id = Some(ResponseItemId::with_suffix(
            "amsg",
            &format!("root-{index}"),
        ));
        original_control
            .send_inter_agent_communication(
                original.thread_id,
                message.clone(),
                AgentCommunicationContext::new(
                    crate::agent_communication::AgentCommunicationKind::Message,
                    destination.thread_id,
                ),
                TurnStartOptions::default(),
            )
            .await
            .expect("queue root mail");
    }
    // Acquiring the write guard proves both submissions reached the input queue.
    let processed = Arc::clone(&original.thread.residency_gate)
        .write_owned()
        .await;
    drop(processed);
    assert!(
        adopt()
            .await
            .expect_err("loaded mail prevents adoption")
            .to_string()
            .contains("queued non-triggering messages")
    );
    assert_eq!(
        original
            .thread
            .session
            .input_queue
            .drain_mailbox_input_items()
            .await
            .0,
        messages
            .iter()
            .cloned()
            .map(|message| crate::session::TurnInput::InterAgentCommunication(message.into()))
            .collect::<Vec<_>>()
    );
    // The fixture consumed the mailbox directly, without the normal history writer.
    for message in &messages {
        db.thread_queue()
            .confirm_native_mail(original.thread_id, message.id.as_deref().unwrap())
            .await
            .unwrap();
    }
    // Ownership transfer must preserve an already-retained instruction snapshot;
    // ordinary residency eviction does not capture applied instructions itself.
    original_control
        .runtime
        .registry
        .remember_evicted_instructions(
            child.thread_id,
            child_thread.session.inherited_instructions().await,
        );
    let mut eviction_config = harness.config.clone();
    eviction_config
        .multi_agent_v2
        .max_concurrent_threads_per_session = 2;
    let membership = original_control.runtime.admit_start().unwrap();
    let reserved = original_control
        .reserve_agent_residency_slot(
            &original_control.upgrade().unwrap(),
            &eviction_config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("capacity reservation evicts the completed child");
    drop(reserved);
    drop(membership);
    assert_thread_not_loaded(&harness.manager, child.thread_id).await;
    let mut retained_messages = vec![
        messages[0].clone(),
        messages[1].clone(),
        InterAgentCommunication::new(
            AgentPath::root(),
            AgentPath::root(),
            Vec::new(),
            String::new(),
            false,
        ),
        messages[0].clone(),
        InterAgentCommunication::new_encrypted(
            AgentPath::root(),
            AgentPath::root(),
            Vec::new(),
            "encrypted queued message".into(),
            false,
        ),
    ];
    for (index, message) in retained_messages.iter_mut().enumerate() {
        message.id = Some(ResponseItemId::with_suffix(
            "amsg",
            &format!("child-{index}"),
        ));
        original_control
            .send_inter_agent_communication(
                child.thread_id,
                message.clone(),
                AgentCommunicationContext::new(
                    crate::agent_communication::AgentCommunicationKind::Message,
                    original.thread_id,
                ),
                TurnStartOptions::default(),
            )
            .await
            .expect("queue mail without loading evicted child");
        assert_thread_not_loaded(&harness.manager, child.thread_id).await;
        assert_eq!(
            original_control
                .get_agent_metadata(child.thread_id)
                .unwrap()
                .last_task_message,
            if message.encrypted_content.is_none() && !message.content.is_empty() {
                Some(message.content.clone())
            } else {
                None
            },
        );
    }
    assert!(
        adopt()
            .await
            .expect_err("evicted descendant mail prevents adoption")
            .to_string()
            .contains("queued non-triggering messages")
    );
    assert_eq!(
        original_control
            .runtime
            .mailboxes
            .take(child.thread_id, |_| true),
        retained_messages
            .iter()
            .cloned()
            .map(crate::PendingAgentMessage::from)
            .collect::<Vec<_>>()
    );
    for message in &retained_messages {
        db.thread_queue()
            .confirm_native_mail(child.thread_id, message.id.as_deref().unwrap())
            .await
            .unwrap();
    }
    assert!(
        original_control
            .runtime
            .mailboxes
            .take(child.thread_id, |_| true)
            .is_empty()
    );
    assert!(Arc::ptr_eq(
        &harness
            .manager
            .get_thread(original.thread_id)
            .await
            .unwrap(),
        &original.thread
    ));
    assert!(
        original_control
            .get_agent_metadata(child.thread_id)
            .is_some()
    );
    assert!(
        destination_control
            .get_agent_metadata(child.thread_id)
            .is_none()
    );
    assert_eq!(
        original_control
            .upgrade()
            .unwrap()
            .agent_graph_store()
            .expect("persistent ownership graph")
            .list_thread_spawn_children(
                original.thread_id,
                Some(codex_agent_graph_store::ThreadSpawnEdgeStatus::Open)
            )
            .await
            .expect("read preserved ownership"),
        vec![child.thread_id]
    );
    adopt()
        .await
        .expect("adopt source after queued mail is consumed");

    let adopted = harness
        .manager
        .get_thread(original.thread_id)
        .await
        .unwrap();
    let adopted_instructions = adopted.session.inherited_instructions().await;
    assert_eq!(
        adopted_instructions
            .thread
            .map(|instructions| instructions.text),
        Some("parent updated thread instructions".to_string()),
    );
    assert_thread_not_loaded(&harness.manager, child.thread_id).await;
    let transferred_lifecycle = destination_control
        .runtime
        .registry
        .agent_lifecycle(child.thread_id)
        .expect("transferred child lifecycle");
    assert!(Arc::ptr_eq(&child_lifecycle, &transferred_lifecycle));
    assert_eq!(
        transferred_lifecycle.cold_terminal_status(),
        Some(completed_child_status),
        "ownership transfer must retain the completed child's status without loading it",
    );
    assert!(
        original_control
            .get_agent_metadata(child.thread_id)
            .is_none()
    );
    assert!(
        destination_control
            .current_agent_members()
            .await
            .expect("destination current membership")
            .iter()
            .any(|member| member.thread_id == child.thread_id),
        "the cold transferred descendant remains a current member",
    );
    drop(child_thread);
    destination_control
        .ensure_agent_loaded(harness.config.clone(), child.thread_id)
        .await
        .expect("load transferred cold descendant");
    let reloaded = harness.manager.get_thread(child.thread_id).await.unwrap();
    let inherited = reloaded.session.inherited_instructions().await;
    assert_eq!(
        (
            inherited.user.map(|instructions| instructions.text),
            inherited.thread.map(|instructions| instructions.text),
        ),
        (
            Some("original applied user instructions".to_string()),
            Some("child applied thread instructions".to_string()),
        ),
    );
    assert!(inherited.thread_provider.is_none());
    assert!(
        destination_control
            .runtime
            .registry
            .evicted_instructions(child.thread_id)
            .is_none()
    );
    assert!(harness.manager.captured_ops().iter().any(|(thread_id, operation)| {
        *thread_id == original.thread_id
            && matches!(operation, Op::InterAgentCommunication { start_options, .. }
                if start_options.turn_trigger.as_deref() == Some("adoption-trigger")
                    && start_options.cyber_access_program == Some(codex_protocol::turn_input::CyberAccessProgram::Standard)
                    && start_options.parent_turn_id.as_deref() == Some("adoption-parent-turn")
                    && start_options.root_turn_id.as_deref() == Some("adoption-root-turn"))
    }));

    let child_country = RequestCountry::from_iso_code("CA").unwrap();
    reloaded
        .session
        .update_settings(SessionSettingsUpdate {
            step_settings: StepSettingsUpdate {
                request_country: Some(child_country.clone()),
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .expect("apply the child's trusted country override");
    destination_control
        .promote_agent(child.thread_id)
        .await
        .expect("promote the loaded child");
    let promoted = harness.manager.get_thread(child.thread_id).await.unwrap();
    assert_eq!(
        promoted.config_snapshot().await.request_country,
        child_country
    );
}
#[path = "control/membership_eviction_tests.rs"]
mod membership_eviction_tests;

#[path = "control_lazy_target_tests.rs"]
mod lazy_target_tests;
