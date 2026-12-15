use super::*;
use crate::agent::api::AgentInfo;
use crate::agent::child_config::build_agent_resume_config;
use crate::agent::next_thread_spawn_depth;
use crate::agent::role::DEFAULT_ROLE_NAME;
use crate::agent::types::MessageDeliveryMode;
use crate::agent::types::SpawnAgentForkMode;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::codex_thread::ThreadConfigSnapshot;
use crate::thread_spawn::ThreadSpawnError;
use crate::thread_spawn::ThreadSpawnRequest;
use crate::tools::handlers::multi_agents::collab_tool_call_status;
use crate::tools::handlers::multi_agents_spec::SpawnAgentToolOptions;
use crate::tools::handlers::multi_agents_spec::create_adopt_agent_tool;
use crate::tools::handlers::multi_agents_spec::create_spawn_agent_tool_v2;
use crate::tools::handlers::multi_agents_v2::message_tool::message_content;
use crate::turn_timing::now_unix_timestamp_ms;
use codex_protocol::AgentPath;
use codex_protocol::ThreadId;
use codex_tools::ToolSpec;
use std::num::NonZeroUsize;

#[derive(Default)]
pub(crate) struct Handler {
    options: SpawnAgentToolOptions,
    description_override: Option<String>,
}

/// Executes ownership transfer without changing the reserved spawn-agent contract.
pub(crate) struct AdoptHandler {
    hide_agent_metadata: bool,
}

impl Handler {
    pub(crate) fn new(
        options: SpawnAgentToolOptions,
        description_override: Option<String>,
    ) -> Self {
        Self {
            options,
            description_override,
        }
    }
}

impl AdoptHandler {
    pub(crate) fn new(hide_agent_metadata: bool) -> Self {
        Self {
            hide_agent_metadata,
        }
    }
}

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("spawn_agent")
    }

    fn spec(&self) -> ToolSpec {
        create_spawn_agent_tool_v2(self.options.clone(), self.description_override.as_deref())
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let analytics = invocation.session.services.analytics_events_client.clone();
            let sender_thread_id = invocation.session.thread_id;
            let turn_id = invocation.step_context.turn.sub_id.clone();
            let call_id = invocation.call_id.to_string();
            let started_at_ms = now_unix_timestamp_ms();
            let result = handle_agent_start(invocation, AgentStartOperation::Spawn).await;
            let completed_at_ms = now_unix_timestamp_ms();
            let (status, receiver_thread_ids, agents_states) = match &result {
                Ok((_, thread_id, agent_status, _)) => (
                    collab_tool_call_status(agent_status, Some(*thread_id)),
                    vec![*thread_id],
                    [(*thread_id, agent_status.clone())].into_iter().collect(),
                ),
                Err(_) => (
                    CollabAgentToolCallStatus::Failed,
                    Vec::new(),
                    Default::default(),
                ),
            };
            let agent_snapshot = result
                .as_ref()
                .ok()
                .and_then(|(_, _, _, snapshot)| snapshot.as_ref());

            analytics.track_collab_tool_call(
                turn_id,
                CollabAgentToolCallItem {
                    id: call_id,
                    tool: CollabAgentTool::SpawnAgent,
                    status,
                    sender_thread_id,
                    receiver_thread_ids,
                    receiver_agents: Vec::new(),
                    prompt: None,
                    model: agent_snapshot.map(|snapshot| snapshot.model.clone()),
                    reasoning_effort: agent_snapshot
                        .and_then(|snapshot| snapshot.reasoning_effort.clone()),
                    agents_states,
                },
                started_at_ms,
                completed_at_ms,
            );

            result.map(|(output, _, _, _)| boxed_tool_output(output))
        })
    }
}

impl ToolExecutor<ToolInvocation> for AdoptHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("adopt_agent")
    }

    fn spec(&self) -> ToolSpec {
        create_adopt_agent_tool(self.hide_agent_metadata)
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            handle_agent_start(invocation, AgentStartOperation::Adopt)
                .await
                .map(|(output, _, _, _)| boxed_tool_output(output))
        })
    }
}

/// Selects the contract-specific validation before the shared agent-start operation.
#[derive(Clone, Copy)]
enum AgentStartOperation {
    Spawn,
    Adopt,
}

async fn handle_agent_start(
    invocation: ToolInvocation,
    operation: AgentStartOperation,
) -> Result<
    (
        SpawnAgentResult,
        ThreadId,
        AgentStatus,
        Option<ThreadConfigSnapshot>,
    ),
    FunctionCallError,
> {
    let ToolInvocation {
        session,
        step_context,
        payload,
        call_id,
        source,
        ..
    } = invocation;
    let turn = &step_context.turn;
    let arguments = function_arguments(payload)?;
    let (args, fork_mode) = match operation {
        AgentStartOperation::Spawn => {
            let args = parse_arguments::<SpawnAgentArgs>(&arguments)?;
            if args.environment_ids.is_some()
                && !turn
                    .config
                    .multi_agent_v2
                    .expose_spawn_agent_environment_ids
            {
                return Err(FunctionCallError::RespondToModel(
                    "environment_ids is disabled".to_string(),
                ));
            }
            let fork_mode = args.fork_mode()?;
            (AgentStartArgs::from(args), fork_mode)
        }
        AgentStartOperation::Adopt => (
            AgentStartArgs::from(parse_arguments::<AdoptAgentArgs>(&arguments)?),
            None,
        ),
    };
    if matches!(operation, AgentStartOperation::Adopt)
        && !turn.config.multi_agent_v2.enable_thread_adoption
    {
        return Err(FunctionCallError::RespondToModel(
            "Thread adoption is disabled. Set `[features.multi_agent_v2] enable_thread_adoption = true` in config.toml to enable it."
                .to_string(),
        ));
    }
    let is_adoption = matches!(operation, AgentStartOperation::Adopt);
    let adopted_thread_id = if is_adoption {
        Some(args.existing_thread_id.ok_or_else(|| {
            FunctionCallError::RespondToModel(
                "frodex.adopt_agent requires existing_thread_id".to_string(),
            )
        })?)
    } else {
        None
    };
    let message = message_content(args.message)?;
    let message = agent_message_from_tool(message, &source)?;
    let role_name = args
        .agent_type
        .as_deref()
        .map(str::trim)
        .filter(|role| !role.is_empty());

    let (spawned_agent, agent_snapshot, new_agent_path) = if let Some(thread_id) = adopted_thread_id
    {
        let config =
            build_agent_resume_config(turn.as_ref()).map_err(FunctionCallError::RespondToModel)?;
        let spawn_source = thread_spawn_source(
            session.thread_id,
            &turn.session_source,
            next_thread_spawn_depth(&turn.session_source),
            /*agent_role*/ None,
            Some(args.task_name.clone()),
        )?;
        let new_agent_path = spawn_source.get_agent_path().ok_or_else(|| {
            FunctionCallError::RespondToModel(
                "adopted agent is missing a canonical task name".to_string(),
            )
        })?;
        let author = turn
            .session_source
            .get_agent_path()
            .unwrap_or_else(AgentPath::root);
        let communication = message.into_communication(
            author,
            new_agent_path.clone(),
            MessageDeliveryMode::TriggerTurn,
        );
        let context = AgentCommunicationContext {
            kind: AgentCommunicationKind::Spawn,
            sender_thread_id: session.thread_id,
            source_tool_call_id: message_source_tool_call_id(&session, &call_id),
        };
        let spawned_agent = Box::pin(
            session
                .services
                .local_agent_runtime
                .control(session.session_id())
                .adopt_agent_with_communication(
                    config,
                    thread_id,
                    communication,
                    context,
                    spawn_source,
                    crate::TurnStartOptions {
                        parent_turn_id: Some(turn.sub_id.clone()),
                        root_turn_id: turn.turn_metadata_state.root_turn_id(),
                        turn_trigger: turn.turn_metadata_state.current_turn_trigger(),
                        cyber_access_program: turn.cyber_access_program,
                        ..Default::default()
                    },
                ),
        )
        .await
        .map_err(|err| {
            record_collab_spawn_failure(
                &turn.session_telemetry,
                turn.config.apps_mcp_product_sku.as_deref(),
                &err,
                &call_id,
                &turn.sub_id,
                fork_mode.as_ref(),
                turn.multi_agent_version,
            );
            collab_spawn_error(err)
        })?;
        let agent_snapshot = session
            .services
            .local_agent_runtime
            .control(session.session_id())
            .inspect_agent(spawned_agent.thread_id)
            .await
            .ok()
            .and_then(|agent| match agent {
                AgentInfo::Loaded { config, .. } => Some(*config),
                AgentInfo::Unloaded(_) => None,
            });
        (spawned_agent, agent_snapshot, new_agent_path)
    } else {
        let spawned = crate::thread_spawn::spawn(
            &session,
            &step_context,
            &call_id,
            ThreadSpawnRequest {
                task_name: args.task_name,
                message,
                fork_mode: fork_mode.clone(),
                agent_type: args.agent_type.clone(),
                model: args.model,
                reasoning_effort: args.reasoning_effort,
                service_tier: args.service_tier,
            },
            args.environment_ids,
        )
        .await
        .map_err(|err| match err {
            ThreadSpawnError::Preparation(message) => FunctionCallError::RespondToModel(message),
            ThreadSpawnError::Backend(err) => {
                record_collab_spawn_failure(
                    &turn.session_telemetry,
                    turn.config.apps_mcp_product_sku.as_deref(),
                    &err,
                    &call_id,
                    &turn.sub_id,
                    fork_mode.as_ref(),
                    turn.multi_agent_version,
                );
                collab_spawn_error(err)
            }
        })?;
        (spawned.agent, Some(spawned.config), spawned.task_name)
    };
    let new_thread_id = spawned_agent.thread_id;
    let agent_status = spawned_agent.status;
    let nickname = agent_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.session_source.get_nickname())
        .or(spawned_agent.metadata.agent_nickname);
    emit_sub_agent_activity(
        &session,
        turn,
        SubAgentActivityItem {
            model: agent_snapshot
                .as_ref()
                .map(|snapshot| snapshot.model.clone()),
            reasoning_effort: agent_snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.reasoning_effort.clone()),
            id: call_id.into(),
            agent_thread_id: new_thread_id,
            agent_path: new_agent_path.clone(),
            kind: SubAgentActivityKind::Started,
        },
    )
    .await;
    let role_tag = role_name.unwrap_or(DEFAULT_ROLE_NAME);
    turn.session_telemetry.counter(
        "codex.multi_agent.spawn",
        /*inc*/ 1,
        &[("role", role_tag), ("version", "v2")],
    );
    let task_name = String::from(new_agent_path);

    let hide_agent_metadata = turn.config.multi_agent_v2.hide_spawn_agent_metadata;
    let output = if hide_agent_metadata {
        SpawnAgentResult::HiddenMetadata { task_name }
    } else {
        SpawnAgentResult::WithNickname {
            task_name,
            nickname,
        }
    };
    Ok((output, new_thread_id, agent_status, agent_snapshot))
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

impl CoreToolRuntime for AdoptHandler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnAgentArgs {
    message: String,
    task_name: String,
    agent_type: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<ReasoningEffort>,
    service_tier: Option<String>,
    #[serde(default, deserialize_with = "deserialize_environment_ids")]
    environment_ids: Option<Vec<String>>,
    fork_turns: Option<String>,
    fork_context: Option<bool>,
}

// Reject explicit null instead of silently falling back to unrestricted inheritance.
fn deserialize_environment_ids<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

impl SpawnAgentArgs {
    fn fork_mode(&self) -> Result<Option<SpawnAgentForkMode>, FunctionCallError> {
        if self.fork_context.is_some() {
            return Err(FunctionCallError::RespondToModel(
                "fork_context is not supported in MultiAgentV2; use fork_turns instead".to_string(),
            ));
        }

        let fork_turns = self
            .fork_turns
            .as_deref()
            .map(str::trim)
            .filter(|fork_turns| !fork_turns.is_empty())
            .unwrap_or("all");

        if fork_turns.eq_ignore_ascii_case("none") {
            return Ok(None);
        }
        // Accept legacy turn counts without limiting the inherited history.
        if fork_turns.eq_ignore_ascii_case("all") || fork_turns.parse::<NonZeroUsize>().is_ok() {
            return Ok(Some(SpawnAgentForkMode::FullHistory));
        }

        Err(FunctionCallError::RespondToModel(
            "fork_turns must be `none` or `all`".to_string(),
        ))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdoptAgentArgs {
    message: String,
    task_name: String,
    existing_thread_id: ThreadId,
}

/// Normalized arguments shared by spawn and ownership-transfer execution.
struct AgentStartArgs {
    message: String,
    task_name: String,
    existing_thread_id: Option<ThreadId>,
    environment_ids: Option<Vec<String>>,
    agent_type: Option<String>,
    model: Option<String>,
    reasoning_effort: Option<ReasoningEffort>,
    service_tier: Option<String>,
}

impl From<SpawnAgentArgs> for AgentStartArgs {
    fn from(args: SpawnAgentArgs) -> Self {
        Self {
            message: args.message,
            task_name: args.task_name,
            existing_thread_id: None,
            environment_ids: args.environment_ids,
            agent_type: args.agent_type,
            model: args.model,
            reasoning_effort: args.reasoning_effort,
            service_tier: args.service_tier,
        }
    }
}

impl From<AdoptAgentArgs> for AgentStartArgs {
    fn from(args: AdoptAgentArgs) -> Self {
        Self {
            message: args.message,
            task_name: args.task_name,
            existing_thread_id: Some(args.existing_thread_id),
            environment_ids: None,
            agent_type: None,
            model: None,
            reasoning_effort: None,
            service_tier: None,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum SpawnAgentResult {
    WithNickname {
        task_name: String,
        nickname: Option<String>,
    },
    HiddenMetadata {
        task_name: String,
    },
}

impl ToolOutput for SpawnAgentResult {
    fn log_output(&self) -> String {
        tool_output_json_text(self, "spawn_agent")
    }

    fn success_for_logging(&self) -> bool {
        true
    }

    fn to_response_item(&self, call_id: &str, payload: &ToolPayload) -> ResponseInputItem {
        tool_output_response_item(call_id, payload, self, Some(true), "spawn_agent")
    }

    fn code_mode_result(&self, _payload: &ToolPayload) -> CodeModeToolResult {
        tool_output_code_mode_result(self, "spawn_agent")
    }
}

#[cfg(test)]
mod tests {
    use super::AdoptAgentArgs;
    use codex_protocol::ThreadId;
    use serde_json::json;

    #[test]
    fn adoption_rejects_spawn_configuration_fields() {
        let arguments = json!({
            "message": "Continue the existing task.",
            "task_name": "existing_task",
            "existing_thread_id": ThreadId::new().to_string(),
        });
        serde_json::from_value::<AdoptAgentArgs>(arguments.clone())
            .expect("adoption accepts only its existing-thread contract");

        for (field, value) in [
            ("service_tier", json!("priority")),
            ("model", json!("model-override")),
            ("reasoning_effort", json!("high")),
            ("agent_type", json!("explorer")),
            ("fork_turns", json!("all")),
            ("fork_context", json!(true)),
        ] {
            let mut arguments = arguments.clone();
            arguments[field] = value;
            let error = serde_json::from_value::<AdoptAgentArgs>(arguments)
                .expect_err("adoption must not accept spawn configuration overrides");
            assert!(
                error
                    .to_string()
                    .contains(&format!("unknown field `{field}`"))
            );
        }
    }
}
