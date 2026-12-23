use super::*;
use crate::TurnStartOptions;
use crate::agent::api::AgentInput;
use crate::agent::api::AgentTarget;
use crate::agent::api::SendRequest;
use crate::agent::child_config::build_agent_resume_config;
use crate::agent::helper_daybreak::turn::explicit_program_for_agent;
use crate::agent::types::AgentMessage;
use crate::agent::types::MessageDeliveryMode;
use crate::tools::context::ToolCallSource;
use crate::tools::handlers::multi_agents_spec::create_supervisor_followup_parent_tool;
use crate::tools::handlers::multi_agents_spec::create_supervisor_tools_namespace;
use codex_tools::ToolSpec;

/// Delivers a Goal Supervisor result without extending `collaboration.*`.
pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::namespaced("supervisor", "followup_parent")
    }

    fn spec(&self) -> ToolSpec {
        create_supervisor_tools_namespace(vec![create_supervisor_followup_parent_tool()])
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            handle_followup_parent(invocation)
                .await
                .map(SupervisorFollowupParentResult::into_output)
        })
    }
}

async fn handle_followup_parent(
    invocation: ToolInvocation,
) -> Result<SupervisorFollowupParentResult, FunctionCallError> {
    let ToolInvocation {
        session,
        step_context,
        payload,
        call_id,
        source,
        ..
    } = invocation;
    let turn = step_context.turn.clone();
    let arguments = function_arguments(payload)?;
    let args: SupervisorFollowupParentArgs = parse_arguments(&arguments)?;
    if args.message.trim().is_empty() {
        return Err(FunctionCallError::RespondToModel(
            "Empty message can't be sent to the supervised parent".to_string(),
        ));
    }
    let message = plaintext_followup_message(args.message, &source)?;
    let local_agent_control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    let Some(parent_thread_id) = local_agent_control
        .goal_supervisor_parent_for_helper(session.thread_id)
        .await
    else {
        return Err(FunctionCallError::RespondToModel(
            "supervisor.followup_parent is only available in goal supervisor check-in threads."
                .to_string(),
        ));
    };
    let resume_config =
        build_agent_resume_config(&turn).map_err(FunctionCallError::RespondToModel)?;
    local_agent_control
        .send_goal_supervisor_parent(SendRequest {
            caller: session.thread_id,
            target: AgentTarget::Id(parent_thread_id),
            resume_config,
            input: AgentInput::Message {
                message,
                mode: MessageDeliveryMode::TriggerTurn,
                source_response_id: step_context.source_response_id.get().cloned(),
                source_tool_call_id: message_source_tool_call_id(&session, &call_id),
            },
            start_options: TurnStartOptions {
                parent_turn_id: Some(turn.sub_id.clone()),
                root_turn_id: turn.turn_metadata_state.root_turn_id(),
                turn_trigger: turn.turn_metadata_state.current_turn_trigger(),
                cyber_access_program: explicit_program_for_agent(&turn),
                ..Default::default()
            },
        })
        .await
        .map_err(|err| collab_agent_error(parent_thread_id, err))?;
    // The authenticated send records the accepted follow-up before the helper can retire.
    let delivered = local_agent_control
        .finish_goal_supervisor_helper_after_followup(session.thread_id)
        .await;
    if !delivered {
        return Err(FunctionCallError::RespondToModel(
            "The parent received the follow-up, but the goal supervisor check-in did not finish."
                .to_string(),
        ));
    }

    Ok(SupervisorFollowupParentResult { delivered })
}

/// Reject encrypted direct arguments before the controller can construct or deliver a message.
fn plaintext_followup_message(
    message: String,
    source: &ToolCallSource,
) -> Result<AgentMessage, FunctionCallError> {
    match source {
        ToolCallSource::DirectPlaintextMessage | ToolCallSource::CodeMode { .. } => {}
        ToolCallSource::Direct => {
            return Err(FunctionCallError::RespondToModel(
                "supervisor.followup_parent does not accept encrypted direct arguments."
                    .to_string(),
            ));
        }
    }
    Ok(AgentMessage::Plaintext(message))
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

/// Plaintext follow-up supplied by a goal supervisor for its authenticated direct parent.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SupervisorFollowupParentArgs {
    message: String,
}

/// Confirms accepted delivery and successful retirement of the supervisor helper.
#[derive(Debug, Serialize)]
struct SupervisorFollowupParentResult {
    delivered: bool,
}

impl SupervisorFollowupParentResult {
    fn into_output(self) -> Box<dyn ToolOutput> {
        let terminal_no_response = self.delivered;
        agent_tool_output_with_terminal("followup_parent", self, terminal_no_response)
    }
}

#[cfg(test)]
#[path = "supervisor_followup_parent_tests.rs"]
mod tests;
