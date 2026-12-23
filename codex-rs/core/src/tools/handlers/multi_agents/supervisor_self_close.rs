use super::*;
use crate::agent::helper_daybreak::turn::explicit_program_for_agent;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::agent_communication::SamplingPredecessor;
use crate::tools::handlers::multi_agents_spec::create_supervisor_close_self_tool;
use crate::tools::handlers::multi_agents_spec::create_supervisor_tools_namespace;
use codex_protocol::AgentPath;
use codex_protocol::protocol::InterAgentCommunication;
use codex_tools::ToolSpec;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::namespaced("supervisor", "close_self")
    }

    fn spec(&self) -> ToolSpec {
        create_supervisor_tools_namespace(vec![create_supervisor_close_self_tool()])
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            handle_close_self(invocation)
                .await
                .map(SupervisorSelfCloseResult::into_output)
        })
    }
}

async fn handle_close_self(
    invocation: ToolInvocation,
) -> Result<SupervisorSelfCloseResult, FunctionCallError> {
    let ToolInvocation {
        session,
        step_context,
        payload,
        call_id,
        ..
    } = invocation;
    let turn = step_context.turn.clone();
    let arguments = function_arguments(payload)?;
    let args: SupervisorSelfCloseArgs = parse_arguments(&arguments)?;
    let local_agent_control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    let Some(parent_thread_id) = local_agent_control
        .goal_supervisor_parent_for_helper(session.thread_id)
        .await
    else {
        return Err(FunctionCallError::RespondToModel(
            "supervisor.close_self is only available in goal supervisor check-in threads."
                .to_string(),
        ));
    };
    let state = local_agent_control
        .upgrade_for_tools()
        .map_err(|err| FunctionCallError::RespondToModel(err.to_string()))?;
    let parent_thread = state
        .get_thread(parent_thread_id)
        .await
        .map_err(|err| collab_agent_error(parent_thread_id, err))?;
    let message = args.message.filter(|message| !message.trim().is_empty());
    let agent_paths = if message.is_some() {
        let receiver_agent = local_agent_control
            .get_agent_metadata(parent_thread_id)
            .unwrap_or_default();
        let receiver_agent_path = receiver_agent.agent_path.unwrap_or_else(AgentPath::root);
        let sender_agent_path = session
            .session_source()
            .await
            .get_agent_path()
            .unwrap_or_else(AgentPath::root);
        Some((sender_agent_path, receiver_agent_path))
    } else {
        None
    };
    let goal =
        crate::goal_supervisor::complete_supervised_goal(&parent_thread.session, session.thread_id)
            .await
            .map_err(|err| {
                FunctionCallError::RespondToModel(format!("close_self failed: {err}"))
            })?;
    if goal.is_some()
        && let Some(message) = message
        && let Some((sender_agent_path, receiver_agent_path)) = agent_paths
    {
        let communication = InterAgentCommunication::new(
            sender_agent_path,
            receiver_agent_path,
            Vec::new(),
            message,
            /*trigger_turn*/ true,
        );
        let context = AgentCommunicationContext {
            kind: AgentCommunicationKind::Result,
            sender_thread_id: session.thread_id,
            source_tool_call_id: message_source_tool_call_id(&session, &call_id),
            predecessor: Some(SamplingPredecessor(
                step_context.source_response_id.get().cloned(),
            )),
        };
        local_agent_control
            .send_inter_agent_communication(
                parent_thread_id,
                communication,
                context,
                crate::TurnStartOptions {
                    parent_turn_id: Some(turn.sub_id.clone()),
                    root_turn_id: turn.turn_metadata_state.root_turn_id(),
                    turn_trigger: turn.turn_metadata_state.current_turn_trigger(),
                    cyber_access_program: explicit_program_for_agent(&turn),
                    ..Default::default()
                },
            )
            .await
            .map_err(|err| collab_agent_error(parent_thread_id, err))?;
    }
    Ok(SupervisorSelfCloseResult {
        completed: goal.is_some(),
    })
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
struct SupervisorSelfCloseArgs {
    message: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SupervisorSelfCloseResult {
    completed: bool,
}

impl SupervisorSelfCloseResult {
    fn into_output(self) -> Box<dyn ToolOutput> {
        agent_tool_output_with_terminal("close_self", self, /*terminal_no_response*/ true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_self_result_ends_the_supervisor_turn() {
        let result = SupervisorSelfCloseResult { completed: true };

        assert!(result.into_output().terminal_no_response());
    }
}
