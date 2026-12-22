use super::*;
use crate::tools::handlers::multi_agents_spec::create_supervisor_snooze_tool;
use crate::tools::handlers::multi_agents_spec::create_supervisor_tools_namespace;
use codex_tools::ToolSpec;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::namespaced("supervisor", "snooze")
    }

    fn spec(&self) -> ToolSpec {
        create_supervisor_tools_namespace(vec![create_supervisor_snooze_tool()])
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            handle_snooze(invocation)
                .await
                .map(SupervisorSnoozeResult::into_output)
        })
    }
}

async fn handle_snooze(
    invocation: ToolInvocation,
) -> Result<SupervisorSnoozeResult, FunctionCallError> {
    let ToolInvocation {
        session, payload, ..
    } = invocation;
    let arguments = function_arguments(payload)?;
    let args: SupervisorSnoozeArgs = parse_arguments(&arguments)?;
    let Some(delay_seconds) = session
        .services
        .local_agent_runtime
        .control(session.session_id())
        .snooze_goal_supervisor_helper(
            session.thread_id,
            args.delay_seconds,
            args.reason.as_deref(),
        )
        .await
    else {
        return Err(FunctionCallError::RespondToModel(
            "supervisor.snooze is only available in goal supervisor check-in threads.".to_string(),
        ));
    };
    Ok(SupervisorSnoozeResult { delay_seconds })
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
struct SupervisorSnoozeArgs {
    delay_seconds: u64,
    reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SupervisorSnoozeResult {
    delay_seconds: u64,
}

impl SupervisorSnoozeResult {
    fn into_output(self) -> Box<dyn ToolOutput> {
        agent_tool_output_with_terminal("snooze", self, /*terminal_no_response*/ true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snooze_result_ends_the_supervisor_turn() {
        let result = SupervisorSnoozeResult { delay_seconds: 60 };

        assert!(result.into_output().terminal_no_response());
    }
}
