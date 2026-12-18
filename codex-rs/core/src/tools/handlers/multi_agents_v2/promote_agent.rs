use super::*;
use crate::tools::handlers::multi_agents_spec::create_promote_agent_tool;
use codex_protocol::ThreadId;
use codex_tools::ToolSpec;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("promote_agent")
    }

    fn spec(&self) -> ToolSpec {
        create_promote_agent_tool()
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let result = handle_promote_agent(invocation).await?;
            Ok(agent_tool_output("promote_agent", result))
        })
    }
}

async fn handle_promote_agent(
    invocation: ToolInvocation,
) -> Result<PromoteAgentResult, FunctionCallError> {
    let ToolInvocation {
        session,
        step_context,
        payload,
        ..
    } = invocation;
    let turn = step_context.turn.clone();
    if !turn.config.multi_agent_v2.enable_thread_adoption {
        return Err(FunctionCallError::RespondToModel(
            "Thread adoption is disabled. Set `[features.multi_agent_v2] enable_thread_adoption = true` in config.toml to enable it."
                .to_string(),
        ));
    }
    let arguments = function_arguments(payload)?;
    let args: PromoteAgentArgs = parse_arguments(&arguments)?;
    let thread_id = resolve_agent_target(&session, &turn, &args.target).await?;
    let thread_id = session
        .services
        .local_agent_runtime
        .control(session.session_id())
        .promote_agent(thread_id)
        .await
        .map_err(|err| collab_agent_error(thread_id, err))?;
    Ok(PromoteAgentResult { thread_id })
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PromoteAgentArgs {
    target: String,
}

#[derive(Debug, Serialize)]
struct PromoteAgentResult {
    thread_id: ThreadId,
}
