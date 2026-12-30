use super::*;
use crate::agent::SupervisorParentCompactionResult;
use crate::tools::handlers::multi_agents_spec::create_supervisor_compact_parent_context_tool;
use crate::tools::handlers::multi_agents_spec::create_supervisor_tools_namespace;
use codex_tools::ToolSpec;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::namespaced("supervisor", "compact_parent_context")
    }

    fn spec(&self) -> ToolSpec {
        create_supervisor_tools_namespace(vec![create_supervisor_compact_parent_context_tool()])
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            handle_compact_parent_context(invocation)
                .await
                .map(CompactParentContextResult::into_output)
        })
    }
}

async fn handle_compact_parent_context(
    invocation: ToolInvocation,
) -> Result<CompactParentContextResult, FunctionCallError> {
    let ToolInvocation {
        session, payload, ..
    } = invocation;
    let arguments = function_arguments(payload)?;
    let args: CompactParentContextArgs = parse_arguments(&arguments)?;
    let _ = (args.reason, args.evidence);
    let local_agent_control = session
        .services
        .local_agent_runtime
        .control(session.session_id());
    let result = local_agent_control
        .compact_parent_for_goal_supervisor_helper(session.thread_id)
        .await
        .map_err(|err| {
            FunctionCallError::RespondToModel(format!("compact_parent_context failed: {err}"))
        })?;
    if !matches!(
        &result,
        SupervisorParentCompactionResult::NotSupervisorHelper
    ) {
        let _ = local_agent_control
            .finish_goal_supervisor_helper(session.thread_id)
            .await;
    }
    Ok(CompactParentContextResult::from(result))
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
struct CompactParentContextArgs {
    reason: Option<String>,
    evidence: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct CompactParentContextResult {
    kind: &'static str,
    parent_thread_id: Option<String>,
    submission_id: Option<String>,
}

impl From<SupervisorParentCompactionResult> for CompactParentContextResult {
    fn from(value: SupervisorParentCompactionResult) -> Self {
        match value {
            SupervisorParentCompactionResult::NotSupervisorHelper => Self {
                kind: "not_supervisor_helper",
                parent_thread_id: None,
                submission_id: None,
            },
            SupervisorParentCompactionResult::ParentBusy { parent_thread_id } => Self {
                kind: "parent_busy",
                parent_thread_id: Some(parent_thread_id.to_string()),
                submission_id: None,
            },
            SupervisorParentCompactionResult::Submitted {
                parent_thread_id,
                submission_id,
            } => Self {
                kind: "submitted",
                parent_thread_id: Some(parent_thread_id.to_string()),
                submission_id: Some(submission_id),
            },
        }
    }
}

impl CompactParentContextResult {
    fn into_output(self) -> Box<dyn ToolOutput> {
        let terminal_no_response = self.kind != "not_supervisor_helper";
        agent_tool_output_with_terminal("compact_parent_context", self, terminal_no_response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submitted_compaction_ends_the_supervisor_turn() {
        let result = CompactParentContextResult {
            kind: "submitted",
            parent_thread_id: Some("parent".to_string()),
            submission_id: Some("submission".to_string()),
        };

        assert!(result.into_output().terminal_no_response());
    }

    #[test]
    fn rejected_non_supervisor_compaction_keeps_the_turn_active() {
        let result = CompactParentContextResult {
            kind: "not_supervisor_helper",
            parent_thread_id: None,
            submission_id: None,
        };

        assert!(!result.into_output().terminal_no_response());
    }
}
