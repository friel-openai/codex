use super::*;
use crate::agent::child_config::build_agent_resume_config;
use crate::agent::control::AgentInputDelivery;
use crate::agent::control::render_input_preview;
use crate::agent::helper_daybreak::turn::explicit_program_for_agent;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::tools::handlers::multi_agents_spec::create_send_input_tool_v1;
use codex_protocol::AgentPath;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::SessionSource;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::protocol::Op;
use codex_tools::ToolSpec;
use codex_user_input::ResolvedUserInput;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::namespaced(MULTI_AGENT_V1_NAMESPACE, "send_input")
    }

    fn spec(&self) -> ToolSpec {
        create_send_input_tool_v1()
    }

    fn search_info(&self) -> Option<ToolSearchInfo> {
        multi_agent_tool_search_info(
            "send_input send message existing agent subagent follow up interrupt redirect queue target",
            self.spec(),
        )
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(self.handle_call(invocation))
    }
}

impl Handler {
    async fn handle_call(
        &self,
        invocation: ToolInvocation,
    ) -> Result<Box<dyn crate::tools::context::ToolOutput>, FunctionCallError> {
        let ToolInvocation {
            session,
            step_context,
            environments,
            payload,
            call_id,
            ..
        } = invocation;
        let turn = step_context.turn.clone();
        let arguments = function_arguments(payload)?;
        let args: SendInputArgs = parse_arguments(&arguments)?;
        let receiver_thread_id = parse_agent_id_target(&args.target)?;
        let message = args.message.clone();
        let items = args.items.clone();
        let input_items = parse_collab_input(args.message, args.items)?;
        let prompt = render_input_preview(&input_items);
        let mut resolved_items = Vec::with_capacity(input_items.len());
        for item in input_items {
            let resolved = ResolvedUserInput::resolve_in_executor(item, || {
                delegated_media_source(&step_context, &environments)
            })
            .await
            .map_err(FunctionCallError::RespondToModel)?;
            resolved_items.push(resolved);
        }
        let local_agent_control = session
            .services
            .local_agent_runtime
            .control(session.session_id());
        let receiver_agent = local_agent_control.get_agent_metadata(receiver_thread_id);
        local_agent_control
            .ensure_agent_in_session(receiver_thread_id)
            .await
            .map_err(|err| collab_agent_error(receiver_thread_id, err))?;
        let resume_config = receiver_agent
            .as_ref()
            .map(|_| build_agent_resume_config(turn.as_ref()))
            .transpose()
            .map_err(FunctionCallError::RespondToModel)?;
        let receiver_agent = receiver_agent.unwrap_or_default();
        if args.interrupt && resume_config.is_none() {
            let thread = local_agent_control.owned_live_thread(receiver_thread_id).await
                .map_err(|err| collab_agent_error(receiver_thread_id, err))?;
            local_agent_control
                .interrupt_thread(&thread, Op::Interrupt)
                .await
                .map_err(|err| collab_agent_error(receiver_thread_id, err))?;
        }
        session
            .emit_turn_item_started(
                &turn,
                &TurnItem::CollabAgentToolCall(CollabAgentToolCallItem {
                    id: call_id.to_string(),
                    tool: CollabAgentTool::SendInput,
                    status: CollabAgentToolCallStatus::InProgress,
                    sender_thread_id: session.thread_id,
                    receiver_thread_ids: vec![receiver_thread_id],
                    receiver_agents: Vec::new(),
                    prompt: Some(prompt.clone()),
                    model: None,
                    reasoning_effort: None,
                    agents_states: Default::default(),
                }),
            )
            .await;
        let sender_is_subagent = matches!(&turn.session_source, SessionSource::SubAgent(_));
        let communication = match (sender_is_subagent, message, items) {
            (true, Some(message), None) => {
                let sender_path = turn
                    .session_source
                    .get_agent_path()
                    .or_else(|| {
                        local_agent_control
                            .get_agent_metadata(session.thread_id)
                            .and_then(|metadata| metadata.agent_path)
                    })
                    .unwrap_or_else(|| fallback_agent_path(session.thread_id));
                let receiver_path = receiver_agent
                    .agent_path
                    .clone()
                    .unwrap_or_else(|| fallback_agent_path(receiver_thread_id));
                Some(InterAgentCommunication::new(
                    sender_path,
                    receiver_path,
                    Vec::new(),
                    message,
                    /*trigger_turn*/ true,
                ))
            }
            _ => None,
        };
        let context = AgentCommunicationContext {
            kind: AgentCommunicationKind::Followup,
            sender_thread_id: session.thread_id,
            source_tool_call_id: message_source_tool_call_id(&session, &call_id),
            // Legacy send_input can use synthetic paths that do not establish parentage.
            predecessor: None,
        };
        let delivery = if args.interrupt {
            AgentInputDelivery::Interrupt
        } else {
            AgentInputDelivery::Queue
        };
        let start_options = crate::TurnStartOptions {
            parent_turn_id: Some(turn.sub_id.clone()),
            root_turn_id: turn.turn_metadata_state.root_turn_id(),
            turn_trigger: turn.turn_metadata_state.current_turn_trigger(),
            cyber_access_program: explicit_program_for_agent(&turn),
            ..Default::default()
        };
        let result = match (resume_config, communication) {
            (Some(resume_config), Some(communication)) => {
                local_agent_control
                    .deliver_inter_agent_communication_to_agent(
                        resume_config,
                        receiver_thread_id,
                        communication,
                        context,
                        delivery,
                        start_options,
                    )
                    .await
            }
            (Some(resume_config), None) => {
                local_agent_control
                    .deliver_input_to_agent(
                        resume_config,
                        receiver_thread_id,
                        resolved_items,
                        delivery,
                        start_options,
                    )
                    .await
            }
            (None, Some(communication)) => {
                local_agent_control
                    .send_inter_agent_communication(
                        receiver_thread_id,
                        communication,
                        context,
                        start_options,
                    )
                    .await
            }
            (None, None) => {
                local_agent_control
                    .send_input(receiver_thread_id, resolved_items, start_options)
                    .await
            }
        };
        let status = if result.as_ref().is_err_and(|err| matches!(err.details(), CodexErrorDetails::InternalAgentDied)) {
            AgentStatus::NotFound
        } else if let Ok(thread) = local_agent_control.owned_live_thread(receiver_thread_id).await {
            thread.agent_status().await
        } else {
            AgentStatus::NotFound
        };
        session
            .emit_turn_item_completed(
                &turn,
                TurnItem::CollabAgentToolCall(CollabAgentToolCallItem {
                    id: call_id.into(),
                    tool: CollabAgentTool::SendInput,
                    status: collab_tool_call_status(&status, Some(receiver_thread_id)),
                    sender_thread_id: session.thread_id,
                    receiver_thread_ids: vec![receiver_thread_id],
                    receiver_agents: vec![CollabAgentRef {
                        thread_id: receiver_thread_id,
                        agent_nickname: receiver_agent.agent_nickname,
                        agent_role: receiver_agent.agent_role,
                    }],
                    prompt: Some(prompt),
                    model: None,
                    reasoning_effort: None,
                    agents_states: [(receiver_thread_id, status)].into_iter().collect(),
                }),
            )
            .await;
        let submission_id = result.map_err(|err| collab_agent_error(receiver_thread_id, err))?;

        Ok(agent_tool_output(
            "send_input",
            SendInputResult { submission_id },
        ))
    }
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

fn fallback_agent_path(thread_id: ThreadId) -> AgentPath {
    let name = format!("thread_{}", thread_id.to_string().replace('-', "_"));
    AgentPath::root()
        .join(&name)
        .unwrap_or_else(|_| AgentPath::root())
}

#[derive(Debug, Deserialize)]
struct SendInputArgs {
    target: String,
    message: Option<String>,
    items: Option<Vec<UserInput>>,
    #[serde(default)]
    interrupt: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct SendInputResult {
    submission_id: String,
}
