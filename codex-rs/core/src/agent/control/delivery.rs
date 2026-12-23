//! Converts agent messages into attributed input while preserving their wake mode.

use super::AgentInputDelivery;
use super::LocalAgentControl;
use crate::agent::api::AgentInput;
use crate::agent::api::DeliveryReceipt;
use crate::agent::api::SendRequest;
use crate::agent::types::AgentMessage;
use crate::agent::types::AgentMetadata;
use crate::agent::types::MessageDeliveryMode;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::agent_communication::SamplingPredecessor;
use crate::context::ContextualUserFragment;
use crate::context::InterAgentMessage;
use crate::context::InterAgentMessageType;
use codex_protocol::AgentPath;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::protocol::InterAgentCommunication;

impl AgentMessage {
    pub(crate) fn into_communication(
        self,
        author: AgentPath,
        recipient: AgentPath,
        mode: MessageDeliveryMode,
    ) -> InterAgentCommunication {
        let (trigger_turn, message_type) = match mode {
            MessageDeliveryMode::QueueOnly => (false, InterAgentMessageType::Message),
            MessageDeliveryMode::WakeWorker => {
                (!recipient.is_root(), InterAgentMessageType::Message)
            }
            MessageDeliveryMode::TriggerTurn => (true, InterAgentMessageType::NewTask),
        };
        match self {
            Self::Encrypted(message) => InterAgentCommunication::new_encrypted(
                author,
                recipient,
                Vec::new(),
                message,
                trigger_turn,
            ),
            Self::Plaintext(message) => {
                let content = InterAgentMessage::new(
                    message_type,
                    recipient.clone(),
                    author.clone(),
                    message,
                )
                .render()
                .into_text()
                .unwrap_or_default();
                InterAgentCommunication::new(author, recipient, Vec::new(), content, trigger_turn)
            }
        }
    }
}

impl LocalAgentControl {
    #[cfg(test)]
    pub(crate) fn unregister_goal_supervisor_parent_for_test(
        &self,
        parent_thread_id: codex_protocol::ThreadId,
    ) {
        // Model a scheduler-loaded parent without agent registration, keeping its runtime alive.
        self.runtime
            .registry
            .release_spawned_thread(parent_thread_id);
    }

    /// Resolves and delivers captured input, restoring an evicted runtime when necessary.
    pub(crate) async fn send(&self, request: SendRequest) -> CodexResult<DeliveryReceipt> {
        self.send_inner(request, /*supervisor_parent*/ false).await
    }

    /// Only a live goal helper can wake its direct parent, including a root parent.
    pub(crate) async fn send_goal_supervisor_parent(
        &self,
        request: SendRequest,
    ) -> CodexResult<DeliveryReceipt> {
        let state = self.upgrade()?;
        let helper = state.get_thread(request.caller).await?;
        let target = self.resolve_target(request.caller, &request.target).await?;
        if !helper.is_running()
            || !std::sync::Arc::ptr_eq(
                &self.runtime.registry,
                &helper.session.services.local_agent_runtime.registry,
            )
            || !crate::goal_supervisor::is_goal_supervisor_helper_source(&helper.session_source)
            || helper.session_source.parent_thread_id() != Some(target)
            || !matches!(
                &request.input,
                AgentInput::Message {
                    mode: MessageDeliveryMode::TriggerTurn,
                    ..
                }
            )
        {
            return Err(CodexErr::UnsupportedOperation(
                "Only a goal supervisor helper can follow up with its direct parent".to_string(),
            ));
        }
        self.send_inner(request, /*supervisor_parent*/ true).await
    }

    async fn send_inner(
        &self,
        request: SendRequest,
        supervisor_parent: bool,
    ) -> CodexResult<DeliveryReceipt> {
        let SendRequest {
            caller,
            target,
            resume_config,
            input,
            mut start_options,
        } = request;
        let target = self.resolve_target(caller, &target).await?;
        let (metadata, submission_id) = match input {
            AgentInput::UserInput(input) => {
                let mut receiver = self.get_agent_metadata(target);
                if receiver.is_none() {
                    match self.upgrade()?.get_thread(target).await {
                        // Direct user input can target a loaded thread without agent registration.
                        Ok(_) => {}
                        Err(err)
                            if matches!(err.details(), CodexErrorDetails::ThreadNotFound(_)) =>
                        {
                            receiver =
                                Some(self.ensure_open_agent_known_by_id(caller, target).await?);
                        }
                        Err(err) => return Err(err),
                    }
                }
                let submission_id = if receiver.is_some() {
                    self.deliver_input_to_agent(
                        resume_config,
                        target,
                        input,
                        AgentInputDelivery::Queue,
                        start_options,
                    )
                    .await?
                } else {
                    self.send_input(target, input, start_options).await?
                };
                (receiver.unwrap_or_default(), submission_id)
            }
            AgentInput::Message {
                message,
                mode,
                source_tool_call_id,
                source_response_id,
            } => {
                let registered_receiver = match self.get_agent_metadata(target) {
                    Some(receiver) => Some(receiver),
                    None if supervisor_parent => None,
                    None => Some(self.ensure_open_agent_known_by_id(caller, target).await?),
                };
                let receiver_is_registered = registered_receiver.is_some();
                let mut receiver = match registered_receiver {
                    Some(receiver) => receiver,
                    None if supervisor_parent => AgentMetadata {
                        agent_id: Some(target),
                        ..Default::default()
                    },
                    None => return Err(CodexErr::ThreadNotFound(target)),
                };
                if supervisor_parent && receiver.agent_path.is_none() {
                    let parent = self.upgrade()?.get_thread(target).await?;
                    receiver.agent_path = Some(
                        parent
                            .session_source
                            .get_agent_path()
                            .unwrap_or_else(AgentPath::root),
                    );
                }
                let author = self.ensure_agent_known(caller)?.agent_path;
                if mode == MessageDeliveryMode::TriggerTurn
                    && receiver.agent_path.as_ref().is_some_and(AgentPath::is_root)
                    && !supervisor_parent
                {
                    return Err(CodexErr::UnsupportedOperation(
                        "Follow-up tasks can't target the root agent".to_string(),
                    ));
                }
                let receiver_path = receiver.agent_path.clone().ok_or_else(|| {
                    CodexErr::UnsupportedOperation(
                        "target agent is missing an agent_path".to_string(),
                    )
                })?;
                // The display fallback for an unknown author is not evidence of a parent dispatch.
                let parent_dispatch = mode != MessageDeliveryMode::QueueOnly
                    && receiver_path
                        .rsplit_once('/')
                        .is_some_and(|(parent, _)| author.as_deref() == Some(parent));
                let author = author.unwrap_or_else(AgentPath::root);
                let communication = message.into_communication(author, receiver_path, mode);
                let delivered_parent_message = supervisor_parent.then(|| communication.clone());
                if !communication.trigger_turn {
                    start_options.parent_turn_id = None;
                }
                // A queued report contributes a predecessor without waking the parent.
                let parent_report = mode != MessageDeliveryMode::TriggerTurn
                    && communication
                        .author
                        .rsplit_once('/')
                        .is_some_and(|(parent, _)| parent == communication.recipient.as_str());
                let kind = match mode {
                    MessageDeliveryMode::WakeWorker if parent_report => {
                        AgentCommunicationKind::ParentMessage
                    }
                    MessageDeliveryMode::QueueOnly | MessageDeliveryMode::WakeWorker => {
                        AgentCommunicationKind::Message
                    }
                    MessageDeliveryMode::TriggerTurn => AgentCommunicationKind::Followup,
                };
                let context = AgentCommunicationContext {
                    kind,
                    sender_thread_id: caller,
                    source_tool_call_id,
                    // The supervisor authenticates its direct parent before requesting a turn.
                    predecessor: (supervisor_parent || parent_dispatch || parent_report)
                        .then_some(SamplingPredecessor(source_response_id)),
                };
                let submission_id = if receiver_is_registered {
                    self.deliver_inter_agent_communication_to_agent(
                        resume_config,
                        target,
                        communication,
                        context,
                        AgentInputDelivery::Queue,
                        start_options,
                    )
                    .await?
                } else {
                    // A scheduler-loaded root need not be registered as a child.
                    self.send_inter_agent_communication(
                        target,
                        communication,
                        context,
                        start_options,
                    )
                    .await?
                };
                if let Some(communication) = delivered_parent_message
                    && !self
                        .record_goal_supervisor_followup_action(target, &communication)
                        .await
                {
                    return Err(CodexErr::InvalidRequest(
                        "The parent received the follow-up, but its goal supervisor action was not recorded."
                            .to_string(),
                    ));
                }
                (receiver, submission_id)
            }
        };
        Ok(DeliveryReceipt {
            thread_id: target,
            metadata,
            submission_id,
        })
    }
}
