//! Delivers completion activity and errors. V2 also forwards successful results.
//!
//! Sessions capture terminal state; the controller owns routing and queue-only delivery.
//! Unconsumed results remain available to the source writer through graceful suspension.

use super::AgentInputDelivery;
use super::LocalAgentControl;
use super::residency;
use crate::TurnStartOptions;
use crate::agent::api::AgentTurnOutcome;
use crate::agent::status::is_final;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::agent_communication::SamplingPredecessor;
use crate::config::Config;
use crate::context::ContextualUserFragment;
use crate::context::SubagentNotification;
use crate::session_prefix::format_guardian_interruption_message;
use crate::session_prefix::format_inter_agent_completion_message;
use crate::thread_manager::ThreadManagerState;
use codex_protocol::AgentPath;
use codex_protocol::ResponseItemId;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::items::SubAgentActivityItem;
use codex_protocol::models::ContentItemMetadata;
use codex_protocol::models::ContentItemNamespace;
use codex_protocol::protocol::AgentStatus;
use codex_protocol::protocol::CodexErrorInfo;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::Op;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentActivityKind;
use codex_protocol::protocol::SubAgentSource;
use codex_rollout_trace::AgentResultTracePayload;
use codex_rollout_trace::ThreadTraceContext;
use codex_user_input::ResolvedUserInput;
use std::sync::Arc;
use tracing::debug;

impl LocalAgentControl {
    /// Routes a captured terminal outcome without retaining the child's live turn context.
    pub(crate) async fn notify_parent_of_terminal_turn(
        &self,
        outcome: AgentTurnOutcome,
        version: MultiAgentVersion,
        completed_response_id: Option<String>,
        trace: &ThreadTraceContext,
    ) {
        let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            agent_path: Some(child_agent_path),
            ..
        }) = &outcome.source
        else {
            return;
        };
        let parent_thread_id = *parent_thread_id;
        let status = outcome.status;
        let Some(parent_agent_path) = child_agent_path
            .as_str()
            .rsplit_once('/')
            .and_then(|(parent, _)| AgentPath::try_from(parent).ok())
        else {
            return;
        };

        if matches!(status, AgentStatus::Completed(_))
            && let Some(parent_turn_id) = outcome.parent_turn_id
        {
            let initiating_thread_id = match outcome.initiating_agent_path.as_ref() {
                Some(initiating_agent_path) if initiating_agent_path != &parent_agent_path => {
                    self.resolve_agent_reference(
                        outcome.thread_id,
                        &outcome.source,
                        initiating_agent_path.as_str(),
                    )
                    .await
                    .inspect_err(|err| {
                        debug!(
                            "failed to resolve completed activity initiator {initiating_agent_path}: {err}"
                        );
                    })
                    .ok()
                }
                _ => Some(parent_thread_id),
            };
            if let Some(initiating_thread_id) = initiating_thread_id
                && let Err(err) = self
                    .emit_sub_agent_activity(
                        initiating_thread_id,
                        parent_turn_id,
                        SubAgentActivityItem {
                            model: None,
                            reasoning_effort: None,
                            id: format!("subagent-completed-{}", outcome.turn_id),
                            kind: SubAgentActivityKind::Completed,
                            agent_thread_id: outcome.thread_id,
                            agent_path: child_agent_path.clone(),
                        },
                    )
                    .await
            {
                debug!(
                    "failed to emit completed activity to initiating thread {initiating_thread_id}: {err}"
                );
            }
        }

        let message = match (&status, outcome.error_info) {
            // V3 workers report successful results themselves.
            (AgentStatus::Completed(_), _) if version == MultiAgentVersion::V3 => return,
            (AgentStatus::Errored(error), Some(CodexErrorInfo::TooManyDenials)) => {
                Some(format_guardian_interruption_message(
                    parent_agent_path.clone(),
                    child_agent_path.clone(),
                    error,
                ))
            }
            _ => format_inter_agent_completion_message(
                parent_agent_path.clone(),
                child_agent_path.clone(),
                &status,
            ),
        };
        let Some(message) = message else {
            return;
        };
        let trace_message = trace.is_enabled().then(|| message.clone());
        let mut communication = InterAgentCommunication::new(
            child_agent_path.clone(),
            parent_agent_path,
            Vec::new(),
            message,
            /*trigger_turn*/ false,
        );
        // A retry of this child's terminal notification is the same result.
        let key = format!(
            "{parent_thread_id}:{}:{}",
            outcome.thread_id, outcome.turn_id
        );
        let result = blake3::hash(key.as_bytes()).to_hex();
        communication.id = Some(
            if let AgentStatus::Errored(reason) = &status
                && crate::goal_supervisor::is_goal_supervisor_helper_source(&outcome.source)
                && let Ok(state) = self.upgrade()
                && let Some(db) = state.state_db().await
                && let Ok(Some(goal)) = db.thread_goals().get_thread_goal(parent_thread_id).await
            {
                // Each retry has a different helper and turn. Keep a unique ID
                // while grouping only identical errors for the same goal and owner.
                // The rendered notification can truncate different errors to the same text.
                let mut group = blake3::Hasher::new();
                group.update(self.session_id().to_string().as_bytes());
                group.update(goal.goal_id.as_bytes());
                group.update(blake3::hash(reason.as_bytes()).as_bytes());
                group.update(communication.content.as_bytes());
                let digest = group.finalize().to_hex();
                ResponseItemId::with_suffix(
                    "amsg_status",
                    format!("{}_{}", &digest[..24], &result[..24]),
                )
            } else {
                ResponseItemId::with_suffix("amsg_result", &result[..40])
            },
        );
        let mut context =
            AgentCommunicationContext::new(AgentCommunicationKind::Result, outcome.thread_id);
        context.predecessor = Some(SamplingPredecessor(completed_response_id));
        let delivery = self
            .send_inter_agent_communication(
                parent_thread_id,
                communication,
                context,
                TurnStartOptions::default(),
            )
            .await;
        if let Some(metrics) = codex_otel::global() {
            let _ = metrics.counter(
                "codex.multi_agent.result_delivery",
                /*inc*/ 1,
                &[(
                    "outcome",
                    if delivery.is_ok() { "queued" } else { "failed" },
                )],
            );
        }
        if let Err(err) = delivery {
            debug!("failed to notify parent thread {parent_thread_id}: {err}");
            return;
        }
        if let Some(message) = trace_message {
            trace.record_agent_result_interaction(
                outcome.turn_id.as_str(),
                parent_thread_id,
                &AgentResultTracePayload {
                    child_agent_path: child_agent_path.as_str(),
                    message: &message,
                    status: &status,
                },
            );
        }
    }
}

/// Input whose submission remains paired with any required communication telemetry context.
enum AgentDeliveryInput {
    UserInput(Vec<ResolvedUserInput>),
    InterAgentCommunication {
        communication: Box<InterAgentCommunication>,
        context: AgentCommunicationContext,
    },
}

impl AgentDeliveryInput {
    fn starts_turn(&self) -> bool {
        match self {
            Self::UserInput(_) => true,
            Self::InterAgentCommunication { communication, .. } => communication.trigger_turn,
        }
    }
}

impl LocalAgentControl {
    /// Deliver work to an addressable agent while serializing cold reload with completion cleanup.
    pub(crate) async fn deliver_input_to_agent(
        &self,
        config: Config,
        agent_id: ThreadId,
        input: Vec<ResolvedUserInput>,
        delivery: AgentInputDelivery,
        start_options: TurnStartOptions,
    ) -> CodexResult<String> {
        self.deliver_agent_input(
            config,
            agent_id,
            AgentDeliveryInput::UserInput(input),
            delivery,
            start_options,
        )
        .await
    }

    /// Deliver a context-bearing communication to an addressable agent, reloading it if needed.
    pub(crate) async fn deliver_inter_agent_communication_to_agent(
        &self,
        config: Config,
        agent_id: ThreadId,
        communication: InterAgentCommunication,
        context: AgentCommunicationContext,
        delivery: AgentInputDelivery,
        start_options: TurnStartOptions,
    ) -> CodexResult<String> {
        self.deliver_agent_input(
            config,
            agent_id,
            AgentDeliveryInput::InterAgentCommunication {
                communication: Box::new(communication),
                context,
            },
            delivery,
            start_options,
        )
        .await
    }

    async fn deliver_agent_input(
        &self,
        config: Config,
        agent_id: ThreadId,
        input: AgentDeliveryInput,
        delivery: AgentInputDelivery,
        start_options: TurnStartOptions,
    ) -> CodexResult<String> {
        let metadata = self.ensure_agent_known(agent_id)?;
        let lifecycle = self
            .runtime
            .registry
            .agent_lifecycle(agent_id)
            .ok_or(CodexErr::ThreadNotFound(agent_id))?;
        loop {
            let transition = lifecycle.lock_transition().await;
            let state = self.upgrade()?;
            let completion_transition_pending = if lifecycle.completion_watcher_active() {
                match state.get_thread(agent_id).await {
                    Ok(thread) => completion_watcher_status_is_terminal_for_agent(
                        &thread.agent_status().await,
                        thread
                            .multi_agent_version()
                            .is_some_and(MultiAgentVersion::uses_v2_runtime)
                            && metadata.agent_path.is_some(),
                        crate::goal_supervisor::is_goal_supervisor_helper_source(
                            &thread.session_source,
                        ),
                    ),
                    Err(_) => true,
                }
            } else {
                false
            };
            if completion_transition_pending {
                drop(transition);
                lifecycle.wait_for_completion_watcher().await;
                continue;
            }

            // Runtime-owned mail survives local eviction without starting or reloading a task.
            // Cold-restored agents still need their first reload to establish runtime state.
            if delivery == AgentInputDelivery::Queue
                && let AgentDeliveryInput::InterAgentCommunication {
                    communication,
                    context,
                } = &input
                && !communication.trigger_turn
                && state.get_thread(agent_id).await.is_err()
                && self
                    .runtime
                    .registry
                    .evicted_environments(agent_id)
                    .is_some()
            {
                return self
                    .send_inter_agent_communication_after_capacity_check(
                        agent_id,
                        &state,
                        communication.as_ref().clone(),
                        context.clone(),
                        start_options.clone(),
                    )
                    .await;
            }

            let (multi_agent_version, _residency_pin) = Box::pin(self.ensure_agent_loaded_locked(
                &state,
                config.clone(),
                agent_id,
                /*validated_owner*/ None,
            ))
            .await?;
            let thread = self.owned_live_thread(agent_id).await?;
            if let AgentDeliveryInput::InterAgentCommunication {
                communication,
                context,
            } = &input
                && communication.trigger_turn
                && thread.session_source.parent_thread_id() == Some(context.sender_thread_id)
            {
                lifecycle
                    .complete_deferred_owner_secondary_eligibility(
                        self.restore_deferred_owner_secondaries(
                            &state,
                            &thread,
                            context.sender_thread_id,
                            &config,
                        ),
                    )
                    .await;
            }
            if input.starts_turn() {
                thread
                    .ensure_execution_capacity_for_turn_start(self)
                    .await?;
            }
            if !multi_agent_version.uses_v2_runtime()
                || crate::goal_supervisor::is_goal_supervisor_helper_source(&thread.session_source)
            {
                self.maybe_start_completion_watcher_for_loaded_agent(&state, agent_id)
                    .await;
            }
            if delivery == AgentInputDelivery::Interrupt {
                self.interrupt_thread(&thread, Op::Interrupt).await?;
            }
            return match &input {
                AgentDeliveryInput::UserInput(input) => {
                    self.send_input_after_capacity_check(
                        agent_id,
                        &state,
                        input.clone(),
                        start_options.clone(),
                    )
                    .await
                }
                AgentDeliveryInput::InterAgentCommunication {
                    communication,
                    context,
                } => {
                    self.send_inter_agent_communication_after_capacity_check(
                        agent_id,
                        &state,
                        communication.as_ref().clone(),
                        context.clone(),
                        start_options.clone(),
                    )
                    .await
                }
            };
        }
    }

    /// Tracks legacy completion cleanup and goal-supervisor retry state.
    ///
    /// This is only enabled for `SubAgentSource::ThreadSpawn`, where a parent thread exists and
    /// can receive completion notifications.
    pub(super) fn maybe_start_completion_watcher(
        &self,
        child_thread_id: ThreadId,
        session_source: Option<SessionSource>,
        child_reference: String,
        child_agent_path: Option<AgentPath>,
    ) -> bool {
        let Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            agent_role,
            ..
        })) = session_source
        else {
            return false;
        };
        let Ok(membership) = self.runtime.admit_start() else {
            return false;
        };
        let is_goal_supervisor_helper =
            agent_role.as_deref() == Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME);
        let lifecycle = self
            .runtime
            .registry
            .agent_lifecycle(child_thread_id)
            .unwrap_or_default();
        let Some(watcher_registration) = lifecycle.try_start_completion_watcher() else {
            return false;
        };
        let control = self.clone();
        let teardown = membership.into_teardown_guard("completion_watcher", Some(child_thread_id));
        let watcher = async move {
            let _watcher_registration = watcher_registration;
            let mut status_rx = control.subscribe_status_raw(child_thread_id).await.ok();
            let child_uses_multi_agent_v2 = match control.upgrade() {
                Ok(state) => state
                    .get_thread(child_thread_id)
                    .await
                    .ok()
                    .is_none_or(|thread| {
                        thread
                            .multi_agent_version()
                            .is_some_and(MultiAgentVersion::uses_v2_runtime)
                    }),
                Err(_) => true,
            };
            let mut status = status_rx
                .as_ref()
                .map(|status_rx| status_rx.borrow().clone())
                .unwrap_or_else(|| AgentStatus::NotFound);
            let uses_inter_agent_completion =
                child_uses_multi_agent_v2 && child_agent_path.is_some();
            if uses_inter_agent_completion && !is_goal_supervisor_helper {
                // V2 sessions deliver captured terminal outcomes directly; a status watcher
                // would race that delivery and report the same terminal turn twice.
                return;
            }

            loop {
                while !completion_watcher_status_is_terminal_for_agent(
                    &status,
                    uses_inter_agent_completion,
                    is_goal_supervisor_helper,
                ) {
                    let Some(receiver) = status_rx.as_mut() else {
                        status = control.get_status(child_thread_id).await;
                        break;
                    };
                    let changed = tokio::select! {
                        biased;
                        _ = control.runtime.shutdown.cancelled() => return,
                        result = receiver.changed() => result,
                    };
                    if changed.is_err() {
                        status = control.get_status(child_thread_id).await;
                        break;
                    }
                    status = receiver.borrow().clone();
                }
                if !completion_watcher_status_is_terminal_for_agent(
                    &status,
                    uses_inter_agent_completion,
                    is_goal_supervisor_helper,
                ) {
                    return;
                }
                // Tree shutdown does not constitute a child result or a supervisor failure.
                if control.runtime.shutdown.is_cancelled() {
                    return;
                }
                if is_goal_supervisor_helper {
                    let _ = control
                        .defer_failed_goal_supervisor_helper(
                            parent_thread_id,
                            child_thread_id,
                            status.clone(),
                        )
                        .await;
                    return;
                }

                let Ok(state) = control.upgrade() else {
                    return;
                };
                let _transition = lifecycle.lock_transition().await;
                let child_thread = state.get_thread(child_thread_id).await.ok();
                let status_advanced = status_rx
                    .as_ref()
                    .is_some_and(|receiver| receiver.has_changed().unwrap_or(false));
                let completion_quiescent = if status_advanced {
                    false
                } else if let Some(child_thread) = child_thread.as_ref() {
                    residency::is_unloadable(child_thread.as_ref()).await
                } else {
                    true
                };
                if let Ok(parent_thread) = state.get_thread(parent_thread_id).await {
                    let config = parent_thread.config().await;
                    let namespace = match parent_thread
                        .multi_agent_version()
                        .unwrap_or_else(|| config.multi_agent_version_from_features())
                    {
                        MultiAgentVersion::Disabled => None,
                        MultiAgentVersion::V1 => Some(ContentItemNamespace::MultiAgentV1),
                        MultiAgentVersion::V2 | MultiAgentVersion::V3 => Some(
                            config
                                .multi_agent_v2
                                .tool_namespace
                                .clone()
                                .map(ContentItemNamespace::from)
                                .unwrap_or(ContentItemNamespace::Functions),
                        ),
                    };
                    parent_thread
                        .inject_fragment_without_turn(
                            SubagentNotification::new(child_reference.as_str(), status.clone())
                                .with_metadata(ContentItemMetadata::tool(namespace)),
                        )
                        .await;
                }
                if child_uses_multi_agent_v2 {
                    return;
                }
                if completion_quiescent {
                    return;
                }
                drop(_transition);

                let Some(receiver) = status_rx.as_mut() else {
                    return;
                };
                let changed = tokio::select! {
                    biased;
                    _ = control.runtime.shutdown.cancelled() => return,
                    result = receiver.changed() => result,
                };
                if changed.is_err() {
                    return;
                }
                status = receiver.borrow().clone();
            }
        };
        tokio::spawn(async move {
            watcher.await;
            teardown.complete();
        });
        true
    }

    pub(super) async fn maybe_start_completion_watcher_for_loaded_agent(
        &self,
        state: &Arc<ThreadManagerState>,
        child_thread_id: ThreadId,
    ) {
        let Ok(child_thread) = state.get_thread(child_thread_id).await else {
            return;
        };
        let thread_config = child_thread.config_snapshot().await;
        let metadata = self.get_agent_metadata(child_thread_id).unwrap_or_default();
        let child_reference = metadata
            .agent_path
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| child_thread_id.to_string());
        self.maybe_start_completion_watcher(
            child_thread_id,
            Some(thread_config.session_source),
            child_reference,
            metadata.agent_path,
        );
    }
}

fn is_legacy_completion_status(status: &AgentStatus) -> bool {
    is_final(status) || matches!(status, AgentStatus::Interrupted)
}

fn completion_watcher_status_is_terminal(
    status: &AgentStatus,
    uses_inter_agent_completion: bool,
) -> bool {
    if uses_inter_agent_completion {
        is_final(status)
    } else {
        is_legacy_completion_status(status)
    }
}

fn completion_watcher_status_is_terminal_for_agent(
    status: &AgentStatus,
    uses_inter_agent_completion: bool,
    is_goal_supervisor_helper: bool,
) -> bool {
    (is_goal_supervisor_helper && matches!(status, AgentStatus::Interrupted))
        || completion_watcher_status_is_terminal(status, uses_inter_agent_completion)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_goal_supervisor_is_terminal_for_completion_watcher() {
        assert!(completion_watcher_status_is_terminal_for_agent(
            &AgentStatus::Interrupted,
            /*uses_inter_agent_completion*/ true,
            /*is_goal_supervisor_helper*/ true,
        ));
        assert!(!completion_watcher_status_is_terminal_for_agent(
            &AgentStatus::Interrupted,
            /*uses_inter_agent_completion*/ true,
            /*is_goal_supervisor_helper*/ false,
        ));
    }
}
