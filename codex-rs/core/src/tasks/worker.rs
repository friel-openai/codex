//! Runs one installed task. After each regular response, the worker either
//! claims finalization or samples the input that arrived before admission closed.

use super::SessionTask;
use super::SessionTaskResult;
use super::TaskFinishAction;
use super::admission;
use crate::session::TurnInput;
use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use crate::state::TaskKind;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::WarningEvent;
use futures::future::BoxFuture;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::trace_span;
use tracing::warn;

impl Session {
    pub(super) async fn may_continue_sampling(&self, ctx: &TurnContext) -> bool {
        ctx.terminal_error.lock().await.is_none() && !self.work_budget().is_exhausted()
    }

    pub(super) async fn run_task<T: SessionTask>(
        self: &Arc<Self>,
        mut ctx: Arc<TurnContext>,
        task: T,
        task_input: Vec<TurnInput>,
        task_cancellation_token: CancellationToken,
        execution: CancellationToken,
    ) {
        let task_kind = task.kind();
        let mut _tool_result_capture = None;
        let mut task_result = async {
            if let Some(error) = self.history_write_error() {
                return Err(error);
            }
            let mut on_admitted = || {
                if task_kind == TaskKind::Regular
                    && self.services.executed_tool_calls.captures_result_bodies()
                    && self.services.analytics_events_client.is_enabled()
                {
                    _tool_result_capture = self.services.executed_tool_calls.begin_turn(&ctx);
                }
                ctx.turn_metadata_state.admit_git_enrichment();
                task.on_admitted(&ctx);
            };
            let announce = async {
                // Reviews forward the start of their delegate.
                if task_kind != TaskKind::Review {
                    self.emit_turn_started(&ctx, task_kind).await;
                }
            };
            // A hosted turn must be interruptible while it waits for capacity.
            // Native turns already have capacity when their start becomes visible.
            let input = match self.host_turn_admission() {
                Some(provider) => {
                    announce.await;
                    let input =
                        admission::admit(self, &ctx, provider, &execution).await?;
                    on_admitted();
                    input
                }
                None => {
                    on_admitted();
                    announce.await;
                    task_input
                }
            };
            let run: BoxFuture<'static, SessionTaskResult> = Box::pin(task.run(
                Arc::clone(self),
                Arc::clone(&ctx),
                input,
                execution.child_token(),
            ));
            run.instrument(trace_span!("session_task.run")).await
        }
        .await;
        loop {
            // Private reviewers save their transcript together with the terminal event.
            // Errors and cancellation retain their existing save path.
            if (!self.is_private_guardian_reviewer().await
                || task_cancellation_token.is_cancelled()
                || task_result.is_err())
                && let Err(err) = self.flush_rollout().await
            {
                warn!("failed to flush rollout before completing turn: {err}");
                let message = format!(
                    "Failed to save the conversation transcript; \
                     Codex will continue retrying. Error: {err}"
                );
                self.send_event(&ctx, EventMsg::Warning(WarningEvent { message }))
                    .await;
            }
            if task_cancellation_token.is_cancelled() {
                break;
            }
            // A steer may have replaced the context. Claim input and context under one lock.
            let TaskFinishAction::Continue(current, requirements) =
                self.on_task_finished(Arc::clone(&ctx), task_result).await
            else {
                break;
            };
            ctx = current;
            task_result = T::run_pending_input_continuation(
                Arc::clone(self),
                Arc::clone(&ctx),
                requirements,
                execution.child_token(),
            )
            .await;
        }
    }
}
