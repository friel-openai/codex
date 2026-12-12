use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use tokio::time::Instant;

use codex_code_mode_protocol::CodeModeToolResult;
use serde_json::Value as JsonValue;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::TryAcquireError;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::send_cell_event;
use crate::session_runtime::CellEvent;
use crate::session_runtime::Observation;
use crate::session_runtime::ToolKind;
use crate::session_runtime::ToolName;

pub(crate) type CellEventFuture =
    Pin<Box<dyn Future<Output = Result<CellEvent, CellError>> + Send + 'static>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CellError {
    Busy,
    AlreadyTerminating,
    Closed,
}

pub(crate) struct CellToolCall {
    pub(crate) id: String,
    pub(crate) name: ToolName,
    pub(crate) kind: ToolKind,
    pub(crate) input: Option<JsonValue>,
}

/// Connects a cell actor to session-owned callbacks and stored values.
///
/// Implementations should forward callback cancellation to downstream work.
/// Implementations must not return from `closed` until the session can no longer
/// route requests to the cell.
pub(crate) trait CellHost: Send + Sync + 'static {
    fn invoke_tool(
        &self,
        invocation: CellToolCall,
        cancellation_token: CancellationToken,
    ) -> impl Future<Output = Result<CodeModeToolResult, String>> + Send;

    fn notify(
        &self,
        call_id: String,
        text: String,
        cancellation_token: CancellationToken,
    ) -> impl Future<Output = Result<(), String>> + Send;

    fn commit_completion(
        &self,
        stored_value_writes: HashMap<String, Arc<JsonValue>>,
        event: impl FnOnce() -> CellEvent + Send,
        cell_state: Arc<CellState>,
    ) -> impl Future<Output = CompletionCommit> + Send;

    fn deliver_completion(
        &self,
        cell_state: &Arc<CellState>,
        response_tx: Option<oneshot::Sender<Result<CellEvent, CellError>>>,
    ) -> CompletionDelivery {
        cell_state.deliver_completion(response_tx, |_| true)
    }

    fn cell_stopped(&self) {}

    #[cfg(test)]
    fn completion_drain_started(&self) {}

    #[cfg(test)]
    fn completed_buffers_released(
        &self,
        _pending_capacity: usize,
        _notifications: usize,
        _tools: usize,
    ) {
    }

    fn closed(&self) -> impl Future<Output = ()> + Send;
}

#[derive(Clone)]
pub(crate) struct CellHandle {
    command_tx: mpsc::UnboundedSender<()>,
    pending_command: Arc<Mutex<CommandSlot>>,
    command_permit: Arc<Semaphore>,
    state: Arc<CellState>,
}

impl CellHandle {
    pub(super) fn new(
        command_tx: mpsc::UnboundedSender<()>,
        pending_command: Arc<Mutex<CommandSlot>>,
        command_permit: Arc<Semaphore>,
        state: Arc<CellState>,
    ) -> Self {
        Self {
            command_tx,
            pending_command,
            command_permit,
            state,
        }
    }

    pub(crate) fn observe(&self, observation: impl Into<Observation>) -> CellEventFuture {
        if !self.state.accepting_observations() {
            return closed_event();
        }
        let (response_tx, response_rx) = oneshot::channel();
        let id = Arc::new(());
        let response = ObservationReceiver {
            response: Some(response_rx),
            pending_command: Arc::clone(&self.pending_command),
            id: Arc::clone(&id),
        };
        let observation = observation.into();
        match Arc::clone(&self.command_permit).try_acquire_owned() {
            Ok(permit) => {
                self.enqueue_observation(id, observation, response_tx, permit);
                Box::pin(response)
            }
            Err(TryAcquireError::Closed) => closed_event(),
            Err(TryAcquireError::NoPermits) => {
                // Waiting submitters remain owned by their request futures, not the actor.
                let handle = self.clone();
                Box::pin(async move {
                    let permit = Arc::clone(&handle.command_permit)
                        .acquire_owned()
                        .await
                        .map_err(|_| CellError::Closed)?;
                    if !handle.state.accepting_observations() {
                        return Err(CellError::Closed);
                    }
                    handle.enqueue_observation(id, observation, response_tx, permit);
                    response.await
                })
            }
        }
    }

    fn enqueue_observation(
        &self,
        id: Arc<()>,
        observation: Observation,
        response_tx: oneshot::Sender<Result<CellEvent, CellError>>,
        permit: OwnedSemaphorePermit,
    ) {
        let mut slot = self
            .pending_command
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.command_tx.is_closed() {
            return;
        }
        debug_assert!(slot.command.is_none());
        slot.command = Some(PendingCommand {
            id,
            command: CellCommand::Observe {
                observation,
                response_tx,
                permit,
            },
        });
        // A cancelled command leaves its wakeup queued; its replacement reuses it.
        if !slot.wakeup_pending {
            slot.wakeup_pending = true;
            if self.command_tx.send(()).is_err() {
                slot.wakeup_pending = false;
                slot.command.take();
            }
        }
    }

    pub(crate) fn terminate(&self) -> CellEventFuture {
        self.state.request_termination()
    }
}

/// The single linearization point for a cell's terminal outcome.
///
/// The cancellation token is a child of the owning session token. Callback
/// tokens are children of this token, so cancellation flows strictly from the
/// session to the cell and then to its callbacks.
///
/// The mutex is held only for synchronous phase transitions and terminal
/// delivery. Runtime execution, observation waits, and callbacks never run
/// while it is held.
pub(crate) struct CellState {
    phase: Mutex<CellPhase>,
    cancellation_token: CancellationToken,
}

enum CellPhase {
    Running,
    Terminating {
        response_tx: oneshot::Sender<Result<CellEvent, CellError>>,
    },
    Completed {
        event: CellEvent,
        completed_at: Instant,
    },
    CompletionClaimed(CellEvent),
    Tombstone,
}

pub(crate) enum CompletionDelivery {
    Delivered,
    Buffered,
    Expired,
    Rejected(Option<oneshot::Sender<Result<CellEvent, CellError>>>),
}

/// Result of atomically publishing a completed cell and its session side effects.
#[derive(Debug, PartialEq)]
pub(crate) enum CompletionCommit {
    Committed,
    Rejected,
}

pub(crate) enum ObservationDelivery {
    Running(oneshot::Sender<Result<CellEvent, CellError>>),
    Delivered,
    Buffered,
    Closed,
}

impl CellState {
    pub(crate) fn new(cancellation_token: CancellationToken) -> Self {
        Self {
            phase: Mutex::new(CellPhase::Running),
            cancellation_token,
        }
    }

    pub(crate) fn accepting_observations(&self) -> bool {
        let accepting_phase = matches!(
            *self
                .phase
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            CellPhase::Running | CellPhase::Completed { .. }
        );
        accepting_phase && !self.cancellation_token.is_cancelled()
    }

    pub(crate) fn request_termination(&self) -> CellEventFuture {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match std::mem::replace(&mut *phase, CellPhase::Tombstone) {
            CellPhase::Running => {
                let (response_tx, response_rx) = oneshot::channel();
                *phase = CellPhase::Terminating { response_tx };
                self.cancellation_token.cancel();
                response_event(response_rx)
            }
            CellPhase::Terminating { response_tx } => {
                *phase = CellPhase::Terminating { response_tx };
                Box::pin(async { Err(CellError::AlreadyTerminating) })
            }
            CellPhase::Completed {
                event,
                completed_at,
            } => {
                let event = buffered_completion(event, completed_at);
                *phase = CellPhase::CompletionClaimed(event.clone());
                self.cancellation_token.cancel();
                ready_event(event)
            }
            CellPhase::CompletionClaimed(event) => {
                *phase = CellPhase::CompletionClaimed(event);
                Box::pin(async { Err(CellError::AlreadyTerminating) })
            }
            CellPhase::Tombstone => closed_event(),
        }
    }

    pub(crate) fn commit_completion(
        &self,
        event: impl FnOnce() -> CellEvent,
        commit: impl FnOnce(),
    ) -> CompletionCommit {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*phase, CellPhase::Running) || self.cancellation_token.is_cancelled() {
            return CompletionCommit::Rejected;
        }
        commit();
        *phase = CellPhase::Completed {
            // Construct terminal output only after completion wins. In bounded
            // mode, an error may evict user output; termination must not see it.
            event: event(),
            completed_at: Instant::now(),
        };
        CompletionCommit::Committed
    }

    pub(crate) fn deliver_completion(
        &self,
        response_tx: Option<oneshot::Sender<Result<CellEvent, CellError>>>,
        reserve: impl FnOnce(&mut CellEvent) -> bool,
    ) -> CompletionDelivery {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (event, completed_at) = match std::mem::replace(&mut *phase, CellPhase::Tombstone) {
            CellPhase::Completed {
                event,
                completed_at,
            } => (event, completed_at),
            previous => {
                *phase = previous;
                return CompletionDelivery::Rejected(response_tx);
            }
        };
        let mut event = match response_tx {
            None => event,
            Some(response_tx) => match send_cell_event(response_tx, event) {
                Ok(()) => {
                    self.cancellation_token.cancel();
                    return CompletionDelivery::Delivered;
                }
                Err(event) => event,
            },
        };
        if reserve(&mut event) {
            *phase = CellPhase::Completed {
                event,
                completed_at,
            };
            CompletionDelivery::Buffered
        } else {
            self.cancellation_token.cancel();
            CompletionDelivery::Expired
        }
    }

    /// Expire only an unclaimed completion; an observer may already own it.
    pub(crate) fn expire_completion(&self, record_expiry: impl FnOnce()) -> bool {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*phase, CellPhase::Completed { .. }) {
            return false;
        }
        record_expiry();
        *phase = CellPhase::Tombstone;
        self.cancellation_token.cancel();
        true
    }

    pub(crate) fn route_observation(
        &self,
        response_tx: oneshot::Sender<Result<CellEvent, CellError>>,
    ) -> ObservationDelivery {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match std::mem::replace(&mut *phase, CellPhase::Tombstone) {
            CellPhase::Running => {
                *phase = CellPhase::Running;
                ObservationDelivery::Running(response_tx)
            }
            CellPhase::Completed {
                event,
                completed_at,
            } => match send_cell_event(response_tx, buffered_completion(event, completed_at)) {
                Ok(()) => {
                    self.cancellation_token.cancel();
                    ObservationDelivery::Delivered
                }
                Err(event) => {
                    *phase = CellPhase::Completed {
                        event,
                        completed_at,
                    };
                    ObservationDelivery::Buffered
                }
            },
            CellPhase::Terminating {
                response_tx: termination_tx,
            } => {
                *phase = CellPhase::Terminating {
                    response_tx: termination_tx,
                };
                let _ = response_tx.send(Err(CellError::Closed));
                ObservationDelivery::Closed
            }
            CellPhase::CompletionClaimed(event) => {
                *phase = CellPhase::CompletionClaimed(event);
                let _ = response_tx.send(Err(CellError::Closed));
                ObservationDelivery::Closed
            }
            CellPhase::Tombstone => {
                let _ = response_tx.send(Err(CellError::Closed));
                ObservationDelivery::Closed
            }
        }
    }

    pub(crate) fn finish_termination(&self, event: CellEvent) -> Option<CellEvent> {
        let mut phase = self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let observer_event = match std::mem::replace(&mut *phase, CellPhase::Tombstone) {
            CellPhase::Running => Some(event),
            CellPhase::Terminating { response_tx } => {
                let _ = response_tx.send(Ok(event.clone()));
                Some(event)
            }
            CellPhase::Completed {
                event,
                completed_at,
            } => Some(buffered_completion(event, completed_at)),
            CellPhase::CompletionClaimed(completed_event) => Some(completed_event),
            CellPhase::Tombstone => None,
        };
        self.cancellation_token.cancel();
        observer_event
    }

    pub(crate) fn tombstone(&self) {
        *self
            .phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = CellPhase::Tombstone;
        self.cancellation_token.cancel();
    }

    pub(crate) fn cancellation_token(&self) -> CancellationToken {
        self.cancellation_token.clone()
    }
}

fn buffered_completion(mut event: CellEvent, completed_at: Instant) -> CellEvent {
    if let CellEvent::Completed {
        result_buffered_for,
        ..
    } = &mut event
    {
        *result_buffered_for = completed_at.elapsed();
    }
    event
}

pub(super) enum CellCommand {
    Observe {
        observation: Observation,
        response_tx: oneshot::Sender<Result<CellEvent, CellError>>,
        permit: OwnedSemaphorePermit,
    },
}

/// The actor owns at most one pending observation and one corresponding wakeup.
#[derive(Default)]
pub(super) struct CommandSlot {
    command: Option<PendingCommand>,
    wakeup_pending: bool,
}

struct PendingCommand {
    id: Arc<()>,
    command: CellCommand,
}

/// Dropping an observation removes its queued command before waking the next submitter.
struct ObservationReceiver {
    response: Option<oneshot::Receiver<Result<CellEvent, CellError>>>,
    pending_command: Arc<Mutex<CommandSlot>>,
    id: Arc<()>,
}

impl Future for ObservationReceiver {
    type Output = Result<CellEvent, CellError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(self.response.as_mut().expect("observation receiver exists"))
            .poll(cx)
            .map(|response| response.unwrap_or(Err(CellError::Closed)))
    }
}

impl Drop for ObservationReceiver {
    fn drop(&mut self) {
        self.response.take();
        let mut slot = self
            .pending_command
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot
            .command
            .as_ref()
            .is_some_and(|command| Arc::ptr_eq(&command.id, &self.id))
        {
            slot.command.take();
        }
    }
}

/// Owns the observation wakeup and clears its slot even if the actor panics.
pub(super) struct CellCommandReceiver {
    receiver: mpsc::UnboundedReceiver<()>,
    pending: Arc<Mutex<CommandSlot>>,
    permit: Arc<Semaphore>,
}

impl CellCommandReceiver {
    pub(super) fn new(
        receiver: mpsc::UnboundedReceiver<()>,
        pending: Arc<Mutex<CommandSlot>>,
        permit: Arc<Semaphore>,
    ) -> Self {
        Self {
            receiver,
            pending,
            permit,
        }
    }

    pub(super) async fn recv(&mut self) -> Option<CellCommand> {
        loop {
            self.receiver.recv().await?;
            let command = {
                let mut slot = self
                    .pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                slot.wakeup_pending = false;
                slot.command.take().map(|pending| pending.command)
            };
            if let Some(command) = command {
                return Some(command);
            }
        }
    }
}

impl Drop for CellCommandReceiver {
    fn drop(&mut self) {
        self.receiver.close();
        self.permit.close();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .command
            .take();
    }
}

fn response_event(response_rx: oneshot::Receiver<Result<CellEvent, CellError>>) -> CellEventFuture {
    Box::pin(async move { response_rx.await.unwrap_or(Err(CellError::Closed)) })
}

fn ready_event(event: CellEvent) -> CellEventFuture {
    Box::pin(async move { Ok(event) })
}

fn closed_event() -> CellEventFuture {
    Box::pin(async { Err(CellError::Closed) })
}
