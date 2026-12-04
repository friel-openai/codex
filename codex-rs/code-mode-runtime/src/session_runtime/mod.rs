mod retention;
mod types;

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use codex_code_mode_protocol::CodeModeToolResult;
pub(crate) use codex_code_mode_protocol::FunctionCallOutputContentItem as OutputItem;
use opentelemetry::context::FutureExt;
use serde_json::Value as JsonValue;
use tokio::sync::Mutex;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub(crate) use self::types::CellEvent;
pub(crate) use self::types::CellId;
pub(crate) use self::types::CreateCellRequest;
pub(crate) use self::types::Error;
pub(crate) use self::types::NestedToolCall;
pub(crate) use self::types::Observation;
pub(crate) use self::types::ObserveMode;
pub(crate) use self::types::SessionRuntimeDelegate;
pub(crate) use self::types::ToolCatalog;
pub(crate) use self::types::ToolKind;
pub(crate) use self::types::ToolName;
use crate::TaskFailureHandler;
use crate::cell_actor::CellActor;
use crate::cell_actor::CellError;
use crate::cell_actor::CellEventFuture;
use crate::cell_actor::CellHandle;
use crate::cell_actor::CellHost;
use crate::cell_actor::CellState;
use crate::cell_actor::CellToolCall;
use crate::cell_actor::CompletionCommit;
use crate::cell_actor::CompletionDelivery;

pub use self::retention::CompletedCellRetention;

const MAX_EXPIRED_CELL_IDS: usize = 4096;

type RuntimeEventFuture = Pin<Box<dyn Future<Output = Result<CellEvent, Error>> + Send + 'static>>;

/// Owns all cells and shared state for one transport-neutral code-mode session.
pub(crate) struct SessionRuntime {
    inner: Arc<Inner>,
}

struct Inner {
    // Cells snapshot the keys while sharing immutable payloads, so later commits cannot
    // change an existing cell's view and unused values do not need to be copied.
    stored_values: Mutex<HashMap<String, Arc<JsonValue>>>,
    cells: Mutex<HashMap<CellId, CellHandle>>,
    cell_tasks: TaskTracker,
    shutdown_token: CancellationToken,
    task_failure_handler: Option<TaskFailureHandler>,
    next_cell_id: AtomicU64,
    retention: Arc<CompletedCellRetention>,
    retention_owner: Arc<()>,
    expired_cells: StdMutex<ExpiredCells>,
}

/// Recently evicted IDs distinguish expiry from unknown or collected cells.
#[derive(Default)]
struct ExpiredCells {
    ids: HashSet<CellId>,
    order: VecDeque<CellId>,
}

impl Inner {
    fn record_expired(&self, cell_id: CellId) {
        let mut expired = self
            .expired_cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if expired.ids.insert(cell_id.clone()) {
            expired.order.push_back(cell_id);
        }
        while expired.order.len() > MAX_EXPIRED_CELL_IDS {
            if let Some(old) = expired.order.pop_front() {
                expired.ids.remove(&old);
            }
        }
    }

    fn missing_or_expired(&self, cell_id: &CellId) -> Error {
        if self
            .expired_cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ids
            .contains(cell_id)
        {
            Error::ExpiredCell(cell_id.clone())
        } else {
            Error::MissingCell(cell_id.clone())
        }
    }
}

impl SessionRuntime {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::new_with_task_failure_handler(/*task_failure_handler*/ None)
    }

    #[cfg(test)]
    pub(crate) fn new_with_task_failure_handler(
        task_failure_handler: Option<TaskFailureHandler>,
    ) -> Self {
        Self::new_with_retention(
            task_failure_handler,
            Arc::new(CompletedCellRetention::default()),
        )
    }

    pub(crate) fn new_with_retention(
        task_failure_handler: Option<TaskFailureHandler>,
        retention: Arc<CompletedCellRetention>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                stored_values: Mutex::new(HashMap::new()),
                cells: Mutex::new(HashMap::new()),
                cell_tasks: TaskTracker::new(),
                shutdown_token: CancellationToken::new(),
                task_failure_handler,
                next_cell_id: AtomicU64::new(1),
                retention,
                retention_owner: Arc::new(()),
                expired_cells: StdMutex::new(ExpiredCells::default()),
            }),
        }
    }

    pub(crate) async fn execute<D: SessionRuntimeDelegate>(
        &self,
        request: CreateCellRequest,
        initial_observation: impl Into<Observation> + Send,
        delegate: Arc<D>,
    ) -> Result<StartedCell, Error> {
        if self.inner.shutdown_token.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let cell_id = self.allocate_cell_id()?;
        let initial_event = self
            .start_cell(
                cell_id.clone(),
                request,
                initial_observation.into(),
                delegate,
            )
            .await?;
        Ok(StartedCell {
            cell_id,
            initial_event,
        })
    }

    pub(crate) async fn observe(
        &self,
        cell_id: &CellId,
        mode: ObserveMode,
    ) -> Result<CellEvent, Error> {
        self.begin_observe(cell_id, mode).await?.event().await
    }

    pub(crate) async fn begin_observe(
        &self,
        cell_id: &CellId,
        observation: impl Into<Observation> + Send,
    ) -> Result<PendingEvent, Error> {
        let handle = self
            .inner
            .cells
            .lock()
            .await
            .get(cell_id)
            .cloned()
            .ok_or_else(|| self.inner.missing_or_expired(cell_id))?;
        Ok(PendingEvent {
            event: map_actor_event(
                Arc::clone(&self.inner),
                cell_id.clone(),
                handle.observe(observation),
            ),
        })
    }

    pub(crate) async fn terminate(&self, cell_id: &CellId) -> Result<CellEvent, Error> {
        let handle = self
            .inner
            .cells
            .lock()
            .await
            .get(cell_id)
            .cloned()
            .ok_or_else(|| self.inner.missing_or_expired(cell_id))?;
        handle
            .terminate()
            .await
            .map_err(|error| actor_error(&self.inner, cell_id, error))
    }

    pub(crate) async fn shutdown(&self) -> Result<(), Error> {
        self.begin_shutdown();
        // Taking the registry lock ensures every cell that passed the shutdown
        // check has registered its actor with the tracker before we wait.
        let cells = self.inner.cells.lock().await;
        self.inner.cell_tasks.close();
        drop(cells);
        self.inner.cell_tasks.wait().await;
        Ok(())
    }

    fn allocate_cell_id(&self) -> Result<CellId, Error> {
        self.inner
            .next_cell_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next_cell_id| {
                next_cell_id.checked_add(1)
            })
            .map(|cell_id| CellId::new(cell_id.to_string()))
            .map_err(|_| Error::CellIdSpaceExhausted)
    }

    async fn start_cell<D: SessionRuntimeDelegate>(
        &self,
        cell_id: CellId,
        request: CreateCellRequest,
        initial_observation: Observation,
        delegate: Arc<D>,
    ) -> Result<RuntimeEventFuture, Error> {
        let stored_values = self.inner.stored_values.lock().await.clone();
        let host = Arc::new(RuntimeCellHost {
            delegate,
            cell_id: cell_id.clone(),
            inner: Arc::clone(&self.inner),
            execution_context: StdMutex::new(Some(opentelemetry::Context::current())),
        });
        let mut cells = self.inner.cells.lock().await;
        if self.inner.shutdown_token.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        if cells.contains_key(&cell_id) {
            return Err(Error::DuplicateCell(cell_id));
        }
        let cell_state = Arc::new(CellState::new(self.inner.shutdown_token.child_token()));
        let (handle, initial_event, task) = CellActor::prepare(
            request,
            stored_values,
            host,
            initial_observation,
            cell_state,
            self.inner.task_failure_handler.clone(),
        )
        .map_err(Error::Runtime)?;
        cells.insert(cell_id.clone(), handle);
        let task = self.inner.cell_tasks.spawn(task);
        if let Some(task_failure_handler) = self.inner.task_failure_handler.clone() {
            let failed_cell_id = cell_id.clone();
            let _failure_watcher = self.inner.cell_tasks.spawn(async move {
                if let Err(err) = task.await {
                    task_failure_handler(format!(
                        "code-mode cell {failed_cell_id} task failed: {err}"
                    ));
                }
            });
        }
        drop(cells);
        Ok(map_actor_event(
            Arc::clone(&self.inner),
            cell_id,
            initial_event,
        ))
    }

    fn begin_shutdown(&self) {
        self.inner.shutdown_token.cancel();
        self.inner.cell_tasks.close();
    }
}

impl Drop for SessionRuntime {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

/// A cell admitted by [`SessionRuntime::execute`].
pub(crate) struct StartedCell {
    pub(crate) cell_id: CellId,
    initial_event: RuntimeEventFuture,
}

impl StartedCell {
    pub(crate) async fn initial_event(self) -> Result<CellEvent, Error> {
        self.initial_event.await
    }
}

/// An admitted observation that has not reached its requested frontier yet.
pub(crate) struct PendingEvent {
    event: RuntimeEventFuture,
}

impl PendingEvent {
    pub(crate) async fn event(self) -> Result<CellEvent, Error> {
        self.event.await
    }
}

struct RuntimeCellHost<D: SessionRuntimeDelegate> {
    delegate: Arc<D>,
    cell_id: CellId,
    inner: Arc<Inner>,
    // Callbacks outlive the initial request and run in separate tasks. Preserve
    // their trace parent without retaining the request's tracing span.
    execution_context: StdMutex<Option<opentelemetry::Context>>,
}

impl<D: SessionRuntimeDelegate> CellHost for RuntimeCellHost<D> {
    async fn invoke_tool(
        &self,
        invocation: CellToolCall,
        cancellation_token: CancellationToken,
    ) -> Result<CodeModeToolResult, String> {
        let execution_context = self
            .execution_context
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or_default();
        self.delegate
            .invoke_tool(
                NestedToolCall {
                    cell_id: self.cell_id.clone(),
                    runtime_tool_call_id: invocation.id,
                    tool_name: invocation.name,
                    tool_kind: invocation.kind,
                    input: invocation.input,
                },
                cancellation_token,
            )
            .with_context(execution_context)
            .await
    }

    async fn notify(
        &self,
        call_id: String,
        text: String,
        cancellation_token: CancellationToken,
    ) -> Result<(), String> {
        self.delegate
            .notify(call_id, self.cell_id.clone(), text, cancellation_token)
            .await
    }

    async fn commit_completion(
        &self,
        stored_value_writes: HashMap<String, Arc<JsonValue>>,
        event: impl FnOnce() -> CellEvent + Send,
        cell_state: Arc<CellState>,
    ) -> CompletionCommit {
        let cancellation_token = cell_state.cancellation_token();
        let mut stored_values = tokio::select! {
            biased;
            _ = cancellation_token.cancelled() => {
                return CompletionCommit::Rejected;
            }
            stored_values = self.inner.stored_values.lock() => stored_values,
        };
        cell_state.commit_completion(event, || {
            stored_values.extend(stored_value_writes);
            drop(stored_values);
        })
    }

    async fn closed(&self) {
        self.inner.cells.lock().await.remove(&self.cell_id);
        self.delegate.cell_closed(&self.cell_id);
    }

    fn deliver_completion(
        &self,
        cell_state: &Arc<CellState>,
        response_tx: Option<oneshot::Sender<Result<CellEvent, CellError>>>,
    ) -> CompletionDelivery {
        self.inner.retention.deliver_completion(
            &self.inner,
            &self.cell_id,
            cell_state,
            response_tx,
            self.delegate.retained_result_metadata_bytes(&self.cell_id),
        )
    }

    fn cell_stopped(&self) {
        self.execution_context
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.delegate.cell_stopped(&self.cell_id);
    }
}

fn map_actor_event(
    inner: Arc<Inner>,
    cell_id: CellId,
    event: CellEventFuture,
) -> RuntimeEventFuture {
    Box::pin(async move {
        event
            .await
            .map_err(|error| actor_error(&inner, &cell_id, error))
    })
}

fn actor_error(inner: &Inner, cell_id: &CellId, error: CellError) -> Error {
    match error {
        CellError::Busy => Error::BusyObserver(cell_id.clone()),
        CellError::AlreadyTerminating => Error::AlreadyTerminating(cell_id.clone()),
        CellError::Closed => match inner.missing_or_expired(cell_id) {
            Error::ExpiredCell(id) => Error::ExpiredCell(id),
            _ => Error::ClosedCell(cell_id.clone()),
        },
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
