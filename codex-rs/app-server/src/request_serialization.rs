use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use codex_app_server_protocol::ClientRequestSerializationScope;
use codex_diagnostics::Gauge;
use codex_diagnostics::GaugeGuard;
use futures::FutureExt;
use futures::stream::FuturesUnordered;
use futures::stream::StreamExt;
use tokio::sync::Mutex;
use tokio::sync::Notify;
use tracing::Instrument;

use crate::connection_rpc_gate::ConnectionRpcGate;
use crate::outgoing_message::ConnectionId;

type BoxFutureUnit = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

static QUEUED_REQUESTS: Gauge = Gauge::new("app.requests.queued");

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum RequestSerializationQueueKey {
    Global(&'static str),
    Thread {
        thread_id: String,
    },
    ThreadPath {
        path: PathBuf,
    },
    CommandExecProcess {
        connection_id: ConnectionId,
        process_id: String,
    },
    Process {
        connection_id: ConnectionId,
        process_handle: String,
    },
    FuzzyFileSearchSession {
        session_id: String,
    },
    FsWatch {
        connection_id: ConnectionId,
        watch_id: String,
    },
    McpOauth {
        server_name: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RequestSerializationAccess {
    Exclusive,
    SharedRead,
}

impl RequestSerializationQueueKey {
    pub(crate) fn from_scope(
        connection_id: ConnectionId,
        scope: ClientRequestSerializationScope,
    ) -> (Self, RequestSerializationAccess) {
        match scope {
            ClientRequestSerializationScope::Global(name) => {
                (Self::Global(name), RequestSerializationAccess::Exclusive)
            }
            ClientRequestSerializationScope::GlobalSharedRead(name) => {
                (Self::Global(name), RequestSerializationAccess::SharedRead)
            }
            ClientRequestSerializationScope::Thread { thread_id } => (
                Self::Thread { thread_id },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::ThreadPath { path } => (
                Self::ThreadPath { path },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::CommandExecProcess { process_id } => (
                Self::CommandExecProcess {
                    connection_id,
                    process_id,
                },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::Process { process_handle } => (
                Self::Process {
                    connection_id,
                    process_handle,
                },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::FuzzyFileSearchSession { session_id } => (
                Self::FuzzyFileSearchSession { session_id },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::FsWatch { watch_id } => (
                Self::FsWatch {
                    connection_id,
                    watch_id,
                },
                RequestSerializationAccess::Exclusive,
            ),
            ClientRequestSerializationScope::McpOauth { server_name } => (
                Self::McpOauth { server_name },
                RequestSerializationAccess::Exclusive,
            ),
        }
    }
}

pub(crate) struct QueuedInitializedRequest {
    method: &'static str,
    gate: Option<Arc<ConnectionRpcGate>>,
    abandoned: Option<tokio_util::sync::CancellationToken>,
    future: BoxFutureUnit,
}

impl QueuedInitializedRequest {
    pub(crate) fn is_thread_control(&self) -> bool {
        matches!(self.method, "thread/queue/list" | "turn/steer")
    }

    pub(crate) fn new(
        gate: Arc<ConnectionRpcGate>,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Self {
        Self {
            method: "internal",
            gate: Some(gate),
            abandoned: None,
            future: Box::pin(future),
        }
    }

    fn new_background(future: impl Future<Output = ()> + Send + 'static) -> Self {
        Self {
            method: "internal",
            gate: None,
            abandoned: None,
            future: Box::pin(future),
        }
    }

    pub(crate) fn with_method(mut self, method: &'static str) -> Self {
        self.method = method;
        self
    }

    pub(crate) fn with_abandonment(
        mut self,
        abandoned: tokio_util::sync::CancellationToken,
    ) -> Self {
        self.abandoned = Some(abandoned);
        self
    }

    pub(crate) async fn run(self) {
        let Self { gate, future, .. } = self;
        match gate {
            Some(gate) => gate.run(future).await,
            None => future.await,
        }
    }

    async fn run_serialized(self, key: &RequestSerializationQueueKey) {
        // The drain owns the map entry. A handler that unwinds must not take
        // the drain with it or later requests will enqueue without a worker.
        let method = self.method;
        let work = AssertUnwindSafe(self.run()).catch_unwind();
        tokio::pin!(work);
        let outcome = if matches!(
            key,
            RequestSerializationQueueKey::Thread { .. }
                | RequestSerializationQueueKey::ThreadPath { .. }
        ) {
            let start = std::time::Instant::now();
            tokio::select! {
                biased;
                done = &mut work => done,
                () = tokio::time::sleep(std::time::Duration::from_secs(2)) => {
                    // Do not inherit a request span carrying identifiers. Observing a
                    // slow owner neither releases its key nor drops its future.
                    tracing::warn!(parent: None, method, age_ms = start.elapsed().as_millis() as u64, "slow serialized thread request");
                    work.await
                }
            }
        } else {
            work.await
        };
        if outcome.is_err() {
            let thread_id = match key {
                RequestSerializationQueueKey::Thread { thread_id } => Some(thread_id.as_str()),
                _ => None,
            };
            tracing::error!(?thread_id, "serialized app-server request panicked");
        }
    }
}

struct QueuedSerializedRequest {
    access: RequestSerializationAccess,
    request: QueuedInitializedRequest,
    _diagnostics_guard: GaugeGuard,
}

struct RequestSerializationQueue {
    requests: VecDeque<QueuedSerializedRequest>,
    changed: Arc<Notify>,
}

#[derive(Clone, Default)]
pub(crate) struct RequestSerializationQueues {
    inner: Arc<Mutex<HashMap<RequestSerializationQueueKey, RequestSerializationQueue>>>,
}

impl RequestSerializationQueues {
    /// Bound only the wait for admission. Once a steer starts it may durably
    /// record input, so its handler must own the only response from then on.
    pub(crate) async fn enqueue_control(
        &self,
        key: RequestSerializationQueueKey,
        mut request: QueuedInitializedRequest,
        wait: std::time::Duration,
        expired: impl Future<Output = ()> + Send + 'static,
    ) {
        let (started, mut admission) = tokio::sync::oneshot::channel();
        let abandoned = tokio_util::sync::CancellationToken::new();
        let work = request.future;
        request.future = Box::pin(async move {
            if started.send(()).is_ok() {
                work.await;
            }
        });
        let deadline = tokio::time::Instant::now() + wait;
        self.enqueue(
            key.clone(),
            RequestSerializationAccess::Exclusive,
            request.with_abandonment(abandoned.clone()),
        )
        .await;
        let queues = self.clone();
        tokio::spawn(async move {
            if tokio::time::timeout_at(deadline, &mut admission)
                .await
                .is_ok()
            {
                return;
            }
            // Closing and checking the channel resolves a simultaneous start
            // even if the drain has already popped the request from the queue.
            admission.close();
            if admission.try_recv().is_ok() {
                return;
            }
            abandoned.cancel();
            queues.discard_abandoned(&key).await;
            expired.await;
        });
    }

    #[cfg(test)]
    pub(crate) async fn queued_count(&self, key: &RequestSerializationQueueKey) -> usize {
        self.inner
            .lock()
            .await
            .get(key)
            .map_or(0, |queue| queue.requests.len())
    }

    /// Drop abandoned requests that have not started; running requests retain their queue ownership.
    pub(crate) async fn discard_abandoned(&self, key: &RequestSerializationQueueKey) {
        let mut queues = self.inner.lock().await;
        if let Some(queue) = queues.get_mut(key) {
            let previous_len = queue.requests.len();
            queue.requests.retain(|request| {
                !request
                    .request
                    .abandoned
                    .as_ref()
                    .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            });
            if queue.requests.len() != previous_len {
                queue.changed.notify_one();
            }
        }
    }

    /// Release requests whose connection closed while they waited in a queue.
    pub(crate) async fn discard_closed(&self) {
        let mut queues = self.inner.lock().await;
        for queue in queues.values_mut() {
            let previous_len = queue.requests.len();
            queue.requests.retain(|request| {
                !request
                    .request
                    .gate
                    .as_ref()
                    .is_some_and(|gate| gate.is_closed())
            });
            if queue.requests.len() != previous_len {
                queue.changed.notify_one();
            }
        }
    }

    /// Enqueue app-owned work alongside RPCs that mutate the same serialized resource.
    pub(crate) async fn enqueue_background(
        &self,
        key: RequestSerializationQueueKey,
        access: RequestSerializationAccess,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        self.enqueue(
            key,
            access,
            QueuedInitializedRequest::new_background(future),
        )
        .await;
    }

    pub(crate) async fn enqueue(
        &self,
        key: RequestSerializationQueueKey,
        access: RequestSerializationAccess,
        request: QueuedInitializedRequest,
    ) {
        let request = QueuedSerializedRequest {
            access,
            request,
            _diagnostics_guard: QUEUED_REQUESTS.track(),
        };
        let should_spawn = {
            let mut queues = self.inner.lock().await;
            match queues.get_mut(&key) {
                Some(queue) => {
                    queue.requests.push_back(request);
                    queue.changed.notify_one();
                    false
                }
                None => {
                    let mut requests = VecDeque::new();
                    requests.push_back(request);
                    let queue = RequestSerializationQueue {
                        requests,
                        changed: Arc::new(Notify::new()),
                    };
                    queues.insert(key.clone(), queue);
                    true
                }
            }
        };

        if should_spawn {
            let queues = self.clone();
            let span = tracing::debug_span!("app_server.serialized_request_queue", ?key);
            tokio::spawn(async move { queues.drain(key).await }.instrument(span));
        }
    }

    async fn drain(self, key: RequestSerializationQueueKey) {
        loop {
            let (requests, changed) = {
                let mut queues = self.inner.lock().await;
                let Some(queue) = queues.get_mut(&key) else {
                    return;
                };
                match queue.requests.pop_front() {
                    Some(request) => {
                        let access = request.access;
                        let mut requests = vec![request];
                        if access == RequestSerializationAccess::SharedRead {
                            while queue.requests.front().is_some_and(|request| {
                                request.access == RequestSerializationAccess::SharedRead
                            }) {
                                let Some(request) = queue.requests.pop_front() else {
                                    break;
                                };
                                requests.push(request);
                            }
                        }
                        (requests, Arc::clone(&queue.changed))
                    }
                    None => {
                        queues.remove(&key);
                        return;
                    }
                }
            };

            if requests[0].access == RequestSerializationAccess::Exclusive {
                for request in requests {
                    if matches!(key, RequestSerializationQueueKey::Thread { .. })
                        && request.request.method == "thread/read"
                    {
                        self.read_with_controls(&key, &changed, request.request)
                            .await;
                    } else {
                        request.request.run_serialized(&key).await;
                    }
                }
                continue;
            }

            let mut running_reads = requests
                .into_iter()
                .map(|request| request.request.run_serialized(&key))
                .collect::<FuturesUnordered<_>>();

            loop {
                tokio::select! {
                    Some(()) = running_reads.next() => {
                        if running_reads.is_empty() {
                            break;
                        }
                    }
                    () = changed.notified() => {
                        let requests = {
                            let mut queues = self.inner.lock().await;
                            let Some(queue) = queues.get_mut(&key) else {
                                return;
                            };
                            let mut requests = Vec::new();
                            while queue.requests.front().is_some_and(|request| {
                                request.access == RequestSerializationAccess::SharedRead
                            }) {
                                let Some(request) = queue.requests.pop_front() else {
                                    break;
                                };
                                requests.push(request);
                            }
                            requests
                        };

                        for request in requests {
                            running_reads.push(request.request.run_serialized(&key));
                        }
                    }
                }
            }
        }
    }
    // A thread/read snapshot already races the running turn. It need not
    // block input for that turn. Never skip over a resume, settings write,
    // or any other request, and keep controls in submission order.
    async fn read_with_controls(
        &self,
        key: &RequestSerializationQueueKey,
        changed: &Notify,
        request: QueuedInitializedRequest,
    ) {
        let read = request.run_serialized(key);
        tokio::pin!(read);
        loop {
            let next = {
                let mut queues = self.inner.lock().await;
                let queue = queues.get_mut(key).expect("drain owns the thread queue");
                queue
                    .requests
                    .pop_front_if(|entry| entry.request.is_thread_control())
            };
            if let Some(control) = next {
                let run = control.request.run_serialized(key);
                tokio::pin!(run);
                tokio::select! {
                    biased;
                    () = &mut read => return run.await,
                    () = &mut run => {}
                }
            } else {
                tokio::select! {
                    () = &mut read => return,
                    () = changed.notified() => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_app_server_protocol::ClientRequest;
    use codex_app_server_protocol::ConfigBatchWriteParams;
    use codex_app_server_protocol::HooksListParams;
    use codex_app_server_protocol::RequestId;
    use pretty_assertions::assert_eq;
    use std::sync::Arc;
    use tokio::sync::broadcast;
    use tokio::sync::mpsc;
    use tokio::sync::oneshot;
    use tokio::time::Duration;
    use tokio::time::timeout;

    const FIRST_REQUEST_VALUE: i32 = 1;
    const SECOND_REQUEST_VALUE: i32 = 2;
    const THIRD_REQUEST_VALUE: i32 = 3;

    fn gate() -> Arc<ConnectionRpcGate> {
        Arc::new(ConnectionRpcGate::new())
    }

    fn queue_drain_timeout() -> Duration {
        Duration::from_secs(/*secs*/ 1)
    }

    fn shutdown_wait_timeout() -> Duration {
        Duration::from_millis(/*millis*/ 50)
    }

    #[tokio::test]
    async fn same_key_requests_run_fifo() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let gate = gate();
        let (tx, mut rx) = mpsc::unbounded_channel();

        for value in [
            FIRST_REQUEST_VALUE,
            SECOND_REQUEST_VALUE,
            THIRD_REQUEST_VALUE,
        ] {
            let tx = tx.clone();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(Arc::clone(&gate), async move {
                        tx.send(value).expect("receiver should be open");
                    }),
                )
                .await;
        }
        drop(tx);

        let mut values = Vec::new();
        while let Some(value) = timeout(queue_drain_timeout(), rx.recv())
            .await
            .expect("timed out waiting for queued request")
        {
            values.push(value);
        }

        assert_eq!(
            values,
            vec![
                FIRST_REQUEST_VALUE,
                SECOND_REQUEST_VALUE,
                THIRD_REQUEST_VALUE
            ]
        );
    }

    #[tokio::test]
    async fn slow_thread_read_allows_ordered_controls_but_not_settings_changes() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Thread {
            thread_id: "thread".into(),
        };
        let (release, wait) = oneshot::channel();
        let (tx, mut rx) = mpsc::unbounded_channel();
        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    wait.await.unwrap();
                })
                .with_method("thread/read"),
            )
            .await;
        for method in [
            "thread/queue/list",
            "turn/steer",
            "thread/settings/update",
            "turn/steer",
        ] {
            let tx = tx.clone();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(gate(), async move {
                        tx.send(method).unwrap();
                    })
                    .with_method(method),
                )
                .await;
        }
        for expected in ["thread/queue/list", "turn/steer"] {
            assert_eq!(
                timeout(queue_drain_timeout(), rx.recv()).await.unwrap(),
                Some(expected)
            );
        }
        assert_eq!(queues.queued_count(&key).await, 2);
        release.send(()).unwrap();
        for expected in ["thread/settings/update", "turn/steer"] {
            assert_eq!(
                timeout(queue_drain_timeout(), rx.recv()).await.unwrap(),
                Some(expected)
            );
        }
    }

    #[tokio::test]
    async fn waiting_controls_expire_without_submission_but_running_steer_keeps_ownership() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Thread {
            thread_id: "thread".into(),
        };
        let (release, wait) = oneshot::channel();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (started, ready) = oneshot::channel();
        let running = tx.clone();
        let expired = tx.clone();
        queues
            .enqueue_control(
                key.clone(),
                QueuedInitializedRequest::new(gate(), async move {
                    started.send(()).unwrap();
                    wait.await.unwrap();
                    running.send("submitted").unwrap();
                })
                .with_method("turn/steer"),
                Duration::from_millis(50),
                async move {
                    expired.send("false timeout").unwrap();
                },
            )
            .await;
        ready.await.unwrap();
        for method in ["turn/steer", "thread/queue/list"] {
            let submitted = tx.clone();
            let expired = tx.clone();
            queues
                .enqueue_control(
                    key.clone(),
                    QueuedInitializedRequest::new(gate(), async move {
                        submitted.send("late submission").unwrap();
                    })
                    .with_method(method),
                    Duration::from_millis(100),
                    async move {
                        expired.send("not started").unwrap();
                    },
                )
                .await;
        }
        drop(tx);
        for _ in 0..2 {
            assert_eq!(
                timeout(queue_drain_timeout(), rx.recv()).await.unwrap(),
                Some("not started")
            );
        }
        assert_eq!(queues.queued_count(&key).await, 0);
        release.send(()).unwrap();
        assert_eq!(
            timeout(queue_drain_timeout(), rx.recv()).await.unwrap(),
            Some("submitted")
        );
        assert_eq!(
            timeout(queue_drain_timeout(), rx.recv()).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn different_keys_run_concurrently() {
        let queues = RequestSerializationQueues::default();
        let (blocked_tx, blocked_rx) = oneshot::channel::<()>();
        let (ran_tx, ran_rx) = oneshot::channel::<()>();

        queues
            .enqueue(
                RequestSerializationQueueKey::Global("blocked"),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    let _ = blocked_rx.await;
                }),
            )
            .await;
        queues
            .enqueue(
                RequestSerializationQueueKey::Global("other"),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    ran_tx.send(()).expect("receiver should be open");
                }),
            )
            .await;

        timeout(queue_drain_timeout(), ran_rx)
            .await
            .expect("other key should not be blocked")
            .expect("sender should be open");
        blocked_tx
            .send(())
            .expect("blocked request should be waiting");
    }

    #[tokio::test]
    async fn stalled_account_auth_blocks_other_connections_but_not_other_work() {
        let queues = RequestSerializationQueues::default();
        let (account_key, account_access) = RequestSerializationQueueKey::from_scope(
            ConnectionId(1),
            ClientRequestSerializationScope::Global("account-auth"),
        );
        let (status_key, status_access) = RequestSerializationQueueKey::from_scope(
            ConnectionId(2),
            ClientRequestSerializationScope::Global("account-auth"),
        );
        assert_eq!(account_key, status_key);
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (status_tx, mut status_rx) = oneshot::channel();
        queues
            .enqueue(
                account_key,
                account_access,
                QueuedInitializedRequest::new(gate(), async move {
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                }),
            )
            .await;
        timeout(queue_drain_timeout(), started_rx)
            .await
            .unwrap()
            .unwrap();
        queues
            .enqueue(
                status_key,
                status_access,
                QueuedInitializedRequest::new(gate(), async move {
                    status_tx.send(()).unwrap();
                }),
            )
            .await;
        let (other_tx, other_rx) = oneshot::channel();
        tokio::spawn(async move { other_tx.send(()).unwrap() });
        timeout(queue_drain_timeout(), other_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            status_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
        release_tx.send(()).unwrap();
        timeout(queue_drain_timeout(), status_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn panicking_thread_request_does_not_strand_queue() {
        let queues = RequestSerializationQueues::default();
        let (key, access) = RequestSerializationQueueKey::from_scope(
            ConnectionId(1),
            ClientRequestSerializationScope::Thread {
                thread_id: "thread-a".to_string(),
            },
        );
        let (follower_key, follower_access) = RequestSerializationQueueKey::from_scope(
            ConnectionId(2),
            ClientRequestSerializationScope::Thread {
                thread_id: "thread-a".to_string(),
            },
        );
        assert_eq!(key, follower_key);
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (follower_tx, mut follower_rx) = oneshot::channel();
        let (other_tx, other_rx) = oneshot::channel();
        let handler_guard = Arc::new(Mutex::new(()));
        let first_guard = Arc::clone(&handler_guard);

        queues
            .enqueue(
                key,
                access,
                QueuedInitializedRequest::new(gate(), async move {
                    let _guard = first_guard.lock().await;
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    panic!("test serialized handler panic");
                }),
            )
            .await;
        timeout(queue_drain_timeout(), started_rx)
            .await
            .unwrap()
            .unwrap();
        queues
            .enqueue(
                follower_key,
                follower_access,
                QueuedInitializedRequest::new(gate(), async move {
                    let _guard = handler_guard.try_lock().unwrap();
                    follower_tx.send(()).unwrap();
                }),
            )
            .await;
        queues
            .enqueue(
                RequestSerializationQueueKey::Thread {
                    thread_id: "thread-b".to_string(),
                },
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    other_tx.send(()).unwrap();
                }),
            )
            .await;
        timeout(queue_drain_timeout(), other_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            follower_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );

        release_tx.send(()).unwrap();
        timeout(queue_drain_timeout(), follower_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn closed_gate_request_is_skipped_and_following_requests_continue() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let live_gate = gate();
        let closed_gate = gate();
        closed_gate.close().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (blocked_tx, blocked_rx) = oneshot::channel::<()>();

        {
            let tx = tx.clone();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(Arc::clone(&live_gate), async move {
                        tx.send(FIRST_REQUEST_VALUE)
                            .expect("receiver should be open");
                        let _ = blocked_rx.await;
                    }),
                )
                .await;
        }
        {
            let tx = tx.clone();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(closed_gate, async move {
                        tx.send(SECOND_REQUEST_VALUE)
                            .expect("receiver should be open");
                    }),
                )
                .await;
        }
        {
            let tx = tx.clone();
            queues
                .enqueue(
                    key,
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(live_gate, async move {
                        tx.send(THIRD_REQUEST_VALUE)
                            .expect("receiver should be open");
                    }),
                )
                .await;
        }
        drop(tx);

        assert_eq!(
            timeout(queue_drain_timeout(), rx.recv())
                .await
                .expect("timed out waiting for first request"),
            Some(FIRST_REQUEST_VALUE)
        );
        blocked_tx
            .send(())
            .expect("blocked request should be waiting");

        let mut values = Vec::new();
        while let Some(value) = timeout(queue_drain_timeout(), rx.recv())
            .await
            .expect("timed out waiting for queue to drain")
        {
            values.push(value);
        }

        assert_eq!(values, vec![THIRD_REQUEST_VALUE]);
    }

    #[tokio::test]
    async fn shutdown_of_live_gate_skips_already_queued_requests() {
        let queues = RequestSerializationQueues::default();
        let admission = crate::turn_admission::TurnAdmission::default();
        let active = admission.subscribe_active();
        let permit = admission.admit().expect("admit queued request");
        let key = RequestSerializationQueueKey::Global("test");
        let live_gate = gate();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (blocked_tx, blocked_rx) = oneshot::channel::<()>();

        {
            let tx = tx.clone();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(Arc::clone(&live_gate), async move {
                        tx.send(FIRST_REQUEST_VALUE)
                            .expect("receiver should be open");
                        let _ = blocked_rx.await;
                    }),
                )
                .await;
        }
        {
            let tx = tx.clone();
            queues
                .enqueue(
                    key,
                    RequestSerializationAccess::Exclusive,
                    QueuedInitializedRequest::new(live_gate.clone(), async move {
                        let _permit = permit;
                        tx.send(SECOND_REQUEST_VALUE)
                            .expect("receiver should be open");
                    }),
                )
                .await;
        }
        drop(tx);

        assert_eq!(
            timeout(queue_drain_timeout(), rx.recv())
                .await
                .expect("timed out waiting for first request"),
            Some(FIRST_REQUEST_VALUE)
        );

        admission.begin_drain();
        assert_eq!(*active.borrow(), 1);
        live_gate.close().await;
        queues.discard_closed().await;
        assert_eq!(*active.borrow(), 0);

        let gate_for_shutdown = Arc::clone(&live_gate);
        let shutdown_task = tokio::spawn(async move {
            gate_for_shutdown.shutdown().await;
        });

        timeout(shutdown_wait_timeout(), shutdown_task)
            .await
            .expect_err("shutdown should wait for the running request");

        blocked_tx
            .send(())
            .expect("blocked request should still be waiting");

        assert_eq!(
            timeout(queue_drain_timeout(), rx.recv())
                .await
                .expect("timed out waiting for queue to drain"),
            None
        );
    }

    #[tokio::test]
    async fn same_key_shared_reads_run_concurrently() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let (blocker_started_tx, blocker_started_rx) = oneshot::channel::<()>();
        let (blocker_release_tx, blocker_release_rx) = oneshot::channel::<()>();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (release_tx, _) = broadcast::channel::<()>(/*capacity*/ 1);

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    blocker_started_tx
                        .send(())
                        .expect("receiver should be open");
                    let _ = blocker_release_rx.await;
                }),
            )
            .await;
        timeout(queue_drain_timeout(), blocker_started_rx)
            .await
            .expect("blocker should start")
            .expect("sender should be open");

        for value in [FIRST_REQUEST_VALUE, SECOND_REQUEST_VALUE] {
            let started_tx = started_tx.clone();
            let mut release_rx = release_tx.subscribe();
            queues
                .enqueue(
                    key.clone(),
                    RequestSerializationAccess::SharedRead,
                    QueuedInitializedRequest::new(gate(), async move {
                        started_tx.send(value).expect("receiver should be open");
                        let _ = release_rx.recv().await;
                    }),
                )
                .await;
        }
        drop(started_tx);
        blocker_release_tx
            .send(())
            .expect("blocker should still be waiting");

        let mut started = Vec::new();
        for _ in 0..2 {
            started.push(
                timeout(queue_drain_timeout(), started_rx.recv())
                    .await
                    .expect("timed out waiting for shared read")
                    .expect("sender should be open"),
            );
        }
        assert_eq!(started, vec![FIRST_REQUEST_VALUE, SECOND_REQUEST_VALUE]);

        release_tx
            .send(())
            .expect("shared reads should still be waiting");
    }

    #[tokio::test]
    async fn later_shared_read_joins_running_shared_read() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let (first_started_tx, first_started_rx) = oneshot::channel::<()>();
        let (first_release_tx, first_release_rx) = oneshot::channel::<()>();
        let (later_started_tx, later_started_rx) = oneshot::channel::<()>();

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    first_started_tx.send(()).expect("receiver should be open");
                    let _ = first_release_rx.await;
                }),
            )
            .await;
        timeout(queue_drain_timeout(), first_started_rx)
            .await
            .expect("first read should start")
            .expect("sender should be open");

        queues
            .enqueue(
                key,
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    later_started_tx.send(()).expect("receiver should be open");
                }),
            )
            .await;

        timeout(queue_drain_timeout(), later_started_rx)
            .await
            .expect("later read should join the running read")
            .expect("sender should be open");
        first_release_tx
            .send(())
            .expect("first read should still be waiting");
    }

    #[tokio::test]
    async fn later_shared_read_waits_behind_writer_queued_during_running_read() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let (first_read_started_tx, first_read_started_rx) = oneshot::channel::<()>();
        let (first_read_release_tx, first_read_release_rx) = oneshot::channel::<()>();
        let (write_started_tx, write_started_rx) = oneshot::channel::<()>();
        let (write_release_tx, write_release_rx) = oneshot::channel::<()>();
        let (later_read_started_tx, later_read_started_rx) = oneshot::channel::<()>();

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    first_read_started_tx
                        .send(())
                        .expect("receiver should be open");
                    let _ = first_read_release_rx.await;
                }),
            )
            .await;
        timeout(queue_drain_timeout(), first_read_started_rx)
            .await
            .expect("first read should start")
            .expect("sender should be open");

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    write_started_tx.send(()).expect("receiver should be open");
                    let _ = write_release_rx.await;
                }),
            )
            .await;
        queues
            .enqueue(
                key,
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    later_read_started_tx
                        .send(())
                        .expect("receiver should be open");
                }),
            )
            .await;

        let mut write_started_rx = Box::pin(write_started_rx);
        timeout(shutdown_wait_timeout(), &mut write_started_rx)
            .await
            .expect_err("write should wait for the running read");
        let mut later_read_started_rx = Box::pin(later_read_started_rx);
        timeout(shutdown_wait_timeout(), &mut later_read_started_rx)
            .await
            .expect_err("later read should wait behind the queued write");

        first_read_release_tx
            .send(())
            .expect("first read should still be waiting");
        timeout(queue_drain_timeout(), &mut write_started_rx)
            .await
            .expect("write should start after the running read finishes")
            .expect("sender should be open");
        timeout(shutdown_wait_timeout(), &mut later_read_started_rx)
            .await
            .expect_err("later read should wait for the running write");

        write_release_tx
            .send(())
            .expect("write should still be waiting");
        timeout(queue_drain_timeout(), &mut later_read_started_rx)
            .await
            .expect("later read should start after the write finishes")
            .expect("sender should be open");
    }

    #[tokio::test]
    async fn startup_config_reads_run_concurrently_and_exclude_writes() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("config");
        let (blocker_started_tx, blocker_started_rx) = oneshot::channel::<()>();
        let (blocker_release_tx, blocker_release_rx) = oneshot::channel::<()>();
        let (read_started_tx, mut read_started_rx) = mpsc::unbounded_channel();
        let (read_release_tx, _) = broadcast::channel::<()>(/*capacity*/ 1);
        let (write_started_tx, write_started_rx) = oneshot::channel::<()>();

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    blocker_started_tx
                        .send(())
                        .expect("receiver should be open");
                    let _ = blocker_release_rx.await;
                }),
            )
            .await;
        timeout(queue_drain_timeout(), blocker_started_rx)
            .await
            .expect("blocker should start")
            .expect("sender should be open");

        for (value, request) in [
            (
                FIRST_REQUEST_VALUE,
                ClientRequest::HooksList {
                    request_id: RequestId::Integer(i64::from(FIRST_REQUEST_VALUE)),
                    params: HooksListParams::default(),
                },
            ),
            (
                SECOND_REQUEST_VALUE,
                ClientRequest::ConfigRequirementsRead {
                    request_id: RequestId::Integer(i64::from(SECOND_REQUEST_VALUE)),
                    params: None,
                },
            ),
        ] {
            let read_started_tx = read_started_tx.clone();
            let mut read_release_rx = read_release_tx.subscribe();
            let (request_key, access) = RequestSerializationQueueKey::from_scope(
                ConnectionId(0),
                request
                    .serialization_scope()
                    .expect("startup config reads should be serialized"),
            );
            queues
                .enqueue(
                    request_key,
                    access,
                    QueuedInitializedRequest::new(gate(), async move {
                        read_started_tx
                            .send(value)
                            .expect("receiver should be open");
                        let _ = read_release_rx.recv().await;
                    }),
                )
                .await;
        }

        let config_write = ClientRequest::ConfigBatchWrite {
            request_id: RequestId::Integer(i64::from(THIRD_REQUEST_VALUE)),
            params: ConfigBatchWriteParams {
                edits: Vec::new(),
                file_path: None,
                expected_version: None,
                reload_user_config: false,
            },
        };
        let (write_key, write_access) = RequestSerializationQueueKey::from_scope(
            ConnectionId(0),
            config_write
                .serialization_scope()
                .expect("config writes should be serialized"),
        );
        queues
            .enqueue(
                write_key,
                write_access,
                QueuedInitializedRequest::new(gate(), async move {
                    write_started_tx.send(()).expect("receiver should be open");
                }),
            )
            .await;
        drop(read_started_tx);
        blocker_release_tx
            .send(())
            .expect("blocker should still be waiting");

        for _ in 0..2 {
            timeout(queue_drain_timeout(), read_started_rx.recv())
                .await
                .expect("timed out waiting for shared read")
                .expect("sender should be open");
        }
        let mut write_started_rx = Box::pin(write_started_rx);
        timeout(shutdown_wait_timeout(), &mut write_started_rx)
            .await
            .expect_err("write should wait for running shared reads");

        read_release_tx
            .send(())
            .expect("shared reads should still be waiting");
        timeout(queue_drain_timeout(), &mut write_started_rx)
            .await
            .expect("write should start after shared reads finish")
            .expect("sender should be open");
    }

    #[tokio::test]
    async fn later_shared_reads_do_not_jump_ahead_of_queued_write() {
        let queues = RequestSerializationQueues::default();
        let key = RequestSerializationQueueKey::Global("test");
        let (blocker_started_tx, blocker_started_rx) = oneshot::channel::<()>();
        let (blocker_release_tx, blocker_release_rx) = oneshot::channel::<()>();
        let (first_read_started_tx, first_read_started_rx) = oneshot::channel::<()>();
        let (first_read_release_tx, first_read_release_rx) = oneshot::channel::<()>();
        let (write_started_tx, write_started_rx) = oneshot::channel::<()>();
        let (write_release_tx, write_release_rx) = oneshot::channel::<()>();
        let (later_read_started_tx, later_read_started_rx) = oneshot::channel::<()>();

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    blocker_started_tx
                        .send(())
                        .expect("receiver should be open");
                    let _ = blocker_release_rx.await;
                }),
            )
            .await;
        timeout(queue_drain_timeout(), blocker_started_rx)
            .await
            .expect("blocker should start")
            .expect("sender should be open");

        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    first_read_started_tx
                        .send(())
                        .expect("receiver should be open");
                    let _ = first_read_release_rx.await;
                }),
            )
            .await;
        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::Exclusive,
                QueuedInitializedRequest::new(gate(), async move {
                    write_started_tx.send(()).expect("receiver should be open");
                    let _ = write_release_rx.await;
                }),
            )
            .await;
        queues
            .enqueue(
                key.clone(),
                RequestSerializationAccess::SharedRead,
                QueuedInitializedRequest::new(gate(), async move {
                    later_read_started_tx
                        .send(())
                        .expect("receiver should be open");
                }),
            )
            .await;
        blocker_release_tx
            .send(())
            .expect("blocker should still be waiting");

        timeout(queue_drain_timeout(), first_read_started_rx)
            .await
            .expect("first read should start")
            .expect("sender should be open");
        let mut write_started_rx = Box::pin(write_started_rx);
        timeout(shutdown_wait_timeout(), &mut write_started_rx)
            .await
            .expect_err("write should wait for the first read");
        let mut later_read_started_rx = Box::pin(later_read_started_rx);
        timeout(shutdown_wait_timeout(), &mut later_read_started_rx)
            .await
            .expect_err("later read should wait behind the queued write");

        first_read_release_tx
            .send(())
            .expect("first read should still be waiting");
        timeout(queue_drain_timeout(), &mut write_started_rx)
            .await
            .expect("write should start after the first read")
            .expect("sender should be open");
        timeout(shutdown_wait_timeout(), &mut later_read_started_rx)
            .await
            .expect_err("later read should still wait while the write is running");

        write_release_tx
            .send(())
            .expect("write should still be waiting");
        timeout(queue_drain_timeout(), &mut later_read_started_rx)
            .await
            .expect("later read should start after the write")
            .expect("sender should be open");
    }
}
