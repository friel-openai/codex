//! A peer can stop answering one socket without reporting a disconnect.

use super::*;
use codex_config::ScopedSkillsConfig;
use codex_exec_server_protocol::JSONRPCRequest;
use pretty_assertions::assert_eq;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::handshake::server::Request;
use tokio_tungstenite::tungstenite::handshake::server::Response;

async fn accept_worker(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = listener.accept().await.unwrap();
    accept_hdr_async(stream, |request: &Request, response: Response| {
        assert_eq!(request.headers()["authorization"], "Bearer test");
        Ok(response)
    })
    .await
    .unwrap()
}

async fn worker() -> (
    TcpListener,
    LazyRemoteExecServerClient,
    Environment,
    WebSocketStream<TcpStream>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut http_headers = HeaderMap::new();
    http_headers.insert("authorization", "Bearer test".parse().unwrap());
    let lazy = LazyRemoteExecServerClient::new(
        ExecServerTransportParams::WebSocketUrl {
            websocket_url: format!("ws://{}", listener.local_addr().unwrap()),
            connect_timeout: Duration::from_secs(1),
            initialize_timeout: Duration::from_secs(1),
            http_headers,
        },
        HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault),
    );
    let environment =
        Environment::remote_with_client(lazy.clone(), None, ScopedSkillsConfig::default());
    let (connected, socket) = tokio::join!(lazy.get(), async {
        let mut socket = accept_worker(&listener).await;
        complete_websocket_initialize_with_environment_info(
            &mut socket,
            "original",
            None,
            Some(EnvironmentInfo::local()),
        )
        .await;
        socket
    });
    connected.unwrap();
    (listener, lazy, environment, socket)
}

async fn request(socket: &mut WebSocketStream<TcpStream>, method: &str) -> JSONRPCRequest {
    let JSONRPCMessage::Request(request) = read_jsonrpc_websocket(socket).await else {
        panic!("expected {method}");
    };
    assert_eq!(request.method, method);
    request
}

async fn reply(
    socket: &mut WebSocketStream<TcpStream>,
    request: JSONRPCRequest,
    result: impl serde::Serialize,
) {
    write_jsonrpc_websocket(
        socket,
        JSONRPCMessage::Response(JSONRPCResponse {
            id: request.id,
            result: serde_json::to_value(result).unwrap(),
        }),
    )
    .await;
}

// Advance only after the peer observes each request. Keep real time for network I/O.
async fn elapse(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn status_reports_a_silent_socket_without_recovering_it() {
    let (_listener, lazy, environment, mut first) = worker().await;
    let original = lazy.connected_view().unwrap();
    let mut status = Box::pin(environment.status());
    assert!(futures::poll!(&mut status).is_pending());
    request(&mut first, "environment/status").await;
    elapse(8).await;
    assert!(matches!(
        timeout(Duration::from_secs(1), status).await,
        Ok(EnvironmentObservedStatus::Disconnected { error }) if error.contains("timed out")
    ));
    original.check_connected_view().unwrap();
    let (status, ()) = tokio::join!(environment.status(), async {
        let next = request(&mut first, "environment/status").await;
        reply(&mut first, next, serde_json::json!({"status": "ready"})).await;
    });
    assert_eq!(status, EnvironmentObservedStatus::Ready);
}

#[tokio::test(start_paused = true)]
async fn status_deadline_includes_a_full_send_queue() {
    let mut peer = ControlledStartPeer::connect().await;
    let rpc = peer.client.rpc_client_without_recovery().unwrap();
    peer.outgoing
        .try_send(JSONRPCMessage::Notification(JSONRPCNotification {
            method: "queue-filler".to_string(),
            params: None,
        }))
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(12), peer.client.environment_status()).await,
        Ok(Err(ExecServerError::RpcTimedOut { .. }))
    ));
    assert_eq!(rpc.pending_request_count().await, 0);
    assert!(matches!(
        peer.requests.try_recv(),
        Ok(JSONRPCMessage::Notification(_))
    ));
    assert!(matches!(
        peer.requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!rpc.is_disconnected());
}

#[tokio::test]
async fn status_rejects_a_ready_reply_from_a_superseded_registration() {
    let (_listener, lazy, environment, mut first) = worker().await;
    let mut status = Box::pin(environment.status());
    assert!(futures::poll!(&mut status).is_pending());
    let stale = request(&mut first, "environment/status").await;
    lazy.retire_registry_views();
    reply(&mut first, stale, serde_json::json!({"status": "ready"})).await;
    assert!(matches!(
        status.await,
        EnvironmentObservedStatus::Disconnected { .. }
    ));
}

#[tokio::test]
async fn cancelled_force_info_does_not_recover_or_consume_a_later_reply() {
    let (_listener, lazy, environment, mut socket) = worker().await;
    let original = lazy.connected_view().unwrap();
    let mut cancelled = Box::pin(environment.force_info());
    assert!(futures::poll!(&mut cancelled).is_pending());
    let late = request(&mut socket, "environment/info").await;
    drop(cancelled);
    elapse(16).await;
    original.check_connected_view().unwrap();
    let mut fresh = EnvironmentInfo::local();
    fresh.shell.name = "fresh".to_owned();
    let (result, ()) = tokio::join!(environment.force_info(), async {
        let next = request(&mut socket, "environment/info").await;
        reply(&mut socket, late, EnvironmentInfo::local()).await;
        reply(&mut socket, next, &fresh).await;
    });
    assert_eq!(result.unwrap(), fresh);
}

#[tokio::test]
async fn cancelled_recovery_waiter_leaves_one_session_for_the_next_reader() {
    let (listener, lazy, environment, mut first) = worker().await;
    let original = lazy.get().await.unwrap();
    let mut read = Box::pin(environment.force_info());
    assert!(futures::poll!(&mut read).is_pending());
    request(&mut first, "environment/info").await;
    elapse(6).await;
    let mut resumed = tokio::select! {
        socket = timeout(Duration::from_secs(2), accept_worker(&listener)) => socket.unwrap(),
        result = &mut read => panic!("expected to wait for resume: {result:?}"),
    };
    drop(read);
    let (next, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(environment.force_info(), async {
            complete_websocket_initialize(&mut resumed, "original", Some("original")).await;
            let info = request(&mut resumed, "environment/info").await;
            reply(&mut resumed, info, EnvironmentInfo::local()).await;
        })
    })
    .await
    .unwrap();
    next.unwrap();
    assert!(Arc::ptr_eq(
        &original.inner,
        &lazy.get().await.unwrap().inner
    ));
}

#[tokio::test]
async fn force_info_refuses_a_different_session_instead_of_starting_over() {
    let (listener, lazy, environment, mut first) = worker().await;
    let mut read = Box::pin(environment.force_info());
    assert!(futures::poll!(&mut read).is_pending());
    request(&mut first, "environment/info").await;
    elapse(6).await;
    let (result, _socket) = timeout(Duration::from_secs(2), async {
        tokio::join!(read, async {
            let mut socket = accept_worker(&listener).await;
            let init = request(&mut socket, INITIALIZE_METHOD).await;
            assert_eq!(init.params.as_ref().unwrap()["resumeSessionId"], "original");
            reply(
                &mut socket,
                init,
                InitializeResponse {
                    session_id: "different".to_string(),
                    environment_info: None,
                },
            )
            .await;
            socket
        })
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(lazy.connected_view().is_err());
}

#[tokio::test]
async fn replacing_the_registration_rejects_stale_info_and_prevents_recovery() {
    let (_listener, lazy, environment, mut socket) = worker().await;
    let mut read = Box::pin(environment.force_info());
    assert!(futures::poll!(&mut read).is_pending());
    let stale = request(&mut socket, "environment/info").await;
    lazy.retire_registry_views();
    reply(&mut socket, stale, EnvironmentInfo::local()).await;
    assert!(matches!(read.await, Err(ExecServerError::Disconnected(_))));
    assert!(matches!(
        environment.prepare_requested_worker().await,
        Err(ExecServerError::Disconnected(_))
    ));
    assert!(lazy.connected_view().is_ok());
}

#[tokio::test]
async fn requested_worker_must_rebind_and_reread_metadata_after_recovery() {
    let (listener, lazy, environment, mut first) = worker().await;
    let revoked = CancellationToken::new();
    let original = environment
        .connected_requested_worker_view(revoked.clone())
        .unwrap();
    let mut demand = Box::pin(environment.prepare_requested_worker());
    assert!(futures::poll!(&mut demand).is_pending());
    request(&mut first, "environment/info").await;
    elapse(1).await;
    let (result, mut resumed) = timeout(Duration::from_secs(2), async {
        tokio::join!(demand, async {
            let mut socket = accept_worker(&listener).await;
            complete_websocket_initialize(&mut socket, "original", Some("original")).await;
            let info = request(&mut socket, "environment/info").await;
            reply(&mut socket, info, EnvironmentInfo::local()).await;
            socket
        })
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(original.check_connected_view().is_err());
    let bound = environment
        .connected_requested_worker_view(revoked.clone())
        .unwrap();
    let mut current = EnvironmentInfo::local();
    current.shell.name = "bound".to_owned();
    let (read, ()) = tokio::join!(bound.info(), async {
        let request = request(&mut resumed, "environment/info").await;
        reply(&mut resumed, request, &current).await;
    });
    assert_eq!(read.unwrap(), current);
    revoked.cancel();
    assert!(bound.check_connected_view().is_err());
    assert!(lazy.connected_view().is_ok());
}

#[test_case::test_case(true; "requested_attachment")]
#[test_case::test_case(false; "registered_client")]
#[tokio::test]
async fn concurrent_force_info_resumes_once_and_collects_the_same_process(bound: bool) {
    let (listener, lazy, environment, mut first) = worker().await;
    let original = if bound {
        lazy.connected_registry_view(
            CancellationToken::new(),
            super::super::RegistryView::Requested,
        )
        .unwrap()
        .get()
        .await
        .unwrap()
    } else {
        lazy.get().await.unwrap()
    };
    let process_id = ProcessId::from("only-command");
    let (started, ()) = tokio::join!(
        original.start_process(
            controlled_start_params(process_id.clone()),
            crate::ExecStartOptions::default(),
        ),
        async {
            let start = request(&mut first, EXEC_METHOD).await;
            reply(
                &mut first,
                start,
                ExecResponse {
                    process_id: process_id.clone(),
                    sandbox_type: None,
                },
            )
            .await;
        }
    );
    let session = started.unwrap();
    let mut events = session.subscribe_events();
    let mut write = Box::pin(session.write(b"once".to_vec()));
    assert!(futures::poll!(&mut write).is_pending());
    request(&mut first, EXEC_WRITE_METHOD).await;
    let mut reads =
        Box::pin(async { tokio::join!(environment.force_info(), environment.force_info()) });
    assert!(futures::poll!(&mut reads).is_pending());
    for _ in 0..2 {
        request(&mut first, "environment/info").await;
    }
    elapse(6).await;
    let mut fresh = EnvironmentInfo::local();
    fresh.shell.name = "fresh".to_string();
    let ((left, right), mut resumed) = timeout(Duration::from_secs(2), async {
        tokio::join!(reads, async {
            let mut socket = accept_worker(&listener).await;
            complete_websocket_initialize(&mut socket, "original", Some("original")).await;
            let read = request(&mut socket, EXEC_READ_METHOD).await;
            let params: crate::protocol::ReadParams =
                serde_json::from_value(read.params.clone().unwrap()).unwrap();
            assert_eq!(params.process_id, process_id);
            assert_eq!(params.after_seq, Some(0));
            reply(
                &mut socket,
                read,
                ReadResponse {
                    chunks: vec![ProcessOutputChunk {
                        seq: 1,
                        stream: ExecOutputStream::Stdout,
                        chunk: b"recovered".to_vec().into(),
                    }],
                    next_seq: 4,
                    exited: true,
                    exit_code: Some(7),
                    closed: true,
                    failure: None,
                    sandbox_denied: false,
                },
            )
            .await;
            for _ in 0..2 {
                let info = request(&mut socket, "environment/info").await;
                reply(&mut socket, info, &fresh).await;
            }
            socket
        })
    })
    .await
    .expect("silent socket must recover before the caller abandons the request");
    assert_eq!(left.unwrap(), fresh);
    assert_eq!(right.unwrap(), fresh);
    tokio::select! {
        result = &mut write => assert!(matches!(result, Err(ExecServerError::Disconnected(_)))),
        replay = read_jsonrpc_websocket(&mut resumed) => panic!("ambiguous input replayed: {replay:?}"),
    }
    assert!(Arc::ptr_eq(
        &original.inner,
        &lazy.get().await.unwrap().inner
    ));
    assert!(
        matches!(events.recv().await.unwrap(), ExecProcessEvent::Output(chunk)
        if chunk.seq == 1 && chunk.chunk.as_ref() == b"recovered")
    );
    assert!(matches!(
        events.recv().await.unwrap(),
        ExecProcessEvent::Exited {
            seq: 2,
            exit_code: 7,
            ..
        }
    ));
    assert_eq!(
        events.recv().await.unwrap(),
        ExecProcessEvent::Closed { seq: 3 }
    );
    if bound {
        assert!(session.write(b"stale".to_vec()).await.is_err());
    }
    let (status, ()) = tokio::join!(environment.status(), async {
        let next = request(&mut resumed, "environment/status").await;
        reply(&mut resumed, next, serde_json::json!({"status": "ready"})).await;
    });
    assert_eq!(status, EnvironmentObservedStatus::Ready);
}
