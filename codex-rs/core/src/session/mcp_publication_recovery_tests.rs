use super::*;
use crate::environment_selection::InitialTurnEnvironmentRecovery;
use crate::mcp::McpEnvironmentScope;
use crate::mcp::McpThreadIdentity;
use crate::session::mcp_runtime::McpPublishOutcome;
use futures::SinkExt;
use futures::StreamExt;
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

#[path = "worker_publication_tests.rs"]
mod worker_publication_tests;

#[test_case::test_case(false; "shutdown")]
#[test_case::test_case(true; "disabled_required_reload")]
#[tokio::test]
async fn invalidated_late_publication_revokes_captured_worker(disabled_required: bool) {
    check_late_publication(Some(disabled_required)).await;
}

#[tokio::test]
async fn unrelated_refresh_never_rereads_an_admitted_worker() {
    check_late_publication(None).await;
}

async fn paused_executor(
    read_started: &Arc<Notify>,
    release_read: &Arc<Notify>,
    process_starts: &Arc<AtomicUsize>,
) -> (
    Arc<codex_exec_server::Environment>,
    tokio::task::JoinHandle<()>,
) {
    let (url, server) = executor_server(
        Some((Arc::clone(read_started), Arc::clone(release_read))),
        process_starts,
    )
    .await;
    let remote = Arc::new(
        codex_exec_server::Environment::create_for_tests(Some(url)).expect("remote environment"),
    );
    remote.wait_until_ready().await.expect("remote connection");
    (remote, server)
}

async fn executor_server(
    pause: Option<(Arc<Notify>, Arc<Notify>)>,
    process_starts: &Arc<AtomicUsize>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("address");
    let server = {
        let process_starts = Arc::clone(process_starts);
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("connection");
            let mut websocket = accept_async(stream).await.expect("websocket");
            while let Some(Ok(frame)) = websocket.next().await {
                let Message::Text(text) = frame else { continue };
                let request: serde_json::Value = serde_json::from_str(&text).expect("request");
                let result = match request["method"].as_str() {
                    Some("initialize") => json!({"sessionId": "test-session"}),
                    Some("initialized") => continue,
                    Some("environment/info") => json!({
                        "shell": {"name": "bash", "path": "/bin/bash"},
                        "capabilities": {"environmentConfigRead": true}
                    }),
                    Some("environmentConfig/read") => {
                        if let Some((started, release)) = &pause {
                            started.notify_one();
                            release.notified().await;
                        }
                        json!({
                            "codexHomeDir": "file:///codex-home",
                            "config": {"layers": [], "cloudInsertionIndex": 0},
                            "requirements": {"layers": [], "cloudInsertionIndex": 0}
                        })
                    }
                    Some("process/start") => {
                        process_starts.fetch_add(1, Ordering::Relaxed);
                        panic!("revoked worker must not dispatch process/start")
                    }
                    other => panic!("unexpected executor request: {other:?}"),
                };
                websocket
                    .send(Message::Text(
                        json!({"id": request["id"], "result": result})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .expect("response");
            }
        })
    };
    (format!("ws://{address}"), server)
}

#[tokio::test]
async fn executor_config_reads_overlap_during_mcp_refresh() {
    let (session, turn) = make_session_and_context().await;
    let session = Arc::new(session);
    let _refresh = session
        .mcp_refresh
        .acquire("test")
        .await
        .expect("refresh permit");
    let _ = session.mcp_refresh.take_pending();
    let local = turn.initial_environments.primary().expect("local").clone();
    let mut environments = TurnEnvironmentSnapshot {
        environments: vec![TurnEnvironmentState::Ready(local.clone())],
        ..Default::default()
    };
    let process_starts = Arc::new(AtomicUsize::new(0));
    let mut peers = Vec::new();
    for name in ["first", "second"] {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (remote, server) = paused_executor(&started, &release, &process_starts).await;
        let mut selection = local.selection.clone();
        selection.environment_id = name.to_string();
        environments
            .environments
            .push(TurnEnvironmentState::Ready(TurnEnvironment::new(
                selection,
                EnvironmentConfigOrigin::Thread,
                remote,
                None,
            )));
        peers.push((started, release, server));
    }
    let publication = publish(&session, &environments);
    // Both requests must start before either response. A serial reader instead
    // holds the refresh permit until every executor times out in turn.
    tokio::time::timeout(Duration::from_secs(5), async {
        for (started, _, _) in &peers {
            started.notified().await;
        }
    })
    .await
    .expect("both executor reads started");
    for (_, release, _) in peers.iter().rev() {
        release.notify_one();
    }
    assert!(matches!(
        publication.await.unwrap(),
        McpPublishOutcome::Published
    ));
    std::assert_eq!(process_starts.load(Ordering::Relaxed), 0);
    for (_, _, server) in peers {
        server.abort();
    }
}

async fn check_late_publication(disabled_required: Option<bool>) {
    let read_started = Arc::new(Notify::new());
    let release_read = Arc::new(Notify::new());
    let process_starts = Arc::new(AtomicUsize::new(0));
    let (remote, server) = paused_executor(&read_started, &release_read, &process_starts).await;
    let (session, turn) = make_session_and_context().await;
    let session = Arc::new(session);
    let _refresh = session
        .mcp_refresh
        .acquire("test")
        .await
        .expect("refresh permit");
    let _ = session.mcp_refresh.take_pending();
    let revoked = CancellationToken::new();
    let bound = remote
        .connected_initial_default_recovery_view(revoked.clone())
        .expect("bound remote connection");
    let local = turn.initial_environments.primary().expect("local").clone();
    let mut selection = local.selection.clone();
    selection.environment_id = "late-worker".to_string();
    let mut rejection = selection.clone();
    rejection.config = EnvironmentConfigState::StartupUnavailable;
    let recovery = InitialTurnEnvironmentRecovery::pending_for_test(rejection, revoked.clone());
    let mut worker = TurnEnvironment::new(
        selection,
        EnvironmentConfigOrigin::Thread,
        Arc::new(bound),
        None,
    );
    worker.initial_recovery = Some(Arc::clone(&recovery));
    let environments = TurnEnvironmentSnapshot {
        environments: vec![
            TurnEnvironmentState::Ready(local),
            TurnEnvironmentState::Ready(worker),
        ],
        ..Default::default()
    };
    let publication = publish(&session, &environments);
    tokio::time::timeout(Duration::from_secs(5), read_started.notified())
        .await
        .expect("target config read started");
    let Some(disabled_required) = disabled_required else {
        release_read.notify_one();
        assert!(matches!(
            publication.await.unwrap(),
            McpPublishOutcome::Published
        ));
        assert!(!recovery.reuse_unrelated_mcp_pending());
        // The executor is connected but will never answer another config read.
        tokio::select! {
            _ = read_started.notified() => panic!("refresh contacted the admitted worker"),
            result = publish(&session, &environments) => assert!(matches!(result.unwrap(), McpPublishOutcome::Published)),
        }
        assert!(!revoked.is_cancelled());
        std::assert_eq!(process_starts.load(Ordering::Relaxed), 0);
        server.abort();
        return;
    };
    if disabled_required {
        let original = session.get_config().await;
        let mut next = original.as_ref().clone();
        let server: McpServerConfig = serde_json::from_value(json!({
            "command": "synthetic-required-mcp", "enabled": false, "required": true
        }))
        .expect("disabled required server");
        next.mcp_servers
            .set(HashMap::from([("disabled_required".to_string(), server)]))
            .expect("updated MCP config");
        assert!(matches!(
            session.refresh_mcp_config(original, next).await,
            crate::codex_thread::ConfigRefreshOutcome::Published
        ));
        let current = session.get_config().await;
        let effective = current
            .mcp_servers
            .get()
            .get("disabled_required")
            .expect("the child session received the reload");
        assert!(effective.required);
        assert!(!effective.enabled);
        assert!(
            session
                .mcp_refresh
                .has_pending_reason(McpRefreshReason::McpConfigReloaded)
        );
    } else {
        session.services.mcp_runtime.shutdown().await;
    }
    release_read.notify_one();
    let outcome = tokio::time::timeout(Duration::from_secs(5), publication)
        .await
        .expect("publication completes")
        .expect("publication task");
    assert!(matches!(outcome, McpPublishOutcome::NotPublished));
    assert!(revoked.is_cancelled());
    assert!(environments.resolve_env(Some("late-worker")).is_err());
    std::assert_eq!(process_starts.load(Ordering::Relaxed), 0);
    server.abort();
}

fn publish(
    session: &Arc<Session>,
    environments: &TurnEnvironmentSnapshot,
) -> tokio::task::JoinHandle<McpPublishOutcome> {
    let session = Arc::clone(session);
    let environments = environments.clone();
    tokio::spawn(async move {
        let selections = environments.all_selections();
        let desired = session
            .latest_mcp_desired_state(session.services.auth_manager.auth_cached(), environments)
            .await;
        let projection = session.services.mcp_manager.runtime_config_for_step(
            &desired.config,
            &session.services.mcp_thread_init,
            &session.services.thread_extension_data,
            McpThreadIdentity {
                auth_changed: false,
                session_source: &desired.session_source,
                originator: &desired.originator,
                disabled_plugin_ids: &desired.disabled_plugin_ids,
                environments: McpEnvironmentScope::Selected(&selections),
            },
            Vec::new(),
            None,
            None,
        );
        session
            .publish_mcp_runtime(
                &desired,
                Box::pin(projection),
                None,
                codex_mcp::McpConnectionPoolMode::Reuse,
            )
            .await
    })
}
