use super::*;
use crate::environment_selection::InitialTurnEnvironmentRecovery;
use crate::mcp::McpEnvironmentScope;
use crate::mcp::McpThreadIdentity;
use crate::session::mcp_runtime::McpPublishOutcome;
use crate::tools::handlers::resolve_tool_environment;
use futures::SinkExt;
use futures::StreamExt;
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

#[test_case::test_case(false; "shutdown")]
#[test_case::test_case(true; "disabled_required_reload")]
#[tokio::test]
async fn invalidated_late_publication_revokes_captured_worker(disabled_required: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("address");
    let read_started = Arc::new(Notify::new());
    let release_read = Arc::new(Notify::new());
    let process_starts = Arc::new(AtomicUsize::new(0));
    let server = {
        let read_started = Arc::clone(&read_started);
        let release_read = Arc::clone(&release_read);
        let process_starts = Arc::clone(&process_starts);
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
                        read_started.notify_one();
                        release_read.notified().await;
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
    let (session, turn) = make_session_and_context().await;
    let session = Arc::new(session);
    let _refresh = session
        .mcp_refresh
        .acquire("test")
        .await
        .expect("refresh permit");
    let _ = session.mcp_refresh.take_pending();
    let remote = Arc::new(
        codex_exec_server::Environment::create_for_tests(Some(format!("ws://{address}")))
            .expect("remote environment"),
    );
    remote.wait_until_ready().await.expect("remote connection");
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
    let desired = session
        .latest_mcp_desired_state(
            session.services.auth_manager.auth_cached(),
            environments.clone(),
        )
        .await;
    let selections = environments.all_selections();
    let projection = session
        .services
        .mcp_manager
        .runtime_config_for_step(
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
            &[],
            None,
            None,
        )
        .await;
    let publication = {
        let session = Arc::clone(&session);
        tokio::spawn(async move {
            session
                .publish_mcp_runtime(
                    &desired,
                    projection,
                    &[],
                    None,
                    codex_mcp::McpConnectionPoolMode::Reuse,
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), read_started.notified())
        .await
        .expect("target config read started");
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
    assert!(resolve_tool_environment(&environments, Some("late-worker")).is_err());
    std::assert_eq!(process_starts.load(Ordering::Relaxed), 0);
    server.abort();
}
