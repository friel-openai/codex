//! A failed explicit verification must not invalidate the other workers in the same turn.

use super::begin_selected_turn;
use crate::function_tool::FunctionCallError;
use crate::session::Session;
use crate::session::step_context::StepContext;
use crate::session::tests::make_session_and_context_with_config;
use crate::session::turn_context::TurnContext;
use crate::tools::context::ToolCallSource;
use crate::tools::context::ToolInvocation;
use crate::tools::context::ToolPayload;
use crate::tools::handlers::ExecCommandHandler;
use crate::tools::handlers::unified_exec::exec_environment_for_input;
use crate::tools::registry::ToolExecutor;
use crate::turn_diff_tracker::TurnDiffTracker;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use codex_exec_server::RemoteEnvironmentOptions;
use codex_protocol::config_types::TrustLevel;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::TurnEnvironmentSelection;
use futures::SinkExt;
use futures::StreamExt;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

/// Only required servers are released. Optional startup never answers.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DelayedServer {
    Optional,
    Required,
    Rejected,
}

/// A loopback worker that can lose its connection during an instruction read.
#[derive(Default)]
struct Worker {
    url: OnceLock<String>,
    connections: AtomicUsize,
    hold_next_read: AtomicBool,
    hold_config_read: AtomicBool,
    delayed_server: OnceLock<DelayedServer>,
    http_requests: AtomicUsize,
    discovery_v2: AtomicBool,
    inventory_reads: AtomicUsize,
    reading: Notify,
    resume_read: Notify,
    disconnect: AtomicBool,
    dropped_reads: AtomicUsize,
    starts: AtomicUsize,
}

impl Worker {
    async fn register(
        self: &Arc<Self>,
        session: &Session,
        id: &'static str,
    ) -> AbortOnDropHandle<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.url
            .set(format!("ws://{}", listener.local_addr().unwrap()))
            .unwrap();
        self.upsert(session, id, "Bearer test");
        let worker = Arc::clone(self);
        let serve = move |stream: tokio::net::TcpStream| {
            let worker = Arc::clone(&worker);
            async move {
                let connection = worker.connections.fetch_add(1, Ordering::SeqCst);
                let mut instructions = format!("instructions for {id} on connection {connection}");
                let mut socket = accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let Some(request_id) = request.get("id") else {
                        continue;
                    };
                    let agents_md = request["params"]["path"]
                        .as_str()
                        .is_some_and(|path| path.ends_with("/AGENTS.md"));
                    let mut response = match request["method"].as_str().unwrap() {
                        "initialize" => json!({"result": {"sessionId": id}}),
                        "environment/info" => json!({"result": {
                            "shell": {"name": "bash", "path": "/bin/bash"},
                            "executorVersion": "0.164.0",
                            "capabilities": {
                                "environmentConfigRead": true,
                                "capabilityDiscoveryV2": worker.discovery_v2.load(Ordering::SeqCst)
                            }
                        }}),
                        "capabilities/discoverV2" => {
                            if worker.inventory_reads.fetch_add(1, Ordering::SeqCst) == 0 {
                                worker.reading.notify_one();
                                worker.resume_read.notified().await;
                                instructions.push_str(" revised");
                                json!({"error": {"code": -32603, "message": "inventory unavailable"}})
                            } else {
                                json!({"result": {"plugins": [], "skills": []}})
                            }
                        }
                        "environmentConfig/read" => {
                            if worker.hold_config_read.swap(false, Ordering::SeqCst) {
                                worker.reading.notify_one();
                                worker.resume_read.notified().await;
                            }
                            let mut layers = Vec::new();
                            if let Some(server) = worker.delayed_server.get() {
                                let required = *server != DelayedServer::Optional;
                                layers.push(json!({
                                    "source": "test",
                                    "baseDir": "file:///codex-home",
                                    "toml": format!("[mcp_servers.deferred]\nurl='http://127.0.0.1:9'\nrequired={required}\nstartup_timeout_sec=60")
                                }));
                            }
                            json!({"result": {
                                "codexHomeDir": "file:///codex-home",
                                "config": {"layers": layers, "cloudInsertionIndex": layers.len()},
                                "requirements": {"layers": [], "cloudInsertionIndex": 0}
                            }})
                        }
                        "http/request" => {
                            let server = *worker.delayed_server.get().unwrap();
                            let first = worker.http_requests.fetch_add(1, Ordering::SeqCst) == 0;
                            if server == DelayedServer::Optional {
                                // Withhold only the MCP response. The same worker must
                                // still be able to read instructions and run commands.
                                worker.reading.notify_one();
                                continue;
                            }
                            if first {
                                worker.reading.notify_one();
                                worker.resume_read.notified().await;
                                instructions.push_str(" revised");
                            }
                            let params = &request["params"];
                            let (status, body) = mcp_response(params, server);
                            let stream = params["streamResponse"].as_bool().unwrap_or(false);
                            let encoded = BASE64_STANDARD.encode(body);
                            let reply = json!({"id": request_id, "result": {
                                "status": status, "headers": [{"name":"content-type","value":"application/json"}],
                                "bodyBase64": if stream { "" } else { &encoded }
                            }});
                            if socket
                                .send(Message::Text(reply.to_string().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            if stream {
                                let done = json!({"method": "http/request/bodyDelta", "params": {
                                    "requestId": params["requestId"], "seq": 1, "done": true, "deltaBase64": encoded
                                }});
                                if socket
                                    .send(Message::Text(done.to_string().into()))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            continue;
                        }
                        "fs/getMetadata" if agents_md => json!({"result": {
                            "isDirectory": false, "isFile": true, "isSymlink": false,
                            "size": instructions.len(), "createdAtMs": 0, "modifiedAtMs": 0
                        }}),
                        "fs/getMetadata" => {
                            json!({"error": {"code": -32004, "message": "not found"}})
                        }
                        "fs/readFile" if agents_md => {
                            if worker.hold_next_read.swap(false, Ordering::SeqCst) {
                                worker.reading.notify_one();
                                worker.resume_read.notified().await;
                            }
                            if worker.disconnect.load(Ordering::SeqCst) {
                                worker.dropped_reads.fetch_add(1, Ordering::SeqCst);
                                break;
                            }
                            json!({"result": {"dataBase64": BASE64_STANDARD.encode(&instructions)}})
                        }
                        "process/start" => {
                            worker.starts.fetch_add(1, Ordering::SeqCst);
                            let process = &request["params"]["processId"];
                            for event in [
                                json!({"method": "process/exited", "params": {
                                    "processId": process, "seq": 1, "exitCode": 0, "sandboxDenied": false
                                }}),
                                json!({"method": "process/closed", "params": {"processId": process, "seq": 2}}),
                            ] {
                                socket
                                    .send(Message::Text(event.to_string().into()))
                                    .await
                                    .unwrap();
                            }
                            json!({"result": {"processId": process}})
                        }
                        "process/read" => json!({"result": {
                            "chunks": [], "nextSeq": 3, "exited": true, "closed": true,
                            "exitCode": 0, "sandboxDenied": false
                        }}),
                        "process/terminate" => json!({"result": {"running": false}}),
                        method => panic!("unexpected request on {id}: {method}"),
                    };
                    response["id"] = request_id.clone();
                    if socket
                        .send(Message::Text(response.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        };
        AbortOnDropHandle::new(tokio::spawn(async move {
            // An upsert must invalidate grants even while the old socket is healthy.
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                connections.spawn(serve(stream));
            }
        }))
    }

    fn upsert(&self, session: &Session, id: &str, bearer: &str) {
        session
            .services
            .turn_environments
            .environment_manager()
            .upsert_environment_with_options(
                id.into(),
                RemoteEnvironmentOptions {
                    exec_server_url: self.url.get().unwrap().clone(),
                    connect_timeout: None,
                    http_headers: [("authorization".to_string(), bearer.to_string())].into(),
                },
                Default::default(),
            )
            .unwrap();
    }
}

fn mcp_response(params: &Value, server: DelayedServer) -> (u16, Vec<u8>) {
    if params["method"] != "POST" {
        return (405, Vec::new());
    }
    let bytes = BASE64_STANDARD
        .decode(params["bodyBase64"].as_str().unwrap())
        .unwrap();
    let call: Value = serde_json::from_slice(&bytes).unwrap();
    let reply = match call["method"].as_str().unwrap() {
        "initialize" if server == DelayedServer::Rejected => {
            json!({"error": {"code": -32603, "message": "startup rejected"}})
        }
        "initialize" => json!({"result": {
            "protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
            "serverInfo": {"name": "test", "version": "1"}
        }}),
        "tools/list" => json!({"result": {"tools": []}}),
        "notifications/initialized" => return (202, Vec::new()),
        method => panic!("unexpected MCP request {method}"),
    };
    let mut response = reply;
    response["jsonrpc"] = json!("2.0");
    response["id"] = call["id"].clone();
    (200, serde_json::to_vec(&response).unwrap())
}

async fn request(
    session: &Arc<Session>,
    turn: &Arc<TurnContext>,
    step: &Arc<StepContext>,
    id: &str,
) -> Result<(), String> {
    assert_eq!(step.turn.sub_id, turn.sub_id);
    let mut call = ToolInvocation {
        session: Arc::clone(session),
        step_context: Arc::clone(step),
        cancellation_token: CancellationToken::new(),
        tracker: Arc::new(tokio::sync::Mutex::new(TurnDiffTracker::new())),
        call_id: format!("request-{id}").into(),
        tool_name: codex_tools::ToolName::plain("exec_command"),
        source: ToolCallSource::Direct,
        native_call: None,
        environments: Default::default(),
        payload: ToolPayload::Function {
            arguments: json!({"environment_id": id, "cmd": "echo test"}).to_string(),
        },
    };
    call.environments = match exec_environment_for_input(&call).await {
        Ok(target) => target,
        Err(FunctionCallError::RespondToModel(message)) => return Err(message),
        Err(other) => panic!("unexpected selection failure: {other:?}"),
    };
    assert_eq!(call.environments.single_id(), Some(id));
    let output = ExecCommandHandler::default().handle(call).await.unwrap();
    assert!(output.success_for_logging(), "{}", output.log_output());
    Ok(())
}

#[test_case::test_case(false; "reconnected_worker")]
#[test_case::test_case(true; "replaced_registration")]
#[tokio::test]
async fn failed_verification_preserves_other_selected_workers(replace: bool) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
        config
            .permissions
            .approval_policy
            .set(AskForApproval::Never)
            .unwrap();
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let ids = ["first", "second", "third", "fourth"];
    let workers = ids.map(|_| Arc::new(Worker::default()));
    workers[2].disconnect.store(true, Ordering::SeqCst);
    let mut servers = Vec::new();
    let mut selections = session.configured_environment_selections().await;
    for (id, worker) in ids.into_iter().zip(&workers) {
        servers.push(worker.register(&session, id).await);
        selections.push(TurnEnvironmentSelection {
            environment_id: id.into(),
            ..selections[0].clone()
        });
    }
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    let mut step = capture().await.unwrap();
    let replacement = Arc::new(Worker::default());
    let mut expected_starts = [0; 4];
    for index in [0, 1, 2, 3, 2] {
        let id = ids[index];
        let message = request(&session, &turn, &step, id).await.unwrap_err();
        if index == 2 && workers[2].disconnect.swap(false, Ordering::SeqCst) {
            assert!(workers[2].dropped_reads.load(Ordering::SeqCst) > 0);
            assert!(message.contains("was not admitted"), "{message}");
            if replace {
                servers.push(replacement.register(&session, id).await);
            }
        } else if index == 2 && replace {
            assert!(
                message.contains("registration is no longer current"),
                "{message}"
            );
        } else {
            assert!(
                message.contains("is verified. The command was not run"),
                "{message}"
            );
            expected_starts[index] += 1;
        }
        step = capture().await.unwrap();
        let instructions = step.loaded_agents_md.as_ref().unwrap().text();
        for (i, name) in ids.iter().enumerate() {
            let available = expected_starts[i] == 1;
            assert_eq!(step.environments.resolve_env(Some(name)).is_ok(), available);
            assert_eq!(
                instructions
                    .matches(&format!("instructions for {name}"))
                    .count(),
                expected_starts[i]
            );
        }
        if expected_starts[index] == 1 {
            assert_eq!(workers[index].starts.load(Ordering::SeqCst), 0);
            request(&session, &turn, &step, id).await.unwrap();
            step = capture().await.unwrap();
        }
        assert_eq!(
            workers
                .each_ref()
                .map(|worker| worker.starts.load(Ordering::SeqCst)),
            expected_starts
        );
        assert_eq!(replacement.starts.load(Ordering::SeqCst), 0);
    }
    finish.notify_one();
}

#[test_case::test_case(false; "before_first_verification")]
#[test_case::test_case(true; "verified_inherited_selection")]
#[tokio::test]
async fn identical_upsert_never_establishes_worker_eligibility(inherit: bool) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let id = "selected";
    let worker = Arc::new(Worker::default());
    let _server = worker.register(&session, id).await;
    let mut selections = session.configured_environment_selections().await;
    selections.push(TurnEnvironmentSelection {
        environment_id: id.into(),
        ..selections[0].clone()
    });
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    if inherit {
        let environments = &session.services.turn_environments;
        let inherited = environments
            .inherited_snapshot_now()
            .child_default_secondaries(&environments.environment_manager());
        assert_eq!(inherited.len(), 1);
        environments
            .begin_default_secondary_admissions_for_owner(
                session.services.auth_manager.auth_owner(),
                &selections,
                &inherited,
            )
            .expect("inherited selection");
        let step = capture().await.unwrap();
        let message = request(&session, &turn, &step, id).await.unwrap_err();
        assert!(
            message.contains("is verified. The command was not run"),
            "{message}"
        );
        let verified = capture().await.unwrap();
        assert!(verified.environments.resolve_env(Some(id)).is_ok());
    }
    worker.upsert(&session, id, "Bearer test");
    let step = capture().await.unwrap();
    let message = request(&session, &turn, &step, id).await.unwrap_err();
    assert!(
        message.contains("registration is no longer current"),
        "{message}"
    );
    assert_eq!(worker.starts.load(Ordering::SeqCst), 0);
    finish.notify_one();
}

/// The worker is already disclosed but its MCP catalog has not been published.
#[derive(Clone, Copy, PartialEq)]
enum DuringPublication {
    Identical,
    DifferentBearer,
    SignedOut,
    PolicyChanged,
    ConcurrentRefresh,
    ConcurrentPolicyChange,
    ClaimedPolicyChange,
    ConcurrentReapply,
    PublishedSibling,
    PrewarmFirst,
}

#[test_case::test_case(DuringPublication::Identical; "identical")]
#[test_case::test_case(DuringPublication::DifferentBearer; "different_bearer")]
#[test_case::test_case(DuringPublication::SignedOut; "signed_out")]
#[test_case::test_case(DuringPublication::PolicyChanged; "policy_changed")]
#[tokio::test]
async fn upsert_during_worker_publication(change: DuringPublication) {
    check_worker_publication(change, /*fork_inventory*/ false).await;
}

#[test_case::test_case(DuringPublication::Identical; "same_worker")]
#[test_case::test_case(DuringPublication::ConcurrentRefresh; "concurrent_refresh")]
#[test_case::test_case(DuringPublication::ConcurrentPolicyChange; "concurrent_policy_change")]
#[test_case::test_case(DuringPublication::ClaimedPolicyChange; "claimed_policy_change")]
#[test_case::test_case(DuringPublication::ConcurrentReapply; "concurrent_reapply")]
#[test_case::test_case(DuringPublication::PublishedSibling; "published_sibling")]
#[test_case::test_case(DuringPublication::PrewarmFirst; "prewarm_first")]
#[test_case::test_case(DuringPublication::DifferentBearer; "different_bearer")]
#[test_case::test_case(DuringPublication::SignedOut; "signed_out")]
#[test_case::test_case(DuringPublication::PolicyChanged; "policy_changed")]
#[tokio::test]
async fn fork_rechecks_worker_after_inventory_failure(change: DuringPublication) {
    check_worker_publication(change, /*fork_inventory*/ true).await;
}

async fn check_worker_publication(change: DuringPublication, fork_inventory: bool) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        if fork_inventory {
            config
                .features
                .set_enabled(codex_features::Feature::ExecutorCapabilityDiscoveryV2, true)
                .unwrap();
        }
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
        config
            .permissions
            .approval_policy
            .set(AskForApproval::Never)
            .unwrap();
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let worker = Arc::new(Worker::default());
    worker.discovery_v2.store(fork_inventory, Ordering::SeqCst);
    let id = "selected";
    let _server = worker.register(&session, id).await;
    let mut selections = session.configured_environment_selections().await;
    selections.push(TurnEnvironmentSelection {
        environment_id: id.into(),
        ..selections[0].clone()
    });
    let sibling = Arc::new(Worker::default());
    let _sibling_server = if change == DuringPublication::PublishedSibling {
        sibling.discovery_v2.store(true, Ordering::SeqCst);
        // Only the selected worker should fail the first inventory request.
        sibling.inventory_reads.store(1, Ordering::SeqCst);
        selections.push(TurnEnvironmentSelection {
            environment_id: "sibling".into(),
            ..selections[0].clone()
        });
        Some(sibling.register(&session, "sibling").await)
    } else {
        None
    };
    let requests = selections
        .iter()
        .cloned()
        .map(TurnEnvironmentSelection::into_request)
        .collect::<Vec<_>>();
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    if fork_inventory {
        let environments = &session.services.turn_environments;
        let mut snapshot = environments.inherited_snapshot_now();
        snapshot.retain_fork_selections(&requests);
        let inherited = snapshot.child_default_secondaries(&environments.environment_manager());
        assert_eq!(inherited.len(), selections.len() - 1);
        assert!(inherited[0].owns_deferred_selection(&selections[1]));
        environments
            .begin_default_secondary_admissions_for_owner(
                session.services.auth_manager.auth_owner(),
                &selections,
                &inherited,
            )
            .expect("fork eligibility");
    }
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    let mut step = capture().await.unwrap();
    if change == DuringPublication::PublishedSibling {
        let verified = request(&session, &turn, &step, "sibling")
            .await
            .unwrap_err();
        assert!(verified.contains("is verified. The command was not run"));
        step = capture().await.unwrap();
        assert!(step.environments.resolve_env(Some("sibling")).is_ok());
    }
    let message = request(&session, &turn, &step, id).await.unwrap_err();
    assert!(
        message.contains("is verified. The command was not run"),
        "{message}"
    );
    let environments = &session.services.turn_environments;
    let initial = environments.snapshot_now();
    let old = initial.resolve_env(Some(id)).unwrap();
    worker
        .hold_config_read
        .store(!fork_inventory, Ordering::SeqCst);
    let publication = capture();
    tokio::pin!(publication);
    let refresh = session.refresh_mcp_if_dirty();
    tokio::pin!(refresh);
    if change == DuringPublication::PrewarmFirst {
        tokio::select! {
            _ = worker.reading.notified() => {}
            _ = &mut refresh => panic!("prewarm skipped discovery"),
        }
        assert!(futures::poll!(publication.as_mut()).is_pending());
    } else {
        tokio::select! {
            _ = worker.reading.notified() => {}
            _ = &mut publication => panic!("worker publication skipped discovery"),
        }
    }
    let bearer = if change == DuringPublication::DifferentBearer {
        "Bearer changed"
    } else {
        "Bearer test"
    };
    if fork_inventory {
        assert_eq!(worker.inventory_reads.load(Ordering::SeqCst), 1);
    }
    if !fork_inventory || change == DuringPublication::DifferentBearer {
        worker.upsert(&session, id, bearer);
        assert!(old.environment().check_connected_view().is_err());
        environments
            .environment_manager()
            .get_environment(id)
            .unwrap()
            .force_info()
            .await
            .unwrap();
    }
    if change == DuringPublication::SignedOut {
        let auth = &session.services.auth_manager;
        let owner = auth.auth_owner();
        auth.restrict_auth_modes(Vec::new()).unwrap();
        auth.reload().await;
        assert!(!owner.is_current());
    } else if matches!(
        change,
        DuringPublication::PolicyChanged | DuringPublication::ClaimedPolicyChange
    ) {
        session.mark_mcp_runtime_dirty(crate::McpRefreshReason::McpConfigReloaded);
    }
    let step = if change == DuringPublication::PrewarmFirst {
        worker.resume_read.notify_one();
        let ((), step) = tokio::join!(biased; refresh, publication);
        step.unwrap()
    } else if matches!(
        change,
        DuringPublication::ConcurrentRefresh
            | DuringPublication::ConcurrentPolicyChange
            | DuringPublication::ClaimedPolicyChange
            | DuringPublication::ConcurrentReapply
            | DuringPublication::PublishedSibling
    ) {
        // Prewarm can claim the pending refresh and wait on the same inventory
        // as the next model step. Make the step observe the failure first.
        assert!(futures::poll!(refresh.as_mut()).is_pending());
        assert!(!session.mcp_refresh.is_pending());
        if change == DuringPublication::ConcurrentPolicyChange {
            session.mark_mcp_runtime_dirty(crate::McpRefreshReason::McpConfigReloaded);
        } else if change == DuringPublication::ConcurrentReapply {
            session.mark_mcp_runtime_dirty(crate::McpRefreshReason::UserConfigReapplied);
        }
        worker.resume_read.notify_one();
        let (step, ()) = tokio::join!(biased; publication, refresh);
        step.unwrap()
    } else {
        worker.resume_read.notify_one();
        publication.await.unwrap()
    };
    assert!(old.environment().check_connected_view().is_err());
    assert!(environments.snapshot_now().resolve_env(Some(id)).is_err());
    let retry = request(&session, &turn, &step, id).await.unwrap_err();
    assert_eq!(worker.starts.load(Ordering::SeqCst), 0);
    if matches!(
        change,
        DuringPublication::Identical
            | DuringPublication::ConcurrentRefresh
            | DuringPublication::ConcurrentReapply
            | DuringPublication::PublishedSibling
            | DuringPublication::PrewarmFirst
    ) {
        assert!(
            retry.contains("is verified. The command was not run"),
            "{retry}"
        );
        let step = capture().await.unwrap();
        let instructions = step.loaded_agents_md.as_ref().unwrap().text();
        assert_eq!(instructions.matches("instructions for selected").count(), 1);
        if fork_inventory {
            assert!(instructions.contains("connection 0 revised"));
            assert_eq!(worker.inventory_reads.load(Ordering::SeqCst), 2);
        } else {
            assert!(instructions.contains("instructions for selected on connection 1"));
        }
        request(&session, &turn, &step, id).await.unwrap();
        assert_eq!(worker.starts.load(Ordering::SeqCst), 1);
        if change == DuringPublication::PublishedSibling {
            let step = if step.environments.resolve_env(Some("sibling")).is_err() {
                let retry = request(&session, &turn, &step, "sibling")
                    .await
                    .unwrap_err();
                assert!(
                    retry.contains("is verified. The command was not run"),
                    "{retry}"
                );
                capture().await.unwrap()
            } else {
                step
            };
            assert_eq!(sibling.starts.load(Ordering::SeqCst), 0);
            let instructions = step.loaded_agents_md.as_ref().unwrap().text();
            assert_eq!(instructions.matches("instructions for sibling").count(), 1);
            assert_eq!(instructions.matches("instructions for selected").count(), 1);
            request(&session, &turn, &step, "sibling").await.unwrap();
            assert_eq!(sibling.starts.load(Ordering::SeqCst), 1);
            assert_eq!(worker.starts.load(Ordering::SeqCst), 1);
        }
    } else {
        assert!(retry.contains("was not admitted"), "{retry}");
        assert!(environments.snapshot_now().resolve_env(Some(id)).is_err());
    }
    finish.notify_one();
}

#[test_case::test_case(false; "unchanged")]
#[test_case::test_case(true; "policy_changed")]
#[tokio::test]
async fn two_workers_after_cancelled_prewarm(change_policy: bool) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
        config
            .permissions
            .approval_policy
            .set(AskForApproval::Never)
            .unwrap();
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let ids = ["first", "second"];
    let workers = ids.map(|_| Arc::new(Worker::default()));
    let mut servers = Vec::new();
    let mut selections = session.configured_environment_selections().await;
    for (id, worker) in ids.into_iter().zip(&workers) {
        servers.push(worker.register(&session, id).await);
        selections.push(TurnEnvironmentSelection {
            environment_id: id.into(),
            ..selections[0].clone()
        });
    }
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    let step = capture().await.unwrap();
    for (id, worker) in ids.into_iter().zip(&workers) {
        let notice = request(&session, &turn, &step, id).await.unwrap_err();
        assert!(
            notice.contains("is verified. The command was not run"),
            "{notice}"
        );
        worker.hold_config_read.store(true, Ordering::SeqCst);
    }
    let old = session.services.turn_environments.snapshot_now();
    let handles = ids.map(|id| old.resolve_env(Some(id)).unwrap());
    {
        // Drop the actual refresh while it owns both workers. A synthetic
        // invalidation alone would not exercise the publication guard.
        let refresh = session.refresh_mcp_if_dirty();
        tokio::pin!(refresh);
        tokio::select! {
            _ = async { tokio::join!(workers[0].reading.notified(), workers[1].reading.notified()); } => {}
            _ = &mut refresh => panic!("refresh did not wait for both workers"),
        }
        if change_policy {
            session.mark_mcp_runtime_dirty(crate::McpRefreshReason::McpConfigReloaded);
        }
    }
    for reason in [
        crate::McpRefreshReason::RequestedWorkerVerified,
        crate::McpRefreshReason::EnvironmentBindingsChanged,
        crate::McpRefreshReason::PreviousRefreshUnpublished,
    ] {
        assert!(session.mcp_refresh.has_pending_reason(reason), "{reason:?}");
    }
    for (handle, worker) in handles.into_iter().zip(&workers) {
        assert!(handle.environment().check_connected_view().is_err());
        worker.resume_read.notify_one();
    }
    let step = capture().await.unwrap();
    for (id, worker) in ids.into_iter().zip(&workers) {
        assert!(step.environments.resolve_env(Some(id)).is_err());
        let notice = request(&session, &turn, &step, id).await.unwrap_err();
        let expected = if change_policy {
            "was not admitted"
        } else {
            "is verified. The command was not run"
        };
        assert!(notice.contains(expected), "{notice}");
        assert_eq!(worker.starts.load(Ordering::SeqCst), 0);
    }
    if !change_policy {
        let step = capture().await.unwrap();
        let instructions = step.loaded_agents_md.as_ref().unwrap().text();
        for (id, worker) in ids.into_iter().zip(&workers) {
            assert_eq!(
                instructions
                    .matches(&format!("instructions for {id}"))
                    .count(),
                1
            );
            request(&session, &turn, &step, id).await.unwrap();
            assert_eq!(worker.starts.load(Ordering::SeqCst), 1);
        }
    }
    finish.notify_one();
}

/// Events while the MCP server on the second worker is still starting.
#[derive(Clone, Copy, PartialEq)]
enum BindingChange {
    AlwaysSlowOptional,
    RequiredRejected,
    Unchanged,
    Policy,
    Registration,
    Superseded,
    ReservationLost,
}

#[test_case::test_case(BindingChange::AlwaysSlowOptional; "slow_optional_does_not_block_either_worker")]
#[test_case::test_case(BindingChange::RequiredRejected; "required_worker_server_rejected")]
#[test_case::test_case(BindingChange::Unchanged; "retry_both_after_timeout")]
#[test_case::test_case(BindingChange::Policy; "policy_pending_at_timeout")]
#[test_case::test_case(BindingChange::Registration; "registration_replaced_before_retry")]
#[test_case::test_case(BindingChange::Superseded; "binding_replaced_before_timeout")]
#[test_case::test_case(BindingChange::ReservationLost; "reservation_lost_at_timeout")]
#[tokio::test]
async fn worker_publication_deadline(change: BindingChange) {
    let budget = crate::environment_selection::ON_DEMAND_SECONDARY_DISCOVERY_BUDGET;
    let grace = budget * 2;
    let (session, turn) = make_session_and_context_with_config(|config| {
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
        config.mcp_optional_startup_grace = grace;
        config
            .permissions
            .approval_policy
            .set(AskForApproval::Never)
            .unwrap();
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let ids = ["first", "second"];
    let workers = ids.map(|_| Arc::new(Worker::default()));
    let mut servers = Vec::new();
    let mut selections = session.configured_environment_selections().await;
    for (id, worker) in ids.into_iter().zip(&workers) {
        servers.push(worker.register(&session, id).await);
        selections.push(TurnEnvironmentSelection {
            environment_id: id.into(),
            ..selections[0].clone()
        });
    }
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    let starts = || {
        workers
            .each_ref()
            .map(|worker| worker.starts.load(Ordering::SeqCst))
    };
    let initial = capture().await.unwrap();
    let notice = request(&session, &turn, &initial, "first")
        .await
        .unwrap_err();
    assert!(
        notice.contains("is verified. The command was not run"),
        "{notice}"
    );
    let step = capture().await.unwrap();
    request(&session, &turn, &step, "first").await.unwrap();
    let server = match change {
        BindingChange::AlwaysSlowOptional => DelayedServer::Optional,
        BindingChange::RequiredRejected => DelayedServer::Rejected,
        _ => DelayedServer::Required,
    };
    workers[1].delayed_server.set(server).unwrap();
    let notice = request(&session, &turn, &step, "second").await.unwrap_err();
    assert!(
        notice.contains("is verified. The command was not run"),
        "{notice}"
    );
    let old = session.services.turn_environments.snapshot_now();
    let handles = ids.map(|id| old.resolve_env(Some(id)).unwrap());
    let runtime = &session.services.mcp_runtime;
    if change == BindingChange::AlwaysSlowOptional {
        session.refresh_mcp_if_dirty().await;
        assert!(!session.mcp_refresh.is_pending());
        for handle in handles {
            assert!(handle.environment().check_connected_view().is_ok());
        }
        // Worker admission must not populate the model binding cache or
        // consume the optional startup grace on behalf of a model request.
        let binding = runtime.current_binding();
        tokio::pin!(binding);
        tokio::select! {
            _ = workers[1].reading.notified() => {}
            _ = &mut binding => panic!("model did not wait for optional startup"),
        }
        assert!(futures::poll!(binding.as_mut()).is_pending());
        tokio::time::pause();
        tokio::time::advance(budget + std::time::Duration::from_millis(1)).await;
        assert!(futures::poll!(binding.as_mut()).is_pending());
        tokio::time::advance(budget).await;
        tokio::time::timeout(std::time::Duration::from_millis(50), binding)
            .await
            .expect("model must honor its own grace")
            .expect("current model binding");
        tokio::time::resume();
        let fresh = capture().await.unwrap();
        assert_eq!(starts(), [1, 0]);
        let instructions = fresh.loaded_agents_md.as_ref().unwrap().text();
        for id in ["second", "first"] {
            assert_eq!(
                instructions
                    .matches(&format!("instructions for {id}"))
                    .count(),
                1
            );
            request(&session, &turn, &fresh, id).await.unwrap();
        }
        assert_eq!(starts(), [2, 1]);
        finish.notify_one();
        return;
    }
    let started = tokio::time::Instant::now();
    let refresh = session.refresh_mcp_if_dirty();
    tokio::pin!(refresh);
    tokio::select! {
        _ = workers[1].reading.notified() => {}
        _ = &mut refresh => panic!("refresh did not wait for required server startup"),
    }
    assert!(futures::poll!(refresh.as_mut()).is_pending());
    let pending = runtime.current_config().unwrap();
    assert!(
        pending
            .mcp_server_catalog
            .has_required_registration_for_environment("second")
    );
    if change == BindingChange::Superseded {
        // Replace the binding without a pending policy change. A stale binding
        // must fail validation even if both registrations are still current.
        let replacement = super::super::publish(&session, &initial.environments);
        assert!(matches!(
            replacement.await.unwrap(),
            crate::session::mcp_runtime::McpPublishOutcome::Published
        ));
        assert!(!Arc::ptr_eq(&pending, &runtime.current_config().unwrap()));
    }
    if matches!(
        change,
        BindingChange::Superseded | BindingChange::RequiredRejected
    ) {
        workers[1].resume_read.notify_one();
        tokio::time::timeout(budget, refresh)
            .await
            .expect("rejection must precede the deadline");
        assert!(started.elapsed() < budget);
    } else {
        if change == BindingChange::Policy {
            session.mark_mcp_runtime_dirty(crate::McpRefreshReason::McpConfigReloaded);
        } else if change == BindingChange::ReservationLost {
            // A successor can reserve publication without publishing its own
            // binding yet. The old HTTP request remains pending in this case.
            runtime.reserve_publication_if(|| true).unwrap();
            assert!(Arc::ptr_eq(&pending, &runtime.current_config().unwrap()));
        }
        assert!(futures::poll!(refresh.as_mut()).is_pending());
        // The required server has not returned an acceptance or rejection.
        tokio::time::pause();
        tokio::time::advance(budget + std::time::Duration::from_millis(1)).await;
        tokio::time::timeout(std::time::Duration::from_millis(50), refresh)
            .await
            .expect("the worker deadline must precede the server startup timeout");
        tokio::time::resume();
        workers[1].resume_read.notify_one();
    }
    assert!(
        session
            .mcp_refresh
            .has_pending_reason(crate::McpRefreshReason::PreviousRefreshUnpublished)
    );
    for handle in handles {
        assert!(handle.environment().check_connected_view().is_err());
    }
    if change == BindingChange::Registration {
        workers[1].upsert(&session, "second", "Bearer changed");
    }
    let step = capture().await.unwrap();
    assert_eq!(starts(), [1, 0]);
    for id in ["second", "first"] {
        assert!(step.environments.resolve_env(Some(id)).is_err());
        let notice = request(&session, &turn, &step, id).await.unwrap_err();
        assert_eq!(starts(), [1, 0]);
        if change != BindingChange::Unchanged {
            assert!(notice.contains("was not admitted"), "{notice}");
            if change == BindingChange::Registration {
                break;
            }
            continue;
        }
        assert!(
            notice.contains("is verified. The command was not run"),
            "{notice}"
        );
    }
    if change == BindingChange::Unchanged {
        let fresh = capture().await.unwrap();
        let instructions = fresh.loaded_agents_md.as_ref().unwrap().text();
        assert!(instructions.contains("instructions for second on connection 0 revised"));
        for id in ["second", "first"] {
            assert_eq!(
                instructions
                    .matches(&format!("instructions for {id}"))
                    .count(),
                1
            );
            request(&session, &turn, &fresh, id).await.unwrap();
        }
        assert_eq!(starts(), [2, 1]);
    }
    finish.notify_one();
}

/// Each case ends with a change that must break the right to reverify.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    RestoreBearer,
    Remove,
    Owner,
    PrimaryRoots,
}

#[test_case::test_case(false, Change::RestoreBearer; "same_turn")]
#[test_case::test_case(true, Change::RestoreBearer; "next_admission")]
#[test_case::test_case(false, Change::Remove; "upsert_during_read_then_removal")]
#[test_case::test_case(true, Change::Owner; "different_owner")]
#[test_case::test_case(true, Change::PrimaryRoots; "different_primary_roots")]
#[tokio::test]
async fn identical_upsert_requires_fresh_worker_verification(next_admission: bool, change: Change) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        config.ephemeral = true;
        config.active_project.trust_level = Some(TrustLevel::Trusted);
        config
            .permissions
            .approval_policy
            .set(AskForApproval::Never)
            .unwrap();
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let worker = Arc::new(Worker::default());
    let id = "selected";
    let _server = worker.register(&session, id).await;
    let mut selections = session.configured_environment_selections().await;
    selections.push(TurnEnvironmentSelection {
        environment_id: id.into(),
        ..selections[0].clone()
    });
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ false).await;
    let cancelled = CancellationToken::new();
    let capture = || session.capture_step_context(Arc::clone(&turn), &cancelled);
    let environments = &session.services.turn_environments;
    for pass in 0..=1 {
        let step = capture().await.unwrap();
        let mut connection = pass;
        if pass == 1 && change == Change::Remove {
            worker.hold_next_read.store(true, Ordering::SeqCst);
            let verify = request(&session, &turn, &step, id);
            tokio::pin!(verify);
            tokio::select! {
                _ = worker.reading.notified() => {}
                result = &mut verify => panic!("verification skipped instruction read: {result:?}"),
            }
            worker.upsert(&session, id, "Bearer test");
            worker.resume_read.notify_one();
            let stale = verify.await.unwrap_err();
            assert!(
                stale.contains("registration is no longer current"),
                "{stale}"
            );
            assert_eq!(worker.starts.load(Ordering::SeqCst), 1);
            connection += 1;
        }
        let message = request(&session, &turn, &step, id).await.unwrap_err();
        assert!(
            message.contains("is verified. The command was not run"),
            "{message}"
        );
        assert_eq!(worker.starts.load(Ordering::SeqCst), pass);
        let step = capture().await.unwrap();
        let instructions = step.loaded_agents_md.as_ref().unwrap().text();
        assert_eq!(instructions.matches("instructions for selected").count(), 1);
        assert!(
            instructions.contains(&format!("instructions for {id} on connection {connection}"))
        );
        request(&session, &turn, &step, id).await.unwrap();
        assert_eq!(worker.starts.load(Ordering::SeqCst), pass + 1);
        let old = step.environments.resolve_env(Some(id)).unwrap();
        let mut owner = session.services.auth_manager.auth_owner();
        if pass == 1 {
            match change {
                Change::RestoreBearer => worker.upsert(&session, id, "Bearer changed"),
                Change::Remove => {
                    environments
                        .environment_manager()
                        .remove_environment(id)
                        .unwrap();
                    assert!(old.environment().check_connected_view().is_err());
                }
                Change::Owner => {
                    owner = codex_login::AuthManager::from_auth_for_testing(
                        codex_login::CodexAuth::from_api_key("synthetic"),
                    )
                    .auth_owner();
                }
                Change::PrimaryRoots => {
                    let other = selections[0].cwd.join("other").unwrap();
                    selections[0].workspace_roots.push(other);
                }
            }
        }
        worker.upsert(&session, id, "Bearer test");
        assert!(old.environment().check_connected_view().is_err());
        if next_admission {
            let defaults = session
                .state
                .lock()
                .await
                .session_configuration
                .default_secondary_environments
                .clone();
            environments.activate_selections(&selections);
            let admissions = environments
                .begin_default_secondary_admissions_for_owner(owner, &selections, &defaults)
                .unwrap();
            environments
                .verify_default_secondaries(&turn.config, admissions, environments.snapshot_now())
                .await;
        }
    }
    let step = capture().await.unwrap();
    let message = request(&session, &turn, &step, id).await.unwrap_err();
    assert!(
        message.contains("registration is no longer current")
            || message.contains("not eligible for on-demand verification"),
        "{message}"
    );
    assert_eq!(worker.starts.load(Ordering::SeqCst), 2);
    finish.notify_one();
}
