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
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

/// A loopback worker that can lose its connection during an instruction read.
#[derive(Default)]
struct Worker {
    url: OnceLock<String>,
    connections: AtomicUsize,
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
        AbortOnDropHandle::new(tokio::spawn(async move {
            // An upsert must invalidate grants even while the old socket is healthy.
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let worker = Arc::clone(&worker);
                connections.spawn(async move {
                let connection = worker.connections.fetch_add(1, Ordering::SeqCst);
                let instructions = format!("instructions for {id} on connection {connection}");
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
                            "capabilities": {"environmentConfigRead": true}
                        }}),
                        "environmentConfig/read" => json!({"result": {
                            "codexHomeDir": "file:///codex-home",
                            "config": {"layers": [], "cloudInsertionIndex": 0},
                            "requirements": {"layers": [], "cloudInsertionIndex": 0}
                        }}),
                        "fs/getMetadata" if agents_md => json!({"result": {
                            "isDirectory": false, "isFile": true, "isSymlink": false,
                            "size": instructions.len(), "createdAtMs": 0, "modifiedAtMs": 0
                        }}),
                        "fs/getMetadata" => {
                            json!({"error": {"code": -32004, "message": "not found"}})
                        }
                        "fs/readFile" if agents_md => {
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
                });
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

async fn request(
    session: &Arc<Session>,
    turn: &Arc<TurnContext>,
    step: &Arc<StepContext>,
    id: &str,
) -> Result<(), String> {
    let mut call = ToolInvocation {
        session: Arc::clone(session),
        turn: Arc::clone(turn),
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

#[test_case::test_case(false; "same_turn")]
#[test_case::test_case(true; "next_admission")]
#[tokio::test]
async fn identical_upsert_requires_fresh_worker_verification(next_admission: bool) {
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
    for connection in 0..=1 {
        let step = capture().await.unwrap();
        let message = request(&session, &turn, &step, id).await.unwrap_err();
        assert!(
            message.contains("is verified. The command was not run"),
            "{message}"
        );
        assert_eq!(worker.starts.load(Ordering::SeqCst), connection);
        let step = capture().await.unwrap();
        let instructions = step.loaded_agents_md.as_ref().unwrap().text();
        assert_eq!(instructions.matches("instructions for selected").count(), 1);
        assert!(
            instructions.contains(&format!("instructions for {id} on connection {connection}"))
        );
        request(&session, &turn, &step, id).await.unwrap();
        assert_eq!(worker.starts.load(Ordering::SeqCst), connection + 1);
        let old = step.environments.resolve_env(Some(id)).unwrap();
        if connection == 1 {
            worker.upsert(&session, id, "Bearer changed");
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
                .begin_default_secondary_admissions_for_owner(
                    session.services.auth_manager.auth_owner(),
                    &selections,
                    &defaults,
                )
                .unwrap();
            environments
                .verify_default_secondaries(&turn.config, admissions, environments.snapshot_now())
                .await;
        }
    }
    let step = capture().await.unwrap();
    let message = request(&session, &turn, &step, id).await.unwrap_err();
    assert!(!message.contains("is verified"), "{message}");
    assert_eq!(worker.starts.load(Ordering::SeqCst), 2);
    finish.notify_one();
}
