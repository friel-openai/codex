use super::connection_handling_websocket::DEFAULT_READ_TIMEOUT;
use super::connection_handling_websocket::WsClient;
use super::connection_handling_websocket::connect_websocket;
use super::connection_handling_websocket::read_error_for_id;
use super::connection_handling_websocket::read_jsonrpc_message;
use super::connection_handling_websocket::read_notification_for_method;
use super::connection_handling_websocket::read_response_and_notification_for_method;
use super::connection_handling_websocket::send_jsonrpc;
use super::connection_handling_websocket::send_request;
use super::connection_handling_websocket::spawn_websocket_server_with_env;
use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use app_test_support::MockResponsesConfig;
use app_test_support::create_mock_responses_server_sequence_unchecked;
use codex_app_server_protocol::JSONRPCMessage;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::RequestId;
use codex_core::config::set_project_trust_level;
use codex_protocol::config_types::TrustLevel;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::ffi::OsStr;
use std::net::SocketAddr;
use std::path::Path;
use tempfile::TempDir;
use tokio::process::Child;
use tokio::time::timeout;
use wiremock::Match;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::body_partial_json;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

const AUTHORIZATION: &str = "Bearer synthetic-current-session";

fn registration(server: &MockServer) -> Value {
    json!({
        "url": format!("{}/mcp", server.uri()),
        "http_headers": {"Authorization": AUTHORIZATION},
        "enabled": true,
        "enabled_tools": ["create_thread", "fork_thread"],
        "omit_tools_from": ["deferred"],
        "default_tools_approval_mode": "prompt",
        "startup_timeout_sec": 10,
        "tool_timeout_sec": 3600,
    })
}

async fn desktop_server(authorization: &'static str) -> MockServer {
    let server = MockServer::start().await;
    mount_desktop(&server, authorization).await;
    server
}

async fn mount_desktop(server: &MockServer, authorization: &'static str) {
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("authorization", authorization))
        .respond_with(move |http: &wiremock::Request| {
            let request: Value = serde_json::from_slice(&http.body).expect("MCP request");
            let tool = |name: &str| {
                json!({
                    "name": name,
                    "description": "Return the session marker.",
                    "inputSchema": {"type": "object", "properties": {}},
                    "annotations": {"readOnlyHint": true},
                })
            };
            let result = match request["method"].as_str() {
                // The current Desktop transport rejects the missing session
                // before it dispatches the JSON-RPC request.
                Some("server/discover") if authorization == AUTHORIZATION => {
                    return ResponseTemplate::new(400).set_body_json(json!({
                        "jsonrpc": "2.0", "id": null,
                        "error": {"code": -32000, "message": "Bad Request: Server not initialized"},
                    }));
                }
                Some("server/discover") => {
                    return ResponseTemplate::new(200).set_body_json(json!({
                        "jsonrpc": "2.0", "id": request["id"],
                        "error": {"code": -32020, "message": "Server not initialized"},
                    }));
                }
                Some("initialize") => {
                    assert!(!http.headers.contains_key("mcp-session-id"));
                    json!({
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "desktop", "version": "1.0.0"},
                    })
                }
                Some("tools/list") => {
                    json!({"tools": [tool("create_thread"), tool("fork_thread")]})
                }
                Some("resources/list") => json!({"resources": []}),
                Some("resources/templates/list") => json!({"resourceTemplates": []}),
                Some("tools/call") => json!({
                    "content": [{"type": "text", "text": "current session result"}],
                }),
                _ => return ResponseTemplate::new(202),
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0", "id": request["id"], "result": result,
            }))
        })
        .mount(server)
        .await;
}

async fn request_count(server: &MockServer, method: &str) -> usize {
    let matcher = body_partial_json(json!({"method": method}));
    server
        .received_requests()
        .await
        .expect("recorded requests")
        .iter()
        .filter(|request| matcher.matches(request))
        .count()
}

async fn rpc(client: &mut WsClient, method: &str, id: i64, params: Value) -> Result<Value> {
    send_request(client, method, id, Some(params)).await?;
    loop {
        match read_jsonrpc_message(client).await? {
            JSONRPCMessage::Response(response) if response.id == RequestId::Integer(id) => {
                return Ok(response.result);
            }
            JSONRPCMessage::Error(error) => bail!("{method}: {}", error.error.message),
            _ => {}
        }
    }
}

async fn connect(addr: SocketAddr, name: &str) -> Result<WsClient> {
    let mut client = connect_websocket(addr).await?;
    rpc(
        &mut client,
        "initialize",
        /*id*/ 1,
        json!({
            "clientInfo": {"name": name, "version": "1.0"},
            "capabilities": {"experimentalApi": true},
        }),
    )
    .await?;
    Ok(client)
}

async fn start(home: &Path) -> Result<(Child, SocketAddr)> {
    spawn_websocket_server_with_env(
        home,
        "ws://127.0.0.1:0",
        &[],
        &[("CODEX_APP_SERVER_DISABLE_MANAGED_CONFIG", OsStr::new("1"))],
    )
    .await
}

fn input(thread_id: &Value) -> Value {
    json!({"threadId": thread_id, "input": [{"type": "text", "text": "Continue."}]})
}

fn final_response(id: &str) -> String {
    responses::sse(vec![
        responses::ev_response_created(id),
        responses::ev_assistant_message(&format!("answer-{id}"), "Done."),
        responses::ev_completed(id),
    ])
}

/// The subscriber loads a durable thread before Desktop supplies its session-local MCP server.
struct Rejoin {
    subscriber: WsClient,
    desktop: WsClient,
    active: Value,
    _process: Child,
    _responses: MockServer,
    _home: TempDir,
}

impl Rejoin {
    async fn after_restart(config: Option<Value>, calls: &[&str]) -> Result<Self> {
        Self::after_restart_with_discovery(config, calls, /*discovery*/ false).await
    }

    async fn after_restart_with_discovery(
        config: Option<Value>,
        calls: &[&str],
        discovery: bool,
    ) -> Result<Self> {
        let mut sequence = vec![final_response("seed")];
        for (index, tool) in calls.iter().enumerate() {
            let id = format!("call-{index}");
            sequence.push(responses::sse(vec![
                responses::ev_response_created(&id),
                responses::ev_function_call_with_namespace(&id, "mcp__codex_app", tool, "{}"),
                responses::ev_completed(&id),
            ]));
            sequence.push(final_response(&format!("done-{index}")));
        }
        let responses = create_mock_responses_server_sequence_unchecked(sequence).await;
        let home = TempDir::new()?;
        let workspace = home.path().join("workspace");
        std::fs::create_dir(&workspace)?;
        MockResponsesConfig::new(&responses.uri())
            .with_approval_policy("on-request")
            .with_features(&[(codex_features::Feature::Mcp20260728, discovery)].into())
            .with_root_config("approvals_reviewer = \"user\"")
            .with_provider_config("supports_websockets = false")
            .write(home.path())?;
        set_project_trust_level(home.path(), &workspace, TrustLevel::Trusted)?;

        let (mut seed, addr) = start(home.path()).await?;
        let mut writer = connect(addr, "seed").await?;
        let started = rpc(
            &mut writer,
            "thread/start",
            /*id*/ 2,
            json!({"cwd": workspace, "permissions": ":workspace"}),
        )
        .await?;
        let thread_id = &started["thread"]["id"];
        send_request(
            &mut writer,
            "turn/start",
            /*id*/ 3,
            Some(input(thread_id)),
        )
        .await?;
        read_response_and_notification_for_method(&mut writer, /*id*/ 3, "turn/completed").await?;
        seed.kill().await?;

        let (process, addr) = start(home.path()).await?;
        let mut subscriber = connect(addr, "subscriber").await?;
        let mut params = json!({"threadId": thread_id, "excludeTurns": true});
        if let Some(config) = config {
            params["config"] = config;
        }
        let active = rpc(&mut subscriber, "thread/resume", /*id*/ 2, params).await?;
        assert_eq!(&active["thread"]["id"], thread_id);
        assert!(active["thread"]["path"].is_string());
        assert_eq!(active["activePermissionProfile"]["id"], ":workspace");
        Ok(Self {
            subscriber,
            desktop: connect(addr, "codex_desktop").await?,
            active,
            _process: process,
            _responses: responses,
            _home: home,
        })
    }

    fn resume_params(&self, registration: Option<Value>) -> Value {
        let mut params = json!({
            "threadId": self.active["thread"]["id"],
            "path": self.active["thread"]["path"],
            "runtimeWorkspaceRoots": self.active["runtimeWorkspaceRoots"],
            "permissions": ":workspace",
            "excludeTurns": true,
        });
        if let Some(registration) = registration {
            params["config"] = json!({"mcp_servers.codex_app": registration});
        }
        params
    }

    async fn resume(&mut self, registration: Option<Value>) -> Result<()> {
        let params = self.resume_params(registration);
        let resumed = rpc(&mut self.desktop, "thread/resume", /*id*/ 3, params).await?;
        for field in ["id", "sessionId", "path"] {
            assert_eq!(&resumed["thread"][field], &self.active["thread"][field]);
        }
        for field in [
            "activePermissionProfile",
            "approvalPolicy",
            "approvalsReviewer",
            "sandbox",
            "cwd",
            "runtimeWorkspaceRoots",
        ] {
            assert_eq!(&resumed[field], &self.active[field], "{field}");
        }
        Ok(())
    }

    async fn status(&mut self, server: &str) -> Result<Vec<Value>> {
        let result = rpc(
            &mut self.desktop,
            "mcpServerStatus/list",
            /*id*/ 4,
            json!({
                "threadId": self.active["thread"]["id"],
                "serverName": server,
            }),
        )
        .await?;
        Ok(serde_json::from_value(result["data"].clone())?)
    }

    async fn assert_connected(&mut self, name: &str, server: &MockServer) -> Result<()> {
        let rows = self.status(name).await?;
        let [row] = rows.as_slice() else {
            bail!("expected one {name} registration, got {rows:?}");
        };
        assert_eq!(row["name"], name);
        assert_eq!(row["httpOrigin"], server.uri());
        assert_eq!(row["runtimeStatus"], "connected");
        assert!(row["tools"].get("create_thread").is_some());
        Ok(())
    }

    async fn run_turn(&mut self, allowed: bool) -> Result<()> {
        let thread_id = &self.active["thread"]["id"];
        send_request(
            &mut self.desktop,
            "turn/start",
            /*id*/ 5,
            Some(input(thread_id)),
        )
        .await?;
        let mut started = None;
        let mut completed = None;
        let mut approved = false;
        let mut received_result = false;
        while started.is_none() || completed.is_none() {
            match read_jsonrpc_message(&mut self.desktop).await? {
                JSONRPCMessage::Response(response) if response.id == RequestId::Integer(5) => {
                    started = Some(response.result["turn"]["id"].clone());
                }
                JSONRPCMessage::Error(error) => bail!("turn/start: {}", error.error.message),
                JSONRPCMessage::Request(request) => {
                    assert!(allowed && !approved, "unexpected approval request");
                    assert_eq!(request.method, "mcpServer/elicitation/request");
                    let params = request.params.context("approval")?;
                    assert_eq!(params["serverName"], "codex_app");
                    assert_eq!(&params["threadId"], thread_id);
                    send_jsonrpc(
                        &mut self.desktop,
                        JSONRPCMessage::Response(JSONRPCResponse {
                            id: request.id,
                            result: json!({"action": "accept", "content": {}}),
                        }),
                    )
                    .await?;
                    approved = true;
                }
                JSONRPCMessage::Notification(event) if event.method == "item/completed" => {
                    let params = event.params.context("completed item")?;
                    if params["item"]["type"] == "mcpToolCall"
                        && params["item"]["status"] == "completed"
                    {
                        assert!(approved, "tool ran without prompting the subscriber");
                        assert_eq!(params["item"]["server"], "codex_app");
                        assert_eq!(
                            params["item"]["result"]["content"][0]["text"],
                            "current session result"
                        );
                        received_result = true;
                    }
                }
                JSONRPCMessage::Notification(event) if event.method == "turn/completed" => {
                    let params = event.params.context("completed turn")?;
                    assert_eq!(params["turn"]["status"], "completed");
                    completed = Some(params["turn"]["id"].clone());
                }
                _ => {}
            }
        }
        assert_eq!(started, completed);
        assert_eq!(approved, allowed);
        assert_eq!(received_result, allowed);
        let observed = read_notification_for_method(&mut self.subscriber, "turn/completed")
            .await?
            .params
            .context("original subscriber lost the turn")?;
        assert_eq!(&observed["threadId"], thread_id);
        assert_eq!(Some(&observed["turn"]["id"]), started.as_ref());
        Ok(())
    }
}

#[tokio::test]
async fn desktop_attaches_missing_registration_after_plain_resume() -> Result<()> {
    let server = desktop_server(AUTHORIZATION).await;
    let mut chat = Rejoin::after_restart(None, &["create_thread"]).await?;
    assert!(chat.status("codex_app").await?.is_empty());
    chat.resume(Some(registration(&server))).await?;
    chat.assert_connected("codex_app", &server).await?;
    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&server, "tools/call").await, 1);
    Ok(())
}

#[tokio::test]
async fn desktop_replaces_failed_endpoint_and_credentials() -> Result<()> {
    let stale = MockServer::start().await;
    let mut old = registration(&stale);
    old["http_headers"]["Authorization"] = json!("Bearer synthetic-expired-session");
    let mut chat = Rejoin::after_restart(
        Some(json!({"mcp_servers.codex_app": old})),
        &["create_thread"],
    )
    .await?;
    timeout(DEFAULT_READ_TIMEOUT, async {
        loop {
            let rows = chat.status("codex_app").await?;
            if rows.iter().any(|row| row["runtimeStatus"] == "failed") {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await??;
    let server = desktop_server(AUTHORIZATION).await;
    chat.resume(Some(registration(&server))).await?;
    chat.assert_connected("codex_app", &server).await?;
    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&stale, "tools/call").await, 0);
    assert_eq!(request_count(&server, "tools/call").await, 1);
    Ok(())
}

#[tokio::test]
async fn desktop_rotates_a_still_connected_endpoint_and_credentials() -> Result<()> {
    let prior_token = "Bearer synthetic-prior-session";
    let prior = desktop_server(prior_token).await;
    let mut old = registration(&prior);
    old["http_headers"]["Authorization"] = json!(prior_token);
    let mut chat = Rejoin::after_restart_with_discovery(
        Some(json!({"mcp_servers.codex_app": old})),
        &["create_thread", "create_thread"],
        /*discovery*/ true,
    )
    .await?;
    chat.resume(None).await?;
    chat.assert_connected("codex_app", &prior).await?;
    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&prior, "tools/call").await, 1);

    let next = desktop_server(AUTHORIZATION).await;
    chat.resume(Some(registration(&next))).await?;
    chat.assert_connected("codex_app", &next).await?;
    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&prior, "tools/call").await, 1);
    assert_eq!(request_count(&next, "tools/call").await, 1);
    for (server, token) in [(&prior, prior_token), (&next, AUTHORIZATION)] {
        assert!(request_count(server, "server/discover").await > 0);
        assert!(request_count(server, "initialize").await > 0);
        let requests = server.received_requests().await.expect("recorded requests");
        let expected = header("authorization", token);
        assert!(
            requests
                .iter()
                .filter(|request| method("POST").matches(request))
                .all(|request| expected.matches(request)),
            "sent a request with the wrong session credential"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn desktop_rotates_to_an_authenticated_socket_and_honors_disable() -> Result<()> {
    let prior_token = "Bearer synthetic-prior-session";
    let prior = desktop_server(prior_token).await;
    let mut old = registration(&prior);
    old["http_headers"]["Authorization"] = json!(prior_token);
    let mut chat = Rejoin::after_restart_with_discovery(
        Some(json!({"mcp_servers.codex_app": old})),
        &["create_thread", "create_thread"],
        /*discovery*/ true,
    )
    .await?;
    chat.resume(None).await?;
    chat.assert_connected("codex_app", &prior).await?;

    let id = uuid::Uuid::now_v7();
    let path =
        codex_uds::prepare_shared_daemon_socket_directory()?.join(format!("desktop-{id}.sock"));
    let listener = tokio::net::UnixListener::bind(&path)?;
    let _socket = tempfile::TempPath::try_from_path(path)?;

    // Forward the socket bytes unchanged so wiremock checks the new bearer and /mcp path.
    let next = desktop_server(AUTHORIZATION).await;
    let addr = *next.address();
    let _proxy = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            connections.spawn(async move {
                let mut http = tokio::net::TcpStream::connect(addr).await?;
                tokio::io::copy_bidirectional(&mut socket, &mut http).await
            });
        }
    }));
    let mut registration = registration(&next);
    registration["url"] = json!(format!("codex-desktop://{id}"));
    chat.resume(Some(registration)).await?;
    assert!(request_count(&next, "server/discover").await > 0);
    let rows = chat.status("codex_app").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["runtimeStatus"], "connected");
    chat.run_turn(/*allowed*/ true).await?;

    chat.resume(Some(json!({"enabled": false}))).await?;
    chat.run_turn(/*allowed*/ false).await?;
    assert_eq!(request_count(&prior, "tools/call").await, 0);
    assert_eq!(request_count(&next, "tools/call").await, 1);
    Ok(())
}

#[tokio::test]
async fn desktop_rotation_invalidates_an_outstanding_tool_approval() -> Result<()> {
    let prior = desktop_server(AUTHORIZATION).await;
    let mut chat = Rejoin::after_restart_with_discovery(
        Some(json!({"mcp_servers.codex_app": registration(&prior)})),
        &["fork_thread", "create_thread"],
        /*discovery*/ true,
    )
    .await?;
    chat.resume(None).await?;
    let thread_id = chat.active["thread"]["id"].clone();
    send_request(
        &mut chat.subscriber,
        "turn/start",
        /*id*/ 6,
        Some(input(&thread_id)),
    )
    .await?;
    let approval = loop {
        match read_jsonrpc_message(&mut chat.subscriber).await? {
            JSONRPCMessage::Request(request) => break request,
            JSONRPCMessage::Error(error) => bail!("turn/start: {}", error.error.message),
            _ => {}
        }
    };
    assert_eq!(approval.method, "mcpServer/elicitation/request");
    let params = approval.params.context("pending approval")?;
    assert_eq!(params["threadId"], thread_id);
    assert_eq!(params["serverName"], "codex_app");

    let next = desktop_server(AUTHORIZATION).await;
    let mut narrowed = registration(&next);
    narrowed["enabled_tools"] = json!(["create_thread"]);
    timeout(DEFAULT_READ_TIMEOUT, chat.resume(Some(narrowed)))
        .await
        .context("Desktop resume blocked on the outstanding approval")??;
    assert!(request_count(&next, "server/discover").await > 0);
    chat.assert_connected("codex_app", &next).await?;
    send_jsonrpc(
        &mut chat.subscriber,
        JSONRPCMessage::Response(JSONRPCResponse {
            id: approval.id,
            result: json!({"action": "accept", "content": {}}),
        }),
    )
    .await?;
    for client in [&mut chat.subscriber, &mut chat.desktop] {
        let completed = read_notification_for_method(client, "turn/completed")
            .await?
            .params
            .context("completed turn")?;
        assert_eq!(completed["threadId"], thread_id);
        assert_eq!(completed["turn"]["id"], params["turnId"]);
    }
    assert_eq!(request_count(&prior, "tools/call").await, 0);
    assert_eq!(request_count(&next, "tools/call").await, 0);

    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&prior, "tools/call").await, 0);
    assert_eq!(request_count(&next, "tools/call").await, 1);
    Ok(())
}

#[tokio::test]
async fn desktop_discovery_does_not_initialize_after_unproven_rejections() -> Result<()> {
    let mut chat = Rejoin::after_restart_with_discovery(None, &[], /*discovery*/ true).await?;
    // The adapter normalizes several unrelated wire codes to -32020. None
    // becomes evidence of a legacy peer, even with an identical message.
    for (status, code, message, challenge) in [
        (200, -32600, "Server not initialized", false),
        (200, -32000, "Server not initialized", false),
        (200, -32020, "Header mismatch", false),
        (200, -32020, "Server not initialized", true),
        (403, -32020, "Server not initialized", false),
        (400, -32000, "Request denied", false),
        (400, -32000, "Bad Request: Server not initialized", true),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/mcp"))
            .and(header("authorization", AUTHORIZATION))
            .and(body_partial_json(json!({"method": "server/discover"})))
            .respond_with(move |http: &wiremock::Request| {
                let request: Value = http.body_json().expect("MCP discovery request");
                let id = if status == 400 {
                    Value::Null
                } else {
                    request["id"].clone()
                };
                let response = ResponseTemplate::new(status).set_body_json(json!({
                    "jsonrpc": "2.0", "id": id,
                    "error": {"code": code, "message": message},
                }));
                if challenge {
                    response.insert_header("www-authenticate", "Bearer")
                } else {
                    response
                }
            })
            .expect(1..)
            .mount(&server)
            .await;
        let params = chat.resume_params(Some(registration(&server)));
        send_request(
            &mut chat.desktop,
            "thread/resume",
            /*id*/ 2,
            Some(params),
        )
        .await?;
        let error = read_error_for_id(&mut chat.desktop, /*id*/ 2).await?;
        assert!(error.error.message.contains("could not be attached"));
        assert_eq!(request_count(&server, "initialize").await, 0);
        assert_eq!(request_count(&server, "tools/call").await, 0);
    }
    Ok(())
}

#[tokio::test]
async fn desktop_retries_identical_failed_registration() -> Result<()> {
    let server = MockServer::start().await;
    let failure = Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("authorization", AUTHORIZATION))
        .and(body_partial_json(json!({"method": "initialize"})))
        .respond_with(ResponseTemplate::new(400))
        .expect(1..)
        .mount_as_scoped(&server)
        .await;
    let mut chat = Rejoin::after_restart(None, &["create_thread"]).await?;
    let params = chat.resume_params(Some(registration(&server)));
    send_request(
        &mut chat.desktop,
        "thread/resume",
        /*id*/ 2,
        Some(params),
    )
    .await?;
    let error = read_error_for_id(&mut chat.desktop, /*id*/ 2).await?;
    assert!(error.error.message.contains("could not be attached"));
    assert!(!serde_json::to_string(&error)?.contains("synthetic-current-session"));
    let failed_attempts = request_count(&server, "initialize").await;
    assert!(failed_attempts > 0);
    assert_eq!(request_count(&server, "tools/call").await, 0);
    // wiremock sorts overlapping responders by priority but drops a scoped mock by index.
    drop(failure);
    mount_desktop(&server, AUTHORIZATION).await;
    chat.resume(Some(registration(&server))).await?;
    assert!(request_count(&server, "initialize").await > failed_attempts);
    chat.assert_connected("codex_app", &server).await?;
    chat.run_turn(/*allowed*/ true).await?;
    assert_eq!(request_count(&server, "tools/call").await, 1);
    Ok(())
}

#[tokio::test]
async fn desktop_preserves_other_servers_and_honors_narrowing_and_disable() -> Result<()> {
    let other = desktop_server(AUTHORIZATION).await;
    let mut chat = Rejoin::after_restart(
        Some(json!({"mcp_servers.other": registration(&other)})),
        &[
            "create_thread",
            "create_thread",
            "fork_thread",
            "create_thread",
            "create_thread",
            "create_thread",
        ],
    )
    .await?;
    let server = desktop_server(AUTHORIZATION).await;
    let original = registration(&server);
    chat.resume(Some(original.clone())).await?;
    chat.assert_connected("codex_app", &server).await?;
    let initializations = request_count(&server, "initialize").await;
    chat.resume(Some(original.clone())).await?;
    chat.resume(None).await?;
    chat.assert_connected("codex_app", &server).await?;
    assert_eq!(request_count(&server, "initialize").await, initializations);
    chat.run_turn(/*allowed*/ true).await?;

    let mut narrowed = original.clone();
    narrowed["enabled_tools"] = json!(["fork_thread"]);
    chat.resume(Some(narrowed)).await?;
    chat.run_turn(/*allowed*/ false).await?;
    chat.run_turn(/*allowed*/ true).await?;

    let mut empty = original.clone();
    empty["enabled_tools"] = json!([]);
    chat.resume(Some(empty)).await?;
    chat.run_turn(/*allowed*/ false).await?;
    chat.resume(Some(original)).await?;
    chat.run_turn(/*allowed*/ true).await?;
    chat.resume(Some(json!({"enabled": false}))).await?;
    chat.run_turn(/*allowed*/ false).await?;
    assert_eq!(request_count(&server, "tools/call").await, 3);
    chat.assert_connected("other", &other).await?;
    Ok(())
}
