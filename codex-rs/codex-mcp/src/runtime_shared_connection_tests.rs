use super::*;
use crate::connection_manager::tests::create_ready_async_managed_client;
use crate::connection_pool::ConnectionSharing;
use crate::connection_pool::ConnectionSlot;
use crate::connection_pool::McpConnectionPool;
use crate::connection_pool::tests as fixture;
use codex_rmcp_client::ToolCallTimeout;
use crate::request_router::McpConnectionRequestRouter;
use futures::FutureExt;
use pretty_assertions::assert_eq;
use std::sync::atomic::AtomicUsize;
use tokio::sync::Notify;

#[test]
fn published_executor_config_requires_the_same_selection_and_environment() {
    use codex_protocol::protocol::EnvironmentConfigState;
    use codex_protocol::protocol::TurnEnvironmentSelection;
    use codex_utils_absolute_path::AbsolutePathBuf;
    use codex_utils_path_uri::PathUri;

    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let selection = TurnEnvironmentSelection {
        environment_id: "other-worker".to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let environment = Arc::new(Environment::default_for_tests());
    let mut config = crate::mcp::tests::test_mcp_config(cwd.to_path_buf());
    let mut catalog = crate::ResolvedMcpCatalog::builder();
    let mut executor: codex_config::McpServerConfig = serde_json::from_value(serde_json::json!({
        "url": "http://127.0.0.1:9", "environment_id": "other-worker"
    }))
    .expect("executor config");
    executor.enabled = false;
    let executor_registration =
        crate::McpServerRegistration::from_executor_config("docs".into(), executor);
    catalog.register(executor_registration.clone());
    let host: codex_config::McpServerConfig = serde_json::from_value(serde_json::json!({
        "url": "http://127.0.0.1:10"
    }))
    .expect("host config");
    catalog.register(crate::McpServerRegistration::from_config(
        "docs".into(),
        host,
    ));
    config.mcp_server_catalog = catalog.build();
    let runtime = McpRuntime::empty(/*prefix_mcp_tool_names*/ true);
    runtime.current.store(Arc::new(PublishedMcpRuntime {
        startup_input: None,
        connections: Arc::new(McpConnectionSet::empty(true)),
        config: Some(Arc::new(config)),
        auth: None,
        auth_manager: None,
        auth_token: None,
        auth_owner: None,
        auth_generation: Arc::new(()),
        plugins_available: false,
        ready_selected_capability_roots: Vec::new(),
        environment_selections: vec![selection.clone()].into(),
        ready_environments: HashMap::from([("other-worker".into(), Arc::clone(&environment))]),
        resolved_environment_selections: HashMap::from([(
            "other-worker".into(),
            selection.clone(),
        )]),
        empty_executor_configs: HashMap::new(),
        executor_configs: HashMap::from([(
            "other-worker".into(),
            (Arc::clone(&environment), vec![executor_registration]),
        )]),
        shutting_down: AtomicBool::new(false),
        cached_binding: Mutex::new(None),
    }));
    assert!(
        runtime
            .published_empty_executor_config(&selection, &environment)
            .is_none()
    );
    assert!(
        runtime
            .published_executor_config(&selection, &environment)
            .is_none(),
        "a local environment cannot supply remote evidence"
    );
    let replacement = Arc::new(Environment::default_for_tests());
    assert!(
        runtime
            .published_empty_executor_config(&selection, &replacement)
            .is_none()
    );
    assert!(
        runtime
            .published_executor_config(&selection, &replacement)
            .is_none()
    );
    let mut changed = selection.clone();
    changed.cwd = changed.cwd.join("other").expect("other cwd");
    assert!(
        runtime
            .published_empty_executor_config(&changed, &environment)
            .is_none()
    );
    assert!(
        runtime
            .published_executor_config(&changed, &environment)
            .is_none()
    );
}

fn publication_pause(runtime: &McpRuntime, submit_id: &str) -> Arc<RuntimePublicationPause> {
    let pause = Arc::new(RuntimePublicationPause {
        arrived: Notify::new(),
        release: Notify::new(),
    });
    runtime
        .publication_pauses
        .lock()
        .unwrap()
        .insert(submit_id.to_owned(), Arc::clone(&pause));
    pause
}

fn runtime_input(
    home: &std::path::Path,
    pool: McpConnectionPool,
    submit_id: &str,
    context: &McpRuntimeContext,
) -> McpRuntimeInput {
    let executable = std::env::var("CARGO_BIN_EXE_test_stdio_server")
        .expect("the test_stdio_server binary must be built and bound by the test runner");
    let server_config: codex_config::McpServerConfig = serde_json::from_value(serde_json::json!({
        "command": executable,
        "env": {
            "MCP_TEST_INITIALIZE_BARRIER_FILE": home.join("allow-initialize"),
            "MCP_TEST_DYNAMIC_SERVER_METADATA": "1"
        },
        "startup_timeout_sec": 30,
    }))
    .unwrap();
    runtime_input_for_config(home, pool, submit_id, context, server_config)
}

fn runtime_input_for_config(
    home: &std::path::Path,
    pool: McpConnectionPool,
    submit_id: &str,
    context: &McpRuntimeContext,
    server_config: codex_config::McpServerConfig,
) -> McpRuntimeInput {
    let mut catalog = crate::ResolvedMcpCatalog::builder();
    catalog.register(crate::McpServerRegistration::from_config(
        "test_server".to_owned(),
        server_config.clone(),
    ));
    let mut config = crate::mcp::tests::test_mcp_config(home.to_path_buf());
    config.mcp_server_catalog = catalog.build();
    config.server_permissions.insert(
        McpServerKey::unscoped("test_server"),
        crate::McpServerPermissions::Thread,
    );
    McpRuntimeInput {
        network_policy_metadata: None,
        runtime_auth: None,
        startup_policy: McpStartupPolicy::Eager,
        config: Arc::new(config),
        plugins_available: false,
        ready_selected_capability_roots: Vec::new(),
        mcp_servers: HashMap::from([(
            McpServerKey::unscoped("test_server"),
            crate::server::EffectiveMcpServer::from_host_config(server_config),
        )]),
        submit_id: submit_id.to_owned(),
        tx_event: None,
        startup_cancellation_token: CancellationToken::new(),
        connection_pool: pool.clone(),
        connection_pool_mode: McpConnectionPoolMode::Reuse,
        runtime_context: context.clone().with_connection_pool(pool),
        codex_apps_tools_cache: ConnectorRuntimeManager::default(),
        tool_catalog_cache: McpToolCatalogCache::default(),
        codex_apps_tools_cache_key: ConnectorRuntimeContextKey::personal(None, None),
        client_mcp_extensions: ClientMcpExtensions::default(),
        auth: None,
        auth_manager: None,
        elicitation_reviewer: None,
        elicitation_lifecycle: None,
    }
}

async fn wait_arrived(pause: &RuntimePublicationPause) {
    tokio::time::timeout(Duration::from_secs(10), pause.arrived.notified())
        .await
        .expect("candidate reached publication");
}

async fn publish_bounded(runtime: &McpRuntime, input: McpRuntimeInput, reuse: bool) -> bool {
    tokio::time::timeout(Duration::from_secs(20), runtime.publish(input, reuse))
        .await
        .expect("runtime publication timed out")
}

async fn shutdown_bounded(runtime: &McpRuntime) {
    tokio::time::timeout(Duration::from_secs(20), runtime.shutdown())
        .await
        .expect("runtime shutdown timed out");
}

fn process_id(binding: &crate::McpBinding) -> u32 {
    let echo = binding
        .tools()
        .iter()
        .find(|tool| tool.server_name() == "test_server" && tool.tool.name == "echo")
        .expect("echo tool from the test server");
    echo.tool
        .description
        .as_deref()
        .expect("test process description")
        .strip_prefix("Echo from rmcp-test-process-")
        .and_then(|value| value.strip_suffix('.'))
        .expect("exact test process description")
        .parse()
        .expect("numeric test process ID")
}

#[tokio::test]
async fn concurrent_first_publications_converge_within_root_and_isolate_other_roots() {
    let home = tempfile::tempdir().unwrap();
    let pool = McpConnectionPool::default();
    let context = fixture::context();
    let first = Arc::new(McpRuntime::empty(true));
    let second = Arc::new(McpRuntime::empty(true));
    let first_pause = publication_pause(&first, "first");
    let second_pause = publication_pause(&second, "second");
    let first_task = {
        let runtime = Arc::clone(&first);
        let input = runtime_input(home.path(), pool.clone(), "first", &context);
        tokio::spawn(async move { runtime.publish(input, true).await })
    };
    let second_task = {
        let runtime = Arc::clone(&second);
        let input = runtime_input(home.path(), pool.clone(), "second", &context);
        tokio::spawn(async move { runtime.publish(input, true).await })
    };
    wait_arrived(&first_pause).await;
    wait_arrived(&second_pause).await;
    first_pause.release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), first_task)
            .await
            .unwrap()
            .unwrap()
    );
    second_pause.release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), second_task)
            .await
            .unwrap()
            .unwrap()
    );
    let first_set = Arc::clone(&first.current.load_full().connections);
    let second_set = Arc::clone(&second.current.load_full().connections);
    assert!(
        first_set.shares_server_connection(&second_set, &McpServerKey::unscoped("test_server"))
    );

    let other = McpRuntime::empty(true);
    assert!(
        publish_bounded(
            &other,
            runtime_input(home.path(), McpConnectionPool::default(), "other", &context),
            true
        )
        .await
    );
    let other_set = Arc::clone(&other.current.load_full().connections);
    assert!(
        !first_set.shares_server_connection(&other_set, &McpServerKey::unscoped("test_server"))
    );
    std::fs::write(home.path().join("allow-initialize"), b"ready").unwrap();
    let first_binding = tokio::time::timeout(
        Duration::from_secs(20),
        first.current_binding_for_call(&McpServerKey::unscoped("test_server")),
    )
    .await
    .unwrap()
    .expect("first binding");
    let second_binding = tokio::time::timeout(
        Duration::from_secs(20),
        second.current_binding_for_call(&McpServerKey::unscoped("test_server")),
    )
    .await
    .unwrap()
    .expect("second binding");
    let other_binding = tokio::time::timeout(
        Duration::from_secs(20),
        other.current_binding_for_call(&McpServerKey::unscoped("test_server")),
    )
    .await
    .unwrap()
    .expect("other-root binding");
    assert_eq!(process_id(&first_binding), process_id(&second_binding));
    assert_ne!(process_id(&first_binding), process_id(&other_binding));
    drop((first_binding, second_binding, other_binding));
    shutdown_bounded(&first).await;
    shutdown_bounded(&second).await;
    shutdown_bounded(&other).await;
}

#[tokio::test]
async fn invalidation_after_publication_gate_prevents_remote_mcp_start() {
    let home = tempfile::tempdir().unwrap();
    let (url, starts, server) = codex_exec_server_test_support::counting_executor()
        .await
        .unwrap();
    let manager =
        Arc::new(codex_exec_server_test_support::environment_manager_without_environments());
    manager
        .upsert_environment("worker".into(), url, None)
        .unwrap();
    let environment = manager.get_environment("worker").unwrap();
    tokio::time::timeout(Duration::from_secs(5), environment.wait_until_ready())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), environment.info())
        .await
        .unwrap()
        .unwrap();
    let bound = Arc::new(
        environment
            .connected_registry_view(CancellationToken::new())
            .unwrap(),
    );
    let runtime = McpRuntime::empty(true);
    let reservation = runtime.reserve_publication_if(|| true).unwrap();
    let guarded = Arc::new(
        bound
            .with_dispatch_admission(reservation.dispatch_admission())
            .unwrap(),
    );
    let status_context = McpRuntimeContext::new(manager, home.path().to_path_buf())
        .with_selected_environments(Arc::default(), HashMap::from([("worker".into(), bound)]))
        .with_blocked_executor_environments(HashSet::from(["worker".into()]));
    let context = status_context
        .clone()
        .with_guarded_executor_environments(HashMap::from([("worker".into(), guarded)]));
    let server_config: codex_config::McpServerConfig = serde_json::from_value(serde_json::json!({
        "command": "synthetic-optional-server", "environment_id": "worker", "cwd": home.path()
    }))
    .unwrap();
    let http_config: codex_config::McpServerConfig = serde_json::from_value(serde_json::json!({
        "url": "http://127.0.0.1:9/mcp", "environment_id": "worker"
    }))
    .unwrap();
    assert!(
        status_context
            .resolve_http_client("test_server", &http_config)
            .is_err()
    );
    let mut input = runtime_input_for_config(
        home.path(),
        McpConnectionPool::default(),
        "held-after-publication",
        &context,
        server_config.clone(),
    );
    let key = McpServerKey::in_environment("worker", "test_server");
    let mut catalog = crate::ResolvedMcpCatalog::builder();
    catalog.register(crate::McpServerRegistration::from_executor_config(
        "test_server".into(),
        server_config.clone(),
    ));
    let config = Arc::make_mut(&mut input.config);
    config.mcp_server_catalog = catalog.build();
    config.server_permissions.clear();
    config
        .server_permissions
        .insert(key.clone(), crate::McpServerPermissions::Thread);
    input.mcp_servers = HashMap::from([(
        key.clone(),
        crate::server::EffectiveMcpServer::from_config_with_policy(
            server_config,
            crate::server::McpCredentialPolicy::ExecutorOnly,
        ),
    )]);
    let status_config = Arc::clone(&input.config);
    let status_servers = input.mcp_servers.clone();
    let pause = Arc::new(RuntimePublicationPause {
        arrived: Notify::new(),
        release: Notify::new(),
    });
    runtime
        .startup_pauses
        .lock()
        .unwrap()
        .insert("held-after-publication".into(), Arc::clone(&pause));

    assert!(runtime.replace_reserved(input, reservation).await);
    wait_arrived(&pause).await;
    runtime.invalidate_apps_tool_refresh();
    let status = tokio::time::timeout(
        Duration::from_secs(5),
        crate::collect_mcp_server_status_snapshot_with_detail(
            &status_config,
            None,
            None,
            None,
            status_context,
            ConnectorRuntimeManager::default(),
            McpToolCatalogCache::default(),
            crate::McpSnapshotDetail::ToolsAndAuthOnly,
            status_servers,
        ),
    )
    .await
    .expect("status must not wait for the invalidated executor");
    assert!(status.server_keys.contains(&key));
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    pause.release.notify_one();
    tokio::time::timeout(
        Duration::from_secs(5),
        runtime.wait_for_server_startup(&key),
    )
    .await
    .unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    shutdown_bounded(&runtime).await;
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn reserved_publication_rejects_stale_inputs_and_other_runtimes() {
    let home = tempfile::tempdir().unwrap();
    let runtime = McpRuntime::empty(true);
    let other = McpRuntime::empty(true);
    let context = fixture::context();
    let pool = McpConnectionPool::default();
    assert!(runtime.reserve_publication_if(|| false).is_none());

    let stale = runtime.reserve_publication_if(|| true).unwrap();
    runtime.invalidate_apps_tool_refresh();
    assert!(
        !runtime
            .replace_reserved(
                runtime_input(home.path(), pool.clone(), "stale", &context),
                stale
            )
            .await
    );
    assert!(runtime.current.load().config.is_none());

    let wrong_runtime = runtime.reserve_publication_if(|| true).unwrap();
    assert!(
        !other
            .replace_reserved(
                runtime_input(home.path(), pool, "wrong", &context),
                wrong_runtime
            )
            .await
    );
    assert!(other.current.load().config.is_none());

    std::fs::write(home.path().join("allow-initialize"), b"ready").unwrap();
    let reservation = runtime.reserve_publication_if(|| true).unwrap();
    let dispatch = reservation.dispatch_admission();
    assert!(
        runtime
            .replace_reserved(
                runtime_input(
                    home.path(),
                    McpConnectionPool::default(),
                    "current",
                    &context
                ),
                reservation.clone(),
            )
            .await
    );
    let binding = runtime.current_binding().await.expect("current binding");
    assert!(runtime.with_reserved_binding(&reservation, &binding, || true));
    assert!(!dispatch.is_revoked());
    runtime.invalidate_apps_tool_refresh_with(|| {});
    assert!(dispatch.is_revoked());
    assert!(!runtime.with_reserved_binding(&reservation, &binding, || true));
    shutdown_bounded(&runtime).await;
    shutdown_bounded(&other).await;
}

#[tokio::test]
async fn superseded_and_cancelled_publications_never_replace_the_current_runtime() {
    let home = tempfile::tempdir().unwrap();
    let runtime = Arc::new(McpRuntime::empty(true));
    let pool = McpConnectionPool::default();
    let context = fixture::context();
    let pause = publication_pause(&runtime, "superseded");
    let task = {
        let runtime = Arc::clone(&runtime);
        let input = runtime_input(home.path(), pool.clone(), "superseded", &context);
        tokio::spawn(async move { runtime.publish(input, true).await })
    };
    wait_arrived(&pause).await;
    assert!(
        publish_bounded(
            &runtime,
            runtime_input(home.path(), pool.clone(), "winner", &context),
            true
        )
        .await
    );
    let winner = runtime.current.load_full();
    pause.release.notify_one();
    assert!(
        !tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
    );
    assert!(Arc::ptr_eq(&winner, &runtime.current.load_full()));

    let pause = publication_pause(&runtime, "cancelled");
    let input = runtime_input(home.path(), pool, "cancelled", &context);
    let cancellation = input.startup_cancellation_token.clone();
    let task = {
        let runtime = Arc::clone(&runtime);
        tokio::spawn(async move { runtime.publish(input, true).await })
    };
    wait_arrived(&pause).await;
    cancellation.cancel();
    pause.release.notify_one();
    assert!(
        !tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
    );
    assert!(Arc::ptr_eq(&winner, &runtime.current.load_full()));
    shutdown_bounded(&runtime).await;
}

#[tokio::test]
async fn replacement_keeps_an_existing_binding_usable_until_its_call_finishes() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("allow-initialize"), b"ready").unwrap();
    let pool = McpConnectionPool::default();
    let context = fixture::context();
    let runtime = McpRuntime::empty(true);
    assert!(
        publish_bounded(
            &runtime,
            runtime_input(home.path(), pool.clone(), "old", &context),
            true
        )
        .await
    );
    let binding = tokio::time::timeout(
        Duration::from_secs(20),
        runtime.current_binding_for_call(&McpServerKey::unscoped("test_server")),
    )
    .await
    .unwrap()
    .expect("old binding is ready");
    let old_call = binding
        .prepare_call(&McpServerKey::unscoped("test_server"), "echo")
        .expect("old echo tool");
    let old_pid = process_id(&binding);
    let mut replacement = runtime_input(home.path(), pool, "new", &context);
    replacement.connection_pool_mode = McpConnectionPoolMode::Replace;
    assert!(publish_bounded(&runtime, replacement, false).await);
    let old_result = old_call
        .call(
            Some(serde_json::json!({"message": "old generation"})),
            None,
            Some(Duration::from_secs(10)),
        )
        .await
        .expect("captured old generation remains usable");
    assert_ne!(old_result.is_error, Some(true));
    assert_eq!(
        old_result
            .structured_content
            .as_ref()
            .and_then(|value| value["echo"].as_str()),
        Some(format!("rmcp-test-process-{old_pid}").as_str())
    );
    let new_binding = tokio::time::timeout(
        Duration::from_secs(20),
        runtime.current_binding_for_call(&McpServerKey::unscoped("test_server")),
    )
    .await
    .unwrap()
    .expect("new binding is ready");
    assert_ne!(process_id(&binding), process_id(&new_binding));
    let new_pid = process_id(&new_binding);
    let new_result = new_binding
        .prepare_call(&McpServerKey::unscoped("test_server"), "echo")
        .unwrap()
        .call(
            Some(serde_json::json!({"message": "new generation"})),
            None,
            Some(Duration::from_secs(10)),
        )
        .await
        .expect("new generation is usable");
    assert_ne!(new_result.is_error, Some(true));
    assert_eq!(
        new_result
            .structured_content
            .as_ref()
            .and_then(|value| value["echo"].as_str()),
        Some(format!("rmcp-test-process-{new_pid}").as_str())
    );
    drop(old_call);
    drop(binding);
    shutdown_bounded(&runtime).await;
}

#[tokio::test]
async fn forced_refresh_replaces_pending_connection_without_interrupting_other_chats() {
    let pool = McpConnectionPool::default();
    let key = fixture::key(&fixture::context(), &fixture::config());
    let request_router = McpConnectionRequestRouter::default();
    let starts = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let launch = Arc::new(fixture::startup(
        ConnectionSharing::Negotiated,
        Arc::clone(&starts),
        Arc::clone(&started),
        Arc::clone(&release),
        fixture::TestServer::default(),
    ));
    let slot = Arc::new(ConnectionSlot::default());
    let first = {
        let pool = pool.clone();
        let key = key.clone();
        let request_router = request_router.clone();
        let slot = Arc::clone(&slot);
        let launch = Arc::clone(&launch);
        async move {
            pool.connect(
                slot,
                key,
                request_router,
                Arc::default(),
                /*tool_catalog_cache_context*/ None,
                CancellationToken::new(),
                &*launch,
            )
            .await
            .result
        }
        .boxed()
        .shared()
    };
    let mut poll_first = first.clone();
    assert!(futures::poll!(&mut poll_first).is_pending());
    let other = pool.connect(
        Arc::default(),
        key.clone(),
        request_router.clone(),
        Arc::default(),
        /*tool_catalog_cache_context*/ None,
        CancellationToken::new(),
        &*launch,
    );
    tokio::pin!(other);
    assert!(futures::poll!(&mut other).is_pending());
    started.notified().await;
    let mut owner = create_ready_async_managed_client(Vec::new()).await;
    owner.client = first;
    owner.connection_slot = Some(slot);
    let mut connections = McpConnectionSet::empty(/*prefix_mcp_tool_names*/ true);
    connections.insert_test_client("test_server", owner);
    let connections = Arc::new(connections);
    let config = Arc::new(crate::mcp::tests::test_mcp_config(std::env::temp_dir()));
    let runtime = McpRuntime::empty(/*prefix_mcp_tool_names*/ true);
    runtime.current.store(Arc::new(PublishedMcpRuntime {
        startup_input: None,
        connections: Arc::clone(&connections),
        config: Some(Arc::clone(&config)),
        auth: None,
        auth_manager: None,
        auth_token: None,
        auth_owner: None,
        auth_generation: Arc::new(()),
        plugins_available: false,
        ready_selected_capability_roots: Vec::new(),
        environment_selections: Arc::default(),
        ready_environments: HashMap::new(),
        resolved_environment_selections: HashMap::new(),
        empty_executor_configs: HashMap::new(),
        executor_configs: HashMap::new(),
        shutting_down: AtomicBool::new(false),
        cached_binding: Mutex::new(None),
    }));
    let input = McpRuntimeInput {
        network_policy_metadata: None,
        runtime_auth: None,
        startup_policy: McpStartupPolicy::Eager,
        connection_pool: pool.clone(),
        connection_pool_mode: McpConnectionPoolMode::Reuse,
        config,
        plugins_available: false,
        ready_selected_capability_roots: Vec::new(),
        mcp_servers: HashMap::new(),
        submit_id: "refresh".to_string(),
        tx_event: None,
        startup_cancellation_token: CancellationToken::new(),
        runtime_context: fixture::context(),
        codex_apps_tools_cache: ConnectorRuntimeManager::default(),
        tool_catalog_cache: McpToolCatalogCache::default(),
        codex_apps_tools_cache_key: ConnectorRuntimeContextKey::personal(
            /*account_id*/ None, /*chatgpt_user_id*/ None,
        ),
        client_mcp_extensions: ClientMcpExtensions::default(),
        auth: None,
        auth_manager: None,
        elicitation_reviewer: None,
        elicitation_lifecycle: None,
    };
    let server_key = crate::McpServerKey::unscoped("test_server");
    let binding = runtime.current_binding_for_call(&server_key);
    tokio::pin!(binding);
    assert!(futures::poll!(&mut binding).is_pending());
    runtime.reconnect_on_next_refresh();
    runtime.replace(input).await;
    let _replacement = tokio::time::timeout(
        Duration::from_secs(1),
        pool.connect(
            Arc::default(),
            key.clone(),
            request_router.clone(),
            Arc::default(),
            /*tool_catalog_cache_context*/ None,
            CancellationToken::new(),
            &*launch,
        ),
    )
    .await
    .expect("forced refresh must not wait for the old startup")
    .result
    .unwrap();
    release.notify_one();
    let other = other.await.result.unwrap();
    other
        .call_tool(
            "test".to_string(),
            /*arguments*/ None,
            |_| Ok(None),
            /*timeout*/ None,
            /*lease*/ None,
        )
        .await
        .unwrap();

    // A second refresh of the old owner must not evict the newer replacement.
    connections.retire_shared_connections();
    let _joined = pool
        .connect(
            Arc::default(),
            key,
            request_router,
            Arc::default(),
            /*tool_catalog_cache_context*/ None,
            CancellationToken::new(),
            &*launch,
        )
        .await
        .result
        .unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 2);

    let binding = binding.await.expect("binding from the old publication");
    runtime.shutdown().await;
    assert!(
        binding
            .list_resources(&McpServerKey::unscoped("test_server"), /*params*/ None)
            .await
            .is_err()
    );
    other
        .call_tool(
            "test".to_string(),
            /*arguments*/ None,
            |_| Ok(None),
            /*timeout*/ None,
            /*lease*/ None,
        )
        .await
        .unwrap();
    let transport = Arc::clone(&other.client);
    let mut other_owner = create_ready_async_managed_client(Vec::new()).await;
    other_owner.client = futures::future::ready(Ok(other)).boxed().shared();
    other_owner.shutdown().await;
    assert!(transport.is_closed().await);
    drop(binding);
}
