#![cfg(test)]
//! Tests for environment selection, readiness, and configuration inheritance.

use std::time::Duration;

use crate::LoadedAgentsMd;
use crate::config::PermissionProfileSnapshot;
use codex_exec_server::Environment;
use codex_exec_server::ExecServerRuntimeOptions;
use codex_exec_server::LOCAL_ENVIRONMENT_ID;
use codex_exec_server::REMOTE_ENVIRONMENT_ID;
use codex_exec_server_test_support::environment_manager_without_environments;
use codex_http_client::HttpClientFactory;
use codex_http_client::OutboundProxyPolicy;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::models::ActivePermissionProfile;
use codex_protocol::models::PermissionProfile;
use codex_protocol::permissions::FileSystemSandboxPolicyContext;
use codex_protocol::protocol::EnvironmentConnectionEvent;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::TurnEnvironmentRequest;
use codex_protocol::protocol::TurnEnvironmentSelection;
use codex_protocol::sandbox::SandboxType;
use codex_state::SessionModelIdMapping;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_path_uri::PathUri;
use futures::SinkExt;
use futures::StreamExt;
use pretty_assertions::assert_eq;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::Level;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_test::internal::MockWriter;

use super::*;

impl ThreadEnvironments {
    /// Test fixtures inherit the entire snapshot without overriding the initial selections.
    pub(crate) fn new(
        environment_manager: Arc<EnvironmentManager>,
        local_shell: Shell,
        thread_defaults: ThreadEnvironmentDefaults,
        shell_snapshot: ShellSnapshot,
        mut inherited: TurnEnvironmentSnapshot,
        non_blocking_snapshots: bool,
        executor_discovery: Option<Arc<ExecutorDiscovery>>,
    ) -> Self {
        inherited
            .environments
            .retain(|env| !matches!(env, TurnEnvironmentState::Failed { .. }));
        Self::from_selections(
            environment_manager,
            local_shell,
            thread_defaults,
            shell_snapshot,
            &inherited.all_selections(),
            inherited,
            non_blocking_snapshots,
            executor_discovery,
        )
    }
}

pub(super) fn worker_auth_owner() -> AuthOwner {
    codex_login::AuthManager::from_auth_for_testing(codex_login::CodexAuth::from_api_key(
        "synthetic",
    ))
    .auth_owner()
}

impl ThreadEnvironments {
    fn begin_default_secondary_admissions(
        &self,
        requested: &[TurnEnvironmentSelection],
        defaults: &[DefaultSecondaryEnvironment],
    ) -> Option<DefaultSecondaryAdmissions> {
        self.begin_default_secondary_admissions_for_owner(worker_auth_owner(), requested, defaults)
    }
}

#[test]
fn late_grant_requires_empty_mcp_and_rejects_cancelled_validation() {
    let grant = Arc::new(OnDemandGrant {
        revoked: CancellationToken::new(),
        requires_empty_mcp: true,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    assert!(!guard.commit(&CancellationToken::new()));
    assert!(!grant.committed());

    let grant = Arc::new(OnDemandGrant {
        revoked: CancellationToken::new(),
        requires_empty_mcp: true,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    let cancelled = CancellationToken::new();
    assert!(guard.mark_empty_mcp_verified(&cancelled));
    cancelled.cancel();
    assert!(!guard.commit(&cancelled));
    assert!(!grant.committed());

    let grant = Arc::new(OnDemandGrant {
        revoked: CancellationToken::new(),
        requires_empty_mcp: true,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    let cancelled = CancellationToken::new();
    assert!(guard.mark_empty_mcp_verified(&cancelled));
    assert!(guard.commit(&cancelled));
    assert!(grant.committed());
}

#[tokio::test]
async fn on_demand_grant_rolls_back_cancelled_request_without_revoking_a_successful_waiter() {
    let revoked = CancellationToken::new();
    let grant = Arc::new(OnDemandGrant {
        revoked: revoked.clone(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let first = OnDemandGrant::acquire(&grant).expect("first requester");
    let second = OnDemandGrant::acquire(&grant).expect("coalesced requester");
    assert!(!grant.committed());
    let (refreshed, refreshed_rx) = tokio::sync::oneshot::channel();
    let first_task = tokio::spawn(async move {
        let _guard = first;
        let _ = refreshed.send(());
        std::future::pending::<()>().await;
    });
    refreshed_rx.await.expect("post-refresh barrier");
    first_task.abort();
    let _ = first_task.await;
    assert!(
        !revoked.is_cancelled(),
        "the second requester still owns validation"
    );
    assert!(second.commit(&CancellationToken::new()));
    assert!(grant.committed());
    assert!(!revoked.is_cancelled());

    let revoked = CancellationToken::new();
    let grant = Arc::new(OnDemandGrant {
        revoked: revoked.clone(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    let (ready, ready_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _guard = guard;
        let _ = ready.send(());
        std::future::pending::<()>().await;
    });
    ready_rx.await.expect("post-refresh barrier");
    task.abort();
    let _ = task.await;
    assert!(
        revoked.is_cancelled(),
        "dropping the future revokes its uncommitted grant"
    );

    let revoked = CancellationToken::new();
    let grant = Arc::new(OnDemandGrant {
        revoked: revoked.clone(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(!guard.commit(&cancelled));
    assert!(revoked.is_cancelled());
}

async fn deferred_retry_worker() -> (Arc<ThreadEnvironments>, TurnEnvironmentSelection) {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    manager
        .upsert_environment(
            "retry-worker".to_string(),
            "ws://127.0.0.1:1".to_string(),
            None,
        )
        .expect("registration");
    let registration = manager.get_environment("retry-worker").expect("registered");
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: "retry-worker".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let environments =
        resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
            .await;
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
        CancellationToken::new(),
        None,
        None,
    ));
    environments
        .begin_default_secondary_admissions(
            &[local, rejection.clone()],
            &[DefaultSecondaryEnvironment::InitiallyUnavailable(original)],
        )
        .expect("admission");
    (environments, rejection)
}

#[tokio::test]
async fn failed_discovery_invalidates_only_its_current_verified_view() {
    let (environments, rejection) = deferred_retry_worker().await;
    let install = || {
        let mut state = environments.state.lock().expect("state");
        let admission = &mut state
            .default_secondary_admissions
            .as_mut()
            .expect("admissions")
            .secondaries[0];
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        assert!(admission.verified.is_none());
        assert!(!attempt.revoked.is_cancelled());
        let recovery = InitialTurnEnvironmentRecovery::pending_for_test(
            rejection.clone(),
            attempt.revoked.clone(),
        );
        let mut view = TurnEnvironment::new(
            admission.selection.clone(),
            EnvironmentConfigOrigin::Thread,
            Arc::clone(&admission.registration),
            /*shell*/ None,
        );
        view.initial_recovery = Some(Arc::clone(&recovery));
        admission.verified = Some(view);
        recovery
    };
    let first = install();
    environments.revoke_failed_discovery(&first);
    assert!(first.cancellation().is_cancelled());
    let second = install();
    environments.revoke_failed_discovery(&first);
    assert!(!second.cancellation().is_cancelled());

    second.revoke();
    environments.revoke_failed_discovery(&second);
    let state = environments.state.lock().expect("state");
    let admission = &state
        .default_secondary_admissions
        .as_ref()
        .expect("admissions")
        .secondaries[0];
    assert!(
        !admission.matches_initial_rejection(&state),
        "a failed read must not re-arm an already revoked view"
    );
}

#[tokio::test]
async fn rolled_back_grant_can_retry_without_restoring_revoked_authority() {
    let (environments, rejection) = deferred_retry_worker().await;
    let mut state = environments.state.lock().expect("state");
    let admission = &mut state
        .default_secondary_admissions
        .as_mut()
        .expect("admissions")
        .secondaries[0];
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    let grant = Arc::new(OnDemandGrant {
        revoked: attempt.revoked.clone(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("grant");
    admission.on_demand_turn_id = Some("turn".to_string());
    admission.on_demand_grant = Some(grant);
    drop(guard);
    environments.retry_rolled_back_grant(&mut state, &rejection, "turn");
    let admission = &mut state
        .default_secondary_admissions
        .as_mut()
        .expect("admissions")
        .secondaries[0];
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    assert!(
        !attempt.revoked.is_cancelled(),
        "same-turn retry restores only the rolled-back grant"
    );

    let grant = Arc::new(OnDemandGrant {
        revoked: attempt.revoked.clone(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("grant");
    admission.on_demand_grant = Some(grant);
    drop(guard);
    admission
        .initial_recovery
        .as_ref()
        .expect("attempt")
        .revoke();
    environments.retry_rolled_back_grant(&mut state, &rejection, "turn");
    let attempt = state
        .default_secondary_admissions
        .as_ref()
        .expect("admissions")
        .secondaries[0]
        .initial_recovery
        .as_ref()
        .expect("attempt");
    assert!(
        attempt.revoked.is_cancelled(),
        "owner revocation must not be restored"
    );
}

#[tokio::test]
async fn stale_step_exposes_the_original_rejection_only_for_its_named_worker() {
    let (envs, rejection) = deferred_retry_worker().await;
    let id = &rejection.environment_id;
    let (url, starts, server) = codex_exec_server_test_support::counting_executor()
        .await
        .expect("executor");
    envs.environment_manager
        .upsert_environment(id.clone(), url, None)
        .expect("register worker");
    let worker = envs
        .environment_manager
        .get_environment(id)
        .expect("worker");
    timeout(Duration::from_secs(5), worker.wait_until_ready())
        .await
        .expect("connection timeout")
        .expect("connection");
    let revoked = CancellationToken::new();
    let view = worker
        .connected_requested_worker_view(revoked.clone())
        .expect("connected view");
    let mut selected = rejection.clone();
    selected.config = EnvironmentConfigState::Ready(test_environment_config());
    let mut verified = TurnEnvironment::new(
        selected,
        EnvironmentConfigOrigin::Thread,
        Arc::new(view),
        /*shell*/ None,
    );
    verified.initial_recovery = Some(InitialTurnEnvironmentRecovery::pending_for_test(
        rejection.clone(),
        CancellationToken::new(),
    ));
    let step = TurnEnvironmentState::Ready(verified);
    assert_eq!(step.rejection_for_verification(id), None);
    revoked.cancel();
    assert_eq!(step.rejection_for_verification("another-worker"), None);
    assert_eq!(step.rejection_for_verification(id), Some(&rejection));
    assert!(step.ready().is_none());
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn pending_initial_verification_remains_eligible_until_registration_changes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    manager
        .upsert_environment(
            "pending-worker".to_string(),
            format!("ws://{}", listener.local_addr().expect("address")),
            None,
        )
        .expect("registration");
    let registration = manager
        .get_environment("pending-worker")
        .expect("registered");
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: "pending-worker".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let environments =
        resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
            .await;
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
        CancellationToken::new(),
        Some(BackgroundSecondaryVerification {
            limit: Arc::new(Semaphore::new(1)),
            manager: Arc::downgrade(&manager),
            pending: Mutex::new(None),
        }),
        None,
    ));
    let admissions = environments
        .begin_default_secondary_admissions(
            &[local, rejection],
            &[DefaultSecondaryEnvironment::InitiallyUnavailable(original)],
        )
        .expect("admission");
    let home = tempfile::tempdir().expect("codex home");
    let config = crate::config::ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .build()
        .await
        .expect("config");
    let denied = environments.snapshot_now();
    environments
        .verify_default_secondaries(&config, admissions, denied)
        .await;
    let admissions = {
        let state = environments.state.lock().expect("state");
        let admissions = state
            .default_secondary_admissions
            .as_ref()
            .expect("admissions");
        let admission = &admissions.secondaries[0];
        assert!(admission.verified.is_none());
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        assert!(!attempt.authority.is_cancelled());
        assert!(!attempt.revoked.is_cancelled());
        admissions.clone()
    };

    manager
        .upsert_environment(
            "pending-worker".to_string(),
            "ws://127.0.0.1:1".to_string(),
            None,
        )
        .expect("replace registration");
    let denied = environments.snapshot_now();
    environments
        .verify_default_secondaries(&config, admissions, denied)
        .await;
    let state = environments.state.lock().expect("state");
    let admission = &state
        .default_secondary_admissions
        .as_ref()
        .expect("admissions")
        .secondaries[0];
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    assert!(attempt.authority.is_cancelled());
    assert!(attempt.revoked.is_cancelled());
}

#[tokio::test]
async fn failed_environment_cannot_be_inherited_by_spawn_agent() {
    let mut snapshot = super::TurnEnvironmentSnapshot {
        environments: vec![super::TurnEnvironmentState::Failed {
            required_skills: Vec::new(),
            selection: TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::FromThread,
            },
            error: "environment is unavailable".to_string(),
        }],
        ..Default::default()
    };
    let error = snapshot
        .to_spawn_selections()
        .expect_err("failed environment must not be omitted");
    assert!(
        error
            .to_string()
            .contains("cannot inherit a failed environment")
    );
    let super::TurnEnvironmentState::Failed { selection, .. } = &mut snapshot.environments[0]
    else {
        panic!("expected unavailable environment");
    };
    selection.config = EnvironmentConfigState::StartupUnavailable;
    let selection = selection.clone();
    assert_eq!(
        snapshot.to_spawn_selections().expect("startup rejection"),
        vec![selection.clone()],
    );
    assert_eq!(
        snapshot.inheritable_requests(),
        vec![selection.clone().into_request()]
    );
    let manager = Arc::new(environment_manager_without_environments());
    assert!(manager.get_environment(&selection.environment_id).is_none());
    let environments =
        resolve_turn_environments(manager, std::slice::from_ref(&selection)).await;
    environments.update_configured_selections(std::slice::from_ref(&selection));
    assert_eq!(environments.selections(), vec![selection.clone()]);
    assert_eq!(
        environments.configured_snapshot_now().all_selections(),
        vec![selection.clone()],
    );
    let snapshot = environments.snapshot().await;
    assert_eq!(snapshot.all_selections(), vec![selection]);
    assert!(snapshot.primary().is_none());
}

#[tokio::test]
async fn independent_fork_saves_a_request_not_a_grant_or_a_replacement() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: "late".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let capture = Arc::new(manager.capture_first_environment_registration("late"));
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::First(Arc::clone(&capture)),
        CancellationToken::new(),
        Some(BackgroundSecondaryVerification {
            limit: Arc::new(Semaphore::new(1)),
            manager: Arc::downgrade(&manager),
            pending: Mutex::new(None),
        }),
        None,
    ));
    let mut selection = rejection.clone();
    selection.config = EnvironmentConfigState::Ready(test_environment_config());
    let mut snapshot = TurnEnvironmentSnapshot {
        environments: Vec::new(),
        inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
            original, selection,
        )],
    };
    let saved = |snapshot: &TurnEnvironmentSnapshot| {
        let children = snapshot.child_default_secondaries(&manager);
        assert_eq!(children.len(), 1);
        children[0].owns_deferred_selection(&rejection)
    };
    assert!(!saved(&snapshot));
    let implicit = [local.clone(), rejection.clone()];
    let mut implicit_fork = snapshot.clone();
    let mut changed = implicit.clone();
    changed[1].config = EnvironmentConfigState::Pending;
    assert!(!implicit_fork.retain_implicit_fork_selections(&changed));
    let mut changed = implicit.clone();
    changed[1].cwd = changed[1].cwd.join("another-workspace").unwrap();
    assert!(!implicit_fork.retain_implicit_fork_selections(&changed));
    let mut changed = implicit.to_vec();
    changed.push(rejection.clone());
    assert!(!implicit_fork.retain_implicit_fork_selections(&changed));
    changed[2].environment_id = "unbound".into();
    assert!(!implicit_fork.retain_implicit_fork_selections(&changed));
    assert!(!saved(&implicit_fork));
    assert!(implicit_fork.retain_implicit_fork_selections(&implicit));
    assert!(saved(&implicit_fork));
    let mut requests = vec![local.into_request(), rejection.clone().into_request()];
    snapshot.retain_fork_selections(&requests);
    assert!(!saved(&snapshot));
    requests[1].config = EnvironmentConfigState::FromThread;
    let mut changed = requests.clone();
    changed[1].workspace_roots.push(rejection.cwd.clone());
    snapshot.retain_fork_selections(&changed);
    assert!(!saved(&snapshot));
    snapshot.retain_fork_selections(&requests);
    assert!(saved(&snapshot));
    assert!(capture.is_pending());
    assert!(snapshot.environments.is_empty());
    manager
        .upsert_environment("late".into(), "ws://127.0.0.1:1".into(), None)
        .unwrap();
    let first = manager.get_environment("late").unwrap();
    assert!(saved(&snapshot));
    let children = snapshot.child_default_secondaries(&manager);
    manager.remove_environment("late").unwrap();
    manager
        .upsert_environment("late".into(), "ws://127.0.0.1:2".into(), None)
        .unwrap();
    assert!(!children[0].owns_deferred_selection(&rejection));
    assert!(!saved(&snapshot));
    assert!(!snapshot.retain_implicit_fork_selections(&implicit));
    drop(first);
    assert!(!capture.is_pending());
    assert!(!saved(&snapshot));
}

pub(super) fn test_environment_config() -> EnvironmentConfig {
    EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: true,
        workspace_roots: Vec::new(),
        windows_sandbox_level: WindowsSandboxLevel::Disabled,
        windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
        use_legacy_landlock: false,
        permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::read_only()),
        shell_environment_policy: Default::default(),
        exec_policy: None,
        plugins: Default::default(),
        mcp_policy: None,
        network_policy: None,
        selected_capability_roots: Vec::new(),
    }
}

async fn resolve_turn_environments(
    environment_manager: Arc<EnvironmentManager>,
    selections: &[TurnEnvironmentSelection],
) -> Arc<ThreadEnvironments> {
    resolve_with_config(environment_manager, selections, test_environment_config()).await
}

async fn resolve_with_config(
    environment_manager: Arc<EnvironmentManager>,
    selections: &[TurnEnvironmentSelection],
    config: EnvironmentConfig,
) -> Arc<ThreadEnvironments> {
    let turn_environments = Arc::new(ThreadEnvironments::new(
        environment_manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(config, SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    ));
    turn_environments.update_selections(selections);
    turn_environments.snapshot().await;
    turn_environments
}

fn test_runtime_paths() -> ExecServerRuntimeOptions {
    ExecServerRuntimeOptions::new(
        std::env::current_exe().expect("current exe"),
        /*codex_linux_sandbox_exe*/ None,
    )
    .expect("runtime paths")
}

pub(super) async fn read_websocket_json(websocket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        match timeout(std::time::Duration::from_secs(5), websocket.next())
            .await
            .expect("websocket read should not time out")
            .expect("websocket should stay open")
            .expect("websocket frame should read")
        {
            Message::Text(text) => {
                return serde_json::from_str(text.as_ref()).expect("valid JSON-RPC message");
            }
            Message::Binary(bytes) => {
                return serde_json::from_slice(bytes.as_ref()).expect("valid JSON-RPC message");
            }
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("expected JSON-RPC message, got {other:?}"),
        }
    }
}

async fn serve_environment_info(listener: TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = listener.accept().await.expect("connection");
    let mut websocket = accept_async(stream).await.expect("websocket handshake");

    let initialize = read_websocket_json(&mut websocket).await;
    assert_eq!(initialize["method"], "initialize");
    websocket
        .send(Message::Text(
            serde_json::json!({
                "id": initialize["id"],
                "result": { "sessionId": "test-session" }
            })
            .to_string()
            .into(),
        ))
        .await
        .expect("initialize response");
    let initialized = read_websocket_json(&mut websocket).await;
    assert_eq!(initialized["method"], "initialized");

    let info = read_websocket_json(&mut websocket).await;
    assert_eq!(info["method"], "environment/info");
    websocket
        .send(Message::Text(
            serde_json::json!({
                "id": info["id"],
                "result": {
                    "shell": { "name": "zsh", "path": "/bin/zsh" },
                    "userHomeDir": "file:///home/remote",
                    "platformOs": "windows",
                    "temporaryDirectories": ["file:///tmp/remote"],
                    "capabilities": {"windowsMxc": true},
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .expect("environment info response");
    websocket
}

#[tokio::test]
async fn mismatched_child_profile_drops_ready_starting_and_failed_owner_authority() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let manager = Arc::new(
        EnvironmentManager::create_for_tests_with_local(
            Some(format!("ws://{}", listener.local_addr().expect("address"))),
            test_runtime_paths(),
        )
        .await,
    );
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let ready_worker = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        ..local.clone()
    };
    let rejected_worker = TurnEnvironmentSelection {
        environment_id: "rejected-worker".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let failed_owner_worker = TurnEnvironmentSelection {
        environment_id: "failed-owner-worker".to_string(),
        config: EnvironmentConfigState::Ready(test_environment_config()),
        ..local.clone()
    };
    let environments = ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );
    environments.update_selections(&[local, ready_worker.clone()]);
    let starting = environments.snapshot_now();
    assert!(starting.environments.iter().any(|environment| matches!(
        environment,
        TurnEnvironmentState::Starting(starting)
            if starting.selection.environment_id == REMOTE_ENVIRONMENT_ID
    )));
    let server = tokio::spawn(serve_environment_info(listener));
    let ready = timeout(Duration::from_secs(5), environments.snapshot())
        .await
        .expect("executor starts");
    let _socket = server.await.expect("keep the transport connected");
    assert!(
        ready
            .turn_environments()
            .any(|environment| environment.environment().is_remote())
    );

    for mut snapshot in [starting, ready] {
        snapshot.environments.push(TurnEnvironmentState::Failed {
            selection: rejected_worker.clone(),
            required_skills: Vec::new(),
            error: "startup unavailable".to_string(),
        });
        snapshot.environments.push(TurnEnvironmentState::Failed {
            selection: failed_owner_worker.clone(),
            required_skills: Vec::new(),
            error: "owner attachment failed".to_string(),
        });
        assert!(snapshot.all_selections().contains(&failed_owner_worker));
        snapshot.discard_inherited_environment_authority();
        let selections = snapshot.all_selections();
        assert_eq!(selections, vec![rejected_worker.clone()]);
    }
}

#[test]
fn deferred_secondary_merge_keeps_ready_worker_and_is_idempotent() {
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let ready = TurnEnvironmentSelection {
        environment_id: "ready-worker".to_string(),
        ..local.clone()
    };
    let rejected = TurnEnvironmentSelection {
        environment_id: "deferred-worker".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let later_rejected = TurnEnvironmentSelection {
        environment_id: "later-worker".to_string(),
        ..rejected.clone()
    };
    let make_candidate = |rejection: &TurnEnvironmentSelection| {
        DefaultSecondaryEnvironment::InitiallyUnavailable(Arc::new(
            InitialDefaultSecondary::new(
                rejection.clone(),
                InitialSecondaryRegistration::Existing(Weak::new()),
                CancellationToken::new(),
                None,
                None,
            ),
        ))
    };
    let selections = vec![
        local,
        ready.clone(),
        rejected.clone(),
        later_rejected.clone(),
    ];
    let mut existing = vec![DefaultSecondaryEnvironment::Ready(ready.clone())];
    assert!(!merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        Vec::new(),
    ));
    assert!(!merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        vec![make_candidate(&rejected)],
    ));
    assert_eq!(existing.len(), 2);
    assert!(existing[0].matches_saved_selection(&ready));
    assert!(existing[1].matches_saved_selection(&rejected));
    assert!(!merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        vec![make_candidate(&rejected)],
    ));
    assert_eq!(existing.len(), 2);
    assert!(merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        vec![make_candidate(&later_rejected)],
    ));
    assert_eq!(existing.len(), 3);
    assert!(existing[2].matches_saved_selection(&later_rejected));
    assert!(merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        vec![make_candidate(&rejected), make_candidate(&later_rejected)],
    ));
    assert_eq!(existing.len(), 3);
}

#[test]
fn repeated_entries_must_be_unambiguous_concrete_grants() {
    let root = AbsolutePathBuf::from_absolute_path("/workspace").expect("workspace");
    let child = PermissionProfile::workspace_write()
        .materialize_project_roots_with_workspace_roots(&[root]);
    let policy = child.file_system_sandbox_policy();
    let grant = policy
        .entries
        .iter()
        .find(|e| {
            matches!(e.path, FileSystemPath::Path { .. }) && e.access == FileSystemAccessMode::Write
        })
        .expect("concrete grant")
        .clone();
    let special = policy
        .entries
        .iter()
        .find(|e| matches!(e.path, FileSystemPath::Special { .. }))
        .expect("non-concrete grant")
        .clone();
    let profile = |fs: &codex_protocol::permissions::FileSystemSandboxPolicy| {
        PermissionProfile::from_runtime_permissions(fs, child.network_sandbox_policy())
    };
    let mut doubled = policy.clone();
    doubled.entries.push(special);
    assert!(!repeats_concrete_permissions(profile(&doubled), &child));
    let mut extra = policy.clone();
    extra.entries.push(grant.clone());
    assert!(repeats_concrete_permissions(profile(&extra), &child));
    assert!(!repeats_concrete_permissions(
        child.clone(),
        &profile(&extra)
    ));
    // A saved child can already repeat the read-only metadata entries.
    let mut recorded = policy.clone();
    let mut metadata = grant.clone();
    metadata.path = FileSystemPath::Path {
        path: AbsolutePathBuf::from_absolute_path("/workspace/.meta")
            .expect("metadata")
            .into(),
    };
    metadata.access = FileSystemAccessMode::Read;
    recorded.entries.extend([metadata.clone(), metadata]);
    let mut parent = recorded.clone();
    parent.entries.insert(policy.entries.len(), grant.clone());
    assert!(repeats_concrete_permissions(
        profile(&parent),
        &profile(&recorded)
    ));
    assert!(!repeats_concrete_permissions(
        profile(&recorded),
        &profile(&parent)
    ));

    // Even if both policies contain a second rule for this path, reject the ambiguity.
    for access in [FileSystemAccessMode::Read, FileSystemAccessMode::Deny] {
        let mut ambiguous = policy.clone();
        let mut conflicting = grant.clone();
        conflicting.access = access;
        ambiguous.entries.push(conflicting);
        let recorded = profile(&ambiguous);
        ambiguous.entries.push(grant.clone());
        assert!(!repeats_concrete_permissions(
            profile(&ambiguous),
            &recorded
        ));
    }
}

#[tokio::test]
async fn deferred_secondary_retries_after_worker_root_mismatch() {
    let child_root = tempfile::tempdir().expect("child root");
    let worker_root = tempfile::tempdir().expect("worker root");
    let child_root = AbsolutePathBuf::from_absolute_path(child_root.path()).expect("absolute");
    let worker_root =
        AbsolutePathBuf::from_absolute_path(worker_root.path()).expect("absolute");
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&child_root),
        workspace_roots: vec![PathUri::from_abs_path(&child_root)],
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: "deferred-worker".to_string(),
        cwd: PathUri::from_abs_path(&worker_root),
        workspace_roots: vec![PathUri::from_abs_path(&worker_root)],
        config: EnvironmentConfigState::StartupUnavailable,
        selected_capability_roots: Default::default(),
    };
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Weak::new()),
        CancellationToken::new(),
        None,
        None,
    ));
    let live = PermissionProfileSnapshot::active(
        PermissionProfile::workspace_write(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_workspace_roots(&[child_root]),
    );
    let snapshot = |profile: &PermissionProfileSnapshot| {
        let mut config = test_environment_config();
        config.permission_profile = profile.clone();
        let mut selection = rejection.clone();
        selection.config = EnvironmentConfigState::Ready(config);
        TurnEnvironmentSnapshot {
            environments: Vec::new(),
            inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
                Arc::clone(&original),
                selection,
            )],
        }
    };
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let mut existing = Vec::new();
    let selections = vec![local, rejection.clone()];
    let mut mismatch = snapshot(&live);
    mismatch.rebind_inherited_secondary_permission_profile(&live, &retained);
    assert!(!merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        mismatch.child_default_secondaries(&manager),
    ));
    assert!(existing.is_empty());

    let matching_live = PermissionProfileSnapshot::active(
        retained.permission_profile().clone(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    let mut matching = snapshot(&matching_live);
    matching.rebind_inherited_secondary_permission_profile(&matching_live, &retained);
    assert!(merge_deferred_default_secondaries(
        &mut existing,
        &selections,
        matching.child_default_secondaries(&manager),
    ));
    assert_eq!(existing.len(), 1);

    let mut policy = retained.permission_profile().file_system_sandbox_policy();
    let grant = policy
        .entries
        .iter()
        .find(|e| {
            matches!(e.path, FileSystemPath::Path { .. }) && e.access == FileSystemAccessMode::Write
        })
        .expect("concrete child root")
        .clone();
    policy.entries.push(grant);
    let repeated = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &policy,
        retained.permission_profile().network_sandbox_policy(),
    ));
    let mut restored = snapshot(&repeated);
    restored.rebind_inherited_secondary_permission_profile(&repeated, &retained);
    let mut fresh = Vec::new();
    assert!(merge_deferred_default_secondaries(
        &mut fresh,
        &selections,
        restored.child_default_secondaries(&manager),
    ));
    assert_eq!(fresh.len(), 1);
}

#[test]
fn recovered_workspace_worker_is_bounded_by_both_profiles() {
    use codex_protocol::permissions::FileSystemSandboxPolicyContext;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
        )
    };
    let worker = path("/frodex-workspace");
    let nested = path("/frodex-workspace/nested");
    let other = path("/frodex-other");
    let roots = vec![worker.clone(), nested.clone(), other.clone()];
    let live = PermissionProfileSnapshot::active(
        PermissionProfile::workspace_write(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    for named in [false, true] {
        let concrete = live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots);
        let retained = if named {
            PermissionProfileSnapshot::active(
                concrete,
                codex_protocol::models::ActivePermissionProfile::new(":workspace"),
            )
        } else {
            PermissionProfileSnapshot::legacy(concrete)
        };
        let narrowed = restricted_workspace_worker_profile(
            &live,
            &retained,
            std::slice::from_ref(&worker),
        )
        .expect("matching worker root");
        assert_eq!(
            narrowed.active_permission_profile(),
            retained.active_permission_profile()
        );
        let policy = narrowed.permission_profile().file_system_sandbox_policy();
        let context = FileSystemSandboxPolicyContext {
            cwd: &worker,
            workspace_roots: std::slice::from_ref(&worker),
            user_home_dir: None,
            temporary_directories: None,
        };
        assert!(policy.can_write_path(&path("/frodex-workspace/file"), &context));
        assert!(!policy.can_write_path(&path("/frodex-other/file"), &context));
        for name in [".git", ".agents", ".codex", ".aws"] {
            assert!(!policy.can_write_path(
                &path(&format!("/frodex-workspace/nested/{name}/config")),
                &context,
            ));
        }
        assert!(
            restricted_workspace_worker_profile(&live, &retained, &[path("/different")])
                .is_none(),
            "a worker root absent from the retained grants must remain denied"
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &retained,
                &[path("/frodex-workspace/unrecorded")],
            )
            .is_none(),
            "an unrecorded nested worker root must remain denied"
        );
        let changed = PermissionProfileSnapshot::legacy(PermissionProfile::read_only());
        assert!(
            restricted_workspace_worker_profile(&live, &changed, std::slice::from_ref(&worker))
                .is_none(),
            "a changed concrete policy must not recover the worker"
        );
        let changed_live = PermissionProfileSnapshot::active(
            PermissionProfile::read_only(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        assert!(
            restricted_workspace_worker_profile(
                &changed_live,
                &retained,
                std::slice::from_ref(&worker),
            )
            .is_none(),
            "a profile name must not substitute for the live concrete policy"
        );
        let mut denied = retained.permission_profile().file_system_sandbox_policy();
        denied
            .entries
            .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
                path("/frodex-workspace/secret").into(),
                FileSystemAccessMode::Deny,
            ));
        let denied =
            PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
                &denied,
                codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
            ));
        assert!(
            restricted_workspace_worker_profile(&live, &denied, std::slice::from_ref(&worker))
                .is_none(),
            "an explicit denial must not be dropped"
        );
        let different_network = PermissionProfileSnapshot::legacy(
            PermissionProfile::workspace_write_with(
                &[],
                codex_protocol::permissions::NetworkSandboxPolicy::Enabled,
                false,
                false,
            )
            .materialize_project_roots_with_path_uris(&roots),
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &different_network,
                std::slice::from_ref(&worker),
            )
            .is_none(),
            "different network authority must not recover the worker"
        );
    }
}

#[test]
fn legacy_workspace_template_rebind_preserves_worker_restrictions() {
    use codex_protocol::permissions::FileSystemSandboxPolicyContext;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
        )
    };
    let worker = path("/legacy-worker");
    let nested = path("/legacy-worker/nested");
    let other = path("/legacy-other");
    let context = FileSystemSandboxPolicyContext {
        cwd: &worker,
        workspace_roots: std::slice::from_ref(&worker),
        user_home_dir: None,
        temporary_directories: None,
    };
    for exclude_tmpdir in [false, true] {
        for exclude_slash_tmp in [false, true] {
            let live =
                PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
                    &[],
                    codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
                    exclude_tmpdir,
                    exclude_slash_tmp,
                ));
            for roots in [
                vec![worker.clone()],
                vec![worker.clone(), nested.clone(), other.clone()],
            ] {
                let retained = PermissionProfileSnapshot::legacy(
                    live.permission_profile()
                        .clone()
                        .materialize_project_roots_with_path_uris(&roots),
                );
                let mut config = test_environment_config();
                config.permission_profile = live.clone();
                let selection = TurnEnvironmentSelection {
                    environment_id: "legacy-worker".to_string(),
                    cwd: worker.clone(),
                    workspace_roots: vec![worker.clone()],
                    config: EnvironmentConfigState::Ready(config),
                    selected_capability_roots: Default::default(),
                };
                let original = Arc::new(InitialDefaultSecondary::new(
                    selection.clone(),
                    InitialSecondaryRegistration::Existing(Weak::new()),
                    CancellationToken::new(),
                    None,
                    None,
                ));
                let mut snapshot = TurnEnvironmentSnapshot {
                    environments: Vec::new(),
                    inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
                        original, selection,
                    )],
                };
                snapshot.rebind_inherited_secondary_permission_profile(&live, &retained);
                let [inherited] = snapshot.inherited_default_secondaries.as_slice() else {
                    panic!("matching legacy template must remain eligible");
                };
                let EnvironmentConfigState::Ready(config) = &inherited.selection.config else {
                    panic!("retained selection must stay ready");
                };
                assert_eq!(config.permission_profile, retained);
                if roots.len() == 1 {
                    assert!(inherited.worker_permission_profile.is_none());
                } else {
                    let profile = inherited
                        .worker_permission_profile
                        .as_ref()
                        .expect("narrowed worker profile");
                    assert!(profile.active_permission_profile().is_none());
                    assert!(profile.profile_workspace_roots().is_empty());
                    let policy = profile.permission_profile().file_system_sandbox_policy();
                    assert!(policy.can_write_path(&path("/legacy-worker/file"), &context));
                    assert!(!policy.can_write_path(&path("/legacy-other/file"), &context));
                    for name in [".git", ".agents", ".codex", ".aws"] {
                        assert!(!policy.can_write_path(
                            &path(&format!("/legacy-worker/nested/{name}/config")),
                            &context,
                        ));
                    }
                }
            }
        }
    }
}

#[test]
fn builtin_child_worker_does_not_inherit_legacy_owner_additions() {
    use codex_protocol::models::ActivePermissionProfile;
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path(value).expect("absolute"))
    };
    let worker = path("/worker");
    let local = path("/coordinator");
    let roots = vec![worker.clone(), local];
    let retained = PermissionProfileSnapshot::active(
        PermissionProfile::workspace_write().materialize_project_roots_with_path_uris(&roots),
        ActivePermissionProfile::new(":workspace"),
    );
    let owner = PermissionProfile::workspace_write_with(
        &[AbsolutePathBuf::from_absolute_path("/only-owner").expect("absolute")],
        NetworkSandboxPolicy::Enabled,
        false,
        false,
    );
    let mut policy = owner.file_system_sandbox_policy();
    let restriction =
        FileSystemSandboxEntry::new(path("/worker/protected").into(), FileSystemAccessMode::Read);
    policy.entries.push(restriction.clone());
    let snapshot = |fs: &codex_protocol::permissions::FileSystemSandboxPolicy| {
        PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            fs,
            NetworkSandboxPolicy::Enabled,
        ))
    };
    let live = snapshot(&policy);
    let worker_roots = std::slice::from_ref(&worker);
    let bounded = retained_workspace_worker(&live, &retained, worker_roots).expect("same worker");
    assert_eq!(
        bounded.active_permission_profile(),
        retained.active_permission_profile()
    );
    let profile = bounded.permission_profile();
    assert_eq!(
        profile.network_sandbox_policy(),
        NetworkSandboxPolicy::Restricted
    );
    let fs = profile.file_system_sandbox_policy();
    assert!(fs.entries.contains(&restriction));
    for entry in retained
        .permission_profile()
        .file_system_sandbox_policy()
        .entries
    {
        if entry.access == FileSystemAccessMode::Read {
            assert!(fs.entries.contains(&entry));
        }
    }
    let expected =
        PermissionProfile::workspace_write().materialize_project_roots_with_path_uris(worker_roots);
    let writes = |p: &PermissionProfile| {
        p.file_system_sandbox_policy()
            .entries
            .into_iter()
            .filter(|e| e.access == FileSystemAccessMode::Write)
            .collect::<Vec<_>>()
    };
    assert_eq!(writes(profile), writes(&expected));
    assert!(retained_workspace_worker(&live, &retained, &[path("/other")]).is_none());
    assert!(retained_workspace_worker(&live, &retained, &[]).is_none());
    policy.entries.push(FileSystemSandboxEntry::new(
        path("/worker/private").into(),
        FileSystemAccessMode::Deny,
    ));
    assert!(retained_workspace_worker(&snapshot(&policy), &retained, worker_roots).is_none());
}

#[test]
fn legacy_workspace_template_rebind_rejects_unverified_authority() {
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
        )
    };
    let worker = path("/legacy-worker");
    let roots = vec![worker.clone(), path("/legacy-other")];
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write());
    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots),
    );
    let explicit = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
        &[AbsolutePathBuf::from_absolute_path("/approved-extra").expect("absolute")],
        NetworkSandboxPolicy::Restricted,
        false,
        false,
    ));
    let explicit_retained = PermissionProfileSnapshot::legacy(
        explicit
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots),
    );
    assert!(
        restricted_workspace_worker_profile(
            &explicit,
            &explicit_retained,
            std::slice::from_ref(&worker)
        )
        .is_some()
    );
    assert!(
        restricted_workspace_worker_profile(
            &explicit,
            &retained,
            std::slice::from_ref(&worker)
        )
        .is_none(),
        "a fixed write absent from retained permissions must remain denied"
    );
    assert!(
        restricted_workspace_worker_profile(&live, &retained, &[path("/disjoint-worker")])
            .is_none()
    );
    let different_network = PermissionProfileSnapshot::legacy(
        PermissionProfile::workspace_write_with(
            &[],
            NetworkSandboxPolicy::Enabled,
            false,
            false,
        )
        .materialize_project_roots_with_path_uris(&roots),
    );
    assert!(
        restricted_workspace_worker_profile(
            &live,
            &different_network,
            std::slice::from_ref(&worker)
        )
        .is_none()
    );
    let mut denied = retained.permission_profile().file_system_sandbox_policy();
    denied
        .entries
        .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
            path("/legacy-worker/secret").into(),
            FileSystemAccessMode::Deny,
        ));
    let denied = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_runtime_permissions(&denied, NetworkSandboxPolicy::Restricted),
    );
    assert!(
        restricted_workspace_worker_profile(&live, &denied, std::slice::from_ref(&worker))
            .is_none()
    );
    let named = PermissionProfileSnapshot::active(
        retained.permission_profile().clone(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    assert!(
        restricted_workspace_worker_profile(&live, &named, std::slice::from_ref(&worker))
            .is_none()
    );
    let mut unsupported = live.permission_profile().file_system_sandbox_policy();
    unsupported
        .entries
        .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
            codex_protocol::permissions::FileSystemPath::Special {
                value: codex_protocol::permissions::FileSystemSpecialPath::SlashTmp,
            },
            FileSystemAccessMode::Read,
        ));
    let unsupported =
        PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &unsupported,
            NetworkSandboxPolicy::Restricted,
        ));
    let unsupported_retained = PermissionProfileSnapshot::legacy(
        unsupported
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots),
    );
    assert!(
        restricted_workspace_worker_profile(
            &unsupported,
            &unsupported_retained,
            std::slice::from_ref(&worker)
        )
        .is_none()
    );
}

// The target remains an eligibility record; this does not grant execution.
#[test_case::test_case(&[], false, false; "no_fixed_restricted")]
#[test_case::test_case(&["/tmp"], false, false; "fixed_tmp_restricted")]
#[test_case::test_case(&["/synthetic-mac-home", "/synthetic-mac-temp/T"], false, false; "fixed_absent_roots_restricted")]
#[test_case::test_case(&["/tmp", "/synthetic-mac-home", "/synthetic-mac-temp/T"], true, true; "fixed_roots_network_enabled_20_entries")]
#[tokio::test]
async fn saved_legacy_child_retains_only_identical_fixed_worker_grants(
    fixed: &[&str],
    network_enabled: bool,
    tmp_metadata: bool,
) {
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
        )
    };
    let worker = path("/synthetic-cwd");
    let visualization = path("/synthetic-visualization");
    let network = if network_enabled {
        NetworkSandboxPolicy::Enabled
    } else {
        NetworkSandboxPolicy::Restricted
    };
    let template = PermissionProfile::workspace_write_with(&[], network, false, false);
    let mut policy = template.file_system_sandbox_policy();
    for root in fixed {
        policy.entries.push(FileSystemSandboxEntry::new(
            path(root).into(),
            FileSystemAccessMode::Write,
        ));
    }
    if tmp_metadata {
        for name in [".git", ".agents", ".codex", ".aws"] {
            policy
                .entries
                .push(FileSystemSandboxEntry::skip_missing_path(
                    path(&format!("/tmp/{name}")).into(),
                    FileSystemAccessMode::Read,
                ));
        }
    }
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &policy, network,
    ));
    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&[worker.clone(), visualization.clone()]),
    );
    if tmp_metadata {
        assert_eq!(
            retained
                .permission_profile()
                .file_system_sandbox_policy()
                .entries
                .len(),
            20
        );
    }
    let mut config = test_environment_config();
    config.permission_profile = live.clone();
    let mut rejection = TurnEnvironmentSelection {
        environment_id: "synthetic-target".to_string(),
        cwd: worker.clone(),
        workspace_roots: vec![worker.clone()],
        config: EnvironmentConfigState::StartupUnavailable,
        selected_capability_roots: Default::default(),
    };
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Weak::new()),
        CancellationToken::new(),
        None,
        None,
    ));
    rejection.config = EnvironmentConfigState::Ready(config);
    let snapshot = TurnEnvironmentSnapshot {
        environments: Vec::new(),
        inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
            original, rejection,
        )],
    };
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    assert_eq!(
        snapshot.child_default_secondaries(&manager).len(),
        1,
        "fresh child eligibility"
    );
    let mut saved = snapshot;
    saved.rebind_inherited_secondary_permission_profile(&live, &retained);
    let children = saved.child_default_secondaries(&manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] = children.as_slice() else {
        panic!("matching saved-child worker eligibility was discarded");
    };
    let narrowed = child
        .worker_permission_profile
        .as_ref()
        .expect("narrowed worker policy");
    assert_eq!(
        narrowed.permission_profile().network_sandbox_policy(),
        network
    );
    let narrowed_policy = narrowed.permission_profile().file_system_sandbox_policy();
    let live_worker_policy = live
        .permission_profile()
        .clone()
        .materialize_project_roots_with_path_uris(std::slice::from_ref(&worker))
        .file_system_sandbox_policy();
    let retained_policy = retained.permission_profile().file_system_sandbox_policy();
    for entry in narrowed_policy
        .entries
        .iter()
        .filter(|entry| entry.access == FileSystemAccessMode::Write)
    {
        assert!(live_worker_policy.entries.contains(entry));
        assert!(retained_policy.entries.contains(entry));
    }
    let context = FileSystemSandboxPolicyContext {
        cwd: &worker,
        workspace_roots: std::slice::from_ref(&worker),
        user_home_dir: None,
        temporary_directories: None,
    };
    assert!(narrowed_policy.can_write_path(&path("/synthetic-cwd/file"), &context));
    assert!(!narrowed_policy.can_write_path(&path("/synthetic-visualization/file"), &context));
    assert!(!narrowed_policy.can_write_path(&path("/synthetic-unrelated/file"), &context));
    for root in fixed {
        assert!(narrowed_policy.can_write_path(&path(&format!("{root}/file")), &context));
    }
    for name in [".git", ".agents", ".codex", ".aws"] {
        assert!(
            !narrowed_policy
                .can_write_path(&path(&format!("/synthetic-cwd/{name}/file")), &context)
        );
        if tmp_metadata {
            let expected = FileSystemSandboxEntry::skip_missing_path(
                path(&format!("/tmp/{name}")).into(),
                FileSystemAccessMode::Read,
            );
            assert!(narrowed_policy.entries.contains(&expected));
        }
    }
}

#[test]
fn legacy_fixed_worker_grants_do_not_expand_retained_authority() {
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
        )
    };
    let worker = path("/synthetic-cwd");
    let roots = [worker.clone(), path("/synthetic-visualization")];
    let network = NetworkSandboxPolicy::Enabled;
    let template = PermissionProfile::workspace_write_with(&[], network, false, false);
    let mut fixed = template.file_system_sandbox_policy();
    let extra = FileSystemSandboxEntry::new(
        path("/synthetic-mac-home").into(),
        FileSystemAccessMode::Write,
    );
    fixed.entries.push(extra);
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &fixed, network,
    ));
    let retained_without_extra = PermissionProfileSnapshot::legacy(
        template
            .clone()
            .materialize_project_roots_with_path_uris(&roots),
    );
    assert!(
        restricted_workspace_worker_profile(
            &live,
            &retained_without_extra,
            std::slice::from_ref(&worker),
        )
        .is_none()
    );

    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots),
    );
    let mut removed_metadata = retained.permission_profile().file_system_sandbox_policy();
    let protected = path("/synthetic-cwd/.git");
    let before = removed_metadata.entries.len();
    removed_metadata
        .entries
        .retain(|entry| entry.path != FileSystemPath::from(protected.clone()));
    assert!(removed_metadata.entries.len() < before);
    let removed_metadata = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_runtime_permissions(&removed_metadata, network),
    );
    assert!(
        restricted_workspace_worker_profile(
            &live,
            &removed_metadata,
            std::slice::from_ref(&worker),
        )
        .is_none()
    );
    let mut changed_metadata = retained.permission_profile().file_system_sandbox_policy();
    let original = changed_metadata
        .entries
        .iter_mut()
        .find(|entry| entry.path == FileSystemPath::from(protected.clone()))
        .expect("worker metadata restriction");
    assert!(original.skips_missing_path());
    *original = FileSystemSandboxEntry::new(protected.into(), FileSystemAccessMode::Read);
    let changed_metadata = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_runtime_permissions(&changed_metadata, network),
    );
    assert!(
        restricted_workspace_worker_profile(
            &live,
            &changed_metadata,
            std::slice::from_ref(&worker),
        )
        .is_none()
    );
    let changed_network =
        PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &retained.permission_profile().file_system_sandbox_policy(),
            NetworkSandboxPolicy::Restricted,
        ));
    assert!(
        restricted_workspace_worker_profile(
            &live,
            &changed_network,
            std::slice::from_ref(&worker),
        )
        .is_none()
    );
    assert!(
        restricted_workspace_worker_profile(&live, &retained, &[path("/synthetic-unrelated")],)
            .is_none()
    );
}

#[test]
fn fixed_write_matching_preserves_overlap_and_rejects_changed_entries() {
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
        )
    };
    let worker = path("/synthetic-cwd");
    let roots = [worker.clone(), path("/synthetic-visualization")];
    let network = NetworkSandboxPolicy::Enabled;
    let mut policy = PermissionProfile::workspace_write_with(&[], network, false, false)
        .file_system_sandbox_policy();
    let overlap = FileSystemSandboxEntry::new(
        path("/synthetic-cwd/shared").into(),
        FileSystemAccessMode::Write,
    );
    let protected = FileSystemSandboxEntry::skip_missing_path(
        path("/synthetic-cwd/shared/private").into(),
        FileSystemAccessMode::Read,
    );
    policy.entries.push(overlap.clone());
    policy.entries.push(protected.clone());
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &policy, network,
    ));
    let retained_profile = live
        .permission_profile()
        .clone()
        .materialize_project_roots_with_path_uris(&roots);
    let retained = PermissionProfileSnapshot::legacy(retained_profile.clone());
    let narrowed =
        restricted_workspace_worker_profile(&live, &retained, std::slice::from_ref(&worker))
            .expect("identical fixed write");
    let narrowed_policy = narrowed.permission_profile().file_system_sandbox_policy();
    assert!(narrowed_policy.entries.contains(&overlap));
    assert!(narrowed_policy.entries.contains(&protected));
    let context = FileSystemSandboxPolicyContext {
        cwd: &worker,
        workspace_roots: std::slice::from_ref(&worker),
        user_home_dir: None,
        temporary_directories: None,
    };
    assert!(narrowed_policy.can_write_path(&path("/synthetic-cwd/shared/file"), &context));
    assert!(
        !narrowed_policy.can_write_path(&path("/synthetic-cwd/shared/private/file"), &context)
    );

    for replacement in [
        None,
        Some(FileSystemSandboxEntry::new(
            path("/synthetic-cwd/changed").into(),
            FileSystemAccessMode::Write,
        )),
        Some(FileSystemSandboxEntry::skip_missing_path(
            path("/synthetic-cwd/shared").into(),
            FileSystemAccessMode::Write,
        )),
    ] {
        let mut changed = retained_profile.file_system_sandbox_policy();
        changed.entries.retain(|entry| entry != &overlap);
        if let Some(replacement) = replacement {
            changed.entries.push(replacement);
        }
        let changed = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&changed, network),
        );
        assert!(restricted_workspace_worker_profile(
            &live, &changed, std::slice::from_ref(&worker),
        ).is_none());
    }

    let no_extra = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
        &[],
        network,
        false,
        false,
    ));
    let mut retained_only = no_extra
        .permission_profile()
        .clone()
        .materialize_project_roots_with_path_uris(&roots)
        .file_system_sandbox_policy();
    let unapproved = FileSystemSandboxEntry::new(
        path("/synthetic-retained-only").into(),
        FileSystemAccessMode::Write,
    );
    retained_only.entries.push(unapproved.clone());
    let retained_only = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_runtime_permissions(&retained_only, network),
    );
    let narrowed = restricted_workspace_worker_profile(
        &no_extra,
        &retained_only,
        std::slice::from_ref(&worker),
    )
    .expect("without adopting the retained-only grant");
    let narrowed = narrowed.permission_profile().file_system_sandbox_policy();
    assert!(!narrowed.entries.contains(&unapproved));
    assert!(!narrowed.can_write_path(&path("/synthetic-retained-only/file"), &context));
}

#[cfg(unix)]
#[test]
fn fixed_write_matching_does_not_treat_symlink_alias_as_the_same_entry() {
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let temp = tempfile::tempdir().expect("synthetic directory");
    let real = temp.path().join("real");
    let alias = temp.path().join("alias");
    std::fs::create_dir(&real).expect("real directory");
    std::os::unix::fs::symlink(&real, &alias).expect("symlink alias");
    let real = PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path(real).unwrap());
    let alias = PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path(alias).unwrap());
    assert_ne!(real, alias);
    let worker =
        PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path("/synthetic-cwd").unwrap());
    let roots = [worker.clone()];
    let network = NetworkSandboxPolicy::Restricted;
    let mut policy = PermissionProfile::workspace_write_with(&[], network, false, false)
        .file_system_sandbox_policy();
    let real_write = FileSystemSandboxEntry::new(real.into(), FileSystemAccessMode::Write);
    policy.entries.push(real_write.clone());
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &policy, network,
    ));
    let mut retained = live
        .permission_profile()
        .clone()
        .materialize_project_roots_with_path_uris(&roots)
        .file_system_sandbox_policy();
    retained.entries.retain(|entry| entry != &real_write);
    retained.entries.push(FileSystemSandboxEntry::new(
        alias.into(),
        FileSystemAccessMode::Write,
    ));
    let retained = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_runtime_permissions(&retained, network),
    );
    assert!(restricted_workspace_worker_profile(&live, &retained, &roots).is_none());
}

#[test]
fn legacy_workspace_rebind_preserves_extra_literal_read_restrictions() {
    use codex_protocol::permissions::FileSystemSandboxEntry;
    use codex_protocol::permissions::FileSystemSandboxPolicyContext;
    use codex_protocol::permissions::NetworkSandboxPolicy;

    let path = |value: &str| {
        PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
        )
    };
    let worker = path("/legacy-worker");
    let nested = path("/legacy-worker/nested");
    let outside = path("/legacy-other");
    let reads = [
        FileSystemSandboxEntry::new(
            path("/legacy-worker/private").into(),
            FileSystemAccessMode::Read,
        ),
        FileSystemSandboxEntry::skip_missing_path(
            path("/legacy-worker/private/inner").into(),
            FileSystemAccessMode::Read,
        ),
        FileSystemSandboxEntry::skip_missing_path(
            path("/legacy-worker/nested/missing").into(),
            FileSystemAccessMode::Read,
        ),
        FileSystemSandboxEntry::skip_missing_path(
            path("/legacy-other/missing").into(),
            FileSystemAccessMode::Read,
        ),
    ];
    let mut policy = PermissionProfile::workspace_write().file_system_sandbox_policy();
    policy.entries.extend(reads.iter().cloned());
    policy.entries.push(reads[0].clone());
    let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
        &policy,
        NetworkSandboxPolicy::Restricted,
    ));
    let context = FileSystemSandboxPolicyContext {
        cwd: &worker,
        workspace_roots: std::slice::from_ref(&worker),
        user_home_dir: None,
        temporary_directories: None,
    };
    for roots in [
        vec![worker.clone()],
        vec![worker.clone(), nested.clone(), outside.clone()],
    ] {
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        let restricted = restricted_workspace_worker_profile(
            &live,
            &retained,
            std::slice::from_ref(&worker),
        )
        .expect("extra read restrictions do not add worker authority");
        assert!(restricted.active_permission_profile().is_none());
        let worker_policy = restricted.permission_profile().file_system_sandbox_policy();
        for entry in &reads {
            assert!(
                worker_policy.entries.contains(entry),
                "lost read restriction"
            );
        }
        assert_eq!(
            worker_policy
                .entries
                .iter()
                .filter(|entry| *entry == &reads[0])
                .count(),
            2,
            "duplicate live read entries must remain present"
        );
        assert!(worker_policy.can_write_path(&path("/legacy-worker/file"), &context));
        assert!(!worker_policy.can_write_path(&path("/legacy-worker/private/file"), &context));
        assert!(
            !worker_policy.can_write_path(&path("/legacy-worker/private/inner/file"), &context)
        );
        assert!(
            !worker_policy
                .can_write_path(&path("/legacy-worker/nested/missing/file"), &context)
        );
        assert!(!worker_policy.can_write_path(&path("/legacy-other/file"), &context));
    }
    let named_live = PermissionProfileSnapshot::active(
        live.permission_profile().clone(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    let named_retained = PermissionProfileSnapshot::active(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&[worker.clone(), nested, outside]),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    assert!(
        restricted_workspace_worker_profile(
            &named_live,
            &named_retained,
            std::slice::from_ref(&worker)
        )
        .is_none()
    );
}

#[test]
fn legacy_cwd_metadata_restriction_can_be_rebound_without_expansion() {
    use codex_protocol::protocol::SandboxPolicy;

    let root = tempfile::tempdir().expect("workspace");
    let cwd = root.path().join("task");
    std::fs::create_dir(&cwd).expect("task directory");
    let cwd = AbsolutePathBuf::from_absolute_path(cwd).expect("absolute cwd");
    let parent = PathUri::from_abs_path(
        &AbsolutePathBuf::from_absolute_path(root.path()).expect("absolute parent"),
    );
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let live = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_legacy_sandbox_policy_for_cwd(
            &SandboxPolicy::new_workspace_write_policy(),
            cwd.as_path(),
        ),
    );
    assert_ne!(
        *live.permission_profile(),
        PermissionProfile::workspace_write()
    );
    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&[parent.clone(), cwd_uri.clone()]),
    );
    let restricted = restricted_workspace_worker_profile(&live, &retained, &[parent])
        .expect("cwd metadata protection must remain eligible");
    let policy = restricted.permission_profile().file_system_sandbox_policy();
    let entry = codex_protocol::permissions::FileSystemSandboxEntry::skip_missing_path(
        cwd_uri.join(".codex").expect("metadata path").into(),
        FileSystemAccessMode::Read,
    );
    assert!(policy.entries.contains(&entry));
}

#[tokio::test]
async fn verified_default_secondary_cannot_be_reused_after_owner_configuration() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let manager = Arc::new(
        EnvironmentManager::create_for_tests_with_local(
            Some(format!("ws://{}", listener.local_addr().expect("address"))),
            test_runtime_paths(),
        )
        .await,
    );
    let server = tokio::spawn(serve_environment_info(listener));
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let default_secondary = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        ..local.clone()
    };
    let mut selections = [local.clone(), default_secondary.clone()];
    let environments = ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );
    environments.update_configured_selections(&selections);
    environments.update_selections(&selections);
    let started = timeout(Duration::from_secs(5), environments.snapshot())
        .await
        .expect("executor starts");
    let _socket = server.await.expect("keep the verified transport connected");
    let mut verified = started
        .turn_environments()
        .find(|environment| environment.environment().is_remote())
        .expect("ready remote")
        .clone();
    let registration = Arc::clone(verified.environment());
    verified.attachment = verified.attachment.bind_environment(Arc::new(
        registration.connected_view().expect("bound transport"),
    ));
    verified.verified_project_instructions = Some(Arc::new(LoadedAgentsMd::default()));
    let owner_selection = verified.selection.clone();
    let mut admissions = environments
        .begin_default_secondary_admissions(
            &selections,
            &[DefaultSecondaryEnvironment::Ready(default_secondary)],
        )
        .expect("default secondary admission");
    let grant = Arc::new(OnDemandGrant {
        revoked: CancellationToken::new(),
        requires_empty_mcp: false,
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("pending grant");
    admissions.secondaries[0].on_demand_grant = Some(grant);
    admissions.secondaries[0].verified = Some(verified);
    environments
        .state
        .lock()
        .expect("environment state")
        .default_secondary_admissions = Some(admissions);
    assert_eq!(
        environments.snapshot_now().to_selections(),
        vec![local.clone()]
    );
    assert_eq!(
        environments.snapshot_for_on_demand(&guard).to_selections(),
        selections
    );
    assert!(guard.commit(&CancellationToken::new()));
    assert_eq!(environments.snapshot_now().to_selections(), selections);
    assert!(
        environments
            .inherited_snapshot_now()
            .turn_environments()
            .any(|environment| environment.environment().is_remote())
    );

    // Keep the normalized Ready config and registration identical while changing its owner.
    selections[1] = owner_selection.clone();
    environments.update_configured_selections(&selections);
    environments.update_selections(&selections);
    {
        let state = environments.state.lock().expect("environment state");
        let secondary = &state.environments[1];
        assert_eq!(secondary.selection, owner_selection);
        assert_eq!(secondary.config_origin, EnvironmentConfigOrigin::Owner);
        assert!(Arc::ptr_eq(
            &secondary.attachment.environment,
            &registration
        ));
    }
    assert_eq!(
        environments.snapshot_now().to_selections(),
        vec![local.clone()]
    );
    let denied = TurnEnvironmentSelection {
        config: EnvironmentConfigState::StartupUnavailable,
        ..owner_selection
    };
    for snapshot in [
        environments.snapshot_now(),
        environments.inherited_snapshot_now(),
    ] {
        assert_eq!(snapshot.all_selections(), [local.clone(), denied.clone()]);
    }

    environments.activate_selections(&selections);
    assert!(
        environments
            .begin_default_secondary_admissions(&selections, &[])
            .is_none()
    );
    assert_eq!(environments.snapshot().await.to_selections(), selections);
}

#[tokio::test]
async fn appending_a_local_root_rechecks_workers_but_never_revives_a_revoked_attempt() {
    check_appended_root(false).await;
}

#[tokio::test]
async fn signing_out_during_a_local_root_change_refuses_worker_retry() {
    check_appended_root(true).await;
}

async fn check_appended_root(sign_out: bool) {
    use crate::session::SessionSettingsUpdate;
    use crate::session::tests::install_initial_secondary_for_test;
    use crate::session::tests::make_session_and_context;
    use codex_protocol::protocol::TurnEnvironmentSelections;

    let (session, turn) = make_session_and_context().await;
    let environments = &session.services.turn_environments;
    let mut local = session.configured_environment_selections().await.remove(0);
    let root = local.cwd.clone();
    local.workspace_roots = vec![root.clone()];
    let rejection = TurnEnvironmentSelection {
        environment_id: "root-test-worker".to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let manager = &environments.environment_manager;
    manager
        .upsert_environment(
            rejection.environment_id.clone(),
            "ws://127.0.0.1:1".into(),
            None,
        )
        .expect("register worker");
    let remote = manager
        .get_environment(&rejection.environment_id)
        .expect("registered");
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Arc::downgrade(&remote)),
        CancellationToken::new(),
        None,
        None,
    ));
    let defaults = vec![DefaultSecondaryEnvironment::InitiallyUnavailable(
        Arc::clone(&original),
    )];
    let initial = vec![local.clone(), rejection.clone()];
    let cwd = root.to_abs_path().expect("native cwd");
    install_initial_secondary_for_test(
        &session,
        initial.clone(),
        defaults.clone(),
        vec![cwd.clone()],
    )
    .await;
    environments.snapshot().await;
    let home = tempfile::tempdir().expect("temporary credentials directory");
    let auth = codex_login::AuthManager::from_auth_for_testing_with_home(
        codex_login::CodexAuth::from_api_key("synthetic"),
        home.path().to_path_buf(),
    );
    let captured = environments
        .begin_default_secondary_admissions_for_owner(auth.auth_owner(), &initial, &defaults)
        .expect("initial admission");
    let first = captured.secondaries[0]
        .initial_recovery
        .as_ref()
        .expect("initial verification");
    let update = |append: bool| {
        let mut primary = local.clone();
        if append {
            primary
                .workspace_roots
                .push(root.join("additional").expect("nested root"));
        }
        SessionSettingsUpdate {
            environments: Some(TurnEnvironmentSelections::new(
                cwd.clone(),
                vec![primary, rejection.clone()],
            )),
            preserve_secondary_workspaces: true,
            ..Default::default()
        }
    };
    session
        .update_settings(update(true))
        .await
        .expect("append root");
    assert!(!first.authority.is_cancelled());
    assert!(first.revoked.is_cancelled());
    {
        let state = environments
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let after = state
            .default_secondary_admissions
            .as_ref()
            .expect("retained roster");
        assert!(!Arc::ptr_eq(&after.turn, &captured.turn));
        assert_eq!(after.turn, captured.turn);
        let worker = &after.secondaries[0];
        assert!(worker.matches_initial_rejection(&state));
        assert!(worker.verified.is_none());
        assert!(worker.on_demand_grant.is_none());
    }
    if sign_out {
        // An empty test home does not exclude credentials supplied by the host.
        auth.restrict_auth_modes(Vec::new()).expect("disable sign-in");
        auth.reload().await;
        assert!(!captured.turn.is_current());
        assert!(matches!(
            environments
                .verify_requested_default_secondary(
                    &turn.config,
                    &rejection,
                    "original-turn",
                    &CancellationToken::new(),
                )
                .await,
            Err(OnDemandFailure::Ineligible("The account changed."))
        ));
        return;
    }
    session
        .update_settings(update(false))
        .await
        .expect("remove root");
    session
        .update_settings(update(true))
        .await
        .expect("append again");
    let state = environments
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let after = state
        .default_secondary_admissions
        .as_ref()
        .expect("retained roster");
    assert!(!after.secondaries[0].matches_initial_rejection(&state));
}

#[tokio::test]
async fn workspace_root_settings_revoke_captured_worker_profiles() {
    use crate::session::SessionSettingsUpdate;
    use crate::session::tests::install_initial_secondary_for_test;
    use crate::session::tests::make_session_and_context;
    use codex_protocol::protocol::TurnEnvironmentSelections;

    for change_primary in [false, true] {
        for bound_profile in [false, true] {
            let (session, _) = make_session_and_context().await;
            let environments = &session.services.turn_environments;
            let mut local = session.configured_environment_selections().await.remove(0);
            let root = local.cwd.clone();
            let roots = vec![
                root.clone(),
                root.join("nested").expect("nested root"),
                root.join("other").expect("other root"),
            ];
            local.workspace_roots = roots.clone();
            let rejection = TurnEnvironmentSelection {
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                workspace_roots: vec![root.clone()],
                config: EnvironmentConfigState::StartupUnavailable,
                ..local.clone()
            };
            let selections = vec![local.clone(), rejection.clone()];
            let remote = Arc::new(
                Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
                    .expect("unattached test registration"),
            );
            let policy = CancellationToken::new();
            let mut original = InitialDefaultSecondary::new(
                rejection.clone(),
                InitialSecondaryRegistration::Existing(Arc::downgrade(&remote)),
                policy.child_token(),
                None,
                None,
            );
            original.eviction_authority = Some(policy);
            if bound_profile {
                original.worker_permission_profile = Some(PermissionProfileSnapshot::legacy(
                    PermissionProfile::read_only(),
                ));
            }
            let original = Arc::new(original);
            let defaults = vec![DefaultSecondaryEnvironment::InitiallyUnavailable(
                Arc::clone(&original),
            )];
            let absolute_roots = roots
                .iter()
                .map(|root| root.to_abs_path().expect("native root"))
                .collect::<Vec<_>>();
            install_initial_secondary_for_test(
                &session,
                selections.clone(),
                defaults.clone(),
                absolute_roots.clone(),
            )
            .await;
            environments.snapshot().await;
            environments
                .begin_default_secondary_admissions(&selections, &defaults)
                .expect("initial admission");
            let captured = environments.snapshot_now();
            let captured_eviction = environments.snapshot_for_eviction(&defaults);
            let children =
                captured.child_default_secondaries(&environments.environment_manager);
            let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
                children.as_slice()
            else {
                panic!("initial child must retain the worker");
            };
            assert_eq!(child.worker_permission_profile.is_some(), bound_profile);

            session
                .update_settings(SessionSettingsUpdate {
                    runtime_workspace_roots: Some(absolute_roots.clone()),
                    ..Default::default()
                })
                .await
                .expect("unchanged roots");
            assert!(!child.revoked.is_cancelled());
            assert!(!original.revoked.is_cancelled());
            assert_eq!(
                captured
                    .child_default_secondaries(&environments.environment_manager)
                    .len(),
                1,
                "unchanged three roots retain later child eligibility"
            );

            let update = if change_primary {
                let mut changed = local.clone();
                changed.workspace_roots.pop();
                SessionSettingsUpdate {
                    environments: Some(TurnEnvironmentSelections::new(
                        root.to_abs_path().expect("native cwd"),
                        vec![changed, rejection.clone()],
                    )),
                    retain_default_secondaries: true,
                    ..Default::default()
                }
            } else {
                SessionSettingsUpdate {
                    runtime_workspace_roots: Some(absolute_roots[..2].to_vec()),
                    ..Default::default()
                }
            };
            session
                .update_settings(update)
                .await
                .expect("changed roots");
            assert!(
                child.revoked.is_cancelled(),
                "the existing child must lose authority"
            );
            assert!(
                captured
                    .child_default_secondaries(&environments.environment_manager)
                    .is_empty(),
                "a snapshot captured before the root change cannot create a later child"
            );
            assert_eq!(original.revoked.is_cancelled(), bound_profile);
            if bound_profile {
                assert!(
                    captured_eviction
                        .child_default_secondaries(&environments.environment_manager)
                        .is_empty(),
                    "an evicted owner cannot restore its old worker profile"
                );
                assert!(
                    environments
                        .begin_default_secondary_admissions(&selections, &defaults)
                        .is_none(),
                    "a later turn cannot verify the old worker profile"
                );
            }
        }
    }
}

#[tokio::test]
async fn initially_unavailable_default_keeps_its_child_denial_and_revokes_active_reselection() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let remote = Arc::new(
        Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
            .expect("unattached test registration"),
    );
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let environments =
        resolve_turn_environments(manager, &[local.clone(), rejection.clone()]).await;
    environments.update_configured_selections(&[local.clone(), rejection.clone()]);
    let root = local.cwd.clone();
    let live = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_legacy_sandbox_policy_for_cwd(
            &codex_protocol::protocol::SandboxPolicy::new_workspace_write_policy(),
            root.to_abs_path().expect("native cwd").as_path(),
        ),
    );
    let retained_profile = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&[
                root.clone(),
                root.join("nested").expect("nested root"),
            ]),
    );
    let worker_profile = restricted_workspace_worker_profile(
        &live,
        &retained_profile,
        std::slice::from_ref(&root),
    )
    .expect("derived worker profile");
    let mut original = InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::Existing(Arc::downgrade(&remote)),
        CancellationToken::new(),
        None,
        None,
    );
    original.worker_permission_profile = Some(worker_profile.clone());
    let original = Arc::new(original);
    let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
        Arc::clone(&original),
    )];
    let admissions = environments
        .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
        .expect("exact startup rejection");
    let admission = &admissions.secondaries[0];
    let attempt = admission
        .initial_recovery
        .as_ref()
        .expect("initial attempt");
    let inherited_snapshot = environments.snapshot_now();
    let inherited_defaults =
        inherited_snapshot.child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
        inherited_defaults.as_slice()
    else {
        panic!("child must inherit verification eligibility");
    };
    assert!(!Arc::ptr_eq(child, &original));
    assert_eq!(
        child.worker_permission_profile.as_ref(),
        Some(&worker_profile)
    );
    assert_eq!(
        child.inherited_config.as_ref(),
        match &admission.selection.config {
            EnvironmentConfigState::Ready(config) => Some(config),
            _ => None,
        }
    );
    child.revoke();
    assert!(
        !original.revoked.is_cancelled(),
        "a child cannot revoke its parent"
    );
    let inherited_defaults =
        inherited_snapshot.child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
        inherited_defaults.as_slice()
    else {
        panic!("new child must inherit verification eligibility");
    };
    let child_environments = resolve_turn_environments(
        Arc::clone(&environments.environment_manager),
        &[local.clone(), rejection.clone()],
    )
    .await;
    child_environments.update_configured_selections(&[local.clone(), rejection.clone()]);
    let child_defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
        Arc::clone(child),
    )];
    child_environments
        .begin_default_secondary_admissions(
            &[local.clone(), rejection.clone()],
            &child_defaults,
        )
        .expect("child admission");
    let grandchild_defaults = child_environments
        .snapshot_now()
        .child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(grandchild)] =
        grandchild_defaults.as_slice()
    else {
        panic!("grandchild must inherit eligibility");
    };
    assert_eq!(
        grandchild.worker_permission_profile.as_ref(),
        Some(&worker_profile)
    );
    child_environments.update_selections(&[local.clone()]);
    let evicted = child_environments.snapshot_for_eviction(&child_defaults);
    assert_eq!(evicted.all_selections(), [local.clone(), rejection.clone()]);
    assert!(
        evicted
            .turn_environments()
            .all(|environment| !environment.environment().is_remote())
    );
    child.shutdown();
    assert!(
        child.revoked.is_cancelled(),
        "shutdown must stop the old verifier"
    );
    assert!(
        !grandchild.revoked.is_cancelled(),
        "eviction must not revoke descendants"
    );
    let retained = evicted.child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(retained)] = retained.as_slice()
    else {
        panic!("eviction must retain eligibility after the turn grant ends");
    };
    assert_eq!(
        retained.worker_permission_profile.as_ref(),
        Some(&worker_profile)
    );
    assert!(
        !retained.revoked.is_cancelled(),
        "the resumed verifier must have fresh authority"
    );
    retained.revoke_inherited_authority();
    assert!(
        grandchild.revoked.is_cancelled(),
        "a resumed owner's settings change must revoke existing descendants"
    );
    let changed_defaults =
        inherited_snapshot.child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(changed)] =
        changed_defaults.as_slice()
    else {
        panic!("second child must inherit eligibility");
    };
    let pending = child_environments.snapshot_for_eviction(&changed_defaults);
    changed.revoke();
    assert!(
        pending
            .child_default_secondaries(&environments.environment_manager)
            .is_empty(),
        "an owner decision after capture must revoke pending eviction authority"
    );
    let abandoned_defaults =
        inherited_snapshot.child_default_secondaries(&environments.environment_manager);
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(abandoned)] =
        abandoned_defaults.as_slice()
    else {
        panic!("third child must inherit eligibility");
    };
    let abandoned_snapshot = child_environments.snapshot_for_eviction(&abandoned_defaults);
    abandoned.shutdown();
    drop(abandoned_snapshot);
    assert!(
        abandoned
            .eviction_authority
            .as_ref()
            .unwrap()
            .is_cancelled(),
        "a stopped session's abandoned eviction must revoke its policy authority"
    );
    original.revoke_inherited_authority();
    assert!(
        child.revoked.is_cancelled(),
        "a parent settings change revokes children"
    );
    assert!(
        retained.revoked.is_cancelled(),
        "evicted eligibility must follow owner revocation"
    );
    assert!(
        inherited_snapshot
            .child_default_secondaries(&environments.environment_manager)
            .is_empty(),
        "a stale snapshot cannot derive new child authority after revocation"
    );
    assert!(!original.revoked.is_cancelled());
    let mut verified = TurnEnvironment::new(
        admission.selection.clone(),
        EnvironmentConfigOrigin::Thread,
        remote,
        /*shell*/ None,
    );
    verified.initial_recovery = Some(Arc::new(InitialTurnEnvironmentRecovery {
        turn: Arc::new(worker_auth_owner()),
        authority: attempt.authority.clone(),
        rejection: rejection.clone(),
        revoked: attempt.revoked.clone(),
        requires_empty_mcp: false,
        retired_for_retry: AtomicBool::new(false),
        reuse_unrelated_mcp_pending: AtomicBool::new(false),
    }));
    let inherited = TurnEnvironmentSnapshot {
        environments: vec![TurnEnvironmentState::Ready(verified)],
        ..Default::default()
    };
    assert_eq!(
        inherited.inheritable_requests(),
        [rejection.clone().into_request()]
    );
    let mut request = rejection.clone().into_request();
    request.config = EnvironmentConfigState::FromThread;
    let mut requests = vec![request];
    let mut direct = inherited.clone();
    direct.remove_initial_recovery_for_child(&mut requests);
    assert_eq!(direct.all_selections(), [rejection.clone()]);
    assert_eq!(requests, [rejection.clone().into_request()]);
    requests[0].config = admission.selection.config.clone();
    let mut direct = inherited;
    direct.remove_initial_recovery_for_child(&mut requests);
    assert_eq!(requests[0].config, admission.selection.config);

    environments.update_selections(std::slice::from_ref(&local));
    assert!(attempt.revoked.is_cancelled());
    environments.update_selections(&[local.clone(), rejection.clone()]);
    let state = environments.state.lock().expect("state");
    assert!(!admission.matches_initial_rejection(&state));
    drop(state);
    assert_eq!(
        environments.snapshot_now().all_selections(),
        [local, rejection]
    );
}

#[tokio::test]
async fn captured_first_registration_stays_bound_and_cancellation_revokes_attempt() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let capture = manager.capture_first_environment_registration(REMOTE_ENVIRONMENT_ID);
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:1".to_string(),
            None,
        )
        .expect("first registration");
    let first = manager
        .get_environment(REMOTE_ENVIRONMENT_ID)
        .expect("first");
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:2".to_string(),
            None,
        )
        .expect("replacement registration");
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let environments =
        resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
            .await;
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::First(Arc::new(capture)),
        CancellationToken::new(),
        None,
        None,
    ));
    let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(original)];
    let admissions = environments
        .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
        .expect("captured first registration");
    let admission = &admissions.secondaries[0];
    assert!(Arc::ptr_eq(&admission.registration, &first));
    assert!(!environments.is_current_registration(admission));
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    environments.update_selections(std::slice::from_ref(&local));
    assert!(attempt.revoked.is_cancelled());
    assert_eq!(environments.selections(), [local.clone()]);
    let snapshot = environments.snapshot_now();
    assert_eq!(snapshot.to_selections(), [local.clone()]);
    assert_eq!(snapshot.inherited_default_secondary_count(), 0);
    // MCP lookup must still see the denial for the rest of this step.
    assert_eq!(snapshot.all_selections(), [local.clone(), rejection]);
    assert!(
        environments
            .begin_default_secondary_admissions(std::slice::from_ref(&local), &defaults)
            .is_none()
    );
    assert_eq!(environments.snapshot_now().all_selections(), [local]);
}

#[tokio::test]
async fn cold_resume_captures_registration_during_and_after_startup() {
    use crate::thread_manager::SecondaryCapturePause;

    for register_during_startup in [true, false] {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let config = crate::config::test_config().await;
        // Inheritance requires a restricted worker policy at startup and on the parent turn.
        let mut worker_config = test_environment_config();
        worker_config.permission_profile =
            PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
                &[],
                codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
                false,
                false,
            ));
        let root = PathUri::from_abs_path(&config.cwd);
        let selection = |id: &str| TurnEnvironmentSelection {
            environment_id: id.to_string(),
            cwd: root.clone(),
            workspace_roots: vec![root.clone()],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let mut selections = vec![
            selection(LOCAL_ENVIRONMENT_ID),
            selection(REMOTE_ENVIRONMENT_ID),
        ];
        let pause = Arc::new(SecondaryCapturePause::default());
        let startup = StartupEnvironmentDiscovery {
            implicit_selection: false,
            cold_resume: true,
            defer_registry_secondaries: true,
            capture_missing_secondaries: true,
            require_late_worker_admission: true,
            optional_on_resume: Arc::default(),
            default_registrations: HashMap::new(),
            secondary_capture_pause: Some(Arc::clone(&pause)),
        };
        let admission = {
            let admission = ThreadEnvironments::admit_startup_remotes(
                Arc::clone(&manager),
                crate::shell::default_user_shell(),
                ThreadEnvironmentDefaults::new(worker_config.clone(), SandboxType::None),
                &config,
                &mut selections,
                &startup,
            );
            tokio::pin!(admission);
            tokio::select! {
                result = &mut admission => panic!("startup completed before capture barrier: {}", result.is_ok()),
                result = tokio::time::timeout(Duration::from_secs(5), pause.reached.notified()) => {
                    result.expect("startup did not capture the saved worker");
                }
            }
            if register_during_startup {
                manager
                    .upsert_environment(
                        REMOTE_ENVIRONMENT_ID.to_string(),
                        "ws://127.0.0.1:1".to_string(),
                        None,
                    )
                    .unwrap();
            }
            pause.release.notify_one();
            admission.await.unwrap().expect("deferred worker")
        };
        if !register_during_startup {
            manager
                .upsert_environment(
                    REMOTE_ENVIRONMENT_ID.to_string(),
                    "ws://127.0.0.1:1".to_string(),
                    None,
                )
                .unwrap();
        }
        let first = manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap();
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(original)] =
            admission.initially_unavailable.as_slice()
        else {
            panic!("the saved worker did not retain first-registration eligibility");
        };
        assert!(Arc::ptr_eq(&original.registration.get().unwrap(), &first));
        assert!(!original.permits_execution());
        let environments =
            resolve_with_config(Arc::clone(&manager), &selections, worker_config).await;
        environments.update_configured_selections(&selections);
        let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
            Arc::clone(original),
        )];
        let admissions = environments
            .begin_default_secondary_admissions(&selections, &defaults)
            .expect("saved worker eligibility");
        let denied = environments
            .verify_default_secondaries(&config, admissions, environments.snapshot_now())
            .await;
        assert!(
            denied
                .turn_environments()
                .all(|environment| !environment.environment().is_remote())
        );
        assert!(matches!(
            environments
                .verify_requested_default_secondary(
                    &Arc::new(config.clone()),
                    &selections[1],
                    "test-turn",
                    &CancellationToken::new(),
                )
                .await,
            Err(super::OnDemandFailure::Incomplete)
        ));
        environments
            .configured_snapshot_now()
            .starting()
            .find(|starting| starting.selection.environment_id == LOCAL_ENVIRONMENT_ID)
            .expect("configured primary")
            .wait_until_ready()
            .await
            .expect("configured primary ready");
        let inherited = environments.inherited_snapshot_now();
        assert_eq!(inherited.inherited_default_secondary_count(), 1);
        let mut pending = inherited.clone();
        let TurnEnvironmentState::Starting(primary) = &mut pending.environments[0] else {
            panic!("expected the captured primary startup handle");
        };
        use futures::FutureExt;
        primary.resolution = futures::future::pending().boxed().shared();
        assert!(pending.child_default_secondaries(&manager).is_empty());
        let replacement = Arc::new(EnvironmentManager::default_for_tests());
        assert!(inherited.child_default_secondaries(&replacement).is_empty());
        let children = inherited.child_default_secondaries(&manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] = children.as_slice()
        else {
            panic!("child did not retain the saved worker eligibility");
        };
        assert!(!child.permits_execution());
        assert!(Arc::ptr_eq(&child.registration.get().unwrap(), &first));
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:2".to_string(),
                None,
            )
            .unwrap();
        assert!(!Arc::ptr_eq(
            &original.registration.get().unwrap(),
            &manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap()
        ));
        assert_eq!(
            selections[1].config,
            EnvironmentConfigState::StartupUnavailable
        );
    }
}

#[test_case::test_case(false, false, false; "legacy_absent_target_no_owner")]
#[test_case::test_case(false, true, false; "legacy_present_target_no_owner")]
#[test_case::test_case(false, false, true; "legacy_absent_target_with_owner")]
#[test_case::test_case(false, true, true; "legacy_present_target_with_owner")]
#[test_case::test_case(true, false, true; "implicit_absent_target_with_owner")]
#[test_case::test_case(true, true, true; "implicit_present_target_with_owner")]
#[tokio::test]
async fn mixed_cold_resume_tracks_target_registration_at_capture(
    implicit: bool,
    registered_before_capture: bool,
    unavailable_owner: bool,
) {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    if registered_before_capture {
        manager
            .upsert_environment("synthetic-target".into(), "ws://127.0.0.1:1".into(), None)
            .expect("present registration");
    }
    let config = crate::config::test_config().await;
    let root = PathUri::from_abs_path(&config.cwd);
    let visualization = root.join("synthetic-visualization").expect("root");
    let selection = |id: String, state, roots| TurnEnvironmentSelection {
        environment_id: id,
        cwd: root.clone(),
        workspace_roots: roots,
        config: state,
        selected_capability_roots: Default::default(),
    };
    let mut selections = vec![selection(
        LOCAL_ENVIRONMENT_ID.to_string(),
        EnvironmentConfigState::FromThread,
        vec![root.clone(), visualization],
    )];
    selections.push(selection(
        "synthetic-target".into(),
        EnvironmentConfigState::FromThread,
        vec![root.clone()],
    ));
    selections.push(selection(
        "synthetic-owner".into(),
        if unavailable_owner {
            EnvironmentConfigState::StartupUnavailable
        } else {
            EnvironmentConfigState::FromThread
        },
        vec![root.clone()],
    ));
    for index in 0..36 {
        selections.push(selection(
            format!("synthetic-unrelated-{index:02}"),
            EnvironmentConfigState::FromThread,
            vec![root.clone()],
        ));
    }
    let expected = selections.clone();
    let startup = StartupEnvironmentDiscovery::for_saved_fork(implicit, true);
    let admission = ThreadEnvironments::admit_startup_remotes(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        &config,
        &mut selections,
        &startup,
    )
    .await
    .expect("startup")
    .expect("deferred secondaries");
    if !registered_before_capture {
        manager
            .upsert_environment("synthetic-target".into(), "ws://127.0.0.1:1".into(), None)
            .expect("first later registration");
    }
    let target = admission
        .initially_unavailable
        .iter()
        .find_map(|entry| match entry {
            DefaultSecondaryEnvironment::InitiallyUnavailable(original)
                if original.rejection.environment_id == "synthetic-target" =>
            {
                Some(original)
            }
            _ => None,
        })
        .expect("target eligibility");
    assert_eq!(target.permits_execution(), registered_before_capture);
    assert_eq!(
        target.selected_worker_admission.is_some(),
        !registered_before_capture
    );
    assert!(Arc::ptr_eq(
        &target.registration.get().expect("captured registration"),
        &manager
            .get_environment("synthetic-target")
            .expect("current registration"),
    ));
    assert!(
        admission
            .environments
            .turn_environments()
            .all(|environment| !environment.environment().is_remote())
    );
    assert_eq!(selections.len(), 39);
    let environments = ThreadEnvironments::for_test(&manager, &selections, admission.environments);
    assert_eq!(
        environments.configured_snapshot_now().all_selections(),
        selections
    );
    environments.activate_configured(async_channel::unbounded().0);
    environments.activate_selections(&selections);
    assert_eq!(environments.selections(), selections);
    {
        let state = environments.state.lock().expect("active attachments");
        assert_eq!(state.environments.len(), 1);
        assert_eq!(state.startup_rejections.len(), 38);
    }
    for (actual, original) in selections.iter().zip(&expected) {
        assert_eq!(actual.environment_id, original.environment_id);
        assert_eq!(actual.cwd, original.cwd);
        assert_eq!(actual.workspace_roots, original.workspace_roots);
        if actual.environment_id == "synthetic-owner" && unavailable_owner {
            assert_eq!(actual.config, EnvironmentConfigState::StartupUnavailable);
            assert!(
                admission
                    .initially_unavailable
                    .iter()
                    .all(|entry| match entry {
                        DefaultSecondaryEnvironment::InitiallyUnavailable(original) =>
                            original.rejection.environment_id != "synthetic-owner",
                        DefaultSecondaryEnvironment::Ready(_) => true,
                    })
            );
        } else if actual.environment_id != LOCAL_ENVIRONMENT_ID {
            assert_eq!(actual.config, EnvironmentConfigState::StartupUnavailable);
        }
    }
}

#[test_case::test_case(false; "malformed_metadata")]
#[test_case::test_case(true; "metadata_rpc_io_error")]
#[tokio::test]
async fn responsive_target_with_unreadable_agents_cannot_receive_a_grant(metadata_error: bool) {
    let (url, process_starts, server) = if metadata_error {
        codex_exec_server_test_support::counting_executor_with_metadata_error().await
    } else {
        codex_exec_server_test_support::counting_executor().await
    }
    .expect("synthetic executor");
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    manager
        .upsert_environment("synthetic-target".into(), url, None)
        .expect("registration");
    let registration = manager
        .get_environment("synthetic-target")
        .expect("registered target");
    timeout(Duration::from_secs(5), registration.wait_until_ready())
        .await
        .expect("connection timeout")
        .expect("connection");
    let config = Arc::new(crate::config::test_config().await);
    let root = PathUri::from_abs_path(&config.cwd);
    let selection = |id: &str| TurnEnvironmentSelection {
        environment_id: id.to_string(),
        cwd: root.clone(),
        workspace_roots: vec![root.clone()],
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let mut selections = vec![
        selection(LOCAL_ENVIRONMENT_ID),
        selection("synthetic-target"),
    ];
    let startup = StartupEnvironmentDiscovery {
        implicit_selection: false,
        cold_resume: true,
        defer_registry_secondaries: true,
        capture_missing_secondaries: true,
        require_late_worker_admission: true,
        optional_on_resume: Arc::default(),
        default_registrations: HashMap::new(),
        secondary_capture_pause: None,
    };
    let admission = ThreadEnvironments::admit_startup_remotes(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        &config,
        &mut selections,
        &startup,
    )
    .await
    .expect("startup")
    .expect("deferred target");
    let environments = ThreadEnvironments::for_test(&manager, &selections, admission.environments);
    assert_eq!(
        environments.configured_snapshot_now().all_selections(),
        selections
    );
    environments.activate_configured(async_channel::unbounded().0);
    environments.activate_selections(&selections);
    environments
        .begin_default_secondary_admissions(&selections, &admission.initially_unavailable)
        .expect("target eligibility");
    let result = timeout(
        ON_DEMAND_SECONDARY_DISCOVERY_BUDGET + Duration::from_secs(5),
        environments.verify_requested_default_secondary(
            &config,
            &selections[1],
            "test-turn",
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("verification deadline");
    assert!(matches!(
        result,
        Err(super::OnDemandFailure::InstructionIo(_))
    ));
    if metadata_error {
        assert!(matches!(
            result,
            Err(super::OnDemandFailure::InstructionIo(
                std::io::ErrorKind::Other
            ))
        ));
    }
    assert_eq!(process_starts.load(Ordering::SeqCst), 0);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn cold_resume_preserves_existing_registration_admission() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:1".to_string(),
            None,
        )
        .unwrap();
    let config = crate::config::test_config().await;
    let root = PathUri::from_abs_path(&config.cwd);
    let selection = |id: &str| TurnEnvironmentSelection {
        environment_id: id.to_string(),
        cwd: root.clone(),
        workspace_roots: vec![root.clone()],
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let mut selections = vec![
        selection(LOCAL_ENVIRONMENT_ID),
        selection(REMOTE_ENVIRONMENT_ID),
    ];
    let startup = StartupEnvironmentDiscovery {
        implicit_selection: false,
        cold_resume: true,
        defer_registry_secondaries: true,
        capture_missing_secondaries: true,
        require_late_worker_admission: true,
        optional_on_resume: Arc::default(),
        default_registrations: HashMap::new(),
        secondary_capture_pause: None,
    };
    let admission = ThreadEnvironments::admit_startup_remotes(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        &config,
        &mut selections,
        &startup,
    )
    .await
    .unwrap()
    .expect("deferred worker");
    let [DefaultSecondaryEnvironment::InitiallyUnavailable(original)] =
        admission.initially_unavailable.as_slice()
    else {
        panic!("existing registration was not retained");
    };
    assert!(original.permits_execution());
    assert!(Arc::ptr_eq(
        &original.registration.get().unwrap(),
        &manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap()
    ));
}

#[tokio::test]
async fn cold_resume_does_not_capture_an_unavailable_owner_selection() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let config = crate::config::test_config().await;
    let root = PathUri::from_abs_path(&config.cwd);
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: root.clone(),
        workspace_roots: vec![root],
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let remote = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let mut selections = vec![local, remote.clone()];
    let startup = StartupEnvironmentDiscovery {
        implicit_selection: false,
        cold_resume: true,
        defer_registry_secondaries: true,
        capture_missing_secondaries: true,
        require_late_worker_admission: true,
        optional_on_resume: Arc::default(),
        default_registrations: HashMap::new(),
        secondary_capture_pause: None,
    };
    assert!(
        ThreadEnvironments::admit_startup_remotes(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            &config,
            &mut selections,
            &startup,
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(selections[1], remote);
}

#[tokio::test]
async fn restricted_worker_profile_cannot_use_replaced_registration() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let capture = manager.capture_first_environment_registration(REMOTE_ENVIRONMENT_ID);
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:1".to_string(),
            None,
        )
        .expect("first registration");
    let first = manager
        .get_environment(REMOTE_ENVIRONMENT_ID)
        .expect("first");
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:2".to_string(),
            None,
        )
        .expect("replacement registration");
    let root = PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd"));
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: root.clone(),
        workspace_roots: vec![root.clone()],
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let live = PermissionProfileSnapshot::legacy(
        PermissionProfile::from_legacy_sandbox_policy_for_cwd(
            &codex_protocol::protocol::SandboxPolicy::new_workspace_write_policy(),
            root.to_abs_path().expect("native cwd").as_path(),
        ),
    );
    let retained = PermissionProfileSnapshot::legacy(
        live.permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&[
                root.clone(),
                root.join("nested").expect("nested root"),
            ]),
    );
    let profile = restricted_workspace_worker_profile(&live, &retained, &[root])
        .expect("derived worker profile");
    let mut original = InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::First(Arc::new(capture)),
        CancellationToken::new(),
        Some(BackgroundSecondaryVerification {
            limit: Arc::new(Semaphore::new(1)),
            manager: Arc::downgrade(&manager),
            pending: Mutex::new(None),
        }),
        None,
    );
    original.worker_permission_profile = Some(profile);
    let original = Arc::new(original);
    let environments =
        resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
            .await;
    let admissions = environments
        .begin_default_secondary_admissions(
            &[local.clone(), rejection.clone()],
            &[DefaultSecondaryEnvironment::InitiallyUnavailable(
                Arc::clone(&original),
            )],
        )
        .expect("captured first registration");
    let admission = &admissions.secondaries[0];
    assert!(Arc::ptr_eq(&admission.registration, &first));
    assert!(!environments.is_current_registration(admission));
    let home = tempfile::tempdir().expect("codex home");
    let config = Arc::new(
        crate::config::ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .build()
            .await
            .expect("config"),
    );
    assert!(
        matches!(
            environments
                .verify_requested_default_secondary(
                    &config,
                    &rejection,
                    "test-turn",
                    &CancellationToken::new(),
                )
                .await,
            Err(super::OnDemandFailure::RegistrationChanged)
        ),
        "a replacement registration must not receive the derived profile"
    );
    assert!(
        original
            .background
            .as_ref()
            .expect("background verifier")
            .pending
            .lock()
            .unwrap()
            .is_none(),
        "the verifier must not start for the replacement"
    );
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    environments.update_selections(&[local]);
    assert!(attempt.revoked.is_cancelled());
}

#[tokio::test]
async fn captured_non_remote_registration_cannot_be_admitted_as_a_secondary() {
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    // Use the real local registration as a synthetic wrong-kind capture.
    let capture = manager.capture_first_environment_registration(LOCAL_ENVIRONMENT_ID);
    let local = TurnEnvironmentSelection {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
        selected_capability_roots: Default::default(),
    };
    let rejection = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::StartupUnavailable,
        ..local.clone()
    };
    let environments =
        resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
            .await;
    let original = Arc::new(InitialDefaultSecondary::new(
        rejection.clone(),
        InitialSecondaryRegistration::First(Arc::new(capture)),
        CancellationToken::new(),
        None,
        None,
    ));
    let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(original)];
    assert!(
        environments
            .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
            .is_none()
    );
    assert_eq!(
        environments.snapshot_now().all_selections(),
        [local, rejection]
    );
}

#[tokio::test]
async fn default_thread_environment_requests_use_manager_default_id() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let manager = EnvironmentManager::create_for_tests(
        Some("ws://127.0.0.1:8765".to_string()),
        Some(test_runtime_paths()),
    )
    .await;

    assert_eq!(
        default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
        vec![TurnEnvironmentRequest {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: cwd_uri.clone(),
            workspace_roots: vec![cwd_uri],
            config: EnvironmentConfigState::FromThread,
        }]
    );
}

#[tokio::test]
async fn toml_default_thread_environment_requests_include_local_and_remote() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        temp_dir.path().join("environments.toml"),
        r#"
[[environments]]
id = "remote"
url = "ws://127.0.0.1:8765"
"#,
    )
    .expect("write environments.toml");
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let manager = EnvironmentManager::from_codex_home(
        temp_dir.path(),
        Some(test_runtime_paths()),
        HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault),
    )
    .await
    .expect("environment manager");

    assert_eq!(
        default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
        vec![
            TurnEnvironmentRequest {
                environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                cwd: cwd_uri.clone(),
                workspace_roots: vec![cwd_uri.clone()],
                config: EnvironmentConfigState::FromThread,
            },
            TurnEnvironmentRequest {
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                cwd: cwd_uri.clone(),
                workspace_roots: vec![cwd_uri],
                config: EnvironmentConfigState::FromThread,
            },
        ]
    );
}

#[tokio::test]
async fn default_thread_environment_requests_empty_when_default_disabled() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let manager = environment_manager_without_environments();

    assert_eq!(
        default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
        Vec::<TurnEnvironmentRequest>::new()
    );
}

#[tokio::test]
async fn local_environment_uses_configured_shell_and_login_policy() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let local_shell = Shell {
        shell_type: crate::shell::ShellType::Zsh,
        shell_path: std::path::PathBuf::from("/configured/zsh"),
    };
    let expected_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: false,
        workspace_roots: Vec::new(),
        windows_sandbox_level: WindowsSandboxLevel::Disabled,
        windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
        use_legacy_landlock: false,
        permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
            PermissionProfile::read_only(),
            ActivePermissionProfile::read_only(),
            vec![cwd.join("profile-root").into()],
        ),
        shell_environment_policy: Default::default(),
        exec_policy: None,
        plugins: Default::default(),
        mcp_policy: None,
        network_policy: None,
        selected_capability_roots: Vec::new(),
    };
    let turn_environments = ThreadEnvironments::new(
        Arc::new(EnvironmentManager::default_for_tests()),
        local_shell.clone(),
        ThreadEnvironmentDefaults::new(
            expected_config.clone(),
            expected_config.windows_sandbox_type,
        ),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );
    turn_environments.update_selections(&[TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    }]);

    let snapshot = turn_environments.snapshot().await;
    let environment = snapshot
        .resolve_env(/*target*/ None)
        .expect("local environment");
    let expected_user_home_dir = PathUri::from_host_native_path("~").ok();
    let expected_temporary_directories = EnvironmentInfo::local_temporary_directories();

    assert_eq!(environment.shell.as_ref(), Some(&local_shell));
    assert_eq!(environment.config(), &expected_config);
    assert_eq!(
        environment
            .sandbox_context(/*additional_permissions*/ None)
            .policy_context(),
        FileSystemSandboxPolicyContext {
            cwd: environment.cwd(),
            workspace_roots: &[],
            user_home_dir: expected_user_home_dir.as_ref(),
            temporary_directories: Some(expected_temporary_directories.as_slice()),
        }
    );
}

#[tokio::test]
async fn resolve_environment_selections_keeps_first_duplicate_id() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let first = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: cwd_uri.clone(),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };

    let resolved = resolve_turn_environments(
        manager,
        &[
            first.clone(),
            TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                cwd: cwd_uri.join("other").expect("other cwd URI"),
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::FromThread,
            },
        ],
    )
    .await;

    assert_eq!(resolved.snapshot().await.to_selections(), vec![first]);
}

#[tokio::test]
async fn resolved_environment_selections_use_sole_selection_as_default() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let selected_cwd = cwd.join("selected");
    let selected_cwd_uri = PathUri::from_abs_path(&selected_cwd);
    let manager = Arc::new(EnvironmentManager::default_for_tests());

    let resolved = resolve_turn_environments(
        Arc::clone(&manager),
        &[TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: "local".to_string(),
            cwd: selected_cwd_uri,
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        }],
    )
    .await;

    let resolved = resolved.snapshot().await;
    assert_eq!(
        resolved
            .resolve_env(/*target*/ None)
            .expect("default environment")
            .selection
            .environment_id,
        "local"
    );
    assert_eq!(
        resolved
            .resolve_env(/*target*/ None)
            .expect("default environment")
            .shell,
        Some(
            Shell::from_environment_shell_info(
                manager
                    .get_environment("local")
                    .expect("local environment")
                    .info()
                    .await
                    .expect("local environment info")
                    .shell
            )
            .expect("resolved shell")
        )
    );
}

#[tokio::test]
async fn registry_primary_failure_is_distinct_from_pending_owner_configuration() {
    let local = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::Ready(test_environment_config()),
    };
    let remote = TurnEnvironmentSelection {
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        config: EnvironmentConfigState::FromThread,
        ..local.clone()
    };
    let mut snapshot = TurnEnvironmentSnapshot {
        environments: vec![
            TurnEnvironmentState::Failed {
                selection: remote.clone(),
                required_skills: Vec::new(),
                error: "connection failed".to_string(),
            },
            TurnEnvironmentState::Ready(TurnEnvironment::new(
                local,
                EnvironmentConfigOrigin::Thread,
                Arc::new(Environment::default_for_tests()),
                /*shell*/ None,
            )),
        ],
        ..Default::default()
    };

    assert!(snapshot.primary().is_none());
    assert!(snapshot.local().is_some());
    let error = snapshot
        .ensure_registry_primary_ready()
        .expect_err("a failed registry primary must not fall back to the local secondary");
    assert!(matches!(
        error.details(),
        CodexErrorDetails::InvalidRequest(message) if message.contains(REMOTE_ENVIRONMENT_ID)
    ));

    let (completion, _) = watch::channel(None);
    let (attachment, _guard, _) = EnvironmentAttachment::new(
        REMOTE_ENVIRONMENT_ID,
        Arc::new(
            Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
                .expect("unattached test registration"),
        ),
    );
    snapshot.environments[0] = TurnEnvironmentState::Starting(StartingTurnEnvironment {
        selection: TurnEnvironmentSelection {
            config: EnvironmentConfigState::Pending,
            ..remote
        },
        config_origin: EnvironmentConfigOrigin::Owner,
        resolution: futures::future::pending().boxed().shared(),
        attachment,
        owner_config_result: Some(pending_configuration(&completion)),
    });
    assert!(snapshot.primary().is_none());
    snapshot
        .ensure_registry_primary_ready()
        .expect("owner attachment can still supply configuration");
}

#[tokio::test]
async fn unresolved_environment_selections_are_skipped() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let local = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: cwd_uri.clone(),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };

    let resolved = resolve_turn_environments(
        manager,
        &[
            TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: "missing".to_string(),
                cwd: cwd_uri,
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::FromThread,
            },
            local.clone(),
        ],
    )
    .await;

    assert_eq!(resolved.snapshot().await.all_selections(), vec![local]);
}

#[tokio::test]
async fn blocking_snapshot_waits_for_starting_environment() {
    let buffer: &'static std::sync::Mutex<Vec<u8>> =
        Box::leak(Box::new(std::sync::Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(Level::TRACE)
        .with_span_events(FmtSpan::NEW)
        .with_writer(MockWriter::new(buffer))
        .finish();
    // Avoid tracing-core's single-dispatch path caching no interest when another
    // test first reaches these shared callsites without a subscriber.
    let _interest_cache_guard =
        tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind websocket listener");
    let manager = Arc::new(
        EnvironmentManager::create_for_tests(
            Some(format!(
                "ws://{}",
                listener.local_addr().expect("listener address")
            )),
            Some(test_runtime_paths()),
        )
        .await,
    );
    let selection = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let environments = Arc::new(ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    ));
    environments.update_selections(std::slice::from_ref(&selection));
    // Exercise first-use callsite registration from a thread without a subscriber.
    std::thread::spawn({
        let environments = Arc::clone(&environments);
        move || assert!(environments.snapshot().now_or_never().is_none())
    })
    .join()
    .expect("unsubscribed snapshot");
    let snapshot_task = tokio::spawn({
        let environments = Arc::clone(&environments);
        async move { environments.snapshot().await }
    });
    tokio::task::yield_now().await;
    assert!(!snapshot_task.is_finished());

    let server = tokio::spawn(serve_environment_info(listener));
    let snapshot = timeout(Duration::from_secs(5), snapshot_task)
        .await
        .expect("snapshot should finish after the environment starts")
        .expect("snapshot task");

    assert!(snapshot.starting().next().is_none());
    assert_eq!(snapshot.to_selections(), vec![selection]);
    server.await.expect("server task");

    let logs = String::from_utf8(buffer.lock().expect("buffer lock").clone())
        .expect("UTF-8 tracing output");
    assert!(
        logs.contains(
            "environments.snapshot{environment_count=1 non_blocking=false}:environments.wait_until_ready{environment_id=remote}"
        ),
        "blocking snapshot should contain its environment wait span: {logs}"
    );
    assert!(
        logs.contains(
            "environments.resolve{environment_id=remote remote=true configuration_pending=false}:exec_server.environment.wait_until_ready{remote=true}"
        ),
        "environment resolution should contain the executor connection wait span: {logs}"
    );
    assert!(
        logs.contains(
            "environments.resolve{environment_id=remote remote=true configuration_pending=false}:exec_server.environment.info{remote=true}"
        ),
        "environment resolution should contain the remote environment-info span: {logs}"
    );
}

#[test_case::test_case(SandboxType::None, SandboxType::None, WindowsSandboxLevel::Disabled; "legacy")]
#[test_case::test_case(SandboxType::WindowsRestrictedToken, SandboxType::WindowsMxc, WindowsSandboxLevel::Elevated; "local preference")]
#[test_case::test_case(SandboxType::WindowsMxc, SandboxType::WindowsMxc, WindowsSandboxLevel::Disabled; "explicit MXC")]
#[tokio::test]
async fn snapshot_refreshes_readiness_in_selection_order(
    configured_sandbox: SandboxType,
    local_sandbox: SandboxType,
    legacy_level: WindowsSandboxLevel,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind websocket listener");
    let manager = Arc::new(
        EnvironmentManager::create_for_tests_with_local(
            Some(format!(
                "ws://{}",
                listener.local_addr().expect("listener address")
            )),
            test_runtime_paths(),
        )
        .await,
    );
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let expected_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: false,
        workspace_roots: Vec::new(),
        windows_sandbox_level: legacy_level,
        windows_sandbox_type: configured_sandbox,
        use_legacy_landlock: false,
        permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
            PermissionProfile::read_only(),
            ActivePermissionProfile::read_only(),
            vec![cwd.join("profile-root").into()],
        ),
        shell_environment_policy: Default::default(),
        exec_policy: None,
        plugins: Default::default(),
        mcp_policy: None,
        network_policy: None,
        selected_capability_roots: Vec::new(),
    };
    let expected_local_config = EnvironmentConfig {
        windows_sandbox_type: local_sandbox,
        ..expected_config.clone()
    };
    let cwd = PathUri::from_abs_path(&cwd);
    let remote = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        cwd: cwd.clone(),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let local = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd,
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let turn_environments = ThreadEnvironments::new(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), local_sandbox),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ true,
        /*executor_discovery*/ None,
    );
    let session = codex_protocol::SessionId::new();
    let store: Arc<dyn codex_state::SessionModelIdStore> =
        Arc::new(codex_state::MemoryModelIdStore::default());
    let mapping = SessionModelIdMapping::new(session, Ok(Arc::clone(&store)));
    turn_environments.update_selections(std::slice::from_ref(&local));
    let resolution = turn_environments.state.lock().unwrap().environments[0]
        .resolution
        .clone();
    resolution.await.expect("local environment should resolve");
    turn_environments.update_selections(&[remote.clone(), local.clone()]);
    let initial = turn_environments.snapshot().await;
    assert!(initial.primary().is_none());
    let error = initial
        .ensure_registry_primary_ready()
        .expect_err("an unready registry primary must not fall back to the local secondary");
    assert!(matches!(
        error.details(),
        CodexErrorDetails::InvalidRequest(message) if message.contains(REMOTE_ENVIRONMENT_ID)
    ));
    let ids = initial.environment_ids(&mapping).await.unwrap();
    assert_eq!(
        store.snapshot(session).await.unwrap()[0].keys,
        [
            serde_json::to_string(&remote.environment_id).unwrap(),
            serde_json::to_string(&local.environment_id).unwrap()
        ],
    );
    assert_eq!(
        ids.iter()
            .map(|id| id.registered().as_str())
            .collect::<Vec<_>>(),
        [
            remote.environment_id.as_str(),
            local.environment_id.as_str()
        ]
    );
    assert_eq!(
        initial.resolve_env(/*target*/ None).unwrap_err(),
        ResolveEnvError::TargetRequired
    );
    assert_eq!(
        initial
            .resolve_env(Some(LOCAL_ENVIRONMENT_ID))
            .expect("local environment")
            .config(),
        &EnvironmentConfig {
            windows_sandbox_type: local_sandbox,
            ..test_environment_config()
        },
    );
    assert_eq!(
        initial.starting().next().unwrap().selection.config,
        EnvironmentConfigState::Ready(test_environment_config()),
    );
    turn_environments.set_active_thread_defaults(expected_config.clone());

    let starting = turn_environments.snapshot().await;
    assert_eq!(starting.environment_ids(&mapping).await.unwrap(), ids);
    let resolved_remote = TurnEnvironmentSelection {
        config: EnvironmentConfigState::Ready(expected_config.clone()),
        ..remote.clone()
    };
    assert_eq!(
        starting
            .turn_environments()
            .map(TurnEnvironment::selection)
            .collect::<Vec<_>>(),
        vec![local.clone()]
    );
    assert_eq!(
        starting
            .turn_environments()
            .map(|environment| environment.config().clone())
            .collect::<Vec<_>>(),
        vec![expected_local_config.clone()]
    );
    assert_eq!(
        starting
            .starting()
            .map(|environment| environment.selection.clone())
            .collect::<Vec<_>>(),
        vec![resolved_remote.clone()]
    );
    assert_eq!(starting.to_selections(), vec![local.clone()]);
    assert_eq!(
        starting.all_selections(),
        vec![remote.clone(), local.clone()]
    );
    assert_eq!(
        starting.to_spawn_selections().expect("starting selections"),
        vec![remote.clone(), local.clone()]
    );
    assert!(starting.single_local_environment().is_none());

    let next_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::Disabled),
        ..test_environment_config()
    };
    turn_environments.set_active_thread_defaults(next_config.clone());
    let next_starting = turn_environments.snapshot().await;
    assert!(!next_starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));

    let server = tokio::spawn(serve_environment_info(listener));
    timeout(
        std::time::Duration::from_secs(5),
        starting
            .starting()
            .next()
            .expect("starting environment")
            .resolution
            .clone(),
    )
    .await
    .expect("environment resolution should finish")
    .expect("environment resolution should succeed");
    assert!(next_starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
    assert!(!starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
    let attached = starting.refresh_readiness();
    attached
        .ensure_registry_primary_ready()
        .expect("selected remote is now ready");

    assert!(attached.starting().next().is_none());
    let child = ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(next_config.clone(), local_sandbox),
        ShellSnapshot::disabled(),
        attached.clone(),
        /*non_blocking_snapshots*/ true,
        /*executor_discovery*/ None,
    );
    child.activate_configured(async_channel::unbounded().0);
    assert_eq!(
        child
            .snapshot()
            .await
            .turn_environments()
            .map(|environment| environment.config().clone())
            .collect::<Vec<_>>(),
        next_starting
            .refresh_readiness()
            .turn_environments()
            .map(|environment| environment.config().clone())
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        attached
            .turn_environments()
            .map(TurnEnvironment::selection)
            .collect::<Vec<_>>(),
        vec![remote.clone(), local.clone()]
    );
    assert_eq!(
        attached
            .turn_environments()
            .map(|environment| environment.config().clone())
            .collect::<Vec<_>>(),
        vec![expected_config, expected_local_config]
    );
    assert_eq!(
        attached
            .turn_environments()
            .map(|environment| environment.executor_platform_os.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("windows"), Some(std::env::consts::OS)]
    );
    assert_eq!(attached.to_selections(), vec![remote, local]);
    let environment = attached
        .resolve_env(Some(REMOTE_ENVIRONMENT_ID))
        .expect("remote environment");
    let expected_user_home_dir = PathUri::parse("file:///home/remote").expect("remote home");
    let expected_temporary_directories =
        [PathUri::parse("file:///tmp/remote").expect("remote temporary directory")];
    assert_eq!(
        environment
            .sandbox_context(/*additional_permissions*/ None)
            .policy_context(),
        FileSystemSandboxPolicyContext {
            cwd: environment.cwd(),
            workspace_roots: &[],
            user_home_dir: Some(&expected_user_home_dir),
            temporary_directories: Some(expected_temporary_directories.as_slice()),
        }
    );
    assert_eq!(attached.all_selections(), attached.to_selections());
    assert_eq!(
        attached.to_spawn_selections().expect("ready selections"),
        attached.to_selections()
    );
    assert_eq!(
        next_starting
            .refresh_readiness()
            .turn_environments()
            .map(|environment| environment.config().clone())
            .collect::<Vec<_>>(),
        vec![
            next_config.clone(),
            EnvironmentConfig {
                windows_sandbox_type: local_sandbox,
                ..next_config
            }
        ]
    );
    server.await.expect("server task");
}

#[tokio::test]
async fn failed_resolution_is_replaced_from_the_environment_manager() {
    let manager = Arc::new(
        EnvironmentManager::create_for_tests(
            Some("http://example.com".to_string()),
            Some(test_runtime_paths()),
        )
        .await,
    );
    let selection = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let environments = ThreadEnvironments::new(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ true,
        /*executor_discovery*/ None,
    );
    environments.update_selections(std::slice::from_ref(&selection));
    let starting = environments.snapshot().await;
    let failed_resolution = environments.state.lock().unwrap().environments[0]
        .resolution
        .clone();
    let error = failed_resolution
        .clone()
        .await
        .err()
        .expect("environment should fail to start");
    // Failed selections must not turn an empty executable snapshot into Full Access.
    for snapshot in [starting.refresh_readiness(), environments.snapshot().await] {
        assert!(!snapshot.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
        assert_eq!(snapshot.all_selections(), vec![selection.clone()]);
        assert!(snapshot.ready_environment_handles().is_empty());
    }
    let selected_root = SelectedCapabilityRoot {
        id: "failed-root".to_string(),
        location: CapabilityRootLocation::Environment {
            environment_id: selection.environment_id.clone(),
            path: selection.cwd.clone(),
        },
    };
    assert_eq!(
        environments.inspect_selected_capability_roots(&[selected_root]),
        SelectedCapabilityRootsStatus {
            ready_roots: Vec::new(),
            warnings: vec![format!(
                "selected capability environment `{}` is unavailable: {error}",
                selection.environment_id
            )],
        }
    );

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind replacement listener");
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            format!("ws://{}", listener.local_addr().expect("listener address")),
            /*connect_timeout*/ None,
        )
        .expect("replacement environment");
    let next_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: false,
        ..test_environment_config()
    };
    environments.set_active_thread_defaults(next_config.clone());
    assert!(
        failed_resolution.ptr_eq(&environments.state.lock().unwrap().environments[0].resolution),
        "updating environment config must not retry a failed environment"
    );
    environments.update_selections(std::slice::from_ref(&selection));

    let replacement = environments.snapshot().await;
    let replacement = replacement
        .starting()
        .next()
        .expect("expected the replacement environment to be starting");
    assert_eq!(
        replacement.selection,
        TurnEnvironmentSelection {
            config: EnvironmentConfigState::Ready(next_config),
            ..selection.clone()
        }
    );
    assert_eq!(environments.selections(), vec![selection]);
    assert!(!failed_resolution.ptr_eq(&replacement.resolution));
}

#[tokio::test]
async fn replacement_environment_events_follow_selected_environment() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let first_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind first listener");
    let manager = Arc::new(
        EnvironmentManager::create_for_tests(
            Some(format!(
                "ws://{}",
                first_listener.local_addr().expect("first listener address")
            )),
            Some(test_runtime_paths()),
        )
        .await,
    );
    let selection = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let (tx_event, rx_event) = async_channel::unbounded();
    let environments = Arc::new(ThreadEnvironments::new(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ true,
        /*executor_discovery*/ None,
    ));
    environments.activate_configured(tx_event);
    environments.update_selections(std::slice::from_ref(&selection));
    let initial_snapshot = environments.snapshot().await;
    let second_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind second listener");
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            format!(
                "ws://{}",
                second_listener
                    .local_addr()
                    .expect("second listener address")
            ),
            /*connect_timeout*/ None,
        )
        .expect("replace environment");

    // Configuring the replacement does not displace a non-delegated turn binding.
    environments.update_configured_selections(std::slice::from_ref(&selection));
    environments.update_selections(std::slice::from_ref(&selection));
    environments.activate_selections(std::slice::from_ref(&selection));
    let reused_snapshot = environments.snapshot().await;
    environments.update_selections(&[TurnEnvironmentSelection {
        cwd: PathUri::from_abs_path(&cwd.join("changed")),
        ..selection
    }]);
    let changed_snapshot = environments.snapshot().await;

    let initial = initial_snapshot
        .starting()
        .next()
        .expect("initial environment");
    let reused = reused_snapshot
        .starting()
        .next()
        .expect("reused environment");
    let changed = changed_snapshot
        .starting()
        .next()
        .expect("changed environment");
    assert!(initial.resolution.ptr_eq(&reused.resolution));
    assert!(!reused.resolution.ptr_eq(&changed.resolution));
    assert!(Arc::ptr_eq(&initial.attachment, &reused.attachment));
    assert!(initial.attachment.detached.is_cancelled());
    assert!(!changed.attachment.detached.is_cancelled());

    serve_environment_info(first_listener).await;
    assert!(
        timeout(Duration::from_millis(250), rx_event.recv())
            .await
            .is_err(),
        "old environment event should not be forwarded"
    );

    serve_environment_info(second_listener).await;
    let event = timeout(Duration::from_secs(5), rx_event.recv())
        .await
        .expect("replacement environment event")
        .expect("event channel");
    let event = match event.msg {
        EventMsg::EnvironmentConnected(event) => event,
        other => panic!("expected connected event, got {other:?}"),
    };
    assert_eq!(
        event,
        EnvironmentConnectionEvent {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        }
    );
}

#[tokio::test]
async fn inherited_environment_reuses_parent_handle_and_uses_child_config() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let selection = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let inherited_environment = Arc::new(
        Environment::create_for_tests(Some("ws://127.0.0.1:8765".to_string()))
            .expect("inherited environment"),
    );
    let mut inherited = TurnEnvironment::new(
        TurnEnvironmentSelection {
            config: EnvironmentConfigState::Ready(test_environment_config()),
            ..selection.clone()
        },
        EnvironmentConfigOrigin::Thread,
        Arc::clone(&inherited_environment),
        /*shell*/ None,
    );
    inherited.user_home_dir =
        Some(PathUri::parse("file:///home/inherited").expect("home directory"));
    inherited.temporary_directories = Some(vec![
        PathUri::parse("file:///tmp/inherited").expect("temporary directory"),
    ]);
    let manager = Arc::new(environment_manager_without_environments());
    manager
        .upsert_environment(
            REMOTE_ENVIRONMENT_ID.to_string(),
            "ws://127.0.0.1:9876".to_string(),
            /*connect_timeout*/ None,
        )
        .expect("replacement environment");
    let child_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: false,
        workspace_roots: Vec::new(),
        windows_sandbox_level: WindowsSandboxLevel::Disabled,
        windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
        use_legacy_landlock: false,
        permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
            PermissionProfile::read_only(),
            ActivePermissionProfile::read_only(),
            vec![cwd.join("child-profile-root").into()],
        ),
        shell_environment_policy: Default::default(),
        exec_policy: None,
        plugins: Default::default(),
        mcp_policy: None,
        network_policy: None,
        selected_capability_roots: Vec::new(),
    };
    let environments = ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(child_config.clone(), child_config.windows_sandbox_type),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Ready(inherited)],
            ..Default::default()
        },
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );

    environments.update_selections(std::slice::from_ref(&selection));
    let snapshot = environments.snapshot().await;

    let inherited = snapshot
        .resolve_env(/*target*/ None)
        .expect("inherited environment");
    assert!(Arc::ptr_eq(inherited.environment(), &inherited_environment));
    assert_eq!(inherited.config(), &child_config);
    assert_eq!(
        inherited
            .sandbox_context(/*additional_permissions*/ None)
            .user_home_dir,
        Some(PathUri::parse("file:///home/inherited").expect("home directory")),
    );
    assert_eq!(
        inherited
            .sandbox_context(/*additional_permissions*/ None)
            .temporary_directories
            .as_deref(),
        Some([PathUri::parse("file:///tmp/inherited").expect("temporary directory")].as_slice())
    );
}

#[tokio::test]
async fn owner_environment_config_is_inherited_and_reset_for_new_cwd() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let selection = TurnEnvironmentSelection {
        selected_capability_roots: Default::default(),
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: PathUri::from_abs_path(&cwd),
        workspace_roots: Vec::new(),
        config: EnvironmentConfigState::FromThread,
    };
    let root = |id: &str| SelectedCapabilityRoot {
        id: id.to_string(),
        location: CapabilityRootLocation::Environment {
            environment_id: selection.environment_id.clone(),
            path: selection.cwd.clone(),
        },
    };
    let manager = Arc::new(EnvironmentManager::default_for_tests());
    let parent = ThreadEnvironments::new(
        Arc::clone(&manager),
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::WindowsMxc),
        ShellSnapshot::disabled(),
        TurnEnvironmentSnapshot::default(),
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );
    parent.update_selections(std::slice::from_ref(&selection));
    parent.snapshot().await;
    let parent_owner_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        allow_login_shell: false,
        workspace_roots: selection.workspace_roots.clone(),
        windows_sandbox_level: WindowsSandboxLevel::Disabled,
        windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
        use_legacy_landlock: false,
        permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::read_only()),
        shell_environment_policy: Default::default(),
        exec_policy: None,
        plugins: Default::default(),
        mcp_policy: None,
        network_policy: None,
        selected_capability_roots: vec![root("parent-root")],
    };
    let mut owner_selection = selection.clone();
    owner_selection.config = EnvironmentConfigState::Ready(parent_owner_config.clone());
    parent.update_selections(std::slice::from_ref(&owner_selection));

    let child_thread_config = EnvironmentConfig {
        windows_sandbox_type: SandboxType::WindowsMxc,
        permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write()),
        ..test_environment_config()
    };
    parent.set_active_thread_defaults(child_thread_config.clone());
    assert_eq!(
        parent
            .snapshot()
            .await
            .resolve_env(/*target*/ None)
            .expect("owner-configured environment")
            .config(),
        &parent_owner_config
    );
    let child = ThreadEnvironments::new(
        manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(child_thread_config.clone(), SandboxType::WindowsMxc),
        ShellSnapshot::disabled(),
        parent.snapshot().await,
        /*non_blocking_snapshots*/ false,
        /*executor_discovery*/ None,
    );
    child.activate_configured(async_channel::unbounded().0);
    let child_snapshot = child.snapshot().await;
    let child_environment = child_snapshot
        .resolve_env(/*target*/ None)
        .expect("child environment");

    let cleared_parent_owner_config = EnvironmentConfig {
        environment_hooks: Default::default(),
        selected_capability_roots: Vec::new(),
        ..parent_owner_config.clone()
    };
    owner_selection.config = EnvironmentConfigState::Ready(cleared_parent_owner_config.clone());
    parent.update_selections(std::slice::from_ref(&owner_selection));
    let cleared_snapshot = parent.snapshot().await;
    assert_eq!(
        cleared_snapshot
            .resolve_env(/*target*/ None)
            .expect("environment with cleared roots")
            .config(),
        &cleared_parent_owner_config
    );
    assert_eq!(child_environment.config(), &parent_owner_config);

    let changed_selection = TurnEnvironmentSelection {
        cwd: PathUri::from_abs_path(&cwd.join("changed")),
        ..selection
    };
    parent.update_selections(std::slice::from_ref(&changed_selection));
    let changed_snapshot = parent.snapshot().await;
    let changed_environment = changed_snapshot
        .resolve_env(/*target*/ None)
        .expect("changed environment");
    assert_eq!(changed_environment.config(), &child_thread_config);
}

#[tokio::test]
async fn single_local_environment_cwd_requires_exactly_one_local_environment() {
    let cwd = AbsolutePathBuf::current_dir().expect("cwd");
    let cwd_uri = PathUri::from_abs_path(&cwd);
    let remote_cwd_uri = PathUri::from_abs_path(&cwd.join("remote-cwd"));
    let local_manager = Arc::new(EnvironmentManager::default_for_tests());
    let local = resolve_turn_environments(
        Arc::clone(&local_manager),
        &[TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: cwd_uri.clone(),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        }],
    )
    .await;
    let local = local.snapshot().await;
    let remote_environment = Arc::new(
        Environment::create_for_tests(Some("ws://127.0.0.1:8765".to_string()))
            .expect("remote environment"),
    );
    let remote = TurnEnvironmentSnapshot {
        environments: vec![TurnEnvironmentState::Ready(TurnEnvironment::new(
            TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                cwd: remote_cwd_uri.clone(),
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::Ready(test_environment_config()),
            },
            EnvironmentConfigOrigin::Thread,
            remote_environment.clone(),
            /*shell*/ None,
        ))],
        ..Default::default()
    };
    let multiple = TurnEnvironmentSnapshot {
        environments: vec![
            TurnEnvironmentState::Ready(TurnEnvironment::new(
                TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                    cwd: remote_cwd_uri,
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::Ready(test_environment_config()),
                },
                EnvironmentConfigOrigin::Thread,
                remote_environment,
                /*shell*/ None,
            )),
            TurnEnvironmentState::Ready(
                local
                    .resolve_env(/*target*/ None)
                    .expect("local environment")
                    .clone(),
            ),
        ],
        ..Default::default()
    };

    assert_eq!(local.single_local_environment_cwd(), Some(cwd.clone()));
    assert_eq!(remote.single_local_environment_cwd(), None);
    assert_eq!(multiple.single_local_environment_cwd(), None);
    assert_eq!(multiple.local_environment_cwd(), Some(cwd));
}

#[tokio::test]
async fn local_environment_cwd_uses_starting_local_selection() {
    let cwd = AbsolutePathBuf::current_dir()
        .expect("cwd")
        .join("starting-local");
    let (attachment, _guard, _) = EnvironmentAttachment::new(
        LOCAL_ENVIRONMENT_ID,
        Arc::new(
            Environment::create_for_tests(/*exec_server_url*/ None).expect("local environment"),
        ),
    );
    let snapshot = TurnEnvironmentSnapshot {
        environments: vec![TurnEnvironmentState::Starting(StartingTurnEnvironment {
            selection: TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                cwd: PathUri::from_abs_path(&cwd),
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::Ready(test_environment_config()),
            },
            config_origin: EnvironmentConfigOrigin::Thread,
            resolution: futures::future::pending().boxed().shared(),
            attachment,
            owner_config_result: None,
        })],
        ..Default::default()
    };

    assert_eq!(snapshot.local_environment_cwd(), Some(cwd));
}
