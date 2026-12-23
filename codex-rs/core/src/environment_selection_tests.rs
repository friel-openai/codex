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

#[tokio::test]
async fn on_demand_grant_rolls_back_cancelled_request_without_revoking_a_successful_waiter() {
    let revoked = CancellationToken::new();
    let grant = Arc::new(OnDemandGrant {
        revoked: revoked.clone(),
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
        state: Mutex::new(OnDemandGrantState::default()),
    });
    let guard = OnDemandGrant::acquire(&grant).expect("requester");
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(!guard.commit(&cancelled));
    assert!(revoked.is_cancelled());
}

#[tokio::test]
async fn rolled_back_grant_can_retry_without_restoring_revoked_authority() {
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
    let mut state = environments.state.lock().expect("state");
    let admission = &mut state
        .default_secondary_admissions
        .as_mut()
        .expect("admissions")
        .secondaries[0];
    let attempt = admission.initial_recovery.as_ref().expect("attempt");
    let grant = Arc::new(OnDemandGrant {
        revoked: attempt.revoked.clone(),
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
    let turn_environments = Arc::new(ThreadEnvironments::new(
        environment_manager,
        crate::shell::default_user_shell(),
        ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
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
    let live = PermissionProfileSnapshot::active(
        PermissionProfile::workspace_write(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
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
        rejection: rejection.clone(),
        revoked: attempt.revoked.clone(),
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
    assert_eq!(environments.snapshot_now().all_selections(), [local]);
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
    let live = PermissionProfileSnapshot::active(
        PermissionProfile::workspace_write(),
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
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
        environments
            .verify_requested_default_secondary(
                &config,
                &rejection,
                "test-turn",
                &CancellationToken::new(),
            )
            .await
            .is_none(),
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
