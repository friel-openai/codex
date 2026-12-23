//! A tool call can finish verification before the next step publishes its MCP runtime.

use super::executor_server;
use crate::McpRefreshReason;
use crate::environment_selection::ThreadEnvironments;
use crate::session::Session;
use crate::session::environment::ThreadEnvironmentDefaults;
use crate::session::mcp_runtime::McpPublishOutcome;
use crate::session::tests::HeldStepTask;
use crate::session::tests::install_initial_secondary_for_test;
use crate::session::tests::make_session_and_context_with_config;
use crate::session::turn_context::TurnContext;
use crate::state::TaskKind;
use crate::thread_manager::StartupEnvironmentDiscovery;
use codex_config::CONFIG_TOML_FILE;
use codex_features::Feature;
use codex_protocol::config_types::TrustLevel;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::TurnEnvironmentSelection;
use pretty_assertions::assert_eq;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[path = "worker_reissue_tests.rs"]
mod worker_reissue_tests;

/// Interruptions after successful verification but before publication.
#[derive(Clone, Copy)]
enum Interruption {
    Cancelled,
    SecondWorker,
    ChangedPolicy,
    ChangedTrust,
    ChangedStartupGrace,
    DisplayOnly,
    DisplayAndHosts,
    SignedOut,
    ReplacedRegistration,
    NoOtherChange,
}

#[test_case::test_case(Interruption::Cancelled, false; "cancelled_publication")]
#[test_case::test_case(Interruption::SecondWorker, false; "second_worker_verified")]
#[test_case::test_case(Interruption::ChangedPolicy, false; "policy_changed")]
#[test_case::test_case(Interruption::SignedOut, false; "signed_out_during_publication")]
#[test_case::test_case(Interruption::ReplacedRegistration, false; "registration_replaced")]
#[test_case::test_case(Interruption::NoOtherChange, true; "user_reload")]
#[test_case::test_case(Interruption::DisplayOnly, true; "user_reload_display_only")]
#[test_case::test_case(Interruption::DisplayAndHosts, true; "user_reload_display_and_hosts")]
#[test_case::test_case(Interruption::SecondWorker, true; "user_reload_and_second_worker")]
#[test_case::test_case(Interruption::ChangedPolicy, true; "user_reload_changed_worker_inputs")]
#[test_case::test_case(Interruption::ChangedTrust, true; "user_reload_changed_project_trust")]
#[test_case::test_case(Interruption::ChangedStartupGrace, true; "user_reload_changed_startup_grace")]
#[test_case::test_case(Interruption::SignedOut, true; "user_reload_and_sign_out")]
#[test_case::test_case(Interruption::ReplacedRegistration, true; "user_reload_and_replaced_registration")]
#[tokio::test]
async fn interrupted_publication_requires_fresh_worker_verification(
    interruption: Interruption,
    user_reload: bool,
) {
    let (session, turn) = make_session_and_context_with_config(|config| {
        // The executor fixture serves connection metadata but no repository files.
        config.active_project.trust_level = Some(TrustLevel::Untrusted);
    })
    .await;
    let session = Arc::new(session);
    let turn = Arc::new(turn);
    let environments = &session.services.turn_environments;
    let manager = environments.environment_manager();
    let mut selections = session.configured_environment_selections().await;
    let mut servers = Vec::new();
    let starts = Arc::new(AtomicUsize::new(0));
    let read_started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    for id in ["first", "second"] {
        let pause = (user_reload && id == "first")
            .then(|| (Arc::clone(&read_started), Arc::clone(&release)));
        let (url, server) = executor_server(pause, &starts).await;
        manager
            .upsert_environment(id.into(), url, None)
            .expect("register");
        servers.push(server);
        selections.push(TurnEnvironmentSelection {
            environment_id: id.into(),
            config: EnvironmentConfigState::FromThread,
            ..selections[0].clone()
        });
    }
    let finish = begin_selected_turn(&session, &turn, &mut selections, /*cold_resume*/ true).await;
    let auth = &session.services.auth_manager;
    let cancelled = CancellationToken::new();
    let step = session
        .capture_step_context(Arc::clone(&turn), &cancelled)
        .await
        .expect("capture before verification");
    let verify = |index: usize| {
        session.verify_requested_default_secondary(&turn, &selections[index], &step, &cancelled)
    };
    assert_eq!(verify(1).await, Ok(true));
    assert!(step.environments.resolve_env(Some("first")).is_err());
    let desired = session
        .latest_mcp_desired_state(auth.auth_cached(), environments.snapshot_now())
        .await;
    let previous = desired
        .environments
        .resolve_env(Some("first"))
        .expect("verified");
    let permit = session.mcp_refresh.acquire("test").await.unwrap();
    let claim = session
        .mcp_refresh
        .claim(session.thread_id)
        .expect("worker update");
    // A host reload can arrive after the worker is verified but before its
    // environmentConfig/read reply. Hold that reply, not a timer.
    let publication = if user_reload {
        let publication = super::publish(&session, &desired.environments);
        tokio::time::timeout(std::time::Duration::from_secs(5), read_started.notified())
            .await
            .expect("waiting for worker config");
        let original = session.get_config().await;
        let mut next = original.as_ref().clone();
        match interruption {
            Interruption::ChangedPolicy => next
                .features
                .set_enabled(
                    Feature::CriticalPathTiming,
                    !original.features.enabled(Feature::CriticalPathTiming),
                )
                .unwrap(),
            Interruption::ChangedTrust => {
                next.active_project.trust_level = Some(TrustLevel::Trusted);
            }
            Interruption::ChangedStartupGrace => {
                next.mcp_optional_startup_grace += std::time::Duration::from_millis(1);
            }
            Interruption::DisplayOnly | Interruption::DisplayAndHosts => {
                let mut user = toml::toml! {
                    [tui]
                    animations = false
                    show_tooltips = false
                    show_server_version_notice = false
                    status_line_use_colors = false
                };
                if matches!(interruption, Interruption::DisplayAndHosts) {
                    user["tui"].as_table_mut().unwrap().insert(
                        "default_hosts".into(),
                        toml::toml! { project = { user = "second" } }.into(),
                    );
                }
                next.config_layer_stack = next
                    .config_layer_stack
                    .with_user_config(&next.codex_home.join(CONFIG_TOML_FILE), user.into())
                    .unwrap();
            }
            _ => {}
        }
        assert_eq!(
            session.refresh_runtime_config(original, next).await,
            crate::ConfigRefreshOutcome::Published
        );
        Some(publication)
    } else {
        None
    };
    let sign_out = async || {
        let owner = auth.auth_owner();
        // An empty test home does not exclude credentials supplied by the host.
        auth.restrict_auth_modes(Vec::new())
            .expect("disable sign-in");
        auth.reload().await;
        assert!(!owner.is_current());
    };
    match interruption {
        Interruption::SecondWorker => assert_eq!(verify(2).await, Ok(true)),
        Interruption::ChangedPolicy if !user_reload => {
            session.mark_mcp_runtime_dirty(McpRefreshReason::McpConfigReloaded);
        }
        Interruption::ReplacedRegistration => {
            manager
                .upsert_environment("first".into(), "ws://127.0.0.1:1".into(), None)
                .expect("replace registration");
        }
        _ => {}
    }
    if let Some(publication) = publication {
        if matches!(interruption, Interruption::SignedOut) {
            sign_out().await;
        }
        release.notify_one();
        assert!(!matches!(
            publication.await.unwrap(),
            McpPublishOutcome::Published
        ));
    } else {
        let publication = session.publish_mcp_runtime(
            &desired,
            Box::pin(std::future::pending()),
            None,
            codex_mcp::McpConnectionPoolMode::Reuse,
        );
        tokio::pin!(publication);
        match interruption {
            Interruption::SecondWorker | Interruption::ChangedPolicy => {
                assert!(matches!(
                    futures::poll!(publication.as_mut()),
                    std::task::Poll::Ready(McpPublishOutcome::NotPublished)
                ));
            }
            _ => {
                assert!(futures::poll!(publication.as_mut()).is_pending());
                if matches!(interruption, Interruption::SignedOut) {
                    sign_out().await;
                }
            }
        }
    }
    drop(claim);
    drop(permit);
    assert!(previous.environment().check_connected_view().is_err());
    assert!(
        environments
            .snapshot_now()
            .resolve_env(Some("first"))
            .is_err()
    );
    let retry = verify(1).await;
    match interruption {
        Interruption::Cancelled
        | Interruption::SecondWorker
        | Interruption::DisplayOnly
        | Interruption::NoOtherChange => {
            // The new view must read its own catalog before the next step can use it.
            release.notify_one();
            assert_eq!(retry, Ok(true));
            let fresh = environments.snapshot_now();
            let worker = fresh
                .resolve_env(Some("first"))
                .expect("fresh verification");
            assert!(!Arc::ptr_eq(previous.environment(), worker.environment()));
            assert!(!Arc::ptr_eq(
                previous
                    .verified_project_instructions
                    .as_ref()
                    .expect("old instructions"),
                worker
                    .verified_project_instructions
                    .as_ref()
                    .expect("fresh instructions"),
            ));
            assert!(previous.environment().check_connected_view().is_err());
            assert!(step.environments.resolve_env(Some("first")).is_err());
            let published = session
                .capture_step_context(Arc::clone(&turn), &cancelled)
                .await
                .expect("publish verified workers");
            let selected = published
                .environments
                .resolve_env(Some("first"))
                .expect("available on the next step");
            assert!(Arc::ptr_eq(worker.environment(), selected.environment()));
            if user_reload {
                tokio::time::timeout(std::time::Duration::from_secs(2), read_started.notified())
                    .await
                    .expect("fresh worker config read");
            }
            if matches!(interruption, Interruption::SecondWorker) {
                published
                    .environments
                    .resolve_env(Some("second"))
                    .expect("second worker");
            }
        }
        Interruption::ChangedPolicy
        | Interruption::DisplayAndHosts
        | Interruption::ChangedTrust
        | Interruption::ChangedStartupGrace
        | Interruption::SignedOut
        | Interruption::ReplacedRegistration => {
            assert!(retry.is_err(), "a revoked selection cannot be reverified");
        }
    }
    finish.notify_one();
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    for server in servers {
        server.abort();
        let _ = server.await;
    }
}

async fn begin_selected_turn(
    session: &Arc<Session>,
    turn: &Arc<TurnContext>,
    selections: &mut [TurnEnvironmentSelection],
    cold_resume: bool,
) -> Arc<Notify> {
    let environments = &session.services.turn_environments;
    let defaults = {
        let state = session.state.lock().await;
        let settings = &state.session_configuration;
        ThreadEnvironmentDefaults::new(
            settings.inferred_environment_config(),
            settings.windows_sandbox_type,
        )
    };
    let startup = StartupEnvironmentDiscovery {
        implicit_selection: false,
        cold_resume,
        defer_registry_secondaries: true,
        capture_missing_secondaries: true,
        require_late_worker_admission: true,
        optional_on_resume: Arc::default(),
        default_registrations: HashMap::new(),
        secondary_capture_pause: None,
    };
    let admission = ThreadEnvironments::admit_startup_remotes(
        environments.environment_manager(),
        crate::shell::default_user_shell(),
        defaults,
        &turn.config,
        selections,
        &startup,
    )
    .await
    .expect("startup")
    .expect("deferred workers");
    install_initial_secondary_for_test(
        session,
        selections.to_vec(),
        admission.initially_unavailable.clone(),
        turn.config.workspace_roots.clone(),
    )
    .await;
    let auth = &session.services.auth_manager;
    environments
        .begin_default_secondary_admissions_for_owner(
            auth.auth_owner(),
            selections,
            &admission.initially_unavailable,
        )
        .expect("worker eligibility");
    let finish = Arc::new(Notify::new());
    session
        .spawn_task(
            Arc::clone(turn),
            Vec::new(),
            HeldStepTask {
                kind: TaskKind::Regular,
                finish: Arc::clone(&finish),
            },
        )
        .await;
    finish
}
