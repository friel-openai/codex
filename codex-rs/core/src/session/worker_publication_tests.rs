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
    SignedOut,
    ReplacedRegistration,
}

#[test_case::test_case(Interruption::Cancelled; "cancelled_publication")]
#[test_case::test_case(Interruption::SecondWorker; "second_worker_verified")]
#[test_case::test_case(Interruption::ChangedPolicy; "policy_changed")]
#[test_case::test_case(Interruption::SignedOut; "signed_out_during_publication")]
#[test_case::test_case(Interruption::ReplacedRegistration; "registration_replaced")]
#[tokio::test]
async fn interrupted_publication_requires_fresh_worker_verification(interruption: Interruption) {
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
    for id in ["first", "second"] {
        let (url, server) = executor_server(None, &starts).await;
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
    let claim = session
        .mcp_refresh
        .claim(session.thread_id)
        .expect("worker update");
    match interruption {
        Interruption::SecondWorker => assert_eq!(verify(2).await, Ok(true)),
        Interruption::ChangedPolicy => {
            session.mark_mcp_runtime_dirty(McpRefreshReason::McpConfigReloaded);
        }
        Interruption::ReplacedRegistration => {
            manager
                .upsert_environment("first".into(), "ws://127.0.0.1:1".into(), None)
                .expect("replace registration");
        }
        Interruption::Cancelled | Interruption::SignedOut => {}
    }
    {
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
                    let owner = auth.auth_owner();
                    // An empty test home does not exclude credentials supplied by the host.
                    auth.restrict_auth_modes(Vec::new())
                        .expect("disable sign-in");
                    auth.reload().await;
                    assert!(!owner.is_current());
                }
            }
        }
    }
    drop(claim);
    assert!(previous.environment().check_connected_view().is_err());
    assert!(
        environments
            .snapshot_now()
            .resolve_env(Some("first"))
            .is_err()
    );
    let retry = verify(1).await;
    match interruption {
        Interruption::Cancelled | Interruption::SecondWorker => {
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
            if matches!(interruption, Interruption::SecondWorker) {
                published
                    .environments
                    .resolve_env(Some("second"))
                    .expect("second worker");
            }
        }
        Interruption::ChangedPolicy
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
