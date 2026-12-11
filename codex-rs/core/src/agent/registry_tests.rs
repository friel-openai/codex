use super::*;
use codex_extension_api::Instructions;
use codex_protocol::AgentPath;
use codex_protocol::error::AgentErrorContext;
use codex_protocol::error::CodexErrorDetails;
use pretty_assertions::assert_eq;
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::timeout;

fn agent_path(path: &str) -> AgentPath {
    AgentPath::try_from(path).expect("valid agent path")
}

fn agent_metadata(thread_id: ThreadId) -> AgentMetadata {
    AgentMetadata {
        agent_id: Some(thread_id),
        ..Default::default()
    }
}

fn goal_supervisor_agent_metadata(thread_id: ThreadId) -> AgentMetadata {
    AgentMetadata {
        agent_id: Some(thread_id),
        agent_role: Some("goal_supervisor".to_string()),
        ..Default::default()
    }
}

#[tokio::test]
async fn deferred_owner_secondary_retries_after_cancellation_and_failure() {
    let lifecycle = Arc::new(AgentLifecycle::default());
    lifecycle.set_deferred_owner_secondary_eligibility(true);
    let (started, waiting) = tokio::sync::oneshot::channel();
    let attempt = tokio::spawn({
        let lifecycle = Arc::clone(&lifecycle);
        async move {
            lifecycle
                .complete_deferred_owner_secondary_eligibility(async {
                    let _ = started.send(());
                    std::future::pending::<bool>().await
                })
                .await;
        }
    });
    waiting.await.expect("restore reached cancellation point");
    attempt.abort();
    let _ = attempt.await;
    assert!(lifecycle.has_deferred_owner_secondary_eligibility());
    lifecycle
        .complete_deferred_owner_secondary_eligibility(async { false })
        .await;
    assert!(lifecycle.has_deferred_owner_secondary_eligibility());
    lifecycle
        .complete_deferred_owner_secondary_eligibility(async { true })
        .await;
    assert!(!lifecycle.has_deferred_owner_secondary_eligibility());
}

#[tokio::test]
async fn completion_watcher_finish_wakes_all_waiters() {
    let lifecycle = Arc::new(AgentLifecycle::default());
    let registration = lifecycle
        .try_start_completion_watcher()
        .expect("completion watcher should register");
    let first_waiter = tokio::spawn({
        let lifecycle = Arc::clone(&lifecycle);
        async move { lifecycle.wait_for_completion_watcher().await }
    });
    let second_waiter = tokio::spawn({
        let lifecycle = Arc::clone(&lifecycle);
        async move { lifecycle.wait_for_completion_watcher().await }
    });
    tokio::task::yield_now().await;

    drop(registration);

    timeout(Duration::from_secs(1), async {
        first_waiter.await.expect("first waiter should finish");
        second_waiter.await.expect("second waiter should finish");
    })
    .await
    .expect("completion watcher should wake every waiter");
}

#[test]
fn format_agent_nickname_adds_ordinals_after_reset() {
    assert_eq!(
        format_agent_nickname("Plato", /*nickname_reset_count*/ 0),
        "Plato"
    );
    assert_eq!(
        format_agent_nickname("Plato", /*nickname_reset_count*/ 1),
        "Plato the 2nd"
    );
    assert_eq!(
        format_agent_nickname("Plato", /*nickname_reset_count*/ 2),
        "Plato the 3rd"
    );
    assert_eq!(
        format_agent_nickname("Plato", /*nickname_reset_count*/ 10),
        "Plato the 11th"
    );
    assert_eq!(
        format_agent_nickname("Plato", /*nickname_reset_count*/ 20),
        "Plato the 21st"
    );
}

#[test]
fn session_depth_defaults_to_zero_for_root_sources() {
    assert_eq!(session_depth(&SessionSource::Cli), 0);
}

#[test]
fn thread_spawn_depth_increments_and_enforces_limit() {
    let session_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: ThreadId::new(),
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: None,
    });
    let child_depth = next_thread_spawn_depth(&session_source);
    assert_eq!(child_depth, 2);
    assert!(exceeds_thread_spawn_depth_limit(
        child_depth,
        /*max_depth*/ 1
    ));
}

#[test]
fn non_thread_spawn_subagents_default_to_depth_zero() {
    let session_source = SessionSource::SubAgent(SubAgentSource::Review);
    assert_eq!(session_depth(&session_source), 0);
    assert_eq!(next_thread_spawn_depth(&session_source), 1);
    assert!(!exceeds_thread_spawn_depth_limit(
        /*depth*/ 1, /*max_depth*/ 1
    ));
}

#[test]
fn reservation_drop_releases_slot() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    drop(reservation);

    let reservation = registry.reserve_spawn_slot(Some(1)).expect("slot released");
    drop(reservation);
}

#[test]
fn commit_holds_slot_until_release() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    let thread_id = ThreadId::new();
    reservation.commit(agent_metadata(thread_id));

    assert_eq!(
        registry
            .agent_metadata_for_thread(thread_id)
            .and_then(|metadata| metadata.agent_id),
        Some(thread_id)
    );

    let err = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => panic!("limit should be enforced"),
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    registry.release_spawned_thread(thread_id);
    assert!(registry.agent_metadata_for_thread(thread_id).is_none());
    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("slot released after thread removal");
    drop(reservation);
}

#[test]
fn releasing_one_spawned_thread_preserves_sibling_identity() {
    let registry = Arc::new(AgentRegistry::default());
    let first_id = ThreadId::new();
    let second_id = ThreadId::new();

    for thread_id in [first_id, second_id] {
        registry
            .reserve_spawn_slot(/*max_threads*/ None)
            .expect("reserve sibling slot")
            .commit(agent_metadata(thread_id));
    }

    registry.release_spawned_thread(first_id);

    assert!(registry.agent_metadata_for_thread(first_id).is_none());
    assert_eq!(
        registry
            .agent_metadata_for_thread(second_id)
            .and_then(|metadata| metadata.agent_id),
        Some(second_id)
    );
}

#[test]
fn uncounted_spawn_reservation_does_not_count_against_thread_limit() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_uncounted_spawn_slot();
    let supervisor_id = ThreadId::new();
    reservation.commit(goal_supervisor_agent_metadata(supervisor_id));

    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("uncounted reservation should not consume a counted slot");
    let worker_id = ThreadId::new();
    reservation.commit(agent_metadata(worker_id));

    let err = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => panic!("worker should consume the counted slot"),
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    registry.release_spawned_thread(supervisor_id);
    registry.release_spawned_thread(worker_id);
    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("counted slot should be available");
    drop(reservation);
}

#[test]
fn released_goal_supervisor_helper_does_not_decrement_counted_thread_total() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_uncounted_spawn_slot();
    let supervisor_id = ThreadId::new();
    reservation.commit(goal_supervisor_agent_metadata(supervisor_id));

    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("uncounted goal supervisor helper should not consume the counted slot");
    let worker_id = ThreadId::new();
    reservation.commit(agent_metadata(worker_id));

    registry.release_spawned_thread(supervisor_id);

    let err = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => {
            panic!("releasing an uncounted goal supervisor helper must not free a counted slot")
        }
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    registry.release_spawned_thread(worker_id);
    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("counted slot should be available after releasing worker");
    drop(reservation);
}

#[test]
fn release_ignores_unknown_thread_id() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    let thread_id = ThreadId::new();
    reservation.commit(agent_metadata(thread_id));

    registry.release_spawned_thread(ThreadId::new());

    let err = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => panic!("limit should still be enforced"),
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    registry.release_spawned_thread(thread_id);
    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("slot released after real thread removal");
    drop(reservation);
}

#[test]
fn release_is_idempotent_for_registered_threads() {
    let registry = Arc::new(AgentRegistry::default());
    let reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    let first_id = ThreadId::new();
    reservation.commit(agent_metadata(first_id));

    registry.release_spawned_thread(first_id);

    let reservation = registry.reserve_spawn_slot(Some(1)).expect("slot reused");
    let second_id = ThreadId::new();
    reservation.commit(agent_metadata(second_id));

    registry.release_spawned_thread(first_id);

    let err = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => panic!("limit should still be enforced"),
        Err(err) => err,
    };
    let CodexErrorDetails::AgentLimitReached { max_threads } = err.details() else {
        panic!("expected AgentLimitReached");
    };
    assert_eq!(*max_threads, 1);

    registry.release_spawned_thread(second_id);
    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("slot released after second thread removal");
    drop(reservation);
}

#[test]
fn failed_spawn_keeps_nickname_marked_used() {
    let registry = Arc::new(AgentRegistry::default());
    let mut reservation = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve slot");
    let agent_nickname = reservation
        .reserve_agent_nickname_with_preference(&["alpha"], /*preferred*/ None)
        .expect("reserve agent name");
    assert_eq!(agent_nickname, "alpha");
    drop(reservation);

    let mut reservation = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve slot");
    let agent_nickname = reservation
        .reserve_agent_nickname_with_preference(&["alpha", "beta"], /*preferred*/ None)
        .expect("unused name should still be preferred");
    assert_eq!(agent_nickname, "beta");
}

#[test]
fn agent_nickname_resets_used_pool_when_exhausted() {
    let registry = Arc::new(AgentRegistry::default());
    let mut first = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve first slot");
    let first_name = first
        .reserve_agent_nickname_with_preference(&["alpha"], /*preferred*/ None)
        .expect("reserve first agent name");
    let first_id = ThreadId::new();
    first.commit(agent_metadata(first_id));
    assert_eq!(first_name, "alpha");

    let mut second = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve second slot");
    let second_name = second
        .reserve_agent_nickname_with_preference(&["alpha"], /*preferred*/ None)
        .expect("name should be reused after pool reset");
    assert_eq!(second_name, "alpha the 2nd");
    let active_agents = registry
        .active_agents
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(active_agents.nickname_reset_count, 1);
}

#[test]
fn released_nickname_stays_used_until_pool_reset() {
    let registry = Arc::new(AgentRegistry::default());

    let mut first = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve first slot");
    let first_name = first
        .reserve_agent_nickname_with_preference(&["alpha"], /*preferred*/ None)
        .expect("reserve first agent name");
    let first_id = ThreadId::new();
    first.commit(agent_metadata(first_id));
    assert_eq!(first_name, "alpha");

    registry.release_spawned_thread(first_id);

    let mut second = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve second slot");
    let second_name = second
        .reserve_agent_nickname_with_preference(&["alpha", "beta"], /*preferred*/ None)
        .expect("released name should still be marked used");
    assert_eq!(second_name, "beta");
    let second_id = ThreadId::new();
    second.commit(agent_metadata(second_id));
    registry.release_spawned_thread(second_id);

    let mut third = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve third slot");
    let third_name = third
        .reserve_agent_nickname_with_preference(&["alpha", "beta"], /*preferred*/ None)
        .expect("pool reset should permit a duplicate");
    let expected_names = HashSet::from(["alpha the 2nd".to_string(), "beta the 2nd".to_string()]);
    assert!(expected_names.contains(&third_name));
    let active_agents = registry
        .active_agents
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(active_agents.nickname_reset_count, 1);
}

#[test]
fn repeated_resets_advance_the_ordinal_suffix() {
    let registry = Arc::new(AgentRegistry::default());

    let mut first = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve first slot");
    let first_name = first
        .reserve_agent_nickname_with_preference(&["Plato"], /*preferred*/ None)
        .expect("reserve first agent name");
    let first_id = ThreadId::new();
    first.commit(agent_metadata(first_id));
    assert_eq!(first_name, "Plato");
    registry.release_spawned_thread(first_id);

    let mut second = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve second slot");
    let second_name = second
        .reserve_agent_nickname_with_preference(&["Plato"], /*preferred*/ None)
        .expect("reserve second agent name");
    let second_id = ThreadId::new();
    second.commit(agent_metadata(second_id));
    assert_eq!(second_name, "Plato the 2nd");
    registry.release_spawned_thread(second_id);

    let mut third = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve third slot");
    let third_name = third
        .reserve_agent_nickname_with_preference(&["Plato"], /*preferred*/ None)
        .expect("reserve third agent name");
    assert_eq!(third_name, "Plato the 3rd");
    let active_agents = registry
        .active_agents
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(active_agents.nickname_reset_count, 2);
}

#[tokio::test]
async fn evicted_runtime_settings_retain_and_clear_ephemerality() {
    let registry = AgentRegistry::default();
    let thread_id = ThreadId::new();
    registry.register_root_thread(thread_id);
    assert_eq!(registry.evicted_ephemeral(thread_id), None);

    let home = tempfile::tempdir().expect("isolated config home");
    let config = crate::config::ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .fallback_cwd(Some(home.path().to_path_buf()))
        .build()
        .await
        .expect("test config");
    let environments = EvictedEnvironments {
        history_mode: codex_protocol::protocol::ThreadHistoryMode::Legacy,
        config: Arc::new(config),
        has_independent_service_tier: false,
        selections: Vec::new(),
        bindings: TurnEnvironmentSnapshot::default(),
    };
    registry.save_evicted_runtime_settings(
        thread_id,
        environments.clone(),
        /*ephemeral*/ true,
    );
    assert_eq!(registry.evicted_ephemeral(thread_id), Some(true));
    assert!(
        registry
            .evicted_environments(thread_id)
            .is_some_and(|environments| environments.selections.is_empty()
                && environments.bindings.environments.is_empty())
    );

    registry.clear_evicted_runtime_settings(thread_id);
    assert_eq!(registry.evicted_ephemeral(thread_id), None);
    assert!(registry.evicted_environments(thread_id).is_none());

    registry.save_evicted_runtime_settings(thread_id, environments, /*ephemeral*/ false);
    assert_eq!(registry.evicted_ephemeral(thread_id), Some(false));
}

#[test]
fn register_root_thread_indexes_root_path() {
    let registry = Arc::new(AgentRegistry::default());
    let root_thread_id = ThreadId::new();

    registry.register_root_thread(root_thread_id);

    assert_eq!(
        registry.agent_id_for_path(&AgentPath::root()),
        Some(root_thread_id)
    );
    assert_eq!(
        registry
            .agent_metadata_for_thread(root_thread_id)
            .and_then(|metadata| metadata.agent_path),
        Some(AgentPath::root())
    );

    let other_thread_id = ThreadId::new();
    registry.register_root_thread(other_thread_id);

    assert_eq!(
        registry.agent_id_for_path(&AgentPath::root()),
        Some(root_thread_id)
    );
    assert_eq!(
        registry
            .agent_metadata_for_thread(root_thread_id)
            .and_then(|metadata| metadata.agent_path),
        Some(AgentPath::root())
    );
    assert!(
        registry
            .agent_metadata_for_thread(other_thread_id)
            .is_none()
    );

    registry.release_spawned_thread(root_thread_id);
    assert_eq!(registry.agent_id_for_path(&AgentPath::root()), None);
    assert!(registry.agent_metadata_for_thread(root_thread_id).is_none());

    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("releasing the uncounted root should not consume a spawn slot");
    drop(reservation);
}

#[test]
fn lifecycle_survives_reregistering_thread_identity() {
    let registry = AgentRegistry::default();
    let thread_id = ThreadId::new();
    registry.register_root_thread(thread_id);
    let lifecycle = registry
        .agent_lifecycle(thread_id)
        .expect("root has a lifecycle");

    registry.register_root_thread(thread_id);
    assert!(Arc::ptr_eq(
        &lifecycle,
        &registry
            .agent_lifecycle(thread_id)
            .expect("root remains registered")
    ));

    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(thread_id),
        agent_path: Some(agent_path("/root/adopted")),
        ..Default::default()
    });
    assert!(Arc::ptr_eq(
        &lifecycle,
        &registry
            .agent_lifecycle(thread_id)
            .expect("agent remains registered")
    ));
}

#[test]
fn transferred_rollout_owner_requires_the_exact_live_registration() {
    let registry = Arc::new(AgentRegistry::default());
    let worker = ThreadId::new();
    let owner = RolloutOwner {
        session_id: ThreadId::new().into(),
        parent_thread_id: Some(ThreadId::new()),
    };
    let former = RolloutOwner {
        session_id: ThreadId::new().into(),
        parent_thread_id: None,
    };
    let transfer = TransferredRollout {
        registered: owner,
        original: former,
    };
    let lifecycle = Arc::new(AgentLifecycle::default());
    let register = |transfer| {
        registry
            .reserve_spawn_slot(/*max_threads*/ None)
            .expect("slot available")
            .commit_with_transfer(agent_metadata(worker), Arc::clone(&lifecycle), transfer);
    };
    register(Some(transfer));
    let saved = registry.check_rollout_owner(worker, owner, former).unwrap();
    assert_eq!(saved, Some(transfer));
    assert!(registry.check_rollout_owner(worker, owner, owner).is_ok());
    let changed_parent = RolloutOwner {
        parent_thread_id: Some(ThreadId::new()),
        ..owner
    };
    for (worker, registered, original) in [
        (ThreadId::new(), owner, former),
        (worker, changed_parent, former),
        (worker, owner, changed_parent),
        (worker, former, former),
        (
            worker,
            owner,
            RolloutOwner {
                parent_thread_id: owner.parent_thread_id,
                ..former
            },
        ),
    ] {
        assert!(
            registry
                .check_rollout_owner(worker, registered, original)
                .is_err()
        );
    }
    registry.release_spawned_thread(worker);
    register(None);
    assert!(registry.check_rollout_owner(worker, owner, former).is_err());
    assert!(
        registry
            .check_rollout_owner(worker, owner, changed_parent)
            .is_err()
    );
    registry.release_spawned_thread(worker);
    register(saved);
    assert_eq!(
        registry.check_rollout_owner(worker, owner, former).unwrap(),
        saved
    );
}

#[test]
fn transferred_lifecycle_preserves_completion_watcher_registration() {
    let original_registry = Arc::new(AgentRegistry::default());
    let destination_registry = Arc::new(AgentRegistry::default());
    let thread_id = ThreadId::new();
    original_registry.register_root_thread(thread_id);
    let lifecycle = original_registry
        .agent_lifecycle(thread_id)
        .expect("root has a lifecycle");
    let registration = lifecycle
        .try_start_completion_watcher()
        .expect("watcher starts");
    let terminal_status = AgentStatus::Completed(Some("finished before transfer".to_string()));
    lifecycle
        .remember_cold_terminal_status(terminal_status.clone(), /*visible_when_cold*/ false);

    destination_registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("destination has capacity")
        .commit_with_lifecycle(agent_metadata(thread_id), Arc::clone(&lifecycle));
    let transferred = destination_registry
        .agent_lifecycle(thread_id)
        .expect("transferred agent has a lifecycle");
    assert!(Arc::ptr_eq(&lifecycle, &transferred));
    assert!(transferred.completion_watcher_active());
    assert_eq!(
        transferred.cold_terminal_status(),
        Some(terminal_status.clone())
    );

    transferred.mark_visible_when_cold();
    destination_registry.release_spawned_thread(thread_id);
    original_registry
        .reserve_uncounted_spawn_slot()
        .commit_with_lifecycle(
            AgentMetadata {
                agent_id: Some(thread_id),
                agent_path: Some(AgentPath::root()),
                ..Default::default()
            },
            Arc::clone(&transferred),
        );
    let restored = original_registry
        .agent_lifecycle(thread_id)
        .expect("rollback restores original ownership");
    restored.clear_visible_when_cold();
    assert!(Arc::ptr_eq(&lifecycle, &restored));
    assert!(!restored.is_visible_when_cold());
    assert!(restored.completion_watcher_active());
    assert_eq!(restored.cold_terminal_status(), Some(terminal_status));
    restored.clear_cold_terminal_status();
    assert_eq!(transferred.cold_terminal_status(), None);

    drop(registration);
    assert!(!transferred.completion_watcher_active());
}

#[test]
fn registered_subtree_follows_current_parent_without_reloading_threads() {
    let registry = AgentRegistry::default();
    let root = ThreadId::new();
    let child = ThreadId::new();
    let grandchild = ThreadId::new();
    let unrelated = ThreadId::new();
    registry.register_root_thread(root);
    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(child),
        parent_thread_id: Some(root),
        ..Default::default()
    });
    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(grandchild),
        parent_thread_id: Some(child),
        ..Default::default()
    });
    registry.register_spawned_thread(agent_metadata(unrelated));
    assert_eq!(
        registry
            .registered_subtree_thread_ids(root)
            .into_iter()
            .collect::<HashSet<_>>(),
        HashSet::from([root, child, grandchild]),
    );

    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(child),
        parent_thread_id: Some(unrelated),
        ..Default::default()
    });
    assert_eq!(registry.registered_subtree_thread_ids(root), vec![root]);
    assert_eq!(
        registry
            .registered_subtree_thread_ids(unrelated)
            .into_iter()
            .collect::<HashSet<_>>(),
        HashSet::from([unrelated, child, grandchild]),
    );
}

#[test]
fn transferred_instructions_remain_available_until_reload_succeeds() {
    let registry = Arc::new(AgentRegistry::default());
    let thread_id = ThreadId::new();
    registry.register_spawned_thread(agent_metadata(thread_id));
    let instructions = SessionInstructions {
        user: Some(Instructions {
            text: "original user instructions".to_string(),
            source: None,
        }),
        thread: Some(Instructions {
            text: "original thread instructions".to_string(),
            source: None,
        }),
        ..Default::default()
    };
    registry.remember_evicted_instructions(thread_id, instructions.clone());
    registry.register_spawned_thread(agent_metadata(thread_id));

    for _ in 0..2 {
        let retained = registry
            .evicted_instructions(thread_id)
            .expect("failed reloads must retain the original instructions");
        assert_eq!(
            (retained.user, retained.thread),
            (instructions.user.clone(), instructions.thread.clone())
        );
    }

    registry.clear_evicted_instructions(thread_id);
    assert!(registry.evicted_instructions(thread_id).is_none());
}

#[test]
fn reserved_agent_path_is_released_when_spawn_fails() {
    let registry = Arc::new(AgentRegistry::default());
    let mut first = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve first slot");
    first
        .reserve_agent_path(&agent_path("/root/researcher"))
        .expect("reserve first path");
    drop(first);

    let mut second = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve second slot");
    second
        .reserve_agent_path(&agent_path("/root/researcher"))
        .expect("dropped reservation should free the path");
}

#[test]
fn committed_agent_path_is_indexed_until_release() {
    let registry = Arc::new(AgentRegistry::default());
    let thread_id = ThreadId::new();
    let mut reservation = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve slot");
    reservation
        .reserve_agent_path(&agent_path("/root/researcher"))
        .expect("reserve path");
    reservation.commit(AgentMetadata {
        agent_id: Some(thread_id),
        agent_path: Some(agent_path("/root/researcher")),
        ..Default::default()
    });

    assert_eq!(
        registry.agent_id_for_path(&agent_path("/root/researcher")),
        Some(thread_id)
    );
    assert_eq!(
        registry
            .agent_metadata_for_thread(thread_id)
            .and_then(|metadata| metadata.agent_path),
        Some(agent_path("/root/researcher"))
    );

    registry.release_spawned_thread(thread_id);
    assert_eq!(
        registry.agent_id_for_path(&agent_path("/root/researcher")),
        None
    );
    assert!(registry.agent_metadata_for_thread(thread_id).is_none());
}

#[test]
fn replacing_agent_metadata_updates_thread_identity_index() {
    let registry = AgentRegistry::default();
    let previous_thread_id = ThreadId::new();
    let current_thread_id = ThreadId::new();
    let path = agent_path("/root/researcher");

    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(previous_thread_id),
        agent_path: Some(path.clone()),
        ..Default::default()
    });
    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(current_thread_id),
        agent_path: Some(path.clone()),
        ..Default::default()
    });
    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(current_thread_id),
        agent_path: Some(path.clone()),
        agent_role: Some("researcher".to_string()),
        ..Default::default()
    });

    assert!(
        registry
            .agent_metadata_for_thread(previous_thread_id)
            .is_none()
    );
    assert_eq!(registry.agent_id_for_path(&path), Some(current_thread_id));
    assert_eq!(
        registry
            .agent_metadata_for_thread(current_thread_id)
            .map(|metadata| (metadata.agent_path, metadata.agent_role)),
        Some((Some(path), Some("researcher".to_string())))
    );

    registry.release_spawned_thread(previous_thread_id);
    assert_eq!(
        registry
            .agent_metadata_for_thread(current_thread_id)
            .and_then(|metadata| metadata.agent_id),
        Some(current_thread_id)
    );
}

#[test]
fn thread_identity_can_move_between_pathless_and_path_backed_metadata() {
    let registry = Arc::new(AgentRegistry::default());
    let thread_id = ThreadId::new();
    let path = agent_path("/root/researcher");
    let reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    reservation.commit(agent_metadata(thread_id));

    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(thread_id),
        agent_path: Some(path.clone()),
        ..Default::default()
    });

    assert_eq!(
        registry
            .agent_metadata_for_thread(thread_id)
            .map(|metadata| (metadata.agent_id, metadata.agent_path)),
        Some((Some(thread_id), Some(path.clone())))
    );
    assert_eq!(registry.agent_id_for_path(&path), Some(thread_id));

    registry.register_spawned_thread(agent_metadata(thread_id));

    assert_eq!(
        registry
            .agent_metadata_for_thread(thread_id)
            .map(|metadata| (metadata.agent_id, metadata.agent_path)),
        Some((Some(thread_id), None))
    );
    assert_eq!(registry.agent_id_for_path(&path), None);

    let mut path_reservation = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve path reuse slot");
    path_reservation
        .reserve_agent_path(&path)
        .expect("moving back to pathless metadata should release the old path");
    drop(path_reservation);

    registry.release_spawned_thread(thread_id);
    assert!(registry.agent_metadata_for_thread(thread_id).is_none());

    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("releasing the migrated agent should free its spawn slot");
    drop(reservation);
}

#[test]
fn thread_identity_can_move_between_agent_paths() {
    let registry = Arc::new(AgentRegistry::default());
    let thread_id = ThreadId::new();
    let previous_path = agent_path("/root/researcher");
    let current_path = agent_path("/root/reviewer");
    let mut reservation = registry.reserve_spawn_slot(Some(1)).expect("reserve slot");
    reservation
        .reserve_agent_path(&previous_path)
        .expect("reserve original path");
    reservation.commit(AgentMetadata {
        agent_id: Some(thread_id),
        agent_path: Some(previous_path.clone()),
        ..Default::default()
    });

    registry.register_spawned_thread(AgentMetadata {
        agent_id: Some(thread_id),
        agent_path: Some(current_path.clone()),
        agent_role: Some("reviewer".to_string()),
        ..Default::default()
    });

    assert_eq!(
        registry
            .agent_metadata_for_thread(thread_id)
            .map(|metadata| (metadata.agent_id, metadata.agent_path, metadata.agent_role)),
        Some((
            Some(thread_id),
            Some(current_path.clone()),
            Some("reviewer".to_string())
        ))
    );
    assert_eq!(registry.agent_id_for_path(&previous_path), None);
    assert_eq!(registry.agent_id_for_path(&current_path), Some(thread_id));

    let mut path_reservation = registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve path reuse slot");
    path_reservation
        .reserve_agent_path(&previous_path)
        .expect("moving to a different path should release the old path");
    drop(path_reservation);

    registry.release_spawned_thread(thread_id);
    assert_eq!(registry.agent_id_for_path(&current_path), None);
    assert!(registry.agent_metadata_for_thread(thread_id).is_none());

    let reservation = registry
        .reserve_spawn_slot(Some(1))
        .expect("releasing the migrated agent should free its spawn slot");
    drop(reservation);
}

#[test]
fn spawn_failure_context_distinguishes_registry_rejections() {
    let registry = Arc::new(AgentRegistry::default());
    let mut reservation = registry.reserve_spawn_slot(Some(1)).expect("first slot");
    let capacity_error = match registry.reserve_spawn_slot(Some(1)) {
        Ok(_) => panic!("registry limit should be enforced"),
        Err(err) => err,
    };
    let path = agent_path("/root/worker");
    reservation.reserve_agent_path(&path).expect("first path");
    let duplicate_error = reservation
        .reserve_agent_path(&path)
        .expect_err("duplicate path");
    let nickname_error = reservation
        .reserve_agent_nickname_with_preference(&[], /*preferred*/ None)
        .expect_err("empty nickname pool");
    assert_eq!(
        [capacity_error, duplicate_error, nickname_error].map(|err| err.agent_context()),
        [
            Some(AgentErrorContext::RegistryCapacity),
            Some(AgentErrorContext::DuplicatePath),
            Some(AgentErrorContext::NicknameUnavailable),
        ],
    );
}
