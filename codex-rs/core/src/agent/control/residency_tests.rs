use super::ThreadEvictionOutcome;
use super::ThreadEvictionPolicy;
use super::is_resident_session_source;
use crate::StartThreadOptions;
use crate::ThreadManager;
use crate::agent::LocalAgentControl;
use crate::agent::types::AgentMetadata;
use crate::codex_thread::CodexThread;
use crate::codex_thread::CodexThreadSettingsOverrides;
use crate::config::Config;
use crate::config::test_config;
use crate::context::ContextualUserFragment;
use crate::context::SubagentNotification;
use crate::session::SUBMISSION_CHANNEL_CAPACITY;
use crate::thread_manager::ThreadManagerState;
use codex_features::Feature;
use codex_login::CodexAuth;
use codex_protocol::AgentPath;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::models::ContentItem;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::Op;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadSettingsOverrides;
use codex_protocol::protocol::ThreadSource;
use codex_protocol::protocol::TurnAbortReason;
use codex_protocol::protocol::TurnAbortedEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use pretty_assertions::assert_eq;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tokio::time::timeout;

#[test]
fn goal_supervisor_helper_is_not_an_agent_resident() {
    let parent_thread_id = ThreadId::new();
    let worker_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: None,
    });
    let supervisor_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME.to_string()),
    });

    assert!(is_resident_session_source(&worker_source));
    assert!(!is_resident_session_source(&supervisor_source));
}

#[tokio::test]
async fn eviction_capture_fences_settings_and_environment_updates() {
    let mut config = test_config().await;
    let home = tempfile::tempdir().expect("temp home");
    config.codex_home = home.path().to_path_buf().try_into().unwrap();
    config.cwd = home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config))
        .await
        .expect("root");
    let _captured = root.thread.session.eviction_environment_snapshot().await;
    let error = root
        .thread
        .restore_thread_settings(CodexThreadSettingsOverrides {
            permission_profile: Some(PermissionProfile::read_only()),
            ..Default::default()
        })
        .await
        .expect_err("settings must not commit after capture");
    assert!(error.to_string().contains("session is shutting down"));
    let selection = root.thread.environment_selections().await.remove(0);
    assert!(
        root.thread
            .environment_failed(&selection, "owner denied".to_string())
            .await
            .is_err()
    );
    root.thread.shutdown_and_wait().await.expect("shutdown");
}

#[tokio::test]
async fn residency_slot_reservation_unloads_oldest_idle_v2_agent() {
    assert_residency_slot_unloads_oldest_idle_agent(MultiAgentVersion::V2).await;
}

#[tokio::test]
async fn residency_slot_reservation_unloads_oldest_idle_v1_agent() {
    assert_residency_slot_unloads_oldest_idle_agent(MultiAgentVersion::V1).await;
}

#[tokio::test]
async fn residency_skips_worker_with_busy_lifecycle() {
    for version in [MultiAgentVersion::V1, MultiAgentVersion::V2] {
        let mut config = test_config().await;
        let _ = config.features.enable(Feature::Collab);
        if version == MultiAgentVersion::V2 {
            let _ = config.features.enable(Feature::MultiAgentV2);
        } else {
            let _ = config.features.disable(Feature::MultiAgentV2);
        }
        config.agent_max_threads = Some(2);
        config.multi_agent_v2.max_concurrent_threads_per_session = 3;
        let temp_home = tempfile::tempdir().expect("create temp home");
        config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
        config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
        let manager = ThreadManager::with_models_provider_and_home_for_tests(
            CodexAuth::from_api_key("dummy"),
            config.model_provider.clone(),
            config.codex_home.to_path_buf(),
            Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
        );
        let root = manager
            .start_thread(StartThreadOptions::new(config.clone()))
            .await
            .expect("start root");
        let control = manager.agent_control();
        let state = control.runtime.upgrade().expect("live manager");
        let mut workers = Vec::new();
        for label in ["busy-lifecycle", "idle-lifecycle"] {
            let slot = control
                .reserve_agent_residency_slot(
                    &state,
                    &config,
                    version,
                    &control.runtime.admit_start().expect("admit residency work"),
                    ThreadId::new(),
                    /*protected_thread_id*/ None,
                )
                .await
                .expect("initial resident slot");
            let worker = spawn_subagent(
                &control,
                &state,
                config.clone(),
                root.thread_id,
                label,
                slot.thread_id,
            )
            .await;
            let registry_slot = control
                .runtime
                .registry
                .reserve_spawn_slot(/*max_threads*/ None)
                .expect("registry slot");
            registry_slot.commit(AgentMetadata {
                agent_id: Some(worker.thread_id),
                ..Default::default()
            });
            slot.commit();
            mark_thread_completed(worker.thread.as_ref()).await;
            workers.push(worker);
        }
        let lifecycle = control
            .runtime
            .registry
            .agent_lifecycle(workers[0].thread_id)
            .expect("first worker lifecycle");
        let transition = lifecycle.lock_transition().await;
        let replacement_slot = timeout(
            Duration::from_secs(5),
            control.reserve_agent_residency_slot(
                &state,
                &config,
                version,
                &control.runtime.admit_start().expect("admit residency work"),
                ThreadId::new(),
                /*protected_thread_id*/ None,
            ),
        )
        .await
        .expect("an unrelated worker's transition must not block eviction")
        .expect("second idle worker can be evicted");
        assert!(manager.get_thread(workers[0].thread_id).await.is_ok());
        assert!(manager.get_thread(workers[1].thread_id).await.is_err());
        drop(replacement_slot);
        drop(transition);
        manager
            .shutdown_all_threads_bounded(Duration::from_secs(5))
            .await;
    }
}

async fn assert_residency_slot_unloads_oldest_idle_agent(multi_agent_version: MultiAgentVersion) {
    let mut config = test_config().await;
    match multi_agent_version {
        MultiAgentVersion::V1 => {
            let _ = config.features.disable(Feature::MultiAgentV2);
            let _ = config.features.enable(Feature::Collab);
            config.agent_max_threads = Some(1);
        }
        MultiAgentVersion::V2 | MultiAgentVersion::V3 => {
            let _ = config.features.enable(Feature::MultiAgentV2);
            config.multi_agent_v2.max_concurrent_threads_per_session = 2;
        }
        MultiAgentVersion::Disabled => panic!("residency requires multi-agent support"),
    }
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control
        .runtime
        .upgrade()
        .expect("thread manager should be live");
    let membership = control.runtime.admit_start().expect("admit residency work");

    let first_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            multi_agent_version,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("first resident slot");
    let first = spawn_subagent(
        &control,
        &state,
        config.clone(),
        root.thread_id,
        "worker-1",
        first_slot.thread_id,
    )
    .await;
    first_slot.commit();
    mark_thread_completed(first.thread.as_ref()).await;

    // Public message submission must honor the same eviction gate as MAv2 sends.
    let eviction_gate = Arc::clone(&first.thread.residency_gate).write_owned().await;
    let communication = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::try_from("/root/worker_1").unwrap(),
        Vec::new(),
        "queued notice".into(),
        /*trigger_turn*/ false,
    );
    let delivery = first.thread.submit(Op::InterAgentCommunication {
        communication: communication.clone(),
        start_options: Default::default(),
    });
    tokio::pin!(delivery);
    assert!(futures::poll!(delivery.as_mut()).is_pending());
    // Only V2 routes injected agent messages to the mailbox. V1 appends them to history.
    let mut injected = Vec::new();
    let mut injection = None;
    if multi_agent_version == MultiAgentVersion::V2 {
        injected.extend((0..=SUBMISSION_CHANNEL_CAPACITY).map(|index| {
            let mut message = communication.clone();
            message.content = format!("injected notice {index}");
            message
        }));
        let mut batch = first.thread.inject_response_items(
            injected
                .iter()
                .map(InterAgentCommunication::to_model_input_item)
                .collect(),
        );
        assert!(futures::poll!(batch.as_mut()).is_pending());
        injection = Some(batch);
    }
    drop(eviction_gate);
    delivery.await.expect("submit after eviction gate releases");
    if let Some(mut injection) = injection {
        // Drain each accepted prefix while the batch yields, then attempt capacity eviction.
        loop {
            tokio::task::yield_now().await;
            tokio::task::consume_budget().await;
            if let std::task::Poll::Ready(result) = futures::poll!(injection.as_mut()) {
                result.expect("inject after eviction gate releases");
                break;
            }
            first
                .thread
                .update_thread_settings(ThreadSettingsOverrides::default())
                .await
                .expect("dispatch the accepted prefix");
            assert_eq!(
                state
                    .try_evict_v2_thread(
                        Arc::clone(&first.thread),
                        &membership,
                        ThreadEvictionPolicy::Standard,
                    )
                    .await
                    .unwrap(),
                ThreadEvictionOutcome::Busy,
            );
        }
    }
    first
        .thread
        .update_thread_settings(ThreadSettingsOverrides::default())
        .await
        .expect("dispatch queued notice before eviction");
    // Accepted mail holds this guard until dispatch, even though its sender has finished.
    let delivery_guard = control
        .runtime
        .pin_v2_residency(&first.thread)
        .await
        .expect("pin registered worker")
        .expect("both V1 and V2 workers must be pinned");
    let blocked_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            multi_agent_version,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await;
    assert!(matches!(
        blocked_slot
            .as_ref()
            .err()
            .map(codex_protocol::error::CodexErr::details),
        Some(CodexErrorDetails::AgentLimitReached { .. })
    ));
    assert!(manager.get_thread(first.thread_id).await.is_ok());
    drop(delivery_guard);

    // Passive progress observers must not cause the session to discard a running
    // hook. Explicit capacity pressure below still uses the standard eviction policy.
    first
        .thread
        .session
        .hooks()
        .schedule_async_task(std::future::pending());
    assert_eq!(
        manager
            .try_evict_v2_thread_with_policy(
                Arc::clone(&first.thread),
                ThreadEvictionPolicy::PreserveSessionState,
            )
            .await
            .unwrap(),
        ThreadEvictionOutcome::Busy,
    );

    let second_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            multi_agent_version,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("second resident slot should evict the first idle agent");
    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
    // A wake that began before eviction can still be looking up its routing options.
    let queue = &first.thread.session.input_queue;
    assert!(queue.pending_wake_options().await.is_none());
    let retained = first
        .thread
        .session
        .services
        .local_agent_runtime
        .mailboxes
        .take(first.thread_id, |_| true);
    let expected = std::iter::once(communication)
        .chain(injected)
        .map(Into::into)
        .collect::<Vec<_>>();
    assert_eq!(retained, expected);
    let second = spawn_subagent(
        &control,
        &state,
        config,
        root.thread_id,
        "worker-2",
        second_slot.thread_id,
    )
    .await;
    second_slot.commit();

    assert!(manager.get_thread(root.thread_id).await.is_ok());
    assert!(manager.get_thread(second.thread_id).await.is_ok());
}

#[tokio::test]
async fn interrupted_v2_agent_is_lost_after_residency_eviction() {
    let mut config = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control
        .runtime
        .upgrade()
        .expect("thread manager should be live");
    let membership = control.runtime.admit_start().expect("admit residency work");

    let first_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("first resident slot");
    let first = spawn_subagent(
        &control,
        &state,
        config.clone(),
        root.thread_id,
        "worker-1",
        first_slot.thread_id,
    )
    .await;
    first_slot.commit();
    mark_thread_interrupted(first.thread.as_ref()).await;

    let second_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            MultiAgentVersion::V2,
            &membership,
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("second resident slot should evict the first interrupted idle agent");
    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
    let second = spawn_subagent(
        &control,
        &state,
        config.clone(),
        root.thread_id,
        "worker-2",
        second_slot.thread_id,
    )
    .await;
    second_slot.commit();
    mark_thread_completed(second.thread.as_ref()).await;

    let err = control
        .ensure_v2_agent_loaded(config, first.thread_id, /*parent*/ None)
        .await
        .expect_err("evicted interrupted agent should stay lost");
    match err.details() {
        CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
        _ => panic!("expected ThreadNotFound, got {err:?}"),
    }

    assert!(manager.get_thread(root.thread_id).await.is_ok());
    assert!(manager.get_thread(second.thread_id).await.is_ok());
    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
}

#[tokio::test]
async fn pathless_v2_interrupted_watcher_does_not_block_residency_eviction() {
    let mut config = test_config().await;
    let _ = config.features.enable(Feature::MultiAgentV2);
    config.multi_agent_v2.max_concurrent_threads_per_session = 2;
    let temp_home = tempfile::tempdir().expect("create temp home");
    config.codex_home = temp_home.path().to_path_buf().try_into().unwrap();
    config.cwd = temp_home.path().to_path_buf().try_into().unwrap();
    let manager = ThreadManager::with_models_provider_and_home_for_tests(
        CodexAuth::from_api_key("dummy"),
        config.model_provider.clone(),
        config.codex_home.to_path_buf(),
        Arc::new(codex_exec_server::EnvironmentManager::default_for_tests()),
    );
    let root = manager
        .start_thread(StartThreadOptions::new(config.clone()))
        .await
        .expect("start root thread");
    let control = manager.agent_control();
    let state = control
        .runtime
        .upgrade()
        .expect("thread manager should be live");
    let source = pathless_thread_spawn_source(root.thread_id);
    let first_slot = control
        .reserve_agent_residency_slot(
            &state,
            &config,
            MultiAgentVersion::V2,
            &control.runtime.admit_start().expect("admit residency work"),
            ThreadId::new(),
            /*protected_thread_id*/ None,
        )
        .await
        .expect("first resident slot");
    let first = state
        .spawn_child_thread(
            StartThreadOptions {
                session_source: Some(source.clone()),
                reserved_thread_id: Some(first_slot.thread_id),
                thread_source: Some(ThreadSource::Subagent),
                ..StartThreadOptions::new(config.clone())
            },
            control.clone(),
            Some(root.thread_id),
            /*inherited_instructions*/ None,
            /*inherited_exec_policy*/ None,
            /*spawn_service_tier*/ None,
            Default::default(),
            Default::default(),
            /*fork_source_reservation*/ None,
        )
        .await
        .expect("spawn first pathless v2 agent");
    let registry_slot = control
        .runtime
        .registry
        .reserve_spawn_slot(/*max_threads*/ None)
        .expect("reserve first registry slot");
    registry_slot.commit(AgentMetadata {
        agent_id: Some(first.thread_id),
        ..Default::default()
    });
    first_slot.commit();
    state.notify_thread_created(first.thread_id);
    assert!(control.maybe_start_completion_watcher(
        first.thread_id,
        Some(source),
        first.thread_id.to_string(),
        /*child_agent_path*/ None,
    ));
    mark_thread_interrupted(first.thread.as_ref()).await;
    timeout(Duration::from_secs(5), async {
        while control.get_status(first.thread_id).await != crate::agent::AgentStatus::Interrupted {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first pathless v2 agent should become interrupted");

    let second_slot = timeout(
        Duration::from_secs(5),
        control.reserve_agent_residency_slot(
            &state,
            &config,
            MultiAgentVersion::V2,
            &control.runtime.admit_start().expect("admit residency work"),
            ThreadId::new(),
            /*protected_thread_id*/ None,
        ),
    )
    .await
    .expect("interrupted completion watcher should release residency eviction")
    .expect("second resident slot should evict the interrupted agent");
    drop(second_slot);

    match manager.get_thread(first.thread_id).await {
        Err(err) => match err.details() {
            CodexErrorDetails::ThreadNotFound(thread_id) => assert_eq!(*thread_id, first.thread_id),
            _ => panic!("expected evicted thread to be missing, got {err:?}"),
        },
        Ok(_) => panic!("expected evicted thread to be missing"),
    }
    let history = root.thread.session.clone_history().await;
    assert_eq!(subagent_notification_count(history.raw_items()), 1);
}

fn pathless_thread_spawn_source(parent_thread_id: ThreadId) -> SessionSource {
    SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: Some("explorer".to_string()),
    })
}

fn subagent_notification_count<'a>(
    history_items: impl IntoIterator<Item = &'a ResponseItem>,
) -> usize {
    history_items
        .into_iter()
        .filter(|item| {
            let ResponseItem::Message { role, content, .. } = item else {
                return false;
            };
            role == "user"
                && content.iter().any(|content_item| match content_item {
                    ContentItem::InputText { text } | ContentItem::OutputText { text, .. } => {
                        SubagentNotification::matches_text(text)
                    }
                    ContentItem::InputImage { .. } | ContentItem::InputAudio { .. } => false,
                })
        })
        .count()
}

async fn spawn_subagent(
    control: &LocalAgentControl,
    state: &Arc<ThreadManagerState>,
    config: Config,
    parent_thread_id: ThreadId,
    label: &str,
    thread_id: ThreadId,
) -> crate::thread_manager::NewThread {
    state
        .spawn_child_thread(
            crate::thread_manager::StartThreadOptions {
                session_source: Some(SessionSource::SubAgent(SubAgentSource::Other(
                    label.to_string(),
                ))),
                thread_source: Some(ThreadSource::Subagent),
                reserved_thread_id: Some(thread_id),
                ..crate::thread_manager::StartThreadOptions::new(config)
            },
            control.clone(),
            Some(parent_thread_id),
            /*inherited_instructions*/ None,
            /*inherited_exec_policy*/ None,
            /*spawn_service_tier*/ None,
            Default::default(),
            Default::default(),
            /*fork_source_reservation*/ None,
        )
        .await
        .expect("spawn subagent")
}

async fn mark_thread_completed(thread: &CodexThread) {
    let turn = thread.session.new_default_turn().await;
    thread
        .session
        .send_event(
            turn.as_ref(),
            EventMsg::TurnComplete(TurnCompleteEvent {
                root_turn_id: None,
                turn_id: turn.sub_id.clone(),
                client_turn_id: None,
                started_at: None,
                last_agent_message: Some("done".to_string()),
                error: None,
                completed_at: None,
                duration_ms: None,
                time_to_first_token_ms: None,
            }),
        )
        .await;
    clear_active_turn(thread).await;
}

async fn mark_thread_interrupted(thread: &CodexThread) {
    let turn = thread.session.new_default_turn().await;
    thread
        .session
        .send_event(
            turn.as_ref(),
            EventMsg::TurnAborted(TurnAbortedEvent {
                root_turn_id: None,
                turn_id: Some(turn.sub_id.clone()),
                client_turn_id: None,
                started_at: None,
                reason: TurnAbortReason::Interrupted,
                error: None,
                completed_at: None,
                duration_ms: None,
            }),
        )
        .await;
    clear_active_turn(thread).await;
}

async fn clear_active_turn(thread: &CodexThread) {
    // The fixture has no task runner to clear the turn after the terminal event.
    *thread.session.active_turn.lock().await = None;
}
