use super::*;
use crate::InMemoryThreadStore;
use crate::ThreadPersistenceMetadata;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::SessionSource;
use pretty_assertions::assert_eq;

#[test]
fn append_failure_summary_distinguishes_transient_warnings_without_payloads() {
    let warning = RolloutItem::EventMsg(codex_protocol::protocol::EventMsg::Warning(
        codex_protocol::protocol::WarningEvent {
            message: "private failure detail".to_owned(),
        },
    ));
    let message = |role: &str| {
        RolloutItem::ResponseItem(
            ResponseItem::Message {
                id: None,
                role: role.to_owned(),
                content: vec![ContentItem::InputText {
                    text: "private conversation".to_owned(),
                }],
                phase: None,
                status: None,
                encrypted_content: None,
                internal_chat_message_metadata_passthrough: None,
            }
            .into(),
        )
    };
    assert_eq!(
        append_failure_summary(
            &[
                warning.clone(),
                warning,
                message("user"),
                message("private role")
            ],
            ThreadHistoryMode::Paginated
        ),
        (
            2,
            BTreeMap::from([
                ("event.warning".to_owned(), 2),
                ("response.message.user".to_owned(), 1),
                ("response.message.other".to_owned(), 1),
            ])
        )
    );
}

/// A store whose first metadata read is not yet visible after creation.
struct DelayedVisibilityStore {
    inner: InMemoryThreadStore,
    hide_first_read: AtomicBool,
}

macro_rules! delegate_store_methods {
    ($(fn $name:ident($param:ident: $params:ty) -> $result:ty;)*) => {
        $(fn $name(&self, $param: $params) -> ThreadStoreFuture<'_, $result> {
            ThreadStore::$name(&self.inner, $param)
        })*
    };
}

impl ThreadStore for DelayedVisibilityStore {
    fn model_ids(&self) -> crate::ThreadStoreResult<Arc<dyn codex_state::SessionModelIdStore>> {
        ThreadStore::model_ids(&self.inner)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    delegate_store_methods! {
        fn create_thread(params: CreateThreadParams) -> ();
        fn resume_thread(params: ResumeThreadParams) -> Arc<Vec<RolloutItem>>;
        fn append_items(params: AppendThreadItemsParams) -> ();
        fn flush_thread(thread_id: ThreadId) -> ();
        fn shutdown_thread(thread_id: ThreadId) -> ();
        fn discard_thread(thread_id: ThreadId) -> ();
        fn load_history(params: LoadThreadHistoryParams) -> StoredThreadHistory;
        fn read_thread_by_rollout_path(params: crate::ReadThreadByRolloutPathParams) -> StoredThread;
        fn list_threads(params: crate::ListThreadsParams) -> crate::ThreadPage;
        fn update_thread_metadata(params: UpdateThreadMetadataParams) -> Option<StoredThread>;
        fn archive_thread(params: crate::ArchiveThreadParams) -> ();
        fn unarchive_thread(params: crate::ArchiveThreadParams) -> StoredThread;
        fn delete_thread(params: crate::DeleteThreadParams) -> ();
    }

    fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        if self.hide_first_read.swap(false, Ordering::Relaxed) {
            return Box::pin(async move {
                Err(ThreadStoreError::ThreadNotFound {
                    thread_id: params.thread_id,
                })
            });
        }
        ThreadStore::read_thread(&self.inner, params)
    }

    fn persist_thread(
        &self,
        thread_id: ThreadId,
        context: PersistContext,
    ) -> ThreadStoreFuture<'_, ()> {
        ThreadStore::persist_thread(&self.inner, thread_id, context)
    }
}

#[tokio::test]
async fn non_local_creation_time_is_captured_without_decoding_the_thread_id() {
    let store = Arc::new(InMemoryThreadStore::default());
    let thread_id =
        ThreadId::from_string("00000000-0000-7000-8000-000000000001").expect("valid old UUIDv7");
    let before = Utc::now();
    let live = LiveThread::create(store, create_thread_params(thread_id))
        .await
        .expect("create thread");
    let created_at = live.created_at();
    assert!(created_at >= before);
    assert!(created_at <= Utc::now());
    assert_eq!(live.clone().created_at(), created_at);
}

#[tokio::test]
async fn non_local_creation_time_matches_a_delayed_store_before_and_after_persist() {
    let store = Arc::new(InMemoryThreadStore::default());
    let thread_id = ThreadId::new();
    let (started, release) = store.pause_next_creation().await;
    let task_store = Arc::clone(&store);
    let task = tokio::spawn(async move {
        LiveThread::create(task_store, create_thread_params(thread_id)).await
    });
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    release.notify_one();
    let live = task.await.expect("join create").expect("create thread");

    for materialize in [false, true] {
        if materialize {
            live.persist(PersistContext::Standard)
                .await
                .expect("persist thread");
        }
        let stored = ThreadStore::read_thread(
            store.as_ref(),
            ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            },
        )
        .await
        .expect("read thread");
        assert_eq!(live.created_at(), stored.created_at);
    }
}

#[tokio::test]
async fn unavailable_store_metadata_uses_fallback_without_overwriting_later_metadata() {
    let store = Arc::new(DelayedVisibilityStore {
        inner: InMemoryThreadStore::default(),
        hide_first_read: AtomicBool::new(true),
    });
    let thread_id = ThreadId::new();
    let (started, release) = store.inner.pause_next_creation().await;
    let task_store = Arc::clone(&store);
    let task = tokio::spawn(async move {
        LiveThread::create(task_store, create_thread_params(thread_id)).await
    });
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    release.notify_one();
    let live = task.await.expect("join create").expect("create thread");
    let stored = store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await
        .expect("metadata becomes visible");
    assert!(live.created_at() < stored.created_at);
    live.persist(PersistContext::Standard)
        .await
        .expect("persist thread");
    let after = store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: true,
            include_history: false,
        })
        .await
        .expect("read authoritative metadata");
    assert_eq!(after.created_at, stored.created_at);
}

#[tokio::test]
async fn preparation_keeps_deferred_metadata_unpublished_until_standard_persist() {
    let store = Arc::new(InMemoryThreadStore::default());
    let thread_id = ThreadId::new();
    let mut params = create_thread_params(thread_id);
    params.persistence_mode = ThreadPersistenceMode::Deferred;
    let live_thread = LiveThread::create(store.clone(), params)
        .await
        .expect("create deferred thread");
    let activity = RolloutItem::ResponseItem(
        ResponseItem::Message {
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "deferred activity".to_string(),
            }],
            phase: None,
            status: None,
            encrypted_content: None,
            internal_chat_message_metadata_passthrough: None,
        }
        .into(),
    );
    live_thread
        .append_items(&[activity])
        .await
        .expect("buffer deferred activity");
    assert_eq!(store.calls().await.update_thread_metadata, 0);

    live_thread
        .persist(PersistContext::ThreadPreparation)
        .await
        .expect("checkpoint deferred preparation");

    assert!(live_thread.is_persistence_deferred().await);
    let calls = store.calls().await;
    assert_eq!(calls.flush_thread, 1);
    assert_eq!(calls.persist_thread, 0);
    assert_eq!(calls.update_thread_metadata, 0);
    assert_eq!(calls.touch_root_thread_recency, 0);

    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("explicitly persist deferred thread");

    assert!(!live_thread.is_persistence_deferred().await);
    let calls = store.calls().await;
    assert_eq!(calls.persist_thread, 1);
    assert_eq!(calls.update_thread_metadata, 1);
    assert_eq!(calls.touch_root_thread_recency, 1);
}

#[tokio::test]
async fn retains_debounced_and_failed_root_recency_touches() {
    let store = Arc::new(InMemoryThreadStore::default());
    store
        .queue_root_recency_touch_results([Ok(Some(Duration::from_secs(60 * 60)))])
        .await;
    let (blocked_touch_started, blocked_touch_release) = store
        .queue_blocked_root_recency_touch(Ok(Some(Duration::from_secs(60 * 60))))
        .await;
    store
        .queue_root_recency_touch_results([
            Err(ThreadStoreError::Internal {
                message: "injected root recency failure".to_string(),
            }),
            Ok(Some(Duration::from_secs(60 * 60))),
        ])
        .await;
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(store.clone(), create_thread_params(thread_id))
        .await
        .expect("live thread should be created");
    let activity = RolloutItem::ResponseItem(
        ResponseItem::Message {
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: "descendant activity".to_string(),
            }],
            phase: None,
            status: None,
            encrypted_content: None,
            internal_chat_message_metadata_passthrough: None,
        }
        .into(),
    );

    live_thread
        .append_items(std::slice::from_ref(&activity))
        .await
        .expect("first activity should persist and touch root recency");
    live_thread
        .append_items(std::slice::from_ref(&activity))
        .await
        .expect("second activity should remain pending during debounce");
    assert_eq!(store.calls().await.touch_root_thread_recency, 1);
    assert!(
        live_thread
            .root_recency_touch_state
            .lock()
            .await
            .has_pending_activity()
    );

    live_thread
        .root_recency_touch_state
        .lock()
        .await
        .next_attempt = Some(Instant::now());
    let cancelled_flush = tokio::spawn({
        let live_thread = live_thread.clone();
        async move { live_thread.flush().await }
    });
    blocked_touch_started.notified().await;
    cancelled_flush.abort();
    assert!(
        cancelled_flush
            .await
            .expect_err("flush should be cancelled")
            .is_cancelled()
    );
    drop(blocked_touch_release);
    assert_eq!(store.calls().await.touch_root_thread_recency, 2);
    assert!(
        live_thread
            .root_recency_touch_state
            .lock()
            .await
            .has_pending_activity()
    );

    live_thread
        .flush()
        .await
        .expect("failed root recency touch should remain best effort");
    assert_eq!(store.calls().await.touch_root_thread_recency, 3);
    assert!(
        live_thread
            .root_recency_touch_state
            .lock()
            .await
            .has_pending_activity()
    );

    live_thread
        .shutdown()
        .await
        .expect("shutdown should retry the failed root recency touch");
    assert_eq!(store.calls().await.touch_root_thread_recency, 4);
    assert!(
        !live_thread
            .root_recency_touch_state
            .lock()
            .await
            .has_pending_activity()
    );
}

fn create_thread_params(thread_id: ThreadId) -> CreateThreadParams {
    CreateThreadParams {
        last_inherited_turn_id: None,
        attached_thread: false,
        creator_user_id: None,
        creator_account_id: None,
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        parent_thread_id: None,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "test_originator".to_string(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode: ThreadHistoryMode::Legacy,
        history_base: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        persistence_mode: ThreadPersistenceMode::Durable,
        initial_rollout_ordinal: 0,
        initial_window_id: codex_protocol::ContextWindowId::Text(uuid::Uuid::now_v7().to_string()),
        runtime_workspace_roots: None,
        metadata: ThreadPersistenceMetadata {
            cwd: None,
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
            rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
        },
    }
}
