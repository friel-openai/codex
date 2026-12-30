//! Writer ownership across shutdown and reopen.

use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
async fn late_appends_cannot_use_a_reopened_paginated_writer() {
    let home = TempDir::new().unwrap();
    let config = test_config(home.path());
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .unwrap();
    let store = Arc::new(LocalThreadStore::new(config, Some(runtime)));
    let thread_id = ThreadId::new();
    let mut params = create_thread_params(thread_id);
    params.history_mode = ThreadHistoryMode::Paginated;
    let mut live = LiveThread::create(store.clone(), params).await.unwrap();
    live.persist(PersistContext::Standard).await.unwrap();
    let path = live.local_rollout_path().await.unwrap().unwrap();
    live.append_items(&[response_user_message_item("initial")])
        .await
        .unwrap();

    // A supervisor can keep a clone after an idle parent exits. Exercise both
    // a newly created parent and a resumed parent without relying on timer timing.
    for message in ["first reopen", "second reopen"] {
        let stale = live.clone();
        live.shutdown().await.unwrap();
        let warning =
            RolloutItem::EventMsg(EventMsg::Warning(codex_protocol::protocol::WarningEvent {
                message: "retry".to_string(),
            }));
        assert!(matches!(
            stale.append_items(&[warning]).await,
            Err(ThreadStoreError::ThreadNotFound { thread_id: missing }) if missing == thread_id
        ));
        (live, _) = LiveThread::resume(
            store.clone(),
            ThreadHistoryMode::Paginated,
            ResumeThreadParams {
                thread_id,
                rollout_path: Some(path.clone()),
                history: None,
                history_revision: None,
                include_archived: false,
                metadata: thread_metadata(),
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            stale
                .append_items(&[response_user_message_item("late")])
                .await,
            Err(ThreadStoreError::Conflict { .. })
        ));
        live.append_items(&[response_user_message_item(message)])
            .await
            .unwrap();
    }
    live.shutdown().await.unwrap();
    let (items, _, _) = RolloutRecorder::load_rollout_items(&path).await.unwrap();
    let responses = items
        .into_iter()
        .filter(|item| matches!(item, RolloutItem::ResponseItem(_)))
        .collect::<Vec<_>>();
    assert_eq!(
        serde_json::json!(responses),
        serde_json::json!([
            response_user_message_item("initial"),
            response_user_message_item("first reopen"),
            response_user_message_item("second reopen"),
        ])
    );
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_releases_writer_after_metadata_sync_failure() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let runtime = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("state db should initialize");
    let store = LocalThreadStore::new(config, Some(runtime.clone()));
    let thread_id = ThreadId::default();
    store
        .create_thread(create_thread_params(thread_id))
        .await
        .expect("create live thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist live thread");

    let locks = Arc::new(WriterLockCoordinator::new(home.path()));
    assert!(
        matches!(locks.acquire(thread_id), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    // Closing the metadata database leaves rollout IO intact but makes synchronization fail.
    runtime.close().await;

    let error = store
        .shutdown_thread(thread_id)
        .await
        .expect_err("shutdown must return the metadata synchronization error");
    assert!(
        matches!(error, ThreadStoreError::Internal { message } if message.starts_with(&format!("failed to read thread metadata for {thread_id}:")))
    );
    assert!(!store.live_recorders.lock().await.contains_key(&thread_id));
    let _writer_lock = locks
        .acquire(thread_id)
        .expect("shutdown must release cross-process writer ownership before returning");
}
