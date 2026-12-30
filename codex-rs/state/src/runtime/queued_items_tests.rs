use super::*;
use crate::migrations::QUEUE_MIGRATOR;
use crate::runtime::test_support::test_thread_metadata;
use crate::runtime::test_support::unique_temp_dir;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use sqlx::migrate::Migrator;
use std::borrow::Cow;

async fn runtime_with_thread() -> (Arc<StateRuntime>, ThreadId) {
    let home = unique_temp_dir();
    let runtime = StateRuntime::init(
        crate::SqliteConfig::new_for_testing(home.as_path().abs()),
        "test-provider".to_string(),
    )
    .await
    .expect("state runtime");
    let thread_id = ThreadId::new();
    let metadata = test_thread_metadata(home.as_path(), thread_id, home.clone());
    runtime.upsert_thread(&metadata).await.unwrap();
    (runtime, thread_id)
}

#[tokio::test]
async fn native_mail_acceptance_survives_reopen_and_never_enters_user_queue() {
    let (runtime, thread) = runtime_with_thread().await;
    let other = ThreadId::new();
    let queue = runtime.thread_queue();
    let (a, b) = tokio::join!(
        queue.accept_native_mail(thread, "first", "one", &[1; 32], "payload"),
        queue.accept_native_mail(thread, "first", "one", &[1; 32], "payload"),
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(
        queue
            .accept_native_mail(thread, "second", "two", &[2; 32], "payload")
            .await
            .unwrap()
            .is_none()
    );
    assert!(queue.list_page(thread, 0, 10).await.unwrap().is_empty());
    assert!(!queue.delete(thread, "first").await.unwrap());
    let config = runtime.sqlite().clone();
    drop(runtime);
    let reopened = StateRuntime::init(config, "test-provider".into())
        .await
        .unwrap();
    let queue = reopened.thread_queue();
    queue.confirm_native_mail(other, "first").await.unwrap();
    let pending = queue.pending_native_mail(thread).await.unwrap();
    assert_eq!(pending[0].0, "first");
    assert_eq!(pending[1].0, "second");
    queue.confirm_native_mail(thread, "first").await.unwrap();
    assert_eq!(
        queue
            .accept_native_mail(thread, "first", "retry", &[1; 32], "payload")
            .await
            .unwrap()
            .as_deref(),
        Some("one")
    );
    assert!(
        queue
            .accept_native_mail(thread, "first", "retry", &[3; 32], "other")
            .await
            .is_err()
    );
    assert_eq!(
        queue.pending_native_mail(thread).await.unwrap(),
        pending[1..]
    );
    queue.delete_thread_queue(thread).await.unwrap();
    assert!(queue.pending_native_mail(thread).await.unwrap().is_empty());
}

#[tokio::test]
async fn supervisor_errors_coalesce_only_while_unread_across_restart() {
    let (runtime, thread) = runtime_with_thread().await;
    let queue = runtime.thread_queue();
    let group = "0123456789abcdef01234567";
    let other = "0123456789abcdef01234568";
    let status = |group: &str, index: u8| NativeMail {
        message_id: format!("amsg_status_{group}_{index}"),
        submission_id: index.to_string(),
        fingerprint: [index; 32],
        payload: group.to_owned(),
    };
    let first = status(group, 1);
    let second = status(group, 2);
    let (a, b) = tokio::join!(
        queue.accept_supervisor_error(thread, &first, group, str::eq),
        queue.accept_supervisor_error(thread, &second, group, str::eq),
    );
    let (accepted, id) = match (a.unwrap(), b.unwrap()) {
        (None, Some(id)) => (first, id),
        (Some(id), None) => (second, id),
        _ => panic!("expected exactly one new notification"),
    };
    assert_eq!(id, accepted.submission_id);
    let config = runtime.sqlite().clone();
    drop(runtime);
    let db = StateRuntime::init(config, "test-provider".into())
        .await
        .unwrap();
    let queue = db.thread_queue();
    assert_eq!(
        queue
            .accept_supervisor_error(thread, &status(group, 3), group, str::eq)
            .await
            .unwrap(),
        Some(id)
    );
    assert_eq!(
        queue
            .accept_supervisor_error(thread, &status(other, 4), other, str::eq)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        queue
            .accept_supervisor_error(ThreadId::new(), &status(group, 5), group, str::eq)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        queue
            .accept_native_mail(
                thread,
                &format!("amsg_status_{group}_user"),
                "user",
                &[6; 32],
                "user"
            )
            .await
            .unwrap(),
        None
    );
    assert_eq!(queue.pending_native_mail(thread).await.unwrap().len(), 3);
    queue
        .confirm_native_mail(thread, &accepted.message_id)
        .await
        .unwrap();
    assert_eq!(
        queue
            .accept_supervisor_error(thread, &status(group, 7), group, str::eq)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        queue
            .accept_supervisor_error(thread, &accepted, group, str::eq)
            .await
            .unwrap(),
        Some(accepted.submission_id.clone())
    );
    let mut conflict = accepted;
    conflict.fingerprint = [0; 32];
    assert!(
        queue
            .accept_supervisor_error(thread, &conflict, group, str::eq)
            .await
            .is_err()
    );
    assert_eq!(queue.pending_native_mail(thread).await.unwrap().len(), 3);
}

#[tokio::test]
async fn conflicting_native_mail_rolls_back_the_entire_batch() {
    let (runtime, thread) = runtime_with_thread().await;
    let queue = runtime.thread_queue();
    let message = |index: u8| NativeMail {
        message_id: "same-id".into(),
        submission_id: index.to_string(),
        fingerprint: [index; 32],
        payload: index.to_string(),
    };
    assert!(
        queue
            .accept_native_mail_batch(thread, &[message(1), message(2)])
            .await
            .is_err()
    );
    assert!(queue.pending_native_mail(thread).await.unwrap().is_empty());
    assert_eq!(
        queue
            .accept_native_mail_batch(thread, &[message(2), message(2)])
            .await
            .unwrap(),
        vec![None, Some("2".into())]
    );
    assert_eq!(queue.pending_native_mail(thread).await.unwrap().len(), 1);
}

#[tokio::test]
async fn competing_runtimes_preserve_fifo_queue_order() {
    let (runtime, thread_id) = runtime_with_thread().await;
    let other = StateRuntime::init(runtime.sqlite().clone(), "test-provider".to_string())
        .await
        .unwrap();
    let queue = runtime.thread_queue();
    let other_queue = other.thread_queue();
    let (first, second) = tokio::join!(
        queue.enqueue(thread_id, r#"{"first":true}"#),
        other_queue.enqueue(thread_id, r#"{"second":true}"#),
    );
    let mut expected = vec![first.unwrap(), second.unwrap()];
    expected.sort_by(|first, second| first.id.cmp(&second.id));
    let mut actual = queue
        .list_page(thread_id, /*offset*/ 0, /*limit*/ 2)
        .await
        .unwrap();
    actual.sort_by(|first, second| first.id.cmp(&second.id));
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn migrating_existing_queue_backfills_thread_revisions() {
    let home = unique_temp_dir();
    tokio::fs::create_dir_all(&home).await.unwrap();
    let sqlite = crate::SqliteConfig::new_for_testing(home.as_path().abs());
    let queue_path = sqlite.queue_db_path();
    let old_queue_migrator = Migrator {
        migrations: Cow::Owned(vec![QUEUE_MIGRATOR.migrations[0].clone()]),
        ignore_missing: false,
        locking: true,
        no_tx: false,
        table_name: QUEUE_MIGRATOR.table_name.clone(),
        create_schemas: QUEUE_MIGRATOR.create_schemas.clone(),
    };
    let pool = sqlite.open_read_write_pool(&queue_path).await.unwrap();
    old_queue_migrator.run(&pool).await.unwrap();

    let thread_id = ThreadId::new();
    let queued = QueuedUserSubmissionRecord {
        id: Uuid::now_v7().to_string(),
        thread_id,
        payload: r#"{"existing":true}"#.to_string(),
    };
    sqlx::query(
        "INSERT INTO queued_items
         (id, thread_id, payload_json, queue_order, created_at_ms, updated_at_ms)
         VALUES (?, ?, ?, 0, 0, 0)",
    )
    .bind(&queued.id)
    .bind(thread_id.to_string())
    .bind(&queued.payload)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let runtime = StateRuntime::init(sqlite, "test-provider".to_string())
        .await
        .unwrap();
    let queue = runtime.thread_queue();
    assert_eq!(
        vec![(thread_id, 1)],
        queue
            .changes_since(/*revision*/ 0, &[thread_id])
            .await
            .unwrap()
    );
    assert_eq!(
        vec![queued],
        queue
            .list_page(thread_id, /*offset*/ 0, /*limit*/ 1)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn queue_revisions_identify_changed_threads_after_updates_and_deletions() {
    let (runtime, thread_id) = runtime_with_thread().await;
    let queue = runtime.thread_queue();
    let first = queue.enqueue(thread_id, r#"{"first":true}"#).await.unwrap();
    let first_revision = queue
        .changes_since(/*revision*/ 0, &[thread_id])
        .await
        .unwrap()[0]
        .1;
    queue
        .update(thread_id, &first.id, r#"{"updated":true}"#)
        .await
        .unwrap();
    let updated_revision = queue
        .changes_since(first_revision, &[thread_id])
        .await
        .unwrap()[0]
        .1;
    let other_thread_id = ThreadId::new();
    queue
        .enqueue(other_thread_id, r#"{"other":true}"#)
        .await
        .unwrap();
    let newly_loaded_changes = queue
        .changes_since(/*revision*/ 0, &[other_thread_id])
        .await
        .unwrap();
    assert_eq!(
        vec![(thread_id, updated_revision), newly_loaded_changes[0]],
        queue
            .changes_since(first_revision, &[thread_id, other_thread_id])
            .await
            .unwrap()
    );
    assert!(queue.delete(thread_id, &first.id).await.unwrap());
    assert!(
        queue
            .changes_since(updated_revision, &[thread_id])
            .await
            .unwrap()
            .iter()
            .any(|(changed_thread, _)| *changed_thread == thread_id)
    );
}

#[tokio::test]
async fn fifo_dispatch_preserves_edits_reordering_and_pagination() {
    let (runtime, thread_id) = runtime_with_thread().await;
    let queue = runtime.thread_queue();
    let first = queue.enqueue(thread_id, r#"{"n":1}"#).await.unwrap();
    let second = queue.enqueue(thread_id, r#"{"n":2}"#).await.unwrap();
    let third = queue.enqueue(thread_id, r#"{"n":3}"#).await.unwrap();

    let updated = queue
        .update(thread_id, &first.id, r#"{"n":"edited"}"#)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.id, updated.id);
    let error = queue
        .reorder(thread_id, std::slice::from_ref(&first.id))
        .await
        .unwrap_err();
    assert_eq!(
        std::io::ErrorKind::InvalidInput,
        error.downcast_ref::<std::io::Error>().unwrap().kind()
    );

    let ordered_ids = vec![third.id, first.id, second.id];
    queue.reorder(thread_id, &ordered_ids).await.unwrap();

    let items = queue
        .list_page(thread_id, /*offset*/ 0, /*limit*/ 3)
        .await
        .unwrap();
    let page = queue
        .list_page(thread_id, /*offset*/ 1, /*limit*/ 1)
        .await
        .unwrap();
    assert_eq!(vec![items[1].clone()], page);
    assert_eq!(r#"{"n":"edited"}"#, items[1].payload);

    for item in items {
        assert!(queue.delete(thread_id, &item.id).await.unwrap());
    }
    assert!(
        queue
            .list_page(thread_id, /*offset*/ 0, /*limit*/ 1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn queue_operations_cannot_mutate_another_threads_messages() {
    let (runtime, thread_id) = runtime_with_thread().await;
    let queue = runtime.thread_queue();
    let first = queue.enqueue(thread_id, r#"{"n":1}"#).await.unwrap();
    let other_thread_id = ThreadId::new();
    let other = queue.enqueue(other_thread_id, r#"{"n":2}"#).await.unwrap();
    let other_id = &other.id;

    assert_eq!(
        None,
        queue
            .update(thread_id, other_id, r#"{"n":3}"#)
            .await
            .unwrap()
    );
    assert!(!queue.delete(thread_id, other_id).await.unwrap());
    assert!(
        queue
            .reorder(thread_id, std::slice::from_ref(other_id))
            .await
            .is_err()
    );
    let (items, other_items) = tokio::join!(
        queue.list_page(thread_id, /*offset*/ 0, /*limit*/ 1),
        queue.list_page(other_thread_id, /*offset*/ 0, /*limit*/ 1),
    );
    assert_eq!(
        (vec![first], vec![other]),
        (items.unwrap(), other_items.unwrap())
    );
}

#[tokio::test]
async fn deleting_a_thread_removes_its_queue() {
    let (runtime, thread_id) = runtime_with_thread().await;
    runtime
        .thread_queue()
        .enqueue(thread_id, r#"{"n":1}"#)
        .await
        .unwrap();

    assert_eq!(1, runtime.delete_thread(thread_id).await.unwrap());
    assert!(
        runtime
            .thread_queue()
            .list_page(thread_id, /*offset*/ 0, /*limit*/ 1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn concurrent_inserts_enforce_the_queue_limit() {
    let (runtime, thread_id) = runtime_with_thread().await;
    let other = StateRuntime::init(runtime.sqlite().clone(), "test-provider".to_string())
        .await
        .unwrap();

    for _ in 0..MAX_QUEUE_ITEMS - 1 {
        runtime
            .thread_queue()
            .enqueue(thread_id, r#"{"n":1}"#)
            .await
            .unwrap();
    }
    let (first, second) = tokio::join!(
        runtime.thread_queue().enqueue(thread_id, r#"{"n":2}"#),
        other.thread_queue().enqueue(thread_id, r#"{"n":3}"#),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert_eq!(
        MAX_QUEUE_ITEMS,
        runtime
            .thread_queue()
            .list_page(thread_id, /*offset*/ 0, /*limit*/ MAX_QUEUE_ITEMS)
            .await
            .unwrap()
            .len()
    );
}
