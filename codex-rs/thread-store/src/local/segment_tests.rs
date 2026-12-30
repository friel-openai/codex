use codex_app_server_protocol::ThreadHistoryBuilder;
use codex_protocol::SegmentId;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::Settings;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use codex_protocol::protocol::WorldStateItem;
use codex_protocol::user_input::UserInput;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::CompactedItem;
use codex_rollout::RolloutImageMode;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
use codex_rollout::WriterLockCoordinator;
use codex_utils_absolute_path::AbsolutePathBuf;
use pretty_assertions::assert_eq;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use super::super::LocalThreadStore;
use super::super::projection_rebuild::PROJECTION_REBUILD_CRASH_BOUNDARY_ENV;
use super::super::projection_rebuild::PROJECTION_REBUILD_CRASH_EXIT_CODE;
use super::super::projection_rebuild::PROJECTION_REBUILD_CRASH_THREAD_ENV;
use super::super::projection_rebuild::inject_projection_rebuild_pause;
use super::super::test_support::test_config;
use super::SEGMENT_ROTATION_CRASH_BOUNDARY_ENV;
use super::SEGMENT_ROTATION_CRASH_EXIT_CODE;
use super::SEGMENT_ROTATION_CRASH_THREAD_ENV;
use super::inject_checkpoint_persistence_pause;
use super::inject_next_segment_durability_failure;
use super::inject_next_segment_precommit_failure;
use super::inject_next_segment_reopen_failure;
use super::install_immutable_segment;
use super::snapshot_segment_id;
use super::stabilize_rollout_reference;
use crate::AppendThreadItemsParams;
use crate::CreateThreadParams;
use crate::ForkBoundary;
use crate::FreezeRolloutSegmentParams;
use crate::LiveThread;
use crate::LoadThreadHistoryParams;
use crate::PersistContext;
use crate::PrepareForkParams;
use crate::ResumeThreadParams;
use crate::SegmentCheckpointPersistenceOutcome;
use crate::ThreadPersistenceMetadata;
use crate::ThreadPersistenceMode;
use crate::ThreadStore;
use crate::ThreadStoreError;

#[tokio::test]
async fn fork_seeds_model_ids_from_resolved_inherited_prefix() {
    let home = TempDir::new().unwrap();
    let store = state_backed_store(home.path()).await;
    let parent = ThreadId::new();
    store
        .create_thread(create_params(parent, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    let inherited: RolloutItem = serde_json::from_value(serde_json::json!({
        "type": "response_item",
        "payload": {"type": "message", "role": "assistant", "content": [],
                    "id": "inherited", "id_allocation": {"salt": "item", "ordinal": 24, "value": 3}}
    }))
    .unwrap();
    store
        .append_items(AppendThreadItemsParams {
            thread_id: parent,
            items: vec![inherited],
        })
        .await
        .unwrap();
    let frozen = store
        .freeze_thread_segment(parent, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .unwrap();
    let child = ThreadId::new();
    let mut params = create_params(child, ThreadHistoryMode::Paginated);
    params.forked_from_id = Some(parent);
    params.history_base = frozen.history_base;
    params.initial_rollout_ordinal = frozen.next_rollout_ordinal.unwrap_or_default();
    params.initial_window_id = serde_json::from_value(serde_json::json!({
        "salt": "window", "ordinal": 0, "value": 5
    }))
    .unwrap();
    store
        .create_thread(params)
        .await
        .expect("create child from frozen prefix");
    assert_eq!(*store.live_writer_locks.lock(child).await, 25);
}

#[tokio::test]
async fn native_snapshot_reference_matches_the_persisted_immutable_identity() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), None);
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create native thread");
    append_canonical_message(&store, thread_id, "native snapshot").await;
    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze native snapshot");

    let resolved = codex_rollout::resolve_rollout_reference_path(home.path(), &frozen.reference)
        .await
        .expect("resolve the snapshot's compatibility reference");
    assert_eq!(resolved, frozen.reference.rollout_path);
    let metadata = codex_rollout::read_session_meta_line(&resolved)
        .await
        .expect("read metadata");
    assert_eq!(frozen.reference.segment_id, metadata.meta.segment_id);
    assert_eq!(
        frozen.reference.rollout_id,
        frozen.history_base.map(|base| base.thread_id)
    );
    let history = codex_rollout::materialize_rollout_items(home.path(), &resolved)
        .await
        .expect("materialize native snapshot");
    assert!(has_canonical_message(&history, "native snapshot"));
}

#[tokio::test]
async fn durable_live_thread_can_freeze_before_its_first_append() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(test_config(home.path()), None));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create durable thread");
    let path = live_thread
        .local_rollout_path()
        .await
        .expect("read path")
        .expect("local path");
    assert!(!path.exists(), "creation defers the initial file write");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze before first append");
    let metadata = codex_rollout::read_session_meta_line(&frozen.reference.rollout_path)
        .await
        .expect("read frozen metadata");
    assert_eq!(metadata.meta.id, thread_id);

    tokio::fs::remove_file(&path)
        .await
        .expect("simulate lost active file");
    assert!(
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
            .await
            .is_err(),
        "a previously materialized missing file must not be recreated"
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn deferred_live_thread_stays_pathless_until_freeze_materializes_its_canonical_journal() {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let sqlite = config.sqlite.clone();
    let runtime =
        codex_state::StateRuntime::init(sqlite.clone(), config.default_model_provider_id.clone())
            .await
            .expect("initialize state db");
    let store = Arc::new(LocalThreadStore::new(config, Some(runtime.clone())));
    let thread_id = ThreadId::default();
    let mut params = create_params(thread_id, ThreadHistoryMode::Legacy);
    params.persistence_mode = ThreadPersistenceMode::Deferred;
    let live_thread = LiveThread::create(store.clone(), params)
        .await
        .expect("create deferred live thread");
    let clone = live_thread.clone();
    let stable_path = live_thread
        .local_rollout_path()
        .await
        .expect("read rollout path")
        .expect("local rollout path");

    live_thread
        .append_items(&[user_message_item("ephemeral prefix")])
        .await
        .expect("append deferred item");
    clone.flush().await.expect("flush deferred thread");
    assert!(
        !tokio::fs::try_exists(stable_path.as_path())
            .await
            .expect("check deferred rollout path"),
        "append and flush must leave a deferred rollout pathless"
    );
    assert_eq!(
        runtime
            .get_thread(thread_id)
            .await
            .expect("read deferred metadata"),
        None,
        "deferred append and flush must not write thread metadata"
    );
    let history_pool = codex_state::open_thread_history_db(&sqlite)
        .await
        .expect("open thread history db");
    let projection_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(thread_id.to_string())
    .fetch_one(&history_pool)
    .await
    .expect("count projection state");
    assert_eq!(projection_count, 0);

    let frozen = clone
        .freeze_local_segment(FreezeRolloutSegmentParams::rotate(vec![user_message_item(
            "replacement suffix",
        )]))
        .await
        .expect("freeze deferred thread")
        .expect("local frozen segment");
    assert!(
        tokio::fs::try_exists(stable_path.as_path())
            .await
            .expect("check stable rollout")
    );
    assert!(
        runtime
            .get_thread(thread_id)
            .await
            .expect("read materialized metadata")
            .is_some(),
        "freeze must make deferred metadata durable"
    );
    let immutable_items =
        RolloutRecorder::load_rollout_items(frozen.reference.rollout_path.as_path())
            .await
            .expect("load immutable segment")
            .0;
    assert!(matches!(
        immutable_items.first(),
        Some(RolloutItem::SessionMeta(_))
    ));
    assert!(has_message(&immutable_items, "ephemeral prefix"));
    let mut segment_entries = tokio::fs::read_dir(
        frozen
            .reference
            .rollout_path
            .parent()
            .expect("segment directory"),
    )
    .await
    .expect("read segment directory");
    let mut segment_file_count = 0;
    while segment_entries
        .next_entry()
        .await
        .expect("read segment entry")
        .is_some()
    {
        segment_file_count += 1;
    }
    assert_eq!(segment_file_count, 1);

    let replacement_items = RolloutRecorder::load_rollout_items(stable_path.as_path())
        .await
        .expect("load replacement rollout")
        .0;
    assert!(matches!(
        replacement_items.as_slice(),
        [
            RolloutItem::SessionMeta(_),
            RolloutItem::RolloutReference(_),
            RolloutItem::EventMsg { event: EventMsg::UserMessage(UserMessageEvent { message, .. }), .. }
        ] if message == "replacement suffix"
    ));

    let logical_items =
        codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
            .await
            .expect("materialize reference-backed rollout");
    assert!(has_message(&logical_items, "ephemeral prefix"));
    assert!(has_message(&logical_items, "replacement suffix"));

    live_thread
        .append_items(&[user_message_item("durable append")])
        .await
        .expect("append after freeze");
    live_thread.flush().await.expect("flush after freeze");
    let logical_items =
        codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
            .await
            .expect("materialize durable continuation");
    assert!(has_message(&logical_items, "durable append"));
}

#[tokio::test]
async fn live_freeze_installs_immutable_prefix_and_isolates_later_appends() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist session metadata");
    append_message(&store, thread_id, "before freeze").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let source_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read source prefix");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze live segment");
    assert_eq!(frozen.history_mode, ThreadHistoryMode::Legacy);
    assert_eq!(frozen.next_rollout_ordinal, None);
    assert!(
        tokio::fs::try_exists(frozen.reference.rollout_path.as_path())
            .await
            .expect("check immutable segment")
    );
    assert_eq!(
        tokio::fs::read(frozen.reference.rollout_path.as_path())
            .await
            .expect("read immutable prefix"),
        source_bytes
    );

    append_message(&store, thread_id, "after freeze").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let immutable_items =
        RolloutRecorder::load_rollout_items(frozen.reference.rollout_path.as_path())
            .await
            .expect("read immutable segment")
            .0;
    assert!(has_message(&immutable_items, "before freeze"));
    assert!(!has_message(&immutable_items, "after freeze"));

    let live_path = store.live_rollout_path(thread_id).await.expect("live path");
    assert_eq!(live_path, stable_path);
    let replacement_meta = codex_rollout::read_session_meta_line(live_path.as_path())
        .await
        .expect("read replacement metadata");
    assert_eq!(replacement_meta.meta.id, thread_id);
    assert_ne!(
        replacement_meta.meta.segment_id,
        frozen.source_session_meta.meta.segment_id
    );
    let logical_items = codex_rollout::materialize_rollout_items(home.path(), live_path.as_path())
        .await
        .expect("materialize logical history");
    assert!(has_message(&logical_items, "before freeze"));
    assert!(has_message(&logical_items, "after freeze"));
}

#[tokio::test]
async fn uncertified_checkpoint_is_rejected_without_changing_rollout() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(
        test_config(home.path()),
        /*state_db*/ None,
    ));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create live thread");
    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("persist live thread");
    live_thread
        .append_items(&[user_message_item("stable source")])
        .await
        .expect("append source history");
    live_thread.flush().await.expect("flush source history");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let before = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read stable rollout");

    let outcome = live_thread
        .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate(vec![user_message_item(
            "uncertified replacement",
        )]))
        .await;

    assert!(matches!(
        outcome,
        SegmentCheckpointPersistenceOutcome::NotCommitted {
            error: ThreadStoreError::InvalidRequest { .. }
        }
    ));
    let after = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read unchanged rollout");
    assert_eq!(after, before);
}

#[tokio::test]
async fn committed_checkpoint_reopen_failure_recovers_without_duplicate_replacement() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(
        test_config(home.path()),
        /*state_db*/ None,
    ));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create live thread");
    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("persist live thread");
    live_thread
        .append_items(&[user_message_item("before checkpoint")])
        .await
        .expect("append source history");
    live_thread.flush().await.expect("flush source history");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");

    inject_next_segment_reopen_failure(thread_id);
    let outcome = live_thread
        .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
            certified_checkpoint("checkpoint replacement"),
        ))
        .await;
    assert!(matches!(
        outcome,
        SegmentCheckpointPersistenceOutcome::Committed
    ));

    live_thread
        .append_items(&[user_message_item("after checkpoint")])
        .await
        .expect("lazy recorder recovery must permit the next append");
    live_thread.flush().await.expect("flush recovered writer");
    let items = RolloutRecorder::load_rollout_items(stable_path.as_path())
        .await
        .expect("read checkpoint rollout")
        .0;
    assert_eq!(compaction_count(&items, "checkpoint replacement"), 1);
    assert!(has_message(&items, "after checkpoint"));
}

#[tokio::test]
async fn paginated_checkpoint_and_recovered_writer_preserve_image_mode_and_owner() {
    let image = |url: &str| ResponseItem::Message {
        id: None,
        role: "user".to_string(),
        content: vec![ContentItem::InputImage {
            image: codex_protocol::models::ImageReference::Inline {
                image_url: Arc::from(url),
            },
            detail: None,
        }],
        phase: None,
        status: None,
        encrypted_content: None,
        internal_chat_message_metadata_passthrough: None,
    };
    for (mode, fallback) in [
        (RolloutImageMode::BlobReferences, false),
        (RolloutImageMode::BlobReferences, true),
        (RolloutImageMode::Inline, false),
    ] {
        let home = TempDir::new().unwrap();
        let store = Arc::new(state_backed_store(home.path()).await);
        let thread_id = ThreadId::new();
        let mut params = create_params(thread_id, ThreadHistoryMode::Paginated);
        params.session_id = ThreadId::new().into();
        let session_id = params.session_id;
        params.metadata.rollout_image_mode = mode;
        let live = LiveThread::create(store.clone(), params).await.unwrap();
        live.persist(PersistContext::Standard).await.unwrap();
        append_canonical_message(&store, thread_id, "source").await;
        let path = store.live_rollout_path(thread_id).await.unwrap();
        if fallback {
            inject_next_segment_precommit_failure(thread_id);
        } else {
            inject_next_segment_reopen_failure(thread_id);
        }
        let checkpoint_url = "data:image/png;base64,aW1hZ2U=";
        let next_url = "data:image/png;base64,aGVsbG8=";
        let outcome = live
            .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
                certified_checkpoint_with_item("checkpoint", Some(image(checkpoint_url))),
            ))
            .await;
        assert!(matches!(
            outcome,
            SegmentCheckpointPersistenceOutcome::Committed
        ));
        live.append_items(&[RolloutItem::ResponseItem(image(next_url).into())])
            .await
            .unwrap();
        live.flush().await.unwrap();

        let header = codex_rollout::read_session_meta_line(&path).await.unwrap().meta;
        assert_eq!((header.session_id, header.id), (session_id, thread_id));
        assert_eq!(header.history_base.is_none(), fallback);
        let raw = std::fs::read_to_string(&path).unwrap();
        let (items, _, errors) = RolloutRecorder::load_rollout_items(&path).await.unwrap();
        assert_eq!(errors, 0);
        let hydrated = serde_json::to_string(&items).unwrap();
        for url in [checkpoint_url, next_url] {
            assert_eq!(raw.contains(url), mode.is_inline());
            assert!(hydrated.contains(url));
        }
    }
}

#[tokio::test]
async fn precommit_rotation_failure_atomically_appends_the_checkpoint_once() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(
        test_config(home.path()),
        /*state_db*/ None,
    ));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create live thread");
    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("persist live thread");
    live_thread
        .append_items(&[user_message_item("before fallback")])
        .await
        .expect("append source history");
    live_thread.flush().await.expect("flush source history");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");

    inject_next_segment_precommit_failure(thread_id);
    let outcome = live_thread
        .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
            certified_checkpoint("atomic fallback checkpoint"),
        ))
        .await;
    assert!(matches!(
        outcome,
        SegmentCheckpointPersistenceOutcome::Committed
    ));
    live_thread
        .append_items(&[user_message_item("after fallback")])
        .await
        .expect("append after atomic fallback");
    live_thread.flush().await.expect("flush recovered writer");
    let items = RolloutRecorder::load_rollout_items(stable_path.as_path())
        .await
        .expect("read fallback rollout")
        .0;
    assert_eq!(compaction_count(&items, "atomic fallback checkpoint"), 1);
    assert!(has_message(&items, "before fallback"));
    assert!(has_message(&items, "after fallback"));
    assert!(
        !items
            .iter()
            .any(|item| matches!(item, RolloutItem::RolloutReference(_))),
        "precommit fallback must leave the active rollout unsegmented"
    );
}

#[tokio::test]
async fn cancelling_checkpoint_caller_does_not_cancel_checkpoint_persistence() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(
        test_config(home.path()),
        /*state_db*/ None,
    ));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create live thread");
    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("persist live thread");
    live_thread
        .append_items(&[user_message_item("before cancelled caller")])
        .await
        .expect("append source history");
    live_thread.flush().await.expect("flush source history");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");

    let pause = inject_checkpoint_persistence_pause(thread_id);
    let checkpoint_owner = live_thread.clone();
    let caller = tokio::spawn(async move {
        checkpoint_owner
            .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
                certified_checkpoint("checkpoint after caller cancellation"),
            ))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("checkpoint persistence owner must acquire its reservation");
    caller.abort();
    let _ = caller.await;
    pause.release.notify_one();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let items = RolloutRecorder::load_rollout_items(stable_path.as_path())
                .await
                .expect("read active rollout while waiting for checkpoint")
                .0;
            if compaction_count(&items, "checkpoint after caller cancellation") == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached checkpoint owner must finish after caller cancellation");

    live_thread
        .append_items(&[user_message_item("after cancelled caller")])
        .await
        .expect("append after detached checkpoint owner completes");
    live_thread.flush().await.expect("flush recovered writer");
    let items = RolloutRecorder::load_rollout_items(stable_path.as_path())
        .await
        .expect("read checkpoint rollout")
        .0;
    assert_eq!(
        compaction_count(&items, "checkpoint after caller cancellation"),
        1
    );
    assert!(has_message(&items, "after cancelled caller"));
}

#[tokio::test]
async fn indeterminate_checkpoint_fences_later_persistence_without_duplicate_replacement() {
    let home = TempDir::new().expect("temp dir");
    let store = Arc::new(LocalThreadStore::new(
        test_config(home.path()),
        /*state_db*/ None,
    ));
    let thread_id = ThreadId::new();
    let live_thread = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Legacy),
    )
    .await
    .expect("create live thread");
    live_thread
        .persist(PersistContext::Standard)
        .await
        .expect("persist live thread");
    live_thread
        .append_items(&[user_message_item("before indeterminate checkpoint")])
        .await
        .expect("append source history");
    live_thread.flush().await.expect("flush source history");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");

    inject_next_segment_durability_failure(thread_id);
    let outcome = live_thread
        .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
            certified_checkpoint("indeterminate replacement"),
        ))
        .await;
    assert!(matches!(
        outcome,
        SegmentCheckpointPersistenceOutcome::Indeterminate { .. }
    ));
    let error = live_thread
        .append_items(&[user_message_item("must not append")])
        .await
        .expect_err("indeterminate checkpoint must fence later persistence");
    assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    let items = RolloutRecorder::load_rollout_items(stable_path.as_path())
        .await
        .expect("read indeterminate checkpoint rollout")
        .0;
    assert_eq!(compaction_count(&items, "indeterminate replacement"), 1);
    assert!(!has_message(&items, "must not append"));
}

#[tokio::test]
async fn paginated_rotation_installs_the_exact_source_bytes() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create paginated thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated metadata");
    append_canonical_message(&store, thread_id, "paginated prefix").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let source_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read paginated source");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotate paginated segment");

    assert_eq!(frozen.history_mode, ThreadHistoryMode::Paginated);
    let history_base = frozen
        .history_base
        .expect("paginated rotation must publish native history_base");
    assert_eq!(
        codex_rollout::rollout_id_from_path(frozen.reference.rollout_path.as_path()),
        Some(history_base.thread_id)
    );
    assert!(
        frozen.reference.rollout_path.starts_with(
            home.path()
                .join(codex_rollout::SESSIONS_SUBDIR)
                .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        )
    );
    assert_eq!(
        tokio::fs::read(frozen.reference.rollout_path.as_path())
            .await
            .expect("read immutable paginated segment"),
        source_bytes
    );
    let active_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read native continuation path");
    assert_eq!(active_path, stable_path);
    let active_meta = codex_rollout::read_session_meta_line(active_path.as_path())
        .await
        .expect("read native continuation metadata");
    assert_eq!(active_meta.meta.id, thread_id);
    assert_eq!(active_meta.meta.history_base, Some(history_base));
    let active_items = RolloutRecorder::load_rollout_items(active_path.as_path())
        .await
        .expect("read native continuation")
        .0;
    assert!(
        active_items
            .iter()
            .all(|item| !matches!(item, RolloutItem::RolloutReference(_)))
    );

    append_canonical_message(&store, thread_id, "paginated suffix").await;
    store.flush_thread(thread_id).await.expect("flush suffix");
    let logical_items = store
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("materialize native segmented history")
        .items;
    assert!(
        has_canonical_message(&logical_items, "paginated prefix"),
        "logical items: {logical_items:#?}"
    );
    assert!(has_canonical_message(&logical_items, "paginated suffix"));

    let sqlite_less_active = codex_rollout::find_thread_path_by_id_str(
        home.path(),
        thread_id.to_string().as_str(),
        /*state_db_ctx*/ None,
    )
    .await
    .expect("resolve active rollout without SQLite")
    .expect("active rollout without SQLite");
    assert_eq!(sqlite_less_active, active_path);
}

#[cfg(unix)]
#[tokio::test]
async fn fresh_writer_seeds_certificate_only_for_empty_nonforked_projection() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let fresh = ThreadId::new();
    Box::pin(store.create_thread(create_params(fresh, ThreadHistoryMode::Paginated)))
        .await
        .unwrap();
    Box::pin(store.persist_thread(fresh, PersistContext::Standard))
        .await
        .unwrap();
    assert!(
        Box::pin(store.has_current_history_certificate(fresh))
            .await
            .unwrap()
    );
    Box::pin(append_turn(&store, fresh, "turn", "item", "source item")).await;
    Box::pin(store.flush_thread(fresh)).await.unwrap();
    assert!(
        Box::pin(store.has_current_history_certificate(fresh))
            .await
            .unwrap()
    );

    let fork = ThreadId::new();
    let mut params = create_params(fork, ThreadHistoryMode::Paginated);
    params.forked_from_id = Some(fresh);
    Box::pin(store.create_thread(params)).await.unwrap();
    Box::pin(store.persist_thread(fork, PersistContext::Standard))
        .await
        .unwrap();
    assert!(
        !Box::pin(store.has_current_history_certificate(fork))
            .await
            .unwrap()
    );

    let tainted = ThreadId::new();
    Box::pin(store.create_thread(create_params(tainted, ThreadHistoryMode::Paginated)))
        .await
        .unwrap();
    let pool = store.thread_history_db().await.unwrap();
    sqlx::query("INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status) VALUES (?, 'forged', 7, 'completed')")
        .bind(tainted.to_string())
        .execute(pool)
        .await
        .unwrap();
    Box::pin(store.persist_thread(tainted, PersistContext::Standard))
        .await
        .unwrap();
    assert!(
        !Box::pin(store.has_current_history_certificate(tainted))
            .await
            .unwrap()
    );
}

#[cfg(unix)]
async fn uncertified_native_history(batches: usize) -> (TempDir, LocalThreadStore, ThreadId) {
    let home = TempDir::new().unwrap();
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .unwrap();
    let path = store.live_rollout_path(thread_id).await.unwrap();
    let metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        path,
        chrono::Utc::now(),
        SessionSource::Exec,
    )
    .with_history_mode(ThreadHistoryMode::Paginated)
    .with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .unwrap()
        .upsert_thread(&metadata.build(&store.config.default_model_provider_id))
        .await
        .unwrap();
    // The last update to "first" must not move it past newer items.
    append_turn(&store, thread_id, "older", "first", "original").await;
    for segment in 0..2 {
        let event = turn_items(thread_id, "older", "first", "updated").remove(1);
        for batch in 0..batches {
            let items = (0..1_000)
                .map(|offset| {
                    let id = format!("item-{segment}-{batch}-{offset}");
                    turn_items(thread_id, "older", &id, "value").remove(1)
                })
                .collect();
            store
                .append_items(AppendThreadItemsParams { thread_id, items })
                .await
                .unwrap();
        }
        if segment == 1 && batches > 0 {
            store
                .append_items(AppendThreadItemsParams {
                    thread_id,
                    items: vec![event],
                })
                .await
                .unwrap();
        }
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
            .unwrap();
    }
    append_turn(&store, thread_id, "recent", "latest", "recent").await;
    store.flush_thread(thread_id).await.unwrap();
    let pool = store.thread_history_db().await.unwrap();
    sqlx::query("DELETE FROM frodex_history_lineage_proofs WHERE root_id = ?")
        .bind(thread_id.to_string())
        .execute(pool)
        .await
        .unwrap();
    (home, store, thread_id)
}

#[cfg(unix)]
fn latest_native_turn(thread_id: ThreadId) -> crate::ListTurnsParams {
    crate::ListTurnsParams {
        thread_id,
        cursor: None,
        include_archived: false,
        page_size: 1,
        sort_direction: crate::SortDirection::Desc,
        items_view: crate::StoredTurnItemsView::NotLoaded,
    }
}

#[cfg(unix)]
#[tokio::test]
async fn large_native_history_certifies_cold_page_and_retains_proof_across_rotation() {
    let (home, store, thread_id) = uncertified_native_history(100).await;
    let reader = state_backed_store(home.path()).await;
    assert!(
        !reader
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );
    let request = latest_native_turn(thread_id);
    let page = reader.list_turns(request.clone()).await.unwrap();
    assert_eq!(page.turns.len(), 1);
    assert_eq!(page.turns[0].turn_id, "recent");
    assert!(page.next_cursor.is_some());
    assert!(
        reader
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );
    let items = reader
        .list_items(crate::ListItemsParams {
            thread_id,
            turn_id: Some("older".to_string()),
            item_ids: None,
            position: None,
            include_archived: false,
            page_size: 2,
            sort_direction: crate::SortDirection::Asc,
            sort_key: crate::ItemSortKey::CreatedAtOrdinal,
            before_updated_at_ordinal: None,
            after_updated_at_ordinal: None,
        })
        .await
        .unwrap();
    assert_eq!(items.items.len(), 2);
    assert_eq!(items.items[0].item_id, "first");
    assert_eq!(items.items[1].item_id, "item-0-0-0");
    assert!(items.next_cursor.is_some());
    assert!(items.items[0].updated_at_ordinal > items.items[1].updated_at_ordinal);
    assert!(serde_json::to_string(&items.items[0].payload).unwrap().contains("updated"));
    let cursors = reader.resume_backwards_cursors(thread_id).await.unwrap();
    assert_eq!(cursors.0, page.backwards_cursor);
    assert!(cursors.1.is_some());
    append_turn(&store, thread_id, "append", "append-item", "append").await;
    store.flush_thread(thread_id).await.unwrap();
    assert!(
        reader
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );
    store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .unwrap();
    append_turn(&store, thread_id, "rotated", "rotated-item", "rotated").await;
    store.flush_thread(thread_id).await.unwrap();
    let restarted = state_backed_store(home.path()).await;
    assert!(
        restarted
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );
    assert_eq!(
        restarted.list_turns(request).await.unwrap().turns[0].turn_id,
        "rotated"
    );
}

#[cfg(unix)]
async fn commit_fixture_checkpoint(store: &LocalThreadStore, id: ThreadId) {
    // Fixture edits fire today's integrity triggers. Recreate a committed
    // older checkpoint, so a refusal must come from comparing the actual rows.
    sqlx::query(
        "UPDATE thread_history_projection_state
                 SET next_rollout_byte_offset = -1 - next_rollout_byte_offset
                 WHERE thread_id = ? AND next_rollout_byte_offset < 0",
    )
    .bind(id.to_string())
    .execute(store.thread_history_db().await.unwrap())
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn native_replay_uses_the_same_proof_for_loaded_and_cold_oldest_pages() {
    use super::super::projection_rebuild::certify_large_history;
    use super::super::thread_history::test_observation;

    let (home, loaded, id) = uncertified_native_history(0).await;
    assert!(certify_large_history(&loaded, id).await.unwrap());
    let cold = state_backed_store(home.path()).await;
    for (name, store) in [("cold", &cold), ("loaded", &loaded)] {
        for (size, view) in [
            (1, crate::StoredTurnItemsView::Summary),
            (12, crate::StoredTurnItemsView::Summary),
            (12, crate::StoredTurnItemsView::NotLoaded),
        ] {
            test_observation::watch(id, &[]);
            // The app server checks the complete projection before a
            // cursorless ascending page, even when only one turn is needed.
            assert!(store.has_history_projection(id).await.unwrap());
            let params = crate::ListTurnsParams {
                page_size: size,
                sort_direction: crate::SortDirection::Asc,
                items_view: view,
                ..latest_native_turn(id)
            };
            let page = store.list_turns(params.clone()).await.unwrap();
            let annotated = store
                .list_turns_with_sources(params, None, crate::ImageHydration::Eager)
                .await
                .unwrap();
            assert_eq!(page.turns[0].turn_id, "older");
            assert_eq!(page.turns.len(), size.min(2));
            assert_eq!(annotated.turns[0].turn_id, page.turns[0].turn_id);
            assert_eq!(annotated.turns[0].items, page.turns[0].items);
            assert_eq!(
                test_observation::take(id, &[]).0.projection_resolutions,
                0,
                "{name} {view:?} limit {size}"
            );
        }
    }
    sqlx::query("DELETE FROM frodex_history_lineage_proofs WHERE root_id = ?")
        .bind(id.to_string())
        .execute(loaded.thread_history_db().await.unwrap())
        .await
        .unwrap();
    test_observation::watch(id, &[]);
    assert!(loaded.has_history_projection(id).await.unwrap());
    assert_eq!(test_observation::take(id, &[]).0.projection_resolutions, 1);
}

#[cfg(unix)]
#[tokio::test]
async fn native_replay_preserves_conflicting_rows_and_checkpoint() {
    use super::super::projection_rebuild::certify_large_history;

    for (alter, check) in [
        (
            "UPDATE thread_items SET item_json = 'different' WHERE thread_id = ? AND item_id = 'latest'",
            "SELECT COUNT(*) FROM thread_items WHERE thread_id = ? AND item_id = 'latest' AND item_json = 'different'",
        ),
        (
            "UPDATE thread_turns SET rollout_end_byte_offset = -1 WHERE thread_id = ? AND turn_id = 'recent'",
            "SELECT COUNT(*) FROM thread_turns WHERE thread_id = ? AND turn_id = 'recent' AND rollout_end_byte_offset = -1",
        ),
        (
            "INSERT INTO thread_realtime_items VALUES (?, 'only-in-sqlite', 99, 10, 'event', '{}')",
            "SELECT COUNT(*) FROM thread_realtime_items WHERE thread_id = ? AND item_id = 'only-in-sqlite'",
        ),
        (
            "UPDATE thread_history_projection_state SET next_rollout_ordinal = 999 WHERE thread_id = ?",
            "SELECT COUNT(*) FROM thread_history_projection_state WHERE thread_id = ? AND next_rollout_ordinal = 999",
        ),
        (
            "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
            "SELECT COUNT(*) FROM thread_items WHERE thread_id = ? AND item_id = 'first'",
        ),
    ] {
        let (_home, store, id) = uncertified_native_history(0).await;
        let db = store.thread_history_db().await.unwrap();
        let path = store.live_rollout_path(id).await.unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(
            sqlx::query(alter)
                .bind(id.to_string())
                .execute(db)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        commit_fixture_checkpoint(&store, id).await;
        assert!(
            matches!(
                certify_large_history(&store, id).await,
                Err(ThreadStoreError::Conflict { .. })
            ),
            "{alter}"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(check)
                .bind(id.to_string())
                .fetch_one(db)
                .await
                .unwrap(),
            1
        );
        assert!(!store.has_current_history_certificate(id).await.unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn native_replay_accepts_only_known_legacy_payloads_and_delivered_prompts() {
    use super::super::projection_rebuild::certify_large_history;
    use codex_protocol::items::AgentMessageContent;
    use codex_protocol::items::AgentMessageItem;
    use codex_protocol::items::FunctionCallOutputItem;
    use codex_protocol::items::McpToolCallItem;
    use codex_protocol::items::McpToolCallStatus;
    use codex_protocol::models::FunctionCallOutputBody;
    use codex_protocol::models::MessagePhase;

    let (_home, store, id) = uncertified_native_history(0).await;
    let mut items = turn_items(id, "scheduled", "unused", "unused");
    let completed = |item| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            thread_id: id,
            turn_id: "scheduled".into(),
            content_token_count: None,
            item,
            started_at_ms: None,
            completed_at_ms: 11,
        }))
    };
    items.splice(
        1..2,
        [
            completed(TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                id: "opening".into(),
                kind: None,
                is_steer: false,
                namespace: Some("agent".into()),
                name: "automation_run".into(),
                output: FunctionCallOutputBody::Text("scheduled prompt".into()),
            })),
            completed(TurnItem::McpToolCall(McpToolCallItem {
                id: "tool".into(),
                server: "example".into(),
                tool: "read".into(),
                arguments: serde_json::json!({}),
                environment_id: None,
                connector_id: None,
                mcp_app_resource_uri: None,
                mcp_app_ui: None,
                link_id: None,
                app_name: None,
                action_name: None,
                plugin_id: None,
                read_only_hint: None,
                status: McpToolCallStatus::Completed,
                result: None,
                error: None,
                duration: None,
            })),
            completed(TurnItem::AgentMessage(AgentMessageItem {
                id: "answer".into(),
                file_environment: None,
                content: vec![AgentMessageContent::Text {
                    text: "answer".into(),
                }],
                phase: Some(MessagePhase::FinalAnswer),
                moderation: None,
                memory_citation: None,
                delivery: None,
                questions: None,
            })),
        ],
    );
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items,
        })
        .await
        .unwrap();
    store.flush_thread(id).await.unwrap();
    let db = store.thread_history_db().await.unwrap();
    for (item, field) in [("answer", "$.moderation"), ("tool", "$.environmentId")] {
        let updated = sqlx::query(
            "UPDATE thread_items SET item_json = json_remove(item_json, ?1)
            WHERE thread_id = ?2 AND item_id = ?3 AND json_type(item_json, ?1) = 'null'",
        )
        .bind(field)
        .bind(id.to_string())
        .bind(item)
        .execute(db)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(), 1, "{item}");
    }
    let changed = sqlx::query(
        "UPDATE thread_turns SET first_user_item_id = NULL
        WHERE thread_id = ? AND turn_id = 'scheduled' AND first_user_item_id = 'opening'",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    commit_fixture_checkpoint(&store, id).await;
    assert!(certify_large_history(&store, id).await.unwrap());
    assert!(store.has_current_history_certificate(id).await.unwrap());
    assert!(store.has_bounded_history_root_projection(id).await.unwrap());
    let page = store
        .list_turns(crate::ListTurnsParams {
            items_view: crate::StoredTurnItemsView::Summary,
            ..latest_native_turn(id)
        })
        .await
        .unwrap();
    assert_eq!(page.turns[0].items[0].item_id, "opening");
    assert_eq!(page.turns[0].items[1].item_id, "answer");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: vec![completed(TurnItem::FunctionCallOutput(
                FunctionCallOutputItem {
                    id: "opening".into(),
                    kind: None,
                    is_steer: false,
                    namespace: None,
                    name: "read".into(),
                    output: FunctionCallOutputBody::Text("ordinary result".into()),
                },
            ))],
        })
        .await
        .unwrap();
    store.flush_thread(id).await.unwrap();
    sqlx::query(
        "UPDATE thread_turns SET first_user_item_id = NULL
         WHERE thread_id = ? AND turn_id = 'scheduled'",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    commit_fixture_checkpoint(&store, id).await;
    assert!(matches!(
        certify_large_history(&store, id).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
    // Restore the matching pointer so it cannot mask a payload mismatch.
    sqlx::query(
        "UPDATE thread_turns SET first_user_item_id = 'opening'
         WHERE thread_id = ? AND turn_id = 'scheduled' AND first_user_item_id IS NULL",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    commit_fixture_checkpoint(&store, id).await;
    assert!(certify_large_history(&store, id).await.unwrap());
    sqlx::query(
        "UPDATE thread_items SET item_json = json_set(item_json, '$.environmentId', 'different')
        WHERE thread_id = ? AND item_id = 'tool'",
    )
    .bind(id.to_string())
    .execute(db)
    .await
    .unwrap();
    commit_fixture_checkpoint(&store, id).await;
    assert!(matches!(
        certify_large_history(&store, id).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn native_replay_rechecks_changes_and_cleans_abandoned_staging() {
    use super::super::projection_rebuild::certify_large_history;

    let (_home, store, id) = uncertified_native_history(0).await;
    let db = store.thread_history_db().await.unwrap();
    for cancel in [true, false] {
        let pause = inject_projection_rebuild_pause(id);
        let reader = store.clone();
        let replay = tokio::spawn(async move { certify_large_history(&reader, id).await });
        tokio::time::timeout(std::time::Duration::from_secs(10), pause.entered.notified())
            .await
            .unwrap();
        if cancel {
            replay.abort();
            assert!(replay.await.unwrap_err().is_cancelled());
        } else {
            append_turn(&store, id, "changed", "new", "new").await;
            store.flush_thread(id).await.unwrap();
            pause.release.notify_one();
            assert!(matches!(
                replay.await.unwrap(),
                Err(ThreadStoreError::Conflict { .. })
            ));
        }
        assert!(!store.has_current_history_certificate(id).await.unwrap());
    }
    let checkpoints: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM thread_history_projection_state")
            .fetch_one(db)
            .await
            .unwrap();
    assert_eq!(checkpoints, 1);
    assert!(certify_large_history(&store, id).await.unwrap());
    assert!(store.has_current_history_certificate(id).await.unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn native_replay_certifies_an_empty_index_and_refuses_root_rollback() {
    use super::super::projection_rebuild::certify_large_history;
    use codex_protocol::protocol::ThreadRolledBackEvent;
    use codex_protocol::protocol::TurnAbortReason;
    use codex_protocol::protocol::TurnAbortedEvent;

    let (_home, store, id) = uncertified_native_history(0).await;
    let start = turn_items(id, "interrupted", "unused", "unused").remove(0);
    let end = RolloutItem::EventMsg(EventMsg::TurnAborted(TurnAbortedEvent {
        root_turn_id: None,
        turn_id: Some("interrupted".into()),
        client_turn_id: None,
        reason: TurnAbortReason::Interrupted,
        error: None,
        started_at: Some(10),
        completed_at: Some(11),
        duration_ms: Some(1000),
    }));
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: vec![start, end],
        })
        .await
        .unwrap();
    store.flush_thread(id).await.unwrap();
    super::super::thread_history::delete_thread(&store, id)
        .await
        .unwrap();
    // An empty destination does not by itself prove the replay reached EOF.
    let pause = inject_projection_rebuild_pause(id);
    let reader = store.clone();
    let replay = tokio::spawn(async move { certify_large_history(&reader, id).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.entered.notified())
        .await
        .unwrap();
    let truncated = sqlx::query(
        "UPDATE thread_history_projection_state SET next_rollout_byte_offset = 1
         WHERE thread_id != ?",
    )
    .bind(id.to_string())
    .execute(store.thread_history_db().await.unwrap())
    .await
    .unwrap();
    assert_eq!(truncated.rows_affected(), 1);
    pause.release.notify_one();
    assert!(matches!(
        replay.await.unwrap(),
        Err(ThreadStoreError::Conflict { .. })
    ));
    assert!(!store.has_current_history_certificate(id).await.unwrap());
    assert!(certify_large_history(&store, id).await.unwrap());
    let page = store
        .list_turns(crate::ListTurnsParams {
            items_view: crate::StoredTurnItemsView::Summary,
            ..latest_native_turn(id)
        })
        .await
        .unwrap();
    assert_eq!(page.turns[0].turn_id, "interrupted");
    assert!(page.turns[0].items.is_empty());
    store
        .append_items(AppendThreadItemsParams {
            thread_id: id,
            items: vec![RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
                ThreadRolledBackEvent { num_turns: 1 },
            ))],
        })
        .await
        .unwrap();
    store.flush_thread(id).await.unwrap();
    sqlx::query("DELETE FROM frodex_history_lineage_proofs WHERE root_id = ?")
        .bind(id.to_string())
        .execute(store.thread_history_db().await.unwrap())
        .await
        .unwrap();
    assert!(!certify_large_history(&store, id).await.unwrap());
    assert!(!store.has_current_history_certificate(id).await.unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn native_rotation_retains_certified_lineage_until_source_changes() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create paginated thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist metadata");
    append_turn(&store, thread_id, "before", "before-item", "before").await;
    store.flush_thread(thread_id).await.expect("flush");
    assert!(
        store
            .rebuild_history_projection_with_certificate(thread_id)
            .await
            .unwrap()
    );
    assert!(
        store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );

    // A rebuilt index can outlive the size of its mutable rollout at rebuild time.
    append_turn(&store, thread_id, "between", "between-item", "between").await;
    store
        .flush_thread(thread_id)
        .await
        .expect("flush before rotation");
    assert!(
        store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap(),
        "append after rebuild must retain the certificate"
    );
    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotate certified source");
    let boundary = frozen.history_base.expect("native cutoff");
    assert_eq!(
        boundary.end_ordinal_exclusive,
        frozen.next_rollout_ordinal.unwrap()
    );
    assert_eq!(
        boundary.end_byte_offset,
        std::fs::metadata(&frozen.reference.rollout_path)
            .unwrap()
            .len()
    );
    assert!(
        store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap(),
        "rotation must carry the source-bound certificate"
    );
    append_turn(&store, thread_id, "after", "after-item", "after").await;
    store
        .flush_thread(thread_id)
        .await
        .expect("flush appended turn");
    assert!(
        store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap(),
        "writer append must retain the certificate"
    );

    tokio::fs::OpenOptions::new()
        .append(true)
        .open(&frozen.reference.rollout_path)
        .await
        .unwrap()
        .write_all(b"\n")
        .await
        .unwrap();
    assert!(
        !store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap(),
        "changed predecessor must invalidate the certificate"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn rotation_pending_certificate_rejects_intervening_sqlite_and_source_changes() {
    for mutation in 0..6 {
        let home = TempDir::new().unwrap();
        let store = Arc::new(state_backed_store(home.path()).await);
        let thread_id = ThreadId::new();
        store
            .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
            .await
            .unwrap();
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .unwrap();
        append_turn(&store, thread_id, "before", "item", "source").await;
        store.flush_thread(thread_id).await.unwrap();
        assert!(
            store
                .rebuild_history_projection_with_certificate(thread_id)
                .await
                .unwrap()
        );

        let pause = super::inject_rotation_projection_pause(thread_id);
        let rotating_store = Arc::clone(&store);
        let rotation = tokio::spawn(async move {
            rotating_store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
            .await
            .unwrap();
        let pool = store.thread_history_db().await.unwrap();
        let proof: String = sqlx::query_scalar(
            "SELECT proof_json FROM frodex_history_lineage_proofs WHERE root_id = ?",
        )
        .bind(thread_id.to_string())
        .fetch_one(pool)
        .await
        .unwrap();
        let mut proof: serde_json::Value = serde_json::from_str(&proof).unwrap();
        assert_eq!(proof["version"], 2);
        let root = std::path::Path::new(proof["root_path"].as_str().unwrap());
        assert!(
            !super::super::thread_history::certificate_is_current(&store, thread_id, root)
                .await
                .unwrap()
        );
        if mutation == 1 {
            let sources = proof["sources"].as_array().unwrap();
            let frozen = sources[sources.len() - 2]["path"].as_str().unwrap();
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(frozen)
                .await
                .unwrap()
                .write_all(b"\n")
                .await
                .unwrap();
        } else if mutation == 0 {
            sqlx::query("INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status) VALUES (?, 'intervening', 0, 'completed')")
                .bind(thread_id.to_string()).execute(pool).await.unwrap();
        } else if mutation < 4 {
            let sources = proof["sources"].as_array_mut().unwrap();
            let index = sources.len() - 2;
            let field = if mutation == 2 {
                "end_ordinal"
            } else {
                "end_byte_offset"
            };
            let old = sources[index][field].as_u64().unwrap();
            sources[index][field] = serde_json::json!(old + 1);
            sqlx::query(
                "UPDATE frodex_history_lineage_proofs SET proof_json = ? WHERE root_id = ?",
            )
            .bind(serde_json::to_string(&proof).unwrap())
            .bind(thread_id.to_string())
            .execute(pool)
            .await
            .unwrap();
        } else {
            let sources = proof["sources"].as_array().unwrap();
            let frozen =
                std::path::PathBuf::from(sources[sources.len() - 2]["path"].as_str().unwrap());
            let bytes = tokio::fs::read(&frozen).await.unwrap();
            tokio::fs::rename(&frozen, frozen.with_extension("unavailable"))
                .await
                .unwrap();
            if mutation == 4 {
                tokio::fs::write(&frozen, bytes).await.unwrap();
            }
        }
        pause.release.notify_one();
        rotation.await.unwrap().unwrap();
        assert!(
            !store
                .has_current_history_certificate(thread_id)
                .await
                .unwrap()
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn rotation_rejects_same_inode_rewrite_before_publication() {
    use std::os::unix::fs::FileExt;
    use std::os::unix::fs::MetadataExt;

    let home = TempDir::new().unwrap();
    let store = Arc::new(state_backed_store(home.path()).await);
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .unwrap();
    append_turn(&store, thread_id, "before", "item", "source").await;
    store.flush_thread(thread_id).await.unwrap();
    assert!(
        store
            .rebuild_history_projection_with_certificate(thread_id)
            .await
            .unwrap()
    );
    let source = store.live_rollout_path(thread_id).await.unwrap();
    let before = std::fs::metadata(&source).unwrap();
    let pause = super::inject_rotation_publication_pause(thread_id);
    let rotating_store = Arc::clone(&store);
    let rotation = tokio::spawn(async move {
        rotating_store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&source)
        .unwrap();
    assert_eq!(file.write_at(b"X", 0).unwrap(), 1);
    let after = file.metadata().unwrap();
    assert_eq!(
        (before.dev(), before.ino(), before.len()),
        (after.dev(), after.ino(), after.len())
    );
    pause.release.notify_one();
    rotation.await.unwrap().unwrap();
    assert!(
        !store
            .has_current_history_certificate(thread_id)
            .await
            .unwrap()
    );
}

const SEGMENT_ROTATION_CRASH_HOME_ENV: &str = "FRODEX_SEGMENT_ROTATION_CRASH_HOME";
const PROJECTION_REBUILD_CRASH_HOME_ENV: &str = "FRODEX_PROJECTION_REBUILD_CRASH_HOME";

#[tokio::test]
#[ignore = "subprocess helper for segment_rotation_process_death_recovers_every_boundary"]
async fn segment_rotation_process_crash_child() {
    let Some(home) = std::env::var_os(SEGMENT_ROTATION_CRASH_HOME_ENV).map(PathBuf::from) else {
        return;
    };
    let thread_id = ThreadId::from_string(
        std::env::var(SEGMENT_ROTATION_CRASH_THREAD_ENV)
            .expect("segment crash thread id")
            .as_str(),
    )
    .expect("parse segment crash thread id");
    let store = state_backed_store(home.as_path()).await;
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create crash-test thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist crash-test thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read crash-test rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path,
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.clone());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select crash-test rollout");
    append_turn(
        &store,
        thread_id,
        "before-crash-turn",
        "before-crash-item",
        "before segment process death",
    )
    .await;
    if std::env::var(SEGMENT_ROTATION_CRASH_BOUNDARY_ENV).as_deref()
        == Ok("rotation_pending_before_projection")
    {
        store.flush_thread(thread_id).await.unwrap();
        assert!(
            store
                .rebuild_history_projection_with_certificate(thread_id)
                .await
                .unwrap()
        );
    }
    store
        .freeze_thread_segment(
            thread_id,
            FreezeRolloutSegmentParams::rotate(turn_items(
                thread_id,
                "checkpoint-turn",
                "checkpoint-item",
                "checkpoint after segment process death",
            )),
        )
        .await
        .expect("configured crash boundary must terminate the process");
    panic!("segment rotation completed without the configured process death");
}

#[tokio::test]
async fn segment_rotation_process_death_recovers_every_boundary() {
    let boundaries = [
        ("source_persisted_before_flush", false),
        ("source_flushed_before_seal", false),
        ("immutable_sealed_before_reference", false),
        ("reference_recorded_before_checkpoint", false),
        ("checkpoint_recorded_before_flush", false),
        ("staged_rollout_durable_before_publication", false),
        ("stable_rollout_published_before_projection", true),
        ("rotation_pending_before_projection", true),
    ];

    for (boundary, published) in boundaries {
        let home = TempDir::new().expect("create crash-test Codex home");
        let thread_id = ThreadId::new();
        let output = std::process::Command::new(
            std::env::current_exe().expect("current thread-store test executable"),
        )
        .arg("--exact")
        .arg("local::segment::tests::segment_rotation_process_crash_child")
        .arg("--ignored")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(SEGMENT_ROTATION_CRASH_HOME_ENV, home.path())
        .env(SEGMENT_ROTATION_CRASH_THREAD_ENV, thread_id.to_string())
        .env(SEGMENT_ROTATION_CRASH_BOUNDARY_ENV, boundary)
        .output()
        .expect("run segment crash subprocess");
        assert_eq!(
            output.status.code(),
            Some(SEGMENT_ROTATION_CRASH_EXIT_CODE),
            "boundary {boundary}; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let restarted = state_backed_store(home.path()).await;
        let metadata = restarted
            .state_db()
            .await
            .expect("state runtime")
            .get_thread(thread_id)
            .await
            .expect("read selected thread")
            .expect("selected thread metadata");
        let stable_path = metadata.rollout_path;
        if boundary == "rotation_pending_before_projection" {
            let pool = restarted.thread_history_db().await.unwrap();
            let version: i64 = sqlx::query_scalar("SELECT json_extract(proof_json, '$.version') FROM frodex_history_lineage_proofs WHERE root_id = ?")
                .bind(thread_id.to_string()).fetch_one(pool).await.unwrap();
            assert_eq!(version, 2);
            assert!(
                !super::super::thread_history::certificate_is_current(
                    &restarted,
                    thread_id,
                    &stable_path
                )
                .await
                .unwrap()
            );
        }
        let recovered =
            codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
                .await
                .expect("materialize history after process death");
        assert_eq!(
            turn_message_count(&recovered, "before segment process death"),
            1,
            "boundary {boundary}"
        );
        assert_eq!(
            turn_message_count(&recovered, "checkpoint after segment process death"),
            usize::from(published),
            "boundary {boundary}"
        );

        restarted
            .resume_thread(ResumeThreadParams {
                thread_id,
                history_revision: None,
                rollout_path: Some(stable_path.clone()),
                history: None,
                include_archived: true,
                metadata: create_params(thread_id, ThreadHistoryMode::Paginated).metadata,
            })
            .await
            .expect("resume after segment process death");
        assert_eq!(
            staged_rollout_file_count(stable_path.as_path()).await,
            0,
            "resume must remove stale staged files at boundary {boundary}"
        );
        if !published {
            restarted
                .freeze_thread_segment(
                    thread_id,
                    FreezeRolloutSegmentParams::rotate(turn_items(
                        thread_id,
                        "checkpoint-turn",
                        "checkpoint-item",
                        "checkpoint after segment process death",
                    )),
                )
                .await
                .expect("retry unpublished segment rotation");
        }
        append_turn(
            &restarted,
            thread_id,
            "after-crash-turn",
            "after-crash-item",
            "after segment process death",
        )
        .await;
        restarted
            .flush_thread(thread_id)
            .await
            .expect("flush after segment process death");

        let final_items =
            codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
                .await
                .expect("materialize recovered segment lineage");
        for marker in [
            "before segment process death",
            "checkpoint after segment process death",
            "after segment process death",
        ] {
            assert_eq!(
                turn_message_count(&final_items, marker),
                1,
                "{boundary}: {marker}"
            );
        }
        let active_items = RolloutRecorder::load_rollout_items(stable_path.as_path())
            .await
            .expect("read recovered active rollout")
            .0;
        assert_eq!(
            active_items
                .iter()
                .filter(|item| matches!(item, RolloutItem::RolloutReference(_)))
                .count(),
            0,
            "boundary {boundary}"
        );
        assert!(
            codex_rollout::read_session_meta_line(stable_path.as_path())
                .await
                .expect("read recovered active metadata")
                .meta
                .history_base
                .is_some(),
            "boundary {boundary}"
        );
        let projected = restarted
            .projected_history_position(thread_id)
            .await
            .expect("read recovered projection")
            .expect("recovered projection position");
        assert_eq!(
            projected.end_byte_offset,
            tokio::fs::metadata(stable_path.as_path())
                .await
                .expect("read recovered rollout metadata")
                .len(),
            "boundary {boundary}"
        );
    }
}

#[tokio::test]
async fn fork_racing_checkpoint_rotation_observes_one_complete_boundary() {
    let home = TempDir::new().expect("create race-test Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create race-test thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist race-test thread");
    append_turn(
        &store,
        thread_id,
        "before-race-turn",
        "before-race-item",
        "before checkpoint race",
    )
    .await;

    let pause = inject_checkpoint_persistence_pause(thread_id);
    let rotation_store = store.clone();
    let rotation = tokio::spawn(async move {
        rotation_store
            .persist_segment_checkpoint(
                thread_id,
                FreezeRolloutSegmentParams::rotate_checkpoint(
                    certified_checkpoint_with_replacement(
                        "checkpoint race",
                        Some("checkpoint race replacement"),
                    ),
                ),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("checkpoint rotation must hold its writer reservation");

    let fork_store = store.clone();
    let mut preparation = tokio::spawn(async move {
        fork_store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            })
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut preparation)
            .await
            .is_err(),
        "fork preparation must wait for the in-flight checkpoint publication"
    );

    pause.release.notify_one();
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(10), rotation)
            .await
            .expect("checkpoint rotation must not deadlock")
            .expect("checkpoint task must join"),
        SegmentCheckpointPersistenceOutcome::Committed
    ));
    let prepared = tokio::time::timeout(std::time::Duration::from_secs(10), preparation)
        .await
        .expect("fork preparation must not deadlock")
        .expect("fork task must join")
        .expect("prepare fork after checkpoint publication");
    let inherited_turn_count = prepared.projected_response_turns.as_ref().map_or_else(
        || {
            turn_message_count(
                prepared.response_history.as_slice(),
                "before checkpoint race",
            )
        },
        |turns| {
            turns
                .iter()
                .filter(|turn| turn.turn_id == "before-race-turn")
                .count()
        },
    );
    assert_eq!(inherited_turn_count, 1);
    // The certified checkpoint replaces model context, not the fork's visible history.
    assert_eq!(
        turn_message_count(prepared.model_context.as_slice(), "before checkpoint race"),
        0
    );
    assert_eq!(
        checkpoint_replacement_message_count(
            prepared.model_context.as_slice(),
            "checkpoint race replacement"
        ),
        1
    );

    append_turn(
        &store,
        thread_id,
        "after-race-turn",
        "after-race-item",
        "after checkpoint race",
    )
    .await;
    let frozen_items = codex_rollout::materialize_rollout_items(
        home.path(),
        prepared
            .frozen_segment
            .as_ref()
            .expect("durable fork freezes its source")
            .reference
            .rollout_path
            .as_path(),
    )
    .await
    .expect("materialize prepared fork boundary");
    assert_eq!(
        turn_message_count(frozen_items.as_slice(), "before checkpoint race"),
        1
    );
    assert_eq!(
        checkpoint_replacement_message_count(
            frozen_items.as_slice(),
            "checkpoint race replacement"
        ),
        1
    );
    assert_eq!(
        turn_message_count(frozen_items.as_slice(), "after checkpoint race"),
        0
    );
}

#[tokio::test]
async fn concurrent_side_and_desktop_reads_rebuild_one_missing_projection() {
    let home = TempDir::new().expect("create projection-race Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create projection-race thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist projection-race thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("projection-race rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path.clone(),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select projection-race rollout");

    for index in 0..3 {
        append_turn(
            &store,
            thread_id,
            format!("projection-race-turn-{index}").as_str(),
            format!("projection-race-item-{index}").as_str(),
            format!("projection race message {index}").as_str(),
        )
        .await;
        if index != 2 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projection-race segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush projection-race history");
    let active_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read rotated projection-race rollout path");
    let rollout_id = store
        .projected_history_position(thread_id)
        .await
        .expect("read initial projection position")
        .expect("initial projection position")
        .thread_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open projection-race history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before race");
    }

    let mut reads = Vec::new();
    let mut sides = Vec::new();
    for _ in 0..8 {
        let read_store = store.clone();
        let read_path = active_path.clone();
        reads.push(tokio::spawn(async move {
            let history = read_store
                .read_thread_by_rollout_path(
                    read_path, /*include_archived*/ true, /*include_history*/ true,
                )
                .await
                .expect("concurrent Desktop read")
                .history
                .expect("Desktop history")
                .items;
            for index in 0..3 {
                assert_eq!(
                    turn_message_count(
                        history.as_slice(),
                        format!("projection race message {index}").as_str()
                    ),
                    1
                );
            }
        }));

        let side_store = store.clone();
        sides.push(tokio::spawn(async move {
            let prepared = side_store
                .prepare_fork_without_response_history(PrepareForkParams {
                    thread_id,
                    boundary: ForkBoundary::Latest,
                })
                .await
                .expect("concurrent side preparation");
            assert!(prepared.projected_response_turns.is_none());
            for index in 0..3 {
                assert_eq!(
                    turn_message_count(
                        prepared.model_context.as_slice(),
                        format!("projection race message {index}").as_str()
                    ),
                    1
                );
            }
        }));
    }

    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        for task in reads.into_iter().chain(sides) {
            task.await.expect("join projection-race task");
        }
    })
    .await
    .expect("concurrent side and Desktop reads must not deadlock");
    let projected = store
        .projected_history_position(thread_id)
        .await
        .expect("read rebuilt projection")
        .expect("rebuilt projection position");
    assert_eq!(
        projected.end_byte_offset,
        tokio::fs::metadata(active_path)
            .await
            .expect("read active rollout metadata")
            .len()
    );
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("reject active-only rebuilt projection"),
        "fork preparation must not promote an active-only projection"
    );
    append_turn(
        &store,
        thread_id,
        "projection-race-turn-3",
        "projection-race-item-3",
        "projection race message 3",
    )
    .await;
    store
        .flush_thread(thread_id)
        .await
        .expect("flush append while projection is incomplete");
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("retain incomplete marker after append"),
        "appending an active turn must not certify omitted predecessors"
    );
    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild complete projection"),
        "one caller must own the complete rebuild"
    );
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("accept complete rebuilt projection")
    );
    let rebuilt_turns = store
        .list_turns(crate::ListTurnsParams {
            thread_id,
            include_archived: true,
            cursor: None,
            page_size: 10,
            sort_direction: crate::SortDirection::Asc,
            items_view: crate::StoredTurnItemsView::Summary,
        })
        .await
        .expect("list rebuilt turns");
    assert_eq!(
        rebuilt_turns
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "projection-race-turn-0",
            "projection-race-turn-1",
            "projection-race-turn-2",
            "projection-race-turn-3",
        ]
    );
}

#[tokio::test]
async fn missing_projection_rebuilds_compressed_segmented_paginated_lineage() {
    let home = TempDir::new().expect("create compressed-rebuild Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create compressed-rebuild thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist compressed-rebuild thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("compressed-rebuild rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path,
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select compressed-rebuild rollout");

    for index in 0..3 {
        append_turn(
            &store,
            thread_id,
            format!("compressed-turn-{index}").as_str(),
            format!("compressed-item-{index}").as_str(),
            format!("compressed message {index}").as_str(),
        )
        .await;
        if index != 2 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate compressed-rebuild segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush compressed-rebuild thread");
    let lineage = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve compressed-rebuild lineage");
    assert_eq!(lineage.segments.len(), 3);
    for (index, segment) in lineage.segments.iter().take(2).enumerate() {
        let source = codex_rollout::existing_rollout_path(segment.rollout_path())
            .await
            .expect("immutable predecessor path");
        // A fork may select a prefix of a larger immutable ancestor. Neither the plain nor
        // compressed rebuild may include the records after its saved history_base boundary.
        let mut ordinal = segment.end_ordinal_exclusive.expect("predecessor cutoff");
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&source)
            .await
            .expect("open predecessor for test suffix");
        for item in turn_items(
            thread_id,
            "excluded-turn",
            "excluded-item",
            "after the selected boundary",
        ) {
            let mut bytes = serde_json::to_vec(&RolloutLine {
                timestamp: "2025-01-03T12:00:00Z".to_string(),
                ordinal: Some(ordinal),
                item,
            })
            .expect("serialize excluded record");
            bytes.push(b'\n');
            file.write_all(&bytes)
                .await
                .expect("append excluded record");
            ordinal = ordinal.checked_add(1).expect("test ordinal");
        }
        drop(file);
        if index == 1 {
            compress_rollout_for_test(source.as_path());
        }
    }

    let rollout_id = lineage.root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open compressed-rebuild history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before compressed rebuild");
    }

    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild compressed lineage projection")
    );
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("accept compressed rebuilt projection")
    );
    let turns = store
        .list_turns(crate::ListTurnsParams {
            thread_id,
            include_archived: true,
            cursor: None,
            page_size: 10,
            sort_direction: crate::SortDirection::Asc,
            items_view: crate::StoredTurnItemsView::Summary,
        })
        .await
        .expect("list turns rebuilt from compressed lineage");
    assert_eq!(
        turns
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "compressed-turn-0",
            "compressed-turn-1",
            "compressed-turn-2"
        ]
    );
    for (index, segment) in lineage.segments.iter().take(2).enumerate() {
        assert_eq!(segment.rollout_path().exists(), index == 0);
        assert_eq!(
            segment.rollout_path().with_extension("jsonl.zst").exists(),
            index == 1
        );
    }
}

#[tokio::test]
async fn projection_rebuild_retries_after_concurrent_append_and_rotation() {
    let home = TempDir::new().expect("create rebuild-rotation Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create rebuild-rotation thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist rebuild-rotation thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rebuild-rotation rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path.clone(),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select rebuild-rotation rollout");

    for index in 0..2 {
        append_turn(
            &store,
            thread_id,
            format!("rebuild-turn-{index}").as_str(),
            format!("rebuild-item-{index}").as_str(),
            format!("rebuild message {index}").as_str(),
        )
        .await;
        if index == 0 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate initial rebuild segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush initial rebuild history");
    let initial_lineage = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve initial rebuild lineage");
    let ancestor_path = initial_lineage.segments[0].rollout_path().to_path_buf();
    let rollout_id = initial_lineage.root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open rebuild-rotation history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before rebuild rotation");
    }

    let pause = inject_projection_rebuild_pause(thread_id);
    let rebuild_store = store.clone();
    let rebuild =
        tokio::spawn(async move { rebuild_store.rebuild_history_projection(thread_id).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("projection rebuild reaches staged boundary");
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("staged projection remains invisible"),
        "an unpublished staging projection must never satisfy readers"
    );

    // A same-length ancestor rewrite must invalidate staged rows even if the lineage and
    // segment lengths are unchanged.
    let original = std::fs::read_to_string(&ancestor_path).expect("read staged ancestor");
    let changed = original.replace("rebuild message 0", "rebuild message X");
    assert_ne!(changed, original);
    assert_eq!(changed.len(), original.len());
    std::fs::write(&ancestor_path, changed).expect("rewrite staged ancestor");

    append_turn(
        &store,
        thread_id,
        "rebuild-turn-2",
        "rebuild-item-2",
        "rebuild message 2",
    )
    .await;
    store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotate while projection rebuild is staged");
    let fallback_history = store
        .read_thread_by_rollout_path(
            stable_path,
            /*include_archived*/ true,
            /*include_history*/ true,
        )
        .await
        .expect("read canonical history while rebuild is staged")
        .history
        .expect("fallback history while rebuild is staged")
        .items;
    for index in 0..3 {
        assert_eq!(
            turn_message_count(
                fallback_history.as_slice(),
                if index == 0 {
                    "rebuild message X".to_string()
                } else {
                    format!("rebuild message {index}")
                }
                .as_str()
            ),
            1
        );
    }

    pause.release.notify_one();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(15), rebuild)
            .await
            .expect("projection rebuild must not deadlock")
            .expect("projection rebuild task must join")
            .expect("projection rebuild retries changed lineage")
    );
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("accept retried projection")
    );
    let turns = store
        .list_turns(crate::ListTurnsParams {
            thread_id,
            include_archived: true,
            cursor: None,
            page_size: 10,
            sort_direction: crate::SortDirection::Asc,
            items_view: crate::StoredTurnItemsView::Summary,
        })
        .await
        .expect("list turns after rebuild retry");
    assert_eq!(
        turns
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["rebuild-turn-0", "rebuild-turn-1", "rebuild-turn-2"]
    );
    for (turn, expected) in turns.turns.iter().zip([
        "rebuild message X",
        "rebuild message 1",
        "rebuild message 2",
    ]) {
        assert_eq!(turn.items.len(), 1);
        let item: serde_json::Value =
            serde_json::to_value(&turn.items[0].payload).expect("serialize rebuilt user item");
        assert_eq!(item["content"][0]["text"], expected);
    }
    let projection_id_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
            .fetch_one(&pool)
            .await
            .expect("count projection identities after retry");
    assert_eq!(projection_id_count, 1, "stale staging rows must be removed");
}

#[tokio::test]
#[expect(
    clippy::await_holding_invalid_type,
    reason = "the test holds the rebuild lock while verifying that background rebuild waits"
)]
async fn unprojected_read_does_not_cancel_an_active_background_rebuild() {
    let home = TempDir::new().expect("create rescheduled-rebuild Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create rescheduled-rebuild thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist rescheduled-rebuild thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("rescheduled-rebuild rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path,
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select rescheduled-rebuild rollout");

    for index in 0..2 {
        append_turn(
            &store,
            thread_id,
            format!("rescheduled-turn-{index}").as_str(),
            format!("rescheduled-item-{index}").as_str(),
            format!("rescheduled message {index}").as_str(),
        )
        .await;
        if index == 0 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate rescheduled-rebuild segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush rescheduled-rebuild history");
    let rollout_id = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve rescheduled-rebuild lineage")
        .root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open rescheduled-rebuild history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before rescheduled rebuild");
    }

    let first_pause = inject_projection_rebuild_pause(thread_id);
    let rebuild_gate = store.projection_rebuild_gate.lock().await;
    store.schedule_history_projection_rebuild(thread_id).await;
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            first_pause.entered.notified(),
        )
        .await
        .is_err(),
        "background rebuild must wait for the store-wide rebuild gate"
    );
    drop(rebuild_gate);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        first_pause.entered.notified(),
    )
    .await
    .expect("first background rebuild reaches staged boundary");

    store.schedule_history_projection_rebuild(thread_id).await;
    first_pause.release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if store
                .has_history_projection(thread_id)
                .await
                .expect("query rescheduled projection")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("active rebuild publishes after a repeated unprojected read");

    let projection_id_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
            .fetch_one(&pool)
            .await
            .expect("count rescheduled projection identities");
    assert_eq!(
        projection_id_count, 1,
        "the active rebuild must publish exactly one projection"
    );
}

#[tokio::test]
#[ignore = "subprocess helper for projection_rebuild_process_death_recovers_every_publication_boundary"]
async fn projection_rebuild_process_crash_child() {
    let Some(home) = std::env::var_os(PROJECTION_REBUILD_CRASH_HOME_ENV).map(PathBuf::from) else {
        return;
    };
    let thread_id = ThreadId::from_string(
        std::env::var(PROJECTION_REBUILD_CRASH_THREAD_ENV)
            .expect("projection crash thread id")
            .as_str(),
    )
    .expect("parse projection crash thread id");
    let store = state_backed_store(home.as_path()).await;
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create projection crash thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist projection crash thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("projection crash rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path,
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home);
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select projection crash rollout");
    for index in 0..2 {
        append_turn(
            &store,
            thread_id,
            format!("projection-crash-turn-{index}").as_str(),
            format!("projection-crash-item-{index}").as_str(),
            format!("projection crash message {index}").as_str(),
        )
        .await;
        if index == 0 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projection crash segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush projection crash history");
    let rollout_id = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve projection crash lineage")
        .root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open projection crash history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before process crash");
    }

    store
        .rebuild_history_projection(thread_id)
        .await
        .expect("configured projection crash must terminate the process");
    panic!("projection rebuild completed without configured process death");
}

#[tokio::test]
async fn projection_rebuild_process_death_recovers_every_publication_boundary() {
    for (boundary, projection_published, expected_state_count) in [
        ("after_staging", false, 1),
        ("before_projection_commit", false, 2),
        ("after_projection_commit", true, 1),
    ] {
        let home = TempDir::new().expect("create projection process-crash Codex home");
        let thread_id = ThreadId::new();
        let output = std::process::Command::new(
            std::env::current_exe().expect("current thread-store test executable"),
        )
        .arg("--exact")
        .arg("local::segment::tests::projection_rebuild_process_crash_child")
        .arg("--ignored")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(PROJECTION_REBUILD_CRASH_HOME_ENV, home.path())
        .env(PROJECTION_REBUILD_CRASH_THREAD_ENV, thread_id.to_string())
        .env(PROJECTION_REBUILD_CRASH_BOUNDARY_ENV, boundary)
        .output()
        .expect("run projection crash subprocess");
        assert_eq!(
            output.status.code(),
            Some(PROJECTION_REBUILD_CRASH_EXIT_CODE),
            "boundary {boundary}; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let restarted = state_backed_store(home.path()).await;
        let marker_directory = home.path().join(".tmp/projection-rebuilds");
        assert_eq!(
            std::fs::read_dir(&marker_directory)
                .expect("read process-crash staging markers")
                .count(),
            1,
            "boundary {boundary}"
        );
        let pool = codex_state::open_thread_history_db(&restarted.config.sqlite)
            .await
            .expect("open restarted projection history database");
        let state_count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
                .fetch_one(&pool)
                .await
                .expect("count process-crash projection state");
        assert_eq!(state_count, expected_state_count, "boundary {boundary}");
        assert_eq!(
            restarted
                .has_history_projection(thread_id)
                .await
                .expect("inspect projection after process crash"),
            projection_published,
            "boundary {boundary}"
        );
        assert!(
            restarted
                .rebuild_history_projection(thread_id)
                .await
                .expect("recover process-crash staging"),
            "boundary {boundary}"
        );
        let turns = restarted
            .list_turns(crate::ListTurnsParams {
                thread_id,
                include_archived: true,
                cursor: None,
                page_size: 10,
                sort_direction: crate::SortDirection::Asc,
                items_view: crate::StoredTurnItemsView::Summary,
            })
            .await
            .expect("list turns after process-crash recovery");
        assert_eq!(
            turns
                .turns
                .iter()
                .map(|turn| turn.turn_id.as_str())
                .collect::<Vec<_>>(),
            vec!["projection-crash-turn-0", "projection-crash-turn-1"],
            "boundary {boundary}"
        );
        assert_eq!(
            std::fs::read_dir(&marker_directory)
                .expect("read cleaned process-crash marker directory")
                .count(),
            0,
            "boundary {boundary}"
        );
        let final_state_count =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
                .fetch_one(&pool)
                .await
                .expect("count final projection after process-crash cleanup");
        assert_eq!(final_state_count, 1, "boundary {boundary}");
    }
}

#[tokio::test]
async fn projection_rebuild_recovers_abandoned_staging_after_task_termination() {
    let home = TempDir::new().expect("create abandoned-rebuild Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create abandoned-rebuild thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist abandoned-rebuild thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("abandoned-rebuild rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path,
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select abandoned-rebuild rollout");
    append_turn(
        &store,
        thread_id,
        "abandoned-turn",
        "abandoned-item",
        "abandoned rebuild message",
    )
    .await;
    store
        .flush_thread(thread_id)
        .await
        .expect("flush abandoned-rebuild thread");
    let rollout_id = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve abandoned-rebuild lineage")
        .root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open abandoned-rebuild history database");
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("clear projection before abandoned rebuild");
    }

    let pause = inject_projection_rebuild_pause(thread_id);
    let rebuild_store = store.clone();
    let rebuild =
        tokio::spawn(async move { rebuild_store.rebuild_history_projection(thread_id).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("projection rebuild reaches abandoned staging boundary");
    rebuild.abort();
    assert!(
        rebuild
            .await
            .expect_err("aborted rebuild must not complete")
            .is_cancelled(),
        "test termination must cancel the staged rebuild"
    );
    let marker_directory = home.path().join(".tmp/projection-rebuilds");
    assert_eq!(
        std::fs::read_dir(&marker_directory)
            .expect("read abandoned staging markers")
            .count(),
        1
    );
    let staged_state_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
            .fetch_one(&pool)
            .await
            .expect("count abandoned staging projection");
    assert_eq!(staged_state_count, 1);
    assert!(
        !store
            .has_history_projection(thread_id)
            .await
            .expect("abandoned staging remains invisible")
    );

    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("retry abandoned projection rebuild")
    );
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("accept projection after abandoned cleanup")
    );
    assert_eq!(
        std::fs::read_dir(&marker_directory)
            .expect("read cleaned staging marker directory")
            .count(),
        0
    );
    let final_state_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM thread_history_projection_state")
            .fetch_one(&pool)
            .await
            .expect("count final projection after abandoned cleanup");
    assert_eq!(final_state_count, 1);
}

#[tokio::test]
async fn projection_rebuild_rejects_stale_and_ahead_active_offsets() {
    let home = TempDir::new().expect("create projection-offset Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create projection-offset thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist projection-offset thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("projection-offset rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path.clone(),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select projection-offset rollout");
    for index in 0..2 {
        append_turn(
            &store,
            thread_id,
            format!("projection-offset-turn-{index}").as_str(),
            format!("projection-offset-item-{index}").as_str(),
            format!("projection offset message {index}").as_str(),
        )
        .await;
        if index == 0 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projection-offset segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush projection-offset thread");
    let rollout_id = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve projection-offset lineage")
        .root_rollout_id;
    let active_len = tokio::fs::metadata(stable_path.as_path())
        .await
        .expect("read projection-offset active metadata")
        .len();
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open projection-offset history database");

    for corrupt_offset in [active_len - 1, active_len + 1] {
        sqlx::query(
            "UPDATE thread_history_projection_state \
             SET next_rollout_byte_offset = ? WHERE thread_id = ?",
        )
        .bind(i64::try_from(corrupt_offset).expect("projection offset fits SQLite"))
        .bind(rollout_id.to_string())
        .execute(&pool)
        .await
        .expect("corrupt projection offset");
        assert!(
            !store
                .has_history_projection(thread_id)
                .await
                .expect("reject corrupt projection offset"),
            "offset {corrupt_offset} must not satisfy projected reads"
        );
        let fallback = store
            .read_thread_by_rollout_path(
                stable_path.clone(),
                /*include_archived*/ true,
                /*include_history*/ true,
            )
            .await
            .expect("read canonical history with corrupt projection")
            .history
            .expect("fallback history with corrupt projection")
            .items;
        for index in 0..2 {
            assert_eq!(
                turn_message_count(
                    fallback.as_slice(),
                    format!("projection offset message {index}").as_str()
                ),
                1
            );
        }
        let rebuild = store.rebuild_history_projection(thread_id).await;
        if corrupt_offset > active_len {
            // SQLite may contain records that did not survive on disk.
            assert!(matches!(
                rebuild,
                Err(crate::ThreadStoreError::Conflict { .. })
            ));
            let retained = crate::local::thread_history::projection_state(&store, rollout_id)
                .await
                .expect("read retained checkpoint")
                .expect("checkpoint remains available");
            assert_eq!(retained.next_byte_offset, corrupt_offset);
            continue;
        }
        assert!(rebuild.expect("rebuild stale projection"));
        assert!(
            store
                .has_history_projection(thread_id)
                .await
                .expect("accept repaired projection")
        );
    }
}

#[tokio::test]
async fn projection_integrity_triggers_reject_missing_middle_rows() {
    let home = TempDir::new().expect("create projection-integrity Codex home");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create projection-integrity thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist projection-integrity thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("projection-integrity rollout path");
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        stable_path.clone(),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.path().to_path_buf());
    store
        .state_db()
        .await
        .expect("state runtime")
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select projection-integrity rollout");
    for index in 0..3 {
        append_turn(
            &store,
            thread_id,
            format!("projection-integrity-turn-{index}").as_str(),
            format!("projection-integrity-item-{index}").as_str(),
            format!("projection integrity message {index}").as_str(),
        )
        .await;
        if index < 2 {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate projection-integrity segment");
        }
    }
    store
        .flush_thread(thread_id)
        .await
        .expect("flush projection-integrity thread");
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("accept complete projection")
    );

    let rollout_id = store
        .resolve_rollout_lineage(thread_id)
        .await
        .expect("resolve projection-integrity lineage")
        .root_rollout_id;
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open projection-integrity history database");
    let trigger_count = sqlx::query_scalar::<_, i64>(
        r#"
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'trigger' AND name IN (
    'frodex_thread_turns_projection_insert',
    'frodex_thread_turns_projection_update',
    'frodex_thread_turns_projection_delete',
    'frodex_thread_items_projection_insert',
    'frodex_thread_items_projection_update',
    'frodex_thread_items_projection_delete'
)
        "#,
    )
    .fetch_one(&pool)
    .await
    .expect("count projection-integrity triggers");
    assert_eq!(trigger_count, 6);

    for (table, statement) in [
        (
            "thread_items",
            "DELETE FROM thread_items WHERE thread_id = ? \
             AND turn_id = 'projection-integrity-turn-1'",
        ),
        (
            "thread_turns",
            "DELETE FROM thread_turns WHERE thread_id = ? \
             AND turn_id = 'projection-integrity-turn-1'",
        ),
    ] {
        let deleted = sqlx::query(statement)
            .bind(rollout_id.to_string())
            .execute(&pool)
            .await
            .expect("delete one middle projection row");
        assert!(
            deleted.rows_affected() > 0,
            "{table} mutation must change rows"
        );
        let encoded_offset = sqlx::query_scalar::<_, i64>(
            "SELECT next_rollout_byte_offset FROM thread_history_projection_state \
             WHERE thread_id = ?",
        )
        .bind(rollout_id.to_string())
        .fetch_one(&pool)
        .await
        .expect("read invalidated projection marker");
        assert!(
            encoded_offset < 0,
            "{table} deletion must invalidate projection"
        );
        assert!(
            !store
                .has_history_projection(thread_id)
                .await
                .expect("reject projection with a middle-row hole")
        );
        let fallback = store
            .read_thread_by_rollout_path(
                stable_path.clone(),
                /*include_archived*/ true,
                /*include_history*/ true,
            )
            .await
            .expect("read canonical history after projection corruption")
            .history
            .expect("fallback history after projection corruption")
            .items;
        for index in 0..3 {
            assert_eq!(
                turn_message_count(
                    fallback.as_slice(),
                    format!("projection integrity message {index}").as_str()
                ),
                1
            );
        }
        assert!(
            store
                .rebuild_history_projection(thread_id)
                .await
                .expect("rebuild projection after middle-row hole")
        );
        assert!(
            store
                .has_history_projection(thread_id)
                .await
                .expect("accept rebuilt projection")
        );
    }
}

#[tokio::test]
async fn cloned_writer_reservation_retains_both_locks_until_final_drop() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::new();
    let coordination = store.live_writer_locks.coordination(thread_id).await;
    let reservation = store
        .reserve_rollout_writers(&[thread_id])
        .await
        .expect("reserve cold thread writer");
    let retained = reservation.clone();
    drop(reservation);

    // No live recorder can retain either lock on behalf of this reservation.
    assert!(store.live_recorders.lock().await.is_empty());
    assert!(
        coordination.writer.try_lock().is_err(),
        "the reservation clone must retain same-store writer exclusion"
    );
    let competing = Arc::new(WriterLockCoordinator::new(home.path()));
    let error = competing
        .acquire(thread_id)
        .expect_err("the reservation clone must retain the filesystem writer lock");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);

    drop(retained);

    let _in_process_writer = coordination
        .writer
        .try_lock()
        .expect("final reservation drop must release the same-store writer mutex");
    let _external_writer = competing
        .acquire(thread_id)
        .expect("final reservation drop must release the filesystem writer lock");
}

#[tokio::test]
async fn external_writer_lock_rejects_segment_publication_and_fork_preparation() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create paginated thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated metadata");
    append_message(&store, thread_id, "locked source").await;
    store.flush_thread(thread_id).await.expect("flush source");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let stable_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read stable source");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("release store writer");

    let competing = Arc::new(WriterLockCoordinator::new(home.path()));
    let _competing_writer = competing
        .acquire(thread_id)
        .expect("acquire external writer lock");

    for params in [
        FreezeRolloutSegmentParams::snapshot(),
        FreezeRolloutSegmentParams::rotate(Vec::new()),
    ] {
        let error = store
            .freeze_thread_segment(thread_id, params)
            .await
            .expect_err("external writer must reject segment publication");
        assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    }
    for boundary in [
        ForkBoundary::Latest,
        ForkBoundary::BeforeTurn("unread-turn".to_string()),
    ] {
        let error = store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary,
            })
            .await
            .expect_err("external writer must reject fork preparation");
        assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    }

    assert_eq!(
        tokio::fs::read(stable_path.as_path())
            .await
            .expect("read unchanged source"),
        stable_bytes
    );
    assert!(
        !tokio::fs::try_exists(
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        )
        .await
        .expect("check immutable root")
    );

    let source_rollout_id = codex_rollout::rollout_id_from_path(&stable_path)
        .expect("source has a canonical rollout filename");
    let (source_lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(&stable_path)
        .await
        .expect("read complete source records");
    assert_eq!(parse_errors, 0);
    let source_end_ordinal_exclusive = source_lines
        .last()
        .and_then(|line| line.ordinal)
        .and_then(|ordinal| ordinal.checked_add(1))
        .expect("source has a native ordinal cutoff");
    let source_items = source_lines
        .into_iter()
        .map(|line| line.item)
        .collect::<Vec<_>>();
    for include_turns in [true, false] {
        let prepared = store
            .capture_external_paginated_fork(thread_id, source_rollout_id, include_turns)
            .await
            .expect("dedicated capture copies an externally owned native source");

        assert_eq!(prepared.source_thread_id, thread_id);
        assert_eq!(
            prepared.source_end_ordinal_exclusive,
            Some(source_end_ordinal_exclusive)
        );
        assert!(prepared.history_base.is_none());
        assert!(prepared.frozen_segment.is_none());
        assert!(prepared.interrupt_if_open);
        let copied = prepared
            .copied_history
            .as_ref()
            .expect("external capture returns child-owned full history");
        assert_eq!(
            serde_json::to_value(copied.as_ref()).expect("serialize copied history"),
            serde_json::to_value(&source_items).expect("serialize source history")
        );
        let expected_response = if include_turns {
            &source_items
        } else {
            prepared.model_context.as_ref()
        };
        assert_eq!(
            serde_json::to_value(prepared.response_history.as_ref())
                .expect("serialize response history"),
            serde_json::to_value(expected_response).expect("serialize expected response history")
        );
        assert_eq!(
            tokio::fs::read(&stable_path)
                .await
                .expect("read source after capture"),
            stable_bytes
        );
        let error = store
            .acquire_writer_lock(thread_id)
            .expect_err("external capture must leave the original writer lease intact");
        assert!(matches!(
            error,
            ThreadStoreError::Conflict { message }
                if message == format!("thread {thread_id} already has an active writer")
        ));
        assert!(
            !tokio::fs::try_exists(
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            )
            .await
            .expect("capture does not publish source segments")
        );
    }
}

#[tokio::test]
async fn external_paginated_capture_copies_ancestry_without_retaining_history_base() {
    let home = TempDir::new().expect("temp dir");
    let owner = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    owner
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create paginated source");
    owner
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated source");
    append_canonical_message(&owner, thread_id, "inherited source message").await;
    owner
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotate inherited source history");
    owner.flush_thread(thread_id).await.expect("flush source");
    let source_path = owner
        .live_rollout_path(thread_id)
        .await
        .expect("source continuation path");
    let source_bytes = tokio::fs::read(&source_path)
        .await
        .expect("read source before capture");
    let (source_lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(&source_path)
        .await
        .expect("read metadata-only source continuation");
    assert_eq!(parse_errors, 0);
    assert_eq!(source_lines.len(), 1);
    let RolloutItem::SessionMeta(source_meta) = &source_lines[0].item else {
        panic!("source continuation must begin with session metadata");
    };
    let history_base = source_meta
        .meta
        .history_base
        .as_ref()
        .expect("source continuation inherits the rotated history");
    let root_ordinal = source_lines[0].ordinal.expect("native metadata ordinal");
    assert_eq!(root_ordinal, history_base.end_ordinal_exclusive);
    let source_rollout_id = codex_rollout::rollout_id_from_path(&source_path)
        .expect("source has a canonical rollout filename");

    let reader = state_backed_store(home.path()).await;
    let prepared = reader
        .capture_external_paginated_fork(thread_id, source_rollout_id, true)
        .await
        .expect("capture the other store's live paginated source");
    assert_eq!(prepared.source_thread_id, thread_id);
    assert_eq!(
        prepared.source_end_ordinal_exclusive,
        Some(root_ordinal + 1)
    );
    assert!(prepared.history_base.is_none());
    assert!(prepared.frozen_segment.is_none());
    assert!(prepared.interrupt_if_open);
    let copied = prepared
        .copied_history
        .as_ref()
        .expect("external capture returns copied history");
    for history in [copied.as_ref(), prepared.model_context.as_ref()] {
        let Some(RolloutItem::SessionMeta(meta)) = history.first() else {
            panic!("captured history must begin with session metadata");
        };
        assert_eq!(meta.meta.id, thread_id);
        assert_eq!(meta.meta.history_mode, ThreadHistoryMode::Paginated);
        assert!(meta.meta.history_base.is_none());
        assert!(has_canonical_message(history, "inherited source message"));
    }
    assert_eq!(
        serde_json::to_value(prepared.response_history.as_ref())
            .expect("serialize full response history"),
        serde_json::to_value(copied.as_ref()).expect("serialize copied history")
    );
    assert_eq!(
        tokio::fs::read(&source_path)
            .await
            .expect("read source after capture"),
        source_bytes
    );
    let error = reader
        .acquire_writer_lock(thread_id)
        .expect_err("capture must retain the other store's writer lease");
    assert!(matches!(
        error,
        ThreadStoreError::Conflict { message }
            if message == format!("thread {thread_id} already has an active writer")
    ));

    append_canonical_message(&owner, thread_id, "owner append after capture").await;
    owner
        .flush_thread(thread_id)
        .await
        .expect("original writer still appends while the capture is retained");
    assert!(!has_canonical_message(copied, "owner append after capture"));
    assert!(!has_canonical_message(
        &prepared.model_context,
        "owner append after capture"
    ));
    owner
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown source owner");
}

#[tokio::test]
async fn direct_snapshot_reserves_a_mutable_referenced_owner_in_uuid_order() {
    let low = ThreadId::from_string("00000000-0000-4000-8000-000000000001").expect("low thread id");
    let high =
        ThreadId::from_string("ffffffff-ffff-4fff-bfff-ffffffffffff").expect("high thread id");
    for (child_id, parent_id) in [(low, high), (high, low)] {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        store
            .create_thread(create_params(parent_id, ThreadHistoryMode::Legacy))
            .await
            .expect("create parent");
        store
            .persist_thread(parent_id, PersistContext::Standard)
            .await
            .expect("persist parent");
        append_message(&store, parent_id, "mutable parent").await;
        store.flush_thread(parent_id).await.expect("flush parent");
        let parent_path = store
            .live_rollout_path(parent_id)
            .await
            .expect("parent path");
        let parent_segment_id = codex_rollout::read_session_meta_line(parent_path.as_path())
            .await
            .expect("read parent metadata")
            .meta
            .segment_id;

        store
            .create_thread(create_params(child_id, ThreadHistoryMode::Legacy))
            .await
            .expect("create child");
        store
            .persist_thread(child_id, PersistContext::Standard)
            .await
            .expect("persist child");
        store
            .append_items(AppendThreadItemsParams {
                thread_id: child_id,
                items: vec![RolloutItem::RolloutReference(RolloutReferenceItem {
                    rollout_id: Some(parent_id),
                    rollout_path: parent_path,
                    thread_id: Some(parent_id),
                    rollout_timestamp: None,
                    segment_id: parent_segment_id,
                    max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                    nth_user_message: None,
                    compacted_replacement_history_filter_texts: None,
                })],
            })
            .await
            .expect("append mutable parent reference");
        store.flush_thread(child_id).await.expect("flush child");
        store
            .shutdown_thread(parent_id)
            .await
            .expect("release parent writer");
        store
            .shutdown_thread(child_id)
            .await
            .expect("release child writer");

        let competing = Arc::new(WriterLockCoordinator::new(home.path()));
        let _parent_writer = competing
            .acquire(parent_id)
            .expect("acquire external parent writer");
        let error = store
            .freeze_thread_segment(child_id, FreezeRolloutSegmentParams::snapshot())
            .await
            .expect_err("mutable parent writer must reject direct snapshot");
        assert!(matches!(error, ThreadStoreError::Conflict { .. }));
        assert!(
            !tokio::fs::try_exists(
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            )
            .await
            .expect("check immutable root")
        );
    }
}

#[tokio::test]
async fn direct_snapshot_does_not_reserve_a_valid_immutable_referenced_owner() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let parent_id = ThreadId::new();
    store
        .create_thread(create_params(parent_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create parent");
    store
        .persist_thread(parent_id, PersistContext::Standard)
        .await
        .expect("persist parent");
    append_message(&store, parent_id, "immutable parent").await;
    let parent = store
        .freeze_thread_segment(parent_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("snapshot parent");
    store
        .shutdown_thread(parent_id)
        .await
        .expect("release parent writer");

    let child_id = ThreadId::new();
    store
        .create_thread(create_params(child_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create child");
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![RolloutItem::RolloutReference(parent.reference.clone())],
        })
        .await
        .expect("append immutable parent reference");
    store.flush_thread(child_id).await.expect("flush child");
    store
        .shutdown_thread(child_id)
        .await
        .expect("release child writer");
    assert!(
        super::reference_has_valid_recorded_immutable_candidate(
            &store,
            &parent.reference,
            parent_id,
        )
        .await,
        "the recorded parent reference must authenticate its immutable snapshot"
    );

    let competing = Arc::new(WriterLockCoordinator::new(home.path()));
    let _parent_writer = competing
        .acquire(parent_id)
        .expect("acquire external parent writer");
    let child_snapshot = store
        .freeze_thread_segment(child_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .unwrap_or_else(|error| {
            panic!(
                "immutable parent {parent_id} must not block child {child_id} snapshot: {error:?}"
            )
        });
    assert_eq!(
        child_snapshot.reference.rollout_path,
        parent.reference.rollout_path
    );
    assert_eq!(
        child_snapshot.reference.segment_id,
        parent.reference.segment_id
    );
}

#[tokio::test]
async fn resumed_segmented_legacy_history_preserves_projected_item_identity() {
    assert_resumed_segmented_legacy_history_preserves_projected_item_identity(false, false).await;
}

#[tokio::test]
async fn resumed_compressed_segmented_legacy_history_preserves_projected_item_identity() {
    assert_resumed_segmented_legacy_history_preserves_projected_item_identity(true, false).await;
}

#[tokio::test]
async fn compressed_active_legacy_backfill_preserves_decoded_offsets_and_projected_item_identity() {
    assert_resumed_segmented_legacy_history_preserves_projected_item_identity(true, true).await;
}

#[tokio::test]
async fn legacy_projection_length_counts_all_compressed_frames() {
    let home = TempDir::new().expect("temp dir");
    let plain = home.path().join("rollout.jsonl");
    let compressed = plain.with_extension("jsonl.zst");
    let records = [b"first record\n".as_slice(), b"second record\n".as_slice()];
    let mut frames = Vec::new();
    for record in records {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).expect("encoder");
        encoder
            .set_pledged_src_size(Some(record.len() as u64))
            .expect("pledged size");
        std::io::Write::write_all(&mut encoder, record).expect("encode record");
        frames.extend(encoder.finish().expect("complete frame"));
    }
    std::fs::write(&compressed, &frames).expect("write frames");
    for path in [&plain, &compressed] {
        assert_eq!(
            super::super::live_writer::legacy_rollout_jsonl_len(path)
                .await
                .expect("decoded length"),
            records
                .iter()
                .map(|record| record.len() as u64)
                .sum::<u64>()
        );
    }
    assert!(!plain.exists());
    assert_eq!(std::fs::read(compressed).expect("unchanged frames"), frames);
}

async fn assert_resumed_segmented_legacy_history_preserves_projected_item_identity(
    compress_predecessor: bool,
    compress_active: bool,
) {
    let home = TempDir::new().expect("temp dir");
    let thread_id = ThreadId::new();
    let params = create_params(thread_id, ThreadHistoryMode::Legacy);
    let metadata = params.metadata.clone();
    let store = state_backed_store(home.path()).await;
    store
        .create_thread(params)
        .await
        .expect("create legacy thread");
    append_message(&store, thread_id, "first indexed message").await;
    let first_segment = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("index first legacy segment");
    append_message(&store, thread_id, "second indexed message").await;
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read active rollout path");
    let history = store
        .read_thread_by_rollout_path(
            rollout_path.clone(),
            /*include_archived*/ true,
            /*include_history*/ true,
        )
        .await
        .expect("load canonical resumed history")
        .history
        .expect("canonical resumed history")
        .items;
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown initial recorder");
    if compress_predecessor {
        compress_rollout_for_test(&first_segment.reference.rollout_path);
    }

    let rollout_id = ThreadId::new();
    let file_name = rollout_path
        .file_name()
        .and_then(|name| name.to_str())
        .expect("canonical rollout file name");
    let selected_path = rollout_path.with_file_name(format!(
        "{}_{rollout_id}.jsonl",
        file_name
            .strip_suffix(".jsonl")
            .expect("plain rollout suffix")
    ));
    tokio::fs::rename(rollout_path.as_path(), selected_path.as_path())
        .await
        .expect("rename selected physical rollout");
    let selected_jsonl_len = tokio::fs::metadata(&selected_path)
        .await
        .expect("selected JSONL metadata")
        .len();
    let (physical_selected_path, compressed_active_bytes) = if compress_active {
        compress_rollout_for_test(&selected_path);
        let physical_path = selected_path.with_extension("jsonl.zst");
        let bytes = std::fs::read(&physical_path).expect("compressed active bytes");
        (physical_path, Some(bytes))
    } else {
        (selected_path.clone(), None)
    };
    let state_db = store.state_db().await.expect("state runtime");
    let mut selected_metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        physical_selected_path.clone(),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    selected_metadata = selected_metadata.with_history_mode(ThreadHistoryMode::Legacy);
    selected_metadata = selected_metadata.with_cwd(home.path().to_path_buf());
    state_db
        .upsert_thread(&selected_metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select replacement physical rollout");
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open existing history projection");
    let original_thread_projection = sqlx::query_as::<_, (i64, i64, i64)>(
        r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?),
    next_rollout_byte_offset
FROM thread_history_projection_state
WHERE thread_id = ?
"#,
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("snapshot original thread projection");

    let resumed = state_backed_store(home.path()).await;
    super::super::live_writer::backfill_segmented_legacy_projection(
        &resumed,
        thread_id,
        physical_selected_path.as_path(),
    )
    .await
    .expect("backfill selected physical rollout projection");
    assert_eq!(
        super::super::thread_history::projection_state(&resumed, rollout_id)
            .await
            .expect("read selected projection")
            .expect("selected projection exists")
            .next_byte_offset,
        selected_jsonl_len
    );
    assert!(
        super::super::thread_history::has_complete_segmented_legacy_projection(&resumed, thread_id)
            .await
            .expect("check selected legacy projection")
    );
    if let Some(bytes) = compressed_active_bytes {
        // A second backfill exercises the current-projection reducer, not just reconstruction.
        super::super::live_writer::backfill_segmented_legacy_projection(
            &resumed,
            thread_id,
            &physical_selected_path,
        )
        .await
        .expect("reuse compressed active projection");
        assert!(!selected_path.exists());
        assert_eq!(
            std::fs::read(&physical_selected_path).expect("unchanged compressed active"),
            bytes
        );
    }
    if compress_predecessor {
        assert!(!first_segment.reference.rollout_path.exists());
        assert!(
            first_segment
                .reference
                .rollout_path
                .with_extension("jsonl.zst")
                .exists()
        );
    }
    assert_eq!(
        resumed
            .projected_history_position(thread_id)
            .await
            .expect("read selected projection position")
            .expect("selected projection position")
            .thread_id,
        rollout_id
    );
    resumed
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(physical_selected_path),
            history: Some(Arc::new(history)),
            include_archived: true,
            metadata,
        })
        .await
        .expect("restore canonical legacy history reducer");
    append_message(&resumed, thread_id, "third indexed message").await;
    let frozen = resumed
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("preserve restored projection across rotation");
    assert_eq!(frozen.reference.thread_id, Some(thread_id));
    assert_eq!(frozen.reference.rollout_id, Some(rollout_id));
    append_message(&resumed, thread_id, "fourth indexed message").await;

    let canonical = resumed
        .read_thread_by_rollout_path(
            selected_path.clone(),
            /*include_archived*/ true,
            /*include_history*/ true,
        )
        .await
        .expect("load canonical history after resume and rotation")
        .history
        .expect("canonical history after resume")
        .items;
    let mut builder = ThreadHistoryBuilder::new();
    for item in &canonical {
        if let Some(item) = codex_rollout::persisted_rollout_item(item, ThreadHistoryMode::Legacy) {
            builder.handle_rollout_item_with_changes(item.as_ref());
        }
    }
    let expected_items: Vec<_> = builder
        .finish()
        .into_iter()
        .flat_map(|turn| {
            turn.items.into_iter().map(move |item| {
                (
                    turn.id.clone(),
                    item.id().to_string(),
                    serde_json::to_value(item.payload)
                        .expect("serialize canonical history payload"),
                    item.started_at_ms,
                    item.completed_at_ms,
                )
            })
        })
        .collect();
    let pool = codex_state::open_thread_history_db(&resumed.config.sqlite)
        .await
        .expect("open existing history projection");
    let indexed_items = sqlx::query_as::<_, (String, String, String, Option<i64>, Option<i64>)>(
        "SELECT turn_id, item_id, item_json, started_at_ms, completed_at_ms FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(rollout_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read projected history items")
    .into_iter()
    .map(|(turn_id, item_id, item_json, started_at_ms, completed_at_ms)| {
        (
            turn_id,
            item_id,
            serde_json::from_str::<serde_json::Value>(&item_json)
                .expect("decode projected history item"),
            started_at_ms,
            completed_at_ms,
        )
    })
    .collect::<Vec<_>>();
    assert_eq!(indexed_items, expected_items);
    let projected_offset = super::super::thread_history::projection_state(&resumed, rollout_id)
        .await
        .expect("read resumed projection state")
        .expect("resumed history projection exists")
        .next_byte_offset;
    assert_eq!(
        projected_offset,
        tokio::fs::metadata(selected_path)
            .await
            .expect("read resumed rollout length")
            .len()
    );
    let preserved_thread_projection = sqlx::query_as::<_, (i64, i64, i64)>(
        r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?),
    next_rollout_byte_offset
FROM thread_history_projection_state
WHERE thread_id = ?
"#,
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("read preserved original thread projection");
    assert_eq!(preserved_thread_projection, original_thread_projection);
}

#[tokio::test]
async fn segmented_legacy_resume_without_canonical_history_never_claims_partial_projection() {
    let home = TempDir::new().expect("temp dir");
    let thread_id = ThreadId::new();
    let params = create_params(thread_id, ThreadHistoryMode::Legacy);
    let metadata = params.metadata.clone();
    let store = state_backed_store(home.path()).await;
    store
        .create_thread(params)
        .await
        .expect("create legacy thread");
    append_message(&store, thread_id, "immutable predecessor message").await;
    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("index initial legacy history");
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read active rollout path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown initial recorder");
    let predecessor_path = frozen.reference.rollout_path;
    let predecessor_bytes = tokio::fs::read(&predecessor_path)
        .await
        .expect("read immutable predecessor");
    let active_bytes = tokio::fs::read(&rollout_path)
        .await
        .expect("read active rollout before failed resume");
    let pool = codex_state::open_thread_history_db(&store.config.sqlite)
        .await
        .expect("open existing history database");
    let projection_query = r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?),
    (SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ?)
"#;
    let original_projection = sqlx::query_as::<_, (i64, i64, Option<i64>)>(projection_query)
        .bind(thread_id.to_string())
        .bind(thread_id.to_string())
        .bind(thread_id.to_string())
        .fetch_one(&pool)
        .await
        .expect("snapshot original projection");
    tokio::fs::remove_file(&predecessor_path)
        .await
        .expect("remove unavailable immutable predecessor");

    let resumed = state_backed_store(home.path()).await;
    let error = resumed
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(rollout_path.clone()),
            history: None,
            include_archived: true,
            metadata: metadata.clone(),
        })
        .await
        .expect_err("resume requires the complete canonical history");
    assert!(
        matches!(&error, ThreadStoreError::Internal { message }
            if message.contains("failed to materialize thread history")
                && message.contains("could not be resolved")),
        "unexpected resume error: {error:?}"
    );
    assert!(!resumed.live_recorders.lock().await.contains_key(&thread_id));
    let append_error = resumed
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![user_message_item("must not append after failed resume")],
        })
        .await
        .expect_err("failed resume must not install a partial writer");
    assert!(
        matches!(append_error, ThreadStoreError::ThreadNotFound { thread_id: missing }
            if missing == thread_id)
    );
    assert_eq!(
        tokio::fs::read(&rollout_path)
            .await
            .expect("read active rollout after failed resume"),
        active_bytes
    );
    let final_projection = sqlx::query_as::<_, (i64, i64, Option<i64>)>(projection_query)
        .bind(thread_id.to_string())
        .bind(thread_id.to_string())
        .bind(thread_id.to_string())
        .fetch_one(&pool)
        .await
        .expect("read projection after failed resume");
    assert_eq!(final_projection, original_projection);

    tokio::fs::write(&predecessor_path, predecessor_bytes)
        .await
        .expect("restore canonical predecessor");
    let history = resumed
        .resume_thread(ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(rollout_path),
            history: None,
            include_archived: true,
            metadata,
        })
        .await
        .expect("failed resume must release ownership for a valid retry");
    assert!(history.iter().any(|item| {
        matches!(item, RolloutItem::EventMsg { event: EventMsg::UserMessage(message), .. }
            if message.message == "immutable predecessor message")
    }));
    append_message(&resumed, thread_id, "complete resumed message").await;
    resumed
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown restored recorder");
    assert!(
        resumed.live_recorders.lock().await.is_empty(),
        "restored recorder must release its writer"
    );
}

#[tokio::test]
async fn repeated_freeze_without_local_items_reuses_existing_reference() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    append_message(&store, thread_id, "shared prefix").await;

    let first = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze first segment");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let stable_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read stable rollout");

    let second = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("reuse frozen segment");

    assert_eq!(second.reference.rollout_path, first.reference.rollout_path);
    assert_eq!(second.reference.segment_id, first.reference.segment_id);
    assert_eq!(
        tokio::fs::read(stable_path)
            .await
            .expect("reread stable rollout"),
        stable_bytes
    );
}

#[tokio::test]
async fn snapshot_stabilizes_nested_references_to_legacy_mutable_rollouts() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let parent_id = ThreadId::default();
    store
        .create_thread(create_params(parent_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create parent");
    store
        .persist_thread(parent_id, PersistContext::Standard)
        .await
        .expect("persist parent");
    append_message(&store, parent_id, "stable inherited prefix").await;
    store.flush_thread(parent_id).await.expect("flush parent");
    let parent_path = store
        .live_rollout_path(parent_id)
        .await
        .expect("parent rollout path");
    let parent_meta = codex_rollout::read_session_meta_line(parent_path.as_path())
        .await
        .expect("read parent metadata");
    let parent_reference = RolloutReferenceItem {
        rollout_id: None,
        rollout_path: parent_path,
        thread_id: Some(parent_id),
        rollout_timestamp: None,
        segment_id: parent_meta.meta.segment_id,
        max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    };

    let child_id = ThreadId::default();
    store
        .create_thread(create_params(child_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create child");
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![RolloutItem::RolloutReference(parent_reference)],
        })
        .await
        .expect("append legacy child reference");
    store.flush_thread(child_id).await.expect("flush child");
    let child_path = store
        .live_rollout_path(child_id)
        .await
        .expect("child rollout path");
    let child_meta = codex_rollout::read_session_meta_line(child_path.as_path())
        .await
        .expect("read child metadata");

    let grandchild_id = ThreadId::default();
    store
        .create_thread(create_params(grandchild_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create grandchild");
    store
        .persist_thread(grandchild_id, PersistContext::Standard)
        .await
        .expect("persist grandchild");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: grandchild_id,
            items: vec![RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: None,
                rollout_path: child_path,
                thread_id: Some(child_id),
                rollout_timestamp: None,
                segment_id: child_meta.meta.segment_id,
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            })],
        })
        .await
        .expect("append legacy grandchild reference");
    store
        .flush_thread(grandchild_id)
        .await
        .expect("flush grandchild");

    let frozen = store
        .freeze_thread_segment(grandchild_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze legacy reference graph");
    append_message(&store, parent_id, "later mutable parent append").await;
    store.flush_thread(parent_id).await.expect("flush append");

    let frozen_lines = RolloutRecorder::load_rollout_lines(frozen.reference.rollout_path.as_path())
        .await
        .expect("load frozen child segment")
        .0;
    let RolloutItem::RolloutReference(stabilized_parent) = &frozen_lines[1].item else {
        panic!("frozen child segment must retain its parent reference");
    };
    assert!(
        stabilized_parent.rollout_path.starts_with(
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        )
    );
    let logical_items = codex_rollout::materialize_rollout_items(
        home.path(),
        frozen.reference.rollout_path.as_path(),
    )
    .await
    .expect("materialize stabilized graph");
    assert!(has_message(&logical_items, "stable inherited prefix"));
    assert!(!has_message(&logical_items, "later mutable parent append"));
}

#[tokio::test]
async fn snapshot_stabilizes_512_same_thread_segments() {
    const SEGMENT_COUNT: usize = 512;

    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::new();
    let segment_ids = (0..SEGMENT_COUNT)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let paths = segment_ids
        .iter()
        .map(|segment_id| {
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment_id.to_string())
                .join(format!("rollout-2026-08-03T00-00-00-{thread_id}.jsonl"))
        })
        .collect::<Vec<_>>();

    for index in 0..SEGMENT_COUNT {
        let mut lines = vec![RolloutLine {
            timestamp: "2026-08-03T00:00:00Z".to_string(),
            ordinal: Some(0),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    session_id: thread_id.into(),
                    id: thread_id,
                    segment_id: Some(segment_ids[index]),
                    history_mode: ThreadHistoryMode::Legacy,
                    ..SessionMeta::default()
                },
                git: None,
            })),
        }];
        if let Some(previous_index) = index.checked_sub(1) {
            lines.push(RolloutLine {
                timestamp: "2026-08-03T00:00:01Z".to_string(),
                ordinal: Some(1),
                item: RolloutItem::RolloutReference(RolloutReferenceItem {
                    rollout_id: None,
                    rollout_path: paths[previous_index].clone(),
                    thread_id: Some(thread_id),
                    rollout_timestamp: None,
                    segment_id: Some(segment_ids[previous_index]),
                    max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                    nth_user_message: None,
                    compacted_replacement_history_filter_texts: None,
                }),
            });
        }
        std::fs::create_dir_all(paths[index].parent().expect("segment directory"))
            .expect("create immutable segment directory");
        let records = lines
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()
            .expect("serialize immutable segment");
        std::fs::write(paths[index].as_path(), format!("{}\n", records.join("\n")))
            .expect("write immutable segment");
    }

    let root_reference = RolloutReferenceItem {
        rollout_id: None,
        rollout_path: paths[SEGMENT_COUNT - 1].clone(),
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(segment_ids[SEGMENT_COUNT - 1]),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    };
    let mut active_references = std::collections::HashSet::new();
    let reservation = store
        .reserve_rollout_writers(&[])
        .await
        .expect("reserve immutable snapshot traversal");
    let stabilized = stabilize_rollout_reference(
        &store,
        root_reference.clone(),
        &mut active_references,
        /*depth*/ 0,
        &reservation,
    )
    .await
    .expect("ordinary immutable segments must not exhaust fork depth");

    assert_eq!(stabilized.rollout_path, root_reference.rollout_path);
    assert!(active_references.is_empty());

    let overflow_segment = SegmentId::new();
    let overflow_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(overflow_segment.to_string())
        .join(format!("rollout-2026-08-03T00-00-00-{thread_id}.jsonl"));
    std::fs::create_dir_all(overflow_path.parent().expect("segment directory"))
        .expect("create overflowing segment directory");
    let overflow_lines = [
        RolloutLine {
            timestamp: "2026-08-03T00:00:00Z".to_string(),
            ordinal: Some(0),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    session_id: thread_id.into(),
                    id: thread_id,
                    segment_id: Some(overflow_segment),
                    history_mode: ThreadHistoryMode::Legacy,
                    ..SessionMeta::default()
                },
                git: None,
            })),
        },
        RolloutLine {
            timestamp: "2026-08-03T00:00:01Z".to_string(),
            ordinal: Some(1),
            item: RolloutItem::RolloutReference(root_reference),
        },
    ];
    let records = overflow_lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .expect("serialize overflowing segment");
    std::fs::write(overflow_path.as_path(), format!("{}\n", records.join("\n")))
        .expect("write overflowing segment");
    let overflow_reference = RolloutReferenceItem {
        rollout_id: None,
        rollout_path: overflow_path.clone(),
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(overflow_segment),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    };
    let stabilized = stabilize_rollout_reference(
        &store,
        overflow_reference,
        &mut active_references,
        /*depth*/ 0,
        &reservation,
    )
    .await
    .expect("same-thread snapshots must remain readable beyond 512 segments");
    assert_eq!(stabilized.rollout_path, overflow_path);
    assert!(active_references.is_empty());
}

#[tokio::test]
async fn snapshot_rejects_cross_thread_references_past_fork_depth_limit() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let reference = RolloutReferenceItem {
        rollout_id: None,
        rollout_path: home.path().join("unresolved-cross-thread.jsonl"),
        thread_id: Some(ThreadId::new()),
        rollout_timestamp: None,
        segment_id: Some(SegmentId::new()),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    };
    let reservation = store
        .reserve_rollout_writers(&[])
        .await
        .expect("reserve bounded traversal");

    let error = stabilize_rollout_reference(
        &store,
        reference,
        &mut std::collections::HashSet::new(),
        codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
        &reservation,
    )
    .await
    .expect_err("fork depth must remain bounded");

    assert!(error.to_string().contains("maximum depth"));
}

#[tokio::test]
async fn snapshots_after_append_get_new_identity_and_unchanged_snapshots_reuse_it() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    append_message(&store, thread_id, "first snapshot").await;

    let first = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze first snapshot");
    append_message(&store, thread_id, "second snapshot").await;
    store.flush_thread(thread_id).await.expect("flush append");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let stable_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read stable rollout");

    let second = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze changed snapshot");
    let third = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("reuse unchanged snapshot");

    assert_ne!(first.reference.segment_id, second.reference.segment_id);
    assert_ne!(first.reference.rollout_path, second.reference.rollout_path);
    assert_eq!(third.reference.segment_id, second.reference.segment_id);
    assert_eq!(third.reference.rollout_path, second.reference.rollout_path);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = tokio::fs::metadata(second.reference.rollout_path.as_path())
            .await
            .expect("read snapshot permissions")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    let installed_lines =
        RolloutRecorder::load_rollout_lines(second.reference.rollout_path.as_path())
            .await
            .expect("load installed snapshot")
            .0;
    assert_eq!(
        snapshot_segment_id(installed_lines.as_slice()).expect("rehash installed snapshot"),
        second.reference.segment_id.expect("snapshot segment ID")
    );
    assert_eq!(
        tokio::fs::read(stable_path)
            .await
            .expect("reread stable rollout"),
        stable_bytes
    );
}

#[tokio::test]
async fn snapshot_identity_ignores_source_segment_id_and_object_insertion_order() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let mut first = RolloutRecorder::load_rollout_lines(stable_path.as_path())
        .await
        .expect("load first source")
        .0;
    let mut second = first.clone();
    let RolloutItem::SessionMeta(first_meta) = &mut first[0].item else {
        panic!("first source must start with session metadata");
    };
    first_meta.meta.segment_id = Some(SegmentId::new());
    let RolloutItem::SessionMeta(second_meta) = &mut second[0].item else {
        panic!("second source must start with session metadata");
    };
    second_meta.meta.segment_id = Some(SegmentId::new());

    let mut first_state = serde_json::Map::new();
    first_state.insert("z".to_string(), serde_json::json!(1));
    first_state.insert("a".to_string(), serde_json::json!(2));
    let mut second_state = serde_json::Map::new();
    second_state.insert("a".to_string(), serde_json::json!(2));
    second_state.insert("z".to_string(), serde_json::json!(1));
    first.push(RolloutLine {
        timestamp: "2026-07-14T00:00:00Z".to_string(),
        ordinal: None,
        item: RolloutItem::WorldState(WorldStateItem::full(first_state)),
    });
    second.push(RolloutLine {
        timestamp: "2026-07-14T00:00:00Z".to_string(),
        ordinal: None,
        item: RolloutItem::WorldState(WorldStateItem::full(second_state)),
    });

    assert_eq!(
        snapshot_segment_id(first.as_slice()).expect("hash first source"),
        snapshot_segment_id(second.as_slice()).expect("hash second source")
    );
}

#[tokio::test]
async fn full_history_child_storage_does_not_scale_with_parent_history() {
    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        let (small_parent_bytes, small_children_bytes) =
            stored_parent_and_children_bytes(history_mode, /*parent_message_count*/ 1).await;
        let (large_parent_bytes, large_children_bytes) =
            stored_parent_and_children_bytes(history_mode, /*parent_message_count*/ 128).await;

        assert!(
            large_parent_bytes > small_parent_bytes.saturating_add(32 * 1_024),
            "large parent fixture must be substantially larger for {history_mode:?}: \
             small={small_parent_bytes}, large={large_parent_bytes}"
        );
        assert!(
            large_children_bytes.abs_diff(small_children_bytes) < 1_024,
            "child rollout storage must not scale with parent history for {history_mode:?}: \
             small={small_children_bytes}, large={large_children_bytes}"
        );
    }
}

#[tokio::test]
async fn segmentless_legacy_history_freezes_under_initial() {
    assert_segmentless_source_freezes(ThreadHistoryMode::Legacy).await;
}

#[tokio::test]
async fn segmentless_paginated_history_freezes_under_initial() {
    assert_segmentless_source_freezes(ThreadHistoryMode::Paginated).await;
}

#[tokio::test]
async fn legacy_rotation_canonicalizes_malformed_historical_records() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create legacy thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy thread");
    append_message(&store, thread_id, "before malformed records").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let original_meta = codex_rollout::read_session_meta_line(stable_path.as_path())
        .await
        .expect("read source metadata");
    append_malformed_historical_records(stable_path.as_path()).await;

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("legacy rotation should discard unreadable ordinary records");
    let (segment_items, segment_thread_id, parse_errors) =
        RolloutRecorder::load_rollout_items(frozen.reference.rollout_path.as_path())
            .await
            .expect("read sanitized immutable segment");
    assert_eq!(segment_thread_id, Some(thread_id));
    assert_eq!(parse_errors, 0);
    assert!(has_message(&segment_items, "before malformed records"));
    let segment_meta =
        codex_rollout::read_session_meta_line(frozen.reference.rollout_path.as_path())
            .await
            .expect("read sanitized segment metadata");
    assert_eq!(segment_meta.meta.segment_id, original_meta.meta.segment_id);
    assert_eq!(frozen.reference.segment_id, original_meta.meta.segment_id);

    append_message(&store, thread_id, "after malformed records").await;
    store
        .flush_thread(thread_id)
        .await
        .expect("flush continuation");
    let logical_items =
        codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
            .await
            .expect("strict reference reader should accept sanitized predecessor");
    assert!(has_message(&logical_items, "before malformed records"));
    assert!(has_message(&logical_items, "after malformed records"));
}

#[tokio::test]
async fn legacy_snapshot_canonicalizes_malformed_historical_records() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create legacy thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist legacy thread");
    append_message(&store, thread_id, "before malformed records").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    append_malformed_historical_records(stable_path.as_path()).await;

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("legacy snapshot should discard unreadable ordinary records");
    let (segment_items, segment_thread_id, parse_errors) =
        RolloutRecorder::load_rollout_items(frozen.reference.rollout_path.as_path())
            .await
            .expect("read sanitized snapshot");
    assert_eq!(segment_thread_id, Some(thread_id));
    assert_eq!(parse_errors, 0);
    assert!(has_message(&segment_items, "before malformed records"));
}

#[tokio::test]
async fn paginated_rotation_rejects_malformed_historical_records() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create paginated thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist paginated thread");
    append_message(&store, thread_id, "before malformed records").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    append_malformed_historical_records(stable_path.as_path()).await;

    let error = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect_err("paginated rollouts must reject skipped historical records");
    assert!(error.to_string().contains("invalid record"));
}

#[tokio::test]
async fn legacy_rotation_rejects_malformed_rollout_reference_records() {
    for reference_type in ["rollout_reference", "fork_reference"] {
        let home = TempDir::new().expect("temp dir");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let thread_id = ThreadId::default();
        store
            .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
            .await
            .expect("create legacy thread");
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await
            .expect("persist legacy thread");
        store.flush_thread(thread_id).await.expect("flush thread");
        let stable_path = store
            .live_rollout_path(thread_id)
            .await
            .expect("stable path");
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(stable_path.as_path())
            .await
            .expect("open legacy rollout");
        let reference = serde_json::json!({
            "timestamp": "2025-01-03T12:00:01Z",
            "type": reference_type,
            "payload": {},
        });
        file.write_all(
            serde_json::to_string(&reference)
                .expect("serialize malformed reference")
                .as_bytes(),
        )
        .await
        .expect("append malformed reference");
        file.write_all(b"\n")
            .await
            .expect("finish malformed reference");
        file.flush().await.expect("flush malformed reference");

        let error = store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
            .expect_err("malformed rollout references must remain fatal");
        assert!(error.to_string().contains("invalid rollout reference"));
    }
}

#[tokio::test]
async fn cancelling_snapshot_install_removes_only_its_temporary_file() {
    assert_cancelled_segment_install(/*snapshot*/ true, /*published*/ false).await;
    assert_cancelled_segment_install(/*snapshot*/ true, /*published*/ true).await;
}

#[tokio::test]
async fn cancelling_immutable_install_removes_only_its_temporary_file() {
    assert_cancelled_segment_install(/*snapshot*/ false, /*published*/ false).await;
    assert_cancelled_segment_install(/*snapshot*/ false, /*published*/ true).await;
}

async fn assert_cancelled_segment_install(snapshot: bool, published: bool) {
    let home = TempDir::new().expect("temp dir");
    let source = home.path().join("source.jsonl");
    let destination = home.path().join("segment.jsonl");
    let unrelated = home.path().join("segment.jsonl.install-unrelated.tmp");
    let lines = ["first", "second"].map(|message| RolloutLine {
        timestamp: "2026-10-15T00:00:00Z".to_string(),
        ordinal: None,
        item: user_message_item(message),
    });
    let mut expected = Vec::new();
    for line in super::canonical_snapshot_lines(&lines, None).expect("encode snapshot") {
        expected.extend_from_slice(&line);
        expected.push(b'\n');
    }
    tokio::fs::write(&source, &expected).await.expect("source");
    tokio::fs::write(&unrelated, b"unrelated")
        .await
        .expect("unrelated temp");
    let pause = Arc::new(super::ImmutableSegmentInstallPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    super::IMMUTABLE_SEGMENT_INSTALL_PAUSES
        .lock()
        .expect("install pauses")
        .insert((destination.clone(), published), Arc::clone(&pause));
    let task_source = source.clone();
    let task_destination = destination.clone();
    let install = tokio::spawn(async move {
        if snapshot {
            super::install_snapshot_segment(&lines, &task_destination, None).await
        } else {
            install_immutable_segment(&task_source, &task_destination).await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("reach install cancellation boundary");
    let temporary = std::fs::read_dir(home.path())
        .expect("list staged files")
        .map(|entry| entry.expect("directory entry").path())
        .find(|path| path != &unrelated && path.to_string_lossy().ends_with(".tmp"))
        .expect("owned temporary file exists before cancellation");
    if snapshot && !published {
        // The hook flushes the first record before the second record is written.
        let partial_len = std::fs::metadata(&temporary)
            .expect("temporary metadata")
            .len();
        assert!(partial_len > 0 && partial_len < expected.len() as u64);
    }
    install.abort();
    assert!(install.await.expect_err("cancel installer").is_cancelled());
    assert!(
        !temporary.exists(),
        "cancelled installation leaked its temporary file"
    );
    assert_eq!(
        tokio::fs::read(&source).await.expect("original source"),
        expected
    );
    assert_eq!(
        tokio::fs::read(&unrelated).await.expect("unrelated temp"),
        b"unrelated"
    );
    if published {
        assert_eq!(
            tokio::fs::read(&destination)
                .await
                .expect("published destination"),
            expected
        );
    } else {
        assert!(!destination.exists());
    }
}

#[tokio::test]
async fn immutable_install_missing_source_removes_temporary_file() {
    let home = TempDir::new().expect("temp dir");
    let source = home.path().join("missing.jsonl");
    let destination = home.path().join("segment.jsonl");
    install_immutable_segment(&source, &destination)
        .await
        .expect_err("missing source must fail");
    assert_eq!(
        std::fs::read_dir(home.path()).expect("directory").count(),
        0
    );
}

#[tokio::test]
async fn snapshot_install_success_and_conflict_remove_temporary_files() {
    let home = TempDir::new().expect("temp dir");
    let destination = home.path().join("segment.jsonl");
    let lines = [RolloutLine {
        timestamp: "2026-10-15T00:00:00Z".to_string(),
        ordinal: None,
        item: user_message_item("original"),
    }];
    super::install_snapshot_segment(&lines, &destination, None)
        .await
        .expect("install snapshot");
    let original = tokio::fs::read(&destination)
        .await
        .expect("original snapshot");
    super::install_snapshot_segment(&lines, &destination, None)
        .await
        .expect("reuse snapshot");
    let different = [RolloutLine {
        item: user_message_item("different"),
        ..lines[0].clone()
    }];
    assert!(matches!(
        super::install_snapshot_segment(&different, &destination, None).await,
        Err(ThreadStoreError::Conflict { .. })
    ));
    assert_eq!(
        tokio::fs::read(&destination)
            .await
            .expect("preserved snapshot"),
        original
    );
    assert_eq!(
        std::fs::read_dir(home.path()).expect("directory").count(),
        1
    );
}

#[tokio::test]
async fn immutable_install_copies_source_and_rejects_different_existing_contents() {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    let home = TempDir::new().expect("temp dir");
    let source = home.path().join("source.jsonl");
    let destination = home.path().join("segments").join("segment.jsonl");
    tokio::fs::write(source.as_path(), b"frozen prefix")
        .await
        .expect("write source");
    #[cfg(unix)]
    tokio::fs::set_permissions(source.as_path(), std::fs::Permissions::from_mode(0o664))
        .await
        .expect("make source permissive");

    install_immutable_segment(source.as_path(), destination.as_path())
        .await
        .expect("install immutable copy");
    #[cfg(unix)]
    {
        assert_eq!(
            tokio::fs::metadata(source.as_path())
                .await
                .expect("read source permissions")
                .permissions()
                .mode()
                & 0o777,
            0o664
        );
        assert_eq!(
            tokio::fs::metadata(destination.as_path())
                .await
                .expect("read destination permissions")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    tokio::fs::write(source.as_path(), b"mutated source")
        .await
        .expect("mutate source");
    assert_eq!(
        tokio::fs::read(destination.as_path())
            .await
            .expect("read immutable copy"),
        b"frozen prefix"
    );

    tokio::fs::write(source.as_path(), b"frozen prefix")
        .await
        .expect("restore identical source");
    #[cfg(unix)]
    tokio::fs::set_permissions(
        destination.as_path(),
        std::fs::Permissions::from_mode(0o664),
    )
    .await
    .expect("make identical destination permissive");
    install_immutable_segment(source.as_path(), destination.as_path())
        .await
        .expect("accept identical immutable copy");
    #[cfg(unix)]
    assert_eq!(
        tokio::fs::metadata(destination.as_path())
            .await
            .expect("read repaired destination permissions")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    tokio::fs::write(source.as_path(), b"different prefix")
        .await
        .expect("write conflicting source");
    #[cfg(unix)]
    tokio::fs::set_permissions(
        destination.as_path(),
        std::fs::Permissions::from_mode(0o664),
    )
    .await
    .expect("make conflicting destination permissive");
    let destination_before_conflict = tokio::fs::read(destination.as_path())
        .await
        .expect("read destination before conflict");
    let err = install_immutable_segment(source.as_path(), destination.as_path())
        .await
        .expect_err("reject conflicting immutable copy");
    assert!(
        err.to_string().contains("different contents"),
        "unexpected error: {err}"
    );
    assert_eq!(
        tokio::fs::read(destination.as_path())
            .await
            .expect("read destination after conflict"),
        destination_before_conflict
    );
    assert_eq!(
        std::fs::read_dir(destination.parent().expect("segment directory"))
            .expect("list installed segments")
            .count(),
        1,
        "success and conflict must remove their temporary files"
    );
    #[cfg(unix)]
    assert_eq!(
        tokio::fs::metadata(destination.as_path())
            .await
            .expect("read conflicting destination permissions")
            .permissions()
            .mode()
            & 0o777,
        0o664
    );
}

#[cfg(unix)]
#[tokio::test]
async fn immutable_install_rejects_existing_symlink_without_mutating_its_target() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::fs::symlink;

    let home = TempDir::new().expect("temp dir");
    let source = home.path().join("source.jsonl");
    let target = home.path().join("external-target.jsonl");
    let destination = home.path().join("segments").join("segment.jsonl");
    tokio::fs::write(source.as_path(), b"same bytes")
        .await
        .expect("write source");
    tokio::fs::write(target.as_path(), b"same bytes")
        .await
        .expect("write external target");
    tokio::fs::set_permissions(target.as_path(), std::fs::Permissions::from_mode(0o664))
        .await
        .expect("make target permissive");
    tokio::fs::create_dir_all(destination.parent().expect("destination parent"))
        .await
        .expect("create destination parent");
    symlink(target.as_path(), destination.as_path()).expect("create destination symlink");

    let error = install_immutable_segment(source.as_path(), destination.as_path())
        .await
        .expect_err("immutable publication must reject a destination symlink");
    assert!(matches!(error, ThreadStoreError::Conflict { .. }));
    assert!(
        tokio::fs::symlink_metadata(destination.as_path())
            .await
            .expect("read destination symlink")
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        tokio::fs::read(target.as_path())
            .await
            .expect("read unchanged target"),
        b"same bytes"
    );
    assert_eq!(
        tokio::fs::metadata(target.as_path())
            .await
            .expect("read unchanged target mode")
            .permissions()
            .mode()
            & 0o777,
        0o664
    );
}

#[tokio::test]
async fn unloaded_freeze_replaces_stable_rollout_without_installing_a_writer() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    append_message(&store, thread_id, "closed prefix").await;
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown thread");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze unloaded segment");
    assert!(
        store.live_rollout_path(thread_id).await.is_err(),
        "unloaded freeze must not install a live writer"
    );
    assert!(
        tokio::fs::try_exists(stable_path.as_path())
            .await
            .expect("check stable path")
    );
    let logical_items =
        codex_rollout::materialize_rollout_items(home.path(), stable_path.as_path())
            .await
            .expect("materialize unloaded history");
    assert!(has_message(&logical_items, "closed prefix"));
    assert_eq!(frozen.reference.thread_id, Some(thread_id));
    assert_eq!(
        frozen.reference.segment_id,
        frozen.source_session_meta.meta.segment_id
    );
}

#[tokio::test]
async fn paginated_freeze_continues_ordinals_and_resets_only_projection_offset() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let config = test_config(home.path());
    let sqlite = config.sqlite.clone();
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze paginated segment");
    assert_eq!(frozen.next_rollout_ordinal, Some(1));
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let (lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(stable_path.as_path())
        .await
        .expect("read replacement rollout");
    assert_eq!(parse_errors, 0);
    assert_eq!(
        lines.iter().map(|line| line.ordinal).collect::<Vec<_>>(),
        vec![Some(1)]
    );

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_items(
                    thread_id,
                    "turn-after-freeze",
                    "item-after-freeze",
                    "after paginated freeze",
                )[1]
                .clone(),
            ],
        })
        .await
        .expect("append after paginated freeze");
    store
        .flush_thread(thread_id)
        .await
        .expect("flush append after paginated freeze");
    let (lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(stable_path.as_path())
        .await
        .expect("read appended replacement rollout");
    assert_eq!(parse_errors, 0);
    assert_eq!(
        lines.iter().map(|line| line.ordinal).collect::<Vec<_>>(),
        vec![Some(1), Some(2)]
    );

    let pool = codex_state::open_thread_history_db(&sqlite)
        .await
        .expect("open history db");
    let projection_state = sqlx::query_as::<_, (i64, i64)>(
        "SELECT next_rollout_byte_offset, next_rollout_ordinal FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(
        codex_rollout::rollout_id_from_path(stable_path.as_path())
            .expect("active rollout id")
            .to_string(),
    )
    .fetch_one(&pool)
    .await
    .expect("read projection state");
    let replacement_len = i64::try_from(
        tokio::fs::metadata(stable_path)
            .await
            .expect("replacement metadata")
            .len(),
    )
    .expect("replacement length");
    assert_eq!(projection_state, (replacement_len, 3));
}

#[tokio::test]
async fn paginated_snapshot_preserves_clean_ordinal_gaps() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create native thread");
    append_canonical_message(&store, thread_id, "before the ordinal gap").await;
    append_canonical_message(&store, thread_id, "after the ordinal gap").await;
    store.flush_thread(thread_id).await.expect("flush source");
    let source_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("source path");
    let (mut lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(&source_path)
        .await
        .expect("read source");
    assert_eq!(parse_errors, 0);
    assert_eq!(lines.len(), 3);
    lines[2].ordinal = Some(7);
    let mut source = Vec::new();
    for line in &lines {
        serde_json::to_writer(&mut source, line).expect("encode recovered record");
        source.push(b'\n');
    }
    tokio::fs::write(&source_path, &source)
        .await
        .expect("install clean recovered history");

    for _ in 0..2 {
        let frozen = store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::snapshot())
            .await
            .expect("snapshot recovered history");
        assert_eq!(frozen.next_rollout_ordinal, Some(8));
        assert_eq!(
            frozen.history_base.map(|base| base.end_ordinal_exclusive),
            Some(8)
        );
        let (snapshot, _, snapshot_parse_errors) =
            RolloutRecorder::load_rollout_lines(&frozen.reference.rollout_path)
                .await
                .expect("read native snapshot");
        assert_eq!(snapshot_parse_errors, 0);
        assert_eq!(
            snapshot.iter().map(|line| line.ordinal).collect::<Vec<_>>(),
            vec![Some(0), Some(1), Some(7)]
        );
        let (_, next_ordinal, _, repeated, repaired) = super::validate_source_rollout(
            &store,
            &frozen.reference.rollout_path,
            thread_id,
            frozen.reference.rollout_id.unwrap(),
            super::SourceRolloutValidation::Snapshot,
        )
        .await
        .expect("validate the immutable snapshot as a later fork source");
        assert_eq!(next_ordinal, Some(8));
        assert!(!repaired);
        assert_eq!(
            serde_json::to_value(&repeated).expect("serialize repeated snapshot"),
            serde_json::to_value(&snapshot).expect("serialize first snapshot")
        );
        assert_eq!(
            tokio::fs::read(&source_path)
                .await
                .expect("unchanged source"),
            source
        );
    }
    // Rotation must not close a gap by reusing an ordinal.
    assert!(
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&source_path).unwrap(), source);
}

#[tokio::test]
async fn paginated_freeze_repairs_repeated_checkpoint_boundary_ordinals() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_items(
                    thread_id,
                    "turn-before-repair",
                    "item-before-repair",
                    "before repair",
                )[1]
                .clone(),
            ],
        })
        .await
        .expect("append before repair");
    store
        .flush_thread(thread_id)
        .await
        .expect("flush before repair");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    let (mut lines, _, parse_errors) = RolloutRecorder::load_rollout_lines(&stable_path)
        .await
        .expect("read source rollout");
    assert_eq!(parse_errors, 0);
    assert_eq!(lines.len(), 2);
    lines[1].ordinal = lines[0].ordinal;
    let mut corrupted = Vec::new();
    for line in &lines {
        serde_json::to_writer(&mut corrupted, line).expect("encode corrupted record");
        corrupted.push(b'\n');
    }
    let token_count = br#"{"timestamp":"2026-08-14T00:00:00Z","ordinal":2,"type":"event_msg","payload":{"type":"token_count","info":null,"rate_limits":{"primary":{"used_percent":5.0,"window_minutes":300,"resets_at":1786689000},"secondary":{"used_percent":12.5,"window_minutes":10080,"resets_at":1787292000}}}}"#;
    corrupted.extend_from_slice(token_count);
    corrupted.push(b'\n');
    tokio::fs::write(&stable_path, corrupted)
        .await
        .expect("install repeated ordinal fixture");

    let prepared = store
        .prepare_fork(PrepareForkParams {
            thread_id,
            boundary: ForkBoundary::Latest,
        })
        .await
        .expect("persistent fork must repair repeated ordinals before projection");
    let snapshot = prepared
        .frozen_segment
        .as_ref()
        .expect("persistent fork snapshot");
    assert_eq!(snapshot.next_rollout_ordinal, Some(3));
    let (snapshot_lines, _, snapshot_parse_errors) =
        RolloutRecorder::load_rollout_lines(&snapshot.reference.rollout_path)
            .await
            .expect("read repaired snapshot");
    assert_eq!(snapshot_parse_errors, 0);
    assert_eq!(
        snapshot_lines
            .iter()
            .map(|line| line.ordinal)
            .collect::<Vec<_>>(),
        vec![Some(0), Some(1), Some(2)]
    );
    assert!(snapshot_lines.iter().any(|line| matches!(
        line.item,
        RolloutItem::EventMsg {
            event: EventMsg::TokenCount(_),
            ..
        }
    )));
    drop(prepared);

    let rotated = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("rotation must replace the corrupted active rollout");
    assert_eq!(rotated.next_rollout_ordinal, Some(3));
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_items(
                    thread_id,
                    "turn-after-repair",
                    "item-after-repair",
                    "after repair",
                )[1]
                .clone(),
            ],
        })
        .await
        .expect("append after repair");
    store
        .flush_thread(thread_id)
        .await
        .expect("flush after repair");
    let (active_lines, _, active_parse_errors) = RolloutRecorder::load_rollout_lines(&stable_path)
        .await
        .expect("read repaired active rollout");
    assert_eq!(active_parse_errors, 0);
    assert_eq!(
        active_lines
            .iter()
            .map(|line| line.ordinal)
            .collect::<Vec<_>>(),
        vec![Some(3), Some(4)]
    );
}

#[tokio::test]
async fn paginated_child_projection_contains_only_child_local_rows() {
    let home = TempDir::new().expect("temp dir");
    let store = state_backed_store(home.path()).await;
    let config = test_config(home.path());
    let sqlite = config.sqlite.clone();
    let parent_id = ThreadId::default();
    store
        .create_thread(create_params(parent_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create parent");
    store
        .persist_thread(parent_id, PersistContext::Standard)
        .await
        .expect("persist parent");
    append_turn(
        &store,
        parent_id,
        "parent-turn",
        "parent-item",
        "parent content",
    )
    .await;
    let frozen = store
        .freeze_thread_segment(parent_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze parent");

    let child_id = ThreadId::default();
    let mut child_params = create_params(child_id, ThreadHistoryMode::Paginated);
    child_params.forked_from_id = Some(parent_id);
    child_params.initial_rollout_ordinal = frozen
        .next_rollout_ordinal
        .expect("paginated continuation ordinal");
    store
        .create_thread(child_params)
        .await
        .expect("create child");
    store
        .persist_thread(child_id, PersistContext::Standard)
        .await
        .expect("persist child");
    store
        .append_items(AppendThreadItemsParams {
            thread_id: child_id,
            items: vec![RolloutItem::RolloutReference(frozen.reference)],
        })
        .await
        .expect("append inherited reference");
    append_turn(
        &store,
        child_id,
        "child-turn",
        "child-item",
        "child content",
    )
    .await;

    let pool = codex_state::open_thread_history_db(&sqlite)
        .await
        .expect("open history db");
    let projected_turn_ids = sqlx::query_scalar::<_, String>(
        "SELECT turn_id FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(child_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read child turns");
    let projected_item_ids = sqlx::query_scalar::<_, String>(
        "SELECT item_id FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
    )
    .bind(child_id.to_string())
    .fetch_all(&pool)
    .await
    .expect("read child items");
    assert_eq!(projected_turn_ids, vec!["child-turn"]);
    assert_eq!(projected_item_ids, vec!["child-item"]);
}

#[tokio::test]
async fn missing_immutable_segment_fails_strict_history_read() {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Legacy))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    append_message(&store, thread_id, "before freeze").await;
    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze segment");
    tokio::fs::remove_file(frozen.reference.rollout_path)
        .await
        .expect("remove immutable segment");

    let err = store
        .load_history(crate::LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect_err("missing reference must fail");
    assert!(
        err.to_string().contains("could not be resolved"),
        "unexpected error: {err}"
    );
}

async fn assert_segmentless_source_freezes(history_mode: ThreadHistoryMode) {
    let home = TempDir::new().expect("temp dir");
    let store = if history_mode == ThreadHistoryMode::Paginated {
        state_backed_store(home.path()).await
    } else {
        LocalThreadStore::new(test_config(home.path()), /*state_db*/ None)
    };
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id, history_mode))
        .await
        .expect("create thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist thread");
    append_message(&store, thread_id, "legacy segment prefix").await;
    store.flush_thread(thread_id).await.expect("flush thread");
    let stable_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("stable path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("shutdown thread");
    remove_segment_id(stable_path.as_path()).await;
    let source_bytes = tokio::fs::read(stable_path.as_path())
        .await
        .expect("read segmentless source");

    let frozen = store
        .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
        .await
        .expect("freeze segmentless source");
    assert_eq!(frozen.source_session_meta.meta.segment_id, None);
    assert_eq!(frozen.reference.segment_id, None);
    if history_mode == ThreadHistoryMode::Paginated {
        assert!(
            frozen.reference.rollout_path.starts_with(
                home.path()
                    .join(codex_rollout::SESSIONS_SUBDIR)
                    .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
            )
        );
        assert!(frozen.history_base.is_some());
    } else {
        assert_eq!(
            frozen
                .reference
                .rollout_path
                .parent()
                .and_then(|path| path.file_name())
                .and_then(|name| name.to_str()),
            Some("initial")
        );
    }
    assert_eq!(
        tokio::fs::read(frozen.reference.rollout_path.as_path())
            .await
            .expect("read immutable segment"),
        source_bytes
    );
    let replacement_path = if history_mode == ThreadHistoryMode::Paginated {
        store
            .read_thread(crate::ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await
            .expect("read paginated continuation")
            .rollout_path
            .expect("paginated continuation path")
    } else {
        stable_path
    };
    let replacement_meta = codex_rollout::read_session_meta_line(replacement_path.as_path())
        .await
        .expect("read replacement metadata");
    assert!(replacement_meta.meta.segment_id.is_some());
    assert_eq!(replacement_meta.meta.history_mode, history_mode);
}

async fn state_backed_store(codex_home: &Path) -> LocalThreadStore {
    let config = test_config(codex_home);
    let state_db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state db");
    LocalThreadStore::new(config, Some(state_db))
}

#[tokio::test]
#[ignore = "writes an interoperability fixture to FRODEX_HISTORY_BASE_COMPAT_HOME"]
async fn exports_native_history_base_compatibility_fixture() {
    let home = PathBuf::from(
        std::env::var_os("FRODEX_HISTORY_BASE_COMPAT_HOME")
            .expect("FRODEX_HISTORY_BASE_COMPAT_HOME must name an empty fixture directory"),
    );
    tokio::fs::create_dir_all(home.as_path())
        .await
        .expect("create compatibility fixture home");
    let store = state_backed_store(home.as_path()).await;
    let state_db = store.state_db().await.expect("state runtime");
    // This fixture starts with no history to backfill. The consumer must preserve the
    // selected rollout instead of rebuilding its catalog from immutable segments.
    state_db
        .mark_backfill_complete(/*last_watermark*/ None)
        .await
        .expect("mark empty compatibility fixture backfilled");
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .expect("create compatibility thread");
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .expect("persist compatibility thread");
    // Raw ThreadStore writes do not publish metadata like LiveThread writes do.
    // Register the initial rollout so rotation advances the selected path normally.
    let mut metadata = codex_state::ThreadMetadataBuilder::new(
        thread_id,
        store
            .live_rollout_path(thread_id)
            .await
            .expect("read initial compatibility rollout path"),
        chrono::Utc::now(),
        SessionSource::Exec,
    );
    metadata = metadata.with_history_mode(ThreadHistoryMode::Paginated);
    metadata = metadata.with_cwd(home.clone());
    state_db
        .upsert_thread(&metadata.build(store.config.default_model_provider_id.as_str()))
        .await
        .expect("select initial compatibility rollout");

    let turns = [
        ("frodex-segment-turn-0", "frodex-segment-item-0"),
        ("frodex-segment-turn-1", "frodex-segment-item-1"),
        ("frodex-segment-turn-2", "frodex-segment-item-2"),
        ("frodex-active-turn", "frodex-active-item"),
    ];
    for (index, (turn_id, item_id)) in turns.iter().enumerate() {
        append_turn(&store, thread_id, turn_id, item_id, turn_id).await;
        store
            .flush_thread(thread_id)
            .await
            .expect("flush compatibility segment");
        if index + 1 < turns.len() {
            store
                .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
                .await
                .expect("rotate compatibility segment");
        }
    }
    let rollout_path = store
        .live_rollout_path(thread_id)
        .await
        .expect("read compatibility rollout path");
    store
        .shutdown_thread(thread_id)
        .await
        .expect("close compatibility writer");

    let session_meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
        .await
        .expect("read compatibility metadata");
    assert_eq!(session_meta.meta.id, thread_id);
    assert!(session_meta.meta.history_base.is_some());
    assert_eq!(
        state_db
            .get_thread(thread_id)
            .await
            .expect("read compatibility thread metadata")
            .expect("compatibility thread metadata")
            .rollout_path,
        rollout_path
    );
    let manifest = serde_json::json!({
        "thread_id": thread_id,
        "rollout_path": rollout_path,
        "turn_ids": turns.map(|(turn_id, _)| turn_id),
    });
    tokio::fs::write(
        home.join("frodex-history-base-compatibility.json"),
        serde_json::to_vec_pretty(&manifest).expect("serialize compatibility manifest"),
    )
    .await
    .expect("write compatibility manifest");
}

#[tokio::test]
#[ignore = "reads a fixture after the official alpha.20 compatibility consumer appends to it"]
async fn imports_official_alpha20_append_to_native_history_base_fixture() {
    let home = PathBuf::from(
        std::env::var_os("FRODEX_HISTORY_BASE_COMPAT_HOME")
            .expect("FRODEX_HISTORY_BASE_COMPAT_HOME must name the consumed fixture directory"),
    );
    let manifest: serde_json::Value = serde_json::from_slice(
        &tokio::fs::read(home.join("frodex-history-base-compatibility.json"))
            .await
            .expect("read compatibility manifest"),
    )
    .expect("parse compatibility manifest");
    let thread_id = ThreadId::from_string(
        manifest["thread_id"]
            .as_str()
            .expect("compatibility thread id"),
    )
    .expect("parse compatibility thread id");
    let rollout_path = PathBuf::from(
        manifest["rollout_path"]
            .as_str()
            .expect("compatibility rollout path"),
    );
    let mut expected_turn_ids = manifest["turn_ids"]
        .as_array()
        .expect("compatibility turn ids")
        .iter()
        .map(|turn_id| turn_id.as_str().expect("compatibility turn id"))
        .collect::<Vec<_>>();
    let inherited_turn_ids = expected_turn_ids.clone();
    let official_parent_turn_id = manifest["upstream_parent_turn_id"]
        .as_str()
        .expect("official alpha.20 parent turn id");
    let official_child_turn_id = manifest["upstream_child_turn_id"]
        .as_str()
        .expect("official alpha.20 child turn id");
    expected_turn_ids.push(official_parent_turn_id);
    let store = state_backed_store(home.as_path()).await;

    let history = store
        .read_thread_by_rollout_path(
            rollout_path,
            /*include_archived*/ true,
            /*include_history*/ true,
        )
        .await
        .expect("Frodex reloads the upstream-mutated lineage")
        .history
        .expect("complete compatibility history");
    for turn_id in &expected_turn_ids {
        assert_eq!(
            history
                .items
                .iter()
                .filter(|item| {
                    matches!(
                        item,
                        RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
                            if event.turn_id == *turn_id
                    )
                })
                .count(),
            1,
            "turn {turn_id} must occur exactly once"
        );
    }
    assert!(
        store
            .rebuild_history_projection(thread_id)
            .await
            .expect("rebuild upstream-mutated projection")
    );
    let turns = store
        .list_turns(crate::ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 20,
            sort_direction: crate::SortDirection::Asc,
            items_view: crate::StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("list upstream-mutated turns");
    assert_eq!(
        turns
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        expected_turn_ids
    );
    assert!(
        store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::Latest,
            })
            .await
            .expect("prepare fork after upstream append")
            .history_base
            .is_some()
    );

    let child_thread_id = ThreadId::from_string(
        manifest["upstream_child_thread_id"]
            .as_str()
            .expect("official alpha.20 child thread id"),
    )
    .expect("parse official alpha.20 child thread id");
    let child_history = store
        .read_thread(crate::ReadThreadParams {
            thread_id: child_thread_id,
            include_archived: false,
            include_history: true,
        })
        .await
        .expect("Frodex reads the official alpha.20 child")
        .history
        .expect("complete official alpha.20 child history");
    for turn_id in &inherited_turn_ids {
        assert_eq!(
            child_history
                .items
                .iter()
                .filter(|item| {
                    matches!(
                        item,
                        RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
                            if event.turn_id == *turn_id
                    )
                })
                .count(),
            1,
            "parent turn {turn_id} must occur exactly once in the upstream child"
        );
    }
    assert_eq!(
        child_history
            .items
            .iter()
            .filter(|item| {
                matches!(
                    item,
                    RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
                    if event.turn_id == official_child_turn_id
                )
            })
            .count(),
        1
    );
    assert!(
        store
            .prepare_fork(PrepareForkParams {
                thread_id: child_thread_id,
                boundary: ForkBoundary::Latest,
            })
            .await
            .expect("Frodex prepares a fork from the official alpha.20 child")
            .history_base
            .is_some()
    );
}

async fn staged_rollout_file_count(stable_path: &Path) -> usize {
    let stable_name = stable_path
        .file_name()
        .and_then(|name| name.to_str())
        .expect("stable rollout file name");
    let prefix = format!("{stable_name}.staged-");
    let mut entries = tokio::fs::read_dir(stable_path.parent().expect("rollout parent"))
        .await
        .expect("read rollout directory");
    let mut count = 0;
    while let Some(entry) = entries.next_entry().await.expect("read rollout entry") {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(prefix.as_str()) && name.ends_with(".tmp"))
        {
            count += 1;
        }
    }
    count
}

async fn stored_parent_and_children_bytes(
    history_mode: ThreadHistoryMode,
    parent_message_count: usize,
) -> (u64, u64) {
    let home = TempDir::new().expect("temp dir");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let parent_id = ThreadId::default();
    store
        .create_thread(create_params(parent_id, history_mode))
        .await
        .expect("create parent");
    store
        .persist_thread(parent_id, PersistContext::Standard)
        .await
        .expect("persist parent");
    for index in 0..parent_message_count {
        let turn_id = format!("parent-turn-{index}");
        let item_id = format!("parent-item-{index}");
        let content = format!("parent-{index}-{}", "x".repeat(1_024));
        append_turn(
            &store,
            parent_id,
            turn_id.as_str(),
            item_id.as_str(),
            content.as_str(),
        )
        .await;
    }
    let frozen = store
        .freeze_thread_segment(parent_id, FreezeRolloutSegmentParams::snapshot())
        .await
        .expect("freeze parent");
    let parent_bytes = tokio::fs::metadata(frozen.reference.rollout_path.as_path())
        .await
        .expect("read frozen parent metadata")
        .len();

    let mut children_bytes = 0;
    for _ in 0..3 {
        let child_id = ThreadId::default();
        let mut child_params = create_params(child_id, history_mode);
        child_params.forked_from_id = Some(parent_id);
        child_params.initial_rollout_ordinal = frozen.next_rollout_ordinal.unwrap_or_default();
        store
            .create_thread(child_params)
            .await
            .expect("create child");
        store
            .persist_thread(child_id, PersistContext::Standard)
            .await
            .expect("persist child");
        store
            .append_items(AppendThreadItemsParams {
                thread_id: child_id,
                items: vec![RolloutItem::RolloutReference(frozen.reference.clone())],
            })
            .await
            .expect("append child reference");
        store.flush_thread(child_id).await.expect("flush child");
        let child_path = store
            .live_rollout_path(child_id)
            .await
            .expect("child rollout path");
        let child_items = RolloutRecorder::load_rollout_items(child_path.as_path())
            .await
            .expect("read child rollout")
            .0;
        assert!(matches!(
            child_items.as_slice(),
            [
                RolloutItem::SessionMeta(_),
                RolloutItem::RolloutReference(_)
            ]
        ));
        children_bytes += tokio::fs::metadata(child_path)
            .await
            .expect("read child metadata")
            .len();
    }

    (parent_bytes, children_bytes)
}

async fn remove_segment_id(path: &std::path::Path) {
    let contents = tokio::fs::read_to_string(path).await.expect("read rollout");
    let mut lines = contents.lines();
    let first_line = lines.next().expect("session metadata line");
    let mut first_value =
        serde_json::from_str::<serde_json::Value>(first_line).expect("parse session metadata line");
    first_value
        .get_mut("payload")
        .and_then(serde_json::Value::as_object_mut)
        .expect("session metadata payload")
        .remove("segment_id")
        .expect("segment id");
    let mut rewritten = serde_json::to_string(&first_value).expect("serialize session metadata");
    // The paginated fixture has committed offsets for the original header.
    // Remove the segment ID without simulating a truncated file.
    rewritten.extend(std::iter::repeat_n(' ', first_line.len() - rewritten.len()));
    rewritten.push('\n');
    for line in lines {
        rewritten.push_str(line);
        rewritten.push('\n');
    }
    tokio::fs::write(path, rewritten)
        .await
        .expect("write segmentless rollout");
}

async fn append_message(store: &LocalThreadStore, thread_id: ThreadId, message: &str) {
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![RolloutItem::EventMsg(EventMsg::UserMessage(
                UserMessageEvent {
                    message: message.to_string(),
                    images: None,
                    local_images: Vec::new(),
                    text_elements: Vec::new(),
                    ..Default::default()
                },
            ))],
        })
        .await
        .expect("append message");
}

async fn append_canonical_message(store: &LocalThreadStore, thread_id: ThreadId, message: &str) {
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: vec![RolloutItem::ResponseItem(
                ResponseItem::Message {
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: message.to_string(),
                    }],
                    phase: None,
                    status: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            )],
        })
        .await
        .expect("append canonical message");
}

fn user_message_item(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
        message: message.to_string(),
        images: None,
        local_images: Vec::new(),
        text_elements: Vec::new(),
        ..Default::default()
    }))
}

async fn append_turn(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    turn_id: &str,
    item_id: &str,
    content: &str,
) {
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            items: turn_items(thread_id, turn_id, item_id, content),
        })
        .await
        .expect("append turn");
}

fn turn_items(
    thread_id: ThreadId,
    turn_id: &str,
    item_id: &str,
    content: &str,
) -> Vec<RolloutItem> {
    vec![
        RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
            client_turn_id: None,
            turn_id: turn_id.to_string(),
            root_turn_id: None,
            turn_attribution: None,
            trace_id: None,
            started_at: Some(10),
            model_context_window: None,
            collaboration_mode_kind: Default::default(),
        })),
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            thread_id,
            turn_id: turn_id.to_string(),
            content_token_count: None,
            item: TurnItem::UserMessage(UserMessageItem {
                id: item_id.to_string(),
                client_id: None,
                content: vec![UserInput::Text {
                    text: content.to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: None,
            completed_at_ms: 1,
        })),
        RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
            client_turn_id: None,
            turn_id: turn_id.to_string(),
            root_turn_id: None,
            last_agent_message: None,
            error: None,
            started_at: Some(10),
            completed_at: Some(20),
            duration_ms: Some(10_000),
            time_to_first_token_ms: None,
        })),
    ]
}

fn has_message(items: &[RolloutItem], message: &str) -> bool {
    items.iter().any(|item| {
        matches!(
            item,
            RolloutItem::EventMsg { event: EventMsg::UserMessage(event), .. } if event.message == message
        )
    })
}

fn has_canonical_message(items: &[RolloutItem], message: &str) -> bool {
    items.iter().any(|item| {
        let RolloutItem::ResponseItem(response_item) = item else {
            return false;
        };
        let ResponseItem::Message { content, .. } = &response_item.item else {
            return false;
        };
        content
            .iter()
            .any(|content| matches!(content, ContentItem::InputText { text } if text == message))
    })
}

fn checkpoint_replacement_message_count(items: &[RolloutItem], message: &str) -> usize {
    items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::Compacted(compacted) => compacted.replacement_history.as_deref(),
            _ => None,
        })
        .flatten()
        .filter(|response_item| {
            let ResponseItem::Message { content, .. } = &response_item.item else {
                return false;
            };
            content.iter().any(
                |content| matches!(content, ContentItem::InputText { text } if text == message),
            )
        })
        .count()
}

fn compaction_count(items: &[RolloutItem], message: &str) -> usize {
    items
        .iter()
        .filter(|item| {
            matches!(
                item,
                RolloutItem::Compacted(compacted) if compacted.message == message
            )
        })
        .count()
}

fn turn_message_count(items: &[RolloutItem], message: &str) -> usize {
    items
        .iter()
        .filter(|item| {
            let RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } = item
            else {
                return false;
            };
            let TurnItem::UserMessage(user_message) = &event.item else {
                return false;
            };
            user_message
                .content
                .iter()
                .any(|input| matches!(input, UserInput::Text { text, .. } if text == message))
        })
        .count()
}

fn certified_checkpoint(message: &str) -> CertifiedSegmentStateCheckpoint {
    certified_checkpoint_with_replacement(message, None)
}

fn certified_checkpoint_with_replacement(
    message: &str,
    replacement_message: Option<&str>,
) -> CertifiedSegmentStateCheckpoint {
    certified_checkpoint_with_item(
        message,
        replacement_message.map(|text| ResponseItem::Message {
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: text.to_string(),
            }],
            phase: None,
            status: None,
            encrypted_content: None,
            internal_chat_message_metadata_passthrough: None,
        }),
    )
}

fn certified_checkpoint_with_item(
    message: &str,
    replacement: Option<ResponseItem>,
) -> CertifiedSegmentStateCheckpoint {
    let window_id = codex_protocol::ContextWindowId::new_uuid_v7();
    let cwd: AbsolutePathBuf =
        serde_json::from_value(serde_json::json!("/tmp")).expect("absolute test cwd");
    CertifiedSegmentStateCheckpoint::new(
        CompactedItem {
            message: message.to_string(),
            replacement_history: Some(replacement.into_iter().map(Into::into).collect()),
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            window_number: Some(1),
            first_window_id: Some(window_id.clone()),
            previous_window_id: None,
            window_id: Some(window_id),
            resume_metadata: None,
            segment_state_checkpoint: None,
        },
        /*previous_turn_settings*/ None,
        /*world_state*/ None,
        /*reference_context*/ None,
        ThreadSettingsAppliedEvent {
            thread_id: None,
            thread_settings: ThreadSettingsSnapshot {
                spawn_environment_ids: None,
                spawn_service_tier_override: None,
                model: "test-model".to_string(),
                model_provider_id: "test-provider".to_string(),
                service_tier: None,
                approval_policy: AskForApproval::Never,
                approvals_reviewer: ApprovalsReviewer::User,
                requested_approvals_reviewer: None,
                permission_profile: PermissionProfile::workspace_write(),
                active_permission_profile: None,
                cwd: cwd.clone(),
                runtime_workspace_roots: Some(Vec::new()),
                environments: Some(TurnEnvironmentSelections::new(cwd, Vec::new()).into()),
                workspace_roots: Some(Vec::new()),
                profile_workspace_roots: Some(Vec::new()),
                windows_sandbox_level: Some(WindowsSandboxLevel::Disabled),
                disabled_plugin_ids: Vec::new(),
                guardian_retention: None,
                reasoning_effort: None,
                reasoning_summary: None,
                personality: None,
                collaboration_mode: CollaborationMode {
                    mode: ModeKind::Default,
                    settings: Settings {
                        model: "test-model".to_string(),
                        reasoning_effort: None,
                        developer_instructions: None,
                    },
                },
            },
        },
        TokenCountEvent {
            info: None,
            rate_limits: None,
        },
    )
    .expect("valid certified checkpoint")
}

async fn append_malformed_historical_records(path: &Path) {
    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .await
        .expect("open legacy rollout");
    file.write_all(
        b"{\"timestamp\":\"2025-01-03T12:00:01Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"historical_unknown_event\"}}\n",
    )
    .await
    .expect("append unsupported historical event");
    file.write_all(
        b"{\"timestamp\":\"2025-01-03T12:00:02Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"user_message\",\"message\":\"invalid\x01record\"}}\n",
    )
    .await
    .expect("append malformed historical event");
    file.flush().await.expect("flush historical records");
}

fn compress_rollout_for_test(path: &Path) {
    let compressed_path = path.with_extension("jsonl.zst");
    let compressed = zstd::stream::encode_all(
        std::fs::File::open(path).expect("open rollout for test compression"),
        /*level*/ 0,
    )
    .expect("compress rollout for projection rebuild");
    std::fs::write(&compressed_path, compressed)
        .expect("write compressed rollout for projection rebuild");
    std::fs::remove_file(path).expect("remove plain rollout after test compression");
}

fn create_params(thread_id: ThreadId, history_mode: ThreadHistoryMode) -> CreateThreadParams {
    CreateThreadParams {
        last_inherited_turn_id: None,
        creator_user_id: None,
        creator_account_id: None,
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        parent_thread_id: None,
        attached_thread: false,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "test_originator".to_string(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode,
        history_base: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        persistence_mode: crate::ThreadPersistenceMode::Durable,
        initial_rollout_ordinal: 0,
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: None,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(std::env::current_dir().expect("cwd")),
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
            rollout_image_mode: RolloutImageMode::Inline,
        },
    }
}

#[tokio::test]
async fn paginated_writer_keeps_committed_projection_on_uncertain_rotation() {
    let home = TempDir::new().unwrap();
    let store = Arc::new(state_backed_store(home.path()).await);
    let thread_id = ThreadId::new();
    let live = LiveThread::create(
        store.clone(),
        create_params(thread_id, ThreadHistoryMode::Paginated),
    )
    .await
    .unwrap();
    live.persist(PersistContext::Standard).await.unwrap();
    append_canonical_message(&store, thread_id, "source").await;
    let path = store.live_rollout_path(thread_id).await.unwrap();
    let original = std::fs::read(&path).unwrap();
    let before = super::super::thread_history::projection_state(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    inject_next_segment_durability_failure(thread_id);
    let outcome = live
        .persist_segment_checkpoint(FreezeRolloutSegmentParams::rotate_checkpoint(
            certified_checkpoint("replacement"),
        ))
        .await;
    assert!(matches!(
        outcome,
        SegmentCheckpointPersistenceOutcome::Indeterminate { .. }
    ));
    let after = super::super::thread_history::projection_state(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (after.next_byte_offset, after.next_ordinal),
        (before.next_byte_offset, before.next_ordinal)
    );
    assert!(
        live.append_items(&[user_message_item("later")])
            .await
            .is_err()
    );
    // Simulate losing the rename on host failure. No replacement checkpoint
    // may require bytes that are now absent from the surviving active inode.
    assert_ne!(std::fs::read(&path).unwrap(), original);
    std::fs::write(&path, &original).unwrap();
    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .unwrap()
        .items;
    assert!(has_canonical_message(&history, "source"));
    assert_eq!(compaction_count(&history, "replacement"), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn paginated_writer_publishes_the_synced_private_inode() {
    use std::os::unix::fs::MetadataExt;

    let home = TempDir::new().unwrap();
    let store = Arc::new(state_backed_store(home.path()).await);
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .unwrap();
    append_canonical_message(&store, thread_id, "before").await;
    let path = store.live_rollout_path(thread_id).await.unwrap();
    let pause = super::inject_rotation_publication_pause(thread_id);
    let rotating = store.clone();
    let task = tokio::spawn(async move {
        rotating
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    let staged = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(Result::unwrap)
        .find(|e| e.file_name().to_string_lossy().contains(".staged-"))
        .unwrap();
    let inode = std::fs::File::open(staged.path()).unwrap();
    let before = inode.metadata().unwrap();
    assert_eq!(before.mode() & 0o077, 0);
    pause.release.notify_one();
    task.await.unwrap().unwrap();
    let after = std::fs::metadata(&path).unwrap();
    assert_eq!((before.dev(), before.ino()), (after.dev(), after.ino()));
}

#[tokio::test]
async fn paginated_writer_fences_direct_projection_and_writes_after_failed_publication() {
    let home = TempDir::new().unwrap();
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .unwrap();
    append_canonical_message(&store, thread_id, "source").await;
    let path = store.live_rollout_path(thread_id).await.unwrap();
    inject_next_segment_durability_failure(thread_id);
    assert!(
        store
            .freeze_thread_segment(thread_id, FreezeRolloutSegmentParams::rotate(Vec::new()))
            .await
            .is_err()
    );
    let before = std::fs::read(&path).unwrap();
    assert!(store.flush_thread(thread_id).await.is_err());
    assert!(
        super::super::thread_history_materialization::materialize_to_sqlite(
            &store, thread_id, &path
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[tokio::test]
async fn unloaded_paginated_writer_cannot_freeze_a_shorter_ordinal_prefix() {
    let home = TempDir::new().unwrap();
    let store = state_backed_store(home.path()).await;
    let thread_id = ThreadId::new();
    store
        .create_thread(create_params(thread_id, ThreadHistoryMode::Paginated))
        .await
        .unwrap();
    store
        .persist_thread(thread_id, PersistContext::Standard)
        .await
        .unwrap();
    let path = store.live_rollout_path(thread_id).await.unwrap();
    let mut survivor = std::fs::read(&path).unwrap();
    append_canonical_message(&store, thread_id, "committed").await;
    store.shutdown_thread(thread_id).await.unwrap();
    let before = super::super::thread_history::projection_state(&store, thread_id)
        .await
        .unwrap()
        .unwrap();
    // Even with the right byte length, a replacement can be missing a committed record.
    survivor.resize(usize::try_from(before.next_byte_offset).unwrap(), b' ');
    std::fs::write(&path, &survivor).unwrap();
    for params in [
        FreezeRolloutSegmentParams::snapshot(),
        FreezeRolloutSegmentParams::rotate(Vec::new()),
    ] {
        let error = store
            .freeze_thread_segment(thread_id, params)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("history checkpoint"), "{error}");
        let after = super::super::thread_history::projection_state(&store, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (before.next_byte_offset, before.next_ordinal),
            (after.next_byte_offset, after.next_ordinal)
        );
        assert_eq!(std::fs::read(&path).unwrap(), survivor);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn staged_rollout_sync_rejects_a_failed_final_write() {
    use tokio::io::AsyncWriteExt;

    let home = TempDir::new().unwrap();
    let path = home.path().join("staged");
    std::fs::write(&path, b"prefix").unwrap();
    let mut file = tokio::fs::File::open(&path).await.unwrap();
    // Tokio accepts the bytes before the read-only descriptor rejects them.
    file.write_all(b"suffix").await.unwrap();
    assert!(super::sync_staged_rollout(&mut file).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"prefix");
}
