//! Verifies narrow SQLite activity updates preserve metadata and repair fallbacks.

use super::test_support::test_config;
use super::test_support::write_session_file_with_history_mode;
use super::*;
use crate::LiveThread;
use crate::ThreadPersistenceMetadata;
use chrono::Utc;
use codex_protocol::models::BaseInstructions;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::TokenUsage;
use codex_protocol::protocol::UserMessageEvent;
use pretty_assertions::assert_eq;
use std::sync::Arc;

#[tokio::test]
async fn deferred_creation_uses_writer_timestamp_for_any_thread_id() {
    let old_v7 =
        ThreadId::from_string("00000000-0000-7000-8000-000000000001").expect("valid old UUIDv7");
    let v4 = ThreadId::from_string("550e8400-e29b-41d4-a716-446655440000").expect("valid UUIDv4");
    for thread_id in [ThreadId::new(), old_v7, v4] {
        for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
            let home = tempfile::TempDir::new().expect("temp dir");
            let config = test_config(home.path());
            let runtime = codex_state::StateRuntime::init(
                config.sqlite.clone(),
                config.default_model_provider_id.clone(),
            )
            .await
            .expect("initialize state db");
            let store = Arc::new(LocalThreadStore::new(config, Some(runtime)));
            let before = Utc::now();
            let live = LiveThread::create(
                store.clone(),
                creation_params(thread_id, history_mode, home.path()),
            )
            .await
            .expect("create deferred rollout");
            let created_at = live.created_at();
            assert!(created_at >= before - chrono::Duration::seconds(1));
            assert!(created_at <= Utc::now());
            let path = store
                .live_rollout_path(thread_id)
                .await
                .expect("rollout path");
            assert!(!path.exists());

            live.persist(PersistContext::Standard)
                .await
                .expect("materialize rollout");
            let meta = codex_rollout::read_session_meta_line(&path)
                .await
                .expect("read session metadata");
            let from_rollout = chrono::DateTime::parse_from_rfc3339(&meta.meta.timestamp)
                .expect("recorded creation time")
                .with_timezone(&Utc);
            let stored = store
                .read_thread(ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                })
                .await
                .expect("read materialized thread");
            assert_eq!(created_at, from_rollout);
            assert_eq!(stored.created_at, from_rollout);
            live.shutdown().await.expect("close writer");
        }
    }
}

fn creation_params(
    thread_id: ThreadId,
    history_mode: ThreadHistoryMode,
    cwd: &std::path::Path,
) -> CreateThreadParams {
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
        history_mode,
        history_base: None,
        inherited_history_visibility: Default::default(),
        subagent_history_start_ordinal: None,
        persistence_mode: ThreadPersistenceMode::Durable,
        initial_rollout_ordinal: 0,
        initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
        runtime_workspace_roots: None,
        metadata: ThreadPersistenceMetadata {
            cwd: Some(cwd.to_path_buf()),
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
            rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
        },
    }
}

#[tokio::test]
async fn existing_indexed_creation_time_survives_resume_and_legacy_preview() {
    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        let home = tempfile::TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("initialize state db");
        let store = Arc::new(LocalThreadStore::new(config, Some(runtime)));
        let thread_id = ThreadId::new();
        let params = creation_params(thread_id, history_mode, home.path());
        let live = LiveThread::create(store.clone(), params.clone())
            .await
            .expect("create thread");
        let path = store
            .live_rollout_path(thread_id)
            .await
            .expect("rollout path");
        live.persist(PersistContext::Standard)
            .await
            .expect("materialize thread");
        let old_indexed_time =
            chrono::DateTime::from_timestamp(1_600_000_000, 0).expect("valid historical timestamp");
        assert_ne!(live.created_at(), old_indexed_time);
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id,
                patch: ThreadMetadataPatch {
                    created_at: Some(old_indexed_time),
                    ..Default::default()
                },
                include_archived: true,
            })
            .await
            .expect("simulate an older writer's indexed timestamp");
        live.shutdown().await.expect("close old writer");

        let (resumed, _) = LiveThread::resume(
            store.clone(),
            history_mode,
            ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(path.clone()),
                history: None,
                include_archived: true,
                metadata: params.metadata.clone(),
            },
            None,
        )
        .await
        .expect("resume old thread");
        assert_eq!(resumed.created_at(), old_indexed_time);
        for with_preview in [false, true] {
            if with_preview {
                let activity = if history_mode == ThreadHistoryMode::Legacy {
                    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
                        message: "first user message".to_string(),
                        ..Default::default()
                    }))
                } else {
                    RolloutItem::ResponseItem(
                        ResponseItem::Message {
                            id: None,
                            role: "user".to_string(),
                            content: vec![ContentItem::InputText {
                                text: "first user message".to_string(),
                            }],
                            phase: None,
                            status: None,
                            encrypted_content: None,
                            internal_chat_message_metadata_passthrough: None,
                        }
                        .into(),
                    )
                };
                resumed
                    .append_items(&[activity])
                    .await
                    .expect("append first user message");
            }
            let stored = store
                .read_thread(ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                })
                .await
                .expect("read current thread");
            assert_eq!(stored.created_at, old_indexed_time);
            if with_preview && history_mode == ThreadHistoryMode::Legacy {
                assert_eq!(stored.preview, "first user message");
            }
            let by_path = store
                .read_thread_by_rollout_path(path.clone(), true, false)
                .await
                .expect("read current rollout by path");
            assert_eq!(by_path.created_at, old_indexed_time);
        }
        resumed.shutdown().await.expect("close resumed writer");

        // The old writer's resume code did not preserve the indexed timestamp.
        // Simulate its metadata patch to document what a rollback can still change.
        let session_meta = codex_rollout::read_session_meta_line(&path)
            .await
            .expect("read session metadata");
        let rollout_time =
            crate::thread_metadata_sync::parse_session_timestamp(&session_meta.meta.timestamp)
                .expect("rollout creation timestamp");
        let old_resume = ResumeThreadParams {
            history_revision: None,
            thread_id,
            rollout_path: Some(path.clone()),
            history: Some(Arc::new(vec![RolloutItem::SessionMeta(Box::new(
                session_meta,
            ))])),
            include_archived: true,
            metadata: params.metadata,
        };
        let mut old_sync =
            crate::thread_metadata_sync::ThreadMetadataSync::for_resume(&old_resume, None);
        let old_update = old_sync
            .observe_appended_items(&[RolloutItem::ResponseItem(
                ResponseItem::Message {
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "rollback append".to_string(),
                    }],
                    phase: None,
                    status: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            )])
            .expect("old writer metadata patch");
        assert_eq!(old_update.patch.created_at, Some(rollout_time));
        store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id,
                patch: old_update.patch,
                include_archived: true,
            })
            .await
            .expect("apply simulated old-writer patch");
        let after_rollback = store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await
            .expect("read after simulated rollback");
        assert_eq!(after_rollback.created_at, rollout_time);
    }
}

#[tokio::test]
async fn activity_updates_repair_missing_rows_then_touch_only_activity_columns() {
    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        let home = tempfile::TempDir::new().expect("temp dir");
        let config = test_config(home.path());
        let runtime = codex_state::StateRuntime::init(
            config.sqlite.clone(),
            config.default_model_provider_id.clone(),
        )
        .await
        .expect("initialize state db");
        let pool = config
            .sqlite
            .open_read_write_pool(&config.sqlite.state_db_path())
            .await
            .expect("open SQL observer");
        let store = LocalThreadStore::new(config, Some(runtime.clone()));
        let id = uuid::Uuid::new_v4();
        let thread_id = ThreadId::from_string(&id.to_string()).expect("thread id");
        let path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T12-00-00",
            id,
            history_mode,
        )
        .expect("write canonical history");
        let mut params = UpdateThreadMetadataParams {
            thread_id,
            patch: ThreadMetadataPatch {
                updated_at: Some(Utc::now()),
                ..Default::default()
            },
            include_archived: false,
        };
        // Missing rows must still be reconstructed from their canonical history.
        store
            .update_thread_metadata(params.clone())
            .await
            .expect("reconstruct missing metadata");
        let mut expected = runtime
            .get_thread(thread_id)
            .await
            .expect("read repaired metadata")
            .expect("repaired row");
        assert_eq!(
            (&expected.rollout_path, expected.history_mode),
            (&path, history_mode)
        );
        sqlx::raw_sql(
            r#"
            CREATE TABLE timestamp_writes(kind TEXT);
            CREATE TRIGGER count_timestamp AFTER UPDATE OF updated_at_ms ON threads
            BEGIN INSERT INTO timestamp_writes VALUES ('timestamp'); END;
            CREATE TRIGGER count_full_row AFTER UPDATE OF title ON threads
            BEGIN INSERT INTO timestamp_writes VALUES ('full'); END;
            "#,
        )
        .execute(&pool)
        .await
        .expect("install write counters");

        store
            .update_thread_metadata(params.clone())
            .await
            .expect("touch existing metadata");
        let actual = runtime
            .get_thread(thread_id)
            .await
            .expect("read touched metadata")
            .expect("touched row");
        assert!(actual.updated_at > expected.updated_at);
        expected.updated_at = actual.updated_at;
        assert_eq!(actual, expected);
        let writes: Vec<String> =
            sqlx::query_scalar("SELECT kind FROM timestamp_writes ORDER BY rowid")
                .fetch_all(&pool)
                .await
                .expect("read write counters");
        assert_eq!(writes, vec!["timestamp"]);

        params.patch.token_usage = Some(TokenUsage {
            total_tokens: 123,
            ..Default::default()
        });
        store
            .update_thread_metadata(params.clone())
            .await
            .expect("update token usage");
        let actual = runtime
            .get_thread(thread_id)
            .await
            .expect("read token usage")
            .expect("updated row");
        assert!(actual.updated_at > expected.updated_at);
        expected.updated_at = actual.updated_at;
        expected.tokens_used = 123;
        assert_eq!(actual, expected);

        store
            .stage_pending_thread_metadata(
                thread_id,
                ThreadMetadataPatch {
                    model: Some("staged-model".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("stage metadata");
        store
            .update_thread_metadata(params.clone())
            .await
            .expect("apply staged metadata");
        let actual = runtime
            .get_thread(thread_id)
            .await
            .expect("read staged metadata")
            .expect("updated row");
        expected.model = Some("staged-model".to_string());
        expected.updated_at = actual.updated_at;
        assert_eq!(actual, expected);
        assert!(
            store
                .pending_thread_metadata
                .lock(thread_id)
                .await
                .is_none()
        );
        let mut writes: Vec<String> = sqlx::query_scalar("SELECT kind FROM timestamp_writes")
            .fetch_all(&pool)
            .await
            .expect("read write counters");
        writes.sort();
        assert_eq!(writes, vec!["full", "timestamp", "timestamp", "timestamp"]);

        sqlx::query(
            "UPDATE threads SET preview = '', first_user_message = 'older message' WHERE id = ?",
        )
        .bind(thread_id.to_string())
        .execute(&pool)
        .await
        .expect("prepare legacy preview");
        store
            .update_thread_metadata(params.clone())
            .await
            .expect("backfill preview");
        let repaired = runtime
            .get_thread(thread_id)
            .await
            .expect("read preview")
            .expect("thread");
        assert_eq!(repaired.preview.as_deref(), Some("older message"));

        let parent = ThreadId::new();
        let source = serde_json::json!({
            "subagent": { "thread_spawn": { "parent_thread_id": parent, "depth": 1 } }
        });
        sqlx::query("UPDATE threads SET source = ? WHERE id = ?")
            .bind(source.to_string())
            .bind(thread_id.to_string())
            .execute(&pool)
            .await
            .expect("prepare child missing its spawn edge");
        sqlx::raw_sql(
            "DELETE FROM timestamp_writes;
             CREATE TRIGGER count_edge_attempts BEFORE INSERT ON thread_spawn_edges
             BEGIN INSERT INTO timestamp_writes VALUES ('edge'); END;",
        )
        .execute(&pool)
        .await
        .expect("track spawn-edge writes");
        store
            .update_thread_metadata(params.clone())
            .await
            .expect("repair missing edge");
        assert_eq!(
            runtime
                .list_thread_spawn_children(parent)
                .await
                .expect("children"),
            vec![thread_id]
        );
        store
            .update_thread_metadata(params)
            .await
            .expect("update indexed child");
        let writes: Vec<String> =
            sqlx::query_scalar("SELECT kind FROM timestamp_writes ORDER BY kind")
                .fetch_all(&pool)
                .await
                .expect("read child write counters");
        assert_eq!(writes, vec!["edge", "full", "timestamp", "timestamp"]);
        pool.close().await;
    }
}
