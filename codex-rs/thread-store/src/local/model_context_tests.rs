use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use codex_protocol::SegmentId;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ApprovalsReviewer;
use codex_protocol::config_types::CollaborationMode;
use codex_protocol::config_types::ModeKind;
use codex_protocol::config_types::Personality;
use codex_protocol::config_types::ReasoningSummary;
use codex_protocol::config_types::Settings;
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::items::FunctionCallOutputItem;
use codex_protocol::items::FunctionCallOutputKind;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::models::AgentMessageInputContent;
use codex_protocol::models::ContentItem;
use codex_protocol::models::FunctionCallOutputBody;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::openai_models::ReasoningEffort;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SandboxPolicy;
use codex_protocol::protocol::SegmentPreviousTurnSettings;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TokenUsage;
use codex_protocol::protocol::TokenUsageInfo;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnContextItem;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::WorldStateItem;
use codex_protocol::user_input::UserInput;
use codex_rollout::CertifiedSegmentStateCheckpoint;
use codex_rollout::CompactedItem;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_utils_absolute_path::AbsolutePathBuf;
use pretty_assertions::assert_eq;
use tempfile::TempDir;
use uuid::Uuid;

use super::*;
use crate::ForkBoundary;
use crate::PrepareForkParams;
use crate::ThreadStore;
use crate::local::test_support::test_config;
use crate::local::test_support::write_session_file_with_fork;
use crate::local::test_support::write_session_file_with_history_mode;

#[tokio::test]
async fn legacy_reference_resume_seeds_model_ids_from_inherited_records() {
    let home = TempDir::new().expect("temp dir");
    let parent_uuid = Uuid::new_v4();
    let child_uuid = Uuid::new_v4();
    let parent = ThreadId::from_string(&parent_uuid.to_string()).unwrap();
    let child = ThreadId::from_string(&child_uuid.to_string()).unwrap();
    let parent_path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T12-00-00",
        parent_uuid,
        ThreadHistoryMode::Legacy,
    )
    .unwrap();
    let child_path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T12-00-01",
        child_uuid,
        ThreadHistoryMode::Legacy,
    )
    .unwrap();
    let inherited: RolloutItem = serde_json::from_value(serde_json::json!({
        "type": "response_item",
        "payload": {"type": "message", "role": "assistant", "content": [],
                    "id": "inherited", "id_allocation": {"salt": "item", "ordinal": 24, "value": 3}}
    }))
    .unwrap();
    append_items(&parent_path, [inherited]);
    append_items(
        &child_path,
        [RolloutItem::RolloutReference(RolloutReferenceItem {
            rollout_id: Some(parent),
            rollout_path: parent_path,
            thread_id: Some(parent),
            rollout_timestamp: None,
            segment_id: None,
            max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
            nth_user_message: None,
            compacted_replacement_history_filter_texts: None,
        })],
    );
    let store = LocalThreadStore::new(test_config(home.path()), None);
    let history = store
        .resume_thread(crate::ResumeThreadParams {
            thread_id: child,
            history_revision: None,
            rollout_path: Some(child_path),
            history: None,
            include_archived: false,
            metadata: crate::ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: codex_protocol::protocol::ThreadMemoryMode::Enabled,
                rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
            },
        })
        .await
        .expect("resume reference-backed history");
    assert_eq!(codex_rollout::next_model_id_ordinals(&history).0, 25);
    assert_eq!(*store.live_writer_locks.lock(child).await, 25);
}

#[tokio::test]
async fn model_context_revision_invalidates_after_append_or_removal() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1009);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-08",
        uuid,
        [user_message("saved message")],
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let params = LoadThreadHistoryParams {
        thread_id,
        include_archived: false,
    };
    let context = store
        .load_latest_model_context(params.clone())
        .await
        .expect("load model context");
    let revision = context.revision.expect("stable history revision");
    assert!(
        store
            .is_model_context_current(params.clone(), revision.clone())
            .await
            .expect("validate unchanged context")
    );

    let new_item = user_message("message appended during configuration loading");
    append_items(&path, [new_item.clone()]);
    assert!(
        !store
            .is_model_context_current(params.clone(), revision.clone())
            .await
            .expect("invalidate stale context")
    );
    let updated = store
        .load_latest_model_context(params.clone())
        .await
        .expect("load updated model context");
    let mut expected = context.items;
    expected.push(new_item);
    assert_eq!(
        serde_json::to_value(updated.items).expect("serialize updated context"),
        serde_json::to_value(expected).expect("serialize expected context")
    );

    std::fs::remove_file(path).expect("remove rollout");
    assert!(
        !store
            .is_model_context_current(params, revision)
            .await
            .expect("invalidate removed context")
    );
}

#[tokio::test]
async fn malformed_active_record_yields_to_compatibility_reader() {
    let home = TempDir::new().expect("temp dir");
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-38-00",
        Uuid::new_v4(),
        ThreadHistoryMode::Paginated,
    )
    .expect("write active rollout");
    let session_meta = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read metadata");
    let mut file = OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open rollout");
    file.write_all(b"{\"type\":\"response_item\",\"payload\":{\"type\":\"reasoning\",\"encrypted_content\":\"truncated\n")
        .expect("append malformed record");
    let before = std::fs::read(&path).expect("read source");
    let result = scan_projected_active_model_context_blocking(&path, session_meta);
    assert!(
        active_model_context_scan_or_fallback(result)
            .expect("invalid checkpoint scan must yield to compatibility reading")
            .is_none()
    );
    assert_eq!(std::fs::read(&path).expect("read source"), before);
}

#[test]
fn active_model_context_io_failure_does_not_yield_to_compatibility_reader() {
    for kind in [io::ErrorKind::PermissionDenied, io::ErrorKind::InvalidData] {
        let result =
            active_model_context_scan_or_fallback(Err(io::Error::new(kind, "failed rollout read")));
        assert!(
            matches!(result, Err(ThreadStoreError::Internal { message }) if message.contains("failed rollout read"))
        );
    }
}

#[tokio::test]
async fn active_model_context_scan_stops_at_the_interactive_byte_limit() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2039);
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-39-00",
        uuid,
        ThreadHistoryMode::Paginated,
    )
    .expect("write active rollout");
    let session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .expect("read session metadata");

    let error = match scan_projected_active_model_context_blocking_with_limit(
        path.as_path(),
        session_meta,
        /*max_scan_bytes*/ 1,
    ) {
        Ok(_) => panic!("oversized active scan must stop before complete replay"),
        Err(error) => error,
    };

    assert_eq!(error.kind(), std::io::ErrorKind::FileTooLarge);
    assert!(error.to_string().contains("bounded active scan limit"));
}

#[tokio::test]
async fn compressed_active_model_context_scan_stops_at_the_interactive_byte_limit() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2038);
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-38-00",
        uuid,
        ThreadHistoryMode::Paginated,
    )
    .expect("write active rollout");
    let session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .expect("read session metadata");
    let compressed_path = path.with_extension("jsonl.zst");
    let source = std::fs::read(path.as_path()).expect("read active rollout");
    let compressed = zstd::stream::encode_all(source.as_slice(), 0).expect("compress rollout");
    std::fs::write(compressed_path.as_path(), compressed).expect("write compressed rollout");

    let error = match scan_compressed_active_model_context_blocking_with_limit(
        compressed_path.as_path(),
        session_meta,
        /*max_scan_bytes*/ 1,
        /*max_record_bytes*/ 1024,
    ) {
        Ok(_) => panic!("oversized compressed scan must stop before complete replay"),
        Err(error) => error,
    };

    assert_eq!(error.kind(), std::io::ErrorKind::FileTooLarge);
    assert!(error.to_string().contains("bounded active scan limit"));
}

#[tokio::test]
async fn active_model_context_scan_rejects_an_oversized_record() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2037);
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-37-00",
        uuid,
        ThreadHistoryMode::Paginated,
    )
    .expect("write active rollout");
    let session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .expect("read session metadata");
    let mut file = OpenOptions::new()
        .append(true)
        .open(path.as_path())
        .expect("open active rollout");
    writeln!(
        file,
        "{{\"oversized\":\"{}\"}}",
        "x".repeat(MAX_INTERACTIVE_MODEL_CONTEXT_RECORD_BYTES)
    )
    .expect("append oversized record");

    let error = match scan_projected_active_model_context_blocking(path.as_path(), session_meta) {
        Ok(_) => panic!("oversized active record must require migration"),
        Err(error) => error,
    };

    assert_eq!(error.kind(), std::io::ErrorKind::FileTooLarge);
    assert!(error.to_string().contains("bounded active scan limit"));
}

#[tokio::test]
async fn active_scan_limit_yields_to_unmarked_paginated_compatibility_reader() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2041);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-41-00",
        uuid,
        [
            turn_started("older-turn"),
            user_message("older user"),
            completed_user_message("older-turn", "older user"),
            turn_context(home.path(), "older-turn"),
            compacted("ordinary unmarked compaction", Some(Vec::new())),
            turn_complete("older-turn"),
            turn_started("latest-turn"),
            user_message("latest user"),
            completed_user_message("latest-turn", "latest user"),
            turn_context(home.path(), "latest-turn"),
            turn_complete("latest-turn"),
        ],
    );
    let active_len = std::fs::metadata(&path).expect("rollout metadata").len();
    let store =
        projected_thread_store(home.path(), thread_id, active_len, /*next_ordinal*/ 32).await;
    let session_meta = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read active metadata");
    let bounded_probe = scan_projected_active_model_context_blocking_with_limit(
        path.as_path(),
        session_meta.clone(),
        /*max_scan_bytes*/ 1,
    );

    assert!(
        active_model_context_scan_or_fallback(bounded_probe)
            .expect("yield to compatibility reader")
            .is_none()
    );
    let mut expected = scan_model_context_from_lineage(
        home.path(),
        store
            .resolve_rollout_lineage(thread_id)
            .await
            .expect("resolve complete lineage"),
        &session_meta,
    )
    .await
    .expect("scan complete compatibility lineage");
    expected.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
    let actual = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load unmarked Paginated compatibility history")
        .items;

    assert_eq!(
        serde_json::to_value(actual).expect("serialize loaded context"),
        serde_json::to_value(expected).expect("serialize compatibility context")
    );
}

#[tokio::test]
async fn certified_active_checkpoint_does_not_open_missing_predecessor() {
    assert_certified_active_checkpoint_skips_predecessor(false).await;
}

#[tokio::test]
async fn compressed_certified_active_checkpoint_does_not_open_missing_predecessor() {
    assert_certified_active_checkpoint_skips_predecessor(true).await;
}

async fn assert_certified_active_checkpoint_skips_predecessor(compressed: bool) {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2040);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-40-00",
        uuid,
        ThreadHistoryMode::Legacy,
    )
    .expect("write active rollout");
    let mut items = vec![RolloutItem::RolloutReference(RolloutReferenceItem {
        rollout_id: Some(thread_id),
        rollout_path: home.path().join("missing-predecessor.jsonl"),
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(SegmentId::new()),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    })];
    items.extend(certified_cleared_checkpoint("active checkpoint").into_items());
    append_items(path.as_path(), items);
    let jsonl_len = std::fs::metadata(&path).expect("metadata").len();
    let compressed_bytes = compressed.then(|| compress_fixture(&path));
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    if compressed {
        assert!(matches!(
            prepare_history_access(&store, thread_id, path.clone()).await,
            Err(crate::ThreadStoreError::Conflict { .. })
        ));
    }
    let selected = super::super::thread_rollout_resolver::resolve_current(&store, thread_id)
        .await
        .expect("resolve checkpoint")
        .expect("selected rollout");
    let (physical_path, mut access) = prepare_history_access(&store, thread_id, selected.path)
        .await
        .expect("repair preflight must also avoid ancestors");
    let snapshot = access
        .take_certified_active_snapshot()
        .expect("certified snapshot from either representation");
    assert_eq!(snapshot.end_byte_offset, jsonl_len);
    assert_eq!(snapshot.rollout_path, physical_path);
    drop(access);

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load active checkpoint without predecessor");

    assert!(matches!(
        context.items.get(1),
        Some(RolloutItem::Compacted(compacted))
            if compacted.message == "active checkpoint"
                && compacted.segment_state_checkpoint.is_some()
    ));
    read_thread::load_history_items(home.path(), physical_path.as_path())
        .await
        .expect_err("complete history still requires the predecessor");
    if let Some(bytes) = compressed_bytes {
        assert!(
            !path.exists(),
            "read-only resume must not materialize JSONL"
        );
        assert_eq!(
            std::fs::read(&physical_path).expect("compressed bytes"),
            bytes
        );
        store
            .resume_thread(crate::ResumeThreadParams {
                history_revision: context.revision,
                thread_id,
                rollout_path: Some(physical_path),
                history: Some(std::sync::Arc::new(context.items)),
                include_archived: false,
                metadata: crate::ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "test-provider".to_string(),
                    memory_mode: codex_protocol::protocol::ThreadMemoryMode::Enabled,
                    rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
                },
            })
            .await
            .expect("open writer without obsolete predecessor");
        store
            .append_items(crate::AppendThreadItemsParams {
                thread_id,
                items: vec![user_message("after compressed checkpoint resume")],
            })
            .await
            .expect("append after cold resume");
        store
            .flush_thread(thread_id)
            .await
            .expect("flush resumed writer");
        store
            .shutdown_thread(thread_id)
            .await
            .expect("shutdown resumed writer");
        assert!(
            std::fs::read_to_string(path)
                .expect("materialized active JSONL")
                .contains("after compressed checkpoint resume")
        );
    }
}

fn compress_fixture(path: &Path) -> Vec<u8> {
    let bytes = std::fs::read(path).expect("read JSONL fixture");
    let encoded = zstd::stream::encode_all(bytes.as_slice(), 3).expect("compress fixture");
    std::fs::write(path.with_extension("jsonl.zst"), &encoded).expect("write compressed fixture");
    std::fs::remove_file(path).expect("remove plain fixture");
    encoded
}

#[tokio::test]
async fn certified_active_checkpoint_accepts_literal_decimal_rate_limits() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2042);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-42-00",
        uuid,
        ThreadHistoryMode::Legacy,
    )
    .expect("write active rollout");
    let mut items = vec![RolloutItem::RolloutReference(RolloutReferenceItem {
        rollout_id: Some(thread_id),
        rollout_path: home.path().join("missing-predecessor.jsonl"),
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(SegmentId::new()),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    })];
    items.extend(certified_cleared_checkpoint("decimal checkpoint").into_items());
    append_items(path.as_path(), items);
    let mut file = OpenOptions::new()
        .append(true)
        .open(path.as_path())
        .expect("open active rollout");
    writeln!(
        file,
        r#"{{"timestamp":"2026-08-14T00:00:00Z","type":"event_msg","payload":{{"type":"token_count","info":null,"rate_limits":{{"primary":{{"used_percent":5.0,"window_minutes":300,"resets_at":1786689000}},"secondary":{{"used_percent":12.5,"window_minutes":10080,"resets_at":1787292000}}}}}}}}"#,
    )
    .expect("append literal token-count record");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load active checkpoint with decimal rate limits");

    assert!(context.items.iter().any(|item| {
        matches!(
            item,
            RolloutItem::Compacted(compacted) if compacted.message == "decimal checkpoint"
        )
    }));
    assert!(context.items.iter().any(|item| {
        matches!(
            item,
            RolloutItem::EventMsg { event: EventMsg::TokenCount(event), .. }
                if event
                    .rate_limits
                    .as_ref()
                    .and_then(|limits| limits.secondary.as_ref())
                    .is_some_and(|window| window.used_percent == 12.5)
        )
    }));
}

#[tokio::test]
async fn invalid_active_checkpoint_does_not_hide_missing_predecessor() {
    assert_checkpoint_requires_predecessor(false, false).await;
}

#[tokio::test]
async fn compressed_invalid_active_checkpoint_does_not_hide_missing_predecessor() {
    assert_checkpoint_requires_predecessor(true, false).await;
}

#[tokio::test]
async fn rollback_after_certified_checkpoint_requires_missing_predecessor() {
    for compressed in [false, true] {
        assert_checkpoint_requires_predecessor(compressed, true).await;
    }
}

async fn assert_checkpoint_requires_predecessor(compressed: bool, rolled_back: bool) {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2041);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-41-00",
        uuid,
        ThreadHistoryMode::Legacy,
    )
    .expect("write active rollout");
    let mut checkpoint = certified_cleared_checkpoint("invalid checkpoint").into_items();
    let Some(RolloutItem::Compacted(compacted)) = checkpoint.first_mut() else {
        panic!("checkpoint must start with compaction");
    };
    if !rolled_back {
        compacted
            .segment_state_checkpoint
            .as_mut()
            .expect("checkpoint descriptor")
            .version += 1;
    }
    let mut items = vec![RolloutItem::RolloutReference(RolloutReferenceItem {
        rollout_id: Some(thread_id),
        rollout_path: home.path().join("missing-predecessor.jsonl"),
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(SegmentId::new()),
        max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    })];
    items.extend(checkpoint);
    if rolled_back {
        items.push(RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
            codex_protocol::protocol::ThreadRolledBackEvent { num_turns: 1 },
        )));
    }
    append_items(path.as_path(), items);
    if compressed {
        compress_fixture(&path);
    }
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect_err("invalid or rolled-back checkpoint must not hide missing predecessor");
}

#[tokio::test]
async fn modern_unmarked_compaction_retains_sticky_state_from_predecessor() {
    for populate_metadata in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let root_uuid = Uuid::from_u128(/*v*/ 2043);
        let root_id = ThreadId::from_string(&root_uuid.to_string()).expect("root id");
        let child_uuid = Uuid::from_u128(/*v*/ 2044);
        let child_id = ThreadId::from_string(&child_uuid.to_string()).expect("child id");
        let cwd = AbsolutePathBuf::try_from(home.path()).expect("absolute cwd");
        let settings = RolloutItem::EventMsg(EventMsg::ThreadSettingsApplied(
            ThreadSettingsAppliedEvent {
                thread_id: Some(root_id),
                thread_settings: ThreadSettingsSnapshot {
                    spawn_environment_ids: None,
                    spawn_service_tier_override: None,
                    model: "sticky-model".to_string(),
                    model_provider_id: "sticky-provider".to_string(),
                    service_tier: Some("priority".to_string()),
                    approval_policy: AskForApproval::OnRequest,
                    approvals_reviewer: ApprovalsReviewer::AutoReview,
                    requested_approvals_reviewer: None,
                    permission_profile: PermissionProfile::workspace_write(),
                    active_permission_profile: None,
                    cwd: cwd.clone(),
                    runtime_workspace_roots: Some(vec![cwd.clone()]),
                    environments: Some(
                        TurnEnvironmentSelections::new(cwd.clone(), Vec::new()).into(),
                    ),
                    workspace_roots: Some(vec![cwd]),
                    profile_workspace_roots: Some(Vec::new()),
                    windows_sandbox_level: Some(WindowsSandboxLevel::RestrictedToken),
                    disabled_plugin_ids: vec!["unavailable-plugin".to_string()],
                    guardian_retention: None,
                    reasoning_effort: Some(ReasoningEffort::High),
                    reasoning_summary: Some(ReasoningSummary::Detailed),
                    personality: Some(Personality::Pragmatic),
                    collaboration_mode: CollaborationMode {
                        mode: ModeKind::Plan,
                        settings: Settings {
                            model: "sticky-model".to_string(),
                            reasoning_effort: Some(ReasoningEffort::High),
                            developer_instructions: Some("persisted instructions".to_string()),
                        },
                    },
                },
            },
        ));
        let token_info = RolloutItem::EventMsg(EventMsg::TokenCount(TokenCountEvent {
            info: Some(TokenUsageInfo {
                last_usage_includes_reasoning: None,
                total_token_usage: TokenUsage {
                    input_tokens: 500,
                    output_tokens: 50,
                    total_tokens: 550,
                    ..TokenUsage::default()
                },
                last_token_usage: TokenUsage {
                    input_tokens: 100,
                    output_tokens: 10,
                    total_tokens: 110,
                    ..TokenUsage::default()
                },
                model_context_window: Some(128_000),
            }),
            rate_limits: None,
        }));
        // No completed user turn can make the older context an accidental scan boundary.
        let root_path = write_ordinaled_paginated_rollout(
            home.path(),
            "2025-01-03T13-43-00",
            root_uuid,
            [
                turn_started("unfinished-old-turn"),
                user_message("superseded response"),
                turn_context(home.path(), "unfinished-old-turn"),
                settings.clone(),
                token_info.clone(),
            ],
        );
        // Keep this as a literal JSON number to exercise arbitrary-precision compatibility.
        let rate_limit_line = r#"{"timestamp":"2025-01-03T13:43:01Z","ordinal":6,"type":"event_msg","payload":{"type":"token_count","info":null,"rate_limits":{"primary":{"used_percent":12.5,"window_minutes":300,"resets_at":1786689000}}}}"#;
        writeln!(
            OpenOptions::new()
                .append(true)
                .open(&root_path)
                .expect("open predecessor"),
            "{rate_limit_line}"
        )
        .expect("append literal rate limits");
        let rate_limits = codex_rollout::parse_rollout_line(rate_limit_line)
            .expect("parse literal rate-limit record")
            .item;
        let mut compaction = modern_compacted("unmarked modern checkpoint");
        if populate_metadata {
            let RolloutItem::Compacted(compacted) = &mut compaction else {
                unreachable!();
            };
            compacted.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
                spawn_environment_grant: None,
                next_item_ordinal: None,
                observation_clock_floor_ms: None,
                rejected_audio_file_ids: Default::default(),
                dynamic_tools: None,
                multi_agent_version: Some(MultiAgentVersion::V2),
                last_started_turn_id: Some("checkpoint-turn".to_string()),
                turn_attribution: None,
                previous_turn_settings: Some(codex_history::PreviousTurnSettings {
                    model: "checkpoint-model".to_string(),
                    comp_hash: Some("checkpoint-hash".to_string()),
                    cyber_access_program: None,
                    realtime_active: Some(true),
                }),
            });
        }
        let world_state = RolloutItem::WorldState(WorldStateItem::full(Default::default()));
        let companion = turn_context(home.path(), "compaction-companion");
        let child_path = write_ordinaled_paginated_rollout(
            home.path(),
            "2025-01-03T13-43-02",
            child_uuid,
            [compaction.clone(), world_state.clone(), companion.clone()],
        );
        set_history_base(
            &child_path,
            history_position(&root_path, root_id, /*end_ordinal_exclusive*/ 7),
        );
        let child_meta = codex_rollout::read_session_meta_line(&child_path)
            .await
            .expect("read child metadata");
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

        let context = store
            .load_latest_model_context(LoadThreadHistoryParams {
                thread_id: child_id,
                include_archived: false,
            })
            .await
            .expect("recover predecessor sticky state without retaining its old context");

        assert_eq!(
            serde_json::to_value(context.items).expect("serialize context"),
            serde_json::to_value(vec![
                RolloutItem::SessionMeta(Box::new(child_meta)),
                settings,
                token_info,
                rate_limits,
                compaction,
                world_state,
                companion,
            ])
            .expect("serialize expected context")
        );
    }
}

#[tokio::test]
async fn modern_unmarked_compaction_does_not_hide_missing_predecessor() {
    for populate_metadata in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(/*v*/ 2045);
        let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
        let path = write_session_file_with_history_mode(
            home.path(),
            "2025-01-03T13-45-00",
            uuid,
            ThreadHistoryMode::Legacy,
        )
        .expect("write active rollout");
        let mut compaction = modern_compacted("unmarked checkpoint");
        if populate_metadata {
            let RolloutItem::Compacted(compacted) = &mut compaction else {
                unreachable!();
            };
            compacted.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
                spawn_environment_grant: None,
                next_item_ordinal: None,
                observation_clock_floor_ms: None,
                rejected_audio_file_ids: Default::default(),
                dynamic_tools: None,
                multi_agent_version: Some(MultiAgentVersion::V2),
                last_started_turn_id: Some("checkpoint-turn".to_string()),
                turn_attribution: None,
                previous_turn_settings: Some(codex_history::PreviousTurnSettings {
                    model: "checkpoint-model".to_string(),
                    comp_hash: Some("checkpoint-hash".to_string()),
                    cyber_access_program: None,
                    realtime_active: Some(true),
                }),
            });
        }
        append_items(
            &path,
            [
                RolloutItem::RolloutReference(RolloutReferenceItem {
                    rollout_id: Some(thread_id),
                    rollout_path: home.path().join("missing-predecessor.jsonl"),
                    thread_id: Some(thread_id),
                    rollout_timestamp: None,
                    segment_id: Some(SegmentId::new()),
                    max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                    nth_user_message: None,
                    compacted_replacement_history_filter_texts: None,
                }),
                compaction,
                RolloutItem::WorldState(WorldStateItem::full(Default::default())),
                turn_context(home.path(), "compaction-companion"),
            ],
        );
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

        store
            .load_latest_model_context(LoadThreadHistoryParams {
                thread_id,
                include_archived: false,
            })
            .await
            .expect_err(
                "unmarked metadata cannot establish the missing predecessor's sticky state",
            );
    }
}

#[tokio::test]
async fn loads_latest_checkpoint_with_required_turn_metadata() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1001);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let world_state = RolloutItem::WorldState(WorldStateItem::full(Default::default()));
    let mut turn_context = turn_context(home.path(), "companion");
    let RolloutItem::TurnContext(latest_turn_context_item) = &mut turn_context else {
        unreachable!("turn_context should return a turn context item");
    };
    latest_turn_context_item.service_tier = Some("priority".to_string());
    latest_turn_context_item.model_profile = Some("balanced".to_string());
    let checkpoint: RolloutItem = serde_json::from_value(serde_json::json!({
        "type": "compacted", "payload": {
            "message": "latest compaction", "replacement_history": [], "window_number": 2,
            "window_id": {"salt": "window", "ordinal": 2, "value": 6},
            "resume_metadata": {"next_item_ordinal": 24}
        }
    }))
    .expect("seeded checkpoint");
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-00",
        uuid,
        [
            user_message("older history"),
            compacted("older compaction", Some(Vec::new())),
            user_message("superseded suffix"),
            checkpoint.clone(),
            world_state.clone(),
            turn_context.clone(),
        ],
    );
    let session_meta = codex_rollout::read_session_meta_line(path.as_path())
        .await
        .expect("read session metadata");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load model context");

    assert_eq!(
        serde_json::to_value(context.items).expect("serialize context"),
        serde_json::to_value(vec![
            RolloutItem::SessionMeta(Box::new(session_meta)),
            checkpoint,
            world_state,
            turn_context,
        ])
        .expect("serialize expected context")
    );
}

#[tokio::test]
async fn loads_recent_context_after_many_empty_wake_turns() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1008);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-07",
        uuid,
        [
            turn_started("user-turn"),
            user_message("keep working"),
            completed_user_message("user-turn", "keep working"),
            turn_context(home.path(), "user-turn"),
            turn_complete("user-turn"),
        ],
    );
    let mut expected_suffix = Vec::new();
    for index in 0..32 {
        let turn_id = format!("wake-{index}");
        let mut items = vec![turn_started(&turn_id)];
        let starts_new_window = index % 8 == 0;
        if starts_new_window {
            items.extend([
                modern_compacted(&format!("compaction-{index}")),
                RolloutItem::WorldState(WorldStateItem::full(Default::default())),
            ]);
        }
        items.extend([
            turn_context(home.path(), &turn_id),
            contextual_user_message(),
            turn_complete(&turn_id),
        ]);
        append_items(&path, items.clone());
        if starts_new_window {
            expected_suffix = items.into_iter().skip(1).collect();
        } else {
            expected_suffix.extend(items);
        }
    }
    let session_meta = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read session metadata");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load model context");
    expected_suffix.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));

    assert_eq!(
        serde_json::to_value(context.items).expect("serialize context"),
        serde_json::to_value(expected_suffix).expect("serialize expected context")
    );
}

#[tokio::test]
async fn empty_wake_requires_surviving_full_world_state_and_matching_context() {
    enum MissingBaseline {
        SnapshotBeforeCompaction,
        PatchOnly,
        MissingContext,
        IncompatibleContext,
    }
    for baseline in [
        MissingBaseline::SnapshotBeforeCompaction,
        MissingBaseline::PatchOnly,
        MissingBaseline::MissingContext,
        MissingBaseline::IncompatibleContext,
    ] {
        let home = TempDir::new().expect("temp dir");
        let path = write_paginated_rollout(
            home.path(),
            "2025-01-03T13-00-08",
            Uuid::from_u128(/*v*/ 1009),
            [
                turn_started("user-turn"),
                completed_user_message("user-turn", "keep working"),
                turn_context(home.path(), "user-turn"),
                turn_complete("user-turn"),
                turn_started("wake"),
            ],
        );
        let full = RolloutItem::WorldState(WorldStateItem::full(Default::default()));
        let checkpoint = compacted("checkpoint", Some(Vec::new()));
        let context = turn_context(home.path(), "wake");
        let items = match baseline {
            MissingBaseline::SnapshotBeforeCompaction => vec![full, checkpoint, context],
            MissingBaseline::PatchOnly => vec![
                checkpoint,
                RolloutItem::WorldState(WorldStateItem::patch(Default::default())),
                context,
            ],
            MissingBaseline::MissingContext => vec![checkpoint, full],
            MissingBaseline::IncompatibleContext => {
                vec![
                    checkpoint,
                    full,
                    turn_context(home.path(), "different-turn"),
                ]
            }
        };
        append_items(&path, items);
        append_items(&path, [turn_complete("wake")]);

        assert_reverse_scan_matches_full_history(home.path(), &path).await;
    }
}

#[tokio::test]
async fn projected_checkpoint_resume_does_not_expand_513_older_segments() {
    assert_projected_checkpoint_resume_skips_older_segments(false).await;
}

#[tokio::test]
async fn compressed_checkpoint_resume_does_not_expand_513_older_segments() {
    assert_projected_checkpoint_resume_skips_older_segments(true).await;
}

async fn assert_projected_checkpoint_resume_skips_older_segments(compressed: bool) {
    const SEGMENT_COUNT: usize = 514;
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2015);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let active_path = write_session_file_with_history_mode(
        home.path(),
        "2025-01-03T13-15-00",
        uuid,
        ThreadHistoryMode::Paginated,
    )
    .expect("write active rollout");
    let session_meta = codex_rollout::read_session_meta_line(active_path.as_path())
        .await
        .expect("read active metadata");
    let segment_ids = (0..SEGMENT_COUNT)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, segment_id)| {
            if index + 1 == SEGMENT_COUNT {
                active_path.clone()
            } else {
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(thread_id.to_string())
                    .join(segment_id.to_string())
                    .join(active_path.file_name().expect("active rollout file name"))
            }
        })
        .collect::<Vec<_>>();

    for index in 0..SEGMENT_COUNT {
        let mut meta = session_meta.clone();
        meta.meta.segment_id = Some(segment_ids[index]);
        let mut items = vec![RolloutItem::SessionMeta(Box::new(meta))];
        if let Some(previous_index) = index.checked_sub(1) {
            items.push(RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(thread_id),
                rollout_path: paths[previous_index].clone(),
                thread_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[previous_index]),
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }));
        }
        if index + 1 == SEGMENT_COUNT {
            items.extend([
                turn_started("latest-turn"),
                user_message("latest user"),
                completed_user_message("latest-turn", "latest user"),
                turn_context(home.path(), "latest-turn"),
            ]);
            items.extend(certified_cleared_checkpoint("latest checkpoint").into_items());
            items.push(turn_complete("latest-turn"));
        }
        let start_ordinal = u64::try_from(index).expect("segment index") * 16;
        let lines = items
            .into_iter()
            .enumerate()
            .map(|(offset, item)| RolloutLine {
                timestamp: "2025-01-03T13:15:00Z".to_string(),
                ordinal: Some(start_ordinal + u64::try_from(offset).expect("line offset")),
                item,
            })
            .map(|line| serde_json::to_string(&line).expect("serialize rollout line"))
            .collect::<Vec<_>>();
        if let Some(parent) = paths[index].parent() {
            std::fs::create_dir_all(parent).expect("create segment directory");
        }
        std::fs::write(paths[index].as_path(), format!("{}\n", lines.join("\n")))
            .expect("write segment");
    }

    let active_len = std::fs::metadata(active_path.as_path())
        .expect("active metadata")
        .len();
    if compressed {
        for path in &paths {
            compress_fixture(path);
        }
    }
    let store = projected_thread_store(
        home.path(),
        thread_id,
        active_len,
        u64::try_from(SEGMENT_COUNT * 16).expect("ordinal"),
    )
    .await;
    let predecessor = if compressed {
        paths[SEGMENT_COUNT - 2].with_extension("jsonl.zst")
    } else {
        paths[SEGMENT_COUNT - 2].clone()
    };
    std::fs::remove_file(predecessor)
        .expect("remove predecessor that a bounded checkpoint must not open");

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("resume from current active checkpoint");

    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::Compacted(item) if item.message == "latest checkpoint")
    }));
    if compressed {
        assert!(
            !active_path.exists(),
            "resume must leave compressed storage intact"
        );
    }
}

#[tokio::test]
async fn projected_forked_legacy_checkpoint_does_not_expand_513_older_segments() {
    const SEGMENT_COUNT: usize = 514;
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2018);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let active_path = write_session_file_with_fork(
        home.path(),
        home.path().join("sessions/2025/01/03"),
        "2025-01-03T13-18-00",
        uuid,
        "historical inherited request",
        Some("test-provider"),
        Some(Uuid::from_u128(/*v*/ 2019)),
        /*attached_thread*/ false,
        ThreadHistoryMode::Legacy,
    )
    .expect("write historically forked legacy rollout");
    let session_meta = codex_rollout::read_session_meta_line(&active_path)
        .await
        .expect("read active metadata");
    assert!(session_meta.meta.forked_from_id.is_some());
    let segment_ids = (0..SEGMENT_COUNT)
        .map(|_| SegmentId::new())
        .collect::<Vec<_>>();
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, segment_id)| {
            if index + 1 == SEGMENT_COUNT {
                active_path.clone()
            } else {
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(thread_id.to_string())
                    .join(segment_id.to_string())
                    .join(active_path.file_name().expect("active rollout file name"))
            }
        })
        .collect::<Vec<_>>();

    for index in 0..SEGMENT_COUNT {
        let mut meta = session_meta.clone();
        meta.meta.segment_id = Some(segment_ids[index]);
        let mut items = vec![RolloutItem::SessionMeta(Box::new(meta))];
        if let Some(previous_index) = index.checked_sub(1) {
            items.push(RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(thread_id),
                rollout_path: paths[previous_index].clone(),
                thread_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[previous_index]),
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }));
        }
        if matches!(index, 1 | 2) {
            let mut historical_checkpoint =
                compacted("historical legacy checkpoint", Some(Vec::new()));
            if let RolloutItem::Compacted(compacted) = &mut historical_checkpoint {
                compacted.window_number = Some(u64::try_from(index).expect("window number"));
            }
            items.push(historical_checkpoint);
        }
        if index + 1 == SEGMENT_COUNT {
            items.extend([
                turn_started("latest-turn"),
                user_message("latest user"),
                completed_user_message("latest-turn", "latest user"),
                turn_context(home.path(), "latest-turn"),
            ]);
            items.extend(certified_cleared_checkpoint("latest legacy checkpoint").into_items());
            items.push(turn_complete("latest-turn"));
        }
        let lines = items
            .into_iter()
            .map(|item| RolloutLine {
                timestamp: "2025-01-03T13:18:00Z".to_string(),
                ordinal: None,
                item,
            })
            .map(|line| serde_json::to_string(&line).expect("serialize rollout line"))
            .collect::<Vec<_>>();
        if let Some(parent) = paths[index].parent() {
            std::fs::create_dir_all(parent).expect("create segment directory");
        }
        std::fs::write(&paths[index], format!("{}\n", lines.join("\n"))).expect("write segment");
    }

    let active_len = std::fs::metadata(&active_path)
        .expect("active metadata")
        .len();
    let store = projected_thread_store(
        home.path(),
        thread_id,
        active_len,
        u64::try_from(SEGMENT_COUNT * 16).expect("ordinal"),
    )
    .await;
    let canonical_compaction_count = read_thread::load_history_items(home.path(), &active_path)
        .await
        .expect("load complete canonical legacy history")
        .iter()
        .filter(|item| matches!(item, RolloutItem::Compacted(_)))
        .count();
    assert_eq!(canonical_compaction_count, 1);
    std::fs::remove_file(&paths[SEGMENT_COUNT - 2])
        .expect("remove predecessor that a bounded checkpoint must not open");

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("resume forked legacy history from its indexed active checkpoint");

    assert!(context.items.iter().any(|item| {
        matches!(
            item,
            RolloutItem::Compacted(item)
                if item.message == "latest legacy checkpoint" && item.window_number == Some(4)
        )
    }));
}

#[tokio::test]
async fn projected_legacy_checkpoint_without_window_replays_canonical_history() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2021);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_session_file_with_fork(
        home.path(),
        home.path().join("sessions/2025/01/03"),
        "2025-01-03T13-21-00",
        uuid,
        "historical inherited request",
        Some("test-provider"),
        Some(Uuid::from_u128(/*v*/ 2022)),
        /*attached_thread*/ false,
        ThreadHistoryMode::Legacy,
    )
    .expect("write historically forked legacy rollout");
    let contents = std::fs::read_to_string(&path).expect("read active legacy rollout");
    let mut lines = contents.lines();
    let mut meta: serde_json::Value =
        serde_json::from_str(lines.next().expect("session metadata")).expect("parse metadata");
    meta["payload"]["segment_id"] =
        serde_json::to_value(SegmentId::new()).expect("serialize active legacy segment identity");
    let mut updated = serde_json::to_string(&meta).expect("serialize metadata");
    for line in lines {
        updated.push('\n');
        updated.push_str(line);
    }
    updated.push('\n');
    std::fs::write(&path, updated).expect("write active segment identity");
    append_items(
        &path,
        [
            turn_started("older-turn"),
            user_message("older request"),
            completed_user_message("older-turn", "older request"),
            turn_context(home.path(), "older-turn"),
            turn_complete("older-turn"),
            turn_started("latest-turn"),
            user_message("latest request"),
            completed_user_message("latest-turn", "latest request"),
            turn_context(home.path(), "latest-turn"),
            compacted_without_window("legacy checkpoint without window", Some(Vec::new())),
            turn_complete("latest-turn"),
        ],
    );

    let active_len = std::fs::metadata(&path)
        .expect("active legacy rollout metadata")
        .len();
    let store =
        projected_thread_store(home.path(), thread_id, active_len, /*next_ordinal*/ 32).await;
    let metadata = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read active legacy metadata");
    assert!(
        scan_projected_active_model_context(&store, thread_id, &path, &metadata)
            .await
            .expect("inspect unsupported legacy checkpoint")
            .is_none()
    );

    let expected = read_thread::load_history_items(home.path(), &path)
        .await
        .expect("load complete canonical legacy history");
    let actual = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("fallback to complete canonical legacy history")
        .items;
    assert_eq!(
        serde_json::to_value(actual).expect("serialize actual legacy context"),
        serde_json::to_value(expected).expect("serialize canonical legacy context")
    );
}

#[tokio::test]
async fn unmarked_active_compaction_uses_compatibility_lineage() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2016);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-16-00",
        uuid,
        [
            turn_started("older-turn"),
            user_message("older user"),
            completed_user_message("older-turn", "older user"),
            turn_context(home.path(), "older-turn"),
            compacted("older checkpoint", Some(Vec::new())),
            turn_complete("older-turn"),
            turn_started("latest-turn"),
            user_message("latest user"),
            completed_user_message("latest-turn", "latest user"),
            turn_context(home.path(), "latest-turn"),
            compacted("latest checkpoint", Some(Vec::new())),
            turn_complete("latest-turn"),
        ],
    );
    let active_len = std::fs::metadata(&path).expect("rollout metadata").len();
    let store =
        projected_thread_store(home.path(), thread_id, active_len, /*next_ordinal*/ 32).await;
    let session_meta = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read active metadata");
    let mut expected = scan_model_context_from_lineage(
        home.path(),
        store
            .resolve_rollout_lineage(thread_id)
            .await
            .expect("resolve complete lineage"),
        &session_meta,
    )
    .await
    .expect("scan complete lineage");
    assert!(
        scan_projected_active_model_context(&store, thread_id, &path, &session_meta)
            .await
            .expect("scan active rollout")
            .is_none()
    );
    expected.insert(0, RolloutItem::SessionMeta(Box::new(session_meta)));
    let actual = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load compatibility lineage")
        .items;

    assert_eq!(
        serde_json::to_value(actual).expect("serialize indexed context"),
        serde_json::to_value(expected).expect("serialize complete-lineage context")
    );
}

#[tokio::test]
async fn stale_projection_does_not_block_certified_active_checkpoint() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2017);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    let checkpoint_items: [RolloutItem; 3] = certified_cleared_checkpoint("latest checkpoint")
        .into_items()
        .try_into()
        .expect("cleared checkpoint has three records");
    let [
        checkpoint_compaction,
        checkpoint_settings,
        checkpoint_token_count,
    ] = checkpoint_items;
    let path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-17-00",
        uuid,
        [
            turn_started("latest-turn"),
            user_message("latest user"),
            completed_user_message("latest-turn", "latest user"),
            turn_context(home.path(), "latest-turn"),
            checkpoint_compaction,
            checkpoint_settings,
            checkpoint_token_count,
            turn_complete("latest-turn"),
        ],
    );
    let active_len = std::fs::metadata(&path).expect("rollout metadata").len();
    let store = projected_thread_store(
        home.path(),
        thread_id,
        active_len.saturating_sub(1),
        /*next_ordinal*/ 16,
    )
    .await;
    let session_meta = codex_rollout::read_session_meta_line(&path)
        .await
        .expect("read active metadata");

    assert!(
        scan_projected_active_model_context(&store, thread_id, &path, &session_meta)
            .await
            .expect("scan certified active checkpoint")
            .is_some()
    );
}

#[tokio::test]
async fn compacted_fork_hydrates_only_retained_items_under_each_source_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let home = TempDir::new()?;
    let root_uuid = Uuid::from_u128(/*v*/ 3011);
    let child_uuid = Uuid::from_u128(/*v*/ 3012);
    let root_id = ThreadId::from_string(&root_uuid.to_string())?;
    let child_id = ThreadId::from_string(&child_uuid.to_string())?;
    let root_image = image_message("inherited", "data:image/png;base64,YQ==");
    let child_image = image_message("local", "data:image/png;base64,Yg==");
    let superseded = user_message("before compaction");
    let checkpoint = modern_compacted("unmarked");
    let root = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-02-06",
        root_uuid,
        [
            superseded.clone(),
            checkpoint.clone(),
            store_image(home.path(), root_id, &root_image).await,
            user_message("after the inherited cutoff"),
        ],
    );
    let child = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-02-07",
        child_uuid,
        [store_image(home.path(), child_id, &child_image).await],
    );
    set_history_base(
        &child,
        history_position(&root, root_id, /*end_ordinal_exclusive*/ 4),
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let meta = codex_rollout::read_session_meta_line(&child).await?;
    let lineage = store.resolve_rollout_lineage(child_id).await?;
    let replay = scan_model_context_with_source_validation(home.path(), lineage, &meta).await?;
    let retained = vec![checkpoint, root_image, child_image];
    assert_eq!(
        serde_json::to_value(&replay)?,
        serde_json::to_value(&retained)?
    );

    let reservation = store.reserve_rollout_writers(&[root_id, child_id]).await?;
    let prepared = store
        .try_prepare_clean_fork_lineage_reserved(
            child_id,
            Some(child_id),
            &reservation,
            &ForkBoundary::Latest,
            /*include_full_history*/ true,
        )
        .await?
        .expect("clean mixed-owner fork");
    let mut expected = vec![RolloutItem::SessionMeta(Box::new(meta))];
    expected.extend(retained);
    assert_eq!(
        serde_json::to_value(prepared.model_context)?,
        serde_json::to_value(&expected)?
    );
    expected.insert(1, superseded);
    assert_eq!(
        serde_json::to_value(prepared.full_history.expect("full history"))?,
        serde_json::to_value(expected)?
    );
    Ok(())
}

#[tokio::test]
async fn fork_context_excludes_items_after_frozen_cutoff() -> Result<(), Box<dyn std::error::Error>>
{
    let home = TempDir::new()?;
    let destination_home = TempDir::new()?;
    let uuid = Uuid::from_u128(/*v*/ 1007);
    let thread_id = ThreadId::from_string(&uuid.to_string())?;
    let mut frozen = image_message("frozen message", "data:image/png;base64,aW1hZ2U=");
    let RolloutItem::ResponseItem(envelope) = &mut frozen else {
        unreachable!("image_message should return a response envelope");
    };
    envelope.metadata.get_or_insert_default().client_authored = true;
    let checkpoint = serde_json::from_value(serde_json::json!({
        "type": "compacted", "payload": {
            "message": "checkpoint", "replacement_history": [], "window_number": 2,
            "resume_metadata": {
                "next_item_ordinal": 24,
                "multi_agent_version": MultiAgentVersion::V2
            }
        }
    }))?;
    let settings = turn_context(home.path(), "later-turn");
    let path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-06",
        uuid,
        [
            turn_started("frozen-turn"),
            store_image(home.path(), thread_id, &frozen).await,
            checkpoint,
            store_image(
                home.path(),
                thread_id,
                &image_message("later image", "data:image/png;base64,Yg=="),
            )
            .await,
            settings.clone(),
        ],
    );
    // Only the post-cutoff image is corrupt. Scanning settings must never fetch its bytes.
    let pool = test_config(home.path())
        .sqlite
        .open_read_write_pool(&codex_rollout::image_db_path(home.path()))
        .await?;
    let damaged = sqlx::query("UPDATE images SET bytes = X'00' WHERE bytes = X'62'")
        .execute(&pool)
        .await?;
    assert_eq!(damaged.rows_affected(), 1);
    pool.close().await;
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let lineage = store.resolve_rollout_lineage(thread_id).await?;
    let prefix = history_position(&path, thread_id, /*end_ordinal_exclusive*/ 3);
    let context = load_for_fork(destination_home.path(), lineage.clone(), Some(prefix)).await?;
    let mut meta = codex_rollout::read_session_meta_line(&path).await?;
    let full = load_full_for_fork(destination_home.path(), lineage.clone(), Some(prefix)).await?;
    assert_eq!(
        serde_json::to_value(full)?,
        serde_json::to_value([
            RolloutItem::SessionMeta(Box::new(meta.clone())),
            turn_started("frozen-turn"),
            frozen.clone(),
        ])?
    );
    meta.meta.multi_agent_version = Some(MultiAgentVersion::V2);
    let meta = RolloutItem::SessionMeta(Box::new(meta));
    assert_eq!(
        serde_json::to_value(context)?,
        serde_json::to_value([meta.clone(), turn_started("frozen-turn"), frozen])?
    );

    // Settings and the next ordinal can be read past the cutoff without loading images.
    let latest = store.load_latest_fork_settings(thread_id).await?;
    assert_eq!(
        serde_json::to_value(latest)?,
        serde_json::to_value([meta, settings])?
    );

    let end = history_position(&path, thread_id, /*end_ordinal_exclusive*/ 6);
    load_stored_fork_context(lineage.clone(), end).await?;
    load_for_fork(home.path(), lineage.clone(), Some(end))
        .await
        .expect_err("replay must validate the image");
    assert_eq!(next_fork_item_ordinal(lineage, end).await?, 24);
    Ok(())
}

#[tokio::test]
async fn compacted_fork_preview_uses_only_deliveries_within_the_frozen_prefix() {
    let cron = "Automation: Build\nAutomation ID: build\nAutomation memory: /tmp/memory\nLast run: never\n\nCheck the build.";
    let heartbeat = "<heartbeat><automation_id>a</automation_id><current_time_iso>2026-12-14T12:00:00Z</current_time_iso><instructions>Check the build.</instructions></heartbeat>";
    for (namespace, name, kind, text) in [
        (
            "tasks",
            "assign",
            Some(FunctionCallOutputKind::Delegation),
            "Check the build.",
        ),
        (
            "tasks",
            "schedule",
            Some(FunctionCallOutputKind::Automation),
            cron,
        ),
        ("agent", "automation_run", None, heartbeat),
        ("codex_app", "automation_update", None, cron),
    ] {
        assert_compacted_fork_preview(namespace, name, kind, text).await;
    }
}

async fn assert_compacted_fork_preview(
    namespace: &str,
    name: &str,
    kind: Option<FunctionCallOutputKind>,
    text: &str,
) {
    let home = TempDir::new().expect("temp dir");
    let config = test_config(home.path());
    let state = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state database");
    let store = LocalThreadStore::new(config, Some(state));
    let uuid = Uuid::from_u128(/*v*/ 1010);
    let thread_id = ThreadId::from_u128(uuid.as_u128());
    let output = |turn_id: &str, namespace: &str, name: &str, kind, text: &str| {
        RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id,
            turn_id: turn_id.into(),
            item: TurnItem::FunctionCallOutput(FunctionCallOutputItem {
                id: format!("{turn_id}-{name}"),
                name: name.into(),
                namespace: Some(namespace.into()),
                kind,
                is_steer: false,
                output: FunctionCallOutputBody::Text(text.into()),
            }),
            started_at_ms: Some(0),
            completed_at_ms: 0,
        }))
    };
    write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-06",
        uuid,
        [
            turn_started("scheduled"),
            output(
                "scheduled",
                "codex_app",
                "create_thread",
                Some(FunctionCallOutputKind::Automation),
                "Scheduled task.",
            ),
            output(
                "scheduled",
                "codex_app",
                "automation_update",
                Some(FunctionCallOutputKind::ToolResult),
                "Automation: Receipt\nAutomation ID: receipt\nAutomation memory: /tmp/memory\nLast run: never\n\nIgnore this.",
            ),
            compacted("before delivery", Some(Vec::new())),
            turn_complete("scheduled"),
            turn_started("assigned"),
            output("assigned", namespace, name, kind, text),
            compacted("after delivery", Some(Vec::new())),
            turn_complete("assigned"),
            turn_started("later"),
            completed_user_message("later", "Follow up."),
            turn_complete("later"),
        ],
    );

    for (last_turn, expected) in [
        ("scheduled", None),
        ("assigned", Some("Check the build.")),
        ("later", Some("Check the build.")),
    ] {
        let fork = store
            .prepare_fork(PrepareForkParams {
                thread_id,
                boundary: ForkBoundary::ThroughTurn(last_turn.into()),
            })
            .await
            .expect("prepare bounded fork");
        assert_eq!(fork.preview_before_compaction.as_deref(), expected);
    }
}

#[tokio::test]
async fn fork_version_stops_before_older_segments_once_resolved() {
    for (stored_version, resume_version) in [
        (None, Some(MultiAgentVersion::V2)),
        (None, None),
        (
            Some(MultiAgentVersion::Disabled),
            Some(MultiAgentVersion::V2),
        ),
        (Some(MultiAgentVersion::Disabled), None),
    ] {
        let home = TempDir::new().expect("temp dir");
        let root_uuid = Uuid::from_u128(/*v*/ 3001);
        let root_id = ThreadId::from_string(&root_uuid.to_string()).expect("root id");
        let root_path = write_ordinaled_paginated_rollout(
            home.path(),
            "2025-01-03T13-02-00",
            root_uuid,
            [user_message("older history")],
        );
        let child_uuid = Uuid::from_u128(/*v*/ 3002);
        let child_id = ThreadId::from_string(&child_uuid.to_string()).expect("child id");
        let child_path =
            write_ordinaled_paginated_rollout(home.path(), "2025-01-03T13-02-01", child_uuid, []);
        let mut source_meta = codex_rollout::read_session_meta_line(&child_path)
            .await
            .expect("read child metadata");
        source_meta.meta.multi_agent_version = stored_version;
        source_meta.meta.history_base = Some(history_position(
            &root_path, root_id, /*end_ordinal_exclusive*/ 2,
        ));
        let head = RolloutLine {
            timestamp: "2025-01-03T13:02:01Z".to_string(),
            ordinal: Some(0),
            item: RolloutItem::SessionMeta(Box::new(source_meta.clone())),
        };
        std::fs::write(
            &child_path,
            format!(
                "{}\n",
                serde_json::to_string(&head).expect("serialize head")
            ),
        )
        .expect("write child metadata");
        let RolloutItem::Compacted(mut compacted) =
            compacted("version compaction", Some(Vec::new()))
        else {
            unreachable!();
        };
        compacted.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
            next_item_ordinal: None,
            rejected_audio_file_ids: Default::default(),
            spawn_environment_grant: None,
            dynamic_tools: None,
            observation_clock_floor_ms: None,
            multi_agent_version: resume_version,
            last_started_turn_id: None,
            turn_attribution: None,
            previous_turn_settings: None,
        });
        let RolloutItem::TurnContext(mut obsolete_context) =
            turn_context(home.path(), "obsolete-runtime")
        else {
            unreachable!();
        };
        obsolete_context.multi_agent_version = Some(MultiAgentVersion::V1);
        append_items(
            &child_path,
            [
                RolloutItem::TurnContext(obsolete_context),
                RolloutItem::Compacted(compacted),
                turn_context(home.path(), "unset-turn"),
            ],
        );
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let lineage = store
            .resolve_rollout_lineage(child_id)
            .await
            .expect("resolve source lineage");
        // Explicit metadata resolves the runtime, including None, without reading predecessors.
        std::fs::remove_file(root_path).expect("remove older segment after resolving lineage");

        let context = load_for_fork(home.path(), lineage, /*history_base*/ None)
            .await
            .expect("resolve version without reading older segments");
        source_meta.meta.multi_agent_version = stored_version.or(resume_version);
        assert_eq!(
            serde_json::to_value(context).expect("serialize fork context"),
            serde_json::to_value(vec![RolloutItem::SessionMeta(Box::new(source_meta))])
                .expect("serialize expected context")
        );
    }
}

#[tokio::test]
async fn fork_version_respects_inherited_segment_cutoffs() {
    assert_fork_version_respects_inherited_segment_cutoffs(/*compressed*/ false).await;
}

#[tokio::test]
async fn fork_version_respects_compressed_inherited_segment_cutoffs() {
    assert_fork_version_respects_inherited_segment_cutoffs(/*compressed*/ true).await;
}

async fn assert_fork_version_respects_inherited_segment_cutoffs(compressed: bool) {
    for explicit_empty_metadata in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let root_uuid = Uuid::from_u128(/*v*/ 3003);
        let root_id = ThreadId::from_string(&root_uuid.to_string()).expect("root id");
        let RolloutItem::TurnContext(mut inherited) = turn_context(home.path(), "inherited") else {
            unreachable!();
        };
        inherited.multi_agent_version = Some(MultiAgentVersion::V2);
        let selected = if explicit_empty_metadata {
            let RolloutItem::Compacted(mut compacted) = modern_compacted("explicit empty runtime")
            else {
                unreachable!();
            };
            compacted.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
                spawn_environment_grant: None,
                next_item_ordinal: None,
                observation_clock_floor_ms: None,
                rejected_audio_file_ids: Default::default(),
                dynamic_tools: None,
                multi_agent_version: None,
                last_started_turn_id: None,
                turn_attribution: None,
                previous_turn_settings: None,
            });
            RolloutItem::Compacted(compacted)
        } else {
            RolloutItem::TurnContext(inherited.clone())
        };
        let mut excluded = inherited.clone();
        excluded.multi_agent_version = Some(MultiAgentVersion::V1);
        let root_path = write_ordinaled_paginated_rollout(
            home.path(),
            "2025-01-03T13-02-02",
            root_uuid,
            [
                RolloutItem::TurnContext(inherited),
                selected,
                RolloutItem::TurnContext(excluded),
            ],
        );
        let child_uuid = Uuid::from_u128(/*v*/ 3004);
        let child_id = ThreadId::from_string(&child_uuid.to_string()).expect("child id");
        let child_path = write_ordinaled_paginated_rollout(
            home.path(),
            "2025-01-03T13-02-03",
            child_uuid,
            [turn_context(home.path(), "unset-child")],
        );
        let cutoff = history_position(&root_path, root_id, /*end_ordinal_exclusive*/ 3);
        set_history_base(&child_path, cutoff);
        if compressed {
            let input = std::fs::File::open(&root_path).expect("open parent rollout");
            let output = std::fs::File::create(root_path.with_extension("jsonl.zst"))
                .expect("create compressed parent rollout");
            zstd::stream::copy_encode(input, output, /*level*/ 3).expect("compress parent rollout");
            std::fs::remove_file(&root_path).expect("remove plain parent rollout");
        }
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let lineage = store
            .resolve_rollout_lineage(child_id)
            .await
            .expect("resolve source lineage");
        let inherited_segment = lineage.segments().first().expect("inherited segment");
        assert_eq!(
            inherited_segment.jsonl_end_byte_offset,
            Some(cutoff.end_byte_offset)
        );
        if compressed {
            assert_eq!(inherited_segment.end_byte_offset, None);
        }
        let mut source_meta = codex_rollout::read_session_meta_line(&child_path)
            .await
            .expect("read child metadata");

        let context = load_for_fork(home.path(), lineage, /*history_base*/ None)
            .await
            .expect("recover version from inherited prefix");
        source_meta.meta.multi_agent_version =
            (!explicit_empty_metadata).then_some(MultiAgentVersion::V2);
        assert_eq!(
            serde_json::to_value(context).expect("serialize fork context"),
            serde_json::to_value(vec![RolloutItem::SessionMeta(Box::new(source_meta))])
                .expect("serialize expected context"),
            "compressed={compressed}, explicit_empty_metadata={explicit_empty_metadata}"
        );
    }
}

#[tokio::test]
async fn same_thread_fork_fast_path_preserves_native_byte_cutoff() {
    assert_same_thread_fork_fast_path_preserves_native_byte_cutoff(/*compressed*/ false).await;
}

#[tokio::test]
async fn same_thread_fork_fast_path_preserves_compressed_native_byte_cutoff() {
    assert_same_thread_fork_fast_path_preserves_native_byte_cutoff(/*compressed*/ true).await;
}

async fn assert_same_thread_fork_fast_path_preserves_native_byte_cutoff(compressed: bool) {
    let home = TempDir::new().expect("temp dir");
    let (thread_id, predecessor, active, history_base) =
        write_same_thread_fork_cutoff_fixture(home.path()).await;
    append_items(
        &predecessor,
        [
            turn_context(home.path(), "excluded-turn"),
            user_message("excluded context"),
        ],
    );
    writeln!(
        OpenOptions::new()
            .append(true)
            .open(&predecessor)
            .expect("open predecessor"),
        "{{invalid after frozen prefix"
    )
    .expect("append excluded malformed record");
    if compressed {
        compress_fork_predecessor(&predecessor);
        assert!(!predecessor.exists());
    }
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let reservation = store
        .reserve_rollout_writers(&[thread_id])
        .await
        .expect("reserve source");

    let prepared = store
        .try_prepare_clean_fork_lineage_reserved(
            thread_id,
            Some(thread_id),
            &reservation,
            &crate::ForkBoundary::Latest,
            /*include_full_history*/ true,
        )
        .await
        .expect("prepare frozen native prefix")
        .expect("clean same-thread fast path");

    let metadata = codex_rollout::read_session_meta_line(&active)
        .await
        .expect("read active metadata");
    let expected = vec![
        RolloutItem::SessionMeta(Box::new(metadata)),
        turn_context(home.path(), "included-turn"),
        user_message("included context"),
    ];
    assert_eq!(
        serde_json::to_value(prepared.model_context).expect("model context"),
        serde_json::to_value(&expected).expect("expected context")
    );
    assert_eq!(
        serde_json::to_value(prepared.full_history.expect("full history")).expect("full context"),
        serde_json::to_value(expected).expect("expected full context")
    );
    let prefix = &prepared.lineage.segments()[0];
    assert_eq!(
        prefix.end_ordinal_exclusive,
        Some(history_base.end_ordinal_exclusive)
    );
    assert_eq!(
        prefix.jsonl_end_byte_offset,
        Some(history_base.end_byte_offset)
    );
    assert_eq!(
        prefix.end_byte_offset,
        (!compressed).then_some(history_base.end_byte_offset)
    );
    assert!(
        super::super::rollout_lineage::read_rollout_bytes(&prefix.rollout_path)
            .await
            .expect("read predecessor")
            .len() as u64
            > history_base.end_byte_offset
    );
    assert_eq!(predecessor.exists(), !compressed);
    assert_eq!(predecessor.with_extension("jsonl.zst").exists(), compressed);
}

#[tokio::test]
async fn same_thread_fork_fast_path_rejects_invalid_native_byte_cutoffs() {
    #[derive(Clone, Copy)]
    enum InvalidCutoff {
        PastEnd,
        BeforeOrdinalEnd,
        AfterOrdinalEnd,
    }
    for compressed in [false, true] {
        for invalid in [
            InvalidCutoff::PastEnd,
            InvalidCutoff::BeforeOrdinalEnd,
            InvalidCutoff::AfterOrdinalEnd,
        ] {
            let home = TempDir::new().expect("temp dir");
            let (thread_id, predecessor, active, mut history_base) =
                write_same_thread_fork_cutoff_fixture(home.path()).await;
            let expected_error = match invalid {
                InvalidCutoff::PastEnd => {
                    history_base.end_byte_offset += 1;
                    "cutoff byte offset is past the source rollout"
                }
                InvalidCutoff::BeforeOrdinalEnd => {
                    history_base.end_byte_offset = rollout_end_byte_offset(&predecessor, 1);
                    "cutoff byte offset does not match its ordinal boundary"
                }
                InvalidCutoff::AfterOrdinalEnd => {
                    let line = RolloutLine {
                        timestamp: "2025-01-03T13:02:04Z".to_string(),
                        ordinal: Some(history_base.end_ordinal_exclusive),
                        item: user_message("after ordinal cutoff"),
                    };
                    writeln!(
                        OpenOptions::new()
                            .append(true)
                            .open(&predecessor)
                            .expect("open predecessor"),
                        "{}",
                        serde_json::to_string(&line).expect("serialize excluded line")
                    )
                    .expect("append excluded ordinal");
                    history_base.end_byte_offset = std::fs::metadata(&predecessor)
                        .expect("predecessor length")
                        .len();
                    "cutoff byte offset does not match its ordinal boundary"
                }
            };
            set_history_base(&active, history_base);
            if compressed {
                compress_fork_predecessor(&predecessor);
            }
            let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
            let reservation = store
                .reserve_rollout_writers(&[thread_id])
                .await
                .expect("reserve source");
            let error = match store
                .try_prepare_clean_fork_lineage_reserved(
                    thread_id,
                    Some(thread_id),
                    &reservation,
                    &crate::ForkBoundary::Latest,
                    /*include_full_history*/ true,
                )
                .await
            {
                Err(error) => error,
                Ok(None) => store
                    .resolve_rollout_lineage_for_reference_reserved(
                        thread_id,
                        Some(thread_id),
                        &reservation,
                        /*excluded*/ &[],
                        /*original*/ None,
                    )
                    .await
                    .expect_err("compatibility validator rejects inconsistent boundary"),
                Ok(Some(_)) => panic!("invalid boundary must not prepare context"),
            };
            assert!(error.to_string().contains(expected_error), "{error}");
        }
    }
}

#[tokio::test]
async fn same_thread_fork_rejects_partial_record_cutoff_until_both_coordinates_match() {
    for compressed in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let (thread_id, predecessor, active, history_base) =
            write_same_thread_fork_cutoff_fixture(home.path()).await;
        set_history_base(
            &active,
            HistoryPosition {
                end_byte_offset: history_base.end_byte_offset - 1,
                ..history_base
            },
        );
        if compressed {
            compress_fork_predecessor(&predecessor);
        }
        let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
        let reservation = store
            .reserve_rollout_writers(&[thread_id])
            .await
            .expect("reserve source");

        assert!(
            store
                .try_prepare_clean_fork_lineage_reserved(
                    thread_id,
                    Some(thread_id),
                    &reservation,
                    &crate::ForkBoundary::Latest,
                    /*include_full_history*/ true
                )
                .await
                .expect("defer incomplete prefix to compatibility validation")
                .is_none()
        );
        let error = store
            .resolve_rollout_lineage_for_reference_reserved(
                thread_id,
                Some(thread_id),
                &reservation,
                /*excluded*/ &[],
                /*original*/ None,
            )
            .await
            .expect_err("an ordinal cannot authorize bytes beyond the recorded cutoff");
        let reason = if compressed {
            "cutoff byte offset does not match its ordinal boundary"
        } else {
            "cutoff byte offset is not a complete record boundary"
        };
        assert!(error.to_string().contains(reason), "{error}");
        set_history_base(&active, history_base);
        let (lineage, _) = store
            .resolve_rollout_lineage_for_reference_reserved(
                thread_id,
                Some(thread_id),
                &reservation,
                /*excluded*/ &[],
                /*original*/ None,
            )
            .await
            .expect("accept the exact ordinal and record boundary");
        assert_eq!(
            lineage.segments()[0].jsonl_end_byte_offset,
            Some(history_base.end_byte_offset)
        );
        assert_eq!(
            lineage.segments()[0].end_ordinal_exclusive,
            Some(history_base.end_ordinal_exclusive)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_source_replacement_after_scan_is_rejected() {
    let home = TempDir::new().expect("temp dir");
    let (thread_id, predecessor, active, _) =
        write_same_thread_fork_cutoff_fixture(home.path()).await;
    let replacement = home.path().join("replacement.jsonl");
    std::fs::copy(&predecessor, &replacement).expect("copy predecessor");
    let pause = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let worker_pause = pause.clone();
    let store = LocalThreadStore::new(test_config(home.path()), None);
    let task = tokio::spawn(async move {
        super::TEST_INHERITED_SCAN_PAUSE
            .scope(worker_pause, async move {
                super::load_from_rollout_path(&store, thread_id, &active, None).await
            })
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.0.notified())
        .await
        .expect("scanner reached validation barrier");
    std::fs::rename(&replacement, &predecessor).expect("replace predecessor");
    pause.1.notify_one();
    let error = match task.await.expect("join scanner") {
        Err(error) => error,
        Ok(_) => panic!("replacement must be rejected"),
    };
    assert!(
        error
            .to_string()
            .contains("inherited rollout changed while reading")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_resume_reloads_predecessor_replaced_after_load() {
    let home = TempDir::new().expect("temp dir");
    let (thread_id, predecessor, active, _) =
        write_same_thread_fork_cutoff_fixture(home.path()).await;
    append_items(&predecessor, [user_message("after cutoff private")]);
    let store = LocalThreadStore::new(test_config(home.path()), None);
    let loaded = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load inherited context");
    let supplied = std::sync::Arc::new(loaded.items);
    let before = std::fs::read_to_string(&predecessor).expect("read predecessor");
    let after = before.replace("included context", "modified context");
    assert_ne!(before, after);
    assert_eq!(before.len(), after.len());
    let replacement = home.path().join("replacement.jsonl");
    std::fs::write(&replacement, after).expect("write replacement");
    std::fs::rename(&replacement, &predecessor).expect("replace predecessor");
    let resumed = store
        .resume_thread(crate::ResumeThreadParams {
            history_revision: loaded.revision,
            thread_id,
            rollout_path: Some(active),
            history: Some(supplied.clone()),
            include_archived: false,
            metadata: crate::ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: codex_protocol::protocol::ThreadMemoryMode::Enabled,
                rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
            },
        })
        .await
        .expect("resume inherited context");
    assert!(!std::sync::Arc::ptr_eq(&supplied, &resumed));
    let items = serde_json::to_string(&*resumed).expect("serialize history");
    assert!(items.contains("modified context"));
    assert!(!items.contains("included context"));
    assert!(!items.contains("after cutoff private"));
    store.shutdown_thread(thread_id).await.expect("shutdown");
}

#[tokio::test]
async fn inherited_resume_preserves_explicit_history_overrides() {
    for foreign_header in [false, true] {
        let home = TempDir::new().expect("temp dir");
        let (thread_id, _, active, _) = write_same_thread_fork_cutoff_fixture(home.path()).await;
        let store = LocalThreadStore::new(test_config(home.path()), None);
        let mut items = Vec::new();
        if foreign_header {
            let mut meta = codex_rollout::read_session_meta_line(&active)
                .await
                .expect("head");
            meta.meta.id = ThreadId::new();
            meta.meta.session_id = meta.meta.id.into();
            items.push(RolloutItem::SessionMeta(Box::new(meta)));
        }
        items.push(user_message("explicit override"));
        let supplied = std::sync::Arc::new(items);
        let resumed = store
            .resume_thread(crate::ResumeThreadParams {
                history_revision: None,
                thread_id,
                rollout_path: Some(active),
                history: Some(supplied.clone()),
                include_archived: false,
                metadata: crate::ThreadPersistenceMetadata {
                    cwd: Some(home.path().to_path_buf()),
                    model_provider: "test-provider".to_string(),
                    memory_mode: codex_protocol::protocol::ThreadMemoryMode::Enabled,
                    rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
                },
            })
            .await
            .expect("resume explicit override");
        assert!(std::sync::Arc::ptr_eq(&supplied, &resumed));
        store.shutdown_thread(thread_id).await.expect("shutdown");
    }
}

async fn write_same_thread_fork_cutoff_fixture(
    home: &Path,
) -> (ThreadId, PathBuf, PathBuf, HistoryPosition) {
    let predecessor_uuid = Uuid::from_u128(/*v*/ 3005);
    let predecessor_id =
        ThreadId::from_string(&predecessor_uuid.to_string()).expect("predecessor id");
    let active_uuid = Uuid::from_u128(/*v*/ 3006);
    let thread_id = ThreadId::from_string(&active_uuid.to_string()).expect("thread id");
    let predecessor =
        write_ordinaled_paginated_rollout(home, "2025-01-03T13-02-04", predecessor_uuid, []);
    let mut predecessor_meta = codex_rollout::read_session_meta_line(&predecessor)
        .await
        .expect("read predecessor metadata");
    predecessor_meta.meta.id = thread_id;
    predecessor_meta.meta.session_id = thread_id.into();
    {
        let mut file = std::fs::File::create(&predecessor).expect("rewrite predecessor");
        for (ordinal, item) in [
            RolloutItem::SessionMeta(Box::new(predecessor_meta)),
            turn_context(home, "included-turn"),
            user_message("included context"),
        ]
        .into_iter()
        .enumerate()
        {
            let line = RolloutLine {
                timestamp: "2025-01-03T13:02:04Z".to_string(),
                ordinal: Some(ordinal as u64),
                item,
            };
            writeln!(
                file,
                "{}",
                serde_json::to_string(&line).expect("serialize predecessor line")
            )
            .expect("write predecessor line");
        }
    }
    let history_base = history_position(
        &predecessor,
        predecessor_id,
        /*end_ordinal_exclusive*/ 3,
    );
    let active = write_ordinaled_paginated_rollout(home, "2025-01-03T13-02-05", active_uuid, []);
    let mut active_meta = codex_rollout::read_session_meta_line(&active)
        .await
        .expect("read active metadata");
    active_meta.meta.history_base = Some(history_base);
    let head = RolloutLine {
        timestamp: "2025-01-03T13:02:05Z".to_string(),
        ordinal: Some(history_base.end_ordinal_exclusive),
        item: RolloutItem::SessionMeta(Box::new(active_meta)),
    };
    std::fs::write(
        &active,
        format!(
            "{}\n",
            serde_json::to_string(&head).expect("serialize active head")
        ),
    )
    .expect("write active head");
    (thread_id, predecessor, active, history_base)
}

fn compress_fork_predecessor(path: &Path) {
    let bytes = std::fs::read(path).expect("read predecessor");
    let encoded = zstd::stream::encode_all(bytes.as_slice(), 0).expect("compress predecessor");
    std::fs::write(path.with_extension("jsonl.zst"), encoded)
        .expect("write compressed predecessor");
    std::fs::remove_file(path).expect("remove plain predecessor");
}

#[tokio::test]
async fn loads_turn_metadata_across_an_older_checkpoint() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1006);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-05",
        uuid,
        [
            turn_started("turn-0"),
            user_message("oldest turn"),
            completed_user_message("turn-0", "oldest turn"),
            turn_context(home.path(), "turn-0"),
            turn_complete("turn-0"),
            turn_started("turn-1"),
            user_message("metadata turn"),
            completed_user_message("turn-1", "metadata turn"),
            turn_context(home.path(), "turn-1"),
            compacted("older checkpoint", Some(Vec::new())),
            turn_complete("turn-1"),
            turn_started("turn-2"),
            compacted("latest checkpoint", Some(Vec::new())),
            turn_complete("turn-2"),
        ],
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load model context");
    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::Compacted(compacted) if compacted.message == "latest checkpoint")
    }));
    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some("turn-1"))
    }));
    assert!(!context.items.iter().any(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some("turn-0"))
    }));
}

#[tokio::test]
async fn rollback_after_modern_compaction_requires_full_replay() {
    let home = TempDir::new().expect("temp dir");
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-22-00",
        Uuid::from_u128(/*v*/ 2023),
        [
            turn_started("older-turn"),
            user_message("retained request"),
            completed_user_message("older-turn", "retained request"),
            turn_context(home.path(), "older-turn"),
            turn_complete("older-turn"),
            modern_compacted("new checkpoint"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
                codex_protocol::protocol::ThreadRolledBackEvent { num_turns: 1 },
            )),
        ],
    );
    assert_reverse_scan_matches_full_history(home.path(), &path).await;
}

#[tokio::test]
async fn returns_scanned_full_history_for_unsupported_compaction() {
    enum MissingField {
        ReplacementHistory,
        WindowNumber,
    }

    for (index, missing_field) in [MissingField::ReplacementHistory, MissingField::WindowNumber]
        .into_iter()
        .enumerate()
    {
        let home = TempDir::new().expect("temp dir");
        let uuid = Uuid::from_u128(1002 + index as u128);
        let mut unsupported = compacted("unsupported compaction", Some(Vec::new()));
        let RolloutItem::Compacted(unsupported_compaction) = &mut unsupported else {
            unreachable!("compacted helper returns a compaction");
        };
        match missing_field {
            MissingField::ReplacementHistory => unsupported_compaction.replacement_history = None,
            MissingField::WindowNumber => unsupported_compaction.window_number = None,
        }
        let path = write_paginated_rollout(
            home.path(),
            "2025-01-03T13-00-01",
            uuid,
            [
                user_message("older history"),
                compacted("older usable compaction", Some(Vec::new())),
                unsupported,
            ],
        );

        assert_reverse_scan_matches_full_history(home.path(), path.as_path()).await;
    }
}

#[tokio::test]
async fn paginated_model_context_without_compaction_window_scans_full_history() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 2020);
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-20-00",
        uuid,
        [
            turn_started("older-turn"),
            user_message("older request"),
            completed_user_message("older-turn", "older request"),
            turn_context(home.path(), "older-turn"),
            turn_complete("older-turn"),
            turn_started("current-turn"),
            user_message("current request"),
            completed_user_message("current-turn", "current request"),
            turn_context(home.path(), "current-turn"),
            compacted_without_window("unsupported paginated checkpoint", Some(Vec::new())),
            turn_complete("current-turn"),
        ],
    );

    assert_reverse_scan_matches_full_history(home.path(), path.as_path()).await;
}

#[tokio::test]
async fn returns_scanned_full_history_at_bof_without_checkpoint() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1003);
    let path = write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-02",
        uuid,
        [
            turn_started("turn-1"),
            user_message("turn"),
            completed_user_message("turn-1", "turn"),
            turn_context(home.path(), "turn-1"),
            turn_complete("turn-1"),
        ],
    );

    assert_reverse_scan_matches_full_history(home.path(), path.as_path()).await;
}

#[tokio::test]
async fn uses_agent_message_turn_context_without_scanning_older_turn() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1004);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-03",
        uuid,
        [
            turn_started("turn-1"),
            user_message("older turn"),
            completed_user_message("turn-1", "older turn"),
            turn_context(home.path(), "turn-1"),
            compacted("checkpoint", Some(Vec::new())),
            turn_complete("turn-1"),
            turn_started("turn-2"),
            turn_context(home.path(), "turn-2"),
            agent_message("child done"),
            turn_complete("turn-2"),
        ],
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load model context");
    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some("turn-2"))
    }));
    assert!(!context.items.iter().any(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some("turn-1"))
    }));
}

#[tokio::test]
async fn ignores_contextual_user_messages_when_selecting_turn_context() {
    let home = TempDir::new().expect("temp dir");
    let uuid = Uuid::from_u128(/*v*/ 1005);
    let thread_id = ThreadId::from_string(&uuid.to_string()).expect("thread id");
    write_paginated_rollout(
        home.path(),
        "2025-01-03T13-00-04",
        uuid,
        [
            turn_started("turn-1"),
            user_message("real user turn"),
            completed_user_message("turn-1", "real user turn"),
            turn_context(home.path(), "turn-1"),
            compacted("checkpoint", Some(Vec::new())),
            turn_complete("turn-1"),
            turn_started("turn-2"),
            contextual_user_message(),
            turn_context(home.path(), "turn-2"),
            turn_complete("turn-2"),
        ],
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load model context");
    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::TurnContext(context) if context.turn_id.as_deref() == Some("turn-1"))
    }));
}

#[tokio::test]
async fn replays_nested_archived_lineage_from_frozen_prefix() {
    let home = TempDir::new().expect("temp dir");
    let root_uuid = Uuid::from_u128(/*v*/ 2001);
    let root_id = ThreadId::from_string(&root_uuid.to_string()).expect("root id");
    let root_path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-01-00",
        root_uuid,
        [
            user_message("root before checkpoint"),
            compacted("root checkpoint", Some(Vec::new())),
            turn_started("root-excluded"),
            user_message("root after cutoff"),
        ],
    );
    let archived_root = home
        .path()
        .join("archived_sessions")
        .join(root_path.file_name().expect("root filename"));
    std::fs::create_dir_all(archived_root.parent().expect("archive parent"))
        .expect("create archive directory");
    std::fs::rename(root_path, &archived_root).expect("archive root rollout");

    let middle_uuid = Uuid::from_u128(/*v*/ 2002);
    let middle_id = ThreadId::from_string(&middle_uuid.to_string()).expect("middle id");
    let inherited = image_message("middle inherited", "data:image/png;base64,cm9vdA==");
    let middle_path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-01-01",
        middle_uuid,
        [
            turn_started("middle-turn"),
            store_image(home.path(), middle_id, &inherited).await,
            completed_user_message("middle-turn", "middle inherited"),
            turn_context(home.path(), "middle-turn"),
            turn_complete("middle-turn"),
        ],
    );
    set_history_base(
        middle_path.as_path(),
        history_position(
            archived_root.as_path(),
            root_id,
            /*end_ordinal_exclusive*/ 3,
        ),
    );

    let child_uuid = Uuid::from_u128(/*v*/ 2003);
    let child_id = ThreadId::from_string(&child_uuid.to_string()).expect("child id");
    let local = image_message("child local", "data:image/png;base64,Y2hpbGQ=");
    let child_path = write_ordinaled_paginated_rollout(
        home.path(),
        "2025-01-03T13-01-02",
        child_uuid,
        [
            turn_started("child-turn"),
            store_image(home.path(), child_id, &local).await,
            completed_user_message("child-turn", "child local"),
            turn_context(home.path(), "child-turn"),
            turn_complete("child-turn"),
        ],
    );
    set_history_base(
        child_path.as_path(),
        history_position(
            middle_path.as_path(),
            middle_id,
            /*end_ordinal_exclusive*/ 6,
        ),
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id: child_id,
            include_archived: false,
        })
        .await
        .expect("load lineage model context");

    assert!(matches!(
        context.items.first(),
        Some(RolloutItem::SessionMeta(meta)) if meta.meta.id == child_id
    ));
    let child_meta = codex_rollout::read_session_meta_line(child_path.as_path())
        .await
        .expect("read child metadata");
    let expected = vec![
        RolloutItem::SessionMeta(Box::new(child_meta)),
        compacted("root checkpoint", Some(Vec::new())),
        turn_started("middle-turn"),
        inherited,
        completed_user_message("middle-turn", "middle inherited"),
        turn_context(home.path(), "middle-turn"),
        turn_complete("middle-turn"),
        turn_started("child-turn"),
        local,
        completed_user_message("child-turn", "child local"),
        turn_context(home.path(), "child-turn"),
        turn_complete("child-turn"),
    ];
    assert_eq!(
        serde_json::to_value(&context.items).expect("serialize context"),
        serde_json::to_value(&expected).expect("serialize expected context")
    );
    // The same frozen lineage must replay from compressed files, without materializing or
    // accidentally including the archived root's records after the inherited cutoff.
    // Unordinaled and invalid records after the cutoff must not enter model context or
    // make a bounded ancestor unreadable merely because it was compressed.
    let mut root_suffix = std::fs::OpenOptions::new()
        .append(true)
        .open(&archived_root)
        .expect("open excluded root suffix");
    use std::io::Write as _;
    writeln!(
        root_suffix,
        "{}",
        serde_json::to_string(&RolloutLine {
            timestamp: "2025-01-03T13:01:02Z".to_string(),
            ordinal: None,
            item: user_message("excluded unordinaled suffix"),
        })
        .expect("encode excluded record")
    )
    .expect("append excluded record");
    writeln!(
        root_suffix,
        "{{\"type\":\"event_msg\",\"payload\":\"unterminated"
    )
    .expect("append excluded malformed record");
    drop(root_suffix);
    for path in [&archived_root, &middle_path, &child_path] {
        let input = std::fs::File::open(path).expect("open rollout");
        let output = std::fs::File::create(path.with_extension("jsonl.zst"))
            .expect("create compressed rollout");
        zstd::stream::copy_encode(input, output, /*level*/ 3).expect("compress rollout");
        std::fs::remove_file(path).expect("remove plain rollout");
    }
    let compressed_context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id: child_id,
            include_archived: false,
        })
        .await
        .expect("load compressed lineage model context");
    assert_eq!(
        serde_json::to_value(compressed_context.items).expect("serialize compressed context"),
        serde_json::to_value(expected).expect("serialize expected context")
    );
    assert!(
        [archived_root, middle_path, child_path]
            .iter()
            .all(|path| !path.exists())
    );
}

fn write_paginated_rollout<const N: usize>(
    home: &Path,
    timestamp: &str,
    uuid: Uuid,
    items: [RolloutItem; N],
) -> PathBuf {
    let path =
        write_session_file_with_history_mode(home, timestamp, uuid, ThreadHistoryMode::Paginated)
            .expect("write session file");
    append_items(path.as_path(), items);
    path
}

async fn store_image(home: &Path, thread_id: ThreadId, message: &RolloutItem) -> RolloutItem {
    let mut stored = message.clone();
    codex_rollout::externalize_rollout_images(
        home,
        codex_rollout::RolloutImageOwner::new(thread_id.into(), thread_id),
        std::slice::from_mut(&mut stored),
    )
    .await
    .expect("store image");
    stored
}

async fn projected_thread_store(
    home: &Path,
    thread_id: ThreadId,
    next_byte_offset: u64,
    next_ordinal: u64,
) -> LocalThreadStore {
    let config = test_config(home);
    let state_db = codex_state::StateRuntime::init(
        config.sqlite.clone(),
        config.default_model_provider_id.clone(),
    )
    .await
    .expect("initialize state database");
    let store = LocalThreadStore::new(config, Some(state_db));
    let pool = store.thread_history_db().await.expect("thread history db");
    sqlx::query(
        "INSERT INTO thread_history_projection_state \
         (thread_id, next_rollout_byte_offset, next_rollout_ordinal) VALUES (?, ?, ?)",
    )
    .bind(thread_id.to_string())
    .bind(i64::try_from(next_byte_offset).expect("active length"))
    .bind(i64::try_from(next_ordinal).expect("rollout ordinal"))
    .execute(pool)
    .await
    .expect("write projection state");
    store
}

fn write_ordinaled_paginated_rollout<const N: usize>(
    home: &Path,
    timestamp: &str,
    uuid: Uuid,
    items: [RolloutItem; N],
) -> PathBuf {
    let path =
        write_session_file_with_history_mode(home, timestamp, uuid, ThreadHistoryMode::Paginated)
            .expect("write session file");
    let mut file = OpenOptions::new()
        .append(true)
        .open(path.as_path())
        .expect("open session file");
    for (index, item) in items.into_iter().enumerate() {
        let line = RolloutLine {
            timestamp: "2025-01-03T13:00:01Z".to_string(),
            ordinal: Some(u64::try_from(index).expect("fixture index fits u64") + 1),
            item,
        };
        writeln!(
            file,
            "{}",
            codex_rollout::encode_rollout_line(&line).expect("serialize line")
        )
        .expect("append rollout line");
    }
    path
}

fn set_history_base(path: &Path, history_base: HistoryPosition) {
    let contents = std::fs::read_to_string(path).expect("read rollout");
    let mut lines = contents.lines();
    let mut head: serde_json::Value =
        serde_json::from_str(lines.next().expect("session meta line")).expect("parse head");
    head["payload"]["history_base"] =
        serde_json::to_value(history_base).expect("serialize history base");
    let mut updated = serde_json::to_string(&head).expect("serialize head");
    for line in lines {
        updated.push('\n');
        updated.push_str(line);
    }
    updated.push('\n');
    std::fs::write(path, updated).expect("write history base");
}

fn history_position(
    path: &Path,
    thread_id: ThreadId,
    end_ordinal_exclusive: u64,
) -> HistoryPosition {
    HistoryPosition {
        thread_id,
        end_ordinal_exclusive,
        end_byte_offset: rollout_end_byte_offset(path, end_ordinal_exclusive),
    }
}

fn rollout_end_byte_offset(path: &Path, end_ordinal_exclusive: u64) -> u64 {
    let contents = std::fs::read(path).expect("read rollout");
    let mut byte_offset = 0_u64;
    for line in contents.split_inclusive(|byte| *byte == b'\n') {
        let parsed = codex_rollout::parse_rollout_line_bytes(line)
            .expect("parse rollout line for byte offset");
        if parsed.ordinal == Some(end_ordinal_exclusive) {
            return byte_offset;
        }
        byte_offset += u64::try_from(line.len()).expect("line length fits u64");
    }
    byte_offset
}

async fn assert_reverse_scan_matches_full_history(home: &Path, path: &Path) {
    let session_meta = codex_rollout::read_session_meta_line(path)
        .await
        .expect("read session metadata");
    let store = LocalThreadStore::new(test_config(home), /*state_db*/ None);
    let items = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id: session_meta.meta.id,
            include_archived: false,
        })
        .await
        .expect("scan model context")
        .items;
    let full_items = read_thread::load_history_items(home, path)
        .await
        .expect("load full history");

    assert_eq!(
        serde_json::to_value(items).expect("serialize scanned items"),
        serde_json::to_value(full_items).expect("serialize full items")
    );
}

fn append_items(path: &Path, items: impl IntoIterator<Item = RolloutItem>) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open session file");
    for item in items {
        let line = RolloutLine {
            timestamp: "2025-01-03T13:00:01Z".to_string(),
            ordinal: None,
            item,
        };
        writeln!(
            file,
            "{}",
            codex_rollout::encode_rollout_line(&line).expect("serialize line")
        )
        .expect("append rollout line");
    }
}

fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        root_turn_id: None,
        trace_id: None,
        started_at: None,
        model_context_window: Some(128_000),
        collaboration_mode_kind: Default::default(),
    }))
}

fn turn_complete(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        root_turn_id: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        last_agent_message: None,
        error: None,
        started_at: None,
        completed_at: None,
        duration_ms: None,
        time_to_first_token_ms: None,
    }))
}

fn user_message(message: &str) -> RolloutItem {
    RolloutItem::ResponseItem(
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "user".to_string(),
            content: vec![ContentItem::InputText {
                text: message.to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        }
        .into(),
    )
}

fn image_message(message: &str, image_url: &str) -> RolloutItem {
    let mut item = user_message(message);
    if let RolloutItem::ResponseItem(response_item) = &mut item
        && let ResponseItem::Message { content, .. } = &mut response_item.item
    {
        content.push(ContentItem::InputImage {
            image: codex_protocol::models::ImageReference::Inline {
                image_url: Arc::from(image_url),
            },
            detail: None,
        });
    }
    item
}

fn contextual_user_message() -> RolloutItem {
    user_message("<environment_context>context only</environment_context>")
}

fn completed_user_message(turn_id: &str, message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
        content_token_count: None,
        thread_id: codex_protocol::ThreadId::from_string("00000000-0000-0000-0000-000000000000")
            .expect("fixture thread id"),
        turn_id: turn_id.to_string(),
        item: TurnItem::UserMessage(UserMessageItem {
            id: format!("user-{turn_id}"),
            client_id: None,
            content: vec![UserInput::Text {
                text: message.to_string(),
                text_elements: Vec::new(),
            }],
        }),
        started_at_ms: Some(0),
        completed_at_ms: 0,
    }))
}

fn agent_message(message: &str) -> RolloutItem {
    RolloutItem::ResponseItem(
        ResponseItem::AgentMessage {
            id: None,
            author: "worker".to_string(),
            recipient: "root".to_string(),
            content: vec![AgentMessageInputContent::InputText {
                text: message.to_string(),
            }],
            internal_chat_message_metadata_passthrough: None,
        }
        .into(),
    )
}

fn turn_context(root: &Path, turn_id: &str) -> RolloutItem {
    RolloutItem::TurnContext(TurnContextItem {
        turn_id: Some(turn_id.to_string()),
        root_turn_id: None,
        direct_only_tool_namespaces: None,
        disabled_plugin_ids: None,
        cwd: serde_json::from_value(serde_json::json!(root)).expect("absolute cwd"),
        approval_policy: AskForApproval::Never,
        approvals_reviewer: None,
        permission_profile: codex_protocol::models::PermissionProfile::read_only(),
        active_permission_profile: None,
        model: "test-model".to_string(),
        comp_hash: None,
        collaboration_mode: None,
        multi_agent_version: None,
        realtime_active: None,
        cyber_access_program: None,
        effort: None,
        service_tier: None,
        model_profile: None,
        summary: Some(ReasoningSummary::Auto),
    })
}

fn compacted(message: &str, replacement_history: Option<Vec<ResponseItem>>) -> RolloutItem {
    RolloutItem::Compacted(Box::new(CompactedItem {
        message: message.to_string(),
        replacement_history: replacement_history
            .map(|items| items.into_iter().map(Into::into).collect()),
        retained_context: None,
        retained_context_replay: None,
        guardian_history: None,
        mcp_resource_origins: None,
        window_number: Some(1),
        first_window_id: None,
        previous_window_id: None,
        window_id: None,
        compaction_response_id: None,
        latest_token_usage_record: None,
        resume_metadata: None,
        segment_state_checkpoint: None,
    }))
}

fn modern_compacted(message: &str) -> RolloutItem {
    let mut item = compacted(message, Some(Vec::new()));
    let RolloutItem::Compacted(compacted) = &mut item else {
        unreachable!("compacted helper returns a compaction");
    };
    compacted.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
        spawn_environment_grant: None,
        next_item_ordinal: None,
        observation_clock_floor_ms: None,
        rejected_audio_file_ids: Default::default(),
        multi_agent_version: None,
        dynamic_tools: None,
        last_started_turn_id: None,
        turn_attribution: None,
        previous_turn_settings: None,
    });
    item
}

fn compacted_without_window(
    message: &str,
    replacement_history: Option<Vec<ResponseItem>>,
) -> RolloutItem {
    RolloutItem::Compacted(Box::new(CompactedItem {
        message: message.to_string(),
        replacement_history: replacement_history
            .map(|items| items.into_iter().map(Into::into).collect()),
        retained_context: None,
        retained_context_replay: None,
        guardian_history: None,
        mcp_resource_origins: None,
        window_number: None,
        first_window_id: None,
        previous_window_id: None,
        window_id: None,
        compaction_response_id: None,
        latest_token_usage_record: None,
        resume_metadata: None,
        segment_state_checkpoint: None,
    }))
}

fn certified_cleared_checkpoint(message: &str) -> CertifiedSegmentStateCheckpoint {
    let window_id = codex_protocol::ContextWindowId::new_uuid_v7();
    let cwd: AbsolutePathBuf =
        serde_json::from_value(serde_json::json!("/tmp")).expect("absolute test cwd");
    CertifiedSegmentStateCheckpoint::new(
        CompactedItem {
            message: message.to_string(),
            replacement_history: Some(vec![
                ResponseItem::Message {
                    id: None,
                    role: "developer".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "active checkpoint history".to_string(),
                    }],
                    phase: None,
                    status: None,
                    encrypted_content: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            ]),
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            window_number: Some(4),
            first_window_id: Some(window_id.clone()),
            previous_window_id: None,
            window_id: Some(window_id),
            resume_metadata: Some(codex_rollout::CompactionResumeMetadata {
                spawn_environment_grant: None,
                next_item_ordinal: None,
                observation_clock_floor_ms: None,
                rejected_audio_file_ids: Default::default(),
                dynamic_tools: None,
                multi_agent_version: None,
                last_started_turn_id: None,
                turn_attribution: None,
                previous_turn_settings: Some(codex_history::PreviousTurnSettings {
                    model: "test-model".to_string(),
                    comp_hash: None,
                    cyber_access_program: None,
                    realtime_active: None,
                }),
            }),
            segment_state_checkpoint: None,
        },
        Some(SegmentPreviousTurnSettings {
            model: "test-model".to_string(),
            cyber_access_program: None,
            comp_hash: None,
            realtime_active: None,
        }),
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
