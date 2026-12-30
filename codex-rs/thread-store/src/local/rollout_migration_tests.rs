use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use codex_app_server_protocol::build_turns_from_rollout_items;
use codex_extension_items::ExtensionItem;
use codex_extension_items::image_generation::GeneratedImageRef;
use codex_extension_items::image_generation::ImageGenerationFailure;
use codex_extension_items::image_generation::ImageGenerationInputImage;
use codex_extension_items::image_generation::ImageGenerationItem;
use codex_protocol::AgentPath;
use codex_protocol::ResponseItemId;
use codex_protocol::SegmentId;
use codex_protocol::ThreadId;
use codex_protocol::config_types::ReasoningSummary;
use codex_protocol::items::ReasoningItem;
use codex_protocol::items::TurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::mcp::McpResourceOrigin;
use codex_protocol::mcp::McpResourceOriginCheckpoint;
use codex_protocol::models::AudioReference;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use codex_protocol::models::ImageDetail;
use codex_protocol::models::ImageReference;
use codex_protocol::models::InternalChatMessageMetadataPassthrough;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::AgentMessageEvent;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::ImageGenerationEndEvent;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::RateLimitSnapshot;
use codex_protocol::protocol::RateLimitWindow;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadRolledBackEvent;
use codex_protocol::protocol::TokenCountEvent;
use codex_protocol::protocol::TurnAbortReason;
use codex_protocol::protocol::TurnAbortedEvent;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnContextItem;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageAudioKind;
use codex_protocol::protocol::UserMessageEvent;
use codex_protocol::protocol::UserMessageImageKind;
use codex_protocol::user_input::ByteRange;
use codex_protocol::user_input::TextElement;
use codex_protocol::user_input::UserInput;
use codex_rollout::CompactedItem;
use codex_rollout::ResponseItemEnvelope;
use codex_rollout::RetainedContextEvent;
use codex_rollout::RolloutConfig;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;
use codex_thread_context_ids_test_support::thread_context_ids;
use codex_utils_absolute_path::AbsolutePathBuf;
use pretty_assertions::assert_eq;
use serde_json::json;
use sha2::Digest;
use sha2::Sha256;
use tempfile::TempDir;

use super::IoOwner;
use super::LocalThreadStore;
use super::MigrationLocks;
use super::RolloutMigrationFailureReason;
use super::RolloutMigrationMode;
use super::RolloutMigrationOptions;
use super::RolloutMigrationPaths;
use super::RolloutMigrationProgress;
use super::RolloutMigrationRateLimiter;
use super::RolloutMigrationStatus;
use super::compress_rollout_to_path;
use super::compressed_staged_rollout_path;
use super::decompress_rollout_to_path;
use super::decompressed_staged_rollout_path;
use super::lineage::LegacyLineagePredecessor;
use super::lineage::hash_file;
use super::lineage::plan_legacy_lineage;
use super::lineage::target_file_name;
use super::lineage_journal::LineageMigrationJournal;
use super::lineage_journal::LineageMigrationPhase;
use super::lineage_journal::read_lineage_migration_journal;
use super::lineage_journal::write_lineage_migration_journal;
use super::lineage_rewrite::rewrite_generated_item_ids;
use super::lineage_stage::measure_legacy_lineage;
use super::lineage_stage::stage_legacy_lineage;
use super::migration_journal_path;
use super::rewritten_staged_rollout_path;
use super::staged_rollout_path;
use super::telemetry::RolloutMigrationTrigger;
use super::thread_history;
use super::write_migration_journal;
use crate::ItemSortKey;
use crate::ListItemsParams;
use crate::ListItemsPosition;
use crate::ListThreadsParams;
use crate::ListTurnsParams;
use crate::LoadThreadHistoryParams;
use crate::ReadThreadParams;
use crate::SortDirection;
use crate::StoredTurnItemsView;
use crate::ThreadMetadataPatch;
use crate::ThreadSortKey;
use crate::ThreadStore;
use crate::ThreadStoreError;
use crate::TurnPage;
use crate::UpdateThreadMetadataParams;
use crate::local::test_support::test_config;

const TIMESTAMP: &str = "2025-01-03T12:00:00Z";
const CONTEXT_DEPENDENT_TURN_ID: &str = "01a007a5-e024-7230-bf4e-922358abba37";

#[test]
fn lineage_target_filename_accepts_legacy_filename_timestamp() {
    let thread_id = ThreadId::new();

    assert_eq!(
        target_file_name(
            "2025-01-03T13-42-00",
            thread_id,
            thread_id,
            /*compressed*/ false,
            /*physical_history*/ false,
        )
        .expect("legacy filename timestamp should parse"),
        format!("rollout-2025-01-03T13-42-00-{thread_id}.jsonl")
    );
}

pub(super) fn write_rollout(
    home: &Path,
    thread_id: ThreadId,
    source: SessionSource,
    items: Vec<RolloutItem>,
) -> PathBuf {
    write_rollout_with_fork(home, thread_id, source, /*forked_from_id*/ None, items)
}

fn write_rollout_with_fork(
    home: &Path,
    thread_id: ThreadId,
    source: SessionSource,
    forked_from_id: Option<ThreadId>,
    items: Vec<RolloutItem>,
) -> PathBuf {
    let directory = home.join("sessions/2025/01/03");
    fs::create_dir_all(&directory).expect("create rollout directory");
    let path = directory.join(format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl"));
    let mut file = fs::File::create(&path).expect("create legacy rollout");
    let metadata = SessionMeta {
        session_id: thread_id.into(),
        id: thread_id,
        forked_from_id,
        timestamp: TIMESTAMP.to_string(),
        cwd: home.to_path_buf(),
        originator: "test-originator".to_string(),
        cli_version: "0.0.0".to_string(),
        source,
        model_provider: Some("test-provider".to_string()),
        ..SessionMeta::default()
    };
    let items = std::iter::once(RolloutItem::SessionMeta(Box::new(SessionMetaLine {
        meta: metadata,
        git: None,
    })))
    .chain(items);
    for item in items {
        let line = RolloutLine {
            timestamp: TIMESTAMP.to_string(),
            ordinal: None,
            item,
        };
        writeln!(
            file,
            "{}",
            serde_json::to_string(&line).expect("serialize legacy record")
        )
        .expect("write legacy record");
    }
    path
}

pub(super) fn write_legacy_segment(
    path: &Path,
    home: &Path,
    thread_id: ThreadId,
    segment_id: SegmentId,
    items: Vec<RolloutItem>,
) {
    fs::create_dir_all(path.parent().expect("segment parent")).expect("create segment directory");
    let mut file = fs::File::create(path).expect("create legacy segment");
    let metadata = SessionMeta {
        session_id: thread_id.into(),
        id: thread_id,
        segment_id: Some(segment_id),
        timestamp: TIMESTAMP.to_string(),
        cwd: home.to_path_buf(),
        originator: "test-originator".to_string(),
        cli_version: "0.0.0".to_string(),
        source: SessionSource::Cli,
        model_provider: Some("test-provider".to_string()),
        ..SessionMeta::default()
    };
    for item in std::iter::once(RolloutItem::SessionMeta(Box::new(SessionMetaLine {
        meta: metadata,
        git: None,
    })))
    .chain(items)
    {
        let line = RolloutLine {
            timestamp: TIMESTAMP.to_string(),
            ordinal: None,
            item,
        };
        writeln!(
            file,
            "{}",
            serde_json::to_string(&line).expect("serialize legacy segment record")
        )
        .expect("write legacy segment record");
    }
}

/// Writes ordinalized native records. User-message shorthand becomes canonical ItemCompleted,
/// retaining one physical record; tests of malformed native history must append raw records.
pub(super) fn write_paginated_segment(
    path: &Path,
    home: &Path,
    thread_id: ThreadId,
    segment_id: SegmentId,
    start_ordinal: u64,
    items: Vec<RolloutItem>,
) -> u64 {
    fs::create_dir_all(path.parent().expect("segment parent")).expect("create segment directory");
    let mut file = fs::File::create(path).expect("create Paginated segment");
    let metadata = SessionMeta {
        session_id: thread_id.into(),
        id: thread_id,
        segment_id: Some(segment_id),
        timestamp: TIMESTAMP.to_string(),
        cwd: home.to_path_buf(),
        originator: "test-originator".to_string(),
        cli_version: "0.0.0".to_string(),
        source: SessionSource::Cli,
        model_provider: Some("test-provider".to_string()),
        history_mode: ThreadHistoryMode::Paginated,
        ..SessionMeta::default()
    };
    let mut next_ordinal = start_ordinal;
    let mut active_turn_id = None;
    for item in std::iter::once(RolloutItem::SessionMeta(Box::new(SessionMetaLine {
        meta: metadata,
        git: None,
    })))
    .chain(items)
    {
        if let RolloutItem::EventMsg {
            event: EventMsg::TurnStarted(event),
            ..
        } = &item
        {
            active_turn_id = Some(event.turn_id.clone());
        }
        let item = match item {
            RolloutItem::EventMsg {
                event: EventMsg::UserMessage(event),
                ..
            } => {
                let item = super::legacy_event::user_message_item(event, &mut || {
                    Ok(format!("native-fixture-item-{next_ordinal}"))
                })
                .expect("canonical fixture user item");
                RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                    thread_id,
                    turn_id: active_turn_id
                        .clone()
                        .unwrap_or_else(|| format!("native-fixture-turn-{next_ordinal}")),
                    item,
                    content_token_count: None,
                    started_at_ms: None,
                    completed_at_ms: 1_735_905_601_000,
                }))
            }
            item => item,
        };
        if matches!(
            &item,
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(_) | EventMsg::TurnAborted(_),
                ..
            }
        ) {
            active_turn_id = None;
        }
        let line = RolloutLine {
            timestamp: TIMESTAMP.to_string(),
            ordinal: Some(next_ordinal),
            item,
        };
        next_ordinal = next_ordinal.checked_add(1).expect("test ordinal");
        writeln!(
            file,
            "{}",
            serde_json::to_string(&line).expect("serialize Paginated segment record")
        )
        .expect("write Paginated segment record");
    }
    next_ordinal
}

fn set_paginated_subagent_history_start(path: &Path, boundary: u64) {
    let text = fs::read_to_string(path).expect("read Paginated rollout");
    let mut lines = text.lines();
    let mut first = codex_rollout::parse_rollout_line(lines.next().expect("session metadata line"))
        .expect("parse session metadata line");
    let RolloutItem::SessionMeta(metadata) = &mut first.item else {
        panic!("first rollout item must be session metadata");
    };
    metadata.meta.source = SessionSource::SubAgent(SubAgentSource::Other("test".to_string()));
    metadata.meta.subagent_history_start_ordinal = Some(boundary);
    let mut output = serde_json::to_string(&first).expect("serialize session metadata");
    output.push('\n');
    for line in lines {
        output.push_str(line);
        output.push('\n');
    }
    fs::write(path, output).expect("rewrite Paginated session metadata");
}

pub(super) fn segment_reference(
    path: PathBuf,
    thread_id: ThreadId,
    segment_id: SegmentId,
) -> RolloutItem {
    RolloutItem::RolloutReference(RolloutReferenceItem {
        rollout_id: Some(thread_id),
        rollout_path: path,
        thread_id: Some(thread_id),
        rollout_timestamp: None,
        segment_id: Some(segment_id),
        max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
        nth_user_message: None,
        compacted_replacement_history_filter_texts: None,
    })
}

fn move_to_archived(home: &Path, path: PathBuf) -> PathBuf {
    let directory = home.join(codex_rollout::ARCHIVED_SESSIONS_SUBDIR);
    fs::create_dir_all(&directory).expect("create archived rollout directory");
    let archived_path = directory.join(path.file_name().expect("rollout filename"));
    fs::rename(path, &archived_path).expect("archive rollout");
    archived_path
}

fn compress_rollout(path: &Path) -> PathBuf {
    let compressed_path = path.with_extension("jsonl.zst");
    let compressed = zstd::stream::encode_all(
        fs::File::open(path).expect("open rollout"),
        /*level*/ 3,
    )
    .expect("compress rollout");
    fs::write(&compressed_path, compressed).expect("write compressed rollout");
    fs::remove_file(path).expect("remove plain rollout");
    compressed_path
}

pub(super) fn user_message(text: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
        message: text.to_string(),
        ..UserMessageEvent::default()
    }))
}

#[tokio::test]
async fn generated_id_rewrite_matches_replay_and_preserves_explicit_ids() {
    let home = Arc::new(TempDir::new().expect("create home"));
    let owner = IoOwner::Scratch(Arc::clone(&home));
    let thread_id = ThreadId::new();
    let segments = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let oldest = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segments[0].to_string())
        .join(&filename);
    let reasoning = |text: &str| {
        RolloutItem::EventMsg(EventMsg::AgentReasoning(
            codex_protocol::protocol::AgentReasoningEvent {
                text: text.to_string(),
            },
        ))
    };
    write_legacy_segment(
        &oldest,
        home.path(),
        thread_id,
        segments[0],
        vec![
            turn_started("split"),
            user_message("generated item-1"),
            reasoning("first"),
        ],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        &active,
        home.path(),
        thread_id,
        segments[1],
        vec![
            segment_reference(oldest, thread_id, segments[0]),
            reasoning("second"),
            exec_completion("split", "item-1", "ok"),
            RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                thread_id,
                turn_id: "split".to_string(),
                item: TurnItem::Reasoning(ReasoningItem {
                    id: "item-2".to_string(),
                    summary_text: vec!["explicit".to_string()],
                    raw_content: Vec::new(),
                }),
                content_token_count: None,
                started_at_ms: None,
                completed_at_ms: 1,
            })),
            agent_message("generated answer"),
            RolloutItem::EventMsg(EventMsg::ContextCompacted(
                codex_protocol::protocol::ContextCompactedEvent,
            )),
            RolloutItem::EventMsg(EventMsg::EnteredReviewMode(
                codex_protocol::protocol::EnteredReviewModeEvent {
                    target: codex_protocol::protocol::ReviewTarget::UncommittedChanges,
                    user_facing_hint: None,
                    turn_id: None,
                    item_id: None,
                },
            )),
            RolloutItem::EventMsg(EventMsg::ExitedReviewMode(
                codex_protocol::protocol::ExitedReviewModeEvent {
                    turn_id: None,
                    item_id: None,
                    review_output: None,
                },
            )),
            RolloutItem::EventMsg(EventMsg::EnteredReviewMode(
                codex_protocol::protocol::EnteredReviewModeEvent {
                    target: codex_protocol::protocol::ReviewTarget::UncommittedChanges,
                    user_facing_hint: None,
                    turn_id: None,
                    item_id: Some("item-5".to_string()),
                },
            )),
            turn_complete("split"),
        ],
    );
    let mut plan = plan_legacy_lineage(home.path(), &active)
        .await
        .expect("plan lineage");
    let mut rewritten = stage_legacy_lineage(&plan, &home.path().join("rewrite"), &owner)
        .await
        .expect("stage original IDs");
    plan.synthetic_item_id_remap.extend([
        ("item-1".to_string(), "item-10000000000".to_string()),
        ("item-2".to_string(), "item-30000000000".to_string()),
        ("item-3".to_string(), "item-40000000000".to_string()),
        ("item-4".to_string(), "i".to_string()),
        ("item-5".to_string(), "item-60000000000".to_string()),
        ("item-6".to_string(), "item-70000000000".to_string()),
    ]);
    let expected = stage_legacy_lineage(&plan, &home.path().join("reference"), &owner)
        .await
        .expect("replay with remap");
    rewrite_generated_item_ids(
        &mut rewritten.targets,
        &plan.synthetic_item_id_remap,
        &owner,
    )
    .await
    .expect("rewrite generated IDs");
    for (actual, expected) in rewritten.targets.iter().zip(&expected.targets) {
        assert_eq!(
            fs::read(&actual.staged_path).expect("rewritten bytes"),
            fs::read(&expected.staged_path).expect("reference bytes")
        );
        assert_eq!(
            (
                actual.byte_count,
                actual.record_count,
                &actual.sha256,
                actual.start_ordinal,
                actual.end_ordinal_exclusive
            ),
            (
                expected.byte_count,
                expected.record_count,
                &expected.sha256,
                expected.start_ordinal,
                expected.end_ordinal_exclusive
            )
        );
    }
    let active_bytes = fs::read(&rewritten.targets[1].staged_path).expect("active canonical bytes");
    let lines = active_bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<serde_json::Value>(line).expect("canonical JSON"))
        .collect::<Vec<_>>();
    let ids = lines
        .iter()
        .filter_map(|line| {
            line.pointer("/payload/item/id")
                .and_then(serde_json::Value::as_str)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec![
            "item-30000000000",
            "item-1",
            "item-2",
            "item-40000000000",
            "i",
            "item-60000000000",
            "item-70000000000",
            "item-5"
        ]
    );

    let remap = std::mem::take(&mut plan.synthetic_item_id_remap);
    let mut damaged = stage_legacy_lineage(&plan, &home.path().join("damaged"), &owner)
        .await
        .expect("stage damage fixture");
    let mut bytes = fs::read(&damaged.targets[0].staged_path).expect("read damage fixture");
    *bytes.last_mut().expect("nonempty staged file") = b' ';
    fs::write(&damaged.targets[0].staged_path, bytes).expect("damage unpublished staging");
    let error = rewrite_generated_item_ids(&mut damaged.targets, &remap, &owner)
        .await
        .expect_err("reject changed staging");
    assert!(error.to_string().contains("staged file changed"));
    for source in &plan.sources {
        assert_eq!(
            hash_file(&source.path).await.expect("original source hash"),
            (source.byte_count, source.sha256.clone())
        );
    }
}

fn agent_message(text: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
        file_environment: None,
        moderation: None,
        message: text.to_string(),
        phase: None,
        memory_citation: None,
        delivery: None,
        questions: None,
    }))
}

fn token_count_with_float_rate_limit(used_percent: f64) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TokenCount(TokenCountEvent {
        info: None,
        rate_limits: Some(RateLimitSnapshot {
            limit_id: None,
            limit_name: None,
            normal_model_slug: None,
            primary: Some(RateLimitWindow {
                used_percent,
                window_minutes: Some(60),
                resets_at: Some(1_800_000_000),
            }),
            secondary: None,
            credits: None,
            individual_limit: None,
            spend_control_reached: None,
            plan_type: None,
            rate_limit_reached_type: None,
        }),
    }))
}

fn input_response_message(role: &str, text: &str) -> ResponseItem {
    ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: role.to_string(),
        content: vec![ContentItem::InputText {
            text: text.to_string(),
        }],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    }
}

fn rollout_response_item(item: ResponseItem) -> RolloutItem {
    RolloutItem::ResponseItem(item.into())
}

fn exec_completion(turn_id: &str, call_id: &str, output: &str) -> RolloutItem {
    serde_json::from_value(json!({
        "type": "event_msg",
        "payload": {
            "type": "exec_command_end",
            "call_id": call_id,
            "turn_id": turn_id,
            "command": ["echo", "ok"],
            "cwd": "file:///tmp",
            "parsed_cmd": [],
            "source": "agent",
            "stdout": output,
            "stderr": "",
            "aggregated_output": output,
            "exit_code": 0,
            "duration": {"secs": 0, "nanos": 0},
            "formatted_output": output,
            "status": "completed"
        }
    }))
    .expect("build legacy exec completion")
}

fn item_completed(turn_id: &str, item_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
        content_token_count: None,
        thread_id: ThreadId::new(),
        turn_id: turn_id.to_string(),
        item: TurnItem::Reasoning(ReasoningItem {
            id: item_id.to_string(),
            summary_text: vec!["summary".to_string()],
            raw_content: Vec::new(),
        }),
        started_at_ms: None,
        completed_at_ms: 1_735_905_601_000,
    }))
}

pub(super) fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        client_turn_id: None,
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        root_turn_id: None,
        trace_id: None,
        started_at: Some(1_735_905_600),
        model_context_window: Some(258_400),
        collaboration_mode_kind: Default::default(),
    }))
}

pub(super) fn turn_complete(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        client_turn_id: None,
        turn_id: turn_id.to_string(),
        root_turn_id: None,
        last_agent_message: None,
        error: None,
        started_at: Some(1_735_905_600),
        completed_at: Some(1_735_905_601),
        duration_ms: Some(1_000),
        time_to_first_token_ms: Some(100),
    }))
}

pub(super) fn completed_user_message(
    thread_id: ThreadId,
    turn_id: &str,
    item_id: &str,
    text: &str,
) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
        thread_id,
        turn_id: turn_id.to_string(),
        item: TurnItem::UserMessage(UserMessageItem {
            id: item_id.to_string(),
            client_id: None,
            content: vec![UserInput::Text {
                text: text.to_string(),
                text_elements: Vec::new(),
            }],
        }),
        content_token_count: None,
        started_at_ms: None,
        completed_at_ms: 1_735_905_601_000,
    }))
}

fn started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        root_turn_id: None,
        trace_id: None,
        started_at: Some(1_735_905_600),
        model_context_window: None,
        collaboration_mode_kind: Default::default(),
    }))
}

fn compacted(replacement_history: Vec<ResponseItem>) -> RolloutItem {
    RolloutItem::Compacted(Box::new(CompactedItem {
        message: "checkpoint".to_string(),
        replacement_history: Some(replacement_history.into_iter().map(Into::into).collect()),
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

fn completed(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        root_turn_id: None,
        turn_id: turn_id.to_string(),
        client_turn_id: None,
        last_agent_message: None,
        error: None,
        started_at: Some(1_735_905_600),
        completed_at: Some(1_735_905_601),
        duration_ms: Some(1_000),
        time_to_first_token_ms: None,
    }))
}

fn bounded_subagent_items(cwd: &Path) -> Vec<RolloutItem> {
    vec![
        RolloutItem::Compacted(Box::new(CompactedItem {
            message: "superseded checkpoint".repeat(1024),
            replacement_history: Some(Vec::new()),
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
        })),
        RolloutItem::Compacted(Box::new(CompactedItem {
            message: "latest checkpoint".to_string(),
            replacement_history: Some(vec![
                ResponseItem::Message {
                    encrypted_content: None,
                    status: None,
                    id: None,
                    role: "user".to_string(),
                    content: vec![ContentItem::InputText {
                        text: "latest compacted context".to_string(),
                    }],
                    phase: None,
                    internal_chat_message_metadata_passthrough: None,
                }
                .into(),
            ]),
            retained_context: None,
            retained_context_replay: None,
            guardian_history: None,
            mcp_resource_origins: None,
            window_number: Some(2),
            first_window_id: None,
            previous_window_id: None,
            window_id: None,
            compaction_response_id: None,
            latest_token_usage_record: None,
            resume_metadata: None,
            segment_state_checkpoint: None,
        })),
        started("child-turn"),
        RolloutItem::TurnContext(TurnContextItem {
            turn_id: Some("child-turn".to_string()),
            root_turn_id: None,
            disabled_plugin_ids: None,
            cwd: serde_json::from_value(json!(cwd)).expect("absolute cwd"),
            approval_policy: AskForApproval::Never,
            approvals_reviewer: None,
            permission_profile: PermissionProfile::read_only(),
            active_permission_profile: None,
            direct_only_tool_namespaces: None,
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
        }),
        user_message("child question"),
        agent_message("child answer"),
        completed("child-turn"),
    ]
}

fn read_rollout(path: &Path) -> Vec<RolloutLine> {
    fs::read_to_string(path)
        .expect("read migrated rollout")
        .lines()
        .map(|line| codex_rollout::parse_rollout_line(line).expect("parse migrated rollout"))
        .collect()
}

fn decoded_rollout_bytes(path: &Path) -> Vec<u8> {
    if path.extension().is_some_and(|extension| extension == "zst") {
        zstd::stream::decode_all(fs::File::open(path).expect("open compressed rollout"))
            .expect("decode compressed rollout")
    } else {
        fs::read(path).expect("read rollout")
    }
}

fn assert_manifest_target_matches_published_rollout(
    target: &super::RolloutMigrationLineageTarget,
    path: &Path,
) {
    let bytes = decoded_rollout_bytes(path);
    assert_eq!(
        target.byte_count,
        u64::try_from(bytes.len()).expect("payload byte count fits u64")
    );
    assert_eq!(target.sha256, format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(
        target.record_count,
        u64::try_from(bytes.iter().filter(|byte| **byte == b'\n').count())
            .expect("record count fits u64")
    );
}

pub(super) fn set_history_base(path: &Path, history_base: HistoryPosition) {
    let contents = fs::read_to_string(path).expect("read rollout");
    let mut lines = contents.lines();
    let mut head: serde_json::Value =
        serde_json::from_str(lines.next().expect("session metadata")).expect("parse metadata");
    head["payload"]["history_base"] =
        serde_json::to_value(history_base).expect("serialize history base");
    let mut updated = serde_json::to_string(&head).expect("serialize metadata");
    for line in lines {
        updated.push('\n');
        updated.push_str(line);
    }
    updated.push('\n');
    fs::write(path, updated).expect("write history base");
}

async fn assert_no_migration_artifacts(home: &Path, path: &Path, thread_id: ThreadId) {
    let journal_path = migration_journal_path(home, thread_id);
    assert!(
        !journal_path.exists(),
        "unexpected journal: {}",
        fs::read_to_string(&journal_path).unwrap_or_else(|error| error.to_string())
    );
    assert!(!staged_rollout_path(path).expect("staged path").exists());
    assert!(
        !rewritten_staged_rollout_path(&staged_rollout_path(path).expect("staged path"))
            .expect("rewritten path")
            .exists()
    );
    assert!(
        !compressed_staged_rollout_path(path)
            .expect("compressed staged path")
            .exists()
    );
    assert!(
        !decompressed_staged_rollout_path(path)
            .expect("decompressed path")
            .exists()
    );
}

async fn projection_checkpoint(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> Option<(u64, u64)> {
    thread_history::projection_state(store, thread_id)
        .await
        .expect("read projection checkpoint")
        .map(|state| (state.next_byte_offset, state.next_ordinal))
}

async fn history_row_counts(store: &LocalThreadStore, thread_id: ThreadId) -> (i64, i64) {
    sqlx::query_as::<_, (i64, i64)>(
        r#"
SELECT
    (SELECT COUNT(*) FROM thread_turns WHERE thread_id = ?),
    (SELECT COUNT(*) FROM thread_items WHERE thread_id = ?)
        "#,
    )
    .bind(thread_id.to_string())
    .bind(thread_id.to_string())
    .fetch_one(store.thread_history_db().await.expect("thread history db"))
    .await
    .expect("read thread history row counts")
}

pub(super) fn apply_options() -> RolloutMigrationOptions {
    RolloutMigrationOptions {
        mode: RolloutMigrationMode::Apply,
        max_mib_per_second: Some(1024),
        ..RolloutMigrationOptions::default()
    }
}

fn assert_failed_with_reason(
    outcome: &super::RolloutMigrationOutcome,
    failure_reason: RolloutMigrationFailureReason,
) {
    assert_eq!(
        (outcome.status, outcome.failure_reason),
        (RolloutMigrationStatus::Failed, Some(failure_reason))
    );
}

pub(super) async fn indexed_store(home: &Path) -> LocalThreadStore {
    let config = test_config(home);
    let rollout_config = RolloutConfig {
        codex_home: config.codex_home.clone(),
        sqlite: config.sqlite.clone(),
        cwd: home.to_path_buf(),
        model_provider_id: config.default_model_provider_id.clone(),
        generate_memories: false,
    };
    let state_db = codex_rollout::state_db::try_init(&rollout_config)
        .await
        .expect("backfill legacy thread metadata");
    LocalThreadStore::new(config, Some(state_db))
}

#[tokio::test]
async fn native_thread_load_does_not_wait_for_an_unrelated_migration_job() {
    let home = TempDir::new().expect("create Codex home");
    let legacy_id = ThreadId::new();
    write_rollout(
        home.path(),
        legacy_id,
        SessionSource::Cli,
        vec![user_message("legacy")],
    );
    let native_id = ThreadId::new();
    let native_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{native_id}.jsonl"));
    write_paginated_segment(
        &native_path,
        home.path(),
        native_id,
        SegmentId::new(),
        /*start_ordinal*/ 0,
        vec![completed_user_message(
            native_id,
            "native-turn",
            "native-item",
            "native",
        )],
    );
    let store = indexed_store(home.path()).await;
    super::super::thread_history_materialization::materialize_to_sqlite(
        &store,
        native_id,
        native_path.as_path(),
    )
    .await
    .expect("materialize ready native projection");
    let job = codex_rollout::try_acquire_rollout_maintenance_job_lock(home.path())
        .expect("open migration lock")
        .expect("claim unrelated job");
    store.start_automatic_rollout_migration();
    tokio::time::timeout(
        Duration::from_secs(2),
        store.await_automatic_rollout_migration(native_id),
    )
    .await
    .expect("native thread must not wait for the migration worker")
    .expect("native thread is ready");
    assert!(
        !super::startup::processed_thread_ids(&store)
            .await
            .contains(&native_id)
    );
    drop(job);
    tokio::time::timeout(
        Duration::from_secs(5),
        store.await_automatic_rollout_migration(legacy_id),
    )
    .await
    .expect("legacy migration finishes after contention")
    .expect("legacy migration succeeds");
}

pub(super) async fn list_active_summary_turns(
    store: &LocalThreadStore,
    thread_id: ThreadId,
) -> TurnPage {
    store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read projected turns")
}

#[tokio::test]
async fn migration_publishes_canonical_projected_history_and_is_idempotent() {
    assert_migrated_user_message("first question", Vec::new()).await;
    let element = TextElement::new(ByteRange { start: 0, end: 0 }, Some("selection".into()));
    assert_migrated_user_message("", vec![element]).await;
}

async fn assert_migrated_user_message(message: &str, text_elements: Vec<TextElement>) {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let user_event = UserMessageEvent {
        message: message.to_string(),
        text_elements: text_elements.clone(),
        images: Some(vec![Arc::from("https://example.com/image.png")]),
        image_details: vec![Some(ImageDetail::Original)],
        file_ids: Some(vec!["file_123".to_string()]),
        file_id_details: vec![Some(ImageDetail::High)],
        image_order: vec![UserMessageImageKind::File, UserMessageImageKind::Inline],
        audio: Some(vec!["data:audio/wav;base64,YXVkaW8=".into()]),
        audio_references: Some(vec![AudioReference::File {
            file_id: "file_audio".into(),
        }]),
        audio_order: vec![UserMessageAudioKind::File, UserMessageAudioKind::Inline],
        ..Default::default()
    };
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            RolloutItem::EventMsg(EventMsg::UserMessage(user_event)),
            agent_message("first answer"),
        ],
    );
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy rollout");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );

    let lines = read_rollout(&path);
    assert_eq!(
        lines.iter().map(|line| line.ordinal).collect::<Vec<_>>(),
        (0..lines.len() as u64).map(Some).collect::<Vec<_>>()
    );
    assert!(matches!(
        &lines[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
                && metadata.meta.id == thread_id
                && metadata.meta.history_base.is_none()
    ));
    assert_eq!(
        lines
            .iter()
            .filter(|line| matches!(
                line.item,
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_),
                    ..
                }
            ))
            .count(),
        2
    );
    let user_item = lines.iter().find_map(|line| match &line.item {
        RolloutItem::EventMsg {
            event:
                EventMsg::ItemCompleted(ItemCompletedEvent {
                    item: TurnItem::UserMessage(item),
                    ..
                }),
            ..
        } => Some(item),
        _ => None,
    });
    let expected_content = vec![
        UserInput::Text {
            text: message.to_string(),
            text_elements,
        },
        UserInput::Image {
            image: ImageReference::File {
                file_id: "file_123".to_string(),
            },
            detail: Some(ImageDetail::High),
        },
        UserInput::Image {
            image: ImageReference::Inline {
                image_url: Arc::from("https://example.com/image.png"),
            },
            detail: Some(ImageDetail::Original),
        },
        UserInput::Audio {
            audio: AudioReference::File {
                file_id: "file_audio".into(),
            },
        },
        UserInput::Audio {
            audio: AudioReference::Inline {
                audio_url: "data:audio/wav;base64,YXVkaW8=".into(),
            },
        },
    ];
    assert_eq!(user_item.map(|item| &item.content), Some(&expected_content));

    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);

    let bytes = fs::read(&path).expect("read first migration");
    let second = store
        .migrate_rollouts(apply_options())
        .await
        .expect("rerun migration");
    assert_eq!(
        second.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
    assert_eq!(fs::read(&path).expect("read idempotent rollout"), bytes);
}

#[tokio::test]
async fn migration_skips_non_selected_reverted_rollout_and_projects_selected_rollout_id() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let rollout_id = ThreadId::new();
    let old_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("selected question"),
            agent_message("selected answer"),
        ],
    );
    let selected_path = old_path.with_file_name(format!(
        "rollout-2025-01-03T12-00-01-{thread_id}_{rollout_id}.jsonl"
    ));
    fs::copy(&old_path, &selected_path).expect("create replacement physical rollout");
    let old_bytes = fs::read(&old_path).expect("read original rollout");
    let store = indexed_store(home.path()).await;
    let state_db = store.state_db.as_ref().expect("state db");
    let mut metadata = state_db
        .get_thread(thread_id)
        .await
        .expect("read thread metadata")
        .expect("thread metadata");
    metadata.rollout_path = selected_path.clone();
    state_db
        .upsert_thread(&metadata)
        .await
        .expect("select replacement physical rollout");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate selected rollout");

    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].thread_id, Some(thread_id));
    assert_eq!(report.outcomes[0].rollout_path, selected_path);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_eq!(
        fs::read(&old_path).expect("read original rollout"),
        old_bytes
    );
    assert!(matches!(
        read_rollout(&old_path).first().map(|line| &line.item),
        Some(RolloutItem::SessionMeta(metadata))
            if metadata.meta.history_mode == ThreadHistoryMode::Legacy
    ));
    assert!(matches!(
        read_rollout(&selected_path).first().map(|line| &line.item),
        Some(RolloutItem::SessionMeta(metadata))
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
    ));
    assert!(
        thread_history::projection_state(&store, thread_id)
            .await
            .expect("read stable-id projection")
            .is_none()
    );
    let projection = thread_history::projection_state(&store, rollout_id)
        .await
        .expect("read physical rollout projection")
        .expect("physical rollout projection");
    assert_eq!(
        projection.next_byte_offset,
        fs::metadata(&selected_path)
            .expect("selected rollout metadata")
            .len()
    );
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);
}

#[tokio::test]
async fn migration_name_promotion_reuses_a_completed_batch_lookup() {
    for batch_lookup_completed in [false, true] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        write_rollout(
            home.path(),
            thread_id,
            SessionSource::Cli,
            vec![user_message("question")],
        );
        let store = indexed_store(home.path()).await;
        let names = std::collections::HashMap::new();
        codex_rollout::append_thread_name(home.path(), thread_id, "indexed name")
            .await
            .expect("append name after batch lookup");

        store
            .promote_legacy_name(thread_id, batch_lookup_completed.then_some(&names))
            .await
            .expect("promote legacy name");

        let metadata = store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read metadata")
            .expect("thread");
        assert_eq!(
            (metadata.history_mode, metadata.name),
            (
                ThreadHistoryMode::Paginated,
                (!batch_lookup_completed).then(|| "indexed name".to_string()),
            ),
        );
    }
}

#[tokio::test]
async fn migration_name_promotion_only_replaces_legacy_guardian_default() {
    for (history_mode, name, batch_lookup_completed, expected_name) in [
        (
            ThreadHistoryMode::Legacy,
            codex_state::GUARDIAN_THREAD_TITLE,
            false,
            "indexed Guardian name",
        ),
        (
            ThreadHistoryMode::Legacy,
            "custom Guardian name",
            false,
            "custom Guardian name",
        ),
        (
            ThreadHistoryMode::Paginated,
            codex_state::GUARDIAN_THREAD_TITLE,
            false,
            codex_state::GUARDIAN_THREAD_TITLE,
        ),
        (
            ThreadHistoryMode::Paginated,
            "custom Guardian name",
            false,
            "custom Guardian name",
        ),
        (
            ThreadHistoryMode::Legacy,
            codex_state::GUARDIAN_THREAD_TITLE,
            true,
            codex_state::GUARDIAN_THREAD_TITLE,
        ),
    ] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        write_rollout(
            home.path(),
            thread_id,
            SessionSource::SubAgent(SubAgentSource::Other("guardian".to_string())),
            vec![user_message("synthetic Guardian prompt")],
        );
        let store = indexed_store(home.path()).await;
        let state_db = store.state_db.as_ref().expect("state db");
        let mut metadata = state_db
            .get_thread(thread_id)
            .await
            .expect("read metadata")
            .expect("thread");
        metadata.history_mode = history_mode;
        metadata.title = codex_state::GUARDIAN_THREAD_TITLE.to_string();
        state_db
            .upsert_thread(&metadata)
            .await
            .expect("seed Guardian metadata");
        // Upserts preserve an existing name; seed it through the explicit setter.
        assert!(
            state_db
                .update_thread_name(thread_id, Some(name))
                .await
                .expect("seed Guardian name")
        );
        let seeded = state_db
            .get_thread(thread_id)
            .await
            .expect("read seeded metadata")
            .expect("seeded thread");
        assert_eq!(
            (seeded.history_mode, seeded.name.as_deref()),
            (history_mode, Some(name)),
            "seed Guardian fixture",
        );
        let names = std::collections::HashMap::new();
        codex_rollout::append_thread_name(home.path(), thread_id, "indexed Guardian name")
            .await
            .expect("append indexed name after any completed batch lookup");

        // Call promotion directly: batch migration supplies an index result and cannot
        // exercise the on-demand lookup that must override a seeded Guardian default.
        store
            .promote_legacy_name(thread_id, batch_lookup_completed.then_some(&names))
            .await
            .expect("promote Guardian name");

        let promoted = state_db
            .get_thread(thread_id)
            .await
            .expect("read promoted metadata")
            .expect("promoted thread");
        assert_eq!(
            (promoted.history_mode, promoted.name.as_deref()),
            (ThreadHistoryMode::Paginated, Some(expected_name)),
            "history mode {history_mode:?}, name {name:?}, completed batch {batch_lookup_completed}",
        );
    }
}

#[tokio::test]
async fn migration_attributes_corrupt_reverted_filename_to_stable_thread_id() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let rollout_id = ThreadId::new();
    let directory = home.path().join("sessions/2025/01/03");
    fs::create_dir_all(&directory).expect("create rollout directory");
    let path = directory.join(format!(
        "rollout-2025-01-03T12-00-00-{thread_id}_{rollout_id}.jsonl"
    ));
    fs::write(&path, "{not json}\n").expect("write corrupt rollout");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let selected = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("inspect corrupt stable thread");
    assert_eq!(selected.outcomes.len(), 1);
    assert_eq!(selected.outcomes[0].thread_id, Some(thread_id));
    assert_eq!(selected.outcomes[0].status, RolloutMigrationStatus::Failed);

    let physical_only = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![rollout_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("physical rollout ID must not select stable thread");
    assert!(physical_only.outcomes.is_empty());
}

#[tokio::test]
async fn migration_supports_authenticated_noncanonical_selected_rollout() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let canonical_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("imported question"),
            agent_message("imported answer"),
        ],
    );
    let imported_path = canonical_path.with_file_name("rollout-imported.jsonl");
    fs::rename(&canonical_path, &imported_path).expect("rename imported rollout");
    let competing_thread_id = ThreadId::new();
    let competing_path = write_rollout(
        home.path(),
        competing_thread_id,
        SessionSource::Cli,
        vec![user_message("newer competing question")],
    );
    let newer_directory = home.path().join("sessions/2025/01/04");
    fs::create_dir_all(&newer_directory).expect("create newer directory");
    fs::rename(
        &competing_path,
        newer_directory.join(competing_path.file_name().expect("competing filename")),
    )
    .expect("move competing rollout");
    let store = indexed_store(home.path()).await;
    assert_eq!(
        store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read imported thread")
            .expect("imported thread metadata")
            .rollout_path,
        imported_path
    );

    let migrated = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("migrate imported rollout");
    assert_eq!(migrated.outcomes.len(), 1);
    assert_eq!(
        migrated.outcomes[0].status,
        RolloutMigrationStatus::Migrated
    );
    assert!(matches!(
        read_rollout(&imported_path).first().map(|line| &line.item),
        Some(RolloutItem::SessionMeta(metadata))
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
    ));
    let projection = thread_history::projection_state(&store, thread_id)
        .await
        .expect("read imported projection")
        .expect("imported projection");
    assert_eq!(
        projection.next_byte_offset,
        fs::metadata(&imported_path)
            .expect("imported rollout metadata")
            .len()
    );
    assert_eq!(
        list_active_summary_turns(&store, thread_id)
            .await
            .turns
            .len(),
        1
    );

    thread_history::delete_thread(&store, thread_id)
        .await
        .expect("simulate missing imported projection");
    let journal_path = migration_journal_path(home.path(), thread_id);
    write_migration_journal(
        &journal_path,
        &store
            .acquire_migration_locks_for_test(thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("simulate imported recovery journal");
    let recovered = store
        .migrate_rollouts(apply_options())
        .await
        .expect("recover imported rollout");
    assert_eq!(recovered.outcomes.len(), 2);
    assert_eq!(recovered.outcomes[0].thread_id, Some(thread_id));
    assert_eq!(
        recovered.outcomes[0].status,
        RolloutMigrationStatus::Migrated
    );
    assert_eq!(recovered.outcomes[1].thread_id, Some(competing_thread_id));
    assert_no_migration_artifacts(home.path(), &imported_path, thread_id).await;
    assert_eq!(
        list_active_summary_turns(&store, thread_id)
            .await
            .turns
            .len(),
        1
    );
}

#[tokio::test]
async fn migration_refuses_segmented_legacy_history_without_mutation() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("segmented question")],
    );
    set_history_base(
        &path,
        HistoryPosition {
            thread_id: parent_id,
            end_ordinal_exclusive: 7,
            end_byte_offset: 123,
        },
    );
    let original = fs::read(&path).expect("read segmented rollout");
    let store = indexed_store(home.path()).await;
    thread_history::apply_projection(
        &store,
        thread_id,
        /*rollout_path*/ None,
        /*start_offset*/ 0,
        /*next_offset*/ 0,
        /*initial_ordinal*/ 0,
        Vec::new(),
    )
    .await
    .expect("seed projection checkpoint");
    let projection_before = projection_checkpoint(&store, thread_id).await;
    let before_mode = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(thread_id)
        .await
        .expect("read thread metadata")
        .expect("thread metadata")
        .history_mode;

    for options in [RolloutMigrationOptions::default(), apply_options()] {
        let report = store
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..options
            })
            .await
            .expect("refuse segmented migration");
        assert_eq!(report.outcomes.len(), 1);
        assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
        assert!(
            report.outcomes[0]
                .message
                .as_deref()
                .is_some_and(|message| message.contains("segmented legacy rollout"))
        );
    }

    assert_eq!(fs::read(&path).expect("read refused rollout"), original);
    assert_eq!(
        projection_checkpoint(&store, thread_id).await,
        projection_before
    );
    assert_eq!(
        store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read thread metadata")
            .expect("thread metadata")
            .history_mode,
        before_mode
    );
    assert_no_migration_artifacts(home.path(), &path, thread_id).await;
}

#[tokio::test]
async fn lineage_migration_plan_authenticates_and_orders_segmented_legacy_sources() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let rollout_file = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let immutable_root = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string());
    let oldest_path = immutable_root
        .join(segment_ids[0].to_string())
        .join(rollout_file.as_str());
    write_legacy_segment(
        oldest_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![
            token_count_with_float_rate_limit(12.5),
            user_message("oldest"),
        ],
    );
    let middle_path = immutable_root
        .join(segment_ids[1].to_string())
        .join(rollout_file.as_str());
    write_legacy_segment(
        middle_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(oldest_path.clone(), thread_id, segment_ids[0]),
            user_message("middle"),
        ],
    );
    let active_path = home.path().join("sessions/2025/01/03").join(rollout_file);
    write_legacy_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[2],
        vec![
            segment_reference(middle_path.clone(), thread_id, segment_ids[1]),
            user_message("active"),
        ],
    );

    let original = [
        fs::read(oldest_path.as_path()).expect("read oldest"),
        fs::read(middle_path.as_path()).expect("read middle"),
        fs::read(active_path.as_path()).expect("read active"),
    ];
    let plan = plan_legacy_lineage(home.path(), active_path.as_path())
        .await
        .expect("plan segmented lineage");

    assert_eq!(plan.selected_thread_id, thread_id);
    assert_eq!(plan.selected_rollout_id, thread_id);
    assert_eq!(plan.sources.len(), 3);
    assert_eq!(plan.targets.len(), 3);
    assert!(
        plan.sources
            .iter()
            .all(|source| source.thread_id == thread_id && source.rollout_id == thread_id)
    );
    assert_eq!(
        plan.sources
            .iter()
            .map(|source| source.path.clone())
            .collect::<Vec<_>>(),
        vec![
            oldest_path.clone(),
            middle_path.clone(),
            active_path.clone()
        ]
    );
    assert_eq!(
        plan.sources
            .iter()
            .map(|source| source.segment_id)
            .collect::<Vec<_>>(),
        segment_ids.into_iter().map(Some).collect::<Vec<_>>()
    );
    assert!(plan.sources[0].predecessor.is_none());
    for source in &plan.sources[1..] {
        assert!(matches!(
            source.predecessor,
            Some(LegacyLineagePredecessor::RolloutReference(_))
        ));
    }
    assert!(
        plan.sources
            .iter()
            .all(|source| source.history_mode == ThreadHistoryMode::Legacy
                && source.record_count >= 2
                && source.byte_count > 0
                && source.sha256.len() == 64)
    );
    assert_eq!(
        plan.targets.iter().filter(|target| target.selected).count(),
        1
    );
    assert!(plan.targets.last().is_some_and(|target| target.selected));
    assert_ne!(
        plan.targets.last().expect("selected target").rollout_id,
        plan.selected_rollout_id
    );
    assert!(plan.targets.iter().all(|target| {
        target.thread_id == thread_id
            && target.segment_id.is_some()
            && target.path.starts_with(home.path())
            && !plan.sources.iter().any(|source| source.path == target.path)
    }));
    assert!(plan.targets[0].predecessor_segment_id.is_none());
    for index in 1..plan.targets.len() {
        assert_eq!(
            plan.targets[index].predecessor_segment_id,
            plan.targets[index - 1].segment_id
        );
    }
    assert_eq!(
        [
            fs::read(oldest_path).expect("reread oldest"),
            fs::read(middle_path).expect("reread middle"),
            fs::read(&active_path).expect("reread active"),
        ],
        original
    );

    let repeated = plan_legacy_lineage(home.path(), active_path.as_path())
        .await
        .expect("repeat segmented lineage plan");
    assert_eq!(
        repeated
            .sources
            .iter()
            .map(|source| (
                source.path.clone(),
                source.byte_count,
                source.record_count,
                source.sha256.clone(),
            ))
            .collect::<Vec<_>>(),
        plan.sources
            .iter()
            .map(|source| (
                source.path.clone(),
                source.byte_count,
                source.record_count,
                source.sha256.clone(),
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(repeated.targets, plan.targets);
}

#[tokio::test]
async fn lineage_migration_targets_are_scoped_to_divergent_selected_lineages() {
    let home = TempDir::new().expect("create Codex home");
    let shared_thread_id = ThreadId::new();
    let shared_segment_id = SegmentId::new();
    let shared_filename = format!("rollout-2025-01-03T12-00-00-{shared_thread_id}.jsonl");
    let shared_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(shared_thread_id.to_string())
        .join(shared_segment_id.to_string())
        .join(shared_filename);
    write_legacy_segment(
        shared_path.as_path(),
        home.path(),
        shared_thread_id,
        shared_segment_id,
        vec![user_message("shared predecessor")],
    );

    let selected_paths = [ThreadId::new(), ThreadId::new()].map(|thread_id| {
        let selected_path = home
            .path()
            .join("sessions/2025/01/03")
            .join(format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl"));
        write_legacy_segment(
            selected_path.as_path(),
            home.path(),
            thread_id,
            SegmentId::new(),
            vec![
                segment_reference(shared_path.clone(), shared_thread_id, shared_segment_id),
                user_message(thread_id.to_string().as_str()),
            ],
        );
        selected_path
    });
    let first = plan_legacy_lineage(home.path(), selected_paths[0].as_path())
        .await
        .expect("plan first divergent lineage");
    let second = plan_legacy_lineage(home.path(), selected_paths[1].as_path())
        .await
        .expect("plan second divergent lineage");

    assert_eq!(first.sources[0].path, shared_path);
    assert_eq!(second.sources[0].path, shared_path);
    assert_ne!(first.selected_thread_id, second.selected_thread_id);
    assert_ne!(first.targets[0].path, second.targets[0].path);
    assert_ne!(first.targets[0].segment_id, second.targets[0].segment_id);
    assert_ne!(first.targets[0].rollout_id, second.targets[0].rollout_id);
    assert_eq!(
        plan_legacy_lineage(home.path(), selected_paths[0].as_path())
            .await
            .expect("repeat first divergent lineage")
            .targets,
        first.targets
    );
}

#[tokio::test]
async fn sequential_fork_migrations_preserve_shared_legacy_and_native_ancestors() {
    async fn snapshot(
        store: &LocalThreadStore,
        id: ThreadId,
    ) -> Vec<(String, String, serde_json::Value)> {
        list_active_summary_turns(store, id)
            .await
            .turns
            .into_iter()
            .flat_map(|turn| {
                turn.items.into_iter().map(move |item| {
                    (
                        turn.turn_id.clone(),
                        item.item_id,
                        serde_json::to_value(item.payload).expect("projected item JSON"),
                    )
                })
            })
            .collect()
    }
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segments = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{parent_id}.jsonl");
    let oldest = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segments[0].to_string())
        .join(&filename);
    write_legacy_segment(
        &oldest,
        home.path(),
        parent_id,
        parent_segments[0],
        vec![
            turn_started("shared-oldest"),
            user_message("shared oldest"),
            turn_complete("shared-oldest"),
        ],
    );
    let parent_source = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        &parent_source,
        home.path(),
        parent_id,
        parent_segments[1],
        vec![
            segment_reference(oldest.clone(), parent_id, parent_segments[0]),
            turn_started("shared-parent"),
            user_message("shared parent"),
            turn_complete("shared-parent"),
        ],
    );
    let children = [ThreadId::new(), ThreadId::new(), ThreadId::new()];
    let child_segments = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let child_paths = children.map(|id| {
        home.path()
            .join("sessions/2025/01/03")
            .join(format!("rollout-2025-01-03T12-00-01-{id}.jsonl"))
    });
    for index in 0..children.len() {
        write_legacy_segment(
            &child_paths[index],
            home.path(),
            children[index],
            child_segments[index],
            vec![
                segment_reference(parent_source.clone(), parent_id, parent_segments[1]),
                turn_started(&format!("child-{index}")),
                user_message(&format!("branch {index}")),
                turn_complete(&format!("child-{index}")),
            ],
        );
    }
    let store = indexed_store(home.path()).await;
    let parent_report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![parent_id],
            ..apply_options()
        })
        .await
        .expect("migrate parent first");
    assert_eq!(
        parent_report.outcomes[0].status,
        RolloutMigrationStatus::Migrated
    );
    let parent_target = parent_report.outcomes[0].rollout_path.clone();
    let parent_meta = codex_rollout::read_session_meta_line(&parent_target)
        .await
        .expect("parent metadata");
    assert!(parent_meta.meta.history_base.is_some());
    let mut expected_prefix = snapshot(&store, parent_id).await;
    assert_eq!(expected_prefix.len(), 2);
    let mut preserved = vec![oldest, parent_source, parent_target.clone()]
        .into_iter()
        .map(|path| {
            let bytes = fs::read(&path).expect("read preserved source");
            (path, bytes)
        })
        .collect::<Vec<_>>();

    let mut native_predecessor = parent_target;
    let mut native_owner = parent_id;
    for index in 0..children.len() {
        if index > 0 {
            let meta = codex_rollout::read_session_meta_line(&native_predecessor)
                .await
                .expect("native predecessor");
            let mut reference = segment_reference(
                native_predecessor.clone(),
                native_owner,
                meta.meta.segment_id.expect("native segment identity"),
            );
            let RolloutItem::RolloutReference(reference_item) = &mut reference else {
                unreachable!()
            };
            reference_item.rollout_id = codex_rollout::rollout_id_from_path(&native_predecessor);
            write_legacy_segment(
                &child_paths[index],
                home.path(),
                children[index],
                child_segments[index],
                vec![
                    reference,
                    turn_started(&format!("child-{index}")),
                    user_message(&format!("branch {index}")),
                    turn_complete(&format!("child-{index}")),
                ],
            );
        }
        preserved.push((
            child_paths[index].clone(),
            fs::read(&child_paths[index]).expect("child source"),
        ));
        let report = store
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![children[index]],
                ..apply_options()
            })
            .await
            .expect("migrate next fork");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "{:?}",
            report.outcomes[0].message
        );
        let target = report.outcomes[0].rollout_path.clone();
        let after = snapshot(&store, children[index]).await;
        assert_eq!(&after[..expected_prefix.len()], expected_prefix.as_slice());
        assert_eq!(after.len(), expected_prefix.len() + 1);
        assert_eq!(
            after.last().expect("child item").2["content"][0]["text"],
            format!("branch {index}")
        );
        for (path, bytes) in &preserved {
            assert_eq!(fs::read(path).expect("preserved branch"), *bytes);
        }
        preserved.push((target.clone(), fs::read(&target).expect("published branch")));
        if index > 0 {
            native_predecessor = target;
            native_owner = children[index];
            expected_prefix = after;
        }
    }
    let restarted = indexed_store(home.path()).await;
    for child_id in children {
        let report = restarted
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![child_id],
                ..apply_options()
            })
            .await
            .expect("restart migration");
        assert!(
            report
                .outcomes
                .iter()
                .all(|outcome| outcome.status == RolloutMigrationStatus::AlreadyPaginated)
        );
    }
    for (path, bytes) in preserved {
        assert_eq!(fs::read(path).expect("preserved after restart"), bytes);
    }
}

#[tokio::test]
async fn legacy_fork_reuses_compressed_native_parent_with_decoded_byte_boundary() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment = SegmentId::new();
    let parent = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{parent_id}.jsonl"));
    let end = write_paginated_segment(
        &parent,
        home.path(),
        parent_id,
        parent_segment,
        /*start_ordinal*/ 0,
        vec![
            token_count_with_float_rate_limit(87.25),
            turn_started("parent"),
            completed_user_message(
                parent_id,
                "parent",
                "parent-item",
                "compressed native parent",
            ),
            turn_complete("parent"),
        ],
    );
    let logical_bytes = fs::metadata(&parent).expect("plain parent metadata").len();
    let parent = compress_rollout(&parent);
    let parent_bytes = fs::read(&parent).expect("compressed parent bytes");
    assert_ne!(logical_bytes, parent_bytes.len() as u64);
    let child_id = ThreadId::new();
    let child = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-01-{child_id}.jsonl"));
    write_legacy_segment(
        &child,
        home.path(),
        child_id,
        SegmentId::new(),
        vec![
            segment_reference(parent.clone(), parent_id, parent_segment),
            user_message("child"),
        ],
    );
    let store = indexed_store(home.path()).await;
    let plan = plan_legacy_lineage(home.path(), &child)
        .await
        .expect("plan compressed parent");
    assert_eq!(plan.sources.len(), 1);
    assert_eq!(
        plan.reference_dependencies[0].end_byte_offset,
        logical_bytes
    );
    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("migrate compressed native fork");
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let meta = codex_rollout::read_session_meta_line(&report.outcomes[0].rollout_path)
        .await
        .expect("read migrated child");
    assert_eq!(
        meta.meta.history_base,
        Some(HistoryPosition {
            thread_id: parent_id,
            end_ordinal_exclusive: end,
            end_byte_offset: logical_bytes,
        })
    );
    assert_eq!(
        fs::read(parent).expect("preserved compressed parent"),
        parent_bytes
    );
}

#[tokio::test]
async fn old_planned_journal_upgrades_native_parent_reuse_without_changing_sources() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment = SegmentId::new();
    let parent = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{parent_id}.jsonl"));
    write_paginated_segment(
        &parent,
        home.path(),
        parent_id,
        parent_segment,
        /*start_ordinal*/ 0,
        vec![
            turn_started("parent"),
            completed_user_message(parent_id, "parent", "parent-item", "native parent"),
            turn_complete("parent"),
        ],
    );
    let child_id = ThreadId::new();
    let child = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-01-{child_id}.jsonl"));
    write_legacy_segment(
        &child,
        home.path(),
        child_id,
        SegmentId::new(),
        vec![
            segment_reference(parent.clone(), parent_id, parent_segment),
            user_message("child"),
        ],
    );
    let before = [
        fs::read(&parent).expect("parent"),
        fs::read(&child).expect("child"),
    ];
    let store = indexed_store(home.path()).await;
    let journal_path = migration_journal_path(home.path(), child_id);
    let mut initial = LineageMigrationJournal::from_plan(
        &plan_legacy_lineage(home.path(), &child)
            .await
            .expect("current plan"),
    );
    initial.reuse_native_prefixes = false;
    write_lineage_migration_journal(
        &journal_path,
        &initial,
        &store
            .acquire_migration_locks_for_test(child_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("select old planning policy");
    let old_plan = plan_legacy_lineage(home.path(), &child)
        .await
        .expect("old plan");
    assert_eq!(old_plan.sources.len(), 2);
    let mut old_json = serde_json::to_value(LineageMigrationJournal::from_plan(&old_plan))
        .expect("old journal JSON");
    old_json
        .as_object_mut()
        .expect("journal object")
        .remove("reuse_native_prefixes");
    fs::write(
        &journal_path,
        serde_json::to_vec(&old_json).expect("encode old journal"),
    )
    .expect("write old v4 journal");
    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("recover old Planned journal");
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    assert_eq!(
        [
            fs::read(parent).expect("parent"),
            fs::read(child).expect("child")
        ],
        before
    );
    assert!(!journal_path.exists());
}

#[tokio::test]
async fn old_durable_native_parent_journals_keep_their_recorded_targets() {
    for phase in [
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
    ] {
        let home = TempDir::new().expect("create Codex home");
        let parent_id = ThreadId::new();
        let parent_segment = SegmentId::new();
        let parent = home
            .path()
            .join("sessions/2025/01/03")
            .join(format!("rollout-2025-01-03T12-00-00-{parent_id}.jsonl"));
        write_paginated_segment(
            &parent,
            home.path(),
            parent_id,
            parent_segment,
            /*start_ordinal*/ 0,
            vec![turn_started("empty-parent"), turn_complete("empty-parent")],
        );
        let child_id = ThreadId::new();
        let child = home
            .path()
            .join("sessions/2025/01/03")
            .join(format!("rollout-2025-01-03T12-00-01-{child_id}.jsonl"));
        write_legacy_segment(
            &child,
            home.path(),
            child_id,
            SegmentId::new(),
            vec![
                segment_reference(parent.clone(), parent_id, parent_segment),
                user_message("child"),
            ],
        );
        let store = indexed_store(home.path()).await;
        let journal_path = migration_journal_path(home.path(), child_id);
        let mut policy = LineageMigrationJournal::from_plan(
            &plan_legacy_lineage(home.path(), &child)
                .await
                .expect("current plan"),
        );
        policy.reuse_native_prefixes = false;
        let setup_locks = store
            .acquire_migration_locks_for_test(child_id)
            .await
            .expect("reserve old transaction staging");
        write_lineage_migration_journal(&journal_path, &policy, &setup_locks)
            .await
            .expect("old planning policy");
        let old_plan = plan_legacy_lineage(home.path(), &child)
            .await
            .expect("old plan");
        assert_eq!(old_plan.sources.len(), 2);
        let staged = stage_legacy_lineage(
            &old_plan,
            &journal_path.with_extension("staging"),
            &IoOwner::Migration(Arc::clone(&setup_locks)),
        )
        .await
        .expect("stage old native-parent plan");
        let expected = staged
            .targets
            .iter()
            .map(|target| {
                (
                    target.final_path.clone(),
                    target.byte_count,
                    target.sha256.clone(),
                )
            })
            .collect::<Vec<_>>();
        let mut journal = LineageMigrationJournal::from_plan(&old_plan);
        journal
            .record_staged_targets(&staged)
            .expect("record old durable targets");
        let mut old_json = serde_json::to_value(journal).expect("journal JSON");
        old_json
            .as_object_mut()
            .expect("journal object")
            .remove("reuse_native_prefixes");
        fs::write(
            &journal_path,
            serde_json::to_vec(&old_json).expect("old v4 JSON"),
        )
        .expect("old journal");
        drop(setup_locks);
        let mut limiter =
            RolloutMigrationRateLimiter::new(/*max_mib_per_second*/ None).expect("limiter");
        if phase == LineageMigrationPhase::ProjectionDurable {
            let plan = plan_legacy_lineage(home.path(), &child)
                .await
                .expect("recover old plan");
            let error = store
                .migrate_legacy_lineage_until_phase_for_test(
                    &child,
                    &journal_path,
                    plan,
                    &mut limiter,
                    phase,
                )
                .await
                .expect_err("stop after durable projection");
            assert!(
                error
                    .to_string()
                    .contains("injected lineage migration stop")
            );
            let mut journal = read_lineage_migration_journal(&journal_path)
                .await
                .expect("durable journal");
            let locks = store
                .acquire_migration_locks_for_test(child_id)
                .await
                .expect("reserve selected writer for publication");
            assert!(
                journal.targets.len() >= 2,
                "fixture must have multiple targets"
            );
            super::lineage_publish::publish_one_target(
                &mut journal.targets[0],
                home.path(),
                /*review_input*/ false,
                &locks,
            )
            .await
            .expect("publish first target");
            write_lineage_migration_journal(&journal_path, &journal, &locks)
                .await
                .expect("persist first target identity");
            drop(journal);
            drop(locks);
            let mut journal = read_lineage_migration_journal(&journal_path)
                .await
                .expect("reload partially published journal");
            assert!(journal.targets[0].published_sha256.is_some());
            assert!(journal.targets[1].published_sha256.is_none());
            let locks = store
                .acquire_migration_locks_for_test(child_id)
                .await
                .expect("reserve selected writer after interrupted publication");
            super::lineage_publish::publish_lineage_targets(&journal_path, &mut journal, &locks)
                .await
                .expect("publish before phase update");
            let selected = &staged.targets.last().expect("selected target").final_path;
            let db = store.state_db.as_ref().expect("state db");
            assert!(
                db.replace_rollout_path_if_current(child_id, &child, selected)
                    .await
                    .expect("select old target before phase update")
            );
            assert!(
                db.mark_thread_paginated(child_id, /*legacy_name*/ None)
                    .await
                    .expect("mark selected target")
            );
        }
        let locks = store
            .acquire_migration_locks_for_test(child_id)
            .await
            .expect("reserve selected writer for recovery");
        store
            .recover_legacy_lineage(child_id, &journal_path, &mut limiter, &locks)
            .await
            .expect("recover old durable plan");
        drop(locks);
        for (path, bytes, sha256) in expected {
            assert_eq!(
                hash_file(&path).await.expect("recorded target"),
                (bytes, sha256)
            );
        }
        assert!(!journal_path.exists());
    }
}

#[tokio::test]
async fn lineage_migration_stages_one_contiguous_paginated_ordinal_space() {
    let home = Arc::new(TempDir::new().expect("create Codex home"));
    let owner = IoOwner::Scratch(Arc::clone(&home));
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable_root = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string());
    let oldest = immutable_root
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        oldest.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![
            token_count_with_float_rate_limit(12.5),
            user_message("oldest"),
            compacted(Vec::new()),
        ],
    );
    let middle = immutable_root
        .join(segment_ids[1].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        middle.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(oldest, thread_id, segment_ids[0]),
            user_message("middle"),
        ],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[2],
        vec![
            segment_reference(middle, thread_id, segment_ids[1]),
            user_message("active"),
        ],
    );
    let plan = plan_legacy_lineage(home.path(), active.as_path())
        .await
        .expect("plan lineage");
    let measured = measure_legacy_lineage(&plan)
        .await
        .expect("measure lineage without writing");
    assert!(plan.sources.iter().all(|source| !source.has_rollback));
    let mut full_rollback_plan = plan.clone();
    full_rollback_plan.sources[0].has_rollback = true;
    let full_measured = measure_legacy_lineage(&full_rollback_plan)
        .await
        .expect("measure with the full rollback planner");
    assert_eq!(
        (&full_measured.targets, &full_measured.review_input_target),
        (&measured.targets, &measured.review_input_target),
        "skipping rollback planning must preserve every staged byte and target identity"
    );
    let stage_root = home.path().join("rollout-migrations/staging-a");
    let staged = stage_legacy_lineage(&plan, stage_root.as_path(), &owner)
        .await
        .expect("stage lineage");

    assert_eq!(staged.targets.len(), 3);
    assert_eq!(measured.targets.len(), staged.targets.len());
    assert_eq!(
        measured
            .targets
            .iter()
            .map(|target| (
                target.thread_id,
                target.rollout_id,
                target.segment_id,
                target.final_path.clone(),
                target.start_ordinal,
                target.end_ordinal_exclusive,
                target.byte_count,
                target.record_count,
                target.sha256.clone(),
                target.selected,
            ))
            .collect::<Vec<_>>(),
        staged
            .targets
            .iter()
            .map(|target| (
                target.thread_id,
                target.rollout_id,
                target.segment_id,
                target.final_path.clone(),
                target.start_ordinal,
                target.end_ordinal_exclusive,
                target.byte_count,
                target.record_count,
                target.sha256.clone(),
                target.selected,
            ))
            .collect::<Vec<_>>()
    );
    assert!(staged.targets.last().is_some_and(|target| target.selected));
    assert!(staged.targets.iter().all(|target| {
        target.staged_path.starts_with(stage_root.as_path())
            && target.byte_count > 0
            && target.record_count > 0
            && target.sha256.len() == 64
            && !target.final_path.exists()
    }));
    let mut next_ordinal = 0_u64;
    let mut saw_float_token_count = false;
    for (index, target) in staged.targets.iter().enumerate() {
        assert_eq!(target.start_ordinal, next_ordinal);
        let mut reader = codex_rollout::open_rollout_line_reader(target.staged_path.as_path())
            .await
            .expect("open staged target");
        let mut records = Vec::new();
        while let Some(raw) = reader.next_line().await.expect("read staged target") {
            let line = codex_rollout::parse_rollout_line(raw.as_str()).expect("parse staged line");
            assert_eq!(line.ordinal, Some(next_ordinal));
            next_ordinal += 1;
            if let RolloutItem::EventMsg {
                event: EventMsg::TokenCount(event),
                ..
            } = &line.item
                && event
                    .rate_limits
                    .as_ref()
                    .and_then(|limits| limits.primary.as_ref())
                    .is_some_and(|window| window.used_percent == 12.5)
            {
                saw_float_token_count = true;
            }
            records.push(line);
        }
        assert_eq!(target.end_ordinal_exclusive, next_ordinal);
        let RolloutItem::SessionMeta(metadata) = &records[0].item else {
            panic!("target must start with SessionMeta");
        };
        let expected_history_base = index.checked_sub(1).map(|predecessor| HistoryPosition {
            thread_id: staged.targets[predecessor].rollout_id,
            end_ordinal_exclusive: staged.targets[predecessor].end_ordinal_exclusive,
            end_byte_offset: staged.targets[predecessor].byte_count,
        });
        assert_eq!(metadata.meta.history_base, expected_history_base);
        assert!(
            records
                .iter()
                .all(|line| !matches!(line.item, RolloutItem::RolloutReference(_)))
        );
    }
    assert!(
        saw_float_token_count,
        "staged lineage must preserve arbitrary-precision token_count values"
    );

    let repeated = stage_legacy_lineage(
        &plan,
        home.path().join("rollout-migrations/staging-b").as_path(),
        &owner,
    )
    .await
    .expect("repeat stage lineage");
    assert_eq!(
        repeated
            .targets
            .iter()
            .map(|target| (
                target.start_ordinal,
                target.end_ordinal_exclusive,
                target.byte_count,
                target.record_count,
                target.sha256.clone(),
            ))
            .collect::<Vec<_>>(),
        staged
            .targets
            .iter()
            .map(|target| (
                target.start_ordinal,
                target.end_ordinal_exclusive,
                target.byte_count,
                target.record_count,
                target.sha256.clone(),
            ))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn migration_rewrites_segmented_paginated_references_as_native_history_base() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let predecessor_segment_id = SegmentId::new();
    let active_segment_id = SegmentId::new();
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(predecessor_segment_id.to_string())
        .join(filename.as_str());
    let predecessor_end = write_paginated_segment(
        predecessor_path.as_path(),
        home.path(),
        thread_id,
        predecessor_segment_id,
        /*start_ordinal*/ 0,
        vec![
            token_count_with_float_rate_limit(87.25),
            user_message("native migration predecessor"),
        ],
    );
    let active_path = home.path().join("sessions/2025/01/03").join(filename);
    write_paginated_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        active_segment_id,
        predecessor_end,
        vec![
            segment_reference(predecessor_path.clone(), thread_id, predecessor_segment_id),
            user_message("native migration active"),
        ],
    );
    let source_bytes = [
        fs::read(predecessor_path.as_path()).expect("read predecessor source"),
        fs::read(active_path.as_path()).expect("read active source"),
    ];
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("dry-run native migration");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(dry_run.outcomes[0].status, RolloutMigrationStatus::Eligible);
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("native migration manifest");
    assert_eq!(manifest.sources.len(), 2);
    assert_eq!(manifest.targets.len(), 2);
    assert!(manifest.reference_dependencies.is_empty());
    assert_eq!(manifest.targets[0].history_base, None);
    assert_eq!(
        manifest.targets[1].history_base,
        Some(HistoryPosition {
            thread_id: manifest.targets[0].rollout_id,
            end_ordinal_exclusive: manifest.targets[0].end_ordinal_exclusive,
            end_byte_offset: manifest.targets[0].byte_count,
        })
    );

    let applied = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("apply native migration");
    assert_eq!(applied.outcomes.len(), 1);
    assert_eq!(
        applied.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        applied.outcomes[0].message
    );
    let selected_path = applied.outcomes[0].rollout_path.clone();
    let selected_text = fs::read_to_string(selected_path.as_path()).expect("read selected target");
    assert!(!selected_text.contains("rollout_reference"));
    let selected_meta = codex_rollout::read_session_meta_line(selected_path.as_path())
        .await
        .expect("read selected metadata");
    assert_eq!(selected_meta.meta.id, thread_id);
    assert_eq!(
        selected_meta.meta.history_mode,
        ThreadHistoryMode::Paginated
    );
    let history_base = selected_meta
        .meta
        .history_base
        .expect("native history base");
    let native_predecessor =
        codex_rollout::find_rollout_path_by_rollout_id(home.path(), history_base.thread_id)
            .await
            .expect("resolve native predecessor")
            .expect("native predecessor exists");
    assert!(
        native_predecessor.starts_with(
            home.path()
                .join(codex_rollout::SESSIONS_SUBDIR)
                .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        ),
        "{}",
        native_predecessor.display()
    );
    assert_eq!(
        history_base.end_byte_offset,
        fs::metadata(native_predecessor.as_path())
            .expect("native predecessor metadata")
            .len()
    );
    assert!(
        !fs::read_to_string(native_predecessor.as_path())
            .expect("read native predecessor")
            .contains("rollout_reference")
    );

    let materialized =
        codex_rollout::materialize_rollout_lines(home.path(), selected_path.as_path())
            .await
            .expect("materialize native migration");
    let json = serde_json::to_string(&materialized).expect("serialize native migration");
    assert_eq!(json.matches("native migration predecessor").count(), 1);
    assert_eq!(json.matches("native migration active").count(), 1);
    assert_eq!(json.matches("\"used_percent\":87.25").count(), 1);
    let mut materialized_ordinals = materialized
        .iter()
        .filter_map(|line| line.ordinal)
        .collect::<Vec<_>>();
    materialized_ordinals.sort_unstable();
    assert_eq!(materialized_ordinals, vec![1, 2, 3, 4]);
    assert_eq!(history_base.end_ordinal_exclusive, 3);

    let repeated = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("repeat native migration");
    assert_eq!(repeated.outcomes.len(), 1);
    assert_eq!(
        repeated.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
    assert_eq!(repeated.outcomes[0].rollout_path, selected_path);
    assert_eq!(
        [
            fs::read(predecessor_path).expect("reread predecessor source"),
            fs::read(active_path).expect("reread active source"),
        ],
        source_bytes
    );
}

#[tokio::test]
async fn migration_rewrites_paginated_reference_lineage_deeper_than_desktop_bound() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let mut predecessor = None;
    let mut next_ordinal = 0;
    let mut source_paths = Vec::new();
    for index in 0..4 {
        let segment_id = SegmentId::new();
        let path = if index == 3 {
            home.path().join("sessions/2025/01/03").join(&filename)
        } else {
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment_id.to_string())
                .join(&filename)
        };
        let turn_id = format!("turn-{index}");
        let mut items = Vec::new();
        if let Some((predecessor_path, predecessor_segment_id)) = predecessor.take() {
            items.push(segment_reference(
                predecessor_path,
                thread_id,
                predecessor_segment_id,
            ));
        }
        items.push(turn_started(turn_id.as_str()));
        if index == 3 {
            // A valid interrupted turn can have items without a display-summary message.
            items.extend([
                item_completed(turn_id.as_str(), "reasoning-3"),
                RolloutItem::EventMsg(EventMsg::TurnAborted(TurnAbortedEvent {
                    client_turn_id: None,
                    turn_id: Some(turn_id.clone()),
                    root_turn_id: None,
                    reason: TurnAbortReason::Interrupted,
                    error: None,
                    started_at: None,
                    completed_at: None,
                    duration_ms: None,
                })),
            ]);
        } else {
            items.extend([
                completed_user_message(
                    thread_id,
                    turn_id.as_str(),
                    format!("user-{index}").as_str(),
                    format!("question-{index}").as_str(),
                ),
                turn_complete(turn_id.as_str()),
            ]);
        }
        next_ordinal = write_paginated_segment(
            path.as_path(),
            home.path(),
            thread_id,
            segment_id,
            next_ordinal,
            items,
        );
        predecessor = Some((path.clone(), segment_id));
        source_paths.push(path);
    }
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("dry-run deep Paginated lineage migration");
    assert_eq!(dry_run.outcomes[0].status, RolloutMigrationStatus::Eligible);
    assert_eq!(
        dry_run.outcomes[0]
            .manifest
            .as_ref()
            .expect("migration manifest")
            .targets
            .len(),
        4
    );

    let applied = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("apply deep Paginated lineage migration");
    assert_eq!(applied.outcomes[0].status, RolloutMigrationStatus::Migrated);
    let selected_path = applied.outcomes[0].rollout_path.as_path();
    let materialized = codex_rollout::materialize_rollout_lines(home.path(), selected_path)
        .await
        .expect("materialize deep native lineage");
    let materialized = serde_json::to_string(&materialized).expect("serialize native lineage");
    for index in 0..3 {
        assert_eq!(
            materialized
                .matches(format!("question-{index}").as_str())
                .count(),
            1
        );
    }
    assert!(!materialized.contains("rollout_reference"));
    assert_eq!(source_paths.len(), 4);
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("inspect migrated lineage projection"),
        "migration must publish the complete logical projection before returning"
    );

    let first_page = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 2,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read first migrated lineage page");
    assert_eq!(first_page.turns.len(), 2);
    let newest_turn = &first_page.turns[0];
    assert_eq!(newest_turn.status, crate::StoredTurnStatus::Interrupted);
    assert!(newest_turn.items.is_empty());
    let items = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: Some(newest_turn.turn_id.clone()),
            item_ids: None,
            include_archived: false,
            position: None,
            page_size: 2,
            sort_direction: SortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("read interrupted turn items");
    assert_eq!(
        items
            .items
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        vec!["reasoning-3"]
    );
    let second_page = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: first_page.next_cursor.clone(),
            page_size: 2,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read second migrated lineage page");
    assert_eq!(second_page.turns.len(), 2);
    assert!(second_page.next_cursor.is_none());
    let turn_ids = first_page
        .turns
        .iter()
        .chain(&second_page.turns)
        .map(|turn| turn.turn_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(turn_ids, vec!["turn-3", "turn-2", "turn-1", "turn-0"]);
}

#[tokio::test]
async fn migration_accepts_paginated_numeric_token_count_records() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    let predecessor_end = write_paginated_segment(
        predecessor_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        /*start_ordinal*/ 0,
        vec![user_message("numeric token predecessor")],
    );
    let active_path = home.path().join("sessions/2025/01/03").join(filename);
    let active_end = write_paginated_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        predecessor_end,
        vec![
            segment_reference(predecessor_path.clone(), thread_id, segment_ids[0]),
            user_message("numeric token active"),
        ],
    );
    let token_count = json!({
        "timestamp": "2026-08-18T21:03:49.690Z",
        "ordinal": active_end,
        "type": "event_msg",
        "payload": {
            "type": "token_count",
            "info": {
                "total_token_usage": {
                    "input_tokens": 319590193,
                    "cached_input_tokens": 312717039,
                    "cache_write_input_tokens": 6711808,
                    "output_tokens": 364803,
                    "reasoning_output_tokens": 57778,
                    "total_tokens": 319954996
                },
                "last_token_usage": {
                    "input_tokens": 203881,
                    "cached_input_tokens": 0,
                    "cache_write_input_tokens": 203740,
                    "output_tokens": 280,
                    "reasoning_output_tokens": 184,
                    "total_tokens": 204161
                },
                "model_context_window": 258400
            },
            "rate_limits": {
                "limit_id": "codex",
                "limit_name": null,
                "primary": {
                    "used_percent": 0.0,
                    "window_minutes": 1,
                    "resets_at": 1787087041
                },
                "secondary": {
                    "used_percent": 0.0,
                    "window_minutes": 300,
                    "resets_at": 1787102386
                },
                "credits": {
                    "has_credits": true,
                    "unlimited": true,
                    "balance": null
                },
                "individual_limit": null,
                "spend_control_reached": null,
                "plan_type": "business",
                "rate_limit_reached_type": null
            }
        }
    });
    let token_count = serde_json::to_string(&token_count).expect("serialize token count");
    assert_eq!(
        serde_json::to_value(
            codex_rollout::parse_rollout_line(&token_count)
                .expect("canonical rollout decoder accepts numeric token count")
        )
        .expect("serialize canonical decode"),
        serde_json::to_value(
            RolloutRecorder::parse_rollout_line_value(
                serde_json::from_str(&token_count).expect("token count JSON"),
            )
            .expect("canonical rollout decoder")
            .expect("numeric token count record"),
        )
        .expect("serialize canonical decode")
    );
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(active_path.as_path())
            .expect("open active segment"),
        "{token_count}"
    )
    .expect("append token count");
    let source_bytes = [
        fs::read(predecessor_path.as_path()).expect("read predecessor source"),
        fs::read(active_path.as_path()).expect("read active source"),
    ];

    let store = indexed_store(home.path()).await;
    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("migrate Paginated numeric token count");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        report.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize migrated numeric token count");
    assert!(materialized.iter().any(|line| matches!(
        line.item,
        RolloutItem::EventMsg {
            event: EventMsg::TokenCount(_),
            ..
        }
    )));
    assert_eq!(
        [
            fs::read(predecessor_path).expect("reread predecessor source"),
            fs::read(active_path).expect("reread active source"),
        ],
        source_bytes
    );
}

/// Reproduces three writer restarts, including one immediately before a compaction record.
fn write_token_count_ordinal_reuse_fixture(home: &Path) -> (ThreadId, PathBuf, PathBuf) {
    let thread_id = ThreadId::new();
    let segments = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor = home
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segments[0].to_string())
        .join(&filename);
    let start = write_paginated_segment(
        &predecessor,
        home,
        thread_id,
        segments[0],
        /*start_ordinal*/ 0,
        vec![
            started("predecessor-turn"),
            completed_user_message(thread_id, "predecessor-turn", "predecessor-item", "before"),
            completed("predecessor-turn"),
        ],
    );
    let active = home.join("sessions/2025/01/03").join(filename);
    let token = codex_rollout::decode_rollout_line(json!({
        "timestamp": TIMESTAMP, "ordinal": 0, "type": "event_msg",
        "payload": { "type": "token_count", "info": null,
            "rate_limits": { "primary": { "used_percent": 12.5, "window_minutes": 300, "resets_at": 1786689000 } } }
    }))
    .expect("decode numeric token_count");
    write_paginated_segment(
        &active,
        home,
        thread_id,
        segments[1],
        start,
        vec![
            segment_reference(predecessor.clone(), thread_id, segments[0]),
            started("active-turn"),
            token.item.clone(),
            completed_user_message(thread_id, "active-turn", "first-item", "first recovered"),
            token.item.clone(),
            compacted(Vec::new()),
            token.item,
            completed_user_message(thread_id, "active-turn", "second-item", "second recovered"),
            completed("active-turn"),
        ],
    );
    let mut records = read_rollout(&active);
    let mut bytes = Vec::new();
    for (index, record) in records.iter_mut().enumerate() {
        let reuses = [4, 6, 8]
            .into_iter()
            .filter(|reuse| *reuse <= index)
            .count();
        record.ordinal = record.ordinal.map(|ordinal| ordinal - reuses as u64);
        serde_json::to_writer(&mut bytes, record).expect("serialize reused ordinal");
        bytes.push(b'\n');
    }
    fs::write(&active, bytes).expect("write repeated token_count ordinals");
    (thread_id, predecessor, active)
}

#[tokio::test]
async fn migration_recovers_selected_token_count_ordinals_and_planned_restart() {
    for canonical in [true, false] {
        let home = TempDir::new().expect("create Codex home");
        let (thread_id, predecessor, active) = write_token_count_ordinal_reuse_fixture(home.path());
        if !canonical {
            let mut bytes = Vec::new();
            for raw in fs::read_to_string(&active).expect("read active").lines() {
                let mut record: serde_json::Value = serde_json::from_str(raw).expect("decode JSON");
                if record["payload"]["type"] == "token_count" {
                    record["payload"]["rate_limits"]["primary"]["used_percent"] =
                        serde_json::from_str("12.50").expect("noncanonical numeric spelling");
                }
                serde_json::to_writer(&mut bytes, &record).expect("write noncanonical JSON");
                bytes.push(b'\n');
            }
            fs::write(&active, bytes).expect("write noncanonical source");
        }
        let originals = [fs::read(&predecessor).unwrap(), fs::read(&active).unwrap()];
        let store = indexed_store(home.path()).await;
        let plan = plan_legacy_lineage(home.path(), &active)
            .await
            .expect("plan recovery");
        assert_eq!(
            plan.sources.last().unwrap().canonical_paginated_suffix,
            canonical
        );
        let measured = measure_legacy_lineage(&plan)
            .await
            .expect("measure recovered lineage");
        let journal = migration_journal_path(home.path(), thread_id);
        let mut limiter = RolloutMigrationRateLimiter::new(/*max_mib_per_second*/ None)
            .expect("migration limiter");
        let error = store
            .migrate_legacy_lineage_until_phase_for_test(
                &active,
                &journal,
                plan,
                &mut limiter,
                LineageMigrationPhase::Planned,
            )
            .await
            .expect_err("leave an interrupted Planned migration journal");
        assert!(
            error
                .to_string()
                .contains("injected lineage migration stop")
        );
        drop(store);

        let restarted = indexed_store(home.path()).await;
        let report = restarted
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..apply_options()
            })
            .await
            .expect("recover Planned migration");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "{:?}",
            report.outcomes[0]
        );
        let selected = &report.outcomes[0].rollout_path;
        assert_ne!(selected, &active);
        assert!(!journal.exists());
        assert!(
            restarted
                .has_history_projection(thread_id)
                .await
                .expect("complete recovered projection")
        );
        for target in &measured.targets {
            let bytes = decoded_rollout_bytes(&target.final_path);
            assert_eq!(bytes.len() as u64, target.byte_count);
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), target.sha256);
            let records = read_rollout(&target.final_path);
            assert_eq!(records.first().unwrap().ordinal, Some(target.start_ordinal));
            assert_eq!(
                records.last().unwrap().ordinal,
                Some(target.end_ordinal_exclusive - 1)
            );
            assert!(
                records
                    .windows(2)
                    .all(|pair| pair[0].ordinal.unwrap() + 1 == pair[1].ordinal.unwrap())
            );
        }
        let original_items = read_rollout(&active)
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_) => None,
                item => Some(item),
            })
            .collect::<Vec<_>>();
        let recovered_items = read_rollout(selected)
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_) => None,
                item => Some(item),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            serde_json::to_value(recovered_items).expect("serialize recovered items"),
            serde_json::to_value(original_items).expect("serialize original items"),
            "recovery changes ordinals, not payloads"
        );
        // A turn summary contains only its first user item; query every projected item to
        // check that both same-turn completions survived the ordinal repair and compaction.
        let items = restarted
            .list_items(ListItemsParams {
                thread_id,
                turn_id: None,
                item_ids: None,
                include_archived: false,
                position: None,
                page_size: 10,
                sort_direction: SortDirection::Asc,
                sort_key: ItemSortKey::CreatedAtOrdinal,
                after_updated_at_ordinal: None,
                before_updated_at_ordinal: None,
            })
            .await
            .expect("read all recovered items");
        assert!(items.next_cursor.is_none());
        assert_eq!(
            items
                .items
                .iter()
                .map(|item| item.item_id.as_str())
                .collect::<Vec<_>>(),
            ["predecessor-item", "first-item", "second-item"]
        );
        let repeated = restarted
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..apply_options()
            })
            .await
            .expect("repeat migration");
        assert_eq!(
            repeated.outcomes[0].status,
            RolloutMigrationStatus::AlreadyPaginated
        );
        assert_eq!(
            [fs::read(&predecessor).unwrap(), fs::read(&active).unwrap()],
            originals
        );
    }
}

#[tokio::test]
async fn migration_rejects_unproven_or_inherited_token_count_ordinal_reuse() {
    for damage in ["non-token duplicate", "gap", "ancestor", "hidden prefix"] {
        let home = TempDir::new().expect("create Codex home");
        let (thread_id, predecessor, active) = write_token_count_ordinal_reuse_fixture(home.path());
        let mut paths = vec![predecessor, active.clone()];
        let mut records = read_rollout(&active);
        match damage {
            "non-token duplicate" => records[3].item = completed("unrelated-event"),
            "gap" => records[4].ordinal = records[3].ordinal.map(|ordinal| ordinal + 2),
            "hidden prefix" => {
                let RolloutItem::SessionMeta(metadata) = &mut records[0].item else {
                    unreachable!()
                };
                metadata.meta.subagent_history_start_ordinal = Some(1);
            }
            "ancestor" => {}
            _ => unreachable!(),
        }
        let mut bytes = Vec::new();
        for record in &records {
            serde_json::to_writer(&mut bytes, record).expect("serialize damage");
            bytes.push(b'\n');
        }
        fs::write(&active, bytes).expect("write damage");
        if damage == "ancestor" {
            let RolloutItem::SessionMeta(metadata) = &records[0].item else {
                unreachable!()
            };
            let segment = metadata.meta.segment_id.expect("active segment");
            let rotated = home
                .path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment.to_string())
                .join(active.file_name().unwrap());
            fs::create_dir_all(rotated.parent().unwrap()).expect("create rotated directory");
            fs::rename(&active, &rotated).expect("rotate corrupted source");
            write_paginated_segment(
                &active,
                home.path(),
                thread_id,
                SegmentId::new(),
                records.last().unwrap().ordinal.unwrap() + 1,
                vec![
                    segment_reference(rotated.clone(), thread_id, segment),
                    started("newest-turn"),
                    completed("newest-turn"),
                ],
            );
            paths.push(rotated);
        }
        let originals = paths
            .iter()
            .map(fs::read)
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        let store = indexed_store(home.path()).await;
        let report = store
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..apply_options()
            })
            .await
            .expect("report unsupported damage");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Failed,
            "{damage}: {:?}",
            report.outcomes[0]
        );
        assert!(
            report.outcomes[0]
                .message
                .as_deref()
                .is_some_and(|message| message.contains("non-contiguous ordinal")),
            "{damage}: {:?}",
            report.outcomes[0]
        );
        assert_eq!(
            store
                .state_db
                .as_ref()
                .unwrap()
                .get_thread(thread_id)
                .await
                .unwrap()
                .unwrap()
                .rollout_path,
            active
        );
        assert!(
            !store
                .has_history_projection(thread_id)
                .await
                .expect("no complete projection")
        );
        assert_eq!(
            paths
                .iter()
                .map(fs::read)
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap(),
            originals
        );
    }
}

#[tokio::test]
async fn automatic_migration_rewrites_paginated_reference_lineage() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let mut predecessor = None;
    let mut next_ordinal = 0;
    for index in 0..3 {
        let segment_id = SegmentId::new();
        let path = if index == 2 {
            home.path().join("sessions/2025/01/03").join(&filename)
        } else {
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment_id.to_string())
                .join(&filename)
        };
        let turn_id = format!("automatic-turn-{index}");
        let mut items = Vec::new();
        if let Some((predecessor_path, predecessor_segment_id)) = predecessor.take() {
            items.push(segment_reference(
                predecessor_path,
                thread_id,
                predecessor_segment_id,
            ));
        }
        items.extend([
            turn_started(turn_id.as_str()),
            completed_user_message(
                thread_id,
                turn_id.as_str(),
                format!("automatic-user-{index}").as_str(),
                format!("automatic-question-{index}").as_str(),
            ),
            turn_complete(turn_id.as_str()),
        ]);
        next_ordinal = write_paginated_segment(
            path.as_path(),
            home.path(),
            thread_id,
            segment_id,
            next_ordinal,
            items,
        );
        predecessor = Some((path.clone(), segment_id));
    }
    let store = indexed_store(home.path()).await;

    store.start_automatic_rollout_migration();
    tokio::task::yield_now().await;
    assert!(
        super::startup::processed_thread_ids(&store)
            .await
            .is_empty()
    );
    store
        .await_automatic_rollout_migration(thread_id)
        .await
        .expect("request automatic Paginated reference migration");
    let selected_path = store
        .state_db()
        .await
        .expect("state db")
        .get_thread(thread_id)
        .await
        .expect("read migrated metadata")
        .expect("migrated thread metadata")
        .rollout_path;
    assert!(
        !fs::read_to_string(&selected_path)
            .expect("read selected rollout")
            .contains("rollout_reference"),
        "automatic migration must replace RolloutReference with history_base"
    );

    let materialized = codex_rollout::materialize_rollout_lines(home.path(), &selected_path)
        .await
        .expect("materialize automatically migrated lineage");
    let materialized = serde_json::to_string(&materialized).expect("serialize lineage");
    for index in 0..3 {
        assert_eq!(
            materialized
                .matches(format!("automatic-question-{index}").as_str())
                .count(),
            1
        );
    }

    let restarted = indexed_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if super::startup::automatic_migration_idle(&restarted).await {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("restarted automatic migration becomes idle");
    assert!(
        super::startup::processed_thread_ids(&restarted)
            .await
            .is_empty(),
        "retained source rollouts must not be selected again after restart"
    );
}

#[tokio::test]
async fn automatic_migration_rewrites_reference_behind_native_history_base() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let oldest_rollout_id = ThreadId::new();
    let middle_rollout_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let history_root = home
        .path()
        .join(codex_rollout::SESSIONS_SUBDIR)
        .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        .join("2025/01/03");
    let oldest_path = history_root.join(format!(
        "rollout-2025-01-03T12-00-00-{thread_id}_{oldest_rollout_id}.jsonl"
    ));
    let oldest_end = write_paginated_segment(
        oldest_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        /*start_ordinal*/ 0,
        vec![user_message("hybrid oldest")],
    );
    let middle_path = history_root.join(format!(
        "rollout-2025-01-03T12-00-01-{thread_id}_{middle_rollout_id}.jsonl"
    ));
    let middle_end = write_paginated_segment(
        middle_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        oldest_end,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(oldest_rollout_id),
                rollout_path: oldest_path.clone(),
                thread_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[0]),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
            user_message("hybrid middle"),
        ],
    );
    let active_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-02-{thread_id}.jsonl"));
    write_paginated_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[2],
        middle_end,
        vec![user_message("hybrid active")],
    );
    set_history_base(
        active_path.as_path(),
        HistoryPosition {
            thread_id: middle_rollout_id,
            end_ordinal_exclusive: middle_end,
            end_byte_offset: fs::metadata(middle_path.as_path())
                .expect("middle metadata")
                .len(),
        },
    );
    let sources = [
        fs::read(oldest_path.as_path()).expect("read oldest source"),
        fs::read(middle_path.as_path()).expect("read middle source"),
        fs::read(active_path.as_path()).expect("read active source"),
    ];
    let store = indexed_store(home.path()).await;

    store.start_automatic_rollout_migration();
    store
        .await_automatic_rollout_migration(thread_id)
        .await
        .expect("migrate hybrid native/reference lineage");

    let selected_path = store
        .state_db()
        .await
        .expect("state db")
        .get_thread(thread_id)
        .await
        .expect("read migrated metadata")
        .expect("migrated thread metadata")
        .rollout_path;
    let materialized = codex_rollout::materialize_rollout_lines(home.path(), &selected_path)
        .await
        .expect("materialize migrated hybrid lineage");
    let materialized = serde_json::to_string(&materialized).expect("serialize hybrid lineage");
    for message in ["hybrid oldest", "hybrid middle", "hybrid active"] {
        assert_eq!(materialized.matches(message).count(), 1, "{message}");
    }
    assert!(!materialized.contains("rollout_reference"));
    assert_eq!(
        [
            fs::read(oldest_path).expect("reread oldest source"),
            fs::read(middle_path).expect("reread middle source"),
            fs::read(active_path).expect("reread active source"),
        ],
        sources,
        "automatic migration retains every source rollout"
    );

    let restarted = indexed_store(home.path()).await;
    restarted.start_automatic_rollout_migration();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !super::startup::automatic_migration_idle(&restarted).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("restarted hybrid migration becomes idle");
    assert!(
        super::startup::processed_thread_ids(&restarted)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn reference_backed_parent_migration_respects_fork_cutoff() {
    let home = Arc::new(TempDir::new().unwrap());
    let parent = ThreadId::new();
    let child = ThreadId::new();
    let oldest_rollout = ThreadId::new();
    let oldest_segment = SegmentId::new();
    let parent_segment = SegmentId::new();
    let directory = home.path().join("sessions/2025/01/03");
    let oldest = directory.join(format!(
        "rollout-2025-01-03T12-00-00-{parent}_{oldest_rollout}.jsonl"
    ));
    let parent_root = directory.join(format!("rollout-2025-01-03T12-00-01-{parent}.jsonl"));
    let child_root = directory.join(format!("rollout-2025-01-03T12-00-02-{child}.jsonl"));
    let oldest_end = write_paginated_segment(
        &oldest,
        home.path(),
        parent,
        oldest_segment,
        0,
        vec![user_message("older visible")],
    );
    let cutoff_ordinal = write_paginated_segment(
        &parent_root,
        home.path(),
        parent,
        parent_segment,
        oldest_end,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(oldest_rollout),
                rollout_path: oldest.clone(),
                thread_id: Some(parent),
                rollout_timestamp: None,
                segment_id: Some(oldest_segment),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
            user_message("parent visible"),
        ],
    );
    let cutoff = HistoryPosition {
        thread_id: parent,
        end_ordinal_exclusive: cutoff_ordinal,
        end_byte_offset: fs::metadata(&parent_root).unwrap().len(),
    };
    let after = RolloutLine {
        timestamp: TIMESTAMP.to_string(),
        ordinal: Some(cutoff_ordinal),
        item: RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            thread_id: parent,
            turn_id: "later-parent-turn".to_string(),
            content_token_count: None,
            item: TurnItem::UserMessage(UserMessageItem {
                id: "after-fork-private".to_string(),
                client_id: None,
                content: vec![UserInput::Text {
                    text: "after fork private".to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: None,
            completed_at_ms: 1,
        })),
    };
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&parent_root)
            .unwrap(),
        "{}",
        serde_json::to_string(&after).unwrap()
    )
    .unwrap();
    write_paginated_segment(
        &child_root,
        home.path(),
        child,
        SegmentId::new(),
        cutoff_ordinal,
        vec![user_message("child visible")],
    );
    set_history_base(&child_root, cutoff);
    for coordinate in ["ordinal", "byte"] {
        let mut invalid = cutoff;
        if coordinate == "ordinal" {
            invalid.end_ordinal_exclusive += 1;
        } else {
            invalid.end_byte_offset += 1;
        }
        set_history_base(&child_root, invalid);
        assert!(
            plan_legacy_lineage(home.path(), &child_root).await.is_err(),
            "invalid {coordinate} cutoff must fail closed"
        );
    }
    set_history_base(&child_root, cutoff);
    let plan = plan_legacy_lineage(home.path(), &child_root)
        .await
        .expect("plan reference-backed fork");
    let staged = stage_legacy_lineage(
        &plan,
        &home.path().join("rollout-migrations/fork-cutoff-stage"),
        &IoOwner::Scratch(Arc::clone(&home)),
    )
    .await
    .expect("stage fork without parent-only records");
    let parent_source = plan
        .sources
        .iter()
        .find(|source| source.path == parent_root)
        .expect("planned parent root");
    assert_eq!(parent_source.replay_end, Some(cutoff));
    let staged_text = staged
        .targets
        .iter()
        .map(|target| fs::read_to_string(&target.staged_path).unwrap())
        .collect::<String>();
    assert!(!staged_text.contains("after-fork-private"));
    assert!(staged_text.contains("parent visible"));
    assert!(staged_text.contains("child visible"));
}

#[tokio::test]
async fn metadata_only_fork_read_defers_inherited_reference_until_history_read() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let thread_id = ThreadId::new();
    let root_rollout_id = ThreadId::new();
    let oldest_rollout_id = ThreadId::new();
    let middle_rollout_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let history_root = home
        .path()
        .join(codex_rollout::SESSIONS_SUBDIR)
        .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        .join("2025/01/03");
    let oldest = history_root.join(format!(
        "rollout-2025-01-03T12-00-00-{parent_id}_{oldest_rollout_id}.jsonl"
    ));
    let oldest_end = write_paginated_segment(
        &oldest,
        home.path(),
        parent_id,
        segment_ids[0],
        0,
        vec![user_message("deferred oldest")],
    );
    let middle = history_root.join(format!(
        "rollout-2025-01-03T12-00-01-{parent_id}_{middle_rollout_id}.jsonl"
    ));
    let middle_end = write_paginated_segment(
        &middle,
        home.path(),
        parent_id,
        segment_ids[1],
        oldest_end,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(oldest_rollout_id),
                rollout_path: oldest.clone(),
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[0]),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
            user_message("deferred middle"),
        ],
    );
    let root = home.path().join("sessions/2025/01/03").join(format!(
        "rollout-2025-01-03T12-00-02-{thread_id}_{root_rollout_id}.jsonl"
    ));
    write_paginated_segment(
        &root,
        home.path(),
        thread_id,
        segment_ids[2],
        middle_end,
        vec![user_message("deferred root")],
    );
    set_history_base(
        &root,
        HistoryPosition {
            thread_id: middle_rollout_id,
            end_ordinal_exclusive: middle_end,
            end_byte_offset: fs::metadata(&middle).unwrap().len(),
        },
    );
    let contents = fs::read_to_string(&root).unwrap();
    let (head, rest) = contents.split_once('\n').unwrap();
    let mut head: serde_json::Value = serde_json::from_str(head).unwrap();
    head["payload"]["forked_from_id"] = serde_json::to_value(parent_id).unwrap();
    fs::write(
        &root,
        format!("{}\n{rest}", serde_json::to_string(&head).unwrap()),
    )
    .unwrap();
    let originals = [&oldest, &middle, &root].map(|path| fs::read(path).unwrap());
    let store = indexed_store(home.path()).await;
    crate::local::thread_history_materialization::materialize_to_sqlite(&store, thread_id, &root)
        .await
        .expect("seed physical root projection");
    // Model a positive EOF root checkpoint with an inherited reference; the checkpoint is not
    // evidence that the other owner's history has already been migrated.
    let updated = sqlx::query("UPDATE thread_history_projection_state SET thread_id = ?, next_rollout_byte_offset = ? WHERE thread_id = ?")
        .bind(root_rollout_id.to_string())
        .bind(i64::try_from(fs::metadata(&root).unwrap().len()).unwrap())
        .bind(thread_id.to_string())
        .execute(store.thread_history_db().await.unwrap())
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    let projection = thread_history::projection_state(&store, root_rollout_id)
        .await
        .unwrap()
        .unwrap();
    assert!(projection.lineage_complete);
    assert_eq!(
        projection.next_byte_offset,
        fs::metadata(&root).unwrap().len()
    );
    store.start_automatic_rollout_migration();
    let metadata = store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: false,
            include_history: false,
        })
        .await
        .expect("read root metadata without classifying ancestors");
    assert_eq!(metadata.forked_from_id, Some(parent_id));
    assert!(
        super::startup::processed_thread_ids(&store)
            .await
            .is_empty()
    );

    let observer = indexed_store(home.path()).await;
    observer.start_automatic_rollout_migration();
    assert!(
        super::try_read_paginated_fork_metadata(
            &observer,
            &ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            },
        )
        .await
        .is_some(),
        "independent store is eligible before the converter starts"
    );
    assert!(
        !super::can_prepare_native_fork_history(&observer, thread_id).await,
        "an inherited reference must not be classified as a native source scan"
    );
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    store
        .rollout_migration_coordinator
        .prepublication_barriers
        .lock()
        .await
        .insert(thread_id, barrier.clone());
    let migrating = store.clone();
    let history_read = tokio::spawn(async move {
        migrating
            .prepare_paginated_resume_history(thread_id)
            .await?;
        migrating
            .load_latest_model_context(LoadThreadHistoryParams {
                thread_id,
                include_archived: false,
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait())
        .await
        .expect("converter holds migration ownership before publication");
    for id in [thread_id, root_rollout_id] {
        assert!(
            !home
                .path()
                .join("rollout-migrations")
                .join(format!("{id}.pending"))
                .exists()
        );
    }
    assert!(
        super::try_read_paginated_fork_metadata(
            &observer,
            &ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            },
        )
        .await
        .is_none(),
        "an independent store must not bypass the pre-publication converter"
    );
    assert!(
        !super::can_prepare_native_fork_history(&observer, thread_id).await,
        "a pre-publication converter must exclude source-scan preparation"
    );
    barrier.wait().await;
    let context = history_read
        .await
        .unwrap()
        .expect("model context read migrates the inherited reference");
    assert_eq!(
        super::startup::processed_thread_ids(&store).await,
        [thread_id]
    );
    let context_json = serde_json::to_string(&context.items).unwrap();
    for message in ["deferred oldest", "deferred middle", "deferred root"] {
        assert_eq!(context_json.matches(message).count(), 1, "{message}");
    }
    let full = store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: false,
            include_history: true,
        })
        .await
        .expect("full history remains readable after conversion");
    assert!(full.history.is_some());
    store
        .resume_thread(crate::ResumeThreadParams {
            thread_id,
            rollout_path: None,
            history: Some(std::sync::Arc::new(context.items)),
            history_revision: context.revision,
            include_archived: false,
            metadata: crate::ThreadPersistenceMetadata {
                cwd: Some(home.path().to_path_buf()),
                model_provider: "test-provider".to_string(),
                memory_mode: codex_protocol::protocol::ThreadMemoryMode::Enabled,
                rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
            },
        })
        .await
        .expect("resume after inherited reference conversion");
    store
        .append_items(crate::AppendThreadItemsParams {
            thread_id,
            items: vec![
                turn_started("after-conversion"),
                completed_user_message(
                    thread_id,
                    "after-conversion",
                    "after-conversion-item",
                    "after conversion resume",
                ),
                turn_complete("after-conversion"),
            ],
        })
        .await
        .expect("append after resume");
    store.flush_thread(thread_id).await.unwrap();
    store.shutdown_thread(thread_id).await.unwrap();
    let selected = store
        .state_db()
        .await
        .unwrap()
        .get_thread(thread_id)
        .await
        .unwrap()
        .unwrap()
        .rollout_path;
    let materialized = codex_rollout::materialize_rollout_lines(home.path(), &selected)
        .await
        .unwrap();
    let materialized = serde_json::to_string(&materialized).unwrap();
    for message in [
        "deferred oldest",
        "deferred middle",
        "deferred root",
        "after conversion resume",
    ] {
        assert_eq!(materialized.matches(message).count(), 1, "{message}");
    }
    assert!(!materialized.contains("rollout_reference"));
    assert_eq!(
        [&oldest, &middle, &root].map(|path| fs::read(path).unwrap()),
        originals
    );
}

#[tokio::test]
async fn migration_rewrites_a_legacy_reference_after_a_native_history_base() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let rollout_ids = [ThreadId::new(), ThreadId::new()];
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let active_filename = format!("rollout-2025-01-03T12-00-02-{thread_id}.jsonl");
    let history_root = home
        .path()
        .join(codex_rollout::SESSIONS_SUBDIR)
        .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        .join("2025/01/03");
    let oldest_path = history_root.join(format!(
        "rollout-2025-01-03T12-00-00-{thread_id}_{}.jsonl",
        rollout_ids[0]
    ));
    let oldest_completion = |text, started_at_ms, completed_at_ms| {
        let mut item =
            completed_user_message(thread_id, "oldest-native-turn", "oldest-native-item", text);
        let RolloutItem::EventMsg {
            event: EventMsg::ItemCompleted(event),
            ..
        } = &mut item
        else {
            unreachable!()
        };
        event.started_at_ms = started_at_ms;
        event.completed_at_ms = completed_at_ms;
        item
    };
    let oldest_end = write_paginated_segment(
        oldest_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        /*start_ordinal*/ 0,
        vec![
            turn_started("oldest-native-turn"),
            oldest_completion("native original payload", Some(1_735_905_600_000), 0),
            oldest_completion("native completed payload", None, 1_735_905_601_000),
            oldest_completion(
                "native later payload",
                Some(1_735_905_602_000),
                1_735_905_603_000,
            ),
            oldest_completion("mixed native oldest", None, 0),
        ],
    );
    let oldest_position = HistoryPosition {
        thread_id: rollout_ids[0],
        end_ordinal_exclusive: oldest_end,
        end_byte_offset: fs::metadata(oldest_path.as_path())
            .expect("oldest metadata")
            .len(),
    };

    let middle_path = history_root.join(format!(
        "rollout-2025-01-03T12-00-01-{thread_id}_{}.jsonl",
        rollout_ids[1]
    ));
    let middle_end = write_paginated_segment(
        middle_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        oldest_end,
        vec![completed_user_message(
            thread_id,
            "middle-native-turn",
            "middle-native-item",
            "mixed native middle",
        )],
    );
    set_history_base(middle_path.as_path(), oldest_position);

    let active_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(active_filename);
    write_paginated_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[2],
        middle_end,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(rollout_ids[1]),
                rollout_path: middle_path.clone(),
                thread_id: Some(thread_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[1]),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
            completed_user_message(
                thread_id,
                "active-native-turn",
                "active-native-item",
                "mixed compatibility active",
            ),
        ],
    );
    let source_bytes = [
        fs::read(oldest_path.as_path()).expect("read oldest source"),
        fs::read(middle_path.as_path()).expect("read middle source"),
        fs::read(active_path.as_path()).expect("read active source"),
    ];
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("dry-run mixed migration");
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("mixed migration manifest");
    assert_eq!(manifest.sources.len(), 2);
    assert_eq!(manifest.targets.len(), 2);
    assert_eq!(manifest.targets[0].history_base, Some(oldest_position));
    for index in 1..manifest.targets.len() {
        assert_eq!(
            manifest.targets[index].history_base,
            Some(HistoryPosition {
                thread_id: manifest.targets[index - 1].rollout_id,
                end_ordinal_exclusive: manifest.targets[index - 1].end_ordinal_exclusive,
                end_byte_offset: manifest.targets[index - 1].byte_count,
            })
        );
    }

    let applied = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("apply mixed migration");
    assert_eq!(
        applied.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        applied.outcomes[0]
    );
    let selected_path = applied.outcomes[0].rollout_path.as_path();
    assert!(
        !fs::read_to_string(selected_path)
            .expect("read mixed selected target")
            .contains("rollout_reference")
    );
    let materialized = codex_rollout::materialize_rollout_lines(home.path(), selected_path)
        .await
        .expect("materialize mixed native lineage");
    let mut native = codex_app_server_protocol::ThreadHistoryBuilder::new();
    for line in &materialized {
        native.handle_paginated_rollout_item(&line.item);
    }
    let native_turns = native.finish();
    let native_oldest = native_turns
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| item.id() == "oldest-native-item")
        .expect("native replay retains the inherited timed item");
    assert_eq!(native_oldest.started_at_ms, Some(1_735_905_600_000));
    assert_eq!(native_oldest.completed_at_ms, Some(1_735_905_601_000));
    let json = serde_json::to_string(&materialized).expect("serialize mixed lineage");
    for message in [
        "mixed native oldest",
        "mixed native middle",
        "mixed compatibility active",
    ] {
        assert_eq!(json.matches(message).count(), 1, "{message}");
    }
    let turns = list_active_summary_turns(&store, thread_id).await;
    let oldest_item = turns
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| item.item_id == "oldest-native-item")
        .expect("retained native ancestor must remain visible in SQLite history");
    assert_eq!(oldest_item.started_at_ms, native_oldest.started_at_ms);
    assert_eq!(oldest_item.completed_at_ms, native_oldest.completed_at_ms);
    let oldest_item: serde_json::Value =
        serde_json::to_value(&oldest_item.payload).expect("serialize projected native ancestor");
    assert_eq!(oldest_item["content"][0]["text"], "mixed native oldest");
    assert_eq!(
        [
            fs::read(oldest_path).expect("reread oldest source"),
            fs::read(middle_path).expect("reread middle source"),
            fs::read(active_path).expect("reread active source"),
        ],
        source_bytes
    );
}

#[tokio::test]
async fn native_history_base_migration_translates_subagent_history_boundary() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    let predecessor_end = write_paginated_segment(
        predecessor.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        /*start_ordinal*/ 0,
        vec![completed_user_message(
            thread_id,
            "inherited-parent-turn",
            "inherited-parent-item",
            "inherited parent context",
        )],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_paginated_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        predecessor_end,
        vec![
            segment_reference(predecessor, thread_id, segment_ids[0]),
            completed_user_message(
                thread_id,
                "subagent-owned-turn",
                "subagent-owned-item",
                "subagent-owned context",
            ),
        ],
    );
    set_paginated_subagent_history_start(active.as_path(), predecessor_end + 2);
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("migrate bounded Paginated subagent");
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0]
    );
    let selected = report.outcomes[0].rollout_path.as_path();
    let metadata = codex_rollout::read_session_meta_line(selected)
        .await
        .expect("read migrated subagent metadata");
    assert_eq!(
        metadata.meta.subagent_history_start_ordinal,
        Some(predecessor_end + 1)
    );
    assert!(
        !fs::read_to_string(selected)
            .expect("read migrated subagent")
            .contains("rollout_reference")
    );
    let materialized = codex_rollout::materialize_rollout_lines(home.path(), selected)
        .await
        .expect("materialize migrated subagent");
    let json = serde_json::to_string(&materialized).expect("serialize subagent history");
    assert_eq!(json.matches("inherited parent context").count(), 1);
    assert!(json.contains("subagent-owned context"));
}

#[tokio::test]
async fn lineage_migration_stages_cross_thread_history_base_without_copying_parent() {
    let home = Arc::new(TempDir::new().expect("create Codex home"));
    let parent_id = ThreadId::new();
    write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent-only marker")],
    );
    let child_id = ThreadId::new();
    let child_path = write_rollout(
        home.path(),
        child_id,
        SessionSource::Cli,
        vec![user_message("child-only marker")],
    );
    let store = indexed_store(home.path()).await;
    let parent_report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![parent_id],
            ..apply_options()
        })
        .await
        .expect("migrate parent to Paginated");
    assert_eq!(parent_report.outcomes.len(), 1);
    assert_eq!(
        parent_report.outcomes[0].status,
        RolloutMigrationStatus::Migrated
    );
    let parent_path = parent_report.outcomes[0].rollout_path.clone();
    let parent_bytes = fs::read(parent_path.as_path()).expect("read Paginated parent");
    let history_base = store
        .projected_history_position(parent_id)
        .await
        .expect("read parent projection")
        .expect("parent history position");
    set_history_base(child_path.as_path(), history_base);
    let plan = plan_legacy_lineage(home.path(), child_path.as_path())
        .await
        .expect("plan fork lineage");
    store
        .validate_legacy_lineage_plan(&plan)
        .await
        .expect("validate history base");
    let staged = stage_legacy_lineage(
        &plan,
        home.path().join("rollout-migrations/fork-stage").as_path(),
        &IoOwner::Scratch(Arc::clone(&home)),
    )
    .await
    .expect("stage fork lineage");

    assert_eq!(plan.history_bases.len(), 1);
    assert_eq!(plan.history_bases[0].path, parent_path);
    assert_eq!(staged.targets.len(), 1);
    assert_eq!(staged.targets[0].thread_id, child_id);
    let child_text =
        fs::read_to_string(staged.targets[0].staged_path.as_path()).expect("read staged child");
    assert!(!child_text.contains("parent-only marker"));
    assert!(child_text.contains("child-only marker"));
    let child_head = codex_rollout::parse_rollout_line(
        child_text.lines().next().expect("child session metadata"),
    )
    .expect("parse child session metadata");
    let RolloutItem::SessionMeta(child_meta) = child_head.item else {
        panic!("child target must start with session metadata");
    };
    assert_eq!(child_meta.meta.history_base, Some(history_base));
    assert_eq!(
        staged.targets[0].start_ordinal,
        history_base.end_ordinal_exclusive
    );
    assert_eq!(
        fs::read(parent_path).expect("reread Paginated parent"),
        parent_bytes
    );
}

#[tokio::test]
async fn migration_preserves_paginated_history_base_desktop_view_without_copying_parent() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent marker")],
    );
    let child_id = ThreadId::new();
    let child_source = write_rollout(
        home.path(),
        child_id,
        SessionSource::Cli,
        vec![user_message("child marker")],
    );
    let store = indexed_store(home.path()).await;
    let parent_report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![parent_id],
            ..apply_options()
        })
        .await
        .expect("migrate parent");
    let parent_path = parent_report.outcomes[0].rollout_path.clone();
    let parent_bytes = fs::read(parent_path.as_path()).expect("read parent target");
    let history_base = store
        .projected_history_position(parent_id)
        .await
        .expect("read parent projection")
        .expect("parent history position");
    set_history_base(child_source.as_path(), history_base);
    let child_source_bytes = fs::read(child_source.as_path()).expect("read updated child source");

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("dry-run child");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(
        dry_run.outcomes[0].status,
        RolloutMigrationStatus::Eligible,
        "{:?}",
        dry_run.outcomes[0].message
    );
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("history-base dry-run manifest");
    assert_eq!(manifest.sources.len(), 1);
    assert_eq!(manifest.history_base_dependencies.len(), 1);
    assert!(manifest.reference_dependencies.is_empty());
    assert_eq!(manifest.history_base_dependencies[0].position, history_base);
    assert_eq!(manifest.history_base_dependencies[0].path, parent_path);
    assert_eq!(manifest.dependency_bytes, parent_bytes.len() as u64);
    assert_eq!(
        manifest.targets[0].start_ordinal,
        history_base.end_ordinal_exclusive
    );
    let applied = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("migrate child");
    assert_eq!(applied.outcomes.len(), 1);
    assert_eq!(
        applied.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        applied.outcomes[0].message
    );
    let child_target = applied.outcomes[0].rollout_path.as_path();
    let child_target_text = fs::read_to_string(child_target).expect("read child target");
    assert!(!child_target_text.contains("parent marker"));
    assert!(child_target_text.contains("child marker"));
    let child_head = codex_rollout::parse_rollout_line(
        child_target_text
            .lines()
            .next()
            .expect("child session metadata"),
    )
    .expect("parse child metadata");
    let RolloutItem::SessionMeta(child_meta) = child_head.item else {
        panic!("child target must start with session metadata");
    };
    assert_eq!(child_meta.meta.history_base, Some(history_base));
    let after = list_active_summary_turns(&store, child_id).await;
    assert_eq!(after.turns.len(), 1);
    assert_eq!(after.turns[0].items.len(), 1);
    let item = serde_json::to_value(&after.turns[0].items[0].payload)
        .expect("serialize post-migration Desktop item");
    assert_eq!(item["content"][0]["text"], "child marker");
    assert_eq!(
        fs::read(parent_path.as_path()).expect("reread parent target"),
        parent_bytes
    );
    assert_eq!(
        fs::read(child_source.as_path()).expect("reread child source"),
        child_source_bytes
    );
}

#[tokio::test]
async fn migration_rejects_history_base_with_an_invalid_paginated_cutoff() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent marker")],
    );
    let child_id = ThreadId::new();
    let child_path = write_rollout(
        home.path(),
        child_id,
        SessionSource::Cli,
        vec![user_message("child marker")],
    );
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![parent_id],
            ..apply_options()
        })
        .await
        .expect("migrate parent");
    let mut invalid = store
        .projected_history_position(parent_id)
        .await
        .expect("read parent projection")
        .expect("parent history position");
    invalid.end_byte_offset = invalid
        .end_byte_offset
        .checked_add(1)
        .expect("offset increment");
    set_history_base(child_path.as_path(), invalid);
    let child_bytes = fs::read(child_path.as_path()).expect("read child source");

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("report invalid history base");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("cutoff")),
        "{:?}",
        report.outcomes[0].message
    );
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread child source"),
        child_bytes
    );
    assert_no_migration_artifacts(home.path(), child_path.as_path(), child_id).await;
}

#[tokio::test]
async fn migration_rejects_history_base_source_change_after_targets_are_durable() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent marker")],
    );
    let child_id = ThreadId::new();
    let child_path = write_rollout(
        home.path(),
        child_id,
        SessionSource::Cli,
        vec![user_message("child marker")],
    );
    let store = indexed_store(home.path()).await;
    let parent_report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![parent_id],
            ..apply_options()
        })
        .await
        .expect("migrate parent");
    let parent_path = parent_report.outcomes[0].rollout_path.clone();
    let history_base = store
        .projected_history_position(parent_id)
        .await
        .expect("read parent projection")
        .expect("parent history position");
    set_history_base(child_path.as_path(), history_base);
    let child_bytes = fs::read(child_path.as_path()).expect("read child source");
    let plan = plan_legacy_lineage(home.path(), child_path.as_path())
        .await
        .expect("plan child lineage");
    let journal_path = migration_journal_path(home.path(), child_id);
    let mut limiter =
        RolloutMigrationRateLimiter::new(Some(1024)).expect("create migration limiter");
    let error = store
        .migrate_legacy_lineage_until_phase_for_test(
            child_path.as_path(),
            journal_path.as_path(),
            plan,
            &mut limiter,
            LineageMigrationPhase::TargetsDurable,
        )
        .await
        .expect_err("stop after staged targets are durable");
    assert!(
        error
            .to_string()
            .contains("injected lineage migration stop")
    );
    let mut parent = fs::OpenOptions::new()
        .append(true)
        .open(parent_path.as_path())
        .expect("open parent for append");
    let late_line = RolloutLine {
        timestamp: "2025-01-03T12:00:01Z".to_string(),
        ordinal: Some(history_base.end_ordinal_exclusive),
        item: completed_user_message(
            parent_id,
            "late-parent-turn",
            "late-parent-item",
            "late parent append",
        ),
    };
    writeln!(
        parent,
        "{}",
        serde_json::to_string(&late_line).expect("serialize late parent line")
    )
    .expect("append parent line");
    parent.sync_all().expect("sync parent append");

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("report changed parent");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("manifest does not match")),
        "{:?}",
        report.outcomes[0].message
    );
    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(child_id)
        .await
        .expect("read child metadata")
        .expect("child metadata");
    assert_eq!(selected.rollout_path, child_path);
    assert_eq!(selected.history_mode, ThreadHistoryMode::Legacy);
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread child source"),
        child_bytes
    );
    assert_no_migration_artifacts(home.path(), child_path.as_path(), child_id).await;
}

#[tokio::test]
async fn migration_applies_same_thread_segmented_legacy_lineage_atomically_and_idempotently() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable_root = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string());
    let oldest = immutable_root
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        oldest.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![user_message("oldest")],
    );
    let middle = immutable_root
        .join(segment_ids[1].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        middle.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(oldest.clone(), thread_id, segment_ids[0]),
            user_message("middle"),
        ],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[2],
        vec![
            segment_reference(middle.clone(), thread_id, segment_ids[1]),
            user_message("active"),
        ],
    );
    let source_bytes = [
        fs::read(oldest.as_path()).expect("read oldest source"),
        fs::read(middle.as_path()).expect("read middle source"),
        fs::read(active.as_path()).expect("read active source"),
    ];
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run segmented migration");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(
        dry_run.outcomes[0].status,
        RolloutMigrationStatus::Eligible,
        "{:?}",
        dry_run.outcomes[0].message
    );
    assert!(
        dry_run.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("authenticated 3 physical source"))
    );
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("dry-run lineage manifest");
    assert_eq!(manifest.version, 2);
    assert_eq!(manifest.selected_thread_id, thread_id);
    assert_eq!(manifest.sources.len(), 3);
    assert!(manifest.history_base_dependencies.is_empty());
    assert!(manifest.reference_dependencies.is_empty());
    assert_eq!(manifest.targets.len(), 3);
    assert_eq!(manifest.minimum_free_bytes, manifest.target_payload_bytes);
    assert!(manifest.target_payload_bytes > 0);
    assert!(manifest.sources_retained_after_apply);
    assert!(manifest.sources.iter().all(|source| {
        source.byte_count > 0 && source.record_count > 0 && source.sha256.len() == 64
    }));
    assert!(manifest.targets.iter().all(|target| {
        target.byte_count > 0
            && target.record_count > 0
            && target.sha256.len() == 64
            && !target.path.exists()
    }));
    assert_eq!(
        manifest
            .targets
            .iter()
            .filter(|target| target.selected)
            .count(),
        1
    );
    let report_json = serde_json::to_value(&dry_run).expect("serialize dry-run report");
    let manifest_json = &report_json["outcomes"][0]["manifest"];
    assert_eq!(manifest_json["version"], 2);
    assert_eq!(manifest_json["input_kind"], "segmented_lineage");
    assert_eq!(manifest_json["selected_thread_id"], thread_id.to_string());
    assert_eq!(manifest_json["sources"].as_array().map(Vec::len), Some(3));
    assert_eq!(manifest_json["targets"].as_array().map(Vec::len), Some(3));
    assert_eq!(
        manifest_json["minimum_free_bytes"],
        manifest_json["target_payload_bytes"]
    );
    assert_eq!(
        manifest_json["publication_phases"],
        json!([
            "planned",
            "targets_durable",
            "projection_durable",
            "selected",
            "verified",
            "complete"
        ])
    );
    assert_eq!(manifest_json["sources_retained_after_apply"], true);
    assert!(
        manifest_json["additional_free_space"]["sqlite_projection"]
            .as_str()
            .is_some_and(|value| value.contains("filesystem-dependent"))
    );
    let repeated_dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("repeat dry-run segmented migration");
    assert_eq!(repeated_dry_run, dry_run);
    assert_no_migration_artifacts(home.path(), active.as_path(), thread_id).await;
    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("apply segmented migration");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let selected_path = report.outcomes[0].rollout_path.clone();
    assert_ne!(selected_path, active);
    assert!(selected_path.exists());
    assert_eq!(
        [
            fs::read(oldest.as_path()).expect("reread oldest source"),
            fs::read(middle.as_path()).expect("reread middle source"),
            fs::read(active.as_path()).expect("reread active source"),
        ],
        source_bytes
    );
    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(thread_id)
        .await
        .expect("read selected thread")
        .expect("selected thread");
    assert_eq!(selected.rollout_path, selected_path);
    assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
    let materialized =
        codex_rollout::materialize_rollout_lines(home.path(), selected.rollout_path.as_path())
            .await
            .expect("materialize migrated lineage");
    let materialized_json = serde_json::to_string(&materialized).expect("serialize materialized");
    for marker in ["oldest", "middle", "active"] {
        assert!(materialized_json.contains(marker));
    }
    let ordinals = materialized
        .iter()
        .filter_map(|line| line.ordinal)
        .collect::<Vec<_>>();
    assert_eq!(
        ordinals.iter().copied().collect::<HashSet<_>>().len(),
        ordinals.len()
    );
    assert!(!migration_journal_path(home.path(), thread_id).exists());

    let repeated = store
        .migrate_rollouts(apply_options())
        .await
        .expect("repeat segmented migration");
    assert_eq!(repeated.outcomes.len(), 1);
    assert_eq!(
        repeated.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
    assert_eq!(repeated.outcomes[0].rollout_path, selected_path);
}

#[tokio::test]
async fn dry_run_manifest_matches_single_rollout_apply_without_artifacts() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("question"),
            agent_message("answer"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
            agent_message("replacement answer"),
        ],
    );
    let source_bytes = fs::read(path.as_path()).expect("read Legacy source");
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run one-file migration");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(dry_run.outcomes[0].status, RolloutMigrationStatus::Eligible);
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("one-file dry-run manifest");
    assert_eq!(
        serde_json::to_value(manifest).expect("serialize one-file manifest")["input_kind"],
        "single_rollout"
    );
    assert_eq!(manifest.sources.len(), 1);
    assert_eq!(manifest.targets.len(), 1);
    assert_eq!(manifest.sources[0].path, path);
    assert_eq!(manifest.targets[0].path, path);
    assert!(!manifest.sources_retained_after_apply);
    assert_eq!(
        fs::read(path.as_path()).expect("reread Legacy source after dry-run"),
        source_bytes
    );
    assert_no_migration_artifacts(home.path(), path.as_path(), thread_id).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("apply one-file migration");
    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(apply.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_eq!(apply.outcomes[0].rollout_path, path);
    let (applied_bytes, applied_sha256) = hash_file(path.as_path())
        .await
        .expect("hash applied rollout");
    assert_eq!(manifest.targets[0].byte_count, applied_bytes);
    assert_eq!(manifest.targets[0].sha256, applied_sha256);
    assert_eq!(
        manifest.targets[0].record_count,
        u64::try_from(read_rollout(path.as_path()).len()).expect("record count fits u64")
    );
    assert_eq!(manifest.targets[0].start_ordinal, 0);
    assert_eq!(
        manifest.targets[0].end_ordinal_exclusive,
        manifest.targets[0].record_count
    );
}

#[tokio::test]
async fn dry_run_manifest_matches_compressed_single_rollout_apply() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = compress_rollout(
        write_rollout(
            home.path(),
            thread_id,
            SessionSource::Cli,
            vec![user_message("question"), agent_message("answer")],
        )
        .as_path(),
    );
    let source_bytes = fs::read(path.as_path()).expect("read compressed Legacy source");
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run compressed one-file migration");
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("compressed one-file manifest");
    assert!(manifest.targets[0].compressed_on_publication);
    assert_eq!(manifest.targets[0].path, path);
    assert_eq!(
        fs::read(path.as_path()).expect("reread compressed source after dry-run"),
        source_bytes
    );
    assert_no_migration_artifacts(home.path(), path.as_path(), thread_id).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("apply compressed one-file migration");
    assert_eq!(apply.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_manifest_target_matches_published_rollout(&manifest.targets[0], path.as_path());
}

#[tokio::test]
async fn dry_run_manifest_matches_compressed_bounded_subagent_apply() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = compress_rollout(
        write_rollout(
            home.path(),
            thread_id,
            SessionSource::SubAgent(SubAgentSource::Other("test".to_string())),
            bounded_subagent_items(home.path()),
        )
        .as_path(),
    );
    let source_bytes = fs::read(path.as_path()).expect("read compressed subagent source");
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run compressed bounded subagent");
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("compressed bounded subagent manifest");
    assert_eq!(
        manifest
            .additional_free_space
            .dry_run_decompression_temporary,
        "one decompressed source copy for bounded-context reverse scan"
    );
    assert_eq!(
        fs::read(path.as_path()).expect("reread compressed subagent after dry-run"),
        source_bytes
    );
    assert_no_migration_artifacts(home.path(), path.as_path(), thread_id).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("apply compressed bounded subagent migration");
    assert_eq!(apply.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_manifest_target_matches_published_rollout(&manifest.targets[0], path.as_path());
}

#[tokio::test]
async fn migration_preserves_a_turn_split_across_same_thread_segments() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        immutable.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![
            started("split-turn"),
            user_message("question before rotation"),
        ],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(immutable, thread_id, segment_ids[0]),
            agent_message("answer after rotation"),
            completed("split-turn"),
        ],
    );
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate split turn");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        report.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize migrated split turn");
    let started_ids = materialized
        .iter()
        .filter_map(|line| match &line.item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } => Some(event.turn_id.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let completed_ids = materialized
        .iter()
        .filter_map(|line| match &line.item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(event),
                ..
            } => Some(event.turn_id.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let item_turn_ids = materialized
        .iter()
        .filter_map(|line| match &line.item {
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => Some(event.turn_id.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(started_ids, vec!["split-turn"]);
    assert_eq!(completed_ids, vec!["split-turn"]);
    assert_eq!(item_turn_ids, vec!["split-turn", "split-turn"]);
}

struct ContextDependentLegacyFixture {
    home: Arc<TempDir>,
    thread_id: ThreadId,
    source_paths: Vec<PathBuf>,
    source_bytes: Vec<Vec<u8>>,
    selected_path: PathBuf,
    initial_items: Vec<(String, String, Vec<u8>)>,
    initial_turn_ids: HashSet<String>,
    total_item_count: usize,
}

async fn context_dependent_legacy_fixture() -> ContextDependentLegacyFixture {
    context_dependent_legacy_fixture_with_counts(
        [397, 160, 1, 1],
        /*expected_bounded_item_id*/ "item-161",
        /*expected_complete_item_id*/ "item-558",
    )
    .await
}

#[tokio::test]
async fn desktop_compatible_staging_can_reuse_a_validated_plan() {
    let fixture = context_dependent_legacy_fixture().await;
    let mut plan = plan_legacy_lineage(fixture.home.path(), &fixture.selected_path)
        .await
        .expect("plan fixture");
    let first = super::lineage_compatibility::stage_compatible_lineage(
        fixture.home.path(),
        &mut plan,
        &fixture.home.path().join("first"),
        &IoOwner::Scratch(Arc::clone(&fixture.home)),
    )
    .await
    .expect("first compatible staging");
    assert!(!plan.synthetic_item_id_remap.is_empty());
    let remap = plan.synthetic_item_id_remap.clone();
    let second = super::lineage_compatibility::stage_compatible_lineage(
        fixture.home.path(),
        &mut plan,
        &fixture.home.path().join("second"),
        &IoOwner::Scratch(Arc::clone(&fixture.home)),
    )
    .await
    .expect("repeat compatible staging");
    assert_eq!(plan.synthetic_item_id_remap, remap);
    for (first, second) in first.targets.iter().zip(&second.targets) {
        assert_eq!(
            fs::read(&first.staged_path).expect("first target"),
            fs::read(&second.staged_path).expect("second target")
        );
        assert_eq!(
            (&first.sha256, first.byte_count, first.record_count),
            (&second.sha256, second.byte_count, second.record_count)
        );
    }
}

#[tokio::test]
async fn durable_v4_journal_retains_older_collision_id_allocation() {
    for phase in [
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
    ] {
        let fixture =
            context_dependent_legacy_fixture_with_counts([7, 3, 1, 1], "item-4", "item-11").await;
        let store = indexed_store(fixture.home.path()).await;
        let mut old_plan = plan_legacy_lineage(fixture.home.path(), &fixture.selected_path)
            .await
            .expect("plan old allocation");
        let initial_stage = Arc::new(tempfile::tempdir().expect("initial staging"));
        super::lineage_compatibility::stage_compatible_lineage(
            fixture.home.path(),
            &mut old_plan,
            initial_stage.path(),
            &IoOwner::Scratch(Arc::clone(&initial_stage)),
        )
        .await
        .expect("derive valid remap");
        // The previous HashMap iteration could allocate these two unused IDs in either order.
        let first = old_plan.synthetic_item_id_remap["item-1"].clone();
        let second = old_plan.synthetic_item_id_remap["item-2"].clone();
        old_plan
            .synthetic_item_id_remap
            .insert("item-1".to_string(), second);
        old_plan
            .synthetic_item_id_remap
            .insert("item-2".to_string(), first);
        let journal_path = migration_journal_path(fixture.home.path(), fixture.thread_id);
        let locks = store
            .acquire_migration_locks_for_test(fixture.thread_id)
            .await
            .expect("reserve old transaction staging");
        let staged = stage_legacy_lineage(
            &old_plan,
            &journal_path.with_extension("staging"),
            &IoOwner::Migration(Arc::clone(&locks)),
        )
        .await
        .expect("stage old allocation");
        let expected = staged
            .targets
            .iter()
            .map(|target| {
                (
                    target.final_path.clone(),
                    target.byte_count,
                    target.sha256.clone(),
                )
            })
            .collect::<Vec<_>>();
        let mut journal = LineageMigrationJournal::from_plan(&old_plan);
        journal
            .record_staged_targets(&staged)
            .expect("record durable old staging");
        assert_eq!(
            serde_json::to_value(&journal).expect("journal JSON")["version"],
            4
        );
        write_lineage_migration_journal(&journal_path, &journal, &locks)
            .await
            .expect("write old v4 journal");
        drop(locks);
        let mut limiter = RolloutMigrationRateLimiter::new(/*max_mib_per_second*/ None)
            .expect("migration limiter");
        if phase == LineageMigrationPhase::ProjectionDurable {
            let current_plan = plan_legacy_lineage(fixture.home.path(), &fixture.selected_path)
                .await
                .expect("current plan");
            let error = store
                .migrate_legacy_lineage_until_phase_for_test(
                    &fixture.selected_path,
                    &journal_path,
                    current_plan,
                    &mut limiter,
                    phase,
                )
                .await
                .expect_err("stop after old projection is durable");
            assert!(
                error
                    .to_string()
                    .contains("injected lineage migration stop")
            );
            let first = &staged.targets[0];
            fs::create_dir_all(first.final_path.parent().expect("target parent"))
                .expect("create target parent");
            fs::rename(&first.staged_path, &first.final_path)
                .expect("simulate publication before journal update");
        }
        let locks = store
            .acquire_migration_locks_for_test(fixture.thread_id)
            .await
            .expect("reserve selected writer for recovery");
        store
            .recover_legacy_lineage(fixture.thread_id, &journal_path, &mut limiter, &locks)
            .await
            .expect("recover old allocation");
        drop(locks);
        for (path, bytes, sha256) in expected {
            assert_eq!(
                hash_file(&path).await.expect("published old target"),
                (bytes, sha256)
            );
        }
        assert_context_dependent_migration_projection(&store, &fixture).await;
    }
}

async fn context_dependent_legacy_fixture_with_counts(
    item_counts: [usize; 4],
    expected_bounded_item_id: &str,
    expected_complete_item_id: &str,
) -> ContextDependentLegacyFixture {
    context_dependent_legacy_fixture_with_shape(
        item_counts,
        expected_bounded_item_id,
        expected_complete_item_id,
        /*split_reported_turn*/ false,
    )
    .await
}

async fn context_dependent_legacy_fixture_with_shape(
    item_counts: [usize; 4],
    expected_bounded_item_id: &str,
    expected_complete_item_id: &str,
    split_reported_turn: bool,
) -> ContextDependentLegacyFixture {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [
        SegmentId::new(),
        SegmentId::new(),
        SegmentId::new(),
        SegmentId::new(),
    ];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let mut predecessor = None;
    let mut source_paths = Vec::new();
    let turn_ids = [
        "older-turn",
        "bounded-prefix-turn",
        CONTEXT_DEPENDENT_TURN_ID,
        "active-turn",
    ];
    for (index, segment_id) in segment_ids.into_iter().enumerate() {
        let path = if index + 1 == segment_ids.len() {
            home.path().join("sessions/2025/01/03").join(&filename)
        } else {
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment_id.to_string())
                .join(&filename)
        };
        let mut items = Vec::new();
        if let Some((predecessor_path, predecessor_segment_id)) = predecessor.take() {
            items.push(segment_reference(
                predecessor_path,
                thread_id,
                predecessor_segment_id,
            ));
        }
        let turn_id = turn_ids[index];
        if !split_reported_turn || index != 2 {
            items.push(started(turn_id));
        }
        for item_index in 0..item_counts[index] {
            items.push(user_message(
                format!("question-{index}-{item_index}").as_str(),
            ));
        }
        items.push(completed(turn_id));
        if split_reported_turn && index == 1 {
            items.push(started(CONTEXT_DEPENDENT_TURN_ID));
        }
        write_legacy_segment(path.as_path(), home.path(), thread_id, segment_id, items);
        predecessor = Some((path.clone(), segment_id));
        source_paths.push(path);
    }
    let source_bytes = source_paths
        .iter()
        .map(|path| fs::read(path).expect("read Legacy source"))
        .collect::<Vec<_>>();
    let selected_path = source_paths.last().expect("selected path").clone();
    let initial_bounded = codex_rollout::materialize_bounded_rollout_lines(
        home.path(),
        selected_path.as_path(),
        codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
    )
    .await
    .expect("materialize initial Legacy Desktop history");
    let initial_turns = build_turns_from_rollout_items(
        initial_bounded
            .lines
            .iter()
            .map(|line| line.item.clone())
            .collect::<Vec<_>>()
            .as_slice(),
    );
    let initial_reported_turn = initial_turns
        .iter()
        .find(|turn| turn.id == CONTEXT_DEPENDENT_TURN_ID)
        .expect("initial Desktop history contains reported turn");
    assert_eq!(
        initial_reported_turn
            .items
            .iter()
            .map(codex_app_server_protocol::ThreadItem::id)
            .collect::<Vec<_>>(),
        vec![expected_bounded_item_id]
    );
    let complete_legacy =
        codex_rollout::materialize_rollout_lines(home.path(), selected_path.as_path())
            .await
            .expect("materialize complete Legacy history");
    let complete_legacy_turns = build_turns_from_rollout_items(
        complete_legacy
            .iter()
            .map(|line| line.item.clone())
            .collect::<Vec<_>>()
            .as_slice(),
    );
    let complete_reported_turn = complete_legacy_turns
        .iter()
        .find(|turn| turn.id == CONTEXT_DEPENDENT_TURN_ID)
        .expect("complete Legacy history contains reported turn");
    assert_eq!(
        complete_reported_turn
            .items
            .iter()
            .map(codex_app_server_protocol::ThreadItem::id)
            .collect::<Vec<_>>(),
        vec![expected_complete_item_id]
    );
    let initial_items = initial_turns
        .iter()
        .flat_map(|turn| {
            turn.items.iter().map(|item| {
                (
                    turn.id.clone(),
                    item.id().to_string(),
                    serde_json::to_vec(&item.payload).expect("serialize initial Legacy payload"),
                )
            })
        })
        .collect::<Vec<_>>();
    let initial_turn_ids = initial_turns
        .iter()
        .map(|turn| turn.id.clone())
        .collect::<HashSet<_>>();

    ContextDependentLegacyFixture {
        home: Arc::new(home),
        thread_id,
        source_paths,
        source_bytes,
        selected_path,
        initial_items,
        initial_turn_ids,
        total_item_count: item_counts.into_iter().sum(),
    }
}

async fn assert_context_dependent_migration_projection(
    store: &LocalThreadStore,
    fixture: &ContextDependentLegacyFixture,
) {
    let mut cursor = None;
    let mut all_migrated_items = Vec::new();
    loop {
        let page = store
            .list_items(ListItemsParams {
                thread_id: fixture.thread_id,
                turn_id: None,
                item_ids: None,
                include_archived: false,
                position: cursor.map(ListItemsPosition::Cursor),
                page_size: 100,
                sort_direction: SortDirection::Asc,
                sort_key: ItemSortKey::CreatedAtOrdinal,
                after_updated_at_ordinal: None,
                before_updated_at_ordinal: None,
            })
            .await
            .expect("list every migrated Paginated item");
        for item in &page.items {
            assert_eq!(
                (item.started_at_ms, item.completed_at_ms),
                (None, None),
                "Legacy fixture item {} must retain unknown lifecycle times",
                item.item_id
            );
        }
        all_migrated_items.extend(
            page.items
                .into_iter()
                .map(|item| {
                    (
                        item.turn_id,
                        item.item_id,
                        serde_json::to_vec(&item.payload).expect("serialize migrated item"),
                    )
                }),
        );
        let Some(next_cursor) = page.next_cursor else {
            break;
        };
        cursor = Some(next_cursor);
    }
    let migrated_items = all_migrated_items
        .iter()
        .filter(|(turn_id, _, _)| fixture.initial_turn_ids.contains(turn_id))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(migrated_items, fixture.initial_items);
    assert_eq!(all_migrated_items.len(), fixture.total_item_count);
    assert_eq!(
        all_migrated_items
            .iter()
            .map(|(_, item_id, _)| item_id)
            .collect::<HashSet<_>>()
            .len(),
        all_migrated_items.len(),
        "the newly pageable older item must not reuse an initially visible item ID"
    );
}

fn assert_legacy_sources_unchanged(fixture: &ContextDependentLegacyFixture) {
    assert_eq!(
        fixture
            .source_paths
            .iter()
            .map(|path| fs::read(path).expect("reread Legacy source"))
            .collect::<Vec<_>>(),
        fixture.source_bytes
    );
}

#[tokio::test]
async fn segmented_migration_preserves_initial_legacy_item_ids_in_paginated_history() {
    let fixture = context_dependent_legacy_fixture().await;
    let store = indexed_store(fixture.home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run segmented migration with bounded Legacy IDs");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(dry_run.outcomes[0].status, RolloutMigrationStatus::Eligible);

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate segmented history with bounded Legacy IDs");
    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(apply.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_legacy_sources_unchanged(&fixture);
    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(fixture.thread_id)
        .await
        .expect("read selected thread")
        .expect("selected thread");
    assert_ne!(selected.rollout_path, fixture.selected_path);
    assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
    let migrated_meta = codex_rollout::read_session_meta_line(selected.rollout_path.as_path())
        .await
        .expect("read migrated selected SessionMeta");
    assert!(migrated_meta.meta.history_base.is_some());
    assert_context_dependent_migration_projection(&store, &fixture).await;
}

#[tokio::test]
async fn segmented_migration_recovers_records_concatenated_after_truncated_prefixes() {
    let mut fixture = context_dependent_legacy_fixture().await;
    for (source_index, question) in [(1, "question-1-0"), (2, "question-2-0")] {
        let path = &fixture.source_paths[source_index];
        let original = fs::read_to_string(path).expect("read Legacy source to corrupt");
        let record = original
            .lines()
            .find(|line| line.contains(question))
            .expect("find complete ordinary record");
        let invalid_prefix = format!(
            r#"{{"timestamp":"{TIMESTAMP}","type":"response_item","payload":{{"type":"reasoning","encrypted_content":"truncated-{source_index}"#
        );
        let concatenated = format!("{invalid_prefix}{record}");
        assert!(serde_json::from_str::<serde_json::Value>(&concatenated).is_err());
        let corrupted = original.replacen(record, &concatenated, 1);
        fs::write(path, corrupted).expect("write concatenated Legacy record");
    }
    fixture.source_bytes = fixture
        .source_paths
        .iter()
        .map(|path| fs::read(path).expect("capture corrupted Legacy source"))
        .collect();
    let store = indexed_store(fixture.home.path()).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate recoverable segmented history");

    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(
        apply.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        apply.outcomes[0].message
    );
    assert_context_dependent_migration_projection(&store, &fixture).await;
    assert_legacy_sources_unchanged(&fixture);
}

#[tokio::test]
async fn segmented_migration_recovers_frodo_697_source_lineage() {
    const SOURCE_COUNT: usize = 697;
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let mut predecessor = None;
    let mut source_paths = Vec::with_capacity(SOURCE_COUNT);
    for index in 0..SOURCE_COUNT {
        let segment_id = SegmentId::new();
        let path = if index + 1 == SOURCE_COUNT {
            home.path().join("sessions/2025/01/03").join(&filename)
        } else {
            home.path()
                .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                .join(thread_id.to_string())
                .join(segment_id.to_string())
                .join(&filename)
        };
        let mut items = Vec::new();
        if let Some((predecessor_path, predecessor_segment_id)) = predecessor.take() {
            items.push(segment_reference(
                predecessor_path,
                thread_id,
                predecessor_segment_id,
            ));
        }
        let turn_id = format!("turn-{index}");
        items.extend([
            started(turn_id.as_str()),
            user_message(format!("question-{index}").as_str()),
            completed(turn_id.as_str()),
        ]);
        write_legacy_segment(path.as_path(), home.path(), thread_id, segment_id, items);
        predecessor = Some((path.clone(), segment_id));
        source_paths.push(path);
    }
    for (source_index, discarded_prefix_bytes) in [(27, 104), (29, 419)] {
        let path = &source_paths[source_index];
        let original = fs::read_to_string(path).expect("read source to corrupt");
        let record = original
            .lines()
            .find(|line| line.contains(format!("question-{source_index}").as_str()))
            .expect("find complete record after prefix");
        let prefix_start = r#"{"timestamp":"broken","type":"response_item","payload":{"type":"reasoning","encrypted_content":""#;
        let prefix = format!(
            "{prefix_start}{}",
            "x".repeat(discarded_prefix_bytes - prefix_start.len())
        );
        assert_eq!(prefix.len(), discarded_prefix_bytes);
        let concatenated = format!("{prefix}{record}");
        assert!(serde_json::from_str::<serde_json::Value>(&concatenated).is_err());
        fs::write(path, original.replacen(record, &concatenated, 1))
            .expect("write recoverable source damage");
    }
    let source_bytes = source_paths
        .iter()
        .map(|path| fs::read(path).expect("capture source bytes"))
        .collect::<Vec<_>>();
    let store = indexed_store(home.path()).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate 697-source recoverable lineage");

    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(
        apply.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        apply.outcomes[0].message
    );
    let mut cursor = None;
    let mut item_count = 0;
    loop {
        let page = store
            .list_items(ListItemsParams {
                thread_id,
                turn_id: None,
                item_ids: None,
                include_archived: false,
                position: cursor.map(ListItemsPosition::Cursor),
                page_size: 100,
                sort_direction: SortDirection::Asc,
                sort_key: ItemSortKey::CreatedAtOrdinal,
                after_updated_at_ordinal: None,
                before_updated_at_ordinal: None,
            })
            .await
            .expect("list migrated 697-source lineage");
        item_count += page.items.len();
        let Some(next_cursor) = page.next_cursor else {
            break;
        };
        cursor = Some(next_cursor);
    }
    assert_eq!(item_count, SOURCE_COUNT);
    assert_eq!(
        source_paths
            .iter()
            .map(|path| fs::read(path).expect("reread source bytes"))
            .collect::<Vec<_>>(),
        source_bytes
    );
}

#[tokio::test]
async fn segmented_migration_preserves_low_suffix_legacy_item_ids() {
    let fixture = context_dependent_legacy_fixture_with_counts(
        [416, 3, 1, 417],
        /*expected_bounded_item_id*/ "item-4",
        /*expected_complete_item_id*/ "item-420",
    )
    .await;
    let store = indexed_store(fixture.home.path()).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate low-suffix Legacy history");
    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(
        apply.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        apply.outcomes[0].message
    );
    assert_context_dependent_migration_projection(&store, &fixture).await;
    assert_legacy_sources_unchanged(&fixture);
}

#[tokio::test]
async fn segmented_migration_preserves_low_suffix_for_turn_split_across_segments() {
    let fixture = context_dependent_legacy_fixture_with_shape(
        [416, 3, 1, 1],
        /*expected_bounded_item_id*/ "item-4",
        /*expected_complete_item_id*/ "item-420",
        /*split_reported_turn*/ true,
    )
    .await;
    let store = indexed_store(fixture.home.path()).await;

    let apply = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate split low-suffix Legacy history");
    assert_eq!(apply.outcomes.len(), 1);
    assert_eq!(apply.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert_context_dependent_migration_projection(&store, &fixture).await;
    assert_legacy_sources_unchanged(&fixture);
}

#[tokio::test]
async fn automatic_migration_reads_context_dependent_legacy_ids_after_paginated_conversion() {
    let fixture = context_dependent_legacy_fixture().await;
    let store = indexed_store(fixture.home.path()).await;
    store.start_automatic_rollout_migration();

    ThreadStore::read_thread(
        &store,
        ReadThreadParams {
            thread_id: fixture.thread_id,
            include_archived: false,
            include_history: true,
        },
    )
    .await
    .expect("automatic migration must convert context-dependent Legacy IDs");

    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(fixture.thread_id)
        .await
        .expect("read automatically migrated thread")
        .expect("automatically migrated thread");
    assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
    assert_ne!(selected.rollout_path, fixture.selected_path);
    let migrated_meta = codex_rollout::read_session_meta_line(selected.rollout_path.as_path())
        .await
        .expect("read automatically migrated SessionMeta");
    assert!(migrated_meta.meta.history_base.is_some());
    assert_context_dependent_migration_projection(&store, &fixture).await;
    assert_legacy_sources_unchanged(&fixture);
}

#[tokio::test]
async fn automatic_migration_streams_large_reference_lineage_with_malformed_tail() {
    const PREVIOUS_TOTAL_SOURCE_BYTE_LIMIT: u64 = 128 * 1024 * 1024;
    const PADDING_LINE_BYTES: usize = 1024 * 1024;

    let fixture = context_dependent_legacy_fixture().await;
    let source_bytes = fixture
        .source_paths
        .iter()
        .map(|path| fs::metadata(path).expect("read source metadata").len())
        .sum::<u64>();
    let padding_bytes = PREVIOUS_TOTAL_SOURCE_BYTE_LIMIT
        .saturating_add(1)
        .saturating_sub(source_bytes);
    let mut oldest = fs::OpenOptions::new()
        .append(true)
        .open(&fixture.source_paths[0])
        .expect("open oldest Legacy source");
    let mut padding_line = vec![b' '; PADDING_LINE_BYTES];
    *padding_line.last_mut().expect("padding line") = b'\n';
    let mut written = 0_u64;
    while written < padding_bytes {
        let remaining = usize::try_from(padding_bytes.saturating_sub(written))
            .unwrap_or(usize::MAX)
            .min(PADDING_LINE_BYTES);
        if remaining == 1 {
            oldest.write_all(b"\n").expect("write final padding byte");
        } else {
            oldest
                .write_all(&padding_line[..remaining - 1])
                .expect("write Legacy source padding");
            oldest
                .write_all(b"\n")
                .expect("terminate Legacy source padding");
        }
        written = written.saturating_add(remaining as u64);
    }
    drop(oldest);

    let mut selected = fs::OpenOptions::new()
        .append(true)
        .open(&fixture.selected_path)
        .expect("open selected Legacy source");
    serde_json::to_writer(
        &mut selected,
        &RolloutLine {
            timestamp: "2026-08-06T13:54:48.638Z".to_string(),
            ordinal: None,
            item: started("truncated-turn"),
        },
    )
    .expect("append started turn before malformed tail");
    selected
        .write_all(b"\n")
        .expect("terminate started turn before malformed tail");
    writeln!(
        selected,
        r#"{{"timestamp":"2026-08-06T13:54:48.639Z","type":"response_item","payload":{{"type":"message","content":"interrupted"#
    )
    .expect("append malformed final Legacy record");
    drop(selected);

    let total_source_bytes = fixture
        .source_paths
        .iter()
        .map(|path| fs::metadata(path).expect("reread source metadata").len())
        .sum::<u64>();
    assert!(total_source_bytes > PREVIOUS_TOTAL_SOURCE_BYTE_LIMIT);
    let source_hashes = futures::future::try_join_all(
        fixture
            .source_paths
            .iter()
            .map(|path| hash_file(path.as_path())),
    )
    .await
    .expect("hash large Legacy sources");

    let store = indexed_store(fixture.home.path()).await;
    store.start_automatic_rollout_migration();
    ThreadStore::read_thread(
        &store,
        ReadThreadParams {
            thread_id: fixture.thread_id,
            include_archived: false,
            include_history: true,
        },
    )
    .await
    .expect("automatic migration must stream the oversized Legacy lineage");

    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(fixture.thread_id)
        .await
        .expect("read migrated thread")
        .expect("migrated thread");
    assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
    assert_ne!(selected.rollout_path, fixture.selected_path);
    assert_context_dependent_migration_projection(&store, &fixture).await;
    let hashes_after = futures::future::try_join_all(
        fixture
            .source_paths
            .iter()
            .map(|path| hash_file(path.as_path())),
    )
    .await
    .expect("rehash large Legacy sources");
    assert_eq!(hashes_after, source_hashes);
}

#[tokio::test]
async fn lineage_migration_publishes_complete_root_before_selection() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let thread_id = ThreadId::new();
    let segments = [SegmentId::new(), SegmentId::new(), SegmentId::new()];
    let parent = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(segments[0].to_string())
        .join(format!("rollout-2025-01-03T12-00-00-{parent_id}.jsonl"));
    write_legacy_segment(
        &parent,
        home.path(),
        parent_id,
        segments[0],
        vec![
            turn_started("parent"),
            user_message("parent message"),
            turn_complete("parent"),
        ],
    );
    let mut reference = segment_reference(parent, parent_id, segments[0]);
    let RolloutItem::RolloutReference(reference_item) = &mut reference else {
        panic!("reference fixture");
    };
    reference_item.nth_user_message = Some(usize::MAX);
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let middle = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segments[1].to_string())
        .join(&filename);
    write_legacy_segment(
        &middle,
        home.path(),
        thread_id,
        segments[1],
        vec![
            reference,
            turn_started("split"),
            user_message("split message"),
            RolloutItem::EventMsg(EventMsg::AgentReasoning(
                codex_protocol::protocol::AgentReasoningEvent {
                    text: "first reasoning".into(),
                },
            )),
        ],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        &active,
        home.path(),
        thread_id,
        segments[2],
        vec![
            segment_reference(middle, thread_id, segments[1]),
            RolloutItem::EventMsg(EventMsg::AgentReasoning(
                codex_protocol::protocol::AgentReasoningEvent {
                    text: "second reasoning".into(),
                },
            )),
            turn_complete("split"),
        ],
    );
    let store = indexed_store(home.path()).await;
    let plan = plan_legacy_lineage(home.path(), &active)
        .await
        .expect("plan lineage");
    let eligible_plan = plan.clone();
    let journal_path = migration_journal_path(home.path(), thread_id);
    let mut limiter = RolloutMigrationRateLimiter::new(None).expect("migration limiter");
    let stopped = store
        .migrate_legacy_lineage_until_phase_for_test(
            &active,
            &journal_path,
            plan,
            &mut limiter,
            LineageMigrationPhase::ProjectionDurable,
        )
        .await
        .expect_err("stop before selecting the target");
    assert!(
        stopped
            .to_string()
            .contains("injected lineage migration stop"),
        "{stopped}"
    );
    let journal = read_lineage_migration_journal(&journal_path)
        .await
        .expect("read journal");
    assert_eq!(journal.phase, LineageMigrationPhase::ProjectionDurable);
    let root = journal.targets.last().expect("selected target").rollout_id;
    assert_eq!(
        super::lineage_projection::complete_staged_root(&eligible_plan, &journal)
            .await
            .expect("complete staged root"),
        Some(root)
    );
    for (cutoff, filters) in [(Some(1), None), (None, Some(vec!["filtered".to_string()]))] {
        let mut restricted = eligible_plan.clone();
        let Some(LegacyLineagePredecessor::RolloutReference(reference)) =
            &mut restricted.sources[1].predecessor
        else {
            panic!("parent reference");
        };
        reference.nth_user_message = cutoff;
        reference.compacted_replacement_history_filter_texts = filters;
        assert_eq!(
            super::lineage_projection::complete_staged_root(&restricted, &journal)
                .await
                .expect("inspect restricted lineage"),
            None
        );
    }
    let selected_staging = journal
        .targets
        .last()
        .expect("selected target")
        .staged_path
        .as_ref()
        .expect("selected staging path");
    let original = fs::read(selected_staging).expect("read staged metadata");
    set_paginated_subagent_history_start(selected_staging, /*boundary*/ 1);
    assert_eq!(
        super::lineage_projection::complete_staged_root(&eligible_plan, &journal)
            .await
            .expect("inspect subagent lineage"),
        None
    );
    fs::write(selected_staging, original).expect("restore authenticated staged bytes");
    assert!(
        thread_history::projection_state(&store, root)
            .await
            .expect("projection")
            .expect("root checkpoint")
            .lineage_complete
    );
    let before = complete_projection_rows(&store, root).await;
    drop(store);
    let restarted = indexed_store(home.path()).await;
    restarted
        .migrate_rollouts(apply_options())
        .await
        .expect("recover publication");
    assert!(
        restarted
            .rebuild_history_projection(thread_id)
            .await
            .expect("reference rebuild")
    );
    assert_eq!(complete_projection_rows(&restarted, root).await, before);
}

pub(super) async fn complete_projection_rows(
    store: &LocalThreadStore,
    rollout_id: ThreadId,
) -> Vec<Vec<String>> {
    let pool = store
        .thread_history_db()
        .await
        .expect("projection database");
    let mut tables = Vec::new();
    for query in [
        "SELECT json_array(turn_id, rollout_ordinal, status, error_json, started_at, completed_at, duration_ms, first_user_item_id, final_agent_item_id, rollout_byte_offset, rollout_end_ordinal, rollout_end_byte_offset) FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal",
        "SELECT json_array(turn_id, item_id, rollout_ordinal, created_at_ms, item_json, item_type, updated_at_ordinal) FROM thread_items WHERE thread_id = ? ORDER BY rollout_ordinal",
        "SELECT json_array(next_rollout_byte_offset, next_rollout_ordinal) FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        tables.push(
            sqlx::query_scalar::<_, String>(query)
                .bind(rollout_id.to_string())
                .fetch_all(pool)
                .await
                .expect("read complete projection rows"),
        );
    }
    tables
}

#[tokio::test]
async fn migration_recovers_same_thread_lineage_from_every_durable_phase() {
    for phase in [
        LineageMigrationPhase::Planned,
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
        LineageMigrationPhase::Selected,
        LineageMigrationPhase::Verified,
        LineageMigrationPhase::Complete,
    ] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let segment_ids = [SegmentId::new(), SegmentId::new()];
        let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
        let immutable = home
            .path()
            .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            .join(thread_id.to_string())
            .join(segment_ids[0].to_string())
            .join(filename.as_str());
        write_legacy_segment(
            immutable.as_path(),
            home.path(),
            thread_id,
            segment_ids[0],
            vec![user_message("immutable marker")],
        );
        let active = home.path().join("sessions/2025/01/03").join(filename);
        write_legacy_segment(
            active.as_path(),
            home.path(),
            thread_id,
            segment_ids[1],
            vec![
                segment_reference(immutable.clone(), thread_id, segment_ids[0]),
                user_message("active marker"),
            ],
        );
        let source_bytes = [
            fs::read(immutable.as_path()).expect("read immutable source"),
            fs::read(active.as_path()).expect("read active source"),
        ];
        let store = indexed_store(home.path()).await;
        let plan = plan_legacy_lineage(home.path(), active.as_path())
            .await
            .expect("plan lineage");
        let journal_path = migration_journal_path(home.path(), thread_id);
        let mut limiter =
            RolloutMigrationRateLimiter::new(Some(1024)).expect("create migration limiter");
        let error = store
            .migrate_legacy_lineage_until_phase_for_test(
                active.as_path(),
                journal_path.as_path(),
                plan,
                &mut limiter,
                phase,
            )
            .await
            .expect_err("injected phase stop");
        assert!(
            error
                .to_string()
                .contains("injected lineage migration stop")
        );
        assert!(journal_path.exists());
        drop(store);

        let restarted = indexed_store(home.path()).await;
        if phase == LineageMigrationPhase::Selected {
            let writer_guard = restarted
                .writer_lock_coordinator
                .acquire(thread_id)
                .expect("hold selected lineage writer lock");
            let journal = fs::read(&journal_path).expect("read pending lineage journal");
            let busy = restarted
                .migrate_rollouts(apply_options())
                .await
                .expect("skip busy lineage recovery");
            assert_eq!(busy.outcomes.len(), 1);
            assert_eq!(busy.outcomes[0].status, RolloutMigrationStatus::SkippedBusy);
            assert_eq!(
                fs::read(&journal_path).expect("reread pending lineage journal"),
                journal
            );
            assert_eq!(
                [
                    fs::read(&immutable).expect("reread immutable source"),
                    fs::read(&active).expect("reread active source"),
                ],
                source_bytes
            );
            drop(writer_guard);
        }
        let independent_id = ThreadId::new();
        write_rollout(
            home.path(),
            independent_id,
            SessionSource::Cli,
            vec![user_message("independent")],
        );
        restarted.start_automatic_rollout_migration();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        restarted
            .rollout_migration_coordinator
            .journal_barriers
            .lock()
            .await
            .insert(independent_id, barrier.clone());
        let other_store = restarted.clone();
        let independent = tokio::spawn(async move {
            other_store
                .await_automatic_rollout_migration(independent_id)
                .await
        });
        let independent_journal = migration_journal_path(home.path(), independent_id);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while restarted
                .rollout_migration_coordinator
                .journal_barriers
                .lock()
                .await
                .contains_key(&independent_id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("independent migration journal");
        let other_journal_bytes = fs::read(&independent_journal).expect("independent journal");
        let recovery_store = restarted.clone();
        let recovery = tokio::spawn(async move {
            recovery_store
                .await_automatic_rollout_migration(thread_id)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !super::startup::processed_thread_ids(&restarted)
                .await
                .contains(&thread_id)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recovery queued");
        assert!(
            !recovery.is_finished(),
            "recovery requires exclusive admission"
        );
        assert_eq!(
            fs::read(&independent_journal).expect("retained other journal"),
            other_journal_bytes
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), barrier.wait())
            .await
            .expect("release independent migration");
        for request in [independent, recovery] {
            tokio::time::timeout(std::time::Duration::from_secs(5), request)
                .await
                .expect("migration completes")
                .expect("join")
                .expect("migration");
        }
        assert!(!journal_path.exists());
        assert!(!independent_journal.exists());
        assert!(
            restarted
                .has_history_projection(independent_id)
                .await
                .expect("independent projection")
        );
        let selected = restarted
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read thread")
            .expect("thread metadata");
        assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
        let materialized =
            codex_rollout::materialize_rollout_lines(home.path(), selected.rollout_path.as_path())
                .await
                .expect("materialize recovered lineage");
        let json = serde_json::to_string(&materialized).expect("serialize history");
        assert!(json.contains("immutable marker"));
        assert!(json.contains("active marker"));
        assert_eq!(
            [
                fs::read(immutable.as_path()).expect("reread immutable source"),
                fs::read(active.as_path()).expect("reread active source"),
            ],
            source_bytes
        );
    }
}

#[tokio::test]
async fn native_history_base_migration_recovers_from_every_durable_phase() {
    for phase in [
        LineageMigrationPhase::Planned,
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
        LineageMigrationPhase::Selected,
        LineageMigrationPhase::Verified,
        LineageMigrationPhase::Complete,
    ] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let segment_ids = [SegmentId::new(), SegmentId::new()];
        let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
        let immutable = home
            .path()
            .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            .join(thread_id.to_string())
            .join(segment_ids[0].to_string())
            .join(filename.as_str());
        let predecessor_end = write_paginated_segment(
            immutable.as_path(),
            home.path(),
            thread_id,
            segment_ids[0],
            /*start_ordinal*/ 0,
            vec![user_message("native recovery predecessor")],
        );
        let active = home.path().join("sessions/2025/01/03").join(filename);
        write_paginated_segment(
            active.as_path(),
            home.path(),
            thread_id,
            segment_ids[1],
            predecessor_end,
            vec![
                segment_reference(immutable.clone(), thread_id, segment_ids[0]),
                user_message("native recovery active"),
            ],
        );
        let source_bytes = [
            fs::read(immutable.as_path()).expect("read immutable source"),
            fs::read(active.as_path()).expect("read active source"),
        ];
        let store = indexed_store(home.path()).await;
        let plan = plan_legacy_lineage(home.path(), active.as_path())
            .await
            .expect("plan native migration");
        let journal_path = migration_journal_path(home.path(), thread_id);
        let mut limiter =
            RolloutMigrationRateLimiter::new(Some(1024)).expect("create migration limiter");
        let error = store
            .migrate_legacy_lineage_until_phase_for_test(
                active.as_path(),
                journal_path.as_path(),
                plan,
                &mut limiter,
                phase,
            )
            .await
            .expect_err("injected native migration phase stop");
        assert!(
            error
                .to_string()
                .contains("injected lineage migration stop")
        );
        assert!(journal_path.exists());
        drop(store);

        let restarted = indexed_store(home.path()).await;
        let recovered = restarted
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..apply_options()
            })
            .await
            .expect("recover native migration");
        assert_eq!(recovered.outcomes.len(), 1, "phase {phase:?}");
        assert_eq!(
            recovered.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "phase {phase:?}: {:?}",
            recovered.outcomes[0].message
        );
        assert!(!journal_path.exists());
        let selected_path = recovered.outcomes[0].rollout_path.as_path();
        let selected_text = fs::read_to_string(selected_path).expect("read recovered target");
        assert!(!selected_text.contains("rollout_reference"));
        let selected_meta = codex_rollout::read_session_meta_line(selected_path)
            .await
            .expect("read recovered metadata");
        let history_base = selected_meta
            .meta
            .history_base
            .expect("recovered history base");
        let predecessor =
            codex_rollout::find_rollout_path_by_rollout_id(home.path(), history_base.thread_id)
                .await
                .expect("resolve recovered predecessor")
                .expect("recovered predecessor exists");
        assert!(
            !fs::read_to_string(predecessor)
                .expect("read recovered predecessor")
                .contains("rollout_reference")
        );
        let materialized = codex_rollout::materialize_rollout_lines(home.path(), selected_path)
            .await
            .expect("materialize recovered native lineage");
        let json = serde_json::to_string(&materialized).expect("serialize recovered history");
        assert_eq!(json.matches("native recovery predecessor").count(), 1);
        assert_eq!(json.matches("native recovery active").count(), 1);
        assert_eq!(
            [
                fs::read(immutable.as_path()).expect("reread immutable source"),
                fs::read(active.as_path()).expect("reread active source"),
            ],
            source_bytes
        );
    }
}

#[tokio::test]
async fn migration_restarts_previous_target_identity_before_selection() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        immutable.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![user_message("previous target immutable marker")],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(immutable, thread_id, segment_ids[0]),
            user_message("previous target active marker"),
        ],
    );
    let store = indexed_store(home.path()).await;
    let plan = plan_legacy_lineage(home.path(), active.as_path())
        .await
        .expect("plan lineage");
    let journal_path = migration_journal_path(home.path(), thread_id);
    let mut limiter =
        RolloutMigrationRateLimiter::new(Some(1024)).expect("create migration limiter");
    let error = store
        .migrate_legacy_lineage_until_phase_for_test(
            active.as_path(),
            journal_path.as_path(),
            plan,
            &mut limiter,
            LineageMigrationPhase::ProjectionDurable,
        )
        .await
        .expect_err("stop before selection");
    assert!(
        error
            .to_string()
            .contains("injected lineage migration stop")
    );
    let journal = read_lineage_migration_journal(journal_path.as_path())
        .await
        .expect("read current journal");
    let first = journal.targets.first().expect("first target");
    fs::create_dir_all(first.path.parent().expect("target parent"))
        .expect("create partial publication parent");
    fs::copy(
        first.staged_path.as_ref().expect("staged target"),
        first.path.as_path(),
    )
    .expect("simulate partial publication");
    let mut journal_json = serde_json::from_slice::<serde_json::Value>(
        fs::read(journal_path.as_path())
            .expect("read journal bytes")
            .as_slice(),
    )
    .expect("parse journal JSON");
    journal_json["version"] = json!(2);
    fs::write(
        journal_path.as_path(),
        serde_json::to_vec(&journal_json).expect("serialize previous journal"),
    )
    .expect("write previous journal");
    drop(store);

    let restarted = indexed_store(home.path()).await;
    let recovered = restarted
        .migrate_rollouts(apply_options())
        .await
        .expect("restart previous target identity");
    assert_eq!(recovered.outcomes.len(), 1);
    assert_eq!(
        recovered.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        recovered.outcomes[0].message
    );
    assert!(!journal_path.exists());
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        recovered.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize recovered migration");
    let text = serde_json::to_string(&materialized).expect("serialize recovered history");
    assert!(text.contains("previous target immutable marker"));
    assert!(text.contains("previous target active marker"));
}

const LINEAGE_CRASH_HOME_ENV: &str = "FRODEX_LINEAGE_CRASH_HOME";
const LINEAGE_CRASH_THREAD_ENV: &str = "FRODEX_LINEAGE_CRASH_THREAD";
const LINEAGE_CRASH_SOURCE_ENV: &str = "FRODEX_LINEAGE_CRASH_SOURCE";
const LINEAGE_CRASH_PHASE_ENV: &str = "FRODEX_LINEAGE_CRASH_PHASE";
const LINEAGE_CRASH_EXIT_CODE: i32 = 86;

fn lineage_phase_name(phase: LineageMigrationPhase) -> &'static str {
    match phase {
        LineageMigrationPhase::Planned => "planned",
        LineageMigrationPhase::TargetsDurable => "targets_durable",
        LineageMigrationPhase::ProjectionDurable => "projection_durable",
        LineageMigrationPhase::Selected => "selected",
        LineageMigrationPhase::Verified => "verified",
        LineageMigrationPhase::Complete => "complete",
    }
}

fn parse_lineage_phase(value: &str) -> LineageMigrationPhase {
    match value {
        "planned" => LineageMigrationPhase::Planned,
        "targets_durable" => LineageMigrationPhase::TargetsDurable,
        "projection_durable" => LineageMigrationPhase::ProjectionDurable,
        "selected" => LineageMigrationPhase::Selected,
        "verified" => LineageMigrationPhase::Verified,
        "complete" => LineageMigrationPhase::Complete,
        _ => panic!("unknown lineage crash phase: {value}"),
    }
}

#[tokio::test]
#[ignore = "subprocess helper for migration_process_death_recovers_every_durable_phase"]
async fn migration_lineage_process_crash_child() {
    let Some(home) = std::env::var_os(LINEAGE_CRASH_HOME_ENV).map(PathBuf::from) else {
        return;
    };
    let thread_id = ThreadId::from_string(
        std::env::var(LINEAGE_CRASH_THREAD_ENV)
            .expect("lineage crash thread id")
            .as_str(),
    )
    .expect("parse lineage crash thread id");
    let source_path = PathBuf::from(
        std::env::var_os(LINEAGE_CRASH_SOURCE_ENV).expect("lineage crash source path"),
    );
    let phase = parse_lineage_phase(
        std::env::var(LINEAGE_CRASH_PHASE_ENV)
            .expect("lineage crash phase")
            .as_str(),
    );
    let store = indexed_store(home.as_path()).await;
    let plan = plan_legacy_lineage(home.as_path(), source_path.as_path())
        .await
        .expect("plan subprocess lineage migration");
    assert_eq!(plan.selected_thread_id, thread_id);
    let journal_path = migration_journal_path(home.as_path(), thread_id);
    let mut limiter =
        RolloutMigrationRateLimiter::new(Some(1024)).expect("create subprocess migration limiter");
    let error = store
        .migrate_legacy_lineage_until_phase_for_test(
            source_path.as_path(),
            journal_path.as_path(),
            plan,
            &mut limiter,
            phase,
        )
        .await
        .expect_err("stop subprocess after durable phase");
    assert!(
        error
            .to_string()
            .contains("injected lineage migration stop")
    );
    assert!(journal_path.exists());

    // `process::exit` runs no Rust destructors. The parent therefore recovers state left by a
    // process that died after the journal phase became durable, rather than a dropped test store.
    std::process::exit(LINEAGE_CRASH_EXIT_CODE);
}

#[tokio::test]
async fn migration_process_death_recovers_every_durable_phase() {
    assert_migration_process_death_recovers_every_durable_phase(ThreadHistoryMode::Legacy).await;
}

#[tokio::test]
async fn native_history_base_migration_process_death_recovers_every_durable_phase() {
    assert_migration_process_death_recovers_every_durable_phase(ThreadHistoryMode::Paginated).await;
}

async fn assert_migration_process_death_recovers_every_durable_phase(
    history_mode: ThreadHistoryMode,
) {
    for phase in [
        LineageMigrationPhase::Planned,
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
        LineageMigrationPhase::Selected,
        LineageMigrationPhase::Verified,
        LineageMigrationPhase::Complete,
    ] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let segment_ids = [SegmentId::new(), SegmentId::new()];
        let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
        let immutable = home
            .path()
            .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            .join(thread_id.to_string())
            .join(segment_ids[0].to_string())
            .join(filename.as_str());
        let predecessor_end = if history_mode == ThreadHistoryMode::Paginated {
            write_paginated_segment(
                immutable.as_path(),
                home.path(),
                thread_id,
                segment_ids[0],
                /*start_ordinal*/ 0,
                vec![user_message("process crash immutable marker")],
            )
        } else {
            write_legacy_segment(
                immutable.as_path(),
                home.path(),
                thread_id,
                segment_ids[0],
                vec![user_message("process crash immutable marker")],
            );
            0
        };
        let active = home.path().join("sessions/2025/01/03").join(filename);
        let active_items = vec![
            segment_reference(immutable.clone(), thread_id, segment_ids[0]),
            user_message("process crash active marker"),
        ];
        if history_mode == ThreadHistoryMode::Paginated {
            write_paginated_segment(
                active.as_path(),
                home.path(),
                thread_id,
                segment_ids[1],
                predecessor_end,
                active_items,
            );
        } else {
            write_legacy_segment(
                active.as_path(),
                home.path(),
                thread_id,
                segment_ids[1],
                active_items,
            );
        }
        let source_bytes = [
            fs::read(immutable.as_path()).expect("read immutable source"),
            fs::read(active.as_path()).expect("read active source"),
        ];
        drop(indexed_store(home.path()).await);

        let output = std::process::Command::new(
            std::env::current_exe().expect("current thread-store test executable"),
        )
        .arg("--exact")
        .arg("local::rollout_migration::tests::migration_lineage_process_crash_child")
        .arg("--ignored")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(LINEAGE_CRASH_HOME_ENV, home.path())
        .env(LINEAGE_CRASH_THREAD_ENV, thread_id.to_string())
        .env(LINEAGE_CRASH_SOURCE_ENV, active.as_path())
        .env(LINEAGE_CRASH_PHASE_ENV, lineage_phase_name(phase))
        .output()
        .expect("run lineage crash subprocess");
        assert_eq!(
            output.status.code(),
            Some(LINEAGE_CRASH_EXIT_CODE),
            "phase {phase:?}; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let restarted = indexed_store(home.path()).await;
        let recovered = restarted
            .migrate_rollouts(apply_options())
            .await
            .expect("recover after process death");
        assert_eq!(recovered.outcomes.len(), 1, "phase {phase:?}");
        assert_eq!(
            recovered.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "phase {phase:?}: {:?}",
            recovered.outcomes[0].message
        );
        let selected = restarted
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read recovered thread")
            .expect("recovered thread metadata");
        let materialized =
            codex_rollout::materialize_rollout_lines(home.path(), selected.rollout_path.as_path())
                .await
                .expect("materialize process-recovered lineage");
        let json = serde_json::to_string(&materialized).expect("serialize recovered lineage");
        assert!(json.contains("process crash immutable marker"));
        assert!(json.contains("process crash active marker"));
        if history_mode == ThreadHistoryMode::Paginated {
            let selected_text = fs::read_to_string(selected.rollout_path.as_path())
                .expect("read recovered selected rollout");
            assert!(!selected_text.contains("rollout_reference"));
            assert!(
                codex_rollout::read_session_meta_line(selected.rollout_path.as_path())
                    .await
                    .expect("read recovered selected metadata")
                    .meta
                    .history_base
                    .is_some()
            );
        }
        assert_eq!(
            [
                fs::read(immutable.as_path()).expect("reread immutable source"),
                fs::read(active.as_path()).expect("reread active source"),
            ],
            source_bytes
        );
    }
}

#[tokio::test]
async fn migration_preserves_archived_compressed_segmented_lineage_and_sources() {
    assert_migration_preserves_archived_compressed_lineage(
        ThreadHistoryMode::Legacy,
        /*stale_indexed_plain_path*/ false,
    )
    .await;
}

#[tokio::test]
async fn native_history_base_migration_preserves_archived_compressed_lineage_and_sources() {
    assert_migration_preserves_archived_compressed_lineage(
        ThreadHistoryMode::Paginated,
        /*stale_indexed_plain_path*/ false,
    )
    .await;
}

#[tokio::test]
async fn migration_preserves_archived_compressed_lineage_with_stale_indexed_plain_path() {
    assert_migration_preserves_archived_compressed_lineage(
        ThreadHistoryMode::Legacy,
        /*stale_indexed_plain_path*/ true,
    )
    .await;
}

async fn assert_migration_preserves_archived_compressed_lineage(
    history_mode: ThreadHistoryMode,
    stale_indexed_plain_path: bool,
) {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable_plain = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    let predecessor_end = if history_mode == ThreadHistoryMode::Paginated {
        write_paginated_segment(
            immutable_plain.as_path(),
            home.path(),
            thread_id,
            segment_ids[0],
            /*start_ordinal*/ 0,
            vec![user_message("compressed predecessor")],
        )
    } else {
        write_legacy_segment(
            immutable_plain.as_path(),
            home.path(),
            thread_id,
            segment_ids[0],
            vec![user_message("compressed predecessor")],
        );
        0
    };
    let active_plain = home.path().join("sessions/2025/01/03").join(filename);
    let active_items = vec![
        segment_reference(immutable_plain.clone(), thread_id, segment_ids[0]),
        user_message("archived active"),
    ];
    if history_mode == ThreadHistoryMode::Paginated {
        write_paginated_segment(
            active_plain.as_path(),
            home.path(),
            thread_id,
            segment_ids[1],
            predecessor_end,
            active_items,
        );
    } else {
        write_legacy_segment(
            active_plain.as_path(),
            home.path(),
            thread_id,
            segment_ids[1],
            active_items,
        );
    }
    let immutable = compress_rollout(immutable_plain.as_path());
    let archived_plain = move_to_archived(home.path(), active_plain);
    let archived = compress_rollout(archived_plain.as_path());
    let source_bytes = [
        fs::read(immutable.as_path()).expect("read compressed predecessor"),
        fs::read(archived.as_path()).expect("read compressed active"),
    ];
    let store = indexed_store(home.path()).await;
    let stale_index = if stale_indexed_plain_path {
        let state_db = store.state_db.as_ref().expect("indexed archive");
        let mut expected = state_db
            .get_thread(thread_id)
            .await
            .expect("read selected archive metadata")
            .expect("indexed archive row");
        assert_eq!(expected.rollout_path, archived);
        let archived_at = expected.archived_at.expect("archived row");
        assert_eq!(codex_rollout::plain_rollout_path(&archived), archived_plain);
        assert!(!archived_plain.exists());
        assert!(
            state_db
                .replace_rollout_path_if_current(thread_id, &archived, &archived_plain)
                .await
                .expect("set the missing plain sibling as the indexed path")
        );
        expected.rollout_path = archived_plain;
        assert_eq!(
            state_db
                .get_thread(thread_id)
                .await
                .expect("read the stale archive row"),
            Some(expected),
        );
        Some((state_db, archived_at))
    } else {
        None
    };

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate archived compressed lineage");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0],
    );
    let selected_path = report.outcomes[0].rollout_path.clone();
    assert!(selected_path.starts_with(home.path().join(codex_rollout::ARCHIVED_SESSIONS_SUBDIR)));
    assert_eq!(
        selected_path.extension().and_then(|value| value.to_str()),
        Some("zst")
    );
    if let Some((state_db, archived_at)) = stale_index {
        let selected = state_db
            .get_thread(thread_id)
            .await
            .expect("read migrated archive metadata")
            .expect("migrated archive row");
        assert_ne!(selected_path, archived);
        assert_eq!(selected.rollout_path, selected_path);
        assert_eq!(selected.archived_at, Some(archived_at));
    }
    assert_eq!(
        [
            fs::read(immutable.as_path()).expect("reread compressed predecessor"),
            fs::read(archived.as_path()).expect("reread compressed active"),
        ],
        source_bytes
    );
    if history_mode == ThreadHistoryMode::Paginated {
        let selected_meta = codex_rollout::read_session_meta_line(selected_path.as_path())
            .await
            .expect("read archived native metadata");
        assert!(selected_meta.meta.history_base.is_some());
        let selected_items = RolloutRecorder::load_rollout_items(selected_path.as_path())
            .await
            .expect("read archived native target")
            .0;
        assert!(
            selected_items
                .iter()
                .all(|item| !matches!(item, RolloutItem::RolloutReference(_)))
        );
    }
    let materialized =
        codex_rollout::materialize_rollout_lines(home.path(), selected_path.as_path())
            .await
            .expect("materialize compressed migrated lineage");
    let json = serde_json::to_string(&materialized).expect("serialize history");
    assert!(json.contains("compressed predecessor"));
    assert!(json.contains("archived active"));
}

#[tokio::test]
async fn archived_lineage_recovery_refuses_a_different_existing_selection_before_publication() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let [predecessor_id, selected_id, replacement_id] = std::array::from_fn(|_| SegmentId::new());
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor_plain = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(predecessor_id.to_string())
        .join(&filename);
    write_legacy_segment(
        &predecessor_plain,
        home.path(),
        thread_id,
        predecessor_id,
        vec![user_message("predecessor")],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        &active,
        home.path(),
        thread_id,
        selected_id,
        vec![
            segment_reference(predecessor_plain.clone(), thread_id, predecessor_id),
            user_message("original selection"),
        ],
    );
    let predecessor = compress_rollout(&predecessor_plain);
    let archived = compress_rollout(&move_to_archived(home.path(), active));
    let store = indexed_store(home.path()).await;
    let state_db = store.state_db.as_ref().expect("indexed archive");
    let mut expected = state_db
        .get_thread(thread_id)
        .await
        .expect("read selected archive metadata")
        .expect("indexed archive row");
    assert_eq!(expected.rollout_path, archived);
    assert!(expected.archived_at.is_some());

    let journal_path = migration_journal_path(home.path(), thread_id);
    let plan = plan_legacy_lineage(home.path(), &archived)
        .await
        .expect("plan archived lineage");
    let mut limiter = RolloutMigrationRateLimiter::new(None).expect("migration limiter");
    let stopped = store
        .migrate_legacy_lineage_until_phase_for_test(
            &archived,
            &journal_path,
            plan,
            &mut limiter,
            LineageMigrationPhase::ProjectionDurable,
        )
        .await
        .expect_err("stop before publication");
    assert!(
        stopped
            .to_string()
            .contains("injected lineage migration stop")
    );
    let journal = read_lineage_migration_journal(&journal_path)
        .await
        .expect("read durable journal");
    assert_eq!(journal.phase, LineageMigrationPhase::ProjectionDurable);
    assert!(journal.targets.iter().all(|target| !target.path.exists()));
    let journal_bytes = fs::read(&journal_path).expect("read durable journal bytes");

    let replacement = archived
        .parent()
        .expect("archive directory")
        .join(format!("rollout-2025-01-04T12-00-00-{thread_id}.jsonl"));
    write_legacy_segment(
        &replacement,
        home.path(),
        thread_id,
        replacement_id,
        vec![user_message("different selection")],
    );
    let replacement_meta = codex_rollout::read_session_meta_line(&replacement)
        .await
        .expect("read replacement selection metadata");
    assert_eq!(replacement_meta.meta.id, thread_id);
    assert_eq!(replacement_meta.meta.segment_id, Some(replacement_id));
    let sources = [&predecessor, &archived, &replacement];
    let source_bytes = sources.map(|path| fs::read(path).expect("read source bytes"));
    assert!(
        state_db
            .replace_rollout_path_if_current(thread_id, &archived, &replacement)
            .await
            .expect("select a different existing rollout for the same thread")
    );
    expected.rollout_path = replacement.clone();

    let locks = store
        .acquire_migration_locks_for_test(thread_id)
        .await
        .expect("lock archive for direct recovery");
    let error = store
        .recover_legacy_lineage(thread_id, &journal_path, &mut limiter, &locks)
        .await
        .expect_err("recovery must refuse the changed selection");
    assert!(
        journal.targets.iter().all(|target| !target.path.exists()),
        "recovery published targets after selection changed: {error}"
    );
    assert_eq!(
        fs::read(&journal_path).expect("read journal after refusal"),
        journal_bytes,
    );
    assert_eq!(
        sources.map(|path| fs::read(path).expect("reread source bytes")),
        source_bytes,
    );
    assert_eq!(
        state_db
            .get_thread(thread_id)
            .await
            .expect("read selection after refusal"),
        Some(expected),
    );
    assert!(
        matches!(error, ThreadStoreError::Internal { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn migration_refuses_source_mutation_after_lineage_journal_is_durable() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let immutable = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(filename.as_str());
    write_legacy_segment(
        immutable.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![user_message("immutable")],
    );
    let active = home.path().join("sessions/2025/01/03").join(filename);
    write_legacy_segment(
        active.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![
            segment_reference(immutable, thread_id, segment_ids[0]),
            user_message("active"),
        ],
    );
    let store = indexed_store(home.path()).await;
    let plan = plan_legacy_lineage(home.path(), active.as_path())
        .await
        .expect("plan lineage");
    let journal_path = migration_journal_path(home.path(), thread_id);
    write_lineage_migration_journal(
        journal_path.as_path(),
        &LineageMigrationJournal::from_plan(&plan),
        &store
            .acquire_migration_locks_for_test(thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("write planned journal");
    fs::OpenOptions::new()
        .append(true)
        .open(active.as_path())
        .expect("open active source")
        .write_all(b"mutated")
        .expect("mutate source");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("report changed source");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Failed,
        "{:?}",
        report.outcomes[0].message
    );
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("manifest does not match")),
        "{:?}",
        report.outcomes[0].message
    );
    assert!(!journal_path.exists());
    assert!(plan.targets.iter().all(|target| !target.path.exists()));
}

#[tokio::test]
async fn automatic_migration_recovers_an_appended_source_before_selection() {
    for phase in [
        LineageMigrationPhase::Planned,
        LineageMigrationPhase::TargetsDurable,
        LineageMigrationPhase::ProjectionDurable,
    ] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let segments = [SegmentId::new(), SegmentId::new()];
        let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
        let predecessor = home
            .path()
            .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
            .join(thread_id.to_string())
            .join(segments[0].to_string())
            .join(&filename);
        let active = home.path().join("sessions/2025/01/03").join(filename);
        write_legacy_segment(
            &predecessor,
            home.path(),
            thread_id,
            segments[0],
            vec![user_message("immutable marker")],
        );
        write_legacy_segment(
            &active,
            home.path(),
            thread_id,
            segments[1],
            vec![
                segment_reference(predecessor.clone(), thread_id, segments[0]),
                user_message("original active marker"),
            ],
        );
        let store = indexed_store(home.path()).await;
        let plan = plan_legacy_lineage(home.path(), &active)
            .await
            .expect("plan lineage");
        let journal = migration_journal_path(home.path(), thread_id);
        let mut limiter = RolloutMigrationRateLimiter::new(Some(1024)).expect("limiter");
        store
            .migrate_legacy_lineage_until_phase_for_test(
                &active,
                &journal,
                plan,
                &mut limiter,
                phase,
            )
            .await
            .expect_err("stop before selection");
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&active)
            .expect("open source");
        for item in [
            turn_started("appended-turn"),
            user_message("appended marker"),
            turn_complete("appended-turn"),
        ] {
            writeln!(
                file,
                "{}",
                serde_json::to_string(&RolloutLine {
                    timestamp: TIMESTAMP.to_string(),
                    ordinal: None,
                    item,
                })
                .expect("serialize append")
            )
            .expect("append complete record");
        }
        drop(file);
        let source_bytes = [fs::read(&predecessor).unwrap(), fs::read(&active).unwrap()];
        drop(store);
        let restarted = indexed_store(home.path()).await;
        restarted.start_automatic_rollout_migration();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            restarted.await_automatic_rollout_migration(thread_id),
        )
        .await
        .expect("automatic migration must finish")
        .unwrap_or_else(|error| panic!("phase {phase:?}: {error}"));
        restarted
            .await_automatic_rollout_migration(thread_id)
            .await
            .expect("second read");
        let selected = restarted
            .state_db
            .as_ref()
            .unwrap()
            .get_thread(thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(selected.history_mode, ThreadHistoryMode::Paginated);
        let items = codex_rollout::materialize_rollout_lines(home.path(), &selected.rollout_path)
            .await
            .expect("read migrated history");
        let history = serde_json::to_string(&items).unwrap();
        for marker in [
            "immutable marker",
            "original active marker",
            "appended marker",
        ] {
            assert!(
                history.contains(marker),
                "phase {phase:?}: missing {marker}"
            );
        }
        assert_eq!(
            [fs::read(&predecessor).unwrap(), fs::read(&active).unwrap()],
            source_bytes
        );
        assert!(!journal.exists());
    }
}

#[tokio::test]
async fn lineage_migration_plan_rejects_reference_cycles() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let rollout_file = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let segment_ids = [SegmentId::new(), SegmentId::new()];
    let immutable_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_ids[0].to_string())
        .join(rollout_file.as_str());
    let active_path = home.path().join("sessions/2025/01/03").join(rollout_file);
    write_legacy_segment(
        immutable_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[0],
        vec![segment_reference(
            active_path.clone(),
            thread_id,
            segment_ids[1],
        )],
    );
    write_legacy_segment(
        active_path.as_path(),
        home.path(),
        thread_id,
        segment_ids[1],
        vec![segment_reference(immutable_path, thread_id, segment_ids[0])],
    );

    let error = plan_legacy_lineage(home.path(), active_path.as_path())
        .await
        .expect_err("cyclic lineage must fail");
    assert!(error.to_string().contains("contains a cycle"));
}

#[tokio::test]
async fn lineage_migration_plan_rejects_missing_predecessor() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let missing_thread_id = ThreadId::new();
    let active_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![RolloutItem::RolloutReference(RolloutReferenceItem {
            rollout_id: Some(missing_thread_id),
            rollout_path: home.path().join(format!(
                "sessions/2025/01/03/rollout-2025-01-03T11-00-00-{missing_thread_id}.jsonl"
            )),
            thread_id: Some(missing_thread_id),
            rollout_timestamp: None,
            segment_id: None,
            max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
            nth_user_message: None,
            compacted_replacement_history_filter_texts: None,
        })],
    );

    let error = plan_legacy_lineage(home.path(), active_path.as_path())
        .await
        .expect_err("missing predecessor must fail");
    assert!(error.to_string().contains("could not be resolved"));
}

#[tokio::test]
async fn lineage_migration_plan_rejects_non_leading_reference() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_path = write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent")],
    );
    let thread_id = ThreadId::new();
    let active_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("local record before reference"),
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(parent_id),
                rollout_path: parent_path,
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: None,
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }),
        ],
    );

    let error = plan_legacy_lineage(home.path(), active_path.as_path())
        .await
        .expect_err("non-leading reference must fail");
    assert!(error.to_string().contains("non-leading reference"));
}

#[tokio::test]
async fn lineage_migration_journal_round_trips_and_verifies_sources() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("source")],
    );
    let plan = plan_legacy_lineage(home.path(), path.as_path())
        .await
        .expect("plan lineage");
    let mut journal = LineageMigrationJournal::from_plan(&plan);
    let journal_path = home.path().join("rollout-migrations/lineage.pending");
    let store = indexed_store(home.path()).await;
    let locks = store
        .acquire_migration_locks_for_test(thread_id)
        .await
        .expect("reserve journal writer");
    write_lineage_migration_journal(journal_path.as_path(), &journal, &locks)
        .await
        .expect("write journal");
    let loaded = read_lineage_migration_journal(journal_path.as_path())
        .await
        .expect("read journal");
    assert_eq!(loaded, journal);
    loaded.verify_sources().await.expect("verify sources");

    journal
        .advance(LineageMigrationPhase::TargetsDurable)
        .expect("advance journal");
    write_lineage_migration_journal(journal_path.as_path(), &journal, &locks)
        .await
        .expect("replace journal");
    assert_eq!(
        read_lineage_migration_journal(journal_path.as_path())
            .await
            .expect("read replaced journal")
            .phase,
        LineageMigrationPhase::TargetsDurable
    );
    assert!(
        journal
            .advance(LineageMigrationPhase::Planned)
            .expect_err("journal phase cannot move backward")
            .to_string()
            .contains("cannot move backward")
    );
}

#[tokio::test]
async fn lineage_migration_journal_rejects_changed_source() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("source")],
    );
    let plan = plan_legacy_lineage(home.path(), path.as_path())
        .await
        .expect("plan lineage");
    let journal = LineageMigrationJournal::from_plan(&plan);
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open source")
        .write_all(b"changed")
        .expect("change source");
    assert!(
        journal
            .verify_sources()
            .await
            .expect_err("changed source must fail")
            .to_string()
            .contains("source changed after planning")
    );
}

#[tokio::test]
async fn lineage_migration_journal_rejects_unknown_version_and_invalid_json() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("source")],
    );
    let plan = plan_legacy_lineage(home.path(), path.as_path())
        .await
        .expect("plan lineage");
    let journal = LineageMigrationJournal::from_plan(&plan);
    let mut value = serde_json::to_value(journal).expect("serialize journal");
    value["version"] = serde_json::json!(999);
    let journal_path = home.path().join("lineage.pending");
    fs::write(
        journal_path.as_path(),
        serde_json::to_vec(&value).expect("serialize unknown journal"),
    )
    .expect("write unknown journal");
    assert!(
        read_lineage_migration_journal(journal_path.as_path())
            .await
            .expect_err("unknown version must fail")
            .to_string()
            .contains("unsupported lineage migration journal version")
    );
    fs::write(journal_path.as_path(), b"not json").expect("write invalid journal");
    assert!(
        read_lineage_migration_journal(journal_path.as_path())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn migration_refuses_reference_backed_legacy_history_without_copying_parent() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_path = write_rollout(
        home.path(),
        parent_id,
        SessionSource::Cli,
        vec![user_message("parent question")],
    );
    let child_id = ThreadId::new();
    let child_path = write_rollout(
        home.path(),
        child_id,
        SessionSource::Cli,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(parent_id),
                rollout_path: parent_path.clone(),
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: None,
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: Some(1),
                compacted_replacement_history_filter_texts: None,
            }),
            user_message("child question"),
        ],
    );
    let parent_original = fs::read(&parent_path).expect("read parent rollout");
    let child_original = fs::read(&child_path).expect("read child rollout");
    let store = indexed_store(home.path()).await;
    thread_history::apply_projection(
        &store,
        child_id,
        /*rollout_path*/ None,
        /*start_offset*/ 0,
        /*next_offset*/ 0,
        /*initial_ordinal*/ 0,
        Vec::new(),
    )
    .await
    .expect("seed child projection checkpoint");
    let child_projection_before = projection_checkpoint(&store, child_id).await;
    let parent_rows_before = history_row_counts(&store, parent_id).await;
    let child_rows_before = history_row_counts(&store, child_id).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("refuse reference-backed migration");

    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("reference-backed legacy rollout"))
    );
    assert_eq!(
        fs::read(&parent_path).expect("read parent rollout"),
        parent_original
    );
    assert_eq!(
        fs::read(&child_path).expect("read child rollout"),
        child_original
    );
    assert_eq!(
        projection_checkpoint(&store, child_id).await,
        child_projection_before
    );
    assert_eq!(
        history_row_counts(&store, parent_id).await,
        parent_rows_before
    );
    assert_eq!(
        history_row_counts(&store, child_id).await,
        child_rows_before
    );
    assert_eq!(child_rows_before, (0, 0));
    assert_eq!(
        store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(child_id)
            .await
            .expect("read child metadata")
            .expect("child metadata")
            .history_mode,
        ThreadHistoryMode::Legacy
    );
    assert_no_migration_artifacts(home.path(), &child_path, child_id).await;
}

#[tokio::test]
async fn migration_preserves_filtered_cross_thread_immutable_reference() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment_id = SegmentId::new();
    let parent_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segment_id.to_string())
        .join(format!("rollout-2025-01-03T11-00-00-{parent_id}.jsonl"));
    let version_context = bounded_subagent_items(home.path())
        .into_iter()
        .find_map(|item| {
            if let RolloutItem::TurnContext(mut context) = item {
                context.multi_agent_version = Some(codex_protocol::protocol::MultiAgentVersion::V1);
                Some(RolloutItem::TurnContext(context))
            } else {
                None
            }
        })
        .expect("version context");
    write_legacy_segment(
        parent_path.as_path(),
        home.path(),
        parent_id,
        parent_segment_id,
        vec![
            version_context,
            user_message("excluded parent marker"),
            user_message("included parent marker"),
            RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    id: parent_id,
                    multi_agent_version: Some(codex_protocol::protocol::MultiAgentVersion::V2),
                    ..SessionMeta::default()
                },
                git: None,
            })),
        ],
    );
    let child_id = ThreadId::new();
    let child_segment_id = SegmentId::new();
    let child_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{child_id}.jsonl"));
    write_legacy_segment(
        child_path.as_path(),
        home.path(),
        child_id,
        child_segment_id,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(parent_id),
                rollout_path: parent_path.clone(),
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: Some(parent_segment_id),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: Some(1),
                compacted_replacement_history_filter_texts: Some(Vec::new()),
            }),
            user_message("child marker"),
        ],
    );
    let source_bytes = [
        fs::read(parent_path.as_path()).expect("read parent source"),
        fs::read(child_path.as_path()).expect("read child source"),
    ];
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("migrate filtered immutable fork");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        report.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize migrated fork");
    let json = serde_json::to_string(&materialized).expect("serialize migrated fork");
    assert!(json.contains("excluded parent marker"));
    assert!(!json.contains("included parent marker"), "{json}");
    assert!(json.contains("child marker"));
    let items = materialized
        .into_iter()
        .map(|line| line.item)
        .collect::<Vec<_>>();
    let metadata = items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::SessionMeta(meta) => Some((meta.meta.id, meta.meta.multi_agent_version)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(metadata, vec![(child_id, None)]);
    // Folding the parent's later V2 update into its migrated header must not
    // change the child's V1 context selected before the fork cutoff.
    let context_versions = items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::TurnContext(context) => Some(context.multi_agent_version),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        context_versions,
        vec![Some(codex_protocol::protocol::MultiAgentVersion::V1)]
    );
    assert_eq!(
        [
            fs::read(parent_path).expect("reread parent source"),
            fs::read(child_path).expect("reread child source"),
        ],
        source_bytes
    );
}

#[tokio::test]
async fn migration_retains_filtered_paginated_immutable_reference() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment_id = SegmentId::new();
    let parent_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segment_id.to_string())
        .join(format!("rollout-2025-01-03T11-00-00-{parent_id}.jsonl"));
    let parent_end = write_paginated_segment(
        parent_path.as_path(),
        home.path(),
        parent_id,
        parent_segment_id,
        /*start_ordinal*/ 0,
        vec![
            started("parent-turn-1"),
            rollout_response_item(input_response_message(
                "user",
                "included Paginated parent marker",
            )),
            completed_user_message(
                parent_id,
                "parent-turn-1",
                "parent-user-1",
                "included Paginated parent marker",
            ),
            completed("parent-turn-1"),
            started("parent-turn-2"),
            rollout_response_item(input_response_message(
                "user",
                "excluded Paginated parent marker",
            )),
            completed_user_message(
                parent_id,
                "parent-turn-2",
                "parent-user-2",
                "excluded Paginated parent marker",
            ),
            completed("parent-turn-2"),
        ],
    );
    assert_eq!(parent_end, 9);
    let parent_bytes = fs::read(parent_path.as_path()).expect("read Paginated parent");
    let child_id = ThreadId::new();
    let child_segment_id = SegmentId::new();
    let child_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{child_id}.jsonl"));
    write_legacy_segment(
        child_path.as_path(),
        home.path(),
        child_id,
        child_segment_id,
        vec![
            RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(parent_id),
                rollout_path: parent_path.clone(),
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: Some(parent_segment_id),
                max_depth: codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: Some(1),
                compacted_replacement_history_filter_texts: Some(Vec::new()),
            }),
            user_message("child marker"),
        ],
    );
    let child_bytes = fs::read(child_path.as_path()).expect("read Legacy child");
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("dry-run child with Paginated reference");
    assert_eq!(dry_run.outcomes.len(), 1);
    assert_eq!(
        dry_run.outcomes[0].status,
        RolloutMigrationStatus::Eligible,
        "{:?}",
        dry_run.outcomes[0].message
    );
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("reference dry-run manifest");
    assert_eq!(manifest.sources.len(), 1);
    assert!(manifest.history_base_dependencies.is_empty());
    assert_eq!(manifest.reference_dependencies.len(), 1);
    assert_eq!(
        manifest.reference_dependencies[0].path,
        fs::canonicalize(&parent_path).expect("canonical parent path")
    );
    assert_eq!(
        manifest.reference_dependencies[0].segment_id,
        parent_segment_id
    );
    assert_eq!(
        manifest.reference_dependencies[0].end_ordinal_exclusive,
        parent_end
    );
    assert_eq!(manifest.dependency_bytes, parent_bytes.len() as u64);
    assert_eq!(manifest.targets[0].start_ordinal, parent_end);
    assert_eq!(manifest.targets[0].history_base, None);
    assert!(!manifest.targets[0].path.exists());

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("migrate child with Paginated reference");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let child_target_text =
        fs::read_to_string(report.outcomes[0].rollout_path.as_path()).expect("read child target");
    assert!(!child_target_text.contains("Paginated parent marker"));
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        report.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize migrated child");
    let json = serde_json::to_string(&materialized).expect("serialize migrated child");
    assert!(json.contains("included Paginated parent marker"), "{json}");
    assert!(!json.contains("excluded Paginated parent marker"), "{json}");
    assert!(json.contains("child marker"), "{json}");
    assert_eq!(
        fs::read(parent_path.as_path()).expect("reread Paginated parent"),
        parent_bytes
    );
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread Legacy child"),
        child_bytes
    );

    let target = &report.outcomes[0].rollout_path;
    let rollout_id = codex_rollout::rollout_id_from_path(target).expect("selected rollout ID");
    let expected_items = materialized
        .iter()
        .flat_map(|line| codex_app_server_protocol::project_rollout_line(line).changed_items)
        .map(|change| {
            (
                change.turn_id,
                serde_json::to_value(change.item).expect("expected item"),
            )
        })
        .collect::<Vec<_>>();

    // The retained reference trims the parent before its second turn, but the child keeps
    // ordinals assigned after the full parent. Older files may also number their metadata zero.
    let original = fs::read(target).expect("read retained-reference rollout");
    let mut forged = Vec::new();
    for mut line in read_rollout(target) {
        line.ordinal = Some(
            line.ordinal
                .expect("paginated ordinal")
                .checked_add(10)
                .expect("forged ordinal"),
        );
        serde_json::to_writer(&mut forged, &line).expect("serialize forged reference");
        forged.push(b'\n');
    }
    fs::write(target, forged).expect("write reference past parent end");
    let error = store
        .rebuild_history_projection(child_id)
        .await
        .expect_err("fork cutoff must not conceal an invalid source endpoint");
    assert!(error.to_string().contains("cutoff"), "{error}");
    fs::write(target, &original).expect("restore retained reference");

    for metadata_ordinal in [parent_end, 0] {
        let mut lines = read_rollout(target);
        lines.first_mut().expect("session metadata").ordinal = Some(metadata_ordinal);
        let mut bytes = Vec::new();
        for line in lines {
            serde_json::to_writer(&mut bytes, &line).expect("serialize retained reference");
            bytes.push(b'\n');
        }
        fs::write(target, bytes).expect("write retained-reference metadata");
        thread_history::delete_thread(&store, rollout_id)
            .await
            .expect("remove retained-reference projection");
        assert!(
            store
                .rebuild_history_projection(child_id)
                .await
                .expect("rebuild retained-reference projection")
        );
        let turns = list_active_summary_turns(&store, child_id).await;
        let actual_items = turns
            .turns
            .into_iter()
            .flat_map(|turn| turn.items)
            .map(|item| {
                (
                    item.turn_id,
                    serde_json::to_value(item.payload).expect("projected item"),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(actual_items, expected_items);
    }
    fs::write(target, original).expect("restore canonical metadata");

    // Older Paginated references can retain text filters that the projection rebuilder
    // deliberately leaves to the unprojected-history reader.
    let mut lines = read_rollout(target);
    let reference = lines
        .iter_mut()
        .find_map(|line| match &mut line.item {
            RolloutItem::RolloutReference(reference) => Some(reference),
            _ => None,
        })
        .expect("retained reference");
    reference.compacted_replacement_history_filter_texts =
        Some(vec!["filtered developer instruction".to_string()]);
    let mut filtered = Vec::new();
    for line in lines {
        serde_json::to_writer(&mut filtered, &line).expect("serialize filtered history");
        filtered.push(b'\n');
    }
    fs::write(target, &filtered).expect("write older filtered history");
    thread_history::delete_thread(&store, rollout_id)
        .await
        .expect("remove filtered projection");
    let repeated = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("preserve filtered-history fallback");
    assert_eq!(
        repeated.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated,
        "{:?}",
        repeated.outcomes[0].message
    );
    assert_eq!(fs::read(target).expect("reread filtered history"), filtered);
}

#[tokio::test]
async fn migration_retains_compressed_paginated_immutable_reference() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment_id = SegmentId::new();
    let parent_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segment_id.to_string())
        .join(format!("rollout-2025-01-03T11-00-00-{parent_id}.jsonl"));
    write_paginated_segment(
        parent_path.as_path(),
        home.path(),
        parent_id,
        parent_segment_id,
        /*start_ordinal*/ 0,
        vec![user_message("compressed Paginated parent marker")],
    );
    let parent_path = compress_rollout(parent_path.as_path());
    let parent_bytes = fs::read(parent_path.as_path()).expect("read compressed parent");
    let child_id = ThreadId::new();
    let child_segment_id = SegmentId::new();
    let child_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{child_id}.jsonl"));
    write_legacy_segment(
        child_path.as_path(),
        home.path(),
        child_id,
        child_segment_id,
        vec![
            segment_reference(parent_path.clone(), parent_id, parent_segment_id),
            user_message("child marker"),
        ],
    );
    let child_bytes = fs::read(child_path.as_path()).expect("read Legacy child");
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("migrate child with compressed Paginated reference");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    let child_target_text =
        fs::read_to_string(report.outcomes[0].rollout_path.as_path()).expect("read child target");
    assert!(!child_target_text.contains("compressed Paginated parent marker"));
    assert!(!child_target_text.contains("rollout_reference"));
    let child_meta =
        codex_rollout::read_session_meta_line(report.outcomes[0].rollout_path.as_path())
            .await
            .expect("read migrated child metadata");
    let history_base = child_meta
        .meta
        .history_base
        .expect("compressed history base");
    let migrated_parent =
        codex_rollout::find_rollout_path_by_rollout_id(home.path(), history_base.thread_id)
            .await
            .expect("resolve compressed native predecessor")
            .expect("compressed native predecessor exists");
    assert_eq!(
        migrated_parent
            .extension()
            .and_then(|extension| extension.to_str()),
        Some("zst")
    );
    let materialized = codex_rollout::materialize_rollout_lines(
        home.path(),
        report.outcomes[0].rollout_path.as_path(),
    )
    .await
    .expect("materialize migrated child");
    let json = serde_json::to_string(&materialized).expect("serialize migrated child");
    assert!(json.contains("compressed Paginated parent marker"));
    assert!(json.contains("child marker"));
    assert_eq!(
        fs::read(parent_path.as_path()).expect("reread compressed parent"),
        parent_bytes
    );
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread Legacy child"),
        child_bytes
    );
}

#[tokio::test]
async fn migration_rejects_paginated_reference_with_non_contiguous_ordinals() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment_id = SegmentId::new();
    let parent_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segment_id.to_string())
        .join(format!("rollout-2025-01-03T11-00-00-{parent_id}.jsonl"));
    write_paginated_segment(
        parent_path.as_path(),
        home.path(),
        parent_id,
        parent_segment_id,
        /*start_ordinal*/ 0,
        vec![user_message("parent marker")],
    );
    let parent_text = fs::read_to_string(parent_path.as_path()).expect("read parent");
    let mut parent_lines = parent_text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("parse parent line"))
        .collect::<Vec<_>>();
    parent_lines[1]["ordinal"] = json!(2);
    let corrupted_parent = parent_lines
        .iter()
        .map(|line| serde_json::to_string(line).expect("serialize parent line"))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(parent_path.as_path(), corrupted_parent.as_bytes()).expect("write corrupt parent");

    let child_id = ThreadId::new();
    let child_segment_id = SegmentId::new();
    let child_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{child_id}.jsonl"));
    write_legacy_segment(
        child_path.as_path(),
        home.path(),
        child_id,
        child_segment_id,
        vec![
            segment_reference(parent_path.clone(), parent_id, parent_segment_id),
            user_message("child marker"),
        ],
    );
    let child_bytes = fs::read(child_path.as_path()).expect("read child source");
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("report invalid Paginated dependency");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("non-contiguous ordinal")),
        "{:?}",
        report.outcomes[0].message
    );
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread child source"),
        child_bytes
    );
    assert_no_migration_artifacts(home.path(), child_path.as_path(), child_id).await;
}

#[tokio::test]
async fn migration_rejects_paginated_legacy_events_before_publication() {
    let home = TempDir::new().expect("temporary home");
    let thread_id = ThreadId::new();
    let segment_id = SegmentId::new();
    let filename = format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl");
    let predecessor = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_id.to_string())
        .join(&filename);
    let predecessor_end = write_paginated_segment(
        &predecessor,
        home.path(),
        thread_id,
        segment_id,
        /*start_ordinal*/ 0,
        vec![completed_user_message(
            thread_id,
            "native-turn",
            "native-item",
            "native predecessor",
        )],
    );
    let source = home.path().join("sessions/2025/01/03").join(filename);
    let legacy_ordinal = write_paginated_segment(
        &source,
        home.path(),
        thread_id,
        SegmentId::new(),
        predecessor_end,
        vec![segment_reference(
            predecessor.clone(),
            thread_id,
            segment_id,
        )],
    );
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&source)
            .expect("append malformed native event"),
        "{}",
        serde_json::to_string(&RolloutLine {
            timestamp: TIMESTAMP.to_string(),
            ordinal: Some(legacy_ordinal),
            item: user_message("legacy presentation under a native header"),
        })
        .expect("serialize intentionally legacy-only native record")
    )
    .expect("write intentionally legacy-only native record");
    let original_bytes = [
        fs::read(&predecessor).expect("predecessor"),
        fs::read(&source).expect("source"),
    ];
    let store = indexed_store(home.path()).await;
    for options in [RolloutMigrationOptions::default(), apply_options()] {
        let report = store
            .migrate_rollouts(RolloutMigrationOptions {
                thread_ids: vec![thread_id],
                ..options
            })
            .await
            .expect("inspect incompatible native source");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Failed,
            "{:?}",
            report.outcomes[0]
        );
        assert!(
            report.outcomes[0]
                .message
                .as_deref()
                .is_some_and(|message| message.contains("legacy-only presentation events")),
            "{:?}",
            report.outcomes[0]
        );
        assert_eq!(
            store
                .state_db
                .as_ref()
                .expect("state")
                .get_thread(thread_id)
                .await
                .expect("metadata")
                .expect("selected thread")
                .rollout_path,
            source
        );
        assert_no_migration_artifacts(home.path(), &source, thread_id).await;
    }
    assert_eq!(
        [
            fs::read(&predecessor).expect("retained predecessor"),
            fs::read(&source).expect("retained source")
        ],
        original_bytes
    );
}

#[tokio::test]
async fn migration_rejects_paginated_reference_change_after_targets_are_durable() {
    let home = TempDir::new().expect("create Codex home");
    let parent_id = ThreadId::new();
    let parent_segment_id = SegmentId::new();
    let parent_path = home
        .path()
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(parent_id.to_string())
        .join(parent_segment_id.to_string())
        .join(format!("rollout-2025-01-03T11-00-00-{parent_id}.jsonl"));
    let parent_end = write_paginated_segment(
        parent_path.as_path(),
        home.path(),
        parent_id,
        parent_segment_id,
        /*start_ordinal*/ 0,
        vec![user_message("parent marker")],
    );
    let child_id = ThreadId::new();
    let child_segment_id = SegmentId::new();
    let child_path = home
        .path()
        .join("sessions/2025/01/03")
        .join(format!("rollout-2025-01-03T12-00-00-{child_id}.jsonl"));
    write_legacy_segment(
        child_path.as_path(),
        home.path(),
        child_id,
        child_segment_id,
        vec![
            segment_reference(parent_path.clone(), parent_id, parent_segment_id),
            user_message("child marker"),
        ],
    );
    let child_bytes = fs::read(child_path.as_path()).expect("read child source");
    let store = indexed_store(home.path()).await;
    let plan = plan_legacy_lineage(home.path(), child_path.as_path())
        .await
        .expect("plan child lineage");
    let journal_path = migration_journal_path(home.path(), child_id);
    let mut limiter =
        RolloutMigrationRateLimiter::new(Some(1024)).expect("create migration limiter");
    let error = store
        .migrate_legacy_lineage_until_phase_for_test(
            child_path.as_path(),
            journal_path.as_path(),
            plan,
            &mut limiter,
            LineageMigrationPhase::TargetsDurable,
        )
        .await
        .expect_err("stop after staged targets are durable");
    assert!(
        error
            .to_string()
            .contains("injected lineage migration stop")
    );
    let mut parent = fs::OpenOptions::new()
        .append(true)
        .open(parent_path.as_path())
        .expect("open parent for append");
    let late_line = RolloutLine {
        timestamp: "2025-01-03T12:00:01Z".to_string(),
        ordinal: Some(parent_end),
        item: completed_user_message(
            parent_id,
            "late-parent-turn",
            "late-parent-item",
            "late parent append",
        ),
    };
    writeln!(
        parent,
        "{}",
        serde_json::to_string(&late_line).expect("serialize late parent line")
    )
    .expect("append parent line");
    parent.sync_all().expect("sync parent append");

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![child_id],
            ..apply_options()
        })
        .await
        .expect("report changed Paginated dependency");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| message.contains("manifest does not match")),
        "{:?}",
        report.outcomes[0].message
    );
    let selected = store
        .state_db
        .as_ref()
        .expect("state db")
        .get_thread(child_id)
        .await
        .expect("read child metadata")
        .expect("child metadata");
    assert_eq!(selected.rollout_path, child_path);
    assert_eq!(selected.history_mode, ThreadHistoryMode::Legacy);
    assert_eq!(
        fs::read(child_path.as_path()).expect("reread child source"),
        child_bytes
    );
    assert_no_migration_artifacts(home.path(), child_path.as_path(), child_id).await;
}

#[tokio::test]
async fn migration_refuses_archived_compressed_malformed_reference_without_materialization() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("archived question")],
    );
    let malformed_reference = json!({
        "timestamp": TIMESTAMP,
        "type": "rollout_reference",
        "payload": {"thread_id": thread_id}
    });
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open rollout"),
        "{malformed_reference}"
    )
    .expect("append malformed reference");
    let archived = move_to_archived(home.path(), path);
    let compressed = compress_rollout(&archived);
    let original = fs::read(&compressed).expect("read compressed rollout");
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![thread_id],
            ..apply_options()
        })
        .await
        .expect("refuse compressed reference migration");

    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Failed,
        "{:?}",
        report.outcomes[0].message
    );
    assert_eq!(
        fs::read(&compressed).expect("read refused compressed rollout"),
        original
    );
    assert!(!archived.exists());
    assert_no_migration_artifacts(home.path(), &compressed, thread_id).await;
}

#[tokio::test]
async fn migration_preserves_subagent_activity_occurrence_time() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let mut events = vec![started("turn")];
    let mut expected = Vec::new();
    for (id, occurred) in [
        ("observed", Some(201)),
        ("negative", Some(-7)),
        ("zero", Some(0)),
        ("absent", None),
    ] {
        let mut payload = json!({
            "type": "sub_agent_activity", "event_id": id, "kind": "started",
            "agent_thread_id": ThreadId::new(), "agent_path": format!("/root/{id}"),
        });
        if let Some(time) = occurred {
            payload["occurred_at_ms"] = json!(time);
        }
        let mut event = json!({"type": "event_msg", "payload": payload});
        events.push(serde_json::from_value(event.clone()).expect("decode activity"));
        if occurred.is_none() {
            event["payload"]["occurred_at_ms"] = serde_json::Value::Null;
            assert!(serde_json::from_value::<RolloutItem>(event).is_err());
        }
        expected.push((id.to_string(), None, occurred.filter(|time| *time != 0)));
    }
    events.push(exec_completion("turn", "untimed", "output"));
    expected.push(("untimed".to_string(), None, None));
    let legacy = build_turns_from_rollout_items(&events);
    let legacy_times: Vec<_> = legacy
        .iter()
        .flat_map(|turn| &turn.items)
        .map(|item| {
            (
                item.id().to_string(),
                item.started_at_ms,
                item.completed_at_ms,
            )
        })
        .collect();
    assert_eq!(legacy_times, expected);

    let mut modern = item_completed("turn", "modern");
    let RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(event),
        ..
    } = &mut modern
    else {
        panic!("expected an explicit item completion");
    };
    event.started_at_ms = Some(100);
    event.completed_at_ms = 200;
    events.extend([modern, completed("turn")]);
    expected.push(("modern".to_string(), Some(100), Some(200)));

    write_rollout(home.path(), thread_id, SessionSource::Cli, events);
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("apply migration");
    let page = store
        .list_items(ListItemsParams {
            item_ids: None,
            thread_id,
            turn_id: Some("turn".to_string()),
            include_archived: false,
            position: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("read materialized items");
    let converted: Vec<_> = page
        .items
        .into_iter()
        .map(|item| (item.item_id, item.started_at_ms, item.completed_at_ms))
        .collect();
    assert_eq!(converted, expected);
}

#[tokio::test]
async fn migration_projects_explicit_and_implicit_legacy_completed_items() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let output = format!("head\n{}\ntail", "x".repeat(128 * 1024));
    let exec = exec_completion("explicit", "call-1", &output);
    let reasoning = serde_json::from_value(json!({
        "type": "event_msg",
        "payload": {"type": "agent_reasoning", "text": "summary"}
    }))
    .expect("build legacy reasoning summary");
    let raw_reasoning = serde_json::from_value(json!({
        "type": "event_msg",
        "payload": {"type": "agent_reasoning_raw_content", "text": "raw"}
    }))
    .expect("build legacy reasoning content");
    let child_id = ThreadId::new();
    let [old_activity, activity] = [None, Some("gpt-5")].map(|model| {
        let mut payload = json!({
            "type": "sub_agent_activity",
            "event_id": if model.is_some() { "spawn" } else { "old-spawn" },
            "kind": "started",
            "agent_thread_id": child_id,
            "agent_path": "/root/worker",
        });
        if let Some(model) = model {
            payload["model"] = json!(model);
            payload["reasoning_effort"] = json!("high");
        }
        serde_json::from_value(json!({"type": "event_msg", "payload": payload}))
            .expect("build legacy activity")
    });
    write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("explicit"),
            exec,
            old_activity,
            activity,
            completed("explicit"),
            reasoning,
            raw_reasoning,
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy completion events");

    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 2);
    assert_eq!(turns.turns[0].turn_id, "explicit");
    let items = store
        .list_items(ListItemsParams {
            item_ids: None,
            thread_id,
            turn_id: None,
            include_archived: false,
            position: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("read projected items");
    assert_eq!(items.items.len(), 4);
    assert_eq!(items.items[0].turn_id, "explicit");
    assert_eq!(items.items[3].turn_id, turns.turns[1].turn_id);
    let command: serde_json::Value =
        serde_json::to_value(&items.items[0].payload).expect("parse projected command");
    let reasoning: serde_json::Value =
        serde_json::to_value(&items.items[3].payload).expect("parse projected reasoning");
    assert_eq!(command["type"], "commandExecution");
    let aggregated_output = command["aggregatedOutput"]
        .as_str()
        .expect("migrated command output");
    assert_eq!(aggregated_output.len(), 64 * 1024);
    assert!(aggregated_output.starts_with("head\n"));
    assert!(aggregated_output.ends_with("\ntail"));
    assert!(aggregated_output.contains("command output truncated for persistence"));
    assert_eq!(reasoning["type"], "reasoning");
    assert_eq!(reasoning["summary"], json!(["summary"]));
    assert_eq!(reasoning["content"], json!(["raw"]));
    for (item, model) in items.items[1..3].iter().zip([None, Some("gpt-5")]) {
        assert_eq!(item.turn_id, "explicit");
        assert_eq!(
            serde_json::to_value(&item.payload).unwrap(),
            json!({
                "type": "subAgentActivity",
                "id": if model.is_some() { "spawn" } else { "old-spawn" },
                "kind": "started",
                "agentThreadId": child_id,
                "agentPath": "/root/worker",
                "model": model,
                "reasoningEffort": model.map(|_| "high"),
            })
        );
    }
}

#[tokio::test]
async fn migration_preserves_image_generation_failure_metadata() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let expected_item = ImageGenerationItem {
        id: "image-call".to_string(),
        status: "failed".to_string(),
        revised_prompt: Some("paint a blue whale".to_string()),
        image: GeneratedImageRef::Inline {
            result: Arc::default(),
        },
        transparent_background: None,
        failure: Some(ImageGenerationFailure::UsageLimitExceeded {
            limit_id: "image_gen".to_string(),
            resets_at: Some(1_786_150_800),
        }),
        saved_path: None,
        input_images: Vec::new(),
        imagegen_request_id: None,
        generation_id: None,
        image_metadata: Default::default(),
    };
    let image_completion =
        RolloutItem::EventMsg(EventMsg::ImageGenerationEnd(ImageGenerationEndEvent {
            call_id: expected_item.id.clone(),
            status: expected_item.status.clone(),
            revised_prompt: expected_item.revised_prompt.clone(),
            image: expected_item.image.clone(),
            transparent_background: expected_item.transparent_background,
            failure: expected_item.failure.clone(),
            saved_path: expected_item.saved_path.clone(),
            input_images: Vec::new(),
            generation_id: expected_item.generation_id.clone(),
            image_metadata: expected_item.image_metadata.clone(),
        }));
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("image-turn"),
            image_completion,
            completed("image-turn"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy image completion");

    let migrated_item = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => Some(event.item),
            _ => None,
        })
        .expect("migrated image completion");
    let TurnItem::Extension(ExtensionItem::ImageGeneration(migrated_item)) = migrated_item else {
        panic!("expected migrated extension image-generation item");
    };
    assert_eq!(migrated_item, expected_item);
}

#[tokio::test]
async fn migration_preserves_image_generation_input_observations() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let expected_item = ImageGenerationItem {
        id: "image-call".to_string(),
        status: "completed".to_string(),
        revised_prompt: Some("paint a blue whale".to_string()),
        image: GeneratedImageRef::Inline {
            result: Arc::from("cG5n"),
        },
        transparent_background: None,
        failure: None,
        saved_path: None,
        input_images: vec![ImageGenerationInputImage {
            path: AbsolutePathBuf::from_absolute_path(home.path().join("reference.png"))
                .expect("absolute input path")
                .into(),
            sha256: "ab".repeat(32),
        }],
        imagegen_request_id: None,
        generation_id: Some("gen-image-123".to_string()),
        image_metadata: serde_json::Map::from_iter([(
            "futureKey".to_string(),
            json!({"nestedKey": [0, false, null]}),
        )]),
    };
    let image_completion =
        RolloutItem::EventMsg(EventMsg::ImageGenerationEnd(ImageGenerationEndEvent {
            call_id: expected_item.id.clone(),
            status: expected_item.status.clone(),
            revised_prompt: expected_item.revised_prompt.clone(),
            image: expected_item.image.clone(),
            transparent_background: expected_item.transparent_background,
            failure: expected_item.failure.clone(),
            saved_path: expected_item.saved_path.clone(),
            input_images: expected_item.input_images.clone(),
            generation_id: expected_item.generation_id.clone(),
            image_metadata: expected_item.image_metadata.clone(),
        }));
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("image-turn"),
            image_completion,
            completed("image-turn"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy image completion");

    let migrated_item = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => Some(event.item),
            _ => None,
        })
        .expect("migrated image completion");
    let TurnItem::Extension(ExtensionItem::ImageGeneration(migrated_item)) = migrated_item else {
        panic!("expected migrated extension image-generation item");
    };
    assert_eq!(migrated_item, expected_item);
}

#[tokio::test]
async fn migration_keeps_late_completions_in_their_original_turn() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("old"),
            user_message("old question"),
            started("current"),
            user_message("current question"),
            exec_completion("old", "call-old", "ok"),
            serde_json::from_value(json!({
                "type": "event_msg",
                "payload": {
                    "type": "mcp_tool_call_end",
                    "call_id": "mcp-old",
                    "turn_id": "old",
                    "invocation": {"server": "slack", "tool": "search", "arguments": {}},
                    "mcp_app_ui": {
                        "resourceUri": "ui://app/resource",
                        "preferredModelDisplayMode": "fullscreen"
                    },
                    "duration": {"secs": 0, "nanos": 0},
                    "result": {"Ok": {"content": []}}
                }
            }))
            .expect("build late legacy MCP completion"),
            agent_message("current answer"),
            completed("current"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate late completion");

    let started_turn_ids = read_rollout(&path)
        .into_iter()
        .filter_map(|line| match line.item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } => Some(event.turn_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(started_turn_ids, vec!["old", "current"]);

    let items = store
        .list_items(ListItemsParams {
            item_ids: None,
            thread_id,
            turn_id: None,
            include_archived: false,
            position: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("read projected late completion");
    let item_turn_ids = items
        .items
        .iter()
        .map(|item| item.turn_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        item_turn_ids,
        vec!["old", "current", "old", "old", "current"]
    );
    let migrated_mcp = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::EventMsg {
                event:
                    EventMsg::ItemCompleted(ItemCompletedEvent {
                        turn_id,
                        item: TurnItem::McpToolCall(item),
                        ..
                    }),
                ..
            } => Some((turn_id, item.mcp_app_ui)),
            _ => None,
        });
    assert_eq!(
        migrated_mcp,
        Some((
            "old".to_string(),
            Some(codex_protocol::items::McpAppUi {
                resource_uri: "ui://app/resource".to_string(),
                preferred_model_display_mode: codex_protocol::items::McpAppDisplayMode::Fullscreen,
            }),
        ))
    );
}

#[tokio::test]
async fn migration_hoists_delayed_session_meta_before_paginated_history() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(home.path(), thread_id, SessionSource::Cli, Vec::new());
    let existing = fs::read_to_string(&path).expect("read legacy rollout");
    let pre_header = RolloutLine {
        timestamp: TIMESTAMP.to_string(),
        ordinal: None,
        item: user_message("before metadata"),
    };
    fs::write(
        &path,
        format!(
            "{}\n{existing}",
            serde_json::to_string(&pre_header).expect("serialize pre-header record")
        ),
    )
    .expect("write pre-header rollout");
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate delayed session metadata");

    let lines = read_rollout(&path);
    assert_eq!(lines[0].ordinal, Some(0));
    assert!(matches!(
        &lines[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.id == thread_id
                && metadata.meta.history_mode == ThreadHistoryMode::Paginated
    ));
    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("read migrated turns");
    assert_eq!(turns.turns.len(), 1);

    let second = store
        .migrate_rollouts(apply_options())
        .await
        .expect("rerun migration");
    assert_eq!(
        second.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
}

#[tokio::test]
async fn migration_preserves_valid_final_record_without_newline() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("question")],
    );
    let final_line = RolloutLine {
        timestamp: TIMESTAMP.to_string(),
        ordinal: None,
        item: agent_message("answer"),
    };
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open legacy rollout")
        .write_all(
            serde_json::to_string(&final_line)
                .expect("serialize final record")
                .as_bytes(),
        )
        .expect("append final record");
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy rollout");

    assert_eq!(
        read_rollout(&path)
            .iter()
            .filter(|line| matches!(
                line.item,
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_),
                    ..
                }
            ))
            .count(),
        2
    );
}

#[tokio::test]
async fn migration_applies_historical_rollbacks_before_sqlite_projection() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("keep"),
            user_message("keep question"),
            agent_message("keep answer"),
            completed("keep"),
            started("remove"),
            user_message("remove question"),
            agent_message("remove answer"),
            completed("remove"),
            started("shell"),
            completed("shell"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            started("replacement"),
            user_message("replacement question"),
            agent_message("replacement answer"),
            completed("replacement"),
        ],
    );
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rolled-back thread");
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);

    let lines = read_rollout(&path);
    assert!(!lines.iter().any(|line| matches!(
        line.item,
        RolloutItem::EventMsg {
            event: EventMsg::ThreadRolledBack(_),
            ..
        }
    )));
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(
        turns
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["keep", "replacement"]
    );
}

#[tokio::test]
async fn migration_rolls_back_response_and_inter_agent_user_boundaries() {
    let home = TempDir::new().expect("create Codex home");
    let response_thread_id = ThreadId::new();
    let response_path = write_rollout(
        home.path(),
        response_thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(input_response_message("user", "remove response boundary")),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let communication_thread_id = ThreadId::new();
    let communication_path = write_rollout(
        home.path(),
        communication_thread_id,
        SessionSource::Cli,
        vec![
            RolloutItem::InterAgentCommunication(InterAgentCommunication::new(
                AgentPath::root(),
                AgentPath::root().join("worker").expect("worker path"),
                Vec::new(),
                "remove communication boundary".to_string(),
                /*trigger_turn*/ true,
            )),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let contextual_thread_id = ThreadId::new();
    let contextual_path = write_rollout(
        home.path(),
        contextual_thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(input_response_message("user", "keep first boundary")),
            rollout_response_item(input_response_message(
                "developer",
                "<managed_developer_instructions>context only</managed_developer_instructions>",
            )),
            rollout_response_item(input_response_message(
                "developer",
                "<catalog_apps_instructions>context only</catalog_apps_instructions>",
            )),
            rollout_response_item(input_response_message(
                "developer",
                "<permissions instructions>context only</permissions instructions>",
            )),
            rollout_response_item(input_response_message(
                "user",
                "<environment_context>context only</environment_context>",
            )),
            rollout_response_item(input_response_message("user", "remove real user boundary")),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy rollback boundaries");

    assert!(
        !read_rollout(&response_path)
            .iter()
            .any(|line| matches!(line.item, RolloutItem::ResponseItem(_)))
    );
    assert!(
        !read_rollout(&communication_path)
            .iter()
            .any(|line| matches!(line.item, RolloutItem::InterAgentCommunication(_)))
    );
    assert_eq!(
        read_rollout(&contextual_path)
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::ResponseItem(response) => Some(response.into_item()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![input_response_message("user", "keep first boundary")]
    );
}

#[tokio::test]
async fn migration_drops_trailing_context_when_rollback_arrives_before_next_turn() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(input_response_message("user", "keep question")),
            rollout_response_item(input_response_message("user", "remove question")),
            rollout_response_item(input_response_message(
                "user",
                "<turn_aborted>remove this context too</turn_aborted>",
            )),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate trailing rollback context");

    assert_eq!(
        read_rollout(&path)
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::ResponseItem(response) => Some(response.into_item()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![input_response_message("user", "keep question")]
    );
}

#[tokio::test]
async fn migration_coalesces_response_first_user_message_rollback_boundary() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let file_id = "file_123".to_string();
    let audio = AudioReference::File {
        file_id: "file_audio".into(),
    };
    let response = ResponseItem::Message {
        status: None,
        encrypted_content: None,
        id: None,
        role: "user".to_string(),
        content: vec![
            ContentItem::InputText {
                text: "remove question".to_string(),
            },
            ContentItem::InputImage {
                image: ImageReference::File {
                    file_id: file_id.clone(),
                },
                detail: None,
            },
            ContentItem::InputAudio {
                audio: audio.clone(),
            },
        ],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    };
    let event = UserMessageEvent {
        message: "remove question".to_string(),
        file_ids: Some(vec![file_id]),
        audio_references: Some(vec![audio]),
        audio_order: vec![UserMessageAudioKind::File],
        ..Default::default()
    };
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(response),
            RolloutItem::EventMsg(EventMsg::UserMessage(event)),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate response-first rollback");

    assert!(
        !read_rollout(&path)
            .iter()
            .any(|line| matches!(line.item, RolloutItem::ResponseItem(_)))
    );
}

#[tokio::test]
async fn migration_does_not_coalesce_distinct_adjacent_user_records() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(input_response_message("user", "copied parent question")),
            user_message("child question"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate distinct adjacent user records");

    assert_eq!(
        read_rollout(&path)
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::ResponseItem(response) => Some(response.into_item()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![input_response_message("user", "copied parent question")]
    );
}

#[tokio::test]
async fn migration_keeps_late_completions_for_surviving_turns_across_rollback() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("old"),
            user_message("old question"),
            started("remove"),
            user_message("remove question"),
            completed("old"),
            exec_completion("old", "call-old", "ok"),
            item_completed("old", "reason-old"),
            exec_completion("remove", "call-remove", "ok"),
            completed("remove"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            started("replacement"),
            user_message("replacement question"),
            completed("replacement"),
        ],
    );
    let legacy_turns = build_turns_from_rollout_items(
        &read_rollout(&path)
            .into_iter()
            .map(|line| line.item)
            .collect::<Vec<_>>(),
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate late completion rollback");

    let lines = read_rollout(&path);
    assert!(!lines.iter().any(|line| matches!(
        &line.item,
        RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
            if event.item.id() == "call-remove"
    )));
    assert!(lines.iter().any(|line| matches!(
        &line.item,
        RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
            if event.turn_id == "old" && event.item.id() == "call-old"
    )));
    assert!(lines.iter().any(|line| matches!(
        &line.item,
        RolloutItem::EventMsg { event: EventMsg::ItemCompleted(event), .. }
            if event.turn_id == "old" && event.item.id() == "reason-old"
    )));
    assert!(lines.iter().any(|line| matches!(
        &line.item,
        RolloutItem::EventMsg { event: EventMsg::TurnComplete(event), .. } if event.turn_id == "old"
    )));
    assert!(!lines.iter().any(|line| matches!(
        &line.item,
        RolloutItem::EventMsg { event: EventMsg::TurnComplete(event), .. } if event.turn_id == "remove"
    )));
    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read late-completion rollback turns");
    let turn_ids = turns
        .turns
        .iter()
        .map(|turn| turn.turn_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        turn_ids,
        legacy_turns
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>()
    );
    let items = store
        .list_items(ListItemsParams {
            item_ids: None,
            thread_id,
            turn_id: None,
            include_archived: false,
            position: None,
            page_size: 20,
            sort_direction: SortDirection::Asc,
            sort_key: ItemSortKey::CreatedAtOrdinal,
            after_updated_at_ordinal: None,
            before_updated_at_ordinal: None,
        })
        .await
        .expect("read late-completion rollback items");
    for legacy_turn in &legacy_turns {
        for legacy_item in &legacy_turn.items {
            if legacy_item.id().starts_with("item-") {
                continue;
            }
            assert_eq!(
                items
                    .items
                    .iter()
                    .find(|item| item.item_id == legacy_item.id())
                    .map(|item| item.turn_id.as_str()),
                Some(legacy_turn.id.as_str())
            );
        }
    }
}

#[tokio::test]
async fn migration_rolls_back_inter_agent_metadata_with_its_delivery() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let delivery = InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::root().join("worker").expect("worker path"),
        Vec::new(),
        "remove delivery".to_string(),
        /*trigger_turn*/ true,
    );
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            RolloutItem::InterAgentCommunicationMetadata { trigger_turn: true },
            rollout_response_item(delivery.to_model_input_item()),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rolled-back inter-agent delivery");

    assert!(!read_rollout(&path).iter().any(|line| match &line.item {
        RolloutItem::InterAgentCommunicationMetadata { .. } => true,
        RolloutItem::ResponseItem(response_item) => {
            matches!(&response_item.item, ResponseItem::AgentMessage { .. })
        }
        _ => false,
    }));
}

#[tokio::test]
async fn migration_rolls_back_pre_compaction_turns_from_sqlite_history() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let RolloutItem::Compacted(mut checkpoint) = compacted(vec![
        input_response_message("user", "old question"),
        ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: None,
            role: "assistant".to_string(),
            content: vec![ContentItem::OutputText {
                annotations: None,
                logprobs: None,
                text: "old answer".to_string(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: None,
        },
    ]) else {
        unreachable!("compacted helper always creates a compaction checkpoint");
    };
    checkpoint.guardian_history = Some(
        serde_json::from_value(json!([input_response_message("user", "old question")]))
            .expect("Guardian checkpoint fixture"),
    );
    checkpoint.mcp_resource_origins = Some(McpResourceOriginCheckpoint {
        origins: vec![McpResourceOrigin {
            call_id: "widget-call".to_string(),
            turn_id: Some("keep-before-compaction".to_string()),
            tool: "_product_search".to_string(),
            connector_id: "shopping".to_string(),
            link_id: None,
            uri: "ui://shopping/widget".to_string(),
            ambiguous_account: false,
        }],
        turns: vec!["keep-before-compaction".to_string()],
        current_turn_id: Some("keep-before-compaction".to_string()),
    });
    let answer_event = serde_json::from_value(serde_json::json!({
        "type": "verified_answer", "turn_id": "keep-before-compaction", "call_id": "ask-1",
        "questions": [{"question": "Publish?", "answer": "Only privately."}]
    }))
    .expect("verified answer fixture");
    let wake_answer_event = serde_json::from_value(serde_json::json!({
        "type": "verified_answer", "turn_id": "empty-answer-turn", "call_id": "ask-2",
        "questions": [{"question": "Continue?", "answer": "Keep it private."}]
    }))
    .expect("empty-turn answer fixture");
    checkpoint.retained_context = Some(Default::default());
    let context = checkpoint
        .retained_context
        .as_mut()
        .expect("retained context");
    context.record(&answer_event, &thread_context_ids());
    context.record(&wake_answer_event, &thread_context_ids());
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("keep-before-compaction"),
            user_message("old question"),
            RolloutItem::RetainedContext(answer_event),
            completed("keep-before-compaction"),
            started("empty-answer-turn"),
            RolloutItem::RetainedContext(wake_answer_event),
            completed("empty-answer-turn"),
            RolloutItem::Compacted(checkpoint),
            started("remove-after-compaction"),
            user_message("new question"),
            completed("remove-after-compaction"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 2,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rollback through compaction");

    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read rollback-through-compaction turns");
    assert_eq!(turns.turns.len(), 1);
    let migrated = read_rollout(&path);
    assert!(
        !migrated
            .iter()
            .any(|line| matches!(line.item, RolloutItem::RetainedContext(_)))
    );
    let checkpoint = migrated
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::Compacted(item) => Some(item),
            _ => None,
        })
        .expect("retained compaction");
    assert_eq!(checkpoint.replacement_history, Some(Vec::new()));
    assert_eq!(
        checkpoint.guardian_history.map(|history| history.0),
        Some(Vec::new())
    );
    assert_eq!(checkpoint.mcp_resource_origins, None);
    assert_eq!(
        checkpoint
            .retained_context
            .expect("retained context checkpoint")
            .verified_answers()
            .count(),
        0
    );
}

#[tokio::test]
async fn migration_preserves_guardian_checkpoint_before_rolled_back_turn() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let guardian_history = vec![input_response_message("user", "surviving question")];
    let RolloutItem::Compacted(mut checkpoint) = compacted(guardian_history.clone()) else {
        unreachable!("compacted helper always creates a compaction checkpoint");
    };
    checkpoint.guardian_history =
        Some(serde_json::from_value(json!(guardian_history)).expect("Guardian checkpoint fixture"));
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("surviving-turn"),
            user_message("surviving question"),
            completed("surviving-turn"),
            RolloutItem::Compacted(checkpoint),
            started("removed-turn"),
            user_message("removed question"),
            completed("removed-turn"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rollback after surviving checkpoint");

    let checkpoint = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::Compacted(item) => Some(item),
            _ => None,
        })
        .expect("surviving checkpoint");
    assert_eq!(
        checkpoint.guardian_history.map(|history| history.0),
        Some(
            guardian_history
                .into_iter()
                .map(ResponseItemEnvelope::new)
                .collect::<Vec<_>>()
        )
    );
    assert_eq!(
        checkpoint.replacement_history.as_ref().map(Vec::len),
        Some(1)
    );
}

#[tokio::test]
async fn migration_preserves_guardian_prefix_when_rollback_exhausts_raw_boundaries() {
    for with_message_ids in [true, false] {
        for (checkpoint_turn_count, rollback_counts) in
            [(1, vec![1]), (2, vec![2]), (2, vec![1, 1])]
        {
            let home = TempDir::new().expect("create Codex home");
            let thread_id = ThreadId::new();
            let messages = (0..=checkpoint_turn_count)
                .map(|index| {
                    let mut item = input_response_message("user", &format!("question-{index}"));
                    if with_message_ids {
                        let ResponseItem::Message { id, .. } = &mut item else {
                            unreachable!("input_response_message creates a message");
                        };
                        *id = Some(ResponseItemId::with_suffix(
                            "msg",
                            format!("question-{index}"),
                        ));
                    }
                    item.set_turn_id_if_missing(&format!("turn-{index}"));
                    item
                })
                .collect::<Vec<_>>();
            let tool_call = |call_id: &str| {
                serde_json::from_value::<ResponseItem>(json!({
                    "type": "function_call", "call_id": call_id,
                    "name": "exec_command", "arguments": "{}"
                }))
                .expect("tool call fixture")
            };
            let guardian_items = messages
                .iter()
                .enumerate()
                .flat_map(|(index, item)| [item.clone(), tool_call(&format!("tool-{index}"))])
                .collect::<Vec<_>>();
            let surviving_guardian = guardian_items[..2].to_vec();
            let RolloutItem::Compacted(mut initial_checkpoint) =
                compacted(messages[..checkpoint_turn_count].to_vec())
            else {
                unreachable!("compacted helper creates a checkpoint");
            };
            initial_checkpoint.guardian_history = Some(
                serde_json::from_value(json!(guardian_items[..checkpoint_turn_count * 2]))
                    .expect("Guardian checkpoint fixture"),
            );
            let RolloutItem::Compacted(mut latest_checkpoint) = compacted(messages.clone()) else {
                unreachable!("compacted helper creates a checkpoint");
            };
            latest_checkpoint.window_number = Some(2);
            latest_checkpoint.guardian_history = Some(
                serde_json::from_value(json!(guardian_items)).expect("Guardian checkpoint fixture"),
            );
            // Earlier questions exist only in checkpoints, not in the raw turn boundary stack.
            let removed_turn_id = format!("turn-{checkpoint_turn_count}");
            let mut items = vec![
                RolloutItem::Compacted(initial_checkpoint),
                started(&removed_turn_id),
                if with_message_ids {
                    rollout_response_item(messages[checkpoint_turn_count].clone())
                } else {
                    // No raw ResponseItem is available for fingerprint matching in this case.
                    user_message(&format!("question-{checkpoint_turn_count}"))
                },
                completed(&removed_turn_id),
                RolloutItem::Compacted(latest_checkpoint),
            ];
            items.extend(rollback_counts.iter().map(|num_turns| {
                RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                    num_turns: *num_turns,
                }))
            }));
            let path = write_rollout(home.path(), thread_id, SessionSource::Cli, items);
            let store = indexed_store(home.path()).await;

            store
                .migrate_rollouts(apply_options())
                .await
                .expect("migrate rollback with an earlier checkpoint-only turn");

            let checkpoint = read_rollout(&path)
                .into_iter()
                .rev()
                .find_map(|line| match line.item {
                    RolloutItem::Compacted(item) => Some(item),
                    _ => None,
                })
                .expect("latest migrated checkpoint");
            assert_eq!(checkpoint.window_number, Some(2));
            assert_eq!(
                checkpoint.replacement_history,
                Some(vec![messages[0].clone().into()]),
                "with_message_ids={with_message_ids}, rollback_counts={rollback_counts:?}",
            );
            assert_eq!(
                checkpoint.guardian_history.map(|history| history.0),
                Some(
                    surviving_guardian
                        .into_iter()
                        .map(ResponseItemEnvelope::new)
                        .collect::<Vec<_>>()
                ),
                "with_message_ids={with_message_ids}, rollback_counts={rollback_counts:?}",
            );
        }
    }
}

#[tokio::test]
async fn migration_preserves_guardian_prefix_after_rollback_of_empty_model_checkpoint() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let mut surviving = input_response_message("user", "surviving question");
    let mut removed = input_response_message("user", "removed steer");
    surviving.set_turn_id_if_missing("shared-turn");
    removed.set_turn_id_if_missing("shared-turn");
    let tool_call = |call_id: &str| {
        let mut item = serde_json::from_value::<ResponseItem>(json!({
            "type": "function_call", "call_id": call_id,
            "name": "exec_command", "arguments": "{}"
        }))
        .expect("tool call fixture");
        item.set_turn_id_if_missing("shared-turn");
        item
    };
    let surviving_guardian = vec![surviving.clone(), tool_call("surviving-tool")];
    let guardian_items = surviving_guardian
        .iter()
        .cloned()
        .chain([removed, tool_call("removed-tool")])
        .collect::<Vec<_>>();
    let RolloutItem::Compacted(mut checkpoint) = compacted(Vec::new()) else {
        unreachable!("compacted helper creates a checkpoint");
    };
    // Token-budget eviction can empty model history without emptying Guardian history.
    checkpoint.guardian_history =
        Some(serde_json::from_value(json!(guardian_items)).expect("Guardian checkpoint fixture"));
    let mut items = vec![started("shared-turn")];
    items.extend(guardian_items.into_iter().map(rollout_response_item));
    items.extend([
        completed("shared-turn"),
        RolloutItem::Compacted(checkpoint),
        RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
            num_turns: 1,
        })),
    ]);
    let path = write_rollout(home.path(), thread_id, SessionSource::Cli, items);
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rollback with ID-less steers and empty model history");

    let checkpoint = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::Compacted(item) => Some(item),
            _ => None,
        })
        .expect("migrated checkpoint");
    assert_eq!(checkpoint.replacement_history, Some(Vec::new()));
    assert_eq!(
        checkpoint.guardian_history.map(|history| history.0),
        Some(
            surviving_guardian
                .into_iter()
                .map(ResponseItemEnvelope::new)
                .collect::<Vec<_>>()
        )
    );
}

#[test]
fn native_rollback_matches_idless_guardian_boundary_after_item_completed_pairing() {
    let thread_id = ThreadId::new();
    let mut surviving = input_response_message("user", "surviving question");
    let mut removed = input_response_message("user", "removed steer");
    surviving.set_turn_id_if_missing("shared-turn");
    removed.set_turn_id_if_missing("shared-turn");
    let tool_call = |call_id: &str| {
        let mut item = serde_json::from_value::<ResponseItem>(json!({
            "type": "function_call", "call_id": call_id,
            "name": "exec_command", "arguments": "{}"
        }))
        .expect("tool call fixture");
        item.set_turn_id_if_missing("shared-turn");
        item
    };
    let surviving_tool = tool_call("surviving-tool");
    let removed_tool = tool_call("removed-tool");
    let surviving_guardian = vec![surviving.clone(), surviving_tool.clone()];
    let RolloutItem::Compacted(mut checkpoint) = compacted(Vec::new()) else {
        unreachable!("compacted helper creates a checkpoint");
    };
    checkpoint.guardian_history = Some(
        serde_json::from_value(json!([
            surviving.clone(),
            surviving_tool,
            removed.clone(),
            removed_tool,
        ]))
        .expect("Guardian checkpoint fixture"),
    );
    // ItemCompleted supplies IDs after the raw responses, but Guardian retains the ID-less items.
    let lines = vec![
        started("shared-turn"),
        rollout_response_item(surviving),
        completed_user_message(
            thread_id,
            "shared-turn",
            "surviving-id",
            "surviving question",
        ),
        rollout_response_item(surviving_tool),
        rollout_response_item(removed),
        completed_user_message(thread_id, "shared-turn", "removed-id", "removed steer"),
        rollout_response_item(removed_tool),
        completed("shared-turn"),
        RolloutItem::Compacted(checkpoint),
        RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
            num_turns: 1,
        })),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, item)| RolloutLine {
        timestamp: TIMESTAMP.to_string(),
        ordinal: Some(index as u64),
        item,
    })
    .collect::<Vec<_>>();
    let checkpoint_index = lines
        .iter()
        .position(|line| matches!(line.item, RolloutItem::Compacted(_)))
        .expect("checkpoint index");
    let mut planner = super::rollback_plan::RollbackPlanner::new();
    for line in &lines {
        planner
            .observe_paginated(line)
            .expect("observe native paired response");
    }

    let line = planner
        .finish()
        .apply(checkpoint_index, lines[checkpoint_index].clone())
        .expect("rewrite checkpoint after native rollback")
        .expect("preserve checkpoint");
    let RolloutItem::Compacted(checkpoint) = line.item else {
        panic!("expected rewritten checkpoint");
    };
    assert_eq!(checkpoint.replacement_history, Some(Vec::new()));
    assert_eq!(
        checkpoint.guardian_history.map(|history| history.0),
        Some(
            surviving_guardian
                .into_iter()
                .map(ResponseItemEnvelope::new)
                .collect::<Vec<_>>()
        )
    );
}

#[tokio::test]
async fn migration_preserves_original_when_rollback_needs_elastic_retention() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let RolloutItem::Compacted(mut checkpoint) = compacted(vec![]) else {
        unreachable!()
    };
    checkpoint.retained_context = Some(codex_history::RetainedContext::new(Some(
        codex_history::MessageRetention {
            thread_id,
            policy: codex_protocol::protocol::GuardianRetentionPolicy {
                assistant_record_bytes: Some(32_000),
                user_record_bytes: Some(32_000),
            },
        },
    )));
    let items = vec![
        RolloutItem::Compacted(checkpoint),
        rollout_response_item(input_response_message("user", "temporary instruction")),
        RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
            num_turns: 1,
        })),
    ];
    let path = write_rollout(home.path(), thread_id, SessionSource::Cli, items);
    let original = fs::read(&path).expect("read original");
    let report = indexed_store(home.path())
        .await
        .migrate_rollouts(apply_options())
        .await
        .expect("report unsupported rollback");
    assert_eq!(report.outcomes.len(), 1);
    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Failed);
    assert!(
        report.outcomes[0]
            .message
            .as_deref()
            .is_some_and(|message| {
                message.contains("rollback history with Elastic Guardian retention")
            })
    );
    assert_eq!(fs::read(path).expect("read unmigrated history"), original);
}

#[tokio::test]
async fn migration_preserves_answers_before_a_rolled_back_steer() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let mut items = vec![started("shared-turn")];
    let mut answers = Vec::new();
    let RolloutItem::Compacted(mut checkpoint) = compacted(vec![
        input_response_message("user", "before-steer"),
        input_response_message("user", "after-steer"),
    ]) else {
        unreachable!()
    };
    checkpoint.retained_context = Some(Default::default());
    for call_id in ["before-steer", "after-steer"] {
        items.push(user_message(call_id));
        let mut call: ResponseItem = serde_json::from_value(json!({
            "type": "function_call", "call_id": call_id,
            "name": "request_user_input", "arguments": "{}"
        }))
        .expect("request_user_input call");
        call.set_turn_id_if_missing("shared-turn");
        items.push(rollout_response_item(call));
        let answer: codex_rollout::RetainedContextEvent = serde_json::from_value(json!({
            "type": "verified_answer", "turn_id": "shared-turn", "call_id": call_id,
            "questions": [{"question": "Publish?", "answer": "Only privately."}]
        }))
        .expect("verified answer");
        checkpoint
            .retained_context
            .as_mut()
            .expect("retained context")
            .record(&answer, &thread_context_ids());
        answers.push(answer);
    }
    // Delayed delivery must use the original call boundary, not the turn's latest steer.
    items.extend(answers.iter().cloned().map(RolloutItem::RetainedContext));
    items.push(completed("shared-turn"));
    items.push(RolloutItem::Compacted(checkpoint));
    items.push(RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
        ThreadRolledBackEvent { num_turns: 1 },
    )));
    let path = write_rollout(home.path(), thread_id, SessionSource::Cli, items);
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rollback of a steer");
    let migrated = read_rollout(&path);
    let events = migrated
        .iter()
        .filter_map(|line| match &line.item {
            RolloutItem::RetainedContext(event) => Some(event.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(events, answers[..1]);
    let checkpoint = migrated
        .iter()
        .find_map(|line| match &line.item {
            RolloutItem::Compacted(checkpoint) => checkpoint.retained_context.as_ref(),
            _ => None,
        })
        .expect("retained checkpoint");
    assert_eq!(
        checkpoint
            .verified_answers()
            .cloned()
            .map(
                |answer| codex_rollout::RetainedContextEvent::VerifiedAnswer {
                    answer,
                    acceptance_order: None,
                }
            )
            .collect::<Vec<_>>(),
        answers[..1]
    );
}

fn delivery(turn_id: &str, message_id: &str, text: &str, order: u64) -> RetainedContextEvent {
    serde_json::from_value(json!({
        "type": "delivered_assistant_message", "turn_id": turn_id,
        "message_id": message_id, "text": text, "complete": true,
        "acceptance_order": order
    }))
    .expect("nested delivery")
}

fn ordered_response(item: ResponseItem, order: u64) -> RolloutItem {
    let mut envelope = codex_rollout::ResponseItemEnvelope::new(item);
    envelope.metadata.get_or_insert_default().user_input_order = Some(order);
    RolloutItem::ResponseItem(envelope)
}

fn worker_communication(text: &str) -> InterAgentCommunication {
    InterAgentCommunication::new(
        AgentPath::root(),
        AgentPath::root().join("worker").expect("worker path"),
        Vec::new(),
        text.to_owned(),
        /*trigger_turn*/ true,
    )
}

async fn migrate_after_rollback(mut items: Vec<RolloutItem>) -> Vec<RolloutItem> {
    items.push(RolloutItem::EventMsg(EventMsg::ThreadRolledBack(
        ThreadRolledBackEvent { num_turns: 1 },
    )));
    let home = TempDir::new().expect("create Codex home");
    let path = write_rollout(home.path(), ThreadId::new(), SessionSource::Cli, items);
    indexed_store(home.path())
        .await
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rollout after rollback");
    read_rollout(&path)
        .into_iter()
        .map(|line| line.item)
        .collect()
}

fn retained_deliveries(items: &[RolloutItem]) -> Vec<&RetainedContextEvent> {
    items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::RetainedContext(
                event @ RetainedContextEvent::DeliveredAssistantMessage { .. },
            ) => Some(event),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn migration_rolls_back_nested_deliveries_by_acceptance_order() {
    let [initial, steer] = ["initial", "steer"].map(|text| {
        let mut item = input_response_message("user", text);
        item.set_turn_id_if_missing("shared-turn");
        item
    });
    let deliveries = [("exec:0", "first", 1), ("exec:1", "second", 3)]
        .map(|(message_id, text, order)| delivery("shared-turn", message_id, text, order));
    let RolloutItem::Compacted(mut checkpoint) = compacted(vec![initial.clone(), steer.clone()])
    else {
        unreachable!("compacted helper creates a checkpoint");
    };
    let context = checkpoint.retained_context.insert(Default::default());
    for (text, order) in [("initial", 0), ("steer", 2)] {
        context.record_user_message(
            serde_json::from_value(json!({
                "turn_id": "shared-turn", "message_id": text, "text": text, "complete": true
            }))
            .expect("retained instruction"),
            codex_rollout::RetainedInputSource::Local(Some(order)),
            &thread_context_ids(),
        );
    }
    context.record(&deliveries[0], &thread_context_ids());
    let first_retained_message =
        serde_json::to_value(&*context).expect("retained context")["assistant_messages"][0].clone();
    context.record(&deliveries[1], &thread_context_ids());
    let outer_call = serde_json::from_value(json!({
        "type": "function_call", "call_id": "exec", "name": "exec", "arguments": "{}"
    }))
    .expect("outer code-mode call");
    let migrated = migrate_after_rollback(vec![
        started("shared-turn"),
        ordered_response(initial, /*order*/ 0),
        user_message("initial"),
        rollout_response_item(outer_call),
        RolloutItem::RetainedContext(deliveries[1].clone()),
        ordered_response(steer, /*order*/ 2),
        user_message("steer"),
        RolloutItem::RetainedContext(deliveries[0].clone()),
        completed("shared-turn"),
        started("compaction-turn"),
        RolloutItem::Compacted(checkpoint),
        completed("compaction-turn"),
    ])
    .await;
    let retained = migrated.iter().find_map(|item| match item {
        RolloutItem::Compacted(checkpoint) => checkpoint.retained_context.as_ref(),
        _ => None,
    });
    assert_eq!(retained_deliveries(&migrated), [&deliveries[0]]);
    assert_eq!(
        serde_json::to_value(retained.expect("retained checkpoint")).expect("retained context")["assistant_messages"],
        json!([first_retained_message])
    );
}

#[tokio::test]
async fn migration_keeps_delivery_before_newer_unsequenced_communication() {
    let mut initial = input_response_message("user", "initial");
    initial.set_turn_id_if_missing("root-turn");
    let delivery = delivery("root-turn", "exec:0", "May I publish?", /*order*/ 1);
    let migrated = migrate_after_rollback(vec![
        started("root-turn"),
        ordered_response(initial, /*order*/ 0),
        user_message("initial"),
        RolloutItem::InterAgentCommunication(worker_communication("later communication")),
        RolloutItem::RetainedContext(delivery.clone()),
    ])
    .await;
    assert_eq!(retained_deliveries(&migrated), [&delivery]);
}

#[tokio::test]
async fn migration_removes_delivery_from_rolled_back_communication_turn() {
    for encoding in [
        "standalone",
        "unsequenced pair",
        "sequenced pair",
        "sequenced same turn",
    ] {
        let communication = worker_communication("start communication turn");
        let mut items = vec![
            started("root-turn"),
            ordered_response(input_response_message("user", "initial"), /*order*/ 0),
            user_message("initial"),
        ];
        let delivery_turn = if encoding == "sequenced same turn" {
            "root-turn"
        } else {
            items.extend([completed("root-turn"), started("communication-turn")]);
            "communication-turn"
        };
        if encoding == "standalone" {
            items.push(RolloutItem::InterAgentCommunication(communication));
        } else {
            let response = communication.to_model_input_item();
            let response = if encoding.starts_with("sequenced") {
                ordered_response(response, /*order*/ 1)
            } else {
                rollout_response_item(response)
            };
            items.extend([
                RolloutItem::InterAgentCommunicationMetadata { trigger_turn: true },
                response,
            ]);
        }
        let delivery = delivery(delivery_turn, "exec:0", "May I publish?", /*order*/ 2);
        items.extend([
            RolloutItem::RetainedContext(delivery),
            completed(delivery_turn),
        ]);
        assert!(
            retained_deliveries(&migrate_after_rollback(items).await).is_empty(),
            "{encoding}"
        );
    }
}

#[tokio::test]
async fn migration_removes_delivery_with_only_legacy_unsequenced_instruction() {
    let delivery = delivery("legacy-turn", "exec:0", "May I publish?", /*order*/ 1);
    let migrated = migrate_after_rollback(vec![
        started("legacy-turn"),
        rollout_response_item(input_response_message("user", "legacy instruction")),
        user_message("legacy instruction"),
        RolloutItem::RetainedContext(delivery),
    ])
    .await;
    assert!(retained_deliveries(&migrated).is_empty());
}

#[tokio::test]
async fn migration_keeps_downgraded_delivery_before_later_same_turn_steer() {
    let delivery = delivery("shared-turn", "exec:0", "May I publish?", /*order*/ 1);
    let mut legacy_wire = serde_json::to_value(RolloutItem::RetainedContext(delivery))
        .expect("compatible response-item encoding");
    // Older readers preserve the assistant response but drop this new metadata field.
    legacy_wire["metadata"]
        .as_object_mut()
        .expect("response-item metadata")
        .remove("delivered_assistant_message");
    let old_read: RolloutItem = serde_json::from_value(legacy_wire).expect("older response item");
    assert!(matches!(old_read, RolloutItem::ResponseItem(_)));
    let [initial, steer] = ["initial", "steer"].map(|text| {
        let mut item = input_response_message("user", text);
        item.set_turn_id_if_missing("shared-turn");
        item
    });
    let migrated = migrate_after_rollback(vec![
        started("shared-turn"),
        ordered_response(initial, /*order*/ 0),
        user_message("initial"),
        old_read,
        ordered_response(steer, /*order*/ 2),
        user_message("steer"),
    ])
    .await;
    assert!(migrated.into_iter().any(|item| matches!(item,
        RolloutItem::ResponseItem(envelope)
            if matches!(&envelope.item, ResponseItem::Message { role, content, .. }
                if role == "assistant"
                    && matches!(content.as_slice(), [ContentItem::OutputText { text , .. }]
                        if text == "May I publish?"))
    )));
}

#[tokio::test]
async fn migration_preserves_reverse_replay_anchor_after_pre_compaction_rollback() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            rollout_response_item(input_response_message("user", "remove question")),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            compacted(vec![input_response_message("user", "old question")]),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate pre-compaction rollback");

    let replacement_history = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::Compacted(item) => item.replacement_history,
            _ => None,
        })
        .expect("retained compaction");
    assert!(replacement_history.is_empty());
}

#[tokio::test]
async fn migration_does_not_count_session_end_input_in_checkpoint_rollback() {
    let first = input_response_message("user", "first turn");
    let tail = input_response_message(
        "user",
        "<environment_context>saved speech</environment_context>",
    );
    let next = input_response_message("user", "next turn");
    let mut saved_tail = codex_rollout::ResponseItemEnvelope::new(tail.clone());
    saved_tail
        .metadata
        .get_or_insert_default()
        .realtime_session_end_input = true;

    let migrated = migrate_after_rollback(vec![
        rollout_response_item(first.clone()),
        RolloutItem::ResponseItem(saved_tail.clone()),
        rollout_response_item(next.clone()),
    ])
    .await;
    assert!(migrated.iter().any(|item| {
        matches!(item, RolloutItem::ResponseItem(response) if response == &saved_tail)
    }));

    for (before_checkpoint, after_checkpoint, expected) in [
        (
            vec![rollout_response_item(first.clone())],
            Vec::new(),
            Vec::new(),
        ),
        (
            vec![rollout_response_item(first.clone())],
            vec![
                started("next-turn"),
                rollout_response_item(next.clone()),
                completed("next-turn"),
            ],
            vec![first.clone(), tail],
        ),
    ] {
        let mut checkpoint = compacted(Vec::new());
        let RolloutItem::Compacted(item) = &mut checkpoint else {
            unreachable!();
        };
        item.replacement_history = Some(vec![first.clone().into(), saved_tail.clone()]);
        let migrated = migrate_after_rollback(
            before_checkpoint
                .into_iter()
                .chain([checkpoint])
                .chain(after_checkpoint)
                .collect(),
        )
        .await;
        let replacement = migrated
            .into_iter()
            .find_map(|item| match item {
                RolloutItem::Compacted(item) => item.replacement_history,
                _ => None,
            })
            .expect("surviving checkpoint");
        assert_eq!(
            replacement
                .into_iter()
                .map(codex_rollout::ResponseItemEnvelope::into_item)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test]
async fn migration_preserves_same_turn_evidence_across_rollback_checkpoints() {
    assert_migrated_evidence_order(/*steer_order*/ None).await;
}

#[tokio::test]
async fn migration_removes_answers_accepted_after_a_queued_steer() {
    assert_migrated_evidence_order(Some(1)).await;
}

async fn assert_migrated_evidence_order(steer_order: Option<u64>) {
    const INITIAL: &str = "Never publish publicly.";
    const STEER: &str = "Also inspect the README.";
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let [initial, steer] =
        [("initial", INITIAL), ("steer", STEER)].map(|(id, text)| ResponseItem::Message {
            status: None,
            encrypted_content: None,
            id: Some(ResponseItemId::with_suffix("msg", id)),
            role: "user".to_owned(),
            content: vec![ContentItem::InputText {
                text: text.to_owned(),
            }],
            phase: None,
            internal_chat_message_metadata_passthrough: Some(
                InternalChatMessageMetadataPassthrough {
                    turn_id: Some("shared-turn".to_owned()),
                    content_item_kinds: Some(vec![ContentItemKind("user.text".to_owned())]),
                    ..Default::default()
                },
            ),
        });
    let RolloutItem::Compacted(mut checkpoint) = compacted(vec![initial.clone(), steer.clone()])
    else {
        unreachable!("compacted helper creates a checkpoint");
    };
    let retained = json!({
        "user_messages": [
            {"order": 0, "turn_id": "shared-turn", "message_id": "msg_initial", "text": INITIAL, "complete": true},
            {"order": steer_order.unwrap_or(2), "turn_id": "shared-turn", "message_id": "msg_steer", "text": STEER, "complete": true}
        ],
        "verified_answers": [
            {"order": if steer_order.is_some() { 2 } else { 1 }, "turn_id": "shared-turn", "call_id": "before", "questions": [{"question": "Publish?", "answer": "Only privately."}]},
            {"order": 3, "turn_id": "shared-turn", "call_id": "after", "questions": [{"question": "Publish the README?", "answer": "Do not publish it."}]}
        ],
        "incomplete": false, "user_messages_incomplete": false, "next_order": 4,
        "assistant_messages": [], "assistant_messages_incomplete": true
    });
    checkpoint.retained_context =
        Some(serde_json::from_value(retained.clone()).expect("retained fixture"));
    let answers = checkpoint
        .retained_context
        .as_ref()
        .expect("retained checkpoint")
        .verified_answers()
        .cloned()
        .map(|answer| {
            let acceptance_order =
                steer_order.map(|_| if answer.call_id == "before" { 2 } else { 3 });
            codex_rollout::RetainedContextEvent::VerifiedAnswer {
                answer,
                acceptance_order,
            }
        })
        .collect::<Vec<_>>();
    let mut before_retained = retained.clone();
    before_retained["user_messages"]
        .as_array_mut()
        .expect("user messages")
        .truncate(/*len*/ 1);
    before_retained["verified_answers"]
        .as_array_mut()
        .expect("verified answers")
        .truncate(/*len*/ 1);
    before_retained["next_order"] = json!(if steer_order.is_some() { 3 } else { 2 });
    let remaining_answers = usize::from(steer_order.is_none());
    let mut expected = retained;
    expected["user_messages"]
        .as_array_mut()
        .expect("user messages")
        .truncate(/*len*/ 1);
    expected["verified_answers"]
        .as_array_mut()
        .expect("verified answers")
        .truncate(remaining_answers);
    let mut before_expected = expected.clone();
    before_expected["next_order"] = before_retained["next_order"].clone();
    let mut before_steer = checkpoint.clone();
    before_steer.replacement_history = Some(vec![initial.clone().into()]);
    before_steer.retained_context =
        Some(serde_json::from_value(before_retained).expect("pre-steer checkpoint"));
    let mut after_rollback = before_steer.clone();
    after_rollback.retained_context =
        Some(serde_json::from_value(expected.clone()).expect("post-rollback checkpoint"));
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("shared-turn"),
            rollout_response_item(initial.clone()),
            user_message(INITIAL),
            RolloutItem::RetainedContext(answers[0].clone()),
            RolloutItem::ResponseItem(codex_rollout::ResponseItemEnvelope {
                item: serde_json::from_value(json!({
                    "type": "message", "id": "late-assistant", "role": "assistant",
                    "content": [{"type": "output_text", "text": "Late assistant question?"}],
                    "internal_chat_message_metadata_passthrough": {"turn_id": "shared-turn"}
                }))
                .expect("assistant message"),
                metadata: Some(
                    serde_json::from_value(json!({"user_input_order": 2}))
                        .expect("assistant order"),
                ),
            }),
            RolloutItem::Compacted(before_steer),
            RolloutItem::ResponseItem(codex_rollout::ResponseItemEnvelope {
                item: steer,
                metadata: steer_order.map(|order| {
                    serde_json::from_value(json!({
                        "user_input_order": order
                    }))
                    .expect("acceptance metadata")
                }),
            }),
            user_message(STEER),
            RolloutItem::RetainedContext(answers[1].clone()),
            completed("shared-turn"),
            started("compaction-turn"),
            RolloutItem::Compacted(checkpoint),
            completed("compaction-turn"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            // This checkpoint already contains the correct live rollback result.
            started("post-rollback-compaction"),
            RolloutItem::Compacted(after_rollback),
            completed("post-rollback-compaction"),
        ],
    );
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate same-turn rollback");
    let migrated = read_rollout(&path);
    assert_eq!(
        migrated.iter().any(|line| matches!(&line.item,
            RolloutItem::ResponseItem(envelope)
                if envelope.item.id().is_some_and(|id| id.as_str() == "late-assistant")
        )),
        steer_order.is_none()
    );
    let checkpoints = migrated
        .iter()
        .filter_map(|line| match &line.item {
            RolloutItem::Compacted(item) => Some(item),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        checkpoints
            .iter()
            .map(
                |checkpoint| serde_json::to_value(&checkpoint.retained_context)
                    .expect("retained context")
            )
            .collect::<Vec<_>>(),
        vec![before_expected, expected.clone(), expected]
    );
    assert_eq!(
        checkpoints
            .last()
            .expect("latest checkpoint")
            .replacement_history,
        Some(vec![initial.into()])
    );
    assert_eq!(
        migrated
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::RetainedContext(event) => Some(event),
                _ => None,
            })
            .collect::<Vec<_>>(),
        answers[..remaining_answers]
    );
}

#[tokio::test]
async fn migration_rollback_does_not_count_synthetic_compaction_summaries() {
    let summary_prefix = concat!(
        "Another language model started to solve this problem and produced a summary of its ",
        "thinking process. You also have access to the state of the tools that were used by that ",
        "language model. Use this to build on the work that has already been done and avoid ",
        "duplicating work. Here is the summary produced by the other language model, use the ",
        "information in this summary to assist with your own analysis:",
    );
    let summary = input_response_message("user", &format!("{summary_prefix}\nSaved summary."));
    // The same prefix without its required newline is still a real user message.
    for question in ["remove question", summary_prefix] {
        let migrated = migrate_after_rollback(vec![
            started("remove"),
            user_message(question),
            completed("remove"),
            started("compaction"),
            compacted(vec![
                input_response_message("user", question),
                summary.clone(),
            ]),
            completed("compaction"),
        ])
        .await;
        let replacement_history = migrated
            .into_iter()
            .find_map(|item| match item {
                RolloutItem::Compacted(checkpoint) => checkpoint.replacement_history,
                _ => None,
            })
            .expect("retained compaction checkpoint");
        assert_eq!(replacement_history, Vec::new());
    }
}

#[tokio::test]
async fn migration_keeps_empty_replay_anchor_from_rolled_back_turn() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("keep"),
            user_message("keep question"),
            completed("keep"),
            started("remove"),
            user_message("remove question"),
            compacted(vec![input_response_message("user", "old question")]),
            completed("remove"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            started("replacement"),
            user_message("replacement question"),
            completed("replacement"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate rolled-back replay anchor");

    let replacement_history = read_rollout(&path)
        .into_iter()
        .find_map(|line| match line.item {
            RolloutItem::Compacted(item) => item.replacement_history,
            _ => None,
        })
        .expect("retained compaction");
    assert!(replacement_history.is_empty());
}

#[tokio::test]
async fn migration_uses_turn_context_to_select_reverse_replay_anchor() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("keep"),
            user_message("keep question"),
            compacted(vec![input_response_message("user", "keep question")]),
            completed("keep"),
            started("remove"),
            user_message("remove question"),
            serde_json::from_value(json!({
                "type": "event_msg",
                "payload": {
                    "type": "turn_aborted",
                    "turn_id": "other",
                    "reason": "interrupted"
                }
            }))
            .expect("build mismatched turn abort"),
            serde_json::from_value(json!({
                "type": "turn_context",
                "payload": {
                    "turn_id": "remove",
                    "cwd": home.path(),
                    "approval_policy": "never",
                    "sandbox_policy": {"type": "read-only"},
                    "model": "test-model",
                    "summary": "auto"
                }
            }))
            .expect("build turn context"),
            compacted(vec![input_response_message("user", "remove question")]),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            started("replacement"),
            user_message("replacement question"),
            completed("replacement"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate turn-context replay anchor");

    let replacement_histories = read_rollout(&path)
        .into_iter()
        .filter_map(|line| match line.item {
            RolloutItem::Compacted(item) => item.replacement_history.map(|items| {
                items
                    .into_iter()
                    .map(codex_rollout::ResponseItemEnvelope::into_item)
                    .collect::<Vec<_>>()
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        replacement_histories,
        vec![vec![input_response_message("user", "keep question")]]
    );
}

#[tokio::test]
async fn migration_applies_cumulative_and_overflowing_rollbacks() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            started("first"),
            user_message("first question"),
            completed("first"),
            started("second"),
            user_message("second question"),
            completed("second"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 1,
            })),
            started("third"),
            user_message("third question"),
            completed("third"),
            RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                num_turns: 99,
            })),
            user_message("replacement question"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate cumulative rollbacks");

    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read cumulative rollback turns");
    assert_eq!(turns.turns.len(), 1);
    assert!(!read_rollout(&path).iter().any(|line| matches!(
        line.item,
        RolloutItem::EventMsg {
            event: EventMsg::ThreadRolledBack(_),
            ..
        }
    )));
}

#[tokio::test]
async fn migration_drops_copied_user_fork_metadata_without_creating_a_history_base() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let parent_id = ThreadId::new();
    let copied_metadata = SessionMeta {
        session_id: parent_id.into(),
        id: parent_id,
        timestamp: TIMESTAMP.to_string(),
        cwd: home.path().to_path_buf(),
        source: SessionSource::Cli,
        ..SessionMeta::default()
    };
    let copied_response =
        rollout_response_item(input_response_message("user", "copied parent history"));
    let path = write_rollout_with_fork(
        home.path(),
        thread_id,
        SessionSource::Cli,
        Some(parent_id),
        vec![
            RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: copied_metadata,
                git: None,
            })),
            copied_response,
            user_message("child question"),
            agent_message("child answer"),
        ],
    );
    let expected_responses = read_rollout(&path)
        .into_iter()
        .filter_map(|line| match line.item {
            RolloutItem::ResponseItem(item) => {
                Some(serde_json::to_value(item.item).expect("serialize copied response"))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate copied user fork");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    let lines = read_rollout(&path);
    assert!(matches!(
        &lines[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.id == thread_id
                && metadata.meta.forked_from_id == Some(parent_id)
                && metadata.meta.history_mode == ThreadHistoryMode::Paginated
                && metadata.meta.history_base.is_none()
    ));
    assert_eq!(
        lines
            .iter()
            .filter(|line| matches!(line.item, RolloutItem::SessionMeta(_)))
            .count(),
        1
    );
    assert_eq!(
        lines
            .into_iter()
            .filter_map(|line| match line.item {
                RolloutItem::ResponseItem(item) => {
                    Some(serde_json::to_value(item.item).expect("serialize migrated response"))
                }
                _ => None,
            })
            .collect::<Vec<_>>(),
        expected_responses
    );
}

#[tokio::test]
async fn migration_uses_indexed_promotion_without_rewriting_worker_source() {
    for indexed_source in [Some(SessionSource::Cli), Some(SessionSource::Unknown), None] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let original_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: ThreadId::new(),
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: None,
        });
        let path = write_rollout(
            home.path(),
            thread_id,
            original_source.clone(),
            bounded_subagent_items(home.path()),
        );
        let promoted = indexed_source == Some(SessionSource::Cli);
        if indexed_source.is_none() {
            let source_lines = read_rollout(&path);
            let RolloutItem::SessionMeta(metadata) = &source_lines[0].item else {
                panic!("source rollout should start with session metadata");
            };
            assert_eq!(
                super::session_metadata::current_sources(&metadata.meta, None),
                (original_source.clone(), None)
            );
            let unindexed = LocalThreadStore::new(test_config(home.path()), None);
            let dry_run = unindexed
                .migrate_rollouts(RolloutMigrationOptions::default())
                .await
                .expect("measure source without indexed metadata");
            assert_eq!(
                dry_run.outcomes[0].status,
                RolloutMigrationStatus::Eligible,
                "{:?}",
                dry_run.outcomes[0]
            );
            assert!(dry_run.outcomes[0].manifest.is_some());
        }
        // Apply verifies the SQLite projection; missing-index source selection is covered above.
        let store = indexed_store(home.path()).await;
        if let Some(source) = indexed_source {
            store
                .update_thread_metadata(UpdateThreadMetadataParams {
                    thread_id,
                    patch: ThreadMetadataPatch {
                        source: Some(source),
                        thread_source: Some(None),
                        ..Default::default()
                    },
                    include_archived: false,
                })
                .await
                .expect("update indexed ownership without replacing rollout metadata");
        }
        let dry_run = store
            .migrate_rollouts(RolloutMigrationOptions::default())
            .await
            .expect("measure migration under current ownership");
        let manifest = dry_run.outcomes[0]
            .manifest
            .as_ref()
            .unwrap_or_else(|| panic!("missing manifest: {:?}", dry_run.outcomes[0]));
        let report = store
            .migrate_rollouts(apply_options())
            .await
            .expect("migrate under current ownership");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "{:?}",
            report.outcomes[0]
        );
        let lines = read_rollout(&path);
        let RolloutItem::SessionMeta(metadata) = &lines[0].item else {
            panic!("migrated rollout should start with session metadata");
        };
        assert_eq!(metadata.meta.source, original_source);
        if promoted {
            let indexed = store
                .state_db
                .as_ref()
                .expect("indexed promotion")
                .get_thread(thread_id)
                .await
                .expect("read promoted metadata")
                .expect("promoted thread");
            assert_eq!(
                crate::local::read_thread::parse_session_source(&indexed.source),
                SessionSource::Cli
            );
        }
        assert_eq!(
            metadata.meta.subagent_history_start_ordinal,
            (!promoted).then_some(lines.len() as u64)
        );
        assert_eq!(
            lines.iter().any(|line| matches!(
                &line.item,
                RolloutItem::Compacted(checkpoint)
                    if checkpoint.message.contains("superseded checkpoint")
            )),
            promoted,
            "only an indexed promotion makes the copied prefix ordinary history"
        );
        assert_manifest_target_matches_published_rollout(&manifest.targets[0], path.as_path());
    }
}

#[tokio::test]
async fn migration_selects_current_source_retained_context_for_older_readers() {
    for promoted in [false, true] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let mut inherited = codex_rollout::ResponseItemEnvelope::new(input_response_message(
            "user",
            "Keep the project private.",
        ));
        inherited.item.set_turn_id_if_missing("parent-turn");
        inherited.metadata = Some(codex_history::CodexHarnessMetadata {
            inherited_user_message: true,
            ..Default::default()
        });
        let mut temporary = codex_rollout::ResponseItemEnvelope::new(input_response_message(
            "user",
            "Temporary local instruction.",
        ));
        temporary.item.set_turn_id_if_missing("temporary-turn");
        temporary.metadata = Some(codex_history::CodexHarnessMetadata {
            user_input_order: Some(0),
            ..Default::default()
        });
        let RolloutItem::Compacted(mut checkpoint) = compacted(Vec::new()) else {
            unreachable!()
        };
        checkpoint.replacement_history = Some(vec![inherited.clone()]);
        checkpoint.retained_context = Some(Default::default());
        checkpoint.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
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
        let path = write_rollout(
            home.path(),
            thread_id,
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: ThreadId::new(),
                depth: 1,
                agent_path: None,
                agent_nickname: None,
                agent_role: None,
            }),
            vec![
                started("parent-turn"),
                RolloutItem::ResponseItem(inherited.clone()),
                RolloutItem::Compacted(checkpoint),
                completed("parent-turn"),
                started("temporary-turn"),
                RolloutItem::ResponseItem(temporary.clone()),
                completed("temporary-turn"),
                RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                    num_turns: 1,
                })),
            ],
        );
        let store = indexed_store(home.path()).await;
        if promoted {
            store
                .update_thread_metadata(UpdateThreadMetadataParams {
                    thread_id,
                    patch: ThreadMetadataPatch {
                        source: Some(SessionSource::Cli),
                        thread_source: Some(None),
                        ..Default::default()
                    },
                    include_archived: false,
                })
                .await
                .expect("promote indexed source");
        }
        let dry_run = store
            .migrate_rollouts(RolloutMigrationOptions::default())
            .await
            .expect("measure promoted retained checkpoint");
        let manifest = dry_run.outcomes[0]
            .manifest
            .as_ref()
            .unwrap_or_else(|| panic!("missing manifest: {:?}", dry_run.outcomes[0]));
        let report = store
            .migrate_rollouts(apply_options())
            .await
            .expect("migrate promoted retained checkpoint");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "{:?}",
            report.outcomes[0]
        );
        let selected_path = &report.outcomes[0].rollout_path;
        assert_ne!(selected_path, &path);
        assert!(manifest.sources_retained_after_apply);
        let migrated = read_rollout(selected_path);
        let retained = migrated
            .iter()
            .rev()
            .find_map(|line| match &line.item {
                RolloutItem::Compacted(checkpoint) => checkpoint.retained_context.as_ref(),
                _ => None,
            })
            .expect("main retained state remains usable by older readers");
        let mut expected = codex_rollout::RetainedContext::default();
        if promoted {
            codex_rollout::record_user_authorization(
                &mut expected,
                &inherited.item,
                inherited.metadata.as_ref(),
                codex_rollout::UserMessageSource::Checkpoint,
                &thread_context_ids(),
            );
        }
        codex_rollout::record_user_authorization(
            &mut expected,
            &temporary.item,
            temporary.metadata.as_ref(),
            codex_rollout::UserMessageSource::Original,
            &thread_context_ids(),
        );
        expected.rollback(
            &["temporary-turn"],
            None,
            codex_rollout::RetainedInputSource::Local(Some(0)),
        );
        assert_eq!(retained, &expected);
        assert_manifest_target_matches_published_rollout(&manifest.targets[0], selected_path);
    }
}

#[tokio::test]
async fn migration_preserves_post_completion_compaction_turn_after_rollback() {
    for promoted in [false, true] {
        let home = TempDir::new().expect("create Codex home");
        let thread_id = ThreadId::new();
        let mut inherited = codex_rollout::ResponseItemEnvelope::new(input_response_message(
            "user",
            "Keep the project private.",
        ));
        inherited.item.set_turn_id_if_missing("parent-turn");
        inherited.metadata = Some(codex_history::CodexHarnessMetadata {
            inherited_user_message: true,
            ..Default::default()
        });
        let mut temporary = codex_rollout::ResponseItemEnvelope::new(input_response_message(
            "user",
            "Temporary local instruction.",
        ));
        temporary.item.set_turn_id_if_missing("temporary-turn");
        temporary.metadata = Some(codex_history::CodexHarnessMetadata {
            user_input_order: Some(0),
            ..Default::default()
        });
        let RolloutItem::Compacted(mut checkpoint) = compacted(Vec::new()) else {
            unreachable!()
        };
        checkpoint.replacement_history = Some(vec![inherited.clone()]);
        checkpoint.retained_context = Some(Default::default());
        checkpoint.resume_metadata = Some(codex_rollout::CompactionResumeMetadata {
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
        let original_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id: ThreadId::new(),
            depth: 1,
            agent_path: None,
            agent_nickname: None,
            agent_role: None,
        });
        let path = write_rollout(
            home.path(),
            thread_id,
            original_source.clone(),
            vec![
                started("parent-turn"),
                RolloutItem::ResponseItem(inherited.clone()),
                completed("parent-turn"),
                RolloutItem::Compacted(checkpoint),
                started("temporary-turn"),
                RolloutItem::ResponseItem(temporary.clone()),
                completed("temporary-turn"),
                RolloutItem::EventMsg(EventMsg::ThreadRolledBack(ThreadRolledBackEvent {
                    num_turns: 1,
                })),
            ],
        );
        let source_bytes = fs::read(&path).expect("original source bytes");
        let source_items = read_rollout(&path)
            .into_iter()
            .map(|line| line.item)
            .collect::<Vec<_>>();
        let turns = build_turns_from_rollout_items(&source_items);
        assert_eq!(
            turns
                .iter()
                .map(|turn| turn.id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent-turn", "rollout-4"]
        );
        let store = indexed_store(home.path()).await;
        if promoted {
            store
                .update_thread_metadata(UpdateThreadMetadataParams {
                    thread_id,
                    patch: ThreadMetadataPatch {
                        source: Some(SessionSource::Cli),
                        thread_source: Some(None),
                        ..Default::default()
                    },
                    include_archived: false,
                })
                .await
                .expect("promote indexed source");
        }
        let dry_run = store
            .migrate_rollouts(RolloutMigrationOptions::default())
            .await
            .expect("measure original-order migration");
        assert_eq!(
            dry_run.outcomes[0].status,
            RolloutMigrationStatus::Eligible,
            "{:?}",
            dry_run.outcomes[0]
        );
        let manifest = dry_run.outcomes[0]
            .manifest
            .as_ref()
            .expect("successful dry-run manifest");
        let report = store
            .migrate_rollouts(apply_options())
            .await
            .expect("migrate original-order checkpoint");
        assert_eq!(
            report.outcomes[0].status,
            RolloutMigrationStatus::Migrated,
            "{:?}",
            report.outcomes[0]
        );
        let selected_path = &report.outcomes[0].rollout_path;
        let migrated = read_rollout(selected_path);
        let RolloutItem::SessionMeta(metadata) = &migrated[0].item else {
            panic!("migrated session metadata");
        };
        assert_eq!(metadata.meta.source, original_source);
        let mut native = codex_app_server_protocol::ThreadHistoryBuilder::new();
        for line in &migrated {
            native.handle_paginated_rollout_item(&line.item);
        }
        assert_eq!(native.finish(), turns);

        let full = list_active_summary_turns(&store, thread_id).await;
        assert_eq!(full.turns.len(), turns.len());
        for (stored, original) in full.turns.iter().zip(&turns) {
            assert_eq!(stored.turn_id, original.id);
            assert!(stored.items.is_empty());
            assert!(original.items.is_empty());
            assert_eq!(stored.status, crate::StoredTurnStatus::Completed);
            assert_eq!(
                original.status,
                codex_app_server_protocol::TurnStatus::Completed
            );
            assert!(stored.error.is_none());
            assert!(original.error.is_none());
            assert_eq!(stored.started_at, original.started_at);
            assert_eq!(stored.completed_at, original.completed_at);
            assert_eq!(stored.duration_ms, original.duration_ms);
        }
        let mut paged = Vec::new();
        let mut cursor = None;
        loop {
            let page = store
                .list_turns(ListTurnsParams {
                    thread_id,
                    include_archived: false,
                    cursor,
                    page_size: 1,
                    sort_direction: SortDirection::Asc,
                    items_view: StoredTurnItemsView::Summary,
                })
                .await
                .expect("read one projected turn");
            paged.extend(page.turns);
            let Some(next) = page.next_cursor else {
                break;
            };
            cursor = Some(next);
        }
        assert_eq!(
            serde_json::to_value(paged).expect("paged turns"),
            serde_json::to_value(&full.turns).expect("full turns")
        );
        let retained = migrated
            .iter()
            .rev()
            .find_map(|line| match &line.item {
                RolloutItem::Compacted(checkpoint) => checkpoint.retained_context.as_ref(),
                _ => None,
            })
            .expect("current-source retained state");
        let mut expected = codex_rollout::RetainedContext::default();
        if promoted {
            codex_rollout::record_user_authorization(
                &mut expected,
                &inherited.item,
                inherited.metadata.as_ref(),
                codex_rollout::UserMessageSource::Checkpoint,
                &thread_context_ids(),
            );
        }
        codex_rollout::record_user_authorization(
            &mut expected,
            &temporary.item,
            temporary.metadata.as_ref(),
            codex_rollout::UserMessageSource::Original,
            &thread_context_ids(),
        );
        expected.rollback(
            &["temporary-turn"],
            None,
            codex_rollout::RetainedInputSource::Local(Some(0)),
        );
        assert_eq!(retained, &expected);
        assert_manifest_target_matches_published_rollout(&manifest.targets[0], selected_path);
        assert_eq!(fs::read(&path).expect("unchanged source"), source_bytes);
        assert_no_migration_artifacts(home.path(), &path, thread_id).await;
    }
}

#[tokio::test]
async fn migration_compacts_subagent_prefix_and_does_not_project_it() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::SubAgent(SubAgentSource::Other("test".to_string())),
        vec![
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: "superseded checkpoint".repeat(1024),
                replacement_history: Some(Vec::new()),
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
            })),
            RolloutItem::Compacted(Box::new(CompactedItem {
                message: "latest checkpoint".to_string(),
                replacement_history: Some(vec![
                    ResponseItem::Message {
                        encrypted_content: None,
                        status: None,
                        id: None,
                        role: "user".to_string(),
                        content: vec![ContentItem::InputText {
                            text: "latest compacted context".to_string(),
                        }],
                        phase: None,
                        internal_chat_message_metadata_passthrough: None,
                    }
                    .into(),
                ]),
                retained_context: None,
                retained_context_replay: None,
                guardian_history: None,
                mcp_resource_origins: None,
                window_number: Some(2),
                first_window_id: None,
                previous_window_id: None,
                window_id: None,
                compaction_response_id: None,
                latest_token_usage_record: None,
                resume_metadata: None,
                segment_state_checkpoint: None,
            })),
            started("child-turn"),
            RolloutItem::TurnContext(TurnContextItem {
                turn_id: Some("child-turn".to_string()),
                root_turn_id: None,
                direct_only_tool_namespaces: None,
                disabled_plugin_ids: None,
                cwd: serde_json::from_value(json!(home.path())).expect("absolute cwd"),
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
            }),
            user_message("child question"),
            agent_message("child answer"),
            completed("child-turn"),
        ],
    );
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open legacy subagent rollout"),
        "{{not valid rollout json"
    )
    .expect("append malformed record");
    let store = indexed_store(home.path()).await;

    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("dry-run bounded subagent migration");
    let manifest = dry_run.outcomes[0]
        .manifest
        .as_ref()
        .expect("bounded subagent manifest")
        .clone();
    assert!(!manifest.sources_retained_after_apply);
    assert_no_migration_artifacts(home.path(), path.as_path(), thread_id).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate legacy subagent");

    let lines = read_rollout(&path);
    let RolloutItem::SessionMeta(metadata) = &lines[0].item else {
        panic!("migrated rollout should start with session metadata");
    };
    assert_eq!(
        metadata.meta.subagent_history_start_ordinal,
        Some(lines.len() as u64)
    );
    assert!(
        !fs::read_to_string(&path)
            .expect("read migrated rollout")
            .contains("superseded checkpoint")
    );
    assert_manifest_target_matches_published_rollout(&manifest.targets[0], path.as_path());
    let context = store
        .load_latest_model_context(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load migrated model context");
    assert!(context.items.iter().any(|item| {
        matches!(item, RolloutItem::Compacted(compacted) if compacted.message == "latest checkpoint")
    }));
    assert!(
        list_active_summary_turns(&store, thread_id)
            .await
            .turns
            .is_empty()
    );
}

#[tokio::test]
async fn migration_projects_small_uncompacted_subagent_replay() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::SubAgent(SubAgentSource::Other("test".to_string())),
        vec![
            turn_started("child-turn-1"),
            user_message("child question 1"),
            agent_message("child answer 1"),
            turn_complete("child-turn-1"),
            turn_started("child-turn-2"),
            user_message("child question 2"),
            agent_message("child answer 2"),
            turn_complete("child-turn-2"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate uncompacted legacy subagent");

    let lines = read_rollout(&path);
    let RolloutItem::SessionMeta(metadata) = &lines[0].item else {
        panic!("migrated rollout should start with session metadata");
    };
    assert_eq!(metadata.meta.subagent_history_start_ordinal, None);
    assert_eq!(
        lines
            .iter()
            .filter(|line| matches!(
                line.item,
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_),
                    ..
                }
            ))
            .count(),
        4
    );
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 2);
    assert_eq!(turns.turns[0].turn_id, "child-turn-1");
    assert_eq!(turns.turns[0].items.len(), 2);
    assert_eq!(turns.turns[1].turn_id, "child-turn-2");
    assert_eq!(turns.turns[1].items.len(), 2);
}

#[tokio::test]
async fn migration_projects_memory_consolidation_as_ordinary_history() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::SubAgent(SubAgentSource::MemoryConsolidation),
        vec![
            user_message("memory question"),
            agent_message("memory answer"),
        ],
    );
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate memory consolidation rollout");

    let lines = read_rollout(&path);
    assert!(matches!(
        &lines[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
                && metadata.meta.subagent_history_start_ordinal.is_none()
    ));
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);
}

#[tokio::test]
async fn dry_run_reports_migration_order() {
    let home = TempDir::new().expect("create Codex home");
    let root_id = ThreadId::new();
    let root = write_rollout(
        home.path(),
        root_id,
        SessionSource::Cli,
        vec![user_message("root question")],
    );
    let newest_directory = home.path().join("sessions/2025/01/04");
    fs::create_dir_all(&newest_directory).expect("create newest rollout directory");
    let newest_root = newest_directory.join(format!("rollout-2025-01-04T12-00-00-{root_id}.jsonl"));
    fs::rename(&root, &newest_root).expect("move root rollout to newest date");
    let root = newest_root;
    let subagent_id = ThreadId::new();
    let subagent = write_rollout(
        home.path(),
        subagent_id,
        SessionSource::SubAgent(SubAgentSource::Other("test".to_string())),
        vec![user_message("subagent question")],
    );
    let memory_id = ThreadId::new();
    let memory = write_rollout(
        home.path(),
        memory_id,
        SessionSource::SubAgent(SubAgentSource::MemoryConsolidation),
        vec![user_message("memory question")],
    );
    let memory_directory = home.path().join("sessions/2025/01/01");
    fs::create_dir_all(&memory_directory).expect("create memory rollout directory");
    let moved_memory = memory_directory.join(memory.file_name().expect("memory filename"));
    fs::rename(memory, &moved_memory).expect("move memory rollout");
    let compressed_id = ThreadId::new();
    let oldest_directory = home.path().join("sessions/2025/01/02");
    fs::create_dir_all(&oldest_directory).expect("create oldest rollout directory");
    let source_compressed_plain = write_rollout(
        home.path(),
        compressed_id,
        SessionSource::Cli,
        vec![user_message("compressed question")],
    );
    let compressed_plain =
        oldest_directory.join(format!("rollout-2025-01-02T12-00-00-{compressed_id}.jsonl"));
    fs::rename(source_compressed_plain, &compressed_plain).expect("move compressed rollout");
    let compressed = compress_rollout(&compressed_plain);
    let archived_id = ThreadId::new();
    let archived = move_to_archived(
        home.path(),
        write_rollout(
            home.path(),
            archived_id,
            SessionSource::Cli,
            vec![user_message("archived question")],
        ),
    );
    let original = fs::read(&root).expect("read original root rollout");
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);

    let mut progress = Vec::new();
    let report = store
        .migrate_rollouts_with_progress(RolloutMigrationOptions::default(), |update| {
            progress.push(update);
        })
        .await
        .expect("inspect legacy rollouts");

    let expected = vec![
        (root.clone(), root_id, RolloutMigrationStatus::Eligible),
        (subagent, subagent_id, RolloutMigrationStatus::Eligible),
        (compressed, compressed_id, RolloutMigrationStatus::Eligible),
        (moved_memory, memory_id, RolloutMigrationStatus::Eligible),
        (archived, archived_id, RolloutMigrationStatus::Eligible),
    ];
    assert_eq!(
        report
            .outcomes
            .iter()
            .map(|outcome| (
                outcome.rollout_path.clone(),
                outcome.thread_id.expect("rollout thread ID"),
                outcome.status,
            ))
            .collect::<Vec<_>>(),
        expected,
    );
    assert_eq!(
        progress.last(),
        Some(&RolloutMigrationProgress {
            processed_paths: 5,
            total_paths: 5,
            outcome_status: Some(RolloutMigrationStatus::Eligible),
        })
    );
    assert_eq!(fs::read(&root).expect("read inspected rollout"), original);

    let selected = store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![root_id],
            ..RolloutMigrationOptions::default()
        })
        .await
        .expect("inspect selected rollout");
    assert_eq!(selected.outcomes.len(), 1);
    assert_eq!(selected.outcomes[0].thread_id, Some(root_id));
    assert_eq!(
        selected.outcomes[0].status,
        RolloutMigrationStatus::Eligible
    );
}

#[tokio::test]
async fn migration_preserves_compressed_rollouts_during_publish_and_recovery() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("compressed question"),
            agent_message("compressed answer"),
        ],
    );
    let compressed_path = compress_rollout(&path);
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate compressed rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(!path.exists());
    assert!(compressed_path.exists());
    assert_eq!(
        codex_rollout::read_session_meta_line(&compressed_path)
            .await
            .expect("read compressed metadata")
            .meta
            .history_mode,
        ThreadHistoryMode::Paginated
    );
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);

    thread_history::delete_thread(&store, thread_id)
        .await
        .expect("simulate missing projection");
    let journal_path = migration_journal_path(home.path(), thread_id);
    write_migration_journal(
        &journal_path,
        &store
            .acquire_migration_locks_for_test(thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("simulate pending migration journal");
    let recovered = store
        .migrate_rollouts(apply_options())
        .await
        .expect("recover compressed rollout");

    assert_eq!(
        recovered.outcomes[0].status,
        RolloutMigrationStatus::Migrated
    );
    assert!(recovered.outcomes[0].bytes_processed > 0);
    assert!(compressed_path.exists());
    assert!(!path.exists());
    assert!(!journal_path.exists());
}

#[tokio::test]
async fn migration_migrates_archived_rollouts_without_unarchiving_them() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let active_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("archived question"),
            agent_message("archived answer"),
        ],
    );
    let archived_path = move_to_archived(home.path(), active_path.clone());
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate archived rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(!active_path.exists());
    assert!(archived_path.exists());
    assert!(matches!(
        &read_rollout(&archived_path)[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
    ));
    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: true,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("read archived projected turns");
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);
}

#[tokio::test]
async fn migration_retries_a_rollout_moved_after_path_discovery() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let active_path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("question"), agent_message("answer")],
    );
    let store = indexed_store(home.path()).await;
    let archived_path = move_to_archived(home.path(), active_path.clone());

    let report = store
        .migrate_rollouts_with_progress_for_trigger(
            apply_options(),
            |_| {},
            RolloutMigrationTrigger::Startup,
            RolloutMigrationPaths::Known(vec![active_path]),
        )
        .await
        .expect("migrate moved rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(matches!(
        &read_rollout(&archived_path)[0].item,
        RolloutItem::SessionMeta(metadata)
            if metadata.meta.history_mode == ThreadHistoryMode::Paginated
    ));
}

#[tokio::test]
async fn migration_preserves_legacy_displayed_thread_names() {
    let home = TempDir::new().expect("create Codex home");
    let title_thread_id = ThreadId::new();
    write_rollout(
        home.path(),
        title_thread_id,
        SessionSource::SubAgent(SubAgentSource::Other("guardian".to_string())),
        vec![user_message("title question")],
    );
    let index_thread_id = ThreadId::new();
    write_rollout(
        home.path(),
        index_thread_id,
        SessionSource::Cli,
        vec![user_message("index question")],
    );
    let guardian_thread_id = ThreadId::new();
    let unnamed_guardian_thread_id = ThreadId::new();
    for thread_id in [guardian_thread_id, unnamed_guardian_thread_id] {
        write_rollout(
            home.path(),
            thread_id,
            SessionSource::SubAgent(SubAgentSource::Other("guardian".to_string())),
            vec![user_message("large synthetic Guardian prompt")],
        );
    }
    let store = indexed_store(home.path()).await;
    store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id: title_thread_id,
            patch: ThreadMetadataPatch {
                name: Some(Some("renamed title".to_string())),
                ..Default::default()
            },
            include_archived: false,
        })
        .await
        .expect("rename legacy thread");
    codex_rollout::append_thread_name(home.path(), title_thread_id, "stale index title")
        .await
        .expect("write stale legacy index name");
    codex_rollout::append_thread_name(home.path(), index_thread_id, "indexed title")
        .await
        .expect("write legacy index name");

    // Older metadata cleanup also seeded the default name on legacy threads.
    let state_db = store.state_db().await.expect("state runtime");
    let mut guardian_metadata = state_db
        .get_thread(guardian_thread_id)
        .await
        .expect("read Guardian metadata")
        .expect("Guardian metadata");
    guardian_metadata.name = Some(codex_state::GUARDIAN_THREAD_TITLE.to_string());
    state_db
        .upsert_thread(&guardian_metadata)
        .await
        .expect("seed legacy Guardian name");
    codex_rollout::append_thread_name(home.path(), guardian_thread_id, "indexed Guardian name")
        .await
        .expect("write legacy Guardian name");

    for history_mode in [ThreadHistoryMode::Legacy, ThreadHistoryMode::Paginated] {
        if history_mode == ThreadHistoryMode::Paginated {
            store
                .migrate_rollouts(apply_options())
                .await
                .expect("migrate named rollouts");
        }
        let page = store
            .list_threads(ListThreadsParams {
                included_thread_ids: None,
                page_size: 10,
                cursor: None,
                sort_key: ThreadSortKey::CreatedAt,
                sort_direction: SortDirection::Desc,
                allowed_sources: Vec::new(),
                model_providers: None,
                cwd_filters: None,
                section: None,
                project_id: None,
                archived: false,
                search_term: None,
                relation_filter: None,
                use_state_db_only: true,
            })
            .await
            .expect("list threads");
        for (thread_id, name) in [
            (title_thread_id, "renamed title"),
            (index_thread_id, "indexed title"),
            (guardian_thread_id, "indexed Guardian name"),
            (unnamed_guardian_thread_id, "Guardian review"),
        ] {
            let listed = page
                .items
                .iter()
                .find(|thread| thread.thread_id == thread_id)
                .expect("listed thread");
            let read = store
                .read_thread(crate::ReadThreadParams {
                    thread_id,
                    include_archived: false,
                    include_history: false,
                })
                .await
                .expect("read thread");
            assert_eq!(
                (
                    listed.name.as_deref(),
                    read.name.as_deref(),
                    listed.history_mode,
                    read.history_mode
                ),
                (Some(name), Some(name), history_mode, history_mode),
            );
        }
    }
}

#[tokio::test]
async fn migration_repairs_a_missing_paginated_name_when_rerun() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("question")],
    );
    let store = indexed_store(home.path()).await;
    store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id,
            patch: ThreadMetadataPatch {
                name: Some(Some("renamed title".to_string())),
                ..Default::default()
            },
            include_archived: false,
        })
        .await
        .expect("rename legacy thread");
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate named rollout");
    let state_db = store.state_db().await.expect("state runtime");
    state_db
        .update_thread_title(thread_id, "question")
        .await
        .expect("restore derived title");
    state_db
        .update_thread_name(thread_id, /*name*/ None)
        .await
        .expect("clear migrated name");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("repair migrated name");

    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
    assert_eq!(
        state_db
            .get_thread(thread_id)
            .await
            .expect("read repaired metadata")
            .expect("repaired thread")
            .name
            .as_deref(),
        Some("renamed title")
    );
}

#[test]
fn cancelled_compression_workers_hold_migration_locks() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("build runtime");
    runtime.block_on(async {
        for compress in [true, false] {
            let home = TempDir::new().expect("create Codex home");
            let thread_id = ThreadId::new();
            let ancestor_id = ThreadId::new();
            let plain_path = home.path().join("rollout.jsonl");
            let compressed_path = home.path().join("rollout.jsonl.zst");
            let contents = b"rollout contents\n";
            fs::write(&plain_path, contents).expect("write plain rollout");
            if !compress {
                compress_rollout(&plain_path);
            }
            let source_path = if compress {
                &plain_path
            } else {
                &compressed_path
            };
            let permissions = fs::metadata(source_path)
                .expect("source metadata")
                .permissions();
            let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
            let locks = Arc::new(MigrationLocks {
                _maintenance: Some(Arc::new(
                    codex_rollout::try_acquire_rollout_migration_dependency_lock(
                        home.path(),
                        &[thread_id, ancestor_id],
                    )
                    .expect("acquire migration dependency job")
                    .expect("migration dependencies and capacity are available"),
                )),
                _ancestors: std::sync::OnceLock::new(),
                _writer: store
                    .acquire_writer_lock(thread_id)
                    .expect("acquire writer lock"),
                _live_writer: store.live_writer_locks.lock(thread_id).await,
            });
            assert!(
                locks
                    ._ancestors
                    .set(
                        store
                            .try_reserve_rollout_writers(&[ancestor_id])
                            .await
                            .expect("reserve rollback ancestor writer"),
                    )
                    .is_ok()
            );
            let coordination = store.live_writer_locks.coordination(thread_id).await;
            let ancestor_coordination = store.live_writer_locks.coordination(ancestor_id).await;

            // Hold the only blocking thread so the real file worker stays queued across cancellation.
            let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
            let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = reached_tx.send(());
                // Dropping the sender after a failed assertion also lets runtime teardown finish.
                let _ = resume_rx.recv();
            });
            reached_rx.await.expect("blocking thread occupied");
            let mut work = Box::pin(async {
                if compress {
                    compress_rollout_to_path(
                        &plain_path,
                        &compressed_path,
                        permissions,
                        /*modified_at*/ None,
                        &locks,
                    )
                    .await
                } else {
                    decompress_rollout_to_path(&compressed_path, &plain_path, &locks).await
                }
            });
            assert!(futures::poll!(&mut work).is_pending());
            drop(work);
            drop(locks);

            assert!(
                codex_rollout::try_acquire_rollout_maintenance_lock(home.path())
                    .expect("probe maintenance lock")
                    .is_none()
            );
            assert!(matches!(
                store.acquire_writer_lock(thread_id),
                Err(ThreadStoreError::Conflict { .. })
            ));
            assert!(coordination.writer.try_lock().is_err());
            assert!(matches!(
                store.acquire_writer_lock(ancestor_id),
                Err(ThreadStoreError::Conflict { .. })
            ));
            assert!(ancestor_coordination.writer.try_lock().is_err());
            assert!(
                codex_rollout::try_acquire_rollout_migration_dependency_lock(
                    home.path(),
                    &[ancestor_id],
                )
                .expect("probe retained ancestor dependency")
                .is_none()
            );

            drop(resume_tx);
            blocker.await.expect("release blocking thread");
            // This guard is released last, after the worker's file I/O and other locks.
            let _live_writer_guard = coordination.writer.lock().await;
            assert!(
                codex_rollout::try_acquire_rollout_maintenance_lock(home.path())
                    .expect("probe released maintenance lock")
                    .is_some()
            );
            store
                .acquire_writer_lock(thread_id)
                .expect("writer lock released");
            store
                .acquire_writer_lock(ancestor_id)
                .expect("ancestor writer lock released");
            assert!(ancestor_coordination.writer.try_lock().is_ok());
            assert!(
                codex_rollout::try_acquire_rollout_migration_dependency_lock(
                    home.path(),
                    &[ancestor_id],
                )
                .expect("probe released ancestor dependency")
                .is_some()
            );
            let decoded = if compress {
                zstd::stream::decode_all(
                    fs::File::open(&compressed_path).expect("open compressed rollout"),
                )
                .expect("decode complete rollout")
            } else {
                #[cfg(unix)]
                assert_eq!(
                    fs::metadata(&plain_path)
                        .expect("temporary metadata")
                        .permissions()
                        .mode()
                        & 0o777,
                    0o600
                );
                fs::read(&plain_path).expect("read decompressed rollout")
            };
            assert_eq!(decoded, contents);
        }
    });
}

#[tokio::test]
async fn migration_skips_threads_with_an_active_writer() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("active question")],
    );
    let store = LocalThreadStore::new(test_config(home.path()), /*state_db*/ None);
    let _writer = store
        .acquire_writer_lock(thread_id)
        .expect("acquire live writer lock");
    let original = fs::read(&path).expect("read active rollout");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("inspect active writer");

    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::SkippedBusy
    );
    assert_eq!(fs::read(&path).expect("read unmodified rollout"), original);
}

#[tokio::test]
async fn migration_apply_waits_for_rollout_maintenance() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("maintenance question")],
    );
    let original = fs::read(&path).expect("read legacy rollout");
    let maintenance_guard = codex_rollout::try_acquire_rollout_maintenance_lock(home.path())
        .expect("acquire rollout maintenance lock")
        .expect("claim rollout maintenance lock");
    let store = indexed_store(home.path()).await;
    let migration_store = store.clone();
    let mut migration =
        tokio::spawn(async move { migration_store.migrate_rollouts(apply_options()).await });

    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut migration)
            .await
            .is_err(),
        "explicit migration waits for the current maintenance owner"
    );
    assert_eq!(fs::read(&path).expect("read untouched rollout"), original);

    drop(maintenance_guard);
    let report = migration
        .await
        .expect("join waiting migration")
        .expect("migrate after maintenance completes");
    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::Migrated,
        "{:?}",
        report.outcomes[0].message
    );
    assert_eq!(
        codex_rollout::read_session_meta_line(&report.outcomes[0].rollout_path)
            .await
            .expect("read migrated rollout metadata")
            .meta
            .history_mode,
        ThreadHistoryMode::Paginated
    );
}

#[tokio::test]
async fn migration_recovers_a_published_rollout_with_missing_projection() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("recover question"),
            agent_message("recover answer"),
        ],
    );
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("publish canonical rollout");
    thread_history::delete_thread(&store, thread_id)
        .await
        .expect("simulate interrupted projection");
    let journal_path = migration_journal_path(home.path(), thread_id);
    write_migration_journal(
        &journal_path,
        &store
            .acquire_migration_locks_for_test(thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("simulate pending migration journal");

    let writer = store
        .acquire_writer_lock(thread_id)
        .expect("acquire live writer lock");
    let busy = store
        .migrate_rollouts(apply_options())
        .await
        .expect("inspect busy published recovery");
    assert_eq!(busy.outcomes[0].status, RolloutMigrationStatus::SkippedBusy);
    assert!(journal_path.exists());
    drop(writer);

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("recover published rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(!journal_path.exists());
    let projection = thread_history::projection_state(&store, thread_id)
        .await
        .expect("read repaired projection")
        .expect("projection was rebuilt");
    assert_eq!(
        projection.next_byte_offset,
        fs::metadata(&path).expect("read rollout metadata").len()
    );

    // A lineage conversion can finish publication before its complete projection fails.
    // Retrying must repair that state even after the publication journal is gone.
    let published = fs::read(&path).expect("read published rollout");
    thread_history::delete_thread(&store, thread_id)
        .await
        .expect("remove projection without recreating the journal");
    let dry_run = store
        .migrate_rollouts(RolloutMigrationOptions::default())
        .await
        .expect("inspect published rollout without repairing it");
    assert_eq!(
        dry_run.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated
    );
    assert_eq!(projection_checkpoint(&store, thread_id).await, None);
    let writer = store
        .writer_lock_coordinator
        .acquire(thread_id)
        .expect("hold writer during journal-less repair");
    let busy = store
        .migrate_rollouts(apply_options())
        .await
        .expect("defer busy journal-less repair");
    assert_eq!(busy.outcomes[0].status, RolloutMigrationStatus::SkippedBusy);
    drop(writer);
    let pause = crate::local::projection_rebuild::inject_projection_rebuild_pause(thread_id);
    let repair_store = store.clone();
    let repair = tokio::spawn(async move { repair_store.migrate_rollouts(apply_options()).await });
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .expect("migration reaches projection rebuild");
    // Repair holds a lifecycle reader while waiting for exclusive maintenance. A queued archive
    // writer then prevents projection from acquiring another reader until repair can finish.
    let repair_lifecycle =
        crate::local::segment::history_repair_publication::reserve_history_repair_lifecycle(
            &store, thread_id,
        )
        .await;
    let mut archive_lifecycle = Box::pin(store.live_writer_locks.lock_lifecycle(thread_id));
    assert!(futures::poll!(archive_lifecycle.as_mut()).is_pending());
    pause.release.notify_one();
    let repaired = tokio::time::timeout(Duration::from_secs(5), async {
        let maintenance =
            crate::local::segment::history_repair_publication::acquire_history_repair_maintenance(
                &store,
            )
            .await
            .expect("repair acquires maintenance while migration rebuilds its projection");
        drop(maintenance);
        drop(repair_lifecycle);
        drop(archive_lifecycle.await);
        repair
            .await
            .expect("join projection repair")
            .expect("repair published rollout without a journal")
    })
    .await
    .expect("migration must not deadlock with repair and a queued lifecycle writer");
    assert_eq!(
        repaired.outcomes[0].status,
        RolloutMigrationStatus::AlreadyPaginated,
        "{:?}",
        repaired.outcomes[0].message
    );
    assert_eq!(repaired.outcomes[0].rollout_path, path);
    assert!(
        store
            .has_history_projection(thread_id)
            .await
            .expect("check repaired projection")
    );
    assert_eq!(
        fs::read(&path).expect("reread published rollout"),
        published
    );
}

#[tokio::test]
async fn migration_recovers_pending_rollouts_before_new_work() {
    let home = TempDir::new().expect("create Codex home");
    let pending_thread_id = ThreadId::new();
    let pending_path = write_rollout(
        home.path(),
        pending_thread_id,
        SessionSource::Cli,
        vec![user_message("pending question")],
    );
    let pending_rollout_id = ThreadId::new();
    let pending_path = pending_path.with_file_name(format!(
        "rollout-2025-01-03T12-00-00-{pending_thread_id}_{pending_rollout_id}.jsonl"
    ));
    fs::rename(
        home.path().join(format!(
            "sessions/2025/01/03/rollout-2025-01-03T12-00-00-{pending_thread_id}.jsonl"
        )),
        &pending_path,
    )
    .expect("rename pending physical rollout");
    let new_thread_id = ThreadId::new();
    let new_path = write_rollout(
        home.path(),
        new_thread_id,
        SessionSource::Cli,
        vec![user_message("new question")],
    );
    let newer_directory = home.path().join("sessions/2025/01/04");
    fs::create_dir_all(&newer_directory).expect("create newer rollout directory");
    fs::rename(
        &new_path,
        newer_directory.join(new_path.file_name().expect("rollout filename")),
    )
    .expect("move newer rollout");
    let store = indexed_store(home.path()).await;

    store
        .migrate_rollouts(RolloutMigrationOptions {
            thread_ids: vec![pending_thread_id],
            ..apply_options()
        })
        .await
        .expect("publish pending rollout");
    thread_history::delete_thread(&store, pending_rollout_id)
        .await
        .expect("simulate missing projection");
    write_migration_journal(
        &migration_journal_path(home.path(), pending_thread_id),
        &store
            .acquire_migration_locks_for_test(pending_thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("simulate pending migration journal");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("recover pending rollout before new work");

    assert_eq!(
        report
            .outcomes
            .iter()
            .map(|outcome| (
                outcome.thread_id.expect("rollout thread ID"),
                outcome.status
            ))
            .collect::<Vec<_>>(),
        vec![
            (pending_thread_id, RolloutMigrationStatus::Migrated),
            (new_thread_id, RolloutMigrationStatus::Migrated),
        ]
    );
}

#[tokio::test]
async fn migration_recovers_a_compressed_published_rollout() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![
            user_message("recover compressed question"),
            agent_message("recover compressed answer"),
        ],
    );
    let store = indexed_store(home.path()).await;
    store
        .migrate_rollouts(apply_options())
        .await
        .expect("publish canonical rollout");
    thread_history::delete_thread(&store, thread_id)
        .await
        .expect("simulate interrupted projection");
    let state_db = store.state_db.as_ref().expect("state db");
    let mut legacy_metadata = state_db
        .get_thread(thread_id)
        .await
        .expect("read thread metadata")
        .expect("thread metadata");
    legacy_metadata.history_mode = ThreadHistoryMode::Legacy;
    state_db
        .delete_thread(thread_id)
        .await
        .expect("remove paginated thread metadata");
    assert!(
        state_db
            .insert_thread_if_absent(&legacy_metadata)
            .await
            .expect("restore legacy thread metadata")
    );
    let journal_path = migration_journal_path(home.path(), thread_id);
    write_migration_journal(
        &journal_path,
        &store
            .acquire_migration_locks_for_test(thread_id)
            .await
            .expect("reserve journal writer"),
    )
    .await
    .expect("simulate pending migration journal");
    let compressed_path = compress_rollout(&path);

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("recover compressed published rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(!path.exists());
    assert!(compressed_path.exists());
    assert!(!journal_path.exists());
    assert_eq!(
        store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read repaired thread metadata")
            .expect("thread metadata")
            .history_mode,
        ThreadHistoryMode::Paginated
    );
    let projection = thread_history::projection_state(&store, thread_id)
        .await
        .expect("read repaired projection")
        .expect("projection was rebuilt");
    assert_eq!(
        projection.next_byte_offset,
        zstd::stream::decode_all(fs::File::open(&compressed_path).expect("open rollout"))
            .expect("decompress rollout")
            .len() as u64
    );
}

#[tokio::test]
async fn migration_skips_oversized_jsonl_records() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("kept question")],
    );
    let oversized_output = "x".repeat(super::MAX_ROLLOUT_LINE_BYTES);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open legacy rollout");
    writeln!(
        file,
        "{{\"timestamp\":\"{TIMESTAMP}\",\"type\":\"response_item\",\"payload\":{{\"type\":\"function_call_output\",\"call_id\":\"call-1\",\"output\":\"{oversized_output}\"}}}}"
    )
    .expect("write oversized rollout record");
    drop(file);
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate oversized rollout record");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(
        fs::metadata(&path)
            .expect("read migrated rollout metadata")
            .len()
            < super::MAX_ROLLOUT_LINE_BYTES as u64
    );
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 1);
}

#[tokio::test]
async fn migration_skips_empty_rollout_files() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let directory = home.path().join("sessions/2025/01/03");
    fs::create_dir_all(&directory).expect("create rollout directory");
    let path = directory.join(format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl"));
    fs::File::create(&path).expect("create empty rollout");
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("inspect empty rollout");

    assert_eq!(
        report.outcomes[0].status,
        RolloutMigrationStatus::SkippedEmpty
    );
    assert_eq!(fs::metadata(&path).expect("read empty rollout").len(), 0);
    assert!(
        store
            .state_db
            .as_ref()
            .expect("state db")
            .get_thread(thread_id)
            .await
            .expect("read thread metadata")
            .is_none()
    );
}

#[tokio::test]
async fn selected_migration_prunes_unrelated_indexed_rollouts() {
    let home = TempDir::new().expect("create Codex home");
    let owner = ThreadId::new();
    let original = write_rollout(home.path(), owner, SessionSource::Cli, vec![]);
    let directory = original.parent().expect("rollout directory");
    let legacy = directory.join("rollout-imported.jsonl");
    let reverted = directory.join(format!(
        "rollout-2025-01-03T12-00-00-{owner}_{}.jsonl",
        ThreadId::new()
    ));
    fs::copy(&original, &legacy).expect("copy legacy rollout");
    fs::rename(&original, &reverted).expect("rename reverted rollout");
    let reverted = compress_rollout(&reverted);
    let other = write_rollout(home.path(), ThreadId::new(), SessionSource::Cli, vec![]);
    fs::copy(&other, &original).expect("put another owner's metadata under the selected filename");
    let archived_owner = ThreadId::new();
    let archived_reverted = directory.join(format!(
        "rollout-2025-01-03T12-00-00-{archived_owner}_{}.jsonl",
        ThreadId::new()
    ));
    let archived = write_rollout(home.path(), archived_owner, SessionSource::Cli, vec![]);
    fs::rename(archived, &archived_reverted).expect("rename unrelated reverted rollout");
    let archived_reverted = move_to_archived(home.path(), archived_reverted);
    let misnamed = directory.join(format!(
        "rollout-2025-01-03T12-00-00-{}.jsonl",
        ThreadId::new()
    ));
    fs::copy(&legacy, &misnamed).expect("copy under a different canonical thread ID");
    let config = test_config(home.path());
    let db = codex_state::StateRuntime::init(config.sqlite.clone(), "test-provider".to_string())
        .await
        .expect("initialize SQLite");
    for path in [&other, &archived_reverted, &reverted, &misnamed] {
        let mut row = codex_rollout::builder_from_items(&[], path)
            .expect("read indexed filename")
            .build("test-provider");
        if path == &misnamed {
            row.id = ThreadId::new();
        }
        db.upsert_thread(&row).await.expect("index rollout");
    }
    db.close().await;
    // SQLite still points to the plain file after compression.
    compress_rollout(&archived_reverted);
    let store = LocalThreadStore::new(config, /*state_db*/ None);
    let mut inspected = 0;
    let report = store
        .migrate_rollouts_with_progress(
            RolloutMigrationOptions {
                thread_ids: vec![owner],
                ..Default::default()
            },
            |_| inspected += 1,
        )
        .await
        .expect("inspect selected rollouts");
    let mut actual = report
        .outcomes
        .into_iter()
        .map(|outcome| outcome.rollout_path)
        .collect::<Vec<_>>();
    let mut expected = vec![legacy, reverted, misnamed];
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    // The unindexed file with another owner's header also needs inspection.
    assert_eq!(inspected, expected.len() + 1);
}

#[tokio::test]
async fn migration_reports_missing_sqlite_metadata() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("question")],
    );
    let store = indexed_store(home.path()).await;
    store
        .state_db
        .as_ref()
        .expect("state db")
        .delete_thread(thread_id)
        .await
        .expect("remove thread metadata");

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("inspect rollout with missing metadata");

    assert_failed_with_reason(
        &report.outcomes[0],
        RolloutMigrationFailureReason::MissingSqliteMetadata,
    );
}

#[tokio::test]
async fn migration_reports_invalid_session_metadata() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let directory = home.path().join("sessions/2025/01/03");
    fs::create_dir_all(&directory).expect("create rollout directory");
    let path = directory.join(format!("rollout-2025-01-03T12-00-00-{thread_id}.jsonl"));
    fs::write(path, "not a rollout record\n").expect("write malformed rollout");
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("inspect rollout with invalid metadata");

    assert_failed_with_reason(
        &report.outcomes[0],
        RolloutMigrationFailureReason::InvalidSessionMetadata,
    );
}

#[tokio::test]
async fn migration_skips_malformed_lines_recovers_concatenated_record_and_trailing_partial_tail() {
    let home = TempDir::new().expect("create Codex home");
    let thread_id = ThreadId::new();
    let path = write_rollout(
        home.path(),
        thread_id,
        SessionSource::Cli,
        vec![user_message("kept question")],
    );
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open legacy rollout");
    writeln!(file, "{{not valid rollout json").expect("append malformed record");
    let later_valid_line = RolloutLine {
        timestamp: TIMESTAMP.to_string(),
        ordinal: None,
        item: agent_message("kept answer"),
    };
    write!(file, "{{\"timestamp\":\"broken\",\"payload\"").expect("append truncated record prefix");
    writeln!(
        file,
        "{}",
        serde_json::to_string(&later_valid_line).expect("serialize later valid record")
    )
    .expect("append later valid record");
    file.write_all(br#"{"timestamp":"unterminated""#)
        .expect("append partial tail");
    drop(file);
    let store = indexed_store(home.path()).await;

    let report = store
        .migrate_rollouts(apply_options())
        .await
        .expect("migrate malformed legacy rollout");

    assert_eq!(report.outcomes[0].status, RolloutMigrationStatus::Migrated);
    assert!(!migration_journal_path(home.path(), thread_id).exists());
    let turns = list_active_summary_turns(&store, thread_id).await;
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].items.len(), 2);
}

#[path = "rollout_migration/large_native_record_tests.rs"]
mod large_native_record_tests;

#[path = "rollout_migration/review_input_storage_tests.rs"]
mod review_input_storage_tests;
