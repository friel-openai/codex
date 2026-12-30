use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::to_response;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::SortDirection;
use codex_app_server_protocol::ThreadItemPayload;
#[cfg(target_os = "linux")]
use codex_app_server_protocol::ThreadItemsListCursor;
use codex_app_server_protocol::ThreadItemsListParams;
use codex_app_server_protocol::ThreadItemsListResponse;
use codex_app_server_protocol::ThreadLoadedListParams;
use codex_app_server_protocol::ThreadLoadedListResponse;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeInitialTurnsPageParams;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadTurnsListParams;
use codex_app_server_protocol::Turn;
use codex_app_server_protocol::TurnItemsView;
use codex_app_server_protocol::TurnsPage;
#[cfg(target_os = "linux")]
use codex_app_server_protocol::UserInput as ApiUserInput;
use codex_protocol::AgentPath;
use codex_protocol::ThreadId;
use codex_protocol::items::CollabAgentTool;
use codex_protocol::items::CollabAgentToolCallItem;
use codex_protocol::items::CollabAgentToolCallStatus;
use codex_protocol::items::SubAgentActivityItem;
use codex_protocol::items::TurnItem as CoreTurnItem;
use codex_protocol::items::UserMessageItem;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::AgentStatus;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ItemCompletedEvent;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentActivityEvent;
use codex_protocol::protocol::SubAgentActivityKind;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnStartedEvent;
use codex_rollout::RolloutItem;
use codex_thread_store::AppendThreadItemsParams;
use codex_thread_store::CreateThreadParams;
use codex_thread_store::FreezeRolloutSegmentParams;
use codex_thread_store::LocalThreadStore;
use codex_thread_store::LocalThreadStoreConfig;
use codex_thread_store::PersistContext;
use codex_thread_store::ReadThreadParams as StoreReadThreadParams;
use codex_thread_store::ThreadPersistenceMetadata;
use codex_thread_store::ThreadStore;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use std::collections::HashMap;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::time::Instant;
use tempfile::TempDir;
use tokio::time::timeout;

#[cfg(windows)]
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(25);
#[cfg(not(windows))]
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

const STALE_ACTIVITY_ID: &str = "stale-activity";
const STALE_SPAWN_ID: &str = "stale-spawn";
const MIXED_SPAWN_ID: &str = "mixed-old-spawn";
const BOUNDARY_ACTIVITY_ID: &str = "boundary-activity";
const BOUNDARY_SPAWN_ID: &str = "boundary-spawn";
const RECENT_INTERACTION_ID: &str = "recent-interaction";

#[tokio::test]
async fn legacy_thread_read_filters_subagents_older_than_five_segments() -> Result<()> {
    let fixture = SubagentHistoryFixture::new(ThreadHistoryMode::Legacy).await?;
    let mut app_server = fixture.app_server().await?;

    let turns = read_thread_turns(&mut app_server, fixture.thread_id).await?;
    assert_eq!(turns.len(), 5, "legacy reads retain the newest five turns");
    assert_projection_wiring(&turns, &fixture);
    let paged_turns = read_all_turn_pages(&mut app_server, fixture.thread_id).await?;
    assert_eq!(paged_turns.len(), 7, "pagination retains turn envelopes");
    assert_projection_wiring(&paged_turns, &fixture);
    let expected_resume_turns = paged_turns.iter().rev().cloned().collect::<Vec<_>>();
    let cold_resume_turns = read_resume_turns(&mut app_server, fixture.thread_id).await?;
    assert_eq!(cold_resume_turns, expected_resume_turns);
    fixture.assert_stored_history_is_unfiltered().await?;
    Ok(())
}

#[tokio::test]
async fn paginated_thread_history_filters_subagents_without_changing_turn_pages() -> Result<()> {
    let fixture = SubagentHistoryFixture::new(ThreadHistoryMode::Paginated).await?;
    let mut app_server = fixture.app_server().await?;

    let read_turns = read_thread_turns(&mut app_server, fixture.thread_id).await?;
    let paged_turns = read_all_turn_pages(&mut app_server, fixture.thread_id).await?;

    assert_eq!(
        read_turns.len(),
        5,
        "thread reads retain the newest five turns"
    );
    assert_projection_wiring(&read_turns, &fixture);
    assert_eq!(paged_turns, read_turns);
    assert_eq!(paged_turns.len(), 5, "filtering must not remove turns");
    assert_projection_wiring(&paged_turns, &fixture);
    let resume_turns = read_resume_turns(&mut app_server, fixture.thread_id).await?;
    assert_eq!(
        resume_turns,
        paged_turns.iter().rev().cloned().collect::<Vec<_>>()
    );
    fixture.assert_stored_history_is_unfiltered().await?;
    Ok(())
}

#[tokio::test]
async fn empty_resume_skips_projection_but_populated_responses_keep_it() -> Result<()> {
    let fixture = SubagentHistoryFixture::new_with_segments(
        ThreadHistoryMode::Paginated,
        7,
        /*with_state_db*/ true,
        /*build_certificate*/ true,
        /*active_checkpoint*/ false,
    )
    .await?;
    let (empty, empty_events) = traced_cold_resume(&fixture, None).await?;
    assert!(empty.thread.turns.is_empty());
    assert!(empty.initial_turns_page.is_none());
    assert!(empty_events.iter().any(is_rollout_open));
    assert_eq!(projection_rollout_open_count(&empty_events), 0);

    let (populated, populated_events) = traced_cold_resume(
        &fixture,
        Some(ThreadResumeInitialTurnsPageParams {
            limit: Some(7),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Full),
        }),
    )
    .await?;
    assert!(populated.thread.turns.is_empty());
    let page = populated
        .initial_turns_page
        .as_ref()
        .expect("resume returns the requested turns page");
    assert_eq!(page.data.len(), 7);
    assert_projection_wiring(&page.data, &fixture);
    let items = page
        .data
        .iter()
        .flat_map(|turn| turn.items.iter())
        .collect::<Vec<_>>();
    assert!(!items.iter().any(|item| item.id() == STALE_SPAWN_ID));
    let mixed_spawn = items
        .iter()
        .find(|item| item.id() == MIXED_SPAWN_ID)
        .expect("mixed spawn retains its recently interacting agent");
    let recent_interaction = items
        .iter()
        .find(|item| item.id() == RECENT_INTERACTION_ID)
        .expect("recent interaction remains");
    match (&mixed_spawn.payload, &recent_interaction.payload) {
        (
            ThreadItemPayload::CollabAgentToolCall {
                receiver_thread_ids,
                agents_states,
                ..
            },
            ThreadItemPayload::CollabAgentToolCall {
                receiver_thread_ids: recent_ids,
                ..
            },
        ) => {
            assert_eq!(recent_ids.len(), 1);
            assert_eq!(receiver_thread_ids, recent_ids);
            assert_eq!(agents_states.len(), 1);
            assert!(agents_states.contains_key(&recent_ids[0]));
        }
        _ => panic!("fixture items must contain collaboration calls"),
    }
    assert!(projection_rollout_open_count(&populated_events) >= 5);

    let mut without_page = populated.clone();
    without_page.initial_turns_page = None;
    // Shutdown and restart can update recency independently of the requested page.
    without_page.thread.updated_at = empty.thread.updated_at;
    without_page.thread.recency_at = empty.thread.recency_at;
    assert_eq!(without_page, empty);

    let mut app_server = fixture.app_server().await?;
    let listed = read_all_turn_pages(&mut app_server, fixture.thread_id).await?;
    assert_eq!(page.data, listed.iter().rev().cloned().collect::<Vec<_>>());
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: fixture.thread_id.to_string(),
            exclude_turns: false,
            initial_turns_page: None,
            ..Default::default()
        })
        .await?;
    let full: ThreadResumeResponse =
        timeout(READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert!(full.initial_turns_page.is_none());
    assert_eq!(full.thread.turns, listed);
    assert_projection_wiring(&full.thread.turns, &fixture);
    Ok(())
}

#[tokio::test]
async fn empty_initial_turns_page_skips_projection() -> Result<()> {
    let fixture = SubagentHistoryFixture::new_with_segments(
        ThreadHistoryMode::Paginated,
        0,
        /*with_state_db*/ false,
        /*build_certificate*/ false,
        /*active_checkpoint*/ false,
    )
    .await?;
    let (without_page, _) = traced_cold_resume(&fixture, None).await?;
    let (with_page, events) = traced_cold_resume(
        &fixture,
        Some(ThreadResumeInitialTurnsPageParams {
            limit: Some(7),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::Full),
        }),
    )
    .await?;
    assert!(with_page.thread.turns.is_empty());
    assert!(
        with_page
            .initial_turns_page
            .as_ref()
            .expect("resume returns the requested turns page")
            .data
            .is_empty()
    );
    assert!(events.iter().any(is_rollout_open));
    assert_eq!(projection_rollout_open_count(&events), 0);
    let mut without_returned_page = with_page;
    without_returned_page.initial_turns_page = None;
    without_returned_page.thread.updated_at = without_page.thread.updated_at;
    without_returned_page.thread.recency_at = without_page.thread.recency_at;
    assert_eq!(without_returned_page, without_page);
    Ok(())
}

async fn traced_cold_resume(
    fixture: &SubagentHistoryFixture,
    initial_turns_page: Option<ThreadResumeInitialTurnsPageParams>,
) -> Result<(ThreadResumeResponse, Vec<serde_json::Value>)> {
    let mut app_server = TestAppServer::builder()
        .with_codex_home(fixture.codex_home.path())
        .without_auto_env()
        .with_env_overrides(&[("FRODEX_HISTORY_IO_TRACE", Some("1"))])
        .with_json_logging("warn,codex_app_server=info,codex_history_io=trace")
        .build_initialized()
        .await?;
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: fixture.thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page,
            ..Default::default()
        })
        .await?;
    let response = timeout(READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert!(app_server.shutdown_gracefully().await?.success());
    app_server
        .wait_for_matching_json_log_event(
            "app-server processor shutdown",
            |event| event["fields"]["message"] == "processor task exited",
            READ_TIMEOUT,
        )
        .await?;
    Ok((response, app_server.json_log_events()?))
}

fn is_rollout_open(event: &serde_json::Value) -> bool {
    event["fields"]["event.name"] == "codex.history.rollout.open"
}

fn projection_rollout_open_count(events: &[serde_json::Value]) -> usize {
    events
        .iter()
        .filter(|event| is_rollout_open(event))
        .filter(|event| {
            event["spans"].as_array().is_some_and(|spans| {
                spans
                    .iter()
                    .any(|span| span["name"] == "subagent_history_projection.load")
            })
        })
        .count()
}

#[tokio::test]
async fn long_paginated_history_pages_match_cold_resume() -> Result<()> {
    let fixture = SubagentHistoryFixture::new_with_segments(
        ThreadHistoryMode::Paginated,
        32,
        /*with_state_db*/ true,
        /*build_certificate*/ true,
        /*active_checkpoint*/ false,
    )
    .await?;
    let mut app_server = fixture.app_server().await?;
    #[cfg(target_os = "linux")]
    let mut watch = {
        let mut ancestor = fixture.active_rollout_path.clone();
        for _ in 0..8 {
            let meta = codex_rollout::read_session_meta_line_exact(&ancestor).await?;
            let base = meta
                .meta
                .history_base
                .expect("fixture has an older segment");
            ancestor = codex_rollout::find_rollout_path_by_rollout_id(
                fixture.codex_home.path(),
                base.thread_id,
            )
            .await?
            .expect("fixture ancestor exists");
        }
        watch_history_file_opens(&ancestor)?
    };
    let request_id = app_server
        .send_thread_turns_list_request(ThreadTurnsListParams {
            defer_images: false,
            thread_id: fixture.thread_id.to_string(),
            cursor: None,
            limit: Some(1),
            sort_direction: Some(SortDirection::Desc),
            items_view: Some(TurnItemsView::NotLoaded),
        })
        .await?;
    let response = timeout(
        READ_TIMEOUT,
        app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await;
    let recent = to_response::<TurnsPage>(response??)?;
    assert_eq!(
        recent
            .data
            .iter()
            .map(|turn| turn.id.as_str())
            .collect::<Vec<_>>(),
        ["turn-31"]
    );
    assert!(recent.next_cursor.is_some());
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        let mut events = [0; 256];
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    let request_id = app_server
        .send_thread_items_list_request(ThreadItemsListParams {
            defer_images: false,
            thread_id: fixture.thread_id.to_string(),
            turn_id: Some("turn-31".to_string()),
            cursor: None,
            limit: Some(100),
            sort_direction: Some(SortDirection::Asc),
            defer_output: None,
        })
        .await?;
    let response = timeout(
        READ_TIMEOUT,
        app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
    )
    .await??;
    let items = to_response::<ThreadItemsListResponse>(response)?;
    assert_eq!(items.data.len(), 1);
    assert_eq!(items.data[0].item.id(), "user-31");
    assert!(items.next_cursor.is_none());
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        let mut events = [0; 256];
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    let pages = read_all_turn_pages(&mut app_server, fixture.thread_id).await?;
    assert_eq!(
        pages.iter().map(|turn| turn.id.clone()).collect::<Vec<_>>(),
        (0..32)
            .map(|index| format!("turn-{index}"))
            .collect::<Vec<_>>()
    );
    let loaded: ThreadLoadedListResponse = app_server
        .request(|request_id| ClientRequest::ThreadLoadedList {
            request_id,
            params: ThreadLoadedListParams::default(),
        })
        .await?;
    assert!(!loaded.data.contains(&fixture.thread_id.to_string()));
    let expected = pages.iter().rev().take(7).cloned().collect::<Vec<_>>();
    let resumed = read_resume_turns(&mut app_server, fixture.thread_id).await?;
    assert_eq!(resumed, expected);
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn compressed_348_source_full_replay_across_app_server_restart() -> Result<()> {
    let fixture = build_compressed_348_source_fixture(false, false).await?;
    let errors = measure_compressed_348_sources(&fixture, "disabled", "fork", None).await?;
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn default_migration_compressed_348_source_rotation_and_fork() -> Result<()> {
    measure_default_migration_compressed_348_sources(false).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn default_migration_contiguous_348_source_rotation_and_fork() -> Result<()> {
    measure_default_migration_compressed_348_sources(true).await
}

#[cfg(target_os = "linux")]
async fn measure_default_migration_compressed_348_sources(contiguous: bool) -> Result<()> {
    let baseline = std::env::var_os("FRODEX_BASELINE_APP_SERVER").map(PathBuf::from);
    let mut errors = Vec::new();
    let cases = if baseline.is_some() {
        vec![
            ("rotation", "baseline"),
            ("rotation", "treatment"),
            ("fork", "treatment"),
            ("fork", "baseline"),
        ]
    } else {
        vec![("rotation", "treatment"), ("fork", "treatment")]
    };
    for (topology, program) in cases {
        let fixture = build_compressed_348_source_fixture(true, contiguous).await?;
        let server = if program == "baseline" {
            baseline.as_deref()
        } else {
            None
        };
        errors.extend(measure_compressed_348_sources(&fixture, program, topology, server).await?);
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    Ok(())
}

#[cfg(target_os = "linux")]
struct Compressed348Fixture {
    home: TempDir,
    parent_id: ThreadId,
    child_id: ThreadId,
    default_migration: bool,
    contiguous: bool,
    compressed_bytes: u64,
    decoded_bytes: u64,
    paths: Vec<PathBuf>,
}

#[cfg(target_os = "linux")]
async fn build_compressed_348_source_fixture(
    default_migration: bool,
    contiguous: bool,
) -> Result<Compressed348Fixture> {
    use codex_protocol::SegmentId;
    use codex_protocol::protocol::HistoryPosition;
    use codex_protocol::protocol::RolloutReferenceItem;
    use codex_rollout::RolloutLine;
    use std::io::Write as _;

    const COUNT: usize = 348;
    let home = TempDir::new()?;
    if default_migration {
        assert!(codex_features::Feature::BackgroundPaginatedRolloutMigration.default_enabled());
    }
    let config = MockResponsesConfig::new("http://127.0.0.1:1");
    let config = if default_migration {
        config
    } else {
        config.disable_feature(codex_features::Feature::BackgroundPaginatedRolloutMigration)
    };
    config.write(home.path())?;
    let parent = app_test_support::create_fake_paginated_rollout(
        home.path(),
        "2025-01-03T14-00-00",
        "2025-01-03T14:00:00Z",
        "synthetic parent",
        Some("mock_provider"),
        None,
    )?;
    let child = app_test_support::create_fake_paginated_rollout(
        home.path(),
        "2025-01-03T14-00-01",
        "2025-01-03T14:00:01Z",
        "synthetic child",
        Some("mock_provider"),
        None,
    )?;
    let parent_id = ThreadId::from_string(&parent)?;
    let child_id = ThreadId::from_string(&child)?;
    let parent_path = app_test_support::rollout_path(home.path(), "2025-01-03T14-00-00", &parent);
    let child_path = app_test_support::rollout_path(home.path(), "2025-01-03T14-00-01", &child);
    let parent_meta = codex_rollout::read_session_meta_line(&parent_path).await?;
    let model_item = std::fs::read_to_string(&parent_path)?
        .lines()
        .filter_map(|line| codex_rollout::parse_rollout_line(line).ok())
        .find_map(|line| matches!(&line.item, RolloutItem::ResponseItem(_)).then_some(line.item))
        .expect("fixture model input");
    let segment_ids = (0..COUNT).map(|_| SegmentId::new()).collect::<Vec<_>>();
    let paths = segment_ids
        .iter()
        .enumerate()
        .map(|(index, id)| {
            if index + 1 == COUNT {
                parent_path.clone()
            } else {
                home.path()
                    .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                    .join(parent_id.to_string())
                    .join(id.to_string())
                    .join(parent_path.file_name().unwrap())
            }
        })
        .collect::<Vec<_>>();
    for (index, path) in paths.iter().enumerate() {
        let mut meta = parent_meta.clone();
        meta.meta.segment_id = Some(segment_ids[index]);
        let mut items = vec![RolloutItem::SessionMeta(Box::new(meta))];
        if let Some(previous) = index.checked_sub(1) {
            items.push(RolloutItem::RolloutReference(RolloutReferenceItem {
                rollout_id: Some(parent_id),
                rollout_path: paths[previous].clone(),
                thread_id: Some(parent_id),
                rollout_timestamp: None,
                segment_id: Some(segment_ids[previous]),
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            }));
        }
        items.push(model_item.clone());
        let turn_id = format!("turn-{index}");
        items.push(turn_started(&turn_id));
        items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
            ItemCompletedEvent {
                content_token_count: None,
                thread_id: parent_id,
                turn_id: turn_id.clone(),
                item: CoreTurnItem::UserMessage(UserMessageItem {
                    id: format!("user-{index}"),
                    client_id: None,
                    content: vec![codex_protocol::user_input::UserInput::Text {
                        text: format!("segment {index}"),
                        text_elements: Vec::new(),
                    }],
                }),
                started_at_ms: Some(0),
                completed_at_ms: 1,
            },
        )));
        items.push(turn_completed(&turn_id));
        if default_migration && index + 1 == COUNT {
            items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
                ItemCompletedEvent {
                    content_token_count: None,
                    thread_id: parent_id,
                    turn_id: "turn-343".to_string(),
                    item: CoreTurnItem::UserMessage(UserMessageItem {
                        id: "late-343".to_string(),
                        client_id: None,
                        content: vec![codex_protocol::user_input::UserInput::Text {
                            text: "late inherited item".to_string(),
                            text_elements: Vec::new(),
                        }],
                    }),
                    started_at_ms: Some(0),
                    completed_at_ms: 1,
                },
            )));
        }
        std::fs::create_dir_all(path.parent().unwrap())?;
        let mut file = std::fs::File::create(path)?;
        for (offset, item) in items.into_iter().enumerate() {
            writeln!(
                file,
                "{}",
                serde_json::to_string(&RolloutLine {
                    timestamp: "2025-01-03T14:00:00Z".to_string(),
                    ordinal: Some(
                        (if contiguous && index > 0 {
                            index * 6 - 1 + offset
                        } else {
                            index * 16 + offset
                        }) as u64
                    ),
                    item,
                })?
            )?;
        }
    }
    let cutoff = HistoryPosition {
        thread_id: parent_id,
        end_ordinal_exclusive: (if contiguous {
            (COUNT - 1) * 6 - 1 + 7
        } else {
            (COUNT - 1) * 16 + if default_migration { 7 } else { 6 }
        }) as u64,
        end_byte_offset: std::fs::metadata(&parent_path)?.len(),
    };
    for index in 343..348 {
        let lines = std::fs::read_to_string(&paths[index])?;
        let start = lines.lines().filter_map(|line| codex_rollout::parse_rollout_line(line).ok())
            .find(|line| matches!(&line.item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(event), .. } if event.turn_id == format!("turn-{index}")))
            .expect("fixture contains turn start");
        let ordinal = (if contiguous {
            index * 6 + 2
        } else {
            index * 16 + 3
        }) as u64;
        assert_eq!(start.ordinal, Some(ordinal));
        assert!(ordinal < cutoff.end_ordinal_exclusive);
    }
    if default_migration {
        let private = RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
            content_token_count: None,
            thread_id: parent_id,
            turn_id: "turn-347".to_string(),
            item: CoreTurnItem::UserMessage(UserMessageItem {
                id: "after-cutoff-private".to_string(),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: "after cutoff".to_string(),
                    text_elements: Vec::new(),
                }],
            }),
            started_at_ms: Some(0),
            completed_at_ms: 1,
        }));
        writeln!(
            std::fs::OpenOptions::new()
                .append(true)
                .open(&parent_path)?,
            "{}",
            serde_json::to_string(&RolloutLine {
                timestamp: "2025-01-03T14:00:00Z".to_string(),
                ordinal: Some(cutoff.end_ordinal_exclusive),
                item: private,
            })?
        )?;
    }
    let mut decoded_bytes = 0_u64;
    let mut compressed_bytes = 0_u64;
    for path in &paths {
        let bytes = std::fs::read(path)?;
        decoded_bytes += bytes.len() as u64;
        if default_migration && path == &parent_path {
            continue;
        }
        let compressed = zstd::stream::encode_all(bytes.as_slice(), 1)?;
        compressed_bytes += compressed.len() as u64;
        std::fs::write(path.with_extension("jsonl.zst"), compressed)?;
        std::fs::remove_file(path)?;
    }
    let mut child_meta = codex_rollout::read_session_meta_line(&child_path).await?;
    child_meta.meta.forked_from_id = Some(parent_id);
    child_meta.meta.history_base = Some(cutoff);
    std::fs::write(
        &child_path,
        format!(
            "{}\n",
            serde_json::to_string(&RolloutLine {
                timestamp: "2025-01-03T14:00:01Z".to_string(),
                ordinal: Some(cutoff.end_ordinal_exclusive),
                item: RolloutItem::SessionMeta(Box::new(child_meta)),
            })?
        ),
    )?;
    Ok(Compressed348Fixture {
        home,
        parent_id,
        child_id,
        default_migration,
        contiguous,
        compressed_bytes,
        decoded_bytes,
        paths,
    })
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn compressed_348_fork_cutoff_materializer_and_cursor_diagnostic() -> Result<()> {
    use codex_protocol::protocol::EventMsg;
    use codex_rollout::RolloutItem;

    for contiguous in [false, true] {
        let fixture = build_compressed_348_source_fixture(contiguous, contiguous).await?;
        let child_path = app_test_support::rollout_path(
            fixture.home.path(),
            "2025-01-03T14-00-01",
            &fixture.child_id.to_string(),
        );
        let parent_meta = codex_rollout::read_session_meta_line(&child_path).await?;
        let cutoff = parent_meta.meta.history_base.expect("fork cutoff");
        eprintln!(
            "cutoff contiguous={contiguous} ordinal={} bytes={}",
            cutoff.end_ordinal_exclusive, cutoff.end_byte_offset
        );
        for index in 343..348 {
            let path = &fixture.paths[index];
            let bytes = if path.exists() {
                std::fs::read(path)?
            } else {
                zstd::decode_all(std::fs::File::open(path.with_extension("jsonl.zst"))?)?
            };
            let lines = std::str::from_utf8(&bytes)?
                .lines()
                .map(codex_rollout::parse_rollout_line)
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let ordinals = lines.iter().map(|line| line.ordinal).collect::<Vec<_>>();
            let refs = lines
                .iter()
                .filter_map(|line| match &line.item {
                    RolloutItem::RolloutReference(reference) => Some((
                        line.ordinal,
                        reference.rollout_path.clone(),
                        reference.segment_id,
                    )),
                    _ => None,
                })
                .collect::<Vec<_>>();
            eprintln!(
                "physical contiguous={contiguous} segment={index} path={} bytes={} ordinals={ordinals:?} refs={refs:?}",
                path.display(),
                bytes.len()
            );
            assert!(lines.iter().any(|line| matches!(&line.item, RolloutItem::EventMsg { event: EventMsg::TurnStarted(turn), .. } if turn.turn_id == format!("turn-{index}"))));
            if index == 347 {
                assert!(cutoff.end_byte_offset <= bytes.len() as u64);
                assert_eq!(bytes[cutoff.end_byte_offset as usize - 1], b'\n');
                let prefix = std::str::from_utf8(&bytes[..cutoff.end_byte_offset as usize])?;
                assert!(prefix.lines().all(|line| {
                    codex_rollout::parse_rollout_line(line)
                        .unwrap()
                        .ordinal
                        .unwrap()
                        < cutoff.end_ordinal_exclusive
                }));
                if contiguous {
                    assert!(
                        std::str::from_utf8(&bytes[cutoff.end_byte_offset as usize..])?
                            .contains("after-cutoff-private")
                    );
                    assert!(!prefix.contains("after-cutoff-private"));
                }
            }
        }
        let mut materializer =
            codex_rollout::BoundedRolloutMaterializer::new(fixture.home.path(), &child_path);
        for depth in [2, 4, 5, 6] {
            let result = materializer.materialize(depth).await?;
            let turns = result
                .lines
                .iter()
                .filter_map(|line| match &line.item {
                    RolloutItem::EventMsg {
                        event: EventMsg::TurnStarted(turn),
                        ..
                    } => Some((turn.turn_id.clone(), line.ordinal)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let late = result.lines.iter().any(|line| matches!(&line.item, RolloutItem::EventMsg { event: EventMsg::ItemCompleted(item), .. } if item.item.id() == "late-343"));
            let private = result.lines.iter().any(|line| matches!(&line.item, RolloutItem::EventMsg { event: EventMsg::ItemCompleted(item), .. } if item.item.id() == "after-cutoff-private"));
            eprintln!(
                "materialized contiguous={contiguous} depth={depth} older={} turns={turns:?} late={late} private={private}",
                result.has_older_reference
            );
            assert!(!private, "fork cutoff must exclude later parent item");
            assert_eq!(result.has_older_reference, true);
            if depth == 4 {
                assert_eq!(
                    turns.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
                    ["turn-344", "turn-345", "turn-346", "turn-347"]
                );
            }
            if depth == 5 {
                assert_eq!(
                    turns.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
                    ["turn-343", "turn-344", "turn-345", "turn-346", "turn-347"]
                );
                if contiguous {
                    assert!(late);
                }
            }
        }
        let mut app_server = TestAppServer::builder()
            .with_codex_home(fixture.home.path())
            .without_auto_env()
            .build_initialized()
            .await?;
        let request_id = app_server
            .send_thread_resume_request(ThreadResumeParams {
                thread_id: fixture.child_id.to_string(),
                exclude_turns: true,
                ..Default::default()
            })
            .await?;
        let _ = timeout(
            std::time::Duration::from_secs(240),
            app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
        )
        .await??;
        for cursor in [
            None,
            Some(r#"{"turnId":"turn-344","includeAnchor":false}"#.to_string()),
        ] {
            let request_id = app_server
                .send_thread_turns_list_request(ThreadTurnsListParams {
                    defer_images: false,
                    thread_id: fixture.child_id.to_string(),
                    cursor: cursor.clone(),
                    limit: Some(5),
                    sort_direction: Some(SortDirection::Desc),
                    items_view: Some(TurnItemsView::NotLoaded),
                })
                .await?;
            let response = timeout(
                std::time::Duration::from_secs(240),
                app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
            )
            .await??;
            let page = to_response::<TurnsPage>(response)?;
            let turns = page
                .data
                .iter()
                .map(|turn| turn.id.clone())
                .collect::<Vec<_>>();
            eprintln!(
                "cursor contiguous={contiguous} request={cursor:?} turns={turns:?} next={:?} backwards={:?}",
                page.next_cursor, page.backwards_cursor
            );
            if cursor.is_some() {
                assert!(
                    turns.iter().any(|turn| turn == "turn-343"),
                    "explicit historical cursor must reach turn-343"
                );
            }
        }
        app_server.send_sigterm()?;
        app_server.wait_for_exit().await?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn measure_compressed_348_sources(
    fixture: &Compressed348Fixture,
    program_label: &str,
    topology: &str,
    program: Option<&std::path::Path>,
) -> Result<Vec<String>> {
    let mut errors = Vec::new();
    let mut pids = std::collections::HashSet::new();
    let thread_id = if topology == "rotation" {
        fixture.parent_id
    } else {
        fixture.child_id
    };
    for label in ["first", "restart"] {
        let start = Instant::now();
        let mut builder = TestAppServer::builder()
            .with_codex_home(fixture.home.path())
            .without_auto_env();
        if let Some(program) = program {
            builder = builder.with_program(program);
        }
        let mut app_server = builder.build_initialized().await?;
        let pid = app_server.process_id().expect("app-server PID");
        assert!(pids.insert(pid));
        let startup = start.elapsed();
        let request_id = app_server
            .send_thread_resume_request(ThreadResumeParams {
                thread_id: thread_id.to_string(),
                exclude_turns: true,
                ..Default::default()
            })
            .await?;
        let response: ThreadResumeResponse = timeout(
            std::time::Duration::from_secs(240),
            app_server.read_response(request_id),
        )
        .await??;
        let resume = start.elapsed() - startup;
        assert_eq!(response.thread.id, thread_id.to_string());
        assert!(response.thread.turns.is_empty());
        if fixture.default_migration && fixture.contiguous {
            let original = if topology == "rotation" {
                fixture.paths[347].clone()
            } else {
                app_test_support::rollout_path(
                    fixture.home.path(),
                    "2025-01-03T14-00-01",
                    &fixture.child_id.to_string(),
                )
            };
            let selected = response
                .thread
                .path
                .as_ref()
                .expect("selected rollout path");
            eprintln!(
                "migration program={program_label} topology={topology} run={label} original={} selected={}",
                original.display(),
                selected.display()
            );
            assert_ne!(
                selected, &original,
                "default-on migration must publish a new selected rollout"
            );
            let meta = codex_rollout::read_session_meta_line(selected).await?;
            assert_eq!(meta.meta.id, thread_id);
            assert!(
                meta.meta.history_base.is_some(),
                "migrated selected rollout must name its predecessor"
            );
        }
        let request_id = app_server
            .send_thread_turns_list_request(ThreadTurnsListParams {
                defer_images: false,
                thread_id: thread_id.to_string(),
                cursor: None,
                limit: Some(5),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::NotLoaded),
            })
            .await?;
        let response = timeout(
            std::time::Duration::from_secs(240),
            app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
        )
        .await??;
        let page = to_response::<TurnsPage>(response)?;
        let actual = page
            .data
            .iter()
            .map(|turn| turn.id.clone())
            .collect::<Vec<_>>();
        let expected = (343..348)
            .rev()
            .map(|index| format!("turn-{index}"))
            .collect::<Vec<_>>();
        if actual != expected || page.next_cursor.is_none() {
            errors.push(format!("program={program_label} topology={topology} run={label}: expected {expected:?} and next cursor, got {actual:?}, next={:?}, backwards={:?}", page.next_cursor, page.backwards_cursor));
        }
        if let Some(cursor) = page.next_cursor {
            let request_id = app_server
                .send_thread_turns_list_request(ThreadTurnsListParams {
                    defer_images: false,
                    thread_id: thread_id.to_string(),
                    cursor: Some(cursor),
                    limit: Some(5),
                    sort_direction: Some(SortDirection::Desc),
                    items_view: Some(TurnItemsView::NotLoaded),
                })
                .await?;
            let response = timeout(
                std::time::Duration::from_secs(240),
                app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
            )
            .await??;
            let next = to_response::<TurnsPage>(response)?;
            let actual = next
                .data
                .iter()
                .map(|turn| turn.id.clone())
                .collect::<Vec<_>>();
            let expected = (338..343)
                .rev()
                .map(|index| format!("turn-{index}"))
                .collect::<Vec<_>>();
            if actual != expected || next.next_cursor.is_none() {
                errors.push(format!("program={program_label} topology={topology} run={label}: continuation expected {expected:?} and next cursor, got {actual:?}, next={:?}", next.next_cursor));
            }
        }
        if fixture.default_migration {
            for (turn_id, required, forbidden) in [
                ("turn-343", Some("late-343"), None),
                (
                    "turn-347",
                    Some("user-347"),
                    (topology == "fork").then_some("after-cutoff-private"),
                ),
            ] {
                let request_id = app_server
                    .send_thread_items_list_request(ThreadItemsListParams {
                        defer_images: false,
                        thread_id: thread_id.to_string(),
                        turn_id: Some(turn_id.to_string()),
                        cursor: None,
                        limit: Some(100),
                        sort_direction: Some(SortDirection::Asc),
                        defer_output: None,
                    })
                    .await?;
                let response = timeout(
                    std::time::Duration::from_secs(240),
                    app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
                )
                .await??;
                let items = to_response::<ThreadItemsListResponse>(response)?;
                let ids = items
                    .data
                    .iter()
                    .map(|item| item.item.id().to_string())
                    .collect::<Vec<_>>();
                if required.is_some_and(|id| !ids.iter().any(|actual| actual == id))
                    || forbidden.is_some_and(|id| ids.iter().any(|actual| actual == id))
                    || (topology == "rotation"
                        && turn_id == "turn-347"
                        && !ids.iter().any(|id| id == "after-cutoff-private"))
                {
                    errors.push(format!("program={program_label} topology={topology} run={label} turn={turn_id} item IDs={ids:?}"));
                }
            }
        }
        let total = start.elapsed();
        app_server.send_sigterm()?;
        app_server.wait_for_exit().await?;
        eprintln!(
            "app_server program={program_label} topology={topology} run={label} default_migration={} pid={pid} startup_ms={} resume_ms={} total_with_pages_ms={} compressed_bytes={} decoded_bytes={}",
            fixture.default_migration,
            startup.as_millis(),
            resume.as_millis(),
            total.as_millis(),
            fixture.compressed_bytes,
            fixture.decoded_bytes
        );
    }
    Ok(errors)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn uncertified_long_history_with_active_checkpoint_cold_resume_and_item_pages() -> Result<()>
{
    use std::io::Read;

    let fixture = SubagentHistoryFixture::new_with_segments(
        ThreadHistoryMode::Paginated,
        348,
        /*with_state_db*/ true,
        /*build_certificate*/ false,
        /*active_checkpoint*/ true,
    )
    .await?;
    let mut app_server = fixture.app_server().await?;
    let mut ancestor = fixture.active_rollout_path.clone();
    for _ in 0..8 {
        let meta = codex_rollout::read_session_meta_line_exact(&ancestor).await?;
        let base = meta
            .meta
            .history_base
            .expect("fixture has an older segment");
        ancestor = codex_rollout::find_rollout_path_by_rollout_id(
            fixture.codex_home.path(),
            base.thread_id,
        )
        .await?
        .expect("fixture ancestor exists");
    }
    let mut watch = watch_history_file_opens(&ancestor)?;
    let resume = ThreadResumeParams {
        thread_id: fixture.thread_id.to_string(),
        exclude_turns: true,
        ..Default::default()
    };
    let measured_timeout = std::time::Duration::from_secs(240);
    let start = Instant::now();
    let request_id = app_server
        .send_thread_resume_request(resume.clone())
        .await?;
    let cold: ThreadResumeResponse =
        timeout(measured_timeout, app_server.read_response(request_id)).await??;
    let cold_elapsed = start.elapsed();
    assert!(cold.thread.turns.is_empty());
    assert!(cold.turns_backwards_cursor.is_some());
    assert!(cold.items_backwards_cursor.is_some());
    let mut events = [0; 256];
    let cold_opened_older = match watch.read(&mut events) {
        Ok(n) => n != 0,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(error) => return Err(error.into()),
    };

    let start = Instant::now();
    let request_id = app_server.send_thread_resume_request(resume).await?;
    let warm: ThreadResumeResponse =
        timeout(measured_timeout, app_server.read_response(request_id)).await??;
    let warm_elapsed = start.elapsed();
    assert_eq!(cold.turns_backwards_cursor, warm.turns_backwards_cursor);
    assert_eq!(cold.items_backwards_cursor, warm.items_backwards_cursor);
    eprintln!(
        "348 segments with an active model checkpoint and no lineage certificate: cold={cold_elapsed:?}, warm={warm_elapsed:?}, older file opened during cold={cold_opened_older}"
    );
    // The old background rebuild started after five seconds even without an item request.
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    assert_eq!(
        watch.read(&mut events).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "idle resume must not start a full ancestor rebuild"
    );

    let backwards = warm
        .items_backwards_cursor
        .clone()
        .expect("warm resume item cursor");
    for cursor in [Some(backwards), None] {
        let start = Instant::now();
        let mut requests = Vec::new();
        for index in 343..348 {
            requests.push(
                app_server
                    .send_thread_items_list_request(ThreadItemsListParams {
                        defer_images: false,
                        thread_id: fixture.thread_id.to_string(),
                        turn_id: Some(format!("turn-{index}")),
                        cursor: cursor.clone().map(ThreadItemsListCursor::Opaque),
                        limit: Some(100),
                        sort_direction: Some(SortDirection::Desc),
                        defer_output: None,
                    })
                    .await?,
            );
        }
        for (index, request_id) in (343..348).zip(requests) {
            let response = timeout(
                measured_timeout,
                app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
            )
            .await??;
            let page = to_response::<ThreadItemsListResponse>(response)?;
            assert_eq!(page.data.len(), if index == 343 { 2 } else { 1 });
            let item = if index == 343 {
                assert_eq!(page.data[0].item.id(), "late-343");
                &page.data[1]
            } else {
                &page.data[0]
            };
            assert_eq!(item.item.id(), format!("user-{index}"));
            let ThreadItemPayload::UserMessage { content, .. } = &item.item.payload else {
                panic!("expected a user message");
            };
            assert_eq!(
                content,
                &[ApiUserInput::Text {
                    text: format!("segment {index}"),
                    text_elements: Vec::new(),
                }]
            );
            assert!(page.next_cursor.is_none());
        }
        eprintln!(
            "348 segments without an initial lineage certificate: five descending item pages (resume cursor={})={:?}",
            cursor.is_some(),
            start.elapsed()
        );
        assert_eq!(
            watch.read(&mut events).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "the five newest turns do not need the eighth predecessor"
        );
    }
    // Distinguish an unused predecessor from a watch on the wrong inode.
    drop(std::fs::File::open(&ancestor)?);
    assert!(watch.read(&mut events)? > 0);
    assert!(
        !cold_opened_older,
        "cold resume opened an unused older segment"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn watch_history_file_opens(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    // SAFETY: The descriptor is new and becomes owned by the returned File.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let watch = unsafe { std::fs::File::from_raw_fd(fd) };
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    // SAFETY: The descriptor is live and the path is NUL-terminated.
    if unsafe { libc::inotify_add_watch(watch.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(watch)
}

struct SubagentHistoryFixture {
    codex_home: TempDir,
    thread_id: ThreadId,
    active_rollout_path: PathBuf,
    history_mode: ThreadHistoryMode,
    boundary_agent_id: ThreadId,
}

impl SubagentHistoryFixture {
    async fn new(history_mode: ThreadHistoryMode) -> Result<Self> {
        Self::new_with_segments(history_mode, 7, false, false, false).await
    }

    async fn new_with_segments(
        history_mode: ThreadHistoryMode,
        segment_count: usize,
        with_state_db: bool,
        build_certificate: bool,
        active_checkpoint: bool,
    ) -> Result<Self> {
        assert!(segment_count == 0 || segment_count >= 7);
        assert!(!build_certificate || with_state_db);
        let codex_home = TempDir::new()?;
        MockResponsesConfig::new("http://127.0.0.1:1")
            .disable_feature(codex_features::Feature::BackgroundPaginatedRolloutMigration)
            .write(codex_home.path())?;
        let thread_id = ThreadId::new();
        let stale_agent_id = ThreadId::new();
        let recent_agent_id = ThreadId::new();
        let boundary_agent_id = ThreadId::new();
        let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().abs());
        let state_db = if with_state_db {
            Some(
                codex_state::StateRuntime::init(sqlite.clone(), "mock_provider".to_string())
                    .await?,
            )
        } else {
            None
        };
        let store = LocalThreadStore::new(
            LocalThreadStoreConfig {
                codex_home: codex_home.path().to_path_buf(),
                sqlite,
                default_model_provider_id: "mock_provider".to_string(),
            },
            state_db,
        );
        store
            .create_thread(CreateThreadParams {
                last_inherited_turn_id: None,
                creator_user_id: None,
                creator_account_id: None,
                session_id: thread_id.into(),
                thread_id,
                extra_config: None,
                forked_from_id: None,
                parent_thread_id: None,
                attached_thread: false,
                source: SessionSource::Cli,
                thread_source: None,
                originator: "subagent-history-projection-test".to_string(),
                base_instructions: BaseInstructions::default(),
                dynamic_tools: Vec::new(),
                selected_capability_roots: Vec::new(),
                multi_agent_version: None,
                history_mode,
                history_base: None,
                inherited_history_visibility: Default::default(),
                subagent_history_start_ordinal: None,
                persistence_mode: Default::default(),
                initial_rollout_ordinal: 0,
                initial_window_id: codex_protocol::ContextWindowId::new_uuid_v7(),
                runtime_workspace_roots: None,
                metadata: ThreadPersistenceMetadata {
                    cwd: Some(codex_home.path().to_path_buf()),
                    model_provider: "mock_provider".to_string(),
                    memory_mode: ThreadMemoryMode::Enabled,
                    rollout_image_mode: codex_rollout::RolloutImageMode::Inline,
                },
            })
            .await?;
        store
            .persist_thread(thread_id, PersistContext::Standard)
            .await?;

        for segment_index in 0..segment_count {
            let is_replaced = active_checkpoint
                && (segment_count - 5..segment_count - 1).contains(&segment_index);
            let turn_id = if is_replaced {
                format!("old-turn-{segment_index}")
            } else {
                format!("turn-{segment_index}")
            };
            let mut turn_items = vec![CoreTurnItem::UserMessage(UserMessageItem {
                id: format!("user-{segment_index}"),
                client_id: None,
                content: vec![codex_protocol::user_input::UserInput::Text {
                    text: format!("segment {segment_index}"),
                    text_elements: Vec::new(),
                }],
            })];
            match segment_index {
                0 => turn_items.push(collab_item(
                    "retained-old-spawn",
                    CollabAgentTool::SpawnAgent,
                    thread_id,
                    vec![recent_agent_id],
                )),
                1 => turn_items.extend([
                    subagent_activity_item(STALE_ACTIVITY_ID, stale_agent_id, "stale"),
                    collab_item(
                        STALE_SPAWN_ID,
                        CollabAgentTool::SpawnAgent,
                        thread_id,
                        vec![stale_agent_id],
                    ),
                    collab_item(
                        MIXED_SPAWN_ID,
                        CollabAgentTool::SpawnAgent,
                        thread_id,
                        vec![stale_agent_id, recent_agent_id],
                    ),
                ]),
                2 => turn_items.extend([
                    subagent_activity_item(BOUNDARY_ACTIVITY_ID, boundary_agent_id, "boundary"),
                    collab_item(
                        BOUNDARY_SPAWN_ID,
                        CollabAgentTool::SpawnAgent,
                        thread_id,
                        vec![boundary_agent_id],
                    ),
                ]),
                6 => turn_items.push(collab_item(
                    RECENT_INTERACTION_ID,
                    CollabAgentTool::SendInput,
                    thread_id,
                    vec![recent_agent_id],
                )),
                _ => {}
            }
            let mut rollout_items = Vec::with_capacity(turn_items.len() + 2);
            rollout_items.push(turn_started(&turn_id));
            rollout_items.extend(turn_items.into_iter().map(|item| {
                RolloutItem::EventMsg(EventMsg::ItemCompleted(ItemCompletedEvent {
                    content_token_count: None,
                    thread_id,
                    turn_id: turn_id.clone(),
                    item,
                    started_at_ms: Some(0),
                    completed_at_ms: 1,
                }))
            }));
            if history_mode == ThreadHistoryMode::Legacy {
                match segment_index {
                    1 => rollout_items.push(subagent_activity_event(
                        STALE_ACTIVITY_ID,
                        stale_agent_id,
                        "stale",
                    )),
                    2 => rollout_items.push(subagent_activity_event(
                        BOUNDARY_ACTIVITY_ID,
                        boundary_agent_id,
                        "boundary",
                    )),
                    _ => {}
                }
            }
            rollout_items.push(turn_completed(&turn_id));
            if active_checkpoint && segment_index + 1 == segment_count {
                for index in segment_count - 5..segment_count - 1 {
                    let turn_id = format!("turn-{index}");
                    rollout_items.push(turn_started(&turn_id));
                    rollout_items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
                        ItemCompletedEvent {
                            content_token_count: None,
                            thread_id,
                            turn_id: turn_id.clone(),
                            item: CoreTurnItem::UserMessage(UserMessageItem {
                                id: format!("user-{index}"),
                                client_id: None,
                                content: vec![codex_protocol::user_input::UserInput::Text {
                                    text: format!("segment {index}"),
                                    text_elements: Vec::new(),
                                }],
                            }),
                            started_at_ms: Some(0),
                            completed_at_ms: 1,
                        },
                    )));
                    rollout_items.push(turn_completed(&turn_id));
                }
                // An item can arrive after its turn completed and after another turn started.
                rollout_items.push(turn_started("next-turn"));
                rollout_items.push(RolloutItem::EventMsg(EventMsg::ItemCompleted(
                    ItemCompletedEvent {
                        content_token_count: None,
                        thread_id,
                        turn_id: format!("turn-{}", segment_count - 5),
                        item: CoreTurnItem::UserMessage(UserMessageItem {
                            id: "late-343".to_string(),
                            client_id: None,
                            content: vec![codex_protocol::user_input::UserInput::Text {
                                text: "late item".to_string(),
                                text_elements: Vec::new(),
                            }],
                        }),
                        started_at_ms: Some(0),
                        completed_at_ms: 1,
                    },
                )));
            }
            store
                .append_items(AppendThreadItemsParams {
                    thread_id,
                    items: rollout_items,
                })
                .await?;
            if segment_index + 1 < segment_count {
                let params = if active_checkpoint && segment_index + 2 == segment_count {
                    // This checkpoint defines the synthetic post-compaction model context.
                    // Without one, restoring model context may need older segments.
                    FreezeRolloutSegmentParams::rotate_checkpoint(
                        super::thread_fork::certified_indexed_fork_checkpoint(codex_home.path()),
                    )
                } else {
                    FreezeRolloutSegmentParams::rotate(Vec::new())
                };
                store.freeze_thread_segment(thread_id, params).await?;
            }
        }
        let active_rollout_path = store
            .read_thread(StoreReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await?
            .rollout_path
            .expect("persisted thread rollout path");
        store.shutdown_thread(thread_id).await?;
        if build_certificate {
            assert!(
                store
                    .rebuild_history_projection_with_certificate(thread_id)
                    .await?
            );
        }

        Ok(Self {
            codex_home,
            thread_id,
            active_rollout_path,
            history_mode,
            boundary_agent_id,
        })
    }

    async fn app_server(&self) -> Result<TestAppServer> {
        TestAppServer::builder()
            .with_codex_home(self.codex_home.path())
            .without_auto_env()
            .build_initialized()
            .await
    }

    async fn assert_stored_history_is_unfiltered(&self) -> Result<()> {
        let items = codex_rollout::materialize_rollout_items(
            self.codex_home.path(),
            self.active_rollout_path.as_path(),
        )
        .await?;
        let stored_item_ids = items
            .iter()
            .filter_map(|item| match item {
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(event),
                    ..
                } => Some(event.item.id()),
                RolloutItem::EventMsg {
                    event: EventMsg::SubAgentActivity(event),
                    ..
                } => Some(event.event_id.clone()),
                _ => None,
            })
            .collect::<std::collections::HashSet<_>>();
        assert!(stored_item_ids.contains(STALE_ACTIVITY_ID));
        if self.history_mode == ThreadHistoryMode::Paginated {
            assert!(stored_item_ids.contains(STALE_SPAWN_ID));
            assert!(stored_item_ids.contains(MIXED_SPAWN_ID));
        }
        Ok(())
    }
}

async fn read_thread_turns(
    app_server: &mut TestAppServer,
    thread_id: ThreadId,
) -> Result<Vec<Turn>> {
    let request_id = app_server
        .send_thread_read_request(ThreadReadParams {
            thread_id: thread_id.to_string(),
            include_turns: true,
        })
        .await?;
    let ThreadReadResponse { thread, .. } =
        timeout(READ_TIMEOUT, app_server.read_response(request_id)).await??;
    Ok(thread.turns)
}

async fn read_all_turn_pages(
    app_server: &mut TestAppServer,
    thread_id: ThreadId,
) -> Result<Vec<Turn>> {
    let mut cursor = None;
    let mut turns = Vec::new();
    loop {
        let request_id = app_server
            .send_thread_turns_list_request(ThreadTurnsListParams {
                defer_images: false,
                thread_id: thread_id.to_string(),
                cursor: cursor.clone(),
                limit: Some(1),
                sort_direction: Some(SortDirection::Asc),
                items_view: Some(TurnItemsView::Full),
            })
            .await?;
        let response: JSONRPCResponse = timeout(
            READ_TIMEOUT,
            app_server.read_stream_until_response_message(RequestId::Integer(request_id)),
        )
        .await??;
        let page = to_response::<TurnsPage>(response)?;
        turns.extend(page.data);
        let Some(next_cursor) = page.next_cursor else {
            return Ok(turns);
        };
        assert_ne!(cursor.as_ref(), Some(&next_cursor));
        cursor = Some(next_cursor);
    }
}

async fn read_resume_turns(
    app_server: &mut TestAppServer,
    thread_id: ThreadId,
) -> Result<Vec<Turn>> {
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.to_string(),
            exclude_turns: true,
            initial_turns_page: Some(ThreadResumeInitialTurnsPageParams {
                limit: Some(7),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            }),
            ..Default::default()
        })
        .await?;
    let ThreadResumeResponse {
        thread,
        initial_turns_page,
        ..
    } = timeout(READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert!(thread.turns.is_empty());
    Ok(initial_turns_page
        .expect("resume returns the requested full turns page")
        .data)
}

fn assert_projection_wiring(turns: &[Turn], fixture: &SubagentHistoryFixture) {
    let items = turns
        .iter()
        .flat_map(|turn| turn.items.iter())
        .collect::<Vec<_>>();
    assert!(!items.iter().any(|item| item.id() == STALE_ACTIVITY_ID));
    assert!(items.iter().any(|item| item.id() == BOUNDARY_ACTIVITY_ID));

    let boundary_activity = items
        .iter()
        .find(|item| item.id() == BOUNDARY_ACTIVITY_ID)
        .expect("fifth-newest activity remains");
    assert!(matches!(
        &boundary_activity.payload,
        ThreadItemPayload::SubAgentActivity { agent_thread_id, .. }
            if agent_thread_id == &fixture.boundary_agent_id.to_string()
    ));
}

fn collab_item(
    id: &str,
    tool: CollabAgentTool,
    sender_thread_id: ThreadId,
    receiver_thread_ids: Vec<ThreadId>,
) -> CoreTurnItem {
    let agents_states = receiver_thread_ids
        .iter()
        .copied()
        .map(|thread_id| (thread_id, AgentStatus::Running))
        .collect::<HashMap<_, _>>();
    CoreTurnItem::CollabAgentToolCall(CollabAgentToolCallItem {
        id: id.to_string(),
        tool,
        status: CollabAgentToolCallStatus::Completed,
        sender_thread_id,
        receiver_thread_ids,
        receiver_agents: Vec::new(),
        prompt: Some(id.to_string()),
        model: None,
        reasoning_effort: None,
        agents_states,
    })
}

fn subagent_activity_item(id: &str, agent_thread_id: ThreadId, path: &str) -> CoreTurnItem {
    CoreTurnItem::SubAgentActivity(SubAgentActivityItem {
        id: id.to_string(),
        model: None,
        reasoning_effort: None,
        kind: SubAgentActivityKind::Started,
        agent_thread_id,
        agent_path: AgentPath::try_from(format!("/root/{path}")).expect("valid test agent path"),
    })
}

fn subagent_activity_event(id: &str, agent_thread_id: ThreadId, path: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::SubAgentActivity(SubAgentActivityEvent {
        event_id: id.to_string(),
        model: None,
        reasoning_effort: None,
        occurred_at_ms: 1,
        agent_thread_id,
        agent_path: AgentPath::try_from(format!("/root/{path}")).expect("valid test agent path"),
        kind: SubAgentActivityKind::Started,
    }))
}

fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        client_turn_id: None,
        turn_attribution: None,
        turn_id: turn_id.to_string(),
        root_turn_id: None,
        trace_id: None,
        started_at: Some(10),
        model_context_window: None,
        collaboration_mode_kind: Default::default(),
    }))
}

fn turn_completed(turn_id: &str) -> RolloutItem {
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
    }))
}
