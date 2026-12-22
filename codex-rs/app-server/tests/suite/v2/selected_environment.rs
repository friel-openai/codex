use std::fs::OpenOptions;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_fake_rollout;
use app_test_support::create_final_assistant_message_sse_response;
use app_test_support::create_mock_responses_server_sequence;
use app_test_support::rollout_path;
use app_test_support::write_models_cache;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::Thread;
use codex_app_server_protocol::ThreadClosedNotification;
use codex_app_server_protocol::ThreadForkResponse;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadLoadedListParams;
use codex_app_server_protocol::ThreadLoadedListResponse;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadUnsubscribeParams;
use codex_app_server_protocol::ThreadUnsubscribeResponse;
use codex_app_server_protocol::ThreadUnsubscribeStatus;
use codex_app_server_protocol::TurnEnvironmentParams;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput as V2UserInput;
use codex_exec_server::LOCAL_ENVIRONMENT_ID;
use codex_features::Feature;
use codex_protocol::ThreadId;
use codex_protocol::models::PermissionProfile;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::ThreadSettingsAppliedEvent;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TurnEnvironmentRequest;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutRecorder;
use codex_shell_command::shell_detect::ShellType;
use codex_shell_command::shell_detect::detect_shell_type;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_absolute_path::test_support::PathBufExt;
use codex_utils_path_uri::LegacyAppPathString;
use codex_utils_path_uri::PathUri;
use core_test_support::responses;
use futures::SinkExt;
use pretty_assertions::assert_eq;
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use super::exec_server_test_support::accept_exec_server_environment;
use super::exec_server_test_support::read_exec_server_json;

const AGENTS_INSTRUCTIONS: &str = "selected environment workspace instructions";
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(10);
// Finish before an awaited remote instruction discovery could expire.
const LOCAL_CONVERSATION_TIMEOUT: Duration = Duration::from_secs(5);
const SAVED_USER_MESSAGE: &str = "Saved environment selection";
// Three stalled lookups share one 10-second deadline, not three sequential deadlines.
const BOUNDED_RESUME_TIMEOUT: Duration = Duration::from_secs(20);
const OPTIONAL_VERIFICATION_LOG_FILTER: &str = "warn,codex_core::environment_selection=debug";

fn write_mock_config(codex_home: &Path, server_uri: &str) -> std::io::Result<()> {
    MockResponsesConfig::new(server_uri)
        .with_root_config("compact_prompt = \"compact\"\nmodel_auto_compact_token_limit = 100000")
        .with_provider_config("supports_websockets = false")
        .write(codex_home)
}

#[test_case::test_case(false; "current_profile_narrows_roots")]
#[test_case::test_case(true; "explicit_current_roots")]
#[tokio::test]
async fn named_thread_preserves_explicit_remote_before_first_turn(
    supply_roots: bool,
) -> Result<()> {
    use codex_app_server_protocol::ThreadSetNameParams;
    use codex_app_server_protocol::ThreadSetNameResponse;

    let server = responses::start_mock_server().await;
    let home = TempDir::new()?;
    let workspace = TempDir::new()?;
    let root = workspace.path().canonicalize()?;
    let cwd = root.join("source");
    std::fs::create_dir(&cwd)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"sample\"\nurl = \"ws://{}\"\n",
            listener.local_addr()?
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_root_config("thread_unload_delay_secs = 0")
        .with_provider_config("supports_websockets = false")
        .with_extra_config(
            "[sandbox_workspace_write]\nexclude_tmpdir_env_var = true\nexclude_slash_tmp = true\n",
        )
        .write(home.path())?;
    let (stop, stopped) = oneshot::channel();
    let (process_events, mut process_requests) = mpsc::unbounded_channel();
    let worker = tokio::spawn(serve_quarantine_executor_with_terminal(
        listener,
        Some((
            PathUri::from_abs_path(&cwd.clone().abs()).join("AGENTS.md")?,
            AGENTS_INSTRUCTIONS,
        )),
        None,
        Some(("selected-worker-command", process_events)),
        stopped,
    ));
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let start = ThreadStartParams {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        permissions: Some(":workspace".to_string()),
        environments: Some(vec![TurnEnvironmentParams {
            environment_id: "sample".to_string(),
            cwd: LegacyAppPathString::from_path(&cwd),
            runtime_workspace_roots: Some(vec![LegacyAppPathString::from_path(&root)]),
        }]),
        ..Default::default()
    };
    let id = app.send_thread_start_request(start.clone()).await?;
    let untitled: ThreadStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let untouched_path = untitled.thread.path.context("untitled rollout path")?;
    assert!(!untouched_path.exists());
    let id = app
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: untitled.thread.id.clone(),
        })
        .await?;
    let _: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let _: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
    assert!(!untouched_path.exists());

    let id = app.send_thread_start_request(start).await?;
    let started: ThreadStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let id = app
        .send_thread_set_name_request(ThreadSetNameParams {
            thread_id: started.thread.id.clone(),
            name: "Synthetic named root".to_string(),
        })
        .await?;
    let _: ThreadSetNameResponse = timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let id = app
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: started.thread.id.clone(),
        })
        .await?;
    let _: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let _: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
    let id = app
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: started.thread.id.clone(),
            exclude_turns: true,
            runtime_workspace_roots: supply_roots
                .then(|| vec![LegacyAppPathString::from_path(&root)]),
            permissions: supply_roots.then(|| ":workspace".to_string()),
            ..Default::default()
        })
        .await?;
    let resumed: ThreadResumeResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(id)).await??;
    let environments = resumed.thread.environments.context("resumed selections")?;
    assert_eq!(environments.len(), 1);
    assert_eq!(environments[0].environment_id, "sample");
    assert_eq!(environments[0].cwd, LegacyAppPathString::from_path(&cwd));
    if supply_roots {
        assert_eq!(
            environments[0].runtime_workspace_roots,
            vec![LegacyAppPathString::from_path(&root)]
        );
    } else {
        assert!(environments[0].runtime_workspace_roots.is_empty());
    }
    let _responses = responses::mount_sse_sequence(
        &server,
        vec![request_secondary("selected-worker-command", "sample")],
    )
    .await;
    let id = app
        .send_turn_start_request(text_turn_params(
            started.thread.id,
            "Inspect selected worker",
        ))
        .await?;
    let _: serde_json::Value = timeout(DEFAULT_READ_TIMEOUT, app.read_response(id)).await??;
    let process = timeout(BOUNDED_RESUME_TIMEOUT, process_requests.recv())
        .await?
        .context("worker process/start")?;
    let sandbox: codex_exec_server::FileSystemSandboxContext =
        serde_json::from_value(process["params"]["sandbox"].clone())?;
    let root_uri = PathUri::from_abs_path(&root.clone().abs());
    assert_eq!(
        sandbox.workspace_roots,
        if supply_roots {
            vec![root_uri.clone()]
        } else {
            vec![]
        }
    );
    let policy = sandbox
        .permissions
        .materialize_project_roots_with_path_uris(&sandbox.workspace_roots)
        .file_system_sandbox_policy();
    assert_eq!(
        policy.entries.iter().any(|entry| {
            matches!(
                &entry.path,
                codex_protocol::permissions::FileSystemPath::Path { path } if path == &root_uri
            ) && entry.access.can_write()
        }),
        supply_roots
    );
    let policy_context = codex_protocol::permissions::FileSystemSandboxPolicyContext {
        cwd: &sandbox.cwd,
        workspace_roots: &sandbox.workspace_roots,
        user_home_dir: sandbox.user_home_dir.as_ref(),
        temporary_directories: sandbox.temporary_directories.as_deref(),
    };
    // A separate grant, such as /tmp in this fixture, can still allow writes
    // when current workspace roots have been narrowed to an empty list.
    if supply_roots {
        assert!(policy.can_write_path(&root_uri.join("note.txt")?, &policy_context));
    }
    stop.send(()).ok();
    worker.await??;
    Ok(())
}

fn text_turn_params(thread_id: String, prompt: &str) -> TurnStartParams {
    TurnStartParams {
        thread_id,
        input: vec![V2UserInput::Text {
            text: prompt.to_string(),
            text_elements: Vec::new(),
        }],
        ..Default::default()
    }
}

// Background reads can predate a turn. Request the worker so the model sees a fresh
// AGENTS.md before it can run a command, without blocking local turns on other workers.
fn request_secondary(call_id: &str, environment_id: &str) -> String {
    responses::sse(vec![
        responses::ev_response_created(call_id),
        responses::ev_exec_command_call_with_args(
            call_id,
            &json!({"cmd": "hostname -s", "environment_id": environment_id, "login": false}),
        ),
        responses::ev_completed(call_id),
    ])
}

fn assert_instruction_deferral(
    request: &responses::ResponsesRequest,
    call_id: &str,
    environment_id: &str,
) -> Result<()> {
    let (output, success) = request
        .function_call_output_content_and_success(call_id)
        .with_context(|| format!("verification response for {call_id}"))?;
    assert_ne!(success, Some(true));
    assert_eq!(
        output.context("instruction deferral text")?,
        format!(
            "Environment `{environment_id}` is verified. The command was not run; retry it after receiving the updated AGENTS.md instructions."
        )
    );
    Ok(())
}

async fn wait_for_optional_secondary_verification(
    app: &TestAppServer,
    environment_id: &str,
    previous_events: &[serde_json::Value],
    verified: bool,
) -> Result<()> {
    let message = if verified {
        "optional secondary executor verified"
    } else {
        "optional secondary executor verification failed"
    };
    app.wait_for_matching_json_log_event(
        &format!("`{message}` for `{environment_id}`"),
        |event| {
            event["fields"]["message"] == message
                && event["fields"]["environment_id"] == environment_id
                && !previous_events.contains(event)
        },
        DEFAULT_READ_TIMEOUT,
    )
    .await?;
    Ok(())
}

async fn register_inert_restart_workers(
    app: &mut TestAppServer,
    address: std::net::SocketAddr,
    count: usize,
) -> Result<()> {
    for index in 0..count {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({
                    "environmentId": format!("inert-{index:02}"),
                    "execServerUrl": format!("ws://{address}"),
                })),
            )
            .await?;
        let _: serde_json::Value =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    }
    Ok(())
}

async fn saved_restart_worker(
    path: &Path,
    environment_id: &str,
) -> Result<(serde_json::Value, bool, bool, Vec<serde_json::Value>)> {
    let history = RolloutRecorder::get_rollout_history(path).await?;
    let settings = history
        .get_rollout_items()
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(event),
                ..
            } => Some(&event.thread_settings),
            _ => None,
        })
        .context("saved thread settings")?;
    eprintln!(
        "saved active permission profile: {}",
        serde_json::to_value(&settings.active_permission_profile)?
    );
    let selections = settings
        .environments
        .as_ref()
        .context("saved environment selections")?;
    let selection = selections
        .environments
        .iter()
        .find(|selection| selection.environment_id == environment_id)
        .context("saved worker selection")?;
    Ok((
        serde_json::to_value(selection)?["config_source"].clone(),
        selection.startup_unavailable,
        selections.implicit_selection,
        selections
            .environments
            .iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<_, _>>()?,
    ))
}

async fn saved_restart_settings(path: &Path) -> Result<ThreadSettingsSnapshot> {
    RolloutRecorder::get_rollout_history(path)
        .await?
        .get_rollout_items()
        .iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(event),
                ..
            } => Some(event.thread_settings.clone()),
            _ => None,
        })
        .context("saved child settings")
}

/// Model a child saved before local-first explicit workers were deferred at startup.
async fn seed_previously_verified_worker(
    path: &Path,
    thread_id: ThreadId,
    environment_id: &str,
) -> Result<()> {
    let mut thread_settings = latest_owned_settings(path, thread_id).await?;
    let selections = thread_settings
        .environments
        .as_mut()
        .context("selections")?;
    assert!(!selections.implicit_selection);
    let worker = selections
        .environments
        .iter_mut()
        .find(|selection| selection.environment_id == environment_id)
        .context("explicit worker")?;
    worker.config_source = Default::default();
    worker.startup_unavailable = false;
    let (lines, _, errors) = RolloutRecorder::load_rollout_lines(path).await?;
    assert_eq!(errors, 0);
    let last = lines.last().context("child rollout")?;
    let line = codex_rollout::RolloutLine {
        timestamp: last.timestamp.clone(),
        ordinal: last.ordinal.map(|ordinal| ordinal + 1),
        item: RolloutItem::EventMsg(EventMsg::ThreadSettingsApplied(
            ThreadSettingsAppliedEvent {
                thread_id: Some(thread_id),
                thread_settings,
            },
        )),
    };
    let mut file = OpenOptions::new().append(true).open(path)?;
    writeln!(file, "{}", serde_json::to_string(&line)?)?;
    Ok(())
}

fn attach_child_metadata_predecessor(codex_home: &Path, child_path: &Path) -> Result<PathBuf> {
    let mut child = BufReader::new(std::fs::File::open(child_path)?);
    let mut child_header = Vec::new();
    child.read_until(b'\n', &mut child_header)?;
    let mut child_line = codex_rollout::parse_rollout_line_bytes(&child_header)?;
    assert_eq!(child_line.ordinal, Some(0));
    let RolloutItem::SessionMeta(child_meta) = &child_line.item else {
        anyhow::bail!("child rollout starts without session metadata");
    };
    assert!(child_meta.meta.history_base.is_none());
    assert!(child_meta.meta.forked_from_id.is_none());
    let child_id = child_meta.meta.id;
    let predecessor_id = ThreadId::new();
    let predecessor_filename =
        codex_rollout::history_rollout_path_with_rollout_id(child_path, predecessor_id)
            .context("rotated child predecessor path")?;
    let filename = predecessor_filename
        .file_name()
        .context("predecessor filename")?;
    let (year, month, day) =
        codex_rollout::rollout_date_parts(filename).context("predecessor date")?;
    let predecessor_directory = codex_home
        .join(codex_rollout::SESSIONS_SUBDIR)
        .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR)
        .join(year)
        .join(month)
        .join(day);
    std::fs::create_dir_all(&predecessor_directory)?;
    let predecessor_path = predecessor_directory.join(filename);
    assert_eq!(
        codex_rollout::thread_id_from_path(&predecessor_path),
        Some(child_id)
    );
    assert_eq!(
        codex_rollout::rollout_id_from_path(&predecessor_path),
        Some(predecessor_id)
    );
    let mut predecessor_line = child_line.clone();
    let RolloutItem::SessionMeta(predecessor_meta) = &mut predecessor_line.item else {
        unreachable!("the child header was checked above");
    };
    predecessor_meta.meta.segment_id = Some(codex_protocol::SegmentId::new());
    let mut predecessor = serde_json::to_vec(&predecessor_line)?;
    predecessor.push(b'\n');
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&predecessor_path)?
        .write_all(&predecessor)?;
    child_line.ordinal = Some(1);
    let RolloutItem::SessionMeta(child_meta) = &mut child_line.item else {
        unreachable!("the child header was checked above");
    };
    if let Some(start) = &mut child_meta.meta.subagent_history_start_ordinal {
        *start = start
            .checked_add(1)
            .context("child history ordinal overflow")?;
    }
    child_meta.meta.history_base = Some(codex_protocol::protocol::HistoryPosition {
        thread_id: predecessor_id,
        end_ordinal_exclusive: 1,
        end_byte_offset: u64::try_from(predecessor.len())?,
    });
    let mut rewritten = serde_json::to_vec(&child_line)?;
    rewritten.push(b'\n');
    let mut tail = String::new();
    child.read_to_string(&mut tail)?;
    for (index, encoded) in tail.lines().enumerate() {
        let mut line = codex_rollout::parse_rollout_line(encoded)?;
        let old_ordinal = u64::try_from(index)?
            .checked_add(1)
            .context("ordinal overflow")?;
        assert_eq!(line.ordinal, Some(old_ordinal));
        assert!(!matches!(
            &line.item,
            RolloutItem::RolloutReference(_) | RolloutItem::Compacted(_)
        ));
        line.ordinal = Some(old_ordinal.checked_add(1).context("ordinal overflow")?);
        serde_json::to_writer(&mut rewritten, &line)?;
        rewritten.push(b'\n');
    }
    std::fs::write(child_path, rewritten)?;
    Ok(predecessor_path)
}

async fn clear_synthetic_child_projection(codex_home: &Path, child_id: &str) -> Result<()> {
    let history_db = codex_state::SqliteConfig::new_for_testing(codex_home.to_path_buf().abs())
        .thread_history_db_path();
    if !history_db.exists() {
        return Ok(());
    }
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(history_db),
    )
    .await?;
    let mut transaction = pool.begin().await?;
    for statement in [
        "DELETE FROM thread_items WHERE thread_id = ?",
        "DELETE FROM thread_turns WHERE thread_id = ?",
        "DELETE FROM thread_history_projection_state WHERE thread_id = ?",
    ] {
        sqlx::query(statement)
            .bind(child_id)
            .execute(&mut *transaction)
            .await?;
    }
    transaction.commit().await?;
    pool.close().await;
    Ok(())
}

fn response_input_contains_call_output(
    request: &wiremock::Request,
    call_id: &str,
    text: Option<&str>,
) -> bool {
    serde_json::from_slice::<serde_json::Value>(&request.body)
        .ok()
        .and_then(|body| body["input"].as_array().cloned())
        .is_some_and(|input| {
            input.iter().any(|item| {
                item["type"] == "custom_tool_call_output"
                    && item["call_id"] == call_id
                    && text
                        .is_none_or(|text| item["output"].to_string().to_lowercase().contains(text))
            })
        })
}

#[tokio::test]
async fn thread_start_reports_selected_environment_metadata() -> Result<()> {
    let server = responses::start_mock_server().await;
    let codex_home = TempDir::new()?;
    write_mock_config(codex_home.path(), &server.uri())?;
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let selected_workspace_roots = app_server
        .auto_env()?
        .selection()
        .workspace_roots
        .iter()
        .filter_map(|root| root.to_abs_path().ok())
        .collect::<Vec<_>>();

    let ThreadStartResponse {
        cwd,
        runtime_workspace_roots,
        active_permission_profile,
        ..
    } = app_server
        .start_thread(ThreadStartParams::default())
        .await?;
    let host_cwd = codex_home.path().canonicalize()?;
    let cwd = cwd.as_path().canonicalize()?;
    assert_eq!(
        (cwd, runtime_workspace_roots, active_permission_profile),
        (
            // TODO(anp): Return the selected environment's native cwd from thread/start.
            host_cwd,
            LegacyAppPathString::from_abs_paths(&selected_workspace_roots),
            // TODO(anp): Report the implicit built-in permission profile instead of None.
            None,
        )
    );

    Ok(())
}

#[tokio::test]
async fn thread_start_reports_selected_environment_instruction_source() -> Result<()> {
    let server = responses::start_mock_server().await;
    let response_mock = responses::mount_sse_once(
        &server,
        responses::sse(vec![
            responses::ev_response_created("resp-1"),
            responses::ev_assistant_message("msg-1", "done"),
            responses::ev_completed("resp-1"),
        ]),
    )
    .await;
    let codex_home = TempDir::new()?;
    write_mock_config(codex_home.path(), &server.uri())?;
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let (agents_source, environment_cwd) = {
        let auto_env = app_server.auto_env()?;
        let environment_cwd = auto_env.selection().cwd.clone();
        let agents_source = environment_cwd.join("AGENTS.md")?;
        auto_env
            .environment()
            .get_filesystem()
            .write_file(
                &agents_source,
                AGENTS_INSTRUCTIONS.as_bytes().to_vec(),
                Default::default(),
                /*sandbox*/ None,
            )
            .await?;
        (agents_source, environment_cwd)
    };

    let response = app_server
        .start_thread(ThreadStartParams::default())
        .await?;

    assert_eq!(response.instruction_sources, vec![agents_source.into()]);
    timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(
            response.thread.id,
            "inspect workspace instructions",
        )),
    )
    .await??;

    let user_context = response_mock.single_request().message_input_texts("user");
    let instructions = user_context
        .iter()
        .find(|text| text.starts_with("# AGENTS.md instructions"))
        .context("selected environment instructions should be model visible")?;
    let expected_instructions = format!(
        "# AGENTS.md instructions for {}\n\n<INSTRUCTIONS>\n{AGENTS_INSTRUCTIONS}\n</INSTRUCTIONS>",
        environment_cwd.inferred_native_path_string()
    );
    assert_eq!(instructions, &expected_instructions);

    Ok(())
}

#[tokio::test]
async fn thread_start_keeps_healthy_defaults_when_secondary_instruction_discovery_stalls()
-> Result<()> {
    use codex_app_server_protocol::ThreadReadParams;
    use codex_app_server_protocol::ThreadReadResponse;
    use codex_app_server_protocol::TurnStatus;

    const THREAD_START_TIMEOUT: Duration = Duration::from_secs(20);
    const LOCAL_INSTRUCTIONS: &str = "local workspace instructions";
    const PROJECTLESS_INSTRUCTIONS: &str = "projectless workspace instructions";
    const REMAINING_INSTRUCTIONS: &str = "instructions from the unaffected secondary";
    const QUARANTINED_EXEC_CALL: &str = "exec-on-quarantined-secondary";

    let server = responses::start_mock_server().await;
    let response_mock = responses::mount_sse_sequence(
        &server,
        [
            "explicit-environment-echo",
            "implicit-environments",
            "projectless-composer",
        ]
        .into_iter()
        .enumerate()
        .flat_map(|(index, id)| {
            [
                request_secondary(&format!("healthy-{index}"), "healthy"),
                request_secondary(&format!("remaining-{index}"), "remaining"),
                responses::sse(vec![
                    responses::ev_response_created(id),
                    responses::ev_assistant_message(id, "done"),
                    responses::ev_completed(id),
                ]),
            ]
        })
        .chain([
            create_final_assistant_message_sse_response("moved back")?,
            request_secondary("remaining-after-quarantine", "remaining"),
            responses::sse(vec![
                responses::ev_response_created("quarantined-exec"),
                responses::ev_exec_command_call_with_args(
                    QUARANTINED_EXEC_CALL,
                    &json!({"cmd": "echo must-not-start", "environment_id": "healthy", "login": false}),
                ),
                responses::ev_completed("quarantined-exec"),
            ]),
            create_final_assistant_message_sse_response("continued in the local workspace")?,
        ])
        .collect(),
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), LOCAL_INSTRUCTIONS)?;
    let workspace_uri = PathUri::from_abs_path(&workspace);
    let local_source = workspace_uri.join("AGENTS.md")?;
    let healthy_source = workspace_uri.join("AGENTS.override.md")?;
    let remaining_source = workspace_uri.join("AGENTS.remaining.md")?;

    let healthy = TcpListener::bind("127.0.0.1:0").await?;
    let remaining = TcpListener::bind("127.0.0.1:0").await?;
    let stalled = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"healthy\"\nurl = \"ws://{}\"\n\n\
             [[environments]]\nid = \"remaining\"\nurl = \"ws://{}\"\n\n\
             [[environments]]\nid = \"stalled\"\nurl = \"ws://{}\"\n",
            healthy.local_addr()?,
            remaining.local_addr()?,
            stalled.local_addr()?,
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .with_root_config("project_doc_fallback_filenames = [\"AGENTS.remaining.md\"]")
        .with_extra_config(&format!(
            "[mcp_servers.stalled_process]\ncommand = \"must-not-start\"\n\
             cwd = {}\nenvironment_id = \"stalled\"\nrequired = true\n",
            json!(workspace.to_string_lossy()),
        ))
        .write(codex_home.path())?;

    let (stop_healthy, healthy_stop) = oneshot::channel();
    let (stop_remaining, remaining_stop) = oneshot::channel();
    let (stop_stalled, stalled_stop) = oneshot::channel();
    let (fail_healthy_metadata, healthy_metadata_failure) = oneshot::channel();
    let (healthy_metadata_error, healthy_metadata_error_seen) = oneshot::channel();
    let healthy_server = tokio::spawn(serve_quarantine_executor(
        healthy,
        Some((healthy_source.clone(), AGENTS_INSTRUCTIONS)),
        Some((healthy_metadata_failure, healthy_metadata_error)),
        healthy_stop,
    ));
    let remaining_server = tokio::spawn(serve_quarantine_executor(
        remaining,
        Some((remaining_source.clone(), REMAINING_INSTRUCTIONS)),
        None,
        remaining_stop,
    ));
    let stalled_server = tokio::spawn(serve_quarantine_executor(stalled, None, None, stalled_stop));
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let start = ThreadStartParams {
        cwd: Some(workspace.to_string_lossy().into_owned()),
        ephemeral: Some(true),
        ..Default::default()
    };
    let denied = TurnEnvironmentParams {
        environment_id: "stalled".to_string(),
        cwd: LegacyAppPathString::from_path(workspace.as_path()),
        runtime_workspace_roots: None,
    };
    let other_workspace_dir = TempDir::new()?;
    let other_workspace = other_workspace_dir.path().canonicalize()?;
    let projectless_cwd = other_workspace.join("project");
    std::fs::create_dir(&projectless_cwd)?;
    std::fs::write(projectless_cwd.join("AGENTS.md"), PROJECTLESS_INSTRUCTIONS)?;

    let mut projectless_thread = None;
    for (index, label) in ["Desktop echo", "cwd only", "projectless composer"]
        .into_iter()
        .enumerate()
    {
        let previous_events = app_server.json_log_events()?;
        let request_id = app_server.send_thread_start_request(start.clone()).await?;
        let response: ThreadStartResponse = timeout(
            LOCAL_CONVERSATION_TIMEOUT,
            app_server.read_response(request_id),
        )
        .await??;
        let thread_id = response.thread.id;
        let mut reported = response
            .thread
            .environments
            .context("thread/start should report its selected environments")?;
        let mut reported_ids = reported
            .iter()
            .map(|environment| environment.environment_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(reported_ids.first().copied(), Some(LOCAL_ENVIRONMENT_ID));
        reported_ids.sort_unstable();
        assert_eq!(
            reported_ids,
            ["healthy", LOCAL_ENVIRONMENT_ID, "remaining", "stalled"],
        );
        assert_eq!(
            response.instruction_sources,
            [LegacyAppPathString::from(local_source.clone())]
        );
        for environment_id in ["healthy", "remaining"] {
            wait_for_optional_secondary_verification(
                &app_server,
                environment_id,
                &previous_events,
                /*verified*/ true,
            )
            .await?;
        }
        let projectless = index == 2;
        let local_cwd = if projectless {
            // The projectless composer changes only the primary local entry.
            reported[0].cwd = LegacyAppPathString::from_path(&projectless_cwd);
            reported[0].runtime_workspace_roots =
                vec![LegacyAppPathString::from_path(&other_workspace)];
            projectless_cwd.clone()
        } else {
            workspace.to_path_buf()
        };
        let echoed: Vec<_> = reported
            .iter()
            .cloned()
            .map(|environment| TurnEnvironmentParams {
                environment_id: environment.environment_id,
                cwd: environment.cwd,
                runtime_workspace_roots: Some(environment.runtime_workspace_roots),
            })
            .collect();
        let stalled_index = echoed
            .iter()
            .position(|environment| environment.environment_id == "stalled")
            .context("thread/start should report its unavailable secondary")?;
        let completed = timeout(
            DEFAULT_READ_TIMEOUT,
            app_server.start_turn_and_wait_for_completion(TurnStartParams {
                cwd: Some(local_cwd.clone()),
                environments: (index != 1).then(|| echoed.clone()),
                ..text_turn_params(thread_id.clone(), label)
            }),
        )
        .await??;
        assert_eq!(completed.turn.status, TurnStatus::Completed);
        let requests = response_mock.requests();
        assert_eq!(requests.len(), (index + 1) * 3);
        let turn = &requests[index * 3..];
        assert_instruction_deferral(&turn[1], &format!("healthy-{index}"), "healthy")?;
        assert_instruction_deferral(&turn[2], &format!("remaining-{index}"), "remaining")?;
        let input = turn[2].message_input_texts("user");
        let current = input
            .iter()
            .rfind(|text| text.starts_with("# AGENTS.md instructions"))
            .context("instructions after both workers were verified")?;
        let local_instructions = if projectless {
            PROJECTLESS_INSTRUCTIONS
        } else {
            LOCAL_INSTRUCTIONS
        };
        let initial = turn[0].message_input_texts("user");
        assert!(initial.iter().any(|text| text.contains(local_instructions)));
        assert!(initial.iter().all(|text| {
            !text.contains(AGENTS_INSTRUCTIONS) && !text.contains(REMAINING_INSTRUCTIONS)
        }));
        assert!(
            turn[1]
                .message_input_texts("user")
                .iter()
                .any(|text| text.contains(AGENTS_INSTRUCTIONS))
        );
        for expected in [
            local_instructions,
            AGENTS_INSTRUCTIONS,
            REMAINING_INSTRUCTIONS,
        ] {
            assert!(current.contains(expected), "{input:?}");
        }

        if projectless {
            assert!(!input.iter().any(|text| text.contains(LOCAL_INSTRUCTIONS)));
            let request_id = app_server
                .send_thread_read_request(ThreadReadParams {
                    thread_id: thread_id.clone(),
                    include_turns: false,
                })
                .await?;
            let updated: ThreadReadResponse =
                timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
            assert_eq!(updated.thread.environments, Some(reported));

            let mut promoted = echoed.clone();
            promoted.swap(0, stalled_index);
            let mut moved = echoed.clone();
            moved[0].cwd = LegacyAppPathString::from_path(workspace.as_path());
            moved[stalled_index].cwd = LegacyAppPathString::from_path(&other_workspace);
            let mut rerooted = echoed.clone();
            rerooted[stalled_index].runtime_workspace_roots =
                Some(vec![LegacyAppPathString::from_path(&other_workspace)]);
            for (label, cwd, environments) in [
                (
                    "request only the stalled executor",
                    local_cwd.clone(),
                    vec![echoed[stalled_index].clone()],
                ),
                ("promote the stalled executor", local_cwd.clone(), promoted),
                (
                    "move the stalled executor cwd",
                    workspace.to_path_buf(),
                    moved,
                ),
                (
                    "change the stalled executor roots",
                    local_cwd.clone(),
                    rerooted,
                ),
                (
                    "change the fallback cwd",
                    other_workspace.clone(),
                    echoed.clone(),
                ),
            ] {
                let denied_id = environments
                    .iter()
                    .find(|environment| environment.environment_id != LOCAL_ENVIRONMENT_ID)
                    .context("an explicit request for an unavailable secondary")?
                    .environment_id
                    .clone();
                let request_id = app_server
                    .send_turn_start_request(TurnStartParams {
                        cwd: Some(cwd),
                        environments: Some(environments),
                        ..text_turn_params(thread_id.clone(), label)
                    })
                    .await?;
                let error = timeout(
                    DEFAULT_READ_TIMEOUT,
                    app_server.read_stream_until_error_message(RequestId::Integer(request_id)),
                )
                .await??;
                assert_eq!(error.error.code, -32600, "{label}");
                assert_eq!(
                    error.error.message,
                    format!(
                        "invalid thread settings override: invalid value for `environments`: `{denied_id}` is not in the allowed set owner-provided environment configuration (set by <unspecified>)"
                    ),
                    "{label}"
                );
            }
            assert_eq!(response_mock.requests().len(), requests.len());
            projectless_thread = Some((thread_id, echoed));
        }
    }

    let request_id = app_server
        .send_thread_start_request(ThreadStartParams {
            environments: Some(vec![denied]),
            ..start.clone()
        })
        .await?;
    let error = timeout(
        THREAD_START_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(request_id)),
    )
    .await??;
    assert_eq!(error.error.code, -32600);
    assert!(
        error.error.message.contains(
            "Environment `stalled` did not complete executor readiness and AGENTS.md discovery."
        ),
        "{error:?}",
    );

    let (thread_id, mut environments) = projectless_thread.context("projectless thread")?;
    let healthy_selection = environments
        .iter()
        .find(|environment| environment.environment_id == "healthy")
        .context("the healthy secondary should still be selected")?
        .clone();
    let original_local_path = LegacyAppPathString::from_path(workspace.as_path());
    environments[0].cwd = original_local_path.clone();
    environments[0].runtime_workspace_roots = Some(vec![original_local_path]);
    let previous_events = app_server.json_log_events()?;
    let before_move = response_mock.requests().len();
    fail_healthy_metadata
        .send(())
        .expect("healthy fixture is still running");
    let primed = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(TurnStartParams {
            cwd: Some(workspace.to_path_buf()),
            environments: Some(environments.clone()),
            ..text_turn_params(
                thread_id.clone(),
                "Move back to the original local workspace",
            )
        }),
    )
    .await??;
    assert_eq!(primed.turn.status, TurnStatus::Completed);
    timeout(DEFAULT_READ_TIMEOUT, healthy_metadata_error_seen).await??;
    wait_for_optional_secondary_verification(
        &app_server,
        "remaining",
        &previous_events,
        /*verified*/ true,
    )
    .await?;
    let completed = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Try the quarantined executor, then continue locally",
        )),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);

    let requests = responses::received_responses_requests(&server).await;
    assert_eq!(requests.len(), before_move + 4);
    let last_turn = &requests[before_move + 1..];
    assert_instruction_deferral(&last_turn[1], "remaining-after-quarantine", "remaining")?;
    assert!(
        last_turn[1].body_json()["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == "exec_command"))
    );
    let instructions = last_turn[1].message_input_texts("user");
    let root = workspace_uri.inferred_native_path_string();
    let expected = format!(
        "# AGENTS.md instructions\n\n<INSTRUCTIONS>\nThese AGENTS.md instructions replace all previously provided AGENTS.md instructions.\n\nfor `local` with root {root}\n\n{LOCAL_INSTRUCTIONS}\n\nfor `remaining` with root {root}\n\n{REMAINING_INSTRUCTIONS}\n</INSTRUCTIONS>",
    );
    assert_eq!(
        instructions
            .iter()
            .rfind(|text| text.starts_with("# AGENTS.md instructions")),
        Some(&expected),
    );
    let (output, success) = last_turn[2]
        .function_call_output_content_and_success(QUARANTINED_EXEC_CALL)
        .context("quarantined exec_command output")?;
    let output = output.context("quarantined exec_command denial text")?;
    assert_ne!(success, Some(true));
    assert_eq!(
        output,
        "Environment `healthy` was not admitted; the command was not run: project instruction discovery or read failed due to an I/O error",
    );
    assert!(!output.contains("test executor cannot read AGENTS.override.md metadata"));
    let request_id = app_server
        .send_thread_read_request(ThreadReadParams {
            thread_id,
            include_turns: false,
        })
        .await?;
    let saved: ThreadReadResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    let saved = saved.thread.environments.context("saved environments")?;
    assert_eq!(
        saved
            .iter()
            .map(|selection| (
                &selection.environment_id,
                &selection.cwd,
                &selection.runtime_workspace_roots
            ))
            .collect::<Vec<_>>(),
        environments
            .iter()
            .map(|selection| (
                &selection.environment_id,
                &selection.cwd,
                selection
                    .runtime_workspace_roots
                    .as_ref()
                    .expect("explicit roots")
            ))
            .collect::<Vec<_>>(),
    );

    let request_id = app_server
        .send_thread_start_request(ThreadStartParams {
            environments: Some(vec![healthy_selection]),
            ..start
        })
        .await?;
    let error = timeout(
        THREAD_START_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(request_id)),
    )
    .await??;
    assert_eq!(error.error.code, -32600);
    assert!(
        error.error.message.contains("Environment `healthy`")
            && error.error.message.contains("AGENTS.md"),
        "{error:?}",
    );
    assert_eq!(
        responses::received_responses_requests(&server).await.len(),
        requests.len()
    );

    let _ = stop_healthy.send(());
    let _ = stop_remaining.send(());
    let _ = stop_stalled.send(());
    timeout(DEFAULT_READ_TIMEOUT, healthy_server).await???;
    timeout(DEFAULT_READ_TIMEOUT, remaining_server).await???;
    let stalled_metadata_requests = timeout(DEFAULT_READ_TIMEOUT, stalled_server).await???;
    assert!(stalled_metadata_requests > 0);
    Ok(())
}

#[tokio::test]
async fn later_turn_denies_stdin_for_terminal_in_quarantined_default_secondary() -> Result<()> {
    use codex_app_server_protocol::ThreadReadParams;
    use codex_app_server_protocol::ThreadReadResponse;
    use codex_app_server_protocol::TurnStatus;

    const REMOTE_ID: &str = "quarantined";
    const OPEN_CALL: &str = "open-remote-terminal";
    const WRITE_CALL: &str = "write-to-prior-terminal";
    const LOCAL_CALL: &str = "exec-in-local-workspace";
    const LOCAL_MARKER: &str = "local-terminal-quarantine-marker";
    const LOCAL_INSTRUCTIONS: &str = "controller workspace instructions";
    const REMAINING_INSTRUCTIONS: &str = "unaffected secondary workspace instructions";

    let server = responses::start_mock_server().await;
    let warm = responses::mount_sse_sequence(
        &server,
        vec![
            request_secondary("verify-terminal", REMOTE_ID),
            responses::sse(vec![
                responses::ev_response_created("open-terminal"),
                responses::ev_exec_command_call_with_args(
                    OPEN_CALL,
                    &json!({
                        "cmd": "cat",
                        "environment_id": REMOTE_ID,
                        "login": false,
                        "tty": true,
                        "yield_time_ms": 250,
                    }),
                ),
                responses::ev_completed("open-terminal"),
            ]),
            create_final_assistant_message_sse_response("remote terminal is open")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), LOCAL_INSTRUCTIONS)?;
    let workspace_uri = PathUri::from_abs_path(&workspace);
    let local_source = workspace_uri.join("AGENTS.md")?;
    let remote_source = workspace_uri.join("AGENTS.override.md")?;
    let remaining_source = workspace_uri.join("AGENTS.remaining.md")?;
    let remote = TcpListener::bind("127.0.0.1:0").await?;
    let remaining = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"{REMOTE_ID}\"\nurl = \"ws://{}\"\n\n\
             [[environments]]\nid = \"remaining\"\nurl = \"ws://{}\"\n",
            remote.local_addr()?,
            remaining.local_addr()?,
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .with_root_config("project_doc_fallback_filenames = [\"AGENTS.remaining.md\"]")
        // Exercise the quarantine check even when terminal input needs no approval.
        .disable_feature(Feature::WriteStdinApproval)
        .write(codex_home.path())?;
    let (stop_remote, remote_stop) = oneshot::channel();
    let (stop_remaining, remaining_stop) = oneshot::channel();
    let (enable_fault, fault) = oneshot::channel();
    let (metadata_error, metadata_error_seen) = oneshot::channel();
    let (terminal_events, mut terminal_requests) = mpsc::unbounded_channel();
    let remote_server = tokio::spawn(serve_quarantine_executor_with_terminal(
        remote,
        Some((remote_source.clone(), AGENTS_INSTRUCTIONS)),
        Some((fault, metadata_error)),
        Some((OPEN_CALL, terminal_events)),
        remote_stop,
    ));
    let remaining_server = tokio::spawn(serve_quarantine_executor(
        remaining,
        Some((remaining_source.clone(), REMAINING_INSTRUCTIONS)),
        None,
        remaining_stop,
    ));
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let start_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let start: ThreadStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(start_id)).await??;
    let thread_id = start.thread.id;
    let saved_environments = start.thread.environments.context("default selections")?;
    let mut reported_ids = saved_environments
        .iter()
        .map(|selection| selection.environment_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(reported_ids.first().copied(), Some(LOCAL_ENVIRONMENT_ID));
    reported_ids.sort_unstable();
    assert_eq!(reported_ids, [LOCAL_ENVIRONMENT_ID, REMOTE_ID, "remaining"]);
    assert_eq!(
        start.instruction_sources,
        [LegacyAppPathString::from(local_source)]
    );
    for environment_id in [REMOTE_ID, "remaining"] {
        wait_for_optional_secondary_verification(&app, environment_id, &[], /*verified*/ true)
            .await?;
    }
    let opened = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Open a terminal on the secondary executor.",
        )),
    )
    .await??;
    assert_eq!(opened.turn.status, TurnStatus::Completed);
    let requests = warm.requests();
    assert_eq!(requests.len(), 3);
    assert_instruction_deferral(&requests[1], "verify-terminal", REMOTE_ID)?;
    assert!(
        requests[1]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );
    let (output, success) = requests[2]
        .function_call_output_content_and_success(OPEN_CALL)
        .context("remote terminal output")?;
    assert_ne!(success, Some(false));
    let session_id: i32 = output
        .context("remote terminal response text")?
        .lines()
        .find_map(|line| line.strip_prefix("Process running with session ID "))
        .context("the remote terminal must still be running")?
        .parse()?;
    let remote_start = timeout(DEFAULT_READ_TIMEOUT, terminal_requests.recv())
        .await?
        .context("remote process/start RPC")?;
    assert_eq!(remote_start["method"], "process/start");
    assert_eq!(remote_start["params"]["metadata"]["threadId"], thread_id);
    assert_eq!(remote_start["params"]["metadata"]["toolCallId"], OPEN_CALL);
    assert_eq!(remote_start["params"]["cwd"], json!(workspace_uri));
    assert_eq!(remote_start["params"]["tty"], true);
    assert!(
        remote_start["params"]["processId"]
            .as_str()
            .context("remote process ID")?
            .starts_with(&format!("{session_id}-"))
    );

    let later = responses::mount_sse_sequence(
        &server,
        vec![
            create_final_assistant_message_sse_response("checking executor availability")?,
            request_secondary("verify-unaffected", "remaining"),
            responses::sse(vec![
                responses::ev_response_created("write-to-terminal"),
                responses::ev_function_call(
                    WRITE_CALL,
                    "write_stdin",
                    &json!({"session_id": session_id, "chars": "must-not-write\n"}).to_string(),
                ),
                responses::ev_completed("write-to-terminal"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("continue-locally"),
                responses::ev_exec_command_call_with_args(
                    LOCAL_CALL,
                    &json!({"cmd": format!("echo {LOCAL_MARKER}"), "environment_id": "local", "login": false}),
                ),
                responses::ev_completed("continue-locally"),
            ]),
            create_final_assistant_message_sse_response("continued locally")?,
        ],
    )
    .await;
    let previous_events = app.json_log_events()?;
    enable_fault
        .send(())
        .expect("remote RPC is still connected");
    let primed = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Check whether the secondary executors are still available.",
        )),
    )
    .await??;
    assert_eq!(primed.turn.status, TurnStatus::Completed);
    timeout(DEFAULT_READ_TIMEOUT, metadata_error_seen).await??;
    wait_for_optional_secondary_verification(
        &app,
        "remaining",
        &previous_events,
        /*verified*/ true,
    )
    .await?;
    let completed = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Try the old terminal, then continue in the local workspace.",
        )),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    let requests = later.requests();
    assert_eq!(requests.len(), 5);
    assert_instruction_deferral(&requests[2], "verify-unaffected", "remaining")?;
    let instructions = requests[2].message_input_texts("user");
    let latest = instructions
        .iter()
        .rfind(|text| text.starts_with("# AGENTS.md instructions"))
        .context("replacement instructions")?;
    assert!(latest.contains(LOCAL_INSTRUCTIONS), "{latest}");
    assert!(latest.contains(REMAINING_INSTRUCTIONS), "{latest}");
    assert!(!latest.contains(AGENTS_INSTRUCTIONS), "{latest}");
    let (output, success) = requests[3]
        .function_call_output_content_and_success(WRITE_CALL)
        .context("write_stdin output")?;
    assert_ne!(success, Some(true));
    assert_eq!(
        output.as_deref(),
        Some("Selected environment `quarantined` is unavailable."),
    );
    let (output, success) = requests[4]
        .function_call_output_content_and_success(LOCAL_CALL)
        .context("local continuation output")?;
    assert_ne!(success, Some(false));
    assert!(output.context("local output text")?.contains(LOCAL_MARKER));
    let request_id = app
        .send_thread_read_request(ThreadReadParams {
            thread_id,
            include_turns: false,
        })
        .await?;
    let saved: ThreadReadResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(saved.thread.environments, Some(saved_environments));

    stop_remote.send(()).expect("remote RPC is still connected");
    stop_remaining
        .send(())
        .expect("remaining RPC is still connected");
    timeout(DEFAULT_READ_TIMEOUT, remote_server).await???;
    timeout(DEFAULT_READ_TIMEOUT, remaining_server).await???;
    assert!(
        matches!(
            terminal_requests.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ),
        "the executor must see no writes to the old terminal"
    );
    Ok(())
}

#[tokio::test]
async fn initially_unavailable_default_secondary_joins_an_ordinary_later_turn() -> Result<()> {
    check_initial_default_secondary_admission(
        /*replace_registration*/ false, /*expire_verification*/ false,
        /*first_turn_after_recovery*/ false,
    )
    .await
}

#[tokio::test]
async fn requested_secondary_is_verified_before_its_first_command() -> Result<()> {
    for fork in [false, true] {
        check_requested_secondary_before_first_command(fork)
            .await
            .with_context(|| format!("forked thread: {fork}"))?;
    }
    Ok(())
}

/// A native child's triggering mailbox turns must reverify the parent's default worker.
#[test_case::test_case(false, false, false, true, false, 0, false, false, false, false, false; "fresh_unsubscribe")]
#[test_case::test_case(true, false, false, true, false, 0, false, false, false, false, false; "fork_unsubscribe")]
#[test_case::test_case(false, true, false, true, false, 0, false, false, false, false, false; "fresh_residency")]
#[test_case::test_case(true, true, false, true, false, 0, false, false, false, false, false; "fork_residency")]
#[test_case::test_case(false, false, true, true, false, 0, false, false, false, false, false; "fresh_restart")]
#[test_case::test_case(false, false, true, false, true, 0, false, false, false, false, false; "registered_unprimed_restart")]
#[test_case::test_case(false, false, true, false, true, 1, false, false, false, false, false; "explicit_restart")]
#[test_case::test_case(false, false, true, false, true, 0, true, false, false, false, false; "many_workers_restart")]
#[test_case::test_case(false, false, true, false, true, 0, true, true, false, false, false; "slow_workers_restart")]
#[test_case::test_case(false, false, true, false, true, 0, false, false, true, false, false; "managed_restart")]
#[test_case::test_case(false, false, true, false, true, 0, false, false, false, true, false; "parent_then_child_restart")]
#[test_case::test_case(false, false, true, false, true, 0, true, true, false, true, false; "slow_parent_then_child_restart")]
#[test_case::test_case(false, false, true, false, true, 1, false, false, false, true, true; "ordering_local_worker_held")]
#[test_case::test_case(false, false, true, false, true, 2, false, false, false, true, false; "ordering_worker_local_connected")]
#[test_case::test_case(false, false, true, false, true, 2, false, false, false, true, true; "ordering_worker_local_held")]
#[test_case::test_case(false, false, true, false, true, 3, false, false, false, true, false; "ordering_worker_only_connected")]
#[test_case::test_case(false, false, true, false, true, 3, false, false, false, true, true; "ordering_worker_only_held")]
#[test_case::test_case(false, false, true, false, true, 1, false, false, false, true, false; "ordering_local_worker_connected")]
#[test_case::test_case(false, false, true, false, true, 4, false, false, false, false, false; "priority_implicit_connected")]
#[test_case::test_case(false, false, true, false, true, 5, false, false, false, true, false; "priority_local_worker_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 6, false, false, false, true, false; "creation_implicit_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 7, false, false, false, true, false; "creation_worker_local_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 8, false, false, false, true, false; "creation_worker_only_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 9, false, false, false, true, false; "creation_different_worker_cwd_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 10, false, false, false, false, false; "creation_subagent_thread_environments_implicit")]
#[test_case::test_case(false, false, true, false, true, 11, false, false, false, true, false; "creation_subagent_thread_environments_after_cold_resume")]
#[test_case::test_case(false, false, true, false, true, 12, false, false, false, false, false; "priority_changed_permission_profile_denied")]
#[test_case::test_case(false, false, true, false, true, 13, false, false, false, false, false; "priority_changed_profile_identity_denied")]
#[test_case::test_case(false, false, true, false, true, 14, false, false, false, true, false; "priority_named_workspace_profile")]
#[test_case::test_case(false, false, true, false, true, 15, false, false, false, true, false; "priority_legacy_workspace_profile")]
#[test_case::test_case(false, false, true, false, true, 16, false, false, false, false, false; "priority_disjoint_worker_roots_denied")]
#[test_case::test_case(false, false, true, false, true, 17, false, false, false, false, false; "priority_live_parent_profile_change_denied")]
#[test_case::test_case(false, false, true, false, true, 18, false, false, false, true, false; "priority_explicit_read_only_profile")]
#[test_case::test_case(false, false, true, false, true, 19, false, false, false, true, false; "priority_custom_profile_roots")]
#[test_case::test_case(false, false, true, false, true, 20, false, false, false, false, false; "priority_deleted_profile_denied")]
#[test_case::test_case(false, false, true, false, true, 21, false, false, false, true, false; "priority_named_profile_without_rejection")]
#[test_case::test_case(false, false, true, false, true, 23, false, false, false, false, false; "priority_managed_requirement_denies_saved_write")]
#[test_case::test_case(false, false, true, false, true, 24, false, false, false, false, false; "priority_managed_profile_id_denied")]
#[test_case::test_case(false, false, true, false, true, 25, false, false, false, false, false; "priority_managed_profile_narrowed")]
#[test_case::test_case(false, false, true, false, true, 26, false, false, false, false, false; "priority_managed_id_denies_legacy_write")]
#[test_case::test_case(false, false, true, false, true, 27, false, false, false, false, false; "priority_managed_ancestor_narrowed")]
#[test_case::test_case(true, false, true, false, true, 28, false, false, false, false, false; "priority_default_fork_restart")]
#[test_case::test_case(true, false, true, false, true, 29, false, false, false, false, false; "priority_default_fork_direct_resume")]
#[test_case::test_case(true, false, true, false, true, 30, false, false, false, false, false; "priority_changed_profile_direct_resume_denied")]
#[test_case::test_case(true, false, true, false, true, 31, false, false, false, false, false; "priority_changed_approval_direct_resume")]
#[test_case::test_case(true, false, true, false, true, 32, false, false, false, false, false; "priority_direct_child_before_parent_turn_denied")]
#[test_case::test_case(true, false, true, false, true, 33, false, false, false, false, false; "priority_direct_resume_then_parent_narrows_denied")]
#[test_case::test_case(true, false, true, false, true, 34, false, false, false, true, false; "priority_start_workspace_write_current_default_denies")]
#[test_case::test_case(true, false, true, false, true, 35, false, false, false, true, false; "priority_start_read_only_same_roots")]
#[test_case::test_case(true, false, true, false, true, 36, false, false, false, true, false; "priority_start_workspace_write_strict_config_denies")]
#[test_case::test_case(true, false, true, false, true, 37, false, false, false, true, false; "priority_resume_workspace_write_override")]
#[test_case::test_case(true, false, true, false, true, 38, false, false, false, true, false; "priority_named_workspace_parent_legacy_child")]
#[test_case::test_case(true, false, true, false, true, 39, false, false, false, true, false; "priority_named_workspace_parent_then_narrows_denied")]
#[test_case::test_case(true, false, true, false, true, 40, false, false, false, true, false; "priority_named_workspace_parent_disjoint_worker_denied")]
#[test_case::test_case(true, false, true, false, true, 41, true, false, false, true, false; "legacy_39_distinct_parent_child_workers")]
#[test_case::test_case(true, false, true, false, true, 42, true, false, false, true, false; "legacy_39_three_primary_roots")]
#[test_case::test_case(true, false, true, false, true, 43, true, false, false, true, false; "named_39_three_primary_roots")]
#[test_case::test_case(true, false, true, false, true, 44, false, false, false, true, false; "legacy_template_three_roots")]
#[test_case::test_case(true, false, true, false, true, 45, false, false, false, true, false; "legacy_template_three_roots_changed_profile_denied")]
#[test_case::test_case(true, false, true, false, true, 46, false, false, false, true, false; "legacy_template_three_roots_requirement_denied")]
#[test_case::test_case(true, false, true, false, true, 47, false, false, false, true, false; "legacy_template_three_roots_current_approval")]
#[test_case::test_case(true, false, true, false, true, 48, false, false, false, false, false; "named_child_registration_while_resume_requested")]
#[test_case::test_case(true, false, true, false, true, 49, false, false, false, false, false; "named_child_registration_after_direct_resume")]
#[test_case::test_case(true, false, true, false, true, 50, false, false, false, false, false; "named_child_without_late_registration")]
#[test_case::test_case(true, false, true, false, true, 51, false, false, false, false, false; "named_child_replaced_late_registration")]
#[test_case::test_case(true, false, true, false, true, 52, false, false, false, false, false; "named_child_required_mcp_failure_denies_worker")]
#[test_case::test_case(true, false, true, false, true, 53, false, false, false, false, false; "named_child_required_target_mcp_denied")]
#[test_case::test_case(true, false, true, false, true, 54, false, false, false, false, false; "named_child_unsupported_config_read_denied")]
#[test_case::test_case(true, false, true, false, true, 55, false, false, false, false, false; "named_child_required_worker_config_denied")]
#[test_case::test_case(true, false, true, false, true, 56, true, true, false, false, false; "named_child_late_target_with_unrelated_stalls")]
#[test_case::test_case(true, false, true, false, true, 57, true, false, false, true, false; "named_saved_child_late_target_after_warm_parent")]
#[test_case::test_case(true, false, true, false, true, 58, true, false, false, true, false; "unnamed_saved_child_late_target_after_warm_parent")]
#[test_case::test_case(true, false, true, false, true, 59, false, false, false, false, false; "disabled_required_mcp_during_late_publication")]
#[test_case::test_case(true, false, true, false, true, 60, true, false, false, true, false; "late_target_with_ready_unrelated_stall")]
#[test_case::test_case(true, false, false, false, true, 61, true, false, false, false, false; "full_history_child_after_parent_late_registration")]
#[test_case::test_case(false, false, false, false, true, 62, true, false, false, false, false; "fresh_history_child_after_parent_late_registration")]
#[test_case::test_case(true, false, false, false, true, 63, true, false, false, false, false; "full_history_child_root_change_revokes_worker")]
#[test_case::test_case(false, false, false, false, true, 64, true, false, false, false, false; "fresh_history_child_root_change_revokes_worker")]
#[test_case::test_case(false, false, false, false, true, 65, true, false, false, false, false; "late_worker_disabled_optional_mcp")]
#[test_case::test_case(false, false, false, false, true, 66, true, false, false, false, false; "late_worker_enabled_optional_mcp_tool")]
#[test_case::test_case(false, false, false, false, true, 67, true, false, false, false, false; "late_worker_failed_optional_http_mcp")]
#[test_case::test_case(true, false, true, false, true, 68, false, false, false, false, false; "disabled_required_reload_blocks_optional_worker_mcp")]
#[test_case::test_case(true, false, true, false, true, 69, true, false, false, true, false; "late_target_with_nonempty_ready_unrelated_stall")]
#[test_case::test_case(false, false, false, false, true, 70, true, false, false, false, false; "late_worker_enabled_optional_http_mcp_tool")]
#[test_case::test_case(false, false, false, false, true, 71, true, false, false, false, false; "late_worker_optional_mcp_approval_denied")]
#[test_case::test_case(true, false, true, false, true, 72, false, false, false, false, false; "cancel_during_optional_worker_mcp_discovery")]
#[test_case::test_case(true, false, false, false, true, 73, true, false, false, false, false; "late_fork_refreshes_inherited_optional_mcp_catalog")]
#[test_case::test_case(true, false, true, false, true, 74, false, false, false, false, false; "status_reload_does_not_start_unvalidated_worker_mcp")]
#[test_case::test_case(false, false, true, false, true, 75, true, false, false, true, false; "rotated_legacy_39_three_primary_roots")]
#[test_case::test_case(false, false, true, false, true, 76, true, false, false, true, false; "rotated_named_39_three_primary_roots")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_child_reverifies_inherited_worker_for_code_mode_after_unload(
    fork: bool,
    residency: bool,
    restart: bool,
    parent_uses_worker: bool,
    dynamic_registration: bool,
    selection_order: u8,
    many_workers: bool,
    slow_workers: bool,
    managed: bool,
    parent_after_restart: bool,
    held_at_start: bool,
) -> Result<()> {
    use codex_app_server_protocol::ClientRequest;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::ErrorResponse;
    use tokio_tungstenite::tungstenite::handshake::server::Request;
    use tokio_tungstenite::tungstenite::handshake::server::Response;
    use tokio_tungstenite::tungstenite::http::StatusCode;
    use tokio_util::task::AbortOnDropHandle;

    let late_registration_case = matches!(selection_order, 48..=60 | 68 | 69 | 72 | 74);
    let disable_required_during_publication = matches!(selection_order, 59 | 68);
    let cancel_during_mcp_discovery = selection_order == 72;
    let status_during_reload = selection_order == 74;
    let hold_ready_unrelated = matches!(selection_order, 60 | 69);
    let nonempty_ready_unrelated = selection_order == 69;
    let fresh_child_after_late_registration = matches!(selection_order, 61..=67 | 70 | 71 | 73);
    let root_change_revokes_child = matches!(selection_order, 63 | 64);
    let optional_mcp_case = matches!(selection_order, 65..=68 | 70..=74);
    let enabled_optional_mcp = matches!(selection_order, 66 | 71 | 73 | 74);
    let optional_mcp_requires_approval = selection_order == 71;
    let optional_mcp_during_reload = selection_order == 68;
    let optional_http_mcp = matches!(selection_order, 67 | 70);
    let optional_http_tool = selection_order == 70;
    let register_with_resume_request = selection_order == 48;
    let replace_late_registration = selection_order == 51;
    let failed_required_mcp = selection_order == 52;
    let healthy_required_mcp = selection_order == 53;
    let deny_unproven = selection_order == 54;
    let nonempty_target_config = selection_order == 55;
    let late_registration_denied = matches!(selection_order, 50..=55);
    let changed_approval = matches!(selection_order, 31 | 47);
    let legacy_template_case = matches!(selection_order, 44..=47);
    let pre_parent_child_turn = selection_order == 32;
    let rotated_child = matches!(selection_order, 75 | 76);
    let distinct_parent_worker = matches!(selection_order, 41..=43 | 57 | 58 | 60 | 69 | 75 | 76);
    let three_primary_roots = matches!(selection_order, 42..=76);
    let named_start_workspace = matches!(selection_order, 43 | 57 | 60..=67 | 69..=71 | 73 | 76);
    let explicit_start_workspace =
        matches!(selection_order, 34 | 36..=42 | 44..=56 | 58 | 59 | 68 | 72 | 74 | 75);
    let explicit_start_read_only = selection_order == 35;
    let strict_current_default = selection_order == 36;
    let explicit_resume_workspace = matches!(selection_order, 37 | 58);
    let named_resume_workspace =
        matches!(selection_order, 38..=43 | 48..=57 | 59 | 60 | 68 | 69 | 72 | 74 | 75 | 76);
    let named_parent_then_narrows = selection_order == 39;
    let named_disjoint_worker = selection_order == 40;
    let expected_default_denial = matches!(selection_order, 34 | 36);
    let direct_resume = matches!(selection_order, 29..=33 | 47..=60 | 68 | 69 | 72 | 74);
    let selection_order = match selection_order {
        30 => 12,
        31 | 32 => 29,
        33 => 17,
        34 | 36..=43 => 15,
        35 => 18,
        44 => 15,
        45 => 17,
        46 => 26,
        47 => 29,
        48..=76 => 15,
        order => order,
    };
    const REMOTE_ID: &str = "child-worker";
    const PARENT_REMOTE_ID: &str = "parent-worker";
    let explicit_selection =
        named_disjoint_worker || matches!(selection_order, 1..=3 | 5 | 7..=9 | 11 | 16 | 21);
    let initially_connected = selection_order != 0;
    // Case 16 must save the disjoint worker root before a cold resume intersects
    // it with the named profile's roots. The parent and child restart after spawn.
    let cold_before_spawn =
        matches!(selection_order, 5..=9 | 11) || fresh_child_after_late_registration;
    let server = responses::start_mock_server().await;
    let codex_home = TempDir::new()?;
    let isolated_home = codex_home.path().to_str().context("UTF-8 test home")?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    let workspace_roots = if three_primary_roots {
        let nested_workspace = workspace.join("nested");
        std::fs::create_dir(nested_workspace.as_path())?;
        vec![
            workspace.clone(),
            nested_workspace,
            AbsolutePathBuf::from_absolute_path("/frodex-worker-disjoint-root")?,
        ]
    } else {
        vec![workspace.clone()]
    };
    let worker_workspace_dir = TempDir::new()?;
    let worker_workspace = if named_disjoint_worker || matches!(selection_order, 9 | 16) {
        worker_workspace_dir
            .path()
            .to_path_buf()
            .abs()
            .canonicalize()?
    } else {
        workspace.clone()
    };
    std::fs::write(workspace.join("AGENTS.md"), "local child test instructions")?;
    let remote_source = PathUri::from_abs_path(&worker_workspace).join("AGENTS.override.md")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let worker_addr = listener.local_addr()?;
    let mut replacement_listener = if replace_late_registration {
        Some(TcpListener::bind("127.0.0.1:0").await?)
    } else {
        None
    };
    let replacement_addr = replacement_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?;
    let inert_listener = TcpListener::bind("127.0.0.1:0").await?;
    let inert_addr = inert_listener.local_addr()?;
    let stall_workers = Arc::new(AtomicBool::new(false));
    let stalled_requests = Arc::new(AtomicUsize::new(0));
    let stall_flag = Arc::clone(&stall_workers);
    let stall_count = Arc::clone(&stalled_requests);
    let _inert = AbortOnDropHandle::new(tokio::spawn(async move {
        while let Ok((stream, _)) = inert_listener.accept().await {
            if !stall_flag.load(Ordering::Relaxed) {
                drop(stream);
                continue;
            }
            let stall_count = Arc::clone(&stall_count);
            tokio::spawn(async move {
                let result: Result<()> = async {
                    let mut websocket = tokio_tungstenite::accept_async(stream).await?;
                    let initialize = read_exec_server_json(&mut websocket).await?;
                    websocket.send(Message::Text(json!({"id": initialize["id"], "result": {"sessionId": "stalled"}}).to_string().into())).await?;
                    let _ = read_exec_server_json(&mut websocket).await?;
                    let info = read_exec_server_json(&mut websocket).await?;
                    websocket.send(Message::Text(json!({"id": info["id"], "result": {"shell": {"name": "bash", "path": "/bin/bash"}, "capabilities": {"environmentConfigRead": true}}}).to_string().into())).await?;
                    let _ = read_exec_server_json(&mut websocket).await?;
                    stall_count.fetch_add(1, Ordering::Relaxed);
                    while read_exec_server_json(&mut websocket).await.is_ok() {}
                    Ok(())
                }.await;
                let _ = result;
            });
        }
    }));
    if !dynamic_registration {
        std::fs::write(
            codex_home.path().join("environments.toml"),
            format!(
                "[[environments]]\nid = {REMOTE_ID:?}\nurl = \"ws://{}\"\n",
                worker_addr
            ),
        )?;
    }
    let mock_config = MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.5")
        .with_sandbox_mode(if managed {
            "workspace-write"
        } else if selection_order >= 4 {
            "read-only"
        } else {
            "danger-full-access"
        })
        .with_approval_policy(if selection_order >= 4 {
            "on-request"
        } else {
            "never"
        })
        .with_provider_config("supports_websockets = false")
        .with_extra_config(
            "[features.multi_agent_v2]\nenabled = true\nmax_concurrent_threads_per_session = 2",
        )
        .enable_feature(Feature::CodeMode)
        .enable_feature(Feature::CodeModeHost)
        .disable_feature(Feature::ShellSnapshot);
    let mock_config = if matches!(selection_order, 10 | 11) {
        mock_config.enable_feature(Feature::SubagentThreadEnvironments)
    } else {
        mock_config
    };
    let mock_config = if selection_order < 4 || fresh_child_after_late_registration {
        mock_config.with_root_config("thread_unload_delay_secs = 0")
    } else {
        mock_config
    };
    mock_config.write(codex_home.path())?;
    // The cache helper loads without managed requirements, so create the cache before
    // adding test profiles that extend a managed requirement.
    write_models_cache(codex_home.path()).await?;
    if selection_order >= 4 {
        let path = codex_home.path().join("config.toml");
        let mut config: toml::Value = toml::from_str(&std::fs::read_to_string(&path)?)?;
        let root = config.as_table_mut().context("test config table")?;
        root.remove("sandbox_mode");
        root.remove("approval_policy");
        if optional_mcp_case {
            root.insert(
                "approval_policy".to_string(),
                toml::Value::String("never".to_string()),
            );
        }
        if changed_approval {
            root.insert(
                "approval_policy".to_string(),
                toml::Value::String("never".to_string()),
            );
        }
        if !legacy_template_case && matches!(selection_order, 14 | 16 | 17 | 21 | 23 | 24) {
            root.insert(
                "default_permissions".to_string(),
                toml::Value::String(":workspace".to_string()),
            );
        }
        if legacy_template_case || matches!(selection_order, 15 | 26) && !explicit_start_workspace {
            root.insert(
                "sandbox_mode".to_string(),
                toml::Value::String("workspace-write".to_string()),
            );
        }
        if selection_order == 18 && !explicit_start_read_only {
            root.insert(
                "sandbox_mode".to_string(),
                toml::Value::String("read-only".to_string()),
            );
        }
        if matches!(selection_order, 19 | 20) {
            let mut roots = toml::Table::new();
            roots.insert(
                worker_workspace_dir
                    .path()
                    .to_str()
                    .context("UTF-8 profile root")?
                    .to_string(),
                toml::Value::Boolean(true),
            );
            let mut profile = toml::Table::new();
            profile.insert(
                "extends".to_string(),
                toml::Value::String(":workspace".to_string()),
            );
            profile.insert("workspace_roots".to_string(), toml::Value::Table(roots));
            let mut profiles = toml::Table::new();
            profiles.insert("child-test".to_string(), toml::Value::Table(profile));
            root.insert("permissions".to_string(), toml::Value::Table(profiles));
            root.insert(
                "default_permissions".to_string(),
                toml::Value::String("child-test".to_string()),
            );
        }
        if selection_order == 27 {
            let mut profile = toml::Table::new();
            profile.insert(
                "extends".to_string(),
                toml::Value::String("managed-base".to_string()),
            );
            let mut profiles = toml::Table::new();
            profiles.insert("user-child".to_string(), toml::Value::Table(profile));
            root.insert("permissions".to_string(), toml::Value::Table(profiles));
            root.insert(
                "default_permissions".to_string(),
                toml::Value::String("user-child".to_string()),
            );
        }
        std::fs::write(path, toml::to_string(&config)?)?;
    }
    if selection_order == 25 {
        std::fs::write(
            codex_home.path().join("requirements.toml"),
            "allowed_permission_profiles = { managed-child = true }\ndefault_permissions = \"managed-child\"\n[permissions.managed-child]\nextends = \":workspace\"\n",
        )?;
    }
    if selection_order == 27 {
        std::fs::write(
            codex_home.path().join("requirements.toml"),
            "allowed_permission_profiles = { user-child = true }\ndefault_permissions = \"user-child\"\n[permissions.managed-base]\nextends = \":workspace\"\n",
        )?;
    }
    let requests = Arc::new(InstructionDiscoveryRequests::default());
    requests
        .mcp_requires_approval
        .store(optional_mcp_requires_approval, Ordering::Relaxed);
    requests.optional_config.store(
        if enabled_optional_mcp || optional_mcp_during_reload || cancel_during_mcp_discovery {
            2
        } else if optional_http_tool {
            4
        } else if optional_http_mcp {
            3
        } else if optional_mcp_case {
            1
        } else {
            0
        },
        Ordering::Relaxed,
    );
    if enabled_optional_mcp || optional_mcp_during_reload || cancel_during_mcp_discovery {
        requests.mcp_mode.store(3, Ordering::Relaxed);
    }
    requests
        .unsupported_config_read
        .store(deny_unproven, Ordering::Relaxed);
    requests
        .nonempty_config
        .store(nonempty_target_config, Ordering::Relaxed);
    let replacement_requests = Arc::new(InstructionDiscoveryRequests::default());
    let mut replacement_executor = None;
    let mut replacement_stop = None;
    let parent_worker_requests = Arc::new(InstructionDiscoveryRequests::default());
    if nonempty_ready_unrelated {
        parent_worker_requests
            .optional_config
            .store(3, Ordering::Relaxed);
    }
    let instructions = Arc::new(std::sync::Mutex::new(
        "parent worker instructions".to_string(),
    ));
    let mut parent_worker_stop = None;
    let mut parent_worker_executor = None;
    let parent_worker_address = if distinct_parent_worker {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (stop, stopped) = oneshot::channel();
        parent_worker_stop = Some(stop);
        parent_worker_executor = Some(AbortOnDropHandle::new(tokio::spawn(
            serve_instruction_discovery_executor(
                listener,
                InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                    source: remote_source.clone(),
                    instructions: Arc::clone(&instructions),
                    gate: None,
                },
                Arc::clone(&parent_worker_requests),
                stopped,
            ),
        )));
        Some(address)
    } else {
        None
    };
    let startup_gate = Arc::new(Semaphore::new(0));
    let mut stop = None;
    let mut executor = None;
    let initial = if initially_connected {
        let (next_stop, stopped) = oneshot::channel();
        stop = Some(next_stop);
        executor = Some(AbortOnDropHandle::new(tokio::spawn(
            serve_instruction_discovery_executor(
                listener,
                InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                    source: remote_source.clone(),
                    instructions: Arc::clone(&instructions),
                    gate: held_at_start.then(|| Arc::clone(&startup_gate)),
                },
                Arc::clone(&requests),
                stopped,
            ),
        )));
        None
    } else {
        let (allow_attach, mut attach_allowed) = oneshot::channel();
        let initial = AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                let (stream, _) = tokio::select! {
                    biased;
                    allowed = &mut attach_allowed => {
                        allowed?;
                        return Ok::<_, anyhow::Error>(listener);
                    }
                    connection = listener.accept() => connection?,
                };
                let rejected = accept_hdr_async(stream, |_: &Request, _: Response| {
                    let mut response = ErrorResponse::new(None);
                    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                    Err(response)
                })
                .await;
                assert!(rejected.is_err());
            }
        }));
        Some((allow_attach, initial))
    };
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .with_env_overrides(&[("HOME", Some(isolated_home)), ("SHELL", Some("/bin/bash")), ("FRODEX_HOST_CANARY", Some("host-canary-value"))])
        .without_auto_env()
        .with_json_logging(
            "warn,codex_core::environment_selection=debug,codex_core::agent::control::residency=debug",
        )
        .build_initialized()
        .await?;
    if dynamic_registration {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_addr}")})),
            )
            .await?;
        let _: serde_json::Value =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    }
    if let Some(address) = parent_worker_address {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": PARENT_REMOTE_ID, "execServerUrl": format!("ws://{address}")})),
            )
            .await?;
        let _: serde_json::Value =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    }
    if many_workers {
        register_inert_restart_workers(
            &mut app,
            inert_addr,
            if distinct_parent_worker { 36 } else { 37 },
        )
        .await?;
    }
    let start_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            permissions: named_start_workspace.then(|| ":workspace".to_string()),
            runtime_workspace_roots: distinct_parent_worker
                .then(|| vec![LegacyAppPathString::from_abs_path(&workspace)]),
            history_mode: distinct_parent_worker
                .then_some(codex_app_server_protocol::ThreadHistoryMode::Paginated),
            sandbox: if explicit_start_workspace {
                Some(codex_app_server_protocol::SandboxMode::WorkspaceWrite)
            } else if explicit_start_read_only {
                Some(codex_app_server_protocol::SandboxMode::ReadOnly)
            } else {
                None
            },
            environments: explicit_selection.then(|| {
                (if named_disjoint_worker {
                    vec![LOCAL_ENVIRONMENT_ID, REMOTE_ID]
                } else {
                    match selection_order {
                        1 | 5 | 9 | 11 | 16 | 21 => vec![LOCAL_ENVIRONMENT_ID, REMOTE_ID],
                        2 | 7 => vec![REMOTE_ID, LOCAL_ENVIRONMENT_ID],
                        3 | 8 => vec![REMOTE_ID],
                        _ => unreachable!(),
                    }
                })
                .into_iter()
                .map(|environment_id| {
                    let cwd = if environment_id == REMOTE_ID {
                        &worker_workspace
                    } else {
                        &workspace
                    };
                    TurnEnvironmentParams {
                        environment_id: environment_id.to_string(),
                        cwd: LegacyAppPathString::from_abs_path(cwd),
                        runtime_workspace_roots: Some(vec![LegacyAppPathString::from_abs_path(
                            cwd,
                        )]),
                    }
                })
                .collect()
            }),
            ..Default::default()
        })
        .await?;
    if held_at_start && selection_order != 1 {
        timeout(
            DEFAULT_READ_TIMEOUT,
            requests.stalled_metadata_seen.notified(),
        )
        .await?;
        startup_gate.add_permits(1);
    }
    let started: ThreadStartResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(start_id)).await??;
    if held_at_start && selection_order == 1 {
        // A local-first selection must start without touching the held worker.
        assert_eq!(requests.metadata_reads.load(Ordering::Relaxed), 0);
        startup_gate.add_permits(1);
    }
    let root = started.thread;
    if many_workers {
        assert_eq!(root.environments.as_ref().map(Vec::len), Some(39));
    }
    anyhow::ensure!(
        root.environments
            .as_ref()
            .is_some_and(|environments| environments
                .iter()
                .any(|environment| environment.environment_id == REMOTE_ID)),
        "expected default worker"
    );
    if explicit_start_workspace || explicit_start_read_only {
        let environments = root
            .environments
            .as_ref()
            .context("selected environments")?;
        for environment_id in [LOCAL_ENVIRONMENT_ID, REMOTE_ID] {
            let environment = environments
                .iter()
                .find(|environment| environment.environment_id == environment_id)
                .context("selected same-root environment")?;
            let expected_root = if environment_id == REMOTE_ID {
                &worker_workspace
            } else {
                &workspace
            };
            assert_eq!(
                environment.cwd,
                LegacyAppPathString::from_abs_path(expected_root)
            );
            assert_eq!(
                environment.runtime_workspace_roots,
                vec![LegacyAppPathString::from_abs_path(expected_root)]
            );
        }
    }
    if !initially_connected {
        wait_for_optional_secondary_verification(&app, REMOTE_ID, &[], /*verified*/ false).await?;
    }
    let local_only = vec![TurnEnvironmentParams {
        environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
        cwd: LegacyAppPathString::from_abs_path(&workspace),
        runtime_workspace_roots: Some(vec![LegacyAppPathString::from_abs_path(&workspace)]),
    }];
    if let Some((allow_attach, initial)) = initial {
        allow_attach.send(()).expect("initial listener is active");
        let listener = timeout(DEFAULT_READ_TIMEOUT, initial).await???;
        let (next_stop, stopped) = oneshot::channel();
        stop = Some(next_stop);
        executor = Some(AbortOnDropHandle::new(tokio::spawn(
            serve_instruction_discovery_executor(
                listener,
                InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                    source: remote_source.clone(),
                    instructions: Arc::clone(&instructions),
                    gate: None,
                },
                Arc::clone(&requests),
                stopped,
            ),
        )));
    }

    if parent_uses_worker {
        // The first request may install the on-demand grant; the retry must run.
        let root_id = root.id.clone();
        responses::mount_sse_once_match(
            &server,
            wiremock::matchers::header("thread-id", root_id.clone()),
            responses::sse(vec![
                responses::ev_exec_command_call_with_args(
                    "parent-first",
                    &json!({"cmd": "true", "environment_id": REMOTE_ID}),
                ),
                responses::ev_completed("parent-first"),
            ]),
        )
        .await;
        responses::mount_sse_once_match(
            &server,
            |request: &wiremock::Request| {
                String::from_utf8_lossy(&request.body).contains("parent-first")
            },
            responses::sse(vec![
                responses::ev_exec_command_call_with_args(
                    "parent-retry",
                    &json!({"cmd": "true", "environment_id": REMOTE_ID}),
                ),
                responses::ev_completed("parent-retry"),
            ]),
        )
        .await;
        responses::mount_sse_once_match(
            &server,
            |request: &wiremock::Request| {
                String::from_utf8_lossy(&request.body).contains("parent-retry")
            },
            responses::sse(vec![
                responses::ev_assistant_message("parent-ready", "ready"),
                responses::ev_completed("parent-ready"),
            ]),
        )
        .await;
        timeout(
            BOUNDED_RESUME_TIMEOUT,
            app.start_turn_and_wait_for_completion(text_turn_params(
                root.id.clone(),
                "Verify the parent worker.",
            )),
        )
        .await??;
        anyhow::ensure!(
            requests.process_starts.load(Ordering::Relaxed) > 0,
            "parent did not run on the worker"
        );
    }

    if cold_before_spawn {
        responses::mount_sse_once_match(
            &server,
            wiremock::matchers::header("thread-id", root.id.clone()),
            responses::sse(vec![
                responses::ev_assistant_message("persist-parent", "ready"),
                responses::ev_completed("persist-parent"),
            ]),
        )
        .await;
        timeout(
            BOUNDED_RESUME_TIMEOUT,
            app.start_turn_and_wait_for_completion(TurnStartParams {
                runtime_workspace_roots: fresh_child_after_late_registration
                    .then(|| workspace_roots.clone()),
                ..text_turn_params(root.id.clone(), "Persist the parent before restart.")
            }),
        )
        .await??;
        let status = timeout(BOUNDED_RESUME_TIMEOUT, app.shutdown_gracefully()).await??;
        anyhow::ensure!(
            status.success(),
            "app-server did not exit cleanly: {status}"
        );
        drop(app);
        let _ = stop.take().expect("executor stop").send(());
        let _ = timeout(DEFAULT_READ_TIMEOUT, executor.take().expect("executor")).await?;
        let listener = TcpListener::bind(worker_addr).await?;
        let (next_stop, stopped) = oneshot::channel();
        stop = Some(next_stop);
        executor = Some(AbortOnDropHandle::new(tokio::spawn(
            serve_instruction_discovery_executor(
                listener,
                InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                    source: remote_source.clone(),
                    instructions: Arc::clone(&instructions),
                    gate: None,
                },
                Arc::clone(&requests),
                stopped,
            ),
        )));
        app = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .with_env_overrides(&[("HOME", Some(isolated_home)), ("SHELL", Some("/bin/bash")), ("FRODEX_HOST_CANARY", Some("host-canary-value"))])
            .without_auto_env()
            .with_json_logging(
                "warn,codex_core::environment_selection=debug,codex_core::agent::control::residency=debug",
            )
            .build_initialized()
            .await?;
        if !fresh_child_after_late_registration {
            let request = app
                .send_raw_request(
                    "environment/add",
                    Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_addr}")})),
                )
                .await?;
            let _: serde_json::Value =
                timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        }
        let request = app
            .send_thread_resume_request(ThreadResumeParams {
                thread_id: root.id.clone(),
                exclude_turns: true,
                permissions: fresh_child_after_late_registration.then(|| ":workspace".to_string()),
                ..Default::default()
            })
            .await?;
        let resumed: ThreadResumeResponse =
            timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request)).await??;
        assert_eq!(resumed.thread.id, root.id);
        if fresh_child_after_late_registration {
            assert_eq!(
                resumed.runtime_workspace_roots,
                LegacyAppPathString::from_abs_paths(&workspace_roots)
            );
            let worker = resumed
                .thread
                .environments
                .as_ref()
                .context("resumed parent environments")?
                .iter()
                .find(|environment| environment.environment_id == REMOTE_ID)
                .context("saved worker")?;
            assert_eq!(
                worker.runtime_workspace_roots,
                vec![LegacyAppPathString::from_abs_path(&workspace)]
            );
            assert_eq!(requests.connections.load(Ordering::Relaxed), 1);
            let request = app
                .send_raw_request(
                    "environment/add",
                    Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_addr}")})),
                )
                .await?;
            let _: serde_json::Value =
                timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        }
    }

    let mut child_id: Option<String> = None;
    let mut saved_child_settings: Option<(std::path::PathBuf, ThreadSettingsSnapshot)> = None;
    let mut saved_child_order = None;
    let mut phases = vec![
        (
            "fresh",
            "spawn_agent",
            json!({"task_name": "worker", "fork_turns": if fork { "all" } else { "none" }, "message": "Run the fresh child task"}),
        ),
        (
            "queued",
            "send_message",
            json!({"target": "worker", "message": "Queued note"}),
        ),
        (
            "resumed",
            "followup_task",
            json!({"target": "worker", "message": "Run the resumed child task"}),
        ),
    ];
    if late_registration_case
        && !late_registration_denied
        && !disable_required_during_publication
        && !cancel_during_mcp_discovery
        && !status_during_reload
    {
        phases.push((
            "subsequent",
            "followup_task",
            json!({"target": "worker", "message": "Run the saved child again"}),
        ));
    }
    phases.push((
        "revoked",
        "followup_task",
        json!({"target": "worker", "message": "Try the worker after its owner removed it"}),
    ));
    if root_change_revokes_child {
        phases.push((
            "revoked_after_eviction",
            "followup_task",
            json!({"target": "worker", "message": "Try the worker after eviction"}),
        ));
    }
    for (phase, tool, args) in phases {
        if phase == "revoked"
            && (late_registration_denied
                || disable_required_during_publication
                || cancel_during_mcp_discovery
                || status_during_reload
                || expected_default_denial
                || named_parent_then_narrows
                || named_disjoint_worker
                || matches!(
                    selection_order,
                    2 | 3 | 7 | 8 | 12 | 13 | 16 | 17 | 20 | 23..=27
                ))
        {
            continue;
        }
        let mut args = args;
        if matches!(phase, "resumed" | "subsequent") {
            args["target"] = json!(child_id.as_ref().context("spawned child")?);
        }
        let marker = match phase {
            "fresh" => Some(("fresh child worker instructions", "fresh_child_ok")),
            "resumed" => Some(("resumed child worker instructions", "resumed_child_ok")),
            "subsequent" => Some((
                "subsequent child worker instructions",
                "subsequent_child_ok",
            )),
            "revoked" => Some(("revoked worker instructions", "revoked_child_forbidden")),
            "revoked_after_eviction" => {
                Some(("evicted worker instructions", "evicted_child_forbidden"))
            }
            _ => None,
        };
        let reads_before = requests.instruction_reads.load(Ordering::Relaxed);
        let starts_before = requests.process_starts.load(Ordering::Relaxed);
        let child_requests_before = if tool == "send_message" {
            let id = child_id.as_ref().context("spawned child")?;
            Some(
                responses::received_responses_requests(&server)
                    .await
                    .iter()
                    .filter(|request| request.header("thread-id").as_deref() == Some(id.as_str()))
                    .count(),
            )
        } else {
            None
        };
        let mut child_done = None;
        let mut child_first = None;
        let mut parent_done = None;
        let status_done_hold = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let status_done_reached = Arc::new(tokio::sync::Notify::new());
        if phase != "queued" || selection_order < 4 {
            let parent_call = format!("parent-{phase}");
            let parent_id = root.id.clone();
            let instruction_state = Arc::clone(&instructions);
            responses::mount_sse_once_match(
                &server,
                move |request: &wiremock::Request| {
                    let is_parent = request
                        .headers
                        .get("thread-id")
                        .is_some_and(|id| id == parent_id.as_str());
                    if is_parent && let Some((instruction, _)) = marker {
                        *instruction_state.lock().unwrap() = instruction.to_string();
                    }
                    is_parent
                },
                responses::sse(vec![
                    responses::ev_function_call_with_namespace(
                        &parent_call,
                        "collaboration",
                        tool,
                        &args.to_string(),
                    ),
                    responses::ev_completed(&parent_call),
                ]),
            )
            .await;
            let done_call = parent_call.clone();
            let parent_id = root.id.clone();
            parent_done = Some(
                responses::mount_sse_once_match(
                    &server,
                    move |request: &wiremock::Request| {
                        request
                            .headers
                            .get("thread-id")
                            .is_some_and(|id| id == parent_id.as_str())
                            && String::from_utf8_lossy(&request.body).contains(&done_call)
                    },
                    responses::sse(vec![
                        responses::ev_assistant_message("parent-done", "done"),
                        responses::ev_completed("parent-done"),
                    ]),
                )
                .await,
            );
            if tool != "send_message" {
                let first = format!("child-{phase}-first");
                let retry = format!("child-{phase}-retry");
                let parent = root.id.clone();
                let absent = first.clone();
                let hold_other = hold_ready_unrelated && phase == "resumed";
                let other_requests = Arc::clone(&parent_worker_requests);
                let (_, output_marker) = marker.expect("child marker");
                let command = json!({"cmd": format!("printf {output_marker}"), "environment_id": REMOTE_ID, "workdir": worker_workspace.to_string_lossy(), "login": false});
                let script = format!("text(await tools.exec_command({command}));");
                let retry_script = if (enabled_optional_mcp || optional_http_tool)
                    && matches!(phase, "fresh" | "resumed")
                    && (!status_during_reload || phase == "resumed")
                {
                    format!("text(await tools.mcp__optional__required_probe({{}})); {script}")
                } else {
                    script.clone()
                };
                child_first = if hold_other {
                    let prime = format!("child-{phase}-prime");
                    let prime_retry = format!("child-{phase}-prime-retry");
                    let prime_command = json!({"cmd": "printf unrelated_parent_ok", "environment_id": PARENT_REMOTE_ID, "workdir": worker_workspace.to_string_lossy(), "login": false});
                    let prime_script = format!("text(await tools.exec_command({prime_command}));");
                    responses::mount_sse_once_match(
                        &server,
                        move |request: &wiremock::Request| {
                            request
                                .headers
                                .get("thread-id")
                                .is_some_and(|id| id != parent.as_str())
                                && !String::from_utf8_lossy(&request.body).contains(&absent)
                        },
                        responses::sse(vec![
                            responses::ev_custom_tool_call(&prime, "exec", &prime_script),
                            responses::ev_completed(&prime),
                        ]),
                    )
                    .await;
                    let prime_match = prime.clone();
                    responses::mount_sse_once_match(
                        &server,
                        move |request: &wiremock::Request| {
                            response_input_contains_call_output(request, &prime_match, None)
                        },
                        responses::sse(vec![
                            responses::ev_custom_tool_call(&prime_retry, "exec", &prime_script),
                            responses::ev_completed(&prime_retry),
                        ]),
                    )
                    .await;
                    let prime_retry_match = prime_retry.clone();
                    Some(
                        responses::mount_sse_once_match(
                            &server,
                            move |request: &wiremock::Request| {
                                let matches = response_input_contains_call_output(
                                    request,
                                    &prime_retry_match,
                                    None,
                                );
                                if matches {
                                    other_requests.held_read_baseline.store(
                                        other_requests.config_reads.load(Ordering::Relaxed),
                                        Ordering::Relaxed,
                                    );
                                    other_requests
                                        .hold_unrelated_config
                                        .store(true, Ordering::Release);
                                }
                                matches
                            },
                            responses::sse(vec![
                                responses::ev_custom_tool_call(&first, "exec", &script),
                                responses::ev_completed(&first),
                            ]),
                        )
                        .await,
                    )
                } else {
                    Some(
                        responses::mount_sse_once_match(
                            &server,
                            move |request: &wiremock::Request| {
                                request
                                    .headers
                                    .get("thread-id")
                                    .is_some_and(|id| id != parent.as_str())
                                    && !String::from_utf8_lossy(&request.body).contains(&absent)
                            },
                            responses::sse(vec![
                                responses::ev_custom_tool_call(&first, "exec", &script),
                                responses::ev_completed(&first),
                            ]),
                        )
                        .await,
                    )
                };
                let first_match = first.clone();
                let retry_only_after_verification = selection_order >= 4;
                responses::mount_sse_once_match(
                    &server,
                    move |request: &wiremock::Request| {
                        response_input_contains_call_output(
                            request,
                            &first_match,
                            retry_only_after_verification.then_some("command was not run"),
                        )
                    },
                    responses::sse(vec![
                        responses::ev_custom_tool_call(&retry, "exec", &retry_script),
                        responses::ev_completed(&retry),
                    ]),
                )
                .await;
                let retry_match = retry.clone();
                let first_match = first.clone();
                let hold_status_done = status_during_reload && phase == "resumed";
                let done_hold = Arc::clone(&status_done_hold);
                let done_reached = Arc::clone(&status_done_reached);
                child_done = Some(
                    responses::mount_sse_once_match(
                        &server,
                        move |request: &wiremock::Request| {
                            let matches =
                                response_input_contains_call_output(request, &retry_match, None)
                                    || (retry_only_after_verification
                                        && response_input_contains_call_output(
                                            request,
                                            &first_match,
                                            None,
                                        )
                                        && !response_input_contains_call_output(
                                            request,
                                            &first_match,
                                            Some("command was not run"),
                                        ));
                            if matches && hold_status_done {
                                let (lock, wake) = &*done_hold;
                                let held = lock.lock().unwrap();
                                done_reached.notify_one();
                                let _ = wake
                                    .wait_timeout_while(held, Duration::from_secs(10), |released| {
                                        !*released
                                    })
                                    .unwrap();
                            }
                            matches
                        },
                        responses::sse(vec![
                            responses::ev_assistant_message("child-done", "done"),
                            responses::ev_completed("child-done"),
                        ]),
                    )
                    .await,
                );
            }
            timeout(
                BOUNDED_RESUME_TIMEOUT,
                app.start_turn_and_wait_for_completion(TurnStartParams {
                    environments: (phase == "revoked" && !root_change_revokes_child)
                        .then(|| local_only.clone()),
                    runtime_workspace_roots: if phase == "revoked" && root_change_revokes_child {
                        Some(workspace_roots[..2].to_vec())
                    } else {
                        (phase == "fresh" && three_primary_roots).then(|| workspace_roots.clone())
                    },
                    permissions: (phase == "resumed"
                        && (selection_order == 17 || named_parent_then_narrows))
                        .then(|| ":read-only".to_string()),
                    ..text_turn_params(root.id.clone(), &format!("Run {phase}."))
                }),
            )
            .await??;
            if phase == "resumed" && disable_required_during_publication {
                timeout(DEFAULT_READ_TIMEOUT, requests.config_read_held.notified())
                    .await
                    .context("late MCP projection did not reach its second target read")?;
                let mut config = OpenOptions::new()
                    .append(true)
                    .open(codex_home.path().join("config.toml"))?;
                writeln!(
                    config,
                    "\n[mcp_servers.disabled_required]\ncommand = \"synthetic-required-mcp\"\nenabled = false\nrequired = true"
                )?;
                let reload = app
                    .send_raw_request("config/mcpServer/reload", Some(json!({})))
                    .await?;
                let _: serde_json::Value =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_response(reload)).await??;
                let read = app
                    .send_raw_request(
                        "config/read",
                        Some(json!({"cwd": workspace.to_string_lossy(), "includeLayers": false})),
                    )
                    .await?;
                let loaded: serde_json::Value =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_response(read)).await??;
                assert_eq!(
                    loaded["config"]["mcp_servers"]["disabled_required"]["required"],
                    true
                );
                assert_eq!(
                    loaded["config"]["mcp_servers"]["disabled_required"]["enabled"],
                    false
                );
                requests.release_config_read.notify_one();
            }
            if phase == "resumed" && cancel_during_mcp_discovery {
                timeout(DEFAULT_READ_TIMEOUT, requests.config_read_held.notified())
                    .await
                    .context("late MCP projection did not reach its held target read")?;
                let id = child_id.as_ref().context("spawned child")?;
                let started = timeout(
                    DEFAULT_READ_TIMEOUT,
                    app.read_stream_until_matching_notification("child started", |notification| {
                        notification.method == "turn/started"
                            && notification
                                .params
                                .as_ref()
                                .is_some_and(|params| params["threadId"] == *id)
                    }),
                )
                .await??;
                let turn_id = started
                    .params
                    .as_ref()
                    .and_then(|params| params["turn"]["id"].as_str())
                    .context("child turn ID")?;
                let interrupt = app
                    .send_raw_request(
                        "turn/interrupt",
                        Some(json!({"threadId": id, "turnId": turn_id})),
                    )
                    .await?;
                let _: serde_json::Value =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_response(interrupt)).await??;
                let completed = timeout(
                    DEFAULT_READ_TIMEOUT,
                    app.read_stream_until_matching_notification(
                        "interrupted child",
                        |notification| {
                            notification.method == "turn/completed"
                                && notification.params.as_ref().is_some_and(|params| {
                                    params["threadId"] == *id && params["turn"]["id"] == turn_id
                                })
                        },
                    ),
                )
                .await??;
                assert_eq!(
                    completed.params.as_ref().unwrap()["turn"]["status"],
                    "interrupted"
                );
                requests.release_config_read.notify_one();
                tokio::time::sleep(Duration::from_millis(250)).await;
                assert_eq!(
                    requests.process_starts.load(Ordering::Relaxed),
                    starts_before
                );
                assert_eq!(requests.mcp_starts.load(Ordering::Relaxed), 0);
                continue;
            }
            if phase == "resumed" && status_during_reload {
                // The child runs exec_command after the MCP tool. Let it finish publishing
                // the verified worker before measuring starts caused by status and reload.
                timeout(DEFAULT_READ_TIMEOUT, status_done_reached.notified())
                    .await
                    .context("child did not return its worker tool results")?;
                assert!(requests.mcp_tool_calls.load(Ordering::Relaxed) > 0);
                let id = child_id.as_ref().context("spawned child")?;
                for (reload, starts) in [(false, 1), (true, 2)] {
                    if reload {
                        let request = app
                            .send_raw_request("config/mcpServer/reload", Some(json!({})))
                            .await?;
                        let _: serde_json::Value =
                            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
                    }
                    // Reload prewarms the thread's validated publication independently
                    // of status. Account for that exact start before sending status.
                    timeout(
                        DEFAULT_READ_TIMEOUT,
                        app.read_stream_until_matching_notification(
                            "validated child MCP server ready",
                            |notification| {
                                notification.method == "mcpServer/startupStatus/updated"
                                    && notification.params.as_ref().is_some_and(|params| {
                                        params["threadId"] == *id
                                            && params["environmentId"] == REMOTE_ID
                                            && params["name"] == "optional"
                                            && params["status"] == "ready"
                                    })
                            },
                        ),
                    )
                    .await??;
                    assert_eq!(requests.mcp_starts.load(Ordering::Relaxed), starts);
                    let request = app
                        .send_raw_request("mcpServerStatus/list", Some(json!({"threadId": id})))
                        .await?;
                    let status: serde_json::Value =
                        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
                    let worker = status["data"]
                        .as_array()
                        .context("MCP status list")?
                        .iter()
                        .find(|server| {
                            server["environmentId"] == REMOTE_ID && server["name"] == "optional"
                        })
                        .context("optional worker MCP status")?;
                    assert!(
                        worker["toolsError"]
                            .as_str()
                            .is_some_and(|error| error
                                .contains("requires the validated executor publication")),
                        "status must not launch an unvalidated worker: {worker}"
                    );
                    assert_eq!(
                        requests.mcp_starts.load(Ordering::Relaxed),
                        starts,
                        "status must not start another recovered-worker MCP server"
                    );
                }
                let (lock, wake) = &*status_done_hold;
                *lock.lock().unwrap() = true;
                wake.notify_one();
            }
        }
        if phase == "resumed" && matches!(selection_order, 23..=27) {
            let output = parent_done
                .expect("parent result")
                .single_request()
                .function_call_output("parent-resumed");
            let reason = match selection_order {
                23 | 24 => "not allowed by current requirements",
                25 | 27 => "current managed permission profile differs",
                26 => "cannot be verified against the current allowed profiles",
                _ => unreachable!(),
            };
            anyhow::ensure!(
                output.to_string().contains(reason),
                "managed requirements must deny the saved write profile: {output}"
            );
            assert_eq!(
                requests.process_starts.load(Ordering::Relaxed),
                starts_before
            );
            assert!(child_first.expect("child request").requests().is_empty());
            continue;
        }
        if let Some(child_done) = child_done {
            let completed = timeout(
                BOUNDED_RESUME_TIMEOUT,
                app.read_stream_until_matching_notification("child completed", |notification| {
                    notification.method == "turn/completed"
                        && notification
                            .params
                            .as_ref()
                            .is_some_and(|params| params["threadId"] != root.id)
                }),
            )
            .await??;
            let id = completed.params.context("child completion")?["threadId"]
                .as_str()
                .context("child ID")?
                .to_string();
            if let Some(previous) = &child_id {
                assert_eq!(previous, &id);
            } else {
                child_id = Some(id.clone());
            }
            if late_registration_case && phase == "resumed" {
                let parent_settings = saved_restart_settings(
                    root.path
                        .as_ref()
                        .context("persisted parent rollout")?
                        .as_path(),
                )
                .await?;
                let child_settings = &saved_child_settings
                    .as_ref()
                    .context("saved child settings")?
                    .1;
                if distinct_parent_worker {
                    assert_eq!(
                        parent_settings.workspace_roots.as_ref(),
                        Some(&workspace_roots)
                    );
                    assert_eq!(
                        child_settings.workspace_roots.as_ref(),
                        Some(&workspace_roots)
                    );
                    assert_eq!(
                        child_settings
                            .active_permission_profile
                            .as_ref()
                            .map(|profile| profile.id.as_str()),
                        named_start_workspace.then_some(":workspace")
                    );
                    assert_eq!(
                        parent_settings.permission_profile,
                        child_settings.permission_profile
                    );
                    assert_eq!(
                        parent_settings.active_permission_profile,
                        child_settings.active_permission_profile
                    );
                } else {
                    assert_eq!(
                        parent_settings.permission_profile,
                        child_settings.permission_profile
                    );
                    assert_eq!(
                        parent_settings.workspace_roots,
                        child_settings.workspace_roots
                    );
                    assert_eq!(
                        parent_settings
                            .active_permission_profile
                            .as_ref()
                            .map(|profile| profile.id.as_str()),
                        Some(":workspace")
                    );
                    assert!(child_settings.active_permission_profile.is_none());
                }
            }
            let child_request = child_done.single_request();
            let first_id = format!("child-{phase}-first");
            let retry_id = format!("child-{phase}-retry");
            let first_output = child_request.custom_tool_call_output(&first_id);
            let output = if child_request
                .input()
                .iter()
                .any(|item| item["call_id"] == retry_id)
            {
                child_request.custom_tool_call_output(&retry_id)
            } else {
                first_output.clone()
            };
            let denied_on_resume = late_registration_denied
                || expected_default_denial
                || named_parent_then_narrows
                || named_disjoint_worker
                || matches!(selection_order, 12 | 13 | 16 | 17 | 20);
            // A policy denial can precede even the first connection to an on-demand worker.
            if restart && phase == "resumed" && !denied_on_resume {
                let connections = requests.connections.load(Ordering::Relaxed);
                anyhow::ensure!(
                    connections >= 2,
                    "the restarted app-server did not reconnect to the worker: {connections} connections, first output: {first_output}"
                );
            }
            let (instruction_marker, output_marker) = marker.expect("child marker");
            if phase == "resumed" && hold_ready_unrelated {
                let prime = child_request.custom_tool_call_output("child-resumed-prime-retry");
                anyhow::ensure!(
                    prime.to_string().contains("unrelated_parent_ok"),
                    "the unrelated worker must execute before it is held: {prime}"
                );
                let first_request = child_first
                    .as_ref()
                    .expect("child request")
                    .single_request();
                let input = first_request.input();
                let latest_context = input
                    .iter()
                    .rev()
                    .flat_map(|item| item["content"].as_array().into_iter().flatten())
                    .filter_map(|content| content["text"].as_str())
                    .find(|text| text.contains("<environment_context>"))
                    .context("the child model request must contain environment context")?;
                anyhow::ensure!(
                    latest_context.contains("parent-worker"),
                    "the unrelated worker must already be present in the child model context"
                );
                assert!(
                    parent_worker_requests
                        .hold_unrelated_config
                        .load(Ordering::Acquire)
                );
                assert!(
                    parent_worker_requests
                        .held_read_baseline
                        .load(Ordering::Relaxed)
                        > 0
                );
                assert_eq!(
                    parent_worker_requests.config_reads.load(Ordering::Relaxed),
                    parent_worker_requests
                        .held_read_baseline
                        .load(Ordering::Relaxed),
                    "the late target must not reread the ready unrelated worker"
                );
                parent_worker_requests
                    .hold_unrelated_config
                    .store(false, Ordering::Release);
                parent_worker_requests.release_config_read.notify_one();
            }
            if phase == "resumed" && disable_required_during_publication {
                anyhow::ensure!(
                    output
                        .to_string()
                        .contains("No usable execution environment"),
                    "a disabled required server must revoke the late worker: {output}"
                );
                assert_eq!(
                    requests.process_starts.load(Ordering::Relaxed),
                    starts_before
                );
                assert!(requests.gated_config_reads.load(Ordering::Relaxed) >= 2);
                if optional_mcp_during_reload {
                    assert_eq!(
                        requests.mcp_starts.load(Ordering::Relaxed),
                        0,
                        "a superseded projection must not start the optional worker server"
                    );
                }
                continue;
            }
            if phase == "resumed" && denied_on_resume {
                if failed_required_mcp || healthy_required_mcp {
                    assert_eq!(requests.mcp_starts.load(Ordering::Relaxed), 0);
                    anyhow::ensure!(
                        first_output
                            .to_string()
                            .contains("No usable execution environment"),
                        "target-required MCP must deny the late worker: {first_output}"
                    );
                    assert!(
                        !requests
                            .process_commands
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|command| command.contains(output_marker)),
                        "a failed required MCP server must not grant the child command"
                    );
                } else {
                    anyhow::ensure!(
                        first_output
                            .to_string()
                            .contains("No usable execution environment"),
                        "the child must not receive an unapproved worker: {first_output}"
                    );
                    assert_eq!(
                        requests.process_starts.load(Ordering::Relaxed),
                        starts_before
                    );
                    if replace_late_registration {
                        assert_eq!(
                            replacement_requests.process_starts.load(Ordering::Relaxed),
                            0
                        );
                    }
                }
                continue;
            }
            if matches!(phase, "revoked" | "revoked_after_eviction") {
                anyhow::ensure!(
                    output
                        .to_string()
                        .contains("No usable execution environment"),
                    "owner-removed executor was not denied: {output}"
                );
                assert_eq!(
                    requests.process_starts.load(Ordering::Relaxed),
                    starts_before,
                    "owner-removed executor must not start another process"
                );
                if phase == "revoked" && root_change_revokes_child {
                    let unsubscribed: ThreadUnsubscribeResponse = app
                        .request(|request_id| ClientRequest::ThreadUnsubscribe {
                            request_id,
                            params: ThreadUnsubscribeParams {
                                thread_id: id.clone(),
                            },
                        })
                        .await?;
                    assert_eq!(unsubscribed.status, ThreadUnsubscribeStatus::Unsubscribed);
                    let closed: ThreadClosedNotification =
                        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed"))
                            .await??;
                    assert_eq!(closed.thread_id, id);
                }
                continue;
            }
            anyhow::ensure!(
                !first_output
                    .to_string()
                    .contains("No usable execution environment"),
                "the first child Code Mode request was denied: {first_output}"
            );
            anyhow::ensure!(
                output.to_string().contains(output_marker),
                "child Code Mode result did not contain the executor output: {output}"
            );
            if (enabled_optional_mcp || optional_http_tool)
                && matches!(phase, "fresh" | "resumed")
                && (!status_during_reload || phase == "resumed")
            {
                assert!(requests.mcp_initializations.load(Ordering::Relaxed) > 0);
                assert!(requests.mcp_tool_lists.load(Ordering::Relaxed) > 0);
                if optional_mcp_requires_approval {
                    anyhow::ensure!(
                        output
                            .to_string()
                            .contains("MCP tool call requires approval"),
                        "unapproved worker MCP tool was not denied: {output}"
                    );
                    assert_eq!(requests.mcp_tool_calls.load(Ordering::Relaxed), 0);
                } else {
                    anyhow::ensure!(
                        output.to_string().contains("optional_mcp_ok"),
                        "optional worker MCP tool was not callable: {output}"
                    );
                    assert!(requests.mcp_tool_calls.load(Ordering::Relaxed) > 0);
                }
                if enabled_optional_mcp {
                    let process_requests = requests.process_requests.lock().unwrap();
                    let server = process_requests
                        .iter()
                        .find(|request| {
                            request["argv"]
                                .to_string()
                                .contains("synthetic-required-mcp")
                        })
                        .context("optional MCP process")?;
                    assert!(!server.to_string().contains("host-canary-value"));
                    assert!(
                        server.to_string().contains("FRODEX_HOST_CANARY"),
                        "the variable must be requested from the worker"
                    );
                }
            }
            if optional_mcp_case && !enabled_optional_mcp && !optional_http_mcp {
                assert_eq!(requests.mcp_starts.load(Ordering::Relaxed), 0);
            }
            if optional_http_mcp && !optional_http_tool {
                assert!(requests.http_not_found.load(Ordering::Relaxed) > 0);
            }
            let parsed = output["output"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item["text"].as_str())
                .filter_map(|text| serde_json::from_str::<serde_json::Value>(text).ok())
                .find(|value| value.get("exit_code").is_some())
                .context("child Code Mode did not return a structured exec_command result")?;
            assert_eq!(
                parsed["exit_code"], 0,
                "child command did not exit successfully"
            );
            assert_eq!(parsed["output"], output_marker);
            anyhow::ensure!(
                child_done
                    .single_request()
                    .input()
                    .iter()
                    .any(|item| item.to_string().contains(instruction_marker)),
                "child did not receive its {phase} worker instructions; returned: {:?}; input: {:?}",
                requests.instruction_contents.lock().unwrap(),
                child_request.input()
            );
            anyhow::ensure!(
                requests.instruction_reads.load(Ordering::Relaxed) > reads_before,
                "the worker instructions were not re-read for the child turn"
            );
            anyhow::ensure!(
                requests
                    .instruction_contents
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|contents| contents == instruction_marker),
                "the executor did not return this child turn's instruction marker"
            );
            anyhow::ensure!(
                requests
                    .process_commands
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|command| command.contains(output_marker)),
                "the child command did not reach process/start"
            );
            if (matches!(phase, "resumed" | "subsequent")
                || fresh_child_after_late_registration && phase == "fresh")
                && three_primary_roots
            {
                let process_requests = requests.process_requests.lock().unwrap();
                let request = process_requests
                    .iter()
                    .find(|request| request["argv"].to_string().contains(output_marker))
                    .context("resumed child process request")?;
                let sandbox: codex_exec_server::FileSystemSandboxContext =
                    serde_json::from_value(request["sandbox"].clone())?;
                let worker_root = PathUri::from_abs_path(&workspace);
                assert_eq!(sandbox.workspace_roots, vec![worker_root.clone()]);
                assert_eq!(sandbox.cwd, worker_root);
                assert_eq!(
                    sandbox.permissions.network_sandbox_policy(),
                    codex_protocol::permissions::NetworkSandboxPolicy::Restricted
                );
                let actual = sandbox
                    .permissions
                    .materialize_project_roots_with_path_uris(&sandbox.workspace_roots)
                    .file_system_sandbox_policy();
                let worker = PermissionProfile::workspace_write()
                    .materialize_project_roots_with_path_uris(std::slice::from_ref(&worker_root))
                    .file_system_sandbox_policy();
                let retained = PermissionProfile::workspace_write()
                    .materialize_project_roots_with_workspace_roots(&workspace_roots)
                    .file_system_sandbox_policy();
                let context = codex_protocol::permissions::FileSystemSandboxPolicyContext {
                    cwd: &sandbox.cwd,
                    workspace_roots: &sandbox.workspace_roots,
                    user_home_dir: sandbox.user_home_dir.as_ref(),
                    temporary_directories: sandbox.temporary_directories.as_deref(),
                };
                let nested = PathUri::from_abs_path(&workspace_roots[1]);
                let mut writable_metadata = Vec::new();
                for name in [".git", ".agents", ".codex", ".aws"] {
                    if actual.can_write_path(&nested.join(name)?.join("test-file")?, &context) {
                        writable_metadata.push(name);
                    }
                }
                assert!(
                    writable_metadata.is_empty(),
                    "nested metadata is writable: {writable_metadata:?}; raw sandbox: {}",
                    request["sandbox"]
                );
                for entry in &actual.entries {
                    if entry.access.can_write() {
                        assert!(
                            worker.entries.contains(entry),
                            "unexpected worker write grant: {entry:?}"
                        );
                    }
                }
                for entry in &retained.entries {
                    if !entry.access.can_write() {
                        assert!(
                            actual.entries.contains(entry),
                            "lost child restriction: {entry:?}; raw sandbox: {}",
                            request["sandbox"]
                        );
                    }
                }
                assert!(actual.can_write_path(&worker_root.join("test-file")?, &context));
                let excluded = PathUri::from_abs_path(&workspace_roots[2]).join("test-file")?;
                assert!(!actual.can_write_path(&excluded, &context));
                let unrelated_cwd = PathUri::parse("file:///frodex-other-cwd/test-file")?;
                assert!(!actual.can_write_path(&unrelated_cwd, &context));
                let unrelated_home = PathUri::parse("file:///home/frodex-other/test-file")?;
                assert!(!actual.can_write_path(&unrelated_home, &context));
            }
            if fresh_child_after_late_registration && phase == "fresh" {
                let read = app
                    .send_thread_read_request(ThreadReadParams {
                        thread_id: id.clone(),
                        include_turns: false,
                    })
                    .await?;
                let child: ThreadReadResponse =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_response(read)).await??;
                let parent_settings = saved_restart_settings(
                    root.path
                        .as_ref()
                        .context("persisted parent rollout")?
                        .as_path(),
                )
                .await?;
                let child_settings = saved_restart_settings(
                    child
                        .thread
                        .path
                        .as_ref()
                        .context("persisted child rollout")?
                        .as_path(),
                )
                .await?;
                assert_eq!(
                    parent_settings.runtime_workspace_roots.as_ref(),
                    Some(&workspace_roots)
                );
                assert_eq!(
                    child_settings.runtime_workspace_roots,
                    parent_settings.runtime_workspace_roots
                );
                assert_eq!(
                    parent_settings.workspace_roots.as_ref(),
                    Some(&workspace_roots)
                );
                assert_eq!(
                    child_settings.workspace_roots,
                    parent_settings.workspace_roots
                );
                assert_eq!(
                    child_settings.permission_profile,
                    parent_settings.permission_profile
                );
                assert_eq!(
                    child_settings.active_permission_profile,
                    parent_settings.active_permission_profile
                );
            }
            anyhow::ensure!(
                child_first
                    .expect("child request")
                    .single_request()
                    .body_json()["tools"]
                    .to_string()
                    .contains("\"name\":\"exec\""),
                "Code Mode was not advertised to the child"
            );
        } else {
            let id = child_id.clone().context("spawned child")?;
            let after = responses::received_responses_requests(&server)
                .await
                .iter()
                .filter(|request| request.header("thread-id").as_deref() == Some(id.as_str()))
                .count();
            assert_eq!(
                Some(after),
                child_requests_before,
                "queue-only mail must not wake the child"
            );
            if restart {
                let read = app
                    .send_thread_read_request(ThreadReadParams {
                        thread_id: id.clone(),
                        include_turns: false,
                    })
                    .await?;
                let child: ThreadReadResponse =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_response(read)).await??;
                let child_path = child.thread.path.context("persisted child rollout")?;
                let parent_path = root.path.as_ref().context("persisted parent rollout")?;
                let status = timeout(BOUNDED_RESUME_TIMEOUT, app.shutdown_gracefully()).await??;
                anyhow::ensure!(
                    status.success(),
                    "first app-server did not exit cleanly: {status}"
                );
                drop(app);
                if failed_required_mcp || healthy_required_mcp {
                    requests
                        .mcp_mode
                        .store(if failed_required_mcp { 1 } else { 2 }, Ordering::Relaxed);
                    let mut config = OpenOptions::new()
                        .append(true)
                        .open(codex_home.path().join("config.toml"))?;
                    writeln!(
                        config,
                        "\n[mcp_servers.required_worker]\ncommand = \"synthetic-required-mcp\"\nenvironment_id = {REMOTE_ID:?}\nrequired = true\nstartup_timeout_sec = 5"
                    )?;
                }
                if distinct_parent_worker {
                    if rotated_child {
                        // A metadata-only predecessor tests same-thread rotation without
                        // duplicating turns already present in the synthetic child head.
                        let predecessor = attach_child_metadata_predecessor(
                            codex_home.path(),
                            child_path.as_path(),
                        )?;
                        let materialized = codex_rollout::materialize_rollout_lines(
                            codex_home.path(),
                            child_path.as_path(),
                        )
                        .await?;
                        let (head_lines, _, parse_errors) =
                            RolloutRecorder::load_rollout_lines(child_path.as_path()).await?;
                        assert_eq!(parse_errors, 0);
                        for (index, line) in head_lines.iter().enumerate() {
                            assert_eq!(line.ordinal, Some(u64::try_from(index)? + 1));
                        }
                        let ordinals = materialized
                            .iter()
                            .filter_map(|line| line.ordinal)
                            .collect::<Vec<_>>();
                        assert!(ordinals.windows(2).all(|pair| pair[0] < pair[1]));
                        let hidden = predecessor.with_extension("unavailable");
                        std::fs::rename(&predecessor, &hidden)?;
                        let missing = codex_rollout::materialize_rollout_lines(
                            codex_home.path(),
                            child_path.as_path(),
                        )
                        .await;
                        std::fs::rename(&hidden, &predecessor)?;
                        assert!(
                            missing.is_err(),
                            "the child must actually depend on its predecessor"
                        );
                        // The synthetic rewrite changes every child ordinal and byte offset.
                        // Invalidate its old projections so restart must rebuild them.
                        clear_synthetic_child_projection(codex_home.path(), &id).await?;
                    }
                    let child_history =
                        RolloutRecorder::get_rollout_history(child_path.as_path()).await?;
                    let child_meta = child_history
                        .get_rollout_items()
                        .iter()
                        .find_map(|item| match item {
                            RolloutItem::SessionMeta(meta) if meta.meta.id.to_string() == id => {
                                Some(&meta.meta)
                            }
                            _ => None,
                        })
                        .context("child session metadata")?;
                    assert_eq!(
                        child_meta.multi_agent_version,
                        Some(codex_protocol::protocol::MultiAgentVersion::V2)
                    );
                    assert_eq!(
                        child_meta.history_mode,
                        codex_protocol::protocol::ThreadHistoryMode::Paginated
                    );
                    if rotated_child {
                        assert!(child_meta.history_base.is_some());
                        assert!(child_meta.forked_from_id.is_none());
                    } else {
                        assert_eq!(
                            child_meta.forked_from_id.map(|id| id.to_string()),
                            Some(root.id.clone())
                        );
                    }
                    assert_eq!(
                        child_meta.runtime_workspace_roots.as_ref().map(Vec::len),
                        Some(workspace_roots.len())
                    );
                    let parent_history =
                        RolloutRecorder::get_rollout_history(parent_path.as_path()).await?;
                    let parent_meta = parent_history
                        .get_rollout_items()
                        .iter()
                        .find_map(|item| match item {
                            RolloutItem::SessionMeta(meta)
                                if meta.meta.id.to_string() == root.id =>
                            {
                                Some(&meta.meta)
                            }
                            _ => None,
                        })
                        .context("parent session metadata")?;
                    assert_eq!(
                        parent_meta.runtime_workspace_roots.as_ref().map(Vec::len),
                        Some(1)
                    );
                }
                if selection_order >= 4 {
                    saved_child_settings = Some((
                        child_path.clone(),
                        saved_restart_settings(child_path.as_path()).await?,
                    ));
                    if legacy_template_case {
                        let settings = &saved_child_settings.as_ref().unwrap().1;
                        assert!(settings.active_permission_profile.is_none());
                        assert_eq!(settings.workspace_roots.as_ref().map(Vec::len), Some(3));
                    }
                    if changed_approval {
                        assert_eq!(
                            saved_child_settings.as_ref().unwrap().1.approval_policy,
                            codex_protocol::protocol::AskForApproval::Never
                        );
                    }
                }
                if slow_workers {
                    stall_workers.store(true, Ordering::Relaxed);
                }
                if selection_order == 21 {
                    seed_previously_verified_worker(
                        child_path.as_path(),
                        ThreadId::from_string(&id)?,
                        REMOTE_ID,
                    )
                    .await?;
                }
                let (source, unavailable, implicit, order) =
                    saved_restart_worker(child_path.as_path(), REMOTE_ID).await?;
                eprintln!(
                    "saved child worker: source={source}, startup_unavailable={unavailable}, implicit={implicit}, order={order:?}"
                );
                if selection_order == 16 {
                    let worker = order
                        .iter()
                        .find(|selection| selection["environment_id"] == REMOTE_ID)
                        .context("saved disjoint worker")?;
                    assert_eq!(
                        worker["workspace_roots"],
                        json!([PathUri::from_abs_path(&worker_workspace)])
                    );
                }
                if distinct_parent_worker {
                    assert!(!implicit);
                    assert_eq!(order.len(), 39);
                    assert!(order[1..].iter().all(|selection| {
                        selection["config_source"] == "owner"
                            && selection["startup_unavailable"] == true
                    }));
                    saved_child_order = Some(order.clone());
                }
                if selection_order == 21 {
                    anyhow::ensure!(
                        source == "thread" && !unavailable,
                        "the child must not initially have a rejected worker"
                    );
                }
                if !explicit_selection {
                    anyhow::ensure!(
                        source == "owner" && unavailable,
                        "implicit child must persist the reported startup-unavailable owner selection"
                    );
                }
                let (source, unavailable, implicit, order) =
                    saved_restart_worker(parent_path.as_path(), REMOTE_ID).await?;
                eprintln!(
                    "saved parent before restart: source={source}, startup_unavailable={unavailable}, implicit={implicit}, order={order:?}"
                );
                if late_registration_case {
                    assert!(implicit, "the saved parent must prove implicit selection");
                    assert_eq!(order[0]["environment_id"], LOCAL_ENVIRONMENT_ID);
                    assert_eq!(source, "owner");
                    assert!(unavailable);
                }
                if parent_after_restart {
                    anyhow::ensure!(
                        cold_before_spawn || explicit_selection || source == "owner" && unavailable,
                        "parent must initially persist the reported owner selection"
                    );
                }
                if selection_order == 20 {
                    let path = codex_home.path().join("config.toml");
                    let mut config: toml::Value = toml::from_str(&std::fs::read_to_string(&path)?)?;
                    let root = config.as_table_mut().context("test config table")?;
                    root.remove("permissions");
                    root.remove("default_permissions");
                    std::fs::write(path, toml::to_string(&config)?)?;
                }
                if strict_current_default {
                    let path = codex_home.path().join("config.toml");
                    let mut config: toml::Value = toml::from_str(&std::fs::read_to_string(&path)?)?;
                    config.as_table_mut().context("test config table")?.insert(
                        "sandbox_mode".to_string(),
                        toml::Value::String("read-only".to_string()),
                    );
                    std::fs::write(path, toml::to_string(&config)?)?;
                }
                if selection_order == 23 {
                    std::fs::write(
                        codex_home.path().join("requirements.toml"),
                        "allowed_sandbox_modes = [\"read-only\"]\n",
                    )?;
                }
                if matches!(selection_order, 24 | 26) {
                    std::fs::write(
                        codex_home.path().join("requirements.toml"),
                        "allowed_permission_profiles = { \":read-only\" = true }\ndefault_permissions = \":read-only\"\n",
                    )?;
                }
                if selection_order == 25 {
                    std::fs::write(
                        codex_home.path().join("requirements.toml"),
                        "allowed_permission_profiles = { managed-child = true }\ndefault_permissions = \"managed-child\"\n[permissions.managed-child]\nextends = \":read-only\"\n",
                    )?;
                }
                if selection_order == 27 {
                    std::fs::write(
                        codex_home.path().join("requirements.toml"),
                        "allowed_permission_profiles = { user-child = true }\ndefault_permissions = \"user-child\"\n[permissions.managed-base]\nextends = \":read-only\"\n",
                    )?;
                }
                let _ = stop.take().expect("first executor stop").send(());
                let _ = timeout(
                    DEFAULT_READ_TIMEOUT,
                    executor.take().expect("first executor"),
                )
                .await?;
                if let Some(address) = parent_worker_address {
                    let _ = parent_worker_stop
                        .take()
                        .expect("parent worker stop")
                        .send(());
                    let _ = timeout(
                        DEFAULT_READ_TIMEOUT,
                        parent_worker_executor
                            .take()
                            .expect("parent worker executor"),
                    )
                    .await?;
                    let listener = TcpListener::bind(address).await?;
                    let (next_stop, stopped) = oneshot::channel();
                    parent_worker_stop = Some(next_stop);
                    parent_worker_executor = Some(AbortOnDropHandle::new(tokio::spawn(
                        serve_instruction_discovery_executor(
                            listener,
                            InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                                source: remote_source.clone(),
                                instructions: Arc::clone(&instructions),
                                gate: None,
                            },
                            Arc::clone(&parent_worker_requests),
                            stopped,
                        ),
                    )));
                }
                let listener = TcpListener::bind(worker_addr).await?;
                let (next_stop, stopped) = oneshot::channel();
                stop = Some(next_stop);
                executor = Some(AbortOnDropHandle::new(tokio::spawn(
                    serve_instruction_discovery_executor(
                        listener,
                        InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                            source: remote_source.clone(),
                            instructions: Arc::clone(&instructions),
                            gate: None,
                        },
                        Arc::clone(&requests),
                        stopped,
                    ),
                )));
                if let Some(listener) = replacement_listener.take() {
                    let (stop, stopped) = oneshot::channel();
                    replacement_stop = Some(stop);
                    replacement_executor = Some(AbortOnDropHandle::new(tokio::spawn(
                        serve_instruction_discovery_executor(
                            listener,
                            InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                                source: remote_source.clone(),
                                instructions: Arc::clone(&instructions),
                                gate: None,
                            },
                            Arc::clone(&replacement_requests),
                            stopped,
                        ),
                    )));
                }
                app = TestAppServer::builder()
                    .with_codex_home(codex_home.path())
                    .with_env_overrides(&[("HOME", Some(isolated_home)), ("SHELL", Some("/bin/bash")), ("FRODEX_HOST_CANARY", Some("host-canary-value"))])
                    .without_auto_env()
                    .with_json_logging(
                        "warn,codex_core::environment_selection=debug,codex_core::agent::control::residency=debug",
                    )
                    .build_initialized()
                    .await?;
                if dynamic_registration && !late_registration_case {
                    let request = app
                        .send_raw_request(
                            "environment/add",
                            Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_addr}")})),
                        )
                        .await?;
                    let _: serde_json::Value =
                        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
                }
                if let Some(address) = parent_worker_address {
                    let request = app
                        .send_raw_request(
                            "environment/add",
                            Some(json!({"environmentId": PARENT_REMOTE_ID, "execServerUrl": format!("ws://{address}")})),
                        )
                        .await?;
                    let _: serde_json::Value =
                        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
                }
                if many_workers {
                    register_inert_restart_workers(
                        &mut app,
                        inert_addr,
                        if distinct_parent_worker { 36 } else { 37 },
                    )
                    .await?;
                }
                if selection_order == 4 {
                    let starts = requests.process_starts.load(Ordering::Relaxed);
                    let request = app
                        .send_thread_resume_request(ThreadResumeParams {
                            thread_id: id.clone(),
                            exclude_turns: true,
                            ..Default::default()
                        })
                        .await?;
                    let error = timeout(
                        BOUNDED_RESUME_TIMEOUT,
                        app.read_stream_until_error_message(RequestId::Integer(request)),
                    )
                    .await??;
                    anyhow::ensure!(error.error.message.contains("resume the parent first"));
                    assert_eq!(requests.process_starts.load(Ordering::Relaxed), starts);
                }
                let request = app
                    .send_thread_resume_request(ThreadResumeParams {
                        thread_id: root.id.clone(),
                        exclude_turns: true,
                        permissions: (selection_order == 12 || named_resume_workspace)
                            .then(|| ":workspace".to_string()),
                        sandbox: if explicit_resume_workspace {
                            Some(codex_app_server_protocol::SandboxMode::WorkspaceWrite)
                        } else {
                            (selection_order == 13)
                                .then_some(codex_app_server_protocol::SandboxMode::ReadOnly)
                        },
                        approval_policy: changed_approval
                            .then_some(codex_app_server_protocol::AskForApproval::OnRequest),
                        ..Default::default()
                    })
                    .await?;
                let request = if selection_order == 20 {
                    let error = timeout(
                        BOUNDED_RESUME_TIMEOUT,
                        app.read_stream_until_error_message(RequestId::Integer(request)),
                    )
                    .await??;
                    assert_eq!(error.error.code, -32600);
                    assert!(
                        error
                            .error
                            .message
                            .contains("Could not load saved permission profile `child-test`"),
                        "unexpected deleted-profile error: {error:?}"
                    );
                    assert_eq!(
                        requests.process_starts.load(Ordering::Relaxed),
                        starts_before
                    );
                    // Resume under an explicit replacement to exercise the saved child's
                    // worker denial and local-only followup as well as the parent's refusal.
                    app.send_thread_resume_request(ThreadResumeParams {
                        thread_id: root.id.clone(),
                        exclude_turns: true,
                        permissions: Some(":workspace".to_string()),
                        ..Default::default()
                    })
                    .await?
                } else {
                    request
                };
                if register_with_resume_request {
                    // Both requests are in flight; this does not assume the internal order.
                    let registration = app
                        .send_raw_request(
                            "environment/add",
                            Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_addr}")})),
                        )
                        .await?;
                    let _: serde_json::Value =
                        timeout(DEFAULT_READ_TIMEOUT, app.read_response(registration)).await??;
                }
                let resumed: ThreadResumeResponse =
                    timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request)).await??;
                assert_eq!(resumed.thread.id, root.id);
                if expected_default_denial || explicit_resume_workspace || named_resume_workspace {
                    assert_eq!(
                        serde_json::to_value(&resumed.sandbox)?["type"],
                        if explicit_resume_workspace || named_resume_workspace {
                            "workspaceWrite"
                        } else {
                            "readOnly"
                        }
                    );
                }
                if changed_approval {
                    assert_eq!(
                        resumed.approval_policy,
                        codex_app_server_protocol::AskForApproval::OnRequest
                    );
                }
                if direct_resume {
                    let request = app
                        .send_thread_resume_request(ThreadResumeParams {
                            thread_id: id.clone(),
                            exclude_turns: true,
                            ..Default::default()
                        })
                        .await?;
                    let child: ThreadResumeResponse =
                        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request)).await??;
                    assert_eq!(child.thread.id, id);
                    if distinct_parent_worker {
                        assert_eq!(
                            serde_json::to_value(&resumed.sandbox)?,
                            serde_json::to_value(&child.sandbox)?
                        );
                        assert_eq!(
                            resumed.runtime_workspace_roots,
                            child.runtime_workspace_roots
                        );
                        assert_eq!(resumed.approval_policy, child.approval_policy);
                        assert_eq!(
                            serde_json::to_value(&resumed.active_permission_profile)?,
                            serde_json::to_value(&child.active_permission_profile)?
                        );
                    }
                    if changed_approval {
                        assert_eq!(
                            child.approval_policy,
                            codex_app_server_protocol::AskForApproval::OnRequest
                        );
                    }
                    if pre_parent_child_turn {
                        let starts = requests.process_starts.load(Ordering::Relaxed);
                        let request = app
                            .send_turn_start_request(text_turn_params(
                                id.clone(),
                                "Direct before parent followup",
                            ))
                            .await?;
                        let denied = timeout(
                            BOUNDED_RESUME_TIMEOUT,
                            app.read_stream_until_error_message(RequestId::Integer(request)),
                        )
                        .await??;
                        anyhow::ensure!(
                            denied
                                .error
                                .message
                                .contains("direct app-server input is not allowed"),
                            "direct child turn must be rejected: {denied:?}"
                        );
                        assert_eq!(requests.process_starts.load(Ordering::Relaxed), starts);
                        let loaded: ThreadLoadedListResponse = app
                            .request(|request_id| ClientRequest::ThreadLoadedList {
                                request_id,
                                params: ThreadLoadedListParams::default(),
                            })
                            .await?;
                        assert!(loaded.data.contains(&id));
                    }
                }
                if late_registration_case
                    && !register_with_resume_request
                    && (!late_registration_denied
                        || replace_late_registration
                        || failed_required_mcp
                        || healthy_required_mcp
                        || deny_unproven
                        || nonempty_target_config)
                {
                    for index in 0..if replace_late_registration { 2 } else { 1 } {
                        if index == 1 {
                            timeout(DEFAULT_READ_TIMEOUT, async {
                                while requests.connections.load(Ordering::Relaxed) < 2 {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            })
                            .await
                            .context("first registration did not connect before replacement")?;
                        }
                        let address = if index == 1 {
                            replacement_addr.context("replacement address")?
                        } else {
                            worker_addr
                        };
                        let request = app
                            .send_raw_request(
                                "environment/add",
                                Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{address}")})),
                            )
                            .await?;
                        let _: serde_json::Value =
                            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
                        if replace_late_registration || deny_unproven {
                            let info = app
                                .send_raw_request(
                                    "environment/info",
                                    Some(json!({"environmentId": REMOTE_ID})),
                                )
                                .await?;
                            let _: serde_json::Value =
                                timeout(DEFAULT_READ_TIMEOUT, app.read_response(info)).await??;
                        }
                    }
                    if replace_late_registration {
                        timeout(DEFAULT_READ_TIMEOUT, async {
                            while replacement_requests.connections.load(Ordering::Relaxed) == 0 {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await
                        .context("replacement registration did not connect")?;
                    }
                    if deny_unproven {
                        timeout(DEFAULT_READ_TIMEOUT, async {
                            while requests.connections.load(Ordering::Relaxed) < 2 {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await
                        .context("late registration did not connect")?;
                    }
                }
                if disable_required_during_publication || cancel_during_mcp_discovery {
                    requests
                        .hold_second_config_read
                        .store(true, Ordering::Relaxed);
                }
                if slow_workers {
                    timeout(BOUNDED_RESUME_TIMEOUT, async {
                        while stalled_requests.load(Ordering::Relaxed) < 16 {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .context("sixteen slow workers must start discovery")?;
                }
                if parent_after_restart {
                    let parent_worker = if distinct_parent_worker {
                        PARENT_REMOTE_ID
                    } else {
                        REMOTE_ID
                    };
                    let command = json!({"cmd": "printf parent_ok", "environment_id": parent_worker, "workdir": worker_workspace.to_string_lossy(), "login": false});
                    let script = format!("text(await tools.exec_command({command}));");
                    let parent_id = root.id.clone();
                    responses::mount_sse_once_match(
                        &server,
                        move |request: &wiremock::Request| {
                            request
                                .headers
                                .get("thread-id")
                                .is_some_and(|id| id == parent_id.as_str())
                                && String::from_utf8_lossy(&request.body)
                                    .contains("Verify resumed parent")
                        },
                        responses::sse(vec![
                            responses::ev_custom_tool_call("restart-parent-first", "exec", &script),
                            responses::ev_completed("restart-parent-first"),
                        ]),
                    )
                    .await;
                    responses::mount_sse_once_match(
                        &server,
                        |request: &wiremock::Request| {
                            String::from_utf8_lossy(&request.body).contains("restart-parent-first")
                        },
                        responses::sse(vec![
                            responses::ev_custom_tool_call("restart-parent-retry", "exec", &script),
                            responses::ev_completed("restart-parent-retry"),
                        ]),
                    )
                    .await;
                    let done = responses::mount_sse_once_match(
                        &server,
                        |request: &wiremock::Request| {
                            String::from_utf8_lossy(&request.body).contains("restart-parent-retry")
                        },
                        responses::sse(vec![
                            responses::ev_assistant_message("restart-parent-done", "done"),
                            responses::ev_completed("restart-parent-done"),
                        ]),
                    )
                    .await;
                    timeout(
                        BOUNDED_RESUME_TIMEOUT,
                        app.start_turn_and_wait_for_completion(text_turn_params(
                            root.id.clone(),
                            "Verify resumed parent",
                        )),
                    )
                    .await??;
                    let request = done.single_request();
                    let first = request.custom_tool_call_output("restart-parent-first");
                    anyhow::ensure!(
                        !first
                            .to_string()
                            .contains("No usable execution environment"),
                        "resumed parent was denied: {first}"
                    );
                    let retry = request.custom_tool_call_output("restart-parent-retry");
                    anyhow::ensure!(
                        retry.to_string().contains("parent_ok"),
                        "resumed parent did not execute: {retry}"
                    );
                    if distinct_parent_worker {
                        assert!(
                            parent_worker_requests
                                .process_starts
                                .load(Ordering::Relaxed)
                                > 0
                        );
                    }
                    let (source, unavailable, implicit, order) =
                        timeout(DEFAULT_READ_TIMEOUT, async {
                            loop {
                                if let Ok((source, unavailable, implicit, order)) =
                                    saved_restart_worker(parent_path.as_path(), REMOTE_ID).await
                                    && source == "thread"
                                    && !unavailable
                                {
                                    break (source, unavailable, implicit, order);
                                }
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await
                        .context(
                            "parent checkpoint did not change to the resumed thread selection",
                        )?;
                    eprintln!(
                        "saved parent after restart: source={source}, startup_unavailable={unavailable}, implicit={implicit}, order={order:?}"
                    );
                    if distinct_parent_worker {
                        assert!(implicit);
                        assert_eq!(order.len(), 39);
                        assert!(order[1..].iter().all(|selection| {
                            selection["config_source"] == "thread"
                                && selection["startup_unavailable"] != true
                        }));
                        for (parent, child) in order.iter().zip(
                            saved_child_order
                                .as_ref()
                                .context("saved child selections")?,
                        ) {
                            for key in ["environment_id", "cwd", "workspace_roots"] {
                                assert_eq!(parent[key], child[key], "selected {key}");
                            }
                        }
                    }
                    if named_resume_workspace {
                        let parent_settings = saved_restart_settings(parent_path.as_path()).await?;
                        let child_settings = &saved_child_settings
                            .as_ref()
                            .context("saved child settings")?
                            .1;
                        assert_eq!(
                            parent_settings.permission_profile,
                            child_settings.permission_profile
                        );
                        assert_eq!(parent_settings.cwd, child_settings.cwd);
                        assert_eq!(
                            parent_settings.workspace_roots,
                            child_settings.workspace_roots
                        );
                        assert_eq!(
                            parent_settings.runtime_workspace_roots,
                            child_settings.runtime_workspace_roots
                        );
                        assert_eq!(
                            parent_settings.profile_workspace_roots,
                            child_settings.profile_workspace_roots
                        );
                        assert_eq!(
                            parent_settings
                                .active_permission_profile
                                .as_ref()
                                .map(|profile| profile.id.as_str()),
                            Some(":workspace")
                        );
                        assert_eq!(
                            child_settings
                                .active_permission_profile
                                .as_ref()
                                .map(|profile| profile.id.as_str()),
                            named_start_workspace.then_some(":workspace")
                        );
                    }
                }
            } else if residency {
                let loaded: ThreadLoadedListResponse = app
                    .request(|request_id| ClientRequest::ThreadLoadedList {
                        request_id,
                        params: ThreadLoadedListParams::default(),
                    })
                    .await?;
                assert!(
                    loaded.data.contains(&id),
                    "child must initially be resident"
                );
                let parent_id = root.id.clone();
                responses::mount_sse_once_match(
                    &server,
                    move |request: &wiremock::Request| {
                        request
                            .headers
                            .get("thread-id")
                            .is_some_and(|id| id == parent_id.as_str())
                            && String::from_utf8_lossy(&request.body)
                                .contains("Create residency pressure")
                    },
                    responses::sse(vec![
                        responses::ev_function_call_with_namespace(
                            "pressure-spawn",
                            "collaboration",
                            "spawn_agent",
                            &json!({"task_name": "pressure", "fork_turns": "none", "message": "Finish pressure task"}).to_string(),
                        ),
                        responses::ev_completed("pressure-spawn"),
                    ]),
                )
                .await;
                let parent_id = root.id.clone();
                responses::mount_sse_once_match(
                    &server,
                    move |request: &wiremock::Request| {
                        request
                            .headers
                            .get("thread-id")
                            .is_some_and(|id| id != parent_id.as_str())
                            && String::from_utf8_lossy(&request.body)
                                .contains("Finish pressure task")
                    },
                    responses::sse(vec![
                        responses::ev_assistant_message("pressure-child-done", "done"),
                        responses::ev_completed("pressure-child-done"),
                    ]),
                )
                .await;
                let parent_id = root.id.clone();
                responses::mount_sse_once_match(
                    &server,
                    move |request: &wiremock::Request| {
                        request
                            .headers
                            .get("thread-id")
                            .is_some_and(|id| id == parent_id.as_str())
                            && String::from_utf8_lossy(&request.body).contains("pressure-spawn")
                    },
                    responses::sse(vec![
                        responses::ev_assistant_message("pressure-parent-done", "done"),
                        responses::ev_completed("pressure-parent-done"),
                    ]),
                )
                .await;
                timeout(
                    BOUNDED_RESUME_TIMEOUT,
                    app.start_turn_and_wait_for_completion(text_turn_params(
                        root.id.clone(),
                        "Create residency pressure",
                    )),
                )
                .await??;
                timeout(
                    BOUNDED_RESUME_TIMEOUT,
                    app.read_stream_until_matching_notification(
                        "pressure child completed",
                        |notification| {
                            notification.method == "turn/completed"
                                && notification.params.as_ref().is_some_and(|params| {
                                    params["threadId"] != root.id && params["threadId"] != id
                                })
                        },
                    ),
                )
                .await??;
                app.wait_for_matching_json_log_event(
                    "the child was evicted by agent residency",
                    |event| {
                        event["fields"]["message"] == "resident agent evicted"
                            && event["fields"]["thread_id"] == id
                            && event["fields"]["inherited_default_secondaries"] == 1
                    },
                    DEFAULT_READ_TIMEOUT,
                )
                .await?;
                let loaded: ThreadLoadedListResponse = app
                    .request(|request_id| ClientRequest::ThreadLoadedList {
                        request_id,
                        params: ThreadLoadedListParams::default(),
                    })
                    .await?;
                assert!(
                    !loaded.data.contains(&id),
                    "evicted child must not be loaded"
                );
            } else {
                let unsubscribed: ThreadUnsubscribeResponse = app
                    .request(|request_id| ClientRequest::ThreadUnsubscribe {
                        request_id,
                        params: ThreadUnsubscribeParams {
                            thread_id: id.clone(),
                        },
                    })
                    .await?;
                assert_eq!(unsubscribed.status, ThreadUnsubscribeStatus::Unsubscribed);
                let closed: ThreadClosedNotification =
                    timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
                assert_eq!(closed.thread_id, id);
            }
        }
    }
    if expected_default_denial
        || named_parent_then_narrows
        || named_disjoint_worker
        || matches!(selection_order, 12 | 13 | 16 | 17 | 20)
    {
        let id = child_id.as_ref().context("spawned child")?.clone();
        let starts = requests.process_starts.load(Ordering::Relaxed);
        let parent_id = root.id.clone();
        responses::mount_sse_once_match(
            &server,
            move |request: &wiremock::Request| {
                request
                    .headers
                    .get("thread-id")
                    .is_some_and(|id| id == parent_id.as_str())
                    && String::from_utf8_lossy(&request.body).contains("Run local-only followup")
            },
            responses::sse(vec![
                responses::ev_function_call_with_namespace(
                    "parent-local-only",
                    "collaboration",
                    "followup_task",
                    &json!({"target": id, "message": "Complete this local-only followup"})
                        .to_string(),
                ),
                responses::ev_completed("parent-local-only"),
            ]),
        )
        .await;
        responses::mount_sse_once_match(
            &server,
            |request: &wiremock::Request| {
                String::from_utf8_lossy(&request.body).contains("parent-local-only")
            },
            responses::sse(vec![
                responses::ev_assistant_message("parent-local-done", "done"),
                responses::ev_completed("parent-local-done"),
            ]),
        )
        .await;
        let child = child_id.as_ref().context("spawned child")?.clone();
        let child_match = child.clone();
        let local = responses::mount_sse_once_match(
            &server,
            move |request: &wiremock::Request| {
                request
                    .headers
                    .get("thread-id")
                    .is_some_and(|id| id == child_match.as_str())
                    && String::from_utf8_lossy(&request.body)
                        .contains("Complete this local-only followup")
            },
            responses::sse(vec![
                responses::ev_assistant_message("child-local-done", "local followup completed"),
                responses::ev_completed("child-local-done"),
            ]),
        )
        .await;
        timeout(
            BOUNDED_RESUME_TIMEOUT,
            app.start_turn_and_wait_for_completion(text_turn_params(
                root.id.clone(),
                "Run local-only followup",
            )),
        )
        .await??;
        timeout(
            BOUNDED_RESUME_TIMEOUT,
            app.read_stream_until_matching_notification(
                "local-only child completed",
                |notification| {
                    notification.method == "turn/completed"
                        && notification
                            .params
                            .as_ref()
                            .is_some_and(|params| params["threadId"] == child)
                },
            ),
        )
        .await??;
        assert_eq!(local.requests().len(), 1);
        assert_eq!(requests.process_starts.load(Ordering::Relaxed), starts);
    }
    let starts = requests.process_starts.load(Ordering::Relaxed);
    if cancel_during_mcp_discovery {
        assert_eq!(starts, 1, "only the fresh child command may run");
        assert_eq!(requests.mcp_starts.load(Ordering::Relaxed), 0);
    } else {
        anyhow::ensure!(
            starts
                >= if late_registration_denied
                    || disable_required_during_publication
                    || expected_default_denial
                    || named_parent_then_narrows
                    || named_disjoint_worker
                    || matches!(selection_order, 12 | 13 | 16 | 17 | 20 | 23..=27)
                {
                    1
                } else if parent_uses_worker {
                    3
                } else {
                    2
                },
            "fresh and resumed child commands did not run"
        );
    }
    if late_registration_denied
        && !replace_late_registration
        && !failed_required_mcp
        && !healthy_required_mcp
        && !deny_unproven
        && !nonempty_target_config
    {
        drop(stop.take());
        let executor = executor.take().expect("unregistered executor");
        executor.abort();
        let _ = executor.await;
    } else if replace_late_registration {
        let _ = stop.take().expect("executor stop").send(());
        let _ = timeout(DEFAULT_READ_TIMEOUT, executor.take().expect("executor")).await?;
    } else {
        stop.take()
            .expect("executor stop")
            .send(())
            .expect("executor active");
        timeout(DEFAULT_READ_TIMEOUT, executor.take().expect("executor")).await???;
    }
    if let Some(stop) = replacement_stop.take() {
        stop.send(()).expect("replacement executor active");
        timeout(
            DEFAULT_READ_TIMEOUT,
            replacement_executor.take().expect("replacement executor"),
        )
        .await???;
    }
    if distinct_parent_worker {
        parent_worker_stop
            .take()
            .expect("parent worker stop")
            .send(())
            .expect("parent worker active");
        timeout(
            DEFAULT_READ_TIMEOUT,
            parent_worker_executor
                .take()
                .expect("parent worker executor"),
        )
        .await???;
    }
    if let Some((path, before)) = saved_child_settings {
        let status = timeout(BOUNDED_RESUME_TIMEOUT, app.shutdown_gracefully()).await??;
        anyhow::ensure!(
            status.success(),
            "restarted app-server did not exit cleanly: {status}"
        );
        let after = saved_restart_settings(path.as_path()).await?;
        assert_eq!(after.permission_profile, before.permission_profile);
        assert_eq!(
            after.active_permission_profile,
            before.active_permission_profile
        );
        assert_eq!(
            after.profile_workspace_roots,
            before.profile_workspace_roots
        );
        if changed_approval {
            assert_eq!(
                after.approval_policy,
                codex_protocol::protocol::AskForApproval::OnRequest
            );
        }
        if explicit_start_workspace || explicit_start_read_only {
            let (file_system, _) = after.permission_profile.to_runtime_permissions();
            assert_eq!(
                file_system.can_write_local_path_with_cwd(workspace.as_path(), workspace.as_path()),
                explicit_start_workspace,
                "the child's saved permissions must preserve the explicit start sandbox"
            );
        }
        if selection_order == 17 {
            let (file_system, _) = after.permission_profile.to_runtime_permissions();
            assert!(
                file_system.can_write_local_path_with_cwd(workspace.as_path(), workspace.as_path())
            );
        }
    }
    Ok(())
}

async fn check_requested_secondary_before_first_command(fork: bool) -> Result<()> {
    const REMOTE_ID: &str = "requested-worker";
    const STALLED_ID: &str = "unrelated-stalled-worker";
    const FIRST_CALL: &str = "request-verification";
    const CONCURRENT_CALL: &str = "concurrent-verification";
    const RETRY_CALL: &str = "command-after-instructions";

    let server = responses::start_mock_server().await;
    let call = |id: &str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "hostname -s", "environment_id": REMOTE_ID, "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let mock = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_response_created("two-verifications"),
                responses::ev_exec_command_call_with_args(
                    FIRST_CALL,
                    &json!({"cmd": "hostname -s", "environment_id": REMOTE_ID, "login": false}),
                ),
                responses::ev_exec_command_call_with_args(
                    CONCURRENT_CALL,
                    &json!({"cmd": "hostname -s", "environment_id": REMOTE_ID, "login": false}),
                ),
                responses::ev_completed("two-verifications"),
            ]),
            call(RETRY_CALL),
            create_final_assistant_message_sse_response("done")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let target = TcpListener::bind("127.0.0.1:0").await?;
    let stalled = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = {REMOTE_ID:?}\nurl = \"ws://{}\"\n\n[[environments]]\nid = {STALLED_ID:?}\nurl = \"ws://{}\"\n",
            target.local_addr()?,
            stalled.local_addr()?,
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let source_id = if fork {
        Some(seed_resume_with_saved_environments(
            codex_home.path(),
            &workspace,
            &[LOCAL_ENVIRONMENT_ID, REMOTE_ID, STALLED_ID],
            true,
            Some(REMOTE_ID),
        )?)
    } else {
        None
    };
    let gate = Arc::new(Semaphore::new(0));
    let target_requests = Arc::new(InstructionDiscoveryRequests::default());
    let stalled_requests = Arc::new(InstructionDiscoveryRequests::default());
    let (stop_target, target_stop) = oneshot::channel();
    let target_task = tokio::spawn(serve_instruction_discovery_executor(
        target,
        InstructionDiscoveryExecutor::HeldMetadata {
            source: remote_source,
            gate: Arc::clone(&gate),
            process_call_id: RETRY_CALL,
        },
        Arc::clone(&target_requests),
        target_stop,
    ));
    let (stop_stalled, stalled_stop) = oneshot::channel();
    let stalled_task = tokio::spawn(serve_instruction_discovery_executor(
        stalled,
        InstructionDiscoveryExecutor::Stalled,
        Arc::clone(&stalled_requests),
        stalled_stop,
    ));
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let thread_id = if let Some(source_id) = source_id {
        let request = app
            .send_raw_request(
                "thread/fork",
                Some(json!({"threadId": source_id, "excludeTurns": true})),
            )
            .await?;
        let fork: ThreadForkResponse =
            timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
        fork.thread.id
    } else {
        let request = app
            .send_thread_start_request(ThreadStartParams {
                cwd: Some(workspace.to_string_lossy().into_owned()),
                ephemeral: Some(true),
                ..Default::default()
            })
            .await?;
        let thread: ThreadStartResponse =
            timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
        thread.thread.id
    };
    timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        target_requests.stalled_metadata_seen.notified(),
    )
    .await?;
    timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        stalled_requests.stalled_metadata_seen.notified(),
    )
    .await?;

    let (completed, ()) = timeout(LOCAL_CONVERSATION_TIMEOUT, async {
        tokio::join!(
            app.start_turn_and_wait_for_completion(text_turn_params(
                thread_id,
                "Use the selected worker.",
            )),
            async {
                while mock.requests().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                gate.add_permits(1);
            }
        )
    })
    .await?;
    assert_eq!(completed?.turn.status, TurnStatus::Completed);
    let model_requests = mock.requests();
    assert_eq!(model_requests.len(), 3);
    let target_label = format!("for `{REMOTE_ID}`");
    assert!(
        model_requests[0]
            .message_input_texts("user")
            .iter()
            .all(|text| !text.contains(&target_label))
    );
    assert!(
        model_requests[1]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(&target_label) && text.contains(AGENTS_INSTRUCTIONS))
    );
    for call_id in [FIRST_CALL, CONCURRENT_CALL] {
        let (output, success) = model_requests[1]
            .function_call_output_content_and_success(call_id)
            .context("first command is deferred")?;
        assert_ne!(success, Some(true));
        assert!(
            output
                .as_deref()
                .is_some_and(|output| output.contains("command was not run"))
        );
    }
    assert_eq!(target_requests.process_starts.load(Ordering::Relaxed), 1);
    assert_eq!(stalled_requests.process_starts.load(Ordering::Relaxed), 0);
    let _ = stop_target.send(());
    let _ = stop_stalled.send(());
    timeout(DEFAULT_READ_TIMEOUT, target_task).await???;
    timeout(DEFAULT_READ_TIMEOUT, stalled_task).await???;
    Ok(())
}

#[test_case::test_case(false, true, true, false, false; "registered_before_wake")]
#[test_case::test_case(true, true, true, false, false; "registered_during_wake")]
#[test_case::test_case(false, false, true, false, false; "explicit_selected_worker")]
#[test_case::test_case(false, false, false, false, false; "explicit_unselected_worker")]
#[test_case::test_case(false, false, true, true, false; "owner_rejection")]
#[test_case::test_case(false, true, true, false, true; "replaced_registration")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn goal_supervisor_wake_reverifies_saved_root_worker(
    register_during_wake: bool,
    implicit_selection: bool,
    select_worker: bool,
    owner_rejection: bool,
    replace_registration: bool,
) -> Result<()> {
    use codex_app_server_protocol::EnvironmentAddResponse;
    use codex_app_server_protocol::TurnCompletedNotification;
    use core_test_support::streaming_sse::StreamingSseChunk;
    use core_test_support::streaming_sse::start_streaming_sse_server;
    use tokio_util::task::AbortOnDropHandle;

    const REMOTE_ID: &str = "goal-worker";
    const FIRST_CALL: &str = "goal-worker-verification";
    const RETRY_CALL: &str = "goal-worker-command";
    const FOLLOWUP: &str = "continue the goal on the saved worker";
    let denied = !select_worker || owner_rejection || replace_registration;
    let (release_first, first_gate) = oneshot::channel();
    let (release_next, next_gate) = oneshot::channel();
    let command = |id: &str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "printf parent_ok", "environment_id": REMOTE_ID, "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let mut response_streams = vec![
        vec![StreamingSseChunk {
            gate: None,
            body: responses::sse(vec![
                responses::ev_response_created("goal-supervisor"),
                responses::ev_function_call_with_namespace(
                    "goal-supervisor-followup",
                    "supervisor",
                    "followup_parent",
                    &json!({"message": FOLLOWUP}).to_string(),
                ),
                responses::ev_completed("goal-supervisor"),
            ]),
        }],
        vec![StreamingSseChunk {
            gate: Some(first_gate),
            body: command(FIRST_CALL),
        }],
        vec![StreamingSseChunk {
            gate: Some(next_gate),
            body: if denied {
                create_final_assistant_message_sse_response("worker denied")?
            } else {
                command(RETRY_CALL)
            },
        }],
    ];
    if !denied {
        response_streams.push(vec![StreamingSseChunk {
            gate: None,
            body: create_final_assistant_message_sse_response("worker complete")?,
        }]);
    }
    let (server, _completions) = start_streaming_sse_server(response_streams).await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    MockResponsesConfig::new(server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("workspace-write")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::Goals)
        .enable_feature(Feature::GoalSupervisor)
        .enable_feature(Feature::MultiAgentV2)
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let environment_ids = if select_worker {
        vec![LOCAL_ENVIRONMENT_ID, REMOTE_ID]
    } else {
        vec![LOCAL_ENVIRONMENT_ID]
    };
    let thread_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &environment_ids,
        implicit_selection,
        owner_rejection.then_some(REMOTE_ID),
    )?;
    let path = rollout_path(codex_home.path(), "2025-01-05T12-00-00", &thread_id);
    let mut settings = saved_restart_settings(&path).await?;
    settings.permission_profile = PermissionProfile::workspace_write();
    settings.active_permission_profile = Some(
        codex_protocol::models::ActivePermissionProfile::new(":workspace"),
    );
    let settings_event = json!({
        "timestamp": "2025-01-05T12:00:00Z",
        "type": "event_msg",
        "payload": {
            "type": "thread_settings_applied",
            "thread_id": thread_id,
            "thread_settings": settings,
        },
    });
    writeln!(
        OpenOptions::new().append(true).open(path)?,
        "{settings_event}"
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let worker_address = listener.local_addr()?;
    let worker_requests = Arc::new(InstructionDiscoveryRequests::default());
    let (_stop_worker, worker_stop) = oneshot::channel();
    let _worker = AbortOnDropHandle::new(tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::ReadyWithAnyProcess {
            source: PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?,
            instructions: Arc::new(std::sync::Mutex::new(AGENTS_INSTRUCTIONS.to_string())),
            gate: None,
        },
        Arc::clone(&worker_requests),
        worker_stop,
    )));
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let request = app
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let resumed: ThreadResumeResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request)).await??;
    assert_eq!(resumed.thread.id, thread_id);
    assert_eq!(
        resumed
            .active_permission_profile
            .as_ref()
            .map(|profile| profile.id.as_str()),
        Some(":workspace")
    );

    if !register_during_wake {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_address}")})),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        let request = app
            .send_raw_request(
                "environment/info",
                Some(json!({"environmentId": REMOTE_ID})),
            )
            .await?;
        let _: serde_json::Value =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        assert_eq!(worker_requests.connections.load(Ordering::Relaxed), 1);
    }
    let mut replacement_requests = None;
    let mut _stop_replacement = None;
    let mut _replacement = None;
    if replace_registration {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let requests = Arc::new(InstructionDiscoveryRequests::default());
        let (stop, stopped) = oneshot::channel();
        _stop_replacement = Some(stop);
        _replacement = Some(AbortOnDropHandle::new(tokio::spawn(
            serve_instruction_discovery_executor(
                listener,
                InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                    source: PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?,
                    instructions: Arc::new(std::sync::Mutex::new(AGENTS_INSTRUCTIONS.to_string())),
                    gate: None,
                },
                Arc::clone(&requests),
                stopped,
            ),
        )));
        let request = app
            .send_raw_request(
                "environment/add",
                Some(
                    json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{address}")}),
                ),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        let request = app
            .send_raw_request(
                "environment/info",
                Some(json!({"environmentId": REMOTE_ID})),
            )
            .await?;
        let _: serde_json::Value =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        assert_eq!(requests.connections.load(Ordering::Relaxed), 1);
        replacement_requests = Some(requests);
    }

    let request = app
        .send_raw_request(
            "thread/goal/set",
            Some(json!({"threadId": thread_id, "objective": "use the saved worker"})),
        )
        .await?;
    let _: serde_json::Value = timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    timeout(DEFAULT_READ_TIMEOUT, server.wait_for_request_count(2)).await?;
    let first_requests = server.requests().await;
    let first_root: serde_json::Value = serde_json::from_slice(&first_requests[1])?;
    assert!(first_root["input"].to_string().contains(FOLLOWUP));
    if select_worker {
        assert!(
            first_root["input"]
                .to_string()
                .contains("Executor did not complete startup discovery")
        );
    }
    if register_during_wake {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": REMOTE_ID, "execServerUrl": format!("ws://{worker_address}")})),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    }
    assert_eq!(worker_requests.process_starts.load(Ordering::Relaxed), 0);
    release_first.send(()).expect("first root response is held");
    timeout(DEFAULT_READ_TIMEOUT, server.wait_for_request_count(3)).await?;
    let requests = server.requests().await;
    let next_root: serde_json::Value = serde_json::from_slice(&requests[2])?;
    let first_output = next_root["input"]
        .as_array()
        .and_then(|input| {
            input.iter().find(|item| {
                item["type"] == "function_call_output" && item["call_id"] == FIRST_CALL
            })
        })
        .context("first worker command output")?["output"]
        .to_string();
    assert_eq!(worker_requests.process_starts.load(Ordering::Relaxed), 0);
    if denied {
        if select_worker {
            let reason = if replace_registration {
                REGISTRATION_CHANGED
            } else {
                VERIFICATION_INELIGIBLE
            };
            assert!(first_output.contains(reason), "{first_output}");
        } else {
            assert!(first_output.contains("unknown turn environment id"));
        }
    } else {
        assert!(first_output.contains("command was not run"));
        assert!(next_root["input"].to_string().contains(AGENTS_INSTRUCTIONS));
        assert!(worker_requests.instruction_reads.load(Ordering::Relaxed) > 0);
    }
    release_next.send(()).expect("next root response is held");
    if !denied {
        timeout(DEFAULT_READ_TIMEOUT, server.wait_for_request_count(4)).await?;
        let requests = server.requests().await;
        let final_root: serde_json::Value = serde_json::from_slice(&requests[3])?;
        let output = final_root["input"]
            .as_array()
            .and_then(|input| {
                input.iter().find(|item| {
                    item["type"] == "function_call_output" && item["call_id"] == RETRY_CALL
                })
            })
            .context("retried worker command output")?["output"]
            .to_string();
        assert!(output.contains("parent_ok"));
        assert_eq!(worker_requests.process_starts.load(Ordering::Relaxed), 1);
    }
    if let Some(requests) = replacement_requests {
        assert_eq!(requests.process_starts.load(Ordering::Relaxed), 0);
        assert_eq!(requests.instruction_reads.load(Ordering::Relaxed), 0);
    }
    let completed = timeout(BOUNDED_RESUME_TIMEOUT, async {
        loop {
            let completed: TurnCompletedNotification =
                app.read_notification("turn/completed").await?;
            if completed.thread_id == thread_id {
                return Ok::<_, anyhow::Error>(completed);
            }
        }
    })
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn requested_secondary_bypasses_saturated_optional_verifiers() -> Result<()> {
    use codex_app_server_protocol::EnvironmentAddResponse;
    const TARGET: &str = "late-target";
    const FIRST_CALL: &str = "priority-verification";
    const RETRY_CALL: &str = "priority-command";

    let server = responses::start_mock_server().await;
    let call = |id: &str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "hostname -s", "environment_id": TARGET, "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let mock = responses::mount_sse_sequence(
        &server,
        vec![
            call(FIRST_CALL),
            call(RETRY_CALL),
            create_final_assistant_message_sse_response("done")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let mut registrations = String::new();
    let mut stalled_tasks = Vec::new();
    let mut names = vec![LOCAL_ENVIRONMENT_ID.to_string()];
    for index in 0..16 {
        let name = format!("stalled-{index}");
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        registrations.push_str(&format!(
            "[[environments]]\nid = {name:?}\nurl = \"ws://{}\"\n\n",
            listener.local_addr()?
        ));
        names.push(name);
        let requests = Arc::new(InstructionDiscoveryRequests::default());
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(serve_instruction_discovery_executor(
            listener,
            InstructionDiscoveryExecutor::Stalled,
            Arc::clone(&requests),
            stopped,
        ));
        stalled_tasks.push((requests, stop, task));
    }
    names.push(TARGET.to_string());
    std::fs::write(codex_home.path().join("environments.toml"), registrations)?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let ids = names.iter().map(String::as_str).collect::<Vec<_>>();
    let source_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &ids,
        true,
        Some(TARGET),
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let request = app
        .send_raw_request(
            "thread/fork",
            Some(json!({"threadId": source_id, "excludeTurns": true})),
        )
        .await?;
    let fork: ThreadForkResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    for (requests, _, _) in &stalled_tasks {
        timeout(
            LOCAL_CONVERSATION_TIMEOUT,
            requests.stalled_metadata_seen.notified(),
        )
        .await?;
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let target_requests = Arc::new(InstructionDiscoveryRequests::default());
    let (stop_target, target_stop) = oneshot::channel();
    let target_task = tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::ReadyWithProcess {
            source: remote_source,
            process_call_id: RETRY_CALL,
        },
        Arc::clone(&target_requests),
        target_stop,
    ));
    let request = app
        .send_raw_request(
            "environment/add",
            Some(json!({"environmentId": TARGET, "execServerUrl": format!("ws://{address}")})),
        )
        .await?;
    let _: EnvironmentAddResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    let completed = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id,
            "Use the selected worker.",
        )),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        requests[0]
            .message_input_texts("user")
            .iter()
            .all(|text| !text.contains(AGENTS_INSTRUCTIONS))
    );
    assert!(
        requests[1]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );
    assert_eq!(target_requests.instruction_reads.load(Ordering::Relaxed), 1);
    assert_eq!(target_requests.process_starts.load(Ordering::Relaxed), 1);
    let _ = stop_target.send(());
    timeout(DEFAULT_READ_TIMEOUT, target_task).await???;
    for (_, stop, task) in stalled_tasks {
        let _ = stop.send(());
        timeout(DEFAULT_READ_TIMEOUT, task).await???;
    }
    Ok(())
}

#[tokio::test]
async fn instruction_budget_denies_requested_worker_without_blocking_local_turns() -> Result<()> {
    const TARGET: &str = "budget-worker";
    const CALL: &str = "budget-worker-command";
    const RETRY: &str = "budget-worker-retry";
    let server = responses::start_mock_server().await;
    let mock = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_response_created("budget-attempt"),
                responses::ev_exec_command_call_with_args(
                    CALL,
                    &json!({"cmd": "hostname -s", "environment_id": TARGET, "login": false}),
                ),
                responses::ev_completed("budget-attempt"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("budget-retry"),
                responses::ev_exec_command_call_with_args(
                    RETRY,
                    &json!({"cmd": "hostname -s", "environment_id": TARGET, "login": false}),
                ),
                responses::ev_completed("budget-retry"),
            ]),
            create_final_assistant_message_sse_response("continued locally")?,
            create_final_assistant_message_sse_response("continued locally again")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    let local_instructions = "L".repeat(AGENTS_INSTRUCTIONS.len());
    std::fs::write(workspace.join("AGENTS.md"), &local_instructions)?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = {TARGET:?}\nurl = \"ws://{}\"\n",
            listener.local_addr()?
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_root_config(&format!(
            "project_doc_max_bytes = {}",
            AGENTS_INSTRUCTIONS.len()
        ))
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let gate = Arc::new(Semaphore::new(0));
    let requests = Arc::new(InstructionDiscoveryRequests::default());
    let (stop, stopped) = oneshot::channel();
    let executor = tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::HeldMetadata {
            source: remote_source,
            gate: Arc::clone(&gate),
            process_call_id: CALL,
        },
        Arc::clone(&requests),
        stopped,
    ));
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let start = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let thread: ThreadStartResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(start)).await??;
    timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        requests.stalled_metadata_seen.notified(),
    )
    .await?;
    let thread_id = thread.thread.id;
    let (completed, ()) = timeout(LOCAL_CONVERSATION_TIMEOUT, async {
        tokio::join!(
            app.start_turn_and_wait_for_completion(text_turn_params(
                thread_id.clone(),
                "Try the worker."
            )),
            async {
                while mock.requests().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                gate.add_permits(1);
            }
        )
    })
    .await?;
    assert_eq!(completed?.turn.status, TurnStatus::Completed);
    let first = mock.requests();
    for (request, call) in [(&first[1], CALL), (&first[2], RETRY)] {
        let (output, success) = request
            .function_call_output_content_and_success(call)
            .context("budget denial")?;
        assert_ne!(success, Some(true));
        assert!(
            output
                .as_deref()
                .is_some_and(|text| text.contains("budget cannot include"))
        );
    }
    assert_eq!(requests.process_starts.load(Ordering::Relaxed), 0);

    let previous = app.json_log_events()?;
    wait_for_optional_secondary_verification(&app, TARGET, &previous, true).await?;
    let later = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(thread_id, "Continue locally.")),
    )
    .await??;
    assert_eq!(later.turn.status, TurnStatus::Completed);
    let model_requests = mock.requests();
    assert_eq!(model_requests.len(), 4);
    assert!(
        model_requests[3]
            .message_input_texts("user")
            .iter()
            .all(|text| !text.contains(AGENTS_INSTRUCTIONS))
    );
    assert_eq!(requests.process_starts.load(Ordering::Relaxed), 0);
    let _ = stop.send(());
    timeout(DEFAULT_READ_TIMEOUT, executor).await???;
    Ok(())
}

#[tokio::test]
async fn initially_unavailable_default_secondary_rejects_replaced_registration() -> Result<()> {
    check_initial_default_secondary_admission(
        /*replace_registration*/ true, /*expire_verification*/ false,
        /*first_turn_after_recovery*/ false,
    )
    .await
}

#[tokio::test]
async fn healthy_default_secondary_is_reverified_after_idle() -> Result<()> {
    check_initial_default_secondary_admission(
        /*replace_registration*/ false, /*expire_verification*/ true,
        /*first_turn_after_recovery*/ false,
    )
    .await
}

#[tokio::test]
async fn recovered_default_secondary_is_used_without_a_priming_turn() -> Result<()> {
    check_initial_default_secondary_admission(
        /*replace_registration*/ false, /*expire_verification*/ false,
        /*first_turn_after_recovery*/ true,
    )
    .await
}

#[tokio::test]
async fn unloading_thread_stops_optional_secondary_retries() -> Result<()> {
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::ErrorResponse;
    use tokio_tungstenite::tungstenite::handshake::server::Request;
    use tokio_tungstenite::tungstenite::handshake::server::Response;
    use tokio_tungstenite::tungstenite::http::StatusCode;

    const REMOTE_ID: &str = "unload-offline-worker";
    let server = responses::start_mock_server().await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"{REMOTE_ID}\"\nurl = \"ws://{}\"\n",
            listener.local_addr()?
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_root_config("thread_unload_delay_secs = 0")
        .with_provider_config("supports_websockets = false")
        .write(codex_home.path())?;
    let attempts = Arc::new(AtomicUsize::new(0));
    let (stop, mut stopped) = oneshot::channel();
    let rejected = {
        let attempts = Arc::clone(&attempts);
        tokio::spawn(async move {
            loop {
                let (stream, _) = tokio::select! {
                    _ = &mut stopped => return Ok::<_, anyhow::Error>(()),
                    connection = listener.accept() => connection?,
                };
                attempts.fetch_add(1, Ordering::SeqCst);
                let _ = accept_hdr_async(stream, |_: &Request, _: Response| {
                    let mut response = ErrorResponse::new(None);
                    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                    Err(response)
                })
                .await;
            }
        })
    };
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let started: ThreadStartResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request_id)).await??;
    wait_for_optional_secondary_verification(&app, REMOTE_ID, &[], /*verified*/ false).await?;
    let request_id = app
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: started.thread.id.clone(),
        })
        .await?;
    let unsubscribe: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(unsubscribe.status, ThreadUnsubscribeStatus::Unsubscribed);
    let closed: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
    assert_eq!(closed.thread_id, started.thread.id);
    // Allow any connection already accepted at shutdown to finish before measuring retries.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after_unload = attempts.load(Ordering::SeqCst);
    assert!(after_unload > 0);
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), after_unload);
    stop.send(()).expect("listener is running");
    timeout(DEFAULT_READ_TIMEOUT, rejected).await???;
    Ok(())
}

const VERIFICATION_INELIGIBLE: &str = "the current selection is not eligible for on-demand verification. No verification was attempted.";
const REGISTRATION_CHANGED: &str =
    "the captured worker registration is no longer current. Fresh verification is required.";
// A replacement can revoke verification before the next request checks the registration.
const REPLACEMENT_REFUSALS: &[&str] = &[
    REGISTRATION_CHANGED,
    VERIFICATION_INELIGIBLE,
    "the current selection is not eligible for on-demand verification. No verification was attempted. The worker's verification authority was revoked.",
];
const VERIFICATION_INCOMPLETE: &[&str] = &[
    "worker verification did not complete. Retry this worker when it is ready.",
    "verification timed out. Retry this worker when it is ready.",
];

fn assert_worker_refusal(output: Option<&str>, worker: &str, reasons: &[&str]) {
    let expected = format!(
        "Environment `{worker}` was not admitted; the command was not run: No usable execution environment: "
    );
    let reason = output.and_then(|text| text.strip_prefix(&expected));
    assert!(
        reason.is_some_and(|text| reasons.contains(&text)),
        "{output:?}"
    );
}

async fn check_initial_default_secondary_admission(
    replace_registration: bool,
    expire_verification: bool,
    first_turn_after_recovery: bool,
) -> Result<()> {
    use codex_app_server_protocol::EnvironmentAddResponse;
    use codex_app_server_protocol::EnvironmentInfoResponse;
    use codex_app_server_protocol::EnvironmentStatusKind;
    use codex_app_server_protocol::EnvironmentStatusResponse;
    use codex_app_server_protocol::SandboxPolicy;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::ErrorResponse;
    use tokio_tungstenite::tungstenite::handshake::server::Request;
    use tokio_tungstenite::tungstenite::handshake::server::Response;
    use tokio_tungstenite::tungstenite::http::StatusCode;
    use tokio_util::task::AbortOnDropHandle;

    const REMOTE_ID: &str = "initially-unavailable";
    const EARLY_CALL: &str = "exec-before-first-attachment";
    const LATER_CALL: &str = "exec-after-first-attachment";
    const LOCAL_INSTRUCTIONS: &str = "local instructions for the initial offline turn";
    const REMOTE_INSTRUCTIONS: &str = "instructions from the newly attached default executor";

    let server = responses::start_mock_server().await;
    let call = |id: &str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({
                    "cmd": "cat",
                    "environment_id": REMOTE_ID,
                    "login": false,
                    "tty": true,
                    "yield_time_ms": 250,
                }),
            ),
            responses::ev_completed(id),
        ])
    };
    let mut replies = vec![
        call(EARLY_CALL),
        create_final_assistant_message_sse_response("continued locally")?,
    ];
    if !first_turn_after_recovery {
        replies.push(create_final_assistant_message_sse_response(
            "checking the registered executor",
        )?);
    }
    if !replace_registration {
        replies.push(call("verify-recovered"));
    }
    replies.extend([
        call(LATER_CALL),
        create_final_assistant_message_sse_response(if replace_registration {
            "continued locally after replacement"
        } else {
            "remote terminal opened"
        })?,
    ]);
    if first_turn_after_recovery {
        replies.extend([
            call("verify-explicit"),
            call(LATER_CALL),
            create_final_assistant_message_sse_response("explicit remote terminal opened")?,
        ]);
    }
    let mock = responses::mount_sse_sequence(&server, replies).await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), LOCAL_INSTRUCTIONS)?;
    let workspace_uri = PathUri::from_abs_path(&workspace);
    let local_source = workspace_uri.join("AGENTS.md")?;
    let remote_source = workspace_uri.join("AGENTS.override.md")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let original_addr = listener.local_addr()?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!("[[environments]]\nid = \"{REMOTE_ID}\"\nurl = \"ws://{original_addr}\"\n"),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_sandbox_mode("workspace-write")
        .with_approval_policy("never")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .with_extra_config(&format!(
            "[projects.{}]\ntrust_level = \"trusted\"\n",
            json!(workspace.to_string_lossy()),
        ))
        .write(codex_home.path())?;

    let (allow_attach, mut attach_allowed) = oneshot::channel();
    let original = AbortOnDropHandle::new(tokio::spawn(async move {
        // Only the same-registration case releases this listener to accept upgrades.
        loop {
            let (stream, _) = tokio::select! {
                biased;
                allow = &mut attach_allowed => {
                    allow?;
                    return Ok::<_, anyhow::Error>(listener);
                }
                connection = listener.accept() => connection?,
            };
            let rejected = accept_hdr_async(stream, |_: &Request, _: Response| {
                let mut response = ErrorResponse::new(None);
                *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                Err(response)
            })
            .await;
            assert!(rejected.is_err(), "initial WebSocket must not attach");
        }
    }));

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .with_mock_chatgpt_backend()
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let started: ThreadStartResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request_id)).await??;
    assert!(matches!(
        started.sandbox,
        SandboxPolicy::WorkspaceWrite { .. }
    ));
    assert_eq!(
        started.instruction_sources,
        [LegacyAppPathString::from(local_source)]
    );
    let selections = started.thread.environments.context("default selections")?;
    assert_eq!(
        selections
            .iter()
            .map(|environment| environment.environment_id.as_str())
            .collect::<Vec<_>>(),
        [LOCAL_ENVIRONMENT_ID, REMOTE_ID],
    );
    let thread_id = started.thread.id;
    wait_for_optional_secondary_verification(&app, REMOTE_ID, &[], /*verified*/ false).await?;
    let previous_events = app.json_log_events()?;
    let first = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Continue while the default secondary is unavailable.",
        )),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    let input = requests[0].message_input_texts("user");
    assert!(input.iter().any(|text| text.contains(LOCAL_INSTRUCTIONS)));
    assert!(!input.iter().any(|text| text.contains(REMOTE_INSTRUCTIONS)));
    let (output, success) = requests[1]
        .function_call_output_content_and_success(EARLY_CALL)
        .context("denial of exec on the unattached executor")?;
    assert_ne!(success, Some(true));
    assert_worker_refusal(output.as_deref(), REMOTE_ID, VERIFICATION_INCOMPLETE);
    wait_for_optional_secondary_verification(
        &app,
        REMOTE_ID,
        &previous_events,
        /*verified*/ false,
    )
    .await?;

    let request_id = app
        .send_raw_request(
            "environment/status",
            Some(json!({"environmentId": REMOTE_ID})),
        )
        .await?;
    let status: EnvironmentStatusResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(status.status, EnvironmentStatusKind::Disconnected);
    assert!(
        status
            .error
            .as_deref()
            .is_some_and(|error| error.contains("503"))
    );
    let ready_listener = if replace_registration {
        TcpListener::bind("127.0.0.1:0").await?
    } else {
        allow_attach
            .send(())
            .expect("executor is still rejecting upgrades");
        timeout(DEFAULT_READ_TIMEOUT, original).await???
    };
    let ready_addr = ready_listener.local_addr()?;
    let (stop, stopped) = oneshot::channel();
    let (terminal_events, mut terminal_requests) = mpsc::unbounded_channel();
    let remote = AbortOnDropHandle::new(tokio::spawn(serve_quarantine_executor_with_terminal(
        ready_listener,
        Some((remote_source, REMOTE_INSTRUCTIONS)),
        /*metadata_fault*/ None,
        Some((LATER_CALL, terminal_events)),
        stopped,
    )));
    if replace_registration {
        assert_ne!(ready_addr, original_addr);
        let request_id = app
            .send_raw_request(
                "environment/add",
                Some(json!({
                    "environmentId": REMOTE_ID,
                    "execServerUrl": format!("ws://{ready_addr}"),
                })),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    } else {
        assert_eq!(ready_addr, original_addr);
    }
    if first_turn_after_recovery {
        // The listener is healthy now, but no environment/info or priming turn reconnects it.
        tokio::time::sleep(Duration::from_secs(18)).await;
    } else {
        // Connect without sending any thread setting or selection update.
        let request_id = app
            .send_raw_request(
                "environment/info",
                Some(json!({"environmentId": REMOTE_ID})),
            )
            .await?;
        let info: EnvironmentInfoResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
        assert_eq!(info.shell.name, "bash");
        assert_eq!(info.shell.path, "/bin/bash");

        let primed = timeout(
            DEFAULT_READ_TIMEOUT,
            app.start_turn_and_wait_for_completion(text_turn_params(
                thread_id.clone(),
                "Check the default executor without using it yet.",
            )),
        )
        .await??;
        assert_eq!(primed.turn.status, TurnStatus::Completed);
        if !replace_registration {
            wait_for_optional_secondary_verification(&app, REMOTE_ID, &[], /*verified*/ true)
                .await?;
        }
    }
    if expire_verification {
        tokio::time::sleep(Duration::from_secs(11)).await;
    }

    let later = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Use the recovered default secondary in the same workspace.",
        )),
    )
    .await??;
    assert_eq!(later.turn.status, TurnStatus::Completed);
    assert_ne!(first.turn.id, later.turn.id);
    let explicit_thread_id = if first_turn_after_recovery {
        let cwd = LegacyAppPathString::from_abs_path(&workspace);
        let environments = [LOCAL_ENVIRONMENT_ID, REMOTE_ID]
            .into_iter()
            .map(|id| TurnEnvironmentParams {
                environment_id: id.to_string(),
                cwd: cwd.clone(),
                runtime_workspace_roots: None,
            })
            .collect();
        let request_id = app
            .send_thread_start_request(ThreadStartParams {
                cwd: Some(workspace.to_string_lossy().into_owned()),
                environments: Some(environments),
                ephemeral: Some(true),
                ..Default::default()
            })
            .await?;
        let explicit: ThreadStartResponse =
            timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request_id)).await??;
        let thread_id = explicit.thread.id;
        let completed = timeout(
            BOUNDED_RESUME_TIMEOUT,
            app.start_turn_and_wait_for_completion(text_turn_params(
                thread_id.clone(),
                "Use the explicitly selected secondary in the same workspace.",
            )),
        )
        .await??;
        assert_eq!(completed.turn.status, TurnStatus::Completed);
        Some(thread_id)
    } else {
        None
    };
    let requests = mock.requests();
    let first_later_request = if first_turn_after_recovery { 2 } else { 3 };
    let later_index = first_later_request + usize::from(!replace_registration);
    assert_eq!(
        requests.len(),
        later_index + if explicit_thread_id.is_some() { 5 } else { 2 }
    );
    if !replace_registration {
        assert!(
            requests[first_later_request]
                .message_input_texts("user")
                .iter()
                .all(|text| !text.contains(REMOTE_INSTRUCTIONS))
        );
        assert_instruction_deferral(&requests[later_index], "verify-recovered", REMOTE_ID)?;
    }
    let mut default_command = None;
    if let Some(explicit_thread_id) = &explicit_thread_id {
        assert_instruction_deferral(&requests[later_index + 3], "verify-explicit", REMOTE_ID)?;
        let explicit_input = requests[later_index + 3].message_input_texts("user");
        assert!(
            explicit_input
                .iter()
                .any(|text| text.contains(REMOTE_INSTRUCTIONS))
        );
        let (output, success) = requests[later_index + 4]
            .function_call_output_content_and_success(LATER_CALL)
            .context("exec output from the explicitly selected executor")?;
        assert_ne!(success, Some(false));
        assert!(
            output
                .as_deref()
                .is_some_and(|output| output.contains("Process running with session ID "))
        );
        let mut command = timeout(DEFAULT_READ_TIMEOUT, terminal_requests.recv())
            .await?
            .context("explicit or default process/start RPC")?;
        if command["params"]["metadata"]["threadId"].as_str() != Some(explicit_thread_id.as_str()) {
            default_command = Some(command);
            command = timeout(DEFAULT_READ_TIMEOUT, terminal_requests.recv())
                .await?
                .context("explicit process/start RPC")?;
        }
        assert_eq!(
            command["params"]["metadata"]["threadId"].as_str(),
            Some(explicit_thread_id.as_str())
        );
        assert_eq!(command["params"]["cwd"], json!(workspace_uri));
    }
    if replace_registration {
        let priming_input = requests[2].message_input_texts("user");
        assert!(
            !priming_input
                .iter()
                .any(|text| text.contains(REMOTE_INSTRUCTIONS))
        );
    }
    let input = requests[later_index].message_input_texts("user");
    let instructions = input
        .iter()
        .rfind(|text| text.starts_with("# AGENTS.md instructions"))
        .context("current workspace instructions")?;
    assert!(instructions.contains(LOCAL_INSTRUCTIONS));
    if replace_registration {
        assert!(
            requests[2..]
                .iter()
                .flat_map(|request| request.message_input_texts("user"))
                .all(|text| !text.contains(REMOTE_INSTRUCTIONS)),
            "the replacement's instructions must not reach this thread"
        );
        let (output, success) = requests[later_index + 1]
            .function_call_output_content_and_success(LATER_CALL)
            .context("denial of exec on the replacement registration")?;
        assert_ne!(success, Some(true));
        assert_worker_refusal(output.as_deref(), REMOTE_ID, REPLACEMENT_REFUSALS);
        stop.send(()).expect("replacement is still connected");
        timeout(DEFAULT_READ_TIMEOUT, remote).await???;
        assert!(
            matches!(
                terminal_requests.try_recv(),
                Err(mpsc::error::TryRecvError::Disconnected)
            ),
            "the replacement must not receive process/start"
        );
        return Ok(());
    }
    assert!(instructions.contains(REMOTE_INSTRUCTIONS), "{instructions}");
    let (output, success) = requests[later_index + 1]
        .function_call_output_content_and_success(LATER_CALL)
        .context("exec output from the newly attached executor")?;
    assert_ne!(success, Some(false));
    let session_id: i32 = output
        .context("remote terminal output")?
        .lines()
        .find_map(|line| line.strip_prefix("Process running with session ID "))
        .context("expected an open terminal on the newly attached executor")?
        .parse()?;
    let command = match default_command {
        Some(command) => command,
        None => timeout(DEFAULT_READ_TIMEOUT, terminal_requests.recv())
            .await?
            .context("remote process/start RPC")?,
    };
    assert_eq!(command["method"], "process/start");
    assert_eq!(command["params"]["metadata"]["threadId"], thread_id);
    assert_eq!(command["params"]["metadata"]["toolCallId"], LATER_CALL);
    assert_eq!(command["params"]["cwd"], json!(workspace_uri));
    assert_eq!(
        command["params"]["sandbox"]["permissions"]["type"],
        "managed"
    );
    assert!(
        command["params"]["processId"]
            .as_str()
            .context("remote process ID")?
            .starts_with(&format!("{session_id}-"))
    );
    stop.send(()).expect("executor is still connected");
    timeout(DEFAULT_READ_TIMEOUT, remote).await???;
    Ok(())
}

#[tokio::test]
async fn turn_start_fails_when_required_remote_instruction_refresh_fails() -> Result<()> {
    use codex_app_server_protocol::TurnCompletedNotification;
    use codex_app_server_protocol::TurnStartResponse;
    use codex_app_server_protocol::TurnStatus;

    const REMOTE_ID: &str = "required-remote";

    let server = responses::start_mock_server().await;
    let response_mock = responses::mount_sse_once(
        &server,
        create_final_assistant_message_sse_response("Read the workspace instructions")?,
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    let instruction_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let additional_root = workspace.join("additional-root");
    std::fs::create_dir(&additional_root)?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"{REMOTE_ID}\"\nurl = \"ws://{}\"\n",
            listener.local_addr()?,
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .write(codex_home.path())?;
    let (enable_fault, fault) = oneshot::channel();
    let (metadata_error, metadata_error_seen) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let executor = tokio::spawn(serve_quarantine_executor(
        listener,
        Some((instruction_source.clone(), AGENTS_INSTRUCTIONS)),
        Some((fault, metadata_error)),
        stopped,
    ));

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let cwd = LegacyAppPathString::from_abs_path(&workspace);
    let mut selection = TurnEnvironmentParams {
        environment_id: REMOTE_ID.to_string(),
        cwd: cwd.clone(),
        runtime_workspace_roots: Some(vec![cwd.clone()]),
    };
    let request_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            environments: Some(vec![selection.clone()]),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let response: ThreadStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(
        response.instruction_source_path_uris(),
        vec![instruction_source],
    );
    let thread_id = response.thread.id;
    let first = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            thread_id.clone(),
            "Inspect the required remote workspace.",
        )),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    assert!(
        response_mock
            .single_request()
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );

    // Changing the roots invalidates the instruction cache without changing the AGENTS.md candidate.
    selection.runtime_workspace_roots = Some(vec![
        cwd.clone(),
        LegacyAppPathString::from_path(&additional_root),
    ]);
    enable_fault.send(()).expect("executor fixture is running");
    let request_id = app
        .send_turn_start_request(TurnStartParams {
            environments: Some(vec![
                selection,
                TurnEnvironmentParams {
                    environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                    cwd: cwd.clone(),
                    runtime_workspace_roots: Some(vec![cwd]),
                },
            ]),
            ..text_turn_params(thread_id.clone(), "Use the changed workspace roots.")
        })
        .await?;
    let started: TurnStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(started.turn.status, TurnStatus::InProgress);
    assert_ne!(started.turn.id, first.turn.id);
    timeout(DEFAULT_READ_TIMEOUT, metadata_error_seen).await??;
    let completed: TurnCompletedNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_notification("turn/completed"),
    )
    .await??;
    assert_eq!(completed.thread_id, thread_id);
    assert_eq!(completed.turn.id, started.turn.id);
    assert_eq!(completed.turn.status, TurnStatus::Failed);
    let error = completed.turn.error.context("required remote turn error")?;
    assert!(
        error.message.contains(&format!(
            "failed to load AGENTS.md instructions for environment `{REMOTE_ID}`"
        )) && error
            .message
            .contains("test executor cannot read AGENTS.override.md metadata"),
        "{}",
        error.message,
    );
    assert_eq!(
        responses::received_responses_requests(&server).await.len(),
        1
    );

    let _ = stop.send(());
    timeout(DEFAULT_READ_TIMEOUT, executor).await???;
    Ok(())
}

async fn serve_quarantine_executor(
    listener: TcpListener,
    instruction: Option<(PathUri, &'static str)>,
    metadata_fault: Option<(oneshot::Receiver<()>, oneshot::Sender<()>)>,
    stop: oneshot::Receiver<()>,
) -> Result<usize> {
    serve_quarantine_executor_with_terminal(
        listener,
        instruction,
        metadata_fault,
        /*terminal*/ None,
        stop,
    )
    .await
}

async fn serve_quarantine_executor_with_terminal(
    listener: TcpListener,
    instruction: Option<(PathUri, &'static str)>,
    metadata_fault: Option<(oneshot::Receiver<()>, oneshot::Sender<()>)>,
    terminal: Option<(&'static str, mpsc::UnboundedSender<serde_json::Value>)>,
    mut stop: oneshot::Receiver<()>,
) -> Result<usize> {
    let (mut enable_metadata_fault, mut metadata_error) = metadata_fault.unzip();
    let mut metadata_fault_enabled = false;
    let environment_info = json!({
        "shell": {"name": "bash", "path": "/bin/bash"},
        "capabilities": {"environmentConfigRead": true},
    });
    let mut websocket = accept_exec_server_environment(listener, environment_info.clone()).await?;
    let (instruction_source, contents) = instruction.unzip();
    let instruction_path = serde_json::to_value(&instruction_source)?;
    let mut stalled_metadata_requests = 0;
    loop {
        let request = tokio::select! {
            biased;
            request = read_exec_server_json(&mut websocket) => request?,
            _ = &mut stop => return Ok(stalled_metadata_requests),
        };
        let id = &request["id"];
        let is_instruction_path = request["params"]["path"] == instruction_path;
        let result = match request["method"].as_str() {
            Some("environment/info") => environment_info.clone(),
            Some("fs/getMetadata") if instruction_source.is_none() => {
                stalled_metadata_requests += 1;
                continue;
            }
            Some("fs/getMetadata")
                if is_instruction_path
                    && (metadata_fault_enabled
                        || enable_metadata_fault
                            .as_mut()
                            .is_some_and(|enable| enable.try_recv().is_ok())) =>
            {
                metadata_fault_enabled = true;
                let response = json!({
                    "id": id,
                    "error": {
                        "code": -32000,
                        "message": "test executor cannot read AGENTS.override.md metadata",
                    },
                });
                websocket
                    .send(Message::Text(response.to_string().into()))
                    .await?;
                if let Some(observed) = metadata_error.take() {
                    observed
                        .send(())
                        .expect("test is waiting for the AGENTS.md failure");
                }
                continue;
            }
            Some("fs/getMetadata") => json!({
                "isDirectory": false,
                "isFile": is_instruction_path,
                "isSymlink": false,
                "size": if is_instruction_path { contents.context("instruction contents")?.len() } else { 0 },
                "createdAtMs": 0,
                "modifiedAtMs": 0,
            }),
            Some("fs/readFile") if is_instruction_path => {
                json!({"dataBase64": BASE64_STANDARD.encode(contents.context("instruction contents")?)})
            }
            Some("environmentConfig/read") if instruction_source.is_none() => {
                anyhow::bail!("unexpected MCP discovery on the stalled executor: {request}")
            }
            Some("environmentConfig/read") => json!({
                "codexHomeDir": "file:///codex-home",
                "config": {"layers": [], "cloudInsertionIndex": 0},
                "requirements": {"layers": [], "cloudInsertionIndex": 0},
            }),
            Some("process/start") => {
                let (expected_call, requests) = terminal
                    .as_ref()
                    .with_context(|| format!("unexpected process/start: {request}"))?;
                assert_eq!(request["params"]["metadata"]["toolCallId"], *expected_call);
                requests.send(request.clone())?;
                json!({"processId": request["params"]["processId"], "sandboxType": "none"})
            }
            Some("process/write") if terminal.is_some() => {
                let (_, requests) = terminal.as_ref().context("terminal request recorder")?;
                requests.send(request.clone())?;
                json!({"status": "accepted"})
            }
            Some("process/read") if terminal.is_some() => json!({
                "chunks": [],
                "nextSeq": request["params"]["afterSeq"].as_u64().unwrap_or_default(),
                "exited": false,
                "closed": false,
            }),
            Some("process/terminate") if terminal.is_some() => json!({"running": false}),
            _ => {
                let error = json!({"code": -32601, "message": "not supported by test executor"});
                let response = json!({"id": id, "error": error});
                websocket
                    .send(Message::Text(response.to_string().into()))
                    .await?;
                continue;
            }
        };
        let response = json!({"id": id, "result": result});
        websocket
            .send(Message::Text(response.to_string().into()))
            .await?;
    }
}

#[tokio::test]
async fn ordinary_cold_resume_and_sends_do_not_wait_for_saved_secondaries() -> Result<()> {
    for by_path in [false, true] {
        cold_resume_and_sends_do_not_wait_for_saved_secondaries(by_path)
            .await
            .with_context(|| format!("cold resume with explicit path: {by_path}"))?;
    }
    Ok(())
}

async fn cold_resume_and_sends_do_not_wait_for_saved_secondaries(by_path: bool) -> Result<()> {
    const STALLED: &str = "stalled";
    const MISSING: &str = "retired";
    const FIRST_CALL: &str = "exec-on-stalled-secondary";
    const LATER_CALL: &str = "exec-on-retired-secondary";
    const LOCAL_INSTRUCTIONS: &str = "local instructions for the resumed thread";

    let server = responses::start_mock_server().await;
    let call = |id: &str, environment_id: &str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "echo must-not-run", "environment_id": environment_id, "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let mock = responses::mount_sse_sequence(
        &server,
        vec![
            call(FIRST_CALL, STALLED),
            create_final_assistant_message_sse_response("continued locally on first send")?,
            call(LATER_CALL, MISSING),
            create_final_assistant_message_sse_response("continued locally on later send")?,
            create_final_assistant_message_sse_response("continued in the new local workspace")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), LOCAL_INSTRUCTIONS)?;
    let workspace_uri = PathUri::from_abs_path(&workspace);
    let local_source = workspace_uri.join("AGENTS.md")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = {STALLED:?}\nurl = \"ws://{}\"\n",
            listener.local_addr()?
        ),
    )?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let (stop, stopped) = oneshot::channel();
    let requests = Arc::new(InstructionDiscoveryRequests::default());
    let executor = tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::Stalled,
        Arc::clone(&requests),
        stopped,
    ));
    let selections = [LOCAL_ENVIRONMENT_ID, STALLED, MISSING];
    let thread_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &selections,
        /*implicit_selection*/ false,
        /*previously_unavailable*/ None,
    )?;
    let remote_primary_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[MISSING, LOCAL_ENVIRONMENT_ID],
        /*implicit_selection*/ false,
        /*previously_unavailable*/ None,
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let path = if by_path {
        let request_id = app
            .send_thread_read_request(ThreadReadParams {
                thread_id: thread_id.clone(),
                include_turns: false,
            })
            .await?;
        let saved: ThreadReadResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
        Some(saved.thread.path.context("selected saved rollout path")?)
    } else {
        None
    };
    let resumed: ThreadResumeResponse = timeout(LOCAL_CONVERSATION_TIMEOUT, async {
        let request_id = app
            .send_thread_resume_request(ThreadResumeParams {
                thread_id: thread_id.clone(),
                path: path.clone(),
                exclude_turns: by_path,
                ..Default::default()
            })
            .await?;
        app.read_response(request_id).await
    })
    .await
    .context("ordinary resume should not need secondary metadata")??;
    assert_eq!(requests.metadata_reads.load(Ordering::Relaxed), 0);
    assert_eq!(resumed.thread.id, thread_id);
    if let Some(path) = path {
        assert_eq!(resumed.thread.path.as_ref(), Some(&path));
    }
    assert_eq!(
        resumed.instruction_sources,
        [LegacyAppPathString::from(local_source)]
    );
    let reported = resumed
        .thread
        .environments
        .context("the resume should report the saved selections")?;
    assert_eq!(
        reported
            .iter()
            .map(|selection| selection.environment_id.as_str())
            .collect::<Vec<_>>(),
        selections,
    );
    let echoed = reported
        .into_iter()
        .map(|selection| TurnEnvironmentParams {
            environment_id: selection.environment_id,
            cwd: selection.cwd,
            runtime_workspace_roots: Some(selection.runtime_workspace_roots),
        })
        .collect::<Vec<_>>();
    let rollout = resumed.thread.path.context("resumed thread rollout")?;
    let saved_thread_id = ThreadId::from_string(&thread_id)?;
    let saved = latest_owned_settings(&rollout, saved_thread_id).await?;
    let saved_environments = saved.environments.context("owned saved environments")?;
    assert!(!saved_environments.implicit_selection);
    assert!(saved_environments.environments.iter().all(|selection| {
        !selection.startup_unavailable
            && TurnEnvironmentRequest::from(selection.clone()).config
                == EnvironmentConfigState::FromThread
            && selection.cwd == workspace_uri
            && selection.workspace_roots == [workspace_uri.clone()]
    }));

    let mut previous_turn_id = None;
    for (prompt, environments) in [
        ("Ordinary send without environments", None),
        ("Send with the saved environments", Some(echoed.clone())),
    ] {
        let completed = timeout(
            LOCAL_CONVERSATION_TIMEOUT,
            app.start_turn_and_wait_for_completion(TurnStartParams {
                environments,
                ..text_turn_params(thread_id.clone(), prompt)
            }),
        )
        .await
        .with_context(|| format!("{prompt} should finish with remote metadata still held"))??;
        assert_eq!(completed.turn.status, TurnStatus::Completed);
        assert_ne!(previous_turn_id.as_ref(), Some(&completed.turn.id));
        previous_turn_id = Some(completed.turn.id);
    }
    let model_requests = mock.requests();
    assert_eq!(model_requests.len(), 4);
    assert!(
        model_requests[0]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(LOCAL_INSTRUCTIONS))
    );
    for (request, call_id) in [
        (&model_requests[1], FIRST_CALL),
        (&model_requests[3], LATER_CALL),
    ] {
        let (output, success) = request
            .function_call_output_content_and_success(call_id)
            .with_context(|| format!("missing denial for {call_id}"))?;
        assert_ne!(success, Some(true));
        let worker = if call_id == FIRST_CALL {
            STALLED
        } else {
            MISSING
        };
        assert_worker_refusal(output.as_deref(), worker, VERIFICATION_INCOMPLETE);
    }
    let mut promoted = echoed.clone();
    promoted.swap(0, 2);
    let mut rerooted = echoed.clone();
    rerooted[2].runtime_workspace_roots = Some(Vec::new());
    let mut reordered = echoed.clone();
    reordered.swap(1, 2);
    for (prompt, environments) in [
        ("Promote the retired executor", promoted),
        ("Reroot the retired executor", rerooted),
        ("Reorder the saved secondaries", reordered),
    ] {
        let request_id = app
            .send_turn_start_request(TurnStartParams {
                environments: Some(environments),
                ..text_turn_params(thread_id.clone(), prompt)
            })
            .await?;
        let error = timeout(
            DEFAULT_READ_TIMEOUT,
            app.read_stream_until_error_message(RequestId::Integer(request_id)),
        )
        .await??;
        assert_eq!(error.error.code, -32600, "{prompt}");
        assert_eq!(
            error.error.message,
            format!("unknown turn environment id `{MISSING}`"),
            "{prompt}"
        );
    }
    assert_eq!(mock.requests().len(), 4);
    let saved_after = latest_owned_settings(&rollout, saved_thread_id).await?;
    assert_eq!(saved_after.environments.as_ref(), Some(&saved_environments));

    let new_local_cwd = workspace.join("new-local-workspace");
    std::fs::create_dir(&new_local_cwd)?;
    let mut local_update = echoed;
    local_update[0].cwd = LegacyAppPathString::from_path(&new_local_cwd);
    local_update[0].runtime_workspace_roots =
        Some(vec![LegacyAppPathString::from_path(&new_local_cwd)]);
    let completed = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app.start_turn_and_wait_for_completion(TurnStartParams {
            cwd: Some(new_local_cwd.to_path_buf()),
            environments: Some(local_update),
            ..text_turn_params(thread_id.clone(), "Change only the local workspace")
        }),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    assert_eq!(mock.requests().len(), 5);
    let mut expected = saved_environments;
    expected.legacy_fallback_cwd = new_local_cwd.clone();
    let new_local_cwd = PathUri::from_abs_path(&new_local_cwd);
    expected.environments[0].cwd = new_local_cwd.clone();
    expected.environments[0].workspace_roots = vec![new_local_cwd];
    let saved_after_local_update = latest_owned_settings(&rollout, saved_thread_id).await?;
    assert_eq!(saved_after_local_update.environments, Some(expected));
    assert_saved_resume_requires_environment(&mut app, &remote_primary_id, None, MISSING).await?;

    stop.send(()).expect("stalled executor is still connected");
    timeout(DEFAULT_READ_TIMEOUT, executor).await???;
    Ok(())
}

#[tokio::test]
async fn local_first_explicit_selection_survives_stalled_discovery_resume_and_side_forks()
-> Result<()> {
    let server = responses::start_mock_server().await;
    let local_calls = ["parent-local", "resumed-local", "side-local"];
    let mut replies = Vec::new();
    for call_id in local_calls {
        replies.push(responses::sse(vec![
            responses::ev_response_created(call_id),
            responses::ev_exec_command_call_with_args(
                call_id,
                &json!({"cmd": "echo local-executed", "environment_id": LOCAL_ENVIRONMENT_ID,
                        "login": false}),
            ),
            responses::ev_completed(call_id),
        ]));
        replies.push(create_final_assistant_message_sse_response("done")?);
    }
    replies.push(request_secondary("verify-healthy", "healthy"));
    replies.push(request_secondary("execute-healthy", "healthy"));
    let rejected = ["missing", "stalled", "unreadable"];
    let mut calls = vec![responses::ev_response_created("unavailable-workers")];
    for id in rejected {
        calls.push(responses::ev_exec_command_call_with_args(
            id,
            &json!({"cmd": "echo wrong-worker > unexpected-dispatch", "environment_id": id,
                    "login": false}),
        ));
    }
    calls.push(responses::ev_completed("unavailable-workers"));
    replies.push(responses::sse(calls));
    replies.push(create_final_assistant_message_sse_response("done")?);
    let mock = responses::mount_sse_sequence(&server, replies).await;

    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let source = PathUri::from_abs_path(&workspace).join("AGENTS.md")?;
    let healthy = Arc::new(InstructionDiscoveryRequests::default());
    let stalled = Arc::new(InstructionDiscoveryRequests::default());
    let unreadable = Arc::new(InstructionDiscoveryRequests::default());
    let gate = Arc::new(Semaphore::new(0));
    let mut registrations = String::new();
    let mut executors = Vec::new();
    for (id, requests, executor) in [
        ("stalled", &stalled, InstructionDiscoveryExecutor::Stalled),
        (
            "healthy",
            &healthy,
            InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                source: source.clone(),
                instructions: Arc::new(std::sync::Mutex::new(AGENTS_INSTRUCTIONS.to_string())),
                gate: Some(Arc::clone(&gate)),
            },
        ),
        (
            "unreadable",
            &unreadable,
            InstructionDiscoveryExecutor::Unreadable { source },
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        registrations.push_str(&format!(
            "[[environments]]\nid = {id:?}\nurl = \"ws://{}\"\n\n",
            listener.local_addr()?
        ));
        let (stop, receiver) = oneshot::channel();
        let task = tokio::spawn(serve_instruction_discovery_executor(
            listener,
            executor,
            Arc::clone(requests),
            receiver,
        ));
        executors.push((stop, task));
    }
    std::fs::write(codex_home.path().join("environments.toml"), registrations)?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_root_config("thread_unload_delay_secs = 1")
        .enable_feature(Feature::UnifiedExec)
        .with_provider_config("supports_websockets = false")
        .write(codex_home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let cwd = LegacyAppPathString::from_abs_path(&workspace);
    let selections: Vec<_> = [
        LOCAL_ENVIRONMENT_ID,
        "stalled",
        "healthy",
        "unreadable",
        "missing",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain((0..36).map(|index| format!("offline-{index:02}")))
    .map(|environment_id| TurnEnvironmentParams {
        environment_id,
        cwd: cwd.clone(),
        runtime_workspace_roots: Some(vec![cwd.clone()]),
    })
    .collect();
    let request = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(workspace.to_string_lossy().into_owned()),
            runtime_workspace_roots: Some(vec![cwd.clone()]),
            history_mode: Some(codex_app_server_protocol::ThreadHistoryMode::Paginated),
            environments: Some(selections.clone()),
            ..Default::default()
        })
        .await?;
    let started: ThreadStartResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    let parent = started.thread.id;
    let reported = started.thread.environments.context("selected workers")?;
    let echoed: Vec<_> = reported
        .iter()
        .map(|row| TurnEnvironmentParams {
            environment_id: row.environment_id.clone(),
            cwd: row.cwd.clone(),
            runtime_workspace_roots: Some(row.runtime_workspace_roots.clone()),
        })
        .collect();
    assert_eq!(echoed, selections);
    let completed = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(parent.clone(), "Use local")),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);

    let request = app
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: parent.clone(),
        })
        .await?;
    let _: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    let closed: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
    assert_eq!(closed.thread_id, parent);
    let request = app
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: parent.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let resumed: ThreadResumeResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    assert_eq!(resumed.thread.environments.as_ref(), Some(&reported));
    let request = app
        .send_raw_request(
            "thread/settings/update",
            Some(json!({"threadId": parent, "environments": echoed})),
        )
        .await?;
    let _: serde_json::Value =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    let completed = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app.start_turn_and_wait_for_completion(TurnStartParams {
            environments: Some(echoed.clone()),
            ..text_turn_params(parent.clone(), "Use local after resume")
        }),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);

    // thread/fork inherits the list. A client can omit or echo it on the first turn.
    for environments in [None, Some(echoed)] {
        let request = app
            .send_thread_fork_request(codex_app_server_protocol::ThreadForkParams {
                thread_id: parent.clone(),
                attach_to_source: true,
                exclude_turns: true,
                ..Default::default()
            })
            .await?;
        let fork: ThreadForkResponse =
            timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
        assert_ne!(fork.thread.id, parent);
        assert_eq!(fork.thread.environments.as_ref(), Some(&reported));
        let use_workers = environments.is_some();
        let params = TurnStartParams {
            environments,
            ..text_turn_params(fork.thread.id, "Check selected workers")
        };
        let completed = if use_workers {
            for worker in [&healthy, &unreadable, &stalled] {
                assert_eq!(worker.metadata_reads.load(Ordering::Relaxed), 0);
            }
            let (completed, ()) = tokio::try_join!(
                async {
                    timeout(
                        BOUNDED_RESUME_TIMEOUT,
                        app.start_turn_and_wait_for_completion(params),
                    )
                    .await?
                },
                async {
                    timeout(
                        LOCAL_CONVERSATION_TIMEOUT,
                        healthy.stalled_metadata_seen.notified(),
                    )
                    .await?;
                    assert_eq!(mock.requests().len(), 7);
                    assert_eq!(stalled.metadata_reads.load(Ordering::Relaxed), 0);
                    assert_eq!(unreadable.metadata_reads.load(Ordering::Relaxed), 0);
                    gate.add_permits(1);
                    Ok(())
                },
            )?;
            completed
        } else {
            timeout(
                LOCAL_CONVERSATION_TIMEOUT,
                app.start_turn_and_wait_for_completion(params),
            )
            .await??
        };
        assert_eq!(completed.turn.status, TurnStatus::Completed);
    }

    let requests = mock.requests();
    assert_eq!(requests.len(), 10);
    for (index, call_id) in local_calls.into_iter().enumerate() {
        let (output, success) = requests[index * 2 + 1]
            .function_call_output_content_and_success(call_id)
            .context("local result")?;
        assert_ne!(success, Some(false));
        assert!(output.context("local output")?.contains("local-executed"));
    }
    assert_instruction_deferral(&requests[7], "verify-healthy", "healthy")?;
    assert!(
        requests[7]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );
    let (output, success) = requests[8]
        .function_call_output_content_and_success("execute-healthy")
        .context("healthy result")?;
    assert_ne!(success, Some(false));
    assert!(output.context("healthy output")?.contains("parent_ok"));
    assert_eq!(healthy.process_starts.load(Ordering::Relaxed), 1);
    for id in rejected {
        let (output, success) = requests[9]
            .function_call_output_content_and_success(id)
            .context("worker refusal")?;
        assert_ne!(success, Some(true));
        if id == "unreadable" {
            assert_eq!(
                output.as_deref(),
                Some(
                    "Environment `unreadable` was not admitted; the command was not run: project instruction discovery or read failed due to an I/O error"
                )
            );
        } else {
            assert_worker_refusal(output.as_deref(), id, VERIFICATION_INCOMPLETE);
        }
    }
    assert!(unreadable.instruction_reads.load(Ordering::Relaxed) > 0);
    assert!(stalled.metadata_reads.load(Ordering::Relaxed) > 0);
    assert_eq!(unreadable.process_starts.load(Ordering::Relaxed), 0);
    assert_eq!(stalled.process_starts.load(Ordering::Relaxed), 0);
    assert!(!workspace.join("unexpected-dispatch").exists());
    for (stop, task) in executors {
        let _ = stop.send(());
        timeout(DEFAULT_READ_TIMEOUT, task).await???;
    }
    Ok(())
}

#[tokio::test]
async fn thread_fork_defers_disconnected_secondaries_but_keeps_primary_required() -> Result<()> {
    const EARLY_CALL: &str = "fork-secondary-before-verification";
    let server = create_mock_responses_server_sequence(vec![
        responses::sse(vec![
            responses::ev_response_created("early-fork-exec"),
            responses::ev_exec_command_call_with_args(
                EARLY_CALL,
                &json!({"cmd": "echo must-not-start", "environment_id": "secondary", "login": false}),
            ),
            responses::ev_completed("early-fork-exec"),
        ]),
        create_final_assistant_message_sse_response("continued while unavailable")?,
        create_final_assistant_message_sse_response("retry discovery")?,
        request_secondary("verify-fork", "secondary"),
        create_final_assistant_message_sse_response("continued after verification")?,
    ])
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let recovered = Arc::new(AtomicBool::new(true));
    let requests = Arc::new(InstructionDiscoveryRequests::default());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"secondary\"\nurl = \"ws://{}\"\n",
            listener.local_addr()?
        ),
    )?;
    let (stop, stop_receiver) = oneshot::channel();
    let executor = tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::Recoverable {
            source: remote_source,
            recovered: Arc::clone(&recovered),
        },
        Arc::clone(&requests),
        stop_receiver,
    ));
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let implicit_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "secondary"],
        true,
        None,
    )?;
    let legacy_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "secondary"],
        false,
        None,
    )?;
    let explicit_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "secondary"],
        false,
        None,
    )?;
    let explicit_path = rollout_path(codex_home.path(), "2025-01-05T12-00-00", &explicit_id);
    let explicit_contents = std::fs::read_to_string(&explicit_path)?;
    let mut explicit_settings: serde_json::Value =
        serde_json::from_str(explicit_contents.lines().last().context("saved settings")?)?;
    explicit_settings["payload"]["thread_settings"]["environments"]["implicit_selection"] =
        json!(false);
    writeln!(
        OpenOptions::new().append(true).open(explicit_path)?,
        "{explicit_settings}"
    )?;
    let remote_primary_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &["secondary", LOCAL_ENVIRONMENT_ID],
        true,
        None,
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request = app
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: implicit_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app.read_response(request)).await??;
    wait_for_optional_secondary_verification(&app, "secondary", &[], true).await?;
    recovered.store(false, Ordering::Relaxed);
    let request = app
        .send_raw_request(
            "thread/fork",
            Some(json!({
                "threadId": implicit_id, "excludeTurns": true,
            })),
        )
        .await?;
    let fork: ThreadForkResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    assert_eq!(
        fork.instruction_sources,
        [LegacyAppPathString::from_path(&workspace.join("AGENTS.md"))]
    );
    let request = app
        .send_raw_request(
            "thread/fork",
            Some(json!({"threadId": remote_primary_id, "excludeTurns": true})),
        )
        .await?;
    let error = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.read_stream_until_error_message(RequestId::Integer(request)),
    )
    .await??;
    assert_eq!(error.error.code, -32600);
    assert!(error.error.message.contains("secondary"));
    let first = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id.clone(),
            "Continue while the secondary is unavailable",
        )),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    let responses = responses::received_responses_requests(&server).await;
    assert!(responses.iter().all(|request| {
        request
            .message_input_texts("user")
            .iter()
            .all(|text| !text.contains(AGENTS_INSTRUCTIONS))
    }));
    let (output, success) = responses
        .last()
        .context("execution denial response")?
        .function_call_output_content_and_success(EARLY_CALL)
        .context("execution denial for the unverified secondary")?;
    assert_ne!(success, Some(true));
    assert_worker_refusal(output.as_deref(), "secondary", VERIFICATION_INCOMPLETE);
    recovered.store(true, Ordering::Relaxed);
    let previous_events = app.json_log_events()?;
    let primed = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id.clone(),
            "Retry the secondary after it recovers",
        )),
    )
    .await??;
    assert_eq!(primed.turn.status, TurnStatus::Completed);
    wait_for_optional_secondary_verification(&app, "secondary", &previous_events, true).await?;
    let completed = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id,
            "Continue after verification",
        )),
    )
    .await??;
    assert_eq!(completed.turn.status, TurnStatus::Completed);
    let responses = responses::received_responses_requests(&server).await;
    assert_eq!(responses.len(), 5);
    assert_instruction_deferral(&responses[4], "verify-fork", "secondary")?;
    assert!(
        responses[4]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );
    recovered.store(false, Ordering::Relaxed);
    for thread_id in [legacy_id, explicit_id] {
        let request = app
            .send_raw_request(
                "thread/fork",
                Some(json!({"threadId": thread_id, "excludeTurns": true})),
            )
            .await?;
        let fork: ThreadForkResponse =
            timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
        assert_eq!(
            fork.instruction_sources,
            [LegacyAppPathString::from_path(&workspace.join("AGENTS.md"))]
        );
    }
    assert_eq!(requests.process_starts.load(Ordering::Relaxed), 0);
    let _ = stop.send(());
    timeout(DEFAULT_READ_TIMEOUT, executor).await???;
    Ok(())
}

#[tokio::test]
async fn fork_with_unregistered_implicit_secondary_verifies_first_registration() -> Result<()> {
    use codex_app_server_protocol::EnvironmentAddResponse;

    const EARLY_CALL: &str = "late-secondary-before-verification";
    const LATER_CALL: &str = "late-secondary-after-verification";
    let call = |id: &'static str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "echo synthetic", "environment_id": "late", "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let server = create_mock_responses_server_sequence(vec![
        call(EARLY_CALL),
        create_final_assistant_message_sse_response("continued locally")?,
        call("verify-late"),
        call(LATER_CALL),
        create_final_assistant_message_sse_response("continued after verification")?,
    ])
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let source_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "late"],
        true,
        Some("late"),
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request = app
        .send_raw_request(
            "thread/fork",
            Some(json!({"threadId": source_id, "excludeTurns": true})),
        )
        .await?;
    let fork: ThreadForkResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    assert_eq!(
        fork.instruction_sources,
        [LegacyAppPathString::from_path(&workspace.join("AGENTS.md"))]
    );

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let requests = Arc::new(InstructionDiscoveryRequests::default());
    let gate = Arc::new(Semaphore::new(0));
    let (stop, stop_receiver) = oneshot::channel();
    let executor = tokio::spawn(serve_instruction_discovery_executor(
        listener,
        InstructionDiscoveryExecutor::HeldMetadata {
            source: remote_source,
            gate: Arc::clone(&gate),
            process_call_id: LATER_CALL,
        },
        Arc::clone(&requests),
        stop_receiver,
    ));
    let request = app
        .send_raw_request(
            "environment/add",
            Some(json!({"environmentId": "late", "execServerUrl": format!("ws://{address}")})),
        )
        .await?;
    let _: EnvironmentAddResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    let previous_events = app.json_log_events()?;
    let first = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id.clone(),
            "Continue while the secondary is being verified",
        )),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    assert_eq!(requests.process_starts.load(Ordering::Relaxed), 0);
    assert!(
        responses::received_responses_requests(&server)
            .await
            .iter()
            .all(|request| request
                .message_input_texts("user")
                .iter()
                .all(|text| !text.contains(AGENTS_INSTRUCTIONS)))
    );

    let early_requests = responses::received_responses_requests(&server).await;
    let (output, success) = early_requests
        .last()
        .context("early execution response")?
        .function_call_output_content_and_success(EARLY_CALL)
        .context("denial while AGENTS.md verification is pending")?;
    assert_ne!(success, Some(true));
    assert_worker_refusal(output.as_deref(), "late", VERIFICATION_INCOMPLETE);
    gate.add_permits(1);
    wait_for_optional_secondary_verification(&app, "late", &previous_events, true).await?;
    let resumed = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id,
            "Continue after verifying the registered secondary",
        )),
    )
    .await??;
    assert_eq!(resumed.turn.status, TurnStatus::Completed);
    assert!(requests.instruction_reads.load(Ordering::Relaxed) > 0);
    assert_eq!(requests.process_starts.load(Ordering::Relaxed), 1);
    let responses = responses::received_responses_requests(&server).await;
    assert_eq!(responses.len(), 5);
    assert_instruction_deferral(&responses[3], "verify-late", "late")?;
    assert!(
        responses[3]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );
    let (output, success) = responses[4]
        .function_call_output_content_and_success(LATER_CALL)
        .context("retried command after verification")?;
    assert_ne!(success, Some(false));
    let output = output.context("command output")?;
    assert!(output.contains("Process exited with code 0"), "{output}");
    let _ = stop.send(());
    timeout(DEFAULT_READ_TIMEOUT, executor).await???;
    Ok(())
}

#[tokio::test]
async fn fork_never_adopts_replaced_first_registration() -> Result<()> {
    for scenario in [
        FirstRegistrationRace::ReplaceBeforeTurn,
        FirstRegistrationRace::ReplaceDuringVerification,
    ] {
        exercise_first_registration_race(scenario).await?;
    }
    Ok(())
}

#[tokio::test]
async fn fork_cancels_first_registration_verification_on_unload() -> Result<()> {
    exercise_first_registration_race(FirstRegistrationRace::CancelDuringVerification).await
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FirstRegistrationRace {
    ReplaceBeforeTurn,
    ReplaceDuringVerification,
    CancelDuringVerification,
}

async fn exercise_first_registration_race(scenario: FirstRegistrationRace) -> Result<()> {
    use codex_app_server_protocol::EnvironmentAddResponse;

    const EARLY_CALL: &str = "first-registration-before-verification";
    const LATER_CALL: &str = "replacement-registration-exec";
    let call = |id: &'static str| {
        responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "echo synthetic", "environment_id": "late", "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let mut responses = vec![
        call(EARLY_CALL),
        create_final_assistant_message_sse_response("continued locally")?,
    ];
    if scenario != FirstRegistrationRace::CancelDuringVerification {
        responses.push(call(LATER_CALL));
        responses.push(create_final_assistant_message_sse_response(
            "rejected replacement",
        )?);
    }
    let server = create_mock_responses_server_sequence(responses).await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let remote_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_provider_config("supports_websockets = false")
        .with_root_config("thread_unload_delay_secs = 1")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let source_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "late"],
        true,
        None,
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request = app
        .send_raw_request(
            "thread/fork",
            Some(json!({"threadId": source_id, "excludeTurns": true})),
        )
        .await?;
    let fork: ThreadForkResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;

    let first_listener = TcpListener::bind("127.0.0.1:0").await?;
    let first_address = first_listener.local_addr()?;
    let first_requests = Arc::new(InstructionDiscoveryRequests::default());
    let gate = Arc::new(Semaphore::new(0));
    let (_stop_first, first_stop) = oneshot::channel();
    let first_executor = tokio::spawn(serve_instruction_discovery_executor(
        first_listener,
        InstructionDiscoveryExecutor::HeldMetadata {
            source: remote_source.clone(),
            gate: Arc::clone(&gate),
            process_call_id: EARLY_CALL,
        },
        Arc::clone(&first_requests),
        first_stop,
    ));
    let request = app
        .send_raw_request(
            "environment/add",
            Some(
                json!({"environmentId": "late", "execServerUrl": format!("ws://{first_address}")}),
            ),
        )
        .await?;
    let _: EnvironmentAddResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;

    let replacement_listener = TcpListener::bind("127.0.0.1:0").await?;
    let replacement_address = replacement_listener.local_addr()?;
    let replacement_requests = Arc::new(InstructionDiscoveryRequests::default());
    let (_stop_replacement, replacement_stop) = oneshot::channel();
    let replacement_executor = tokio::spawn(serve_instruction_discovery_executor(
        replacement_listener,
        InstructionDiscoveryExecutor::ReadyWithProcess {
            source: remote_source,
            process_call_id: LATER_CALL,
        },
        Arc::clone(&replacement_requests),
        replacement_stop,
    ));
    if scenario == FirstRegistrationRace::ReplaceBeforeTurn {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": "late", "execServerUrl": format!("ws://{replacement_address}")})),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    }
    let first = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id.clone(),
            "Continue locally",
        )),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    if scenario != FirstRegistrationRace::ReplaceBeforeTurn {
        timeout(
            DEFAULT_READ_TIMEOUT,
            first_requests.stalled_metadata_seen.notified(),
        )
        .await?;
    }
    if scenario == FirstRegistrationRace::CancelDuringVerification {
        let request = app
            .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
                thread_id: fork.thread.id.clone(),
            })
            .await?;
        let unsubscribe: ThreadUnsubscribeResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        assert_eq!(unsubscribe.status, ThreadUnsubscribeStatus::Unsubscribed);
        let closed: ThreadClosedNotification =
            timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
        assert_eq!(closed.thread_id, fork.thread.id);
        gate.add_permits(1);
        timeout(
            DEFAULT_READ_TIMEOUT,
            first_requests.metadata_released.notified(),
        )
        .await?;
        assert_eq!(first_requests.process_starts.load(Ordering::Relaxed), 0);
        assert_eq!(
            replacement_requests.process_starts.load(Ordering::Relaxed),
            0
        );
        first_executor.abort();
        replacement_executor.abort();
        let _ = first_executor.await;
        let _ = replacement_executor.await;
        return Ok(());
    }
    if scenario == FirstRegistrationRace::ReplaceDuringVerification {
        let request = app
            .send_raw_request(
                "environment/add",
                Some(json!({"environmentId": "late", "execServerUrl": format!("ws://{replacement_address}")})),
            )
            .await?;
        let _: EnvironmentAddResponse =
            timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
        gate.add_permits(1);
        timeout(
            DEFAULT_READ_TIMEOUT,
            first_requests.metadata_released.notified(),
        )
        .await?;
    }
    let second = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app.start_turn_and_wait_for_completion(text_turn_params(
            fork.thread.id,
            "Do not adopt the replacement",
        )),
    )
    .await??;
    assert_eq!(second.turn.status, TurnStatus::Completed);
    let sent = responses::received_responses_requests(&server).await;
    for (index, call_id) in [(1, EARLY_CALL), (3, LATER_CALL)] {
        let (output, success) = sent[index]
            .function_call_output_content_and_success(call_id)
            .context("execution denial")?;
        assert_ne!(success, Some(true));
        let reasons = if call_id == EARLY_CALL
            && scenario == FirstRegistrationRace::ReplaceDuringVerification
        {
            VERIFICATION_INCOMPLETE
        } else {
            REPLACEMENT_REFUSALS
        };
        assert_worker_refusal(output.as_deref(), "late", reasons);
    }
    assert_eq!(first_requests.process_starts.load(Ordering::Relaxed), 0);
    assert_eq!(
        replacement_requests.process_starts.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        replacement_requests
            .instruction_reads
            .load(Ordering::Relaxed),
        0
    );
    first_executor.abort();
    replacement_executor.abort();
    let _ = first_executor.await;
    let _ = replacement_executor.await;
    Ok(())
}

#[tokio::test]
async fn optional_verifier_refresh_is_distinct_from_required_resume_discovery() -> Result<()> {
    let server = responses::start_mock_server().await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let healthy_source = PathUri::from_abs_path(&workspace).join("AGENTS.override.md")?;
    let healthy_requests = Arc::new(InstructionDiscoveryRequests::default());
    let mut registrations = String::new();
    let mut executors = Vec::new();
    for (id, executor) in [
        (
            "healthy",
            InstructionDiscoveryExecutor::Ready {
                source: healthy_source,
                read_once: false,
            },
        ),
        ("stalled", InstructionDiscoveryExecutor::Stalled),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        registrations.push_str(&format!(
            "[[environments]]\nid = {id:?}\nurl = \"ws://{}\"\n\n",
            listener.local_addr()?
        ));
        let (stop, receiver) = oneshot::channel();
        let requests = if id == "healthy" {
            Arc::clone(&healthy_requests)
        } else {
            Arc::new(InstructionDiscoveryRequests::default())
        };
        let task = tokio::spawn(serve_instruction_discovery_executor(
            listener, executor, requests, receiver,
        ));
        executors.push((stop, task));
    }
    std::fs::write(codex_home.path().join("environments.toml"), registrations)?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_root_config("thread_unload_delay_secs = 1")
        .with_provider_config("supports_websockets = false")
        .write(codex_home.path())?;
    let implicit_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "healthy"],
        true,
        None,
    )?;
    let required_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "healthy", "stalled"],
        false,
        None,
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request = app
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: implicit_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse =
        timeout(LOCAL_CONVERSATION_TIMEOUT, app.read_response(request)).await??;
    wait_for_optional_secondary_verification(&app, "healthy", &[], true).await?;
    assert_eq!(
        healthy_requests.instruction_reads.load(Ordering::Relaxed),
        1
    );
    timeout(Duration::from_secs(12), async {
        while healthy_requests.instruction_reads.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("optional verifier did not refresh before the required resume")?;

    let request = app
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: implicit_id.clone(),
        })
        .await?;
    let unsubscribe: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request)).await??;
    assert_eq!(unsubscribe.status, ThreadUnsubscribeStatus::Unsubscribed);
    let closed: ThreadClosedNotification =
        timeout(DEFAULT_READ_TIMEOUT, app.read_notification("thread/closed")).await??;
    assert_eq!(closed.thread_id, implicit_id);
    let reads_after_unload = healthy_requests.instruction_reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        healthy_requests.instruction_reads.load(Ordering::Relaxed),
        reads_after_unload
    );
    healthy_requests
        .instruction_reads
        .store(0, Ordering::Relaxed);
    assert_saved_resume_requires_environment(&mut app, &required_id, Some(&[]), "stalled").await?;
    assert_eq!(
        healthy_requests.instruction_reads.load(Ordering::Relaxed),
        1
    );
    for (stop, task) in executors {
        let _ = stop.send(());
        task.await??;
    }
    Ok(())
}

#[tokio::test]
async fn thread_resume_bounds_saved_implicit_environment_discovery_and_keeps_required_environments()
-> Result<()> {
    let server = create_mock_responses_server_sequence(vec![
        create_final_assistant_message_sse_response("repaired")?,
        responses::sse(vec![
            responses::ev_response_created("resp-2"),
            responses::ev_assistant_message("msg-2", "continued"),
            responses::ev_completed("resp-2"),
        ]),
        request_secondary("verify-resumed", "stalled"),
        create_final_assistant_message_sse_response("continued on the recovered executor")?,
    ])
    .await;
    let codex_home = TempDir::new()?;
    let workspace_dir = TempDir::new()?;
    let workspace = workspace_dir.path().to_path_buf().abs().canonicalize()?;
    std::fs::write(workspace.join("AGENTS.md"), "local workspace instructions")?;
    let workspace_uri = PathUri::from_abs_path(&workspace);
    let local_source = workspace_uri.join("AGENTS.md")?;
    let healthy_source = workspace_uri.join("AGENTS.override.md")?;
    let recovered_source = workspace_uri.join("RECOVERED.md")?;
    let recovered = Arc::new(AtomicBool::new(false));
    let mut registrations = String::new();
    let mut executors = Vec::new();
    let healthy_requests = Arc::new(InstructionDiscoveryRequests::default());
    for (id, executor) in [
        (
            "healthy",
            InstructionDiscoveryExecutor::Ready {
                source: healthy_source.clone(),
                read_once: true,
            },
        ),
        (
            "stalled",
            InstructionDiscoveryExecutor::Recoverable {
                source: recovered_source.clone(),
                recovered: Arc::clone(&recovered),
            },
        ),
        ("stalled-2", InstructionDiscoveryExecutor::Stalled),
        ("stalled-3", InstructionDiscoveryExecutor::Stalled),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        registrations.push_str(&format!(
            "[[environments]]\nid = {id:?}\nurl = \"ws://{}\"\n\n",
            listener.local_addr()?
        ));
        let (stop, stop_receiver) = oneshot::channel();
        let requests = if id == "healthy" {
            Arc::clone(&healthy_requests)
        } else {
            Arc::new(InstructionDiscoveryRequests::default())
        };
        let task = tokio::spawn(serve_instruction_discovery_executor(
            listener,
            executor,
            Arc::clone(&requests),
            stop_receiver,
        ));
        executors.push((id, requests, stop, task));
    }
    let executor_request_counts = |include_healthy: bool| {
        executors
            .iter()
            .filter(|(id, ..)| include_healthy || *id != "healthy")
            .map(|(id, requests, ..)| (*id, requests.total.load(Ordering::Relaxed)))
            .collect::<Vec<_>>()
    };
    std::fs::write(codex_home.path().join("environments.toml"), registrations)?;
    MockResponsesConfig::new(&server.uri())
        .with_model("gpt-5.4")
        .with_sandbox_mode("danger-full-access")
        .with_root_config(
            "project_doc_fallback_filenames = [\"RECOVERED.md\"]\nthread_unload_delay_secs = 1",
        )
        .enable_feature(Feature::UnifiedExec)
        .with_provider_config("supports_websockets = false")
        .with_extra_config(&format!(
            "[mcp_servers.stalled_process]\ncommand = \"must-not-start\"\n\
             cwd = {}\nenvironment_id = \"stalled-2\"\nrequired = true\n",
            json!(workspace.to_string_lossy()),
        ))
        .write(codex_home.path())?;

    let registered_selection = [
        LOCAL_ENVIRONMENT_ID,
        "healthy",
        "stalled",
        "stalled-2",
        "stalled-3",
    ];
    let mut legacy_selection = registered_selection.to_vec();
    legacy_selection.push("retired");
    let implicit_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &registered_selection,
        /*implicit_selection*/ true,
        /*previously_unavailable*/ None,
    )?;
    let required_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &legacy_selection,
        /*implicit_selection*/ false,
        /*previously_unavailable*/ None,
    )?;
    let retry_id = seed_resume_with_saved_environments(
        codex_home.path(),
        &workspace,
        &[LOCAL_ENVIRONMENT_ID, "stalled"],
        /*implicit_selection*/ true,
        /*previously_unavailable*/ Some("stalled"),
    )?;

    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_auto_env()
        .with_json_logging(OPTIONAL_VERIFICATION_LOG_FILTER)
        .build_initialized()
        .await?;
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: implicit_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let response: ThreadResumeResponse = timeout(
        LOCAL_CONVERSATION_TIMEOUT,
        app_server.read_response(request_id),
    )
    .await??;
    assert_eq!(response.thread.id, implicit_id);
    assert!(response.thread.turns.is_empty());
    let expected_instruction_sources: Vec<LegacyAppPathString> =
        vec![local_source.clone().into(), healthy_source.into()];
    assert_eq!(
        response.instruction_sources,
        [LegacyAppPathString::from(local_source.clone())]
    );
    wait_for_optional_secondary_verification(&app_server, "healthy", &[], /*verified*/ true)
        .await?;
    assert_eq!(
        healthy_requests
            .instruction_reads
            .swap(0, Ordering::Relaxed),
        1
    );
    for (id, requests, _, _) in &executors {
        if *id != "healthy" {
            timeout(
                DEFAULT_READ_TIMEOUT,
                requests.stalled_metadata_seen.notified(),
            )
            .await
            .with_context(|| format!("{id} never received an instruction metadata request"))?;
        }
    }

    // The implicit thread's verifier refreshes independently of the required resume. Stop it
    // before counting the required resume's healthy instruction reads.
    let request_id = app_server
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: implicit_id.clone(),
        })
        .await?;
    let unsubscribe: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(unsubscribe.status, ThreadUnsubscribeStatus::Unsubscribed);
    let closed: ThreadClosedNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_notification("thread/closed"),
    )
    .await??;
    assert_eq!(closed.thread_id, implicit_id);
    healthy_requests
        .instruction_reads
        .store(0, Ordering::Relaxed);

    assert_saved_resume_requires_environment(
        &mut app_server,
        &required_id,
        /*optional_ids*/ Some(&[]),
        "stalled",
    )
    .await?;
    assert_eq!(
        healthy_requests
            .instruction_reads
            .swap(0, Ordering::Relaxed),
        1
    );

    let before_read = executor_request_counts(/*include_healthy*/ true);
    let request_id = app_server
        .send_thread_read_request(ThreadReadParams {
            thread_id: required_id.clone(),
            include_turns: true,
        })
        .await?;
    let cold_read: ThreadReadResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(cold_read.thread.id, required_id);
    assert!(cold_read.thread.environments.is_none());
    let original_user_item = saved_user_item(&cold_read.thread)?.clone();
    let request_id = app_server
        .send_thread_loaded_list_request(ThreadLoadedListParams::default())
        .await?;
    let loaded: ThreadLoadedListResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert!(!loaded.data.contains(&required_id));
    let request_id = app_server
        .send_turn_start_request(text_turn_params(required_id.clone(), "Not loaded yet"))
        .await?;
    let not_loaded = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(request_id)),
    )
    .await??;
    assert_eq!(not_loaded.error.code, -32600);
    assert_eq!(
        not_loaded.error.message,
        format!("thread not found: {required_id}"),
    );
    assert_eq!(executor_request_counts(true), before_read);

    assert_saved_resume_requires_environment(
        &mut app_server,
        &required_id,
        Some(&["stalled"]),
        "stalled-2",
    )
    .await?;
    assert_eq!(
        healthy_requests
            .instruction_reads
            .swap(0, Ordering::Relaxed),
        1
    );
    assert_saved_resume_requires_environment(
        &mut app_server,
        &required_id,
        Some(&["stalled", "stalled-2", "stalled-3"]),
        "retired",
    )
    .await?;
    assert_eq!(
        healthy_requests
            .instruction_reads
            .swap(0, Ordering::Relaxed),
        1
    );

    let request_id = app_server
        .send_raw_request(
            "thread/resume",
            Some(json!({
                "threadId": required_id,
                "optionalEnvironmentIds": ["stalled", "stalled-2", "stalled-3", "retired"],
            })),
        )
        .await?;
    let recovered_resume: ThreadResumeResponse =
        timeout(BOUNDED_RESUME_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(recovered_resume.thread.id, required_id);
    assert_eq!(
        recovered_resume.instruction_sources,
        expected_instruction_sources
    );
    assert_eq!(
        saved_user_item(&recovered_resume.thread)?,
        &original_user_item
    );
    assert_eq!(
        healthy_requests.instruction_reads.load(Ordering::Relaxed),
        1
    );

    // An ordinary Desktop attach reuses the loaded thread without a second discovery.
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: required_id.clone(),
            ..Default::default()
        })
        .await?;
    let warm_resume: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(warm_resume.thread.id, required_id);
    assert_eq!(
        warm_resume.instruction_sources,
        expected_instruction_sources
    );
    assert_eq!(warm_resume.thread.turns, recovered_resume.thread.turns);
    assert_eq!(
        healthy_requests
            .instruction_reads
            .swap(0, Ordering::Relaxed),
        1
    );

    let rollout = recovered_resume
        .thread
        .path
        .context("the recovered thread should retain its rollout")?;
    let saved_thread_id = ThreadId::from_string(&required_id)?;
    let saved_settings = latest_owned_settings(&rollout, saved_thread_id).await?;
    let saved_environments = saved_settings
        .environments
        .as_ref()
        .context("the owned settings checkpoint lost its saved environments")?;
    assert!(!saved_environments.implicit_selection);
    assert_eq!(
        saved_environments
            .environments
            .iter()
            .map(|selection| selection.environment_id.as_str())
            .collect::<Vec<_>>(),
        legacy_selection,
    );
    assert!(saved_environments.environments.iter().all(|selection| {
        !selection.startup_unavailable
            && TurnEnvironmentRequest::from(selection.clone()).config
                == EnvironmentConfigState::FromThread
    }));

    // A user-approved turn replaces only the saved selection, not its retained locations.
    let retained = &saved_environments.environments[..2];
    let excluded_before_repair = executor_request_counts(/*include_healthy*/ false);
    healthy_requests
        .allow_repeated_instruction_reads
        .store(true, Ordering::Relaxed);
    let mut repair = text_turn_params(required_id.clone(), "Continue on the reviewed environments");
    repair.environments = Some(
        retained
            .iter()
            .map(|selection| TurnEnvironmentParams {
                environment_id: selection.environment_id.clone(),
                cwd: selection.cwd.clone().into(),
                runtime_workspace_roots: Some(
                    selection
                        .workspace_roots
                        .iter()
                        .cloned()
                        .map(Into::into)
                        .collect(),
                ),
            })
            .collect(),
    );
    let repaired = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(repair),
    )
    .await??;
    assert_eq!(repaired.turn.status, TurnStatus::Completed);

    let request_id = app_server
        .send_thread_unsubscribe_request(ThreadUnsubscribeParams {
            thread_id: required_id.clone(),
        })
        .await?;
    let unsubscribe: ThreadUnsubscribeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(unsubscribe.status, ThreadUnsubscribeStatus::Unsubscribed);
    let closed: ThreadClosedNotification = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.read_notification("thread/closed"),
    )
    .await??;
    assert_eq!(closed.thread_id, required_id);

    let repaired_settings = latest_owned_settings(&rollout, saved_thread_id).await?;
    let repaired_environments = repaired_settings
        .environments
        .as_ref()
        .context("the repair did not persist its environment selection")?;
    assert!(!repaired_environments.implicit_selection);
    assert_eq!(repaired_environments.environments.as_slice(), retained);
    assert_eq!(
        repaired_environments.legacy_fallback_cwd,
        saved_environments.legacy_fallback_cwd,
    );
    assert_eq!(
        repaired_settings.permission_profile,
        saved_settings.permission_profile,
    );
    healthy_requests
        .allow_repeated_instruction_reads
        .store(false, Ordering::Relaxed);
    healthy_requests
        .instruction_reads
        .store(0, Ordering::Relaxed);
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: required_id.clone(),
            ..Default::default()
        })
        .await?;
    let reopened: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(reopened.thread.id, required_id);
    assert_eq!(
        reopened.instruction_sources,
        [LegacyAppPathString::from(local_source.clone())]
    );
    assert_eq!(saved_user_item(&reopened.thread)?, &original_user_item);
    let continued = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(required_id, "Keep going")),
    )
    .await??;
    assert_eq!(continued.turn.status, TurnStatus::Completed);
    // Neither reopening the explicit selection nor continuing locally targets the worker.
    assert_eq!(
        healthy_requests.instruction_reads.load(Ordering::Relaxed),
        0
    );
    assert_eq!(executor_request_counts(false), excluded_before_repair);

    // Only the fake's filesystem changes; the server, registration, and websocket stay in place.
    recovered.store(true, Ordering::Relaxed);
    let previous_events = app_server.json_log_events()?;
    let request_id = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: retry_id.clone(),
            exclude_turns: true,
            ..Default::default()
        })
        .await?;
    let response: ThreadResumeResponse =
        timeout(DEFAULT_READ_TIMEOUT, app_server.read_response(request_id)).await??;
    assert_eq!(response.thread.id, retry_id);
    assert_eq!(
        response.instruction_sources,
        [LegacyAppPathString::from(local_source)],
    );
    wait_for_optional_secondary_verification(
        &app_server,
        "stalled",
        &previous_events,
        /*verified*/ true,
    )
    .await?;
    let recovered_turn = timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(
            retry_id,
            "Continue after recovery",
        )),
    )
    .await??;
    assert_eq!(recovered_turn.turn.status, TurnStatus::Completed);
    let requests = responses::received_responses_requests(&server).await;
    assert_eq!(requests.len(), 4);
    assert_instruction_deferral(&requests[3], "verify-resumed", "stalled")?;
    assert!(
        requests[3]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(AGENTS_INSTRUCTIONS))
    );

    for (_, _, stop, task) in executors {
        let _ = stop.send(());
        timeout(DEFAULT_READ_TIMEOUT, task).await???;
    }
    Ok(())
}

fn saved_user_item(thread: &Thread) -> Result<&ThreadItem> {
    thread
        .turns
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| {
            matches!(
                &item.payload,
                ThreadItemPayload::UserMessage { content, .. }
                    if matches!(content.as_slice(), [V2UserInput::Text { text, .. }]
                        if text == SAVED_USER_MESSAGE)
            )
        })
        .context("saved user message is missing from thread history")
}

async fn latest_owned_settings(path: &Path, thread_id: ThreadId) -> Result<ThreadSettingsSnapshot> {
    let (items, _, _) = RolloutRecorder::load_rollout_items(path).await?;
    items
        .into_iter()
        .rev()
        .find_map(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(event),
                ..
            } if event.thread_id == Some(thread_id) => Some(event.thread_settings),
            _ => None,
        })
        .context("missing owned settings checkpoint")
}

async fn assert_saved_resume_requires_environment(
    app_server: &mut TestAppServer,
    thread_id: &str,
    optional_ids: Option<&[&str]>,
    required_id: &str,
) -> Result<()> {
    let mut params = json!({"threadId": thread_id});
    if let Some(optional_ids) = optional_ids {
        params["optionalEnvironmentIds"] = json!(optional_ids);
    }
    let request_id = app_server
        .send_raw_request("thread/resume", Some(params))
        .await?;
    let error = timeout(
        BOUNDED_RESUME_TIMEOUT,
        app_server.read_stream_until_error_message(RequestId::Integer(request_id)),
    )
    .await??;
    assert_eq!(error.error.code, -32600);
    assert!(
        error
            .error
            .message
            .contains(&format!("Environment `{required_id}`"))
            && error.error.message.contains("AGENTS.md discovery"),
        "{error:?}",
    );
    Ok(())
}

fn seed_resume_with_saved_environments(
    codex_home: &Path,
    workspace: &AbsolutePathBuf,
    environment_ids: &[&str],
    implicit_selection: bool,
    previously_unavailable: Option<&str>,
) -> Result<String> {
    const FILENAME_TIMESTAMP: &str = "2025-01-05T12-00-00";
    const TIMESTAMP: &str = "2025-01-05T12:00:00Z";
    let thread_id = create_fake_rollout(
        codex_home,
        FILENAME_TIMESTAMP,
        TIMESTAMP,
        SAVED_USER_MESSAGE,
        Some("mock_provider"),
        /*git_info*/ None,
    )?;
    let workspace_uri = PathUri::from_abs_path(workspace);
    let selections: Vec<_> = environment_ids
        .iter()
        .map(|id| {
            let mut selection = json!({
                "environment_id": id,
                "cwd": workspace_uri,
                "workspace_roots": [workspace_uri],
            });
            if Some(*id) == previously_unavailable {
                selection["config_source"] = json!("owner");
                selection["startup_unavailable"] = json!(true);
            }
            selection
        })
        .collect();
    let mut environments = json!({
        "legacy_fallback_cwd": workspace,
        "environments": selections,
    });
    // Write the persisted representation so the legacy fixture really omits provenance.
    if implicit_selection {
        environments["implicit_selection"] = json!(true);
    }
    let event = json!({
        "timestamp": TIMESTAMP,
        "type": "event_msg",
        "payload": {
            "type": "thread_settings_applied",
            "thread_id": thread_id,
            "thread_settings": {
                "model": "gpt-5.4",
                "model_provider_id": "mock_provider",
                "cwd": workspace,
                "runtime_workspace_roots": [workspace],
                "approval_policy": "never",
                "approvals_reviewer": "user",
                "permission_profile": PermissionProfile::Disabled,
                "collaboration_mode": {"mode": "default", "settings": {"model": "gpt-5.4"}},
                "environments": environments,
            },
        },
    });
    let _: ThreadSettingsAppliedEvent = serde_json::from_value(event["payload"].clone())?;
    let path = rollout_path(codex_home, FILENAME_TIMESTAMP, &thread_id);
    writeln!(OpenOptions::new().append(true).open(path)?, "{event}")?;
    Ok(thread_id)
}

/// Controls how a connected executor answers instruction discovery RPCs.
enum InstructionDiscoveryExecutor {
    Ready {
        source: PathUri,
        read_once: bool,
    },
    ReadyWithProcess {
        source: PathUri,
        process_call_id: &'static str,
    },
    ReadyWithAnyProcess {
        source: PathUri,
        instructions: Arc<std::sync::Mutex<String>>,
        gate: Option<Arc<Semaphore>>,
    },
    HeldMetadata {
        source: PathUri,
        gate: Arc<Semaphore>,
        process_call_id: &'static str,
    },
    Stalled,
    Unreadable {
        source: PathUri,
    },
    Recoverable {
        source: PathUri,
        recovered: Arc<AtomicBool>,
    },
}

/// Counts discovery RPCs before the server proceeds to the next request.
#[derive(Default)]
struct InstructionDiscoveryRequests {
    unsupported_config_read: AtomicBool,
    nonempty_config: AtomicBool,
    // 1 supplies disabled stdio, 2 enabled stdio, 3 failing HTTP, and 4 working HTTP.
    optional_config: AtomicUsize,
    hold_second_config_read: AtomicBool,
    gated_config_reads: AtomicUsize,
    config_read_held: Notify,
    release_config_read: Notify,
    config_reads: AtomicUsize,
    hold_unrelated_config: AtomicBool,
    held_read_baseline: AtomicUsize,
    connections: AtomicUsize,
    total: AtomicUsize,
    metadata_reads: AtomicUsize,
    stalled_metadata_seen: Notify,
    metadata_released: Notify,
    instruction_reads: AtomicUsize,
    instruction_contents: std::sync::Mutex<Vec<String>>,
    process_starts: AtomicUsize,
    process_commands: std::sync::Mutex<Vec<String>>,
    process_requests: std::sync::Mutex<Vec<serde_json::Value>>,
    allow_repeated_instruction_reads: AtomicBool,
    // 0 disables the fixture server, 1 fails startup, and 2 holds tools/list until released.
    mcp_mode: AtomicUsize,
    mcp_starts: AtomicUsize,
    mcp_initializations: AtomicUsize,
    mcp_tool_lists: AtomicUsize,
    mcp_tool_calls: AtomicUsize,
    mcp_requires_approval: AtomicBool,
    http_not_found: AtomicUsize,
    mcp_tool_list_seen: Notify,
    mcp_release: Notify,
    mcp_response_sent: AtomicBool,
    mcp_child_before_ready: AtomicBool,
}

async fn serve_instruction_discovery_executor(
    listener: TcpListener,
    executor: InstructionDiscoveryExecutor,
    requests: Arc<InstructionDiscoveryRequests>,
    mut stop: oneshot::Receiver<()>,
) -> Result<()> {
    let environment_info = json!({
        "shell": {"name": "bash", "path": "/bin/bash"},
        "capabilities": {"environmentConfigRead": !requests.unsupported_config_read.load(Ordering::Relaxed)},
    });
    // A denied worker may remain unconnected for the entire test.
    let mut websocket = tokio::select! {
        connection = accept_exec_server_environment(listener, environment_info.clone()) => connection?,
        _ = &mut stop => return Ok(()),
    };
    requests.connections.fetch_add(1, Ordering::Relaxed);
    let instruction_path = match &executor {
        InstructionDiscoveryExecutor::Ready { source, .. }
        | InstructionDiscoveryExecutor::ReadyWithProcess { source, .. }
        | InstructionDiscoveryExecutor::ReadyWithAnyProcess { source, .. }
        | InstructionDiscoveryExecutor::HeldMetadata { source, .. }
        | InstructionDiscoveryExecutor::Unreadable { source }
        | InstructionDiscoveryExecutor::Recoverable { source, .. } => serde_json::to_value(source)?,
        InstructionDiscoveryExecutor::Stalled => serde_json::Value::Null,
    };
    let mut metadata_was_held = false;
    let mut process_outputs = std::collections::HashMap::<String, String>::new();
    let mut mcp_processes = std::collections::HashMap::<String, (u64, Vec<u8>)>::new();
    let mut pending_mcp_output = None::<(String, u64, String)>;
    loop {
        let request = tokio::select! {
            biased;
            request = read_exec_server_json(&mut websocket) => request?,
            _ = requests.mcp_release.notified(), if pending_mcp_output.is_some() => {
                let (process_id, seq, response) = pending_mcp_output.take().expect("pending MCP output");
                websocket.send(Message::Text(json!({"method": "process/output", "params": {
                    "processId": process_id, "seq": seq, "stream": "stdout", "chunk": BASE64_STANDARD.encode(response),
                }}).to_string().into())).await?;
                requests.mcp_response_sent.store(true, Ordering::Release);
                continue;
            }
            _ = &mut stop => return Ok(()),
        };
        requests.total.fetch_add(1, Ordering::Relaxed);
        if request["method"] == "fs/getMetadata" {
            requests.metadata_reads.fetch_add(1, Ordering::Relaxed);
        }
        let id = &request["id"];
        if request["method"] == "environmentConfig/read" {
            requests.config_reads.fetch_add(1, Ordering::Relaxed);
            if requests.hold_unrelated_config.load(Ordering::Acquire) {
                requests.release_config_read.notified().await;
            }
        }
        if request["method"] == "environmentConfig/read"
            && requests.hold_second_config_read.load(Ordering::Relaxed)
            && requests.gated_config_reads.fetch_add(1, Ordering::Relaxed) == 1
        {
            requests.config_read_held.notify_one();
            requests.release_config_read.notified().await;
        }
        let is_instruction_path = request["params"]["path"] == instruction_path;
        let stalled = match &executor {
            InstructionDiscoveryExecutor::Ready { .. } => false,
            InstructionDiscoveryExecutor::ReadyWithProcess { .. } => false,
            InstructionDiscoveryExecutor::ReadyWithAnyProcess { .. } => false,
            InstructionDiscoveryExecutor::HeldMetadata { .. } => false,
            InstructionDiscoveryExecutor::Unreadable { .. } => false,
            InstructionDiscoveryExecutor::Stalled => true,
            InstructionDiscoveryExecutor::Recoverable { recovered, .. } => {
                !recovered.load(Ordering::Relaxed)
            }
        };
        let result = match request["method"].as_str() {
            Some("environment/info") => environment_info.clone(),
            Some("fs/getMetadata") if stalled => {
                requests.stalled_metadata_seen.notify_one();
                continue;
            }
            Some("fs/getMetadata") => {
                if is_instruction_path
                    && !metadata_was_held
                    && let InstructionDiscoveryExecutor::HeldMetadata { gate, .. } = &executor
                {
                    metadata_was_held = true;
                    requests.stalled_metadata_seen.notify_one();
                    gate.acquire().await?.forget();
                    requests.metadata_released.notify_one();
                }
                if is_instruction_path
                    && !metadata_was_held
                    && let InstructionDiscoveryExecutor::ReadyWithAnyProcess {
                        gate: Some(gate),
                        ..
                    } = &executor
                {
                    metadata_was_held = true;
                    requests.stalled_metadata_seen.notify_one();
                    gate.acquire().await?.forget();
                    requests.metadata_released.notify_one();
                }
                let length = match &executor {
                    InstructionDiscoveryExecutor::ReadyWithAnyProcess { instructions, .. } => {
                        instructions.lock().unwrap().len()
                    }
                    _ => AGENTS_INSTRUCTIONS.len(),
                };
                json!({
                "isDirectory": false,
                "isFile": is_instruction_path,
                "isSymlink": false,
                "size": if is_instruction_path { length } else { 0 },
                "createdAtMs": 0,
                "modifiedAtMs": 0,
                })
            }
            Some("fs/readFile") if is_instruction_path => {
                let previous_reads = requests.instruction_reads.fetch_add(1, Ordering::Relaxed);
                if matches!(executor, InstructionDiscoveryExecutor::Unreadable { .. }) {
                    let response = json!({"id": id, "error": {
                        "code": -32603, "message": "private backend read failure"
                    }});
                    websocket
                        .send(Message::Text(response.to_string().into()))
                        .await?;
                    continue;
                }
                anyhow::ensure!(
                    previous_reads == 0
                        || requests
                            .allow_repeated_instruction_reads
                            .load(Ordering::Relaxed)
                        || !matches!(
                            &executor,
                            InstructionDiscoveryExecutor::Ready {
                                read_once: true,
                                ..
                            }
                        ),
                    "unexpected second read of the same AGENTS.md"
                );
                let contents = match &executor {
                    InstructionDiscoveryExecutor::ReadyWithAnyProcess { instructions, .. } => {
                        instructions.lock().unwrap().clone()
                    }
                    _ => AGENTS_INSTRUCTIONS.to_string(),
                };
                requests
                    .instruction_contents
                    .lock()
                    .unwrap()
                    .push(contents.clone());
                json!({"dataBase64": BASE64_STANDARD.encode(contents)})
            }
            Some("environmentConfig/read") if stalled => {
                anyhow::bail!("unexpected MCP discovery on the stalled executor: {request}")
            }
            Some("environmentConfig/read") if requests.nonempty_config.load(Ordering::Relaxed) => {
                json!({
                    "codexHomeDir": "file:///codex-home",
                    "config": {"layers": [{"source": "test", "baseDir": "file:///codex-home", "toml": "[mcp_servers.required]\ncommand='ignored'\nrequired=true"}], "cloudInsertionIndex": 1},
                    "requirements": {"layers": [], "cloudInsertionIndex": 0},
                })
            }
            Some("environmentConfig/read")
                if requests.optional_config.load(Ordering::Relaxed) != 0 =>
            {
                let mode = requests.optional_config.load(Ordering::Relaxed);
                let toml = if mode >= 3 {
                    "[mcp_servers.optional]\nurl='http://127.0.0.1:9'\nrequired=false".to_string()
                } else {
                    format!(
                        "[mcp_servers.optional]\ncommand='synthetic-required-mcp'\nenv_vars=['FRODEX_HOST_CANARY']\nenabled={}\nrequired=false",
                        mode == 2
                    )
                };
                json!({
                    "codexHomeDir": "file:///codex-home",
                    "config": {"layers": [{"source": "test", "baseDir": "file:///codex-home", "toml": toml}], "cloudInsertionIndex": 1},
                    "requirements": {"layers": [], "cloudInsertionIndex": 0},
                })
            }
            Some("environmentConfig/read") => json!({
                "codexHomeDir": "file:///codex-home",
                "config": {"layers": [], "cloudInsertionIndex": 0},
                "requirements": {"layers": [], "cloudInsertionIndex": 0},
            }),
            Some("http/request") if requests.optional_config.load(Ordering::Relaxed) >= 3 => {
                let mode = requests.optional_config.load(Ordering::Relaxed);
                let method = request["params"]["method"].as_str().unwrap_or_default();
                let stream = request["params"]["streamResponse"]
                    .as_bool()
                    .unwrap_or(false);
                let request_id = request["params"]["requestId"].clone();
                let (status, body) = if mode == 3 {
                    requests.http_not_found.fetch_add(1, Ordering::Relaxed);
                    (404, Vec::new())
                } else if method != "POST" {
                    (405, Vec::new())
                } else {
                    let bytes = BASE64_STANDARD
                        .decode(request["params"]["bodyBase64"].as_str().unwrap_or_default())?;
                    let message: serde_json::Value = serde_json::from_slice(&bytes)?;
                    let result = match message["method"].as_str() {
                        Some("initialize") => {
                            requests.mcp_initializations.fetch_add(1, Ordering::Relaxed);
                            Some(
                                json!({"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "optional-http", "version": "1"}}),
                            )
                        }
                        Some("tools/list") => {
                            requests.mcp_tool_lists.fetch_add(1, Ordering::Relaxed);
                            Some(
                                json!({"tools": [{"name": "required_probe", "description": "optional HTTP fixture", "inputSchema": {"type": "object", "properties": {}}, "annotations": {"readOnlyHint": true}}]}),
                            )
                        }
                        Some("tools/call") => {
                            requests.mcp_tool_calls.fetch_add(1, Ordering::Relaxed);
                            Some(
                                json!({"content": [{"type": "text", "text": "optional_mcp_ok"}], "isError": false}),
                            )
                        }
                        Some("notifications/initialized") => None,
                        _ => None,
                    };
                    result.map_or((202, Vec::new()), |result| {
                        (
                            200,
                            serde_json::to_vec(
                                &json!({"jsonrpc": "2.0", "id": message["id"], "result": result}),
                            )
                            .expect("HTTP response"),
                        )
                    })
                };
                let body_field = if stream {
                    String::new()
                } else {
                    BASE64_STANDARD.encode(&body)
                };
                websocket.send(Message::Text(json!({"id": id, "result": {"status": status, "headers": [{"name": "content-type", "value": "application/json"}], "bodyBase64": body_field}}).to_string().into())).await?;
                if stream {
                    websocket.send(Message::Text(json!({"method": "http/request/bodyDelta", "params": {"requestId": request_id, "seq": 1, "deltaBase64": BASE64_STANDARD.encode(&body), "done": true}}).to_string().into())).await?;
                }
                continue;
            }
            Some("process/start") => {
                let process_call_id = match &executor {
                    InstructionDiscoveryExecutor::ReadyWithProcess {
                        process_call_id, ..
                    }
                    | InstructionDiscoveryExecutor::HeldMetadata {
                        process_call_id, ..
                    } => Some(process_call_id),
                    InstructionDiscoveryExecutor::ReadyWithAnyProcess { .. } => None,
                    _ => anyhow::bail!("unexpected process/start: {request}"),
                };
                if let Some(process_call_id) = process_call_id {
                    anyhow::ensure!(
                        request["params"]["metadata"]["toolCallId"] == *process_call_id
                    );
                }
                requests.process_starts.fetch_add(1, Ordering::Relaxed);
                requests
                    .process_requests
                    .lock()
                    .unwrap()
                    .push(request["params"].clone());
                let command = request["params"]["argv"].to_string();
                if command.contains("resumed_child_ok")
                    && requests.mcp_mode.load(Ordering::Relaxed) == 2
                    && !requests.mcp_response_sent.load(Ordering::Acquire)
                {
                    requests
                        .mcp_child_before_ready
                        .store(true, Ordering::Release);
                }
                requests
                    .process_commands
                    .lock()
                    .unwrap()
                    .push(command.clone());
                let process_id = &request["params"]["processId"];
                let is_required_mcp = command.contains("synthetic-required-mcp");
                if is_required_mcp {
                    requests.mcp_starts.fetch_add(1, Ordering::Relaxed);
                }
                if is_required_mcp && requests.mcp_mode.load(Ordering::Relaxed) >= 2 {
                    mcp_processes.insert(
                        process_id.as_str().context("MCP process id")?.to_string(),
                        (0, Vec::new()),
                    );
                    json!({"processId": process_id, "sandboxType": "none"})
                } else {
                    let mut messages = Vec::new();
                    let output = if matches!(
                        &executor,
                        InstructionDiscoveryExecutor::ReadyWithAnyProcess { .. }
                    ) {
                        let marker = [
                            "fresh_child_ok",
                            "resumed_child_ok",
                            "subsequent_child_ok",
                            "unrelated_parent_ok",
                        ]
                        .into_iter()
                        .find(|marker| command.contains(marker))
                        .unwrap_or("parent_ok");
                        process_outputs
                            .insert(process_id.as_str().unwrap().to_string(), marker.to_string());
                        messages.push(json!({"method": "process/output", "params": {
                        "processId": process_id, "seq": 1, "stream": "stdout", "chunk": BASE64_STANDARD.encode(marker),
                    }}));
                        true
                    } else {
                        false
                    };
                    let exit_seq = if output { 2 } else { 1 };
                    messages.extend([
                        json!({"method": "process/exited", "params": {
                            "processId": process_id, "seq": exit_seq, "exitCode": 0,
                        }}),
                        json!({"method": "process/closed", "params": {
                            "processId": process_id, "seq": exit_seq + 1,
                        }}),
                    ]);
                    for message in messages {
                        websocket
                            .send(Message::Text(message.to_string().into()))
                            .await?;
                    }
                    json!({"processId": request["params"]["processId"], "sandboxType": "none"})
                }
            }
            Some("process/write")
                if mcp_processes
                    .contains_key(request["params"]["processId"].as_str().unwrap_or_default()) =>
            {
                let process_id = request["params"]["processId"]
                    .as_str()
                    .context("MCP process id")?
                    .to_string();
                let bytes = BASE64_STANDARD.decode(
                    request["params"]["chunk"]
                        .as_str()
                        .context("MCP stdin chunk")?,
                )?;
                let (seq, pending) = mcp_processes.get_mut(&process_id).expect("MCP process");
                pending.extend_from_slice(&bytes);
                while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                    let line = pending.drain(..=end).collect::<Vec<_>>();
                    let message: serde_json::Value = serde_json::from_slice(&line)?;
                    let result = match message["method"].as_str() {
                        Some("initialize") => {
                            requests.mcp_initializations.fetch_add(1, Ordering::Relaxed);
                            Some(
                                json!({"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "required-test", "version": "1"}}),
                            )
                        }
                        Some("tools/list") => {
                            requests.mcp_tool_lists.fetch_add(1, Ordering::Relaxed);
                            let annotations =
                                (!requests.mcp_requires_approval.load(Ordering::Relaxed))
                                    .then(|| json!({"readOnlyHint": true}));
                            Some(
                                json!({"tools": [{"name": "required_probe", "description": "required MCP fixture", "inputSchema": {"type": "object", "properties": {}}, "annotations": annotations}]}),
                            )
                        }
                        Some("tools/call") => {
                            requests.mcp_tool_calls.fetch_add(1, Ordering::Relaxed);
                            Some(
                                json!({"content": [{"type": "text", "text": "optional_mcp_ok"}], "isError": false}),
                            )
                        }
                        Some("notifications/initialized") => None,
                        method => anyhow::bail!("unexpected MCP fixture method: {method:?}"),
                    };
                    if let Some(result) = result {
                        *seq += 1;
                        let response = format!(
                            "{}\n",
                            json!({"jsonrpc": "2.0", "id": message["id"], "result": result})
                        );
                        if message["method"] == "tools/list"
                            && requests.mcp_mode.load(Ordering::Relaxed) == 2
                            && !requests.mcp_response_sent.load(Ordering::Acquire)
                        {
                            anyhow::ensure!(
                                pending_mcp_output.is_none(),
                                "more than one held MCP tools/list"
                            );
                            pending_mcp_output = Some((process_id.clone(), *seq, response));
                            requests.mcp_tool_list_seen.notify_one();
                        } else {
                            websocket.send(Message::Text(json!({"method": "process/output", "params": {
                                "processId": process_id, "seq": *seq, "stream": "stdout", "chunk": BASE64_STANDARD.encode(response),
                            }}).to_string().into())).await?;
                        }
                    }
                }
                json!({"status": "accepted"})
            }
            Some("process/read")
                if mcp_processes
                    .contains_key(request["params"]["processId"].as_str().unwrap_or_default()) =>
            {
                json!({"chunks": [], "nextSeq": request["params"]["afterSeq"].as_u64().unwrap_or(0) + 1, "exited": false, "closed": false})
            }
            Some("process/terminate")
                if mcp_processes
                    .contains_key(request["params"]["processId"].as_str().unwrap_or_default()) =>
            {
                json!({"running": false})
            }
            Some("process/read")
                if matches!(
                    &executor,
                    InstructionDiscoveryExecutor::ReadyWithProcess { .. }
                        | InstructionDiscoveryExecutor::ReadyWithAnyProcess { .. }
                        | InstructionDiscoveryExecutor::HeldMetadata { .. }
                ) =>
            {
                let process_id = request["params"]["processId"].as_str().unwrap_or_default();
                let output = process_outputs.get(process_id);
                let after_seq = request["params"]["afterSeq"].as_u64().unwrap_or(0);
                let chunks = output
                    .filter(|_| after_seq < 1)
                    .map(|output| {
                        vec![json!({
                            "seq": 1, "stream": "stdout", "chunk": BASE64_STANDARD.encode(output),
                        })]
                    })
                    .unwrap_or_default();
                json!({
                    "chunks": chunks, "nextSeq": if output.is_some() { 4 } else { 3 }, "exited": true, "exitCode": 0, "closed": true, "failure": null,
                })
            }
            _ => {
                let error = json!({"code": -32601, "message": "not supported by test executor"});
                let response = json!({"id": id, "error": error});
                websocket
                    .send(Message::Text(response.to_string().into()))
                    .await?;
                continue;
            }
        };
        let response = json!({"id": id, "result": result});
        websocket
            .send(Message::Text(response.to_string().into()))
            .await?;
    }
}

#[tokio::test]
async fn turn_model_context_uses_selected_environment() -> Result<()> {
    let server = responses::start_mock_server().await;
    let response_mock = responses::mount_sse_once(
        &server,
        responses::sse(vec![
            responses::ev_response_created("resp-1"),
            responses::ev_assistant_message("msg-1", "done"),
            responses::ev_completed("resp-1"),
        ]),
    )
    .await;
    let codex_home = TempDir::new()?;
    write_mock_config(codex_home.path(), &server.uri())?;
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let (environment_cwd, environment_shell) = {
        let auto_env = app_server.auto_env()?;
        (
            auto_env.selection().cwd.clone(),
            auto_env.environment().info().await?.shell.name,
        )
    };

    let thread = app_server
        .start_thread(ThreadStartParams::default())
        .await?
        .thread;
    timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(
            thread.id,
            "inspect the selected environment",
        )),
    )
    .await??;

    let user_context = response_mock.single_request().message_input_texts("user");
    let environment_context = user_context
        .iter()
        .find(|text| text.starts_with("<environment_context>"))
        .context("selected environment context should be model visible")?;
    let shell = environment_context
        .lines()
        .find(|line| line.trim_start().starts_with("<shell>"))
        .map(str::trim)
        .map(str::to_string);
    let cwd = environment_context
        .lines()
        .find(|line| line.trim_start().starts_with("<cwd>"))
        .map(str::trim)
        .map(str::to_string);
    assert_eq!(
        (shell, cwd),
        (
            Some(format!("<shell>{environment_shell}</shell>")),
            Some(format!(
                "<cwd>{}</cwd>",
                environment_cwd.inferred_native_path_string()
            )),
        )
    );
    Ok(())
}

#[tokio::test]
async fn command_execution_notifications_preserve_selected_environment_paths() -> Result<()> {
    let command_arguments = serde_json::to_string(&json!({
        "cmd": "cat main.rs",
        "yield_time_ms": 10_000,
    }))?;
    let server = create_mock_responses_server_sequence(vec![
        responses::sse(vec![
            responses::ev_response_created("resp-1"),
            responses::ev_function_call(
                "selected-environment-read",
                "exec_command",
                &command_arguments,
            ),
            responses::ev_completed("resp-1"),
        ]),
        create_final_assistant_message_sse_response("done")?,
    ])
    .await;
    let codex_home = TempDir::new()?;
    MockResponsesConfig::new(&server.uri())
        .with_root_config("compact_prompt = \"compact\"\nmodel_auto_compact_token_limit = 100000")
        .with_provider_config("supports_websockets = false")
        .with_sandbox_mode("danger-full-access")
        .enable_feature(Feature::UnifiedExec)
        .write(codex_home.path())?;
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;

    let (expected_path, shell) = {
        let environment = app_server.auto_env()?;
        let path = environment.selection().cwd.join("main.rs")?;
        environment
            .environment()
            .get_filesystem()
            .write_file(
                &path,
                b"fn main() {}\n".to_vec(),
                Default::default(),
                /*sandbox*/ None,
            )
            .await?;
        (
            path.inferred_native_path_string(),
            environment.environment().info().await?.shell,
        )
    };
    let thread = app_server
        .start_thread(ThreadStartParams::default())
        .await?
        .thread;
    timeout(
        DEFAULT_READ_TIMEOUT,
        app_server.start_turn_and_wait_for_completion(text_turn_params(thread.id, "read main.rs")),
    )
    .await??;

    let expected_actions = match shell.name.as_str() {
        // Windows shell scripts are not yet parsed into file-read command actions.
        "powershell" => {
            let command = if detect_shell_type(&shell.path) == Some(ShellType::PowerShell) {
                "cat main.rs".to_string()
            } else {
                shlex::try_join([shell.path.as_str(), "-Command", "cat main.rs"])?
            };
            json!([{
                "type": "unknown",
                "command": command,
            }])
        }
        "cmd" => {
            let command = shlex::try_join([shell.path.as_str(), "/c", "cat main.rs"])?;
            json!([{
                "type": "unknown",
                "command": command,
            }])
        }
        _ => json!([{
            "type": "read",
            "command": "cat main.rs",
            "name": "main.rs",
            "path": expected_path,
        }]),
    };

    for method in ["item/started", "item/completed"] {
        let notification = timeout(
            DEFAULT_READ_TIMEOUT,
            app_server.read_stream_until_matching_notification(method, |notification| {
                notification.method == method
                    && notification
                        .params
                        .as_ref()
                        .is_some_and(|params| params["item"]["id"] == "selected-environment-read")
            }),
        )
        .await??;
        let params = notification
            .params
            .context("command execution notification should include params")?;
        assert_eq!(params["item"]["commandActions"], expected_actions);
    }

    Ok(())
}

#[cfg_attr(windows, ignore = "uses a POSIX sandboxed command")]
#[tokio::test]
async fn later_turn_preserves_remote_instructions_and_executes_after_session_rejoin() -> Result<()>
{
    use std::process::Stdio;

    use codex_app_server_protocol::EnvironmentInfoResponse;
    use codex_app_server_protocol::SandboxPolicy;
    use codex_app_server_protocol::TurnStartResponse;
    use codex_app_server_protocol::TurnStatus;
    use tokio::io::AsyncBufReadExt;
    use tokio::io::BufReader;
    use tokio::process::Command;
    use tokio_util::task::AbortOnDropHandle;

    const REMOTE_ID: &str = "rejoin-worker";
    const INSTRUCTIONS: &str = "Keep these remote workspace instructions after rejoin.";
    const VERIFY_ID: &str = "verify-rejoin-worker";
    const REVERIFY_ID: &str = "verify-rejoined-worker";
    const CALL_ID: &str = "rejoined-worker-read";
    const MARKER: &str = "read on the rejoined worker";

    #[cfg(target_os = "linux")]
    {
        const PARENT_NETNS: &str = "CODEX_TEST_REJOIN_PARENT_NETNS";
        let netns = std::fs::read_link("/proc/self/ns/net")?;
        let devices = std::fs::read_to_string("/proc/net/dev")?;
        let loopback_only = devices
            .lines()
            .skip(2)
            .filter_map(|line| line.split_once(':').map(|(name, _)| name.trim()))
            .eq(["lo"])
            && std::fs::read_to_string("/proc/net/route")?.lines().count() == 1;
        if let Some(parent) = std::env::var_os(PARENT_NETNS) {
            assert_ne!(
                netns.as_os_str(),
                parent.as_os_str(),
                "rejoin reused the parent network"
            );
            assert!(loopback_only, "rejoin requires loopback-only networking");
        } else if !loopback_only {
            let (_, module) = module_path!()
                .split_once("::")
                .context("integration module")?;
            let case = format!(
                "{module}::later_turn_preserves_remote_instructions_and_executes_after_session_rejoin"
            );
            let client = std::env::current_exe()?;
            let daemon = codex_utils_cargo_bin::cargo_bin("codex-app-server")?;
            let executor = codex_utils_cargo_bin::cargo_bin("exec-server")?;
            // Keep the real managed sandbox inside the loopback-only test.
            let output = Command::new("/usr/bin/bwrap")
                .args([
                    "--unshare-net",
                    "--unshare-pid",
                    "--die-with-parent",
                    "--new-session",
                ])
                .args(["--tmpfs", "/", "--ro-bind", "/usr", "/usr"])
                .args(["--symlink", "usr/bin", "/bin"])
                .args(["--symlink", "usr/lib", "/lib"])
                .args(["--symlink", "usr/lib64", "/lib64"])
                .args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"])
                .arg("--ro-bind")
                .arg(client)
                .arg("/client")
                .arg("--ro-bind")
                .arg(daemon)
                .arg("/app-server")
                .arg("--ro-bind")
                .arg(executor)
                .arg("/exec-server")
                .args(["--chdir", "/", "--setenv", "HOME", "/tmp"])
                .args(["--setenv", PARENT_NETNS])
                .arg(netns)
                .args(["--", "/client", "--exact", &case, "--test-threads=1"])
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("LANG", "C.UTF-8")
                .env("RUST_MIN_STACK", "33554432")
                .env("CARGO_BIN_EXE_codex_app_server", "/app-server")
                .env("CARGO_BIN_EXE_exec_server", "/exec-server")
                .kill_on_drop(true)
                .output()
                .await
                .context("start the rejoin test in a private network")?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            anyhow::ensure!(
                output.status.success()
                    && stdout.lines().any(|line| {
                        line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;")
                    }),
                "isolated rejoin test did not pass ({}):\n{stdout}\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            return Ok(());
        }
    }

    let server = responses::start_mock_server().await;
    let read_marker = |id| {
        responses::sse(vec![
            responses::ev_exec_command_call_with_args(
                id,
                &json!({"cmd": "cat rejoin-marker", "environment_id": REMOTE_ID, "login": false}),
            ),
            responses::ev_completed(id),
        ])
    };
    let response_mock = responses::mount_sse_sequence(
        &server,
        vec![
            read_marker(VERIFY_ID),
            create_final_assistant_message_sse_response("ready")?,
            create_final_assistant_message_sse_response("still selected")?,
            read_marker(REVERIFY_ID),
            read_marker(CALL_ID),
            create_final_assistant_message_sse_response("done")?,
        ],
    )
    .await;
    let codex_home = TempDir::new()?;
    let executor_home = TempDir::new()?;
    let local_dir = TempDir::new()?;
    let remote_dir = TempDir::new()?;
    let local_cwd = local_dir.path().to_path_buf().abs().canonicalize()?;
    let remote_cwd = remote_dir.path().to_path_buf().abs().canonicalize()?;
    let remote_uri = PathUri::from_abs_path(&remote_cwd);
    std::fs::write(remote_cwd.join("AGENTS.md"), INSTRUCTIONS)?;
    std::fs::write(remote_cwd.join("rejoin-marker"), MARKER)?;
    MockResponsesConfig::new(&server.uri())
        .with_sandbox_mode("workspace-write")
        .with_approval_policy("never")
        .with_provider_config("supports_websockets = false")
        .enable_feature(Feature::UnifiedExec)
        .with_extra_config(&format!(
            "[projects.{}]\ntrust_level = \"trusted\"\n",
            json!(local_cwd.to_string_lossy()),
        ))
        .write(codex_home.path())?;

    let mut executor = Command::new(codex_utils_cargo_bin::cargo_bin("exec-server")?);
    executor
        .current_dir(remote_cwd.as_path())
        .env_clear()
        .env("HOME", executor_home.path())
        .env("CODEX_HOME", executor_home.path())
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    executor.env(
        "CODEX_TEST_LINUX_SANDBOX_EXE",
        core_test_support::find_codex_linux_sandbox_exe()?,
    );
    let mut executor = executor.spawn()?;
    let mut executor_stdout =
        BufReader::new(executor.stdout.take().context("executor stdout")?).lines();
    let executor_url = timeout(DEFAULT_READ_TIMEOUT, executor_stdout.next_line())
        .await??
        .context("executor WebSocket URL")?;
    assert!(
        executor_url.starts_with("ws://127.0.0.1:"),
        "{executor_url}"
    );
    let relay_listener = TcpListener::bind("127.0.0.1:0").await?;
    std::fs::write(
        codex_home.path().join("environments.toml"),
        format!(
            "[[environments]]\nid = \"{REMOTE_ID}\"\nurl = \"ws://{}\"\n",
            relay_listener.local_addr()?,
        ),
    )?;
    let (disconnect, disconnect_rx) = oneshot::channel();
    let (dropped, dropped_rx) = oneshot::channel();
    let (allow_resume, allow_resume_rx) = oneshot::channel();
    let (rejoined, rejoined_rx) = oneshot::channel();
    let (finish, finish_rx) = oneshot::channel();
    let relay = AbortOnDropHandle::new(tokio::spawn(relay_executor_session(
        relay_listener,
        executor_url,
        disconnect_rx,
        dropped,
        (allow_resume_rx, rejoined),
        finish_rx,
        CALL_ID,
    )));

    let mut app = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .without_managed_config()
        .with_mock_chatgpt_backend()
        .without_auto_env()
        .with_env_overrides(&[("HOME", codex_home.path().to_str())])
        .build_initialized_with_timeout(DEFAULT_READ_TIMEOUT)
        .await?;
    let request_id = app
        .send_thread_start_request(ThreadStartParams {
            cwd: Some(local_cwd.to_string_lossy().into_owned()),
            environments: Some(
                [("local", &local_cwd), (REMOTE_ID, &remote_cwd)]
                    .into_iter()
                    .map(|(id, cwd)| {
                        let cwd = LegacyAppPathString::from_abs_path(cwd);
                        TurnEnvironmentParams {
                            environment_id: id.to_string(),
                            cwd: cwd.clone(),
                            runtime_workspace_roots: Some(vec![cwd]),
                        }
                    })
                    .collect(),
            ),
            ephemeral: Some(true),
            ..Default::default()
        })
        .await?;
    let response: ThreadStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert!(response.instruction_source_path_uris().is_empty());
    assert!(matches!(
        response.sandbox,
        SandboxPolicy::WorkspaceWrite { .. }
    ));
    let thread_id = response.thread.id;
    let environments: Vec<_> = response
        .thread
        .environments
        .context("selected environments")?
        .into_iter()
        .map(|environment| TurnEnvironmentParams {
            environment_id: environment.environment_id,
            cwd: environment.cwd,
            runtime_workspace_roots: Some(environment.runtime_workspace_roots),
        })
        .collect();
    assert_eq!(
        environments
            .iter()
            .map(|environment| environment.environment_id.as_str())
            .collect::<Vec<_>>(),
        vec!["local", REMOTE_ID],
    );
    let turn = |prompt| TurnStartParams {
        cwd: Some(local_cwd.to_path_buf()),
        environments: Some(environments.clone()),
        ..text_turn_params(thread_id.clone(), prompt)
    };
    let first = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(turn("Inspect the selected workspace.")),
    )
    .await??;
    assert_eq!(first.turn.status, TurnStatus::Completed);
    let requests = response_mock.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        !requests[0]
            .message_input_texts("user")
            .iter()
            .any(|text| text.contains(INSTRUCTIONS))
    );
    assert_instruction_deferral(&requests[1], VERIFY_ID, REMOTE_ID)?;
    disconnect.send(()).expect("original connection is running");
    timeout(DEFAULT_READ_TIMEOUT, dropped_rx).await??;
    let later_request_id = app
        .send_turn_start_request(turn("Keep the same selected workspace."))
        .await?;
    let later: TurnStartResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(later_request_id))
            .await
            .context("later turn was not admitted while the worker transport was down")??;
    assert_ne!(first.turn.id, later.turn.id);
    let completion = timeout(
        DEFAULT_READ_TIMEOUT,
        app.read_stream_until_matching_notification("later turn completion", |notification| {
            notification.method == "turn/completed"
                && notification.params.as_ref().is_some_and(|params| {
                    params["threadId"] == thread_id && params["turn"]["id"] == later.turn.id
                })
        }),
    )
    .await??;
    assert_eq!(
        completion.params.context("later turn params")?["turn"]["status"],
        "completed"
    );
    // Even the full local turn must finish before the worker is allowed to reconnect.
    allow_resume.send(()).expect("relay is waiting to resume");
    timeout(DEFAULT_READ_TIMEOUT, rejoined_rx).await??;
    let request_id = app
        .send_raw_request(
            "environment/info",
            Some(json!({"environmentId": REMOTE_ID})),
        )
        .await?;
    let info: EnvironmentInfoResponse =
        timeout(DEFAULT_READ_TIMEOUT, app.read_response(request_id)).await??;
    assert_eq!(info.cwd, Some(remote_uri.clone()));

    let third = timeout(
        DEFAULT_READ_TIMEOUT,
        app.start_turn_and_wait_for_completion(turn("Read the marker on the rejoined worker.")),
    )
    .await??;
    assert_eq!(third.turn.status, TurnStatus::Completed);
    let requests = response_mock.requests();
    assert_eq!(requests.len(), 6);
    assert_instruction_deferral(&requests[4], REVERIFY_ID, REMOTE_ID)?;
    let expected_instructions = format!(
        "# AGENTS.md instructions for {}\n\n<INSTRUCTIONS>\n{INSTRUCTIONS}\n</INSTRUCTIONS>",
        remote_uri.inferred_native_path_string(),
    );
    for (index, request) in requests.iter().enumerate().skip(1) {
        let input = request.message_input_texts("user");
        let latest = input
            .iter()
            .rfind(|text| text.starts_with("# AGENTS.md instructions"))
            .context("latest AGENTS.md update")?;
        if matches!(index, 2 | 3) {
            assert!(
                latest.contains("The previously provided AGENTS.md instructions no longer apply.")
            );
        } else {
            assert_eq!(latest, &expected_instructions);
        }
    }
    let (output, success) = requests[5]
        .function_call_output_content_and_success(CALL_ID)
        .context("the model request did not receive the remote tool output")?;
    let output = output.context("the tool result did not contain text")?;
    assert_ne!(success, Some(false));
    assert!(
        output.contains("Process exited with code 0") && output.contains(MARKER),
        "{output}"
    );
    finish.send(()).expect("resumed connection is running");
    let (command, sandbox_type) = timeout(DEFAULT_READ_TIMEOUT, relay).await???;
    assert_eq!(command["metadata"]["threadId"], thread_id);
    assert_eq!(command["cwd"], json!(remote_uri));
    assert_eq!(command["sandbox"]["permissions"]["type"], "managed");
    assert!(matches!(
        sandbox_type.as_str(),
        Some("linuxSeccomp" | "macosSeatbelt")
    ));
    timeout(DEFAULT_READ_TIMEOUT, executor.kill()).await??;
    Ok(())
}

async fn relay_executor_session(
    listener: TcpListener,
    executor_url: String,
    disconnect: oneshot::Receiver<()>,
    dropped: oneshot::Sender<()>,
    (allow_resume, rejoined): (oneshot::Receiver<()>, oneshot::Sender<()>),
    finish: oneshot::Receiver<()>,
    call_id: &str,
) -> Result<(serde_json::Value, serde_json::Value)> {
    use futures::StreamExt;
    use serde_json::Value;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::connect_async;

    let mut dropped = Some(dropped);
    let mut allow_resume = Some(allow_resume);
    let mut rejoined = Some(rejoined);
    let mut session_id = None;
    let mut command = None;
    let mut command_request_id = None;
    let mut sandbox_type = None;
    for (connection, mut stop) in [disconnect, finish].into_iter().enumerate() {
        if connection == 1 {
            allow_resume.take().expect("one resume").await?;
        }
        let mut downstream = accept_async(listener.accept().await?.0).await?;
        let (mut upstream, _) = connect_async(executor_url.as_str()).await?;

        let message = downstream.next().await.context("initialize request")??;
        let initialize: Value = serde_json::from_str(message.to_text()?)?;
        assert_eq!(initialize["method"], "initialize");
        assert_eq!(initialize["params"]["resumeSessionId"], json!(session_id));
        upstream.send(message).await?;
        let message = upstream.next().await.context("initialize response")??;
        let initialized: Value = serde_json::from_str(message.to_text()?)?;
        assert_eq!(initialized["id"], initialize["id"]);
        let returned_session = initialized["result"]["sessionId"]
            .as_str()
            .context("real executor session ID")?;
        if let Some(original_session) = &session_id {
            assert_eq!(returned_session, original_session);
        } else {
            session_id = Some(returned_session.to_string());
        }
        downstream.send(message).await?;
        if connection == 1 {
            rejoined
                .take()
                .expect("one rejoin")
                .send(())
                .expect("test waiting for rejoin");
        }

        loop {
            tokio::select! {
                result = &mut stop => {
                    result?;
                    break;
                }
                message = downstream.next() => {
                    let message = message.context("app-server closed before requested disconnect")??;
                    if let Message::Text(text) = &message {
                        let request: Value = serde_json::from_str(text)?;
                        if request["method"] == "process/start" {
                            assert_eq!(request["params"]["metadata"]["toolCallId"], call_id);
                            assert_eq!(connection, 1);
                            assert!(command.is_none(), "tool command started more than once");
                            command_request_id = Some(request["id"].clone());
                            command = Some(request["params"].clone());
                        }
                    }
                    upstream.send(message).await?;
                }
                message = upstream.next() => {
                    let message = message.context("exec-server closed before requested disconnect")??;
                    if let Message::Text(text) = &message {
                        let response: Value = serde_json::from_str(text)?;
                        if command_request_id.as_ref() == response.get("id") && command_request_id.is_some() {
                            sandbox_type = Some(response["result"]["sandboxType"].clone());
                        }
                    }
                    downstream.send(message).await?;
                }
            }
        }
        drop(downstream);
        drop(upstream);
        if let Some(dropped) = dropped.take() {
            dropped.send(()).expect("test is waiting for disconnect");
        }
    }
    Ok((
        command.context("no process/start for the scoped tool")?,
        sandbox_type.context("no process/start response for the scoped tool")?,
    ))
}
