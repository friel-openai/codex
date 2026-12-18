use crate::function_tool::FunctionCallError;
use crate::sandboxing::SandboxPermissions;
use crate::session::turn_context::TurnEnvironment;
use crate::shell::Shell;
use crate::shell::ShellInvocation;
use crate::shell::get_shell_by_model_provided_path;
use crate::tools::context::ToolEnvironments;
use crate::tools::context::ToolInvocation;
use crate::tools::context::ToolOutput;
use crate::tools::context::ToolPayload;
use crate::tools::handlers::parse_arguments;
use crate::tools::hook_names::HookToolName;
use crate::tools::registry::PostToolUsePayload;
use codex_protocol::models::AdditionalPermissionProfile;
use codex_shell_command::shell_detect::detect_shell_type;
use codex_utils_path_uri::PathUri;
use futures::future::BoxFuture;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;

mod exec_command;
pub(crate) mod preparation;
mod write_stdin;

pub use exec_command::ExecCommandHandler;
pub(crate) use exec_command::ExecCommandHandlerOptions;
pub use write_stdin::WriteStdinHandler;

/// A requested quarantined executor can be verified without granting this model step access.
pub(crate) fn exec_environment_for_input(
    invocation: &ToolInvocation,
) -> BoxFuture<'_, Result<ToolEnvironments, FunctionCallError>> {
    Box::pin(async move {
        let selection = match &invocation.payload {
            ToolPayload::Function { arguments } => {
                let args: super::ToolEnvironmentArgs = parse_arguments(arguments)?;
                args.environment_id
            }
            _ => None,
        };
        let result = invocation
            .step_context
            .environments
            .resolve_env(selection.as_deref())
            .map(ToolEnvironments::single_executor)
            .map_err(FunctionCallError::from);
        if result.is_ok() {
            return result;
        }
        let Some(environment_id) = selection else {
            return result;
        };
        verify_before_retry(invocation, &environment_id, result, /*poll*/ false).await
    })
}

/// Refresh only the selected worker. The caller must wait for a new prompt
/// before running a command or collecting an existing terminal's output.
async fn verify_before_retry(
    invocation: &ToolInvocation,
    environment_id: &str,
    result: Result<ToolEnvironments, FunctionCallError>,
    poll: bool,
) -> Result<ToolEnvironments, FunctionCallError> {
    let rejection = invocation
        .step_context
        .environments
        .environments
        .iter()
        .find_map(|environment| environment.rejection_for_verification(environment_id));
    let Some(rejection) = rejection else {
        return result;
    };
    match tokio::time::timeout(
        crate::environment_selection::ON_DEMAND_SECONDARY_DISCOVERY_BUDGET,
        invocation.session.verify_requested_default_secondary(
            &invocation.step_context.turn,
            rejection,
            &invocation.step_context,
            &invocation.cancellation_token,
        ),
    )
    .await
    {
        Ok(Ok(true)) if poll => Err(FunctionCallError::RespondToModel(format!(
            "Environment `{environment_id}` is verified. No terminal input was sent. Poll the same session after receiving the updated AGENTS.md instructions. Do not restart the command."
        ))),
        Ok(Ok(true)) => {
            // The next model step receives the verified AGENTS.md before retrying the command.
            Err(FunctionCallError::RespondToModel(format!(
                "Environment `{environment_id}` is verified. The command was not run; retry it after receiving the updated AGENTS.md instructions."
            )))
        }
        _ if poll || invocation.cancellation_token.is_cancelled() => result,
        Ok(Ok(false)) => Err(FunctionCallError::RespondToModel(format!(
            "No usable execution environment: verification for `{environment_id}` was not accepted for this turn. The command was not run."
        ))),
        Err(_) => Err(FunctionCallError::RespondToModel(format!(
            "Environment `{environment_id}` was not admitted; the command was not run: No usable execution environment: verification timed out. Retry this worker when it is ready."
        ))),
        Ok(Err(error)) => Err(FunctionCallError::RespondToModel(format!(
            "Environment `{environment_id}` was not admitted; the command was not run: {error}"
        ))),
    }
}

/// Terminal tools expose the unified-exec process ID as `session_id`.
pub(crate) fn terminal_session_for_input(
    invocation: &ToolInvocation,
) -> BoxFuture<'_, Result<ToolEnvironments, FunctionCallError>> {
    #[derive(Deserialize)]
    struct TerminalSessionArgs {
        session_id: i32,
        #[serde(default)]
        chars: String,
    }

    Box::pin(async move {
        let ToolPayload::Function { arguments } = &invocation.payload else {
            return Err(FunctionCallError::Fatal(
                "expected function arguments for terminal session".to_string(),
            ));
        };
        let args: TerminalSessionArgs = parse_arguments(arguments)?;
        let snapshot = &invocation.step_context.environments;
        if snapshot.environments.len() <= 1 {
            snapshot.resolve_env(/*target*/ None)?;
        }
        let terminal = invocation
            .session
            .services
            .unified_exec_manager
            .resolve_terminal(args.session_id)
            .await
            .map_err(|err| {
                FunctionCallError::RespondToModel(format!(
                    "{} failed: {err}",
                    invocation.tool_name.name
                ))
            })?;
        if let Err(error) = snapshot.resolve_env(Some(&terminal.environment_id)) {
            // The session supplies the worker ID, never the model. An empty poll
            // can request discovery, but must neither start a replacement nor
            // send bytes to a worker that was unavailable in this step.
            if args.chars.is_empty() {
                return verify_before_retry(
                    invocation,
                    &terminal.environment_id,
                    Err(error.into()),
                    /*poll*/ true,
                )
                .await;
            }
            return Err(error.into());
        }
        Ok(ToolEnvironments::Terminal(terminal))
    })
}

#[derive(Debug, Deserialize)]
pub(crate) struct ExecCommandArgs {
    pub(crate) cmd: String,
    #[serde(default)]
    shell: Option<String>,
    #[serde(default)]
    login: Option<bool>,
    #[serde(default = "default_tty")]
    tty: bool,
    #[serde(default = "default_exec_yield_time_ms")]
    yield_time_ms: u64,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    max_output_tokens: Option<usize>,
    #[serde(default)]
    sandbox_permissions: Option<SandboxPermissions>,
    #[serde(default)]
    additional_permissions: Option<AdditionalPermissionProfile>,
    #[serde(default)]
    justification: Option<String>,
    #[serde(default)]
    prefix_rule: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct ExecCommandWorkdirArgs {
    // Keep this raw until after environment selection; relative paths must be
    // resolved against the selected environment cwd, not the process cwd.
    #[serde(default)]
    workdir: Option<String>,
}

impl ExecCommandWorkdirArgs {
    /// Share cwd resolution between hooks and execution after environment selection.
    fn resolve_cwd(&self, environment: &TurnEnvironment) -> Result<PathUri, FunctionCallError> {
        self.workdir
            .as_deref()
            .filter(|workdir| !workdir.is_empty())
            .map_or_else(
                || Ok(environment.cwd().clone()),
                |workdir| environment.cwd().join(workdir),
            )
            .map_err(|err| FunctionCallError::RespondToModel(err.to_string()))
    }
}

fn default_exec_yield_time_ms() -> u64 {
    10_000
}

fn default_write_stdin_yield_time_ms() -> u64 {
    250
}

fn default_tty() -> bool {
    false
}

#[derive(Debug)]
pub(crate) struct ResolvedCommand {
    pub(crate) command: Vec<String>,
    pub(crate) shell: ShellInvocation,
}

fn post_unified_exec_tool_use_payload(
    invocation: &ToolInvocation,
    result: &dyn ToolOutput,
) -> Option<PostToolUsePayload> {
    let ToolPayload::Function { .. } = &invocation.payload else {
        return None;
    };

    let tool_input = result.post_tool_use_input(&invocation.payload)?;
    let tool_use_id = result.post_tool_use_id(&invocation.call_id);
    let tool_response = result.post_tool_use_response(&tool_use_id, &invocation.payload)?;
    let committed_tool = result.committed_tool_name();
    Some(PostToolUsePayload {
        tool_cwd: result.post_tool_use_cwd(),
        tool_name: match committed_tool {
            Some("apply_patch") => HookToolName::apply_patch(),
            Some(name) => HookToolName::new(name),
            None => HookToolName::bash(),
        },
        tool_use_id,
        parent_tool_use_id: committed_tool.map(|_| invocation.call_id.to_string()),
        tool_input,
        tool_response,
    })
}

pub(crate) fn get_command(
    args: &ExecCommandArgs,
    session_shell: Arc<Shell>,
    allow_login_shell: bool,
) -> Result<ResolvedCommand, String> {
    let use_login_shell = match args.login {
        Some(true) if !allow_login_shell => {
            return Err(
                "login shell is disabled by config; omit `login` or set it to false.".to_string(),
            );
        }
        Some(use_login_shell) => use_login_shell,
        None => allow_login_shell,
    };

    let shell = match args.shell.as_deref() {
        Some(requested) if detect_shell_type(requested) != Some(session_shell.shell_type) => {
            get_shell_by_model_provided_path(&PathBuf::from(requested))
        }
        _ => Arc::unwrap_or_clone(session_shell),
    };
    Ok(ResolvedCommand {
        command: shell.derive_exec_args(&args.cmd, use_login_shell),
        shell: ShellInvocation {
            shell,
            use_login_shell,
        },
    })
}

#[cfg(test)]
#[path = "unified_exec_tests.rs"]
mod tests;
