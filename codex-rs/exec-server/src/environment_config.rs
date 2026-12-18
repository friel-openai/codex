use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::sync::Arc;
use std::sync::Weak;

use codex_config::CONFIG_TOML_FILE;
use codex_config::ConfigLayerSource;
use codex_config::McpServerConfig;
use codex_config::McpServerDisabledReason;
use codex_config::RequirementSource;
use codex_config::RequirementsLayerEntry;
use codex_config::compose_requirements_for_hostname;
use codex_config::format_config_layer_source;
use codex_config::host_name;
use codex_config::loader::LocalConfigLayers;
use codex_config::loader::LocalTomlLayer;
use codex_config::loader::LocalTomlLayerStack;
use codex_config::loader::load_local_config_layers;
use codex_exec_server_protocol::EnvironmentConfigLayer;
use codex_exec_server_protocol::EnvironmentConfigLayerStack;
use codex_exec_server_protocol::EnvironmentConfigReadParams;
use codex_exec_server_protocol::EnvironmentConfigReadResponse;
use codex_file_system::ExecutorFileSystem;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_home_dir::find_codex_home;
use codex_utils_path_uri::PathUri;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::Environment;
use crate::EnvironmentConnectionState;
use crate::EnvironmentReadyInfo;
use crate::ExecServerError;

#[derive(Debug, thiserror::Error)]
pub(crate) enum ReadEnvironmentConfigError {
    #[error("{0}")]
    InvalidParams(String),
    #[error("{0}")]
    Internal(String),
}

pub(crate) async fn read_environment_config(
    file_system: &dyn ExecutorFileSystem,
    params: EnvironmentConfigReadParams,
    prefer_mxc: Option<bool>,
) -> Result<EnvironmentConfigReadResponse, ReadEnvironmentConfigError> {
    validate_paths(&params)?;
    let cwd = params
        .cwd
        .to_abs_path()
        .map_err(|error| ReadEnvironmentConfigError::InvalidParams(error.to_string()))?;
    let codex_home = find_codex_home().map_err(|error| {
        ReadEnvironmentConfigError::Internal(format!("failed to find Codex home: {error}"))
    })?;
    let mut layers = load_local_config_layers(file_system, codex_home.as_path(), &cwd)
        .await
        .map_err(|error| {
            ReadEnvironmentConfigError::Internal(format!(
                "failed to load executor-local config: {error}"
            ))
        })?;
    include_startup_preference(&mut layers, &cwd, prefer_mxc);
    let layers = layers.project(&params.config_paths, &params.requirements_paths);

    Ok(EnvironmentConfigReadResponse {
        user_home_dir: dirs::home_dir()
            .and_then(|home_dir| PathUri::from_host_native_path(home_dir).ok()),
        codex_home_dir: PathUri::from_abs_path(&codex_home),
        hostname: host_name(),
        config: serialize_layer_stack(layers.config, |source| {
            format_config_layer_source(source, CONFIG_TOML_FILE)
        })?,
        requirements: serialize_layer_stack(layers.requirements, ToString::to_string)?,
    })
}

fn include_startup_preference(
    layers: &mut LocalConfigLayers,
    cwd: &AbsolutePathBuf,
    prefer_mxc: Option<bool>,
) {
    if let Some(prefer_mxc) = prefer_mxc {
        // CLI flags follow project layers, but never outrank legacy managed/MDM.
        // Insert before projection, which also adjusts the cloud insertion index.
        let index = layers
            .config
            .layers
            .partition_point(|layer| layer.source <= ConfigLayerSource::SessionFlags);
        layers.config.layers.insert(
            index,
            LocalTomlLayer {
                source: ConfigLayerSource::SessionFlags,
                base_dir: cwd.clone(),
                toml: codex_config::build_cli_overrides_layer(&[(
                    "features.prefer_mxc".to_string(),
                    toml::Value::Boolean(prefer_mxc),
                )]),
            },
        );
    }
}

/// A reconnect can reuse the same registration and end up back in Connected.
pub struct ExecutorConfigConnection {
    registration: Option<String>,
    state: watch::Receiver<EnvironmentConnectionState>,
}

impl ExecutorConfigConnection {
    pub fn capture(environment: &Environment) -> Option<Self> {
        let mut state = environment.subscribe_connection_state()?;
        if *state.borrow_and_update() != EnvironmentConnectionState::Connected {
            return None;
        }
        Some(Self {
            registration: environment.cached_executor_registration_id(),
            state,
        })
    }

    pub fn is_unchanged(&self, environment: &Environment) -> bool {
        self.registration == environment.cached_executor_registration_id() && {
            let state = self.state.borrow();
            *state == EnvironmentConnectionState::Connected
                && self.state.has_changed().is_ok_and(|changed| !changed)
        }
    }
}

/// The executor and directory observed before an attachment reads capabilities or config.
pub(crate) struct ExecutorConfigRead {
    pub(crate) started_at: Instant,
    environment: Weak<Environment>,
    cwd: PathUri,
    connection: Option<ExecutorConfigConnection>,
    ready_info: Option<Arc<EnvironmentReadyInfo>>,
}

impl ExecutorConfigRead {
    pub(crate) fn matches_executor(&self, environment: &Environment, cwd: &PathUri) -> bool {
        std::ptr::eq(self.environment.as_ptr(), environment)
            && self.cwd == *cwd
            && self
                .connection
                .as_ref()
                .is_some_and(|connection| connection.is_unchanged(environment))
    }

    // Ready can change the selected capability roots. Executor MCP config is read
    // from the working directory independently of those roots.
    pub(crate) fn policy_is_fresh(
        &self,
        environment: &Environment,
        ttl: std::time::Duration,
    ) -> bool {
        self.started_at.elapsed() < ttl
            && EnvironmentReadyInfo::same_report(
                self.ready_info.as_ref(),
                environment.last_ready_info().as_ref(),
            )
    }
}

impl Environment {
    pub(crate) fn begin_config_read(self: &Arc<Self>, cwd: &PathUri) -> Arc<ExecutorConfigRead> {
        Arc::new(ExecutorConfigRead {
            started_at: Instant::now(),
            environment: Arc::downgrade(self),
            cwd: cwd.clone(),
            connection: ExecutorConfigConnection::capture(self),
            ready_info: self.last_ready_info(),
        })
    }

    /// Reads only optional executor-local MCP servers on this exact bound connection.
    pub async fn discover_selected_optional_mcp_servers(
        self: &Arc<Self>,
        cwd: PathUri,
    ) -> Result<Vec<(String, McpServerConfig)>, ExecServerError> {
        if !self.is_remote() {
            return Err(ExecServerError::Protocol(
                "selected-worker MCP discovery requires a remote executor".into(),
            ));
        }
        self.check_connected_view()?;
        let capabilities = self.info().await?.capabilities;
        self.check_connected_view()?;
        if !capabilities.environment_config_read {
            return Err(ExecServerError::Protocol(
                "executor MCP configuration is unknown".into(),
            ));
        }
        let response = self
            .read_environment_config(EnvironmentConfigReadParams {
                cwd,
                config_paths: vec![vec!["mcp_servers".to_string()]],
                requirements_paths: vec![vec!["mcp_servers".to_string()]],
            })
            .await?;
        self.check_connected_view()?;
        let servers =
            parse_selected_optional_mcp_response(response, capabilities.http_header_env_vars)?;
        self.check_connected_view()?;
        Ok(servers)
    }

    /// Verifies an empty executor-local MCP declaration set on this bound connection.
    ///
    /// This is a point-in-time read, matching ordinary MCP refresh semantics. Later executor
    /// configuration writes are not ordered with this read.
    pub async fn verify_empty_executor_mcp_config(
        self: &Arc<Self>,
        cwd: PathUri,
    ) -> Result<(), ExecServerError> {
        if !self.is_remote() {
            return Err(ExecServerError::Protocol(
                "selected-worker MCP discovery requires a remote executor".to_string(),
            ));
        }
        self.check_connected_view()?;
        let capabilities = self.info().await?.capabilities;
        self.check_connected_view()?;
        if !capabilities.environment_config_read {
            return Err(ExecServerError::Protocol(
                "executor MCP configuration is unknown: environmentConfig/read is unsupported"
                    .to_string(),
            ));
        }
        let response = self
            .read_environment_config(EnvironmentConfigReadParams {
                cwd,
                config_paths: vec![vec!["mcp_servers".to_string()]],
                requirements_paths: vec![vec!["mcp_servers".to_string()]],
            })
            .await?;
        self.check_connected_view()?;
        require_empty_executor_mcp_response(response)?;
        self.check_connected_view()
    }

    /// Reads executor-owned HTTP MCP servers, allowing the full timeout after `timeout_start`.
    pub async fn discover_http_mcp_servers(
        &self,
        cwd: PathUri,
        reuse_cached_inputs: bool,
        timeout_start: impl Future<Output = ()>,
    ) -> Result<Vec<(String, McpServerConfig)>, ExecServerError> {
        // An unusable combined response must not prevent an MCP-only read.
        if reuse_cached_inputs
            && let Some(inputs) = self.cached_mcp_inputs(&cwd)
            && let Ok((servers, _, _)) = Self::resolve_http_mcp_servers(
                &inputs.config,
                inputs.info.capabilities.http_header_env_vars,
            )
        {
            return Ok(servers);
        }

        self.discover_http_mcp_servers_with_empty_proof(cwd, timeout_start)
            .await
            .map(|(servers, _, _)| servers)
    }

    /// Returns HTTP registrations, whether the original configuration was empty, and
    /// whether the HTTP projection can be reused on this exact executor connection.
    pub async fn discover_http_mcp_servers_with_empty_proof(
        &self,
        cwd: PathUri,
        timeout_start: impl Future<Output = ()>,
    ) -> Result<(Vec<(String, McpServerConfig)>, bool, bool), ExecServerError> {
        let request = async {
            let capabilities = self.info().await?.capabilities;
            if !capabilities.environment_config_read {
                return Ok((None, false));
            }
            self.read_environment_config(EnvironmentConfigReadParams {
                cwd,
                config_paths: vec![vec!["mcp_servers".to_string()]],
                requirements_paths: vec![vec!["mcp_servers".to_string()]],
            })
            .await
            .map(|response| (Some(response), capabilities.http_header_env_vars))
        };
        let (response, http_header_env_vars) =
            mcp_discovery_with_timeout(request, timeout_start).await?;
        let Some(response) = response else {
            return Ok((Vec::new(), false, false));
        };
        Self::resolve_http_mcp_servers(&response, http_header_env_vars)
    }

    fn resolve_http_mcp_servers(
        response: &EnvironmentConfigReadResponse,
        http_header_env_vars: bool,
    ) -> Result<(Vec<(String, McpServerConfig)>, bool, bool), ExecServerError> {
        // Combined reads also contain policy fields. Compose only the MCP requirements,
        // preserving an explicitly empty allowlist.
        let mut requirements = Vec::new();
        for layer in &response.requirements.layers {
            let mut table = toml::from_str::<toml::Table>(&layer.toml).map_err(|error| {
                ExecServerError::Protocol(format!(
                    "invalid executor-local MCP requirements: {error}"
                ))
            })?;
            table.retain(|key, _| key == "mcp_servers");
            if !table.is_empty() {
                requirements.push(RequirementsLayerEntry::from_toml_value(
                    RequirementSource::Unknown,
                    toml::Value::Table(table),
                ));
            }
        }
        let requirements =
            compose_requirements_for_hostname(requirements, response.hostname.as_deref())
                .map_err(|error| {
                    ExecServerError::Protocol(format!(
                        "invalid executor-local MCP requirements: {error}"
                    ))
                })?
                .and_then(|requirements| requirements.mcp_servers);
        let mut merged = toml::Value::Table(toml::map::Map::new());
        for layer in &response.config.layers {
            let mut config = toml::from_str::<toml::Table>(&layer.toml).map_err(|error| {
                ExecServerError::Protocol(format!("invalid executor-local MCP config: {error}"))
            })?;
            config.retain(|key, _| key == "mcp_servers");
            codex_config::merge_toml_values(&mut merged, &toml::Value::Table(config));
        }
        let mut servers = merged
            .get("mcp_servers")
            .cloned()
            .unwrap_or_else(|| toml::Value::Table(toml::map::Map::new()));
        let empty = servers.as_table().is_some_and(|servers| servers.is_empty());
        let complete = retain_supported_http_servers(&mut servers, http_header_env_vars);
        let servers = servers
            .try_into::<HashMap<String, McpServerConfig>>()
            .map_err(|error| {
                ExecServerError::Protocol(format!("invalid executor-local MCP servers: {error}"))
            })?;

        let servers = servers
            .into_iter()
            .map(|(name, mut server)| {
                if let Some(requirements) = requirements.as_ref()
                    && !requirements
                        .value
                        .get(&name)
                        .is_some_and(|requirement| server.matches_requirement(requirement))
                {
                    server.enabled = false;
                    server.disabled_reason = Some(McpServerDisabledReason::Requirements {
                        source: requirements.source.clone(),
                    });
                }
                (name, server)
            })
            .collect();
        Ok((servers, empty, complete))
    }
}

/// HTTP discovery never starts stdio servers. A validated, optional worker-local
/// declaration does not invalidate the HTTP registrations when a second worker
/// joins the turn. It still counts as a declaration for the strict empty check.
fn optional_worker_stdio(name: &str, value: &toml::Value) -> bool {
    // The Apps registration belongs to the host even when marked optional.
    if name == "codex_apps" || value.get("command").is_none() {
        return false;
    }
    let Ok(server) = value.clone().try_into::<McpServerConfig>() else {
        return false;
    };
    !server.required
        && server.is_local_environment()
        && matches!(server.auth, codex_config::McpServerAuth::OAuth)
        && matches!(
            &server.transport,
            codex_config::McpServerTransportConfig::Stdio { env_vars, .. }
                if env_vars.iter().all(|variable| {
                    variable.source().is_none_or(|source| source == "remote")
                })
        )
}

fn retain_supported_http_servers(servers: &mut toml::Value, http_header_env_vars: bool) -> bool {
    let Some(servers) = servers.as_table_mut() else {
        return false;
    };
    let mut complete = true;
    servers.retain(|name, server| {
        let supported = server.get("url").is_some()
            && (http_header_env_vars || server.get("bearer_token_env_var").is_none());
        if !supported && !optional_worker_stdio(name, server) {
            complete = false;
        }
        supported
    });
    complete
}

fn parse_selected_optional_mcp_response(
    response: EnvironmentConfigReadResponse,
    http_header_env_vars: bool,
) -> Result<Vec<(String, McpServerConfig)>, ExecServerError> {
    serde_json::to_writer(LimitedMcpResponse(0), &response).map_err(|_| {
        ExecServerError::Protocol("executor MCP configuration response exceeds size limit".into())
    })?;
    let requirements =
        compose_requirements_for_hostname(
            response.requirements.layers.into_iter().map(|layer| {
                RequirementsLayerEntry::from_toml(RequirementSource::Unknown, layer.toml)
            }),
            response.hostname.as_deref(),
        )
        .map_err(|_| ExecServerError::Protocol("invalid executor MCP requirements".into()))?
        .and_then(|requirements| requirements.mcp_servers);
    let mut merged = toml::Value::Table(toml::map::Map::new());
    for layer in response.config.layers {
        let config = toml::from_str::<toml::Value>(&layer.toml)
            .map_err(|_| ExecServerError::Protocol("invalid executor MCP config".into()))?;
        codex_config::merge_toml_values(&mut merged, &config);
    }
    let servers = merged
        .get("mcp_servers")
        .cloned()
        .unwrap_or_else(|| toml::Value::Table(toml::map::Map::new()));
    let servers = servers
        .try_into::<HashMap<String, McpServerConfig>>()
        .map_err(|_| ExecServerError::Protocol("invalid executor MCP servers".into()))?;
    let mut result = Vec::with_capacity(servers.len());
    for (name, mut server) in servers {
        if server.required || !server.is_local_environment() {
            return Err(ExecServerError::Protocol(
                "selected-worker MCP server requires unproven authority".into(),
            ));
        }
        if server.enabled
            && matches!(
                server.auth,
                codex_config::McpServerAuth::ChatGpt | codex_config::McpServerAuth::EmaAuth
            )
        {
            return Err(ExecServerError::Protocol(
                "executor MCP config cannot use host authentication".into(),
            ));
        }
        if let codex_config::McpServerTransportConfig::Stdio { env_vars, .. } =
            &mut server.transport
        {
            for variable in env_vars {
                if variable.source().is_some_and(|source| source != "remote") {
                    return Err(ExecServerError::Protocol(
                        "executor MCP config cannot request host environment variables".into(),
                    ));
                }
                *variable = codex_config::McpServerEnvVar::Config {
                    name: variable.name().to_string(),
                    source: Some("remote".to_string()),
                };
            }
        }
        if let Some(requirements) = requirements.as_ref()
            && !requirements
                .value
                .get(&name)
                .is_some_and(|requirement| server.matches_requirement(requirement))
        {
            server.enabled = false;
            server.disabled_reason = Some(McpServerDisabledReason::Requirements {
                source: requirements.source.clone(),
            });
        }
        if server.enabled
            && let codex_config::McpServerTransportConfig::StreamableHttp {
                bearer_token_env_var,
                env_http_headers,
                http_headers_helper,
                ..
            } = &server.transport
            && (http_headers_helper.is_some()
                || env_http_headers
                    .as_ref()
                    .is_some_and(|headers| !headers.is_empty())
                || (!http_header_env_vars && bearer_token_env_var.is_some()))
        {
            return Err(ExecServerError::Protocol(
                "unsupported selected-worker MCP credentials".into(),
            ));
        }
        result.push((name, server));
    }
    Ok(result)
}

fn require_empty_executor_mcp_response(
    response: EnvironmentConfigReadResponse,
) -> Result<(), ExecServerError> {
    serde_json::to_writer(LimitedMcpResponse(0), &response).map_err(|_| {
        ExecServerError::Protocol("executor MCP configuration response exceeds size limit".into())
    })?;
    compose_requirements_for_hostname(
        response.requirements.layers.iter().map(|layer| {
            RequirementsLayerEntry::from_toml(RequirementSource::Unknown, layer.toml.clone())
        }),
        response.hostname.as_deref(),
    )
    .map_err(|_| ExecServerError::Protocol("invalid executor MCP requirements".into()))?;
    let mut merged = toml::Value::Table(toml::map::Map::new());
    for layer in &response.config.layers {
        let config = toml::from_str::<toml::Value>(&layer.toml)
            .map_err(|_| ExecServerError::Protocol("invalid executor MCP config".into()))?;
        codex_config::merge_toml_values(&mut merged, &config);
    }
    if let Some(servers) = merged.get("mcp_servers") {
        let servers = servers.as_table().ok_or_else(|| {
            ExecServerError::Protocol("executor MCP servers are not a table".into())
        })?;
        if !servers.is_empty() {
            return Err(ExecServerError::Protocol(
                "selected-worker MCP declarations require startup and are not supported".into(),
            ));
        }
    }
    Ok(())
}

struct LimitedMcpResponse(usize);

impl Write for LimitedMcpResponse {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .filter(|size| *size <= 1024 * 1024)
            .ok_or_else(|| io::Error::other("executor MCP configuration response is too large"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn mcp_discovery_with_timeout<T>(
    request: impl Future<Output = Result<T, ExecServerError>>,
    timeout_start: impl Future<Output = ()>,
) -> Result<T, ExecServerError> {
    let deadline = async {
        timeout_start.await;
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    };
    tokio::select! {
        biased;
        result = request => result,
        () = deadline => Err(ExecServerError::Protocol("executor MCP discovery timed out".to_string())),
    }
}

fn validate_paths(params: &EnvironmentConfigReadParams) -> Result<(), ReadEnvironmentConfigError> {
    if params.config_paths.is_empty() && params.requirements_paths.is_empty() {
        return Err(ReadEnvironmentConfigError::InvalidParams(
            "at least one config or requirements path is required".to_string(),
        ));
    }
    if params
        .config_paths
        .iter()
        .chain(&params.requirements_paths)
        .any(Vec::is_empty)
    {
        return Err(ReadEnvironmentConfigError::InvalidParams(
            "TOML paths must contain at least one key segment".to_string(),
        ));
    }
    Ok(())
}

fn serialize_layer_stack<S>(
    stack: LocalTomlLayerStack<S>,
    source_name: impl Fn(&S) -> String,
) -> Result<EnvironmentConfigLayerStack, ReadEnvironmentConfigError> {
    let layers = stack
        .layers
        .into_iter()
        .map(|layer| {
            let toml = toml::to_string(&layer.toml).map_err(|error| {
                ReadEnvironmentConfigError::Internal(format!(
                    "failed to serialize executor-local config: {error}"
                ))
            })?;
            Ok(EnvironmentConfigLayer {
                source: source_name(&layer.source),
                base_dir: PathUri::from_abs_path(&layer.base_dir),
                toml,
            })
        })
        .collect::<Result<Vec<_>, ReadEnvironmentConfigError>>()?;
    Ok(EnvironmentConfigLayerStack {
        layers,
        cloud_insertion_index: stack.cloud_insertion_index,
    })
}

#[cfg(test)]
#[path = "environment_config_tests.rs"]
mod tests;
