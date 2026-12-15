//! Separate Desktop's complete session registration from ordinary warm-resume overrides.

use super::*;
use codex_core::config::DesktopMcpUpdate;

/// A validated replacement and the ordinary overrides that still need rejoin checks.
pub(super) struct Prepared {
    pub(super) thread: Arc<CodexThread>,
    pub(super) update: DesktopMcpUpdate,
    pub(super) resolved: Config,
    pub(super) remaining: ThreadResumeParams,
    /// A partial restriction needs the loaded registration and cannot survive a cold restart.
    pub(super) partial: bool,
}

pub(super) fn parent_owned(thread: &CodexThread, snapshot: &ThreadConfigSnapshot) -> bool {
    snapshot.parent_thread_id.is_some()
        || !can_accept_direct_input(thread.multi_agent_version(), &snapshot.session_source)
}

pub(super) fn requested(params: &ThreadResumeParams) -> bool {
    params.config.as_ref().is_some_and(|config| {
        config.contains_key("mcp_servers.codex_app")
            || config
                .keys()
                .any(|key| key.starts_with("mcp_servers.codex_app."))
            || config
                .get("mcp_servers")
                .and_then(|servers| servers.get("codex_app"))
                .is_some()
    })
}

fn extract(params: &mut ThreadResumeParams) -> Result<serde_json::Value, JSONRPCErrorError> {
    let invalid = || invalid_request("supply one complete mcp_servers.codex_app registration");
    let config = params.config.as_mut().ok_or_else(invalid)?;
    let mut value = config.remove("mcp_servers.codex_app");
    if let Some(servers) = config
        .get_mut("mcp_servers")
        .and_then(serde_json::Value::as_object_mut)
    {
        if let Some(nested) = servers.remove("codex_app")
            && value.replace(nested).is_some()
        {
            return Err(invalid());
        }
        if servers.is_empty() {
            config.remove("mcp_servers");
        }
    }
    for key in ["enabled", "enabled_tools"] {
        if let Some(field) = config.remove(&format!("mcp_servers.codex_app.{key}")) {
            if value.is_some() {
                return Err(invalid());
            }
            value = Some(serde_json::json!({(key): field}));
        }
    }
    if config
        .keys()
        .any(|key| key.starts_with("mcp_servers.codex_app."))
    {
        return Err(invalid());
    }
    if config.is_empty() {
        params.config = None;
    }
    value.ok_or_else(invalid)
}

impl ThreadRequestProcessor {
    pub(super) async fn warn_parent_owned_desktop_mcp(
        &self,
        request_id: &ConnectionRequestId,
        thread_id: ThreadId,
    ) {
        self.outgoing.send_server_notification_to_connections(
            &[request_id.connection_id],
            ServerNotification::Warning(codex_app_server_protocol::WarningNotification {
                thread_id: Some(thread_id.to_string()),
                message: "Desktop MCP was not changed on this child. Its parent owns the MCP configuration.".to_owned(),
            }),
        ).await;
    }

    pub(super) async fn prepare_desktop_mcp(
        &self,
        params: &ThreadResumeParams,
        thread: &Arc<CodexThread>,
        cwd: &std::path::Path,
    ) -> Result<Option<Box<Prepared>>, JSONRPCErrorError> {
        if !requested(params) {
            return Ok(None);
        }
        let process =
            codex_config::build_cli_overrides_layer(&self.config_manager.current_cli_overrides());
        if process
            .get("mcp_servers")
            .and_then(|servers| servers.get(DesktopMcpUpdate::SERVER))
            .is_some()
        {
            return Err(invalid_request(
                "Desktop MCP is configured by the server process",
            ));
        }
        let mut remaining = params.clone();
        let registration = extract(&mut remaining)?;
        let partial = registration.get("url").is_none();
        let update = DesktopMcpUpdate::prepare(
            thread.config().await,
            thread.thread_settings_snapshot().await,
            codex_utils_json_to_toml::json_to_toml(registration),
        )
        .map_err(invalid_request)?;
        // Use the same resolver as mcpServerStatus/list, outside the resume permit.
        // Config diagnostics can include a session authorization header.
        let resolved = self
            .config_manager
            .load_latest_config_with_session_layers(update.session_layers(), cwd)
            .await
            .map_err(|_| invalid_request("could not validate Desktop MCP session configuration"))?;
        Ok(Some(Box::new(Prepared {
            thread: Arc::clone(thread),
            update,
            resolved,
            remaining,
            partial,
        })))
    }
}
