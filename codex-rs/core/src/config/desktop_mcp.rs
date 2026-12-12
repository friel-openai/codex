//! A warm resume may replace Desktop's session-local MCP registration, not
//! arbitrary server commands, other configuration sources, or thread policy.

use super::Config;
use codex_config::AppToolApproval;
use codex_config::ConfigLayerSource;
use codex_config::ConfigLayerStack;
use codex_config::McpServerConfig;
use codex_config::McpServerTransportConfig;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use std::sync::Arc;
use toml::Value;

const INVALID: &str = "invalid Desktop MCP registration; expected a loopback HTTP /mcp endpoint or codex-desktop://<uuid> on Unix, bearer authorization, explicit tool list, and prompt approval";
const POLICY: &str = "Desktop MCP registration conflicts with existing configuration or policy";

/// The live owner and settings must still match after the host reloads current
/// requirements. Do not derive Debug: the session layer contains authorization.
pub struct DesktopMcpUpdate {
    pub(crate) owner: Arc<Config>,
    pub(crate) settings: ThreadSettingsSnapshot,
    pub(crate) next: Arc<Config>,
}

impl DesktopMcpUpdate {
    pub const SERVER: &str = "codex_app";

    /// Keep all errors independent of the input, including TOML deserialization errors.
    pub fn prepare(
        owner: Arc<Config>,
        settings: ThreadSettingsSnapshot,
        mut value: Value,
    ) -> Result<Self, &'static str> {
        let previous = session_registration(&owner)?;
        let table = value.as_table().ok_or(INVALID)?;
        if table.len() == 1 && table.get("enabled").and_then(Value::as_bool) == Some(false) {
            let Some(mut previous) = previous else {
                return Ok(Self {
                    next: Arc::clone(&owner),
                    owner,
                    settings,
                });
            };
            let table = previous.as_table_mut().ok_or(INVALID)?;
            table.insert("enabled".into(), Value::Boolean(false));
            table.remove("http_headers");
            table.insert("enabled_tools".into(), Value::Array(Vec::new()));
            value = previous;
        } else if table.len() == 1
            && let Some(tools) = table.get("enabled_tools")
        {
            let mut previous = previous.ok_or(INVALID)?;
            let current = previous
                .get("enabled_tools")
                .and_then(Value::as_array)
                .ok_or(INVALID)?;
            if !tools
                .as_array()
                .is_some_and(|tools| tools.iter().all(|tool| current.contains(tool)))
            {
                return Err(INVALID);
            }
            previous
                .as_table_mut()
                .ok_or(INVALID)?
                .insert("enabled_tools".into(), tools.clone());
            value = previous;
        }
        let desired = desktop_registration(&value)?;
        let mut next = owner.as_ref().clone();
        next.config_layer_stack = next
            .config_layer_stack
            .with_session_mcp_server(Self::SERVER, value)
            .map_err(|_| POLICY)?;
        let mut servers = next.mcp_servers.get().clone();
        servers.insert(Self::SERVER.to_owned(), desired.clone());
        next.mcp_servers.set(servers).map_err(|_| POLICY)?;
        if next.mcp_servers.get().get(Self::SERVER) != Some(&desired) {
            return Err(POLICY);
        }
        Ok(Self {
            owner,
            settings,
            next: Arc::new(next),
        })
    }

    /// Status and subsequent config reloads rebuild from these same retained layers.
    pub fn session_layers(&self) -> &ConfigLayerStack {
        &self.next.config_layer_stack
    }

    pub(crate) fn validate_reload(&self, resolved: &Config) -> Result<(), &'static str> {
        session_registration(resolved)?;
        if resolved.mcp_servers.get().get(Self::SERVER)
            != self.next.mcp_servers.get().get(Self::SERVER)
        {
            return Err(POLICY);
        }
        Ok(())
    }
}

fn session_registration(config: &Config) -> Result<Option<Value>, &'static str> {
    let mut value = None;
    for layer in config.config_layer_stack.layers_low_to_high() {
        let Some(server) = layer
            .config
            .get("mcp_servers")
            .and_then(|servers| servers.get(DesktopMcpUpdate::SERVER))
        else {
            continue;
        };
        if layer.name != ConfigLayerSource::SessionFlags || value.is_some() {
            return Err(POLICY);
        }
        value = Some(server.clone());
    }
    let registered = value.as_ref().map(desktop_registration).transpose()?;
    if registered.as_ref() != config.mcp_servers.get().get(DesktopMcpUpdate::SERVER) {
        return Err(POLICY);
    }
    Ok(value)
}

fn desktop_registration(value: &Value) -> Result<McpServerConfig, &'static str> {
    if !value.as_table().is_some_and(|table| {
        table.keys().all(|key| {
            matches!(
                key.as_str(),
                "url"
                    | "http_headers"
                    | "enabled"
                    | "enabled_tools"
                    | "omit_tools_from"
                    | "default_tools_approval_mode"
                    | "startup_timeout_sec"
                    | "tool_timeout_sec"
            )
        })
    }) {
        return Err(INVALID);
    }
    let server: McpServerConfig = value.clone().try_into().map_err(|_| INVALID)?;
    let McpServerTransportConfig::StreamableHttp {
        url, http_headers, ..
    } = &server.transport
    else {
        return Err(INVALID);
    };
    if !server.is_local_environment()
        || !valid_desktop_endpoint(url)
        || server.default_tools_approval_mode != Some(AppToolApproval::Prompt)
        || server.enabled_tools.is_none()
    {
        return Err(INVALID);
    }
    match http_headers {
        None if !server.enabled => {}
        Some(headers)
            if headers.len() == 1
                && headers.iter().any(|(name, value)| {
                    name.eq_ignore_ascii_case("authorization")
                        && value.strip_prefix("Bearer ").is_some_and(|token| {
                            !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic())
                        })
                }) => {}
        _ => return Err(INVALID),
    }
    Ok(server)
}

fn valid_desktop_endpoint(url: &str) -> bool {
    // Match the literal prefix used by codex-mcp before URL normalization.
    #[cfg(unix)]
    if let Some(id) = url.strip_prefix("codex-desktop://") {
        return uuid::Uuid::parse_str(id).is_ok();
    }
    let Ok(endpoint) = url::Url::parse(url) else {
        return false;
    };
    let loopback = match endpoint.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    endpoint.scheme() == "http"
        && loopback
        && endpoint.port().is_some_and(|port| port != 0)
        && endpoint.username().is_empty()
        && endpoint.password().is_none()
        && endpoint.path() == "/mcp"
        && endpoint.query().is_none()
        && endpoint.fragment().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_mcp_rejects_other_transports_credentials_and_approval_bypasses() {
        let server = toml::toml! {
            url = "http://127.0.0.1:8123/mcp"
            enabled_tools = []
            default_tools_approval_mode = "prompt"
            http_headers.Authorization = "Bearer test-only"
        };
        let parsed = desktop_registration(&Value::Table(server.clone())).unwrap();
        assert_eq!(parsed.enabled_tools, Some(Vec::new()));
        for url in [
            "http://example.org:8123/mcp",
            "http://user@127.0.0.1:8123/mcp",
            "codex-desktop://unsupported",
            "codex-desktop://01234567-89ab-cdef-0123-456789abcdef/mcp",
            "codex-desktop://01234567-89ab-cdef-0123-456789abcdef?socket=/tmp/other",
        ] {
            let mut rejected = server.clone();
            rejected.insert("url".into(), Value::String(url.into()));
            assert!(
                matches!(desktop_registration(&Value::Table(rejected)), Err(INVALID)),
                "{url}"
            );
        }
        let mut socket = server.clone();
        socket.insert(
            "url".into(),
            Value::String("codex-desktop://01234567-89ab-cdef-0123-456789abcdef".into()),
        );
        assert_eq!(
            desktop_registration(&Value::Table(socket.clone())).is_ok(),
            cfg!(unix)
        );
        for server in [server, socket] {
            for (key, value) in [
                ("command", "helper"),
                ("http_headers_helper", "helper"),
                ("bearer_token_env_var", "OTHER_TOKEN"),
                ("environment_id", "remote"),
                ("default_tools_approval_mode", "approve"),
            ] {
                let mut rejected = server.clone();
                rejected.insert(key.into(), Value::String(value.into()));
                assert!(
                    matches!(desktop_registration(&Value::Table(rejected)), Err(INVALID)),
                    "{key}"
                );
            }
            for key in ["enabled_tools", "http_headers"] {
                let mut missing = server.clone();
                missing.remove(key);
                assert!(
                    matches!(desktop_registration(&Value::Table(missing)), Err(INVALID)),
                    "missing {key}"
                );
            }
            let mut rejected = Value::Table(server);
            rejected["http_headers"]["Authorization"] = Value::String("Basic test-only".into());
            assert!(matches!(desktop_registration(&rejected), Err(INVALID)));
        }
    }
}
