use codex_config::AppToolApproval;
use codex_config::McpServerConfig;
use codex_config::McpServerTransportConfig;

/// Check the resolved Desktop registration before reattachment or discovery.
/// A disabled registration may have had its session credential removed.
pub fn valid_desktop_registration(server: &McpServerConfig) -> bool {
    let McpServerTransportConfig::StreamableHttp {
        url,
        http_headers,
        bearer_token_env_var: None,
        env_http_headers: None,
        http_headers_helper: None,
        http_headers_helper_env_vars: None,
    } = &server.transport
    else {
        return false;
    };
    if !server.is_local_environment()
        || !valid_desktop_endpoint(url)
        || server.default_tools_approval_mode != Some(AppToolApproval::Prompt)
        || server.enabled_tools.is_none()
        || !server.tools.is_empty()
        || server.auth != Default::default()
        || server.oauth.is_some()
        || server.oauth_resource.is_some()
        || server.scopes.is_some()
    {
        return false;
    }
    let Some(headers) = http_headers else {
        return !server.enabled;
    };
    headers.len() == 1
        && headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("authorization")
                && value.strip_prefix("Bearer ").is_some_and(|token| {
                    !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic())
                })
        })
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
