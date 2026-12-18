//! Read-only connection state; observing a server must not start it.

use std::collections::HashMap;

use codex_config::types::OAuthCredentialsStoreMode;
use codex_protocol::mcp::McpServerConnectionStatus;

use super::McpConnectionSet;
use crate::McpServerKey;

impl McpConnectionSet {
    pub(crate) fn has_failed_startup_for_retry(&self) -> bool {
        self.servers.values().any(|view| {
            let Some(client) = view.connection.async_client() else {
                return false;
            };
            // Apps manages its own reconnects. Leave pending handshakes alone.
            client.startup_reconnect.is_none()
                && !client.cancel_token.is_cancelled()
                && matches!(
                    client.client.peek(),
                    Some(Err(error @ super::StartupOutcomeError::Failed { .. }))
                        if !error.is_authentication_required()
                )
        })
    }

    /// Reads readiness without starting deferred clients or consulting the OAuth store.
    pub(crate) async fn has_reusable_status_catalog(
        &self,
        key: &McpServerKey,
        requested_store: OAuthCredentialsStoreMode,
    ) -> bool {
        let Some(view) = self.servers.get(key) else {
            return false;
        };
        let connection = &view.connection;
        connection
            .connection_identity()
            .as_ref()
            .is_some_and(|identity| identity.has_fixed_status_credentials(requested_store))
            && connection.connection_status().await == McpServerConnectionStatus::Connected
    }

    pub(crate) async fn connection_statuses(
        &self,
    ) -> HashMap<McpServerKey, McpServerConnectionStatus> {
        use McpServerConnectionStatus as Status;

        let mut statuses = self
            .disabled_servers
            .iter()
            .map(|name| (name.clone(), Status::Disabled))
            .collect::<HashMap<_, _>>();
        for (name, view) in &self.servers {
            let connection = &view.connection;
            let status = if view.startup_is_dormant() && !connection.is_connection_cancelled() {
                Status::NotStarted
            } else {
                connection.connection_status().await
            };
            statuses.insert(name.to_owned(), status);
        }
        statuses
    }
}
