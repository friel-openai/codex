//! Thread MCP runtime projection and publication.
//!
//! This module owns the small correctness boundary between immutable session
//! inputs and the mutable [`codex_mcp::McpRuntime`]. Background scheduling
//! belongs elsewhere.

use super::session::SessionConfiguration;
use super::*;
use crate::mcp::McpRuntimeProjection;
use codex_config::McpServerDisabledReason;
use codex_config::McpServerTransportConfig;
use codex_file_system::WindowsSandboxSelection;
use codex_mcp::CODEX_APPS_MCP_SERVER_NAME;
use codex_mcp::ElicitationReviewerHandle;
use codex_mcp::McpServerKey;
use codex_mcp::McpServerRegistration;
use codex_mcp::McpStartupPolicy;
use codex_mcp::PreparedMcpCall;
use codex_mcp::ToolInfo;
use codex_otel::auth_storage::AuthStorageOriginator;

pub(super) struct McpDesiredState {
    model: String,
    /// An explicit MCP reload also revalidates workers admitted in the current turn.
    pub(super) reload_admitted_workers: bool,
    pub(super) config: Arc<Config>,
    pub(super) auth: Option<CodexAuth>,
    pub(super) submit_id: String,
    pub(super) originator: String,
    pub(super) session_source: SessionSource,
    pub(super) environments: TurnEnvironmentSnapshot,
    pub(super) local_process_cwd: PathBuf,
    pub(super) disabled_plugin_ids: Vec<String>,
}

struct ExecutorMcpServers<'a> {
    environment_id: &'a str,
    servers: Vec<(String, McpServerConfig)>,
    bound: Option<Arc<codex_exec_server::Environment>>,
    empty: bool,
    complete: bool,
}

#[cfg(test)]
mod publication_tests {
    use super::PendingExecutorMcpPublication;
    use codex_protocol::protocol::EnvironmentConfigState;
    use codex_protocol::protocol::TurnEnvironmentSelection;
    use codex_utils_absolute_path::AbsolutePathBuf;
    use codex_utils_path_uri::PathUri;
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn abandoned_executor_publication_revokes_dispatch_and_recovery() {
        let dispatch = Arc::new(codex_exec_server::DispatchAdmission::new());
        let revoked = CancellationToken::new();
        let recovery =
            crate::environment_selection::InitialTurnEnvironmentRecovery::pending_for_test(
                TurnEnvironmentSelection {
                    environment_id: "worker".into(),
                    cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().unwrap()),
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::FromThread,
                    selected_capability_roots: Default::default(),
                },
                revoked.clone(),
            );
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn({
            let dispatch = Arc::clone(&dispatch);
            async move {
                let (session, _) = crate::session::tests::make_session_and_context().await;
                let _guard = PendingExecutorMcpPublication {
                    session: &session,
                    owner: None,
                    dispatch,
                    recoveries: vec![recovery],
                    completed: false,
                };
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            }
        });
        started_rx.await.unwrap();
        task.abort();
        let _ = task.await;
        assert!(dispatch.is_revoked());
        assert!(revoked.is_cancelled());
    }
}

/// Distinguishes a revoked worker that can be retried from a failed publication.
pub(super) enum McpPublishOutcome {
    Published,
    Revoked,
    NotPublished,
}

/// Revokes a recovered executor if its MCP publication is abandoned before validation.
struct PendingExecutorMcpPublication<'a> {
    session: &'a Session,
    owner: Option<&'a AuthOwner>,
    dispatch: Arc<codex_exec_server::DispatchAdmission>,
    recoveries: Vec<Arc<crate::environment_selection::InitialTurnEnvironmentRecovery>>,
    completed: bool,
}

impl Drop for PendingExecutorMcpPublication<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.dispatch.revoke();
            self.session.revoke_unpublished_workers(
                &self.recoveries,
                self.owner,
                /*interrupted*/ true,
            );
        }
    }
}

impl Session {
    /// Cancellation can strand a committed verification between the tool call
    /// and the next step. Revoke the view before allowing fresh discovery, never
    /// the other way around. A rejected view cannot be reset a second time.
    fn revoke_unpublished_workers(
        &self,
        recoveries: &[Arc<crate::environment_selection::InitialTurnEnvironmentRecovery>],
        owner: Option<&AuthOwner>,
        interrupted: bool,
    ) {
        // Prewarm can be publishing the same inventory the foreground step
        // just rejected. Retire the whole publication, not the right to
        // reverify its workers. Each admission is checked independently.
        let current_owner = owner.is_some_and(AuthOwner::is_current);
        let inventory_retry = current_owner
            && recoveries
                .iter()
                .any(|recovery| recovery.retired_for_retry())
            && self.mcp_refresh.permits_inventory_retry();
        let retry = inventory_retry
            || (current_owner && self.mcp_refresh.permits_worker_retry(interrupted));
        let block_recheck = !inventory_retry && self.mcp_refresh.blocks_workspace_recheck();
        for recovery in recoveries {
            if block_recheck {
                recovery.revoke_authority();
            } else if retry {
                self.services
                    .turn_environments
                    .revoke_failed_discovery(recovery);
            } else {
                recovery.revoke();
            }
        }
    }

    pub(super) fn mcp_inputs_differ(
        &self,
        current: &SessionConfiguration,
        next: &SessionConfiguration,
    ) -> bool {
        current.cwd() != next.cwd()
            || current.runtime_workspace_roots != next.runtime_workspace_roots
            || current.step_settings.approval_policy.value()
                != next.step_settings.approval_policy.value()
            || current.permission_profile() != next.permission_profile()
            || current.windows_sandbox_level != next.windows_sandbox_level
    }

    /// Waits on this session's refreshed server before tool execution is admitted.
    pub(crate) async fn wait_for_mcp_server(self: &Arc<Self>, server: &McpServerKey) {
        self.refresh_mcp_if_dirty().await;
        self.services
            .mcp_runtime
            .wait_for_server_startup(server)
            .await;
    }

    /// Captures this session's current MCP client and catalog for one tool call.
    pub(crate) async fn prepare_mcp_call(
        self: &Arc<Self>,
        advertised_tool: &ToolInfo,
    ) -> anyhow::Result<PreparedMcpCall> {
        self.refresh_mcp_if_dirty().await;
        // Apps refreshes fetch tools outside the MCP runtime lock. Wait for any
        // in-flight refresh before capturing the catalog for this call.
        if advertised_tool.server_name() == CODEX_APPS_MCP_SERVER_NAME {
            self.wait_for_apps_tool_refresh().await;
        }
        self.services
            .mcp_runtime
            .prepare_call(advertised_tool)
            .await
    }

    pub(super) async fn latest_mcp_desired_state(
        &self,
        auth: Option<CodexAuth>,
        environments: TurnEnvironmentSnapshot,
    ) -> McpDesiredState {
        let (session_configuration, disabled_plugin_ids) = {
            let state = self.state.lock().await;
            (
                state.session_configuration.clone(),
                state.active_disabled_plugin_ids.clone(),
            )
        };
        let config =
            Self::build_per_turn_config(&session_configuration, environments.local_selection());
        let settings = &session_configuration.step_settings;
        let local_process_cwd = config.cwd.to_path_buf();

        McpDesiredState {
            model: settings.collaboration_mode.model().to_owned(),
            reload_admitted_workers: false,
            config: Arc::new(config),
            auth,
            submit_id: self.next_internal_sub_id(),
            originator: session_configuration.originator,
            session_source: session_configuration.session_source,
            environments,
            local_process_cwd,
            disabled_plugin_ids,
        }
    }

    pub(super) async fn install_initial_mcp_runtime(
        self: &Arc<Self>,
        session_configuration: &SessionConfiguration,
        auth: Option<CodexAuth>,
        mcp_projection: McpRuntimeProjection,
        resolved_environments: &TurnEnvironmentSnapshot,
    ) -> anyhow::Result<()> {
        let config = Self::build_per_turn_config(
            session_configuration,
            resolved_environments.local_selection(),
        );
        let settings = &session_configuration.step_settings;
        let local_process_cwd = config.cwd.to_path_buf();
        let desired = McpDesiredState {
            model: settings.collaboration_mode.model().to_owned(),
            reload_admitted_workers: false,
            config: Arc::new(config),
            auth,
            submit_id: INITIAL_SUBMIT_ID.to_owned(),
            originator: session_configuration.originator.clone(),
            session_source: session_configuration.session_source.clone(),
            environments: resolved_environments.clone(),
            local_process_cwd,
            disabled_plugin_ids: session_configuration.disabled_plugin_ids.clone(),
        };
        self.publish_mcp_runtime(
            &desired,
            std::future::ready(mcp_projection).boxed(),
            Some(self.mcp_elicitation_reviewer()),
            codex_mcp::McpConnectionPoolMode::Reuse,
        )
        .instrument(info_span!(
            "session_init.mcp_manager_init",
            otel.name = "session_init.mcp_manager_init",
        ))
        .await;

        self.services.mcp_runtime.validate_required_servers().await
    }

    pub(super) fn revoke_executor_discovery(
        &self,
        recovery: &Arc<crate::environment_selection::InitialTurnEnvironmentRecovery>,
        owner: &AuthOwner,
    ) {
        // An account switch can close the socket holding this discovery. Do
        // not mistake that disconnect for a retryable worker failure.
        if self.mcp_refresh.permits_worker_retry(/*interrupted*/ true) && owner.is_current() {
            self.services
                .turn_environments
                .revoke_failed_discovery(recovery);
        } else {
            recovery.revoke();
        }
    }

    /// Adds effective executor-owned configuration from this exact thread snapshot.
    pub(super) fn project_selected_environment_mcp_servers<'a>(
        &'a self,
        config: &'a Config,
        environments: &'a TurnEnvironmentSnapshot,
        reload_admitted_workers: bool,
        projection_future: BoxFuture<'a, McpRuntimeProjection>,
    ) -> BoxFuture<'a, Option<McpRuntimeProjection>> {
        Box::pin(async move {
            let owner = self.services.auth_manager.auth_owner();
            let skip_executor_discovery = self.isolation
                != codex_extension_api::SessionIsolation::Inherit
                || self
                    .services
                    .mcp_thread_init
                    .get::<crate::mcp::McpServersDisabled>()
                    .is_some();

            let mut catalog = None;
            let has_late_recovery = environments.turn_environments().any(|selected| {
                selected.initial_recovery.as_ref().is_some_and(|recovery| {
                    recovery.requires_empty_mcp() && recovery.reuse_unrelated_mcp_pending()
                })
            });
            let (mut projection, discovered) = if skip_executor_discovery || has_late_recovery {
                (projection_future.await, Vec::new())
            } else {
                // Start ordinary discovery concurrently, without charging the host's
                // projection time against the executor's discovery timeout.
                let projection_done = tokio::sync::Notify::new();
                let timeout_start_future = projection_done.notified().shared();
                tokio::join!(
                    projection_future.inspect(|_| projection_done.notify_one()),
                    self.discover_selected_environment_mcp_servers(
                        environments,
                        &owner,
                        reload_admitted_workers,
                        timeout_start_future
                    )
                )
            };
            let mut discovered: std::collections::HashMap<_, _> = discovered
                .into_iter()
                .map(|entry| (entry.environment_id, entry))
                .collect();
            for selected in environments.turn_environments() {
                let environment = selected.environment();
                if !environment.is_remote() {
                    continue;
                }

                if let Some(recovery) = selected
                    .initial_recovery
                    .as_ref()
                    .filter(|recovery| recovery.requires_empty_mcp())
                {
                    let environment_id = &selected.selection.environment_id;
                    let known_empty = !config
                        .features
                        .enabled(Feature::ExecutorCapabilityDiscoveryV2)
                        && self.services.mcp_manager.unchanged_by_rootless_executor(
                            &self.services.thread_extension_data,
                            &projection.config,
                        )
                        && environment.has_static_empty_capability_roots()
                        && environments.selected_capability_roots().is_empty()
                        && environments.turn_environments().all(|selected| {
                            selected
                                .config_origin
                                .selected_capability_roots(
                                    selected.environment(),
                                    selected.config(),
                                )
                                .is_empty()
                        })
                        && !projection
                            .config
                            .mcp_server_catalog
                            .has_registration_for_environment(environment_id);
                    if !known_empty {
                        recovery.revoke();
                        return None;
                    }
                }
                if let Some(recovery) = selected.initial_recovery.as_ref().filter(|recovery| {
                    recovery.requires_empty_mcp()
                        && (recovery.reuse_unrelated_mcp_pending() || reload_admitted_workers)
                }) {
                    let environment_id = &selected.selection.environment_id;
                    let deadline = tokio::time::Instant::now()
                        + crate::environment_selection::ON_DEMAND_SECONDARY_DISCOVERY_BUDGET;
                    let Some(servers) =
                        crate::environment_selection::read_optional_mcp_retaining_permit(
                            Arc::clone(environment),
                            selected.cwd().clone(),
                            recovery.cancellation(),
                            deadline,
                        )
                        .await
                    else {
                        self.revoke_executor_discovery(recovery, &owner);
                        return None;
                    };
                    if servers.iter().all(|(_, server)| !server.enabled) {
                        projection
                            .empty_executor_configs
                            .insert(environment_id.clone(), Arc::clone(environment));
                    }
                    let mut registrations = Vec::new();
                    for (name, mut server) in servers {
                        if !server.enabled {
                            continue;
                        }
                        if name == CODEX_APPS_MCP_SERVER_NAME {
                            recovery.revoke();
                            return None;
                        }
                        server.environment_id = environment_id.clone();
                        if let McpServerTransportConfig::Stdio { cwd, .. } = &mut server.transport {
                            let resolved = match cwd.as_ref() {
                                Some(cwd) => cwd.resolve_against(
                                    selected.cwd(),
                                    selected.user_home_dir.as_ref(),
                                ),
                                None => Ok(selected.cwd().clone()),
                            };
                            let Ok(resolved) = resolved else {
                                recovery.revoke();
                                return None;
                            };
                            *cwd = Some(resolved.into());
                        }
                        if let Some(requirements) = config
                            .config_layer_stack
                            .requirements()
                            .mcp_servers
                            .as_ref()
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
                        let registration =
                            McpServerRegistration::from_executor_config(name, server);
                        catalog
                            .get_or_insert_with(|| {
                                projection.config.mcp_server_catalog.to_builder()
                            })
                            .register(registration.clone());
                        registrations.push(registration);
                    }
                    projection.executor_configs.insert(
                        environment_id.clone(),
                        (Arc::clone(environment), registrations),
                    );
                    continue;
                }

                if skip_executor_discovery {
                    continue;
                }

                // Refreshing for another worker must not wait on this worker. Reuse
                // only proof tied to the same selection and still-connected transport,
                // reapplying current host requirements below. Never use a registry fallback.
                let admitted = selected.initial_recovery.as_ref().filter(|recovery| {
                    !reload_admitted_workers && !recovery.reuse_unrelated_mcp_pending()
                });
                if has_late_recovery || admitted.is_some() {
                    if let Some((evidence, mut registrations)) = self
                        .services
                        .mcp_runtime
                        .published_executor_config(&selected.selection, environment)
                    {
                        for registration in &mut registrations {
                            if let Some(requirements) = config
                                .config_layer_stack
                                .requirements()
                                .mcp_servers
                                .as_ref()
                            {
                                let requirement = requirements.value.get(registration.name());
                                registration
                                    .apply_requirement(requirement, requirements.source.clone());
                            }
                            catalog
                                .get_or_insert_with(|| {
                                    projection.config.mcp_server_catalog.to_builder()
                                })
                                .register(registration.clone());
                        }
                        projection.executor_configs.insert(
                            selected.selection.environment_id.clone(),
                            (evidence, registrations),
                        );
                        continue;
                    }
                    let Some(evidence) = self
                        .services
                        .mcp_runtime
                        .published_empty_executor_config(&selected.selection, environment)
                    else {
                        if let Some(recovery) = admitted {
                            recovery.revoke();
                            return None;
                        }
                        for recovered in environments.turn_environments().filter_map(|selected| {
                            selected
                                .initial_recovery
                                .as_ref()
                                .filter(|recovery| recovery.requires_empty_mcp())
                        }) {
                            recovered.revoke();
                        }
                        return None;
                    };
                    projection
                        .empty_executor_configs
                        .insert(selected.selection.environment_id.clone(), evidence);
                    continue;
                }

                let environment_id = &selected.selection.environment_id;
                let Some(ExecutorMcpServers {
                    servers,
                    bound: proof,
                    empty,
                    mut complete,
                    ..
                }) = discovered.remove(environment_id.as_str())
                else {
                    if let Some(recovery) = &selected.initial_recovery {
                        recovery.revoke();
                        return None;
                    }
                    continue;
                };
                if empty
                    && let Some(bound) = proof.as_ref()
                    && bound.check_connected_view().is_ok()
                {
                    projection
                        .empty_executor_configs
                        .insert(environment_id.clone(), Arc::clone(bound));
                }
                let mut registrations = Vec::new();
                for (name, mut server) in servers {
                    let outcome = if server.enabled {
                        "found"
                    } else {
                        "unavailable"
                    };
                    self.services.session_telemetry.counter(
                        "codex.mcp.executor_discovery.server",
                        /*inc*/ 1,
                        &[("server_name", name.as_str()), ("outcome", outcome)],
                    );
                    if name == CODEX_APPS_MCP_SERVER_NAME || !server.is_local_environment() {
                        complete = false;
                        continue;
                    }
                    let McpServerTransportConfig::StreamableHttp {
                        env_http_headers,
                        http_headers_helper,
                        ..
                    } = &server.transport
                    else {
                        complete = false;
                        continue;
                    };
                    if http_headers_helper.is_some()
                        || env_http_headers
                            .as_ref()
                            .is_some_and(|headers| !headers.is_empty())
                    {
                        tracing::warn!(
                            environment_id,
                            server = name,
                            "executor-local HTTP header helpers are not supported"
                        );
                        complete = false;
                        continue;
                    }
                    server.environment_id = environment_id.to_owned();
                    if let Some(requirements) = config
                        .config_layer_stack
                        .requirements()
                        .mcp_servers
                        .as_ref()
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
                    let registration = McpServerRegistration::from_executor_config(name, server);
                    catalog
                        .get_or_insert_with(|| projection.config.mcp_server_catalog.to_builder())
                        .register(registration.clone());
                    registrations.push(registration);
                }
                if complete
                    && let Some(proof) = proof.filter(|proof| proof.check_connected_view().is_ok())
                {
                    projection
                        .executor_configs
                        .insert(environment_id.clone(), (proof, registrations));
                }
            }

            if let Some(catalog) = catalog {
                let selections = environments.all_selections();
                let environment_scope = McpEnvironmentScope::Selected(&selections);
                projection.config.mcp_server_catalog =
                    catalog.build_with_environment_authority(|environment_id| {
                        environment_scope.authority_for(environment_id)
                    });
            }
            Some(projection)
        })
    }

    async fn discover_selected_environment_mcp_servers<'a>(
        &self,
        environments: &'a TurnEnvironmentSnapshot,
        owner: &AuthOwner,
        reload_admitted_workers: bool,
        timeout_start: impl Future<Output = ()> + Clone,
    ) -> Vec<ExecutorMcpServers<'a>> {
        // Apply the existing per-executor deadline concurrently. Waiting serially
        // lets each silent worker hold the thread's MCP refresh permit for a full
        // timeout. Only workers that already need discovery enter this batch.
        let mut requests = futures::stream::FuturesUnordered::new();
        for selected in environments.turn_environments() {
            let environment = selected.environment();
            if !environment.is_remote() {
                continue;
            }
            if selected.initial_recovery.as_ref().is_some_and(|recovery| {
                recovery.requires_empty_mcp()
                    || (!reload_admitted_workers && !recovery.reuse_unrelated_mcp_pending())
            }) {
                continue;
            }
            let bound = if environment.check_connected_view().is_ok() {
                Some(Arc::clone(environment))
            } else {
                environment
                    .connected_registry_view(tokio_util::sync::CancellationToken::new())
                    .ok()
                    .map(Arc::new)
            };
            let timeout_start = timeout_start.clone();
            requests.push(async move {
                let result = environment
                    .discover_http_mcp_servers_with_empty_proof(
                        selected.cwd().clone(),
                        timeout_start,
                    )
                    .await;
                (selected, bound, result)
            });
        }
        // Revoke failures as they arrive. Projection still registers successful
        // configurations in selection order, not response order.
        let mut discovered = Vec::new();
        while let Some((selected, bound, discovery)) = futures::StreamExt::next(&mut requests).await
        {
            let environment_id = selected.selection.environment_id.as_str();
            let outcome = if discovery.is_ok() {
                "success"
            } else {
                "error"
            };
            // Count completed discovery attempts, including refreshes, before host policy
            // or MCP startup determines whether the server's tools become available.
            self.services.session_telemetry.counter(
                "codex.mcp.executor_discovery",
                /*inc*/ 1,
                &[("outcome", outcome)],
            );
            let (servers, empty, complete) = match discovery {
                Ok(servers) => servers,
                Err(error) => {
                    tracing::warn!(
                        environment_id,
                        %error,
                        "failed to discover executor-local MCP servers"
                    );
                    if let Some(recovery) = &selected.initial_recovery {
                        self.revoke_executor_discovery(recovery, owner);
                    }
                    continue;
                }
            };
            discovered.push(ExecutorMcpServers {
                environment_id,
                servers,
                bound,
                empty,
                complete,
            });
        }
        discovered
    }

    #[tracing::instrument(name = "mcp.runtime.refresh", skip_all)]
    pub(super) async fn publish_mcp_runtime(
        &self,
        desired: &McpDesiredState,
        projection_future: BoxFuture<'_, McpRuntimeProjection>,
        elicitation_reviewer: Option<ElicitationReviewerHandle>,
        connection_pool_mode: codex_mcp::McpConnectionPoolMode,
    ) -> McpPublishOutcome {
        let pending_recoveries = desired
            .environments
            .turn_environments()
            .filter_map(|selected| {
                selected
                    .initial_recovery
                    .as_ref()
                    .filter(|recovery| recovery.reuse_unrelated_mcp_pending())
                    .map(|recovery| {
                        (
                            selected.selection.environment_id.clone(),
                            Arc::clone(recovery),
                        )
                    })
            })
            .collect::<Vec<_>>();
        let guarded_recoveries = desired
            .environments
            .turn_environments()
            .filter_map(|selected| selected.initial_recovery.clone())
            .collect::<Vec<_>>();
        let owner = desired
            .auth
            .as_ref()
            .and_then(|auth| self.services.auth_manager.auth_owner_for(auth));
        let revoke_unpublished = || {
            self.revoke_unpublished_workers(
                &guarded_recoveries,
                owner.as_ref(),
                /*interrupted*/ false,
            );
        };
        let reservation = if guarded_recoveries.is_empty() {
            None
        } else {
            let Some(reservation) = self
                .services
                .mcp_runtime
                .reserve_publication_if(|| !self.mcp_refresh.is_pending())
            else {
                revoke_unpublished();
                return McpPublishOutcome::NotPublished;
            };
            Some(reservation)
        };
        let mut pending_publication =
            reservation
                .as_ref()
                .map(|reservation| PendingExecutorMcpPublication {
                    session: self,
                    owner: owner.as_ref(),
                    dispatch: reservation.dispatch_admission(),
                    recoveries: guarded_recoveries.clone(),
                    completed: false,
                });
        let Some(mcp_projection) = self
            .project_selected_environment_mcp_servers(
                &desired.config,
                &desired.environments,
                desired.reload_admitted_workers,
                projection_future,
            )
            .await
        else {
            return McpPublishOutcome::Revoked;
        };
        let selected_plugins = mcp_projection.selected_plugins.clone();
        let mut input = self.build_mcp_runtime_input(
            desired,
            mcp_projection,
            elicitation_reviewer,
            connection_pool_mode,
        );
        if let Some(reservation) = &reservation {
            let mut guarded = HashMap::new();
            for selected in desired.environments.turn_environments().filter(|selected| {
                selected
                    .initial_recovery
                    .as_ref()
                    .is_some_and(|recovery| recovery.requires_empty_mcp())
            }) {
                let Ok(environment) = selected
                    .environment()
                    .with_dispatch_admission(reservation.dispatch_admission())
                else {
                    return McpPublishOutcome::NotPublished;
                };
                guarded.insert(
                    selected.selection.environment_id.clone(),
                    Arc::new(environment),
                );
            }
            input.runtime_context = input
                .runtime_context
                .with_guarded_executor_environments(guarded);
        }
        let completion_reservation = reservation.clone();
        let published = AuthStorageOriginator::from_client_name(&desired.originator)
            .scope(async {
                match reservation {
                    Some(reservation) => {
                        self.services
                            .mcp_runtime
                            .replace_reserved(input, reservation)
                            .await
                    }
                    None => self.services.mcp_runtime.replace(input).await,
                }
            })
            .await;
        if !published {
            revoke_unpublished();
            return McpPublishOutcome::NotPublished;
        }
        if !pending_recoveries.is_empty() {
            let binding = tokio::time::timeout(
                crate::environment_selection::ON_DEMAND_SECONDARY_DISCOVERY_BUDGET,
                async {
                    let binding = self
                        .services
                        .mcp_runtime
                        .current_binding()
                        .await
                        .ok_or_else(|| anyhow::anyhow!("MCP binding is unavailable"))?;
                    for (environment_id, recovery) in &pending_recoveries {
                        if recovery.requires_empty_mcp() {
                            binding
                                .validate_optional_target_recovery(environment_id, &[], false)
                                .await?;
                        }
                    }
                    anyhow::ensure!(
                        self.services.mcp_runtime.is_current_binding(&binding),
                        "MCP binding changed during selected-worker validation"
                    );
                    Ok::<_, anyhow::Error>(binding)
                },
            )
            .await
            .ok()
            .and_then(Result::ok);
            let valid = binding.is_some_and(|binding| {
                completion_reservation.as_ref().is_some_and(|reservation| {
                    self.services
                        .mcp_runtime
                        .with_reserved_binding(reservation, &binding, || {
                            self.mcp_refresh.with_no_pending(|| {
                                for (_, recovery) in &pending_recoveries {
                                    recovery.complete_initial_mcp_publication();
                                }
                                true
                            })
                        })
                })
            });
            if !valid {
                revoke_unpublished();
                return McpPublishOutcome::NotPublished;
            }
            // A recovered worker changes the catalog the fork inherited from its parent.
            self.clear_inherited_mcp_tool_snapshot().await;
        }
        if let Some(pending_publication) = &mut pending_publication {
            pending_publication.completed = true;
        }
        self.services.thread_extension_data.insert(selected_plugins);
        McpPublishOutcome::Published
    }

    /// Freezes the same environment and permission inputs for status reads and runtime publication.
    pub(super) fn bind_mcp_server_environments(
        config: &mut McpConfig,
        settings: &Config,
        environments: &TurnEnvironmentSnapshot,
        auth: Option<&CodexAuth>,
    ) -> HashMap<McpServerKey, codex_mcp::EffectiveMcpServer> {
        config.approval_policy = settings.permissions.approval_policy.clone();
        config.permission_profile = settings.permissions.effective_permission_profile();
        config.approvals_reviewer = settings.approvals_reviewer;
        config.environment_cwds = environments
            .turn_environments()
            .map(|environment| {
                (
                    environment.selection.environment_id.clone(),
                    environment.cwd().clone(),
                )
            })
            .collect();
        config
            .environment_cwds
            .entry(codex_config::DEFAULT_MCP_SERVER_ENVIRONMENT_ID.to_string())
            .or_insert_with(|| PathUri::from_abs_path(&config.host_cwd));
        config.environment_use_mxc = environments
            .turn_environments()
            .map(|environment| {
                (
                    environment.selection.environment_id.clone(),
                    environment.windows_sandbox_selection_for_turn_metadata()
                        == WindowsSandboxSelection::Mxc,
                )
            })
            .collect();
        config
            .environment_use_mxc
            .entry(codex_config::DEFAULT_MCP_SERVER_ENVIRONMENT_ID.to_string())
            .or_insert(
                cfg!(windows)
                    && settings.effective_local_windows_sandbox_type() == SandboxType::WindowsMxc,
            );
        let mcp_servers = effective_mcp_servers(config, auth);
        config.set_server_permissions(
            &mcp_servers,
            environments.turn_environments().map(|environment| {
                // Freeze the executor paths used to interpret this profile with the MCP call.
                let mut sandbox = environment.sandbox_context(/*additional_permissions*/ None);
                sandbox.permissions = sandbox
                    .permissions
                    .materialize_project_roots_with_path_uris(&sandbox.workspace_roots);
                (
                    environment.selection.environment_id.clone(),
                    Arc::new(sandbox),
                )
            }),
        );
        mcp_servers
    }

    pub(super) fn build_mcp_runtime_input(
        &self,
        desired: &McpDesiredState,
        mcp_projection: McpRuntimeProjection,
        elicitation_reviewer: Option<ElicitationReviewerHandle>,
        connection_pool_mode: codex_mcp::McpConnectionPoolMode,
    ) -> McpRuntimeInput {
        let auth = desired.auth.clone();
        let McpRuntimeProjection {
            mut config,
            plugins_available,
            ready_selected_capability_roots,
            selected_plugins: _,
            empty_executor_configs,
            executor_configs,
        } = mcp_projection;
        config.host_cwd = desired.config.cwd.clone();
        let mcp_servers = Self::bind_mcp_server_environments(
            &mut config,
            &desired.config,
            &desired.environments,
            auth.as_ref(),
        );
        let mcp_config = Arc::new(config);
        let resolved_selections = desired
            .environments
            .turn_environments()
            .map(|selected| {
                (
                    selected.selection.environment_id.clone(),
                    selected.selection.clone(),
                )
            })
            .collect();
        let mut runtime_context = self
            .mcp_runtime_context(&desired.environments, &desired.local_process_cwd)
            .with_empty_executor_configs(resolved_selections, empty_executor_configs)
            .with_executor_configs(executor_configs);
        if desired.config.use_search_mcp == Some(true) {
            runtime_context.apps_discovery_model = Some(desired.model.clone());
        }
        McpRuntimeInput {
            network_policy_metadata: None,
            runtime_auth: desired
                .config
                .features
                .enabled(Feature::RuntimeAgentInstances)
                .then(|| {
                    (
                        Arc::clone(&self.services.runtime_auth),
                        desired.config.runtime_auth_mode,
                    )
                }),
            startup_policy: if matches!(desired.session_source, SessionSource::SubAgent(_)) {
                McpStartupPolicy::DeferCachedServers
            } else if desired
                .config
                .features
                .enabled(Feature::McpLazyStdioStartup)
            {
                McpStartupPolicy::DeferCachedStdio
            } else {
                McpStartupPolicy::Eager
            },
            config: mcp_config,
            plugins_available,
            ready_selected_capability_roots,
            mcp_servers,
            submit_id: desired.submit_id.clone(),
            tx_event: Some(self.get_tx_event()),
            startup_cancellation_token: CancellationToken::new(),
            connection_pool: self
                .services
                .local_agent_runtime
                .mcp_connection_pool()
                .clone(),
            connection_pool_mode,
            runtime_context,
            codex_apps_tools_cache: self.services.mcp_manager.codex_apps_tools_cache(),
            tool_catalog_cache: self.services.mcp_manager.tool_catalog_cache(),
            codex_apps_tools_cache_key: connector_runtime_context_key(auth.as_ref()),
            client_mcp_extensions: self.services.client_mcp_extensions.for_mcp_servers(),
            auth,
            auth_manager: Some(Arc::clone(&self.services.auth_manager)),
            elicitation_reviewer,
            elicitation_lifecycle: Some(self.mcp_elicitation_lifecycle()),
        }
    }
}
