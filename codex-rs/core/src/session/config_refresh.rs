//! Publishes independent Guardian policy, MCP configuration, and host rollouts.
//! Preserves unrelated session settings.

use crate::McpRefreshReason;
use std::sync::Arc;

use crate::ConfigRefreshOutcome;
use crate::config::Config;
use crate::config::Constrained;
use crate::config::RuntimeConfigRefresh;
use crate::session::Session;
use crate::session::model_alias_refresh;
use codex_config::CloudConfigBundleBindingStatus;
use codex_config::McpServerAuth;
use codex_features::Feature;
use tracing::warn;

enum McpPrewarmTiming {
    Immediate,
    OnTurnStart,
}

impl Session {
    pub(crate) async fn disable_mcp_enterprise_auth(&self) {
        {
            let mut state = self.state.lock().await;
            let mut config = state
                .session_configuration
                .original_config_do_not_use
                .as_ref()
                .clone();
            config.config_layer_stack.mcp_ema_cancellation().cancel();
            config.disable_mcp_enterprise_auth();
            state.session_configuration.original_config_do_not_use = Arc::new(config);
            self.services.mcp_runtime.invalidate_resource_caches();
            self.mark_mcp_runtime_dirty(McpRefreshReason::EnterpriseAuthDisabled);
        }
        self.services.mcp_runtime.quiesce_ema().await;
        self.schedule_mcp_prewarm();
    }

    /// Publishes managed Guardian requirements without validating or restarting MCP.
    /// User and session fallbacks remain pinned until their own reload.
    pub(crate) async fn refresh_guardian_policy(
        &self,
        snapshot: &codex_config::GuardianPolicySnapshot,
    ) -> ConfigRefreshOutcome {
        let mut state = self.state.lock().await;
        let current = &state.session_configuration.original_config_do_not_use;
        if snapshot.revision <= current.guardian_policy_revision {
            return ConfigRefreshOutcome::Stale;
        }
        let binding = snapshot
            .binding
            .as_ref()
            .map(codex_config::CloudConfigBundleBinding::read);
        if binding
            .as_ref()
            .is_some_and(|guard| guard.status != CloudConfigBundleBindingStatus::Current)
        {
            return ConfigRefreshOutcome::Rejected;
        }
        let mut config = current.as_ref().clone();
        if config.apply_guardian_policy(snapshot).is_err() {
            return ConfigRefreshOutcome::Rejected;
        }
        let configuration = &state.session_configuration;
        let was_blocked = configuration
            .step_settings
            .validate(&configuration.step_settings_constraints(&configuration.environments))
            .is_err();
        let model = (!configuration.trusted_guardian_reviewer)
            .then_some(configuration.step_settings.collaboration_mode.model());
        let requested = config
            .requested_approvals_reviewer
            .unwrap_or(configuration.step_settings.approvals_reviewer);
        let requirements = config.config_layer_stack.requirements();
        let resolved = crate::config::resolve_guardian_reviewer(requested, model, requirements);
        // Publish both restrictions even when they rule out the current model.
        let reviewer = resolved
            .as_ref()
            .copied()
            .unwrap_or_else(|_| requirements.approvals_reviewer.value());
        config.requested_approvals_reviewer = Some(requested);
        config.approvals_reviewer = reviewer;
        let notify_contributors = configuration.step_settings.approvals_reviewer != reviewer
            && !self.services.extensions.config_contributors().is_empty();
        let previous_config =
            notify_contributors.then(|| Self::build_effective_session_config(configuration));
        let previous = Arc::downgrade(current);
        let config = Arc::new(config);
        let snapshots = &mut state.guardian_config_snapshots;
        if snapshots
            .last()
            .is_none_or(|latest| !latest.ptr_eq(&previous))
        {
            snapshots.clear();
            snapshots.push(previous);
        }
        snapshots.retain(|owner| owner.strong_count() != 0);
        snapshots.push(Arc::downgrade(&config));
        let settings = &mut state.session_configuration.step_settings;
        if settings.approvals_reviewer != reviewer {
            Arc::make_mut(settings).approvals_reviewer = reviewer;
        }
        state.session_configuration.original_config_do_not_use = config;
        let configuration = &state.session_configuration;
        let validation = resolved.and_then(|_| {
            configuration
                .step_settings
                .validate(&configuration.step_settings_constraints(&configuration.environments))
        });
        // The reviewer change is published even if the new policy blocks the current model.
        let new_config =
            notify_contributors.then(|| Self::build_effective_session_config(configuration));
        let outcome = match validation {
            Ok(()) => {
                if was_blocked && !self.shutting_down.is_cancelled() {
                    self.input_queue.pending_work_wake.notify_one();
                }
                ConfigRefreshOutcome::Published
            }
            Err(error) => {
                warn!(%error, "Guardian policy blocks the current model");
                ConfigRefreshOutcome::Rejected
            }
        };
        drop(binding);
        drop(state);
        self.emit_config_changed_contributors(previous_config.as_ref(), new_config.as_ref());
        outcome
    }

    pub(crate) async fn refresh_runtime_config(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
    ) -> ConfigRefreshOutcome {
        self.refresh_config(expected_config, next_config, RuntimeConfigRefresh::User)
            .await
    }

    pub(crate) async fn refresh_mcp_config(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
    ) -> ConfigRefreshOutcome {
        self.refresh_config(expected_config, next_config, RuntimeConfigRefresh::Mcp)
            .await
    }

    pub(super) async fn refresh_config(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
        scope: RuntimeConfigRefresh,
    ) -> ConfigRefreshOutcome {
        match self
            .publish_config_refresh(expected_config, next_config, scope, None)
            .await
        {
            Ok(_) => ConfigRefreshOutcome::Published,
            Err(outcome) => outcome,
        }
    }

    pub(crate) async fn refresh_mcp_config_for_turn(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
    ) -> ConfigRefreshOutcome {
        match self
            .publish_config_refresh_with_prewarm(
                expected_config,
                next_config,
                RuntimeConfigRefresh::Mcp,
                /*desktop*/ None,
                McpPrewarmTiming::OnTurnStart,
            )
            .await
        {
            Ok(_) => ConfigRefreshOutcome::Published,
            Err(outcome) => outcome,
        }
    }

    /// Desktop must verify the exact owner we published, not whichever owner
    /// is current after hook refresh and enterprise revocation have completed.
    pub(super) async fn publish_config_refresh(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
        scope: RuntimeConfigRefresh,
        desktop: Option<&crate::config::DesktopMcpUpdate>,
    ) -> Result<Arc<Config>, ConfigRefreshOutcome> {
        self.publish_config_refresh_with_prewarm(
            expected_config,
            next_config,
            scope,
            desktop,
            McpPrewarmTiming::Immediate,
        )
        .await
    }

    async fn publish_config_refresh_with_prewarm(
        &self,
        expected_config: Arc<Config>,
        next_config: Config,
        scope: RuntimeConfigRefresh,
        desktop: Option<&crate::config::DesktopMcpUpdate>,
        prewarm: McpPrewarmTiming,
    ) -> Result<Arc<Config>, ConfigRefreshOutcome> {
        // A Desktop reload must merge the validated session registration,
        // but compare the live owner against the original capture below.
        let retained = desktop.map_or(&expected_config, |update| &update.next);
        let (mut config, mut outcome, rejection_kind) =
            match retained.resolve_runtime_refresh(&next_config, scope) {
                Ok(config) => (config, ConfigRefreshOutcome::Published, None),
                Err(error) => {
                    let mut config = expected_config.as_ref().clone();
                    if matches!(scope, RuntimeConfigRefresh::Mcp) {
                        // The host-resolved map already carries fresh requirements and
                        // preserved session overrides. Keep ordinary-server revocations even
                        // when retained layers make the enterprise merge invalid.
                        let mut refreshed_servers = next_config.mcp_servers.clone();
                        let mut servers = refreshed_servers.get().clone();
                        // Retain enterprise identities so a later corrected refresh cannot
                        // admit an ordinary-auth replacement under a retired server's name.
                        for (name, server) in expected_config.mcp_servers.get() {
                            if matches!(server.auth, McpServerAuth::EmaAuth)
                                || server.ema_registration().is_some()
                            {
                                let mut retired = server.clone();
                                retired.enabled = false;
                                servers.insert(name.clone(), retired);
                            }
                        }
                        config.mcp_servers = if refreshed_servers.set(servers).is_ok() {
                            refreshed_servers
                        } else {
                            Constrained::allow_any(Default::default())
                        };
                    }
                    config
                        .config_layer_stack
                        .refresh_mcp_requirements(&next_config.config_layer_stack);
                    if let Err(err) = config.features.refresh_mcp_features(&next_config.features) {
                        warn!(%err, "failed to apply managed MCP feature restrictions");
                        config.mcp_servers = Constrained::allow_any(Default::default());
                    }
                    config.disable_mcp_enterprise_auth();
                    (config, ConfigRefreshOutcome::Rejected, Some(error.kind()))
                }
            };
        if !matches!(scope, RuntimeConfigRefresh::UserFiles) {
            for (feature, description) in [
                (Feature::Mcp20260728, "MCP protocol"),
                (
                    Feature::DaybreakProgramPropagation,
                    "Daybreak helper propagation",
                ),
                (Feature::CodexAppsMcp20260728, "Codex Apps MCP protocol"),
            ] {
                if let Err(err) = config
                    .features
                    .set_enabled(feature, next_config.features.enabled(feature))
                {
                    warn!("failed to refresh {description} config: {err}");
                }
            }
        }
        // Publish host rollout changes only to future turn snapshots. Active turns
        // must retain one capture policy across tool dispatch and Guardian review.
        if matches!(scope, RuntimeConfigRefresh::User)
            && let Err(err) = config.features.set_enabled(
                Feature::CriticalPathTiming,
                next_config.features.enabled(Feature::CriticalPathTiming),
            )
        {
            warn!("failed to refresh critical path timing config: {err}");
        }
        let host_selected_reviewer = self
            .services
            .thread_extension_data
            .get::<crate::guardian::GuardianReviewerInference>()
            .is_some();
        if host_selected_reviewer {
            // A reload must not restore actor aliases or publish them into the host's catalog.
            config.custom_models.clear();
            config.auto_review_use_ultrafast = false;
        }
        let mut config = Arc::new(config);
        let notify_contributors = !matches!(scope, RuntimeConfigRefresh::Mcp)
            && !self.services.extensions.config_contributors().is_empty();
        let (previous_config, new_config) = {
            let mut state = self.state.lock().await;
            let current = &state.session_configuration.original_config_do_not_use;
            if let Some(desktop) = desktop {
                let session = &state.session_configuration;
                if self.shutting_down.is_cancelled()
                    || session.parent_thread_id.is_some()
                    || !Arc::ptr_eq(current, &desktop.owner)
                    || session.thread_settings_snapshot(&session.environments) != desktop.settings
                {
                    return Err(ConfigRefreshOutcome::Stale);
                }
                // Reject changes outside the exact registration prepared for
                // this owner, including changes from retained config layers.
                if outcome != ConfigRefreshOutcome::Published
                    || config.mcp_servers.get() != desktop.next.mcp_servers.get()
                    || config.mcp_enterprise_managed_auth != current.mcp_enterprise_managed_auth
                    || desktop.validate_reload(&config).is_err()
                {
                    return Err(ConfigRefreshOutcome::Rejected);
                }
            }
            if !Arc::ptr_eq(current, &expected_config) {
                let snapshots = &state.guardian_config_snapshots;
                if !matches!(scope, RuntimeConfigRefresh::Mcp)
                    || snapshots
                        .last()
                        .is_none_or(|latest| !std::ptr::eq(latest.as_ptr(), Arc::as_ptr(current)))
                    || !snapshots
                        .iter()
                        .any(|owner| std::ptr::eq(owner.as_ptr(), Arc::as_ptr(&expected_config)))
                {
                    return Err(ConfigRefreshOutcome::Stale);
                }
                // All MCP inputs still belong to the captured owner. Carry forward
                // the Guardian policy that was published while we loaded them.
                Arc::make_mut(&mut config).retain_guardian_policy_from(current);
            }
            // User-only refreshes retain the current managed inputs and their
            // admission binding. Guardian policy has a separate publication path.
            let policy_guard = matches!(scope, RuntimeConfigRefresh::Mcp)
                .then(|| next_config.config_layer_stack.cloud_config_binding())
                .flatten()
                .map(codex_config::CloudConfigBundleBinding::read);
            let policy_status = policy_guard
                .as_ref()
                .map(|guard| guard.status)
                .unwrap_or(CloudConfigBundleBindingStatus::Current);
            match policy_status {
                CloudConfigBundleBindingStatus::Current => {}
                CloudConfigBundleBindingStatus::Stale => return Err(ConfigRefreshOutcome::Stale),
                CloudConfigBundleBindingStatus::Suspended if desktop.is_some() => {
                    return Err(ConfigRefreshOutcome::Stale);
                }
                CloudConfigBundleBindingStatus::Suspended => {
                    // Publish ordinary changes under the last valid requirements,
                    // but revoke enterprise authority until a valid policy is loaded.
                    let config = Arc::make_mut(&mut config);
                    config.disable_mcp_enterprise_auth();
                    config.config_layer_stack = config
                        .config_layer_stack
                        .clone()
                        .with_cloud_config_binding(/*binding*/ None);
                    outcome = ConfigRefreshOutcome::Rejected;
                }
            }
            if let Some(rejection_kind) = rejection_kind {
                warn!(
                    ?rejection_kind,
                    "disabling enterprise MCP after rejected configuration refresh"
                );
            }
            if matches!(scope, RuntimeConfigRefresh::UserFiles) {
                self.services.skills_service.clear_cache();
                self.services.plugins_manager.clear_cache();
            }
            // A host refresh carries current rollout settings for recording. A
            // legacy file reload uses its original snapshot and bypasses this path.
            if matches!(scope, RuntimeConfigRefresh::User) {
                self.services
                    .executed_tool_calls
                    .refresh(&next_config.features);
            }
            let previous_config = notify_contributors
                .then(|| Self::build_effective_session_config(&state.session_configuration));
            if config.mcp_enterprise_managed_auth.is_none() {
                config.config_layer_stack.mcp_ema_cancellation().cancel();
            }
            if !matches!(scope, RuntimeConfigRefresh::UserFiles) {
                let cancellation = config
                    .config_layer_stack
                    .mcp_ema_cancellation()
                    .refreshed(next_config.config_layer_stack.mcp_ema_cancellation());
                let config = Arc::make_mut(&mut config);
                config.config_layer_stack = config
                    .config_layer_stack
                    .clone()
                    .with_mcp_ema_cancellation(cancellation);
            }

            // Alias changes publish with their owning config snapshot, never a stale refresh.
            if !matches!(scope, RuntimeConfigRefresh::Mcp)
                && !host_selected_reviewer
                && outcome == ConfigRefreshOutcome::Published
            {
                let selected_model = state
                    .session_configuration
                    .step_settings
                    .collaboration_mode
                    .model()
                    .to_string();
                let alias_update = model_alias_refresh::selected_alias_update(
                    &selected_model,
                    &expected_config.custom_models,
                    &config.custom_models,
                    state.model_routing.last_success(),
                );
                match alias_update {
                    model_alias_refresh::SelectedAliasUpdate::Unchanged => {}
                    model_alias_refresh::SelectedAliasUpdate::Renamed { alias } => {
                        state.model_routing.rename_profile(&selected_model, &alias);
                        let settings =
                            Arc::make_mut(&mut state.session_configuration.step_settings);
                        settings.collaboration_mode = settings.collaboration_mode.with_updates(
                            Some(alias),
                            /*effort*/ None,
                            /*developer_instructions*/ None,
                        );
                    }
                    model_alias_refresh::SelectedAliasUpdate::DetachedProfile { candidate } => {
                        let settings =
                            Arc::make_mut(&mut state.session_configuration.step_settings);
                        settings.collaboration_mode = settings.collaboration_mode.with_updates(
                            Some(candidate.model),
                            Some(candidate.reasoning_effort),
                            /*developer_instructions*/ None,
                        );
                        settings.service_tier = candidate.service_tier;
                        state.model_routing = Default::default();
                    }
                    model_alias_refresh::SelectedAliasUpdate::DetachedAlias { model } => {
                        let settings =
                            Arc::make_mut(&mut state.session_configuration.step_settings);
                        settings.collaboration_mode = settings.collaboration_mode.with_updates(
                            Some(model),
                            /*effort*/ None,
                            /*developer_instructions*/ None,
                        );
                        state.model_routing = Default::default();
                    }
                }
                state
                    .session_configuration
                    .model_info_overrides
                    .custom_models = config.custom_models.clone();
                self.services
                    .models_manager
                    .replace_custom_models(config.custom_models.clone());
            }
            // User reloads retain the session's managed policy. Check that
            // binding, not the host's, before allowing a fresh verification.
            let retained_policy = matches!(scope, RuntimeConfigRefresh::User)
                .then(|| config.config_layer_stack.cloud_config_binding())
                .flatten()
                .map(codex_config::CloudConfigBundleBinding::read);
            let reapplied = outcome == ConfigRefreshOutcome::Published
                && !matches!(scope, RuntimeConfigRefresh::UserFiles)
                && retained_policy.as_ref().is_none_or(|guard| {
                    matches!(guard.status, CloudConfigBundleBindingStatus::Current)
                })
                && same_worker_inputs(
                    &state.session_configuration.original_config_do_not_use,
                    &config,
                    scope,
                );
            state.session_configuration.original_config_do_not_use = Arc::clone(&config);
            state.guardian_config_snapshots.clear();
            drop(policy_guard);
            drop(retained_policy);
            self.mark_mcp_runtime_dirty(match scope {
                RuntimeConfigRefresh::User if reapplied => McpRefreshReason::UserConfigReapplied,
                RuntimeConfigRefresh::User => McpRefreshReason::UserConfigReloaded,
                RuntimeConfigRefresh::Mcp if reapplied => McpRefreshReason::McpConfigReapplied,
                RuntimeConfigRefresh::Mcp => McpRefreshReason::McpConfigReloaded,
                RuntimeConfigRefresh::UserFiles => McpRefreshReason::UserConfigFilesReloaded,
            });
            let new_config = notify_contributors
                .then(|| Self::build_effective_session_config(&state.session_configuration));
            (previous_config, new_config)
        };
        if config
            .config_layer_stack
            .mcp_ema_cancellation()
            .is_cancelled()
        {
            self.services.mcp_runtime.quiesce_ema().await;
        }
        self.emit_config_changed_contributors(previous_config.as_ref(), new_config.as_ref());
        // A rejected update can still revoke access and may never start a turn.
        if matches!(prewarm, McpPrewarmTiming::OnTurnStart)
            && outcome == ConfigRefreshOutcome::Published
        {
            self.reproject_mcp_on_next_turn();
        } else {
            self.schedule_mcp_prewarm();
        }
        self.refresh_hooks(Arc::clone(&config)).await;
        if outcome == ConfigRefreshOutcome::Published {
            Ok(config)
        } else {
            Err(outcome)
        }
    }
}

/// Equality permits a new verification request, never use of the old grant.
/// The executor must still re-read its instructions and own MCP catalog.
fn same_worker_inputs(current: &Config, next: &Config, scope: RuntimeConfigRefresh) -> bool {
    let before = &current.config_layer_stack;
    let after = &next.config_layer_stack;
    let same_policy = match (before.cloud_config_binding(), after.cloud_config_binding()) {
        (Some(old), Some(new)) => old.same_revision(new),
        (None, None) => true,
        _ => false,
    };
    same_policy
        && current.active_project == next.active_project
        && current.mcp_servers.get() == next.mcp_servers.get()
        && current.plugins == next.plugins
        && current.mcp_enterprise_managed_auth == next.mcp_enterprise_managed_auth
        && current.mcp_oauth_credentials_store_mode == next.mcp_oauth_credentials_store_mode
        && current.mcp_optional_startup_grace == next.mcp_optional_startup_grace
        && current.features == next.features
        && current.runtime_feature_defaults == next.runtime_feature_defaults
        && before.requirements() == after.requirements()
        && before.requirements_toml() == after.requirements_toml()
        && worker_config(before.effective_config(), scope)
            == worker_config(after.effective_config(), scope)
}

fn worker_config(mut config: toml::Value, scope: RuntimeConfigRefresh) -> toml::Value {
    // A user reload can change the display while a worker is reading its
    // configuration. Keep the rest of [tui], including host selection.
    if matches!(scope, RuntimeConfigRefresh::User)
        && let Some(root) = config.as_table_mut()
        && let Some(tui) = root.get_mut("tui").and_then(toml::Value::as_table_mut)
    {
        for key in [
            "animations",
            "show_tooltips",
            "show_server_version_notice",
            "status_line_use_colors",
        ] {
            if tui.get(key).is_some_and(toml::Value::is_bool) {
                tui.remove(key);
            }
        }
        if tui.is_empty() {
            root.remove("tui");
        }
    }
    config
}
