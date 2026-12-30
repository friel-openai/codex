use crate::McpRefreshReason;
use std::collections::HashSet;
use std::sync::Arc;

use codex_async_utils::OrCancelExt;
use codex_exec_server::LOCAL_ENVIRONMENT_ID;
use codex_exec_server::MAX_SELECTED_CAPABILITY_ROOTS;
use codex_exec_server::SelectedCapabilityRootsStatus;
use codex_execpolicy::Policy;
use codex_features::Feature;
use codex_protocol::capabilities::CapabilityRootLocation;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::SandboxEnforcement;
use codex_protocol::permissions::FileSystemSandboxPolicy;
use codex_protocol::permissions::NetworkSandboxPolicy;
use codex_protocol::protocol::AgentStatus;
use codex_protocol::protocol::EnvironmentConfig;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_protocol::protocol::TurnEnvironmentSelection;
use codex_protocol::protocol::TurnEnvironmentSelections;
use codex_protocol::sandbox::SandboxType;
use tokio_util::sync::CancellationToken;

use crate::config::ConstraintError;
use crate::config::ConstraintResult;
use crate::config::ManagedFeatures;
use crate::config::NetworkProxySpec;
use crate::environment_selection::DefaultSecondaryEnvironment;
use crate::environment_selection::OnDemandFailure;
use crate::environment_selection::TurnEnvironmentSnapshot;
use crate::environment_selection::merge_deferred_default_secondaries;
use crate::session::session::Session;
use crate::session::session::SessionConfiguration;
use crate::session::session::SessionSettingsUpdate;
use crate::session::turn_context::TurnContext;

/// Defaults for environments that inherit their configuration from the running turn.
#[derive(Clone)]
pub(crate) struct ThreadEnvironmentDefaults {
    pub(crate) common: EnvironmentConfig,
    // Chosen once when the session starts; it does not apply to remote environments.
    local_windows_sandbox_type: SandboxType,
}

// Never forward executor error text: it may contain workspace paths or file contents.
fn secondary_instruction_failure_message(kind: std::io::ErrorKind) -> &'static str {
    match kind {
        std::io::ErrorKind::PermissionDenied => "project instruction discovery or read was denied",
        std::io::ErrorKind::NotFound => {
            "project instruction discovery or read reported a missing path"
        }
        std::io::ErrorKind::TimedOut => "project instruction discovery or read timed out",
        _ => "project instruction discovery or read failed due to an I/O error",
    }
}

// Inherited worker registrations alone do not authorize verification. For
// example, a resumed child can retain the selection but not the permission
// profile that authorized it. No host request failed in this case.
fn ineligible_selection_message(is_child: bool) -> &'static str {
    if is_child {
        concat!(
            "No usable execution environment: the current selection is not eligible for on-demand verification. No verification was attempted. ",
            "This child did not dispatch this request. Earlier commands may still be running. ",
            "This does not indicate a worker outage. If the child's saved permissions differ from its parent's, ",
            "switching workers will not restore access. Check for existing work from an authorized context before retrying."
        )
    } else {
        "No usable execution environment: the current selection is not eligible for on-demand verification. No verification was attempted."
    }
}

#[cfg(test)]
mod secondary_instruction_failure_tests {
    use super::ineligible_selection_message;
    use super::secondary_instruction_failure_message;
    use std::io::ErrorKind;

    #[test]
    fn only_children_receive_the_inherited_selection_diagnostic() {
        let root = ineligible_selection_message(false);
        assert_eq!(
            root,
            "No usable execution environment: the current selection is not eligible for on-demand verification. No verification was attempted."
        );
        let child = ineligible_selection_message(true);
        assert!(child.starts_with(root));
        assert!(child.contains("did not dispatch this request"));
        assert!(child.contains("switching workers will not restore access"));
        assert!(child.contains("does not indicate a worker outage"));
    }

    #[test]
    fn reports_discovery_error_categories_without_backend_text() {
        assert_eq!(
            secondary_instruction_failure_message(ErrorKind::PermissionDenied),
            "project instruction discovery or read was denied"
        );
        assert_eq!(
            secondary_instruction_failure_message(ErrorKind::NotFound),
            "project instruction discovery or read reported a missing path"
        );
        assert_eq!(
            secondary_instruction_failure_message(ErrorKind::Other),
            "project instruction discovery or read failed due to an I/O error"
        );
    }
}

impl ThreadEnvironmentDefaults {
    pub(crate) fn new(common: EnvironmentConfig, local_windows_sandbox_type: SandboxType) -> Self {
        Self {
            common,
            local_windows_sandbox_type,
        }
    }

    pub(crate) fn for_selection(&self, selection: &TurnEnvironmentSelection) -> EnvironmentConfig {
        let mut config = self.common.clone();
        config.workspace_roots = selection.workspace_roots.clone();
        if selection.environment_id == LOCAL_ENVIRONMENT_ID {
            config.windows_sandbox_type = self.local_windows_sandbox_type;
        }
        config
    }
}

/// The caller decides how to handle attachments whose owner hasn't supplied a policy.
pub(super) fn environment_has_full_disk_write(
    environment: &TurnEnvironmentSelection,
    thread_profile: &PermissionProfile,
) -> Option<bool> {
    let (profile, roots) = match &environment.config {
        EnvironmentConfigState::FromThread => (thread_profile, &environment.workspace_roots),
        EnvironmentConfigState::Ready(config) => (
            config.permission_profile.permission_profile(),
            &config.workspace_roots,
        ),
        EnvironmentConfigState::Pending | EnvironmentConfigState::Failed(_) | EnvironmentConfigState::StartupUnavailable => return None,
    };
    Some(
        profile
            .clone()
            .materialize_project_roots_with_path_uris(roots)
            .file_system_sandbox_policy()
            .has_full_disk_write_access_for_convention(environment.cwd.infer_path_convention()),
    )
}

pub(super) fn validate_environment_configs(
    selections: &[TurnEnvironmentSelection],
    features: &ManagedFeatures,
    spawn_environment_ids: Option<&[String]>,
) -> ConstraintResult<()> {
    for selection in selections {
        if spawn_environment_ids.is_some_and(|ids| !ids.contains(&selection.environment_id)) {
            return Err(ConstraintError::InvalidValue {
                field_name: "environments",
                candidate: selection.environment_id.clone(),
                allowed: "environments granted at spawn".to_string(),
                requirement_source: codex_config::RequirementSource::Unknown,
            });
        }
        match &selection.config {
            EnvironmentConfigState::FromThread
            | EnvironmentConfigState::Pending
            | EnvironmentConfigState::Failed(_)
            | EnvironmentConfigState::StartupUnavailable => {}
            EnvironmentConfigState::Ready(config) => {
                validate_environment_config(selection, config, features).map_err(|error| {
                    ConstraintError::InvalidValue {
                        field_name: "environments",
                        candidate: "environment configuration".to_string(),
                        allowed: format!("valid environment configuration ({error})"),
                        requirement_source: codex_config::RequirementSource::Unknown,
                    }
                })?;
            }
        }
    }
    Ok(())
}

pub(super) fn ensure_configs_stay_owner_provided(
    current: &[TurnEnvironmentSelection],
    proposed: &[TurnEnvironmentSelection],
) -> ConstraintResult<()> {
    if let Some(environment) = proposed.iter().find(|environment| {
        environment.config == EnvironmentConfigState::FromThread
            && current.iter().any(|current| {
                current.environment_id == environment.environment_id
                    && current.config != EnvironmentConfigState::FromThread
            })
    }) {
        return Err(ConstraintError::InvalidValue {
            field_name: "environments",
            candidate: environment.environment_id.clone(),
            allowed: "owner-provided environment configuration".to_string(),
            requirement_source: codex_config::RequirementSource::Unknown,
        });
    }
    Ok(())
}

/// A roster echo with one new worker directory does not request any new
/// authority. Keep every rejection; replace just that worker's verifier.
fn update_secondary_directory(
    current: &SessionConfiguration,
    updates: &SessionSettingsUpdate,
    requested: &TurnEnvironmentSelections,
) -> Option<ConstraintResult<SessionConfiguration>> {
    let (primary, secondaries) = current.environments.split_first()?;
    let (requested_primary, next) = requested.environments.split_first()?;
    if primary.environment_id != LOCAL_ENVIRONMENT_ID
        || primary.config != EnvironmentConfigState::FromThread
        || primary != requested_primary
        || current.cwd() != &requested.legacy_fallback_cwd
        || secondaries.len() != next.len()
        || requested.implicit_selection
        || updates.preserve_secondary_workspaces
        || updates.retain_default_secondaries
        || updates.permission_profile.is_some()
        || updates.sandbox_policy.is_some()
        || updates
            .runtime_workspace_roots
            .as_ref()
            .is_some_and(|roots| roots != &current.runtime_workspace_roots)
    {
        return None;
    }
    let mut changed = None;
    for (index, (old, new)) in secondaries.iter().zip(next).enumerate() {
        if old.environment_id != new.environment_id
            || old.workspace_roots != new.workspace_roots
            || old.selected_capability_roots != new.selected_capability_roots
            || new.config != EnvironmentConfigState::FromThread
            || !matches!(
                old.config,
                EnvironmentConfigState::FromThread | EnvironmentConfigState::StartupUnavailable
            )
        {
            return None;
        }
        if old.cwd != new.cwd {
            if changed.is_some() || old.config != EnvironmentConfigState::StartupUnavailable {
                return None;
            }
            changed = Some(index);
        }
    }
    let index = changed?;
    let mut staged = current.clone();
    let default = staged
        .default_secondary_environments
        .iter_mut()
        .find(|entry| entry.matches_saved_selection(&secondaries[index]))?;
    *default = default.with_discovery_directory(&next[index].cwd)?;
    staged.environments[index + 1].cwd = next[index].cwd.clone();
    let adjusted = SessionSettingsUpdate {
        environments: Some(TurnEnvironmentSelections {
            legacy_fallback_cwd: requested.legacy_fallback_cwd.clone(),
            environments: staged.environments.clone(),
            implicit_selection: current.implicit_environment_selection,
        }),
        retain_default_secondaries: true,
        ..updates.clone()
    };
    Some(
        ensure_configs_stay_owner_provided(&current.environments, &staged.environments)
            .and_then(|()| staged.apply(&adjusted, &current.environments)),
    )
}

/// The local client may attach another output directory while the worker roots stay fixed.
pub(super) fn only_appends_local_roots(
    current: &SessionConfiguration,
    next: &SessionConfiguration,
) -> bool {
    let Some((old, old_workers)) = current.environments.split_first() else {
        return false;
    };
    let Some((new, new_workers)) = next.environments.split_first() else {
        return false;
    };
    current.parent_thread_id.is_none()
        && !current.session_source.is_non_root_agent()
        && current.legacy_fallback_cwd == next.legacy_fallback_cwd
        && current.runtime_workspace_roots == next.runtime_workspace_roots
        && old.environment_id == LOCAL_ENVIRONMENT_ID
        && old.config == EnvironmentConfigState::FromThread
        && new.environment_id == old.environment_id
        && new.cwd == old.cwd
        && new.config == old.config
        && new.selected_capability_roots == old.selected_capability_roots
        && !old.workspace_roots.is_empty()
        && new.workspace_roots.len() > old.workspace_roots.len()
        && new.workspace_roots.starts_with(&old.workspace_roots)
        && old_workers == new_workers
}

fn update_local_workspace(
    current: &SessionConfiguration,
    requested: &TurnEnvironmentSelections,
) -> ConstraintResult<TurnEnvironmentSelections> {
    let is_local_primary = |environment: &TurnEnvironmentSelection| {
        environment.environment_id == LOCAL_ENVIRONMENT_ID
            && environment.config == EnvironmentConfigState::FromThread
    };
    if let Some((local, secondaries)) = current.environments.split_first()
        && let Some((requested_local, requested_secondaries)) = requested.environments.split_first()
        && is_local_primary(local)
        && is_local_primary(requested_local)
        && (current.cwd() == &requested.legacy_fallback_cwd
            || requested_local.cwd.to_abs_path().ok().as_ref()
                == Some(&requested.legacy_fallback_cwd))
        && secondaries.len() == requested_secondaries.len()
        && secondaries
            .iter()
            .zip(requested_secondaries)
            .all(|(selected, requested)| selected.has_same_workspace(requested))
    {
        let mut environments = current.environments.clone();
        environments[0].cwd = requested_local.cwd.clone();
        environments[0].workspace_roots = requested_local.workspace_roots.clone();
        return Ok(TurnEnvironmentSelections {
            legacy_fallback_cwd: requested.legacy_fallback_cwd.clone(),
            environments,
            implicit_selection: current.implicit_environment_selection,
        });
    }
    Err(ConstraintError::InvalidValue {
        field_name: "environments",
        candidate: "local workspace update".to_string(),
        allowed: "current local primary and unchanged secondary workspaces".to_string(),
        requirement_source: codex_config::RequirementSource::Unknown,
    })
}

fn validate_environment_config(
    selection: &TurnEnvironmentSelection,
    config: &EnvironmentConfig,
    features: &ManagedFeatures,
) -> CodexResult<()> {
    if features.enabled(Feature::CodexHooks) {
        codex_hooks::validate_environment_hooks(
            &selection.environment_id,
            &selection.cwd,
            &config.environment_hooks,
        )
        .map_err(|error| CodexErr::InvalidRequest(error.to_string()))?;
    }
    if let Some(policy) = config.network_policy.as_ref() {
        if selection.environment_id == LOCAL_ENVIRONMENT_ID {
            return Err(CodexErr::InvalidRequest(
                "attachment-owned network policy requires a remote executor".to_string(),
            ));
        }
        if config
            .exec_policy
            .as_ref()
            .is_some_and(|policy| !policy.as_ref().network_rules().is_empty())
        {
            return Err(CodexErr::InvalidRequest(
                "environment network restrictions must use network_policy".to_string(),
            ));
        }
        // Validate owner policy on its own; controller compatibility is checked at execution.
        NetworkProxySpec::for_environment(
            /*controller*/ None,
            policy,
            config.permission_profile.permission_profile(),
            &Policy::empty(),
            codex_network_proxy::LocalBindingPolicy::DefaultFalse,
        )
        .map_err(|error| {
            CodexErr::InvalidRequest(format!("invalid environment network policy: {error}"))
        })?;
    }
    if config.selected_capability_roots.len() > MAX_SELECTED_CAPABILITY_ROOTS {
        return Err(CodexErr::InvalidRequest(format!(
            "environment readiness contains more than {MAX_SELECTED_CAPABILITY_ROOTS} selected capability roots"
        )));
    }
    if config
        .exec_policy
        .as_ref()
        .is_some_and(|policy| !policy.as_ref().get_allowed_prefixes().is_empty())
    {
        return Err(CodexErr::InvalidRequest(
            "environment command policy cannot contain allow rules".to_string(),
        ));
    }

    let mut root_ids = HashSet::with_capacity(config.selected_capability_roots.len());
    for root in &config.selected_capability_roots {
        let CapabilityRootLocation::Environment { environment_id, .. } = &root.location;
        if root.id.trim().is_empty()
            || environment_id != &selection.environment_id
            || !root_ids.insert(root.id.as_str())
        {
            return Err(CodexErr::InvalidRequest(format!(
                "selected capability roots must have unique non-empty IDs and belong to environment `{}`",
                selection.environment_id
            )));
        }
    }
    Ok(())
}

enum ConfigUpdateSource {
    Direct,
    Inherited,
}

impl Session {
    /// Installs only eligibility validated against the child's unchanged settings.
    pub(crate) async fn install_deferred_owner_secondaries(
        &self,
        expected: &ThreadSettingsSnapshot,
        inherited: &TurnEnvironmentSnapshot,
    ) -> bool {
        let mut state = self.state.lock().await;
        if self.shutting_down.is_cancelled() {
            return false;
        }
        let configuration = &mut state.session_configuration;
        if configuration.thread_settings_snapshot(&configuration.environments) != *expected {
            return false;
        }
        let candidates = inherited
            .child_default_secondaries(&self.services.turn_environments.environment_manager());
        let installed = merge_deferred_default_secondaries(
            &mut configuration.default_secondary_environments,
            &configuration.environments,
            candidates,
        );
        configuration.retain_default_secondary_environments();
        installed
    }

    /// Install a selected executor only for the still-active turn's next model step.
    pub(crate) async fn verify_requested_default_secondary(
        &self,
        turn: &Arc<TurnContext>,
        rejection: &TurnEnvironmentSelection,
        step: &Arc<crate::session::step_context::StepContext>,
        cancelled: &CancellationToken,
    ) -> Result<bool, String> {
        let current = || async {
            self.turn_context_for_sub_id(&turn.sub_id)
                .await
                .is_some_and(|active| Arc::ptr_eq(&active, turn))
        };
        if !current().await {
            return Ok(false);
        }
        let guard = if rejection.config == EnvironmentConfigState::StartupUnavailable {
            self.services
                .turn_environments
                .verify_requested_default_secondary(&turn.config, rejection, &turn.sub_id, cancelled)
                .await
        } else {
            Err(OnDemandFailure::Ineligible(
                "The worker was not deferred at startup.",
            ))
        };
        let guard = match guard {
            Ok(guard) => guard,
            Err(error) if current().await && !cancelled.is_cancelled() => {
                let reason = match error {
                    OnDemandFailure::Ineligible(detail) => {
                        let message =
                            ineligible_selection_message(turn.session_source.is_non_root_agent());
                        return Err(format!("{message} {detail}"));
                    }
                    OnDemandFailure::RegistrationChanged => {
                        "No usable execution environment: the captured worker registration is no longer current. Fresh verification is required."
                    }
                    OnDemandFailure::InstructionIo(kind) => {
                        secondary_instruction_failure_message(kind)
                    }
                    OnDemandFailure::Incomplete => {
                        "No usable execution environment: worker verification did not complete. Retry this worker when it is ready."
                    }
                };
                return Err(reason.to_string());
            }
            Err(_) => return Ok(false),
        };
        let prior_instructions = step.loaded_agents_md.as_ref();
        let snapshot = self
            .services
            .turn_environments
            .snapshot_for_on_demand(&guard);
        let expected = snapshot
            .turn_environments()
            .find(|environment| environment.selection.environment_id == rejection.environment_id)
            .and_then(|environment| environment.verified_project_instructions.clone());
        let Some(expected) = expected else {
            return Ok(false);
        };
        let empty = crate::agents_md::LoadedAgentsMd::default();
        let mut prior =
            std::borrow::Cow::Borrowed(prior_instructions.map(Arc::as_ref).unwrap_or(&empty));
        if step.environments.environments.iter().any(|slot| {
            matches!(
                slot,
                crate::environment_selection::TurnEnvironmentState::Ready(_)
            ) && slot.rejection_for_verification(&rejection.environment_id) == Some(rejection)
        }) {
            prior
                .to_mut()
                .remove_project_entries(&rejection.environment_id);
        }
        for id in step.environments.revoked_secondary_ids(&snapshot) {
            prior.to_mut().remove_project_entries(id);
        }
        if !prior.can_include_project_entries(&expected, turn.config.project_doc_max_bytes) {
            return Err(crate::agents_md::VerifiedInstructionBudgetExceeded {
                environment_id: rejection.environment_id.clone(),
            }
            .to_string());
        }
        if !self
            .services
            .agents_md_manager
            .prime_verified_secondary(
                &turn.config,
                &step.environments,
                prior_instructions,
                &snapshot,
                &rejection.environment_id,
                &expected,
            )
            .await
        {
            return Ok(false);
        }
        if !self
            .services
            .turn_environments
            .snapshot_for_on_demand(&guard)
            .turn_environments()
            .any(|environment| {
                environment.selection.environment_id == rejection.environment_id
                    && environment.environment().check_connected_view().is_ok()
            })
        {
            return Ok(false);
        }
        let Some(selected) = snapshot
            .turn_environments()
            .find(|environment| environment.selection.environment_id == rejection.environment_id)
        else {
            return Ok(false);
        };
        if !guard.requires_empty_mcp() {
            if !current().await
                || !self.services.turn_environments.commit_on_demand(
                    guard,
                    &turn.sub_id,
                    selected.environment(),
                    cancelled,
                )
            {
                return Ok(false);
            }
            self.mark_mcp_runtime_dirty(McpRefreshReason::RequestedWorkerVerified);
            return Ok(true);
        }
        let selected_environment = Arc::clone(selected.environment());
        {
            if turn
                .config
                .features
                .enabled(Feature::ExecutorCapabilityDiscoveryV2)
                || self.isolation == codex_extension_api::SessionIsolation::Isolated
                || self
                    .services
                    .mcp_thread_init
                    .get::<crate::mcp::McpServersDisabled>()
                    .is_some()
                || !self.services.mcp_manager.unchanged_by_rootless_executor(
                    &self.services.thread_extension_data,
                    step.mcp.config(),
                )
                || !selected.environment().has_static_empty_capability_roots()
                || !selected.config().selected_capability_roots.is_empty()
                || !snapshot.selected_capability_roots().is_empty()
                || snapshot.turn_environments().any(|environment| {
                    !environment
                        .config_origin
                        .selected_capability_roots(environment.environment(), environment.config())
                        .is_empty()
                })
            {
                return Ok(false);
            }
            let deadline = tokio::time::Instant::now()
                + crate::environment_selection::ON_DEMAND_SECONDARY_DISCOVERY_BUDGET;
            if crate::environment_selection::read_optional_mcp_retaining_permit(
                Arc::clone(&selected_environment),
                selected.cwd().clone(),
                cancelled,
                deadline,
            )
            .await
            .is_none()
            {
                return Ok(false);
            }
            let required = step.mcp.validate_empty_target_recovery(
                &rejection.environment_id,
                &step.required_mcp_servers,
                !step.required_mcp_plugins.is_empty(),
            );
            let valid = tokio::select! {
                _ = cancelled.cancelled() => false,
                result = tokio::time::timeout_at(deadline, required) => {
                    result.is_ok_and(|result| result.is_ok())
                }
            };
            if !valid || !guard.mark_empty_mcp_verified(cancelled) {
                return Ok(false);
            }
        }
        if !self
            .services
            .turn_environments
            .snapshot_for_on_demand(&guard)
            .turn_environments()
            .any(|environment| {
                environment.selection.environment_id == rejection.environment_id
                    && environment.environment().check_connected_view().is_ok()
            })
        {
            return Ok(false);
        }
        if !current().await || cancelled.is_cancelled() {
            return Ok(false);
        }
        let active = self.active_turn.lock().await;
        // Keep settings updates serialized with the final worker publication.
        let _state = self.state.lock().await;
        if !active
            .as_ref()
            .and_then(|active| active.task.as_ref())
            .is_some_and(|task| {
                Arc::ptr_eq(&task.turn_context, turn) && !task.cancellation_token.is_cancelled()
            })
            || self.shutting_down.is_cancelled()
            || cancelled.is_cancelled()
        {
            return Ok(false);
        }
        let Some(_refresh) = self.mcp_refresh.try_acquire() else {
            return Ok(false);
        };
        let committed = self.services.auth_manager.with_cached_auth(|auth| {
            !self.mcp_refresh.is_pending()
                && self.services.mcp_manager.unchanged_by_rootless_executor(
                    &self.services.thread_extension_data,
                    step.mcp.config(),
                )
                && self.services.mcp_runtime.current_auth_matches(auth)
                && self.services.mcp_runtime.is_current_binding(&step.mcp)
                && self.services.turn_environments.commit_on_demand(
                    guard,
                    &turn.sub_id,
                    &selected_environment,
                    cancelled,
                )
        });
        if committed != Some(true) {
            return Ok(false);
        }
        self.mark_mcp_runtime_dirty(McpRefreshReason::RequestedWorkerVerified);
        Ok(true)
    }

    pub(crate) fn revoke_turn_initial_recovery(&self, turn_context: &TurnContext) {
        let initial = turn_context.initial_environments.revoke_initial_recovery();
        let on_demand = self
            .services
            .turn_environments
            .revoke_on_demand_for_turn(&turn_context.sub_id, None);
        if initial || on_demand {
            self.mark_mcp_runtime_dirty(crate::McpRefreshReason::CurrentEnvironmentsChanged);
        }
    }

    pub(super) fn apply_session_settings(
        &self,
        current: &SessionConfiguration,
        updates: &SessionSettingsUpdate,
    ) -> ConstraintResult<SessionConfiguration> {
        let current_environments = &current.environments;
        let adjusted;
        let retain_initial_rejection = updates.retain_default_secondaries
            && updates.environments.as_ref().is_some_and(|requested| {
                requested.environments.first().is_some_and(|primary| {
                    primary.environment_id == LOCAL_ENVIRONMENT_ID
                        && primary.config == EnvironmentConfigState::FromThread
                }) && requested.environments.iter().skip(1).any(|environment| {
                    environment.config == EnvironmentConfigState::StartupUnavailable
                })
            });
        let updates = if (updates.preserve_secondary_workspaces || retain_initial_rejection)
            && let Some(environments) = &updates.environments
        {
            // Recheck under the settings lock so a stale request cannot restore a removed binding.
            adjusted = SessionSettingsUpdate {
                environments: Some(update_local_workspace(current, environments)?),
                ..updates.clone()
            };
            &adjusted
        } else {
            updates
        };
        if let Some(environments) = &updates.environments {
            if let Some(result) = update_secondary_directory(current, updates, environments) {
                return result;
            }
            ensure_configs_stay_owner_provided(current_environments, &environments.environments)?;
        }

        if updates.permission_profile.is_none() && updates.sandbox_policy.is_none() {
            return current.apply(updates, current_environments);
        }

        // Normalize a copy so preview leaves compatibility input available for admission.
        let mut updates = updates.clone();
        let sandbox_policy = updates.sandbox_policy.take();
        let current_file_system = if current_environments.len() == 1 {
            current.file_system_sandbox_policy(current_environments)
        } else {
            // Keep workspace denials symbolic so each executor expands them against its own roots.
            // TODO(anp): Render these denials against each selected environment's workspace roots.
            current.permission_profile().file_system_sandbox_policy()
        };
        if let Some(profile) = updates.permission_profile.take() {
            // Infer identity from the requested profile before merging current denials.
            updates.active_permission_profile = updates.active_permission_profile.or_else(|| {
                (profile == current.permission_profile())
                    .then(|| current.active_permission_profile())
                    .flatten()
            });
            let (mut file_system, network) = profile.to_runtime_permissions();
            file_system.preserve_deny_read_restrictions_from(&current_file_system);
            updates.permission_profile = Some(
                PermissionProfile::from_runtime_permissions_with_enforcement(
                    profile.enforcement(),
                    &file_system,
                    network,
                ),
            );
        } else if let Some(policy) = sandbox_policy {
            let cwd = updates.environments.as_ref().map_or_else(
                || current.cwd(),
                |environments| &environments.legacy_fallback_cwd,
            );
            let file_system =
                FileSystemSandboxPolicy::from_legacy_sandbox_policy_preserving_deny_entries(
                    &policy,
                    cwd,
                    &current_file_system,
                );
            updates.permission_profile = Some(
                PermissionProfile::from_runtime_permissions_with_enforcement(
                    SandboxEnforcement::from_legacy_sandbox_policy(&policy),
                    &file_system,
                    NetworkSandboxPolicy::from(&policy),
                ),
            );
            updates.active_permission_profile = None;
            updates.profile_workspace_roots = Some(Vec::new());
        }
        current.apply(&updates, current_environments)
    }

    /// Activates the environments accepted for a new task. Configuration may have arrived for
    /// those same environments while its settings were being prepared.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "do not change environments while another task is running"
    )]
    pub(super) async fn activate_turn_environments(
        &self,
        configuration: &SessionConfiguration,
        allow_initial_default_recovery: bool,
    ) -> TurnEnvironmentSnapshot {
        let (snapshot, admissions) = {
            let active = self.active_turn.lock().await;
            let state = self.state.lock().await;
            let mut admissions = None;
            // Another task may have started while this one was preparing its settings.
            if active.as_ref().is_none_or(|turn| turn.task.is_none()) {
                let mut environments = configuration.environments.clone();
                let latest_environments = &state.session_configuration.environments;
                for environment in &mut environments {
                    if let Some(latest) = latest_environments
                        .iter()
                        .find(|latest| latest.has_same_workspace(environment))
                    {
                        environment.config = latest.config.clone();
                    }
                }
                // Apply the saved defaults even if this turn selects the same environments.
                let active_defaults = configuration.inferred_environment_config();
                let saved = &state.session_configuration;
                let eligible_initial_recovery = allow_initial_default_recovery
                    && saved.inferred_environment_config() == active_defaults;
                self.services
                    .turn_environments
                    .set_active_thread_defaults(active_defaults);
                self.services
                    .turn_environments
                    .activate_selections(&environments);
                let defaults = configuration.default_secondary_environments.iter().filter(|default| {
                    match default {
                        DefaultSecondaryEnvironment::Ready(_) => true,
                        DefaultSecondaryEnvironment::InitiallyUnavailable(original) => {
                            eligible_initial_recovery
                                && saved.default_secondary_environments.iter().any(|current| {
                                    matches!(current, DefaultSecondaryEnvironment::InitiallyUnavailable(current)
                                        if Arc::ptr_eq(original, current))
                                })
                        }
                    }
                }).cloned().collect::<Vec<_>>();
                admissions = self
                    .services
                    .turn_environments
                    .begin_default_secondary_admissions_for_owner(
                        self.services.auth_manager.auth_owner(),
                        &environments,
                        &defaults,
                    );
            }
            (self.services.turn_environments.snapshot_now(), admissions)
        };
        if let Some(admissions) = admissions {
            self.mark_mcp_runtime_dirty(crate::McpRefreshReason::CurrentEnvironmentsChanged);
            let config = Self::build_effective_session_config(configuration);
            let snapshot = self
                .services
                .turn_environments
                .verify_default_secondaries(&config, admissions, snapshot)
                .await;
            self.mark_mcp_runtime_dirty(crate::McpRefreshReason::CurrentEnvironmentsChanged);
            snapshot
        } else {
            self.services
                .turn_environments
                .resolve_snapshot(snapshot)
                .await
        }
    }

    /// Applies an explicit workspace tool transition to the running task, unlike ordinary
    /// settings updates, which only select environments for the next task. Existing steps
    /// retain their captured environments while later steps read `ThreadEnvironments`.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "workspace selection and task validation must use the same state version"
    )]
    pub(crate) async fn activate_workspace_environments(
        &self,
        turn: &Arc<TurnContext>,
        configuration: &SessionConfiguration,
    ) -> CodexResult<TurnEnvironmentSnapshot> {
        let (task_done, cancellation_token, selections, snapshot) = {
            let active = self.active_turn.lock().await;
            let task = active
                .as_ref()
                .and_then(|active| active.task.as_ref())
                .filter(|task| {
                    Arc::ptr_eq(&task.turn_context, turn) && !task.cancellation_token.is_cancelled()
                })
                .ok_or(CodexErr::TurnAborted)?;
            let state = self.state.lock().await;
            if state.session_configuration.environments != configuration.environments {
                return Err(CodexErr::InvalidRequest(
                    "workspace settings changed while preparing the transition".to_string(),
                ));
            }
            self.mark_mcp_runtime_dirty(crate::McpRefreshReason::CurrentEnvironmentsChanged);
            self.services
                .turn_environments
                .set_active_thread_defaults(configuration.inferred_environment_config());
            self.services
                .turn_environments
                .update_selections(&configuration.environments);
            (
                Arc::clone(&task.done),
                task.cancellation_token.clone(),
                self.services.turn_environments.selections(),
                self.services.turn_environments.snapshot(),
            )
        };
        let environments = snapshot.or_cancel(&cancellation_token).await?;
        for environment in environments.starting() {
            environment
                .wait_until_ready()
                .or_cancel(&cancellation_token)
                .await?
                .map_err(|error| {
                    CodexErr::InvalidRequest(format!(
                        "could not prepare the linked worktree environment: {error}"
                    ))
                })?;
        }
        // A second shared snapshot could adopt a newer, unrelated workspace selection.
        let environments = environments.refresh_readiness();
        let active = self.active_turn.lock().await;
        active
            .as_ref()
            .and_then(|active| active.task.as_ref())
            .filter(|task| {
                Arc::ptr_eq(&task.done, &task_done)
                    && Arc::ptr_eq(&task.turn_context, turn)
                    && !task.cancellation_token.is_cancelled()
            })
            .ok_or(CodexErr::TurnAborted)?;
        let state = self.state.lock().await;
        if state.session_configuration.environments != configuration.environments
            || self.services.turn_environments.selections() != selections
        {
            return Err(CodexErr::InvalidRequest(
                "workspace settings changed while preparing the transition".to_string(),
            ));
        }
        // The manager already owns the selection and readiness. Publishing this captured snapshot
        // back into the turn could overwrite a newer environment or sparse model-settings update.
        Ok(environments)
    }

    pub(crate) async fn environment_ready(
        &self,
        selection: &TurnEnvironmentSelection,
        config: EnvironmentConfig,
    ) -> CodexResult<()> {
        self.update_environment_configuration(selection, Ok(config), ConfigUpdateSource::Direct)
            .await
    }

    pub(crate) async fn environment_failed(
        &self,
        selection: &TurnEnvironmentSelection,
        error: String,
    ) -> CodexResult<()> {
        self.update_environment_configuration(selection, Err(error), ConfigUpdateSource::Direct)
            .await
    }

    /// Installs the original owner's first result through this session's usual configuration checks.
    pub(super) fn follow_inherited_environment_configurations(self: &Arc<Self>) {
        for (selection, configuration) in self.services.turn_environments.inherited_configurations()
        {
            let session = Arc::downgrade(self);
            let mut status = self.agent_status.subscribe();
            drop(tokio::spawn(async move {
                let result = tokio::select! {
                    result = configuration => result,
                    _ = status.wait_for(|status| matches!(status, AgentStatus::Shutdown)) => return,
                };
                let Some(session) = session.upgrade() else {
                    return;
                };
                let apply = |result| {
                    session.update_environment_configuration(
                        &selection,
                        result,
                        ConfigUpdateSource::Inherited,
                    )
                };
                if let Err(error) = apply(result).await {
                    // Unlike the external owner, no one will retry this child's one-time update.
                    let _ = apply(Err(error.to_string())).await;
                }
            }));
        }
    }

    /// Records configuration, or a failure to obtain it, for this environment and workspace.
    /// The running turn and future turns may use different environments. Update the matching
    /// selection or selections so work already waiting can still finish, and check successful
    /// configuration before saving either list.
    async fn update_environment_configuration(
        &self,
        selection: &TurnEnvironmentSelection,
        result: Result<EnvironmentConfig, String>,
        source: ConfigUpdateSource,
    ) -> CodexResult<()> {
        let mut state = self.state.lock().await;
        if self.shutting_down.is_cancelled() {
            return Err(CodexErr::InvalidRequest(
                "environment configuration cannot change while the session is shutting down"
                    .to_string(),
            ));
        }
        let mut current = self.services.turn_environments.selections();
        let mut future = state.session_configuration.environments.clone();
        let inherited = matches!(source, ConfigUpdateSource::Inherited);
        let matches = |environment: &TurnEnvironmentSelection| {
            environment.has_same_workspace(selection)
                && (!inherited || matches!(environment.config, EnvironmentConfigState::Pending))
        };
        let (active, configured) = self
            .services
            .turn_environments
            .configuration_targets(selection, inherited);
        let environments = (
            current.iter_mut().find(|env| active && matches(env)),
            future.iter_mut().find(|env| configured && matches(env)),
        );
        // Ignore the parent's result if neither the running turn nor future turns are still
        // waiting for this environment's configuration.
        if inherited && matches!(environments, (None, None)) {
            self.services
                .turn_environments
                .finish_inherited_configuration(selection);
            return Ok(());
        }
        if let Ok(config) = &result {
            // Return the specific readiness error before applying session-level constraints.
            validate_environment_config(selection, config, &self.features)?;
        }
        let (current_environment, future_environment) = match environments {
            (None, None) => {
                return Err(CodexErr::InvalidRequest(format!(
                    "environment `{}` is not selected on this thread with the requested workspace",
                    selection.environment_id
                )));
            }
            (Some(current), Some(future)) if current.config != future.config => {
                // Update the selection still waiting for configuration. If neither is waiting,
                // keep the existing behavior of updating the current one.
                if matches!(future.config, EnvironmentConfigState::Pending) {
                    (None, Some(future))
                } else {
                    (Some(current), None)
                }
            }
            (Some(current), future) => (Some(current), future),
            (None, Some(future)) => (None, Some(future)),
        };
        let successful = result.is_ok();
        let config = match result {
            Ok(config) => EnvironmentConfigState::Ready(config),
            Err(error) => EnvironmentConfigState::Failed(error),
        };
        let update_current = current_environment.is_some();
        let update_future = future_environment.is_some();

        if let Some(environment) = current_environment {
            environment.config = config.clone();
        }
        if let Some(environment) = future_environment {
            environment.config = config;
        }
        if successful {
            let validate = |environments: &[TurnEnvironmentSelection]| {
                state
                    .session_configuration
                    .validate(environments)
                    .map_err(|error| CodexErr::InvalidRequest(error.to_string()))
            };
            if update_current {
                validate(&current)?;
            }
            if update_future && (!update_current || current != future) {
                validate(&future)?;
            }
        }

        state.session_configuration.environments = future;
        let previous_defaults = state
            .session_configuration
            .default_secondary_environments
            .clone();
        // An accepted owner decision revokes recovery even when it updated only the active row.
        state
            .session_configuration
            .default_secondary_environments
            .retain(|default| {
                !matches!(default, DefaultSecondaryEnvironment::InitiallyUnavailable(original)
                if original.rejection.has_same_workspace(selection))
            });
        state
            .session_configuration
            .retain_default_secondary_environments();
        SessionConfiguration::revoke_removed_initial_recoveries(
            &previous_defaults,
            &state.session_configuration.default_secondary_environments,
        );
        if update_future {
            self.services
                .turn_environments
                .update_configured_selections(&state.session_configuration.environments);
        }
        if update_current {
            // Invalidate MCP before installed configuration can wake a waiting turn.
            self.mark_mcp_runtime_dirty(McpRefreshReason::CurrentEnvironmentsChanged);
            self.services.turn_environments.update_selections(&current);
        }
        if inherited {
            self.services
                .turn_environments
                .finish_inherited_configuration(selection);
        }
        Ok(())
    }

    /// Combines this session's persisted roots with ready environment attachments.
    pub(crate) fn inspect_selected_capability_roots(&self) -> SelectedCapabilityRootsStatus {
        self.services
            .turn_environments
            .inspect_selected_capability_roots(&self.services.selected_capability_roots)
    }
}
