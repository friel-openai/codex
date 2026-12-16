//! Restores absent agent runtimes and their recorded ancestor ownership.

use super::LocalAgentControl;
use super::ownership::ResumedThreadOwnership;
use super::ownership::normalize_resumed_session_metadata;
use super::residency::is_resident_session_source;
use super::*;
use crate::CodexThread;
pub(super) use crate::agent::history::load_agent_model_context;
use crate::agent::registry::AgentLifecycle;
use crate::agent::registry::RolloutOwner;
use crate::agent::registry::TransferredRollout;
use crate::agent::types::LiveAgent;
use crate::agents_md_manager::SessionInstructions;
use crate::codex_thread::ThreadConfigSnapshot;
use crate::config::Config;
use crate::thread_manager::LoadedSuspendedAgent;
use codex_history::RolloutItem;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::ActivePermissionProfile;
use codex_protocol::models::BUILT_IN_PERMISSION_PROFILE_WORKSPACE;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::PermissionProfileSnapshot;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadSettingsSnapshot;
use codex_thread_store::ReadThreadParams;
use codex_thread_store::StoredThread;
use codex_thread_store::ThreadMetadataPatch;
use std::collections::HashSet;
use std::sync::Arc;

/// Restores a child's recorded profile without replacing its concrete permissions.
fn saved_child_permission_profile(
    stored: &PermissionProfile,
    settings: &ThreadSettingsSnapshot,
) -> Option<PermissionProfileSnapshot> {
    if settings.permission_profile != *stored {
        return None;
    }
    let profile_roots: Vec<_> = settings
        .profile_workspace_roots
        .as_ref()?
        .iter()
        .cloned()
        .map(codex_utils_path_uri::PathUri::try_from)
        .collect::<Result<Vec<_>, _>>()
        .ok()?
        .into_iter()
        .map(codex_protocol::models::ProfileWorkspaceRoot::from)
        .collect();
    // Keep materialized permissions so a later workspace change cannot widen the child.
    Some(match &settings.active_permission_profile {
        Some(active) => PermissionProfileSnapshot::active_with_profile_workspace_roots(
            stored.clone(),
            active.clone(),
            profile_roots,
        ),
        None => {
            if !profile_roots.is_empty() {
                return None;
            }
            PermissionProfileSnapshot::legacy(stored.clone())
        }
    })
}

/// Reuse live eligibility only when current and recorded permissions and roots match.
fn matching_live_child_permission_profile(
    live: &PermissionProfileSnapshot,
    stored: &PermissionProfile,
    settings: &ThreadSettingsSnapshot,
) -> Option<PermissionProfileSnapshot> {
    let retained = saved_child_permission_profile(stored, settings)?;
    if live.active_permission_profile() != retained.active_permission_profile()
        || live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_workspace_roots(settings.workspace_roots.as_ref()?)
            != *stored
    {
        return None;
    }
    if !live
        .profile_workspace_roots()
        .iter()
        .eq(retained.profile_workspace_roots().iter())
    {
        return None;
    }
    Some(retained)
}

/// Only the same explicit, owner-deferred workers may be reverified. A saved
/// name is not authority to add a worker or to resolve an implicit selection.
fn same_deferred_workers(child: &ThreadSettingsSnapshot, owner: &ThreadSettingsSnapshot) -> bool {
    use codex_protocol::protocol::EnvironmentConfigState;
    use codex_protocol::protocol::TurnEnvironmentRequest;

    let grants = [&child.spawn_environment_ids, &owner.spawn_environment_ids];
    let (Some(child), Some(owner)) = (&child.environments, &owner.environments) else {
        return false;
    };
    let Some((primary, workers)) = child.environments.split_first() else {
        return false;
    };
    let mut seen = HashSet::new();
    !child.implicit_selection
        && !owner.implicit_selection
        && child.legacy_fallback_cwd == owner.legacy_fallback_cwd
        && !workers.is_empty()
        && child.environments.iter().all(|entry| {
            seen.insert(&entry.environment_id)
                && grants.iter().all(|ids| {
                    ids.as_ref()
                        .is_none_or(|ids| ids.contains(&entry.environment_id))
                })
        })
        && primary.environment_id == codex_exec_server::LOCAL_ENVIRONMENT_ID
        && TurnEnvironmentRequest::from(primary.clone()).config
            == EnvironmentConfigState::FromThread
        && !primary.startup_unavailable
        && owner.environments.first() == Some(primary)
        && child.environments.len() == owner.environments.len()
        && workers
            .iter()
            .zip(owner.environments.iter().skip(1))
            .all(|(saved, current)| {
                saved.environment_id != codex_exec_server::LOCAL_ENVIRONMENT_ID
                    && saved.environment_id == current.environment_id
                    && saved.cwd == current.cwd
                    && saved.workspace_roots == current.workspace_roots
                    && TurnEnvironmentRequest::from(saved.clone()).config
                        == EnvironmentConfigState::StartupUnavailable
                    && TurnEnvironmentRequest::from(current.clone()).config
                        == EnvironmentConfigState::FromThread
                    && !current.startup_unavailable
            })
}

/// A worker's restricted profile cannot protect local execution. Reject a saved
/// workspace child that could write through the owner's read-only subtree.
fn conflicts_with_owner_read_only_paths(
    child: &ThreadSettingsSnapshot,
    owner: &ThreadSettingsSnapshot,
) -> bool {
    use codex_protocol::permissions::FileSystemAccessMode;
    use codex_protocol::permissions::FileSystemPath;
    use codex_protocol::permissions::FileSystemSandboxPolicyContext;
    use codex_utils_path_uri::PathUri;

    if owner.active_permission_profile.is_some()
        || !child
            .active_permission_profile
            .as_ref()
            .is_some_and(|active| {
                active.id == BUILT_IN_PERMISSION_PROFILE_WORKSPACE && active.extends.is_none()
            })
    {
        return false;
    }
    let policy = child.permission_profile.file_system_sandbox_policy();
    let cwd = PathUri::from_abs_path(&child.cwd);
    let roots: Vec<_> = child
        .workspace_roots
        .iter()
        .flatten()
        .map(PathUri::from_abs_path)
        .collect();
    let context = FileSystemSandboxPolicyContext {
        cwd: &cwd,
        workspace_roots: &roots,
        user_home_dir: None,
        temporary_directories: None,
    };
    owner
        .permission_profile
        .file_system_sandbox_policy()
        .entries
        .iter()
        .any(|entry| {
            let FileSystemPath::Path { path } = &entry.path else {
                return false;
            };
            if entry.access != FileSystemAccessMode::Read || policy.entries.contains(entry) {
                return false;
            }
            // Check the recorded path as well as native aliases and temporary roots.
            let Ok(local) = path.to_abs_path() else {
                return true;
            };
            policy.can_write_path(path, &context)
                || policy.can_write_local_path_with_cwd(local.as_path(), child.cwd.as_path())
        })
}

/// Keep the recorded profile only if the current owner still covers its worker grants.
fn matching_inherited_child_permission_profile(
    live: &PermissionProfileSnapshot,
    stored: &PermissionProfile,
    child_settings: &ThreadSettingsSnapshot,
    parent_settings: &ThreadSettingsSnapshot,
    config: &Config,
) -> Option<PermissionProfileSnapshot> {
    if let Some(retained) = matching_live_child_permission_profile(live, stored, child_settings) {
        return Some(retained);
    }
    if !live.profile_workspace_roots().is_empty()
        || child_settings.cwd != parent_settings.cwd
        || child_settings.approval_policy != parent_settings.approval_policy
        || child_settings.approvals_reviewer != parent_settings.approvals_reviewer
        || child_settings.workspace_roots.is_none()
        || child_settings.workspace_roots != parent_settings.workspace_roots
        || child_settings.runtime_workspace_roots.is_none()
        || child_settings.runtime_workspace_roots != parent_settings.runtime_workspace_roots
        || child_settings.profile_workspace_roots.is_none()
        || child_settings.profile_workspace_roots != parent_settings.profile_workspace_roots
    {
        return None;
    }
    let retained = saved_child_permission_profile(stored, child_settings)?;
    let concrete = live
        .permission_profile()
        .clone()
        .materialize_project_roots_with_workspace_roots(child_settings.workspace_roots.as_ref()?);
    if let Some(active) = live.active_permission_profile() {
        if child_settings.active_permission_profile.is_some()
            || active.id != BUILT_IN_PERMISSION_PROFILE_WORKSPACE
            || active.extends.is_some()
            || !config.is_permission_profile_allowed(&active.id, stored)
            || concrete != *stored
        {
            return None;
        }
    } else {
        // A recorded child cannot inherit a new permission or a policy identity.
        let requirements = config.config_layer_stack.requirements_toml();
        if requirements.allowed_permission_profiles.is_some()
            || requirements.permissions.is_some()
            || parent_settings.active_permission_profile.is_some()
            || parent_settings.permission_profile != concrete
            || child_settings.requested_approvals_reviewer
                != parent_settings.requested_approvals_reviewer
            || child_settings.windows_sandbox_level != parent_settings.windows_sandbox_level
        {
            return None;
        }
        if let Some(active) = retained.active_permission_profile() {
            // The owner's legacy template must contain the full workspace
            // defaults. Never copy any extra writes or its network setting.
            if active.id != BUILT_IN_PERMISSION_PROFILE_WORKSPACE
                || active.extends.is_some()
                || !retained.profile_workspace_roots().is_empty()
                || !config.is_permission_profile_allowed(&active.id, stored)
                || !same_deferred_workers(child_settings, parent_settings)
                || !crate::environment_selection::has_workspace_defaults(live)
                || conflicts_with_owner_read_only_paths(child_settings, parent_settings)
                || PermissionProfile::workspace_write()
                    .materialize_project_roots_with_workspace_roots(
                        child_settings.workspace_roots.as_ref()?,
                    )
                    != *stored
            {
                return None;
            }
        } else if !crate::environment_selection::repeats_concrete_permissions(concrete, stored) {
            return None;
        }
    }
    Some(retained)
}

/// Checks current and recorded inheritance without assuming a missing profile's provenance.
fn profile_uses_managed_requirement(config: &Config, active: &ActivePermissionProfile) -> bool {
    let Some(managed) = config
        .config_layer_stack
        .requirements_toml()
        .permissions
        .as_ref()
    else {
        return false;
    };
    let mut pending = vec![active.id.clone()];
    pending.extend(active.extends.iter().cloned());
    let mut seen = HashSet::new();
    while let Some(name) = pending.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        if managed.profiles.contains_key(&name) {
            return true;
        }
        if let Ok(profile) = config.resolve_permission_profile(&name)
            && let Some(parent) = profile.extends
        {
            pending.push(parent);
        }
    }
    false
}

fn validate_owner_resume_version(
    version: MultiAgentVersion,
    thread_id: ThreadId,
) -> CodexResult<()> {
    if !version.uses_v2_runtime() {
        return Err(CodexErr::InvalidRequest(format!(
            "cannot resume multi-agent v2 child {thread_id}: multi-agent v2 is not enabled"
        )));
    }
    Ok(())
}

impl LocalAgentControl {
    async fn validate_resume_owner(
        &self,
        state: &Arc<ThreadManagerState>,
        owner: &Arc<CodexThread>,
        thread_id: ThreadId,
    ) -> CodexResult<()> {
        let registered_owner = state.get_thread(owner.session.thread_id).await.ok();
        if !registered_owner
            .as_ref()
            .is_some_and(|registered| Arc::ptr_eq(registered, owner))
            || !owner.is_running()
            || !owner
                .multi_agent_version()
                .is_some_and(MultiAgentVersion::uses_v2_runtime)
            || !Arc::ptr_eq(
                &self.runtime.registry,
                &owner.session.services.local_agent_runtime.registry,
            )
        {
            return Err(CodexErr::InvalidRequest(format!(
                "cannot resume multi-agent v2 child {thread_id}: parent ownership is unavailable; resume the parent first"
            )));
        }
        Ok(())
    }

    /// Rechecks a direct-resumed child's eligibility only during its parent's triggering turn.
    pub(super) async fn restore_deferred_owner_secondaries(
        &self,
        state: &Arc<ThreadManagerState>,
        child: &Arc<CodexThread>,
        owner_id: ThreadId,
        owner_config: &Config,
    ) -> bool {
        let Ok(owner) = state.get_thread(owner_id).await else {
            return false;
        };
        if self
            .validate_resume_owner(state, &owner, child.session.thread_id)
            .await
            .is_err()
            || self.validate_loaded_v2_child(child, owner_id).is_err()
        {
            return false;
        }
        let live = owner_config
            .permissions
            .permission_profile_state()
            .snapshot();
        let (mut bindings, owner_settings) = owner
            .session
            .inherited_environment_snapshot_and_settings()
            .await;
        let child_settings = child.session.thread_settings_snapshot().await;
        let child_config = child.session.get_config().await;
        if !crate::exec_policy::child_uses_parent_exec_policy(owner_config, &child_config) {
            return false;
        }
        if matching_live_child_permission_profile(
            &live,
            &owner_settings.permission_profile,
            &owner_settings,
        )
        .is_none()
        {
            return false;
        }
        let Some(retained) = matching_inherited_child_permission_profile(
            &live,
            &child_settings.permission_profile,
            &child_settings,
            &owner_settings,
            owner_config,
        ) else {
            return false;
        };
        if let Some(active) = retained.active_permission_profile() {
            if !owner_config
                .is_permission_profile_allowed(&active.id, retained.permission_profile())
            {
                return false;
            }
        } else if owner_config
            .config_layer_stack
            .requirements_toml()
            .allowed_permission_profiles
            .is_some()
            && !live.active_permission_profile().is_some_and(|active| {
                owner_config
                    .is_permission_profile_allowed(&active.id, retained.permission_profile())
            })
        {
            return false;
        }
        bindings.rebind_inherited_secondary_permission_profile(&live, &retained);
        child
            .session
            .install_deferred_owner_secondaries(&child_settings, &bindings)
            .await
    }

    /// Load ancestors first so each child inherits its actual parent's runtime and permissions.
    pub(crate) async fn load_suspended_child(
        &self,
        root: &Arc<CodexThread>,
        child_id: ThreadId,
    ) -> CodexResult<LoadedSuspendedAgent> {
        let root_id = root.startup_metadata().thread_id;
        if child_id == root_id
            || !root
                .multi_agent_version()
                .is_some_and(MultiAgentVersion::uses_v2_runtime)
        {
            return Err(CodexErr::InvalidRequest(
                "expected a named V2 descendant".to_owned(),
            ));
        }
        let state = self.runtime.upgrade()?;
        let mut chain = Vec::new();
        let mut visited = HashSet::new();
        let mut id = child_id;
        while id != root_id {
            if !visited.insert(id) {
                return Err(CodexErr::InvalidRequest(
                    "cycle in stored agent ancestry".into(),
                ));
            }
            let stored = state
                .read_stored_thread(ReadThreadParams {
                    thread_id: id,
                    include_archived: false,
                    include_history: false,
                })
                .await?;
            let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                agent_path: Some(path),
                ..
            }) = &stored.source
            else {
                return Err(CodexErr::InvalidRequest(format!(
                    "thread {id} is not a named child of {root_id}"
                )));
            };
            if stored
                .parent_thread_id
                .is_some_and(|parent| parent != *parent_thread_id)
                || stored
                    .agent_path
                    .as_deref()
                    .is_some_and(|name| name != path.as_str())
            {
                return Err(CodexErr::InvalidRequest(format!(
                    "inconsistent stored ancestry for {id}"
                )));
            }
            chain.push(id);
            id = *parent_thread_id;
        }
        chain.reverse();
        let mut thread = Arc::clone(root);
        let mut residency = None;
        for id in chain {
            let config = thread.session.get_config().await;
            // Resolve each stored ancestor through the current open membership before loading it.
            self.ensure_open_agent_known_by_id(root_id, id).await?;
            let config = config.as_ref().clone();
            let pin = self
                .ensure_v2_agent_loaded(config, id, Some(thread))
                .await?;
            thread = state.get_thread(id).await?;
            // Allow an idle ancestor to give up its slot while its child reloads at capacity.
            if id == child_id {
                residency = pin;
            }
        }
        Ok(LoadedSuspendedAgent {
            thread,
            _residency: residency,
        })
    }

    pub(super) fn resumed_agent_is_ephemeral(&self, stored_thread: &StoredThread) -> bool {
        self.runtime
            .registry
            .evicted_ephemeral(stored_thread.thread_id)
            .unwrap_or_else(|| {
                crate::goal_supervisor::is_goal_supervisor_helper_source(&stored_thread.source)
                    || matches!(
                        stored_thread.thread_source.as_ref(),
                        Some(ThreadSource::Feature(feature)) if feature == "system"
                    )
            })
    }

    pub(crate) async fn resume_agent(
        &self,
        config: Config,
        thread_id: ThreadId,
        source: SessionSource,
    ) -> CodexResult<(LiveAgent, ThreadConfigSnapshot)> {
        let manager = self.runtime.upgrade()?;
        let thread = match manager.get_thread(thread_id).await {
            Ok(thread) if thread.session.session_id() == self.session_id() => thread,
            Ok(_) => return Err(CodexErr::ThreadNotFound(thread_id)),
            Err(err) if matches!(err.details(), CodexErrorDetails::ThreadNotFound(_)) => {
                self.ensure_agent_in_session(thread_id).await?;
                if self.get_agent_metadata(thread_id).is_some() {
                    Box::pin(self.ensure_agent_loaded(config, thread_id)).await?;
                    self.maybe_start_completion_watcher_for_loaded_agent(&manager, thread_id)
                        .await;
                } else {
                    Box::pin(self.resume_owned_agent_from_rollout(config, thread_id, source))
                        .await?;
                }
                self.owned_live_thread(thread_id).await?
            }
            Err(err) => return Err(err),
        };
        let agent = LiveAgent {
            thread_id,
            metadata: self.get_agent_metadata(thread_id).unwrap_or_default(),
            status: thread.agent_status().await,
        };
        let config = thread.config_snapshot().await;
        Ok((agent, config))
    }

    async fn inherited_instructions_for_resume(
        &self,
        state: &ThreadManagerState,
        thread_id: ThreadId,
        session_source: &SessionSource,
        parent_thread_id: Option<ThreadId>,
    ) -> Option<SessionInstructions> {
        if let Some(instructions) = self.runtime.registry.evicted_instructions(thread_id) {
            return Some(instructions);
        }
        if !session_source.is_non_root_agent() {
            return None;
        }
        if let Some(parent_thread_id) = session_source.parent_thread_id().or(parent_thread_id)
            && let Ok(parent) = state.get_thread(parent_thread_id).await
        {
            return Some(parent.session.inherited_instructions().await);
        }
        self.runtime
            .shared_thread_instructions_provider
            .get()
            .map(|provider| SessionInstructions {
                thread_provider: Some(Arc::clone(provider)),
                ..Default::default()
            })
    }

    pub(crate) async fn ensure_agent_loaded(
        &self,
        config: Config,
        thread_id: ThreadId,
    ) -> CodexResult<Option<tokio::sync::OwnedRwLockReadGuard<()>>> {
        let state = self.upgrade()?;
        self.ensure_agent_known(thread_id)?;
        let lifecycle = self
            .runtime
            .registry
            .agent_lifecycle(thread_id)
            .ok_or(CodexErr::ThreadNotFound(thread_id))?;
        let _transition = lifecycle.lock_transition().await;
        let (_, residency_pin) =
            Box::pin(self.ensure_agent_loaded_locked(
                &state, config, thread_id, /*validated_owner*/ None,
            ))
            .await?;
        Ok(residency_pin)
    }

    /// Validate the selected history before normalizing an explicitly transferred agent.
    /// A rotated rollout may already contain the registered session and parent.
    pub(super) async fn registered_agent_history(
        &self,
        state: &Arc<ThreadManagerState>,
        thread_id: ThreadId,
        stored: &StoredThread,
        agent: &AgentMetadata,
    ) -> CodexResult<InitialHistory> {
        let source_parent = stored.source.parent_thread_id();
        if stored
            .parent_thread_id
            .zip(source_parent)
            .is_some_and(|(stored, source)| stored != source)
        {
            return Err(CodexErr::ThreadNotFound(thread_id));
        }
        let registered = RolloutOwner {
            session_id: self.session_id(),
            parent_thread_id: stored.parent_thread_id.or(source_parent),
        };
        let mut history = load_agent_model_context(state, thread_id, stored.history_mode).await?;
        let original = self.resume_history_owner(thread_id, &history.items).await?;
        let transfer = self
            .runtime
            .registry
            .check_rollout_owner(thread_id, registered, original)?;
        if transfer.is_some() {
            if source_parent.is_none() || stored.source.get_agent_path() != agent.agent_path {
                return Err(CodexErr::ThreadNotFound(thread_id));
            }
            normalize_resumed_session_metadata(
                &mut history.items,
                thread_id,
                &stored.source,
                registered.parent_thread_id,
                Some(agent),
                registered.session_id,
            )?;
        }
        Ok(InitialHistory::Resumed(ResumedHistory {
            history_revision: history.revision,
            conversation_id: thread_id,
            history: Arc::new(history.items),
            rollout_path: stored.rollout_path.clone(),
        }))
    }

    pub(super) async fn ensure_agent_loaded_locked(
        &self,
        state: &Arc<ThreadManagerState>,
        config: Config,
        thread_id: ThreadId,
        validated_owner: Option<&Arc<CodexThread>>,
    ) -> CodexResult<(
        MultiAgentVersion,
        Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    )> {
        let membership = self.runtime.admit_start()?;
        if let Some(owner) = validated_owner {
            self.validate_resume_owner(state, owner, thread_id).await?;
        }
        if let Ok(thread) = state.get_thread(thread_id).await {
            if thread.session.session_id() != self.session_id() {
                return Err(CodexErr::ThreadNotFound(thread_id));
            }
            if let Some(owner) = validated_owner {
                self.validate_loaded_v2_child(&thread, owner.session.thread_id)?;
            }
            self.runtime.registry.clear_evicted_instructions(thread_id);
            let residency_pin = self.runtime.pin_v2_residency(&thread).await?;
            return Ok((
                thread
                    .multi_agent_version()
                    .unwrap_or(MultiAgentVersion::V1),
                residency_pin,
            ));
        }
        let registered_agent = self
            .runtime
            .registry
            .agent_metadata_for_thread(thread_id)
            .ok_or(CodexErr::ThreadNotFound(thread_id))?;
        let lifecycle = self
            .runtime
            .registry
            .agent_lifecycle(thread_id)
            .ok_or(CodexErr::ThreadNotFound(thread_id))?;

        let stored_thread = state
            .read_stored_thread(ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await?;
        let stored_source = stored_thread.source.clone();
        let stored_parent_thread_id = stored_thread.parent_thread_id;
        let mut initial_history = self
            .registered_agent_history(state, thread_id, &stored_thread, &registered_agent)
            .await?;
        let (mut session_source, _) = initial_history
            .get_resumed_session_sources()
            .unwrap_or((stored_source.clone(), None));
        if (session_source != stored_source
            || session_source.get_agent_path() != registered_agent.agent_path)
            && let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth,
                agent_path,
                agent_nickname,
                agent_role,
            }) = stored_source
        {
            let canonical_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: stored_parent_thread_id.unwrap_or(parent_thread_id),
                depth,
                agent_path: registered_agent.agent_path.clone().or(agent_path),
                agent_nickname: registered_agent.agent_nickname.clone().or(agent_nickname),
                agent_role: registered_agent.agent_role.clone().or(agent_role),
            });
            if let InitialHistory::Resumed(resumed) = &mut initial_history {
                normalize_resumed_session_metadata(
                    Arc::make_mut(&mut resumed.history).as_mut_slice(),
                    thread_id,
                    &canonical_source,
                    canonical_source.parent_thread_id(),
                    Some(&registered_agent),
                    self.session_id(),
                )?;
            }
            session_source = canonical_source;
        }
        let multi_agent_version = state
            .effective_multi_agent_version_for_spawn(
                &initial_history,
                Some(&session_source),
                stored_parent_thread_id,
                /*forked_from_thread_id*/ None,
                &config,
            )
            .await;
        if validated_owner.is_some() {
            validate_owner_resume_version(multi_agent_version, thread_id)?;
        }
        let evicted_environments = self.runtime.registry.evicted_environments(thread_id);
        let mut config = config;
        // Follow-up delivery may come from a sibling with a different grant. For a
        // cold restricted child, restore its actual owner before intersecting the
        // saved grant with the owner's current environments.
        let mut restored_owner = None;
        if validated_owner.is_none() {
            config.spawn_environment_ids = evicted_environments
                .as_ref()
                .and_then(|evicted| evicted.config.spawn_environment_ids.clone());
            if evicted_environments.is_none()
                && initial_history.resumed_spawn_environment_ids().is_some()
            {
                validate_owner_resume_version(multi_agent_version, thread_id)?;
                let parent_id = session_source.parent_thread_id().ok_or_else(|| {
                    CodexErr::InvalidRequest(format!(
                        "missing parent for restricted child {thread_id}"
                    ))
                })?;
                if stored_parent_thread_id.is_some_and(|id| id != parent_id)
                    || initial_history
                        .get_resumed_parent_thread_id()
                        .is_some_and(|id| id != parent_id)
                {
                    return Err(CodexErr::InvalidRequest(format!(
                        "cannot resume multi-agent v2 child {thread_id}: recorded parent ownership is inconsistent"
                    )));
                }
                let owner = if let Ok(owner) = state.get_thread(parent_id).await {
                    owner
                } else {
                    let root_id = self
                        .runtime
                        .registry
                        .agent_id_for_path(&AgentPath::root())
                        .ok_or(CodexErr::ThreadNotFound(parent_id))?;
                    let root = state.get_thread(root_id).await?;
                    Box::pin(self.load_suspended_child(&root, parent_id))
                        .await?
                        .thread
                };
                self.validate_resume_owner(state, &owner, thread_id).await?;
                let turn = owner
                    .session
                    .new_turn_with_default_settings(
                        uuid::Uuid::now_v7().to_string(),
                        Default::default(),
                    )
                    .await;
                config = crate::agent::child_config::build_agent_resume_config(&turn)
                    .map_err(CodexErr::InvalidRequest)?;
                restored_owner = Some(owner);
            }
        }
        let runtime_approval_policy = config.permissions.approval_policy.value();
        let runtime_approvals_reviewer = config.approvals_reviewer;
        config.model_reasoning_effort = stored_thread.reasoning_effort.clone();
        if let Some(role) = stored_thread
            .agent_role
            .as_deref()
            .or(registered_agent.agent_role.as_deref())
        {
            crate::agent::role::apply_role_to_config(&mut config, Some(role))
                .await
                .map_err(CodexErr::InvalidRequest)?;
            // Only an owner reopening a cold child reapplies the current role's effort.
            // Message delivery and eviction restore the child's saved choice.
            if validated_owner.is_none() || evicted_environments.is_some() {
                config.model_reasoning_effort = stored_thread.reasoning_effort.clone();
            }
        }
        config.approvals_reviewer = runtime_approvals_reviewer;
        // Agent delivery inherits the sender's config, not the target's persistence policy.
        // Retain the target's own setting across eviction, including debug-materialized helpers.
        config.ephemeral = self.resumed_agent_is_ephemeral(&stored_thread);
        // Keep the saved model and provider even if the role has changed.
        if config.model_provider_id != stored_thread.model_provider {
            config.model_provider = config
                .model_providers
                .get(&stored_thread.model_provider)
                .cloned()
                .ok_or_else(|| {
                    CodexErr::InvalidRequest(format!(
                        "cannot restore agent {} because its original model provider `{}` is unavailable",
                        thread_id, stored_thread.model_provider
                    ))
                })?;
            config.model_provider_id = stored_thread.model_provider.clone();
        }
        if let Some(model) = &stored_thread.model {
            config.model = Some(model.clone());
        }
        let mut inherited_profile_rebinding = None;
        let mut captured_parent_environments = None;
        let mut deny_inherited_authority = false;
        if multi_agent_version.uses_v2_runtime()
            && let Some(evicted) = &evicted_environments
        {
            config.permissions = evicted.config.permissions.clone();
            config.approvals_reviewer = evicted.config.approvals_reviewer;
            config.requested_approvals_reviewer = evicted.config.requested_approvals_reviewer;
        } else {
            // A direct owner resume keeps the parent's current approval policy; a
            // sender-triggered resume keeps the child's recorded policy.
            config
                .permissions
                .approval_policy
                .set(if validated_owner.is_some() {
                    runtime_approval_policy
                } else {
                    stored_thread.approval_mode
                })
                .map_err(|err| {
                    CodexErr::InvalidRequest(format!(
                        "cannot restore the agent approval policy: {err}"
                    ))
                })?;
            let mut permission_profile =
                PermissionProfileSnapshot::legacy(stored_thread.permission_profile.clone());
            let mut recorded_profile_checked = false;
            if multi_agent_version.uses_v2_runtime()
                && let Some(parent_id) = session_source.parent_thread_id()
                && stored_parent_thread_id.is_none_or(|stored| stored == parent_id)
                && initial_history
                    .get_resumed_parent_thread_id()
                    .is_none_or(|recorded| recorded == parent_id)
                && let Ok(parent) = state.get_thread(parent_id).await
            {
                let live = config.permissions.permission_profile_state().snapshot();
                if let Some(settings) =
                    initial_history
                        .get_rollout_items()
                        .iter()
                        .rev()
                        .find_map(|item| match item {
                            RolloutItem::EventMsg {
                                event: EventMsg::ThreadSettingsApplied(event),
                                ..
                            } if event.thread_id == Some(thread_id) => Some(&event.thread_settings),
                            _ => None,
                        })
                {
                    recorded_profile_checked = true;
                    let (bindings, parent_settings) = parent
                        .session
                        .inherited_environment_snapshot_and_settings()
                        .await;
                    captured_parent_environments = Some(bindings);
                    // Discarding inherited workers alone still leaves the local executor.
                    if conflicts_with_owner_read_only_paths(settings, &parent_settings) {
                        return Err(CodexErr::InvalidRequest(format!(
                            "cannot restore agent {thread_id}: its workspace permissions conflict with the parent's current read-only paths"
                        )));
                    }
                    match saved_child_permission_profile(
                        &stored_thread.permission_profile,
                        settings,
                    ) {
                        Some(saved) => {
                            // The stored child policy remains subject to current managed constraints below.
                            if let Some(active) = saved.active_permission_profile()
                                && !config.is_permission_profile_allowed(
                                    &active.id,
                                    saved.permission_profile(),
                                )
                            {
                                return Err(CodexErr::InvalidRequest(format!(
                                    "cannot restore agent {thread_id}: its recorded permission profile is not allowed by current requirements"
                                )));
                            }
                            permission_profile = saved;
                        }
                        None if settings.active_permission_profile.is_some() => {
                            return Err(CodexErr::InvalidRequest(format!(
                                "cannot restore agent {thread_id}: its recorded permission profile is incomplete or inconsistent"
                            )));
                        }
                        None => {}
                    }
                    let parent_matches = matching_live_child_permission_profile(
                        &live,
                        &parent_settings.permission_profile,
                        &parent_settings,
                    )
                    .is_some();
                    let matching = matching_inherited_child_permission_profile(
                        &live,
                        &stored_thread.permission_profile,
                        settings,
                        &parent_settings,
                        &config,
                    );
                    if settings.active_permission_profile.is_none()
                        && config
                            .config_layer_stack
                            .requirements_toml()
                            .allowed_permission_profiles
                            .is_some()
                    {
                        let permitted = parent_matches
                            && live.active_permission_profile().is_some_and(|active| {
                                config.is_permission_profile_allowed(
                                    &active.id,
                                    &stored_thread.permission_profile,
                                )
                            })
                            && settings.workspace_roots.as_ref().is_some_and(|roots| {
                                live.permission_profile()
                                    .clone()
                                    .materialize_project_roots_with_workspace_roots(roots)
                                    == stored_thread.permission_profile
                            });
                        if !permitted {
                            return Err(CodexErr::InvalidRequest(format!(
                                "cannot restore agent {thread_id}: its recorded permissions cannot be verified against the current allowed profiles"
                            )));
                        }
                    }
                    let managed_profile = settings
                        .active_permission_profile
                        .as_ref()
                        .is_some_and(|active| profile_uses_managed_requirement(&config, active));
                    if managed_profile && (!parent_matches || matching.is_none()) {
                        return Err(CodexErr::InvalidRequest(format!(
                            "cannot restore agent {thread_id}: its current managed permission profile differs from the recorded permissions"
                        )));
                    }
                    if parent_matches && let Some(matching) = matching {
                        inherited_profile_rebinding = Some((live, matching));
                    } else {
                        deny_inherited_authority = true;
                    }
                } else {
                    deny_inherited_authority = true;
                }
            } else if multi_agent_version.uses_v2_runtime() {
                deny_inherited_authority = true;
            }
            if multi_agent_version.uses_v2_runtime()
                && !recorded_profile_checked
                && config
                    .config_layer_stack
                    .requirements_toml()
                    .allowed_permission_profiles
                    .is_some()
            {
                return Err(CodexErr::InvalidRequest(format!(
                    "cannot restore agent {thread_id}: its recorded permissions cannot be verified against the current allowed profiles"
                )));
            }
            config
                .permissions
                .set_permission_profile_from_session_snapshot(permission_profile)
                .map_err(|err| {
                    CodexErr::InvalidRequest(format!(
                        "cannot restore the stored agent permission profile: {err}"
                    ))
                })?;
        }
        if multi_agent_version.uses_v2_runtime() {
            config.service_tier = evicted_environments
                .as_ref()
                .filter(|evicted| evicted.has_independent_service_tier)
                .map(|evicted| evicted.config.service_tier.clone())
                .unwrap_or_else(|| self.root_service_tier());
        }
        // Reserving a resident can unload a nested parent. Capture its applied instructions
        // and attachments before a later live lookup can lose them.
        let parent_thread_id = initial_history
            .get_resumed_parent_thread_id()
            .or(stored_parent_thread_id);
        let request_country = match parent_thread_id {
            Some(parent_thread_id) => match state.get_thread(parent_thread_id).await {
                Ok(parent) => parent.config_snapshot().await.request_country,
                Err(_) => codex_protocol::RequestCountry::UNKNOWN,
            },
            None => Default::default(),
        };
        let inherited_instructions = self
            .inherited_instructions_for_resume(state, thread_id, &session_source, parent_thread_id)
            .await;
        let (prompt_cache_key, client_mcp_extensions) = if let Some(parent_thread_id) =
            parent_thread_id
            && let Ok(parent) = state.get_thread(parent_thread_id).await
        {
            (
                Some(
                    parent
                        .session
                        .services
                        .model_client
                        .prompt_cache_key_policy(),
                ),
                Some(parent.client_mcp_extensions()),
            )
        } else {
            (None, None)
        };
        let environment_selections = evicted_environments
            .as_ref()
            .map(|environments| environments.selections.clone());
        let mut inherited_environments = match evicted_environments {
            Some(environments) => Some(environments.bindings),
            None if captured_parent_environments.is_some() => captured_parent_environments,
            None => {
                self.inherited_environments_for_source(state, Some(&session_source))
                    .await
            }
        };
        let deferred_owner_secondary_eligibility = validated_owner.is_some()
            && !deny_inherited_authority
            && inherited_profile_rebinding.is_some();
        if let (Some(environments), Some((live, retained))) =
            (&mut inherited_environments, inherited_profile_rebinding)
        {
            environments.rebind_inherited_secondary_permission_profile(&live, &retained);
        }
        if deny_inherited_authority && let Some(environments) = &mut inherited_environments {
            environments.discard_inherited_environment_authority();
        }
        let inherited_exec_policy =
            inherited_exec_policy_for_source(state, Some(&session_source), &config).await;
        if let Some(owner) = validated_owner.or(restored_owner.as_ref()) {
            self.validate_resume_owner(state, owner, thread_id).await?;
            if inherited_exec_policy.is_none() {
                return Err(CodexErr::InvalidRequest(format!(
                    "cannot resume multi-agent v2 child {thread_id}: parent execution policy has changed; retry through the parent"
                )));
            }
        }
        let residency_slot = if is_resident_session_source(&session_source) {
            Some(
                self.reserve_agent_residency_slot(
                    state,
                    &config,
                    multi_agent_version,
                    &membership,
                    thread_id,
                    Some(thread_id),
                )
                .await?,
            )
        } else {
            None
        };
        match state
            .resume_thread_with_history_with_source(ResumeThreadWithHistoryOptions {
                config,
                request_country,
                prompt_cache_key,
                initial_history,
                agent_control: self.clone(),
                session_source,
                parent_thread_id,
                environment_selections,
                inherited_environments,
                inherited_instructions,
                inherited_exec_policy,
                client_mcp_extensions,
                required_session_id: Some(self.session_id()),
                inherited_thread_state: Default::default(),
            })
            .await
        {
            Ok(reloaded_thread) => {
                let runtime = self.runtime.clone();
                let state = Arc::clone(state);
                // Registration must finish even if delivery is cancelled while acquiring its pin.
                tokio::spawn(async move {
                    let _membership = membership;
                    let residency_pin = runtime.pin_v2_residency(&reloaded_thread.thread).await?;
                    runtime.registry.clear_evicted_runtime_settings(thread_id);
                    runtime.registry.clear_evicted_instructions(thread_id);
                    lifecycle.set_deferred_owner_secondary_eligibility(
                        deferred_owner_secondary_eligibility,
                    );
                    lifecycle.clear_cold_terminal_status();
                    if let Some(residency_slot) = residency_slot {
                        residency_slot.commit();
                    }
                    state.notify_thread_created(reloaded_thread.thread_id);
                    Ok((multi_agent_version, residency_pin))
                })
                .await?
            }
            Err(err) => {
                if let Ok(thread) = state.get_thread(thread_id).await {
                    if thread.session.session_id() != self.session_id() {
                        return Err(CodexErr::ThreadNotFound(thread_id));
                    }
                    self.runtime
                        .registry
                        .clear_evicted_runtime_settings(thread_id);
                    self.runtime.registry.clear_evicted_instructions(thread_id);
                    lifecycle.clear_cold_terminal_status();
                    drop(residency_slot);
                    let residency_pin = self.runtime.pin_v2_residency(&thread).await?;
                    return Ok((
                        thread
                            .multi_agent_version()
                            .unwrap_or(MultiAgentVersion::V1),
                        residency_pin,
                    ));
                }
                Err(err)
            }
        }
    }

    /// Resume a saved agent without transferring it to another session.
    pub(super) async fn resume_owned_agent_from_rollout(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
    ) -> CodexResult<ThreadId> {
        self.resume_agent_from_rollout_with_ownership_and_instructions(
            config,
            thread_id,
            session_source,
            ResumedThreadOwnership::Preserve,
            /*inherited_instructions*/ None,
            /*lifecycle*/ None,
            /*request_country_override*/ None,
        )
        .await
    }

    pub(super) async fn resume_agent_from_rollout_with_ownership_and_instructions(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
        ownership: ResumedThreadOwnership,
        inherited_instructions: Option<SessionInstructions>,
        lifecycle: Option<Arc<AgentLifecycle>>,
        request_country_override: Option<codex_protocol::RequestCountry>,
    ) -> CodexResult<ThreadId> {
        let _membership = self.runtime.admit_start()?;
        let (resumed_thread_id, _) = Box::pin(self.resume_single_agent_from_rollout(
            config,
            thread_id,
            session_source,
            ownership,
            inherited_instructions,
            lifecycle,
            request_country_override,
        ))
        .await?;
        Ok(resumed_thread_id)
    }

    async fn resume_single_agent_from_rollout(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
        ownership: ResumedThreadOwnership,
        inherited_instructions: Option<SessionInstructions>,
        lifecycle: Option<Arc<AgentLifecycle>>,
        request_country_override: Option<codex_protocol::RequestCountry>,
    ) -> CodexResult<(ThreadId, MultiAgentVersion)> {
        let membership = self.runtime.admit_start()?;
        let state = self.upgrade()?;
        let stored_thread = state
            .read_stored_thread(ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await?;
        let mut config = config;
        config.ephemeral = self.resumed_agent_is_ephemeral(&stored_thread);
        let resumed_agent_path = stored_thread
            .agent_path
            .as_deref()
            .map(AgentPath::try_from)
            .transpose()
            .map_err(|err| CodexErr::InvalidRequest(format!("invalid stored agent path: {err}")))?;
        let resumed_agent_nickname = stored_thread.agent_nickname.clone();
        let resumed_agent_role = stored_thread.agent_role.clone();
        let history =
            load_agent_model_context(&state, thread_id, stored_thread.history_mode).await?;
        let required_session_id =
            (ownership == ResumedThreadOwnership::Preserve).then_some(self.session_id());
        if let Some(session_id) = required_session_id {
            self.ensure_resume_history_in_session(thread_id, &history.items, session_id)
                .await?;
        }
        let transferred_owner = if ownership == ResumedThreadOwnership::Transfer {
            Some(self.resume_history_owner(thread_id, &history.items).await?)
        } else {
            None
        };
        let mut initial_history = InitialHistory::Resumed(ResumedHistory {
            history_revision: history.revision,
            conversation_id: thread_id,
            history: Arc::new(history.items),
            rollout_path: stored_thread.rollout_path,
        });
        let parent_thread_id = match ownership {
            ResumedThreadOwnership::Preserve => stored_thread.parent_thread_id,
            ResumedThreadOwnership::Transfer => session_source
                .parent_thread_id()
                .or(stored_thread.parent_thread_id),
        };
        let multi_agent_version = state
            .effective_multi_agent_version_for_spawn(
                &initial_history,
                Some(&session_source),
                parent_thread_id,
                /*forked_from_thread_id*/ None,
                &config,
            )
            .await;
        // Residency reservation can unload the parent before the new runtime is created.
        let inherited_instructions = match inherited_instructions {
            Some(instructions) => Some(instructions),
            None => {
                self.inherited_instructions_for_resume(
                    &state,
                    thread_id,
                    &session_source,
                    parent_thread_id,
                )
                .await
            }
        };
        let inherited_environments = self
            .inherited_environments_for_source(&state, Some(&session_source))
            .await;
        let inherited_exec_policy =
            inherited_exec_policy_for_source(&state, Some(&session_source), &config).await;
        let (prompt_cache_key, client_mcp_extensions) = if let Some(parent_thread_id) =
            parent_thread_id
            && let Ok(parent) = state.get_thread(parent_thread_id).await
        {
            (
                Some(
                    parent
                        .session
                        .services
                        .model_client
                        .prompt_cache_key_policy(),
                ),
                Some(parent.client_mcp_extensions()),
            )
        } else {
            (None, None)
        };
        let uses_residency = is_resident_session_source(&session_source);
        let residency_slot = if uses_residency {
            Some(
                self.reserve_agent_residency_slot(
                    &state,
                    &config,
                    multi_agent_version,
                    &membership,
                    thread_id,
                    Some(thread_id),
                )
                .await?,
            )
        } else {
            None
        };
        let agent_max_threads = self.runtime.subagent_limit(&config, multi_agent_version);
        let reservation_max_threads = if uses_residency {
            None
        } else {
            agent_max_threads
        };
        let mut reservation =
            if crate::goal_supervisor::is_goal_supervisor_helper_source(&session_source) {
                self.runtime.registry.reserve_uncounted_spawn_slot()
            } else {
                self.runtime
                    .registry
                    .reserve_spawn_slot(reservation_max_threads)?
            };
        let (session_source, agent_metadata) = match session_source {
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id,
                depth,
                agent_path,
                agent_role: _,
                agent_nickname: _,
            }) => self.prepare_thread_spawn(
                &mut reservation,
                &config,
                parent_thread_id,
                depth,
                agent_path.or(resumed_agent_path),
                resumed_agent_role,
                resumed_agent_nickname,
            )?,
            other => (other, AgentMetadata::default()),
        };
        if ownership == ResumedThreadOwnership::Transfer
            && let InitialHistory::Resumed(resumed) = &mut initial_history
        {
            normalize_resumed_session_metadata(
                Arc::make_mut(&mut resumed.history).as_mut_slice(),
                thread_id,
                &session_source,
                parent_thread_id,
                Some(&agent_metadata),
                if session_source.is_non_root_agent() {
                    self.session_id()
                } else {
                    SessionId::from(thread_id)
                },
            )?;
        }
        let notification_source = session_source.clone();

        let request_country = match request_country_override {
            Some(country) => country,
            None => match parent_thread_id {
                Some(parent_thread_id) => match state.get_thread(parent_thread_id).await {
                    Ok(parent) => parent.config_snapshot().await.request_country,
                    Err(_) => codex_protocol::RequestCountry::UNKNOWN,
                },
                None => Default::default(),
            },
        };

        let resumed_thread = state
            .resume_thread_with_history_with_source(ResumeThreadWithHistoryOptions {
                config: config.clone(),
                request_country,
                prompt_cache_key,
                initial_history,
                agent_control: self.clone(),
                session_source: session_source.clone(),
                parent_thread_id,
                environment_selections: None,
                inherited_environments,
                inherited_instructions,
                inherited_exec_policy,
                client_mcp_extensions,
                required_session_id,
                inherited_thread_state: Default::default(),
            })
            .await?;
        if ownership == ResumedThreadOwnership::Transfer {
            resumed_thread
                .thread
                .update_thread_metadata(
                    ThreadMetadataPatch {
                        source: Some(session_source.clone()),
                        thread_source: Some(Some(if session_source.is_non_root_agent() {
                            ThreadSource::Subagent
                        } else {
                            ThreadSource::User
                        })),
                        agent_path: Some(
                            agent_metadata.agent_path.as_ref().map(ToString::to_string),
                        ),
                        agent_nickname: Some(agent_metadata.agent_nickname.clone()),
                        agent_role: Some(agent_metadata.agent_role.clone()),
                        ..Default::default()
                    },
                    /*include_archived*/ true,
                )
                .await
                .map_err(|err| {
                    CodexErr::Fatal(format!("failed to persist resumed agent metadata: {err}"))
                })?;
        }
        let mut agent_metadata = agent_metadata;
        agent_metadata.agent_id = Some(resumed_thread.thread_id);
        if let Some(original) = transferred_owner {
            let registered = RolloutOwner {
                session_id: self.session_id(),
                parent_thread_id,
            };
            reservation.commit_with_transfer(
                agent_metadata.clone(),
                lifecycle.unwrap_or_default(),
                Some(TransferredRollout {
                    registered,
                    original,
                }),
            );
        } else if let Some(lifecycle) = lifecycle {
            reservation.commit_with_lifecycle(agent_metadata.clone(), lifecycle);
        } else {
            reservation.commit(agent_metadata.clone());
        }
        // Resumed threads are re-registered in-memory and need the same listener
        // attachment path as freshly spawned threads.
        state.notify_thread_created(resumed_thread.thread_id);
        let pathless_multi_agent_child = agent_metadata.agent_path.is_none();
        if !multi_agent_version.uses_v2_runtime()
            || pathless_multi_agent_child
            || crate::goal_supervisor::is_goal_supervisor_helper_source(&notification_source)
        {
            let child_reference = agent_metadata
                .agent_path
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| resumed_thread.thread_id.to_string());
            self.maybe_start_completion_watcher(
                resumed_thread.thread_id,
                Some(notification_source.clone()),
                child_reference,
                agent_metadata.agent_path.clone(),
            );
        }
        // Registration has already committed; repairing the persisted spawn edge is best effort.
        let _ = self
            .persist_thread_spawn_edge_for_source(
                resumed_thread.thread.config_snapshot().await.ephemeral,
                resumed_thread.thread_id,
                Some(&notification_source),
            )
            .await;
        if let Some(residency_slot) = residency_slot {
            residency_slot.commit();
        }
        self.runtime
            .registry
            .clear_evicted_instructions(resumed_thread.thread_id);

        Ok((resumed_thread.thread_id, multi_agent_version))
    }
}

#[cfg(test)]
mod owner_resume_version_tests {
    use super::*;

    #[tokio::test]
    async fn unnamed_inheritance_requires_the_recorded_concrete_profile() {
        use codex_protocol::config_types::ApprovalsReviewer;
        use codex_protocol::config_types::CollaborationMode;
        use codex_protocol::config_types::ModeKind;
        use codex_protocol::config_types::Settings;
        use codex_protocol::permissions::NetworkSandboxPolicy;
        use codex_protocol::protocol::AskForApproval;
        use codex_utils_absolute_path::AbsolutePathBuf;

        let config = crate::config::test_config().await;
        let root = AbsolutePathBuf::from_absolute_path("/legacy-worker").expect("absolute root");
        let nested =
            AbsolutePathBuf::from_absolute_path("/legacy-worker/nested").expect("absolute root");
        let other = AbsolutePathBuf::from_absolute_path("/legacy-other").expect("absolute root");
        let roots = vec![root.clone(), nested, other];
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write());
        let concrete = live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_workspace_roots(&roots);
        let settings = ThreadSettingsSnapshot {
            spawn_environment_ids: None,
            spawn_service_tier_override: None,
            model: "test-model".to_string(),
            model_provider_id: "test-provider".to_string(),
            service_tier: None,
            approval_policy: AskForApproval::Never,
            approvals_reviewer: ApprovalsReviewer::User,
            requested_approvals_reviewer: None,
            permission_profile: concrete.clone(),
            active_permission_profile: None,
            cwd: root,
            runtime_workspace_roots: Some(roots.clone()),
            environments: None,
            workspace_roots: Some(roots.clone()),
            profile_workspace_roots: Some(Vec::new()),
            windows_sandbox_level: None,
            reasoning_effort: None,
            reasoning_summary: None,
            personality: None,
            collaboration_mode: CollaborationMode {
                mode: ModeKind::Default,
                settings: Settings {
                    model: "test-model".to_string(),
                    reasoning_effort: None,
                    developer_instructions: None,
                },
            },
            disabled_plugin_ids: Vec::new(),
            guardian_retention: None,
        };
        assert!(matching_live_child_permission_profile(&live, &concrete, &settings).is_some());
        assert!(
            matching_inherited_child_permission_profile(
                &live, &concrete, &settings, &settings, &config
            )
            .is_some()
        );

        // A restored parent can record an existing concrete grant a second time.
        let mut policy = concrete.file_system_sandbox_policy();
        let grant = policy
            .entries
            .iter()
            .find(|e| {
                matches!(
                    e.path,
                    codex_protocol::permissions::FileSystemPath::Path { .. }
                ) && e.access == codex_protocol::permissions::FileSystemAccessMode::Write
            })
            .expect("concrete workspace grant")
            .clone();
        policy.entries.push(grant.clone());
        let mut parent = settings.clone();
        parent.permission_profile =
            PermissionProfile::from_runtime_permissions(&policy, concrete.network_sandbox_policy());
        let repeated = PermissionProfileSnapshot::legacy(parent.permission_profile.clone());
        assert_ne!(parent.permission_profile, concrete);
        assert!(
            matching_live_child_permission_profile(&repeated, &parent.permission_profile, &parent)
                .is_some()
        );
        assert!(matching_live_child_permission_profile(&repeated, &concrete, &settings).is_none());
        let check = |child: &ThreadSettingsSnapshot| {
            matching_inherited_child_permission_profile(
                &repeated,
                &child.permission_profile,
                child,
                &parent,
                &config,
            )
        };
        assert_eq!(
            check(&settings),
            Some(PermissionProfileSnapshot::legacy(concrete.clone()))
        );
        let mut named = settings.clone();
        named.active_permission_profile = Some(ActivePermissionProfile::new(":workspace"));
        assert!(check(&named).is_none());

        // The child was created under the built-in workspace profile. A later
        // owner turn uses the legacy sandbox API with extra local permissions.
        {
            use codex_protocol::protocol::EnvironmentConfigState;
            use codex_protocol::protocol::TurnEnvironmentSelection;
            use codex_protocol::protocol::TurnEnvironmentSelections;
            use codex_utils_path_uri::PathUri;

            let cwd = PathUri::from_abs_path(&settings.cwd);
            let local = TurnEnvironmentSelection {
                environment_id: "local".to_owned(),
                cwd: cwd.clone(),
                workspace_roots: vec![cwd],
                config: EnvironmentConfigState::FromThread,
                selected_capability_roots: Default::default(),
            };
            let worker = TurnEnvironmentSelection {
                environment_id: "worker".to_owned(),
                ..local.clone()
            };
            let selections = |worker| {
                Some(
                    TurnEnvironmentSelections::new(
                        settings.cwd.clone(),
                        vec![local.clone(), worker],
                    )
                    .into(),
                )
            };
            let mut child = named.clone();
            child.environments = selections(TurnEnvironmentSelection {
                config: EnvironmentConfigState::StartupUnavailable,
                ..worker.clone()
            });
            let mut owner = settings.clone();
            owner.environments = selections(worker);
            let extra = AbsolutePathBuf::from_absolute_path("/extra").expect("absolute");
            let legacy = PermissionProfile::workspace_write_with(
                &[extra],
                NetworkSandboxPolicy::Enabled,
                false,
                false,
            );
            owner.permission_profile = legacy
                .clone()
                .materialize_project_roots_with_workspace_roots(&roots);
            let live = PermissionProfileSnapshot::legacy(legacy);
            let resume = |candidate: &ThreadSettingsSnapshot| {
                matching_inherited_child_permission_profile(
                    &live,
                    &candidate.permission_profile,
                    candidate,
                    &owner,
                    &config,
                )
            };
            assert_eq!(
                resume(&child),
                saved_child_permission_profile(&concrete, &child)
            );
            let protected = PathUri::from_abs_path(&child.cwd.join("protected"));
            let mut restricted_fs = live.permission_profile().file_system_sandbox_policy();
            restricted_fs
                .entries
                .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
                    protected.clone().into(),
                    codex_protocol::permissions::FileSystemAccessMode::Read,
                ));
            let restricted_live =
                PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
                    &restricted_fs,
                    NetworkSandboxPolicy::Enabled,
                ));
            let mut restricted_owner = owner.clone();
            restricted_owner.permission_profile = restricted_live
                .permission_profile()
                .clone()
                .materialize_project_roots_with_workspace_roots(&roots);
            let protected_file = protected.join("nested.txt").unwrap().to_abs_path().unwrap();
            let can_write = |settings: &ThreadSettingsSnapshot| {
                settings
                    .permission_profile
                    .file_system_sandbox_policy()
                    .can_write_local_path_with_cwd(protected_file.as_path(), settings.cwd.as_path())
            };
            assert!(can_write(&child));
            assert!(!can_write(&restricted_owner));
            assert!(conflicts_with_owner_read_only_paths(
                &child,
                &restricted_owner
            ));
            assert!(
                matching_inherited_child_permission_profile(
                    &restricted_live,
                    &concrete,
                    &child,
                    &restricted_owner,
                    &config,
                )
                .is_none()
            );
            let mut restricted = child.clone();
            restricted.spawn_environment_ids = Some(vec!["local".into(), "worker".into()]);
            assert_eq!(resume(&restricted), resume(&child));
            restricted.spawn_environment_ids = Some(vec!["local".into()]);
            assert!(resume(&restricted).is_none());
            let mut changed = child.clone();
            changed.environments.as_mut().unwrap().implicit_selection = true;
            assert!(resume(&changed).is_none());
            let mut changed = child.clone();
            changed.environments.as_mut().unwrap().environments[1].startup_unavailable = false;
            assert!(resume(&changed).is_none());
            let mut changed_owner = owner.clone();
            changed_owner
                .environments
                .as_mut()
                .unwrap()
                .implicit_selection = true;
            assert!(!same_deferred_workers(&child, &changed_owner));
            let mut changed_owner = owner.clone();
            changed_owner.spawn_environment_ids = Some(vec!["local".into()]);
            assert!(!same_deferred_workers(&child, &changed_owner));

            let mut pair = child.clone();
            let mut paired_owner = owner.clone();
            for settings in [&mut pair, &mut paired_owner] {
                let entries = &mut settings.environments.as_mut().unwrap().environments;
                entries.push(entries[1].clone());
            }
            assert!(!same_deferred_workers(&pair, &paired_owner));
            for settings in [&mut pair, &mut paired_owner] {
                settings.environments.as_mut().unwrap().environments[2].environment_id =
                    "second".into();
            }
            assert!(same_deferred_workers(&pair, &paired_owner));
            pair.environments.as_mut().unwrap().environments.swap(1, 2);
            assert!(!same_deferred_workers(&pair, &paired_owner));
            let mut changed = child.clone();
            changed.environments.as_mut().unwrap().environments[1].environment_id =
                "other".to_owned();
            assert!(resume(&changed).is_none());
            let mut changed = child.clone();
            changed.environments.as_mut().unwrap().environments[1]
                .workspace_roots
                .clear();
            assert!(resume(&changed).is_none());
            let mut changed = child.clone();
            changed.active_permission_profile = Some(ActivePermissionProfile::new(":other"));
            assert!(resume(&changed).is_none());
            let mut changed = child.clone();
            changed.permission_profile = owner.permission_profile.clone();
            assert!(resume(&changed).is_none());
            let mut changed = child.clone();
            changed.approval_policy = AskForApproval::OnRequest;
            assert!(resume(&changed).is_none());
            assert!(resume(&named).is_none());
        }
        let mut different = settings.clone();
        different.runtime_workspace_roots = None;
        assert!(check(&different).is_none());
        let mut review = settings.clone();
        review.approval_policy = AskForApproval::OnRequest;
        assert!(check(&review).is_none());
        let mut missing = settings.clone();
        let mut changed_fs = concrete.file_system_sandbox_policy();
        let entry = changed_fs
            .entries
            .iter_mut()
            .find(|e| e.missing_path_behavior.is_some())
            .expect("skip absent metadata directory");
        entry.missing_path_behavior = None;
        missing.permission_profile = PermissionProfile::from_runtime_permissions(
            &changed_fs,
            concrete.network_sandbox_policy(),
        );
        assert!(check(&missing).is_none());
        let mut moved = settings.clone();
        moved.workspace_roots.as_mut().unwrap().reverse();
        assert!(check(&moved).is_none());
        let mut other_network = settings.clone();
        other_network.permission_profile = PermissionProfile::from_runtime_permissions(
            &concrete.file_system_sandbox_policy(),
            NetworkSandboxPolicy::Enabled,
        );
        assert!(check(&other_network).is_none());
        let mut other_order = settings.clone();
        let mut concrete_fs = concrete.file_system_sandbox_policy();
        concrete_fs.entries.swap(0, 1);
        other_order.permission_profile = PermissionProfile::from_runtime_permissions(
            &concrete_fs,
            concrete.network_sandbox_policy(),
        );
        assert!(check(&other_order).is_none());
        let mut removed = settings.clone();
        let mut without = concrete.file_system_sandbox_policy();
        without.entries.retain(|e| e != &grant);
        removed.permission_profile = PermissionProfile::from_runtime_permissions(
            &without,
            concrete.network_sandbox_policy(),
        );
        assert!(check(&removed).is_none());

        let extra = AbsolutePathBuf::from_absolute_path("/approved-extra").expect("absolute grant");
        let changed = PermissionProfile::workspace_write_with(
            &[extra],
            NetworkSandboxPolicy::Restricted,
            false,
            false,
        )
        .materialize_project_roots_with_workspace_roots(&roots);
        let mut changed_settings = settings.clone();
        changed_settings.permission_profile = changed.clone();
        assert!(
            matching_inherited_child_permission_profile(
                &live,
                &changed,
                &changed_settings,
                &settings,
                &config
            )
            .is_none()
        );
        assert!(
            matching_inherited_child_permission_profile(
                &live, &changed, &settings, &settings, &config
            )
            .is_none()
        );
    }

    #[tokio::test]
    async fn owner_resume_rejects_disabled_override() {
        use codex_features::Feature;
        use codex_protocol::protocol::SessionMeta;
        use codex_protocol::protocol::SessionMetaLine;

        let thread_id = ThreadId::new();
        let mut config = crate::config::test_config().await;
        let _ = config.features.disable(Feature::MultiAgentV2);
        config.agents_enabled = false;
        let history = InitialHistory::Resumed(ResumedHistory {
            history_revision: None,
            conversation_id: thread_id,
            history: Arc::new(vec![RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    session_id: thread_id.into(),
                    id: thread_id,
                    multi_agent_version: Some(MultiAgentVersion::V2),
                    ..Default::default()
                },
                git: None,
            }))]),
            rollout_path: None,
        });
        let effective = crate::session::configured_or_persisted_multi_agent_version(
            &history,
            config.multi_agent_version_override(/*selected*/ None),
        )
        .expect("configured version");
        assert_eq!(effective, MultiAgentVersion::Disabled);
        assert!(validate_owner_resume_version(effective, thread_id).is_err());
        assert!(validate_owner_resume_version(MultiAgentVersion::V2, thread_id).is_ok());
        assert!(validate_owner_resume_version(MultiAgentVersion::V3, thread_id).is_ok());
        assert!(validate_owner_resume_version(MultiAgentVersion::V1, thread_id).is_err());
    }
}
