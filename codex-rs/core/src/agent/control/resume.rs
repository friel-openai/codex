//! Restores absent agent runtimes and their recorded ancestor ownership.

use super::LocalAgentControl;
use super::ownership::ResumedThreadOwnership;
use super::ownership::normalize_resumed_session_metadata;
use super::residency::is_resident_session_source;
use super::*;
use crate::CodexThread;
pub(super) use crate::agent::history::load_agent_model_context;
use crate::agent::registry::AgentLifecycle;
use crate::agent::types::LiveAgent;
use crate::agents_md_manager::SessionInstructions;
use crate::codex_thread::ThreadConfigSnapshot;
use crate::config::Config;
use crate::thread_manager::LoadedSuspendedAgent;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_thread_store::ReadThreadParams;
use codex_thread_store::ThreadMetadataPatch;
use std::collections::HashSet;
use std::sync::Arc;

impl LocalAgentControl {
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
            // Usually root resume registered the name from the graph. This also handles
            // stores without a graph, using the same identity restoration path.
            self.restore_agent_identities(&config, &state, vec![id])
                .await;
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
                    Box::pin(self.resume_agent_from_rollout(config, thread_id, source)).await?;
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
            Box::pin(self.ensure_agent_loaded_locked(&state, config, thread_id)).await?;
        Ok(residency_pin)
    }

    pub(super) async fn ensure_agent_loaded_locked(
        &self,
        state: &Arc<ThreadManagerState>,
        config: Config,
        thread_id: ThreadId,
    ) -> CodexResult<(
        MultiAgentVersion,
        Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    )> {
        let membership = self.runtime.admit_start()?;
        if let Ok(thread) = state.get_thread(thread_id).await {
            if thread.session.session_id() != self.session_id() {
                return Err(CodexErr::ThreadNotFound(thread_id));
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

        let stored_thread = state
            .read_stored_thread(ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await?;
        let stored_source = stored_thread.source.clone();
        let stored_parent_thread_id = stored_thread.parent_thread_id;
        let history =
            load_agent_model_context(state, thread_id, stored_thread.history_mode).await?;
        self.ensure_resume_history_in_session(thread_id, &history.items, self.session_id())
            .await?;
        let mut initial_history = InitialHistory::Resumed(ResumedHistory {
            history_revision: history.revision,
            conversation_id: thread_id,
            history: Arc::new(history.items),
            rollout_path: stored_thread.rollout_path.clone(),
        });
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
        let mut config = config;
        let runtime_approvals_reviewer = config.approvals_reviewer;
        if let Some(role) = stored_thread
            .agent_role
            .as_deref()
            .or(registered_agent.agent_role.as_deref())
        {
            crate::agent::role::apply_role_to_config(&mut config, Some(role))
                .await
                .map_err(CodexErr::InvalidRequest)?;
        }
        config.approvals_reviewer = runtime_approvals_reviewer;
        // Role configuration supplies the agent-specific defaults. Persisted execution settings
        // remain authoritative when a cold agent is loaded into a later root session.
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
        if let Some(model) = &stored_thread.model {
            config.model = Some(model.clone());
        }
        config.model_reasoning_effort = stored_thread.reasoning_effort.clone();
        config
            .permissions
            .approval_policy
            .set(stored_thread.approval_mode)
            .map_err(|err| {
                CodexErr::InvalidRequest(format!(
                    "cannot restore the stored agent approval policy: {err}"
                ))
            })?;
        config
            .permissions
            .set_permission_profile_from_session_snapshot(
                crate::config::PermissionProfileSnapshot::legacy(
                    stored_thread.permission_profile.clone(),
                ),
            )
            .map_err(|err| {
                CodexErr::InvalidRequest(format!(
                    "cannot restore the stored agent permission profile: {err}"
                ))
            })?;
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
        let evicted_environments = self.runtime.registry.evicted_environments(thread_id);
        let environment_selections = evicted_environments
            .as_ref()
            .map(|environments| environments.selections.clone());
        let inherited_environments = match evicted_environments {
            Some(environments) => Some(environments.bindings),
            None => {
                self.inherited_environments_for_source(state, Some(&session_source))
                    .await
            }
        };
        let inherited_exec_policy =
            inherited_exec_policy_for_source(state, Some(&session_source), &config).await;
        let residency_slot = if is_resident_session_source(&session_source) {
            Some(
                self.reserve_agent_residency_slot(
                    state,
                    &config,
                    multi_agent_version,
                    &membership,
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
                    runtime.registry.clear_evicted_environments(thread_id);
                    runtime.registry.clear_evicted_instructions(thread_id);
                    if let Some(residency_slot) = residency_slot {
                        residency_slot.commit(reloaded_thread.thread_id);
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
                    self.runtime.registry.clear_evicted_environments(thread_id);
                    self.runtime.registry.clear_evicted_instructions(thread_id);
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

    /// Resume an existing agent thread from a recorded rollout file.
    pub(crate) async fn resume_agent_from_rollout(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
    ) -> CodexResult<ThreadId> {
        self.resume_agent_from_rollout_with_ownership(
            config,
            thread_id,
            session_source,
            ResumedThreadOwnership::Preserve,
        )
        .await
    }

    pub(super) async fn resume_agent_from_rollout_with_ownership(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
        ownership: ResumedThreadOwnership,
    ) -> CodexResult<ThreadId> {
        self.resume_agent_from_rollout_with_ownership_and_instructions(
            config,
            thread_id,
            session_source,
            ownership,
            /*inherited_instructions*/ None,
            /*lifecycle*/ None,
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
    ) -> CodexResult<ThreadId> {
        let _membership = self.runtime.admit_start()?;
        let root_depth = thread_spawn_depth(&session_source).unwrap_or(0);
        let (resumed_thread_id, resumed_multi_agent_version) =
            Box::pin(self.resume_single_agent_from_rollout(
                config.clone(),
                thread_id,
                session_source,
                ownership,
                inherited_instructions,
                lifecycle,
            ))
            .await?;
        let state = self.upgrade()?;
        if config.multi_agent_version_from_features() == MultiAgentVersion::V2
            || resumed_multi_agent_version == MultiAgentVersion::V2
        {
            return Ok(resumed_thread_id);
        }
        Box::pin(self.register_cold_legacy_descendants(&state, &config, thread_id, root_depth))
            .await;

        Ok(resumed_thread_id)
    }

    async fn register_cold_legacy_descendants(
        &self,
        state: &Arc<ThreadManagerState>,
        config: &Config,
        root_thread_id: ThreadId,
        root_depth: i32,
    ) {
        let Some(agent_graph_store) = state.agent_graph_store() else {
            return;
        };
        let mut resume_queue = VecDeque::from([(root_thread_id, root_depth)]);
        while let Some((parent_thread_id, parent_depth)) = resume_queue.pop_front() {
            let child_ids = match agent_graph_store
                .list_thread_spawn_children(
                    parent_thread_id,
                    Some(codex_agent_graph_store::ThreadSpawnEdgeStatus::Open),
                )
                .await
            {
                Ok(child_ids) => child_ids,
                Err(err) => {
                    warn!(
                        "failed to load persisted thread-spawn children for {parent_thread_id}: {err}"
                    );
                    continue;
                }
            };
            for child_thread_id in child_ids {
                let child_depth = parent_depth + 1;
                let child_registered = if state.get_thread(child_thread_id).await.is_ok()
                    || self.get_agent_metadata(child_thread_id).is_some()
                {
                    true
                } else {
                    match Box::pin(self.register_cold_legacy_agent(
                        state,
                        config,
                        parent_thread_id,
                        child_depth,
                        child_thread_id,
                    ))
                    .await
                    {
                        Ok(()) => true,
                        Err(err) => {
                            warn!("failed to register descendant thread {child_thread_id}: {err}");
                            false
                        }
                    }
                };
                if child_registered {
                    resume_queue.push_back((child_thread_id, child_depth));
                }
            }
        }
    }

    async fn register_cold_legacy_agent(
        &self,
        state: &Arc<ThreadManagerState>,
        config: &Config,
        parent_thread_id: ThreadId,
        depth: i32,
        thread_id: ThreadId,
    ) -> CodexResult<()> {
        let stored_thread = state
            .read_stored_thread(ReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await?;
        let (source_path, source_nickname, source_role) = match stored_thread.source {
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                agent_path,
                agent_nickname,
                agent_role,
                ..
            }) => (agent_path, agent_nickname, agent_role),
            _ => (None, None, None),
        };
        let agent_path = stored_thread
            .agent_path
            .as_deref()
            .and_then(|path| AgentPath::try_from(path).ok())
            .or(source_path);
        let agent_nickname = stored_thread.agent_nickname.or(source_nickname);
        let agent_role = stored_thread.agent_role.or(source_role);
        let session_source = SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            depth,
            agent_path,
            agent_nickname,
            agent_role,
        });
        let mut reservation =
            if crate::goal_supervisor::is_goal_supervisor_helper_source(&session_source) {
                self.runtime.registry.reserve_uncounted_spawn_slot()
            } else {
                self.runtime
                    .registry
                    .reserve_spawn_slot(/*max_threads*/ None)?
            };
        let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            depth,
            agent_path,
            agent_nickname,
            agent_role,
        }) = session_source
        else {
            unreachable!("constructed a thread-spawn source")
        };
        let (session_source, mut metadata) = self.prepare_thread_spawn(
            &mut reservation,
            config,
            parent_thread_id,
            depth,
            agent_path,
            agent_role,
            agent_nickname,
        )?;
        metadata.agent_id = Some(thread_id);
        if let Err(err) = state
            .update_thread_metadata(
                thread_id,
                ThreadMetadataPatch {
                    source: Some(session_source),
                    thread_source: Some(Some(ThreadSource::Subagent)),
                    agent_path: Some(metadata.agent_path.as_ref().map(ToString::to_string)),
                    agent_nickname: Some(metadata.agent_nickname.clone()),
                    agent_role: Some(metadata.agent_role.clone()),
                    ..Default::default()
                },
                /*include_archived*/ true,
            )
            .await
        {
            warn!("failed to reconcile resumed agent metadata for {thread_id}: {err}");
        }
        reservation.commit(metadata);
        Ok(())
    }

    async fn resume_single_agent_from_rollout(
        &self,
        config: Config,
        thread_id: ThreadId,
        session_source: SessionSource,
        ownership: ResumedThreadOwnership,
        inherited_instructions: Option<SessionInstructions>,
        lifecycle: Option<Arc<AgentLifecycle>>,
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
        let required_session_id = (ownership == ResumedThreadOwnership::Preserve)
            .then_some(self.session_id());
        if let Some(session_id) = required_session_id {
            self.ensure_resume_history_in_session(thread_id, &history.items, session_id)
                .await?;
        }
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
                    Some(thread_id),
                )
                .await?,
            )
        } else {
            None
        };
        let agent_max_threads = config.effective_agent_max_threads(multi_agent_version);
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

        let request_country = match parent_thread_id {
            Some(parent_thread_id) => match state.get_thread(parent_thread_id).await {
                Ok(parent) => parent.config_snapshot().await.request_country,
                Err(_) => codex_protocol::RequestCountry::UNKNOWN,
            },
            None => Default::default(),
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
        if let Some(lifecycle) = lifecycle {
            reservation.commit_with_lifecycle(agent_metadata.clone(), lifecycle);
        } else {
            reservation.commit(agent_metadata.clone());
        }
        // Resumed threads are re-registered in-memory and need the same listener
        // attachment path as freshly spawned threads.
        state.notify_thread_created(resumed_thread.thread_id);
        let pathless_multi_agent_child = agent_metadata.agent_path.is_none();
        if multi_agent_version != MultiAgentVersion::V2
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
            residency_slot.commit(resumed_thread.thread_id);
        }
        self.runtime
            .registry
            .clear_evicted_instructions(resumed_thread.thread_id);

        Ok((resumed_thread.thread_id, multi_agent_version))
    }
}
