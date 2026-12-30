use super::*;
use crate::agent::api::AgentInfo;
use crate::codex_thread::CodexThread;
use codex_protocol::error::CodexErrorDetails;
use codex_thread_store::PersistContext;
use codex_thread_store::ThreadStoreError;
use std::collections::HashMap;
use std::time::Duration;

const INTERNAL_HELPER_TURN_END_TIMEOUT: Duration = Duration::from_secs(10);
const INTERNAL_HELPER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(20);

/// Shuts down an internal helper after its terminal tool result and `TurnComplete` are durable.
///
/// The helper removes itself while its terminal turn is still active. The removed `CodexThread`
/// keeps the session reachable until that turn ends, then provides the final shutdown handle.
fn retire_removed_internal_helper(agent_id: ThreadId, thread: Arc<CodexThread>) {
    tokio::spawn(async move {
        let mut status_rx = thread.subscribe_status();
        let wait_for_terminal_status = async {
            while matches!(
                status_rx.borrow().clone(),
                AgentStatus::PendingInit | AgentStatus::Running
            ) {
                if status_rx.changed().await.is_err() {
                    break;
                }
            }
        };
        if tokio::time::timeout(INTERNAL_HELPER_TURN_END_TIMEOUT, wait_for_terminal_status)
            .await
            .is_err()
        {
            warn!(
                "internal helper {agent_id} did not finish its terminal turn within {:?}; forcing shutdown",
                INTERNAL_HELPER_TURN_END_TIMEOUT
            );
        }
        match tokio::time::timeout(INTERNAL_HELPER_SHUTDOWN_TIMEOUT, thread.shutdown_and_wait())
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                warn!("failed to shut down finished internal helper {agent_id}: {err}");
            }
            Err(_) => {
                warn!(
                    "timed out after {:?} shutting down finished internal helper {agent_id}",
                    INTERNAL_HELPER_SHUTDOWN_TIMEOUT
                );
            }
        }
    });
}

impl LocalAgentControl {
    /// Keeps raw watch access for completion checks performed under a lifecycle transition.
    pub(super) async fn subscribe_status_raw(
        &self,
        agent_id: ThreadId,
    ) -> CodexResult<tokio::sync::watch::Receiver<AgentStatus>> {
        match self.upgrade()?.get_thread(agent_id).await {
            Ok(thread) => Ok(thread.subscribe_status()),
            Err(err) if matches!(err.details(), CodexErrorDetails::ThreadNotFound(_)) => {
                let status = self
                    .runtime
                    .registry
                    .agent_lifecycle(agent_id)
                    .and_then(|lifecycle| lifecycle.cold_terminal_status())
                    .ok_or(err)?;
                Ok(tokio::sync::watch::channel(status).1)
            }
            Err(err) => Err(err),
        }
    }

    /// Submit a shutdown request for a live agent without marking it explicitly closed in
    /// persisted spawn-edge state.
    #[cfg(test)]
    pub(crate) async fn shutdown_live_agent(&self, agent_id: ThreadId) -> CodexResult<String> {
        let state = self.runtime.upgrade()?;
        let thread = state.get_thread(agent_id).await?;
        self.shutdown_live_thread(&state, &thread).await
    }

    /// Eviction and supervisor restart must not stop a replacement in another tree.
    pub(crate) async fn shutdown_registered_agent(&self, agent_id: ThreadId) -> CodexResult<()> {
        let state = self.runtime.upgrade()?;
        let thread = {
            let threads = state.threads.read().await;
            self.runtime.ensure_agent_known(agent_id)?;
            let Some(thread) = threads.get(&agent_id) else {
                self.release_agent_registration(agent_id);
                return Ok(());
            };
            if thread.session.session_id() != self.session_id()
                || !Arc::ptr_eq(
                    &self.runtime.registry,
                    &thread.session.services.local_agent_runtime.registry,
                )
            {
                return Err(CodexErr::ThreadNotFound(agent_id));
            }
            Arc::clone(thread)
        };
        self.shutdown_live_thread(&state, &thread).await.map(drop)
    }

    async fn shutdown_live_thread(
        &self,
        state: &ThreadManagerState,
        thread: &Arc<CodexThread>,
    ) -> CodexResult<String> {
        let agent_id = thread.session.thread_id;
        let lifecycle = self.runtime.registry.agent_lifecycle(agent_id).unwrap_or_default();
        let _transition = lifecycle.lock_transition().await;
        thread
            .session
            .ensure_rollout_materialized(PersistContext::Standard)
            .await;
        if let Some(live_thread) = thread.session.live_thread() {
            match live_thread.flush().await {
                Ok(()) => {}
                // Flush can also report missing metadata while a writer is still live.
                Err(ThreadStoreError::ThreadNotFound { thread_id })
                    if thread_id == agent_id
                        && (matches!(
                            live_thread.local_rollout_path().await,
                            Err(ThreadStoreError::ThreadNotFound { .. })
                        ) || !thread.is_running()) => {}
                Err(err) => return Err(std::io::Error::other(err).into()),
            }
        }
        let result = if matches!(thread.agent_status().await, AgentStatus::Shutdown) {
            Ok(String::new())
        } else {
            state
                .send_pinned_op(
                    thread,
                    Op::Shutdown {},
                    /*parent_turn_id*/ None,
                    /*root_turn_id*/ None,
                    /*residency_guard*/ None,
                    /*message_delivery*/ None,
                )
                .await
        };
        thread.wait_until_terminated().await;
        let _ = state.remove_thread_if_matches(&agent_id, thread).await;
        let threads = state.threads.read().await;
        if threads.get(&agent_id).is_none_or(|thread| {
            !Arc::ptr_eq(
                &self.runtime.registry,
                &thread.session.services.local_agent_runtime.registry,
            )
        }) {
            self.release_agent_registration(agent_id);
        }
        result
    }

    fn release_agent_registration(&self, agent_id: ThreadId) {
        self.forget_agent_residency(agent_id);
        self.runtime.registry.release_spawned_thread(agent_id);
        self.runtime.mailboxes.remove(agent_id);
    }

    pub(crate) async fn supervisor_model_rejected(&self, agent_id: ThreadId) -> bool {
        let Ok(state) = self.upgrade() else {
            return false;
        };
        let Ok(thread) = state.get_thread(agent_id).await else {
            return false;
        };
        thread.session.session_id() == self.session_id()
            && thread
                .session
                .goal_supervisor_runtime
                .model_rejected
                .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) async fn finish_internal_helper_thread(
        &self,
        agent_id: ThreadId,
    ) -> CodexResult<()> {
        let state = self.upgrade()?;
        if let Some(agent_graph_store) = state.agent_graph_store()
            && let Err(err) = agent_graph_store
                .set_thread_spawn_edge_status(
                    agent_id,
                    codex_agent_graph_store::ThreadSpawnEdgeStatus::Closed,
                )
                .await
        {
            warn!("failed to persist thread-spawn edge status for {agent_id}: {err}");
        }
        let mut flush_result = Ok(());
        if let Ok(thread) = state.get_thread(agent_id).await {
            flush_result = thread.session.flush_rollout().await;
        }
        let removed_thread = state.remove_thread(&agent_id).await;
        self.forget_agent_residency(agent_id);
        self.runtime.registry.release_spawned_thread(agent_id);
        if let Some(thread) = removed_thread {
            retire_removed_internal_helper(agent_id, thread);
        }
        flush_result?;
        Ok(())
    }

    /// Removes terminal supervisor helpers left open by an earlier process.
    ///
    /// A running helper is returned so the parent can adopt it instead of creating a duplicate.
    pub(crate) async fn reconcile_goal_supervisor_state(
        &self,
        parent_thread_id: ThreadId,
        supervisor_path: &AgentPath,
    ) -> CodexResult<Option<ThreadId>> {
        let state = self.upgrade()?;
        let mut candidate_ids = self
            .runtime
            .registry
            .agent_id_for_path(supervisor_path)
            .into_iter()
            .collect::<Vec<_>>();
        if let Some(agent_graph_store) = state.agent_graph_store() {
            let persisted_ids = agent_graph_store
                .list_thread_spawn_children(
                    parent_thread_id,
                    Some(codex_agent_graph_store::ThreadSpawnEdgeStatus::Open),
                )
                .await
                .map_err(|err| {
                    CodexErr::Fatal(format!(
                        "failed to inspect persisted supervisor state for {parent_thread_id}: {err}"
                    ))
                })?;
            for thread_id in persisted_ids {
                if !candidate_ids.contains(&thread_id) {
                    candidate_ids.push(thread_id);
                }
            }
        }

        // Identifying supervisor helpers needs source metadata, not migration of every child.
        let indexed_metadata = if let Some(state_db) = state.state_db().await {
            state_db
                .get_threads_valid(&candidate_ids)
                .await
                .map_err(|err| {
                    CodexErr::Fatal(format!(
                        "failed to read persisted supervisor metadata for {parent_thread_id}: {err}"
                    ))
                })?
        } else {
            HashMap::new()
        };
        let mut running_supervisor = None;
        for thread_id in candidate_ids {
            if !self
                .is_goal_supervisor_for_parent(
                    &state,
                    thread_id,
                    parent_thread_id,
                    indexed_metadata.get(&thread_id),
                )
                .await
            {
                continue;
            }
            if matches!(
                self.get_status(thread_id).await,
                AgentStatus::PendingInit | AgentStatus::Running
            ) {
                running_supervisor.get_or_insert(thread_id);
                continue;
            }
            if let Some(agent_graph_store) = state.agent_graph_store() {
                agent_graph_store
                    .set_thread_spawn_edge_status(
                        thread_id,
                        codex_agent_graph_store::ThreadSpawnEdgeStatus::Closed,
                    )
                    .await
                    .map_err(|err| {
                        CodexErr::Fatal(format!(
                            "failed to repair persisted supervisor state for {thread_id}: {err}"
                        ))
                    })?;
            }
            self.finish_internal_helper_thread(thread_id).await?;
        }
        Ok(running_supervisor)
    }

    async fn is_goal_supervisor_for_parent(
        &self,
        state: &Arc<ThreadManagerState>,
        thread_id: ThreadId,
        parent_thread_id: ThreadId,
        indexed_metadata: Option<&codex_state::ThreadMetadata>,
    ) -> bool {
        let source = if let Ok(thread) = state.get_thread(thread_id).await {
            thread.session.session_source().await
        } else if let Some(metadata) = indexed_metadata {
            serde_json::from_str(&metadata.source).unwrap_or(SessionSource::Unknown)
        } else {
            let Ok(stored_thread) = state
                .read_stored_thread(ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                })
                .await
            else {
                return false;
            };
            stored_thread.source
        };
        matches!(
            source,
            SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
                parent_thread_id: source_parent_thread_id,
                agent_role: Some(ref agent_role),
                ..
            }) if source_parent_thread_id == parent_thread_id
                && agent_role == crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME
        )
    }

    pub(crate) async fn goal_supervisor_parent_for_helper(
        &self,
        helper_thread_id: ThreadId,
    ) -> Option<ThreadId> {
        let state = self.upgrade().ok()?;
        let helper_thread = state.get_thread(helper_thread_id).await.ok()?;
        let snapshot = helper_thread.session.thread_config_snapshot().await;
        let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
            parent_thread_id,
            agent_role: Some(agent_role),
            ..
        }) = snapshot.session_source
        else {
            return None;
        };
        (agent_role == crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME)
            .then_some(parent_thread_id)
    }

    pub(crate) async fn finish_goal_supervisor_helper_after_followup(
        &self,
        helper_thread_id: ThreadId,
    ) -> bool {
        let Some(parent_thread_id) = self
            .goal_supervisor_parent_for_helper(helper_thread_id)
            .await
        else {
            return false;
        };
        let Ok(state) = self.upgrade() else {
            return false;
        };
        let Ok(parent_thread) = state.get_thread(parent_thread_id).await else {
            return false;
        };
        match crate::goal_supervisor::finish_supervisor_helper_after_followup(
            &parent_thread.session,
            helper_thread_id,
        )
        .await
        {
            Ok(finished) => finished,
            Err(err) => {
                warn!("failed to finish goal supervisor helper {helper_thread_id}: {err}");
                false
            }
        }
    }

    pub(crate) async fn finish_goal_supervisor_helper(&self, helper_thread_id: ThreadId) -> bool {
        let Some(parent_thread_id) = self
            .goal_supervisor_parent_for_helper(helper_thread_id)
            .await
        else {
            return false;
        };
        let Ok(state) = self.upgrade() else {
            return false;
        };
        let Ok(parent_thread) = state.get_thread(parent_thread_id).await else {
            return false;
        };
        match crate::goal_supervisor::finish_supervisor_helper(
            &parent_thread.session,
            helper_thread_id,
        )
        .await
        {
            Ok(finished) => finished,
            Err(err) => {
                warn!("failed to finish goal supervisor helper {helper_thread_id}: {err}");
                false
            }
        }
    }

    pub(crate) async fn defer_failed_goal_supervisor_helper(
        &self,
        parent_thread_id: ThreadId,
        helper_thread_id: ThreadId,
        terminal_status: AgentStatus,
    ) -> bool {
        let Ok(state) = self.upgrade() else {
            return false;
        };
        let Ok(parent_thread) = state.get_thread(parent_thread_id).await else {
            return false;
        };
        match crate::goal_supervisor::defer_failed_supervisor_helper(
            &parent_thread.session,
            helper_thread_id,
            terminal_status,
        )
        .await
        {
            Ok(deferred) => deferred,
            Err(err) => {
                warn!("failed to defer goal supervisor helper {helper_thread_id}: {err}");
                false
            }
        }
    }

    pub(crate) async fn record_goal_supervisor_followup_action(
        &self,
        parent_thread_id: ThreadId,
        delivered_parent_message: &InterAgentCommunication,
    ) -> bool {
        let Ok(state) = self.upgrade() else {
            return false;
        };
        let Ok(parent_thread) = state.get_thread(parent_thread_id).await else {
            return false;
        };
        crate::goal_supervisor::record_followup_action(
            &parent_thread.session,
            delivered_parent_message,
        )
        .await;
        true
    }

    pub(crate) async fn snooze_goal_supervisor_helper(
        &self,
        helper_thread_id: ThreadId,
        delay_seconds: u64,
        reason: Option<&str>,
    ) -> Option<u64> {
        let parent_thread_id = self
            .goal_supervisor_parent_for_helper(helper_thread_id)
            .await?;
        let state = self.upgrade().ok()?;
        let parent_thread = state.get_thread(parent_thread_id).await.ok()?;
        match crate::goal_supervisor::snooze_supervisor_helper(
            &parent_thread.session,
            helper_thread_id,
            delay_seconds,
            reason,
        )
        .await
        {
            Ok(delay_seconds) => delay_seconds,
            Err(err) => {
                warn!("failed to snooze goal supervisor helper {helper_thread_id}: {err}");
                None
            }
        }
    }

    pub(crate) async fn compact_parent_for_goal_supervisor_helper(
        &self,
        helper_thread_id: ThreadId,
    ) -> CodexResult<SupervisorParentCompactionResult> {
        let Some(parent_thread_id) = self
            .goal_supervisor_parent_for_helper(helper_thread_id)
            .await
        else {
            return Ok(SupervisorParentCompactionResult::NotSupervisorHelper);
        };
        let state = self.upgrade()?;
        let parent_thread = self.owned_live_thread(parent_thread_id).await?;
        if parent_thread.session.active_turn.lock().await.is_some() {
            return Ok(SupervisorParentCompactionResult::ParentBusy { parent_thread_id });
        }

        let submission_id = state
            .send_pinned_op(
                &parent_thread,
                Op::Compact,
                /*parent_turn_id*/ None,
                /*root_turn_id*/ None,
                /*residency_guard*/ None,
                /*message_delivery*/ None,
            )
            .await?;
        crate::goal_supervisor::record_compact_parent_context_action(&parent_thread.session).await;
        Ok(SupervisorParentCompactionResult::Submitted {
            parent_thread_id,
            submission_id,
        })
    }

    /// Mark `agent_id` as explicitly closed in persisted spawn-edge state, then shut down the
    /// agent and any live descendants reached from the in-memory tree.
    pub(crate) async fn close_agent(&self, agent_id: ThreadId) -> CodexResult<AgentInfo> {
        let state = self.runtime.upgrade()?;
        let metadata = self.get_agent_metadata(agent_id);
        let known_agent = metadata.is_some();
        let (snapshot, thread) = match state.get_thread(agent_id).await {
            Ok(thread) => {
                if thread.session.session_id() != self.session_id() {
                    return Err(CodexErr::ThreadNotFound(agent_id));
                }
                let agent = LiveAgent {
                    thread_id: agent_id,
                    metadata: metadata.unwrap_or_default(),
                    status: thread.agent_status().await,
                };
                let config = Box::new(thread.config_snapshot().await);
                if !config.ephemeral
                    && let Some(agent_graph_store) = state.agent_graph_store()
                    && let Err(err) = agent_graph_store
                        .set_thread_spawn_edge_status(
                            agent_id,
                            codex_agent_graph_store::ThreadSpawnEdgeStatus::Closed,
                        )
                        .await
                {
                    warn!("failed to persist thread-spawn edge status for {agent_id}: {err}");
                }
                (AgentInfo::Loaded { agent, config }, Some(thread))
            }
            Err(err)
                if known_agent && matches!(err.details(), CodexErrorDetails::ThreadNotFound(_)) =>
            {
                if let Some(agent_graph_store) = state.agent_graph_store()
                    && let Err(err) = agent_graph_store
                        .set_thread_spawn_edge_status(
                            agent_id,
                            codex_agent_graph_store::ThreadSpawnEdgeStatus::Closed,
                        )
                        .await
                {
                    return Err(CodexErr::Fatal(format!(
                        "failed to persist stale thread-spawn edge status for {agent_id}: {err}"
                    )));
                }
                (AgentInfo::Unloaded(metadata.unwrap_or_default()), None)
            }
            Err(err) => return Err(err),
        };
        let descendant_ids = self.runtime.live_thread_spawn_descendants(agent_id).await?;
        let result = if let Some(thread) = thread {
            self.shutdown_live_thread(&state, &thread).await.map(drop)
        } else {
            let threads = state.threads.read().await;
            if !threads.contains_key(&agent_id) {
                self.release_agent_registration(agent_id);
            }
            Ok(())
        };
        self.shutdown_descendants(descendant_ids).await?;
        match result {
            Err(err)
                if known_agent
                    && matches!(
                        err.details(),
                        CodexErrorDetails::ThreadNotFound(_) | CodexErrorDetails::InternalAgentDied
                    ) =>
            {
                Ok(snapshot)
            }
            result => result.map(|_| snapshot),
        }
    }

    /// Release an unloaded agent's slot and close any live descendants it owns.
    pub(crate) async fn close_unloaded_agent(&self, agent_id: ThreadId) -> CodexResult<AgentInfo> {
        let descendant_ids = self.runtime.live_thread_spawn_descendants(agent_id).await?;
        let state = self.runtime.upgrade()?;
        let metadata = self.runtime.ensure_agent_known(agent_id)?;
        {
            let threads = state.threads.read().await;
            if threads.contains_key(&agent_id) {
                return Err(CodexErr::ThreadNotFound(agent_id));
            }
            self.release_agent_registration(agent_id);
        }
        self.shutdown_descendants(descendant_ids).await?;
        Ok(AgentInfo::Unloaded(metadata))
    }

    /// Shut down `agent_id` and any live descendants reachable from the in-memory spawn tree.
    #[cfg(test)]
    pub(crate) async fn shutdown_agent_tree(&self, agent_id: ThreadId) -> CodexResult<String> {
        let descendant_ids = self.runtime.live_thread_spawn_descendants(agent_id).await?;
        let result = self.shutdown_live_agent(agent_id).await;
        self.shutdown_descendants(descendant_ids).await?;
        result
    }

    pub(super) async fn shutdown_descendants(&self, ids: Vec<ThreadId>) -> CodexResult<()> {
        let state = self.runtime.upgrade()?;
        for descendant_id in ids {
            let thread = match state.threads.read().await.get(&descendant_id) {
                Some(thread)
                    if !thread.session_source().is_internal()
                        && thread.session.session_id() == self.session_id() =>
                {
                    Arc::clone(thread)
                }
                Some(_) => continue,
                None => {
                    // The app-server may have unloaded this runtime. Drop its slot in this tree.
                    self.release_agent_registration(descendant_id);
                    continue;
                }
            };
            match self.shutdown_live_thread(&state, &thread).await {
                Ok(_) => {}
                Err(err)
                    if matches!(
                        err.details(),
                        CodexErrorDetails::ThreadNotFound(_) | CodexErrorDetails::InternalAgentDied
                    ) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }
}
