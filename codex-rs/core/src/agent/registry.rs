use crate::agent::types::AgentMetadata;
use crate::agents_md_manager::SessionInstructions;
use crate::config::Config;
use crate::environment_selection::TurnEnvironmentSnapshot;
use codex_protocol::AgentPath;
use codex_protocol::SessionId;
use codex_protocol::ThreadId;
use codex_protocol::error::AgentErrorContext;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result;
use codex_protocol::protocol::AgentStatus;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::TurnEnvironmentSelection;
use rand::prelude::IndexedRandom;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::Notify;
use tokio::sync::OwnedMutexGuard;

/// This structure is used to add some limits on the multi-agent capabilities for Codex. In
/// the current implementation, it limits:
/// * Total number of sub-agents (i.e. threads) per user session
///
/// This structure is shared by all agents in the same user session (because the `LocalAgentControl`
/// is).
#[derive(Default)]
pub(crate) struct AgentRegistry {
    active_agents: Mutex<ActiveAgents>,
    total_count: AtomicUsize,
}

#[derive(Default)]
struct ActiveAgents {
    agent_tree: HashMap<String, AgentMetadata>,
    thread_paths: HashMap<ThreadId, RegisteredAgent>,
    used_agent_nicknames: HashSet<String>,
    nickname_reset_count: usize,
}

/// Effective configuration and executor bindings retained while a child's runtime is unloaded.
#[derive(Clone)]
pub(crate) struct EvictedEnvironments {
    pub(crate) history_mode: codex_protocol::protocol::ThreadHistoryMode,
    pub(crate) config: Arc<Config>,
    pub(crate) has_independent_service_tier: bool,
    pub(crate) selections: Vec<TurnEnvironmentSelection>,
    pub(crate) bindings: TurnEnvironmentSnapshot,
}

/// Runtime state that survives unloading or changing an agent's registered path.
struct RegisteredAgent {
    path: String,
    /// Transfer authority belongs to this registry, not the shared transition lock.
    transferred_rollout: Option<TransferredRollout>,
    /// Serializes loaded/cold transitions without exposing runtime state in public metadata.
    lifecycle: Arc<AgentLifecycle>,
    evicted_environments: Option<EvictedEnvironments>,
    /// Keeps intentional ephemerality when a debug-materialized agent is unloaded.
    evicted_ephemeral: Option<bool>,
    /// Retains a transferred descendant's applied instructions until its first successful reload.
    evicted_instructions: Option<SessionInstructions>,
}

impl RegisteredAgent {
    fn new(path: String) -> Self {
        Self {
            path,
            transferred_rollout: None,
            lifecycle: Arc::new(AgentLifecycle::default()),
            evicted_environments: None,
            evicted_ephemeral: None,
            evicted_instructions: None,
        }
    }
}

/// Runtime coordination retained for an addressable agent after its `CodexThread` becomes cold.
#[derive(Debug, Default)]
pub(crate) struct AgentLifecycle {
    /// Guards all loaded/cold transitions and submissions that require a loaded thread.
    transition: Arc<AsyncMutex<()>>,
    /// Keeps a transactionally transferred descendant discoverable while its runtime stays cold.
    visible_when_cold: AtomicBool,
    /// A direct cold resume awaits its parent's next triggering turn before inheriting eligibility.
    deferred_owner_secondary_eligibility: AtomicBool,
    /// Preserves a terminal status after the heavy thread state is unloaded.
    cold_terminal_status: Mutex<Option<AgentStatus>>,
    /// Prevents duplicate completion watchers for one registered agent.
    completion_watcher_active: AtomicBool,
    /// Wakes input delivery after the active completion watcher finishes its transition.
    completion_watcher_finished: Notify,
}

/// A session and immediate parent must both match before history can be normalized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RolloutOwner {
    pub(super) session_id: SessionId,
    pub(super) parent_thread_id: Option<ThreadId>,
}

/// Binds an immutable rollout owner to one transferred registration, not a stored graph edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TransferredRollout {
    pub(super) registered: RolloutOwner,
    pub(super) original: RolloutOwner,
}

/// Clears the active-watcher marker even when the watcher exits through an error path.
pub(crate) struct CompletionWatcherRegistration {
    lifecycle: Arc<AgentLifecycle>,
}

impl AgentRegistry {
    pub(super) fn check_rollout_owner(
        &self,
        thread_id: ThreadId,
        registered: RolloutOwner,
        original: RolloutOwner,
    ) -> Result<Option<TransferredRollout>> {
        let transfer = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thread_paths
            .get(&thread_id)
            .and_then(|agent| agent.transferred_rollout);
        if transfer.is_some_and(|prior| prior.registered != registered)
            || (registered != original
                && transfer
                    != Some(TransferredRollout {
                        registered,
                        original,
                    }))
        {
            return Err(CodexErr::ThreadNotFound(thread_id));
        }
        Ok(transfer)
    }
}

impl AgentLifecycle {
    pub(crate) fn set_deferred_owner_secondary_eligibility(&self, deferred: bool) {
        self.deferred_owner_secondary_eligibility
            .store(deferred, Ordering::Release);
    }

    pub(crate) fn has_deferred_owner_secondary_eligibility(&self) -> bool {
        self.deferred_owner_secondary_eligibility
            .load(Ordering::Acquire)
    }

    /// Cancellation or an unsuccessful restore leaves eligibility available for another turn.
    pub(crate) async fn complete_deferred_owner_secondary_eligibility(
        &self,
        restore: impl std::future::Future<Output = bool>,
    ) {
        if self.has_deferred_owner_secondary_eligibility() && restore.await {
            self.set_deferred_owner_secondary_eligibility(false);
        }
    }

    pub(crate) async fn lock_transition(self: &Arc<Self>) -> OwnedMutexGuard<()> {
        Arc::clone(&self.transition).lock_owned().await
    }

    /// Eviction skips a busy worker rather than waiting before checking other residents.
    pub(crate) fn try_lock_transition(self: &Arc<Self>) -> Option<OwnedMutexGuard<()>> {
        Arc::clone(&self.transition).try_lock_owned().ok()
    }

    pub(crate) fn completion_watcher_active(&self) -> bool {
        self.completion_watcher_active.load(Ordering::Acquire)
    }

    pub(crate) fn mark_visible_when_cold(&self) {
        self.visible_when_cold.store(true, Ordering::Release);
    }

    pub(crate) fn clear_visible_when_cold(&self) {
        self.visible_when_cold.store(false, Ordering::Release);
    }

    pub(crate) fn is_visible_when_cold(&self) -> bool {
        self.visible_when_cold.load(Ordering::Acquire)
    }

    pub(crate) fn remember_cold_terminal_status(
        &self,
        status: AgentStatus,
        visible_when_cold: bool,
    ) {
        *self
            .cold_terminal_status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status);
        if visible_when_cold {
            self.mark_visible_when_cold();
        }
    }

    pub(crate) fn cold_terminal_status(&self) -> Option<AgentStatus> {
        self.cold_terminal_status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn clear_cold_terminal_status(&self) {
        *self
            .cold_terminal_status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    pub(crate) fn try_start_completion_watcher(
        self: &Arc<Self>,
    ) -> Option<CompletionWatcherRegistration> {
        self.completion_watcher_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| CompletionWatcherRegistration {
                lifecycle: Arc::clone(self),
            })
    }

    pub(crate) async fn wait_for_completion_watcher(&self) {
        while self.completion_watcher_active() {
            let finished = self.completion_watcher_finished.notified();
            tokio::pin!(finished);
            // `notify_waiters` does not store a permit. Register before the atomic recheck so a
            // watcher cannot finish between the recheck and the first poll of `Notified`.
            let _ = finished.as_mut().enable();
            if !self.completion_watcher_active() {
                return;
            }
            finished.await;
        }
    }
}

impl Drop for CompletionWatcherRegistration {
    fn drop(&mut self) {
        self.lifecycle
            .completion_watcher_active
            .store(false, Ordering::Release);
        self.lifecycle.completion_watcher_finished.notify_waiters();
    }
}

fn format_agent_nickname(name: &str, nickname_reset_count: usize) -> String {
    match nickname_reset_count {
        0 => name.to_string(),
        reset_count => {
            let value = reset_count + 1;
            let suffix = match value % 100 {
                11..=13 => "th",
                _ => match value % 10 {
                    1 => "st", // codespell:ignore
                    2 => "nd", // codespell:ignore
                    3 => "rd", // codespell:ignore
                    _ => "th", // codespell:ignore
                },
            };
            format!("{name} the {value}{suffix}")
        }
    }
}

fn session_depth(session_source: &SessionSource) -> i32 {
    match session_source {
        SessionSource::SubAgent(SubAgentSource::ThreadSpawn { depth, .. }) => *depth,
        SessionSource::SubAgent(_) => 0,
        _ => 0,
    }
}

pub(crate) fn next_thread_spawn_depth(session_source: &SessionSource) -> i32 {
    session_depth(session_source).saturating_add(1)
}

pub(crate) fn exceeds_thread_spawn_depth_limit(depth: i32, max_depth: i32) -> bool {
    depth > max_depth
}

fn is_uncounted_agent_metadata(agent_metadata: &AgentMetadata) -> bool {
    agent_metadata.agent_role.as_deref() == Some(crate::goal_supervisor::GOAL_SUPERVISOR_ROLE_NAME)
}

impl AgentRegistry {
    pub(crate) fn registered_subtree_thread_ids(&self, root_thread_id: ThreadId) -> Vec<ThreadId> {
        let active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut children = HashMap::<ThreadId, Vec<ThreadId>>::new();
        for metadata in active_agents.agent_tree.values() {
            let (Some(thread_id), Some(parent_thread_id)) =
                (metadata.agent_id, metadata.parent_thread_id)
            else {
                continue;
            };
            children
                .entry(parent_thread_id)
                .or_default()
                .push(thread_id);
        }
        let mut subtree = vec![root_thread_id];
        let mut stack = children.remove(&root_thread_id).unwrap_or_default();
        let mut visited = HashSet::from([root_thread_id]);
        while let Some(thread_id) = stack.pop() {
            if !visited.insert(thread_id) {
                continue;
            }
            subtree.push(thread_id);
            stack.extend(children.remove(&thread_id).unwrap_or_default());
        }
        subtree
    }

    pub(crate) fn reserve_spawn_slot(
        self: &Arc<Self>,
        max_threads: Option<usize>,
    ) -> Result<SpawnReservation> {
        if let Some(max_threads) = max_threads {
            if !self.try_increment_spawned(max_threads) {
                return Err(
                    CodexErr::new(CodexErrorDetails::AgentLimitReached { max_threads })
                        .with_agent_context(AgentErrorContext::RegistryCapacity),
                );
            }
        } else {
            self.total_count.fetch_add(1, Ordering::AcqRel);
        }
        Ok(SpawnReservation {
            state: Arc::clone(self),
            active: true,
            reserved_agent_nickname: None,
            reserved_agent_path: None,
            counted: true,
        })
    }

    pub(crate) fn reserve_uncounted_spawn_slot(self: &Arc<Self>) -> SpawnReservation {
        SpawnReservation {
            state: Arc::clone(self),
            active: true,
            reserved_agent_nickname: None,
            reserved_agent_path: None,
            counted: false,
        }
    }

    pub(crate) fn release_spawned_thread(&self, thread_id: ThreadId) {
        let removed_counted_agent = {
            let mut active_agents = self
                .active_agents
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            active_agents
                .thread_paths
                .remove(&thread_id)
                .and_then(|agent| active_agents.agent_tree.remove(agent.path.as_str()))
                .is_some_and(|metadata| {
                    !metadata.agent_path.as_ref().is_some_and(AgentPath::is_root)
                        && !is_uncounted_agent_metadata(&metadata)
                })
        };
        if removed_counted_agent {
            self.total_count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    pub(crate) fn register_root_thread(&self, thread_id: ThreadId) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root_path = AgentPath::ROOT.to_string();
        let root_thread_id = active_agents
            .agent_tree
            .entry(root_path.clone())
            .or_insert_with(|| AgentMetadata {
                agent_id: Some(thread_id),
                agent_path: Some(AgentPath::root()),
                ..Default::default()
            })
            .agent_id;
        if let Some(root_thread_id) = root_thread_id {
            active_agents
                .thread_paths
                .entry(root_thread_id)
                .or_insert_with(|| RegisteredAgent::new(root_path));
        }
    }

    pub(crate) fn agent_id_for_path(&self, agent_path: &AgentPath) -> Option<ThreadId> {
        self.active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .agent_tree
            .get(agent_path.as_str())
            .and_then(|metadata| metadata.agent_id)
    }

    pub(crate) fn agent_metadata_for_thread(&self, thread_id: ThreadId) -> Option<AgentMetadata> {
        let active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        active_agents
            .thread_paths
            .get(&thread_id)
            .and_then(|agent| active_agents.agent_tree.get(&agent.path))
            .cloned()
    }

    pub(crate) fn agent_lifecycle(&self, thread_id: ThreadId) -> Option<Arc<AgentLifecycle>> {
        self.active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thread_paths
            .get(&thread_id)
            .map(|agent| Arc::clone(&agent.lifecycle))
    }

    /// Transfers the original transition lock while ownership changes under that lock.
    pub(crate) fn remember_agent_lifecycle(
        &self,
        thread_id: ThreadId,
        lifecycle: Arc<AgentLifecycle>,
    ) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(agent) = active_agents.thread_paths.get_mut(&thread_id) {
            agent.lifecycle = lifecycle;
        }
    }

    pub(crate) fn save_evicted_runtime_settings(
        &self,
        thread_id: ThreadId,
        environments: EvictedEnvironments,
        ephemeral: bool,
    ) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(agent) = active_agents.thread_paths.get_mut(&thread_id) {
            agent.evicted_environments = Some(environments);
            agent.evicted_ephemeral = Some(ephemeral);
        }
    }

    pub(crate) fn evicted_ephemeral(&self, thread_id: ThreadId) -> Option<bool> {
        self.active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thread_paths
            .get(&thread_id)
            .and_then(|agent| agent.evicted_ephemeral)
    }

    pub(crate) fn evicted_environments(&self, thread_id: ThreadId) -> Option<EvictedEnvironments> {
        let active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        active_agents
            .thread_paths
            .get(&thread_id)
            .and_then(|agent| agent.evicted_environments.clone())
    }

    pub(crate) fn clear_evicted_runtime_settings(&self, thread_id: ThreadId) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(agent) = active_agents.thread_paths.get_mut(&thread_id) {
            agent.evicted_environments = None;
            agent.evicted_ephemeral = None;
        }
    }

    pub(crate) fn remember_evicted_instructions(
        &self,
        thread_id: ThreadId,
        instructions: SessionInstructions,
    ) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(agent) = active_agents.thread_paths.get_mut(&thread_id) {
            agent.evicted_instructions = Some(instructions);
        }
    }

    pub(crate) fn evicted_instructions(&self, thread_id: ThreadId) -> Option<SessionInstructions> {
        let active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        active_agents
            .thread_paths
            .get(&thread_id)
            .and_then(|agent| agent.evicted_instructions.clone())
    }

    pub(crate) fn clear_evicted_instructions(&self, thread_id: ThreadId) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(agent) = active_agents.thread_paths.get_mut(&thread_id) {
            agent.evicted_instructions = None;
        }
    }

    pub(crate) fn live_agents(&self) -> Vec<AgentMetadata> {
        self.active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .agent_tree
            .values()
            .filter(|metadata| {
                metadata.agent_id.is_some()
                    && !metadata.agent_path.as_ref().is_some_and(AgentPath::is_root)
            })
            .cloned()
            .collect()
    }

    pub(crate) fn update_last_task_message(&self, thread_id: ThreadId, last_task_message: String) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(metadata) = active_agents
            .agent_tree
            .values_mut()
            .find(|metadata| metadata.agent_id == Some(thread_id))
        {
            metadata.last_task_message = Some(last_task_message);
        }
    }

    pub(crate) fn clear_last_task_message(&self, thread_id: ThreadId) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(metadata) = active_agents
            .agent_tree
            .values_mut()
            .find(|metadata| metadata.agent_id == Some(thread_id))
        {
            metadata.last_task_message = None;
        }
    }

    fn register_spawned_thread(&self, agent_metadata: AgentMetadata) {
        self.register_spawned_thread_with_lifecycle(
            agent_metadata,
            /*lifecycle*/ None,
            /*transfer*/ None,
        );
    }

    fn register_spawned_thread_with_lifecycle(
        &self,
        agent_metadata: AgentMetadata,
        lifecycle: Option<Arc<AgentLifecycle>>,
        transfer: Option<TransferredRollout>,
    ) {
        let Some(thread_id) = agent_metadata.agent_id else {
            return;
        };
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = agent_metadata
            .agent_path
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("thread:{thread_id}"));
        if let Some(agent_nickname) = agent_metadata.agent_nickname.clone() {
            active_agents.used_agent_nicknames.insert(agent_nickname);
        }
        let previous_path = match active_agents.thread_paths.entry(thread_id) {
            Entry::Occupied(mut entry) => {
                if let Some(lifecycle) = lifecycle {
                    entry.get_mut().lifecycle = lifecycle;
                    entry.get_mut().transferred_rollout = transfer;
                }
                Some(std::mem::replace(&mut entry.get_mut().path, key.clone()))
            }
            Entry::Vacant(entry) => {
                let mut agent = RegisteredAgent::new(key.clone());
                agent.transferred_rollout = transfer;
                if let Some(lifecycle) = lifecycle {
                    agent.lifecycle = lifecycle;
                }
                entry.insert(agent);
                None
            }
        };
        if let Some(previous_path) = previous_path
            && previous_path != key
        {
            active_agents.agent_tree.remove(previous_path.as_str());
        }
        if let Some(previous_metadata) = active_agents.agent_tree.insert(key, agent_metadata)
            && let Some(previous_thread_id) = previous_metadata.agent_id
            && previous_thread_id != thread_id
        {
            active_agents.thread_paths.remove(&previous_thread_id);
        }
    }

    fn reserve_agent_nickname(&self, names: &[&str], preferred: Option<&str>) -> Option<String> {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let agent_nickname = if let Some(preferred) = preferred {
            preferred.to_string()
        } else {
            if names.is_empty() {
                return None;
            }
            let available_names: Vec<String> = names
                .iter()
                .map(|name| format_agent_nickname(name, active_agents.nickname_reset_count))
                .filter(|name| !active_agents.used_agent_nicknames.contains(name))
                .collect();
            if let Some(name) = available_names.choose(&mut rand::rng()) {
                name.clone()
            } else {
                active_agents.used_agent_nicknames.clear();
                active_agents.nickname_reset_count += 1;
                if let Some(metrics) = codex_otel::global() {
                    let _ = metrics.counter(
                        "codex.multi_agent.nickname_pool_reset",
                        /*inc*/ 1,
                        &[],
                    );
                }
                format_agent_nickname(
                    names.choose(&mut rand::rng())?,
                    active_agents.nickname_reset_count,
                )
            }
        };
        active_agents
            .used_agent_nicknames
            .insert(agent_nickname.clone());
        Some(agent_nickname)
    }

    fn reserve_agent_path(&self, agent_path: &AgentPath) -> Result<()> {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match active_agents.agent_tree.entry(agent_path.to_string()) {
            Entry::Occupied(_) => Err(CodexErr::UnsupportedOperation(format!(
                "agent path `{agent_path}` already exists"
            ))
            .with_agent_context(AgentErrorContext::DuplicatePath)),
            Entry::Vacant(entry) => {
                entry.insert(AgentMetadata {
                    agent_path: Some(agent_path.clone()),
                    ..Default::default()
                });
                Ok(())
            }
        }
    }

    fn release_reserved_agent_path(&self, agent_path: &AgentPath) {
        let mut active_agents = self
            .active_agents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active_agents
            .agent_tree
            .get(agent_path.as_str())
            .is_some_and(|metadata| metadata.agent_id.is_none())
        {
            active_agents.agent_tree.remove(agent_path.as_str());
        }
    }

    fn try_increment_spawned(&self, max_threads: usize) -> bool {
        let mut current = self.total_count.load(Ordering::Acquire);
        loop {
            if current >= max_threads {
                return false;
            }
            match self.total_count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(updated) => current = updated,
            }
        }
    }
}

pub(crate) struct SpawnReservation {
    state: Arc<AgentRegistry>,
    active: bool,
    reserved_agent_nickname: Option<String>,
    reserved_agent_path: Option<AgentPath>,
    counted: bool,
}

impl SpawnReservation {
    pub(crate) fn reserve_agent_nickname_with_preference(
        &mut self,
        names: &[&str],
        preferred: Option<&str>,
    ) -> Result<String> {
        let agent_nickname = self
            .state
            .reserve_agent_nickname(names, preferred)
            .ok_or_else(|| {
                CodexErr::UnsupportedOperation("no available agent nicknames".to_string())
                    .with_agent_context(AgentErrorContext::NicknameUnavailable)
            })?;
        self.reserved_agent_nickname = Some(agent_nickname.clone());
        Ok(agent_nickname)
    }

    pub(crate) fn reserve_agent_path(&mut self, agent_path: &AgentPath) -> Result<()> {
        self.state.reserve_agent_path(agent_path)?;
        self.reserved_agent_path = Some(agent_path.clone());
        Ok(())
    }

    pub(crate) fn commit(mut self, agent_metadata: AgentMetadata) {
        self.reserved_agent_nickname = None;
        self.reserved_agent_path = None;
        self.state.register_spawned_thread(agent_metadata);
        self.active = false;
    }

    /// Publishes transferred metadata with the original lock before other callers can find it.
    pub(crate) fn commit_with_lifecycle(
        self,
        agent_metadata: AgentMetadata,
        lifecycle: Arc<AgentLifecycle>,
    ) {
        self.commit_with_transfer(agent_metadata, lifecycle, /*transfer*/ None);
    }

    pub(super) fn commit_with_transfer(
        mut self,
        agent_metadata: AgentMetadata,
        lifecycle: Arc<AgentLifecycle>,
        transfer: Option<TransferredRollout>,
    ) {
        self.reserved_agent_nickname = None;
        self.reserved_agent_path = None;
        self.state.register_spawned_thread_with_lifecycle(
            agent_metadata,
            Some(lifecycle),
            transfer,
        );
        self.active = false;
    }
}

impl Drop for SpawnReservation {
    fn drop(&mut self) {
        if self.active {
            if let Some(agent_path) = self.reserved_agent_path.take() {
                self.state.release_reserved_agent_path(&agent_path);
            }
            if self.counted {
                self.state.total_count.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
