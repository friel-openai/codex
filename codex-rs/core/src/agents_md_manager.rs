//! Resolves global, thread, and repository instructions into one validated snapshot.
//! Refreshes are serialized; the state lock is never held while calling providers.
//! Isolated reviewers can pin a captured repository snapshot without executor discovery.

use crate::agents_md::LoadedAgentsMd;
use crate::agents_md::StartupProjectInstructions;
use crate::agents_md::load_project_instructions;
use crate::agents_md::load_project_instructions_with_startup;
use crate::config::Config;
use crate::environment_selection::TurnEnvironmentSnapshot;
use codex_extension_api::Instructions;
use codex_extension_api::ThreadInstructionsProvider;
use codex_extension_api::UserInstructionsProvider;
use codex_protocol::config_types::TrustLevel;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::protocol::TurnEnvironmentSelection;
use codex_utils_string::approx_bytes_for_tokens;
use codex_utils_string::approx_tokens_from_byte_count;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::Semaphore;

/// Owns instruction sources, refresh serialization, and the applied snapshot.
pub(crate) struct AgentsMdManager {
    refresh_lock: Semaphore,
    state: Mutex<AgentsMdState>,
}

/// Subagents inherit applied snapshots, plus thread providers that opt into sharing.
#[derive(Clone, Default)]
pub(crate) struct SessionInstructions {
    pub(crate) user: Option<Instructions>,
    pub(crate) thread: Option<Instructions>,
    /// A reviewer-owned repository snapshot. `Some`, even when empty, skips discovery.
    pub(crate) project_snapshot: Option<Arc<LoadedAgentsMd>>,
    pub(crate) user_provider: Option<Arc<dyn UserInstructionsProvider>>,
    pub(crate) thread_provider: Option<Arc<dyn ThreadInstructionsProvider>>,
}

struct AgentsMdState {
    instructions: SessionInstructions,
    cache: AgentsMdCache,
    primed: Option<PrimedAgentsMdCache>,
}

#[derive(Clone, Default)]
struct AgentsMdCache {
    selections: Option<Vec<TurnEnvironmentSelection>>,
    project_doc_max_bytes: usize,
    verified_project_instructions: Vec<Option<Arc<LoadedAgentsMd>>>,
    active_project_trust_level: Option<TrustLevel>,
    loaded: Option<Arc<LoadedAgentsMd>>,
}

/// Holds one prospective verified-worker context independently of the applied context.
struct PrimedAgentsMdCache {
    cache: AgentsMdCache,
    user: Option<Instructions>,
    thread: Option<Instructions>,
}

impl AgentsMdCache {
    fn matches(
        &self,
        selections: &[TurnEnvironmentSelection],
        verified: &[Option<Arc<LoadedAgentsMd>>],
        config: &Config,
    ) -> bool {
        self.selections.as_deref() == Some(selections)
            && self.verified_project_instructions == verified
            && self.active_project_trust_level == config.active_project.trust_level
            && self.project_doc_max_bytes == config.project_doc_max_bytes
    }
}

impl AgentsMdManager {
    pub(crate) fn new(mut instructions: SessionInstructions) -> Self {
        instructions.user = normalize_instructions(instructions.user);
        instructions.thread = normalize_instructions(instructions.thread);
        Self {
            refresh_lock: Semaphore::new(/*permits*/ 1),
            state: Mutex::new(AgentsMdState {
                instructions,
                cache: AgentsMdCache::default(),
                primed: None,
            }),
        }
    }

    /// Extends a still-current step's cached instructions without rereading other executors.
    pub(crate) async fn prime_verified_secondary(
        &self,
        config: &Config,
        previous: &TurnEnvironmentSnapshot,
        previous_loaded: Option<&Arc<LoadedAgentsMd>>,
        next: &TurnEnvironmentSnapshot,
        environment_id: &str,
        verified: &LoadedAgentsMd,
    ) -> bool {
        let Ok(_refresh_guard) = self.refresh_lock.acquire().await else {
            return false;
        };
        let mut state = self.state.lock().await;
        // Match the instructions disclosed at capture, not the subset of connections
        // that are still alive. A captured selection never authorizes execution.
        let mut previous_selections = Vec::new();
        let mut previous_verified = Vec::new();
        let mut replacing = None;
        for slot in &previous.environments {
            let crate::environment_selection::TurnEnvironmentState::Ready(environment) = slot
            else {
                continue;
            };
            if environment.selection.environment_id == environment_id {
                if replacing.is_some() || slot.rejection_for_verification(environment_id).is_none()
                {
                    return false;
                }
                replacing = Some(&environment.selection);
            }
            previous_selections.push(environment.selection.clone());
            previous_verified.push(environment.verified_project_instructions.clone());
        }
        let captured = next.turn_environments().collect::<Vec<_>>();
        let (next_selections, next_verified): (Vec<_>, Vec<_>) = captured
            .iter()
            .map(|environment| {
                (
                    environment.selection.clone(),
                    environment.verified_project_instructions.clone(),
                )
            })
            .unzip();
        // A retained worker can publish new instructions without changing
        // its selection. Never relabel the previous text as the new snapshot.
        let revoked = previous.revoked_secondary_ids(next);
        let mut previous_retained = previous_selections
            .iter()
            .zip(&previous_verified)
            .filter(|(selection, _)| {
                selection.environment_id != environment_id
                    && !revoked.contains(&selection.environment_id.as_str())
            })
            .peekable();
        let mut targets = next_selections
            .iter()
            .zip(&next_verified)
            .filter(|(selection, _)| selection.environment_id == environment_id);
        let target_matches = targets.next().is_some_and(|(selection, instructions)| {
            replacing.is_none_or(|old| old == selection)
                && instructions.as_deref() == Some(verified)
        }) && targets.next().is_none();
        if state.instructions.project_snapshot.is_some() || !target_matches {
            return false;
        }
        let mut prior = previous_loaded
            .map(|loaded| loaded.as_ref().clone())
            .unwrap_or_default();
        if replacing.is_some() {
            prior.remove_project_entries(environment_id);
        }
        for id in &revoked {
            prior.remove_project_entries(id);
        }
        let ids = next_selections
            .iter()
            .map(|selection| selection.environment_id.as_str())
            .collect::<Vec<_>>();
        // One Code Mode step may request A and then B before the model sees A's
        // instructions. Only add A from its exact pending recovery. Rebuild from
        // the disclosed snapshot, not another request's speculative cache.
        for environment in captured {
            let id = environment.selection.environment_id.as_str();
            if id == environment_id {
                continue;
            }
            if previous_retained
                .next_if(|(selection, instructions)| {
                    **selection == environment.selection
                        && **instructions == environment.verified_project_instructions
                })
                .is_some()
            {
                continue;
            }
            let (Some(recovery), Some(addition)) = (
                &environment.initial_recovery,
                &environment.verified_project_instructions,
            ) else {
                return false;
            };
            if !previous.environments.iter().any(|slot| {
                matches!(slot, crate::environment_selection::TurnEnvironmentState::Failed {
                    selection, ..
                } if selection.environment_id == id && recovery.pending_for(selection))
            }) || !prior.can_include_project_entries(addition, config.project_doc_max_bytes)
            {
                return false;
            }
            let Some(extended) = prior.with_verified_project_entries(addition, &ids, id) else {
                return false;
            };
            prior = extended;
        }
        if previous_retained.next().is_some()
            || !prior.can_include_project_entries(verified, config.project_doc_max_bytes)
        {
            return false;
        }
        let Some(combined) = prior.with_verified_project_entries(verified, &ids, environment_id)
        else {
            return false;
        };
        if !combined.includes_project_entries(verified) {
            return false;
        }
        let same_combined = |cache: &AgentsMdCache| {
            cache.matches(&next_selections, &next_verified, config)
                && match &cache.loaded {
                    Some(current) => current.as_ref() == &combined,
                    None => combined.is_empty(),
                }
        };
        if same_combined(&state.cache)
            || state
                .primed
                .as_ref()
                .is_some_and(|primed| same_combined(&primed.cache))
        {
            return true;
        }
        let same_previous = |cache: &AgentsMdCache| {
            cache.matches(&previous_selections, &previous_verified, config)
                && match (&cache.loaded, previous_loaded) {
                    (Some(current), Some(previous)) => Arc::ptr_eq(current, previous),
                    (None, None) => true,
                    _ => false,
                }
        };
        if !same_previous(&state.cache)
            && !state
                .primed
                .as_ref()
                .is_some_and(|primed| same_previous(&primed.cache))
        {
            return false;
        }
        state.primed = Some(PrimedAgentsMdCache {
            cache: AgentsMdCache {
                selections: Some(next_selections),
                project_doc_max_bytes: config.project_doc_max_bytes,
                verified_project_instructions: next_verified,
                active_project_trust_level: config.active_project.trust_level,
                loaded: (!combined.is_empty()).then(|| Arc::new(combined)),
            },
            user: previous_loaded.and_then(|loaded| loaded.user_instructions.clone()),
            thread: previous_loaded.and_then(|loaded| loaded.thread_instructions.clone()),
        });
        true
    }

    /// Resolves and validates one coherent snapshot for startup or a request boundary.
    /// Providers own fetching and caching. Warnings survive validation failures;
    /// only validated snapshots replace the applied host instructions.
    #[tracing::instrument(name = "agents_md.refresh", skip_all)]
    pub(crate) async fn refresh(
        &self,
        config: &Config,
        environments: &TurnEnvironmentSnapshot,
    ) -> (CodexResult<Option<Arc<LoadedAgentsMd>>>, Vec<String>) {
        self.refresh_with_startup(config, environments, None).await
    }

    pub(crate) async fn refresh_with_startup(
        &self,
        config: &Config,
        environments: &TurnEnvironmentSnapshot,
        startup: Option<&StartupProjectInstructions>,
    ) -> (CodexResult<Option<Arc<LoadedAgentsMd>>>, Vec<String>) {
        // Serialize overlapping captures without blocking reads of the applied snapshot.
        let Ok(_refresh_guard) = self.refresh_lock.acquire().await else {
            return (
                Err(CodexErr::Fatal(
                    "instruction refresh semaphore closed".to_string(),
                )),
                Vec::new(),
            );
        };
        let selections = environments
            .turn_environments()
            .map(|environment| environment.selection.clone())
            .collect::<Vec<_>>();
        let verified_project_instructions = environments
            .turn_environments()
            .map(|environment| environment.verified_project_instructions.clone())
            .collect::<Vec<_>>();
        let active_project_trust_level = config.active_project.trust_level;
        let (mut instructions, cached, refresh_repository, cached_user, cached_thread, from_primed) = {
            let mut state = self.state.lock().await;
            if state
                .cache
                .matches(&selections, &verified_project_instructions, config)
            {
                (
                    state.instructions.clone(),
                    state.cache.loaded.clone(),
                    false,
                    state.instructions.user.clone(),
                    state.instructions.thread.clone(),
                    false,
                )
            } else if let Some(primed) = state.primed.as_ref().filter(|primed| {
                primed
                    .cache
                    .matches(&selections, &verified_project_instructions, config)
            }) {
                (
                    state.instructions.clone(),
                    primed.cache.loaded.clone(),
                    false,
                    primed.user.clone(),
                    primed.thread.clone(),
                    true,
                )
            } else {
                // Tightened read permissions must not leave inaccessible instructions visible,
                // even if discovery fails or the caller cancels the refresh.
                state.cache = AgentsMdCache::default();
                (state.instructions.clone(), None, true, None, None, false)
            }
        };
        let mut warnings = Vec::new();
        if let Some(provider) = &instructions.user_provider {
            let loaded = provider.load_user_instructions().await;
            instructions.user = normalize_instructions(loaded.instructions);
            warnings.extend(loaded.warnings);
        }
        if let Some(provider) = &instructions.thread_provider {
            let loaded = provider.load_thread_instructions().await;
            instructions.thread = normalize_instructions(loaded.instructions);
            warnings.extend(loaded.warnings);
        }

        let result = async {
            if let Some(input) = &instructions.thread {
                validate_thread_instruction_size(input.text.len())?;
            }
            if !refresh_repository {
                if cached_user == instructions.user && cached_thread == instructions.thread {
                    if from_primed {
                        let mut state = self.state.lock().await;
                        state.cache = state.primed.as_ref().expect("primed refresh").cache.clone();
                        state.instructions = instructions.clone();
                    }
                    return Ok(cached);
                }
            }

            let loaded = if let Some(project) = &instructions.project_snapshot {
                project.as_ref().clone()
            } else if refresh_repository {
                match startup {
                    Some(startup) => {
                        load_project_instructions_with_startup(
                            config,
                            environments,
                            Some(startup),
                            &mut warnings,
                        )
                        .await?
                    }
                    None => {
                        load_project_instructions(
                            config,
                            environments,
                            &mut warnings,
                        )
                        .await?
                    }
                }
            } else {
                cached.as_deref().cloned().unwrap_or_default()
            }
            .with_instructions(instructions.user.clone(), instructions.thread.clone())
            .map(Arc::new);
            let budget = config.project_doc_max_bytes;
            if budget > 0
                && let Some(loaded) = &loaded
            {
                let bytes = loaded.text().len();
                if bytes > budget {
                    warnings.push(format!(
                        "Combined user instructions use {bytes} bytes, above the {budget}-byte `project_doc_max_bytes` setting. The total includes global and thread instructions. The limit applies only to project files."
                    ));
                }
            }
            let mut state = self.state.lock().await;
            let cache = AgentsMdCache {
                selections: Some(selections),
                project_doc_max_bytes: budget,
                verified_project_instructions,
                active_project_trust_level,
                loaded: loaded.clone(),
            };
            if from_primed {
                state.primed = Some(PrimedAgentsMdCache {
                    cache: cache.clone(),
                    user: instructions.user.clone(),
                    thread: instructions.thread.clone(),
                });
            }
            state.instructions = instructions;
            state.cache = cache;
            Ok(loaded)
        }
        .await;
        (result, warnings)
    }

    pub(crate) async fn get_loaded(&self) -> Option<Arc<LoadedAgentsMd>> {
        self.state.lock().await.cache.loaded.clone()
    }

    /// Captures even an empty result, but never attributes another environment's cache
    /// to a turn-only reviewer that has no issuing step snapshot.
    pub(crate) async fn project_snapshot(
        &self,
        config: &Config,
        environments: &TurnEnvironmentSnapshot,
    ) -> Option<Arc<LoadedAgentsMd>> {
        let selections = environments
            .turn_environments()
            .map(|environment| environment.selection.clone())
            .collect::<Vec<_>>();
        let state = self.state.lock().await;
        (state.cache.selections.as_ref() == Some(&selections)
            && state.cache.active_project_trust_level == config.active_project.trust_level
            && state.cache.project_doc_max_bytes == config.project_doc_max_bytes
            && state
                .cache
                .verified_project_instructions
                .iter()
                .eq(environments
                    .turn_environments()
                    .map(|environment| &environment.verified_project_instructions)))
        .then(|| state.cache.loaded.clone().unwrap_or_default())
    }

    pub(crate) async fn inherited_instructions(&self) -> SessionInstructions {
        let state = self.state.lock().await;
        SessionInstructions {
            user: state.instructions.user.clone(),
            thread: state.instructions.thread.clone(),
            thread_provider: state
                .instructions
                .thread_provider
                .clone()
                .filter(|provider| provider.share_with_subagents()),
            ..Default::default()
        }
    }
}

// Bound the new host-provided contribution independently of project_doc_max_bytes,
// which controls repository discovery. Existing global and combined instruction
// size policy is unchanged; reject oversized thread input rather than truncate it.
const MAX_THREAD_INSTRUCTIONS_TOKENS: usize = 10_000;

fn validate_thread_instruction_size(bytes: usize) -> CodexResult<()> {
    if bytes > approx_bytes_for_tokens(MAX_THREAD_INSTRUCTIONS_TOKENS) {
        let estimated_tokens = approx_tokens_from_byte_count(bytes);
        return Err(CodexErr::InvalidRequest(format!(
            "thread instructions exceed the limit of {MAX_THREAD_INSTRUCTIONS_TOKENS} estimated tokens ({estimated_tokens} estimated tokens provided)"
        )));
    }
    Ok(())
}

fn normalize_instructions(instructions: Option<Instructions>) -> Option<Instructions> {
    instructions.filter(|instructions| !instructions.text.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConfigBuilder;
    use crate::config::PermissionProfileSnapshot;
    use crate::environment_selection::EnvironmentConfigOrigin;
    use crate::environment_selection::TurnEnvironmentState;
    use crate::session::turn_context::TurnEnvironment;
    use codex_exec_server::Environment;
    use codex_protocol::config_types::WindowsSandboxLevel;
    use codex_protocol::models::PermissionProfile;
    use codex_protocol::protocol::EnvironmentConfig;
    use codex_protocol::protocol::EnvironmentConfigState;
    use codex_protocol::protocol::TurnEnvironmentSelection;
    use codex_protocol::sandbox::SandboxType;
    use codex_utils_absolute_path::AbsolutePathBuf;
    use codex_utils_path_uri::PathUri;
    use std::time::Duration;

    fn local_environment(config: &Config) -> TurnEnvironment {
        let selection = TurnEnvironmentSelection {
            environment_id: "local".to_string(),
            cwd: PathUri::from_abs_path(&config.cwd),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::Ready(EnvironmentConfig {
                plugins: Default::default(),
                environment_hooks: Default::default(),
                allow_login_shell: true,
                workspace_roots: Vec::new(),
                windows_sandbox_level: WindowsSandboxLevel::Disabled,
                windows_sandbox_type: SandboxType::None,
                use_legacy_landlock: false,
                permission_profile: PermissionProfileSnapshot::legacy(
                    PermissionProfile::read_only(),
                ),
                shell_environment_policy: Default::default(),
                exec_policy: None,
                mcp_policy: None,
                network_policy: None,
                selected_capability_roots: Vec::new(),
            }),
            selected_capability_roots: Default::default(),
        };
        TurnEnvironment::new(
            selection,
            EnvironmentConfigOrigin::Thread,
            Arc::new(Environment::default_for_tests()),
            None,
        )
    }

    #[tokio::test]
    async fn one_step_can_verify_two_different_secondaries_before_disclosure() {
        use crate::environment_selection::InitialTurnEnvironmentRecovery;
        use tokio_util::sync::CancellationToken;

        let home = tempfile::tempdir().unwrap();
        let mut config = ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .build()
            .await
            .unwrap();
        config.cwd = AbsolutePathBuf::try_from(home.path()).unwrap();
        let primary = local_environment(&config);
        let mut previous = TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Ready(primary.clone())],
            ..Default::default()
        };
        let mut first = primary.clone();
        first.selection.environment_id = "first".into();
        let mut rejection = first.selection.clone();
        rejection.config = EnvironmentConfigState::StartupUnavailable;
        previous.environments.push(TurnEnvironmentState::Failed {
            selection: rejection.clone(),
            error: "pending verification".into(),
            required_skills: Vec::new(),
        });
        let manager = AgentsMdManager::new(SessionInstructions::default());
        let (loaded, _) = manager.refresh(&config, &previous).await;
        let loaded = loaded.unwrap();
        let token = CancellationToken::new();
        first.initial_recovery = Some(InitialTurnEnvironmentRecovery::pending_for_test(
            rejection,
            token.clone(),
        ));
        let first_text = Arc::new(LoadedAgentsMd::from_text_for_testing("instructions A"));
        first.verified_project_instructions = Some(Arc::clone(&first_text));
        let mut next = previous.clone();
        next.environments[1] = TurnEnvironmentState::Ready(first);
        assert!(
            manager
                .prime_verified_secondary(
                    &config,
                    &previous,
                    loaded.as_ref(),
                    &next,
                    "first",
                    &first_text,
                )
                .await
        );
        let mut second = primary;
        second.selection.environment_id = "second".into();
        let second_text = Arc::new(LoadedAgentsMd::from_text_for_testing("instructions B"));
        second.verified_project_instructions = Some(Arc::clone(&second_text));
        next.environments.push(TurnEnvironmentState::Ready(second));
        assert!(
            manager
                .prime_verified_secondary(
                    &config,
                    &previous,
                    loaded.as_ref(),
                    &next,
                    "second",
                    &second_text,
                )
                .await
        );
        let (combined, _) = manager.refresh(&config, &next).await;
        let combined = combined.unwrap().expect("both workers disclosed");
        assert!(combined.includes_project_entries(&first_text));
        assert!(combined.includes_project_entries(&second_text));
        assert!(next.revoked_secondary_ids(&previous).is_empty());
        token.cancel();
        assert_eq!(next.revoked_secondary_ids(&previous), ["first"]);
        let mut different = previous.clone();
        let TurnEnvironmentState::Failed { selection, .. } = &mut different.environments[1] else {
            panic!("expected startup rejection");
        };
        selection.workspace_roots.clear();
        selection
            .workspace_roots
            .push(selection.cwd.join("changed").expect("new root"));
        assert!(next.revoked_secondary_ids(&different).is_empty());
        assert!(
            !manager
                .prime_verified_secondary(
                    &config,
                    &previous,
                    loaded.as_ref(),
                    &next,
                    "second",
                    &second_text,
                )
                .await
        );
    }

    #[tokio::test]
    async fn concurrent_secondary_priming_waits_and_reuses_the_same_cached_context() {
        let home = tempfile::tempdir().expect("codex home");
        std::fs::write(home.path().join("AGENTS.md"), "old local instructions")
            .expect("local instructions");
        let mut config = ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .build()
            .await
            .expect("config");
        config.cwd = AbsolutePathBuf::try_from(home.path()).expect("absolute cwd");
        let primary = local_environment(&config);
        let previous = TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Ready(primary.clone())],
            ..Default::default()
        };
        let verified = Arc::new(LoadedAgentsMd::from_text_for_testing(
            "verified worker instructions",
        ));
        let mut target = primary.clone();
        target.selection.environment_id = "worker".to_string();
        target.verified_project_instructions = Some(Arc::clone(&verified));
        let mut next = previous.clone();
        next.environments.push(TurnEnvironmentState::Ready(target));
        let manager = AgentsMdManager::new(SessionInstructions::default());
        let (loaded, _) = manager.refresh(&config, &previous).await;
        let loaded = loaded.expect("initial refresh");

        let held = manager
            .refresh_lock
            .acquire()
            .await
            .expect("held refresh lock");
        let first = manager.prime_verified_secondary(
            &config,
            &previous,
            loaded.as_ref(),
            &next,
            "worker",
            &verified,
        );
        let second = manager.prime_verified_secondary(
            &config,
            &previous,
            loaded.as_ref(),
            &next,
            "worker",
            &verified,
        );
        tokio::pin!(first, second);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut first)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );
        drop(held);
        let (first, second) = tokio::join!(first, second);
        assert!(first && second);
        let (cached, _) = manager.refresh(&config, &next).await;
        let cached = cached
            .expect("target refresh")
            .expect("cached instructions");
        assert!(cached.includes_project_entries(&verified));

        let mut other_next = next.clone();
        let TurnEnvironmentState::Ready(retained) = &mut other_next.environments[1] else {
            panic!("expected retained worker");
        };
        let mut second = retained.clone();
        second.selection.environment_id = "second".to_string();
        retained.verified_project_instructions = Some(Arc::new(
            LoadedAgentsMd::from_text_for_testing("changed retained instructions"),
        ));
        other_next
            .environments
            .push(TurnEnvironmentState::Ready(second));
        assert!(
            !manager
                .prime_verified_secondary(
                    &config,
                    &next,
                    Some(&cached),
                    &other_next,
                    "second",
                    &verified
                )
                .await,
            "stale retained instructions cannot be labeled current"
        );

        // A speculative request for an older selection must not evict the primed target.
        std::fs::write(home.path().join("AGENTS.md"), "new local instructions")
            .expect("changed instructions");
        let other_dir = home.path().join("other");
        std::fs::create_dir(&other_dir).expect("other cwd");
        let mut other = primary;
        other.selection.environment_id = "other".to_string();
        other.selection.cwd =
            PathUri::from_abs_path(&AbsolutePathBuf::try_from(other_dir).expect("absolute cwd"));
        let mut older = previous.clone();
        older.environments.push(TurnEnvironmentState::Ready(other));
        let (stale, _) = manager.refresh(&config, &older).await;
        assert!(
            stale
                .expect("older refresh")
                .expect("older instructions")
                .text()
                .contains("new local instructions")
        );
        let (cached, _) = manager.refresh(&config, &next).await;
        let cached = cached
            .expect("target refresh after older step")
            .expect("target instructions");
        assert!(cached.text().contains("old local instructions"));
        assert!(!cached.text().contains("new local instructions"));
        assert!(cached.includes_project_entries(&verified));
    }
}
