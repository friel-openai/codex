use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_channel::Receiver;
use async_channel::Sender;
use codex_exec_server::Environment;
use codex_exec_server::EnvironmentInfo;
use codex_exec_server::EnvironmentManager;
use codex_exec_server::ExecServerError;
use codex_exec_server::ExecutorFileSystem;
use codex_exec_server::FirstEnvironmentRegistration;
use codex_exec_server::SelectedCapabilityRootsStatus;
use codex_exec_server::SelectedWorkerAdmissionError;
use codex_exec_server::require_selected_worker_admission;
use codex_protocol::capabilities::CapabilityRootLocation;
use codex_protocol::capabilities::EnvironmentCapabilityRoots;
use codex_protocol::capabilities::SelectedCapabilityRoot;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::BUILT_IN_PERMISSION_PROFILE_WORKSPACE;
use codex_protocol::models::PermissionProfile;
use codex_protocol::models::PermissionProfileSnapshot;
use codex_protocol::permissions::FileSystemAccessMode;
use codex_protocol::permissions::FileSystemPath;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::EnvironmentConfig;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::TurnEnvironmentRequest;
use codex_protocol::protocol::TurnEnvironmentSelection;
use codex_skills_extension::EnvironmentSkillRequirements;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_path_uri::PathUri;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::future::Shared;
use futures::stream::BoxStream;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::sync::DropGuard;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;
use tracing::instrument::WithSubscriber;

use crate::agents_md::REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
use crate::agents_md::StartupProjectInstructions;
use crate::agents_md::read_startup_project_instructions;
use crate::agents_md::verify_remote_project_instructions;
use crate::config::Config;
use crate::session::ExecutorDiscovery;
use crate::session::ThreadEnvironmentDefaults;
use crate::session::turn_context::ShellSnapshotCache;
use crate::session::turn_context::ShellSnapshotTask;
use crate::session::turn_context::TurnEnvironment;
use crate::shell::Shell;
use crate::shell_snapshot::ShellSnapshot;
use crate::shell_snapshot::SnapshotCredentialBrokerState;
use crate::thread_manager::StartupEnvironmentDiscovery;

mod attachment;
mod secondary_verifier;
pub(crate) use attachment::EnvironmentAttachment;
use secondary_verifier::BackgroundSecondaryVerification;
pub(crate) use secondary_verifier::read_optional_mcp_retaining_permit;

// Reject pathological selected cwd values at the environment-selection boundary.
const MAX_TURN_ENVIRONMENT_CWD_BYTES: usize = 8 * 1024;

// Retry work across all loaded threads must not create unbounded concurrent connections.
static OPTIONAL_SECONDARY_VERIFICATION_LIMIT: Semaphore = Semaphore::const_new(64);
// A requested worker may be stalled; local conversation must remain responsive.
pub(crate) const ON_DEMAND_SECONDARY_DISCOVERY_BUDGET: Duration = Duration::from_secs(3);

/// Records whether a normalized config should follow later thread setting updates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EnvironmentConfigOrigin {
    Thread,
    Owner,
}

impl EnvironmentConfigOrigin {
    /// Reconstructs the input form so another attachment boundary preserves config ownership.
    pub(crate) fn into_input_selection(
        self,
        mut selection: TurnEnvironmentSelection,
    ) -> TurnEnvironmentSelection {
        if self == Self::Thread {
            selection.config = EnvironmentConfigState::FromThread;
        }
        selection
    }

    pub(crate) fn selected_capability_roots(
        self,
        environment: &Environment,
        config: &EnvironmentConfig,
    ) -> Vec<SelectedCapabilityRoot> {
        match self {
            Self::Thread => environment.selected_capability_roots(),
            Self::Owner => config.selected_capability_roots.clone(),
        }
    }
}

/// Combines persisted thread roots with attachment roots in selection order.
///
/// A matching root from the current attachment refreshes its persisted location. Root IDs from
/// other environments and persisted roots absent from the attachment keep their existing location.
pub(crate) fn combine_selected_capability_roots(
    thread_roots: &[SelectedCapabilityRoot],
    sources: impl IntoIterator<Item = Vec<SelectedCapabilityRoot>>,
) -> Vec<SelectedCapabilityRoot> {
    let attachment_roots = sources.into_iter().flatten().collect::<Vec<_>>();
    let mut combined_roots = thread_roots
        .iter()
        .map(|thread_root| {
            let CapabilityRootLocation::Environment {
                environment_id: thread_environment_id,
                ..
            } = &thread_root.location;
            attachment_roots
                .iter()
                .find(|attachment_root| {
                    if attachment_root.id != thread_root.id {
                        return false;
                    }
                    let CapabilityRootLocation::Environment {
                        environment_id: attachment_environment_id,
                        ..
                    } = &attachment_root.location;
                    attachment_environment_id == thread_environment_id
                })
                .unwrap_or(thread_root)
                .clone()
        })
        .collect::<Vec<_>>();
    combined_roots.extend(attachment_roots);
    combined_roots
}

pub(crate) fn default_thread_environment_requests(
    environment_manager: &EnvironmentManager,
    cwd: &AbsolutePathBuf,
    workspace_roots: &[AbsolutePathBuf],
) -> Vec<TurnEnvironmentRequest> {
    default_thread_environment_requests_for_ids(
        environment_manager.default_environment_ids(),
        cwd,
        workspace_roots,
    )
}

pub(crate) fn default_thread_environment_requests_for_ids(
    environment_ids: impl IntoIterator<Item = String>,
    cwd: &AbsolutePathBuf,
    workspace_roots: &[AbsolutePathBuf],
) -> Vec<TurnEnvironmentRequest> {
    environment_ids
        .into_iter()
        .map(|environment_id| TurnEnvironmentRequest {
            environment_id,
            cwd: PathUri::from_abs_path(cwd),
            workspace_roots: workspace_roots.iter().map(PathUri::from_abs_path).collect(),
            config: EnvironmentConfigState::FromThread,
        })
        .collect()
}

/// Checks that environment IDs are registered and unique and that working directories are not too long.
pub fn validate_environment_ids_and_cwds<'a>(
    environment_manager: &EnvironmentManager,
    environments: impl IntoIterator<Item = (&'a str, &'a PathUri)>,
) -> CodexResult<()> {
    validate_environment_requests(
        environment_manager,
        environments,
        /*retains_secondaries*/ false,
    )
}

/// Validates an ordered restatement whose secondaries the caller has already matched to the
/// saved selections. A restatement cannot select a retired executor, but may retain its binding.
pub fn validate_environment_restatement_ids_and_cwds<'a>(
    environment_manager: &EnvironmentManager,
    environments: impl IntoIterator<Item = (&'a str, &'a PathUri)>,
) -> CodexResult<()> {
    validate_environment_requests(
        environment_manager,
        environments,
        /*retains_secondaries*/ true,
    )
}

fn validate_environment_requests<'a>(
    environment_manager: &EnvironmentManager,
    environments: impl IntoIterator<Item = (&'a str, &'a PathUri)>,
    retains_secondaries: bool,
) -> CodexResult<()> {
    let mut environment_ids = HashSet::new();
    for (index, (environment_id, cwd)) in environments.into_iter().enumerate() {
        if cwd.inferred_native_path_string().len() > MAX_TURN_ENVIRONMENT_CWD_BYTES {
            return Err(CodexErr::InvalidRequest(
                "turn environment working directory exceeds the maximum size".to_string(),
            ));
        }
        if !environment_ids.insert(environment_id) {
            return Err(CodexErr::InvalidRequest(format!(
                "duplicate turn environment id `{environment_id}`"
            )));
        }
        if (index == 0 || !retains_secondaries)
            && environment_manager
                .get_environment(environment_id)
                .is_none()
        {
            return Err(CodexErr::InvalidRequest(format!(
                "unknown turn environment id `{environment_id}`"
            )));
        }
    }
    Ok(())
}

type TurnEnvironmentResult = Result<ResolvedEnvironment, Arc<ExecServerError>>;
type TurnEnvironmentResolution = Shared<BoxFuture<'static, TurnEnvironmentResult>>;
type PendingConfigurationResult = Result<EnvironmentConfig, String>;
pub(crate) type PendingConfiguration = Shared<BoxFuture<'static, PendingConfigurationResult>>;

fn pending_configuration(
    completion: &watch::Sender<Option<PendingConfigurationResult>>,
) -> PendingConfiguration {
    let mut receiver = completion.subscribe();
    async move {
        receiver
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|result| result.clone())
            .unwrap_or_else(|| Err("environment configuration was canceled".to_string()))
    }
    .boxed()
    .shared()
}

// Shared startup result used to build each turn's environment with its own config
// without restarting the connection or shell resolution.
#[derive(Clone)]
struct ResolvedEnvironment {
    shell: Option<Shell>,
    user_home_dir: Option<PathUri>,
    executor_platform_os: Option<String>,
    temporary_directories: Option<Vec<PathUri>>,
    shell_snapshot: ShellSnapshotTask,
    shell_snapshot_builder: ShellSnapshot,
    shell_snapshot_cache: ShellSnapshotCache,
    shell_snapshot_v2_supported: bool,
    installed_config: Option<EnvironmentConfig>,
}

impl ResolvedEnvironment {
    fn into_turn_environment(
        self,
        mut selection: TurnEnvironmentSelection,
        config_origin: EnvironmentConfigOrigin,
        attachment: Arc<EnvironmentAttachment>,
    ) -> Result<TurnEnvironment, String> {
        if matches!(selection.config, EnvironmentConfigState::Pending) {
            let config = self
                .installed_config
                .ok_or_else(|| "Environment configuration was not supplied.".to_string())?;
            selection.config = EnvironmentConfigState::Ready(config);
        }
        let mut environment =
            TurnEnvironment::from_attachment(selection, config_origin, attachment, self.shell);
        environment.executor_platform_os = self.executor_platform_os;
        environment.shell_snapshot = self.shell_snapshot;
        environment.shell_snapshot_builder = Some(Box::new(self.shell_snapshot_builder));
        environment.shell_snapshot_cache = self.shell_snapshot_cache;
        environment.shell_snapshot_v2_supported = self.shell_snapshot_v2_supported;
        environment.user_home_dir = self.user_home_dir;
        environment.temporary_directories = self.temporary_directories;
        Ok(environment)
    }
}

#[derive(Clone)]
struct SelectedTurnEnvironment {
    selection: TurnEnvironmentSelection,
    config_origin: EnvironmentConfigOrigin,
    attachment: Arc<EnvironmentAttachment>,
    // Only selections share this guard. A captured turn must not postpone detach.
    detach_on_drop: Arc<DropGuard>,
    resolution: TurnEnvironmentResolution,
    // Executor retries keep this session's wait for its first accepted configuration.
    pending_completion: Option<watch::Sender<Option<PendingConfigurationResult>>>,
    // Inherited owner only; otherwise snapshots expose this attachment's own completion.
    owner_config_result: Option<PendingConfiguration>,
}

#[derive(Clone)]
pub(crate) struct StartingTurnEnvironment {
    pub(crate) selection: TurnEnvironmentSelection,
    config_origin: EnvironmentConfigOrigin,
    resolution: TurnEnvironmentResolution,
    attachment: Arc<EnvironmentAttachment>,
    owner_config_result: Option<PendingConfiguration>,
}

/// Uses the current thread defaults when requested and records who owns later config updates.
fn resolve_selection_config(
    mut selection: TurnEnvironmentSelection,
    defaults: &ThreadEnvironmentDefaults,
) -> (TurnEnvironmentSelection, EnvironmentConfigOrigin) {
    let (config, origin) = match selection.config {
        EnvironmentConfigState::FromThread => (
            EnvironmentConfigState::Ready(defaults.for_selection(&selection)),
            EnvironmentConfigOrigin::Thread,
        ),
        config @ (EnvironmentConfigState::Ready(_)
        | EnvironmentConfigState::Pending
        | EnvironmentConfigState::Failed(_)
        | EnvironmentConfigState::StartupUnavailable) => (config, EnvironmentConfigOrigin::Owner),
    };
    selection.config = config;
    (selection, origin)
}

impl SelectedTurnEnvironment {
    // Pending configuration belongs to each attachment set; completed startup can be shared.
    fn for_turn(
        &self,
        attachment: Arc<EnvironmentAttachment>,
        detach_on_drop: Arc<DropGuard>,
        local_shell: &Shell,
        shell_snapshot: &ShellSnapshot,
        executor_discovery: Option<&Arc<ExecutorDiscovery>>,
    ) -> Self {
        if matches!(self.selection.config, EnvironmentConfigState::Pending) {
            return ThreadEnvironments::start_environment(
                self.selection.clone(),
                self.config_origin,
                attachment,
                detach_on_drop,
                self.owner_config_result.clone(),
                /*pending_completion*/ None,
                local_shell,
                shell_snapshot,
                executor_discovery,
            );
        }
        Self {
            attachment,
            detach_on_drop,
            ..self.clone()
        }
    }

    fn refresh_thread_config(&mut self, defaults: &ThreadEnvironmentDefaults) {
        if self.config_origin == EnvironmentConfigOrigin::Thread {
            self.selection.config =
                EnvironmentConfigState::Ready(defaults.for_selection(&self.selection));
        }
    }
}

impl fmt::Debug for StartingTurnEnvironment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StartingTurnEnvironment")
            .field("selection", &self.selection)
            .field("resolved", &self.resolution.peek().is_some())
            .finish_non_exhaustive()
    }
}

impl StartingTurnEnvironment {
    pub(crate) fn owner_configuration(&self) -> Option<PendingConfiguration> {
        if matches!(self.selection.config, EnvironmentConfigState::Pending) {
            self.owner_config_result.clone()
        } else {
            None
        }
    }

    #[tracing::instrument(
        name = "environments.wait_until_ready",
        skip_all,
        fields(environment_id = %self.selection.environment_id)
    )]
    pub(crate) async fn wait_until_ready(&self) -> Result<(), Arc<ExecServerError>> {
        self.resolution.clone().await.map(|_| ())
    }
}

pub(crate) struct ThreadEnvironments {
    environment_manager: Arc<EnvironmentManager>,
    local_shell: Shell,
    shell_snapshot: ShellSnapshot,
    non_blocking_snapshots: bool,
    executor_discovery: Option<Arc<ExecutorDiscovery>>,
    state: Mutex<ThreadEnvironmentsState>,
    // Retain configured bindings independently of active-turn membership and cancellation.
    configured: Mutex<ThreadEnvironmentsState>,
}

struct ThreadEnvironmentsState {
    thread_defaults: ThreadEnvironmentDefaults,
    environments: Vec<SelectedTurnEnvironment>,
    connection_events: Option<ConnectionEventStreams>,
    startup_rejections: Vec<(usize, TurnEnvironmentSelection)>,
    default_secondary_admissions: Option<DefaultSecondaryAdmissions>,
}

/// A local-primary turn must verify its default secondaries before using their tools.
#[derive(Clone)]
pub(crate) struct DefaultSecondaryAdmissions {
    turn: Arc<()>,
    // Older background checks cannot establish the instructions for this turn.
    started: Instant,
    secondaries: Vec<DefaultSecondaryAdmission>,
    pending: Vec<InheritedDefaultSecondary>,
}

/// Server-owned eligibility for a secondary selected by ordinary local conversation.
#[derive(Clone)]
pub(crate) enum DefaultSecondaryEnvironment {
    Ready(TurnEnvironmentSelection),
    InitiallyUnavailable(Arc<InitialDefaultSecondary>),
}

impl DefaultSecondaryEnvironment {
    pub(crate) fn matches_saved_selection(&self, current: &TurnEnvironmentSelection) -> bool {
        match self {
            Self::Ready(original) => {
                current.config == EnvironmentConfigState::FromThread
                    && original.has_same_workspace(current)
            }
            Self::InitiallyUnavailable(original) => original.rejection == *current,
        }
    }

    fn is_revoked(&self) -> bool {
        matches!(self, Self::InitiallyUnavailable(original) if original.revoked.is_cancelled())
    }
}

/// Adds verified-owner eligibility without replacing unrelated child defaults.
pub(crate) fn merge_deferred_default_secondaries(
    existing: &mut Vec<DefaultSecondaryEnvironment>,
    selections: &[TurnEnvironmentSelection],
    candidates: Vec<DefaultSecondaryEnvironment>,
) -> bool {
    let Some((primary, secondaries)) = selections.split_first() else {
        return false;
    };
    if primary.environment_id != codex_exec_server::LOCAL_ENVIRONMENT_ID
        || primary.config != EnvironmentConfigState::FromThread
    {
        return false;
    }
    for candidate in candidates {
        if candidate.is_revoked() {
            continue;
        }
        let Some(selection) = secondaries
            .iter()
            .find(|selection| candidate.matches_saved_selection(selection))
        else {
            continue;
        };
        if !existing
            .iter()
            .any(|default| default.matches_saved_selection(selection) && !default.is_revoked())
        {
            existing.retain(|default| {
                !default.matches_saved_selection(selection) || !default.is_revoked()
            });
            existing.push(candidate);
        }
    }
    // A different parent turn may make another rejected worker eligible later.
    secondaries
        .iter()
        .filter(|selection| selection.config == EnvironmentConfigState::StartupUnavailable)
        .all(|selection| {
            existing
                .iter()
                .any(|default| default.matches_saved_selection(selection) && !default.is_revoked())
        })
}

/// The rejected selection and the single registration eligible for later verification.
pub(crate) struct InitialDefaultSecondary {
    pub(crate) rejection: TurnEnvironmentSelection,
    registration: InitialSecondaryRegistration,
    pub(crate) revoked: CancellationToken,
    background: Option<BackgroundSecondaryVerification>,
    on_demand: tokio::sync::Mutex<()>,
    // Shared across reloads so a later owner change revokes existing descendants.
    inherited_authority: Arc<Mutex<CancellationToken>>,
    // A child's policy authority outlives its session verifier during eviction.
    eviction_authority: Option<CancellationToken>,
    // Shutdown preserves policy authority only while a captured eviction owns it.
    eviction_transfers: AtomicUsize,
    // A reloaded session owns the authority transferred from its evicted predecessor.
    eviction_owner: Option<Arc<EvictionAuthorityOwner>>,
    inherited_config: Option<EnvironmentConfig>,
    // Applied only to this worker after its inherited configuration is rechecked.
    worker_permission_profile: Option<PermissionProfileSnapshot>,
    // A first registration arriving after saved-root capture is eligible, not yet admitted.
    selected_worker_admission: Option<SelectedWorkerAdmissionError>,
    owns_registration_capture: bool,
}

impl fmt::Debug for InitialDefaultSecondary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InitialDefaultSecondary")
            .field("rejection", &self.rejection)
            .finish_non_exhaustive()
    }
}

impl InitialDefaultSecondary {
    fn new(
        rejection: TurnEnvironmentSelection,
        registration: InitialSecondaryRegistration,
        revoked: CancellationToken,
        background: Option<BackgroundSecondaryVerification>,
        inherited_config: Option<EnvironmentConfig>,
    ) -> Self {
        let inherited_authority = revoked.child_token();
        Self {
            rejection,
            registration,
            revoked,
            background,
            on_demand: tokio::sync::Mutex::new(()),
            inherited_authority: Arc::new(Mutex::new(inherited_authority)),
            eviction_authority: None,
            eviction_transfers: AtomicUsize::new(0),
            eviction_owner: None,
            inherited_config,
            worker_permission_profile: None,
            selected_worker_admission: None,
            owns_registration_capture: true,
        }
    }

    fn permits_execution(&self) -> bool {
        self.selected_worker_admission.is_none()
    }

    /// Existing children must not keep a more permissive inherited configuration.
    pub(crate) fn revoke_inherited_authority(&self) {
        let mut authority = self
            .inherited_authority
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        authority.cancel();
        *authority = self
            .eviction_authority
            .as_ref()
            .unwrap_or(&self.revoked)
            .child_token();
    }

    /// A bound worker profile cannot be reused after its owner's roots change.
    pub(crate) fn revoke_for_workspace_root_change(&self) {
        if self.worker_permission_profile.is_some() {
            self.revoke();
        } else {
            self.revoke_inherited_authority();
        }
    }
}

/// The registration present at startup, or the first registration captured while it was absent.
#[derive(Clone)]
enum InitialSecondaryRegistration {
    Existing(Weak<Environment>),
    First(Arc<FirstEnvironmentRegistration>),
}

impl InitialSecondaryRegistration {
    fn get(&self) -> Option<Arc<Environment>> {
        match self {
            Self::Existing(environment) => environment.upgrade(),
            Self::First(capture) => capture.get(),
        }
    }

    async fn wait(&self) -> Option<Arc<Environment>> {
        match self {
            Self::Existing(environment) => environment.upgrade(),
            Self::First(capture) => capture.wait().await,
        }
    }
}

async fn verify_secondary_instructions(
    config: &Config,
    environment: &mut TurnEnvironment,
) -> Option<()> {
    // HOME, temporary directories, and shell must describe the checked attachment.
    let info = environment.environment().info().await.ok()?;
    environment.user_home_dir = info.user_home_dir;
    environment.temporary_directories = info.temporary_directories;
    environment.executor_platform_os = info.platform_os;
    environment.shell = Shell::from_environment_shell_info(info.shell).ok();
    environment.shell_snapshot_v2_supported = info.capabilities.shell_snapshot_v2;
    let docs = verify_remote_project_instructions(config, environment)
        .await
        .ok()?;
    environment.environment().check_connected_view().ok()?;
    environment.verified_project_instructions = Some(Arc::new(docs));
    Some(())
}

/// The current turn's verification may be revoked independently of future eligibility.
#[derive(Clone)]
struct InitialDefaultSecondaryAttempt {
    original: Arc<InitialDefaultSecondary>,
    authority: CancellationToken,
    revoked: CancellationToken,
}

impl InitialDefaultSecondaryAttempt {
    fn new(original: Arc<InitialDefaultSecondary>) -> Self {
        let authority = original.revoked.child_token();
        let revoked = authority.child_token();
        Self {
            original,
            authority,
            revoked,
        }
    }

    fn revoke(&self) {
        self.authority.cancel();
        self.revoked.cancel();
    }
}

/// The inherited denial and the lifetime of a verified active-turn execution view.
pub(crate) struct InitialTurnEnvironmentRecovery {
    rejection: TurnEnvironmentSelection,
    revoked: CancellationToken,
    requires_empty_mcp: bool,
    // Only the first successful publication may reuse unrelated workers' empty-config evidence.
    reuse_unrelated_mcp_pending: AtomicBool,
}

impl InitialTurnEnvironmentRecovery {
    #[cfg(test)]
    pub(crate) fn pending_for_test(
        rejection: TurnEnvironmentSelection,
        revoked: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            rejection,
            revoked,
            requires_empty_mcp: true,
            reuse_unrelated_mcp_pending: AtomicBool::new(true),
        })
    }

    pub(crate) fn requires_empty_mcp(&self) -> bool {
        self.requires_empty_mcp
    }

    pub(crate) fn revoke(&self) {
        self.revoked.cancel();
    }

    pub(crate) fn cancellation(&self) -> &CancellationToken {
        &self.revoked
    }

    pub(crate) fn reuse_unrelated_mcp_pending(&self) -> bool {
        self.reuse_unrelated_mcp_pending.load(Ordering::Acquire)
    }

    pub(crate) fn complete_initial_mcp_publication(&self) {
        self.reuse_unrelated_mcp_pending
            .store(false, Ordering::Release);
    }
}

pub(crate) struct StartupEnvironmentAdmission {
    pub(crate) environments: TurnEnvironmentSnapshot,
    pub(crate) instructions: StartupProjectInstructions,
    pub(crate) initially_unavailable: Vec<DefaultSecondaryEnvironment>,
    /// Temporary registry refusals on this resume, not changes to saved settings.
    pub(crate) deferred_on_resume: HashSet<String>,
}

#[derive(Clone)]
struct DefaultSecondaryAdmission {
    selection: TurnEnvironmentSelection,
    registration: Arc<Environment>,
    verified: Option<TurnEnvironment>,
    initial_recovery: Option<InitialDefaultSecondaryAttempt>,
    on_demand_turn_id: Option<String>,
    on_demand_grant: Option<Arc<OnDemandGrant>>,
}

/// A verified worker remains quarantined unless at least one requester completes context validation.
struct OnDemandGrant {
    revoked: CancellationToken,
    requires_empty_mcp: bool,
    state: Mutex<OnDemandGrantState>,
}

#[derive(Default)]
struct OnDemandGrantState {
    requesters: usize,
    committed: bool,
    empty_mcp_verified: bool,
}

/// Rolls back an installed grant if all requesters leave before validating model instructions.
pub(crate) struct OnDemandGrantGuard {
    grant: Arc<OnDemandGrant>,
}

impl OnDemandGrant {
    fn acquire(grant: &Arc<Self>) -> Option<OnDemandGrantGuard> {
        let mut state = grant.state.lock().unwrap_or_else(PoisonError::into_inner);
        if grant.revoked.is_cancelled() {
            return None;
        }
        state.requesters += 1;
        Some(OnDemandGrantGuard {
            grant: Arc::clone(grant),
        })
    }

    fn committed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .committed
            && !self.revoked.is_cancelled()
    }
}

impl OnDemandGrantGuard {
    pub(crate) fn requires_empty_mcp(&self) -> bool {
        self.grant.requires_empty_mcp
    }

    pub(crate) fn mark_empty_mcp_verified(&self, cancelled: &CancellationToken) -> bool {
        let mut state = self
            .grant
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.grant.revoked.is_cancelled() || cancelled.is_cancelled() {
            return false;
        }
        state.empty_mcp_verified = true;
        true
    }

    pub(crate) fn commit(self, cancelled: &CancellationToken) -> bool {
        let committed = {
            let mut state = self
                .grant
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if self.grant.revoked.is_cancelled()
                || cancelled.is_cancelled()
                || (self.grant.requires_empty_mcp && !state.empty_mcp_verified)
            {
                false
            } else {
                state.committed = true;
                true
            }
        };
        committed
    }
}

impl Drop for OnDemandGrantGuard {
    fn drop(&mut self) {
        let mut state = self
            .grant
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.requesters -= 1;
        if state.requesters == 0 && !state.committed {
            self.grant.revoked.cancel();
        }
    }
}

impl DefaultSecondaryAdmission {
    fn matches(
        &self,
        selection: &TurnEnvironmentSelection,
        config_origin: EnvironmentConfigOrigin,
        registration: &Arc<Environment>,
    ) -> bool {
        // An owner can install the same normalized config without preserving its origin.
        config_origin == EnvironmentConfigOrigin::Thread
            && self.selection == *selection
            && Arc::ptr_eq(&self.registration, registration)
    }

    fn unavailable(&self) -> TurnEnvironmentState {
        let mut selection = self.selection.clone();
        let error = format!(
            "Environment `{}` is unavailable for this turn because its AGENTS.md discovery could not be verified.",
            selection.environment_id,
        );
        // Retain the ID in inherited selections without granting tools or requiring its skills.
        selection.config = EnvironmentConfigState::StartupUnavailable;
        selection.selected_capability_roots = EnvironmentCapabilityRoots::default();
        TurnEnvironmentState::Failed {
            selection,
            required_skills: Vec::new(),
            error,
        }
    }

    fn matches_initial_rejection(&self, state: &ThreadEnvironmentsState) -> bool {
        let Some(attempt) = &self.initial_recovery else {
            return false;
        };
        !attempt.authority.is_cancelled()
            && !attempt.revoked.is_cancelled()
            && matches_initial_rejection(state, &self.selection, &attempt.original)
    }
}

fn matches_initial_rejection(
    state: &ThreadEnvironmentsState,
    selection: &TurnEnvironmentSelection,
    original: &InitialDefaultSecondary,
) -> bool {
    !original.revoked.is_cancelled()
        && state.environments.first().is_some_and(|primary| {
            primary.selection.environment_id == codex_exec_server::LOCAL_ENVIRONMENT_ID
                && !primary.attachment.environment.is_remote()
                && primary.config_origin == EnvironmentConfigOrigin::Thread
        })
        && state
            .startup_rejections
            .iter()
            .any(|(position, rejection)| *position > 0 && *rejection == original.rejection)
        && !state
            .startup_rejections
            .iter()
            .any(|(position, _)| *position == 0)
        && selection.config
            == EnvironmentConfigState::Ready(state.thread_defaults.for_selection(selection))
        && original.inherited_config.as_ref().is_none_or(|expected| {
            selection.config == EnvironmentConfigState::Ready(expected.clone())
        })
}

/// Forwards the active attachments' streams to their thread's event channel.
struct ConnectionEventStreams {
    streams: Sender<BoxStream<'static, Event>>,
    _task: AbortOnDropHandle<()>,
}

impl ConnectionEventStreams {
    fn new(tx_event: Sender<Event>) -> Self {
        let (streams, incoming) = async_channel::unbounded::<BoxStream<'static, Event>>();
        let task = tokio::spawn(async move {
            let events = incoming
                .flatten_unordered(/*limit*/ None)
                .take_until(tx_event.closed());
            tokio::pin!(events);
            while let Some(event) = events.next().await {
                if tx_event.send(event).await.is_err() {
                    break;
                }
            }
        });
        Self {
            streams,
            _task: AbortOnDropHandle::new(task),
        }
    }

    fn add(&self, events: Option<Receiver<Event>>, detached: &CancellationToken) {
        if let Some(events) = events {
            // A closed receiver can still yield events queued before detach.
            let events = events.take_until(detached.clone().cancelled_owned());
            let _ = self.streams.try_send(events.boxed());
        }
    }
}

#[derive(Clone, Copy)]
enum StartupRetry<'a> {
    AfterSelectionUpdate,
    OnNewTurn(&'a [TurnEnvironmentSelection]),
}

impl StartupRetry<'_> {
    fn should_restart(self, environment: &SelectedTurnEnvironment) -> bool {
        if environment.selection.config.failure_reason().is_some() {
            return matches!(self, Self::AfterSelectionUpdate);
        }
        // Avoid cloning a resolved environment on every healthy turn.
        if environment.resolution.peek().is_some_and(Result::is_ok) {
            return false;
        }
        match environment.resolution.clone().now_or_never() {
            Some(Err(error)) => match self {
                Self::AfterSelectionUpdate => true,
                Self::OnNewTurn(selected) => {
                    error.is_retryable_preparation_error()
                        && selected
                            .iter()
                            .any(|s| s.has_same_workspace(&environment.selection))
                }
            },
            Some(Ok(_)) | None => false,
        }
    }
}

impl ThreadEnvironments {
    /// Resolves and checks project instructions without allowing remote startup work.
    /// A local primary can skip unavailable registry secondaries from implicit
    /// selections or explicitly nominated for this resume.
    pub(crate) async fn admit_startup_remotes(
        environment_manager: Arc<EnvironmentManager>,
        local_shell: Shell,
        thread_defaults: ThreadEnvironmentDefaults,
        config: &Config,
        selections: &mut [TurnEnvironmentSelection],
        startup: &StartupEnvironmentDiscovery,
    ) -> CodexResult<Option<StartupEnvironmentAdmission>> {
        let local_primary = selections.first().is_some_and(|selection| {
            environment_manager
                .get_environment(&selection.environment_id)
                .is_some_and(|environment| !environment.is_remote())
        });
        let mut initially_unavailable = Vec::new();
        let mut deferred_on_resume = HashSet::new();
        if startup.defer_registry_secondaries
            && local_primary
            && let Some((primary, secondaries)) = selections.split_first_mut()
            && primary.environment_id == codex_exec_server::LOCAL_ENVIRONMENT_ID
            && primary.config == EnvironmentConfigState::FromThread
        {
            let limit = Arc::new(Semaphore::new(16));
            let config = Arc::new(config.clone());
            for selection in secondaries {
                if selection.config != EnvironmentConfigState::FromThread {
                    continue;
                }
                let first_capture = startup.capture_missing_secondaries.then(|| {
                    environment_manager
                        .capture_first_environment_registration(&selection.environment_id)
                });
                let requires_admission = startup.require_late_worker_admission
                    && first_capture
                        .as_ref()
                        .is_some_and(|capture| !capture.was_present_at_capture());
                #[cfg(test)]
                if first_capture.is_some()
                    && let Some(pause) = &startup.secondary_capture_pause
                {
                    pause.reached.notify_one();
                    pause.release.notified().await;
                }
                let current = match &first_capture {
                    Some(capture) => capture.get(),
                    None => environment_manager.get_environment(&selection.environment_id),
                };
                if current
                    .as_ref()
                    .is_some_and(|environment| !environment.is_remote())
                {
                    continue;
                }
                let registration = current.filter(|current| {
                    startup.cold_resume
                        || startup
                            .default_registrations
                            .get(&selection.environment_id)
                            .is_some_and(|original| Arc::ptr_eq(current, original))
                });
                let (normalized, _) = resolve_selection_config(selection.clone(), &thread_defaults);
                selection.config = EnvironmentConfigState::StartupUnavailable;
                if startup.cold_resume {
                    deferred_on_resume.insert(selection.environment_id.clone());
                }
                let recovery_registration = match (requires_admission, registration.as_ref()) {
                    (true, _) => first_capture
                        .map(|capture| InitialSecondaryRegistration::First(Arc::new(capture))),
                    (false, Some(registration)) => Some(InitialSecondaryRegistration::Existing(
                        Arc::downgrade(registration),
                    )),
                    (false, None) => first_capture
                        .map(|capture| InitialSecondaryRegistration::First(Arc::new(capture))),
                };
                if let Some(recovery_registration) = recovery_registration {
                    let mut original = InitialDefaultSecondary::new(
                        selection.clone(),
                        recovery_registration,
                        CancellationToken::new(),
                        Some(BackgroundSecondaryVerification {
                            limit: Arc::clone(&limit),
                            manager: Arc::downgrade(&environment_manager),
                            pending: Mutex::new(None),
                        }),
                        None,
                    );
                    if requires_admission {
                        // A capability observation alone cannot grant worker execution.
                        original.selected_worker_admission = Some(
                            require_selected_worker_admission(None)
                                .expect_err("unknown worker admission must fail closed"),
                        );
                    }
                    let original = Arc::new(original);
                    if original.permits_execution() {
                        let _ = original.take_verified_or_start(&config, &normalized, None);
                    }
                    initially_unavailable
                        .push(DefaultSecondaryEnvironment::InitiallyUnavailable(original));
                }
            }
        }
        let remote_selections = selections
            .iter()
            .filter(|selection| selection.config != EnvironmentConfigState::StartupUnavailable)
            .filter(|selection| {
                environment_manager
                    .get_environment(&selection.environment_id)
                    .is_none_or(|environment| environment.is_remote())
            })
            .cloned()
            .collect::<Vec<_>>();
        if remote_selections.is_empty() {
            return Ok(
                (!initially_unavailable.is_empty() || !deferred_on_resume.is_empty()).then(|| {
                    StartupEnvironmentAdmission {
                        environments: TurnEnvironmentSnapshot::default(),
                        instructions: StartupProjectInstructions::default(),
                        initially_unavailable,
                        deferred_on_resume,
                    }
                }),
            );
        }
        let discovery = Self::new(
            environment_manager,
            local_shell,
            thread_defaults,
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        );
        discovery.update_selections(&remote_selections);
        let deadline = Instant::now() + REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
        // A completed failure no longer carries its registration after readiness is refreshed.
        let snapshot = {
            let state = discovery
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            Self::snapshot_state(&state)
        };
        let original_registrations = snapshot
            .starting()
            .filter_map(|starting| {
                let id = &starting.selection.environment_id;
                let original = startup.default_registrations.get(id)?;
                (Arc::ptr_eq(original, &starting.attachment.environment)
                    && original.supports_initial_default_recovery())
                .then(|| (id.clone(), Arc::downgrade(original)))
            })
            .collect::<HashMap<_, _>>();
        let ready = futures::stream::iter(snapshot.refresh_readiness().environments)
            .map(|state| async move {
                if Instant::now() >= deadline {
                    return None;
                }
                tokio::time::timeout_at(deadline, async {
                    let state = match state {
                        TurnEnvironmentState::Starting(starting) => {
                            let result = starting.resolution.clone().await;
                            TurnEnvironmentState::from_resolution(starting, Some(result))
                        }
                        state => state,
                    };
                    let TurnEnvironmentState::Ready(environment) = state else {
                        return None;
                    };
                    let instructions = read_startup_project_instructions(config, &environment)
                        .await
                        .ok()?;
                    Some((environment, instructions))
                })
                .await
                .ok()
                .flatten()
            })
            .buffer_unordered(16)
            .filter_map(std::future::ready)
            .map(|(environment, instructions)| {
                (
                    environment.selection.environment_id.clone(),
                    (environment, instructions),
                )
            })
            .collect::<HashMap<_, _>>()
            .await;
        let requested = remote_selections
            .iter()
            .map(|selection| selection.environment_id.as_str())
            .collect::<HashSet<_>>();
        for selection in selections {
            let id = &selection.environment_id;
            if !requested.contains(id.as_str()) || ready.contains_key(id) {
                continue;
            }
            let reason = format!(
                "Environment `{id}` did not complete executor readiness and AGENTS.md discovery. Retry when it is responsive."
            );
            if !(local_primary
                && (startup.implicit_selection || startup.optional_on_resume.contains(id)))
                || selection.config != EnvironmentConfigState::FromThread
            {
                return Err(CodexErr::InvalidRequest(reason));
            }
            tracing::warn!(environment_id = %id, "optional secondary executor unavailable at thread startup");
            // Keep the failed selection so MCP cannot fall back to the global
            // registry for this executor. A live permit does not change saved settings.
            selection.config = EnvironmentConfigState::StartupUnavailable;
            if local_primary
                && startup.implicit_selection
                && let Some(registration) = original_registrations.get(id)
                && registration
                    .upgrade()
                    .is_some_and(|environment| environment.supports_initial_default_recovery())
            {
                initially_unavailable.push(DefaultSecondaryEnvironment::InitiallyUnavailable(
                    Arc::new(InitialDefaultSecondary::new(
                        selection.clone(),
                        InitialSecondaryRegistration::Existing(registration.clone()),
                        CancellationToken::new(),
                        None,
                        None,
                    )),
                ));
            }
        }
        let mut environments = Vec::with_capacity(ready.len());
        let mut instructions = StartupProjectInstructions::default();
        for (id, (environment, docs)) in ready {
            instructions
                .by_environment
                .insert(id, (environment.selection(), docs));
            environments.push(TurnEnvironmentState::Ready(environment));
        }
        Ok(Some(StartupEnvironmentAdmission {
            environments: TurnEnvironmentSnapshot {
                environments,
                ..Default::default()
            },
            instructions,
            initially_unavailable,
            deferred_on_resume,
        }))
    }

    pub(crate) fn new(
        environment_manager: Arc<EnvironmentManager>,
        local_shell: Shell,
        thread_defaults: ThreadEnvironmentDefaults,
        shell_snapshot: ShellSnapshot,
        current: TurnEnvironmentSnapshot,
        non_blocking_snapshots: bool,
        executor_discovery: Option<Arc<ExecutorDiscovery>>,
    ) -> Self {
        if let Some(discovery) = &executor_discovery {
            discovery.ensure_capacity(current.environments.len());
        }
        let environments: Vec<_> = current
            .environments
            .into_iter()
            .filter_map(|inherited| {
                // Reuse completed startup without resolving a Pending owner's configuration.
                let inherited = if let TurnEnvironmentState::Starting(starting) = &inherited
                    && let EnvironmentConfigState::Ready(_) = &starting.selection.config
                    && let Some(Ok(resolved)) = starting.resolution.clone().now_or_never()
                {
                    TurnEnvironmentState::from_resolution(starting.clone(), Some(Ok(resolved)))
                } else {
                    inherited
                };
                let environment = match inherited {
                    TurnEnvironmentState::Ready(environment) => environment,
                    TurnEnvironmentState::Starting(inherited) => {
                        let (selection, config_origin) = resolve_selection_config(
                            inherited
                                .config_origin
                                .into_input_selection(inherited.selection.clone()),
                            &thread_defaults,
                        );
                        let (attachment, detach_on_drop, _) = EnvironmentAttachment::new(
                            &selection.environment_id,
                            Arc::clone(&inherited.attachment.environment),
                        );
                        return Some(Self::start_environment(
                            selection,
                            config_origin,
                            attachment,
                            Arc::new(detach_on_drop),
                            inherited.owner_configuration(),
                            /*pending_completion*/ None,
                            &local_shell,
                            &shell_snapshot,
                            executor_discovery.as_ref(),
                        ));
                    }
                    TurnEnvironmentState::Failed { .. } => return None,
                };
                let selection = environment.selection;
                let config_origin = environment.config_origin;
                let selected_environment = &environment.attachment.environment;
                let inherited_snapshot = if !selected_environment.is_remote()
                    && shell_snapshot.should_rebuild_inherited()
                {
                    futures::future::ready(None).boxed().shared()
                } else {
                    environment.shell_snapshot
                };
                let resolution: TurnEnvironmentResolution =
                    futures::future::ready(Ok(ResolvedEnvironment {
                        shell: environment.shell,
                        user_home_dir: environment.user_home_dir,
                        executor_platform_os: environment.executor_platform_os,
                        temporary_directories: environment.temporary_directories,
                        shell_snapshot: inherited_snapshot,
                        shell_snapshot_builder: shell_snapshot.clone(),
                        shell_snapshot_cache: Arc::default(),
                        shell_snapshot_v2_supported: environment.shell_snapshot_v2_supported
                            && (selected_environment.is_remote()
                                || !shell_snapshot.should_rebuild_inherited()),
                        installed_config: None,
                    }))
                    .boxed()
                    .shared();
                let (attachment, detach_on_drop, _) = EnvironmentAttachment::new(
                    &selection.environment_id,
                    Arc::clone(selected_environment),
                );
                let mut inherited_environment = SelectedTurnEnvironment {
                    selection,
                    config_origin,
                    attachment,
                    detach_on_drop: Arc::new(detach_on_drop),
                    resolution,
                    pending_completion: None,
                    owner_config_result: None,
                };
                // Child threads re-infer thread-owned config while preserving owner config.
                inherited_environment.refresh_thread_config(&thread_defaults);
                Some(inherited_environment)
            })
            .collect();
        Self {
            environment_manager,
            local_shell,
            shell_snapshot,
            non_blocking_snapshots,
            executor_discovery,
            state: Mutex::new(ThreadEnvironmentsState {
                thread_defaults: thread_defaults.clone(),
                environments: Vec::new(),
                connection_events: None,
                startup_rejections: Vec::new(),
                default_secondary_admissions: None,
            }),
            configured: Mutex::new(ThreadEnvironmentsState {
                thread_defaults,
                environments,
                connection_events: None,
                startup_rejections: Vec::new(),
                default_secondary_admissions: None,
            }),
        }
    }

    /// Attach the initial active selection after `SessionConfigured` so clients see only later
    /// connection changes. Startup discovery uses the configured bindings until this point.
    pub(crate) fn activate_configured(&self, tx_event: Sender<Event>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let connection_events = ConnectionEventStreams::new(tx_event);
        state.environments = configured
            .environments
            .iter()
            .map(|environment| {
                let (attachment, detach_on_drop, events) = EnvironmentAttachment::new(
                    &environment.selection.environment_id,
                    Arc::clone(&environment.attachment.environment),
                );
                connection_events.add(events, &attachment.detached);
                environment.for_turn(
                    attachment,
                    Arc::new(detach_on_drop),
                    &self.local_shell,
                    &self.shell_snapshot,
                    self.executor_discovery.as_ref(),
                )
            })
            .collect();
        state
            .startup_rejections
            .clone_from(&configured.startup_rejections);
        state.connection_events = Some(connection_events);
    }

    fn start_shell_snapshot_task(
        shell_snapshot: ShellSnapshot,
        environment: Arc<Environment>,
        cwd: PathUri,
        shell: Option<Shell>,
        config: &EnvironmentConfigState,
    ) -> ShellSnapshotTask {
        // Protected snapshots require the command's sandbox and are captured lazily.
        if shell_snapshot.should_rebuild_inherited() {
            return futures::future::ready(None).boxed().shared();
        }
        let EnvironmentConfigState::Ready(config) = config else {
            return futures::future::ready(None).boxed().shared();
        };
        let shell_snapshot = shell_snapshot
            .build(
                environment,
                cwd,
                shell,
                /*allow_login_shell*/ true,
                config.shell_environment_policy.clone(),
                /*sandbox*/ None,
            )
            .boxed()
            .shared();
        drop(tokio::spawn(
            shell_snapshot
                .clone()
                .in_current_span()
                .with_current_subscriber(),
        ));
        shell_snapshot
    }

    /// Updates the selected list before waking work that was waiting on the previous selection.
    pub(crate) fn update_selections(&self, environments: &[TurnEnvironmentSelection]) {
        self.apply_selections(environments, StartupRetry::AfterSelectionUpdate);
    }

    /// A new turn can retry a failed connection even when it keeps the same workspace.
    pub(crate) fn activate_selections(&self, environments: &[TurnEnvironmentSelection]) {
        let retry = StartupRetry::OnNewTurn(environments);
        if environments != self.selections() {
            self.update_selections(environments);
        } else if self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .environments
            .iter()
            .any(|environment| retry.should_restart(environment))
        {
            self.apply_selections(environments, retry);
        }
    }

    fn apply_selections(&self, environments: &[TurnEnvironmentSelection], retry: StartupRetry<'_>) {
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let configured = self
                .configured
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.update_selections_with_bindings(
                &mut state,
                environments,
                &configured.environments,
                retry,
            );
        }
        // Retry configured bindings with their own settings, keeping turn-only changes temporary.
        self.apply_configured_selections(&self.configured_snapshot_now().all_selections(), retry);
    }

    /// Retains configured bindings without changing the active turn's attachments.
    pub(crate) fn update_configured_selections(&self, environments: &[TurnEnvironmentSelection]) {
        self.apply_configured_selections(environments, StartupRetry::AfterSelectionUpdate);
    }

    fn apply_configured_selections(
        &self,
        environments: &[TurnEnvironmentSelection],
        retry: StartupRetry<'_>,
    ) {
        let mut configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.update_selections_with_bindings(&mut configured, environments, &[], retry);
    }

    fn update_selections_with_bindings(
        &self,
        state: &mut ThreadEnvironmentsState,
        environments: &[TurnEnvironmentSelection],
        bindings: &[SelectedTurnEnvironment],
        retry: StartupRetry<'_>,
    ) {
        if let Some(discovery) = &self.executor_discovery {
            discovery.ensure_capacity(environments.len());
        }
        let ThreadEnvironmentsState {
            thread_defaults,
            environments: current,
            connection_events,
            startup_rejections,
            ..
        } = &mut *state;
        let connection_events = connection_events.as_ref();
        let mut seen_environment_ids = HashSet::with_capacity(environments.len());
        let mut next = Vec::with_capacity(environments.len());
        let mut rejections = Vec::new();
        let mut pending_completions = Vec::new();
        // Workspace and configuration changes preserve the attachment to the same executor.
        let attachment_for =
            |environment_id: &str,
             environment: &Arc<Environment>,
             connection_events: Option<&ConnectionEventStreams>| {
                current
                    .iter()
                    .find(|previous| {
                        previous.selection.environment_id == environment_id
                            && Arc::ptr_eq(&previous.attachment.environment, environment)
                    })
                    .map(|previous| {
                        (
                            Arc::clone(&previous.attachment),
                            Arc::clone(&previous.detach_on_drop),
                        )
                    })
                    .unwrap_or_else(|| {
                        let (attachment, guard, events) =
                            EnvironmentAttachment::new(environment_id, Arc::clone(environment));
                        if let Some(connection_events) = connection_events {
                            connection_events.add(events, &attachment.detached);
                        }
                        (attachment, Arc::new(guard))
                    })
            };
        for selected_environment in environments {
            if !seen_environment_ids.insert(selected_environment.environment_id.as_str()) {
                continue;
            }
            if selected_environment.config == EnvironmentConfigState::StartupUnavailable {
                // The registry may not yet know this executor after a cold resume.
                rejections.push((next.len() + rejections.len(), selected_environment.clone()));
                continue;
            }
            let current_environment = current.iter().find(|environment| {
                environment
                    .selection
                    .has_same_workspace(selected_environment)
            });
            let previous = current_environment.or_else(|| {
                bindings.iter().find(|environment| {
                    environment
                        .selection
                        .has_same_workspace(selected_environment)
                })
            });
            let (selected_environment, config_origin) =
                resolve_selection_config(selected_environment.clone(), thread_defaults);
            if let Some(environment) = previous {
                let failed = retry.should_restart(environment);
                let restarting_as_pending =
                    matches!(selected_environment.config, EnvironmentConfigState::Pending)
                        && !matches!(
                            environment.selection.config,
                            EnvironmentConfigState::Pending
                        );
                let reuse_startup = !failed && !restarting_as_pending;
                let mut environment = if current_environment.is_some() {
                    environment.clone()
                } else {
                    let (attachment, detach_on_drop) = attachment_for(
                        &selected_environment.environment_id,
                        &environment.attachment.environment,
                        connection_events.filter(|_| reuse_startup),
                    );
                    environment.for_turn(
                        attachment,
                        detach_on_drop,
                        &self.local_shell,
                        &self.shell_snapshot,
                        self.executor_discovery.as_ref(),
                    )
                };
                if let Some(completion) = environment.pending_completion.take() {
                    match &selected_environment.config {
                        EnvironmentConfigState::Ready(config) => {
                            pending_completions.push((completion, Ok(config.clone())));
                        }
                        config @ (EnvironmentConfigState::Failed(_)
                        | EnvironmentConfigState::StartupUnavailable) => {
                            let reason = config.failure_reason().expect("unavailable environment");
                            pending_completions.push((completion, Err(reason.to_owned())));
                        }
                        EnvironmentConfigState::FromThread | EnvironmentConfigState::Pending => {
                            environment.pending_completion = Some(completion);
                        }
                    }
                }
                if reuse_startup {
                    let shell_settings_changed = matches!(
                        (&environment.selection.config, &selected_environment.config),
                        (EnvironmentConfigState::Ready(previous), EnvironmentConfigState::Ready(current))
                            if previous.allow_login_shell != current.allow_login_shell
                                || previous.shell_environment_policy != current.shell_environment_policy
                    );
                    environment.selection = selected_environment;
                    environment.config_origin = config_origin;
                    if shell_settings_changed
                        && !environment.attachment.environment.is_remote()
                        && self.shell_snapshot.should_rebuild_inherited()
                        && let Some(Ok(resolved)) = environment.resolution.clone().now_or_never()
                    {
                        self.restart_shell_snapshot(&mut environment, resolved);
                    }
                    next.push(environment);
                    continue;
                }
            }

            let environment_id = &selected_environment.environment_id;
            let Some(environment) = self.environment_manager.get_environment(environment_id) else {
                tracing::warn!("skipping unknown turn environment `{environment_id}`");
                continue;
            };
            let (attachment, detach_on_drop) =
                attachment_for(environment_id, &environment, connection_events);
            let pending = previous.filter(|previous| {
                matches!(selected_environment.config, EnvironmentConfigState::Pending)
                    && previous.pending_completion.is_some()
            });
            let selected = Self::start_environment(
                selected_environment,
                config_origin,
                attachment,
                detach_on_drop,
                pending.and_then(|previous| previous.owner_config_result.clone()),
                current_environment.and_then(|previous| previous.pending_completion.clone()),
                &self.local_shell,
                &self.shell_snapshot,
                self.executor_discovery.as_ref(),
            );
            next.push(selected);
        }
        // Install the new selection before dropping the guards for removed attachments.
        drop(std::mem::replace(current, next));
        *startup_rejections = rejections;
        if let Some(admissions) = &state.default_secondary_admissions {
            for admission in &admissions.secondaries {
                if let Some(attempt) = &admission.initial_recovery
                    && !matches_initial_rejection(&state, &admission.selection, &attempt.original)
                {
                    attempt.revoke();
                }
            }
        }

        // Publish after installing the new list, including pending bindings replaced by retries.
        for (completion, result) in pending_completions {
            completion.send_if_modified(|current| {
                if current.is_some() {
                    return false;
                }
                *current = Some(result);
                true
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn start_environment(
        selection: TurnEnvironmentSelection,
        config_origin: EnvironmentConfigOrigin,
        attachment: Arc<EnvironmentAttachment>,
        detach_on_drop: Arc<DropGuard>,
        owner_config_result: Option<PendingConfiguration>,
        pending_completion: Option<watch::Sender<Option<PendingConfigurationResult>>>,
        local_shell: &Shell,
        shell_snapshot: &ShellSnapshot,
        executor_discovery: Option<&Arc<ExecutorDiscovery>>,
    ) -> SelectedTurnEnvironment {
        let (pending_completion, configuration_ready) =
            if matches!(selection.config, EnvironmentConfigState::Pending) {
                let sender =
                    pending_completion.unwrap_or_else(|| watch::channel(/*init*/ None).0);
                let result = pending_configuration(&sender);
                (Some(sender), Some(result))
            } else {
                (None, None)
            };
        let executor_discovery = executor_discovery.filter(|_| attachment.environment.is_remote());
        // Deferred turns can sample while this attachment is preparing its inventory.
        let (task, resolution) = {
            let selection = selection.clone();
            let attachment = Arc::clone(&attachment);
            let local_shell = local_shell.clone();
            let shell_snapshot = shell_snapshot.clone();
            let executor_discovery = executor_discovery.cloned();
            async move {
                let resolved = Self::resolve_environment(
                    selection.clone(),
                    Arc::clone(&attachment.environment),
                    local_shell,
                    shell_snapshot,
                    configuration_ready,
                )
                .await?;
                if let Some(discovery) = executor_discovery {
                    let selected = resolved
                        .clone()
                        .into_turn_environment(selection, config_origin, Arc::clone(&attachment))
                        .map_err(|error| Arc::new(ExecServerError::Protocol(error)))?;
                    discovery.prewarm(&selected).await;
                }
                Ok(resolved)
            }
            .remote_handle()
        };
        drop(tokio::spawn(
            task.in_current_span().with_current_subscriber(),
        ));
        let resolution = resolution.boxed().shared();
        SelectedTurnEnvironment {
            selection,
            config_origin,
            attachment,
            detach_on_drop,
            resolution,
            pending_completion,
            owner_config_result,
        }
    }

    /// Projects canonical selections back to caller input form without losing config ownership.
    pub(crate) fn selections(&self) -> Vec<TurnEnvironmentSelection> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut selections: Vec<_> = state
            .environments
            .iter()
            .map(|environment| {
                environment
                    .config_origin
                    .into_input_selection(environment.selection.clone())
            })
            .collect();
        for (position, selection) in &state.startup_rejections {
            selections.insert(*position, selection.clone());
        }
        selections
    }

    /// Returns installed owner configuration without treating pending attachments as ready.
    pub(crate) fn primary_config_for(
        selections: &[TurnEnvironmentSelection],
    ) -> Option<&EnvironmentConfig> {
        match &selections.first()?.config {
            EnvironmentConfigState::Ready(config) => Some(config),
            EnvironmentConfigState::FromThread
            | EnvironmentConfigState::Pending
            | EnvironmentConfigState::Failed(_)
            | EnvironmentConfigState::StartupUnavailable => None,
        }
    }

    pub(crate) fn primary_workspace_roots_for(
        selections: &[TurnEnvironmentSelection],
    ) -> Vec<AbsolutePathBuf> {
        selections
            .first()
            .map(|selection| {
                selection
                    .workspace_roots
                    .iter()
                    .filter_map(|workspace_root| workspace_root.to_abs_path().ok())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Changes the defaults inherited by all selected and later-added environments. A step that
    /// already captured its environments keeps the previous values.
    pub(crate) fn set_active_thread_defaults(&self, defaults: EnvironmentConfig) {
        self.set_thread_defaults(&self.state, defaults);
    }

    pub(crate) fn revoke_active_initial_recovery(&self) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Self::revoke_initial_attempts(state.default_secondary_admissions.as_ref());
    }

    fn revoke_initial_attempts(admissions: Option<&DefaultSecondaryAdmissions>) {
        if let Some(admissions) = admissions {
            for admission in &admissions.secondaries {
                if let Some(attempt) = &admission.initial_recovery {
                    attempt.revoke();
                }
            }
        }
    }

    pub(crate) fn set_configured_thread_defaults(&self, defaults: EnvironmentConfig) {
        self.set_thread_defaults(&self.configured, defaults);
    }

    fn set_thread_defaults(
        &self,
        state: &Mutex<ThreadEnvironmentsState>,
        defaults: EnvironmentConfig,
    ) {
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.thread_defaults.common != defaults {
            Self::revoke_initial_attempts(state.default_secondary_admissions.as_ref());
        }
        let ThreadEnvironmentsState {
            thread_defaults,
            environments,
            ..
        } = &mut *state;
        if thread_defaults.common == defaults {
            return;
        }
        thread_defaults.common = defaults;
        for environment in environments.iter_mut() {
            let shell_settings_changed = environment.config_origin
                == EnvironmentConfigOrigin::Thread
                && matches!(
                    &environment.selection.config,
                    EnvironmentConfigState::Ready(previous)
                        if previous.allow_login_shell != thread_defaults.common.allow_login_shell
                            || previous.shell_environment_policy != thread_defaults.common.shell_environment_policy
                );
            environment.refresh_thread_config(thread_defaults);
            if shell_settings_changed
                && !environment.attachment.environment.is_remote()
                && self.shell_snapshot.should_rebuild_inherited()
                && let Some(Ok(resolved)) = environment.resolution.clone().now_or_never()
            {
                self.restart_shell_snapshot(environment, resolved);
            }
        }
    }

    pub(crate) fn set_snapshot_credential_broker(&self, broker: SnapshotCredentialBrokerState) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !self.shell_snapshot.set_credential_broker(broker) {
            return;
        }

        for selected in state
            .environments
            .iter_mut()
            .chain(&mut configured.environments)
        {
            if !selected.attachment.environment.is_remote()
                && let Some(Ok(resolved)) = selected.resolution.clone().now_or_never()
            {
                self.restart_shell_snapshot(selected, resolved);
            }
        }
    }

    fn restart_shell_snapshot(
        &self,
        selected: &mut SelectedTurnEnvironment,
        resolved: ResolvedEnvironment,
    ) {
        let shell_snapshot = Self::start_shell_snapshot_task(
            self.shell_snapshot.clone(),
            Arc::clone(&selected.attachment.environment),
            selected.selection.cwd.clone(),
            resolved.shell.clone(),
            &selected.selection.config,
        );
        selected.resolution = futures::future::ready(Ok(ResolvedEnvironment {
            shell_snapshot,
            shell_snapshot_cache: Arc::default(),
            shell_snapshot_v2_supported: cfg!(unix)
                && !self.shell_snapshot.should_rebuild_inherited(),
            ..resolved
        }))
        .boxed()
        .shared();
    }

    /// Combines persisted thread roots with installed attachment roots, keeping
    /// thread roots first and hiding attachments that are not ready yet.
    pub(crate) fn inspect_selected_capability_roots(
        &self,
        thread_selected_capability_roots: &[SelectedCapabilityRoot],
    ) -> SelectedCapabilityRootsStatus {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let environments = &state.environments;
        let mut selected_capability_roots = combine_selected_capability_roots(
            thread_selected_capability_roots,
            environments.iter().filter_map(|environment| {
                let EnvironmentConfigState::Ready(config) = &environment.selection.config else {
                    return None;
                };
                Some(
                    environment
                        .config_origin
                        .selected_capability_roots(&environment.attachment.environment, config),
                )
            }),
        );
        let mut seen_root_ids = HashSet::with_capacity(selected_capability_roots.len());
        selected_capability_roots.retain(|root| seen_root_ids.insert(root.id.clone()));

        let mut status = self
            .environment_manager
            .inspect_selected_capability_roots(&selected_capability_roots);
        status.ready_roots.retain(|root| {
            let CapabilityRootLocation::Environment { environment_id, .. } = &root.location;
            !state
                .startup_rejections
                .iter()
                .any(|(_, selection)| &selection.environment_id == environment_id)
                && environments
                    .iter()
                    .find(|environment| &environment.selection.environment_id == environment_id)
                    .is_none_or(|environment| {
                        matches!(environment.resolution.clone().now_or_never(), Some(Ok(_)))
                    })
        });
        status
    }

    #[tracing::instrument(
        name = "environments.resolve",
        skip_all,
        fields(
            environment_id = %selection.environment_id,
            remote = environment.is_remote(),
            configuration_pending = configuration_ready.is_some(),
        )
    )]
    async fn resolve_environment(
        selection: TurnEnvironmentSelection,
        environment: Arc<Environment>,
        local_shell: Shell,
        shell_snapshot: ShellSnapshot,
        configuration_ready: Option<PendingConfiguration>,
    ) -> TurnEnvironmentResult {
        let environment_id = &selection.environment_id;
        if let Some(error) = selection.config.failure_reason() {
            return Err(Arc::new(ExecServerError::Protocol(error.to_owned())));
        }

        // Wait for the shared executor connection.
        let connection_ready = async {
            environment.wait_until_ready().await.map_err(|error| {
                tracing::warn!("turn environment `{environment_id}` failed to start: {error}");
                Arc::new(error)
            })
        };
        // Wait for this thread to accept the configuration, if pending.
        let configuration_ready = async move {
            let Some(configuration_ready) = configuration_ready else {
                return Ok(None);
            };
            configuration_ready
                .await
                .map(Some)
                .map_err(|error| Arc::new(ExecServerError::Protocol(error)))
        };
        // Resolve the attachment only after both prerequisites are ready.
        let ((), installed_config) = tokio::try_join!(connection_ready, configuration_ready)?;
        let executor_platform_os;
        let (shell, user_home_dir, temporary_dirs, snapshot_v2) = if environment.is_remote() {
            match environment.info().await {
                Ok(info) => {
                    executor_platform_os = info.platform_os;
                    let user_home_dir = info.user_home_dir;
                    let temporary_directories = info.temporary_directories;
                    let shell_snapshot_v2_supported = info.capabilities.shell_snapshot_v2;
                    let shell = match Shell::from_environment_shell_info(info.shell) {
                        Ok(shell) => Some(shell),
                        Err(err) => {
                            tracing::warn!(
                                "failed to resolve shell for environment `{environment_id}`: {err}"
                            );
                            None
                        }
                    };
                    (
                        shell,
                        user_home_dir,
                        temporary_directories,
                        shell_snapshot_v2_supported,
                    )
                }
                Err(err) => {
                    executor_platform_os = None;
                    tracing::warn!("failed to get info for environment `{environment_id}`: {err}");
                    (None, None, None, false)
                }
            }
        } else {
            executor_platform_os = Some(std::env::consts::OS.to_string());
            (
                Some(local_shell),
                PathUri::from_host_native_path("~").ok(),
                Some(EnvironmentInfo::local_temporary_directories()),
                cfg!(unix),
            )
        };
        let shell_snapshot_builder = shell_snapshot.clone();
        let snapshot_config = installed_config
            .clone()
            .map(EnvironmentConfigState::Ready)
            .unwrap_or(selection.config);
        let task = Self::start_shell_snapshot_task(
            shell_snapshot,
            Arc::clone(&environment),
            selection.cwd,
            shell.clone(),
            &snapshot_config,
        );
        let shell_snapshot_v2_supported = snapshot_v2
            && (environment.is_remote() || !shell_snapshot_builder.should_rebuild_inherited());
        Ok(ResolvedEnvironment {
            shell,
            user_home_dir,
            executor_platform_os,
            temporary_directories: temporary_dirs,
            shell_snapshot: task,
            shell_snapshot_builder,
            shell_snapshot_cache: Arc::default(),
            shell_snapshot_v2_supported,
            installed_config,
        })
    }

    /// Captures the selected list immediately, then returns a future that may wait for setup.
    /// This lets callers release their locks before waiting without accidentally using a newer
    /// selection. The trace still covers the setup wait itself.
    pub(crate) fn snapshot(
        &self,
    ) -> impl Future<Output = TurnEnvironmentSnapshot> + Send + 'static {
        self.resolve_snapshot(self.snapshot_now())
    }

    /// Copies the current selection without waiting for any executor to connect.
    pub(crate) fn snapshot_now(&self) -> TurnEnvironmentSnapshot {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Self::execution_snapshot(
            &state,
            state.default_secondary_admissions.as_ref(),
            /*include_initial_recovery*/ true,
            None,
        )
        .refresh_readiness()
    }

    /// Previews one pending grant without making it executable in ordinary snapshots.
    pub(crate) fn snapshot_for_on_demand(
        &self,
        guard: &OnDemandGrantGuard,
    ) -> TurnEnvironmentSnapshot {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Self::execution_snapshot(
            &state,
            state.default_secondary_admissions.as_ref(),
            /*include_initial_recovery*/ true,
            Some(&guard.grant),
        )
        .refresh_readiness()
    }

    /// Commits only the current turn's exact verified registration and bound view.
    pub(crate) fn commit_on_demand(
        &self,
        guard: OnDemandGrantGuard,
        turn_id: &str,
        environment: &Arc<Environment>,
        cancelled: &CancellationToken,
    ) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(admission) = state
            .default_secondary_admissions
            .as_ref()
            .and_then(|admissions| {
                admissions.secondaries.iter().find(|admission| {
                    admission.on_demand_turn_id.as_deref() == Some(turn_id)
                        && admission
                            .on_demand_grant
                            .as_ref()
                            .is_some_and(|grant| Arc::ptr_eq(grant, &guard.grant))
                        && admission.matches_initial_rejection(&state)
                        && admission.verified.as_ref().is_some_and(|verified| {
                            Arc::ptr_eq(verified.environment(), environment)
                                && environment.check_connected_view().is_ok()
                        })
                })
            })
        else {
            return false;
        };
        self.environment_manager
            .with_current_registration(
                &admission.selection.environment_id,
                &admission.registration,
                || guard.commit(cancelled),
            )
            .unwrap_or(false)
    }

    /// Captures configured bindings without resolving readiness or losing config ownership.
    /// Inheritance and eviction retain these bindings; execution and validation resolve a view.
    pub(crate) fn configured_snapshot_now(&self) -> TurnEnvironmentSnapshot {
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Self::snapshot_state(&configured)
    }

    /// Retains verifier eligibility, but not a turn's execution grant, across eviction.
    pub(crate) fn snapshot_for_eviction(
        &self,
        defaults: &[DefaultSecondaryEnvironment],
    ) -> TurnEnvironmentSnapshot {
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut snapshot = Self::snapshot_state(&configured);
        for default in defaults {
            let DefaultSecondaryEnvironment::InitiallyUnavailable(original) = default else {
                continue;
            };
            let mut selection = original.rejection.clone();
            selection.config =
                EnvironmentConfigState::Ready(configured.thread_defaults.for_selection(&selection));
            if matches_initial_rejection(&configured, &selection, original) {
                if let Some(inherited) =
                    InheritedDefaultSecondary::for_eviction(Arc::clone(original), selection)
                {
                    snapshot.inherited_default_secondaries.push(inherited);
                }
            }
        }
        snapshot
    }

    /// Inheritance must not restore authority excluded from the active turn.
    pub(crate) fn inherited_snapshot_now(&self) -> TurnEnvironmentSnapshot {
        let active = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Self::execution_snapshot(
            &configured,
            active.default_secondary_admissions.as_ref(),
            /*include_initial_recovery*/ false,
            None,
        )
    }

    /// Keep default secondaries unavailable while their instructions are being checked.
    pub(crate) fn begin_default_secondary_admissions(
        &self,
        requested: &[TurnEnvironmentSelection],
        defaults: &[DefaultSecondaryEnvironment],
    ) -> Option<DefaultSecondaryAdmissions> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Self::revoke_initial_attempts(state.default_secondary_admissions.as_ref());
        let local_primary = requested.first().is_some_and(|primary| {
            state.environments.first().is_some_and(|active| {
                !active.attachment.environment.is_remote()
                    && active.selection.has_same_workspace(primary)
            })
        });
        let mut secondaries = state
            .environments
            .iter()
            .filter(|environment| {
                local_primary
                    && environment.config_origin == EnvironmentConfigOrigin::Thread
                    && environment.attachment.environment.is_remote()
                    && defaults.iter().any(|default| {
                        matches!(default, DefaultSecondaryEnvironment::Ready(default)
                            if default.has_same_workspace(&environment.selection))
                    })
            })
            .map(|environment| DefaultSecondaryAdmission {
                selection: environment.selection.clone(),
                registration: Arc::clone(&environment.attachment.environment),
                verified: None,
                initial_recovery: None,
                on_demand_turn_id: None,
                on_demand_grant: None,
            })
            .collect::<Vec<_>>();
        let mut pending = Vec::new();
        if local_primary {
            for default in defaults {
                let DefaultSecondaryEnvironment::InitiallyUnavailable(original) = default else {
                    continue;
                };
                let mut input = original.rejection.clone();
                input.config = EnvironmentConfigState::FromThread;
                let (selection, _) = resolve_selection_config(input, &state.thread_defaults);
                if !matches_initial_rejection(&state, &selection, original) {
                    continue;
                }
                let Some(registration) = original.registration.get() else {
                    pending.push(InheritedDefaultSecondary::capture(
                        Arc::clone(original),
                        selection,
                    ));
                    continue;
                };
                if !registration.is_remote() {
                    continue;
                }
                let admission = DefaultSecondaryAdmission {
                    selection,
                    registration,
                    verified: None,
                    initial_recovery: Some(InitialDefaultSecondaryAttempt::new(Arc::clone(
                        original,
                    ))),
                    on_demand_turn_id: None,
                    on_demand_grant: None,
                };
                if admission.matches_initial_rejection(&state) {
                    secondaries.push(admission);
                }
            }
        }
        let admissions =
            (!secondaries.is_empty() || !pending.is_empty()).then(|| DefaultSecondaryAdmissions {
                turn: Arc::new(()),
                started: Instant::now(),
                secondaries,
                pending,
            });
        state.default_secondary_admissions = admissions.clone();
        admissions
    }

    fn is_current_registration(&self, admission: &DefaultSecondaryAdmission) -> bool {
        self.environment_manager
            .get_environment(&admission.selection.environment_id)
            .is_some_and(|current| Arc::ptr_eq(&current, &admission.registration))
    }

    fn retry_rolled_back_grant(
        &self,
        state: &mut ThreadEnvironmentsState,
        rejection: &TurnEnvironmentSelection,
        turn_id: &str,
    ) {
        let index = state
            .default_secondary_admissions
            .as_ref()
            .and_then(|admissions| {
                admissions.secondaries.iter().position(|admission| {
                    let (Some(attempt), Some(grant)) =
                        (&admission.initial_recovery, &admission.on_demand_grant)
                    else {
                        return false;
                    };
                    let grant_state = grant.state.lock().unwrap_or_else(PoisonError::into_inner);
                    admission.on_demand_turn_id.as_deref() == Some(turn_id)
                        && attempt.original.rejection == *rejection
                        && !attempt.authority.is_cancelled()
                        && attempt.revoked.is_cancelled()
                        && !grant_state.committed
                        && grant_state.requesters == 0
                        && matches_initial_rejection(state, &admission.selection, &attempt.original)
                        && self.is_current_registration(admission)
                })
            });
        let Some(index) = index else { return };
        let admission = &mut state
            .default_secondary_admissions
            .as_mut()
            .expect("matched admissions")
            .secondaries[index];
        let attempt = admission
            .initial_recovery
            .as_mut()
            .expect("matched recovery");
        attempt.revoked = attempt.authority.child_token();
        admission.verified = None;
        admission.on_demand_grant = None;
    }

    /// Verifies a quarantined default secondary for the next model step, not the caller's step.
    pub(crate) async fn verify_requested_default_secondary(
        &self,
        config: &Arc<Config>,
        rejection: &TurnEnvironmentSelection,
        turn_id: &str,
        cancelled: &CancellationToken,
    ) -> Option<OnDemandGrantGuard> {
        let deadline = Instant::now() + ON_DEMAND_SECONDARY_DISCOVERY_BUDGET;
        let candidate = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.retry_rolled_back_grant(&mut state, rejection, turn_id);
            state
                .default_secondary_admissions
                .as_ref()
                .and_then(|admissions| {
                    admissions
                        .secondaries
                        .iter()
                        .find_map(|admission| {
                            let attempt = admission.initial_recovery.as_ref()?;
                            (attempt.original.rejection == *rejection
                                && admission.matches_initial_rejection(&state))
                            .then(|| (Arc::clone(&admissions.turn), Arc::clone(&attempt.original)))
                        })
                        .or_else(|| {
                            admissions.pending.iter().find_map(|pending| {
                                (pending.original.rejection == *rejection
                                    && !pending.authority.is_cancelled()
                                    && matches_initial_rejection(
                                        &state,
                                        &pending.selection,
                                        &pending.original,
                                    ))
                                .then(|| {
                                    (Arc::clone(&admissions.turn), Arc::clone(&pending.original))
                                })
                            })
                        })
                })
        };
        let Some((turn, original)) = candidate else {
            return None;
        };
        // Concurrent requests for the same selection share one verification and installation.
        let _guard = tokio::select! {
            _ = cancelled.cancelled() => return None,
            _ = tokio::time::sleep_until(deadline) => return None,
            guard = original.on_demand.lock() => guard,
        };
        let mut admission = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.retry_rolled_back_grant(&mut state, rejection, turn_id);
            state
                .default_secondary_admissions
                .as_ref()
                .and_then(|admissions| {
                    Arc::ptr_eq(&admissions.turn, &turn).then_some(admissions)?;
                    admissions
                        .secondaries
                        .iter()
                        .find(|admission| {
                            admission.initial_recovery.as_ref().is_some_and(|attempt| {
                                Arc::ptr_eq(&attempt.original, &original)
                                    && admission.matches_initial_rejection(&state)
                            })
                        })
                        .cloned()
                })
        };
        if admission.is_none() {
            let registration = tokio::select! {
                _ = cancelled.cancelled() => return None,
                _ = original.revoked.cancelled() => return None,
                _ = tokio::time::sleep_until(deadline) => return None,
                registration = original.registration.wait() => registration,
            };
            let Some(registration) = registration.filter(|registration| registration.is_remote())
            else {
                return None;
            };
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let pending = state
                .default_secondary_admissions
                .as_ref()
                .and_then(|admissions| {
                    Arc::ptr_eq(&admissions.turn, &turn).then_some(admissions)?;
                    admissions.pending.iter().position(|pending| {
                        Arc::ptr_eq(&pending.original, &original)
                            && !pending.authority.is_cancelled()
                            && matches_initial_rejection(&state, &pending.selection, &original)
                    })
                });
            let Some(index) = pending else {
                return None;
            };
            let admissions = state
                .default_secondary_admissions
                .as_mut()
                .expect("matched admissions");
            let pending = admissions.pending.remove(index);
            let new = DefaultSecondaryAdmission {
                selection: pending.selection,
                registration,
                verified: None,
                initial_recovery: Some(InitialDefaultSecondaryAttempt::new(Arc::clone(&original))),
                on_demand_turn_id: None,
                on_demand_grant: None,
            };
            admissions.secondaries.push(new.clone());
            admission = Some(new);
        }
        let Some(admission) = admission else {
            return None;
        };
        if !self.is_current_registration(&admission) || cancelled.is_cancelled() {
            return None;
        }
        if admission
            .verified
            .as_ref()
            .is_some_and(|environment| environment.environment().check_connected_view().is_ok())
        {
            return admission
                .on_demand_grant
                .as_ref()
                .and_then(OnDemandGrant::acquire);
        }
        let verified = if original.background.is_some() {
            original
                .verify_on_demand(config, &admission.selection, cancelled, deadline)
                .await
        } else {
            let attempt = admission
                .initial_recovery
                .as_ref()
                .expect("initial recovery");
            let verified = secondary_verifier::with_on_demand_permit(
                cancelled,
                &attempt.authority,
                deadline,
                async {
                    admission.registration.wait_until_ready().await.ok()?;
                    if !self.is_current_registration(&admission) {
                        return None;
                    }
                    let bound = admission
                        .registration
                        .connected_initial_default_recovery_view(attempt.revoked.clone())
                        .ok()?;
                    let mut environment = TurnEnvironment::new(
                        admission.selection.clone(),
                        EnvironmentConfigOrigin::Thread,
                        Arc::new(bound),
                        /*shell*/ None,
                    );
                    verify_secondary_instructions(config, &mut environment).await?;
                    Some(environment)
                },
            )
            .await
            .flatten();
            verified.map(|environment| (environment, attempt.revoked.clone()))
        };
        let Some((mut environment, revoked)) = verified else {
            return None;
        };
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let index = state
            .default_secondary_admissions
            .as_ref()
            .and_then(|admissions| {
                Arc::ptr_eq(&admissions.turn, &turn).then_some(admissions)?;
                admissions.secondaries.iter().position(|current| {
                    current.initial_recovery.as_ref().is_some_and(|attempt| {
                        Arc::ptr_eq(&attempt.original, &original)
                            && current.matches_initial_rejection(&state)
                            && self.is_current_registration(current)
                    })
                })
            });
        let Some(index) = index.filter(|_| {
            !cancelled.is_cancelled()
                && !revoked.is_cancelled()
                && environment.environment().check_connected_view().is_ok()
        }) else {
            revoked.cancel();
            return None;
        };
        environment.initial_recovery = Some(Arc::new(InitialTurnEnvironmentRecovery {
            rejection: original.rejection.clone(),
            revoked: revoked.clone(),
            requires_empty_mcp: !original.permits_execution(),
            reuse_unrelated_mcp_pending: AtomicBool::new(!original.permits_execution()),
        }));
        if original.permits_execution() {
            environment.shell_snapshot = Self::start_shell_snapshot_task(
                self.shell_snapshot.clone(),
                Arc::clone(environment.environment()),
                environment.selection.cwd.clone(),
                environment.shell.clone(),
                &environment.selection.config,
            );
        }
        environment.shell_snapshot_cache = Arc::default();
        let admission = &mut state
            .default_secondary_admissions
            .as_mut()
            .expect("matched admissions")
            .secondaries[index];
        admission
            .initial_recovery
            .as_mut()
            .expect("matched recovery")
            .revoked = revoked;
        admission.verified = Some(environment);
        admission.on_demand_turn_id = Some(turn_id.to_owned());
        let grant = Arc::new(OnDemandGrant {
            revoked: admission
                .initial_recovery
                .as_ref()
                .expect("matched recovery")
                .revoked
                .clone(),
            requires_empty_mcp: !original.permits_execution(),
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant)?;
        admission.on_demand_grant = Some(grant);
        Some(guard)
    }

    /// Revoke grants installed after the turn's initial environment snapshot was captured.
    pub(crate) fn revoke_on_demand_for_turn(
        &self,
        turn_id: &str,
        environment_id: Option<&str>,
    ) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut changed = false;
        if let Some(admissions) = &state.default_secondary_admissions {
            for admission in &admissions.secondaries {
                if admission.on_demand_turn_id.as_deref() == Some(turn_id)
                    && environment_id.is_none_or(|id| admission.selection.environment_id == id)
                    && let Some(attempt) = &admission.initial_recovery
                    && (!attempt.authority.is_cancelled() || !attempt.revoked.is_cancelled())
                {
                    attempt.revoke();
                    changed = true;
                }
            }
        }
        changed
    }

    pub(crate) async fn verify_default_secondaries(
        &self,
        config: &Config,
        mut admissions: DefaultSecondaryAdmissions,
        denied: TurnEnvironmentSnapshot,
    ) -> TurnEnvironmentSnapshot {
        let raw = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state
                .default_secondary_admissions
                .as_ref()
                .filter(|current| Arc::ptr_eq(&current.turn, &admissions.turn))
                .map(|_| Self::snapshot_state(&state).refresh_readiness())
        };
        let Some(raw) = raw else {
            return self.resolve_snapshot(denied).await;
        };
        let background_config = admissions
            .secondaries
            .iter()
            .any(|admission| {
                admission
                    .initial_recovery
                    .as_ref()
                    .is_some_and(|attempt| attempt.original.background.is_some())
            })
            .then(|| Arc::new(config.clone()));
        let deadline = Instant::now() + REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
        let turn_started = admissions.started;
        futures::stream::iter(admissions.secondaries.iter_mut())
            .for_each_concurrent(16, |admission| {
                let raw = &raw;
                let background_config = background_config.as_ref();
                async move {
                    if admission
                        .initial_recovery
                        .as_ref()
                        .is_some_and(|attempt| !attempt.original.permits_execution())
                    {
                        return;
                    }
                    if admission.initial_recovery.is_some()
                        && !self.is_current_registration(admission)
                    {
                        return;
                    }
                    let mut environment = if let Some(attempt) = &mut admission.initial_recovery {
                        if attempt.original.background.is_some() {
                            let original = Arc::clone(&attempt.original);
                            if let Some(config) = background_config
                                && let Some((mut environment, revoked)) = original
                                    .take_verified_or_start(
                                        config,
                                        &admission.selection,
                                        Some(turn_started),
                                    )
                            {
                                attempt.revoked = revoked.clone();
                                environment.initial_recovery =
                                    Some(Arc::new(InitialTurnEnvironmentRecovery {
                                        rejection: original.rejection.clone(),
                                        revoked,
                                        requires_empty_mcp: false,
                                        reuse_unrelated_mcp_pending: AtomicBool::new(false),
                                    }));
                                admission.verified = Some(environment);
                            }
                            return;
                        }
                        let Ok(bound) = admission
                            .registration
                            .connected_initial_default_recovery_view(attempt.revoked.clone())
                        else {
                            return;
                        };
                        let mut environment = TurnEnvironment::new(
                            admission.selection.clone(),
                            EnvironmentConfigOrigin::Thread,
                            Arc::new(bound),
                            /*shell*/ None,
                        );
                        environment.initial_recovery =
                            Some(Arc::new(InitialTurnEnvironmentRecovery {
                                rejection: attempt.original.rejection.clone(),
                                revoked: attempt.revoked.clone(),
                                requires_empty_mcp: false,
                                reuse_unrelated_mcp_pending: AtomicBool::new(false),
                            }));
                        environment
                    } else {
                        let Some(mut environment) = raw
                            .turn_environments()
                            .find(|environment| {
                                admission.matches(
                                    &environment.selection,
                                    environment.config_origin,
                                    environment.environment(),
                                )
                            })
                            .cloned()
                        else {
                            return;
                        };
                        let Ok(bound) = environment.environment().connected_view() else {
                            return;
                        };
                        environment.attachment =
                            environment.attachment.bind_environment(Arc::new(bound));
                        environment
                    };
                    let Ok(Some(())) = tokio::time::timeout_at(
                        deadline,
                        verify_secondary_instructions(config, &mut environment),
                    )
                    .await
                    else {
                        tracing::warn!(
                            environment_id = %admission.selection.environment_id,
                            "default secondary AGENTS.md discovery failed for this turn"
                        );
                        return;
                    };
                    admission.verified = Some(environment);
                }
            })
            .await;
        let snapshot = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !state
                .default_secondary_admissions
                .as_ref()
                .is_some_and(|current| {
                    Arc::ptr_eq(&current.turn, &admissions.turn)
                        && current.secondaries.iter().all(|admission| {
                            admission
                                .initial_recovery
                                .as_ref()
                                .is_none_or(|attempt| !attempt.revoked.is_cancelled())
                        })
                })
            {
                Self::revoke_initial_attempts(Some(&admissions));
                denied
            } else {
                for admission in &mut admissions.secondaries {
                    let still_selected = if admission.initial_recovery.is_some() {
                        // Pending verification must remain eligible for an on-demand request.
                        admission.matches_initial_rejection(&state)
                            && self.is_current_registration(admission)
                            && admission.verified.as_ref().is_none_or(|environment| {
                                environment.environment().check_connected_view().is_ok()
                            })
                    } else {
                        state.environments.iter().any(|environment| {
                            admission.matches(
                                &environment.selection,
                                environment.config_origin,
                                &environment.attachment.environment,
                            )
                        })
                    };
                    if !still_selected {
                        if let Some(attempt) = &admission.initial_recovery {
                            attempt.revoke();
                        }
                        admission.verified = None;
                    }
                    if let Some(environment) = &mut admission.verified {
                        // A shell snapshot from an older connection does not belong to this view.
                        environment.shell_snapshot = Self::start_shell_snapshot_task(
                            self.shell_snapshot.clone(),
                            Arc::clone(environment.environment()),
                            environment.selection.cwd.clone(),
                            environment.shell.clone(),
                            &environment.selection.config,
                        );
                        environment.shell_snapshot_cache = Arc::default();
                    }
                }
                state.default_secondary_admissions = Some(admissions);
                Self::execution_snapshot(
                    &state,
                    state.default_secondary_admissions.as_ref(),
                    /*include_initial_recovery*/ true,
                    None,
                )
            }
        };
        self.resolve_snapshot(snapshot).await
    }

    fn execution_snapshot(
        state: &ThreadEnvironmentsState,
        admissions: Option<&DefaultSecondaryAdmissions>,
        include_initial_recovery: bool,
        pending_grant: Option<&Arc<OnDemandGrant>>,
    ) -> TurnEnvironmentSnapshot {
        let mut snapshot = Self::snapshot_state(state);
        if let Some(admissions) = admissions {
            snapshot.inherited_default_secondaries.extend(
                admissions
                    .pending
                    .iter()
                    .filter(|pending| {
                        !pending.authority.is_cancelled()
                            && matches_initial_rejection(
                                state,
                                &pending.selection,
                                &pending.original,
                            )
                    })
                    .cloned(),
            );
            for admission in &admissions.secondaries {
                if let Some(attempt) = &admission.initial_recovery
                    && admission.matches_initial_rejection(state)
                {
                    snapshot.inherited_default_secondaries.push(
                        InheritedDefaultSecondary::capture(
                            Arc::clone(&attempt.original),
                            admission.selection.clone(),
                        ),
                    );
                }
                if let Some(environment) = snapshot.environments.iter_mut().find(|environment| {
                    let selection = match environment {
                        TurnEnvironmentState::Starting(starting) => &starting.selection,
                        TurnEnvironmentState::Ready(ready) => &ready.selection,
                        TurnEnvironmentState::Failed { selection, .. } => selection,
                    };
                    selection.environment_id == admission.selection.environment_id
                }) {
                    let verified = admission.verified.as_ref().filter(|verified| {
                        if let Some(grant) = &admission.on_demand_grant
                            && !grant.committed()
                            && !pending_grant.is_some_and(|pending| Arc::ptr_eq(pending, grant))
                        {
                            return false;
                        }
                        if admission.initial_recovery.is_some() {
                            let normally_admitted = admission
                                .initial_recovery
                                .as_ref()
                                .is_some_and(|attempt| attempt.original.permits_execution());
                            let selected_grant =
                                admission.on_demand_grant.as_ref().is_some_and(|grant| {
                                    grant.committed()
                                        || pending_grant
                                            .is_some_and(|pending| Arc::ptr_eq(pending, grant))
                                });
                            return (normally_admitted || selected_grant)
                                && include_initial_recovery
                                && admission.matches_initial_rejection(state)
                                && verified.environment().check_connected_view().is_ok();
                        }
                        let TurnEnvironmentState::Starting(starting) = &*environment else {
                            return false;
                        };
                        admission.matches(
                            &starting.selection,
                            starting.config_origin,
                            &starting.attachment.environment,
                        ) && verified.environment().check_connected_view().is_ok()
                    });
                    // An initial recovery may only overlay its exact rejection. An owner
                    // decision in the raw snapshot supersedes the old attempt.
                    if admission.initial_recovery.is_some() && verified.is_none() {
                        continue;
                    }
                    *environment = verified.map_or_else(
                        || admission.unavailable(),
                        |verified| TurnEnvironmentState::Ready(verified.clone()),
                    );
                } else {
                    // An active step can remove a selection, but cannot regrant it via MCP lookup.
                    snapshot.environments.push(admission.unavailable());
                }
            }
        }
        snapshot
    }

    fn snapshot_state(state: &ThreadEnvironmentsState) -> TurnEnvironmentSnapshot {
        // Keep the startup results, but not the senders that would keep removed Pending work alive.
        let mut environments: Vec<_> = state
            .environments
            .iter()
            .map(|environment| {
                TurnEnvironmentState::Starting(StartingTurnEnvironment {
                    selection: environment.selection.clone(),
                    config_origin: environment.config_origin,
                    resolution: environment.resolution.clone(),
                    attachment: Arc::clone(&environment.attachment),
                    owner_config_result: environment.owner_config_result.clone().or_else(|| {
                        environment
                            .pending_completion
                            .as_ref()
                            .map(pending_configuration)
                    }),
                })
            })
            .collect();
        for (position, selection) in &state.startup_rejections {
            let error = selection
                .config
                .failure_reason()
                .expect("startup rejection");
            environments.insert(
                *position,
                TurnEnvironmentState::Failed {
                    selection: selection.clone(),
                    required_skills: Vec::new(),
                    error: error.to_owned(),
                },
            );
        }
        TurnEnvironmentSnapshot {
            environments,
            ..Default::default()
        }
    }

    /// Applies the same startup policy to an already captured selection without adopting newer ones.
    #[tracing::instrument(
        name = "environments.snapshot",
        skip_all,
        fields(
            environment_count = snapshot.environments.len(),
            non_blocking = non_blocking_snapshots,
        )
    )]
    pub(crate) fn resolve_snapshot(
        &self,
        snapshot: TurnEnvironmentSnapshot,
    ) -> impl Future<Output = TurnEnvironmentSnapshot> + Send + 'static {
        let non_blocking_snapshots = self.non_blocking_snapshots;
        async move {
            if !non_blocking_snapshots {
                for starting in snapshot.starting() {
                    if !matches!(starting.selection.config, EnvironmentConfigState::Pending) {
                        let _ = starting.wait_until_ready().await;
                    }
                }
            }
            // An earlier environment may have become ready while we waited for a later one.
            snapshot.refresh_readiness()
        }
    }

    pub(crate) fn environment_manager(&self) -> Arc<EnvironmentManager> {
        Arc::clone(&self.environment_manager)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum TurnEnvironmentState {
    Ready(TurnEnvironment),
    Starting(StartingTurnEnvironment),
    /// Unavailable for execution, but still selected when evaluating permissions.
    Failed {
        // Keep the input form so connection failure doesn't hide whether config comes from the thread.
        selection: TurnEnvironmentSelection,
        required_skills: Vec<String>,
        error: String,
    },
}

impl TurnEnvironmentState {
    fn initial_recovery_rejection(&self) -> Option<&TurnEnvironmentSelection> {
        let Self::Ready(environment) = self else {
            return None;
        };
        environment
            .initial_recovery
            .as_ref()
            .map(|recovery| &recovery.rejection)
    }

    fn inheritance_rejection(&self) -> Option<&TurnEnvironmentSelection> {
        match self {
            Self::Failed { selection, .. }
                if selection.config == EnvironmentConfigState::StartupUnavailable =>
            {
                Some(selection)
            }
            _ => self.initial_recovery_rejection(),
        }
    }

    fn initial_recovery_denied(selection: TurnEnvironmentSelection) -> Self {
        let error = selection
            .config
            .failure_reason()
            .expect("initial startup rejection");
        Self::Failed {
            error: error.to_owned(),
            selection,
            required_skills: Vec::new(),
        }
    }

    fn from_resolution(
        starting: StartingTurnEnvironment,
        resolved: Option<TurnEnvironmentResult>,
    ) -> Self {
        let required_skills =
            if starting.selection.config == EnvironmentConfigState::StartupUnavailable {
                Vec::new()
            } else {
                starting.attachment.environment.required_skills().to_vec()
            };
        if let Some(error) = starting.selection.config.failure_reason() {
            let error = error.to_owned();
            return Self::Failed {
                required_skills,
                selection: starting
                    .config_origin
                    .into_input_selection(starting.selection),
                error,
            };
        }
        match resolved {
            Some(Ok(environment)) => match environment.into_turn_environment(
                starting.selection.clone(),
                starting.config_origin,
                starting.attachment,
            ) {
                Ok(environment) => Self::Ready(environment),
                Err(error) => Self::Failed {
                    required_skills,
                    selection: starting
                        .config_origin
                        .into_input_selection(starting.selection),
                    error,
                },
            },
            Some(Err(err)) => {
                tracing::debug!(
                    environment_id = %starting.selection.environment_id,
                    "skipping failed turn environment: {err}"
                );
                Self::Failed {
                    required_skills,
                    selection: starting
                        .config_origin
                        .into_input_selection(starting.selection),
                    error: err.to_string(),
                }
            }
            None => Self::Starting(starting),
        }
    }
}

/// Existing environment bindings captured for a turn. Internal child threads can
/// retain these bindings without resolving a different set of environments.
#[derive(Clone, Debug, Default)]
pub struct TurnEnvironmentSnapshot {
    // Keep every selected environment, including failures, in its original order.
    pub(crate) environments: Vec<TurnEnvironmentState>,
    // Eligibility is not an execution grant; children must verify their own instructions.
    pub(crate) inherited_default_secondaries: Vec<InheritedDefaultSecondary>,
}

#[derive(Clone, Debug)]
/// Captures the parent's eligibility without transferring its active execution grant.
pub(crate) struct InheritedDefaultSecondary {
    original: Arc<InitialDefaultSecondary>,
    selection: TurnEnvironmentSelection,
    authority: CancellationToken,
    eviction_transfer: Option<Arc<EvictionAuthorityTransfer>>,
    // Retain the worker restriction across descendant and eviction snapshots.
    worker_permission_profile: Option<PermissionProfileSnapshot>,
}

/// Keeps a policy authority alive only while an eviction snapshot owns it.
#[derive(Debug)]
struct EvictionAuthorityTransfer {
    original: Weak<InitialDefaultSecondary>,
    owner: Arc<EvictionAuthorityOwner>,
}

/// Cancels an abandoned authority after the evicted session has stopped.
#[derive(Debug)]
struct EvictionAuthorityOwner {
    original: Weak<InitialDefaultSecondary>,
    authority: CancellationToken,
    inherited_authority: Arc<Mutex<CancellationToken>>,
}

impl Drop for EvictionAuthorityOwner {
    fn drop(&mut self) {
        if self
            .original
            .upgrade()
            .is_none_or(|original| original.revoked.is_cancelled())
        {
            self.authority.cancel();
            self.inherited_authority
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .cancel();
        }
    }
}

impl Drop for EvictionAuthorityTransfer {
    fn drop(&mut self) {
        if let Some(original) = self.original.upgrade() {
            original.eviction_transfers.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl InheritedDefaultSecondary {
    fn capture(
        original: Arc<InitialDefaultSecondary>,
        selection: TurnEnvironmentSelection,
    ) -> Self {
        let authority = original
            .inherited_authority
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Self {
            worker_permission_profile: original.worker_permission_profile.clone(),
            original,
            selection,
            authority,
            eviction_transfer: None,
        }
    }

    fn for_eviction(
        original: Arc<InitialDefaultSecondary>,
        selection: TurnEnvironmentSelection,
    ) -> Option<Self> {
        let authority = original.eviction_authority.as_ref()?.clone();
        if original.revoked.is_cancelled() || authority.is_cancelled() {
            return None;
        }
        original.eviction_transfers.fetch_add(1, Ordering::AcqRel);
        let owner = original.eviction_owner.clone().unwrap_or_else(|| {
            Arc::new(EvictionAuthorityOwner {
                original: Arc::downgrade(&original),
                authority: authority.clone(),
                inherited_authority: Arc::clone(&original.inherited_authority),
            })
        });
        let transfer = Arc::new(EvictionAuthorityTransfer {
            original: Arc::downgrade(&original),
            owner,
        });
        Some(Self {
            worker_permission_profile: original.worker_permission_profile.clone(),
            original,
            selection,
            authority,
            eviction_transfer: Some(transfer),
        })
    }
}

/// Restricts a built-in workspace profile to the grants present in both snapshots.
fn restricted_workspace_worker_profile(
    live: &PermissionProfileSnapshot,
    retained: &PermissionProfileSnapshot,
    roots: &[PathUri],
) -> Option<PermissionProfileSnapshot> {
    if !live.profile_workspace_roots().is_empty() {
        return None;
    }
    match live.active_permission_profile() {
        Some(active)
            if active.id == BUILT_IN_PERMISSION_PROFILE_WORKSPACE && active.extends.is_none() => {}
        // Unnamed profiles have no named provenance to transfer to the worker.
        None if retained.active_permission_profile().is_none() => {}
        _ => return None,
    }
    let profile = live.permission_profile();
    let network = profile.network_sandbox_policy();
    let retained_profile = retained
        .permission_profile()
        .clone()
        .materialize_project_roots_with_path_uris(roots);
    let retained_policy = retained_profile.file_system_sandbox_policy();
    if ![false, true].into_iter().any(|exclude_tmpdir| {
        [false, true].into_iter().any(|exclude_slash_tmp| {
            let template = PermissionProfile::workspace_write_with(
                &[],
                network,
                exclude_tmpdir,
                exclude_slash_tmp,
            );
            if *profile == template {
                return true;
            }
            if live.active_permission_profile().is_some() {
                return false;
            }
            let template_policy = template.file_system_sandbox_policy();
            let mut comparison = profile.file_system_sandbox_policy();
            // Ignore these entries only for template recognition; the worker keeps them.
            // Matching the whole write entry also preserves its missing-path behavior.
            comparison.entries.retain(|entry| {
                if template_policy.entries.contains(entry) {
                    return true;
                }
                match (&entry.path, entry.access) {
                    (FileSystemPath::Path { .. }, FileSystemAccessMode::Read) => false,
                    (FileSystemPath::Path { .. }, FileSystemAccessMode::Write)
                        if retained_policy.entries.contains(entry) =>
                    {
                        false
                    }
                    _ => true,
                }
            });
            PermissionProfile::from_runtime_permissions(&comparison, network) == template
        })
    }) {
        return None;
    }
    let worker = profile
        .clone()
        .materialize_project_roots_with_path_uris(roots);
    if worker.network_sandbox_policy() != retained_profile.network_sandbox_policy() {
        return None;
    }
    let mut worker_policy = worker.file_system_sandbox_policy();
    if worker_policy.kind != retained_policy.kind
        || worker_policy.glob_scan_max_depth != retained_policy.glob_scan_max_depth
        || worker_policy
            .entries
            .iter()
            .any(|entry| !retained_policy.entries.contains(entry))
        || retained_policy
            .entries
            .iter()
            .any(|entry| entry.access == FileSystemAccessMode::Deny)
    {
        return None;
    }
    // The built-in workspace profile grants global reads. Retain all recorded
    // read-only carveouts when a dropped workspace overlaps a worker root.
    for entry in retained_policy.entries {
        if entry.access == FileSystemAccessMode::Read && !worker_policy.entries.contains(&entry) {
            worker_policy.entries.push(entry);
        }
    }
    let profile = PermissionProfile::from_runtime_permissions(&worker_policy, network);
    Some(match retained.active_permission_profile() {
        Some(active) => PermissionProfileSnapshot::active_with_profile_workspace_roots(
            profile,
            active,
            retained.profile_workspace_roots().to_vec(),
        ),
        None => PermissionProfileSnapshot::legacy(profile),
    })
}

impl TurnEnvironmentSnapshot {
    /// A profile mismatch must not borrow configuration from the parent.
    pub(crate) fn discard_inherited_environment_authority(&mut self) {
        self.inherited_default_secondaries.clear();
        // Failed entries can also retain a Ready owner configuration. Thread-owned
        // selections are reconstructed separately from the child's checkpoint.
        for environment in &mut self.environments {
            if let Some(rejection) = environment.inheritance_rejection().cloned() {
                *environment = TurnEnvironmentState::initial_recovery_denied(rejection);
            }
        }
        self.environments.retain(|environment| {
            matches!(
                environment,
                TurnEnvironmentState::Failed { selection, .. }
                    if selection.config == EnvironmentConfigState::StartupUnavailable
            )
        });
    }

    /// Compares inherited eligibility against the child's retained concrete permissions.
    pub(crate) fn rebind_inherited_secondary_permission_profile(
        &mut self,
        live: &PermissionProfileSnapshot,
        retained: &PermissionProfileSnapshot,
    ) {
        self.inherited_default_secondaries.retain_mut(|inherited| {
            // Otherwise derive a restriction that grants no more than either profile.
            if let EnvironmentConfigState::Ready(config) = &mut inherited.selection.config
                && (config.permission_profile == *live || config.permission_profile == *retained)
            {
                let same_worker_permissions = live
                    .permission_profile()
                    .clone()
                    .materialize_project_roots_with_path_uris(&inherited.selection.workspace_roots)
                    == retained
                        .permission_profile()
                        .clone()
                        .materialize_project_roots_with_path_uris(
                            &inherited.selection.workspace_roots,
                        );
                if !same_worker_permissions {
                    let Some(restricted) = restricted_workspace_worker_profile(
                        live,
                        retained,
                        &inherited.selection.workspace_roots,
                    ) else {
                        return false;
                    };
                    if inherited
                        .worker_permission_profile
                        .as_ref()
                        .is_some_and(|previous| *previous != restricted)
                    {
                        return false;
                    }
                    inherited.worker_permission_profile = Some(restricted);
                }
                config.permission_profile = retained.clone();
                true
            } else {
                false
            }
        });
    }

    pub(crate) fn inherited_default_secondary_count(&self) -> usize {
        self.inherited_default_secondaries.len()
    }

    pub(crate) fn has_verified_secondary_instructions(&self) -> bool {
        self.turn_environments().any(|environment| {
            environment.environment().is_remote()
                && environment.verified_project_instructions.is_some()
        })
    }

    /// Excludes an optional worker when its complete instructions cannot reach the model.
    pub(crate) fn quarantine_instruction_budget(&mut self, environment_id: &str) -> bool {
        let Some(state) = self.environments.iter_mut().find(|state| {
            matches!(state, TurnEnvironmentState::Ready(environment)
                if environment.selection.environment_id == environment_id
                    && environment.environment().is_remote()
                    && environment.verified_project_instructions.is_some())
        }) else {
            return false;
        };
        let TurnEnvironmentState::Ready(environment) = state else {
            unreachable!()
        };
        let selection = if let Some(recovery) = &environment.initial_recovery {
            recovery.revoked.cancel();
            recovery.rejection.clone()
        } else {
            let mut selection = environment.selection();
            selection.config = EnvironmentConfigState::StartupUnavailable;
            selection
        };
        *state = TurnEnvironmentState::Failed {
            error: crate::agents_md::VerifiedInstructionBudgetExceeded {
                environment_id: environment_id.to_string(),
            }
            .to_string(),
            selection,
            required_skills: Vec::new(),
        };
        true
    }

    /// Derives independent child verifiers bounded by the parent's captured configuration.
    pub(crate) fn child_default_secondaries(
        &self,
        manager: &Arc<EnvironmentManager>,
    ) -> Vec<DefaultSecondaryEnvironment> {
        let limit = Arc::new(Semaphore::new(16));
        self.inherited_default_secondaries
            .iter()
            .filter_map(|inherited| {
                let EnvironmentConfigState::Ready(config) = &inherited.selection.config else {
                    return None;
                };
                let original = &inherited.original;
                let same_thread = inherited.eviction_transfer.is_some();
                let policy = if same_thread {
                    inherited.authority.clone()
                } else {
                    inherited.authority.child_token()
                };
                let revoked = policy.child_token();
                if policy.is_cancelled() || revoked.is_cancelled() {
                    return None;
                }
                let mut child = InitialDefaultSecondary::new(
                    original.rejection.clone(),
                    original.registration.clone(),
                    revoked,
                    Some(BackgroundSecondaryVerification {
                        limit: Arc::clone(&limit),
                        manager: Arc::downgrade(manager),
                        pending: Mutex::new(None),
                    }),
                    Some(config.clone()),
                );
                child.worker_permission_profile = if inherited.worker_permission_profile.is_some()
                    || original.selected_worker_admission.is_none()
                {
                    inherited.worker_permission_profile.clone()
                } else {
                    // A late worker may have fewer roots than the child. Retain the
                    // child's read-only carveouts before permitting its first command.
                    let primary = self.primary()?;
                    let live = &primary.config().permission_profile;
                    if config.permission_profile != *live {
                        return None;
                    }
                    let profile = live
                        .permission_profile()
                        .clone()
                        .materialize_project_roots_with_path_uris(primary.workspace_roots());
                    let retained = match live.active_permission_profile() {
                        Some(active) => {
                            PermissionProfileSnapshot::active_with_profile_workspace_roots(
                                profile,
                                active,
                                live.profile_workspace_roots().to_vec(),
                            )
                        }
                        None => PermissionProfileSnapshot::legacy(profile),
                    };
                    Some(restricted_workspace_worker_profile(
                        live,
                        &retained,
                        &inherited.selection.workspace_roots,
                    )?)
                };
                child.selected_worker_admission = original.selected_worker_admission;
                child.inherited_authority = if same_thread {
                    Arc::clone(&original.inherited_authority)
                } else {
                    Arc::new(Mutex::new(policy.child_token()))
                };
                child.eviction_owner = inherited
                    .eviction_transfer
                    .as_ref()
                    .map(|transfer| Arc::clone(&transfer.owner));
                child.eviction_authority = Some(policy);
                child.owns_registration_capture = false;
                Some(DefaultSecondaryEnvironment::InitiallyUnavailable(Arc::new(
                    child,
                )))
            })
            .collect()
    }

    pub(crate) fn without_initial_recovery(mut self) -> Self {
        for state in &mut self.environments {
            if let Some(rejection) = state.initial_recovery_rejection().cloned() {
                *state = TurnEnvironmentState::initial_recovery_denied(rejection);
            }
        }
        self
    }

    pub(crate) fn revoke_initial_recovery(&self) -> bool {
        let mut changed = false;
        for state in &self.environments {
            if let TurnEnvironmentState::Ready(environment) = state
                && let Some(recovery) = &environment.initial_recovery
                && !recovery.revoked.is_cancelled()
            {
                recovery.revoked.cancel();
                changed = true;
            }
        }
        changed
    }

    /// Keep an inherited rejection in both the bound snapshot and the child's request list.
    /// Otherwise the child can resolve a derived FromThread request against the live registry.
    pub(crate) fn remove_initial_recovery_for_child(
        &mut self,
        requests: &mut Vec<TurnEnvironmentRequest>,
    ) {
        for (position, state) in self.environments.iter_mut().enumerate() {
            let Some(rejection) = state.inheritance_rejection().cloned() else {
                continue;
            };
            if let Some(request) = requests
                .iter_mut()
                .find(|request| request.environment_id == rejection.environment_id)
            {
                if request.config == EnvironmentConfigState::FromThread {
                    request.config = EnvironmentConfigState::StartupUnavailable;
                }
            } else {
                requests.insert(
                    position.min(requests.len()),
                    rejection.clone().into_request(),
                );
            }
            *state = TurnEnvironmentState::initial_recovery_denied(rejection);
        }
    }

    /// Keeps the original root order for child threads and saved history.
    pub(crate) fn selected_capability_roots(&self) -> Vec<SelectedCapabilityRoot> {
        EnvironmentCapabilityRoots::collect(self.environments.iter().map(|environment| {
            let selection = match environment {
                TurnEnvironmentState::Ready(environment) => &environment.selection,
                TurnEnvironmentState::Starting(environment) => &environment.selection,
                TurnEnvironmentState::Failed { selection, .. } => selection,
            };
            &selection.selected_capability_roots
        }))
    }

    pub(crate) fn has_full_access(
        &self,
        approval_policy: AskForApproval,
        thread_profile: &PermissionProfile,
    ) -> bool {
        codex_protocol::protocol::has_full_access(
            approval_policy,
            thread_profile,
            self.refresh_readiness()
                .environments
                .iter()
                .map(|environment| match environment {
                    TurnEnvironmentState::Ready(environment) => &environment.selection.config,
                    TurnEnvironmentState::Starting(_) | TurnEnvironmentState::Failed { .. } => {
                        &EnvironmentConfigState::Pending
                    }
                }),
        )
    }

    /// Promotes completed startup work without adopting newer thread selections.
    pub(crate) fn refresh_readiness(&self) -> Self {
        let environments = self
            .environments
            .iter()
            .map(|environment| match environment {
                TurnEnvironmentState::Ready(environment) => match &environment.initial_recovery {
                    Some(recovery) if environment.environment().check_connected_view().is_err() => {
                        TurnEnvironmentState::initial_recovery_denied(recovery.rejection.clone())
                    }
                    _ => TurnEnvironmentState::Ready(environment.clone()),
                },
                TurnEnvironmentState::Starting(environment) => {
                    TurnEnvironmentState::from_resolution(
                        environment.clone(),
                        environment.resolution.clone().now_or_never(),
                    )
                }
                TurnEnvironmentState::Failed { .. } => environment.clone(),
            })
            .collect();
        Self {
            environments,
            inherited_default_secondaries: self.inherited_default_secondaries.clone(),
        }
    }

    pub(crate) fn turn_environments(&self) -> impl Iterator<Item = &TurnEnvironment> {
        self.environments.iter().filter_map(|environment| {
            let TurnEnvironmentState::Ready(environment) = environment else {
                return None;
            };
            (environment.initial_recovery.is_none()
                || environment.environment().check_connected_view().is_ok())
            .then_some(environment)
        })
    }

    pub(crate) fn starting(&self) -> impl Iterator<Item = &StartingTurnEnvironment> {
        self.environments.iter().filter_map(|environment| {
            let TurnEnvironmentState::Starting(environment) = environment else {
                return None;
            };
            Some(environment)
        })
    }

    pub(crate) fn ready_environment_handles(&self) -> HashMap<String, Arc<Environment>> {
        // A recovery revoked after a caller captured its selections must still use
        // the rejecting bound handle, never fall back to an unguarded registry entry.
        self.environments
            .iter()
            .filter_map(|state| {
                let TurnEnvironmentState::Ready(environment) = state else {
                    return None;
                };
                Some((
                    environment.selection.environment_id.clone(),
                    Arc::clone(environment.environment()),
                ))
            })
            .collect()
    }

    /// Maps each captured environment to its exact ready handle, or `None` when it was starting.
    pub(crate) fn captured_environments(&self) -> HashMap<String, Option<Arc<Environment>>> {
        self.turn_environments()
            .map(|environment| {
                (
                    environment.selection.environment_id.clone(),
                    Some(Arc::clone(environment.environment())),
                )
            })
            .chain(
                self.starting()
                    .map(|environment| (environment.selection.environment_id.clone(), None)),
            )
            .collect()
    }

    pub(crate) fn primary(&self) -> Option<&TurnEnvironment> {
        let Some(TurnEnvironmentState::Ready(environment)) = self.environments.first() else {
            return None;
        };
        (environment.initial_recovery.is_none()
            || environment.environment().check_connected_view().is_ok())
        .then_some(environment)
    }

    pub(crate) fn ensure_registry_primary_ready(&self) -> CodexResult<()> {
        let unavailable = match self.environments.first() {
            Some(TurnEnvironmentState::Starting(starting))
                if starting.config_origin == EnvironmentConfigOrigin::Thread =>
            {
                &starting.selection
            }
            Some(TurnEnvironmentState::Failed { selection, .. })
                if selection.config == EnvironmentConfigState::FromThread =>
            {
                selection
            }
            _ => return Ok(()),
        };
        if unavailable.environment_id == codex_exec_server::LOCAL_ENVIRONMENT_ID {
            return Ok(());
        }
        Err(CodexErr::InvalidRequest(format!(
            "Environment `{}` is not ready. Retry when it is responsive.",
            unavailable.environment_id
        )))
    }

    /// Returns the first selection's executor paths, even when setup is not ready yet.
    pub(crate) fn primary_workspace_root_uris(&self) -> &[PathUri] {
        let selection = match self.environments.first() {
            Some(TurnEnvironmentState::Ready(environment)) => &environment.selection,
            Some(TurnEnvironmentState::Starting(environment)) => &environment.selection,
            Some(TurnEnvironmentState::Failed { selection, .. }) => selection,
            None => return &[],
        };
        &selection.workspace_roots
    }

    /// Returns the primary environment's resolved permissions, or the provided fallback.
    pub(crate) fn permission_profile_or_else(
        &self,
        fallback: impl FnOnce() -> PermissionProfile,
    ) -> PermissionProfile {
        self.primary()
            .map(TurnEnvironment::permission_profile_with_workspace_roots)
            .unwrap_or_else(fallback)
    }

    pub(crate) fn local(&self) -> Option<&TurnEnvironment> {
        self.turn_environments()
            .find(|environment| !environment.environment().is_remote())
    }

    pub(crate) fn local_environment_cwd(&self) -> Option<AbsolutePathBuf> {
        self.local_selection()
            .and_then(|selection| selection.cwd.to_abs_path().ok())
    }

    /// The local workspace remains host-owned while its executor is still starting.
    pub(crate) fn local_selection(&self) -> Option<&TurnEnvironmentSelection> {
        self.environments
            .iter()
            .find_map(|environment| match environment {
                TurnEnvironmentState::Ready(environment)
                    if !environment.environment().is_remote() =>
                {
                    Some(&environment.selection)
                }
                TurnEnvironmentState::Ready(_) => None,
                TurnEnvironmentState::Starting(environment)
                    if environment.selection.environment_id
                        == codex_exec_server::LOCAL_ENVIRONMENT_ID =>
                {
                    Some(&environment.selection)
                }
                TurnEnvironmentState::Starting(_) | TurnEnvironmentState::Failed { .. } => None,
            })
    }

    #[cfg(test)]
    pub(crate) fn primary_environment(&self) -> Option<Arc<codex_exec_server::Environment>> {
        self.primary()
            .map(|environment| Arc::clone(environment.environment()))
    }

    pub(crate) fn to_selections(&self) -> Vec<TurnEnvironmentSelection> {
        self.turn_environments()
            .map(TurnEnvironment::selection)
            .collect()
    }

    /// Captures requirements from the selected registration even when connection setup fails.
    pub(crate) fn required_skills(&self) -> impl Iterator<Item = EnvironmentSkillRequirements<'_>> {
        self.environments.iter().filter_map(|environment| {
            let (selection, required) = match environment {
                TurnEnvironmentState::Ready(environment) => (
                    &environment.selection,
                    environment.environment().required_skills(),
                ),
                TurnEnvironmentState::Starting(environment) => (
                    &environment.selection,
                    environment.attachment.environment.required_skills(),
                ),
                TurnEnvironmentState::Failed {
                    selection,
                    required_skills,
                    ..
                } => (selection, required_skills.as_slice()),
            };
            if required.is_empty() {
                None
            } else {
                Some(EnvironmentSkillRequirements {
                    environment_id: &selection.environment_id,
                    skill_names: required,
                })
            }
        })
    }

    /// Requests for native children retain ready and starting attachments from their spawning step.
    pub(crate) fn inheritable_requests(&self) -> Vec<TurnEnvironmentRequest> {
        self.environments
            .iter()
            .filter_map(|environment| match environment {
                TurnEnvironmentState::Ready(environment) => {
                    Some(environment.initial_recovery.as_ref().map_or_else(
                        || environment.selection(),
                        |recovery| recovery.rejection.clone(),
                    ))
                }
                TurnEnvironmentState::Starting(environment) => Some(
                    environment
                        .config_origin
                        .into_input_selection(environment.selection.clone()),
                ),
                TurnEnvironmentState::Failed { selection, .. }
                    if selection.config == EnvironmentConfigState::StartupUnavailable =>
                {
                    Some(selection.clone())
                }
                TurnEnvironmentState::Failed { .. } => None,
            })
            .map(TurnEnvironmentSelection::into_request)
            .collect()
    }

    /// Returns every captured selection, including those still starting or unable to connect.
    pub(crate) fn all_selections(&self) -> Vec<TurnEnvironmentSelection> {
        self.environments
            .iter()
            .map(|environment| match environment {
                TurnEnvironmentState::Ready(environment) => match &environment.initial_recovery {
                    Some(recovery) if environment.environment().check_connected_view().is_err() => {
                        recovery.rejection.clone()
                    }
                    _ => environment.selection(),
                },
                TurnEnvironmentState::Starting(environment) => environment
                    .config_origin
                    .into_input_selection(environment.selection.clone()),
                TurnEnvironmentState::Failed { selection, .. } => selection.clone(),
            })
            .collect()
    }

    /// Retains starting environments and startup rejections without dropping their permissions
    /// constraints. Other failed environments must reconnect before spawning a child.
    pub(crate) fn to_spawn_selections(
        &self,
    ) -> codex_protocol::error::Result<Vec<TurnEnvironmentSelection>> {
        self.environments
            .iter()
            .map(|environment| match environment {
                TurnEnvironmentState::Ready(environment) => Ok(
                    environment.initial_recovery.as_ref()
                        .map_or_else(|| environment.selection(), |recovery| recovery.rejection.clone()),
                ),
                TurnEnvironmentState::Starting(environment) => Ok(
                    environment
                        .config_origin
                        .into_input_selection(environment.selection.clone()),
                ),
                TurnEnvironmentState::Failed { selection, .. }
                    if selection.config == EnvironmentConfigState::StartupUnavailable =>
                {
                    Ok(selection.clone())
                }
                TurnEnvironmentState::Failed { .. } => Err(codex_protocol::error::CodexErr::Fatal(
                    "cannot inherit a failed environment when spawning an agent; reconnect the environment before retrying".to_string(),
                )),
            })
            .collect()
    }

    pub(crate) fn primary_filesystem(&self) -> Option<Arc<dyn ExecutorFileSystem>> {
        self.primary()
            .map(|environment| environment.environment().get_filesystem())
    }

    pub(crate) fn single_local_environment(&self) -> Option<&TurnEnvironment> {
        if self.starting().next().is_some() {
            return None;
        }
        let mut environments = self.turn_environments();
        let environment = environments.next()?;
        if environments.next().is_some() {
            return None;
        }

        (!environment.environment().is_remote()).then_some(environment)
    }

    pub(crate) fn single_local_environment_cwd(&self) -> Option<AbsolutePathBuf> {
        // TODO(anp): Migrate local-environment consumers to PathUri so this compatibility
        // conversion can be removed.
        self.single_local_environment()?.cwd().to_abs_path().ok()
    }
}

#[cfg(test)]
#[path = "environment_selection_snapshot_tests.rs"]
mod snapshot_tests;

#[cfg(test)]
#[path = "environment_connection_tests.rs"]
mod connection_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn late_grant_requires_empty_mcp_and_rejects_cancelled_validation() {
        let grant = Arc::new(OnDemandGrant {
            revoked: CancellationToken::new(),
            requires_empty_mcp: true,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("requester");
        assert!(!guard.commit(&CancellationToken::new()));
        assert!(!grant.committed());

        let grant = Arc::new(OnDemandGrant {
            revoked: CancellationToken::new(),
            requires_empty_mcp: true,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("requester");
        let cancelled = CancellationToken::new();
        assert!(guard.mark_empty_mcp_verified(&cancelled));
        cancelled.cancel();
        assert!(!guard.commit(&cancelled));
        assert!(!grant.committed());

        let grant = Arc::new(OnDemandGrant {
            revoked: CancellationToken::new(),
            requires_empty_mcp: true,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("requester");
        let cancelled = CancellationToken::new();
        assert!(guard.mark_empty_mcp_verified(&cancelled));
        assert!(guard.commit(&cancelled));
        assert!(grant.committed());
    }

    #[tokio::test]
    async fn on_demand_grant_rolls_back_cancelled_request_without_revoking_a_successful_waiter() {
        let revoked = CancellationToken::new();
        let grant = Arc::new(OnDemandGrant {
            revoked: revoked.clone(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let first = OnDemandGrant::acquire(&grant).expect("first requester");
        let second = OnDemandGrant::acquire(&grant).expect("coalesced requester");
        assert!(!grant.committed());
        let (refreshed, refreshed_rx) = tokio::sync::oneshot::channel();
        let first_task = tokio::spawn(async move {
            let _guard = first;
            let _ = refreshed.send(());
            std::future::pending::<()>().await;
        });
        refreshed_rx.await.expect("post-refresh barrier");
        first_task.abort();
        let _ = first_task.await;
        assert!(
            !revoked.is_cancelled(),
            "the second requester still owns validation"
        );
        assert!(second.commit(&CancellationToken::new()));
        assert!(grant.committed());
        assert!(!revoked.is_cancelled());

        let revoked = CancellationToken::new();
        let grant = Arc::new(OnDemandGrant {
            revoked: revoked.clone(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("requester");
        let (ready, ready_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _guard = guard;
            let _ = ready.send(());
            std::future::pending::<()>().await;
        });
        ready_rx.await.expect("post-refresh barrier");
        task.abort();
        let _ = task.await;
        assert!(
            revoked.is_cancelled(),
            "dropping the future revokes its uncommitted grant"
        );

        let revoked = CancellationToken::new();
        let grant = Arc::new(OnDemandGrant {
            revoked: revoked.clone(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("requester");
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(!guard.commit(&cancelled));
        assert!(revoked.is_cancelled());
    }

    #[tokio::test]
    async fn rolled_back_grant_can_retry_without_restoring_revoked_authority() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment(
                "retry-worker".to_string(),
                "ws://127.0.0.1:1".to_string(),
                None,
            )
            .expect("registration");
        let registration = manager.get_environment("retry-worker").expect("registered");
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: "retry-worker".to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let environments =
            resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
                .await;
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
            CancellationToken::new(),
            None,
            None,
        ));
        environments
            .begin_default_secondary_admissions(
                &[local, rejection.clone()],
                &[DefaultSecondaryEnvironment::InitiallyUnavailable(original)],
            )
            .expect("admission");
        let mut state = environments.state.lock().expect("state");
        let admission = &mut state
            .default_secondary_admissions
            .as_mut()
            .expect("admissions")
            .secondaries[0];
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        let grant = Arc::new(OnDemandGrant {
            revoked: attempt.revoked.clone(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("grant");
        admission.on_demand_turn_id = Some("turn".to_string());
        admission.on_demand_grant = Some(grant);
        drop(guard);
        environments.retry_rolled_back_grant(&mut state, &rejection, "turn");
        let admission = &mut state
            .default_secondary_admissions
            .as_mut()
            .expect("admissions")
            .secondaries[0];
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        assert!(
            !attempt.revoked.is_cancelled(),
            "same-turn retry restores only the rolled-back grant"
        );

        let grant = Arc::new(OnDemandGrant {
            revoked: attempt.revoked.clone(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("grant");
        admission.on_demand_grant = Some(grant);
        drop(guard);
        admission
            .initial_recovery
            .as_ref()
            .expect("attempt")
            .revoke();
        environments.retry_rolled_back_grant(&mut state, &rejection, "turn");
        let attempt = state
            .default_secondary_admissions
            .as_ref()
            .expect("admissions")
            .secondaries[0]
            .initial_recovery
            .as_ref()
            .expect("attempt");
        assert!(
            attempt.revoked.is_cancelled(),
            "owner revocation must not be restored"
        );
    }

    #[tokio::test]
    async fn pending_initial_verification_remains_eligible_until_registration_changes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment(
                "pending-worker".to_string(),
                format!("ws://{}", listener.local_addr().expect("address")),
                None,
            )
            .expect("registration");
        let registration = manager
            .get_environment("pending-worker")
            .expect("registered");
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: "pending-worker".to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let environments =
            resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
                .await;
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
            CancellationToken::new(),
            Some(BackgroundSecondaryVerification {
                limit: Arc::new(Semaphore::new(1)),
                manager: Arc::downgrade(&manager),
                pending: Mutex::new(None),
            }),
            None,
        ));
        let admissions = environments
            .begin_default_secondary_admissions(
                &[local, rejection],
                &[DefaultSecondaryEnvironment::InitiallyUnavailable(original)],
            )
            .expect("admission");
        let home = tempfile::tempdir().expect("codex home");
        let config = crate::config::ConfigBuilder::default()
            .codex_home(home.path().to_path_buf())
            .build()
            .await
            .expect("config");
        let denied = environments.snapshot_now();
        environments
            .verify_default_secondaries(&config, admissions, denied)
            .await;
        let admissions = {
            let state = environments.state.lock().expect("state");
            let admissions = state
                .default_secondary_admissions
                .as_ref()
                .expect("admissions");
            let admission = &admissions.secondaries[0];
            assert!(admission.verified.is_none());
            let attempt = admission.initial_recovery.as_ref().expect("attempt");
            assert!(!attempt.authority.is_cancelled());
            assert!(!attempt.revoked.is_cancelled());
            admissions.clone()
        };

        manager
            .upsert_environment(
                "pending-worker".to_string(),
                "ws://127.0.0.1:1".to_string(),
                None,
            )
            .expect("replace registration");
        let denied = environments.snapshot_now();
        environments
            .verify_default_secondaries(&config, admissions, denied)
            .await;
        let state = environments.state.lock().expect("state");
        let admission = &state
            .default_secondary_admissions
            .as_ref()
            .expect("admissions")
            .secondaries[0];
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        assert!(attempt.authority.is_cancelled());
        assert!(attempt.revoked.is_cancelled());
    }

    #[tokio::test]
    async fn failed_environment_cannot_be_inherited_by_spawn_agent() {
        let mut snapshot = super::TurnEnvironmentSnapshot {
            environments: vec![super::TurnEnvironmentState::Failed {
                required_skills: Vec::new(),
                selection: TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                    cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::FromThread,
                },
                error: "environment is unavailable".to_string(),
            }],
            ..Default::default()
        };
        let error = snapshot
            .to_spawn_selections()
            .expect_err("failed environment must not be omitted");
        assert!(
            error
                .to_string()
                .contains("cannot inherit a failed environment")
        );
        let super::TurnEnvironmentState::Failed { selection, .. } = &mut snapshot.environments[0]
        else {
            panic!("expected unavailable environment");
        };
        selection.config = EnvironmentConfigState::StartupUnavailable;
        let selection = selection.clone();
        assert_eq!(
            snapshot.to_spawn_selections().expect("startup rejection"),
            vec![selection.clone()],
        );
        assert_eq!(
            snapshot.inheritable_requests(),
            vec![selection.clone().into_request()]
        );
        let manager = Arc::new(environment_manager_without_environments());
        assert!(manager.get_environment(&selection.environment_id).is_none());
        let environments =
            resolve_turn_environments(manager, std::slice::from_ref(&selection)).await;
        environments.update_configured_selections(std::slice::from_ref(&selection));
        assert_eq!(environments.selections(), vec![selection.clone()]);
        assert_eq!(
            environments.configured_snapshot_now().all_selections(),
            vec![selection.clone()],
        );
        let snapshot = environments.snapshot().await;
        assert_eq!(snapshot.all_selections(), vec![selection]);
        assert!(snapshot.primary().is_none());
    }

    use std::time::Duration;

    use crate::LoadedAgentsMd;
    use crate::config::PermissionProfileSnapshot;
    use codex_exec_server::Environment;
    use codex_exec_server::ExecServerRuntimeOptions;
    use codex_exec_server::LOCAL_ENVIRONMENT_ID;
    use codex_exec_server::REMOTE_ENVIRONMENT_ID;
    use codex_exec_server_test_support::environment_manager_without_environments;
    use codex_http_client::HttpClientFactory;
    use codex_http_client::OutboundProxyPolicy;
    use codex_protocol::config_types::WindowsSandboxLevel;
    use codex_protocol::error::CodexErrorDetails;
    use codex_protocol::models::ActivePermissionProfile;
    use codex_protocol::models::PermissionProfile;
    use codex_protocol::permissions::FileSystemSandboxPolicyContext;
    use codex_protocol::protocol::EnvironmentConnectionEvent;
    use codex_protocol::protocol::EventMsg;
    use codex_protocol::protocol::TurnEnvironmentRequest;
    use codex_protocol::protocol::TurnEnvironmentSelection;
    use codex_protocol::sandbox::SandboxType;
    use codex_utils_absolute_path::AbsolutePathBuf;
    use codex_utils_path_uri::PathUri;
    use futures::SinkExt;
    use futures::StreamExt;
    use pretty_assertions::assert_eq;
    use serde_json::Value;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;
    use tokio::time::timeout;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;
    use tracing::Level;
    use tracing_subscriber::fmt::format::FmtSpan;
    use tracing_test::internal::MockWriter;

    use super::*;

    pub(super) fn test_environment_config() -> EnvironmentConfig {
        EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: true,
            workspace_roots: Vec::new(),
            windows_sandbox_level: WindowsSandboxLevel::Disabled,
            windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
            use_legacy_landlock: false,
            permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::read_only()),
            shell_environment_policy: Default::default(),
            exec_policy: None,
            mcp_policy: None,
            network_policy: None,
            selected_capability_roots: Vec::new(),
        }
    }

    async fn resolve_turn_environments(
        environment_manager: Arc<EnvironmentManager>,
        selections: &[TurnEnvironmentSelection],
    ) -> Arc<ThreadEnvironments> {
        let turn_environments = Arc::new(ThreadEnvironments::new(
            environment_manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        ));
        turn_environments.update_selections(selections);
        turn_environments.snapshot().await;
        turn_environments
    }

    fn test_runtime_paths() -> ExecServerRuntimeOptions {
        ExecServerRuntimeOptions::new(
            std::env::current_exe().expect("current exe"),
            /*codex_linux_sandbox_exe*/ None,
        )
        .expect("runtime paths")
    }

    pub(super) async fn read_websocket_json(websocket: &mut WebSocketStream<TcpStream>) -> Value {
        loop {
            match timeout(std::time::Duration::from_secs(5), websocket.next())
                .await
                .expect("websocket read should not time out")
                .expect("websocket should stay open")
                .expect("websocket frame should read")
            {
                Message::Text(text) => {
                    return serde_json::from_str(text.as_ref()).expect("valid JSON-RPC message");
                }
                Message::Binary(bytes) => {
                    return serde_json::from_slice(bytes.as_ref()).expect("valid JSON-RPC message");
                }
                Message::Ping(_) | Message::Pong(_) => {}
                other => panic!("expected JSON-RPC message, got {other:?}"),
            }
        }
    }

    async fn serve_environment_info(listener: TcpListener) -> WebSocketStream<TcpStream> {
        let (stream, _) = listener.accept().await.expect("connection");
        let mut websocket = accept_async(stream).await.expect("websocket handshake");

        let initialize = read_websocket_json(&mut websocket).await;
        assert_eq!(initialize["method"], "initialize");
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "id": initialize["id"],
                    "result": { "sessionId": "test-session" }
                })
                .to_string()
                .into(),
            ))
            .await
            .expect("initialize response");
        let initialized = read_websocket_json(&mut websocket).await;
        assert_eq!(initialized["method"], "initialized");

        let info = read_websocket_json(&mut websocket).await;
        assert_eq!(info["method"], "environment/info");
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "id": info["id"],
                    "result": {
                        "shell": { "name": "zsh", "path": "/bin/zsh" },
                        "userHomeDir": "file:///home/remote",
                        "platformOs": "windows",
                        "temporaryDirectories": ["file:///tmp/remote"],
                        "capabilities": {"windowsMxc": true},
                    }
                })
                .to_string()
                .into(),
            ))
            .await
            .expect("environment info response");
        websocket
    }

    #[tokio::test]
    async fn mismatched_child_profile_drops_ready_starting_and_failed_owner_authority() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let manager = Arc::new(
            EnvironmentManager::create_for_tests_with_local(
                Some(format!("ws://{}", listener.local_addr().expect("address"))),
                test_runtime_paths(),
            )
            .await,
        );
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let ready_worker = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            ..local.clone()
        };
        let rejected_worker = TurnEnvironmentSelection {
            environment_id: "rejected-worker".to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let failed_owner_worker = TurnEnvironmentSelection {
            environment_id: "failed-owner-worker".to_string(),
            config: EnvironmentConfigState::Ready(test_environment_config()),
            ..local.clone()
        };
        let environments = ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );
        environments.update_selections(&[local, ready_worker.clone()]);
        let starting = environments.snapshot_now();
        assert!(starting.environments.iter().any(|environment| matches!(
            environment,
            TurnEnvironmentState::Starting(starting)
                if starting.selection.environment_id == REMOTE_ENVIRONMENT_ID
        )));
        let server = tokio::spawn(serve_environment_info(listener));
        let ready = timeout(Duration::from_secs(5), environments.snapshot())
            .await
            .expect("executor starts");
        let _socket = server.await.expect("keep the transport connected");
        assert!(
            ready
                .turn_environments()
                .any(|environment| environment.environment().is_remote())
        );

        for mut snapshot in [starting, ready] {
            snapshot.environments.push(TurnEnvironmentState::Failed {
                selection: rejected_worker.clone(),
                required_skills: Vec::new(),
                error: "startup unavailable".to_string(),
            });
            snapshot.environments.push(TurnEnvironmentState::Failed {
                selection: failed_owner_worker.clone(),
                required_skills: Vec::new(),
                error: "owner attachment failed".to_string(),
            });
            assert!(snapshot.all_selections().contains(&failed_owner_worker));
            snapshot.discard_inherited_environment_authority();
            let selections = snapshot.all_selections();
            assert_eq!(selections, vec![rejected_worker.clone()]);
        }
    }

    #[test]
    fn deferred_secondary_merge_keeps_ready_worker_and_is_idempotent() {
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let ready = TurnEnvironmentSelection {
            environment_id: "ready-worker".to_string(),
            ..local.clone()
        };
        let rejected = TurnEnvironmentSelection {
            environment_id: "deferred-worker".to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let later_rejected = TurnEnvironmentSelection {
            environment_id: "later-worker".to_string(),
            ..rejected.clone()
        };
        let make_candidate = |rejection: &TurnEnvironmentSelection| {
            DefaultSecondaryEnvironment::InitiallyUnavailable(Arc::new(
                InitialDefaultSecondary::new(
                    rejection.clone(),
                    InitialSecondaryRegistration::Existing(Weak::new()),
                    CancellationToken::new(),
                    None,
                    None,
                ),
            ))
        };
        let selections = vec![
            local,
            ready.clone(),
            rejected.clone(),
            later_rejected.clone(),
        ];
        let mut existing = vec![DefaultSecondaryEnvironment::Ready(ready.clone())];
        assert!(!merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            Vec::new(),
        ));
        assert!(!merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            vec![make_candidate(&rejected)],
        ));
        assert_eq!(existing.len(), 2);
        assert!(existing[0].matches_saved_selection(&ready));
        assert!(existing[1].matches_saved_selection(&rejected));
        assert!(!merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            vec![make_candidate(&rejected)],
        ));
        assert_eq!(existing.len(), 2);
        assert!(merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            vec![make_candidate(&later_rejected)],
        ));
        assert_eq!(existing.len(), 3);
        assert!(existing[2].matches_saved_selection(&later_rejected));
        assert!(merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            vec![make_candidate(&rejected), make_candidate(&later_rejected)],
        ));
        assert_eq!(existing.len(), 3);
    }

    #[tokio::test]
    async fn deferred_secondary_retries_after_worker_root_mismatch() {
        let child_root = tempfile::tempdir().expect("child root");
        let worker_root = tempfile::tempdir().expect("worker root");
        let child_root = AbsolutePathBuf::from_absolute_path(child_root.path()).expect("absolute");
        let worker_root =
            AbsolutePathBuf::from_absolute_path(worker_root.path()).expect("absolute");
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&child_root),
            workspace_roots: vec![PathUri::from_abs_path(&child_root)],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: "deferred-worker".to_string(),
            cwd: PathUri::from_abs_path(&worker_root),
            workspace_roots: vec![PathUri::from_abs_path(&worker_root)],
            config: EnvironmentConfigState::StartupUnavailable,
            selected_capability_roots: Default::default(),
        };
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::Existing(Weak::new()),
            CancellationToken::new(),
            None,
            None,
        ));
        let live = PermissionProfileSnapshot::active(
            PermissionProfile::workspace_write(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_workspace_roots(&[child_root]),
        );
        let snapshot = |profile: &PermissionProfileSnapshot| {
            let mut config = test_environment_config();
            config.permission_profile = profile.clone();
            let mut selection = rejection.clone();
            selection.config = EnvironmentConfigState::Ready(config);
            TurnEnvironmentSnapshot {
                environments: Vec::new(),
                inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
                    Arc::clone(&original),
                    selection,
                )],
            }
        };
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let mut existing = Vec::new();
        let selections = vec![local, rejection.clone()];
        let mut mismatch = snapshot(&live);
        mismatch.rebind_inherited_secondary_permission_profile(&live, &retained);
        assert!(!merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            mismatch.child_default_secondaries(&manager),
        ));
        assert!(existing.is_empty());

        let matching_live = PermissionProfileSnapshot::active(
            retained.permission_profile().clone(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        let mut matching = snapshot(&matching_live);
        matching.rebind_inherited_secondary_permission_profile(&matching_live, &retained);
        assert!(merge_deferred_default_secondaries(
            &mut existing,
            &selections,
            matching.child_default_secondaries(&manager),
        ));
        assert_eq!(existing.len(), 1);
    }

    #[test]
    fn recovered_workspace_worker_is_bounded_by_both_profiles() {
        use codex_protocol::permissions::FileSystemSandboxPolicyContext;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
            )
        };
        let worker = path("/frodex-workspace");
        let nested = path("/frodex-workspace/nested");
        let other = path("/frodex-other");
        let roots = vec![worker.clone(), nested.clone(), other.clone()];
        let live = PermissionProfileSnapshot::active(
            PermissionProfile::workspace_write(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        for named in [false, true] {
            let concrete = live
                .permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots);
            let retained = if named {
                PermissionProfileSnapshot::active(
                    concrete,
                    codex_protocol::models::ActivePermissionProfile::new(":workspace"),
                )
            } else {
                PermissionProfileSnapshot::legacy(concrete)
            };
            let narrowed = restricted_workspace_worker_profile(
                &live,
                &retained,
                std::slice::from_ref(&worker),
            )
            .expect("matching worker root");
            assert_eq!(
                narrowed.active_permission_profile(),
                retained.active_permission_profile()
            );
            let policy = narrowed.permission_profile().file_system_sandbox_policy();
            let context = FileSystemSandboxPolicyContext {
                cwd: &worker,
                workspace_roots: std::slice::from_ref(&worker),
                user_home_dir: None,
                temporary_directories: None,
            };
            assert!(policy.can_write_path(&path("/frodex-workspace/file"), &context));
            assert!(!policy.can_write_path(&path("/frodex-other/file"), &context));
            for name in [".git", ".agents", ".codex", ".aws"] {
                assert!(!policy.can_write_path(
                    &path(&format!("/frodex-workspace/nested/{name}/config")),
                    &context,
                ));
            }
            assert!(
                restricted_workspace_worker_profile(&live, &retained, &[path("/different")])
                    .is_none(),
                "a worker root absent from the retained grants must remain denied"
            );
            assert!(
                restricted_workspace_worker_profile(
                    &live,
                    &retained,
                    &[path("/frodex-workspace/unrecorded")],
                )
                .is_none(),
                "an unrecorded nested worker root must remain denied"
            );
            let changed = PermissionProfileSnapshot::legacy(PermissionProfile::read_only());
            assert!(
                restricted_workspace_worker_profile(&live, &changed, std::slice::from_ref(&worker))
                    .is_none(),
                "a changed concrete policy must not recover the worker"
            );
            let changed_live = PermissionProfileSnapshot::active(
                PermissionProfile::read_only(),
                codex_protocol::models::ActivePermissionProfile::new(":workspace"),
            );
            assert!(
                restricted_workspace_worker_profile(
                    &changed_live,
                    &retained,
                    std::slice::from_ref(&worker),
                )
                .is_none(),
                "a profile name must not substitute for the live concrete policy"
            );
            let mut denied = retained.permission_profile().file_system_sandbox_policy();
            denied
                .entries
                .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
                    path("/frodex-workspace/secret").into(),
                    FileSystemAccessMode::Deny,
                ));
            let denied =
                PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
                    &denied,
                    codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
                ));
            assert!(
                restricted_workspace_worker_profile(&live, &denied, std::slice::from_ref(&worker))
                    .is_none(),
                "an explicit denial must not be dropped"
            );
            let different_network = PermissionProfileSnapshot::legacy(
                PermissionProfile::workspace_write_with(
                    &[],
                    codex_protocol::permissions::NetworkSandboxPolicy::Enabled,
                    false,
                    false,
                )
                .materialize_project_roots_with_path_uris(&roots),
            );
            assert!(
                restricted_workspace_worker_profile(
                    &live,
                    &different_network,
                    std::slice::from_ref(&worker),
                )
                .is_none(),
                "different network authority must not recover the worker"
            );
        }
    }

    #[test]
    fn legacy_workspace_template_rebind_preserves_worker_restrictions() {
        use codex_protocol::permissions::FileSystemSandboxPolicyContext;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
            )
        };
        let worker = path("/legacy-worker");
        let nested = path("/legacy-worker/nested");
        let other = path("/legacy-other");
        let context = FileSystemSandboxPolicyContext {
            cwd: &worker,
            workspace_roots: std::slice::from_ref(&worker),
            user_home_dir: None,
            temporary_directories: None,
        };
        for exclude_tmpdir in [false, true] {
            for exclude_slash_tmp in [false, true] {
                let live =
                    PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
                        &[],
                        codex_protocol::permissions::NetworkSandboxPolicy::Restricted,
                        exclude_tmpdir,
                        exclude_slash_tmp,
                    ));
                for roots in [
                    vec![worker.clone()],
                    vec![worker.clone(), nested.clone(), other.clone()],
                ] {
                    let retained = PermissionProfileSnapshot::legacy(
                        live.permission_profile()
                            .clone()
                            .materialize_project_roots_with_path_uris(&roots),
                    );
                    let mut config = test_environment_config();
                    config.permission_profile = live.clone();
                    let selection = TurnEnvironmentSelection {
                        environment_id: "legacy-worker".to_string(),
                        cwd: worker.clone(),
                        workspace_roots: vec![worker.clone()],
                        config: EnvironmentConfigState::Ready(config),
                        selected_capability_roots: Default::default(),
                    };
                    let original = Arc::new(InitialDefaultSecondary::new(
                        selection.clone(),
                        InitialSecondaryRegistration::Existing(Weak::new()),
                        CancellationToken::new(),
                        None,
                        None,
                    ));
                    let mut snapshot = TurnEnvironmentSnapshot {
                        environments: Vec::new(),
                        inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
                            original, selection,
                        )],
                    };
                    snapshot.rebind_inherited_secondary_permission_profile(&live, &retained);
                    let [inherited] = snapshot.inherited_default_secondaries.as_slice() else {
                        panic!("matching legacy template must remain eligible");
                    };
                    let EnvironmentConfigState::Ready(config) = &inherited.selection.config else {
                        panic!("retained selection must stay ready");
                    };
                    assert_eq!(config.permission_profile, retained);
                    if roots.len() == 1 {
                        assert!(inherited.worker_permission_profile.is_none());
                    } else {
                        let profile = inherited
                            .worker_permission_profile
                            .as_ref()
                            .expect("narrowed worker profile");
                        assert!(profile.active_permission_profile().is_none());
                        assert!(profile.profile_workspace_roots().is_empty());
                        let policy = profile.permission_profile().file_system_sandbox_policy();
                        assert!(policy.can_write_path(&path("/legacy-worker/file"), &context));
                        assert!(!policy.can_write_path(&path("/legacy-other/file"), &context));
                        for name in [".git", ".agents", ".codex", ".aws"] {
                            assert!(!policy.can_write_path(
                                &path(&format!("/legacy-worker/nested/{name}/config")),
                                &context,
                            ));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn legacy_workspace_template_rebind_rejects_unverified_authority() {
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
            )
        };
        let worker = path("/legacy-worker");
        let roots = vec![worker.clone(), path("/legacy-other")];
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write());
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        let explicit = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
            &[AbsolutePathBuf::from_absolute_path("/approved-extra").expect("absolute")],
            NetworkSandboxPolicy::Restricted,
            false,
            false,
        ));
        let explicit_retained = PermissionProfileSnapshot::legacy(
            explicit
                .permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        assert!(
            restricted_workspace_worker_profile(
                &explicit,
                &explicit_retained,
                std::slice::from_ref(&worker)
            )
            .is_some()
        );
        assert!(
            restricted_workspace_worker_profile(
                &explicit,
                &retained,
                std::slice::from_ref(&worker)
            )
            .is_none(),
            "a fixed write absent from retained permissions must remain denied"
        );
        assert!(
            restricted_workspace_worker_profile(&live, &retained, &[path("/disjoint-worker")])
                .is_none()
        );
        let different_network = PermissionProfileSnapshot::legacy(
            PermissionProfile::workspace_write_with(
                &[],
                NetworkSandboxPolicy::Enabled,
                false,
                false,
            )
            .materialize_project_roots_with_path_uris(&roots),
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &different_network,
                std::slice::from_ref(&worker)
            )
            .is_none()
        );
        let mut denied = retained.permission_profile().file_system_sandbox_policy();
        denied
            .entries
            .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
                path("/legacy-worker/secret").into(),
                FileSystemAccessMode::Deny,
            ));
        let denied = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&denied, NetworkSandboxPolicy::Restricted),
        );
        assert!(
            restricted_workspace_worker_profile(&live, &denied, std::slice::from_ref(&worker))
                .is_none()
        );
        let named = PermissionProfileSnapshot::active(
            retained.permission_profile().clone(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        assert!(
            restricted_workspace_worker_profile(&live, &named, std::slice::from_ref(&worker))
                .is_none()
        );
        let mut unsupported = live.permission_profile().file_system_sandbox_policy();
        unsupported
            .entries
            .push(codex_protocol::permissions::FileSystemSandboxEntry::new(
                codex_protocol::permissions::FileSystemPath::Special {
                    value: codex_protocol::permissions::FileSystemSpecialPath::SlashTmp,
                },
                FileSystemAccessMode::Read,
            ));
        let unsupported =
            PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
                &unsupported,
                NetworkSandboxPolicy::Restricted,
            ));
        let unsupported_retained = PermissionProfileSnapshot::legacy(
            unsupported
                .permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        assert!(
            restricted_workspace_worker_profile(
                &unsupported,
                &unsupported_retained,
                std::slice::from_ref(&worker)
            )
            .is_none()
        );
    }

    // The target remains an eligibility record; this does not grant execution.
    #[test_case::test_case(&[], false, false; "no_fixed_restricted")]
    #[test_case::test_case(&["/tmp"], false, false; "fixed_tmp_restricted")]
    #[test_case::test_case(&["/synthetic-mac-home", "/synthetic-mac-temp/T"], false, false; "fixed_absent_roots_restricted")]
    #[test_case::test_case(&["/tmp", "/synthetic-mac-home", "/synthetic-mac-temp/T"], true, true; "fixed_roots_network_enabled_20_entries")]
    #[tokio::test]
    async fn saved_legacy_child_retains_only_identical_fixed_worker_grants(
        fixed: &[&str],
        network_enabled: bool,
        tmp_metadata: bool,
    ) {
        use codex_protocol::permissions::FileSystemSandboxEntry;
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
            )
        };
        let worker = path("/synthetic-cwd");
        let visualization = path("/synthetic-visualization");
        let network = if network_enabled {
            NetworkSandboxPolicy::Enabled
        } else {
            NetworkSandboxPolicy::Restricted
        };
        let template = PermissionProfile::workspace_write_with(&[], network, false, false);
        let mut policy = template.file_system_sandbox_policy();
        for root in fixed {
            policy.entries.push(FileSystemSandboxEntry::new(
                path(root).into(),
                FileSystemAccessMode::Write,
            ));
        }
        if tmp_metadata {
            for name in [".git", ".agents", ".codex", ".aws"] {
                policy
                    .entries
                    .push(FileSystemSandboxEntry::skip_missing_path(
                        path(&format!("/tmp/{name}")).into(),
                        FileSystemAccessMode::Read,
                    ));
            }
        }
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &policy, network,
        ));
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&[worker.clone(), visualization.clone()]),
        );
        if tmp_metadata {
            assert_eq!(
                retained
                    .permission_profile()
                    .file_system_sandbox_policy()
                    .entries
                    .len(),
                20
            );
        }
        let mut config = test_environment_config();
        config.permission_profile = live.clone();
        let mut rejection = TurnEnvironmentSelection {
            environment_id: "synthetic-target".to_string(),
            cwd: worker.clone(),
            workspace_roots: vec![worker.clone()],
            config: EnvironmentConfigState::StartupUnavailable,
            selected_capability_roots: Default::default(),
        };
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::Existing(Weak::new()),
            CancellationToken::new(),
            None,
            None,
        ));
        rejection.config = EnvironmentConfigState::Ready(config);
        let snapshot = TurnEnvironmentSnapshot {
            environments: Vec::new(),
            inherited_default_secondaries: vec![InheritedDefaultSecondary::capture(
                original, rejection,
            )],
        };
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        assert_eq!(
            snapshot.child_default_secondaries(&manager).len(),
            1,
            "fresh child eligibility"
        );
        let mut saved = snapshot;
        saved.rebind_inherited_secondary_permission_profile(&live, &retained);
        let children = saved.child_default_secondaries(&manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] = children.as_slice() else {
            panic!("matching saved-child worker eligibility was discarded");
        };
        let narrowed = child
            .worker_permission_profile
            .as_ref()
            .expect("narrowed worker policy");
        assert_eq!(
            narrowed.permission_profile().network_sandbox_policy(),
            network
        );
        let narrowed_policy = narrowed.permission_profile().file_system_sandbox_policy();
        let live_worker_policy = live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(std::slice::from_ref(&worker))
            .file_system_sandbox_policy();
        let retained_policy = retained.permission_profile().file_system_sandbox_policy();
        for entry in narrowed_policy
            .entries
            .iter()
            .filter(|entry| entry.access == FileSystemAccessMode::Write)
        {
            assert!(live_worker_policy.entries.contains(entry));
            assert!(retained_policy.entries.contains(entry));
        }
        let context = FileSystemSandboxPolicyContext {
            cwd: &worker,
            workspace_roots: std::slice::from_ref(&worker),
            user_home_dir: None,
            temporary_directories: None,
        };
        assert!(narrowed_policy.can_write_path(&path("/synthetic-cwd/file"), &context));
        assert!(!narrowed_policy.can_write_path(&path("/synthetic-visualization/file"), &context));
        assert!(!narrowed_policy.can_write_path(&path("/synthetic-unrelated/file"), &context));
        for root in fixed {
            assert!(narrowed_policy.can_write_path(&path(&format!("{root}/file")), &context));
        }
        for name in [".git", ".agents", ".codex", ".aws"] {
            assert!(
                !narrowed_policy
                    .can_write_path(&path(&format!("/synthetic-cwd/{name}/file")), &context)
            );
            if tmp_metadata {
                let expected = FileSystemSandboxEntry::skip_missing_path(
                    path(&format!("/tmp/{name}")).into(),
                    FileSystemAccessMode::Read,
                );
                assert!(narrowed_policy.entries.contains(&expected));
            }
        }
    }

    #[test]
    fn legacy_fixed_worker_grants_do_not_expand_retained_authority() {
        use codex_protocol::permissions::FileSystemSandboxEntry;
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
            )
        };
        let worker = path("/synthetic-cwd");
        let roots = [worker.clone(), path("/synthetic-visualization")];
        let network = NetworkSandboxPolicy::Enabled;
        let template = PermissionProfile::workspace_write_with(&[], network, false, false);
        let mut fixed = template.file_system_sandbox_policy();
        let extra = FileSystemSandboxEntry::new(
            path("/synthetic-mac-home").into(),
            FileSystemAccessMode::Write,
        );
        fixed.entries.push(extra);
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &fixed, network,
        ));
        let retained_without_extra = PermissionProfileSnapshot::legacy(
            template
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &retained_without_extra,
                std::slice::from_ref(&worker),
            )
            .is_none()
        );

        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&roots),
        );
        let mut removed_metadata = retained.permission_profile().file_system_sandbox_policy();
        let protected = path("/synthetic-cwd/.git");
        let before = removed_metadata.entries.len();
        removed_metadata
            .entries
            .retain(|entry| entry.path != FileSystemPath::from(protected.clone()));
        assert!(removed_metadata.entries.len() < before);
        let removed_metadata = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&removed_metadata, network),
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &removed_metadata,
                std::slice::from_ref(&worker),
            )
            .is_none()
        );
        let mut changed_metadata = retained.permission_profile().file_system_sandbox_policy();
        let original = changed_metadata
            .entries
            .iter_mut()
            .find(|entry| entry.path == FileSystemPath::from(protected.clone()))
            .expect("worker metadata restriction");
        assert!(original.skips_missing_path());
        *original = FileSystemSandboxEntry::new(protected.into(), FileSystemAccessMode::Read);
        let changed_metadata = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&changed_metadata, network),
        );
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &changed_metadata,
                std::slice::from_ref(&worker),
            )
            .is_none()
        );
        let changed_network =
            PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
                &retained.permission_profile().file_system_sandbox_policy(),
                NetworkSandboxPolicy::Restricted,
            ));
        assert!(
            restricted_workspace_worker_profile(
                &live,
                &changed_network,
                std::slice::from_ref(&worker),
            )
            .is_none()
        );
        assert!(
            restricted_workspace_worker_profile(&live, &retained, &[path("/synthetic-unrelated")],)
                .is_none()
        );
    }

    #[test]
    fn fixed_write_matching_preserves_overlap_and_rejects_changed_entries() {
        use codex_protocol::permissions::FileSystemSandboxEntry;
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("synthetic absolute path"),
            )
        };
        let worker = path("/synthetic-cwd");
        let roots = [worker.clone(), path("/synthetic-visualization")];
        let network = NetworkSandboxPolicy::Enabled;
        let mut policy = PermissionProfile::workspace_write_with(&[], network, false, false)
            .file_system_sandbox_policy();
        let overlap = FileSystemSandboxEntry::new(
            path("/synthetic-cwd/shared").into(),
            FileSystemAccessMode::Write,
        );
        let protected = FileSystemSandboxEntry::skip_missing_path(
            path("/synthetic-cwd/shared/private").into(),
            FileSystemAccessMode::Read,
        );
        policy.entries.push(overlap.clone());
        policy.entries.push(protected.clone());
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &policy, network,
        ));
        let retained_profile = live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots);
        let retained = PermissionProfileSnapshot::legacy(retained_profile.clone());
        let narrowed =
            restricted_workspace_worker_profile(&live, &retained, std::slice::from_ref(&worker))
                .expect("identical fixed write");
        let narrowed_policy = narrowed.permission_profile().file_system_sandbox_policy();
        assert!(narrowed_policy.entries.contains(&overlap));
        assert!(narrowed_policy.entries.contains(&protected));
        let context = FileSystemSandboxPolicyContext {
            cwd: &worker,
            workspace_roots: std::slice::from_ref(&worker),
            user_home_dir: None,
            temporary_directories: None,
        };
        assert!(narrowed_policy.can_write_path(&path("/synthetic-cwd/shared/file"), &context));
        assert!(
            !narrowed_policy.can_write_path(&path("/synthetic-cwd/shared/private/file"), &context)
        );

        for replacement in [
            None,
            Some(FileSystemSandboxEntry::new(
                path("/synthetic-cwd/changed").into(),
                FileSystemAccessMode::Write,
            )),
            Some(FileSystemSandboxEntry::skip_missing_path(
                path("/synthetic-cwd/shared").into(),
                FileSystemAccessMode::Write,
            )),
        ] {
            let mut changed = retained_profile.file_system_sandbox_policy();
            changed.entries.retain(|entry| entry != &overlap);
            if let Some(replacement) = replacement {
                changed.entries.push(replacement);
            }
            let changed = PermissionProfileSnapshot::legacy(
                PermissionProfile::from_runtime_permissions(&changed, network),
            );
            assert!(restricted_workspace_worker_profile(
                &live, &changed, std::slice::from_ref(&worker),
            ).is_none());
        }

        let no_extra = PermissionProfileSnapshot::legacy(PermissionProfile::workspace_write_with(
            &[],
            network,
            false,
            false,
        ));
        let mut retained_only = no_extra
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots)
            .file_system_sandbox_policy();
        let unapproved = FileSystemSandboxEntry::new(
            path("/synthetic-retained-only").into(),
            FileSystemAccessMode::Write,
        );
        retained_only.entries.push(unapproved.clone());
        let retained_only = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&retained_only, network),
        );
        let narrowed = restricted_workspace_worker_profile(
            &no_extra,
            &retained_only,
            std::slice::from_ref(&worker),
        )
        .expect("without adopting the retained-only grant");
        let narrowed = narrowed.permission_profile().file_system_sandbox_policy();
        assert!(!narrowed.entries.contains(&unapproved));
        assert!(!narrowed.can_write_path(&path("/synthetic-retained-only/file"), &context));
    }

    #[cfg(unix)]
    #[test]
    fn fixed_write_matching_does_not_treat_symlink_alias_as_the_same_entry() {
        use codex_protocol::permissions::FileSystemSandboxEntry;
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let temp = tempfile::tempdir().expect("synthetic directory");
        let real = temp.path().join("real");
        let alias = temp.path().join("alias");
        std::fs::create_dir(&real).expect("real directory");
        std::os::unix::fs::symlink(&real, &alias).expect("symlink alias");
        let real = PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path(real).unwrap());
        let alias = PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path(alias).unwrap());
        assert_ne!(real, alias);
        let worker =
            PathUri::from_abs_path(&AbsolutePathBuf::from_absolute_path("/synthetic-cwd").unwrap());
        let roots = [worker.clone()];
        let network = NetworkSandboxPolicy::Restricted;
        let mut policy = PermissionProfile::workspace_write_with(&[], network, false, false)
            .file_system_sandbox_policy();
        let real_write = FileSystemSandboxEntry::new(real.into(), FileSystemAccessMode::Write);
        policy.entries.push(real_write.clone());
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &policy, network,
        ));
        let mut retained = live
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(&roots)
            .file_system_sandbox_policy();
        retained.entries.retain(|entry| entry != &real_write);
        retained.entries.push(FileSystemSandboxEntry::new(
            alias.into(),
            FileSystemAccessMode::Write,
        ));
        let retained = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_runtime_permissions(&retained, network),
        );
        assert!(restricted_workspace_worker_profile(&live, &retained, &roots).is_none());
    }

    #[test]
    fn legacy_workspace_rebind_preserves_extra_literal_read_restrictions() {
        use codex_protocol::permissions::FileSystemSandboxEntry;
        use codex_protocol::permissions::FileSystemSandboxPolicyContext;
        use codex_protocol::permissions::NetworkSandboxPolicy;

        let path = |value: &str| {
            PathUri::from_abs_path(
                &AbsolutePathBuf::from_absolute_path(value).expect("absolute test path"),
            )
        };
        let worker = path("/legacy-worker");
        let nested = path("/legacy-worker/nested");
        let outside = path("/legacy-other");
        let reads = [
            FileSystemSandboxEntry::new(
                path("/legacy-worker/private").into(),
                FileSystemAccessMode::Read,
            ),
            FileSystemSandboxEntry::skip_missing_path(
                path("/legacy-worker/private/inner").into(),
                FileSystemAccessMode::Read,
            ),
            FileSystemSandboxEntry::skip_missing_path(
                path("/legacy-worker/nested/missing").into(),
                FileSystemAccessMode::Read,
            ),
            FileSystemSandboxEntry::skip_missing_path(
                path("/legacy-other/missing").into(),
                FileSystemAccessMode::Read,
            ),
        ];
        let mut policy = PermissionProfile::workspace_write().file_system_sandbox_policy();
        policy.entries.extend(reads.iter().cloned());
        policy.entries.push(reads[0].clone());
        let live = PermissionProfileSnapshot::legacy(PermissionProfile::from_runtime_permissions(
            &policy,
            NetworkSandboxPolicy::Restricted,
        ));
        let context = FileSystemSandboxPolicyContext {
            cwd: &worker,
            workspace_roots: std::slice::from_ref(&worker),
            user_home_dir: None,
            temporary_directories: None,
        };
        for roots in [
            vec![worker.clone()],
            vec![worker.clone(), nested.clone(), outside.clone()],
        ] {
            let retained = PermissionProfileSnapshot::legacy(
                live.permission_profile()
                    .clone()
                    .materialize_project_roots_with_path_uris(&roots),
            );
            let restricted = restricted_workspace_worker_profile(
                &live,
                &retained,
                std::slice::from_ref(&worker),
            )
            .expect("extra read restrictions do not add worker authority");
            assert!(restricted.active_permission_profile().is_none());
            let worker_policy = restricted.permission_profile().file_system_sandbox_policy();
            for entry in &reads {
                assert!(
                    worker_policy.entries.contains(entry),
                    "lost read restriction"
                );
            }
            assert_eq!(
                worker_policy
                    .entries
                    .iter()
                    .filter(|entry| *entry == &reads[0])
                    .count(),
                2,
                "duplicate live read entries must remain present"
            );
            assert!(worker_policy.can_write_path(&path("/legacy-worker/file"), &context));
            assert!(!worker_policy.can_write_path(&path("/legacy-worker/private/file"), &context));
            assert!(
                !worker_policy.can_write_path(&path("/legacy-worker/private/inner/file"), &context)
            );
            assert!(
                !worker_policy
                    .can_write_path(&path("/legacy-worker/nested/missing/file"), &context)
            );
            assert!(!worker_policy.can_write_path(&path("/legacy-other/file"), &context));
        }
        let named_live = PermissionProfileSnapshot::active(
            live.permission_profile().clone(),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        let named_retained = PermissionProfileSnapshot::active(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&[worker.clone(), nested, outside]),
            codex_protocol::models::ActivePermissionProfile::new(":workspace"),
        );
        assert!(
            restricted_workspace_worker_profile(
                &named_live,
                &named_retained,
                std::slice::from_ref(&worker)
            )
            .is_none()
        );
    }

    #[test]
    fn legacy_cwd_metadata_restriction_can_be_rebound_without_expansion() {
        use codex_protocol::protocol::SandboxPolicy;

        let root = tempfile::tempdir().expect("workspace");
        let cwd = root.path().join("task");
        std::fs::create_dir(&cwd).expect("task directory");
        let cwd = AbsolutePathBuf::from_absolute_path(cwd).expect("absolute cwd");
        let parent = PathUri::from_abs_path(
            &AbsolutePathBuf::from_absolute_path(root.path()).expect("absolute parent"),
        );
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let live = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_legacy_sandbox_policy_for_cwd(
                &SandboxPolicy::new_workspace_write_policy(),
                cwd.as_path(),
            ),
        );
        assert_ne!(
            *live.permission_profile(),
            PermissionProfile::workspace_write()
        );
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&[parent.clone(), cwd_uri.clone()]),
        );
        let restricted = restricted_workspace_worker_profile(&live, &retained, &[parent])
            .expect("cwd metadata protection must remain eligible");
        let policy = restricted.permission_profile().file_system_sandbox_policy();
        let entry = codex_protocol::permissions::FileSystemSandboxEntry::skip_missing_path(
            cwd_uri.join(".codex").expect("metadata path").into(),
            FileSystemAccessMode::Read,
        );
        assert!(policy.entries.contains(&entry));
    }

    #[tokio::test]
    async fn verified_default_secondary_cannot_be_reused_after_owner_configuration() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let manager = Arc::new(
            EnvironmentManager::create_for_tests_with_local(
                Some(format!("ws://{}", listener.local_addr().expect("address"))),
                test_runtime_paths(),
            )
            .await,
        );
        let server = tokio::spawn(serve_environment_info(listener));
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let default_secondary = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            ..local.clone()
        };
        let mut selections = [local.clone(), default_secondary.clone()];
        let environments = ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );
        environments.update_configured_selections(&selections);
        environments.update_selections(&selections);
        let started = timeout(Duration::from_secs(5), environments.snapshot())
            .await
            .expect("executor starts");
        let _socket = server.await.expect("keep the verified transport connected");
        let mut verified = started
            .turn_environments()
            .find(|environment| environment.environment().is_remote())
            .expect("ready remote")
            .clone();
        let registration = Arc::clone(verified.environment());
        verified.attachment = verified.attachment.bind_environment(Arc::new(
            registration.connected_view().expect("bound transport"),
        ));
        verified.verified_project_instructions = Some(Arc::new(LoadedAgentsMd::default()));
        let owner_selection = verified.selection.clone();
        let mut admissions = environments
            .begin_default_secondary_admissions(
                &selections,
                &[DefaultSecondaryEnvironment::Ready(default_secondary)],
            )
            .expect("default secondary admission");
        let grant = Arc::new(OnDemandGrant {
            revoked: CancellationToken::new(),
            requires_empty_mcp: false,
            state: Mutex::new(OnDemandGrantState::default()),
        });
        let guard = OnDemandGrant::acquire(&grant).expect("pending grant");
        admissions.secondaries[0].on_demand_grant = Some(grant);
        admissions.secondaries[0].verified = Some(verified);
        environments
            .state
            .lock()
            .expect("environment state")
            .default_secondary_admissions = Some(admissions);
        assert_eq!(
            environments.snapshot_now().to_selections(),
            vec![local.clone()]
        );
        assert_eq!(
            environments.snapshot_for_on_demand(&guard).to_selections(),
            selections
        );
        assert!(guard.commit(&CancellationToken::new()));
        assert_eq!(environments.snapshot_now().to_selections(), selections);
        assert!(
            environments
                .inherited_snapshot_now()
                .turn_environments()
                .any(|environment| environment.environment().is_remote())
        );

        // Keep the normalized Ready config and registration identical while changing its owner.
        selections[1] = owner_selection.clone();
        environments.update_configured_selections(&selections);
        environments.update_selections(&selections);
        {
            let state = environments.state.lock().expect("environment state");
            let secondary = &state.environments[1];
            assert_eq!(secondary.selection, owner_selection);
            assert_eq!(secondary.config_origin, EnvironmentConfigOrigin::Owner);
            assert!(Arc::ptr_eq(
                &secondary.attachment.environment,
                &registration
            ));
        }
        assert_eq!(
            environments.snapshot_now().to_selections(),
            vec![local.clone()]
        );
        let denied = TurnEnvironmentSelection {
            config: EnvironmentConfigState::StartupUnavailable,
            ..owner_selection
        };
        for snapshot in [
            environments.snapshot_now(),
            environments.inherited_snapshot_now(),
        ] {
            assert_eq!(snapshot.all_selections(), [local.clone(), denied.clone()]);
        }

        environments.activate_selections(&selections);
        assert!(
            environments
                .begin_default_secondary_admissions(&selections, &[])
                .is_none()
        );
        assert_eq!(environments.snapshot().await.to_selections(), selections);
    }

    #[tokio::test]
    async fn workspace_root_settings_revoke_captured_worker_profiles() {
        use crate::session::SessionSettingsUpdate;
        use crate::session::tests::install_initial_secondary_for_test;
        use crate::session::tests::make_session_and_context;
        use codex_protocol::protocol::TurnEnvironmentSelections;

        for change_primary in [false, true] {
            for bound_profile in [false, true] {
                let (session, _) = make_session_and_context().await;
                let environments = &session.services.turn_environments;
                let mut local = session.configured_environment_selections().await.remove(0);
                let root = local.cwd.clone();
                let roots = vec![
                    root.clone(),
                    root.join("nested").expect("nested root"),
                    root.join("other").expect("other root"),
                ];
                local.workspace_roots = roots.clone();
                let rejection = TurnEnvironmentSelection {
                    environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                    workspace_roots: vec![root.clone()],
                    config: EnvironmentConfigState::StartupUnavailable,
                    ..local.clone()
                };
                let selections = vec![local.clone(), rejection.clone()];
                let remote = Arc::new(
                    Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
                        .expect("unattached test registration"),
                );
                let policy = CancellationToken::new();
                let mut original = InitialDefaultSecondary::new(
                    rejection.clone(),
                    InitialSecondaryRegistration::Existing(Arc::downgrade(&remote)),
                    policy.child_token(),
                    None,
                    None,
                );
                original.eviction_authority = Some(policy);
                if bound_profile {
                    original.worker_permission_profile = Some(PermissionProfileSnapshot::legacy(
                        PermissionProfile::read_only(),
                    ));
                }
                let original = Arc::new(original);
                let defaults = vec![DefaultSecondaryEnvironment::InitiallyUnavailable(
                    Arc::clone(&original),
                )];
                let absolute_roots = roots
                    .iter()
                    .map(|root| root.to_abs_path().expect("native root"))
                    .collect::<Vec<_>>();
                install_initial_secondary_for_test(
                    &session,
                    selections.clone(),
                    defaults.clone(),
                    absolute_roots.clone(),
                )
                .await;
                environments.snapshot().await;
                environments
                    .begin_default_secondary_admissions(&selections, &defaults)
                    .expect("initial admission");
                let captured = environments.snapshot_now();
                let captured_eviction = environments.snapshot_for_eviction(&defaults);
                let children =
                    captured.child_default_secondaries(&environments.environment_manager);
                let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
                    children.as_slice()
                else {
                    panic!("initial child must retain the worker");
                };
                assert_eq!(child.worker_permission_profile.is_some(), bound_profile);

                session
                    .update_settings(SessionSettingsUpdate {
                        runtime_workspace_roots: Some(absolute_roots.clone()),
                        ..Default::default()
                    })
                    .await
                    .expect("unchanged roots");
                assert!(!child.revoked.is_cancelled());
                assert!(!original.revoked.is_cancelled());
                assert_eq!(
                    captured
                        .child_default_secondaries(&environments.environment_manager)
                        .len(),
                    1,
                    "unchanged three roots retain later child eligibility"
                );

                let update = if change_primary {
                    let mut changed = local.clone();
                    changed.workspace_roots.pop();
                    SessionSettingsUpdate {
                        environments: Some(TurnEnvironmentSelections::new(
                            root.to_abs_path().expect("native cwd"),
                            vec![changed, rejection.clone()],
                        )),
                        retain_default_secondaries: true,
                        ..Default::default()
                    }
                } else {
                    SessionSettingsUpdate {
                        runtime_workspace_roots: Some(absolute_roots[..2].to_vec()),
                        ..Default::default()
                    }
                };
                session
                    .update_settings(update)
                    .await
                    .expect("changed roots");
                assert!(
                    child.revoked.is_cancelled(),
                    "the existing child must lose authority"
                );
                assert!(
                    captured
                        .child_default_secondaries(&environments.environment_manager)
                        .is_empty(),
                    "a snapshot captured before the root change cannot create a later child"
                );
                assert_eq!(original.revoked.is_cancelled(), bound_profile);
                if bound_profile {
                    assert!(
                        captured_eviction
                            .child_default_secondaries(&environments.environment_manager)
                            .is_empty(),
                        "an evicted owner cannot restore its old worker profile"
                    );
                    assert!(
                        environments
                            .begin_default_secondary_admissions(&selections, &defaults)
                            .is_none(),
                        "a later turn cannot verify the old worker profile"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn initially_unavailable_default_keeps_its_child_denial_and_revokes_active_reselection() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let remote = Arc::new(
            Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
                .expect("unattached test registration"),
        );
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let environments =
            resolve_turn_environments(manager, &[local.clone(), rejection.clone()]).await;
        environments.update_configured_selections(&[local.clone(), rejection.clone()]);
        let root = local.cwd.clone();
        let live = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_legacy_sandbox_policy_for_cwd(
                &codex_protocol::protocol::SandboxPolicy::new_workspace_write_policy(),
                root.to_abs_path().expect("native cwd").as_path(),
            ),
        );
        let retained_profile = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&[
                    root.clone(),
                    root.join("nested").expect("nested root"),
                ]),
        );
        let worker_profile = restricted_workspace_worker_profile(
            &live,
            &retained_profile,
            std::slice::from_ref(&root),
        )
        .expect("derived worker profile");
        let mut original = InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::Existing(Arc::downgrade(&remote)),
            CancellationToken::new(),
            None,
            None,
        );
        original.worker_permission_profile = Some(worker_profile.clone());
        let original = Arc::new(original);
        let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
            Arc::clone(&original),
        )];
        let admissions = environments
            .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
            .expect("exact startup rejection");
        let admission = &admissions.secondaries[0];
        let attempt = admission
            .initial_recovery
            .as_ref()
            .expect("initial attempt");
        let inherited_snapshot = environments.snapshot_now();
        let inherited_defaults =
            inherited_snapshot.child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
            inherited_defaults.as_slice()
        else {
            panic!("child must inherit verification eligibility");
        };
        assert!(!Arc::ptr_eq(child, &original));
        assert_eq!(
            child.worker_permission_profile.as_ref(),
            Some(&worker_profile)
        );
        assert_eq!(
            child.inherited_config.as_ref(),
            match &admission.selection.config {
                EnvironmentConfigState::Ready(config) => Some(config),
                _ => None,
            }
        );
        child.revoke();
        assert!(
            !original.revoked.is_cancelled(),
            "a child cannot revoke its parent"
        );
        let inherited_defaults =
            inherited_snapshot.child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] =
            inherited_defaults.as_slice()
        else {
            panic!("new child must inherit verification eligibility");
        };
        let child_environments = resolve_turn_environments(
            Arc::clone(&environments.environment_manager),
            &[local.clone(), rejection.clone()],
        )
        .await;
        child_environments.update_configured_selections(&[local.clone(), rejection.clone()]);
        let child_defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
            Arc::clone(child),
        )];
        child_environments
            .begin_default_secondary_admissions(
                &[local.clone(), rejection.clone()],
                &child_defaults,
            )
            .expect("child admission");
        let grandchild_defaults = child_environments
            .snapshot_now()
            .child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(grandchild)] =
            grandchild_defaults.as_slice()
        else {
            panic!("grandchild must inherit eligibility");
        };
        assert_eq!(
            grandchild.worker_permission_profile.as_ref(),
            Some(&worker_profile)
        );
        child_environments.update_selections(&[local.clone()]);
        let evicted = child_environments.snapshot_for_eviction(&child_defaults);
        assert_eq!(evicted.all_selections(), [local.clone(), rejection.clone()]);
        assert!(
            evicted
                .turn_environments()
                .all(|environment| !environment.environment().is_remote())
        );
        child.shutdown();
        assert!(
            child.revoked.is_cancelled(),
            "shutdown must stop the old verifier"
        );
        assert!(
            !grandchild.revoked.is_cancelled(),
            "eviction must not revoke descendants"
        );
        let retained = evicted.child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(retained)] = retained.as_slice()
        else {
            panic!("eviction must retain eligibility after the turn grant ends");
        };
        assert_eq!(
            retained.worker_permission_profile.as_ref(),
            Some(&worker_profile)
        );
        assert!(
            !retained.revoked.is_cancelled(),
            "the resumed verifier must have fresh authority"
        );
        retained.revoke_inherited_authority();
        assert!(
            grandchild.revoked.is_cancelled(),
            "a resumed owner's settings change must revoke existing descendants"
        );
        let changed_defaults =
            inherited_snapshot.child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(changed)] =
            changed_defaults.as_slice()
        else {
            panic!("second child must inherit eligibility");
        };
        let pending = child_environments.snapshot_for_eviction(&changed_defaults);
        changed.revoke();
        assert!(
            pending
                .child_default_secondaries(&environments.environment_manager)
                .is_empty(),
            "an owner decision after capture must revoke pending eviction authority"
        );
        let abandoned_defaults =
            inherited_snapshot.child_default_secondaries(&environments.environment_manager);
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(abandoned)] =
            abandoned_defaults.as_slice()
        else {
            panic!("third child must inherit eligibility");
        };
        let abandoned_snapshot = child_environments.snapshot_for_eviction(&abandoned_defaults);
        abandoned.shutdown();
        drop(abandoned_snapshot);
        assert!(
            abandoned
                .eviction_authority
                .as_ref()
                .unwrap()
                .is_cancelled(),
            "a stopped session's abandoned eviction must revoke its policy authority"
        );
        original.revoke_inherited_authority();
        assert!(
            child.revoked.is_cancelled(),
            "a parent settings change revokes children"
        );
        assert!(
            retained.revoked.is_cancelled(),
            "evicted eligibility must follow owner revocation"
        );
        assert!(
            inherited_snapshot
                .child_default_secondaries(&environments.environment_manager)
                .is_empty(),
            "a stale snapshot cannot derive new child authority after revocation"
        );
        assert!(!original.revoked.is_cancelled());
        let mut verified = TurnEnvironment::new(
            admission.selection.clone(),
            EnvironmentConfigOrigin::Thread,
            remote,
            /*shell*/ None,
        );
        verified.initial_recovery = Some(Arc::new(InitialTurnEnvironmentRecovery {
            rejection: rejection.clone(),
            revoked: attempt.revoked.clone(),
            requires_empty_mcp: false,
            reuse_unrelated_mcp_pending: AtomicBool::new(false),
        }));
        let inherited = TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Ready(verified)],
            ..Default::default()
        };
        assert_eq!(
            inherited.inheritable_requests(),
            [rejection.clone().into_request()]
        );
        let mut request = rejection.clone().into_request();
        request.config = EnvironmentConfigState::FromThread;
        let mut requests = vec![request];
        let mut direct = inherited.clone();
        direct.remove_initial_recovery_for_child(&mut requests);
        assert_eq!(direct.all_selections(), [rejection.clone()]);
        assert_eq!(requests, [rejection.clone().into_request()]);
        requests[0].config = admission.selection.config.clone();
        let mut direct = inherited;
        direct.remove_initial_recovery_for_child(&mut requests);
        assert_eq!(requests[0].config, admission.selection.config);

        environments.update_selections(std::slice::from_ref(&local));
        assert!(attempt.revoked.is_cancelled());
        environments.update_selections(&[local.clone(), rejection.clone()]);
        let state = environments.state.lock().expect("state");
        assert!(!admission.matches_initial_rejection(&state));
        drop(state);
        assert_eq!(
            environments.snapshot_now().all_selections(),
            [local, rejection]
        );
    }

    #[tokio::test]
    async fn captured_first_registration_stays_bound_and_cancellation_revokes_attempt() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let capture = manager.capture_first_environment_registration(REMOTE_ENVIRONMENT_ID);
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:1".to_string(),
                None,
            )
            .expect("first registration");
        let first = manager
            .get_environment(REMOTE_ENVIRONMENT_ID)
            .expect("first");
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:2".to_string(),
                None,
            )
            .expect("replacement registration");
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let environments =
            resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
                .await;
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::First(Arc::new(capture)),
            CancellationToken::new(),
            None,
            None,
        ));
        let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(original)];
        let admissions = environments
            .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
            .expect("captured first registration");
        let admission = &admissions.secondaries[0];
        assert!(Arc::ptr_eq(&admission.registration, &first));
        assert!(!environments.is_current_registration(admission));
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        environments.update_selections(std::slice::from_ref(&local));
        assert!(attempt.revoked.is_cancelled());
        assert_eq!(environments.selections(), [local.clone()]);
        let snapshot = environments.snapshot_now();
        assert_eq!(snapshot.to_selections(), [local.clone()]);
        assert_eq!(snapshot.inherited_default_secondary_count(), 0);
        // MCP lookup must still see the denial for the rest of this step.
        assert_eq!(snapshot.all_selections(), [local.clone(), rejection]);
        assert!(
            environments
                .begin_default_secondary_admissions(std::slice::from_ref(&local), &defaults)
                .is_none()
        );
        assert_eq!(environments.snapshot_now().all_selections(), [local]);
    }

    #[tokio::test]
    async fn cold_resume_captures_registration_during_and_after_startup() {
        use crate::thread_manager::SecondaryCapturePause;

        for register_during_startup in [true, false] {
            let manager = Arc::new(EnvironmentManager::default_for_tests());
            let config = crate::config::test_config().await;
            let root = PathUri::from_abs_path(&config.cwd);
            let selection = |id: &str| TurnEnvironmentSelection {
                environment_id: id.to_string(),
                cwd: root.clone(),
                workspace_roots: vec![root.clone()],
                config: EnvironmentConfigState::FromThread,
                selected_capability_roots: Default::default(),
            };
            let mut selections = vec![
                selection(LOCAL_ENVIRONMENT_ID),
                selection(REMOTE_ENVIRONMENT_ID),
            ];
            let pause = Arc::new(SecondaryCapturePause::default());
            let startup = StartupEnvironmentDiscovery {
                implicit_selection: false,
                cold_resume: true,
                defer_registry_secondaries: true,
                capture_missing_secondaries: true,
                require_late_worker_admission: true,
                optional_on_resume: Arc::default(),
                default_registrations: HashMap::new(),
                secondary_capture_pause: Some(Arc::clone(&pause)),
            };
            let admission = {
                let admission = ThreadEnvironments::admit_startup_remotes(
                    Arc::clone(&manager),
                    crate::shell::default_user_shell(),
                    ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
                    &config,
                    &mut selections,
                    &startup,
                );
                tokio::pin!(admission);
                tokio::select! {
                    result = &mut admission => panic!("startup completed before capture barrier: {}", result.is_ok()),
                    result = tokio::time::timeout(Duration::from_secs(5), pause.reached.notified()) => {
                        result.expect("startup did not capture the saved worker");
                    }
                }
                if register_during_startup {
                    manager
                        .upsert_environment(
                            REMOTE_ENVIRONMENT_ID.to_string(),
                            "ws://127.0.0.1:1".to_string(),
                            None,
                        )
                        .unwrap();
                }
                pause.release.notify_one();
                admission.await.unwrap().expect("deferred worker")
            };
            if !register_during_startup {
                manager
                    .upsert_environment(
                        REMOTE_ENVIRONMENT_ID.to_string(),
                        "ws://127.0.0.1:1".to_string(),
                        None,
                    )
                    .unwrap();
            }
            let first = manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap();
            let [DefaultSecondaryEnvironment::InitiallyUnavailable(original)] =
                admission.initially_unavailable.as_slice()
            else {
                panic!("the saved worker did not retain first-registration eligibility");
            };
            assert!(Arc::ptr_eq(&original.registration.get().unwrap(), &first));
            assert!(!original.permits_execution());
            let environments = resolve_turn_environments(Arc::clone(&manager), &selections).await;
            environments.update_configured_selections(&selections);
            let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(
                Arc::clone(original),
            )];
            let admissions = environments
                .begin_default_secondary_admissions(&selections, &defaults)
                .expect("saved worker eligibility");
            let denied = environments
                .verify_default_secondaries(&config, admissions, environments.snapshot_now())
                .await;
            assert!(
                denied
                    .turn_environments()
                    .all(|environment| !environment.environment().is_remote())
            );
            assert!(
                environments
                    .verify_requested_default_secondary(
                        &Arc::new(config.clone()),
                        &selections[1],
                        "test-turn",
                        &CancellationToken::new(),
                    )
                    .await
                    .is_none()
            );
            let inherited = environments.inherited_snapshot_now();
            assert_eq!(inherited.inherited_default_secondary_count(), 1);
            let children = inherited.child_default_secondaries(&manager);
            let [DefaultSecondaryEnvironment::InitiallyUnavailable(child)] = children.as_slice()
            else {
                panic!("child did not retain the saved worker eligibility");
            };
            assert!(!child.permits_execution());
            assert!(Arc::ptr_eq(&child.registration.get().unwrap(), &first));
            manager
                .upsert_environment(
                    REMOTE_ENVIRONMENT_ID.to_string(),
                    "ws://127.0.0.1:2".to_string(),
                    None,
                )
                .unwrap();
            assert!(!Arc::ptr_eq(
                &original.registration.get().unwrap(),
                &manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap()
            ));
            assert_eq!(
                selections[1].config,
                EnvironmentConfigState::StartupUnavailable
            );
        }
    }

    #[test_case::test_case(false, false, false; "legacy_absent_target_no_owner")]
    #[test_case::test_case(false, true, false; "legacy_present_target_no_owner")]
    #[test_case::test_case(false, false, true; "legacy_absent_target_with_owner")]
    #[test_case::test_case(false, true, true; "legacy_present_target_with_owner")]
    #[test_case::test_case(true, false, true; "implicit_absent_target_with_owner")]
    #[test_case::test_case(true, true, true; "implicit_present_target_with_owner")]
    #[tokio::test]
    async fn mixed_cold_resume_tracks_target_registration_at_capture(
        implicit: bool,
        registered_before_capture: bool,
        unavailable_owner: bool,
    ) {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        if registered_before_capture {
            manager
                .upsert_environment("synthetic-target".into(), "ws://127.0.0.1:1".into(), None)
                .expect("present registration");
        }
        let config = crate::config::test_config().await;
        let root = PathUri::from_abs_path(&config.cwd);
        let visualization = root.join("synthetic-visualization").expect("root");
        let selection = |id: String, state, roots| TurnEnvironmentSelection {
            environment_id: id,
            cwd: root.clone(),
            workspace_roots: roots,
            config: state,
            selected_capability_roots: Default::default(),
        };
        let mut selections = vec![selection(
            LOCAL_ENVIRONMENT_ID.to_string(),
            EnvironmentConfigState::FromThread,
            vec![root.clone(), visualization],
        )];
        selections.push(selection(
            "synthetic-target".into(),
            EnvironmentConfigState::FromThread,
            vec![root.clone()],
        ));
        selections.push(selection(
            "synthetic-owner".into(),
            if unavailable_owner {
                EnvironmentConfigState::StartupUnavailable
            } else {
                EnvironmentConfigState::FromThread
            },
            vec![root.clone()],
        ));
        for index in 0..36 {
            selections.push(selection(
                format!("synthetic-unrelated-{index:02}"),
                EnvironmentConfigState::FromThread,
                vec![root.clone()],
            ));
        }
        let expected = selections.clone();
        let startup = StartupEnvironmentDiscovery {
            implicit_selection: implicit,
            cold_resume: true,
            defer_registry_secondaries: true,
            capture_missing_secondaries: true,
            require_late_worker_admission: true,
            optional_on_resume: Arc::default(),
            default_registrations: HashMap::new(),
            secondary_capture_pause: None,
        };
        let admission = ThreadEnvironments::admit_startup_remotes(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            &config,
            &mut selections,
            &startup,
        )
        .await
        .expect("startup")
        .expect("deferred secondaries");
        if !registered_before_capture {
            manager
                .upsert_environment("synthetic-target".into(), "ws://127.0.0.1:1".into(), None)
                .expect("first later registration");
        }
        let target = admission
            .initially_unavailable
            .iter()
            .find_map(|entry| match entry {
                DefaultSecondaryEnvironment::InitiallyUnavailable(original)
                    if original.rejection.environment_id == "synthetic-target" =>
                {
                    Some(original)
                }
                _ => None,
            })
            .expect("target eligibility");
        assert_eq!(target.permits_execution(), registered_before_capture);
        assert_eq!(
            target.selected_worker_admission.is_some(),
            !registered_before_capture
        );
        assert!(Arc::ptr_eq(
            &target.registration.get().expect("captured registration"),
            &manager
                .get_environment("synthetic-target")
                .expect("current registration"),
        ));
        assert!(
            admission
                .environments
                .turn_environments()
                .all(|environment| !environment.environment().is_remote())
        );
        assert_eq!(selections.len(), 39);
        for (actual, original) in selections.iter().zip(&expected) {
            assert_eq!(actual.environment_id, original.environment_id);
            assert_eq!(actual.cwd, original.cwd);
            assert_eq!(actual.workspace_roots, original.workspace_roots);
            if actual.environment_id == "synthetic-owner" && unavailable_owner {
                assert_eq!(actual.config, EnvironmentConfigState::StartupUnavailable);
                assert!(
                    admission
                        .initially_unavailable
                        .iter()
                        .all(|entry| match entry {
                            DefaultSecondaryEnvironment::InitiallyUnavailable(original) =>
                                original.rejection.environment_id != "synthetic-owner",
                            DefaultSecondaryEnvironment::Ready(_) => true,
                        })
                );
            } else if actual.environment_id != LOCAL_ENVIRONMENT_ID {
                assert_eq!(actual.config, EnvironmentConfigState::StartupUnavailable);
            }
        }
    }

    #[tokio::test]
    async fn responsive_target_with_unreadable_agents_cannot_receive_a_grant() {
        // This executor responds to metadata reads with an invalid empty object.
        let (url, process_starts, server) = codex_exec_server_test_support::counting_executor()
            .await
            .expect("synthetic executor");
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment("synthetic-target".into(), url, None)
            .expect("registration");
        let registration = manager
            .get_environment("synthetic-target")
            .expect("registered target");
        timeout(Duration::from_secs(5), registration.wait_until_ready())
            .await
            .expect("connection timeout")
            .expect("connection");
        let config = Arc::new(crate::config::test_config().await);
        let root = PathUri::from_abs_path(&config.cwd);
        let selection = |id: &str| TurnEnvironmentSelection {
            environment_id: id.to_string(),
            cwd: root.clone(),
            workspace_roots: vec![root.clone()],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let mut selections = vec![
            selection(LOCAL_ENVIRONMENT_ID),
            selection("synthetic-target"),
        ];
        let startup = StartupEnvironmentDiscovery {
            implicit_selection: false,
            cold_resume: true,
            defer_registry_secondaries: true,
            capture_missing_secondaries: true,
            require_late_worker_admission: true,
            optional_on_resume: Arc::default(),
            default_registrations: HashMap::new(),
            secondary_capture_pause: None,
        };
        let admission = ThreadEnvironments::admit_startup_remotes(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            &config,
            &mut selections,
            &startup,
        )
        .await
        .expect("startup")
        .expect("deferred target");
        let environments = resolve_turn_environments(Arc::clone(&manager), &selections).await;
        environments.update_configured_selections(&selections);
        environments
            .begin_default_secondary_admissions(&selections, &admission.initially_unavailable)
            .expect("target eligibility");
        let result = timeout(
            ON_DEMAND_SECONDARY_DISCOVERY_BUDGET + Duration::from_secs(5),
            environments.verify_requested_default_secondary(
                &config,
                &selections[1],
                "test-turn",
                &CancellationToken::new(),
            ),
        )
        .await
        .expect("verification deadline");
        assert!(
            result.is_none(),
            "unreadable AGENTS.md must not grant execution"
        );
        assert_eq!(process_starts.load(Ordering::SeqCst), 0);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn cold_resume_preserves_existing_registration_admission() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:1".to_string(),
                None,
            )
            .unwrap();
        let config = crate::config::test_config().await;
        let root = PathUri::from_abs_path(&config.cwd);
        let selection = |id: &str| TurnEnvironmentSelection {
            environment_id: id.to_string(),
            cwd: root.clone(),
            workspace_roots: vec![root.clone()],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let mut selections = vec![
            selection(LOCAL_ENVIRONMENT_ID),
            selection(REMOTE_ENVIRONMENT_ID),
        ];
        let startup = StartupEnvironmentDiscovery {
            implicit_selection: false,
            cold_resume: true,
            defer_registry_secondaries: true,
            capture_missing_secondaries: true,
            require_late_worker_admission: true,
            optional_on_resume: Arc::default(),
            default_registrations: HashMap::new(),
            secondary_capture_pause: None,
        };
        let admission = ThreadEnvironments::admit_startup_remotes(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            &config,
            &mut selections,
            &startup,
        )
        .await
        .unwrap()
        .expect("deferred worker");
        let [DefaultSecondaryEnvironment::InitiallyUnavailable(original)] =
            admission.initially_unavailable.as_slice()
        else {
            panic!("existing registration was not retained");
        };
        assert!(original.permits_execution());
        assert!(Arc::ptr_eq(
            &original.registration.get().unwrap(),
            &manager.get_environment(REMOTE_ENVIRONMENT_ID).unwrap()
        ));
    }

    #[tokio::test]
    async fn cold_resume_does_not_capture_an_unavailable_owner_selection() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let config = crate::config::test_config().await;
        let root = PathUri::from_abs_path(&config.cwd);
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: root.clone(),
            workspace_roots: vec![root],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let remote = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let mut selections = vec![local, remote.clone()];
        let startup = StartupEnvironmentDiscovery {
            implicit_selection: false,
            cold_resume: true,
            defer_registry_secondaries: true,
            capture_missing_secondaries: true,
            require_late_worker_admission: true,
            optional_on_resume: Arc::default(),
            default_registrations: HashMap::new(),
            secondary_capture_pause: None,
        };
        assert!(
            ThreadEnvironments::admit_startup_remotes(
                manager,
                crate::shell::default_user_shell(),
                ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
                &config,
                &mut selections,
                &startup,
            )
            .await
            .unwrap()
            .is_none()
        );
        assert_eq!(selections[1], remote);
    }

    #[tokio::test]
    async fn restricted_worker_profile_cannot_use_replaced_registration() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let capture = manager.capture_first_environment_registration(REMOTE_ENVIRONMENT_ID);
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:1".to_string(),
                None,
            )
            .expect("first registration");
        let first = manager
            .get_environment(REMOTE_ENVIRONMENT_ID)
            .expect("first");
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:2".to_string(),
                None,
            )
            .expect("replacement registration");
        let root = PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd"));
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: root.clone(),
            workspace_roots: vec![root.clone()],
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let live = PermissionProfileSnapshot::legacy(
            PermissionProfile::from_legacy_sandbox_policy_for_cwd(
                &codex_protocol::protocol::SandboxPolicy::new_workspace_write_policy(),
                root.to_abs_path().expect("native cwd").as_path(),
            ),
        );
        let retained = PermissionProfileSnapshot::legacy(
            live.permission_profile()
                .clone()
                .materialize_project_roots_with_path_uris(&[
                    root.clone(),
                    root.join("nested").expect("nested root"),
                ]),
        );
        let profile = restricted_workspace_worker_profile(&live, &retained, &[root])
            .expect("derived worker profile");
        let mut original = InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::First(Arc::new(capture)),
            CancellationToken::new(),
            Some(BackgroundSecondaryVerification {
                limit: Arc::new(Semaphore::new(1)),
                manager: Arc::downgrade(&manager),
                pending: Mutex::new(None),
            }),
            None,
        );
        original.worker_permission_profile = Some(profile);
        let original = Arc::new(original);
        let environments =
            resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
                .await;
        let admissions = environments
            .begin_default_secondary_admissions(
                &[local.clone(), rejection.clone()],
                &[DefaultSecondaryEnvironment::InitiallyUnavailable(
                    Arc::clone(&original),
                )],
            )
            .expect("captured first registration");
        let admission = &admissions.secondaries[0];
        assert!(Arc::ptr_eq(&admission.registration, &first));
        assert!(!environments.is_current_registration(admission));
        let home = tempfile::tempdir().expect("codex home");
        let config = Arc::new(
            crate::config::ConfigBuilder::default()
                .codex_home(home.path().to_path_buf())
                .build()
                .await
                .expect("config"),
        );
        assert!(
            environments
                .verify_requested_default_secondary(
                    &config,
                    &rejection,
                    "test-turn",
                    &CancellationToken::new(),
                )
                .await
                .is_none(),
            "a replacement registration must not receive the derived profile"
        );
        assert!(
            original
                .background
                .as_ref()
                .expect("background verifier")
                .pending
                .lock()
                .unwrap()
                .is_none(),
            "the verifier must not start for the replacement"
        );
        let attempt = admission.initial_recovery.as_ref().expect("attempt");
        environments.update_selections(&[local]);
        assert!(attempt.revoked.is_cancelled());
    }

    #[tokio::test]
    async fn captured_non_remote_registration_cannot_be_admitted_as_a_secondary() {
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        // Use the real local registration as a synthetic wrong-kind capture.
        let capture = manager.capture_first_environment_registration(LOCAL_ENVIRONMENT_ID);
        let local = TurnEnvironmentSelection {
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
            selected_capability_roots: Default::default(),
        };
        let rejection = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::StartupUnavailable,
            ..local.clone()
        };
        let environments =
            resolve_turn_environments(Arc::clone(&manager), &[local.clone(), rejection.clone()])
                .await;
        let original = Arc::new(InitialDefaultSecondary::new(
            rejection.clone(),
            InitialSecondaryRegistration::First(Arc::new(capture)),
            CancellationToken::new(),
            None,
            None,
        ));
        let defaults = [DefaultSecondaryEnvironment::InitiallyUnavailable(original)];
        assert!(
            environments
                .begin_default_secondary_admissions(&[local.clone(), rejection.clone()], &defaults)
                .is_none()
        );
        assert_eq!(
            environments.snapshot_now().all_selections(),
            [local, rejection]
        );
    }

    #[tokio::test]
    async fn default_thread_environment_requests_use_manager_default_id() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let manager = EnvironmentManager::create_for_tests(
            Some("ws://127.0.0.1:8765".to_string()),
            Some(test_runtime_paths()),
        )
        .await;

        assert_eq!(
            default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
            vec![TurnEnvironmentRequest {
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                cwd: cwd_uri.clone(),
                workspace_roots: vec![cwd_uri],
                config: EnvironmentConfigState::FromThread,
            }]
        );
    }

    #[tokio::test]
    async fn toml_default_thread_environment_requests_include_local_and_remote() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            temp_dir.path().join("environments.toml"),
            r#"
[[environments]]
id = "remote"
url = "ws://127.0.0.1:8765"
"#,
        )
        .expect("write environments.toml");
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let manager = EnvironmentManager::from_codex_home(
            temp_dir.path(),
            Some(test_runtime_paths()),
            HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault),
        )
        .await
        .expect("environment manager");

        assert_eq!(
            default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
            vec![
                TurnEnvironmentRequest {
                    environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                    cwd: cwd_uri.clone(),
                    workspace_roots: vec![cwd_uri.clone()],
                    config: EnvironmentConfigState::FromThread,
                },
                TurnEnvironmentRequest {
                    environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                    cwd: cwd_uri.clone(),
                    workspace_roots: vec![cwd_uri],
                    config: EnvironmentConfigState::FromThread,
                },
            ]
        );
    }

    #[tokio::test]
    async fn default_thread_environment_requests_empty_when_default_disabled() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let manager = environment_manager_without_environments();

        assert_eq!(
            default_thread_environment_requests(&manager, &cwd, std::slice::from_ref(&cwd)),
            Vec::<TurnEnvironmentRequest>::new()
        );
    }

    #[tokio::test]
    async fn local_environment_uses_configured_shell_and_login_policy() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let local_shell = Shell {
            shell_type: crate::shell::ShellType::Zsh,
            shell_path: std::path::PathBuf::from("/configured/zsh"),
        };
        let expected_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: false,
            workspace_roots: Vec::new(),
            windows_sandbox_level: WindowsSandboxLevel::Disabled,
            windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
            use_legacy_landlock: false,
            permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
                PermissionProfile::read_only(),
                ActivePermissionProfile::read_only(),
                vec![cwd.join("profile-root").into()],
            ),
            shell_environment_policy: Default::default(),
            exec_policy: None,
            mcp_policy: None,
            network_policy: None,
            selected_capability_roots: Vec::new(),
        };
        let turn_environments = ThreadEnvironments::new(
            Arc::new(EnvironmentManager::default_for_tests()),
            local_shell.clone(),
            ThreadEnvironmentDefaults::new(
                expected_config.clone(),
                expected_config.windows_sandbox_type,
            ),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );
        turn_environments.update_selections(&[TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&cwd),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        }]);

        let snapshot = turn_environments.snapshot().await;
        let environment = snapshot.primary().expect("local environment");
        let expected_user_home_dir = PathUri::from_host_native_path("~").ok();
        let expected_temporary_directories = EnvironmentInfo::local_temporary_directories();

        assert_eq!(environment.shell.as_ref(), Some(&local_shell));
        assert_eq!(environment.config(), &expected_config);
        assert_eq!(
            environment
                .sandbox_context(/*additional_permissions*/ None)
                .policy_context(),
            FileSystemSandboxPolicyContext {
                cwd: environment.cwd(),
                workspace_roots: &[],
                user_home_dir: expected_user_home_dir.as_ref(),
                temporary_directories: Some(expected_temporary_directories.as_slice()),
            }
        );
    }

    #[tokio::test]
    async fn resolve_environment_selections_keeps_first_duplicate_id() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let first = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: cwd_uri.clone(),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };

        let resolved = resolve_turn_environments(
            manager,
            &[
                first.clone(),
                TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                    cwd: cwd_uri.join("other").expect("other cwd URI"),
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::FromThread,
                },
            ],
        )
        .await;

        assert_eq!(resolved.snapshot().await.to_selections(), vec![first]);
    }

    #[tokio::test]
    async fn resolved_environment_selections_use_first_selection_as_primary() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let selected_cwd = cwd.join("selected");
        let selected_cwd_uri = PathUri::from_abs_path(&selected_cwd);
        let manager = Arc::new(EnvironmentManager::default_for_tests());

        let resolved = resolve_turn_environments(
            Arc::clone(&manager),
            &[TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: "local".to_string(),
                cwd: selected_cwd_uri,
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::FromThread,
            }],
        )
        .await;

        let resolved = resolved.snapshot().await;
        assert_eq!(
            resolved
                .primary()
                .expect("primary environment")
                .selection
                .environment_id,
            "local"
        );
        assert_eq!(
            resolved.primary().expect("primary environment").shell,
            Some(
                Shell::from_environment_shell_info(
                    manager
                        .get_environment("local")
                        .expect("local environment")
                        .info()
                        .await
                        .expect("local environment info")
                        .shell
                )
                .expect("resolved shell")
            )
        );
    }

    #[tokio::test]
    async fn registry_primary_failure_is_distinct_from_pending_owner_configuration() {
        let local = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::Ready(test_environment_config()),
        };
        let remote = TurnEnvironmentSelection {
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            config: EnvironmentConfigState::FromThread,
            ..local.clone()
        };
        let mut snapshot = TurnEnvironmentSnapshot {
            environments: vec![
                TurnEnvironmentState::Failed {
                    selection: remote.clone(),
                    required_skills: Vec::new(),
                    error: "connection failed".to_string(),
                },
                TurnEnvironmentState::Ready(TurnEnvironment::new(
                    local,
                    EnvironmentConfigOrigin::Thread,
                    Arc::new(Environment::default_for_tests()),
                    /*shell*/ None,
                )),
            ],
            ..Default::default()
        };

        assert!(snapshot.primary().is_none());
        assert!(snapshot.local().is_some());
        let error = snapshot
            .ensure_registry_primary_ready()
            .expect_err("a failed registry primary must not fall back to the local secondary");
        assert!(matches!(
            error.details(),
            CodexErrorDetails::InvalidRequest(message) if message.contains(REMOTE_ENVIRONMENT_ID)
        ));

        let (completion, _) = watch::channel(None);
        let (attachment, _guard, _) = EnvironmentAttachment::new(
            REMOTE_ENVIRONMENT_ID,
            Arc::new(
                Environment::create_for_tests(Some("ws://127.0.0.1:1".to_string()))
                    .expect("unattached test registration"),
            ),
        );
        snapshot.environments[0] = TurnEnvironmentState::Starting(StartingTurnEnvironment {
            selection: TurnEnvironmentSelection {
                config: EnvironmentConfigState::Pending,
                ..remote
            },
            config_origin: EnvironmentConfigOrigin::Owner,
            resolution: futures::future::pending().boxed().shared(),
            attachment,
            owner_config_result: Some(pending_configuration(&completion)),
        });
        assert!(snapshot.primary().is_none());
        snapshot
            .ensure_registry_primary_ready()
            .expect("owner attachment can still supply configuration");
    }

    #[tokio::test]
    async fn unresolved_environment_selections_are_skipped() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let local = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: cwd_uri.clone(),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };

        let resolved = resolve_turn_environments(
            manager,
            &[
                TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: "missing".to_string(),
                    cwd: cwd_uri,
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::FromThread,
                },
                local.clone(),
            ],
        )
        .await;

        assert_eq!(resolved.snapshot().await.to_selections(), vec![local]);
    }

    #[tokio::test]
    async fn blocking_snapshot_waits_for_starting_environment() {
        let buffer: &'static std::sync::Mutex<Vec<u8>> =
            Box::leak(Box::new(std::sync::Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(Level::TRACE)
            .with_span_events(FmtSpan::NEW)
            .with_writer(MockWriter::new(buffer))
            .finish();
        // Avoid tracing-core's single-dispatch path caching no interest when another
        // test first reaches these shared callsites without a subscriber.
        let _interest_cache_guard =
            tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let _subscriber_guard = tracing::subscriber::set_default(subscriber);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket listener");
        let manager = Arc::new(
            EnvironmentManager::create_for_tests(
                Some(format!(
                    "ws://{}",
                    listener.local_addr().expect("listener address")
                )),
                Some(test_runtime_paths()),
            )
            .await,
        );
        let selection = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let environments = Arc::new(ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        ));
        environments.update_selections(std::slice::from_ref(&selection));
        // Exercise first-use callsite registration from a thread without a subscriber.
        std::thread::spawn({
            let environments = Arc::clone(&environments);
            move || assert!(environments.snapshot().now_or_never().is_none())
        })
        .join()
        .expect("unsubscribed snapshot");
        let snapshot_task = tokio::spawn({
            let environments = Arc::clone(&environments);
            async move { environments.snapshot().await }
        });
        tokio::task::yield_now().await;
        assert!(!snapshot_task.is_finished());

        let server = tokio::spawn(serve_environment_info(listener));
        let snapshot = timeout(Duration::from_secs(5), snapshot_task)
            .await
            .expect("snapshot should finish after the environment starts")
            .expect("snapshot task");

        assert!(snapshot.starting().next().is_none());
        assert_eq!(snapshot.to_selections(), vec![selection]);
        server.await.expect("server task");

        let logs = String::from_utf8(buffer.lock().expect("buffer lock").clone())
            .expect("UTF-8 tracing output");
        assert!(
            logs.contains(
                "environments.snapshot{environment_count=1 non_blocking=false}:environments.wait_until_ready{environment_id=remote}"
            ),
            "blocking snapshot should contain its environment wait span: {logs}"
        );
        assert!(
            logs.contains(
                "environments.resolve{environment_id=remote remote=true configuration_pending=false}:exec_server.environment.wait_until_ready{remote=true}"
            ),
            "environment resolution should contain the executor connection wait span: {logs}"
        );
        assert!(
            logs.contains(
                "environments.resolve{environment_id=remote remote=true configuration_pending=false}:exec_server.environment.info{remote=true}"
            ),
            "environment resolution should contain the remote environment-info span: {logs}"
        );
    }

    #[test_case::test_case(SandboxType::None, SandboxType::None, WindowsSandboxLevel::Disabled; "legacy")]
    #[test_case::test_case(SandboxType::WindowsRestrictedToken, SandboxType::WindowsMxc, WindowsSandboxLevel::Elevated; "local preference")]
    #[test_case::test_case(SandboxType::WindowsMxc, SandboxType::WindowsMxc, WindowsSandboxLevel::Disabled; "explicit MXC")]
    #[tokio::test]
    async fn snapshot_refreshes_readiness_in_selection_order(
        configured_sandbox: SandboxType,
        local_sandbox: SandboxType,
        legacy_level: WindowsSandboxLevel,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket listener");
        let manager = Arc::new(
            EnvironmentManager::create_for_tests_with_local(
                Some(format!(
                    "ws://{}",
                    listener.local_addr().expect("listener address")
                )),
                test_runtime_paths(),
            )
            .await,
        );
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let expected_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: false,
            workspace_roots: Vec::new(),
            windows_sandbox_level: legacy_level,
            windows_sandbox_type: configured_sandbox,
            use_legacy_landlock: false,
            permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
                PermissionProfile::read_only(),
                ActivePermissionProfile::read_only(),
                vec![cwd.join("profile-root").into()],
            ),
            shell_environment_policy: Default::default(),
            exec_policy: None,
            mcp_policy: None,
            network_policy: None,
            selected_capability_roots: Vec::new(),
        };
        let expected_local_config = EnvironmentConfig {
            windows_sandbox_type: local_sandbox,
            ..expected_config.clone()
        };
        let cwd = PathUri::from_abs_path(&cwd);
        let remote = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: cwd.clone(),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let local = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd,
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let turn_environments = ThreadEnvironments::new(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), local_sandbox),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        );
        turn_environments.update_selections(std::slice::from_ref(&local));
        let resolution = turn_environments.state.lock().unwrap().environments[0]
            .resolution
            .clone();
        resolution.await.expect("local environment should resolve");
        turn_environments.update_selections(&[remote.clone(), local.clone()]);
        let initial = turn_environments.snapshot().await;
        assert!(initial.primary().is_none());
        let error = initial
            .ensure_registry_primary_ready()
            .expect_err("an unready registry primary must not fall back to the local secondary");
        assert!(matches!(
            error.details(),
            CodexErrorDetails::InvalidRequest(message) if message.contains(REMOTE_ENVIRONMENT_ID)
        ));
        assert_eq!(
            initial.local().expect("local environment").config(),
            &EnvironmentConfig {
                windows_sandbox_type: local_sandbox,
                ..test_environment_config()
            },
        );
        assert_eq!(
            initial.starting().next().unwrap().selection.config,
            EnvironmentConfigState::Ready(test_environment_config()),
        );
        turn_environments.set_active_thread_defaults(expected_config.clone());

        let starting = turn_environments.snapshot().await;
        let resolved_remote = TurnEnvironmentSelection {
            config: EnvironmentConfigState::Ready(expected_config.clone()),
            ..remote.clone()
        };
        assert_eq!(
            starting
                .turn_environments()
                .map(TurnEnvironment::selection)
                .collect::<Vec<_>>(),
            vec![local.clone()]
        );
        assert_eq!(
            starting
                .turn_environments()
                .map(|environment| environment.config().clone())
                .collect::<Vec<_>>(),
            vec![expected_local_config.clone()]
        );
        assert_eq!(
            starting
                .starting()
                .map(|environment| environment.selection.clone())
                .collect::<Vec<_>>(),
            vec![resolved_remote.clone()]
        );
        assert_eq!(starting.to_selections(), vec![local.clone()]);
        assert_eq!(
            starting.all_selections(),
            vec![remote.clone(), local.clone()]
        );
        assert_eq!(
            starting.to_spawn_selections().expect("starting selections"),
            vec![remote.clone(), local.clone()]
        );
        assert!(starting.single_local_environment().is_none());

        let next_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::Disabled),
            ..test_environment_config()
        };
        turn_environments.set_active_thread_defaults(next_config.clone());
        let next_starting = turn_environments.snapshot().await;
        assert!(
            !next_starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled)
        );

        let server = tokio::spawn(serve_environment_info(listener));
        timeout(
            std::time::Duration::from_secs(5),
            starting
                .starting()
                .next()
                .expect("starting environment")
                .resolution
                .clone(),
        )
        .await
        .expect("environment resolution should finish")
        .expect("environment resolution should succeed");
        assert!(next_starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
        assert!(!starting.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
        let attached = starting.refresh_readiness();
        attached
            .ensure_registry_primary_ready()
            .expect("selected remote is now ready");

        assert!(attached.starting().next().is_none());
        let child = ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(next_config.clone(), local_sandbox),
            ShellSnapshot::disabled(),
            attached.clone(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        );
        child.activate_configured(async_channel::unbounded().0);
        assert_eq!(
            child
                .snapshot()
                .await
                .turn_environments()
                .map(|environment| environment.config().clone())
                .collect::<Vec<_>>(),
            next_starting
                .refresh_readiness()
                .turn_environments()
                .map(|environment| environment.config().clone())
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            attached
                .turn_environments()
                .map(TurnEnvironment::selection)
                .collect::<Vec<_>>(),
            vec![remote.clone(), local.clone()]
        );
        assert_eq!(
            attached
                .turn_environments()
                .map(|environment| environment.config().clone())
                .collect::<Vec<_>>(),
            vec![expected_config, expected_local_config]
        );
        assert_eq!(
            attached
                .turn_environments()
                .map(|environment| environment.executor_platform_os.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("windows"), Some(std::env::consts::OS)]
        );
        assert_eq!(attached.to_selections(), vec![remote, local]);
        let environment = attached.primary().expect("remote environment");
        let expected_user_home_dir = PathUri::parse("file:///home/remote").expect("remote home");
        let expected_temporary_directories =
            [PathUri::parse("file:///tmp/remote").expect("remote temporary directory")];
        assert_eq!(
            environment
                .sandbox_context(/*additional_permissions*/ None)
                .policy_context(),
            FileSystemSandboxPolicyContext {
                cwd: environment.cwd(),
                workspace_roots: &[],
                user_home_dir: Some(&expected_user_home_dir),
                temporary_directories: Some(expected_temporary_directories.as_slice()),
            }
        );
        assert_eq!(attached.all_selections(), attached.to_selections());
        assert_eq!(
            attached.to_spawn_selections().expect("ready selections"),
            attached.to_selections()
        );
        assert_eq!(
            next_starting
                .refresh_readiness()
                .turn_environments()
                .map(|environment| environment.config().clone())
                .collect::<Vec<_>>(),
            vec![
                next_config.clone(),
                EnvironmentConfig {
                    windows_sandbox_type: local_sandbox,
                    ..next_config
                }
            ]
        );
        server.await.expect("server task");
    }

    #[tokio::test]
    async fn failed_resolution_is_replaced_from_the_environment_manager() {
        let manager = Arc::new(
            EnvironmentManager::create_for_tests(
                Some("http://example.com".to_string()),
                Some(test_runtime_paths()),
            )
            .await,
        );
        let selection = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd")),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let environments = ThreadEnvironments::new(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        );
        environments.update_selections(std::slice::from_ref(&selection));
        let starting = environments.snapshot().await;
        let failed_resolution = environments.state.lock().unwrap().environments[0]
            .resolution
            .clone();
        let error = failed_resolution
            .clone()
            .await
            .err()
            .expect("environment should fail to start");
        // Failed selections must not turn an empty executable snapshot into Full Access.
        for snapshot in [starting.refresh_readiness(), environments.snapshot().await] {
            assert!(!snapshot.has_full_access(AskForApproval::Never, &PermissionProfile::Disabled));
            assert_eq!(snapshot.all_selections(), vec![selection.clone()]);
            assert!(snapshot.ready_environment_handles().is_empty());
        }
        let selected_root = SelectedCapabilityRoot {
            id: "failed-root".to_string(),
            location: CapabilityRootLocation::Environment {
                environment_id: selection.environment_id.clone(),
                path: selection.cwd.clone(),
            },
        };
        assert_eq!(
            environments.inspect_selected_capability_roots(&[selected_root]),
            SelectedCapabilityRootsStatus {
                ready_roots: Vec::new(),
                warnings: vec![format!(
                    "selected capability environment `{}` is unavailable: {error}",
                    selection.environment_id
                )],
            }
        );

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind replacement listener");
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                format!("ws://{}", listener.local_addr().expect("listener address")),
                /*connect_timeout*/ None,
            )
            .expect("replacement environment");
        let next_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: false,
            ..test_environment_config()
        };
        environments.set_active_thread_defaults(next_config.clone());
        assert!(
            failed_resolution
                .ptr_eq(&environments.state.lock().unwrap().environments[0].resolution),
            "updating environment config must not retry a failed environment"
        );
        environments.update_selections(std::slice::from_ref(&selection));

        let replacement = environments.snapshot().await;
        let replacement = replacement
            .starting()
            .next()
            .expect("expected the replacement environment to be starting");
        assert_eq!(
            replacement.selection,
            TurnEnvironmentSelection {
                config: EnvironmentConfigState::Ready(next_config),
                ..selection.clone()
            }
        );
        assert_eq!(environments.selections(), vec![selection]);
        assert!(!failed_resolution.ptr_eq(&replacement.resolution));
    }

    #[tokio::test]
    async fn replacement_environment_events_follow_selected_environment() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let first_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind first listener");
        let manager = Arc::new(
            EnvironmentManager::create_for_tests(
                Some(format!(
                    "ws://{}",
                    first_listener.local_addr().expect("first listener address")
                )),
                Some(test_runtime_paths()),
            )
            .await,
        );
        let selection = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&cwd),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let (tx_event, rx_event) = async_channel::unbounded();
        let environments = Arc::new(ThreadEnvironments::new(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::None),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        ));
        environments.activate_configured(tx_event);
        environments.update_selections(std::slice::from_ref(&selection));
        let initial_snapshot = environments.snapshot().await;
        let second_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind second listener");
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                format!(
                    "ws://{}",
                    second_listener
                        .local_addr()
                        .expect("second listener address")
                ),
                /*connect_timeout*/ None,
            )
            .expect("replace environment");

        environments.update_selections(std::slice::from_ref(&selection));
        let reused_snapshot = environments.snapshot().await;
        environments.update_selections(&[TurnEnvironmentSelection {
            cwd: PathUri::from_abs_path(&cwd.join("changed")),
            ..selection
        }]);
        let changed_snapshot = environments.snapshot().await;

        let initial = initial_snapshot
            .starting()
            .next()
            .expect("initial environment");
        let reused = reused_snapshot
            .starting()
            .next()
            .expect("reused environment");
        let changed = changed_snapshot
            .starting()
            .next()
            .expect("changed environment");
        assert!(initial.resolution.ptr_eq(&reused.resolution));
        assert!(!reused.resolution.ptr_eq(&changed.resolution));
        assert!(Arc::ptr_eq(&initial.attachment, &reused.attachment));
        assert!(initial.attachment.detached.is_cancelled());
        assert!(!changed.attachment.detached.is_cancelled());

        serve_environment_info(first_listener).await;
        assert!(
            timeout(Duration::from_millis(250), rx_event.recv())
                .await
                .is_err(),
            "old environment event should not be forwarded"
        );

        serve_environment_info(second_listener).await;
        let event = timeout(Duration::from_secs(5), rx_event.recv())
            .await
            .expect("replacement environment event")
            .expect("event channel");
        let event = match event.msg {
            EventMsg::EnvironmentConnected(event) => event,
            other => panic!("expected connected event, got {other:?}"),
        };
        assert_eq!(
            event,
            EnvironmentConnectionEvent {
                environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            }
        );
    }

    #[tokio::test]
    async fn inherited_environment_reuses_parent_handle_and_uses_child_config() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let selection = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&cwd),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let inherited_environment = Arc::new(
            Environment::create_for_tests(Some("ws://127.0.0.1:8765".to_string()))
                .expect("inherited environment"),
        );
        let mut inherited = TurnEnvironment::new(
            TurnEnvironmentSelection {
                config: EnvironmentConfigState::Ready(test_environment_config()),
                ..selection.clone()
            },
            EnvironmentConfigOrigin::Thread,
            Arc::clone(&inherited_environment),
            /*shell*/ None,
        );
        inherited.user_home_dir =
            Some(PathUri::parse("file:///home/inherited").expect("home directory"));
        inherited.temporary_directories = Some(vec![
            PathUri::parse("file:///tmp/inherited").expect("temporary directory"),
        ]);
        let manager = Arc::new(environment_manager_without_environments());
        manager
            .upsert_environment(
                REMOTE_ENVIRONMENT_ID.to_string(),
                "ws://127.0.0.1:9876".to_string(),
                /*connect_timeout*/ None,
            )
            .expect("replacement environment");
        let child_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: false,
            workspace_roots: Vec::new(),
            windows_sandbox_level: WindowsSandboxLevel::Disabled,
            windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
            use_legacy_landlock: false,
            permission_profile: PermissionProfileSnapshot::active_with_profile_workspace_roots(
                PermissionProfile::read_only(),
                ActivePermissionProfile::read_only(),
                vec![cwd.join("child-profile-root").into()],
            ),
            shell_environment_policy: Default::default(),
            exec_policy: None,
            mcp_policy: None,
            network_policy: None,
            selected_capability_roots: Vec::new(),
        };
        let environments = ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(child_config.clone(), child_config.windows_sandbox_type),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot {
                environments: vec![TurnEnvironmentState::Ready(inherited)],
                ..Default::default()
            },
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );

        environments.update_selections(std::slice::from_ref(&selection));
        let snapshot = environments.snapshot().await;

        let inherited = snapshot.primary().expect("inherited environment");
        assert!(Arc::ptr_eq(inherited.environment(), &inherited_environment));
        assert_eq!(inherited.config(), &child_config);
        assert_eq!(
            inherited
                .sandbox_context(/*additional_permissions*/ None)
                .user_home_dir,
            Some(PathUri::parse("file:///home/inherited").expect("home directory")),
        );
        assert_eq!(
            inherited
                .sandbox_context(/*additional_permissions*/ None)
                .temporary_directories
                .as_deref(),
            Some(
                [PathUri::parse("file:///tmp/inherited").expect("temporary directory")].as_slice()
            )
        );
    }

    #[tokio::test]
    async fn owner_environment_config_is_inherited_and_reset_for_new_cwd() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let selection = TurnEnvironmentSelection {
            selected_capability_roots: Default::default(),
            environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
            cwd: PathUri::from_abs_path(&cwd),
            workspace_roots: Vec::new(),
            config: EnvironmentConfigState::FromThread,
        };
        let root = |id: &str| SelectedCapabilityRoot {
            id: id.to_string(),
            location: CapabilityRootLocation::Environment {
                environment_id: selection.environment_id.clone(),
                path: selection.cwd.clone(),
            },
        };
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        let parent = ThreadEnvironments::new(
            Arc::clone(&manager),
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(test_environment_config(), SandboxType::WindowsMxc),
            ShellSnapshot::disabled(),
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );
        parent.update_selections(std::slice::from_ref(&selection));
        parent.snapshot().await;
        let parent_owner_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            allow_login_shell: false,
            workspace_roots: selection.workspace_roots.clone(),
            windows_sandbox_level: WindowsSandboxLevel::Disabled,
            windows_sandbox_type: codex_protocol::sandbox::SandboxType::None,
            use_legacy_landlock: false,
            permission_profile: PermissionProfileSnapshot::legacy(PermissionProfile::read_only()),
            shell_environment_policy: Default::default(),
            exec_policy: None,
            mcp_policy: None,
            network_policy: None,
            selected_capability_roots: vec![root("parent-root")],
        };
        let mut owner_selection = selection.clone();
        owner_selection.config = EnvironmentConfigState::Ready(parent_owner_config.clone());
        parent.update_selections(std::slice::from_ref(&owner_selection));

        let child_thread_config = EnvironmentConfig {
            windows_sandbox_type: SandboxType::WindowsMxc,
            permission_profile: PermissionProfileSnapshot::legacy(
                PermissionProfile::workspace_write(),
            ),
            ..test_environment_config()
        };
        parent.set_active_thread_defaults(child_thread_config.clone());
        assert_eq!(
            parent
                .snapshot()
                .await
                .primary()
                .expect("owner-configured environment")
                .config(),
            &parent_owner_config
        );
        let child = ThreadEnvironments::new(
            manager,
            crate::shell::default_user_shell(),
            ThreadEnvironmentDefaults::new(child_thread_config.clone(), SandboxType::WindowsMxc),
            ShellSnapshot::disabled(),
            parent.snapshot().await,
            /*non_blocking_snapshots*/ false,
            /*executor_discovery*/ None,
        );
        child.activate_configured(async_channel::unbounded().0);
        let child_snapshot = child.snapshot().await;
        let child_environment = child_snapshot.primary().expect("child environment");

        let cleared_parent_owner_config = EnvironmentConfig {
            environment_hooks: Default::default(),
            selected_capability_roots: Vec::new(),
            ..parent_owner_config.clone()
        };
        owner_selection.config = EnvironmentConfigState::Ready(cleared_parent_owner_config.clone());
        parent.update_selections(std::slice::from_ref(&owner_selection));
        let cleared_snapshot = parent.snapshot().await;
        assert_eq!(
            cleared_snapshot
                .primary()
                .expect("environment with cleared roots")
                .config(),
            &cleared_parent_owner_config
        );
        assert_eq!(child_environment.config(), &parent_owner_config);

        let changed_selection = TurnEnvironmentSelection {
            cwd: PathUri::from_abs_path(&cwd.join("changed")),
            ..selection
        };
        parent.update_selections(std::slice::from_ref(&changed_selection));
        let changed_snapshot = parent.snapshot().await;
        let changed_environment = changed_snapshot.primary().expect("changed environment");
        assert_eq!(changed_environment.config(), &child_thread_config);
    }

    #[tokio::test]
    async fn single_local_environment_cwd_requires_exactly_one_local_environment() {
        let cwd = AbsolutePathBuf::current_dir().expect("cwd");
        let cwd_uri = PathUri::from_abs_path(&cwd);
        let remote_cwd_uri = PathUri::from_abs_path(&cwd.join("remote-cwd"));
        let local_manager = Arc::new(EnvironmentManager::default_for_tests());
        let local = resolve_turn_environments(
            Arc::clone(&local_manager),
            &[TurnEnvironmentSelection {
                selected_capability_roots: Default::default(),
                environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                cwd: cwd_uri.clone(),
                workspace_roots: Vec::new(),
                config: EnvironmentConfigState::FromThread,
            }],
        )
        .await;
        let local = local.snapshot().await;
        let remote_environment = Arc::new(
            Environment::create_for_tests(Some("ws://127.0.0.1:8765".to_string()))
                .expect("remote environment"),
        );
        let remote = TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Ready(TurnEnvironment::new(
                TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                    cwd: remote_cwd_uri.clone(),
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::Ready(test_environment_config()),
                },
                EnvironmentConfigOrigin::Thread,
                remote_environment.clone(),
                /*shell*/ None,
            ))],
            ..Default::default()
        };
        let multiple = TurnEnvironmentSnapshot {
            environments: vec![
                TurnEnvironmentState::Ready(TurnEnvironment::new(
                    TurnEnvironmentSelection {
                        selected_capability_roots: Default::default(),
                        environment_id: REMOTE_ENVIRONMENT_ID.to_string(),
                        cwd: remote_cwd_uri,
                        workspace_roots: Vec::new(),
                        config: EnvironmentConfigState::Ready(test_environment_config()),
                    },
                    EnvironmentConfigOrigin::Thread,
                    remote_environment,
                    /*shell*/ None,
                )),
                TurnEnvironmentState::Ready(local.primary().expect("local environment").clone()),
            ],
            ..Default::default()
        };

        assert_eq!(local.single_local_environment_cwd(), Some(cwd.clone()));
        assert_eq!(remote.single_local_environment_cwd(), None);
        assert_eq!(multiple.single_local_environment_cwd(), None);
        assert_eq!(multiple.local_environment_cwd(), Some(cwd));
    }

    #[tokio::test]
    async fn local_environment_cwd_uses_starting_local_selection() {
        let cwd = AbsolutePathBuf::current_dir()
            .expect("cwd")
            .join("starting-local");
        let (attachment, _guard, _) = EnvironmentAttachment::new(
            LOCAL_ENVIRONMENT_ID,
            Arc::new(
                Environment::create_for_tests(/*exec_server_url*/ None).expect("local environment"),
            ),
        );
        let snapshot = TurnEnvironmentSnapshot {
            environments: vec![TurnEnvironmentState::Starting(StartingTurnEnvironment {
                selection: TurnEnvironmentSelection {
                    selected_capability_roots: Default::default(),
                    environment_id: LOCAL_ENVIRONMENT_ID.to_string(),
                    cwd: PathUri::from_abs_path(&cwd),
                    workspace_roots: Vec::new(),
                    config: EnvironmentConfigState::Ready(test_environment_config()),
                },
                config_origin: EnvironmentConfigOrigin::Thread,
                resolution: futures::future::pending().boxed().shared(),
                attachment,
                owner_config_result: None,
            })],
            ..Default::default()
        };

        assert_eq!(snapshot.local_environment_cwd(), Some(cwd));
    }
}
