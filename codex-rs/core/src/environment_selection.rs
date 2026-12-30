use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_channel::Receiver;
use async_channel::Sender;
use codex_environment_id::EnvironmentIdPair;
use codex_environment_id::RegisteredEnvironmentId;
use codex_exec_server::Environment;
use codex_exec_server::EnvironmentConnectionState;
use codex_exec_server::EnvironmentInfo;
use codex_exec_server::EnvironmentManager;
use codex_exec_server::ExecServerError;
use codex_exec_server::ExecutorFileSystem;
use codex_exec_server::FirstEnvironmentRegistration;
use codex_exec_server::SelectedCapabilityRootsStatus;
use codex_exec_server::SelectedWorkerAdmissionError;
use codex_exec_server::WorkerRegistrationContinuity;
use codex_exec_server::require_selected_worker_admission;
use codex_login::AuthOwner;
use codex_protocol::capabilities::CapabilityRootLocation;
use codex_protocol::capabilities::EnvironmentCapabilityRoots;
use codex_protocol::capabilities::SelectedCapabilityRoot;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::items::MessageFileEnvironment;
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
use codex_state::SessionModelIdMapping;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_path_uri::LegacyAppPathString;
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
        /*allows_missing_secondaries*/ false,
    )
}

/// Requires a registered primary and checks uniqueness and cwd lengths for every selection.
/// Callers must either validate new secondary IDs or match them to the existing selections.
pub fn validate_environment_primary_and_cwds<'a>(
    environment_manager: &EnvironmentManager,
    environments: impl IntoIterator<Item = (&'a str, &'a PathUri)>,
) -> CodexResult<()> {
    validate_environment_requests(
        environment_manager,
        environments,
        /*allows_missing_secondaries*/ true,
    )
}

fn validate_environment_requests<'a>(
    environment_manager: &EnvironmentManager,
    environments: impl IntoIterator<Item = (&'a str, &'a PathUri)>,
    allows_missing_secondaries: bool,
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
        if (index == 0 || !allows_missing_secondaries)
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
    // Inherited until the owner replies, even across temporary configuration overrides.
    owner_config_result: Option<PendingConfiguration>,
    // Shared by the active and configured copies of one delegated selection. A fresh
    // selection has a distinct identity even when it uses the same executor.
    binding_id: Option<Arc<()>>,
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
    fn same_binding(&self, other: &Self) -> bool {
        matches!((&self.binding_id, &other.binding_id), (Some(a), Some(b)) if Arc::ptr_eq(a, b))
    }

    fn reselected_in(&self, configured: &[Self]) -> bool {
        self.binding_id.is_some()
            && configured.iter().any(|next| {
                next.selection.has_same_workspace(&self.selection) && !self.same_binding(next)
            })
    }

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
            // A terminal startup error can be shared. Only the configuration sender
            // belongs to the new attachment; retry policy is decided by the caller.
            if self.binding_id.is_some()
                && let Some(Err(_)) = self.resolution.clone().now_or_never()
            {
                return Self {
                    attachment,
                    detach_on_drop,
                    pending_completion: Some(watch::channel(None).0),
                    ..self.clone()
                };
            }
            return ThreadEnvironments::start_environment(
                self.selection.clone(),
                self.config_origin,
                attachment,
                detach_on_drop,
                self.owner_config_result.clone(),
                self.binding_id.clone(),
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
    pub(crate) async fn wait_until_ready(&self) -> Result<&Environment, Arc<ExecServerError>> {
        self.resolution.clone().await?;
        Ok(&self.attachment.environment)
    }
}

pub(crate) struct ThreadEnvironments {
    environment_manager: Arc<EnvironmentManager>,
    // Delegation survives a clear and reselection, but the chosen executor can change.
    delegated_ids: HashSet<String>,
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
    // Rechecking a directory invalidates the old verification (pointer
    // identity), but must never adopt the account now signed in.
    turn: Arc<AuthOwner>,
    secondaries: Vec<DefaultSecondaryAdmission>,
    pending: Vec<InheritedDefaultSecondary>,
}

impl DefaultSecondaryAdmissions {
    fn requested_secondary(
        &self,
        state: &ThreadEnvironmentsState,
        rejection: &TurnEnvironmentSelection,
    ) -> Result<&Arc<InitialDefaultSecondary>, OnDemandFailure> {
        let mut reason = "No saved worker request matches this selection.";
        for admission in &self.secondaries {
            let Some(attempt) = &admission.initial_recovery else {
                continue;
            };
            if attempt.original.rejection != *rejection {
                continue;
            }
            if admission.matches_initial_rejection(state) {
                return Ok(&attempt.original);
            }
            reason = if attempt.authority.is_cancelled() {
                "The worker's verification authority was revoked."
            } else if attempt.revoked.is_cancelled() {
                "The earlier worker verification is no longer valid."
            } else {
                "The worker selection or its configuration changed."
            };
        }
        for pending in &self.pending {
            if pending.original.rejection != *rejection {
                continue;
            }
            if !pending.authority.is_cancelled()
                && matches_initial_rejection(state, &pending.selection, &pending.original)
            {
                return Ok(&pending.original);
            }
            reason = "The pending worker selection is no longer current.";
        }
        Err(OnDemandFailure::Ineligible(reason))
    }
}

/// Server-owned eligibility for a secondary selected by ordinary local conversation.
#[derive(Clone)]
pub(crate) enum DefaultSecondaryEnvironment {
    Ready(TurnEnvironmentSelection),
    InitiallyUnavailable(Arc<InitialDefaultSecondary>),
}

impl DefaultSecondaryEnvironment {
    /// An explicit directory change may restart discovery, never inherit its result.
    /// Only this session's original, still registered, thread-owned worker qualifies.
    pub(crate) fn with_discovery_directory(&self, cwd: &PathUri) -> Option<Self> {
        let Self::InitiallyUnavailable(old) = self else {
            return None;
        };
        if !old.owns_registration_capture
            || old.revoked.is_cancelled()
            || old.inherited_config.is_some()
            || old.worker_permission_profile.is_some()
            || old.eviction_authority.is_some()
            || !old.permits_execution()
            || old.rejection.selected_capability_roots != Default::default()
        {
            return None;
        }
        let background = old.background.as_ref()?;
        let registration = old.registration.get()?;
        let current = background
            .manager
            .upgrade()?
            .get_environment(&old.rejection.environment_id)?;
        if !Arc::ptr_eq(&current, &registration) {
            return None;
        }
        let mut rejection = old.rejection.clone();
        rejection.cwd = cwd.clone();
        let replacement = InitialDefaultSecondary::new(
            rejection,
            InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
            CancellationToken::new(),
            Some(BackgroundSecondaryVerification {
                limit: Arc::clone(&background.limit),
                manager: background.manager.clone(),
                pending: Mutex::new(None),
            }),
            /*inherited_config*/ None,
        );
        Some(Self::InitiallyUnavailable(Arc::new(replacement)))
    }

    /// A fork may retain its own deferred registry selection, never a grant inherited
    /// from an agent owner. The executor must still pass discovery on the next use.
    pub(crate) fn owns_deferred_selection(&self, selection: &TurnEnvironmentSelection) -> bool {
        let Self::InitiallyUnavailable(original) = self else {
            return false;
        };
        !original.revoked.is_cancelled()
            && original.registration_is_current_or_pending()
            && (original.fork_selection
                || (original.owns_registration_capture
                    && original.inherited_config.is_none()
                    && original.worker_permission_profile.is_none()
                    && original.eviction_authority.is_none()
                    && original.permits_execution()))
            && selection.selected_capability_roots == Default::default()
            && self.matches_saved_selection(selection)
    }

    /// A missing worker can have a saved request without an executable child verifier.
    pub(crate) fn pending_fork_request(&self) -> Option<TurnEnvironmentRequest> {
        let Self::InitiallyUnavailable(original) = self else {
            return None;
        };
        let InitialSecondaryRegistration::First(capture) = &original.registration else {
            return None;
        };
        if !capture.is_pending()
            || original.revoked.is_cancelled()
            || original.background.is_none()
            || !original.owns_registration_capture
            || original.worker_permission_profile.is_some()
            || original.inherited_config.is_some()
            || original.eviction_authority.is_some()
            || original.rejection.selected_capability_roots != Default::default()
        {
            return None;
        }
        let mut request = original.rejection.clone().into_request();
        request.config = EnvironmentConfigState::FromThread;
        Some(request)
    }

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

/// A successful explicit verification can qualify this selection for a fresh
/// verification after an identical upsert. No connection or instructions survive.
struct VerifiedWorkerRegistration {
    continuity: Arc<WorkerRegistrationContinuity>,
    owner: AuthOwner,
    primary: TurnEnvironmentSelection,
    selection: TurnEnvironmentSelection,
}

/// The startup registration stays pinned for optional discovery and inheritance.
pub(crate) struct InitialDefaultSecondary {
    pub(crate) rejection: TurnEnvironmentSelection,
    registration: InitialSecondaryRegistration,
    verified_worker: OnceLock<VerifiedWorkerRegistration>,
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
    // Preserves a saved worker request on an independent fork, never a runtime grant.
    fork_selection: bool,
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
            verified_worker: OnceLock::new(),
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
            fork_selection: false,
        }
    }

    fn permits_execution(&self) -> bool {
        self.selected_worker_admission.is_none()
    }

    fn remember_verified_worker(
        &self,
        state: &ThreadEnvironmentsState,
        owner: &AuthOwner,
        admission: &DefaultSecondaryAdmission,
    ) {
        let Some(primary) = state.environments.first() else {
            return;
        };
        if primary.attachment.environment.is_remote()
            || !self.owns_registration_capture
            || self.background.is_none()
            || self.inherited_config.is_some()
            || self.worker_permission_profile.is_some()
            || self.eviction_authority.is_some()
            || self.fork_selection
            || !self.permits_execution()
            || self.rejection.selected_capability_roots != Default::default()
            || !matches!(self.registration, InitialSecondaryRegistration::Existing(_))
            || !self
                .registration
                .get()
                .is_some_and(|original| Arc::ptr_eq(&original, &admission.registration))
        {
            return;
        }
        if let Some(continuity) = admission.registration.worker_registration_continuity() {
            self.verified_worker
                .get_or_init(|| VerifiedWorkerRegistration {
                    continuity: Arc::clone(continuity),
                    owner: owner.clone(),
                    primary: primary.selection.clone(),
                    selection: admission.selection.clone(),
                });
        }
    }

    fn can_reverify_worker(
        &self,
        state: &ThreadEnvironmentsState,
        owner: &AuthOwner,
        selection: &TurnEnvironmentSelection,
        registration: &Environment,
    ) -> bool {
        self.verified_worker.get().is_some_and(|verified| {
            verified.owner == *owner
                && owner.is_current()
                && state.environments.first().is_some_and(|primary| {
                    !primary.attachment.environment.is_remote()
                        && primary.selection == verified.primary
                })
                && *selection == verified.selection
                && registration
                    .worker_registration_continuity()
                    .is_some_and(|current| Arc::ptr_eq(current, &verified.continuity))
        })
    }

    fn registration_is_current_or_pending(&self) -> bool {
        let Some(manager) = self
            .background
            .as_ref()
            .and_then(|task| task.manager.upgrade())
        else {
            return false;
        };
        if let InitialSecondaryRegistration::First(capture) = &self.registration
            && capture.is_pending()
        {
            return true;
        }
        self.registration.get().is_some_and(|captured| {
            manager
                .get_environment(&self.rejection.environment_id)
                .is_some_and(|current| Arc::ptr_eq(&captured, &current))
        })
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

// Only the I/O category may be reported; backend error text can contain private paths.
enum SecondaryVerificationFailure {
    InstructionIo(std::io::ErrorKind),
    Unavailable,
}

/// Reason the requested worker was not verified. Never retain backend error text.
#[derive(Debug)]
pub(crate) enum OnDemandFailure {
    Ineligible(&'static str),
    RegistrationChanged,
    InstructionIo(std::io::ErrorKind),
    Incomplete,
}

async fn verify_secondary_instructions(
    config: &Config,
    environment: &mut TurnEnvironment,
) -> Result<(), SecondaryVerificationFailure> {
    // HOME, temporary directories, and shell must describe the checked attachment.
    let info = environment
        .environment()
        .info()
        .await
        .map_err(|_| SecondaryVerificationFailure::Unavailable)?;
    environment.user_home_dir = info.user_home_dir;
    environment.temporary_directories = info.temporary_directories;
    environment.executor_platform_os = info.platform_os;
    environment.shell = Shell::from_environment_shell_info(info.shell).ok();
    environment.shell_snapshot_v2_supported = info.capabilities.shell_snapshot_v2;
    let docs = verify_remote_project_instructions(config, environment)
        .await
        .map_err(|error| SecondaryVerificationFailure::InstructionIo(error.kind()))?;
    environment
        .environment()
        .check_connected_view()
        .map_err(|_| SecondaryVerificationFailure::Unavailable)?;
    environment.verified_project_instructions = Some(Arc::new(docs));
    Ok(())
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
    turn: Arc<AuthOwner>,
    // A reload may reject this publication after a directory change revoked the view.
    authority: CancellationToken,
    rejection: TurnEnvironmentSelection,
    revoked: CancellationToken,
    requires_empty_mcp: bool,
    // A failed discovery can retire this view while prewarm still owns its publication.
    retired_for_retry: AtomicBool,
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
            turn: Arc::new(tests::worker_auth_owner()),
            authority: CancellationToken::new(),
            rejection,
            revoked,
            requires_empty_mcp: true,
            retired_for_retry: AtomicBool::new(false),
            reuse_unrelated_mcp_pending: AtomicBool::new(true),
        })
    }

    pub(crate) fn requires_empty_mcp(&self) -> bool {
        self.requires_empty_mcp
    }

    pub(crate) fn revoke_authority(&self) {
        self.authority.cancel();
        self.revoke();
    }

    pub(crate) fn retired_for_retry(&self) -> bool {
        self.retired_for_retry.load(Ordering::Acquire) && self.turn.is_current()
    }

    pub(crate) fn revoke(&self) {
        self.revoked.cancel();
    }

    pub(crate) fn cancellation(&self) -> &CancellationToken {
        &self.revoked
    }

    /// Before the next model step, several requests may recover workers from
    /// the same captured set of unavailable selections.
    pub(crate) fn pending_for(&self, selection: &TurnEnvironmentSelection) -> bool {
        self.reuse_unrelated_mcp_pending()
            && self.turn.is_current()
            && !self.revoked.is_cancelled()
            && self.rejection == *selection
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

    fn clear_verified_view(&mut self) {
        let attempt = self.initial_recovery.as_mut().expect("matched recovery");
        attempt.revoked = attempt.authority.child_token();
        self.verified = None;
        self.on_demand_grant = None;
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
        && state
            .environments
            .first()
            .is_some_and(|primary| primary.config_origin == EnvironmentConfigOrigin::Thread)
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
    AttachToThread,
    // Updating the running turn must not restart a separately configured delegated executor.
    AfterActiveUpdate(&'a [SelectedTurnEnvironment]),
    OnNewTurn {
        selected: &'a [TurnEnvironmentSelection],
        changed: bool,
    },
}

impl StartupRetry<'_> {
    fn should_restart(
        self,
        environment: &SelectedTurnEnvironment,
        config: &EnvironmentConfigState,
    ) -> bool {
        let delegated = environment.binding_id.is_some();
        let selected = match self {
            Self::AfterActiveUpdate(active)
                if delegated && !active.iter().any(|env| env.same_binding(environment)) =>
            {
                return false;
            }
            // Compare a delegated binding with its own configuration, not the previous
            // turn's binding. Adopting B does not itself change B's settings.
            Self::OnNewTurn { selected, changed }
                if !changed || (delegated && &environment.selection.config == config) =>
            {
                Some(selected)
            }
            _ => None,
        };
        if matches!(
            environment.selection.config,
            EnvironmentConfigState::Failed(_) | EnvironmentConfigState::StartupUnavailable
        ) {
            return selected.is_none();
        }
        // Avoid cloning a resolved environment on every healthy turn.
        if environment.resolution.peek().is_some_and(Result::is_ok) {
            return false;
        }
        match environment.resolution.clone().now_or_never() {
            Some(Err(error)) => match selected {
                None => true,
                Some(selected) => {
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

fn registered_environment(manager: &EnvironmentManager, id: &str) -> Option<Arc<Environment>> {
    manager.get_environment(id).or_else(|| {
        tracing::warn!("skipping unknown turn environment `{id}`");
        None
    })
}

impl TurnEnvironmentState {
    /// Reuse completed startup without resolving a pending owner's configuration.
    fn inherit_startup(
        self,
        requested: &TurnEnvironmentSelection,
        executor: &Environment,
        shell_snapshot: &ShellSnapshot,
    ) -> (
        Option<TurnEnvironmentResolution>,
        Option<PendingConfiguration>,
    ) {
        let wants_ready = matches!(
            requested.config,
            EnvironmentConfigState::Ready(_) | EnvironmentConfigState::FromThread
        );
        let rebuild = !executor.is_remote() && shell_snapshot.should_rebuild_inherited();
        let mut ready = match self {
            Self::Ready(env) if wants_ready => ResolvedEnvironment {
                shell: env.shell,
                user_home_dir: env.user_home_dir,
                executor_platform_os: env.executor_platform_os,
                temporary_directories: env.temporary_directories,
                shell_snapshot: env.shell_snapshot,
                shell_snapshot_builder: shell_snapshot.clone(),
                shell_snapshot_cache: Arc::default(),
                shell_snapshot_v2_supported: env.shell_snapshot_v2_supported,
                installed_config: None,
            },
            Self::Starting(starting)
                if wants_ready
                    && matches!(starting.selection.config, EnvironmentConfigState::Ready(_)) =>
            {
                let Some(Ok(mut ready)) = starting.resolution.now_or_never() else {
                    return (None, None);
                };
                ready.shell_snapshot_builder = shell_snapshot.clone();
                ready.shell_snapshot_cache = Arc::default();
                ready.installed_config = None;
                ready
            }
            Self::Starting(starting)
                if matches!(requested.config, EnvironmentConfigState::Pending) =>
            {
                return (None, starting.owner_configuration());
            }
            _ => return (None, None),
        };
        if rebuild {
            ready.shell_snapshot = futures::future::ready(None).boxed().shared();
            ready.shell_snapshot_v2_supported = false;
        }
        (
            Some(futures::future::ready(Ok(ready)).boxed().shared()),
            None,
        )
    }
}

impl ThreadEnvironments {
    /// Resolves and checks project instructions without allowing remote startup work.
    /// A worker listed after the primary is a possible target, not a startup dependency.
    /// A selected capability root, unlike a worker ID, requests remote data at startup.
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
            && let Some((primary, secondaries)) = selections.split_first_mut()
            && primary.config == EnvironmentConfigState::FromThread
        {
            let limit = Arc::new(Semaphore::new(16));
            let config = Arc::new(config.clone());
            for selection in secondaries {
                if selection.config != EnvironmentConfigState::FromThread
                    || selection.selected_capability_roots != Default::default()
                {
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
                        || !startup.implicit_selection
                        || startup
                            .default_registrations
                            .get(&selection.environment_id)
                            .is_some_and(|original| Arc::ptr_eq(current, original))
                });
                let (normalized, _) = resolve_selection_config(selection.clone(), &thread_defaults);
                selection.config = EnvironmentConfigState::StartupUnavailable;
                if startup.cold_resume || !startup.implicit_selection {
                    // Persist the workspace and thread provenance, never the runtime grant.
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
                    if startup.implicit_selection && original.permits_execution() {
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
        let discovery = Self::from_selections(
            environment_manager,
            local_shell,
            thread_defaults,
            ShellSnapshot::disabled(),
            &remote_selections,
            TurnEnvironmentSnapshot::default(),
            /*non_blocking_snapshots*/ true,
            /*executor_discovery*/ None,
        );
        let deadline = Instant::now() + REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
        // A completed failure no longer carries its registration after readiness is refreshed.
        let snapshot = discovery.configured_snapshot_now();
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
                || selection.selected_capability_roots != Default::default()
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

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_selections(
        environment_manager: Arc<EnvironmentManager>,
        local_shell: Shell,
        thread_defaults: ThreadEnvironmentDefaults,
        shell_snapshot: ShellSnapshot,
        selections: &[TurnEnvironmentSelection],
        inherited: TurnEnvironmentSnapshot,
        non_blocking_snapshots: bool,
        executor_discovery: Option<Arc<ExecutorDiscovery>>,
    ) -> Self {
        if let Some(discovery) = &executor_discovery {
            discovery.ensure_capacity(selections.len());
        }
        let mut captured: HashMap<_, _> = inherited
            .environments
            .into_iter()
            .map(|env| (env.selection().environment_id.clone(), env))
            .collect();
        let mut delegated_ids = HashSet::new();
        let mut seen = HashSet::with_capacity(selections.len());
        let mut build = |requested: &TurnEnvironmentSelection| {
            let id = &requested.environment_id;
            let captured_binding = captured.remove(id).and_then(|env| {
                let executor = match &env {
                    TurnEnvironmentState::Ready(env) => &env.attachment.environment,
                    TurnEnvironmentState::Starting(env) => &env.attachment.environment,
                    TurnEnvironmentState::Failed { .. } => return None,
                };
                Some((Arc::clone(executor), env))
            });
            let (executor, inherited) = match captured_binding {
                Some((executor, env)) => {
                    delegated_ids.insert(id.clone());
                    (executor, Some(env))
                }
                None => (registered_environment(&environment_manager, id)?, None),
            };
            let binding_id = inherited.as_ref().map(|_| Arc::new(()));
            let (selection, config_origin) =
                resolve_selection_config(requested.clone(), &thread_defaults);
            let (attachment, guard, _) = EnvironmentAttachment::new(id, executor);
            let detach_on_drop = Arc::new(guard);
            // A workspace override keeps the executor but needs its own startup.
            let (resolution, owner) = inherited
                .filter(|env| env.selection().has_same_workspace(requested))
                .map(|env| env.inherit_startup(requested, &attachment.environment, &shell_snapshot))
                .unwrap_or_default();
            Some(if let Some(resolution) = resolution {
                SelectedTurnEnvironment {
                    selection,
                    config_origin,
                    attachment,
                    detach_on_drop,
                    resolution,
                    pending_completion: None,
                    owner_config_result: owner,
                    binding_id,
                }
            } else {
                Self::start_environment(
                    selection,
                    config_origin,
                    attachment,
                    detach_on_drop,
                    owner,
                    binding_id,
                    /*pending_completion*/ None,
                    &local_shell,
                    &shell_snapshot,
                    executor_discovery.as_ref(),
                )
            })
        };
        let mut environments = Vec::with_capacity(selections.len());
        let mut startup_rejections = Vec::new();
        for selection in selections {
            if !seen.insert(&selection.environment_id) {
                continue;
            }
            // A deferred worker has no attachment until verification. Preserve its
            // position even when the registry has not seen the worker yet.
            if selection.config == EnvironmentConfigState::StartupUnavailable {
                startup_rejections.push((
                    environments.len() + startup_rejections.len(),
                    selection.clone(),
                ));
            } else if let Some(environment) = build(selection) {
                environments.push(environment);
            }
        }
        Self {
            environment_manager,
            delegated_ids,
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
                startup_rejections,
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

    /// A new turn adopts explicit binding changes even when the selection values are unchanged.
    pub(crate) fn activate_selections(&self, environments: &[TurnEnvironmentSelection]) {
        let retry = StartupRetry::OnNewTurn {
            selected: environments,
            changed: environments != self.selections(),
        };
        self.apply_selections(environments, retry);
    }

    fn apply_selections(&self, environments: &[TurnEnvironmentSelection], retry: StartupRetry<'_>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let configured = self
                .configured
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(retry, StartupRetry::OnNewTurn { changed: false, .. })
                && !state.environments.iter().any(|env| {
                    env.reselected_in(&configured.environments)
                        || retry.should_restart(env, &env.selection.config)
                })
            {
                return;
            }
            self.update_selections_with_bindings(
                &mut state,
                environments,
                Some(&configured.environments),
                retry,
            );
        }
        // Retry configured bindings with their own settings, keeping turn-only changes temporary.
        let retry = match retry {
            StartupRetry::AfterSelectionUpdate => {
                StartupRetry::AfterActiveUpdate(&state.environments)
            }
            _ => retry,
        };
        self.apply_configured_selections(&self.configured_snapshot_now().all_selections(), retry);
    }

    /// Publish both lists under their locks. Reuse the prepared bindings for the active turn.
    pub(crate) fn update_thread_selections(
        &self,
        active: &[TurnEnvironmentSelection],
        inherited: &[TurnEnvironmentSelection],
    ) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.update_selections_with_bindings(
            &mut configured,
            inherited,
            Some(&state.environments),
            StartupRetry::AttachToThread,
        );
        self.update_selections_with_bindings(
            &mut state,
            active,
            Some(&configured.environments),
            StartupRetry::AfterSelectionUpdate,
        );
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
        self.update_selections_with_bindings(
            &mut configured,
            environments,
            /*bindings*/ None,
            retry,
        );
    }

    fn update_selections_with_bindings(
        &self,
        state: &mut ThreadEnvironmentsState,
        environments: &[TurnEnvironmentSelection],
        bindings: Option<&[SelectedTurnEnvironment]>,
        retry: StartupRetry<'_>,
    ) {
        let activating = matches!(retry, StartupRetry::OnNewTurn { .. }) && bindings.is_some();
        let bindings = bindings.unwrap_or_default();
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
            let same_workspace = |env: &&SelectedTurnEnvironment| {
                env.selection.has_same_workspace(selected_environment)
            };
            // Reattaching a cleared delegated ID must consult the registry.
            let binding = bindings.iter().find(same_workspace).filter(|env| {
                !matches!(retry, StartupRetry::AttachToThread) || env.binding_id.is_none()
            });
            let current_environment = current.iter().find(same_workspace).filter(|env| {
                !activating
                    || env.binding_id.is_none()
                    || binding.is_none_or(|next| env.same_binding(next))
            });
            let (selected_environment, config_origin) =
                resolve_selection_config(selected_environment.clone(), thread_defaults);
            let pending = matches!(selected_environment.config, EnvironmentConfigState::Pending);
            let reusable = current_environment.or(binding).filter(|env| {
                (!pending || matches!(env.selection.config, EnvironmentConfigState::Pending))
                    && !retry.should_restart(env, &selected_environment.config)
            });
            // Complete existing waits after publishing the selection, or keep waiting on a retry.
            let mut apply_config = |completion| {
                let result = match &selected_environment.config {
                    EnvironmentConfigState::Ready(config) => Ok(config.clone()),
                    EnvironmentConfigState::Failed(error) => Err(error.clone()),
                    EnvironmentConfigState::StartupUnavailable => Err(selected_environment
                        .config
                        .failure_reason()
                        .expect("unavailable environment")
                        .to_owned()),
                    EnvironmentConfigState::FromThread | EnvironmentConfigState::Pending => {
                        return Some(completion);
                    }
                };
                pending_completions.push((completion, result));
                None
            };
            if let Some(environment) = reusable {
                let mut environment = if current_environment.is_some() {
                    environment.clone()
                } else {
                    let (attachment, detach_on_drop) = attachment_for(
                        &selected_environment.environment_id,
                        &environment.attachment.environment,
                        connection_events,
                    );
                    environment.for_turn(
                        attachment,
                        detach_on_drop,
                        &self.local_shell,
                        &self.shell_snapshot,
                        self.executor_discovery.as_ref(),
                    )
                };
                environment.pending_completion =
                    environment.pending_completion.and_then(apply_config);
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

            let environment_id = &selected_environment.environment_id;
            let delegated = self.delegated_ids.contains(environment_id);
            // A failed reselection leaves no configured executor to pin for a new startup.
            let current_environment =
                current_environment.filter(|_| !activating || !delegated || binding.is_some());
            let previous = current_environment.or(binding);
            let Some(environment) = previous
                .filter(|_| delegated)
                .map(|env| Arc::clone(&env.attachment.environment))
                .or_else(|| registered_environment(&self.environment_manager, environment_id))
            else {
                // Removal leaves existing children waiting for this owner's reply.
                if let Some(sender) =
                    current_environment.and_then(|env| env.pending_completion.clone())
                {
                    drop(apply_config(sender));
                }
                continue;
            };
            let binding_id = delegated.then(|| {
                previous
                    .and_then(|env| env.binding_id.clone())
                    .unwrap_or_default()
            });
            let (attachment, detach_on_drop) =
                attachment_for(environment_id, &environment, connection_events);
            // A child inherited the original executor's wait. A replacement must
            // neither complete that wait nor carry it into its own startup.
            let pending_completion = current_environment
                .filter(|env| Arc::ptr_eq(&env.attachment, &attachment))
                .and_then(|env| env.pending_completion.clone())
                .and_then(apply_config);
            let selected = Self::start_environment(
                selected_environment,
                config_origin,
                attachment,
                detach_on_drop,
                previous.and_then(|env| env.owner_config_result.clone()),
                binding_id,
                pending_completion,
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
                    && !matches_initial_rejection(state, &admission.selection, &attempt.original)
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
        binding_id: Option<Arc<()>>,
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
            binding_id,
        }
    }

    /// Subscribe only to the owners of the bindings actually installed at startup.
    pub(crate) fn inherited_configurations(
        &self,
    ) -> Vec<(TurnEnvironmentSelection, PendingConfiguration)> {
        self.configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .environments
            .iter()
            .filter_map(|env| {
                env.owner_config_result
                    .clone()
                    .map(|owner| (env.selection.clone(), owner))
            })
            .collect()
    }

    /// A turn-only config override must not consume the owner's reply. Retire it
    /// when delivered, even if neither copy is pending at that instant.
    pub(crate) fn finish_inherited_configuration(&self, selection: &TurnEnvironmentSelection) {
        for state in [&self.state, &self.configured] {
            let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(env) = state
                .environments
                .iter_mut()
                .find(|env| env.selection.has_same_workspace(selection))
            {
                env.owner_config_result = None;
            }
        }
    }

    /// Direct updates belong to the reselected binding. An inherited reply can
    /// only finish the active or configured copy that still follows its owner.
    pub(crate) fn configuration_targets(
        &self,
        selection: &TurnEnvironmentSelection,
        inherited: bool,
    ) -> (bool, bool) {
        if !self.delegated_ids.contains(&selection.environment_id) {
            return (!inherited, !inherited);
        }
        let active = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let matches = |env: &&SelectedTurnEnvironment| env.selection.has_same_workspace(selection);
        let active = active.environments.iter().find(matches);
        if inherited {
            let configured = configured.environments.iter().find(matches);
            return (
                active.is_some_and(|env| env.owner_config_result.is_some()),
                configured.is_some_and(|env| env.owner_config_result.is_some()),
            );
        }
        let reselected = active.is_some_and(|env| env.reselected_in(&configured.environments));
        (!reselected, true)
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

    /// A turn can temporarily select different executors from the thread defaults.
    pub(crate) fn invalidate_mcp_inputs(&self) {
        let reloaded_at = tokio::time::Instant::now();
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let configured = self
            .configured
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for selected in state.environments.iter().chain(&configured.environments) {
            selected
                .attachment
                .environment
                .invalidate_mcp_inputs(reloaded_at);
        }
    }

    /// Returns installed owner configuration without treating pending attachments as ready.
    pub(crate) fn default_config_for(
        selections: &[TurnEnvironmentSelection],
    ) -> Option<&EnvironmentConfig> {
        let [only] = selections else {
            return None;
        };
        match &only.config {
            EnvironmentConfigState::Ready(config) => Some(config),
            EnvironmentConfigState::FromThread
            | EnvironmentConfigState::Pending
            | EnvironmentConfigState::Failed(_)
            | EnvironmentConfigState::StartupUnavailable => None,
        }
    }

    pub(crate) fn default_workspace_roots_for(
        selections: &[TurnEnvironmentSelection],
    ) -> Vec<AbsolutePathBuf> {
        let [selection] = selections else {
            return Vec::new();
        };
        selection
            .workspace_roots
            .iter()
            .filter_map(|root| root.to_abs_path().ok())
            .collect()
    }

    /// Changes the defaults inherited by all selected and later-added environments. A step that
    /// already captured its environments keeps the previous values.
    pub(crate) fn set_active_thread_defaults(&self, defaults: EnvironmentConfig) {
        self.set_thread_defaults(&self.state, defaults);
    }

    pub(crate) fn revoke_active_initial_recovery(
        &self,
        recheck: Option<&[DefaultSecondaryEnvironment]>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(admissions) = &mut state.default_secondary_admissions else {
            return;
        };
        let Some(defaults) = recheck.filter(|_| admissions.turn.is_current()) else {
            return Self::revoke_initial_attempts(Some(admissions));
        };
        // In-flight verification checks this identity before it publishes.
        // The next explicit request must read instructions and policy again.
        admissions.turn = Arc::new((*admissions.turn).clone());
        for admission in &mut admissions.secondaries {
            let Some(attempt) = &admission.initial_recovery else {
                continue;
            };
            let original = &attempt.original;
            let eligible = !attempt.authority.is_cancelled()
                && !attempt.revoked.is_cancelled()
                && original.owns_registration_capture
                && original.inherited_config.is_none()
                && original.worker_permission_profile.is_none()
                && original.permits_execution()
                && self.is_current_registration(admission)
                && defaults.iter().any(|default| {
                    matches!(default, DefaultSecondaryEnvironment::InitiallyUnavailable(kept)
                        if Arc::ptr_eq(kept, original))
                });
            if eligible {
                // A concurrent policy rejection must still reach the replacement.
                attempt.revoked.cancel();
                admission.clear_verified_view();
            } else {
                attempt.revoke();
            }
        }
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
        let Some((owner, admission)) = state
            .default_secondary_admissions
            .as_ref()
            .filter(|admissions| admissions.turn.is_current())
            .and_then(|admissions| {
                admissions
                    .secondaries
                    .iter()
                    .find(|admission| {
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
                    .map(|admission| (&admissions.turn, admission))
            })
        else {
            return false;
        };
        self.environment_manager
            .with_current_registration(
                &admission.selection.environment_id,
                &admission.registration,
                || {
                    if !owner.is_current() || !guard.commit(cancelled) {
                        return false;
                    }
                    if let Some(attempt) = &admission.initial_recovery {
                        attempt
                            .original
                            .remember_verified_worker(&state, owner, admission);
                    }
                    true
                },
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
    pub(crate) fn begin_default_secondary_admissions_for_owner(
        &self,
        owner: AuthOwner,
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
        if requested.first().is_some_and(|primary| {
            state.environments.first().is_some_and(|active| {
                active.config_origin == EnvironmentConfigOrigin::Thread
                    && active.selection.has_same_workspace(primary)
            })
        }) {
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
                // The weak startup registration can already be gone. Keep the
                // replacement unavailable until this turn explicitly requests it.
                let successor = original.verified_worker.get().and_then(|_| {
                    self.environment_manager
                        .get_environment(&selection.environment_id)
                        .filter(|current| {
                            original.can_reverify_worker(&state, &owner, &selection, current)
                        })
                });
                let Some(registration) = successor.or_else(|| original.registration.get()) else {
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
                turn: Arc::new(owner),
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

    /// A repeated registration can interrupt the catalog read after disclosure.
    /// Only the committed selection can retry; this does not bind the new worker.
    fn can_retry_worker_discovery(
        &self,
        state: &ThreadEnvironmentsState,
        owner: &AuthOwner,
        admission: &DefaultSecondaryAdmission,
    ) -> bool {
        let Some(current) = self
            .environment_manager
            .get_environment(&admission.selection.environment_id)
        else {
            return false;
        };
        Arc::ptr_eq(&current, &admission.registration)
            || (admission
                .on_demand_grant
                .as_ref()
                .is_some_and(|grant| grant.committed())
                && admission.initial_recovery.as_ref().is_some_and(|attempt| {
                    attempt.original.can_reverify_worker(
                        state,
                        owner,
                        &admission.selection,
                        &current,
                    )
                }))
    }

    /// An interrupted discovery or publication invalidates this view, not the
    /// original selection. A later explicit request must verify from scratch.
    pub(crate) fn revoke_failed_discovery(&self, recovery: &Arc<InitialTurnEnvironmentRecovery>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let eligible = state
            .default_secondary_admissions
            .as_ref()
            .filter(|admissions| admissions.turn.is_current())
            .and_then(|admissions| {
                admissions.secondaries.iter().position(|admission| {
                    admission.verified.as_ref().is_some_and(|environment| {
                        environment
                            .initial_recovery
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, recovery))
                    }) && admission.matches_initial_rejection(&state)
                        && self.can_retry_worker_discovery(&state, &admissions.turn, admission)
                })
            });
        if eligible.is_some() {
            recovery.retired_for_retry.store(true, Ordering::Release);
        }
        recovery.revoke();
        if let Some(index) = eligible {
            let admission = &mut state
                .default_secondary_admissions
                .as_mut()
                .expect("matched admissions")
                .secondaries[index];
            admission.clear_verified_view();
        }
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
        admission.clear_verified_view();
    }

    /// Verifies a quarantined default secondary for the next model step, not the caller's step.
    pub(crate) async fn verify_requested_default_secondary(
        &self,
        config: &Arc<Config>,
        rejection: &TurnEnvironmentSelection,
        turn_id: &str,
        cancelled: &CancellationToken,
    ) -> Result<OnDemandGrantGuard, OnDemandFailure> {
        let deadline = Instant::now() + ON_DEMAND_SECONDARY_DISCOVERY_BUDGET;
        let (turn, original) =
            {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                self.retry_rolled_back_grant(&mut state, rejection, turn_id);
                let admissions = state.default_secondary_admissions.as_ref().ok_or(
                    OnDemandFailure::Ineligible("This turn has no deferred workers."),
                )?;
                if !admissions.turn.is_current() {
                    return Err(OnDemandFailure::Ineligible("The account changed."));
                }
                let original = admissions.requested_secondary(&state, rejection)?;
                (Arc::clone(&admissions.turn), Arc::clone(original))
            };
        // Never follow a second upsert while queued behind another verification.
        let requested_registration = original.verified_worker.get().and_then(|_| {
            self.environment_manager
                .get_environment(&rejection.environment_id)
        });
        // Concurrent requests for the same selection share one verification and installation.
        let _guard = tokio::select! {
            _ = cancelled.cancelled() => return Err(OnDemandFailure::Incomplete),
            _ = tokio::time::sleep_until(deadline) => return Err(OnDemandFailure::Incomplete),
            guard = original.on_demand.lock() => guard,
        };
        let mut admission = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.retry_rolled_back_grant(&mut state, rejection, turn_id);
            let index = state
                .default_secondary_admissions
                .as_ref()
                .and_then(|admissions| {
                    (Arc::ptr_eq(&admissions.turn, &turn) && turn.is_current())
                        .then_some(admissions)?;
                    admissions.secondaries.iter().position(|admission| {
                        admission.initial_recovery.as_ref().is_some_and(|attempt| {
                            Arc::ptr_eq(&attempt.original, &original)
                                && admission.matches_initial_rejection(&state)
                        })
                    })
                });
            if let Some(index) = index
                && let Some(current) = requested_registration.as_ref()
            {
                let admission = &state
                    .default_secondary_admissions
                    .as_ref()
                    .expect("matched admissions")
                    .secondaries[index];
                if !Arc::ptr_eq(current, &admission.registration) {
                    if !original.can_reverify_worker(&state, &turn, &admission.selection, current) {
                        return Err(OnDemandFailure::RegistrationChanged);
                    }
                    let admission = &mut state
                        .default_secondary_admissions
                        .as_mut()
                        .expect("matched admissions")
                        .secondaries[index];
                    self.environment_manager
                        .with_current_registration(&rejection.environment_id, current, || {
                            admission
                                .initial_recovery
                                .as_ref()
                                .expect("matched recovery")
                                .revoked
                                .cancel();
                            admission.clear_verified_view();
                            admission.registration = Arc::clone(current);
                        })
                        .ok_or(OnDemandFailure::RegistrationChanged)?;
                }
            }
            index.map(|index| {
                state
                    .default_secondary_admissions
                    .as_ref()
                    .expect("matched admissions")
                    .secondaries[index]
                    .clone()
            })
        };
        if admission.is_none() {
            let registration = tokio::select! {
                _ = cancelled.cancelled() => return Err(OnDemandFailure::Incomplete),
                _ = original.revoked.cancelled() => return Err(OnDemandFailure::Incomplete),
                _ = tokio::time::sleep_until(deadline) => return Err(OnDemandFailure::Incomplete),
                registration = original.registration.wait() => registration,
            };
            // An unfulfilled first-registration watch waits; None means the
            // capture was cancelled or its original registration was dropped.
            let registration = registration.ok_or(OnDemandFailure::RegistrationChanged)?;
            if !registration.is_remote() {
                return Err(OnDemandFailure::Incomplete);
            }
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let pending = state
                .default_secondary_admissions
                .as_ref()
                .and_then(|admissions| {
                    (Arc::ptr_eq(&admissions.turn, &turn) && turn.is_current())
                        .then_some(admissions)?;
                    admissions.pending.iter().position(|pending| {
                        Arc::ptr_eq(&pending.original, &original)
                            && !pending.authority.is_cancelled()
                            && matches_initial_rejection(&state, &pending.selection, &original)
                    })
                });
            let Some(index) = pending else {
                return Err(OnDemandFailure::Incomplete);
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
        let admission = admission.ok_or(OnDemandFailure::Incomplete)?;
        if !self.is_current_registration(&admission) {
            return Err(OnDemandFailure::RegistrationChanged);
        }
        if cancelled.is_cancelled() {
            return Err(OnDemandFailure::Incomplete);
        }
        if admission
            .verified
            .as_ref()
            .is_some_and(|environment| environment.environment().check_connected_view().is_ok())
        {
            return admission
                .on_demand_grant
                .as_ref()
                .and_then(OnDemandGrant::acquire)
                .ok_or(OnDemandFailure::Incomplete);
        }
        let attempt = admission
            .initial_recovery
            .as_ref()
            .expect("initial recovery");
        let successor = original.background.is_some()
            && original
                .registration
                .get()
                .is_none_or(|initial| !Arc::ptr_eq(&initial, &admission.registration));
        if successor
            && !requested_registration
                .as_ref()
                .is_some_and(|requested| Arc::ptr_eq(requested, &admission.registration))
        {
            return Err(OnDemandFailure::RegistrationChanged);
        }
        let verified = if original.background.is_some() && !successor {
            original
                .verify_on_demand(config, &admission.selection, cancelled, deadline)
                .await
        } else {
            let revoked = if successor {
                attempt.authority.child_token()
            } else {
                attempt.revoked.clone()
            };
            let verified = secondary_verifier::with_on_demand_permit(
                cancelled,
                &attempt.authority,
                deadline,
                async {
                    if successor {
                        admission
                            .registration
                            .prepare_requested_worker()
                            .await
                            .ok()?;
                    } else {
                        admission.registration.wait_until_ready().await.ok()?;
                    }
                    if !turn.is_current() || !self.is_current_registration(&admission) {
                        return None;
                    }
                    let bound = if successor {
                        admission
                            .registration
                            .connected_requested_worker_view(revoked.clone())
                    } else {
                        admission
                            .registration
                            .connected_initial_default_recovery_view(revoked.clone())
                    }
                    .ok()?;
                    let mut environment = TurnEnvironment::new(
                        admission.selection.clone(),
                        EnvironmentConfigOrigin::Thread,
                        Arc::new(bound),
                        /*shell*/ None,
                    );
                    match verify_secondary_instructions(config, &mut environment).await {
                        Ok(()) => Some(Ok(environment)),
                        Err(SecondaryVerificationFailure::InstructionIo(error)) => Some(Err(error)),
                        Err(SecondaryVerificationFailure::Unavailable) => None,
                    }
                },
            )
            .await
            .flatten();
            match verified {
                Some(Ok(environment)) => Some(Ok((environment, revoked))),
                Some(Err(error))
                    if !cancelled.is_cancelled()
                        && self.is_current_registration(&admission)
                        && !attempt.authority.is_cancelled() =>
                {
                    Some(Err(error))
                }
                _ => None,
            }
        };
        let incomplete = || {
            if self.is_current_registration(&admission) {
                OnDemandFailure::Incomplete
            } else {
                OnDemandFailure::RegistrationChanged
            }
        };
        let (mut environment, revoked) = verified
            .ok_or_else(incomplete)?
            .map_err(OnDemandFailure::InstructionIo)?;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let index = state
            .default_secondary_admissions
            .as_ref()
            .and_then(|admissions| {
                (Arc::ptr_eq(&admissions.turn, &turn) && turn.is_current())
                    .then_some(admissions)?;
                admissions.secondaries.iter().position(|current| {
                    current.initial_recovery.as_ref().is_some_and(|attempt| {
                        Arc::ptr_eq(&attempt.original, &original)
                            && current.matches_initial_rejection(&state)
                            && Arc::ptr_eq(&current.registration, &admission.registration)
                            && (!successor
                                || original.can_reverify_worker(
                                    &state,
                                    &turn,
                                    &current.selection,
                                    &current.registration,
                                ))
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
            return Err(incomplete());
        };
        environment.initial_recovery = Some(Arc::new(InitialTurnEnvironmentRecovery {
            turn,
            authority: attempt.authority.clone(),
            rejection: original.rejection.clone(),
            revoked: revoked.clone(),
            requires_empty_mcp: !original.permits_execution(),
            retired_for_retry: AtomicBool::new(false),
            reuse_unrelated_mcp_pending: AtomicBool::new(true),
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
        let guard = OnDemandGrant::acquire(&grant).ok_or(OnDemandFailure::Incomplete)?;
        admission.on_demand_grant = Some(grant);
        Ok(guard)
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
                .filter(|current| {
                    Arc::ptr_eq(&current.turn, &admissions.turn) && current.turn.is_current()
                })
                .map(|_| Self::snapshot_state(&state).refresh_readiness())
        };
        let Some(raw) = raw else {
            return self.resolve_snapshot(denied).await;
        };
        let deadline = Instant::now() + REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
        let turn = &admissions.turn;
        futures::stream::iter(admissions.secondaries.iter_mut())
            .for_each_concurrent(16, |admission| {
                let raw = &raw;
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
                            // A prefetch neither grants execution nor opts the
                            // worker into MCP discovery for unrelated turns.
                            // The targeted call must check current instructions.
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
                                turn: Arc::clone(turn),
                                authority: attempt.authority.clone(),
                                rejection: attempt.original.rejection.clone(),
                                revoked: attempt.revoked.clone(),
                                requires_empty_mcp: false,
                                retired_for_retry: AtomicBool::new(false),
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
                    let Ok(Ok(())) = tokio::time::timeout_at(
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
                        && current.turn.is_current()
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
            let same_owner = admissions.turn.is_current();
            snapshot.inherited_default_secondaries.extend(
                admissions
                    .pending
                    .iter()
                    .filter(|pending| {
                        same_owner
                            && !pending.authority.is_cancelled()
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
                    && same_owner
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
                                && same_owner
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
                    owner_config_result: if matches!(
                        environment.selection.config,
                        EnvironmentConfigState::Pending
                    ) {
                        environment.owner_config_result.clone().or_else(|| {
                            environment
                                .pending_completion
                                .as_ref()
                                .map(pending_configuration)
                        })
                    } else {
                        None
                    },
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

/// Model-visible status. An admitted environment stays selected during a transport outage.
#[derive(Clone, Copy, Debug, serde::Deserialize, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EnvironmentStatus {
    Starting,
    Available,
    Failed,
    Reconnecting,
    Offline,
}

impl EnvironmentStatus {
    pub(crate) fn attached(environment: &Environment) -> Self {
        match environment
            .subscribe_connection_state()
            .map(|state| *state.borrow())
        {
            None | Some(EnvironmentConnectionState::Connected) => Self::Available,
            Some(EnvironmentConnectionState::Recovering) => Self::Reconnecting,
            Some(EnvironmentConnectionState::Disconnected) => Self::Offline,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Available => "ready",
            Self::Failed => "failed",
            Self::Reconnecting => "reconnecting",
            Self::Offline => "offline",
        }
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

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ResolveEnvError {
    #[error("No execution environment is selected for this turn.")]
    NoSelection,
    #[error("environment_id is required when multiple environments are selected.")]
    TargetRequired,
    #[error("unknown turn environment id `{0}`")]
    NotSelected(String),
    #[error("Selected environment `{0}` is unavailable.")]
    Unavailable(String),
}

impl TurnEnvironmentState {
    /// A recovered executor is usable only on the connection that was verified.
    fn ready(&self) -> Option<&TurnEnvironment> {
        let Self::Ready(environment) = self else {
            return None;
        };
        environment
            .initial_recovery
            .as_ref()
            .is_none_or(|recovery| {
                recovery.turn.is_current()
                    && !recovery.authority.is_cancelled()
                    && environment.environment().check_connected_view().is_ok()
            })
            .then_some(environment)
    }

    pub(crate) fn selection(&self) -> &TurnEnvironmentSelection {
        match self {
            Self::Ready(environment) => &environment.selection,
            Self::Starting(environment) => &environment.selection,
            Self::Failed { selection, .. } => selection,
        }
    }

    fn initial_recovery_rejection(&self) -> Option<&TurnEnvironmentSelection> {
        let Self::Ready(environment) = self else {
            return None;
        };
        environment
            .initial_recovery
            .as_ref()
            .map(|recovery| &recovery.rejection)
    }

    /// The connection can be lost between sampling and an explicit request.
    /// Return only the original rejection; no unverified view is executable.
    pub(crate) fn rejection_for_verification(
        &self,
        environment_id: &str,
    ) -> Option<&TurnEnvironmentSelection> {
        if self.selection().environment_id != environment_id {
            return None;
        }
        match self {
            Self::Failed { selection, .. } => Some(selection),
            Self::Ready(_) if self.ready().is_none() => self.initial_recovery_rejection(),
            Self::Ready(_) | Self::Starting(_) => None,
        }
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
    // Set only when the fork's explicit history agrees with the captured workspace.
    fork_selection: bool,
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
            fork_selection: false,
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
            fork_selection: original.fork_selection,
            original,
            selection,
            authority,
            eviction_transfer: Some(transfer),
        })
    }
}

/// A lossy native path could resolve a relative link in a different directory.
fn message_file_path(path: &PathUri) -> Option<LegacyAppPathString> {
    let native = LegacyAppPathString::from(path.clone());
    (native.to_inferred_path_uri().as_ref() == Some(path)).then_some(native)
}

/// Only the parent's exact, redundant concrete entries may differ. Keep the
/// recorded child unchanged, including entry order and missing-path behavior.
pub(crate) fn repeats_concrete_permissions(
    mut parent: PermissionProfile,
    child: &PermissionProfile,
) -> bool {
    use codex_protocol::models::ManagedFileSystemPermissions;
    use codex_protocol::permissions::FileSystemSpecialPath;

    let PermissionProfile::Managed {
        file_system: ManagedFileSystemPermissions::Restricted { entries, .. },
        ..
    } = &mut parent
    else {
        return false;
    };
    if entries.iter().any(|entry| {
        entry.access == FileSystemAccessMode::Deny
            || !matches!(
                entry.path,
                FileSystemPath::Path { .. }
                    | FileSystemPath::Special {
                        value: FileSystemSpecialPath::Root
                            | FileSystemSpecialPath::Tmpdir
                            | FileSystemSpecialPath::SlashTmp
                    }
            )
    }) {
        return false;
    }
    let PermissionProfile::Managed {
        file_system: ManagedFileSystemPermissions::Restricted { entries: saved, .. },
        ..
    } = child
    else {
        return false;
    };
    if entries.len() <= saved.len() {
        return false;
    }

    // Older children can already repeat read-only metadata paths. Retain
    // their full ordered list; skip only extra copies in the parent.
    let mut seen = HashMap::new();
    for entry in std::mem::take(entries) {
        if let Some(previous) = seen.insert(entry.path.clone(), entry.clone()) {
            if entry != previous || !matches!(entry.path, FileSystemPath::Path { .. }) {
                return false;
            }
            if saved.get(entries.len()) != Some(&entry) {
                continue;
            }
        }
        entries.push(entry);
    }
    parent == *child
}

/// Match the symbolic workspace defaults, not just the materialized directories
/// on the coordinator. A worker can have different workspace roots.
pub(crate) fn has_workspace_defaults(owner: &PermissionProfileSnapshot) -> bool {
    use codex_protocol::permissions::NetworkSandboxPolicy;

    if owner.active_permission_profile().is_some() || !owner.profile_workspace_roots().is_empty() {
        return false;
    }
    let mut policy = owner.permission_profile().file_system_sandbox_policy();
    policy.entries.retain(|entry| {
        !matches!(
            (&entry.path, entry.access),
            (
                FileSystemPath::Path { .. },
                FileSystemAccessMode::Read | FileSystemAccessMode::Write
            )
        )
    });
    PermissionProfile::from_runtime_permissions(&policy, NetworkSandboxPolicy::Restricted)
        == PermissionProfile::workspace_write()
}

/// Restrict a recorded built-in workspace child to the worker roots granted
/// by both snapshots. Keep read-only rules from either input, even under /tmp.
fn retained_workspace_worker(
    owner: &PermissionProfileSnapshot,
    retained: &PermissionProfileSnapshot,
    roots: &[PathUri],
) -> Option<PermissionProfileSnapshot> {
    let active = retained.active_permission_profile()?;
    if roots.is_empty()
        || active.id != BUILT_IN_PERMISSION_PROFILE_WORKSPACE
        || active.extends.is_some()
        || !retained.profile_workspace_roots().is_empty()
        || !has_workspace_defaults(owner)
    {
        return None;
    }
    let workspace =
        PermissionProfile::workspace_write().materialize_project_roots_with_path_uris(roots);
    let mut policy = workspace.file_system_sandbox_policy();
    for snapshot in [owner, retained] {
        let other = snapshot
            .permission_profile()
            .clone()
            .materialize_project_roots_with_path_uris(roots)
            .file_system_sandbox_policy();
        if other.kind != policy.kind
            || other.glob_scan_max_depth != policy.glob_scan_max_depth
            || policy
                .entries
                .iter()
                .any(|entry| !other.entries.contains(entry))
            || other
                .entries
                .iter()
                .any(|entry| entry.access == FileSystemAccessMode::Deny)
        {
            return None;
        }
    }
    for snapshot in [owner, retained] {
        for entry in snapshot
            .permission_profile()
            .file_system_sandbox_policy()
            .entries
        {
            if entry.access == FileSystemAccessMode::Read
                && matches!(entry.path, FileSystemPath::Path { .. })
                && !policy.entries.contains(&entry)
            {
                policy.entries.push(entry);
            }
        }
    }
    Some(PermissionProfileSnapshot::active(
        PermissionProfile::from_runtime_permissions(&policy, workspace.network_sandbox_policy()),
        active,
    ))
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
    pub(crate) fn registered_ids(&self) -> impl Iterator<Item = RegisteredEnvironmentId> + '_ {
        self.environments
            .iter()
            .map(|state| RegisteredEnvironmentId::new(&state.selection().environment_id))
    }

    /// Resolve aliases in captured selection order, including starting and failed executors.
    pub async fn environment_ids(
        &self,
        mapping: &SessionModelIdMapping,
    ) -> CodexResult<Vec<EnvironmentIdPair>> {
        let mut ids = Vec::with_capacity(self.environments.len());
        for registered in self.registered_ids() {
            let id = mapping.get_or_assign(registered).await.map_err(|error| {
                CodexErr::Fatal(format!("failed to assign environment ID: {error:#}"))
            })?;
            ids.push(id);
        }
        Ok(ids)
    }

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
                let roots = &inherited.selection.workspace_roots;
                if live.active_permission_profile().is_none()
                    && retained.active_permission_profile().is_some()
                {
                    if config.permission_profile != *live
                        || inherited.worker_permission_profile.is_some()
                    {
                        return false;
                    }
                    let Some(restricted) = retained_workspace_worker(live, retained, roots) else {
                        return false;
                    };
                    inherited.worker_permission_profile = Some(restricted);
                    config.permission_profile = retained.clone();
                    return true;
                }
                let current = live
                    .permission_profile()
                    .clone()
                    .materialize_project_roots_with_path_uris(roots);
                let recorded = retained
                    .permission_profile()
                    .clone()
                    .materialize_project_roots_with_path_uris(roots);
                let same_worker_permissions = current == recorded
                    || (live.active_permission_profile().is_none()
                        && retained.active_permission_profile().is_none()
                        && inherited.worker_permission_profile.is_none()
                        && repeats_concrete_permissions(current, &recorded));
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

    /// An independent fork starts with live child verifiers, but must save the
    /// parent's explicit worker requests so a cold resume can verify them again.
    pub(crate) fn retain_fork_selections(&mut self, requests: &[TurnEnvironmentRequest]) {
        let Some((primary, workers)) = requests.split_first() else {
            return;
        };
        if primary.environment_id != codex_exec_server::LOCAL_ENVIRONMENT_ID
            || primary.config != EnvironmentConfigState::FromThread
        {
            return;
        }
        for inherited in &mut self.inherited_default_secondaries {
            let original = &inherited.original;
            let mut request = original.rejection.clone().into_request();
            request.config = EnvironmentConfigState::FromThread;
            inherited.fork_selection =
                Self::can_retain_fork_selection(inherited) && workers.contains(&request);
        }
    }

    fn can_retain_fork_selection(inherited: &InheritedDefaultSecondary) -> bool {
        let original = &inherited.original;
        inherited.eviction_transfer.is_none()
            && !inherited.authority.is_cancelled()
            && !original.revoked.is_cancelled()
            && (original.fork_selection
                || (original.owns_registration_capture
                    && original.inherited_config.is_none()
                    && original.eviction_authority.is_none()
                    && original.worker_permission_profile.is_none()))
            && inherited.worker_permission_profile.is_none()
            && original.registration_is_current_or_pending()
            && inherited.selection.has_same_workspace(&original.rejection)
            && original.rejection.selected_capability_roots == Default::default()
    }

    /// The implicit marker lets a cold root retry every startup rejection. Do not
    /// copy it if even one rejection lacks a current, captured registry verifier.
    pub(crate) fn retain_implicit_fork_selections(
        &mut self,
        current: &[TurnEnvironmentSelection],
    ) -> bool {
        let Some((primary, workers)) = current.split_first() else {
            return false;
        };
        if primary.environment_id != codex_exec_server::LOCAL_ENVIRONMENT_ID
            || primary.config != EnvironmentConfigState::FromThread
        {
            return false;
        }
        let mut ids = HashSet::from([&primary.environment_id]);
        let mut retained = Vec::new();
        for worker in workers {
            if !ids.insert(&worker.environment_id) {
                return false;
            }
            if worker.config == EnvironmentConfigState::FromThread {
                continue;
            }
            if worker.config != EnvironmentConfigState::StartupUnavailable {
                return false;
            }
            let Some(index) = self
                .inherited_default_secondaries
                .iter()
                .position(|inherited| {
                    inherited.original.rejection == *worker
                        && Self::can_retain_fork_selection(inherited)
                })
            else {
                return false;
            };
            retained.push(index);
        }
        for index in retained {
            self.inherited_default_secondaries[index].fork_selection = true;
        }
        true
    }

    /// Derives independent child verifiers bounded by the parent's captured configuration.
    pub(crate) fn child_default_secondaries(
        &self,
        manager: &Arc<EnvironmentManager>,
    ) -> Vec<DefaultSecondaryEnvironment> {
        let limit = Arc::new(Semaphore::new(16));
        // The inherited snapshot may retain a startup handle that has since resolved.
        // Poll the captured handle without waiting or borrowing a worker grant.
        let resolved = self.refresh_readiness();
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
                    let primary = resolved.primary()?;
                    if primary.attachment.detached.is_cancelled()
                        || !manager
                            .get_environment(&primary.selection.environment_id)
                            .is_some_and(|current| {
                                Arc::ptr_eq(&current, &primary.attachment.environment)
                            })
                    {
                        return None;
                    }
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
                child.fork_selection = inherited.fork_selection;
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
        EnvironmentCapabilityRoots::collect(
            self.environments
                .iter()
                .map(|environment| &environment.selection().selected_capability_roots),
        )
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

    /// Only an explicit revocation back to the same startup rejection permits
    /// removing instructions. A missing connection or changed selection does not.
    pub(crate) fn revoked_secondary_ids(&self, next: &Self) -> Vec<&str> {
        self.environments
            .iter()
            .zip(&next.environments)
            .filter_map(|(before, after)| {
                let (
                    TurnEnvironmentState::Ready(worker),
                    TurnEnvironmentState::Failed { selection, .. },
                ) = (before, after)
                else {
                    return None;
                };
                let recovery = worker.initial_recovery.as_ref()?;
                (recovery.revoked.is_cancelled() && &recovery.rejection == selection)
                    .then_some(worker.selection.environment_id.as_str())
            })
            .collect()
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
        self.environments
            .iter()
            .filter_map(TurnEnvironmentState::ready)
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

    /// Unavailable selections reserve their IDs so discovery cannot substitute a registry handle.
    pub(crate) fn captured_environments(&self) -> HashMap<String, Option<Arc<Environment>>> {
        self.environments
            .iter()
            .map(|state| {
                let handle = state.ready().map(|env| Arc::clone(env.environment()));
                (state.selection().environment_id.clone(), handle)
            })
            .collect()
    }

    pub(crate) fn primary(&self) -> Option<&TurnEnvironment> {
        self.environments.first()?.ready()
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

    /// Select by identity before checking readiness. Never consult the live registry here.
    pub(crate) fn resolve_env(
        &self,
        target: Option<&str>,
    ) -> Result<&TurnEnvironment, ResolveEnvError> {
        let state = match (target, self.environments.as_slice()) {
            (Some(id), selections) => selections
                .iter()
                .find(|state| state.selection().environment_id == id)
                .ok_or_else(|| ResolveEnvError::NotSelected(id.to_owned()))?,
            (None, []) => return Err(ResolveEnvError::NoSelection),
            (None, [only]) => only,
            (None, _) => return Err(ResolveEnvError::TargetRequired),
        };
        state
            .ready()
            .ok_or_else(|| ResolveEnvError::Unavailable(state.selection().environment_id.clone()))
    }

    /// Resolve file links against the environment that produced this message.
    /// The live selection may already have changed by the time the item completes.
    pub(crate) fn message_file_environment(&self) -> Option<MessageFileEnvironment> {
        let environment = self.resolve_env(/*target*/ None).ok()?;
        if !environment.environment().is_remote() {
            return None;
        }
        let cwd = message_file_path(environment.cwd())?;
        let workspace_roots = match environment.workspace_roots() {
            [] => vec![cwd.clone()],
            roots => roots.iter().filter_map(message_file_path).collect(),
        };
        if workspace_roots.is_empty() {
            return None;
        }
        Some(MessageFileEnvironment {
            environment_id: environment.selection.environment_id.clone(),
            cwd: Some(cwd),
            workspace_roots,
        })
    }

    pub(crate) fn default_workspace_root_uris(&self) -> &[PathUri] {
        match self.environments.as_slice() {
            [only] => &only.selection().workspace_roots,
            _ => &[],
        }
    }

    pub(crate) fn permission_profile_or_else(
        &self,
        fallback: impl FnOnce() -> PermissionProfile,
    ) -> PermissionProfile {
        self.resolve_env(/*target*/ None).map_or_else(
            |_| fallback(),
            TurnEnvironment::permission_profile_with_workspace_roots,
        )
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
    pub(crate) fn default_environment(&self) -> Option<Arc<codex_exec_server::Environment>> {
        self.resolve_env(/*target*/ None)
            .ok()
            .map(|environment| Arc::clone(environment.environment()))
    }

    pub(crate) fn to_selections(&self) -> Vec<TurnEnvironmentSelection> {
        // TODO(anp): Keep unavailable selections so a delegated turn can't gain a default.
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

    /// Select from the captured bindings, never the global executor registry.
    pub(crate) fn select_for_child(&self, ids: &[String]) -> Result<Self, String> {
        let mut seen = HashSet::new();
        let ready = self.refresh_readiness();
        let mut environments = Vec::with_capacity(ids.len());
        for id in ids {
            if !seen.insert(id) {
                return Err(format!("duplicate environment id `{id}`"));
            }
            let environment = ready.resolve_env(Some(id)).map_err(|err| err.to_string())?;
            environments.push(TurnEnvironmentState::Ready(environment.clone()));
        }
        // A worker made primary cannot rely on default-secondary recovery.
        let inherited_default_secondaries = self
            .inherited_default_secondaries
            .iter()
            .filter(|inherited| {
                ids.iter()
                    .skip(1)
                    .any(|id| id == &inherited.selection.environment_id)
            })
            .cloned()
            .collect();
        Ok(Self {
            environments,
            inherited_default_secondaries,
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
        self.resolve_env(/*target*/ None)
            .ok()
            .filter(|env| !env.environment().is_remote())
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
#[path = "environment_selection_tests.rs"]
mod tests;
