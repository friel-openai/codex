use super::AbortOnDropHandle;
use super::Arc;
use super::CancellationToken;
use super::Config;
use super::Duration;
use super::Environment;
use super::EnvironmentConfigOrigin;
use super::EnvironmentConfigState;
use super::EnvironmentManager;
use super::InitialDefaultSecondary;
use super::InitialSecondaryRegistration;
use super::Instant;
use super::Mutex;
use super::Notify;
use super::OPTIONAL_SECONDARY_VERIFICATION_LIMIT;
use super::PoisonError;
use super::REMOTE_AGENTS_MD_DISCOVERY_BUDGET;
use super::SecondaryVerificationFailure;
use super::Semaphore;
use super::TurnEnvironment;
use super::TurnEnvironmentSelection;
use super::Weak;
use super::verify_secondary_instructions;
use std::future::Future;
use std::sync::LazyLock;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tokio::sync::OwnedSemaphorePermit;

static ON_DEMAND_VERIFICATION_LIMIT: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(16)));

/// Retains both permits while reading an optional target's configuration.
pub(crate) async fn read_optional_mcp_retaining_permit(
    environment: Arc<Environment>,
    cwd: codex_utils_path_uri::PathUri,
    cancelled: &CancellationToken,
    deadline: Instant,
) -> Option<Vec<(String, codex_config::McpServerConfig)>> {
    let slot = environment.selected_mcp_read_slot();
    retained_bounded_read(
        slot,
        Arc::clone(&ON_DEMAND_VERIFICATION_LIMIT),
        cancelled,
        deadline,
        async move {
            environment
                .discover_selected_optional_mcp_servers(cwd)
                .await
                .ok()
        },
    )
    .await
    .flatten()
}

#[cfg(test)]
async fn retained_config_read(
    slot: Arc<Semaphore>,
    limit: Arc<Semaphore>,
    cancelled: &CancellationToken,
    deadline: Instant,
    work: impl Future<Output = bool> + Send + 'static,
) -> bool {
    retained_bounded_read(slot, limit, cancelled, deadline, work)
        .await
        .unwrap_or(false)
}

async fn retained_bounded_read<T: Send + 'static>(
    slot: Arc<Semaphore>,
    limit: Arc<Semaphore>,
    cancelled: &CancellationToken,
    deadline: Instant,
    work: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    if cancelled.is_cancelled() {
        return None;
    }
    let registration_permit = tokio::select! {
        biased;
        _ = cancelled.cancelled() => return None,
        _ = tokio::time::sleep_until(deadline) => return None,
        permit = slot.acquire_owned() => match permit {
            Ok(permit) => permit,
            Err(_) => return None,
        },
    };
    let global_permit = loop {
        if let Some(permit) = try_config_read_permit(&limit) {
            break permit;
        }
        // Do not queue a two-permit acquisition: Tokio's FIFO semaphore would let it
        // block unrelated one-permit verification while the reserved permit is free.
        tokio::select! {
            biased;
            _ = cancelled.cancelled() => return None,
            _ = tokio::time::sleep_until(deadline) => return None,
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    };
    if cancelled.is_cancelled() || Instant::now() >= deadline {
        return None;
    }
    let task = tokio::spawn(async move {
        let _registration_permit = registration_permit;
        let _global_permit = global_permit;
        work.await
    });
    tokio::select! {
        _ = cancelled.cancelled() => None,
        _ = tokio::time::sleep_until(deadline) => None,
        result = task => result.ok(),
    }
}

fn try_config_read_permit(limit: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    // Two permits must be available, but only one stays held by the RPC.
    let mut pair = Arc::clone(limit).try_acquire_many_owned(2).ok()?;
    pair.split(1)
}

/// Holds a requested-verification permit until its work completes or is cancelled.
pub(super) async fn with_on_demand_permit<T>(
    cancelled: &CancellationToken,
    authority: &CancellationToken,
    deadline: Instant,
    work: impl Future<Output = T>,
) -> Option<T> {
    with_limit(
        Arc::clone(&ON_DEMAND_VERIFICATION_LIMIT),
        cancelled,
        authority,
        deadline,
        work,
    )
    .await
}

async fn with_limit<T>(
    limit: Arc<Semaphore>,
    cancelled: &CancellationToken,
    authority: &CancellationToken,
    deadline: Instant,
    work: impl Future<Output = T>,
) -> Option<T> {
    let _permit = tokio::select! {
        biased;
        _ = cancelled.cancelled() => return None,
        _ = authority.cancelled() => return None,
        _ = tokio::time::sleep_until(deadline) => return None,
        permit = limit.acquire_owned() => permit.ok()?,
    };
    tokio::select! {
        biased;
        _ = cancelled.cancelled() => None,
        _ = authority.cancelled() => None,
        _ = tokio::time::sleep_until(deadline) => None,
        result = work => Some(result),
    }
}

type PrioritySlot = Arc<Mutex<Option<Arc<PriorityDemand>>>>;

/// A requested verification holds a separate global permit until its attempt stops.
struct PriorityDemand {
    cancelled: CancellationToken,
    // A subsequent prefetch may finish before the woken requester is polled again.
    result: Mutex<Option<Result<VerifiedSecondary, SecondaryVerificationFailure>>>,
    _permit: OwnedSemaphorePermit,
}

/// Dropping the requester removes queued work and cancels any in-flight attempt.
struct PriorityRequest {
    demand: Arc<PriorityDemand>,
    slot: PrioritySlot,
}

impl PriorityRequest {
    fn new(slot: PrioritySlot, permit: OwnedSemaphorePermit) -> Self {
        let demand = Arc::new(PriorityDemand {
            cancelled: CancellationToken::new(),
            result: Mutex::new(None),
            _permit: permit,
        });
        if let Some(previous) = slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(Arc::clone(&demand))
        {
            previous.cancelled.cancel();
        }
        Self { demand, slot }
    }
}

impl Drop for PriorityRequest {
    fn drop(&mut self) {
        self.demand.cancelled.cancel();
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if slot
            .as_ref()
            .is_some_and(|queued| Arc::ptr_eq(queued, &self.demand))
        {
            slot.take();
        }
    }
}

/// Optional read-only verification can prepare a later turn, but cannot change an active turn.
pub(super) struct BackgroundSecondaryVerification {
    pub(super) limit: Arc<Semaphore>,
    pub(super) manager: Weak<EnvironmentManager>,
    pub(super) pending: Mutex<Option<SecondaryVerification>>,
}

/// The latest completed instruction check for one attachment.
pub(super) struct VerifiedSecondary {
    pub(super) environment: TurnEnvironment,
    // Capture before waiting for permits so an older queued check cannot qualify for a new turn.
    pub(super) started: Instant,
    pub(super) completed: Instant,
    pub(super) revoked: CancellationToken,
}

fn started_after_turn(started: Instant, not_before: Option<Instant>) -> bool {
    not_before.is_none_or(|not_before| started > not_before)
}

/// One background verifier for a selected workspace, configuration and registration.
pub(super) struct SecondaryVerification {
    pub(super) config: Arc<Config>,
    pub(super) selection: TurnEnvironmentSelection,
    pub(super) revoked: CancellationToken,
    pub(super) result: Arc<Mutex<Option<VerifiedSecondary>>>,
    pub(super) refresh: Arc<Notify>,
    urgent: Arc<Notify>,
    priority: PrioritySlot,
    updated: Arc<Notify>,
    pub(super) _task: AbortOnDropHandle<()>,
}

impl Drop for SecondaryVerification {
    fn drop(&mut self) {
        self.revoked.cancel();
        self.updated.notify_waiters();
    }
}

impl InitialDefaultSecondary {
    pub(crate) fn revoke(&self) {
        self.stop_session_verifier();
        if let Some(authority) = &self.eviction_authority {
            authority.cancel();
        }
        self.inherited_authority
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancel();
    }

    /// An eviction transfers policy authority, but always stops this session's verifier.
    pub(crate) fn shutdown(&self) {
        self.stop_session_verifier();
        if self.eviction_transfers.load(Ordering::Acquire) == 0 {
            if let Some(authority) = &self.eviction_authority {
                authority.cancel();
            }
            self.inherited_authority
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .cancel();
        }
    }

    fn stop_session_verifier(&self) {
        self.revoked.cancel();
        if self.owns_registration_capture
            && let InitialSecondaryRegistration::First(capture) = &self.registration
        {
            capture.cancel();
        }
    }

    pub(super) fn take_verified_or_start(
        &self,
        config: &Arc<Config>,
        selection: &TurnEnvironmentSelection,
        not_before: Option<Instant>,
    ) -> Option<(TurnEnvironment, CancellationToken)> {
        self.take_verification(config, selection, not_before, /*requested*/ None)
    }

    fn take_verification(
        &self,
        config: &Arc<Config>,
        selection: &TurnEnvironmentSelection,
        not_before: Option<Instant>,
        requested: Option<(&PrioritySlot, VerifiedSecondary)>,
    ) -> Option<(TurnEnvironment, CancellationToken)> {
        let background = self.background.as_ref()?;
        let mut execution_selection = selection.clone();
        if let Some(profile) = &self.worker_permission_profile {
            let EnvironmentConfigState::Ready(config) = &mut execution_selection.config else {
                return None;
            };
            config.permission_profile = profile.clone();
        }
        let selection = &execution_selection;
        let mut pending = background
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(verification) = pending.as_ref() {
            if !verification.revoked.is_cancelled()
                && &verification.selection == selection
                && verification.config.active_project.is_untrusted()
                    == config.active_project.is_untrusted()
                && verification.config.project_doc_max_bytes == config.project_doc_max_bytes
                && verification.config.project_doc_fallback_filenames
                    == config.project_doc_fallback_filenames
                && verification.config.config_layer_stack == config.config_layer_stack
            {
                let cached = match requested {
                    Some((slot, verified)) if Arc::ptr_eq(slot, &verification.priority) => {
                        Some(verified)
                    }
                    Some(_) => return None,
                    None => verification
                        .result
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take(),
                };
                if let Some(cached) = cached {
                    verification.refresh.notify_one();
                    if !cached.revoked.is_cancelled()
                        && started_after_turn(cached.started, not_before)
                        && cached.completed.elapsed() < REMOTE_AGENTS_MD_DISCOVERY_BUDGET
                        && self.registration.get().is_some_and(|registration| {
                            background
                                .manager
                                .upgrade()
                                .and_then(|manager| {
                                    manager.get_environment(&selection.environment_id)
                                })
                                .is_some_and(|current| Arc::ptr_eq(&current, &registration))
                        })
                        && cached
                            .environment
                            .environment()
                            .check_connected_view()
                            .is_ok()
                    {
                        return Some((cached.environment, cached.revoked));
                    }
                    cached.revoked.cancel();
                }
                return None;
            }
        }
        // A response from a retired verifier must not start or revoke its successor.
        if requested.is_some() {
            return None;
        }
        drop(pending.take());
        if self.revoked.is_cancelled() {
            return None;
        }
        let revoked = self.revoked.child_token();
        let result = Arc::new(Mutex::new(None));
        let refresh = Arc::new(Notify::new());
        let urgent = Arc::new(Notify::new());
        let priority = Arc::new(Mutex::new(None));
        let updated = Arc::new(Notify::new());
        let verifier = SecondaryVerifier {
            config: Arc::clone(config),
            selection: selection.clone(),
            registration: self.registration.clone(),
            manager: background.manager.clone(),
            limit: Arc::clone(&background.limit),
            revoked: revoked.clone(),
            result: Arc::clone(&result),
            refresh: Arc::clone(&refresh),
            urgent: Arc::clone(&urgent),
            priority: Arc::clone(&priority),
            updated: Arc::clone(&updated),
        };
        let task = AbortOnDropHandle::new(tokio::spawn(verifier.run()));
        *pending = Some(SecondaryVerification {
            config: Arc::clone(config),
            selection: selection.clone(),
            revoked,
            result,
            refresh,
            urgent,
            priority,
            updated,
            _task: task,
        });
        None
    }

    /// Requests a new verification for this executor, bypassing the optional-work queue.
    pub(super) async fn verify_on_demand(
        &self,
        config: &Arc<Config>,
        selection: &TurnEnvironmentSelection,
        cancelled: &CancellationToken,
        deadline: Instant,
    ) -> Option<Result<(TurnEnvironment, CancellationToken), std::io::ErrorKind>> {
        let background = self.background.as_ref()?;
        if let Some((_, revoked)) = self.take_verified_or_start(config, selection, None) {
            // A cached result may predate this request and a change to AGENTS.md.
            revoked.cancel();
        }
        let (urgent, priority, updated, revoked) = {
            let pending = background
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let verification = pending.as_ref()?;
            (
                Arc::clone(&verification.urgent),
                Arc::clone(&verification.priority),
                Arc::clone(&verification.updated),
                verification.revoked.clone(),
            )
        };
        let permit = tokio::select! {
            _ = cancelled.cancelled() => return None,
            _ = self.revoked.cancelled() => return None,
            _ = revoked.cancelled() => return None,
            _ = tokio::time::sleep_until(deadline) => return None,
            permit = Arc::clone(&ON_DEMAND_VERIFICATION_LIMIT).acquire_owned() => permit.ok()?,
        };
        if revoked.is_cancelled() {
            return None;
        }
        let request = PriorityRequest::new(priority, permit);
        urgent.notify_one();
        loop {
            let notified = updated.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if cancelled.is_cancelled()
                || self.revoked.is_cancelled()
                || revoked.is_cancelled()
                || Instant::now() >= deadline
            {
                return None;
            }
            let result = request
                .demand
                .result
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(result) = result {
                return match result {
                    Ok(verified) => self
                        .take_verification(config, selection, None, Some((&request.slot, verified)))
                        .map(Ok),
                    Err(SecondaryVerificationFailure::InstructionIo(error))
                        if self.registration.get().is_some_and(|registration| {
                            background
                                .manager
                                .upgrade()
                                .and_then(|manager| {
                                    manager.get_environment(&selection.environment_id)
                                })
                                .is_some_and(|current| Arc::ptr_eq(&current, &registration))
                        }) =>
                    {
                        Some(Err(error))
                    }
                    Err(_) => None,
                };
            }
            tokio::select! {
                _ = cancelled.cancelled() => return None,
                _ = self.revoked.cancelled() => return None,
                _ = revoked.cancelled() => return None,
                _ = tokio::time::sleep_until(deadline) => return None,
                _ = &mut notified => {}
            }
        }
    }
}

/// Keeps one optional secondary's verified instructions fresh without delaying local turns.
pub(super) struct SecondaryVerifier {
    pub(super) config: Arc<Config>,
    pub(super) selection: TurnEnvironmentSelection,
    pub(super) registration: InitialSecondaryRegistration,
    pub(super) manager: Weak<EnvironmentManager>,
    pub(super) limit: Arc<Semaphore>,
    pub(super) revoked: CancellationToken,
    pub(super) result: Arc<Mutex<Option<VerifiedSecondary>>>,
    pub(super) refresh: Arc<Notify>,
    pub(super) urgent: Arc<Notify>,
    priority: PrioritySlot,
    pub(super) updated: Arc<Notify>,
}

impl SecondaryVerifier {
    fn is_current(&self, registration: &Arc<Environment>) -> bool {
        self.manager
            .upgrade()
            .and_then(|manager| manager.get_environment(&self.selection.environment_id))
            .is_some_and(|current| Arc::ptr_eq(&current, registration))
    }

    fn replace_result(&self, next: Option<VerifiedSecondary>) {
        let mut result = self.result.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = std::mem::replace(&mut *result, next);
        drop(result);
        if let Some(previous) = previous {
            previous.revoked.cancel();
        }
    }

    pub(super) async fn run(self) {
        let captured = tokio::select! {
            _ = self.revoked.cancelled() => None,
            captured = self.registration.wait() => captured,
        };
        if captured.is_none() {
            return;
        }
        drop(captured);
        let mut retry_delay = Duration::from_secs(1);
        let mut observed_pending_startup = false;
        loop {
            let Some(registration) = self.registration.get() else {
                break;
            };
            if !registration.is_remote() || !self.is_current(&registration) {
                break;
            }
            // Dropping a request cancels it before removing it from the slot.
            // Take it once so cancellation cannot turn it into optional work.
            let demand = self
                .priority
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .filter(|demand| !demand.cancelled.is_cancelled());
            // The registry owns startup retries. A missing view while startup is
            // pending is not a failed verification. Observe without dialing or
            // retaining the registration, and never delay an explicit request.
            if demand.is_none() && !registration.startup_finished() {
                drop(registration);
                if !observed_pending_startup {
                    self.updated.notify_waiters();
                    observed_pending_startup = true;
                }
                tokio::select! {
                    _ = self.revoked.cancelled() => break,
                    _ = self.urgent.notified() => {},
                    _ = tokio::time::sleep(retry_delay) => {
                        retry_delay = (retry_delay * 2).min(Duration::from_secs(5));
                    }
                }
                continue;
            }
            let started = Instant::now();
            let attempt = self.revoked.child_token();
            let mut preempted = false;
            let mut failure = SecondaryVerificationFailure::Unavailable;
            let verify = async {
                // A requested executor must not queue behind unrelated optional checks.
                let _permits = if demand.is_none() {
                    let permits = async {
                        let local = self.limit.acquire().await.ok()?;
                        let global = OPTIONAL_SECONDARY_VERIFICATION_LIMIT.acquire().await.ok()?;
                        Some((local, global))
                    };
                    tokio::select! {
                        _ = self.urgent.notified() => {
                            preempted = true;
                            return None;
                        }
                        permits = permits => Some(permits?),
                    }
                } else {
                    None
                };
                let discovery = tokio::time::timeout(REMOTE_AGENTS_MD_DISCOVERY_BUDGET, async {
                    // Only an explicit demand may recover a silent cached socket.
                    if demand.is_some() {
                        registration.prepare_requested_worker().await.ok()?;
                    }
                    if !self.is_current(&registration) {
                        return None;
                    }
                    let bound = if demand.is_some() {
                        registration.connected_requested_worker_view(attempt.clone())
                    } else {
                        registration.connected_registry_view(attempt.clone())
                    }
                    .ok()?;
                    let mut environment = TurnEnvironment::new(
                        self.selection.clone(),
                        EnvironmentConfigOrigin::Thread,
                        Arc::new(bound),
                        /*shell*/ None,
                    );
                    if let Err(error) =
                        verify_secondary_instructions(&self.config, &mut environment).await
                    {
                        failure = error;
                        return None;
                    }
                    (self.is_current(&registration)
                        && environment.environment().check_connected_view().is_ok())
                    .then_some(environment)
                });
                if let Some(demand) = &demand {
                    tokio::select! {
                        biased;
                        _ = demand.cancelled.cancelled() => None,
                        result = discovery => result.ok().flatten(),
                    }
                } else {
                    // An optional read can outlast the entire explicit request.
                    // Drop it and its permits before starting fresh verification.
                    tokio::select! {
                        _ = self.urgent.notified() => {
                            preempted = true;
                            None
                        }
                        result = discovery => result.ok().flatten(),
                    }
                }
            };
            let verified = tokio::select! {
                _ = self.revoked.cancelled() => break,
                result = verify => result,
            };
            drop(registration);
            if preempted
                || demand
                    .as_ref()
                    .is_some_and(|demand| demand.cancelled.is_cancelled())
            {
                attempt.cancel();
                continue;
            }
            let succeeded = verified.is_some();
            if !succeeded {
                attempt.cancel();
            }
            let result = verified.map(|environment| VerifiedSecondary {
                environment,
                started,
                completed: Instant::now(),
                revoked: attempt,
            });
            if let Some(demand) = demand {
                self.replace_result(None);
                *demand.result.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(result.ok_or(failure));
            } else {
                self.replace_result(result);
            }
            self.updated.notify_waiters();
            if succeeded {
                tracing::debug!(environment_id = %self.selection.environment_id, "optional secondary executor verified");
                retry_delay = Duration::from_secs(1);
                // Refresh before the ten-second validity limit, or sooner after a turn consumes it.
                tokio::select! {
                    _ = self.revoked.cancelled() => break,
                    _ = self.refresh.notified() => {},
                    _ = self.urgent.notified() => {},
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                }
            } else {
                tracing::debug!(environment_id = %self.selection.environment_id, "optional secondary executor verification failed");
                tokio::select! {
                    _ = self.revoked.cancelled() => break,
                    _ = self.urgent.notified() => {},
                    _ = tokio::time::sleep(retry_delay) => {},
                }
                retry_delay = (retry_delay * 2).min(Duration::from_secs(5));
            }
        }
        self.replace_result(None);
        self.updated.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn optional_worker(
        manager: &Arc<EnvironmentManager>,
        permits: usize,
    ) -> (
        Arc<Config>,
        TurnEnvironmentSelection,
        InitialDefaultSecondary,
    ) {
        let registration = manager.get_environment("sample").expect("registered");
        let mut config = crate::config::test_config().await;
        // This peer serves connection metadata, not files.
        config.active_project.trust_level =
            Some(codex_protocol::config_types::TrustLevel::Untrusted);
        let config = Arc::new(config);
        let root = codex_utils_path_uri::PathUri::from_abs_path(&config.cwd);
        let selection = TurnEnvironmentSelection {
            environment_id: "sample".into(),
            cwd: root.clone(),
            workspace_roots: vec![root],
            config: EnvironmentConfigState::Ready(super::super::tests::test_environment_config()),
            selected_capability_roots: Default::default(),
        };
        let worker = InitialDefaultSecondary::new(
            selection.clone(),
            InitialSecondaryRegistration::Existing(Arc::downgrade(&registration)),
            CancellationToken::new(),
            Some(BackgroundSecondaryVerification {
                limit: Arc::new(Semaphore::new(permits)),
                manager: Arc::downgrade(manager),
                pending: Mutex::new(None),
            }),
            None,
        );
        assert!(
            worker
                .take_verified_or_start(&config, &selection, None)
                .is_none()
        );
        (config, selection, worker)
    }

    #[tokio::test]
    async fn cancelled_demand_during_startup_does_not_queue_or_publish_failure() {
        use tokio::time::timeout;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment(
                "sample".into(),
                format!("ws://{}", listener.local_addr().unwrap()),
                None,
            )
            .unwrap();
        let _held = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let (_, _, worker) = optional_worker(&manager, 0).await;
        let (priority, urgent, updated) = {
            let pending = worker.background.as_ref().unwrap().pending.lock().unwrap();
            let verifier = pending.as_ref().unwrap();
            (
                Arc::clone(&verifier.priority),
                Arc::clone(&verifier.urgent),
                Arc::clone(&verifier.updated),
            )
        };
        let permit = || Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        // Pause PriorityRequest::drop between cancellation and removal.
        let queued = PriorityRequest::new(Arc::clone(&priority), permit());
        queued.demand.cancelled.cancel();
        timeout(Duration::from_secs(1), updated.notified())
            .await
            .expect("a cancelled slot must not wait for optional permits");
        assert!(priority.lock().unwrap().is_none());
        drop(queued);

        let request = PriorityRequest::new(Arc::clone(&priority), permit());
        let demand = Arc::clone(&request.demand);
        urgent.notify_one();
        timeout(Duration::from_millis(500), async {
            while priority.lock().unwrap().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("explicit demand must interrupt the startup wait");
        drop(request);
        timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&demand) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("in-flight cancellation must release the demand");
        assert!(demand.result.lock().unwrap().is_none());
        let registration = manager.remove_environment("sample").unwrap();
        let weak = Arc::downgrade(&registration);
        drop(registration);
        assert!(weak.upgrade().is_none());
        worker.revoke();
    }

    #[tokio::test]
    async fn pending_startup_does_not_publish_optional_failure_or_hold_the_registration() {
        use codex_exec_server::EnvironmentObservedStatus;
        use tokio_tungstenite::tungstenite::handshake::server::ErrorResponse;
        use tokio_tungstenite::tungstenite::handshake::server::Request;
        use tokio_tungstenite::tungstenite::handshake::server::Response;
        use tokio_tungstenite::tungstenite::http::StatusCode;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment(
                "sample".into(),
                format!("ws://{}", listener.local_addr().unwrap()),
                None,
            )
            .unwrap();
        let registration = manager.get_environment("sample").unwrap();
        let (config, selection, worker) = optional_worker(&manager, 1).await;
        let updated = {
            let pending = worker.background.as_ref().unwrap().pending.lock().unwrap();
            Arc::clone(&pending.as_ref().unwrap().updated)
        };
        tokio::time::timeout(Duration::from_secs(2), updated.notified())
            .await
            .expect("observe pending startup");
        assert_eq!(
            registration.status().await,
            EnvironmentObservedStatus::Pending
        );
        let rejected = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let _ = tokio_tungstenite::accept_hdr_async(stream, |_: &Request, _: Response| {
                    let mut response = ErrorResponse::new(None);
                    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                    Err(response)
                })
                .await;
            }
        });
        tokio::time::timeout(Duration::from_secs(12), updated.notified())
            .await
            .expect("startup failure was not published");
        let status = registration.status().await;
        assert!(
            matches!(&status, EnvironmentObservedStatus::Disconnected { error } if error.contains("503")),
            "{status:?}"
        );
        assert!(
            worker
                .take_verified_or_start(&config, &selection, None)
                .is_none()
        );
        let weak = Arc::downgrade(&registration);
        drop(registration);
        drop(manager.remove_environment("sample"));
        assert!(weak.upgrade().is_none());
        worker.revoke();
        rejected.abort();
        let _ = rejected.await;
    }

    #[tokio::test]
    async fn explicit_verification_preempts_silent_optional_metadata_and_resumes_the_worker() {
        use futures::SinkExt;
        use futures::StreamExt;
        use serde_json::json;
        use tokio_tungstenite::tungstenite::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment_with_options(
                "sample".into(),
                codex_exec_server::RemoteEnvironmentOptions {
                    exec_server_url: format!("ws://{}", listener.local_addr().unwrap()),
                    connect_timeout: None,
                    http_headers: [("authorization".to_string(), "Bearer test".to_string())].into(),
                },
                Default::default(),
            )
            .unwrap();
        let registration = manager.get_environment("sample").unwrap();
        let release_startup = Arc::new(Notify::new());
        let optional_read = Arc::new(Notify::new());
        let peer = tokio::spawn({
            let optional_read = Arc::clone(&optional_read);
            let release_startup = Arc::clone(&release_startup);
            async move {
                for resumed in [false, true] {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(Message::Text(text))) = socket.next().await {
                        let request: serde_json::Value = serde_json::from_str(&text).unwrap();
                        let Some(id) = request.get("id") else {
                            continue;
                        };
                        let result = match request["method"].as_str() {
                            Some("initialize") => {
                                if !resumed {
                                    release_startup.notified().await;
                                }
                                assert_eq!(
                                    request["params"]["resumeSessionId"].as_str(),
                                    resumed.then_some("original")
                                );
                                json!({"sessionId": "original"})
                            }
                            Some("environment/info") if !resumed => {
                                optional_read.notify_one();
                                continue;
                            }
                            Some("environment/info") => json!({
                                "shell": {"name": "bash", "path": "/bin/bash"},
                                "capabilities": {}
                            }),
                            _ => panic!("unexpected call during verification: {request}"),
                        };
                        let response = json!({"id": id, "result": result});
                        socket
                            .send(Message::Text(response.to_string().into()))
                            .await
                            .unwrap();
                    }
                }
            }
        });
        let (config, selection, worker) = optional_worker(&manager, 1).await;
        // The registry owns the first connection. An optional attempt while
        // initialize is parked must not wait for it or start a second one.
        let updated = {
            let pending = worker.background.as_ref().unwrap().pending.lock().unwrap();
            Arc::clone(&pending.as_ref().unwrap().updated)
        };
        tokio::time::timeout(Duration::from_secs(3), updated.notified())
            .await
            .expect("optional check observed pending startup");
        assert!(!registration.startup_finished());
        release_startup.notify_one();
        tokio::time::timeout(Duration::from_secs(3), optional_read.notified())
            .await
            .expect("the optional metadata read is parked");
        let (verified, token) = worker
            .verify_on_demand(
                &config,
                &selection,
                &CancellationToken::new(),
                Instant::now() + Duration::from_secs(3),
            )
            .await
            .expect("request timed out behind the optional read")
            .expect("fresh instructions");
        assert!(verified.verified_project_instructions.is_some());
        verified.environment().check_connected_view().unwrap();
        worker.revoke();
        assert!(token.is_cancelled());
        peer.abort();
        assert!(peer.await.unwrap_err().is_cancelled());
    }

    #[test_case::test_case(false; "unchanged_registration")]
    #[test_case::test_case(true; "removed_registration")]
    #[tokio::test]
    async fn optional_refresh_cannot_consume_a_requested_verification(remove: bool) {
        let (url, starts, server) = codex_exec_server_test_support::counting_executor()
            .await
            .expect("test executor");
        let manager = Arc::new(EnvironmentManager::default_for_tests());
        manager
            .upsert_environment("sample".into(), url, None)
            .expect("registration");
        // Only the requested verification can publish a result until refresh.
        let (config, selection, worker) = optional_worker(&manager, 0).await;
        let background = worker.background.as_ref().expect("optional worker");
        let (updated, refresh) = {
            let pending = background.pending.lock().expect("verifier lock");
            let verifier = pending.as_ref().expect("started verifier");
            (Arc::clone(&verifier.updated), Arc::clone(&verifier.refresh))
        };
        let cancelled = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        let request = worker.verify_on_demand(&config, &selection, &cancelled, deadline);
        tokio::pin!(request);
        // Schedule an optional cache refresh first, before the woken requester.
        tokio::select! {
            biased;
            _ = updated.notified() => {},
            _ = &mut request => panic!("no verification result was published"),
        }
        assert!(
            worker
                .take_verified_or_start(&config, &selection, None)
                .is_none()
        );
        // Complete a real background check while the requester is still parked.
        let refreshed = updated.notified();
        background.limit.add_permits(1);
        refresh.notify_one();
        tokio::time::timeout_at(deadline, refreshed)
            .await
            .expect("refresh completed");
        if let Some((_, prefetched)) = worker.take_verified_or_start(&config, &selection, None) {
            prefetched.cancel();
        }
        if remove {
            assert!(manager.remove_environment("sample").is_some());
            assert!(request.await.is_none());
        } else {
            let (_, token) = request
                .await
                .expect("requested result was lost")
                .expect("instructions");
            assert!(!token.is_cancelled());
            worker.revoke();
            assert!(token.is_cancelled());
        }
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn verification_at_turn_boundary_is_not_fresh() {
        let turn_started = Instant::now();
        assert!(!started_after_turn(turn_started, Some(turn_started)));
        assert!(started_after_turn(
            turn_started + Duration::from_nanos(1),
            Some(turn_started)
        ));
        assert!(started_after_turn(turn_started, None));
    }

    struct WorkDrop(Arc<AtomicBool>);

    impl Drop for WorkDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancelled_config_reads_retain_capacity_and_leave_one_verification_permit() {
        let limit = Arc::new(Semaphore::new(16));
        let mut releases = Vec::new();
        let mut readers = Vec::new();
        let mut first_slot = None;
        for _ in 0..15 {
            let slot = Arc::new(Semaphore::new(1));
            first_slot.get_or_insert_with(|| Arc::clone(&slot));
            let cancelled = CancellationToken::new();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let reader = {
                let cancelled = cancelled.clone();
                let limit = Arc::clone(&limit);
                tokio::spawn(async move {
                    retained_config_read(
                        slot,
                        limit,
                        &cancelled,
                        Instant::now() + Duration::from_secs(30),
                        async move {
                            let _ = started_tx.send(());
                            let _ = release_rx.await;
                            true
                        },
                    )
                    .await
                })
            };
            started_rx.await.expect("config read started");
            cancelled.cancel();
            readers.push(reader);
            releases.push(release_tx);
        }
        for reader in readers {
            assert!(!reader.await.expect("reader"));
        }
        assert_eq!(limit.available_permits(), 1);
        let cancelled = CancellationToken::new();
        assert!(
            !retained_config_read(
                first_slot.expect("first slot"),
                Arc::clone(&limit),
                &cancelled,
                Instant::now(),
                async { true },
            )
            .await
        );
        assert!(
            !retained_config_read(
                Arc::new(Semaphore::new(1)),
                Arc::clone(&limit),
                &cancelled,
                Instant::now(),
                async { true },
            )
            .await
        );
        assert_eq!(
            with_limit(
                Arc::clone(&limit),
                &cancelled,
                &CancellationToken::new(),
                Instant::now() + Duration::from_secs(1),
                async { 42 },
            )
            .await,
            Some(42)
        );
        for release in releases {
            release.send(()).expect("read still running");
        }
        let all = tokio::time::timeout(
            Duration::from_secs(1),
            Arc::clone(&limit).acquire_many_owned(16),
        )
        .await
        .expect("all reads completed")
        .expect("permits");
        drop(all);
    }

    #[tokio::test]
    async fn concurrent_config_read_waits_for_the_registration() {
        let limit = Arc::new(Semaphore::new(16));
        let slot = Arc::new(Semaphore::new(1));
        let cancelled = CancellationToken::new();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let first = {
            let limit = Arc::clone(&limit);
            let slot = Arc::clone(&slot);
            let cancelled = cancelled.clone();
            tokio::spawn(async move {
                retained_config_read(
                    slot,
                    limit,
                    &cancelled,
                    Instant::now() + Duration::from_secs(5),
                    async move {
                        let _ = started_tx.send(());
                        let _ = release_rx.await;
                        true
                    },
                )
                .await
            })
        };
        started_rx.await.expect("first read started");
        let second_started = Arc::new(AtomicBool::new(false));
        let second = {
            let slot = Arc::clone(&slot);
            let limit = Arc::clone(&limit);
            let cancelled = cancelled.clone();
            let second_started = Arc::clone(&second_started);
            tokio::spawn(async move {
                retained_config_read(
                    slot,
                    limit,
                    &cancelled,
                    Instant::now() + Duration::from_secs(5),
                    async move {
                        second_started.store(true, Ordering::SeqCst);
                        true
                    },
                )
                .await
            })
        };
        tokio::task::yield_now().await;
        assert!(!second_started.load(Ordering::SeqCst));
        release_tx.send(()).expect("first read still running");
        assert!(first.await.expect("first reader"));
        assert!(second.await.expect("second reader"));
        assert!(second_started.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn fallback_verification_releases_its_permit_only_after_cancelled_work_stops() {
        let limit = Arc::new(Semaphore::new(1));
        let cancelled = CancellationToken::new();
        let authority = CancellationToken::new();
        let started = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let task = {
            let limit = Arc::clone(&limit);
            let cancelled = cancelled.clone();
            let authority = authority.clone();
            let started = Arc::clone(&started);
            let dropped = Arc::clone(&dropped);
            tokio::spawn(async move {
                with_limit(
                    limit,
                    &cancelled,
                    &authority,
                    Instant::now() + Duration::from_secs(5),
                    async move {
                        let _dropped = WorkDrop(dropped);
                        started.notify_one();
                        std::future::pending::<()>().await;
                    },
                )
                .await
            })
        };
        started.notified().await;
        assert_eq!(limit.available_permits(), 0);
        assert!(!dropped.load(Ordering::SeqCst));
        cancelled.cancel();
        assert!(task.await.expect("verification task").is_none());
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(limit.available_permits(), 1);

        let held = Arc::clone(&limit).acquire_owned().await.expect("permit");
        let polled = Arc::new(AtomicBool::new(false));
        let waiting_cancelled = CancellationToken::new();
        let result = with_limit(
            Arc::clone(&limit),
            &waiting_cancelled,
            &authority,
            Instant::now() + Duration::from_millis(20),
            {
                let polled = Arc::clone(&polled);
                async move { polled.store(true, Ordering::SeqCst) }
            },
        )
        .await;
        assert!(result.is_none());
        assert!(!polled.load(Ordering::SeqCst));
        assert_eq!(limit.available_permits(), 0);
        drop(held);
        assert_eq!(limit.available_permits(), 1);
    }

    #[tokio::test]
    async fn cancelled_priority_request_removes_queued_work_and_keeps_inflight_capacity_bounded() {
        let limit = Arc::new(Semaphore::new(1));
        let slot: PrioritySlot = Arc::new(Mutex::new(None));
        let permit = Arc::clone(&limit).acquire_owned().await.expect("permit");
        let request = PriorityRequest::new(Arc::clone(&slot), permit);
        assert_eq!(limit.available_permits(), 0);
        drop(request);
        assert!(slot.lock().expect("slot").is_none());
        assert_eq!(limit.available_permits(), 1);

        let permit = Arc::clone(&limit).acquire_owned().await.expect("permit");
        let request = PriorityRequest::new(Arc::clone(&slot), permit);
        let in_flight = slot.lock().expect("slot").take().expect("queued demand");
        drop(request);
        assert!(in_flight.cancelled.is_cancelled());
        assert_eq!(limit.available_permits(), 0);
        assert!(Arc::clone(&limit).try_acquire_owned().is_err());
        drop(in_flight);
        assert_eq!(limit.available_permits(), 1);
    }
}
