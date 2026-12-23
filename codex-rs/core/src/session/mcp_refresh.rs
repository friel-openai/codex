use crate::McpRefreshReason;
use codex_analytics::McpRuntimeRefreshEvent;
use codex_protocol::ThreadId;
use indexmap::IndexSet;
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tokio::sync::AcquireError;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio_util::task::TaskTracker;
use tracing::Instrument;
use uuid::Uuid;

/// A refresh owns its reasons until publication or cancellation. Taking the
/// pending set must not make a concurrent discovery mistake a reload for a retry.
#[derive(Default)]
struct RefreshReasons {
    pending: BTreeSet<McpRefreshReason>,
    blocking_worker_claims: usize,
}

/// Owns MCP invalidation and the single gate used to publish runtime updates.
pub(super) struct McpRefresh {
    reasons: Mutex<RefreshReasons>,
    // Kept separate from pending so prewarm cannot claim work reserved for a real turn.
    on_next_turn: AtomicBool,
    gate: Semaphore,
    gate_id: Uuid,
    pub(super) apps_refreshes: TaskTracker,
}

impl McpRefresh {
    pub(super) fn new() -> Self {
        let apps_refreshes = TaskTracker::new();
        // Closed trackers still accept tokens and wake waiters when empty.
        apps_refreshes.close();
        Self {
            reasons: Mutex::default(),
            on_next_turn: AtomicBool::new(false),
            gate_id: Uuid::new_v4(),
            gate: Semaphore::new(/*permits*/ 1),
            apps_refreshes,
        }
    }

    pub(super) fn request_for_next_turn(&self) {
        self.on_next_turn.store(true, Ordering::Release);
    }

    pub(super) fn claim_for_turn_start(&self) -> bool {
        self.on_next_turn.swap(false, Ordering::AcqRel)
    }

    fn reasons(&self) -> MutexGuard<'_, RefreshReasons> {
        self.reasons
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn invalidate(&self, reason: McpRefreshReason) {
        self.reasons().pending.insert(reason);
    }

    pub(super) fn is_pending(&self) -> bool {
        !self.reasons().pending.is_empty()
    }

    /// A cancelled refresh or interrupted read needs a new verification. A rejected
    /// publication also needs a credential refresh, another verified worker or
    /// unchanged worker inputs on user reload. The caller checks the account generation.
    pub(super) fn permits_worker_retry(&self, interrupted: bool) -> bool {
        let state = self.reasons();
        state.blocking_worker_claims == 0
            && (interrupted || !state.pending.is_empty())
            && Self::retryable_reasons(state.pending.iter().copied())
    }

    /// The foreground step has already discarded a failed worker and recorded
    /// its changed inventory. Discard the rest of that publication together.
    pub(super) fn permits_inventory_retry(&self) -> bool {
        let state = self.reasons();
        let inventory = McpRefreshReason::ExecutorCapabilityInventoryChanged;
        state.blocking_worker_claims == 0
            && state.pending.contains(&inventory)
            && Self::retryable_reasons(state.pending.iter().copied().filter(|r| *r != inventory))
    }

    fn retryable_reasons(reasons: impl Iterator<Item = McpRefreshReason>) -> bool {
        let mut credentials = false;
        let mut requires_credentials = false;
        for reason in reasons {
            match reason {
                McpRefreshReason::RequestedWorkerVerified
                | McpRefreshReason::UserConfigReapplied => {}
                McpRefreshReason::AccountAuthReloaded
                | McpRefreshReason::AccountLoginCompleted
                | McpRefreshReason::AuthChangeNotification
                | McpRefreshReason::RuntimeAuthChanged => credentials = true,
                // Login also refreshes these. Neither by itself explains an
                // interrupted publication; a changed config is a different reason.
                McpRefreshReason::AccountPluginCacheChanged
                | McpRefreshReason::McpConfigReapplied => requires_credentials = true,
                _ => return false,
            }
        }
        credentials || !requires_credentials
    }

    /// PendingExecutorMcpPublication can drop after a failed catalog read
    /// already revoked the view. Cleanup must not revoke the authority to
    /// request fresh verification unless a conflicting change is pending.
    pub(super) fn blocks_workspace_recheck(&self) -> bool {
        let state = self.reasons();
        let mut credentials = false;
        let mut requires_credentials = false;
        for reason in &state.pending {
            match reason {
                McpRefreshReason::RequestedWorkerVerified
                | McpRefreshReason::UserConfigReapplied
                | McpRefreshReason::CurrentEnvironmentsChanged
                | McpRefreshReason::EnvironmentBindingsChanged => {}
                McpRefreshReason::AccountAuthReloaded
                | McpRefreshReason::AccountLoginCompleted
                | McpRefreshReason::AuthChangeNotification
                | McpRefreshReason::RuntimeAuthChanged => credentials = true,
                McpRefreshReason::AccountPluginCacheChanged
                | McpRefreshReason::McpConfigReapplied => requires_credentials = true,
                _ => return true,
            }
        }
        requires_credentials && !credentials
    }

    /// Completes an admission only if no newer MCP invalidation has been recorded.
    pub(super) fn with_no_pending(&self, complete: impl FnOnce() -> bool) -> bool {
        let state = self.reasons();
        state.pending.is_empty() && complete()
    }

    #[cfg(test)]
    pub(super) fn has_pending_reason(&self, reason: McpRefreshReason) -> bool {
        self.reasons().pending.contains(&reason)
    }

    /// Take only the causes known at the start of this refresh. Later invalidations
    /// belong to the next publication, even if they have the same cause.
    pub(super) fn claim(&self, thread_id: ThreadId) -> Option<McpRefreshInvalidationGuard<'_>> {
        self.start(thread_id, None)
    }

    pub(super) fn claim_forced(
        &self,
        thread_id: ThreadId,
        reason: McpRefreshReason,
    ) -> McpRefreshInvalidationGuard<'_> {
        self.start(thread_id, Some(reason)).expect("forced reason")
    }

    #[cfg(test)]
    pub(super) fn take_pending(&self) -> BTreeSet<McpRefreshReason> {
        std::mem::take(&mut self.reasons().pending)
    }

    fn start(
        &self,
        thread_id: ThreadId,
        forced: Option<McpRefreshReason>,
    ) -> Option<McpRefreshInvalidationGuard<'_>> {
        let mut state = self.reasons();
        let mut reasons = std::mem::take(&mut state.pending);
        reasons.extend(forced);
        if reasons.is_empty() {
            return None;
        }
        // Publishing a newly verified worker changes both its binding and
        // the step's capability inventory. A later invalidation of either
        // is still pending and must block retry.
        let verifying = reasons.contains(&McpRefreshReason::RequestedWorkerVerified);
        let blocks_worker_retry =
            !Self::retryable_reasons(reasons.iter().copied().filter(|reason| {
                !verifying
                    || !matches!(
                        reason,
                        McpRefreshReason::EnvironmentBindingsChanged
                            | McpRefreshReason::ExecutorCapabilityInventoryChanged
                    )
            }));
        if blocks_worker_retry {
            state.blocking_worker_claims += 1;
        }
        drop(state);
        tracing::info!(%thread_id, ?reasons, "refreshing MCP runtime");
        Some(McpRefreshInvalidationGuard {
            refresh: self,
            reasons,
            blocks_worker_retry,
            published: false,
        })
    }

    pub(super) async fn acquire(
        &self,
        operation: &'static str,
    ) -> Result<McpRefreshPermit<'_>, AcquireError> {
        let wait = tracing::info_span!("mcp.runtime.refresh_wait", mcp.refresh.gate_id = %self.gate_id, mcp.refresh.operation = operation);
        let permit = self.gate.acquire().instrument(wait).await?;
        let hold = tracing::info_span!("mcp.runtime.refresh_hold", mcp.refresh.gate_id = %self.gate_id, mcp.refresh.operation = operation);
        Ok(McpRefreshPermit {
            _hold: hold,
            _permit: permit,
        })
    }

    pub(super) fn try_acquire(&self) -> Option<SemaphorePermit<'_>> {
        self.gate.try_acquire().ok()
    }

    pub(super) fn close(&self) {
        self.gate.close();
    }
}

/// Field order closes the hold span before releasing the permit, even on cancellation.
/// Match waits to overlapping holds by gate ID; RPCs keep their original parents.
pub(super) struct McpRefreshPermit<'a> {
    _hold: tracing::Span,
    _permit: SemaphorePermit<'a>,
}

/// Restores a claimed refresh when its task is cancelled before publication.
pub(super) struct McpRefreshInvalidationGuard<'a> {
    refresh: &'a McpRefresh,
    reasons: BTreeSet<McpRefreshReason>,
    blocks_worker_retry: bool,
    published: bool,
}

impl McpRefreshInvalidationGuard<'_> {
    pub(super) fn reloads_admitted_workers(&self) -> bool {
        self.reasons.contains(&McpRefreshReason::McpConfigReloaded)
            || self.reasons.contains(&McpRefreshReason::McpConfigReapplied)
            || self
                .reasons
                .contains(&McpRefreshReason::ExplicitInvalidation)
    }

    pub(super) fn mark_published(&mut self) {
        self.published = true;
    }

    pub(super) fn analytics_event(&self, thread_id: ThreadId) -> McpRuntimeRefreshEvent {
        // Multiple plugin change IDs can map to the same exported reason.
        let labels: IndexSet<_> = self
            .reasons
            .iter()
            .map(McpRefreshReason::telemetry_label)
            .collect();
        McpRuntimeRefreshEvent {
            thread_id: thread_id.to_string(),
            reasons: labels.into_iter().map(str::to_owned).collect(),
            occurred_at_ms: codex_analytics::now_unix_millis(),
        }
    }
}

impl Drop for McpRefreshInvalidationGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.refresh.reasons();
        if self.blocks_worker_retry {
            state.blocking_worker_claims -= 1;
        }
        if !self.published {
            state.pending.append(&mut self.reasons);
            state
                .pending
                .insert(McpRefreshReason::PreviousRefreshUnpublished);
        }
    }
}

#[cfg(test)]
#[path = "mcp_refresh_tests.rs"]
mod tests;
