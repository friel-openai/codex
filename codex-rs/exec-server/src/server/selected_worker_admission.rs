//! Unpublished, single-use candidate tokens for a selected-worker operation.

use std::io;
use std::io::Write;
use std::time::Duration;
use std::time::Instant;

use codex_exec_server_protocol::SelectedWorkerAdmissionToken;
use codex_exec_server_protocol::SelectedWorkerOperation;
use uuid::Uuid;

const MAX_CANDIDATE_BYTES: usize = 1024 * 1024;
const MAX_CANDIDATE_LIFETIME: Duration = Duration::from_secs(5);

/// One candidate is scoped to one session entry and one physical connection epoch.
#[derive(Default)]
pub(super) struct SelectedWorkerCandidates {
    candidate: Option<Candidate>,
    last_generation: u64,
}

struct Candidate {
    connection_id: Uuid,
    nonce: Uuid,
    generation: u64,
    expires_at: Instant,
    operation: SelectedWorkerOperation,
}

impl SelectedWorkerCandidates {
    /// Prepares a candidate only; this is not config, MCP, approval, or process authority.
    #[allow(
        dead_code,
        reason = "peer admission remains disabled until its contract is complete"
    )]
    fn prepare(
        &mut self,
        connection_id: Uuid,
        operation: SelectedWorkerOperation,
        now: Instant,
        lifetime: Duration,
    ) -> Option<SelectedWorkerAdmissionToken> {
        self.prepare_with_nonce(connection_id, operation, now, lifetime, Uuid::new_v4())
    }

    fn prepare_with_nonce(
        &mut self,
        connection_id: Uuid,
        operation: SelectedWorkerOperation,
        now: Instant,
        lifetime: Duration,
        nonce: Uuid,
    ) -> Option<SelectedWorkerAdmissionToken> {
        if self
            .candidate
            .as_ref()
            .is_some_and(|candidate| now >= candidate.expires_at)
        {
            self.candidate = None;
        }
        if self.candidate.is_some()
            || lifetime.is_zero()
            || lifetime > MAX_CANDIDATE_LIFETIME
            || serde_json::to_writer(LimitedWriter(0), &operation).is_err()
        {
            return None;
        }
        let expires_at = now.checked_add(lifetime)?;
        let generation = self.last_generation.checked_add(1)?;
        self.last_generation = generation;
        self.candidate = Some(Candidate {
            connection_id,
            nonce,
            generation,
            expires_at,
            operation,
        });
        Some(SelectedWorkerAdmissionToken::new(
            nonce.to_string(),
            generation,
        ))
    }

    #[cfg(test)]
    pub(super) fn prepare_for_test(
        &mut self,
        connection_id: Uuid,
        operation: SelectedWorkerOperation,
        now: Instant,
        lifetime: Duration,
    ) -> Option<SelectedWorkerAdmissionToken> {
        self.prepare(connection_id, operation, now, lifetime)
    }

    /// Consumes the exact candidate before a synchronous callback under the caller's locks.
    pub(super) fn with_candidate<T>(
        &mut self,
        connection_id: Uuid,
        token: &SelectedWorkerAdmissionToken,
        operation: &SelectedWorkerOperation,
        now: Instant,
        callback: impl FnOnce() -> T,
    ) -> Option<T> {
        let candidate = self.candidate.as_ref()?;
        if candidate.connection_id != connection_id
            || Uuid::parse_str(token.nonce()).ok() != Some(candidate.nonce)
            || token.generation() != candidate.generation
        {
            return None;
        }
        let candidate = self.candidate.take()?;
        if now >= candidate.expires_at || &candidate.operation != operation {
            return None;
        }
        Some(callback())
    }

    pub(super) fn revoke(&mut self) {
        self.candidate = None;
    }
}

/// Bounds retained operation data without retaining a second serialized copy.
struct LimitedWriter(usize);

impl Write for LimitedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .filter(|size| *size <= MAX_CANDIDATE_BYTES)
            .ok_or_else(|| io::Error::other("selected-worker operation is too large"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "selected_worker_admission_tests.rs"]
mod tests;
