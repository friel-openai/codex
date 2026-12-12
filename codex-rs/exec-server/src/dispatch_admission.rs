use std::sync::Mutex;

use tokio_util::sync::CancellationToken;

/// Orders remote request enqueue with revocation of the authority that admitted it.
pub struct DispatchAdmission {
    active: Mutex<bool>,
    revoked: CancellationToken,
}

impl DispatchAdmission {
    pub fn new() -> Self {
        Self {
            active: Mutex::new(true),
            revoked: CancellationToken::new(),
        }
    }

    /// Revokes future enqueue attempts; an already enqueued request is not cancelled.
    pub fn revoke(&self) {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *active = false;
        self.revoked.cancel();
    }

    pub(crate) fn cancellation(&self) -> &CancellationToken {
        &self.revoked
    }

    /// Observes revocation; request enqueue still requires the ordered dispatch check.
    pub fn is_revoked(&self) -> bool {
        self.revoked.is_cancelled()
    }

    /// The synchronous callback must enqueue without waiting or re-entering this admission.
    pub(crate) fn dispatch(&self, enqueue: impl FnOnce() -> bool) -> bool {
        let active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *active && enqueue()
    }
}

impl Default for DispatchAdmission {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::DispatchAdmission;

    #[test]
    fn revocation_is_ordered_with_enqueue() {
        let admission = Arc::new(DispatchAdmission::new());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let dispatch = {
            let admission = Arc::clone(&admission);
            std::thread::spawn(move || {
                admission.dispatch(|| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    true
                })
            })
        };
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let (revoked_tx, revoked_rx) = mpsc::channel();
        let revoke = {
            let admission = Arc::clone(&admission);
            std::thread::spawn(move || {
                admission.revoke();
                revoked_tx.send(()).unwrap();
            })
        };
        assert!(revoked_rx.recv_timeout(Duration::from_millis(50)).is_err());
        release_tx.send(()).unwrap();
        assert!(dispatch.join().unwrap());
        revoked_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        revoke.join().unwrap();
        assert!(!admission.dispatch(|| panic!("revoked dispatch ran")));
    }
}
