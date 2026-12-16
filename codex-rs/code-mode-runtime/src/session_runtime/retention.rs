use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;

use tokio::sync::oneshot;

use super::CellEvent;
use super::CellId;
use super::Inner;
use crate::cell_actor::CellError;
use crate::cell_actor::CellState;
use crate::cell_actor::CompletionDelivery;

const MAX_RETAINED_RESULTS: usize = 1_024;
const MAX_RETAINED_BYTES: usize = 512 * 1024 * 1024;
const MAX_SESSION_RESULTS: usize = 128;
const MAX_SESSION_BYTES: usize = 160 * 1024 * 1024;
// Reserve fixed space for the actor, its route, and their bounded cell IDs.
const FIXED_CELL_METADATA_BYTES: usize = 16 * 1024;

/// A host-wide budget for completed results that have not yet been collected.
///
/// The budget counts the allocated capacities of output and error buffers, a
/// second copy for termination racing an observer, each cache entry's metadata,
/// host-provided identifier buffers, and a fixed allowance for actor and route
/// metadata. It does not bound output while a cell runs, formatting scratch,
/// transport buffers, session metadata, or allocator overhead. The entry count
/// also bounds the number of completed actors retained by this cache.
/// By default, a host retains at most 1,024 results and 512 MiB; one session
/// may retain at most 128 results and 160 MiB. On pressure, the oldest
/// unclaimed result in the session is evicted first, then the oldest across
/// sessions. An oversized result expires without evicting other results.
pub struct CompletedCellRetention {
    state: Mutex<VecDeque<Entry>>,
    limits: Limits,
}

#[derive(Clone, Copy)]
struct Limits {
    results: usize,
    bytes: usize,
    session_results: usize,
    session_bytes: usize,
}

/// A reservation follows every copy until observation conversion or drop.
#[derive(Debug, PartialEq)]
pub(crate) struct RetentionLease;

struct Entry {
    owner: Arc<()>,
    cell_id: CellId,
    cell: Weak<CellState>,
    session: Weak<Inner>,
    lease: Weak<RetentionLease>,
    bytes: usize,
}

impl Default for CompletedCellRetention {
    fn default() -> Self {
        Self {
            state: Mutex::new(VecDeque::new()),
            limits: Limits {
                results: MAX_RETAINED_RESULTS,
                bytes: MAX_RETAINED_BYTES,
                session_results: MAX_SESSION_RESULTS,
                session_bytes: MAX_SESSION_BYTES,
            },
        }
    }
}

impl CompletedCellRetention {
    #[cfg(test)]
    pub(crate) fn live_reservations(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|entry| entry.lease.strong_count() != 0)
            .count()
    }

    pub(super) fn deliver_completion(
        &self,
        session: &Arc<Inner>,
        cell_id: &CellId,
        cell: &Arc<CellState>,
        response_tx: Option<oneshot::Sender<Result<CellEvent, CellError>>>,
        metadata_bytes: usize,
    ) -> CompletionDelivery {
        let mut entries = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        entries.retain(|entry| entry.lease.strong_count() != 0);
        // Acquire the cache lock before a cell lock, including during eviction.
        cell.deliver_completion(response_tx, |event| {
            let CellEvent::Completed {
                content_items,
                error_text,
                retention,
                ..
            } = event
            else {
                unreachable!("only completed events are retained");
            };
            let bytes = content_items
                .allocated_bytes()
                .saturating_add(error_text.as_ref().map_or(0, String::capacity))
                .saturating_add(std::mem::size_of::<CellEvent>())
                .saturating_mul(2)
                .saturating_add(std::mem::size_of::<Entry>())
                .saturating_add(cell_id.as_str().len())
                .saturating_add(std::mem::size_of::<RetentionLease>())
                .saturating_add(2 * std::mem::size_of::<usize>())
                .saturating_add(FIXED_CELL_METADATA_BYTES)
                .saturating_add(metadata_bytes);
            if bytes > self.limits.bytes || bytes > self.limits.session_bytes {
                session.record_expired(cell_id.clone());
                return false;
            }
            while exceeds(
                &entries,
                Some(&session.retention_owner),
                bytes,
                self.limits.session_results,
                self.limits.session_bytes,
            ) {
                if !evict_oldest(&mut entries, Some(&session.retention_owner)) {
                    session.record_expired(cell_id.clone());
                    return false;
                }
            }
            while exceeds(
                &entries,
                None,
                bytes,
                self.limits.results,
                self.limits.bytes,
            ) {
                if !evict_oldest(&mut entries, None) {
                    session.record_expired(cell_id.clone());
                    return false;
                }
            }
            let lease = Arc::new(RetentionLease);
            *retention = Some(Arc::clone(&lease));
            entries.push_back(Entry {
                owner: Arc::clone(&session.retention_owner),
                cell_id: cell_id.clone(),
                cell: Arc::downgrade(cell),
                session: Arc::downgrade(session),
                lease: Arc::downgrade(&lease),
                bytes,
            });
            true
        })
    }
}

fn exceeds(
    entries: &VecDeque<Entry>,
    owner: Option<&Arc<()>>,
    added: usize,
    max_count: usize,
    max_bytes: usize,
) -> bool {
    let (count, bytes) = entries
        .iter()
        .filter(|entry| owner.is_none_or(|owner| Arc::ptr_eq(owner, &entry.owner)))
        .fold((0usize, 0usize), |(count, bytes), entry| {
            (count.saturating_add(1), bytes.saturating_add(entry.bytes))
        });
    count >= max_count || bytes.saturating_add(added) > max_bytes
}

fn evict_oldest(entries: &mut VecDeque<Entry>, owner: Option<&Arc<()>>) -> bool {
    for index in 0..entries.len() {
        let entry = &entries[index];
        if owner.is_some_and(|owner| !Arc::ptr_eq(owner, &entry.owner)) {
            continue;
        }
        if entry.lease.strong_count() == 0 {
            entries.remove(index);
            return true;
        }
        let Some(cell) = entry.cell.upgrade() else {
            continue;
        };
        let session = entry.session.upgrade();
        if cell.expire_completion(|| {
            if let Some(session) = session {
                session.record_expired(entry.cell_id.clone());
            }
        }) {
            entries.remove(index);
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cell_actor::CompletionCommit;
    use crate::cell_actor::ObservationDelivery;
    use crate::output::OutputCollector;
    use crate::session_runtime::OutputItem;
    use crate::session_runtime::SessionRuntime;
    use std::sync::Barrier;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn cache(
        results: usize,
        bytes: usize,
        session_results: usize,
        session_bytes: usize,
    ) -> Arc<CompletedCellRetention> {
        Arc::new(CompletedCellRetention {
            state: Mutex::new(VecDeque::new()),
            limits: Limits {
                results,
                bytes,
                session_results,
                session_bytes,
            },
        })
    }

    fn session(cache: &Arc<CompletedCellRetention>) -> SessionRuntime {
        SessionRuntime::new_with_retention(None, Arc::clone(cache))
    }

    fn completed(text: String) -> Arc<CellState> {
        let state = Arc::new(CellState::new(CancellationToken::new()));
        assert_eq!(
            state.commit_completion(
                || CellEvent::Completed {
                    content_items: OutputCollector::Client(vec![OutputItem::InputText { text }]),
                    error_text: None,
                    result_buffered_for: Duration::ZERO,
                    retention: None,
                },
                || {}
            ),
            CompletionCommit::Committed
        );
        state
    }

    fn retain(
        cache: &CompletedCellRetention,
        session: &SessionRuntime,
        id: &str,
        state: &Arc<CellState>,
    ) -> CompletionDelivery {
        cache.deliver_completion(&session.inner, &CellId::new(id), state, None, 0)
    }

    fn expired(session: &SessionRuntime, id: &str) -> bool {
        matches!(
            session.inner.missing_or_expired(&CellId::new(id)),
            super::super::Error::ExpiredCell(_)
        )
    }

    #[test]
    fn session_fifo_then_global_fifo_preserve_other_sessions_until_needed() {
        let cache = cache(3, usize::MAX, 2, usize::MAX);
        let a = session(&cache);
        let b = session(&cache);
        let a1 = completed("a1".into());
        let a2 = completed("a2".into());
        let b1 = completed("b1".into());
        let a3 = completed("a3".into());
        let b2 = completed("b2".into());
        for (session, id, state) in [
            (&a, "a1", &a1),
            (&b, "b1", &b1),
            (&a, "a2", &a2),
            (&a, "a3", &a3),
        ] {
            assert!(matches!(
                retain(&cache, session, id, state),
                CompletionDelivery::Buffered
            ));
        }
        assert!(expired(&a, "a1"));
        assert!(!expired(&b, "b1"));
        assert!(matches!(
            retain(&cache, &b, "b2", &b2),
            CompletionDelivery::Buffered
        ));
        assert!(expired(&b, "b1"));
        assert!(!expired(&a, "a2"));
        assert!(!expired(&a, "a3"));
    }

    #[test]
    fn oversized_result_expires_without_evicting_existing_result() {
        let cache = cache(
            10,
            FIXED_CELL_METADATA_BYTES + 4096,
            10,
            FIXED_CELL_METADATA_BYTES + 4096,
        );
        let a = session(&cache);
        let small = completed("small".into());
        let mut large = String::with_capacity(8192);
        large.push('x');
        let oversized = completed(large);
        assert!(matches!(
            retain(&cache, &a, "small", &small),
            CompletionDelivery::Buffered
        ));
        assert!(matches!(
            retain(&cache, &a, "large", &oversized),
            CompletionDelivery::Expired
        ));
        assert!(expired(&a, "large"));
        assert!(!expired(&a, "small"));
        assert_eq!(cache.state.lock().unwrap().len(), 1);
    }

    #[test]
    fn oversized_metadata_expires_without_evicting_another_session() {
        let cache = cache(
            10,
            FIXED_CELL_METADATA_BYTES * 2,
            10,
            FIXED_CELL_METADATA_BYTES * 2,
        );
        let a = session(&cache);
        let b = session(&cache);
        let first = completed("small".into());
        let oversized = completed("small".into());
        assert!(matches!(
            retain(&cache, &a, "first", &first),
            CompletionDelivery::Buffered
        ));
        assert!(matches!(
            cache.deliver_completion(
                &b.inner,
                &CellId::new("large-id"),
                &oversized,
                None,
                usize::MAX
            ),
            CompletionDelivery::Expired
        ));
        assert!(expired(&b, "large-id"));
        assert!(!expired(&a, "first"));
        assert_eq!(cache.live_reservations(), 1);
    }

    #[test]
    fn claimed_result_reservation_survives_until_observer_drops_it() {
        let cache = cache(1, usize::MAX, 2, usize::MAX);
        let a = session(&cache);
        let b = session(&cache);
        let first = completed("first".into());
        assert!(matches!(
            retain(&cache, &a, "first", &first),
            CompletionDelivery::Buffered
        ));
        let (tx, rx) = oneshot::channel();
        assert!(matches!(
            first.route_observation(tx),
            ObservationDelivery::Delivered
        ));
        let second = completed("second".into());
        assert!(matches!(
            retain(&cache, &b, "second", &second),
            CompletionDelivery::Expired
        ));
        assert!(expired(&b, "second"));
        drop(rx);
        let third = completed("third".into());
        assert!(matches!(
            retain(&cache, &b, "third", &third),
            CompletionDelivery::Buffered
        ));
    }

    #[test]
    fn observer_conversion_transfers_output_and_releases_its_reservation() {
        let cache = cache(1, usize::MAX, 2, usize::MAX);
        let a = session(&cache);
        let b = session(&cache);
        let first = completed("first".into());
        assert!(matches!(
            retain(&cache, &a, "first", &first),
            CompletionDelivery::Buffered
        ));
        let (tx, mut rx) = oneshot::channel();
        assert!(matches!(
            first.route_observation(tx),
            ObservationDelivery::Delivered
        ));
        let event = rx.try_recv().unwrap().unwrap();
        assert_eq!(cache.state.lock().unwrap()[0].lease.strong_count(), 1);
        let response = crate::service::runtime_response(
            &codex_code_mode_protocol::CellId::new("first".into()),
            event,
            codex_code_mode_protocol::CodeModeOutputTruncation::Client,
            None,
        )
        .unwrap();
        assert_eq!(cache.state.lock().unwrap()[0].lease.strong_count(), 0);
        let second = completed("second".into());
        assert!(matches!(
            retain(&cache, &b, "second", &second),
            CompletionDelivery::Buffered
        ));
        assert!(
            matches!(response, codex_code_mode_protocol::RuntimeResponse::Result { content_items, .. }
            if content_items == vec![OutputItem::InputText { text: "first".into() }])
        );
    }

    #[test]
    fn termination_clone_keeps_one_reservation_until_both_copies_drop() {
        let cache = cache(1, usize::MAX, 1, usize::MAX);
        let a = session(&cache);
        let first = completed("first".into());
        assert!(matches!(
            retain(&cache, &a, "first", &first),
            CompletionDelivery::Buffered
        ));
        let termination = first.request_termination();
        let second_copy = first
            .finish_termination(CellEvent::Terminated {
                content_items: OutputCollector::Client(Vec::new()),
            })
            .unwrap();
        drop(termination);
        assert_eq!(cache.state.lock().unwrap()[0].lease.strong_count(), 1);
        drop(second_copy);
        assert_eq!(cache.state.lock().unwrap()[0].lease.strong_count(), 0);
    }

    #[test]
    fn wait_racing_eviction_returns_result_or_explicit_expiry() {
        for _ in 0..100 {
            let cache = cache(1, usize::MAX, 1, usize::MAX);
            let a = session(&cache);
            let first = completed("first".into());
            assert!(matches!(
                retain(&cache, &a, "first", &first),
                CompletionDelivery::Buffered
            ));
            let second = completed("second".into());
            let barrier = Arc::new(Barrier::new(3));
            let (tx, mut rx) = oneshot::channel();
            std::thread::scope(|scope| {
                let observe_barrier = Arc::clone(&barrier);
                let first = Arc::clone(&first);
                scope.spawn(move || {
                    observe_barrier.wait();
                    first.route_observation(tx)
                });
                let retain_barrier = Arc::clone(&barrier);
                let cache = Arc::clone(&cache);
                let a = &a;
                let second = Arc::clone(&second);
                scope.spawn(move || {
                    retain_barrier.wait();
                    retain(&cache, a, "second", &second)
                });
                barrier.wait();
            });
            match rx.try_recv().unwrap() {
                Ok(CellEvent::Completed { .. }) => assert!(!expired(&a, "first")),
                Err(CellError::Closed) => assert!(expired(&a, "first")),
                other => panic!("unexpected observation: {other:?}"),
            }
        }
    }
}
