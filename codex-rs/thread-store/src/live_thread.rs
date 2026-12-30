use codex_rollout::ResponseItemEnvelope;
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use chrono::DateTime;
use chrono::Utc;
use codex_app_server_protocol::ThreadTurnMetadataFileEdit;
use codex_protocol::ThreadId;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::realtime::RealtimeItem;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutPersistenceTelemetry;
use codex_rollout::measure_and_filter_rollout_items;
use codex_rollout::persisted_rollout_item;
use codex_rollout::persisted_rollout_items;
use futures::FutureExt;
use tokio::sync::Mutex;
use tracing::warn;

use crate::AppendThreadItemsParams;
use crate::CreateThreadParams;
use crate::FreezeRolloutSegmentParams;
use crate::FrozenRolloutSegment;
use crate::LoadThreadHistoryParams;
use crate::LocalThreadStore;
use crate::PersistContext;
use crate::ReadThreadParams;
use crate::ResumeThreadParams;
use crate::SegmentCheckpointPersistenceOutcome;
use crate::StoredThread;
use crate::StoredThreadHistory;
use crate::ThreadMetadataPatch;
use crate::ThreadPersistenceMode;
use crate::ThreadStore;
use crate::ThreadStoreCreatePreparation;
use crate::ThreadStoreError;
use crate::ThreadStoreFuture;
use crate::ThreadStoreResult;
use crate::ThreadStoreResumePreparation;
use crate::TouchRootThreadRecencyParams;
use crate::UpdateThreadMetadataParams;
use crate::thread_metadata_sync::ThreadMetadataSync;
use crate::thread_metadata_sync::parse_session_timestamp;

const BACKGROUND_ROOT_RECENCY_INTERVAL: Duration = Duration::from_secs(60 * 60);

// The store looks up the writer even for transient events. Count only records
// eligible for history and never include free-form roles or message text.
fn append_failure_summary(
    items: &[RolloutItem],
    history_mode: ThreadHistoryMode,
) -> (usize, BTreeMap<String, usize>) {
    let mut eligible = 0;
    let mut kinds = BTreeMap::new();
    for item in items {
        eligible += usize::from(persisted_rollout_item(item, history_mode).is_some());
        let kind = match item {
            RolloutItem::ResponseItem(ResponseItemEnvelope {
                item: codex_protocol::models::ResponseItem::Message { role, .. },
                ..
            }) => match role.as_str() {
                "user" => "response.message.user".to_owned(),
                "assistant" => "response.message.assistant".to_owned(),
                "developer" => "response.message.developer".to_owned(),
                "system" => "response.message.system".to_owned(),
                _ => "response.message.other".to_owned(),
            },
            _ => codex_rollout::rollout_item_type(item),
        };
        *kinds.entry(kind).or_default() += 1;
    }
    (eligible, kinds)
}

/// Handle for an active thread's persistence lifecycle.
///
/// `LiveThread` keeps lifecycle decisions with the caller while delegating storage details to
/// [`ThreadStore`]. Local stores may use a rollout file internally and remote stores may use a
/// service, but session code should only need this handle for the active thread.
#[derive(Clone)]
pub struct LiveThread {
    thread_id: ThreadId,
    history_mode: ThreadHistoryMode,
    thread_store: Arc<dyn ThreadStore>,
    /// Local stores reuse a thread ID when a new session takes over its rollout.
    local_writer: Option<crate::local::LocalWriterId>,
    /// Creation time captured by the store, or once at startup when it is unavailable.
    created_at: DateTime<Utc>,
    metadata_sync: Arc<Mutex<ThreadMetadataSync>>,
    persistence_mode: Arc<Mutex<ThreadPersistenceMode>>,
    /// Rejects later persistence after a checkpoint may have committed ambiguously.
    persistence_restart_required: Arc<AtomicBool>,
    root_recency_touch_state: Arc<Mutex<RootRecencyTouchState>>,
    persistence_telemetry: RolloutPersistenceTelemetry,
}

/// Arms the restart fence until checkpoint persistence returns a classified outcome.
struct CheckpointPersistenceRestartGuard {
    restart_required: Arc<AtomicBool>,
    armed: bool,
}

impl CheckpointPersistenceRestartGuard {
    fn new(restart_required: Arc<AtomicBool>) -> Self {
        Self {
            restart_required,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CheckpointPersistenceRestartGuard {
    fn drop(&mut self) {
        if self.armed {
            self.restart_required.store(true, Ordering::Release);
        }
    }
}

/// Tracks descendant activity that still needs to advance the top-level root's recency.
///
/// A store call acknowledges only the generation it observed. Cancellation, errors, and appends
/// that arrive while the store call is in flight therefore remain pending for a later flush.
#[derive(Debug, Default)]
struct RootRecencyTouchState {
    latest_generation: u128,
    acknowledged_generation: u128,
    next_attempt: Option<Instant>,
}

impl RootRecencyTouchState {
    fn record_activity(&mut self) {
        self.latest_generation = self.latest_generation.saturating_add(1);
    }

    fn has_pending_activity(&self) -> bool {
        self.latest_generation != self.acknowledged_generation
    }
}

/// Owns persistence acquisition and its live thread while initialization is still fallible.
///
/// If initialization returns early after persistence has been opened, dropping this guard discards
/// the live writer without forcing lazy in-memory state to become durable. Call [`commit`] once the
/// session owns the live thread for normal operation. Cancellation leaves an in-flight acquisition
/// owned by the guard: cleanup waits for it to finish before discarding any acquired writer.
#[derive(Default)]
pub struct LiveThreadInitGuard {
    live_thread: Option<LiveThread>,
    acquiring: Option<ThreadStoreFuture<'static, LiveThread>>,
}

impl LiveThreadInitGuard {
    pub fn new(live_thread: Option<LiveThread>) -> Self {
        Self {
            live_thread,
            acquiring: None,
        }
    }

    /// Retains the operation even if the caller stops waiting. Store operations may install a
    /// writer before returning or delegate to another runtime, so they cannot simply be dropped.
    pub async fn acquire(
        &mut self,
        acquisition: impl Future<Output = ThreadStoreResult<LiveThread>> + Send + 'static,
    ) -> ThreadStoreResult<LiveThread> {
        assert!(self.live_thread.is_none() && self.acquiring.is_none());
        self.acquiring = Some(Box::pin(acquisition));
        self.finish_acquisition().await?;
        self.live_thread
            .clone()
            .ok_or_else(|| ThreadStoreError::Internal {
                message: "persistence acquisition returned no live thread".to_owned(),
            })
    }

    async fn finish_acquisition(&mut self) -> ThreadStoreResult<()> {
        if let Some(acquiring) = self.acquiring.as_mut() {
            let result = acquiring.await;
            self.acquiring = None;
            self.live_thread = Some(result?);
        }
        Ok(())
    }

    pub fn as_ref(&self) -> Option<&LiveThread> {
        self.live_thread.as_ref()
    }

    pub fn commit(&mut self) {
        self.live_thread = None;
    }

    pub async fn discard(&mut self) -> ThreadStoreResult<()> {
        self.finish_acquisition().await?;
        let Some(live_thread) = self.live_thread.take() else {
            return Ok(());
        };
        live_thread.discard().await
    }
}

impl Drop for LiveThreadInitGuard {
    fn drop(&mut self) {
        if self.live_thread.is_none() && self.acquiring.is_none() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            warn!("failed to discard thread persistence for failed session init: no Tokio runtime");
            return;
        };
        let acquiring = self.acquiring.take();
        let live_thread = self.live_thread.take();
        handle.spawn(async move {
            let live_thread = match acquiring {
                Some(acquiring) => acquiring.await.ok(),
                None => live_thread,
            };
            if let Some(live_thread) = live_thread
                && let Err(err) = live_thread.discard().await
            {
                warn!("failed to discard thread persistence for failed session init: {err}");
            }
        });
    }
}

impl LiveThread {
    /// A nonblocking subscriber for local paginated history, if one is active.
    pub fn file_edit_subscriber(
        &self,
    ) -> Option<impl Fn(&str, Vec<ThreadTurnMetadataFileEdit>) + '_> {
        if self.history_mode != ThreadHistoryMode::Paginated {
            return None;
        }
        let local = self
            .thread_store
            .as_any()
            .downcast_ref::<LocalThreadStore>()?;
        let send = local.turn_changes.get()?;
        Some(move |turn_id: &str, edits| {
            send(crate::TurnChange::FileEdits {
                rollout: self.thread_id,
                turn_id: turn_id.to_owned(),
                edits,
            })
        })
    }

    pub async fn create(
        thread_store: Arc<dyn ThreadStore>,
        params: CreateThreadParams,
    ) -> ThreadStoreResult<Self> {
        Self::create_inner(thread_store, params, /*preparation*/ None).await
    }

    pub async fn create_with_preparation(
        thread_store: Arc<dyn ThreadStore>,
        params: CreateThreadParams,
        preparation: ThreadStoreCreatePreparation,
    ) -> ThreadStoreResult<Self> {
        Self::create_inner(thread_store, params, Some(preparation)).await
    }

    async fn create_inner(
        thread_store: Arc<dyn ThreadStore>,
        params: CreateThreadParams,
        preparation: Option<ThreadStoreCreatePreparation>,
    ) -> ThreadStoreResult<Self> {
        let thread_id = params.thread_id;
        let history_mode = params.history_mode;
        let inherited_preview = if params.forked_from_id.is_some() {
            thread_store
                .read_pending_thread_metadata(thread_id)
                .await?
                .and_then(|patch| patch.preview)
        } else {
            None
        };
        // The first rollout write may happen after the user switches branches.
        let (mut metadata_sync, git_info) =
            ThreadMetadataSync::for_create(&params, inherited_preview.as_deref()).await;
        let created_at_fallback = metadata_sync.initial_created_at().unwrap_or_else(Utc::now);
        let persistence_mode = params.persistence_mode;
        let (timestamp, local_writer) = if let Some(preparation) = preparation {
            thread_store
                .create_thread_with_preparation(params, preparation)
                .await?;
            let timestamp = thread_store
                .read_thread(ReadThreadParams {
                    thread_id,
                    include_archived: true,
                    include_history: false,
                })
                .await
                .ok()
                .map(|thread| thread.created_at);
            (timestamp, None)
        } else if let Some(local) = thread_store.as_any().downcast_ref::<LocalThreadStore>() {
            let (timestamp, writer) = Box::pin(local.create_live_thread(params, git_info)).await?;
            (timestamp, Some(writer))
        } else {
            (
                thread_store
                    .create_thread_with_created_at(params, git_info)
                    .await?,
                None,
            )
        };
        let created_at = match timestamp {
            Some(created_at) => {
                // The metadata patch must preserve the store's creation time.
                metadata_sync.set_initial_created_at(created_at);
                created_at
            }
            None => {
                metadata_sync.clear_initial_timestamps();
                created_at_fallback
            }
        };
        Ok(Self {
            thread_id,
            history_mode,
            thread_store,
            local_writer,
            created_at,
            metadata_sync: Arc::new(Mutex::new(metadata_sync)),
            persistence_mode: Arc::new(Mutex::new(persistence_mode)),
            persistence_restart_required: Arc::new(AtomicBool::new(false)),
            root_recency_touch_state: Arc::new(Mutex::new(RootRecencyTouchState::default())),
            persistence_telemetry: RolloutPersistenceTelemetry::new(thread_id),
        })
    }

    /// Create a child thread with inherited model context already durable.
    ///
    /// The boundary belongs in session metadata before the copied prefix is written so history
    /// projection can distinguish inherited context from the child's own records immediately.
    pub async fn create_with_inherited_model_context(
        thread_store: Arc<dyn ThreadStore>,
        mut params: CreateThreadParams,
        inherited_model_context: &[RolloutItem],
        create_preparation: Option<ThreadStoreCreatePreparation>,
        guard: &mut LiveThreadInitGuard,
    ) -> ThreadStoreResult<Self> {
        let inherited_model_context = inherited_model_context
            .iter()
            .filter(|item| !matches!(item, RolloutItem::SessionMeta(_)))
            .cloned()
            .collect::<Vec<_>>();
        let persisted_prefix_item_count = inherited_model_context
            .iter()
            .filter(|item| persisted_rollout_item(item, params.history_mode).is_some())
            .count();
        let persisted_prefix_item_count =
            u64::try_from(persisted_prefix_item_count).map_err(|_| ThreadStoreError::Internal {
                message: "inherited model context is too large".to_string(),
            })?;
        params.subagent_history_start_ordinal = Some(
            params
                .initial_rollout_ordinal
                .checked_add(1)
                .and_then(|ordinal| ordinal.checked_add(persisted_prefix_item_count))
                .ok_or_else(|| ThreadStoreError::Internal {
                    message: "inherited model context is too large".to_string(),
                })?,
        );
        let live_thread = match create_preparation {
            Some(preparation) => {
                guard
                    .acquire(Self::create_with_preparation(
                        thread_store,
                        params,
                        preparation,
                    ))
                    .await?
            }
            None => guard.acquire(Self::create(thread_store, params)).await?,
        };
        live_thread
            .persist_appended_items(&inherited_model_context)
            .await?;
        Ok(live_thread)
    }

    /// Reopens persistence and returns the replay history selected under writer ownership.
    pub async fn resume(
        thread_store: Arc<dyn ThreadStore>,
        history_mode: ThreadHistoryMode,
        mut params: ResumeThreadParams,
        resume_preparation: Option<ThreadStoreResumePreparation>,
    ) -> ThreadStoreResult<(Self, Arc<Vec<RolloutItem>>)> {
        let thread_id = params.thread_id;
        let metadata = if let Some(local_store) =
            thread_store.as_any().downcast_ref::<LocalThreadStore>()
            && let Some(state_db) = local_store.state_db().await
        {
            let result = state_db.get_thread(thread_id).await;
            if history_mode == ThreadHistoryMode::Paginated {
                result.map_err(|err| ThreadStoreError::Internal {
                    message: format!("failed to read thread metadata for {thread_id}: {err}"),
                })?
            } else {
                result.ok().flatten()
            }
        } else {
            None
        };
        let (history, local_writer) = if let Some(preparation) = resume_preparation {
            let history = thread_store
                .resume_thread_with_preparation(params.clone(), preparation)
                .await?;
            (history, None)
        } else if let Some(local) = thread_store.as_any().downcast_ref::<LocalThreadStore>() {
            let (history, writer) = Box::pin(local.resume_live_thread(params.clone())).await?;
            (history, Some(writer))
        } else {
            (thread_store.resume_thread(params.clone()).await?, None)
        };
        let created_at = metadata
            .as_ref()
            .map(|metadata| metadata.created_at)
            .or_else(|| {
                history.first().and_then(|item| match item {
                    RolloutItem::SessionMeta(meta) if meta.meta.id == thread_id => {
                        parse_session_timestamp(&meta.meta.timestamp)
                    }
                    _ => None,
                })
            })
            .unwrap_or_else(Utc::now);
        params.history = Some(Arc::clone(&history));
        let metadata_for_sync = (history_mode == ThreadHistoryMode::Paginated)
            .then_some(metadata.as_ref())
            .flatten();
        let mut metadata_sync = ThreadMetadataSync::for_resume(&params, metadata_for_sync);
        if metadata.is_some() {
            // Preserve the already published SQLite value for older rollouts whose
            // SessionMeta timestamp differs from their stored creation time.
            metadata_sync.clear_initial_created_at();
        }
        Ok((
            Self {
                thread_id,
                history_mode,
                thread_store,
                local_writer,
                created_at,
                metadata_sync: Arc::new(Mutex::new(metadata_sync)),
                persistence_mode: Arc::new(Mutex::new(ThreadPersistenceMode::Durable)),
                persistence_restart_required: Arc::new(AtomicBool::new(false)),
                root_recency_touch_state: Arc::new(Mutex::new(RootRecencyTouchState::default())),
                persistence_telemetry: RolloutPersistenceTelemetry::new(thread_id),
            },
            history,
        ))
    }

    /// Returns the creation time captured when this persistence handle was opened.
    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    #[tracing::instrument(
        level = "trace",
        skip_all,
        fields(item_count = raw_items.len())
    )]
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "item persistence and metadata publication must observe one persistence mode"
    )]
    pub async fn append_items(&self, raw_items: &[RolloutItem]) -> ThreadStoreResult<()> {
        let persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("append rollout items")?;
        let report = |stage: &'static str| {
            let (eligible_items, item_kinds) = append_failure_summary(raw_items, self.history_mode);
            warn!(
                thread_id = %self.thread_id,
                persistence_mode = ?*persistence_mode,
                history_mode = ?self.history_mode,
                stage,
                eligible_items,
                ?item_kinds,
                "rollout append failed"
            );
        };
        let items = self
            .persist_appended_items(raw_items)
            .await
            .inspect_err(|error| {
                // A stale or missing writer also means this handle lost its append.
                // Never mark a replacement writer or a retryable metadata update.
                if self.history_mode == ThreadHistoryMode::Paginated
                    && let Some(writer) = &self.local_writer
                {
                    writer.write_failed.send_replace(true);
                }
                if self.local_writer.is_some()
                    && matches!(error, ThreadStoreError::ThreadNotFound { .. })
                {
                    report("local_writer_lookup");
                } else {
                    report("store_append");
                }
            })?
            .unwrap_or_else(|| persisted_rollout_items(raw_items, self.history_mode));
        if items.is_empty() {
            return Ok(());
        }
        self.observe_appended_metadata(&items, *persistence_mode)
            .await
            .inspect_err(|_| report("metadata_after_append"))
    }

    async fn observe_appended_metadata(
        &self,
        items: &[RolloutItem],
        persistence_mode: ThreadPersistenceMode,
    ) -> ThreadStoreResult<()> {
        self.root_recency_touch_state.lock().await.record_activity();
        let update = self
            .metadata_sync
            .lock()
            .await
            .observe_appended_items(items);
        if matches!(persistence_mode, ThreadPersistenceMode::Deferred)
            || self.should_defer_rollout_metadata().await
        {
            return Ok(());
        }
        if let Some(update) = update {
            self.thread_store
                .record_thread_metadata(UpdateThreadMetadataParams {
                    thread_id: self.thread_id,
                    patch: update.patch.clone(),
                    include_archived: true,
                })
                .await?;
            self.metadata_sync
                .lock()
                .await
                .mark_pending_update_applied(&update);
        }
        self.flush_pending_root_recency_touch().await;
        Ok(())
    }

    async fn flush_pending_root_recency_touch(&self) {
        let now = Instant::now();
        let attempted_generation = {
            let state = self.root_recency_touch_state.lock().await;
            if !state.has_pending_activity()
                || state
                    .next_attempt
                    .is_some_and(|next_attempt| now < next_attempt)
            {
                return;
            }
            state.latest_generation
        };

        match self
            .thread_store
            .touch_root_thread_recency(TouchRootThreadRecencyParams {
                descendant_thread_id: self.thread_id,
                activity_at: Utc::now(),
                minimum_interval: BACKGROUND_ROOT_RECENCY_INTERVAL,
            })
            .await
        {
            Ok(retry_after) => {
                let retry_after = retry_after.unwrap_or(BACKGROUND_ROOT_RECENCY_INTERVAL);
                let mut state = self.root_recency_touch_state.lock().await;
                if attempted_generation > state.acknowledged_generation {
                    state.acknowledged_generation = attempted_generation;
                    state.next_attempt = now.checked_add(retry_after);
                }
            }
            Err(err) => {
                warn!(
                    "failed to advance root recency for {}: {err}",
                    self.thread_id
                );
            }
        }
    }

    /// Returns the filtered items if sampling already needed to collect them.
    async fn persist_appended_items(
        &self,
        raw_items: &[RolloutItem],
    ) -> ThreadStoreResult<Option<Vec<RolloutItem>>> {
        // Empty appends are intentionally ignored rather than represented as zero-sized batches.
        if raw_items.is_empty() {
            return Ok(None);
        }
        let measured = self
            .persistence_telemetry
            .is_enabled()
            .then(|| measure_and_filter_rollout_items(raw_items, self.history_mode));
        let params = AppendThreadItemsParams {
            thread_id: self.thread_id,
            items: raw_items.to_vec(),
        };
        if let Some(writer) = &self.local_writer {
            let local = self
                .thread_store
                .as_any()
                .downcast_ref::<LocalThreadStore>()
                .expect("only local stores issue writer identities");
            Box::pin(local.append_live_items(params, writer)).await?;
        } else {
            self.thread_store.append_items(params).await?;
        }
        Ok(measured.map(|(items, measurement)| {
            self.persistence_telemetry
                .record_batch(raw_items, &measurement);
            items
        }))
    }

    async fn should_defer_rollout_metadata(&self) -> bool {
        if self.history_mode == ThreadHistoryMode::Paginated
            && let Some(store) = self
                .thread_store
                .as_any()
                .downcast_ref::<LocalThreadStore>()
        {
            store.config.sqlite.prefers_rollback_journal().await
        } else {
            false
        }
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "the durable transition must serialize with other persistence-mode operations"
    )]
    pub async fn persist(&self, context: PersistContext) -> ThreadStoreResult<()> {
        let mut persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("persist the thread")?;
        if context == PersistContext::ThreadPreparation
            && matches!(*persistence_mode, ThreadPersistenceMode::Deferred)
        {
            // Preparation must not publish a deferred thread's buffered metadata.
            return self.thread_store.flush_thread(self.thread_id).await;
        }
        if context.allows_background_persistence() {
            if self.should_defer_rollout_metadata().await {
                self.thread_store
                    .persist_thread(self.thread_id, context)
                    .await?;
                *persistence_mode = ThreadPersistenceMode::Durable;
                return Ok(());
            }
            let update = self
                .metadata_sync
                .lock()
                .await
                .take_pending_update_for_existing_history();
            self.apply_pending_metadata_update(update, context).await?;
        }
        self.thread_store
            .persist_thread(self.thread_id, context)
            .await?;
        *persistence_mode = ThreadPersistenceMode::Durable;
        drop(persistence_mode);
        let update = self.metadata_sync.lock().await.take_pending_update();
        self.apply_pending_metadata_update(update, context).await?;
        self.flush_pending_root_recency_touch().await;
        Ok(())
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "sealing and metadata publication must observe one persistence mode"
    )]
    pub async fn seal_realtime_items(&self, items: Vec<RealtimeItem>) -> ThreadStoreResult<()> {
        if self.thread_store.uses_separate_realtime_frame_store() {
            return self
                .thread_store
                .seal_realtime_items(self.thread_id, items)
                .await;
        }
        if items.last().is_some_and(|item| {
            matches!(
                item.content,
                codex_protocol::realtime::RealtimeItemContent::SessionInputSaved {
                    reason: codex_protocol::realtime::SessionInputReason::SessionEnd,
                    ..
                }
            )
        }) {
            let persistence_mode = self.persistence_mode.lock().await;
            self.ensure_persistence_available("seal realtime items")?;
            self.thread_store
                .seal_realtime_items(self.thread_id, items.clone())
                .await?;
            let records = items
                .into_iter()
                .map(RolloutItem::RealtimeItem)
                .collect::<Vec<_>>();
            self.observe_appended_metadata(&records, *persistence_mode)
                .await?;
            return Ok(());
        }
        let records: Vec<_> = items.into_iter().map(RolloutItem::RealtimeItem).collect();
        self.append_items(&records).await?;
        self.flush().await
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "sealing and metadata publication must observe one persistence mode"
    )]
    pub async fn seal_realtime_input(
        &self,
        frames: Vec<RealtimeItem>,
        input: ResponseItemEnvelope,
    ) -> ThreadStoreResult<()> {
        let persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("seal realtime input")?;
        let record = RolloutItem::ResponseItem(input.clone());
        self.thread_store
            .seal_realtime_input(self.thread_id, frames, input)
            .await?;
        // The store owns the idempotent acceptance barrier. Apply append-derived
        // metadata afterward so retrying a failed metadata update cannot append again.
        self.observe_appended_metadata(&[record], *persistence_mode)
            .await
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "flush and metadata publication must observe one persistence mode"
    )]
    pub async fn flush(&self) -> ThreadStoreResult<()> {
        let persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("flush the thread")?;
        self.thread_store.flush_thread(self.thread_id).await?;
        if matches!(*persistence_mode, ThreadPersistenceMode::Deferred) {
            return Ok(());
        }
        drop(persistence_mode);
        self.flush_pending_metadata_update_for_existing_history()
            .await?;
        self.flush_pending_root_recency_touch().await;
        Ok(())
    }

    /// Returns whether this thread should remain memory-only until explicitly persisted.
    pub async fn is_persistence_deferred(&self) -> bool {
        matches!(
            *self.persistence_mode.lock().await,
            ThreadPersistenceMode::Deferred
        )
    }

    /// Freezes the current local prefix for compaction or a full-history fork.
    ///
    /// Remote stores do not expose local rollout segments and return `Ok(None)`.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "segment freezing must serialize with persistence-mode transitions"
    )]
    pub async fn freeze_local_segment(
        &self,
        params: FreezeRolloutSegmentParams,
    ) -> ThreadStoreResult<Option<FrozenRolloutSegment>> {
        let mut persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("freeze a rollout segment")?;
        let Some(local_store) = self
            .thread_store
            .as_any()
            .downcast_ref::<LocalThreadStore>()
        else {
            return Ok(None);
        };
        let freeze_result = local_store
            .freeze_thread_segment(self.thread_id, params)
            .await;
        if matches!(
            local_store.live_persistence_mode(self.thread_id).await,
            Some(ThreadPersistenceMode::Durable)
        ) {
            *persistence_mode = ThreadPersistenceMode::Durable;
        }
        let frozen = freeze_result.map(Some)?;
        drop(persistence_mode);
        self.flush_pending_metadata_update().await?;
        self.flush_pending_root_recency_touch().await;
        Ok(frozen)
    }

    /// Persists a complete segment-state checkpoint without interpreting an ordinary write error
    /// as proof that the checkpoint was not published.
    pub async fn persist_segment_checkpoint(
        &self,
        params: FreezeRolloutSegmentParams,
    ) -> SegmentCheckpointPersistenceOutcome {
        let live_thread = self.clone();
        let checkpoint_owner = tokio::spawn(async move {
            let result = AssertUnwindSafe(live_thread.persist_segment_checkpoint_inner(params))
                .catch_unwind()
                .await;
            match result {
                Ok(outcome) => outcome,
                Err(_) => {
                    let _ = live_thread.require_restart_and_discard().await;
                    SegmentCheckpointPersistenceOutcome::Indeterminate {
                        error: ThreadStoreError::Internal {
                            message: format!(
                                "checkpoint persistence owner for thread {} panicked at an indeterminate commit point",
                                live_thread.thread_id
                            ),
                        },
                    }
                }
            }
        });
        match checkpoint_owner.await {
            Ok(outcome) => outcome,
            Err(error) => {
                let _ = self.require_restart_and_discard().await;
                SegmentCheckpointPersistenceOutcome::Indeterminate {
                    error: ThreadStoreError::Internal {
                        message: format!(
                            "checkpoint persistence owner for thread {} failed: {error}",
                            self.thread_id
                        ),
                    },
                }
            }
        }
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "checkpoint persistence must serialize with persistence-mode transitions"
    )]
    async fn persist_segment_checkpoint_inner(
        &self,
        params: FreezeRolloutSegmentParams,
    ) -> SegmentCheckpointPersistenceOutcome {
        let mut persistence_mode = self.persistence_mode.lock().await;
        if let Err(error) = self.ensure_persistence_available("persist a segment checkpoint") {
            return SegmentCheckpointPersistenceOutcome::Indeterminate { error };
        }
        let mut restart_guard =
            CheckpointPersistenceRestartGuard::new(Arc::clone(&self.persistence_restart_required));
        let raw_items = params.initial_items().to_vec();
        let outcome = self
            .thread_store
            .persist_segment_checkpoint(self.thread_id, params)
            .await;
        let persisted_items = if matches!(outcome, SegmentCheckpointPersistenceOutcome::Committed) {
            let (items, measurement) = if self.persistence_telemetry.is_enabled() {
                let (items, measurement) =
                    measure_and_filter_rollout_items(raw_items.as_slice(), self.history_mode);
                (items, Some(measurement))
            } else {
                (
                    persisted_rollout_items(raw_items.as_slice(), self.history_mode),
                    None,
                )
            };
            if let Some(measurement) = measurement.as_ref() {
                self.persistence_telemetry
                    .record_batch(raw_items.as_slice(), measurement);
            }
            Some(items)
        } else {
            None
        };
        if let Some(local_store) = self
            .thread_store
            .as_any()
            .downcast_ref::<LocalThreadStore>()
            && matches!(
                local_store.live_persistence_mode(self.thread_id).await,
                Some(ThreadPersistenceMode::Durable)
            )
        {
            *persistence_mode = ThreadPersistenceMode::Durable;
        }
        match &outcome {
            SegmentCheckpointPersistenceOutcome::Indeterminate { .. } => {
                self.persistence_restart_required
                    .store(true, Ordering::Release);
                let _ = self.thread_store.discard_thread(self.thread_id).await;
            }
            SegmentCheckpointPersistenceOutcome::NotCommitted { .. } => restart_guard.disarm(),
            SegmentCheckpointPersistenceOutcome::Committed => {
                if let Some(items) = persisted_items
                    && !items.is_empty()
                {
                    self.metadata_sync
                        .lock()
                        .await
                        .observe_appended_items(items.as_slice());
                }
                if let Err(error) = self.flush_pending_metadata_update().await {
                    warn!(%error, "segment-state checkpoint committed but metadata publication failed");
                }
                restart_guard.disarm();
            }
        }
        outcome
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "shutdown must serialize its metadata decision with persistence-mode transitions"
    )]
    pub async fn shutdown(&self) -> ThreadStoreResult<()> {
        let persistence_mode = self.persistence_mode.lock().await;
        self.ensure_persistence_available("shut down thread persistence")?;
        let metadata_result = if matches!(*persistence_mode, ThreadPersistenceMode::Durable) {
            self.flush_pending_metadata_update_for_existing_history()
                .await
        } else {
            Ok(())
        };
        if matches!(*persistence_mode, ThreadPersistenceMode::Durable) {
            self.flush_pending_root_recency_touch().await;
        }
        let shutdown_result = self.thread_store.shutdown_thread(self.thread_id).await;
        match (metadata_result, shutdown_result) {
            (Err(metadata_error), Err(shutdown_error)) => Err(ThreadStoreError::Internal {
                message: format!(
                    "thread metadata update failed: {metadata_error}; thread shutdown failed: {shutdown_error}"
                ),
            }),
            (Err(metadata_error), Ok(())) => Err(metadata_error),
            (Ok(()), result) => result,
        }
    }

    pub async fn discard(&self) -> ThreadStoreResult<()> {
        self.thread_store.discard_thread(self.thread_id).await
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "restart fencing and writer discard must exclude concurrent persistence"
    )]
    async fn require_restart_and_discard(&self) -> ThreadStoreResult<()> {
        self.persistence_restart_required
            .store(true, Ordering::Release);
        let _persistence_mode = self.persistence_mode.lock().await;
        self.thread_store.discard_thread(self.thread_id).await
    }

    fn ensure_persistence_available(&self, operation: &str) -> ThreadStoreResult<()> {
        if self.persistence_restart_required() {
            return Err(ThreadStoreError::Conflict {
                message: format!(
                    "cannot {operation} for thread {}; history persistence is indeterminate and the thread must be restarted",
                    self.thread_id
                ),
            });
        }
        Ok(())
    }

    /// Reports a failed local history write, independently of a checkpoint in progress.
    pub fn write_failed(&self) -> bool {
        self.local_writer
            .as_ref()
            .is_some_and(|writer| *writer.write_failed.borrow())
    }

    /// Waits for a failed write on this recorder, including across segment rotations.
    pub async fn wait_for_write_failure(&self) {
        let Some(writer) = &self.local_writer else {
            return std::future::pending().await;
        };
        let mut failure = writer.write_failed.subscribe();
        // The borrowed writer keeps the sender alive for the entire wait.
        let _ = failure.wait_for(|failed| *failed).await;
    }

    /// Returns whether history publication lost a durability acknowledgement.
    ///
    /// Session code uses the same fence before starting a new turn so cancellation of the
    /// compaction caller cannot hide an indeterminate background publication.
    pub fn persistence_restart_required(&self) -> bool {
        self.persistence_restart_required.load(Ordering::Acquire) || self.write_failed()
    }

    pub async fn load_history(
        &self,
        include_archived: bool,
    ) -> ThreadStoreResult<StoredThreadHistory> {
        self.thread_store
            .load_history(LoadThreadHistoryParams {
                thread_id: self.thread_id,
                include_archived,
            })
            .await
    }

    pub async fn read_thread(
        &self,
        include_archived: bool,
        include_history: bool,
    ) -> ThreadStoreResult<StoredThread> {
        self.thread_store
            .read_thread(ReadThreadParams {
                thread_id: self.thread_id,
                include_archived,
                include_history,
            })
            .await
    }

    pub async fn update_memory_mode(
        &self,
        mode: ThreadMemoryMode,
        include_archived: bool,
    ) -> ThreadStoreResult<()> {
        self.flush_pending_metadata_update().await?;
        self.thread_store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: self.thread_id,
                patch: ThreadMetadataPatch {
                    memory_mode: Some(mode),
                    ..Default::default()
                },
                include_archived,
            })
            .await?;
        Ok(())
    }

    /// Updates metadata while preserving this API's materialized-thread contract.
    ///
    /// Stores may successfully return no thread for a no-op update, so this reads the thread as a
    /// fallback in that case.
    pub async fn update_metadata(
        &self,
        patch: ThreadMetadataPatch,
        include_archived: bool,
    ) -> ThreadStoreResult<StoredThread> {
        self.flush_pending_metadata_update().await?;
        let updated = self
            .thread_store
            .update_thread_metadata(UpdateThreadMetadataParams {
                thread_id: self.thread_id,
                patch,
                include_archived,
            })
            .await?;
        match updated {
            Some(thread) => Ok(thread),
            None => {
                self.read_thread(include_archived, /*include_history*/ false)
                    .await
            }
        }
    }

    /// Returns the live local rollout path for legacy local-only callers.
    ///
    /// Remote stores do not expose rollout files, so they return `Ok(None)`.
    pub async fn local_rollout_path(&self) -> ThreadStoreResult<Option<PathBuf>> {
        let Some(local_store) = self
            .thread_store
            .as_any()
            .downcast_ref::<LocalThreadStore>()
        else {
            return Ok(None);
        };
        local_store
            .live_rollout_path(self.thread_id)
            .await
            .map(Some)
    }

    /// Selects a local feedback input only after its writer has materialized it.
    pub async fn feedback_rollout_path(&self) -> ThreadStoreResult<Option<PathBuf>> {
        let Some(local_store) = self
            .thread_store
            .as_any()
            .downcast_ref::<LocalThreadStore>()
        else {
            return Ok(None);
        };
        local_store.feedback_rollout_path(self.thread_id).await
    }

    async fn flush_pending_metadata_update(&self) -> ThreadStoreResult<()> {
        let update = self.metadata_sync.lock().await.take_pending_update();
        self.apply_pending_metadata_update(update, PersistContext::Standard)
            .await
    }

    async fn flush_pending_metadata_update_for_existing_history(&self) -> ThreadStoreResult<()> {
        let update = self
            .metadata_sync
            .lock()
            .await
            .take_pending_update_for_existing_history();
        self.apply_pending_metadata_update(update, PersistContext::Standard)
            .await
    }

    async fn apply_pending_metadata_update(
        &self,
        update: Option<crate::thread_metadata_sync::PendingThreadMetadataPatch>,
        context: PersistContext,
    ) -> ThreadStoreResult<()> {
        let Some(update) = update else {
            return Ok(());
        };
        let params = UpdateThreadMetadataParams {
            thread_id: self.thread_id,
            patch: update.patch.clone(),
            include_archived: true,
        };
        if context == PersistContext::Standard {
            self.thread_store.update_thread_metadata(params).await?;
        } else {
            self.thread_store.record_thread_metadata(params).await?;
        }
        self.metadata_sync
            .lock()
            .await
            .mark_pending_update_applied(&update);
        Ok(())
    }
}

#[cfg(test)]
#[path = "live_thread_tests.rs"]
mod tests;
