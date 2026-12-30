use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;

use codex_app_server_protocol::ThreadItemPayload;
use codex_protocol::RolloutId;
use codex_protocol::SegmentId;
use codex_protocol::ThreadId;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_rollout::ModelContextScan;
use codex_rollout::ModelContextScanProgress;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use codex_rollout::RolloutRecorder;

mod ancestor_reads;
mod history_page_walk;
pub(super) use ancestor_reads::AncestorReads;
pub(super) use ancestor_reads::ExcludedAncestor;
pub(super) use history_page_walk::HistoryPageWalk;
pub(super) use history_page_walk::WalkStep;

use super::LocalThreadStore;
use super::RolloutWriterReservation;
use super::goal_supervisor_history_repair::GoalSupervisorLineageProvenance;
use super::goal_supervisor_history_repair::repair_legacy_goal_supervisor_lines_with_provenance;
use super::thread_rollout_resolver;
use crate::ForkBoundary;
use crate::StoredThreadItem;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

/// One immutable physical range contributing to a logical paginated history.
///
/// A thread may contribute multiple ranges after rollout rotation. Their ordinal ranges do not
/// overlap, so the existing `(physical_thread_id, rollout_ordinal)` cursor remains unambiguous.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct RolloutLineageSegment {
    /// Stable thread identity from the segment's `SessionMeta`.
    pub(super) thread_id: ThreadId,
    /// Concrete rollout filename/projection identity.
    pub(super) rollout_id: ThreadId,
    pub(super) segment_id: Option<SegmentId>,
    pub(super) rollout_path: PathBuf,
    pub(super) start_ordinal: u64,
    /// First local ordinal before attached-history visibility trims this segment.
    pub(super) physical_start_ordinal: u64,
    /// Visibility and optional trimmed start for attached-thread history pages.
    pub(super) history_page_visible: bool,
    pub(super) history_page_start: Option<u64>,
    pub(super) end_ordinal_exclusive: Option<u64>,
    /// End of the consumed decoded JSONL prefix.
    ///
    /// Compressed rollout files cannot use this value as a file seek offset. Keeping it separate
    /// from `end_byte_offset` preserves an authoritative `HistoryPosition` for consumers that
    /// decode the complete file before applying the boundary.
    pub(super) jsonl_end_byte_offset: Option<u64>,
    pub(super) end_byte_offset: Option<u64>,
    /// Whether the byte offset was recorded in a HistoryPosition rather than derived from an ordinal.
    pub(super) byte_boundary_recorded: bool,
    /// Physical file length observed when this segment was resolved.
    pub(super) physical_size: Option<u64>,
    pub(super) filter_texts: Vec<String>,
    /// Provenance inherited before this physical segment's `SessionMeta` is applied.
    pub(super) goal_supervisor_provenance: GoalSupervisorLineageProvenance,
    /// Whether this segment was reached through upstream `SessionMeta.history_base`.
    pub(super) uses_history_base: bool,
    /// Whether this segment crosses a fork or user-message boundary.
    pub(super) uses_fork_boundary: bool,
}

/// Ordered physical rollout ranges contributing to one logical history.
///
/// `SessionMeta.history_base` and `RolloutReference` are normalized here so pagination and
/// model-context reconstruction use the same bounded physical segments.
#[derive(Clone, Debug)]
pub(super) struct RolloutLineage {
    /// Physical rollout selected for the logical thread when this lineage was resolved.
    ///
    /// Pagination cursors bind to this identity so replacing a thread's selected rollout cannot
    /// reinterpret an ordinal from the previous rollout as a position in the replacement.
    pub(super) root_rollout_id: RolloutId,
    pub(super) segments: Vec<RolloutLineageSegment>,
    pub(super) reads: AncestorReads,
    /// Visibility includes authenticated ancestors even if their segments were trimmed.
    pub(super) has_attached_visibility: bool,
    requested_thread_id: ThreadId,
    mode: LineageResolutionMode,
    offset_mode: LineageOffsetMode,
    leaf_path: PathBuf,
    leaf_cutoff: Option<HistoryPosition>,
    excluded: Vec<ExcludedAncestor>,
    retry_source_stamp: Option<RetrySourceStamp>,
}

/// Detects a supported writer changing the selected source while fork reservations are released.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RetrySourceStamp {
    len: u64,
    modified: std::time::SystemTime,
    sha256: [u8; 32],
    #[cfg(unix)]
    unix_identity: (u64, u64, i64, i64),
}

impl RetrySourceStamp {
    #[cfg(unix)]
    pub(super) fn matches_metadata(&self, metadata: &std::fs::Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;

        metadata.file_type().is_file()
            && metadata.len() == self.len
            && metadata
                .modified()
                .is_ok_and(|modified| modified == self.modified)
            && (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ) == self.unix_identity
    }

    async fn read(path: &Path) -> ThreadStoreResult<Self> {
        Self::read_file(path.to_owned()).await
    }

    async fn read_file(path: PathBuf) -> ThreadStoreResult<Self> {
        let (cancel, receiver) = tokio::sync::oneshot::channel::<()>();
        let result =
            tokio::task::spawn_blocking(move || Self::read_blocking(&path, || cancel.is_closed()))
                .await
                .map_err(|err| lineage_io_error(io::Error::other(err)))?;
        drop(receiver);
        result
    }

    fn read_blocking(path: &Path, cancelled: impl Fn() -> bool) -> ThreadStoreResult<Self> {
        use sha2::Digest;
        let mut file = std::fs::File::open(path).map_err(lineage_io_error)?;
        let metadata = file.metadata().map_err(lineage_io_error)?;
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let mut digest = sha2::Sha256::new();
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut bytes_read = 0_u64;
        loop {
            if cancelled() {
                return Err(lineage_io_error(io::Error::other(
                    "source hashing cancelled",
                )));
            }
            let count = file.read(&mut buffer).map_err(lineage_io_error)?;
            if count == 0 {
                break;
            }
            bytes_read =
                bytes_read
                    .checked_add(count as u64)
                    .ok_or_else(|| ThreadStoreError::Internal {
                        message: "fork source length overflow".to_string(),
                    })?;
            digest.update(&buffer[..count]);
        }
        let current = std::fs::metadata(path).map_err(lineage_io_error)?;
        let stamp = Self {
            len: metadata.len(),
            modified: metadata.modified().map_err(lineage_io_error)?,
            sha256: digest.finalize().into(),
            #[cfg(unix)]
            unix_identity: (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ),
        };
        if bytes_read != stamp.len
            || current.len() != stamp.len
            || current.modified().map_err(lineage_io_error)? != stamp.modified
        {
            return Err(ThreadStoreError::Conflict {
                message: "fork source changed while hashing".to_string(),
            });
        }
        #[cfg(unix)]
        if (
            current.dev(),
            current.ino(),
            current.ctime(),
            current.ctime_nsec(),
        ) != stamp.unix_identity
        {
            return Err(ThreadStoreError::Conflict {
                message: "fork source changed while hashing".to_string(),
            });
        }
        Ok(stamp)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LineageResolutionMode {
    ModelContext,
    HistoryPage,
}

/// A clean lineage prepared in one bounded-buffer pass per physical segment.
pub(super) struct PreparedForkLineage {
    pub(super) lineage: RolloutLineage,
    pub(super) model_context: Vec<RolloutItem>,
    pub(super) full_history: Option<Vec<RolloutItem>>,
    pub(super) session_meta: SessionMetaLine,
    pub(super) source_projection_was_missing: bool,
}

/// One boundary-authenticated same-thread prefix for an indexed explicit fork.
///
/// The prefix records are parsed while verifying the SQLite byte and ordinal boundary. Fork
/// context reconstruction and immutable publication consume these records directly so neither
/// operation reopens the selected physical segment.
pub(super) struct BoundedSameThreadPrefix {
    pub(super) segment: RolloutLineageSegment,
    pub(super) lines: Vec<RolloutLine>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LineageOffsetMode {
    Resolve,
    Deferred,
}

impl LocalThreadStore {
    pub(super) async fn validate_fork_retry_graph(
        &self,
        thread_id: ThreadId,
        path: &Path,
        original: &RolloutLineage,
        excluded: &[ExcludedAncestor],
        reservation: &RolloutWriterReservation,
    ) -> ThreadStoreResult<()> {
        let mut lineage = self
            .resolve_rollout_lineage_from_path_with_mode(
                thread_id,
                path.to_path_buf(),
                LineageResolutionMode::ModelContext,
                None,
                excluded,
                LineageOffsetMode::Resolve,
            )
            .await?;
        lineage.retry_source_stamp = Some(RetrySourceStamp::read(path).await?);
        for segment in &lineage.segments {
            if rollout_path_is_compressed(&segment.rollout_path)
                && tokio::fs::try_exists(codex_rollout::plain_rollout_path(&segment.rollout_path))
                    .await
                    .map_err(lineage_io_error)?
            {
                return Err(ThreadStoreError::Conflict {
                    message:
                        "history repair cannot bind a compressed retry while a plain sibling exists"
                            .to_string(),
                });
            }
        }
        if !original.matches_retry(&lineage)
            || lineage
                .segments
                .iter()
                .any(|segment| !reservation.contains(segment.thread_id))
        {
            return Err(ThreadStoreError::Conflict {
                message: "fork lineage changed while reacquiring history repair ownership"
                    .to_string(),
            });
        }
        Ok(())
    }

    pub(super) async fn resolve_rollout_lineage(
        &self,
        requested_thread_id: ThreadId,
    ) -> ThreadStoreResult<RolloutLineage> {
        self.resolve_rollout_lineage_with_offsets(
            requested_thread_id,
            LineageResolutionMode::ModelContext,
            LineageOffsetMode::Resolve,
        )
        .await
    }

    /// Authenticates lineage heads; consumers authenticate byte boundaries only when read.
    pub(super) async fn resolve_rollout_lineage_deferred(
        &self,
        requested_thread_id: ThreadId,
    ) -> ThreadStoreResult<RolloutLineage> {
        self.resolve_rollout_lineage_with_offsets(
            requested_thread_id,
            LineageResolutionMode::HistoryPage,
            LineageOffsetMode::Deferred,
        )
        .await
    }

    async fn resolve_rollout_lineage_with_offsets(
        &self,
        requested_thread_id: ThreadId,
        mode: LineageResolutionMode,
        offset_mode: LineageOffsetMode,
    ) -> ThreadStoreResult<RolloutLineage> {
        let resolved =
            thread_rollout_resolver::resolve_current_including_archived(self, requested_thread_id)
                .await?
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
        self.resolve_rollout_lineage_from_path_with_mode(
            requested_thread_id,
            resolved.path,
            mode,
            None,
            &[],
            offset_mode,
        )
        .await
    }

    pub(super) async fn resolve_rollout_lineage_for_history_page(
        &self,
        requested_thread_id: ThreadId,
    ) -> ThreadStoreResult<RolloutLineage> {
        let resolved =
            thread_rollout_resolver::resolve_current_including_archived(self, requested_thread_id)
                .await?
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
        self.resolve_rollout_lineage_from_path_with_mode(
            requested_thread_id,
            resolved.path,
            LineageResolutionMode::HistoryPage,
            None,
            &[],
            LineageOffsetMode::Resolve,
        )
        .await
    }

    /// Resolves the lineage rooted at one explicit physical rollout rather than the thread's
    /// currently selected rollout.
    pub(super) async fn resolve_rollout_lineage_from_path(
        &self,
        requested_thread_id: ThreadId,
        rollout_path: &Path,
    ) -> ThreadStoreResult<RolloutLineage> {
        self.resolve_rollout_lineage_from_path_with_mode(
            requested_thread_id,
            rollout_path.to_path_buf(),
            LineageResolutionMode::ModelContext,
            None,
            &[],
            LineageOffsetMode::Resolve,
        )
        .await
    }

    pub(super) async fn resolve_reserved_history_page_lineage(
        &self,
        requested_thread_id: ThreadId,
        root: &RolloutLineageSegment,
        expected_rollout_id: RolloutId,
        reservation: &RolloutWriterReservation,
    ) -> ThreadStoreResult<RolloutLineage> {
        if root.thread_id != requested_thread_id
            || root.rollout_id != expected_rollout_id
            || codex_rollout::existing_rollout_path(root.rollout_path.as_path())
                .await
                .as_deref()
                != Some(root.rollout_path.as_path())
        {
            return Err(malformed_lineage(
                requested_thread_id,
                "reserved root identity changed",
            ));
        }
        let visible = self
            .resolve_rollout_lineage_from_path_with_mode(
                requested_thread_id,
                root.rollout_path.clone(),
                LineageResolutionMode::HistoryPage,
                None,
                &[],
                LineageOffsetMode::Resolve,
            )
            .await?;
        if visible.root_rollout_id != expected_rollout_id
            || !reservation.contains(requested_thread_id)
            || visible
                .segments
                .iter()
                .any(|segment| !reservation.contains(segment.thread_id))
        {
            return Err(malformed_lineage(
                requested_thread_id,
                "reserved visibility lineage changed",
            ));
        }
        Ok(visible)
    }

    async fn resolve_rollout_lineage_from_path_with_mode(
        &self,
        requested_thread_id: ThreadId,
        path: PathBuf,
        mode: LineageResolutionMode,
        leaf_cutoff: Option<HistoryPosition>,
        excluded: &[ExcludedAncestor],
        offset_mode: LineageOffsetMode,
    ) -> ThreadStoreResult<RolloutLineage> {
        let path = if tokio::fs::symlink_metadata(&path)
            .await
            .is_ok_and(|metadata| metadata.is_file())
        {
            path
        } else {
            codex_rollout::existing_rollout_path(&path)
                .await
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?
        };
        let session_meta = codex_rollout::read_session_meta_line_exact(&path)
            .await
            .map_err(lineage_io_error)?;
        if session_meta.meta.id != requested_thread_id {
            return Err(malformed_lineage(
                requested_thread_id,
                "source rollout belongs to another thread",
            ));
        }
        let rollout_id = thread_rollout_resolver::rollout_id_from_path_or_legacy_thread_id(
            &path,
            requested_thread_id,
            ThreadHistoryMode::Paginated,
        )?;
        let leaf_path = path.clone();
        let mut excluded = excluded.to_vec();
        let (segments, has_attached_visibility, references) = loop {
            let mut active_paths = HashSet::new();
            let mut references = HashMap::new();
            let mut failed = None;
            let result = resolve_path(
                self,
                requested_thread_id,
                rollout_id,
                path.clone(),
                leaf_cutoff,
                /*inherited_filter_texts*/ None,
                /*graph_depth*/ 0,
                mode,
                &mut active_paths,
                &excluded,
                &mut references,
                &mut failed,
                offset_mode,
            )
            .await;
            match result {
                Ok((segments, has_attached_visibility)) => {
                    break (segments, has_attached_visibility, references);
                }
                Err(error) => {
                    let Some((failed_path, cutoff)) = failed else {
                        return Err(excluded
                            .last()
                            .map_or(error, ExcludedAncestor::original_error));
                    };
                    let Some(reference) = references.get(&failed_path).cloned() else {
                        return Err(error);
                    };
                    if ExcludedAncestor::path_for(&excluded, &reference).is_some() {
                        return Err(excluded
                            .last()
                            .map_or(error, ExcludedAncestor::original_error));
                    }
                    let canonical = tokio::fs::canonicalize(&failed_path)
                        .await
                        .unwrap_or(failed_path);
                    excluded.push(ExcludedAncestor::new(reference, canonical, cutoff, error));
                }
            }
        };
        Ok(RolloutLineage {
            root_rollout_id: rollout_id,
            reads: AncestorReads::new(&segments, references),
            segments,
            has_attached_visibility,
            requested_thread_id,
            mode,
            offset_mode,
            leaf_path,
            leaf_cutoff,
            excluded,
            retry_source_stamp: None,
        })
    }

    pub(super) async fn resolve_rollout_lineage_for_reference(
        &self,
        requested_thread_id: ThreadId,
        expected_rollout_id: Option<codex_protocol::RolloutId>,
    ) -> ThreadStoreResult<(RolloutLineage, RolloutWriterReservation, bool)> {
        self.resolve_rollout_lineage_for_reference_retry(
            requested_thread_id,
            expected_rollout_id,
            &[],
            None,
        )
        .await
    }

    pub(super) async fn resolve_rollout_lineage_for_reference_retry(
        &self,
        requested_thread_id: ThreadId,
        expected_rollout_id: Option<codex_protocol::RolloutId>,
        excluded: &[ExcludedAncestor],
        original: Option<&RolloutLineage>,
    ) -> ThreadStoreResult<(RolloutLineage, RolloutWriterReservation, bool)> {
        let mut thread_ids = vec![requested_thread_id];
        let mut source_projection_state = None;
        loop {
            let reservation = self.reserve_rollout_writers(thread_ids.as_slice()).await?;
            let mut source = thread_rollout_resolver::resolve_current_including_archived(
                self,
                requested_thread_id,
            )
            .await?;
            if source.is_none() {
                // A deferred empty thread has no rollout path until persistence runs. Materialize
                // only that missing source while its writer is reserved; persisting an existing
                // source here would repair stale projection state before fork fallback inspects it.
                match super::live_writer::persist_thread_reserved(self, requested_thread_id).await {
                    Ok(()) | Err(ThreadStoreError::ThreadNotFound { .. }) => {}
                    Err(error) => return Err(error),
                }
                source = thread_rollout_resolver::resolve_current_including_archived(
                    self,
                    requested_thread_id,
                )
                .await?;
            }
            let source = source
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
            if expected_rollout_id.is_some_and(|expected| expected != source.rollout_id) {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!(
                        "rollout path does not select the current rollout for thread {requested_thread_id}"
                    ),
                });
            }
            super::helpers::scoped_reference_rollout_path(
                self.config.codex_home.as_path(),
                source.path.as_path(),
            )?;
            if source_projection_state
                .as_ref()
                .is_none_or(|(rollout_id, _)| *rollout_id != source.rollout_id)
            {
                source_projection_state = Some((
                    source.rollout_id,
                    super::thread_history::projection_state(self, source.rollout_id)
                        .await?
                        .is_none(),
                ));
            }
            let mut lineage = self
                .resolve_rollout_lineage_from_path_with_mode(
                    requested_thread_id,
                    source.path.clone(),
                    LineageResolutionMode::ModelContext,
                    None,
                    excluded,
                    LineageOffsetMode::Resolve,
                )
                .await?;
            lineage.retry_source_stamp = Some(RetrySourceStamp::read(&source.path).await?);
            if original.is_some_and(|original| !original.matches_retry(&lineage)) {
                return Err(ThreadStoreError::Conflict {
                    message: "fork source or lineage changed while reacquiring writer reservations"
                        .to_string(),
                });
            }
            let mut discovered_ids = lineage
                .segments
                .iter()
                .map(|segment| segment.thread_id)
                .collect::<Vec<_>>();
            discovered_ids.push(requested_thread_id);
            discovered_ids.sort_unstable_by_key(ThreadId::to_string);
            discovered_ids.dedup();
            if discovered_ids
                .iter()
                .all(|thread_id| reservation.contains(*thread_id))
            {
                let mut lineage = self
                    .materialize_rollout_lineage_for_reference(
                        requested_thread_id,
                        lineage,
                        &reservation,
                    )
                    .await?;
                lineage.retry_source_stamp =
                    Some(RetrySourceStamp::read(&lineage.leaf_path).await?);
                if original.is_some_and(|original| !original.matches_retry(&lineage)) {
                    return Err(ThreadStoreError::Conflict {
                        message: "fork source or lineage changed during reservation revalidation"
                            .to_string(),
                    });
                }
                return Ok((
                    lineage,
                    reservation,
                    source_projection_state
                        .map(|(_, was_missing)| was_missing)
                        .unwrap_or(true),
                ));
            }
            thread_ids = discovered_ids;
        }
    }

    /// Resolves and materializes a fork lineage while the caller retains every writer owner.
    pub(super) async fn resolve_rollout_lineage_for_reference_reserved(
        &self,
        requested_thread_id: ThreadId,
        expected_rollout_id: Option<codex_protocol::RolloutId>,
        reservation: &RolloutWriterReservation,
        excluded: &[ExcludedAncestor],
        original: Option<&RolloutLineage>,
    ) -> ThreadStoreResult<(RolloutLineage, bool)> {
        let source =
            thread_rollout_resolver::resolve_current_including_archived(self, requested_thread_id)
                .await?
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
        if expected_rollout_id.is_some_and(|expected| expected != source.rollout_id) {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "rollout path does not select the current rollout for thread {requested_thread_id}"
                ),
            });
        }
        super::helpers::scoped_reference_rollout_path(
            self.config.codex_home.as_path(),
            source.path.as_path(),
        )?;
        let source_projection_was_missing =
            super::thread_history::projection_state(self, source.rollout_id)
                .await?
                .is_none();
        let mut lineage = self
            .resolve_rollout_lineage_from_path_with_mode(
                requested_thread_id,
                source.path.clone(),
                LineageResolutionMode::ModelContext,
                None,
                excluded,
                LineageOffsetMode::Resolve,
            )
            .await?;
        lineage.retry_source_stamp = Some(RetrySourceStamp::read(&source.path).await?);
        if original.is_some_and(|original| !original.matches_retry(&lineage)) {
            return Err(ThreadStoreError::Conflict {
                message: "fork source or lineage changed under history repair ownership"
                    .to_string(),
            });
        }
        let mut discovered_ids = lineage
            .segments
            .iter()
            .map(|segment| segment.thread_id)
            .collect::<Vec<_>>();
        discovered_ids.push(requested_thread_id);
        discovered_ids.sort_unstable_by_key(ThreadId::to_string);
        discovered_ids.dedup();
        if let Some(unreserved) = discovered_ids
            .iter()
            .find(|thread_id| !reservation.contains(**thread_id))
        {
            return Err(ThreadStoreError::Conflict {
                message: format!("fork lineage discovered unreserved writer owner {unreserved}"),
            });
        }
        let mut lineage = self
            .materialize_rollout_lineage_for_reference(requested_thread_id, lineage, reservation)
            .await?;
        lineage.retry_source_stamp = Some(RetrySourceStamp::read(&lineage.leaf_path).await?);
        if original.is_some_and(|original| !original.matches_retry(&lineage)) {
            return Err(ThreadStoreError::Conflict {
                message: "fork source or lineage changed during materialization".to_string(),
            });
        }
        Ok((lineage, source_projection_was_missing))
    }

    /// Prepares a clean lineage without repeating compatibility scans.
    ///
    /// The head pass authenticates the reference graph. The second pass keeps at most one physical
    /// segment in memory while validating the closed goal-supervisor compatibility invariant,
    /// calculating every byte boundary, and reconstructing model context. Histories that need
    /// repair or filters retain the compatibility-repair implementation. Latest forks may also
    /// read immutable ancestors without reserving their live writer. The resolver normalizes
    /// native and legacy cutoffs; the materializer authenticates each consumed byte boundary.
    pub(super) async fn try_prepare_clean_fork_lineage_reserved(
        &self,
        requested_thread_id: ThreadId,
        expected_rollout_id: Option<RolloutId>,
        reservation: &RolloutWriterReservation,
        boundary: &ForkBoundary,
        include_full_history: bool,
    ) -> ThreadStoreResult<Option<PreparedForkLineage>> {
        let source =
            thread_rollout_resolver::resolve_current_including_archived(self, requested_thread_id)
                .await?
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
        if expected_rollout_id.is_some_and(|expected| expected != source.rollout_id) {
            return Err(ThreadStoreError::InvalidRequest {
                message: format!(
                    "rollout path does not select the current rollout for thread {requested_thread_id}"
                ),
            });
        }
        super::helpers::scoped_reference_rollout_path(
            self.config.codex_home.as_path(),
            source.path.as_path(),
        )?;
        let source_projection_was_missing =
            super::thread_history::projection_state(self, source.rollout_id)
                .await?
                .is_none();
        let mut active_paths = HashSet::new();
        let mut references = HashMap::new();
        let (segments, has_attached_visibility) = resolve_path(
            self,
            requested_thread_id,
            source.rollout_id,
            source.path.clone(),
            /*end*/ None,
            /*inherited_filter_texts*/ None,
            /*graph_depth*/ 0,
            LineageResolutionMode::ModelContext,
            &mut active_paths,
            &[],
            &mut references,
            &mut None,
            LineageOffsetMode::Deferred,
        )
        .await?;
        if segments.iter().any(|segment| {
            !segment.filter_texts.is_empty()
                // Explicit boundaries may publish an ancestor-owned prefix.
                || !matches!(boundary, ForkBoundary::Latest)
                    && (segment.thread_id != requested_thread_id || segment.uses_fork_boundary)
        }) {
            return Ok(None);
        }
        let lineage = RolloutLineage {
            root_rollout_id: source.rollout_id,
            reads: AncestorReads::new(&segments, references),
            segments,
            has_attached_visibility,
            requested_thread_id,
            mode: LineageResolutionMode::ModelContext,
            offset_mode: LineageOffsetMode::Deferred,
            leaf_path: source.path,
            leaf_cutoff: None,
            excluded: Vec::new(),
            retry_source_stamp: None,
        };
        let Some((lineage, model_context, full_history, session_meta)) = self
            .materialize_clean_fork_lineage(
                requested_thread_id,
                lineage,
                reservation,
                include_full_history,
            )
            .await?
        else {
            return Ok(None);
        };
        // Latest on an empty child also normalizes to its ancestor. Keep that publication
        // on the all-owner path instead of publishing from an unreserved ancestor.
        if lineage
            .segments
            .last()
            .is_some_and(|segment| segment.end_ordinal_exclusive == Some(segment.start_ordinal))
            && lineage
                .segments
                .iter()
                .any(|segment| !reservation.contains(segment.thread_id))
        {
            return Ok(None);
        }
        Ok(Some(PreparedForkLineage {
            lineage,
            model_context,
            full_history,
            session_meta,
            source_projection_was_missing,
        }))
    }

    async fn materialize_clean_fork_lineage(
        &self,
        requested_thread_id: ThreadId,
        mut lineage: RolloutLineage,
        reservation: &RolloutWriterReservation,
        include_full_history: bool,
    ) -> ThreadStoreResult<
        Option<(
            RolloutLineage,
            Vec<RolloutItem>,
            Option<Vec<RolloutItem>>,
            SessionMetaLine,
        )>,
    > {
        let mut model_context_scan = ModelContextScan::default();
        let selected_rollout_id = lineage.segments.last().map(|segment| segment.rollout_id);
        let mut model_context_complete = false;
        let mut context_segments = Vec::new();
        let mut canonical_session_meta = None;
        let mut full_history_segments = include_full_history.then(Vec::new);
        // Resolve the home, not the segments directory: a symlink must not turn a mutable
        // sessions/date file into an apparently immutable ancestor.
        let immutable_root = tokio::fs::canonicalize(&self.config.codex_home)
            .await
            .map_err(lineage_io_error)?
            .join(codex_rollout::SESSIONS_SUBDIR)
            .join(codex_rollout::ROLLOUT_SEGMENTS_SUBDIR);

        for segment in lineage.segments.iter_mut().rev() {
            let rollout_path = codex_rollout::existing_rollout_path(segment.rollout_path.as_path())
                .await
                .unwrap_or_else(|| segment.rollout_path.clone());
            let rollout_path = super::helpers::scoped_reference_rollout_path(
                self.config.codex_home.as_path(),
                rollout_path.as_path(),
            )?;
            let reserved = reservation.contains(segment.thread_id);
            if !reserved {
                // Maintenance ownership prevents compression/repair while these immutable
                // files are read. Their ancestor's live writer owns a different physical file.
                if !rollout_path.starts_with(&immutable_root)
                    || codex_rollout::rollout_id_from_path(&rollout_path)
                        != Some(segment.rollout_id)
                    || segment.end_ordinal_exclusive.is_none()
                {
                    return Ok(None);
                }
            }
            let materialized_path = if reserved && selected_rollout_id == Some(segment.rollout_id) {
                materialize_standalone_fork_source(&rollout_path).await?
            } else {
                rollout_path
            };
            let bytes = read_rollout_bytes(materialized_path.as_path()).await?;
            let end_byte_offset =
                match (segment.jsonl_end_byte_offset, segment.end_ordinal_exclusive) {
                    (Some(end_byte_offset), Some(_)) => end_byte_offset,
                    (Some(end_byte_offset), None)
                        if usize::try_from(end_byte_offset).ok() == Some(bytes.len()) =>
                    {
                        end_byte_offset
                    }
                    (Some(_), None) => {
                        return Err(malformed_lineage(
                            segment.rollout_id,
                            "byte cutoff is missing its ordinal boundary",
                        ));
                    }
                    (None, Some(end_ordinal_exclusive)) => {
                        byte_offset_for_ordinal_in_bytes(&bytes, end_ordinal_exclusive)?
                            .ok_or_else(|| {
                                malformed_lineage(segment.rollout_id, "missing fork byte boundary")
                            })?
                    }
                    (None, None) => u64::try_from(bytes.len()).map_err(|_| {
                        malformed_lineage(segment.thread_id, "rollout byte offset overflow")
                    })?,
                };
            let end = usize::try_from(end_byte_offset).map_err(|_| {
                malformed_lineage(
                    segment.rollout_id,
                    "cutoff byte offset is past the source rollout",
                )
            })?;
            let prefix = bytes.get(..end).ok_or_else(|| {
                malformed_lineage(
                    segment.rollout_id,
                    "cutoff byte offset is past the source rollout",
                )
            })?;
            if segment.jsonl_end_byte_offset.is_some() && end != 0 && !prefix.ends_with(b"\n") {
                // Never advance a recorded byte cutoff to the next newline using the
                // ordinal alone. Let the compatibility validator report the invalid prefix.
                return Ok(None);
            }
            let parsed =
                parse_rollout_bytes(materialized_path.as_path(), prefix, segment.thread_id)?;
            if let Some(end_ordinal) = segment.end_ordinal_exclusive {
                if parsed
                    .iter()
                    .any(|(_, line)| line.ordinal.is_some_and(|ordinal| ordinal >= end_ordinal))
                {
                    return Err(malformed_lineage(
                        segment.rollout_id,
                        "cutoff byte offset does not match its ordinal boundary",
                    ));
                }
                if parsed
                    .iter()
                    .rev()
                    .find_map(|(_, line)| line.ordinal)
                    .and_then(|ordinal| ordinal.checked_add(1))
                    != Some(end_ordinal)
                {
                    // An ordinal-only cutoff cannot exceed EOF. Gaps and unknown records
                    // also require the complete compatibility validator to certify this prefix.
                    return Ok(None);
                }
            }
            let mut lines = parsed
                .iter()
                .map(|(_, line)| line.clone())
                .collect::<Vec<_>>();
            let repair = repair_legacy_goal_supervisor_lines_with_provenance(
                lines.as_mut_slice(),
                segment.goal_supervisor_provenance,
            )
            .map_err(|error| ThreadStoreError::Internal {
                message: format!(
                    "failed to validate goal-supervisor history {}: {error}",
                    materialized_path.display()
                ),
            })?;
            if repair.total() != 0 {
                return Ok(None);
            }

            if let Some(full_history_segments) = full_history_segments.as_mut() {
                let mut segment_items = Vec::new();
                for line in &lines {
                    let Some(ordinal) = line.ordinal else {
                        continue;
                    };
                    if ordinal < segment.start_ordinal
                        || segment
                            .end_ordinal_exclusive
                            .is_some_and(|end| ordinal >= end)
                    {
                        continue;
                    }
                    let mut item = line.item.clone();
                    if matches!(
                        item,
                        RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_)
                    ) || !segment.filter_rollout_item(&mut item)
                    {
                        continue;
                    }
                    segment_items.push(item);
                }
                super::rollout_image_hydration::hydrate_history_images(
                    self.config.codex_home.as_path(),
                    &materialized_path,
                    &mut segment_items,
                    &lineage.reads,
                )
                .await?;
                full_history_segments.push(segment_items);
            }

            if canonical_session_meta.is_none() {
                canonical_session_meta = lines.iter().find_map(|line| match &line.item {
                    RolloutItem::SessionMeta(meta) if meta.meta.id == requested_thread_id => {
                        Some(meta.as_ref().clone())
                    }
                    _ => None,
                });
            }
            if !model_context_complete {
                let mut count = 0;
                for line in lines.into_iter().rev() {
                    if let Some(ordinal) = line.ordinal
                        && (ordinal < segment.start_ordinal
                            || segment
                                .end_ordinal_exclusive
                                .is_some_and(|end| ordinal >= end))
                    {
                        continue;
                    }
                    let mut item = line.item;
                    if matches!(item, RolloutItem::SessionMeta(_)) {
                        break;
                    }
                    if matches!(item, RolloutItem::RolloutReference(_))
                        || !segment.filter_rollout_item(&mut item)
                    {
                        continue;
                    }
                    count += 1;
                    if matches!(
                        model_context_scan.push(item),
                        ModelContextScanProgress::Complete
                    ) {
                        model_context_complete = true;
                        break;
                    }
                }
                context_segments.push((materialized_path.clone(), count));
            }

            if segment.end_ordinal_exclusive.is_none() {
                segment.end_ordinal_exclusive = parsed
                    .iter()
                    .filter_map(|(_, line)| line.ordinal)
                    .max()
                    .and_then(|ordinal| ordinal.checked_add(1));
            }

            segment.end_byte_offset =
                (!rollout_path_is_compressed(&materialized_path)).then_some(end_byte_offset);
            segment.jsonl_end_byte_offset = Some(end_byte_offset);
            if lineage.leaf_path == segment.rollout_path {
                lineage.leaf_path = materialized_path.clone();
            }
            segment.rollout_path = materialized_path;
        }
        lineage.reads = lineage.reads.rebound(&lineage.segments);

        let canonical_session_meta = canonical_session_meta.ok_or_else(|| {
            malformed_lineage(
                requested_thread_id,
                "source rollout has no session metadata",
            )
        })?;
        let mut model_context = model_context_scan.finish();
        let mut remaining = model_context.as_mut_slice();
        for (path, count) in context_segments.into_iter().rev() {
            let (batch, rest) = remaining.split_at_mut(count);
            super::rollout_image_hydration::hydrate_history_images(
                self.config.codex_home.as_path(),
                &path,
                batch,
                &lineage.reads,
            )
            .await?;
            remaining = rest;
        }
        model_context.insert(
            0,
            RolloutItem::SessionMeta(Box::new(canonical_session_meta.clone())),
        );
        let full_history = full_history_segments.map(|segments| {
            let mut items = vec![RolloutItem::SessionMeta(Box::new(
                canonical_session_meta.clone(),
            ))];
            for segment in segments.into_iter().rev() {
                items.extend(segment);
            }
            items
        });
        Ok(Some((
            lineage,
            model_context,
            full_history,
            canonical_session_meta,
        )))
    }

    async fn materialize_rollout_lineage_for_reference(
        &self,
        requested_thread_id: ThreadId,
        mut lineage: RolloutLineage,
        reservation: &RolloutWriterReservation,
    ) -> ThreadStoreResult<RolloutLineage> {
        let selected_rollout_id = lineage.segments.last().map(|segment| segment.rollout_id);
        let source =
            thread_rollout_resolver::resolve_current_including_archived(self, requested_thread_id)
                .await?
                .ok_or_else(|| malformed_lineage(requested_thread_id, "missing source rollout"))?;
        super::helpers::scoped_reference_rollout_path(
            self.config.codex_home.as_path(),
            source.path.as_path(),
        )?;
        let mut references = lineage.reads.references();
        for segment in lineage.segments.iter_mut().rev() {
            debug_assert!(reservation.contains(segment.thread_id));
            let rollout_path = if tokio::fs::symlink_metadata(&segment.rollout_path)
                .await
                .is_ok_and(|meta| meta.is_file())
            {
                segment.rollout_path.clone()
            } else if lineage.reads.tracks(&segment.rollout_path) {
                return Err(malformed_lineage(
                    segment.rollout_id,
                    "selected source rollout disappeared",
                ));
            } else {
                codex_rollout::existing_rollout_path(segment.rollout_path.as_path())
                    .await
                    .unwrap_or_else(|| segment.rollout_path.clone())
            };
            let rollout_path = super::helpers::scoped_reference_rollout_path(
                self.config.codex_home.as_path(),
                rollout_path.as_path(),
            )?;
            let keep_compressed = lineage.reads.tracks(&segment.rollout_path)
                && rollout_path.to_string_lossy().ends_with(".zst")
                && tokio::fs::try_exists(codex_rollout::plain_rollout_path(&rollout_path))
                    .await
                    .map_err(lineage_io_error)?;
            let materialized_path =
                if keep_compressed || selected_rollout_id != Some(segment.rollout_id) {
                    rollout_path.clone()
                } else {
                    materialize_standalone_fork_source(&rollout_path).await?
                };
            let compressed = rollout_path_is_compressed(&materialized_path);
            if compressed
                || (segment.jsonl_end_byte_offset.is_some()
                    && segment.end_ordinal_exclusive.is_some())
            {
                let bytes = read_rollout_bytes(&materialized_path).await?;
                segment.jsonl_end_byte_offset = match segment.end_ordinal_exclusive {
                    Some(end_ordinal_exclusive) => Some(match segment.jsonl_end_byte_offset {
                        Some(end_byte_offset) => validated_history_byte_offset(
                            &bytes,
                            HistoryPosition {
                                thread_id: segment.rollout_id,
                                end_ordinal_exclusive,
                                end_byte_offset,
                            },
                        )?,
                        None => byte_offset_for_ordinal_in_bytes(&bytes, end_ordinal_exclusive)?
                            .ok_or_else(|| {
                                malformed_lineage(segment.rollout_id, "missing fork byte boundary")
                            })?,
                    }),
                    None => Some(bytes.len() as u64),
                };
                segment.end_byte_offset = if compressed {
                    None
                } else {
                    segment.jsonl_end_byte_offset
                };
                if let Some(reference) = references.remove(&segment.rollout_path) {
                    references.insert(materialized_path.clone(), reference);
                }
                if lineage.leaf_path == segment.rollout_path {
                    lineage.leaf_path = materialized_path.clone();
                }
                segment.physical_size = Some(
                    tokio::fs::metadata(&materialized_path)
                        .await
                        .map_err(lineage_io_error)?
                        .len(),
                );
                segment.rollout_path = materialized_path;
                continue;
            }
            // A previously computed boundary is reusable only when it still names the same
            // immutable segment under the combined writer reservation.
            let reusable_end_byte_offset = if materialized_path == rollout_path
                && segment.end_ordinal_exclusive.is_some()
                && let Some(end_byte_offset) = segment.end_byte_offset
            {
                if keep_compressed && segment.byte_boundary_recorded {
                    Some(end_byte_offset)
                } else if segment.thread_id == requested_thread_id {
                    Some(end_byte_offset)
                } else {
                    let immutable_thread_root = std::fs::canonicalize(&self.config.codex_home)
                        .map_err(lineage_io_error)?
                        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
                        .join(segment.thread_id.to_string());
                    let immutable_segment_id = materialized_path
                        .strip_prefix(immutable_thread_root.as_path())
                        .ok()
                        .and_then(|relative_path| {
                            let mut components = relative_path.components();
                            let segment_id = components
                                .next()
                                .and_then(|component| component.as_os_str().to_str())
                                .and_then(|component| SegmentId::from_string(component).ok())?;
                            let file_name = components.next()?.as_os_str();
                            let is_expected_rollout = components.next().is_none()
                                && codex_rollout::rollout_id_from_path(Path::new(file_name))
                                    == Some(segment.rollout_id);
                            is_expected_rollout.then_some(segment_id)
                        });
                    if let Some(segment_id) = immutable_segment_id {
                        let session_meta =
                            codex_rollout::read_session_meta_line(materialized_path.as_path())
                                .await
                                .map_err(lineage_io_error)?;
                        (session_meta.meta.id == segment.thread_id
                            && session_meta.meta.segment_id == Some(segment_id))
                        .then_some(end_byte_offset)
                    } else {
                        None
                    }
                }
            } else {
                None
            };
            segment.end_byte_offset = match segment.end_ordinal_exclusive {
                Some(end_ordinal_exclusive) => match reusable_end_byte_offset {
                    Some(end_byte_offset) => Some(end_byte_offset),
                    None => {
                        exact_byte_offset_for_ordinal(
                            materialized_path.as_path(),
                            end_ordinal_exclusive,
                        )
                        .await?
                    }
                },
                None => Some(exact_decoded_length(materialized_path.as_path()).await?),
            };
            if let Some(reference) = references.remove(&segment.rollout_path) {
                references.insert(materialized_path.clone(), reference);
            }
            if lineage.leaf_path == segment.rollout_path {
                lineage.leaf_path = materialized_path.clone();
            }
            segment.physical_size = Some(
                tokio::fs::metadata(&materialized_path)
                    .await
                    .map_err(lineage_io_error)?
                    .len(),
            );
            segment.jsonl_end_byte_offset = segment.end_byte_offset;
            if rollout_path_is_compressed(&materialized_path) {
                segment.end_byte_offset = None;
            }
            segment.rollout_path = materialized_path;
        }
        lineage.reads = AncestorReads::new(&lineage.segments, references);
        Ok(lineage)
    }

    pub(super) async fn resolve_rollout_lineage_at(
        &self,
        end: HistoryPosition,
    ) -> ThreadStoreResult<RolloutLineage> {
        let rollout_path = resolve_rollout_path_by_id(self, end.thread_id, None)
            .await?
            .ok_or_else(|| malformed_lineage(end.thread_id, "missing source rollout"))?;
        let meta = codex_rollout::read_session_meta_line(rollout_path.as_path())
            .await
            .map_err(lineage_io_error)?;
        let leaf_path = rollout_path.clone();
        let mut active_paths = HashSet::new();
        let mut references = HashMap::new();
        let (segments, has_attached_visibility) = resolve_path(
            self,
            meta.meta.id,
            end.thread_id,
            rollout_path,
            Some(end),
            /*inherited_filter_texts*/ None,
            /*graph_depth*/ 0,
            LineageResolutionMode::ModelContext,
            &mut active_paths,
            &[],
            &mut references,
            &mut None,
            LineageOffsetMode::Resolve,
        )
        .await?;
        Ok(RolloutLineage {
            root_rollout_id: end.thread_id,
            reads: AncestorReads::new(&segments, references),
            segments,
            has_attached_visibility,
            requested_thread_id: meta.meta.id,
            mode: LineageResolutionMode::ModelContext,
            offset_mode: LineageOffsetMode::Resolve,
            leaf_path,
            leaf_cutoff: Some(end),
            excluded: Vec::new(),
            retry_source_stamp: None,
        })
    }

    /// Resolves only the same-thread segment containing `end`.
    ///
    /// A complete SQLite projection already authenticates the logical turn boundary. Walking the
    /// leading immutable references from newest to oldest finds the containing physical segment
    /// without replaying unrelated predecessors. Histories that cross a fork, filter, or upstream
    /// `history_base` boundary return `None` and retain the compatibility implementation.
    pub(super) async fn resolve_bounded_same_thread_prefix_at(
        &self,
        requested_thread_id: ThreadId,
        expected_rollout_id: RolloutId,
        active_rollout_path: &Path,
        active_head: RolloutHead,
        end: HistoryPosition,
    ) -> ThreadStoreResult<Option<BoundedSameThreadPrefix>> {
        if end.thread_id != expected_rollout_id {
            return Ok(None);
        }
        let mut path = active_rollout_path.to_path_buf();
        let active_path = codex_rollout::existing_rollout_path(active_rollout_path).await;
        let mut active_head = Some(active_head);
        let mut visited = HashSet::new();
        let mut remaining_segments = codex_rollout::FRODEX_RECENT_ROLLOUT_SEGMENTS;
        loop {
            if remaining_segments == 0 {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!(
                        "the requested fork boundary is older than the recent {}-segment window; \
                         page or migrate the history before forking at that boundary",
                        codex_rollout::FRODEX_RECENT_ROLLOUT_SEGMENTS
                    ),
                });
            }
            remaining_segments -= 1;
            let Some(resolved_path) = codex_rollout::existing_rollout_path(path.as_path()).await
            else {
                return Ok(None);
            };
            if !visited.insert(resolved_path.clone()) {
                return Err(malformed_lineage(requested_thread_id, "cycle detected"));
            }
            super::helpers::scoped_reference_rollout_path(
                self.config.codex_home.as_path(),
                resolved_path.as_path(),
            )?;
            let head = if active_path.as_deref() == Some(resolved_path.as_path()) {
                active_head
                    .take()
                    .ok_or_else(|| malformed_lineage(requested_thread_id, "active rollout cycle"))?
            } else {
                read_rollout_head(resolved_path.as_path()).await?
            };
            if head.session_meta.meta.id != requested_thread_id
                || head.session_meta.meta.history_mode != ThreadHistoryMode::Paginated
                || head.session_meta.meta.forked_from_id.is_some()
                || head
                    .session_meta
                    .meta
                    .subagent_history_start_ordinal
                    .is_some()
            {
                return Ok(None);
            }
            if let Some(history_base) = head.session_meta.meta.history_base
                && end.end_ordinal_exclusive <= history_base.end_ordinal_exclusive
            {
                let Some(predecessor_path) =
                    resolve_rollout_path_by_id(self, history_base.thread_id, None).await?
                else {
                    return Ok(None);
                };
                let predecessor_meta =
                    codex_rollout::read_session_meta_line(predecessor_path.as_path())
                        .await
                        .map_err(lineage_io_error)?;
                if predecessor_meta.meta.id != requested_thread_id
                    || predecessor_meta.meta.history_mode != ThreadHistoryMode::Paginated
                {
                    return Ok(None);
                }
                path = predecessor_path;
                continue;
            }
            if let Some((reference_ordinal, reference)) = head.leading_reference.as_ref() {
                let predecessor_end = reference_ordinal.checked_sub(1).ok_or_else(|| {
                    malformed_lineage(
                        requested_thread_id,
                        "rollout reference precedes its session metadata",
                    )
                })?;
                if end.end_ordinal_exclusive <= predecessor_end {
                    if !canonical_same_thread_reference(
                        self.config.codex_home.as_path(),
                        active_rollout_path,
                        requested_thread_id,
                        expected_rollout_id,
                        reference,
                    ) {
                        return Ok(None);
                    }
                    path = codex_rollout::resolve_rollout_reference_path(
                        self.config.codex_home.as_path(),
                        reference,
                    )
                    .await
                    .map_err(lineage_io_error)?;
                    continue;
                }
            }

            if end.end_ordinal_exclusive < head.first_local_ordinal {
                return Ok(None);
            }
            let materialized_path = resolved_path;
            let bytes = read_rollout_bytes(materialized_path.as_path()).await?;
            let Some(expected_end_byte_offset) =
                byte_offset_for_ordinal_in_bytes(bytes.as_slice(), end.end_ordinal_exclusive)?
            else {
                return Ok(None);
            };
            if expected_end_byte_offset != end.end_byte_offset {
                return Ok(None);
            }
            let end_byte_offset = usize::try_from(end.end_byte_offset).map_err(|_| {
                malformed_lineage(
                    requested_thread_id,
                    "rollout byte offset exceeds addressable memory",
                )
            })?;
            let Some(prefix) = bytes.get(..end_byte_offset) else {
                return Ok(None);
            };
            if !prefix.ends_with(b"\n") {
                return Ok(None);
            }
            let lines = prefix
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
                .filter_map(
                    |line| match RolloutRecorder::parse_rollout_line_bytes(line) {
                        Ok(Some(line)) => Some(Ok(line)),
                        Ok(None) => None,
                        Err(error) => Some(Err(ThreadStoreError::Internal {
                            message: format!(
                                "malformed rollout lineage for {requested_thread_id}: selected \
                             rollout prefix contains an invalid record: {error}"
                            ),
                        })),
                    },
                )
                .collect::<ThreadStoreResult<Vec<_>>>()?;
            if lines
                .last()
                .and_then(|line| line.ordinal)
                .and_then(|ordinal| ordinal.checked_add(1))
                != Some(end.end_ordinal_exclusive)
            {
                return Ok(None);
            }
            let physical_end_byte_offset =
                (!rollout_path_is_compressed(&materialized_path)).then_some(end.end_byte_offset);
            let physical_size = tokio::fs::metadata(&materialized_path)
                .await
                .map_err(lineage_io_error)?
                .len();
            return Ok(Some(BoundedSameThreadPrefix {
                segment: RolloutLineageSegment {
                    thread_id: requested_thread_id,
                    rollout_id: expected_rollout_id,
                    segment_id: head.session_meta.meta.segment_id,
                    rollout_path: materialized_path,
                    start_ordinal: head.first_local_ordinal,
                    physical_start_ordinal: head.first_local_ordinal,
                    history_page_visible: true,
                    history_page_start: None,
                    end_ordinal_exclusive: Some(end.end_ordinal_exclusive),
                    jsonl_end_byte_offset: Some(end.end_byte_offset),
                    end_byte_offset: physical_end_byte_offset,
                    byte_boundary_recorded: true,
                    physical_size: Some(physical_size),
                    filter_texts: Vec::new(),
                    goal_supervisor_provenance: GoalSupervisorLineageProvenance::Untrusted,
                    uses_history_base: false,
                    uses_fork_boundary: false,
                },
                lines,
            }));
        }
    }
}

/// Returns whether `reference` names the immutable predecessor created by same-thread rotation.
///
/// Logical fork references and upstream `history_base` entries use different lineage semantics.
/// Keeping the physical-layout check here ensures every bounded lineage consumer accepts the same
/// path, identity, and filter invariants.
pub(super) fn canonical_same_thread_reference(
    codex_home: &Path,
    active_rollout_path: &Path,
    thread_id: ThreadId,
    active_rollout_id: RolloutId,
    reference: &RolloutReferenceItem,
) -> bool {
    let Some(segment_id) = reference.segment_id else {
        return false;
    };
    let Some(file_name) = codex_rollout::plain_rollout_path(active_rollout_path)
        .file_name()
        .map(std::ffi::OsStr::to_owned)
    else {
        return false;
    };
    let expected_path = codex_home
        .join(codex_rollout::ROTATED_ROLLOUT_SEGMENTS_SUBDIR)
        .join(thread_id.to_string())
        .join(segment_id.to_string())
        .join(file_name);
    reference.thread_id == Some(thread_id)
        && reference.rollout_id.or(reference.thread_id) == Some(active_rollout_id)
        && reference.rollout_path == expected_path
        && reference.nth_user_message.is_none()
        && reference
            .compacted_replacement_history_filter_texts
            .is_none()
}

pub(super) async fn has_same_thread_history_base(
    store: &LocalThreadStore,
    head: &RolloutHead,
    thread_id: ThreadId,
) -> ThreadStoreResult<bool> {
    let Some(history_base) = head.session_meta.meta.history_base else {
        return Ok(false);
    };
    let Some(predecessor_path) =
        resolve_rollout_path_by_id(store, history_base.thread_id, None).await?
    else {
        return Ok(false);
    };
    let predecessor_meta = codex_rollout::read_session_meta_line(predecessor_path.as_path())
        .await
        .map_err(lineage_io_error)?;
    Ok(predecessor_meta.meta.id == thread_id)
}

/// A mid-turn fork starts with its header, settings, optional model guidance, and parent abort.
/// Stop before the first child event; a real child interruption follows its own turn start.
async fn attached_history_start(path: &Path, start: u64) -> std::io::Result<u64> {
    let mut reader = codex_rollout::open_rollout_line_reader_exact(path).await?;
    let mut prefix_records = 0;
    let mut saw_reference = false;
    while prefix_records < 4 {
        let Some(line) = reader.next_line().await? else {
            break;
        };
        let Ok(line) = codex_rollout::parse_rollout_line(&line) else {
            break;
        };
        if matches!(line.item, RolloutItem::RolloutReference(_))
            && prefix_records == 1
            && !saw_reference
        {
            saw_reference = true;
            continue;
        }
        prefix_records += 1;
        match line.item {
            RolloutItem::SessionMeta(_)
            | RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(_),
                ..
            }
            | RolloutItem::ResponseItem(_) => {}
            RolloutItem::EventMsg {
                event: EventMsg::TurnAborted(_),
                ..
            } => {
                return Ok(line.ordinal.map_or(start, |n| n.saturating_add(1)));
            }
            _ => break,
        }
    }
    Ok(start)
}

async fn resolve_rollout_path_by_id(
    store: &LocalThreadStore,
    rollout_id: ThreadId,
    prefetched_path: Option<PathBuf>,
) -> ThreadStoreResult<Option<PathBuf>> {
    if let Some(path) = prefetched_path
        && let Some(path) = codex_rollout::existing_rollout_path(&path).await
        && tokio::fs::symlink_metadata(&path)
            .await
            .is_ok_and(|metadata| metadata.is_file())
    {
        return Ok(Some(path));
    }
    let path = codex_rollout::find_rollout_path_by_rollout_id(
        store.config.codex_home.as_path(),
        rollout_id,
    )
    .await
    .map_err(|err| ThreadStoreError::Internal {
        message: format!("failed to locate rollout {rollout_id}: {err}"),
    })?;
    if path.is_some() {
        return Ok(path);
    }
    Ok(
        thread_rollout_resolver::resolve_current_including_archived(store, rollout_id)
            .await?
            .filter(|resolved| resolved.rollout_id == rollout_id)
            .map(|resolved| resolved.path),
    )
}

/// Reuses one filesystem index while following a native `history_base` chain.
///
/// Resolving every edge with an independent recursive filename scan makes startup projection
/// quadratic in the number of physical segments.
async fn resolve_indexed_rollout_path_by_id(
    store: &LocalThreadStore,
    rollout_id: ThreadId,
    prefetched_path: Option<PathBuf>,
    index: &mut Option<HashMap<ThreadId, PathBuf>>,
) -> ThreadStoreResult<Option<PathBuf>> {
    if let Some(path) = prefetched_path {
        return resolve_rollout_path_by_id(store, rollout_id, Some(path)).await;
    }
    if index.is_none() {
        *index = Some(
            codex_rollout::index_rollout_paths_by_rollout_id(store.config.codex_home.as_path())
                .await
                .map_err(lineage_io_error)?,
        );
    }
    let path = index
        .as_ref()
        .and_then(|index| index.get(&rollout_id))
        .cloned();
    resolve_rollout_path_by_id(store, rollout_id, path).await
}

impl RolloutLineage {
    /// Compare resolved boundaries without comparing mutable ancestor-read bookkeeping.
    pub(super) fn same_projection_selection(&self, other: &Self) -> bool {
        self.root_rollout_id == other.root_rollout_id
            && self.requested_thread_id == other.requested_thread_id
            && self.mode == other.mode
            && self.offset_mode == other.offset_mode
            && self.has_attached_visibility == other.has_attached_visibility
            && self.leaf_path == other.leaf_path
            && self.leaf_cutoff == other.leaf_cutoff
            && self.segments == other.segments
            && !self.has_exclusions()
            && !other.has_exclusions()
    }

    /// Bind every selected physical file, including content and filesystem identity.
    pub(super) async fn projection_source_stamps(
        &self,
    ) -> ThreadStoreResult<Vec<RetrySourceStamp>> {
        use futures::StreamExt;
        use futures::TryStreamExt;

        // The certificate pairs stamps with segments by position, not by
        // completion order. Limit concurrent reads and stop them on error.
        let files: Vec<_> = self
            .segments
            .iter()
            .map(|s| s.rollout_path.clone())
            .collect();
        futures::stream::iter(files)
            .map(RetrySourceStamp::read_file)
            .buffered(4)
            .try_collect()
            .await
    }

    pub(super) async fn validate_retry_source(&self, path: &Path) -> ThreadStoreResult<()> {
        if self.leaf_path != path
            || self.retry_source_stamp.as_ref() != Some(&RetrySourceStamp::read(path).await?)
        {
            return Err(ThreadStoreError::Conflict {
                message: "fork source changed while reacquiring history repair ownership"
                    .to_string(),
            });
        }
        Ok(())
    }

    pub(super) fn from_segments(
        requested_thread_id: ThreadId,
        root_rollout_id: RolloutId,
        leaf_path: PathBuf,
        segments: Vec<RolloutLineageSegment>,
    ) -> Self {
        Self {
            root_rollout_id,
            segments,
            has_attached_visibility: false,
            reads: AncestorReads::default(),
            requested_thread_id,
            mode: LineageResolutionMode::ModelContext,
            offset_mode: LineageOffsetMode::Resolve,
            leaf_path,
            leaf_cutoff: None,
            excluded: Vec::new(),
            retry_source_stamp: None,
        }
    }

    /// Applies attached-thread visibility without discarding a previously frozen cutoff.
    pub(super) async fn for_history_page(
        &self,
        _store: &LocalThreadStore,
    ) -> ThreadStoreResult<Self> {
        for segment in &self.segments {
            if segment.history_page_visible
                && segment.end_ordinal_exclusive.is_none()
                && let Some(size) = segment.physical_size
                && tokio::fs::metadata(&segment.rollout_path)
                    .await
                    .map_err(lineage_io_error)?
                    .len()
                    != size
            {
                return Err(malformed_lineage(
                    self.requested_thread_id,
                    "history-page lineage changed during resolution",
                ));
            }
        }
        if self.mode == LineageResolutionMode::HistoryPage {
            return Ok(self.clone());
        }
        let mut visible = self.clone();
        visible.mode = LineageResolutionMode::HistoryPage;
        visible.segments.retain_mut(|segment| {
            if !segment.history_page_visible {
                return false;
            }
            if let Some(start) = segment.history_page_start {
                segment.start_ordinal = segment.start_ordinal.max(start);
            }
            segment
                .end_ordinal_exclusive
                .is_none_or(|end| segment.start_ordinal < end)
        });
        visible.reads = visible.reads.rebound(&visible.segments);
        Ok(visible)
    }

    /// Applies one outer compatibility reference to an already-resolved historical parent.
    pub(super) async fn apply_reference_constraints(
        mut self,
        reference: &RolloutReferenceItem,
    ) -> ThreadStoreResult<Self> {
        for segment in &mut self.segments {
            segment.filter_texts =
                codex_rollout::compose_compacted_replacement_history_filter_texts(
                    reference
                        .compacted_replacement_history_filter_texts
                        .as_deref(),
                    Some(&segment.filter_texts),
                )
                .unwrap_or_default();
        }
        if let Some(nth) = reference.nth_user_message {
            trim_before_nth_user_message(&mut self.segments, nth, LineageOffsetMode::Resolve)
                .await?;
        }
        self.reads = self.reads.rebound(&self.segments);
        Ok(self)
    }
    pub(super) fn root_rollout_id(&self) -> RolloutId {
        self.root_rollout_id
    }

    pub(super) fn leaf_path(&self) -> &Path {
        &self.leaf_path
    }

    pub(super) fn has_exclusions(&self) -> bool {
        !self.excluded.is_empty()
    }

    pub(super) fn excluded_copy_for(&self, path: &Path) -> Option<&Path> {
        self.reads
            .reference_for(path)
            .and_then(|reference| ExcludedAncestor::path_for(&self.excluded, reference))
    }

    pub(super) fn segments(&self) -> &[RolloutLineageSegment] {
        self.segments.as_slice()
    }

    pub(super) fn fork_source(&self) -> ThreadStoreResult<&RolloutLineageSegment> {
        self.segments
            .last()
            .ok_or_else(|| ThreadStoreError::Internal {
                message: "fork lineage has no source segment".to_string(),
            })
    }

    /// Returns whether content filtering prevents representing this lineage with a history base.
    pub(super) async fn requires_copied_history(&self) -> ThreadStoreResult<bool> {
        Ok(self.segments.iter().any(|segment| {
            segment.filters_items() || segment.start_ordinal > segment.physical_start_ordinal
        }))
    }

    pub(super) fn segment_index_for_ordinal(&self, ordinal: u64) -> Option<usize> {
        let mut matches = self
            .segments
            .iter()
            .enumerate()
            .filter(|(_, segment)| segment.contains_ordinal(ordinal));
        let (index, _) = matches.next()?;
        matches.next().is_none().then_some(index)
    }

    pub(super) async fn truncate_at(
        mut self,
        end: HistoryPosition,
    ) -> ThreadStoreResult<RolloutLineage> {
        trim_to_history_position(&mut self.segments, end, LineageOffsetMode::Resolve).await?;
        self.leaf_cutoff = Some(end);
        self.reads = self.reads.rebound(&self.segments);
        Ok(self)
    }

    pub(super) fn segment_for_position(
        &self,
        rollout_id: ThreadId,
        rollout_ordinal: u64,
    ) -> ThreadStoreResult<&RolloutLineageSegment> {
        let matching_segments = self
            .segments
            .iter()
            .filter(|segment| {
                segment.rollout_id == rollout_id && segment.contains_ordinal(rollout_ordinal)
            })
            .collect::<Vec<_>>();
        match matching_segments.as_slice() {
            [segment] => Ok(*segment),
            [] => Err(malformed_lineage(rollout_id, "unknown physical segment")),
            [_, _, ..] => Err(malformed_lineage(rollout_id, "ambiguous physical segment")),
        }
    }
}

impl RolloutLineageSegment {
    pub(super) fn thread_id(&self) -> ThreadId {
        self.thread_id
    }

    pub(super) fn rollout_id(&self) -> ThreadId {
        self.rollout_id
    }

    pub(super) fn rollout_path(&self) -> &Path {
        self.rollout_path.as_path()
    }

    pub(super) fn end_byte_offset(&self) -> Option<u64> {
        self.end_byte_offset
    }

    /// Returns the consumed byte boundary in decoded JSONL coordinates.
    ///
    /// `None` means the complete decoded rollout is consumed.
    pub(super) fn jsonl_end_byte_offset(&self) -> Option<u64> {
        self.jsonl_end_byte_offset
    }

    pub(super) fn start_ordinal(&self) -> u64 {
        self.start_ordinal
    }

    pub(super) fn end_ordinal(&self) -> Option<u64> {
        self.end_ordinal_exclusive
    }

    pub(super) fn contains_ordinal(&self, ordinal: u64) -> bool {
        ordinal >= self.start_ordinal && self.end_ordinal_exclusive.is_none_or(|end| ordinal < end)
    }

    pub(super) fn allows_stored_item(&self, item: &StoredThreadItem) -> ThreadStoreResult<bool> {
        Ok(self.allows_thread_item(&item.payload))
    }

    pub(super) fn allows_thread_item(&self, item: &ThreadItemPayload) -> bool {
        if self.filter_texts.is_empty() {
            return true;
        }
        let ThreadItemPayload::RawResponseItem { item, .. } = item else {
            return true;
        };
        !matches_filtered_developer_message(item, self.filter_texts.as_slice())
    }

    pub(super) fn filters_items(&self) -> bool {
        !self.filter_texts.is_empty()
    }

    pub(super) fn filter_rollout_item(&self, item: &mut RolloutItem) -> bool {
        filter_rollout_item(item, self.filter_texts.as_slice())
    }
}

#[derive(Clone)]
pub(super) struct RolloutHead {
    pub(super) session_meta: SessionMetaLine,
    pub(super) session_meta_ordinal: Option<u64>,
    pub(super) leading_reference: Option<(u64, RolloutReferenceItem)>,
    pub(super) first_local_ordinal: u64,
    /// Whether the physical rollout contains a local record after its optional leading reference.
    pub(super) has_local_history: bool,
}

/// Defers a referenced source's ordinal and fork cutoffs until older segments are resolved.
struct PendingLineageReference {
    rollout_id: ThreadId,
    end_ordinal: u64,
    nth_user_message: Option<usize>,
}

/// Retains one physical segment until iterative traversal can reconstruct oldest-first order.
struct PendingLineageSegment {
    thread_id: ThreadId,
    rollout_id: ThreadId,
    segment_id: Option<SegmentId>,
    rollout_path: PathBuf,
    first_local_ordinal: u64,
    filter_texts: Vec<String>,
    end: Option<HistoryPosition>,
    reference: Option<PendingLineageReference>,
    goal_supervisor_provenance: GoalSupervisorLineageProvenance,
    uses_history_base: bool,
    uses_fork_boundary: bool,
}

#[expect(
    clippy::too_many_arguments,
    reason = "the iterative lineage traversal carries each bounded resolution constraint explicitly"
)]
async fn resolve_path(
    store: &LocalThreadStore,
    expected_thread_id: ThreadId,
    expected_rollout_id: ThreadId,
    rollout_path: PathBuf,
    end: Option<HistoryPosition>,
    inherited_filter_texts: Option<Vec<String>>,
    graph_depth: usize,
    mode: LineageResolutionMode,
    active_paths: &mut HashSet<PathBuf>,
    excluded: &[ExcludedAncestor],
    references: &mut HashMap<PathBuf, RolloutReferenceItem>,
    failed: &mut Option<(PathBuf, Option<HistoryPosition>)>,
    offset_mode: LineageOffsetMode,
) -> ThreadStoreResult<(Vec<RolloutLineageSegment>, bool)> {
    let mut inserted_paths = Vec::new();
    let result = resolve_path_iteratively(
        store,
        expected_thread_id,
        expected_rollout_id,
        rollout_path,
        end,
        inherited_filter_texts,
        graph_depth,
        mode,
        active_paths,
        &mut inserted_paths,
        excluded,
        references,
        failed,
        offset_mode,
    )
    .await;
    for path in inserted_paths {
        active_paths.remove(&path);
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn resolve_path_iteratively(
    store: &LocalThreadStore,
    mut expected_thread_id: ThreadId,
    mut expected_rollout_id: ThreadId,
    mut rollout_path: PathBuf,
    mut end: Option<HistoryPosition>,
    mut inherited_filter_texts: Option<Vec<String>>,
    mut graph_depth: usize,
    mode: LineageResolutionMode,
    active_paths: &mut HashSet<PathBuf>,
    inserted_paths: &mut Vec<PathBuf>,
    excluded: &[ExcludedAncestor],
    references: &mut HashMap<PathBuf, RolloutReferenceItem>,
    failed: &mut Option<(PathBuf, Option<HistoryPosition>)>,
    offset_mode: LineageOffsetMode,
) -> ThreadStoreResult<(Vec<RolloutLineageSegment>, bool)> {
    let mut pending_segments = Vec::new();
    let mut prefetched_paths = HashMap::new();
    let mut history_page_boundary = None;
    let mut goal_supervisor_provenance = GoalSupervisorLineageProvenance::Untrusted;
    let mut rollout_reference_index = None;
    let mut prefetched_head = None;
    let mut has_attached_visibility = false;

    loop {
        let resolved_path = if tokio::fs::symlink_metadata(&rollout_path)
            .await
            .is_ok_and(|meta| meta.is_file())
        {
            rollout_path.clone()
        } else {
            codex_rollout::existing_rollout_path(rollout_path.as_path())
                .await
                .ok_or_else(|| malformed_lineage(expected_thread_id, "missing source rollout"))?
        };
        if codex_rollout::rollout_id_from_path(
            codex_rollout::plain_rollout_path(resolved_path.as_path()).as_path(),
        ) != Some(expected_rollout_id)
        {
            return Err(malformed_lineage(
                expected_rollout_id,
                "source rollout has another physical rollout id",
            ));
        }
        if !active_paths.insert(resolved_path.clone()) {
            return Err(malformed_lineage(expected_thread_id, "cycle detected"));
        }
        inserted_paths.push(resolved_path.clone());

        let head = match prefetched_head.take() {
            Some((prefetched_path, head)) if prefetched_path == resolved_path => head,
            _ => read_rollout_head(resolved_path.as_path())
                .await
                .map_err(|error| {
                    if references.contains_key(&resolved_path) {
                        *failed = Some((resolved_path.clone(), end));
                    }
                    error
                })?,
        };
        if head.session_meta.meta.id != expected_thread_id {
            return Err(malformed_lineage(
                expected_thread_id,
                "source rollout belongs to another thread",
            ));
        }
        if head.session_meta.meta.history_mode != ThreadHistoryMode::Paginated {
            return Err(malformed_lineage(
                expected_thread_id,
                "source rollout is not paginated",
            ));
        }
        let segment_goal_supervisor_provenance = goal_supervisor_provenance;
        has_attached_visibility |= head.session_meta.meta.attached_thread;
        let current_goal_supervisor_provenance =
            goal_supervisor_provenance.continued_through_session_meta(&head.session_meta);

        if history_page_boundary.is_none()
            && head.session_meta.meta.attached_thread
            && let Some(bookmark) = codex_rollout::forked_from_ordinal_exclusive(
                &head.session_meta.meta,
                Some(&resolved_path),
            )
            && head
                .leading_reference
                .as_ref()
                .and_then(|(ordinal, _)| ordinal.checked_sub(1))
                .or_else(|| {
                    head.session_meta
                        .meta
                        .history_base
                        .map(|base| base.end_ordinal_exclusive)
                })
                .is_some_and(|end| end <= bookmark)
        {
            let start = attached_history_start(&resolved_path, head.first_local_ordinal)
                .await
                .map_err(lineage_io_error)?;
            let mut visible_paths: HashSet<_> = pending_segments
                .iter()
                .map(|segment: &PendingLineageSegment| segment.rollout_path.clone())
                .collect();
            visible_paths.insert(resolved_path.clone());
            history_page_boundary = Some((resolved_path.clone(), start, visible_paths));
            // Ordinal-backed rotations/reverts need only this child's physical prefix.
            // A newer legacy nth-user filter instead needs ancestor user counts to locate
            // its cutoff, so only that count-dependent case continues into the prefix.
            if mode == LineageResolutionMode::HistoryPage
                && pending_segments.iter().all(|segment| {
                    segment
                        .reference
                        .as_ref()
                        .is_none_or(|reference| reference.nth_user_message.is_none())
                })
            {
                // Check a repeated rollout ID using the same filename selection as full resolution.
                if head.leading_reference.is_none()
                    && let Some(base) = head.session_meta.meta.history_base
                    && (base.thread_id == expected_rollout_id
                        || pending_segments
                            .iter()
                            .any(|segment| segment.rollout_id == base.thread_id))
                {
                    if pending_segments.is_empty() {
                        prefetched_paths = codex_rollout::prefetch_sibling_rollout_paths(
                            &store.config.codex_home,
                            &resolved_path,
                            base.thread_id,
                        )
                        .await
                        .unwrap_or_default();
                    }
                    let selected = resolve_indexed_rollout_path_by_id(
                        store,
                        base.thread_id,
                        prefetched_paths.remove(&base.thread_id),
                        &mut rollout_reference_index,
                    )
                    .await?;
                    if selected
                        .as_ref()
                        .is_some_and(|path| active_paths.contains(path))
                    {
                        return Err(malformed_lineage(expected_thread_id, "cycle detected"));
                    }
                }
                pending_segments.push(PendingLineageSegment {
                    thread_id: expected_thread_id,
                    rollout_id: expected_rollout_id,
                    segment_id: head.session_meta.meta.segment_id,
                    rollout_path: resolved_path,
                    first_local_ordinal: head.first_local_ordinal,
                    filter_texts: inherited_filter_texts.unwrap_or_default(),
                    end,
                    reference: None,
                    goal_supervisor_provenance: segment_goal_supervisor_provenance,
                    uses_history_base: head.session_meta.meta.history_base.is_some(),
                    uses_fork_boundary: true,
                });
                break;
            }
        }

        if let Some((reference_ordinal, reference)) = head.leading_reference {
            let referenced_thread_id = reference.thread_id.ok_or_else(|| {
                malformed_lineage(expected_thread_id, "rollout reference is missing thread_id")
            })?;
            let fork_boundary =
                referenced_thread_id != expected_thread_id || reference.nth_user_message.is_some();
            if fork_boundary && graph_depth >= codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH {
                let detail = format!(
                    "rollout reference graph exceeds maximum depth of {}",
                    codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH
                );
                return Err(malformed_lineage(expected_thread_id, &detail));
            }
            let referenced_path = codex_rollout::resolve_rollout_reference_path_excluding(
                store.config.codex_home.as_path(),
                &reference,
                ExcludedAncestor::path_for(excluded, &reference),
            )
            .await
            .map_err(lineage_io_error)?;
            references.insert(referenced_path.clone(), reference.clone());
            let referenced_end_ordinal = reference_ordinal.checked_sub(1).ok_or_else(|| {
                malformed_lineage(
                    expected_thread_id,
                    "rollout reference precedes its session metadata",
                )
            })?;
            let next_filter_texts =
                codex_rollout::compose_compacted_replacement_history_filter_texts(
                    inherited_filter_texts.as_deref(),
                    reference
                        .compacted_replacement_history_filter_texts
                        .as_deref(),
                );
            pending_segments.push(PendingLineageSegment {
                thread_id: expected_thread_id,
                rollout_id: expected_rollout_id,
                segment_id: head.session_meta.meta.segment_id,
                rollout_path: resolved_path,
                first_local_ordinal: head.first_local_ordinal,
                filter_texts: inherited_filter_texts.unwrap_or_default(),
                end,
                reference: Some(PendingLineageReference {
                    rollout_id: reference.rollout_id.unwrap_or(referenced_thread_id),
                    end_ordinal: referenced_end_ordinal,
                    nth_user_message: reference.nth_user_message,
                }),
                goal_supervisor_provenance: segment_goal_supervisor_provenance,
                uses_history_base: false,
                uses_fork_boundary: fork_boundary,
            });
            expected_thread_id = referenced_thread_id;
            expected_rollout_id = reference.rollout_id.unwrap_or(referenced_thread_id);
            rollout_path = referenced_path;
            end = None;
            inherited_filter_texts = next_filter_texts;
            goal_supervisor_provenance =
                current_goal_supervisor_provenance.continued_through_reference(&reference);
            graph_depth += usize::from(fork_boundary);
            continue;
        }

        if let Some(history_base) = head.session_meta.meta.history_base {
            if pending_segments.is_empty() {
                prefetched_paths = codex_rollout::prefetch_sibling_rollout_paths(
                    &store.config.codex_home,
                    &resolved_path,
                    history_base.thread_id,
                )
                .await
                .unwrap_or_default();
            }
            let mut source_path = resolve_indexed_rollout_path_by_id(
                store,
                history_base.thread_id,
                prefetched_paths.remove(&history_base.thread_id),
                &mut rollout_reference_index,
            )
            .await?
            .ok_or_else(|| malformed_lineage(history_base.thread_id, "missing source rollout"))?;
            if let Some(failed) = excluded
                .iter()
                .find(|failed| failed.matches_history_position(history_base))
            {
                source_path = if failed.reference.segment_id.is_none() {
                    let path = codex_rollout::find_rollout_path_by_rollout_id_excluding(
                        store.config.codex_home.as_path(),
                        history_base.thread_id,
                        Some(&failed.path),
                    )
                    .await
                    .map_err(lineage_io_error)?
                    .ok_or_else(|| {
                        malformed_lineage(
                            history_base.thread_id,
                            "missing alternate source rollout",
                        )
                    })?;
                    let meta = codex_rollout::read_session_meta_line_exact(&path)
                        .await
                        .map_err(lineage_io_error)?;
                    if Some(meta.meta.id) != failed.reference.thread_id
                        || meta.meta.segment_id.is_some()
                    {
                        return Err(malformed_lineage(
                            history_base.thread_id,
                            "alternate source rollout has another identity",
                        ));
                    }
                    path
                } else {
                    codex_rollout::resolve_rollout_reference_path_excluding(
                        store.config.codex_home.as_path(),
                        &failed.reference,
                        Some(&failed.path),
                    )
                    .await
                    .map_err(lineage_io_error)?
                };
            }
            let source_head = read_rollout_head(source_path.as_path()).await?;
            let source_meta = &source_head.session_meta;
            let reference = RolloutReferenceItem {
                rollout_path: source_path.clone(),
                thread_id: Some(source_meta.meta.id),
                rollout_id: Some(history_base.thread_id),
                rollout_timestamp: None,
                segment_id: source_meta.meta.segment_id,
                max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
                nth_user_message: None,
                compacted_replacement_history_filter_texts: None,
            };
            references.insert(source_path.clone(), reference);
            let fork_boundary = source_head.session_meta.meta.id != expected_thread_id;
            if fork_boundary && graph_depth >= codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH {
                let detail = format!(
                    "rollout reference graph exceeds maximum depth of {}",
                    codex_rollout::MAX_ROLLOUT_REFERENCE_DEPTH
                );
                return Err(malformed_lineage(expected_thread_id, &detail));
            }
            let next_filter_texts = inherited_filter_texts.clone();
            pending_segments.push(PendingLineageSegment {
                thread_id: expected_thread_id,
                rollout_id: expected_rollout_id,
                segment_id: head.session_meta.meta.segment_id,
                rollout_path: resolved_path,
                first_local_ordinal: head.first_local_ordinal,
                filter_texts: inherited_filter_texts.unwrap_or_default(),
                end,
                reference: None,
                goal_supervisor_provenance: segment_goal_supervisor_provenance,
                uses_history_base: true,
                uses_fork_boundary: fork_boundary,
            });
            expected_thread_id = source_head.session_meta.meta.id;
            expected_rollout_id = history_base.thread_id;
            rollout_path = source_path.clone();
            prefetched_head = Some((source_path, source_head));
            end = Some(history_base);
            inherited_filter_texts = next_filter_texts;
            goal_supervisor_provenance = GoalSupervisorLineageProvenance::Untrusted;
            graph_depth += usize::from(fork_boundary);
            continue;
        }

        pending_segments.push(PendingLineageSegment {
            thread_id: expected_thread_id,
            rollout_id: expected_rollout_id,
            segment_id: head.session_meta.meta.segment_id,
            rollout_path: resolved_path,
            first_local_ordinal: head.first_local_ordinal,
            filter_texts: inherited_filter_texts.unwrap_or_default(),
            end,
            reference: None,
            goal_supervisor_provenance: segment_goal_supervisor_provenance,
            uses_history_base: false,
            uses_fork_boundary: false,
        });
        break;
    }

    let mut segments: Vec<RolloutLineageSegment> = Vec::with_capacity(pending_segments.len());
    while let Some(pending) = pending_segments.pop() {
        if let Some(reference) = pending.reference {
            let end_path = segments
                .iter()
                .rev()
                .find(|segment| {
                    segment.rollout_id == reference.rollout_id
                        && reference.end_ordinal >= segment.start_ordinal
                        && segment
                            .end_ordinal_exclusive
                            .is_none_or(|ordinal| reference.end_ordinal <= ordinal)
                })
                .map(|segment| segment.rollout_path.clone());
            if let Err(error) = trim_to_ordinal(
                &mut segments,
                reference.rollout_id,
                reference.end_ordinal,
                offset_mode,
            )
            .await
            {
                if let Some(path) = end_path
                    && references.contains_key(&path)
                {
                    *failed = Some((path, None));
                }
                return Err(error);
            }
            if let Some(nth_user_message) = reference.nth_user_message {
                trim_before_nth_user_message(&mut segments, nth_user_message, offset_mode).await?;
            }
        }

        let file_len = tokio::fs::metadata(pending.rollout_path.as_path())
            .await
            .map_err(lineage_io_error)?
            .len();
        let jsonl_end_byte_offset =
            (!rollout_path_is_compressed(pending.rollout_path.as_path())).then_some(file_len);
        segments.push(RolloutLineageSegment {
            thread_id: pending.thread_id,
            rollout_id: pending.rollout_id,
            segment_id: pending.segment_id,
            rollout_path: pending.rollout_path,
            start_ordinal: pending.first_local_ordinal,
            physical_start_ordinal: pending.first_local_ordinal,
            history_page_visible: true,
            history_page_start: None,
            end_ordinal_exclusive: None,
            jsonl_end_byte_offset,
            end_byte_offset: Some(file_len),
            byte_boundary_recorded: false,
            physical_size: Some(file_len),
            filter_texts: pending.filter_texts,
            goal_supervisor_provenance: pending.goal_supervisor_provenance,
            uses_history_base: pending.uses_history_base,
            uses_fork_boundary: pending.uses_fork_boundary,
        });
        if let Some(end) = pending.end {
            let end_path = segments
                .iter()
                .rev()
                .find(|segment| {
                    segment.rollout_id == end.thread_id
                        && end.end_ordinal_exclusive >= segment.start_ordinal
                        && segment
                            .end_ordinal_exclusive
                            .is_none_or(|ordinal| end.end_ordinal_exclusive <= ordinal)
                })
                .map(|segment| segment.rollout_path.clone());
            if let Err(error) = trim_to_history_position(&mut segments, end, offset_mode).await {
                if let Some(path) = end_path
                    && references.contains_key(&path)
                {
                    *failed = Some((path, Some(end)));
                }
                return Err(error);
            }
        }
    }

    // Validate/truncate the traversed graph before restricting presentation. A revert may
    // remove the original child segment entirely; newer child segments still remain visible.
    if let Some((boundary_path, start, visible_paths)) = history_page_boundary {
        for segment in &mut segments {
            segment.history_page_visible = visible_paths.contains(&segment.rollout_path);
            segment.history_page_start = (segment.rollout_path == boundary_path).then_some(start);
        }
        if mode == LineageResolutionMode::HistoryPage {
            segments.retain_mut(|segment| {
                if !segment.history_page_visible {
                    return false;
                }
                if let Some(start) = segment.history_page_start {
                    segment.start_ordinal = segment.start_ordinal.max(start);
                }
                segment
                    .end_ordinal_exclusive
                    .is_none_or(|end| segment.start_ordinal < end)
            });
        }
    }
    Ok((segments, has_attached_visibility))
}

pub(super) async fn read_rollout_head(path: &Path) -> ThreadStoreResult<RolloutHead> {
    read_rollout_head_inner(path, false).await
}

/// Rejects ordinal-less references before a source scan classifies a lineage as native.
pub(super) async fn read_native_rollout_head(path: &Path) -> ThreadStoreResult<RolloutHead> {
    read_rollout_head_inner(path, true).await
}

async fn read_rollout_head_inner(
    path: &Path,
    reject_ordinal_less_reference: bool,
) -> ThreadStoreResult<RolloutHead> {
    let mut reader = codex_rollout::open_rollout_line_reader_exact(path)
        .await
        .map_err(lineage_io_error)?;
    #[cfg(test)]
    super::thread_history::test_observation::opened(path);
    let first = next_rollout_line(&mut reader)
        .await?
        .ok_or_else(|| malformed_lineage(ThreadId::default(), "source rollout is empty"))?;
    let RolloutItem::SessionMeta(session_meta) = first.item else {
        return Err(malformed_lineage(
            ThreadId::default(),
            "source rollout does not start with session metadata",
        ));
    };
    let empty_local_start = session_meta
        .meta
        .history_base
        .map_or(first.ordinal.unwrap_or(0), |base| {
            base.end_ordinal_exclusive
        })
        .checked_add(1)
        .ok_or_else(|| malformed_lineage(session_meta.meta.id, "source ordinal overflow"))?;
    let next = next_rollout_line(&mut reader).await?;
    let (leading_reference, first_local_ordinal, has_local_history) = match next {
        Some(RolloutLine {
            ordinal: Some(ordinal),
            item: RolloutItem::RolloutReference(reference),
            ..
        }) => {
            let has_local_history = match next_rollout_line(&mut reader).await? {
                Some(RolloutLine {
                    item: RolloutItem::SessionMeta(_) | RolloutItem::RolloutReference(_),
                    ..
                }) => {
                    return Err(malformed_lineage(
                        session_meta.meta.id,
                        "source rollout contains a non-leading metadata or reference record",
                    ));
                }
                Some(_) => true,
                None => false,
            };
            (Some((ordinal, reference)), ordinal, has_local_history)
        }
        Some(RolloutLine {
            ordinal: None,
            item: RolloutItem::RolloutReference(_),
            ..
        }) if reject_ordinal_less_reference => {
            return Err(malformed_lineage(
                session_meta.meta.id,
                "source rollout has a leading reference without an ordinal",
            ));
        }
        Some(line) => (None, line.ordinal.unwrap_or(empty_local_start), true),
        None => (None, empty_local_start, false),
    };
    Ok(RolloutHead {
        session_meta: *session_meta,
        session_meta_ordinal: first.ordinal,
        leading_reference,
        first_local_ordinal,
        has_local_history,
    })
}

/// Returns the ordinal of an active segment's leading same-thread reference.
///
/// A projection created from only the active segment can otherwise look current by byte offset
/// even though it omitted every visible turn from the referenced immutable segments.
pub(super) async fn leading_same_thread_reference_ordinal(
    path: &Path,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<u64>> {
    let head = read_rollout_head(path).await?;
    Ok(head
        .leading_reference
        .filter(|(_, reference)| {
            reference.thread_id == Some(thread_id) && reference.nth_user_message.is_none()
        })
        .map(|(ordinal, _)| ordinal))
}

async fn materialize_standalone_fork_source(path: &Path) -> ThreadStoreResult<PathBuf> {
    if !rollout_path_is_compressed(path) {
        return Ok(path.to_path_buf());
    }
    let head = read_rollout_head(path).await?;
    // Older readers require a newly shared standalone source to be plain JSONL. Existing
    // shared ancestors must remain unchanged while another process may archive their owner.
    if head.session_meta.meta.history_base.is_none() && head.leading_reference.is_none() {
        codex_rollout::materialize_rollout_for_reference(path)
            .await
            .map_err(lineage_io_error)
    } else {
        Ok(path.to_path_buf())
    }
}

pub(super) async fn read_rollout_bytes(path: &Path) -> ThreadStoreResult<Vec<u8>> {
    let path = path.to_path_buf();
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let bytes = tokio::task::spawn_blocking(move || {
        let mut reader = codex_rollout::open_rollout_seekable_reader(&path, || stop.is_closed())?;
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        Ok::<_, io::Error>(bytes)
    })
    .await
    .map_err(|error| lineage_io_error(io::Error::other(error)))?
    .map_err(lineage_io_error);
    drop(keep_running);
    bytes
}

async fn next_rollout_line(
    reader: &mut codex_rollout::RolloutLineReader,
) -> ThreadStoreResult<Option<RolloutLine>> {
    while let Some(line) = reader.next_line().await.map_err(lineage_io_error)? {
        if line.trim().is_empty() {
            continue;
        }
        let parsed = RolloutRecorder::parse_rollout_line_bytes(line.as_bytes()).map_err(|err| {
            ThreadStoreError::Internal {
                message: format!("failed to read paginated rollout line: {err}"),
            }
        })?;
        if parsed.is_some() {
            return Ok(parsed);
        }
    }
    Ok(None)
}

fn parse_rollout_bytes(
    path: &Path,
    bytes: &[u8],
    thread_id: ThreadId,
) -> ThreadStoreResult<Vec<(u64, RolloutLine)>> {
    // resolve_path validates SessionMeta and any leading reference before snapshot loading.
    // Interior damaged records use the same policy as ordinary file loading, not head recovery.
    let (parsed, _, _) = RolloutRecorder::load_rollout_lines_from_bytes(path, bytes)
        .map_err(|error| malformed_lineage(thread_id, error.to_string().as_str()))?;
    Ok(parsed)
}

async fn trim_to_history_position(
    segments: &mut Vec<RolloutLineageSegment>,
    end: HistoryPosition,
    offset_mode: LineageOffsetMode,
) -> ThreadStoreResult<()> {
    // This function validates the recorded byte boundary below, so asking `trim_to_ordinal` to
    // resolve the same file first would read every native predecessor twice.
    trim_to_ordinal(
        segments,
        end.thread_id,
        end.end_ordinal_exclusive,
        LineageOffsetMode::Deferred,
    )
    .await?;
    let Some(segment) = segments.iter_mut().rev().find(|segment| {
        segment.rollout_id == end.thread_id
            && end.end_ordinal_exclusive >= segment.start_ordinal
            && segment.end_ordinal_exclusive == Some(end.end_ordinal_exclusive)
    }) else {
        return Err(malformed_lineage(
            end.thread_id,
            "cutoff is outside resolved source rollout",
        ));
    };
    if offset_mode == LineageOffsetMode::Deferred {
        segment.byte_boundary_recorded = true;
        segment.jsonl_end_byte_offset = Some(end.end_byte_offset);
        segment.end_byte_offset = (!rollout_path_is_compressed(segment.rollout_path.as_path()))
            .then_some(end.end_byte_offset);
        return Ok(());
    }
    if !tokio::fs::symlink_metadata(&segment.rollout_path)
        .await
        .is_ok_and(|meta| meta.is_file())
    {
        segment.rollout_path = codex_rollout::existing_rollout_path(segment.rollout_path.as_path())
            .await
            .ok_or_else(|| malformed_lineage(end.thread_id, "missing source rollout"))?;
    }
    if segment
        .rollout_path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".zst"))
    {
        let path = segment.rollout_path.clone();
        let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
        let contains_prefix = tokio::task::spawn_blocking(move || {
            validate_compressed_history_position(&path, end, || stop.is_closed())
        })
        .await
        .map_err(|err| ThreadStoreError::Internal {
            message: format!("failed to join rollout prefix validation: {err}"),
        })?
        .map_err(lineage_io_error)?;
        drop(keep_running);
        if !contains_prefix {
            return Err(malformed_lineage(
                end.thread_id,
                "cutoff byte offset does not match its ordinal boundary",
            ));
        }
        segment.byte_boundary_recorded = true;
        segment.jsonl_end_byte_offset = Some(end.end_byte_offset);
        segment.end_byte_offset = None;
        return Ok(());
    }
    let bytes = tokio::fs::read(segment.rollout_path.as_path())
        .await
        .map_err(lineage_io_error)?;
    segment.end_byte_offset = Some(validated_history_byte_offset(&bytes, end)?);
    segment.byte_boundary_recorded = true;
    segment.jsonl_end_byte_offset = segment.end_byte_offset;
    Ok(())
}

fn validate_compressed_history_position(
    path: &Path,
    end: HistoryPosition,
    is_cancelled: impl Fn() -> bool,
) -> io::Result<bool> {
    let file = std::fs::File::open(path)?;
    let decoder = zstd::stream::read::Decoder::new(file)?;
    let mut reader = io::BufReader::new(CancellableRolloutReader {
        inner: decoder,
        is_cancelled,
    });
    let matches = compressed_history_position_matches(&mut reader, end)?;
    // The seekable reader previously decoded the entire file before checking the boundary.
    // Drain the stream to retain trailing-frame validation without a decompressed temporary file.
    io::copy(&mut reader, &mut io::sink())?;
    Ok(matches)
}

/// Stops a streaming decode when the task waiting for its boundary is dropped.
struct CancellableRolloutReader<R, F> {
    inner: R,
    is_cancelled: F,
}

impl<R: Read, F: Fn() -> bool> Read for CancellableRolloutReader<R, F> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if (self.is_cancelled)() {
            return Err(io::Error::other("rollout read cancelled"));
        }
        self.inner.read(buffer)
    }
}

/// Authenticates both parts of a native history boundary, including unordinaled suffixes.
pub(super) fn validated_history_byte_offset(
    bytes: &[u8],
    end: HistoryPosition,
) -> ThreadStoreResult<u64> {
    let end_byte_offset = usize::try_from(end.end_byte_offset).map_err(|_| {
        malformed_lineage(
            end.thread_id,
            "cutoff byte offset is past the source rollout",
        )
    })?;
    if end_byte_offset > bytes.len() {
        return Err(malformed_lineage(
            end.thread_id,
            "cutoff byte offset is past the source rollout",
        ));
    }
    if end_byte_offset != 0 && bytes.get(end_byte_offset.saturating_sub(1)) != Some(&b'\n') {
        return Err(malformed_lineage(
            end.thread_id,
            "cutoff byte offset is not a complete record boundary",
        ));
    }
    let ordinal_end_byte_offset =
        byte_offset_for_ordinal_in_bytes(bytes, end.end_ordinal_exclusive)?.ok_or_else(|| {
            malformed_lineage(end.thread_id, "plain rollout is missing its byte boundary")
        })?;
    if end.end_byte_offset != ordinal_end_byte_offset {
        let ordinal_end_byte_offset = usize::try_from(ordinal_end_byte_offset).map_err(|_| {
            malformed_lineage(
                end.thread_id,
                "ordinal byte boundary is past the source rollout",
            )
        })?;
        let valid_unordinaled_suffix = end_byte_offset < ordinal_end_byte_offset
            && bytes
                .get(end_byte_offset..ordinal_end_byte_offset)
                .ok_or_else(|| {
                    malformed_lineage(
                        end.thread_id,
                        "ordinal byte boundary is past the source rollout",
                    )
                })?
                .split_inclusive(|byte| *byte == b'\n')
                .all(|line| {
                    codex_rollout::rollout_ordinal_from_slice(line)
                        .is_ok_and(|ordinal| ordinal.is_none())
                });
        if !valid_unordinaled_suffix {
            return Err(malformed_lineage(
                end.thread_id,
                "cutoff byte offset does not match its ordinal boundary",
            ));
        }
    }
    // The recorded offset remains authoritative when unordinaled records were appended after the
    // selected boundary; ordinal-only reconstruction cannot recover that earlier cutoff.
    Ok(end.end_byte_offset)
}

fn compressed_history_position_matches(
    reader: impl io::Read,
    end: HistoryPosition,
) -> io::Result<bool> {
    use std::io::BufRead;
    let mut reader = io::BufReader::new(reader);
    let mut offset = 0u64;
    let mut suffix_is_unordinaled = true;
    let mut line = Vec::new();
    loop {
        line.clear();
        let count = reader.read_until(b'\n', &mut line)?;
        if count == 0 {
            return Ok(end.end_byte_offset <= offset
                && (end.end_byte_offset == offset || suffix_is_unordinaled));
        }
        let next = offset
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("rollout offset overflow"))?;
        if offset < end.end_byte_offset && end.end_byte_offset < next {
            return Ok(false);
        }
        if next == end.end_byte_offset && line.last() != Some(&b'\n') {
            return Ok(false);
        }
        // Before the byte boundary, a valid lower ordinal or no ordinal cannot affect the
        // result even if the payload is malformed. Decode the complete record for boundary
        // candidates and envelope errors, where canonical compatibility semantics matter.
        let skip_full_decode = offset < end.end_byte_offset
            && codex_rollout::rollout_ordinal_from_slice(&line).is_ok_and(|ordinal| {
                ordinal.is_none_or(|ordinal| ordinal < end.end_ordinal_exclusive)
            });
        let parsed = (!skip_full_decode).then(|| codex_rollout::parse_rollout_line_bytes(&line));
        if parsed
            .as_ref()
            .and_then(|parsed| parsed.as_ref().ok())
            .and_then(|line| line.ordinal)
            .is_some_and(|ordinal| ordinal >= end.end_ordinal_exclusive)
        {
            return Ok(end.end_byte_offset <= offset
                && (end.end_byte_offset == offset || suffix_is_unordinaled));
        }
        if offset >= end.end_byte_offset
            && !parsed.is_some_and(|parsed| parsed.is_ok_and(|line| line.ordinal.is_none()))
        {
            suffix_is_unordinaled = false;
        }
        offset = next;
    }
}

async fn trim_to_ordinal(
    segments: &mut Vec<RolloutLineageSegment>,
    rollout_id: ThreadId,
    end_ordinal_exclusive: u64,
    offset_mode: LineageOffsetMode,
) -> ThreadStoreResult<()> {
    if end_ordinal_exclusive == 0 {
        return Err(malformed_lineage(
            rollout_id,
            "cutoff cannot include source session metadata",
        ));
    }
    let contains_previous_ordinal = |segment: &RolloutLineageSegment| {
        segment.rollout_id == rollout_id
            && end_ordinal_exclusive > segment.start_ordinal
            && segment
                .end_ordinal_exclusive
                .is_none_or(|end| end_ordinal_exclusive <= end)
    };
    let empty_segment_at_cutoff = |segment: &RolloutLineageSegment| {
        segment.rollout_id == rollout_id
            && end_ordinal_exclusive == segment.start_ordinal
            && segment
                .end_ordinal_exclusive
                .is_none_or(|end| end_ordinal_exclusive <= end)
    };
    let Some(index) = segments
        .iter()
        .rposition(contains_previous_ordinal)
        .or_else(|| segments.iter().rposition(empty_segment_at_cutoff))
    else {
        return Err(malformed_lineage(
            rollout_id,
            "cutoff is outside resolved source rollout",
        ));
    };
    segments.truncate(index + 1);
    let segment = &mut segments[index];
    if segment.end_ordinal_exclusive == Some(end_ordinal_exclusive)
        && segment.jsonl_end_byte_offset.is_some()
    {
        return Ok(());
    }
    segment.end_ordinal_exclusive = Some(end_ordinal_exclusive);
    segment.byte_boundary_recorded = false;
    segment.end_byte_offset = if offset_mode == LineageOffsetMode::Resolve {
        byte_offset_for_ordinal(segment.rollout_path.as_path(), end_ordinal_exclusive).await?
    } else {
        None
    };
    segment.jsonl_end_byte_offset = segment.end_byte_offset;
    Ok(())
}

pub(super) async fn byte_offset_for_ordinal(
    path: &Path,
    end_ordinal_exclusive: u64,
) -> ThreadStoreResult<Option<u64>> {
    if path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".zst"))
    {
        return Ok(None);
    }
    let bytes = tokio::fs::read(path).await.map_err(lineage_io_error)?;
    byte_offset_for_ordinal_in_bytes(bytes.as_slice(), end_ordinal_exclusive)
}

fn byte_offset_for_ordinal_in_bytes(
    bytes: &[u8],
    end_ordinal_exclusive: u64,
) -> ThreadStoreResult<Option<u64>> {
    let mut offset = 0u64;
    for physical_line in bytes.split_inclusive(|byte| *byte == b'\n') {
        let line_len = u64::try_from(physical_line.len())
            .map_err(|_| malformed_lineage(ThreadId::default(), "rollout byte offset overflow"))?;
        let next_offset = offset.checked_add(line_len).ok_or_else(|| {
            malformed_lineage(ThreadId::default(), "rollout byte offset overflow")
        })?;
        if let Ok(Some(ordinal)) = codex_rollout::rollout_ordinal_from_slice(physical_line)
            && ordinal >= end_ordinal_exclusive
        {
            return Ok(Some(offset));
        }
        offset = next_offset;
    }
    Ok(Some(offset))
}

pub(super) async fn exact_byte_offset_for_ordinal(
    path: &Path,
    end_ordinal_exclusive: u64,
) -> ThreadStoreResult<Option<u64>> {
    if !path.to_string_lossy().ends_with(".zst") {
        return byte_offset_for_ordinal(path, end_ordinal_exclusive).await;
    }
    let path = path.to_path_buf();
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let result = tokio::task::spawn_blocking(move || {
        use std::io::BufRead;
        let reader = codex_rollout::open_rollout_seekable_reader_with_exact_path(
            &path,
            || stop.is_closed(),
            true,
        )?;
        let mut reader = io::BufReader::new(reader);
        let mut line = Vec::new();
        let mut offset = 0u64;
        let mut previous_ordinal = None;
        loop {
            line.clear();
            let count = reader.read_until(b'\n', &mut line)?;
            if count == 0 {
                return if previous_ordinal.and_then(|ordinal: u64| ordinal.checked_add(1))
                    == Some(end_ordinal_exclusive)
                {
                    Ok::<_, io::Error>(Some(offset))
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "rollout is missing its ordinal boundary",
                    ))
                };
            }
            let parsed =
                codex_rollout::parse_rollout_line_bytes(&line).map_err(io::Error::other)?;
            if let Some(ordinal) = parsed.ordinal {
                if ordinal >= end_ordinal_exclusive {
                    return if previous_ordinal.and_then(|previous: u64| previous.checked_add(1))
                        == Some(end_ordinal_exclusive)
                    {
                        Ok(Some(offset))
                    } else {
                        Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "rollout ordinal boundary is incomplete",
                        ))
                    };
                }
                if previous_ordinal.is_some_and(|previous| ordinal <= previous) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "rollout ordinals are not strictly increasing",
                    ));
                }
                previous_ordinal = Some(ordinal);
            }
            offset = offset
                .checked_add(count as u64)
                .ok_or_else(|| io::Error::other("rollout offset overflow"))?;
        }
    })
    .await
    .map_err(|error| ThreadStoreError::Internal {
        message: format!("failed to join rollout boundary scan: {error}"),
    })?
    .map_err(lineage_io_error);
    drop(keep_running);
    result
}

pub(super) async fn exact_decoded_length(path: &Path) -> ThreadStoreResult<u64> {
    if !path.to_string_lossy().ends_with(".zst") {
        return tokio::fs::metadata(path)
            .await
            .map(|metadata| metadata.len())
            .map_err(lineage_io_error);
    }
    let path = path.to_path_buf();
    let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
    let result = tokio::task::spawn_blocking(move || {
        use std::io::Seek;
        let mut reader = codex_rollout::open_rollout_seekable_reader_with_exact_path(
            &path,
            || stop.is_closed(),
            true,
        )?;
        reader.seek(std::io::SeekFrom::End(0))
    })
    .await
    .map_err(|error| ThreadStoreError::Internal {
        message: format!("failed to join decoded length scan: {error}"),
    })?
    .map_err(lineage_io_error);
    drop(keep_running);
    result
}

#[derive(Clone, Copy)]
struct UserBoundary {
    segment_index: usize,
    rollout_ordinal: u64,
}

async fn trim_before_nth_user_message(
    segments: &mut Vec<RolloutLineageSegment>,
    nth_user_message: usize,
    offset_mode: LineageOffsetMode,
) -> ThreadStoreResult<()> {
    if nth_user_message == usize::MAX {
        return Ok(());
    }
    let mut event_boundaries = Vec::new();
    let mut response_boundaries = Vec::new();
    let mut canonical_user_items = HashSet::new();
    let mut active_turn_start = None;
    for (segment_index, segment) in segments.iter().enumerate() {
        let (lines, _, parse_errors) = codex_rollout::RolloutRecorder::load_rollout_lines_exact(
            segment.rollout_path.as_path(),
        )
        .await
        .map_err(lineage_io_error)?;
        if parse_errors != 0 {
            return Err(malformed_lineage(
                segment.thread_id,
                "source rollout contains invalid records",
            ));
        }
        if let Some(end) = segment.end_ordinal_exclusive {
            // Authenticate the original reference cutoff before a user-message boundary replaces
            // it. Otherwise the shorter prefix can conceal an ordinal beyond the source's end.
            let actual_end = lines
                .iter()
                .filter_map(|line| line.ordinal)
                .take_while(|ordinal| *ordinal < end)
                .last()
                .and_then(|ordinal| ordinal.checked_add(1));
            let empty_compatibility_prefix = end == segment.start_ordinal
                && matches!(
                    lines.as_slice(),
                    [
                        RolloutLine {
                            ordinal: Some(0),
                            item: RolloutItem::SessionMeta(_),
                            ..
                        },
                        RolloutLine {
                            ordinal: Some(reference_ordinal),
                            item: RolloutItem::RolloutReference(_),
                            ..
                        },
                        ..
                    ] if *reference_ordinal == end
                );
            if actual_end != Some(end) && !empty_compatibility_prefix {
                return Err(malformed_lineage(
                    segment.rollout_id,
                    format!("cutoff ordinal {end} is not a source boundary").as_str(),
                ));
            }
        }
        for line in lines {
            let Some(ordinal) = line.ordinal else {
                continue;
            };
            if ordinal < segment.start_ordinal
                || segment
                    .end_ordinal_exclusive
                    .is_some_and(|end| ordinal >= end)
            {
                continue;
            }
            let boundary = active_turn_start.unwrap_or(UserBoundary {
                segment_index,
                rollout_ordinal: ordinal,
            });
            match line.item {
                RolloutItem::EventMsg {
                    event: EventMsg::TurnStarted(_),
                    ..
                } => {
                    active_turn_start = Some(UserBoundary {
                        segment_index,
                        rollout_ordinal: ordinal,
                    });
                }
                RolloutItem::EventMsg {
                    event: EventMsg::UserMessage(_),
                    ..
                } => {
                    event_boundaries.push(boundary);
                }
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(event),
                    ..
                } if matches!(event.item, codex_protocol::items::TurnItem::UserMessage(_))
                    && canonical_user_items.insert((event.turn_id.clone(), event.item.id())) =>
                {
                    event_boundaries.push(boundary);
                }
                RolloutItem::ResponseItem(item) if item.is_user_message() => {
                    response_boundaries.push(boundary);
                }
                RolloutItem::EventMsg {
                    event: EventMsg::TurnComplete(_) | EventMsg::TurnAborted(_),
                    ..
                } => {
                    active_turn_start = None;
                }
                RolloutItem::EventMsg {
                    event: EventMsg::ThreadRolledBack(rollback),
                    ..
                } => {
                    let count = usize::try_from(rollback.num_turns).unwrap_or(usize::MAX);
                    event_boundaries.truncate(event_boundaries.len().saturating_sub(count));
                    response_boundaries.truncate(response_boundaries.len().saturating_sub(count));
                }
                _ => {}
            }
        }
    }
    let boundaries = if event_boundaries.is_empty() {
        response_boundaries
    } else {
        event_boundaries
    };
    let Some(boundary) = boundaries.get(nth_user_message).copied() else {
        return Ok(());
    };
    segments.truncate(boundary.segment_index + 1);
    let segment = &mut segments[boundary.segment_index];
    segment.end_ordinal_exclusive = Some(boundary.rollout_ordinal);
    segment.byte_boundary_recorded = false;
    segment.end_byte_offset = if offset_mode == LineageOffsetMode::Resolve {
        byte_offset_for_ordinal(segment.rollout_path.as_path(), boundary.rollout_ordinal).await?
    } else {
        None
    };
    segment.jsonl_end_byte_offset = segment.end_byte_offset;
    Ok(())
}

fn rollout_path_is_compressed(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".zst"))
}

pub(super) fn filter_rollout_item(item: &mut RolloutItem, filter_texts: &[String]) -> bool {
    if filter_texts.is_empty() {
        return true;
    }
    match item {
        RolloutItem::Compacted(compacted) => {
            if let Some(replacement_history) = compacted.replacement_history.as_mut() {
                replacement_history
                    .retain(|item| !matches_filtered_developer_message(&item.item, filter_texts));
            }
            true
        }
        RolloutItem::ResponseItem(item) => {
            !matches_filtered_developer_message(&item.item, filter_texts)
        }
        _ => true,
    }
}

fn matches_filtered_developer_message(item: &ResponseItem, filter_texts: &[String]) -> bool {
    let ResponseItem::Message { role, content, .. } = item else {
        return false;
    };
    let [ContentItem::InputText { text }] = content.as_slice() else {
        return false;
    };
    role == "developer" && filter_texts.iter().any(|filter_text| filter_text == text)
}

fn malformed_lineage(thread_id: ThreadId, detail: &str) -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: format!("invalid paginated history lineage for {thread_id}: {detail}"),
    }
}

fn lineage_io_error(err: io::Error) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to read paginated history lineage: {err}"),
    }
}

#[cfg(test)]
#[path = "rollout_lineage_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "rollout_lineage_corrupt_records_tests.rs"]
mod corrupt_records_tests;
