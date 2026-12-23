//! Persist Codex session rollouts (.jsonl) so sessions can be replayed or inspected later.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::fs;
use std::fs::File;
use std::io::Error as IoError;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use chrono::SecondsFormat;
use codex_protocol::RolloutId;
use codex_protocol::SegmentId;
use codex_protocol::SessionId;
use codex_protocol::ThreadId;
use codex_protocol::capabilities::SelectedCapabilityRoot;
use codex_protocol::dynamic_tools::DynamicToolSpec;
use codex_protocol::models::BaseInstructions;
use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::FormatItem;
use time::macros::format_description;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::error;
use tracing::info;
use tracing::trace;
use tracing::warn;

use super::ARCHIVED_SESSIONS_SUBDIR;
use super::SESSIONS_SUBDIR;
use super::compression;
use super::list::Cursor;
use super::list::PositionedThreadsPage;
use super::list::SortDirection;
use super::list::ThreadItem;
use super::list::ThreadListConfig;
use super::list::ThreadListLayout;
use super::list::ThreadSortKey;
use super::list::ThreadsPage;
use super::list::get_positioned_threads_in_root_with_state_db;
use super::list::get_threads;
use super::list::get_threads_in_root;
use super::list::get_threads_with_state_db;
use super::list::parse_cursor;
use super::list::parse_timestamp_uuid_from_filename;
use super::metadata;
use super::ordinal::RolloutOrdinalState;
use super::ordinal::ordinal_state_for_rollout;
use super::record_loader::RolloutLineLoader;
use super::rollout_file_name::RolloutFileName;
use super::session_index::find_thread_names_by_ids;
use crate::InitialHistory;
use crate::ResumedHistory;
use crate::RolloutItem;
use crate::RolloutLine;
use crate::config::RolloutConfigView;
use crate::state_db;
use crate::state_db::StateDbHandle;
use codex_git_utils::collect_git_info;
use codex_git_utils::get_git_repo_root;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::GitInfo as ProtocolGitInfo;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionContextWindow;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::SessionMetaLine;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadSource;
use codex_state::StateRuntime;
use codex_utils_path as path_utils;

/// Writes canonical session rollout items to JSONL.
///
/// Rollouts are recorded as JSONL and can be inspected with tools such as:
///
/// ```ignore
/// $ jq -C . ~/.codex/sessions/rollout-2025-05-07T17-24-21-5973b6c0-94b8-487b-a530-2aeb6098ae0e.jsonl
/// $ fx ~/.codex/sessions/rollout-2025-05-07T17-24-21-5973b6c0-94b8-487b-a530-2aeb6098ae0e.jsonl
/// ```
#[derive(Clone)]
pub struct RolloutRecorder {
    tx: Sender<RolloutCmd>,
    writer_task: Arc<RolloutWriterTask>,
    pub(crate) rollout_path: PathBuf,
    // Replacement writers must keep the live thread's image storage policy.
    image_mode: RolloutImageMode,
    // Retain the creation timestamp after the writer consumes its deferred metadata.
    creation_timestamp: Option<String>,
}

/// How a paginated rollout records images.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RolloutImageMode {
    #[default]
    Inline,
    BlobReferences,
}

impl RolloutImageMode {
    /// Returns whether the writer keeps image bytes in the rollout.
    pub fn is_inline(&self) -> bool {
        *self == Self::Inline
    }

    fn image_owner(self, meta: &SessionMeta) -> Option<crate::RolloutImageOwner> {
        (self == Self::BlobReferences && meta.history_mode == ThreadHistoryMode::Paginated)
            .then_some(crate::RolloutImageOwner::new(meta.session_id, meta.id))
    }
}

/// A live thread has already checked Git, even if the workspace had no repository.
#[derive(Clone)]
pub enum RolloutGitInfo {
    CollectOnWrite,
    Captured(Option<ProtocolGitInfo>),
}

#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum RolloutRecorderParams {
    Create {
        session_id: SessionId,
        conversation_id: ThreadId,
        /// Overrides the rollout ID encoded in the filename.
        ///
        /// Normally this is `None`, so the filename is
        /// `rollout-<timestamp>-<conversation_id>.jsonl`. `thread/revert` sets it, producing
        /// `rollout-<timestamp>-<conversation_id>_<rollout_id>.jsonl`, because revert keeps the
        /// thread ID stable while creating a new immutable rollout file.
        rollout_id_override: Option<RolloutId>,
        forked_from_id: Option<ThreadId>,
        attached_thread: bool,
        forked_from_ordinal_exclusive: Option<u64>,
        parent_thread_id: Option<ThreadId>,
        source: Box<SessionSource>,
        thread_source: Option<ThreadSource>,
        originator: String,
        account_scoped: bool,
        creator_user_id: Option<String>,
        creator_account_id: Option<String>,
        base_instructions: BaseInstructions,
        dynamic_tools: Vec<DynamicToolSpec>,
        selected_capability_roots: Vec<SelectedCapabilityRoot>,
        runtime_workspace_roots: Option<Vec<PathBuf>>,
        multi_agent_version: Option<MultiAgentVersion>,
        history_mode: ThreadHistoryMode,
        history_base: Option<HistoryPosition>,
        subagent_history_start_ordinal: Option<u64>,
        /// First lineage-relative ordinal written to this rollout.
        initial_rollout_ordinal: u64,
        initial_window_id: Option<codex_protocol::ContextWindowId>,
        image_mode: RolloutImageMode,
        git_info: RolloutGitInfo,
    },
    /// Creates a replacement or fork rollout at a specific path without resetting its ordinal.
    CreateAtPath {
        path: PathBuf,
        session_meta: Box<SessionMeta>,
        base_instructions: BaseInstructions,
        dynamic_tools: Vec<DynamicToolSpec>,
        initial_rollout_ordinal: u64,
        image_mode: RolloutImageMode,
    },
    Resume {
        path: PathBuf,
        image_mode: RolloutImageMode,
        /// The last projected physical position, checked before changing the file.
        checkpoint: Option<HistoryPosition>,
    },
}

enum RolloutCmd {
    AddItems(Vec<RolloutItem>),
    ReadUnpersistedSessionMeta {
        ack: oneshot::Sender<Option<SessionMeta>>,
    },
    BufferedItems {
        ack: oneshot::Sender<Vec<RolloutItem>>,
    },
    Persist {
        ack: oneshot::Sender<std::io::Result<()>>,
    },
    /// Ensure all prior writes are processed; respond when flushed.
    Flush {
        ack: oneshot::Sender<std::io::Result<()>>,
    },
    Shutdown {
        ack: oneshot::Sender<std::io::Result<()>>,
    },
    Discard {
        ack: oneshot::Sender<()>,
    },
}

/// Observable state for the background rollout writer task.
#[derive(Default)]
struct RolloutWriterTask {
    // The task, not just its caller, owns the lock until queued file writes finish.
    _writer_lock: Option<Arc<crate::WriterLockGuard>>,
    /// Only the recorder that creates the rollout can publish its first metadata line.
    creation_meta_flushed: Option<AtomicBool>,
    handle: Mutex<Option<JoinHandle<()>>>,
    terminal_failure: Mutex<Option<Arc<IoError>>>,
}

impl RolloutWriterTask {
    /// Store the spawned task handle so it remains owned for the lifetime of recorder clones.
    fn set_handle(&self, handle: JoinHandle<()>) {
        let mut guard = self
            .handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(handle);
    }

    /// Remember a terminal task failure for future recorder API calls.
    fn mark_failed(&self, err: &IoError) {
        let mut guard = self
            .terminal_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(Arc::new(clone_io_error(err)));
    }

    /// Return the terminal writer-task failure, if the task exited with an error.
    fn terminal_failure(&self) -> Option<IoError> {
        let guard = self
            .terminal_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().map(|err| clone_io_error(err.as_ref()))
    }
}

fn clone_io_error(err: &IoError) -> IoError {
    IoError::new(err.kind(), err.to_string())
}

impl RolloutRecorderParams {
    pub fn with_attached_thread(mut self, attached_thread: bool) -> Self {
        if let Self::Create {
            attached_thread: value,
            ..
        } = &mut self
        {
            *value = attached_thread;
        }
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conversation_id: ThreadId,
        forked_from_id: Option<ThreadId>,
        parent_thread_id: Option<ThreadId>,
        source: SessionSource,
        thread_source: Option<ThreadSource>,
        originator: String,
        base_instructions: BaseInstructions,
        dynamic_tools: Vec<DynamicToolSpec>,
    ) -> Self {
        Self::Create {
            session_id: conversation_id.into(),
            conversation_id,
            rollout_id_override: None,
            forked_from_id,
            attached_thread: false,
            forked_from_ordinal_exclusive: None,
            parent_thread_id,
            source: Box::new(source),
            thread_source,
            originator,
            account_scoped: false,
            creator_user_id: None,
            creator_account_id: None,
            base_instructions,
            dynamic_tools,
            selected_capability_roots: Vec::new(),
            runtime_workspace_roots: None,
            multi_agent_version: None,
            history_mode: Default::default(),
            history_base: None,
            subagent_history_start_ordinal: None,
            initial_rollout_ordinal: 0,
            initial_window_id: None,
            image_mode: RolloutImageMode::Inline,
            git_info: RolloutGitInfo::CollectOnWrite,
        }
    }

    pub fn with_git_info(mut self, git_info: RolloutGitInfo) -> Self {
        if let Self::Create {
            git_info: value, ..
        } = &mut self
        {
            *value = git_info;
        }
        self
    }

    /// Record the authenticated identity at thread creation, or preserve it on revert.
    pub fn with_creator(
        mut self,
        user_id: Option<String>,
        account_id: Option<String>,
        account_scoped: bool,
    ) -> Self {
        if let Self::Create {
            creator_user_id,
            creator_account_id,
            account_scoped: scoped,
            ..
        } = &mut self
        {
            *scoped = account_scoped;
            *creator_user_id = user_id;
            *creator_account_id = account_id;
        }
        self
    }

    pub fn with_session_id(mut self, session_id: SessionId) -> Self {
        if let Self::Create { session_id: id, .. } = &mut self {
            *id = session_id;
        }
        self
    }

    /// Override the rollout ID while preserving the thread ID.
    ///
    /// This is for creating a new immutable rollout file for an existing thread.
    pub fn with_rollout_id(mut self, rollout_id: RolloutId) -> Self {
        if let Self::Create {
            rollout_id_override,
            ..
        } = &mut self
        {
            *rollout_id_override = Some(rollout_id);
        }
        self
    }

    pub fn with_selected_capability_roots(
        mut self,
        selected_capability_roots: Vec<SelectedCapabilityRoot>,
    ) -> Self {
        if let Self::Create {
            selected_capability_roots: roots,
            ..
        } = &mut self
        {
            *roots = selected_capability_roots;
        }
        self
    }

    pub fn with_runtime_workspace_roots(
        mut self,
        runtime_workspace_roots: Option<Vec<PathBuf>>,
    ) -> Self {
        if let Self::Create {
            runtime_workspace_roots: roots,
            ..
        } = &mut self
        {
            *roots = runtime_workspace_roots;
        }
        self
    }

    pub fn with_multi_agent_version(
        mut self,
        multi_agent_version: Option<MultiAgentVersion>,
    ) -> Self {
        if let Self::Create {
            multi_agent_version: version,
            ..
        } = &mut self
        {
            *version = multi_agent_version;
        }
        self
    }

    pub fn with_history_mode(mut self, history_mode: ThreadHistoryMode) -> Self {
        if let Self::Create {
            history_mode: mode, ..
        } = &mut self
        {
            *mode = history_mode;
        }
        self
    }

    pub fn with_history_base(mut self, history_base: Option<HistoryPosition>) -> Self {
        if let Self::Create {
            history_base: base, ..
        } = &mut self
        {
            *base = history_base;
        }
        self
    }

    /// Set the logical fork boundary independently of the physical history base.
    pub fn with_forked_from_ordinal_exclusive(mut self, cutoff: Option<u64>) -> Self {
        if let Self::Create {
            forked_from_ordinal_exclusive,
            ..
        } = &mut self
        {
            *forked_from_ordinal_exclusive = cutoff;
        }
        self
    }

    pub fn with_subagent_history_start_ordinal(
        mut self,
        subagent_history_start_ordinal: Option<u64>,
    ) -> Self {
        if let Self::Create {
            subagent_history_start_ordinal: ordinal,
            ..
        } = &mut self
        {
            *ordinal = subagent_history_start_ordinal;
        }
        self
    }

    pub fn with_initial_window_id(
        mut self,
        initial_window_id: codex_protocol::ContextWindowId,
    ) -> Self {
        if let Self::Create {
            initial_window_id: window_id,
            ..
        } = &mut self
        {
            *window_id = Some(initial_window_id);
        }
        self
    }

    /// Sets the first lineage-relative ordinal for a newly created paginated rollout.
    pub fn with_initial_rollout_ordinal(mut self, initial_rollout_ordinal: u64) -> Self {
        if let Self::Create {
            initial_rollout_ordinal: ordinal,
            ..
        } = &mut self
        {
            *ordinal = initial_rollout_ordinal;
        }
        self
    }

    pub fn resume(path: PathBuf) -> Self {
        Self::Resume {
            path,
            checkpoint: None,
            image_mode: RolloutImageMode::Inline,
        }
    }

    /// Selects how to write images in paginated rollouts.
    pub fn with_image_mode(mut self, mode: RolloutImageMode) -> Self {
        match &mut self {
            Self::Create { image_mode, .. }
            | Self::CreateAtPath { image_mode, .. }
            | Self::Resume { image_mode, .. } => *image_mode = mode,
        }
        self
    }
}

#[derive(Clone, Copy)]
enum ThreadListArchiveFilter {
    Active,
    Archived,
}

#[derive(Clone, Copy)]
enum ThreadListRepairMode {
    ScanAndRepair,
    StateDbOnly,
}

impl RolloutRecorder {
    /// List threads (rollout files) under the provided Codex home directory.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_threads(
        state_db_ctx: Option<StateDbHandle>,
        config: &impl RolloutConfigView,
        page_size: usize,
        cursor: Option<&Cursor>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        allowed_sources: &[SessionSource],
        model_providers: Option<&[String]>,
        cwd_filters: Option<&[PathBuf]>,
        default_provider: &str,
        search_term: Option<&str>,
        include_attached_threads: bool,
    ) -> std::io::Result<ThreadsPage> {
        Self::list_threads_with_db_fallback(
            state_db_ctx,
            config,
            page_size,
            cursor,
            sort_key,
            sort_direction,
            allowed_sources,
            model_providers,
            cwd_filters,
            default_provider,
            ThreadListArchiveFilter::Active,
            ThreadListRepairMode::ScanAndRepair,
            search_term,
            include_attached_threads,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn list_threads_from_state_db(
        state_db_ctx: Option<StateDbHandle>,
        config: &impl RolloutConfigView,
        page_size: usize,
        cursor: Option<&Cursor>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        allowed_sources: &[SessionSource],
        model_providers: Option<&[String]>,
        cwd_filters: Option<&[PathBuf]>,
        default_provider: &str,
        search_term: Option<&str>,
    ) -> std::io::Result<ThreadsPage> {
        Self::list_threads_with_db_fallback(
            state_db_ctx,
            config,
            page_size,
            cursor,
            sort_key,
            sort_direction,
            allowed_sources,
            model_providers,
            cwd_filters,
            default_provider,
            ThreadListArchiveFilter::Active,
            ThreadListRepairMode::StateDbOnly,
            search_term,
            /*include_attached_threads*/ false,
        )
        .await
    }

    /// List archived threads (rollout files) under the archived sessions directory.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_archived_threads(
        state_db_ctx: Option<StateDbHandle>,
        config: &impl RolloutConfigView,
        page_size: usize,
        cursor: Option<&Cursor>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        allowed_sources: &[SessionSource],
        model_providers: Option<&[String]>,
        cwd_filters: Option<&[PathBuf]>,
        default_provider: &str,
        search_term: Option<&str>,
        include_attached_threads: bool,
    ) -> std::io::Result<ThreadsPage> {
        Self::list_threads_with_db_fallback(
            state_db_ctx,
            config,
            page_size,
            cursor,
            sort_key,
            sort_direction,
            allowed_sources,
            model_providers,
            cwd_filters,
            default_provider,
            ThreadListArchiveFilter::Archived,
            ThreadListRepairMode::ScanAndRepair,
            search_term,
            include_attached_threads,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn list_threads_with_db_fallback(
        state_db_ctx: Option<StateDbHandle>,
        config: &impl RolloutConfigView,
        page_size: usize,
        cursor: Option<&Cursor>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        allowed_sources: &[SessionSource],
        model_providers: Option<&[String]>,
        cwd_filters: Option<&[PathBuf]>,
        default_provider: &str,
        archive_filter: ThreadListArchiveFilter,
        repair_mode: ThreadListRepairMode,
        search_term: Option<&str>,
        include_attached_threads: bool,
    ) -> std::io::Result<ThreadsPage> {
        let codex_home = config.codex_home();
        let sqlite = config.sqlite_config();
        let archived = match archive_filter {
            ThreadListArchiveFilter::Active => false,
            ThreadListArchiveFilter::Archived => true,
        };
        let relation_filter =
            include_attached_threads.then_some(codex_state::ThreadRelationFilter::IncludeAttached);
        if matches!(repair_mode, ThreadListRepairMode::StateDbOnly) {
            return state_db::list_threads_db(
                state_db_ctx.as_deref(),
                sqlite,
                page_size,
                cursor,
                sort_key,
                sort_direction,
                allowed_sources,
                model_providers,
                cwd_filters,
                /*included_thread_ids*/ None,
                relation_filter,
                archived,
                /*section*/ None,
                /*project_id*/ None,
                search_term,
            )
            .await
            .map(Into::into)
            .ok_or_else(|| std::io::Error::other("failed to list threads from state database"));
        }
        if cwd_filters.is_some_and(<[std::path::PathBuf]>::is_empty) {
            return Ok(ThreadsPage::default());
        }

        let listing_has_metadata_filters = !allowed_sources.is_empty()
            || model_providers.is_some()
            || cwd_filters.is_some()
            || search_term.is_some();
        // Filesystem-first listing intentionally overfetches so we can repair stale/missing
        // SQLite rows before returning the scan page for filtered listings or the DB page for
        // unfiltered listings.
        let file_config = ThreadListConfig {
            allowed_sources,
            model_providers,
            cwd_filters,
            default_provider,
            layout: if archived {
                ThreadListLayout::Flat
            } else {
                ThreadListLayout::NestedByDate
            },
            include_attached_threads,
        };
        let fs_page = match sort_direction {
            SortDirection::Asc => {
                // SQLite needs one extra indexed row to produce a recency cursor.
                let scan_size = if sort_key == ThreadSortKey::RecencyAt && state_db_ctx.is_some() {
                    page_size.saturating_add(1)
                } else {
                    page_size
                };
                list_threads_from_files_asc(
                    codex_home,
                    scan_size,
                    cursor,
                    sort_key,
                    file_config,
                    search_term,
                    state_db_ctx.as_deref(),
                )
                .await?
            }
            SortDirection::Desc => {
                list_threads_from_files_desc(
                    codex_home,
                    page_size.saturating_mul(2),
                    cursor,
                    sort_key,
                    file_config,
                    search_term,
                    state_db_ctx.as_deref(),
                )
                .await?
            }
        };

        let Some(state_db) = state_db_ctx.as_deref() else {
            // Keep legacy behavior when SQLite is unavailable: return filesystem results
            // at the requested page size.
            codex_state::record_fallback(
                "list_threads",
                "db_unavailable",
                /*telemetry_override*/ None,
            );
            return Ok(page_from_filesystem_scan(
                fs_page,
                sort_direction,
                page_size,
                sort_key,
            ));
        };

        // For metadata-filtered listings the filesystem page is the page we return. Track those
        // IDs so the later DB page only triggers full reconciliation for DB-only hits.
        let fs_page_thread_ids = fs_page
            .page
            .items
            .iter()
            .filter_map(|item| item.thread_id)
            .collect::<HashSet<_>>();

        // Warm the DB by repairing every filesystem hit before querying SQLite. Source/provider/cwd
        // filters are already validated from rollout head metadata, so lightweight read-repair is
        // enough there. Search can depend on full title metadata, so keep full reconciliation.
        for item in &fs_page.page.items {
            if search_term.is_some() {
                state_db::reconcile_rollout_from_disk(
                    state_db,
                    item.path.as_path(),
                    default_provider,
                    Some(archived),
                    Some(codex_home),
                )
                .await;
            } else {
                state_db::read_repair_rollout_path(
                    state_db_ctx.as_deref(),
                    item.thread_id,
                    Some(archived),
                    item.path.as_path(),
                )
                .await;
            }
        }

        let db_page = state_db::list_threads_db(
            state_db_ctx.as_deref(),
            sqlite,
            page_size,
            cursor,
            sort_key,
            sort_direction,
            allowed_sources,
            model_providers,
            cwd_filters,
            /*included_thread_ids*/ None,
            relation_filter,
            archived,
            /*section*/ None,
            /*project_id*/ None,
            search_term,
        )
        .await;
        if let Some(db_page) = db_page {
            if search_term.is_some() && (!db_page.items.is_empty() || cursor.is_some()) {
                for item in &db_page.items {
                    state_db::reconcile_rollout(
                        state_db_ctx.as_deref(),
                        item.rollout_path.as_path(),
                        default_provider,
                        /*builder*/ None,
                        &[],
                        Some(archived),
                        /*new_thread_memory_mode*/ None,
                    )
                    .await;
                }
                if let Some(repaired_db_page) = state_db::list_threads_db(
                    state_db_ctx.as_deref(),
                    sqlite,
                    page_size,
                    cursor,
                    sort_key,
                    sort_direction,
                    allowed_sources,
                    model_providers,
                    cwd_filters,
                    /*included_thread_ids*/ None,
                    relation_filter,
                    archived,
                    /*section*/ None,
                    /*project_id*/ None,
                    search_term,
                )
                .await
                {
                    return Ok(repaired_db_page.into());
                }
                return Ok(db_page.into());
            }
            if listing_has_metadata_filters {
                for item in &db_page.items {
                    // Rows that also appeared in the filesystem page were just validated from the
                    // rollout head. Rows only found by SQLite may be stale filter matches, so fully
                    // reconcile those before returning the filesystem-backed page.
                    if fs_page_thread_ids.contains(&item.id) {
                        continue;
                    }
                    state_db::reconcile_rollout(
                        state_db_ctx.as_deref(),
                        item.rollout_path.as_path(),
                        default_provider,
                        /*builder*/ None,
                        &[],
                        Some(archived),
                        /*new_thread_memory_mode*/ None,
                    )
                    .await;
                }
                if sort_key == ThreadSortKey::RecencyAt {
                    if let Some(repaired_db_page) = state_db::list_threads_db(
                        state_db_ctx.as_deref(),
                        sqlite,
                        page_size,
                        cursor,
                        sort_key,
                        sort_direction,
                        allowed_sources,
                        model_providers,
                        cwd_filters,
                        /*included_thread_ids*/ None,
                        relation_filter,
                        archived,
                        /*section*/ None,
                        /*project_id*/ None,
                        search_term,
                    )
                    .await
                    {
                        return Ok(repaired_db_page.into());
                    }
                    return Ok(db_page.into());
                }
                codex_state::record_fallback(
                    "list_threads",
                    "metadata_filter",
                    /*telemetry_override*/ None,
                );
                let page = page_from_filesystem_scan(fs_page, sort_direction, page_size, sort_key);
                return Ok(fill_missing_thread_item_metadata_from_state_db(
                    state_db_ctx.as_deref(),
                    page,
                )
                .await);
            }
            return Ok(db_page.into());
        }
        if listing_has_metadata_filters {
            let page = page_from_filesystem_scan(fs_page, sort_direction, page_size, sort_key);
            codex_state::record_fallback(
                "list_threads",
                "db_error",
                /*telemetry_override*/ None,
            );
            return Ok(fill_missing_thread_item_metadata_from_state_db(
                state_db_ctx.as_deref(),
                page,
            )
            .await);
        }
        // If SQLite listing still fails, return the filesystem page rather than failing the list.
        tracing::error!("Falling back on rollout system");
        tracing::warn!("state db discrepancy during list_threads_with_db_fallback: falling_back");
        codex_state::record_fallback("list_threads", "db_error", /*telemetry_override*/ None);
        Ok(page_from_filesystem_scan(
            fs_page,
            sort_direction,
            page_size,
            sort_key,
        ))
    }

    /// Find the newest recorded thread path, optionally filtering to a matching cwd.
    #[allow(clippy::too_many_arguments)]
    pub async fn find_latest_thread_path(
        state_db_ctx: Option<StateDbHandle>,
        config: &impl RolloutConfigView,
        page_size: usize,
        cursor: Option<&Cursor>,
        sort_key: ThreadSortKey,
        allowed_sources: &[SessionSource],
        model_providers: Option<&[String]>,
        default_provider: &str,
        filter_cwd: Option<&Path>,
    ) -> std::io::Result<Option<PathBuf>> {
        let codex_home = config.codex_home();
        let sqlite = config.sqlite_config();
        let cwd_filter = filter_cwd.map(Path::to_path_buf);
        let mut fallback_reason = state_db_ctx.is_none().then_some("db_unavailable");
        if state_db_ctx.is_some() {
            let mut db_cursor = cursor.cloned();
            loop {
                let Some(db_page) = state_db::list_threads_db(
                    state_db_ctx.as_deref(),
                    sqlite,
                    page_size,
                    db_cursor.as_ref(),
                    sort_key,
                    SortDirection::Desc,
                    allowed_sources,
                    model_providers,
                    cwd_filter.as_ref().map(std::slice::from_ref),
                    /*included_thread_ids*/ None,
                    /*relation_filter*/ None,
                    /*archived*/ false,
                    /*section*/ None,
                    /*project_id*/ None,
                    /*search_term*/ None,
                )
                .await
                else {
                    fallback_reason = Some("db_error");
                    break;
                };
                if let Some(path) =
                    select_resume_path_from_db_page(&db_page, filter_cwd, default_provider).await
                {
                    return Ok(Some(path));
                }
                db_cursor = db_page.next_anchor.map(Into::into);
                if db_cursor.is_none() {
                    fallback_reason = Some("missing_row");
                    break;
                }
            }
        }
        if let Some(reason) = fallback_reason {
            codex_state::record_fallback(
                "find_latest_thread_path",
                reason,
                /*telemetry_override*/ None,
            );
        }

        let mut cursor = cursor.cloned();
        loop {
            let page = get_threads_with_state_db(
                codex_home,
                page_size,
                cursor.as_ref(),
                sort_key,
                allowed_sources,
                model_providers,
                cwd_filter.as_ref().map(std::slice::from_ref),
                default_provider,
                state_db_ctx.as_deref(),
            )
            .await?;
            if let Some(path) = select_resume_path(&page, filter_cwd, default_provider).await {
                return Ok(Some(path));
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                return Ok(None);
            }
        }
    }

    /// Attempt to create a new [`RolloutRecorder`].
    ///
    /// For newly created sessions, this precomputes path/metadata and defers
    /// file creation/open until an explicit `persist()` call.
    ///
    /// For resumed sessions, this immediately opens the existing rollout file.
    pub async fn new(
        config: &impl RolloutConfigView,
        params: RolloutRecorderParams,
    ) -> std::io::Result<Self> {
        Self::new_inner(config, params, /*writer_lock*/ None).await
    }

    /// Opens a recorder under existing thread-store ownership, retaining it through background IO.
    /// The caller must supply the guard for this rollout's stable thread ID and Codex home.
    pub async fn new_with_writer_lock(
        config: &impl RolloutConfigView,
        params: RolloutRecorderParams,
        writer_lock: Arc<crate::WriterLockGuard>,
    ) -> std::io::Result<Self> {
        Self::new_inner(config, params, Some(writer_lock)).await
    }

    async fn new_inner(
        config: &impl RolloutConfigView,
        params: RolloutRecorderParams,
        writer_lock: Option<Arc<crate::WriterLockGuard>>,
    ) -> std::io::Result<Self> {
        let mut state = match params {
            RolloutRecorderParams::Create {
                session_id,
                conversation_id,
                rollout_id_override,
                forked_from_id,
                attached_thread,
                forked_from_ordinal_exclusive,
                parent_thread_id,
                source,
                thread_source,
                originator,
                account_scoped,
                creator_user_id,
                creator_account_id,
                base_instructions,
                dynamic_tools,
                selected_capability_roots,
                runtime_workspace_roots,
                multi_agent_version,
                history_mode,
                history_base,
                subagent_history_start_ordinal,
                initial_rollout_ordinal,
                initial_window_id,
                image_mode,
                git_info,
            } => {
                let initial_rollout_ordinal =
                    history_base.map_or(initial_rollout_ordinal, |base| base.end_ordinal_exclusive);
                let ordinal_state =
                    RolloutOrdinalState::for_new_rollout_at(history_mode, initial_rollout_ordinal);
                let (path, started_at) =
                    precompute_new_rollout_path(config, conversation_id, rollout_id_override)?;

                let timestamp_format: &[FormatItem] = format_description!(
                    "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
                );
                let timestamp = started_at
                    .to_offset(time::UtcOffset::UTC)
                    .format(timestamp_format)
                    .map_err(|e| IoError::other(format!("failed to format timestamp: {e}")))?;

                let session_meta = SessionMeta {
                    session_id,
                    id: conversation_id,
                    segment_id: Some(SegmentId::new()),
                    forked_from_id,
                    attached_thread,
                    forked_from_ordinal_exclusive: forked_from_ordinal_exclusive
                        .filter(|_| forked_from_id.is_some()),
                    parent_thread_id,
                    timestamp,
                    cwd: config.cwd().to_path_buf(),
                    runtime_workspace_roots,
                    originator,
                    account_scoped,
                    creator_user_id,
                    creator_account_id,
                    cli_version: env!("CARGO_PKG_VERSION").to_string(),
                    agent_nickname: source.get_nickname(),
                    agent_role: source.get_agent_role(),
                    agent_path: source.get_agent_path().map(Into::into),
                    source: *source,
                    thread_source,
                    model_provider: Some(config.model_provider_id().to_string()),
                    base_instructions: Some(base_instructions),
                    dynamic_tools: if dynamic_tools.is_empty() {
                        None
                    } else {
                        Some(dynamic_tools)
                    },
                    selected_capability_roots,
                    memory_mode: (!config.generate_memories()).then_some("disabled".to_string()),
                    history_mode,
                    history_base,
                    subagent_history_start_ordinal,
                    multi_agent_version,
                    context_window: initial_window_id.map(SessionContextWindow::new),
                };

                let image_owner = image_mode.image_owner(&session_meta);
                RolloutWriterState::deferred(
                    path,
                    session_meta,
                    git_info,
                    writer_lock,
                    config,
                    image_owner,
                    ordinal_state,
                )
            }
            RolloutRecorderParams::CreateAtPath {
                path,
                session_meta,
                base_instructions,
                dynamic_tools,
                initial_rollout_ordinal,
                image_mode,
            } => {
                let mut session_meta = *session_meta;
                let ordinal_state = RolloutOrdinalState::for_new_rollout_at(
                    session_meta.history_mode,
                    initial_rollout_ordinal,
                );
                session_meta.segment_id = Some(SegmentId::new());
                session_meta.cwd = config.cwd().to_path_buf();
                session_meta.cli_version = env!("CARGO_PKG_VERSION").to_string();
                session_meta.model_provider = Some(config.model_provider_id().to_string());
                session_meta.base_instructions = Some(base_instructions);
                session_meta.dynamic_tools = (!dynamic_tools.is_empty()).then_some(dynamic_tools);
                session_meta.memory_mode =
                    (!config.generate_memories()).then_some("disabled".to_string());

                let image_owner = image_mode.image_owner(&session_meta);
                RolloutWriterState::deferred(
                    path,
                    session_meta,
                    RolloutGitInfo::CollectOnWrite,
                    writer_lock,
                    config,
                    image_owner,
                    ordinal_state,
                )
            }
            RolloutRecorderParams::Resume { path, image_mode, checkpoint } => {
                let (path, file, ordinal_state) =
                    open_rollout_for_append(path.as_path(), writer_lock.clone(), checkpoint).await?;
                let image_owner = if image_mode == RolloutImageMode::BlobReferences
                    && matches!(ordinal_state, RolloutOrdinalState::Paginated { .. })
                {
                    Some(rollout_image_owner(path.as_path()).await?)
                } else {
                    None
                };
                RolloutWriterState {
                    writer_task: Arc::new(RolloutWriterTask {
                        _writer_lock: writer_lock,
                        ..Default::default()
                    }),
                    writer: Some(JsonlWriter { file }),
                    deferred_creation: false,
                    pending_items: VecDeque::new(),
                    sync_pending: ordinal_state != RolloutOrdinalState::Legacy,
                    #[cfg(unix)]
                    directories_to_sync: rollout_directories_to_sync(&path)?,
                    meta: None,
                    codex_home: config.codex_home().to_path_buf(),
                    rollout_path: path,
                    ordinal_state,
                    image_owner,
                    sqlite: config.sqlite_config().clone(),
                    image_db: tokio::sync::OnceCell::new(),
                    last_logged_error: None,
                    terminal_failure: None,
                }
            }
        };
        let rollout_path = state.rollout_path.clone();
        let image_mode = if state.image_owner.is_some() {
            RolloutImageMode::BlobReferences
        } else {
            RolloutImageMode::Inline
        };
        let creation_timestamp = state.meta.as_ref().map(|(meta, _)| meta.timestamp.clone());

        // A reasonably-sized bounded channel. If the buffer fills up the send
        // future will yield, which is fine – we only need to ensure we do not
        // perform *blocking* I/O on the caller's thread.
        let (tx, rx) = mpsc::channel::<RolloutCmd>(256);
        // Spawn a Tokio task that owns the file handle and performs async
        // writes. Using `tokio::fs::File` keeps everything on the async I/O
        // driver instead of blocking the runtime.
        let writer_task = Arc::clone(&state.writer_task);
        let handle = tokio::task::spawn(async move {
            rollout_writer(&mut state, rx).await;
        });
        writer_task.set_handle(handle);

        Ok(Self {
            tx,
            writer_task,
            rollout_path,
            image_mode,
            creation_timestamp,
        })
    }

    /// Reject catch-up projection after a writer reported ambiguous disk I/O.
    pub fn check_writer_failure(&self) -> std::io::Result<()> {
        self.writer_task.terminal_failure().map_or(Ok(()), Err)
    }

    pub fn rollout_path(&self) -> &Path {
        self.rollout_path.as_path()
    }

    /// Returns the effective image mode for a continuation of this writer.
    pub fn image_mode(&self) -> RolloutImageMode {
        self.image_mode
    }

    /// Whether this recorder created the rollout and flushed its first metadata line.
    pub fn has_flushed_creation_meta(&self) -> bool {
        self.writer_task
            .creation_meta_flushed
            .as_ref()
            .is_some_and(|flushed| flushed.load(Ordering::Acquire))
    }

    /// Returns the timestamp captured for a newly created rollout without reading its file.
    pub fn creation_timestamp(&self) -> Option<&str> {
        self.creation_timestamp.as_deref()
    }

    /// Reads the creation metadata while this writer still defers its rollout file.
    ///
    /// The writer orders this read with persistence. Resumed or already materialized rollouts
    /// return `None`, so callers must keep using their durable metadata.
    pub async fn unpersisted_session_meta(&self) -> std::io::Result<Option<SessionMeta>> {
        // File creation precedes the first flushed line. Only bypass the writer once
        // readers can access that line without queuing behind later transcript writes.
        if self.writer_task.creation_meta_flushed.is_none() || self.has_flushed_creation_meta() {
            return Ok(None);
        }
        let (ack, result) = oneshot::channel();
        self.tx
            .send(RolloutCmd::ReadUnpersistedSessionMeta { ack })
            .await
            .map_err(IoError::other)?;
        result.await.map_err(IoError::other)
    }

    /// Queue records. Call `flush` or `persist` before projecting or acknowledging a batch.
    pub async fn record_canonical_items(&self, items: &[RolloutItem]) -> std::io::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        self.tx
            .send(RolloutCmd::AddItems(items.to_vec()))
            .await
            .map_err(|e| {
                self.writer_task.terminal_failure().unwrap_or_else(|| {
                    IoError::other(format!("failed to queue rollout items: {e}"))
                })
            })
    }

    /// Returns canonical items that have not been written successfully yet.
    ///
    /// The response is ordered after every earlier recorder command, so callers can combine it
    /// with the rollout file while they hold the surrounding thread-writer reservation.
    pub async fn buffered_canonical_items(&self) -> std::io::Result<Vec<RolloutItem>> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(RolloutCmd::BufferedItems { ack: tx })
            .await
            .map_err(|error| {
                self.writer_task.terminal_failure().unwrap_or_else(|| {
                    IoError::other(format!("failed to inspect buffered rollout items: {error}"))
                })
            })?;
        rx.await.map_err(|error| {
            self.writer_task.terminal_failure().unwrap_or_else(|| {
                IoError::other(format!(
                    "failed waiting to inspect buffered rollout items: {error}"
                ))
            })
        })
    }

    /// Materialize the rollout file and persist all buffered items.
    ///
    /// May be retried if opening a deferred file failed before any write.
    pub async fn persist(&self) -> std::io::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(RolloutCmd::Persist { ack: tx })
            .await
            .map_err(|e| {
                self.writer_task.terminal_failure().unwrap_or_else(|| {
                    IoError::other(format!("failed to queue rollout persist: {e}"))
                })
            })?;
        rx.await.map_err(|e| {
            self.writer_task.terminal_failure().unwrap_or_else(|| {
                IoError::other(format!("failed waiting for rollout persist: {e}"))
            })
        })?
    }

    /// Sync the entire queued paginated prefix before the history database advances.
    /// Legacy rollouts sync on terminal turns, realtime seals and shutdown.
    pub async fn flush(&self) -> std::io::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(RolloutCmd::Flush { ack: tx })
            .await
            .map_err(|e| {
                self.writer_task.terminal_failure().unwrap_or_else(|| {
                    IoError::other(format!("failed to queue rollout flush: {e}"))
                })
            })?;
        rx.await.map_err(|e| {
            self.writer_task
                .terminal_failure()
                .unwrap_or_else(|| IoError::other(format!("failed waiting for rollout flush: {e}")))
        })?
    }

    /// Read all caller-visible items, restoring images after the blocking scan ends.
    pub async fn load_rollout_items(
        path: &Path,
    ) -> std::io::Result<(Vec<RolloutItem>, Option<ThreadId>, usize)> {
        let (mut items, thread_id, errors) = Self::load_stored_items(path).await?;
        Self::hydrate_recorded_images(path, &mut items).await?;
        Ok((items, thread_id, errors))
    }

    /// Restore selected records after their byte ranges have been read from this rollout.
    pub async fn hydrate_recorded_images(
        path: &Path,
        items: &mut [RolloutItem],
    ) -> std::io::Result<()> {
        let images = crate::rollout_image_references(items);
        if images.is_empty() {
            return Ok(());
        }
        let path = path.to_path_buf();
        let canonical = tokio::task::spawn_blocking(move || canonical_rollout_path(&path))
            .await
            .map_err(IoError::other)??;
        let owner = rollout_image_owner(&canonical).await?;
        let unavailable =
            crate::images::restore_fields(source_home_for_path(&canonical), owner, images).await?;
        unavailable.replace_in_rollout(items);
        Ok(())
    }

    pub(crate) async fn load_stored_items(
        path: &Path,
    ) -> std::io::Result<(Vec<RolloutItem>, Option<ThreadId>, usize)> {
        let (lines, thread_id, parse_errors) = Self::load_rollout_lines(path).await?;
        Ok((
            lines.into_iter().map(|line| line.item).collect(),
            thread_id,
            parse_errors,
        ))
    }

    /// Parses one persisted rollout value with the compatibility transforms used by full loads.
    pub fn parse_rollout_line_value(
        mut value: Value,
    ) -> Result<Option<RolloutLine>, serde_json::Error> {
        if strip_legacy_ghost_snapshot_rollout_line(&mut value) {
            return Ok(None);
        }
        normalize_legacy_sleep_item_completed_rollout_line(&mut value);
        crate::decode_rollout_line(value).map(Some)
    }

    /// Parses one physical JSONL record through the canonical compatibility decoder.
    pub fn parse_rollout_line_bytes(
        bytes: &[u8],
    ) -> Result<Option<RolloutLine>, serde_json::Error> {
        let value = serde_json::from_slice(bytes)?;
        Self::parse_rollout_line_value(value)
    }

    /// Loads physical rollout records without discarding their lineage ordinals.
    pub async fn load_rollout_lines(
        path: &Path,
    ) -> std::io::Result<(Vec<RolloutLine>, Option<ThreadId>, usize)> {
        Self::load_rollout_lines_with_path_policy(path, false, None).await
    }

    /// Loads records from exactly the selected physical rollout representation.
    pub async fn load_rollout_lines_exact(
        path: &Path,
    ) -> std::io::Result<(Vec<RolloutLine>, Option<ThreadId>, usize)> {
        Self::load_rollout_lines_with_path_policy(path, true, None).await
    }

    /// Loads an exact physical rollout up to a previously validated decoded byte boundary.
    pub async fn load_rollout_lines_exact_bounded(
        path: &Path,
        byte_limit: u64,
    ) -> std::io::Result<(Vec<RolloutLine>, Option<ThreadId>, usize)> {
        Self::load_rollout_lines_with_path_policy(path, true, Some(byte_limit)).await
    }

    async fn load_rollout_lines_with_path_policy(
        path: &Path,
        exact: bool,
        byte_limit: Option<u64>,
    ) -> std::io::Result<(Vec<RolloutLine>, Option<ThreadId>, usize)> {
        trace!("Resuming rollout from {path:?}");
        let diagnostic_path = path.to_path_buf();
        compression::read_rollout_lines(path, exact, byte_limit, move |reader| {
            let mut lines: Vec<RolloutLine> = Vec::new();
            let mut loader = RolloutLineLoader::new(&diagnostic_path);
            for line in reader {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                loader.push(line.as_bytes(), |line| lines.push(line))?;
            }
            let (thread_id, parse_errors) = loader.finish()?;

            tracing::debug!(
                "Resumed rollout with {} items, thread ID: {:?}, parse errors: {}",
                lines.len(),
                thread_id,
                parse_errors,
            );
            Ok((lines, thread_id, parse_errors))
        })
        .await
    }

    /// Loads a decoded JSONL snapshot with the same damaged-record policy as file loading.
    ///
    /// Each returned offset is the original physical line's start. Skipping a damaged native
    /// record does not rewrite the source, move byte boundaries, or assign replacement ordinals.
    pub fn load_rollout_lines_from_bytes(
        path: &Path,
        bytes: &[u8],
    ) -> std::io::Result<(Vec<(u64, RolloutLine)>, Option<ThreadId>, usize)> {
        let mut loader = RolloutLineLoader::new(path);
        let mut lines = Vec::new();
        let mut offset = 0_u64;
        for physical_line in bytes.split_inclusive(|byte| *byte == b'\n') {
            let start = offset;
            offset = offset
                .checked_add(u64::try_from(physical_line.len()).map_err(IoError::other)?)
                .ok_or_else(|| IoError::other("rollout byte offset overflow"))?;
            loader.push(physical_line, |line| lines.push((start, line)))?;
        }
        let (thread_id, parse_errors) = loader.finish()?;
        Ok((lines, thread_id, parse_errors))
    }

    pub async fn get_rollout_history(path: &Path) -> std::io::Result<InitialHistory> {
        let (items, thread_id, _parse_errors) = Self::load_rollout_items(path).await?;
        let conversation_id = thread_id
            .ok_or_else(|| IoError::other("failed to parse thread ID from rollout file"))?;

        if items.is_empty() {
            return Ok(InitialHistory::New);
        }

        info!("Resumed rollout successfully from {path:?}");
        Ok(InitialHistory::Resumed(ResumedHistory {
            history_revision: None,
            conversation_id,
            history: Arc::new(items),
            rollout_path: Some(compression::plain_rollout_path(path)),
        }))
    }

    /// Drain pending items and sync the materialized rollout before stopping the writer task.
    ///
    /// A paginated write or file sync error terminates the writer.
    pub async fn shutdown(&self) -> std::io::Result<()> {
        let (tx_done, rx_done) = oneshot::channel();
        match self.tx.send(RolloutCmd::Shutdown { ack: tx_done }).await {
            Ok(_) => rx_done.await.map_err(|e| {
                self.writer_task.terminal_failure().unwrap_or_else(|| {
                    IoError::other(format!("failed waiting for rollout shutdown: {e}"))
                })
            })??,
            Err(e) => {
                if let Some(err) = self.writer_task.terminal_failure() {
                    warn!(
                        "failed to send rollout shutdown command because writer task failed: {err}"
                    );
                    return Err(err);
                }
                warn!("failed to send rollout shutdown command: {e}");
                return Err(IoError::other(format!(
                    "failed to send rollout shutdown command: {e}"
                )));
            }
        };
        self.wait_for_exit().await
    }

    /// Stops the writer without materializing deferred items, after already-running IO completes.
    pub async fn discard(&self) -> std::io::Result<()> {
        let (ack, done) = oneshot::channel();
        if self.tx.send(RolloutCmd::Discard { ack }).await.is_ok() {
            let _ = done.await;
        }
        self.wait_for_exit().await
    }

    async fn wait_for_exit(&self) -> std::io::Result<()> {
        let handle = self
            .writer_task
            .handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            handle.await.map_err(IoError::other)?;
        }
        Ok(())
    }
}

/// Returns the image owner recorded in a rollout's canonical session header.
///
/// Copied fork history can contain additional session metadata, so the first physical session
/// header identifies the session and thread that own the rollout's images.
pub async fn rollout_image_owner(path: &Path) -> std::io::Result<crate::RolloutImageOwner> {
    let session_meta = crate::read_session_meta_line(path).await?.meta;
    Ok(crate::RolloutImageOwner::new(
        session_meta.session_id,
        session_meta.id,
    ))
}

/// Resolves a rollout path and the Codex home that holds its image database.
///
/// Rollouts must live under the configured home's session roots or under another home's canonical
/// dated session/archive roots. Arbitrary local and external paths cannot establish image ownership.
pub async fn rollout_image_home(
    codex_home: &Path,
    rollout_path: &Path,
) -> std::io::Result<(PathBuf, PathBuf)> {
    let home = codex_home.to_path_buf();
    let path = rollout_path.to_path_buf();
    tokio::task::spawn_blocking(move || rollout_image_home_blocking(&home, &path))
        .await
        .map_err(IoError::other)?
}

fn source_home_for_path(canonical_path: &Path) -> Option<&Path> {
    let mut directory = canonical_path.parent()?;
    if directory.ends_with(ARCHIVED_SESSIONS_SUBDIR) {
        return directory.parent();
    }
    // Only sessions/YYYY/MM/DD identifies a home outside the configured roots.
    for width in [2, 2, 4] {
        let name = directory.file_name()?.as_encoded_bytes();
        if name.len() != width || !name.iter().all(u8::is_ascii_digit) {
            return None;
        }
        directory = directory.parent()?;
    }
    if !directory.ends_with(SESSIONS_SUBDIR) {
        return None;
    }
    directory.parent()
}

fn canonical_rollout_path(path: &Path) -> std::io::Result<PathBuf> {
    // Only canonical rollout names identify interchangeable plain and compressed files.
    if crate::rollout_id_from_path(path).is_none() {
        if !fs::metadata(path)?.is_file() {
            return Err(IoError::from(std::io::ErrorKind::NotFound));
        }
        return fs::canonicalize(path);
    }
    let resolve = || {
        let (physical, _) = compression::existing_rollout_with_metadata_sync(path)
            .ok_or_else(|| IoError::from(std::io::ErrorKind::NotFound))?;
        fs::canonicalize(physical)
    };
    // Compression can replace the selected sibling between metadata and canonicalization.
    match resolve() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => resolve(),
        result => result,
    }
}

fn rollout_image_home_blocking(
    codex_home: &Path,
    rollout_path: &Path,
) -> std::io::Result<(PathBuf, PathBuf)> {
    let canonical_path = canonical_rollout_path(rollout_path)?;
    let canonical_home = std::fs::canonicalize(codex_home)?;
    let source_home = source_home_for_path(&canonical_path).map(Path::to_path_buf);
    for root in [SESSIONS_SUBDIR, ARCHIVED_SESSIONS_SUBDIR] {
        match std::fs::canonicalize(canonical_home.join(root)) {
            Ok(root) if canonical_path.starts_with(&root) => {
                // A configured root may link to another home's sessions. Both homes must
                // resolve that rollout to the same database. Other symlink targets still
                // use the configured home because they have no physical session layout.
                let home = source_home
                    .filter(|home| root.parent() == Some(home.as_path()))
                    .unwrap_or(canonical_home);
                return Ok((canonical_path, home));
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
    }

    let source_home = source_home
        .filter(|_| !canonical_path.starts_with(&canonical_home))
        .ok_or_else(|| {
            IoError::new(
                std::io::ErrorKind::InvalidData,
                "rollout is outside a recognized session directory",
            )
        })?;
    Ok((canonical_path, source_home))
}

pub(crate) fn reject_unknown_thread_history_mode(value: &Value) -> std::io::Result<()> {
    if value.get("type").and_then(Value::as_str) != Some("session_meta") {
        return Ok(());
    }
    let Some(history_mode) = value
        .get("payload")
        .and_then(|payload| payload.get("history_mode"))
    else {
        return Ok(());
    };
    serde_json::from_value::<ThreadHistoryMode>(history_mode.clone())
        .map(|_| ())
        .map_err(|err| IoError::other(format!("invalid session metadata history_mode: {err}")))
}

fn strip_legacy_ghost_snapshot_rollout_line(value: &mut Value) -> bool {
    match value.get("type").and_then(Value::as_str) {
        Some("response_item") => value
            .get("payload")
            .is_some_and(is_legacy_ghost_snapshot_response_item),
        Some("compacted") => {
            let Some(payload) = value.get_mut("payload").and_then(Value::as_object_mut) else {
                return false;
            };
            let Some(replacement_history) =
                payload.get("replacement_history").and_then(Value::as_array)
            else {
                return false;
            };
            let remove = replacement_history
                .iter()
                .map(is_legacy_ghost_snapshot_response_item)
                .collect::<Vec<_>>();
            if !remove.contains(&true) {
                return false;
            }

            // Legacy checkpoints have no sidecar. If a sidecar is present, only filter a
            // full-length array; malformed shapes should remain intact for typed deserialization
            // to reject instead of silently shifting metadata onto a different history item.
            match payload.get("replacement_history_metadata") {
                None => {}
                Some(Value::Array(metadata)) if metadata.len() == remove.len() => {}
                Some(_) => return false,
            }

            let Some(replacement_history) = payload
                .get_mut("replacement_history")
                .and_then(Value::as_array_mut)
            else {
                return false;
            };
            retain_entries_not_marked(replacement_history, &remove);
            if let Some(metadata) = payload
                .get_mut("replacement_history_metadata")
                .and_then(Value::as_array_mut)
            {
                retain_entries_not_marked(metadata, &remove);
            }
            false
        }
        _ => false,
    }
}

fn retain_entries_not_marked(entries: &mut Vec<Value>, remove: &[bool]) {
    let mut index = 0;
    entries.retain(|_| {
        let retain = !remove[index];
        index += 1;
        retain
    });
}

fn is_legacy_ghost_snapshot_response_item(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("ghost_snapshot")
}

fn normalize_legacy_sleep_item_completed_rollout_line(value: &mut Value) -> bool {
    if value.get("type").and_then(Value::as_str) != Some("event_msg") {
        return false;
    }
    let Some(payload) = value.get_mut("payload").and_then(Value::as_object_mut) else {
        return false;
    };
    if payload.get("type").and_then(Value::as_str) != Some("item_completed") {
        return false;
    }
    let Some(item) = payload.get_mut("item").and_then(Value::as_object_mut) else {
        return false;
    };
    if item.get("type").and_then(Value::as_str) != Some("Sleep")
        || !item.contains_key("duration_ms")
    {
        return false;
    }

    item.insert("type".to_string(), Value::String("Extension".to_string()));
    item.insert("kind".to_string(), Value::String("clock.sleep".to_string()));
    if let Some(duration_ms) = item.remove("duration_ms") {
        item.insert("durationMs".to_string(), duration_ms);
    }
    true
}

fn truncate_fs_page(mut positioned: PositionedThreadsPage, page_size: usize) -> ThreadsPage {
    let page = &mut positioned.page;
    if page.items.len() <= page_size {
        return positioned.page;
    }
    page.items.truncate(page_size);
    page.next_cursor = page_size
        .checked_sub(1)
        .and_then(|index| positioned.positions.get(index))
        .cloned();
    positioned.page
}

fn page_from_filesystem_scan(
    page: PositionedThreadsPage,
    sort_direction: SortDirection,
    page_size: usize,
    sort_key: ThreadSortKey,
) -> ThreadsPage {
    match sort_direction {
        SortDirection::Asc if sort_key != ThreadSortKey::RecencyAt => page.page,
        SortDirection::Asc | SortDirection::Desc => truncate_fs_page(page, page_size),
    }
}

async fn fill_missing_thread_item_metadata_from_state_db(
    state_db_ctx: Option<&StateRuntime>,
    mut page: ThreadsPage,
) -> ThreadsPage {
    let Some(state_db_ctx) = state_db_ctx else {
        return page;
    };

    for item in &mut page.items {
        let Some(thread_id) = item.thread_id else {
            continue;
        };
        let metadata = match state_db_ctx.get_thread(thread_id).await {
            Ok(Some(metadata)) => metadata,
            Ok(None) => continue,
            Err(err) => {
                warn!(
                    "state db get_thread failed while overlaying filesystem scan thread metadata: {err}"
                );
                continue;
            }
        };
        fill_missing_thread_item_metadata(
            item,
            thread_item_from_state_metadata(metadata, /*parent_thread_id*/ None),
        );
    }

    page
}

fn fill_missing_thread_item_metadata(item: &mut ThreadItem, state_item: ThreadItem) {
    let ThreadItem {
        originator,
        path: _state_path,
        thread_id: _state_thread_id,
        first_user_message,
        preview,
        section,
        project_id,
        daybreak_enabled,
        cwd,
        git_branch,
        git_sha,
        git_origin_url,
        source,
        history_mode: _,
        attached_to_thread_id,
        parent_thread_id,
        agent_nickname,
        agent_role,
        model_provider,
        model,
        reasoning_effort,
        cli_version,
        created_at,
        updated_at,
        recency_at,
    } = state_item;

    if item.originator.is_none() {
        item.originator = originator;
    }

    // A paginated fork's rollout starts with its own first turn. SQLite can hold a
    // distinct preview inherited from the parent before that turn was written.
    if item.preview.is_none()
        || (item.history_mode == ThreadHistoryMode::Paginated
            && preview
                .as_deref()
                .is_some_and(|preview| !preview.is_empty())
            && preview != first_user_message)
    {
        item.preview = preview;
    }
    if item.first_user_message.is_none() {
        item.first_user_message = first_user_message;
    }
    item.section = section;
    item.project_id = project_id;
    item.daybreak_enabled = daybreak_enabled;
    item.model = model;
    item.reasoning_effort = reasoning_effort;
    if item.cwd.is_none() {
        item.cwd = cwd;
    }
    if git_branch.is_some() {
        item.git_branch = git_branch;
    }
    if git_sha.is_some() {
        item.git_sha = git_sha;
    }
    if git_origin_url.is_some() {
        item.git_origin_url = git_origin_url;
    }
    if item.source.is_none() {
        item.source = source;
    }
    item.attached_to_thread_id = item.attached_to_thread_id.or(attached_to_thread_id);
    if item.parent_thread_id.is_none() {
        item.parent_thread_id = parent_thread_id;
    }
    if item.agent_nickname.is_none() {
        item.agent_nickname = agent_nickname;
    }
    if item.agent_role.is_none() {
        item.agent_role = agent_role;
    }
    if item.model_provider.is_none() {
        item.model_provider = model_provider;
    }
    if item.cli_version.is_none() {
        item.cli_version = cli_version;
    }
    if item.created_at.is_none() {
        item.created_at = created_at;
    }
    if item.updated_at.is_none() {
        item.updated_at = updated_at;
    }
    if recency_at.is_some() {
        item.recency_at = recency_at;
    }
}

async fn list_threads_from_files_desc(
    codex_home: &Path,
    page_size: usize,
    cursor: Option<&Cursor>,
    sort_key: ThreadSortKey,
    config: ThreadListConfig<'_>,
    search_term: Option<&str>,
    state_db: Option<&StateRuntime>,
) -> std::io::Result<PositionedThreadsPage> {
    if let Some(search_term) = search_term {
        let mut matching_items = Vec::new();
        let mut scanned_files = 0usize;
        let mut reached_scan_cap = false;
        let mut page_cursor = cursor.cloned();
        let scan_page_size = page_size.saturating_mul(8).clamp(256, 2048);

        loop {
            let positioned = list_threads_from_files_desc_positioned(
                codex_home,
                scan_page_size,
                page_cursor.as_ref(),
                sort_key,
                config,
                state_db,
            )
            .await?;
            let mut page = positioned.page;
            scanned_files = scanned_files.saturating_add(page.num_scanned_files);
            reached_scan_cap |= page.reached_scan_cap;
            filter_thread_items_by_search_term(codex_home, &mut page.items, Some(search_term))
                .await?;
            let matched_ids = page
                .items
                .iter()
                .filter_map(|item| item.thread_id)
                .collect::<HashSet<_>>();
            matching_items.extend(
                positioned
                    .positions
                    .into_iter()
                    .filter(|position| {
                        position
                            .thread_id()
                            .is_some_and(|id| matched_ids.contains(&id))
                    })
                    .zip(page.items),
            );
            page_cursor = page.next_cursor;
            if matching_items.len() > page_size || page_cursor.is_none() {
                break;
            }
        }

        let more_matches_available =
            matching_items.len() > page_size || page_cursor.is_some() || reached_scan_cap;
        matching_items.truncate(page_size);
        let next_cursor = if more_matches_available {
            matching_items.last().map(|(position, _)| position.clone())
        } else {
            None
        };

        let (positions, items) = matching_items.into_iter().unzip();
        return Ok(PositionedThreadsPage {
            page: ThreadsPage {
                items,
                next_cursor,
                num_scanned_files: scanned_files,
                reached_scan_cap,
            },
            positions,
        });
    }

    list_threads_from_files_desc_positioned(
        codex_home, page_size, cursor, sort_key, config, state_db,
    )
    .await
}

async fn list_threads_from_files_desc_positioned(
    codex_home: &Path,
    page_size: usize,
    cursor: Option<&Cursor>,
    sort_key: ThreadSortKey,
    config: ThreadListConfig<'_>,
    state_db: Option<&StateRuntime>,
) -> std::io::Result<PositionedThreadsPage> {
    let root = codex_home.join(match config.layout {
        ThreadListLayout::Flat => ARCHIVED_SESSIONS_SUBDIR,
        ThreadListLayout::NestedByDate => SESSIONS_SUBDIR,
    });
    let archived = matches!(config.layout, ThreadListLayout::Flat);
    get_positioned_threads_in_root_with_state_db(
        root,
        page_size,
        cursor,
        sort_key,
        config,
        state_db,
        Some(archived),
    )
    .await
}

async fn list_threads_from_files_asc(
    codex_home: &Path,
    page_size: usize,
    cursor: Option<&Cursor>,
    sort_key: ThreadSortKey,
    config: ThreadListConfig<'_>,
    search_term: Option<&str>,
    state_db: Option<&StateRuntime>,
) -> std::io::Result<PositionedThreadsPage> {
    let mut all_items = Vec::new();
    let mut scanned_files = 0usize;
    let mut reached_scan_cap = false;
    let mut page_cursor = None;
    let scan_page_size = page_size.saturating_mul(8).clamp(256, 2048);
    loop {
        let positioned = list_threads_from_files_desc_positioned(
            codex_home,
            scan_page_size,
            page_cursor.as_ref(),
            sort_key,
            config,
            state_db,
        )
        .await?;
        let page = positioned.page;
        scanned_files = scanned_files.saturating_add(page.num_scanned_files);
        reached_scan_cap |= page.reached_scan_cap;
        all_items.extend(positioned.positions.into_iter().zip(page.items));
        page_cursor = page.next_cursor;
        if page_cursor.is_none() {
            break;
        }
    }

    if let Some(search_term) = search_term {
        let ids = all_items
            .iter()
            .filter_map(|(_, item)| item.thread_id)
            .collect::<HashSet<_>>();
        let names = find_thread_names_by_ids(codex_home, &ids).await?;
        all_items.retain(|(_, item)| {
            item.thread_id
                .and_then(|id| names.get(&id))
                .is_some_and(|name| name.contains(search_term))
        });
    }
    all_items.sort_by_key(|(position, _)| {
        (
            position.timestamp(),
            position.thread_id().map(|id| id.to_string()),
        )
    });

    if let Some(cursor) = cursor {
        let anchor = (
            cursor.timestamp(),
            cursor
                .thread_id()
                .and_then(|id| uuid::Uuid::parse_str(&id.to_string()).ok()),
        );
        all_items.retain(|(position, _)| {
            let id = position
                .thread_id()
                .and_then(|id| uuid::Uuid::parse_str(&id.to_string()).ok());
            match anchor.1 {
                Some(anchor_id) => {
                    id.is_some_and(|id| (position.timestamp(), id) > (anchor.0, anchor_id))
                }
                _ => position.timestamp() > anchor.0,
            }
        });
    }

    let more_matches_available = all_items.len() > page_size || reached_scan_cap;
    all_items.truncate(page_size);
    let next_cursor = if more_matches_available {
        all_items.last().map(|(position, _)| position.clone())
    } else {
        None
    };

    let (positions, items) = all_items.into_iter().unzip();
    Ok(PositionedThreadsPage {
        page: ThreadsPage {
            items,
            next_cursor,
            num_scanned_files: scanned_files,
            reached_scan_cap,
        },
        positions,
    })
}

async fn filter_thread_items_by_search_term(
    codex_home: &Path,
    items: &mut Vec<ThreadItem>,
    search_term: Option<&str>,
) -> std::io::Result<()> {
    let Some(search_term) = search_term else {
        return Ok(());
    };

    // The file-backed fallback only has the thread title in the sidecar session index.
    // Match the SQLite path's title substring filter so search pagination behaves the same
    // whether the state DB is available or not.
    let thread_ids = items
        .iter()
        .filter_map(|item| item.thread_id)
        .collect::<HashSet<_>>();
    let thread_names = find_thread_names_by_ids(codex_home, &thread_ids).await?;
    items.retain(|item| {
        item.thread_id
            .and_then(|thread_id| thread_names.get(&thread_id))
            .is_some_and(|title| title.contains(search_term))
    });
    Ok(())
}

fn precompute_new_rollout_path(
    config: &impl RolloutConfigView,
    thread_id: ThreadId,
    rollout_id_override: Option<RolloutId>,
) -> std::io::Result<(PathBuf, OffsetDateTime)> {
    // Resolve ~/.codex/sessions/YYYY/MM/DD path.
    let timestamp = OffsetDateTime::now_local()
        .map_err(|e| IoError::other(format!("failed to get local time: {e}")))?;
    let mut dir = config.codex_home().to_path_buf();
    dir.push(SESSIONS_SUBDIR);
    dir.push(timestamp.year().to_string());
    dir.push(format!("{:02}", u8::from(timestamp.month())));
    dir.push(format!("{:02}", timestamp.day()));

    let rollout_id = rollout_id_override.unwrap_or(thread_id);
    let filename = RolloutFileName::new(timestamp, thread_id, rollout_id)
        .render()
        .map_err(|e| IoError::other(format!("failed to format timestamp: {e}")))?;

    let path = dir.join(filename);

    Ok((path, timestamp))
}

#[cfg(unix)]
fn rollout_directories_to_sync(path: &Path) -> std::io::Result<Vec<PathBuf>> {
    // Creating the file changes its parent. Creating a date directory changes its parent too.
    let mut directories = Vec::new();
    if let Some(parent) = path.parent() {
        // Another recorder can create the date hierarchy before syncing it.
        // Include its entries through the storage root even if they already exist.
        let root = parent.ancestors().find_map(|directory| {
            let name = directory.file_name()?.to_str()?;
            matches!(
                name,
                crate::SESSIONS_SUBDIR
                    | crate::ARCHIVED_SESSIONS_SUBDIR
                    | crate::ROTATED_ROLLOUT_SEGMENTS_SUBDIR
            )
            .then(|| directory.parent())
            .flatten()
        });
        for directory in parent.ancestors() {
            directories.push(directory.to_owned());
            if root.is_none_or(|root| root.starts_with(directory)) && directory.try_exists()? {
                break;
            }
        }
    }
    Ok(directories)
}

/// Sync the installed name and the managed date or segment directory entries.
#[cfg(unix)]
pub fn sync_rollout_directories(path: &Path) -> std::io::Result<()> {
    for directory in rollout_directories_to_sync(path)? {
        File::open(directory)?.sync_all()?;
    }
    Ok(())
}

fn open_log_file(path: &Path, create_new: bool) -> std::io::Result<File> {
    if create_new && compression::compressed_rollout_path(path).try_exists()? {
        return Err(IoError::new(
            std::io::ErrorKind::AlreadyExists,
            "refusing to create a paginated rollout over an existing archive",
        ));
    }
    let refresh_modified_time = !compression::plain_rollout_path(path).try_exists()?;
    let path = if create_new {
        path.to_path_buf()
    } else {
        compression::materialize_rollout_for_append_blocking(path)?
    };
    let Some(parent) = path.parent() else {
        return Err(IoError::other(format!(
            "rollout path has no parent: {}",
            path.display()
        )));
    };
    fs::create_dir_all(parent)?;
    let mut options = std::fs::OpenOptions::new();
    options
        .read(true)
        .append(true)
        .create(true)
        .create_new(create_new);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path)?;
    if refresh_modified_time {
        refresh_rollout_modified_time(&file)?;
    }
    ensure_rollout_is_newline_terminated(&mut file)?;
    Ok(file)
}

fn refresh_rollout_modified_time(file: &File) -> std::io::Result<()> {
    match file.set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::now())) {
        Ok(()) => Ok(()),
        // A preserved ACL can permit appending while denying explicit timestamp changes.
        // The append itself will update mtime, so this refresh must not prevent it.
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
        Err(err) => Err(err),
    }
}

/// Mutable state owned by the background rollout writer.
///
/// Items are first appended to `pending_items`; persist/flush/shutdown remove each item from that
/// queue only after it is written successfully. Paginated writes cannot be replayed if a
/// write or sync has an ambiguous outcome.
struct RolloutWriterState {
    writer_task: Arc<RolloutWriterTask>,
    writer: Option<JsonlWriter>,
    /// True until a newly created rollout is first materialized.
    deferred_creation: bool,
    pending_items: VecDeque<RolloutItem>,
    /// Dirty paginated records, including SessionMeta, share one sync per barrier.
    sync_pending: bool,
    /// Directory entries to sync before acknowledging the first disk barrier.
    #[cfg(unix)]
    directories_to_sync: Vec<PathBuf>,
    meta: Option<(SessionMeta, RolloutGitInfo)>,
    codex_home: PathBuf,
    rollout_path: PathBuf,
    ordinal_state: RolloutOrdinalState,
    image_owner: Option<crate::RolloutImageOwner>,
    sqlite: codex_state::SqliteConfig,
    image_db: tokio::sync::OnceCell<crate::RolloutImageDb>,
    last_logged_error: Option<String>,
    /// Writeback failures may be reported only once by the kernel.
    terminal_failure: Option<IoError>,
}

impl RolloutWriterState {
    fn deferred(
        rollout_path: PathBuf,
        meta: SessionMeta,
        git_info: RolloutGitInfo,
        writer_lock: Option<Arc<crate::WriterLockGuard>>,
        config: &impl RolloutConfigView,
        image_owner: Option<crate::RolloutImageOwner>,
        ordinal_state: RolloutOrdinalState,
    ) -> Self {
        Self {
            writer_task: Arc::new(RolloutWriterTask {
                _writer_lock: writer_lock,
                creation_meta_flushed: Some(AtomicBool::new(false)),
                ..Default::default()
            }),
            writer: None,
            deferred_creation: true,
            pending_items: VecDeque::new(),
            sync_pending: ordinal_state != RolloutOrdinalState::Legacy,
            #[cfg(unix)]
            directories_to_sync: Vec::new(),
            ordinal_state,
            meta: Some((meta, git_info)),
            codex_home: config.codex_home().to_path_buf(),
            image_owner,
            sqlite: config.sqlite_config().clone(),
            image_db: tokio::sync::OnceCell::new(),
            rollout_path,
            last_logged_error: None,
            terminal_failure: None,
        }
    }

    fn add_items(&mut self, mut items: Vec<RolloutItem>) {
        // Private projection tokens cannot authorize lookups in caller-supplied history.
        crate::images::envelope::discard_untrusted_references(&mut items);
        self.sync_pending |= self.ordinal_state != RolloutOrdinalState::Legacy
            || items.iter().any(|item| {
                item.realtime_observed_at_ms().is_some()
                    || matches!(
                        item,
                        RolloutItem::EventMsg {
                            event: EventMsg::TurnComplete(_) | EventMsg::TurnAborted(_),
                            ..
                        }
                    )
            });
        self.pending_items.extend(items);
    }

    async fn flush_if_materialized(&mut self) {
        if self.is_deferred() {
            return;
        }
        let _ = self.write_pending_with_recovery("append").await;
    }

    async fn persist(&mut self) -> std::io::Result<()> {
        self.write_barrier("persist").await
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        if self.is_deferred() && self.pending_items.is_empty() {
            return Ok(());
        }
        self.write_barrier("flush").await
    }

    async fn write_barrier(&mut self, operation: &str) -> std::io::Result<()> {
        self.write_pending_with_recovery(operation).await?;
        if self.sync_pending {
            self.sync_rollout().await?;
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        if self.is_deferred() && self.pending_items.is_empty() {
            return Ok(());
        }
        self.write_pending_with_recovery("shutdown").await?;
        if self.sync_pending || self.ordinal_state == RolloutOrdinalState::Legacy {
            self.sync_rollout().await?;
        }
        Ok(())
    }

    async fn sync_rollout(&mut self) -> std::io::Result<()> {
        let writer = self
            .writer
            .as_ref()
            .ok_or_else(|| IoError::other("rollout not open after flush"))?;
        if let Err(error) = writer.file.sync_data().await {
            // A later sync can succeed even if the kernel discarded dirty pages.
            // Never advance a paginated checkpoint by retrying such a barrier.
            if self.ordinal_state != RolloutOrdinalState::Legacy {
                self.terminal_failure = Some(clone_io_error(&error));
            }
            return Err(error);
        }
        #[cfg(unix)]
        {
            for directory in &self.directories_to_sync {
                let directory = tokio::fs::File::open(directory).await?;
                if let Err(error) = directory.sync_all().await {
                    if self.ordinal_state != RolloutOrdinalState::Legacy {
                        self.terminal_failure = Some(clone_io_error(&error));
                    }
                    return Err(error);
                }
            }
            self.directories_to_sync.clear();
        }
        self.sync_pending = false;
        Ok(())
    }

    async fn write_pending_with_recovery(&mut self, operation: &str) -> std::io::Result<()> {
        if let Some(error) = &self.terminal_failure {
            return Err(clone_io_error(error));
        }
        if self.ordinal_state != RolloutOrdinalState::Legacy {
            self.ensure_writer_open().await?;
            // A failed write may leave any portion of the line at EOF. Reopening
            // and inserting a separator would turn it into an interior record.
            return self.write_pending_once().await.inspect_err(|error| {
                self.terminal_failure = Some(clone_io_error(error));
            });
        }
        match self.write_pending_once().await {
            Ok(()) => {
                self.last_logged_error = None;
                Ok(())
            }
            Err(first_err) => {
                self.enter_recovery_mode(&first_err);
                warn!("failed to {operation} rollout writer; reopening and retrying: {first_err}");
                match self.write_pending_once().await {
                    Ok(()) => {
                        self.last_logged_error = None;
                        Ok(())
                    }
                    Err(second_err) => {
                        self.enter_recovery_mode(&second_err);
                        warn!(
                            "retrying rollout writer {operation} failed; first error: \
                             {first_err}; final error: {second_err}"
                        );
                        Err(second_err)
                    }
                }
            }
        }
    }

    fn is_deferred(&self) -> bool {
        self.writer.is_none() && self.deferred_creation
    }

    fn enter_recovery_mode(&mut self, err: &IoError) {
        let message = err.to_string();
        if self.last_logged_error.as_ref() != Some(&message) {
            error!(
                "rollout writer failed for {}; buffered rollout items will be retried: {err}; \
                 error_kind={:?}; raw_os_error={:?}",
                self.rollout_path.display(),
                err.kind(),
                err.raw_os_error()
            );
        }
        self.last_logged_error = Some(message);
        self.writer = None;
    }

    async fn ensure_writer_open(&mut self) -> std::io::Result<()> {
        if self.writer.is_some() {
            return Ok(());
        }

        #[cfg(unix)]
        if self.directories_to_sync.is_empty() {
            self.directories_to_sync = rollout_directories_to_sync(&self.rollout_path)?;
        }
        let file = open_log_file(
            self.rollout_path.as_path(),
            self.ordinal_state != RolloutOrdinalState::Legacy,
        )?;
        self.writer = Some(JsonlWriter {
            file: tokio::fs::File::from_std(file),
        });
        self.deferred_creation = false;
        Ok(())
    }

    async fn write_session_meta_if_needed(&mut self) -> std::io::Result<()> {
        let Some((session_meta, git_info)) = self.meta.clone() else {
            return Ok(());
        };
        write_session_meta(
            self.writer.as_mut(),
            &mut self.ordinal_state,
            session_meta,
            git_info,
        )
        .await?;
        self.meta = None;
        if let Some(flushed) = &self.writer_task.creation_meta_flushed {
            flushed.store(true, Ordering::Release);
        }
        Ok(())
    }

    async fn write_pending_once(&mut self) -> std::io::Result<()> {
        self.ensure_writer_open().await?;
        self.write_session_meta_if_needed().await?;

        let image_owner = if let Some(owner) = self.image_owner
            && crate::images::rollout_items_contain_externalizable_images(&mut self.pending_items)
            && matches!(
                rollout_image_home(self.codex_home.as_path(), self.rollout_path.as_path()).await,
                // Standalone readers must be able to locate the same database from the path.
                Ok((path, owner_home)) if source_home_for_path(&path) == Some(owner_home.as_path())
                    && tokio::fs::canonicalize(&self.codex_home)
                    .await
                    .is_ok_and(|home| home == owner_home)
            ) {
            Some(owner)
        } else {
            None
        };

        let Some(writer) = self.writer.as_mut() else {
            return Err(IoError::other("rollout writer is not open"));
        };
        // Pop only after a successful append. On error the queue is the exact retry suffix.
        while let Some(item) = self.pending_items.front_mut() {
            let ordinal = self.ordinal_state.current()?;
            // Commit the blobs before exposing their references. If an append never succeeds,
            // deleting the thread also releases the ownership created by that attempt.
            if let Some(owner) = image_owner
                && let Err(error) = crate::images::externalize_with_db(
                    &self.codex_home,
                    &self.sqlite,
                    &self.image_db,
                    owner,
                    std::slice::from_mut(item),
                )
                .await
            {
                warn!("failed to store rollout images; preserving inline images: {error}");
            }
            writer.write_rollout_item(item, ordinal).await?;
            self.ordinal_state.advance();
            self.pending_items.pop_front();
        }
        writer.file.flush().await
    }
}

async fn rollout_writer(state: &mut RolloutWriterState, mut rx: mpsc::Receiver<RolloutCmd>) {
    while let Some(cmd) = rx.recv().await {
        let shutdown = matches!(&cmd, RolloutCmd::Shutdown { .. });
        let barrier = match cmd {
            RolloutCmd::ReadUnpersistedSessionMeta { ack } => {
                let metadata = if state.is_deferred() {
                    state.meta.as_ref().map(|(meta, _)| meta.clone())
                } else {
                    None
                };
                let _ = ack.send(metadata);
                continue;
            }
            RolloutCmd::AddItems(items) => {
                state.add_items(items);
                state.flush_if_materialized().await;
                None
            }
            RolloutCmd::BufferedItems { ack } => {
                let _ = ack.send(state.pending_items.clone().into());
                continue;
            }
            RolloutCmd::Persist { ack } => Some((ack, state.persist().await)),
            RolloutCmd::Flush { ack } => Some((ack, state.flush().await)),
            RolloutCmd::Shutdown { ack } => Some((ack, state.shutdown().await)),
            RolloutCmd::Discard { ack } => {
                let _ = ack.send(());
                break;
            }
        };
        if let Some(error) = state.terminal_failure.take() {
            // Publish the failure before dropping this or any queued acknowledgments.
            state.writer_task.mark_failed(&error);
            error!(path = %state.rollout_path.display(), %error, "rollout write failed");
            break;
        }
        if let Some((ack, result)) = barrier {
            let stop = shutdown && result.is_ok();
            let _ = ack.send(result);
            if stop {
                break;
            }
        }
    }
}

/// Capture the Git fields shared by thread metadata and the initial rollout header.
pub async fn collect_session_git_info(cwd: &Path) -> Option<ProtocolGitInfo> {
    get_git_repo_root(cwd)?;
    let info = collect_git_info(cwd).await?;
    Some(ProtocolGitInfo {
        commit_hash: info.commit_hash,
        branch: info.branch,
        repository_url: info.repository_url,
    })
}

async fn write_session_meta(
    mut writer: Option<&mut JsonlWriter>,
    ordinal_state: &mut RolloutOrdinalState,
    session_meta: SessionMeta,
    git_info: RolloutGitInfo,
) -> std::io::Result<()> {
    let git_info = match git_info {
        RolloutGitInfo::Captured(git) => git,
        RolloutGitInfo::CollectOnWrite => collect_session_git_info(&session_meta.cwd).await,
    };
    let session_meta_line = SessionMetaLine {
        meta: session_meta,
        git: git_info,
    };

    let mut rollout_item = RolloutItem::SessionMeta(Box::new(session_meta_line));
    if let Some(writer) = writer.as_mut() {
        let ordinal = ordinal_state.current()?;
        writer
            .write_rollout_item(&mut rollout_item, ordinal)
            .await?;
        ordinal_state.advance();
    }
    Ok(())
}

/// Append one already-filtered rollout item to an existing rollout JSONL file.
///
/// This is for metadata updates to unloaded threads. Live sessions should use
/// `RolloutRecorder::record_canonical_items` so rollout writes remain ordered
/// with the rest of the session stream.
pub async fn append_rollout_item_to_path(
    rollout_path: &Path,
    item: &RolloutItem,
) -> std::io::Result<()> {
    let (_rollout_path, file, ordinal_state) = open_rollout_for_append(
        rollout_path,
        /*writer_lock*/ None,
        /*checkpoint*/ None,
    )
    .await?;
    let ordinal = ordinal_state.current()?;
    let mut writer = JsonlWriter { file };
    let mut item = item.clone();
    crate::images::envelope::discard_untrusted_references(std::slice::from_mut(&mut item));
    writer.write_rollout_item(&mut item, ordinal).await?;
    if ordinal.is_some() {
        writer.file.sync_data().await?;
        #[cfg(unix)]
        tokio::task::spawn_blocking(move || sync_rollout_directories(&_rollout_path))
            .await
            .map_err(IoError::other)??;
    }
    Ok(())
}

async fn open_rollout_for_append(
    path: &Path,
    writer_lock: Option<Arc<crate::WriterLockGuard>>,
    checkpoint: Option<HistoryPosition>,
) -> std::io::Result<(PathBuf, tokio::fs::File, RolloutOrdinalState)> {
    let refresh_modified_time =
        !tokio::fs::try_exists(compression::plain_rollout_path(path)).await?;
    let requested = path.to_path_buf();
    let (path, file, ordinal_state) = tokio::task::spawn_blocking(move || {
        let _writer_lock = writer_lock;
        let path_for_open =
            compression::materialize_rollout_with_checkpoint(&requested, checkpoint)?;
        let mut file = File::options()
            .read(true)
            .append(true)
            .open(path_for_open.as_path())?;
        if refresh_modified_time {
            refresh_rollout_modified_time(&file)?;
        }
        let needs_newline = rollout_needs_newline_for_append(&mut file)?;
        let ordinal_state =
            ordinal_state_for_rollout(&mut file, path_for_open.as_path(), checkpoint)?;
        if needs_newline {
            file.write_all(b"\n")?;
            file.flush()?;
        }
        Ok::<_, std::io::Error>((path_for_open, file, ordinal_state))
    })
    .await
    .map_err(IoError::other)??;
    Ok((path, tokio::fs::File::from_std(file), ordinal_state))
}

fn ensure_rollout_is_newline_terminated(file: &mut File) -> std::io::Result<()> {
    if rollout_needs_newline_for_append(file)? {
        file.write_all(b"\n")?;
        file.flush()?;
    }
    Ok(())
}

/// A literal NUL anywhere in the last nonblank record can indicate an interrupted
/// write. Check before adding even a separator that could make a terminal gap
/// look like interior padding. Escaped JSON NULs contain no literal zero.
pub(crate) fn rollout_needs_newline_for_append(file: &mut File) -> std::io::Result<bool> {
    let len = file.metadata()?.len();
    let mut end = len;
    let mut needs_newline = false;
    let mut in_record = false;
    let mut buffer = [0; 8192];
    while end > 0 {
        let start = end.saturating_sub(buffer.len() as u64);
        let chunk = &mut buffer[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if end == len {
            needs_newline = chunk.last() != Some(&b'\n');
        }
        let record = if in_record {
            &chunk[..]
        } else {
            chunk.trim_ascii_end()
        };
        in_record |= !record.is_empty();
        if let Some(index) = memchr::memrchr2(b'\n', 0, record) {
            if chunk[index] == 0 {
                let offset = start + index as u64;
                return Err(IoError::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "refusing to append: unresolved rollout tail contains NUL at byte {offset} (length {len}); preserve the original and verify a backup before recovery"
                    ),
                ));
            }
            break;
        }
        end = start;
    }
    Ok(needs_newline)
}

struct JsonlWriter {
    file: tokio::fs::File,
}

#[derive(serde::Serialize)]
struct RolloutLineRef<'a> {
    timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ordinal: Option<u64>,
    #[serde(flatten)]
    item: &'a RolloutItem,
}

impl JsonlWriter {
    async fn write_rollout_item(
        &mut self,
        rollout_item: &mut RolloutItem,
        ordinal: Option<u64>,
    ) -> std::io::Result<()> {
        let timestamp_format: &[FormatItem] = format_description!(
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
        );
        let timestamp = OffsetDateTime::now_utc()
            .format(timestamp_format)
            .map_err(|e| IoError::other(format!("failed to format timestamp: {e}")))?;

        let mut json =
            if crate::rollout_image_references(std::slice::from_mut(rollout_item)).is_empty() {
                serde_json::to_string(&RolloutLineRef {
                    timestamp,
                    ordinal,
                    item: rollout_item,
                })?
            } else {
                crate::images::envelope::encode(crate::RolloutLine {
                    timestamp,
                    ordinal,
                    item: rollout_item.clone(),
                })?
            };
        json.push('\n');
        self.file.write_all(json.as_bytes()).await?;
        self.file.flush().await?;
        Ok(())
    }
}

impl From<codex_state::ThreadsPage> for ThreadsPage {
    fn from(db_page: codex_state::ThreadsPage) -> Self {
        let codex_state::ThreadsPage {
            items,
            parent_thread_ids,
            next_anchor,
            num_scanned_rows,
        } = db_page;
        let items = items
            .into_iter()
            .map(|item| {
                let parent_thread_id = parent_thread_ids.get(&item.id).copied();
                thread_item_from_state_metadata(item, parent_thread_id)
            })
            .collect();
        Self {
            items,
            next_cursor: next_anchor.map(Into::into),
            num_scanned_files: num_scanned_rows,
            reached_scan_cap: false,
        }
    }
}

/// Projects a SQLite row into the rollout summary used by thread listings.
pub fn thread_item_from_state_metadata(
    item: codex_state::ThreadMetadata,
    parent_thread_id: Option<ThreadId>,
) -> ThreadItem {
    ThreadItem {
        originator: item.originator,
        path: item.rollout_path,
        thread_id: Some(item.id),
        first_user_message: item.first_user_message,
        preview: item.preview,
        section: item.section,
        project_id: item.project_id,
        daybreak_enabled: item.daybreak_enabled,
        cwd: Some(item.cwd),
        git_branch: item.git_branch,
        git_sha: item.git_sha,
        git_origin_url: item.git_origin_url,
        source: Some(
            serde_json::from_str(item.source.as_str())
                .or_else(|_| serde_json::from_value(Value::String(item.source)))
                .unwrap_or(SessionSource::Unknown),
        ),
        history_mode: item.history_mode,
        attached_to_thread_id: item.attached_thread_parent_id,
        parent_thread_id,
        agent_nickname: item.agent_nickname,
        agent_role: item.agent_role,
        model_provider: Some(item.model_provider),
        model: item.model,
        reasoning_effort: item.reasoning_effort,
        cli_version: Some(item.cli_version),
        created_at: Some(item.created_at.to_rfc3339_opts(SecondsFormat::Secs, true)),
        updated_at: Some(item.updated_at.to_rfc3339_opts(SecondsFormat::Millis, true)),
        recency_at: Some(item.recency_at.to_rfc3339_opts(SecondsFormat::Millis, true)),
    }
}

async fn select_resume_path(
    page: &ThreadsPage,
    filter_cwd: Option<&Path>,
    default_provider: &str,
) -> Option<PathBuf> {
    match filter_cwd {
        Some(cwd) => {
            for item in &page.items {
                if resume_candidate_matches_cwd(
                    item.path.as_path(),
                    item.cwd.as_deref(),
                    cwd,
                    default_provider,
                )
                .await
                {
                    return Some(item.path.clone());
                }
            }
            None
        }
        None => page.items.first().map(|item| item.path.clone()),
    }
}

async fn resume_candidate_matches_cwd(
    rollout_path: &Path,
    cached_cwd: Option<&Path>,
    cwd: &Path,
    default_provider: &str,
) -> bool {
    if cached_cwd.is_some_and(|session_cwd| cwd_matches(session_cwd, cwd)) {
        return true;
    }

    if let Ok((items, _, _)) = RolloutRecorder::load_stored_items(rollout_path).await
        && let Some(latest_turn_context_cwd) = items.iter().rev().find_map(|item| match item {
            RolloutItem::TurnContext(turn_context) => Some(&turn_context.cwd),
            RolloutItem::DynamicToolsUpdated { .. }
            | RolloutItem::SessionMeta(_)
            | RolloutItem::RolloutReference(_)
            | RolloutItem::ResponseItem(_)
            | RolloutItem::InterAgentCommunication(_)
            | RolloutItem::InterAgentCommunicationMetadata { .. }
            | RolloutItem::Compacted(_)
            | RolloutItem::WorldState(_)
            | RolloutItem::RealtimeItem(_)
            | RolloutItem::TokenUsageRecord(_)
            | RolloutItem::RetainedContext(_)
            | RolloutItem::SecurityRiskScore(_)
            | RolloutItem::EventMsg { .. } => None,
        })
    {
        return cwd_matches(latest_turn_context_cwd.as_path(), cwd);
    }

    metadata::extract_metadata_from_rollout(rollout_path, default_provider)
        .await
        .is_ok_and(|outcome| cwd_matches(outcome.metadata.cwd.as_path(), cwd))
}

async fn select_resume_path_from_db_page(
    page: &codex_state::ThreadsPage,
    filter_cwd: Option<&Path>,
    default_provider: &str,
) -> Option<PathBuf> {
    match filter_cwd {
        Some(cwd) => {
            for item in &page.items {
                if resume_candidate_matches_cwd(
                    item.rollout_path.as_path(),
                    Some(item.cwd.as_path()),
                    cwd,
                    default_provider,
                )
                .await
                {
                    return Some(item.rollout_path.clone());
                }
            }
            None
        }
        None => page.items.first().map(|item| item.rollout_path.clone()),
    }
}

fn cwd_matches(session_cwd: &Path, cwd: &Path) -> bool {
    path_utils::paths_match_after_normalization(session_cwd, cwd)
}

#[cfg(test)]
#[path = "recorder_tests.rs"]
mod tests;
