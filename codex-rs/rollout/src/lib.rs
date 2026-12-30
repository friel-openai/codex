//! Rollout persistence and discovery for Codex session files.

use std::sync::LazyLock;

use codex_protocol::protocol::SessionSource;
use serde::de::Error as _;
use serde_json::Value;

pub(crate) mod compression;
pub(crate) mod config;
mod images;
mod legacy_jsonl;
pub(crate) mod list;
mod maintenance;
pub(crate) mod metadata;
mod model_context;
mod ordinal;
pub use ordinal::check_rollout_checkpoint;
pub use ordinal::rollout_ordinal_from_slice;
mod path_identity;
pub use path_identity::rollout_paths_match;
mod persistence_metrics;
pub(crate) mod policy;
mod record_loader;
pub(crate) mod recorder;
#[cfg(unix)]
pub use recorder::sync_rollout_directories;
mod reference;
mod reverse_jsonl_scanner;
mod review_input;
mod rollout_file_name;
mod rollout_reference_index;
pub(crate) mod search;
mod seekable_reader;
mod segment_checkpoint;
pub(crate) mod session_index;
mod sqlite_metrics;
pub mod state_db;
mod writer_lock;

pub use codex_context_fragments::UNAVAILABLE_IMAGE_TEXT;
pub use codex_history::CompactedItem;
pub use codex_history::CompactionCheckpoint;
pub use codex_history::CompactionResumeMetadata;
pub use codex_history::GuardianHistoryCheckpoint;
pub use codex_history::InitialHistory;
pub use codex_history::MAX_RETAINED_USER_MESSAGE_TOKENS;
pub use codex_history::ReconciledRetainedContext;
pub use codex_history::ResponseItemEnvelope;
pub use codex_history::ResumedHistory;
pub use codex_history::RetainedContext;
pub use codex_history::RetainedContextEntry;
pub use codex_history::RetainedContextEvent;
pub use codex_history::RetainedContextReplay;
pub use codex_history::RetainedInputSource;
pub use codex_history::RetainedMessageSource;
pub use codex_history::RetainedUserMessage;
pub use codex_history::ReviewInputRecord;
pub use codex_history::ReviewTranscriptApplicability;
pub use codex_history::RolloutItem;
pub use codex_history::RolloutLine;
pub use codex_history::UserInputOrigin;
pub use codex_history::UserMessageSource;
pub use codex_history::checkpoint_requires_parent_context;
pub use codex_history::is_api_message;
pub use codex_history::is_user_authorization_message;
pub use codex_history::next_model_id_ordinals;
pub use codex_history::record_retained_message;
pub use codex_history::record_user_authorization;
pub use codex_history::resume_multi_agent_version;
pub use codex_history::stamp_item_ordinals;
pub use codex_history::truncate_text;
pub use codex_history::user_message_input;
pub(crate) use codex_protocol::protocol;

/// Parse a single item without the timestamp and ordinal of a rollout line.
/// Use this for history reads, imports and exports that need the complete record.
pub fn parse_rollout_item(json: &str) -> serde_json::Result<RolloutItem> {
    // Materialize numbers before decoding tagged enums, as in decode_rollout_line.
    serde_json::from_str::<Value>(json).and_then(serde_json::from_value)
}

/// Encodes a decoded rollout record for migration or repair. Records without image references
/// keep Serde's original field order because their byte offsets and digests can already be stored.
/// The image visitor borrows the record mutably but does not change it.
pub fn encode_rollout_line_bytes(line: &mut RolloutLine) -> serde_json::Result<Vec<u8>> {
    if rollout_image_references(std::slice::from_mut(&mut line.item)).is_empty() {
        serde_json::to_vec(line)
    } else {
        encode_rollout_line(line).map(String::into_bytes)
    }
}

/// Decodes a persisted rollout record without Serde's flattened-envelope buffering.
///
/// With `serde_json/arbitrary_precision`, Serde's generic buffer cannot replay
/// floating-point values nested inside flattened or internally tagged fields:
/// https://github.com/serde-rs/json/issues/721
/// https://github.com/serde-rs/serde/issues/1183
///
/// Keep this JSON-specific workaround at the persistence boundary so history
/// remains format-neutral and resume and projection use the same item decoder.
/// Remove it once Serde supports format-specific buffering.
/// Cargo unifies `arbitrary_precision` across dependencies; disabling it in one crate is not a
/// fix. Materializing `Value` alone does not fix nested tagged-enum buffering: numeric fields
/// can also need `deserialize_rate_limit_used_percent`. Preserve
/// `rate_limit_decimal_spellings_decode_through_tagged_rollout_events`, including `12.50` and
/// `1.25e1`, when adding numeric variants, and use this decoder for rollout readers.
pub fn decode_rollout_line(value: Value) -> serde_json::Result<RolloutLine> {
    let Value::Object(mut fields) = value else {
        return Err(serde_json::Error::custom(
            "rollout line must be a JSON object",
        ));
    };
    let timestamp = fields
        .remove("timestamp")
        .ok_or_else(|| serde_json::Error::missing_field("timestamp"))
        .and_then(serde_json::from_value)?;
    let ordinal = fields
        .remove("ordinal")
        .map(serde_json::from_value::<Option<u64>>)
        .transpose()?
        .flatten();
    let images = fields.remove("images");
    let mut item = serde_json::from_value(Value::Object(fields))?;
    images::envelope::decode(&mut item, images)?;

    Ok(RolloutLine {
        timestamp,
        ordinal,
        item,
    })
}

/// Parses a persisted JSONL rollout record through the canonical JSON decoder.
pub fn parse_rollout_line(line: &str) -> serde_json::Result<RolloutLine> {
    serde_json::from_str::<Value>(line).and_then(decode_rollout_line)
}

/// Parses persisted JSONL rollout record bytes through the canonical JSON decoder.
pub fn parse_rollout_line_bytes(bytes: &[u8]) -> serde_json::Result<RolloutLine> {
    serde_json::from_slice::<Value>(bytes).and_then(decode_rollout_line)
}

pub const SESSIONS_SUBDIR: &str = "sessions";
/// Native `SessionMeta.history_base` predecessors stored below `sessions/`.
pub const ROLLOUT_SEGMENTS_SUBDIR: &str = "rollout_segments";
pub const ARCHIVED_SESSIONS_SUBDIR: &str = "archived_sessions";
pub const ROTATED_ROLLOUT_SEGMENTS_SUBDIR: &str = "rotated_rollout_segments";
pub static INTERACTIVE_SESSION_SOURCES: LazyLock<Vec<SessionSource>> = LazyLock::new(|| {
    vec![
        SessionSource::Cli,
        SessionSource::VSCode,
        SessionSource::Custom("atlas".to_string()),
        SessionSource::Custom("chatgpt".to_string()),
    ]
});

pub use codex_protocol::protocol::SessionMeta;
pub use compression::RolloutCompressionTrigger;
pub use compression::RolloutLineReader;
pub use compression::existing_rollout_path;
pub use compression::open_bounded_rollout_line_reader;
pub use compression::open_rollout_line_reader;
pub use compression::open_rollout_line_reader_exact;
pub use compression::open_rollout_line_reader_with_capacity;
pub use compression::plain_rollout_path;
pub use compression::read_bounded_rollout_lines;
/// Reads an entire rollout, allowing the recorder to resolve its compressed sibling.
pub async fn read_rollout_lines<T, F>(path: &std::path::Path, read: F) -> std::io::Result<T>
where
    T: Send + 'static,
    F: FnOnce(&mut dyn Iterator<Item = std::io::Result<String>>) -> std::io::Result<T> + Send + 'static,
{
    compression::read_rollout_lines(path, /*exact*/ false, /*byte_limit*/ None, read).await
}

/// Streams the selected physical file on one worker without substituting a sibling.
pub async fn read_rollout_lines_exact<T, F>(path: &std::path::Path, read: F) -> std::io::Result<T>
where
    T: Send + 'static,
    F: FnOnce(&mut dyn Iterator<Item = std::io::Result<String>>) -> std::io::Result<T> + Send + 'static,
{
    compression::read_rollout_lines(path, /*exact*/ true, /*byte_limit*/ None, read).await
}
pub use compression::spawn_rollout_compression_worker;
pub use seekable_reader::open_rollout_seekable_reader;
pub use seekable_reader::open_rollout_seekable_reader_with_exact_path;
pub use seekable_reader::read_rollout_prefix;
pub use seekable_reader::rollout_contains_prefix;

/// Materializes a compressed rollout as plain JSONL before another rollout references it.
pub async fn materialize_rollout_for_reference(
    path: &std::path::Path,
) -> std::io::Result<std::path::PathBuf> {
    compression::materialize_rollout_for_append(path, /*writer_lock*/ None).await
}
/// Identifies a private projection token. It is never a client URL.
pub fn is_rollout_image_reference(value: impl AsRef<[u8]>) -> bool {
    value
        .as_ref()
        .starts_with(images::IMAGE_REFERENCE_PREFIX.as_bytes())
}

pub use codex_state::rollout_images::FILENAME as IMAGE_DB_FILENAME;
pub use codex_state::rollout_images::FeedbackImages;
pub use codex_state::rollout_images::RolloutImageDb;
pub use codex_state::rollout_images::RolloutImageOwner;
pub use codex_state::rollout_images::has_thread_images;
pub use codex_state::rollout_images::image_db_path;
pub use config::Config;
pub use config::RolloutConfig;
pub use config::RolloutConfigView;
pub use images::RolloutImage;
pub use images::RolloutImageFields;
pub use images::UnavailableRolloutImages;
pub use images::envelope::encode_rollout_line;
pub use images::externalize_rollout_images;
pub use images::hydrate_rollout_image_fields;
pub use images::rollout_image_dimensions;
pub use images::rollout_image_references;
pub use legacy_jsonl::RecoveredLegacyJsonlSuffix;
pub use legacy_jsonl::recover_legacy_jsonl_suffix;
pub use list::Cursor;
pub use list::RolloutPathSnapshot;
pub use list::SortDirection;
pub use list::ThreadItem;
pub use list::ThreadListConfig;
pub use list::ThreadListLayout;
pub use list::ThreadSortKey;
pub use list::ThreadsPage;
pub use list::find_all_rollout_paths_by_thread_id;
pub use list::find_archived_thread_path_by_id_str;
pub use list::find_rollout_path_by_rollout_id;
pub use list::find_rollout_path_by_rollout_id_excluding;
pub use list::find_rollout_paths_by_rollout_ids;
pub use list::find_thread_path_by_id_str;
#[deprecated(note = "use find_thread_path_by_id_str")]
pub use list::find_thread_path_by_id_str as find_conversation_path_by_id_str;
pub use list::get_threads;
pub use list::get_threads_in_root;
pub use list::index_rollout_paths_by_rollout_id;
pub use list::matches_cwd_filters;
pub use list::parse_cursor;
pub use list::prefetch_sibling_rollout_paths;
pub use list::read_head_for_summary;
pub use list::read_session_meta_from_bytes;
pub use list::read_session_meta_from_lines;
pub use list::read_session_meta_line;
pub use list::read_session_meta_line_exact;
pub use list::read_thread_item_from_rollout;
pub use list::read_thread_item_from_rollout_with_indexed_preview;
pub use list::rollout_date_parts;
pub use list::snapshot_all_rollout_paths_by_rollout_id;
pub use list::snapshot_rollout_paths_by_rollout_id;
pub use maintenance::MAX_CONCURRENT_ROLLOUT_MIGRATIONS;
pub use maintenance::RolloutMaintenanceGuard;
pub use maintenance::RolloutMaintenanceIntentGuard;
pub use maintenance::RolloutMaintenanceJobGuard;
pub use maintenance::RolloutMaintenanceReadGuard;
pub use maintenance::acquire_rollout_maintenance_intent;
pub use maintenance::acquire_rollout_maintenance_job_lock;
pub use maintenance::acquire_rollout_maintenance_lock;
pub use maintenance::acquire_rollout_maintenance_read_lock;
pub use maintenance::try_acquire_rollout_maintenance_job_lock;
pub use maintenance::try_acquire_rollout_maintenance_lock;
pub use maintenance::try_acquire_rollout_maintenance_read_lock;
pub use maintenance::try_acquire_rollout_migration_dependency_lock;
pub use metadata::builder_from_items;
pub use metadata::forked_from_ordinal_exclusive;
pub use metadata::history_rollout_path_with_rollout_id;
pub use metadata::rollout_id_from_path;
pub use metadata::rollout_path_with_rollout_id;
pub use metadata::thread_id_from_path;
pub use metadata::thread_id_from_rollout_path;
pub use model_context::ModelContextScan;
pub use model_context::ModelContextScanProgress;
pub use model_context::parse_model_context_item;
pub use persistence_metrics::RolloutPersistenceBatchMeasurement;
pub use persistence_metrics::RolloutPersistenceTelemetry;
pub use persistence_metrics::measure_and_filter_rollout_items;
pub use persistence_metrics::rollout_item_type;
pub use policy::PERSISTED_MCP_RESULT_MAX_BYTES;
pub use policy::into_persisted_rollout_items;
pub use policy::persisted_rollout_item;
pub use policy::persisted_rollout_items;
pub use policy::should_persist_response_item;
pub use policy::should_persist_response_item_for_memories;
pub use recorder::RolloutGitInfo;
pub use recorder::RolloutImageMode;
pub use recorder::RolloutRecorder;
pub use recorder::RolloutRecorderParams;
pub use recorder::append_rollout_item_to_path;
pub use recorder::collect_session_git_info;
pub use recorder::rollout_image_home;
pub use recorder::rollout_image_owner;
pub use recorder::thread_item_from_state_metadata;
pub use reference::BoundedRolloutLines;
pub use reference::BoundedRolloutMaterializer;
pub use reference::FRODEX_RECENT_ROLLOUT_SEGMENTS;
pub use reference::MAX_ROLLOUT_REFERENCE_DEPTH;
pub use reference::capture_external_legacy_rollout_lines;
pub use reference::capture_external_paginated_rollout_lines;
pub use reference::compose_compacted_replacement_history_filter_texts;
pub use reference::materialize_bounded_rollout_lines;
pub use reference::materialize_model_context_rollout_items_from;
pub use reference::materialize_recent_rollout_items;
pub use reference::materialize_recent_rollout_lines;
pub use reference::materialize_recent_rollout_lines_from;
pub use reference::materialize_recent_rollout_lines_from_with_path;
pub use reference::materialize_rollout_items;
pub use reference::materialize_rollout_lines;
pub use reference::materialize_rollout_lines_from;
pub use reference::read_history_base_prefix;
pub use reference::resolve_rollout_reference_path;
pub use reference::resolve_rollout_reference_path_excluding;
pub use reference::same_thread_history_base;
pub use reverse_jsonl_scanner::ReverseJsonlScanner;
pub use reverse_jsonl_scanner::ScanOutcome;
pub use review_input::load_review_input_prefix;
pub use review_input::resolve_review_input;
pub use review_input::review_input_segment_path;
pub use rollout_reference_index::RolloutReferenceIndex;
pub use search::RolloutSearchCandidate;
pub use search::RolloutSearchMatches;
pub use search::RolloutSnippetMatcher;
pub use search::search_rollout_matches;
pub use search::search_rollout_matches_with_progress;
pub use search::search_rollout_paths;
pub use segment_checkpoint::CertifiedSegmentStateCheckpoint;
pub use segment_checkpoint::SEGMENT_STATE_CHECKPOINT_VERSION;
pub use segment_checkpoint::SegmentStateCheckpointError;
pub use segment_checkpoint::validate_certified_segment_state_checkpoint;
pub use segment_checkpoint::validated_segment_state_checkpoint;
pub use session_index::append_thread_name;
pub use session_index::find_thread_meta_by_name_str;
pub use session_index::find_thread_meta_candidates_by_name_str;
pub use session_index::find_thread_name_by_id;
pub use session_index::find_thread_name_entries_by_ids;
pub use session_index::find_thread_names_by_ids;
pub use session_index::remove_thread_name_entries;
pub use state_db::StateDbHandle;
pub use state_db::sqlite_telemetry_recorder;
pub use writer_lock::WriterLockCoordinator;
pub use writer_lock::WriterLockGuard;

#[cfg(test)]
mod tests;
