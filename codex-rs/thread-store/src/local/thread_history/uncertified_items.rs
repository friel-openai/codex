//! Source-backed turn-item reads before a complete lineage certificate exists.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::io;
use std::io::BufRead;
use std::io::Read;
use std::io::Seek;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use codex_app_server_protocol::ThreadItem;
use codex_protocol::ThreadId;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::ThreadHistoryMode;
use futures::StreamExt;
use serde::Deserialize;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde_json::value::RawValue;
use sha2::Digest;
use sha2::Sha256;

use super::super::LocalThreadStore;
use super::super::rollout_lineage::HistoryPageWalk;
use super::super::rollout_lineage::RolloutLineage;
use super::super::rollout_lineage::RolloutLineageSegment;
use super::super::rollout_lineage::WalkStep;
use super::super::rollout_lineage::read_native_rollout_head;
use super::projection_certificate::FileIdentity;
use super::projection_certificate::file_identity;
use super::projection_certificate::leaf_identity;
use super::read::CursorScope;
use super::read::parse_cursor;
use super::read::stored_thread_item_row;
use super::segment_paging::page_item_rows_with_connection;
use super::thread_history_error;
use super::uncertified_root_head::has_canonical_compacted_header;
use super::uncertified_root_head::read_cached_compacted_head;
use crate::ItemPage;
use crate::ItemSortKey;
use crate::ListItemsParams;
use crate::ListItemsPosition;
use crate::StoredThreadItem;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;
use crate::local::thread_history_materialization::aligned_zero_padding;

pub(super) mod overflow;
use overflow::AnchorIndex;
mod padding;
mod persistent_scan;
#[cfg(test)]
pub(super) use persistent_scan::SwapEncoderPause;
#[cfg(test)]
pub(super) use persistent_scan::SwapRestoreFault;
#[cfg(test)]
pub(super) use persistent_scan::inject_before_commit_pause;
#[cfg(test)]
pub(super) use persistent_scan::inject_swap_encoder_pause;
#[cfg(test)]
pub(super) use persistent_scan::inject_swap_restore_fault;
#[cfg(test)]
pub(super) use persistent_scan::inject_swap_restore_pause;
#[cfg(test)]
pub(super) use persistent_scan::save;
#[cfg(test)]
pub(super) use persistent_scan::swap_encoder_available;

const MAX_CACHED_THREADS: usize = 8;
const MAX_PROJECTION_SWAP_TASKS: usize = 2;
static PROJECTION_SWAP_TASKS: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(MAX_PROJECTION_SWAP_TASKS)));

pub(super) fn try_reserve_projection_swap() -> Option<tokio::sync::OwnedSemaphorePermit> {
    PROJECTION_SWAP_TASKS.clone().try_acquire_owned().ok()
}

#[cfg(test)]
static SWAP_PREPARATION_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_swap_preparation_pause(id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    SWAP_PREPARATION_PAUSES
        .lock()
        .unwrap()
        .insert(id, pause.clone());
    pause
}

#[cfg(test)]
async fn pause_swap_preparation(id: ThreadId) {
    let pause = SWAP_PREPARATION_PAUSES.lock().unwrap().remove(&id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
static SWAP_DISCOVERY_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_swap_discovery_pause(id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    SWAP_DISCOVERY_PAUSES
        .lock()
        .unwrap()
        .insert(id, pause.clone());
    pause
}

#[cfg(test)]
async fn pause_swap_discovery(id: ThreadId) {
    let pause = SWAP_DISCOVERY_PAUSES.lock().unwrap().remove(&id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
static SWAP_CAPTURE_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_swap_capture_pause(id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    SWAP_CAPTURE_PAUSES
        .lock()
        .unwrap()
        .insert(id, pause.clone());
    pause
}

#[cfg(test)]
pub(super) async fn pause_after_swap_capture(id: ThreadId) {
    let pause = SWAP_CAPTURE_PAUSES.lock().unwrap().remove(&id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
static SWAP_COMPLETIONS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<tokio::sync::Notify>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_swap_completion(id: ThreadId) -> Arc<tokio::sync::Notify> {
    let notify = Arc::new(tokio::sync::Notify::new());
    SWAP_COMPLETIONS.lock().unwrap().insert(id, notify.clone());
    notify
}

#[cfg(test)]
pub(super) fn notify_swap_completion(id: ThreadId) {
    if let Some(notify) = SWAP_COMPLETIONS.lock().unwrap().remove(&id) {
        notify.notify_one();
    }
}
const MAX_ANCESTOR_TURNS: usize = 200_000;
const MAX_ANCESTOR_TURN_BYTES: usize = 8 * 1024 * 1024;
const MAX_CACHED_ANCHORS: usize = 200_000;
#[cfg(test)]
tokio::task_local! {
    pub(super) static TEST_CACHED_ANCHORS: usize;
    pub(super) static TEST_PREDECESSOR_SCANS: std::cell::Cell<usize>;
}
const MAX_ANCHOR_BYTES: usize = 32 * 1024 * 1024;
const ANCHOR_LIMIT: &str = "rotated item index exceeds its source verification limit";
const MAX_ROOT_ITEMS: usize = 20_000;
const MAX_SUMMARY_SOURCE_BYTES: usize = 64 * 1024 * 1024;
const MAX_SCAN_RECORD_BYTES: usize = 16 * 1024 * 1024;
const MAX_COMPACTED_RECORD_BYTES: usize = MAX_SUMMARY_SOURCE_BYTES;
const SCAN_CONCURRENCY: usize = 8;
const MAX_ROTATION_EXTENSION_SEGMENTS: usize = 16;

// Full typed compaction validation can allocate more than the encoded record. Keep the
// larger allowance to one scan at a time, including its JSON value and typed payload.
static LARGE_COMPACTED_SCAN: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
thread_local! {
    static LARGE_SCAN_WAIT_NOTIFY: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) };
}

fn check_scan_cancelled(stop: &AtomicBool) -> io::Result<()> {
    if stop.load(Ordering::Relaxed) {
        Err(io::Error::other("history scan cancelled"))
    } else {
        Ok(())
    }
}

fn lock_large_compacted_scan(stop: &AtomicBool) -> io::Result<std::sync::MutexGuard<'static, ()>> {
    loop {
        check_scan_cancelled(stop)?;
        match LARGE_COMPACTED_SCAN.try_lock() {
            Ok(guard) => {
                check_scan_cancelled(stop)?;
                return Ok(guard);
            }
            Err(std::sync::TryLockError::WouldBlock) => {
                #[cfg(test)]
                LARGE_SCAN_WAIT_NOTIFY.with(|slot| {
                    if let Some(sender) = slot.borrow_mut().take() {
                        let _ = sender.send(());
                    }
                });
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(io::Error::other(
                    "large compacted source verification lock poisoned",
                ));
            }
        }
    }
}

#[cfg(test)]
static INDEX_PAUSES: std::sync::LazyLock<std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
static ROOT_SCAN_PAUSES: std::sync::LazyLock<std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
static ROOT_IDENTITY_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, (Arc<IndexPause>, usize)>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_root_identity_pauses(thread_id: ThreadId, count: usize) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    ROOT_IDENTITY_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, (pause.clone(), count));
    pause
}

#[cfg(test)]
async fn pause_root_identity(thread_id: ThreadId) {
    let pause = {
        let mut pauses = ROOT_IDENTITY_PAUSES.lock().unwrap();
        let pause = pauses.get_mut(&thread_id).map(|(pause, count)| {
            *count -= 1;
            (pause.clone(), *count == 0)
        });
        if pause.as_ref().is_some_and(|(_, finished)| *finished) {
            pauses.remove(&thread_id);
        }
        pause.map(|(pause, _)| pause)
    };
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
pub(super) fn inject_root_scan_pause(thread_id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    ROOT_SCAN_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, pause.clone());
    pause
}

#[cfg(test)]
static VERIFY_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, Arc<VerifyPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

/// The point at which a final prefix validation is paused by a synthetic test.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum VerifyPausePoint {
    AfterFirstChunk,
    AfterHash,
}

/// A one-shot barrier inside final prefix validation.
#[cfg(test)]
pub(super) struct VerifyPause {
    point: VerifyPausePoint,
    pub(super) entered: tokio::sync::Notify,
    released: std::sync::Mutex<bool>,
    condition: std::sync::Condvar,
}

#[cfg(test)]
impl VerifyPause {
    pub(super) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.condition.notify_one();
    }
}

#[cfg(test)]
pub(super) fn inject_verify_pause(
    path: &std::path::Path,
    point: VerifyPausePoint,
) -> Arc<VerifyPause> {
    let pause = Arc::new(VerifyPause {
        point,
        entered: tokio::sync::Notify::new(),
        released: std::sync::Mutex::new(false),
        condition: std::sync::Condvar::new(),
    });
    VERIFY_PAUSES
        .lock()
        .unwrap()
        .insert(path.to_path_buf(), pause.clone());
    pause
}

#[cfg(test)]
fn pause_root_verification(path: &std::path::Path, point: VerifyPausePoint) {
    let pause = {
        let mut pauses = VERIFY_PAUSES.lock().unwrap();
        if pauses.get(path).is_some_and(|pause| pause.point == point) {
            pauses.remove(path)
        } else {
            None
        }
    };
    if let Some(pause) = pause {
        pause.entered.notify_one();
        let released = pause.released.lock().unwrap();
        drop(pause.condition.wait_while(released, |released| !*released));
    }
}

/// A one-shot barrier before completing validation of a cached ancestor index.
#[cfg(test)]
pub(super) struct IndexPause {
    pub(super) entered: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
}

#[cfg(test)]
pub(super) fn inject_index_pause(thread_id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    INDEX_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, pause.clone());
    pause
}

#[cfg(test)]
async fn pause_index_validation(thread_id: ThreadId) {
    let pause = INDEX_PAUSES.lock().unwrap().remove(&thread_id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
static NATIVE_PUBLICATION_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
static NATIVE_POSTSAVE_PAUSES: std::sync::LazyLock<
    std::sync::Mutex<HashMap<ThreadId, Arc<IndexPause>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(super) fn inject_native_publication_pause(thread_id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    NATIVE_PUBLICATION_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, pause.clone());
    pause
}

#[cfg(test)]
pub(super) fn inject_native_postsave_pause(thread_id: ThreadId) -> Arc<IndexPause> {
    let pause = Arc::new(IndexPause {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    NATIVE_POSTSAVE_PAUSES
        .lock()
        .unwrap()
        .insert(thread_id, pause.clone());
    pause
}

#[cfg(test)]
async fn pause_native_publication(thread_id: ThreadId) {
    let pause = NATIVE_PUBLICATION_PAUSES.lock().unwrap().remove(&thread_id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

#[cfg(test)]
async fn pause_native_postsave(thread_id: ThreadId) {
    let pause = NATIVE_POSTSAVE_PAUSES.lock().unwrap().remove(&thread_id);
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

/// Whether two item snapshots are equivalent, contradict, or differ in an unknown representation.
pub(super) enum ItemComparison {
    Equivalent,
    Contradict,
    Uncertain,
}

struct UniqueFields(BTreeMap<String, Box<RawValue>>);

impl<'de> Deserialize<'de> for UniqueFields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = UniqueFields;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an item object with unique keys")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate item field"));
                    }
                }
                Ok(UniqueFields(fields))
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

/// A rollout envelope with the same duplicate-field checks as `Record`.
struct UniqueRolloutValue(serde_json::Value);

/// Only fields parsed before an unexpected EOF can identify an interrupted write.
fn truncated_record_header(bytes: &[u8], check_kind: bool) -> Option<(u64, Option<String>)> {
    use serde::de::IgnoredAny;

    // The visitor must retain the parsed fields even when the payload ends mid-value.
    #[derive(Default)]
    struct Header {
        ordinal: Option<u64>,
        kind: Option<String>,
        check_kind: bool,
    }
    impl<'de> Visitor<'de> for &mut Header {
        type Value = ();

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a rollout record object")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            while let Some(key) = map.next_key::<String>()? {
                match key.as_str() {
                    "ordinal" => {
                        if self.ordinal.is_some() {
                            return Err(serde::de::Error::duplicate_field("ordinal"));
                        }
                        self.ordinal = Some(map.next_value()?);
                    }
                    "type" if self.check_kind => {
                        if self.kind.is_some() {
                            return Err(serde::de::Error::duplicate_field("type"));
                        }
                        self.kind = Some(map.next_value()?);
                    }
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(())
        }
    }

    let mut header = Header {
        check_kind,
        ..Default::default()
    };
    let bytes = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    match serde::Deserializer::deserialize_map(&mut deserializer, &mut header) {
        Err(error) if error.is_eof() => Some((header.ordinal?, header.kind)),
        _ => None,
    }
}

/// A retry must have a single interpretation even for nested, untyped event fields.
/// Decoding into a JSON Value first would silently discard earlier duplicate keys.
struct UnambiguousRetry;

impl<'de> Deserialize<'de> for UnambiguousRetry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for UnambiguousRetry {
    type Value = Self;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON with unique object keys")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self, M::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(serde::de::Error::custom("duplicate retry field"));
            }
            map.next_value::<Self>()?;
        }
        Ok(self)
    }

    fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut seq: S) -> Result<Self, S::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
}

impl<'de> Deserialize<'de> for UniqueRolloutValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RolloutVisitor;
        impl<'de> Visitor<'de> for RolloutVisitor {
            type Value = UniqueRolloutValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a rollout record object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = serde_json::Map::new();
                while let Some((key, value)) = map.next_entry::<String, serde_json::Value>()? {
                    if matches!(key.as_str(), "timestamp" | "ordinal" | "type" | "payload")
                        && fields.contains_key(&key)
                    {
                        return Err(serde::de::Error::custom("duplicate rollout field"));
                    }
                    fields.insert(key, value);
                }
                Ok(UniqueRolloutValue(serde_json::Value::Object(fields)))
            }
        }
        deserializer.deserialize_map(RolloutVisitor)
    }
}

fn conflicting_values(left: &serde_json::Value, right: &serde_json::Value) -> bool {
    match (left, right) {
        (serde_json::Value::Object(a), serde_json::Value::Object(b)) => {
            a.iter().any(|(key, value)| {
                b.get(key)
                    .is_some_and(|other| conflicting_values(value, other))
            })
        }
        (serde_json::Value::Array(a), serde_json::Value::Array(b)) => {
            a.len() != b.len() || a.iter().zip(b).any(|(a, b)| conflicting_values(a, b))
        }
        (a, b) => a != b,
    }
}

/// Only the two historical optional fields equate absent with null; other ambiguity uses source.
pub(super) fn compare_item_json(left: &[u8], right: &[u8]) -> ItemComparison {
    if left == right {
        return ItemComparison::Equivalent;
    }
    let (Ok(UniqueFields(mut left)), Ok(UniqueFields(mut right))) = (
        serde_json::from_slice::<UniqueFields>(left),
        serde_json::from_slice::<UniqueFields>(right),
    ) else {
        return ItemComparison::Uncertain;
    };
    let item_type = |fields: &BTreeMap<String, Box<RawValue>>| {
        fields
            .get("type")
            .and_then(|value| serde_json::from_str::<String>(value.get()).ok())
    };
    let left_type = item_type(&left);
    let right_type = item_type(&right);
    let optional = match (left_type.as_deref(), right_type.as_deref()) {
        (Some("mcpToolCall"), Some("mcpToolCall")) => Some("environmentId"),
        (Some("agentMessage"), Some("agentMessage")) => Some("moderation"),
        _ => None,
    };
    if let Some(field) = optional {
        let a = left.get(field);
        let b = right.get(field);
        if matches!((a, b), (None, Some(value)) | (Some(value), None) if value.get() == "null") {
            left.remove(field);
            right.remove(field);
            if left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| value.get() == other.get())
                })
            {
                return ItemComparison::Equivalent;
            }
        }
    }
    let contradictory = left.iter().any(|(key, a)| {
        right.get(key).is_some_and(|b| {
            match (
                serde_json::from_str::<serde_json::Value>(a.get()),
                serde_json::from_str::<serde_json::Value>(b.get()),
            ) {
                (Ok(a), Ok(b)) => conflicting_values(&a, &b),
                _ => false,
            }
        })
    });
    if contradictory {
        ItemComparison::Contradict
    } else {
        ItemComparison::Uncertain
    }
}

// The app-server dispatches this future across executor threads.
#[allow(dead_code)]
fn assert_request_future_is_send(store: &LocalThreadStore, params: &ListItemsParams) {
    fn require_send<T: Send>(_: T) {}
    require_send(try_list_uncertified_turn_items(store, params));
}

/// A complete set of turn IDs in the selected immutable predecessor prefixes.
#[derive(serde::Serialize, serde::Deserialize)]
pub(in crate::local) struct UncertifiedItemScan {
    #[serde(default)]
    pub(super) attached: bool,
    /// The scan is restricted to a non-attached child's own ordinal range.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) subagent: bool,
    #[serde(skip)]
    subagent_root: Option<SubagentRootMetadata>,
    #[serde(default)]
    reference_backed: bool,
    root: RolloutLineageSegment,
    ancestors: Vec<RolloutLineageSegment>,
    identities: Vec<FileIdentity>,
    #[serde(skip, default)]
    path_snapshot: tokio::sync::Mutex<Option<Arc<codex_rollout::RolloutPathSnapshot>>>,
    #[serde(skip)]
    turn_ids: HashSet<String>,
    #[serde(skip)]
    pub(super) turn_segments: HashMap<String, Vec<usize>>,
    #[serde(with = "persistent_scan::turn_events")]
    pub(super) turn_events: Vec<SourceTurnEvent>,
    pub(super) anchors: Vec<SourceItemAnchor>,
}

#[derive(Clone)]
pub(super) struct DiscoveredLineage {
    attached: bool,
    pub(super) subagent: bool,
    subagent_root: Option<SubagentRootMetadata>,
    reference_backed: bool,
    pub(super) lineage: RolloutLineage,
    pub(super) identities: Vec<FileIdentity>,
}

/// The selected child's boundary and fork metadata used to validate a cached scan.
#[derive(Clone)]
struct SubagentRootMetadata {
    start_ordinal: u64,
    parent: Option<ThreadId>,
    history_base: Option<HistoryPosition>,
}

/// The exact plain root prefix consumed by a source-backed page.
#[derive(Clone)]
pub(super) struct RootSnapshot {
    identity: FileIdentity,
    digest: [u8; 32],
    file: Arc<std::fs::File>,
    /// The committed checkpoint corroborating a padded suffix, if any.
    padding_checkpoint: Option<HistoryPosition>,
}

/// Conditions for reading one captured prefix from the selected root file.
#[derive(Clone)]
struct RootReadGuard {
    identity: FileIdentity,
    require_exact_identity: bool,
    expected_digest: Option<[u8; 32]>,
    padding_checkpoint: PaddingCheckpoint,
}

/// An incomplete projection can contain the only surviving copy of an event.
/// Its byte coverage can veto recovery, but cannot authorize it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PaddingCheckpoint {
    Absent,
    Unavailable,
    Incomplete(u64),
    Complete(HistoryPosition),
}

/// Read the physical rollout's existing row; never materialize one to justify a gap.
async fn padding_checkpoint(
    store: &LocalThreadStore,
    rollout_id: ThreadId,
    first_ordinal: u64,
) -> PaddingCheckpoint {
    match super::projection_state(store, rollout_id).await {
        Err(_) => PaddingCheckpoint::Unavailable,
        Ok(None) => PaddingCheckpoint::Absent,
        // A predecessor's byte offset is not in the new file.
        Ok(Some(state)) if state.next_ordinal < first_ordinal => PaddingCheckpoint::Absent,
        Ok(Some(state))
            if state.next_byte_offset == super::INCOMPLETE_LEGACY_PROJECTION_BYTE_OFFSET as u64 =>
        {
            PaddingCheckpoint::Unavailable
        }
        Ok(Some(state)) if !state.lineage_complete => {
            PaddingCheckpoint::Incomplete(state.next_byte_offset)
        }
        Ok(Some(state)) => PaddingCheckpoint::Complete(HistoryPosition {
            thread_id: rollout_id,
            end_byte_offset: state.next_byte_offset,
            end_ordinal_exclusive: state.next_ordinal,
        }),
    }
}

/// The selected file and preceding physical segment for a reference-backed scan.
#[derive(Clone)]
struct ReferenceSourceGuard {
    identity: FileIdentity,
    predecessor: Option<RolloutLineageSegment>,
}

fn supported_owner_order(graph: &DiscoveredLineage) -> bool {
    let mut seen = HashSet::new();
    let mut previous = None;
    for segment in graph.lineage.segments() {
        let owner = segment.thread_id();
        if previous != Some(owner) && !seen.insert(owner) {
            return false;
        }
        previous = Some(owner);
    }
    true
}

/// Revalidates an existing native predecessor scan without constructing a new scan.
pub(in crate::local) async fn has_current_cached_native_lineage(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
) -> bool {
    current_cached_native_lineage(store, id, root_rollout_id, root_path)
        .await
        .is_some()
        || current_overflow_cutoffs(store, id, root_rollout_id, root_path).await
}

async fn current_cached_native_lineage(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
) -> Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)> {
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&id) && scans.len() >= MAX_CACHED_THREADS {
            let idle = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id));
            if let Some(id) = idle {
                scans.remove(&id);
            } else {
                return None;
            }
        }
        scans
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut cached = slot.lock().await;
    if cached.is_none() {
        *cached = persistent_scan::load(store, id, root_rollout_id).await;
    }
    let Some(scan) = cached.as_ref() else {
        return None;
    };
    if scan.attached || scan.subagent {
        return None;
    }
    let Ok(Some(graph)) = discover_cached(store, id, scan).await else {
        return None;
    };
    if graph.attached
        || graph.subagent
        || graph.reference_backed
        || graph.lineage.root_rollout_id() != root_rollout_id
        || graph.lineage.leaf_path() != root_path
        || !supported_owner_order(&graph)
        || !identities_unchanged(&graph).await
    {
        return None;
    }
    Some((graph, scan.clone()))
}

/// Prepares an existing persistent row only while its in-memory source scan remains current.
pub(super) async fn scan_for_projection_swap(
    store: &LocalThreadStore,
    root_rollout_id: ThreadId,
) -> Option<persistent_scan::ProjectionSwapScan> {
    let slots = {
        let scans = store.uncertified_item_scans.lock().await;
        scans
            .iter()
            .map(|(id, slot)| (*id, slot.clone()))
            .collect::<Vec<_>>()
    };
    for (id, slot) in slots {
        let scan = {
            let Ok(cached) = slot.try_lock() else {
                continue;
            };
            let Some(scan) = cached.as_ref() else {
                continue;
            };
            if scan.attached
                || scan.subagent
                || scan.reference_backed
                || scan.root.rollout_id() != root_rollout_id
            {
                continue;
            }
            scan.clone()
        };
        if !persistent_scan::has_candidate_row(store, id, root_rollout_id).await {
            continue;
        }
        #[cfg(test)]
        pause_swap_preparation(id).await;
        let Some(graph) = projection_swap_graph(store, id, root_rollout_id, &scan).await else {
            continue;
        };
        let Some(root_identity) = graph.identities.last().cloned() else {
            continue;
        };
        let Some(candidate) = persistent_scan::encode_for_projection_swap(
            id,
            root_rollout_id,
            root_identity.clone(),
            scan.clone(),
        )
        .await
        else {
            continue;
        };
        let Some(current_graph) = projection_swap_graph(store, id, root_rollout_id, &scan).await
        else {
            continue;
        };
        let Ok(cached) = slot.try_lock() else {
            continue;
        };
        if cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&scan, current))
            && current_graph.identities.last() == Some(&root_identity)
        {
            return Some(candidate);
        }
    }
    None
}

async fn projection_swap_scan_is_current(
    store: &LocalThreadStore,
    candidate: &persistent_scan::ProjectionSwapScan,
) -> bool {
    #[cfg(test)]
    pause_swap_discovery(candidate.thread_id).await;
    let slot = {
        let scans = store.uncertified_item_scans.lock().await;
        scans.get(&candidate.thread_id).cloned()
    };
    let Some(slot) = slot else {
        return false;
    };
    let same = slot.try_lock().ok().is_some_and(|cached| {
        cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &candidate.scan))
    });
    if !same {
        return false;
    }
    projection_swap_graph(
        store,
        candidate.thread_id,
        candidate.root_rollout_id,
        &candidate.scan,
    )
    .await
    .is_some_and(|graph| graph.identities.last() == Some(&candidate.root_identity))
}

pub(super) async fn restore_projection_swap_scan(
    store: &LocalThreadStore,
    candidate: persistent_scan::ProjectionSwapScan,
    rowid: i64,
) {
    if !projection_swap_scan_is_current(store, &candidate).await {
        return;
    }
    let inserted = candidate.restore_after_commit(store, rowid).await;
    if inserted && !projection_swap_scan_is_current(store, &candidate).await {
        candidate.remove_after_restore(store, rowid).await;
    }
}

async fn projection_swap_graph(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    scan: &UncertifiedItemScan,
) -> Option<DiscoveredLineage> {
    let graph = discover_cached(store, id, scan).await.ok()??;
    if graph.attached
        || graph.subagent
        || graph.reference_backed
        || graph.lineage.root_rollout_id() != root_rollout_id
        || graph.lineage.leaf_path() != scan.root.rollout_path()
        || !supported_owner_order(&graph)
        || !identities_unchanged(&graph).await
        || ensure_sources_have_no_pending_migration(store, id, &graph)
            .await
            .is_err()
    {
        return None;
    }
    Some(graph)
}

/// The predecessor scan reached every sealed cutoff but retained no item index.
/// A different selection or a change to any file requires a new scan.
pub(in crate::local) struct VerifiedCutoffs {
    pub(in crate::local) owner: ThreadId,
    graph: DiscoveredLineage,
    /// Detect sibling replacements and changes to filename selection.
    paths: Option<codex_rollout::RolloutPathSnapshot>,
}

impl VerifiedCutoffs {
    async fn current_graph(
        &self,
        store: &LocalThreadStore,
        id: ThreadId,
    ) -> Option<DiscoveredLineage> {
        if self.owner != id {
            return None;
        }
        // A directory snapshot proves filename selection, not file content.
        // Recheck every physical identity, including the mutable root. If
        // directories changed, resolve the complete selection again.
        if let Some(paths) = &self.paths {
            let (root, ancestors) = self.graph.lineage.segments().split_last()?;
            let mut walk = HistoryPageWalk::new(store, id).await.ok()?;
            if matches!(walk.next_older_deferred().await.ok()?, WalkStep::Segment)
                && !walk.complete()
                && walk.current() == root
                && ancestors.iter().all(|segment| {
                    paths
                        .get(&segment.rollout_id())
                        .is_some_and(|path| path == segment.rollout_path())
                })
                && identities_unchanged(&self.graph).await
                && walk.selected_is_current().await.ok()?
                && paths.is_current().await
            {
                return Some(self.graph.clone());
            }
        }
        let current = discover(store, id).await.ok()??;
        (!current.attached
            && !current.subagent
            && !current.reference_backed
            && current.identities == self.graph.identities
            && current
                .lineage
                .same_projection_selection(&self.graph.lineage))
        .then_some(current)
    }
}

async fn current_overflow_cutoffs(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
) -> bool {
    let Some(cutoffs) = store.overflow_cutoffs.lock().await.clone() else {
        return false;
    };
    if cutoffs.graph.lineage.root_rollout_id() != root_rollout_id
        || cutoffs.graph.lineage.leaf_path() != root_path
    {
        return false;
    }
    let Some(graph) = cutoffs.current_graph(store, id).await else {
        return false;
    };
    ensure_sources_have_no_pending_migration(store, id, &graph)
        .await
        .is_ok()
        && identities_unchanged(&graph).await
}

/// Finish the same verification a cursor would need before resume can
/// append settings. Otherwise that append can invalidate a concurrent
/// page's staged comparison and force another full replay.
pub(in crate::local) async fn verify_overflow_before_resume(
    store: &LocalThreadStore,
    id: ThreadId,
    cutoffs: &crate::local::PageIndexSlot,
) -> ThreadStoreResult<()> {
    let Some(cutoffs) = cutoffs else {
        return Ok(());
    };
    if let Some(graph) = cutoffs.current_graph(store, id).await {
        ensure_sources_have_no_pending_migration(store, id, &graph).await?;
        if identities_unchanged(&graph).await {
            // Noncanonical sources remain on the source-backed reader.
            Box::pin(super::super::projection_rebuild::certify_large_history(
                store, id,
            ))
            .await?;
        }
    }
    Ok(())
}

/// Both outcomes establish native migration eligibility. Only a complete
/// index may enter the item scan cache or be saved across restarts.
enum NativeScan {
    Indexed(Arc<UncertifiedItemScan>),
    Cutoffs(Arc<VerifiedCutoffs>),
}

/// An unpublished source scan and the identities its migration reservation must cover.
pub(in crate::local) struct PreparedNativeLineageScan {
    scan: NativeScan,
    pub(in crate::local) ids: Vec<ThreadId>,
    pub(in crate::local) paths: Vec<PathBuf>,
}

fn native_lineage_ids(graph: &DiscoveredLineage) -> Vec<ThreadId> {
    let mut ids = graph
        .lineage
        .segments()
        .iter()
        .flat_map(|segment| [segment.thread_id(), segment.rollout_id()])
        .collect::<Vec<_>>();
    ids.sort_unstable_by_key(ThreadId::to_string);
    ids.dedup();
    ids
}

fn native_lineage_paths(graph: &DiscoveredLineage) -> Vec<PathBuf> {
    graph
        .lineage
        .segments()
        .iter()
        .map(|segment| segment.rollout_path().to_path_buf())
        .collect()
}

async fn ensure_sources_have_no_pending_migration(
    store: &LocalThreadStore,
    id: ThreadId,
    graph: &DiscoveredLineage,
) -> ThreadStoreResult<()> {
    crate::local::rollout_migration::ensure_no_pending_history_migration(
        store,
        id,
        &native_lineage_paths(graph),
    )
    .await
}

/// Revalidates the source scan and the exact dependency IDs covered by its reservation.
pub(in crate::local) async fn prepared_native_lineage_is_current(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
    prepared: &PreparedNativeLineageScan,
) -> bool {
    let graph = match &prepared.scan {
        NativeScan::Indexed(scan) => discover_cached(store, id, scan).await.ok().flatten(),
        NativeScan::Cutoffs(cutoffs) => cutoffs.current_graph(store, id).await,
    };
    let Some(graph) = graph else {
        return false;
    };
    !graph.attached
        && !graph.subagent
        && !graph.reference_backed
        && graph.lineage.root_rollout_id() == root_rollout_id
        && graph.lineage.leaf_path() == root_path
        && supported_owner_order(&graph)
        && native_lineage_ids(&graph) == prepared.ids
        && native_lineage_paths(&graph) == prepared.paths
        && identities_unchanged(&graph).await
}

/// Builds the index a source-backed history page will need, without publishing it yet.
pub(in crate::local) async fn prepare_native_lineage_scan(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
    single_owner_miss: bool,
) -> Option<PreparedNativeLineageScan> {
    let (graph, scan) = if let Some(existing) =
        current_cached_native_lineage(store, id, root_rollout_id, root_path).await
    {
        // Another page may have published a valid scan since the initial check.
        if single_owner_miss {
            return None;
        }
        (existing.0, NativeScan::Indexed(existing.1))
    } else {
        let graph = discover(store, id).await.ok()??;
        // A page may read a RolloutReference directly, but that does not make the
        // referenced history native or exempt it from automatic migration.
        if graph.reference_backed
            || (single_owner_miss
                && graph
                    .lineage
                    .segments()
                    .iter()
                    .any(|segment| segment.thread_id() != id))
        {
            return None;
        }
        match scan_predecessors(&graph, None, single_owner_miss, None)
            .await
            .ok()??
        {
            PredecessorIndex::Complete(scan) => {
                let current = discover_cached_after_scan(store, id, &scan, &graph)
                    .await
                    .ok()??;
                (current, NativeScan::Indexed(Arc::from(scan)))
            }
            // scan_predecessors checks every cutoff and file identity before
            // reporting the aggregate anchor limit. Never reuse a partial scan.
            PredecessorIndex::Overflow if single_owner_miss => {
                let ids = graph
                    .lineage
                    .segments()
                    .iter()
                    .map(RolloutLineageSegment::rollout_id)
                    .collect();
                let paths = codex_rollout::snapshot_rollout_paths_by_rollout_id(
                    &store.config.codex_home,
                    &ids,
                )
                .await
                .ok()
                .flatten();
                let cutoffs = VerifiedCutoffs {
                    owner: id,
                    graph: graph.clone(),
                    paths,
                };
                (graph, NativeScan::Cutoffs(Arc::new(cutoffs)))
            }
            PredecessorIndex::Overflow => return None,
        }
    };
    if graph.attached
        || graph.subagent
        || graph.lineage.root_rollout_id() != root_rollout_id
        || graph.lineage.leaf_path() != root_path
        || !supported_owner_order(&graph)
        || !identities_unchanged(&graph).await
    {
        return None;
    }
    let ids = native_lineage_ids(&graph);
    let paths = native_lineage_paths(&graph);
    Some(PreparedNativeLineageScan { scan, ids, paths })
}

/// Publishes a prepared scan only after its owners and physical rollouts are reserved.
pub(in crate::local) async fn publish_native_lineage_scan(
    store: &LocalThreadStore,
    id: ThreadId,
    root_rollout_id: ThreadId,
    root_path: &Path,
    prepared: PreparedNativeLineageScan,
    index: Option<&mut crate::local::PageIndexSlot>,
) -> ThreadStoreResult<bool> {
    crate::local::rollout_migration::ensure_no_pending_history_migration(
        store,
        id,
        &prepared.paths,
    )
    .await?;
    if !prepared_native_lineage_is_current(store, id, root_rollout_id, root_path, &prepared).await {
        return Ok(false);
    }
    let Ok(Some(projection)) = super::projection_state(store, root_rollout_id).await else {
        return Ok(false);
    };
    if !projection.lineage_complete
        || !tokio::fs::metadata(root_path)
            .await
            .is_ok_and(|metadata| metadata.len() == projection.next_byte_offset)
    {
        return Ok(false);
    }
    #[cfg(test)]
    pause_native_publication(id).await;
    let unchanged = |current: super::RolloutProjectionState| {
        current.lineage_complete
            && current.next_byte_offset == projection.next_byte_offset
            && current.next_ordinal == projection.next_ordinal
    };
    let scan = match &prepared.scan {
        NativeScan::Indexed(scan) => scan,
        NativeScan::Cutoffs(cutoffs) => {
            crate::local::rollout_migration::ensure_no_pending_history_migration(
                store,
                id,
                &prepared.paths,
            )
            .await?;
            if !prepared_native_lineage_is_current(store, id, root_rollout_id, root_path, &prepared)
                .await
                || !super::projection_state(store, root_rollout_id)
                    .await?
                    .is_some_and(unchanged)
            {
                return Ok(false);
            }
            if let Some(index) = index {
                *index = Some(cutoffs.clone());
            }
            *store.overflow_cutoffs.lock().await = Some(cutoffs.clone());
            return Ok(true);
        }
    };
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&id) && scans.len() >= MAX_CACHED_THREADS {
            let Some(idle) = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id))
            else {
                return Ok(false);
            };
            scans.remove(&idle);
        }
        scans
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut cached = slot.lock().await;
    crate::local::rollout_migration::ensure_no_pending_history_migration(
        store,
        id,
        &prepared.paths,
    )
    .await?;
    if !prepared_native_lineage_is_current(store, id, root_rollout_id, root_path, &prepared).await {
        return Ok(false);
    }
    *cached = Some(scan.clone());
    drop(cached);
    persistent_scan::save(store, id, root_rollout_id, scan.clone()).await;
    #[cfg(test)]
    pause_native_postsave(id).await;
    let projection_current = super::projection_state(store, root_rollout_id)
        .await
        .ok()
        .flatten()
        .is_some_and(unchanged);
    let journals = crate::local::rollout_migration::ensure_no_pending_history_migration(
        store,
        id,
        &prepared.paths,
    )
    .await;
    if journals.is_ok()
        && projection_current
        && prepared_native_lineage_is_current(store, id, root_rollout_id, root_path, &prepared)
            .await
    {
        return Ok(true);
    }
    let mut cached = slot.lock().await;
    if cached
        .as_ref()
        .is_some_and(|cached| Arc::ptr_eq(cached, scan))
    {
        *cached = None;
    }
    drop(cached);
    if !persistent_scan::remove_if_matching(store, id, root_rollout_id, scan.clone()).await {
        return Err(ThreadStoreError::Internal {
            message: "failed to remove a stale prepared history scan".to_string(),
        });
    }
    journals?;
    Ok(false)
}

/// Shares one validated predecessor index across the requests for a logical thread.
pub(super) async fn indexed_sources(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)>> {
    let mut walk = HistoryPageWalk::new(store, id).await?;
    if !matches!(walk.next_older_deferred().await?, WalkStep::Segment) {
        if selected_has_subagent_boundary(store, id).await? {
            return indexed_subagent_sources(store, id).await.map(Some);
        }
        return indexed_attached_sources(store, id).await;
    }
    if walk.complete() {
        return Ok(None);
    }
    let root_rollout_id = walk.root_rollout_id();
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&id) && scans.len() >= MAX_CACHED_THREADS {
            let idle = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id));
            if let Some(id) = idle {
                scans.remove(&id);
            } else {
                drop(scans);
                return index_uncached_sources(store, id).await;
            }
        }
        scans
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut cached = slot.lock().await;
    if cached.is_none() {
        *cached = persistent_scan::load(store, id, root_rollout_id).await;
    }
    if let Some(scan) = cached.as_ref()
        && let Some(graph) = discover_cached(store, id, scan).await?
    {
        if !supported_owner_order(&graph) {
            return Ok(None);
        }
        ensure_sources_have_no_pending_migration(store, id, &graph).await?;
        return Ok(Some((graph, scan.clone())));
    }
    if let Some(previous) = cached.as_ref()
        && let Some((graph, scan)) = extend_rotated_scan(store, id, &mut walk, previous).await?
    {
        ensure_sources_have_no_pending_migration(store, id, &graph).await?;
        *cached = Some(scan.clone());
        drop(cached);
        if !graph.reference_backed {
            persistent_scan::save(store, id, graph.lineage.root_rollout_id(), scan.clone()).await;
        }
        return Ok(Some((graph, scan)));
    }
    let Some(graph) = discover(store, id).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not resolve rotated history sources".to_string(),
        });
    };
    let Some(scan) = scan_ancestors(&graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not verify rotated history sources".to_string(),
        });
    };
    let scan = Arc::new(scan);
    let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "rotated history sources changed while indexing".to_string(),
        });
    };
    if !supported_owner_order(&current) {
        return Ok(None);
    }
    ensure_sources_have_no_pending_migration(store, id, &current).await?;
    // The predecessor index remains reusable if only the mutable root changes.
    *cached = Some(scan.clone());
    drop(cached);
    if !current.reference_backed {
        persistent_scan::save(store, id, root_rollout_id, scan.clone()).await;
    }
    Ok(Some((current, scan)))
}

async fn indexed_subagent_sources(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<(DiscoveredLineage, Arc<UncertifiedItemScan>)> {
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&id) && scans.len() >= MAX_CACHED_THREADS {
            let idle = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id));
            if let Some(id) = idle {
                scans.remove(&id);
            } else {
                drop(scans);
                return index_subagent_uncached(store, id).await;
            }
        }
        scans
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut cached = slot.lock().await;
    if let Some(scan) = cached.as_ref()
        && scan.subagent
        && let Some(graph) = discover_cached(store, id, scan).await?
    {
        ensure_sources_have_no_pending_migration(store, id, &graph).await?;
        return Ok((graph, scan.clone()));
    }
    let (graph, scan) = index_subagent_uncached(store, id).await?;
    *cached = Some(scan.clone());
    Ok((graph, scan))
}

async fn index_subagent_uncached(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<(DiscoveredLineage, Arc<UncertifiedItemScan>)> {
    let Some(graph) = discover_subagent(store, id).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "selected subagent rollout changed".to_string(),
        });
    };
    let Some(scan) = scan_ancestors(&graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not verify subagent history sources".to_string(),
        });
    };
    let scan = Arc::new(scan);
    let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "subagent history sources changed while indexing".to_string(),
        });
    };
    ensure_sources_have_no_pending_migration(store, id, &current).await?;
    Ok((current, scan))
}

/// Extends an in-memory predecessor scan when the selected root rotated within the same thread.
async fn extend_rotated_scan(
    store: &LocalThreadStore,
    id: ThreadId,
    walk: &mut HistoryPageWalk<'_>,
    cached: &UncertifiedItemScan,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)>> {
    if cached.attached
        || cached.subagent
        || cached.reference_backed
        || cached.root.thread_id() != id
    {
        return Ok(None);
    }
    let same_rollout_id = walk.root_rollout_id() == cached.root.rollout_id();
    let mut segment_ids = HashSet::new();
    let former_segment_id = if same_rollout_id {
        if walk.root_path() != cached.root.rollout_path() {
            return Ok(None);
        }
        let (Some(former), Some(current)) = (cached.root.segment_id, walk.current().segment_id)
        else {
            return Ok(None);
        };
        if former == current {
            return Ok(None);
        }
        for segment in &cached.ancestors {
            if let Some(segment_id) = segment.segment_id
                && (!segment_ids.insert(segment_id) || segment_id == former)
            {
                return Ok(None);
            }
        }
        if !segment_ids.insert(current) {
            return Ok(None);
        }
        Some(former)
    } else {
        None
    };
    let Some(expected_base) = cached_predecessor_position(cached) else {
        return Ok(None);
    };
    for _ in 0..MAX_ROTATION_EXTENSION_SEGMENTS {
        if !matches!(walk.next_older_deferred().await?, WalkStep::Segment) {
            return Ok(None);
        }
        let segment = walk.current();
        if segment.thread_id() != id {
            return Ok(None);
        }
        let matches_former = if same_rollout_id {
            if let Some(segment_id) = segment.segment_id {
                if !segment_ids.insert(segment_id) {
                    return Ok(None);
                }
                Some(segment_id) == former_segment_id
            } else {
                false
            }
        } else {
            segment.rollout_id() == cached.root.rollout_id()
        };
        if !matches_former {
            continue;
        }
        if same_rollout_id && segment.rollout_id() == cached.root.rollout_id() {
            return Ok(None);
        }
        // The former root is rescanned at the new child's exact cutoff. Its physical copy and
        // length may have changed after rotation, but its metadata and inherited cutoff must not.
        let mut normalized = segment.clone();
        normalized.rollout_id = cached.root.rollout_id;
        normalized.rollout_path = cached.root.rollout_path.clone();
        normalized.end_ordinal_exclusive = cached.root.end_ordinal_exclusive;
        normalized.jsonl_end_byte_offset = cached.root.jsonl_end_byte_offset;
        normalized.end_byte_offset = cached.root.end_byte_offset;
        normalized.byte_boundary_recorded = cached.root.byte_boundary_recorded;
        normalized.physical_size = cached.root.physical_size;
        if normalized != cached.root || walk.next_history_position() != expected_base {
            return Ok(None);
        }
        let partial = walk.snapshot();
        let mut segments = cached.ancestors.clone();
        segments.extend_from_slice(partial.segments());
        let mut identities = cached.identities.clone();
        identities.extend(walk.deferred_identities().iter().rev().cloned());
        let graph = DiscoveredLineage {
            attached: false,
            subagent: false,
            subagent_root: None,
            reference_backed: false,
            lineage: RolloutLineage::from_segments(
                id,
                walk.root_rollout_id(),
                walk.root_path().to_path_buf(),
                segments,
            ),
            identities,
        };
        if !supported_owner_order(&graph) {
            return Ok(None);
        }
        let Some(scan) =
            scan_ancestors_with_prefix(&graph, Some(cached), /*require_sealed_cutoffs*/ false)
                .await?
        else {
            return Ok(None);
        };
        let scan = Arc::new(scan);
        let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
            return Ok(None);
        };
        return Ok(Some((current, scan)));
    }
    Ok(None)
}

/// The history-base cutoff that connects the cached root to its predecessor scan.
fn cached_predecessor_position(cached: &UncertifiedItemScan) -> Option<Option<HistoryPosition>> {
    match cached.ancestors.last() {
        Some(segment) => {
            let (ordinal, offset) = segment.end_ordinal().zip(segment.jsonl_end_byte_offset())?;
            Some(Some(HistoryPosition {
                thread_id: segment.rollout_id(),
                end_ordinal_exclusive: ordinal,
                end_byte_offset: offset,
            }))
        }
        None => Some(None),
    }
}

async fn indexed_attached_sources(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)>> {
    let Some(graph) = discover_attached(store, id).await? else {
        return Ok(None);
    };
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&id) && scans.len() >= MAX_CACHED_THREADS {
            let idle = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id));
            if let Some(id) = idle {
                scans.remove(&id);
            } else {
                drop(scans);
                return index_attached_uncached(store, id, graph).await;
            }
        }
        scans
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let mut cached = slot.lock().await;
    if let Some(scan) = cached.as_ref()
        && scan.attached
        && let Some(current) = discover_cached(store, id, scan).await?
    {
        ensure_sources_have_no_pending_migration(store, id, &current).await?;
        return Ok(Some((current, scan.clone())));
    }
    let Some(scan) = scan_ancestors(&graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not verify attached history sources".to_string(),
        });
    };
    let scan = Arc::new(scan);
    let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "attached history sources changed while indexing".to_string(),
        });
    };
    ensure_sources_have_no_pending_migration(store, id, &current).await?;
    *cached = Some(scan.clone());
    Ok(Some((current, scan)))
}

async fn index_attached_uncached(
    store: &LocalThreadStore,
    id: ThreadId,
    graph: DiscoveredLineage,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)>> {
    let Some(scan) = scan_ancestors(&graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not verify attached history sources".to_string(),
        });
    };
    let scan = Arc::new(scan);
    let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "attached history sources changed while indexing".to_string(),
        });
    };
    ensure_sources_have_no_pending_migration(store, id, &current).await?;
    Ok(Some((current, scan)))
}

async fn index_uncached_sources(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>)>> {
    let Some(graph) = discover(store, id).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not resolve rotated history sources".to_string(),
        });
    };
    let Some(scan) = scan_ancestors(&graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "could not verify rotated history sources".to_string(),
        });
    };
    let scan = Arc::new(scan);
    let Some(current) = discover_cached_after_scan(store, id, &scan, &graph).await? else {
        return Err(ThreadStoreError::Conflict {
            message: "rotated history sources changed while indexing".to_string(),
        });
    };
    if !supported_owner_order(&current) {
        return Ok(None);
    }
    ensure_sources_have_no_pending_migration(store, id, &current).await?;
    if !current.reference_backed {
        persistent_scan::save(store, id, current.lineage.root_rollout_id(), scan.clone()).await;
    }
    Ok(Some((current, scan)))
}

/// Rechecks an ancestor scan without rebuilding it when the root grows during discovery.
async fn discover_cached_after_scan(
    store: &LocalThreadStore,
    id: ThreadId,
    scan: &UncertifiedItemScan,
    graph: &DiscoveredLineage,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    let root = graph.lineage.segments().last().expect("lineage has a root");
    let identity = graph.identities.last().expect("root has an identity");
    for _ in 0..16 {
        if let Some(current) = discover_cached(store, id, scan).await? {
            return Ok(Some(current));
        }
        let current = leaf_identity(root.rollout_path()).await;
        if !current.as_ref().is_some_and(|current| {
            identity.same_file_with_at_least(current) && current.size() > identity.size()
        }) {
            break;
        }
    }
    Ok(None)
}

/// Rechecks selected filenames, cutoffs and physical identities after a page is assembled.
pub(super) async fn sources_still_current(
    store: &LocalThreadStore,
    id: ThreadId,
    graph: &DiscoveredLineage,
    scan: &UncertifiedItemScan,
    root_snapshot: Option<&RootSnapshot>,
) -> ThreadStoreResult<bool> {
    let Some(current) = discover_cached(store, id, scan).await? else {
        return Ok(false);
    };
    if let Some(expected) = root_snapshot.and_then(|root| root.padding_checkpoint)
        && padding_checkpoint(store, expected.thread_id, 0).await
            != PaddingCheckpoint::Complete(expected)
    {
        return Ok(false);
    }
    if current.lineage.segments() == graph.lineage.segments()
        && current.identities == graph.identities
    {
        return Ok(true);
    }
    let Some(snapshot) = root_snapshot else {
        return Ok(false);
    };
    let Some((root, ancestors)) = graph.lineage.segments().split_last() else {
        return Ok(false);
    };
    let Some((current_root, current_ancestors)) = current.lineage.segments().split_last() else {
        return Ok(false);
    };
    let Some((identity, ancestor_identities)) = graph.identities.split_last() else {
        return Ok(false);
    };
    let Some((current_identity, current_ancestor_identities)) = current.identities.split_last()
    else {
        return Ok(false);
    };
    let mut normalized_root = current_root.clone();
    normalized_root.physical_size = root.physical_size;
    normalized_root.end_byte_offset = root.end_byte_offset;
    normalized_root.jsonl_end_byte_offset = root.jsonl_end_byte_offset;
    if ancestors != current_ancestors
        || ancestor_identities != current_ancestor_identities
        || normalized_root != *root
        || snapshot.identity != *identity
        || !identity.same_file_with_at_least(current_identity)
        || current_identity.size() <= identity.size()
    {
        return Ok(false);
    }
    let path = root.rollout_path().to_path_buf();
    let snapshot = snapshot.clone();
    let expected = current_identity.clone();
    tokio::task::spawn_blocking(move || verify_root_prefix(&path, &snapshot, &expected))
        .await
        .map_err(thread_history_error)
}

/// Verifies the consumed prefix without accepting a concurrent rewrite or replacement.
fn verify_root_prefix(
    path: &std::path::Path,
    snapshot: &RootSnapshot,
    current: &FileIdentity,
) -> bool {
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let matches_identity = |file: &std::fs::File, expected: &FileIdentity| {
        file.metadata()
            .ok()
            .and_then(|meta| file_identity(&meta))
            .as_ref()
            == Some(expected)
            && snapshot
                .file
                .metadata()
                .ok()
                .and_then(|meta| file_identity(&meta))
                .as_ref()
                == Some(expected)
            && std::fs::symlink_metadata(path)
                .ok()
                .and_then(|meta| file_identity(&meta))
                .as_ref()
                == Some(expected)
    };
    // A writer may append while the prefix is hashed. Retry with a fresh identity,
    // but accept a digest only if all three identities stay exact throughout a hash.
    for _ in 0..16 {
        let Some(expected) = file.metadata().ok().and_then(|meta| file_identity(&meta)) else {
            return false;
        };
        if !current.same_file_with_at_least(&expected) {
            return false;
        }
        if !matches_identity(&file, &expected) {
            continue;
        }
        if file.rewind().is_err() {
            return false;
        }
        let mut reader = (&file).take(snapshot.identity.size());
        let mut digest = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        let mut read = 0_u64;
        loop {
            let Ok(count) = reader.read(&mut buffer) else {
                return false;
            };
            if count == 0 {
                break;
            }
            read += count as u64;
            digest.update(&buffer[..count]);
            #[cfg(test)]
            if read == count as u64 {
                pause_root_verification(path, VerifyPausePoint::AfterFirstChunk);
            }
        }
        #[cfg(test)]
        pause_root_verification(path, VerifyPausePoint::AfterHash);
        if matches_identity(&file, &expected) {
            return read == snapshot.identity.size()
                && <[u8; 32]>::from(digest.finalize()) == snapshot.digest;
        }
    }
    false
}

/// A partial anchor vector cannot establish creation order or prove an item's absence.
/// Only a verified projection can substitute for a complete source scan.
pub(super) enum PageIndex {
    Sources(Box<(DiscoveredLineage, Arc<UncertifiedItemScan>, SourceScan)>),
    Certified,
}

pub(super) async fn page_index(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<PageIndex>> {
    // The scan slot cannot stay locked during replay (migration uses it).
    // Coordinate readers separately, without holding a writer reservation
    // or retaining idle threads. Waiters must recheck the current files.
    let _guard = store.page_index_build(id).await.lock_owned().await;
    // Source-backed resume and page requests can arrive after the builder
    // exits, including on a new process. Never substitute an uncertified
    // checkpoint for a scan, even if the checkpoint points to EOF.
    let mut verified_cutoffs = false;
    if store.state_db.is_some() {
        let mut walk = HistoryPageWalk::new(store, id).await?;
        if matches!(walk.next_older_deferred().await?, WalkStep::Segment) && !walk.complete() {
            if super::certificate_is_current_for_single_owner(
                store,
                walk.root_rollout_id(),
                walk.root_path(),
                id,
            )
            .await?
            {
                return Ok(Some(PageIndex::Certified));
            }
            verified_cutoffs =
                current_overflow_cutoffs(store, id, walk.root_rollout_id(), walk.root_path()).await;
        }
    }
    let previous = store.overflow_history.lock().await.clone();
    if let Some(previous) = previous.filter(|p| p.id == id)
        && let Some(current) = discover_cached(store, id, &previous.scan).await?
        && current.identities.last() == Some(&previous.root_identity)
        && current.lineage.segments().last() == Some(&previous.scan.root)
    {
        ensure_sources_have_no_pending_migration(store, id, &current).await?;
        return Ok(Some(previous.page(current)));
    }
    if !verified_cutoffs {
        match indexed_sources_with_root(store, id).await {
            Ok(sources) => return Ok(sources.map(|s| PageIndex::Sources(Box::new(s)))),
            Err(ThreadStoreError::Internal { message }) if message == ANCHOR_LIMIT => {}
            Err(error) => return Err(error),
        }
    }
    // A sealed cutoff replaces only the scan that hit the anchor limit.
    // Verify the full projection after releasing the scan slot and migration locks.
    if Box::pin(super::super::projection_rebuild::certify_large_history(
        store, id,
    ))
    .await?
    {
        return Ok(Some(PageIndex::Certified));
    }
    // An inherited or filtered history must not acquire a single-owner
    // certificate. Re-read the selected sources into private storage.
    overflow_page_index(store, id).await.map(Some)
}

/// Unlike the predecessor-only scan, this index includes the mutable root.
/// A changed root, even a pure append, needs a new index. Never publish it
/// as a persistent scan or use it to authorize a projection replacement.
pub(in crate::local) struct OverflowHistory {
    id: ThreadId,
    scan: Arc<UncertifiedItemScan>,
    root_identity: FileIdentity,
    root_snapshot: Option<RootSnapshot>,
    turns: Vec<SourceTurnEvent>,
    first: Vec<SourceItemAnchor>,
    disk: AnchorIndex,
}

impl OverflowHistory {
    fn page(&self, graph: DiscoveredLineage) -> PageIndex {
        let root = SourceScan {
            overflow: Some(self.disk.clone()),
            anchors: self.first.clone(),
            root_snapshot: self.root_snapshot.clone(),
            turns: self.turns.clone(),
            ..Default::default()
        };
        PageIndex::Sources(Box::new((graph, self.scan.clone(), root)))
    }
}

async fn overflow_page_index(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<PageIndex> {
    let changed = || ThreadStoreError::Conflict {
        message: "rotated history changed during item index verification".into(),
    };
    let mut walk = HistoryPageWalk::new(store, id).await?;
    let graph = if matches!(walk.next_older_deferred().await?, WalkStep::Segment) {
        if walk.complete() {
            return Err(changed());
        }
        discover(store, id).await?
    } else if selected_has_subagent_boundary(store, id).await? {
        discover_subagent(store, id).await?
    } else {
        discover_attached(store, id).await?
    }
    .ok_or_else(changed)?;
    if !supported_owner_order(&graph) {
        return Err(changed());
    }
    ensure_sources_have_no_pending_migration(store, id, &graph).await?;
    let disk = AnchorIndex::new().await?;
    let scan = scan_predecessors(&graph, None, false, Some(disk.clone()))
        .await?
        .ok_or_else(changed)?
        .into_index()?;
    let root = scan_root_with_index(&graph, Some(store), Some(disk.clone()), false)
        .await?
        .ok_or_else(changed)?;
    let first = disk.finish().await?;
    if !sources_still_current(store, id, &graph, &scan, root.root_snapshot.as_ref()).await? {
        return Err(changed());
    }
    ensure_sources_have_no_pending_migration(store, id, &graph).await?;
    let snapshot = Arc::new(OverflowHistory {
        id,
        scan: Arc::new(scan),
        root_identity: graph.identities.last().ok_or_else(changed)?.clone(),
        root_snapshot: root.root_snapshot,
        turns: root.turns,
        first,
        disk,
    });
    // A previously absent checkpoint may later contradict a padded prefix.
    if !root.has_padding {
        *store.overflow_history.lock().await = Some(snapshot.clone());
    }
    Ok(snapshot.page(graph))
}

/// A predecessor can exhaust the anchor budget before the reader reaches
/// the mutable root. Check that root too, including rollback and record limits.
/// The staging reader verifies deferred cutoff coordinates while streaming.
pub(in crate::local) async fn native_replay_lineage(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<RolloutLineage>> {
    let Some(graph) = discover(store, id).await? else {
        return Ok(None);
    };
    if graph.attached || graph.subagent || graph.reference_backed {
        return Ok(None);
    }
    // Padding can support a checked source read but never a new certificate.
    match scan_root_with_index(&graph, Some(store), None, true).await? {
        Some(root) if !root.has_padding => {}
        _ => return Ok(None),
    }
    if !identities_unchanged(&graph).await {
        return Ok(None);
    }
    Ok(Some(graph.lineage))
}

/// Selects a new root snapshot if the root grew before it could be opened.
pub(super) async fn indexed_sources_with_root(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<(DiscoveredLineage, Arc<UncertifiedItemScan>, SourceScan)>> {
    for _ in 0..16 {
        let Some((graph, scan)) = indexed_sources(store, id).await? else {
            return Ok(None);
        };
        #[cfg(test)]
        {
            let pause = ROOT_SCAN_PAUSES.lock().unwrap().remove(&id);
            if let Some(pause) = pause {
                pause.entered.notify_one();
                pause.release.notified().await;
            }
        }
        let conflict = match scan_root_index(&graph, Some(store)).await {
            Ok(Some(root)) => return Ok(Some((graph, scan, root))),
            Ok(None) => None,
            Err(error @ ThreadStoreError::Conflict { .. }) => Some(error),
            Err(error) => return Err(error),
        };
        let segment = graph.lineage.segments().last().expect("lineage has a root");
        let identity = graph.identities.last().expect("root has an identity");
        let current = leaf_identity(segment.rollout_path()).await;
        if !current.as_ref().is_some_and(|current| {
            identity.same_file_with_at_least(current) && current.size() > identity.size()
        }) {
            if let Some(error) = conflict {
                return Err(error);
            }
            break;
        }
    }
    Err(ThreadStoreError::Conflict {
        message: "could not read the selected rollout".to_string(),
    })
}

/// Verify a suspect writer input before projection repair can replace evidence.
/// Do not publish an index or a projection from this preflight.
pub(in crate::local) async fn verify_active_rollout_padding(
    store: &LocalThreadStore,
    thread_id: ThreadId,
    path: &Path,
) -> ThreadStoreResult<()> {
    let conflict = || ThreadStoreError::Conflict {
        message: "cannot verify active rollout NULs; preserve both the rollout and projection"
            .into(),
    };
    let graph = discover(store, thread_id).await?.ok_or_else(conflict)?;
    let root = graph.lineage.segments().last().ok_or_else(conflict)?;
    if root.rollout_path() != path || graph.reference_backed || root.uses_fork_boundary {
        return Err(conflict());
    }
    let selected = scan_root_with_index(&graph, Some(store), None, true)
        .await?
        .ok_or_else(conflict)?;
    if selected.root_snapshot.is_none()
        || !source_identities_unchanged(graph.lineage.segments(), &graph.identities).await
    {
        return Err(conflict());
    }
    Ok(())
}

/// Reads the mutable root for turn metadata and item anchors.
pub(super) async fn scan_root_index(
    graph: &DiscoveredLineage,
    store: Option<&LocalThreadStore>,
) -> ThreadStoreResult<Option<SourceScan>> {
    scan_root_with_index(graph, store, None, false).await
}

async fn scan_root_with_index(
    graph: &DiscoveredLineage,
    store: Option<&LocalThreadStore>,
    disk: Option<AnchorIndex>,
    verification_only: bool,
) -> ThreadStoreResult<Option<SourceScan>> {
    let root = graph
        .lineage
        .segments()
        .last()
        .expect("a discovered lineage has a root")
        .clone();
    let cancelled = ScanCancellation::default();
    let stop = cancelled.0.clone();
    let require_canonical = graph.subagent;
    let identity = graph.identities.last().expect("root has an identity");
    let mut guard = (root.rollout_path().extension().and_then(|s| s.to_str()) != Some("zst")
        && root.end_ordinal().is_none()
        && root.physical_size == Some(identity.size()))
    .then(|| RootReadGuard {
        identity: identity.clone(),
        require_exact_identity: true,
        expected_digest: None,
        padding_checkpoint: PaddingCheckpoint::Absent,
    });
    if let (Some(guard), Some(store)) = (&mut guard, store)
        && !graph.attached
        && !graph.subagent
        && !graph.reference_backed
        && !root.uses_fork_boundary
        && root.history_page_start.is_none()
    {
        guard.padding_checkpoint =
            padding_checkpoint(store, root.rollout_id(), root.physical_start_ordinal).await;
    }
    let root_start = root.physical_start_ordinal;
    let rollout_id = root.rollout_id();
    match tokio::task::spawn_blocking(move || {
        scan_source_into(
            &root,
            Some(""),
            true,
            None,
            true,
            &stop,
            guard.as_ref(),
            None,
            require_canonical,
            disk.as_ref(),
        )
    })
    .await
    .map_err(thread_history_error)?
    {
        Ok(Some(mut result)) => {
            if result.anchor_limit_exceeded && !verification_only {
                return Err(ThreadStoreError::Internal {
                    message: ANCHOR_LIMIT.to_string(),
                });
            }
            if let Some((suffix, count, last)) = result.projected_padding.take() {
                let store = store.expect("only a store-backed root has a committed checkpoint");
                suffix.verify(store, root_start).await?;
                warn_verified_padding(rollout_id, count, last);
            }
            Ok(Some(result))
        }
        Ok(None) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::OutOfMemory => {
            Err(ThreadStoreError::Internal {
                message: error.to_string(),
            })
        }
        Err(error) => match scan_conflict(&error) {
            Some(error) => Err(error),
            None => Ok(None),
        },
    }
}

/// Reads only predecessor segments that contain items for the requested turns.
pub(super) async fn scan_selected_items(
    graph: &DiscoveredLineage,
    scan: &UncertifiedItemScan,
    turns: HashSet<String>,
    payloads: Arc<ItemPayloads>,
    ordinals: std::ops::RangeInclusive<u64>,
    root_snapshot: Option<&RootSnapshot>,
) -> ThreadStoreResult<Option<Vec<SourceTurnEvent>>> {
    let mut indexes = HashSet::new();
    for turn in &turns {
        if let Some(segments) = scan.turn_segments.get(turn) {
            indexes.extend(segments.iter().copied());
        }
    }
    indexes.insert(graph.lineage.segments().len() - 1);
    let cancelled = ScanCancellation::default();
    let stop = cancelled.0.clone();
    let selected = Arc::new(ItemWindow {
        turns,
        payloads,
        ordinals,
    });
    let root_index = graph.lineage.segments().len() - 1;
    let require_canonical = graph.subagent;
    let root_guard = root_snapshot.map(|snapshot| RootReadGuard {
        identity: snapshot.identity.clone(),
        require_exact_identity: false,
        expected_digest: Some(snapshot.digest),
        padding_checkpoint: snapshot
            .padding_checkpoint
            .map_or(PaddingCheckpoint::Absent, PaddingCheckpoint::Complete),
    });
    let mut jobs = futures::stream::iter(indexes)
        .map(|index| {
            let segment = graph.lineage.segments()[index].clone();
            let selected = selected.clone();
            let stop = stop.clone();
            let guard = (index == root_index).then(|| root_guard.clone()).flatten();
            let source_guard =
                (graph.reference_backed && index != root_index).then(|| ReferenceSourceGuard {
                    identity: graph.identities[index].clone(),
                    predecessor: index
                        .checked_sub(1)
                        .map(|previous| graph.lineage.segments()[previous].clone()),
                });
            async move {
                (
                    index,
                    tokio::task::spawn_blocking(move || {
                        scan_source(
                            &segment,
                            Some(""),
                            false,
                            Some(&selected),
                            false,
                            &stop,
                            guard.as_ref(),
                            source_guard.as_ref(),
                            require_canonical,
                        )
                    })
                    .await,
                )
            }
        })
        .buffer_unordered(SCAN_CONCURRENCY);
    let mut results = Vec::new();
    let mut bytes = 0usize;
    while let Some((index, result)) = jobs.next().await {
        let source = match result.map_err(thread_history_error)? {
            Ok(Some(source)) => source,
            Err(error) if error.kind() == io::ErrorKind::OutOfMemory => {
                return Err(ThreadStoreError::Internal {
                    message: error.to_string(),
                });
            }
            _ => return Ok(None),
        };
        bytes = bytes.saturating_add(source.summary_bytes);
        check_summary_source_size(bytes).map_err(thread_history_error)?;
        results.push((index, source.turns));
    }
    results.sort_by_key(|(index, _)| *index);
    Ok(Some(
        results.into_iter().flat_map(|(_, events)| events).collect(),
    ))
}

/// Verify a page against the selected lineage, or prove a root-only turn.
pub(in crate::local) async fn try_list_uncertified_turn_items(
    store: &LocalThreadStore,
    params: &ListItemsParams,
) -> ThreadStoreResult<Option<ItemPage>> {
    if params.item_ids.is_some()
        || params.sort_key != ItemSortKey::CreatedAtOrdinal
        || params.after_updated_at_ordinal.is_some()
        || params.before_updated_at_ordinal.is_some()
        || params.page_size == 0
        || params.page_size >= MAX_ROOT_ITEMS
    {
        return Ok(None);
    }
    super::read::validate_thread_for_paginated_reads(
        store,
        params.thread_id,
        params.include_archived,
        "list_items",
    )
    .await?;
    let page = super::read::source_backed_items(store, params).await;
    // The root shortcut below cannot locate an anchor in a predecessor or
    // establish that a missing ID is outside the selected turn.
    if matches!(params.position, Some(ListItemsPosition::ItemAnchor { .. })) {
        return page;
    }
    match page {
        Ok(Some(page)) => return Ok(Some(page)),
        Ok(None) | Err(ThreadStoreError::InvalidRequest { .. }) => {}
        Err(error) => return Err(error),
    }
    let Some(turn_id) = params.turn_id.as_deref().filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    // This lookup only avoids scanning for an ineligible request. It is not an absence proof.
    let mut selected = HistoryPageWalk::new(store, params.thread_id).await?;
    if selected.root_path().extension().and_then(|s| s.to_str()) != Some("jsonl") {
        return Ok(None);
    }
    let pool = store.thread_history_db().await?;
    let has_row = sqlx::query_scalar::<_, i64>(
        "SELECT EXISTS(SELECT 1 FROM thread_items WHERE thread_id = ? AND turn_id = ?)",
    )
    .bind(selected.root_rollout_id().to_string())
    .bind(turn_id)
    .fetch_one(pool)
    .await
    .map_err(thread_history_error)?;
    if has_row == 0 {
        return Ok(None);
    }
    if !matches!(selected.next_older_deferred().await?, WalkStep::Segment) {
        return Ok(None);
    }
    let initial_root = selected.current().clone();
    if let Some(ListItemsPosition::Cursor(cursor)) = params.position.as_ref() {
        let Ok(Some(cursor)) = parse_cursor(
            Some(cursor),
            params.thread_id,
            selected.root_rollout_id(),
            CursorScope::ItemsByCreatedAtOrdinal,
        ) else {
            return Ok(None);
        };
        if cursor.rollout_ordinal < initial_root.start_ordinal() {
            return Ok(None);
        }
    }
    let initial_identity = selected.deferred_identities()[0].clone();
    let cancelled = ScanCancellation::default();
    let initial_items = scan_root(initial_root.clone(), turn_id.to_owned(), &cancelled).await?;
    let Some(initial_items) = initial_items.filter(|scan| !scan.items.is_empty()) else {
        return Ok(None);
    };
    let slot = {
        let mut scans = store.uncertified_item_scans.lock().await;
        if !scans.contains_key(&params.thread_id) && scans.len() >= MAX_CACHED_THREADS {
            let idle = scans
                .iter()
                .find_map(|(id, scan)| (Arc::strong_count(scan) == 1).then_some(*id));
            if let Some(id) = idle {
                scans.remove(&id);
            } else {
                return Ok(None);
            }
        }
        scans
            .entry(params.thread_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone()
    };
    let (graph, cached) = {
        // This lock coordinates only source scans; it never holds a rollout or SQLite writer lock.
        let mut cached = slot.lock().await;
        let current = if let Some(scan) = cached.as_ref() {
            discover_cached(store, params.thread_id, scan).await?
        } else {
            None
        };
        if let Some(graph) = current {
            (graph, cached.clone())
        } else if let Some(previous) = cached.as_ref()
            && let Some((graph, scan)) =
                extend_rotated_scan(store, params.thread_id, &mut selected, previous).await?
        {
            *cached = Some(scan.clone());
            (graph, Some(scan))
        } else {
            let Some(graph) = discover(store, params.thread_id).await? else {
                return Ok(None);
            };
            // This optional shortcut must not reject a page that requires the
            // full reader. A disk-backed scan is never a predecessor cache.
            *cached = match scan_ancestors(&graph).await {
                Err(ThreadStoreError::Internal { message }) if message == ANCHOR_LIMIT => {
                    return Ok(None);
                }
                other => other?.map(Arc::new),
            };
            let Some(scan) = cached.as_ref() else {
                return Ok(None);
            };
            // A concurrent append can change the mutable root while predecessors are scanned.
            let Some(current) = discover_cached(store, params.thread_id, scan).await? else {
                return Ok(None);
            };
            (current, cached.clone())
        }
    };
    let Some(cached) = cached else {
        return Ok(None);
    };
    let root = graph
        .lineage
        .segments()
        .last()
        .expect("discover requires a root");
    // The active checkpoint is in decoded bytes, so a compressed root cannot use this path.
    if root.rollout_path().extension().and_then(|s| s.to_str()) != Some("jsonl") {
        return Ok(None);
    }
    if cached.turn_ids.contains(turn_id) {
        return Ok(None);
    }
    let root_items = if root == &initial_root && graph.identities.last() == Some(&initial_identity)
    {
        initial_items
    } else {
        let Some(current) = scan_root(root.clone(), turn_id.to_owned(), &cancelled).await? else {
            return Ok(None);
        };
        current
    };
    let mut transaction = pool.begin().await.map_err(thread_history_error)?;
    let checkpoint = sqlx::query_scalar::<_, i64>(
        "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id = ?",
    )
    .bind(graph.lineage.root_rollout_id().to_string())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if checkpoint.is_none_or(|offset| {
        offset < 0 || offset == i64::MAX || Some(offset as u64) != root.physical_size
    }) {
        return Ok(None);
    }
    let rows = sqlx::query(
        "SELECT turn_id, item_id, rollout_ordinal, updated_at_ordinal, created_at_ms, \
         started_at_ms, completed_at_ms, item_json FROM thread_items \
         WHERE thread_id = ? AND turn_id = ? ORDER BY rollout_ordinal LIMIT ?",
    )
    .bind(graph.lineage.root_rollout_id().to_string())
    .bind(turn_id)
    .bind((MAX_ROOT_ITEMS + 1) as i64)
    .fetch_all(&mut *transaction)
    .await
    .map_err(thread_history_error)?;
    if rows.len() != root_items.items.len() {
        return Ok(None);
    }
    for (row, (ordinal, expected)) in rows.into_iter().zip(root_items.items) {
        if sqlx::Row::try_get::<&str, _>(&row, "item_json")?.as_bytes()
            != serde_json::to_vec(&expected.payload).map_err(thread_history_error)?
        {
            return Ok(None);
        }
        let row = stored_thread_item_row(row)?;
        if row.position.rollout_ordinal != ordinal || row.item != expected {
            return Ok(None);
        }
    }
    let root_lineage = RolloutLineage::from_segments(
        params.thread_id,
        graph.lineage.root_rollout_id(),
        graph.lineage.leaf_path().to_path_buf(),
        vec![root.clone()],
    );
    let mut page = page_item_rows_with_connection(&mut transaction, &root_lineage, params).await?;
    let Some(current) = discover_cached(store, params.thread_id, &cached).await? else {
        return Ok(None);
    };
    if current.lineage.segments() != graph.lineage.segments()
        || current.identities != graph.identities
        || !identities_unchanged(&current).await
    {
        return Ok(None);
    }
    transaction.commit().await.map_err(thread_history_error)?;
    super::images::hydrate_stored_items(
        store,
        &graph.lineage,
        page.rows.iter_mut().map(|row| &mut row.item),
        super::ImageHydration::Eager,
    )
    .await?;
    Ok(Some(ItemPage {
        items: page.rows.into_iter().map(|row| row.item).collect(),
        next_cursor: page.next_cursor,
        backwards_cursor: page.backwards_cursor,
    }))
}

async fn scan_root(
    root: RolloutLineageSegment,
    turn: String,
    cancelled: &ScanCancellation,
) -> ThreadStoreResult<Option<SourceScan>> {
    let stop = cancelled.0.clone();
    Ok(tokio::task::spawn_blocking(move || {
        scan_source(
            &root,
            Some(&turn),
            false,
            None,
            false,
            &stop,
            None,
            None,
            false,
        )
    })
    .await
    .map_err(thread_history_error)?
    .ok()
    .flatten())
}

pub(super) async fn discover(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    let mut walk = HistoryPageWalk::new(store, id).await?;
    loop {
        match walk.next_older_deferred().await? {
            WalkStep::Segment => {}
            WalkStep::End => break,
            WalkStep::FullResolution => return discover_reference_backed(store, id).await,
        }
    }
    let mut identities = walk.deferred_identities().to_vec();
    identities.reverse();
    let lineage = walk.into_lineage();
    if lineage.segments().is_empty() || lineage.segments().len() != identities.len() {
        return Ok(None);
    }
    Ok(Some(DiscoveredLineage {
        attached: false,
        subagent: false,
        subagent_root: None,
        reference_backed: false,
        lineage,
        identities,
    }))
}

// A rollout ID can name many immutable segments. Resolve each recorded segment reference again
// rather than using the native history-base filename index, which selects one path per rollout ID.
async fn discover_reference_backed(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    let Some(selected) =
        super::super::thread_rollout_resolver::resolve_current_including_archived(store, id)
            .await?
    else {
        return Ok(None);
    };
    let meta = codex_rollout::read_session_meta_line_exact(&selected.path)
        .await
        .map_err(thread_history_error)?;
    if meta.meta.attached_thread
        || meta.meta.forked_from_id.is_none()
        || !meta
            .meta
            .history_base
            .is_some_and(|base| base.thread_id != id)
    {
        return Ok(None);
    }
    let lineage = match store.resolve_rollout_lineage_for_history_page(id).await {
        Ok(lineage) => lineage,
        Err(error) if is_missing_reference_lineage_error(&error) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    if lineage.root_rollout_id() != selected.rollout_id
        || lineage.leaf_path() != selected.path.as_path()
        || lineage.segments().is_empty()
        || !lineage
            .segments()
            .iter()
            .any(|segment| segment.thread_id() != id)
        || lineage
            .segments()
            .iter()
            .any(|segment| segment.filters_items())
    {
        return Ok(None);
    }
    let mut identities = Vec::with_capacity(lineage.segments().len());
    for segment in lineage.segments() {
        let Some(identity) = leaf_identity(segment.rollout_path()).await else {
            return Ok(None);
        };
        identities.push(identity);
    }
    Ok(Some(DiscoveredLineage {
        attached: false,
        subagent: false,
        subagent_root: None,
        reference_backed: true,
        lineage,
        identities,
    }))
}

// The lineage resolver currently exposes missing source rollouts as an InvalidRequest message,
// not a typed cause. Match only its exact format so other resolver failures remain unchanged.
fn is_missing_reference_lineage_error(error: &ThreadStoreError) -> bool {
    let ThreadStoreError::InvalidRequest { message } = error else {
        return false;
    };
    message
        .strip_prefix("invalid paginated history lineage for ")
        .and_then(|value| value.strip_suffix(": missing source rollout"))
        .and_then(|value| ThreadId::from_string(value).ok())
        .is_some()
}

pub(super) async fn selected_has_subagent_boundary(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<bool> {
    let Some(selected) =
        super::super::thread_rollout_resolver::resolve_current_including_archived(store, id)
            .await?
    else {
        return Ok(false);
    };
    let meta = codex_rollout::read_session_meta_line_exact(&selected.path)
        .await
        .map_err(thread_history_error)?;
    Ok(!meta.meta.attached_thread && meta.meta.subagent_history_start_ordinal.is_some())
}

/// Verifies the child boundary and walks only native sources that can contain child records.
async fn discover_subagent(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    let Some(selected) =
        super::super::thread_rollout_resolver::resolve_current_including_archived(store, id)
            .await?
    else {
        return Ok(None);
    };
    let meta = codex_rollout::read_session_meta_line_exact(&selected.path)
        .await
        .map_err(thread_history_error)?;
    if meta.meta.attached_thread || meta.meta.subagent_history_start_ordinal.is_none() {
        return Ok(None);
    }
    let start = meta
        .meta
        .subagent_history_start_ordinal
        .expect("checked above");
    let mut walk =
        HistoryPageWalk::new_subagent(store, id, start, meta.meta.forked_from_id).await?;
    if walk.root_rollout_id() != selected.rollout_id || walk.root_path() != selected.path.as_path()
    {
        return Err(ThreadStoreError::Conflict {
            message: "selected subagent rollout changed".to_string(),
        });
    }
    loop {
        match walk.next_older().await? {
            WalkStep::Segment => {}
            WalkStep::End => break,
            WalkStep::FullResolution => {
                return Err(ThreadStoreError::Conflict {
                    message: "could not verify subagent history lineage".to_string(),
                });
            }
        }
    }
    if !walk.selected_is_current().await? {
        return Err(ThreadStoreError::Conflict {
            message: "selected subagent rollout changed".to_string(),
        });
    }
    let lineage = walk.into_lineage();
    let mut identities = Vec::with_capacity(lineage.segments().len());
    for segment in lineage.segments() {
        let Some(identity) = leaf_identity(segment.rollout_path()).await else {
            return Err(ThreadStoreError::Conflict {
                message: "subagent history source is unavailable".to_string(),
            });
        };
        identities.push(identity);
    }
    Ok(Some(DiscoveredLineage {
        attached: false,
        subagent: true,
        subagent_root: Some(SubagentRootMetadata {
            start_ordinal: start,
            parent: meta.meta.forked_from_id,
            history_base: meta.meta.history_base,
        }),
        reference_backed: false,
        lineage,
        identities,
    }))
}

async fn discover_attached(
    store: &LocalThreadStore,
    id: ThreadId,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    let Some(selected) =
        super::super::thread_rollout_resolver::resolve_current_including_archived(store, id)
            .await?
    else {
        return Ok(None);
    };
    let meta = codex_rollout::read_session_meta_line_exact(&selected.path)
        .await
        .map_err(thread_history_error)?;
    if !meta.meta.attached_thread {
        return Ok(None);
    }
    let lineage = store.resolve_rollout_lineage_for_history_page(id).await?;
    if lineage.root_rollout_id() != selected.rollout_id
        || lineage.leaf_path() != selected.path.as_path()
        || lineage.segments().is_empty()
        || lineage
            .segments()
            .iter()
            .any(|segment| segment.thread_id() != id || segment.filters_items())
    {
        return Err(ThreadStoreError::Conflict {
            message: "unsupported attached history lineage".to_string(),
        });
    }
    let mut identities = Vec::with_capacity(lineage.segments().len());
    for segment in lineage.segments() {
        let Some(identity) = leaf_identity(segment.rollout_path()).await else {
            return Err(ThreadStoreError::Conflict {
                message: "attached history source is unavailable".to_string(),
            });
        };
        identities.push(identity);
    }
    Ok(Some(DiscoveredLineage {
        attached: true,
        subagent: false,
        subagent_root: None,
        reference_backed: false,
        lineage,
        identities,
    }))
}

/// Rechecks the selected root, filename index, and every cached physical identity.
pub(super) async fn discover_cached(
    store: &LocalThreadStore,
    id: ThreadId,
    cached: &UncertifiedItemScan,
) -> ThreadStoreResult<Option<DiscoveredLineage>> {
    if cached.reference_backed {
        #[cfg(test)]
        pause_index_validation(id).await;
        let Some(current) = discover_reference_backed(store, id).await? else {
            return Ok(None);
        };
        let Some((root, ancestors)) = current.lineage.segments().split_last() else {
            return Ok(None);
        };
        if root != &cached.root
            || ancestors != cached.ancestors
            || current.identities[..current.identities.len() - 1] != cached.identities
        {
            return Ok(None);
        }
        return Ok(Some(current));
    }
    if cached.attached {
        let Some(current) = discover_attached(store, id).await? else {
            return Ok(None);
        };
        let Some((root, ancestors)) = current.lineage.segments().split_last() else {
            return Ok(None);
        };
        let mut normalized = root.clone();
        normalized.physical_size = cached.root.physical_size;
        normalized.end_byte_offset = cached.root.end_byte_offset;
        normalized.jsonl_end_byte_offset = cached.root.jsonl_end_byte_offset;
        if normalized != cached.root
            || ancestors != cached.ancestors
            || current.identities[..current.identities.len() - 1] != cached.identities
        {
            return Ok(None);
        }
        return Ok(Some(current));
    }
    let walk = HistoryPageWalk::new(store, id).await?;
    if walk.root_rollout_id() != cached.root.rollout_id()
        || walk.root_path() != cached.root.rollout_path()
    {
        return Ok(None);
    }
    let expected_base = if cached.subagent {
        let Some(metadata) = cached.subagent_root.as_ref() else {
            return Ok(None);
        };
        metadata.history_base
    } else {
        let Some(base) = cached_predecessor_position(cached) else {
            return Ok(None);
        };
        base
    };
    let path_snapshot = if cached.subagent && cached.ancestors.is_empty() {
        None
    } else {
        let mut snapshot = cached.path_snapshot.lock().await;
        if let Some(current) = snapshot.as_ref()
            && current.is_current().await
        {
            Some(current.clone())
        } else {
            let ids = cached
                .ancestors
                .iter()
                .map(RolloutLineageSegment::rollout_id)
                .collect();
            let current = match codex_rollout::snapshot_rollout_paths_by_rollout_id(
                &store.config.codex_home,
                &ids,
            )
            .await
            {
                Ok(current) => current,
                // An unrelated directory entry can invalidate the optimization.
                Err(error) if error.kind() == io::ErrorKind::Interrupted => None,
                Err(_) => return Ok(None),
            };
            *snapshot = current.map(Arc::new);
            snapshot.clone()
        }
    };
    if let Some(snapshot) = &path_snapshot {
        if cached.ancestors.iter().any(|segment| {
            snapshot
                .get(&segment.rollout_id())
                .is_none_or(|path| path != segment.rollout_path())
        }) {
            return Ok(None);
        }
    } else if (!cached.subagent || !cached.ancestors.is_empty())
        && !predecessor_paths_match(store, cached).await
    {
        return Ok(None);
    }
    if !source_identities_unchanged(&cached.ancestors, &cached.identities).await
        || !walk.selected_is_current().await?
    {
        return Ok(None);
    }
    #[cfg(test)]
    pause_index_validation(id).await;
    // Capture the mutable root after the potentially slow predecessor checks.
    for _ in 0..4 {
        let Some(identity) = leaf_identity(walk.root_path()).await else {
            return Ok(None);
        };
        #[cfg(test)]
        pause_root_identity(id).await;
        let head = if let Some(head) =
            read_cached_compacted_head(walk.root_path(), cached.root.physical_size).await?
        {
            head
        } else {
            let Ok(head) = read_native_rollout_head(walk.root_path()).await else {
                return Ok(None);
            };
            head
        };
        if leaf_identity(walk.root_path()).await.as_ref() != Some(&identity) {
            continue;
        }
        let meta = &head.session_meta.meta;
        let valid_child = if cached.subagent {
            cached.subagent_root.as_ref().is_some_and(|expected| {
                meta.subagent_history_start_ordinal == Some(expected.start_ordinal)
                    && meta.forked_from_id == expected.parent
            })
        } else {
            meta.subagent_history_start_ordinal.is_none()
        };
        if meta.id != id
            || meta.history_mode != ThreadHistoryMode::Paginated
            || meta.segment_id != cached.root.segment_id
            || meta.attached_thread
            || !valid_child
            || meta.history_base != expected_base
            || head.leading_reference.is_some()
            || head.first_local_ordinal
                != if cached.subagent {
                    cached.root.physical_start_ordinal
                } else {
                    cached.root.start_ordinal()
                }
        {
            return Ok(None);
        }
        if let Some(snapshot) = &path_snapshot
            && !snapshot.is_current().await
        {
            // Only changes to the chosen lineage should invalidate the read.
            if !predecessor_paths_match(store, cached).await
                || !source_identities_unchanged(&cached.ancestors, &cached.identities).await
                || !walk.selected_is_current().await?
            {
                return Ok(None);
            }
            if leaf_identity(walk.root_path()).await.as_ref() != Some(&identity) {
                continue;
            }
        }
        if cached.subagent
            && (!source_identities_unchanged(&cached.ancestors, &cached.identities).await
                || !walk.selected_is_current().await?)
        {
            return Ok(None);
        }
        let mut root = cached.root.clone();
        root.physical_size = Some(identity.size());
        root.end_byte_offset = Some(identity.size());
        root.jsonl_end_byte_offset = Some(identity.size());
        let mut segments = cached.ancestors.clone();
        segments.push(root);
        let mut identities = cached.identities.clone();
        identities.push(identity);
        return Ok(Some(DiscoveredLineage {
            attached: false,
            subagent: cached.subagent,
            subagent_root: cached.subagent_root.clone(),
            reference_backed: false,
            lineage: RolloutLineage::from_segments(
                id,
                walk.root_rollout_id(),
                walk.root_path().to_path_buf(),
                segments,
            ),
            identities,
        }));
    }
    Ok(None)
}

async fn predecessor_paths_match(store: &LocalThreadStore, cached: &UncertifiedItemScan) -> bool {
    let Ok(paths) =
        codex_rollout::index_rollout_paths_by_rollout_id(&store.config.codex_home).await
    else {
        return false;
    };
    cached.ancestors.iter().all(|segment| {
        paths
            .get(&segment.rollout_id())
            .is_some_and(|path| path == segment.rollout_path())
    })
}

async fn identities_unchanged(graph: &DiscoveredLineage) -> bool {
    source_identities_unchanged(graph.lineage.segments(), &graph.identities).await
}

async fn source_identities_unchanged(
    segments: &[RolloutLineageSegment],
    identities: &[FileIdentity],
) -> bool {
    if segments.len() != identities.len() {
        return false;
    }
    let sources = segments
        .iter()
        .zip(identities)
        .map(|(segment, identity)| (segment.rollout_path().to_path_buf(), identity.clone()))
        .collect::<Vec<_>>();
    futures::stream::iter(sources)
        .map(|(path, expected)| async move {
            leaf_identity(&path).await.as_ref() == Some(&expected)
        })
        .buffer_unordered(16)
        .all(|same| async move { same })
        .await
}

async fn ancestor_identities_unchanged(graph: &DiscoveredLineage) -> bool {
    let count = graph.lineage.segments().len().saturating_sub(1);
    source_identities_unchanged(
        &graph.lineage.segments()[..count],
        &graph.identities[..count],
    )
    .await
}

pub(super) async fn scan_ancestors(
    graph: &DiscoveredLineage,
) -> ThreadStoreResult<Option<UncertifiedItemScan>> {
    scan_ancestors_with_prefix(graph, None, /*require_sealed_cutoffs*/ false).await
}

async fn scan_ancestors_with_prefix(
    graph: &DiscoveredLineage,
    prefix: Option<&UncertifiedItemScan>,
    require_sealed_cutoffs: bool,
) -> ThreadStoreResult<Option<UncertifiedItemScan>> {
    scan_predecessors(graph, prefix, require_sealed_cutoffs, None)
        .await?
        .map(PredecessorIndex::into_index)
        .transpose()
}

/// Overflow is distinct from a failed or partial scan: the reader still
/// verified all requested cutoffs and file identities.
enum PredecessorIndex {
    Complete(Box<UncertifiedItemScan>),
    Overflow,
}

impl PredecessorIndex {
    fn into_index(self) -> ThreadStoreResult<UncertifiedItemScan> {
        match self {
            Self::Complete(index) => Ok(*index),
            Self::Overflow => Err(ThreadStoreError::Internal {
                message: ANCHOR_LIMIT.to_string(),
            }),
        }
    }
}

async fn scan_predecessors(
    graph: &DiscoveredLineage,
    prefix: Option<&UncertifiedItemScan>,
    require_sealed_cutoffs: bool,
    disk: Option<AnchorIndex>,
) -> ThreadStoreResult<Option<PredecessorIndex>> {
    #[cfg(test)]
    let _ = TEST_PREDECESSOR_SCANS.try_with(|n| n.set(n.get() + 1));
    let segments = graph.lineage.segments();
    let root = segments.last().expect("discover requires a root").clone();
    let cancelled = ScanCancellation::default();
    let stop = cancelled.0.clone();
    let prefix_len = prefix.map_or(0, |scan| scan.ancestors.len());
    let ancestors = segments[prefix_len..segments.len() - 1].to_vec();
    let reference_backed = graph.reference_backed;
    let require_canonical = graph.subagent;
    let identities = graph.identities[prefix_len..segments.len() - 1].to_vec();
    let preceding_segments = segments.to_vec();
    let mut scans = futures::stream::iter(ancestors)
        .enumerate()
        .map(move |(index, segment)| {
            let stop = stop.clone();
            let disk = disk.clone();
            let source_guard = reference_backed.then(|| ReferenceSourceGuard {
                identity: identities[index].clone(),
                predecessor: (index + prefix_len)
                    .checked_sub(1)
                    .map(|previous| preceding_segments[previous].clone()),
            });
            async move {
                (
                    index + prefix_len,
                    tokio::task::spawn_blocking(move || {
                        scan_source_into(
                            &segment,
                            None,
                            true,
                            None,
                            true,
                            &stop,
                            None,
                            source_guard.as_ref(),
                            require_canonical,
                            disk.as_ref(),
                        )
                    })
                    .await,
                )
            }
        })
        .buffer_unordered(SCAN_CONCURRENCY);
    let mut turn_ids = prefix.map_or_else(HashSet::new, |scan| scan.turn_ids.clone());
    let mut turn_segments: HashMap<String, Vec<usize>> =
        prefix.map_or_else(HashMap::new, |scan| scan.turn_segments.clone());
    let mut results = Vec::new();
    let mut anchor_bytes = prefix.map_or(0, |scan| {
        scan.anchors.iter().fold(0usize, |bytes, anchor| {
            bytes.saturating_add(anchor.turn_id.len() + anchor.item_id.len())
        })
    });
    let mut anchor_count = prefix.map_or(0, |scan| scan.anchors.len());
    let mut anchor_limit_exceeded = false;
    let mut turn_bytes = turn_ids
        .iter()
        .fold(0usize, |bytes, turn| bytes.saturating_add(turn.len()));
    let mut event_count = prefix.map_or(0, |scan| scan.turn_events.len());
    while let Some((index, result)) = scans.next().await {
        let scan = match result.map_err(thread_history_error)? {
            Ok(Some(scan)) => scan,
            Err(error) if error.kind() == io::ErrorKind::OutOfMemory => {
                return Err(ThreadStoreError::Internal {
                    message: error.to_string(),
                });
            }
            Err(error) => {
                if let Some(conflict) = scan_conflict(&error) {
                    return Err(conflict);
                }
                tracing::warn!(segment_index = index, error_kind = ?error.kind(), "rotated history source read failed");
                return Ok(None);
            }
            Ok(None) => {
                tracing::warn!(
                    segment_index = index,
                    "rotated history source could not be verified"
                );
                return Ok(None);
            }
        };
        if require_sealed_cutoffs && !scan.ends_at_recorded_cutoff {
            return Ok(None);
        }
        for turn in &scan.turn_ids {
            if turn_ids.insert(turn.clone()) {
                turn_bytes = turn_bytes.saturating_add(turn.len());
            }
            if !anchor_limit_exceeded {
                turn_segments.entry(turn.clone()).or_default().push(index);
            }
        }
        anchor_bytes = anchor_bytes.saturating_add(scan.anchor_bytes);
        anchor_count = anchor_count.saturating_add(scan.anchors.len());
        event_count = event_count.saturating_add(scan.turns.len());
        if turn_ids.len() > MAX_ANCESTOR_TURNS
            || turn_bytes > MAX_ANCESTOR_TURN_BYTES
            || event_count > MAX_ANCESTOR_TURNS
        {
            return Err(ThreadStoreError::Internal {
                message: "rotated history index exceeds its source verification limit".to_string(),
            });
        }
        // Finish validating the cutoffs and turn limits even after the item
        // index stops fitting in memory. Never cache the incomplete scan.
        let limit = MAX_CACHED_ANCHORS;
        #[cfg(test)]
        let limit = TEST_CACHED_ANCHORS.try_with(|n| *n).unwrap_or(limit);
        anchor_limit_exceeded |=
            scan.anchor_limit_exceeded || anchor_bytes > MAX_ANCHOR_BYTES || anchor_count > limit;
        if anchor_limit_exceeded {
            results.clear();
        } else {
            results.push((index, scan));
        }
    }
    if !ancestor_identities_unchanged(graph).await {
        return Ok(None);
    }
    if anchor_limit_exceeded {
        return Ok(Some(PredecessorIndex::Overflow));
    }
    results.sort_by_key(|(index, _)| *index);
    let mut turn_events = prefix.map_or_else(Vec::new, |scan| scan.turn_events.clone());
    let mut anchors = prefix.map_or_else(Vec::new, |scan| scan.anchors.clone());
    for (_, scan) in results {
        turn_events.extend(scan.turns);
        anchors.extend(scan.anchors);
    }
    Ok(Some(PredecessorIndex::Complete(Box::new(
        UncertifiedItemScan {
            attached: graph.attached,
            subagent: graph.subagent,
            subagent_root: graph.subagent_root.clone(),
            reference_backed: graph.reference_backed,
            root,
            ancestors: segments[..segments.len() - 1].to_vec(),
            identities: graph.identities[..graph.identities.len() - 1].to_vec(),
            path_snapshot: tokio::sync::Mutex::new(None),
            turn_ids,
            turn_segments,
            turn_events,
            anchors,
        },
    ))))
}

#[derive(Default)]
struct ScanCancellation(Arc<AtomicBool>);

impl Drop for ScanCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

struct ScanReader<R> {
    inner: R,
    stop: Arc<AtomicBool>,
}

impl<R: Read> Read for ScanReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.stop.load(Ordering::Relaxed) {
            return Err(io::Error::other("history scan cancelled"));
        }
        self.inner.read(buffer)
    }
}

#[derive(Deserialize)]
struct Record<'a> {
    ordinal: u64,
    #[serde(borrow)]
    timestamp: Cow<'a, str>,
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(borrow)]
    payload: &'a RawValue,
}

#[derive(Deserialize)]
struct EventHeader<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(default, borrow)]
    turn_id: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    item: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct ItemIdentity<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
}

/// The original creation position of an item in a selected physical source.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct SourceItemAnchor {
    pub(super) ordinal: u64,
    pub(super) owner: ThreadId,
    pub(super) turn_id: String,
    pub(super) item_id: String,
    /// Encoded event payload bytes, used only to plan batches. The scan checks actual bytes.
    pub(super) payload_bytes: usize,
}

/// Which item payloads a verified source page needs in memory. The scan still
/// validates the entire selected prefix, including updates outside the page.
pub(super) enum ItemPayloads {
    All,
    /// Original item identities, by turn. Keep *every* update to these items.
    Page(HashMap<String, HashSet<String>>),
    /// Keep display messages and all versions of repeated IDs: an update can
    /// change an item's kind or phase without changing its creation position.
    Summary(HashSet<String>),
}

/// A scan validates its full source prefix, but keeps only the requested
/// events in this ordinal interval for the caller's history reduction.
struct ItemWindow {
    turns: HashSet<String>,
    payloads: Arc<ItemPayloads>,
    ordinals: std::ops::RangeInclusive<u64>,
}

impl ItemPayloads {
    /// Summary eligibility depends on the decoded item, so charge all
    /// versions until the scan can distinguish a display message.
    pub(super) fn includes_anchor(&self, anchor: &SourceItemAnchor) -> bool {
        match self {
            Self::Page(ids) => ids
                .get(&anchor.turn_id)
                .is_some_and(|items| items.contains(&anchor.item_id)),
            Self::Summary(_) | Self::All => true,
        }
    }

    fn retain(&self, turn: &str, item: &ThreadItem) -> bool {
        match self {
            Self::All => true,
            Self::Page(ids) => ids.get(turn).is_some_and(|ids| ids.contains(item.id())),
            Self::Summary(repeated) => {
                repeated.contains(item.id())
                    || matches!(
                        &item.payload,
                        codex_app_server_protocol::ThreadItemPayload::UserMessage { .. }
                            | codex_app_server_protocol::ThreadItemPayload::AgentMessage { .. }
                    )
            }
        }
    }
}

/// Canonical turn and display-summary item events in physical ordinal order.
#[derive(Clone)]
pub(super) enum SourceTurnEvent {
    Turn(
        u64,
        ThreadId,
        codex_app_server_protocol::ThreadHistoryTurnMetadata,
    ),
    SummaryItem(u64, ThreadId, String, ThreadItem, i64),
}

impl SourceTurnEvent {
    pub(super) fn ordinal(&self) -> u64 {
        match self {
            Self::Turn(ordinal, ..) | Self::SummaryItem(ordinal, ..) => *ordinal,
        }
    }
}

#[derive(Default)]
pub(super) struct SourceScan {
    /// Padding verification may depend on state not present in file identities.
    has_padding: bool,
    /// Only the root of a request-local scan owns the complete disk index.
    pub(super) overflow: Option<AnchorIndex>,
    // A selected prefix can be readable without proving that the recorded byte
    // and ordinal cutoffs end exactly at decoded EOF. Leave those migrations to
    // the full resolver, which also checks the excluded suffix.
    ends_at_recorded_cutoff: bool,
    turn_ids: HashSet<String>,
    turn_bytes: usize,
    items: Vec<(i64, StoredThreadItem)>,
    pub(super) turns: Vec<SourceTurnEvent>,
    summary_bytes: usize,
    pub(super) anchors: Vec<SourceItemAnchor>,
    anchor_bytes: usize,
    // If set, this scan can validate boundaries but cannot answer a page.
    anchor_limit_exceeded: bool,
    pub(super) root_snapshot: Option<RootSnapshot>,
    projected_padding: Option<(padding::ProjectedPadding, usize, (u64, u64))>,
}

pub(super) const SUMMARY_SOURCE_SIZE_LIMIT_ERROR: &str =
    "rotated turn-summary source verification exceeds its 64 MiB limit";

#[cfg(test)]
tokio::task_local! {
    pub(super) static TEST_SUMMARY_SOURCE_LIMIT: usize;
}

pub(super) fn summary_source_limit() -> usize {
    let limit = MAX_SUMMARY_SOURCE_BYTES;
    #[cfg(test)]
    let limit = TEST_SUMMARY_SOURCE_LIMIT
        .try_with(|bound| limit.min(*bound))
        .unwrap_or(limit);
    limit
}

fn check_summary_source_size(bytes: usize) -> io::Result<()> {
    if bytes > summary_source_limit() {
        return Err(io::Error::new(
            io::ErrorKind::OutOfMemory,
            SUMMARY_SOURCE_SIZE_LIMIT_ERROR,
        ));
    }
    Ok(())
}

fn scan_conflict(error: &io::Error) -> Option<ThreadStoreError> {
    match error.get_ref()?.downcast_ref::<ThreadStoreError>()? {
        conflict @ ThreadStoreError::Conflict { .. } => Some(conflict.clone()),
        _ => None,
    }
}

/// Padding has no ordinal. Both adjacent records must identify their own positions
/// without relying on a physical line count or a projection that may omit bad records.
fn padding_neighbor_ordinal(bytes: &[u8], stop: &AtomicBool) -> io::Result<Option<u64>> {
    check_scan_cancelled(stop)?;
    if bytes.len() > MAX_SCAN_RECORD_BYTES || bytes.last() != Some(&b'\n') {
        return Ok(None);
    }
    let unique = serde_json::from_slice::<UnambiguousRetry>(bytes).is_ok();
    check_scan_cancelled(stop)?;
    if !unique {
        return Ok(None);
    }
    let line = codex_rollout::parse_rollout_line_bytes(bytes);
    check_scan_cancelled(stop)?;
    Ok(line.ok().and_then(|line| match line.item {
        codex_rollout::RolloutItem::SessionMeta(_)
        | codex_rollout::RolloutItem::RolloutReference(_) => None,
        _ => line.ordinal,
    }))
}

fn warn_verified_padding(rollout_id: ThreadId, count: usize, last: (u64, u64)) {
    // Paging can verify the same prefix many times. Suppress repeated warnings
    // for recent gaps, without retaining a process-wide history of rollout IDs.
    static RECENT: std::sync::Mutex<VecDeque<(ThreadId, u64, u64)>> =
        std::sync::Mutex::new(VecDeque::new());
    if let Ok(mut recent) = RECENT.lock() {
        let key = (rollout_id, last.0, last.1);
        if recent.contains(&key) {
            return;
        }
        if recent.len() == 64 {
            recent.pop_front();
        }
        recent.push_back(key);
    }
    tracing::warn!(
        %rollout_id,
        gaps = count,
        last_start_byte = last.0,
        last_end_byte_exclusive = last.1,
        "skipped JSONL padding between verified consecutive rollout ordinals; source bytes retained"
    );
}

fn unterminated_zeros(end: u64) -> String {
    format!(
        "unterminated zero bytes through exclusive offset {end}; no complete next ordinal to verify. Preserve the rollout and check for an interrupted write"
    )
}

impl LocalThreadStore {
    /// Load the active root for compatibility pages. The reverse reader also falls
    /// back here on a rejected record. Never apply this to an ancestor: only its
    /// selected prefix is visible, and the reference reader enforces that cutoff.
    pub async fn load_history_window_lines(
        path: &Path,
        store: Option<&LocalThreadStore>,
    ) -> io::Result<Vec<codex_rollout::RolloutLine>> {
        let before = HistoryWindowRoot::capture(path).await;
        match load_selected_window(path, before, store).await {
            // Compression can replace the plain name between selection and open.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                load_selected_window(path, HistoryWindowRoot::capture(path).await, store).await
            }
            result => result,
        }
    }
}

async fn load_selected_window(
    path: &Path,
    before: Option<HistoryWindowRoot>,
    store: Option<&LocalThreadStore>,
) -> io::Result<Vec<codex_rollout::RolloutLine>> {
    let (lines, _, rejected) = match &before {
        Some(root) => codex_rollout::RolloutRecorder::load_rollout_lines_exact(&root.path).await?,
        None => codex_rollout::RolloutRecorder::load_rollout_lines(path).await?,
    };
    if rejected == 0 {
        return Ok(lines);
    }
    let Some(codex_rollout::RolloutItem::SessionMeta(meta)) = lines.first().map(|line| &line.item)
    else {
        return Ok(lines);
    };
    if meta.meta.history_mode != ThreadHistoryMode::Paginated {
        return Ok(lines);
    }

    // Only rejected roots need a second read. The compatibility decoder does
    // not retain physical offsets, duplicate fields or the presence of a LF.
    let changed =
        || io::Error::other("selected rollout changed during history verification; retry");
    let before = before.ok_or_else(changed)?;
    let physical = before.clone();
    let rollout_id = codex_rollout::rollout_id_from_path(&physical.path).unwrap_or(meta.meta.id);
    let contiguous = lines.windows(2).all(|pair| {
        pair[1].ordinal.is_some()
            && pair[0].ordinal.and_then(|n| n.checked_add(1)) == pair[1].ordinal
    });
    let cancel = ScanCancellation::default();
    let stop = cancel.0.clone();
    let check_projection = store.is_some();
    let padding = tokio::task::spawn_blocking(move || {
        let file = std::fs::File::open(&physical.path)?;
        if HistoryWindowRoot::from_metadata(physical.path.clone(), &file.metadata()?).as_ref()
            != Some(&physical)
        {
            return Err(changed());
        }
        let file = file.take(physical.size);
        let source: Box<dyn Read> = if physical.path.extension().is_some_and(|ext| ext == "zst") {
            Box::new(zstd::stream::read::Decoder::new(ScanReader {
                inner: file,
                stop: stop.clone(),
            })?)
        } else {
            Box::new(file)
        };
        let reader = io::BufReader::new(ScanReader {
            inner: source,
            stop: stop.clone(),
        });
        verify_root_zeros(
            reader,
            rollout_id,
            contiguous,
            rejected,
            check_projection,
            &stop,
        )
    })
    .await
    .map_err(io::Error::other)??;
    if padding.is_some()
        && let Some(store) = store
    {
        // ASC and compatibility cursors must not bypass the writer's check
        // for conflicting committed events, even for page-aligned zeros.
        verify_active_rollout_padding(store, meta.meta.id, &before.path)
            .await
            .map_err(io::Error::other)?;
    }
    if HistoryWindowRoot::capture(path).await.as_ref() != Some(&before) {
        return Err(changed());
    }
    if let Some(last) = padding {
        if before.identity.is_none() {
            return Err(io::Error::other(
                "cannot verify zero padding without a stable rollout file identity",
            ));
        }
        warn_verified_padding(rollout_id, rejected, last);
    }
    Ok(lines)
}

/// Bind the compatibility decoder and the physical record check to the same root.
#[derive(Clone, PartialEq, Eq)]
struct HistoryWindowRoot {
    path: PathBuf,
    size: u64,
    modified: std::time::SystemTime,
    // FileIdentity also checks the device, inode and change time on Unix.
    identity: Option<FileIdentity>,
}

impl HistoryWindowRoot {
    async fn capture(path: &Path) -> Option<Self> {
        let plain = codex_rollout::plain_rollout_path(path);
        if let Ok(meta) = tokio::fs::symlink_metadata(&plain).await {
            return Self::from_metadata(plain, &meta);
        }
        let path = codex_rollout::existing_rollout_path(path).await?;
        let meta = tokio::fs::symlink_metadata(&path).await.ok()?;
        Self::from_metadata(path, &meta)
    }

    fn from_metadata(path: PathBuf, meta: &std::fs::Metadata) -> Option<Self> {
        meta.is_file().then_some(Self {
            path,
            size: meta.len(),
            modified: meta.modified().ok()?,
            identity: file_identity(meta),
        })
    }
}

fn short_zero_padding(body: &[u8]) -> bool {
    !body.is_empty() && body.len() < 4096 && body.iter().all(|byte| *byte == 0)
}

fn verify_root_zeros(
    mut reader: impl BufRead,
    rollout_id: ThreadId,
    contiguous: bool,
    rejected: usize,
    check_projection: bool,
    stop: &AtomicBool,
) -> io::Result<Option<(u64, u64)>> {
    let conflict = |offset: u64, reason: &str| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "could not read the selected rollout: rollout {rollout_id} at JSONL byte {offset}: {reason}"
            ),
        )
    };
    let mut offset = 0_u64;
    let mut bytes = Vec::new();
    let mut count = 0;
    let mut last = None;
    let mut pending = None;
    let mut oversized = false;
    loop {
        let preceding = if !oversized && reader.fill_buf()?.first() == Some(&0) {
            std::mem::take(&mut bytes)
        } else {
            Vec::new()
        };
        bytes.clear();
        let len = reader
            .by_ref()
            .take((MAX_SCAN_RECORD_BYTES + 1) as u64)
            .read_until(b'\n', &mut bytes)?;
        if let Some((start, expected)) = pending.take()
            && padding_neighbor_ordinal(&bytes, stop)? != Some(expected)
        {
            return Err(conflict(
                start,
                "padding must precede a complete, unambiguous record with the next ordinal",
            ));
        }
        if len == 0 {
            break;
        }
        let next = offset
            .checked_add(len as u64)
            .ok_or_else(|| io::Error::other("history offset overflow"))?;
        if bytes.contains(&0) {
            check_scan_cancelled(stop)?;
            let Some(body) = bytes.strip_suffix(b"\n") else {
                if !oversized && len <= MAX_SCAN_RECORD_BYTES && bytes.iter().all(|byte| *byte == 0)
                {
                    return Err(conflict(offset, &unterminated_zeros(next)));
                }
                return Err(conflict(offset, "invalid zero bytes in a partial record"));
            };
            if oversized
                || !(aligned_zero_padding(body, next - 1)
                    || check_projection && short_zero_padding(body))
            {
                return Err(conflict(offset, "not a blank line or aligned zero padding"));
            }
            let Some(expected) =
                padding_neighbor_ordinal(&preceding, stop)?.and_then(|n| n.checked_add(1))
            else {
                return Err(conflict(
                    offset,
                    "padding requires a complete numbered predecessor",
                ));
            };
            if !contiguous {
                return Err(conflict(
                    offset,
                    "padding requires consecutive recorded ordinals",
                ));
            }
            pending = Some((offset, expected));
            count += 1;
            last = Some((offset, next));
        }
        let continued = oversized;
        oversized = bytes.last() != Some(&b'\n');
        if continued {
            // A final chunk of an oversized record is not a complete predecessor.
            bytes.clear();
        }
        offset = next;
    }
    if let Some(last) = last
        && count != rejected
    {
        return Err(conflict(
            last.0,
            "additional rejected records prevent padding verification",
        ));
    }
    Ok(last)
}

/// Streams the exact selected prefix and validates both recorded boundary coordinates.
fn scan_source(
    segment: &RolloutLineageSegment,
    requested_turn: Option<&str>,
    collect_turns: bool,
    summary_turns: Option<&ItemWindow>,
    collect_anchors: bool,
    stop: &Arc<AtomicBool>,
    root_guard: Option<&RootReadGuard>,
    source_guard: Option<&ReferenceSourceGuard>,
    require_canonical: bool,
) -> io::Result<Option<SourceScan>> {
    scan_source_into(
        segment,
        requested_turn,
        collect_turns,
        summary_turns,
        collect_anchors,
        stop,
        root_guard,
        source_guard,
        require_canonical,
        None,
    )
}

/// Only the JSONL envelope can authorize an image reference. Decoding the event
/// payload alone would instead trust literal tokens and lose real references.
fn source_completed_item(bytes: &[u8], ordinal: u64, turn: &str) -> Option<ThreadItem> {
    let line = codex_rollout::parse_rollout_line_bytes(bytes).ok()?;
    let codex_rollout::RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(event),
        ..
    } = line.item
    else {
        return None;
    };
    (line.ordinal == Some(ordinal) && event.turn_id == turn).then(|| ThreadItem::from(&event))
}

fn scan_source_into(
    segment: &RolloutLineageSegment,
    requested_turn: Option<&str>,
    collect_turns: bool,
    summary_turns: Option<&ItemWindow>,
    collect_anchors: bool,
    stop: &Arc<AtomicBool>,
    root_guard: Option<&RootReadGuard>,
    source_guard: Option<&ReferenceSourceGuard>,
    require_canonical: bool,
    disk: Option<&AnchorIndex>,
) -> io::Result<Option<SourceScan>> {
    let path = segment.rollout_path();
    let file = std::fs::File::open(path)?;
    #[cfg(test)]
    super::test_observation::opened(path);
    let source_file = if let Some(guard) = source_guard {
        let expected = &guard.identity;
        if file_identity(&file.metadata()?).as_ref() != Some(expected)
            || file_identity(&std::fs::symlink_metadata(path)?).as_ref() != Some(expected)
        {
            return Ok(None);
        }
        Some(file.try_clone()?)
    } else {
        None
    };
    let root_file = if let Some(guard) = root_guard {
        let Some(opened) = file_identity(&file.metadata()?) else {
            return Ok(None);
        };
        let Some(selected) = file_identity(&std::fs::symlink_metadata(path)?) else {
            return Ok(None);
        };
        let valid = if guard.require_exact_identity {
            opened == guard.identity && selected == guard.identity
        } else {
            guard.identity.same_file_with_at_least(&opened)
                && guard.identity.same_file_with_at_least(&selected)
        };
        if !valid {
            return Ok(None);
        }
        Some(file.try_clone()?)
    } else {
        None
    };
    let source: Box<dyn Read> = if path.extension().and_then(|s| s.to_str()) == Some("zst") {
        Box::new(zstd::stream::read::Decoder::new(file)?)
    } else {
        Box::new(file)
    };
    let mut reader = io::BufReader::new(ScanReader {
        inner: source,
        stop: stop.clone(),
    });
    let boundary = segment.end_ordinal().zip(segment.jsonl_end_byte_offset());
    // Frozen snapshots have their own rollout ID and may preserve forward ordinal gaps.
    // Live rollouts and native rotation segments still require contiguous ordinals.
    let frozen_snapshot = root_guard.is_none()
        && segment.segment_id.is_none()
        && segment.rollout_id() != segment.thread_id()
        && segment.byte_boundary_recorded
        && boundary.is_some();
    if requested_turn.is_none()
        && boundary.is_none()
        && !(source_guard.is_some() && segment.end_ordinal().is_some())
    {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    let mut offset = 0_u64;
    let mut previous = None;
    let mut pending_malformed_retry = false;
    let mut recovered_predecessor = false;
    // Keep both JSONL offsets so the immediate successor and the final cutoff
    // are checked even when frozen snapshots otherwise allow ordinal gaps.
    let mut padding = None;
    let mut padding_count = 0;
    let mut projected_gap = None;
    let mut suffix = None;
    let mut checkpoint_verified = false;
    let mut saw_retry = false;
    let state = root_guard.map_or(PaddingCheckpoint::Absent, |guard| guard.padding_checkpoint);
    let checkpoint = match state {
        PaddingCheckpoint::Complete(c) => Some(c),
        _ => None,
    };
    let padding_cutoff = root_guard.map(|guard| guard.identity.size()).or_else(|| {
        boundary
            .filter(|_| segment.byte_boundary_recorded)
            .map(|(_, end)| end)
    });
    let padding_conflict = |start: u64, reason: &str| {
        let failure = if root_guard.is_some() {
            "could not read the selected rollout"
        } else {
            "could not verify rotated history sources"
        };
        io::Error::new(
            io::ErrorKind::InvalidData,
            ThreadStoreError::Conflict {
                message: format!(
                    "{failure}: rollout {} at JSONL byte {start}: {reason}",
                    segment.rollout_id()
                ),
            },
        )
    };
    let mut record_index = 0_usize;
    let mut result = SourceScan::default();
    let mut kinds = Vec::new();
    let mut items: HashMap<String, (i64, StoredThreadItem)> = HashMap::new();
    let mut root_digest = root_guard.map(|_| Sha256::new());
    loop {
        if root_guard.is_some_and(|guard| offset == guard.identity.size()) {
            break;
        }
        // Retain the preceding record only if the next line could be padding.
        let preceding = if padding_cutoff.is_some()
            && bytes.len() <= MAX_SCAN_RECORD_BYTES
            && matches!(
                reader.fill_buf()?.first(),
                Some(b' ' | b'\t' | b'\r' | b'\n' | 0)
            ) {
            std::mem::take(&mut bytes)
        } else {
            Vec::new()
        };
        bytes.clear();
        let remaining = root_guard
            .map(|guard| guard.identity.size().saturating_sub(offset))
            .unwrap_or(u64::MAX);
        let mut count = reader
            .by_ref()
            .take(remaining.min((MAX_SCAN_RECORD_BYTES + 1) as u64))
            .read_until(b'\n', &mut bytes)?;
        if let Some((start, after)) = padding
            && offset == after
            && previous.and_then(|n: u64| n.checked_add(1))
                != padding_neighbor_ordinal(&bytes, stop)?
        {
            return Err(padding_conflict(
                start,
                "padding must precede a complete, unambiguous record with the next ordinal",
            ));
        }
        if count == 0 {
            if let Some((start, _)) = padding
                && boundary.is_some_and(|(_, end)| end != offset)
            {
                return Err(padding_conflict(
                    start,
                    "recorded byte cutoff does not match the padded prefix",
                ));
            }
            if boundary.is_some_and(|(_, end)| end != offset)
                || root_guard.is_some_and(|guard| guard.identity.size() != offset)
            {
                return Ok(None);
            }
            result.ends_at_recorded_cutoff = segment.byte_boundary_recorded
                && boundary
                    .is_some_and(|(end, _)| previous.and_then(|n| n.checked_add(1)) == Some(end));
            break;
        }
        let large_compacted = bytes.len() > MAX_SCAN_RECORD_BYTES
            && record_index == 1
            && has_canonical_compacted_header(&bytes);
        let _large_compacted_guard = if large_compacted {
            Some(lock_large_compacted_scan(stop)?)
        } else {
            None
        };
        if large_compacted && bytes.last() != Some(&b'\n') {
            let limit = remaining.min((MAX_COMPACTED_RECORD_BYTES + 1) as u64);
            let consumed =
                u64::try_from(count).map_err(|_| io::Error::other("history offset overflow"))?;
            count += reader
                .by_ref()
                .take(limit.saturating_sub(consumed))
                .read_until(b'\n', &mut bytes)?;
        }
        if large_compacted {
            check_scan_cancelled(stop)?;
        }
        if let Some(digest) = &mut root_digest {
            digest.update(&bytes);
        }
        let next = offset
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("history offset overflow"))?;
        let limit = if large_compacted {
            MAX_COMPACTED_RECORD_BYTES
        } else {
            MAX_SCAN_RECORD_BYTES
        };
        if bytes.len() > limit {
            tracing::warn!(rollout_id = %segment.rollout_id(), record_index, limit_bytes = limit, "history source record exceeds verification limit");
            return Ok(None);
        }
        if bytes.last() != Some(&b'\n') {
            if padding_cutoff == Some(next) && bytes.iter().all(|byte| *byte == 0) {
                check_scan_cancelled(stop)?;
                return Err(padding_conflict(offset, &unterminated_zeros(next)));
            }
            return Ok(None);
        }
        let (ordinal, record) = if record_index == 1 && has_canonical_compacted_header(&bytes) {
            let Ok(UniqueRolloutValue(value)) =
                serde_json::from_slice::<UniqueRolloutValue>(&bytes)
            else {
                tracing::warn!(rollout_id = %segment.rollout_id(), record_index, "history compacted record has invalid JSON or duplicate fields");
                return Ok(None);
            };
            if large_compacted {
                check_scan_cancelled(stop)?;
            }
            let Ok(Some(codex_rollout::RolloutLine {
                ordinal: Some(ordinal),
                item: codex_rollout::RolloutItem::Compacted(_),
                ..
            })) = codex_rollout::RolloutRecorder::parse_rollout_line_value(value)
            else {
                tracing::warn!(rollout_id = %segment.rollout_id(), record_index, "history compacted record has an invalid payload");
                return Ok(None);
            };
            if large_compacted {
                check_scan_cancelled(stop)?;
                bytes = Vec::new();
            }
            (ordinal, None)
        } else {
            let Ok(record) = serde_json::from_slice::<Record<'_>>(&bytes) else {
                let body = &bytes[..bytes.len() - 1];
                let contains_zero = body.contains(&0);
                if contains_zero || body.iter().all(|b| matches!(b, b' ' | b'\t' | b'\r')) {
                    // An interrupted append can leave zeros up to the next 4 KiB
                    // boundary, then the writer's separating LF. Never strip bytes
                    // from a partial JSON object or infer a missing ordinal.
                    if contains_zero
                        && (state == PaddingCheckpoint::Unavailable
                            || matches!(state, PaddingCheckpoint::Incomplete(end) if end > offset))
                    {
                        return Err(padding_conflict(
                            offset,
                            "incomplete or unreadable root checkpoint; preserve both the rollout and projection",
                        ));
                    }
                    if contains_zero
                        && checkpoint.is_some_and(|c| Some(c.end_byte_offset) > padding_cutoff)
                    {
                        return Err(padding_conflict(
                            offset,
                            "committed root checkpoint extends beyond the selected rollout; preserve both the rollout and projection",
                        ));
                    }
                    if contains_zero && !aligned_zero_padding(body, next - 1) {
                        if !short_zero_padding(body) {
                            return Err(padding_conflict(
                                offset,
                                "not a blank line or aligned zero padding",
                            ));
                        }
                        if checkpoint.is_none_or(|c| c.end_byte_offset <= next) {
                            return Err(padding_conflict(
                                offset,
                                "not a blank line or aligned zero padding; no complete committed root checkpoint covers the next record",
                            ));
                        }
                    }
                    if let Some((end_ordinal, end_offset)) = boundary
                        && segment.byte_boundary_recorded
                        && offset == end_offset
                        && previous.and_then(|n| n.checked_add(1)) == Some(end_ordinal)
                    {
                        // The padding is outside the selected prefix. Preserve the
                        // first excluded ordinal check and compressed frame validation.
                        bytes.clear();
                        if reader
                            .by_ref()
                            .take((MAX_SCAN_RECORD_BYTES + 1) as u64)
                            .read_until(b'\n', &mut bytes)?
                            != 0
                            && !padding_neighbor_ordinal(&bytes, stop)?
                                .is_some_and(|ordinal| ordinal >= end_ordinal)
                        {
                            return Err(padding_conflict(
                                offset,
                                "cannot verify the first ordinal beyond the cutoff",
                            ));
                        }
                        io::copy(&mut reader, &mut io::sink())?;
                        break;
                    }
                    if record_index < 2
                        || pending_malformed_retry
                        || padding_cutoff.is_none_or(|end| next >= end)
                        || previous.and_then(|n: u64| n.checked_add(1)).is_none()
                        || padding_neighbor_ordinal(&preceding, stop)? != previous
                    {
                        return Err(padding_conflict(
                            offset,
                            "padding requires a complete numbered predecessor and a verified prefix extending beyond it; preserve the rollout and history database including its WAL",
                        ));
                    }
                    if contains_zero
                        && let Some(c) = checkpoint.filter(|c| c.end_byte_offset > offset)
                    {
                        projected_gap = Some(offset);
                        if collect_anchors && suffix.is_none() {
                            suffix = Some(padding::ProjectedPadding::new(
                                offset,
                                previous.expect("numbered padding predecessor") + 1,
                                c,
                            ));
                        }
                    }
                    padding = Some((offset, next));
                    padding_count += 1;
                    offset = next;
                    continue;
                }
                let Some((ordinal, kind)) = truncated_record_header(&bytes, root_guard.is_none())
                else {
                    return Ok(None);
                };
                // A predecessor can contain an interrupted event followed by its complete
                // retry. The metadata and first local record establish lineage and cannot
                // be skipped. Both the retry and the recorded cutoff must still match.
                if root_guard.is_none() {
                    if record_index < 2
                        || kind.as_deref() != Some("event_msg")
                        || !segment.byte_boundary_recorded
                        || boundary.is_none()
                    {
                        return Ok(None);
                    }
                    recovered_predecessor = true;
                }
                if pending_malformed_retry
                    || previous.and_then(|value: u64| value.checked_add(1)) != Some(ordinal)
                    || boundary.is_some_and(|(_, end)| next >= end)
                {
                    return Ok(None);
                }
                pending_malformed_retry = true;
                saw_retry = true;
                offset = next;
                continue;
            };
            if pending_malformed_retry
                && recovered_predecessor
                && (record.kind != "event_msg"
                    || serde_json::from_slice::<UnambiguousRetry>(&bytes).is_err()
                    || serde_json::from_str::<EventMsg>(record.payload.get()).is_err())
            {
                return Ok(None);
            }
            if record_index == 1 && record.kind == "compacted" {
                match codex_rollout::RolloutRecorder::parse_rollout_line_bytes(&bytes) {
                    Ok(Some(codex_rollout::RolloutLine {
                        item: codex_rollout::RolloutItem::Compacted(_),
                        ..
                    })) => {}
                    _ => return Ok(None),
                }
            }
            (record.ordinal, Some(record))
        };
        record_index += 1;
        if let Some((end_ordinal, end_offset)) = boundary {
            if offset == end_offset {
                if ordinal < end_ordinal {
                    return Ok(None);
                }
                io::copy(&mut reader, &mut io::sink())?;
                break;
            }
            if offset > end_offset || next > end_offset || ordinal >= end_ordinal {
                if let Some((start, _)) = padding {
                    return Err(padding_conflict(
                        start,
                        "recorded byte or ordinal cutoff splits the padded prefix",
                    ));
                }
                return Ok(None);
            }
        }
        if source_guard.is_some()
            && boundary.is_none()
            && segment.end_ordinal().is_some_and(|end| ordinal >= end)
        {
            io::copy(&mut reader, &mut io::sink())?;
            break;
        }
        if previous.is_some_and(|value: u64| {
            ordinal <= value
                || ((!frozen_snapshot || pending_malformed_retry)
                    && value.checked_add(1) != Some(ordinal))
        }) {
            return Ok(None);
        }
        pending_malformed_retry = false;
        previous = Some(ordinal);
        if let Some(suffix) = &mut suffix
            && next <= suffix.checkpoint.end_byte_offset
            && suffix.record(&bytes, ordinal, offset, next).is_none()
        {
            return Err(padding_conflict(
                suffix.start,
                "cannot reconcile the committed suffix with surviving records",
            ));
        }
        if projected_gap.is_some()
            && checkpoint.is_some_and(|c| {
                c.end_byte_offset == next && Some(c.end_ordinal_exclusive) == ordinal.checked_add(1)
            })
        {
            checkpoint_verified = padding_neighbor_ordinal(&bytes, stop)? == Some(ordinal);
        }
        if ordinal < segment.start_ordinal() && segment.history_page_start.is_some() {
            offset = next;
            continue;
        }
        let Some(record) = record else {
            offset = next;
            continue;
        };
        if record.kind == "rollout_reference" || record.kind == "fork_reference" {
            let Ok(codex_rollout::RolloutLine {
                item: codex_rollout::RolloutItem::RolloutReference(reference),
                ..
            }) = codex_rollout::parse_rollout_line_bytes(&bytes)
            else {
                return Ok(None);
            };
            let Some(predecessor) = source_guard.and_then(|guard| guard.predecessor.as_ref())
            else {
                return Ok(None);
            };
            if record_index != 2
                || reference.thread_id != Some(predecessor.thread_id())
                || reference.rollout_id.unwrap_or(predecessor.thread_id())
                    != predecessor.rollout_id()
                || reference.segment_id != predecessor.segment_id
            {
                return Ok(None);
            }
            offset = next;
            continue;
        }
        if record.kind == "event_msg" {
            let Ok(header) = serde_json::from_str::<EventHeader<'_>>(record.payload.get()) else {
                return Ok(None);
            };
            if require_canonical {
                let Ok(event) = serde_json::from_str::<EventMsg>(record.payload.get()) else {
                    return Ok(None);
                };
                let item = codex_rollout::RolloutItem::EventMsg(event);
                if codex_rollout::persisted_rollout_item(&item, ThreadHistoryMode::Legacy).is_some()
                    && codex_rollout::persisted_rollout_item(&item, ThreadHistoryMode::Paginated)
                        .is_none()
                {
                    return Ok(None);
                }
            }
            if header.kind == "thread_rolled_back" {
                tracing::warn!(rollout_id = %segment.rollout_id(), ordinal, "history source rollback is not supported by source verification");
                return Ok(None);
            }
            if collect_turns
                && matches!(
                    header.kind.as_ref(),
                    "task_started"
                        | "turn_started"
                        | "task_complete"
                        | "turn_complete"
                        | "turn_aborted"
                )
            {
                let Ok(event) = serde_json::from_str::<EventMsg>(record.payload.get()) else {
                    return Ok(None);
                };
                let line = codex_rollout::RolloutLine {
                    timestamp: record.timestamp.to_string(),
                    ordinal: Some(record.ordinal),
                    item: codex_rollout::RolloutItem::EventMsg(event),
                };
                result.turns.extend(
                    codex_app_server_protocol::project_rollout_line(&line)
                        .changed_turns
                        .into_iter()
                        .map(|turn| {
                            SourceTurnEvent::Turn(record.ordinal, segment.thread_id(), turn)
                        }),
                );
                if result.turns.len() > MAX_ANCESTOR_TURNS {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "rotated turn-source verification exceeds its event limit",
                    ));
                }
            }
            if header.kind == "item_completed"
                && let Some(turn) = header.turn_id.as_deref()
                && let Some(window) = summary_turns
                && window.turns.contains(turn)
            {
                let Some(item) = source_completed_item(&bytes, record.ordinal, turn) else {
                    return Ok(None);
                };
                let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(&record.timestamp) else {
                    return Ok(None);
                };
                if window.ordinals.contains(&record.ordinal) && window.payloads.retain(turn, &item)
                {
                    result.summary_bytes = result
                        .summary_bytes
                        .saturating_add(record.payload.get().len());
                    check_summary_source_size(result.summary_bytes)?;
                    result.turns.push(SourceTurnEvent::SummaryItem(
                        record.ordinal,
                        segment.thread_id(),
                        turn.to_string(),
                        item,
                        timestamp.timestamp_millis(),
                    ));
                }
            }
            if collect_anchors && header.kind == "item_completed" {
                let (Some(turn), Some(raw)) = (header.turn_id.as_deref(), header.item) else {
                    return Ok(None);
                };
                let Ok(item) = serde_json::from_str::<ItemIdentity<'_>>(raw.get()) else {
                    return Ok(None);
                };
                result.anchor_bytes = result
                    .anchor_bytes
                    .saturating_add(turn.len() + item.id.len());
                if let Some(disk) = disk {
                    if record.ordinal > i64::MAX as u64 {
                        return Err(io::Error::other("item ordinal outside SQLite range"));
                    }
                    if result.anchors.len() >= 256 || result.anchor_bytes > 1024 * 1024 {
                        disk.write(&mut result.anchors, &mut kinds)?;
                        result.anchor_bytes = turn.len() + item.id.len();
                    }
                    let Ok(EventMsg::ItemCompleted(event)) =
                        serde_json::from_str::<EventMsg>(record.payload.get())
                    else {
                        return Ok(None);
                    };
                    kinds.push(super::read::summary_kind(&ThreadItem::from(&event)));
                } else if result.anchor_bytes > MAX_ANCHOR_BYTES
                    || result.anchors.len() >= MAX_CACHED_ANCHORS
                {
                    result.anchor_limit_exceeded = true;
                    result.anchors.clear();
                }
                if !result.anchor_limit_exceeded {
                    result.anchors.push(SourceItemAnchor {
                        ordinal: record.ordinal,
                        owner: segment.thread_id(),
                        turn_id: turn.to_string(),
                        item_id: item.id.into_owned(),
                        payload_bytes: record.payload.get().len(),
                    });
                }
            }
            if header.kind == "item_completed" {
                let Some(turn_id) = header.turn_id else {
                    return Ok(None);
                };
                if let Some(requested) = requested_turn {
                    if turn_id != requested {
                        offset = next;
                        continue;
                    }
                    let Some(item) = source_completed_item(&bytes, record.ordinal, requested)
                    else {
                        return Ok(None);
                    };
                    let Ok(ordinal) = i64::try_from(record.ordinal) else {
                        return Ok(None);
                    };
                    let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(&record.timestamp)
                    else {
                        return Ok(None);
                    };
                    let id = item.id().to_string();
                    let entry = items.entry(id.clone()).or_insert_with(|| {
                        (
                            ordinal,
                            StoredThreadItem {
                                turn_id: requested.to_owned(),
                                item_id: id,
                                updated_at_ordinal: record.ordinal,
                                created_at_ms: item
                                    .started_at_ms
                                    .unwrap_or_else(|| timestamp.timestamp_millis()),
                                started_at_ms: item.started_at_ms,
                                completed_at_ms: item.completed_at_ms,
                                payload: item.payload.clone(),
                            },
                        )
                    });
                    entry.1.updated_at_ordinal = record.ordinal;
                    entry.1.started_at_ms = entry.1.started_at_ms.or(item.started_at_ms);
                    entry.1.completed_at_ms = entry.1.completed_at_ms.or(item.completed_at_ms);
                    entry.1.payload = item.payload;
                    if items.len() > MAX_ROOT_ITEMS {
                        return Ok(None);
                    }
                } else {
                    let id = turn_id.into_owned();
                    if result.turn_ids.insert(id.clone()) {
                        result.turn_bytes = result.turn_bytes.saturating_add(id.len());
                    }
                    if result.turn_ids.len() > MAX_ANCESTOR_TURNS
                        || result.turn_bytes > MAX_ANCESTOR_TURN_BYTES
                    {
                        return Ok(None);
                    }
                }
            }
        }
        offset = next;
    }
    if let Some((start, _)) = padding
        && root_guard.is_none()
        && previous.and_then(|value| value.checked_add(1)) != segment.end_ordinal()
    {
        return Err(padding_conflict(
            start,
            "recorded ordinal cutoff does not match the padded prefix",
        ));
    }
    if let Some(start) = projected_gap
        && (!checkpoint_verified || saw_retry)
    {
        return Err(padding_conflict(
            start,
            "projected zero padding requires consecutive records and an exact committed byte and ordinal checkpoint",
        ));
    }
    if pending_malformed_retry
        || (recovered_predecessor
            && previous.and_then(|value| value.checked_add(1)) != segment.end_ordinal())
    {
        return Ok(None);
    }
    if let (Some(guard), Some(file)) = (source_guard, source_file)
        && (file_identity(&file.metadata()?).as_ref() != Some(&guard.identity)
            || file_identity(&std::fs::symlink_metadata(path)?).as_ref() != Some(&guard.identity))
    {
        return Ok(None);
    }
    if let (Some(guard), Some(file), Some(digest)) = (root_guard, root_file, root_digest) {
        let Some(opened) = file_identity(&file.metadata()?) else {
            return Ok(None);
        };
        let Some(selected) = file_identity(&std::fs::symlink_metadata(path)?) else {
            return Ok(None);
        };
        let digest: [u8; 32] = digest.finalize().into();
        if !guard.identity.same_file_with_at_least(&opened)
            || !guard.identity.same_file_with_at_least(&selected)
            || guard
                .expected_digest
                .is_some_and(|expected| expected != digest)
        {
            return Ok(None);
        }
        result.root_snapshot = Some(RootSnapshot {
            identity: guard.identity.clone(),
            digest,
            file: Arc::new(file),
            padding_checkpoint: projected_gap.and(checkpoint),
        });
    }
    result.items = items.into_values().collect();
    result.items.sort_by_key(|item| item.0);
    if let Some(disk) = disk {
        disk.write(&mut result.anchors, &mut kinds)?;
        result.anchor_bytes = 0;
    }
    if let Some(last) = padding {
        result.has_padding = true;
        if let Some(suffix) = suffix {
            result.projected_padding = Some((suffix, padding_count, last));
        } else {
            warn_verified_padding(segment.rollout_id(), padding_count, last);
        }
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::ItemComparison;
    use super::MAX_SUMMARY_SOURCE_BYTES;
    use super::UniqueRolloutValue;
    use super::check_summary_source_size;
    use super::compare_item_json;
    use super::has_canonical_compacted_header;
    use super::truncated_record_header;

    #[tokio::test]
    async fn history_window_decodes_the_selected_physical_root() {
        use codex_protocol::protocol::SessionMeta;
        use codex_protocol::protocol::SessionMetaLine;
        use codex_protocol::protocol::ThreadHistoryMode;
        use codex_rollout::RolloutItem;
        use codex_rollout::RolloutLine;

        let home = tempfile::tempdir().unwrap();
        let plain = home.path().join("selected.jsonl");
        let compressed = plain.with_extension("jsonl.zst");
        let mut clean = serde_json::to_vec(&RolloutLine {
            timestamp: "2026-07-16T00:00:00Z".to_string(),
            ordinal: Some(0),
            item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                meta: SessionMeta {
                    id: codex_protocol::ThreadId::new(),
                    history_mode: ThreadHistoryMode::Paginated,
                    ..Default::default()
                },
                git: None,
            })),
        })
        .unwrap();
        clean.push(b'\n');
        let damaged = [clean.as_slice(), &[0; 17]].concat();
        std::fs::write(
            &compressed,
            zstd::stream::encode_all(damaged.as_slice(), 1).unwrap(),
        )
        .unwrap();
        let captured = super::HistoryWindowRoot::capture(&plain).await.unwrap();
        assert_eq!(captured.path, compressed);
        // A plain sibling appearing after selection must not supply clean decoded
        // lines while the physical verification is bound to the compressed file.
        std::fs::write(&plain, &clean).unwrap();
        let Err(error) = super::load_selected_window(&plain, Some(captured), None).await else {
            panic!("the plain sibling must not hide a damaged selected archive");
        };
        assert!(
            error.to_string().contains("unterminated zero bytes"),
            "{error}"
        );
        let lines = super::LocalThreadStore::load_history_window_lines(&plain, None)
            .await
            .unwrap();
        assert_eq!(lines.len(), 1);
        std::fs::remove_file(&plain).unwrap();
        std::fs::write(
            &compressed,
            zstd::stream::encode_all(clean.as_slice(), 1).unwrap(),
        )
        .unwrap();
        assert_eq!(
            super::LocalThreadStore::load_history_window_lines(&plain, None)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(!plain.exists());
        std::fs::remove_file(&compressed).unwrap();
        assert!(
            super::LocalThreadStore::load_history_window_lines(&plain, None)
                .await
                .is_err()
        );
    }

    #[test]
    fn compacted_ancestor_record_limits_preserve_validation_and_cutoffs() {
        use codex_protocol::ThreadId;
        use codex_protocol::protocol::SessionMeta;
        use codex_protocol::protocol::SessionMetaLine;
        use codex_rollout::RolloutItem;
        use codex_rollout::RolloutLine;
        use std::io::Write;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let home = tempfile::tempdir().unwrap();
        let id = ThreadId::new();
        let prefix = b"{\"timestamp\":\"2026-07-16T00:00:00Z\",\"ordinal\":1,\"type\":\"compacted\",\"payload\":{\"message\":\"";
        let other_prefix = b"{\"timestamp\":\"2026-07-16T00:00:00Z\",\"ordinal\":1,\"type\":\"event_msg\",\"payload\":{\"message\":\"";
        let bad_type_prefix = b"{\"timestamp\":\"2026-07-16T00:00:00Z\",\"ordinal\":1,\"type\":\"compacted\",\"payload\":{\"message\":false,\"ignored\":\"";
        let suffix = b"\"}}\n";
        let invalid_suffix = b"\"} \n";
        let duplicate_suffix = b"\"},\"payload\":null}\n";
        for compressed in [false, true] {
            for (line_size, malformed, compacted, bad_type, duplicate, accepted) in [
                (
                    super::MAX_SCAN_RECORD_BYTES,
                    false,
                    true,
                    false,
                    false,
                    true,
                ),
                (
                    super::MAX_SCAN_RECORD_BYTES + 1,
                    false,
                    true,
                    false,
                    false,
                    true,
                ),
                (
                    super::MAX_SCAN_RECORD_BYTES + 1,
                    true,
                    true,
                    false,
                    false,
                    false,
                ),
                (
                    super::MAX_SCAN_RECORD_BYTES + 1,
                    false,
                    true,
                    true,
                    false,
                    false,
                ),
                (
                    super::MAX_SCAN_RECORD_BYTES + 1,
                    false,
                    true,
                    false,
                    true,
                    false,
                ),
                (
                    super::MAX_SCAN_RECORD_BYTES + 1,
                    false,
                    false,
                    false,
                    false,
                    false,
                ),
                (
                    super::MAX_COMPACTED_RECORD_BYTES,
                    false,
                    true,
                    false,
                    false,
                    true,
                ),
                (
                    super::MAX_COMPACTED_RECORD_BYTES + 1,
                    false,
                    true,
                    false,
                    false,
                    false,
                ),
            ] {
                let plain = home.path().join("source.jsonl");
                let mut file = std::io::BufWriter::new(std::fs::File::create(&plain).unwrap());
                serde_json::to_writer(
                    &mut file,
                    &RolloutLine {
                        timestamp: "2026-07-16T00:00:00Z".to_string(),
                        ordinal: Some(0),
                        item: RolloutItem::SessionMeta(Box::new(SessionMetaLine {
                            meta: SessionMeta {
                                id,
                                ..Default::default()
                            },
                            git: None,
                        })),
                    },
                )
                .unwrap();
                file.write_all(b"\n").unwrap();
                let selected_prefix: &[u8] = if bad_type {
                    bad_type_prefix
                } else if compacted {
                    prefix
                } else {
                    other_prefix
                };
                file.write_all(selected_prefix).unwrap();
                let selected_suffix: &[u8] = if malformed {
                    invalid_suffix
                } else if duplicate {
                    duplicate_suffix
                } else {
                    suffix
                };
                let mut remaining = line_size - selected_prefix.len() - selected_suffix.len();
                let chunk = [b'x'; 8192];
                while remaining > 0 {
                    let count = remaining.min(chunk.len());
                    file.write_all(&chunk[..count]).unwrap();
                    remaining -= count;
                }
                file.write_all(selected_suffix).unwrap();
                file.flush().unwrap();
                drop(file);
                let decoded_size = std::fs::metadata(&plain).unwrap().len();
                let path = if compressed {
                    let path = home.path().join("source.jsonl.zst");
                    let mut encoder =
                        zstd::stream::write::Encoder::new(std::fs::File::create(&path).unwrap(), 0)
                            .unwrap();
                    std::io::copy(&mut std::fs::File::open(&plain).unwrap(), &mut encoder).unwrap();
                    encoder.finish().unwrap();
                    path
                } else {
                    plain.clone()
                };
                let identity = super::file_identity(&std::fs::metadata(&path).unwrap()).unwrap();
                let mut segment = super::RolloutLineageSegment {
                    thread_id: id,
                    rollout_id: id,
                    segment_id: None,
                    rollout_path: path,
                    start_ordinal: 0,
                    physical_start_ordinal: 0,
                    history_page_visible: true,
                    history_page_start: None,
                    end_ordinal_exclusive: Some(2),
                    jsonl_end_byte_offset: Some(decoded_size),
                    end_byte_offset: Some(decoded_size),
                    byte_boundary_recorded: true,
                    physical_size: Some(identity.size()),
                    filter_texts: Vec::new(),
                    goal_supervisor_provenance: Default::default(),
                    uses_history_base: false,
                    uses_fork_boundary: false,
                };
                let guard = super::ReferenceSourceGuard {
                    identity,
                    predecessor: None,
                };
                let stop = Arc::new(AtomicBool::new(false));
                let scan = |segment: &super::RolloutLineageSegment| {
                    super::scan_source(
                        segment,
                        None,
                        true,
                        None,
                        true,
                        &stop,
                        None,
                        Some(&guard),
                        false,
                    )
                    .unwrap()
                    .is_some()
                };
                assert_eq!(
                    scan(&segment),
                    accepted,
                    "compressed={compressed}, line_size={line_size}, malformed={malformed}, compacted={compacted}, bad_type={bad_type}, duplicate={duplicate}"
                );
                if accepted && line_size == super::MAX_SCAN_RECORD_BYTES + 1 {
                    let held = super::LARGE_COMPACTED_SCAN.lock().unwrap();
                    std::thread::scope(|scope| {
                        let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
                        let source = &segment;
                        let source_guard = &guard;
                        let stop = &stop;
                        let mut workers = Vec::new();
                        for _ in 0..2 {
                            let waiting_tx = waiting_tx.clone();
                            workers.push(scope.spawn(move || {
                                super::LARGE_SCAN_WAIT_NOTIFY.with(|slot| {
                                    *slot.borrow_mut() = Some(waiting_tx);
                                });
                                super::scan_source(
                                    source,
                                    None,
                                    true,
                                    None,
                                    true,
                                    stop,
                                    None,
                                    Some(source_guard),
                                    false,
                                )
                                .unwrap()
                                .is_some()
                            }));
                        }
                        for _ in 0..2 {
                            waiting_rx
                                .recv_timeout(std::time::Duration::from_secs(30))
                                .expect("both oversized scans must wait for the lock");
                        }
                        drop(held);
                        for worker in workers {
                            assert!(worker.join().unwrap(), "concurrent scan must succeed");
                        }
                    });

                    let held = super::LARGE_COMPACTED_SCAN.lock().unwrap();
                    let cancelled = Arc::new(AtomicBool::new(false));
                    std::thread::scope(|scope| {
                        let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
                        let (done_tx, done_rx) = std::sync::mpsc::channel();
                        let worker_stop = cancelled.clone();
                        let source = &segment;
                        let source_guard = &guard;
                        scope.spawn(move || {
                            super::LARGE_SCAN_WAIT_NOTIFY.with(|slot| {
                                *slot.borrow_mut() = Some(waiting_tx);
                            });
                            let result = super::scan_source(
                                source,
                                None,
                                true,
                                None,
                                true,
                                &worker_stop,
                                None,
                                Some(source_guard),
                                false,
                            );
                            done_tx
                                .send(matches!(result, Err(error) if error.kind() == std::io::ErrorKind::Other))
                                .unwrap();
                        });
                        waiting_rx
                            .recv_timeout(std::time::Duration::from_secs(30))
                            .expect("oversized scan must wait for the lock");
                        cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
                        assert!(
                            done_rx
                                .recv_timeout(std::time::Duration::from_secs(10))
                                .expect("cancelled waiter must return while the lock is held"),
                            "cancelled waiter must return an error"
                        );
                        drop(held);
                    });

                    segment.jsonl_end_byte_offset = Some(decoded_size + 1);
                    assert!(!scan(&segment), "incorrect byte cutoff must fail");
                    segment.jsonl_end_byte_offset = Some(decoded_size);
                    segment.end_ordinal_exclusive = Some(1);
                    assert!(!scan(&segment), "incorrect ordinal cutoff must fail");
                    segment.end_ordinal_exclusive = Some(2);
                    let old = home.path().join(if compressed {
                        "old-source.jsonl.zst"
                    } else {
                        "old-source.jsonl"
                    });
                    std::fs::rename(&segment.rollout_path, &old).unwrap();
                    std::fs::copy(&old, &segment.rollout_path).unwrap();
                    assert!(!scan(&segment), "replaced source identity must fail");
                }
            }
        }
    }

    #[test]
    fn missing_reference_error_mapping_requires_exact_resolver_format() {
        use crate::ThreadStoreError;
        let id = codex_protocol::ThreadId::new();
        let invalid = |message: String| ThreadStoreError::InvalidRequest { message };
        assert!(super::is_missing_reference_lineage_error(&invalid(
            format!("invalid paginated history lineage for {id}: missing source rollout")
        )));
        for error in [
            invalid(format!(
                "invalid paginated history lineage for {id}: corrupt source rollout"
            )),
            invalid(
                "invalid paginated history lineage for not-a-thread: missing source rollout"
                    .to_string(),
            ),
            invalid(format!(
                "invalid paginated history lineage for {id}: missing source rollout extra"
            )),
            ThreadStoreError::Internal {
                message: "history scan cancelled".to_string(),
            },
            ThreadStoreError::Retryable {
                message: "history scan cancelled".to_string(),
            },
        ] {
            assert!(
                !super::is_missing_reference_lineage_error(&error),
                "unexpected mapping: {error:?}"
            );
        }
    }

    #[test]
    fn reference_backed_scan_checks_descriptor_and_both_cutoffs() {
        use codex_protocol::SegmentId;
        use codex_protocol::ThreadId;
        use codex_protocol::protocol::EventMsg;
        use codex_protocol::protocol::RolloutReferenceItem;
        use codex_protocol::protocol::SessionMeta;
        use codex_protocol::protocol::SessionMetaLine;
        use codex_protocol::protocol::TurnStartedEvent;
        use codex_rollout::RolloutItem;
        use codex_rollout::RolloutLine;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let home = tempfile::tempdir().unwrap();
        let id = ThreadId::new();
        let meta = SessionMeta {
            id,
            segment_id: Some(SegmentId::new()),
            ..Default::default()
        };
        let predecessor_id = SegmentId::new();
        let reference = RolloutReferenceItem {
            rollout_id: Some(id),
            rollout_path: home.path().join("predecessor.jsonl"),
            thread_id: Some(id),
            rollout_timestamp: None,
            segment_id: Some(predecessor_id),
            max_depth: codex_protocol::protocol::DEFAULT_ROLLOUT_REFERENCE_DEPTH,
            nth_user_message: None,
            compacted_replacement_history_filter_texts: None,
        };
        let records = [
            RolloutItem::SessionMeta(Box::new(SessionMetaLine { meta, git: None })),
            RolloutItem::RolloutReference(reference),
            RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
                client_turn_id: None,
                turn_id: "turn".to_string(),
                root_turn_id: None,
                turn_attribution: None,
                trace_id: None,
                started_at: None,
                model_context_window: None,
                collaboration_mode_kind: Default::default(),
            })),
        ];
        let mut bytes = Vec::new();
        let mut after_reference = 0_u64;
        for (ordinal, item) in records.into_iter().enumerate() {
            let line = RolloutLine {
                timestamp: "2026-07-16T00:00:00Z".to_string(),
                ordinal: Some(ordinal as u64),
                item,
            };
            bytes.extend(serde_json::to_vec(&line).unwrap());
            bytes.push(b'\n');
            if ordinal == 1 {
                after_reference = bytes.len() as u64;
            }
        }
        let path = home.path().join("source.jsonl.zst");
        std::fs::write(&path, zstd::encode_all(bytes.as_slice(), 0).unwrap()).unwrap();
        let identity = super::file_identity(&std::fs::metadata(&path).unwrap()).unwrap();
        let mut segment = super::RolloutLineageSegment {
            thread_id: id,
            rollout_id: id,
            segment_id: None,
            rollout_path: path.clone(),
            start_ordinal: 0,
            physical_start_ordinal: 0,
            history_page_visible: true,
            history_page_start: None,
            end_ordinal_exclusive: Some(3),
            jsonl_end_byte_offset: None,
            end_byte_offset: None,
            byte_boundary_recorded: false,
            physical_size: Some(identity.size()),
            filter_texts: Vec::new(),
            goal_supervisor_provenance: Default::default(),
            uses_history_base: false,
            uses_fork_boundary: false,
        };
        let mut predecessor = segment.clone();
        predecessor.segment_id = Some(predecessor_id);
        let guard = super::ReferenceSourceGuard {
            identity: identity.clone(),
            predecessor: Some(predecessor),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let scan = super::scan_source(
            &segment,
            None,
            true,
            None,
            true,
            &stop,
            None,
            Some(&guard),
            false,
        )
        .unwrap()
        .unwrap();
        assert!(scan.turns.iter().any(|event| matches!(event, super::SourceTurnEvent::Turn(2, owner, turn) if *owner == id && turn.turn_id == "turn")));
        let mut wrong = guard.clone();
        wrong.predecessor.as_mut().unwrap().segment_id = Some(SegmentId::new());
        assert!(
            super::scan_source(
                &segment,
                None,
                true,
                None,
                true,
                &stop,
                None,
                Some(&wrong),
                false
            )
            .unwrap()
            .is_none()
        );
        segment.jsonl_end_byte_offset = Some(after_reference);
        assert!(
            super::scan_source(
                &segment,
                None,
                true,
                None,
                true,
                &stop,
                None,
                Some(&guard),
                false
            )
            .unwrap()
            .is_none()
        );
        segment.end_ordinal_exclusive = Some(2);
        let scan = super::scan_source(
            &segment,
            None,
            true,
            None,
            true,
            &stop,
            None,
            Some(&guard),
            false,
        )
        .unwrap()
        .unwrap();
        assert!(scan.turns.is_empty());
        segment.jsonl_end_byte_offset = None;
        let mut corrupted = std::fs::read(&path).unwrap();
        corrupted.extend_from_slice(b"not a zstd frame");
        std::fs::write(&path, corrupted).unwrap();
        let mut corrupted_guard = guard.clone();
        corrupted_guard.identity =
            super::file_identity(&std::fs::metadata(&path).unwrap()).unwrap();
        assert!(
            !matches!(
                super::scan_source(
                    &segment,
                    None,
                    true,
                    None,
                    true,
                    &stop,
                    None,
                    Some(&corrupted_guard),
                    false
                ),
                Ok(Some(_))
            ),
            "corrupt compressed tail must not be accepted"
        );
        std::fs::rename(&path, home.path().join("old.zst")).unwrap();
        std::fs::write(&path, zstd::encode_all(bytes.as_slice(), 0).unwrap()).unwrap();
        assert!(
            super::scan_source(
                &segment,
                None,
                true,
                None,
                true,
                &stop,
                None,
                Some(&guard),
                false
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn scan_reader_checks_cancellation_during_drain() {
        use std::io::Read;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        struct CancelAfterFirstRead(Arc<AtomicBool>);
        impl Read for CancelAfterFirstRead {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                buffer[0] = 1;
                self.0.store(true, Ordering::Relaxed);
                Ok(1)
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let mut reader = super::ScanReader {
            inner: CancelAfterFirstRead(stop.clone()),
            stop,
        };
        let error = std::io::copy(&mut reader, &mut std::io::sink()).expect_err("cancelled drain");
        assert!(error.to_string().contains("cancelled"));
    }

    #[test]
    fn truncated_retry_requires_an_unambiguous_ordinal() {
        let truncated_record_ordinal = |bytes: &[u8]| {
            truncated_record_header(bytes, /*check_kind*/ false).map(|h| h.0)
        };
        assert_eq!(
            truncated_record_ordinal(b"{\"ordinal\":7,\"payload\":{\"text\":\"partial\n"),
            Some(7)
        );
        assert_eq!(truncated_record_ordinal(b"{\"payload\":\"partial\n"), None);
        assert_eq!(truncated_record_ordinal(b"{\"ordinal\":7}"), None);
        assert_eq!(
            truncated_record_ordinal(b"{\"ordinal\":7,\"payload\":!}\n"),
            None
        );
        assert_eq!(
            truncated_record_ordinal(b"{\"ordinal\":7,\"ordinal\":8,\"payload\":\"partial\n"),
            None
        );
    }

    #[test]
    fn padding_neighbors_require_terminated_records_within_the_normal_limit() {
        let stop = std::sync::atomic::AtomicBool::new(false);
        let mut line = br#"{"ordinal":7,"timestamp":"2025-01-01T00:00:00Z","type":"event_msg","payload":{"type":"agent_message","message":"ok"}}"#.to_vec();
        assert_eq!(super::padding_neighbor_ordinal(&line, &stop).unwrap(), None);
        line.push(b'\n');
        assert_eq!(
            super::padding_neighbor_ordinal(&line, &stop).unwrap(),
            Some(7)
        );
        let cancelled = std::sync::atomic::AtomicBool::new(true);
        let error = super::padding_neighbor_ordinal(&line, &cancelled).unwrap_err();
        assert_eq!(error.to_string(), "history scan cancelled");
        assert!(super::scan_conflict(&error).is_none());
        line.pop();
        line.resize(super::MAX_SCAN_RECORD_BYTES, b' ');
        line.push(b'\n');
        assert_eq!(super::padding_neighbor_ordinal(&line, &stop).unwrap(), None);
    }

    #[test]
    fn predecessor_retry_requires_a_complete_event_inside_the_recorded_cutoff() {
        use super::RolloutLineageSegment;
        use super::scan_source;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let home = tempfile::tempdir().unwrap();
        let id = codex_protocol::ThreadId::new();
        let stop = Arc::new(AtomicBool::new(false));
        let meta = "{\"ordinal\":0,\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"session_meta\",\"payload\":{}}\n";
        let event = |ordinal| {
            format!(
                "{{\"ordinal\":{ordinal},\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"agent_message\",\"message\":\"complete\"}}}}\n"
            )
        };
        let first = event(1);
        let retry = event(2);
        let gap = event(3);
        let partial = "{\"ordinal\":2,\"type\":\"event_msg\",\"payload\":\"partial\n";
        let structural = "{\"ordinal\":2,\"type\":\"rollout_reference\",\"payload\":\"partial\n";
        let invalid = "{\"ordinal\":2,\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"event_msg\",\"payload\":{}}\n";
        let duplicate = "{\"ordinal\":2,\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"agent_message\",\"message\":\"complete\",\"extra\":[{\"id\":1,\"id\":2}]}}\n";
        let first_partial = "{\"ordinal\":1,\"type\":\"event_msg\",\"payload\":\"partial\n";
        let unnumbered = "{\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"agent_message\",\"message\":\"legacy\"}}\n";
        assert!(
            codex_rollout::parse_rollout_line_bytes(unnumbered.as_bytes())
                .unwrap()
                .ordinal
                .is_none()
        );
        let zeros = "\0".repeat(4096 - meta.len() - first.len());
        let padded = format!("{first}{zeros}\n");
        let duplicate_first = duplicate.replace("\"ordinal\":2", "\"ordinal\":1");
        for (body, end_ordinal, trim, accepted) in [
            (format!("{first}{partial}{retry}"), 3, 0, true),
            (format!("{first}{partial}{retry}"), 4, 0, false),
            (format!("{first}{partial}{retry}"), 3, 1, false),
            (format!("{first}{partial}{retry}"), 2, retry.len(), false),
            (format!("{first}{partial}"), 3, 0, false),
            (format!("{first}{partial}{gap}"), 4, 0, false),
            (format!("{first}{partial}{invalid}"), 3, 0, false),
            (format!("{first}{partial}{duplicate}"), 3, 0, false),
            (format!("{first}{partial}{partial}{retry}"), 3, 0, false),
            (format!("{first}{structural}{retry}"), 3, 0, false),
            (format!("{first_partial}{first}"), 2, 0, false),
            (format!("{padded}{retry}"), 3, 0, true),
            (format!("{padded}{retry}{gap}"), 3, gap.len(), true),
            (format!("{padded}{retry}"), 4, 0, false),
            (format!("{padded}{retry}"), 2, 0, false),
            (format!("{padded}{retry}"), 3, 1, false),
            (format!("{padded}{retry}"), 2, retry.len(), false),
            (format!("{padded}{retry}"), 2, retry.len() + 1, false),
            (
                format!("{padded}{retry}"),
                2,
                retry.len() + zeros.len() + 1,
                true,
            ),
            (
                format!("{padded}{first}"),
                2,
                first.len() + zeros.len() + 1,
                false,
            ),
            (padded.clone(), 2, zeros.len() + 1, true),
            (padded.clone(), 3, 0, false),
            (format!("{padded}{gap}"), 4, 0, false),
            (format!("{padded}{first}"), 2, 0, false),
            (format!("{padded}{duplicate}"), 3, 0, false),
            (format!("{padded}{invalid}"), 3, 0, false),
            (format!("{padded}{unnumbered}"), 3, 0, false),
            (format!("{padded}\n{retry}"), 3, 0, false),
            (format!("{duplicate_first}\n{retry}"), 3, 0, false),
            (format!("{first}\0\n{retry}"), 3, 0, false),
            (format!("{first}X{}\n{retry}", &zeros[1..]), 3, 0, false),
            (format!("\n{first}{retry}"), 3, 0, false),
        ] {
            let contents = format!("{meta}{body}");
            let end = (contents.len() - trim) as u64;
            for compressed in [false, true] {
                let (path, bytes) = if compressed {
                    (
                        home.path().join("ancestor.jsonl.zst"),
                        zstd::encode_all(contents.as_bytes(), 0).unwrap(),
                    )
                } else {
                    (
                        home.path().join("ancestor.jsonl"),
                        contents.as_bytes().to_vec(),
                    )
                };
                std::fs::write(&path, &bytes).unwrap();
                let segment = RolloutLineageSegment {
                    thread_id: id,
                    rollout_id: codex_protocol::ThreadId::new(),
                    segment_id: None,
                    rollout_path: path.clone(),
                    start_ordinal: 1,
                    physical_start_ordinal: 1,
                    history_page_visible: true,
                    history_page_start: None,
                    end_ordinal_exclusive: Some(end_ordinal),
                    end_byte_offset: Some(end),
                    jsonl_end_byte_offset: Some(end),
                    byte_boundary_recorded: true,
                    physical_size: Some(bytes.len() as u64),
                    filter_texts: Vec::new(),
                    goal_supervisor_provenance: Default::default(),
                    uses_history_base: false,
                    uses_fork_boundary: false,
                };
                let scan = scan_source(&segment, None, true, None, true, &stop, None, None, false);
                let verified = match scan {
                    Ok(scan) => scan.is_some(),
                    Err(error) => {
                        assert!(matches!(super::scan_conflict(&error),
                            Some(crate::ThreadStoreError::Conflict { message }) if message.contains("JSONL byte")));
                        false
                    }
                };
                assert_eq!(verified, accepted, "{body:?}, {end_ordinal}, {trim}");
                assert_eq!(std::fs::read(path).unwrap(), bytes);
            }
        }
    }

    #[test]
    fn bounded_frozen_snapshot_preserves_forward_ordinal_gaps() {
        use super::RolloutLineageSegment;
        use super::scan_source;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let home = tempfile::tempdir().expect("temporary history");
        let path = home.path().join("snapshot.jsonl");
        let thread_id = codex_protocol::ThreadId::new();
        let snapshot_id = codex_protocol::ThreadId::new();
        let stop = Arc::new(AtomicBool::new(false));

        for (rollout_id, ordinals, trim_bytes, expected) in [
            (snapshot_id, [0, 2, 3], 0, true),
            (thread_id, [0, 2, 3], 0, false),
            (snapshot_id, [0, 2, 2], 0, false),
            (snapshot_id, [0, 2, 1], 0, false),
            (snapshot_id, [0, 2, 3], 1, false),
        ] {
            let contents: String = ordinals
                .into_iter()
                .map(|ordinal| {
                    format!(
                        "{{\"ordinal\":{ordinal},\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"session_meta\",\"payload\":{{}}}}\n"
                    )
                })
                .collect();
            std::fs::write(&path, &contents).expect("write snapshot");
            let size = contents.len() as u64;
            let boundary = size - trim_bytes;
            let segment = RolloutLineageSegment {
                thread_id,
                rollout_id,
                segment_id: None,
                rollout_path: path.clone(),
                start_ordinal: 0,
                physical_start_ordinal: 0,
                history_page_visible: true,
                history_page_start: None,
                end_ordinal_exclusive: Some(4),
                end_byte_offset: Some(boundary),
                jsonl_end_byte_offset: Some(boundary),
                byte_boundary_recorded: true,
                physical_size: Some(size),
                filter_texts: Vec::new(),
                goal_supervisor_provenance: Default::default(),
                uses_history_base: false,
                uses_fork_boundary: false,
            };
            let scan = scan_source(&segment, None, true, None, true, &stop, None, None, false)
                .expect("scan snapshot");
            assert_eq!(scan.is_some(), expected, "{ordinals:?}, trim={trim_bytes}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn guarded_root_retry_requires_matching_ordinal_and_complete_successor() {
        use super::RolloutLineageSegment;
        use super::RootReadGuard;
        use super::file_identity;
        use super::scan_source;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let home = tempfile::tempdir().expect("temporary history");
        let path = home.path().join("root.jsonl");
        let id = codex_protocol::ThreadId::new();
        let record = |ordinal| {
            format!(
                "{{\"ordinal\":{ordinal},\"timestamp\":\"2025-01-01T00:00:00Z\",\"type\":\"session_meta\",\"payload\":{{}}}}\n"
            )
        };
        for (partial, successor, expected) in [
            ("{\"ordinal\":1,\"payload\":\"partial\n", Some(1), true),
            ("{\"ordinal\":2,\"payload\":\"partial\n", Some(1), false),
            ("{\"ordinal\":1,\"payload\":\"partial\n", Some(2), false),
            ("{\"ordinal\":1,\"payload\":\"partial\n", None, false),
        ] {
            let contents = format!(
                "{}{}{}",
                record(0),
                partial,
                successor.map(record).unwrap_or_default()
            );
            std::fs::write(&path, contents).expect("write root");
            let metadata = std::fs::metadata(&path).expect("root metadata");
            let identity = file_identity(&metadata).expect("root identity");
            let segment = RolloutLineageSegment {
                thread_id: id,
                rollout_id: id,
                segment_id: None,
                rollout_path: path.clone(),
                start_ordinal: 0,
                physical_start_ordinal: 0,
                history_page_visible: true,
                history_page_start: None,
                end_ordinal_exclusive: None,
                jsonl_end_byte_offset: None,
                end_byte_offset: None,
                byte_boundary_recorded: false,
                physical_size: Some(metadata.len()),
                filter_texts: Vec::new(),
                goal_supervisor_provenance: Default::default(),
                uses_history_base: false,
                uses_fork_boundary: false,
            };
            let guard = RootReadGuard {
                identity,
                require_exact_identity: true,
                expected_digest: None,
                padding_checkpoint: super::PaddingCheckpoint::Absent,
            };
            let scan = scan_source(
                &segment,
                Some(""),
                true,
                None,
                true,
                &Arc::new(AtomicBool::new(false)),
                Some(&guard),
                None,
                false,
            )
            .expect("scan root");
            assert_eq!(
                scan.is_some(),
                expected,
                "partial={partial:?}, successor={successor:?}"
            );
        }
    }

    #[test]
    fn compacted_envelope_rejects_duplicate_known_fields() {
        let bytes = br#"{"timestamp":"2026-07-16T00:00:00Z","ordinal":1,"type":"compacted","payload":{"message":"x"},"ordinal":2}"#;
        assert!(has_canonical_compacted_header(bytes));
        assert!(serde_json::from_slice::<UniqueRolloutValue>(bytes).is_err());
    }

    #[test]
    fn item_comparison_accepts_only_known_missing_null_defaults() {
        for (missing, null) in [
            (
                br#"{"type":"mcpToolCall","id":"m"}"#.as_slice(),
                br#"{"type":"mcpToolCall","id":"m","environmentId":null}"#.as_slice(),
            ),
            (
                br#"{"type":"agentMessage","id":"a","text":"answer"}"#.as_slice(),
                br#"{"type":"agentMessage","id":"a","text":"answer","moderation":null}"#.as_slice(),
            ),
        ] {
            assert!(matches!(
                compare_item_json(missing, null),
                ItemComparison::Equivalent
            ));
            assert!(matches!(
                compare_item_json(null, missing),
                ItemComparison::Equivalent
            ));
        }
        let one = br#"{"type":"mcpToolCall","id":"m","environmentId":"one"}"#;
        let two = br#"{"type":"mcpToolCall","id":"m","environmentId":"two"}"#;
        assert!(matches!(
            compare_item_json(one, one),
            ItemComparison::Equivalent
        ));
        assert!(matches!(
            compare_item_json(one, two),
            ItemComparison::Contradict
        ));
        assert!(matches!(
            compare_item_json(
                br#"{"type":"agentMessage","id":"a","moderation":null}"#,
                br#"{"type":"agentMessage","id":"a","moderation":{"decision":"blocked"}}"#
            ),
            ItemComparison::Contradict
        ));
        assert!(matches!(
            compare_item_json(
                br#"{"type":"agentMessage","id":"a","text":"old"}"#,
                br#"{"type":"agentMessage","id":"a","text":"new","moderation":null}"#
            ),
            ItemComparison::Contradict
        ));
        assert!(matches!(
            compare_item_json(
                br#"{"type":"agentMessage","id":"a","future":1}"#,
                br#"{"type":"agentMessage","id":"a"}"#
            ),
            ItemComparison::Uncertain
        ));
        assert!(matches!(
            compare_item_json(
                br#"{"type":"agentMessage","id":"a","id":"b"}"#,
                br#"{"type":"agentMessage","id":"a"}"#
            ),
            ItemComparison::Uncertain
        ));
    }

    #[test]
    fn summary_source_size_limit_reports_availability() {
        assert!(check_summary_source_size(MAX_SUMMARY_SOURCE_BYTES).is_ok());
        let error = check_summary_source_size(MAX_SUMMARY_SOURCE_BYTES + 1).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::OutOfMemory);
        assert!(error.to_string().contains("64 MiB limit"));
    }
}
