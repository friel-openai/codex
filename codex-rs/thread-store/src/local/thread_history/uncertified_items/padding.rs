//! A matching EOF alone cannot exclude replacement of records lost in an interrupted write.
//! Compare the committed turn and item rows with the surviving numbered suffix as well.

use std::collections::HashMap;

use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::project_rollout_line;
use codex_protocol::protocol::HistoryPosition;
use futures::TryStreamExt;
use sha2::Digest;
use sha2::Sha256;

use super::super::sqlite_integer;
use super::super::turn_status;
use super::LocalThreadStore;
use super::ThreadStoreError;
use super::ThreadStoreResult;
use super::thread_history_error;

/// Only accumulated for a committed suffix crossing a zero-filled line.
pub(super) struct ProjectedPadding {
    pub(super) start: u64,
    first_ordinal: u64,
    pub(super) checkpoint: HistoryPosition,
    records: HashMap<u64, ProjectedRecord>,
}

/// A turn coordinate or immutable item recorded at one ordinal. Ambiguous updates
/// and realtime rows cannot be reconciled by this reader and are rejected.
enum ProjectedRecord {
    Start(String, u64),
    End(String, u64, &'static str, Option<String>),
    Item(String, String, [u8; 32]),
}

impl ProjectedPadding {
    pub(super) fn new(start: u64, first_ordinal: u64, checkpoint: HistoryPosition) -> Self {
        Self {
            start,
            first_ordinal,
            checkpoint,
            records: HashMap::new(),
        }
    }

    pub(super) fn record(
        &mut self,
        bytes: &[u8],
        ordinal: u64,
        start: u64,
        end: u64,
    ) -> Option<()> {
        // Do not retain a second unbounded copy of a long or damaged suffix.
        if end - self.start > super::MAX_SUMMARY_SOURCE_BYTES as u64 {
            return None;
        }
        serde_json::from_slice::<super::UnambiguousRetry>(bytes).ok()?;
        let line = codex_rollout::parse_rollout_line_bytes(bytes).ok()?;
        let changes = project_rollout_line(&line);
        if !changes.removed_turn_ids.is_empty() {
            return None;
        }
        for turn in changes.changed_turns {
            let record = if turn.status == TurnStatus::InProgress {
                ProjectedRecord::Start(turn.turn_id, start)
            } else {
                let error = turn
                    .error
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .ok()?;
                ProjectedRecord::End(turn.turn_id, end, turn_status(&turn.status), error)
            };
            if self.records.insert(ordinal, record).is_some() {
                return None;
            }
        }
        for change in changes.changed_items {
            let payload = serde_json::to_vec(&change.item.payload).ok()?;
            let record = ProjectedRecord::Item(
                change.turn_id,
                change.item.id().to_owned(),
                Sha256::digest(payload).into(),
            );
            if self.records.insert(ordinal, record).is_some() {
                return None;
            }
        }
        Some(())
    }

    /// Read the checkpoint and all affected rows in a single SQLite snapshot.
    /// Byte offsets restart at rotation, but ordinals span the whole thread.
    pub(super) async fn verify(
        mut self,
        store: &LocalThreadStore,
        root_start: u64,
    ) -> ThreadStoreResult<()> {
        let conflict = || ThreadStoreError::Conflict {
            message: format!(
                "could not read the selected rollout: rollout {} at JSONL byte {}: committed history rows disagree with surviving records; preserve both the rollout and projection",
                self.checkpoint.thread_id, self.start
            ),
        };
        let mut rows = sqlx::query_as::<
            _,
            (
                String,
                Option<i64>,
                Option<i64>,
                String,
                Option<String>,
                Option<String>,
            ),
        >(
            r#"
SELECT 'checkpoint', next_rollout_ordinal, next_rollout_byte_offset, '', NULL, NULL
FROM thread_history_projection_state WHERE thread_id = ?1
UNION ALL
SELECT 'start', rollout_ordinal, rollout_byte_offset, turn_id, NULL, NULL
FROM thread_turns WHERE thread_id = ?1 AND
    (rollout_ordinal >= ?2 OR (rollout_ordinal >= ?3 AND rollout_byte_offset >= ?4))
UNION ALL
SELECT 'end', rollout_end_ordinal, rollout_end_byte_offset, turn_id, status, error_json
FROM thread_turns WHERE thread_id = ?1 AND
    (rollout_end_ordinal >= ?2 OR (rollout_end_ordinal >= ?3 AND rollout_end_byte_offset > ?4)
     OR (rollout_ordinal >= ?2 AND status <> 'inProgress'))
UNION ALL
SELECT 'item', rollout_ordinal, updated_at_ordinal, turn_id, item_id, item_json
FROM thread_items WHERE thread_id = ?1 AND (rollout_ordinal >= ?2 OR updated_at_ordinal >= ?2)
UNION ALL
SELECT 'realtime', rollout_ordinal, NULL, '', NULL, NULL
FROM thread_realtime_items WHERE thread_id = ?1 AND rollout_ordinal >= ?2
"#,
        )
        .bind(self.checkpoint.thread_id.to_string())
        .bind(sqlite_integer(self.first_ordinal, "padding successor")?)
        .bind(sqlite_integer(root_start, "root ordinal")?)
        .bind(sqlite_integer(self.start, "padding offset")?)
        .fetch(store.thread_history_db().await?);
        let mut verified = false;
        while let Some((kind, ordinal, coordinate, turn, detail, payload)) =
            rows.try_next().await.map_err(thread_history_error)?
        {
            let ordinal = ordinal
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(conflict)?;
            let coordinate = coordinate
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(conflict)?;
            if kind == "checkpoint" {
                verified = ordinal == self.checkpoint.end_ordinal_exclusive
                    && coordinate == self.checkpoint.end_byte_offset;
                continue;
            }
            let matches = match (kind.as_str(), self.records.remove(&ordinal)) {
                ("start", Some(ProjectedRecord::Start(id, byte))) => {
                    turn == id && coordinate == byte
                }
                ("end", Some(ProjectedRecord::End(id, byte, status, error))) => {
                    turn == id
                        && coordinate == byte
                        && detail.as_deref() == Some(status)
                        && payload == error
                }
                ("item", Some(ProjectedRecord::Item(id, item, digest))) => {
                    turn == id
                        && coordinate == ordinal
                        && detail.as_ref() == Some(&item)
                        && payload.is_some_and(|json| {
                            <[u8; 32]>::from(Sha256::digest(json.as_bytes())) == digest
                        })
                }
                _ => false,
            };
            if !matches {
                return Err(conflict());
            }
        }
        if !verified || !self.records.is_empty() {
            return Err(conflict());
        }
        Ok(())
    }
}
