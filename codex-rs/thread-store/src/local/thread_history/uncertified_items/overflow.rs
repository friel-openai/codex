//! Snapshot-local anchor storage for histories that have no projection proof.
//! Unlike a scan cache, this database cannot outlive the verified snapshot.
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::sync::Arc;

use codex_protocol::ThreadId;
use futures::TryStreamExt;
use sqlx::Connection;
use sqlx::SqliteConnection;
use sqlx::sqlite::SqliteConnectOptions;
use tokio::sync::Mutex;

use super::super::read::SummaryKind;
use super::SourceItemAnchor;
use super::SourceTurnEvent;
use super::thread_history_error;
use crate::ThreadStoreResult;

/// SQLite opens a private, automatically deleted database for an empty name.
/// The only writers are blocking file scanners. No connection to either
/// durable store is shared with them.
#[derive(Clone)]
pub(in crate::local::thread_history) struct AnchorIndex(Arc<Mutex<SqliteConnection>>);

impl AnchorIndex {
    pub(super) async fn new() -> ThreadStoreResult<Self> {
        let options = SqliteConnectOptions::new()
            .filename("")
            .pragma("cache_size", "-4096");
        let mut db = SqliteConnection::connect_with(&options)
            .await
            .map_err(thread_history_error)?;
        sqlx::query("CREATE TABLE events (position INTEGER PRIMARY KEY, owner TEXT NOT NULL, turn TEXT NOT NULL, item TEXT NOT NULL, bytes INTEGER NOT NULL, kind TEXT NOT NULL)")
            .execute(&mut db).await.map_err(thread_history_error)?;
        Ok(Self(Arc::new(Mutex::new(db))))
    }

    /// Flush bounded batches from spawn_blocking. Any failed insert invalidates
    /// the entire request, not just the current source.
    pub(super) fn write(
        &self,
        anchors: &mut Vec<SourceItemAnchor>,
        kinds: &mut Vec<SummaryKind>,
    ) -> io::Result<()> {
        if anchors.len() != kinds.len() {
            return Err(io::Error::other("missing item type in source index"));
        }
        if anchors.is_empty() {
            return Ok(());
        }
        let mut insert = sqlx::QueryBuilder::<sqlx::Sqlite>::new("INSERT INTO events ");
        insert.push_values(
            anchors.drain(..).zip(kinds.drain(..)),
            |mut row, (a, kind)| {
                row.push_bind(a.ordinal as i64)
                    .push_bind(a.owner.to_string())
                    .push_bind(a.turn_id)
                    .push_bind(a.item_id)
                    .push_bind(a.payload_bytes as i64)
                    .push_bind(match kind {
                        SummaryKind::User => "user",
                        SummaryKind::FinalAgent => "final",
                        SummaryKind::LegacyAgent => "legacy",
                        SummaryKind::Other => "other",
                    });
            },
        );
        tokio::runtime::Handle::current().block_on(async {
            let mut db = self.0.lock().await;
            insert
                .build()
                .persistent(false)
                .execute(&mut *db)
                .await
                .map_err(io::Error::other)
        })?;
        Ok(())
    }

    pub(super) async fn finish(&self) -> ThreadStoreResult<Vec<SourceItemAnchor>> {
        let mut db = self.0.lock().await;
        sqlx::query("CREATE INDEX history_items ON events(turn, item, owner, position, bytes)")
            .execute(&mut *db)
            .await
            .map_err(thread_history_error)?;
        // Fork interruption normalization needs to know if *any* item from
        // the new owner precedes its first turn event.
        let mut first = Vec::new();
        let mut rows = sqlx::query_as::<_, (String, i64, String, String, i64)>(
            "SELECT owner, position, turn, item, bytes FROM events WHERE position IN (SELECT MIN(position) FROM events GROUP BY owner)")
            .fetch(&mut *db);
        while let Some((owner, ordinal, turn_id, item_id, bytes)) =
            rows.try_next().await.map_err(thread_history_error)?
        {
            first.push(SourceItemAnchor {
                owner: ThreadId::from_string(&owner).map_err(thread_history_error)?,
                ordinal: ordinal as u64,
                turn_id,
                item_id,
                payload_bytes: usize::try_from(bytes).map_err(thread_history_error)?,
            });
        }
        Ok(first)
    }

    pub(in crate::local::thread_history) async fn newest(&self) -> ThreadStoreResult<Option<u64>> {
        let mut db = self.0.lock().await;
        let newest: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(created) FROM (SELECT MIN(position) AS created FROM events GROUP BY turn, item, owner)"
        ).fetch_one(&mut *db).await.map_err(thread_history_error)?;
        Ok(newest.map(|n| n as u64))
    }

    /// At a turn boundary the reducer chooses by original position and latest
    /// kind. Between boundaries it sees the first user and last final message
    /// in event order. Keep every version of those IDs, including late updates.
    pub(in crate::local::thread_history) async fn summary_ids(
        &self,
        selected: &HashSet<String>,
        events: &[SourceTurnEvent],
    ) -> ThreadStoreResult<HashMap<String, HashSet<String>>> {
        let mut db = self.0.lock().await;
        let mut ids = HashMap::new();
        for turn in selected {
            let mut start = -1;
            let mut found = HashSet::new();
            let boundaries = events.iter().filter_map(|event| match event {
                SourceTurnEvent::Turn(ordinal, _, meta) if meta.turn_id == *turn => Some(*ordinal),
                _ => None,
            });
            for end in boundaries.chain(std::iter::once(i64::MAX as u64)) {
                let end = i64::try_from(end).map_err(thread_history_error)?;
                let candidates = sqlx::query_scalar::<_, String>(
                    r#"
WITH versions AS (
    SELECT item, MIN(position) AS created, MAX(position) AS updated
    FROM events WHERE turn=?1 AND position < ?3 GROUP BY item
), current AS (
    SELECT v.item, v.created, e.kind FROM versions v JOIN events e ON e.position = v.updated
), changes AS (
    SELECT item, position, kind FROM events WHERE turn=?1 AND position>?2 AND position<?3
)
SELECT item FROM (SELECT item FROM current WHERE kind='user' ORDER BY created LIMIT 1)
UNION SELECT item FROM (SELECT item FROM current WHERE kind='final' ORDER BY created DESC LIMIT 1)
UNION SELECT item FROM (SELECT item FROM current WHERE kind='legacy' ORDER BY created DESC LIMIT 1)
UNION SELECT item FROM (SELECT item FROM changes WHERE kind='user' ORDER BY position LIMIT 1)
UNION SELECT item FROM (SELECT item FROM changes WHERE kind='final' ORDER BY position DESC LIMIT 1)
                "#,
                )
                .bind(turn)
                .bind(start)
                .bind(end)
                .fetch_all(&mut *db)
                .await
                .map_err(thread_history_error)?;
                found.extend(candidates);
                start = end;
            }
            ids.insert(turn.clone(), found);
        }
        Ok(ids)
    }

    /// Creation order is scoped by owner and turn. Stream the aggregate so
    /// even a one-item page can include the last update of the first item.
    pub(in crate::local::thread_history) async fn visit(
        &self,
        query: AnchorQuery<'_>,
        mut accept: impl FnMut(SourceItemAnchor) -> bool,
    ) -> ThreadStoreResult<()> {
        let mut db = self.0.lock().await;
        let mut sql = sqlx::QueryBuilder::<sqlx::Sqlite>::new("");
        match query {
            AnchorQuery::Events(ids) => {
                sql.push("SELECT position,owner,turn,item,bytes FROM events");
                if let Some(ids) = ids {
                    sql.push(" WHERE (turn,item) IN (SELECT t.key,i.value FROM json_each(")
                        .push_bind(serde_json::to_string(ids).map_err(thread_history_error)?)
                        .push(") t, json_each(t.value) i)");
                }
                sql.push(" ORDER BY position");
            }
            AnchorQuery::Owners => {
                sql.push("SELECT MIN(position),owner,turn,'',0 FROM events GROUP BY turn,owner");
            }
            AnchorQuery::Creations {
                turn,
                item,
                descending,
            } => {
                sql.push("SELECT MIN(position),owner,turn,item,SUM(bytes) FROM events WHERE 1");
                if let Some(turn) = turn {
                    sql.push(" AND turn=").push_bind(turn.to_owned());
                }
                if let Some(item) = item {
                    sql.push(" AND item=").push_bind(item.to_owned());
                }
                sql.push(" GROUP BY turn,item,owner ORDER BY 1");
                if descending {
                    sql.push(" DESC");
                }
            }
        }
        let mut rows = sql
            .build_query_as::<(i64, String, String, String, i64)>()
            .fetch(&mut *db);
        while let Some((ordinal, owner, turn_id, item_id, bytes)) =
            rows.try_next().await.map_err(thread_history_error)?
        {
            if !accept(SourceItemAnchor {
                ordinal: ordinal as u64,
                owner: ThreadId::from_string(&owner).map_err(thread_history_error)?,
                turn_id,
                item_id,
                payload_bytes: usize::try_from(bytes).map_err(thread_history_error)?,
            }) {
                break;
            }
        }
        Ok(())
    }
}

/// Only the item selector orders by creation. Payload windows always use
/// physical event order so updates stay after their originals.
pub(in crate::local::thread_history) enum AnchorQuery<'a> {
    Events(Option<&'a HashMap<String, HashSet<String>>>),
    Owners,
    Creations {
        turn: Option<&'a str>,
        item: Option<&'a str>,
        descending: bool,
    },
}
