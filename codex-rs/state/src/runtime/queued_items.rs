use super::*;
use crate::MAX_QUEUE_ITEMS;
use crate::QueuedUserSubmissionRecord;
use crate::sqlite::SqlitePoolWriteExt;
use crate::sqlite::SqliteWriteQueryExt;
use sqlx::Connection;
use tokio::sync::Mutex;
use uuid::Uuid;

/// One attributed input in a native mailbox transaction. Only the receiver
/// interprets the serialized payload; it is never a queued user request.
pub struct NativeMail {
    pub message_id: String,
    pub submission_id: String,
    /// Binds an ID to one sender, recipient session and message.
    pub fingerprint: [u8; 32],
    pub payload: String,
}

/// IDs narrow the lookup, but only the receiver can recognize a matching
/// supervisor notification in the serialized envelope.
struct SupervisorErrorMatch {
    prefix: String,
    equivalent: fn(&str, &str) -> bool,
}

/// SQLite-backed persistence for durable, thread-scoped user messages.
#[derive(Clone)]
pub struct SqliteQueueStore {
    pool: Arc<SqlitePool>,
    change_version_connection: Arc<Mutex<Option<SqliteConnection>>>,
}

impl SqliteQueueStore {
    /// Commit before reporting acceptance. Only the first insert publishes to
    /// the live mailbox; retries must name the identical sender and envelope.
    pub async fn accept_native_mail(
        &self,
        thread_id: ThreadId,
        message_id: &str,
        submission_id: &str,
        fingerprint: &[u8; 32],
        payload: &str,
    ) -> anyhow::Result<Option<String>> {
        let mail = NativeMail {
            message_id: message_id.into(),
            submission_id: submission_id.into(),
            fingerprint: *fingerprint,
            payload: payload.into(),
        };
        let mut prior = self.accept_native_mail_batch(thread_id, &[mail]).await?;
        Ok(prior.pop().expect("one receipt per message"))
    }

    /// An injectItems request cannot publish an accepted prefix of a refused batch.
    pub async fn accept_native_mail_batch(
        &self,
        thread_id: ThreadId,
        messages: &[NativeMail],
    ) -> anyhow::Result<Vec<Option<String>>> {
        self.accept_batch(thread_id, messages, None).await
    }

    /// An error may recur after acknowledgement. Only a still-unread
    /// notification can represent another failure of the same supervisor.
    pub async fn accept_supervisor_error(
        &self,
        thread_id: ThreadId,
        mail: &NativeMail,
        group: &str,
        equivalent: fn(&str, &str) -> bool,
    ) -> anyhow::Result<Option<String>> {
        anyhow::ensure!(group.len() == 24 && group.bytes().all(|b| b.is_ascii_hexdigit()));
        let prefix = format!("amsg_status_{group}_");
        anyhow::ensure!(mail.message_id.starts_with(&prefix));
        let error = SupervisorErrorMatch { prefix, equivalent };
        let mut receipts = self
            .accept_batch(thread_id, std::slice::from_ref(mail), Some(error))
            .await?;
        Ok(receipts.pop().expect("one receipt per message"))
    }

    async fn accept_batch(
        &self,
        thread_id: ThreadId,
        messages: &[NativeMail],
        error: Option<SupervisorErrorMatch>,
    ) -> anyhow::Result<Vec<Option<String>>> {
        let mut conn = self.pool.acquire().await?;
        // The ordinary user queue uses NORMAL. Do not change the durability
        // of a pooled connection borrowed later by another caller.
        conn.close_on_drop();
        sqlx::query("PRAGMA synchronous = FULL")
            .execute(&mut *conn)
            .await?;
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await?;
        let thread = thread_id.to_string();
        if let Some(SupervisorErrorMatch { prefix, equivalent }) = error {
            // Check under BEGIN IMMEDIATE so a concurrent send or confirmation
            // cannot pass between the lookup and insertion. Exact-ID retries
            // still go through the original fingerprint check below.
            let prior: Option<(String, String)> = sqlx::query_as(
                "SELECT submission_id, payload FROM frodex_native_mail
                 WHERE thread_id = ? AND message_id GLOB ? AND payload IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM frodex_native_mail WHERE thread_id = ? AND message_id = ?)
                 ORDER BY sequence DESC LIMIT 1",
            )
            .bind(&thread)
            .bind(format!("{prefix}*"))
            .bind(&thread)
            .bind(&messages[0].message_id)
            .fetch_optional(tx.as_mut())
            .await?;
            if let Some((id, payload)) = prior
                && equivalent(&payload, &messages[0].payload)
            {
                tx.commit().await?;
                return Ok(vec![Some(id)]);
            }
        }
        let mut receipts = Vec::with_capacity(messages.len());
        for NativeMail {
            message_id,
            submission_id,
            fingerprint,
            payload,
        } in messages
        {
            let inserted = sqlx::query(
            "INSERT INTO frodex_native_mail(thread_id, message_id, submission_id, fingerprint, payload)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT(thread_id, message_id) DO NOTHING",
        )
        .bind(&thread)
        .bind(message_id)
        .bind(submission_id)
        .bind(fingerprint.as_slice())
        .bind(payload)
        .execute(tx.as_mut())
        .await?
        .rows_affected() == 1;
            let existing = if inserted {
                None
            } else {
                let (prior, id): (Vec<u8>, String) = sqlx::query_as(
                "SELECT fingerprint, submission_id FROM frodex_native_mail WHERE thread_id = ? AND message_id = ?",
            )
            .bind(&thread)
            .bind(message_id)
            .fetch_one(tx.as_mut())
            .await?;
                anyhow::ensure!(prior == fingerprint.as_slice(), "native mail ID conflict");
                Some(id)
            };
            receipts.push(existing);
        }
        tx.commit().await?;
        Ok(receipts)
    }

    /// Ownership transfer must not strand mail addressed to the original session.
    pub async fn has_pending_native_mail(&self, thread_id: ThreadId) -> anyhow::Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM frodex_native_mail
             WHERE thread_id = ? AND payload IS NOT NULL)",
        )
        .bind(thread_id.to_string())
        .fetch_one(self.pool.as_ref())
        .await?)
    }

    /// Reading does not claim delivery: a receiver can crash or be evicted.
    pub async fn pending_native_mail(
        &self,
        thread_id: ThreadId,
    ) -> anyhow::Result<Vec<(String, Vec<u8>, String)>> {
        Ok(sqlx::query_as(
            "SELECT message_id, fingerprint, payload FROM frodex_native_mail
             WHERE thread_id = ? AND payload IS NOT NULL ORDER BY sequence",
        )
        .bind(thread_id.to_string())
        .fetch_all(self.pool.as_ref())
        .await?)
    }

    /// A raw injected item can carry an arbitrary ID. Compare its contents
    /// with the accepted message before letting it retire a receipt.
    pub async fn unread_native_mail(
        &self,
        thread_id: ThreadId,
        message_id: &str,
    ) -> anyhow::Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT payload FROM frodex_native_mail WHERE thread_id = ? AND message_id = ? AND payload IS NOT NULL"
        ).bind(thread_id.to_string()).bind(message_id).fetch_optional(self.pool.as_ref()).await?)
    }

    /// A synced history item replaces its pending body. Keep the receipt so a
    /// duplicate submission after restart cannot enqueue it a second time.
    pub async fn confirm_native_mail(
        &self,
        thread_id: ThreadId,
        message_id: &str,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE frodex_native_mail SET payload = NULL
             WHERE thread_id = ? AND message_id = ? AND payload IS NOT NULL",
        )
        .bind(thread_id.to_string())
        .bind(message_id)
        .execute_with_busy_retry(self.pool.as_ref())
        .await?;
        Ok(())
    }

    pub(crate) fn new(pool: Arc<SqlitePool>) -> Self {
        Self {
            pool,
            change_version_connection: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) async fn close(&self) {
        let connection = self.change_version_connection.lock().await.take();
        if let Some(connection) = connection
            && let Err(error) = connection.close().await
        {
            tracing::warn!(%error, "failed to close queue change-version connection");
        }
        self.pool.close().await;
    }

    /// Observe queue-database commits through one stable SQLite connection.
    pub async fn change_version(&self) -> anyhow::Result<i64> {
        let mut connection = Arc::clone(&self.change_version_connection)
            .lock_owned()
            .await;
        if connection.is_none() {
            *connection = Some(self.pool.acquire().await?.detach());
        }
        let Some(connection) = connection.as_mut() else {
            unreachable!("queue change-version connection was initialized");
        };
        Ok(sqlx::query_scalar("PRAGMA data_version")
            .fetch_one(connection)
            .await?)
    }

    /// Return changed revisions only for the supplied loaded thread IDs.
    pub async fn changes_since(
        &self,
        revision: i64,
        thread_ids: &[ThreadId],
    ) -> anyhow::Result<Vec<(ThreadId, i64)>> {
        if thread_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT thread_id, revision FROM queued_thread_revisions WHERE revision > ",
        );
        query.push_bind(revision).push(" AND thread_id IN (");
        let mut separated = query.separated(", ");
        for thread_id in thread_ids {
            separated.push_bind(thread_id.to_string());
        }
        separated.push_unseparated(") ORDER BY revision");
        let rows = query
            .build_query_as::<(String, i64)>()
            .fetch_all(self.pool.as_ref())
            .await?;
        rows.into_iter()
            .map(|(thread_id, revision)| Ok((ThreadId::try_from(thread_id)?, revision)))
            .collect()
    }

    pub async fn enqueue(
        &self,
        thread_id: ThreadId,
        payload_json: &str,
    ) -> anyhow::Result<QueuedUserSubmissionRecord> {
        let now_ms = datetime_to_epoch_millis(Utc::now());
        let row = sqlx::query(
            "INSERT INTO queued_items (
                id, thread_id, payload_json, queue_order,
                created_at_ms, updated_at_ms
             )
             SELECT ?, ?, ?,
                    COALESCE((SELECT MAX(queue_order) FROM queued_items WHERE thread_id = ?), -1) + 1,
                    ?, ?
             WHERE (SELECT COUNT(*) FROM queued_items WHERE thread_id = ?) < ?
             RETURNING id, thread_id, payload_json",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(thread_id.to_string())
        .bind(payload_json)
        .bind(thread_id.to_string())
        .bind(now_ms)
        .bind(now_ms)
        .bind(thread_id.to_string())
        .bind(i64::try_from(MAX_QUEUE_ITEMS)?)
        .fetch_one_write(self.pool.as_ref())
        .await?;
        QueuedUserSubmissionRecord::try_from_row(&row)
    }

    pub async fn list_page(
        &self,
        thread_id: ThreadId,
        offset: usize,
        limit: usize,
    ) -> anyhow::Result<Vec<QueuedUserSubmissionRecord>> {
        let rows = sqlx::query(
            "SELECT id, thread_id, payload_json
             FROM queued_items
             WHERE thread_id = ?
             ORDER BY queue_order LIMIT ? OFFSET ?",
        )
        .bind(thread_id.to_string())
        .bind(i64::try_from(limit)?)
        .bind(i64::try_from(offset)?)
        .fetch_all(self.pool.as_ref())
        .await?;
        rows.iter()
            .map(QueuedUserSubmissionRecord::try_from_row)
            .collect()
    }

    pub async fn update(
        &self,
        thread_id: ThreadId,
        item_id: &str,
        payload_json: &str,
    ) -> anyhow::Result<Option<QueuedUserSubmissionRecord>> {
        let row = sqlx::query(
            "UPDATE queued_items
             SET payload_json = ?, updated_at_ms = ?
             WHERE thread_id = ? AND id = ?
             RETURNING id, thread_id, payload_json",
        )
        .bind(payload_json)
        .bind(datetime_to_epoch_millis(Utc::now()))
        .bind(thread_id.to_string())
        .bind(item_id)
        .fetch_optional_write(self.pool.as_ref())
        .await?;
        row.as_ref()
            .map(QueuedUserSubmissionRecord::try_from_row)
            .transpose()
    }

    pub async fn delete(&self, thread_id: ThreadId, item_id: &str) -> anyhow::Result<bool> {
        Ok(
            sqlx::query("DELETE FROM queued_items WHERE thread_id = ? AND id = ?")
                .bind(thread_id.to_string())
                .bind(item_id)
                .execute_with_busy_retry(self.pool.as_ref())
                .await?
                .rows_affected()
                > 0,
        )
    }

    pub async fn reorder(&self, thread_id: ThreadId, ordered_ids: &[String]) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin_immediate().await?;
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT id, queue_order FROM queued_items
             WHERE thread_id = ? ORDER BY queue_order",
        )
        .bind(thread_id.to_string())
        .fetch_all(transaction.as_mut())
        .await?;
        let mut expected_ids = rows.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>();
        let mut requested_ids = ordered_ids.to_vec();
        expected_ids.sort();
        requested_ids.sort();
        if expected_ids != requested_ids {
            transaction.rollback().await?;
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "queue reorder must include every queued submission exactly once",
            )
            .into());
        }
        let now_ms = datetime_to_epoch_millis(Utc::now());
        let max_queue_order = rows.last().map_or(-1, |(_, queue_order)| *queue_order);
        for (index, item_id) in ordered_ids.iter().enumerate() {
            sqlx::query(
                "UPDATE queued_items SET queue_order = ?, updated_at_ms = ?
                 WHERE thread_id = ? AND id = ?",
            )
            .bind(max_queue_order + i64::try_from(index)? + 1)
            .bind(now_ms)
            .bind(thread_id.to_string())
            .bind(item_id)
            .execute(transaction.as_mut())
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn delete_thread_queue(&self, thread_id: ThreadId) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin_immediate().await?;
        sqlx::query("DELETE FROM frodex_native_mail WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .execute(tx.as_mut())
            .await?;
        let deleted = sqlx::query("DELETE FROM queued_items WHERE thread_id = ?")
            .bind(thread_id.to_string())
            .execute(tx.as_mut())
            .await?
            .rows_affected()
            > 0;
        tx.commit().await?;
        Ok(deleted)
    }
}

#[cfg(test)]
#[path = "queued_items_tests.rs"]
mod tests;
