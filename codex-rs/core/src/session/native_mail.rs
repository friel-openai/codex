//! Store attributed input before acknowledging it. A restarted coordinator
//! restores unread mail, never an old wake request, grant, or tool invocation.

use super::Session;
use super::TurnContext;
use super::TurnInput;
use crate::PendingAgentMessage;
use crate::agent_communication::AgentCommunicationContext;
use crate::agent_communication::AgentCommunicationKind;
use crate::agent_communication::SamplingPredecessor;
use crate::independent_thread::retention::is_independent_thread_message;
use codex_history::ResponseItemEnvelope;
use codex_history::RolloutItem;
use codex_protocol::ResponseItemId;
use codex_protocol::SessionId;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::InterAgentCommunication;
use codex_state::NativeMail;
use codex_state::StateRuntime;
use codex_thread_store::PersistContext;
use serde::Deserialize;
use serde::Serialize;
use tracing::warn;

pub(crate) fn is_mail_item(item: &ResponseItem) -> bool {
    matches!(item, ResponseItem::AgentMessage { .. })
        || (item.id().is_some_and(|id| id.starts_with("fco_mail_"))
            && is_independent_thread_message(item))
}

/// A retry receives the original submission ID without a second publication.
pub(crate) struct Receipt {
    pub(crate) id: String,
    pub(crate) inserted: bool,
}

/// A durable send and the live delivery share one submission ID. Ephemeral
/// mail keeps its delivery tracker but has no durable receipt.
pub(crate) struct MailSubmission {
    pub(crate) delivery: Option<crate::agent_communication::MessageDelivery>,
    pub(crate) receipt: Option<Receipt>,
}

/// Only data needed to restore the message belongs here. In particular the
/// recipient must never load turn overrides or sender permissions from mail.
#[derive(Serialize, Deserialize)]
enum Envelope {
    Agent {
        owner: SessionId,
        sender: Option<ThreadId>,
        communication: InterAgentCommunication,
    },
    Independent {
        owner: SessionId,
        item: Box<ResponseItem>,
    },
}

impl Envelope {
    fn matches_item(&self, owner: SessionId, item: &ResponseItem) -> bool {
        match self {
            Self::Agent {
                owner: expected_owner,
                communication,
                ..
            } => {
                *expected_owner == owner
                    && communication.id.as_ref() == item.id()
                    && [
                        communication.to_model_input_item(),
                        communication.to_model_input_item_as_message(),
                    ]
                    .iter()
                    .any(|expected| {
                        matches!((item, expected), (
                            ResponseItem::AgentMessage { author, recipient, content, .. },
                            ResponseItem::AgentMessage { author: a, recipient: r, content: c, .. }
                        ) if author == a && recipient == r && content == c)
                    })
            }
            Self::Independent {
                owner: expected_owner,
                item: expected,
            } => {
                *expected_owner == owner
                    && expected.id() == item.id()
                    && matches!((item, expected.as_ref()), (
                        ResponseItem::FunctionCallOutput { output: saved, name, .. },
                        ResponseItem::FunctionCallOutput { output: expected, name: expected_name, .. }
                    ) if is_independent_thread_message(item)
                        && name == expected_name && saved.body == expected.body)
            }
        }
    }

    fn fingerprint(&self, payload: &str) -> CodexResult<[u8; 32]> {
        // The sender may be renamed between retries. Retain its original
        // display name, but compare the source ID, operation and prompt.
        if let Self::Independent { owner, item } = self
            && let ResponseItem::FunctionCallOutput { output, name, .. } = item.as_ref()
            && let Some(text) = output.body.to_text()
        {
            let mut value: serde_json::Value =
                serde_json::from_str(&text).map_err(storage_error)?;
            if let Some(fields) = value.as_object_mut() {
                fields.remove("source_thread_name");
            }
            let stable =
                serde_json::to_vec(&(owner, item.id(), name, value)).map_err(storage_error)?;
            return Ok(*blake3::hash(&stable).as_bytes());
        }
        Ok(*blake3::hash(payload.as_bytes()).as_bytes())
    }
}

fn storage_error(error: impl std::fmt::Display) -> CodexErr {
    warn!(%error, "native agent inbox unavailable");
    CodexErr::Fatal("Cannot verify the native agent inbox. Check storage before retrying.".into())
}

fn prepare(
    recipient: ThreadId,
    owner: SessionId,
    communication: &mut InterAgentCommunication,
    context: Option<&AgentCommunicationContext>,
    submission_id: &str,
) -> CodexResult<NativeMail> {
    let sender = context.map(|context| context.sender_thread_id);
    let id = communication
        .id
        .get_or_insert_with(|| {
            // A fresh call with identical text is a different delivery. A retry of
            // the same call is not. Do not expose tool call IDs in the item ID.
            let key = match context.and_then(|c| c.source_tool_call_id.as_ref().map(|id| (c, id))) {
                Some((context, call)) => {
                    format!("{owner}:{recipient}:{}:{call}", context.sender_thread_id)
                }
                None => submission_id.to_owned(),
            };
            ResponseItemId::with_suffix("amsg_mail", &blake3::hash(key.as_bytes()).to_hex()[..40])
        })
        .to_string();
    let payload = serde_json::to_string(&Envelope::Agent {
        owner,
        sender,
        communication: communication.clone(),
    })
    .map_err(storage_error)?;
    Ok(NativeMail {
        message_id: id,
        submission_id: submission_id.to_owned(),
        fingerprint: *blake3::hash(payload.as_bytes()).as_bytes(),
        payload,
    })
}

fn same_supervisor_error(existing: &str, incoming: &str) -> bool {
    // An injected message can supply its own ID but has no server-side
    // sender. Retries from different ephemeral helpers have different IDs.
    let notification = |payload| {
        let Envelope::Agent {
            owner,
            sender: Some(_),
            mut communication,
        } = serde_json::from_str(payload).ok()?
        else {
            return None;
        };
        communication.id = None;
        Some((owner, communication))
    };
    notification(existing).is_some_and(|saved| Some(saved) == notification(incoming))
}

pub(crate) async fn accept(
    db: &StateRuntime,
    recipient: ThreadId,
    owner: SessionId,
    communication: &mut InterAgentCommunication,
    context: Option<&AgentCommunicationContext>,
    submission_id: &str,
) -> CodexResult<Receipt> {
    let mail = prepare(recipient, owner, communication, context, submission_id)?;
    // A client-supplied ID or identical user text never enables coalescing.
    if !communication.trigger_turn
        && context.is_some_and(|context| context.kind == AgentCommunicationKind::Result)
        && let Some(group) = mail
            .message_id
            .strip_prefix("amsg_status_")
            .and_then(|id| id.split_once('_').map(|(group, _)| group))
    {
        let prior = db
            .thread_queue()
            .accept_supervisor_error(recipient, &mail, group, same_supervisor_error)
            .await
            .map_err(storage_error)?;
        return Ok(Receipt {
            inserted: prior.is_none(),
            id: prior.unwrap_or_else(|| submission_id.to_owned()),
        });
    }
    let existing = db
        .thread_queue()
        .accept_native_mail_batch(recipient, &[mail])
        .await
        .map_err(storage_error)?
        .pop()
        .expect("one receipt");
    Ok(Receipt {
        inserted: existing.is_none(),
        id: existing.unwrap_or_else(|| submission_id.to_owned()),
    })
}

impl Session {
    /// Imported or inherited history can predate the receipt table. Its IDs
    /// cannot be used as evidence that a different message was delivered.
    async fn check_existing_mail_ids(
        &self,
        messages: &[InterAgentCommunication],
    ) -> CodexResult<()> {
        let assigned: std::collections::HashMap<_, _> = messages
            .iter()
            .filter_map(|message| message.id.as_deref().map(|id| (id, message)))
            .collect();
        if assigned.is_empty() {
            return Ok(());
        }
        let owner = self.session_id();
        let state = self.state.lock().await;
        for item in state.history.raw_items() {
            if let Some(&message) = item.id().and_then(|id| assigned.get(id.as_str())) {
                let saved = Envelope::Agent {
                    owner,
                    sender: None,
                    communication: message.clone(),
                };
                if !saved.matches_item(owner, item) {
                    return Err(CodexErr::InvalidRequest(
                        "agent message ID conflicts with existing history".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Preserve the client's retention and idle-wake behavior. A live turn can
    /// acknowledge a batch before any of its response items reach the writer.
    pub(crate) async fn accept_client_mail(
        &self,
        messages: &mut [InterAgentCommunication],
    ) -> CodexResult<Option<Vec<Receipt>>> {
        let Some(db) = self.native_mail_db().await? else {
            return Ok(None);
        };
        if self.persistence_restart_required() {
            return Err(storage_error("recipient history requires restart"));
        }
        self.try_ensure_rollout_materialized(PersistContext::Standard)
            .await
            .map_err(storage_error)?;
        self.check_existing_mail_ids(messages).await?;
        let batch = messages
            .iter_mut()
            .map(|communication| {
                prepare(
                    self.thread_id,
                    self.session_id(),
                    communication,
                    None,
                    &super::new_submission_id(),
                )
            })
            .collect::<CodexResult<Vec<_>>>()?;
        let prior = db
            .thread_queue()
            .accept_native_mail_batch(self.thread_id, &batch)
            .await
            .map_err(storage_error)?;
        Ok(Some(
            prior
                .into_iter()
                .zip(batch)
                .map(|(prior, mail)| Receipt {
                    inserted: prior.is_none(),
                    id: prior.unwrap_or(mail.submission_id),
                })
                .collect(),
        ))
    }

    pub(crate) async fn native_mail_db(&self) -> CodexResult<Option<std::sync::Arc<StateRuntime>>> {
        let db = self.state_db();
        if db.is_none()
            && self.live_thread().is_some()
            && self
                .services
                .thread_store
                .as_any()
                .is::<super::LocalThreadStore>()
            && !self.get_config().await.ephemeral
        {
            return Err(storage_error("local recipient has no durable inbox"));
        }
        Ok(db)
    }

    /// Independent root messages are standalone tool outputs, not user steers.
    /// Persist only the item. Sender review evidence belongs to the live turn.
    pub(super) async fn accept_independent_mail(
        &self,
        input: &TurnInput,
        turn_id: &str,
    ) -> CodexResult<Option<Receipt>> {
        let TurnInput::FunctionCallOutput { item: output, .. } = input else {
            return Ok(None);
        };
        let Some(id) = output.item.id().filter(|id| id.starts_with("fco_mail_")) else {
            return Ok(None);
        };
        if !is_independent_thread_message(&output.item) {
            return Err(CodexErr::InvalidRequest(
                "invalid independent thread message".into(),
            ));
        }
        let Some(db) = self.native_mail_db().await? else {
            return Ok(None);
        };
        if self.persistence_restart_required() {
            return Err(storage_error("recipient history requires restart"));
        }
        self.try_ensure_rollout_materialized(PersistContext::Standard)
            .await
            .map_err(storage_error)?;
        let envelope = Envelope::Independent {
            owner: self.session_id(),
            item: Box::new(output.item.clone()),
        };
        let payload = serde_json::to_string(&envelope).map_err(storage_error)?;
        let previous = db
            .thread_queue()
            .accept_native_mail(
                self.thread_id,
                id,
                turn_id,
                &envelope.fingerprint(&payload)?,
                &payload,
            )
            .await
            .map_err(storage_error)?;
        Ok(Some(Receipt {
            inserted: previous.is_none(),
            id: previous.unwrap_or_else(|| turn_id.to_string()),
        }))
    }

    pub(crate) async fn accept_native_mail(
        &self,
        communication: &mut InterAgentCommunication,
        context: Option<&AgentCommunicationContext>,
        submission_id: &str,
    ) -> CodexResult<Option<Receipt>> {
        let Some(db) = self.native_mail_db().await? else {
            // Ephemeral agents and external thread stores have no local inbox.
            return Ok(None);
        };
        if self.persistence_restart_required() {
            return Err(storage_error("recipient history requires restart"));
        }
        self.check_existing_mail_ids(std::slice::from_ref(communication))
            .await?;
        // A durable inbox without a durable recipient cannot be reopened.
        self.try_ensure_rollout_materialized(PersistContext::Standard)
            .await
            .map_err(storage_error)?;
        accept(
            &db,
            self.thread_id,
            self.session_id(),
            communication,
            context,
            submission_id,
        )
        .await
        .map(Some)
    }

    pub(super) async fn confirm_injected_mail(&self, item: &ResponseItem) -> std::io::Result<()> {
        let (Some(id), Some(db)) = (item.id(), self.state_db()) else {
            return Ok(());
        };
        let Some(payload) = db
            .thread_queue()
            .unread_native_mail(self.thread_id, id)
            .await
            .map_err(std::io::Error::other)?
        else {
            return Ok(());
        };
        let saved: Envelope = serde_json::from_str(&payload).map_err(std::io::Error::other)?;
        if self.live_thread().is_none()
            || !saved.matches_item(self.session_id(), item)
            || !self.confirm_native_mail(Some(id)).await
        {
            self.require_restart_after_checkpoint_failure();
            return Err(std::io::Error::other(
                "could not confirm native mail append",
            ));
        }
        Ok(())
    }

    pub(super) async fn confirm_native_mail(&self, id: Option<&ResponseItemId>) -> bool {
        let (Some(id), Some(db)) = (id, self.state_db()) else {
            return true;
        };
        if let Err(error) = self.flush_rollout().await {
            warn!(%error, "retaining agent mail until its rollout is durable");
            return false;
        }
        if let Err(error) = db
            .thread_queue()
            .confirm_native_mail(self.thread_id, id)
            .await
        {
            // The synced response ID also proves delivery on the next open.
            // Do not let compaction discard the evidence before reconciliation.
            self.require_restart_after_checkpoint_failure();
            warn!(%error, "could not retire synced agent mail; reopen required");
            return false;
        }
        true
    }

    pub(super) async fn restore_native_mail(
        &self,
        turn: &TurnContext,
        history: &[RolloutItem],
    ) -> CodexResult<()> {
        let Some(db) = self.state_db() else {
            return Ok(());
        };
        let queue = db.thread_queue();
        let pending = queue
            .pending_native_mail(self.thread_id)
            .await
            .map_err(storage_error)?;
        if pending.is_empty() {
            return Ok(());
        }
        // A recent paginated context can contain the only selected copy in
        // replacement_history rather than a top-level response.
        let reconstructed = self.clone_history().await;
        let recorded = |id: &str| {
            recorded_item(history, id).or_else(|| {
                reconstructed
                    .raw_items()
                    .rev()
                    .find(|item| item.id().map(ResponseItemId::as_str) == Some(id))
            })
        };
        let mut unread = Vec::new();
        for (id, fingerprint, payload) in pending {
            let saved: Envelope = serde_json::from_str(&payload).map_err(storage_error)?;
            if saved.fingerprint(&payload)?.as_slice() != fingerprint {
                return Err(storage_error("agent mail checksum mismatch"));
            }
            if let Some(existing) = recorded(&id) {
                if !saved.matches_item(self.session_id(), existing) {
                    // An older coordinator may have written this ID after
                    // admission. Keep the receipt and both bodies for review.
                    warn!("native mail retained without delivery: conflicting history ID");
                    continue;
                }
                // The rollout reached disk but the process died before cleanup.
                queue
                    .confirm_native_mail(self.thread_id, &id)
                    .await
                    .map_err(storage_error)?;
                continue;
            }
            let mut communication = match saved {
                Envelope::Independent { owner, item } => {
                    if owner != self.session_id() || turn.session_source.is_non_root_agent() {
                        warn!("retaining independent thread mail for the original root");
                        continue;
                    }
                    if item.id().map(ResponseItemId::as_str) != Some(id.as_str())
                        || !id.starts_with("fco_mail_")
                        || !is_independent_thread_message(&item)
                    {
                        return Err(storage_error("invalid stored independent thread message"));
                    }
                    // Preserve the original attribution without starting inference.
                    self.record_input_item(
                        turn,
                        turn.model_info(),
                        ResponseItemEnvelope::new(*item),
                        super::InputOrigin::UNKNOWN,
                    )
                    .await
                    .map_err(storage_error)?;
                    continue;
                }
                Envelope::Agent {
                    owner,
                    communication,
                    ..
                } => {
                    if owner != self.session_id() {
                        warn!("retaining native mail for the original agent tree");
                        continue;
                    }
                    communication
                }
            };
            if communication.id.as_deref() != Some(id.as_str()) {
                return Err(storage_error("agent mail identity mismatch"));
            }
            communication.trigger_turn = false;
            // The inbox stores no issuing response ID. Do not claim complete sampling lineage.
            let mut message = PendingAgentMessage::from(communication);
            message.predecessor = Some(SamplingPredecessor(None));
            unread.push(message);
        }
        self.input_queue.restore_mailbox(unread).await;
        Ok(())
    }
}

fn recorded_item<'a>(history: &'a [RolloutItem], id: &str) -> Option<&'a ResponseItem> {
    history.iter().rev().find_map(|entry| match entry {
        RolloutItem::ResponseItem(envelope)
            if envelope.item.id().map(ResponseItemId::as_str) == Some(id) =>
        {
            Some(&envelope.item)
        }
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::tests::attach_thread_persistence;
    use crate::session::tests::make_session_and_context;
    use codex_protocol::models::FunctionCallOutputPayload;

    #[test]
    fn supervisor_error_matching_rejects_injected_or_distinct_reports() {
        let owner = SessionId::new();
        let notification = |owner, sender, body: &str| {
            let mut communication = InterAgentCommunication::new(
                codex_protocol::AgentPath::root()
                    .join("goal_supervisor")
                    .unwrap(),
                codex_protocol::AgentPath::root(),
                Vec::new(),
                body.to_owned(),
                false,
            );
            communication.id = Some(ResponseItemId::with_suffix("amsg_status", ThreadId::new()));
            serde_json::to_string(&Envelope::Agent {
                owner,
                sender,
                communication,
            })
            .unwrap()
        };
        let first = notification(owner, Some(ThreadId::new()), "error");
        let retry = notification(owner, Some(ThreadId::new()), "error");
        let injected = notification(owner, None, "error");
        let different = notification(owner, Some(ThreadId::new()), "other");
        let other_owner = notification(SessionId::new(), Some(ThreadId::new()), "error");
        assert!(same_supervisor_error(&first, &retry));
        for saved in [injected, different, other_owner] {
            assert!(!same_supervisor_error(&saved, &retry));
        }
    }

    #[tokio::test]
    async fn failed_append_then_successful_flush_retains_native_mail() -> anyhow::Result<()> {
        for review in [false, true] {
            let (mut session, turn) = make_session_and_context().await;
            session.preserve_review_writes = review;
            let path = attach_thread_persistence(&mut session).await;
            let db = crate::init_state_db(&turn.config)
                .await
                .expect("test database");
            session.services.state_db = Some(db.clone());
            let item = ResponseItemEnvelope::new(ResponseItem::FunctionCallOutput {
                id: Some(ResponseItemId::with_suffix("fco_mail", "ack")),
                call_id: None,
                name: Some("fork_thread".into()),
                namespace: Some("frodex".into()),
                output: FunctionCallOutputPayload::from_text(
                    serde_json::json!({
                        "source_thread_id": ThreadId::new(), "input": "accepted-assignment"
                    })
                    .to_string(),
                ),
                internal_chat_message_metadata_passthrough: None,
            });
            let receipt = session
                .accept_independent_mail(
                    &TurnInput::FunctionCallOutput {
                        item: item.clone(),
                        kind: None,
                        is_steer: false,
                    },
                    "test-turn",
                )
                .await?
                .unwrap();
            assert!(receipt.inserted);
            // Deny this append without breaking the writer's next flush.
            session.require_restart_after_checkpoint_failure();
            assert!(
                session
                    .record_input_item(
                        &turn,
                        turn.model_info(),
                        item,
                        super::super::InputOrigin::UNKNOWN
                    )
                    .await
                    .is_err()
            );
            session.flush_rollout().await?;
            assert!(!std::fs::read_to_string(path)?.contains("accepted-assignment"));
            assert_eq!(
                db.thread_queue()
                    .pending_native_mail(session.thread_id)
                    .await?
                    .len(),
                1
            );
        }
        Ok(())
    }
}
