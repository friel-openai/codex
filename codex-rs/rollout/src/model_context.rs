//! Projects a persisted rollout into the history needed for session reconstruction.
//!
//! [`ModelContextScan`] selects a resumable suffix of the log. [`parse_model_context_item`]
//! can omit fields within each record that reconstruction does not use. Read the original
//! records for display, export, or persistence.
//!
//! Storage readers feed items newest-to-oldest. Modern compactions persist resume metadata;
//! older compactions also need a surviving turn-context baseline. Items are returned in
//! chronological order, and readers prepend their canonical session metadata.

use crate::ResponseItemEnvelope;
use crate::RolloutItem;
use crate::parse_rollout_item;
use codex_protocol::items::TurnItem;
use codex_protocol::protocol::EventMsg;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::InterAgentCommunication;

use crate::segment_checkpoint::SegmentStateCheckpointMatch;
use crate::segment_checkpoint::match_segment_state_checkpoint;

/// Whether a reverse model-context scan needs more rollout items.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelContextScanProgress {
    /// The reader should provide the next older rollout item.
    Continue,
    /// The scan has collected a safe bounded suffix.
    Complete,
}

impl ModelContextScanProgress {
    pub fn is_complete(self) -> bool {
        matches!(self, Self::Complete)
    }
}

/// Accumulates newest-to-oldest rollout items until they are sufficient to reconstruct the latest
/// model context.
///
/// Storage implementations own how they fetch older items. Local JSONL readers and future
/// reverse-paged cloud readers can both feed their items through this scan to share the cutoff
/// rules and chronological replay assembly.
///
/// A versioned segment-state checkpoint is an immediate cutoff. Its replacement history,
/// previous-turn settings, reference-context disposition, and world-state disposition certify
/// that older segments are not needed for current-state reconstruction.
///
/// A turn establishes a context baseline with a user-turn boundary (a paginated
/// `ItemCompleted(UserMessage)` marker, agent message, or inter-agent message), or a full
/// `WorldState` snapshot newer than that turn's latest compaction. The snapshot also lets turns
/// with empty input supply resume metadata, matching rollout reconstruction. Without either,
/// the scan continues to older turns. A raw `role=user` response item is not sufficient because
/// contextual user fragments use that role but do not count as turn boundaries during reconstruction.
/// The compaction restores model-visible items; the turn context restores previous settings
/// (`model`, `comp_hash`, and `realtime_active`) and the reference baseline.
///
/// An unmarked compaction remains a compatibility boundary for model-visible history, but sticky
/// settings and token state may still exist in an older segment. The scan therefore continues to
/// the beginning while retaining only the newest required sticky-state records. Explicit resume
/// metadata establishes that boundary without an older completed-turn context. A rollback,
/// unusable compaction, or invalid checkpoint forces complete replay.
#[derive(Debug, Default)]
pub struct ModelContextScan {
    items_newest_first: Vec<RolloutItem>,
    saw_segment_checkpoint: bool,
    segment_checkpoint_blocked: bool,
    must_scan_to_start: bool,
    saw_unmarked_compaction: bool,
    saw_resume_metadata: bool,
    saw_completed_turn_context: bool,
    compatibility_boundary: bool,
    active_segment: ActiveTurnSegment,
    saw_thread_settings: bool,
    saw_token_count: bool,
    token_info_resolved: bool,
    rate_limits_resolved: bool,
}

impl ModelContextScan {
    /// Adds the next newest-to-oldest rollout item and reports whether the reader can stop.
    pub fn push(&mut self, item: RolloutItem) -> ModelContextScanProgress {
        let retain = self.should_retain(&item);
        let progress = self.observe(&item);
        if retain {
            self.items_newest_first.push(item);
        }
        progress
    }

    /// Only retained items occupy positions in the replay. Readers use the difference across
    /// each physical segment to restore images under that segment's owner.
    pub fn retained_item_count(&self) -> usize {
        self.items_newest_first.len()
    }

    /// Reports whether the completed cutoff is a certified active-segment checkpoint.
    pub fn completed_at_segment_checkpoint(&self) -> bool {
        self.saw_segment_checkpoint && !self.must_scan_to_start
    }

    /// Reports whether [`Self::finish`] will return a bounded replay.
    pub fn has_bounded_context(&self) -> bool {
        self.has_bounded_cutoff()
    }

    /// Returns the collected items in chronological order; the reader supplies canonical metadata.
    ///
    /// Call this after the reader reaches the beginning of its source or after [`Self::push`]
    /// returns [`ModelContextScanProgress::Complete`].
    pub fn finish(mut self) -> Vec<RolloutItem> {
        self.items_newest_first.reverse();
        self.items_newest_first
    }

    fn observe(&mut self, item: &RolloutItem) -> ModelContextScanProgress {
        self.observe_sticky_state(item);

        if self.must_scan_to_start || self.compatibility_boundary {
            return ModelContextScanProgress::Continue;
        }

        match item {
            RolloutItem::Compacted(compacted) => {
                self.active_segment.saw_compaction = true;
                match match_segment_state_checkpoint(compacted, self.items_newest_first.as_slice())
                {
                    SegmentStateCheckpointMatch::NotPresent => {
                        self.segment_checkpoint_blocked = true;
                        if compacted.replacement_history.is_some()
                            && compacted.window_number.is_some()
                        {
                            if !self.saw_unmarked_compaction {
                                self.saw_resume_metadata = compacted.resume_metadata.is_some();
                            }
                            self.saw_unmarked_compaction = true;
                        } else {
                            self.must_scan_to_start = true;
                        }
                    }
                    SegmentStateCheckpointMatch::Valid if !self.segment_checkpoint_blocked => {
                        self.saw_segment_checkpoint = true;
                    }
                    SegmentStateCheckpointMatch::Valid => {}
                    SegmentStateCheckpointMatch::Invalid => {
                        self.must_scan_to_start = true;
                    }
                }
            }
            RolloutItem::EventMsg {
                event: EventMsg::ThreadRolledBack(_),
                ..
            } => {
                // Rollback markers only occur in legacy history. Keep old rollouts correct rather than
                // duplicating rollback survival semantics in this bounded selector.
                self.must_scan_to_start = true;
            }
            RolloutItem::EventMsg {
                event: EventMsg::ItemCompleted(event),
                ..
            } => {
                if self.active_segment.turn_id.is_none() {
                    self.active_segment.turn_id = Some(event.turn_id.clone());
                }
                if turn_ids_are_compatible(
                    self.active_segment.turn_id.as_deref(),
                    Some(event.turn_id.as_str()),
                ) {
                    self.active_segment.has_user_turn |=
                        matches!(&event.item, TurnItem::UserMessage(_));
                }
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(event),
                ..
            } => {
                self.active_segment
                    .turn_id
                    .get_or_insert_with(|| event.turn_id.clone());
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnAborted(event),
                ..
            } => {
                if let Some(turn_id) = &event.turn_id {
                    self.active_segment
                        .turn_id
                        .get_or_insert_with(|| turn_id.clone());
                }
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(event),
                ..
            } => {
                if turn_ids_are_compatible(
                    self.active_segment.turn_id.as_deref(),
                    Some(event.turn_id.as_str()),
                ) {
                    self.finalize_active_segment();
                }
            }
            RolloutItem::TurnContext(context) => {
                if self.active_segment.turn_id.is_none() {
                    self.active_segment.turn_id = context.turn_id.clone();
                }
                if turn_ids_are_compatible(
                    self.active_segment.turn_id.as_deref(),
                    context.turn_id.as_deref(),
                ) {
                    self.active_segment.has_turn_context = true;
                }
            }
            RolloutItem::ResponseItem(response_item) => {
                self.active_segment.has_user_turn |=
                    response_item_counts_as_user_turn(response_item);
            }
            RolloutItem::InterAgentCommunication(_) => {
                self.active_segment.has_user_turn = true;
            }
            RolloutItem::EventMsg {
                event: EventMsg::UserMessage(_),
                ..
            } => {
                self.active_segment.has_user_turn = true;
            }
            RolloutItem::WorldState(state) => {
                self.active_segment.has_full_world_state |=
                    state.full && !self.active_segment.saw_compaction;
            }
            RolloutItem::EventMsg { event: _, .. }
            | RolloutItem::DynamicToolsUpdated { .. }
            | RolloutItem::RolloutReference(_)
            | RolloutItem::SessionMeta(_)
            | RolloutItem::InterAgentCommunicationMetadata { .. }
            | RolloutItem::RealtimeItem(_)
            | RolloutItem::RetainedContext(_)
            | RolloutItem::SecurityRiskScore(_)
            | RolloutItem::TokenUsageRecord(_) => {}
        }

        self.compatibility_boundary = !self.must_scan_to_start
            && self.saw_unmarked_compaction
            && (self.saw_resume_metadata || self.saw_completed_turn_context);

        if self.saw_segment_checkpoint && !self.must_scan_to_start {
            ModelContextScanProgress::Complete
        } else {
            ModelContextScanProgress::Continue
        }
    }

    fn should_retain(&self, item: &RolloutItem) -> bool {
        if self.must_scan_to_start || !self.compatibility_boundary {
            return true;
        }

        match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(_),
                ..
            } => !self.saw_thread_settings,
            RolloutItem::EventMsg {
                event: EventMsg::TokenCount(event),
                ..
            } => {
                !self.saw_token_count
                    || (!self.token_info_resolved && event.info.is_some())
                    || (!self.rate_limits_resolved && event.rate_limits.is_some())
            }
            _ => false,
        }
    }

    fn observe_sticky_state(&mut self, item: &RolloutItem) {
        match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(_),
                ..
            } => {
                self.saw_thread_settings = true;
            }
            RolloutItem::EventMsg {
                event: EventMsg::TokenCount(event),
                ..
            } => {
                self.saw_token_count = true;
                self.token_info_resolved |= event.info.is_some();
                self.rate_limits_resolved |= event.rate_limits.is_some();
            }
            _ => {}
        }
    }

    fn finalize_active_segment(&mut self) {
        if self.active_segment.has_turn_context
            && (self.active_segment.has_user_turn || self.active_segment.has_full_world_state)
        {
            self.saw_completed_turn_context = true;
        }
        self.active_segment = ActiveTurnSegment::default();
    }

    fn has_bounded_cutoff(&self) -> bool {
        !self.must_scan_to_start && (self.saw_segment_checkpoint || self.compatibility_boundary)
    }
}

/// Resume baselines accumulated within one surviving turn during reverse scanning.
#[derive(Debug, Default)]
struct ActiveTurnSegment {
    turn_id: Option<String>,
    has_user_turn: bool,
    has_turn_context: bool,
    has_full_world_state: bool,
    saw_compaction: bool,
}

fn turn_ids_are_compatible(active_turn_id: Option<&str>, item_turn_id: Option<&str>) -> bool {
    active_turn_id
        .is_none_or(|turn_id| item_turn_id.is_none_or(|item_turn_id| item_turn_id == turn_id))
}

fn response_item_counts_as_user_turn(response_item: &ResponseItemEnvelope) -> bool {
    match &response_item.item {
        ResponseItem::AgentMessage { .. } => true,
        ResponseItem::Message { role, content, .. } => {
            role == "assistant" && InterAgentCommunication::is_message_content(content)
        }
        _ => false,
    }
}

/// Parse a rollout item for model context reconstruction.
///
/// Completion events may omit command output, MCP arguments and MCP results.
/// Model-facing tool calls and outputs are preserved in response items.
/// Skipped fields may bypass schema validation. Use [`parse_rollout_item`]
/// to validate or read the full persisted record.
pub fn parse_model_context_item(json: &str) -> serde_json::Result<RolloutItem> {
    let mut item = match project_mcp_completion(json) {
        Some(value) => serde_json::from_value(value)?,
        None => parse_rollout_item(json)?,
    };
    project_for_model_context(&mut item);
    Ok(item)
}

fn project_for_model_context(item: &mut RolloutItem) {
    let RolloutItem::EventMsg {
        event: EventMsg::ItemCompleted(completed),
        ..
    } = item
    else {
        return;
    };
    match &mut completed.item {
        TurnItem::CommandExecution(cmd) => cmd.aggregated_output = None,
        TurnItem::McpToolCall(call) => {
            call.result = None;
            // Resource origins compare the requested account with the resolved link_id.
            call.arguments = match (
                &call.mcp_app_resource_uri,
                call.arguments.get("link_id").and_then(Value::as_str),
            ) {
                (Some(_), Some(requested)) => json!({"link_id": requested}),
                _ => Value::Null,
            };
        }
        _ => {}
    }
}

// Decode widget arguments to recover the requested account.
fn project_mcp_completion(json: &str) -> Option<Value> {
    if json.len() < 4096
        || !json.contains("\"McpToolCall\"")
        || json.contains("\"mcpAppResourceUri\"")
    {
        return None;
    }

    #[derive(Deserialize)]
    struct Record {
        payload: Event,
        #[serde(flatten)]
        fields: Map<String, Value>,
    }
    #[derive(Deserialize)]
    struct Event {
        item: Call,
        #[serde(flatten)]
        fields: Map<String, Value>,
    }
    #[derive(Deserialize)]
    struct Call {
        #[serde(rename = "arguments")]
        _arguments: IgnoredAny,
        #[serde(rename = "result", default)]
        _result: Option<IgnoredAny>,
        #[serde(flatten)]
        fields: Map<String, Value>,
    }

    let mut record = serde_json::from_str::<Record>(json).ok()?;
    let mut event = record.payload;
    let mut call = event.item.fields;
    if record.fields.get("type")? != "event_msg"
        || event.fields.get("type")? != "item_completed"
        || call.get("type")? != "McpToolCall"
        // Escaped JSON keys can bypass the literal check above.
        || call.contains_key("mcpAppResourceUri")
    {
        return None;
    }
    call.insert("arguments".into(), Value::Null);
    event.fields.insert("item".into(), Value::Object(call));
    record
        .fields
        .insert("payload".into(), Value::Object(event.fields));
    Some(Value::Object(record.fields))
}

#[cfg(test)]
#[path = "model_context_tests.rs"]
mod tests;
