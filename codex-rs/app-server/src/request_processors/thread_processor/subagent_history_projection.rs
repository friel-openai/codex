use std::collections::HashSet;
use std::io;
use std::io::ErrorKind;
use std::path::Path;

use codex_app_server_protocol::CollabAgentTool;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::Turn;
use codex_protocol::ThreadId;
use codex_protocol::items::TurnItem as CoreTurnItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::RolloutReferenceItem;
use codex_protocol::protocol::SessionMetaLine;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutRecorder;

const UNFILTERED_SEGMENT_COUNT: usize = 5;

/// Retained subagent identities for the app-server historical subagent projection.
///
/// This projection changes only app-server response items. Persisted rollout records and model
/// context remain complete. It is enabled only when a same-thread predecessor exists beyond the
/// active rollout and its four newest same-thread predecessors.
#[derive(Clone)]
pub(crate) struct SubagentHistoryProjection {
    retained_thread_ids: HashSet<String>,
}

impl SubagentHistoryProjection {
    /// Builds a projection from direct records in the five newest same-thread rollout segments.
    ///
    /// Fork-boundary references and compacted replacement history are intentionally not expanded:
    /// neither represents interaction that physically occurred in one of these five segments.
    #[tracing::instrument(
        target = "codex_history_io",
        name = "subagent_history_projection.load",
        level = "trace",
        skip_all
    )]
    pub(crate) async fn load(
        codex_home: &Path,
        active_rollout_path: &Path,
        thread_id: ThreadId,
        current_thread_ids: impl IntoIterator<Item = ThreadId>,
    ) -> io::Result<Option<Self>> {
        let mut retained_thread_ids = current_thread_ids
            .into_iter()
            .map(|thread_id| thread_id.to_string())
            .collect::<HashSet<_>>();
        let mut rollout_path = active_rollout_path.to_path_buf();
        let mut cutoff = None;
        let mut visited_paths = HashSet::new();

        for segment_index in 0..UNFILTERED_SEGMENT_COUNT {
            if !visited_paths.insert(rollout_path.clone()) {
                return Err(invalid_data("same-thread rollout reference cycle"));
            }
            let (metadata, reference) =
                scan_segment(&rollout_path, cutoff, thread_id, &mut retained_thread_ids).await?;
            let last = segment_index + 1 == UNFILTERED_SEGMENT_COUNT;
            match (metadata.meta.history_base, reference) {
                (Some(_), None) => {
                    // At the boundary we need only the predecessor's owner, not its events.
                    let Some((path, position)) = codex_rollout::same_thread_history_base(
                        codex_home,
                        &rollout_path,
                        &metadata.meta,
                    )
                    .await?
                    else {
                        return Ok(None);
                    };
                    if visited_paths.contains(&path) {
                        return Err(invalid_data("same-thread rollout reference cycle"));
                    }
                    rollout_path = path;
                    cutoff = Some(position);
                }
                (None, Some(reference)) => {
                    if !last {
                        rollout_path =
                            codex_rollout::resolve_rollout_reference_path(codex_home, &reference)
                                .await?;
                        cutoff = None;
                    }
                }
                (None, None) => return Ok(None),
                (Some(_), Some(_)) => {
                    return Err(invalid_data("multiple same-thread predecessors"));
                }
            }
        }

        Ok(Some(Self {
            retained_thread_ids,
        }))
    }

    /// Avoid opening predecessor segments for pages that cannot change under this projection.
    pub(super) fn applies_to(turns: &[Turn]) -> bool {
        turns.iter().flat_map(|turn| &turn.items).any(|item| {
            matches!(
                item.payload,
                ThreadItemPayload::SubAgentActivity { .. }
                    | ThreadItemPayload::CollabAgentToolCall {
                        tool: CollabAgentTool::SpawnAgent,
                        ..
                    }
            )
        })
    }

    /// Removes membership-producing history for subagents outside the retained identity set.
    pub(crate) fn project_turns(&self, turns: &mut [Turn]) {
        for turn in turns {
            self.project_items(&mut turn.items);
        }
    }

    /// Removes membership-producing history from one app-server item collection.
    pub(super) fn project_items(&self, items: &mut Vec<ThreadItem>) {
        items.retain_mut(|item| self.retain_item(item));
    }

    /// Projects one item and reports whether the caller should retain it.
    pub(super) fn retain_item(&self, item: &mut ThreadItem) -> bool {
        match &mut item.payload {
            ThreadItemPayload::SubAgentActivity {
                agent_thread_id, ..
            } => self.retained_thread_ids.contains(agent_thread_id),
            ThreadItemPayload::CollabAgentToolCall {
                tool: CollabAgentTool::SpawnAgent,
                receiver_thread_ids,
                agents_states,
                ..
            } => {
                let originally_had_receiver = !receiver_thread_ids.is_empty();
                receiver_thread_ids
                    .retain(|thread_id| self.retained_thread_ids.contains(thread_id));
                agents_states.retain(|thread_id, _| receiver_thread_ids.contains(thread_id));
                !originally_had_receiver || !receiver_thread_ids.is_empty()
            }
            _ => true,
        }
    }
}

async fn scan_segment(
    rollout_path: &Path,
    cutoff: Option<HistoryPosition>,
    expected_thread_id: ThreadId,
    retained_thread_ids: &mut HashSet<String>,
) -> io::Result<(Box<SessionMetaLine>, Option<RolloutReferenceItem>)> {
    let mut metadata = None;
    let mut predecessor = None;
    let mut visit = |item: RolloutItem| -> io::Result<()> {
        match item {
            RolloutItem::SessionMeta(session_meta) => {
                if metadata.is_some() || session_meta.meta.id != expected_thread_id {
                    return Err(invalid_data(format!(
                        "rollout {} has unexpected session metadata",
                        rollout_path.display()
                    )));
                }
                metadata = Some(session_meta);
            }
            RolloutItem::RolloutReference(reference)
                if reference.nth_user_message.is_none()
                    && reference.thread_id == Some(expected_thread_id) =>
            {
                if predecessor.replace(reference).is_some() {
                    return Err(invalid_data(format!(
                        "rollout {} has multiple same-thread predecessors",
                        rollout_path.display()
                    )));
                }
            }
            RolloutItem::EventMsg { event: event, .. } => {
                collect_event_thread_ids(&event, retained_thread_ids)
            }
            RolloutItem::RolloutReference(_)
            | RolloutItem::DynamicToolsUpdated { .. }
            | RolloutItem::ResponseItem(_)
            | RolloutItem::InterAgentCommunication(_)
            | RolloutItem::InterAgentCommunicationMetadata { .. }
            | RolloutItem::Compacted(_)
            | RolloutItem::TurnContext(_)
            | RolloutItem::TokenUsageRecord(_)
            | RolloutItem::RetainedContext(_)
            | RolloutItem::RealtimeItem(_)
            | RolloutItem::SecurityRiskScore(_)
            | RolloutItem::WorldState(_) => {}
        }
        Ok(())
    };
    if let Some(cutoff) = cutoff {
        for line in codex_rollout::read_history_base_prefix(rollout_path, cutoff).await? {
            visit(line.item)?;
        }
    } else {
        let mut reader = codex_rollout::open_rollout_line_reader(rollout_path).await?;
        while let Some(line) = reader.next_line().await? {
            if line.trim().is_empty() {
                continue;
            }
            if let Some(line) =
                RolloutRecorder::parse_rollout_line_bytes(line.as_bytes()).map_err(|error| {
                    invalid_data(format!(
                        "failed to decode rollout {}: {error}",
                        rollout_path.display()
                    ))
                })?
            {
                visit(line.item)?;
            }
        }
    }
    let metadata = metadata.ok_or_else(|| {
        invalid_data(format!(
            "rollout {} has no session metadata",
            rollout_path.display()
        ))
    })?;
    Ok((metadata, predecessor))
}

fn collect_event_thread_ids(event: &EventMsg, retained_thread_ids: &mut HashSet<String>) {
    match event {
        EventMsg::SubAgentActivity(event) => {
            retain_thread_id(retained_thread_ids, event.agent_thread_id);
        }
        EventMsg::CollabAgentSpawnEnd(event) => {
            if let Some(thread_id) = event.new_thread_id {
                retain_thread_id(retained_thread_ids, thread_id);
            }
        }
        EventMsg::CollabAgentInteractionBegin(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::CollabAgentInteractionEnd(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::CollabWaitingBegin(event) => {
            retain_thread_ids(
                retained_thread_ids,
                event.receiver_thread_ids.iter().copied(),
            );
            retain_thread_ids(
                retained_thread_ids,
                event.receiver_agents.iter().map(|agent| agent.thread_id),
            );
        }
        EventMsg::CollabWaitingEnd(event) => {
            retain_thread_ids(retained_thread_ids, event.statuses.keys().copied());
            retain_thread_ids(
                retained_thread_ids,
                event.agent_statuses.iter().map(|agent| agent.thread_id),
            );
        }
        EventMsg::CollabCloseBegin(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::CollabCloseEnd(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::CollabResumeBegin(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::CollabResumeEnd(event) => {
            retain_thread_id(retained_thread_ids, event.receiver_thread_id);
        }
        EventMsg::ItemStarted(event) => {
            collect_turn_item_thread_ids(&event.item, retained_thread_ids);
        }
        EventMsg::ItemCompleted(event) => {
            collect_turn_item_thread_ids(&event.item, retained_thread_ids);
        }
        _ => {}
    }
}

fn collect_turn_item_thread_ids(item: &CoreTurnItem, retained_thread_ids: &mut HashSet<String>) {
    match item {
        CoreTurnItem::SubAgentActivity(item) => {
            retain_thread_id(retained_thread_ids, item.agent_thread_id);
        }
        CoreTurnItem::CollabAgentToolCall(item) => {
            retain_thread_ids(
                retained_thread_ids,
                item.receiver_thread_ids.iter().copied(),
            );
            retain_thread_ids(
                retained_thread_ids,
                item.receiver_agents.iter().map(|agent| agent.thread_id),
            );
            retain_thread_ids(retained_thread_ids, item.agents_states.keys().copied());
        }
        _ => {}
    }
}

fn retain_thread_ids(
    retained_thread_ids: &mut HashSet<String>,
    thread_ids: impl IntoIterator<Item = ThreadId>,
) {
    retained_thread_ids.extend(
        thread_ids
            .into_iter()
            .map(|thread_id| thread_id.to_string()),
    );
}

fn retain_thread_id(retained_thread_ids: &mut HashSet<String>, thread_id: ThreadId) {
    retained_thread_ids.insert(thread_id.to_string());
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
#[path = "subagent_history_projection_tests.rs"]
mod tests;
