//! Loads stored agent context and prepares the history a child inherits when it forks.

use crate::agent::control::LocalAgentRuntime;
use crate::agent::control::role_prompt_item;
use crate::agent::control::subagent_assignment_item;
use crate::agent::types::SpawnAgentForkMode;
use crate::agent::types::SpawnAgentOptions;
use crate::compact_remote_v2::retained_client_items;
use crate::config::Config;
use crate::context::BaseInstructionsFragment;
use crate::context::ContextualUserFragment;
use crate::context::CostBudgetReminder;
use crate::context::CurrentTimeReminder;
use crate::context::CurrentTimeUnavailable;
use crate::context::DeveloperInstructions;
use crate::context::GuardianApprovedAction;
use crate::context::ManagedDeveloperInstructions;
use crate::context::ModelInstructions;
use crate::context::MultiAgentModeInstructions;
use crate::context::MultiAgentRoleInstructions;
use crate::context::MultiAgentUsageHint;
use crate::context::world_state::IncrementalToolsUpdate;
use crate::context::world_state::PersistentModeState;
use crate::rollout::truncation::unfinished_turn;
use crate::session::ForkStartupItems;
use crate::session::multi_agents::resolve_usage_hints;
use crate::tasks::InterruptedTurnHistoryMarker;
use crate::thread_manager::ForkSnapshot;
use crate::thread_manager::SharedFullHistorySourceReservation;
use crate::thread_manager::ThreadManagerState;
use codex_context_fragments::set_annotated_content;
use codex_context_fragments::to_annotated_content;
use codex_features::Feature;
use codex_history::CodexHarnessMetadata;
use codex_history::InitialHistory;
use codex_history::ResponseItemEnvelope;
use codex_history::RolloutItem;
use codex_prompts::ResolvedMultiAgentMessages;
use codex_protocol::SessionId;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::ContentItem;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::MultiAgentVersion;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::SubAgentSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_thread_store::LoadThreadHistoryParams;
use codex_thread_store::ReadThreadParams;
use std::sync::Arc;

fn sanitize_forked_rollout_item(
    item: &mut RolloutItem,
    version: MultiAgentVersion,
    preserve_context_baselines: bool,
    preserve_fork_prefix: bool,
    history_mode: ThreadHistoryMode,
    mut retain_response: impl FnMut(&mut ResponseItemEnvelope) -> bool,
) -> bool {
    if !((preserve_fork_prefix && matches!(item, RolloutItem::ResponseItem(_)))
        || keep_forked_rollout_item(item, preserve_context_baselines))
        || history_mode == ThreadHistoryMode::Paginated
            && matches!(
                item,
                RolloutItem::EventMsg {
                    event: EventMsg::ItemCompleted(_)
                        | EventMsg::TokenCount(_)
                        | EventMsg::ThreadGoalUpdated(_)
                        | EventMsg::ThreadSettingsApplied(_),
                    ..
                }
            )
    {
        return false;
    }
    let mut retain_envelope = |envelope: &mut ResponseItemEnvelope| {
        let child_retention = envelope.child_retention();
        if child_retention == Some(false) {
            return false;
        }
        let explicitly_retained = child_retention == Some(true);
        if preserve_fork_prefix
            || explicitly_retained
            || (version.uses_v2_runtime()
                && matches!(&envelope.item, ResponseItem::Message { role, .. } if role == "user" || role == "assistant"))
        {
            envelope
                .metadata
                .get_or_insert_default()
                .inherited_user_message = true;
        }
        if let Some(metadata) = &mut envelope.metadata
            && (metadata.sender_user_messages.take().is_some()
                || !matches!(&envelope.item, ResponseItem::Message { role, .. } if role == "user"))
        {
            metadata.user_input_order = None;
        }
        preserve_fork_prefix || explicitly_retained || retain_response(envelope)
    };
    match item {
        RolloutItem::ResponseItem(envelope) => retain_envelope(envelope),
        RolloutItem::Compacted(compacted) => {
            compacted.latest_token_usage_record = None;
            if let Some(metadata) = &mut compacted.resume_metadata {
                metadata.multi_agent_version = Some(version);
                metadata.turn_attribution = None;
                if !preserve_context_baselines {
                    metadata.previous_turn_settings = None;
                }
            }
            compacted.guardian_history = None;
            compacted.retained_context = version
                .uses_v2_runtime()
                .then(codex_history::RetainedContext::default);
            if let Some(history) = &mut compacted.replacement_history {
                history.retain_mut(&mut retain_envelope);
            }
            true
        }
        RolloutItem::WorldState(world_state)
            if version.uses_v2_runtime() || preserve_fork_prefix =>
        {
            world_state.state.remove("multi_agent_usage_hint");
            true
        }
        _ => true,
    }
}

/// Project an ancestor prefix as agent context without changing referenced source history.
pub(crate) fn sanitize_agent_fork_prefix(
    items: &mut Vec<RolloutItem>,
    prefix_len: usize,
    version: MultiAgentVersion,
) -> usize {
    let prefix_len = prefix_len.min(items.len());
    let removed = items
        .extract_if(..prefix_len, |item| {
            !sanitize_forked_rollout_item(
                item,
                version,
                /*preserve_context_baselines*/ true,
                /*preserve_fork_prefix*/ true,
                ThreadHistoryMode::Paginated,
                |_| true,
            )
        })
        .count();
    prefix_len - removed
}

/// Project immutable ancestor ranges when reading a referenced agent fork.
pub(crate) fn sanitize_referenced_agent_fork(
    thread_id: ThreadId,
    history: &mut Arc<Vec<RolloutItem>>,
    version: MultiAgentVersion,
) -> CodexResult<()> {
    let Some(RolloutItem::SessionMeta(meta)) = history.first() else {
        return Ok(());
    };
    let Some(history_base) = meta.meta.history_base else {
        return Ok(());
    };
    if meta.meta.id != thread_id
        || meta.meta.forked_from_id.is_none()
        || meta.meta.subagent_history_start_ordinal.is_some()
        || meta.meta.session_id == SessionId::from(thread_id)
    {
        return Ok(());
    }
    let boundary = history
        .iter()
        .position(|item| match item {
            RolloutItem::EventMsg {
                event: EventMsg::ThreadSettingsApplied(event),
                ..
            } => event.thread_id == Some(thread_id),
            // A bounded context scan can begin at a child-owned compaction, omitting
            // the original startup event. Its catalog snapshot identifies its owner.
            RolloutItem::Compacted(checkpoint) => checkpoint
                .resume_metadata
                .as_ref()
                .and_then(|metadata| metadata.dynamic_tools.as_ref())
                .is_some_and(|snapshot| snapshot.thread_id == thread_id),
            _ => false,
        })
        .or_else(|| {
            // Revert can truncate before the child's startup event. If the
            // physical base ends inside the logical parent prefix, all surviving
            // context is inherited.
            meta.meta
                .forked_from_ordinal_exclusive
                .filter(|cutoff| history_base.end_ordinal_exclusive <= *cutoff)
                .map(|_| history.len())
        })
        .ok_or_else(|| {
            CodexErr::InvalidRequest(
                "referenced agent fork history is missing its child boundary".to_string(),
            )
        })?;
    sanitize_agent_fork_prefix(Arc::make_mut(history), boundary, version);
    Ok(())
}

pub(super) struct PreparedForkHistory {
    pub(super) history: InitialHistory,
    pub(super) history_mode: Option<ThreadHistoryMode>,
    pub(super) startup_items: ForkStartupItems,
    pub(super) source_reservation: Option<SharedFullHistorySourceReservation>,
}

impl LocalAgentRuntime {
    pub(crate) async fn retained_items_for_fresh_child(
        &self,
        initial_history: &InitialHistory,
        session_source: &SessionSource,
    ) -> Vec<ResponseItemEnvelope> {
        // Full-history forks already carry their retained items.
        let (InitialHistory::New, Some(parent_thread_id)) =
            (initial_history, session_source.parent_thread_id())
        else {
            return Vec::new();
        };
        let Ok(manager) = self.upgrade() else {
            return Vec::new();
        };
        let Ok(parent) = manager.get_thread(parent_thread_id).await else {
            return Vec::new();
        };
        let history = parent.session.clone_history().await;
        let mut items: Vec<_> = retained_client_items(
            history.annotated_items(),
            &history.file_audio_durations,
            |item| item.child_retention() == Some(true),
            /*window_features*/ None,
        )
        .into_values()
        .collect();
        for item in &mut items {
            let parent_metadata = item.metadata.take().unwrap_or_default();
            // Keep item metadata needed for retention and replay. Checkpoints belong to the child.
            item.metadata = Some(CodexHarnessMetadata {
                retain_across_windows: parent_metadata.retain_across_windows,
                retain_in_children: parent_metadata.retain_in_children,
                retained_source: parent_metadata.retained_source,
                history_truncation_token_limit: parent_metadata.history_truncation_token_limit,
                tool_audio_budget_applied: parent_metadata.tool_audio_budget_applied,
                image_replay_sources: parent_metadata.image_replay_sources,
                file_audio_transcripts: parent_metadata.file_audio_transcripts,
                inline_audio_transcripts: parent_metadata.inline_audio_transcripts,
                omitted_tool_audio_transcripts: parent_metadata.omitted_tool_audio_transcripts,
                inherited_user_message: true,
                ..Default::default()
            });
        }
        items
    }
}

fn keep_forked_rollout_item(item: &RolloutItem, preserve_context_baselines: bool) -> bool {
    match item {
        RolloutItem::ResponseItem(envelope) if envelope.child_retention() == Some(true) => true,
        RolloutItem::ResponseItem(envelope) => match &envelope.item {
            ResponseItem::Message { role, phase, .. } => match role.as_str() {
                "system" | "developer" | "user" => true,
                "assistant" => matches!(
                    phase,
                    Some(MessagePhase::PartialAnswer | MessagePhase::FinalAnswer)
                ),
                _ => false,
            },
            ResponseItem::AdditionalTools { .. }
            | ResponseItem::FunctionCallOutput { call_id: None, .. }
            | ResponseItem::ConfigurationUpdate { .. } => true,
            ResponseItem::AgentMessage { .. }
            | ResponseItem::Reasoning { .. }
            | ResponseItem::LocalShellCall { .. }
            | ResponseItem::FunctionCall { .. }
            | ResponseItem::ToolSearchCall { .. }
            | ResponseItem::FunctionCallOutput {
                call_id: Some(_), ..
            }
            | ResponseItem::CustomToolCall { .. }
            | ResponseItem::CustomToolCallOutput { .. }
            | ResponseItem::ToolSearchOutput { .. }
            | ResponseItem::WebSearchCall { .. }
            | ResponseItem::ImageGenerationCall { .. }
            | ResponseItem::Compaction { .. }
            | ResponseItem::CompactionTrigger { .. }
            | ResponseItem::ContextCompaction { .. }
            | ResponseItem::Other => false,
        },
        RolloutItem::RealtimeItem(_)
        | RolloutItem::InterAgentCommunication(_)
        | RolloutItem::InterAgentCommunicationMetadata { .. }
        | RolloutItem::RetainedContext(_)
        | RolloutItem::SecurityRiskScore(_) => false,
        // Full-history forks preserve the cached prompt prefix and can keep diffing
        // from the parent's durable baseline unless legacy compaction requires rebuilding it.
        RolloutItem::TurnContext(_) | RolloutItem::WorldState(_) => preserve_context_baselines,
        // Child threads inherit model context, not the parent's cumulative usage state.
        RolloutItem::TokenUsageRecord(_)
        | RolloutItem::EventMsg {
            event: EventMsg::RawResponseCompleted(_),
            ..
        } => false,
        RolloutItem::DynamicToolsUpdated { .. }
        | RolloutItem::RolloutReference(_)
        | RolloutItem::Compacted(_)
        | RolloutItem::EventMsg { .. }
        | RolloutItem::SessionMeta(_) => true,
    }
}

fn retain_forked_developer_message(item: &mut ResponseItem, usage_hint_texts: &[String]) -> bool {
    if !matches!(item, ResponseItem::Message { role, .. } if role == "developer") {
        return true;
    }

    let Some(mut content) = to_annotated_content(item) else {
        return false;
    };
    content.retain(|content_item| {
        // Leave base instructions for the later context-baseline retention check.
        if content_item.kind().as_str() == BaseInstructionsFragment::KIND {
            return true;
        }
        // Persisted role hints can predate the current bundled wording and lack markers.
        if matches!(
            content_item.kind().as_str(),
            GuardianApprovedAction::KIND
                | MultiAgentRoleInstructions::KIND
                | MultiAgentUsageHint::KIND
        ) {
            return false;
        }
        let ContentItem::InputText { text } = content_item.content() else {
            return true;
        };

        !(MultiAgentRoleInstructions::matches_text(text)
            || text
                .starts_with(crate::guardian::AUTO_REVIEW_DENIED_ACTION_APPROVAL_DEVELOPER_PREFIX)
            || MultiAgentModeInstructions::matches_text(text)
            || CurrentTimeReminder::matches_text(text)
            || CostBudgetReminder::matches_text(text)
            || CurrentTimeUnavailable::matches_text(text)
            || usage_hint_texts
                .iter()
                .any(|usage_hint_text| usage_hint_text == text))
    });
    !content.is_empty() && set_annotated_content(item, content).is_some()
}

pub(super) async fn load_agent_model_context(
    state: &ThreadManagerState,
    thread_id: ThreadId,
    history_mode: ThreadHistoryMode,
) -> CodexResult<codex_thread_store::StoredModelContext> {
    let params = LoadThreadHistoryParams {
        thread_id,
        include_archived: true,
    };
    match history_mode {
        ThreadHistoryMode::Legacy => state.load_legacy_model_context(params).await,
        ThreadHistoryMode::Paginated => state.load_latest_model_context(params).await,
    }
}

/// Prepare fork history while leaving startup settings and timing with the caller.
#[tracing::instrument(name = "agent.spawn.prepare_forked_history", skip_all)]
pub(super) async fn prepare_forked_history(
    state: &ThreadManagerState,
    session_source: &SessionSource,
    options: &SpawnAgentOptions,
    config: &Config,
    multi_agent_version: MultiAgentVersion,
    allow_rollout_references: bool,
) -> CodexResult<PreparedForkHistory> {
    let is_goal_supervisor_helper =
        crate::goal_supervisor::is_goal_supervisor_helper_source(session_source);
    if options.fork_parent_spawn_call_id.is_none() && !is_goal_supervisor_helper {
        return Err(CodexErr::Fatal(
            "spawn_agent fork requires a parent spawn call id".to_string(),
        ));
    }
    let Some(fork_mode) = options.fork_mode.as_ref() else {
        return Err(CodexErr::Fatal(
            "spawn_agent fork requires a fork mode".to_string(),
        ));
    };
    let SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id, ..
    }) = session_source
    else {
        return Err(CodexErr::Fatal(
            "spawn_agent fork requires a thread-spawn session source".to_string(),
        ));
    };

    let parent_thread_id = *parent_thread_id;
    let parent_thread = state.get_thread(parent_thread_id).await?;
    let (subagent_developer_instructions, parent_developer_instructions) = match (
        multi_agent_version,
        config
            .multi_agent_v2
            .subagent_developer_instructions
            .as_ref(),
    ) {
        (MultiAgentVersion::V2 | MultiAgentVersion::V3, override_instructions)
            if override_instructions.is_some() || session_source.get_agent_role().is_some() =>
        {
            let parent_developer_instructions = match parent_thread
                .session
                .new_default_turn()
                .await
                .developer_instructions
                .clone()
            {
                Some(instructions) if !instructions.is_empty() => Some(instructions),
                Some(_) | None => None,
            };
            (
                Some(config.developer_instructions.clone().unwrap_or_default()),
                parent_developer_instructions,
            )
        }
        (MultiAgentVersion::Disabled | MultiAgentVersion::V1, _)
        | (MultiAgentVersion::V2 | MultiAgentVersion::V3, _) => (None, None),
    };
    let parent_history_mode = parent_thread.config_snapshot().await.history_mode;
    // `record_conversation_items` only queues persistence writes asynchronously.
    // Flush before snapshotting store history for a fork.
    parent_thread.ensure_rollout_materialized().await;
    parent_thread.flush_rollout().await?;

    let destination_history_mode = matches!(parent_history_mode, ThreadHistoryMode::Paginated)
        .then_some(ThreadHistoryMode::Paginated);
    let mut supervisor_last_parent_message_at = None;
    let mut ephemeral_supervisor_model_history = None;
    let ephemeral_supervisor_store = if is_goal_supervisor_helper
        && config.ephemeral
        && parent_history_mode == ThreadHistoryMode::Paginated
    {
        match parent_thread
            .session
            .services
            .thread_store
            .as_any()
            .downcast_ref::<codex_thread_store::LocalThreadStore>()
        {
            Some(store) if store.state_db().await.is_some() => Some(store),
            _ => None,
        }
    } else {
        None
    };
    let (
        mut forked_rollout_items,
        reference_backed_history,
        source_reservation,
        forked_from_ordinal_exclusive,
    ) = match fork_mode {
        SpawnAgentForkMode::FullHistory if ephemeral_supervisor_store.is_some() => {
            let store = ephemeral_supervisor_store.expect("local store checked above");
            let rollout_path = parent_thread
                .session
                .current_rollout_path()
                .await
                .map_err(|err| CodexErr::Fatal(err.to_string()))?
                .ok_or_else(|| CodexErr::Fatal("supervisor parent has no rollout".into()))?;
            let rollout_id = codex_rollout::rollout_id_from_path(rollout_path.as_path())
                .ok_or_else(|| CodexErr::Fatal("supervisor parent has no rollout ID".into()))?;
            // Ephemeral helpers never publish a child reference. Freezing their source
            // would retain a full snapshot after every check-in, including failed spawns.
            let prepared = store
                .prepare_fork_without_response_history_for_rollout(
                    codex_thread_store::PrepareForkParams {
                        thread_id: parent_thread_id,
                        boundary: codex_thread_store::ForkBoundary::Latest,
                    },
                    rollout_id,
                    /*ephemeral_context_only*/ true,
                )
                .await
                .map_err(|err| CodexErr::Fatal(err.to_string()))?;
            let mut cursor = None;
            loop {
                let page = store
                    .list_turns(codex_thread_store::ListTurnsParams {
                        thread_id: parent_thread_id,
                        include_archived: false,
                        cursor,
                        page_size: 32,
                        sort_direction: codex_thread_store::SortDirection::Desc,
                        items_view: codex_thread_store::StoredTurnItemsView::NotLoaded,
                    })
                    .await
                    .map_err(|err| CodexErr::Fatal(err.to_string()))?;
                supervisor_last_parent_message_at =
                    page.turns.iter().find_map(|turn| turn.completed_at);
                if supervisor_last_parent_message_at.is_some() || page.next_cursor.is_none() {
                    break;
                }
                cursor = page.next_cursor;
            }
            let mut model_history = prepared.model_context.as_ref().clone();
            if let Some(meta) = model_history.iter_mut().find_map(|item| match item {
                RolloutItem::SessionMeta(meta) => Some(meta),
                _ => None,
            }) {
                // This copy already contains the inherited model context. Debug
                // materialization must not prepend its original history_base again.
                meta.meta.history_base = None;
            }
            ephemeral_supervisor_model_history = Some(model_history.clone());
            let end_ordinal = prepared.source_end_ordinal_exclusive;
            (
                model_history,
                None,
                Some(Arc::new(std::sync::Mutex::new(
                    crate::thread_manager::FullHistorySourceReservation::Prepared {
                        _prepared: Box::new(prepared),
                    },
                ))),
                end_ordinal,
            )
        }
        SpawnAgentForkMode::FullHistory
            if allow_rollout_references
                && parent_thread
                    .session
                    .services
                    .thread_store
                    .as_any()
                    .is::<codex_thread_store::LocalThreadStore>()
                && !(is_goal_supervisor_helper && config.ephemeral) =>
        {
            let materialization = if is_goal_supervisor_helper {
                crate::thread_manager::FullHistoryLogicalMaterialization::SupervisorContinuity
            } else {
                crate::thread_manager::FullHistoryLogicalMaterialization::CompleteResponseHistory
            };
            let (
                reference_history,
                logical_history,
                model_history,
                last_parent_message_at,
                reservation,
                end_ordinal,
            ) = state
                .reference_backed_full_history(
                    parent_thread_id,
                    config.codex_home.as_path(),
                    materialization,
                )
                .await?;
            if is_goal_supervisor_helper {
                supervisor_last_parent_message_at = last_parent_message_at;
            }
            (
                logical_history,
                Some((
                    reference_history.get_rollout_items().to_vec(),
                    model_history,
                )),
                Some(Arc::new(std::sync::Mutex::new(reservation))),
                end_ordinal,
            )
        }
        SpawnAgentForkMode::FullHistory => {
            let mut history = if is_goal_supervisor_helper
                && config.ephemeral
                && parent_thread
                    .session
                    .services
                    .thread_store
                    .as_any()
                    .is::<codex_thread_store::LocalThreadStore>()
            {
                state
                    .load_latest_model_context(LoadThreadHistoryParams {
                        thread_id: parent_thread_id,
                        include_archived: true,
                    })
                    .await?
                    .items
            } else {
                load_agent_model_context(state, parent_thread_id, parent_history_mode)
                    .await?
                    .items
            };
            if is_goal_supervisor_helper
                && config.ephemeral
                && let Some(meta) = history.iter_mut().find_map(|item| match item {
                    RolloutItem::SessionMeta(meta) => Some(meta),
                    _ => None,
                })
            {
                meta.meta.history_base = None;
            }
            if is_goal_supervisor_helper {
                supervisor_last_parent_message_at =
                    history.iter().rev().find_map(|item| match item {
                        RolloutItem::EventMsg(EventMsg::TurnComplete(event)) => event.completed_at,
                        _ => None,
                    });
            }
            (history, None, None, None)
        }
    };
    let dynamic_tools =
        codex_history::latest_dynamic_tools(&forked_rollout_items).map(<[_]>::to_vec);
    if is_goal_supervisor_helper {
        let mut tail = Vec::new();
        if let Some(role_prompt) =
            crate::session::load_agent_role_prompt(config, session_source).await
        {
            tail.push(role_prompt_item(role_prompt));
        }
        let mut boot_context = Vec::new();
        if let Some(state_db) = parent_thread.session.state_db().as_ref()
            && let Ok(Some(parent_goal)) = state_db
                .thread_goals()
                .get_thread_goal(parent_thread_id)
                .await
        {
            let goal_id = parent_goal.goal_id.clone();
            let parent_goal = crate::goal_supervisor::protocol_goal_from_state(parent_goal);
            boot_context.push(
                crate::goal_supervisor::supervisor_continuity_context_item(
                    &parent_thread.session,
                    &goal_id,
                    &parent_goal,
                    supervisor_last_parent_message_at,
                )
                .await,
            );
        }
        let agent_control = parent_thread
            .session
            .services
            .local_agent_runtime
            .control(parent_thread.session.session_id());
        boot_context.extend(
            agent_control
                .supervisor_boot_context_items(state, parent_thread_id)
                .await,
        );
        for item in boot_context {
            let RolloutItem::ResponseItem(item) = item else {
                return Err(CodexErr::Fatal(
                    "goal supervisor boot context must contain response items".to_string(),
                ));
            };
            tail.push(item.item);
        }
        if let Some(initial_task_message) = options.initial_task_message.clone() {
            tail.push(subagent_assignment_item(
                session_source,
                initial_task_message,
            ));
        }
        let (history, startup_items) = match reference_backed_history {
            Some((reference_items, model_items)) => (
                InitialHistory::Forked(reference_items),
                ForkStartupItems::with_model_history_override(
                    model_items,
                    /*shared_model_response_items*/ None,
                    /*shared_model_state*/ None,
                ),
            ),
            None => (
                InitialHistory::Forked(forked_rollout_items),
                match ephemeral_supervisor_model_history {
                    Some(model_items) => ForkStartupItems::with_model_history_override(
                        model_items,
                        /*shared_model_response_items*/ None,
                        /*shared_model_state*/ None,
                    ),
                    None => ForkStartupItems::default(),
                },
            ),
        };
        return Ok(PreparedForkHistory {
            history,
            history_mode: destination_history_mode,
            startup_items: startup_items
                .with_tail_items(tail)
                .with_dynamic_tools(dynamic_tools)
                .with_forked_from_ordinal_exclusive(forked_from_ordinal_exclusive),
            source_reservation,
        });
    }
    let unsanitized_parent_history = reference_backed_history
        .as_ref()
        .map(|_| serde_json::to_value(&forked_rollout_items))
        .transpose()?;

    let multi_agent_v2_usage_hint_texts_to_filter: Vec<String> =
        if multi_agent_version.uses_v2_runtime() {
            let parent_config = parent_thread.session.get_config().await;
            let parent_usage_hints = resolve_usage_hints(
                &parent_config.multi_agent_v2,
                ResolvedMultiAgentMessages::for_roles(multi_agent_version, /*model*/ None),
                !parent_config.update_plan_enabled,
                /*subagent_limit*/ None,
                parent_config.features.enabled(Feature::ConfigTools),
            );
            [parent_usage_hints.root, parent_usage_hints.subagent]
                .into_iter()
                .flatten()
                .map(|instructions| instructions.body().into_text().unwrap_or_default())
                .collect()
        } else {
            Vec::new()
        };
    let mut preserve_context_baselines = true;
    for item in forked_rollout_items.iter().rev() {
        let RolloutItem::Compacted(compacted) = item else {
            continue;
        };
        // Legacy checkpoints force the child to rebuild context regardless of the
        // live parent's reference baseline; an older superseded checkpoint does not.
        if compacted.replacement_history.is_none() {
            preserve_context_baselines = false;
        }
        break;
    }
    let mut replaced_parent_developer_instructions = false;
    let preserve_fork_prefix = multi_agent_version.uses_v2_runtime()
        && config.multi_agent_v2.preserve_fork_prefix
        && preserve_context_baselines;
    if preserve_fork_prefix && let Some(turn) = unfinished_turn(&forked_rollout_items) {
        turn.close(
            &mut forked_rollout_items,
            InterruptedTurnHistoryMarker::Disabled,
        );
    }
    let retain_forked_item = |envelope: &mut ResponseItemEnvelope, replaced: &mut bool| {
        let response_item = &mut envelope.item;
        // Tool declarations and their comparison baseline must survive or be rebuilt together.
        // Apply this to both standalone items and compaction replacement histories.
        if matches!(response_item, ResponseItem::AdditionalTools { .. }) {
            return preserve_context_baselines;
        }
        if matches!(response_item, ResponseItem::AgentMessage { .. }) {
            return false;
        }
        if !retain_forked_developer_message(
            response_item,
            &multi_agent_v2_usage_hint_texts_to_filter,
        ) {
            return false;
        }

        if matches!(response_item, ResponseItem::Message { role, .. } if role == "developer") {
            let Some(mut content) = to_annotated_content(response_item) else {
                return false;
            };
            content.retain_mut(|content_item| {
                if matches!(
                    content_item.kind().as_str(),
                    BaseInstructionsFragment::KIND | IncrementalToolsUpdate::KIND
                ) {
                    return preserve_context_baselines;
                }
                let ContentItem::InputText { text } = content_item.content_mut() else {
                    return true;
                };
                if ManagedDeveloperInstructions::matches_text(text)
                    || ModelInstructions::matches_text(text)
                    || PersistentModeState::matches_text(text)
                {
                    // If the child will rebuild its initial context, drop the inherited
                    // instructions; startup will add the current requirements and effort
                    // instructions once.
                    return preserve_context_baselines;
                }
                let (Some(parent_developer_instructions), Some(subagent_developer_instructions)) = (
                    parent_developer_instructions.as_ref(),
                    subagent_developer_instructions.as_ref(),
                ) else {
                    return true;
                };
                // TODO(anp) track better message fragment provenance in rollouts.
                if !text.contains(parent_developer_instructions) {
                    return true;
                }

                *replaced = true;
                let replacement = if preserve_context_baselines {
                    subagent_developer_instructions.as_str()
                } else {
                    ""
                };
                *text = text.replace(parent_developer_instructions, replacement);
                !text.is_empty()
            });
            return !content.is_empty() && set_annotated_content(response_item, content).is_some();
        }

        true
    };
    forked_rollout_items.retain_mut(|item| {
        let keep = (preserve_fork_prefix && matches!(item, RolloutItem::ResponseItem(_)))
            || keep_forked_rollout_item(item, preserve_context_baselines);
        if !keep
            || destination_history_mode == Some(ThreadHistoryMode::Paginated)
                && matches!(
                    &*item,
                    RolloutItem::EventMsg(
                        EventMsg::ItemCompleted(_)
                            | EventMsg::TokenCount(_)
                            | EventMsg::ThreadGoalUpdated(_)
                            | EventMsg::ThreadSettingsApplied(_),
                    )
                )
        {
            return false;
        }

        match item {
            RolloutItem::ResponseItem(response_item) => {
                retain_forked_item(response_item, &mut replaced_parent_developer_instructions)
            }
            RolloutItem::Compacted(compacted) => {
                // This compaction becomes part of the subagent's initial history. Rewrite its
                // metadata to describe the child rather than the parent.
                compacted.latest_token_usage_record = None;
                if let Some(resume_metadata) = &mut compacted.resume_metadata {
                    resume_metadata.multi_agent_version = Some(multi_agent_version);
                    resume_metadata.turn_attribution = None;
                    if !preserve_context_baselines {
                        resume_metadata.previous_turn_settings = None;
                    }
                }
                // Parent-local review evidence must not become the child's authorization.
                // Root user authorization is collected separately by the host.
                compacted.guardian_history = None;
                compacted.retained_context_replay = None;
                // Only V2 fetches root authorization live. Its local scope starts known-empty;
                // V1 must remain incomplete when inherited authorization has been stripped.
                compacted.retained_context = (multi_agent_version == MultiAgentVersion::V2)
                    .then(codex_history::RetainedContext::default);
                if let Some(replacement_history) = compacted.replacement_history.as_mut() {
                    // Matches before this checkpoint cannot survive its replacement history.
                    replaced_parent_developer_instructions = false;
                    replacement_history.retain_mut(|response_item| {
                        retain_forked_item(
                            response_item,
                            &mut replaced_parent_developer_instructions,
                        )
                    });
                }
                true
            }
            RolloutItem::WorldState(world_state) => {
                if multi_agent_version == MultiAgentVersion::V2 {
                    world_state.state.remove("multi_agent_usage_hint");
                }
                true
            }
            RolloutItem::RealtimeItem(_) => false,
            RolloutItem::DynamicToolsUpdated { .. }
            | RolloutItem::RolloutReference(_)
            | RolloutItem::EventMsg(_)
            | RolloutItem::SessionMeta(_)
            | RolloutItem::TurnContext(_)
            | RolloutItem::InterAgentCommunication(_)
            | RolloutItem::InterAgentCommunicationMetadata { .. } => true,
            RolloutItem::RetainedContext(_)
            | RolloutItem::TokenUsageRecord(_)
            | RolloutItem::SecurityRiskScore(_) => false,
        }
        sanitize_forked_rollout_item(
            item,
            multi_agent_version,
            preserve_context_baselines,
            preserve_fork_prefix,
            parent_history_mode,
            |response| retain_forked_item(response, &mut replaced_parent_developer_instructions),
        )
    });
    if preserve_fork_prefix {
        forked_rollout_items.push(RolloutItem::ResponseItem(
            ContextualUserFragment::into(MultiAgentUsageHint::new(
                "You are now a newly spawned child agent. The preceding conversation is inherited parent context. Follow your own role, identity, and task below; earlier identities, tasks, and action-specific approvals belong to your ancestors. Inherited tool calls are historical records; live tool sessions and process handles are not inherited. Report your result to your parent.",
            )).into(),
        ));
    }
    if let (Some((reference_rollout_items, _)), Some(unsanitized_parent_history)) =
        (reference_backed_history, unsanitized_parent_history)
        && serde_json::to_value(&forked_rollout_items)? == unsanitized_parent_history
    {
        forked_rollout_items = reference_rollout_items;
    } else {
        forked_rollout_items.retain_mut(|item| match item {
            RolloutItem::SessionMeta(meta) => {
                meta.meta.history_base = None;
                true
            }
            RolloutItem::RolloutReference(_) => false,
            _ => true,
        });
    }
    // Full forks reuse the parent's reference context instead of rebuilding it. If that
    // context omitted the parent's developer fragment, append the child's override so its
    // instructions still reach the model exactly once.
    if let Some(subagent_developer_instructions) = subagent_developer_instructions.as_ref()
        && preserve_context_baselines
        && !replaced_parent_developer_instructions
        && !subagent_developer_instructions.is_empty()
        && parent_thread
            .session
            .reference_context_item()
            .await
            .is_some()
    {
        let developer_message = ContextualUserFragment::into(DeveloperInstructions::new(
            subagent_developer_instructions,
        ));
        forked_rollout_items.push(RolloutItem::ResponseItem(developer_message.into()));
    }
    if preserve_context_baselines
        && multi_agent_version.uses_v2_runtime()
        && let Some(subagent_usage_hint) = options
            .multi_agent_v2_usage_hints
            .as_ref()
            .map(|hints| hints.subagent.clone())
            .unwrap_or_else(|| {
                resolve_usage_hints(
                    &config.multi_agent_v2,
                    ResolvedMultiAgentMessages::for_roles(multi_agent_version, /*model*/ None),
                    !config.update_plan_enabled,
                    parent_thread
                        .session
                        .services
                        .local_agent_runtime
                        .subagent_limit_override(),
                    config.features.enabled(Feature::ConfigTools),
                )
                .subagent
            })
    {
        let subagent_usage_hint_message = ContextualUserFragment::into(subagent_usage_hint);
        forked_rollout_items.push(RolloutItem::ResponseItem(
            subagent_usage_hint_message.into(),
        ));
    }
    Ok(PreparedForkHistory {
        history: InitialHistory::Forked(forked_rollout_items),
        history_mode: destination_history_mode,
        startup_items: ForkStartupItems::default()
            .with_tail_items(
                options
                    .initial_task_message
                    .clone()
                    .into_iter()
                    .map(|message| subagent_assignment_item(session_source, message))
                    .collect(),
            )
            .with_dynamic_tools(dynamic_tools)
            .with_forked_from_ordinal_exclusive(forked_from_ordinal_exclusive),
        source_reservation,
    })
}
