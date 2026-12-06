//! Defines which persisted history entries count as rollbackable user turns.
//!
//! Legacy `ThreadRolledBack { num_turns }` does not mean “drop the last N JSONL records.” A turn
//! can include contextual user/developer messages, paired `ResponseItem` + `UserMessage` records,
//! inter-agent communication, or compaction replacement history.
//!
//! This module mirrors the legacy cold-resume rollback boundary rules for persisted rollout shapes.
//! It stays local to migration because core's live predicate also knows about dynamically
//! registered contextual fragments that thread-store should not depend on.

use codex_protocol::items::parse_hook_prompt_fragment;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::APPS_INSTRUCTIONS_OPEN_TAG;
use codex_protocol::protocol::CATALOG_APPS_INSTRUCTIONS_OPEN_TAG;
use codex_protocol::protocol::InterAgentCommunication;
use codex_rollout::ResponseItemEnvelope;
use codex_rollout::RetainedInputSource;

// Frozen legacy equivalent of core::compact::is_summary_message: the exact
// codex_prompts::SUMMARY_PREFIX, including the required following newline.
const LEGACY_SUMMARY_PREFIX: &str = concat!(
    "Another language model started to solve this problem and produced a summary of its ",
    "thinking process. You also have access to the state of the tools that were used by that ",
    "language model. Use this to build on the work that has already been done and avoid ",
    "duplicating work. Here is the summary produced by the other language model, use the ",
    "information in this summary to assist with your own analysis:\n",
);

/// Match the rollback boundaries used by legacy history reconstruction without
/// treating every persisted lifecycle as a user turn. This intentionally stays
/// local to the frozen migration adapter: the full core predicate also knows
/// about dynamically registered contextual fragments that thread-store cannot
/// depend on.
pub(super) fn counts_as_boundary(envelope: &ResponseItemEnvelope) -> bool {
    if envelope
        .metadata
        .as_ref()
        .is_some_and(|metadata| metadata.realtime_session_end_input)
    {
        return false;
    }
    let response = &envelope.item;
    if matches!(response, ResponseItem::AgentMessage { .. }) {
        return true;
    }
    let ResponseItem::Message { role, content, .. } = response else {
        return false;
    };
    (role == "user"
        && !is_known_contextual_user_message_content(content)
        && !content.iter().any(|part| {
            matches!(part,
            ContentItem::InputText { text } if text.starts_with(LEGACY_SUMMARY_PREFIX))
        }))
        || (role == "assistant" && InterAgentCommunication::is_message_content(content))
}

pub(super) fn is_pre_turn_context_update(response: &ResponseItem) -> bool {
    let ResponseItem::Message { role, content, .. } = response else {
        return false;
    };
    (role == "user" && is_known_contextual_user_message_content(content))
        || (role == "developer" && is_known_contextual_developer_message_content(content))
}

/// Apply the same response-history cut used by legacy cold resume to a persisted
/// compaction checkpoint. The migration adapter uses a frozen contextual-fragment
/// matcher because thread-store cannot depend on core's runtime fragment registry.
pub(super) fn drop_last_n_user_turns(history: &mut Vec<ResponseItemEnvelope>, num_turns: u32) {
    if num_turns == 0 {
        return;
    }
    let user_positions = history
        .iter()
        .enumerate()
        .filter_map(|(index, item)| counts_as_boundary(item).then_some(index))
        .collect::<Vec<_>>();
    let Some(&first_turn_index) = user_positions.first() else {
        return;
    };
    let count = usize::try_from(num_turns).unwrap_or(usize::MAX);
    let mut cut_index = if count >= user_positions.len() {
        first_turn_index
    } else {
        user_positions[user_positions.len() - count]
    };
    let acceptance_boundary =
        RetainedInputSource::from(history[cut_index].metadata.as_ref()).acceptance_order();
    while cut_index > first_turn_index
        && !history[cut_index - 1]
            .metadata
            .as_ref()
            .is_some_and(|metadata| metadata.realtime_session_end_input)
        && is_pre_turn_context_update(&history[cut_index - 1].item)
    {
        cut_index -= 1;
    }
    history.truncate(cut_index);
    if let Some(boundary) = acceptance_boundary {
        // Match live rollback when assistant output precedes an earlier-accepted steer.
        history.retain(|envelope| {
            !(matches!(&envelope.item, ResponseItem::Message { role, .. } if role == "assistant")
                || matches!(&envelope.item, ResponseItem::FunctionCall { .. }))
                || RetainedInputSource::from(envelope.metadata.as_ref())
                    .acceptance_order()
                    .is_none_or(|order| order < boundary)
        });
    }
}

fn is_known_contextual_user_message_content(content: &[ContentItem]) -> bool {
    content.iter().any(|item| {
        let ContentItem::InputText { text } = item else {
            return false;
        };
        is_known_contextual_user_text(text)
    })
}

fn is_known_contextual_developer_message_content(content: &[ContentItem]) -> bool {
    // Keep core/event_mapping.rs's persisted developer prefixes: trimming these records
    // also supplies the source turn IDs used to remove retained verified answers.
    content.iter().any(|item| {
        let ContentItem::InputText { text } = item else {
            return false;
        };
        let text = text.trim_start();
        [
            "<permissions instructions>",
            "Approved command prefix saved:",
            "<model_switch>",
            "<managed_developer_instructions>",
            "<persistent_mode>",
            APPS_INSTRUCTIONS_OPEN_TAG,
            CATALOG_APPS_INSTRUCTIONS_OPEN_TAG,
            "<collaboration_mode>",
            "<multi_agent_role>",
            "<multi_agent_mode>",
            "<environments_instructions>",
            "<git_attribution>",
            "<plugins_instructions>",
            "<realtime_conversation>",
            "<skills_instructions>",
            "<tools>",
            "<personality_spec>",
            "<token_budget>",
            "<context_window>",
            "<context_window_guidance>",
            "<rollout_budget>",
        ]
        .iter()
        .any(|prefix| {
            text.get(..prefix.len())
                .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix))
        })
    })
}

// Keep this frozen alongside the legacy migration adapter. Core's live predicate also knows
// about dynamically registered fragments, but legacy rollouts only need these persisted shapes.
pub(super) fn is_known_contextual_user_text(text: &str) -> bool {
    let text = text.trim();
    parse_hook_prompt_fragment(text).is_some()
        || [
            ("# AGENTS.md instructions", "</INSTRUCTIONS>"),
            ("<environment_context>", "</environment_context>"),
            ("<skill>", "</skill>"),
            ("<user_shell_command>", "</user_shell_command>"),
            ("<turn_aborted>", "</turn_aborted>"),
            ("<subagent_notification>", "</subagent_notification>"),
            ("<recommended_plugins>", "</recommended_plugins>"),
            ("<goal_context>", "</goal_context>"),
        ]
        .iter()
        .any(|(start, end)| text.starts_with(start) && text.ends_with(end))
        || (text.starts_with("<external_")
            && text
                .split_once('>')
                .and_then(|(start, _)| start.strip_prefix("<external_"))
                .is_some_and(|key| text.ends_with(&format!("</external_{key}>"))))
        || (text.starts_with("<codex_internal_context")
            && text.ends_with("</codex_internal_context>"))
        || text.starts_with(
            "Warning: The maximum number of unified exec processes you can keep open is",
        )
        || (text.starts_with("Warning: apply_patch was requested via ")
            && text.ends_with("Use the apply_patch tool instead of exec_command."))
        || text.starts_with(
            "Warning: Your account was flagged for potentially high-risk cyber activity",
        )
}
