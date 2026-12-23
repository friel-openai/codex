//! Decodes common rollout payloads without buffering the entire outer tagged enum.
//!
//! The existing decoder remains authoritative for numbers that Serde's generic enum buffer can
//! represent differently. In particular, bypassing that buffer can newly accept an oversized
//! integer in an otherwise ignored field and change the records included in a migration.

use codex_rollout::ResponseItemEnvelope;
use codex_rollout::RolloutItem;
use codex_rollout::RolloutLine;
use serde::de::Error as _;
use serde_json::Value;

pub(super) fn decode(value: Value) -> serde_json::Result<RolloutLine> {
    // Only the disk decoder binds image references to typed slots. It also strips
    // private tokens supplied directly in a payload instead of the images envelope.
    if value.get("images").is_some() {
        return codex_rollout::decode_rollout_line(value);
    }
    let kind = value.get("type").and_then(Value::as_str);
    if kind == Some("event_msg")
        && value
            .get("payload")
            .and_then(|payload| payload.get("error"))
            .is_some()
    {
        // Only the rollout decoder validates and retains rejected audio IDs outside EventMsg.
        return codex_rollout::decode_rollout_line(value);
    }
    if kind == Some("response_item")
        && value
            .get("metadata")
            .and_then(|metadata| metadata.get("delivered_assistant_message"))
            .is_some()
    {
        // RolloutItemWire converts delivery markers into retained-context events.
        return codex_rollout::decode_rollout_line(value);
    }
    if !matches!(
        kind,
        Some("response_item" | "turn_context" | "compacted" | "event_msg")
    ) || !can_decode_content_directly(&value)
    {
        return codex_rollout::decode_rollout_line(value);
    }
    let Value::Object(mut fields) = value else {
        return codex_rollout::decode_rollout_line(value);
    };
    let kind = fields
        .remove("type")
        .ok_or_else(|| serde_json::Error::missing_field("type"))?;
    let timestamp = serde_json::from_value(
        fields
            .remove("timestamp")
            .ok_or_else(|| serde_json::Error::missing_field("timestamp"))?,
    )?;
    let ordinal = fields
        .remove("ordinal")
        .map(serde_json::from_value::<Option<u64>>)
        .transpose()?
        .flatten();
    let payload = fields
        .remove("payload")
        .ok_or_else(|| serde_json::Error::missing_field("payload"))?;
    let item = match kind.as_str() {
        Some("response_item") => RolloutItem::ResponseItem(ResponseItemEnvelope {
            item: serde_json::from_value(payload)?,
            metadata: fields
                .remove("metadata")
                .map(serde_json::from_value)
                .transpose()?
                .flatten(),
        }),
        Some("turn_context") => RolloutItem::TurnContext(serde_json::from_value(payload)?),
        Some("compacted") => RolloutItem::Compacted(serde_json::from_value(payload)?),
        Some("event_msg") => RolloutItem::EventMsg(serde_json::from_value(payload)?),
        _ => return Err(serde_json::Error::custom("unexpected rollout payload type")),
    };
    Ok(RolloutLine {
        timestamp,
        ordinal,
        item,
    })
}

/// Signed and unsigned 64-bit integers survive Serde's Content buffer without conversion.
/// Floating-point lexemes and wider integers keep the old decoder, including ignored fields.
fn can_decode_content_directly(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.is_i64() || number.is_u64(),
        Value::Array(values) => values.iter().all(can_decode_content_directly),
        Value::Object(fields) => fields.values().all(can_decode_content_directly),
        Value::String(value) => !codex_rollout::is_rollout_image_reference(value.as_bytes()),
        Value::Null | Value::Bool(_) => true,
    }
}

#[cfg(test)]
#[path = "payload_decoder_tests.rs"]
mod tests;
