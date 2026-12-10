use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;

use codex_protocol::protocol::HistoryPosition;
use codex_protocol::protocol::SessionMeta;
use codex_protocol::protocol::ThreadHistoryMode;
use serde::Deserialize;

use crate::RolloutItem;
use crate::reverse_jsonl_scanner::ReverseJsonlScanner;
use crate::reverse_jsonl_scanner::ScanOutcome;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RolloutOrdinalState {
    Legacy,
    Paginated { next: Option<u64> },
}

/// The only record field needed to resume a paginated rollout writer.
///
/// Payload schemas can outlive the binary reading the rollout. Decoding a complete `RolloutLine`
/// here made a valid but incompatible final payload look absent and reused the preceding ordinal.
#[derive(Deserialize)]
struct RolloutOrdinalEnvelope {
    ordinal: Option<u64>,
}

/// Require a complete record envelope without interpreting future payload schemas.
#[derive(Deserialize)]
struct WriterTail {
    ordinal: u64,
    #[serde(rename = "timestamp")]
    _timestamp: String,
    #[serde(rename = "type")]
    _kind: String,
    #[serde(rename = "payload")]
    _payload: serde::de::IgnoredAny,
}

/// Reads a physical record's ordinal without decoding its payload.
pub fn rollout_ordinal_from_slice(bytes: &[u8]) -> Result<Option<u64>, serde_json::Error> {
    serde_json::from_slice::<RolloutOrdinalEnvelope>(bytes).map(|record| record.ordinal)
}

impl RolloutOrdinalState {
    pub(crate) fn for_new_rollout_at(
        history_mode: ThreadHistoryMode,
        initial_rollout_ordinal: u64,
    ) -> Self {
        match history_mode {
            ThreadHistoryMode::Legacy => Self::Legacy,
            ThreadHistoryMode::Paginated => Self::Paginated {
                next: Some(initial_rollout_ordinal),
            },
        }
    }

    pub(crate) fn current(&self) -> io::Result<Option<u64>> {
        match self {
            Self::Legacy => Ok(None),
            Self::Paginated { next } => {
                let ordinal = (*next)
                    .ok_or_else(|| io::Error::other("paginated rollout record ordinal overflow"))?;
                Ok(Some(ordinal))
            }
        }
    }

    pub(crate) fn advance(&mut self) {
        if let Self::Paginated { next } = self
            && let Some(ordinal) = *next
        {
            *next = ordinal.checked_add(1);
        }
    }
}

pub(crate) fn ordinal_state_for_rollout(
    file: &mut File,
    path: &Path,
    checkpoint: Option<HistoryPosition>,
) -> io::Result<RolloutOrdinalState> {
    let Some((first, meta)) = read_history_metadata(file, path)?
        .filter(|(_, meta)| matches!(meta.history_mode, ThreadHistoryMode::Paginated))
    else {
        if checkpoint.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cannot verify the paginated history checkpoint; preserve the rollout and history database before recovery",
            ));
        }
        return Ok(RolloutOrdinalState::Legacy);
    };
    let subagent_history_start_ordinal = meta.subagent_history_start_ordinal;
    let len = file.metadata()?.len();

    let mut scanner = ReverseJsonlScanner::new(file)?;
    // A torn final record may already have an ordinal in SQLite. Never skip
    // it and reuse its ordinal, even if earlier records decode successfully.
    let ordinal = match scanner.scan_next::<WriterTail>()? {
        Some(ScanOutcome::Parsed(record)) => record.ordinal,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cannot verify the final paginated rollout ordinal at {}. Preserve the rollout and history database before recovery",
                    path.display()
                ),
            ));
        }
    };
    if let Some(checkpoint) = checkpoint {
        let next = ordinal.saturating_add(1);
        check_rollout_checkpoint(checkpoint, first, meta.history_base, len, next)?;
    }
    // Child records must start at `subagent_history_start_ordinal`. If initialization died while
    // copying the inherited parent records, resuming would append child records before that
    // boundary.
    if let Some(prefix_end) = subagent_history_start_ordinal.and_then(|start| start.checked_sub(1))
        && ordinal < prefix_end
    {
        return Err(io::Error::other(format!(
            "paginated subagent rollout at {} is incomplete: expected inherited prefix through ordinal {prefix_end}, found final durable ordinal {ordinal}",
            path.display()
        )));
    }
    Ok(RolloutOrdinalState::Paginated {
        next: ordinal.checked_add(1),
    })
}

/// Refuse to append or replace committed history beyond the surviving records.
pub fn check_rollout_checkpoint(
    checkpoint: HistoryPosition,
    first: Option<u64>,
    history_base: Option<HistoryPosition>,
    len: u64,
    next: u64,
) -> io::Result<()> {
    // Rotation reuses the active filename. Only a continuation whose local ordinals
    // start beyond the checkpoint can have a shorter file without losing records.
    let rotated = history_base.is_some_and(|base| {
        base.thread_id != checkpoint.thread_id
            && first == Some(base.end_ordinal_exclusive)
            && base.end_ordinal_exclusive > 0
            && base.end_ordinal_exclusive >= checkpoint.end_ordinal_exclusive
            && next > base.end_ordinal_exclusive
    });
    if !rotated && checkpoint.end_byte_offset == len && checkpoint.end_ordinal_exclusive < next {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "history checkpoint and selected rollout disagree at byte {len} (next ordinals {} and {next}). Please preserve the rollout and history database including its WAL before recovery",
                checkpoint.end_ordinal_exclusive,
            ),
        ));
    }
    if checkpoint.end_ordinal_exclusive > next || (checkpoint.end_byte_offset > len && !rotated) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "history checkpoint (byte {}, next ordinal {}) is ahead of the selected rollout (byte {len}, next ordinal {next}); preserve the rollout and history database including its WAL before recovery",
                checkpoint.end_byte_offset, checkpoint.end_ordinal_exclusive
            ),
        ));
    }
    Ok(())
}

fn read_history_metadata(
    file: &mut File,
    path: &Path,
) -> io::Result<Option<(Option<u64>, SessionMeta)>> {
    file.seek(SeekFrom::Start(0))?;
    let reader = BufReader::new(file);
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let value = serde_json::from_str(line.as_str()).map_err(|error| {
            io::Error::other(format!(
                "failed to parse first rollout record at {}: {error}",
                path.display()
            ))
        })?;
        let record = crate::decode_rollout_line(value).map_err(|error| {
            io::Error::other(format!(
                "failed to decode first rollout record at {}: {error}",
                path.display()
            ))
        })?;
        let RolloutItem::SessionMeta(session_meta) = record.item else {
            return Err(io::Error::other(format!(
                "rollout at {} does not start with session metadata",
                path.display()
            )));
        };
        return Ok(Some((record.ordinal, session_meta.meta)));
    }
    Ok(None)
}
