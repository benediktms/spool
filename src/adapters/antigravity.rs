//! Experimental, conversation-only adapter for Antigravity (`transcript_full.jsonl`).

use super::jsonl::{
    Emission, JsonlHarness, LineParser, ParseCx, RawRecord, first_line, verbatim_block,
};
use super::{AdapterError, ProbeResult};
use crate::domain::{
    BlockKind, BlockOrigin, Coverage, HarnessKind, MessageEntry, ParseWarning, RecordKind,
    RecordMeta, ResolvedBlock, Role, SessionKind, TextBlock, parse_timestamp_ms,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::HashSet;

pub struct AntigravityAdapter;

#[derive(Deserialize)]
struct ProbeHeader {
    step_index: u64,
    source: String,
    #[serde(rename = "type")]
    ty: String,
    status: String,
}

#[derive(Deserialize)]
pub(crate) struct Line {
    step_index: u64,
    source: String,
    #[serde(rename = "type")]
    ty: String,
    created_at: Option<String>,
    content: Option<Box<RawValue>>,
    #[serde(default)]
    truncated_fields: Vec<String>,
}

enum Projection {
    Message {
        role: Role,
        origin: BlockOrigin,
        text: String,
    },
    Control,
    UnknownBlock,
    UnknownRecord,
}

fn decode_content(raw: Option<&RawValue>) -> Result<Option<String>, ()> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    serde_json::from_str::<String>(raw.get())
        .map(Some)
        .map_err(|_| ())
}

fn strip_single_newline(s: &str) -> &str {
    let s = s
        .strip_prefix("\r\n")
        .or_else(|| s.strip_prefix('\n'))
        .unwrap_or(s);
    s.strip_suffix("\r\n")
        .or_else(|| s.strip_suffix('\n'))
        .unwrap_or(s)
}

fn extract_user_text(raw: &str) -> Option<(String, BlockOrigin)> {
    const OPEN: &str = "<USER_REQUEST>";
    const CLOSE: &str = "</USER_REQUEST>";
    if let Some(after_open) = raw.strip_prefix(OPEN) {
        let close_pos = after_open
            .rmatch_indices(CLOSE)
            .find(|(idx, tag)| {
                let tail = &after_open[idx + tag.len()..];
                tail.is_empty() || tail.starts_with("\n<") || tail.starts_with("\r\n<")
            })
            .map(|(idx, _)| idx)
            .or_else(|| after_open.rfind(CLOSE));
        if let Some(idx) = close_pos {
            let body = strip_single_newline(&after_open[..idx]);
            return (!body.is_empty()).then(|| (body.to_owned(), BlockOrigin::Authored));
        }
    }
    (!raw.is_empty()).then(|| (raw.to_owned(), BlockOrigin::Unknown))
}

fn strip_system_message_envelope(content: &str) -> &str {
    if let Some(rest) = content
        .strip_prefix("<SYSTEM_MESSAGE>\r\n")
        .or_else(|| content.strip_prefix("<SYSTEM_MESSAGE>\n"))
    {
        return rest;
    }
    if content.starts_with("The following is a <SYSTEM_MESSAGE>")
        && let Some((preamble, rest)) = content
            .split_once("\r\n\r\n<SYSTEM_MESSAGE>\r\n")
            .or_else(|| content.split_once("\n\n<SYSTEM_MESSAGE>\n"))
        && !preamble.contains('\n')
    {
        return rest;
    }
    content
}

fn extract_subagent_parent(content: &str) -> Option<String> {
    let header_line = strip_system_message_envelope(content).lines().next()?;
    let fields = header_line.strip_prefix("[Message] ")?;
    let mut timestamp_ok = false;
    let mut sender: Option<&str> = None;
    let mut has_content = false;
    for token in fields.split(' ') {
        if token.is_empty() {
            return None;
        }
        if let Some(ts) = token.strip_prefix("timestamp=") {
            if timestamp_ok || parse_timestamp_ms(ts).is_none() {
                return None;
            }
            timestamp_ok = true;
        } else if let Some(id) = token.strip_prefix("sender=") {
            if sender.is_some()
                || id.is_empty()
                || !id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                return None;
            }
            sender = Some(id);
        } else if let Some(priority) = token.strip_prefix("priority=") {
            if priority.is_empty()
                || !priority
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                return None;
            }
        } else if token.starts_with("content=") {
            has_content = true;
            break;
        } else {
            return None;
        }
    }
    (timestamp_ok && has_content)
        .then_some(sender)
        .flatten()
        .map(str::to_owned)
}

fn project_line(line: &Line) -> Projection {
    match (line.source.as_str(), line.ty.as_str()) {
        ("USER_EXPLICIT", "USER_INPUT") => match decode_content(line.content.as_deref()) {
            Ok(Some(raw)) => match extract_user_text(&raw) {
                Some((text, origin)) => Projection::Message {
                    role: Role::User,
                    origin,
                    text,
                },
                None => Projection::Control,
            },
            Ok(None) => Projection::Control,
            Err(()) => Projection::UnknownBlock,
        },
        ("MODEL", "PLANNER_RESPONSE") => match decode_content(line.content.as_deref()) {
            Ok(Some(text)) if !text.is_empty() => Projection::Message {
                role: Role::Assistant,
                origin: BlockOrigin::Authored,
                text,
            },
            Ok(_) => Projection::Control,
            Err(()) => Projection::UnknownBlock,
        },
        ("MODEL", "GENERIC")
        | ("SYSTEM", "SYSTEM_MESSAGE")
        | ("SYSTEM", "USER_INPUT")
        | ("SYSTEM", "CHECKPOINT") => Projection::Control,
        _ => Projection::UnknownRecord,
    }
}

impl JsonlHarness for AntigravityAdapter {
    const KIND: HarnessKind = HarnessKind::Antigravity;
    const PARSER_VERSION: &'static str = "antigravity-transcript-full-v1+summaries";
    const MALFORMED_DETAIL: &'static str = "invalid complete Antigravity JSONL record";
    const REQUIRE_HEADER: bool = true;
    type Parser = ParseState;

    fn probe_header(&self, bytes: &[u8]) -> ProbeResult {
        match serde_json::from_slice::<ProbeHeader>(first_line(bytes)) {
            Ok(h)
                if h.step_index == 0
                    && matches!(h.source.as_str(), "USER_EXPLICIT" | "MODEL" | "SYSTEM")
                    && matches!(
                        h.ty.as_str(),
                        "USER_INPUT" | "PLANNER_RESPONSE" | "GENERIC" | "SYSTEM_MESSAGE"
                    )
                    && !h.status.trim().is_empty() =>
            {
                ProbeResult::Match {
                    format_version: Some("1".into()),
                }
            }
            _ => ProbeResult::NoMatch,
        }
    }

    fn resolve_line(
        &self,
        line: &[u8],
    ) -> Result<(Option<String>, Vec<ResolvedBlock>), AdapterError> {
        let parsed: Line = serde_json::from_slice(line)
            .map_err(|_| AdapterError::Unsupported(Self::MALFORMED_DETAIL.into()))?;
        let native_id = format!("step-{}", parsed.step_index);
        let blocks = match project_line(&parsed) {
            Projection::Message { text, .. } => vec![verbatim_block(0, BlockKind::Text, &text)],
            _ => Vec::new(),
        };
        Ok((Some(native_id), blocks))
    }
}

#[derive(Default)]
pub(crate) struct ParseState {
    seen_steps: HashSet<u64>,
    prev_key: Option<String>,
}

impl LineParser for ParseState {
    type Line = Line;

    fn record(
        &mut self,
        cx: &mut ParseCx<'_>,
        line: Line,
        raw: RawRecord<'_>,
    ) -> Result<(), AdapterError> {
        if raw.locator.offset == 0 {
            if line.step_index != 0 {
                return Err(AdapterError::Unsupported(
                    "invalid Antigravity header step_index".into(),
                ));
            }
            cx.session.kind = match (line.source.as_str(), line.ty.as_str()) {
                ("USER_EXPLICIT", "USER_INPUT") => SessionKind::Interactive,
                ("SYSTEM", "SYSTEM_MESSAGE") => {
                    if let Ok(Some(text)) = decode_content(line.content.as_deref())
                        && let Some(parent) = extract_subagent_parent(&text)
                    {
                        cx.session.parent_native_session = Some(parent);
                        SessionKind::Subagent
                    } else {
                        SessionKind::Unknown
                    }
                }
                _ => SessionKind::Unknown,
            };
        }

        if !self.seen_steps.insert(line.step_index) {
            return Err(AdapterError::Unsupported(
                "duplicate Antigravity step_index".into(),
            ));
        }

        let native_id = format!("step-{}", line.step_index);
        let parent_key = self.prev_key.replace(native_id.clone());
        let timestamp = line.created_at.as_deref().and_then(parse_timestamp_ms);
        cx.observe_activity(timestamp);
        if let Some(ts) = timestamp {
            cx.started_at.get_or_insert(ts);
        }

        let mut meta = RecordMeta {
            key: native_id.clone(),
            native_id: Some(native_id),
            parent_key,
            kind: RecordKind::Control,
            timestamp,
            turn_id: None,
            locator: raw.locator,
            digest: raw.digest,
        };

        if !line.truncated_fields.is_empty() {
            cx.coverage = Coverage::Partial;
            warn(
                cx,
                &meta,
                "truncated_field",
                "Antigravity record has truncated_fields",
            )?;
        }

        let mut emission = Emission::default();
        match project_line(&line) {
            Projection::Message { role, origin, text } => {
                if cx.session.kind != SessionKind::Subagent || cx.options.include_subagents {
                    meta.kind = RecordKind::Message;
                    cx.count_message(1);
                    if role == Role::User && origin == BlockOrigin::Unknown {
                        cx.counts.ambiguous_origin_blocks += 1;
                    }
                    emission.message = Some(MessageEntry {
                        record_key: meta.key.clone(),
                        role,
                        phase: None,
                        blocks: vec![TextBlock {
                            index: 0,
                            origin,
                            text,
                        }],
                        attachments: Vec::new(),
                        supersedes: Vec::new(),
                    });
                }
            }
            Projection::Control => {}
            Projection::UnknownBlock => {
                cx.counts.unknown_blocks += 1;
                cx.coverage = Coverage::Partial;
                warn(
                    cx,
                    &meta,
                    "unknown_block",
                    "unrecognized Antigravity content shape",
                )?;
            }
            Projection::UnknownRecord => {
                meta.kind = RecordKind::Unknown;
                cx.counts.unknown_records += 1;
                cx.coverage = Coverage::Partial;
                warn(
                    cx,
                    &meta,
                    "unknown_record",
                    "unrecognized Antigravity record shape",
                )?;
            }
        }

        cx.emit(meta, emission)
    }

    fn malformed_parent(&mut self, key: &str) -> Option<String> {
        self.prev_key.replace(key.to_owned())
    }
}

fn warn(
    cx: &mut ParseCx<'_>,
    meta: &RecordMeta,
    code: &'static str,
    detail: &'static str,
) -> Result<(), AdapterError> {
    cx.warn(ParseWarning {
        code: code.into(),
        record_key: Some(meta.key.clone()),
        locator: Some(meta.locator),
        detail: detail.into(),
    })
}
