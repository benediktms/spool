#[path = "adapter_common/mod.rs"]
mod adapter_common;
use adapter_common::{Sink, assert_moved_locators, options, parse};
use spool::{
    adapters::{
        AdapterError, HarnessAdapter, ProbeResult, RecordSink, antigravity::AntigravityAdapter,
    },
    domain::*,
    graph::SessionGraph,
};
use std::io::Cursor;
use std::sync::atomic::Ordering;

const FIXTURE: &[u8] = include_bytes!("../fixtures/antigravity/session-v1.jsonl");
const CHILD: &[u8] = include_bytes!("../fixtures/antigravity/subagent-v1.jsonl");

#[test]
fn antigravity_projects_conversation_and_reopens_the_same_blocks() {
    let (manifest, sink) = parse(&AntigravityAdapter, FIXTURE);
    assert_eq!(manifest.session_kind, SessionKind::Interactive);
    assert_eq!(manifest.coverage, Coverage::Complete);
    assert_eq!(manifest.counts.ambiguous_origin_blocks, 1);
    assert_eq!(manifest.active_leaf_key, None);
    assert!(sink.calls.is_empty());
    assert!(sink.results.is_empty());
    assert!(sink.warnings.is_empty());

    let (graph, warnings) = SessionGraph::build(&sink.records, &sink.messages);
    assert!(warnings.is_empty());
    assert_eq!(graph.path_to("step-6"), ["step-0", "step-5", "step-6"]);

    let texts: Vec<_> = sink
        .messages
        .iter()
        .map(|m| {
            (
                m.role,
                m.blocks[0].index,
                m.blocks[0].origin,
                m.blocks[0].text.as_str(),
            )
        })
        .collect();
    assert_eq!(
        texts,
        [
            (
                Role::User,
                0,
                BlockOrigin::Authored,
                "Catalogue the malachitevein specimen."
            ),
            (
                Role::Assistant,
                0,
                BlockOrigin::Authored,
                "The malachitevein specimen is logged.\n```rust\n\tfn logged() {}\n```\n漢字"
            ),
            (Role::User, 0, BlockOrigin::Unknown, "ok"),
        ]
    );
    assert_eq!(
        sink.records[5]
            .timestamp
            .and_then(|ts| ts.checked_rem(1_000)),
        Some(250)
    );

    assert_moved_locators(&AntigravityAdapter, FIXTURE, &sink.records, 1 << 20);
    for message in &sink.messages {
        let record = sink
            .records
            .iter()
            .find(|r| r.key == message.record_key)
            .unwrap();
        let resolved = AntigravityAdapter
            .resolve_locator(
                &mut Cursor::new(FIXTURE),
                &record.locator,
                &record.digest,
                1 << 20,
            )
            .unwrap();
        assert_eq!(resolved.native_id.as_ref(), record.native_id.as_ref());
        assert_eq!(resolved.blocks.len(), message.blocks.len());
        for (block, indexed) in resolved.blocks.iter().zip(&message.blocks) {
            assert_eq!(block.index, indexed.index);
            assert_eq!(block.kind, BlockKind::Text);
            assert_eq!(block.bytes, indexed.text.as_bytes());
        }
    }
}

#[test]
fn antigravity_admits_only_complete_step_zero_headers() {
    assert_eq!(
        AntigravityAdapter.probe(FIXTURE),
        ProbeResult::Match {
            format_version: Some("1".into())
        }
    );
    assert_eq!(
        AntigravityAdapter.probe(CHILD),
        ProbeResult::Match {
            format_version: Some("1".into())
        }
    );
    for bytes in [
        b"{\"step_index\":1,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\"}\n"
            .to_vec(),
        b"{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\"}"
            .to_vec(),
        b"{\"step_index\":0,\"source\":\"OTHER\",\"type\":\"USER_INPUT\",\"status\":\"DONE\"}\n"
            .to_vec(),
        b"{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"OTHER\",\"status\":\"DONE\"}\n"
            .to_vec(),
        b"{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"\"}\n"
            .to_vec(),
        b"{\"type\":\"session_start\",\"id\":\"not-antigravity\",\"version\":2}\n".to_vec(),
        vec![],
    ] {
        if bytes.ends_with(b"\n") || bytes.is_empty() {
            assert_eq!(AntigravityAdapter.probe(&bytes), ProbeResult::NoMatch);
        }
        let mut sink = Sink::default();
        let result = AntigravityAdapter.parse_snapshot(
            &mut Cursor::new(&bytes),
            &options(bytes.len() as u64, 1 << 20),
            &mut sink,
        );
        assert!(
            matches!(result, Err(AdapterError::Unsupported(_))),
            "{result:?}"
        );
        assert!(sink.records.is_empty());
    }
}

#[test]
fn antigravity_handles_partial_lines_unknown_shapes_duplicates_and_subagents() {
    let (child, excluded) = parse(&AntigravityAdapter, CHILD);
    assert_eq!(child.session_kind, SessionKind::Subagent);
    assert_eq!(
        child.parent_native_session.as_deref(),
        Some("a1b2c3d4-0000-4000-8000-000000000001")
    );
    assert!(!child.lineage_verified);
    assert!(excluded.messages.is_empty());

    let mut opts = options(CHILD.len() as u64, 1 << 20);
    opts.include_subagents = true;
    let mut included = Sink::default();
    AntigravityAdapter
        .parse_snapshot(&mut Cursor::new(CHILD), &opts, &mut included)
        .unwrap();
    assert_eq!(included.messages[0].blocks[0].text, "childgarnet");

    included.cancelled().store(true, Ordering::Relaxed);
    assert!(matches!(
        AntigravityAdapter.parse_snapshot(&mut Cursor::new(CHILD), &opts, &mut included),
        Err(AdapterError::Cancelled)
    ));

    let mut bytes = FIXTURE.to_vec();
    bytes.extend_from_slice(br#"{"step_index":9,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"clipped","truncated_fields":["content"]}
{"step_index":10,"source":"MODEL","type":"FUTURE_TYPE","status":"DONE","content":"must not retain"}
{"step_index":11,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":{"nested":"must not retain"}}
{invalid}
{"step_index":12,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"y"}
{"step_index":13,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"incomplete""#);

    let (partial, output) = parse(&AntigravityAdapter, &bytes);
    assert_eq!(partial.coverage, Coverage::Partial);
    assert_eq!(partial.counts.unknown_records, 2);
    assert_eq!(partial.counts.unknown_blocks, 1);
    assert_eq!(partial.counts.malformed_records, 1);
    assert_eq!(
        output
            .warnings
            .iter()
            .map(|w| w.code.as_str())
            .collect::<Vec<_>>(),
        [
            "truncated_field",
            "unknown_record",
            "unknown_block",
            "invalid_record"
        ]
    );
    assert_eq!(output.messages.last().unwrap().blocks[0].text, "y");
    assert_eq!(
        partial.prefix_end,
        bytes.iter().rposition(|b| *b == b'\n').unwrap() as u64 + 1
    );

    let (graph, warnings) = SessionGraph::build(&output.records, &output.messages);
    assert!(warnings.is_empty());
    let path = graph.path_to("step-12");
    assert!(path.starts_with(&["step-0"]));
    assert!(path.ends_with(&["step-12"]));

    let duplicate = FIXTURE.split_inclusive(|b| *b == b'\n').nth(1).unwrap();
    bytes.truncate(FIXTURE.len());
    bytes.extend_from_slice(duplicate);
    let opts = options(bytes.len() as u64, 1 << 20);
    assert!(matches!(
        AntigravityAdapter.parse_snapshot(&mut Cursor::new(&bytes), &opts, &mut Sink::default()),
        Err(AdapterError::Unsupported(_))
    ));
}

#[test]
fn antigravity_excludes_checkpoint_control_records_without_warning() {
    let mut bytes = FIXTURE.to_vec();
    bytes.extend_from_slice(
        br#"{"step_index":9,"source":"SYSTEM","type":"CHECKPOINT","status":"DONE","created_at":"2026-11-26T10:00:09Z","input_tokens":120,"cache_read_tokens":80,"output_tokens":15,"content":"checkpointquartz"}
{"step_index":10,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T10:00:10Z","content":"<USER_REQUEST>\nafter checkpoint\n</USER_REQUEST>"}
"#,
    );

    let (manifest, sink) = parse(&AntigravityAdapter, &bytes);
    assert_eq!(manifest.coverage, Coverage::Complete);
    assert_eq!(manifest.counts.unknown_records, 0);
    assert!(sink.warnings.is_empty(), "{:?}", sink.warnings);
    assert_eq!(
        sink.records
            .iter()
            .find(|r| r.key == "step-9")
            .map(|r| r.kind),
        Some(RecordKind::Control)
    );
    assert!(
        !sink
            .messages
            .iter()
            .any(|m| m.blocks.iter().any(|b| b.text.contains("checkpointquartz")))
    );
    assert_eq!(
        sink.messages.last().unwrap().blocks[0].text,
        "after checkpoint"
    );

    let (graph, warnings) = SessionGraph::build(&sink.records, &sink.messages);
    assert!(warnings.is_empty(), "{warnings:?}");
    let path = graph.path_to("step-10");
    assert!(path.ends_with(&["step-6", "step-10"]), "{path:?}");
}

#[test]
fn antigravity_requires_anchored_subagent_message_header() {
    let body_mention = br#"{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-11-26T10:00:00Z","content":"System instructions mentioning\n[Message] timestamp=2026-11-26T10:00:00Z sender=parent-fake priority=MESSAGE_PRIORITY_HIGH content=hi"}
{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T10:00:01Z","content":"<USER_REQUEST>\nkeep me\n</USER_REQUEST>"}
"#;
    let (manifest, sink) = parse(&AntigravityAdapter, body_mention);
    assert_eq!(manifest.session_kind, SessionKind::Unknown);
    assert_eq!(manifest.parent_native_session, None);
    assert_eq!(sink.messages.len(), 1);
    assert_eq!(sink.messages[0].blocks[0].text, "keep me");

    let unanchored_tokens = br#"{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-11-26T10:00:00Z","content":"[Message] prose sender=parent-fake content=hi"}
{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T10:00:01Z","content":"<USER_REQUEST>\nstill retained\n</USER_REQUEST>"}
"#;
    let (manifest, sink) = parse(&AntigravityAdapter, unanchored_tokens);
    assert_eq!(manifest.session_kind, SessionKind::Unknown);
    assert_eq!(manifest.parent_native_session, None);
    assert_eq!(sink.messages.len(), 1);
    assert_eq!(sink.messages[0].blocks[0].text, "still retained");

    let unwrapped_header = br#"{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-11-26T10:00:01Z","content":"[Message] timestamp=2026-11-26T10:00:01Z sender=parent-1 priority=MESSAGE_PRIORITY_HIGH content=hi"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-26T10:00:02Z","content":"child reply"}
"#;
    let (manifest, sink) = parse(&AntigravityAdapter, unwrapped_header);
    assert_eq!(manifest.session_kind, SessionKind::Subagent);
    assert_eq!(manifest.parent_native_session.as_deref(), Some("parent-1"));
    assert!(sink.messages.is_empty());
}
