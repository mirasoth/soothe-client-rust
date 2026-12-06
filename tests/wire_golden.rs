//! Client-side wire golden contract test.
//!
//! The fixture (\`tests/fixtures/wire_golden.json\`) is byte-identical to the
//! monorepo copy (\`tests/wire_fixtures/wire_golden.json\`). Both sides pin its
//! sha256, so a wire-format change forces a coordinated regen + commit.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use soothe_client::card_projection::{
    card_step_context_pct, card_step_reason, parse_card_custom_payload, CardProjection,
};
use soothe_client::events::EVENT_STREAM_TOOL_CALL_UPDATE;
use soothe_client::events::TOOL_BUDGET_EXHAUSTED;
use soothe_client::protocol::{as_str, decode_message, decode_message_typed, TypedMessage};
use soothe_client::stream_terminal::is_stream_terminal_data;

const FIXTURE_SHA256: &str = "fa5da84eea8d5f96ab92e95a18f3f6d36bfb59f91203abdda85f47744bd0d05c";

const ENVELOPE_CASES: &[&str] = &["connection_init", "response", "error"];
const MESSAGE_CASES: &[&str] = &[
    "ai_message_with_tool_calls",
    "ai_chunk",
    "human_message",
    "tool_message",
];

fn fixture_text() -> String {
    std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/wire_golden.json"
    ))
    .expect("read fixture")
}

fn fixture() -> Value {
    serde_json::from_str(&fixture_text()).expect("parse fixture")
}

#[test]
fn fixture_is_pinned() {
    let bytes = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/wire_golden.json"
    ))
    .expect("read fixture bytes");
    let digest = format!("{:x}", Sha256::digest(&bytes));
    assert_eq!(
        digest, FIXTURE_SHA256,
        "wire golden fixture changed — regenerate in the soothe monorepo, copy here, and update FIXTURE_SHA256 in both host and client contract tests"
    );
}

#[test]
fn response_wire_text_decodes_to_response_case() {
    let doc = fixture();
    let text = doc["response_wire_text"].as_str().unwrap();
    assert_eq!(decode_message(text).unwrap(), doc["cases"]["response"]);
}

#[test]
fn envelope_cases_round_trip() {
    let doc = fixture();
    for case in ENVELOPE_CASES {
        let envelope = &doc["cases"][case];
        let text = serde_json::to_string(envelope).unwrap();
        let decoded = decode_message(&text).unwrap();
        assert_eq!(&decoded, envelope, "decode mismatch for {case}");
        let retext = serde_json::to_string(&decoded).unwrap();
        assert_eq!(
            decode_message(&retext).unwrap(),
            *envelope,
            "re-encode mismatch for {case}"
        );
    }
}

#[test]
fn batch_round_trips() {
    let doc = fixture();
    let batch = &doc["cases"]["batch"];
    let text = serde_json::to_string(batch).unwrap();
    assert_eq!(decode_message(&text).unwrap(), *batch);
}

#[test]
fn message_cases_decode_without_nested_error_semantics() {
    // Legacy flat payload shapes decode as opaque values; the codec must not
    // force them into the envelope's nested-error model.
    let doc = fixture();
    for case in MESSAGE_CASES {
        let wire = &doc["cases"][case];
        let text = serde_json::to_string(wire).unwrap();
        let decoded = decode_message(&text).unwrap();
        assert_eq!(&decoded, wire, "decode mismatch for {case}");
        let typed = decode_message_typed(&text).unwrap();
        assert!(
            matches!(typed, TypedMessage::Value(_)),
            "{case} should stay an opaque Value"
        );
    }
}

#[test]
fn ai_tool_calls_survive_decode() {
    let doc = fixture();
    let wire = &doc["cases"]["ai_message_with_tool_calls"];
    assert_eq!(
        wire["tool_calls"][0],
        json!({
            "name": "read_file",
            "args": {"path": "docs/README.md", "offset": 0},
            "id": "call_golden_1",
            "type": "tool_call",
        })
    );
}

#[test]
fn stream_tool_update_case_matches_live_constant() {
    let doc = fixture();
    let wire = &doc["cases"]["stream_tool_update"];
    assert_eq!(
        wire["type"].as_str().unwrap(),
        EVENT_STREAM_TOOL_CALL_UPDATE
    );
    assert!(is_stream_terminal_data(&json!([
        {"stream_terminal": true, "chunk_position": "last"},
        {}
    ])));
}

#[test]
fn card_frame_passthrough_via_projection() {
    let doc = fixture();
    let frame = doc["cases"]["card_frame"].clone();
    let card_id = frame["id"].as_str().unwrap().to_string();

    // Custom-mode created frame carries the golden card verbatim.
    let custom = json!({"type": "soothe.card.created", "data": frame});
    let parsed = parse_card_custom_payload(&custom).expect("card frame");
    assert_eq!(parsed.wire_type, "soothe.card.created");
    assert_eq!(Value::Object(parsed.card.unwrap()), frame);

    // Projection stores it verbatim and returns it in order.
    let mut projection = CardProjection::new();
    assert!(projection.apply(&custom));
    assert!(!projection.replaying());
    assert_eq!(
        Value::Object(projection.get(&card_id).unwrap().clone()),
        frame
    );
    assert_eq!(projection.snapshot().len(), 1);
}

#[test]
fn card_frame_carries_latest_step_card_wire_fields() {
    // The golden card pins the latest host STEP_PROGRESS / COGNITION_REASON
    // wire contract: step_context_pct (context fraction), step_reason
    // (tool_budget_exhausted diagnostic), cognition_plan_last_message, and
    // the step retry/recovery meta. The fields must survive the projection
    // round-trip and read back through the typed accessors.
    let doc = fixture();
    let frame = doc["cases"]["card_frame"].clone();
    let card_id = frame["id"].as_str().unwrap().to_string();
    for field in [
        "step_context_pct",
        "step_reason",
        "cognition_plan_last_message",
        "step_retry_attempt",
        "step_retry_max",
        "step_recovered",
        "step_prior_tool_calls",
        "step_prior_duration_ms",
    ] {
        assert!(
            frame.get(field).is_some(),
            "fixture card_frame missing {field}"
        );
    }

    let mut projection = CardProjection::new();
    assert!(projection.apply(&json!({
        "type": "soothe.card.created",
        "data": frame
    })));

    // Accessors read the fixture's null values as None.
    let card = projection.get(&card_id).unwrap();
    assert_eq!(card_step_context_pct(card), None);
    assert_eq!(card_step_reason(card), None);

    // A finalize patch sets them; the projection folds the patch and the
    // accessors surface the typed values.
    assert!(projection.apply(&json!({
        "type": "soothe.card.finalized",
        "card_id": card_id,
        "data": {
            "step_context_pct": 0.42,
            "step_reason": TOOL_BUDGET_EXHAUSTED,
            "cognition_plan_last_message": "final assistant line",
        }
    })));
    let card = projection.get(&card_id).unwrap();
    assert_eq!(card_step_context_pct(card), Some(0.42));
    assert_eq!(card_step_reason(card), Some(TOOL_BUDGET_EXHAUSTED));
    assert_eq!(
        as_str(card.get("cognition_plan_last_message").unwrap()),
        "final assistant line"
    );
}
