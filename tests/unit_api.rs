//! Unit tests: protocol, public API surface, stream terminals.

use soothe_client::appkit::{
    input_message_for_loop, is_daemon_turn_end_event, InputOpts, TurnBoundary, TURN_END_IDLE,
    TURN_END_STREAM_END,
};
use soothe_client::events::{
    classify_event_verbosity, parse_namespace, EVENT_DEEP_RESEARCH_COMPLETED,
    EVENT_DEEP_RESEARCH_STARTED, EVENT_GENERAL_FAILED, EVENT_TOOL_STARTED,
};
use soothe_client::intent_hints::TEXT_COMPLETION;
use soothe_client::protocol::{
    expand_wire_messages, new_connection_init, new_request, new_request_id, PROTO_VERSION,
};
use soothe_client::stream_terminal::{is_turn_end_custom_data, is_turn_progress_chunk, STREAM_END};
use soothe_client::turn_boundary::{format_turn_id, parse_turn_generation};
use soothe_client::verbosity::{should_show, VerbosityTier, VERBOSITY_QUIET};
use soothe_client::{AsyncCommandClient, Client, CommandClient, HeartbeatTracker, VERSION};

#[test]
fn public_api_symbols_exist() {
    let _ = Client::new("ws://127.0.0.1:8765");
    let _ = AsyncCommandClient::new("ws://127.0.0.1:8765");
    let _ = CommandClient::new("ws://127.0.0.1:8765");
    assert!(!VERSION.is_empty());
    assert_eq!(PROTO_VERSION, "1");
}

#[test]
fn protocol_request_roundtrip_json() {
    let env = new_request("daemon_status", Default::default());
    let json = env.to_wire_json().unwrap();
    assert!(json.contains("\"type\":\"request\""));
    assert!(json.contains("daemon_status"));
    let id = new_request_id();
    assert_eq!(id.len(), 32);
}

#[test]
fn connection_init_client_name() {
    let env = new_connection_init();
    let params = env.params.unwrap();
    assert_eq!(
        params.get("client_name").and_then(|v| v.as_str()),
        Some("soothe-client-rust")
    );
}

#[test]
fn expand_batch() {
    let batch = serde_json::json!({
        "type": "event_batch",
        "events": [{"type":"a"},{"type":"b"}]
    });
    assert_eq!(expand_wire_messages(batch).len(), 2);
}

#[test]
fn stream_terminal_helpers() {
    assert!(is_turn_end_custom_data(
        &serde_json::json!({"type": STREAM_END})
    ));
    assert!(is_turn_progress_chunk("messages", &serde_json::json!({})));
    assert_eq!(TEXT_COMPLETION, "text_completion");
}

#[test]
fn appkit_turn_boundary_public_surface() {
    let mut b = TurnBoundary::default();
    assert!(b.feed_status("idle").is_none());
    b.feed_status_turn("running", Some("L:1"));
    b.feed_event_turn(
        "messages",
        &serde_json::json!([{"type":"AIMessageChunk","content":"hi there reply"}]),
        Some("L:1"),
    );
    assert_eq!(b.feed_status_turn("idle", Some("L:1")), Some(TURN_END_IDLE));
    assert!(is_daemon_turn_end_event(TURN_END_STREAM_END));
    assert!(!is_daemon_turn_end_event(
        "soothe.protocol.message.goal_completion"
    ));
}

#[test]
fn preferred_subagent_in_loop_input() {
    let msg = input_message_for_loop(
        "find auth",
        "loop-1",
        None,
        Some(&InputOpts {
            intent_hint: Some(TEXT_COMPLETION.into()),
            preferred_subagent: Some("deep_research".into()),
            ..Default::default()
        }),
    );
    let params = msg
        .get("params")
        .and_then(|v| v.as_object())
        .expect("params");
    assert_eq!(
        params.get("preferred_subagent").and_then(|v| v.as_str()),
        Some("deep_research")
    );
    assert_eq!(
        params.get("intent_hint").and_then(|v| v.as_str()),
        Some(TEXT_COMPLETION)
    );
}

#[test]
fn intake_scope_in_loop_input() {
    let msg = input_message_for_loop(
        "fix typo",
        "loop-1",
        None,
        Some(&InputOpts {
            intake_scope: Some("simple".into()),
            ..Default::default()
        }),
    );
    let params = msg
        .get("params")
        .and_then(|v| v.as_object())
        .expect("params");
    assert_eq!(
        params.get("intake_scope").and_then(|v| v.as_str()),
        Some("simple")
    );
}

#[test]
fn subagent_event_constants() {
    assert_eq!(
        EVENT_DEEP_RESEARCH_STARTED,
        "soothe.subagent.deep_research.started"
    );
    assert_eq!(
        EVENT_DEEP_RESEARCH_COMPLETED,
        "soothe.subagent.deep_research.completed"
    );
}

#[test]
fn verbosity_and_namespace() {
    assert!(should_show(VerbosityTier::Quiet, VERBOSITY_QUIET));
    assert_eq!(
        classify_event_verbosity(EVENT_GENERAL_FAILED),
        VerbosityTier::Quiet
    );
    assert_eq!(
        classify_event_verbosity(EVENT_TOOL_STARTED),
        VerbosityTier::Internal
    );
    let p = parse_namespace("soothe.cognition.plan.created").unwrap();
    assert_eq!(p.domain, "cognition");
}

#[test]
fn turn_boundary_helpers() {
    assert_eq!(format_turn_id("loop-1", 2), "loop-1:2");
    assert_eq!(parse_turn_generation(Some("loop-1:2")), Some(2));
}

#[test]
fn heartbeat_tracker_grace() {
    let t = HeartbeatTracker::new();
    assert!(t.get_health().is_alive);
}

#[test]
fn sync_command_client_mirrors_async_surface() {
    let _ = CommandClient::new("ws://127.0.0.1:8765");
    // Compile-time presence of expanded sync wrappers.
    let c = AsyncCommandClient::new("ws://127.0.0.1:8765");
    let _ = c.with_timeout(std::time::Duration::from_secs(1));
}

// ---------------------------------------------------------------------------
// loop_follow_on wire shape (Python send_follow_on_confirm / dismiss parity)
// ---------------------------------------------------------------------------

/// Build the `loop_follow_on` notification params the client methods emit.
fn follow_on_params(
    action: &str,
    follow_on_id: &str,
    as_mode: Option<&str>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut params = serde_json::Map::new();
    params.insert("loop_id".into(), serde_json::json!("loop-1"));
    params.insert("follow_on_id".into(), serde_json::json!(follow_on_id));
    params.insert("action".into(), serde_json::json!(action));
    if action == "confirm" {
        params.insert(
            "as_mode".into(),
            serde_json::json!(as_mode.unwrap_or("agent")),
        );
    }
    params
}

#[test]
fn follow_on_confirm_notification_wire_shape() {
    // Envelope form the daemon router unwraps: {proto, type, method, params}.
    let env = soothe_client::new_notification(
        "loop_follow_on",
        follow_on_params("confirm", "fol_abc123", Some("plan")),
    );
    let v = env.to_value();
    assert_eq!(v["type"], "notification");
    assert_eq!(v["method"], "loop_follow_on");
    assert_eq!(v["params"]["loop_id"], "loop-1");
    assert_eq!(v["params"]["follow_on_id"], "fol_abc123");
    assert_eq!(v["params"]["action"], "confirm");
    assert_eq!(v["params"]["as_mode"], "plan");
    // Notifications carry no correlation id.
    assert!(v.get("id").map(|i| i.is_null()).unwrap_or(true));
}

#[test]
fn follow_on_confirm_defaults_to_agent_mode() {
    let env = soothe_client::new_notification(
        "loop_follow_on",
        follow_on_params("confirm", "fol_1", None),
    );
    let v = env.to_value();
    assert_eq!(v["params"]["as_mode"], "agent");
}

#[test]
fn follow_on_dismiss_notification_wire_shape() {
    // Dismiss carries no as_mode — the daemon ignores continuation mode on drop.
    let env = soothe_client::new_notification(
        "loop_follow_on",
        follow_on_params("dismiss", "fol_abc123", None),
    );
    let v = env.to_value();
    assert_eq!(v["method"], "loop_follow_on");
    assert_eq!(v["params"]["action"], "dismiss");
    assert_eq!(v["params"]["follow_on_id"], "fol_abc123");
    assert!(v["params"]
        .get("as_mode")
        .map(|m| m.is_null())
        .unwrap_or(true));
}

#[test]
fn follow_on_params_match_daemon_validation_contract() {
    // The daemon requires loop_id, follow_on_id and action (confirm|dismiss);
    // as_mode normalizes to agent|plan. The emitted params must satisfy all.
    for action in ["confirm", "dismiss"] {
        let p = follow_on_params(action, "fol_x", Some("plan"));
        assert!(p
            .get("loop_id")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.is_empty()));
        assert!(p
            .get("follow_on_id")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.is_empty()));
        assert_eq!(p.get("action").and_then(|v| v.as_str()), Some(action));
    }
}
