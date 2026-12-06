# Changelog

## Unreleased

## 0.3.17 — 2026-12-06

### Added
- **Goal follow-on handoff client methods** (Python 1.2.4 parity, unified
  follow-on contract):
  - `Client::send_follow_on_confirm(loop_id, follow_on_id, as_mode)` /
    `Client::send_follow_on_dismiss(loop_id, follow_on_id)` — the
    `loop_follow_on` wire notification confirming or dismissing a parked
    user-confirmed handoff (the daemon enqueues the continuation goal; no turn
    is started by the signal itself). `as_mode` of `None`/empty sends
    `"agent"`; `"plan"` walks the plan-review continuation.
  - `DaemonSession::send_follow_on_confirm(follow_on_id, as_mode)` /
    `DaemonSession::send_follow_on_dismiss(follow_on_id)` — passthroughs
    bound to the session's active loop (error when none is active).
- **`TOOL_BUDGET_EXHAUSTED`** constant (`events`): the `step_reason` wire
  vocabulary value for a step cut short by the per-step tool call budget
  (Python `TOOL_BUDGET_EXHAUSTED` parity).
- **Typed card field accessors** (`card_projection`):
  `card_step_reason(card)` — diagnostic reason code on `STEP_PROGRESS` cards
  (`Some(TOOL_BUDGET_EXHAUSTED)` when the budget cut the stream short);
  `card_step_context_pct(card)` — thread context-window usage fraction
  (`0..1`, `None` when unknown). Both read the fields the 0.3.16 fixture
  refresh pinned.

### Changed
- Wire-golden contract test now asserts the latest host `STEP_PROGRESS` /
  `COGNITION_REASON` card fields (`step_context_pct`, `step_reason`,
  `cognition_plan_last_message`, step retry/recovery meta) survive the
  card-projection round-trip and read back through the typed accessors.

## 0.3.16 — 2026-12-06

### Changed
- Wire-golden fixture refreshed with the host's new optional card fields:
  `step_context_pct` (thread context-window fraction),
  `cognition_plan_last_message` (step-completion last agent message), and
  `step_reason` (`tool_budget_exhausted` diagnostic) on `STEP_PROGRESS` /
  `COGNITION_REASON` cards; fixture sha256 pin updated.

## 0.3.14 — 2026-11-24

### Added
- Wire-golden fixture refreshed with the host's optional step retry/recovery fields
  (`step_retry_attempt`, `step_retry_max`, `step_recovered`, `step_prior_tool_calls`,
  `step_prior_duration_ms` on `STEP_PROGRESS`); fixture pin updated.

## 0.3.13 — 2026-10-18

Adaptation to soothe host v1.2.0.

### Added
- **`job_create` requires `rail_id`** (loop-native submission path): `Client::job_create`,
  `AsyncCommandClient::job_create` / `CommandClient::job_create`, and `send_job_create`
  now take a required `rail_id` argument and send it as a param.
- **Wire golden contract test** (`tests/wire_golden.rs`): pins the host-produced
  `tests/fixtures/wire_golden.json` fixture by sha256, decodes every case (envelope
  round-trips, legacy flat payload shapes, `stream_tool_update`, `card_frame`
  passthrough via `card_projection`).
- **`stream_terminal` parity**: host stamps `mode="messages"` frames with
  `stream_terminal: true` as ack-required terminal markers. New helpers
  `STREAM_TERMINAL_FIELD`, `is_stream_terminal_wire_dict`, `is_stream_terminal_data`;
  `inbound_needs_delivery_ack` now acks messages-mode terminal frames.

### Changed
- Phases: `is_loop_assistant_phase` and `DEFAULT_DELIVERABLE_PHASES` drop `quiz`
  (no host producer) and add `goal_interrupted` (non-success terminal marker).
- Tool event namespaces repointed to live host types:
  `soothe.tool.invocation.started` / `soothe.tool.invocation.completed`
  (`EVENT_TOOL_STARTED` / `EVENT_TOOL_COMPLETED`) and `soothe.error.tool`
  (`EVENT_TOOL_ERROR`).
- Thinking-step allowlist pruned to live host events (`plan.created`, `goal.created`,
  tool invocation start, `strange_loop.step.started/queued/completed`); dead
  `plan.step.*`, `lifecycle.iteration.*`, `agent.loop.*`, and `plan.batch.started`
  arms removed.
- `interaction_mode` docs corrected to `agent`|`ask`|`plan`|`bypass`.
- Integration tests and `06_jobs` example follow the loop-native `job_create`
  contract (response carries `loop_id` + `status=submitted`; status via `loop_get`;
  legacy `job_status`/`job_cancel` are service-unavailable stubs).

### Removed
- Dead RPC surface the v1.2.0 daemon no longer handles (returns -32601): the
  `autopilot_*` method family on `Client` and both command clients, plus
  `loop_tree` / `loop_prune` and their `send_*` envelope variants.
- Dead event constants with no host producer: `EVENT_PLAN_BATCH_STARTED`,
  `EVENT_FINAL_REPORT`, `EVENT_MESSAGE_RECEIVED`, `EVENT_MESSAGE_SENT`, and their
  classifier branches.

## 0.3.12 — 2026-10-07

### Removed
- Drop autopilot system event constants from `events.rs` and their re-exports from `lib.rs`; simplify the verbosity classifier to drop the autopilot domain arm, aligning the Rust client with the autopilot cleansing.

## 0.3.11 — 2026-09-13

### Added
- **`autopilot_rail_id` support** (Python parity): `SendInputOptions.autopilot_rail_id`,
  `SendTurnOptions.autopilot_rail_id`; threaded through `Client::send_input` and
  `DaemonSession::send_turn` — pins a turn to a specific autopilot rail when `Some`

## 0.3.10 — 2026-09-08

### Added
- **`DaemonSession::set_clarification_mode(mode, interaction_mode)`** (Python parity):
  hot-swap the clarification mode on a running goal. Sends the
  `loop_set_clarification_mode` RPC on the sidecar socket with `loop_id` and
  `mode` (`auto`|`manual`); inserts `interaction_mode` only when `Some`
  (`bypass` swaps to the bypass graph; `None` keeps the default). Returns
  `true` when the swap landed on a live goal, `false` when no goal is running
  or no loop is active on the session.

## 0.3.9 — 2026-08-23

### Added
- **`interaction_mode` parameter** (Python parity): `SendInputOptions.interaction_mode`,
  `SendTurnOptions.interaction_mode`, `InputOpts.interaction_mode`; threaded through
  `Client::send_input`, `Client::invoke_skill`, `DaemonSession::send_turn`,
  `DaemonSession::invoke_skill`, `send_invoke_skill`, `input_message_for_loop`
- **`DaemonSession::invoke_skill`** method (RPC sidecar) mirroring the Python
  `DaemonSession.invoke_skill` entry point
- **Full `TurnEventStats` (12 fields):** `total`, `messages`, `updates`, `custom`,
  `skipped`, `filtered_early`, `tool_calls`, `tool_results`, `text_chunks`,
  `heartbeats_dropped`, `post_idle_drained`, `inbound_dropped`; `inbound_dropped` is
  captured per-turn as a delta from `Client::inbound_dropped()`
- **Client convenience methods:** `Client::config_get`, `Client::config_reload`,
  `Client::daemon_shutdown` (previously only free functions in `helpers.rs`)

## 0.3.8 — 2026-08-23

### Added
- `loop_execution_state_fetch` request-response method in `client.rs` (previously only `send_loop_execution_state_fetch` fire-and-forget existed)
- `fetch_execution_state` helper in `helpers.rs`, exported from `lib.rs`
- `loop_execution_state_fetch` assertion in the `integration_loop_tree_cards_history_messages_state` integration test

## 0.3.7 — 2026-08-07

### Changed
- Fix version bump for dependency sync

## 0.3.6 — 2026-07-31

### Changed
- Display card wire types renamed to `soothe.card.*` (`created` / `updated` / `finalized` / `replay.begin` / `replay.end`)

### Added
- `card_projection::{CardProjection, parse_card_custom_payload}`
- `EVENT_CARD_UPDATED` / `EVENT_CARD_FINALIZED`; card frames count as turn progress

## 0.3.2 — 2026-07-26

### Fixed
- **`TurnRunner` idle clock:** arm only after the turn is accepted (or first non-stale
  event), so pre-accept LLM latency is not counted as silence
- **Idle postponement:** heartbeats / empty catalog events no longer reset the idle
  clock (StrangeLoop planner churn could hold `QueryGate` indefinitely)
- **`SoftComplete`:** always completes (including empty content) so idle/query timeouts
  release the gate; callers map `completion_event` → chat.done codes

## 0.3.1 — 2026-07-26

### Changed
- **`TurnRunner`:** takes `Arc<QueryGate>` so the gate can be shared with the caller for
  pre-acquire + [`execute_reserved`] (Go `soothe-client-go` / `ExecuteReserved` parity)
- **`execute_reserved`:** always `release`s the gate on exit (including `validate_opts` failure)

### Added
- `TurnRunner::gate()` accessor for the shared `Arc<QueryGate>`

## 0.3.0 — 2026-07-25

### Added
- **Appkit parity with Go 0.4.x:** `SseBroadcaster`, image `attachments` (`image` feature),
  `chunk_filter` / `EarlyDropFn`, deep `EventClassifier` (`Classify` / `ClassifyTurn`),
  thinking-step extraction, `TurnEventStats`, `AppKey`, full `QueryGate` cancel-before-context
- **TurnRunner:** pre-send settle-drain, arm-before-end (Go 0.4.6–0.4.8), SSE hooks,
  `ExecuteReserved`, attachment compaction knobs, idle floor with attachments
- **ConnectionPool:** dedicated `receive_messages` reader, `reader_live`, rebuild on dead stream,
  optional client factory / bootstrap hooks
- **DaemonSession:** `rpc_client()`, early-drop filtering, turn event stats, cancel-seen tracking
- **Transport:** graded `inbound_frame_drop_priority`, `is_handshake_complete` / `readiness_state`,
  fire-and-forget `send_job_*` methods

### Changed
- Crate version `0.3.0`; `EventClassifier::with_defaults()` is the preferred constructor
- `input_message_for_loop` returns a protocol-1 notification envelope (params nested)

## 0.2.4 — 2026-07-19

### Fixed
- `cargo fmt` on TurnBoundary unit tests (release CI)

## 0.2.3 — 2026-07-19

### Added
- Unit tests for `TurnBoundary` (gates, stopped, public surface); example/docs note on pool turn end

## 0.2.2 — 2026-07-19

### Changed
- `TurnRunner` ends turns via `TurnBoundary` (DaemonSession gated `stream.end` / idle / stopped; Go v0.4.4 parity)

### Added
- `appkit::TurnBoundary`, `TurnLifecycleGate`, `is_daemon_turn_end_event`

## 0.2.1 — 2026-07-19

### Removed
- Legacy `intent_hint` values `direct_llm`, `quiz`, and `direct_model` (rejected by validation)
- Legacy loop phase `direct_model` from `DEFAULT_DELIVERABLE_PHASES`

## 0.2.0 — 2026-07-18

### Added
- `Client::reconnect`, auth (`authenticate` / `refresh_auth_token`), stream-degraded callback
- Heartbeat tracking (`HeartbeatTracker` / `DaemonHealth`)
- Loop admin RPCs: `loop_tree`, `loop_prune`, `loop_delete`, `loop_detach`, `loop_state_update`
- Long-lived `Client` job / autopilot / cron / `memory_stats` helpers + `autopilot_subscribe`
- Full event catalog parity with Go/TS + `parse_namespace` / `classify_event_verbosity`
- Verbosity helpers (`VerbosityTier`, `should_show`)
- Turn-boundary helpers (`format_turn_id`, `frame_turn_id`, `frame_seq`)
- Sync `CommandClient` mirrors the full `AsyncCommandClient` surface

## 0.1.1 — 2026-07-18

- Add client-facing subagent event constants (`EVENT_EXPLORER_*`, `EVENT_DEEP_RESEARCH_*`)
- Document and unit-test `preferred_subagent` on `SendInputOptions` / `InputOpts` / `SendTurnOptions`
  (field was already wired; examples/README previously omitted it)

## 0.1.0 — 2026-07-17

- Initial release: protocol-1 `Client`, `CommandClient` / `AsyncCommandClient`,
  `appkit::DaemonSession` (dual-socket), `ConnectionPool` + `TurnRunner`,
  helpers, examples 01–06, unit + live integration tests.
