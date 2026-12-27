# Messaging & Operator Chat Protocol (v0)

Every interaction in `ox-runtime`—agent-to-agent, runtime-to-agent, and human-operator-to-agent—uses the **same envelope model**. There is no special REPL protocol or PTY ownership.

## 1. Addressing

Addresses are URI-like strings resolved by `OxRuntime.Registry`:

- `agt_<ulid>` — a specific long-lived agent instance (location-transparent).
- `operator:<id>` — a human operator endpoint (e.g., `operator:local` for the terminal chat CLI).
- `runtime` — control-plane origin for lifecycle/timer/effect events.

## 2. Wire Transport

- **Local default:** Unix Domain Socket (`~/.ox-runtime/runtime.sock`, mode `0600`) carrying **newline-delimited JSON (NDJSON)** frames. Trivially inspectable, language-agnostic, and fast for a thin terminal chat CLI.
- **Remote / clustered (later):** WebSocket (JSON or MessagePack) carrying the exact same frame schemas, gated by token/mTLS auth.

All frames include `"v": 0` for protocol versioning.

## 3. Core Envelopes

### 3.1 Message Envelope (Inbound to an Actor)

```json
{
  "v": 0,
  "type": "message",
  "id": "msg_01J...",
  "from": "operator:local",
  "to": "agt_01J...",
  "kind": "chat.message",
  "delivery": "queue",
  "reply_to": null,
  "body": { "text": "Summarize the latest benchmarks and flag regressions." },
  "ts_ms": 1798365600000
}
```

Standard `kind` values:

- `chat.message` — human or agent conversational turn.
- `actor.message` — structured payload between agents.
- `timer.fired` — delivered by `OxRuntime.TimerWheel`.
- `effect.result` — completion or failure of an effect requested by a prior step.
- `approval.decision` — operator decision (`allow_once`, `allow_session`, `deny`) for a gated effect.
- `control.pause` / `control.resume` / `control.cancel` / `control.stop` / `control.upgrade` — lifecycle control messages.

### 3.2 Queue vs. Interrupt / Steer Semantics

The `delivery` field makes mid-turn UX explicit:

| Value | Behavior when agent is busy (`active` / `waiting_effect`) |
| --- | --- |
| `"queue"` *(default)* | Appended to the actor mailbox; processed after the current step/effect settles. |
| `"interrupt"` | Immediately cancels in-flight cancellable effects (e.g., an active LLM stream) and delivers this message as the next step with `interrupted_effects: [...]`. |

### 3.3 Event Envelope (Outbound Stream from an Actor)

Subscribers attach with `{ "type": "subscribe", "agent_id": "agt_01J...", "since_seq": 42, "include_deltas": true }`.

```json
{
  "v": 0,
  "type": "event",
  "agent_id": "agt_01J...",
  "seq": 43,
  "persisted": true,
  "kind": "chat.message",
  "payload": {
    "from": "agt_01J...",
    "to": "operator:local",
    "text": "I ran through the benchmark report—here are the two regressions..."
  },
  "ts_ms": 1798365602150
}
```

Live token streaming uses **ephemeral** (`persisted: false`, no durable log bloat) deltas emitted straight by the host while executing an `llm.invoke` effect:

```json
{
  "v": 0,
  "type": "event",
  "agent_id": "agt_01J...",
  "seq": 42,
  "stream_id": "eff_01J...",
  "persisted": false,
  "kind": "stream.delta",
  "payload": { "delta": "I ran through " },
  "ts_ms": 1798365601100
}
```

Standard event `kind` values:

- Lifecycle: `lifecycle.started`, `lifecycle.hibernated`, `lifecycle.woken`, `lifecycle.paused`, `lifecycle.resumed`, `lifecycle.upgraded`, `lifecycle.upgrade_failed`, `lifecycle.terminated`.
- Faults: `step.faulted`, `capability.denied`, `budget.exceeded`.
- Chat / streaming: `stream.delta`, `stream.end`, `chat.message`, `actor.message`.
- Effects & approvals: `effect.started`, `effect.completed`, `effect.cancelled`, `approval.requested`, `approval.resolved`.
- Metering: `usage.recorded` (input/output tokens, estimated cost, wall time, fuel used).

### 3.4 Effect Envelope (Returned by WASM `step`)

Effects are plain data—guests never execute I/O directly:

```json
{
  "effect_id": "eff_01J...",
  "kind": "llm.invoke",
  "input": {
    "model": "default",
    "messages": [
      { "role": "system", "content": "You are concise and accurate." },
      { "role": "user", "content": "Summarize the latest benchmarks." }
    ],
    "stream": true,
    "max_tokens": 1024
  }
}
```

Initial v0 effect kinds:

- `llm.invoke` — host-proxied model inference (supports streaming deltas onto the event stream).
- `send_message` — send an envelope to another actor or `operator:*`.
- `timer.schedule` / `timer.cancel` — durable wakeup scheduling.
- `kv.get` / `kv.put` / `kv.delete` — scoped, size-capped persistence outside `state_bytes`.
- `emit_event` — emit a structured application event onto the agent's stream.
- `http.request` — allowlisted HTTP egress (optional; denied unless granted in manifest).
- `actor.spawn` — spawn a child actor with attenuated capabilities (optional; denied unless granted).

## 4. Operator Terminal Chat Flow

The terminal chat CLI (e.g., `ox chat <agent_id>`) is intentionally tiny and stateless:

1. Connects to `~/.ox-runtime/runtime.sock`.
2. Sends `subscribe` with `agent_id` and optional `since_seq` (defaults to tailing the last N persisted events for immediate context).
3. Prints status changes (`[woken]`, `[calling llm]`, `[waiting approval]`, `[hibernated]`), streams `stream.delta` tokens live, and renders finalized `chat.message` replies.
4. When the operator presses Enter:
   - Normal text → sends `message` (`kind: "chat.message"`, `delivery: "queue"`).
   - Interrupt command (e.g., `/steer <text>` or `Ctrl+C` during stream) → sends `message` with `delivery: "interrupt"` or `control.cancel`.
   - Approval prompt → displays the gated effect summary and sends `approval.decision` (`allow_once` / `deny`).
   - Lifecycle shortcuts → `/pause`, `/resume`, `/status`, `/stop`, `/usage`, `/quit` (detach only—does **not** kill the agent!).

### Key UX Consequence

Closing the terminal detaches the subscriber—**the agent keeps living, processing timers, and messaging other agents.** Re-attaching later replays missed persisted events from `since_seq`. Multiple operators or tools (e.g., CLI + Herdr panel + web UI) can attach simultaneously to the same agent.

## 5. Control API Requests

In addition to messaging/subscribing, transport clients can issue lightweight RPC requests:

- `agent.spawn` — register spec, instantiate artifact, emit `lifecycle.started`.
- `agent.get` / `agent.list` — inspect lifecycle state, current artifact version, usage, and pending approvals.
- `agent.upgrade` — trigger `migrate()` to a new artifact SHA-256.
- `artifact.put` — upload/register a content-addressed `.wasm` artifact.
- `ping` — health check.
