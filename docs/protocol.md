# Messaging & Operator Chat Protocol (v0)

Every interaction in `ox-runtime`—agent-to-agent, runtime-to-agent, and human-operator-to-agent—uses the **same envelope model**. There is no special REPL protocol or PTY ownership.

## 1. Addressing

Addresses are URI-like strings resolved by `OxRuntime.Registry`:

- `agt_<ulid>` — a specific long-lived agent instance (location-transparent).
- `operator:<id>` — a human operator endpoint (e.g., `operator:local` for the terminal chat CLI).
- `runtime` — control-plane origin for lifecycle/timer/effect events.

## 2. Wire Transport

- **Local default:** Unix Domain Socket (`~/.ox-runtime/runtime.sock`, mode `0600`) carrying **newline-delimited JSON (NDJSON)** frames.
- **Remote gateway:** Authenticated HTTP/REST (`/v0/...`) and RFC 6455 WebSocket (`/v0/ws` and `/v0/agents/:id_or_name/ws`) carrying the exact same JSON frame schemas, gated by fail-closed bearer tokens (`Authorization: Bearer` or `Sec-WebSocket-Protocol: ox-v0, bearer.<token>`). Both REST and WS/UDS endpoints resolve agents by exact `agt_<ulid>` ID or case-insensitive human-friendly name.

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
- `purpose.update` — update an agent's durable `system_prompt` in checkpointed state (owner/`operator:*` only; emits `app.purpose_updated`).
- `actor.message` — structured payload between agents.
- `timer.fired` — runtime-reserved wakeup delivered by `OxRuntime.TimerWheel`.
- `effect.result` — runtime-reserved completion or failure of an effect requested by a prior step.

> Note: Approvals and lifecycle transitions use dedicated top-level control frames (`approval.decision`, `agent.pause`, `agent.resume`, `agent.hibernate`, `agent.stop`, `agent.upgrade`) or their REST equivalents (`/v0/agents/:id_or_name/...`), not inbound `message` envelopes.

### 3.2 Queue vs. Interrupt / Steer Semantics

The `delivery` field makes mid-turn UX explicit:

| Value | Behavior when agent is busy (`active` / `waiting_effect`) |
| --- | --- |
| `"queue"` *(default)* | Appended to the actor mailbox; processed after the current step/effect settles. |
| `"interrupt"` | Immediately cancels in-flight cancellable effects (e.g., an active LLM stream) and delivers this message as the next step. |

### 3.3 Event Envelope (Outbound Stream from an Actor)

Subscribers attach with `{ "type": "subscribe", "agent_id": "agt_01J...", "since_seq": 42 }` (replay is capped at 5,000 persisted events per subscribe; use `agent.events` pagination for deeper history).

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
    "body": { "text": "I ran through the benchmark report—here are the two regressions..." }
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
- `kv.get` / `kv.put` / `kv.delete` / `kv.list` — scoped, size-capped persistence outside `state_bytes`.
- `memory.put` / `memory.search` / `memory.list` / `memory.delete` — scoped SQLite FTS5 BM25 long-term memory notes with tags.
- `history.search` — read-only search over the calling agent's own durable `events` log (host strictly binds `agent_id`).
- `duckdb.query` — hardened read-only DuckDB analytical SQL over allowlisted Hive-partitioned S3 Parquet prefixes and views (isolated OS worker, `LocalFileSystem`/`HTTPFileSystem`/`HuggingFaceFileSystem` disabled, prefix-scoped Pod IAM STS temporary secrets, blocked CLI shell/dynamic-SQL functions, locked config).
- `s3.list` / `s3.head` / `s3.get` / `s3.put` — ergonomic prefix-scoped S3 object browsing, metadata, bounded UTF-8 reads, and opt-in approval-gated writes using Pod IAM SigV4.
- `code.eval` / `wasm.compile` — zero-host-subprocess WASM code execution (`eval_js.wasm` + `ftlc.wasm`) and C23/C++23 `ox-step-v0` compilation.
- `skill.read` / `tool.invoke` — progressive-disclosure loading of attached versioned `SKILL.md` skills (and reference files) and sandboxed execution of attached versioned tool plugins (`js` / `cpp` / `c` scripts, `ox-tool-v0` compiled `.wasm`, or declarative `http` API tools intersected with the agent's `http.request` grant and approval gates).
- `emit_event` — emit a structured `app.*` application event onto the agent's stream.
- `http.request` / `aws.request` — allowlisted HTTPS and Pod IAM SigV4 egress (denied unless granted in manifest).
- `actor.spawn` — spawn a child actor with attenuated capabilities (denied unless granted).

## 4. Operator Terminal Chat & Agent Creation Flow

The terminal CLI (`mix ox.new`, `mix ox.chat <name-or-id>`, and `OxRuntime.CLI`) is thin, stateless, and works identically over local UDS (`--socket`) or a remote Kubernetes pod WebSocket (`--url` + `--token`):

1. `mix ox.new` prompts for name, capability preset (`architect`, `analyst`, `data-analyst`, `chat`, `researcher`, `aws-operator`), optional allowlists, and initial prompt/purpose, sends `agent.create` (backed by built-in `chat_agent.wasm`), and attaches live chat from `since_seq: 0` (displaying the agent's initial greeting).
2. `mix ox.chat <name-or-id>` connects and sends `subscribe` with `agent_id` (name or ID) and `since_seq`.
3. Renders streamed `stream.delta` tokens live, compact tool/code/spawn summaries, `app.purpose_updated`, and inline `approval.requested` cards.
4. When the operator presses Enter:
   - Normal text → sends `message` (`kind: "chat.message"`, `delivery: "queue"`).
   - `/agents` & `/switch <name-or-id>` → list all agents and switch the active live subscription (e.g., jumping straight from `architect` to a newly spawned child agent).
   - `/prompt <text>` → sends `message` (`kind: "purpose.update"`) to persist an updated durable system prompt across hibernation.
   - `/steer <text>` → sends `message` with `delivery: "interrupt"` (cancels active LLM stream).
   - `/approve [eff_id]` / `/deny [eff_id]` → resolves gated capability requests (defaults to the latest pending approval when `eff_id` is omitted).
   - Lifecycle shortcuts → `/pause`, `/resume`, `/hibernate`, `/status`, `/stop`, `/help`, `/quit` (detach only—does **not** kill the agent!).

### Key UX Consequence

Closing the terminal detaches the subscriber—**the agent keeps living, processing timers, and messaging other agents.** Re-attaching later replays missed persisted events from `since_seq`. Multiple operators or tools (e.g., CLI + Herdr panel + web UI) can attach simultaneously to the same agent.

## 5. Control API Requests

In addition to messaging/subscribing, transport clients can issue lightweight RPC requests (operator principals `operator:*` are required on mutating/control endpoints over the remote HTTP/WS gateway):

- `channel.create` / `channel.list` / `channel.get` / `channel.add_member` / `channel.remove_member` / `channel.messages` / `channel.post` — manage persisted multi-user, multi-agent rooms (`#name` / `chn_<ulid>`) with `public`/`private` visibility, per-agent `trigger_mode` (`auto` | `always` | `mention` | `muted`), and anti-loop `max_hops` guards.
- `subscribe_channel` / `unsubscribe_channel` — stream persisted `channel.message` events and live ephemeral `channel.stream.delta`, `channel.tool.*`, and `channel.approval.*` activity to all human participants in a room.
- `agent.create` — create a named agent from a built-in preset (`architect`, `analyst`, `data-analyst`, `chat`, `researcher`, `aws-operator`) and prompt without manually uploading `.wasm` (`operator:*` only on remote gateway; owner bound to authenticated principal).
- `agent.spawn` — register a low-level manifest spec, instantiate artifact, emit `lifecycle.started` (`operator:*` only).
- `agent.get` / `agent.list` / `agent.status` / `agent.events` — inspect lifecycle state, current artifact version, persisted events, usage, and pending approvals (read-only; does not wake hibernated agents).
- `agent.pause` / `agent.resume` / `agent.hibernate` / `agent.stop` — lifecycle transitions (`operator:*` only).
- `agent.upgrade` — trigger `migrate()` to a new artifact SHA-256 (`operator:*` only).
- `approval.decision` — resolve a pending approval (`allow_once`, `allow_session`, `deny`; `operator:*` only).
- `package.list` / `package.get` / `package.publish` / `package.promote` / `package.alias.delete` — publish immutable, content-addressed versioned Skills & Tools and manage mutable channel aliases (`stable`, `canary`) (`operator:*` only on remote gateway).
- `agent.packages.list` / `agent.packages.set` / `agent.packages.remove` — attach, hot-upgrade, roll back, or detach versioned skills and tools per agent with zero restarts (`operator:*` only on remote gateway).
- `artifact.put` — upload/register a content-addressed `.wasm` artifact (`operator:*` only; validated for WASM magic header).
- `subscribe` / `unsubscribe` / `subscribe_address` — stream agent events or operator-addressed messages (remote WebSocket keeps connections alive with periodic RFC 6455 pings).
- `ping` — health check.
