# Agent Lifecycle (v0)

An agent in `ox-runtime` has a lifetime **longer than any single invocation**. Invocations (messages, chat turns, timers, effect completions) are discrete events routed to a persistent actor with a stable `agent_id`.

## 1. Identity & Spec

Every spawned agent is defined by an immutable `AgentSpec` (upgradable only via an explicit version transition):

```json
{
  "agent_id": "agt_01J...",
  "name": "researcher",
  "artifact": {
    "sha256": "e3b0c442...",
    "version": "0.1.0",
    "abi": "ox-step-v0"
  },
  "limits": {
    "max_memory_bytes": 67108864,
    "max_fuel_per_step": 50000000,
    "max_step_wall_ms": 500,
    "max_in_flight_effects": 8,
    "idle_hibernate_ms": 300000,
    "budget_usd": 5.0
  },
  "restart_policy": {
    "strategy": "transient",
    "max_restarts": 5,
    "window_ms": 60000,
    "backoff_base_ms": 500
  },
  "capabilities": {
    "llm.invoke": { "models": ["*"], "max_tokens_per_call": 8192 },
    "timer.schedule": { "max_pending": 16 },
    "kv": { "namespace": "agt_01J...", "max_bytes": 1048576 },
    "actor.send": { "allow": ["operator:*", "agt_*"] },
    "approval.required_for": ["net.http", "actor.spawn"]
  }
}
```

## 2. State Machine

```mermaid
stateDiagram-v2
    [*] --> Starting: spawn(spec, init_input)
    Starting --> Active: init() succeeds & checkpoint #0 written
    Starting --> Failed: init() traps or invalid artifact

    Active --> Idle: inbox empty & no in-flight effects
    Active --> WaitingEffect: awaiting LLM / HTTP / tool / timer
    WaitingEffect --> Active: effect_result / stream end / cancel
    WaitingEffect --> Paused: approval.request pending

    Idle --> Active: message / timer fires
    Idle --> Hibernated: idle_hibernate_ms elapsed
    Hibernated --> Active: message / timer fires (rehydrate from Store)

    Active --> Paused: operator /pause
    Idle --> Paused: operator /pause
    WaitingEffect --> Paused: operator /pause (cancel or hold effects)
    Paused --> Active: operator /resume or approval.decision

    Active --> Upgrading: upgrade(new_artifact)
    Idle --> Upgrading: upgrade(new_artifact)
    Hibernated --> Upgrading: upgrade(new_artifact)
    Upgrading --> Idle: migrate() succeeds & checkpoint committed
    Upgrading --> Active: migrate() fails -> rollback to previous artifact

    Active --> Faulted: trap / OOM / fuel exceeded
    Faulted --> Active: supervisor retry (last good checkpoint)
    Faulted --> Failed: retries exhausted

    Active --> Terminated: stop / kill
    Idle --> Terminated: stop / kill
    Hibernated --> Terminated: stop / kill
    Paused --> Terminated: stop / kill
    Failed --> Terminated: cleanup
```

## 3. State vs. Event Log Separation

To keep long-lived agents fast over days or weeks:

| Store Object | Purpose | Growth Profile |
| --- | --- | --- |
| **Checkpoint (`state_bytes`)** | Latest serialized guest working state + `artifact_version` + `schema_version` + `seq` | Bounded; overwritten/compacted after every committed step |
| **Event Log (`events`)** | Append-only, `seq`-indexed record of inbound messages, outbound messages, lifecycle transitions, effect calls/results, approvals, and usage | Append-only; supports replay, audit, and chat catch-up (`since: seq`) |
| **Pending Effects Table** | In-flight external effects and durable scheduled timers | Small; cleared as effects complete or are cancelled |

> **Important:** Streamed LLM token chunks (`stream.delta`) are pushed live on the `EventBus` for low-latency chat UX, while only the finalized assembled message is persisted in the event log (keeping storage lean).

## 4. Hibernation & Rehydration

- After `idle_hibernate_ms` with an empty inbox and no active effects, `AgentServer`:
  1. Confirms the latest checkpoint is durably written to `Store`.
  2. Drops the Wasmex instance (releasing linear memory).
  3. Emits `lifecycle.hibernated`.
  4. Stops the live process (or calls BEAM process hibernation if keeping a lightweight stub).
- When a new message arrives or a durable timer fires:
  1. `Registry` / `AgentSupervisor` starts a fresh `AgentServer` for `agent_id`.
  2. Loads `spec` + latest checkpoint + any queued messages from `Store`.
  3. Instantiates the pre-compiled WASM module from `ArtifactCache`.
  4. Emits `lifecycle.woken` and runs `step(state_bytes, event)`.

A runtime with 10,000 mostly-idle agents holds near-zero RAM for the sleeping ones while keeping all of them addressable by `agent_id`.

## 5. Durable Timers

Long-lived agents cannot hold a BEAM timer only in memory—a restart would lose it.

- `timer.schedule` effects persist a row in `Store` with `{timer_id, agent_id, fire_at_ms, payload}`.
- On node boot, `OxRuntime.TimerWheel` reloads overdue/future timers and fires them as normal `timer.fired` events into the agent's mailbox (waking hibernated agents automatically).
- Agents can cancel pending timers with `timer.cancel`.

## 6. Crash Recovery & Determinism

- Before running `step(state, event)`, the inbound event is already recorded in `Store` with a `seq` ID.
- If `step` **traps, OOMs, or exceeds fuel/wall-time**:
  - The tentative `next_state` and requested `[effects]` are **discarded atomically**.
  - Checkpoint remains at the last committed good state.
  - A `step.faulted` event is appended with structured error metadata.
  - Supervisor policy decides whether to retry, pause for operator inspection, or transition to `failed`.
- Side effects only leave the actor *after* the checkpoint for the step that requested them is durably committed—preventing phantom actions from discarded steps.

## 7. Live Artifact Upgrades

Because agents live longer than deployments:

1. An operator or controller requests `upgrade(agent_id, new_artifact_sha256)`.
2. The runtime waits for the current `step` to finish (or queues until idle/paused).
3. Calls the guest's `migrate(old_artifact_version, old_state_bytes) -> Result<new_state_bytes, error>`.
4. On `Ok(new_state_bytes)`: atomically commits the updated artifact ref + checkpoint, emits `lifecycle.upgraded`, and resumes processing.
5. On `Err(reason)` or trap: keeps the previous artifact and checkpoint intact and emits `lifecycle.upgrade_failed`.
