# Architecture (v0)

## 1. Design Goals

1. **Fast:** Lightweight BEAM processes, pre-compiled Wasmtime modules cached by content hash, millisecond wakeups, and zero shell-out overhead per turn.
2. **Safe:** Deny-by-default WASM sandboxing with hard caps on linear memory, execution fuel, wall time, and token/cost budgets. API keys and raw sockets never enter guest memory.
3. **Machine-agnostic:** Same immutable agent artifact + capability manifest runs identically on a laptop, a single server, or a clustered BEAM node. Location transparency comes from the actor address registry.
4. **Long-lived:** Agents persist across invocations, idle periods, and node restarts via explicit checkpointed state and a separate durable event log.
5. **Messaging-first:** Agent-to-agent and human-operator-to-agent communication share one envelope protocol and event stream.

## 2. Explicit Non-Goals (Untangling Decision)

`ox-runtime` intentionally does **not** include:

- **`am` / `@mention` boards / advisory file leases** — domain-level coordination protocols.
- **`br` / `bv` / task DAGs** — workflow/issue tracking belongs in applications built *on top* of the runtime.
- **`ee` / Eidetic Engine / handoff capsules** — specific memory/context engines can plug in as optional `kv`/`memory` capability providers.
- **`cass` / cross-session search** — observability consumers subscribe to the runtime's event stream.
- **`hc` / Herdr / PTY terminal scraping / coding CLI wrappers (`claude`, `codex`, ...)** — external execution/UI concerns.

Any of those can live in separate packages (e.g., `ox-swarm`) that talk to `ox-runtime` strictly through its public messaging/control API or attach as capability adapters.

## 3. Control Plane vs. Execution Plane

```mermaid
flowchart TB
    CLI["Operator Terminal Chat<br/>(thin UDS / WS client)"] <--> TR
    APPS["Higher-Level Apps<br/>(e.g. ox-swarm, APIs, UIs)"] <--> TR

    subgraph BEAM["Elixir / OTP Control Plane"]
        TR["Transport<br/>Unix Socket (local) · WebSocket (remote)"]
        REG["Actor Registry & Router<br/>location-transparent addresses"]
        SUP["AgentSupervisor<br/>(DynamicSupervisor + restart policies)"]
        ACT["AgentServer (per agent)<br/>mailbox · lifecycle · timers · seq"]
        CAP["CapabilityProxy<br/>policy · budgets · approvals · secret injection"]
        STR["Store (Adapter)<br/>checkpoints · event log · artifact cache"]
        PUB["EventBus<br/>per-agent seq-indexed streams"]
    end

    TR <--> REG
    REG <--> ACT
    SUP --> ACT
    ACT <--> CAP
    ACT <--> STR
    ACT --> PUB
    PUB --> TR

    subgraph EXEC["Execution Plane"]
        WP["Wasmex / Wasmtime Pool<br/>pre-compiled modules · dirty CPU schedulers"]
        LLM["LLM Providers<br/>(streaming HTTP, keys held in host)"]
        EXT["Optional External Capabilities<br/>HTTP allowlist · KV · future MCP/VM tools"]
    end

    ACT -->|"step(state, event)"| WP
    CAP --> LLM
    CAP --> EXT
```

## 4. Stack Choice: Elixir/OTP + Wasmex

- **Same BEAM VM as pure Erlang** — full OTP supervision trees, preemptive scheduling, monitors/links, hibernation, and clustering (`libcluster` / `Horde` when moving multi-node).
- **Stronger ecosystem for this exact stack:**
  - `wasmex` provides mature Wasmtime bindings via Rustler NIFs (fuel metering, memory limits, module caching).
  - Clean ergonomics for structs, pattern matching, streaming HTTP clients, JSON/msgpack codecs, and telemetry.
  - Option to add a thin Phoenix/WebSocket gateway or web UI later without switching runtimes.
- **Note on NIF scheduling:** Synchronous NIF calls can block normal BEAM schedulers. `ox-runtime` avoids this structurally with the **step-driven effect model** (see [wasm-contract.md](wasm-contract.md)): each `step` runs briefly on a dirty CPU scheduler with a strict fuel cap and never blocks waiting on LLM or network I/O.

## 5. Planned OTP Supervision Tree

```text
OxRuntime.Supervisor (:one_for_one)
├── OxRuntime.Telemetry               # Metrics, structured logging, usage hooks
├── OxRuntime.Store                   # Durable checkpoint, event log, and artifact storage
├── OxRuntime.ArtifactCache           # Content-addressed compiled Wasmtime module cache
├── OxRuntime.EventBus                # Per-agent ordered pub/sub fan-out (with catch-up from Store)
├── OxRuntime.Registry                # Actor address -> pid (local Registry; swappable for distributed)
├── OxRuntime.CapabilityProxy.Sup     # Supervised pools for LLM streaming, HTTP egress, approval tracking
├── OxRuntime.TimerWheel              # Durable wakeup timers (restored on boot)
├── OxRuntime.AgentSupervisor         # DynamicSupervisor (:one_for_one) managing live AgentServer processes
└── OxRuntime.Transport.Supervisor    # Local Unix domain socket listener (+ optional remote WS listener)
```

### Restart & Failure Isolation

- Each agent runs in its own `AgentServer` process; a crash or trap in one agent never affects another.
- WASM traps, OOMs, and fuel exhaustion are caught cleanly at the Wasmex boundary and turned into structured failure events—they **never** crash the BEAM VM.
- Unrecoverable `AgentServer` crashes are restarted by `AgentSupervisor` according to the agent's restart policy (`permanent`, `transient`, `temporary`) with exponential backoff, recovering from the last committed checkpoint in `Store`.

## 6. Storage & Durability Boundary

`OxRuntime.Store` is an explicit Elixir behaviour so the runtime stays backend-agnostic:

- **v0 local default:** SQLite (WAL mode) for durable checkpoints, append-only per-agent event logs, durable timers, and agent metadata; content-addressed files on disk for `.wasm` artifacts.
- **Future clustered option:** Postgres or another replicated store behind the same behaviour, without changing `AgentServer` or guest contracts.
- **Invariant:** Every state transition and outbound event receives a monotonic `seq` number per agent before being surfaced to subscribers, guaranteeing clean detach/re-attach replay.
