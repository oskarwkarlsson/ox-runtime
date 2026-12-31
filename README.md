<p align="center">
  <img src="assets/header.png" alt="ox-runtime — BEAM / OTP + WASM Sandbox for Long-Lived LLM Actors" width="100%" />
</p>

# ox-runtime

A minimal, machine-agnostic runtime for **long-lived, sandboxed LLM agents**, built on **Elixir/OTP (BEAM)** for lifecycle, messaging, and fault tolerance, with **WebAssembly (Wasmtime via Wasmex)** as the security and execution boundary.

> **Status:** v0.1 Kubernetes pod-ready core: Elixir/OTP runtime + Wasmtime memory/fuel sandbox + SQLite WAL store + **Out-of-Band Versioned Skills & Tool Plugins API** (`/v0/packages`: immutable SHA-256 `SKILL.md` skills, JS/C/C++23 script tools, compiled `ox-tool-v0` `.wasm` tools, and capability-intersected declarative `http` API tools with `@stable`/`@canary` zero-restart hot upgrades & rollbacks) + persisted multi-user/multi-agent **Channels** (`#name` rooms with smart `@mention` routing, `max_hops` anti-loop guard, per-channel isolated agent conversations, and a zero-build **Web Chat UI** at `GET /`) + 3-layer agent memory (automatic compaction + SQLite FTS5 `memory.*` + self-only `history.search` + durable `timer.schedule` wakeups) + hardened read-only DuckDB analytical SQL over Hive-partitioned S3 Parquet (`duckdb.query`) + prebuilt prefix-scoped S3 toolset (`s3.list` / `s3.head` / `s3.get` / approval-gated `s3.put`) + authenticated HTTP/REST & WebSocket gateway (`/v0/...`) + built-in **Root Architect** agent & safe capability presets (`mix ox.new` / `mix ox.chat` / `mix ox.channel` / `mix ox.pkg` over local UDS or remote `ws://`/`wss://`) + SSRF-safe allowlisted `http.request` + Pod IAM SigV4 `aws.request` + multi-provider SSE streaming `llm.invoke` (`LiteLLM` proxy, `OpenAI`, `Anthropic`, `Gemini`, `xAI`/`Grok`, plus dynamic `OX_RUNTIME_EXTRA_LLM_PROVIDERS`) with unified structured tool calling + ephemeral WASM code sandbox (`code.eval`: zero-import ES2023 JS + double-sandboxed `ftlc.wasm` C23/C++23-to-WASM Code Mode) + agent-compiled WASM actors (`wasm.compile` + attenuated `actor.spawn`) + `Dockerfile` & `k8s/` starter manifests. **105/105 ExUnit tests passing.**

---

## Thesis

`ox-runtime` does one job well: **run LLM agents fast, safely, and anywhere—and own their entire lifecycle.**

- **Long-lived actors, not one-shot calls:** Every agent has a stable identity, persistent checkpointed state, timers, and a lifecycle spanning `active → idle → hibernated → woken → paused → terminated` across restarts.
- **Step-driven WASM execution:** Agents run as pure-ish `step(state, event) -> {next_state, [effect]}` transitions inside a fuel- and memory-bounded Wasmtime sandbox. BEAM executes effects (LLM calls, timers, HTTP, messages, child spawns) concurrently—zero blocked dirty schedulers, instant snapshot/migration, and deny-by-default security.
- **Messaging-first operator chat:** There is no special REPL side-channel or PTY wrapper. Human operators are just principals sending messages to an agent's mailbox and subscribing to its live event stream (including streamed token deltas and inline approval prompts).
- **Completely untangled from coding-swarm tooling:** Concepts from `ox-swarm` (`am`, `br`/`bv`, `ee`, `cass`, `hc`, Herdr, git worktrees, vendor CLI wrappers) are **deliberately excluded**. Those can plug in *above* `ox-runtime` as optional capability providers or clients.

---

## Creating & Chatting with Agents (Terminal CLI)

Built-in `chat_agent.wasm` is baked into the container image (`/app/priv/guests/chat_agent.wasm`), so users never have to compile or upload `.wasm` just to spin up conversational, tool-calling, or code-executing agents.

```bash
# Interactive wizard (works against local UDS or a remote K8s pod via --url + --token):
mix ox.new --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"

# Or start straight with the built-in Root Architect agent, who helps you design,
# name, refine, and spawn capability-attenuated child agents in chat:
mix ox.new --name architect --preset architect --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"

# Attach live terminal chat to any agent by name or ID:
mix ox.chat architect --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"
```

Inside live chat:
- Talk with `architect` about the agent you want → approve its gated `actor.spawn` via `/approve` → jump straight into the new agent with `/switch <name>`.
- Refine any agent's durable system prompt at any time via `/prompt <new purpose>` (persisted across hibernation) or naturally in conversation (via its built-in `update_purpose` tool).
- List all agents with `/agents`, interrupt mid-stream with `/steer <text>`, or detach without stopping the agent via `/quit`.

Built-in deny-by-default presets: `architect`, `analyst`, `data-analyst` (DuckDB S3 Hive Parquet SQL + prebuilt `s3_list`/`s3_head`/`s3_get`/opt-in `s3_put`), `chat`, `researcher`, `aws-operator`. All conversational presets include 3-layer durable memory (working-memory compaction, scoped SQLite FTS5 `memory_put`/`memory_search`, and self-only `history_search`), and analyst/architect presets also include durable `schedule_timer` wakeups.

---

## Channels & Built-In Web Chat UI

**Channels** (`#name` / `chn_<ulid>`) are persisted multi-user, multi-agent rooms stored in SQLite WAL where multiple humans (`OX_RUNTIME_API_TOKENS="tok_alice=operator:alice,tok_bob=user:bob"`) and multiple bots collaborate in real time:

- **Smart multi-agent routing (`trigger_mode: "auto"`):** A sole active bot in a channel replies to every human message automatically; when 2+ bots share a channel, `@bot-name` targets a specific bot (or bots can `@mention` each other transparently in front of humans). Per-agent overrides: `auto | always | mention | muted`, guarded by a per-channel `max_hops` anti-loop ceiling (default `6`).
- **Per-channel isolated memory + shared long-term memory:** Each `chat_agent.wasm` keeps an isolated conversation window and compaction digest per `channel_id`, while sharing its long-term SQLite FTS5 `memory_*` and `kv_*` notes across channels.
- **Built-in Web Dashboard, Chat UI & Admin Console (`GET /`):** Open the gateway URL in any browser and sign in with a Bearer token (`sessionStorage` only; all `/v0/*` API/WebSocket calls stay strictly authenticated):
  - **Overview (Landing Dashboard):** Browse all active bots, their capabilities, which channels each bot participates in, and the visible channels directory with member chips and latest message previews (`GET /v0/dashboard`).
  - **Channels & Direct Chat:** Live WebSocket streaming, tool execution chips, clickable `@agent` quick-mentions, and inline Approve/Deny cards.
  - **Admin & Metrics Pane (operator-only):** Real-time LLM token/spend rollups, recent-call usage bar chart, per-provider/model & per-agent metrics, tool telemetry, global pending approvals queue, BEAM VM & SQLite/artifact storage footprint, lifecycle controls (pause/resume/hibernate/stop), and security denial logs (`GET /v0/admin/metrics`, strictly `403` for `user:*` tokens).
- **Terminal CLI parity:**

```bash
# Create a persisted multi-agent channel and attach live terminal chat:
mix ox.channel create finops --agents architect,analyst --topic "Lakehouse & architecture"

# Invite another human or agent (or switch inside chat with /channels, /join, /members, /invite):
mix ox.channel invite finops user:bob
mix ox.chat #finops
```

---

## Out-of-Band Packages & Agent Skills API (`/v0/packages`)

Publish, upgrade, roll back, and version-select agent **Skills** and **Tool Plugins** out-of-band without redeploying `ox-runtime` (Git/OCI/CI ingress syncers can plug straight into this operator-only API):

- **4 sandboxed plugin runtimes:**
  - **Skills (`kind: "skill"`, `runtime: "markdown"`):** Versioned `SKILL.md` instructions + optional named `references` files loaded on demand via progressive disclosure (`read_skill`).
  - **Script Tools (`kind: "tool"`, `runtime: "js" | "cpp" | "c"`):** JSON Schema `parameters` + source executed in `eval_js.wasm` / double-sandboxed `ftlc.wasm`, clamped to agent & host policy ceilings.
  - **Compiled WASM Tools (`kind: "tool"`, `runtime: "wasm"`):** Precompiled `.wasm` binaries implementing the zero-privilege `ox-tool-v0` ABI (`memory`, `ox_alloc`, `ox_free`, `ox_tool_call`), ABI-verified before content-addressed storage in `ArtifactCache`.
  - **Declarative HTTP API Tools (`kind: "tool"`, `runtime: "http"`):** Static-host URL templates (`{{arg}}` in path/query/JSON `body_template`), host-only `OX_TOOL_SECRET_*` auth injection with error redaction, strictly intersected with the agent's own `http.request` grant and approval gates (with SHA-256 TOCTOU defense).
- **Immutable versions + mutable channel aliases:** Every `(kind, name, version)` is immutable & SHA-256 content-addressed (`409` on mutation, idempotent `200` on identical republish). Pin bots to exact semver (`1.2.0`) or operator-promoted aliases (`stable`, `canary`) for **zero-restart hot upgrades & 1-click rollbacks** across REST, WebSocket, UDS, `mix ox.pkg`, and the Web UI's **`◈ Packages & Skills`** console.

```bash
# Publish a versioned SKILL.md (with optional reference docs) and promote @stable:
mix ox.pkg publish --skill ./SKILL.md --name lakehouse-finops --version 1.0.0 --description "S3 Parquet guide" --alias stable

# Publish a JSON tool bundle (JS / C / C++23 / compiled .wasm / declarative HTTP):
mix ox.pkg publish --file ./unit_converter.json --alias stable

# Attach to a running bot (zero restart) or hot-promote @stable to a new version:
mix ox.pkg attach finops-analyst skill lakehouse-finops stable
mix ox.pkg attach finops-analyst tool unit_converter stable --approval
mix ox.pkg promote tool unit_converter stable 1.1.0
```

---

## Spec Documents

| Document | Contents |
| --- | --- |
| [docs/architecture.md](docs/architecture.md) | System split, non-goals, Elixir/OTP + Wasmex stack rationale, supervision tree, and durability boundaries |
| [docs/lifecycle.md](docs/lifecycle.md) | Long-lived actor state machine, hibernation/rehydration, checkpoint vs. event log, timers, and live WASM artifact upgrades |
| [docs/protocol.md](docs/protocol.md) | Envelope schemas (`Message`, `Event`, `Effect`, `Approval`), streaming deltas, queue vs. interrupt semantics, operator terminal chat flow, and UDS/WS transports |
| [docs/wasm-contract.md](docs/wasm-contract.md) | Guest ABI (`init`, `step`, `migrate`), minimal capability set, attenuation rules, resource limits, secret-free host proxy, and prompt-injection caveats |
| [docs/vertical-slice.md](docs/vertical-slice.md) | Concrete v0 milestone plan, local toolchain prerequisites, and end-to-end verification checklist |

---

## Repository Layout

```text
ox-runtime/
├── assets/                # README header artwork
├── config/                # Mix configuration (config.exs, test.exs, runtime.exs)
├── docs/                  # v0 architecture, lifecycle, protocol, WASM ABI specs
├── guests/                # Reference WASM guests & evaluators (Rust -> wasm32-unknown-unknown)
│   ├── chat_agent/        # Multi-step tool-calling & SSE streaming LLM harness guest
│   ├── echo_agent/        # Minimal echo guest
│   └── eval_js/           # Zero-import ES2023 JS evaluator WASM module for `code.eval`
├── k8s/                   # Hardened Kubernetes starter manifests and deploy guide
├── lib/                   # Elixir/OTP runtime (OxRuntime.*) and Mix tasks
├── scripts/               # Local evaluator build helper (`build_evaluators.sh`)
└── test/                  # ExUnit test suite
```

## License

[MIT](LICENSE) © 2026 Oskar Karlsson
