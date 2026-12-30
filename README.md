<p align="center">
  <img src="assets/header.png" alt="ox-runtime — BEAM / OTP + WASM Sandbox for Long-Lived LLM Actors" width="100%" />
</p>

# ox-runtime

A minimal, machine-agnostic runtime for **long-lived, sandboxed LLM agents**, built on **Elixir/OTP (BEAM)** for lifecycle, messaging, and fault tolerance, with **WebAssembly (Wasmtime via Wasmex)** as the security and execution boundary.

> **Status:** v0.1 Kubernetes pod-ready core: Elixir/OTP runtime + Wasmtime memory/fuel sandbox + SQLite WAL store + 3-layer agent memory (automatic compaction + SQLite FTS5 `memory.*` + self-only `history.search` + durable `timer.schedule` wakeups) + hardened read-only DuckDB analytical SQL over Hive-partitioned S3 Parquet (`duckdb.query`) + prebuilt prefix-scoped S3 toolset (`s3.list` / `s3.head` / `s3.get` / approval-gated `s3.put`) + authenticated HTTP/REST & WebSocket gateway (`/v0/...`) + built-in **Root Architect** agent & safe capability presets (`mix ox.new` / `mix ox.chat` over local UDS or remote `ws://`/`wss://`) + SSRF-safe allowlisted `http.request` + Pod IAM SigV4 `aws.request` + multi-provider SSE streaming `llm.invoke` (`LiteLLM` proxy, `OpenAI`, `Anthropic`, `Gemini`, `xAI`/`Grok`, plus dynamic `OX_RUNTIME_EXTRA_LLM_PROVIDERS`) with unified structured tool calling + ephemeral WASM code sandbox (`code.eval`: zero-import ES2023 JS + double-sandboxed `ftlc.wasm` C23/C++23-to-WASM Code Mode) + agent-compiled WASM actors (`wasm.compile` + attenuated `actor.spawn`) + `Dockerfile` & `k8s/` starter manifests. **87/87 ExUnit tests passing.**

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
