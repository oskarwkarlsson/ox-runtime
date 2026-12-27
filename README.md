# ox-runtime

A minimal, machine-agnostic runtime for **long-lived, sandboxed LLM agents**, built on **Elixir/OTP (BEAM)** for lifecycle, messaging, and fault tolerance, with **WebAssembly (Wasmtime via Wasmex)** as the security and execution boundary.

> **Status:** v0 vertical slice complete (Milestones 0–3): Elixir/OTP core + Wasmex step runner + SQLite WAL store + Unix Domain Socket NDJSON transport + `mix ox.chat` terminal client + host-proxied `llm.invoke` with streaming deltas, mid-turn interrupt, and inline approval gates. **11/11 ExUnit tests passing.**

---

## Thesis

`ox-runtime` does one job well: **run LLM agents fast, safely, and anywhere—and own their entire lifecycle.**

- **Long-lived actors, not one-shot calls:** Every agent has a stable identity, persistent checkpointed state, timers, and a lifecycle spanning `active → idle → hibernated → woken → paused → terminated` across restarts.
- **Step-driven WASM execution:** Agents run as pure-ish `step(state, event) -> {next_state, [effect]}` transitions inside a fuel- and memory-bounded Wasmtime sandbox. BEAM executes effects (LLM calls, timers, HTTP, messages, child spawns) concurrently—zero blocked dirty schedulers, instant snapshot/migration, and deny-by-default security.
- **Messaging-first operator chat:** There is no special REPL side-channel or PTY wrapper. Human operators are just principals sending messages to an agent's mailbox and subscribing to its live event stream (including streamed token deltas and inline approval prompts).
- **Completely untangled from coding-swarm tooling:** Concepts from `ox-swarm` (`am`, `br`/`bv`, `ee`, `cass`, `hc`, Herdr, git worktrees, vendor CLI wrappers) are **deliberately excluded**. Those can plug in *above* `ox-runtime` as optional capability providers or clients.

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

## Planned Repository Layout

```text
ox-runtime/
├── docs/                  # v0 architecture, lifecycle, protocol, WASM ABI specs
├── apps/ (or lib/)        # Elixir/OTP runtime (OxRuntime.*) — added in v0 milestone
├── cli/                   # Thin operator client / terminal chat over UDS/WS
└── guests/                # Reference WASM guest agents (Rust -> wasm32-unknown-unknown / WASI)
```

---

## Local Prerequisites (Before Scaffolding)

The current dev environment has `rustc`/`cargo` (for WASM guest modules and Wasmex NIF compilation) and Homebrew, and still needs Erlang/OTP and Elixir installed before creating the Mix project. See [docs/vertical-slice.md](docs/vertical-slice.md#prerequisites) for setup steps.

## License

MIT
