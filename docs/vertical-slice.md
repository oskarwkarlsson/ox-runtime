# v0 Vertical Slice Plan

The goal of the v0 milestone is **one tiny, real, end-to-end working loop** that validates every architectural claim—before adding clustering, fancy UIs, or extra integrations.

## Prerequisites

Current dev environment status (checked during repo creation):

- `rustc` / `cargo` 1.93.0 — installed (needed for Wasmex NIF compilation & Rust WASM guest builds).
- `brew` (Homebrew) — installed.
- `erlang` / `elixir` / `mix` — **not yet installed**.

Install when ready to begin implementation:

```bash
brew install elixir            # pulls Erlang/OTP as a dependency
rustup target add wasm32-unknown-unknown
elixir --version && erl -eval 'io:format("~s~n", [erlang:system_info(otp_release)]), halt().' -noshell
```

## Milestone 0: Skeleton & Store (No LLM Yet)

- Scaffold Elixir/OTP app (`OxRuntime`) with `wasmex` dependency.
- Implement `OxRuntime.Store` using SQLite (WAL mode) for `agents`, `checkpoints`, `events`, and `timers`.
- Implement `OxRuntime.ArtifactCache` (content-addressed `.wasm` loading & pre-compilation).
- Implement `OxRuntime.Registry` and `OxRuntime.AgentSupervisor`.

## Milestone 1: Pure Step Loop & Safety Limits

- Build a tiny Rust reference guest `guests/echo_agent` implementing `ox-step-v0`:
  - `init`: initializes turn counter.
  - `step`: echoes messages back via `send_message`, supports a `"loop"` command (for fuel-exhaustion testing), and a `"schedule"` command (for durable timer testing).
  - `migrate`: bumps `schema_version` cleanly.
- Verify:
  - Spawn → send message → receive reply.
  - Idle hibernation → wake on next message with preserved counter.
  - Restart runtime process → durable timer fires and agent recovers from checkpoint.
  - Infinite loop message → interrupted cleanly by fuel limit; checkpoint intact; sibling agents unaffected.
  - Live `upgrade()` swaps guest v0.1.0 → v0.2.0 preserving state.

## Milestone 2: Local Transport & Terminal Chat

- Implement `OxRuntime.Transport.UnixSocket` (`~/.ox-runtime/runtime.sock`, NDJSON, mode `0600`).
- Build thin terminal chat CLI (`ox chat <agent_id>`):
  - Subscribe with `since_seq` catch-up.
  - Send `chat.message` (`queue`) and `/steer` (`interrupt`).
  - Handle `/pause`, `/resume`, `/status`, `/quit` (detach without killing).
- Verify: detach CLI, send a timer/message from a second client, re-attach and see missed persisted events.

## Milestone 3: Host-Proxied Streaming LLM Agent

- Add `llm.invoke` capability in `OxRuntime.CapabilityProxy` (OpenAI-compatible / Anthropic streaming adapter; API keys read strictly from host env/config).
- Stream `stream.delta` ephemerally onto `EventBus` while persisting finalized `chat.message` and `usage.recorded`.
- Add `delivery: "interrupt"` cancellation of an in-flight LLM stream.
- Add inline `approval.requested` / `approval.decision` flow for one gated capability (e.g., `http.request`).
- Build `guests/chat_agent` holding bounded conversation state (or delegating history to `kv`).

## Exit Criteria for v0

- Zero `am` / `br` / `ee` / `hc` / Herdr dependencies anywhere in `ox-runtime`.
- One long-lived LLM agent survives idle hibernation and a full runtime restart, chats live with streaming tokens in a terminal, supports mid-turn interrupt, enforces fuel/memory/budget limits, and blocks an unapproved capability inline in chat.
- A second client (e.g., future `ox-swarm` adapter or second terminal) can attach and message the same agent concurrently using the exact same protocol.
