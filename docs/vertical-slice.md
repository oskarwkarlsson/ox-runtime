# v0 Vertical Slice Plan

The goal of the v0 milestone is **one tiny, real, end-to-end working loop** that validates every architectural claim—before adding clustering, fancy UIs, or extra integrations.

## Prerequisites

Current dev environment status:

- `rustc` / `cargo` 1.93.0 + `wasm32-unknown-unknown` target — installed.
- Erlang/OTP 29 + Elixir 1.20.5 (via Homebrew) — installed.

Install on a fresh machine:

```bash
brew install elixir            # pulls Erlang/OTP as a dependency
rustup target add wasm32-unknown-unknown
elixir --version && erl -eval 'io:format("~s~n", [erlang:system_info(otp_release)]), halt().' -noshell
```

## Milestone 0: Skeleton & Store (Complete)

- Scaffold Elixir/OTP app (`OxRuntime`) with `wasmex` (`~> 0.18`), `exqlite` (`~> 0.44`), and `jason` (`~> 1.4`).
- Implement `OxRuntime.Store` using SQLite (WAL mode) for `agents`, `checkpoints`, `events`, `timers`, and `kv`.
- Implement `OxRuntime.ArtifactCache` (content-addressed `.wasm` storage & cache).
- Implement `OxRuntime.Registry`, `OxRuntime.EventBus`, `OxRuntime.TimerWheel`, `OxRuntime.CapabilityProxy`, and `OxRuntime.AgentSupervisor`.

## Milestone 1: Pure Step Loop & Safety Limits (Complete)

- Build Rust reference guest `guests/echo_agent` implementing `ox-step-v0` (`init`, `step`, `migrate`).
- Verify via `mix test` (`test/ox_runtime_test.exs`, 7/7 passing):
  - Spawn → send message → receive reply & replay events.
  - Idle hibernation → wake on next message with preserved counter.
  - Durable timer survives hibernation & `TimerWheel.reload()` wakes agent on fire.
  - Infinite loop interrupted cleanly by Wasmtime fuel limit; checkpoint intact; agent remains responsive.
  - WASM `unreachable` trap caught cleanly; fresh runner rebuilt from last good checkpoint.
  - Deny-by-default capability enforcement (`http.request`) and child attenuation check (`actor.spawn`).
  - Live `upgrade()` runs `migrate()` preserving identity and state.

## Milestone 2: Local Transport & Terminal Chat (Complete)

- Implemented `OxRuntime.Transport.UnixSocket` + `Connection` (`~/.ox-runtime/runtime.sock`, NDJSON, mode `0600`, `:raw` chunk line buffering for arbitrarily large `.wasm` uploads).
- Implemented `OxRuntime.Transport.Client` and thin terminal chat task `mix ox.chat <agent_id>`:
  - `subscribe` with `since_seq` catch-up + `subscribe_address` for direct replies.
  - Send `chat.message` (`queue`) and `/steer <text>` (`interrupt`).
  - Inline `/approve <eff_id>`, `/deny <eff_id>`, `/pause`, `/resume`, `/hibernate`, `/status`, `/quit` (detach without killing).
- Verified via `test/transport_test.exs`: concurrent clients, detach/re-attach replay with zero missed persisted events, and `0600` socket mode.

## Milestone 3: Host-Proxied Streaming LLM Agent (Complete)

- Added `OxRuntime.LlmProvider` behaviour + `OxRuntime.LlmProvider.OpenAI` adapter (built-in `:httpc`; keys strictly from host env).
- Async supervised `llm.invoke` tasks emitting ephemeral (`persisted: false`) `stream.delta` / `stream.end` events onto `EventBus` and feeding finalized `effect.result` back into `step/2`.
- Real `delivery: "interrupt"` cancellation of in-flight LLM tasks emitting `effect.cancelled`.
- Real inline `approval.requested` / `approval.decision` (`allow_once`, `allow_session`, `deny`) gating for sensitive capabilities.
- Built Rust reference guest `guests/chat_agent` (`chat_agent.wasm`, 118 KB) with bounded conversation history.
- Verified via `test/llm_and_approval_test.exs` (11/11 total tests passing).

## Exit Criteria for v0

- Zero `am` / `br` / `ee` / `hc` / Herdr dependencies anywhere in `ox-runtime`.
- One long-lived LLM agent survives idle hibernation and a full runtime restart, chats live with streaming tokens in a terminal, supports mid-turn interrupt, enforces fuel/memory/budget limits, and blocks an unapproved capability inline in chat.
- A second client (e.g., future `ox-swarm` adapter or second terminal) can attach and message the same agent concurrently using the exact same protocol.
