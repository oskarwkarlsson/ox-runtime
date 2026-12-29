# WASM Guest Contract & Security Model (v0)

## 1. Why a Step-Driven ABI?

LLM agents spend almost all of their wall-clock time waiting on network I/O (inference, tools, human replies), not running guest CPU instructions.

Running blocking HTTP/LLM calls *inside* a Wasmtime NIF call pins a BEAM scheduler thread and complicates cancellation, hibernation, and replay. Instead, `ox-runtime` uses a **pure step-driven (effect-returning) ABI**:

```text
init(config_bytes)                       -> Result<{ state_bytes, [Effect] }, Error>
step(state_bytes, event_bytes)           -> Result<{ state_bytes, [Effect] }, Error>
migrate(from_version_bytes, state_bytes) -> Result<state_bytes, Error>
```

### Properties We Get for Free

1. **Zero pinned schedulers:** Each `step` executes in microseconds–milliseconds on a dirty CPU scheduler with a strict fuel cap, then immediately releases the host thread.
2. **Total mediation:** Guests never perform I/O directly; they only return declarative `[Effect]` values for `CapabilityProxy` to validate and execute.
3. **True machine agnosticism:** Explicit `state_bytes` makes hibernation to disk, cross-node migration, snapshot/fork, and crash rollback trivial.
4. **Deterministic replay & testing:** Given the same `(state_bytes, event_bytes)`, a well-behaved guest produces the same output—ideal for unit tests and fault debugging.

*(Future ergonomics: thin guest SDKs in Rust, TypeScript/Javy, Go, etc. will wrap this 3-function ABI behind ergonomic async/handler ergonomics. The wire ABI stays tiny and language-neutral.)*

## 2. Encoding & ABI Versioning

- **v0 ABI tag:** `ox-step-v0` (declared in `AgentSpec.artifact.abi`).
- **Linear memory exports:** Guests compiled to `wasm32-unknown-unknown` export:
  - `memory` — standard WASM linear memory
  - `ox_alloc(size: i32) -> i32` / `ox_free(ptr: i32, size: i32)` — host-callable buffer management
  - `ox_init(ptr: i32, len: i32) -> i64`
  - `ox_step(state_ptr: i32, state_len: i32, event_ptr: i32, event_len: i32) -> i64`
  - `ox_migrate(ver_ptr: i32, ver_len: i32, state_ptr: i32, state_len: i32) -> i64`
  - Return values pack `(out_ptr << 32) | out_len` as an `i64`; the host copies bytes, calls `ox_free`, and decodes `{"ok": ...}` or `{"err": "..."}`.
- **Payload encoding:** UTF-8 JSON bytes in v0 for maximal inspectability and trivial tooling across languages. The ABI is designed so MessagePack or WIT/Component Model canonical ABI can be introduced as `ox-step-v1` later without changing actor lifecycle semantics.
- **No ambient WASI I/O in v0:** Do not grant `wasi:filesystem`, `wasi:sockets`, or `wasi:http` directly to guests. Time (`ts_ms`), randomness if needed (`seed`), and all external effects flow explicitly through the host envelope.

### Ephemeral Code Sandbox (`code.eval`)

When an LLM harness needs to execute dynamically generated code to compute, transform, or derive results, it emits a `code.eval` effect rather than touching the host OS. `OxRuntime.Egress.CodeEvaluator` supports two fully sandboxed execution engines with **zero host subprocesses**:

1. **ES2023 JavaScript (`runtime: "js"` — zero-import `ox_eval` ABI):**
   - Exports: `memory`, `ox_alloc`, `ox_free`, `ox_eval(ptr, len) -> i64`; Imports: **`%{}` (zero imports)**
   - Built-in evaluator: `guests/eval_js` (`boa_engine 0.22` + deterministic `FixedClock` + custom `getrandom`), baked into `/app/priv/evaluators/eval_js.wasm`
2. **Double-Sandboxed C23 / C++23 Code Mode (`runtime: "cpp"` / `"c"` — WASM compiles WASM):**
   - **Sandbox 1 (Compiler):** Self-hosted `ftlc.wasm` (built from `rysana-os/ftlc` `wasm32-wasi`, baked into `/app/priv/evaluators/ftlc.wasm`) compiles C23/C++23 snippets into standalone `cell.wasm` modules *inside Wasmtime* (~65–95 ms cold, 0 ms on `ArtifactCache` hit). Its only WASI preopen is an ephemeral empty `/work` dir containing the snippet, with `env: %{}`, Wasmtime fuel/memory caps, structured JSON diagnostics remapped to line 1, and pre-validation blocking host `#include` paths, `.incbin`, and `#embed`.
   - **Sandbox 2 (Execution):** The freshly compiled `cell.wasm` runs inside a second Wasmtime WASI instance with **`preopen: []` (zero filesystem)**, **`env: %{}`**, in-memory stdio pipes, fuel cap, and `StoreLimits` memory cap.

Guardrails across all runtimes: `allow_runtimes` (default `["js"]`), `max_fuel`, `max_memory_bytes`, `max_wall_ms`, `max_output_bytes`, `max_code_bytes`, `max_compile_fuel`, `max_compile_wall_ms`, plus inline `approval.required_for: ["code.eval"]` and child attenuation.

## 3. Resource Limits (Per-Step & Per-Agent)

Enforced by Wasmex / Wasmtime and `CapabilityProxy`:

| Limit | Enforced By | On Violation |
| --- | --- | --- |
| `max_memory_bytes` | Wasmtime linear memory cap | Step fails cleanly (`step.faulted`); VM unaffected |
| `max_fuel_per_step` | Wasmtime fuel metering | Deterministic trap even on infinite loops (`while true {}`) |
| `max_step_wall_ms` | Wasmtime epoch interruption | Clean interruption backstop |
| `max_in_flight_effects` | `AgentServer` | Excess effects rejected / paused |
| `max_state_bytes` | `AgentServer` before checkpoint | Step rejected; prevents runaway state growth |
| `budget_usd` / token caps | `CapabilityProxy` | LLM calls blocked; `budget.exceeded` emitted |

## 4. Capability Model (Deny-by-Default)

An agent starts with **zero** capabilities. Every effect kind it can execute must be explicitly listed in `AgentSpec.capabilities`.

### Attenuation Rule for Child Agents (`actor.spawn` & `wasm.compile`)

When an agent emits `actor.spawn` (if granted), the host enforces:

```text
child.capabilities  ⊆  parent.capabilities
child.limits        ≤  parent.limits
child.spawn_depth   ≤  max_depth  (leaf children cannot hold actor.spawn)
spawned_children    <  max_children (tracked durably across hibernation)
```

A child can never escalate privileges, gain new HTTP hosts, increase its memory cap, exceed spawn depth/fanout ceilings, or bypass its parent's approval gates.

Agents granted `wasm.compile` can also compile C23/C++23 `ox-step-v0` guest modules inside sandboxed `ftlc.wasm` (verified for required exports and zero/WASI-only imports before persisting into `ArtifactCache`), then spawn them via `actor.spawn` with attenuated capabilities. C/C++ guests compiled by `ftlc.wasm` run with a zero-privilege WASI store (`preopen: []`, `env: %{}`, isolated empty pipes).

### Secret-Free Guest Execution

- LLM provider API keys, bearer tokens, and HTTP credentials live **strictly in the host** (`CapabilityProxy`).
- Guests reference logical aliases (e.g., `"model": "default"` or `"model": "fast"`), never raw provider secrets.
- Even if a guest artifact is compromised or untrusted, it cannot read or leak host credentials via memory or logs.

### Inline Approval Gates

Any capability listed in `approval.required_for` pauses execution of that specific effect, emits `approval.requested` to the agent's event stream (visible immediately in the operator's terminal chat), and only executes once a matching `approval.decision` arrives from an authorized principal (`operator:*`).

## 5. Honest Security Boundary: Prompt Injection

WASM guarantees **mechanical isolation**—an agent cannot execute syscalls, read local files, allocate unbounded RAM, or reach hosts it was not granted.

WASM does **not** prevent a prompt-injected agent from *misusing a capability it legitimately holds* (for example, forwarding sensitive conversation text through an allowed `http.request` or `send_message` call).

Mitigations layered in the BEAM host:

1. **Least-privilege manifests:** Don't grant `http.request` or broad `actor.send` targets unless needed.
2. **Host-side egress allowlists & redaction:** Validate domains, paths, and payload policies inside `CapabilityProxy` before executing effects.
3. **Human-in-the-loop approval gates:** Require `approval.decision` for high-impact or egress effects.
4. **Full audit log:** Every effect request, approval, and denial is appended to the agent's `seq`-indexed event log.

## 6. Verification Checklist for Reference Guests

- Returning malformed JSON or unknown effect kind → step faulted, checkpoint untouched.
- Infinite loop → interrupted by fuel metering within budget; other actors unaffected.
- Attempting ungranted `http.request` → `capability.denied` event emitted; no network call made.
- Attempting `actor.spawn` with broader caps than parent → rejected by attenuation check.
- Returning valid `llm.invoke` → host executes streaming call, forwards `stream.delta`, returns `effect.result` to next `step`.
