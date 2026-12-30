# Deploying `ox-runtime` on Kubernetes

This starter deployment runs a single hardened `ox-runtime` pod backed by a PersistentVolumeClaim (SQLite WAL + content-addressed `.wasm` artifacts), with **multi-provider LLM support** (`litellm` proxy, `openai`, `anthropic`, `gemini`, `xai`/`grok`, plus dynamic OpenAI-compatible providers via `OX_RUNTIME_EXTRA_LLM_PROVIDERS`) and **Pod IAM (IRSA or EKS Pod Identity)** as the ceiling for AWS access.

## Effective Security Boundary

```text
Effective Agent Permissions  =  Pod IAM Role  ∩  AgentSpec.capabilities
```

- Pure WASM guests have **no** ambient filesystem, sockets, or WASI imports; C/C++ guests compiled by `ftlc.wasm` run with a zero-privilege WASI store (`preopen: []`, `env: %{}`, `max_size: 0` pipes—zero host OS access).
- Host-side `CodeEvaluator` (`code.eval`) runs LLM-generated code with **zero host subprocesses**: ES2023 JavaScript in a zero-import ephemeral Wasmtime sandbox (`/app/priv/evaluators/eval_js.wasm`) and C23/C++23 via **double-sandboxed WASM-compiles-WASM** (`/app/priv/evaluators/ftlc.wasm` compiles snippets inside Wasmtime, then executes the resulting `.wasm` in a zero-filesystem Wasmtime instance)—both pre-built into the image and bounded by fuel, linear memory, wall-time, code-size, and output caps.
- Host-side `HttpClient` enforces `allow_hosts`, `allow_methods`, `allow_path_prefixes`, HTTPS-only, `autoredirect: false`, and an SSRF blocklist covering `169.254.0.0/16` (IMDS/Pod Identity), loopback, and RFC1918 ranges.
- Host-side `AwsClient` signs requests with SigV4 using the pod's IAM role (`OxRuntime.Aws.Credentials`), gated by `allow_services`, `allow_regions`, `allow_methods`, and `allow_path_prefixes`. Credentials never enter WASM memory or return to guests.
- Host-side `S3Client` (`s3.list`, `s3.head`, `s3.get`, opt-in approval-gated `s3.put`) provides ergonomic, prefix-scoped JSON object browsing/reading/writing backed by the pod's IAM role (`allow_prefixes` for read, separate `allow_write_prefixes` for write, XXE-immune XML parsing, UTF-8 text guard hinting `duckdb_query` for Parquet).
- Host-side `DuckDB` (`duckdb.query`) runs read-only analytical SQL against allowlisted Hive-partitioned S3 Parquet prefixes and named views inside an isolated, short-lived DuckDB OS process (`Port`, pod-wide concurrency capped) with `disabled_filesystems = 'LocalFileSystem,HTTPFileSystem,HuggingFaceFileSystem'`, blocked CLI shell/dynamic-SQL functions, pre-bundled `httpfs`/`parquet`/`json` extensions (`/app/priv/duckdb_extensions`, root-owned read-only), prefix-scoped host-injected short-lived Pod IAM STS `CREATE TEMPORARY SECRET` (passed via `0600` temp init file, never in argv/env, reliably cleaned up with `SIGKILL` on timeout/caller-exit), `lock_configuration = true`, and strict memory (`<= 1024MB`)/thread/row/timeout ceilings.
- Host-side 3-layer memory (`memory.*` backed by SQLite FTS5, `kv.list`, and self-only `history.search` bound strictly to the calling `agent_id`) plus durable `timer.schedule` wakeups let long-lived agents persist discovered S3 schemas, search past runs, and wake up proactively across hibernation and restarts.
- LLM API keys (`OPENAI_API_KEY`, `LITELLM_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `XAI_API_KEY`) and proxy URLs (`LITELLM_BASE_URL`, `OX_RUNTIME_EXTRA_LLM_PROVIDERS`) live strictly in the host environment—guests only reference logical provider names (`"litellm"`, `"openai"`, `"anthropic"`, `"gemini"`, `"xai"`, `"grok"`, or custom registered names) and model aliases.

## Using a LiteLLM Proxy Backend

To route LLM calls through a LiteLLM proxy (either in-cluster or external):

1. Set `OX_RUNTIME_LLM_PROVIDER=litellm` (or grant `"providers": ["litellm"]` / `"default_provider": "litellm"` per agent in `AgentSpec.capabilities["llm.invoke"]`).
2. Configure `LITELLM_BASE_URL` (e.g. `http://litellm.default.svc.cluster.local:4000`), `LITELLM_MODEL`, and optional `LITELLM_API_KEY` in `k8s/deployment.yaml`.
3. If LiteLLM runs inside the cluster, uncomment the `app: litellm` egress rule in `k8s/networkpolicy.yaml`.
4. `ox-runtime` automatically tags LiteLLM requests with `user: <agent_id>` and `metadata.ox_agent_id` for per-agent spend and audit tracking.

## Quick Deploy

```bash
# 1. Build and push the container image
docker build -t <registry>/ox-runtime:0.1.0 .
docker push <registry>/ox-runtime:0.1.0

# 2. Create secrets for the authenticated HTTP/WS API gateway + LiteLLM proxy
kubectl create secret generic ox-runtime-secrets \
  --from-literal=OX_RUNTIME_API_TOKEN="$(openssl rand -hex 32)" \
  --from-literal=LITELLM_API_KEY="sk-litellm-..."

# 3. Edit k8s/serviceaccount.yaml (IRSA role ARN or EKS Pod Identity association),
#    k8s/deployment.yaml (image name, LITELLM_BASE_URL, LITELLM_MODEL, AWS_REGION),
#    and uncomment the ingress/LiteLLM rules in k8s/networkpolicy.yaml as needed.

# 4. Apply manifests
kubectl apply -f k8s/serviceaccount.yaml
kubectl apply -f k8s/pvc.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/networkpolicy.yaml

# 5. Verify health probes
kubectl rollout status deployment/ox-runtime
```

## Read-Only Root Filesystem (`RELEASE_*` Env Vars)

The container runs as non-root (`1000:1000`) with `readOnlyRootFilesystem: true`, root-owned (`0:0`) read-only binaries/extensions under `/app`, and a `1Gi` `emptyDir` mounted at `/tmp`. Both `Dockerfile` and `k8s/deployment.yaml` configure:

- `RELEASE_TMP=/tmp` — Mix release runtime config (`config/runtime.exs`) evaluates into `/tmp` instead of `/app/tmp`.
- `RELEASE_DISTRIBUTION=none` — disables Erlang distribution so startup never attempts to write `.erlang.cookie` or bind EPMD.
- `HOME=/tmp` — ensures any tool or library resolving `$HOME` uses a writable directory.
- `ERL_CRASH_DUMP=/dev/null` — prevents Erlang crash dumps from writing sensitive memory snapshots to `/tmp` or `/app`.

If you need `ox_runtime remote` (distributed Erlang), switch `RELEASE_DISTRIBUTION` to `sname` and provide `RELEASE_COOKIE` via a Kubernetes Secret.

## Interacting with the Pod (Authenticated HTTP/WS Gateway & Local UDS)

### 1. Creating & Chatting with Agents from Your Terminal (Remote HTTP/REST + WebSocket `:4000`)

The gateway is **fail-closed**: unless `OX_RUNTIME_API_TOKEN` or `OX_RUNTIME_API_TOKENS` (`{"token":"operator:alice"}`) is configured, every route returns `401 Unauthorized`. Health probes stay isolated on `:8080`. Terminate TLS at your Ingress / Gateway API / service mesh (or use `kubectl port-forward` for local operator access).

Built-in `chat_agent.wasm` is baked into `/app/priv/guests/chat_agent.wasm`, so users can create named agents directly from a preset without uploading `.wasm`:

```bash
kubectl port-forward svc/ox-runtime 4000:4000 &
export OX_RUNTIME_API_URL="http://127.0.0.1:4000"
export OX_RUNTIME_API_TOKEN="<your OX_RUNTIME_API_TOKEN>"

# Interactive create wizard (name, preset, initial prompt) -> opens live WebSocket chat:
mix ox.new

# Or create the Root Architect setup agent directly and chat to design & spawn child agents:
mix ox.new --name architect --preset architect

# Re-attach later by human-friendly name (inside chat: /agents, /switch <name>, /prompt <text>, /approve):
mix ox.chat architect
```

You can also create named agents or upload/compile custom WASM actors directly over REST:

```bash
# High-level named agent creation (no .wasm upload needed):
curl -sS -X POST "$OX_RUNTIME_API_URL/v0/agents" \
  -H "Authorization: Bearer $OX_RUNTIME_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"billing-analyst","preset":"analyst","prompt":"Analyze AWS billing exports using JS/C++23."}'

# Message, inspect, or stream any agent by name or ID:
curl -sS -X POST "$OX_RUNTIME_API_URL/v0/agents/billing-analyst/messages" \
  -H "Authorization: Bearer $OX_RUNTIME_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"text":"Compute 17! using C++23 in WASM"}'

# Or upload a custom WASM guest / compile C++23 ox-step-v0 source via POST /v0/artifacts/compile:
SHA=$(curl -sS -X POST "$OX_RUNTIME_API_URL/v0/artifacts" \
  -H "Authorization: Bearer $OX_RUNTIME_API_TOKEN" \
  -H "Content-Type: application/wasm" \
  --data-binary @guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm \
  | jq -r .sha256)
```

### 2. Local Unix Socket via `kubectl exec`

You can also run the wizard, chat, or inspect agents directly over the pod's local Unix socket (`/data/runtime.sock`, mode `0600`) using `OxRuntime.CLI`:

```bash
# Create a named agent interactively (or with flags) and attach chat:
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["new"])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["chat", "architect"])'

# List agents, inspect events, or upload/spawn custom WASM specs:
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["list"])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["events", "architect", "--since", "0"])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["upload", "/tmp/chat_agent.wasm"])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "--spec", "/tmp/spec.json", "--init", "/tmp/init.json"])'
```

If you have enabled distributed Erlang (`RELEASE_DISTRIBUTION=sname` and `RELEASE_COOKIE`), you can also attach a remote Erlang shell:

```bash
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime remote
```

## Note on EKS Pod Identity / IRSA with `NetworkPolicy`

- **IRSA** fetches tokens from the projected ServiceAccount volume and calls `sts.<region>.amazonaws.com:443` (already allowed by `networkpolicy.yaml`).
- **EKS Pod Identity** calls `http://169.254.170.23:80` from the **BEAM host**—uncomment the `169.254.170.23/32` rule in `networkpolicy.yaml` if you use Pod Identity. WASM guests still cannot reach it because they have zero socket access and `HttpClient` blocks `169.254.0.0/16`.
