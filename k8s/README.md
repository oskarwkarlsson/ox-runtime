# Deploying `ox-runtime` on Kubernetes

This starter deployment runs a single hardened `ox-runtime` pod backed by a PersistentVolumeClaim (SQLite WAL + content-addressed `.wasm` artifacts), with **multi-provider LLM support** (`openai`, `litellm` proxy, `anthropic`) and **Pod IAM (IRSA or EKS Pod Identity)** as the ceiling for AWS access.

## Effective Security Boundary

```text
Effective Agent Permissions  =  Pod IAM Role  ∩  AgentSpec.capabilities
```

- Pure WASM guests have **no** ambient filesystem, sockets, or WASI imports; C/C++ guests compiled by `ftlc.wasm` run with a zero-privilege WASI store (`preopen: []`, `env: %{}`, `max_size: 0` pipes—zero host OS access).
- Host-side `CodeEvaluator` (`code.eval`) runs LLM-generated code with **zero host subprocesses**: ES2023 JavaScript in a zero-import ephemeral Wasmtime sandbox (`/app/priv/evaluators/eval_js.wasm`) and C23/C++23 via **double-sandboxed WASM-compiles-WASM** (`/app/priv/evaluators/ftlc.wasm` compiles snippets inside Wasmtime, then executes the resulting `.wasm` in a zero-filesystem Wasmtime instance)—both pre-built into the image and bounded by fuel, linear memory, wall-time, code-size, and output caps.
- Host-side `HttpClient` enforces `allow_hosts`, `allow_methods`, `allow_path_prefixes`, HTTPS-only, `autoredirect: false`, and an SSRF blocklist covering `169.254.0.0/16` (IMDS/Pod Identity), loopback, and RFC1918 ranges.
- Host-side `AwsClient` signs requests with SigV4 using the pod's IAM role (`OxRuntime.Aws.Credentials`), gated by `allow_services`, `allow_regions`, `allow_methods`, and `allow_path_prefixes`. Credentials never enter WASM memory or return to guests.
- LLM API keys (`OPENAI_API_KEY`, `LITELLM_API_KEY`, `ANTHROPIC_API_KEY`) and proxy URLs (`LITELLM_BASE_URL`) live strictly in the host environment—guests only reference logical provider names (`"litellm"`, `"openai"`, `"anthropic"`) and model aliases.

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

The container runs as non-root (`1000:1000`) with `readOnlyRootFilesystem: true` and an `emptyDir` mounted at `/tmp`. Both `Dockerfile` and `k8s/deployment.yaml` configure:

- `RELEASE_TMP=/tmp` — Mix release runtime config (`config/runtime.exs`) evaluates into `/tmp` instead of `/app/tmp`.
- `RELEASE_DISTRIBUTION=none` — disables Erlang distribution so startup never attempts to write `.erlang.cookie` or bind EPMD.
- `HOME=/tmp` — ensures any tool or library resolving `$HOME` uses a writable directory.

If you need `ox_runtime remote` (distributed Erlang), switch `RELEASE_DISTRIBUTION` to `sname` and provide `RELEASE_COOKIE` via a Kubernetes Secret.

## Interacting with the Pod (Authenticated HTTP/WS Gateway & Local UDS)

### 1. Authenticated HTTP/REST + WebSocket Gateway (`:4000`, `/v0/...`)

The gateway is **fail-closed**: unless `OX_RUNTIME_API_TOKEN` or `OX_RUNTIME_API_TOKENS` (`{"token":"operator:alice"}`) is configured, every route returns `401 Unauthorized`. Health probes stay isolated on `:8080`. Terminate TLS at your Ingress / Gateway API / service mesh (or use `kubectl port-forward` for local operator access):

```bash
kubectl port-forward svc/ox-runtime 4000:4000 &
export OX_TOKEN="<your OX_RUNTIME_API_TOKEN>"

# Upload a WASM guest (or compile C++23 ox-step-v0 source directly via POST /v0/artifacts/compile!)
SHA=$(curl -sS -X POST http://127.0.0.1:4000/v0/artifacts \
  -H "Authorization: Bearer $OX_TOKEN" \
  -H "Content-Type: application/wasm" \
  --data-binary @guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm \
  | jq -r .sha256)

# Spawn an agent (capabilities are clamped by host Policy)
AGENT=$(curl -sS -X POST http://127.0.0.1:4000/v0/agents \
  -H "Authorization: Bearer $OX_TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"spec\":{\"name\":\"analyst\",\"artifact\":{\"sha256\":\"$SHA\",\"abi\":\"ox-step-v0\",\"version\":\"0.1.0\"},\"capabilities\":{\"actor.send\":{\"allow\":[\"operator:*\"]},\"llm.invoke\":{\"providers\":[\"litellm\"],\"models\":[\"*\"]},\"code.eval\":{\"allow_runtimes\":[\"js\",\"cpp\"]}}},\"init\":{\"owner\":\"operator:api\",\"provider\":\"litellm\",\"enable_tools\":true}}" \
  | jq -r .agent_id)

# Stream live events + send chat/approvals over WebSocket (Authorization: Bearer or Sec-WebSocket-Protocol: ox-v0, bearer.<token>)
#   ws://127.0.0.1:4000/v0/agents/$AGENT/ws?since_seq=0
# Or send via REST:
curl -sS -X POST "http://127.0.0.1:4000/v0/agents/$AGENT/messages" \
  -H "Authorization: Bearer $OX_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"text":"Compute 17! using C++23 in WASM"}'
```

### 2. Local Unix Socket via `kubectl exec`

You can also interact directly over the pod's local Unix socket (`/data/runtime.sock`, mode `0600`) using `OxRuntime.CLI`:

```bash
# List agents
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["list"])'

# Upload a WASM guest and spawn it with a full capabilities spec + init config
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["upload", "/tmp/chat_agent.wasm"])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "--spec", "/tmp/spec.json", "--init", "/tmp/init.json"])'

# Attach interactive messaging-first terminal chat (or inspect durable events)
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["chat", "agt_..."])'
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["events", "agt_...", "--since", "0"])'
```

If you have enabled distributed Erlang (`RELEASE_DISTRIBUTION=sname` and `RELEASE_COOKIE`), you can also attach a remote Erlang shell:

```bash
kubectl exec -it deploy/ox-runtime -- /app/bin/ox_runtime remote
```

## Note on EKS Pod Identity / IRSA with `NetworkPolicy`

- **IRSA** fetches tokens from the projected ServiceAccount volume and calls `sts.<region>.amazonaws.com:443` (already allowed by `networkpolicy.yaml`).
- **EKS Pod Identity** calls `http://169.254.170.23:80` from the **BEAM host**—uncomment the `169.254.170.23/32` rule in `networkpolicy.yaml` if you use Pod Identity. WASM guests still cannot reach it because they have zero socket access and `HttpClient` blocks `169.254.0.0/16`.
