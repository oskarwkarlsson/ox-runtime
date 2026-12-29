defmodule OxRuntime.LlmProvider.LiteLLM do
  @moduledoc """
  LiteLLM Proxy provider adapter backed by `OxRuntime.LlmProvider.OpenAICompat`.

  Routes `llm.invoke` requests to an in-cluster or hosted LiteLLM proxy, allowing
  a single host proxy to serve OpenAI, Anthropic, Bedrock, Vertex, or local models
  using LiteLLM's model aliases (e.g. `"gpt-4o-mini"`, `"anthropic/claude-3-5-sonnet"`).

  Host environment variables (never exposed to WASM):
  - `LITELLM_BASE_URL` (required, e.g. `http://litellm.default.svc.cluster.local:4000`)
  - `LITELLM_API_KEY` (optional — supports both virtual-key and keyless internal proxies)
  - `LITELLM_MODEL` (default model when guest passes `"default"`, fallback: `"gpt-4o-mini"`)
  """

  @behaviour OxRuntime.LlmProvider

  alias OxRuntime.LlmProvider.OpenAICompat

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    extra_body =
      case Keyword.get(opts, :agent_id) do
        id when is_binary(id) and id != "" ->
          %{metadata: %{ox_agent_id: id}}

        _ ->
          nil
      end

    merged =
      Keyword.merge(
        [
          api_key_env: "LITELLM_API_KEY",
          require_api_key: false,
          base_url_env: "LITELLM_BASE_URL",
          missing_url_error: :missing_litellm_base_url,
          model_env: "LITELLM_MODEL",
          extra_body: extra_body
        ],
        opts
      )

    OpenAICompat.stream_complete(input, emit_delta_fn, merged)
  end
end
