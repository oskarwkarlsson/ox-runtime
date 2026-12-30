defmodule OxRuntime.LlmProvider.XAI do
  @moduledoc """
  xAI Grok provider backed by `OxRuntime.LlmProvider.OpenAICompat`.

  Registered under both `"xai"` and `"grok"` in `OxRuntime.LlmProvider`.

  Host environment variables (never exposed to WASM):
  - `XAI_API_KEY` (or `GROK_API_KEY`, required)
  - `XAI_BASE_URL` (or `GROK_BASE_URL`, default: `https://api.x.ai/v1`)
  - `XAI_MODEL` (or `GROK_MODEL`, default: `grok-3-mini`)
  """

  @behaviour OxRuntime.LlmProvider

  alias OxRuntime.LlmProvider.OpenAICompat

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    merged =
      Keyword.merge(
        [
          api_key_env: ["XAI_API_KEY", "GROK_API_KEY"],
          require_api_key: true,
          missing_key_error: :missing_xai_api_key,
          base_url_env: ["XAI_BASE_URL", "GROK_BASE_URL"],
          default_base_url: "https://api.x.ai/v1",
          model_env: ["XAI_MODEL", "GROK_MODEL"],
          fallback_model: "grok-3-mini"
        ],
        opts
      )

    OpenAICompat.stream_complete(input, emit_delta_fn, merged)
  end
end
