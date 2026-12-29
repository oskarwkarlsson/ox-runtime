defmodule OxRuntime.LlmProvider.OpenAI do
  @moduledoc """
  OpenAI Chat Completions provider backed by `OxRuntime.LlmProvider.OpenAICompat`.

  Host environment variables (never exposed to WASM):
  - `OPENAI_API_KEY` (required)
  - `OPENAI_BASE_URL` (default: `https://api.openai.com/v1`)
  - `OPENAI_MODEL` (default: `gpt-4o-mini`)
  """

  @behaviour OxRuntime.LlmProvider

  alias OxRuntime.LlmProvider.OpenAICompat

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    merged =
      Keyword.merge(
        [
          api_key_env: "OPENAI_API_KEY",
          require_api_key: true,
          missing_key_error: :missing_openai_api_key,
          base_url_env: "OPENAI_BASE_URL",
          default_base_url: "https://api.openai.com/v1",
          model_env: "OPENAI_MODEL"
        ],
        opts
      )

    OpenAICompat.stream_complete(input, emit_delta_fn, merged)
  end

  @doc false
  defdelegate process_sse_line(line, acc, emit_delta_fn), to: OpenAICompat
end
