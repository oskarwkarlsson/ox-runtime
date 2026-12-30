defmodule OxRuntime.LlmProvider.Gemini do
  @moduledoc """
  Google Gemini provider backed by `OxRuntime.LlmProvider.OpenAICompat` via
  Gemini's official OpenAI-compatible Chat Completions endpoint (with full
  SSE streaming, structured `tool_calls`, and `extra_content.google.thought_signature`
  preservation across multi-step tool rounds).

  Registered under both `"gemini"` and `"google"` in `OxRuntime.LlmProvider`.

  Host environment variables (never exposed to WASM):
  - `GEMINI_API_KEY` (or `GOOGLE_API_KEY`, required)
  - `GEMINI_BASE_URL` (default: `https://generativelanguage.googleapis.com/v1beta/openai/chat/completions`)
  - `GEMINI_MODEL` (default: `gemini-2.5-flash`)
  """

  @behaviour OxRuntime.LlmProvider

  alias OxRuntime.LlmProvider.OpenAICompat

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    merged =
      Keyword.merge(
        [
          api_key_env: ["GEMINI_API_KEY", "GOOGLE_API_KEY"],
          require_api_key: true,
          missing_key_error: :missing_gemini_api_key,
          base_url_env: ["GEMINI_BASE_URL", "GOOGLE_BASE_URL"],
          default_base_url:
            "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions",
          model_env: ["GEMINI_MODEL", "GOOGLE_MODEL"],
          fallback_model: "gemini-2.5-flash"
        ],
        opts
      )

    OpenAICompat.stream_complete(input, emit_delta_fn, merged)
  end
end
