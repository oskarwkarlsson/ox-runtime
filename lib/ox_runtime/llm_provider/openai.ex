defmodule OxRuntime.LlmProvider.OpenAI do
  @moduledoc """
  Minimal OpenAI-compatible Chat Completions adapter using Erlang's built-in `:httpc`.

  Reads `OPENAI_API_KEY` (required) and optional `OPENAI_BASE_URL` / `OPENAI_MODEL`
  strictly from the host environment—credentials never enter WASM memory.
  """

  @behaviour OxRuntime.LlmProvider

  @impl true
  def stream_complete(input, emit_delta_fn, _opts \\ []) do
    api_key = System.get_env("OPENAI_API_KEY")

    if is_nil(api_key) or api_key == "" do
      {:error, :missing_openai_api_key}
    else
      base_url =
        System.get_env("OPENAI_BASE_URL") || "https://api.openai.com/v1"

      model =
        case Map.get(input, "model") do
          m when m in [nil, "", "default"] -> System.get_env("OPENAI_MODEL") || "gpt-4o-mini"
          m -> m
        end

      url = String.to_charlist(String.trim_trailing(base_url, "/") <> "/chat/completions")

      body =
        Jason.encode!(%{
          model: model,
          messages: Map.get(input, "messages", []),
          max_tokens: Map.get(input, "max_tokens", 1024),
          stream: false
        })

      headers = [
        {~c"authorization", String.to_charlist("Bearer #{api_key}")},
        {~c"content-type", ~c"application/json"}
      ]

      http_opts = [timeout: 60_000, connect_timeout: 10_000]

      case :httpc.request(:post, {url, headers, ~c"application/json", body}, http_opts, []) do
        {:ok, {{_http, status, _reason}, _resp_headers, resp_body}} when status in 200..299 ->
          case Jason.decode(IO.iodata_to_binary(resp_body)) do
            {:ok, %{"choices" => [%{"message" => %{"content" => text}} | _]} = parsed} ->
              if is_binary(text) and text != "" do
                emit_delta_fn.(text)
              end

              usage = Map.get(parsed, "usage", %{})

              {:ok,
               %{
                 text: text || "",
                 model: Map.get(parsed, "model", model),
                 input_tokens: Map.get(usage, "prompt_tokens", 0),
                 output_tokens: Map.get(usage, "completion_tokens", 0)
               }}

            {:ok, other} ->
              {:error, {:unexpected_llm_response, other}}

            {:error, reason} ->
              {:error, {:invalid_llm_json, reason}}
          end

        {:ok, {{_http, status, _reason}, _resp_headers, resp_body}} ->
          {:error, {:llm_http_error, status, IO.iodata_to_binary(resp_body)}}

        {:error, reason} ->
          {:error, {:llm_transport_error, reason}}
      end
    end
  end
end
