defmodule OxRuntime.LlmProvider.Anthropic do
  @moduledoc """
  Native Anthropic Messages API provider with Server-Sent Events (SSE) streaming.

  Host environment variables (never exposed to WASM):
  - `ANTHROPIC_API_KEY` (required)
  - `ANTHROPIC_BASE_URL` (default: `https://api.anthropic.com`)
  - `ANTHROPIC_MODEL` (default: `claude-sonnet-4-20250514`)
  """

  @behaviour OxRuntime.LlmProvider

  @anthropic_version "2023-06-01"
  @default_base_url "https://api.anthropic.com"
  @default_model "claude-sonnet-4-20250514"

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    api_key = Keyword.get(opts, :api_key) || System.get_env("ANTHROPIC_API_KEY")

    if is_nil(api_key) or api_key == "" do
      {:error, :missing_anthropic_api_key}
    else
      base_url =
        Keyword.get(opts, :base_url) ||
          System.get_env("ANTHROPIC_BASE_URL") ||
          @default_base_url

      model =
        case Map.get(input, "model") do
          m when m in [nil, "", "default"] ->
            Keyword.get(opts, :default_model) || System.get_env("ANTHROPIC_MODEL") ||
              @default_model

          m ->
            m
        end

      stream? = Map.get(input, "stream", true)
      {system_prompt, messages} = split_system_messages(Map.get(input, "messages", []))
      url = build_messages_url(base_url) |> String.to_charlist()

      payload =
        %{
          model: model,
          messages: messages,
          max_tokens: Map.get(input, "max_tokens", 1024),
          stream: stream?
        }
        |> maybe_put_system(system_prompt)

      headers = [
        {~c"x-api-key", String.to_charlist(api_key)},
        {~c"anthropic-version", String.to_charlist(@anthropic_version)}
      ]

      http_opts = [
        timeout: Keyword.get(opts, :timeout_ms, 60_000),
        connect_timeout: Keyword.get(opts, :connect_timeout_ms, 10_000)
      ]

      http_opts =
        if String.starts_with?(String.downcase(base_url), "https://") do
          Keyword.put(http_opts, :ssl, ssl_opts())
        else
          http_opts
        end

      req = {url, headers, ~c"application/json", Jason.encode!(payload)}

      if stream? do
        do_stream(req, http_opts, model, emit_delta_fn)
      else
        do_sync(req, http_opts, model, emit_delta_fn)
      end
    end
  end

  defp build_messages_url(base_url) do
    trimmed = String.trim_trailing(base_url, "/")

    cond do
      String.ends_with?(trimmed, "/v1/messages") -> trimmed
      String.ends_with?(trimmed, "/v1") -> trimmed <> "/messages"
      true -> trimmed <> "/v1/messages"
    end
  end

  defp split_system_messages(messages) when is_list(messages) do
    {sys_msgs, conv_msgs} =
      Enum.split_with(messages, fn m -> Map.get(m, "role") == "system" end)

    system_text =
      sys_msgs
      |> Enum.map(&Map.get(&1, "content", ""))
      |> Enum.reject(&(&1 == ""))
      |> Enum.join("\n\n")

    normalized =
      Enum.map(conv_msgs, fn m ->
        %{
          role: Map.get(m, "role", "user"),
          content: Map.get(m, "content", "")
        }
      end)

    {system_text, normalized}
  end

  defp split_system_messages(_), do: {"", []}

  defp maybe_put_system(payload, ""), do: payload
  defp maybe_put_system(payload, sys), do: Map.put(payload, :system, sys)

  defp do_sync(req, http_opts, model, emit_delta_fn) do
    case :httpc.request(:post, req, http_opts, [{:body_format, :binary}]) do
      {:ok, {{_http, status, _reason}, _headers, body}} when status in 200..299 ->
        case Jason.decode(body) do
          {:ok, %{"content" => blocks} = parsed} when is_list(blocks) ->
            text =
              blocks
              |> Enum.filter(&(Map.get(&1, "type") == "text"))
              |> Enum.map_join("", &Map.get(&1, "text", ""))

            if text != "", do: emit_delta_fn.(text)
            usage = Map.get(parsed, "usage", %{})

            {:ok,
             %{
               text: text,
               model: Map.get(parsed, "model", model),
               input_tokens: Map.get(usage, "input_tokens", 0),
               output_tokens: Map.get(usage, "output_tokens", 0)
             }}

          {:ok, other} ->
            {:error, {:unexpected_llm_response, other}}

          {:error, reason} ->
            {:error, {:invalid_llm_json, reason}}
        end

      {:ok, {{_http, status, _reason}, _headers, body}} ->
        {:error, {:llm_http_error, status, body}}

      {:error, reason} ->
        {:error, {:llm_transport_error, reason}}
    end
  end

  defp do_stream(req, http_opts, model, emit_delta_fn) do
    case :httpc.request(:post, req, http_opts, [
           {:sync, false},
           {:stream, :self},
           {:body_format, :binary}
         ]) do
      {:ok, req_id} ->
        acc = %{
          buffer: "",
          text_parts: [],
          model: model,
          input_tokens: 0,
          output_tokens: 0
        }

        consume_sse(req_id, acc, emit_delta_fn)

      {:error, reason} ->
        {:error, {:llm_transport_error, reason}}
    end
  end

  defp consume_sse(req_id, acc, emit_delta_fn) do
    receive do
      {:http, {^req_id, :stream_start, _headers}} ->
        consume_sse(req_id, acc, emit_delta_fn)

      {:http, {^req_id, :stream, chunk}} ->
        {lines, rest} = extract_lines(acc.buffer <> chunk)

        next_acc =
          Enum.reduce(lines, %{acc | buffer: rest}, &process_sse_line(&1, &2, emit_delta_fn))

        consume_sse(req_id, next_acc, emit_delta_fn)

      {:http, {^req_id, :stream_end, _headers}} ->
        final_acc =
          if acc.buffer != "" do
            process_sse_line(acc.buffer, %{acc | buffer: ""}, emit_delta_fn)
          else
            acc
          end

        {:ok,
         %{
           text: final_acc.text_parts |> Enum.reverse() |> IO.iodata_to_binary(),
           model: final_acc.model,
           input_tokens: final_acc.input_tokens,
           output_tokens: final_acc.output_tokens
         }}

      {:http, {^req_id, {{_http, status, _reason}, _headers, body}}} ->
        {:error, {:llm_http_error, status, IO.iodata_to_binary(body)}}

      {:http, {^req_id, {:error, reason}}} ->
        {:error, {:llm_transport_error, reason}}
    after
      65_000 ->
        :httpc.cancel_request(req_id)
        {:error, :llm_stream_timeout}
    end
  end

  @doc false
  def process_sse_line(line, acc, emit_delta_fn) do
    trimmed = String.trim(line)

    if String.starts_with?(trimmed, "data: ") do
      json = String.trim_leading(trimmed, "data: ")

      case Jason.decode(json) do
        {:ok, %{"type" => "message_start", "message" => msg}} ->
          usage = Map.get(msg, "usage", %{})

          %{
            acc
            | model: Map.get(msg, "model") || acc.model,
              input_tokens: Map.get(usage, "input_tokens", acc.input_tokens)
          }

        {:ok,
         %{"type" => "content_block_delta", "delta" => %{"type" => "text_delta", "text" => delta}}}
        when is_binary(delta) and delta != "" ->
          emit_delta_fn.(delta)
          %{acc | text_parts: [delta | acc.text_parts]}

        {:ok, %{"type" => "message_delta", "usage" => usage}} when is_map(usage) ->
          %{acc | output_tokens: Map.get(usage, "output_tokens", acc.output_tokens)}

        _ ->
          acc
      end
    else
      acc
    end
  end

  defp extract_lines(data) do
    parts = String.split(data, "\n")
    {complete, [rest]} = Enum.split(parts, length(parts) - 1)
    {complete, rest}
  end

  defp ssl_opts do
    [
      verify: :verify_peer,
      cacerts: :public_key.cacerts_get(),
      depth: 3,
      customize_hostname_check: [
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      ]
    ]
  end
end
