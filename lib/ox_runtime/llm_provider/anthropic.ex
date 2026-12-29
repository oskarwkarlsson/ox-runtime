defmodule OxRuntime.LlmProvider.Anthropic do
  @moduledoc """
  Native Anthropic Messages API provider with Server-Sent Events (SSE) streaming
  and transparent bidirectional translation of unified OpenAI-style `tools` / `tool_calls`.

  Host environment variables (never exposed to WASM):
  - `ANTHROPIC_API_KEY` (required)
  - `ANTHROPIC_BASE_URL` (default: `https://api.anthropic.com`)
  - `ANTHROPIC_MODEL` (default: `claude-sonnet-4-20250514`)
  """

  @behaviour OxRuntime.LlmProvider

  @anthropic_version "2023-06-01"
  @default_base_url "https://api.anthropic.com"
  @default_model "claude-sonnet-4-20250514"
  @default_max_stream_bytes 4 * 1024 * 1024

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
      {system_prompt, messages} = translate_messages(Map.get(input, "messages", []))
      url = build_messages_url(base_url) |> String.to_charlist()

      payload =
        %{
          model: model,
          messages: messages,
          max_tokens: Map.get(input, "max_tokens", 1024),
          stream: stream?
        }
        |> maybe_put_system(system_prompt)
        |> maybe_put_tools(Map.get(input, "tools"))
        |> maybe_put_tool_choice(Map.get(input, "tool_choice"))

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

      max_stream_bytes = Keyword.get(opts, :max_stream_bytes, @default_max_stream_bytes)

      if stream? do
        do_stream(req, http_opts, model, emit_delta_fn, max_stream_bytes)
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

  defp translate_messages(messages) when is_list(messages) do
    {sys_msgs, conv_msgs} =
      Enum.split_with(messages, fn m -> Map.get(m, "role") == "system" end)

    system_text =
      sys_msgs
      |> Enum.map(&Map.get(&1, "content", ""))
      |> Enum.reject(&(&1 == ""))
      |> Enum.join("\n\n")

    translated =
      conv_msgs
      |> Enum.reduce([], fn m, acc ->
        case Map.get(m, "role") do
          "tool" ->
            block = %{
              type: "tool_result",
              tool_use_id: Map.get(m, "tool_call_id", ""),
              content: to_string(Map.get(m, "content", ""))
            }

            # Merge consecutive tool results into a single user message for Anthropic.
            case acc do
              [%{role: "user", content: blocks} | rest] when is_list(blocks) ->
                [%{role: "user", content: blocks ++ [block]} | rest]

              _ ->
                [%{role: "user", content: [block]} | acc]
            end

          "assistant" ->
            tool_calls = Map.get(m, "tool_calls")

            if is_list(tool_calls) and tool_calls != [] do
              text_blocks =
                case Map.get(m, "content") do
                  t when is_binary(t) and t != "" -> [%{type: "text", text: t}]
                  _ -> []
                end

              tc_blocks =
                Enum.map(tool_calls, fn tc ->
                  func = Map.get(tc, "function") || %{}
                  raw_args = Map.get(func, "arguments", "{}")

                  parsed_input =
                    case raw_args do
                      a when is_map(a) ->
                        a

                      a when is_binary(a) ->
                        case Jason.decode(a) do
                          {:ok, map} when is_map(map) -> map
                          _ -> %{}
                        end

                      _ ->
                        %{}
                    end

                  %{
                    type: "tool_use",
                    id: Map.get(tc, "id", ""),
                    name: Map.get(func, "name", ""),
                    input: parsed_input
                  }
                end)

              [%{role: "assistant", content: text_blocks ++ tc_blocks} | acc]
            else
              [%{role: "assistant", content: Map.get(m, "content", "")} | acc]
            end

          role ->
            [%{role: role || "user", content: Map.get(m, "content", "")} | acc]
        end
      end)
      |> Enum.reverse()

    {system_text, translated}
  end

  defp translate_messages(_), do: {"", []}

  defp maybe_put_system(payload, ""), do: payload
  defp maybe_put_system(payload, sys), do: Map.put(payload, :system, sys)

  defp maybe_put_tools(payload, tools) when is_list(tools) and tools != [] do
    translated =
      Enum.map(tools, fn
        %{"type" => "function", "function" => f} ->
          %{
            name: Map.get(f, "name", ""),
            description: Map.get(f, "description", ""),
            input_schema: Map.get(f, "parameters") || %{type: "object", properties: %{}}
          }

        other ->
          other
      end)

    Map.put(payload, :tools, translated)
  end

  defp maybe_put_tools(payload, _), do: payload

  defp maybe_put_tool_choice(%{tools: _} = payload, "auto"),
    do: Map.put(payload, :tool_choice, %{type: "auto"})

  defp maybe_put_tool_choice(%{tools: _} = payload, "required"),
    do: Map.put(payload, :tool_choice, %{type: "any"})

  defp maybe_put_tool_choice(%{tools: _} = payload, "none"),
    do: Map.put(payload, :tool_choice, %{type: "none"})

  defp maybe_put_tool_choice(
         %{tools: _} = payload,
         %{"type" => "function", "function" => %{"name" => name}}
       ) do
    Map.put(payload, :tool_choice, %{type: "tool", name: name})
  end

  defp maybe_put_tool_choice(payload, _), do: payload

  defp do_sync(req, http_opts, model, emit_delta_fn) do
    case :httpc.request(:post, req, http_opts, [{:body_format, :binary}]) do
      {:ok, {{_http, status, _reason}, _headers, body}} when status in 200..299 ->
        case Jason.decode(body) do
          {:ok, %{"content" => blocks} = parsed} when is_list(blocks) ->
            text =
              blocks
              |> Enum.filter(&(Map.get(&1, "type") == "text"))
              |> Enum.map_join("", &Map.get(&1, "text", ""))

            tool_calls =
              blocks
              |> Enum.filter(&(Map.get(&1, "type") == "tool_use"))
              |> Enum.map(fn b ->
                %{
                  "id" => Map.get(b, "id", ""),
                  "type" => "function",
                  "function" => %{
                    "name" => Map.get(b, "name", ""),
                    "arguments" => Jason.encode!(Map.get(b, "input", %{}))
                  }
                }
              end)

            if text != "", do: emit_delta_fn.(text)
            usage = Map.get(parsed, "usage", %{})

            {:ok,
             %{
               text: text,
               tool_calls: tool_calls,
               finish_reason: normalize_stop_reason(Map.get(parsed, "stop_reason")),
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

  defp do_stream(req, http_opts, model, emit_delta_fn, max_stream_bytes) do
    case :httpc.request(:post, req, http_opts, [
           {:sync, false},
           {:stream, :self},
           {:body_format, :binary}
         ]) do
      {:ok, req_id} ->
        acc = %{
          buffer: "",
          bytes_read: 0,
          max_stream_bytes: max_stream_bytes,
          text_parts: [],
          tool_blocks: %{},
          finish_reason: nil,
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
        total = acc.bytes_read + byte_size(chunk)

        if total > acc.max_stream_bytes do
          :httpc.cancel_request(req_id)
          {:error, :llm_stream_too_large}
        else
          {lines, rest} = extract_lines(acc.buffer <> chunk)

          next_acc =
            Enum.reduce(
              lines,
              %{acc | buffer: rest, bytes_read: total},
              &process_sse_line(&1, &2, emit_delta_fn)
            )

          consume_sse(req_id, next_acc, emit_delta_fn)
        end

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
           tool_calls: finalize_tool_blocks(Map.get(final_acc, :tool_blocks, %{})),
           finish_reason: Map.get(final_acc, :finish_reason),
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
         %{
           "type" => "content_block_start",
           "index" => idx,
           "content_block" => %{"type" => "tool_use", "id" => id, "name" => name}
         }} ->
          blocks =
            Map.get(acc, :tool_blocks, %{})
            |> Map.put(idx, %{id: id, name: name, args_parts: []})

          Map.put(acc, :tool_blocks, blocks)

        {:ok,
         %{
           "type" => "content_block_delta",
           "delta" => %{"type" => "text_delta", "text" => delta}
         }}
        when is_binary(delta) and delta != "" ->
          emit_delta_fn.(delta)
          %{acc | text_parts: [delta | acc.text_parts]}

        {:ok,
         %{
           "type" => "content_block_delta",
           "index" => idx,
           "delta" => %{"type" => "input_json_delta", "partial_json" => frag}
         }}
        when is_binary(frag) ->
          blocks = Map.get(acc, :tool_blocks, %{})

          case Map.get(blocks, idx) do
            nil ->
              acc

            block ->
              updated = %{block | args_parts: [frag | block.args_parts]}
              Map.put(acc, :tool_blocks, Map.put(blocks, idx, updated))
          end

        {:ok, %{"type" => "message_delta"} = parsed} ->
          usage = Map.get(parsed, "usage")
          stop_reason = get_in(parsed, ["delta", "stop_reason"])

          acc =
            if is_binary(stop_reason) do
              Map.put(acc, :finish_reason, normalize_stop_reason(stop_reason))
            else
              acc
            end

          if is_map(usage) do
            %{acc | output_tokens: Map.get(usage, "output_tokens", acc.output_tokens)}
          else
            acc
          end

        _ ->
          acc
      end
    else
      acc
    end
  end

  defp finalize_tool_blocks(blocks) when is_map(blocks) do
    blocks
    |> Enum.sort_by(fn {idx, _} -> idx end)
    |> Enum.map(fn {_idx, b} ->
      args = b.args_parts |> Enum.reverse() |> IO.iodata_to_binary()

      %{
        "id" => b.id,
        "type" => "function",
        "function" => %{
          "name" => b.name,
          "arguments" => if(args == "", do: "{}", else: args)
        }
      }
    end)
  end

  defp normalize_stop_reason("tool_use"), do: "tool_calls"
  defp normalize_stop_reason("end_turn"), do: "stop"
  defp normalize_stop_reason("max_tokens"), do: "length"
  defp normalize_stop_reason(other), do: other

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
