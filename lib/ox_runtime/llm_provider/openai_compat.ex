defmodule OxRuntime.LlmProvider.OpenAICompat do
  @moduledoc """
  Shared OpenAI-compatible Chat Completions engine with Server-Sent Events (SSE)
  streaming and unified structured tool calling using Erlang's built-in `:httpc`.

  Used by `OxRuntime.LlmProvider.OpenAI`, `OxRuntime.LlmProvider.LiteLLM`, and
  any custom OpenAI-compatible backend (vLLM, Ollama, OpenRouter, Together, etc.).
  """

  @behaviour OxRuntime.LlmProvider

  @default_max_stream_bytes 4 * 1024 * 1024

  @impl true
  def stream_complete(input, emit_delta_fn, opts \\ []) do
    api_key = resolve_api_key(opts)
    require_api_key? = Keyword.get(opts, :require_api_key, true)
    missing_error = Keyword.get(opts, :missing_key_error, :missing_llm_api_key)

    if require_api_key? and (is_nil(api_key) or api_key == "") do
      {:error, missing_error}
    else
      base_url = resolve_base_url(opts)

      if is_nil(base_url) or base_url == "" do
        {:error, Keyword.get(opts, :missing_url_error, :missing_llm_base_url)}
      else
        default_model = resolve_default_model(opts)

        model =
          case Map.get(input, "model") do
            m when m in [nil, "", "default"] -> default_model
            m -> m
          end

        stream? = Map.get(input, "stream", true)
        url = build_completions_url(base_url) |> String.to_charlist()

        payload =
          %{
            model: model,
            messages: Map.get(input, "messages", []),
            max_tokens: Map.get(input, "max_tokens", 1024),
            stream: stream?
          }
          |> maybe_put_tools(Map.get(input, "tools"))
          |> maybe_put_tool_choice(Map.get(input, "tool_choice"))
          |> maybe_put_stream_options(stream?, Keyword.get(opts, :include_usage, true))
          |> maybe_put_user(Keyword.get(opts, :agent_id))
          |> maybe_put_extra_body(Keyword.get(opts, :extra_body))

        headers =
          []
          |> maybe_put_bearer(api_key)
          |> Kernel.++(normalize_extra_headers(Keyword.get(opts, :extra_headers, [])))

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
  end

  @doc false
  def build_completions_url(base_url) when is_binary(base_url) do
    trimmed = String.trim_trailing(base_url, "/")

    cond do
      String.ends_with?(trimmed, "/chat/completions") -> trimmed
      String.ends_with?(trimmed, "/v1") -> trimmed <> "/chat/completions"
      true -> trimmed <> "/v1/chat/completions"
    end
  end

  defp resolve_api_key(opts) do
    non_empty_string(Keyword.get(opts, :api_key)) ||
      first_env_value(Keyword.get(opts, :api_key_env))
  end

  defp resolve_base_url(opts) do
    non_empty_string(Keyword.get(opts, :base_url)) ||
      first_env_value(Keyword.get(opts, :base_url_env)) ||
      non_empty_string(Keyword.get(opts, :default_base_url))
  end

  defp resolve_default_model(opts) do
    non_empty_string(Keyword.get(opts, :default_model)) ||
      first_env_value(Keyword.get(opts, :model_env)) ||
      non_empty_string(Keyword.get(opts, :fallback_model)) ||
      "gpt-4o-mini"
  end

  defp first_env_value(env) when is_binary(env), do: non_empty_string(System.get_env(env))

  defp first_env_value(envs) when is_list(envs) do
    Enum.find_value(envs, fn
      env when is_binary(env) -> non_empty_string(System.get_env(env))
      _ -> nil
    end)
  end

  defp first_env_value(_), do: nil

  defp non_empty_string(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty_string(_), do: nil

  defp maybe_put_tools(payload, tools) when is_list(tools) and tools != [],
    do: Map.put(payload, :tools, tools)

  defp maybe_put_tools(payload, _), do: payload

  defp maybe_put_tool_choice(payload, choice) when not is_nil(choice),
    do: Map.put(payload, :tool_choice, choice)

  defp maybe_put_tool_choice(payload, _), do: payload

  defp maybe_put_stream_options(payload, true, true),
    do: Map.put(payload, :stream_options, %{include_usage: true})

  defp maybe_put_stream_options(payload, _, _), do: payload

  defp maybe_put_user(payload, agent_id) when is_binary(agent_id) and agent_id != "",
    do: Map.put(payload, :user, agent_id)

  defp maybe_put_user(payload, _), do: payload

  defp maybe_put_extra_body(payload, extra) when is_map(extra), do: Map.merge(payload, extra)
  defp maybe_put_extra_body(payload, _), do: payload

  defp maybe_put_bearer(headers, key) when is_binary(key) and key != "" do
    headers ++ [{~c"authorization", String.to_charlist("Bearer #{key}")}]
  end

  defp maybe_put_bearer(headers, _), do: headers

  defp normalize_extra_headers(extra) when is_list(extra) do
    Enum.map(extra, fn {k, v} ->
      {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))}
    end)
  end

  defp normalize_extra_headers(_), do: []

  defp do_sync(req, http_opts, model, emit_delta_fn) do
    case :httpc.request(:post, req, http_opts, [{:body_format, :binary}]) do
      {:ok, {{_http, status, _reason}, _resp_headers, resp_body}} when status in 200..299 ->
        case Jason.decode(resp_body) do
          {:ok, %{"choices" => [%{"message" => msg} = choice | _]} = parsed} ->
            text = Map.get(msg, "content") || ""
            tool_calls = normalize_sync_tool_calls(Map.get(msg, "tool_calls"))
            finish_reason = Map.get(choice, "finish_reason")
            if is_binary(text) and text != "", do: emit_delta_fn.(text)
            usage = Map.get(parsed, "usage", %{})

            {:ok,
             %{
               text: text,
               tool_calls: tool_calls,
               finish_reason: finish_reason,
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
        {:error, {:llm_http_error, status, resp_body}}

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
          tool_calls: %{},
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
           tool_calls: finalize_stream_tool_calls(Map.get(final_acc, :tool_calls, %{})),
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

    cond do
      trimmed == "" or trimmed == "data: [DONE]" or String.starts_with?(trimmed, ":") ->
        acc

      String.starts_with?(trimmed, "data: ") ->
        json = String.trim_leading(trimmed, "data: ")

        case Jason.decode(json) do
          {:ok, parsed} ->
            choice = get_in(parsed, ["choices", Access.at(0)]) || %{}
            delta = Map.get(choice, "delta") || %{}
            text_delta = Map.get(delta, "content")
            tc_deltas = Map.get(delta, "tool_calls")
            finish_reason = Map.get(choice, "finish_reason")
            usage = Map.get(parsed, "usage")
            model = Map.get(parsed, "model") || acc.model

            acc = %{acc | model: model}

            acc =
              if is_binary(finish_reason) do
                Map.put(acc, :finish_reason, finish_reason)
              else
                acc
              end

            acc =
              if is_binary(text_delta) and text_delta != "" do
                emit_delta_fn.(text_delta)
                %{acc | text_parts: [text_delta | acc.text_parts]}
              else
                acc
              end

            acc =
              if is_list(tc_deltas) and tc_deltas != [] do
                existing = Map.get(acc, :tool_calls, %{})
                Map.put(acc, :tool_calls, merge_tool_call_deltas(existing, tc_deltas))
              else
                acc
              end

            if is_map(usage) do
              %{
                acc
                | input_tokens: Map.get(usage, "prompt_tokens", acc.input_tokens),
                  output_tokens: Map.get(usage, "completion_tokens", acc.output_tokens)
              }
            else
              acc
            end

          {:error, _} ->
            acc
        end

      true ->
        acc
    end
  end

  defp merge_tool_call_deltas(acc_map, deltas) do
    Enum.reduce(deltas, acc_map, fn tc, acc ->
      idx = Map.get(tc, "index", map_size(acc))

      cur =
        Map.get(acc, idx, %{
          id: nil,
          type: "function",
          name: "",
          args_parts: [],
          extra: %{}
        })

      func = Map.get(tc, "function") || %{}
      id = Map.get(tc, "id") || cur.id
      type = Map.get(tc, "type") || cur.type
      delta_extra = Map.drop(tc, ["index", "id", "type", "function"])
      extra = deep_merge_maps(cur.extra, delta_extra)

      name =
        case Map.get(func, "name") do
          n when is_binary(n) and n != "" -> cur.name <> n
          _ -> cur.name
        end

      args_parts =
        case Map.get(func, "arguments") do
          a when is_binary(a) and a != "" -> [a | cur.args_parts]
          _ -> cur.args_parts
        end

      Map.put(acc, idx, %{id: id, type: type, name: name, args_parts: args_parts, extra: extra})
    end)
  end

  defp finalize_stream_tool_calls(tc_map) when is_map(tc_map) do
    tc_map
    |> Enum.sort_by(fn {idx, _} -> idx end)
    |> Enum.map(fn {idx, tc} ->
      args = tc.args_parts |> Enum.reverse() |> IO.iodata_to_binary()

      base = %{
        "id" => tc.id || "call_#{idx}",
        "type" => tc.type || "function",
        "function" => %{
          "name" => tc.name,
          "arguments" => if(args == "", do: "{}", else: args)
        }
      }

      Map.merge(Map.get(tc, :extra, %{}), base)
    end)
  end

  defp normalize_sync_tool_calls(list) when is_list(list) do
    Enum.with_index(list)
    |> Enum.map(fn {tc, idx} ->
      func = Map.get(tc, "function") || %{}
      extra = Map.drop(tc, ["id", "type", "function"])

      base = %{
        "id" => Map.get(tc, "id") || "call_#{idx}",
        "type" => Map.get(tc, "type") || "function",
        "function" => %{
          "name" => Map.get(func, "name", ""),
          "arguments" => Map.get(func, "arguments", "{}")
        }
      }

      Map.merge(extra, base)
    end)
  end

  defp normalize_sync_tool_calls(_), do: []

  defp deep_merge_maps(left, right) when is_map(left) and is_map(right) do
    Map.merge(left, right, fn
      _k, v1, v2 when is_map(v1) and is_map(v2) -> deep_merge_maps(v1, v2)
      _k, _v1, v2 -> v2
    end)
  end

  defp deep_merge_maps(_left, right), do: right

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
