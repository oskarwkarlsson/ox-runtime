defmodule OxRuntime.LlmProvider.OpenAICompat do
  @moduledoc """
  Shared OpenAI-compatible Chat Completions engine with Server-Sent Events (SSE)
  streaming using Erlang's built-in `:httpc`.

  Used by `OxRuntime.LlmProvider.OpenAI`, `OxRuntime.LlmProvider.LiteLLM`, and
  any custom OpenAI-compatible backend (vLLM, Ollama, OpenRouter, Together, etc.).
  """

  @behaviour OxRuntime.LlmProvider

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

        if stream? do
          do_stream(req, http_opts, model, emit_delta_fn)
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
    Keyword.get(opts, :api_key) ||
      case Keyword.get(opts, :api_key_env) do
        env when is_binary(env) -> System.get_env(env)
        _ -> nil
      end
  end

  defp resolve_base_url(opts) do
    Keyword.get(opts, :base_url) ||
      case Keyword.get(opts, :base_url_env) do
        env when is_binary(env) -> System.get_env(env)
        _ -> nil
      end ||
      Keyword.get(opts, :default_base_url)
  end

  defp resolve_default_model(opts) do
    Keyword.get(opts, :default_model) ||
      case Keyword.get(opts, :model_env) do
        env when is_binary(env) -> System.get_env(env)
        _ -> nil
      end ||
      "gpt-4o-mini"
  end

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
          {:ok, %{"choices" => [%{"message" => %{"content" => text}} | _]} = parsed} ->
            if is_binary(text) and text != "", do: emit_delta_fn.(text)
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
        {:error, {:llm_http_error, status, resp_body}}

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

    cond do
      trimmed == "" or trimmed == "data: [DONE]" or String.starts_with?(trimmed, ":") ->
        acc

      String.starts_with?(trimmed, "data: ") ->
        json = String.trim_leading(trimmed, "data: ")

        case Jason.decode(json) do
          {:ok, parsed} ->
            delta = get_in(parsed, ["choices", Access.at(0), "delta", "content"])
            usage = Map.get(parsed, "usage")
            model = Map.get(parsed, "model") || acc.model

            acc = %{acc | model: model}

            acc =
              if is_binary(delta) and delta != "" do
                emit_delta_fn.(delta)
                %{acc | text_parts: [delta | acc.text_parts]}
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
