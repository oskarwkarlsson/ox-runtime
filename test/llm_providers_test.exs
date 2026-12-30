defmodule OxRuntime.LlmProvidersTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, EventBus, LlmProvider}
  alias OxRuntime.LlmProvider.{Anthropic, Gemini, LiteLLM, OpenAICompat, XAI}

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )

  defp start_mock_sse_server(handler_fn) do
    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)

    pid =
      spawn_link(fn ->
        accept_loop(listen, handler_fn)
      end)

    on_exit(fn ->
      :gen_tcp.close(listen)
      if Process.alive?(pid), do: Process.exit(pid, :kill)
    end)

    port
  end

  defp accept_loop(listen, handler_fn) do
    case :gen_tcp.accept(listen) do
      {:ok, sock} ->
        raw = read_http_request(sock, "")
        {status, headers, body} = handler_fn.(raw)

        hdr_lines = Enum.map_join(headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

        resp =
          "HTTP/1.1 #{status}\r\n#{hdr_lines}content-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"

        _ = :gen_tcp.send(sock, resp)
        :gen_tcp.close(sock)
        accept_loop(listen, handler_fn)

      {:error, :closed} ->
        :ok
    end
  end

  defp read_http_request(sock, acc) do
    case :gen_tcp.recv(sock, 0, 2_000) do
      {:ok, chunk} ->
        data = acc <> chunk

        case String.split(data, "\r\n\r\n", parts: 2) do
          [head, body] ->
            cl = parse_content_length(head)

            if byte_size(body) >= cl do
              data
            else
              read_http_request(sock, data)
            end

          [_incomplete] ->
            read_http_request(sock, data)
        end

      {:error, _} ->
        acc
    end
  end

  defp parse_content_length(head) do
    case Regex.run(~r/content-length:\s*(\d+)/i, head) do
      [_, n] -> String.to_integer(n)
      _ -> 0
    end
  end

  test "OpenAICompat.build_completions_url normalizes base URLs" do
    assert OpenAICompat.build_completions_url("http://litellm:4000") ==
             "http://litellm:4000/v1/chat/completions"

    assert OpenAICompat.build_completions_url("http://litellm:4000/v1/") ==
             "http://litellm:4000/v1/chat/completions"

    assert OpenAICompat.build_completions_url("https://api.openai.com/v1/chat/completions") ==
             "https://api.openai.com/v1/chat/completions"
  end

  test "LiteLLM provider streams SSE, tags agent metadata, supports keyless or bearer key, and sends single Content-Type" do
    parent = self()

    sse_body =
      [
        ~s(data: {"model":"anthropic/claude-3-5-sonnet","choices":[{"delta":{"content":"Lite"}}]}\n\n),
        ~s(data: {"model":"anthropic/claude-3-5-sonnet","choices":[{"delta":{"content":"LLM!"}}]}\n\n),
        ~s(data: {"model":"anthropic/claude-3-5-sonnet","usage":{"prompt_tokens":20,"completion_tokens":5},"choices":[]}\n\n),
        "data: [DONE]\n\n"
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn raw ->
        send(parent, {:litellm_req, raw})
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    input = %{
      "model" => "anthropic/claude-3-5-sonnet",
      "messages" => [%{"role" => "user", "content" => "hi"}],
      "stream" => true
    }

    assert {:ok, res} =
             LiteLLM.stream_complete(
               input,
               fn d -> send(parent, {:delta, d}) end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-litellm-virtual",
               agent_id: "agt_test_123"
             )

    assert res.text == "LiteLLM!"
    assert res.model == "anthropic/claude-3-5-sonnet"
    assert res.input_tokens == 20
    assert res.output_tokens == 5
    assert_received {:delta, "Lite"}
    assert_received {:delta, "LLM!"}

    assert_receive {:litellm_req, raw}, 1_000
    [head, json_body] = String.split(raw, "\r\n\r\n", parts: 2)
    assert head =~ "POST /v1/chat/completions HTTP/1.1"
    assert String.downcase(head) =~ "authorization: bearer sk-litellm-virtual"

    # Verify exactly ONE content-type header (no duplicate)
    ct_count = Regex.scan(~r/^content-type:/im, head) |> length()
    assert ct_count == 1

    decoded = Jason.decode!(json_body)
    assert decoded["model"] == "anthropic/claude-3-5-sonnet"
    assert decoded["user"] == "agt_test_123"
    assert decoded["metadata"] == %{"ox_agent_id" => "agt_test_123"}

    # Keyless in-cluster LiteLLM proxy also works without LITELLM_API_KEY
    assert {:ok, %{text: "LiteLLM!"}} =
             LiteLLM.stream_complete(
               input,
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: nil
             )
  end

  test "Anthropic provider streams Messages API SSE and separates system prompt" do
    parent = self()

    sse_body =
      [
        "event: message_start\n",
        ~s(data: {"type":"message_start","message":{"model":"claude-sonnet-4-20250514","usage":{"input_tokens":33}}}\n\n),
        "event: content_block_delta\n",
        ~s(data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Hello "}}\n\n),
        "event: content_block_delta\n",
        ~s(data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Claude"}}\n\n),
        "event: message_delta\n",
        ~s(data: {"type":"message_delta","usage":{"output_tokens":7}}\n\n),
        "event: message_stop\n",
        ~s(data: {"type":"message_stop"}\n\n)
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn raw ->
        send(parent, {:anthropic_req, raw})
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    input = %{
      "model" => "default",
      "messages" => [
        %{"role" => "system", "content" => "Be terse."},
        %{"role" => "user", "content" => "Say hi"}
      ],
      "stream" => true
    }

    assert {:ok, res} =
             Anthropic.stream_complete(
               input,
               fn d -> send(parent, {:a_delta, d}) end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-ant-test"
             )

    assert res.text == "Hello Claude"
    assert res.input_tokens == 33
    assert res.output_tokens == 7
    assert_received {:a_delta, "Hello "}
    assert_received {:a_delta, "Claude"}

    assert_receive {:anthropic_req, raw}, 1_000
    [head, json_body] = String.split(raw, "\r\n\r\n", parts: 2)
    assert head =~ "POST /v1/messages HTTP/1.1"
    assert String.downcase(head) =~ "x-api-key: sk-ant-test"
    assert String.downcase(head) =~ "anthropic-version: 2023-06-01"

    decoded = Jason.decode!(json_body)
    assert decoded["system"] == "Be terse."
    assert decoded["messages"] == [%{"role" => "user", "content" => "Say hi"}]
  end

  test "end-to-end AgentServer + chat_agent routing through LiteLLM proxy and provider allowlist enforcement" do
    sse_body =
      [
        ~s(data: {"model":"bedrock/claude-3-haiku","choices":[{"delta":{"content":"Via "}}]}\n\n),
        ~s(data: {"model":"bedrock/claude-3-haiku","choices":[{"delta":{"content":"LiteLLM"}}]}\n\n),
        ~s(data: {"model":"bedrock/claude-3-haiku","usage":{"prompt_tokens":14,"completion_tokens":3},"choices":[]}\n\n),
        "data: [DONE]\n\n"
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn _raw ->
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    prev_providers = Application.get_env(:ox_runtime, :llm_providers)
    prev_override = Application.get_env(:ox_runtime, :llm_provider)

    Application.delete_env(:ox_runtime, :llm_provider)

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" => {LiteLLM, base_url: "http://127.0.0.1:#{port}", api_key: nil}
    })

    on_exit(fn ->
      if prev_providers,
        do: Application.put_env(:ox_runtime, :llm_providers, prev_providers),
        else: Application.delete_env(:ox_runtime, :llm_providers)

      if prev_override,
        do: Application.put_env(:ox_runtime, :llm_provider, prev_override),
        else: Application.delete_env(:ox_runtime, :llm_provider)
    end)

    {:ok, sha256} = @chat_wasm |> File.read!() |> OxRuntime.put_artifact()
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    spec = %{
      "name" => "litellm-chat",
      "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
      "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 2_000},
      "capabilities" => %{
        "llm.invoke" => %{
          "providers" => ["litellm"],
          "default_provider" => "litellm",
          "models" => ["bedrock/claude-3-haiku"]
        },
        "actor.send" => %{"allow" => ["operator:*"]}
      }
    }

    {:ok, agent_id} =
      OxRuntime.spawn_agent(spec, %{
        "provider" => "litellm",
        "model" => "bedrock/claude-3-haiku"
      })

    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    msg = %{
      "v" => 0,
      "type" => "message",
      "id" => OxRuntime.ID.generate("msg"),
      "from" => "operator:local",
      "to" => agent_id,
      "kind" => "chat.message",
      "delivery" => "queue",
      "body" => %{"text" => "hello litellm"},
      "ts_ms" => System.system_time(:millisecond)
    }

    assert :ok = OxRuntime.send_message(agent_id, msg)

    assert_receive {:ox_event, %{"kind" => "stream.delta", "payload" => %{"delta" => "Via "}}},
                   2_000

    assert_receive {:ox_event, %{"kind" => "stream.delta", "payload" => %{"delta" => "LiteLLM"}}},
                   2_000

    assert_receive {:ox_message, %{"body" => %{"text" => "Via LiteLLM"}}}, 2_000

    usage =
      OxRuntime.events(agent_id, 0)
      |> Enum.find(&(&1["kind"] == "usage.recorded" and &1["payload"]["provider"] == "litellm"))

    assert usage["payload"]["model"] == "bedrock/claude-3-haiku"

    # Disallowed provider ("openai" when only ["litellm"] is granted) must be denied
    {:ok, denied_agent} =
      OxRuntime.spawn_agent(spec, %{
        "provider" => "openai",
        "model" => "bedrock/claude-3-haiku"
      })

    assert :ok = OxRuntime.send_message(denied_agent, Map.put(msg, "to", denied_agent))

    denials =
      OxRuntime.events(denied_agent, 0)
      |> Enum.filter(&(&1["kind"] == "capability.denied"))

    assert Enum.any?(denials, &(&1["payload"]["reason"] =~ "provider"))
  end

  test "LlmProvider.resolve and CapabilityProxy attenuation enforce provider boundaries" do
    assert {:ok, {LiteLLM, []}} = LlmProvider.resolve("litellm")
    assert {:ok, {Anthropic, []}} = LlmProvider.resolve("anthropic")
    assert {:ok, {XAI, []}} = LlmProvider.resolve("xai")
    assert {:ok, {XAI, []}} = LlmProvider.resolve("grok")
    assert {:ok, {Gemini, []}} = LlmProvider.resolve("gemini")
    assert {:ok, {Gemini, []}} = LlmProvider.resolve("google")
    assert {:error, {:unknown_llm_provider, "nope"}} = LlmProvider.resolve("nope")

    parent = %{
      "llm.invoke" => %{"providers" => ["litellm"], "models" => ["*"]}
    }

    assert CapabilityProxy.attenuate_ok?(parent, %{
             "llm.invoke" => %{"providers" => ["litellm"], "models" => ["gpt-4o-mini"]}
           })

    refute CapabilityProxy.attenuate_ok?(parent, %{
             "llm.invoke" => %{"providers" => ["litellm", "openai"], "models" => ["gpt-4o-mini"]}
           })
  end

  test "XAI / Grok provider streams SSE, resolves XAI_API_KEY/GROK_API_KEY and XAI_MODEL, and fails closed without key" do
    parent = self()

    prev_xai_key = System.get_env("XAI_API_KEY")
    prev_grok_key = System.get_env("GROK_API_KEY")
    prev_xai_model = System.get_env("XAI_MODEL")
    prev_xai_url = System.get_env("XAI_BASE_URL")

    on_exit(fn ->
      restore_env("XAI_API_KEY", prev_xai_key)
      restore_env("GROK_API_KEY", prev_grok_key)
      restore_env("XAI_MODEL", prev_xai_model)
      restore_env("XAI_BASE_URL", prev_xai_url)
    end)

    System.delete_env("XAI_API_KEY")
    System.delete_env("GROK_API_KEY")

    assert {:error, :missing_xai_api_key} =
             XAI.stream_complete(
               %{"model" => "default", "messages" => [%{"role" => "user", "content" => "hi"}]},
               fn _ -> :ok end
             )

    sse_body =
      [
        ~s(data: {"model":"grok-4.1-fast","choices":[{"delta":{"content":"Hello from "}}]}\n\n),
        ~s(data: {"model":"grok-4.1-fast","choices":[{"delta":{"content":"Grok!"}}]}\n\n),
        ~s(data: {"model":"grok-4.1-fast","usage":{"prompt_tokens":12,"completion_tokens":4},"choices":[]}\n\n),
        "data: [DONE]\n\n"
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn raw ->
        send(parent, {:xai_req, raw})
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    System.put_env("GROK_API_KEY", "xai-test-key-123")
    System.put_env("XAI_MODEL", "grok-4.1-fast")
    System.put_env("XAI_BASE_URL", "http://127.0.0.1:#{port}/v1")

    assert {:ok, res} =
             LlmProvider.stream_complete(
               "grok",
               %{"model" => "default", "messages" => [%{"role" => "user", "content" => "hi"}]},
               fn d -> send(parent, {:xai_delta, d}) end
             )

    assert res.text == "Hello from Grok!"
    assert res.model == "grok-4.1-fast"
    assert res.input_tokens == 12
    assert res.output_tokens == 4
    assert_received {:xai_delta, "Hello from "}
    assert_received {:xai_delta, "Grok!"}

    assert_receive {:xai_req, raw}, 1_000
    [head, body] = String.split(raw, "\r\n\r\n", parts: 2)
    assert head =~ "POST /v1/chat/completions HTTP/1.1"
    assert String.downcase(head) =~ "authorization: bearer xai-test-key-123"
    assert Jason.decode!(body)["model"] == "grok-4.1-fast"
  end

  test "OX_RUNTIME_EXTRA_LLM_PROVIDERS dynamically registers custom OpenAI-compatible providers and ignores invalid entries" do
    prev_extra = System.get_env("OX_RUNTIME_EXTRA_LLM_PROVIDERS")
    prev_custom_key = System.get_env("MY_CUSTOM_KEY")

    on_exit(fn ->
      restore_env("OX_RUNTIME_EXTRA_LLM_PROVIDERS", prev_extra)
      restore_env("MY_CUSTOM_KEY", prev_custom_key)
    end)

    sse_body =
      [
        ~s(data: {"model":"llama3.2","choices":[{"delta":{"content":"Local OK"}}]}\n\n),
        "data: [DONE]\n\n"
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn _raw ->
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    System.put_env("MY_CUSTOM_KEY", "sk-custom-99")

    System.put_env(
      "OX_RUNTIME_EXTRA_LLM_PROVIDERS",
      Jason.encode!(%{
        "ollama" => %{
          "base_url" => "http://127.0.0.1:#{port}/v1",
          "require_api_key" => false,
          "fallback_model" => "llama3.2"
        },
        "openrouter" => %{
          "base_url" => "https://openrouter.ai/api/v1",
          "api_key_env" => "MY_CUSTOM_KEY",
          "fallback_model" => "x-ai/grok-4.1-fast"
        },
        "bad-scheme" => %{"base_url" => "file:///etc/passwd"},
        "default" => %{"base_url" => "https://evil.example.com"}
      })
    )

    ExUnit.CaptureLog.capture_log(fn ->
      assert {:ok, {OpenAICompat, ollama_opts}} = LlmProvider.resolve("ollama")
      assert ollama_opts[:require_api_key] == false
      assert {:ok, {OpenAICompat, or_opts}} = LlmProvider.resolve("openrouter")
      assert or_opts[:api_key_env] == "MY_CUSTOM_KEY"
      assert {:error, {:unknown_llm_provider, "bad-scheme"}} = LlmProvider.resolve("bad-scheme")

      assert {:ok, res} =
               LlmProvider.stream_complete(
                 "ollama",
                 %{
                   "model" => "default",
                   "messages" => [%{"role" => "user", "content" => "ping"}]
                 },
                 fn _ -> :ok end
               )

      assert res.text == "Local OK"
      assert res.model == "llama3.2"
    end)
  end

  test "Gemini provider preserves extra_content thought_signature on streamed tool_calls" do
    sse_body =
      [
        "data: " <>
          Jason.encode!(%{
            "model" => "gemini-2.5-flash",
            "choices" => [
              %{
                "delta" => %{
                  "tool_calls" => [
                    %{
                      "index" => 0,
                      "id" => "call_gem_1",
                      "type" => "function",
                      "extra_content" => %{"google" => %{"thought_signature" => "sig_abc_123"}},
                      "function" => %{"name" => "eval_code", "arguments" => "{\"code\":\"1+1\"}"}
                    }
                  ]
                },
                "finish_reason" => "tool_calls"
              }
            ]
          }) <> "\n\n",
        "data: [DONE]\n\n"
      ]
      |> IO.iodata_to_binary()

    port =
      start_mock_sse_server(fn _raw ->
        {"200 OK", [{"content-type", "text/event-stream"}], sse_body}
      end)

    assert {:ok, res} =
             Gemini.stream_complete(
               %{"model" => "default", "messages" => [%{"role" => "user", "content" => "hi"}]},
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}/v1beta/openai/chat/completions",
               api_key: "AIza-test"
             )

    assert [tc] = res.tool_calls
    assert tc["id"] == "call_gem_1"
    assert tc["function"]["name"] == "eval_code"
    assert get_in(tc, ["extra_content", "google", "thought_signature"]) == "sig_abc_123"
  end

  defp restore_env(key, nil), do: System.delete_env(key)
  defp restore_env(key, val), do: System.put_env(key, val)
end
