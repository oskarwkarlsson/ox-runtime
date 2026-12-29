defmodule OxRuntime.ToolCallingAndCodeEvalTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, EventBus}
  alias OxRuntime.Egress.CodeEvaluator
  alias OxRuntime.LlmProvider.{Anthropic, LiteLLM, OpenAICompat}

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )
  @eval_js_wasm Path.expand(
                  "../guests/eval_js/target/wasm32-unknown-unknown/release/eval_js.wasm",
                  __DIR__
                )

  defp start_mock_http_server(handler_fn) do
    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)

    pid = spawn_link(fn -> accept_loop(listen, handler_fn) end)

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
            if byte_size(body) >= cl, do: data, else: read_http_request(sock, data)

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

  defp decode_request_body(raw_http) do
    [_head, body] = String.split(raw_http, "\r\n\r\n", parts: 2)
    Jason.decode!(body)
  end

  test "eval_js.wasm has zero WASM imports (pure computation sandbox)" do
    {:ok, wasm} = File.read(@eval_js_wasm)
    {:ok, engine} = Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true})

    {:ok, store} =
      Wasmex.Store.new(
        %Wasmex.StoreLimits{
          memory_size: 64 * 1024 * 1024,
          instances: 1,
          memories: 1,
          tables: 10,
          table_elements: 100_000
        },
        engine
      )

    {:ok, module} = Wasmex.Module.compile(store, wasm)
    assert Wasmex.Module.imports(module) == %{}
  end

  test "CodeEvaluator executes return-style and expression-style JS, captures logs, and enforces limits" do
    grant = %{"allow_runtimes" => ["js"], "max_fuel" => 50_000_000, "max_code_bytes" => 4096}

    # Return-style function body with input + console.log + deterministic clock
    assert {:ok, res} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "js",
                 "code" => """
                 console.log("items:", input.prices.length);
                 const sum = input.prices.reduce((a, b) => a + b, 0);
                 return { sum, with_vat: Math.round(sum * 1.25 * 100) / 100, has_clock: Date.now() > 0 };
                 """,
                 "input" => %{"prices" => [10.0, 20.0]}
               },
               grant
             )

    assert res["status"] == "ok"
    assert res["result"] == %{"sum" => 30, "with_vat" => 37.5, "has_clock" => true}
    assert res["logs"] == ["items: 2"]
    assert is_integer(res["fuel_used"]) and res["fuel_used"] > 0

    # REPL/expression-style snippet without `return`
    assert {:ok, expr_res} =
             CodeEvaluator.execute(
               %{"code" => "const xs = [1, 2, 3, 4, 5]; xs.reduce((a, b) => a + b, 0)"},
               grant
             )

    assert expr_res["result"] == 15

    # Runtime exception preserves logs captured before throw
    assert {:error, err} =
             CodeEvaluator.execute(
               %{"code" => "console.log('step1'); throw new Error('boom');"},
               grant
             )

    assert err["status"] == "error"
    assert err["reason"] =~ "boom"
    assert err["logs"] == ["step1"]

    # Syntax error returns clean error
    assert {:error, syn} = CodeEvaluator.execute(%{"code" => "const x = ;"}, grant)
    assert syn["status"] == "error"
    assert syn["reason"] =~ "SyntaxError"

    # Infinite loop killed deterministically by Wasmtime fuel cap
    assert {:error, loop_err} =
             CodeEvaluator.execute(
               %{"code" => "while (true) {}"},
               Map.put(grant, "max_fuel", 25_000_000)
             )

    assert loop_err["reason"] == "fuel_exhausted"

    # Oversized ArrayBuffer blocked cleanly
    assert {:error, mem_err} =
             CodeEvaluator.execute(
               %{"code" => "new Uint8Array(24 * 1024 * 1024)"},
               Map.put(grant, "max_memory_bytes", 16 * 1024 * 1024)
             )

    assert mem_err["status"] == "error"

    # Disallowed runtime and oversized code denied
    assert {:error, rt_err} =
             CodeEvaluator.execute(%{"runtime" => "python", "code" => "1+1"}, grant)

    assert rt_err["status"] == "denied"

    assert {:error, size_err} =
             CodeEvaluator.execute(
               %{"code" => String.duplicate("a", 5000)},
               Map.put(grant, "max_code_bytes", 100)
             )

    assert size_err["status"] == "denied"
  end

  test "OpenAICompat forwards tools/tool_choice and assembles streamed & sync tool_calls" do
    parent = self()

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        send(parent, {:openai_req, req})

        if req["stream"] do
          sse =
            [
              ~s|data: {"model":"gpt-4o-mini","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"eval_code","arguments":"{\\"code\\":"}}]}}]}|,
              ~s|data: {"model":"gpt-4o-mini","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\\"return 6 * 7;\\"}"}}]}}]}|,
              ~s|data: {"model":"gpt-4o-mini","choices":[{"delta":{},"finish_reason":"tool_calls"}]}|,
              ~s|data: {"model":"gpt-4o-mini","choices":[],"usage":{"prompt_tokens":20,"completion_tokens":15}}|,
              "data: [DONE]"
            ]
            |> Enum.join("\n\n")
            |> Kernel.<>("\n\n")

          {"200 OK", [{"content-type", "text/event-stream"}], sse}
        else
          body =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [
                %{
                  "finish_reason" => "tool_calls",
                  "message" => %{
                    "role" => "assistant",
                    "content" => nil,
                    "tool_calls" => [
                      %{
                        "id" => "call_sync",
                        "type" => "function",
                        "function" => %{
                          "name" => "eval_code",
                          "arguments" => ~s|{"code":"return 1+1;"}|
                        }
                      }
                    ]
                  }
                }
              ],
              "usage" => %{"prompt_tokens" => 10, "completion_tokens" => 8}
            })

          {"200 OK", [{"content-type", "application/json"}], body}
        end
      end)

    tools = [
      %{
        "type" => "function",
        "function" => %{
          "name" => "eval_code",
          "description" => "Run JS",
          "parameters" => %{
            "type" => "object",
            "properties" => %{"code" => %{"type" => "string"}}
          }
        }
      }
    ]

    # Streamed tool_calls assembly
    assert {:ok, streamed} =
             OpenAICompat.stream_complete(
               %{
                 "model" => "gpt-4o-mini",
                 "messages" => [%{"role" => "user", "content" => "6*7?"}],
                 "tools" => tools,
                 "tool_choice" => "auto",
                 "stream" => true
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-test"
             )

    assert_receive {:openai_req, req1}
    assert req1["tools"] == tools
    assert req1["tool_choice"] == "auto"
    assert streamed.finish_reason == "tool_calls"

    assert streamed.tool_calls == [
             %{
               "id" => "call_1",
               "type" => "function",
               "function" => %{
                 "name" => "eval_code",
                 "arguments" => ~s|{"code":"return 6 * 7;"}|
               }
             }
           ]

    # Sync tool_calls parsing
    assert {:ok, synced} =
             OpenAICompat.stream_complete(
               %{
                 "model" => "gpt-4o-mini",
                 "messages" => [%{"role" => "user", "content" => "1+1?"}],
                 "tools" => tools,
                 "stream" => false
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-test"
             )

    assert synced.finish_reason == "tool_calls"
    assert [%{"id" => "call_sync", "function" => %{"name" => "eval_code"}}] = synced.tool_calls
  end

  test "Anthropic transparently translates OpenAI-style tools, tool_calls, and tool_results (SSE & sync)" do
    parent = self()

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        send(parent, {:anthropic_req, req})

        if req["stream"] do
          sse =
            [
              ~s|event: message_start\ndata: {"type":"message_start","message":{"model":"claude-sonnet-4-20250514","usage":{"input_tokens":30}}}|,
              ~s|event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"eval_code","input":{}}}|,
              ~s|event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\\"code\\":"}}|,
              ~s|event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\\"return 9*9;\\"}"}}|,
              ~s|event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":14}}|,
              ~s|event: message_stop\ndata: {"type":"message_stop"}|
            ]
            |> Enum.join("\n\n")
            |> Kernel.<>("\n\n")

          {"200 OK", [{"content-type", "text/event-stream"}], sse}
        else
          body =
            Jason.encode!(%{
              "model" => "claude-sonnet-4-20250514",
              "stop_reason" => "tool_use",
              "content" => [
                %{"type" => "text", "text" => "Computing..."},
                %{
                  "type" => "tool_use",
                  "id" => "toolu_sync",
                  "name" => "eval_code",
                  "input" => %{"code" => "return 2 + 2;"}
                }
              ],
              "usage" => %{"input_tokens" => 12, "output_tokens" => 9}
            })

          {"200 OK", [{"content-type", "application/json"}], body}
        end
      end)

    tools = [
      %{
        "type" => "function",
        "function" => %{
          "name" => "eval_code",
          "description" => "Run JS",
          "parameters" => %{
            "type" => "object",
            "properties" => %{"code" => %{"type" => "string"}}
          }
        }
      }
    ]

    messages = [
      %{"role" => "system", "content" => "Be accurate."},
      %{"role" => "user", "content" => "Compute"},
      %{
        "role" => "assistant",
        "content" => "",
        "tool_calls" => [
          %{
            "id" => "toolu_prev",
            "type" => "function",
            "function" => %{"name" => "eval_code", "arguments" => ~s|{"code":"return 1;"}|}
          }
        ]
      },
      %{"role" => "tool", "tool_call_id" => "toolu_prev", "content" => ~s|{"result":1}|},
      %{"role" => "tool", "tool_call_id" => "toolu_prev2", "content" => ~s|{"result":2}|}
    ]

    assert {:ok, res} =
             Anthropic.stream_complete(
               %{
                 "model" => "claude-sonnet-4-20250514",
                 "messages" => messages,
                 "tools" => tools,
                 "tool_choice" => "required",
                 "stream" => true
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-ant-test"
             )

    assert_receive {:anthropic_req, req}
    assert req["system"] == "Be accurate."
    assert req["tool_choice"] == %{"type" => "any"}

    assert [
             %{
               "name" => "eval_code",
               "description" => "Run JS",
               "input_schema" => %{"type" => "object"}
             }
           ] = req["tools"]

    # Verify assistant tool_calls -> tool_use and consecutive tool messages merged into one user message
    assert [
             %{"role" => "user", "content" => "Compute"},
             %{
               "role" => "assistant",
               "content" => [
                 %{
                   "type" => "tool_use",
                   "id" => "toolu_prev",
                   "name" => "eval_code",
                   "input" => %{"code" => "return 1;"}
                 }
               ]
             },
             %{
               "role" => "user",
               "content" => [
                 %{
                   "type" => "tool_result",
                   "tool_use_id" => "toolu_prev",
                   "content" => ~s|{"result":1}|
                 },
                 %{
                   "type" => "tool_result",
                   "tool_use_id" => "toolu_prev2",
                   "content" => ~s|{"result":2}|
                 }
               ]
             }
           ] = req["messages"]

    # Streamed Anthropic tool_use normalized to unified OpenAI-style tool_calls
    assert res.finish_reason == "tool_calls"

    assert res.tool_calls == [
             %{
               "id" => "toolu_1",
               "type" => "function",
               "function" => %{
                 "name" => "eval_code",
                 "arguments" => ~s|{"code":"return 9*9;"}|
               }
             }
           ]

    # Sync Anthropic response also normalized
    assert {:ok, synced} =
             Anthropic.stream_complete(
               %{
                 "model" => "claude-sonnet-4-20250514",
                 "messages" => [%{"role" => "user", "content" => "2+2"}],
                 "tools" => tools,
                 "stream" => false
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-ant-test"
             )

    assert synced.text == "Computing..."
    assert synced.finish_reason == "tool_calls"

    assert [
             %{
               "id" => "toolu_sync",
               "type" => "function",
               "function" => %{"name" => "eval_code"}
             }
           ] = synced.tool_calls
  end

  test "end-to-end multi-step LLM tool-calling harness executes JS in WASM sandbox to derive final answer" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    parent = self()

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        msgs = req["messages"] || []
        tool_msg = Enum.find(msgs, &(&1["role"] == "tool"))

        if is_nil(tool_msg) do
          # Round 1: Verify tools were advertised and ask the harness to execute JS code!
          send(parent, {:round1_tools, Enum.map(req["tools"] || [], & &1["function"]["name"])})

          code_args =
            Jason.encode!(%{
              "runtime" => "js",
              "code" => """
              const subtotal = input.items.reduce((a, b) => a + b, 0);
              const vat = Math.round(subtotal * input.vat_rate * 100) / 100;
              return { subtotal, vat, total: Math.round((subtotal + vat) * 100) / 100 };
              """,
              "input" => %{"items" => [19.99, 5.5, 4.51], "vat_rate" => 0.25}
            })

          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [
                %{
                  "delta" => %{
                    "tool_calls" => [
                      %{
                        "index" => 0,
                        "id" => "call_vat",
                        "type" => "function",
                        "function" => %{"name" => "eval_code", "arguments" => code_args}
                      }
                    ]
                  }
                }
              ]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}],
              "usage" => %{"prompt_tokens" => 50, "completion_tokens" => 30}
            })

          sse = "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"
          {"200 OK", [{"content-type", "text/event-stream"}], sse}
        else
          # Round 2: Read the real sandboxed JS computation result and stream the final answer!
          tool_result = Jason.decode!(tool_msg["content"])
          send(parent, {:round2_tool_result, tool_result})
          total = get_in(tool_result, ["result", "total"])
          final_text = "Derived total with 25% VAT is #{total}."

          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{"content" => final_text}}]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}],
              "usage" => %{"prompt_tokens" => 80, "completion_tokens" => 12}
            })

          sse = "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"
          {"200 OK", [{"content-type", "text/event-stream"}], sse}
        end
      end)

    prev = Application.get_env(:ox_runtime, :llm_providers)
    prev_default = Application.get_env(:ox_runtime, :llm_provider)

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" => {LiteLLM, [base_url: "http://127.0.0.1:#{port}", api_key: "sk-litellm"]}
    })

    Application.put_env(:ox_runtime, :llm_provider, "litellm")

    on_exit(fn ->
      if prev,
        do: Application.put_env(:ox_runtime, :llm_providers, prev),
        else: Application.delete_env(:ox_runtime, :llm_providers)

      if prev_default,
        do: Application.put_env(:ox_runtime, :llm_provider, prev_default),
        else: Application.delete_env(:ox_runtime, :llm_provider)
    end)

    {:ok, sha256} = OxRuntime.put_artifact(File.read!(@chat_wasm))

    spec = %{
      "name" => "code-harness-agent",
      "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "llm.invoke" => %{
          "providers" => ["litellm"],
          "models" => ["*"],
          "max_tokens_per_call" => 2048
        },
        "code.eval" => %{"allow_runtimes" => ["js"], "max_fuel" => 50_000_000}
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, agent_id} =
      OxRuntime.spawn_agent(spec, %{
        "owner" => "operator:local",
        "provider" => "litellm",
        "model" => "gpt-4o-mini",
        "enable_tools" => true,
        "enabled_tools" => ["eval_code", "kv_get", "kv_put"]
      })

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "Compute total of [19.99, 5.50, 4.51] with 25% VAT"}
             })

    assert_receive {:round1_tools, ["eval_code", "kv_get", "kv_put"]}, 3_000
    assert_receive {:round2_tool_result, tool_result}, 5_000
    assert tool_result["status"] == "ok"
    assert tool_result["result"] == %{"subtotal" => 30, "vat" => 7.5, "total" => 37.5}

    assert_receive {:ox_message,
                    %{
                      "from" => ^agent_id,
                      "body" => %{"text" => "Derived total with 25% VAT is 37.5."}
                    }},
                   5_000
  end

  test "denied tool capability feeds status=denied back to LLM instead of stalling the harness" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        msgs = req["messages"] || []
        tool_msg = Enum.find(msgs, &(&1["role"] == "tool"))

        if is_nil(tool_msg) do
          # LLM tries to invoke aws_request even though the agent manifest did NOT grant aws.request
          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [
                %{
                  "delta" => %{
                    "tool_calls" => [
                      %{
                        "index" => 0,
                        "id" => "call_aws_denied",
                        "type" => "function",
                        "function" => %{
                          "name" => "aws_request",
                          "arguments" => ~s|{"service":"s3","path":"/secret"}|
                        }
                      }
                    ]
                  }
                }
              ]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}]
            })

          {"200 OK", [{"content-type", "text/event-stream"}],
           "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"}
        else
          parsed = Jason.decode!(tool_msg["content"])
          reply = "Recovered from denied tool: status=#{parsed["status"]}"

          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{"content" => reply}}]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}]
            })

          {"200 OK", [{"content-type", "text/event-stream"}],
           "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"}
        end
      end)

    prev = Application.get_env(:ox_runtime, :llm_providers)
    prev_default = Application.get_env(:ox_runtime, :llm_provider)

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" => {LiteLLM, [base_url: "http://127.0.0.1:#{port}", api_key: "sk-litellm"]}
    })

    Application.put_env(:ox_runtime, :llm_provider, "litellm")

    on_exit(fn ->
      if prev,
        do: Application.put_env(:ox_runtime, :llm_providers, prev),
        else: Application.delete_env(:ox_runtime, :llm_providers)

      if prev_default,
        do: Application.put_env(:ox_runtime, :llm_provider, prev_default),
        else: Application.delete_env(:ox_runtime, :llm_provider)
    end)

    {:ok, sha256} = OxRuntime.put_artifact(File.read!(@chat_wasm))

    spec = %{
      "name" => "tool-denial-agent",
      "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "llm.invoke" => %{"providers" => ["litellm"], "models" => ["*"]}
        # NOTE: aws.request is intentionally NOT granted!
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, agent_id} =
      OxRuntime.spawn_agent(spec, %{
        "owner" => "operator:local",
        "provider" => "litellm",
        "enable_tools" => true
      })

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "Try calling AWS"}
             })

    assert_receive {:ox_message,
                    %{
                      "from" => ^agent_id,
                      "body" => %{"text" => "Recovered from denied tool: status=denied"}
                    }},
                   5_000

    denials =
      OxRuntime.events(agent_id, 0)
      |> Enum.filter(
        &(&1["kind"] == "capability.denied" and &1["payload"]["kind"] == "aws.request")
      )

    assert length(denials) == 1
  end

  test "code.eval supports inline approval gates and CapabilityProxy attenuation" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, sha256} = OxRuntime.put_artifact(File.read!(@chat_wasm))

    spec = %{
      "name" => "eval-approval-agent",
      "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "code.eval" => %{"allow_runtimes" => ["js"], "max_fuel" => 50_000_000},
        "approval.required_for" => ["code.eval"]
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, agent_id} = OxRuntime.spawn_agent(spec, %{"owner" => "operator:local"})
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "eval return 6 * 7;"}
             })

    assert_receive {:ox_event,
                    %{"kind" => "approval.requested", "payload" => %{"effect_id" => eff_id}}},
                   2_000

    assert :ok = OxRuntime.resolve_approval(agent_id, eff_id, "allow_once", "operator:local")

    assert_receive {:ox_message, %{"from" => ^agent_id, "body" => %{"text" => "eval ok: 42"}}},
                   5_000

    # Attenuation rules for code.eval
    parent = %{
      "code.eval" => %{
        "allow_runtimes" => ["js"],
        "max_fuel" => 50_000_000,
        "max_memory_bytes" => 33_554_432,
        "max_wall_ms" => 2_000,
        "max_code_bytes" => 16_384
      }
    }

    assert CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{
               "allow_runtimes" => ["js"],
               "max_fuel" => 20_000_000,
               "max_memory_bytes" => 16_777_216,
               "max_wall_ms" => 1_000,
               "max_code_bytes" => 4_096
             }
           })

    refute CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{
               "allow_runtimes" => ["js", "python"],
               "max_fuel" => 20_000_000,
               "max_memory_bytes" => 16_777_216,
               "max_wall_ms" => 1_000,
               "max_code_bytes" => 4_096
             }
           })

    refute CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{
               "allow_runtimes" => ["js"],
               "max_fuel" => 99_000_000,
               "max_memory_bytes" => 16_777_216,
               "max_wall_ms" => 1_000,
               "max_code_bytes" => 4_096
             }
           })

    # Verify AgentServer logs code.eval telemetry (fuel_used, not http_status: nil)
    completed =
      OxRuntime.events(agent_id, 0)
      |> Enum.find(&(&1["kind"] == "effect.completed" and &1["payload"]["kind"] == "code.eval"))

    assert is_integer(completed["payload"]["fuel_used"])
    refute Map.has_key?(completed["payload"], "http_status")
  end

  test "Policy clamps code.eval caps, Anthropic drops tool_choice without tools, and SSE enforces max_stream_bytes" do
    # 1. Policy.clamp_spec/1 clamps code.eval grant ceilings at spawn time
    {:ok, clamped} =
      OxRuntime.Policy.clamp_spec(%{
        "name" => "greedy-eval",
        "capabilities" => %{
          "code.eval" => %{
            "allow_runtimes" => ["js", "cpp"],
            "max_fuel" => 999_999_999_999,
            "max_memory_bytes" => 999_999_999_999,
            "max_compile_fuel" => 999_999_999_999,
            "max_compiled_wasm_bytes" => 999_999_999
          }
        }
      })

    eval_cap = clamped["capabilities"]["code.eval"]
    assert eval_cap["max_fuel"] <= 200_000_000
    assert eval_cap["max_memory_bytes"] <= 134_217_728
    assert eval_cap["max_compile_fuel"] <= 4_000_000_000
    assert eval_cap["max_compiled_wasm_bytes"] <= 4 * 1024 * 1024

    # 2. Anthropic omits tool_choice when tools is absent/empty & enforces max_stream_bytes
    parent = self()

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        send(parent, {:req, req})

        if req["max_tokens"] == 77 do
          big_chunk = "data: " <> String.duplicate("a", 2000) <> "\n\n"
          {"200 OK", [{"content-type", "text/event-stream"}], big_chunk}
        else
          body =
            Jason.encode!(%{
              "model" => "claude-sonnet-4-20250514",
              "stop_reason" => "end_turn",
              "content" => [%{"type" => "text", "text" => "ok"}],
              "usage" => %{"input_tokens" => 1, "output_tokens" => 1}
            })

          {"200 OK", [{"content-type", "application/json"}], body}
        end
      end)

    assert {:ok, _} =
             Anthropic.stream_complete(
               %{
                 "model" => "claude-sonnet-4-20250514",
                 "messages" => [%{"role" => "user", "content" => "hi"}],
                 "tool_choice" => "auto",
                 "stream" => false
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-ant-test"
             )

    assert_receive {:req, ant_req}
    refute Map.has_key?(ant_req, "tool_choice")

    assert {:error, :llm_stream_too_large} =
             OpenAICompat.stream_complete(
               %{
                 "model" => "gpt-4o-mini",
                 "messages" => [%{"role" => "user", "content" => "big"}],
                 "max_tokens" => 77,
                 "stream" => true
               },
               fn _ -> :ok end,
               base_url: "http://127.0.0.1:#{port}",
               api_key: "sk-test",
               max_stream_bytes: 512
             )
  end

  test "chat_agent surfaces llm errors to operator and handles max_tool_rounds cleanly" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)

        if get_in(List.last(req["messages"] || []), ["content"]) == "trigger-error" do
          {"500 Internal Server Error", [{"content-type", "application/json"}],
           ~s|{"error":"upstream down"}|}
        else
          # Always return a tool call so max_tool_rounds=1 terminates with fallback note
          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [
                %{
                  "delta" => %{
                    "tool_calls" => [
                      %{
                        "index" => 0,
                        "id" => "call_loop",
                        "type" => "function",
                        "function" => %{
                          "name" => "eval_code",
                          "arguments" => ~s|{"code":"return 1;"}|
                        }
                      }
                    ]
                  }
                }
              ]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}]
            })

          {"200 OK", [{"content-type", "text/event-stream"}],
           "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"}
        end
      end)

    prev = Application.get_env(:ox_runtime, :llm_providers)
    prev_default = Application.get_env(:ox_runtime, :llm_provider)

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" => {LiteLLM, [base_url: "http://127.0.0.1:#{port}", api_key: "sk-litellm"]}
    })

    Application.put_env(:ox_runtime, :llm_provider, "litellm")

    on_exit(fn ->
      if prev,
        do: Application.put_env(:ox_runtime, :llm_providers, prev),
        else: Application.delete_env(:ox_runtime, :llm_providers)

      if prev_default,
        do: Application.put_env(:ox_runtime, :llm_provider, prev_default),
        else: Application.delete_env(:ox_runtime, :llm_provider)
    end)

    {:ok, sha256} = OxRuntime.put_artifact(File.read!(@chat_wasm))

    spec = %{
      "name" => "chat-edge-agent",
      "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "llm.invoke" => %{"providers" => ["litellm"], "models" => ["*"]},
        "code.eval" => %{"allow_runtimes" => ["js"]}
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, agent_id} =
      OxRuntime.spawn_agent(spec, %{
        "owner" => "operator:local",
        "provider" => "litellm",
        "enable_tools" => true,
        "max_tool_rounds" => 1
      })

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "trigger-error"}
             })

    assert_receive {:ox_message, %{"from" => ^agent_id, "body" => %{"text" => err_reply}}}, 3_000
    assert err_reply =~ "llm error:"

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "loop tools"}
             })

    assert_receive {:ox_message, %{"from" => ^agent_id, "body" => %{"text" => cap_reply}}}, 5_000
    assert cap_reply =~ "Reached max tool rounds (1)"
  end
end
