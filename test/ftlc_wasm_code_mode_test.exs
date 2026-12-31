defmodule OxRuntime.FtlcWasmCodeModeTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, EventBus}
  alias OxRuntime.Egress.{CodeEvaluator, FtlcCompiler}
  alias OxRuntime.LlmProvider.LiteLLM

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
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
            cl =
              case Regex.run(~r/content-length:\s*(\d+)/i, head) do
                [_, n] -> String.to_integer(n)
                _ -> 0
              end

            if byte_size(body) >= cl, do: data, else: read_http_request(sock, data)

          [_incomplete] ->
            read_http_request(sock, data)
        end

      {:error, _} ->
        acc
    end
  end

  defp decode_request_body(raw_http) do
    [_head, body] = String.split(raw_http, "\r\n\r\n", parts: 2)
    Jason.decode!(body)
  end

  test "FtlcCompiler.validate_source rejects host include paths, .incbin, and #embed" do
    assert :ok = FtlcCompiler.validate_source(~s|#include <vector>\nint x = 1;|)
    assert {:error, _} = FtlcCompiler.validate_source(~s|#include "/etc/passwd"|)
    assert {:error, _} = FtlcCompiler.validate_source(~s|#include "../secret.h"|)
    assert {:error, _} = FtlcCompiler.validate_source(~s|asm(".incbin \\"/etc/passwd\\"");|)
    assert {:error, _} = FtlcCompiler.validate_source(~s|#embed "/etc/passwd"|)
  end

  test "double-sandboxed ftlc.wasm compiles and runs C++23 & C23 snippets, full main, cache hits, and diagnostics" do
    grant = %{"allow_runtimes" => ["js", "cpp", "c"]}

    # 1. C++23 snippet with STL + JSON input + stderr logs (cold compile inside ftlc.wasm)
    snippet = """
    std::vector<int> xs = {2, 3, 5, 7, 11};
    int sum = std::accumulate(xs.begin(), xs.end(), 0);
    std::fprintf(stderr, "computed %zu primes\\n", xs.size());
    std::printf("{\\"sum\\":%d,\\"input\\":%s}\\n", sum, input.c_str());
    """

    assert {:ok, cold} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => snippet, "input" => %{"tag" => "cold"}},
               grant
             )

    assert cold["status"] == "ok"
    assert cold["exit_code"] == 0
    assert cold["result"] == %{"sum" => 28, "input" => %{"tag" => "cold"}}
    assert cold["logs"] == ["computed 5 primes"]
    assert is_integer(cold["fuel_used"]) and cold["fuel_used"] > 0

    # 2. Repeat execution with different input hits ArtifactCache (compile_ms == 0)
    assert {:ok, warm} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => snippet, "input" => %{"tag" => "warm"}},
               grant
             )

    assert warm["cache_hit"] == true
    assert warm["compile_ms"] == 0
    assert warm["result"] == %{"sum" => 28, "input" => %{"tag" => "warm"}}

    # 3. Full int main() mode + non-zero exit code reporting
    assert {:ok, main_ok} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "c++",
                 "code" => """
                 #include <cstdio>
                 int main() {
                   std::printf("{\\"mode\\":\\"full_main\\"}\\n");
                   return 0;
                 }
                 """
               },
               grant
             )

    assert main_ok["result"] == %{"mode" => "full_main"}

    assert {:error, main_fail} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" => """
                 #include <cstdio>
                 int main() {
                   std::fprintf(stderr, "bad input\\n");
                   return 7;
                 }
                 """
               },
               grant
             )

    assert main_fail["status"] == "error"
    assert main_fail["exit_code"] == 7
    assert main_fail["logs"] == ["bad input"]

    # 4. C23 runtime
    assert {:ok, c_res} =
             CodeEvaluator.execute(
               %{"runtime" => "c", "code" => ~s|printf("%d\\n", 6 * 7);|},
               grant
             )

    assert c_res["result"] == 42

    # 5. Structured compile diagnostics with remapped line numbers & fixits
    assert {:error, diag} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => "int answer = 42;\nstd::printf(\"%d\", anser);"},
               grant
             )

    assert diag["compile_failed"] == true
    assert diag["reason"] =~ "cell.cpp:2:"
    assert diag["reason"] =~ "answer"
    assert [%{"line" => 2, "severity" => "error", "fixits" => fixits} | _] = diag["diagnostics"]
    assert Enum.all?(fixits, &(not String.contains?(&1["file"] || "", "/work/")))

    # 5b. Missing third-party header (e.g. nlohmann/json.hpp) returns stdlib hint; std::cout works out of the box
    assert {:error, missing_hdr} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" => "#include <nlohmann/json.hpp>\nstd::cout << 1;"
               },
               grant
             )

    assert missing_hdr["compile_failed"] == true
    assert missing_hdr["reason"] =~ "nlohmann/json.hpp"
    assert missing_hdr["reason"] =~ "only standard C/C++23 library headers"

    assert {:ok, cout_res} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => ~s|std::cout << 40 + 2 << "\\n";|},
               grant
             )

    assert cout_res["result"] == 42

    # 6. Uncaught C++ exception captured cleanly
    assert {:error, exc} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => ~s|throw std::runtime_error("boom-cpp");|},
               grant
             )

    assert exc["exit_code"] == 1
    assert exc["reason"] =~ "boom-cpp"

    # 7. Truncated stderr still preserves real exit code (sentinel extracted before truncation)
    assert {:error, trunc_fail} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" => """
                 for (int i = 0; i < 400; ++i) std::fprintf(stderr, "0123456789\\n");
                 return 9;
                 """
               },
               Map.put(grant, "max_output_bytes", 128)
             )

    assert trunc_fail["status"] == "error"
    assert trunc_fail["exit_code"] == 9

    # 8. Direct std::exit(1) bypassing wrapper sentinel fails closed (never silently ok!)
    assert {:error, direct_exit} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => "std::exit(1);"},
               grant
             )

    assert direct_exit["status"] == "error"
    assert direct_exit["reason"] =~ "abnormal_exit"

    # 9. Compiled wasm output cap blocks huge static binaries before loading into ArtifactCache
    assert {:error, huge_wasm} =
             CodeEvaluator.execute(
               %{"runtime" => "cpp", "code" => ~s|std::puts("hi");|},
               Map.put(grant, "max_compiled_wasm_bytes", 1024)
             )

    assert huge_wasm["compile_failed"] == true
    assert huge_wasm["reason"] =~ "max_compiled_wasm_bytes"
  end

  test "double-sandboxed C++23 enforces fuel, memory, filesystem isolation, and compiler template-bomb protection" do
    grant = %{"allow_runtimes" => ["cpp"]}

    # 1. Infinite loop killed deterministically by Wasmtime fuel
    assert {:error, loop_err} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" => "volatile unsigned long long x = 0; while (true) x++;"
               },
               Map.put(grant, "max_fuel", 10_000_000)
             )

    assert loop_err["reason"] == "fuel_exhausted"

    # 2. Memory bomb stopped by Wasmtime StoreLimits
    assert {:error, oom_err} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" =>
                   "std::vector<char> v(64 * 1024 * 1024, 'A'); std::printf(\"%zu\", v.size());"
               },
               Map.put(grant, "max_memory_bytes", 16 * 1024 * 1024)
             )

    assert oom_err["reason"] == "out_of_memory"

    # 3. WASI execution sandbox has zero filesystem access (preopen: [])
    assert {:ok, fs_res} =
             CodeEvaluator.execute(
               %{
                 "runtime" => "cpp",
                 "code" =>
                   ~s|FILE* f = std::fopen("/etc/passwd", "r"); std::printf("%s\\n", f ? "LEAKED" : "BLOCKED");|
               },
               grant
             )

    assert fs_res["result"] == "BLOCKED"

    # 4. Template recursion bomb inside ftlc.wasm is trapped cleanly by Wasmtime without harming BEAM
    bomb = """
    template<int N> struct Bomb { static constexpr int v = Bomb<N-1>::v + Bomb<N-2>::v; };
    template<> struct Bomb<0> { static constexpr int v = 1; };
    template<> struct Bomb<1> { static constexpr int v = 1; };
    int main() { return Bomb<200>::v; }
    """

    assert {:error, bomb_err} =
             CodeEvaluator.execute(%{"runtime" => "cpp", "code" => bomb}, grant)

    assert bomb_err["compile_failed"] == true
    assert bomb_err["reason"] in ["compile_stack_overflow", "compile_fuel_exhausted"]

    # 5. CapabilityProxy attenuation for cpp runtime & compile limits
    parent = %{
      "code.eval" => %{
        "allow_runtimes" => ["js", "cpp"],
        "max_compile_fuel" => 2_000_000_000,
        "max_compile_wall_ms" => 5_000
      }
    }

    assert CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{
               "allow_runtimes" => ["cpp"],
               "max_compile_fuel" => 1_000_000_000,
               "max_compile_wall_ms" => 3_000
             }
           })

    refute CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{
               "allow_runtimes" => ["cpp"],
               "max_compile_fuel" => 3_000_000_000,
               "max_compile_wall_ms" => 3_000
             }
           })

    # Runtime alias normalization ("c++" == "cpp") and default-escalation protection!
    assert CapabilityProxy.attenuate_ok?(parent, %{
             "code.eval" => %{"allow_runtimes" => ["C++"]}
           })

    # Parent relies on default allow_runtimes: ["js"] and max_fuel: 50_000_000
    refute CapabilityProxy.attenuate_ok?(
             %{"code.eval" => %{}},
             %{"code.eval" => %{"allow_runtimes" => ["cpp"]}}
           )

    refute CapabilityProxy.attenuate_ok?(
             %{"code.eval" => %{}},
             %{"code.eval" => %{"allow_runtimes" => ["js"], "max_fuel" => 99_000_000}}
           )

    # Parent http.request relies on default allow_methods: ["GET", "HEAD"]
    refute CapabilityProxy.attenuate_ok?(
             %{"http.request" => %{"allow_hosts" => ["api.example.com"]}},
             %{
               "http.request" => %{
                 "allow_hosts" => ["api.example.com"],
                 "allow_methods" => ["POST"]
               }
             }
           )

    # Parent aws.request allow_actions / allow_targets attenuation
    refute CapabilityProxy.attenuate_ok?(
             %{
               "aws.request" => %{
                 "allow_services" => ["sts"],
                 "allow_regions" => ["us-east-1"],
                 "allow_actions" => ["GetCallerIdentity"]
               }
             },
             %{
               "aws.request" => %{
                 "allow_services" => ["sts"],
                 "allow_regions" => ["us-east-1"],
                 "allow_actions" => ["AssumeRole"]
               }
             }
           )
  end

  test "end-to-end LLM tool-calling harness compiles and runs C++23 in WASM sandbox to derive final answer" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    parent = self()

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        msgs = req["messages"] || []
        tool_msg = Enum.find(msgs, &(&1["role"] == "tool"))

        if is_nil(tool_msg) do
          cpp_args =
            Jason.encode!(%{
              "runtime" => "cpp",
              "code" => """
              int limit = 100;
              std::vector<bool> prime(limit + 1, true);
              prime[0] = prime[1] = false;
              for (int p = 2; p * p <= limit; ++p)
                if (prime[p]) for (int i = p * p; i <= limit; i += p) prime[i] = false;
              int count = 0, sum = 0;
              for (int i = 2; i <= limit; ++i) if (prime[i]) { ++count; sum += i; }
              std::printf("{\\"count\\":%d,\\"sum\\":%d}\\n", count, sum);
              """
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
                        "id" => "call_cpp_sieve",
                        "type" => "function",
                        "function" => %{"name" => "eval_code", "arguments" => cpp_args}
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
              "usage" => %{"prompt_tokens" => 40, "completion_tokens" => 25}
            })

          {"200 OK", [{"content-type", "text/event-stream"}],
           "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"}
        else
          tool_result = Jason.decode!(tool_msg["content"])
          send(parent, {:cpp_tool_result, tool_result})
          count = get_in(tool_result, ["result", "count"])
          sum = get_in(tool_result, ["result", "sum"])
          final_text = "There are #{count} primes <= 100 summing to #{sum}."

          chunk =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{"content" => final_text}}]
            })

          done =
            Jason.encode!(%{
              "model" => "gpt-4o-mini",
              "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}],
              "usage" => %{"prompt_tokens" => 70, "completion_tokens" => 12}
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
      "name" => "cpp-wasm-harness-agent",
      "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "llm.invoke" => %{
          "providers" => ["litellm"],
          "models" => ["*"],
          "max_tokens_per_call" => 2048
        },
        "code.eval" => %{"allow_runtimes" => ["js", "cpp"], "max_fuel" => 50_000_000}
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, agent_id} =
      OxRuntime.spawn_agent(spec, %{
        "owner" => "operator:local",
        "provider" => "litellm",
        "model" => "gpt-4o-mini",
        "enable_tools" => true,
        "enabled_tools" => ["eval_code"]
      })

    assert :ok =
             OxRuntime.send_message(agent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "Count and sum all primes <= 100 using C++23 in WASM"}
             })

    assert_receive {:cpp_tool_result, tool_result}, 10_000
    assert tool_result["status"] == "ok"
    assert tool_result["result"] == %{"count" => 25, "sum" => 1060}

    assert_receive {:ox_message,
                    %{
                      "from" => ^agent_id,
                      "body" => %{"text" => "There are 25 primes <= 100 summing to 1060."}
                    }},
                   5_000
  end
end
