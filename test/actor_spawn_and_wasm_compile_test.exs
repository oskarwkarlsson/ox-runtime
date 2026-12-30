defmodule OxRuntime.ActorSpawnAndWasmCompileTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, EventBus}
  alias OxRuntime.Egress.FtlcCompiler
  alias OxRuntime.Gateway.Server
  alias OxRuntime.LlmProvider.LiteLLM

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )
  @echo_wasm Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )

  @cpp_child_agent_src """
  #include <cstdint>
  #include <cstdlib>
  #include <cstring>
  #include <string>

  static int64_t pack_str(const std::string& s) {
      char* p = static_cast<char*>(std::malloc(s.size()));
      if (!p) return 0;
      std::memcpy(p, s.data(), s.size());
      uint64_t u = (static_cast<uint64_t>(reinterpret_cast<uintptr_t>(p)) << 32)
                   | static_cast<uint64_t>(s.size());
      return static_cast<int64_t>(u);
  }

  static int extract_turn(const std::string& s) {
      auto pos = s.find("\\"turn\\":");
      if (pos == std::string::npos) return 0;
      return std::atoi(s.c_str() + pos + 7);
  }

  extern "C" __attribute__((export_name("ox_alloc"))) int32_t ox_alloc(int32_t n) {
      return n > 0 ? static_cast<int32_t>(reinterpret_cast<uintptr_t>(std::malloc(static_cast<size_t>(n)))) : 0;
  }

  extern "C" __attribute__((export_name("ox_free"))) void ox_free(int32_t ptr, int32_t) {
      if (ptr) std::free(reinterpret_cast<void*>(static_cast<uintptr_t>(ptr)));
  }

  extern "C" __attribute__((export_name("ox_init"))) int64_t ox_init(int32_t, int32_t) {
      return pack_str("{\\"ok\\":{\\"state\\":{\\"turn\\":0},\\"effects\\":[]}}");
  }

  extern "C" __attribute__((export_name("ox_step"))) int64_t ox_step(int32_t s_ptr, int32_t s_len, int32_t, int32_t) {
      std::string st(reinterpret_cast<const char*>(static_cast<uintptr_t>(s_ptr)), static_cast<size_t>(s_len));
      int next_turn = extract_turn(st) + 1;
      std::string out = "{\\"ok\\":{\\"state\\":{\\"turn\\":" + std::to_string(next_turn) +
          "},\\"effects\\":[{\\"effect_id\\":\\"eff_cpp_" + std::to_string(next_turn) +
          "\\",\\"kind\\":\\"send_message\\",\\"input\\":{\\"to\\":\\"operator:local\\",\\"kind\\":\\"chat.message\\",\\"body\\":{\\"text\\":\\"cpp-actor turn " +
          std::to_string(next_turn) + "\\"}}}]}}";
      return pack_str(out);
  }

  extern "C" __attribute__((export_name("ox_migrate"))) int64_t ox_migrate(int32_t, int32_t, int32_t s_ptr, int32_t s_len) {
      std::string st(reinterpret_cast<const char*>(static_cast<uintptr_t>(s_ptr)), static_cast<size_t>(s_len));
      return pack_str("{\\"ok\\":{\\"state\\":" + st + "}}");
  }
  """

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

  test "FtlcCompiler.compile_agent compiles C++23 ox-step-v0 actor, validates ABI, and runs across hibernation" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    # 1. Missing required ox-step-v0 exports is rejected before registering in ArtifactCache
    assert {:error, bad} =
             FtlcCompiler.compile_agent(%{
               "runtime" => "cpp",
               "code" => "int main() { return 0; }"
             })

    assert bad["compile_failed"] == true
    assert bad["reason"] =~ "missing required ox-step-v0 exports"

    # 2. Valid C++23 ox-step-v0 guest compiles inside ftlc.wasm and runs as a long-lived BEAM actor!
    assert {:ok, built} =
             FtlcCompiler.compile_agent(%{"runtime" => "cpp", "code" => @cpp_child_agent_src})

    assert byte_size(built["sha256"]) == 64
    assert built["abi"] == "ox-step-v0"

    spec = %{
      "name" => "cpp-compiled-actor",
      "artifact" => %{"sha256" => built["sha256"], "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}},
      "limits" => %{"max_memory_bytes" => 33_554_432, "max_fuel_per_step" => 20_000_000}
    }

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)

    msg = %{
      "v" => 0,
      "type" => "message",
      "from" => "operator:local",
      "to" => agent_id,
      "kind" => "chat.message",
      "body" => %{"text" => "ping 1"}
    }

    assert :ok = OxRuntime.send_message(agent_id, msg)

    assert_receive {:ox_message,
                    %{"from" => ^agent_id, "body" => %{"text" => "cpp-actor turn 1"}}},
                   3_000

    # Hibernate & wake: state persists across hibernation!
    assert :ok = OxRuntime.hibernate_agent(agent_id)
    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)
    assert :ok = OxRuntime.send_message(agent_id, msg)

    assert_receive {:ox_message,
                    %{"from" => ^agent_id, "body" => %{"text" => "cpp-actor turn 2"}}},
                   3_000
  end

  test "autonomous LLM builder agent compiles a C++23 WASM actor, spawns it attenuated, and messages it" do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    parent = self()
    cpp_src = @cpp_child_agent_src
    worker_name = "spawned-cpp-worker-#{System.unique_integer([:positive])}"

    port =
      start_mock_http_server(fn raw ->
        req = decode_request_body(raw)
        msgs = req["messages"] || []
        tool_msgs = Enum.filter(msgs, &(&1["role"] == "tool"))

        case length(tool_msgs) do
          0 ->
            # Round 1: Compile a brand-new C++23 ox-step-v0 actor via wasm.compile!
            args = Jason.encode!(%{"runtime" => "cpp", "code" => cpp_src})
            sse_tool_call("call_compile", "compile_wasm_agent", args)

          1 ->
            # Round 2: Receive compiled sha256, spawn attenuated child actor via actor.spawn!
            compile_res = Jason.decode!(Enum.at(tool_msgs, 0)["content"])
            sha = compile_res["sha256"]
            send(parent, {:compiled_sha, sha})

            args =
              Jason.encode!(%{
                "name" => worker_name,
                "artifact_sha256" => sha,
                "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}},
                "limits" => %{"max_memory_bytes" => 33_554_432, "max_fuel_per_step" => 20_000_000}
              })

            sse_tool_call("call_spawn", "spawn_agent", args)

          2 ->
            # Round 3: Receive child_agent_id, message the child actor!
            spawn_res = Jason.decode!(Enum.at(tool_msgs, 1)["content"])
            child_id = spawn_res["child_agent_id"]
            send(parent, {:spawned_child, child_id, spawn_res})
            args = Jason.encode!(%{"to" => child_id, "text" => "wake up worker"})
            sse_tool_call("call_msg", "send_agent_message", args)

          _ ->
            # Round 4: Final summary to operator
            spawn_res = Jason.decode!(Enum.at(tool_msgs, 1)["content"])
            sse_final_text("Built and spawned #{spawn_res["child_agent_id"]}!")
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

    {:ok, chat_sha} = OxRuntime.put_artifact(File.read!(@chat_wasm))

    spec = %{
      "name" => "builder-parent",
      "artifact" => %{"sha256" => chat_sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*", "agt_*"]},
        "llm.invoke" => %{"providers" => ["litellm"], "models" => ["*"]},
        "wasm.compile" => %{"allow_runtimes" => ["cpp"]},
        "actor.spawn" => %{"max_depth" => 2, "max_children" => 4}
      },
      "limits" => %{"max_memory_bytes" => 67_108_864, "max_fuel_per_step" => 50_000_000}
    }

    {:ok, parent_id} =
      OxRuntime.spawn_agent(spec, %{
        "owner" => "operator:local",
        "provider" => "litellm",
        "enable_tools" => true,
        "enabled_tools" => ["compile_wasm_agent", "spawn_agent", "send_agent_message"]
      })

    assert :ok =
             OxRuntime.send_message(parent_id, %{
               "v" => 0,
               "type" => "message",
               "from" => "operator:local",
               "to" => parent_id,
               "kind" => "chat.message",
               "body" => %{"text" => "Compile a C++23 worker actor, spawn it, and message it"}
             })

    assert_receive {:compiled_sha, compiled_sha}, 10_000
    assert byte_size(compiled_sha) == 64

    assert_receive {:spawned_child, child_id, spawn_res}, 5_000
    assert String.starts_with?(child_id, "agt_")
    assert spawn_res["spawn_depth"] == 1

    # The brand-new C++23 child actor itself replies to operator:local!
    assert_receive {:ox_message,
                    %{"from" => ^child_id, "body" => %{"text" => "cpp-actor turn 1"}}},
                   5_000

    # And the parent builder agent reports completion!
    assert_receive {:ox_message,
                    %{"from" => ^parent_id, "body" => %{"text" => "Built and spawned " <> _}}},
                   5_000

    # Verify lineage & durable child count on parent and child!
    {:ok, child_status} = OxRuntime.agent_status(child_id)
    assert child_status.parent_agent_id == parent_id
    assert child_status.spawn_depth == 1

    {:ok, parent_status} = OxRuntime.agent_status(parent_id)
    assert parent_status.spawned_children == 1

    :ok = OxRuntime.stop_agent(child_id)
    :ok = OxRuntime.stop_agent(parent_id)
  end

  test "actor.spawn enforces max_depth, max_children (across hibernation), allow_artifacts, and limit attenuation" do
    {:ok, echo_sha} = OxRuntime.put_artifact(File.read!(@echo_wasm))

    parent_meta = %{
      agent_id: "agt_parent",
      spec: %{
        "spawn_depth" => 1,
        "artifact" => %{"sha256" => echo_sha, "version" => "0.1.0"},
        "capabilities" => %{
          "actor.send" => %{"allow" => ["operator:*"]},
          "actor.spawn" => %{
            "max_depth" => 2,
            "max_children" => 1,
            "allow_artifacts" => [echo_sha]
          }
        },
        "limits" => %{"max_memory_bytes" => 33_554_432, "max_fuel_per_step" => 20_000_000}
      }
    }

    # 1. Valid child at max_depth=2 (without actor.spawn) succeeds validation
    assert {:ok, {child_spec, _}} =
             CapabilityProxy.validate_actor_spawn(
               parent_meta,
               %{
                 "name" => "leaf",
                 "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
               },
               0
             )

    assert child_spec["spawn_depth"] == 2
    assert child_spec["limits"]["max_memory_bytes"] == 33_554_432

    # 2. Child at max_depth=2 CANNOT hold actor.spawn (prevents unbounded tree)
    assert {:error, reason} =
             CapabilityProxy.validate_actor_spawn(
               parent_meta,
               %{
                 "name" => "too-deep",
                 "capabilities" => %{"actor.spawn" => %{"max_depth" => 2, "max_children" => 1}}
               },
               0
             )

    assert reason =~ "max_depth"

    # 3. Child exceeding max_children is rejected
    assert {:error, reason} =
             CapabilityProxy.validate_actor_spawn(
               parent_meta,
               %{"name" => "fork-bomb", "capabilities" => %{}},
               1
             )

    assert reason =~ "max_children"

    # 4. Child requesting disallowed artifact is rejected
    assert {:error, reason} =
             CapabilityProxy.validate_actor_spawn(
               parent_meta,
               %{
                 "name" => "bad-art",
                 "artifact_sha256" => String.duplicate("a", 64),
                 "capabilities" => %{}
               },
               0
             )

    assert reason =~ "allow_artifacts"

    # 5. Child escalating limits above parent is rejected
    assert {:error, reason} =
             CapabilityProxy.validate_actor_spawn(
               parent_meta,
               %{
                 "name" => "big-mem",
                 "capabilities" => %{},
                 "limits" => %{"max_memory_bytes" => 67_108_864}
               },
               0
             )

    assert reason =~ "limits"

    # 6. Policy clamps greedy actor.spawn / wasm.compile ceilings
    {:ok, clamped} =
      OxRuntime.Policy.clamp_spec(%{
        "name" => "greedy-spawner",
        "capabilities" => %{
          "actor.spawn" => %{"max_depth" => 99, "max_children" => 9999},
          "wasm.compile" => %{"max_compile_fuel" => 999_999_999_999}
        }
      })

    assert clamped["capabilities"]["actor.spawn"]["max_depth"] == 5
    assert clamped["capabilities"]["actor.spawn"]["max_children"] == 32
    assert clamped["capabilities"]["wasm.compile"]["max_compile_fuel"] == 4_000_000_000
  end

  test "HTTP Gateway POST /v0/artifacts/compile compiles C++23 actor and spawns it over REST" do
    prev_token = Application.get_env(:ox_runtime, :api_token)
    Application.put_env(:ox_runtime, :api_token, "tok_compile_gw")
    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)
    base_url = "http://127.0.0.1:#{port}"

    on_exit(fn ->
      if prev_token,
        do: Application.put_env(:ox_runtime, :api_token, prev_token),
        else: Application.delete_env(:ox_runtime, :api_token)
    end)

    headers = [{~c"authorization", ~c"Bearer tok_compile_gw"}]

    {:ok, {{_, 201, _}, _, compile_body}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/artifacts/compile"), headers, ~c"application/json",
         Jason.encode!(%{"runtime" => "cpp", "code" => @cpp_child_agent_src})},
        [timeout: 15_000],
        body_format: :binary
      )

    %{"ok" => true, "sha256" => sha} = Jason.decode!(compile_body)
    assert byte_size(sha) == 64

    {:ok, {{_, 201, _}, _, spawn_body}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents"), headers, ~c"application/json",
         Jason.encode!(%{
           "spec" => %{
             "name" => "gw-cpp-actor",
             "artifact" => %{"sha256" => sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
             "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
           }
         })},
        [timeout: 10_000],
        body_format: :binary
      )

    %{"ok" => true, "agent_id" => agent_id} = Jason.decode!(spawn_body)

    {:ok, {{_, 202, _}, _, _}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents/#{agent_id}/messages"), headers,
         ~c"application/json", Jason.encode!(%{"text" => "hello from rest"})},
        [timeout: 10_000],
        body_format: :binary
      )

    {:ok, {{_, 200, _}, _, events_body}} =
      :httpc.request(
        :get,
        {String.to_charlist("#{base_url}/v0/agents/#{agent_id}/events?since_seq=0"), headers},
        [timeout: 10_000],
        body_format: :binary
      )

    %{"events" => events} = Jason.decode!(events_body)

    assert Enum.any?(events, fn ev ->
             ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "cpp-actor turn 1"
           end)
  end

  defp sse_tool_call(id, name, args_json) do
    chunk =
      Jason.encode!(%{
        "model" => "gpt-4o-mini",
        "choices" => [
          %{
            "delta" => %{
              "tool_calls" => [
                %{
                  "index" => 0,
                  "id" => id,
                  "type" => "function",
                  "function" => %{"name" => name, "arguments" => args_json}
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

  defp sse_final_text(text) do
    chunk =
      Jason.encode!(%{
        "model" => "gpt-4o-mini",
        "choices" => [%{"delta" => %{"content" => text}}]
      })

    done =
      Jason.encode!(%{
        "model" => "gpt-4o-mini",
        "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}]
      })

    {"200 OK", [{"content-type", "text/event-stream"}],
     "data: #{chunk}\n\ndata: #{done}\n\ndata: [DONE]\n\n"}
  end
end
