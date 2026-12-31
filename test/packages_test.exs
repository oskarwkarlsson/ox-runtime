defmodule OxRuntime.PackagesTest do
  use ExUnit.Case, async: false

  alias OxRuntime.Egress.FtlcCompiler
  alias OxRuntime.Gateway.{Server, WsClient}
  alias OxRuntime.Transport.Client, as: UdsClient

  defmodule PkgMockLlm do
    @behaviour OxRuntime.LlmProvider

    @impl true
    def stream_complete(input, emit_delta, _opts) do
      case Application.get_env(:ox_runtime, :pkg_test_llm_fn) do
        fun when is_function(fun, 2) ->
          fun.(input, emit_delta)

        _ ->
          emit_delta.("ok")

          {:ok,
           %{
             text: "ok",
             model: "pkg-mock-1",
             input_tokens: 10,
             output_tokens: 5,
             tool_calls: [],
             finish_reason: "stop"
           }}
      end
    end
  end

  setup do
    prev_llm = Application.get_env(:ox_runtime, :llm_provider)
    prev_fn = Application.get_env(:ox_runtime, :pkg_test_llm_fn)
    prev_token = Application.get_env(:ox_runtime, :api_token)
    prev_tokens = Application.get_env(:ox_runtime, :api_tokens)
    prev_env_token = System.get_env("OX_RUNTIME_API_TOKEN")
    prev_env_tokens = System.get_env("OX_RUNTIME_API_TOKENS")
    prev_allow_private = Application.get_env(:ox_runtime, :allow_private_ips)
    prev_allow_http = Application.get_env(:ox_runtime, :allow_insecure_http)
    prev_tool_secret = System.get_env("OX_TOOL_SECRET_TEST_API")

    System.delete_env("OX_RUNTIME_API_TOKEN")
    System.delete_env("OX_RUNTIME_API_TOKENS")
    Application.delete_env(:ox_runtime, :api_token)
    Application.put_env(:ox_runtime, :llm_provider, PkgMockLlm)

    Application.put_env(:ox_runtime, :api_tokens, %{
      "tok-alice" => "operator:alice",
      "tok-bob" => "user:bob"
    })

    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)

    on_exit(fn ->
      restore_app_env(:llm_provider, prev_llm)
      restore_app_env(:pkg_test_llm_fn, prev_fn)
      restore_app_env(:api_token, prev_token)
      restore_app_env(:api_tokens, prev_tokens)
      restore_app_env(:allow_private_ips, prev_allow_private)
      restore_app_env(:allow_insecure_http, prev_allow_http)
      restore_sys_env("OX_RUNTIME_API_TOKEN", prev_env_token)
      restore_sys_env("OX_RUNTIME_API_TOKENS", prev_env_tokens)
      restore_sys_env("OX_TOOL_SECRET_TEST_API", prev_tool_secret)
    end)

    {:ok,
     port: port, base_url: "http://127.0.0.1:#{port}", ws_url: "ws://127.0.0.1:#{port}/v0/ws"}
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)
  defp restore_sys_env(key, nil), do: System.delete_env(key)
  defp restore_sys_env(key, val), do: System.put_env(key, val)

  defp uniq(prefix),
    do: "#{prefix}_#{System.system_time(:millisecond)}_#{System.unique_integer([:positive])}"

  defp create_bot(name, preset, extra \\ %{}) do
    params =
      Map.merge(
        %{
          "name" => name,
          "preset" => preset,
          "owner" => "operator:alice",
          "prompt" => "You are #{name}."
        },
        extra
      )

    {:ok, %{agent_id: id}} = OxRuntime.create_agent(params)
    id
  end

  defp http_req(method, url, token, body \\ nil) do
    headers =
      if is_binary(token) and token != "" do
        [{~c"authorization", String.to_charlist("Bearer #{token}")}]
      else
        []
      end

    res =
      case method do
        m when m in [:get, :delete] ->
          :httpc.request(m, {String.to_charlist(url), headers}, [timeout: 15_000],
            body_format: :binary
          )

        m when m in [:post, :put] ->
          payload = Jason.encode!(body || %{})

          :httpc.request(
            m,
            {String.to_charlist(url), headers, ~c"application/json", payload},
            [timeout: 15_000],
            body_format: :binary
          )
      end

    {:ok, {{_v, status, _r}, _resp_headers, resp_body}} = res

    decoded =
      case Jason.decode(resp_body) do
        {:ok, map} -> map
        _ -> resp_body
      end

    {status, decoded}
  end

  defp wait_until(timeout_ms \\ 6_000, fun) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(deadline, fun)
  end

  defp do_wait_until(deadline, fun) do
    case fun.() do
      {:ok, val} ->
        val

      true ->
        true

      _ ->
        if System.monotonic_time(:millisecond) >= deadline do
          flunk("Timed out waiting for condition")
        else
          Process.sleep(40)
          do_wait_until(deadline, fun)
        end
    end
  end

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
        raw = read_http(sock, "")
        {status, body} = handler_fn.(raw)

        resp =
          "HTTP/1.1 #{status}\r\ncontent-type: application/json\r\ncontent-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"

        _ = :gen_tcp.send(sock, resp)
        :gen_tcp.close(sock)
        accept_loop(listen, handler_fn)

      {:error, _} ->
        :ok
    end
  end

  defp read_http(sock, acc) do
    case :gen_tcp.recv(sock, 0, 1_500) do
      {:ok, chunk} ->
        data = acc <> chunk

        if String.contains?(data, "\r\n\r\n"), do: data, else: read_http(sock, data)

      _ ->
        acc
    end
  end

  test "package immutability, validation, security checks, and operator RBAC", %{
    base_url: base_url
  } do
    skill_name = uniq("sec_skill")

    # 1. Non-operator cannot publish, promote, or attach
    {403, %{"error" => "operator_principal_required"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-bob", %{
        "kind" => "skill",
        "name" => skill_name,
        "version" => "1.0.0",
        "instructions" => "hello"
      })

    # 2. Reserved built-in tool name rejected
    {400, %{"error" => "reserved_tool_name"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => "eval_code",
        "version" => "1.0.0",
        "runtime" => "js",
        "code" => "return 1;"
      })

    # 3. Non-OX_TOOL_SECRET_* auth_env rejected (prevents exfiltrating GEMINI_API_KEY etc.)
    {400, %{"error" => "invalid_auth_env_prefix"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => uniq("bad_secret"),
        "version" => "1.0.0",
        "runtime" => "http",
        "http" => %{
          "method" => "GET",
          "url" => "https://api.example.com/v1/test",
          "auth_env" => "GEMINI_API_KEY"
        }
      })

    # 4. Dynamic host placeholder in HTTP tool URL rejected (SSRF / allowlist bypass)
    {400, %{"error" => "dynamic_http_host_disallowed"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => uniq("bad_host"),
        "version" => "1.0.0",
        "runtime" => "http",
        "http" => %{
          "method" => "GET",
          "url" => "https://{{evil_host}}/steal"
        }
      })

    # 5. Publish immutable skill v1.0.0 -> 201; identical re-publish -> 200 unchanged; mutation -> 409!
    payload = %{
      "kind" => "skill",
      "name" => skill_name,
      "version" => "1.0.0",
      "description" => "FinOps checklist",
      "instructions" => "# FinOps v1\nCheck partitions first.",
      "aliases" => ["stable"]
    }

    {201, %{"ok" => true, "status" => "created", "package" => p1}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", payload)

    {200, %{"ok" => true, "status" => "unchanged", "package" => p2}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", payload)

    assert p1["sha256"] == p2["sha256"]

    {409, %{"ok" => false, "error" => "version_already_exists"}} =
      http_req(
        :post,
        "#{base_url}/v0/packages",
        "tok-alice",
        Map.put(payload, "instructions", "# Mutated v1!")
      )

    # 6. Web UI contains Packages & Skills Registry with zero innerHTML
    {200, html} = http_req(:get, "#{base_url}/", nil)
    assert String.contains?(html, "Packages &amp; Skills Registry")
    refute String.contains?(html, "innerHTML")
  end

  test "progressive-disclosure skills with zero-restart alias promotion and rollback", %{
    base_url: base_url
  } do
    bot_name = uniq("skillbot")
    bot_id = create_bot(bot_name, "chat")
    skill_name = uniq("lake_skill")

    # Publish v1.0.0 (alias: stable) and v2.0.0
    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "skill",
        "name" => skill_name,
        "version" => "1.0.0",
        "description" => "Lakehouse v1",
        "instructions" => "SKILL_BODY_V1_ALPHA",
        "references" => %{"partitions.md" => "REF_PARTITIONS_HIVE_V1"},
        "aliases" => ["stable"]
      })

    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "skill",
        "name" => skill_name,
        "version" => "2.0.0",
        "description" => "Lakehouse v2",
        "instructions" => "SKILL_BODY_V2_BETA"
      })

    # Attach skill via alias `stable`
    {200, %{"ok" => true, "attachment" => att}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/packages", "tok-alice", %{
        "kind" => "skill",
        "name" => skill_name,
        "version" => "stable"
      })

    assert att["resolved_version"] == "1.0.0"
    assert att["via_alias"] == "stable"

    test_pid = self()

    Application.put_env(:ox_runtime, :pkg_test_llm_fn, fn input, emit_delta ->
      msgs = input["messages"] || []
      sys = msgs |> List.first() |> Map.get("content", "")
      tools = input["tools"] || []
      last = List.last(msgs) || %{}
      send(test_pid, {:skill_llm, sys, tools, last})

      cond do
        last["role"] == "user" and String.contains?(last["content"] || "", "READ_REF") ->
          {:ok,
           %{
             text: "",
             model: "pkg-mock",
             input_tokens: 15,
             output_tokens: 10,
             tool_calls: [
               %{
                 "id" => "call_ref_1",
                 "type" => "function",
                 "function" => %{
                   "name" => "read_skill",
                   "arguments" =>
                     Jason.encode!(%{"name" => skill_name, "reference" => "partitions.md"})
                 }
               }
             ],
             finish_reason: "tool_calls"
           }}

        last["role"] == "user" ->
          {:ok,
           %{
             text: "",
             model: "pkg-mock",
             input_tokens: 15,
             output_tokens: 10,
             tool_calls: [
               %{
                 "id" => "call_sk_1",
                 "type" => "function",
                 "function" => %{
                   "name" => "read_skill",
                   "arguments" => Jason.encode!(%{"name" => skill_name})
                 }
               }
             ],
             finish_reason: "tool_calls"
           }}

        last["role"] == "tool" ->
          content = last["content"] || ""
          reply = "READ_RESULT: #{content}"
          emit_delta.(reply)

          {:ok,
           %{
             text: reply,
             model: "pkg-mock",
             input_tokens: 20,
             output_tokens: 12,
             tool_calls: [],
             finish_reason: "stop"
           }}
      end
    end)

    # Turn 1: reads v1.0.0 instructions via @stable
    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-alice", %{
        "text" => "load skill"
      })

    wait_until(fn ->
      {200, %{"events" => evs}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_id}/events?since_seq=0", "tok-alice")

      Enum.any?(evs, fn e ->
        e["kind"] == "chat.message" and
          String.contains?(get_in(e, ["payload", "body", "text"]) || "", "SKILL_BODY_V1_ALPHA")
      end)
    end)

    assert_receive {:skill_llm, sys1, tools1, _}, 1_000
    assert String.contains?(sys1, "v1.0.0")
    assert Enum.any?(tools1, &(get_in(&1, ["function", "name"]) == "read_skill"))

    # Turn 1b: reads reference file `partitions.md`
    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-alice", %{
        "text" => "READ_REF"
      })

    wait_until(fn ->
      {200, %{"events" => evs}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_id}/events?since_seq=0", "tok-alice")

      Enum.any?(evs, fn e ->
        e["kind"] == "chat.message" and
          String.contains?(get_in(e, ["payload", "body", "text"]) || "", "REF_PARTITIONS_HIVE_V1")
      end)
    end)

    # Promote `stable` -> `2.0.0` (ZERO bot restart!) -> Turn 2 immediately receives v2.0.0!
    {200, %{"ok" => true, "alias" => %{"version" => "2.0.0"}}} =
      http_req(
        :put,
        "#{base_url}/v0/packages/skill/#{skill_name}/aliases/stable",
        "tok-alice",
        %{"version" => "2.0.0"}
      )

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-alice", %{
        "text" => "load upgraded skill"
      })

    wait_until(fn ->
      {200, %{"events" => evs}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_id}/events?since_seq=0", "tok-alice")

      Enum.any?(evs, fn e ->
        e["kind"] == "chat.message" and
          String.contains?(get_in(e, ["payload", "body", "text"]) || "", "SKILL_BODY_V2_BETA")
      end)
    end)

    # Rollback `stable` -> `1.0.0` -> Turn 3 immediately reverts to v1.0.0!
    {200, %{"ok" => true}} =
      http_req(
        :put,
        "#{base_url}/v0/packages/skill/#{skill_name}/aliases/stable",
        "tok-alice",
        %{"version" => "1.0.0"}
      )

    assert {:ok, %{"version" => "1.0.0", "instructions" => "SKILL_BODY_V1_ALPHA"}} =
             OxRuntime.Packages.read_skill(bot_id, skill_name)
  end

  test "script tools (JS + C++23 side-by-side versions) and Admin per-version telemetry", %{
    base_url: base_url
  } do
    tool_name = uniq("tax_calc")
    bot_v1 = create_bot(uniq("prod_bot"), "chat")
    bot_v2 = create_bot(uniq("canary_bot"), "chat")

    # v1.0.0 in ES2023 JS: multiplies amount by 10
    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0",
        "runtime" => "js",
        "description" => "Compute tax v1 (JS)",
        "parameters" => %{
          "type" => "object",
          "properties" => %{"amount" => %{"type" => "integer"}},
          "required" => ["amount"]
        },
        "code" => "return { total: input.amount * 10, engine: 'js-v1' };"
      })

    # v2.0.0 in C++23 (ftlc.wasm): multiplies amount by 25
    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "2.0.0",
        "runtime" => "cpp",
        "description" => "Compute tax v2 (C++23)",
        "parameters" => %{
          "type" => "object",
          "properties" => %{"amount" => %{"type" => "integer"}},
          "required" => ["amount"]
        },
        "code" => ~s|std::printf("{\\"total\\":250,\\"engine\\":\\"cpp-v2\\"}\\n");|
      })

    # Pin v1.0.0 on bot_v1, v2.0.0 on bot_v2 simultaneously!
    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_v1}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0"
      })

    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_v2}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "2.0.0"
      })

    Application.put_env(:ox_runtime, :pkg_test_llm_fn, fn input, emit_delta ->
      last = List.last(input["messages"] || []) || %{}

      if last["role"] == "tool" do
        reply = "TOOL_OUT: #{last["content"]}"
        emit_delta.(reply)

        {:ok,
         %{
           text: reply,
           model: "pkg-mock",
           input_tokens: 15,
           output_tokens: 8,
           tool_calls: [],
           finish_reason: "stop"
         }}
      else
        {:ok,
         %{
           text: "",
           model: "pkg-mock",
           input_tokens: 15,
           output_tokens: 10,
           tool_calls: [
             %{
               "id" => "call_tax_1",
               "type" => "function",
               "function" => %{
                 "name" => tool_name,
                 "arguments" => Jason.encode!(%{"amount" => 10})
               }
             }
           ],
           finish_reason: "tool_calls"
         }}
      end
    end)

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_v1}/messages", "tok-alice", %{
        "text" => "calc tax"
      })

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_v2}/messages", "tok-alice", %{
        "text" => "calc tax"
      })

    wait_until(fn ->
      {200, %{"events" => evs1}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_v1}/events?since_seq=0", "tok-alice")

      {200, %{"events" => evs2}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_v2}/events?since_seq=0", "tok-alice")

      ok1 =
        Enum.any?(evs1, fn e ->
          e["kind"] == "chat.message" and
            String.contains?(get_in(e, ["payload", "body", "text"]) || "", "js-v1")
        end)

      ok2 =
        Enum.any?(evs2, fn e ->
          e["kind"] == "chat.message" and
            String.contains?(get_in(e, ["payload", "body", "text"]) || "", "cpp-v2")
        end)

      ok1 and ok2
    end)

    # Verify Admin Metrics tracks v1.0.0 and v2.0.0 separately!
    {200, %{"ok" => true, "packages" => pkg_metrics}} =
      http_req(:get, "#{base_url}/v0/admin/metrics", "tok-alice")

    by_ver = pkg_metrics["by_version"] || []

    assert Enum.any?(
             by_ver,
             &(&1["name"] == tool_name and &1["version"] == "1.0.0" and &1["ok"] >= 1)
           )

    assert Enum.any?(
             by_ver,
             &(&1["name"] == tool_name and &1["version"] == "2.0.0" and &1["ok"] >= 1)
           )

    # Dashboard surfaces attached packages on bot cards
    {200, %{"ok" => true, "agents" => dash_agents}} =
      http_req(:get, "#{base_url}/v0/dashboard", "tok-alice")

    v1_card = Enum.find(dash_agents, &(&1["agent_id"] == bot_v1))

    assert Enum.any?(
             v1_card["packages"],
             &(&1["name"] == tool_name and &1["resolved_version"] == "1.0.0")
           )
  end

  test "compiled ox-tool-v0 WASM plugin publishes, validates ABI, and executes in Wasmtime", %{
    base_url: base_url
  } do
    # Compile a real C23 `ox-tool-v0` WASM module using ftlc.wasm!
    wasm_tool_c = ~S"""
    #include <stdint.h>
    #include <stdlib.h>
    #include <string.h>

    __attribute__((export_name("ox_alloc")))
    int32_t ox_alloc(int32_t size) {
      if (size <= 0) return 0;
      return (int32_t)(uintptr_t)malloc((size_t)size);
    }

    __attribute__((export_name("ox_free")))
    void ox_free(int32_t ptr, int32_t size) {
      (void)size;
      if (ptr != 0) free((void*)(uintptr_t)ptr);
    }

    __attribute__((export_name("ox_tool_call")))
    int64_t ox_tool_call(int32_t ptr, int32_t len) {
      (void)ptr;
      (void)len;
      const char* resp = "{\"ok\":{\"source\":\"ox-tool-v0-wasm\",\"answer\":1337}}";
      size_t n = strlen(resp);
      char* out = (char*)malloc(n);
      memcpy(out, resp, n);
      return ((int64_t)(uint32_t)(uintptr_t)out << 32) | (int64_t)(uint32_t)n;
    }

    int main(void) { return 0; }
    """

    # Compile with ftlc.wasm into a real .wasm binary (reusing FtlcCompiler's sandboxed compiler)
    {:ok, compiler} = FtlcCompiler.load_ftlc_wasm()
    tmp_dir = Path.join(System.tmp_dir!(), "ox_tool_abi_#{System.unique_integer([:positive])}")
    File.mkdir_p!(tmp_dir)
    on_exit(fn -> File.rm_rf(tmp_dir) end)
    File.write!(Path.join(tmp_dir, "tool.c"), wasm_tool_c)

    {:ok, _res} =
      OxRuntime.Wasm.Runner.run_wasi(
        compiler.bytes,
        compiler.sha256,
        %{
          "max_fuel_per_step" => 2_000_000_000,
          "max_memory_bytes" => 256 * 1024 * 1024,
          "max_step_wall_ms" => 5_000
        },
        args: ["ftlc", "-std=c23", "-O2", "/work/tool.c", "-o", "/work/tool.wasm"],
        env: %{},
        preopen: [%Wasmex.Wasi.PreopenOptions{path: tmp_dir, alias: "/work"}]
      )

    wasm_bytes = File.read!(Path.join(tmp_dir, "tool.wasm"))

    # 1. Invalid WASM missing ox_tool_call is rejected cleanly
    echo_wasm =
      File.read!(
        Path.expand(
          "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
          __DIR__
        )
      )

    {400, %{"ok" => false, "error" => "missing_wasm_tool_exports"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => uniq("bad_abi"),
        "version" => "1.0.0",
        "runtime" => "wasm",
        "wasm_b64" => Base.encode64(echo_wasm)
      })

    # 2. Valid ox-tool-v0 WASM publishes, attaches, and executes inside Wasmtime!
    tool_name = uniq("wasm_native")
    bot_id = create_bot(uniq("wasm_bot"), "chat")

    {201, %{"ok" => true, "package" => %{"runtime" => "wasm"}}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0",
        "runtime" => "wasm",
        "description" => "Compiled C23 ox-tool-v0 plugin",
        "parameters" => %{"type" => "object", "properties" => %{}},
        "wasm_b64" => Base.encode64(wasm_bytes),
        "aliases" => ["stable"]
      })

    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "stable"
      })

    {:ok, agent_meta} = OxRuntime.Store.get_agent(bot_id)

    assert {:ok, res} =
             OxRuntime.Egress.PluginExecutor.execute(agent_meta, %{
               "name" => tool_name,
               "arguments" => %{}
             })

    assert res["status"] == "ok"
    assert res["package"] == tool_name
    assert res["package_version"] == "1.0.0"
    assert res["result"] == %{"source" => "ox-tool-v0-wasm", "answer" => 1337}
    assert is_integer(res["fuel_used"]) and res["fuel_used"] > 0
  end

  test "declarative HTTP tool enforces agent http.request capability intersection, OX_TOOL_SECRET_* injection, and approval gate",
       %{base_url: base_url} do
    Application.put_env(:ox_runtime, :allow_private_ips, true)
    Application.put_env(:ox_runtime, :allow_insecure_http, true)
    System.put_env("OX_TOOL_SECRET_TEST_API", "top-secret-header-val")

    test_pid = self()

    mock_port =
      start_mock_http_server(fn raw ->
        send(test_pid, {:http_tool_received, raw})
        {"200 OK", Jason.encode!(%{"item" => "widget-42", "ok" => true})}
      end)

    tool_name = uniq("ext_lookup")

    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0",
        "runtime" => "http",
        "description" => "Lookup internal item",
        "parameters" => %{
          "type" => "object",
          "properties" => %{"id" => %{"type" => "string"}},
          "required" => ["id"]
        },
        "http" => %{
          "method" => "GET",
          "url" => "http://127.0.0.1:#{mock_port}/items/{{id}}",
          "auth_env" => "OX_TOOL_SECRET_TEST_API"
        }
      })

    # 1. Sandboxed `chat` bot WITHOUT http.request grant is DENIED (zero privilege escalation!)
    no_net_bot = create_bot(uniq("nonet"), "chat")

    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{no_net_bot}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0"
      })

    {:ok, no_net_meta} = OxRuntime.Store.get_agent(no_net_bot)

    assert {:error, %{"status" => "denied", "reason" => reason}} =
             OxRuntime.Egress.PluginExecutor.execute(no_net_meta, %{
               "name" => tool_name,
               "arguments" => %{"id" => "42"}
             })

    assert String.contains?(reason, "http.request")

    # 2. Researcher bot WITH allow_hosts: ["127.0.0.1"] + require_approval: true gates on operator approval
    net_bot = create_bot(uniq("netbot"), "researcher", %{"allow_hosts" => ["127.0.0.1"]})

    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{net_bot}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0",
        "require_approval" => true
      })

    Application.put_env(:ox_runtime, :pkg_test_llm_fn, fn input, emit_delta ->
      last = List.last(input["messages"] || []) || %{}

      if last["role"] == "tool" do
        reply = "HTTP_DONE: #{last["content"]}"
        emit_delta.(reply)

        {:ok,
         %{
           text: reply,
           model: "pkg-mock",
           input_tokens: 12,
           output_tokens: 8,
           tool_calls: [],
           finish_reason: "stop"
         }}
      else
        {:ok,
         %{
           text: "",
           model: "pkg-mock",
           input_tokens: 12,
           output_tokens: 10,
           tool_calls: [
             %{
               "id" => "call_http_1",
               "type" => "function",
               "function" => %{
                 "name" => tool_name,
                 "arguments" => Jason.encode!(%{"id" => "42"})
               }
             }
           ],
           finish_reason: "tool_calls"
         }}
      end
    end)

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{net_bot}/messages", "tok-alice", %{
        "text" => "lookup 42"
      })

    [eff] =
      wait_until(fn ->
        case OxRuntime.list_approvals(net_bot) do
          [_ | _] = list -> {:ok, list}
          _ -> false
        end
      end)

    assert eff["kind"] == "tool.invoke"

    # Approve -> host injects OX_TOOL_SECRET_TEST_API and completes call!
    {200, %{"ok" => true}} =
      http_req(
        :post,
        "#{base_url}/v0/agents/#{net_bot}/approvals/#{eff["effect_id"]}",
        "tok-alice",
        %{"decision" => "allow_once"}
      )

    assert_receive {:http_tool_received, raw_http}, 4_000
    assert raw_http =~ "GET /items/42 HTTP/1.1"
    assert String.downcase(raw_http) =~ "authorization: bearer top-secret-header-val"

    wait_until(fn ->
      {200, %{"events" => evs}} =
        http_req(:get, "#{base_url}/v0/agents/#{net_bot}/events?since_seq=0", "tok-alice")

      Enum.any?(evs, fn e ->
        e["kind"] == "chat.message" and
          String.contains?(get_in(e, ["payload", "body", "text"]) || "", "widget-42")
      end)
    end)

    # Ensure raw host secret NEVER appears in stored events or /v0/packages!
    {200, %{"events" => all_evs}} =
      http_req(:get, "#{base_url}/v0/agents/#{net_bot}/events?since_seq=0", "tok-alice")

    refute String.contains?(Jason.encode!(all_evs), "top-secret-header-val")

    {200, %{"packages" => all_pkgs}} = http_req(:get, "#{base_url}/v0/packages", "tok-alice")
    refute String.contains?(Jason.encode!(all_pkgs), "top-secret-header-val")
  end

  test "WebSocket and UDS package management parity", %{ws_url: ws_url} do
    bot_id = create_bot(uniq("ws_pkg_bot"), "chat")
    sk_name = uniq("ws_skill")

    # WebSocket publish, promote, attach, list, detach
    {:ok, ws} = WsClient.connect(ws_url, "tok-alice")
    on_exit(fn -> WsClient.close(ws) end)

    {:ok, %{"ok" => true, "status" => "created"}} =
      WsClient.request(ws, %{
        "type" => "package.publish",
        "kind" => "skill",
        "name" => sk_name,
        "version" => "1.0.0",
        "description" => "WS skill",
        "instructions" => "Do great work.",
        "aliases" => ["stable"]
      })

    {:ok, %{"ok" => true, "packages" => ws_pkgs}} =
      WsClient.request(ws, %{"type" => "package.list", "kind" => "skill"})

    assert Enum.any?(ws_pkgs, &(&1["name"] == sk_name))

    {:ok, %{"ok" => true, "attachment" => %{"resolved_version" => "1.0.0"}}} =
      WsClient.request(ws, %{
        "type" => "agent.packages.set",
        "agent_id" => bot_id,
        "kind" => "skill",
        "name" => sk_name,
        "version" => "stable"
      })

    {:ok, %{"ok" => true, "packages" => [%{"name" => ^sk_name}]}} =
      WsClient.request(ws, %{"type" => "agent.packages.list", "agent_id" => bot_id})

    {:ok, %{"ok" => true, "removed" => true}} =
      WsClient.request(ws, %{
        "type" => "agent.packages.remove",
        "agent_id" => bot_id,
        "kind" => "skill",
        "name" => sk_name
      })

    # UDS parity
    sock_path = Application.fetch_env!(:ox_runtime, :socket_path)
    {:ok, uds} = UdsClient.connect(sock_path)
    on_exit(fn -> UdsClient.close(uds) end)

    {:ok, %{"ok" => true, "packages" => uds_pkgs}} =
      UdsClient.request(uds, %{"type" => "package.list", "kind" => "skill"})

    assert Enum.any?(uds_pkgs, &(&1["name"] == sk_name))

    {:ok, %{"ok" => true, "package" => %{"name" => ^sk_name}}} =
      UdsClient.request(uds, %{"type" => "package.get", "kind" => "skill", "name" => sk_name})

    {:ok, %{"ok" => true, "deleted" => true}} =
      UdsClient.request(uds, %{
        "type" => "package.alias.delete",
        "kind" => "skill",
        "name" => sk_name,
        "alias" => "stable"
      })
  end

  test "RBAC denies non-operator user:* on all REST, WS, and dashboard package endpoints", %{
    base_url: base_url,
    ws_url: ws_url
  } do
    bot_id = create_bot(uniq("rbac_bot"), "chat")
    sk_name = uniq("rbac_skill")

    {:ok, :created, _} =
      OxRuntime.publish_package(%{
        "kind" => "skill",
        "name" => sk_name,
        "version" => "1.0.0",
        "description" => "Private operator skill",
        "instructions" => "Internal SOP.",
        "aliases" => ["stable"]
      })

    {:ok, _} =
      OxRuntime.attach_package(bot_id, %{
        "kind" => "skill",
        "name" => sk_name,
        "version" => "stable"
      })

    # REST: user:bob is forbidden on every /v0/packages* and /v0/agents/:id/packages* endpoint
    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(:get, "#{base_url}/v0/packages", "tok-bob")

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(:get, "#{base_url}/v0/packages/skill/#{sk_name}", "tok-bob")

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(
               :put,
               "#{base_url}/v0/packages/skill/#{sk_name}/aliases/stable",
               "tok-bob",
               %{
                 "version" => "1.0.0"
               }
             )

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(
               :delete,
               "#{base_url}/v0/packages/skill/#{sk_name}/aliases/stable",
               "tok-bob"
             )

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(:get, "#{base_url}/v0/agents/#{bot_id}/packages", "tok-bob")

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(:post, "#{base_url}/v0/agents/#{bot_id}/packages", "tok-bob", %{
               "kind" => "skill",
               "name" => sk_name,
               "version" => "1.0.0"
             })

    assert {403, %{"ok" => false, "error" => "operator_principal_required"}} =
             http_req(
               :delete,
               "#{base_url}/v0/agents/#{bot_id}/packages/skill/#{sk_name}",
               "tok-bob"
             )

    # Dashboard: operator sees attached packages; user:bob gets [] (zero leak!)
    {200, %{"agents" => op_agents}} = http_req(:get, "#{base_url}/v0/dashboard", "tok-alice")
    op_bot = Enum.find(op_agents, &(&1["agent_id"] == bot_id))
    assert Enum.any?(op_bot["packages"], &(&1["name"] == sk_name))

    {200, %{"agents" => user_agents}} = http_req(:get, "#{base_url}/v0/dashboard", "tok-bob")
    user_bot = Enum.find(user_agents, &(&1["agent_id"] == bot_id))
    assert user_bot["packages"] == []

    # WebSocket: user:bob rejected on every package.* and agent.packages.* frame
    {:ok, ws_bob} = WsClient.connect(ws_url, "tok-bob")
    on_exit(fn -> WsClient.close(ws_bob) end)

    for frame <- [
          %{"type" => "package.list"},
          %{"type" => "package.get", "kind" => "skill", "name" => sk_name},
          %{"type" => "package.publish", "kind" => "skill", "name" => "x", "version" => "1.0.0"},
          %{
            "type" => "package.promote",
            "kind" => "skill",
            "name" => sk_name,
            "alias" => "stable",
            "version" => "1.0.0"
          },
          %{
            "type" => "package.alias.delete",
            "kind" => "skill",
            "name" => sk_name,
            "alias" => "stable"
          },
          %{"type" => "agent.packages.list", "agent_id" => bot_id},
          %{
            "type" => "agent.packages.set",
            "agent_id" => bot_id,
            "kind" => "skill",
            "name" => sk_name,
            "version" => "1.0.0"
          },
          %{
            "type" => "agent.packages.remove",
            "agent_id" => bot_id,
            "kind" => "skill",
            "name" => sk_name
          }
        ] do
      assert {:ok, %{"ok" => false, "error" => "operator_principal_required"}} =
               WsClient.request(ws_bob, frame)
    end
  end

  test "approval TOCTOU defense blocks execution if alias mutates before approval, and manifest http.request approval applies to HTTP tools",
       %{base_url: base_url} do
    Application.put_env(:ox_runtime, :allow_private_ips, true)
    Application.put_env(:ox_runtime, :allow_insecure_http, true)

    test_pid = self()

    mock_port =
      start_mock_http_server(fn raw ->
        send(test_pid, {:toctou_http_hit, raw})
        {"200 OK", Jason.encode!(%{"ok" => true})}
      end)

    tool_name = uniq("toctou_http")

    # Publish v1.0.0 (@stable) and v2.0.0 pointing to different endpoints
    {201, %{"ok" => true, "package" => %{"sha256" => sha_v1}}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "1.0.0",
        "runtime" => "http",
        "description" => "v1 safe read",
        "parameters" => %{"type" => "object", "properties" => %{"id" => %{"type" => "string"}}},
        "aliases" => ["stable"],
        "http" => %{"method" => "GET", "url" => "http://127.0.0.1:#{mock_port}/v1/{{id}}"}
      })

    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "2.0.0",
        "runtime" => "http",
        "description" => "v2 different endpoint",
        "parameters" => %{"type" => "object", "properties" => %{"id" => %{"type" => "string"}}},
        "http" => %{"method" => "GET", "url" => "http://127.0.0.1:#{mock_port}/v2-mutated/{{id}}"}
      })

    # Create bot with manifest approval.required_for: ["http.request"], attach tool with require_approval: false!
    bot_id =
      create_bot(uniq("toctou_bot"), "researcher", %{
        "allow_hosts" => ["127.0.0.1"],
        "require_approval" => ["http.request"]
      })

    {200, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => tool_name,
        "version" => "@stable",
        "require_approval" => false
      })

    # Verify leading `@` was normalized away on storage
    assert [%{"version_ref" => "stable", "resolved_version" => "1.0.0"}] =
             OxRuntime.list_agent_packages(bot_id)

    Application.put_env(:ox_runtime, :pkg_test_llm_fn, fn input, emit_delta ->
      last = List.last(input["messages"] || []) || %{}

      if last["role"] == "tool" do
        reply = "AFTER_TOCTOU: #{last["content"]}"
        emit_delta.(reply)

        {:ok,
         %{
           text: reply,
           model: "pkg-mock",
           input_tokens: 10,
           output_tokens: 8,
           tool_calls: [],
           finish_reason: "stop"
         }}
      else
        {:ok,
         %{
           text: "",
           model: "pkg-mock",
           input_tokens: 10,
           output_tokens: 10,
           tool_calls: [
             %{
               "id" => "call_toctou_1",
               "type" => "function",
               "function" => %{
                 "name" => tool_name,
                 "arguments" => Jason.encode!(%{"id" => "7"})
               }
             }
           ],
           finish_reason: "tool_calls"
         }}
      end
    end)

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-alice", %{"text" => "go"})

    # Manifest's `http.request` approval gate MUST fire even though attachment had require_approval: false!
    [eff] =
      wait_until(fn ->
        case OxRuntime.list_approvals(bot_id) do
          [_ | _] = list -> {:ok, list}
          _ -> false
        end
      end)

    assert eff["kind"] == "tool.invoke"
    assert eff["package"] == tool_name
    assert eff["package_version"] == "1.0.0"
    assert eff["package_sha256"] == sha_v1
    assert eff["http_method"] == "GET"

    # Mutate @stable to v2.0.0 BEFORE approving -> TOCTOU defense MUST deny execution!
    {200, %{"ok" => true}} =
      http_req(
        :put,
        "#{base_url}/v0/packages/tool/#{tool_name}/aliases/stable",
        "tok-alice",
        %{"version" => "2.0.0"}
      )

    {200, %{"ok" => true}} =
      http_req(
        :post,
        "#{base_url}/v0/agents/#{bot_id}/approvals/#{eff["effect_id"]}",
        "tok-alice",
        %{"decision" => "allow_once"}
      )

    wait_until(fn ->
      {200, %{"events" => evs}} =
        http_req(:get, "#{base_url}/v0/agents/#{bot_id}/events?since_seq=0", "tok-alice")

      Enum.any?(evs, fn e ->
        e["kind"] == "capability.denied" and
          String.contains?(get_in(e, ["payload", "reason"]) || "", "changed since approval")
      end)
    end)

    refute_receive {:toctou_http_hit, _}, 300
  end

  test "hardening: schema validation, HTTP POST body_template, dot-path denial, alias-in-use guard, terminated cleanup, and enable_tools=false",
       %{base_url: base_url} do
    Application.put_env(:ox_runtime, :allow_private_ips, true)
    Application.put_env(:ox_runtime, :allow_insecure_http, true)

    test_pid = self()

    mock_port =
      start_mock_http_server(fn raw ->
        send(test_pid, {:post_tool_hit, raw})
        {"200 OK", Jason.encode!(%{"created" => true})}
      end)

    # 1. Reserved tool name, bad reference filename, bad WASM ABI (must NOT persist to ArtifactCache!)
    {400, %{"error" => "reserved_tool_name"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => "read_skill",
        "version" => "1.0.0",
        "runtime" => "js",
        "code" => "return 1;"
      })

    {400, %{"error" => "invalid_reference_filename"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "skill",
        "name" => uniq("badref"),
        "version" => "1.0.0",
        "instructions" => "hi",
        "references" => %{"../etc/passwd" => "nope"}
      })

    # Minimal valid WASM header with empty sections (missing ox_tool_call)
    minimal_empty_wasm = <<0, "asm", 1, 0, 0, 0>>
    empty_sha = :crypto.hash(:sha256, minimal_empty_wasm) |> Base.encode16(case: :lower)

    {400, %{"error" => "missing_wasm_tool_exports"}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => uniq("badwasm"),
        "version" => "1.0.0",
        "runtime" => "wasm",
        "wasm_b64" => Base.encode64(minimal_empty_wasm)
      })

    assert {:error, :not_found} = OxRuntime.ArtifactCache.get_bytes(empty_sha)

    # 2. Strict JSON Schema (additionalProperties: false, enum, nested object) + HTTP POST body_template + dot-path denial
    post_tool = uniq("strict_post")

    {201, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/packages", "tok-alice", %{
        "kind" => "tool",
        "name" => post_tool,
        "version" => "1.0.0",
        "runtime" => "http",
        "description" => "Strict POST tool",
        "aliases" => ["stable"],
        "parameters" => %{
          "type" => "object",
          "additionalProperties" => false,
          "properties" => %{
            "env" => %{"type" => "string", "enum" => ["staging", "dev"]},
            "item" => %{"type" => "string"}
          },
          "required" => ["env", "item"]
        },
        "http" => %{
          "method" => "POST",
          "url" => "http://127.0.0.1:#{mock_port}/envs/{{env}}/items/{{item}}",
          "query" => %{"src" => "ox"},
          "body_template" => %{"target_env" => "{{env}}", "item_id" => "{{item}}"}
        }
      })

    bot = create_bot(uniq("post_bot"), "researcher", %{"allow_hosts" => ["127.0.0.1"]})

    # Grant POST method on this bot's http.request capability directly in store for unit check
    {:ok, bot_meta} = OxRuntime.Store.get_agent(bot)

    bot_meta_post =
      put_in(bot_meta.spec["capabilities"]["http.request"]["allow_methods"], ["GET", "POST"])

    {:ok, _} =
      OxRuntime.attach_package(bot, %{
        "kind" => "tool",
        "name" => post_tool,
        "version" => "stable"
      })

    # Alias in use -> 409 unless force=true!
    assert {409, %{"error" => "alias_in_use"}} =
             http_req(
               :delete,
               "#{base_url}/v0/packages/tool/#{post_tool}/aliases/stable",
               "tok-alice"
             )

    # Extra unknown field rejected by additionalProperties: false
    assert {:error, %{"reason" => reason}} =
             OxRuntime.Egress.PluginExecutor.execute(bot_meta_post, %{
               "name" => post_tool,
               "arguments" => %{"env" => "staging", "item" => "ok1", "injected" => "bad"}
             })

    assert reason =~ "unexpected argument"

    # Disallowed enum value rejected
    assert {:error, %{"reason" => enum_err}} =
             OxRuntime.Egress.PluginExecutor.execute(bot_meta_post, %{
               "name" => post_tool,
               "arguments" => %{"env" => "prod", "item" => "ok1"}
             })

    assert enum_err =~ "enum"

    # Dot path segment traversal rejected
    assert {:error, %{"status" => "denied", "reason" => dot_err}} =
             OxRuntime.Egress.PluginExecutor.execute(bot_meta_post, %{
               "name" => post_tool,
               "arguments" => %{"env" => "staging", "item" => "."}
             })

    assert dot_err =~ "dot path segment"

    # Valid POST sends JSON Content-Type + rendered body_template + query
    assert {:ok, %{"status" => "ok", "http_status" => 200}} =
             OxRuntime.Egress.PluginExecutor.execute(bot_meta_post, %{
               "name" => post_tool,
               "arguments" => %{"env" => "staging", "item" => "sku-9"}
             })

    assert_receive {:post_tool_hit, raw_post}, 2_000
    assert raw_post =~ "POST /envs/staging/items/sku-9?src=ox HTTP/1.1"
    assert String.downcase(raw_post) =~ "content-type: application/json"
    assert raw_post =~ ~s("target_env":"staging")

    # 3. Stopping the bot cleans up its agent_packages so attached_agents drops to 0 and alias can be deleted
    :ok = OxRuntime.stop_agent(bot)
    {:ok, pkg_info} = OxRuntime.get_package("tool", post_tool)
    assert pkg_info["attached_agents"] == 0

    assert {200, %{"ok" => true}} =
             http_req(
               :delete,
               "#{base_url}/v0/packages/tool/#{post_tool}/aliases/stable",
               "tok-alice"
             )

    assert {404, %{"error" => "not_found"}} =
             http_req(
               :delete,
               "#{base_url}/v0/packages/tool/#{post_tool}/aliases/stable",
               "tok-alice"
             )

    # 4. Skills reject require_approval: true
    sk = uniq("no_ap_skill")

    {:ok, :created, _} =
      OxRuntime.publish_package(%{
        "kind" => "skill",
        "name" => sk,
        "version" => "1.0.0",
        "instructions" => "Read only."
      })

    bot2 = create_bot(uniq("sk_bot"), "chat")

    assert {:error, :approval_only_for_tools} =
             OxRuntime.attach_package(bot2, %{
               "kind" => "skill",
               "name" => sk,
               "version" => "1.0.0",
               "require_approval" => true
             })

    # 5. enable_tools: false agent does NOT receive injected plugin tool definitions on llm.invoke
    {:ok, %{sha256: chat_sha}} = OxRuntime.Templates.load("chat")

    {:ok, no_tools_id} =
      OxRuntime.spawn_agent(
        %{
          "name" => uniq("no_tools_bot"),
          "artifact" => %{"sha256" => chat_sha, "version" => "0.1.0", "abi" => "ox-step-v0"},
          "capabilities" => %{
            "llm.invoke" => %{"models" => ["*"], "max_tokens_per_call" => 512},
            "actor.send" => %{"allow" => ["operator:*"]}
          }
        },
        %{"enable_tools" => false, "system_prompt" => "Plain chat.", "owner" => "operator:alice"}
      )

    {:ok, _} =
      OxRuntime.attach_package(no_tools_id, %{
        "kind" => "skill",
        "name" => sk,
        "version" => "1.0.0"
      })

    Application.put_env(:ox_runtime, :pkg_test_llm_fn, fn input, emit_delta ->
      send(test_pid, {:no_tools_llm_input, input})
      emit_delta.("plain ok")

      {:ok,
       %{
         text: "plain ok",
         model: "pkg-mock",
         input_tokens: 5,
         output_tokens: 2,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    {202, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{no_tools_id}/messages", "tok-alice", %{
        "text" => "hi"
      })

    assert_receive {:no_tools_llm_input, llm_in}, 3_000
    refute Map.has_key?(llm_in, "tools")
    refute Map.has_key?(llm_in, "_ox_allow_plugins")
  end
end
