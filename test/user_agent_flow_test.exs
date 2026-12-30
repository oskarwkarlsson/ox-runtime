defmodule OxRuntime.UserAgentFlowTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO

  alias OxRuntime.{CLI, Presets, Templates}
  alias OxRuntime.Gateway.{Server, WsClient}

  setup do
    prev_token = Application.get_env(:ox_runtime, :api_token)
    prev_tokens = Application.get_env(:ox_runtime, :api_tokens)
    prev_env_token = System.get_env("OX_RUNTIME_API_TOKEN")
    prev_env_tokens = System.get_env("OX_RUNTIME_API_TOKENS")
    prev_default_provider = Application.get_env(:ox_runtime, :default_llm_provider)
    prev_providers = Application.get_env(:ox_runtime, :llm_providers)

    System.delete_env("OX_RUNTIME_API_TOKEN")
    System.delete_env("OX_RUNTIME_API_TOKENS")
    Application.delete_env(:ox_runtime, :api_tokens)
    Application.put_env(:ox_runtime, :api_token, "user-flow-secret-token")

    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)

    on_exit(fn ->
      restore_app_env(:api_token, prev_token)
      restore_app_env(:api_tokens, prev_tokens)
      restore_app_env(:default_llm_provider, prev_default_provider)
      restore_app_env(:llm_providers, prev_providers)
      restore_sys_env("OX_RUNTIME_API_TOKEN", prev_env_token)
      restore_sys_env("OX_RUNTIME_API_TOKENS", prev_env_tokens)
    end)

    {:ok, port: port, base_url: "http://127.0.0.1:#{port}", token: "user-flow-secret-token"}
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)

  defp restore_sys_env(key, nil), do: System.delete_env(key)
  defp restore_sys_env(key, val), do: System.put_env(key, val)

  defp unique_name(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  defp http_req(method, url, token, body \\ nil) do
    headers =
      if is_binary(token) and token != "" do
        [{~c"authorization", String.to_charlist("Bearer #{token}")}]
      else
        []
      end

    res =
      case method do
        :get ->
          :httpc.request(:get, {String.to_charlist(url), headers}, [timeout: 10_000],
            body_format: :binary
          )

        :post ->
          payload = if is_map(body), do: Jason.encode!(body), else: "{}"

          :httpc.request(
            :post,
            {String.to_charlist(url), headers, ~c"application/json", payload},
            [timeout: 10_000],
            body_format: :binary
          )
      end

    {:ok, {{_v, status, _r}, _resp_headers, resp_body}} = res
    {status, Jason.decode!(resp_body)}
  end

  defp start_mock_llm_server(handler_fn) do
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
        [_head, body] = String.split(raw, "\r\n\r\n", parts: 2)
        req_json = Jason.decode!(body)
        {status, headers, resp_body} = handler_fn.(req_json)
        hdr_lines = Enum.map_join(headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

        resp =
          "HTTP/1.1 #{status}\r\n#{hdr_lines}content-length: #{byte_size(resp_body)}\r\nconnection: close\r\n\r\n#{resp_body}"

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

  defp sse_text_response(text) do
    chunk1 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{"content" => text}, "finish_reason" => nil}]
        }) <> "\n\n"

    chunk2 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}],
          "usage" => %{"prompt_tokens" => 12, "completion_tokens" => 6}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], chunk1 <> chunk2 <> "data: [DONE]\n\n"}
  end

  defp sse_tool_call_response(call_id, tool_name, args_map) do
    chunk1 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [
            %{
              "delta" => %{
                "tool_calls" => [
                  %{
                    "index" => 0,
                    "id" => call_id,
                    "type" => "function",
                    "function" => %{
                      "name" => tool_name,
                      "arguments" => Jason.encode!(args_map)
                    }
                  }
                ]
              },
              "finish_reason" => nil
            }
          ]
        }) <> "\n\n"

    chunk2 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}],
          "usage" => %{"prompt_tokens" => 20, "completion_tokens" => 15}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], chunk1 <> chunk2 <> "data: [DONE]\n\n"}
  end

  defp recv_until_event(client, match_fn, timeout_ms \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_recv_until(client, match_fn, deadline)
  end

  defp do_recv_until(client, match_fn, deadline) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 1)

    case WsClient.recv_frame(client, remaining) do
      {:ok, frame} ->
        if match_fn.(frame) do
          {:ok, frame}
        else
          do_recv_until(client, match_fn, deadline)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp wait_for_event(agent_id, match_fn, timeout_ms \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms

    Stream.repeatedly(fn ->
      OxRuntime.events(agent_id, 0) |> Enum.find(match_fn)
    end)
    |> Enum.find(fn
      nil ->
        if System.monotonic_time(:millisecond) >= deadline do
          true
        else
          Process.sleep(25)
          false
        end

      _found ->
        true
    end)
    |> case do
      true -> nil
      found -> found
    end
  end

  test "Presets.build enforces deny-by-default capabilities and Templates.load caches chat_agent.wasm" do
    assert {:ok, %{sha256: sha}} = Templates.load("chat")
    assert String.length(sha) == 64

    assert {:ok, {chat_spec, chat_init}} =
             Presets.build(%{"name" => "plain-chat", "preset" => "chat", "prompt" => "Be brief."})

    assert chat_spec["artifact"]["sha256"] == sha
    refute Map.has_key?(chat_spec["capabilities"], "code.eval")
    refute Map.has_key?(chat_spec["capabilities"], "http.request")
    refute Map.has_key?(chat_spec["capabilities"], "actor.spawn")
    refute Map.has_key?(chat_spec["capabilities"], "duckdb.query")
    assert Map.has_key?(chat_spec["capabilities"], "memory")
    assert Map.has_key?(chat_spec["capabilities"], "history.read")
    assert chat_init["system_prompt"] == "Be brief."
    assert "update_purpose" in chat_init["enabled_tools"]
    assert "memory_search" in chat_init["enabled_tools"]
    assert "history_search" in chat_init["enabled_tools"]
    refute "eval_code" in chat_init["enabled_tools"]

    assert {:ok, {arch_spec, arch_init}} =
             Presets.build(%{"name" => "root-arch", "preset" => "architect"})

    assert Map.has_key?(arch_spec["capabilities"], "actor.spawn")
    assert Map.has_key?(arch_spec["capabilities"], "wasm.compile")
    assert arch_spec["capabilities"]["approval.required_for"] == ["actor.spawn"]
    assert String.contains?(arch_init["system_prompt"], "Your granted capability ceiling")
    assert is_binary(arch_init["greeting"]) and arch_init["greeting"] != ""
    assert "spawn_agent" in arch_init["enabled_tools"]

    assert {:error, :invalid_agent_name} =
             Presets.build(%{"name" => "../evil", "preset" => "chat"})

    assert {:error, {:unknown_preset, "godmode"}} =
             Presets.build(%{"name" => "bad", "preset" => "godmode"})
  end

  test "REST POST /v0/agents creates named agents without WASM upload, rejects duplicates with 409, and resolves by name",
       %{base_url: base_url, token: token} do
    name = unique_name("planner")

    {201, created} =
      http_req(:post, "#{base_url}/v0/agents", token, %{
        "name" => name,
        "preset" => "analyst",
        "prompt" => "You plan sprint tasks carefully.",
        "greeting" => "Ready to plan!"
      })

    assert created["ok"] == true
    assert created["name"] == name
    agent_id = created["agent_id"]

    # Duplicate active name is rejected with 409 Conflict
    {409, dup} =
      http_req(:post, "#{base_url}/v0/agents", token, %{
        "name" => name,
        "preset" => "chat"
      })

    assert dup["ok"] == false
    assert dup["error"] == "name_already_in_use"

    # Lookup status and events by human-friendly name (case-insensitive)
    {200, status} = http_req(:get, "#{base_url}/v0/agents/#{String.upcase(name)}", token)
    assert status["agent_id"] == agent_id
    assert status["name"] == name
    assert status["state"]["system_prompt"] == "You plan sprint tasks carefully."

    {200, ev_resp} = http_req(:get, "#{base_url}/v0/agents/#{name}/events?since_seq=0", token)

    assert Enum.any?(ev_resp["events"], fn ev ->
             ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "Ready to plan!"
           end)

    # Stop by name -> name can then be reused
    {200, stopped} = http_req(:post, "#{base_url}/v0/agents/#{name}/stop", token, %{})
    assert stopped["status"] == "terminated"

    {201, recreated} =
      http_req(:post, "#{base_url}/v0/agents", token, %{"name" => name, "preset" => "chat"})

    assert recreated["ok"] == true
    assert recreated["agent_id"] != agent_id
    :ok = OxRuntime.stop_agent(recreated["agent_id"])
  end

  test "purpose.update persists durable system prompt across hibernation and update_purpose tool refines it in chat",
       %{base_url: base_url, token: token} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    seen_systems = Agent.start_link(fn -> [] end) |> elem(1)

    llm_port =
      start_mock_llm_server(fn req ->
        sys =
          req["messages"]
          |> Enum.find(fn m -> m["role"] == "system" end)
          |> Map.get("content")

        Agent.update(seen_systems, fn list -> list ++ [sys] end)
        call_num = Agent.get_and_update(counter, fn n -> {n + 1, n + 1} end)

        case call_num do
          1 ->
            sse_tool_call_response("call_purpose_1", "update_purpose", %{
              "system_prompt" => "You are a strict FinOps auditor focusing on EC2 idle spend."
            })

          2 ->
            sse_text_response("Got it! I have updated my durable purpose to FinOps EC2 auditing.")

          _ ->
            sse_text_response("Confirmed using active prompt.")
        end
      end)

    Application.put_env(:ox_runtime, :default_llm_provider, "litellm")

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" =>
        {OxRuntime.LlmProvider.LiteLLM,
         base_url: "http://127.0.0.1:#{llm_port}", api_key: "test-key", model: "gpt-4o-mini"}
    })

    name = unique_name("finops")

    {:ok, %{agent_id: agent_id}} =
      OxRuntime.create_agent(%{
        "name" => name,
        "preset" => "chat",
        "prompt" => "Initial generic prompt."
      })

    # 1. Talk to the agent about its purpose -> agent calls update_purpose tool
    {202, _} =
      http_req(:post, "#{base_url}/v0/agents/#{name}/messages", token, %{
        "text" => "Focus strictly on EC2 idle spend auditing from now on."
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "app.purpose_updated" and
               get_in(ev, ["payload", "system_prompt"]) ==
                 "You are a strict FinOps auditor focusing on EC2 idle spend."
           end) != nil

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               String.contains?(get_in(ev, ["payload", "body", "text"]) || "", "FinOps EC2")
           end) != nil

    # 2. Direct /prompt update via purpose.update message + hibernate + rehydrate
    {202, _} =
      http_req(:post, "#{base_url}/v0/agents/#{name}/messages", token, %{
        "kind" => "purpose.update",
        "body" => %{"system_prompt" => "Focus on RDS and S3 cost anomalies only."}
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "app.purpose_updated" and
               get_in(ev, ["payload", "system_prompt"]) ==
                 "Focus on RDS and S3 cost anomalies only."
           end) != nil

    :ok = OxRuntime.hibernate_agent(agent_id)
    {:ok, status_after} = OxRuntime.agent_status(agent_id)
    assert status_after.state["system_prompt"] == "Focus on RDS and S3 cost anomalies only."

    # Next LLM turn receives the persisted refined system prompt
    {202, _} =
      http_req(:post, "#{base_url}/v0/agents/#{name}/messages", token, %{
        "text" => "What is your focus?"
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "Confirmed using active prompt."
           end) != nil

    systems = Agent.get(seen_systems, & &1)
    assert List.first(systems) == "Initial generic prompt."
    assert List.last(systems) == "Focus on RDS and S3 cost anomalies only."

    :ok = OxRuntime.stop_agent(agent_id)
  end

  test "End-to-end Root Architect workflow over WsClient: create -> greet -> spawn child (approval gated) -> approve -> /switch by name",
       %{base_url: base_url, token: token} do
    arch_name = unique_name("architect")
    child_name = unique_name("billing-analyst")
    {:ok, call_counter} = Agent.start_link(fn -> 0 end)

    llm_port =
      start_mock_llm_server(fn req ->
        n = Agent.get_and_update(call_counter, fn c -> {c + 1, c + 1} end)
        sys = req["messages"] |> Enum.find(&(&1["role"] == "system")) |> Map.get("content")

        cond do
          n == 1 ->
            # Architect invokes spawn_agent with attenuated child capabilities
            sse_tool_call_response("call_spawn_1", "spawn_agent", %{
              "name" => child_name,
              "capabilities" => %{
                "actor.send" => %{"allow" => ["operator:*"]},
                "llm.invoke" => %{
                  "providers" => ["litellm"],
                  "default_provider" => "litellm",
                  "models" => ["*"],
                  "max_tokens_per_call" => 1024
                },
                "code.eval" => %{"allow_runtimes" => ["js"], "max_fuel" => 20_000_000},
                "kv" => %{}
              },
              "init" => %{
                "owner" => "operator:default",
                "system_prompt" => "You are #{child_name}, a billing specialist.",
                "model" => "default",
                "provider" => "litellm",
                "enable_tools" => true,
                "enabled_tools" => ["eval_code", "kv_get", "kv_put", "update_purpose"],
                "greeting" => "Hello! I'm #{child_name}, ready to inspect billing data."
              }
            })

          n == 2 ->
            sse_text_response(
              "Spawned #{child_name}! Type /switch #{child_name} to chat with it."
            )

          String.contains?(sys, child_name) ->
            sse_text_response("Child #{child_name} reporting for duty!")

          true ->
            sse_text_response("ok")
        end
      end)

    Application.put_env(:ox_runtime, :default_llm_provider, "litellm")

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" =>
        {OxRuntime.LlmProvider.LiteLLM,
         base_url: "http://127.0.0.1:#{llm_port}", api_key: "test-key", model: "gpt-4o-mini"}
    })

    # 1. Wrong bearer token rejected by WsClient
    assert {:error, {:upgrade_rejected, status_line}} = WsClient.connect(base_url, "wrong-token")
    assert String.contains?(status_line, "401")

    # 2. Connect authenticated WsClient and create Root Architect via WS `agent.create`
    assert {:ok, ws} = WsClient.connect(base_url, token)
    assert {:ok, %{"ok" => true, "pong" => true}} = WsClient.request(ws, %{"type" => "ping"})

    assert {:ok, %{"ok" => true, "agent_id" => arch_id, "name" => ^arch_name}} =
             WsClient.request(ws, %{
               "type" => "agent.create",
               "name" => arch_name,
               "preset" => "architect"
             })

    # 3. Subscribe by name from seq 0 -> Architect's built-in greeting replays immediately!
    assert {:ok, %{"ok" => true, "agent_id" => ^arch_id, "name" => ^arch_name}} =
             WsClient.request(ws, %{
               "type" => "subscribe",
               "agent_id" => arch_name,
               "since_seq" => 0
             })

    assert {:ok, greeting_ev} =
             recv_until_event(ws, fn f -> f["type"] == "event" and f["kind"] == "chat.message" end)

    assert String.contains?(
             get_in(greeting_ev, ["payload", "body", "text"]),
             "Architect agent"
           )

    # 4. Ask Architect (by name!) to create the child agent
    assert {:ok, %{"ok" => true, "delivered" => true}} =
             WsClient.request(ws, %{
               "type" => "message",
               "to" => arch_name,
               "kind" => "chat.message",
               "body" => %{"text" => "Create #{child_name} for AWS billing analysis."}
             })

    # 5. Architect hits the approval gate for actor.spawn
    assert {:ok, approval_ev} =
             recv_until_event(ws, fn f ->
               f["type"] == "event" and f["kind"] == "approval.requested"
             end)

    eff_id = get_in(approval_ev, ["payload", "effect_id"])
    assert get_in(approval_ev, ["payload", "kind"]) == "actor.spawn"
    assert get_in(approval_ev, ["payload", "input", "name"]) == child_name

    # 6. Operator approves over WsClient by Architect's name
    assert {:ok, %{"ok" => true, "decision" => "allow_once"}} =
             WsClient.request(ws, %{
               "type" => "approval.decision",
               "agent_id" => arch_name,
               "effect_id" => eff_id,
               "decision" => "allow_once"
             })

    assert {:ok, spawned_ev} =
             recv_until_event(ws, fn f ->
               f["type"] == "event" and f["kind"] == "actor.spawned"
             end)

    child_id = get_in(spawned_ev, ["payload", "child_agent_id"])
    assert get_in(spawned_ev, ["payload", "name"]) == child_name

    assert {:ok, arch_reply} =
             recv_until_event(ws, fn f ->
               f["type"] == "event" and f["kind"] == "chat.message" and
                 String.contains?(get_in(f, ["payload", "body", "text"]) || "", "/switch")
             end)

    assert String.contains?(get_in(arch_reply, ["payload", "body", "text"]), child_name)

    # 7. /switch to the newly spawned child agent by name!
    assert {:ok, %{"ok" => true}} =
             WsClient.request(ws, %{"type" => "unsubscribe", "agent_id" => arch_name})

    assert {:ok, %{"ok" => true, "agent_id" => ^child_id, "name" => ^child_name}} =
             WsClient.request(ws, %{
               "type" => "subscribe",
               "agent_id" => child_name,
               "since_seq" => 0
             })

    assert {:ok, child_greet} =
             recv_until_event(ws, fn f ->
               f["type"] == "event" and f["kind"] == "chat.message" and
                 String.contains?(get_in(f, ["payload", "body", "text"]) || "", "billing data")
             end)

    assert child_greet["agent_id"] == child_id

    # 8. Chat with the child directly by name
    assert {:ok, %{"ok" => true, "delivered" => true}} =
             WsClient.request(ws, %{
               "type" => "message",
               "to" => child_name,
               "kind" => "chat.message",
               "body" => %{"text" => "Say hi!"}
             })

    assert {:ok, child_reply} =
             recv_until_event(ws, fn f ->
               f["type"] == "event" and f["kind"] == "chat.message" and
                 String.contains?(
                   get_in(f, ["payload", "body", "text"]) || "",
                   "reporting for duty"
                 )
             end)

    assert child_reply["agent_id"] == child_id

    WsClient.close(ws)
    :ok = OxRuntime.stop_agent(child_id)
    :ok = OxRuntime.stop_agent(arch_id)
  end

  test "CLI `new --no-chat` and name-based `status` / `stop` work remotely against the HTTP+WS gateway",
       %{base_url: base_url, token: token} do
    name = unique_name("cli-agent")

    out =
      capture_io(fn ->
        assert :ok =
                 CLI.main([
                   "new",
                   "--url",
                   base_url,
                   "--token",
                   token,
                   "--name",
                   name,
                   "--preset",
                   "analyst",
                   "--prompt",
                   "Analyze CSV metrics.",
                   "--no-chat"
                 ])
      end)

    assert String.contains?(out, "Created agent #{name}")
    assert String.contains?(out, "[preset=analyst]")

    status_out =
      capture_io(fn ->
        assert :ok = CLI.main(["status", name, "--url", base_url, "--token", token])
      end)

    assert String.contains?(status_out, "Analyze CSV metrics.")

    stop_out =
      capture_io(fn ->
        assert :ok = CLI.main(["stop", name, "--url", base_url, "--token", token])
      end)

    assert String.contains?(stop_out, "stopped #{name}")
  end

  test "Interactive TerminalChat.wizard prompts for name, preset, purpose, and model and creates the agent",
       %{base_url: base_url, token: token} do
    name = unique_name("wizard-bot")
    # Input answers: name, preset (3=chat), prompt, model (blank -> default)
    stdin = "#{name}\n3\nYou help brainstorm product names.\n\n"

    out =
      capture_io([input: stdin], fn ->
        assert :ok =
                 OxRuntime.TerminalChat.wizard(
                   url: base_url,
                   token: token,
                   no_chat: true
                 )
      end)

    assert String.contains?(out, "=== Create a new ox-runtime agent ===")
    assert String.contains?(out, "Created agent #{name}")
    assert String.contains?(out, "[preset=chat]")

    {:ok, agent} = OxRuntime.resolve_agent(name)
    {:ok, status} = OxRuntime.agent_status(agent.agent_id)
    assert status.state["system_prompt"] == "You help brainstorm product names."
    :ok = OxRuntime.stop_agent(agent.agent_id)
  end

  test "Live TerminalChat.attach over remote WsClient supports /agents, /status, /prompt, /switch, and /quit",
       %{base_url: base_url, token: token} do
    a1 = unique_name("alpha")
    a2 = unique_name("beta")

    {:ok, %{agent_id: id1}} =
      OxRuntime.create_agent(%{
        "name" => a1,
        "preset" => "chat",
        "prompt" => "Alpha initial purpose.",
        "greeting" => "Hello from Alpha!"
      })

    {:ok, %{agent_id: id2}} =
      OxRuntime.create_agent(%{
        "name" => a2,
        "preset" => "chat",
        "prompt" => "Beta initial purpose.",
        "greeting" => "Hello from Beta!"
      })

    stdin =
      Enum.join(
        [
          "/agents",
          "/prompt Alpha updated durable purpose.",
          "/status",
          "/switch #{a2}",
          "/status",
          "/quit"
        ],
        "\n"
      ) <> "\n"

    out =
      capture_io([input: stdin], fn ->
        assert :ok =
                 OxRuntime.TerminalChat.attach(a1,
                   url: base_url,
                   token: token,
                   since: 0
                 )
      end)

    assert String.contains?(out, "Attached to #{a1} (#{id1})")
    assert String.contains?(out, "* #{a1}")
    assert String.contains?(out, "  #{a2}")
    assert String.contains?(out, "Alpha updated durable purpose.")
    assert String.contains?(out, "Switched to #{a2} (#{id2})")
    assert String.contains?(out, "Beta initial purpose.")

    {:ok, st1} = OxRuntime.agent_status(id1)
    assert st1.state["system_prompt"] == "Alpha updated durable purpose."

    :ok = OxRuntime.stop_agent(id1)
    :ok = OxRuntime.stop_agent(id2)
  end
end
