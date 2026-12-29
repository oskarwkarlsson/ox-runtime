defmodule OxRuntime.LlmAndApprovalTest do
  use ExUnit.Case, async: false

  alias OxRuntime.EventBus

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )

  defmodule MockStreamingProvider do
    @behaviour OxRuntime.LlmProvider

    @impl true
    def stream_complete(input, emit_delta_fn, _opts) do
      last_user =
        input
        |> Map.get("messages", [])
        |> Enum.reverse()
        |> Enum.find(&(&1["role"] == "user"))
        |> case do
          %{"content" => c} -> c
          _ -> ""
        end

      if last_user == "slow" do
        emit_delta_fn.("thinking")
        Process.sleep(5_000)
        {:ok, %{text: "should-be-cancelled", model: "mock-1", input_tokens: 10, output_tokens: 5}}
      else
        emit_delta_fn.("Hello ")
        emit_delta_fn.("from ")
        emit_delta_fn.("mock!")

        {:ok,
         %{
           text: "Hello from mock! (#{last_user})",
           model: "mock-1",
           input_tokens: 12,
           output_tokens: 6
         }}
      end
    end
  end

  setup do
    prev = Application.get_env(:ox_runtime, :llm_provider)
    Application.put_env(:ox_runtime, :llm_provider, MockStreamingProvider)

    on_exit(fn ->
      if prev do
        Application.put_env(:ox_runtime, :llm_provider, prev)
      else
        Application.delete_env(:ox_runtime, :llm_provider)
      end
    end)

    {:ok, sha256} = @chat_wasm |> File.read!() |> OxRuntime.put_artifact()
    %{sha256: sha256}
  end

  defp chat_spec(sha256) do
    %{
      "name" => "chat-test",
      "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
      "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 2_000},
      "capabilities" => %{
        "llm.invoke" => %{"models" => ["default"]},
        "actor.send" => %{"allow" => ["operator:*"]},
        "http.request" => %{"allow_hosts" => ["example.com"]},
        "approval.required_for" => ["http.request"]
      }
    }
  end

  defp msg(agent_id, text, delivery \\ "queue") do
    %{
      "v" => 0,
      "type" => "message",
      "id" => OxRuntime.ID.generate("msg"),
      "from" => "operator:local",
      "to" => agent_id,
      "kind" => "chat.message",
      "delivery" => delivery,
      "body" => %{"text" => text},
      "ts_ms" => System.system_time(:millisecond)
    }
  end

  test "streaming llm.invoke forwards ephemeral deltas and completes turn", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(chat_spec(sha256))
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "hi"))

    assert_receive {:ox_event,
                    %{
                      "kind" => "stream.delta",
                      "persisted" => false,
                      "payload" => %{"delta" => "Hello "}
                    }},
                   2_000

    assert_receive {:ox_event,
                    %{
                      "kind" => "stream.delta",
                      "persisted" => false,
                      "payload" => %{"delta" => "mock!"}
                    }},
                   2_000

    assert_receive {:ox_event, %{"kind" => "stream.end", "persisted" => false}}, 2_000

    assert_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (hi)"}}}, 2_000

    # Ephemeral stream.delta must NOT bloat the durable event log.
    persisted_kinds = OxRuntime.events(agent_id, 0) |> Enum.map(& &1["kind"])
    refute "stream.delta" in persisted_kinds
    assert "usage.recorded" in persisted_kinds
  end

  test "delivery: interrupt cancels in-flight LLM stream immediately", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(chat_spec(sha256))
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "slow"))

    assert_receive {:ox_event,
                    %{"kind" => "stream.delta", "payload" => %{"delta" => "thinking"}}},
                   2_000

    # Steer mid-flight!
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "pivot", "interrupt"))

    assert_receive {:ox_event, %{"kind" => "effect.cancelled"}}, 2_000
    assert_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (pivot)"}}}, 2_000
    refute_receive {:ox_message, %{"body" => %{"text" => "should-be-cancelled"}}}, 200
  end

  test "inline approval.requested gates http.request until allow/deny and survives hibernate", %{
    sha256: sha256
  } do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    Application.put_env(:ox_runtime, :allow_insecure_http, true)
    Application.put_env(:ox_runtime, :allow_private_ips, true)

    on_exit(fn ->
      Application.put_env(:ox_runtime, :allow_insecure_http, false)
      Application.put_env(:ox_runtime, :allow_private_ips, false)
    end)

    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)

    server_pid =
      spawn_link(fn ->
        case :gen_tcp.accept(listen, 5_000) do
          {:ok, sock} ->
            _ = :gen_tcp.recv(sock, 0, 1_000)
            body = "mock-ok"

            resp =
              "HTTP/1.1 200 OK\r\ncontent-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"

            _ = :gen_tcp.send(sock, resp)
            :gen_tcp.close(sock)

          _ ->
            :ok
        end

        :gen_tcp.close(listen)
      end)

    on_exit(fn ->
      if Process.alive?(server_pid), do: Process.exit(server_pid, :kill)
    end)

    spec =
      put_in(chat_spec(sha256), ["capabilities", "http.request"], %{
        "allow_hosts" => ["127.0.0.1"],
        "allow_methods" => ["GET"]
      })

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    # Approve path (including durable persistence across hibernate + rehydrate!)
    assert :ok =
             OxRuntime.send_message(agent_id, msg(agent_id, "fetch http://127.0.0.1:#{port}/a"))

    assert_receive {:ox_event,
                    %{"kind" => "approval.requested", "payload" => %{"effect_id" => eff_1}}},
                   2_000

    assert [%{"effect_id" => ^eff_1}] = OxRuntime.list_approvals(agent_id)
    assert :ok = OxRuntime.hibernate_agent(agent_id)
    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)

    # Rehydrate via resolve_approval and execute asynchronously
    assert :ok = OxRuntime.resolve_approval(agent_id, eff_1, "allow_once", "operator:local")

    assert_receive {:ox_message, %{"body" => %{"text" => "http.request approved and completed"}}},
                   2_000

    assert [] = OxRuntime.list_approvals(agent_id)

    # Deny path
    assert :ok =
             OxRuntime.send_message(agent_id, msg(agent_id, "fetch http://127.0.0.1:#{port}/b"))

    assert_receive {:ox_event,
                    %{"kind" => "approval.requested", "payload" => %{"effect_id" => eff_2}}},
                   2_000

    assert :ok = OxRuntime.resolve_approval(agent_id, eff_2, "deny", "operator:local")

    assert_receive {:ox_message, %{"body" => %{"text" => "http.request was denied by operator"}}},
                   2_000
  end

  test "delivery: queue buffers messages while an LLM task is in flight", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(chat_spec(sha256))
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "slow"))

    assert_receive {:ox_event,
                    %{"kind" => "stream.delta", "payload" => %{"delta" => "thinking"}}},
                   2_000

    # Normal queued message must NOT interrupt or overlap while LLM is active
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "queued-after", "queue"))
    assert_receive {:ox_event, %{"kind" => "message.queued"}}, 1_000

    # Now interrupt to verify cancellation clears the slow call cleanly
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "steer-now", "interrupt"))
    assert_receive {:ox_event, %{"kind" => "effect.cancelled"}}, 2_000
    assert_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (steer-now)"}}}, 2_000
  end

  test "llm.invoke enforces model allowlist and max_tokens_per_call", %{sha256: sha256} do
    spec =
      chat_spec(sha256)
      |> put_in(["capabilities", "llm.invoke"], %{
        "models" => ["only-this-model"],
        "max_tokens_per_call" => 128
      })

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "hi"))

    denials =
      OxRuntime.events(agent_id, 0)
      |> Enum.filter(&(&1["kind"] == "capability.denied"))

    assert length(denials) >= 1
    assert Enum.any?(denials, &(&1["payload"]["kind"] == "llm.invoke"))
  end

  test "end-to-end aws.request, auto-approved http.request, kv.put/get, and malformed guest input",
       %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    Application.put_env(:ox_runtime, :allow_insecure_http, true)
    Application.put_env(:ox_runtime, :allow_private_ips, true)

    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)

    server_pid =
      spawn_link(fn ->
        loop = fn loop ->
          case :gen_tcp.accept(listen, 5_000) do
            {:ok, sock} ->
              case :gen_tcp.recv(sock, 0, 1_000) do
                {:ok, req} ->
                  body =
                    if String.contains?(req, "authorization: aws4-hmac-sha256") or
                         String.contains?(String.downcase(req), "authorization: aws4-hmac-sha256"),
                       do: "aws-signed-ok",
                       else: "http-plain-ok"

                  resp =
                    "HTTP/1.1 200 OK\r\ncontent-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"

                  _ = :gen_tcp.send(sock, resp)

                _ ->
                  :ok
              end

              :gen_tcp.close(sock)
              loop.(loop)

            _ ->
              :gen_tcp.close(listen)
          end
        end

        loop.(loop)
      end)

    prev_creds = Application.get_env(:ox_runtime, :aws_credentials_provider)
    prev_ep = Application.get_env(:ox_runtime, :aws_endpoint_override)

    Application.put_env(
      :ox_runtime,
      :aws_credentials_provider,
      OxRuntime.EgressAndAwsTest.MockAwsCreds
    )

    Application.put_env(:ox_runtime, :aws_endpoint_override, "http://127.0.0.1:#{port}")

    on_exit(fn ->
      :gen_tcp.close(listen)
      if Process.alive?(server_pid), do: Process.exit(server_pid, :kill)
      Application.put_env(:ox_runtime, :allow_insecure_http, false)
      Application.put_env(:ox_runtime, :allow_private_ips, false)

      if prev_creds,
        do: Application.put_env(:ox_runtime, :aws_credentials_provider, prev_creds),
        else: Application.delete_env(:ox_runtime, :aws_credentials_provider)

      if prev_ep,
        do: Application.put_env(:ox_runtime, :aws_endpoint_override, prev_ep),
        else: Application.delete_env(:ox_runtime, :aws_endpoint_override)
    end)

    spec = %{
      "name" => "e2e-chat",
      "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
      "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 2_000},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "kv" => %{"max_bytes" => 1024},
        "http.request" => %{"allow_hosts" => ["127.0.0.1"], "allow_methods" => ["GET"]},
        "aws.request" => %{
          "allow_services" => ["s3"],
          "allow_methods" => ["GET"],
          "allow_path_prefixes" => ["/bucket/agent/"]
        }
      }
    }

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)

    # 1. Auto-approved http.request round-trip
    assert :ok =
             OxRuntime.send_message(
               agent_id,
               msg(agent_id, "fetch http://127.0.0.1:#{port}/ping")
             )

    assert_receive {:ox_message, %{"body" => %{"text" => "http ok: http-plain-ok"}}}, 2_000

    # 2. End-to-end aws.request round-trip
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "aws s3 /bucket/agent/doc.txt"))
    assert_receive {:ox_message, %{"body" => %{"text" => "aws ok: aws-signed-ok"}}}, 2_000

    # 3. Real kv.put + kv.get round-trip
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "kvput greeting hello"))
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "kvget greeting"))
    assert_receive {:ox_message, %{"body" => %{"text" => "kv=\"hello\""}}}, 2_000

    # 4. Malformed kv.put input does NOT crash AgentServer
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "badkv"))
    assert {:ok, %{agent_id: ^agent_id}} = OxRuntime.agent_status(agent_id)
  end

  test "budget_usd persists across hibernation and blocks further llm.invoke calls", %{
    sha256: sha256
  } do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    spec = put_in(chat_spec(sha256), ["limits", "budget_usd"], 0.0001)
    {:ok, agent_id} = OxRuntime.spawn_agent(spec)
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    # First turn spends 12*3e-6 + 6*15e-6 = 0.000126 USD (> 0.0001 budget)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "first"))
    assert_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (first)"}}}, 2_000

    # Hibernate & rehydrate: spent_usd must NOT reset to 0.0
    assert :ok = OxRuntime.hibernate_agent(agent_id)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "second"))
    assert_receive {:ox_event, %{"kind" => "budget.exceeded"}}, 2_000
    refute_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (second)"}}}, 200
  end

  test "concurrent agents with identical effect_ids keep isolated pending approvals", %{
    sha256: sha256
  } do
    {:ok, a1} = OxRuntime.spawn_agent(chat_spec(sha256))
    {:ok, a2} = OxRuntime.spawn_agent(chat_spec(sha256))

    # Both chat_agent instances emit "eff_http_1" on turn 1
    assert :ok = OxRuntime.send_message(a1, msg(a1, "fetch https://example.com/agent-1"))
    assert :ok = OxRuntime.send_message(a2, msg(a2, "fetch https://example.com/agent-2"))

    assert [%{"effect_id" => "eff_http_1", "input" => %{"url" => "https://example.com/agent-1"}}] =
             OxRuntime.list_approvals(a1)

    assert [%{"effect_id" => "eff_http_1", "input" => %{"url" => "https://example.com/agent-2"}}] =
             OxRuntime.list_approvals(a2)

    # Denying a1's eff_http_1 must NOT delete a2's eff_http_1
    assert :ok = OxRuntime.resolve_approval(a1, "eff_http_1", "deny", "operator:local")
    assert [] = OxRuntime.list_approvals(a1)

    assert [%{"effect_id" => "eff_http_1", "input" => %{"url" => "https://example.com/agent-2"}}] =
             OxRuntime.list_approvals(a2)
  end
end
