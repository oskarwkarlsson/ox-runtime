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

    assert_receive {:ox_event, %{"kind" => "stream.delta", "persisted" => false, "payload" => %{"delta" => "Hello "}}},
                   2_000

    assert_receive {:ox_event, %{"kind" => "stream.delta", "persisted" => false, "payload" => %{"delta" => "mock!"}}},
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
    assert_receive {:ox_event, %{"kind" => "stream.delta", "payload" => %{"delta" => "thinking"}}}, 2_000

    # Steer mid-flight!
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "pivot", "interrupt"))

    assert_receive {:ox_event, %{"kind" => "effect.cancelled"}}, 2_000
    assert_receive {:ox_message, %{"body" => %{"text" => "Hello from mock! (pivot)"}}}, 2_000
    refute_receive {:ox_message, %{"body" => %{"text" => "should-be-cancelled"}}}, 200
  end

  test "inline approval.requested gates http.request until allow/deny", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

    {:ok, port} = :inet.port(listen)

    server_pid =
      spawn_link(fn ->
        case :gen_tcp.accept(listen, 5_000) do
          {:ok, sock} ->
            _ = :gen_tcp.recv(sock, 0, 1_000)
            body = "mock-ok"
            resp = "HTTP/1.1 200 OK\r\ncontent-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"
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
        "allow_methods" => ["GET"],
        "allow_insecure_http" => true,
        "allow_private_ips" => true
      })

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    # Approve path
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "fetch http://127.0.0.1:#{port}/a"))

    assert_receive {:ox_event,
                    %{"kind" => "approval.requested", "payload" => %{"effect_id" => eff_1}}},
                   2_000

    assert :ok = OxRuntime.resolve_approval(agent_id, eff_1, "allow_once", "operator:local")

    assert_receive {:ox_message, %{"body" => %{"text" => "http.request approved and completed"}}},
                   2_000

    # Deny path
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "fetch http://127.0.0.1:#{port}/b"))

    assert_receive {:ox_event,
                    %{"kind" => "approval.requested", "payload" => %{"effect_id" => eff_2}}},
                   2_000

    assert :ok = OxRuntime.resolve_approval(agent_id, eff_2, "deny", "operator:local")

    assert_receive {:ox_message, %{"body" => %{"text" => "http.request was denied by operator"}}},
                   2_000
  end
end
