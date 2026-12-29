defmodule OxRuntimeTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{EventBus, Store, TimerWheel}

  @wasm_path Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )

  setup_all do
    wasm_bytes = File.read!(@wasm_path)
    {:ok, sha256} = OxRuntime.put_artifact(wasm_bytes)
    %{wasm_bytes: wasm_bytes, sha256: sha256}
  end

  defp base_spec(sha256, overrides \\ %{}) do
    Map.merge(
      %{
        "name" => "echo-test",
        "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
        "limits" => %{
          "max_fuel_per_step" => 20_000_000,
          "max_step_wall_ms" => 2_000
        },
        "capabilities" => %{
          "actor.send" => %{"allow" => ["operator:*", "agt_*"]},
          "timer.schedule" => %{"max_pending" => 8},
          "actor.spawn" => %{"allow" => true}
        }
      },
      overrides
    )
  end

  defp msg(agent_id, text, from \\ "operator:local") do
    %{
      "v" => 0,
      "type" => "message",
      "id" => OxRuntime.ID.generate("msg"),
      "from" => from,
      "to" => agent_id,
      "kind" => "chat.message",
      "delivery" => "queue",
      "body" => %{"text" => text},
      "ts_ms" => System.system_time(:millisecond)
    }
  end

  test "spawn, echo messaging, and event subscription replay", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256), %{"owner" => "operator:local"})
    {:ok, _} = OxRuntime.subscribe(agent_id)
    on_exit(fn -> OxRuntime.unsubscribe(agent_id) end)

    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "hello world"))

    assert_receive {:ox_message,
                    %{"from" => ^agent_id, "body" => %{"text" => "[turn 1] echo: hello world"}}},
                   2_000

    assert {:ok, %{"turn" => 1} = state} =
             OxRuntime.agent_status(agent_id) |> then(fn {:ok, s} -> {:ok, s.state} end)

    assert state["last_message"] == "hello world"

    # Replay from seq 0 includes lifecycle.started and message events
    events = OxRuntime.events(agent_id, 0)
    kinds = Enum.map(events, & &1["kind"])
    assert "lifecycle.started" in kinds
    assert "message.received" in kinds
    assert "chat.message" in kinds
  end

  test "hibernate and rehydrate preserves checkpointed state", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "first"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 1] echo: first"}}}, 2_000

    assert :ok = OxRuntime.hibernate_agent(agent_id)
    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)
    assert {:ok, %{status: "hibernated"}} = Store.get_agent(agent_id)

    # Next message wakes the agent seamlessly with turn counter preserved
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "second"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 2] echo: second"}}}, 2_000

    kinds = OxRuntime.events(agent_id, 0) |> Enum.map(& &1["kind"])
    assert "lifecycle.hibernated" in kinds
    assert "lifecycle.woken" in kinds
  end

  test "infinite loop is interrupted by fuel cap without corrupting state", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    spec =
      base_spec(sha256, %{
        "limits" => %{"max_fuel_per_step" => 2_000_000, "max_step_wall_ms" => 2_000}
      })

    {:ok, agent_id} = OxRuntime.spawn_agent(spec)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "before loop"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 1] echo: before loop"}}}, 2_000

    assert {:error, :fuel_exhausted} = OxRuntime.send_message(agent_id, msg(agent_id, "loop"))

    # Checkpoint must still be at turn 1 and the agent must remain responsive.
    assert {:ok, %{state: %{"turn" => 1}}} = OxRuntime.agent_status(agent_id)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "after loop"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 2] echo: after loop"}}}, 2_000

    kinds = OxRuntime.events(agent_id, 0) |> Enum.map(& &1["kind"])
    assert "step.faulted" in kinds
  end

  test "WASM trap is caught cleanly and preserves last good checkpoint", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "safe"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 1] echo: safe"}}}, 2_000

    assert {:error, :wasm_trap} = OxRuntime.send_message(agent_id, msg(agent_id, "trap"))
    assert {:ok, %{state: %{"turn" => 1}}} = OxRuntime.agent_status(agent_id)
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "recovered"))
    assert_receive {:ox_message, %{"body" => %{"text" => "[turn 2] echo: recovered"}}}, 2_000
  end

  test "capability denial and child attenuation enforcement", %{sha256: sha256} do
    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))

    # http.request is NOT granted in base_spec
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "http https://example.com"))

    # actor.spawn requests http.request which parent does NOT hold
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "spawn"))

    denials =
      OxRuntime.events(agent_id, 0)
      |> Enum.filter(&(&1["kind"] == "capability.denied"))

    assert length(denials) == 2
    assert Enum.any?(denials, &(&1["payload"]["kind"] == "http.request"))
    assert Enum.any?(denials, &(&1["payload"]["kind"] == "actor.spawn"))
  end

  test "durable timer survives hibernation and wakes agent on fire", %{sha256: sha256} do
    :ok = EventBus.subscribe_address("operator:local")
    on_exit(fn -> EventBus.unsubscribe_address("operator:local") end)

    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "schedule 120 ping-from-future"))

    assert_receive {:ox_message,
                    %{
                      "body" => %{"text" => "[turn 1] scheduled timer in 120ms: ping-from-future"}
                    }},
                   2_000

    # Hibernate immediately before the timer fires
    assert :ok = OxRuntime.hibernate_agent(agent_id)
    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)

    # Simulate reboot timer reload and wait for wakeup
    :ok = TimerWheel.reload()

    assert_receive {:ox_message,
                    %{"body" => %{"text" => "[turn 2] timer fired: ping-from-future"}}},
                   2_000
  end

  test "live artifact upgrade runs migrate() and preserves identity/state", %{sha256: sha256} do
    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))
    assert :ok = OxRuntime.send_message(agent_id, msg(agent_id, "persist me"))
    assert :ok = OxRuntime.upgrade_agent(agent_id, sha256, "0.2.0")

    assert {:ok, status} = OxRuntime.agent_status(agent_id)
    assert status.artifact_version == "0.2.0"
    assert status.state["turn"] == 1
    assert status.state["migrated_from"] == "0.1.0"
  end

  test "stop_agent terminates actor and prevents rehydration", %{sha256: sha256} do
    {:ok, agent_id} = OxRuntime.spawn_agent(base_spec(sha256))
    assert :ok = OxRuntime.stop_agent(agent_id)
    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)
    assert {:ok, %{status: "terminated"}} = Store.get_agent(agent_id)

    assert {:error, :agent_terminated} =
             OxRuntime.send_message(agent_id, msg(agent_id, "after stop"))
  end

  test "recursive capability attenuation blocks nested host/service/model escalation" do
    parent = %{
      "http.request" => %{"allow_hosts" => ["api.example.com"], "allow_methods" => ["GET"]},
      "aws.request" => %{"allow_services" => ["s3"], "allow_regions" => ["us-east-1"]},
      "llm.invoke" => %{"models" => ["gpt-4o-mini"], "max_tokens_per_call" => 512}
    }

    assert OxRuntime.CapabilityProxy.attenuate_ok?(parent, %{
             "http.request" => %{"allow_hosts" => ["api.example.com"], "allow_methods" => ["GET"]}
           })

    refute OxRuntime.CapabilityProxy.attenuate_ok?(parent, %{
             "http.request" => %{"allow_hosts" => ["evil.com"], "allow_methods" => ["GET"]}
           })

    refute OxRuntime.CapabilityProxy.attenuate_ok?(parent, %{
             "aws.request" => %{"allow_services" => ["iam"], "allow_regions" => ["us-east-1"]}
           })

    refute OxRuntime.CapabilityProxy.attenuate_ok?(parent, %{
             "llm.invoke" => %{"models" => ["o1-pro"], "max_tokens_per_call" => 512}
           })

    refute OxRuntime.CapabilityProxy.attenuate_ok?(parent, %{
             "llm.invoke" => %{"models" => ["gpt-4o-mini"], "max_tokens_per_call" => 4096}
           })
  end

  test "test config isolates database to /tmp/ox_runtime_test and precompiles artifacts", %{
    sha256: sha256
  } do
    assert Application.fetch_env!(:ox_runtime, :data_dir) =~ "ox_runtime_test"

    assert {:ok, %{engine: _, serialized: serialized}} =
             OxRuntime.ArtifactCache.get_engine_and_serialized(sha256)

    assert is_binary(serialized) and byte_size(serialized) > 0
  end
end
