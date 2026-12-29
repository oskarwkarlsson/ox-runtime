defmodule OxRuntime.TransportTest do
  use ExUnit.Case, async: false

  alias OxRuntime.Transport.{Client, UnixSocket}

  @echo_wasm Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )

  test "ping, spawn, multi-client streaming, detach and catch-up replay over UDS" do
    sock_path = UnixSocket.socket_path()
    assert File.exists?(sock_path)
    {:ok, stat} = File.stat(sock_path)
    # Owner-only socket permissions (0600)
    assert Bitwise.band(stat.mode, 0o777) == 0o600

    {:ok, c1} = Client.connect(sock_path)
    {:ok, c2} = Client.connect(sock_path)

    on_exit(fn ->
      Client.close(c1)
      Client.close(c2)
    end)

    # Ping
    assert {:ok, %{"ok" => true, "pong" => true}} = Client.request(c1, %{"type" => "ping"})

    # Upload artifact via UDS
    b64 = @echo_wasm |> File.read!() |> Base.encode64()

    assert {:ok, %{"ok" => true, "sha256" => sha256}} =
             Client.request(c1, %{"type" => "artifact.put", "wasm_b64" => b64})

    # Spawn agent via UDS
    spec = %{
      "name" => "uds-echo",
      "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
      "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 2_000},
      "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
    }

    assert {:ok, %{"ok" => true, "agent_id" => agent_id}} =
             Client.request(c1, %{"type" => "agent.spawn", "spec" => spec})

    # Client 1 subscribes to agent events and operator:local messages
    assert {:ok, %{"ok" => true}} =
             Client.request(c1, %{"type" => "subscribe_address", "address" => "operator:local"})

    assert {:ok, %{"ok" => true, "replayed" => replayed}} =
             Client.request(c1, %{"type" => "subscribe", "agent_id" => agent_id, "since_seq" => 0})

    assert replayed >= 1

    # Client 2 sends a message while client 1 watches
    assert {:ok, %{"ok" => true, "delivered" => true}} =
             Client.request(c2, %{
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "delivery" => "queue",
               "body" => %{"text" => "hello over uds"}
             })

    # Client 1 sees the live echo event from the agent
    assert eventually_receive_event(c1, fn ev ->
             ev["type"] == "event" and ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "[turn 1] echo: hello over uds"
           end)

    # Detach client 1, send a second message from client 2, then re-attach with since_seq
    Client.close(c1)

    assert {:ok, %{"ok" => true}} =
             Client.request(c2, %{
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "delivery" => "queue",
               "body" => %{"text" => "while detached"}
             })

    {:ok, c3} = Client.connect(sock_path)
    on_exit(fn -> Client.close(c3) end)

    assert {:ok, %{"ok" => true, "replayed" => missed_count}} =
             Client.request(c3, %{"type" => "subscribe", "agent_id" => agent_id, "since_seq" => 0})

    assert missed_count >= 5

    assert eventually_receive_event(c3, fn ev ->
             ev["type"] == "event" and ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "[turn 2] echo: while detached"
           end)

    # Large frame (> 80 KB) round-trip over raw buffered Transport.Client
    big_text = String.duplicate("x", 80_000)

    assert {:ok, %{"ok" => true}} =
             Client.request(c2, %{
               "type" => "message",
               "from" => "operator:local",
               "to" => agent_id,
               "kind" => "chat.message",
               "delivery" => "queue",
               "body" => %{"text" => big_text}
             })

    assert eventually_receive_event(c3, fn ev ->
             ev["type"] == "event" and ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "[turn 3] echo: " <> big_text
           end)

    # Stop agent via UDS
    assert {:ok, %{"ok" => true, "status" => "terminated"}} =
             Client.request(c2, %{"type" => "agent.stop", "agent_id" => agent_id})
  end

  test "OxRuntime.CLI supports spawn --spec --init and events over UDS" do
    sock_path =
      Path.join(System.tmp_dir!(), "ox_cli_test_#{System.unique_integer([:positive])}.sock")

    {:ok, server} = OxRuntime.Transport.UnixSocket.start_link(socket_path: sock_path, name: nil)

    on_exit(fn ->
      if Process.alive?(server), do: GenServer.stop(server)
      File.rm(sock_path)
    end)

    wasm_path =
      Path.expand(
        "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
        __DIR__
      )

    {:ok, sha256} = OxRuntime.put_artifact(File.read!(wasm_path))

    tmp_dir = Path.join(System.tmp_dir!(), "ox_cli_spec_#{System.unique_integer([:positive])}")
    File.mkdir_p!(tmp_dir)
    on_exit(fn -> File.rm_rf(tmp_dir) end)

    spec_path = Path.join(tmp_dir, "spec.json")
    init_path = Path.join(tmp_dir, "init.json")

    File.write!(
      spec_path,
      Jason.encode!(%{
        "name" => "cli-spec-agent",
        "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
        "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
      })
    )

    File.write!(init_path, Jason.encode!(%{"owner" => "operator:cli"}))

    spawn_out =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "spawn",
                   "--socket",
                   sock_path,
                   "--spec",
                   spec_path,
                   "--init",
                   init_path
                 ])
      end)

    agent_id = String.trim(spawn_out)
    assert String.starts_with?(agent_id, "agt_")

    _ =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok = OxRuntime.CLI.main(["send", "--socket", sock_path, agent_id, "hello", "k8s"])
      end)

    events_out =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main(["events", "--socket", sock_path, agent_id, "--since", "0"])
      end)

    assert events_out =~ "lifecycle.started"
    assert events_out =~ "hello k8s"

    _ =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok = OxRuntime.CLI.main(["stop", "--socket", sock_path, agent_id])
      end)
  end

  defp eventually_receive_event(sock, pred, attempts \\ 20)
  defp eventually_receive_event(_sock, _pred, 0), do: false

  defp eventually_receive_event(sock, pred, attempts) do
    case Client.recv_frame(sock, 1_000) do
      {:ok, frame} ->
        if pred.(frame), do: true, else: eventually_receive_event(sock, pred, attempts - 1)

      {:error, _} ->
        false
    end
  end
end
