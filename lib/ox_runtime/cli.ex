defmodule OxRuntime.CLI do
  @moduledoc """
  Non-Mix operator CLI for interacting with a running `ox-runtime` release
  (e.g., inside Kubernetes) over its local Unix Domain Socket.

  Usage:

      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["list"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["upload", "/path/to/agent.wasm"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "<sha256>", "<name>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["status", "<agent_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["send", "<agent_id>", "hello"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["approve", "<agent_id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["deny", "<agent_id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["stop", "<agent_id>"])'

  Connects to `OX_RUNTIME_SOCKET_PATH` or `/data/runtime.sock` by default.
  Override per invocation with `--socket /path/to/runtime.sock`.
  """

  alias OxRuntime.Transport.Client

  @default_socket "/data/runtime.sock"

  @spec main([String.t()]) :: :ok | {:error, term()}
  def main(argv) when is_list(argv) do
    {opts, args, _invalid} =
      OptionParser.parse(argv,
        strict: [socket: :string, from: :string]
      )

    socket_path =
      opts[:socket] ||
        System.get_env("OX_RUNTIME_SOCKET_PATH") ||
        default_socket_path()

    from_addr = opts[:from] || "operator:cli"

    case args do
      ["list"] ->
        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{"type" => "agent.list"}) do
            {:ok, %{"ok" => true, "agents" => agents}} ->
              print_agents(agents)
              :ok

            other ->
              report_error("list", other)
          end
        end)

      ["upload", wasm_path] ->
        case File.read(wasm_path) do
          {:ok, bytes} ->
            b64 = Base.encode64(bytes)

            with_socket(socket_path, fn sock ->
              case Client.request(sock, %{"type" => "artifact.put", "wasm_b64" => b64}, 30_000) do
                {:ok, %{"ok" => true, "sha256" => sha256}} ->
                  IO.puts(sha256)
                  :ok

                other ->
                  report_error("upload", other)
              end
            end)

          {:error, reason} ->
            IO.puts(:stderr, "Failed to read #{wasm_path}: #{inspect(reason)}")
            {:error, reason}
        end

      ["spawn", sha256, name] ->
        spec = %{
          "name" => name,
          "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
          "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 5_000},
          "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
        }

        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{"type" => "agent.spawn", "spec" => spec}, 15_000) do
            {:ok, %{"ok" => true, "agent_id" => agent_id}} ->
              IO.puts(agent_id)
              :ok

            other ->
              report_error("spawn", other)
          end
        end)

      ["status", agent_id] ->
        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{"type" => "agent.status", "agent_id" => agent_id}) do
            {:ok, %{"ok" => true} = reply} ->
              IO.puts(Jason.encode!(Map.drop(reply, ["v", "type", "req_id", "ok"]), pretty: true))
              :ok

            other ->
              report_error("status", other)
          end
        end)

      ["send", agent_id | text_parts] when text_parts != [] ->
        text = Enum.join(text_parts, " ")

        frame = %{
          "type" => "message",
          "id" => OxRuntime.ID.generate("msg"),
          "from" => from_addr,
          "to" => agent_id,
          "kind" => "chat.message",
          "delivery" => "queue",
          "body" => %{"text" => text},
          "ts_ms" => System.system_time(:millisecond)
        }

        with_socket(socket_path, fn sock ->
          case Client.request(sock, frame, 15_000) do
            {:ok, %{"ok" => true}} ->
              IO.puts("ok")
              :ok

            other ->
              report_error("send", other)
          end
        end)

      ["approve", agent_id, effect_id] ->
        send_approval(socket_path, agent_id, effect_id, "allow_once", from_addr)

      ["deny", agent_id, effect_id] ->
        send_approval(socket_path, agent_id, effect_id, "deny", from_addr)

      ["stop", agent_id] ->
        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{"type" => "agent.stop", "agent_id" => agent_id}) do
            {:ok, %{"ok" => true}} ->
              IO.puts("stopped #{agent_id}")
              :ok

            other ->
              report_error("stop", other)
          end
        end)

      _ ->
        IO.puts(:stderr, usage())
        {:error, :invalid_args}
    end
  end

  defp default_socket_path do
    case System.get_env("OX_RUNTIME_DATA_DIR") do
      dir when is_binary(dir) and dir != "" -> Path.join(dir, "runtime.sock")
      _ -> @default_socket
    end
  end

  defp send_approval(socket_path, agent_id, effect_id, decision, from_addr) do
    frame = %{
      "type" => "approval.decision",
      "agent_id" => agent_id,
      "effect_id" => effect_id,
      "decision" => decision,
      "from" => from_addr
    }

    with_socket(socket_path, fn sock ->
      case Client.request(sock, frame, 15_000) do
        {:ok, %{"ok" => true}} ->
          IO.puts("#{decision} #{effect_id}")
          :ok

        other ->
          report_error(decision, other)
      end
    end)
  end

  defp with_socket(socket_path, fun) do
    case Client.connect(socket_path) do
      {:ok, sock} ->
        try do
          fun.(sock)
        after
          Client.close(sock)
        end

      {:error, reason} ->
        IO.puts(:stderr, "Failed to connect to #{socket_path}: #{inspect(reason)}")
        {:error, reason}
    end
  end

  defp print_agents([]) do
    IO.puts("(no agents)")
  end

  defp print_agents(agents) do
    Enum.each(agents, fn a ->
      IO.puts(
        "#{a["agent_id"]}\t#{a["status"]}\tseq=#{a["last_seq"]}\tv=#{a["artifact_version"]}\t#{a["name"] || "-"}"
      )
    end)
  end

  defp report_error(cmd, {:ok, %{"ok" => false, "error" => err}}) do
    IO.puts(:stderr, "#{cmd} failed: #{err}")
    {:error, err}
  end

  defp report_error(cmd, {:error, reason}) do
    IO.puts(:stderr, "#{cmd} failed: #{inspect(reason)}")
    {:error, reason}
  end

  defp report_error(cmd, other) do
    IO.puts(:stderr, "#{cmd} unexpected response: #{inspect(other)}")
    {:error, other}
  end

  defp usage do
    """
    Usage: OxRuntime.CLI.main(args)
      list
      upload <wasm_path>
      spawn <sha256> <name>
      status <agent_id>
      send <agent_id> <text>
      approve <agent_id> <effect_id>
      deny <agent_id> <effect_id>
      stop <agent_id>
    Options:
      --socket PATH   (default: $OX_RUNTIME_SOCKET_PATH or #{@default_socket})
      --from ADDR     (default: operator:cli)
    """
  end
end
