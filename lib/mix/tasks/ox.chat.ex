defmodule Mix.Tasks.Ox.Chat do
  @shortdoc "Attach a messaging-first terminal chat session to a running ox-runtime agent"

  @moduledoc """
  Connects to the local `ox-runtime` Unix Domain Socket and opens a terminal chat
  interface backed purely by agent messaging and event subscriptions.

  Usage:

      mix ox.chat <agent_id> [--socket /path/to/runtime.sock] [--since 0] [--from operator:local]

  In-chat commands:
    /steer <text>       send with delivery: "interrupt" (cancels active LLM stream)
    /approve <eff_id>   approve a gated capability request
    /deny <eff_id>      deny a gated capability request
    /pause              pause the agent
    /resume             resume the agent
    /hibernate          hibernate the agent (keeps durable state)
    /stop               permanently terminate the agent
    /status             show lifecycle status and state
    /quit               detach from chat (does NOT stop the agent)
  """

  use Mix.Task

  alias OxRuntime.Transport.Client

  @impl true
  def run(args) do
    {opts, positional, _} =
      OptionParser.parse(args,
        strict: [socket: :string, since: :integer, from: :string]
      )

    agent_id =
      case positional do
        [id | _] ->
          id

        [] ->
          Mix.raise("Usage: mix ox.chat <agent_id> [--socket PATH] [--since SEQ] [--from ADDR]")
      end

    socket_path =
      opts[:socket] ||
        System.get_env("OX_RUNTIME_SOCKET_PATH") ||
        Path.join(Path.expand("~/.ox-runtime"), "runtime.sock")

    since_seq = Keyword.get(opts, :since, 0)
    from_addr = Keyword.get(opts, :from, "operator:local")

    case Client.connect(socket_path) do
      {:ok, sock} ->
        case Client.request(sock, %{
               "type" => "subscribe",
               "agent_id" => agent_id,
               "since_seq" => since_seq
             }) do
          {:ok, %{"ok" => true} = sub} ->
            IO.puts(
              "Attached to #{agent_id} as #{from_addr} (replayed #{sub["replayed"] || 0} events). Type /quit to detach."
            )

            reader_pid = spawn_link(fn -> input_loop(sock, agent_id, from_addr) end)
            render_loop(sock, agent_id, reader_pid, %{streamed: false})

          {:ok, %{"error" => err}} ->
            Client.close(sock)
            Mix.raise("Failed to subscribe to #{agent_id}: #{err}")

          {:error, reason} ->
            Client.close(sock)
            Mix.raise("Failed to subscribe to #{agent_id}: #{inspect(reason)}")
        end

      {:error, reason} ->
        Mix.raise("Failed to connect to #{socket_path}: #{inspect(reason)}")
    end
  end

  defp render_loop(sock, agent_id, reader_pid, ui) do
    case Client.recv_frame(sock, :infinity) do
      {:ok, %{"type" => "event"} = ev} ->
        next_ui = render_event(ev, ui)
        render_loop(sock, agent_id, reader_pid, next_ui)

      {:ok, %{"type" => "reply", "ok" => true} = reply} ->
        if status = reply["status"] do
          IO.puts("[status] #{status}")
        end

        if state = reply["state"] do
          IO.puts("[state] #{Jason.encode!(state)}")
        end

        render_loop(sock, agent_id, reader_pid, ui)

      {:ok, %{"type" => "reply", "ok" => false, "error" => err}} ->
        IO.puts("[error] #{err}")
        render_loop(sock, agent_id, reader_pid, ui)

      {:ok, %{"type" => "error", "error" => err} = frame} ->
        detail = frame["detail"]
        IO.puts("[error] #{err}#{if detail, do: ": #{detail}", else: ""}")
        render_loop(sock, agent_id, reader_pid, ui)

      {:ok, _other} ->
        render_loop(sock, agent_id, reader_pid, ui)

      {:error, :closed} ->
        Process.exit(reader_pid, :normal)
        IO.puts("\nDisconnected.")

      {:error, reason} ->
        Process.exit(reader_pid, :normal)
        IO.puts("\nDisconnected (#{inspect(reason)}).")
    end
  end

  defp render_event(%{"kind" => "stream.delta", "payload" => %{"delta" => delta}}, ui) do
    IO.write(delta)
    %{ui | streamed: true}
  end

  defp render_event(%{"kind" => "stream.end"}, ui) do
    if ui.streamed do
      IO.puts("")
    end

    ui
  end

  defp render_event(%{"kind" => "approval.requested", "seq" => seq, "payload" => p}, ui) do
    IO.puts(
      "\n[##{seq} approval.requested] effect=#{p["effect_id"]} kind=#{p["kind"]} input=#{Jason.encode!(p["input"])}"
    )

    IO.puts("  -> type /approve #{p["effect_id"]} or /deny #{p["effect_id"]}")
    ui
  end

  defp render_event(%{"kind" => "chat.message", "seq" => seq, "payload" => payload}, ui) do
    if ui.streamed do
      # Finalized message already streamed token-by-token above; avoid duplicate output.
      %{ui | streamed: false}
    else
      text = get_in(payload, ["body", "text"]) || payload["text"] || Jason.encode!(payload)
      IO.puts("[##{seq} agent] #{text}")
      ui
    end
  end

  defp render_event(
         %{"kind" => "message.received", "payload" => %{"kind" => "effect.result"}},
         ui
       ) do
    # Do not reset ui.streamed on the effect.result that immediately precedes the finalized chat.message.
    ui
  end

  defp render_event(%{"kind" => "message.received"}, ui) do
    %{ui | streamed: false}
  end

  defp render_event(%{"kind" => "usage.recorded"}, ui), do: ui

  defp render_event(%{"kind" => kind, "seq" => seq, "payload" => payload}, ui) do
    IO.puts("[##{seq} #{kind}] #{Jason.encode!(payload)}")
    ui
  end

  defp input_loop(sock, agent_id, from_addr) do
    case IO.gets("you> ") do
      :eof ->
        Client.close(sock)

      line when is_binary(line) ->
        trimmed = String.trim(line)

        cond do
          trimmed == "/quit" ->
            Client.close(sock)

          trimmed == "/pause" ->
            _ = Client.send_frame(sock, %{"type" => "agent.pause", "agent_id" => agent_id})
            input_loop(sock, agent_id, from_addr)

          trimmed == "/resume" ->
            _ = Client.send_frame(sock, %{"type" => "agent.resume", "agent_id" => agent_id})
            input_loop(sock, agent_id, from_addr)

          trimmed == "/hibernate" ->
            _ = Client.send_frame(sock, %{"type" => "agent.hibernate", "agent_id" => agent_id})
            input_loop(sock, agent_id, from_addr)

          trimmed == "/stop" ->
            _ = Client.send_frame(sock, %{"type" => "agent.stop", "agent_id" => agent_id})
            input_loop(sock, agent_id, from_addr)

          trimmed == "/status" ->
            _ = Client.send_frame(sock, %{"type" => "agent.status", "agent_id" => agent_id})
            input_loop(sock, agent_id, from_addr)

          String.starts_with?(trimmed, "/approve ") ->
            eff_id = trimmed |> String.trim_leading("/approve ") |> String.trim()

            _ =
              Client.send_frame(sock, %{
                "type" => "approval.decision",
                "agent_id" => agent_id,
                "effect_id" => eff_id,
                "decision" => "allow_once",
                "from" => from_addr
              })

            input_loop(sock, agent_id, from_addr)

          String.starts_with?(trimmed, "/deny ") ->
            eff_id = trimmed |> String.trim_leading("/deny ") |> String.trim()

            _ =
              Client.send_frame(sock, %{
                "type" => "approval.decision",
                "agent_id" => agent_id,
                "effect_id" => eff_id,
                "decision" => "deny",
                "from" => from_addr
              })

            input_loop(sock, agent_id, from_addr)

          String.starts_with?(trimmed, "/steer ") ->
            text = trimmed |> String.trim_leading("/steer ") |> String.trim()
            send_chat(sock, agent_id, from_addr, text, "interrupt")
            input_loop(sock, agent_id, from_addr)

          trimmed == "" ->
            input_loop(sock, agent_id, from_addr)

          true ->
            send_chat(sock, agent_id, from_addr, trimmed, "queue")
            input_loop(sock, agent_id, from_addr)
        end
    end
  end

  defp send_chat(sock, agent_id, from_addr, text, delivery) do
    _ =
      Client.send_frame(sock, %{
        "type" => "message",
        "id" => OxRuntime.ID.generate("msg"),
        "from" => from_addr,
        "to" => agent_id,
        "kind" => "chat.message",
        "delivery" => delivery,
        "body" => %{"text" => text},
        "ts_ms" => System.system_time(:millisecond)
      })
  end
end
