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
        [id | _] -> id
        [] -> Mix.raise("Usage: mix ox.chat <agent_id> [--socket PATH] [--since SEQ] [--from ADDR]")
      end

    socket_path =
      opts[:socket] || Path.join(Path.expand("~/.ox-runtime"), "runtime.sock")

    since_seq = Keyword.get(opts, :since, 0)
    from_addr = Keyword.get(opts, :from, "operator:local")

    {:ok, sock} = Client.connect(socket_path)
    {:ok, _} = Client.request(sock, %{"type" => "subscribe_address", "address" => from_addr})

    {:ok, sub} =
      Client.request(sock, %{
        "type" => "subscribe",
        "agent_id" => agent_id,
        "since_seq" => since_seq
      })

    IO.puts("Attached to #{agent_id} as #{from_addr} (replayed #{sub["replayed"] || 0} events). Type /quit to detach.")

    reader_pid = spawn_link(fn -> input_loop(sock, agent_id, from_addr) end)
    render_loop(sock, agent_id, reader_pid)
  end

  defp render_loop(sock, agent_id, reader_pid) do
    case Client.recv_frame(sock, :infinity) do
      {:ok, %{"type" => "event"} = ev} ->
        render_event(ev)
        render_loop(sock, agent_id, reader_pid)

      {:ok, %{"type" => "message", "from" => ^agent_id, "body" => body}} ->
        IO.puts("\nagent> #{Map.get(body, "text", inspect(body))}")
        render_loop(sock, agent_id, reader_pid)

      {:ok, %{"type" => "reply", "ok" => true} = reply} ->
        if status = reply["status"] do
          IO.puts("[status] #{status}")
        end

        if state = reply["state"] do
          IO.puts("[state] #{Jason.encode!(state)}")
        end

        render_loop(sock, agent_id, reader_pid)

      {:ok, %{"type" => "reply", "ok" => false, "error" => err}} ->
        IO.puts("[error] #{err}")
        render_loop(sock, agent_id, reader_pid)

      {:ok, _other} ->
        render_loop(sock, agent_id, reader_pid)

      {:error, :closed} ->
        Process.exit(reader_pid, :normal)
        IO.puts("\nDisconnected.")
    end
  end

  defp render_event(%{"kind" => "stream.delta", "payload" => %{"delta" => delta}}) do
    IO.write(delta)
  end

  defp render_event(%{"kind" => "stream.end"}) do
    IO.puts("")
  end

  defp render_event(%{"kind" => "approval.requested", "seq" => seq, "payload" => p}) do
    IO.puts(
      "\n[##{seq} approval.requested] effect=#{p["effect_id"]} kind=#{p["kind"]} input=#{Jason.encode!(p["input"])}"
    )

    IO.puts("  -> type /approve #{p["effect_id"]} or /deny #{p["effect_id"]}")
  end

  defp render_event(%{"kind" => kind, "seq" => seq, "payload" => payload})
       when kind in ["chat.message", "message.received", "usage.recorded"] do
    if kind == "chat.message" do
      text = get_in(payload, ["body", "text"]) || payload["text"] || Jason.encode!(payload)
      IO.puts("[##{seq} agent] #{text}")
    end
  end

  defp render_event(%{"kind" => kind, "seq" => seq, "payload" => payload}) do
    IO.puts("[##{seq} #{kind}] #{Jason.encode!(payload)}")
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
