defmodule Mix.Tasks.Ox.Chat do
  @shortdoc "Attach a live terminal chat session to a running ox-runtime agent by name or ID"

  @moduledoc """
  Connects to a local `ox-runtime` Unix Domain Socket or a remote Kubernetes
  gateway (`--url` + `--token`) and opens a live messaging-first terminal chat
  session backed by agent event subscriptions.

  Usage:

      mix ox.chat <name-or-id-or-#channel> [--socket /path/to/runtime.sock] [--since 0]
      mix ox.chat architect --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"
      mix ox.chat #finops --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"

  In-chat commands:
    /channels           list visible persisted channels
    /join <#name|id>    join & switch into a multi-user/multi-agent channel
    /members            list members & trigger modes in the active channel
    /invite <m> [mode]  invite agent or user into channel (auto|always|mention|muted)
    /agents             list all agents on this runtime
    /switch <name|id>   switch live chat to another agent by name or ID
    /prompt <text>      update this agent's durable system prompt / purpose
    /steer <text>       send with delivery: "interrupt" (cancels active LLM stream)
    /approve [eff_id]   approve a gated capability request (defaults to latest pending)
    /deny [eff_id]      deny a gated capability request
    /pause /resume      pause or resume the agent
    /hibernate          hibernate the agent (keeps durable state)
    /stop               permanently terminate the agent
    /status             show lifecycle status, purpose, pending approvals, and spend
    /help               show command help
    /quit               detach from chat (does NOT stop the agent)
  """

  use Mix.Task

  alias OxRuntime.TerminalChat

  @impl true
  def run(args) do
    {opts, positional, invalid} =
      OptionParser.parse(args,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          since: :integer,
          from: :string
        ]
      )

    if invalid != [] do
      Mix.raise("ox.chat invalid options: #{inspect(invalid)}")
    end

    if is_integer(opts[:since]) and opts[:since] < 0 do
      Mix.raise("ox.chat --since must be >= 0")
    end

    target =
      case positional do
        [id_or_name | _] ->
          id_or_name

        [] ->
          Mix.raise(
            "Usage: mix ox.chat <name-or-id> [--socket PATH | --url URL --token TOKEN] [--since SEQ]"
          )
      end

    case TerminalChat.attach(target, opts) do
      :ok -> :ok
      {:error, reason} -> Mix.raise("ox.chat failed: #{inspect(reason)}")
    end
  end
end
