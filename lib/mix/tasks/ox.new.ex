defmodule Mix.Tasks.Ox.New do
  @shortdoc "Create a named ox-runtime agent (interactive wizard or flags) and open live chat"

  @moduledoc """
  Creates a named agent using a built-in safe capability preset (including the
  root `architect` setup agent that helps you design and spawn child agents)
  and immediately opens a live terminal chat session.

  Works against either a local Unix Domain Socket or a remote Kubernetes
  `ox-runtime` pod over authenticated HTTPS/WebSocket (`--url` + `--token`).

  Usage:

      # Interactive wizard (local UDS or $OX_RUNTIME_API_URL):
      mix ox.new

      # Interactive wizard against a remote Kubernetes pod:
      mix ox.new --url https://ox.example.com --token "$OX_RUNTIME_API_TOKEN"

      # Non-interactive creation:
      mix ox.new --name billing-analyst --preset analyst \\
        --prompt "You analyze AWS billing exports using JS/C++23." \\
        --no-chat

  Options:
    --socket PATH          Local UDS path (default: $OX_RUNTIME_SOCKET_PATH or ~/.ox-runtime/runtime.sock)
    --url URL              Remote gateway URL (or $OX_RUNTIME_API_URL)
    --token TOKEN          Bearer token for --url (or $OX_RUNTIME_API_TOKEN)
    --name NAME            Agent name (enables non-interactive mode)
    --preset PRESET        architect | analyst | data-analyst | chat | researcher | aws-operator
    --prompt TEXT          Initial system prompt / purpose
    --model MODEL          LLM model name (default: "default")
    --provider PROVIDER    LLM provider (litellm | openai | anthropic | gemini | xai | grok | custom)
    --allow-hosts CSV      Allowlisted HTTPS hosts (researcher / architect)
    --allow-services CSV   Allowlisted AWS services (aws-operator / architect)
    --allow-s3-prefixes CSV       Allowlisted S3 read/DuckDB prefixes (data-analyst / architect)
    --allow-s3-write-prefixes CSV Allowlisted S3 write prefixes for s3_put (approval-gated by default)
    --allow-regions CSV           Allowlisted AWS regions (aws-operator / data-analyst / architect)
    --no-approval          Disable default approval gates (e.g. actor.spawn)
    --no-chat              Create agent and exit without attaching live chat
    --from ADDR            Operator principal address (local UDS only)
  """

  use Mix.Task

  alias OxRuntime.TerminalChat

  @impl true
  def run(args) do
    {opts, _positional, invalid} =
      OptionParser.parse(args,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          from: :string,
          name: :string,
          preset: :string,
          prompt: :string,
          model: :string,
          provider: :string,
          greeting: :string,
          allow_hosts: :keep,
          allow_services: :keep,
          allow_s3_prefixes: :keep,
          allow_s3_write_prefixes: :keep,
          allow_regions: :keep,
          no_approval: :boolean,
          no_chat: :boolean
        ]
      )

    if invalid != [] do
      Mix.raise("ox.new invalid options: #{inspect(invalid)}")
    end

    case TerminalChat.wizard(opts) do
      :ok -> :ok
      {:error, reason} -> Mix.raise("ox.new failed: #{inspect(reason)}")
    end
  end
end
