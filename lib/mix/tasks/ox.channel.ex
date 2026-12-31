defmodule Mix.Tasks.Ox.Channel do
  @shortdoc "Create, list, invite members to, or join persisted multi-user/multi-agent channels"

  @moduledoc """
  Manage persisted `ox-runtime` channels over local UDS or a remote Kubernetes
  gateway (`--url` + `--token` or `OX_RUNTIME_API_URL` + `OX_RUNTIME_API_TOKEN`).

  Usage:

      # Create a channel with agents and immediately attach live chat:
      mix ox.channel create finops --agents gemini-analyst,architect --topic "Lakehouse & billing"

      # Create without attaching:
      mix ox.channel create general --agents architect --no-chat

      # List visible channels:
      mix ox.channel list

      # Invite an agent or human principal into a channel:
      mix ox.channel invite finops data-analyst --trigger mention
      mix ox.channel invite finops user:bob

      # Join live terminal chat in a channel (equivalent to `mix ox.chat #finops`):
      mix ox.channel join finops
  """

  use Mix.Task

  alias OxRuntime.Gateway.WsClient
  alias OxRuntime.TerminalChat
  alias OxRuntime.Transport.Client

  @impl true
  def run(args) do
    {opts, positional, invalid} =
      OptionParser.parse(args,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          from: :string,
          topic: :string,
          private: :boolean,
          agents: :keep,
          members: :keep,
          trigger: :string,
          max_hops: :integer,
          since: :integer,
          no_chat: :boolean
        ]
      )

    if invalid != [] do
      Mix.raise("ox.channel invalid options: #{inspect(invalid)}")
    end

    if is_integer(opts[:since]) and opts[:since] < 0 do
      Mix.raise("ox.channel --since must be a non-negative integer")
    end

    from_addr =
      case opts[:from] do
        s when is_binary(s) ->
          if String.trim(s) == "", do: "operator:local", else: String.trim(s)

        _ ->
          "operator:local"
      end

    case positional do
      ["list"] ->
        with_conn(opts, fn conn ->
          case do_req(conn, %{"type" => "channel.list", "from" => from_addr}) do
            {:ok, %{"ok" => true, "channels" => []}} ->
              IO.puts("(no channels)")

            {:ok, %{"ok" => true, "channels" => channels}} ->
              Enum.each(channels, fn ch ->
                m = Enum.map_join(ch["members"] || [], ", ", & &1["display_name"])

                IO.puts(
                  "##{ch["name"]}\t(#{ch["channel_id"]})\t#{ch["visibility"]}\tmsgs=#{ch["last_seq"]}\t[#{m}]"
                )
              end)

            other ->
              Mix.raise("ox.channel list failed: #{inspect(other)}")
          end
        end)

      ["create", name] ->
        agents = csv_values(opts, :agents)
        members = csv_values(opts, :members)

        frame =
          %{
            "type" => "channel.create",
            "from" => from_addr,
            "name" => name,
            "topic" => opts[:topic] || "",
            "visibility" => if(opts[:private], do: "private", else: "public"),
            "agents" => agents,
            "members" => members
          }
          |> then(fn m ->
            if is_integer(opts[:max_hops]), do: Map.put(m, "max_hops", opts[:max_hops]), else: m
          end)

        created_name =
          with_conn(opts, fn conn ->
            case do_req(conn, frame) do
              {:ok, %{"ok" => true, "channel" => ch}} ->
                IO.puts("Created channel ##{ch["name"]} (#{ch["channel_id"]})")
                ch["name"]

              {:ok, %{"ok" => false, "error" => err}} ->
                Mix.raise("ox.channel create failed: #{err}")

              other ->
                Mix.raise("ox.channel create failed: #{inspect(other)}")
            end
          end)

        unless opts[:no_chat] do
          case TerminalChat.attach("#" <> created_name, opts) do
            :ok -> :ok
            {:error, reason} -> Mix.raise("ox.channel attach failed: #{inspect(reason)}")
          end
        end

      ["invite", channel, member] ->
        frame = %{
          "type" => "channel.add_member",
          "from" => from_addr,
          "channel_id" => channel,
          "member" => member,
          "trigger_mode" => opts[:trigger] || "auto"
        }

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "member" => m}} ->
              ch_label =
                if String.starts_with?(channel, "chn_"),
                  do: channel,
                  else: "#" <> String.trim_leading(channel, "#")

              IO.puts(
                "Invited #{m["display_name"]} (#{m["member_type"]}, trigger=#{m["trigger_mode"]}) to #{ch_label}"
              )

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.channel invite failed: #{err}")

            other ->
              Mix.raise("ox.channel invite failed: #{inspect(other)}")
          end
        end)

      ["join", channel] ->
        target =
          if String.starts_with?(channel, ["#", "chn_"]), do: channel, else: "#" <> channel

        case TerminalChat.attach(target, opts) do
          :ok -> :ok
          {:error, reason} -> Mix.raise("ox.channel join failed: #{inspect(reason)}")
        end

      _ ->
        Mix.raise("""
        Usage:
          mix ox.channel list
          mix ox.channel create <name> [--topic TEXT] [--private] [--agents a,b] [--members user:bob] [--no-chat]
          mix ox.channel invite <channel> <agent-or-user> [--trigger auto|always|mention|muted]
          mix ox.channel join <channel>
        """)
    end
  end

  defp with_conn(opts, fun) do
    case TerminalChat.connect(opts) do
      {:ok, conn} ->
        try do
          fun.(conn)
        after
          close_conn(conn)
        end

      {:error, reason} ->
        Mix.raise("Failed to connect: #{inspect(reason)}")
    end
  end

  defp do_req({:ws, c}, frame), do: WsClient.request(c, frame, 15_000)
  defp do_req({:uds, s}, frame), do: Client.request(s, frame, 15_000)

  defp close_conn({:ws, c}), do: WsClient.close(c)
  defp close_conn({:uds, s}), do: Client.close(s)

  defp csv_values(opts, key) do
    opts
    |> Keyword.get_values(key)
    |> Enum.flat_map(&String.split(&1, ","))
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
  end
end
