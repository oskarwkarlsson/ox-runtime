defmodule OxRuntime.CLI do
  @moduledoc """
  Non-Mix operator CLI for interacting with a running `ox-runtime` release
  (e.g., inside Kubernetes) over its local Unix Domain Socket.

  Usage:

      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["new"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["new", "--name", "architect", "--preset", "architect", "--no-chat"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["list"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["upload", "/path/to/agent.wasm"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "--spec", "/path/to/spec.json", "--init", "/path/to/init.json"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "<sha256>", "<name>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["status", "<name-or-id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["events", "<name-or-id>", "--since", "0"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["send", "<name-or-id>", "hello"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["chat", "<name-or-id-or-#channel>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["channels"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["channel", "create", "finops", "--agents", "architect,analyst"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["channel", "invite", "finops", "user:bob"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["approve", "<name-or-id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["deny", "<name-or-id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["stop", "<name-or-id>"])'

  Connects to `OX_RUNTIME_SOCKET_PATH` or `/data/runtime.sock` by default.
  Override per invocation with `--socket /path/to/runtime.sock`, or talk to a
  remote HTTP/HTTPS + WebSocket gateway via `--url https://... --token <bearer>`
  (or `OX_RUNTIME_API_URL` + `OX_RUNTIME_API_TOKEN`).
  """

  alias OxRuntime.TerminalChat
  alias OxRuntime.Transport.Client

  @default_socket "/data/runtime.sock"

  @spec main([String.t()]) :: :ok | {:error, term()}
  def main(argv) when is_list(argv) do
    {opts, args, invalid} =
      OptionParser.parse(argv,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          from: :string,
          spec: :string,
          init: :string,
          sha256: :string,
          since: :integer,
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
          topic: :string,
          private: :boolean,
          agents: :keep,
          members: :keep,
          trigger: :string,
          max_hops: :integer,
          no_approval: :boolean,
          no_chat: :boolean
        ]
      )

    if invalid != [] do
      IO.puts(:stderr, "Invalid options: #{inspect(invalid)}")
      {:error, {:invalid_options, invalid}}
    else
      explicit_url = non_empty_string(opts[:url])
      explicit_socket = non_empty_string(opts[:socket])
      env_url = non_empty_string(System.get_env("OX_RUNTIME_API_URL"))

      cond do
        explicit_url && explicit_socket ->
          IO.puts(:stderr, "Cannot specify both --url and --socket")
          {:error, :conflicting_transport_options}

        explicit_url ->
          token = (opts[:token] || System.get_env("OX_RUNTIME_API_TOKEN") || "") |> String.trim()
          run_http(explicit_url, token, args, opts)

        explicit_socket ->
          run_uds(args, opts)

        env_url ->
          token = (opts[:token] || System.get_env("OX_RUNTIME_API_TOKEN") || "") |> String.trim()
          run_http(env_url, token, args, opts)

        true ->
          run_uds(args, opts)
      end
    end
  end

  defp non_empty_string(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty_string(_), do: nil

  @doc false
  def normalize_http_base_url(url) when is_binary(url) do
    trimmed =
      url
      |> String.trim()
      |> String.trim_trailing("/")
      |> strip_ws_suffix()

    case URI.parse(trimmed) do
      %URI{scheme: s, host: h} when is_binary(h) and h != "" ->
        case String.downcase(s || "") do
          "http" -> {:ok, trimmed}
          "https" -> {:ok, trimmed}
          "ws" -> {:ok, "http" <> String.slice(trimmed, 2..-1//1)}
          "wss" -> {:ok, "https" <> String.slice(trimmed, 3..-1//1)}
          other -> {:error, {:unsupported_scheme, other}}
        end

      _ ->
        {:error, :invalid_url}
    end
  end

  defp strip_ws_suffix(url) do
    if String.ends_with?(url, "/v0/ws") do
      String.replace_suffix(url, "/v0/ws", "")
    else
      url
    end
  end

  defp encode_segment(val) when is_binary(val), do: URI.encode(val, &URI.char_unreserved?/1)

  defp safe_since(opts) do
    case Keyword.get(opts, :since, 0) do
      n when is_integer(n) and n >= 0 -> n
      _ -> 0
    end
  end

  defp run_uds(args, opts) do
    socket_path =
      non_empty_string(opts[:socket]) ||
        non_empty_string(System.get_env("OX_RUNTIME_SOCKET_PATH")) ||
        default_socket_path()

    from_addr = non_empty_string(opts[:from]) || "operator:cli"

    case args do
      ["new"] ->
        TerminalChat.wizard(Keyword.merge(opts, socket: socket_path, from: from_addr))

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

      ["spawn"] ->
        spawn_from_spec(socket_path, opts)

      ["spawn", sha256, name] ->
        if opts[:spec] do
          spawn_from_spec(socket_path, Keyword.put_new(opts, :sha256, sha256))
        else
          spec = %{
            "name" => name,
            "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
            "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 5_000},
            "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
          }

          with {:ok, init_config} <- load_optional_json(opts[:init]) do
            do_spawn(socket_path, spec, init_config)
          end
        end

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

      ["events", agent_id] ->
        since_seq = safe_since(opts)

        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{
                 "type" => "agent.events",
                 "agent_id" => agent_id,
                 "since_seq" => since_seq
               }) do
            {:ok, %{"ok" => true, "events" => events}} ->
              Enum.each(events, fn ev ->
                IO.puts("[##{ev["seq"]} #{ev["kind"]}] #{Jason.encode!(ev["payload"])}")
              end)

              :ok

            other ->
              report_error("events", other)
          end
        end)

      ["chat", target] ->
        TerminalChat.attach(target, Keyword.merge(opts, socket: socket_path, from: from_addr))

      ["channels"] ->
        run_uds(["channel", "list"], opts)

      ["channel", "list"] ->
        with_socket(socket_path, fn sock ->
          case Client.request(sock, %{"type" => "channel.list", "from" => from_addr}) do
            {:ok, %{"ok" => true, "channels" => channels}} ->
              print_channels(channels)
              :ok

            other ->
              report_error("channel list", other)
          end
        end)

      ["channel", "create", name] ->
        frame = build_channel_create_frame(name, from_addr, opts)

        with_socket(socket_path, fn sock ->
          case Client.request(sock, frame, 15_000) do
            {:ok, %{"ok" => true, "channel" => ch}} ->
              IO.puts("##{ch["name"]} (#{ch["channel_id"]})")
              :ok

            other ->
              report_error("channel create", other)
          end
        end)

      ["channel", "invite", channel, member] ->
        frame = %{
          "type" => "channel.add_member",
          "from" => from_addr,
          "channel_id" => channel,
          "member" => member,
          "trigger_mode" => opts[:trigger] || "auto"
        }

        with_socket(socket_path, fn sock ->
          case Client.request(sock, frame, 15_000) do
            {:ok, %{"ok" => true, "member" => m}} ->
              IO.puts(
                "invited #{m["display_name"]} (#{m["member_type"]}, trigger=#{m["trigger_mode"]})"
              )

              :ok

            other ->
              report_error("channel invite", other)
          end
        end)

      ["channel", "join", channel] ->
        target =
          if String.starts_with?(channel, ["#", "chn_"]), do: channel, else: "#" <> channel

        TerminalChat.attach(target, Keyword.merge(opts, socket: socket_path, from: from_addr))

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

  defp spawn_from_spec(socket_path, opts) do
    case opts[:spec] do
      nil ->
        IO.puts(:stderr, "spawn requires either <sha256> <name> or --spec <spec.json>")
        {:error, :missing_spec}

      spec_path ->
        with {:ok, spec} <- load_json_file(spec_path),
             {:ok, init_config} <- load_optional_json(opts[:init]) do
          spec =
            case opts[:sha256] do
              sha when is_binary(sha) and sha != "" ->
                artifact = if is_map(spec["artifact"]), do: spec["artifact"], else: %{}
                Map.put(spec, "artifact", Map.put(artifact, "sha256", sha))

              _ ->
                spec
            end

          do_spawn(socket_path, spec, init_config)
        end
    end
  end

  defp do_spawn(socket_path, spec, init_config) do
    with_socket(socket_path, fn sock ->
      frame = %{"type" => "agent.spawn", "spec" => spec, "init" => init_config}

      case Client.request(sock, frame, 15_000) do
        {:ok, %{"ok" => true, "agent_id" => agent_id}} ->
          IO.puts(agent_id)
          :ok

        other ->
          report_error("spawn", other)
      end
    end)
  end

  defp load_optional_json(nil), do: {:ok, %{}}
  defp load_optional_json(path), do: load_json_file(path)

  defp load_json_file(path) do
    with {:ok, raw} <- File.read(path),
         {:ok, decoded} when is_map(decoded) <- Jason.decode(raw) do
      {:ok, decoded}
    else
      {:ok, _non_map} ->
        IO.puts(:stderr, "Expected JSON object in #{path}")
        {:error, :invalid_json_object}

      {:error, reason} ->
        IO.puts(:stderr, "Failed to load #{path}: #{inspect(reason)}")
        {:error, reason}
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

  defp print_channels([]), do: IO.puts("(no channels)")

  defp print_channels(channels) do
    Enum.each(channels, fn ch ->
      members = Enum.map_join(ch["members"] || [], ", ", & &1["display_name"])

      IO.puts(
        "##{ch["name"]}\t#{ch["channel_id"]}\t#{ch["visibility"]}\tmsgs=#{ch["last_seq"]}\t[#{members}]"
      )
    end)
  end

  defp build_channel_create_frame(name, from_addr, opts) do
    %{
      "type" => "channel.create",
      "from" => from_addr,
      "name" => name,
      "topic" => opts[:topic] || "",
      "visibility" => if(opts[:private], do: "private", else: "public"),
      "agents" => csv_opts(opts, :agents),
      "members" => csv_opts(opts, :members)
    }
    |> then(fn m ->
      if is_integer(opts[:max_hops]), do: Map.put(m, "max_hops", opts[:max_hops]), else: m
    end)
  end

  defp csv_opts(opts, key) do
    opts
    |> Keyword.get_values(key)
    |> Enum.flat_map(&String.split(&1, ","))
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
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
      new [--name NAME] [--preset architect|analyst|data-analyst|chat|researcher|aws-operator] [--prompt TEXT] [--no-chat]
      list
      upload <wasm_path>
      spawn --spec <spec.json> [--init <init.json>] [--sha256 <sha256>]
      spawn <sha256> <name>
      status <name-or-id>
      events <name-or-id> [--since <seq>]
      send <name-or-id> <text>
      chat <name-or-id-or-#channel> [--since <seq>]   (works over both local UDS and remote --url WebSocket)
      channels
      channel create <name> [--topic TEXT] [--private] [--agents a,b] [--members user:bob]
      channel invite <channel> <agent-or-user> [--trigger auto|always|mention|muted]
      channel join <channel>
      approve <name-or-id> <effect_id>
      deny <name-or-id> <effect_id>
      stop <name-or-id>
    Options:
      --socket PATH       (default: $OX_RUNTIME_SOCKET_PATH or #{@default_socket})
      --url URL           talk to remote HTTP/HTTPS + WebSocket gateway (or $OX_RUNTIME_API_URL)
      --token TOKEN       bearer token for --url (or $OX_RUNTIME_API_TOKEN)
      --from ADDR         (default: operator:cli, local UDS only)
    """
  end

  # -- Remote HTTP/HTTPS + WebSocket gateway mode --

  defp run_http(raw_url, token, args, opts) do
    {:ok, _} = Application.ensure_all_started(:inets)
    {:ok, _} = Application.ensure_all_started(:ssl)

    case args do
      ["new"] ->
        TerminalChat.wizard(Keyword.merge(opts, url: raw_url, token: token))

      ["chat", target] ->
        TerminalChat.attach(target, Keyword.merge(opts, url: raw_url, token: token))

      ["channel", "join", channel] ->
        target =
          if String.starts_with?(channel, ["#", "chn_"]), do: channel, else: "#" <> channel

        TerminalChat.attach(target, Keyword.merge(opts, url: raw_url, token: token))

      _ ->
        case normalize_http_base_url(raw_url) do
          {:ok, base_url} ->
            run_http_rest(base_url, token, args, opts)

          {:error, reason} ->
            IO.puts(:stderr, "Invalid gateway URL #{inspect(raw_url)}: #{inspect(reason)}")
            {:error, reason}
        end
    end
  end

  defp run_http_rest(base_url, token, args, opts) do
    case args do
      ["list"] ->
        case http_json(:get, "#{base_url}/v0/agents", token, nil) do
          {:ok, %{"ok" => true, "agents" => agents}} ->
            print_agents(agents)
            :ok

          other ->
            report_error("list", other)
        end

      ["upload", wasm_path] ->
        case File.read(wasm_path) do
          {:ok, bytes} ->
            case http_raw(:post, "#{base_url}/v0/artifacts", token, "application/wasm", bytes) do
              {:ok, %{"ok" => true, "sha256" => sha256}} ->
                IO.puts(sha256)
                :ok

              other ->
                report_error("upload", other)
            end

          {:error, reason} ->
            IO.puts(:stderr, "Failed to read #{wasm_path}: #{inspect(reason)}")
            {:error, reason}
        end

      ["spawn"] ->
        http_spawn_from_spec(base_url, token, opts)

      ["spawn", sha256, name] ->
        if opts[:spec] do
          http_spawn_from_spec(base_url, token, Keyword.put_new(opts, :sha256, sha256))
        else
          spec = %{
            "name" => name,
            "artifact" => %{"sha256" => sha256, "version" => "0.1.0", "abi" => "ox-step-v0"},
            "limits" => %{"max_fuel_per_step" => 20_000_000, "max_step_wall_ms" => 5_000},
            "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
          }

          with {:ok, init_config} <- load_optional_json(opts[:init]) do
            http_do_spawn(base_url, token, spec, init_config)
          end
        end

      ["status", agent_id] ->
        case http_json(:get, "#{base_url}/v0/agents/#{encode_segment(agent_id)}", token, nil) do
          {:ok, %{"ok" => true} = reply} ->
            IO.puts(Jason.encode!(Map.delete(reply, "ok"), pretty: true))
            :ok

          other ->
            report_error("status", other)
        end

      ["events", agent_id] ->
        since_seq = safe_since(opts)
        url = "#{base_url}/v0/agents/#{encode_segment(agent_id)}/events?since_seq=#{since_seq}"

        case http_json(:get, url, token, nil) do
          {:ok, %{"ok" => true, "events" => events}} ->
            Enum.each(events, fn ev ->
              IO.puts("[##{ev["seq"]} #{ev["kind"]}] #{Jason.encode!(ev["payload"])}")
            end)

            :ok

          other ->
            report_error("events", other)
        end

      ["send", agent_id | text_parts] when text_parts != [] ->
        text = Enum.join(text_parts, " ")
        url = "#{base_url}/v0/agents/#{encode_segment(agent_id)}/messages"

        case http_json(:post, url, token, %{"text" => text, "delivery" => "queue"}) do
          {:ok, %{"ok" => true}} ->
            IO.puts("ok")
            :ok

          other ->
            report_error("send", other)
        end

      ["approve", agent_id, effect_id] ->
        http_approval(base_url, token, agent_id, effect_id, "allow_once")

      ["deny", agent_id, effect_id] ->
        http_approval(base_url, token, agent_id, effect_id, "deny")

      ["stop", agent_id] ->
        url = "#{base_url}/v0/agents/#{encode_segment(agent_id)}/stop"

        case http_json(:post, url, token, %{}) do
          {:ok, %{"ok" => true}} ->
            IO.puts("stopped #{agent_id}")
            :ok

          other ->
            report_error("stop", other)
        end

      ["channels"] ->
        run_http_rest(base_url, token, ["channel", "list"], opts)

      ["channel", "list"] ->
        case http_json(:get, "#{base_url}/v0/channels", token, nil) do
          {:ok, %{"ok" => true, "channels" => channels}} ->
            print_channels(channels)
            :ok

          other ->
            report_error("channel list", other)
        end

      ["channel", "create", name] ->
        body =
          %{
            "name" => name,
            "topic" => opts[:topic] || "",
            "visibility" => if(opts[:private], do: "private", else: "public"),
            "agents" => csv_opts(opts, :agents),
            "members" => csv_opts(opts, :members)
          }
          |> then(fn m ->
            if is_integer(opts[:max_hops]), do: Map.put(m, "max_hops", opts[:max_hops]), else: m
          end)

        case http_json(:post, "#{base_url}/v0/channels", token, body) do
          {:ok, %{"ok" => true, "channel" => ch}} ->
            IO.puts("##{ch["name"]} (#{ch["channel_id"]})")
            :ok

          other ->
            report_error("channel create", other)
        end

      ["channel", "invite", channel, member] ->
        url = "#{base_url}/v0/channels/#{encode_segment(channel)}/members"

        body = %{
          "member" => member,
          "trigger_mode" => opts[:trigger] || "auto"
        }

        case http_json(:post, url, token, body) do
          {:ok, %{"ok" => true, "member" => m}} ->
            IO.puts(
              "invited #{m["display_name"]} (#{m["member_type"]}, trigger=#{m["trigger_mode"]})"
            )

            :ok

          other ->
            report_error("channel invite", other)
        end

      _ ->
        IO.puts(:stderr, usage())
        {:error, :invalid_args}
    end
  end

  defp http_spawn_from_spec(base_url, token, opts) do
    case opts[:spec] do
      nil ->
        IO.puts(:stderr, "spawn requires either <sha256> <name> or --spec <spec.json>")
        {:error, :missing_spec}

      spec_path ->
        with {:ok, spec} <- load_json_file(spec_path),
             {:ok, init_config} <- load_optional_json(opts[:init]) do
          spec =
            case opts[:sha256] do
              sha when is_binary(sha) and sha != "" ->
                artifact = if is_map(spec["artifact"]), do: spec["artifact"], else: %{}
                Map.put(spec, "artifact", Map.put(artifact, "sha256", sha))

              _ ->
                spec
            end

          http_do_spawn(base_url, token, spec, init_config)
        end
    end
  end

  defp http_do_spawn(base_url, token, spec, init_config) do
    case http_json(:post, "#{base_url}/v0/agents", token, %{"spec" => spec, "init" => init_config}) do
      {:ok, %{"ok" => true, "agent_id" => agent_id}} ->
        IO.puts(agent_id)
        :ok

      other ->
        report_error("spawn", other)
    end
  end

  defp http_approval(base_url, token, agent_id, effect_id, decision) do
    url =
      "#{base_url}/v0/agents/#{encode_segment(agent_id)}/approvals/#{encode_segment(effect_id)}"

    case http_json(:post, url, token, %{"decision" => decision}) do
      {:ok, %{"ok" => true}} ->
        IO.puts("#{decision} #{effect_id}")
        :ok

      other ->
        report_error(decision, other)
    end
  end

  defp http_json(:get, url, token, _body) do
    headers = auth_headers(token)
    req = {String.to_charlist(url), headers}
    parse_httpc_response(:httpc.request(:get, req, http_client_opts(url), body_format: :binary))
  end

  defp http_json(:post, url, token, body_map) do
    http_raw(:post, url, token, "application/json", Jason.encode!(body_map || %{}))
  end

  defp http_raw(:post, url, token, content_type, body_bytes) do
    headers = auth_headers(token)
    req = {String.to_charlist(url), headers, String.to_charlist(content_type), body_bytes}
    parse_httpc_response(:httpc.request(:post, req, http_client_opts(url), body_format: :binary))
  end

  defp auth_headers(token) when is_binary(token) and token != "" do
    [{~c"authorization", String.to_charlist("Bearer #{token}")}]
  end

  defp auth_headers(_), do: []

  defp http_client_opts(url) do
    base = [timeout: 30_000, connect_timeout: 10_000]

    if String.starts_with?(String.downcase(url), "https://") do
      Keyword.put(base, :ssl,
        verify: :verify_peer,
        cacerts: :public_key.cacerts_get(),
        depth: 3,
        customize_hostname_check: [
          match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
        ]
      )
    else
      base
    end
  end

  defp parse_httpc_response({:ok, {{_v, status, _reason}, _headers, body}}) do
    case Jason.decode(body) do
      {:ok, map} when is_map(map) ->
        if status in 200..299 do
          {:ok, map}
        else
          {:ok, Map.put_new(map, "ok", false)}
        end

      _ ->
        {:error, {:http_status, status, body}}
    end
  end

  defp parse_httpc_response({:error, reason}), do: {:error, reason}
end
