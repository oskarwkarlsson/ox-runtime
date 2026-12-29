defmodule OxRuntime.CLI do
  @moduledoc """
  Non-Mix operator CLI for interacting with a running `ox-runtime` release
  (e.g., inside Kubernetes) over its local Unix Domain Socket.

  Usage:

      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["list"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["upload", "/path/to/agent.wasm"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "--spec", "/path/to/spec.json", "--init", "/path/to/init.json"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["spawn", "<sha256>", "<name>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["status", "<agent_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["events", "<agent_id>", "--since", "0"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["send", "<agent_id>", "hello"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["chat", "<agent_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["approve", "<agent_id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["deny", "<agent_id>", "<effect_id>"])'
      /app/bin/ox_runtime eval 'OxRuntime.CLI.main(["stop", "<agent_id>"])'

  Connects to `OX_RUNTIME_SOCKET_PATH` or `/data/runtime.sock` by default.
  Override per invocation with `--socket /path/to/runtime.sock`, or talk to a
  remote HTTP/HTTPS gateway via `--url https://... --token <bearer>` (or
  `OX_RUNTIME_API_URL` + `OX_RUNTIME_API_TOKEN`).
  """

  alias OxRuntime.Transport.Client

  @default_socket "/data/runtime.sock"

  @spec main([String.t()]) :: :ok | {:error, term()}
  def main(argv) when is_list(argv) do
    {opts, args, _invalid} =
      OptionParser.parse(argv,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          from: :string,
          spec: :string,
          init: :string,
          sha256: :string,
          since: :integer
        ]
      )

    api_url = opts[:url] || System.get_env("OX_RUNTIME_API_URL")

    if is_binary(api_url) and String.trim(api_url) != "" do
      token = opts[:token] || System.get_env("OX_RUNTIME_API_TOKEN") || ""
      run_http(String.trim_trailing(String.trim(api_url), "/"), token, args, opts)
    else
      run_uds(args, opts)
    end
  end

  defp run_uds(args, opts) do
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
        since_seq = Keyword.get(opts, :since, 0)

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

      ["chat", agent_id] ->
        since_seq = Keyword.get(opts, :since, 0)
        run_chat(socket_path, agent_id, since_seq, from_addr)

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
                put_in(spec, [Access.key("artifact", %{}), "sha256"], sha)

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

  defp run_chat(socket_path, agent_id, since_seq, from_addr) do
    with_socket(socket_path, fn sock ->
      case Client.request(sock, %{
             "type" => "subscribe",
             "agent_id" => agent_id,
             "since_seq" => since_seq
           }) do
        {:ok, %{"ok" => true} = sub} ->
          IO.puts(
            "Attached to #{agent_id} as #{from_addr} (replayed #{sub["replayed"] || 0} events). Type /quit to detach."
          )

          reader_pid = spawn_link(fn -> chat_input_loop(sock, agent_id, from_addr) end)
          chat_render_loop(sock, reader_pid, %{streamed: false})
          :ok

        other ->
          report_error("chat", other)
      end
    end)
  end

  defp chat_render_loop(sock, reader_pid, ui) do
    case Client.recv_frame(sock, :infinity) do
      {:ok, %{"type" => "event"} = ev} ->
        chat_render_loop(sock, reader_pid, render_chat_event(ev, ui))

      {:ok, %{"type" => "reply", "ok" => true} = reply} ->
        if status = reply["status"], do: IO.puts("[status] #{status}")
        if state = reply["state"], do: IO.puts("[state] #{Jason.encode!(state)}")
        chat_render_loop(sock, reader_pid, ui)

      {:ok, %{"type" => "reply", "ok" => false, "error" => err}} ->
        IO.puts("[error] #{err}")
        chat_render_loop(sock, reader_pid, ui)

      {:ok, _other} ->
        chat_render_loop(sock, reader_pid, ui)

      {:error, _reason} ->
        Process.exit(reader_pid, :normal)
        IO.puts("\nDisconnected.")
    end
  end

  defp render_chat_event(%{"kind" => "stream.delta", "payload" => %{"delta" => delta}}, ui) do
    IO.write(delta)
    %{ui | streamed: true}
  end

  defp render_chat_event(%{"kind" => "stream.end"}, ui) do
    if ui.streamed, do: IO.puts("")
    ui
  end

  defp render_chat_event(%{"kind" => "approval.requested", "seq" => seq, "payload" => p}, ui) do
    IO.puts(
      "\n[##{seq} approval.requested] effect=#{p["effect_id"]} kind=#{p["kind"]} input=#{Jason.encode!(p["input"])}"
    )

    IO.puts("  -> type /approve #{p["effect_id"]} or /deny #{p["effect_id"]}")
    ui
  end

  defp render_chat_event(%{"kind" => "chat.message", "seq" => seq, "payload" => payload}, ui) do
    if ui.streamed do
      %{ui | streamed: false}
    else
      text = get_in(payload, ["body", "text"]) || payload["text"] || Jason.encode!(payload)
      IO.puts("[##{seq} agent] #{text}")
      ui
    end
  end

  defp render_chat_event(
         %{"kind" => "message.received", "payload" => %{"kind" => "effect.result"}},
         ui
       ),
       do: ui

  defp render_chat_event(%{"kind" => "message.received"}, ui), do: %{ui | streamed: false}
  defp render_chat_event(%{"kind" => "usage.recorded"}, ui), do: ui

  defp render_chat_event(%{"kind" => kind, "seq" => seq, "payload" => payload}, ui) do
    IO.puts("[##{seq} #{kind}] #{Jason.encode!(payload)}")
    ui
  end

  defp chat_input_loop(sock, agent_id, from_addr) do
    case IO.gets("you> ") do
      :eof ->
        Client.close(sock)

      line when is_binary(line) ->
        trimmed = String.trim(line)

        cond do
          trimmed == "/quit" ->
            Client.close(sock)

          trimmed == "/status" ->
            _ = Client.send_frame(sock, %{"type" => "agent.status", "agent_id" => agent_id})
            chat_input_loop(sock, agent_id, from_addr)

          trimmed == "/stop" ->
            _ = Client.send_frame(sock, %{"type" => "agent.stop", "agent_id" => agent_id})
            chat_input_loop(sock, agent_id, from_addr)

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

            chat_input_loop(sock, agent_id, from_addr)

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

            chat_input_loop(sock, agent_id, from_addr)

          String.starts_with?(trimmed, "/steer ") ->
            text = trimmed |> String.trim_leading("/steer ") |> String.trim()
            send_chat_frame(sock, agent_id, from_addr, text, "interrupt")
            chat_input_loop(sock, agent_id, from_addr)

          trimmed == "" ->
            chat_input_loop(sock, agent_id, from_addr)

          true ->
            send_chat_frame(sock, agent_id, from_addr, trimmed, "queue")
            chat_input_loop(sock, agent_id, from_addr)
        end
    end
  end

  defp send_chat_frame(sock, agent_id, from_addr, text, delivery) do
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
      spawn --spec <spec.json> [--init <init.json>] [--sha256 <sha256>]
      spawn <sha256> <name>
      status <agent_id>
      events <agent_id> [--since <seq>]
      send <agent_id> <text>
      chat <agent_id> [--since <seq>]   (local UDS only; use /v0/agents/<id>/ws remotely)
      approve <agent_id> <effect_id>
      deny <agent_id> <effect_id>
      stop <agent_id>
    Options:
      --socket PATH   (default: $OX_RUNTIME_SOCKET_PATH or #{@default_socket})
      --url URL       talk to remote HTTP/HTTPS gateway (or $OX_RUNTIME_API_URL)
      --token TOKEN   bearer token for --url (or $OX_RUNTIME_API_TOKEN)
      --from ADDR     (default: operator:cli, local UDS only)
    """
  end

  # -- Remote HTTP/HTTPS gateway mode --

  defp run_http(base_url, token, args, opts) do
    {:ok, _} = Application.ensure_all_started(:inets)
    {:ok, _} = Application.ensure_all_started(:ssl)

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
        case http_json(:get, "#{base_url}/v0/agents/#{URI.encode(agent_id)}", token, nil) do
          {:ok, %{"ok" => true} = reply} ->
            IO.puts(Jason.encode!(Map.delete(reply, "ok"), pretty: true))
            :ok

          other ->
            report_error("status", other)
        end

      ["events", agent_id] ->
        since_seq = Keyword.get(opts, :since, 0)
        url = "#{base_url}/v0/agents/#{URI.encode(agent_id)}/events?since_seq=#{since_seq}"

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
        url = "#{base_url}/v0/agents/#{URI.encode(agent_id)}/messages"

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
        url = "#{base_url}/v0/agents/#{URI.encode(agent_id)}/stop"

        case http_json(:post, url, token, %{}) do
          {:ok, %{"ok" => true}} ->
            IO.puts("stopped #{agent_id}")
            :ok

          other ->
            report_error("stop", other)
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
                put_in(spec, [Access.key("artifact", %{}), "sha256"], sha)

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
      "#{base_url}/v0/agents/#{URI.encode(agent_id)}/approvals/#{URI.encode(effect_id)}"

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
