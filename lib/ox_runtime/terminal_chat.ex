defmodule OxRuntime.TerminalChat do
  @moduledoc """
  Shared interactive terminal agent-creation wizard and live chat client for
  `mix ox.new`, `mix ox.chat`, and `OxRuntime.CLI`.

  Speaks the `ox-runtime` v0 JSON frame protocol over either:
  - Local Unix Domain Socket (`--socket` / `OX_RUNTIME_SOCKET_PATH`), or
  - Remote authenticated WebSocket (`--url` / `OX_RUNTIME_API_URL` +
    `--token` / `OX_RUNTIME_API_TOKEN`) against a Kubernetes pod.
  """

  alias OxRuntime.Gateway.WsClient
  alias OxRuntime.{ID, Presets}
  alias OxRuntime.Transport.Client

  @preset_menu [
    {"1", "architect", "Root setup agent that helps design & spawn child agents (default)"},
    {"2", "analyst", "Chat + JS/C++23 sandbox + KV + FTS5 memory + history + timers"},
    {"3", "chat", "Pure conversational agent (zero external tools; durable memory/history)"},
    {"4", "researcher", "Analyst + allowlisted HTTPS GET"},
    {"5", "aws-operator", "Analyst + Pod IAM AWS requests (approval-gated)"},
    {"6", "data-analyst", "Analyst + hardened DuckDB SQL for Hive-partitioned S3 Parquet"}
  ]

  @doc """
  Interactive (or flag-driven) agent creation wizard. Creates the agent on the
  local or remote `ox-runtime` via `agent.create`, then attaches to live chat
  unless `no_chat: true` is specified.
  """
  @spec wizard(keyword()) :: :ok | {:error, term()}
  def wizard(opts \\ []) do
    with {:ok, payload} <- build_wizard_payload(opts),
         {:ok, conn} <- connect(opts) do
      case request(conn, Map.put(payload, "type", "agent.create"), 20_000) do
        {:ok, %{"ok" => true, "agent_id" => agent_id, "name" => name}} ->
          preset = payload["preset"] || "chat"
          IO.puts("Created agent #{name} (#{agent_id}) [preset=#{preset}]")

          if Keyword.get(opts, :no_chat, false) do
            close(conn)
            :ok
          else
            run_chat_on_conn(conn, agent_id, opts)
          end

        {:ok, %{"ok" => false, "error" => err}} ->
          close(conn)
          IO.puts(:stderr, "Failed to create agent: #{err}")
          {:error, err}

        {:ok, %{"type" => "error", "error" => err}} ->
          close(conn)
          IO.puts(:stderr, "Failed to create agent: #{err}")
          {:error, err}

        {:ok, other} ->
          close(conn)
          IO.puts(:stderr, "Failed to create agent: unexpected response #{inspect(other)}")
          {:error, {:unexpected_response, other}}

        {:error, reason} ->
          close(conn)
          IO.puts(:stderr, "Failed to create agent: #{inspect(reason)}")
          {:error, reason}
      end
    else
      {:error, :cancelled} ->
        IO.puts("Cancelled.")
        :ok

      {:error, reason} ->
        IO.puts(:stderr, "Wizard failed: #{inspect(reason)}")
        {:error, reason}
    end
  end

  @doc """
  Connects to local UDS or remote WebSocket and attaches an interactive live
  chat session to `target` (agent name or `agt_...` ID).
  """
  @spec attach(String.t(), keyword()) :: :ok | {:error, term()}
  def attach(target, opts \\ []) when is_binary(target) do
    case connect(opts) do
      {:ok, conn} ->
        run_chat_on_conn(conn, target, opts)

      {:error, reason} ->
        IO.puts(:stderr, "Failed to connect: #{inspect(reason)}")
        {:error, reason}
    end
  end

  @doc """
  Connects to either remote WebSocket (`:url` / `OX_RUNTIME_API_URL`) or local
  Unix Domain Socket (`:socket` / `OX_RUNTIME_SOCKET_PATH`).
  """
  @spec connect(keyword()) :: {:ok, {:ws, WsClient.t()} | {:uds, port()}} | {:error, term()}
  def connect(opts \\ []) do
    explicit_url = non_empty_string(opts[:url])
    explicit_socket = non_empty_string(opts[:socket])
    env_url = non_empty_string(System.get_env("OX_RUNTIME_API_URL"))

    cond do
      explicit_url && explicit_socket ->
        {:error, :conflicting_transport_options}

      explicit_url ->
        connect_ws(explicit_url, opts)

      explicit_socket ->
        connect_uds(explicit_socket)

      env_url ->
        connect_ws(env_url, opts)

      true ->
        socket_path =
          non_empty_string(System.get_env("OX_RUNTIME_SOCKET_PATH")) || default_socket_path()

        connect_uds(socket_path)
    end
  end

  defp connect_ws(api_url, opts) do
    token = (opts[:token] || System.get_env("OX_RUNTIME_API_TOKEN") || "") |> String.trim()

    case WsClient.connect(api_url, token) do
      {:ok, client} -> {:ok, {:ws, client}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp connect_uds(socket_path) do
    case Client.connect(socket_path) do
      {:ok, sock} -> {:ok, {:uds, sock}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp non_empty_string(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty_string(_), do: nil

  # -- Wizard payload builder --

  defp build_wizard_payload(opts) do
    non_interactive = is_binary(opts[:name]) and String.trim(opts[:name]) != ""

    if non_interactive do
      build_noninteractive_payload(opts)
    else
      build_interactive_payload(opts)
    end
  end

  defp build_noninteractive_payload(opts) do
    name = String.trim(opts[:name])
    preset = (opts[:preset] || "architect") |> String.trim() |> String.downcase()

    cond do
      not Presets.valid_name?(name) ->
        {:error, :invalid_agent_name}

      preset not in Presets.list() ->
        {:error, {:unknown_preset, preset}}

      true ->
        payload =
          %{"name" => name, "preset" => preset}
          |> maybe_put_nonempty("prompt", opts[:prompt])
          |> maybe_put_nonempty("model", opts[:model])
          |> maybe_put_nonempty("provider", opts[:provider])
          |> maybe_put_nonempty("greeting", opts[:greeting])
          |> maybe_put_list("allow_hosts", get_csv_opt(opts, :allow_hosts))
          |> maybe_put_list("allow_services", get_csv_opt(opts, :allow_services))
          |> maybe_put_list("allow_s3_prefixes", get_csv_opt(opts, :allow_s3_prefixes))
          |> maybe_put_list(
            "allow_s3_write_prefixes",
            get_csv_opt(opts, :allow_s3_write_prefixes)
          )
          |> maybe_put_list("allow_regions", get_csv_opt(opts, :allow_regions))
          |> maybe_put_no_approval(opts[:no_approval])

        {:ok, payload}
    end
  end

  defp build_interactive_payload(opts) do
    IO.puts("\n=== Create a new ox-runtime agent ===")

    opt_hosts = get_csv_opt(opts, :allow_hosts)
    opt_services = get_csv_opt(opts, :allow_services)
    opt_s3_prefixes = get_csv_opt(opts, :allow_s3_prefixes)
    opt_s3_write_prefixes = get_csv_opt(opts, :allow_s3_write_prefixes)
    opt_regions = get_csv_opt(opts, :allow_regions)

    with {:ok, name} <- prompt_valid_name(opts[:name] || "architect"),
         {:ok, preset} <- prompt_preset(opts[:preset]),
         {:ok, hosts} <- prompt_optional_hosts(preset, opt_hosts),
         {:ok, services, aws_regions} <-
           prompt_optional_aws(preset, opt_services, opt_regions),
         {:ok, s3_prefixes, s3_write_prefixes, s3_regions} <-
           prompt_optional_s3_prefixes(
             preset,
             opt_s3_prefixes,
             opt_s3_write_prefixes,
             opt_regions
           ),
         {:ok, prompt} <- prompt_purpose(preset, opts[:prompt]),
         {:ok, model} <- prompt_model(opts[:model]) do
      regions = Enum.uniq(opt_regions ++ aws_regions ++ s3_regions)

      payload =
        %{"name" => name, "preset" => preset}
        |> maybe_put_nonempty("prompt", prompt)
        |> maybe_put_nonempty("model", model)
        |> maybe_put_nonempty("provider", opts[:provider])
        |> maybe_put_nonempty("greeting", opts[:greeting])
        |> maybe_put_list("allow_hosts", hosts)
        |> maybe_put_list("allow_services", services)
        |> maybe_put_list("allow_s3_prefixes", s3_prefixes)
        |> maybe_put_list("allow_s3_write_prefixes", s3_write_prefixes)
        |> maybe_put_list("allow_regions", regions)
        |> maybe_put_no_approval(opts[:no_approval])

      {:ok, payload}
    end
  end

  defp prompt_valid_name(default_name) do
    case ask_line("Agent name [#{default_name}]: ") do
      :eof ->
        {:error, :cancelled}

      raw ->
        val = if raw == "", do: default_name, else: raw

        if Presets.valid_name?(val) do
          {:ok, val}
        else
          IO.puts(
            "Invalid name (use 1-64 alphanumeric, '.', '_', '-' chars starting with letter/digit)."
          )

          prompt_valid_name(default_name)
        end
    end
  end

  defp prompt_preset(preset_opt) when is_binary(preset_opt) and preset_opt != "" do
    norm = preset_opt |> String.trim() |> String.downcase()
    if norm in Presets.list(), do: {:ok, norm}, else: prompt_preset(nil)
  end

  defp prompt_preset(_) do
    IO.puts("\nChoose a capability preset:")

    Enum.each(@preset_menu, fn {num, name, desc} ->
      IO.puts("  #{num}) #{String.pad_trailing(name, 13)} — #{desc}")
    end)

    case ask_line("Preset [1]: ") do
      :eof ->
        {:error, :cancelled}

      "" ->
        {:ok, "architect"}

      raw ->
        norm = String.downcase(raw)

        case Enum.find(@preset_menu, fn {num, name, _} -> num == norm or name == norm end) do
          {_num, name, _desc} ->
            {:ok, name}

          nil ->
            IO.puts("Please enter 1-6 or a preset name (#{Enum.join(Presets.list(), ", ")}).")
            prompt_preset(nil)
        end
    end
  end

  defp prompt_optional_hosts(_preset, opt_val) when is_list(opt_val) and opt_val != [] do
    {:ok, opt_val}
  end

  defp prompt_optional_hosts(preset, _) when preset in ["researcher", "architect"] do
    hint =
      if preset == "architect" do
        "Allow HTTPS hosts for architect/children (comma-separated, Enter for none): "
      else
        "Allow HTTPS hosts (comma-separated, e.g. api.github.com; Enter for none): "
      end

    case ask_line(hint) do
      :eof -> {:error, :cancelled}
      raw -> {:ok, parse_csv(raw)}
    end
  end

  defp prompt_optional_hosts(_, _), do: {:ok, []}

  defp prompt_optional_aws(_preset, svc_opt, reg_opt) when is_list(svc_opt) and svc_opt != [] do
    {:ok, svc_opt, reg_opt}
  end

  defp prompt_optional_aws(preset, _, reg_opt) when preset in ["aws-operator", "architect"] do
    hint =
      if preset == "architect" do
        "Allow AWS services for architect/children (comma-separated, e.g. s3,sts; Enter for none): "
      else
        "Allow AWS services (comma-separated, e.g. s3,sts; Enter for none): "
      end

    case ask_line(hint) do
      :eof ->
        {:error, :cancelled}

      "" ->
        {:ok, [], reg_opt}

      raw_svcs ->
        svcs = parse_csv(raw_svcs)

        if reg_opt != [] do
          {:ok, svcs, reg_opt}
        else
          case ask_line("Allow AWS regions (comma-separated, Enter for default): ") do
            :eof -> {:error, :cancelled}
            raw_regs -> {:ok, svcs, parse_csv(raw_regs)}
          end
        end
    end
  end

  defp prompt_optional_aws(_, _, _), do: {:ok, [], []}

  defp prompt_optional_s3_prefixes(_preset, s3_opt, write_opt, reg_opt)
       when is_list(s3_opt) and s3_opt != [] do
    {:ok, s3_opt, write_opt, reg_opt}
  end

  defp prompt_optional_s3_prefixes(preset, _, write_opt, reg_opt)
       when preset in ["data-analyst", "architect"] do
    hint =
      if preset == "architect" do
        "Allow S3 read/DuckDB prefixes (comma-separated s3://bucket/prefix/, Enter for none): "
      else
        "Allow S3 read/Parquet prefixes (comma-separated, e.g. s3://my-lake/warehouse/): "
      end

    case ask_line(hint) do
      :eof ->
        {:error, :cancelled}

      "" ->
        {:ok, [], write_opt, reg_opt}

      raw_prefixes ->
        prefixes = parse_csv(raw_prefixes)

        write_res =
          if write_opt != [] do
            {:ok, write_opt}
          else
            case ask_line(
                   "Allow S3 write prefixes for s3_put (comma-separated, Enter for read-only): "
                 ) do
              :eof -> {:error, :cancelled}
              raw_w -> {:ok, parse_csv(raw_w)}
            end
          end

        with {:ok, write_prefixes} <- write_res do
          if reg_opt != [] do
            {:ok, prefixes, write_prefixes, reg_opt}
          else
            case ask_line("Allow AWS regions for S3 (comma-separated, Enter for default): ") do
              :eof -> {:error, :cancelled}
              raw_regs -> {:ok, prefixes, write_prefixes, parse_csv(raw_regs)}
            end
          end
        end
    end
  end

  defp prompt_optional_s3_prefixes(_, _, _, _), do: {:ok, [], [], []}

  defp prompt_purpose(_preset, opt_prompt) when is_binary(opt_prompt) and opt_prompt != "" do
    {:ok, String.trim(opt_prompt)}
  end

  defp prompt_purpose("architect", _) do
    case ask_line("Extra guidance for Architect (optional, Enter for built-in prompt): ") do
      :eof -> {:error, :cancelled}
      raw -> {:ok, raw}
    end
  end

  defp prompt_purpose(_preset, _) do
    case ask_line("Initial prompt / purpose (Enter for default): ") do
      :eof -> {:error, :cancelled}
      raw -> {:ok, raw}
    end
  end

  defp prompt_model(opt_model) when is_binary(opt_model) and opt_model != "" do
    {:ok, String.trim(opt_model)}
  end

  defp prompt_model(_) do
    case ask_line("Model [default]: ") do
      :eof -> {:error, :cancelled}
      "" -> {:ok, nil}
      raw -> {:ok, raw}
    end
  end

  defp ask_line(prompt) do
    case IO.gets(prompt) do
      :eof -> :eof
      {:error, _} -> :eof
      line when is_binary(line) -> String.trim(line)
    end
  end

  # -- Live chat loop --

  defp run_chat_on_conn(conn, target, opts) do
    since_seq = Keyword.get(opts, :since, 0)
    from_addr = Keyword.get(opts, :from, "operator:local")
    is_channel? = channel_target?(target)

    sub_frame =
      if is_channel? do
        %{
          "type" => "subscribe_channel",
          "channel_id" => target,
          "since_seq" => since_seq,
          "from" => from_addr
        }
      else
        %{"type" => "subscribe", "agent_id" => target, "since_seq" => since_seq}
      end

    case request(conn, sub_frame, 10_000) do
      {:ok, %{"ok" => true} = sub} ->
        {mode, target_id, display_name} =
          if is_channel? do
            cid = sub["channel_id"] || target
            cname = "#" <> (sub["channel_name"] || String.trim_leading(target, "#"))
            {:channel, cid, cname}
          else
            aid = sub["agent_id"] || target
            aname = sub["name"] || aid
            {:agent, aid, aname}
          end

        {:ok, session} =
          Agent.start_link(fn ->
            %{
              mode: mode,
              target_id: target_id,
              agent_id: if(mode == :agent, do: target_id, else: nil),
              name: display_name,
              pending_approvals: [],
              waiters: %{}
            }
          end)

        IO.puts(
          "Attached to #{display_name} (#{target_id}) [replayed #{sub["replayed"] || 0}]. Type /help for commands, /quit to detach."
        )

        reader_pid = spawn_link(fn -> input_loop(conn, session, from_addr) end)

        try do
          render_loop(conn, session, reader_pid, %{streamed: false, channel_streams: MapSet.new()})
        after
          stop_reader(reader_pid)
          if Process.alive?(session), do: Agent.stop(session, :normal, 200)
          close(conn)
        end

        :ok

      {:ok, %{"ok" => false, "error" => err}} ->
        close(conn)
        IO.puts(:stderr, "Failed to subscribe to #{target}: #{err}")
        {:error, err}

      {:ok, %{"type" => "error", "error" => err}} ->
        close(conn)
        IO.puts(:stderr, "Failed to subscribe to #{target}: #{err}")
        {:error, err}

      {:ok, other} ->
        close(conn)

        IO.puts(
          :stderr,
          "Failed to subscribe to #{target}: unexpected response #{inspect(other)}"
        )

        {:error, {:unexpected_response, other}}

      {:error, reason} ->
        close(conn)
        IO.puts(:stderr, "Failed to subscribe to #{target}: #{inspect(reason)}")
        {:error, reason}
    end
  end

  defp channel_target?(target) when is_binary(target) do
    String.starts_with?(target, "#") or String.starts_with?(target, "chn_")
  end

  defp channel_target?(_), do: false

  defp stop_reader(pid) when is_pid(pid) do
    Process.unlink(pid)
    if Process.alive?(pid), do: Process.exit(pid, :kill)
    :ok
  end

  defp render_loop(conn, session, reader_pid, ui) do
    case recv_frame(conn, :infinity) do
      {:ok, %{"type" => "channel.event"} = ev} ->
        active = Agent.get(session, &{&1.mode, &1.target_id})

        next_ui =
          if active == {:channel, ev["channel_id"]} do
            render_channel_event(ev, session, ui)
          else
            ui
          end

        render_loop(conn, session, reader_pid, next_ui)

      {:ok, %{"type" => "event"} = ev} ->
        active = Agent.get(session, &{&1.mode, &1.target_id})

        next_ui =
          if active == {:agent, ev["agent_id"]} do
            render_event(ev, session, ui)
          else
            ui
          end

        render_loop(conn, session, reader_pid, next_ui)

      {:ok, %{"type" => "reply"} = reply} ->
        next_ui =
          cond do
            reply["ok"] == true and Map.has_key?(reply, "replayed") and
                is_binary(reply["channel_id"]) ->
              Agent.update(session, fn st ->
                %{
                  st
                  | mode: :channel,
                    target_id: reply["channel_id"],
                    agent_id: nil,
                    name: "#" <> (reply["channel_name"] || reply["channel_id"]),
                    pending_approvals: []
                }
              end)

              %{ui | streamed: false, channel_streams: MapSet.new()}

            reply["ok"] == true and Map.has_key?(reply, "replayed") and
                is_binary(reply["agent_id"]) ->
              Agent.update(session, fn st ->
                %{
                  st
                  | mode: :agent,
                    target_id: reply["agent_id"],
                    agent_id: reply["agent_id"],
                    name: reply["name"] || reply["agent_id"],
                    pending_approvals: []
                }
              end)

              %{ui | streamed: false, channel_streams: MapSet.new()}

            true ->
              ui
          end

        case pop_waiter(session, reply["req_id"]) do
          pid when is_pid(pid) ->
            send(pid, {:ox_reply, reply["req_id"], reply})

          nil ->
            render_unawaited_reply(reply)
        end

        render_loop(conn, session, reader_pid, next_ui)

      {:ok, %{"type" => "error", "error" => err} = frame} ->
        detail = frame["detail"]
        IO.puts("\n[error] #{err}#{if detail, do: ": #{detail}", else: ""}")
        render_loop(conn, session, reader_pid, ui)

      {:ok, _other} ->
        render_loop(conn, session, reader_pid, ui)

      {:error, :closed} ->
        stop_reader(reader_pid)
        IO.puts("\nDisconnected.")

      {:error, reason} ->
        stop_reader(reader_pid)
        IO.puts("\nDisconnected (#{inspect(reason)}).")
    end
  end

  defp render_unawaited_reply(%{"ok" => false, "error" => err}) do
    IO.puts("\n[error] #{err}")
  end

  defp render_unawaited_reply(%{"ok" => true} = reply) do
    if status = reply["status"], do: IO.puts("\n[status] #{status}")
  end

  defp render_unawaited_reply(_), do: :ok

  defp render_event(%{"kind" => "stream.delta", "payload" => %{"delta" => delta}}, _session, ui)
       when is_binary(delta) do
    IO.write(delta)
    %{ui | streamed: true}
  end

  defp render_event(%{"kind" => "stream.end"}, _session, ui) do
    if ui.streamed, do: IO.puts("")
    %{ui | streamed: false}
  end

  defp render_event(
         %{"kind" => "approval.requested", "seq" => seq, "payload" => p} = ev,
         session,
         ui
       )
       when is_map(p) do
    eff_id = p["effect_id"]
    kind = p["kind"]
    input = if is_map(p["input"]), do: p["input"], else: %{}

    if is_binary(eff_id) and eff_id != "" do
      Agent.update(session, fn st ->
        aid = ev["agent_id"] || st.agent_id
        entry = {aid, eff_id}

        pending =
          if Enum.any?(st.pending_approvals, &(&1 == entry)) do
            st.pending_approvals
          else
            st.pending_approvals ++ [entry]
          end

        %{st | pending_approvals: pending}
      end)
    end

    summary =
      case kind do
        "actor.spawn" ->
          child_name = input["name"] || "(unnamed)"
          caps = if is_map(input["capabilities"]), do: input["capabilities"], else: %{}
          cap_keys = caps |> Map.keys() |> Enum.sort() |> Enum.join(", ")

          prompt =
            case input["init"] do
              %{"system_prompt" => sp} when is_binary(sp) -> sp
              _ -> ""
            end

          "spawn child=#{child_name} caps=[#{cap_keys}] prompt=#{inspect(truncate(prompt, 90))}"

        "s3.put" ->
          uri = input["uri"] || "(unknown)"

          bytes =
            cond do
              is_binary(input["body"]) -> byte_size(input["body"])
              not is_nil(input["body"]) -> byte_size(Jason.encode!(input["body"]))
              true -> 0
            end

          "upload #{bytes} bytes to #{uri}"

        _ ->
          Jason.encode!(input)
      end

    IO.puts("\n[##{seq} approval required] effect=#{eff_id} kind=#{kind}")
    IO.puts("  #{summary}")
    IO.puts("  -> type /approve #{eff_id} (or /approve) or /deny #{eff_id}")
    ui
  end

  defp render_event(%{"kind" => "actor.spawned", "payload" => p}, _session, ui) when is_map(p) do
    name = p["name"] || p["child_agent_id"]
    child_id = p["child_agent_id"]
    IO.puts("\n[spawned] #{name} (#{child_id}) — type /switch #{name} to chat")
    ui
  end

  defp render_event(%{"kind" => "app.purpose_updated", "payload" => p}, _session, ui)
       when is_map(p) do
    prompt = p["system_prompt"] || ""
    IO.puts("\n[purpose updated] #{truncate(prompt, 140)}")
    ui
  end

  defp render_event(%{"kind" => "chat.message", "payload" => payload}, session, ui)
       when is_map(payload) do
    if ui.streamed do
      %{ui | streamed: false}
    else
      name = Agent.get(session, & &1.name)

      text =
        case payload["body"] do
          %{"text" => t} when is_binary(t) -> t
          _ -> if is_binary(payload["text"]), do: payload["text"], else: Jason.encode!(payload)
        end

      IO.puts("\n[#{name}] #{text}")
      ui
    end
  end

  defp render_event(%{"kind" => "effect.started", "payload" => %{"kind" => kind}}, _session, ui)
       when kind in ["llm.invoke", "send_message", "emit_event"] do
    ui
  end

  defp render_event(%{"kind" => "effect.started", "payload" => p}, _session, ui) when is_map(p) do
    kind = p["kind"]

    detail =
      case kind do
        "code.eval" -> " (#{p["runtime"] || "js"})"
        "wasm.compile" -> " (#{p["runtime"] || "cpp"})"
        "http.request" -> " #{p["method"] || "GET"} #{p["url"] || ""}"
        "aws.request" -> " #{p["service"] || ""}"
        _ -> ""
      end

    IO.puts("\n[tool] #{kind}#{detail}...")
    ui
  end

  defp render_event(%{"kind" => "effect.completed", "payload" => p}, _session, ui)
       when is_map(p) do
    kind = p["kind"]
    status = p["status"] || "ok"

    cond do
      kind in ["llm.invoke", "send_message", "emit_event"] and
          status in ["ok", "completed", "executed"] ->
        ui

      kind == "code.eval" ->
        rt = p["runtime"] || "js"

        IO.puts(
          "[tool] code.eval (#{rt}) -> #{status}#{if p["reason"], do: " (#{p["reason"]})", else: ""}"
        )

        ui

      kind == "wasm.compile" ->
        sha =
          if is_binary(p["sha256"]), do: " sha=#{String.slice(p["sha256"], 0, 12)}...", else: ""

        ms = if p["compile_ms"], do: " #{p["compile_ms"]}ms", else: ""
        IO.puts("[tool] wasm.compile -> #{status}#{sha}#{ms}")
        ui

      kind == "duckdb.query" ->
        rows = if is_integer(p["row_count"]), do: " #{p["row_count"]} rows", else: ""
        trunc_tag = if p["truncated"] == true, do: " (truncated)", else: ""
        ms = if p["duration_ms"], do: " #{p["duration_ms"]}ms", else: ""
        reason = if p["reason"], do: " (#{p["reason"]})", else: ""
        IO.puts("[tool] duckdb.query -> #{status}#{rows}#{trunc_tag}#{ms}#{reason}")
        ui

      kind in ["s3.list", "s3.head", "s3.get", "s3.put"] ->
        uri = if is_binary(p["uri"]), do: " #{p["uri"]}", else: ""
        bytes = if is_integer(p["bytes"]), do: " #{p["bytes"]}B", else: ""
        size = if is_integer(p["size"]), do: " size=#{p["size"]}B", else: ""
        keys = if is_integer(p["key_count"]), do: " #{p["key_count"]} entries", else: ""
        reason = if p["reason"], do: " (#{p["reason"]})", else: ""
        IO.puts("[tool] #{kind} -> #{status}#{uri}#{keys}#{bytes}#{size}#{reason}")
        ui

      kind in [
        "memory.put",
        "memory.search",
        "memory.list",
        "memory.delete",
        "history.search",
        "kv.list"
      ] ->
        count = if is_integer(p["count"]), do: " (#{p["count"]})", else: ""
        key = if is_binary(p["key"]), do: " key=#{p["key"]}", else: ""
        IO.puts("[tool] #{kind} -> #{status}#{key}#{count}")
        ui

      kind == "actor.spawn" and status == "ok" ->
        ui

      true ->
        reason = if p["reason"], do: " (#{p["reason"]})", else: ""
        IO.puts("[tool] #{kind} -> #{status}#{reason}")
        ui
    end
  end

  defp render_event(%{"kind" => "capability.denied", "payload" => p}, _session, ui)
       when is_map(p) do
    IO.puts("\n[denied] #{p["kind"]}: #{p["reason"]}")
    ui
  end

  defp render_event(%{"kind" => "lifecycle." <> phase}, _session, ui) do
    IO.puts("\n[lifecycle] #{phase}")
    ui
  end

  defp render_event(
         %{"kind" => "message.received", "payload" => %{"kind" => "effect.result"}},
         _session,
         ui
       ),
       do: ui

  defp render_event(%{"kind" => "message.received"}, _session, ui), do: %{ui | streamed: false}
  defp render_event(%{"kind" => "usage.recorded"}, _session, ui), do: ui

  defp render_event(%{"kind" => "approval.resolved", "payload" => p}, session, ui)
       when is_map(p) do
    if is_binary(p["effect_id"]) do
      Agent.update(session, fn st ->
        %{
          st
          | pending_approvals:
              Enum.reject(st.pending_approvals, fn {_aid, eid} -> eid == p["effect_id"] end)
        }
      end)
    end

    IO.puts("\n[approval] #{p["effect_id"]} -> #{p["decision"]}")
    ui
  end

  defp render_event(%{"kind" => kind, "seq" => seq, "payload" => payload}, _session, ui) do
    IO.puts("\n[##{seq} #{kind}] #{Jason.encode!(payload)}")
    ui
  end

  defp render_event(ev, _session, ui) do
    IO.puts("\n[event] #{Jason.encode!(ev)}")
    ui
  end

  # -- Channel event rendering --

  defp render_channel_event(
         %{"kind" => "channel.stream.delta", "agent_id" => aid, "payload" => %{"delta" => delta}} =
           ev,
         _session,
         ui
       )
       when is_binary(delta) do
    agent_name = ev["agent_name"] || aid

    if Map.get(ui, :active_speaker) != aid do
      IO.write("\n[#{agent_name}] ")
    end

    IO.write(delta)

    ui
    |> Map.put(:active_speaker, aid)
    |> Map.put(:channel_streams, MapSet.put(ui.channel_streams, aid))
  end

  defp render_channel_event(%{"kind" => "channel.stream.end", "agent_id" => aid}, _session, ui) do
    if Map.get(ui, :active_speaker) == aid do
      IO.puts("")
    end

    next_speaker =
      if Map.get(ui, :active_speaker) == aid, do: nil, else: Map.get(ui, :active_speaker)

    Map.put(ui, :active_speaker, next_speaker)
  end

  defp render_channel_event(%{"kind" => "channel.message"} = ev, _session, ui) do
    sender_id = ev["sender_id"] || ""
    sender_name = ev["sender_name"] || sender_id
    text = get_in(ev, ["body", "text"]) || ""

    if ev["sender_type"] == "agent" and MapSet.member?(ui.channel_streams, sender_id) do
      ui
      |> Map.put(:channel_streams, MapSet.delete(ui.channel_streams, sender_id))
      |> Map.put(
        :active_speaker,
        if(Map.get(ui, :active_speaker) == sender_id, do: nil, else: Map.get(ui, :active_speaker))
      )
    else
      IO.puts("\n[#{sender_name}] #{text}")
      Map.put(ui, :active_speaker, nil)
    end
  end

  defp render_channel_event(
         %{"kind" => "channel.tool.started", "payload" => p} = ev,
         _session,
         ui
       )
       when is_map(p) do
    agent_name = ev["agent_name"] || ev["agent_id"] || "agent"
    IO.puts("\n[#{agent_name}] [tool] #{p["kind"]}...")
    ui
  end

  defp render_channel_event(
         %{"kind" => "channel.tool.completed", "payload" => p} = ev,
         _session,
         ui
       )
       when is_map(p) do
    agent_name = ev["agent_name"] || ev["agent_id"] || "agent"
    status = p["status"] || "ok"
    reason = if p["reason"], do: " (#{p["reason"]})", else: ""
    IO.puts("[#{agent_name}] [tool] #{p["kind"]} -> #{status}#{reason}")
    ui
  end

  defp render_channel_event(
         %{"kind" => "channel.approval.requested", "agent_id" => aid, "payload" => p} = ev,
         session,
         ui
       )
       when is_map(p) do
    eff_id = p["effect_id"]
    kind = p["kind"]
    agent_name = ev["agent_name"] || aid

    if is_binary(eff_id) and eff_id != "" do
      Agent.update(session, fn st ->
        entry = {aid, eff_id}

        pending =
          if Enum.any?(st.pending_approvals, &(&1 == entry)) do
            st.pending_approvals
          else
            st.pending_approvals ++ [entry]
          end

        %{st | pending_approvals: pending}
      end)
    end

    IO.puts("\n[approval required] agent=#{agent_name} effect=#{eff_id} kind=#{kind}")
    IO.puts("  #{Jason.encode!(p["input"] || %{})}")
    IO.puts("  -> type /approve #{eff_id} (or /approve) or /deny #{eff_id}")
    ui
  end

  defp render_channel_event(
         %{"kind" => "channel.approval.resolved", "agent_id" => aid, "payload" => p},
         session,
         ui
       )
       when is_map(p) do
    if is_binary(p["effect_id"]) do
      Agent.update(session, fn st ->
        %{
          st
          | pending_approvals:
              Enum.reject(st.pending_approvals, fn {a, eid} ->
                eid == p["effect_id"] and (is_nil(aid) or a == aid)
              end)
        }
      end)
    end

    IO.puts("\n[approval] #{p["effect_id"]} -> #{p["decision"]}")
    ui
  end

  defp render_channel_event(%{"kind" => "channel.member.joined"} = ev, _session, ui) do
    IO.puts("\n[channel] #{ev["display_name"] || ev["member_id"]} joined")
    ui
  end

  defp render_channel_event(%{"kind" => "channel.member.left"} = ev, _session, ui) do
    IO.puts("\n[channel] #{ev["member_id"]} left")
    ui
  end

  defp render_channel_event(_ev, _session, ui), do: ui

  # -- Input loop --

  defp input_loop(conn, session, from_addr) do
    %{mode: mode, target_id: target_id, agent_id: agent_id, name: name} =
      Agent.get(session, & &1)

    case IO.gets("#{name}> ") do
      :eof ->
        close(conn)

      {:error, _} ->
        close(conn)

      line when is_binary(line) ->
        trimmed = String.trim(line)

        cond do
          trimmed == "/quit" or trimmed == "/exit" ->
            close(conn)

          trimmed == "/help" ->
            IO.puts(chat_help())
            input_loop(conn, session, from_addr)

          trimmed == "/channels" ->
            handle_list_channels(conn, session, target_id, from_addr)
            input_loop(conn, session, from_addr)

          trimmed == "/join" or String.starts_with?(trimmed, "/join ") ->
            target = trimmed |> String.replace_prefix("/join", "") |> String.trim()
            handle_join_channel(conn, session, mode, target_id, target, from_addr)
            input_loop(conn, session, from_addr)

          trimmed == "/members" ->
            if mode == :channel do
              handle_channel_members(conn, session, target_id, from_addr)
            else
              IO.puts("/members is only available inside a channel (use /join #channel).")
            end

            input_loop(conn, session, from_addr)

          trimmed == "/invite" or String.starts_with?(trimmed, "/invite ") ->
            rest = trimmed |> String.replace_prefix("/invite", "") |> String.trim()

            if mode == :channel do
              handle_channel_invite(conn, session, target_id, rest, from_addr)
            else
              IO.puts("/invite is only available inside a channel (use /join #channel).")
            end

            input_loop(conn, session, from_addr)

          trimmed == "/agents" ->
            handle_list_agents(conn, session, agent_id)
            input_loop(conn, session, from_addr)

          trimmed == "/switch" or String.starts_with?(trimmed, "/switch ") ->
            target = trimmed |> String.replace_prefix("/switch", "") |> String.trim()

            if channel_target?(target) do
              handle_join_channel(conn, session, mode, target_id, target, from_addr)
            else
              handle_switch(conn, session, mode, target_id, target)
            end

            input_loop(conn, session, from_addr)

          trimmed == "/prompt" or String.starts_with?(trimmed, "/prompt ") ->
            if mode == :agent do
              text = trimmed |> String.replace_prefix("/prompt", "") |> String.trim()
              handle_prompt_update(conn, session, agent_id, from_addr, text)
            else
              IO.puts("/prompt is for direct agent chat (use /switch <agent> first).")
            end

            input_loop(conn, session, from_addr)

          trimmed == "/status" ->
            if mode == :agent do
              handle_status(conn, session, agent_id)
            else
              handle_channel_members(conn, session, target_id, from_addr)
            end

            input_loop(conn, session, from_addr)

          trimmed in ["/pause", "/resume", "/hibernate", "/stop"] ->
            if mode == :agent do
              type = "agent." <> String.replace_prefix(trimmed, "/", "")

              case sync_request(conn, session, %{"type" => type, "agent_id" => agent_id}) do
                {:ok, %{"ok" => true, "status" => status}} -> IO.puts("[status] #{status}")
                {:ok, %{"ok" => true}} -> :ok
                {:ok, %{"error" => err}} -> IO.puts("[error] #{err}")
                {:error, reason} -> IO.puts("[error] #{inspect(reason)}")
              end
            else
              IO.puts("#{trimmed} is for direct agent chat (use /switch <agent> first).")
            end

            input_loop(conn, session, from_addr)

          trimmed == "/approve" or String.starts_with?(trimmed, "/approve ") ->
            eff_res = extract_effect_id(trimmed, "/approve", session, agent_id)
            handle_approval(conn, session, eff_res, "allow_once", from_addr)
            input_loop(conn, session, from_addr)

          trimmed == "/deny" or String.starts_with?(trimmed, "/deny ") ->
            eff_res = extract_effect_id(trimmed, "/deny", session, agent_id)
            handle_approval(conn, session, eff_res, "deny", from_addr)
            input_loop(conn, session, from_addr)

          trimmed == "/steer" or String.starts_with?(trimmed, "/steer ") ->
            text = trimmed |> String.replace_prefix("/steer", "") |> String.trim()

            if text == "" do
              IO.puts("Usage: /steer <text>")
            else
              if mode == :channel do
                send_channel_post(conn, target_id, from_addr, text, "interrupt")
              else
                send_chat_frame(conn, agent_id, from_addr, text, "interrupt")
              end
            end

            input_loop(conn, session, from_addr)

          String.starts_with?(trimmed, "/") ->
            IO.puts("Unknown command #{trimmed}. Type /help for available commands.")
            input_loop(conn, session, from_addr)

          trimmed == "" ->
            input_loop(conn, session, from_addr)

          true ->
            if mode == :channel do
              send_channel_post(conn, target_id, from_addr, trimmed, "queue")
            else
              send_chat_frame(conn, agent_id, from_addr, trimmed, "queue")
            end

            input_loop(conn, session, from_addr)
        end
    end
  end

  defp handle_list_channels(conn, session, current_id, from_addr) do
    case sync_request(conn, session, %{"type" => "channel.list", "from" => from_addr}) do
      {:ok, %{"ok" => true, "channels" => []}} ->
        IO.puts("(no channels — create one with `mix ox.channel create <name>`)")

      {:ok, %{"ok" => true, "channels" => channels}} ->
        Enum.each(channels, fn ch ->
          marker = if ch["channel_id"] == current_id, do: "* ", else: "  "
          mcount = length(ch["members"] || [])

          IO.puts(
            "#{marker}##{ch["name"]}\t(#{ch["channel_id"]})\t#{ch["visibility"]}\tmembers=#{mcount}\tmsgs=#{ch["last_seq"]}"
          )
        end)

      {:ok, %{"error" => err}} ->
        IO.puts("[error] #{err}")

      {:error, reason} ->
        IO.puts("[error] #{inspect(reason)}")
    end
  end

  defp handle_join_channel(conn, session, current_mode, current_id, target, from_addr) do
    if target == "" do
      IO.puts("Usage: /join <#channel-name-or-id>")
    else
      case sync_request(conn, session, %{
             "type" => "subscribe_channel",
             "channel_id" => target,
             "since_seq" => 0,
             "from" => from_addr
           }) do
        {:ok, %{"ok" => true} = sub} ->
          new_id = sub["channel_id"] || target
          new_name = sub["channel_name"] || String.trim_leading(target, "#")
          unsubscribe_previous(conn, session, current_mode, current_id, :channel, new_id)
          IO.puts("Joined ##{new_name} (#{new_id}) [replayed #{sub["replayed"] || 0}].")

        {:ok, %{"error" => err}} ->
          IO.puts("[error] could not join #{target}: #{err}")

        {:error, reason} ->
          IO.puts("[error] join failed: #{inspect(reason)}")
      end
    end
  end

  defp handle_channel_members(conn, session, channel_id, from_addr) do
    case sync_request(conn, session, %{
           "type" => "channel.get",
           "channel_id" => channel_id,
           "from" => from_addr
         }) do
      {:ok, %{"ok" => true, "channel" => ch}} ->
        IO.puts("Channel: ##{ch["name"]} (#{ch["channel_id"]}) [#{ch["visibility"]}]")
        if ch["topic"] != "", do: IO.puts("Topic:   #{ch["topic"]}")
        IO.puts("Members:")

        Enum.each(ch["members"] || [], fn m ->
          extra = if m["member_type"] == "agent", do: " trigger=#{m["trigger_mode"]}", else: ""
          IO.puts("  - #{m["display_name"]} (#{m["member_type"]}, #{m["role"]}#{extra})")
        end)

      {:ok, %{"error" => err}} ->
        IO.puts("[error] #{err}")

      {:error, reason} ->
        IO.puts("[error] #{inspect(reason)}")
    end
  end

  defp handle_channel_invite(conn, session, channel_id, rest, from_addr) do
    parts = String.split(rest, ~r/\s+/, trim: true)

    case parts do
      [] ->
        IO.puts("Usage: /invite <agent-or-user> [auto|always|mention|muted]")

      [member | maybe_mode] ->
        trigger = List.first(maybe_mode) || "auto"

        case sync_request(conn, session, %{
               "type" => "channel.add_member",
               "channel_id" => channel_id,
               "member" => member,
               "trigger_mode" => trigger,
               "from" => from_addr
             }) do
          {:ok, %{"ok" => true, "member" => m}} ->
            IO.puts(
              "Invited #{m["display_name"]} (#{m["member_type"]}, trigger=#{m["trigger_mode"]})."
            )

          {:ok, %{"error" => err}} ->
            IO.puts("[error] #{err}")

          {:error, reason} ->
            IO.puts("[error] #{inspect(reason)}")
        end
    end
  end

  defp unsubscribe_previous(conn, session, prev_mode, prev_id, next_mode, next_id) do
    unless prev_mode == next_mode and prev_id == next_id do
      frame =
        if prev_mode == :channel do
          %{"type" => "unsubscribe_channel", "channel_id" => prev_id}
        else
          %{"type" => "unsubscribe", "agent_id" => prev_id}
        end

      _ = sync_request(conn, session, frame)
    end
  end

  defp handle_list_agents(conn, session, current_id) do
    case sync_request(conn, session, %{"type" => "agent.list"}) do
      {:ok, %{"ok" => true, "agents" => []}} ->
        IO.puts("(no agents)")

      {:ok, %{"ok" => true, "agents" => agents}} ->
        Enum.each(agents, fn a ->
          marker = if a["agent_id"] == current_id, do: "* ", else: "  "
          name = a["name"] || "-"
          IO.puts("#{marker}#{name}\t(#{a["agent_id"]})\t#{a["status"]}\tseq=#{a["last_seq"]}")
        end)

      {:ok, %{"error" => err}} ->
        IO.puts("[error] #{err}")

      {:error, reason} ->
        IO.puts("[error] #{inspect(reason)}")
    end
  end

  defp handle_switch(conn, session, current_mode, current_id, target) do
    if target == "" do
      IO.puts("Usage: /switch <agent-name-or-id>")
    else
      # Subscribe to target first so a lookup/transport failure never drops the active subscription.
      case sync_request(conn, session, %{
             "type" => "subscribe",
             "agent_id" => target,
             "since_seq" => 0
           }) do
        {:ok, %{"ok" => true} = sub} ->
          new_id = sub["agent_id"] || target
          new_name = sub["name"] || new_id
          unsubscribe_previous(conn, session, current_mode, current_id, :agent, new_id)
          IO.puts("Switched to #{new_name} (#{new_id}) [replayed #{sub["replayed"] || 0}].")

        {:ok, %{"error" => err}} ->
          IO.puts("[error] could not switch to #{target}: #{err}")

        {:error, reason} ->
          IO.puts("[error] switch failed: #{inspect(reason)}")
      end
    end
  end

  defp handle_prompt_update(conn, session, agent_id, from_addr, text) do
    if text == "" do
      IO.puts("Usage: /prompt <new durable system prompt>")
    else
      frame = %{
        "type" => "message",
        "id" => ID.generate("msg"),
        "from" => from_addr,
        "to" => agent_id,
        "kind" => "purpose.update",
        "delivery" => "queue",
        "body" => %{"system_prompt" => text},
        "ts_ms" => System.system_time(:millisecond)
      }

      case sync_request(conn, session, frame) do
        {:ok, %{"ok" => true}} -> :ok
        {:ok, %{"error" => err}} -> IO.puts("[error] #{err}")
        {:error, reason} -> IO.puts("[error] #{inspect(reason)}")
      end
    end
  end

  defp handle_status(conn, session, agent_id) do
    case sync_request(conn, session, %{"type" => "agent.status", "agent_id" => agent_id}) do
      {:ok, %{"ok" => true} = reply} ->
        IO.puts("Agent:   #{reply["name"] || "-"} (#{reply["agent_id"]})")

        IO.puts(
          "Status:  #{reply["status"]}  seq=#{reply["seq"]}  v=#{reply["artifact_version"]}"
        )

        if is_map(reply["state"]) do
          st = reply["state"]

          if model = st["model"],
            do: IO.puts("Model:   #{model} (#{st["provider"] || "default"})")

          if sp = st["system_prompt"], do: IO.puts("Purpose: #{truncate(sp, 200)}")
        end

        if is_list(reply["pending_approvals"]) and reply["pending_approvals"] != [] do
          IO.puts("Pending: #{Enum.join(reply["pending_approvals"], ", ")}")
        end

        if is_number(reply["spent_usd"]) do
          IO.puts("Spend:   $#{Float.round(reply["spent_usd"] * 1.0, 6)}")
        end

      {:ok, %{"error" => err}} ->
        IO.puts("[error] #{err}")

      {:error, reason} ->
        IO.puts("[error] #{inspect(reason)}")
    end
  end

  defp handle_approval(_conn, _session, :none, _decision, _from_addr) do
    IO.puts("No pending approval remembered. Specify an effect ID: /approve <effect_id>")
  end

  defp handle_approval(_conn, _session, {:ambiguous, entries}, decision, _from_addr) do
    cmd = if decision == "deny", do: "/deny", else: "/approve"
    ids = Enum.map(entries, fn {_aid, eid} -> eid end)
    IO.puts("Multiple pending approvals (#{Enum.join(ids, ", ")}). Specify: #{cmd} <effect_id>")
  end

  defp handle_approval(_conn, _session, {:missing_agent, eff_id}, _decision, _from_addr) do
    IO.puts("Unknown owning agent for #{eff_id}. Switch to the agent or wait for approval card.")
  end

  defp handle_approval(conn, session, {:ok, target_agent_id, eff_id}, decision, from_addr) do
    case sync_request(conn, session, %{
           "type" => "approval.decision",
           "agent_id" => target_agent_id,
           "effect_id" => eff_id,
           "decision" => decision,
           "from" => from_addr
         }) do
      {:ok, %{"ok" => true}} ->
        Agent.update(session, fn st ->
          %{
            st
            | pending_approvals:
                Enum.reject(st.pending_approvals, fn {_a, eid} -> eid == eff_id end)
          }
        end)

        :ok

      {:ok, %{"error" => err}} ->
        IO.puts("[error] #{err}")

      {:error, reason} ->
        IO.puts("[error] #{inspect(reason)}")
    end
  end

  defp extract_effect_id(trimmed, prefix, session, default_agent_id) do
    rest = trimmed |> String.replace_prefix(prefix, "") |> String.trim()
    pending = Agent.get(session, & &1.pending_approvals)

    if rest != "" do
      matches = Enum.filter(pending, fn {_aid, eid} -> eid == rest end)

      case matches do
        [{aid, ^rest}] when is_binary(aid) ->
          {:ok, aid, rest}

        [_ | _] = many ->
          {:ambiguous, many}

        [] ->
          if is_binary(default_agent_id),
            do: {:ok, default_agent_id, rest},
            else: {:missing_agent, rest}
      end
    else
      case pending do
        [] -> :none
        [{aid, only}] when is_binary(aid) -> {:ok, aid, only}
        many -> {:ambiguous, many}
      end
    end
  end

  defp send_channel_post(conn, channel_id, from_addr, text, delivery) do
    case send_frame(conn, %{
           "type" => "channel.post",
           "channel_id" => channel_id,
           "from" => from_addr,
           "text" => text,
           "delivery" => delivery
         }) do
      :ok -> :ok
      {:error, reason} -> IO.puts("[error] failed to post to channel: #{inspect(reason)}")
    end
  end

  defp send_chat_frame(conn, agent_id, from_addr, text, delivery) do
    case send_frame(conn, %{
           "type" => "message",
           "id" => ID.generate("msg"),
           "from" => from_addr,
           "to" => agent_id,
           "kind" => "chat.message",
           "delivery" => delivery,
           "body" => %{"text" => text},
           "ts_ms" => System.system_time(:millisecond)
         }) do
      :ok -> :ok
      {:error, reason} -> IO.puts("[error] failed to send message: #{inspect(reason)}")
    end
  end

  defp sync_request(conn, session, frame, timeout \\ 5_000) do
    req_id = "chat_#{System.unique_integer([:positive])}"
    frame = Map.put(frame, "req_id", req_id)
    caller = self()

    Agent.update(session, fn st -> %{st | waiters: Map.put(st.waiters, req_id, caller)} end)

    case send_frame(conn, frame) do
      :ok ->
        receive do
          {:ox_reply, ^req_id, reply} -> {:ok, reply}
        after
          timeout ->
            _ = pop_waiter(session, req_id)
            {:error, :timeout}
        end

      {:error, reason} ->
        _ = pop_waiter(session, req_id)
        {:error, reason}
    end
  end

  defp pop_waiter(_session, nil), do: nil

  defp pop_waiter(session, req_id) do
    Agent.get_and_update(session, fn st ->
      {pid, rest} = Map.pop(st.waiters, req_id)
      {pid, %{st | waiters: rest}}
    end)
  end

  # -- Transport dispatch --

  defp send_frame({:ws, client}, frame), do: WsClient.send_frame(client, frame)
  defp send_frame({:uds, sock}, frame), do: Client.send_frame(sock, frame)

  defp recv_frame({:ws, client}, timeout), do: WsClient.recv_frame(client, timeout)
  defp recv_frame({:uds, sock}, timeout), do: Client.recv_frame(sock, timeout)

  defp request({:ws, client}, frame, timeout), do: WsClient.request(client, frame, timeout)
  defp request({:uds, sock}, frame, timeout), do: Client.request(sock, frame, timeout)

  defp close({:ws, client}), do: WsClient.close(client)
  defp close({:uds, sock}), do: Client.close(sock)

  defp default_socket_path do
    case System.get_env("OX_RUNTIME_DATA_DIR") do
      dir when is_binary(dir) and dir != "" -> Path.join(dir, "runtime.sock")
      _ -> Path.join(Path.expand("~/.ox-runtime"), "runtime.sock")
    end
  end

  defp chat_help do
    """
    In-chat commands:
      /channels           list visible persisted channels (* = active)
      /join <#name|id>    join & switch live chat into a channel
      /members            list members & agent trigger modes in current channel
      /invite <m> [mode]  invite agent or user into channel (mode: auto|always|mention|muted)
      /agents             list all agents on this runtime (* = active)
      /switch <name|id>   switch live chat to another agent (or #channel)
      /prompt <text>      update this agent's durable system prompt / purpose
      /steer <text>       interrupt active LLM stream with new guidance
      /approve [eff_id]   approve gated capability request (default: latest pending)
      /deny [eff_id]      deny gated capability request (default: latest pending)
      /status             show agent lifecycle status (or channel members)
      /pause /resume      pause or resume message processing
      /hibernate          hibernate agent (preserves durable checkpoint)
      /stop               permanently terminate agent
      /quit               detach from chat (agent keeps running)
    """
  end

  # -- Helpers --

  defp get_csv_opt(opts, key) when is_list(opts) do
    opts
    |> Keyword.get_values(key)
    |> Enum.flat_map(&parse_csv/1)
    |> Enum.uniq()
  end

  defp parse_csv(nil), do: []

  defp parse_csv(list) when is_list(list) do
    list |> Enum.flat_map(&parse_csv/1) |> Enum.uniq()
  end

  defp parse_csv(str) when is_binary(str) do
    str
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp maybe_put_nonempty(map, _key, nil), do: map

  defp maybe_put_nonempty(map, key, val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: map, else: Map.put(map, key, trimmed)
  end

  defp maybe_put_list(map, _key, []), do: map
  defp maybe_put_list(map, key, list) when is_list(list), do: Map.put(map, key, list)

  defp maybe_put_no_approval(map, true), do: Map.put(map, "require_approval", false)
  defp maybe_put_no_approval(map, _), do: map

  defp truncate(str, max) when is_binary(str) and byte_size(str) > max do
    String.slice(str, 0, max) <> "..."
  end

  defp truncate(str, _max) when is_binary(str), do: str
  defp truncate(_, _), do: ""
end
