defmodule OxRuntime.Transport.Connection do
  @moduledoc """
  Handles a single NDJSON client connection over the local Unix Domain Socket.
  """

  use GenServer

  alias OxRuntime.{CapabilityProxy, Channels, EventBus, ID, Packages, Store}

  @max_buffer_bytes 22 * 1024 * 1024
  @max_replay_events 5_000
  @allowed_create_keys ~w(
    name preset prompt system_prompt purpose model provider greeting
    allow_hosts allow_services allow_s3_prefixes allow_s3_write_prefixes
    allow_regions duckdb_views require_approval owner
  )

  def start(socket) do
    GenServer.start(__MODULE__, socket)
  end

  @impl true
  def init(socket) do
    {:ok,
     %{
       socket: socket,
       buffer: "",
       subscriptions: MapSet.new(),
       channel_subscriptions: MapSet.new(),
       addresses: MapSet.new()
     }}
  end

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.subscriptions, &EventBus.unsubscribe/1)
    Enum.each(state.channel_subscriptions, &EventBus.unsubscribe_channel/1)
    Enum.each(state.addresses, &EventBus.unsubscribe_address/1)
    :gen_tcp.close(state.socket)
    :ok
  end

  @impl true
  def handle_info(:activate, %{socket: socket} = state) do
    :inet.setopts(socket, active: :once)
    {:noreply, state}
  end

  def handle_info({:tcp, socket, chunk}, state) do
    if byte_size(state.buffer) + byte_size(chunk) > @max_buffer_bytes do
      send_frame(socket, %{
        "v" => 0,
        "type" => "error",
        "error" => "frame_too_large",
        "detail" => "buffer exceeded #{@max_buffer_bytes} bytes"
      })

      {:stop, :normal, state}
    else
      {lines, rest} = extract_lines(state.buffer <> chunk)

      next_state =
        Enum.reduce(lines, %{state | buffer: rest}, fn line, acc ->
          trimmed = String.trim(line)

          if trimmed == "" do
            acc
          else
            case Jason.decode(trimmed) do
              {:ok, frame} when is_map(frame) ->
                handle_frame(frame, acc)

              {:ok, _non_map} ->
                send_frame(socket, %{
                  "v" => 0,
                  "type" => "error",
                  "error" => "invalid_frame"
                })

                acc

              {:error, reason} ->
                send_frame(socket, %{
                  "v" => 0,
                  "type" => "error",
                  "error" => "invalid_json",
                  "detail" => Exception.message(reason)
                })

                acc
            end
          end
        end)

      :inet.setopts(socket, active: :once)
      {:noreply, next_state}
    end
  end

  def handle_info({:tcp_closed, _socket}, state) do
    {:stop, :normal, state}
  end

  def handle_info({:tcp_error, _socket, _reason}, state) do
    {:stop, :normal, state}
  end

  def handle_info({:ox_event, event}, %{socket: socket} = state) do
    send_frame(socket, event)
    {:noreply, state}
  end

  def handle_info({:ox_message, message}, %{socket: socket} = state) do
    send_frame(socket, message)
    {:noreply, state}
  end

  def handle_info({:ox_channel_event, event}, %{socket: socket} = state) do
    send_frame(socket, event)
    {:noreply, state}
  end

  defp extract_lines(data) do
    parts = String.split(data, "\n")
    {complete, [rest]} = Enum.split(parts, length(parts) - 1)
    {complete, rest}
  end

  # -- Frame dispatch --

  defp handle_frame(%{"type" => "ping"} = frame, state) do
    reply_ok(state.socket, frame, %{"pong" => true, "ts_ms" => System.system_time(:millisecond)})
    state
  end

  defp handle_frame(%{"type" => "artifact.put", "wasm_b64" => b64} = frame, state)
       when is_binary(b64) do
    case Base.decode64(b64) do
      {:ok, <<0, "asm", _::binary>> = bytes} ->
        case OxRuntime.put_artifact(bytes) do
          {:ok, sha256} -> reply_ok(state.socket, frame, %{"sha256" => sha256})
          {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
        end

      {:ok, _not_wasm} ->
        reply_err(state.socket, frame, "invalid_wasm_magic")

      :error ->
        reply_err(state.socket, frame, "invalid_base64")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.create"} = frame, state) do
    params = Map.take(frame, @allowed_create_keys)

    case OxRuntime.create_agent(params) do
      {:ok, %{agent_id: agent_id, name: name}} ->
        reply_ok(state.socket, frame, %{"agent_id" => agent_id, "name" => name})

      {:error, reason} ->
        reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.spawn", "spec" => spec} = frame, state)
       when is_map(spec) do
    init_config = Map.get(frame, "init", %{})

    case OxRuntime.spawn_agent(spec, if(is_map(init_config), do: init_config, else: %{})) do
      {:ok, agent_id} -> reply_ok(state.socket, frame, %{"agent_id" => agent_id})
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.list"} = frame, state) do
    agents =
      OxRuntime.list_agents()
      |> Enum.map(&serialize_agent/1)

    reply_ok(state.socket, frame, %{"agents" => agents})
    state
  end

  defp handle_frame(%{"type" => "agent.get", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    case OxRuntime.resolve_agent(id_or_name) do
      {:ok, agent} -> reply_ok(state.socket, frame, %{"agent" => serialize_agent(agent)})
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.events", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    since_seq =
      case Map.get(frame, "since_seq", 0) do
        n when is_integer(n) and n >= 0 -> n
        _ -> 0
      end

    limit =
      case Map.get(frame, "limit", 1_000) do
        n when is_integer(n) and n > 0 -> min(n, 10_000)
        _ -> 1_000
      end

    case OxRuntime.resolve_agent(id_or_name) do
      {:ok, %{agent_id: agent_id}} ->
        events = Store.list_events_limited(agent_id, since_seq, limit)
        reply_ok(state.socket, frame, %{"agent_id" => agent_id, "events" => events})

      {:error, :not_found} ->
        reply_err(state.socket, frame, "not_found")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.status", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    case OxRuntime.read_agent_status(id_or_name) do
      {:ok, status} ->
        reply_ok(state.socket, frame, %{
          "agent_id" => status.agent_id,
          "name" => status.name,
          "status" => status.status,
          "artifact_sha256" => status.artifact_sha256,
          "artifact_version" => status.artifact_version,
          "seq" => status.seq,
          "state" => status.state,
          "pending_approvals" => status.pending_approvals,
          "in_flight_effects" => status.in_flight_effects,
          "spent_usd" => status.spent_usd
        })

      {:error, :not_found} ->
        reply_err(state.socket, frame, "not_found")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.pause", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.pause_agent(agent_id) do
      reply_ok(state.socket, frame, %{"agent_id" => agent_id, "status" => "paused"})
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.resume", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.resume_agent(agent_id) do
      reply_ok(state.socket, frame, %{"agent_id" => agent_id, "status" => "idle"})
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.hibernate", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.hibernate_agent(agent_id) do
      reply_ok(state.socket, frame, %{"agent_id" => agent_id, "status" => "hibernated"})
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.stop", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.stop_agent(agent_id) do
      reply_ok(state.socket, frame, %{"agent_id" => agent_id, "status" => "terminated"})
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(
         %{
           "type" => "agent.upgrade",
           "agent_id" => id_or_name,
           "sha256" => sha256,
           "version" => version
         } = frame,
         state
       )
       when is_binary(id_or_name) and is_binary(sha256) and is_binary(version) do
    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.upgrade_agent(agent_id, sha256, version) do
      reply_ok(state.socket, frame, %{"agent_id" => agent_id, "version" => version})
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "subscribe", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    since_seq =
      case Map.get(frame, "since_seq", nil) do
        n when is_integer(n) and n >= 0 -> n
        _ -> nil
      end

    case OxRuntime.resolve_agent(id_or_name) do
      {:ok, %{agent_id: agent_id, name: name}} ->
        {:ok, replay} =
          if MapSet.member?(state.subscriptions, agent_id) do
            events =
              if is_integer(since_seq),
                do: Store.list_events_limited(agent_id, since_seq, @max_replay_events),
                else: []

            {:ok, events}
          else
            EventBus.subscribe(agent_id, since_seq: since_seq, limit: @max_replay_events)
          end

        reply_ok(state.socket, frame, %{
          "agent_id" => agent_id,
          "name" => name,
          "replayed" => length(replay)
        })

        Enum.each(replay, fn ev -> send_frame(state.socket, ev) end)
        %{state | subscriptions: MapSet.put(state.subscriptions, agent_id)}

      {:error, :not_found} ->
        reply_err(state.socket, frame, "not_found")
        state
    end
  end

  defp handle_frame(%{"type" => "unsubscribe", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    agent_id =
      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, %{agent_id: id}} -> id
        _ -> id_or_name
      end

    EventBus.unsubscribe(agent_id)
    reply_ok(state.socket, frame, %{"agent_id" => agent_id})
    %{state | subscriptions: MapSet.delete(state.subscriptions, agent_id)}
  end

  defp handle_frame(%{"type" => "subscribe_address", "address" => address} = frame, state)
       when is_binary(address) do
    unless MapSet.member?(state.addresses, address) do
      :ok = EventBus.subscribe_address(address)
    end

    reply_ok(state.socket, frame, %{"address" => address})
    %{state | addresses: MapSet.put(state.addresses, address)}
  end

  defp handle_frame(%{"type" => "message", "to" => to} = frame, state) when is_binary(to) do
    delivery = Map.get(frame, "delivery", "queue")
    kind = Map.get(frame, "kind", "chat.message")

    cond do
      delivery not in ["queue", "interrupt"] ->
        reply_err(state.socket, frame, "invalid_delivery")

      not is_binary(kind) or CapabilityProxy.reserved_runtime_kind?(kind) ->
        reply_err(state.socket, frame, "reserved_message_kind")

      true ->
        case OxRuntime.resolve_agent(to) do
          {:ok, %{agent_id: agent_id}} ->
            from =
              case Map.get(frame, "from") do
                f when is_binary(f) and f != "" -> f
                _ -> "operator:local"
              end

            msg =
              frame
              |> Map.put("v", 0)
              |> Map.put(
                "id",
                if(is_binary(Map.get(frame, "id")), do: frame["id"], else: ID.generate("msg"))
              )
              |> Map.put("from", from)
              |> Map.put("to", agent_id)
              |> Map.put("kind", kind)
              |> Map.put("delivery", delivery)
              |> Map.put("ts_ms", System.system_time(:millisecond))

            case OxRuntime.send_message(agent_id, msg) do
              :ok ->
                reply_ok(state.socket, frame, %{
                  "delivered" => true,
                  "id" => msg["id"],
                  "agent_id" => agent_id
                })

              {:error, reason} ->
                reply_err(state.socket, frame, inspect(reason))
            end

          {:error, :not_found} ->
            reply_err(state.socket, frame, "not_found")
        end
    end

    state
  end

  defp handle_frame(
         %{
           "type" => "approval.decision",
           "agent_id" => id_or_name,
           "effect_id" => effect_id,
           "decision" => decision
         } = frame,
         state
       )
       when is_binary(id_or_name) and is_binary(effect_id) and is_binary(decision) do
    if decision not in ["allow_once", "allow_session", "deny"] do
      reply_err(state.socket, frame, "invalid_decision")
    else
      from =
        case Map.get(frame, "from") do
          f when is_binary(f) and f != "" -> f
          _ -> "operator:local"
        end

      with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
           :ok <- OxRuntime.resolve_approval(agent_id, effect_id, decision, from) do
        reply_ok(state.socket, frame, %{
          "agent_id" => agent_id,
          "effect_id" => effect_id,
          "decision" => decision
        })
      else
        {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
        {:error, :forbidden} -> reply_err(state.socket, frame, "operator_principal_required")
        {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
      end
    end

    state
  end

  # -- Channel frames (parity with Gateway.Socket) --

  defp handle_frame(%{"type" => "channel.create"} = frame, state) do
    from = resolve_uds_principal(frame)

    case Channels.create(frame, from) do
      {:ok, ch} -> reply_ok(state.socket, frame, %{"channel" => Channels.serialize(ch)})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "channel.list"} = frame, state) do
    from = resolve_uds_principal(frame)
    channels = Channels.list_for_principal(from) |> Enum.map(&Channels.serialize/1)
    reply_ok(state.socket, frame, %{"channels" => channels})
    state
  end

  defp handle_frame(%{"type" => "channel.get", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    case Channels.get_for_principal(ref, from) do
      {:ok, ch} -> reply_ok(state.socket, frame, %{"channel" => Channels.serialize(ch)})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(%{"type" => type, "channel_id" => ref} = frame, state)
       when type in ["channel.add_member", "channel.join"] and is_binary(ref) do
    from = resolve_uds_principal(frame)

    member_ref =
      Map.get(frame, "member") || Map.get(frame, "member_id") || Map.get(frame, "agent") || from

    if is_binary(member_ref) do
      case Channels.add_member(ref, member_ref, frame, from) do
        {:ok, m} -> reply_ok(state.socket, frame, %{"member" => m})
        {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
      end
    else
      reply_err(state.socket, frame, "missing_member")
    end

    state
  end

  defp handle_frame(%{"type" => "channel.remove_member", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    member_ref =
      Map.get(frame, "member") || Map.get(frame, "member_id") || Map.get(frame, "agent")

    if is_binary(member_ref) and String.trim(member_ref) != "" do
      case Channels.remove_member(ref, member_ref, from) do
        :ok -> reply_ok(state.socket, frame, %{"removed" => true})
        {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
      end
    else
      reply_err(state.socket, frame, "missing_member")
    end

    state
  end

  defp handle_frame(%{"type" => "channel.messages", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    since_seq =
      case Map.get(frame, "since_seq", 0) do
        n when is_integer(n) and n >= 0 -> n
        _ -> 0
      end

    limit =
      case Map.get(frame, "limit", 200) do
        n when is_integer(n) and n > 0 -> min(n, @max_replay_events)
        _ -> 200
      end

    case Channels.list_messages(ref, from, since_seq, limit) do
      {:ok, ch, msgs} ->
        reply_ok(state.socket, frame, %{
          "channel_id" => ch.channel_id,
          "channel_name" => ch.name,
          "messages" => msgs
        })

      {:error, reason} ->
        reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "channel.post", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    text =
      case frame do
        %{"text" => t} when is_binary(t) -> t
        %{"body" => %{"text" => t}} when is_binary(t) -> t
        _ -> nil
      end

    delivery = Map.get(frame, "delivery", "queue")

    cond do
      not is_binary(text) or String.trim(text) == "" ->
        reply_err(state.socket, frame, "missing_message_text")

      delivery not in ["queue", "interrupt"] ->
        reply_err(state.socket, frame, "invalid_delivery")

      true ->
        case Channels.post_human_message(ref, from, text, delivery: delivery) do
          {:ok, ev} -> reply_ok(state.socket, frame, %{"message" => ev})
          {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
        end
    end

    state
  end

  defp handle_frame(%{"type" => "subscribe_channel", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    since_seq =
      case Map.get(frame, "since_seq", nil) do
        n when is_integer(n) and n >= 0 -> n
        _ -> nil
      end

    with {:ok, ch} <- Channels.resolve(ref),
         :ok <- Channels.authorize_read(ch, from) do
      {:ok, replay} =
        if MapSet.member?(state.channel_subscriptions, ch.channel_id) do
          msgs =
            if is_integer(since_seq),
              do: Store.list_channel_messages(ch.channel_id, since_seq, @max_replay_events),
              else: []

          {:ok, msgs}
        else
          EventBus.subscribe_channel(ch.channel_id,
            since_seq: since_seq,
            limit: @max_replay_events
          )
        end

      reply_ok(state.socket, frame, %{
        "channel_id" => ch.channel_id,
        "channel_name" => ch.name,
        "replayed" => length(replay)
      })

      Enum.each(replay, fn ev -> send_frame(state.socket, ev) end)
      %{state | channel_subscriptions: MapSet.put(state.channel_subscriptions, ch.channel_id)}
    else
      {:error, reason} ->
        reply_err(state.socket, frame, format_err(reason))
        state
    end
  end

  defp handle_frame(%{"type" => "unsubscribe_channel", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    channel_id =
      case Channels.resolve(ref) do
        {:ok, %{channel_id: cid}} -> cid
        _ -> ref
      end

    EventBus.unsubscribe_channel(channel_id)
    reply_ok(state.socket, frame, %{"channel_id" => channel_id})
    %{state | channel_subscriptions: MapSet.delete(state.channel_subscriptions, channel_id)}
  end

  # -- Packages & Skills frames (parity with Gateway.Socket) --

  defp handle_frame(%{"type" => "package.list"} = frame, state) do
    raw_kind = Map.get(frame, "kind")

    if is_binary(raw_kind) and raw_kind != "" and raw_kind not in ["skill", "tool"] do
      reply_err(state.socket, frame, "invalid_package_kind")
    else
      opts =
        []
        |> then(fn acc ->
          if raw_kind in ["skill", "tool"], do: Keyword.put(acc, :kind, raw_kind), else: acc
        end)
        |> then(fn acc ->
          case Map.get(frame, "name") do
            n when is_binary(n) and n != "" -> Keyword.put(acc, :name, String.downcase(n))
            _ -> acc
          end
        end)

      reply_ok(state.socket, frame, %{"packages" => Packages.list(opts)})
    end

    state
  end

  defp handle_frame(%{"type" => "package.get", "kind" => kind, "name" => name} = frame, state)
       when is_binary(kind) and is_binary(name) do
    case Packages.get(kind, name) do
      {:ok, pkg} -> reply_ok(state.socket, frame, %{"package" => pkg})
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
    end

    state
  end

  defp handle_frame(%{"type" => "package.publish"} = frame, state) do
    from = resolve_uds_principal(frame)

    case Packages.publish(frame, from) do
      {:ok, status, pkg} ->
        reply_ok(state.socket, frame, %{"status" => Atom.to_string(status), "package" => pkg})

      {:error, :not_found} ->
        reply_err(state.socket, frame, "wasm_artifact_not_found")

      {:error, reason} ->
        reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(
         %{
           "type" => "package.promote",
           "kind" => kind,
           "name" => name,
           "alias" => alias_name,
           "version" => version
         } = frame,
         state
       )
       when is_binary(kind) and is_binary(name) and is_binary(alias_name) and is_binary(version) do
    from = resolve_uds_principal(frame)

    case Packages.promote_alias(kind, name, alias_name, version, from) do
      {:ok, res} -> reply_ok(state.socket, frame, %{"alias" => res})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(
         %{
           "type" => "package.alias.delete",
           "kind" => kind,
           "name" => name,
           "alias" => alias_name
         } =
           frame,
         state
       )
       when is_binary(kind) and is_binary(name) and is_binary(alias_name) do
    force? = Map.get(frame, "force", false) == true

    case Packages.delete_alias(kind, name, alias_name, force: force?) do
      :ok -> reply_ok(state.socket, frame, %{"deleted" => true})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.packages.list", "agent_id" => ref} = frame, state)
       when is_binary(ref) do
    case OxRuntime.resolve_agent(ref) do
      {:ok, %{agent_id: aid}} ->
        reply_ok(state.socket, frame, %{
          "agent_id" => aid,
          "packages" => Packages.list_for_agent(aid)
        })

      {:error, :not_found} ->
        reply_err(state.socket, frame, "not_found")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.packages.set", "agent_id" => ref} = frame, state)
       when is_binary(ref) do
    from = resolve_uds_principal(frame)

    case Packages.attach_to_agent(ref, frame, from) do
      {:ok, att} -> reply_ok(state.socket, frame, %{"attachment" => att})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(
         %{"type" => "agent.packages.remove", "agent_id" => ref, "kind" => kind, "name" => name} =
           frame,
         state
       )
       when is_binary(ref) and is_binary(kind) and is_binary(name) do
    from = resolve_uds_principal(frame)

    case Packages.detach_from_agent(ref, kind, name, from) do
      :ok -> reply_ok(state.socket, frame, %{"removed" => true})
      {:error, reason} -> reply_err(state.socket, frame, format_err(reason))
    end

    state
  end

  defp handle_frame(frame, state) do
    reply_err(state.socket, frame, "unsupported_frame_type")
    state
  end

  # -- Helpers --

  defp format_err(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_err({tag, _detail}) when is_atom(tag), do: Atom.to_string(tag)
  defp format_err({tag, field, _}) when is_atom(tag), do: "#{tag}: #{field}"
  defp format_err(_reason), do: "request_failed"

  defp resolve_uds_principal(frame) do
    case Map.get(frame, "from") do
      s when is_binary(s) ->
        case String.trim(s) do
          "" -> "operator:local"
          trimmed -> trimmed
        end

      _ ->
        "operator:local"
    end
  end

  defp serialize_agent(a) do
    %{
      "agent_id" => a.agent_id,
      "name" => a.name,
      "status" => a.status,
      "artifact_sha256" => a.artifact_sha256,
      "artifact_version" => a.artifact_version,
      "last_seq" => a.last_seq,
      "created_at_ms" => a.created_at_ms,
      "updated_at_ms" => a.updated_at_ms
    }
  end

  defp reply_ok(socket, req, payload) do
    frame =
      payload
      |> Map.put("v", 0)
      |> Map.put("type", "reply")
      |> Map.put("ok", true)
      |> maybe_put_req_id(req)

    send_frame(socket, frame)
  end

  defp reply_err(socket, req, error) do
    frame =
      %{
        "v" => 0,
        "type" => "reply",
        "ok" => false,
        "error" => error
      }
      |> maybe_put_req_id(req)

    send_frame(socket, frame)
  end

  defp maybe_put_req_id(frame, %{"req_id" => id}) when not is_nil(id),
    do: Map.put(frame, "req_id", id)

  defp maybe_put_req_id(frame, _), do: frame

  defp send_frame(socket, map) do
    case Jason.encode(map) do
      {:ok, json} -> :gen_tcp.send(socket, [json, "\n"])
      {:error, _} -> :ok
    end
  end
end
