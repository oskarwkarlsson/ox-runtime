defmodule OxRuntime.Gateway.Socket do
  @moduledoc """
  Authenticated WebSocket (`WebSock`) session speaking the `ox-runtime` v0
  JSON frame protocol (parity with `OxRuntime.Transport.Connection`).

  All inbound `message` and `approval.decision` frames have `"from"` forcibly
  bound to the authenticated token's principal—clients cannot spoof principals.
  """

  @behaviour WebSock

  alias OxRuntime.{CapabilityProxy, Channels, EventBus, ID, Packages, Store}
  alias OxRuntime.Gateway.Auth

  @max_frame_bytes 22 * 1024 * 1024
  @ws_keepalive_ms 25_000
  @max_replay_events 5_000
  @max_channel_replay_events 500
  @allowed_create_keys ~w(
    name preset prompt system_prompt purpose model provider greeting
    allow_hosts allow_services allow_s3_prefixes allow_s3_write_prefixes
    allow_regions duckdb_views require_approval
  )

  @impl true
  def init(opts) when is_map(opts) do
    Process.send_after(self(), :ws_keepalive, @ws_keepalive_ms)

    state = %{
      principal: Map.fetch!(opts, :principal),
      subscriptions: MapSet.new(),
      channel_subscriptions: MapSet.new(),
      addresses: MapSet.new()
    }

    cond do
      is_binary(Map.get(opts, :auto_subscribe_channel)) and
          Map.get(opts, :auto_subscribe_channel) != "" ->
        channel_id = Map.get(opts, :auto_subscribe_channel)
        since_seq = Map.get(opts, :since_seq, 0)

        {:ok, replay} =
          EventBus.subscribe_channel(channel_id,
            since_seq: since_seq,
            limit: @max_channel_replay_events
          )

        ch_name =
          case Store.get_channel(channel_id) do
            {:ok, %{name: n}} -> n
            _ -> channel_id
          end

        ack =
          encode_frame(%{
            "v" => 0,
            "type" => "reply",
            "ok" => true,
            "channel_id" => channel_id,
            "channel_name" => ch_name,
            "replayed" => length(replay)
          })

        replay_frames = Enum.map(replay, &encode_frame/1)

        next_state = %{
          state
          | channel_subscriptions: MapSet.put(state.channel_subscriptions, channel_id)
        }

        {:push, [ack | replay_frames], next_state}

      is_binary(Map.get(opts, :auto_subscribe)) and Map.get(opts, :auto_subscribe) != "" ->
        agent_id = Map.get(opts, :auto_subscribe)
        since_seq = Map.get(opts, :since_seq, 0)

        {:ok, replay} =
          EventBus.subscribe(agent_id, since_seq: since_seq, limit: @max_replay_events)

        agent_name =
          case OxRuntime.resolve_agent(agent_id) do
            {:ok, %{name: n}} -> n
            _ -> nil
          end

        ack =
          encode_frame(%{
            "v" => 0,
            "type" => "reply",
            "ok" => true,
            "agent_id" => agent_id,
            "name" => agent_name,
            "replayed" => length(replay)
          })

        replay_frames = Enum.map(replay, &encode_frame/1)
        next_state = %{state | subscriptions: MapSet.put(state.subscriptions, agent_id)}
        {:push, [ack | replay_frames], next_state}

      true ->
        {:ok, state}
    end
  end

  @impl true
  def handle_in({payload, opcode: :text}, state) do
    cond do
      byte_size(payload) > @max_frame_bytes ->
        err =
          encode_frame(%{
            "v" => 0,
            "type" => "error",
            "error" => "frame_too_large",
            "detail" => "frame exceeded #{@max_frame_bytes} bytes"
          })

        {:stop, :normal, 1009, [err], state}

      String.trim(payload) == "" ->
        {:ok, state}

      true ->
        case Jason.decode(payload) do
          {:ok, frame} when is_map(frame) ->
            {frames, next_state} = handle_frame(frame, state)
            {:push, frames, next_state}

          {:ok, _non_map} ->
            err = encode_frame(%{"v" => 0, "type" => "error", "error" => "invalid_frame"})
            {:push, [err], state}

          {:error, reason} ->
            err =
              encode_frame(%{
                "v" => 0,
                "type" => "error",
                "error" => "invalid_json",
                "detail" => Exception.message(reason)
              })

            {:push, [err], state}
        end
    end
  end

  def handle_in({_payload, opcode: :binary}, state) do
    err = encode_frame(%{"v" => 0, "type" => "error", "error" => "binary_frames_unsupported"})
    {:push, [err], state}
  end

  @impl true
  def handle_info(:ws_keepalive, state) do
    Process.send_after(self(), :ws_keepalive, @ws_keepalive_ms)
    {:push, [{:ping, ""}], state}
  end

  def handle_info({:ox_event, event}, state) do
    {:push, [encode_frame(event)], state}
  end

  def handle_info({:ox_message, message}, state) do
    {:push, [encode_frame(message)], state}
  end

  def handle_info({:ox_channel_event, event}, state) do
    cid = event["channel_id"]

    # Immediately revoke live subscription if this principal was removed from a private channel.
    if event["kind"] == "channel.member.left" and event["member_id"] == state.principal and
         is_binary(cid) and not Auth.operator?(state.principal) do
      revoked? =
        case Channels.resolve(cid) do
          {:ok, ch} -> Channels.authorize_read(ch, state.principal) != :ok
          _ -> true
        end

      if revoked? do
        EventBus.unsubscribe_channel(cid)

        next_state = %{
          state
          | channel_subscriptions: MapSet.delete(state.channel_subscriptions, cid)
        }

        {:push, [encode_frame(event)], next_state}
      else
        {:push, [encode_frame(event)], state}
      end
    else
      {:push, [encode_frame(event)], state}
    end
  end

  def handle_info(_other, state) do
    {:ok, state}
  end

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.subscriptions, &EventBus.unsubscribe/1)
    Enum.each(state.channel_subscriptions, &EventBus.unsubscribe_channel/1)
    Enum.each(state.addresses, &EventBus.unsubscribe_address/1)
    :ok
  end

  # -- Frame dispatch --

  defp handle_frame(%{"type" => "ping"} = frame, state) do
    {[
       reply_ok(frame, %{
         "pong" => true,
         "principal" => state.principal,
         "ts_ms" => System.system_time(:millisecond)
       })
     ], state}
  end

  defp handle_frame(%{"type" => "artifact.put", "wasm_b64" => b64} = frame, state)
       when is_binary(b64) do
    require_operator(frame, state, fn ->
      reply =
        case Base.decode64(b64) do
          {:ok, <<0, "asm", _::binary>> = bytes} ->
            case OxRuntime.put_artifact(bytes) do
              {:ok, sha256} -> reply_ok(frame, %{"sha256" => sha256, "bytes" => byte_size(bytes)})
              {:error, reason} -> reply_err(frame, inspect(reason))
            end

          {:ok, _not_wasm} ->
            reply_err(frame, "invalid_wasm_magic")

          :error ->
            reply_err(frame, "invalid_base64")
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.create"} = frame, state) do
    require_operator(frame, state, fn ->
      params =
        frame
        |> Map.take(@allowed_create_keys)
        |> Map.put("owner", state.principal)

      reply =
        case OxRuntime.create_agent(params) do
          {:ok, %{agent_id: agent_id, name: name}} ->
            reply_ok(frame, %{"agent_id" => agent_id, "name" => name})

          {:error, reason} ->
            reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.spawn", "spec" => spec} = frame, state)
       when is_map(spec) do
    require_operator(frame, state, fn ->
      init_config = Map.get(frame, "init", %{})

      reply =
        case OxRuntime.spawn_agent(spec, if(is_map(init_config), do: init_config, else: %{})) do
          {:ok, agent_id} -> reply_ok(frame, %{"agent_id" => agent_id})
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.list"} = frame, state) do
    agents = OxRuntime.list_agents() |> Enum.map(&serialize_agent/1)
    {[reply_ok(frame, %{"agents" => agents})], state}
  end

  defp handle_frame(%{"type" => "agent.get", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    reply =
      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, agent} -> reply_ok(frame, %{"agent" => serialize_agent(agent)})
        {:error, :not_found} -> reply_err(frame, "not_found")
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.events", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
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

      reply =
        case OxRuntime.resolve_agent(id_or_name) do
          {:ok, %{agent_id: agent_id}} ->
            events = Store.list_events_limited(agent_id, since_seq, limit)
            reply_ok(frame, %{"agent_id" => agent_id, "events" => events})

          {:error, :not_found} ->
            reply_err(frame, "not_found")
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.status", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
      reply =
        case OxRuntime.read_agent_status(id_or_name) do
          {:ok, status} ->
            reply_ok(frame, %{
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
            reply_err(frame, "not_found")
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.pause", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
      reply =
        with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
             :ok <- OxRuntime.pause_agent(agent_id) do
          reply_ok(frame, %{"agent_id" => agent_id, "status" => "paused"})
        else
          {:error, :not_found} -> reply_err(frame, "not_found")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.resume", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
      reply =
        with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
             :ok <- OxRuntime.resume_agent(agent_id) do
          reply_ok(frame, %{"agent_id" => agent_id, "status" => "idle"})
        else
          {:error, :not_found} -> reply_err(frame, "not_found")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.hibernate", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
      reply =
        with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
             :ok <- OxRuntime.hibernate_agent(agent_id) do
          reply_ok(frame, %{"agent_id" => agent_id, "status" => "hibernated"})
        else
          {:error, :not_found} -> reply_err(frame, "not_found")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.stop", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
      reply =
        with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
             :ok <- OxRuntime.stop_agent(agent_id) do
          reply_ok(frame, %{"agent_id" => agent_id, "status" => "terminated"})
        else
          {:error, :not_found} -> reply_err(frame, "not_found")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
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
    require_operator(frame, state, fn ->
      reply =
        with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
             :ok <- OxRuntime.upgrade_agent(agent_id, sha256, version) do
          reply_ok(frame, %{"agent_id" => agent_id, "version" => version})
        else
          {:error, :not_found} -> reply_err(frame, "not_found")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "subscribe", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    require_operator(frame, state, fn ->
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

          ack =
            reply_ok(frame, %{
              "agent_id" => agent_id,
              "name" => name,
              "replayed" => length(replay)
            })

          replay_frames = Enum.map(replay, &encode_frame/1)

          {[ack | replay_frames],
           %{state | subscriptions: MapSet.put(state.subscriptions, agent_id)}}

        {:error, :not_found} ->
          {[reply_err(frame, "not_found")], state}
      end
    end)
  end

  defp handle_frame(%{"type" => "unsubscribe", "agent_id" => id_or_name} = frame, state)
       when is_binary(id_or_name) do
    agent_id =
      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, %{agent_id: id}} -> id
        _ -> id_or_name
      end

    EventBus.unsubscribe(agent_id)

    {[reply_ok(frame, %{"agent_id" => agent_id})],
     %{state | subscriptions: MapSet.delete(state.subscriptions, agent_id)}}
  end

  defp handle_frame(%{"type" => "subscribe_address"} = frame, state) do
    # Only allow subscribing to the authenticated principal's own address.
    address = state.principal

    unless MapSet.member?(state.addresses, address) do
      :ok = EventBus.subscribe_address(address)
    end

    {[reply_ok(frame, %{"address" => address})],
     %{state | addresses: MapSet.put(state.addresses, address)}}
  end

  defp handle_frame(%{"type" => "message", "to" => to} = frame, state) when is_binary(to) do
    require_operator(frame, state, fn ->
      delivery = Map.get(frame, "delivery", "queue")
      kind = Map.get(frame, "kind", "chat.message")

      body =
        case frame do
          %{"body" => b} when is_map(b) -> {:ok, b}
          %{"text" => t} when is_binary(t) -> {:ok, %{"text" => t}}
          _ -> {:error, :missing_body}
        end

      cond do
        delivery not in ["queue", "interrupt"] ->
          {[reply_err(frame, "invalid_delivery")], state}

        not is_binary(kind) or CapabilityProxy.reserved_runtime_kind?(kind) ->
          {[reply_err(frame, "reserved_message_kind")], state}

        match?({:error, :missing_body}, body) ->
          {[reply_err(frame, "missing_message_body")], state}

        true ->
          {:ok, safe_body} = body

          reply =
            case OxRuntime.resolve_agent(to) do
              {:ok, %{agent_id: agent_id}} ->
                msg = %{
                  "v" => 0,
                  "type" => "message",
                  "id" =>
                    if(is_binary(Map.get(frame, "id")), do: frame["id"], else: ID.generate("msg")),
                  "from" => state.principal,
                  "to" => agent_id,
                  "kind" => kind,
                  "delivery" => delivery,
                  "body" => safe_body,
                  "ts_ms" => System.system_time(:millisecond)
                }

                case OxRuntime.send_message(agent_id, msg) do
                  :ok ->
                    reply_ok(frame, %{
                      "delivered" => true,
                      "id" => msg["id"],
                      "agent_id" => agent_id
                    })

                  {:error, reason} ->
                    reply_err(frame, format_err(reason))
                end

              {:error, :not_found} ->
                reply_err(frame, "not_found")
            end

          {[reply], state}
      end
    end)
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
    require_operator(frame, state, fn ->
      if decision not in ["allow_once", "allow_session", "deny"] do
        {[reply_err(frame, "invalid_decision")], state}
      else
        reply =
          with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
               :ok <- OxRuntime.resolve_approval(agent_id, effect_id, decision, state.principal) do
            reply_ok(frame, %{
              "agent_id" => agent_id,
              "effect_id" => effect_id,
              "decision" => decision
            })
          else
            {:error, :not_found} -> reply_err(frame, "not_found")
            {:error, :forbidden} -> reply_err(frame, "operator_principal_required")
            {:error, reason} -> reply_err(frame, format_err(reason))
          end

        {[reply], state}
      end
    end)
  end

  # -- Channel frames --

  defp handle_frame(%{"type" => "channel.create"} = frame, state) do
    require_operator(frame, state, fn ->
      reply =
        case Channels.create(frame, state.principal) do
          {:ok, ch} -> reply_ok(frame, %{"channel" => Channels.serialize(ch)})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "channel.list"} = frame, state) do
    channels =
      Channels.list_for_principal(state.principal)
      |> Enum.map(&Channels.serialize/1)

    {[reply_ok(frame, %{"channels" => channels})], state}
  end

  defp handle_frame(%{"type" => "channel.get", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    reply =
      case Channels.get_for_principal(ref, state.principal) do
        {:ok, ch} -> reply_ok(frame, %{"channel" => Channels.serialize(ch)})
        {:error, reason} -> reply_err(frame, format_err(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => type, "channel_id" => ref} = frame, state)
       when type in ["channel.add_member", "channel.join"] and is_binary(ref) do
    member_ref =
      Map.get(frame, "member") || Map.get(frame, "member_id") || Map.get(frame, "agent") ||
        state.principal

    reply =
      if is_binary(member_ref) do
        case Channels.add_member(ref, member_ref, frame, state.principal) do
          {:ok, m} -> reply_ok(frame, %{"member" => m})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end
      else
        reply_err(frame, "missing_member")
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "channel.remove_member", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    member_ref =
      Map.get(frame, "member") || Map.get(frame, "member_id") || Map.get(frame, "agent")

    reply =
      if is_binary(member_ref) and String.trim(member_ref) != "" do
        case Channels.remove_member(ref, member_ref, state.principal) do
          :ok -> reply_ok(frame, %{"removed" => true})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end
      else
        reply_err(frame, "missing_member")
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "channel.messages", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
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

    reply =
      case Channels.list_messages(ref, state.principal, since_seq, limit) do
        {:ok, ch, msgs} ->
          reply_ok(frame, %{
            "channel_id" => ch.channel_id,
            "channel_name" => ch.name,
            "messages" => msgs
          })

        {:error, reason} ->
          reply_err(frame, format_err(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "channel.post", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    text =
      case frame do
        %{"text" => t} when is_binary(t) -> t
        %{"body" => %{"text" => t}} when is_binary(t) -> t
        _ -> nil
      end

    delivery = Map.get(frame, "delivery", "queue")

    reply =
      cond do
        not is_binary(text) or String.trim(text) == "" ->
          reply_err(frame, "missing_message_text")

        delivery not in ["queue", "interrupt"] ->
          reply_err(frame, "invalid_delivery")

        true ->
          case Channels.post_human_message(ref, state.principal, text, delivery: delivery) do
            {:ok, ev} -> reply_ok(frame, %{"message" => ev})
            {:error, reason} -> reply_err(frame, format_err(reason))
          end
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "subscribe_channel", "channel_id" => ref} = frame, state)
       when is_binary(ref) do
    since_seq =
      case Map.get(frame, "since_seq", nil) do
        n when is_integer(n) and n >= 0 -> n
        _ -> nil
      end

    with {:ok, ch} <- Channels.resolve(ref),
         :ok <- Channels.authorize_read(ch, state.principal) do
      {:ok, replay} =
        if MapSet.member?(state.channel_subscriptions, ch.channel_id) do
          msgs =
            if is_integer(since_seq),
              do:
                Store.list_channel_messages(ch.channel_id, since_seq, @max_channel_replay_events),
              else: []

          {:ok, msgs}
        else
          EventBus.subscribe_channel(ch.channel_id,
            since_seq: since_seq,
            limit: @max_channel_replay_events
          )
        end

      ack =
        reply_ok(frame, %{
          "channel_id" => ch.channel_id,
          "channel_name" => ch.name,
          "replayed" => length(replay)
        })

      replay_frames = Enum.map(replay, &encode_frame/1)

      {[ack | replay_frames],
       %{
         state
         | channel_subscriptions: MapSet.put(state.channel_subscriptions, ch.channel_id)
       }}
    else
      {:error, reason} -> {[reply_err(frame, format_err(reason))], state}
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

    {[reply_ok(frame, %{"channel_id" => channel_id})],
     %{state | channel_subscriptions: MapSet.delete(state.channel_subscriptions, channel_id)}}
  end

  # -- Packages & Skills frames --

  defp handle_frame(%{"type" => "package.list"} = frame, state) do
    require_operator(frame, state, fn ->
      raw_kind = Map.get(frame, "kind")

      if is_binary(raw_kind) and raw_kind != "" and raw_kind not in ["skill", "tool"] do
        {[reply_err(frame, "invalid_package_kind")], state}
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

        {[reply_ok(frame, %{"packages" => Packages.list(opts)})], state}
      end
    end)
  end

  defp handle_frame(%{"type" => "package.get", "kind" => kind, "name" => name} = frame, state)
       when is_binary(kind) and is_binary(name) do
    require_operator(frame, state, fn ->
      reply =
        case Packages.get(kind, name) do
          {:ok, pkg} -> reply_ok(frame, %{"package" => pkg})
          {:error, :not_found} -> reply_err(frame, "not_found")
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "package.publish"} = frame, state) do
    require_operator(frame, state, fn ->
      reply =
        case Packages.publish(frame, state.principal) do
          {:ok, status, pkg} ->
            reply_ok(frame, %{"status" => Atom.to_string(status), "package" => pkg})

          {:error, :not_found} ->
            reply_err(frame, "wasm_artifact_not_found")

          {:error, reason} ->
            reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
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
    require_operator(frame, state, fn ->
      reply =
        case Packages.promote_alias(kind, name, alias_name, version, state.principal) do
          {:ok, res} -> reply_ok(frame, %{"alias" => res})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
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
    require_operator(frame, state, fn ->
      force? = Map.get(frame, "force", false) == true

      reply =
        case Packages.delete_alias(kind, name, alias_name, force: force?) do
          :ok -> reply_ok(frame, %{"deleted" => true})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.packages.list", "agent_id" => ref} = frame, state)
       when is_binary(ref) do
    require_operator(frame, state, fn ->
      reply =
        case OxRuntime.resolve_agent(ref) do
          {:ok, %{agent_id: aid}} ->
            reply_ok(frame, %{"agent_id" => aid, "packages" => Packages.list_for_agent(aid)})

          {:error, :not_found} ->
            reply_err(frame, "not_found")
        end

      {[reply], state}
    end)
  end

  defp handle_frame(%{"type" => "agent.packages.set", "agent_id" => ref} = frame, state)
       when is_binary(ref) do
    require_operator(frame, state, fn ->
      reply =
        case Packages.attach_to_agent(ref, frame, state.principal) do
          {:ok, att} -> reply_ok(frame, %{"attachment" => att})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(
         %{"type" => "agent.packages.remove", "agent_id" => ref, "kind" => kind, "name" => name} =
           frame,
         state
       )
       when is_binary(ref) and is_binary(kind) and is_binary(name) do
    require_operator(frame, state, fn ->
      reply =
        case Packages.detach_from_agent(ref, kind, name, state.principal) do
          :ok -> reply_ok(frame, %{"removed" => true})
          {:error, reason} -> reply_err(frame, format_err(reason))
        end

      {[reply], state}
    end)
  end

  defp handle_frame(frame, state) do
    {[reply_err(frame, "unsupported_frame_type")], state}
  end

  # -- Helpers --

  defp format_err(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_err({tag, _detail}) when is_atom(tag), do: Atom.to_string(tag)
  defp format_err({tag, field, _}) when is_atom(tag), do: "#{tag}: #{field}"
  defp format_err(_reason), do: "request_failed"

  defp require_operator(frame, state, fun) do
    if Auth.operator?(state.principal) do
      fun.()
    else
      {[reply_err(frame, "operator_principal_required")], state}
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

  defp reply_ok(req, payload) do
    payload
    |> Map.put("v", 0)
    |> Map.put("type", "reply")
    |> Map.put("ok", true)
    |> maybe_put_req_id(req)
    |> encode_frame()
  end

  defp reply_err(req, error) do
    %{
      "v" => 0,
      "type" => "reply",
      "ok" => false,
      "error" => error
    }
    |> maybe_put_req_id(req)
    |> encode_frame()
  end

  defp maybe_put_req_id(frame, %{"req_id" => id}) when not is_nil(id),
    do: Map.put(frame, "req_id", id)

  defp maybe_put_req_id(frame, _), do: frame

  defp encode_frame(map), do: {:text, Jason.encode!(map)}
end
