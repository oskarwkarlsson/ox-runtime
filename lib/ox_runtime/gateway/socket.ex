defmodule OxRuntime.Gateway.Socket do
  @moduledoc """
  Authenticated WebSocket (`WebSock`) session speaking the `ox-runtime` v0
  JSON frame protocol (parity with `OxRuntime.Transport.Connection`).

  All inbound `message` and `approval.decision` frames have `"from"` forcibly
  bound to the authenticated token's principal—clients cannot spoof principals.
  """

  @behaviour WebSock

  alias OxRuntime.{CapabilityProxy, EventBus, ID, Store}

  @max_frame_bytes 16 * 1024 * 1024

  @impl true
  def init(opts) when is_map(opts) do
    state = %{
      principal: Map.fetch!(opts, :principal),
      subscriptions: MapSet.new(),
      addresses: MapSet.new()
    }

    case Map.get(opts, :auto_subscribe) do
      agent_id when is_binary(agent_id) and agent_id != "" ->
        since_seq = Map.get(opts, :since_seq, 0)
        {:ok, replay} = EventBus.subscribe(agent_id, since_seq: since_seq)

        ack =
          encode_frame(%{
            "v" => 0,
            "type" => "reply",
            "ok" => true,
            "agent_id" => agent_id,
            "replayed" => length(replay)
          })

        replay_frames = Enum.map(replay, &encode_frame/1)
        next_state = %{state | subscriptions: MapSet.put(state.subscriptions, agent_id)}
        {:push, [ack | replay_frames], next_state}

      _ ->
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
  def handle_info({:ox_event, event}, state) do
    {:push, [encode_frame(event)], state}
  end

  def handle_info({:ox_message, message}, state) do
    {:push, [encode_frame(message)], state}
  end

  def handle_info(_other, state) do
    {:ok, state}
  end

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.subscriptions, &EventBus.unsubscribe/1)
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
  end

  defp handle_frame(%{"type" => "agent.spawn", "spec" => spec} = frame, state)
       when is_map(spec) do
    init_config = Map.get(frame, "init", %{})

    reply =
      case OxRuntime.spawn_agent(spec, if(is_map(init_config), do: init_config, else: %{})) do
        {:ok, agent_id} -> reply_ok(frame, %{"agent_id" => agent_id})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.list"} = frame, state) do
    agents = OxRuntime.list_agents() |> Enum.map(&serialize_agent/1)
    {[reply_ok(frame, %{"agents" => agents})], state}
  end

  defp handle_frame(%{"type" => "agent.get", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case Store.get_agent(agent_id) do
        {:ok, agent} -> reply_ok(frame, %{"agent" => serialize_agent(agent)})
        {:error, :not_found} -> reply_err(frame, "not_found")
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.events", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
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

    events = Store.list_events_limited(agent_id, since_seq, limit)
    {[reply_ok(frame, %{"agent_id" => agent_id, "events" => events})], state}
  end

  defp handle_frame(%{"type" => "agent.status", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case OxRuntime.agent_status(agent_id) do
        {:ok, status} ->
          reply_ok(frame, %{
            "agent_id" => status.agent_id,
            "status" => status.status,
            "artifact_sha256" => status.artifact_sha256,
            "artifact_version" => status.artifact_version,
            "seq" => status.seq,
            "state" => status.state,
            "pending_approvals" => status.pending_approvals,
            "in_flight_effects" => status.in_flight_effects,
            "spent_usd" => status.spent_usd
          })

        {:error, reason} ->
          reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.pause", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case OxRuntime.pause_agent(agent_id) do
        :ok -> reply_ok(frame, %{"agent_id" => agent_id, "status" => "paused"})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.resume", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case OxRuntime.resume_agent(agent_id) do
        :ok -> reply_ok(frame, %{"agent_id" => agent_id, "status" => "idle"})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.hibernate", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case OxRuntime.hibernate_agent(agent_id) do
        :ok -> reply_ok(frame, %{"agent_id" => agent_id, "status" => "hibernated"})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "agent.stop", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    reply =
      case OxRuntime.stop_agent(agent_id) do
        :ok -> reply_ok(frame, %{"agent_id" => agent_id, "status" => "terminated"})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(
         %{
           "type" => "agent.upgrade",
           "agent_id" => agent_id,
           "sha256" => sha256,
           "version" => version
         } = frame,
         state
       )
       when is_binary(agent_id) and is_binary(sha256) and is_binary(version) do
    reply =
      case OxRuntime.upgrade_agent(agent_id, sha256, version) do
        :ok -> reply_ok(frame, %{"agent_id" => agent_id, "version" => version})
        {:error, reason} -> reply_err(frame, inspect(reason))
      end

    {[reply], state}
  end

  defp handle_frame(%{"type" => "subscribe", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
    since_seq =
      case Map.get(frame, "since_seq", nil) do
        n when is_integer(n) and n >= 0 -> n
        _ -> nil
      end

    {:ok, replay} =
      if MapSet.member?(state.subscriptions, agent_id) do
        events = if is_integer(since_seq), do: Store.list_events(agent_id, since_seq), else: []
        {:ok, events}
      else
        EventBus.subscribe(agent_id, since_seq: since_seq)
      end

    ack = reply_ok(frame, %{"agent_id" => agent_id, "replayed" => length(replay)})
    replay_frames = Enum.map(replay, &encode_frame/1)
    {[ack | replay_frames], %{state | subscriptions: MapSet.put(state.subscriptions, agent_id)}}
  end

  defp handle_frame(%{"type" => "unsubscribe", "agent_id" => agent_id} = frame, state)
       when is_binary(agent_id) do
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
    delivery = Map.get(frame, "delivery", "queue")
    kind = Map.get(frame, "kind", "chat.message")

    cond do
      delivery not in ["queue", "interrupt"] ->
        {[reply_err(frame, "invalid_delivery")], state}

      not is_binary(kind) or CapabilityProxy.reserved_runtime_kind?(kind) ->
        {[reply_err(frame, "reserved_message_kind")], state}

      true ->
        msg =
          frame
          |> Map.put("v", 0)
          |> Map.put(
            "id",
            if(is_binary(Map.get(frame, "id")), do: frame["id"], else: ID.generate("msg"))
          )
          |> Map.put("from", state.principal)
          |> Map.put("kind", kind)
          |> Map.put("delivery", delivery)
          |> Map.put("ts_ms", System.system_time(:millisecond))

        reply =
          case OxRuntime.send_message(to, msg) do
            :ok -> reply_ok(frame, %{"delivered" => true, "id" => msg["id"]})
            {:error, reason} -> reply_err(frame, inspect(reason))
          end

        {[reply], state}
    end
  end

  defp handle_frame(
         %{
           "type" => "approval.decision",
           "agent_id" => agent_id,
           "effect_id" => effect_id,
           "decision" => decision
         } = frame,
         state
       )
       when is_binary(agent_id) and is_binary(effect_id) and is_binary(decision) do
    if decision not in ["allow_once", "allow_session", "deny"] do
      {[reply_err(frame, "invalid_decision")], state}
    else
      reply =
        case OxRuntime.resolve_approval(agent_id, effect_id, decision, state.principal) do
          :ok -> reply_ok(frame, %{"effect_id" => effect_id, "decision" => decision})
          {:error, :forbidden} -> reply_err(frame, "operator_principal_required")
          {:error, reason} -> reply_err(frame, inspect(reason))
        end

      {[reply], state}
    end
  end

  defp handle_frame(frame, state) do
    {[reply_err(frame, "unsupported_frame_type")], state}
  end

  # -- Helpers --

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
