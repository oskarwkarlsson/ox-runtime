defmodule OxRuntime.Transport.Connection do
  @moduledoc """
  Handles a single NDJSON client connection over the local Unix Domain Socket.
  """

  use GenServer

  alias OxRuntime.{CapabilityProxy, EventBus, Store}

  @max_buffer_bytes 16 * 1024 * 1024

  def start(socket) do
    GenServer.start(__MODULE__, socket)
  end

  @impl true
  def init(socket) do
    {:ok, %{socket: socket, buffer: "", subscriptions: MapSet.new(), addresses: MapSet.new()}}
  end

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.subscriptions, &EventBus.unsubscribe/1)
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

  defp handle_frame(%{"type" => "artifact.put", "wasm_b64" => b64} = frame, state) do
    case Base.decode64(b64) do
      {:ok, bytes} ->
        case OxRuntime.put_artifact(bytes) do
          {:ok, sha256} -> reply_ok(state.socket, frame, %{"sha256" => sha256})
          {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
        end

      :error ->
        reply_err(state.socket, frame, "invalid_base64")
    end

    state
  end

  defp handle_frame(%{"type" => "agent.create"} = frame, state) do
    case OxRuntime.create_agent(frame) do
      {:ok, %{agent_id: agent_id, name: name}} ->
        reply_ok(state.socket, frame, %{"agent_id" => agent_id, "name" => name})

      {:error, reason} ->
        reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(%{"type" => "agent.spawn", "spec" => spec} = frame, state) do
    init_config = Map.get(frame, "init", %{})

    case OxRuntime.spawn_agent(spec, init_config) do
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
    with {:ok, %{agent_id: agent_id, name: name}} <- OxRuntime.resolve_agent(id_or_name),
         {:ok, status} <- OxRuntime.agent_status(agent_id) do
      reply_ok(state.socket, frame, %{
        "agent_id" => status.agent_id,
        "name" => name,
        "status" => status.status,
        "artifact_sha256" => status.artifact_sha256,
        "artifact_version" => status.artifact_version,
        "seq" => status.seq,
        "state" => status.state
      })
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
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
              if is_integer(since_seq), do: Store.list_events(agent_id, since_seq), else: []

            {:ok, events}
          else
            EventBus.subscribe(agent_id, since_seq: since_seq)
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

  defp handle_frame(%{"type" => "subscribe_address", "address" => address} = frame, state) do
    unless MapSet.member?(state.addresses, address) do
      :ok = EventBus.subscribe_address(address)
    end

    reply_ok(state.socket, frame, %{"address" => address})
    %{state | addresses: MapSet.put(state.addresses, address)}
  end

  defp handle_frame(%{"type" => "message", "to" => to} = frame, state) when is_binary(to) do
    kind = Map.get(frame, "kind", "chat.message")

    if not is_binary(kind) or CapabilityProxy.reserved_runtime_kind?(kind) do
      reply_err(state.socket, frame, "reserved_message_kind")
    else
      case OxRuntime.resolve_agent(to) do
        {:ok, %{agent_id: agent_id}} ->
          case OxRuntime.send_message(agent_id, Map.put(frame, "to", agent_id)) do
            :ok -> reply_ok(state.socket, frame, %{"delivered" => true, "agent_id" => agent_id})
            {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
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
    from = Map.get(frame, "from", "operator:local")

    with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
         :ok <- OxRuntime.resolve_approval(agent_id, effect_id, decision, from) do
      reply_ok(state.socket, frame, %{
        "agent_id" => agent_id,
        "effect_id" => effect_id,
        "decision" => decision
      })
    else
      {:error, :not_found} -> reply_err(state.socket, frame, "not_found")
      {:error, reason} -> reply_err(state.socket, frame, inspect(reason))
    end

    state
  end

  defp handle_frame(frame, state) do
    reply_err(state.socket, frame, "unsupported_frame_type")
    state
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
