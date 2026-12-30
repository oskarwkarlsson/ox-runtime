defmodule OxRuntime.Transport.Client do
  @moduledoc """
  Thin NDJSON client over the local Unix Domain Socket.
  Used by the terminal chat CLI (`mix ox.chat`) and integration tests.
  """

  @max_buffer_bytes 16 * 1024 * 1024

  def connect(socket_path) when is_binary(socket_path) do
    :gen_tcp.connect(
      {:local, String.to_charlist(socket_path)},
      0,
      [:binary, packet: :raw, active: false]
    )
  end

  def close(socket) do
    Process.delete({__MODULE__, :buf, socket})
    Process.delete({__MODULE__, :queue, socket})
    :gen_tcp.close(socket)
  end

  def send_frame(socket, map) when is_map(map) do
    frame = Map.put_new(map, "v", 0)
    :gen_tcp.send(socket, [Jason.encode!(frame), "\n"])
  end

  def recv_frame(socket, timeout \\ 5_000) do
    case pop_queued(socket) do
      {:ok, frame} ->
        {:ok, frame}

      :empty ->
        recv_line(socket, to_deadline(timeout))
    end
  end

  def request(socket, map, timeout \\ 5_000) do
    req_id = Map.get(map, "req_id") || OxRuntime.ID.generate("req")
    deadline = to_deadline(timeout)

    with :ok <- send_frame(socket, Map.put(map, "req_id", req_id)) do
      await_reply(socket, req_id, deadline, [])
    end
  end

  defp recv_line(socket, deadline) do
    buf = Process.get({__MODULE__, :buf, socket}, "")

    case :binary.split(buf, "\n") do
      [line, rest] ->
        Process.put({__MODULE__, :buf, socket}, rest)
        trimmed = String.trim(line)

        if trimmed == "" do
          recv_line(socket, deadline)
        else
          case Jason.decode(trimmed) do
            {:ok, map} when is_map(map) -> {:ok, map}
            {:ok, _} -> {:error, :invalid_frame}
            {:error, reason} -> {:error, reason}
          end
        end

      [_incomplete] ->
        case remaining_timeout(deadline) do
          :expired ->
            {:error, :timeout}

          remaining ->
            case :gen_tcp.recv(socket, 0, remaining) do
              {:ok, chunk} ->
                next = buf <> chunk

                if byte_size(next) > @max_buffer_bytes do
                  {:error, :frame_too_large}
                else
                  Process.put({__MODULE__, :buf, socket}, next)
                  recv_line(socket, deadline)
                end

              {:error, reason} ->
                {:error, reason}
            end
        end
    end
  end

  defp to_deadline(:infinity), do: :infinity
  defp to_deadline(ms) when is_integer(ms), do: System.monotonic_time(:millisecond) + ms

  defp remaining_timeout(:infinity), do: :infinity

  defp remaining_timeout(deadline) do
    diff = deadline - System.monotonic_time(:millisecond)
    if diff <= 0, do: :expired, else: diff
  end

  defp await_reply(socket, req_id, deadline, deferred) do
    case remaining_timeout(deadline) do
      :expired ->
        requeue_deferred(socket, deferred)
        {:error, :timeout}

      rem_ms ->
        case recv_line(socket, to_deadline(rem_ms)) do
          {:ok, %{"type" => "reply", "req_id" => ^req_id} = reply} ->
            requeue_deferred(socket, deferred)
            {:ok, reply}

          {:ok, %{"type" => "error"} = err} ->
            requeue_deferred(socket, deferred)
            {:ok, err}

          {:ok, other_event} ->
            await_reply(socket, req_id, deadline, [other_event | deferred])

          {:error, reason} ->
            requeue_deferred(socket, deferred)
            {:error, reason}
        end
    end
  end

  defp pop_queued(socket) do
    q = Process.get({__MODULE__, :queue, socket}, :queue.new())

    case :queue.out(q) do
      {{:value, item}, rest} ->
        Process.put({__MODULE__, :queue, socket}, rest)
        {:ok, item}

      {:empty, _} ->
        :empty
    end
  end

  defp requeue_deferred(_socket, []), do: :ok

  defp requeue_deferred(socket, deferred_rev) do
    q = Process.get({__MODULE__, :queue, socket}, :queue.new())
    next_q = Enum.reduce(Enum.reverse(deferred_rev), q, fn item, acc -> :queue.in(item, acc) end)
    Process.put({__MODULE__, :queue, socket}, next_q)
    :ok
  end
end
