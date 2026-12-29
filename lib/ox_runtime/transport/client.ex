defmodule OxRuntime.Transport.Client do
  @moduledoc """
  Thin NDJSON client over the local Unix Domain Socket.
  Used by the terminal chat CLI (`mix ox.chat`) and integration tests.
  """

  def connect(socket_path) when is_binary(socket_path) do
    :gen_tcp.connect(
      {:local, String.to_charlist(socket_path)},
      0,
      [:binary, packet: :raw, active: false]
    )
  end

  def close(socket) do
    Process.delete({__MODULE__, :buf, socket})
    :gen_tcp.close(socket)
  end

  def send_frame(socket, map) when is_map(map) do
    frame = Map.put_new(map, "v", 0)
    :gen_tcp.send(socket, [Jason.encode!(frame), "\n"])
  end

  def recv_frame(socket, timeout \\ 5_000) do
    deadline =
      case timeout do
        :infinity -> :infinity
        ms when is_integer(ms) -> System.monotonic_time(:millisecond) + ms
      end

    recv_line(socket, deadline)
  end

  def request(socket, map, timeout \\ 5_000) do
    req_id = Map.get(map, "req_id") || OxRuntime.ID.generate("req")
    :ok = send_frame(socket, Map.put(map, "req_id", req_id))
    await_reply(socket, req_id, timeout)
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
          Jason.decode(trimmed)
        end

      [_incomplete] ->
        case remaining_timeout(deadline) do
          :expired ->
            {:error, :timeout}

          remaining ->
            case :gen_tcp.recv(socket, 0, remaining) do
              {:ok, chunk} ->
                Process.put({__MODULE__, :buf, socket}, buf <> chunk)
                recv_line(socket, deadline)

              {:error, reason} ->
                {:error, reason}
            end
        end
    end
  end

  defp remaining_timeout(:infinity), do: :infinity

  defp remaining_timeout(deadline) do
    diff = deadline - System.monotonic_time(:millisecond)
    if diff <= 0, do: :expired, else: diff
  end

  defp await_reply(socket, req_id, timeout) do
    case recv_frame(socket, timeout) do
      {:ok, %{"type" => "reply", "req_id" => ^req_id} = reply} ->
        {:ok, reply}

      {:ok, _other_event} ->
        await_reply(socket, req_id, timeout)

      {:error, reason} ->
        {:error, reason}
    end
  end
end
