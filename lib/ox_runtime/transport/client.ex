defmodule OxRuntime.Transport.Client do
  @moduledoc """
  Thin NDJSON client over the local Unix Domain Socket.
  Used by the terminal chat CLI (`mix ox.chat`) and integration tests.
  """

  def connect(socket_path) when is_binary(socket_path) do
    :gen_tcp.connect(
      {:local, String.to_charlist(socket_path)},
      0,
      [:binary, packet: :line, active: false]
    )
  end

  def close(socket), do: :gen_tcp.close(socket)

  def send_frame(socket, map) when is_map(map) do
    frame = Map.put_new(map, "v", 0)
    :gen_tcp.send(socket, [Jason.encode!(frame), "\n"])
  end

  def recv_frame(socket, timeout \\ 5_000) do
    case :gen_tcp.recv(socket, 0, timeout) do
      {:ok, line} -> Jason.decode(String.trim(line))
      {:error, reason} -> {:error, reason}
    end
  end

  def request(socket, map, timeout \\ 5_000) do
    req_id = Map.get(map, "req_id") || OxRuntime.ID.generate("req")
    :ok = send_frame(socket, Map.put(map, "req_id", req_id))
    await_reply(socket, req_id, timeout)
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
