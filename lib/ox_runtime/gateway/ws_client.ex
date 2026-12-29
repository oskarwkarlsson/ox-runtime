defmodule OxRuntime.Gateway.WsClient do
  @moduledoc """
  Zero-dependency RFC 6455 WebSocket client supporting `ws://` and `wss://`
  (with system CA TLS verification) and `Authorization: Bearer <token>` auth,
  used by `OxRuntime.CLI` and `mix ox.chat` / `mix ox.new` for remote live
  terminal chat against a Kubernetes `ox-runtime` pod.
  """

  import Bitwise

  @ws_guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

  defstruct [:mod, :sock, :buffer_pid]

  @type t :: %__MODULE__{}

  @spec connect(String.t(), String.t(), keyword()) :: {:ok, t()} | {:error, term()}
  def connect(base_url, token, opts \\ []) when is_binary(base_url) do
    path = Keyword.get(opts, :path, "/v0/ws")
    timeout = Keyword.get(opts, :timeout, 10_000)

    uri = URI.parse(String.trim_trailing(base_url, "/"))

    {transport, default_port} =
      case String.downcase(uri.scheme || "http") do
        s when s in ["https", "wss"] -> {:ssl, 443}
        _ -> {:gen_tcp, 80}
      end

    host = uri.host || "127.0.0.1"
    port = uri.port || default_port
    host_charlist = String.to_charlist(host)

    if transport == :ssl do
      {:ok, _} = Application.ensure_all_started(:ssl)
    end

    connect_opts =
      case transport do
        :ssl ->
          [
            :binary,
            packet: :raw,
            active: false,
            verify: :verify_peer,
            cacerts: :public_key.cacerts_get(),
            depth: 3,
            server_name_indication: host_charlist,
            customize_hostname_check: [
              match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
            ]
          ]

        :gen_tcp ->
          [:binary, packet: :raw, active: false]
      end

    with {:ok, sock} <- transport.connect(host_charlist, port, connect_opts, timeout),
         {:ok, leftover} <- do_upgrade(transport, sock, host, port, path, token, timeout),
         {:ok, buf_pid} <- Agent.start_link(fn -> leftover end) do
      {:ok, %__MODULE__{mod: transport, sock: sock, buffer_pid: buf_pid}}
    end
  end

  @spec send_frame(t(), map()) :: :ok | {:error, term()}
  def send_frame(%__MODULE__{mod: mod, sock: sock}, frame) when is_map(frame) do
    payload = Jason.encode!(frame)
    send_ws_frame(mod, sock, 0x1, payload)
  end

  @spec recv_frame(t(), timeout()) :: {:ok, map()} | {:error, term()}
  def recv_frame(%__MODULE__{mod: mod, sock: sock, buffer_pid: buf_pid}, timeout \\ :infinity) do
    buf = Agent.get(buf_pid, & &1)
    recv_loop(mod, sock, buf_pid, buf, nil, timeout)
  end

  @spec request(t(), map(), timeout()) :: {:ok, map()} | {:error, term()}
  def request(%__MODULE__{} = client, frame, timeout \\ 10_000) when is_map(frame) do
    req_id = Map.get(frame, "req_id") || "req_#{System.unique_integer([:positive])}"
    frame = Map.put(frame, "req_id", req_id)

    with :ok <- send_frame(client, frame) do
      wait_for_reply(client, req_id, timeout)
    end
  end

  @spec close(t()) :: :ok
  def close(%__MODULE__{mod: mod, sock: sock, buffer_pid: buf_pid}) do
    _ = send_ws_frame(mod, sock, 0x8, <<1000::16>>)
    _ = mod.close(sock)
    if is_pid(buf_pid) and Process.alive?(buf_pid), do: Agent.stop(buf_pid, :normal, 200)
    :ok
  catch
    _, _ -> :ok
  end

  defp wait_for_reply(client, req_id, timeout) do
    case recv_frame(client, timeout) do
      {:ok, %{"type" => "reply", "req_id" => ^req_id} = reply} -> {:ok, reply}
      {:ok, %{"type" => "error"} = err} -> {:ok, err}
      {:ok, _other_event} -> wait_for_reply(client, req_id, timeout)
      {:error, reason} -> {:error, reason}
    end
  end

  defp do_upgrade(mod, sock, host, port, path, token, timeout) do
    key = :crypto.strong_rand_bytes(16) |> Base.encode64()
    expected_accept = :crypto.hash(:sha, key <> @ws_guid) |> Base.encode64()

    host_header =
      if (mod == :ssl and port == 443) or (mod == :gen_tcp and port == 80) do
        host
      else
        "#{host}:#{port}"
      end

    auth_lines =
      if is_binary(token) and token != "" do
        ["Authorization: Bearer #{token}"]
      else
        []
      end

    req =
      ([
         "GET #{path} HTTP/1.1",
         "Host: #{host_header}",
         "Upgrade: websocket",
         "Connection: Upgrade",
         "Sec-WebSocket-Key: #{key}",
         "Sec-WebSocket-Version: 13"
       ] ++ auth_lines)
      |> Enum.join("\r\n")
      |> Kernel.<>("\r\n\r\n")

    with :ok <- mod.send(sock, req),
         {:ok, status_line, headers, rest} <- read_upgrade_response(mod, sock, "", timeout) do
      cond do
        not String.contains?(status_line, " 101 ") ->
          _ = mod.close(sock)
          {:error, {:upgrade_rejected, status_line}}

        Map.get(headers, "sec-websocket-accept") != expected_accept ->
          _ = mod.close(sock)
          {:error, :invalid_ws_accept}

        true ->
          {:ok, rest}
      end
    else
      {:error, reason} ->
        _ = mod.close(sock)
        {:error, reason}
    end
  end

  defp read_upgrade_response(mod, sock, acc, timeout) do
    case String.split(acc, "\r\n\r\n", parts: 2) do
      [head, rest] ->
        [status_line | header_lines] = String.split(head, "\r\n")

        headers =
          Enum.reduce(header_lines, %{}, fn line, map ->
            case String.split(line, ":", parts: 2) do
              [k, v] -> Map.put(map, String.downcase(String.trim(k)), String.trim(v))
              _ -> map
            end
          end)

        {:ok, status_line, headers, rest}

      [_incomplete] ->
        case mod.recv(sock, 0, timeout) do
          {:ok, chunk} -> read_upgrade_response(mod, sock, acc <> chunk, timeout)
          {:error, reason} -> {:error, reason}
        end
    end
  end

  defp recv_loop(mod, sock, buf_pid, buf, frag_acc, timeout) do
    case decode_frame(buf) do
      {:ok, 1, 0x1, payload, rest} ->
        Agent.update(buf_pid, fn _ -> rest end)
        decode_json_payload(payload)

      {:ok, 0, 0x1, payload, rest} ->
        recv_loop(mod, sock, buf_pid, rest, [payload], timeout)

      {:ok, 0, 0x0, payload, rest} when is_list(frag_acc) ->
        recv_loop(mod, sock, buf_pid, rest, [payload | frag_acc], timeout)

      {:ok, 1, 0x0, payload, rest} when is_list(frag_acc) ->
        Agent.update(buf_pid, fn _ -> rest end)
        full = [payload | frag_acc] |> Enum.reverse() |> IO.iodata_to_binary()
        decode_json_payload(full)

      {:ok, _fin, 0x9, payload, rest} ->
        # Ping -> reply with Pong automatically
        _ = send_ws_frame(mod, sock, 0xA, payload)
        recv_loop(mod, sock, buf_pid, rest, frag_acc, timeout)

      {:ok, _fin, 0xA, _payload, rest} ->
        # Unsolicited Pong -> ignore
        recv_loop(mod, sock, buf_pid, rest, frag_acc, timeout)

      {:ok, _fin, 0x8, _payload, rest} ->
        Agent.update(buf_pid, fn _ -> rest end)
        {:error, :closed}

      {:ok, _fin, _other_opcode, _payload, rest} ->
        recv_loop(mod, sock, buf_pid, rest, frag_acc, timeout)

      :more ->
        case mod.recv(sock, 0, timeout) do
          {:ok, chunk} -> recv_loop(mod, sock, buf_pid, buf <> chunk, frag_acc, timeout)
          {:error, reason} -> {:error, reason}
        end
    end
  end

  defp decode_json_payload(payload) do
    case Jason.decode(payload) do
      {:ok, decoded} when is_map(decoded) -> {:ok, decoded}
      {:error, reason} -> {:error, {:invalid_json, reason}}
    end
  end

  defp decode_frame(<<fin::1, _rsv::3, opcode::4, 0::1, len::7, rest::binary>>)
       when len < 126 and byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(<<fin::1, _rsv::3, opcode::4, 0::1, 126::7, len::16, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(<<fin::1, _rsv::3, opcode::4, 0::1, 127::7, len::64, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(_), do: :more

  defp send_ws_frame(mod, sock, opcode, payload) when is_binary(payload) do
    len = byte_size(payload)
    mask = :crypto.strong_rand_bytes(4)

    len_bytes =
      cond do
        len < 126 -> <<1::1, len::7>>
        len < 65_536 -> <<1::1, 126::7, len::16>>
        true -> <<1::1, 127::7, len::64>>
      end

    masked = mask_bytes(payload, mask)
    frame = <<1::1, 0::3, opcode::4, len_bytes::binary, mask::binary, masked::binary>>
    mod.send(sock, frame)
  end

  defp mask_bytes(data, <<m0, m1, m2, m3>>) do
    masks = {m0, m1, m2, m3}

    data
    |> :binary.bin_to_list()
    |> Enum.with_index()
    |> Enum.map(fn {b, idx} -> bxor(b, elem(masks, rem(idx, 4))) end)
    |> :binary.list_to_bin()
  end
end
