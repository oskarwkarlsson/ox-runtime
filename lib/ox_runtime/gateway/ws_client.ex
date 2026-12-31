defmodule OxRuntime.Gateway.WsClient do
  @moduledoc """
  Hardened, zero-dependency RFC 6455 WebSocket client supporting `ws://` and
  `wss://` (with system CA TLS verification) and `Authorization: Bearer <token>`
  authentication, used by `OxRuntime.CLI` and `mix ox.chat` / `mix ox.new`.
  """

  @ws_guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
  @max_upgrade_bytes 65_536
  @max_frame_bytes 22 * 1024 * 1024
  @max_control_payload 125

  defstruct [:mod, :sock, :state_pid]

  @type t :: %__MODULE__{}

  @spec connect(String.t(), String.t(), keyword()) :: {:ok, t()} | {:error, term()}
  def connect(base_url, token, opts \\ []) when is_binary(base_url) do
    timeout = Keyword.get(opts, :timeout, 10_000)
    clean_token = if is_binary(token), do: String.trim(token), else: ""

    with {:ok,
          %{transport: transport, host: host, connect_host: connect_host, port: port, path: path}} <-
           parse_ws_target(base_url, Keyword.get(opts, :path)),
         :ok <- reject_crlf(clean_token, :invalid_token),
         :ok <- reject_crlf(path, :invalid_path) do
      if transport == :ssl do
        {:ok, _} = Application.ensure_all_started(:ssl)
      end

      connect_opts =
        case transport do
          :ssl ->
            base_ssl = [
              :binary,
              packet: :raw,
              active: false,
              verify: :verify_peer,
              cacerts: :public_key.cacerts_get(),
              depth: 3,
              customize_hostname_check: [
                match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
              ]
            ]

            case :inet.parse_address(String.to_charlist(host)) do
              {:ok, _ip} ->
                base_ssl

              {:error, _} ->
                Keyword.put(base_ssl, :server_name_indication, String.to_charlist(host))
            end

          :gen_tcp ->
            [:binary, packet: :raw, active: false]
        end

      deadline = System.monotonic_time(:millisecond) + timeout

      with {:ok, sock} <- transport.connect(connect_host, port, connect_opts, timeout),
           {:ok, leftover} <-
             do_upgrade(transport, sock, host, port, path, clean_token, deadline) do
        case Agent.start_link(fn -> %{buf: leftover, frag: nil, queue: :queue.new()} end) do
          {:ok, state_pid} ->
            {:ok, %__MODULE__{mod: transport, sock: sock, state_pid: state_pid}}

          {:error, reason} ->
            _ = transport.close(sock)
            {:error, reason}
        end
      end
    end
  end

  @spec send_frame(t(), map()) :: :ok | {:error, term()}
  def send_frame(%__MODULE__{mod: mod, sock: sock}, frame) when is_map(frame) do
    payload = Jason.encode!(frame)
    send_ws_frame(mod, sock, 0x1, payload)
  end

  @spec recv_frame(t(), timeout()) :: {:ok, map()} | {:error, term()}
  def recv_frame(%__MODULE__{mod: mod, sock: sock, state_pid: state_pid}, timeout \\ :infinity) do
    case pop_queued(state_pid) do
      {:ok, queued_frame} ->
        {:ok, queued_frame}

      :empty ->
        case get_buf_state(state_pid) do
          {:ok, %{buf: buf, frag: frag}} ->
            deadline = to_deadline(timeout)
            recv_loop(mod, sock, state_pid, buf, frag, deadline)

          {:error, :closed} ->
            {:error, :closed}
        end

      {:error, :closed} ->
        {:error, :closed}
    end
  end

  @spec request(t(), map(), timeout()) :: {:ok, map()} | {:error, term()}
  def request(%__MODULE__{} = client, frame, timeout \\ 10_000) when is_map(frame) do
    req_id = Map.get(frame, "req_id") || "req_#{System.unique_integer([:positive])}"
    frame = Map.put(frame, "req_id", req_id)
    deadline = to_deadline(timeout)

    with :ok <- send_frame(client, frame) do
      wait_for_reply(client, req_id, deadline, [])
    end
  end

  @spec close(t()) :: :ok
  def close(%__MODULE__{mod: mod, sock: sock, state_pid: state_pid}) do
    _ = send_ws_frame(mod, sock, 0x8, <<1000::16>>)
    _ = mod.close(sock)
    if is_pid(state_pid) and Process.alive?(state_pid), do: Agent.stop(state_pid, :normal, 200)
    :ok
  catch
    _, _ -> :ok
  end

  # -- Request/reply buffering (preserves interleaved events) --

  defp wait_for_reply(client, req_id, deadline, deferred) do
    case remaining_ms(deadline) do
      :expired ->
        requeue_deferred(client.state_pid, deferred)
        {:error, :timeout}

      rem_ms ->
        case recv_frame_direct(client, rem_ms) do
          {:ok, %{"type" => "reply", "req_id" => ^req_id} = reply} ->
            requeue_deferred(client.state_pid, deferred)
            {:ok, reply}

          {:ok, %{"type" => "error"} = err} ->
            requeue_deferred(client.state_pid, deferred)
            {:ok, err}

          {:ok, other_event} ->
            wait_for_reply(client, req_id, deadline, [other_event | deferred])

          {:error, reason} ->
            requeue_deferred(client.state_pid, deferred)
            {:error, reason}
        end
    end
  end

  defp recv_frame_direct(%__MODULE__{mod: mod, sock: sock, state_pid: state_pid}, timeout) do
    case get_buf_state(state_pid) do
      {:ok, %{buf: buf, frag: frag}} ->
        recv_loop(mod, sock, state_pid, buf, frag, to_deadline(timeout))

      {:error, :closed} ->
        {:error, :closed}
    end
  end

  defp requeue_deferred(_state_pid, []), do: :ok

  defp requeue_deferred(state_pid, deferred_rev) do
    ordered = Enum.reverse(deferred_rev)

    safe_update(state_pid, fn st ->
      q = Enum.reduce(ordered, st.queue, fn ev, acc -> :queue.in(ev, acc) end)
      %{st | queue: q}
    end)
  end

  # -- Target URL parsing & validation --

  defp parse_ws_target(base_url, explicit_path) do
    uri = URI.parse(String.trim(base_url))
    scheme = if is_binary(uri.scheme), do: String.downcase(uri.scheme), else: nil

    cond do
      scheme not in ["http", "https", "ws", "wss"] ->
        {:error, {:unsupported_scheme, scheme}}

      not (is_binary(uri.host) and uri.host != "") ->
        {:error, :missing_host}

      true ->
        {transport, default_port} =
          if scheme in ["https", "wss"], do: {:ssl, 443}, else: {:gen_tcp, 80}

        port = uri.port || default_port
        connect_host = parse_connect_host(uri.host)
        path = resolve_ws_path(uri, explicit_path)

        {:ok,
         %{
           transport: transport,
           host: uri.host,
           connect_host: connect_host,
           port: port,
           path: path
         }}
    end
  end

  defp parse_connect_host(host) do
    cl = String.to_charlist(host)

    case :inet.parse_address(cl) do
      {:ok, ip_tuple} -> ip_tuple
      {:error, _} -> cl
    end
  end

  defp resolve_ws_path(%URI{path: uri_path, query: uri_query}, explicit_path) do
    base_path =
      case uri_path do
        nil -> ""
        "/" -> ""
        p -> String.trim_trailing(p, "/")
      end

    final_path =
      cond do
        is_binary(explicit_path) and explicit_path != "" ->
          if base_path == "" or String.ends_with?(base_path, explicit_path) do
            if base_path == "", do: explicit_path, else: base_path
          else
            base_path <> "/" <> String.trim_leading(explicit_path, "/")
          end

        String.ends_with?(base_path, "/ws") ->
          base_path

        base_path == "" ->
          "/v0/ws"

        true ->
          base_path <> "/v0/ws"
      end

    if is_binary(uri_query) and uri_query != "" and not String.contains?(final_path, "?") do
      final_path <> "?" <> uri_query
    else
      final_path
    end
  end

  defp reject_crlf(str, err_tag) when is_binary(str) do
    if String.contains?(str, ["\r", "\n", "\0"]), do: {:error, err_tag}, else: :ok
  end

  # -- RFC 6455 Handshake --

  defp do_upgrade(mod, sock, host, port, path, token, deadline) do
    key = :crypto.strong_rand_bytes(16) |> Base.encode64()
    expected_accept = :crypto.hash(:sha, key <> @ws_guid) |> Base.encode64()

    formatted_host = if String.contains?(host, ":"), do: "[#{host}]", else: host

    host_header =
      if (mod == :ssl and port == 443) or (mod == :gen_tcp and port == 80) do
        formatted_host
      else
        "#{formatted_host}:#{port}"
      end

    auth_lines =
      if token != "" do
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
         {:ok, status_line, headers, rest} <- read_upgrade_response(mod, sock, "", deadline) do
      upgrade_hdr = headers |> Map.get("upgrade", "") |> String.downcase()
      conn_hdr = headers |> Map.get("connection", "") |> String.downcase()

      cond do
        not Regex.match?(~r/\AHTTP\/1\.1 101(?:\s|\z)/, status_line) ->
          _ = mod.close(sock)
          {:error, {:upgrade_rejected, status_line}}

        upgrade_hdr != "websocket" or not String.contains?(conn_hdr, "upgrade") ->
          _ = mod.close(sock)
          {:error, :invalid_ws_upgrade_headers}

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

  defp read_upgrade_response(mod, sock, acc, deadline) do
    cond do
      byte_size(acc) > @max_upgrade_bytes ->
        {:error, :upgrade_header_too_large}

      true ->
        case :binary.split(acc, "\r\n\r\n") do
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
            case remaining_ms(deadline) do
              :expired ->
                {:error, :timeout}

              rem_ms ->
                case mod.recv(sock, 0, rem_ms) do
                  {:ok, chunk} -> read_upgrade_response(mod, sock, acc <> chunk, deadline)
                  {:error, reason} -> {:error, reason}
                end
            end
        end
    end
  end

  # -- RFC 6455 Frame Receive Loop --

  defp recv_loop(mod, sock, state_pid, buf, frag_acc, deadline) do
    case decode_frame(buf) do
      {:error, reason} ->
        _ = mod.close(sock)
        save_buf_state(state_pid, <<>>, nil)
        {:error, reason}

      # Complete unfragmented text frame
      {:ok, 1, 0x1, payload, rest} when is_nil(frag_acc) ->
        save_buf_state(state_pid, rest, nil)
        decode_json_payload(payload)

      # Start of fragmented text message
      {:ok, 0, 0x1, payload, rest} when is_nil(frag_acc) ->
        save_buf_state(state_pid, rest, [payload])
        recv_loop(mod, sock, state_pid, rest, [payload], deadline)

      # Continuation fragment (intermediate)
      {:ok, 0, 0x0, payload, rest} when is_list(frag_acc) ->
        next_frag = [payload | frag_acc]

        if iodata_size(next_frag) > @max_frame_bytes do
          _ = mod.close(sock)
          save_buf_state(state_pid, <<>>, nil)
          {:error, :frame_too_large}
        else
          save_buf_state(state_pid, rest, next_frag)
          recv_loop(mod, sock, state_pid, rest, next_frag, deadline)
        end

      # Continuation fragment (final)
      {:ok, 1, 0x0, payload, rest} when is_list(frag_acc) ->
        next_frag = [payload | frag_acc]

        if iodata_size(next_frag) > @max_frame_bytes do
          _ = mod.close(sock)
          save_buf_state(state_pid, <<>>, nil)
          {:error, :frame_too_large}
        else
          save_buf_state(state_pid, rest, nil)
          full = next_frag |> Enum.reverse() |> IO.iodata_to_binary()
          decode_json_payload(full)
        end

      # Control: Ping (may be interleaved mid-fragment per RFC 6455 §5.4)
      {:ok, 1, 0x9, payload, rest} ->
        _ = send_ws_frame(mod, sock, 0xA, payload)
        save_buf_state(state_pid, rest, frag_acc)
        recv_loop(mod, sock, state_pid, rest, frag_acc, deadline)

      # Control: Pong
      {:ok, 1, 0xA, _payload, rest} ->
        save_buf_state(state_pid, rest, frag_acc)
        recv_loop(mod, sock, state_pid, rest, frag_acc, deadline)

      # Control: Close
      {:ok, 1, 0x8, _payload, rest} ->
        save_buf_state(state_pid, rest, nil)
        {:error, :closed}

      # Protocol violation (new data frame mid-fragment, stray continuation, fragmented control)
      {:ok, _fin, _opcode, _payload, _rest} ->
        _ = mod.close(sock)
        save_buf_state(state_pid, <<>>, nil)
        {:error, :protocol_error}

      :more ->
        case remaining_ms(deadline) do
          :expired ->
            save_buf_state(state_pid, buf, frag_acc)
            {:error, :timeout}

          rem_ms ->
            case mod.recv(sock, 0, rem_ms) do
              {:ok, chunk} ->
                next_buf = buf <> chunk

                if byte_size(next_buf) > @max_frame_bytes + 16 do
                  _ = mod.close(sock)
                  save_buf_state(state_pid, <<>>, nil)
                  {:error, :frame_too_large}
                else
                  recv_loop(mod, sock, state_pid, next_buf, frag_acc, deadline)
                end

              {:error, reason} ->
                save_buf_state(state_pid, buf, frag_acc)
                {:error, reason}
            end
        end
    end
  end

  defp decode_json_payload(payload) do
    case Jason.decode(payload) do
      {:ok, decoded} when is_map(decoded) -> {:ok, decoded}
      {:ok, _non_map} -> {:error, :invalid_frame}
      {:error, reason} -> {:error, {:invalid_json, reason}}
    end
  end

  # Reject non-zero RSV bits or masked server frames immediately (RFC 6455 §5.1-5.2)
  defp decode_frame(<<_fin::1, rsv::3, _opcode::4, _::binary>>) when rsv != 0 do
    {:error, :protocol_error}
  end

  defp decode_frame(<<_fin::1, 0::3, _opcode::4, 1::1, _len::7, _::binary>>) do
    {:error, :protocol_error}
  end

  # Control frames (opcode >= 0x8) must have FIN=1 and payload len <= 125 (RFC 6455 §5.5)
  defp decode_frame(<<0::1, 0::3, opcode::4, 0::1, _len::7, _::binary>>) when opcode >= 0x8 do
    {:error, :protocol_error}
  end

  defp decode_frame(<<1::1, 0::3, opcode::4, 0::1, len::7, _::binary>>)
       when opcode >= 0x8 and len > @max_control_payload do
    {:error, :protocol_error}
  end

  defp decode_frame(<<fin::1, 0::3, opcode::4, 0::1, len::7, rest::binary>>)
       when len < 126 and byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(<<fin::1, 0::3, opcode::4, 0::1, 126::7, len::16, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(<<_fin::1, 0::3, _opcode::4, 0::1, 127::7, 1::1, _::63, _::binary>>) do
    {:error, :protocol_error}
  end

  defp decode_frame(<<_fin::1, 0::3, _opcode::4, 0::1, 127::7, len::64, _::binary>>)
       when len > @max_frame_bytes do
    {:error, :frame_too_large}
  end

  defp decode_frame(<<fin::1, 0::3, opcode::4, 0::1, 127::7, len::64, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, fin, opcode, payload, tail}
  end

  defp decode_frame(_), do: :more

  # -- Frame Encoding (fast native :crypto.exor/2 masking) --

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

  defp mask_bytes(<<>>, _mask), do: <<>>

  defp mask_bytes(data, <<_::binary-size(4)>> = mask) do
    len = byte_size(data)
    reps = div(len, 4)
    rem_len = rem(len, 4)
    pad = :binary.copy(mask, reps) <> binary_part(mask, 0, rem_len)
    :crypto.exor(data, pad)
  end

  # -- Safe Agent & Deadline Helpers --

  defp pop_queued(state_pid) do
    Agent.get_and_update(state_pid, fn st ->
      case :queue.out(st.queue) do
        {{:value, item}, rest} -> {{:ok, item}, %{st | queue: rest}}
        {:empty, _} -> {:empty, st}
      end
    end)
  catch
    :exit, _ -> {:error, :closed}
  end

  defp get_buf_state(state_pid) do
    {:ok, Agent.get(state_pid, fn st -> %{buf: st.buf, frag: st.frag} end)}
  catch
    :exit, _ -> {:error, :closed}
  end

  defp save_buf_state(state_pid, buf, frag) do
    safe_update(state_pid, fn st -> %{st | buf: buf, frag: frag} end)
  end

  defp safe_update(state_pid, fun) do
    Agent.update(state_pid, fun)
  catch
    :exit, _ -> :ok
  end

  defp to_deadline(:infinity), do: :infinity
  defp to_deadline(ms) when is_integer(ms), do: System.monotonic_time(:millisecond) + ms

  defp remaining_ms(:infinity), do: :infinity

  defp remaining_ms(deadline) do
    diff = deadline - System.monotonic_time(:millisecond)
    if diff <= 0, do: :expired, else: diff
  end

  defp iodata_size(list), do: Enum.reduce(list, 0, fn bin, acc -> acc + byte_size(bin) end)
end
