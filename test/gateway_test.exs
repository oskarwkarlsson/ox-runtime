defmodule OxRuntime.GatewayTest do
  use ExUnit.Case, async: false

  import Bitwise

  alias OxRuntime.Gateway.Server

  @echo_wasm Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )
  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )

  setup do
    prev_token = Application.get_env(:ox_runtime, :api_token)
    prev_tokens = Application.get_env(:ox_runtime, :api_tokens)
    prev_env_token = System.get_env("OX_RUNTIME_API_TOKEN")
    prev_env_tokens = System.get_env("OX_RUNTIME_API_TOKENS")

    System.delete_env("OX_RUNTIME_API_TOKEN")
    System.delete_env("OX_RUNTIME_API_TOKENS")
    Application.delete_env(:ox_runtime, :api_token)
    Application.delete_env(:ox_runtime, :api_tokens)

    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)

    on_exit(fn ->
      restore_app_env(:api_token, prev_token)
      restore_app_env(:api_tokens, prev_tokens)
      restore_sys_env("OX_RUNTIME_API_TOKEN", prev_env_token)
      restore_sys_env("OX_RUNTIME_API_TOKENS", prev_env_tokens)
    end)

    {:ok, port: port, base_url: "http://127.0.0.1:#{port}"}
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)

  defp restore_sys_env(key, nil), do: System.delete_env(key)
  defp restore_sys_env(key, val), do: System.put_env(key, val)

  defp http_req(method, url, token, body \\ nil, content_type \\ "application/json") do
    headers =
      if is_binary(token) and token != "" do
        [{~c"authorization", String.to_charlist("Bearer #{token}")}]
      else
        []
      end

    res =
      case method do
        :get ->
          :httpc.request(:get, {String.to_charlist(url), headers}, [timeout: 10_000],
            body_format: :binary
          )

        :post ->
          payload =
            cond do
              is_binary(body) -> body
              is_map(body) -> Jason.encode!(body)
              true -> "{}"
            end

          :httpc.request(
            :post,
            {String.to_charlist(url), headers, String.to_charlist(content_type), payload},
            [timeout: 10_000],
            body_format: :binary
          )
      end

    {:ok, {{_v, status, _r}, resp_headers, resp_body}} = res

    decoded =
      case Jason.decode(resp_body) do
        {:ok, map} -> map
        _ -> resp_body
      end

    {status,
     Map.new(resp_headers, fn {k, v} -> {String.downcase(to_string(k)), to_string(v)} end),
     decoded}
  end

  # Minimal RFC 6455 WebSocket client for testing real wire frames against Bandit.
  defp ws_connect(port, path, extra_headers) do
    {:ok, sock} =
      :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, packet: :raw, active: false], 5_000)

    key = :crypto.strong_rand_bytes(16) |> Base.encode64()

    hdrs =
      [
        "GET #{path} HTTP/1.1",
        "Host: 127.0.0.1:#{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        "Sec-WebSocket-Key: #{key}",
        "Sec-WebSocket-Version: 13"
      ] ++ extra_headers

    :ok = :gen_tcp.send(sock, Enum.join(hdrs, "\r\n") <> "\r\n\r\n")
    {:ok, {status_line, resp_headers, leftover}} = read_http_upgrade(sock, "")
    {:ok, %{sock: sock, status_line: status_line, headers: resp_headers, buf: leftover}}
  end

  defp read_http_upgrade(sock, acc) do
    case String.split(acc, "\r\n\r\n", parts: 2) do
      [head, rest] ->
        [status_line | header_lines] = String.split(head, "\r\n")

        headers =
          Enum.reduce(header_lines, %{}, fn line, m ->
            case String.split(line, ":", parts: 2) do
              [k, v] -> Map.put(m, String.downcase(String.trim(k)), String.trim(v))
              _ -> m
            end
          end)

        {:ok, {status_line, headers, rest}}

      [_] ->
        {:ok, chunk} = :gen_tcp.recv(sock, 0, 2_000)
        read_http_upgrade(sock, acc <> chunk)
    end
  end

  defp ws_send_json(ws, map) do
    payload = Jason.encode!(map)
    len = byte_size(payload)
    mask = :crypto.strong_rand_bytes(4)

    len_bytes =
      cond do
        len < 126 -> <<1::1, len::7>>
        len < 65_536 -> <<1::1, 126::7, len::16>>
        true -> <<1::1, 127::7, len::64>>
      end

    masked = mask_bytes(payload, mask)
    frame = <<1::1, 0::3, 1::4, len_bytes::binary, mask::binary, masked::binary>>
    :ok = :gen_tcp.send(ws.sock, frame)
  end

  defp mask_bytes(data, <<m0, m1, m2, m3>>) do
    masks = {m0, m1, m2, m3}

    data
    |> :binary.bin_to_list()
    |> Enum.with_index()
    |> Enum.map(fn {b, idx} -> bxor(b, elem(masks, rem(idx, 4))) end)
    |> :binary.list_to_bin()
  end

  defp ws_recv_json(ws, timeout \\ 3_000) do
    case decode_ws_frame(ws.buf) do
      {:ok, payload, rest} ->
        {:ok, Jason.decode!(payload), %{ws | buf: rest}}

      :more ->
        case :gen_tcp.recv(ws.sock, 0, timeout) do
          {:ok, chunk} -> ws_recv_json(%{ws | buf: ws.buf <> chunk}, timeout)
          {:error, reason} -> {:error, reason}
        end
    end
  end

  defp ws_recv_until(ws, pred, attempts \\ 25)
  defp ws_recv_until(_ws, _pred, 0), do: :timeout

  defp ws_recv_until(ws, pred, attempts) do
    case ws_recv_json(ws, 4_000) do
      {:ok, frame, next_ws} ->
        if pred.(frame),
          do: {:ok, frame, next_ws},
          else: ws_recv_until(next_ws, pred, attempts - 1)

      other ->
        other
    end
  end

  defp decode_ws_frame(<<_fin::1, _rsv::3, _opcode::4, 0::1, len::7, rest::binary>>)
       when len < 126 and byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, payload, tail}
  end

  defp decode_ws_frame(<<_fin::1, _rsv::3, _opcode::4, 0::1, 126::7, len::16, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, payload, tail}
  end

  defp decode_ws_frame(<<_fin::1, _rsv::3, _opcode::4, 0::1, 127::7, len::64, rest::binary>>)
       when byte_size(rest) >= len do
    <<payload::binary-size(^len), tail::binary>> = rest
    {:ok, payload, tail}
  end

  defp decode_ws_frame(_), do: :more

  # -- Tests --

  test "fail-closed auth rejects unconfigured/invalid tokens and binds multi-principal tokens", %{
    base_url: base_url
  } do
    # 1. No tokens configured -> fails closed with 401 api_auth_not_configured
    assert {401, hdrs, %{"ok" => false, "error" => "api_auth_not_configured"}} =
             http_req(:get, "#{base_url}/v0/ping", "any-token")

    assert hdrs["x-content-type-options"] == "nosniff"
    assert hdrs["cache-control"] == "no-store"

    # 2. Multi-principal token map configured
    Application.put_env(:ox_runtime, :api_tokens, %{
      "tok_alice" => "operator:alice",
      "tok_bob" => "operator:bob"
    })

    assert {401, _, %{"error" => "unauthorized"}} = http_req(:get, "#{base_url}/v0/ping", nil)
    assert {401, _, %{"error" => "unauthorized"}} = http_req(:get, "#{base_url}/v0/ping", "wrong")

    assert {200, _, %{"ok" => true, "principal" => "operator:alice"}} =
             http_req(:get, "#{base_url}/v0/ping", "tok_alice")

    assert {200, _, %{"ok" => true, "principal" => "operator:bob"}} =
             http_req(:get, "#{base_url}/v0/ping", "tok_bob")
  end

  test "artifact upload validates WASM magic and supports raw binary and JSON base64", %{
    base_url: base_url
  } do
    Application.put_env(:ox_runtime, :api_token, "tok_secret")
    wasm_bytes = File.read!(@echo_wasm)

    # Reject garbage non-WASM payload
    assert {400, _, %{"error" => "invalid_wasm_magic"}} =
             http_req(
               :post,
               "#{base_url}/v0/artifacts",
               "tok_secret",
               "not-a-wasm-binary",
               "application/wasm"
             )

    # Upload raw application/wasm
    assert {201, _, %{"ok" => true, "sha256" => sha1, "bytes" => size}} =
             http_req(
               :post,
               "#{base_url}/v0/artifacts",
               "tok_secret",
               wasm_bytes,
               "application/wasm"
             )

    assert size == byte_size(wasm_bytes)

    # Upload JSON base64 yields identical content-addressed sha256
    assert {201, _, %{"ok" => true, "sha256" => ^sha1}} =
             http_req(
               :post,
               "#{base_url}/v0/artifacts",
               "tok_secret",
               %{"wasm_b64" => Base.encode64(wasm_bytes)},
               "application/json"
             )

    assert {200, _, %{"ok" => true, "artifacts" => list}} =
             http_req(:get, "#{base_url}/v0/artifacts", "tok_secret")

    assert sha1 in list
  end

  test "REST agent lifecycle: spawn, principal-bound messaging, events, pause/resume, hibernate without waking, stop",
       %{base_url: base_url} do
    Application.put_env(:ox_runtime, :api_tokens, %{"tok_alice" => "operator:alice"})
    wasm_bytes = File.read!(@echo_wasm)

    {201, _, %{"sha256" => sha}} =
      http_req(:post, "#{base_url}/v0/artifacts", "tok_alice", wasm_bytes, "application/wasm")

    spec = %{
      "name" => "rest-echo",
      "artifact" => %{"sha256" => sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
    }

    assert {201, _, %{"ok" => true, "agent_id" => agent_id}} =
             http_req(:post, "#{base_url}/v0/agents", "tok_alice", %{
               "spec" => spec,
               "init" => %{"owner" => "operator:alice"}
             })

    # Send message with spoofed `from` -> gateway MUST enforce authenticated principal (`operator:alice`)
    assert {202, _, %{"ok" => true, "delivered" => true}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/messages", "tok_alice", %{
               "from" => "operator:spoofed",
               "text" => "hello gateway"
             })

    assert {200, _, %{"ok" => true, "events" => events}} =
             http_req(:get, "#{base_url}/v0/agents/#{agent_id}/events?since_seq=0", "tok_alice")

    received = Enum.find(events, &(&1["kind"] == "message.received"))
    assert received["payload"]["from"] == "operator:alice"

    assert Enum.any?(events, fn ev ->
             ev["kind"] == "chat.message" and
               get_in(ev, ["payload", "body", "text"]) == "[turn 1] echo: hello gateway"
           end)

    # Pause blocks delivery with 409, resume re-enables
    assert {200, _, %{"status" => "paused"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/pause", "tok_alice")

    assert {409, _, %{"error" => "agent_paused"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/messages", "tok_alice", %{
               "text" => "blocked"
             })

    assert {200, _, %{"status" => "idle"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/resume", "tok_alice")

    # Hibernate and verify GET /v0/agents/:id inspects durable state WITHOUT waking the process
    assert {200, _, %{"status" => "hibernated"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/hibernate", "tok_alice")

    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)

    assert {200, _, %{"status" => "hibernated", "state" => %{"turn" => 1}}} =
             http_req(:get, "#{base_url}/v0/agents/#{agent_id}", "tok_alice")

    assert [] = Registry.lookup(OxRuntime.Registry, agent_id)

    # Stop permanently terminates
    assert {200, _, %{"status" => "terminated"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/stop", "tok_alice")

    assert {409, _, %{"error" => "agent_terminated"}} =
             http_req(:post, "#{base_url}/v0/agents/#{agent_id}/messages", "tok_alice", %{
               "text" => "after stop"
             })
  end

  test "WebSocket live chat, Sec-WebSocket-Protocol browser auth, anti-spoofing, and inline approval",
       %{port: port, base_url: base_url} do
    Application.put_env(:ox_runtime, :api_tokens, %{"tok_ws_alice" => "operator:alice"})
    wasm_bytes = File.read!(@chat_wasm)

    {201, _, %{"sha256" => sha}} =
      http_req(:post, "#{base_url}/v0/artifacts", "tok_ws_alice", wasm_bytes, "application/wasm")

    spec = %{
      "name" => "ws-approval-agent",
      "artifact" => %{"sha256" => sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
      "capabilities" => %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "code.eval" => %{"allow_runtimes" => ["js"], "max_fuel" => 50_000_000},
        "approval.required_for" => ["code.eval"]
      }
    }

    {201, _, %{"agent_id" => agent_id}} =
      http_req(:post, "#{base_url}/v0/agents", "tok_ws_alice", %{
        "spec" => spec,
        "init" => %{"owner" => "operator:alice"}
      })

    # 1. Unauthorized WS upgrade gets rejected with 401
    {:ok, bad_ws} = ws_connect(port, "/v0/agents/#{agent_id}/ws", ["Authorization: Bearer nope"])
    assert bad_ws.status_line =~ "401"
    :gen_tcp.close(bad_ws.sock)

    # 2. Browser-style Sec-WebSocket-Protocol auth negotiates ox-v0 and auto-subscribes
    {:ok, ws} =
      ws_connect(port, "/v0/agents/#{agent_id}/ws?since_seq=0", [
        "Sec-WebSocket-Protocol: ox-v0, bearer.tok_ws_alice"
      ])

    on_exit(fn -> :gen_tcp.close(ws.sock) end)
    assert ws.status_line =~ "101"
    assert ws.headers["sec-websocket-protocol"] == "ox-v0"

    # Initial auto-subscribe ack
    assert {:ok, %{"type" => "reply", "ok" => true, "agent_id" => ^agent_id}, ws} =
             ws_recv_json(ws)

    # Send message over WS with spoofed `from` -> triggers gated code.eval
    ws_send_json(ws, %{
      "type" => "message",
      "req_id" => "r1",
      "from" => "operator:SPOOFED",
      "to" => agent_id,
      "kind" => "chat.message",
      "body" => %{"text" => "eval return 6 * 7;"}
    })

    assert {:ok, %{"kind" => "message.received", "payload" => %{"from" => "operator:alice"}}, ws} =
             ws_recv_until(ws, &(&1["kind"] == "message.received"))

    assert {:ok,
            %{
              "kind" => "approval.requested",
              "payload" => %{"effect_id" => eff_id, "kind" => "code.eval"}
            }, ws} = ws_recv_until(ws, &(&1["kind"] == "approval.requested"))

    # Resolve approval right over the WebSocket
    ws_send_json(ws, %{
      "type" => "approval.decision",
      "req_id" => "r2",
      "agent_id" => agent_id,
      "effect_id" => eff_id,
      "decision" => "allow_once"
    })

    assert {:ok,
            %{"kind" => "chat.message", "payload" => %{"body" => %{"text" => "eval ok: 42"}}},
            _ws} = ws_recv_until(ws, &(&1["kind"] == "chat.message"))
  end

  test "REST approval validation and live artifact upgrade", %{base_url: base_url} do
    Application.put_env(:ox_runtime, :api_token, "tok_ops")

    {201, _, %{"sha256" => echo_sha}} =
      http_req(
        :post,
        "#{base_url}/v0/artifacts",
        "tok_ops",
        File.read!(@echo_wasm),
        "application/wasm"
      )

    {201, _, %{"sha256" => chat_sha}} =
      http_req(
        :post,
        "#{base_url}/v0/artifacts",
        "tok_ops",
        File.read!(@chat_wasm),
        "application/wasm"
      )

    {201, _, %{"agent_id" => agent_id}} =
      http_req(:post, "#{base_url}/v0/agents", "tok_ops", %{
        "spec" => %{
          "name" => "upgrade-and-approve",
          "artifact" => %{"sha256" => chat_sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
          "capabilities" => %{
            "actor.send" => %{"allow" => ["operator:*"]},
            "code.eval" => %{"allow_runtimes" => ["js"]},
            "approval.required_for" => ["code.eval"]
          }
        },
        "init" => %{"owner" => "operator:api"}
      })

    {202, _, _} =
      http_req(:post, "#{base_url}/v0/agents/#{agent_id}/messages", "tok_ops", %{
        "text" => "eval return 3 + 4;"
      })

    {200, _, %{"pending_approvals" => [eff_id]}} =
      http_req(:get, "#{base_url}/v0/agents/#{agent_id}", "tok_ops")

    # Invalid decision rejected with 400
    assert {400, _, %{"error" => "invalid_decision"}} =
             http_req(
               :post,
               "#{base_url}/v0/agents/#{agent_id}/approvals/#{eff_id}",
               "tok_ops",
               %{
                 "decision" => "allow_forever"
               }
             )

    # Valid denial via REST
    assert {200, _, %{"ok" => true, "decision" => "deny"}} =
             http_req(
               :post,
               "#{base_url}/v0/agents/#{agent_id}/approvals/#{eff_id}",
               "tok_ops",
               %{
                 "decision" => "deny"
               }
             )

    # Upgrade echo agent cleanly via REST
    {201, _, %{"agent_id" => echo_id}} =
      http_req(:post, "#{base_url}/v0/agents", "tok_ops", %{
        "spec" => %{
          "name" => "echo-upgrade",
          "artifact" => %{"sha256" => echo_sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
          "capabilities" => %{"actor.send" => %{"allow" => ["operator:*"]}}
        }
      })

    assert {200, _, %{"ok" => true, "version" => "0.2.0"}} =
             http_req(:post, "#{base_url}/v0/agents/#{echo_id}/upgrade", "tok_ops", %{
               "sha256" => echo_sha,
               "version" => "0.2.0"
             })
  end

  test "OxRuntime.CLI operates remotely over HTTP gateway (--url + --token)", %{
    base_url: base_url
  } do
    Application.put_env(:ox_runtime, :api_token, "tok_cli_http")

    sha_out =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "upload",
                   "--url",
                   base_url,
                   "--token",
                   "tok_cli_http",
                   @echo_wasm
                 ])
      end)

    sha = String.trim(sha_out)
    assert byte_size(sha) == 64

    agent_out =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "spawn",
                   "--url",
                   base_url,
                   "--token",
                   "tok_cli_http",
                   sha,
                   "cli-http-echo"
                 ])
      end)

    agent_id = String.trim(agent_out)
    assert String.starts_with?(agent_id, "agt_")

    _ =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "send",
                   "--url",
                   base_url,
                   "--token",
                   "tok_cli_http",
                   agent_id,
                   "remote",
                   "ping"
                 ])
      end)

    events_out =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "events",
                   "--url",
                   base_url,
                   "--token",
                   "tok_cli_http",
                   agent_id,
                   "--since",
                   "0"
                 ])
      end)

    assert events_out =~ "[turn 1] echo: remote ping"

    _ =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok =
                 OxRuntime.CLI.main([
                   "stop",
                   "--url",
                   base_url,
                   "--token",
                   "tok_cli_http",
                   agent_id
                 ])
      end)
  end
end
