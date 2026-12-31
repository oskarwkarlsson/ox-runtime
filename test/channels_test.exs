defmodule OxRuntime.ChannelsTest do
  use ExUnit.Case, async: false

  alias OxRuntime.Gateway.{Server, WsClient}
  alias OxRuntime.Transport.Client, as: UdsClient

  defmodule ChannelMockLlm do
    @behaviour OxRuntime.LlmProvider

    @impl true
    def stream_complete(input, emit_delta, _opts) do
      case Application.get_env(:ox_runtime, :channel_test_llm_fn) do
        fun when is_function(fun, 2) ->
          fun.(input, emit_delta)

        _ ->
          emit_delta.("mock ")
          emit_delta.("reply")

          {:ok,
           %{
             text: "mock reply",
             model: "channel-mock-1",
             input_tokens: 20,
             output_tokens: 10,
             tool_calls: [],
             finish_reason: "stop"
           }}
      end
    end
  end

  setup do
    prev_llm = Application.get_env(:ox_runtime, :llm_provider)
    prev_fn = Application.get_env(:ox_runtime, :channel_test_llm_fn)
    prev_token = Application.get_env(:ox_runtime, :api_token)
    prev_tokens = Application.get_env(:ox_runtime, :api_tokens)
    prev_env_token = System.get_env("OX_RUNTIME_API_TOKEN")
    prev_env_tokens = System.get_env("OX_RUNTIME_API_TOKENS")

    System.delete_env("OX_RUNTIME_API_TOKEN")
    System.delete_env("OX_RUNTIME_API_TOKENS")
    Application.delete_env(:ox_runtime, :api_token)
    Application.put_env(:ox_runtime, :llm_provider, ChannelMockLlm)

    Application.put_env(:ox_runtime, :api_tokens, %{
      "tok-alice" => "operator:alice",
      "tok-bob" => "user:bob"
    })

    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)

    on_exit(fn ->
      restore_app_env(:llm_provider, prev_llm)
      restore_app_env(:channel_test_llm_fn, prev_fn)
      restore_app_env(:api_token, prev_token)
      restore_app_env(:api_tokens, prev_tokens)
      restore_sys_env("OX_RUNTIME_API_TOKEN", prev_env_token)
      restore_sys_env("OX_RUNTIME_API_TOKENS", prev_env_tokens)
    end)

    {:ok,
     port: port, base_url: "http://127.0.0.1:#{port}", ws_url: "ws://127.0.0.1:#{port}/v0/ws"}
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)
  defp restore_sys_env(key, nil), do: System.delete_env(key)
  defp restore_sys_env(key, val), do: System.put_env(key, val)

  defp uniq(prefix),
    do: "#{prefix}-#{System.system_time(:millisecond)}-#{System.unique_integer([:positive])}"

  defp create_bot(name, preset, extra \\ %{}) do
    params =
      Map.merge(
        %{
          "name" => name,
          "preset" => preset,
          "owner" => "operator:alice",
          "prompt" => "You are #{name}."
        },
        extra
      )

    {:ok, %{agent_id: id}} = OxRuntime.create_agent(params)
    id
  end

  defp http_req(method, url, token, body \\ nil) do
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

        :delete ->
          :httpc.request(:delete, {String.to_charlist(url), headers}, [timeout: 10_000],
            body_format: :binary
          )

        :post ->
          payload = Jason.encode!(body || %{})

          :httpc.request(
            :post,
            {String.to_charlist(url), headers, ~c"application/json", payload},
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

  defp wait_until(timeout_ms \\ 4_000, fun) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(deadline, fun)
  end

  defp do_wait_until(deadline, fun) do
    case fun.() do
      {:ok, val} ->
        val

      true ->
        true

      _ ->
        if System.monotonic_time(:millisecond) >= deadline do
          flunk("Timed out waiting for condition")
        else
          Process.sleep(40)
          do_wait_until(deadline, fun)
        end
    end
  end

  test "channel creation, atomic validation, public/private RBAC, and self-join", %{
    base_url: base_url
  } do
    bot_name = uniq("rbac-bot")
    _bot_id = create_bot(bot_name, "chat")

    # Non-operator cannot create channels
    {403, _, %{"ok" => false, "error" => "operator_principal_required"}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-bob", %{"name" => uniq("denied")})

    # Invalid initial agent fails cleanly without leaving an orphan channel row
    orphan_name = uniq("no-orphan")

    {400, _, %{"ok" => false, "error" => "agent_not_found"}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => orphan_name,
        "agents" => ["definitely-missing-agent"]
      })

    assert {:error, :not_found} = OxRuntime.Channels.resolve(orphan_name)

    # Create a public channel (#FinOps-... normalizes to lowercase without #)
    pub_raw = uniq("PubRoom")
    pub_norm = String.downcase(pub_raw)

    {201, _, %{"ok" => true, "channel" => pub_ch}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => "#" <> pub_raw,
        "topic" => "Shared public room",
        "visibility" => "public",
        "agents" => [bot_name]
      })

    assert pub_ch["name"] == pub_norm
    assert String.starts_with?(pub_ch["channel_id"], "chn_")

    # Duplicate name returns 409
    {409, _, %{"ok" => false, "error" => "channel_already_exists"}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{"name" => pub_norm})

    # Create a private channel
    priv_name = uniq("secret-ops")

    {201, _, %{"ok" => true, "channel" => priv_ch}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => priv_name,
        "visibility" => "private",
        "agents" => [bot_name]
      })

    # Bob sees public channel, NOT private channel
    {200, _, %{"ok" => true, "channels" => bob_channels}} =
      http_req(:get, "#{base_url}/v0/channels", "tok-bob")

    bob_ids = Enum.map(bob_channels, & &1["channel_id"])
    assert pub_ch["channel_id"] in bob_ids
    refute priv_ch["channel_id"] in bob_ids

    # Bob cannot read, post, or join private channel
    {403, _, _} = http_req(:get, "#{base_url}/v0/channels/#{priv_name}", "tok-bob")
    {403, _, _} = http_req(:get, "#{base_url}/v0/channels/#{priv_name}/messages", "tok-bob")

    {403, _, _} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_name}/messages", "tok-bob", %{
        "text" => "sneak in"
      })

    {403, _, _} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_name}/members", "tok-bob", %{
        "member" => "user:bob"
      })

    # Bob CAN self-join the public channel, but CANNOT invite someone else
    {200, _, %{"ok" => true, "member" => %{"member_id" => "user:bob", "role" => "member"}}} =
      http_req(:post, "#{base_url}/v0/channels/#{pub_norm}/members", "tok-bob", %{
        "member" => "user:bob",
        "role" => "owner"
      })

    {403, _, _} =
      http_req(:post, "#{base_url}/v0/channels/#{pub_norm}/members", "tok-bob", %{
        "member" => "user:charlie"
      })

    # Alice invites Bob into the private channel -> now Bob can read & post!
    {200, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_name}/members", "tok-alice", %{
        "member" => "user:bob"
      })

    {200, _, %{"ok" => true, "channel" => %{"name" => ^priv_name}}} =
      http_req(:get, "#{base_url}/v0/channels/#{priv_name}", "tok-bob")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_name}/messages", "tok-bob", %{
        "text" => "now invited!"
      })
  end

  test "smart auto routing: sole bot replies without @mention; 2+ bots require @mention & can hand off to each other",
       %{base_url: base_url} do
    solo_bot = uniq("solo")
    bot_a = uniq("alpha")
    bot_b = uniq("beta")
    _ = create_bot(solo_bot, "chat")
    _ = create_bot(bot_a, "chat")
    _ = create_bot(bot_b, "chat")

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn input, emit_delta ->
      sys = input["messages"] |> List.first() |> Map.get("content", "")

      reply =
        cond do
          String.contains?(sys, "You are #{solo_bot}.") ->
            "solo got it!"

          String.contains?(sys, "You are #{bot_a}.") ->
            "alpha checking in -> @#{bot_b} please finish this"

          String.contains?(sys, "You are #{bot_b}.") ->
            "beta finished the handoff!"

          true ->
            "fallback"
        end

      emit_delta.(reply)

      {:ok,
       %{
         text: reply,
         model: "routing-mock",
         input_tokens: 15,
         output_tokens: 12,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    # 1. Sole bot channel: human message WITHOUT @mention triggers solo_bot
    solo_ch = uniq("solo-room")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => solo_ch,
        "agents" => [solo_bot]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{solo_ch}/messages", "tok-alice", %{
        "text" => "hello without mention"
      })

    solo_msgs =
      wait_until(fn ->
        {200, _, %{"messages" => msgs}} =
          http_req(:get, "#{base_url}/v0/channels/#{solo_ch}/messages", "tok-alice")

        if Enum.any?(msgs, &(&1["sender_name"] == solo_bot)), do: {:ok, msgs}, else: false
      end)

    assert Enum.any?(solo_msgs, &(&1["body"]["text"] == "solo got it!"))

    # 2. Multi-bot channel: human message WITHOUT @mention triggers NEITHER bot
    team_ch = uniq("team-room")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => team_ch,
        "agents" => [bot_a, bot_b]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{team_ch}/messages", "tok-alice", %{
        "text" => "humans chatting casually"
      })

    Process.sleep(250)

    {200, _, %{"messages" => after_casual}} =
      http_req(:get, "#{base_url}/v0/channels/#{team_ch}/messages", "tok-alice")

    assert length(after_casual) == 1

    # 3. Mentioning @bot_a with trailing punctuation triggers bot_a, whose reply mentions @bot_b -> bot_b replies in same channel!
    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{team_ch}/messages", "tok-bob", %{
        "text" => "Hey @#{bot_a}, start the workflow."
      })

    team_msgs =
      wait_until(fn ->
        {200, _, %{"messages" => msgs}} =
          http_req(:get, "#{base_url}/v0/channels/#{team_ch}/messages", "tok-alice")

        senders = Enum.map(msgs, & &1["sender_name"])
        if bot_a in senders and bot_b in senders, do: {:ok, msgs}, else: false
      end)

    assert Enum.any?(team_msgs, fn m ->
             m["sender_name"] == bot_a and String.contains?(m["body"]["text"], "@#{bot_b}")
           end)

    assert Enum.any?(team_msgs, fn m ->
             m["sender_name"] == bot_b and m["body"]["text"] == "beta finished the handoff!"
           end)

    # 4. Human @all broadcasts to BOTH bots without mentioning each one individually
    all_ch = uniq("all-room")

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn input, emit_delta ->
      sys = input["messages"] |> List.first() |> Map.get("content", "")
      # Even if an agent outputs "@all", agent-sent @all must NOT broadcast-trigger peers!
      reply =
        if String.contains?(sys, "You are #{bot_a}."),
          do: "alpha says hi @all",
          else: "beta says hi"

      emit_delta.(reply)

      {:ok,
       %{
         text: reply,
         model: "routing-mock",
         input_tokens: 10,
         output_tokens: 6,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => all_ch,
        "agents" => [bot_a, bot_b]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{all_ch}/messages", "tok-alice", %{
        "text" => "Hey @all introduce yourselves"
      })

    all_msgs =
      wait_until(fn ->
        {200, _, %{"messages" => msgs}} =
          http_req(:get, "#{base_url}/v0/channels/#{all_ch}/messages", "tok-alice")

        senders = Enum.map(msgs, & &1["sender_name"])
        if bot_a in senders and bot_b in senders, do: {:ok, msgs}, else: false
      end)

    Process.sleep(200)

    {200, _, %{"messages" => all_settled}} =
      http_req(:get, "#{base_url}/v0/channels/#{all_ch}/messages", "tok-alice")

    # Exactly 1 human + 2 agent replies (no loop from agent saying @all!)
    assert length(all_settled) == 3
    assert length(all_msgs) == 3

    # 5. Multi-bot `trigger_mode: "always"` replies to every human message WITHOUT @mention and without ping-ponging
    always_ch = uniq("always-room")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => always_ch,
        "agents" => [
          %{"name" => bot_a, "trigger_mode" => "always"},
          %{"name" => bot_b, "trigger_mode" => "always"}
        ]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{always_ch}/messages", "tok-alice", %{
        "text" => "hello everyone without any at-mention"
      })

    wait_until(fn ->
      {200, _, %{"messages" => msgs}} =
        http_req(:get, "#{base_url}/v0/channels/#{always_ch}/messages", "tok-alice")

      senders = Enum.map(msgs, & &1["sender_name"])
      bot_a in senders and bot_b in senders
    end)

    Process.sleep(200)

    {200, _, %{"messages" => always_settled}} =
      http_req(:get, "#{base_url}/v0/channels/#{always_ch}/messages", "tok-alice")

    # Both bots replied once to the human message, ZERO bot-to-bot ping-pong!
    assert length(always_settled) == 3
  end

  test "anti-loop max_hops guard stops infinite bot-to-bot ping-pong cleanly", %{
    base_url: base_url
  } do
    ping = uniq("ping")
    pong = uniq("pong")
    _ = create_bot(ping, "chat")
    _ = create_bot(pong, "chat")

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn input, emit_delta ->
      sys = input["messages"] |> List.first() |> Map.get("content", "")

      reply =
        if String.contains?(sys, "You are #{ping}.") do
          "hey @#{pong} your turn"
        else
          "back to @#{ping} your turn"
        end

      emit_delta.(reply)

      {:ok,
       %{
         text: reply,
         model: "loop-mock",
         input_tokens: 10,
         output_tokens: 8,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    ch = uniq("loop-guard")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => ch,
        "max_hops" => 2,
        "agents" => [ping, pong]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{ch}/messages", "tok-alice", %{
        "text" => "@#{ping} go!"
      })

    msgs =
      wait_until(fn ->
        {200, _, %{"messages" => msgs}} =
          http_req(:get, "#{base_url}/v0/channels/#{ch}/messages", "tok-alice")

        if Enum.any?(msgs, &(&1["message_kind"] == "channel.hop_limit")),
          do: {:ok, msgs},
          else: false
      end)

    # Human(hop 0) -> ping(hop 0) -> pong(hop 1) -> ping(hop 2) -> hop_limit notice!
    agent_msgs = Enum.filter(msgs, &(&1["sender_type"] == "agent"))
    assert length(agent_msgs) == 3

    sys_msg = Enum.find(msgs, &(&1["message_kind"] == "channel.hop_limit"))
    assert sys_msg["sender_type"] == "system"
    assert String.contains?(sys_msg["body"]["text"], "hop limit (2)")

    # Verify it genuinely stopped and no more messages appear
    Process.sleep(250)

    {200, _, %{"messages" => settled}} =
      http_req(:get, "#{base_url}/v0/channels/#{ch}/messages", "tok-alice")

    assert length(settled) == length(msgs)
  end

  test "per-channel conversation isolation with shared long-term FTS5 memory", %{
    base_url: base_url
  } do
    bot = uniq("isolated-bot")
    _ = create_bot(bot, "analyst")

    test_pid = self()

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn input, emit_delta ->
      msgs = input["messages"] || []
      sys = msgs |> List.first() |> Map.get("content", "")
      last = List.last(msgs) || %{}
      send(test_pid, {:llm_seen, sys, msgs})

      cond do
        last["role"] == "user" and String.contains?(last["content"] || "", "SAVE_FACT") ->
          {:ok,
           %{
             text: "",
             model: "mem-mock",
             input_tokens: 30,
             output_tokens: 15,
             tool_calls: [
               %{
                 "id" => "call_mem_put",
                 "type" => "function",
                 "function" => %{
                   "name" => "memory_put",
                   "arguments" =>
                     Jason.encode!(%{
                       "key" => "shared/fact",
                       "content" => "SHARED_GOLDEN_FACT_99",
                       "tags" => ["shared"]
                     })
                 }
               }
             ],
             finish_reason: "tool_calls"
           }}

        last["role"] == "user" and String.contains?(last["content"] || "", "RECALL_FACT") ->
          {:ok,
           %{
             text: "",
             model: "mem-mock",
             input_tokens: 30,
             output_tokens: 15,
             tool_calls: [
               %{
                 "id" => "call_mem_search",
                 "type" => "function",
                 "function" => %{
                   "name" => "memory_search",
                   "arguments" => Jason.encode!(%{"query" => "SHARED_GOLDEN_FACT_99"})
                 }
               }
             ],
             finish_reason: "tool_calls"
           }}

        last["role"] == "tool" and
            String.contains?(last["content"] || "", "SHARED_GOLDEN_FACT_99") ->
          emit_delta.("recalled SHARED_GOLDEN_FACT_99")

          {:ok,
           %{
             text: "recalled SHARED_GOLDEN_FACT_99",
             model: "mem-mock",
             input_tokens: 35,
             output_tokens: 12,
             tool_calls: [],
             finish_reason: "stop"
           }}

        true ->
          emit_delta.("stored ok")

          {:ok,
           %{
             text: "stored ok",
             model: "mem-mock",
             input_tokens: 20,
             output_tokens: 8,
             tool_calls: [],
             finish_reason: "stop"
           }}
      end
    end)

    room_a = uniq("room-a")
    room_b = uniq("room-b")

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => room_a,
        "agents" => [bot]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => room_b,
        "agents" => [bot]
      })

    # Post secret + save long-term note in room_a
    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{room_a}/messages", "tok-alice", %{
        "text" => "ALPHA_PRIVATE_CHAT_TOKEN_777 please SAVE_FACT"
      })

    wait_until(fn ->
      {200, _, %{"messages" => msgs}} =
        http_req(:get, "#{base_url}/v0/channels/#{room_a}/messages", "tok-alice")

      Enum.any?(msgs, &(&1["sender_type"] == "agent"))
    end)

    # Drain room_a llm notifications
    flush_mailbox = fn f ->
      receive do
        {:llm_seen, _, _} -> f.(f)
      after
        0 -> :ok
      end
    end

    flush_mailbox.(flush_mailbox)

    # Ask in room_b: conversation history MUST NOT contain ALPHA_PRIVATE_CHAT_TOKEN_777,
    # while FTS5 memory_search MUST recall SHARED_GOLDEN_FACT_99!
    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{room_b}/messages", "tok-alice", %{
        "text" => "Please RECALL_FACT"
      })

    room_b_msgs =
      wait_until(fn ->
        {200, _, %{"messages" => msgs}} =
          http_req(:get, "#{base_url}/v0/channels/#{room_b}/messages", "tok-alice")

        if Enum.any?(msgs, &(&1["body"]["text"] == "recalled SHARED_GOLDEN_FACT_99")),
          do: {:ok, msgs},
          else: false
      end)

    assert Enum.any?(room_b_msgs, &(&1["body"]["text"] == "recalled SHARED_GOLDEN_FACT_99"))

    assert_receive {:llm_seen, sys_b, msgs_b}, 1_000
    assert String.contains?(sys_b, "## Active Channel: ##{room_b}")
    serialized_b = Jason.encode!(msgs_b)
    refute String.contains?(serialized_b, "ALPHA_PRIVATE_CHAT_TOKEN_777")
  end

  test "multi-human WebSocket fan-out, live streaming, tool badges, and approval RBAC", %{
    base_url: base_url,
    ws_url: ws_url
  } do
    bot = uniq("ws-bot")

    bot_id =
      create_bot(bot, "analyst", %{
        "require_approval" => ["code.eval"]
      })

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn input, emit_delta ->
      last = List.last(input["messages"] || []) || %{}

      if last["role"] == "tool" do
        emit_delta.("computed ")
        emit_delta.("42!")

        {:ok,
         %{
           text: "computed 42!",
           model: "ws-mock",
           input_tokens: 25,
           output_tokens: 10,
           tool_calls: [],
           finish_reason: "stop"
         }}
      else
        {:ok,
         %{
           text: "",
           model: "ws-mock",
           input_tokens: 20,
           output_tokens: 12,
           tool_calls: [
             %{
               "id" => "call_eval_1",
               "type" => "function",
               "function" => %{
                 "name" => "eval_code",
                 "arguments" => Jason.encode!(%{"runtime" => "js", "code" => "return 6 * 7;"})
               }
             }
           ],
           finish_reason: "tool_calls"
         }}
      end
    end)

    ch_name = uniq("ws-room")

    {201, _, %{"ok" => true, "channel" => ch}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => ch_name,
        "agents" => [bot]
      })

    {:ok, ws_alice} = WsClient.connect(ws_url, "tok-alice")
    {:ok, ws_bob} = WsClient.connect(ws_url, "tok-bob")

    on_exit(fn ->
      WsClient.close(ws_alice)
      WsClient.close(ws_bob)
    end)

    {:ok, %{"ok" => true}} =
      WsClient.request(ws_alice, %{
        "type" => "subscribe_channel",
        "channel_id" => ch["channel_id"],
        "since_seq" => 0
      })

    {:ok, %{"ok" => true}} =
      WsClient.request(ws_bob, %{
        "type" => "subscribe_channel",
        "channel_id" => ch["channel_id"],
        "since_seq" => 0
      })

    # Bob posts via WebSocket -> triggers gated code.eval -> BOTH Alice & Bob receive approval.requested!
    {:ok, %{"ok" => true}} =
      WsClient.request(ws_bob, %{
        "type" => "channel.post",
        "channel_id" => ch["channel_id"],
        "text" => "compute 6 * 7"
      })

    recv_until = fn client, pred, timeout_ms ->
      deadline = System.monotonic_time(:millisecond) + timeout_ms

      Enum.reduce_while(1..50, [], fn _, acc ->
        rem_ms = max(1, deadline - System.monotonic_time(:millisecond))

        case WsClient.recv_frame(client, rem_ms) do
          {:ok, frame} ->
            next = [frame | acc]

            if pred.(frame) do
              {:halt, {:ok, frame, Enum.reverse(next)}}
            else
              {:cont, next}
            end

          {:error, reason} ->
            {:halt, {:error, reason, Enum.reverse(acc)}}
        end
      end)
    end

    {:ok, alice_ap, _} =
      recv_until.(ws_alice, &(&1["kind"] == "channel.approval.requested"), 4_000)

    {:ok, bob_ap, _} =
      recv_until.(ws_bob, &(&1["kind"] == "channel.approval.requested"), 4_000)

    eff_id = alice_ap["payload"]["effect_id"]
    assert eff_id == bob_ap["payload"]["effect_id"]

    # Bob (user:bob) gets 403 trying to approve!
    {403, _, %{"ok" => false, "error" => "operator_principal_required"}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/approvals/#{eff_id}", "tok-bob", %{
        "decision" => "allow_once"
      })

    # Alice (operator:alice) approves -> tool runs -> live stream deltas + final message broadcast to BOTH!
    {200, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/approvals/#{eff_id}", "tok-alice", %{
        "decision" => "allow_once"
      })

    {:ok, alice_final, alice_frames} =
      recv_until.(
        ws_alice,
        &(&1["kind"] == "channel.message" and &1["body"]["text"] == "computed 42!"),
        4_000
      )

    {:ok, bob_final, bob_frames} =
      recv_until.(
        ws_bob,
        &(&1["kind"] == "channel.message" and &1["body"]["text"] == "computed 42!"),
        4_000
      )

    assert alice_final["sender_name"] == bot
    assert bob_final["sender_name"] == bot
    assert Enum.any?(alice_frames, &(&1["kind"] == "channel.stream.delta"))
    assert Enum.any?(bob_frames, &(&1["kind"] == "channel.stream.delta"))
    assert Enum.any?(bob_frames, &(&1["kind"] == "channel.approval.resolved"))
  end

  test "non-member agent is denied posting to a channel it does not belong to", %{
    base_url: base_url
  } do
    outsider = uniq("outsider")
    outsider_id = create_bot(outsider, "analyst")
    secret_ch = uniq("members-only")

    {201, _, %{"ok" => true, "channel" => ch}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => secret_ch,
        "visibility" => "private"
      })

    assert {:error, :not_a_member} =
             OxRuntime.Channels.post_agent_message(ch["channel_id"], outsider_id, "intrusion")

    # Also verify via CapabilityProxy send_message path
    {:ok, agent_meta} = OxRuntime.Store.get_agent(outsider_id)
    test_pid = self()

    OxRuntime.CapabilityProxy.execute_effects(
      agent_meta,
      [
        %{
          "effect_id" => "eff_intrude",
          "kind" => "send_message",
          "input" => %{
            "to" => "channel:#{ch["channel_id"]}",
            "kind" => "chat.message",
            "body" => %{"text" => "sneaky"}
          }
        }
      ],
      fn kind, payload -> send(test_pid, {:emitted, kind, payload}) end
    )

    assert_receive {:emitted, "capability.denied",
                    %{"kind" => "send_message", "reason" => reason}},
                   1_000

    assert String.contains?(reason, "not_a_member")

    {200, _, %{"messages" => msgs}} =
      http_req(:get, "#{base_url}/v0/channels/#{secret_ch}/messages", "tok-alice")

    assert msgs == []
  end

  test "UDS transport channel parity", %{} do
    sock_path = Application.fetch_env!(:ox_runtime, :socket_path)
    {:ok, sock} = UdsClient.connect(sock_path)
    on_exit(fn -> UdsClient.close(sock) end)

    ch_name = uniq("uds-room")

    {:ok, %{"ok" => true, "channel" => ch}} =
      UdsClient.request(sock, %{
        "type" => "channel.create",
        "from" => "operator:uds",
        "name" => ch_name,
        "topic" => "UDS parity test"
      })

    {:ok, %{"ok" => true, "channels" => list}} =
      UdsClient.request(sock, %{"type" => "channel.list", "from" => "operator:uds"})

    assert Enum.any?(list, &(&1["channel_id"] == ch["channel_id"]))

    {:ok, %{"ok" => true, "message" => posted}} =
      UdsClient.request(sock, %{
        "type" => "channel.post",
        "from" => "operator:uds",
        "channel_id" => ch["channel_id"],
        "text" => "hello from UDS"
      })

    assert posted["body"]["text"] == "hello from UDS"
  end

  test "built-in Web UI, Landing Dashboard (/v0/dashboard) RBAC, and operator-only Admin Metrics (/v0/admin/metrics)",
       %{base_url: base_url} do
    # 1. GET / and GET /ui serve hardened HTML without auth and with zero innerHTML usage
    {200, headers, html} = http_req(:get, "#{base_url}/", nil)
    assert String.contains?(headers["content-type"], "text/html")
    assert headers["x-frame-options"] == "DENY"
    assert String.contains?(headers["content-security-policy"], "frame-ancestors 'none'")
    assert String.contains?(html, "Workspace Overview")
    assert String.contains?(html, "Admin &amp; Runtime Metrics")
    refute String.contains?(html, "innerHTML")

    {200, _, html_ui} = http_req(:get, "#{base_url}/ui", nil)
    assert html_ui == html

    # 2. Dashboard and admin metrics require authentication
    {401, _, _} = http_req(:get, "#{base_url}/v0/dashboard", nil)
    {401, _, _} = http_req(:get, "#{base_url}/v0/admin/metrics", nil)

    # 3. Create a bot in BOTH a public channel and a private channel (Bob not invited to private),
    #    record an LLM turn + a capability denial + a pending approval so metrics have real data!
    bot = uniq("dash-bot")
    bot_id = create_bot(bot, "analyst", %{"require_approval" => ["code.eval"]})

    pub_ch = uniq("dash-pub")
    priv_ch = uniq("dash-priv")

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn _input, emit_delta ->
      emit_delta.("dashboard metric reply")

      {:ok,
       %{
         text: "dashboard metric reply",
         model: "gemini-2.5-flash",
         input_tokens: 120,
         output_tokens: 45,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    {201, _, %{"ok" => true, "channel" => pub_data}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => pub_ch,
        "visibility" => "public",
        "agents" => [bot]
      })

    {201, _, %{"ok" => true, "channel" => priv_data}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => priv_ch,
        "visibility" => "private",
        "agents" => [bot]
      })

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{pub_ch}/messages", "tok-alice", %{
        "text" => "generate metrics"
      })

    wait_until(fn ->
      {200, _, %{"messages" => msgs}} =
        http_req(:get, "#{base_url}/v0/channels/#{pub_ch}/messages", "tok-alice")

      Enum.any?(msgs, &(&1["sender_name"] == bot))
    end)

    # 4. Dashboard for user:bob MUST NOT leak priv_ch either in top-level channels OR on bot's channels list!
    {200, _, bob_dash} = http_req(:get, "#{base_url}/v0/dashboard", "tok-bob")
    assert bob_dash["ok"] == true
    assert bob_dash["is_operator"] == false
    assert bob_dash["totals"]["pending_approvals"] == 0

    bob_ch_ids = Enum.map(bob_dash["channels"], & &1["channel_id"])
    assert pub_data["channel_id"] in bob_ch_ids
    refute priv_data["channel_id"] in bob_ch_ids

    bob_bot_card = Enum.find(bob_dash["agents"], &(&1["agent_id"] == bot_id))
    assert bob_bot_card != nil
    bob_bot_ch_ids = Enum.map(bob_bot_card["channels"], & &1["channel_id"])
    assert pub_data["channel_id"] in bob_bot_ch_ids
    refute priv_data["channel_id"] in bob_bot_ch_ids

    pub_card = Enum.find(bob_dash["channels"], &(&1["channel_id"] == pub_data["channel_id"]))
    assert pub_card["last_message"]["text_preview"] == "dashboard metric reply"

    # 5. Dashboard for operator:alice sees BOTH public & private channels on the bot card
    {200, _, alice_dash} = http_req(:get, "#{base_url}/v0/dashboard", "tok-alice")
    assert alice_dash["is_operator"] == true
    alice_bot_card = Enum.find(alice_dash["agents"], &(&1["agent_id"] == bot_id))
    alice_bot_ch_ids = Enum.map(alice_bot_card["channels"], & &1["channel_id"])
    assert pub_data["channel_id"] in alice_bot_ch_ids
    assert priv_data["channel_id"] in alice_bot_ch_ids

    # 6. Admin metrics STRICTLY forbidden for user:bob (403)
    {403, _, %{"ok" => false, "error" => "operator_principal_required"}} =
      http_req(:get, "#{base_url}/v0/admin/metrics", "tok-bob")

    # 7. Admin metrics for operator:alice returns live SQLite + BEAM telemetry!
    {200, _, metrics} = http_req(:get, "#{base_url}/v0/admin/metrics", "tok-alice")
    assert metrics["ok"] == true
    assert metrics["llm_usage"]["totals"]["calls"] >= 1
    assert metrics["llm_usage"]["totals"]["input_tokens"] >= 120
    assert metrics["llm_usage"]["totals"]["output_tokens"] >= 45
    assert is_list(metrics["llm_usage"]["by_provider_model"])

    assert Enum.any?(
             metrics["llm_usage"]["by_provider_model"],
             &(&1["model"] == "gemini-2.5-flash")
           )

    # WASM step fuel_used rows must NOT pollute LLM call counts or create fake "unknown" model rows!
    refute Enum.any?(metrics["llm_usage"]["by_provider_model"], &(&1["model"] == "unknown"))

    agent_metric = Enum.find(metrics["llm_usage"]["by_agent"], &(&1["agent_id"] == bot_id))
    assert agent_metric != nil
    assert agent_metric["llm_calls"] == 1
    assert agent_metric["channels_count"] == 2

    assert metrics["runtime"]["beam_processes"] > 0
    assert metrics["runtime"]["beam_memory_bytes"]["total"] > 0
    assert is_integer(metrics["runtime"]["uptime_ms"])
    assert is_list(metrics["runtime"]["registered_llm_providers"])
    assert metrics["channels"]["total"] >= 2
    assert metrics["storage"]["events_count"] > 0
  end

  test "fresh-eyes security regressions: agent endpoint RBAC, private WS revocation, observer role, spoofing block, and bearer-b64 WS auth",
       %{base_url: base_url, ws_url: ws_url, port: port} do
    bot = uniq("sec-bot")
    bot_id = create_bot(bot, "chat")
    priv_ch = uniq("sec-priv")

    Application.put_env(:ox_runtime, :channel_test_llm_fn, fn _input, emit_delta ->
      emit_delta.("ack")

      {:ok,
       %{
         text: "ack",
         model: "sec-mock",
         input_tokens: 10,
         output_tokens: 5,
         tool_calls: [],
         finish_reason: "stop"
       }}
    end)

    {201, _, %{"ok" => true, "channel" => priv}} =
      http_req(:post, "#{base_url}/v0/channels", "tok-alice", %{
        "name" => priv_ch,
        "visibility" => "private",
        "agents" => [bot]
      })

    # 1. user:bob cannot bypass private-channel RBAC via agent status/events/messages endpoints
    {403, _, %{"error" => "operator_principal_required"}} =
      http_req(:get, "#{base_url}/v0/agents/#{bot_id}", "tok-bob")

    {403, _, %{"error" => "operator_principal_required"}} =
      http_req(:get, "#{base_url}/v0/agents/#{bot_id}/events", "tok-bob")

    {403, _, %{"error" => "operator_principal_required"}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-bob", %{"text" => "hi"})

    # 2. Non-member user:bob cannot probe private channel or forge member.left via DELETE
    {403, _, _} =
      http_req(:delete, "#{base_url}/v0/channels/#{priv_ch}/members/user:bob", "tok-bob")

    # 3. Direct chat message with spoofed body.channel_id does NOT route into the private channel!
    {202, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/agents/#{bot_id}/messages", "tok-alice", %{
        "body" => %{
          "channel_id" => priv["channel_id"],
          "sender_name" => "spoof",
          "text" => "spoof attempt"
        }
      })

    Process.sleep(200)

    {200, _, %{"messages" => priv_after_spoof}} =
      http_req(:get, "#{base_url}/v0/channels/#{priv_ch}/messages", "tok-alice")

    assert priv_after_spoof == []

    # 4. Observer role can read but cannot post
    {200, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_ch}/members", "tok-alice", %{
        "member" => "user:bob",
        "role" => "observer"
      })

    {200, _, %{"ok" => true}} =
      http_req(:get, "#{base_url}/v0/channels/#{priv_ch}/messages", "tok-bob")

    {403, _, _} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_ch}/messages", "tok-bob", %{
        "text" => "observer should not post"
      })

    # 5. Revoked private-channel member immediately stops receiving live WS events!
    {:ok, ws_bob} = WsClient.connect(ws_url, "tok-bob")
    on_exit(fn -> WsClient.close(ws_bob) end)

    {:ok, %{"ok" => true}} =
      WsClient.request(ws_bob, %{
        "type" => "subscribe_channel",
        "channel_id" => priv["channel_id"],
        "since_seq" => 0
      })

    {200, _, %{"ok" => true}} =
      http_req(:delete, "#{base_url}/v0/channels/#{priv_ch}/members/user:bob", "tok-alice")

    # Bob receives the member.left revocation notice, then gets unsubscribed automatically
    {:ok, %{"kind" => "channel.member.left", "member_id" => "user:bob"}} =
      WsClient.recv_frame(ws_bob, 2_000)

    {201, _, %{"ok" => true}} =
      http_req(:post, "#{base_url}/v0/channels/#{priv_ch}/messages", "tok-alice", %{
        "text" => "top secret after kick"
      })

    assert {:error, :timeout} = WsClient.recv_frame(ws_bob, 350)

    # 6. bearer-b64.<base64url> subprotocol authenticates tokens containing '/', '+', '='
    b64_tok = "abc/def+ghi=="

    Application.put_env(:ox_runtime, :api_tokens, %{
      "tok-alice" => "operator:alice",
      "tok-bob" => "user:bob",
      b64_tok => "operator:b64"
    })

    encoded = Base.url_encode64(b64_tok, padding: false)

    {:ok, sock} =
      :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, packet: :raw, active: false], 5_000)

    key = :crypto.strong_rand_bytes(16) |> Base.encode64()

    req =
      [
        "GET /v0/ws HTTP/1.1",
        "Host: 127.0.0.1:#{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        "Sec-WebSocket-Key: #{key}",
        "Sec-WebSocket-Version: 13",
        "Sec-WebSocket-Protocol: ox-v0, bearer-b64.#{encoded}",
        "",
        ""
      ]
      |> Enum.join("\r\n")

    :ok = :gen_tcp.send(sock, req)
    {:ok, resp} = :gen_tcp.recv(sock, 0, 2_000)
    :gen_tcp.close(sock)
    assert String.starts_with?(resp, "HTTP/1.1 101")
  end
end
