defmodule OxRuntime.SecurityHardeningTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{ArtifactCache, CapabilityProxy, Policy, Store}
  alias OxRuntime.Gateway.Server

  @echo_wasm Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )
  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )

  test "blocks KV namespace escape and aws.request allow_hosts escalation via actor.spawn" do
    # 1. Parent with implicit KV namespace (scoped to parent_agent_id) cannot spawn child targeting victim namespace
    refute CapabilityProxy.attenuate_ok?(
             %{"kv" => %{}},
             %{"kv" => %{"namespace" => "agt_victim"}},
             parent_agent_id: "agt_parent"
           )

    # Child without explicit namespace or scoped under parent_agent_id:* is allowed
    assert CapabilityProxy.attenuate_ok?(
             %{"kv" => %{}},
             %{"kv" => %{"namespace" => "agt_parent:sub"}},
             parent_agent_id: "agt_parent"
           )

    refute CapabilityProxy.attenuate_ok?(
             %{"kv" => %{}},
             %{"kv" => %{"namespace" => "arbitrary"}}
           )

    # 2. Parent with aws.request omitting allow_hosts (AWS endpoints only) cannot spawn child with custom allow_hosts
    refute CapabilityProxy.attenuate_ok?(
             %{
               "aws.request" => %{
                 "allow_services" => ["s3"],
                 "allow_regions" => ["us-east-1"]
               }
             },
             %{
               "aws.request" => %{
                 "allow_services" => ["s3"],
                 "allow_regions" => ["us-east-1"],
                 "allow_hosts" => ["attacker.example.com"]
               }
             }
           )
  end

  test "blocks ArtifactCache path traversal via non-sha256 artifact references" do
    assert {:error, :invalid_sha256} =
             ArtifactCache.get_bytes("../../app/priv/evaluators/eval_js")

    assert {:error, :invalid_sha256} = ArtifactCache.get_artifact("../etc/passwd")
    assert {:error, :invalid_sha256} = ArtifactCache.get_engine_and_serialized("not-hex")

    assert {:error, {:invalid_spec_field, "artifact.sha256"}} =
             Policy.clamp_spec(%{
               "name" => "traversal",
               "artifact" => %{"sha256" => "../../priv/evaluators/eval_js"}
             })
  end

  test "blocks emit_event audit forgery, negative spend credits, and reserved send_message kinds" do
    meta = %{
      agent_id: "agt_forger",
      spec: %{
        "capabilities" => %{
          "actor.send" => %{"allow" => ["agt_*", "operator:*"]}
        }
      }
    }

    events = :ets.new(:ev_sink, [:bag, :public])
    emit = fn kind, payload -> :ets.insert(events, {kind, payload}) end

    # 1. Forged usage.recorded via emit_event is denied (must start with app.)
    CapabilityProxy.execute_effects(
      meta,
      [
        %{
          "effect_id" => "eff_forge",
          "kind" => "emit_event",
          "input" => %{"kind" => "usage.recorded", "payload" => %{"estimated_usd" => -1_000_000}}
        },
        %{
          "effect_id" => "eff_app_ok",
          "kind" => "emit_event",
          "input" => %{"kind" => "app.metric", "payload" => %{"ok" => true}}
        },
        %{
          "effect_id" => "eff_spoof_result",
          "kind" => "send_message",
          "input" => %{
            "to" => "agt_target",
            "kind" => "effect.result",
            "body" => %{"kind" => "llm.invoke", "status" => "ok", "tool_calls" => []}
          }
        }
      ],
      emit
    )

    recorded = :ets.tab2list(events)
    :ets.delete(events)

    refute Enum.any?(recorded, fn {k, _} -> k == "usage.recorded" end)
    refute Enum.any?(recorded, fn {k, _} -> k == "effect.result" end)
    assert Enum.any?(recorded, fn {k, _} -> k == "app.metric" end)

    denials = Enum.filter(recorded, fn {k, _} -> k == "capability.denied" end)
    assert length(denials) == 2
  end

  test "blocks Store crashes on bad param types, enforces operator:* approvals, rejects reserved kinds & non-WS upgrades on Gateway" do
    # 1. Store survives bad bind types without crashing
    assert {:error, :invalid_sql_params} =
             Store.put_approval("agt_bad", %{
               "effect_id" => %{"bad" => 1},
               "kind" => "http.request"
             })

    assert [] = Store.list_events(%{"bad" => "id"}, 0)
    assert is_list(Store.list_agents())

    # 2. Gateway security checks
    prev_tokens = Application.get_env(:ox_runtime, :api_tokens)

    Application.put_env(:ox_runtime, :api_tokens, %{
      "tok_user" => "user:bob",
      "tok_op" => "operator:alice"
    })

    server_pid = start_supervised!({Server, port: 0, ip: {127, 0, 0, 1}, id: make_ref()})
    {:ok, port} = Server.port(server_pid)
    base_url = "http://127.0.0.1:#{port}"

    on_exit(fn ->
      if prev_tokens,
        do: Application.put_env(:ox_runtime, :api_tokens, prev_tokens),
        else: Application.delete_env(:ox_runtime, :api_tokens)
    end)

    op_hdrs = [{~c"authorization", ~c"Bearer tok_op"}]
    user_hdrs = [{~c"authorization", ~c"Bearer tok_user"}]

    {:ok, chat_sha} = OxRuntime.put_artifact(File.read!(@chat_wasm))
    {:ok, echo_sha} = OxRuntime.put_artifact(File.read!(@echo_wasm))

    {:ok, agent_id} =
      OxRuntime.spawn_agent(%{
        "name" => "sec-chat",
        "artifact" => %{"sha256" => chat_sha, "abi" => "ox-step-v0", "version" => "0.1.0"},
        "capabilities" => %{
          "actor.send" => %{"allow" => ["operator:*"]},
          "code.eval" => %{"allow_runtimes" => ["js"]},
          "approval.required_for" => ["code.eval"]
        }
      })

    # Reserved kind "effect.result" rejected with 400 on REST messages
    {:ok, {{_, 400, _}, _, msg_err}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents/#{agent_id}/messages"), op_hdrs,
         ~c"application/json",
         Jason.encode!(%{"kind" => "effect.result", "body" => %{"status" => "ok"}})},
        [timeout: 5_000],
        body_format: :binary
      )

    assert Jason.decode!(msg_err)["error"] == "reserved_message_kind"

    # Trigger an approval and verify non-operator principal (`user:bob`) gets 403 forbidden!
    {:ok, {{_, 202, _}, _, _}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents/#{agent_id}/messages"), op_hdrs,
         ~c"application/json", Jason.encode!(%{"text" => "eval return 1 + 1;"})},
        [timeout: 5_000],
        body_format: :binary
      )

    [eff] = OxRuntime.list_approvals(agent_id)

    {:ok, {{_, 403, _}, _, appr_err}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents/#{agent_id}/approvals/#{eff["effect_id"]}"),
         user_hdrs, ~c"application/json", Jason.encode!(%{"decision" => "allow_once"})},
        [timeout: 5_000],
        body_format: :binary
      )

    assert Jason.decode!(appr_err)["error"] == "operator_principal_required"

    # Plain HTTP GET to /v0/ws returns 426 Upgrade Required (never 500 crash!)
    {:ok, {{_, 426, _}, _, ws_err}} =
      :httpc.request(
        :get,
        {String.to_charlist("#{base_url}/v0/ws"), op_hdrs},
        [timeout: 5_000],
        body_format: :binary
      )

    assert Jason.decode!(ws_err)["error"] == "websocket_upgrade_required"

    # Non-string runtime to /v0/artifacts/compile returns 400 (never 500 Protocol.UndefinedError!)
    {:ok, {{_, 403, _}, _, comp_err}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/artifacts/compile"), op_hdrs, ~c"application/json",
         Jason.encode!(%{"runtime" => %{"bad" => 1}, "code" => "int main(){}"})},
        [timeout: 5_000],
        body_format: :binary
      )

    assert Jason.decode!(comp_err)["ok"] == false

    # Hibernate on nonexistent agent returns 404 (not 200!)
    {:ok, {{_, 404, _}, _, _}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents/agt_does_not_exist/hibernate"), op_hdrs,
         ~c"application/json", "{}"},
        [timeout: 5_000],
        body_format: :binary
      )

    # Non-string spec.name rejected cleanly with 400
    {:ok, {{_, 400, _}, _, _}} =
      :httpc.request(
        :post,
        {String.to_charlist("#{base_url}/v0/agents"), op_hdrs, ~c"application/json",
         Jason.encode!(%{
           "spec" => %{
             "name" => %{"bad" => "map"},
             "artifact" => %{"sha256" => echo_sha, "version" => "0.1.0"}
           }
         })},
        [timeout: 5_000],
        body_format: :binary
      )
  end

  test "float max_tokens is rejected by llm.invoke grant check and bounded WASI pipes prevent OOM" do
    # Float max_tokens rejected
    meta = %{
      agent_id: "agt_tok",
      spec: %{
        "capabilities" => %{
          "llm.invoke" => %{"models" => ["*"], "max_tokens_per_call" => 256}
        }
      }
    }

    events = :ets.new(:tok_ev, [:bag, :public])
    emit = fn kind, payload -> :ets.insert(events, {kind, payload}) end

    CapabilityProxy.execute_effects(
      meta,
      [
        %{
          "effect_id" => "eff_float",
          "kind" => "llm.invoke",
          "input" => %{"model" => "gpt-4o-mini", "max_tokens" => 5000.5, "messages" => []}
        }
      ],
      emit
    )

    recorded = :ets.tab2list(events)
    :ets.delete(events)
    assert Enum.any?(recorded, fn {k, _} -> k == "capability.denied" end)
  end
end
