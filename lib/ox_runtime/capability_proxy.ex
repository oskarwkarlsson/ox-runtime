defmodule OxRuntime.CapabilityProxy do
  @moduledoc """
  Deny-by-default capability validator and effect executor.

  WASM guests never perform I/O directly. Every effect returned from `step/2`
  passes through `execute_effects/3`, which enforces manifest grants, approval
  gates, and child attenuation rules before acting on the host.

  Returns deferred host actions (`{:approval_required, effect}`,
  `{:llm_invoke, effect}`, `{:http_request, effect}`, `{:aws_request, effect}`)
  for `AgentServer` to supervise asynchronously.
  """

  alias OxRuntime.{EventBus, ID, Store, TimerWheel}
  alias OxRuntime.Egress.{AwsClient, HttpClient}

  @type deferred_action ::
          {:approval_required, map()}
          | {:llm_invoke, map()}
          | {:http_request, map()}
          | {:aws_request, map()}

  @spec execute_effects(map(), [map()], (String.t(), map() -> any())) :: [deferred_action()]
  def execute_effects(agent_meta, effects, emit_event_fn) when is_list(effects) do
    Enum.flat_map(effects, &execute_one(agent_meta, &1, emit_event_fn))
  end

  @spec execute_approved(map(), map(), (String.t(), map() -> any())) :: map()
  def execute_approved(agent_meta, effect, emit_event_fn) do
    agent_id = agent_meta.agent_id
    caps = Map.get(agent_meta.spec, "capabilities", %{})
    kind = Map.get(effect, "kind", "")
    effect_id = Map.get(effect, "effect_id") || ID.generate("eff")
    input = Map.get(effect, "input", %{})

    case kind do
      "http.request" ->
        grant = Map.get(caps, "http.request", %{})

        case HttpClient.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "http_status" => res["http_status"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      "aws.request" ->
        grant = Map.get(caps, "aws.request", %{})

        case AwsClient.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "http_status" => res["http_status"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      _ ->
        run_effect(agent_id, caps, effect_id, kind, input, emit_event_fn)
        %{"effect_id" => effect_id, "kind" => kind, "status" => "completed", "approved" => true}
    end
  end

  @spec attenuate_ok?(map(), map()) :: boolean()
  def attenuate_ok?(parent_caps, child_caps) when is_map(parent_caps) and is_map(child_caps) do
    Enum.all?(child_caps, fn {cap_key, _child_grant} ->
      Map.has_key?(parent_caps, cap_key)
    end)
  end

  defp execute_one(agent_meta, effect, emit_event_fn) do
    agent_id = agent_meta.agent_id
    caps = Map.get(agent_meta.spec, "capabilities", %{})
    approval_required = Map.get(caps, "approval.required_for", [])
    kind = Map.get(effect, "kind", "")
    effect_id = Map.get(effect, "effect_id") || ID.generate("eff")
    input = Map.get(effect, "input", %{})
    normalized = %{"effect_id" => effect_id, "kind" => kind, "input" => input}

    cond do
      not granted?(caps, kind) ->
        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => kind,
          "reason" => "capability not granted in agent manifest"
        })

        []

      kind in approval_required ->
        emit_event_fn.("approval.requested", normalized)
        [{:approval_required, normalized}]

      kind == "llm.invoke" ->
        [{:llm_invoke, normalized}]

      kind == "http.request" ->
        [{:http_request, normalized}]

      kind == "aws.request" ->
        [{:aws_request, normalized}]

      true ->
        run_effect(agent_id, caps, effect_id, kind, input, emit_event_fn)
        []
    end
  end

  defp granted?(caps, "send_message"), do: Map.has_key?(caps, "actor.send")
  defp granted?(caps, "timer.schedule"), do: Map.has_key?(caps, "timer.schedule")
  defp granted?(caps, "timer.cancel"), do: Map.has_key?(caps, "timer.schedule")
  defp granted?(caps, "kv.get"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "kv.put"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "kv.delete"), do: Map.has_key?(caps, "kv")
  defp granted?(_caps, "emit_event"), do: true
  defp granted?(caps, "http.request"), do: Map.has_key?(caps, "http.request")
  defp granted?(caps, "aws.request"), do: Map.has_key?(caps, "aws.request")
  defp granted?(caps, "actor.spawn"), do: Map.has_key?(caps, "actor.spawn")
  defp granted?(caps, "llm.invoke"), do: Map.has_key?(caps, "llm.invoke")
  defp granted?(_caps, _other), do: false

  defp run_effect(agent_id, caps, effect_id, "send_message", input, emit_event_fn) do
    to = Map.get(input, "to", "")
    allow = get_in(caps, ["actor.send", "allow"]) || []

    if target_allowed?(to, allow) do
      msg = %{
        "v" => 0,
        "type" => "message",
        "id" => ID.generate("msg"),
        "from" => agent_id,
        "to" => to,
        "kind" => Map.get(input, "kind", "actor.message"),
        "reply_to" => Map.get(input, "reply_to"),
        "body" => Map.get(input, "body", %{}),
        "ts_ms" => System.system_time(:millisecond)
      }

      emit_event_fn.(msg["kind"], %{
        "effect_id" => effect_id,
        "from" => agent_id,
        "to" => to,
        "body" => msg["body"]
      })

      if String.starts_with?(to, "agt_") do
        Task.start(fn -> _ = OxRuntime.send_message(to, msg) end)
      else
        EventBus.deliver_to_address(to, msg)
      end
    else
      emit_event_fn.("capability.denied", %{
        "effect_id" => effect_id,
        "kind" => "send_message",
        "reason" => "recipient #{to} not allowed"
      })
    end
  end

  defp run_effect(agent_id, _caps, effect_id, "timer.schedule", input, emit_event_fn) do
    timer_id = Map.get(input, "timer_id") || ID.generate("tmr")
    delay_ms = Map.get(input, "delay_ms", 0)
    payload = Map.get(input, "payload", %{})

    :ok = TimerWheel.schedule(timer_id, agent_id, delay_ms, payload)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "timer.schedule",
      "timer_id" => timer_id,
      "delay_ms" => delay_ms
    })
  end

  defp run_effect(_agent_id, _caps, effect_id, "timer.cancel", input, emit_event_fn) do
    timer_id = Map.fetch!(input, "timer_id")
    :ok = TimerWheel.cancel(timer_id)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "timer.cancel",
      "timer_id" => timer_id
    })
  end

  defp run_effect(agent_id, caps, effect_id, "kv.put", input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_id
    key = Map.fetch!(input, "key")
    val = Jason.encode!(Map.get(input, "value"))
    :ok = Store.kv_put(ns, key, val)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "kv.put",
      "key" => key
    })
  end

  defp run_effect(agent_id, caps, effect_id, "kv.delete", input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_id
    key = Map.fetch!(input, "key")
    :ok = Store.kv_delete(ns, key)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "kv.delete",
      "key" => key
    })
  end

  defp run_effect(_agent_id, _caps, _effect_id, "emit_event", input, emit_event_fn) do
    kind = Map.get(input, "kind", "app.event")
    payload = Map.get(input, "payload", %{})
    emit_event_fn.(kind, payload)
  end

  defp run_effect(_agent_id, caps, effect_id, "actor.spawn", input, emit_event_fn) do
    child_caps = Map.get(input, "capabilities", %{})

    if attenuate_ok?(caps, child_caps) do
      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "actor.spawn",
        "status" => "allowed_not_implemented_in_v0"
      })
    else
      emit_event_fn.("capability.denied", %{
        "effect_id" => effect_id,
        "kind" => "actor.spawn",
        "reason" => "child capabilities exceed parent grants"
      })
    end
  end

  defp run_effect(_agent_id, _caps, effect_id, kind, _input, emit_event_fn) do
    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => kind,
      "status" => "executed"
    })
  end

  defp target_allowed?(target, allow_list) do
    Enum.any?(allow_list, fn
      "*" ->
        true

      pattern ->
        if String.ends_with?(pattern, "*") do
          prefix = String.trim_trailing(pattern, "*")
          String.starts_with?(target, prefix)
        else
          target == pattern
        end
    end)
  end
end
