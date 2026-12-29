defmodule OxRuntime.AgentServer do
  @moduledoc """
  Long-lived supervised actor process for a single agent instance.

  Owns:
  - loading/rehydrating checkpointed state from `OxRuntime.Store`
  - running `ox_init`, `ox_step`, and `ox_migrate` via `OxRuntime.Wasm.Runner`
  - atomic checkpoint-before-effect commit semantics
  - clean fault isolation (traps / fuel exhaustion never discard last good state)
  - asynchronous host-proxied `llm.invoke` with ephemeral `stream.delta` streaming
  - mid-turn `delivery: "interrupt"` cancellation of in-flight LLM tasks
  - inline `approval.requested` / `approval.decision` gating
  - idle hibernation and live artifact upgrades
  """

  use GenServer

  alias OxRuntime.{ArtifactCache, CapabilityProxy, EventBus, LlmProvider, Store}
  alias OxRuntime.Egress.{AwsClient, HttpClient}
  alias OxRuntime.Wasm.Runner

  defstruct [
    :agent_id,
    :spec,
    :status,
    :artifact_sha256,
    :artifact_version,
    :state_json,
    :seq,
    :runner,
    :idle_timer_ref,
    pending_approvals: %{},
    in_flight_tasks: %{}
  ]

  # -- Client API --

  def start_link({agent_id, mode}) do
    GenServer.start_link(__MODULE__, {agent_id, mode}, name: via_tuple(agent_id))
  end

  def via_tuple(agent_id), do: {:via, Registry, {OxRuntime.Registry, agent_id}}

  @spec deliver(String.t(), map()) :: :ok | {:error, term()}
  def deliver(agent_id, message) do
    GenServer.call(via_tuple(agent_id), {:deliver, message}, 10_000)
  end

  @spec resolve_approval(String.t(), String.t(), String.t(), String.t()) ::
          :ok | {:error, term()}
  def resolve_approval(agent_id, effect_id, decision, from) do
    GenServer.call(via_tuple(agent_id), {:resolve_approval, effect_id, decision, from}, 10_000)
  end

  @spec hibernate(String.t()) :: :ok
  def hibernate(agent_id) do
    GenServer.call(via_tuple(agent_id), :hibernate, 5_000)
  end

  @spec pause(String.t()) :: :ok
  def pause(agent_id) do
    GenServer.call(via_tuple(agent_id), :pause, 5_000)
  end

  @spec resume(String.t()) :: :ok
  def resume(agent_id) do
    GenServer.call(via_tuple(agent_id), :resume, 5_000)
  end

  @spec upgrade(String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def upgrade(agent_id, new_sha256, new_version) do
    GenServer.call(via_tuple(agent_id), {:upgrade, new_sha256, new_version}, 10_000)
  end

  @spec status(String.t()) :: map()
  def status(agent_id) do
    GenServer.call(via_tuple(agent_id), :status, 5_000)
  end

  # -- Server callbacks --

  @impl true
  def init({agent_id, {:spawn, spec, init_config}}) do
    sha256 = get_in(spec, ["artifact", "sha256"])
    version = get_in(spec, ["artifact", "version"]) || "0.1.0"
    limits = Map.get(spec, "limits", %{})

    with {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(sha256),
         {:ok, runner} <- Runner.start(bytes, sha256, limits),
         {:ok, %{state: init_state, effects: effects, fuel_used: fuel_used}} <-
           Runner.init_guest(runner, init_config) do
      now = System.system_time(:millisecond)
      state_json = Jason.encode!(init_state)

      :ok =
        Store.upsert_agent(%{
          agent_id: agent_id,
          name: Map.get(spec, "name"),
          spec: spec,
          status: "idle",
          artifact_sha256: sha256,
          artifact_version: version,
          last_seq: 0,
          created_at_ms: now,
          updated_at_ms: now
        })

      {:ok, start_event} =
        emit_event(agent_id, "lifecycle.started", %{
          "artifact_sha256" => sha256,
          "artifact_version" => version,
          "fuel_used" => fuel_used
        })

      :ok = Store.put_checkpoint(agent_id, start_event["seq"], version, state_json)

      state = %__MODULE__{
        agent_id: agent_id,
        spec: spec,
        status: "idle",
        artifact_sha256: sha256,
        artifact_version: version,
        state_json: state_json,
        seq: start_event["seq"],
        runner: runner
      }

      state = dispatch_effects(state, effects)
      {:ok, reset_idle_timer(state)}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  def init({agent_id, :rehydrate}) do
    with {:ok, agent} <- Store.get_agent(agent_id),
         {:ok, cp} <- Store.get_checkpoint(agent_id),
         {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(agent.artifact_sha256),
         {:ok, runner} <-
           Runner.start(bytes, agent.artifact_sha256, Map.get(agent.spec, "limits", %{})) do
      now = System.system_time(:millisecond)
      :ok = Store.update_agent_status(agent_id, "idle", now)

      {:ok, woken_event} =
        emit_event(agent_id, "lifecycle.woken", %{
          "from_status" => agent.status,
          "checkpoint_seq" => cp.seq,
          "artifact_version" => agent.artifact_version
        })

      state = %__MODULE__{
        agent_id: agent_id,
        spec: agent.spec,
        status: "idle",
        artifact_sha256: agent.artifact_sha256,
        artifact_version: agent.artifact_version,
        state_json: cp.state_json,
        seq: woken_event["seq"],
        runner: runner
      }

      {:ok, reset_idle_timer(state)}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl true
  def terminate(_reason, %__MODULE__{runner: runner, in_flight_tasks: tasks}) do
    Enum.each(tasks, fn {_eff_id, pid} ->
      if Process.alive?(pid), do: Process.exit(pid, :kill)
    end)

    Runner.stop(runner)
    :ok
  end

  @impl true
  def handle_call(:status, _from, state) do
    info = %{
      agent_id: state.agent_id,
      status: state.status,
      artifact_sha256: state.artifact_sha256,
      artifact_version: state.artifact_version,
      seq: state.seq,
      state: Jason.decode!(state.state_json),
      pending_approvals: Map.keys(state.pending_approvals),
      in_flight_effects: Map.keys(state.in_flight_tasks)
    }

    {:reply, info, state}
  end

  def handle_call(:pause, _from, state) do
    now = System.system_time(:millisecond)
    :ok = Store.update_agent_status(state.agent_id, "paused", now)
    {:ok, ev} = emit_event(state.agent_id, "lifecycle.paused", %{})
    {:reply, :ok, cancel_idle_timer(%{state | status: "paused", seq: ev["seq"]})}
  end

  def handle_call(:resume, _from, state) do
    now = System.system_time(:millisecond)
    :ok = Store.update_agent_status(state.agent_id, "idle", now)
    {:ok, ev} = emit_event(state.agent_id, "lifecycle.resumed", %{})
    {:reply, :ok, reset_idle_timer(%{state | status: "idle", seq: ev["seq"]})}
  end

  def handle_call(:hibernate, _from, state) do
    now = System.system_time(:millisecond)
    :ok = Store.put_checkpoint(state.agent_id, state.seq, state.artifact_version, state.state_json)
    :ok = Store.update_agent_status(state.agent_id, "hibernated", now)
    {:ok, _} = emit_event(state.agent_id, "lifecycle.hibernated", %{"checkpoint_seq" => state.seq})
    Registry.unregister(OxRuntime.Registry, state.agent_id)
    {:stop, :normal, :ok, cancel_idle_timer(state)}
  end

  def handle_call({:upgrade, new_sha256, new_version}, _from, state) do
    limits = Map.get(state.spec, "limits", %{})

    with {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(new_sha256),
         {:ok, new_runner} <- Runner.start(bytes, new_sha256, limits),
         {:ok, %{state: migrated_state, fuel_used: fuel_used}} <-
           Runner.migrate(new_runner, state.artifact_version, state.state_json) do
      new_state_json = Jason.encode!(migrated_state)
      now = System.system_time(:millisecond)

      new_spec =
        state.spec
        |> put_in(["artifact", "sha256"], new_sha256)
        |> put_in(["artifact", "version"], new_version)

      {:ok, ev} =
        emit_event(state.agent_id, "lifecycle.upgraded", %{
          "from_version" => state.artifact_version,
          "to_version" => new_version,
          "from_sha256" => state.artifact_sha256,
          "to_sha256" => new_sha256,
          "fuel_used" => fuel_used
        })

      :ok = Store.put_checkpoint(state.agent_id, ev["seq"], new_version, new_state_json)
      :ok = Store.update_agent_artifact(state.agent_id, new_sha256, new_version, now)
      Runner.stop(state.runner)

      next_state = %{
        state
        | spec: new_spec,
          artifact_sha256: new_sha256,
          artifact_version: new_version,
          state_json: new_state_json,
          seq: ev["seq"],
          runner: new_runner
      }

      {:reply, :ok, reset_idle_timer(next_state)}
    else
      {:error, reason} ->
        {:ok, ev} =
          emit_event(state.agent_id, "lifecycle.upgrade_failed", %{
            "target_version" => new_version,
            "reason" => inspect(reason)
          })

        {:reply, {:error, reason}, %{state | seq: ev["seq"]}}
    end
  end

  def handle_call({:resolve_approval, effect_id, decision, from}, _from, state) do
    case Map.pop(state.pending_approvals, effect_id) do
      {nil, _} ->
        {:reply, {:error, :approval_not_found}, state}

      {effect, remaining} ->
        {:ok, ev} =
          emit_event(state.agent_id, "approval.resolved", %{
            "effect_id" => effect_id,
            "kind" => effect["kind"],
            "decision" => decision,
            "from" => from
          })

        state = %{state | pending_approvals: remaining, seq: ev["seq"]}

        result_body =
          if decision in ["allow_once", "allow_session"] do
            meta = %{agent_id: state.agent_id, spec: state.spec}

            CapabilityProxy.execute_approved(meta, effect, fn kind, payload ->
              {:ok, _} = emit_event(state.agent_id, kind, payload)
            end)
          else
            %{
              "effect_id" => effect_id,
              "kind" => effect["kind"],
              "status" => "denied",
              "approved" => false
            }
          end

        effect_msg = %{
          "v" => 0,
          "type" => "message",
          "id" => "msg_eff_#{effect_id}",
          "from" => "runtime",
          "to" => state.agent_id,
          "kind" => "effect.result",
          "body" => result_body,
          "ts_ms" => System.system_time(:millisecond)
        }

        case run_step(state, effect_msg) do
          {:ok, next_state} -> {:reply, :ok, reset_idle_timer(next_state)}
          {:error, reason, next_state} -> {:reply, {:error, reason}, reset_idle_timer(next_state)}
        end
    end
  end

  def handle_call({:deliver, _message}, _from, %__MODULE__{status: "paused"} = state) do
    {:reply, {:error, :agent_paused}, state}
  end

  def handle_call({:deliver, message}, _from, state) do
    state =
      if Map.get(message, "delivery") == "interrupt" and map_size(state.in_flight_tasks) > 0 do
        cancel_in_flight(state)
      else
        state
      end

    case run_step(state, message) do
      {:ok, next_state} -> {:reply, :ok, reset_idle_timer(next_state)}
      {:error, reason, next_state} -> {:reply, {:error, reason}, reset_idle_timer(next_state)}
    end
  end

  @impl true
  def handle_info({:llm_completed, effect_id, result}, state) do
    if Map.has_key?(state.in_flight_tasks, effect_id) do
      state = %{state | in_flight_tasks: Map.delete(state.in_flight_tasks, effect_id)}

      EventBus.publish(state.agent_id, %{
        "v" => 0,
        "type" => "event",
        "agent_id" => state.agent_id,
        "seq" => state.seq,
        "stream_id" => effect_id,
        "persisted" => false,
        "kind" => "stream.end",
        "payload" => %{},
        "ts_ms" => System.system_time(:millisecond)
      })

      body =
        case result do
          {:ok, completion} ->
            {:ok, _} =
              emit_event(state.agent_id, "usage.recorded", %{
                "effect_id" => effect_id,
                "model" => completion.model,
                "input_tokens" => completion.input_tokens,
                "output_tokens" => completion.output_tokens
              })

            %{
              "effect_id" => effect_id,
              "kind" => "llm.invoke",
              "status" => "ok",
              "text" => completion.text,
              "model" => completion.model
            }

          {:error, reason} ->
            %{
              "effect_id" => effect_id,
              "kind" => "llm.invoke",
              "status" => "error",
              "error" => inspect(reason)
            }
        end

      effect_msg = %{
        "v" => 0,
        "type" => "message",
        "id" => "msg_eff_#{effect_id}",
        "from" => "runtime",
        "to" => state.agent_id,
        "kind" => "effect.result",
        "body" => body,
        "ts_ms" => System.system_time(:millisecond)
      }

      case run_step(state, effect_msg) do
        {:ok, next_state} -> {:noreply, reset_idle_timer(next_state)}
        {:error, _reason, next_state} -> {:noreply, reset_idle_timer(next_state)}
      end
    else
      # Already cancelled via interrupt; ignore stale completion.
      {:noreply, state}
    end
  end

  def handle_info({:egress_completed, effect_id, kind, result}, state) do
    if Map.has_key?(state.in_flight_tasks, effect_id) do
      state = %{state | in_flight_tasks: Map.delete(state.in_flight_tasks, effect_id)}

      body =
        case result do
          {:ok, res} ->
            {:ok, _} =
              emit_event(state.agent_id, "effect.completed", %{
                "effect_id" => effect_id,
                "kind" => kind,
                "http_status" => res["http_status"]
              })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)

          {:error, err} ->
            event_kind = if err["status"] == "denied", do: "capability.denied", else: "effect.completed"

            {:ok, _} =
              emit_event(state.agent_id, event_kind, %{
                "effect_id" => effect_id,
                "kind" => kind,
                "status" => err["status"],
                "reason" => err["reason"]
              })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
        end

      effect_msg = %{
        "v" => 0,
        "type" => "message",
        "id" => "msg_eff_#{effect_id}",
        "from" => "runtime",
        "to" => state.agent_id,
        "kind" => "effect.result",
        "body" => body,
        "ts_ms" => System.system_time(:millisecond)
      }

      case run_step(state, effect_msg) do
        {:ok, next_state} -> {:noreply, reset_idle_timer(next_state)}
        {:error, _reason, next_state} -> {:noreply, reset_idle_timer(next_state)}
      end
    else
      {:noreply, state}
    end
  end

  def handle_info(:idle_hibernate, state) do
    if map_size(state.in_flight_tasks) > 0 or map_size(state.pending_approvals) > 0 do
      {:noreply, state}
    else
      now = System.system_time(:millisecond)
      :ok = Store.put_checkpoint(state.agent_id, state.seq, state.artifact_version, state.state_json)
      :ok = Store.update_agent_status(state.agent_id, "hibernated", now)
      {:ok, _} = emit_event(state.agent_id, "lifecycle.hibernated", %{"checkpoint_seq" => state.seq})
      {:stop, :normal, state}
    end
  end

  # -- Helpers --

  defp run_step(state, message) do
    {:ok, in_ev} =
      emit_event(state.agent_id, "message.received", %{
        "from" => Map.get(message, "from"),
        "kind" => Map.get(message, "kind"),
        "body" => Map.get(message, "body")
      })

    case Runner.step(state.runner, state.state_json, message) do
      {:ok, %{state: next_guest_state, effects: effects, fuel_used: fuel_used}} ->
        next_state_json = Jason.encode!(next_guest_state)

        # Commit checkpoint BEFORE dispatching side effects (no phantom actions on crash).
        :ok =
          Store.put_checkpoint(
            state.agent_id,
            in_ev["seq"],
            state.artifact_version,
            next_state_json
          )

        {:ok, _} =
          emit_event(state.agent_id, "usage.recorded", %{
            "fuel_used" => fuel_used,
            "seq" => in_ev["seq"]
          })

        next_state = %{state | state_json: next_state_json, seq: in_ev["seq"]}
        {:ok, dispatch_effects(next_state, effects)}

      {:error, reason} ->
        # Step failed/trapped/fuel exhausted: keep previous committed checkpoint intact.
        {:ok, fault_ev} =
          emit_event(state.agent_id, "step.faulted", %{
            "reason" => inspect(reason),
            "event_seq" => in_ev["seq"]
          })

        next_runner = rebuild_runner(state)
        {:error, reason, %{state | runner: next_runner, seq: fault_ev["seq"]}}
    end
  end

  defp cancel_in_flight(state) do
    cancelled_ids = Map.keys(state.in_flight_tasks)

    Enum.each(state.in_flight_tasks, fn {eff_id, pid} ->
      if Process.alive?(pid), do: Process.exit(pid, :kill)

      {:ok, _} =
        emit_event(state.agent_id, "effect.cancelled", %{
          "effect_id" => eff_id,
          "reason" => "interrupted_by_message"
        })
    end)

    %{state | in_flight_tasks: %{}, seq: state.seq + length(cancelled_ids)}
  end

  defp emit_event(agent_id, kind, payload) do
    {:ok, event} = Store.append_event(agent_id, kind, payload)
    :ok = EventBus.publish(agent_id, event)
    {:ok, event}
  end

  defp dispatch_effects(state, effects) do
    meta = %{agent_id: state.agent_id, spec: state.spec}

    deferred =
      CapabilityProxy.execute_effects(meta, effects, fn kind, payload ->
        {:ok, _} = emit_event(state.agent_id, kind, payload)
      end)

    Enum.reduce(deferred, state, fn
      {:approval_required, eff}, acc ->
        %{acc | pending_approvals: Map.put(acc.pending_approvals, eff["effect_id"], eff)}

      {:llm_invoke, eff}, acc ->
        start_llm_task(acc, eff)

      {:http_request, eff}, acc ->
        start_egress_task(acc, eff, "http.request", fn input, grant ->
          HttpClient.execute(input, grant)
        end)

      {:aws_request, eff}, acc ->
        start_egress_task(acc, eff, "aws.request", fn input, grant ->
          AwsClient.execute(input, grant)
        end)
    end)
  end

  defp start_egress_task(state, effect, kind, exec_fn) do
    parent = self()
    agent_id = state.agent_id
    effect_id = effect["effect_id"]
    input = effect["input"]
    grant = get_in(state.spec, ["capabilities", kind]) || %{}

    {:ok, _} =
      emit_event(agent_id, "effect.started", %{"effect_id" => effect_id, "kind" => kind})

    {:ok, pid} =
      Task.start(fn ->
        result = exec_fn.(input, grant)
        send(parent, {:egress_completed, effect_id, kind, result})
      end)

    %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, pid)}
  end

  defp start_llm_task(state, effect) do
    parent = self()
    agent_id = state.agent_id
    effect_id = effect["effect_id"]
    input = effect["input"]
    provider = LlmProvider.provider()
    current_seq = state.seq

    {:ok, _} =
      emit_event(agent_id, "effect.started", %{"effect_id" => effect_id, "kind" => "llm.invoke"})

    {:ok, pid} =
      Task.start(fn ->
        emit_delta = fn delta ->
          EventBus.publish(agent_id, %{
            "v" => 0,
            "type" => "event",
            "agent_id" => agent_id,
            "seq" => current_seq,
            "stream_id" => effect_id,
            "persisted" => false,
            "kind" => "stream.delta",
            "payload" => %{"delta" => delta},
            "ts_ms" => System.system_time(:millisecond)
          })
        end

        result = provider.stream_complete(input, emit_delta, [])
        send(parent, {:llm_completed, effect_id, result})
      end)

    %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, pid)}
  end

  defp rebuild_runner(state) do
    Runner.stop(state.runner)
    limits = Map.get(state.spec, "limits", %{})

    case ArtifactCache.get_bytes(state.artifact_sha256) do
      {:ok, %{bytes: bytes}} ->
        case Runner.start(bytes, state.artifact_sha256, limits) do
          {:ok, fresh} -> fresh
          _ -> nil
        end

      _ ->
        nil
    end
  end

  defp cancel_idle_timer(%__MODULE__{idle_timer_ref: nil} = state), do: state

  defp cancel_idle_timer(%__MODULE__{idle_timer_ref: ref} = state) do
    Process.cancel_timer(ref)
    %{state | idle_timer_ref: nil}
  end

  defp reset_idle_timer(%__MODULE__{} = state) do
    state = cancel_idle_timer(state)

    if map_size(state.in_flight_tasks) > 0 or map_size(state.pending_approvals) > 0 do
      state
    else
      case get_in(state.spec, ["limits", "idle_hibernate_ms"]) do
        ms when is_integer(ms) and ms > 0 ->
          ref = Process.send_after(self(), :idle_hibernate, ms)
          %{state | idle_timer_ref: ref}

        _ ->
          state
      end
    end
  end
end
