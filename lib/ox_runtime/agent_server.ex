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

  alias OxRuntime.{
    ArtifactCache,
    CapabilityProxy,
    EventBus,
    LlmProvider,
    Packages,
    Store,
    TimerWheel
  }

  alias OxRuntime.Egress.{
    AwsClient,
    CodeEvaluator,
    DuckDB,
    FtlcCompiler,
    HttpClient,
    PluginExecutor,
    S3Client
  }

  alias OxRuntime.Wasm.Runner

  @default_max_state_bytes 2 * 1024 * 1024
  @default_max_in_flight_effects 16
  @input_usd_per_token 3.0e-6
  @output_usd_per_token 15.0e-6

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
    turn_gen: 0,
    spent_usd: 0.0,
    spawned_children: 0,
    pending_approvals: %{},
    in_flight_tasks: %{},
    pending_messages: :queue.new()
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

  @spec drain(String.t()) :: :ok
  def drain(agent_id) do
    GenServer.call(via_tuple(agent_id), :drain, 5_000)
  end

  @spec stop(String.t()) :: :ok
  def stop(agent_id) do
    GenServer.call(via_tuple(agent_id), :stop, 5_000)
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
    init({agent_id, {:spawn, spec, init_config, []}})
  end

  def init({agent_id, {:spawn, spec, init_config, opts}}) do
    sha256 = get_in(spec, ["artifact", "sha256"])
    version = get_in(spec, ["artifact", "version"]) || "0.1.0"
    limits = Map.get(spec, "limits", %{})

    with {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(sha256),
         {:ok, runner} <- Runner.start(bytes, sha256, limits) do
      case Runner.init_guest(runner, init_config) do
        {:ok, %{state: init_state, effects: effects, fuel_used: fuel_used}} ->
          state_json = Jason.encode!(init_state)

          if byte_size(state_json) > max_state_bytes(spec) do
            Runner.stop(runner)
            {:stop, :state_too_large}
          else
            now = System.system_time(:millisecond)

            case Store.insert_agent(
                   %{
                     agent_id: agent_id,
                     name: Map.get(spec, "name"),
                     spec: spec,
                     status: "idle",
                     artifact_sha256: sha256,
                     artifact_version: version,
                     last_seq: 0,
                     created_at_ms: now,
                     updated_at_ms: now
                   },
                   opts
                 ) do
              :ok ->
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

              {:error, reason} ->
                Runner.stop(runner)
                {:stop, reason}
            end
          end

        {:error, reason} ->
          Runner.stop(runner)
          {:stop, reason}
      end
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  def init({agent_id, :rehydrate}) do
    with {:ok, agent} <- Store.get_agent(agent_id),
         :ok <- ensure_not_terminated(agent.status),
         {:ok, cp} <- Store.get_checkpoint(agent_id),
         {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(agent.artifact_sha256),
         {:ok, runner} <-
           Runner.start(bytes, agent.artifact_sha256, Map.get(agent.spec, "limits", %{})) do
      now = System.system_time(:millisecond)
      restored_status = if agent.status == "paused", do: "paused", else: "idle"
      :ok = Store.update_agent_status(agent_id, restored_status, now)

      pending_approvals =
        agent_id
        |> Store.list_approvals()
        |> Map.new(fn eff -> {eff["effect_id"], eff} end)

      %{spent_usd: spent_usd, spawned_children: spawned_children} = Store.agent_metrics(agent_id)

      {:ok, woken_event} =
        emit_event(agent_id, "lifecycle.woken", %{
          "from_status" => agent.status,
          "checkpoint_seq" => cp.seq,
          "artifact_version" => agent.artifact_version,
          "pending_approvals" => map_size(pending_approvals)
        })

      state = %__MODULE__{
        agent_id: agent_id,
        spec: agent.spec,
        status: restored_status,
        artifact_sha256: agent.artifact_sha256,
        artifact_version: agent.artifact_version,
        state_json: cp.state_json,
        seq: woken_event["seq"],
        runner: runner,
        spent_usd: spent_usd,
        spawned_children: spawned_children,
        pending_approvals: pending_approvals
      }

      {:ok, reset_idle_timer(state)}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl true
  def terminate(_reason, %__MODULE__{runner: runner, in_flight_tasks: tasks}) do
    Enum.each(tasks, fn {_eff_id, %{pid: pid, ref: ref}} ->
      Process.demonitor(ref, [:flush])
      terminate_task(pid)
    end)

    if runner != nil, do: Runner.stop(runner)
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
      in_flight_effects: Map.keys(state.in_flight_tasks),
      queued_messages: :queue.len(state.pending_messages),
      spent_usd: state.spent_usd,
      spawned_children: state.spawned_children,
      parent_agent_id: Map.get(state.spec, "parent_agent_id"),
      spawn_depth: Map.get(state.spec, "spawn_depth", 0)
    }

    {:reply, info, state}
  end

  def handle_call(:pause, _from, state) do
    state = cancel_in_flight(state, "agent_paused")
    now = System.system_time(:millisecond)
    :ok = Store.update_agent_status(state.agent_id, "paused", now)
    {_ev, state} = emit_and_track(state, "lifecycle.paused", %{})
    {:reply, :ok, cancel_idle_timer(%{state | status: "paused", turn_gen: state.turn_gen + 1})}
  end

  def handle_call(:resume, _from, state) do
    now = System.system_time(:millisecond)
    :ok = Store.update_agent_status(state.agent_id, "idle", now)
    {_ev, state} = emit_and_track(state, "lifecycle.resumed", %{})
    state = %{state | status: "idle"}
    state = maybe_drain_pending_messages(state)
    {:reply, :ok, reset_idle_timer(state)}
  end

  def handle_call(:hibernate, _from, state) do
    now = System.system_time(:millisecond)
    persisted_status = if state.status == "paused", do: "paused", else: "hibernated"

    :ok =
      Store.put_checkpoint(state.agent_id, state.seq, state.artifact_version, state.state_json)

    :ok = Store.update_agent_status(state.agent_id, persisted_status, now)
    {_ev, state} = emit_and_track(state, "lifecycle.hibernated", %{"checkpoint_seq" => state.seq})
    Registry.unregister(OxRuntime.Registry, state.agent_id)
    {:stop, :normal, :ok, cancel_idle_timer(state)}
  end

  def handle_call(:drain, _from, state) do
    state = cancel_in_flight(state, "runtime_drain")
    now = System.system_time(:millisecond)
    persisted_status = if state.status == "paused", do: "paused", else: "hibernated"

    :ok =
      Store.put_checkpoint(state.agent_id, state.seq, state.artifact_version, state.state_json)

    :ok = Store.update_agent_status(state.agent_id, persisted_status, now)

    {_ev, state} =
      emit_and_track(state, "lifecycle.hibernated", %{
        "checkpoint_seq" => state.seq,
        "reason" => "drain"
      })

    Registry.unregister(OxRuntime.Registry, state.agent_id)
    {:stop, :normal, :ok, cancel_idle_timer(state)}
  end

  def handle_call(:stop, _from, state) do
    state = cancel_in_flight(state, "agent_stopped")
    _ = TimerWheel.cancel_all(state.agent_id)
    _ = Store.delete_approvals_for_agent(state.agent_id)
    _ = Store.delete_agent_packages_for_agent(state.agent_id)
    now = System.system_time(:millisecond)
    :ok = Store.update_agent_status(state.agent_id, "terminated", now)
    {_ev, state} = emit_and_track(state, "lifecycle.terminated", %{})
    Registry.unregister(OxRuntime.Registry, state.agent_id)
    {:stop, :normal, :ok, cancel_idle_timer(%{state | status: "terminated"})}
  end

  def handle_call({:upgrade, new_sha256, new_version}, _from, state) do
    limits = Map.get(state.spec, "limits", %{})

    with {:ok, %{bytes: bytes}} <- ArtifactCache.get_bytes(new_sha256),
         {:ok, new_runner} <- Runner.start(bytes, new_sha256, limits) do
      case Runner.migrate(new_runner, state.artifact_version, state.state_json) do
        {:ok, %{state: migrated_state, fuel_used: fuel_used}} ->
          new_state_json = Jason.encode!(migrated_state)

          if byte_size(new_state_json) > max_state_bytes(state.spec) do
            Runner.stop(new_runner)

            {_ev, state} =
              emit_and_track(state, "lifecycle.upgrade_failed", %{
                "target_version" => new_version,
                "reason" => "state_too_large"
              })

            {:reply, {:error, :state_too_large}, state}
          else
            now = System.system_time(:millisecond)

            new_spec =
              state.spec
              |> put_in(["artifact", "sha256"], new_sha256)
              |> put_in(["artifact", "version"], new_version)

            {ev, state} =
              emit_and_track(state, "lifecycle.upgraded", %{
                "from_version" => state.artifact_version,
                "to_version" => new_version,
                "from_sha256" => state.artifact_sha256,
                "to_sha256" => new_sha256,
                "fuel_used" => fuel_used
              })

            :ok = Store.put_checkpoint(state.agent_id, ev["seq"], new_version, new_state_json)

            :ok =
              Store.update_agent_artifact_and_spec(
                state.agent_id,
                new_sha256,
                new_version,
                new_spec,
                now
              )

            if state.runner != nil, do: Runner.stop(state.runner)

            next_state = %{
              state
              | spec: new_spec,
                artifact_sha256: new_sha256,
                artifact_version: new_version,
                state_json: new_state_json,
                runner: new_runner
            }

            {:reply, :ok, reset_idle_timer(next_state)}
          end

        {:error, reason} ->
          Runner.stop(new_runner)

          {_ev, state} =
            emit_and_track(state, "lifecycle.upgrade_failed", %{
              "target_version" => new_version,
              "reason" => inspect(reason)
            })

          {:reply, {:error, reason}, state}
      end
    else
      {:error, reason} ->
        {_ev, state} =
          emit_and_track(state, "lifecycle.upgrade_failed", %{
            "target_version" => new_version,
            "reason" => inspect(reason)
          })

        {:reply, {:error, reason}, state}
    end
  end

  def handle_call(
        {:resolve_approval, _effect_id, _decision, _from},
        _from_caller,
        %__MODULE__{status: "paused"} = state
      ) do
    {:reply, {:error, :agent_paused}, state}
  end

  def handle_call({:resolve_approval, effect_id, decision, from}, _from, state) do
    cond do
      not (is_binary(from) and String.starts_with?(from, "operator:")) ->
        {:reply, {:error, :forbidden}, state}

      decision not in ["allow_once", "allow_session", "deny"] ->
        {:reply, {:error, :invalid_decision}, state}

      true ->
        do_resolve_approval(effect_id, decision, from, state)
    end
  end

  def handle_call({:deliver, _message}, _from, %__MODULE__{status: "paused"} = state) do
    {:reply, {:error, :agent_paused}, state}
  end

  def handle_call({:deliver, message}, _from, state) do
    msg_kind = Map.get(message, "kind", "")
    msg_from = Map.get(message, "from", "")

    if msg_kind in ["effect.result", "timer.fired"] and msg_from != "runtime" do
      {:reply, {:error, :reserved_message_kind}, state}
    else
      do_deliver(message, state)
    end
  end

  defp do_deliver(message, state) do
    delivery = Map.get(message, "delivery", "queue")

    cond do
      delivery == "interrupt" ->
        state =
          if map_size(state.in_flight_tasks) > 0 do
            cancel_in_flight(state, "interrupted_by_message")
          else
            state
          end

        state = %{state | turn_gen: state.turn_gen + 1}

        case run_step(state, message) do
          {:ok, next_state} ->
            next_state = maybe_drain_pending_messages(next_state)
            {:reply, :ok, reset_idle_timer(next_state)}

          {:error, reason, next_state} ->
            next_state = maybe_drain_pending_messages(next_state)
            {:reply, {:error, reason}, reset_idle_timer(next_state)}
        end

      map_size(state.in_flight_tasks) > 0 ->
        queue = :queue.in(message, state.pending_messages)

        {_ev, state} =
          emit_and_track(%{state | pending_messages: queue}, "message.queued", %{
            "from" => Map.get(message, "from"),
            "kind" => Map.get(message, "kind"),
            "queue_depth" => :queue.len(queue)
          })

        {:reply, :ok, reset_idle_timer(state)}

      true ->
        case run_step(state, message) do
          {:ok, next_state} -> {:reply, :ok, reset_idle_timer(next_state)}
          {:error, reason, next_state} -> {:reply, {:error, reason}, reset_idle_timer(next_state)}
        end
    end
  end

  @impl true
  def handle_info({:llm_completed, effect_id, result}, state) do
    handle_info({:llm_completed, effect_id, result, %{}}, state)
  end

  def handle_info({:llm_completed, effect_id, result, extra_fields}, state) do
    case Map.pop(state.in_flight_tasks, effect_id) do
      {nil, _} ->
        # Already cancelled via interrupt; ignore stale completion.
        {:noreply, state}

      {%{ref: ref} = task_entry, remaining_tasks} ->
        Process.demonitor(ref, [:flush])
        state = %{state | in_flight_tasks: remaining_tasks}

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

        if ch_id = Map.get(task_entry, :channel_id) do
          OxRuntime.Channels.publish_agent_activity(
            ch_id,
            state.agent_id,
            state.spec["name"],
            "channel.stream.end",
            %{"stream_id" => effect_id}
          )
        end

        {body, state} =
          case result do
            {:ok, completion} ->
              cost = estimate_llm_cost(completion.input_tokens, completion.output_tokens)

              {_ev, state} =
                emit_and_track(state, "usage.recorded", %{
                  "effect_id" => effect_id,
                  "provider" => Map.get(extra_fields, "provider"),
                  "model" => completion.model,
                  "input_tokens" => completion.input_tokens,
                  "output_tokens" => completion.output_tokens,
                  "estimated_usd" => cost
                })

              state = %{state | spent_usd: state.spent_usd + cost}

              result_body =
                extra_fields
                |> Map.merge(%{
                  "effect_id" => effect_id,
                  "kind" => "llm.invoke",
                  "status" => "ok",
                  "text" => completion.text,
                  "tool_calls" => Map.get(completion, :tool_calls, []),
                  "finish_reason" => Map.get(completion, :finish_reason),
                  "model" => completion.model
                })

              {result_body, state}

            {:error, reason} ->
              result_body =
                extra_fields
                |> Map.merge(%{
                  "effect_id" => effect_id,
                  "kind" => "llm.invoke",
                  "status" => "error",
                  "error" => inspect(reason)
                })

              {result_body, state}
          end

        effect_msg = effect_result_message(state.agent_id, effect_id, body)

        state =
          case run_step(state, effect_msg) do
            {:ok, next_state} -> next_state
            {:error, _reason, next_state} -> next_state
          end

        state = maybe_drain_pending_messages(state)
        {:noreply, reset_idle_timer(state)}
    end
  end

  def handle_info({:egress_completed, effect_id, kind, result}, state) do
    handle_info({:egress_completed, effect_id, kind, result, %{}}, state)
  end

  def handle_info({:egress_completed, effect_id, kind, result, extra_fields}, state) do
    case Map.pop(state.in_flight_tasks, effect_id) do
      {nil, _} ->
        {:noreply, state}

      {%{ref: ref} = task_entry, remaining_tasks} ->
        Process.demonitor(ref, [:flush])
        state = %{state | in_flight_tasks: remaining_tasks}

        {body, state} =
          case result do
            {:ok, res} ->
              completed_payload =
                case kind do
                  "code.eval" ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => kind,
                      "fuel_used" => res["fuel_used"],
                      "exit_code" => res["exit_code"],
                      "compile_ms" => res["compile_ms"],
                      "cache_hit" => res["cache_hit"]
                    }
                    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                    |> Map.new()

                  "wasm.compile" ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => kind,
                      "sha256" => res["sha256"],
                      "bytes" => res["bytes"],
                      "runtime" => res["runtime"],
                      "compile_ms" => res["compile_ms"]
                    }
                    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                    |> Map.new()

                  "duckdb.query" ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => kind,
                      "row_count" => res["row_count"],
                      "truncated" => res["truncated"],
                      "duration_ms" => res["duration_ms"]
                    }
                    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                    |> Map.new()

                  s3_op when s3_op in ["s3.list", "s3.head", "s3.get", "s3.put"] ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => s3_op,
                      "status" => res["status"],
                      "uri" => res["uri"],
                      "bytes" => res["bytes"],
                      "size" => res["size"],
                      "key_count" => res["key_count"],
                      "is_truncated" => res["is_truncated"]
                    }
                    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                    |> Map.new()

                  "tool.invoke" ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => "tool.invoke",
                      "package" => res["package"],
                      "package_kind" => "tool",
                      "package_version" => res["package_version"],
                      "package_sha256" => res["package_sha256"],
                      "runtime" => res["runtime"],
                      "duration_ms" => res["duration_ms"],
                      "fuel_used" => res["fuel_used"]
                    }
                    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                    |> Map.new()

                  _ ->
                    %{
                      "effect_id" => effect_id,
                      "kind" => kind,
                      "http_status" => res["http_status"]
                    }
                end

              {_ev, state} = emit_and_track(state, "effect.completed", completed_payload)

              if ch_id = Map.get(task_entry, :channel_id) do
                ch_payload =
                  completed_payload
                  |> Map.put_new("status", "ok")
                  |> then(fn p ->
                    case Map.get(p, "package") do
                      pkg when kind == "tool.invoke" and is_binary(pkg) and pkg != "" ->
                        Map.put(p, "kind", "tool:#{pkg}")

                      _ ->
                        p
                    end
                  end)

                OxRuntime.Channels.publish_agent_activity(
                  ch_id,
                  state.agent_id,
                  state.spec["name"],
                  "channel.tool.completed",
                  ch_payload
                )
              end

              result_body =
                res
                |> Map.merge(extra_fields)
                |> Map.put("effect_id", effect_id)
                |> Map.put("kind", kind)

              {result_body, state}

            {:error, raw_err} ->
              err =
                if is_map(raw_err),
                  do: raw_err,
                  else: %{"status" => "error", "reason" => inspect(raw_err)}

              event_kind =
                if err["status"] == "denied", do: "capability.denied", else: "effect.completed"

              err_payload =
                %{
                  "effect_id" => effect_id,
                  "kind" => kind,
                  "status" => err["status"],
                  "reason" => err["reason"],
                  "package" => err["package"],
                  "package_kind" => err["package_kind"],
                  "package_version" => err["package_version"],
                  "duration_ms" => err["duration_ms"]
                }
                |> Enum.reject(fn {_k, v} -> is_nil(v) end)
                |> Map.new()

              {_ev, state} = emit_and_track(state, event_kind, err_payload)

              if ch_id = Map.get(task_entry, :channel_id) do
                ch_err_payload =
                  case Map.get(err_payload, "package") || Map.get(task_entry, :package) do
                    pkg when kind == "tool.invoke" and is_binary(pkg) and pkg != "" ->
                      Map.put(err_payload, "kind", "tool:#{pkg}")

                    _ ->
                      err_payload
                  end

                OxRuntime.Channels.publish_agent_activity(
                  ch_id,
                  state.agent_id,
                  state.spec["name"],
                  "channel.tool.completed",
                  ch_err_payload
                )
              end

              result_body =
                err
                |> Map.merge(extra_fields)
                |> Map.put("effect_id", effect_id)
                |> Map.put("kind", kind)

              {result_body, state}
          end

        effect_msg = effect_result_message(state.agent_id, effect_id, body)

        state =
          case run_step(state, effect_msg) do
            {:ok, next_state} -> next_state
            {:error, _reason, next_state} -> next_state
          end

        state = maybe_drain_pending_messages(state)
        {:noreply, reset_idle_timer(state)}
    end
  end

  def handle_info({:actor_spawn_completed, effect_id, result, extra_fields}, state) do
    case Map.pop(state.in_flight_tasks, effect_id) do
      {nil, _} ->
        {:noreply, state}

      {%{ref: ref} = task_entry, remaining_tasks} ->
        Process.demonitor(ref, [:flush])
        state = %{state | in_flight_tasks: remaining_tasks}

        {body, state} =
          case result do
            {:ok,
             %{child_agent_id: child_id, name: name, artifact_sha256: sha, spawn_depth: depth}} ->
              {_ev, state} =
                emit_and_track(state, "actor.spawned", %{
                  "effect_id" => effect_id,
                  "child_agent_id" => child_id,
                  "name" => name,
                  "artifact_sha256" => sha,
                  "spawn_depth" => depth
                })

              completed_payload = %{
                "effect_id" => effect_id,
                "kind" => "actor.spawn",
                "child_agent_id" => child_id
              }

              {_ev, state} = emit_and_track(state, "effect.completed", completed_payload)

              if ch_id = Map.get(task_entry, :channel_id) do
                OxRuntime.Channels.publish_agent_activity(
                  ch_id,
                  state.agent_id,
                  state.spec["name"],
                  "channel.tool.completed",
                  Map.put(completed_payload, "status", "ok")
                )
              end

              result_body =
                extra_fields
                |> Map.merge(%{
                  "effect_id" => effect_id,
                  "kind" => "actor.spawn",
                  "status" => "ok",
                  "child_agent_id" => child_id,
                  "name" => name,
                  "artifact_sha256" => sha,
                  "spawn_depth" => depth
                })

              {result_body, state}

            {:error, reason} ->
              # Release reserved child slot on failure.
              state = %{state | spawned_children: max(0, state.spawned_children - 1)}
              reason_str = if is_binary(reason), do: reason, else: inspect(reason)

              err_payload = %{
                "effect_id" => effect_id,
                "kind" => "actor.spawn",
                "status" => "error",
                "reason" => reason_str
              }

              {_ev, state} = emit_and_track(state, "effect.completed", err_payload)

              if ch_id = Map.get(task_entry, :channel_id) do
                OxRuntime.Channels.publish_agent_activity(
                  ch_id,
                  state.agent_id,
                  state.spec["name"],
                  "channel.tool.completed",
                  err_payload
                )
              end

              result_body =
                extra_fields
                |> Map.merge(%{
                  "effect_id" => effect_id,
                  "kind" => "actor.spawn",
                  "status" => "error",
                  "reason" => reason_str
                })

              {result_body, state}
          end

        effect_msg = effect_result_message(state.agent_id, effect_id, body)

        state =
          case run_step(state, effect_msg) do
            {:ok, next_state} -> next_state
            {:error, _reason, next_state} -> next_state
          end

        state = maybe_drain_pending_messages(state)
        {:noreply, reset_idle_timer(state)}
    end
  end

  def handle_info({:immediate_effect_result, gen, effect_id, _kind, result_body}, state) do
    if gen != state.turn_gen or state.status == "paused" do
      {:noreply, state}
    else
      effect_msg = effect_result_message(state.agent_id, effect_id, result_body)

      state =
        case run_step(state, effect_msg) do
          {:ok, next_state} -> next_state
          {:error, _reason, next_state} -> next_state
        end

      state = maybe_drain_pending_messages(state)
      {:noreply, reset_idle_timer(state)}
    end
  end

  def handle_info({:immediate_effect_result, effect_id, kind, result_body}, state) do
    handle_info({:immediate_effect_result, state.turn_gen, effect_id, kind, result_body}, state)
  end

  def handle_info({:DOWN, _ref, :process, _pid, :normal}, state) do
    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case find_task_by_ref(state.in_flight_tasks, ref) do
      nil ->
        {:noreply, state}

      {effect_id, %{kind: kind} = task_entry} ->
        state = %{state | in_flight_tasks: Map.delete(state.in_flight_tasks, effect_id)}

        state =
          if kind == "actor.spawn" do
            %{state | spawned_children: max(0, state.spawned_children - 1)}
          else
            state
          end

        reason_str = inspect(reason)

        if kind == "llm.invoke" do
          EventBus.publish(state.agent_id, %{
            "v" => 0,
            "type" => "event",
            "agent_id" => state.agent_id,
            "seq" => state.seq,
            "stream_id" => effect_id,
            "persisted" => false,
            "kind" => "stream.end",
            "payload" => %{"reason" => reason_str},
            "ts_ms" => System.system_time(:millisecond)
          })

          if ch_id = Map.get(task_entry, :channel_id) do
            OxRuntime.Channels.publish_agent_activity(
              ch_id,
              state.agent_id,
              state.spec["name"],
              "channel.stream.end",
              %{"stream_id" => effect_id, "reason" => reason_str}
            )
          end
        end

        err_payload =
          %{
            "effect_id" => effect_id,
            "kind" => kind,
            "status" => "error",
            "reason" => reason_str
          }
          |> then(fn p ->
            case Map.get(task_entry, :package) do
              pkg when is_binary(pkg) and pkg != "" ->
                p |> Map.put("package", pkg) |> Map.put("package_kind", "tool")

              _ ->
                p
            end
          end)

        {_ev, state} = emit_and_track(state, "effect.completed", err_payload)

        if kind != "llm.invoke" do
          if ch_id = Map.get(task_entry, :channel_id) do
            ch_err =
              case Map.get(task_entry, :package) do
                pkg when kind == "tool.invoke" and is_binary(pkg) and pkg != "" ->
                  Map.put(err_payload, "kind", "tool:#{pkg}")

                _ ->
                  err_payload
              end

            OxRuntime.Channels.publish_agent_activity(
              ch_id,
              state.agent_id,
              state.spec["name"],
              "channel.tool.completed",
              ch_err
            )
          end
        end

        effect_msg =
          effect_result_message(state.agent_id, effect_id, %{
            "effect_id" => effect_id,
            "kind" => kind,
            "status" => "error",
            "reason" => reason_str
          })

        state =
          case run_step(state, effect_msg) do
            {:ok, next_state} -> next_state
            {:error, _reason, next_state} -> next_state
          end

        state = maybe_drain_pending_messages(state)
        {:noreply, reset_idle_timer(state)}
    end
  end

  def handle_info(:idle_hibernate, state) do
    if map_size(state.in_flight_tasks) > 0 or map_size(state.pending_approvals) > 0 or
         not :queue.is_empty(state.pending_messages) do
      {:noreply, state}
    else
      now = System.system_time(:millisecond)

      :ok =
        Store.put_checkpoint(state.agent_id, state.seq, state.artifact_version, state.state_json)

      :ok = Store.update_agent_status(state.agent_id, "hibernated", now)

      {_ev, state} =
        emit_and_track(state, "lifecycle.hibernated", %{"checkpoint_seq" => state.seq})

      Registry.unregister(OxRuntime.Registry, state.agent_id)
      {:stop, :normal, cancel_idle_timer(state)}
    end
  end

  # -- Helpers --

  defp do_resolve_approval(effect_id, decision, from, state) do
    case Map.pop(state.pending_approvals, effect_id) do
      {nil, _} ->
        {:reply, {:error, :approval_not_found}, state}

      {effect, remaining} ->
        :ok = Store.delete_approval(state.agent_id, effect_id)

        {_ev, state} =
          emit_and_track(state, "approval.resolved", %{
            "effect_id" => effect_id,
            "kind" => effect["kind"],
            "decision" => decision,
            "from" => from
          })

        if ch_id = Map.get(effect, "channel_id") do
          OxRuntime.Channels.publish_agent_activity(
            ch_id,
            state.agent_id,
            state.spec["name"],
            "channel.approval.resolved",
            %{
              "effect_id" => effect_id,
              "kind" => effect["kind"],
              "decision" => decision,
              "from" => from
            }
          )
        end

        state = %{state | pending_approvals: remaining}

        if decision in ["allow_once", "allow_session"] do
          case effect["kind"] do
            "http.request" ->
              state =
                start_egress_task(
                  state,
                  effect,
                  "http.request",
                  &HttpClient.execute/2,
                  %{"approved" => true}
                )

              {:reply, :ok, reset_idle_timer(state)}

            "aws.request" ->
              state =
                start_egress_task(
                  state,
                  effect,
                  "aws.request",
                  &AwsClient.execute/2,
                  %{"approved" => true}
                )

              {:reply, :ok, reset_idle_timer(state)}

            "code.eval" ->
              state =
                start_egress_task(
                  state,
                  effect,
                  "code.eval",
                  &CodeEvaluator.execute/2,
                  %{"approved" => true}
                )

              {:reply, :ok, reset_idle_timer(state)}

            "wasm.compile" ->
              state =
                start_egress_task(
                  state,
                  effect,
                  "wasm.compile",
                  &FtlcCompiler.compile_agent/2,
                  %{"approved" => true}
                )

              {:reply, :ok, reset_idle_timer(state)}

            "duckdb.query" ->
              state =
                start_egress_task(
                  state,
                  effect,
                  "duckdb.query",
                  &DuckDB.execute/2,
                  %{"approved" => true}
                )

              {:reply, :ok, reset_idle_timer(state)}

            s3_op when s3_op in ["s3.list", "s3.head", "s3.get", "s3.put"] ->
              state = start_s3_task(state, effect, s3_op, %{"approved" => true})
              {:reply, :ok, reset_idle_timer(state)}

            "actor.spawn" ->
              state = start_actor_spawn_task(state, effect, %{"approved" => true})
              {:reply, :ok, reset_idle_timer(state)}

            "tool.invoke" ->
              state = start_plugin_tool_task(state, effect, %{"approved" => true})
              {:reply, :ok, reset_idle_timer(state)}

            "llm.invoke" ->
              state = start_llm_task(state, effect, %{"approved" => true})
              {:reply, :ok, reset_idle_timer(state)}

            _other ->
              meta = %{agent_id: state.agent_id, spec: state.spec}
              seq_key = {__MODULE__, :last_seq}
              Process.put(seq_key, state.seq)

              result_body =
                CapabilityProxy.execute_approved(meta, effect, fn kind, payload ->
                  {:ok, ev} = emit_event(state.agent_id, kind, payload)
                  Process.put(seq_key, ev["seq"])
                  ev
                end)

              state = %{state | seq: Process.delete(seq_key) || state.seq}

              if ch_id = Map.get(effect, "channel_id") do
                OxRuntime.Channels.publish_agent_activity(
                  ch_id,
                  state.agent_id,
                  state.spec["name"],
                  "channel.tool.completed",
                  %{
                    "effect_id" => effect_id,
                    "kind" => effect["kind"],
                    "status" => Map.get(result_body, "status", "ok")
                  }
                )
              end

              effect_msg = effect_result_message(state.agent_id, effect_id, result_body)

              case run_step(state, effect_msg) do
                {:ok, next_state} ->
                  {:reply, :ok, reset_idle_timer(next_state)}

                {:error, reason, next_state} ->
                  {:reply, {:error, reason}, reset_idle_timer(next_state)}
              end
          end
        else
          result_body = %{
            "effect_id" => effect_id,
            "kind" => effect["kind"],
            "status" => "denied",
            "approved" => false
          }

          effect_msg = effect_result_message(state.agent_id, effect_id, result_body)

          case run_step(state, effect_msg) do
            {:ok, next_state} ->
              {:reply, :ok, reset_idle_timer(next_state)}

            {:error, reason, next_state} ->
              {:reply, {:error, reason}, reset_idle_timer(next_state)}
          end
        end
    end
  end

  defp ensure_not_terminated("terminated"), do: {:error, :agent_terminated}
  defp ensure_not_terminated(_status), do: :ok

  defp run_step(state, message) do
    case ensure_runner(state) do
      {:error, :runner_unavailable, state} ->
        {_ev, state} = emit_and_track(state, "step.faulted", %{"reason" => "runner_unavailable"})
        {:error, :runner_unavailable, state}

      {:ok, state} ->
        {in_ev, state} =
          emit_and_track(state, "message.received", %{
            "from" => Map.get(message, "from"),
            "kind" => Map.get(message, "kind"),
            "body" => Map.get(message, "body")
          })

        case Runner.step(state.runner, state.state_json, message) do
          {:ok, %{state: next_guest_state, effects: effects, fuel_used: fuel_used}} ->
            next_state_json = Jason.encode!(next_guest_state)
            max_bytes = max_state_bytes(state.spec)

            if byte_size(next_state_json) > max_bytes do
              {_ev, state} =
                emit_and_track(state, "step.faulted", %{
                  "reason" => "state_too_large",
                  "state_bytes" => byte_size(next_state_json),
                  "max_state_bytes" => max_bytes,
                  "event_seq" => in_ev["seq"]
                })

              {:error, :state_too_large, state}
            else
              # Commit checkpoint BEFORE dispatching side effects (no phantom actions on crash).
              :ok =
                Store.put_checkpoint(
                  state.agent_id,
                  in_ev["seq"],
                  state.artifact_version,
                  next_state_json
                )

              {_ev, state} =
                emit_and_track(state, "usage.recorded", %{
                  "fuel_used" => fuel_used,
                  "seq" => in_ev["seq"]
                })

              next_state = %{state | state_json: next_state_json}
              {:ok, dispatch_effects(next_state, effects)}
            end

          {:error, reason} ->
            # Step failed/trapped/fuel exhausted: keep previous committed checkpoint intact.
            {_ev, state} =
              emit_and_track(state, "step.faulted", %{
                "reason" => inspect(reason),
                "event_seq" => in_ev["seq"]
              })

            next_runner = rebuild_runner(state)
            {:error, reason, %{state | runner: next_runner}}
        end
    end
  end

  defp cancel_in_flight(state, reason) do
    state =
      Enum.reduce(state.in_flight_tasks, state, fn {eff_id, %{pid: pid, ref: ref} = entry}, acc ->
        Process.demonitor(ref, [:flush])
        terminate_task(pid)

        if Map.get(entry, :kind) == "llm.invoke" do
          EventBus.publish(acc.agent_id, %{
            "v" => 0,
            "type" => "event",
            "agent_id" => acc.agent_id,
            "seq" => acc.seq,
            "stream_id" => eff_id,
            "persisted" => false,
            "kind" => "stream.end",
            "payload" => %{"reason" => reason},
            "ts_ms" => System.system_time(:millisecond)
          })

          if ch_id = Map.get(entry, :channel_id) do
            OxRuntime.Channels.publish_agent_activity(
              ch_id,
              acc.agent_id,
              acc.spec["name"],
              "channel.stream.end",
              %{"stream_id" => eff_id, "reason" => reason}
            )
          end
        else
          if ch_id = Map.get(entry, :channel_id) do
            OxRuntime.Channels.publish_agent_activity(
              ch_id,
              acc.agent_id,
              acc.spec["name"],
              "channel.tool.completed",
              %{
                "effect_id" => eff_id,
                "kind" => Map.get(entry, :kind, "tool"),
                "status" => "cancelled",
                "reason" => reason
              }
            )
          end
        end

        {_ev, acc} =
          emit_and_track(acc, "effect.cancelled", %{
            "effect_id" => eff_id,
            "reason" => reason
          })

        acc
      end)

    %{state | in_flight_tasks: %{}}
  end

  defp terminate_task(pid) do
    if Process.alive?(pid) do
      case Task.Supervisor.terminate_child(OxRuntime.TaskSupervisor, pid) do
        :ok -> :ok
        {:error, :not_found} -> Process.exit(pid, :kill)
      end
    end
  end

  defp emit_and_track(state, kind, payload) do
    {:ok, event} = emit_event(state.agent_id, kind, payload)
    {event, %{state | seq: event["seq"]}}
  end

  defp emit_event(agent_id, kind, payload) do
    {:ok, event} = Store.append_event(agent_id, kind, payload)
    :ok = EventBus.publish(agent_id, event)
    {:ok, event}
  end

  defp dispatch_effects(state, effects) do
    # Validate and deduplicate effect_ids across the batch, active in_flight_tasks, and
    # pending_approvals to prevent non-binary ID crashes, max_in_flight_effects bypasses,
    # and approval payload swapping (TOCTOU).
    active_ids =
      MapSet.new(Map.keys(state.in_flight_tasks) ++ Map.keys(state.pending_approvals))

    {valid_effects, rejected_effects, _seen} =
      Enum.reduce(effects, {[], [], active_ids}, fn eff, {ok_acc, rej_acc, seen} ->
        cond do
          not is_map(eff) ->
            {ok_acc, [{%{"effect_id" => "", "kind" => ""}, "invalid effect entry"} | rej_acc],
             seen}

          true ->
            case normalize_effect_id(Map.get(eff, "effect_id")) do
              {:error, reason} ->
                {ok_acc, [{eff, reason} | rej_acc], seen}

              {:ok, eid} ->
                if MapSet.member?(seen, eid) do
                  {ok_acc, [{eff, "duplicate effect_id #{inspect(eid)} rejected"} | rej_acc],
                   seen}
                else
                  norm_eff = Map.put(eff, "effect_id", eid)
                  {[norm_eff | ok_acc], rej_acc, MapSet.put(seen, eid)}
                end
            end
        end
      end)

    state =
      Enum.reduce(Enum.reverse(rejected_effects), state, fn {eff, reason}, acc ->
        raw_eid = Map.get(eff, "effect_id")
        eid = if is_binary(raw_eid), do: raw_eid, else: inspect(raw_eid)
        raw_kind = Map.get(eff, "kind")
        kind = if is_binary(raw_kind), do: raw_kind, else: ""

        {_ev, acc} =
          emit_and_track(acc, "capability.denied", %{
            "effect_id" => eid,
            "kind" => kind,
            "reason" => reason
          })

        acc
      end)

    meta = %{
      agent_id: state.agent_id,
      spec: state.spec,
      spawned_children: state.spawned_children
    }

    seq_key = {__MODULE__, :last_seq}
    Process.put(seq_key, state.seq)

    deferred =
      CapabilityProxy.execute_effects(meta, Enum.reverse(valid_effects), fn kind, payload ->
        {:ok, ev} = emit_event(state.agent_id, kind, payload)
        Process.put(seq_key, ev["seq"])
        ev
      end)

    state = %{state | seq: Process.delete(seq_key) || state.seq}

    Enum.reduce(deferred, state, fn
      {:approval_required, eff}, acc ->
        case Store.put_approval(acc.agent_id, eff) do
          :ok ->
            if ch_id = Map.get(eff, "channel_id") do
              ap_payload =
                %{
                  "effect_id" => eff["effect_id"],
                  "kind" => eff["kind"],
                  "input" => eff["input"]
                }
                |> Map.merge(
                  Map.take(eff, [
                    "package",
                    "package_kind",
                    "package_version",
                    "package_sha256",
                    "runtime",
                    "http_method",
                    "http_url"
                  ])
                )

              OxRuntime.Channels.publish_agent_activity(
                ch_id,
                acc.agent_id,
                acc.spec["name"],
                "channel.approval.requested",
                ap_payload
              )
            end

            %{acc | pending_approvals: Map.put(acc.pending_approvals, eff["effect_id"], eff)}

          {:error, :approval_already_exists} ->
            acc

          {:error, reason} ->
            {_ev, acc} =
              emit_and_track(acc, "capability.denied", %{
                "effect_id" => eff["effect_id"],
                "kind" => eff["kind"],
                "reason" => "failed to persist approval: #{inspect(reason)}"
              })

            acc
        end

      {:immediate_result, effect_id, kind, result_body}, acc ->
        send(self(), {:immediate_effect_result, acc.turn_gen, effect_id, kind, result_body})
        acc

      {:llm_invoke, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "llm.invoke", &start_llm_task(&1, eff))

      {:http_request, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "http.request", fn s ->
          start_egress_task(s, eff, "http.request", &HttpClient.execute/2)
        end)

      {:aws_request, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "aws.request", fn s ->
          start_egress_task(s, eff, "aws.request", &AwsClient.execute/2)
        end)

      {:code_eval, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "code.eval", fn s ->
          start_egress_task(s, eff, "code.eval", &CodeEvaluator.execute/2)
        end)

      {:wasm_compile, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "wasm.compile", fn s ->
          start_egress_task(s, eff, "wasm.compile", &FtlcCompiler.compile_agent/2)
        end)

      {:duckdb_query, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "duckdb.query", fn s ->
          start_egress_task(s, eff, "duckdb.query", &DuckDB.execute/2)
        end)

      {:s3_op, op, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, op, fn s ->
          start_s3_task(s, eff, op)
        end)

      {:actor_spawn, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "actor.spawn", fn s ->
          start_actor_spawn_task(s, eff)
        end)

      {:tool_invoke, eff}, acc ->
        dispatch_async_if_allowed(acc, eff, "tool.invoke", fn s ->
          start_plugin_tool_task(s, eff)
        end)
    end)
  end

  defp dispatch_async_if_allowed(state, eff, kind, start_fn) do
    max_in_flight = max_in_flight_effects(state.spec)

    if map_size(state.in_flight_tasks) >= max_in_flight do
      effect_id = eff["effect_id"]
      reason = "max_in_flight_effects exceeded (#{max_in_flight})"

      {_ev, state} =
        emit_and_track(state, "capability.denied", %{
          "effect_id" => effect_id,
          "kind" => kind,
          "reason" => reason
        })

      send(
        self(),
        {:immediate_effect_result, state.turn_gen, effect_id, kind,
         %{
           "effect_id" => effect_id,
           "kind" => kind,
           "status" => "denied",
           "reason" => reason
         }}
      )

      state
    else
      start_fn.(state)
    end
  end

  defp normalize_effect_id(nil), do: {:ok, OxRuntime.ID.generate("eff")}

  defp normalize_effect_id(eid)
       when is_binary(eid) and byte_size(eid) > 0 and byte_size(eid) <= 128 do
    {:ok, eid}
  end

  defp normalize_effect_id(_bad),
    do: {:error, "invalid effect_id (must be a non-empty string <= 128 bytes)"}

  defp start_actor_spawn_task(state, effect, extra_fields \\ %{}) do
    effect_id = effect["effect_id"]
    input = effect["input"]

    meta = %{
      agent_id: state.agent_id,
      spec: state.spec,
      spawned_children: state.spawned_children
    }

    case CapabilityProxy.validate_actor_spawn(meta, input, state.spawned_children) do
      {:error, reason} ->
        {_ev, state} =
          emit_and_track(state, "capability.denied", %{
            "effect_id" => effect_id,
            "kind" => "actor.spawn",
            "reason" => reason
          })

        send(
          self(),
          {:immediate_effect_result, state.turn_gen, effect_id, "actor.spawn",
           Map.merge(extra_fields, %{
             "effect_id" => effect_id,
             "kind" => "actor.spawn",
             "status" => "denied",
             "reason" => reason
           })}
        )

        state

      {:ok, {child_spec, child_init}} ->
        parent = self()
        # Reserve child slot synchronously so batched spawns cannot race past max_children.
        state = %{state | spawned_children: state.spawned_children + 1}

        {_ev, state} =
          emit_and_track(state, "effect.started", %{
            "effect_id" => effect_id,
            "kind" => "actor.spawn"
          })

        if ch_id = Map.get(effect, "channel_id") do
          OxRuntime.Channels.publish_agent_activity(
            ch_id,
            state.agent_id,
            state.spec["name"],
            "channel.tool.started",
            %{"effect_id" => effect_id, "kind" => "actor.spawn"}
          )
        end

        {:ok, pid} =
          Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
            result =
              case OxRuntime.spawn_agent(child_spec, child_init, unique_name: true) do
                {:ok, child_id} ->
                  {:ok,
                   %{
                     child_agent_id: child_id,
                     name: child_spec["name"],
                     artifact_sha256: get_in(child_spec, ["artifact", "sha256"]),
                     spawn_depth: child_spec["spawn_depth"]
                   }}

                {:error, reason} ->
                  {:error, reason}
              end

            send(parent, {:actor_spawn_completed, effect_id, result, extra_fields})
          end)

        ref = Process.monitor(pid)

        entry = %{
          pid: pid,
          ref: ref,
          kind: "actor.spawn",
          channel_id: Map.get(effect, "channel_id")
        }

        %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, entry)}
    end
  end

  defp start_egress_task(state, effect, kind, exec_fn, extra_fields \\ %{}) do
    parent = self()
    effect_id = effect["effect_id"]
    input = effect["input"]
    channel_id = Map.get(effect, "channel_id")
    grant = get_in(state.spec, ["capabilities", kind]) || %{}

    {_ev, state} =
      emit_and_track(state, "effect.started", %{"effect_id" => effect_id, "kind" => kind})

    if is_binary(channel_id) do
      OxRuntime.Channels.publish_agent_activity(
        channel_id,
        state.agent_id,
        state.spec["name"],
        "channel.tool.started",
        %{"effect_id" => effect_id, "kind" => kind}
      )
    end

    {:ok, pid} =
      Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
        result = exec_fn.(input, grant)
        send(parent, {:egress_completed, effect_id, kind, result, extra_fields})
      end)

    ref = Process.monitor(pid)
    entry = %{pid: pid, ref: ref, kind: kind, channel_id: channel_id}
    %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, entry)}
  end

  defp start_s3_task(state, effect, op, extra_fields \\ %{}) do
    parent = self()
    effect_id = effect["effect_id"]
    input = effect["input"]
    channel_id = Map.get(effect, "channel_id")
    grant = get_in(state.spec, ["capabilities", "s3"]) || %{}

    {_ev, state} =
      emit_and_track(state, "effect.started", %{"effect_id" => effect_id, "kind" => op})

    if is_binary(channel_id) do
      OxRuntime.Channels.publish_agent_activity(
        channel_id,
        state.agent_id,
        state.spec["name"],
        "channel.tool.started",
        %{"effect_id" => effect_id, "kind" => op}
      )
    end

    {:ok, pid} =
      Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
        result = S3Client.execute(op, input, grant)
        send(parent, {:egress_completed, effect_id, op, result, extra_fields})
      end)

    ref = Process.monitor(pid)
    entry = %{pid: pid, ref: ref, kind: op, channel_id: channel_id}
    %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, entry)}
  end

  defp start_plugin_tool_task(state, effect, extra_fields \\ %{}) do
    parent = self()
    effect_id = effect["effect_id"]
    input = effect["input"] || %{}
    tool_name = Map.get(input, "name") || "plugin"
    expected_sha256 = Map.get(effect, "package_sha256")
    channel_id = Map.get(effect, "channel_id")
    meta = %{agent_id: state.agent_id, spec: state.spec}

    {_ev, state} =
      emit_and_track(state, "effect.started", %{
        "effect_id" => effect_id,
        "kind" => "tool.invoke",
        "package" => tool_name
      })

    if is_binary(channel_id) do
      OxRuntime.Channels.publish_agent_activity(
        channel_id,
        state.agent_id,
        state.spec["name"],
        "channel.tool.started",
        %{"effect_id" => effect_id, "kind" => "tool:#{tool_name}", "package" => tool_name}
      )
    end

    {:ok, pid} =
      Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
        exec_opts =
          if is_binary(expected_sha256) and expected_sha256 != "",
            do: [expected_sha256: expected_sha256],
            else: []

        result = PluginExecutor.execute(meta, input, exec_opts)
        send(parent, {:egress_completed, effect_id, "tool.invoke", result, extra_fields})
      end)

    ref = Process.monitor(pid)
    entry = %{pid: pid, ref: ref, kind: "tool.invoke", package: tool_name, channel_id: channel_id}
    %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, entry)}
  end

  defp start_llm_task(state, effect, extra_fields \\ %{}) do
    effect_id = effect["effect_id"]

    case check_llm_budget(state) do
      {:error, {:budget_exceeded, budget, spent}} ->
        {_ev, state} =
          emit_and_track(state, "budget.exceeded", %{
            "effect_id" => effect_id,
            "budget_usd" => budget,
            "spent_usd" => spent
          })

        send(
          self(),
          {:immediate_effect_result, state.turn_gen, effect_id, "llm.invoke",
           Map.merge(extra_fields, %{
             "effect_id" => effect_id,
             "kind" => "llm.invoke",
             "status" => "error",
             "error" => "budget_exceeded"
           })}
        )

        state

      :ok ->
        parent = self()
        agent_id = state.agent_id
        grant = get_in(state.spec, ["capabilities", "llm.invoke"]) || %{}

        input =
          case {Map.get(effect["input"], "max_tokens"), Map.get(grant, "max_tokens_per_call")} do
            {nil, cap} when is_integer(cap) and cap > 0 ->
              Map.put(effect["input"], "max_tokens", min(1024, cap))

            _ ->
              effect["input"]
          end
          |> inject_attached_packages(agent_id)

        provider_name = LlmProvider.effective_provider_name(input, grant)

        {_ev, state} =
          emit_and_track(state, "effect.started", %{
            "effect_id" => effect_id,
            "kind" => "llm.invoke",
            "provider" => provider_name
          })

        current_seq = state.seq
        channel_id = Map.get(effect, "channel_id")
        agent_name = state.spec["name"]

        # Verify channel membership & resolve channel name ONCE per stream instead of per token.
        verified_channel =
          if is_binary(channel_id) do
            case OxRuntime.Channels.active_channel_name_for_agent(channel_id, agent_id) do
              {:ok, ch_name} -> {channel_id, ch_name}
              :error -> nil
            end
          else
            nil
          end

        {:ok, pid} =
          Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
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

              case verified_channel do
                {cid, cname} ->
                  OxRuntime.Channels.publish_channel_activity_direct(
                    cid,
                    cname,
                    agent_id,
                    agent_name,
                    "channel.stream.delta",
                    %{"stream_id" => effect_id, "delta" => delta}
                  )

                nil ->
                  :ok
              end
            end

            result =
              LlmProvider.stream_complete(provider_name, input, emit_delta, agent_id: agent_id)

            send(
              parent,
              {:llm_completed, effect_id, result,
               Map.put(extra_fields, "provider", provider_name)}
            )
          end)

        ref = Process.monitor(pid)
        entry = %{pid: pid, ref: ref, kind: "llm.invoke", channel_id: channel_id}
        %{state | in_flight_tasks: Map.put(state.in_flight_tasks, effect_id, entry)}
    end
  end

  defp inject_attached_packages(input, agent_id) when is_map(input) do
    {allow_plugins, input} = Map.pop(input, "_ox_allow_plugins", true)

    if allow_plugins == false or Map.get(input, "tool_choice") == "none" do
      input
    else
      attached = Packages.resolve_for_agent(agent_id)

      input =
        case Packages.skill_prompt_appendix(attached.skills) do
          nil ->
            input

          appendix ->
            msgs =
              case Map.get(input, "messages") do
                list when is_list(list) -> list
                _ -> []
              end

            updated_msgs =
              case msgs do
                [%{"role" => "system", "content" => content} = sys | rest]
                when is_binary(content) ->
                  [Map.put(sys, "content", content <> "\n\n" <> appendix) | rest]

                other ->
                  [%{"role" => "system", "content" => appendix} | other]
              end

            Map.put(input, "messages", updated_msgs)
        end

      extra_tools = Packages.llm_tool_definitions_for_agent(attached)

      if extra_tools == [] do
        input
      else
        existing =
          input
          |> Map.get("tools", [])
          |> List.wrap()
          |> Enum.filter(&is_map/1)

        existing_names =
          existing
          |> Enum.map(&get_in(&1, ["function", "name"]))
          |> MapSet.new()

        new_defs =
          Enum.reject(extra_tools, fn td ->
            MapSet.member?(existing_names, get_in(td, ["function", "name"]))
          end)

        input
        |> Map.put("tools", existing ++ new_defs)
        |> Map.put_new("tool_choice", "auto")
      end
    end
  end

  defp maybe_drain_pending_messages(state) do
    if map_size(state.in_flight_tasks) == 0 and state.status != "paused" do
      case :queue.out(state.pending_messages) do
        {{:value, next_msg}, rest} ->
          state = %{state | pending_messages: rest}

          state =
            case run_step(state, next_msg) do
              {:ok, next_state} -> next_state
              {:error, _reason, next_state} -> next_state
            end

          maybe_drain_pending_messages(state)

        {:empty, _} ->
          state
      end
    else
      state
    end
  end

  defp effect_result_message(agent_id, effect_id, result_body) do
    %{
      "v" => 0,
      "type" => "message",
      "id" => "msg_eff_#{effect_id}",
      "from" => "runtime",
      "to" => agent_id,
      "kind" => "effect.result",
      "body" => result_body,
      "ts_ms" => System.system_time(:millisecond)
    }
  end

  defp find_task_by_ref(tasks, ref) do
    Enum.find(tasks, fn {_effect_id, entry} -> entry.ref == ref end)
  end

  defp check_llm_budget(state) do
    case get_in(state.spec, ["limits", "budget_usd"]) do
      budget when is_number(budget) ->
        if state.spent_usd >= budget do
          {:error, {:budget_exceeded, budget, state.spent_usd}}
        else
          :ok
        end

      _ ->
        :ok
    end
  end

  defp estimate_llm_cost(input_tokens, output_tokens)
       when is_number(input_tokens) and is_number(output_tokens) do
    input_tokens * @input_usd_per_token + output_tokens * @output_usd_per_token
  end

  defp estimate_llm_cost(_, _), do: 0.0

  defp max_state_bytes(spec) do
    case get_in(spec, ["limits", "max_state_bytes"]) do
      n when is_integer(n) and n > 0 -> n
      _ -> @default_max_state_bytes
    end
  end

  defp max_in_flight_effects(spec) do
    case get_in(spec, ["limits", "max_in_flight_effects"]) do
      n when is_integer(n) and n > 0 -> n
      _ -> @default_max_in_flight_effects
    end
  end

  defp ensure_runner(%__MODULE__{runner: nil} = state) do
    case rebuild_runner(state) do
      nil -> {:error, :runner_unavailable, state}
      fresh -> {:ok, %{state | runner: fresh}}
    end
  end

  defp ensure_runner(%__MODULE__{} = state), do: {:ok, state}

  defp rebuild_runner(state) do
    if state.runner != nil, do: Runner.stop(state.runner)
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

  defp reset_idle_timer(%__MODULE__{status: "paused"} = state) do
    cancel_idle_timer(state)
  end

  defp reset_idle_timer(%__MODULE__{} = state) do
    state = cancel_idle_timer(state)

    if map_size(state.in_flight_tasks) > 0 or map_size(state.pending_approvals) > 0 or
         not :queue.is_empty(state.pending_messages) do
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
