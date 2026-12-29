defmodule OxRuntime do
  @moduledoc """
  Public API facade for `ox-runtime`: a minimal BEAM + WASM runtime for
  long-lived, sandboxed, machine-agnostic LLM agents.
  """

  alias OxRuntime.{AgentServer, ArtifactCache, EventBus, ID, Store}

  @spec put_artifact(binary()) :: {:ok, String.t()} | {:error, term()}
  def put_artifact(wasm_bytes) when is_binary(wasm_bytes) do
    ArtifactCache.put(wasm_bytes)
  end

  @spec spawn_agent(map(), map()) :: {:ok, String.t()} | {:error, term()}
  def spawn_agent(spec, init_config \\ %{}) when is_map(spec) do
    with {:ok, spec} <- OxRuntime.Policy.clamp_spec(spec) do
      agent_id = Map.get(spec, "agent_id") || ID.generate("agt")
      spec = Map.put(spec, "agent_id", agent_id)

      child_spec = %{
        id: agent_id,
        start: {AgentServer, :start_link, [{agent_id, {:spawn, spec, init_config}}]},
        restart: :temporary
      }

      case DynamicSupervisor.start_child(OxRuntime.AgentSupervisor, child_spec) do
        {:ok, _pid} -> {:ok, agent_id}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  @spec ensure_running(String.t()) :: {:ok, pid()} | {:error, term()}
  def ensure_running(agent_id) when is_binary(agent_id) do
    case Registry.lookup(OxRuntime.Registry, agent_id) do
      [{pid, _}] ->
        {:ok, pid}

      [] ->
        child_spec = %{
          id: agent_id,
          start: {AgentServer, :start_link, [{agent_id, :rehydrate}]},
          restart: :temporary
        }

        DynamicSupervisor.start_child(OxRuntime.AgentSupervisor, child_spec)
    end
  end

  @spec send_message(String.t(), map()) :: :ok | {:error, term()}
  def send_message(agent_id, message) when is_binary(agent_id) and is_map(message) do
    with {:ok, _pid} <- ensure_running(agent_id) do
      AgentServer.deliver(agent_id, message)
    end
  end

  @spec hibernate_agent(String.t()) :: :ok | {:error, term()}
  def hibernate_agent(agent_id) do
    case Registry.lookup(OxRuntime.Registry, agent_id) do
      [{pid, _}] ->
        ref = Process.monitor(pid)
        res = AgentServer.hibernate(agent_id)

        receive do
          {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
        after
          2_000 ->
            Process.demonitor(ref, [:flush])
            :ok
        end

        res

      [] ->
        case Store.get_agent(agent_id) do
          {:ok, %{status: "terminated"}} -> {:error, :agent_terminated}
          {:ok, _agent} -> :ok
          {:error, :not_found} -> {:error, :not_found}
        end
    end
  end

  @spec stop_agent(String.t()) :: :ok | {:error, term()}
  def stop_agent(agent_id) when is_binary(agent_id) do
    case Registry.lookup(OxRuntime.Registry, agent_id) do
      [{pid, _}] ->
        ref = Process.monitor(pid)
        res = AgentServer.stop(agent_id)

        receive do
          {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
        after
          2_000 ->
            Process.demonitor(ref, [:flush])
            :ok
        end

        res

      [] ->
        case Store.get_agent(agent_id) do
          {:ok, _agent} ->
            now = System.system_time(:millisecond)
            :ok = Store.update_agent_status(agent_id, "terminated", now)
            {:ok, event} = Store.append_event(agent_id, "lifecycle.terminated", %{})
            EventBus.publish(agent_id, event)
            :ok

          {:error, :not_found} ->
            {:error, :not_found}
        end
    end
  end

  @spec list_approvals(String.t()) :: [map()]
  def list_approvals(agent_id) when is_binary(agent_id) do
    Store.list_approvals(agent_id)
  end

  @spec pause_agent(String.t()) :: :ok | {:error, term()}
  def pause_agent(agent_id) do
    with {:ok, _pid} <- ensure_running(agent_id) do
      AgentServer.pause(agent_id)
    end
  end

  @spec resume_agent(String.t()) :: :ok | {:error, term()}
  def resume_agent(agent_id) do
    with {:ok, _pid} <- ensure_running(agent_id) do
      AgentServer.resume(agent_id)
    end
  end

  @spec upgrade_agent(String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def upgrade_agent(agent_id, new_sha256, new_version) do
    with {:ok, _pid} <- ensure_running(agent_id) do
      AgentServer.upgrade(agent_id, new_sha256, new_version)
    end
  end

  @spec resolve_approval(String.t(), String.t(), String.t(), String.t()) ::
          :ok | {:error, term()}
  def resolve_approval(agent_id, effect_id, decision, from \\ "operator:local") do
    with {:ok, _pid} <- ensure_running(agent_id) do
      AgentServer.resolve_approval(agent_id, effect_id, decision, from)
    end
  end

  @spec get_agent(String.t()) :: {:ok, map()} | {:error, :not_found}
  def get_agent(agent_id), do: Store.get_agent(agent_id)

  @spec agent_status(String.t()) :: {:ok, map()} | {:error, term()}
  def agent_status(agent_id) do
    with {:ok, _pid} <- ensure_running(agent_id) do
      {:ok, AgentServer.status(agent_id)}
    end
  end

  @spec list_agents() :: [map()]
  def list_agents, do: Store.list_agents()

  @spec events(String.t(), integer()) :: [map()]
  def events(agent_id, since_seq \\ 0), do: Store.list_events(agent_id, since_seq)

  @spec subscribe(String.t(), keyword()) :: {:ok, [map()]}
  def subscribe(agent_id, opts \\ []), do: EventBus.subscribe(agent_id, opts)

  @spec unsubscribe(String.t()) :: :ok
  def unsubscribe(agent_id), do: EventBus.unsubscribe(agent_id)
end
