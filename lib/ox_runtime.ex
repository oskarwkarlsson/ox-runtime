defmodule OxRuntime do
  @moduledoc """
  Public API facade for `ox-runtime`: a minimal BEAM + WASM runtime for
  long-lived, sandboxed, machine-agnostic LLM agents.
  """

  alias OxRuntime.{
    AgentServer,
    ArtifactCache,
    Channels,
    EventBus,
    ID,
    Packages,
    Presets,
    Store,
    TimerWheel
  }

  # -- Packages & Skills Facade --

  @spec publish_package(map(), String.t()) ::
          {:ok, :created | :unchanged, map()} | {:error, term()}
  def publish_package(params, principal \\ "operator:local") do
    Packages.publish(params, principal)
  end

  @spec list_packages(keyword()) :: [map()]
  def list_packages(opts \\ []), do: Packages.list(opts)

  @spec get_package(String.t(), String.t()) :: {:ok, map()} | {:error, :not_found}
  def get_package(kind, name), do: Packages.get(kind, name)

  @spec promote_package_alias(String.t(), String.t(), String.t(), String.t(), String.t()) ::
          {:ok, map()} | {:error, term()}
  def promote_package_alias(kind, name, alias_name, version, principal \\ "operator:local") do
    Packages.promote_alias(kind, name, alias_name, version, principal)
  end

  @spec delete_package_alias(String.t(), String.t(), String.t(), keyword()) ::
          :ok | {:error, term()}
  def delete_package_alias(kind, name, alias_name, opts \\ []) do
    Packages.delete_alias(kind, name, alias_name, opts)
  end

  @spec list_agent_packages(String.t()) :: [map()]
  def list_agent_packages(agent_id), do: Packages.list_for_agent(agent_id)

  @spec attach_package(String.t(), map(), String.t()) :: {:ok, map()} | {:error, term()}
  def attach_package(agent_ref, params, principal \\ "operator:local") do
    Packages.attach_to_agent(agent_ref, params, principal)
  end

  @spec detach_package(String.t(), String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def detach_package(agent_ref, kind, name, principal \\ "operator:local") do
    Packages.detach_from_agent(agent_ref, kind, name, principal)
  end

  # -- Channel Facade --

  @spec create_channel(map(), String.t()) :: {:ok, map()} | {:error, term()}
  def create_channel(params, principal \\ "operator:local") do
    Channels.create(params, principal)
  end

  @spec list_channels(String.t()) :: [map()]
  def list_channels(principal \\ "operator:local") do
    Channels.list_for_principal(principal)
  end

  @spec post_channel_message(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def post_channel_message(channel_ref, principal, text, opts \\ []) do
    Channels.post_human_message(channel_ref, principal, text, opts)
  end

  @spec add_channel_member(String.t(), String.t(), map(), String.t()) ::
          {:ok, map()} | {:error, term()}
  def add_channel_member(channel_ref, member_ref, opts \\ %{}, principal \\ "operator:local") do
    Channels.add_member(channel_ref, member_ref, opts, principal)
  end

  @spec put_artifact(binary()) :: {:ok, String.t()} | {:error, term()}
  def put_artifact(wasm_bytes) when is_binary(wasm_bytes) do
    ArtifactCache.put(wasm_bytes)
  end

  @spec spawn_agent(map(), map(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def spawn_agent(spec, init_config \\ %{}, opts \\ []) when is_map(spec) do
    with {:ok, spec} <- OxRuntime.Policy.clamp_spec(spec) do
      agent_id = Map.get(spec, "agent_id") || ID.generate("agt")
      spec = Map.put(spec, "agent_id", agent_id)

      child_spec = %{
        id: agent_id,
        start: {AgentServer, :start_link, [{agent_id, {:spawn, spec, init_config, opts}}]},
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
            _ = TimerWheel.cancel_all(agent_id)
            _ = Store.delete_approvals_for_agent(agent_id)
            _ = Store.delete_agent_packages_for_agent(agent_id)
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

  @doc """
  Creates a named agent from a high-level preset + prompt payload using the
  built-in `chat_agent.wasm` template (no manual WASM upload required).
  Rejects duplicate active agent names so name lookup remains unambiguous.
  """
  @spec create_agent(map()) ::
          {:ok, %{agent_id: String.t(), name: String.t(), spec: map()}} | {:error, term()}
  def create_agent(params) when is_map(params) do
    with {:ok, {spec, init_config}} <- Presets.build(params),
         :ok <- ensure_name_available(spec["name"]),
         {:ok, agent_id} <- spawn_agent(spec, init_config, unique_name: true) do
      {:ok, %{agent_id: agent_id, name: spec["name"], spec: spec}}
    end
  end

  defp ensure_name_available(name) when is_binary(name) do
    case Store.get_agent_by_name(name) do
      {:ok, %{status: status}} when status != "terminated" ->
        {:error, :name_already_in_use}

      _ ->
        :ok
    end
  end

  @doc """
  Read-only status lookup that does NOT wake hibernated agents and works for
  terminated agents. Shared across REST, WebSocket, and UDS status endpoints.
  """
  @spec read_agent_status(String.t()) :: {:ok, map()} | {:error, :not_found}
  def read_agent_status(id_or_name) when is_binary(id_or_name) do
    case resolve_agent(id_or_name) do
      {:error, :not_found} ->
        {:error, :not_found}

      {:ok, agent} ->
        agent_id = agent.agent_id

        case fetch_live_status(agent_id) do
          {:ok, status} ->
            {:ok, Map.put(status, :name, agent.name)}

          :not_running ->
            cp_state =
              case Store.get_checkpoint(agent_id) do
                {:ok, cp} ->
                  case Jason.decode(cp.state_json) do
                    {:ok, decoded} -> decoded
                    _ -> nil
                  end

                _ ->
                  nil
              end

            approvals = agent_id |> Store.list_approvals() |> Enum.map(& &1["effect_id"])
            metrics = Store.agent_metrics(agent_id)

            {:ok,
             %{
               agent_id: agent.agent_id,
               name: agent.name,
               status: agent.status,
               artifact_sha256: agent.artifact_sha256,
               artifact_version: agent.artifact_version,
               seq: agent.last_seq,
               state: cp_state,
               pending_approvals: approvals,
               in_flight_effects: [],
               queued_messages: 0,
               spent_usd: metrics.spent_usd,
               spawned_children: metrics.spawned_children,
               parent_agent_id: Map.get(agent.spec, "parent_agent_id"),
               spawn_depth: Map.get(agent.spec, "spawn_depth", 0)
             }}
        end
    end
  end

  defp fetch_live_status(agent_id) do
    case Registry.lookup(OxRuntime.Registry, agent_id) do
      [{_pid, _}] ->
        try do
          {:ok, AgentServer.status(agent_id)}
        catch
          :exit, _ -> :not_running
        end

      [] ->
        :not_running
    end
  end

  @doc """
  Resolves either an exact `agent_id` (`agt_...`) or a human-friendly agent name.
  """
  @spec resolve_agent(String.t()) :: {:ok, map()} | {:error, :not_found}
  def resolve_agent(id_or_name) when is_binary(id_or_name) do
    case Store.get_agent(id_or_name) do
      {:ok, agent} -> {:ok, agent}
      {:error, :not_found} -> Store.get_agent_by_name(id_or_name)
    end
  end

  def resolve_agent(_), do: {:error, :not_found}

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
