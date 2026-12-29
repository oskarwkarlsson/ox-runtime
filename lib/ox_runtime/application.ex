defmodule OxRuntime.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    base_children = [
      {Registry, keys: :unique, name: OxRuntime.Registry},
      OxRuntime.EventBus,
      OxRuntime.Store,
      OxRuntime.ArtifactCache,
      OxRuntime.Aws.Credentials,
      OxRuntime.TimerWheel,
      {Task.Supervisor, name: OxRuntime.TaskSupervisor},
      {DynamicSupervisor, strategy: :one_for_one, name: OxRuntime.AgentSupervisor}
    ]

    children =
      base_children
      |> maybe_add(
        Application.get_env(:ox_runtime, :auto_start_transport, true),
        OxRuntime.Transport.UnixSocket
      )
      |> maybe_add(
        Application.get_env(:ox_runtime, :health_port) != nil,
        OxRuntime.HealthServer
      )
      |> maybe_add(
        Application.get_env(:ox_runtime, :api_port) != nil,
        OxRuntime.Gateway.Server
      )

    Supervisor.start_link(children, strategy: :one_for_one, name: OxRuntime.Supervisor)
  end

  @impl true
  def prep_stop(state) do
    # Gracefully drain live agents on SIGTERM (checkpoint state, cancel in-flight tasks,
    # keep durable pending_approvals in SQLite, exit :normal) before stopping Store.
    for {_id, pid, _type, _mods} <- DynamicSupervisor.which_children(OxRuntime.AgentSupervisor),
        is_pid(pid) do
      try do
        GenServer.call(pid, :drain, 2_000)
      catch
        _, _ -> :ok
      end
    end

    state
  end

  defp maybe_add(list, true, child), do: list ++ [child]
  defp maybe_add(list, false, _child), do: list
end
