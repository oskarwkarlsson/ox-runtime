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
      OxRuntime.TimerWheel,
      {DynamicSupervisor, strategy: :one_for_one, name: OxRuntime.AgentSupervisor}
    ]

    children =
      if Application.get_env(:ox_runtime, :auto_start_transport, true) do
        base_children ++ [OxRuntime.Transport.UnixSocket]
      else
        base_children
      end

    Supervisor.start_link(children, strategy: :one_for_one, name: OxRuntime.Supervisor)
  end
end
