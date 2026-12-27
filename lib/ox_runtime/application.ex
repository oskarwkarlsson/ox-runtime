defmodule OxRuntime.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Registry, keys: :unique, name: OxRuntime.Registry},
      OxRuntime.EventBus,
      OxRuntime.Store,
      OxRuntime.ArtifactCache,
      OxRuntime.TimerWheel,
      {DynamicSupervisor, strategy: :one_for_one, name: OxRuntime.AgentSupervisor}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: OxRuntime.Supervisor)
  end
end
