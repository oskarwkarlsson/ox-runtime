defmodule OxRuntime.MixProject do
  use Mix.Project

  def project do
    [
      app: :ox_runtime,
      version: "0.1.0",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto, :inets, :ssl],
      mod: {OxRuntime.Application, []}
    ]
  end

  defp deps do
    [
      {:wasmex, "~> 0.18"},
      {:exqlite, "~> 0.44"},
      {:jason, "~> 1.4"},
      {:plug, "~> 1.16"},
      {:bandit, "~> 1.6"},
      {:websock_adapter, "~> 0.5"}
    ]
  end
end
