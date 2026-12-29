defmodule OxRuntime.Gateway.Server do
  @moduledoc """
  Bandit HTTP/1.1 + WebSocket listener hosting `OxRuntime.Gateway.Router`.

  Binds on `api_port` (configured via `:api_port` / `OX_RUNTIME_API_PORT`) and
  `api_ip` (configured via `:api_ip` / `OX_RUNTIME_API_BIND`).
  """

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts \\ []) do
    port = Keyword.get(opts, :port, Application.get_env(:ox_runtime, :api_port, 4000))
    ip = Keyword.get(opts, :ip, parse_ip(Application.get_env(:ox_runtime, :api_ip, "127.0.0.1")))
    id = Keyword.get(opts, :id, __MODULE__)

    bandit_opts = [
      plug: OxRuntime.Gateway.Router,
      scheme: :http,
      ip: ip,
      port: port,
      startup_log: false
    ]

    bandit_opts =
      case Keyword.get(opts, :thousand_island_options) do
        ti when is_list(ti) -> Keyword.put(bandit_opts, :thousand_island_options, ti)
        _ -> bandit_opts
      end

    bandit_opts
    |> Bandit.child_spec()
    |> Map.put(:id, id)
  end

  @doc """
  Starts a gateway server directly (handy for ephemeral `port: 0` tests).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    port = Keyword.get(opts, :port, 0)
    ip = Keyword.get(opts, :ip, {127, 0, 0, 1})

    Bandit.start_link(
      plug: OxRuntime.Gateway.Router,
      scheme: :http,
      ip: ip,
      port: port,
      startup_log: false
    )
  end

  @doc """
  Returns the bound TCP port of a running `Bandit` / `ThousandIsland` server pid.
  """
  @spec port(pid()) :: {:ok, :inet.port_number()} | {:error, term()}
  def port(server_pid) when is_pid(server_pid) do
    case ThousandIsland.listener_info(server_pid) do
      {:ok, {_ip, port}} -> {:ok, port}
      other -> other
    end
  end

  @doc false
  def parse_ip({_, _, _, _} = ip), do: ip
  def parse_ip({_, _, _, _, _, _, _, _} = ip), do: ip
  def parse_ip(:loopback), do: {127, 0, 0, 1}
  def parse_ip(:any), do: {0, 0, 0, 0}

  def parse_ip(str) when is_binary(str) do
    case :inet.parse_address(String.to_charlist(String.trim(str))) do
      {:ok, tuple} -> tuple
      {:error, _} -> {127, 0, 0, 1}
    end
  end

  def parse_ip(_), do: {127, 0, 0, 1}
end
