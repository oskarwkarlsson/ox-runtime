defmodule OxRuntime.Transport.UnixSocket do
  @moduledoc """
  Local Unix Domain Socket server carrying newline-delimited JSON (NDJSON) frames
  per `docs/protocol.md`.

  Socket permissions are restricted to `0600` (owner-only). Multiple concurrent
  clients (terminal chat CLI, Herdr adapters, scripts) can attach to the same
  agent simultaneously using the exact same wire protocol.
  """

  use GenServer

  require Logger

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  def socket_path(server \\ __MODULE__) do
    GenServer.call(server, :socket_path)
  end

  @impl true
  def init(opts) do
    path =
      Keyword.get(opts, :socket_path) ||
        Application.get_env(:ox_runtime, :socket_path) ||
        Path.join(Application.fetch_env!(:ox_runtime, :data_dir), "runtime.sock")

    path |> Path.dirname() |> File.mkdir_p!()
    File.rm(path)

    listen_opts = [
      :binary,
      packet: :raw,
      active: false,
      reuseaddr: true,
      ifaddr: {:local, String.to_charlist(path)}
    ]

    case :gen_tcp.listen(0, listen_opts) do
      {:ok, listen_socket} ->
        :ok = File.chmod(path, 0o600)
        acceptor = spawn_link(fn -> accept_loop(listen_socket) end)
        {:ok, %{socket_path: path, listen_socket: listen_socket, acceptor: acceptor}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:socket_path, _from, state) do
    {:reply, state.socket_path, state}
  end

  @impl true
  def terminate(_reason, %{listen_socket: sock, socket_path: path}) do
    :gen_tcp.close(sock)
    File.rm(path)
    :ok
  end

  defp accept_loop(listen_socket) do
    case :gen_tcp.accept(listen_socket) do
      {:ok, client_socket} ->
        {:ok, pid} = OxRuntime.Transport.Connection.start(client_socket)
        :ok = :gen_tcp.controlling_process(client_socket, pid)
        send(pid, :activate)
        accept_loop(listen_socket)

      {:error, :closed} ->
        :ok

      {:error, reason} ->
        Logger.warning("ox_runtime UDS accept error: #{inspect(reason)}")
        :timer.sleep(50)
        accept_loop(listen_socket)
    end
  end
end
