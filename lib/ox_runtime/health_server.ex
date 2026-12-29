defmodule OxRuntime.HealthServer do
  @moduledoc """
  Minimal zero-dependency HTTP/1.1 probe listener for Kubernetes liveness and
  readiness checks. Exposes ONLY `GET /healthz` and `GET /readyz`—no control or
  mutation endpoints are exposed over HTTP.
  """

  use GenServer

  require Logger

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  def port(server \\ __MODULE__) do
    GenServer.call(server, :port)
  end

  @impl true
  def init(opts) do
    port = Keyword.get(opts, :port) || Application.get_env(:ox_runtime, :health_port, 8080)

    listen_opts = [
      :binary,
      packet: :raw,
      active: false,
      reuseaddr: true
    ]

    case :gen_tcp.listen(port, listen_opts) do
      {:ok, listen_socket} ->
        {:ok, actual_port} = :inet.port(listen_socket)
        acceptor = spawn_link(fn -> accept_loop(listen_socket) end)
        {:ok, %{port: actual_port, listen_socket: listen_socket, acceptor: acceptor}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  @impl true
  def terminate(_reason, %{listen_socket: sock}) do
    :gen_tcp.close(sock)
    :ok
  end

  defp accept_loop(listen_socket) do
    case :gen_tcp.accept(listen_socket) do
      {:ok, sock} ->
        Task.start(fn -> handle_conn(sock) end)
        accept_loop(listen_socket)

      {:error, :closed} ->
        :ok

      {:error, reason} ->
        Logger.warning("ox_runtime health accept error: #{inspect(reason)}")
        :timer.sleep(50)
        accept_loop(listen_socket)
    end
  end

  defp handle_conn(sock) do
    try do
      case :gen_tcp.recv(sock, 0, 2_000) do
        {:ok, req} ->
          {status, body} = route(req)

          resp = [
            "HTTP/1.1 ",
            status,
            "\r\ncontent-type: application/json\r\ncontent-length: ",
            Integer.to_string(byte_size(body)),
            "\r\nconnection: close\r\n\r\n",
            body
          ]

          _ = :gen_tcp.send(sock, resp)

        _ ->
          :ok
      end
    after
      :gen_tcp.close(sock)
    end
  end

  defp route(req) do
    first_line = req |> String.split("\r\n", parts: 2) |> hd()

    case String.split(first_line, " ") do
      ["GET", "/healthz" | _] ->
        {"200 OK", ~s({"ok":true,"status":"alive"})}

      ["GET", "/readyz" | _] ->
        if ready?() do
          {"200 OK", ~s({"ok":true,"status":"ready"})}
        else
          {"503 Service Unavailable", ~s({"ok":false,"status":"not_ready"})}
        end

      _ ->
        {"404 Not Found", ~s({"ok":false,"error":"not_found"})}
    end
  end

  defp ready? do
    base_alive? =
      Enum.all?(
        [
          OxRuntime.Store,
          OxRuntime.ArtifactCache,
          OxRuntime.AgentSupervisor,
          OxRuntime.Aws.Credentials
        ],
        fn name -> is_pid(Process.whereis(name)) end
      )

    transport_ok? =
      if Application.get_env(:ox_runtime, :auto_start_transport, true) do
        is_pid(Process.whereis(OxRuntime.Transport.UnixSocket))
      else
        true
      end

    base_alive? and transport_ok? and store_responsive?()
  end

  defp store_responsive? do
    try do
      is_list(OxRuntime.Store.list_agents())
    rescue
      _ -> false
    catch
      _, _ -> false
    end
  end
end
