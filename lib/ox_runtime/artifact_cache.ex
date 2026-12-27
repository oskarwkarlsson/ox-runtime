defmodule OxRuntime.ArtifactCache do
  @moduledoc """
  Content-addressed `.wasm` artifact store and cache of pre-compiled Wasmex modules.
  """

  use GenServer

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec put(binary(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def put(wasm_bytes, opts \\ []) when is_binary(wasm_bytes) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:put, wasm_bytes}, 30_000)
  end

  @spec get_bytes(String.t(), keyword()) ::
          {:ok, %{sha256: String.t(), bytes: binary()}} | {:error, :not_found}
  def get_bytes(sha256, opts \\ []) when is_binary(sha256) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:get_bytes, sha256})
  end

  @spec list(keyword()) :: [String.t()]
  def list(opts \\ []) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, :list)
  end

  @impl true
  def init(opts) do
    artifacts_dir =
      Keyword.get(opts, :artifacts_dir) || Application.fetch_env!(:ox_runtime, :artifacts_dir)

    File.mkdir_p!(artifacts_dir)
    {:ok, %{dir: artifacts_dir, bytes_cache: %{}}}
  end

  @impl true
  def handle_call({:put, wasm_bytes}, _from, %{dir: dir, bytes_cache: cache} = state) do
    sha256 =
      :crypto.hash(:sha256, wasm_bytes)
      |> Base.encode16(case: :lower)

    path = Path.join(dir, "#{sha256}.wasm")

    unless File.exists?(path) do
      tmp = "#{path}.tmp.#{System.unique_integer([:positive])}"
      File.write!(tmp, wasm_bytes)
      File.rename!(tmp, path)
    end

    {:reply, {:ok, sha256}, %{state | bytes_cache: Map.put(cache, sha256, wasm_bytes)}}
  end

  def handle_call({:get_bytes, sha256}, _from, %{dir: dir, bytes_cache: cache} = state) do
    case Map.fetch(cache, sha256) do
      {:ok, bytes} ->
        {:reply, {:ok, %{sha256: sha256, bytes: bytes}}, state}

      :error ->
        path = Path.join(dir, "#{sha256}.wasm")

        case File.read(path) do
          {:ok, bytes} ->
            {:reply, {:ok, %{sha256: sha256, bytes: bytes}},
             %{state | bytes_cache: Map.put(cache, sha256, bytes)}}

          {:error, :enoent} ->
            {:reply, {:error, :not_found}, state}

          {:error, reason} ->
            {:reply, {:error, reason}, state}
        end
    end
  end

  def handle_call(:list, _from, %{dir: dir} = state) do
    hashes =
      case File.ls(dir) do
        {:ok, files} ->
          files
          |> Enum.filter(&String.ends_with?(&1, ".wasm"))
          |> Enum.map(&String.trim_trailing(&1, ".wasm"))
          |> Enum.sort()

        {:error, _} ->
          []
      end

    {:reply, hashes, state}
  end
end
