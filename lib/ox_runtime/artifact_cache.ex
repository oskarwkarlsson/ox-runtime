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

  @spec get_artifact(String.t(), keyword()) ::
          {:ok,
           %{
             sha256: String.t(),
             bytes: binary(),
             engine: Wasmex.Engine.t(),
             serialized: binary() | nil
           }}
          | {:error, :not_found}
  def get_artifact(sha256, opts \\ []) when is_binary(sha256) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:get_artifact, sha256}, 30_000)
  end

  @spec get_engine_and_serialized(String.t(), keyword()) ::
          {:ok, %{engine: Wasmex.Engine.t(), serialized: binary()}} | {:error, :not_found}
  def get_engine_and_serialized(sha256, opts \\ []) when is_binary(sha256) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:get_engine_and_serialized, sha256}, 30_000)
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

    case Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}) do
      {:ok, engine} ->
        {:ok, %{dir: artifacts_dir, engine: engine, bytes_cache: %{}, serialized_cache: %{}}}

      {:error, reason} ->
        {:stop, {:wasmex_engine_init_failed, reason}}
    end
  end

  @impl true
  def handle_call(
        {:put, wasm_bytes},
        _from,
        %{dir: dir, engine: engine, bytes_cache: cache, serialized_cache: ser_cache} = state
      ) do
    sha256 =
      :crypto.hash(:sha256, wasm_bytes)
      |> Base.encode16(case: :lower)

    path = Path.join(dir, "#{sha256}.wasm")

    unless File.exists?(path) do
      tmp = "#{path}.tmp.#{System.unique_integer([:positive])}"
      File.write!(tmp, wasm_bytes)
      File.rename!(tmp, path)
    end

    next_ser_cache =
      if Map.has_key?(ser_cache, sha256) do
        ser_cache
      else
        case Wasmex.Engine.precompile_module(engine, wasm_bytes) do
          {:ok, serialized} -> Map.put(ser_cache, sha256, serialized)
          {:error, _} -> ser_cache
        end
      end

    {:reply, {:ok, sha256},
     %{state | bytes_cache: Map.put(cache, sha256, wasm_bytes), serialized_cache: next_ser_cache}}
  end

  def handle_call({:get_bytes, sha256}, _from, state) do
    case load_bytes(sha256, state) do
      {:ok, bytes, next_state} ->
        {:reply, {:ok, %{sha256: sha256, bytes: bytes}}, next_state}

      {:error, reason, next_state} ->
        {:reply, {:error, reason}, next_state}
    end
  end

  def handle_call({:get_artifact, sha256}, _from, state) do
    case load_bytes(sha256, state) do
      {:ok, bytes, state_with_bytes} ->
        {serialized, next_state} = ensure_serialized(sha256, bytes, state_with_bytes)

        {:reply,
         {:ok,
          %{sha256: sha256, bytes: bytes, engine: next_state.engine, serialized: serialized}},
         next_state}

      {:error, reason, next_state} ->
        {:reply, {:error, reason}, next_state}
    end
  end

  def handle_call({:get_engine_and_serialized, sha256}, _from, state) do
    case Map.fetch(state.serialized_cache, sha256) do
      {:ok, serialized} ->
        {:reply, {:ok, %{engine: state.engine, serialized: serialized}}, state}

      :error ->
        case load_bytes(sha256, state) do
          {:ok, bytes, state_with_bytes} ->
            case ensure_serialized(sha256, bytes, state_with_bytes) do
              {nil, next_state} ->
                {:reply, {:error, :not_found}, next_state}

              {serialized, next_state} ->
                {:reply, {:ok, %{engine: next_state.engine, serialized: serialized}}, next_state}
            end

          {:error, _reason, next_state} ->
            {:reply, {:error, :not_found}, next_state}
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

  defp load_bytes(sha256, %{dir: dir, bytes_cache: cache} = state) do
    case Map.fetch(cache, sha256) do
      {:ok, bytes} ->
        {:ok, bytes, state}

      :error ->
        path = Path.join(dir, "#{sha256}.wasm")

        case File.read(path) do
          {:ok, bytes} ->
            {:ok, bytes, %{state | bytes_cache: Map.put(cache, sha256, bytes)}}

          {:error, :enoent} ->
            {:error, :not_found, state}

          {:error, reason} ->
            {:error, reason, state}
        end
    end
  end

  defp ensure_serialized(sha256, bytes, %{engine: engine, serialized_cache: ser_cache} = state) do
    case Map.fetch(ser_cache, sha256) do
      {:ok, serialized} ->
        {serialized, state}

      :error ->
        case Wasmex.Engine.precompile_module(engine, bytes) do
          {:ok, serialized} ->
            {serialized, %{state | serialized_cache: Map.put(ser_cache, sha256, serialized)}}

          {:error, _} ->
            {nil, state}
        end
    end
  end
end
