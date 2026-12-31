defmodule OxRuntime.ArtifactCache do
  @moduledoc """
  Content-addressed `.wasm` artifact store and cache of pre-compiled Wasmex modules.
  """

  use GenServer

  @sha256_regex ~r/\A[0-9a-f]{64}\z/

  @doc false
  def valid_sha256?(sha256) when is_binary(sha256), do: Regex.match?(@sha256_regex, sha256)
  def valid_sha256?(_), do: false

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
          {:ok, %{sha256: String.t(), bytes: binary()}} | {:error, :not_found | :invalid_sha256}
  def get_bytes(sha256, opts \\ []) do
    if valid_sha256?(sha256) do
      server = Keyword.get(opts, :server, __MODULE__)
      GenServer.call(server, {:get_bytes, sha256})
    else
      {:error, :invalid_sha256}
    end
  end

  @spec get_artifact(String.t(), keyword()) ::
          {:ok,
           %{
             sha256: String.t(),
             bytes: binary(),
             engine: Wasmex.Engine.t(),
             serialized: binary() | nil
           }}
          | {:error, :not_found | :invalid_sha256}
  def get_artifact(sha256, opts \\ []) do
    if valid_sha256?(sha256) do
      server = Keyword.get(opts, :server, __MODULE__)
      GenServer.call(server, {:get_artifact, sha256}, 30_000)
    else
      {:error, :invalid_sha256}
    end
  end

  @spec get_engine_and_serialized(String.t(), keyword()) ::
          {:ok, %{engine: Wasmex.Engine.t(), serialized: binary()}}
          | {:error, :not_found | :invalid_sha256}
  def get_engine_and_serialized(sha256, opts \\ []) do
    if valid_sha256?(sha256) do
      server = Keyword.get(opts, :server, __MODULE__)
      GenServer.call(server, {:get_engine_and_serialized, sha256}, 30_000)
    else
      {:error, :invalid_sha256}
    end
  end

  @spec list(keyword()) :: [String.t()]
  def list(opts \\ []) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, :list)
  end

  @spec stats(keyword()) :: %{count: non_neg_integer(), total_bytes: non_neg_integer()}
  def stats(opts \\ []) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, :stats)
  end

  @spec get_compiled(String.t(), keyword()) ::
          {:ok, %{sha256: String.t(), bytes: binary()}} | :miss
  def get_compiled(cache_key, opts \\ []) when is_binary(cache_key) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:get_compiled, cache_key})
  end

  @spec put_compiled(String.t(), binary(), keyword()) ::
          {:ok, %{sha256: String.t(), bytes: binary()}} | {:error, term()}
  def put_compiled(cache_key, wasm_bytes, opts \\ [])
      when is_binary(cache_key) and is_binary(wasm_bytes) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:put_compiled, cache_key, wasm_bytes}, 30_000)
  end

  @impl true
  def init(opts) do
    artifacts_dir =
      Keyword.get(opts, :artifacts_dir) || Application.fetch_env!(:ox_runtime, :artifacts_dir)

    File.mkdir_p!(artifacts_dir)

    case Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}) do
      {:ok, engine} ->
        {:ok,
         %{
           dir: artifacts_dir,
           engine: engine,
           bytes_cache: %{},
           serialized_cache: %{},
           compile_cache: %{},
           compile_order: :queue.new()
         }}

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

    write_res =
      if File.exists?(path) do
        :ok
      else
        tmp = "#{path}.tmp.#{System.unique_integer([:positive])}"

        with :ok <- File.write(tmp, wasm_bytes),
             :ok <- File.rename(tmp, path) do
          :ok
        else
          {:error, reason} ->
            _ = File.rm(tmp)
            {:error, reason}
        end
      end

    case write_res do
      :ok ->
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
         %{
           state
           | bytes_cache: Map.put(cache, sha256, wasm_bytes),
             serialized_cache: next_ser_cache
         }}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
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

  def handle_call(:stats, _from, %{dir: dir} = state) do
    {count, total_bytes} =
      case File.ls(dir) do
        {:ok, files} ->
          files
          |> Enum.filter(&String.ends_with?(&1, ".wasm"))
          |> Enum.reduce({0, 0}, fn fname, {cnt, bytes} ->
            case File.stat(Path.join(dir, fname)) do
              {:ok, %{size: sz}} -> {cnt + 1, bytes + sz}
              _ -> {cnt + 1, bytes}
            end
          end)

        {:error, _} ->
          {0, 0}
      end

    {:reply, %{count: count, total_bytes: total_bytes}, state}
  end

  def handle_call({:get_compiled, cache_key}, _from, state) do
    case Map.fetch(state.compile_cache, cache_key) do
      {:ok, sha256} ->
        case load_bytes(sha256, state) do
          {:ok, bytes, next_state} ->
            {:reply, {:ok, %{sha256: sha256, bytes: bytes}}, next_state}

          {:error, _reason, next_state} ->
            {:reply, :miss,
             %{next_state | compile_cache: Map.delete(state.compile_cache, cache_key)}}
        end

      :error ->
        {:reply, :miss, state}
    end
  end

  def handle_call({:put_compiled, cache_key, wasm_bytes}, _from, state) do
    sha256 =
      :crypto.hash(:sha256, wasm_bytes)
      |> Base.encode16(case: :lower)

    next_ser_cache =
      if Map.has_key?(state.serialized_cache, sha256) do
        state.serialized_cache
      else
        case Wasmex.Engine.precompile_module(state.engine, wasm_bytes) do
          {:ok, serialized} -> Map.put(state.serialized_cache, sha256, serialized)
          {:error, _} -> state.serialized_cache
        end
      end

    {compile_cache, compile_order, bytes_cache, ser_cache} =
      record_compiled_entry(
        state.compile_cache,
        state.compile_order,
        Map.put(state.bytes_cache, sha256, wasm_bytes),
        next_ser_cache,
        cache_key,
        sha256
      )

    {:reply, {:ok, %{sha256: sha256, bytes: wasm_bytes}},
     %{
       state
       | bytes_cache: bytes_cache,
         serialized_cache: ser_cache,
         compile_cache: compile_cache,
         compile_order: compile_order
     }}
  end

  defp record_compiled_entry(compile_cache, compile_order, bytes_cache, ser_cache, key, sha256) do
    if Map.has_key?(compile_cache, key) do
      {Map.put(compile_cache, key, sha256), compile_order, bytes_cache, ser_cache}
    else
      compile_cache = Map.put(compile_cache, key, sha256)
      compile_order = :queue.in(key, compile_order)

      if map_size(compile_cache) > 256 do
        case :queue.out(compile_order) do
          {{:value, oldest_key}, rest_order} ->
            {evicted_sha, trimmed_cache} = Map.pop(compile_cache, oldest_key)
            still_used? = evicted_sha in Map.values(trimmed_cache)

            if still_used? or is_nil(evicted_sha) do
              {trimmed_cache, rest_order, bytes_cache, ser_cache}
            else
              {trimmed_cache, rest_order, Map.delete(bytes_cache, evicted_sha),
               Map.delete(ser_cache, evicted_sha)}
            end

          {:empty, _} ->
            {compile_cache, compile_order, bytes_cache, ser_cache}
        end
      else
        {compile_cache, compile_order, bytes_cache, ser_cache}
      end
    end
  end

  defp load_bytes(sha256, %{dir: dir, bytes_cache: cache} = state) do
    if not valid_sha256?(sha256) do
      {:error, :invalid_sha256, state}
    else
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
