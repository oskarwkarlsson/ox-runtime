defmodule OxRuntime.Wasm.Runner do
  @moduledoc """
  Executes the step-driven `ox-step-v0` guest ABI inside Wasmex (Wasmtime NIF).

  Each instance gets its own fuel-metered engine/store so runaway guest loops
  and WASM traps fail cleanly without starving schedulers or crashing the VM.
  """

  import Bitwise

  @default_fuel 50_000_000
  @default_timeout_ms 2_000
  @default_memory_bytes 64 * 1024 * 1024
  @default_max_output_bytes 4 * 1024 * 1024

  defstruct [
    :pid,
    :store,
    :memory,
    :fuel_limit,
    :timeout_ms,
    :max_memory_bytes,
    :max_output_bytes,
    :sha256
  ]

  @type t :: %__MODULE__{}

  @spec start(binary(), String.t(), map()) :: {:ok, t()} | {:error, term()}
  def start(wasm_bytes, sha256, limits \\ %{}) when is_binary(wasm_bytes) do
    fuel_limit = Map.get(limits, "max_fuel_per_step", @default_fuel)
    timeout_ms = Map.get(limits, "max_step_wall_ms", @default_timeout_ms)
    max_memory_bytes = Map.get(limits, "max_memory_bytes", @default_memory_bytes)
    max_output_bytes = normalize_max_output_bytes(Map.get(limits, "max_output_bytes"))

    store_limits = %Wasmex.StoreLimits{
      memory_size: max_memory_bytes,
      table_elements: 100_000,
      instances: 1,
      tables: 10,
      memories: 1
    }

    with {:ok, engine, store, module} <- load_store_and_module(wasm_bytes, sha256, store_limits),
         :ok <- Wasmex.StoreOrCaller.set_fuel(store, fuel_limit),
         {:ok, instance} <- Wasmex.Instance.new(store, module, %{}),
         {:ok, pid} <- Wasmex.start_link(%{store: store, module: module, instance: instance}),
         {:ok, memory} <- Wasmex.memory(pid) do
      _ = engine

      {:ok,
       %__MODULE__{
         pid: pid,
         store: store,
         memory: memory,
         fuel_limit: fuel_limit,
         timeout_ms: timeout_ms,
         max_memory_bytes: max_memory_bytes,
         max_output_bytes: max_output_bytes,
         sha256: sha256
       }}
    end
  end

  defp load_store_and_module(wasm_bytes, sha256, store_limits) do
    with {:ok, engine, store, module} <- load_base_module(wasm_bytes, sha256, store_limits),
         {:ok, final_store} <-
           maybe_upgrade_zero_priv_wasi_store(engine, store, module, store_limits) do
      {:ok, engine, final_store, module}
    end
  end

  defp load_base_module(wasm_bytes, sha256, store_limits) do
    case fetch_cached_artifact(sha256) do
      {:ok, %{engine: engine, serialized: serialized}} ->
        with {:ok, store} <- Wasmex.Store.new(store_limits, engine),
             {:ok, module} <- Wasmex.Module.unsafe_deserialize(serialized, engine) do
          {:ok, engine, store, module}
        end

      :miss ->
        with {:ok, engine} <- Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}),
             {:ok, store} <- Wasmex.Store.new(store_limits, engine),
             {:ok, module} <- Wasmex.Module.compile(store, wasm_bytes) do
          {:ok, engine, store, module}
        end
    end
  end

  # Pure guests (`%{}`) run with zero WASI imports. Guests compiled with `ftlc.wasm`
  # import only `wasi_snapshot_preview1`; grant them a zero-privilege WASI store
  # (no preopened dirs, empty env, isolated in-memory pipes) so stdlib allocation works
  # without exposing any host OS capability.
  defp maybe_upgrade_zero_priv_wasi_store(engine, store, module, store_limits) do
    import_namespaces = module |> Wasmex.Module.imports() |> Map.keys()

    case import_namespaces do
      [] ->
        {:ok, store}

      ["wasi_snapshot_preview1"] ->
        with {:ok, stdin} <- Wasmex.Pipe.new(max_size: 0),
             {:ok, stdout} <- Wasmex.Pipe.new(max_size: 0),
             {:ok, stderr} <- Wasmex.Pipe.new(max_size: 0) do
          wasi = %Wasmex.Wasi.WasiOptions{
            stdin: stdin,
            stdout: stdout,
            stderr: stderr,
            args: [],
            env: %{},
            preopen: []
          }

          Wasmex.Store.new_wasi(wasi, store_limits, engine)
        end

      other ->
        {:error, {:disallowed_wasm_imports, other}}
    end
  end

  defp fetch_cached_artifact(sha256) when is_binary(sha256) and byte_size(sha256) == 64 do
    if Process.whereis(OxRuntime.ArtifactCache) do
      case OxRuntime.ArtifactCache.get_engine_and_serialized(sha256) do
        {:ok, entry} -> {:ok, entry}
        _ -> :miss
      end
    else
      :miss
    end
  end

  defp fetch_cached_artifact(_), do: :miss

  defp normalize_max_output_bytes(val) when is_integer(val) and val > 0, do: val
  defp normalize_max_output_bytes(_), do: @default_max_output_bytes

  @spec stop(t() | nil) :: :ok
  def stop(nil), do: :ok

  def stop(%__MODULE__{pid: pid}) when is_pid(pid) do
    stop_pid(pid)
  end

  @spec init_guest(t(), map()) ::
          {:ok, %{state: map(), effects: [map()], fuel_used: non_neg_integer()}}
          | {:error, term()}
  def init_guest(%__MODULE__{} = runner, config_map) when is_map(config_map) do
    config_json = Jason.encode!(config_map)

    with :ok <- reset_fuel(runner),
         {:ok, ptr, len} <- alloc_and_write(runner, config_json),
         {:ok, packed} <- call_with_timeout(runner, "ox_init", [ptr, len]),
         _ <- safe_free(runner, ptr, len),
         {:ok, decoded} <- read_and_decode_output(runner, packed),
         {:ok, fuel_used} <- measure_fuel_used(runner) do
      case decoded do
        %{"ok" => %{"state" => next_state, "effects" => effects}} when is_map(next_state) ->
          case validate_effects(effects) do
            {:ok, valid_effects} ->
              {:ok, %{state: next_state, effects: valid_effects, fuel_used: fuel_used}}

            {:error, reason} ->
              {:error, {:invalid_guest_effects, reason}}
          end

        %{"err" => reason} ->
          {:error, {:guest_error, reason}}

        other ->
          {:error, {:invalid_guest_output, other}}
      end
    end
  end

  @spec step(t(), String.t(), map()) ::
          {:ok, %{state: map(), effects: [map()], fuel_used: non_neg_integer()}}
          | {:error, term()}
  def step(%__MODULE__{} = runner, state_json, event_map)
      when is_binary(state_json) and is_map(event_map) do
    event_json = Jason.encode!(event_map)

    with :ok <- reset_fuel(runner),
         {:ok, s_ptr, s_len} <- alloc_and_write(runner, state_json),
         {:ok, e_ptr, e_len} <- alloc_and_write(runner, event_json),
         {:ok, packed} <- call_with_timeout(runner, "ox_step", [s_ptr, s_len, e_ptr, e_len]),
         _ <- safe_free(runner, s_ptr, s_len),
         _ <- safe_free(runner, e_ptr, e_len),
         {:ok, decoded} <- read_and_decode_output(runner, packed),
         {:ok, fuel_used} <- measure_fuel_used(runner) do
      case decoded do
        %{"ok" => %{"state" => next_state, "effects" => effects}} when is_map(next_state) ->
          case validate_effects(effects) do
            {:ok, valid_effects} ->
              {:ok, %{state: next_state, effects: valid_effects, fuel_used: fuel_used}}

            {:error, reason} ->
              {:error, {:invalid_guest_effects, reason}}
          end

        %{"err" => reason} ->
          {:error, {:guest_error, reason}}

        other ->
          {:error, {:invalid_guest_output, other}}
      end
    end
  end

  @spec migrate(t(), String.t(), String.t()) ::
          {:ok, %{state: map(), fuel_used: non_neg_integer()}} | {:error, term()}
  def migrate(%__MODULE__{} = runner, from_version, state_json)
      when is_binary(from_version) and is_binary(state_json) do
    with :ok <- reset_fuel(runner),
         {:ok, v_ptr, v_len} <- alloc_and_write(runner, from_version),
         {:ok, s_ptr, s_len} <- alloc_and_write(runner, state_json),
         {:ok, packed} <- call_with_timeout(runner, "ox_migrate", [v_ptr, v_len, s_ptr, s_len]),
         _ <- safe_free(runner, v_ptr, v_len),
         _ <- safe_free(runner, s_ptr, s_len),
         {:ok, decoded} <- read_and_decode_output(runner, packed),
         {:ok, fuel_used} <- measure_fuel_used(runner) do
      case decoded do
        %{"ok" => %{"state" => next_state}} ->
          {:ok, %{state: next_state, fuel_used: fuel_used}}

        %{"err" => reason} ->
          {:error, {:guest_error, reason}}

        other ->
          {:error, {:invalid_guest_output, other}}
      end
    end
  end

  @spec eval_guest(t(), map()) ::
          {:ok, %{result: term(), logs: [String.t()], fuel_used: non_neg_integer()}}
          | {:error, term()}
  def eval_guest(%__MODULE__{} = runner, request_map) when is_map(request_map) do
    request_json = Jason.encode!(request_map)

    with :ok <- reset_fuel(runner),
         {:ok, ptr, len} <- alloc_and_write(runner, request_json),
         {:ok, packed} <- call_with_timeout(runner, "ox_eval", [ptr, len]),
         _ <- safe_free(runner, ptr, len),
         {:ok, decoded} <- read_and_decode_output(runner, packed),
         {:ok, fuel_used} <- measure_fuel_used(runner) do
      case decoded do
        %{"ok" => %{"result" => result} = ok_payload} ->
          {:ok,
           %{
             result: result,
             logs: Map.get(ok_payload, "logs", []),
             fuel_used: fuel_used
           }}

        %{"err" => reason} = err_payload ->
          {:error, {:eval_error, reason, Map.get(err_payload, "logs", [])}}

        other ->
          {:error, {:invalid_guest_output, other}}
      end
    end
  end

  @doc """
  Executes a versioned `ox-tool-v0` WebAssembly tool plugin inside a fuel- and
  memory-bounded Wasmtime instance (`ox_tool_call(ptr, len) -> u64`).
  """
  @spec call_tool_guest(t(), map()) ::
          {:ok, %{result: term(), fuel_used: non_neg_integer()}} | {:error, term()}
  def call_tool_guest(%__MODULE__{} = runner, request_map) when is_map(request_map) do
    request_json = Jason.encode!(request_map)

    with :ok <- reset_fuel(runner),
         {:ok, ptr, len} <- alloc_and_write(runner, request_json),
         {:ok, packed} <- call_with_timeout(runner, "ox_tool_call", [ptr, len]),
         _ <- safe_free(runner, ptr, len),
         {:ok, decoded} <- read_and_decode_output(runner, packed),
         {:ok, fuel_used} <- measure_fuel_used(runner) do
      case decoded do
        %{"ok" => result} ->
          {:ok, %{result: result, fuel_used: fuel_used}}

        %{"err" => reason} ->
          {:error, {:tool_error, reason}}

        other ->
          {:error, {:invalid_tool_output, other}}
      end
    end
  end

  @doc """
  Executes a WASI command module (`_start`) inside an isolated, fuel- and
  memory-bounded Wasmtime store with in-memory piped stdio and explicit WASI
  capabilities (zero ambient env, zero preopened dirs unless explicitly passed).
  """
  @spec run_wasi(binary(), String.t(), map(), keyword()) ::
          {:ok,
           %{
             stdout: binary(),
             stderr: binary(),
             exit_code: integer() | nil,
             fuel_used: non_neg_integer(),
             status:
               :ok
               | :wasi_exit
               | :fuel_exhausted
               | :out_of_memory
               | :stack_overflow
               | :wasm_trap
               | :wall_timeout
               | {:wasm_error, term()}
               | {:wasm_exit, term()},
             truncated_stdout: boolean(),
             truncated_stderr: boolean()
           }}
          | {:error, term()}
  def run_wasi(wasm_bytes, sha256, limits \\ %{}, wasi_opts \\ [])
      when is_binary(wasm_bytes) do
    fuel_limit = Map.get(limits, "max_fuel_per_step", @default_fuel)
    timeout_ms = Map.get(limits, "max_step_wall_ms", @default_timeout_ms)
    max_memory_bytes = Map.get(limits, "max_memory_bytes", @default_memory_bytes)
    max_output_bytes = normalize_max_output_bytes(Map.get(limits, "max_output_bytes"))

    stdin_data = Keyword.get(wasi_opts, :stdin, "")
    args = Keyword.get(wasi_opts, :args, ["cell"])
    env = Keyword.get(wasi_opts, :env, %{})
    preopen = Keyword.get(wasi_opts, :preopen, [])
    exit_sentinel = Keyword.get(wasi_opts, :exit_sentinel)

    store_limits = %Wasmex.StoreLimits{
      memory_size: max_memory_bytes,
      table_elements: 100_000,
      instances: 1,
      tables: 10,
      memories: 1
    }

    stdin_limit = byte_size(stdin_data)
    stdout_limit = max_output_bytes

    stderr_limit =
      if is_binary(exit_sentinel) do
        min(max(max_output_bytes * 2, 65_536), 1_048_576)
      else
        max_output_bytes
      end

    with {:ok, stdin_pipe} <- Wasmex.Pipe.new(max_size: stdin_limit),
         {:ok, stdout_pipe} <- Wasmex.Pipe.new(max_size: stdout_limit),
         {:ok, stderr_pipe} <- Wasmex.Pipe.new(max_size: stderr_limit),
         :ok <- write_stdin_pipe(stdin_pipe, stdin_data),
         wasi = %Wasmex.Wasi.WasiOptions{
           stdin: stdin_pipe,
           stdout: stdout_pipe,
           stderr: stderr_pipe,
           args: args,
           env: env,
           preopen: preopen
         },
         {:ok, _engine, store, module} <-
           load_wasi_store_and_module(wasm_bytes, sha256, store_limits, wasi),
         :ok <- Wasmex.StoreOrCaller.set_fuel(store, fuel_limit),
         {:ok, instance} <- Wasmex.Instance.new(store, module, %{}),
         {:ok, pid} <- Wasmex.start_link(%{store: store, module: module, instance: instance}) do
      try do
        status =
          case call_wasi_start(pid, timeout_ms) do
            :ok -> :ok
            {:error, reason} -> reason
          end

        fuel_used =
          case Wasmex.StoreOrCaller.get_fuel(store) do
            {:ok, remaining} -> max(0, fuel_limit - remaining)
            _ -> 0
          end

        {stdout, trunc_out} = read_pipe_bounded(stdout_pipe, max_output_bytes)

        {stderr, trunc_err, exit_code} =
          read_stderr_with_sentinel(stderr_pipe, max_output_bytes, exit_sentinel)

        {:ok,
         %{
           stdout: stdout,
           stderr: stderr,
           exit_code: exit_code,
           fuel_used: fuel_used,
           status: status,
           truncated_stdout: trunc_out,
           truncated_stderr: trunc_err
         }}
      after
        stop_pid(pid)
      end
    end
  end

  defp load_wasi_store_and_module(wasm_bytes, sha256, store_limits, wasi) do
    case fetch_cached_artifact(sha256) do
      {:ok, %{engine: engine, serialized: serialized}} ->
        with {:ok, store} <- Wasmex.Store.new_wasi(wasi, store_limits, engine),
             {:ok, module} <- Wasmex.Module.unsafe_deserialize(serialized, engine) do
          {:ok, engine, store, module}
        end

      :miss ->
        with {:ok, engine} <- Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}),
             {:ok, store} <- Wasmex.Store.new_wasi(wasi, store_limits, engine),
             {:ok, module} <- Wasmex.Module.compile(store, wasm_bytes) do
          {:ok, engine, store, module}
        end
    end
  end

  defp write_stdin_pipe(_pipe, ""), do: :ok

  defp write_stdin_pipe(pipe, data) when is_binary(data) do
    _ = Wasmex.Pipe.write(pipe, data)
    _ = Wasmex.Pipe.seek(pipe, 0)
    :ok
  end

  defp read_pipe_bounded(pipe, max_bytes) do
    _ = Wasmex.Pipe.seek(pipe, 0)
    raw = Wasmex.Pipe.read(pipe) || ""
    truncate_binary(raw, max_bytes)
  end

  defp read_stderr_with_sentinel(pipe, max_bytes, nil) do
    {stderr, trunc?} = read_pipe_bounded(pipe, max_bytes)
    {stderr, trunc?, nil}
  end

  defp read_stderr_with_sentinel(pipe, max_bytes, marker) when is_binary(marker) do
    _ = Wasmex.Pipe.seek(pipe, 0)
    raw = Wasmex.Pipe.read(pipe) || ""

    {clean, exit_code} =
      case :binary.matches(raw, marker) do
        [] ->
          {raw, nil}

        matches ->
          {pos, len} = List.last(matches)
          before = binary_part(raw, 0, pos) |> String.trim_trailing("\n")
          after_marker = binary_part(raw, pos + len, byte_size(raw) - pos - len)

          rc =
            case Integer.parse(String.trim(after_marker)) do
              {n, _} -> n
              :error -> nil
            end

          {before, rc}
      end

    {bounded, trunc?} = truncate_binary(clean, max_bytes)
    {bounded, trunc?, exit_code}
  end

  defp truncate_binary(raw, max_bytes) do
    if byte_size(raw) > max_bytes do
      {binary_part(raw, 0, max_bytes), true}
    else
      {raw, false}
    end
  end

  defp call_wasi_start(pid, timeout_ms) do
    case Wasmex.call_function(pid, "_start", [], timeout_ms) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, classify_wasm_error(reason)}
    end
  catch
    :exit, {:timeout, _} ->
      {:error, :wall_timeout}

    :exit, reason ->
      {:error, {:wasm_exit, reason}}
  end

  defp stop_pid(pid) when is_pid(pid) do
    Process.unlink(pid)

    if Process.alive?(pid) do
      try do
        GenServer.stop(pid, :normal, 500)
      catch
        :exit, {:timeout, _} ->
          Process.exit(pid, :kill)
          :ok

        :exit, _ ->
          :ok
      end
    else
      :ok
    end
  end

  defp validate_effects(effects) when is_list(effects) do
    Enum.reduce_while(effects, {:ok, []}, fn
      %{"kind" => kind} = eff, {:ok, acc} when is_binary(kind) and kind != "" ->
        eff_id = Map.get(eff, "effect_id")
        input = Map.get(eff, "input", %{})

        cond do
          not (is_nil(eff_id) or (is_binary(eff_id) and eff_id != "")) ->
            {:halt, {:error, :invalid_effect_id}}

          not is_map(input) ->
            {:halt, {:error, :invalid_effect_input}}

          true ->
            {:cont, {:ok, [eff | acc]}}
        end

      _bad, _acc ->
        {:halt, {:error, :malformed_effect}}
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp validate_effects(_), do: {:error, :effects_not_a_list}

  # -- Helpers --

  defp reset_fuel(%__MODULE__{store: store, fuel_limit: limit}) do
    Wasmex.StoreOrCaller.set_fuel(store, limit)
  end

  defp measure_fuel_used(%__MODULE__{store: store, fuel_limit: limit}) do
    case Wasmex.StoreOrCaller.get_fuel(store) do
      {:ok, remaining} -> {:ok, max(0, limit - remaining)}
      _ -> {:ok, 0}
    end
  end

  defp alloc_and_write(%__MODULE__{} = runner, binary) do
    len = byte_size(binary)

    if len == 0 do
      {:ok, 0, 0}
    else
      with {:ok, [ptr]} when is_integer(ptr) <- call_with_timeout(runner, "ox_alloc", [len]),
           mem_size <- Wasmex.Memory.size(runner.store, runner.memory),
           true <-
             (is_integer(mem_size) and ptr > 0 and ptr + len <= mem_size) ||
               {:error, :guest_alloc_out_of_bounds},
           :ok <- Wasmex.Memory.write_binary(runner.store, runner.memory, ptr, binary) do
        {:ok, ptr, len}
      else
        {:ok, other} -> {:error, {:invalid_alloc_return, other}}
        err -> err
      end
    end
  end

  defp safe_free(%__MODULE__{}, 0, _len), do: :ok
  defp safe_free(%__MODULE__{}, _ptr, 0), do: :ok

  defp safe_free(%__MODULE__{} = runner, ptr, len) do
    _ = Wasmex.call_function(runner.pid, "ox_free", [ptr, len], runner.timeout_ms)
    :ok
  catch
    _, _ -> :ok
  end

  defp read_and_decode_output(%__MODULE__{} = runner, [packed]) when is_integer(packed) do
    u64 = packed &&& 0xFFFFFFFFFFFFFFFF
    out_ptr = bsr(u64, 32) &&& 0xFFFFFFFF
    out_len = u64 &&& 0xFFFFFFFF

    cond do
      out_ptr == 0 or out_len == 0 ->
        {:error, :empty_guest_output}

      out_len > runner.max_output_bytes ->
        {:error, :guest_output_too_large}

      true ->
        mem_size = Wasmex.Memory.size(runner.store, runner.memory)

        if not is_integer(mem_size) or out_ptr + out_len > mem_size do
          {:error, :guest_output_out_of_bounds}
        else
          with raw when is_binary(raw) <-
                 Wasmex.Memory.read_binary(runner.store, runner.memory, out_ptr, out_len) do
            _ = safe_free(runner, out_ptr, out_len)

            case Jason.decode(raw) do
              {:ok, decoded} -> {:ok, decoded}
              {:error, reason} -> {:error, {:invalid_guest_json, reason, raw}}
            end
          end
        end
    end
  end

  defp read_and_decode_output(_runner, other), do: {:error, {:invalid_guest_return, other}}

  defp call_with_timeout(%__MODULE__{pid: pid, timeout_ms: timeout_ms}, func, args) do
    case Wasmex.call_function(pid, func, args, timeout_ms) do
      {:ok, result} ->
        {:ok, result}

      {:error, reason} ->
        {:error, classify_wasm_error(reason)}
    end
  catch
    :exit, {:timeout, _} ->
      {:error, :wall_timeout}

    :exit, reason ->
      {:error, {:wasm_exit, reason}}
  end

  defp classify_wasm_error(reason) when is_binary(reason) do
    cond do
      String.contains?(reason, "all fuel consumed") or String.contains?(reason, "fuel") ->
        :fuel_exhausted

      String.contains?(reason, "__ftl_out_of_memory") ->
        :out_of_memory

      String.contains?(reason, "call stack exhausted") ->
        :stack_overflow

      String.contains?(reason, "__ftl_exit") ->
        :wasi_exit

      String.contains?(reason, "unreachable") ->
        :wasm_trap

      true ->
        {:wasm_error, reason}
    end
  end

  defp classify_wasm_error(reason), do: {:wasm_error, reason}
end
