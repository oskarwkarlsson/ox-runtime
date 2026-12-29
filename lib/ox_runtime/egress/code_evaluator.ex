defmodule OxRuntime.Egress.CodeEvaluator do
  @moduledoc """
  Zero-capability, ephemeral WebAssembly sandbox for LLM-generated code execution
  (`code.eval` effect).

  Every invocation spins up a fresh Wasmtime Store + Instance with:
  - **ZERO WASI imports** (no filesystem, no sockets, no clock, no host env/IAM/API keys)
  - Hard linear memory cap (`StoreLimits`, default 32 MiB)
  - Hard deterministic fuel cap (kills infinite loops cleanly)
  - Hard wall-clock timeout and output size cap
  - Immediate teardown after returning `{result, logs, fuel_used}`
  """

  alias OxRuntime.ArtifactCache
  alias OxRuntime.Egress.FtlcCompiler
  alias OxRuntime.Wasm.Runner

  @default_runtime "js"
  @default_max_fuel 50_000_000
  @default_max_memory_bytes 32 * 1024 * 1024
  @default_max_wall_ms 2_000
  @default_max_output_bytes 64 * 1024
  @default_max_code_bytes 64 * 1024

  @spec execute(map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(input, grant) when is_map(input) and is_map(grant) do
    runtime =
      case Map.get(input, "runtime", @default_runtime) do
        r when is_binary(r) -> r |> String.trim() |> String.downcase() |> normalize_runtime()
        _ -> :invalid_runtime
      end

    code = Map.get(input, "code")
    eval_input = Map.get(input, "input")
    max_code_bytes = positive_int(Map.get(grant, "max_code_bytes"), @default_max_code_bytes)

    with :ok <- check_runtime(runtime, grant),
         :ok <- check_code(code, max_code_bytes) do
      limits = build_limits(grant)

      case runtime do
        lang when lang in ["cpp", "c"] ->
          FtlcCompiler.execute(lang, code, eval_input, limits, grant)

        _ ->
          case load_evaluator_wasm(runtime) do
            {:ok, %{sha256: sha256, bytes: bytes}} ->
              run_ephemeral(bytes, sha256, limits, %{
                "code" => code,
                "input" => eval_input,
                "now_ms" => System.system_time(:millisecond)
              })

            {:error, reason} ->
              {:error, %{"status" => "error", "reason" => inspect(reason)}}
          end
      end
    else
      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "denied", "reason" => reason}}
    end
  end

  defp normalize_runtime("c++"), do: "cpp"
  defp normalize_runtime("cxx"), do: "cpp"
  defp normalize_runtime("javascript"), do: "js"
  defp normalize_runtime(other), do: other

  defp check_runtime(runtime, grant) do
    allowed =
      grant
      |> Map.get("allow_runtimes", [@default_runtime])
      |> Enum.map(
        &(&1
          |> to_string()
          |> String.trim()
          |> String.downcase()
          |> normalize_runtime())
      )

    if "*" in allowed or runtime in allowed do
      :ok
    else
      {:error, "code.eval runtime #{inspect(runtime)} not in allow_runtimes"}
    end
  end

  defp check_code(code, max_bytes) when is_binary(code) and code != "" do
    if byte_size(code) <= max_bytes do
      :ok
    else
      {:error, "code size (#{byte_size(code)} bytes) exceeds max_code_bytes (#{max_bytes})"}
    end
  end

  defp check_code(_, _), do: {:error, "missing or empty \"code\" string"}

  defp build_limits(grant) do
    policy = Application.get_env(:ox_runtime, :policy, %{})

    %{
      "max_fuel_per_step" =>
        clamp_cap(
          Map.get(grant, "max_fuel"),
          @default_max_fuel,
          policy_cap(policy, :max_fuel_per_step, 200_000_000)
        ),
      "max_memory_bytes" =>
        clamp_cap(
          Map.get(grant, "max_memory_bytes"),
          @default_max_memory_bytes,
          policy_cap(policy, :max_memory_bytes, 134_217_728)
        ),
      "max_step_wall_ms" =>
        clamp_cap(
          Map.get(grant, "max_wall_ms"),
          @default_max_wall_ms,
          policy_cap(policy, :max_step_wall_ms, 5_000)
        ),
      "max_output_bytes" =>
        clamp_cap(
          Map.get(grant, "max_output_bytes"),
          @default_max_output_bytes,
          policy_cap(policy, :max_output_bytes, 4 * 1024 * 1024)
        )
    }
  end

  defp run_ephemeral(bytes, sha256, limits, payload) do
    case Runner.start(bytes, sha256, limits) do
      {:ok, runner} ->
        try do
          case Runner.eval_guest(runner, payload) do
            {:ok, %{result: result, logs: logs, fuel_used: fuel_used}} ->
              {:ok,
               %{
                 "status" => "ok",
                 "result" => result,
                 "logs" => logs,
                 "fuel_used" => fuel_used
               }}

            {:error, {:eval_error, message, logs}} ->
              {:error,
               %{
                 "status" => "error",
                 "reason" => message,
                 "logs" => logs
               }}

            {:error, :fuel_exhausted} ->
              {:error,
               %{
                 "status" => "error",
                 "reason" => "fuel_exhausted"
               }}

            {:error, :wasm_trap} ->
              {:error,
               %{
                 "status" => "error",
                 "reason" => "wasm_trap"
               }}

            {:error, reason} ->
              {:error,
               %{
                 "status" => "error",
                 "reason" => inspect(reason)
               }}
          end
        after
          Runner.stop(runner)
        end

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => "sandbox_start_failed: #{inspect(reason)}"}}
    end
  end

  defp load_evaluator_wasm(runtime) do
    configured =
      Application.get_env(:ox_runtime, :code_evaluators, %{})
      |> Map.get(runtime)

    cond do
      is_binary(configured) and byte_size(configured) == 64 and not File.exists?(configured) ->
        ArtifactCache.get_bytes(configured)

      is_binary(configured) and File.exists?(configured) ->
        register_file(configured)

      true ->
        case discover_evaluator_path(runtime) do
          {:ok, path} -> register_file(path)
          :error -> {:error, {:evaluator_not_found, runtime}}
        end
    end
  end

  defp register_file(path) do
    cache_key = {__MODULE__, :file_cache, path}

    case File.stat(path) do
      {:ok, %File.Stat{mtime: mtime, size: size}} ->
        case :persistent_term.get(cache_key, nil) do
          {^mtime, ^size, sha256} ->
            case ArtifactCache.get_bytes(sha256) do
              {:ok, entry} -> {:ok, entry}
              {:error, _} -> load_and_cache_file(path, mtime, size, cache_key)
            end

          _ ->
            load_and_cache_file(path, mtime, size, cache_key)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp load_and_cache_file(path, mtime, size, cache_key) do
    case File.read(path) do
      {:ok, bytes} ->
        case ArtifactCache.put(bytes) do
          {:ok, sha256} ->
            :persistent_term.put(cache_key, {mtime, size, sha256})
            {:ok, %{sha256: sha256, bytes: bytes}}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp discover_evaluator_path(runtime) do
    candidates = [
      Path.join([Application.app_dir(:ox_runtime, "priv"), "evaluators", "eval_#{runtime}.wasm"]),
      Path.expand(
        "guests/eval_#{runtime}/target/wasm32-unknown-unknown/release/eval_#{runtime}.wasm"
      ),
      "/app/priv/evaluators/eval_#{runtime}.wasm"
    ]

    case Enum.find(candidates, &File.exists?/1) do
      nil -> :error
      path -> {:ok, path}
    end
  end

  defp positive_int(n, _default) when is_integer(n) and n > 0, do: n
  defp positive_int(_, default), do: default

  defp clamp_cap(requested, default, ceiling) do
    val = positive_int(requested, default)
    min(val, ceiling)
  end

  defp policy_cap(policy, key, default) when is_map(policy) do
    Map.get(policy, key) || Map.get(policy, Atom.to_string(key)) || default
  end

  defp policy_cap(_, _key, default), do: default
end
