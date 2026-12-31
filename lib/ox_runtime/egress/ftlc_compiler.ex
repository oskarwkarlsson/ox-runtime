defmodule OxRuntime.Egress.FtlcCompiler do
  @moduledoc """
  Double-sandboxed C23 / C++23 Code Mode compiler & executor powered by
  self-hosted `ftlc.wasm` (`wasm32-wasi`) running inside Wasmtime (`Wasmex`).

  Security model (zero host subprocesses):
  1. **Compile sandbox (`ftlc.wasm`):** Precompiled once in `ArtifactCache`,
     invoked inside a fresh fuel- and memory-bounded Wasmtime WASI store whose
     ONLY preopened directory is an ephemeral empty `/work` scratch dir
     containing the snippet source file (`cell.cpp` or `cell.c`), with `env: %{}`
     (zero host secrets/API keys/IAM) and defense-in-depth directive checks.
  2. **Execution sandbox (`cell.wasm`):** Compiled output is content-addressed
     in `ArtifactCache` (so repeat executions skip compilation completely) and
     executed in a second Wasmtime WASI store with `preopen: []` (zero
     filesystem), `env: %{}`, in-memory stdio pipes, fuel cap, memory cap, and
     wall-clock timeout.
  """

  alias OxRuntime.ArtifactCache
  alias OxRuntime.Wasm.Runner

  @default_compile_fuel 2_000_000_000
  @default_compile_memory_bytes 256 * 1024 * 1024
  @default_compile_wall_ms 5_000
  @default_compile_diag_bytes 64 * 1024
  @default_max_compiled_wasm_bytes 4 * 1024 * 1024
  @default_max_agent_code_bytes 128 * 1024
  @required_agent_exports ~w(memory ox_alloc ox_free ox_init ox_step ox_migrate)

  @cpp_prelude """
  #include <algorithm>
  #include <array>
  #include <cmath>
  #include <cstdint>
  #include <cstdio>
  #include <cstdlib>
  #include <cstring>
  #include <exception>
  #include <iomanip>
  #include <iostream>
  #include <map>
  #include <numeric>
  #include <optional>
  #include <set>
  #include <sstream>
  #include <stdexcept>
  #include <string>
  #include <tuple>
  #include <unordered_map>
  #include <vector>
  static std::string __ox_read_stdin() {
    std::string s;
    char buf[4096];
    while (size_t n = std::fread(buf, 1, sizeof(buf), stdin)) {
      s.append(buf, n);
    }
    return s;
  }
  """

  @c_prelude """
  #include <math.h>
  #include <stdbool.h>
  #include <stdint.h>
  #include <stdio.h>
  #include <stdlib.h>
  #include <string.h>
  """

  @doc """
  Compiles and executes a C++23 (`"cpp"`) or C23 (`"c"`) code snippet inside
  double-sandboxed Wasmtime instances.
  """
  @spec execute(String.t(), String.t(), term(), map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(lang, code, eval_input, exec_limits, grant)
      when lang in ["cpp", "c"] and is_binary(code) do
    with :ok <- validate_source(code),
         {:ok, compiler} <- load_ftlc_wasm(),
         {:ok, wrapped_source, filename, std_flag} <- wrap_source(lang, code),
         {:ok, compiled, compile_meta} <-
           compile_or_cached(compiler, lang, filename, std_flag, wrapped_source, grant) do
      run_compiled_wasm(compiled, eval_input, exec_limits, compile_meta)
    else
      {:error, %{"status" => _} = err_map} ->
        {:error, err_map}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

  @doc """
  Compiles C++23 (`"cpp"`) or C23 (`"c"`) source implementing the `ox-step-v0`
  ABI inside sandboxed `ftlc.wasm`, verifies all required guest exports and
  zero/WASI-only imports, persists the content-addressed `.wasm` artifact in
  `ArtifactCache`, and returns its `sha256` ready for `actor.spawn`.
  """
  @spec compile_agent(map(), map()) :: {:ok, map()} | {:error, map()}
  def compile_agent(input, grant \\ %{}) when is_map(input) and is_map(grant) do
    lang =
      case Map.get(input, "runtime", "cpp") do
        r when is_binary(r) -> r |> String.trim() |> String.downcase() |> normalize_lang()
        _ -> :invalid_runtime
      end

    code = Map.get(input, "code")

    max_code_bytes =
      clamp_cap(Map.get(grant, "max_code_bytes"), @default_max_agent_code_bytes, 1_048_576)

    with :ok <- check_agent_lang(lang, grant),
         :ok <- check_agent_code(code, max_code_bytes),
         :ok <- validate_source(code),
         {:ok, compiler} <- load_ftlc_wasm(),
         {:ok, wasm_bytes, compile_ms} <- compile_agent_source(compiler, lang, code, grant),
         :ok <- validate_agent_wasm_abi(wasm_bytes),
         {:ok, sha256} <- ArtifactCache.put(wasm_bytes) do
      {:ok,
       %{
         "status" => "ok",
         "sha256" => sha256,
         "bytes" => byte_size(wasm_bytes),
         "abi" => "ox-step-v0",
         "runtime" => lang,
         "compile_ms" => compile_ms
       }}
    else
      {:error, %{"status" => _} = err_map} ->
        {:error, err_map}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

  defp normalize_lang("c++"), do: "cpp"
  defp normalize_lang("cxx"), do: "cpp"
  defp normalize_lang(other), do: other

  defp check_agent_lang(lang, grant) when lang in ["cpp", "c"] do
    allowed =
      grant
      |> Map.get("allow_runtimes", ["cpp", "c"])
      |> Enum.map(&(&1 |> to_string() |> String.trim() |> String.downcase() |> normalize_lang()))

    if "*" in allowed or lang in allowed do
      :ok
    else
      {:error, "wasm.compile runtime #{inspect(lang)} not in allow_runtimes"}
    end
  end

  defp check_agent_lang(other, _grant) do
    {:error, "unsupported wasm.compile runtime #{inspect(other)} (expected \"cpp\" or \"c\")"}
  end

  defp check_agent_code(code, max_bytes) when is_binary(code) and code != "" do
    if byte_size(code) <= max_bytes do
      :ok
    else
      {:error, "code size (#{byte_size(code)} bytes) exceeds max_code_bytes (#{max_bytes})"}
    end
  end

  defp check_agent_code(_, _), do: {:error, "missing or empty \"code\" string"}

  defp compile_agent_source(compiler, lang, code, grant) do
    {filename, std_flag} =
      case lang do
        "c" -> {"agent.c", "-std=c23"}
        _ -> {"agent.cpp", "-std=c++23"}
      end

    # Ensure a dummy main() exists if the guest only defines ox_* exports so ftlc links cleanly.
    source =
      if Regex.match?(~r/\bint\s+main\s*\(/, code) do
        code
      else
        code <> "\nint main(void) { return 0; }\n"
      end

    tmp_dir =
      Path.join(
        System.tmp_dir!(),
        "ox_ftlc_agent_#{System.unique_integer([:positive])}_#{:erlang.phash2(self())}"
      )

    File.mkdir_p!(tmp_dir)
    src_path = Path.join(tmp_dir, filename)
    out_path = Path.join(tmp_dir, "agent.wasm")

    try do
      File.write!(src_path, source)
      t0 = System.monotonic_time(:millisecond)

      compile_limits = %{
        "max_fuel_per_step" =>
          clamp_cap(Map.get(grant, "max_compile_fuel"), @default_compile_fuel, 4_000_000_000),
        "max_memory_bytes" => @default_compile_memory_bytes,
        "max_step_wall_ms" =>
          clamp_cap(Map.get(grant, "max_compile_wall_ms"), @default_compile_wall_ms, 15_000),
        "max_output_bytes" => @default_compile_diag_bytes
      }

      wasi_opts = [
        args: [
          "ftlc",
          "--diagnostics-format=json",
          std_flag,
          "-O2",
          "/work/#{filename}",
          "-o",
          "/work/agent.wasm"
        ],
        env: %{},
        preopen: [%Wasmex.Wasi.PreopenOptions{path: tmp_dir, alias: "/work"}]
      ]

      case Runner.run_wasi(compiler.bytes, compiler.sha256, compile_limits, wasi_opts) do
        {:ok, res} ->
          compile_ms = System.monotonic_time(:millisecond) - t0

          max_wasm_bytes =
            clamp_cap(
              Map.get(grant, "max_compiled_wasm_bytes"),
              @default_max_compiled_wasm_bytes,
              @default_max_compiled_wasm_bytes
            )

          cond do
            res.status in [:fuel_exhausted, :out_of_memory, :stack_overflow, :wall_timeout] ->
              {:error,
               %{
                 "status" => "error",
                 "compile_failed" => true,
                 "reason" => "compile_#{res.status}",
                 "compile_ms" => compile_ms
               }}

            File.exists?(out_path) ->
              case File.stat(out_path) do
                {:ok, %File.Stat{size: size}} when size > max_wasm_bytes ->
                  {:error,
                   %{
                     "status" => "error",
                     "compile_failed" => true,
                     "reason" =>
                       "compiled wasm (#{size} bytes) exceeds max_compiled_wasm_bytes (#{max_wasm_bytes})",
                     "compile_ms" => compile_ms
                   }}

                {:ok, _} ->
                  {:ok, File.read!(out_path), compile_ms}

                {:error, reason} ->
                  {:error,
                   %{
                     "status" => "error",
                     "compile_failed" => true,
                     "reason" => "compiled wasm stat failed: #{inspect(reason)}",
                     "compile_ms" => compile_ms
                   }}
              end

            true ->
              diagnostics = parse_ftlc_diagnostics(res.stderr)
              summary = format_diagnostics(diagnostics, res.stderr)

              {:error,
               %{
                 "status" => "error",
                 "compile_failed" => true,
                 "reason" => summary,
                 "diagnostics" => diagnostics,
                 "compile_ms" => compile_ms
               }}
          end

        {:error, reason} ->
          {:error,
           %{
             "status" => "error",
             "compile_failed" => true,
             "reason" => "compiler_sandbox_failed: #{inspect(reason)}"
           }}
      end
    after
      File.rm_rf(tmp_dir)
    end
  end

  defp validate_agent_wasm_abi(wasm_bytes) do
    with {:ok, engine} <- Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}),
         {:ok, store} <-
           Wasmex.Store.new(%Wasmex.StoreLimits{memory_size: 16 * 1024 * 1024}, engine),
         {:ok, module} <- Wasmex.Module.compile(store, wasm_bytes) do
      exports = module |> Wasmex.Module.exports() |> Map.keys()
      missing = Enum.reject(@required_agent_exports, &(&1 in exports))
      import_ns = module |> Wasmex.Module.imports() |> Map.keys()

      cond do
        missing != [] ->
          {:error,
           %{
             "status" => "error",
             "compile_failed" => true,
             "reason" =>
               "compiled WASM missing required ox-step-v0 exports: #{Enum.join(missing, ", ")}"
           }}

        import_ns not in [[], ["wasi_snapshot_preview1"]] ->
          {:error,
           %{
             "status" => "error",
             "compile_failed" => true,
             "reason" => "compiled WASM has disallowed imports: #{inspect(import_ns)}"
           }}

        true ->
          :ok
      end
    else
      {:error, reason} ->
        {:error,
         %{
           "status" => "error",
           "compile_failed" => true,
           "reason" => "invalid compiled WASM module: #{inspect(reason)}"
         }}
    end
  end

  @doc """
  Defense-in-depth source validation (WASI preopen isolation also blocks host
  paths at the sandbox boundary).
  """
  @spec validate_source(String.t()) :: :ok | {:error, String.t()}
  def validate_source(code) when is_binary(code) do
    cond do
      Regex.match?(~r/\.incbin\b/i, code) ->
        {:error, "directive .incbin is disallowed in sandboxed code.eval"}

      Regex.match?(~r/^\s*#\s*embed\b/m, code) ->
        {:error, "directive #embed is disallowed in sandboxed code.eval"}

      Regex.match?(~r/^\s*#\s*include\s*"[^"]*(?:\/|\.\.)[^"]*"/m, code) ->
        {:error, "quoted #include with path traversal or absolute path is disallowed"}

      true ->
        :ok
    end
  end

  @doc false
  def wrap_source("cpp", code) do
    if has_main?(code) do
      renamed = Regex.replace(~r/\bint\s+main\s*\(/, code, "int __ox_user_main(", global: false)

      wrapped = """
      #include <cstdio>
      #include <exception>
      #line 1 "cell.cpp"
      #{renamed}

      template <typename F>
      static int __ox_invoke_main(F fn, int argc, char** argv) {
        if constexpr (requires { fn(argc, argv); }) {
          return fn(argc, argv);
        } else {
          return fn();
        }
      }

      int main(int argc, char** argv) {
        char* __ox_argv[2] = { argc > 0 ? argv[0] : const_cast<char*>("cell"), nullptr };
        int __ox_rc = 0;
        try {
          __ox_rc = __ox_invoke_main(&__ox_user_main, 1, __ox_argv);
        } catch (const std::exception& e) {
          std::fprintf(stderr, "uncaught exception: %s\\n", e.what());
          __ox_rc = 1;
        } catch (...) {
          std::fprintf(stderr, "uncaught non-std exception\\n");
          __ox_rc = 1;
        }
        std::fflush(stdout);
        std::fflush(stderr);
        if (argc > 1) {
          std::fprintf(stderr, "\\n__OX_EXIT_%s:%d\\n", argv[1], __ox_rc);
        }
        std::fflush(stderr);
        return __ox_rc;
      }
      """

      {:ok, wrapped, "cell.cpp", "-std=c++23"}
    else
      {lifted_includes, body_source} = lift_angle_includes(code)

      wrapped = """
      #{@cpp_prelude}
      #{lifted_includes}
      static int __ox_cell_main(const std::string& input) {
      #line 1 "cell.cpp"
      #{body_source}
        return 0;
      }

      int main(int argc, char** argv) {
        std::string __ox_input = __ox_read_stdin();
        int __ox_rc = 0;
        try {
          __ox_rc = __ox_cell_main(__ox_input);
        } catch (const std::exception& e) {
          std::fprintf(stderr, "uncaught exception: %s\\n", e.what());
          __ox_rc = 1;
        } catch (...) {
          std::fprintf(stderr, "uncaught non-std exception\\n");
          __ox_rc = 1;
        }
        std::fflush(stdout);
        std::fflush(stderr);
        if (argc > 1) {
          std::fprintf(stderr, "\\n__OX_EXIT_%s:%d\\n", argv[1], __ox_rc);
        }
        std::fflush(stderr);
        return __ox_rc;
      }
      """

      {:ok, wrapped, "cell.cpp", "-std=c++23"}
    end
  end

  def wrap_source("c", code) do
    if has_main?(code) do
      renamed = Regex.replace(~r/\bint\s+main\s*\(/, code, "int __ox_user_main(", global: false)
      has_args? = Regex.match?(~r/\bint\s+main\s*\(\s*int\b/, code)

      call_expr =
        if has_args? do
          "__ox_user_main(1, __ox_argv)"
        else
          "__ox_user_main()"
        end

      wrapped = """
      #include <stdio.h>
      #line 1 "cell.c"
      #{renamed}

      int main(int argc, char** argv) {
        char* __ox_argv[2] = { argc > 0 ? argv[0] : "cell", NULL };
        (void)__ox_argv;
        int __ox_rc = #{call_expr};
        fflush(stdout);
        fflush(stderr);
        if (argc > 1) {
          fprintf(stderr, "\\n__OX_EXIT_%s:%d\\n", argv[1], __ox_rc);
        }
        fflush(stderr);
        return __ox_rc;
      }
      """

      {:ok, wrapped, "cell.c", "-std=c23"}
    else
      {lifted_includes, body_source} = lift_angle_includes(code)

      wrapped = """
      #{@c_prelude}
      #{lifted_includes}
      static int __ox_cell_main(void) {
      #line 1 "cell.c"
      #{body_source}
        return 0;
      }

      int main(int argc, char** argv) {
        int __ox_rc = __ox_cell_main();
        fflush(stdout);
        fflush(stderr);
        if (argc > 1) {
          fprintf(stderr, "\\n__OX_EXIT_%s:%d\\n", argv[1], __ox_rc);
        }
        fflush(stderr);
        return __ox_rc;
      }
      """

      {:ok, wrapped, "cell.c", "-std=c23"}
    end
  end

  defp has_main?(code), do: Regex.match?(~r/\bint\s+main\s*\(/, code)

  # Lifts `#include <...>` lines out of snippet bodies while keeping line numbers
  # 1-to-1 by replacing lifted lines with blank lines in the body.
  defp lift_angle_includes(code) do
    lines = String.split(code, "\n")

    {includes, body_lines} =
      Enum.reduce(lines, {[], []}, fn line, {inc_acc, body_acc} ->
        if Regex.match?(~r/^\s*#\s*include\s*<[^>]+>\s*$/, line) do
          {[line | inc_acc], ["" | body_acc]}
        else
          {inc_acc, [line | body_acc]}
        end
      end)

    {includes |> Enum.reverse() |> Enum.join("\n"),
     body_lines |> Enum.reverse() |> Enum.join("\n")}
  end

  defp compile_or_cached(compiler, lang, filename, std_flag, wrapped_source, grant) do
    cache_key =
      :crypto.hash(:sha256, "#{compiler.sha256}:#{lang}:#{wrapped_source}")
      |> Base.encode16(case: :lower)

    max_wasm_bytes =
      clamp_cap(
        Map.get(grant, "max_compiled_wasm_bytes"),
        @default_max_compiled_wasm_bytes,
        @default_max_compiled_wasm_bytes
      )

    case ArtifactCache.get_compiled(cache_key) do
      {:ok, %{bytes: bytes} = compiled} when byte_size(bytes) <= max_wasm_bytes ->
        {:ok, compiled, %{compile_ms: 0, cache_hit: true}}

      {:ok, %{bytes: bytes}} ->
        {:error,
         %{
           "status" => "error",
           "compile_failed" => true,
           "reason" =>
             "compiled wasm (#{byte_size(bytes)} bytes) exceeds max_compiled_wasm_bytes (#{max_wasm_bytes})",
           "compile_ms" => 0
         }}

      :miss ->
        compile_in_wasm(compiler, cache_key, filename, std_flag, wrapped_source, grant)
    end
  end

  defp compile_in_wasm(compiler, cache_key, filename, std_flag, wrapped_source, grant) do
    tmp_dir =
      Path.join(
        System.tmp_dir!(),
        "ox_ftlc_#{System.unique_integer([:positive])}_#{:erlang.phash2(self())}"
      )

    File.mkdir_p!(tmp_dir)
    src_path = Path.join(tmp_dir, filename)
    out_path = Path.join(tmp_dir, "out.wasm")

    try do
      File.write!(src_path, wrapped_source)
      t0 = System.monotonic_time(:millisecond)

      compile_limits = %{
        "max_fuel_per_step" =>
          clamp_cap(Map.get(grant, "max_compile_fuel"), @default_compile_fuel, 4_000_000_000),
        "max_memory_bytes" => @default_compile_memory_bytes,
        "max_step_wall_ms" =>
          clamp_cap(Map.get(grant, "max_compile_wall_ms"), @default_compile_wall_ms, 15_000),
        "max_output_bytes" => @default_compile_diag_bytes
      }

      wasi_opts = [
        args: [
          "ftlc",
          "--diagnostics-format=json",
          std_flag,
          "-O2",
          "/work/#{filename}",
          "-o",
          "/work/out.wasm"
        ],
        env: %{},
        preopen: [%Wasmex.Wasi.PreopenOptions{path: tmp_dir, alias: "/work"}]
      ]

      case Runner.run_wasi(compiler.bytes, compiler.sha256, compile_limits, wasi_opts) do
        {:ok, res} ->
          compile_ms = System.monotonic_time(:millisecond) - t0

          max_wasm_bytes =
            clamp_cap(
              Map.get(grant, "max_compiled_wasm_bytes"),
              @default_max_compiled_wasm_bytes,
              @default_max_compiled_wasm_bytes
            )

          cond do
            res.status in [:fuel_exhausted, :out_of_memory, :stack_overflow, :wall_timeout] ->
              {:error,
               %{
                 "status" => "error",
                 "compile_failed" => true,
                 "reason" => "compile_#{res.status}",
                 "compile_ms" => compile_ms
               }}

            File.exists?(out_path) ->
              case File.stat(out_path) do
                {:ok, %File.Stat{size: size}} when size > max_wasm_bytes ->
                  {:error,
                   %{
                     "status" => "error",
                     "compile_failed" => true,
                     "reason" =>
                       "compiled wasm (#{size} bytes) exceeds max_compiled_wasm_bytes (#{max_wasm_bytes})",
                     "compile_ms" => compile_ms
                   }}

                {:ok, _} ->
                  wasm_bytes = File.read!(out_path)

                  case ArtifactCache.put_compiled(cache_key, wasm_bytes) do
                    {:ok, compiled} ->
                      {:ok, compiled, %{compile_ms: compile_ms, cache_hit: false}}

                    {:error, reason} ->
                      {:error,
                       %{
                         "status" => "error",
                         "reason" => "artifact_cache_error: #{inspect(reason)}"
                       }}
                  end

                {:error, reason} ->
                  {:error,
                   %{
                     "status" => "error",
                     "compile_failed" => true,
                     "reason" => "compiled wasm stat failed: #{inspect(reason)}",
                     "compile_ms" => compile_ms
                   }}
              end

            true ->
              diagnostics = parse_ftlc_diagnostics(res.stderr)
              summary = format_diagnostics(diagnostics, res.stderr)

              {:error,
               %{
                 "status" => "error",
                 "compile_failed" => true,
                 "reason" => summary,
                 "diagnostics" => diagnostics,
                 "compile_ms" => compile_ms
               }}
          end

        {:error, reason} ->
          {:error,
           %{
             "status" => "error",
             "compile_failed" => true,
             "reason" => "compiler_sandbox_failed: #{inspect(reason)}"
           }}
      end
    after
      File.rm_rf(tmp_dir)
    end
  end

  defp run_compiled_wasm(compiled, eval_input, exec_limits, compile_meta) do
    stdin_data = encode_eval_input(eval_input)
    nonce = :crypto.strong_rand_bytes(12) |> Base.encode16(case: :lower)

    wasi_opts = [
      stdin: stdin_data,
      args: ["cell", nonce],
      env: %{},
      preopen: [],
      exit_sentinel: "__OX_EXIT_#{nonce}:"
    ]

    case Runner.run_wasi(compiled.bytes, compiled.sha256, exec_limits, wasi_opts) do
      {:ok, res} ->
        exit_code = res.exit_code
        logs = split_non_empty_lines(res.stderr)

        cond do
          res.status == :fuel_exhausted ->
            {:error,
             %{
               "status" => "error",
               "reason" => "fuel_exhausted",
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          res.status == :out_of_memory ->
            {:error,
             %{
               "status" => "error",
               "reason" => "out_of_memory",
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          res.status == :stack_overflow ->
            {:error,
             %{
               "status" => "error",
               "reason" => "stack_overflow",
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          res.status == :wall_timeout ->
            {:error,
             %{
               "status" => "error",
               "reason" => "wall_timeout",
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          res.status == :wasm_trap ->
            {:error,
             %{
               "status" => "error",
               "reason" => "wasm_trap",
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          match?({:wasm_error, _}, res.status) or match?({:wasm_exit, _}, res.status) ->
            {:error,
             %{
               "status" => "error",
               "reason" => inspect(res.status),
               "logs" => logs,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          is_nil(exit_code) and res.status == :wasi_exit ->
            err_reason =
              case logs do
                [first | _] -> "abnormal_exit: #{first}"
                [] -> "abnormal_exit: process terminated directly without returning from main"
              end

            {:error,
             %{
               "status" => "error",
               "reason" => err_reason,
               "stdout" => res.stdout,
               "logs" => logs,
               "fuel_used" => res.fuel_used,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          is_integer(exit_code) and exit_code != 0 ->
            err_reason =
              case logs do
                [first | _] -> "exit #{exit_code}: #{first}"
                [] -> "exit #{exit_code}"
              end

            {:error,
             %{
               "status" => "error",
               "reason" => err_reason,
               "exit_code" => exit_code,
               "stdout" => res.stdout,
               "logs" => logs,
               "fuel_used" => res.fuel_used,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}

          true ->
            {:ok,
             %{
               "status" => "ok",
               "result" => decode_stdout_result(res.stdout),
               "stdout" => res.stdout,
               "logs" => logs,
               "exit_code" => exit_code || 0,
               "fuel_used" => res.fuel_used,
               "compile_ms" => compile_meta.compile_ms,
               "cache_hit" => compile_meta.cache_hit
             }}
        end

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => "sandbox_start_failed: #{inspect(reason)}"}}
    end
  end

  defp encode_eval_input(nil), do: ""
  defp encode_eval_input(s) when is_binary(s), do: s
  defp encode_eval_input(other), do: Jason.encode!(other)

  defp decode_stdout_result(stdout) when is_binary(stdout) do
    trimmed = String.trim(stdout)

    if trimmed == "" do
      nil
    else
      case Jason.decode(trimmed) do
        {:ok, decoded} -> decoded
        {:error, _} -> trimmed
      end
    end
  end

  defp split_non_empty_lines(text) do
    text
    |> String.split("\n")
    |> Enum.map(&String.trim_trailing/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp parse_ftlc_diagnostics(stderr) when is_binary(stderr) do
    stderr
    |> String.split("\n", trim: true)
    |> Enum.flat_map(fn line ->
      case Jason.decode(line) do
        {:ok, %{"severity" => sev, "message" => msg} = d} ->
          fixits =
            d
            |> Map.get("fixits", [])
            |> Enum.map(fn
              %{"file" => f} = fix when is_binary(f) -> Map.put(fix, "file", Path.basename(f))
              fix -> fix
            end)

          [
            %{
              "severity" => sev,
              "file" => d |> Map.get("file", "") |> Path.basename(),
              "line" => Map.get(d, "line", 0),
              "col" => Map.get(d, "col", 0),
              "message" => msg,
              "label" => Map.get(d, "label"),
              "fixits" => fixits
            }
          ]

        _ ->
          []
      end
    end)
  end

  defp format_diagnostics([], raw_stderr) do
    trimmed = String.trim(raw_stderr)
    if trimmed == "", do: "compilation failed", else: trimmed
  end

  defp format_diagnostics(diags, _raw_stderr) do
    summary =
      Enum.map_join(diags, "\n", fn d ->
        loc = if d["line"] > 0, do: "#{d["file"]}:#{d["line"]}:#{d["col"]}: ", else: ""
        label = if is_binary(d["label"]) and d["label"] != "", do: " (#{d["label"]})", else: ""

        fix =
          case d["fixits"] do
            [%{"text" => txt} | _] when is_binary(txt) -> " [fix: #{txt}]"
            _ -> ""
          end

        "#{loc}#{d["severity"]}: #{d["message"]}#{label}#{fix}"
      end)

    if Enum.any?(diags, fn d ->
         is_binary(d["message"]) and String.contains?(d["message"], "file not found")
       end) do
      summary <>
        "\nHint: only standard C/C++23 library headers are available in sandboxed ftlc.wasm (no third-party headers like nlohmann/json.hpp). Use standard headers (<cstdio>, <iostream>, <vector>, <string>, <cmath>, etc.) and print output to stdout, or use runtime=\"js\" for JSON."
    else
      summary
    end
  end

  @doc false
  def load_ftlc_wasm do
    configured =
      Application.get_env(:ox_runtime, :code_evaluators, %{})
      |> Map.get("ftlc") ||
        System.get_env("OX_RUNTIME_FTLC_WASM_PATH")

    cond do
      is_binary(configured) and byte_size(configured) == 64 and not File.exists?(configured) ->
        ArtifactCache.get_bytes(configured)

      is_binary(configured) and File.exists?(configured) ->
        register_cached_file(configured)

      true ->
        case discover_ftlc_path() do
          {:ok, path} -> register_cached_file(path)
          :error -> {:error, {:compiler_not_found, "ftlc.wasm"}}
        end
    end
  end

  defp discover_ftlc_path do
    candidates = [
      Path.join([Application.app_dir(:ox_runtime, "priv"), "evaluators", "ftlc.wasm"]),
      Path.expand("priv/evaluators/ftlc.wasm"),
      "/app/priv/evaluators/ftlc.wasm"
    ]

    case Enum.find(candidates, &File.exists?/1) do
      nil -> :error
      path -> {:ok, path}
    end
  end

  defp register_cached_file(path) do
    cache_key = {__MODULE__, :ftlc_file_cache, path}

    case File.stat(path) do
      {:ok, %File.Stat{mtime: mtime, size: size}} ->
        case :persistent_term.get(cache_key, nil) do
          {^mtime, ^size, sha256} ->
            case ArtifactCache.get_bytes(sha256) do
              {:ok, entry} -> {:ok, entry}
              {:error, _} -> load_and_cache(path, mtime, size, cache_key)
            end

          _ ->
            load_and_cache(path, mtime, size, cache_key)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp load_and_cache(path, mtime, size, cache_key) do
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

  defp clamp_cap(requested, _default, ceiling) when is_integer(requested) and requested > 0,
    do: min(requested, ceiling)

  defp clamp_cap(_, default, ceiling), do: min(default, ceiling)
end
