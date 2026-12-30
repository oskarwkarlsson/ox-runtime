defmodule OxRuntime.Policy do
  @moduledoc """
  Host-side policy ceiling enforcement for incoming `AgentSpec` manifests.

  Ensures untrusted agent specs can never exceed operator-configured resource
  ceilings, inject host-only egress toggles, or claim disallowed capabilities.
  """

  @default_ceilings %{
    max_memory_bytes: 134_217_728,
    max_fuel_per_step: 200_000_000,
    max_step_wall_ms: 5_000,
    max_state_bytes: 2_097_152,
    max_output_bytes: 4 * 1024 * 1024,
    max_in_flight_effects: 16
  }

  @ceiling_keys [
    {"max_memory_bytes", :max_memory_bytes},
    {"max_fuel_per_step", :max_fuel_per_step},
    {"max_step_wall_ms", :max_step_wall_ms},
    {"max_state_bytes", :max_state_bytes},
    {"max_output_bytes", :max_output_bytes},
    {"max_in_flight_effects", :max_in_flight_effects}
  ]

  @host_only_http_keys [
    "allow_private_ips",
    "allow_insecure_http",
    :allow_private_ips,
    :allow_insecure_http
  ]

  @host_only_duckdb_keys [
    "allow_local_paths",
    "allow_local_prefixes",
    "s3_endpoint",
    "s3_url_style",
    "s3_use_ssl",
    :allow_local_paths,
    :allow_local_prefixes,
    :s3_endpoint,
    :s3_url_style,
    :s3_use_ssl
  ]

  @host_only_s3_keys [
    "s3_endpoint",
    "s3_endpoint_override",
    "s3_url_style",
    "s3_use_ssl",
    :s3_endpoint,
    :s3_endpoint_override,
    :s3_url_style,
    :s3_use_ssl
  ]

  @spec clamp_spec(map()) :: {:ok, map()} | {:error, term()}
  def clamp_spec(spec) when is_map(spec) do
    policy = load_policy()

    with :ok <- validate_spec_fields(spec),
         {:ok, limits} <- clamp_limits(Map.get(spec, "limits"), policy),
         {:ok, capabilities} <- sanitize_capabilities(Map.get(spec, "capabilities"), policy) do
      updated =
        spec
        |> Map.put("limits", limits)
        |> maybe_put_capabilities(capabilities, Map.has_key?(spec, "capabilities"))

      {:ok, updated}
    end
  end

  def clamp_spec(other), do: {:error, {:invalid_spec, other}}

  defp validate_spec_fields(spec) do
    name = Map.get(spec, "name")
    artifact = Map.get(spec, "artifact")

    cond do
      not (is_nil(name) or is_binary(name)) ->
        {:error, {:invalid_spec_field, "name"}}

      not is_nil(artifact) and not is_map(artifact) ->
        {:error, {:invalid_spec_field, "artifact"}}

      is_map(artifact) and not OxRuntime.ArtifactCache.valid_sha256?(Map.get(artifact, "sha256")) ->
        {:error, {:invalid_spec_field, "artifact.sha256"}}

      is_map(artifact) and
          not (is_nil(Map.get(artifact, "version")) or is_binary(Map.get(artifact, "version"))) ->
        {:error, {:invalid_spec_field, "artifact.version"}}

      true ->
        :ok
    end
  end

  defp load_policy do
    raw = Application.get_env(:ox_runtime, :policy, %{})

    cond do
      is_map(raw) -> raw
      Keyword.keyword?(raw) -> Map.new(raw)
      true -> %{}
    end
  end

  defp ceiling_for(policy, string_key, atom_key) do
    Map.get(policy, atom_key) ||
      Map.get(policy, string_key) ||
      Map.fetch!(@default_ceilings, atom_key)
  end

  defp clamp_limits(nil, policy), do: clamp_limits(%{}, policy)

  defp clamp_limits(limits, policy) when is_map(limits) do
    Enum.reduce_while(@ceiling_keys, {:ok, limits}, fn {str_key, atom_key}, {:ok, acc} ->
      ceiling = ceiling_for(policy, str_key, atom_key)

      case Map.get(acc, str_key) do
        nil ->
          {:cont, {:ok, Map.put(acc, str_key, ceiling)}}

        val when is_integer(val) and val > 0 ->
          {:cont, {:ok, Map.put(acc, str_key, min(val, ceiling))}}

        bad ->
          {:halt, {:error, {:invalid_limit, str_key, bad}}}
      end
    end)
  end

  defp clamp_limits(other, _policy), do: {:error, {:invalid_limits, other}}

  defp sanitize_capabilities(nil, _policy), do: {:ok, %{}}

  defp sanitize_capabilities(caps, policy) when is_map(caps) do
    allowed = Map.get(policy, :allowed_capabilities, Map.get(policy, "allowed_capabilities"))

    with :ok <- check_allowed_capabilities(caps, allowed) do
      sanitized =
        caps
        |> sanitize_http_capability()
        |> clamp_aws_capability()
        |> clamp_s3_capability()
        |> clamp_code_eval_capability(policy)
        |> clamp_wasm_compile_capability()
        |> clamp_actor_spawn_capability()
        |> clamp_duckdb_capability()
        |> clamp_memory_capability()
        |> clamp_history_capability()

      {:ok, sanitized}
    end
  end

  defp sanitize_capabilities(other, _policy), do: {:error, {:invalid_capabilities, other}}

  defp sanitize_http_capability(caps) do
    case Map.get(caps, "http.request") do
      http_grant when is_map(http_grant) ->
        cleaned =
          http_grant
          |> Map.drop(@host_only_http_keys)
          |> clamp_map_ceilings([
            {"max_response_bytes", 10 * 1024 * 1024},
            {"max_timeout_ms", 30_000}
          ])

        Map.put(caps, "http.request", cleaned)

      _ ->
        caps
    end
  end

  defp clamp_aws_capability(caps) do
    case Map.get(caps, "aws.request") do
      aws_grant when is_map(aws_grant) ->
        clamped = clamp_map_ceilings(aws_grant, [{"max_response_bytes", 10 * 1024 * 1024}])
        Map.put(caps, "aws.request", clamped)

      _ ->
        caps
    end
  end

  defp clamp_s3_capability(caps) do
    case Map.get(caps, "s3") do
      s3_grant when is_map(s3_grant) ->
        cleaned =
          s3_grant
          |> Map.drop(@host_only_s3_keys)
          |> clamp_map_ceilings([
            {"max_keys", 1_000},
            {"max_get_bytes", 4 * 1024 * 1024},
            {"max_put_bytes", 10 * 1024 * 1024},
            {"max_timeout_ms", 30_000}
          ])

        Map.put(caps, "s3", cleaned)

      _ ->
        caps
    end
  end

  defp clamp_code_eval_capability(caps, policy) do
    case Map.get(caps, "code.eval") do
      eval_grant when is_map(eval_grant) ->
        ceilings = [
          {"max_fuel", ceiling_for(policy, "max_fuel_per_step", :max_fuel_per_step)},
          {"max_memory_bytes", ceiling_for(policy, "max_memory_bytes", :max_memory_bytes)},
          {"max_wall_ms", ceiling_for(policy, "max_step_wall_ms", :max_step_wall_ms)},
          {"max_output_bytes", ceiling_for(policy, "max_output_bytes", :max_output_bytes)},
          {"max_code_bytes", 1_048_576},
          {"max_compile_fuel", 4_000_000_000},
          {"max_compile_wall_ms", 15_000},
          {"max_compiled_wasm_bytes", 4 * 1024 * 1024}
        ]

        Map.put(caps, "code.eval", clamp_map_ceilings(eval_grant, ceilings))

      _ ->
        caps
    end
  end

  defp clamp_wasm_compile_capability(caps) do
    case Map.get(caps, "wasm.compile") do
      compile_grant when is_map(compile_grant) ->
        ceilings = [
          {"max_code_bytes", 1_048_576},
          {"max_compile_fuel", 4_000_000_000},
          {"max_compile_wall_ms", 15_000},
          {"max_compiled_wasm_bytes", 4 * 1024 * 1024}
        ]

        Map.put(caps, "wasm.compile", clamp_map_ceilings(compile_grant, ceilings))

      _ ->
        caps
    end
  end

  defp clamp_actor_spawn_capability(caps) do
    case Map.get(caps, "actor.spawn") do
      spawn_grant when is_map(spawn_grant) ->
        ceilings = [
          {"max_depth", 5},
          {"max_children", 32}
        ]

        Map.put(caps, "actor.spawn", clamp_map_ceilings(spawn_grant, ceilings))

      _ ->
        caps
    end
  end

  defp clamp_duckdb_capability(caps) do
    case Map.get(caps, "duckdb.query") do
      duckdb_grant when is_map(duckdb_grant) ->
        cleaned =
          duckdb_grant
          |> Map.drop(@host_only_duckdb_keys)
          |> Map.put("read_only", true)
          |> clamp_map_ceilings([
            {"max_rows", 5_000},
            {"max_result_bytes", 4 * 1024 * 1024},
            {"max_memory_mb", 2_048},
            {"max_threads", 4},
            {"max_timeout_ms", 120_000},
            {"max_sql_bytes", 131_072}
          ])

        Map.put(caps, "duckdb.query", cleaned)

      _ ->
        caps
    end
  end

  defp clamp_memory_capability(caps) do
    case Map.get(caps, "memory") do
      mem_grant when is_map(mem_grant) ->
        clamped =
          clamp_map_ceilings(mem_grant, [
            {"max_bytes", 65_536},
            {"max_entries", 2_000}
          ])

        Map.put(caps, "memory", clamped)

      _ ->
        caps
    end
  end

  defp clamp_history_capability(caps) do
    case Map.get(caps, "history.read") do
      hist_grant when is_map(hist_grant) ->
        clamped = clamp_map_ceilings(hist_grant, [{"max_results", 50}])
        Map.put(caps, "history.read", clamped)

      _ ->
        caps
    end
  end

  defp clamp_map_ceilings(grant, ceilings) do
    Enum.reduce(ceilings, grant, fn {key, ceiling}, acc ->
      case Map.get(acc, key) do
        val when is_number(val) and val > ceiling -> Map.put(acc, key, ceiling)
        val when is_float(val) and val > 0 -> Map.put(acc, key, trunc(val))
        _ -> acc
      end
    end)
  end

  defp check_allowed_capabilities(_caps, nil), do: :ok

  defp check_allowed_capabilities(caps, allowed) when is_list(allowed) do
    allowed_set = MapSet.new(allowed, &to_string/1)

    case Enum.find(Map.keys(caps), fn key -> not MapSet.member?(allowed_set, to_string(key)) end) do
      nil -> :ok
      disallowed -> {:error, {:disallowed_capability, disallowed}}
    end
  end

  defp check_allowed_capabilities(_caps, other),
    do: {:error, {:invalid_allowed_capabilities, other}}

  defp maybe_put_capabilities(spec, caps, true), do: Map.put(spec, "capabilities", caps)
  defp maybe_put_capabilities(spec, _caps, false), do: spec
end
