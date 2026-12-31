defmodule OxRuntime.Policy do
  @moduledoc """
  Host-side policy ceiling enforcement for incoming `AgentSpec` manifests.

  Ensures untrusted agent specs can never exceed operator-configured resource
  ceilings, inject host-only egress toggles, pass malformed capability shapes
  or non-positive numeric limits, or claim disallowed capabilities.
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

  @host_only_aws_keys [
    "allow_private_ips",
    "allow_insecure_http",
    "aws_endpoint_override",
    :allow_private_ips,
    :allow_insecure_http,
    :aws_endpoint_override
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

  @doc """
  Returns the effective host-side resource ceilings from `:ox_runtime, :policy`
  merged with safe defaults (used by plugin execution to enforce host ceilings).
  """
  @spec effective_ceilings() :: map()
  def effective_ceilings do
    policy = load_policy()

    Map.new(@ceiling_keys, fn {str_key, atom_key} ->
      {str_key, ceiling_for(policy, str_key, atom_key)}
    end)
  end

  @doc """
  Returns `true` if `cap_name` is permitted by host `:policy`'s optional
  `allowed_capabilities` list (returns `true` when no allowlist is configured).
  """
  @spec capability_allowed?(String.t()) :: boolean()
  def capability_allowed?(cap_name) when is_binary(cap_name) do
    policy = load_policy()
    allowed = Map.get(policy, :allowed_capabilities, Map.get(policy, "allowed_capabilities"))

    case allowed do
      nil -> true
      list when is_list(list) -> Enum.any?(list, &(to_string(&1) == cap_name))
      _ -> false
    end
  end

  defp validate_spec_fields(spec) do
    name = Map.get(spec, "name")
    agent_id = Map.get(spec, "agent_id")
    artifact = Map.get(spec, "artifact")

    cond do
      not (is_nil(name) or valid_spec_name?(name)) ->
        {:error, {:invalid_spec_field, "name"}}

      not (is_nil(agent_id) or
               (is_binary(agent_id) and Regex.match?(~r/\Aagt_[a-zA-Z0-9_-]{4,64}\z/, agent_id))) ->
        {:error, {:invalid_spec_field, "agent_id"}}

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

  defp valid_spec_name?(name) when is_binary(name) do
    trimmed = String.trim(name)

    trimmed != "" and byte_size(trimmed) <= 64 and
      not String.contains?(name, ["/", "\\", "?", "#", "\0", "\n", "\r"])
  end

  defp valid_spec_name?(_), do: false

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
    with {:ok, clamped} <-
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
           end),
         :ok <- validate_optional_limit(clamped, "budget_usd", :positive_number),
         {:ok, clamped} <- clamp_idle_hibernate_ms(clamped) do
      {:ok, clamped}
    end
  end

  defp clamp_limits(other, _policy), do: {:error, {:invalid_limits, other}}

  defp clamp_idle_hibernate_ms(limits) do
    max_ms = OxRuntime.TimerWheel.max_delay_ms()

    case Map.get(limits, "idle_hibernate_ms") do
      nil ->
        {:ok, limits}

      v when is_integer(v) and v > 0 ->
        {:ok, Map.put(limits, "idle_hibernate_ms", min(v, max_ms))}

      bad ->
        {:error, {:invalid_limit, "idle_hibernate_ms", bad}}
    end
  end

  defp validate_optional_limit(limits, key, kind) do
    case Map.fetch(limits, key) do
      :error ->
        :ok

      {:ok, nil} ->
        :ok

      {:ok, val} when kind == :positive_number and is_number(val) and val > 0 ->
        :ok

      {:ok, val} when kind == :positive_integer and is_integer(val) and val > 0 ->
        :ok

      {:ok, bad} ->
        {:error, {:invalid_limit, key, bad}}
    end
  end

  defp sanitize_capabilities(nil, _policy), do: {:ok, %{}}

  defp sanitize_capabilities(caps, policy) when is_map(caps) do
    allowed = Map.get(policy, :allowed_capabilities, Map.get(policy, "allowed_capabilities"))

    with :ok <- check_allowed_capabilities(caps, allowed),
         :ok <- validate_capability_shapes(caps),
         {:ok, caps} <- sanitize_http_capability(caps),
         {:ok, caps} <- clamp_aws_capability(caps),
         {:ok, caps} <- clamp_s3_capability(caps),
         {:ok, caps} <- clamp_llm_capability(caps),
         {:ok, caps} <- clamp_kv_capability(caps),
         {:ok, caps} <- clamp_code_eval_capability(caps, policy),
         {:ok, caps} <- clamp_wasm_compile_capability(caps),
         {:ok, caps} <- clamp_actor_spawn_capability(caps),
         {:ok, caps} <- clamp_duckdb_capability(caps),
         {:ok, caps} <- clamp_memory_capability(caps),
         {:ok, caps} <- clamp_history_capability(caps) do
      {:ok, caps}
    end
  end

  defp sanitize_capabilities(other, _policy), do: {:error, {:invalid_capabilities, other}}

  defp validate_capability_shapes(caps) do
    Enum.reduce_while(caps, :ok, fn
      {"approval.required_for", list}, :ok ->
        if is_list(list) and Enum.all?(list, &is_binary/1) do
          {:cont, :ok}
        else
          {:halt, {:error, {:invalid_capability, "approval.required_for"}}}
        end

      {key, grant}, :ok ->
        if is_binary(key) and is_map(grant) do
          {:cont, :ok}
        else
          {:halt, {:error, {:invalid_capability, key}}}
        end
    end)
  end

  defp sanitize_http_capability(caps) do
    clamp_cap_entry(caps, "http.request", @host_only_http_keys, [
      {"max_response_bytes", 10 * 1024 * 1024},
      {"max_timeout_ms", 30_000}
    ])
  end

  defp clamp_aws_capability(caps) do
    clamp_cap_entry(caps, "aws.request", @host_only_aws_keys, [
      {"max_response_bytes", 10 * 1024 * 1024},
      {"max_timeout_ms", 30_000}
    ])
  end

  defp clamp_s3_capability(caps) do
    clamp_cap_entry(caps, "s3", @host_only_s3_keys, [
      {"max_keys", 1_000},
      {"max_get_bytes", 4 * 1024 * 1024},
      {"max_put_bytes", 10 * 1024 * 1024},
      {"max_timeout_ms", 30_000}
    ])
  end

  defp clamp_llm_capability(caps) do
    clamp_cap_entry(caps, "llm.invoke", [], [
      {"max_tokens_per_call", 32_768}
    ])
  end

  defp clamp_kv_capability(caps) do
    clamp_cap_entry(caps, "kv", [], [
      {"max_bytes", 262_144},
      {"max_entries", 2_000}
    ])
  end

  defp clamp_code_eval_capability(caps, policy) do
    clamp_cap_entry(caps, "code.eval", [], [
      {"max_fuel", ceiling_for(policy, "max_fuel_per_step", :max_fuel_per_step)},
      {"max_memory_bytes", ceiling_for(policy, "max_memory_bytes", :max_memory_bytes)},
      {"max_wall_ms", ceiling_for(policy, "max_step_wall_ms", :max_step_wall_ms)},
      {"max_output_bytes", ceiling_for(policy, "max_output_bytes", :max_output_bytes)},
      {"max_code_bytes", 1_048_576},
      {"max_compile_fuel", 4_000_000_000},
      {"max_compile_wall_ms", 15_000},
      {"max_compiled_wasm_bytes", 4 * 1024 * 1024}
    ])
  end

  defp clamp_wasm_compile_capability(caps) do
    clamp_cap_entry(caps, "wasm.compile", [], [
      {"max_code_bytes", 1_048_576},
      {"max_compile_fuel", 4_000_000_000},
      {"max_compile_wall_ms", 15_000},
      {"max_compiled_wasm_bytes", 4 * 1024 * 1024}
    ])
  end

  defp clamp_actor_spawn_capability(caps) do
    clamp_cap_entry(caps, "actor.spawn", [], [
      {"max_depth", 5},
      {"max_children", 32}
    ])
  end

  defp clamp_duckdb_capability(caps) do
    with {:ok, caps} <-
           clamp_cap_entry(caps, "duckdb.query", @host_only_duckdb_keys, [
             {"max_rows", 5_000},
             {"max_result_bytes", 4 * 1024 * 1024},
             {"max_memory_mb", 1_024},
             {"max_threads", 4},
             {"max_timeout_ms", 120_000},
             {"max_sql_bytes", 131_072}
           ]) do
      case Map.get(caps, "duckdb.query") do
        grant when is_map(grant) ->
          {:ok, Map.put(caps, "duckdb.query", Map.put(grant, "read_only", true))}

        _ ->
          {:ok, caps}
      end
    end
  end

  defp clamp_memory_capability(caps) do
    clamp_cap_entry(caps, "memory", [], [
      {"max_bytes", 65_536},
      {"max_entries", 2_000}
    ])
  end

  defp clamp_history_capability(caps) do
    clamp_cap_entry(caps, "history.read", [], [
      {"max_results", 50}
    ])
  end

  defp clamp_cap_entry(caps, cap_name, drop_keys, ceilings) do
    case Map.get(caps, cap_name) do
      grant when is_map(grant) ->
        dropped = Map.drop(grant, drop_keys)

        case clamp_map_ceilings(dropped, ceilings, cap_name) do
          {:ok, clamped} -> {:ok, Map.put(caps, cap_name, clamped)}
          {:error, reason} -> {:error, reason}
        end

      _ ->
        {:ok, caps}
    end
  end

  # Rejects 0, negative numbers, small floats (< 1), nil, or non-numeric strings on numeric
  # capability limit keys so untrusted specs cannot bypass caps or escalate child limits.
  defp clamp_map_ceilings(grant, ceilings, cap_name) do
    Enum.reduce_while(ceilings, {:ok, grant}, fn {key, ceiling}, {:ok, acc} ->
      case Map.fetch(acc, key) do
        :error ->
          {:cont, {:ok, acc}}

        {:ok, val} when is_integer(val) and val > 0 ->
          {:cont, {:ok, Map.put(acc, key, min(val, ceiling))}}

        {:ok, bad} ->
          {:halt, {:error, {:invalid_capability_limit, "#{cap_name}.#{key}", bad}}}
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
