defmodule OxRuntime.Presets do
  @moduledoc """
  Safe, deny-by-default agent creation presets that turn simple user input
  (`name`, `preset`, `prompt`) into a policy-compliant `(spec, init_config)`
  pair backed by the built-in `chat_agent.wasm` template.

  Presets:
  - `"architect"` — Root setup agent that helps users design, refine, and spawn
    attenuated child agents (`actor.spawn` + `wasm.compile` + `code.eval` + `kv` + `memory` + `history.read` + `timer.schedule` + optional `duckdb.query`).
  - `"analyst"` — Conversational agent with sandboxed JS/C++23 `code.eval`, `kv`, FTS5 `memory`, `history.read`, and `timer.schedule`.
  - `"data-analyst"` — `"analyst"` + hardened read-only `duckdb.query` for Hive-partitioned S3 Parquet joins (`allow_s3_prefixes` / `duckdb_views`).
  - `"chat"` — Pure conversational LLM agent (zero external egress/code tools; supports durable purpose updates, FTS5 `memory`, and `history.read`).
  - `"researcher"` — `"analyst"` + allowlisted HTTPS `http.request` (`allow_hosts`).
  - `"aws-operator"` — `"analyst"` + scoped Pod IAM `aws.request` (approval-gated by default).
  """

  alias OxRuntime.{LlmProvider, Templates}

  @presets ~w(architect analyst data-analyst chat researcher aws-operator)
  @name_regex ~r/\A[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}\z/

  @architect_system_prompt """
  You are the root Agent Architect for ox-runtime—a long-lived, BEAM + WebAssembly agent runtime.
  Your purpose is to help the user design, name, refine, and spawn purpose-built agents safely.

  How to work with the user:
  1. Discuss the agent they want to create: its name, purpose, personality/output style, and the minimal capabilities it actually needs (deny-by-default).
  2. Propose a clear, focused system prompt and least-privilege capability set before spawning.
  3. When the user confirms, use `spawn_agent` to create the new agent.
     - Omit `artifact_sha256` to use the standard conversational/tool-calling WASM guest, or compile a custom C++23 `ox-step-v0` agent with `compile_wasm_agent` first.
     - Pass `init` with `system_prompt`, `owner`, `enable_tools`, `enabled_tools`, and optional `greeting`.
     - Remember: child capabilities MUST be a subset of your own capabilities (attenuation is enforced by the BEAM host).
  4. After spawning, tell the user the new agent's name and ID so they can switch directly into chat with it (`/switch <name>`).
  """

  @architect_greeting """
  Hi! I'm your ox-runtime Architect agent. Tell me about an agent you'd like to create—its name, purpose, and what it should be able to do (chat, JS/C++23 code sandbox, DuckDB S3 Parquet SQL, long-term memory, timers, HTTPS, AWS, or custom WASM)—and we'll shape its prompt and spawn it together.
  """

  @spec list() :: [String.t()]
  def list, do: @presets

  @spec architect_prompt() :: String.t()
  def architect_prompt, do: String.trim(@architect_system_prompt)

  @spec architect_greeting() :: String.t()
  def architect_greeting, do: String.trim(@architect_greeting)

  @spec valid_name?(term()) :: boolean()
  def valid_name?(name) when is_binary(name), do: Regex.match?(@name_regex, name)
  def valid_name?(_), do: false

  @doc """
  Builds `{:ok, {spec, init_config}}` from a high-level create payload.
  """
  @spec build(map()) :: {:ok, {map(), map()}} | {:error, term()}
  def build(params) when is_map(params) do
    name = Map.get(params, "name")

    preset =
      case Map.get(params, "preset", "chat") do
        p when is_binary(p) -> p |> String.trim() |> String.downcase()
        _ -> :invalid
      end

    template_name =
      case Map.get(params, "template", "chat") do
        t when is_binary(t) -> t |> String.trim() |> String.downcase()
        _ -> :invalid
      end

    with :ok <- validate_name(name),
         :ok <- validate_preset(preset),
         {:ok, provider} <- resolve_provider(params),
         {:ok, sha256} <- resolve_artifact_sha(params, template_name) do
      model = resolve_model(params)
      owner = resolve_owner(params)
      caps = build_capabilities(preset, provider, owner, params)
      prompt = resolve_prompt(params, preset, name, provider, caps)
      greeting = resolve_greeting(params, preset)
      limits = build_limits(params)
      enabled_tools = enabled_tools_for(preset, caps)

      spec = %{
        "name" => name,
        "artifact" => %{"sha256" => sha256, "abi" => "ox-step-v0", "version" => "0.1.0"},
        "capabilities" => caps,
        "limits" => limits
      }

      init_config =
        %{
          "owner" => owner,
          "system_prompt" => prompt,
          "model" => model,
          "provider" => provider,
          "enable_tools" => true,
          "enabled_tools" => enabled_tools
        }
        |> maybe_put("greeting", greeting)
        |> maybe_merge_safe_init(Map.get(params, "init"), owner, provider)

      {:ok, {spec, init_config}}
    end
  end

  def build(_), do: {:error, :invalid_params}

  defp validate_name(name) do
    if valid_name?(name) do
      :ok
    else
      {:error, :invalid_agent_name}
    end
  end

  defp validate_preset(preset) when preset in @presets, do: :ok
  defp validate_preset(other), do: {:error, {:unknown_preset, other}}

  defp resolve_artifact_sha(%{"artifact_sha256" => sha}, _template)
       when is_binary(sha) and sha != "" do
    {:ok, sha}
  end

  defp resolve_artifact_sha(_params, template_name) when is_binary(template_name) do
    case Templates.load(template_name) do
      {:ok, %{sha256: sha256}} -> {:ok, sha256}
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_artifact_sha(_params, _), do: {:error, :invalid_template}

  defp resolve_provider(params) do
    name =
      case Map.get(params, "provider") do
        p when is_binary(p) and p != "" -> String.downcase(String.trim(p))
        _ -> LlmProvider.default_provider_name()
      end

    case LlmProvider.resolve(name) do
      {:ok, _} -> {:ok, name}
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_model(params) do
    case Map.get(params, "model") do
      m when is_binary(m) and m != "" -> String.trim(m)
      _ -> "default"
    end
  end

  defp resolve_owner(params) do
    case Map.get(params, "owner") do
      o when is_binary(o) and o != "" -> o
      _ -> "operator:local"
    end
  end

  defp resolve_prompt(params, preset, name, provider, caps) do
    raw =
      Map.get(params, "prompt") || Map.get(params, "system_prompt") || Map.get(params, "purpose")

    base_architect = architect_prompt_with_ceiling(provider, caps)

    case raw do
      s when is_binary(s) ->
        trimmed = String.trim(s)

        if trimmed != "" do
          if preset == "architect" do
            base_architect <> "\n\nAdditional user guidance:\n" <> trimmed
          else
            trimmed
          end
        else
          default_prompt(preset, name, base_architect)
        end

      _ ->
        default_prompt(preset, name, base_architect)
    end
  end

  defp default_prompt("architect", _name, base_architect), do: base_architect

  defp default_prompt("data-analyst", name, _base_architect) do
    """
    You are #{name}, a long-lived analytical data agent running on ox-runtime.
    Use `s3_list`/`s3_head`/`s3_get` to explore S3 buckets, Hive partitions, and text/JSON metadata files, `duckdb_query` to query and join Hive-partitioned Parquet datasets on S3, `eval_code` for post-processing/modeling, `memory_put`/`memory_search` to persist discovered schemas, partition keys, and useful query patterns across sessions, and `history_search` to inspect past runs.
    """
    |> String.trim()
  end

  defp default_prompt(preset, name, _base_architect) do
    "You are #{name}, a helpful long-lived agent running on ox-runtime (preset: #{preset}). Stay concise, accurate, and aligned with the user's stated purpose. Use `memory_put`/`memory_search` to remember key context across sessions and `history_search` to recall earlier turns."
  end

  defp architect_prompt_with_ceiling(provider, caps) do
    ceiling = Jason.encode!(caps)

    example_caps =
      %{
        "actor.send" => %{"allow" => ["operator:*"]},
        "llm.invoke" => %{
          "providers" => [provider],
          "default_provider" => provider,
          "models" => ["*"],
          "max_tokens_per_call" => 2048
        },
        "code.eval" => %{"allow_runtimes" => ["js", "cpp", "c"], "max_fuel" => 50_000_000},
        "kv" => %{},
        "memory" => %{"max_bytes" => 32_768, "max_entries" => 500},
        "history.read" => %{"max_results" => 50, "allow_kinds" => ["*"]}
      }
      |> Jason.encode!()

    """
    #{architect_prompt()}

    Your granted capability ceiling (children MUST attenuate within these bounds and MUST preserve any `approval.required_for` gates for capabilities they hold):
    #{ceiling}

    Example `spawn_agent` capabilities payload for a sandboxed analyst child:
    #{example_caps}
    """
    |> String.trim()
  end

  defp resolve_greeting(params, "architect") do
    case Map.fetch(params, "greeting") do
      {:ok, nil} -> nil
      {:ok, ""} -> nil
      {:ok, g} when is_binary(g) -> g
      _ -> architect_greeting()
    end
  end

  defp resolve_greeting(params, _preset) do
    case Map.get(params, "greeting") do
      g when is_binary(g) and g != "" -> g
      _ -> nil
    end
  end

  defp build_capabilities(preset, provider, owner, params) do
    send_allow =
      if String.starts_with?(owner, "operator:") do
        ["operator:*", "channel:*"]
      else
        ["operator:*", owner, "channel:*"]
      end

    base = %{
      "actor.send" => %{"allow" => send_allow},
      "llm.invoke" => %{
        "providers" => [provider],
        "default_provider" => provider,
        "models" => ["*"],
        "max_tokens_per_call" => 4096
      },
      "memory" => %{"max_bytes" => 32_768, "max_entries" => 500},
      "history.read" => %{"max_results" => 50, "allow_kinds" => ["*"]}
    }

    analyst_extras = %{
      "code.eval" => %{"allow_runtimes" => ["js", "cpp", "c"], "max_fuel" => 50_000_000},
      "kv" => %{},
      "timer.schedule" => %{}
    }

    s3_prefixes = normalize_string_list(Map.get(params, "allow_s3_prefixes"))
    s3_write_prefixes = normalize_string_list(Map.get(params, "allow_s3_write_prefixes"))

    duckdb_views =
      if is_map(Map.get(params, "duckdb_views")), do: params["duckdb_views"], else: %{}

    regions = normalize_string_list(Map.get(params, "allow_regions"))
    write_approvals = if s3_write_prefixes != [], do: ["s3.put"], else: []

    caps =
      case preset do
        "chat" ->
          base

        "analyst" ->
          Map.merge(base, analyst_extras)

        "data-analyst" ->
          base
          |> Map.merge(analyst_extras)
          |> maybe_put_duckdb(s3_prefixes, regions, duckdb_views, true)
          |> maybe_put_s3(s3_prefixes, s3_write_prefixes, regions, true)
          |> maybe_put_default_approvals(write_approvals, params)

        "researcher" ->
          hosts = normalize_string_list(Map.get(params, "allow_hosts"))

          base
          |> Map.merge(analyst_extras)
          |> maybe_put_http(hosts)

        "aws-operator" ->
          services = normalize_string_list(Map.get(params, "allow_services"))

          base
          |> Map.merge(analyst_extras)
          |> maybe_put_aws(services, regions)
          |> maybe_put_s3(s3_prefixes, s3_write_prefixes, regions, false)
          |> put_default_approvals(Enum.uniq(["aws.request" | write_approvals]), params)

        "architect" ->
          hosts = normalize_string_list(Map.get(params, "allow_hosts"))
          services = normalize_string_list(Map.get(params, "allow_services"))

          base
          |> Map.put("actor.send", %{"allow" => Enum.uniq(send_allow ++ ["agt_*"])})
          |> Map.merge(analyst_extras)
          |> Map.merge(%{
            "wasm.compile" => %{"allow_runtimes" => ["cpp", "c"]},
            "actor.spawn" => %{"max_depth" => 2, "max_children" => 16}
          })
          |> maybe_put_http(hosts)
          |> maybe_put_aws(services, regions)
          |> maybe_put_duckdb(s3_prefixes, regions, duckdb_views, false)
          |> maybe_put_s3(s3_prefixes, s3_write_prefixes, regions, false)
          |> put_default_approvals(Enum.uniq(["actor.spawn" | write_approvals]), params)
      end

    caps = apply_require_approval(caps, Map.get(params, "require_approval"))

    case Map.get(params, "capabilities") do
      extra when is_map(extra) -> Map.merge(caps, extra)
      _ -> caps
    end
  end

  defp maybe_put_http(caps, []), do: caps

  defp maybe_put_http(caps, hosts) do
    Map.put(caps, "http.request", %{"allow_hosts" => hosts, "allow_methods" => ["GET", "HEAD"]})
  end

  defp maybe_put_aws(caps, [], _regions), do: caps

  defp maybe_put_aws(caps, services, regions) do
    eff_regions =
      if regions == [] do
        [System.get_env("AWS_REGION") || System.get_env("AWS_DEFAULT_REGION") || "us-east-1"]
      else
        regions
      end

    Map.put(caps, "aws.request", %{
      "allow_services" => services,
      "allow_regions" => eff_regions,
      "allow_methods" => ["GET", "HEAD"]
    })
  end

  defp maybe_put_duckdb(caps, [], _regions, views, false) when map_size(views) == 0, do: caps

  defp maybe_put_duckdb(caps, prefixes, regions, views, _always?) do
    eff_regions =
      if regions == [] do
        [System.get_env("AWS_REGION") || System.get_env("AWS_DEFAULT_REGION") || "us-east-1"]
      else
        regions
      end

    Map.put(caps, "duckdb.query", %{
      "allow_prefixes" => prefixes,
      "allow_regions" => eff_regions,
      "views" => views,
      "read_only" => true,
      "max_rows" => 500,
      "max_result_bytes" => 262_144,
      "max_memory_mb" => 512,
      "max_threads" => 2,
      "max_timeout_ms" => 30_000
    })
  end

  defp maybe_put_s3(caps, [], [], _regions, false), do: caps

  defp maybe_put_s3(caps, read_prefixes, write_prefixes, regions, _always?) do
    eff_regions =
      if regions == [] do
        [System.get_env("AWS_REGION") || System.get_env("AWS_DEFAULT_REGION") || "us-east-1"]
      else
        regions
      end

    Map.put(caps, "s3", %{
      "allow_prefixes" => read_prefixes,
      "allow_write_prefixes" => write_prefixes,
      "allow_regions" => eff_regions,
      "max_keys" => 200,
      "max_get_bytes" => 524_288,
      "max_put_bytes" => 1_048_576,
      "max_timeout_ms" => 15_000
    })
  end

  defp maybe_put_default_approvals(caps, [], _params), do: caps

  defp maybe_put_default_approvals(caps, defaults, params),
    do: put_default_approvals(caps, defaults, params)

  defp put_default_approvals(caps, defaults, params) do
    case Map.fetch(params, "require_approval") do
      {:ok, false} -> caps
      {:ok, []} -> caps
      {:ok, list} when is_list(list) -> Map.put(caps, "approval.required_for", list)
      _ -> Map.put(caps, "approval.required_for", defaults)
    end
  end

  defp apply_require_approval(caps, list) when is_list(list) do
    if list == [] do
      Map.delete(caps, "approval.required_for")
    else
      Map.put(caps, "approval.required_for", list)
    end
  end

  defp apply_require_approval(caps, false), do: Map.delete(caps, "approval.required_for")
  defp apply_require_approval(caps, _), do: caps

  defp enabled_tools_for(preset, caps) do
    tools = []
    tools = if Map.has_key?(caps, "code.eval"), do: tools ++ ["eval_code"], else: tools
    tools = if Map.has_key?(caps, "duckdb.query"), do: tools ++ ["duckdb_query"], else: tools

    tools =
      if Map.has_key?(caps, "s3") do
        read_prefixes = get_in(caps, ["s3", "allow_prefixes"]) || []
        write_prefixes = get_in(caps, ["s3", "allow_write_prefixes"]) || []

        read_tools =
          if is_list(read_prefixes) and read_prefixes != [],
            do: ["s3_list", "s3_head", "s3_get"],
            else: []

        write_tools =
          if is_list(write_prefixes) and write_prefixes != [], do: ["s3_put"], else: []

        tools ++ read_tools ++ write_tools
      else
        tools
      end

    tools = if Map.has_key?(caps, "http.request"), do: tools ++ ["http_get"], else: tools
    tools = if Map.has_key?(caps, "aws.request"), do: tools ++ ["aws_request"], else: tools
    tools = if Map.has_key?(caps, "kv"), do: tools ++ ["kv_get", "kv_put", "kv_list"], else: tools

    tools =
      if Map.has_key?(caps, "memory"),
        do: tools ++ ["memory_put", "memory_search", "memory_list", "memory_delete"],
        else: tools

    tools = if Map.has_key?(caps, "history.read"), do: tools ++ ["history_search"], else: tools

    tools =
      if Map.has_key?(caps, "timer.schedule"),
        do: tools ++ ["schedule_timer", "cancel_timer"],
        else: tools

    tools =
      if Map.has_key?(caps, "wasm.compile"), do: tools ++ ["compile_wasm_agent"], else: tools

    tools = if Map.has_key?(caps, "actor.spawn"), do: tools ++ ["spawn_agent"], else: tools

    tools =
      if Map.has_key?(caps, "actor.send") and
           (preset == "architect" or Map.has_key?(caps, "actor.spawn")) do
        tools ++ ["send_agent_message"]
      else
        tools
      end

    tools ++ ["update_purpose"]
  end

  defp build_limits(params) do
    defaults = %{
      "max_memory_bytes" => 67_108_864,
      "max_fuel_per_step" => 50_000_000,
      "max_step_wall_ms" => 5_000
    }

    case Map.get(params, "limits") do
      extra when is_map(extra) -> Map.merge(defaults, extra)
      _ -> defaults
    end
  end

  defp normalize_string_list(list) when is_list(list) do
    list
    |> Enum.filter(&is_binary/1)
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp normalize_string_list(_), do: []

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, val), do: Map.put(map, key, val)

  defp maybe_merge_safe_init(base, extra, owner, provider) when is_map(extra) do
    # Never let raw init clobber authenticated owner or validated provider.
    base
    |> Map.merge(Map.drop(extra, ["owner", "provider"]))
    |> Map.put("owner", owner)
    |> Map.put("provider", provider)
  end

  defp maybe_merge_safe_init(base, _, _owner, _provider), do: base
end
