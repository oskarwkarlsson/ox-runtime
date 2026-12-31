defmodule OxRuntime.CapabilityProxy do
  @moduledoc """
  Deny-by-default capability validator and effect executor.

  WASM guests never perform I/O directly. Every effect returned from `step/2`
  passes through `execute_effects/3`, which enforces manifest grants, approval
  gates, and child attenuation rules before acting on the host.

  Returns deferred host actions (`{:approval_required, effect}`,
  `{:llm_invoke, effect}`, `{:http_request, effect}`, `{:aws_request, effect}`)
  for `AgentServer` to supervise asynchronously.
  """

  alias OxRuntime.{EventBus, ID, LlmProvider, Packages, Store, TimerWheel}

  alias OxRuntime.Egress.{
    AwsClient,
    CodeEvaluator,
    DuckDB,
    FtlcCompiler,
    HttpClient,
    PluginExecutor,
    S3Client
  }

  @type deferred_action ::
          {:approval_required, map()}
          | {:llm_invoke, map()}
          | {:http_request, map()}
          | {:aws_request, map()}
          | {:s3_op, String.t(), map()}
          | {:code_eval, map()}
          | {:wasm_compile, map()}
          | {:duckdb_query, map()}
          | {:actor_spawn, map()}
          | {:tool_invoke, map()}
          | {:immediate_result, String.t(), String.t(), map()}

  @spec execute_effects(map(), [map()], (String.t(), map() -> any())) :: [deferred_action()]
  def execute_effects(agent_meta, effects, emit_event_fn) when is_list(effects) do
    Enum.flat_map(effects, &execute_one(agent_meta, &1, emit_event_fn))
  end

  @spec execute_approved(map(), map(), (String.t(), map() -> any())) :: map()
  def execute_approved(agent_meta, effect, emit_event_fn) do
    agent_id = agent_meta.agent_id
    caps = Map.get(agent_meta.spec, "capabilities", %{})
    kind = Map.get(effect, "kind", "")
    effect_id = safe_effect_id(Map.get(effect, "effect_id"))
    input = Map.get(effect, "input", %{})

    case kind do
      "http.request" ->
        grant = Map.get(caps, "http.request", %{})

        case HttpClient.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "http_status" => res["http_status"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      "aws.request" ->
        grant = Map.get(caps, "aws.request", %{})

        case AwsClient.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "http_status" => res["http_status"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      "code.eval" ->
        grant = Map.get(caps, "code.eval", %{})

        case CodeEvaluator.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "fuel_used" => res["fuel_used"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      "wasm.compile" ->
        grant = Map.get(caps, "wasm.compile", %{})

        case FtlcCompiler.compile_agent(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "sha256" => res["sha256"],
              "bytes" => res["bytes"],
              "compile_ms" => res["compile_ms"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      "duckdb.query" ->
        grant = Map.get(caps, "duckdb.query", %{})

        case DuckDB.execute(input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "row_count" => res["row_count"],
              "truncated" => res["truncated"],
              "duration_ms" => res["duration_ms"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => kind,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", kind)
            |> Map.put("approved", true)
        end

      s3_op when s3_op in ["s3.list", "s3.head", "s3.get", "s3.put"] ->
        grant = Map.get(caps, "s3", %{})

        case S3Client.execute(s3_op, input, grant) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => s3_op,
              "status" => res["status"],
              "uri" => res["uri"],
              "bytes" => res["bytes"],
              "key_count" => res["key_count"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", s3_op)
            |> Map.put("approved", true)

          {:error, err} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => s3_op,
              "status" => err["status"],
              "reason" => err["reason"]
            })

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", s3_op)
            |> Map.put("approved", true)
        end

      "kv.get" ->
        execute_kv_get(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "kv.list" ->
        execute_kv_list(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "memory.put" ->
        execute_memory_put(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "memory.search" ->
        execute_memory_search(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "memory.list" ->
        execute_memory_list(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "memory.delete" ->
        execute_memory_delete(agent_id, caps, effect_id, input, emit_event_fn)
        |> Map.put("approved", true)

      "history.search" ->
        execute_history_search(
          agent_id,
          caps,
          effect_id,
          input,
          emit_event_fn,
          Map.get(effect, "channel_id")
        )
        |> Map.put("approved", true)

      "tool.invoke" ->
        exec_opts =
          case Map.get(effect, "package_sha256") do
            sha when is_binary(sha) and sha != "" -> [expected_sha256: sha]
            _ -> []
          end

        case PluginExecutor.execute(agent_meta, input, exec_opts) do
          {:ok, res} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "tool.invoke",
              "package" => res["package"],
              "package_kind" => "tool",
              "package_version" => res["package_version"],
              "package_sha256" => res["package_sha256"],
              "runtime" => res["runtime"],
              "duration_ms" => res["duration_ms"]
            })

            res
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", "tool.invoke")
            |> Map.put("approved", true)

          {:error, err} ->
            ev_kind =
              if err["status"] == "denied", do: "capability.denied", else: "effect.completed"

            emit_event_fn.(
              ev_kind,
              %{
                "effect_id" => effect_id,
                "kind" => "tool.invoke",
                "package" => err["package"],
                "package_kind" => "tool",
                "package_version" => err["package_version"],
                "status" => err["status"] || "error",
                "reason" => err["reason"],
                "duration_ms" => err["duration_ms"]
              }
              |> Enum.reject(fn {_k, v} -> is_nil(v) end)
              |> Map.new()
            )

            err
            |> Map.put("effect_id", effect_id)
            |> Map.put("kind", "tool.invoke")
            |> Map.put("approved", true)
        end

      _ ->
        run_effect(agent_meta, caps, effect_id, kind, input, emit_event_fn)
        %{"effect_id" => effect_id, "kind" => kind, "status" => "completed", "approved" => true}
    end
  end

  @spec attenuate_ok?(map(), map(), keyword()) :: boolean()
  def attenuate_ok?(parent_caps, child_caps, opts \\ [])
      when is_map(parent_caps) and is_map(child_caps) do
    parent_agent_id = Keyword.get(opts, :parent_agent_id)
    parent_required_approvals = Map.get(parent_caps, "approval.required_for", [])
    child_required_approvals = Map.get(child_caps, "approval.required_for", [])

    caps_ok? =
      Enum.all?(child_caps, fn
        {"approval.required_for", list} ->
          is_list(list)

        {cap_key, child_grant} ->
          case Map.fetch(parent_caps, cap_key) do
            {:ok, parent_grant} ->
              grant_attenuate_ok?(cap_key, parent_grant, child_grant, parent_agent_id)

            :error ->
              false
          end
      end)

    approvals_preserved? =
      if is_list(parent_required_approvals) and is_list(child_required_approvals) do
        Enum.all?(parent_required_approvals, fn req_kind ->
          # If the child holds the capability for req_kind, it must keep the approval gate.
          not granted?(child_caps, req_kind) or req_kind in child_required_approvals
        end)
      else
        true
      end

    caps_ok? and approvals_preserved?
  end

  @spec limits_attenuate_ok?(map(), map()) :: boolean()
  def limits_attenuate_ok?(parent_limits, child_limits)
      when is_map(parent_limits) and is_map(child_limits) do
    parent_ok? =
      Enum.all?(parent_limits, fn {k, parent_val} ->
        if is_number(parent_val) and parent_val > 0 do
          case Map.get(child_limits, k) do
            child_val when k == "budget_usd" and is_number(child_val) ->
              child_val > 0 and child_val <= parent_val

            child_val when is_integer(child_val) ->
              child_val > 0 and child_val <= parent_val

            _ ->
              false
          end
        else
          true
        end
      end)

    child_ok? =
      Enum.all?(child_limits, fn {k, child_val} ->
        case Map.get(parent_limits, k) do
          parent_val when is_number(parent_val) and parent_val > 0 ->
            if k == "budget_usd" do
              is_number(child_val) and child_val > 0 and child_val <= parent_val
            else
              is_integer(child_val) and child_val > 0 and child_val <= parent_val
            end

          _ ->
            true
        end
      end)

    parent_ok? and child_ok?
  end

  defp execute_one(agent_meta, effect, emit_event_fn) do
    caps = Map.get(agent_meta.spec, "capabilities", %{})
    approval_required = Map.get(caps, "approval.required_for", [])
    kind = Map.get(effect, "kind", "")
    effect_id = safe_effect_id(Map.get(effect, "effect_id"))
    input = Map.get(effect, "input", %{})

    normalized =
      %{"effect_id" => effect_id, "kind" => kind, "input" => input}
      |> maybe_put_channel_id(Map.get(effect, "channel_id"))

    cond do
      not granted?(caps, kind) ->
        reason = "capability not granted in agent manifest"

        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => kind,
          "reason" => reason
        })

        if expects_effect_result?(kind) do
          [
            {:immediate_result, effect_id, kind,
             %{
               "effect_id" => effect_id,
               "kind" => kind,
               "status" => "denied",
               "reason" => reason
             }}
          ]
        else
          []
        end

      kind == "llm.invoke" and match?({:error, _}, check_llm_grant(caps, input)) ->
        {:error, reason} = check_llm_grant(caps, input)

        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => kind,
          "reason" => reason
        })

        [
          {:immediate_result, effect_id, kind,
           %{
             "effect_id" => effect_id,
             "kind" => kind,
             "status" => "denied",
             "reason" => reason
           }}
        ]

      kind == "actor.spawn" and
          match?(
            {:error, _},
            validate_actor_spawn(agent_meta, input, Map.get(agent_meta, :spawned_children, 0))
          ) ->
        {:error, reason} =
          validate_actor_spawn(agent_meta, input, Map.get(agent_meta, :spawned_children, 0))

        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => kind,
          "reason" => reason
        })

        [
          {:immediate_result, effect_id, kind,
           %{
             "effect_id" => effect_id,
             "kind" => kind,
             "status" => "denied",
             "reason" => reason
           }}
        ]

      kind == "skill.read" ->
        result_body = execute_skill_read(agent_meta.agent_id, effect_id, input, emit_event_fn)
        [{:immediate_result, effect_id, "skill.read", result_body}]

      kind == "tool.invoke" ->
        handle_tool_invoke(agent_meta.agent_id, approval_required, normalized, emit_event_fn)

      kind in approval_required ->
        emit_event_fn.("approval.requested", normalized)
        [{:approval_required, normalized}]

      kind == "llm.invoke" ->
        [{:llm_invoke, normalized}]

      kind == "http.request" ->
        [{:http_request, normalized}]

      kind == "aws.request" ->
        [{:aws_request, normalized}]

      kind == "code.eval" ->
        [{:code_eval, normalized}]

      kind == "wasm.compile" ->
        [{:wasm_compile, normalized}]

      kind == "duckdb.query" ->
        [{:duckdb_query, normalized}]

      kind in ["s3.list", "s3.head", "s3.get", "s3.put"] ->
        [{:s3_op, kind, normalized}]

      kind == "actor.spawn" ->
        [{:actor_spawn, normalized}]

      kind == "kv.get" ->
        result_body = execute_kv_get(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)
        [{:immediate_result, effect_id, "kv.get", result_body}]

      kind == "kv.list" ->
        result_body = execute_kv_list(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)
        [{:immediate_result, effect_id, "kv.list", result_body}]

      kind == "memory.put" ->
        result_body =
          execute_memory_put(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)

        [{:immediate_result, effect_id, "memory.put", result_body}]

      kind == "memory.search" ->
        result_body =
          execute_memory_search(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)

        [{:immediate_result, effect_id, "memory.search", result_body}]

      kind == "memory.list" ->
        result_body =
          execute_memory_list(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)

        [{:immediate_result, effect_id, "memory.list", result_body}]

      kind == "memory.delete" ->
        result_body =
          execute_memory_delete(agent_meta.agent_id, caps, effect_id, input, emit_event_fn)

        [{:immediate_result, effect_id, "memory.delete", result_body}]

      kind == "history.search" ->
        result_body =
          execute_history_search(
            agent_meta.agent_id,
            caps,
            effect_id,
            input,
            emit_event_fn,
            Map.get(normalized, "channel_id")
          )

        [{:immediate_result, effect_id, "history.search", result_body}]

      true ->
        run_effect(agent_meta, caps, effect_id, kind, input, emit_event_fn)
        []
    end
  end

  defp expects_effect_result?(kind)
       when kind in [
              "llm.invoke",
              "http.request",
              "aws.request",
              "code.eval",
              "wasm.compile",
              "duckdb.query",
              "s3.list",
              "s3.head",
              "s3.get",
              "s3.put",
              "actor.spawn",
              "kv.get",
              "kv.list",
              "memory.put",
              "memory.search",
              "memory.list",
              "memory.delete",
              "history.search",
              "skill.read",
              "tool.invoke"
            ],
       do: true

  defp expects_effect_result?(_), do: false

  @doc """
  Validates an `actor.spawn` request against capability attenuation, resource
  limit attenuation, spawn depth/fanout ceilings, and artifact allowlists.
  Returns `{:ok, {child_spec, child_init}}` or `{:error, reason}`.
  """
  @spec validate_actor_spawn(map(), map(), non_neg_integer()) ::
          {:ok, {map(), map()}} | {:error, String.t()}
  def validate_actor_spawn(agent_meta, input, spawned_children \\ 0)
      when is_map(agent_meta) and is_map(input) do
    parent_spec = agent_meta.spec
    parent_caps = Map.get(parent_spec, "capabilities", %{})
    grant = effective_grant("actor.spawn", Map.get(parent_caps, "actor.spawn", %{}))
    child_caps = Map.get(input, "capabilities", %{})
    parent_limits = Map.get(parent_spec, "limits", %{})
    raw_child_limits = Map.get(input, "limits", %{})

    child_limits =
      if is_map(raw_child_limits),
        do: Map.merge(parent_limits, raw_child_limits),
        else: raw_child_limits

    parent_depth = Map.get(parent_spec, "spawn_depth", 0)
    child_depth = parent_depth + 1
    max_depth = min(Map.get(grant, "max_depth", 2), 5)
    max_children = min(Map.get(grant, "max_children", 8), 32)
    allow_artifacts = Map.get(grant, "allow_artifacts", ["*"])

    parent_sha = get_in(parent_spec, ["artifact", "sha256"])
    parent_ver = get_in(parent_spec, ["artifact", "version"]) || "0.1.0"

    child_sha =
      Map.get(input, "artifact_sha256") ||
        get_in(input, ["artifact", "sha256"]) ||
        parent_sha

    child_ver =
      Map.get(input, "artifact_version") ||
        get_in(input, ["artifact", "version"]) ||
        parent_ver

    child_init = Map.get(input, "init", %{})

    cond do
      not is_map(child_caps) ->
        {:error, "child capabilities must be a JSON object"}

      not is_map(child_limits) ->
        {:error, "child limits must be a JSON object"}

      not is_map(child_init) ->
        {:error, "child init config must be a JSON object"}

      not OxRuntime.ArtifactCache.valid_sha256?(child_sha) ->
        {:error, "invalid child artifact sha256"}

      not ("*" in allow_artifacts or child_sha in allow_artifacts) ->
        {:error, "artifact #{child_sha} not in actor.spawn allow_artifacts"}

      child_depth > max_depth ->
        {:error, "spawn depth (#{child_depth}) exceeds max_depth (#{max_depth})"}

      child_depth == max_depth and Map.has_key?(child_caps, "actor.spawn") ->
        {:error, "child at max_depth (#{max_depth}) cannot hold actor.spawn capability"}

      spawned_children >= max_children ->
        {:error, "max_children (#{max_children}) exceeded"}

      not attenuate_ok?(parent_caps, child_caps, parent_agent_id: agent_meta.agent_id) ->
        {:error, "child capabilities exceed parent grants"}

      not limits_attenuate_ok?(parent_limits, child_limits) ->
        {:error, "child limits exceed parent limits"}

      true ->
        name =
          case Map.get(input, "name") do
            n when is_binary(n) and n != "" -> String.trim(n)
            _ -> "child-of-#{agent_meta.agent_id}"
          end

        cond do
          not OxRuntime.Presets.valid_name?(name) ->
            {:error, "invalid child agent name #{inspect(name)}"}

          match?({:ok, %{status: st}} when st != "terminated", Store.get_agent_by_name(name)) ->
            {:error, "child agent name #{inspect(name)} is already in use by an active agent"}

          true ->
            version =
              case child_ver do
                v when is_binary(v) and v != "" -> v
                _ -> parent_ver
              end

            child_spec = %{
              "name" => name,
              "parent_agent_id" => agent_meta.agent_id,
              "spawn_depth" => child_depth,
              "artifact" => %{
                "sha256" => child_sha,
                "version" => version,
                "abi" => "ox-step-v0"
              },
              "capabilities" => child_caps,
              "limits" => child_limits
            }

            {:ok, {child_spec, child_init}}
        end
    end
  end

  defp check_llm_grant(caps, input) do
    grant = Map.get(caps, "llm.invoke", %{})
    allowed_models = Map.get(grant, "models", [])
    allowed_providers = Map.get(grant, "providers")
    provider_name = LlmProvider.effective_provider_name(input, grant)
    model = Map.get(input, "model", "default")
    max_tokens_cap = Map.get(grant, "max_tokens_per_call")
    requested_tokens = Map.get(input, "max_tokens")

    cond do
      is_list(allowed_providers) and not provider_allowed?(provider_name, allowed_providers) ->
        {:error, "provider #{inspect(provider_name)} not allowed in llm.invoke grant"}

      match?({:error, _}, LlmProvider.resolve(provider_name)) ->
        {:error, "unknown llm provider #{inspect(provider_name)}"}

      not (is_list(allowed_models) and model_allowed?(model, allowed_models)) ->
        {:error, "model #{inspect(model)} not allowed in llm.invoke grant"}

      not is_nil(requested_tokens) and not is_integer(requested_tokens) ->
        {:error, "max_tokens must be a non-negative integer"}

      is_integer(requested_tokens) and requested_tokens < 0 ->
        {:error, "max_tokens must be non-negative"}

      is_integer(max_tokens_cap) and is_integer(requested_tokens) and
          requested_tokens > max_tokens_cap ->
        {:error,
         "max_tokens (#{requested_tokens}) exceeds max_tokens_per_call (#{max_tokens_cap})"}

      true ->
        :ok
    end
  end

  defp provider_allowed?(provider, allowed_providers) when is_binary(provider) do
    p = String.downcase(provider)

    Enum.any?(allowed_providers, fn
      "*" -> true
      item when is_binary(item) -> String.downcase(item) == p
      _ -> false
    end)
  end

  defp provider_allowed?(_, _), do: false

  defp model_allowed?(model, allowed_models) when is_binary(model) do
    Enum.any?(allowed_models, fn
      "*" -> true
      m when is_binary(m) -> m == model
      _ -> false
    end)
  end

  defp model_allowed?(_model, _allowed_models), do: false

  defp granted?(caps, "send_message"), do: Map.has_key?(caps, "actor.send")
  defp granted?(caps, "timer.schedule"), do: Map.has_key?(caps, "timer.schedule")
  defp granted?(caps, "timer.cancel"), do: Map.has_key?(caps, "timer.schedule")
  defp granted?(caps, "kv.get"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "kv.put"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "kv.delete"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "kv.list"), do: Map.has_key?(caps, "kv")
  defp granted?(caps, "memory.put"), do: Map.has_key?(caps, "memory")
  defp granted?(caps, "memory.search"), do: Map.has_key?(caps, "memory")
  defp granted?(caps, "memory.list"), do: Map.has_key?(caps, "memory")
  defp granted?(caps, "memory.delete"), do: Map.has_key?(caps, "memory")
  defp granted?(caps, "history.search"), do: Map.has_key?(caps, "history.read")
  defp granted?(_caps, "emit_event"), do: true
  defp granted?(caps, "http.request"), do: Map.has_key?(caps, "http.request")
  defp granted?(caps, "aws.request"), do: Map.has_key?(caps, "aws.request")
  defp granted?(caps, "s3.list"), do: Map.has_key?(caps, "s3")
  defp granted?(caps, "s3.head"), do: Map.has_key?(caps, "s3")
  defp granted?(caps, "s3.get"), do: Map.has_key?(caps, "s3")

  defp granted?(caps, "s3.put") do
    case get_in(caps, ["s3", "allow_write_prefixes"]) do
      list when is_list(list) and list != [] -> true
      _ -> false
    end
  end

  defp granted?(caps, "code.eval"), do: Map.has_key?(caps, "code.eval")
  defp granted?(caps, "wasm.compile"), do: Map.has_key?(caps, "wasm.compile")
  defp granted?(caps, "duckdb.query"), do: Map.has_key?(caps, "duckdb.query")
  defp granted?(caps, "actor.spawn"), do: Map.has_key?(caps, "actor.spawn")
  defp granted?(caps, "llm.invoke"), do: Map.has_key?(caps, "llm.invoke")
  # Out-of-band skills and tools authorize via explicit `agent_packages` attachment
  # intersected with host `:policy`'s optional `allowed_capabilities`.
  defp granted?(_caps, "skill.read"), do: OxRuntime.Policy.capability_allowed?("skill.read")
  defp granted?(_caps, "tool.invoke"), do: OxRuntime.Policy.capability_allowed?("tool.invoke")
  defp granted?(_caps, _other), do: false

  defp execute_skill_read(agent_id, effect_id, input, emit_event_fn) do
    name = Map.get(input, "name")
    ref = Map.get(input, "reference")

    if not is_binary(name) or String.trim(name) == "" do
      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "skill.read",
        "status" => "error",
        "reason" => "missing required string \"name\""
      })

      %{
        "effect_id" => effect_id,
        "kind" => "skill.read",
        "status" => "error",
        "reason" => "missing required string \"name\""
      }
    else
      safe_label = String.slice(String.trim(name), 0, 64)

      case Packages.read_skill(agent_id, name, ref) do
        {:ok, skill_data} ->
          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "package" => skill_data["name"],
            "package_kind" => "skill",
            "package_version" => skill_data["version"],
            "package_sha256" => skill_data["sha256"],
            "status" => "ok"
          })

          skill_data
          |> Map.put("effect_id", effect_id)
          |> Map.put("kind", "skill.read")
          |> Map.put("status", "ok")

        {:error, :not_attached} ->
          emit_event_fn.("capability.denied", %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "requested_package" => safe_label,
            "package_kind" => "skill",
            "reason" => "skill #{inspect(safe_label)} is not attached to this agent"
          })

          %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "status" => "denied",
            "reason" => "skill #{inspect(safe_label)} is not attached to this agent"
          }

        {:error, {:reference_not_found, skill}} ->
          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "package" => skill.name,
            "package_kind" => "skill",
            "package_version" => skill.resolved_version,
            "package_sha256" => skill.sha256,
            "status" => "error",
            "reason" => "reference_not_found"
          })

          %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "status" => "error",
            "reason" => "reference_not_found"
          }

        {:error, reason} ->
          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "requested_package" => safe_label,
            "package_kind" => "skill",
            "status" => "error",
            "reason" => to_string(reason)
          })

          %{
            "effect_id" => effect_id,
            "kind" => "skill.read",
            "status" => "error",
            "reason" => to_string(reason)
          }
      end
    end
  end

  defp handle_tool_invoke(agent_id, approval_required, normalized, emit_event_fn) do
    effect_id = normalized["effect_id"]
    input = normalized["input"] || %{}
    tool_name = Map.get(input, "name")

    cond do
      not is_binary(tool_name) or String.trim(tool_name) == "" ->
        reason = "tool.invoke requires non-empty string \"name\""

        emit_event_fn.("effect.completed", %{
          "effect_id" => effect_id,
          "kind" => "tool.invoke",
          "status" => "error",
          "reason" => reason
        })

        [
          {:immediate_result, effect_id, "tool.invoke",
           %{
             "effect_id" => effect_id,
             "kind" => "tool.invoke",
             "status" => "error",
             "reason" => reason
           }}
        ]

      true ->
        safe_label = String.slice(String.trim(tool_name), 0, 64)

        case Packages.resolve_attached(agent_id, "tool", tool_name) do
          {:error, :not_attached} ->
            reason = "tool #{inspect(safe_label)} is not attached to this agent"

            emit_event_fn.("capability.denied", %{
              "effect_id" => effect_id,
              "kind" => "tool.invoke",
              "requested_package" => safe_label,
              "package_kind" => "tool",
              "reason" => reason
            })

            [
              {:immediate_result, effect_id, "tool.invoke",
               %{
                 "effect_id" => effect_id,
                 "kind" => "tool.invoke",
                 "status" => "denied",
                 "reason" => reason
               }}
            ]

          {:error, :version_not_found} ->
            reason = "attached tool #{inspect(safe_label)} version could not be resolved"

            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "tool.invoke",
              "requested_package" => safe_label,
              "package_kind" => "tool",
              "status" => "error",
              "reason" => reason
            })

            [
              {:immediate_result, effect_id, "tool.invoke",
               %{
                 "effect_id" => effect_id,
                 "kind" => "tool.invoke",
                 "status" => "error",
                 "reason" => reason
               }}
            ]

          {:ok, tool} ->
            needs_approval? =
              tool.require_approval or
                "tool.invoke" in approval_required or
                "tool:#{tool.name}" in approval_required or
                (tool.runtime == "http" and "http.request" in approval_required) or
                (tool.runtime in ["js", "cpp", "c"] and "code.eval" in approval_required)

            if needs_approval? do
              enriched =
                normalized
                |> Map.put("package", tool.name)
                |> Map.put("package_kind", "tool")
                |> Map.put("package_version", tool.resolved_version)
                |> Map.put("package_sha256", tool.sha256)
                |> Map.put("runtime", tool.runtime)
                |> then(fn m ->
                  if tool.runtime == "http" do
                    m
                    |> Map.put("http_method", Map.get(tool.payload, "method", "GET"))
                    |> Map.put("http_url", Map.get(tool.payload, "url", ""))
                  else
                    m
                  end
                end)

              emit_event_fn.("approval.requested", enriched)
              [{:approval_required, enriched}]
            else
              [{:tool_invoke, normalized}]
            end
        end
    end
  end

  defp run_effect(agent_meta, caps, effect_id, "send_message", input, emit_event_fn) do
    agent_id = agent_meta.agent_id
    to = Map.get(input, "to")
    allow = get_in(caps, ["actor.send", "allow"]) || []
    msg_kind = Map.get(input, "kind", "actor.message")

    cond do
      not is_binary(msg_kind) or reserved_runtime_kind?(msg_kind) or
          String.starts_with?(msg_kind, "purpose.") ->
        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => "send_message",
          "reason" => "message kind #{inspect(msg_kind)} is reserved for operators/runtime"
        })

      is_binary(to) and to != "" and target_allowed?(to, allow) ->
        cond do
          String.starts_with?(to, "channel:") ->
            channel_ref = String.replace_prefix(to, "channel:", "")
            body = Map.get(input, "body", %{})
            text = if is_map(body), do: Map.get(body, "text"), else: nil

            if not is_binary(text) do
              emit_event_fn.("capability.denied", %{
                "effect_id" => effect_id,
                "kind" => "send_message",
                "reason" => "channel post requires string body.text"
              })
            else
              case OxRuntime.Channels.post_agent_message(channel_ref, agent_id, text) do
                {:ok, ev} ->
                  emit_event_fn.(msg_kind, %{
                    "effect_id" => effect_id,
                    "from" => agent_id,
                    "to" => to,
                    "channel_id" => ev["channel_id"],
                    "channel_seq" => ev["seq"],
                    "body" => body
                  })

                {:error, reason} ->
                  emit_event_fn.("capability.denied", %{
                    "effect_id" => effect_id,
                    "kind" => "send_message",
                    "reason" => "channel post denied (#{inspect(reason)})"
                  })
              end
            end

          true ->
            msg = %{
              "v" => 0,
              "type" => "message",
              "id" => ID.generate("msg"),
              "from" => agent_id,
              "to" => to,
              "kind" => msg_kind,
              "reply_to" => Map.get(input, "reply_to"),
              "body" => Map.get(input, "body", %{}),
              "ts_ms" => System.system_time(:millisecond)
            }

            emit_event_fn.(msg["kind"], %{
              "effect_id" => effect_id,
              "from" => agent_id,
              "to" => to,
              "body" => msg["body"]
            })

            if String.starts_with?(to, "agt_") do
              if Process.whereis(OxRuntime.TaskSupervisor) do
                _ =
                  Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
                    _ = OxRuntime.send_message(to, msg)
                  end)
              else
                _ = Task.start(fn -> _ = OxRuntime.send_message(to, msg) end)
              end
            else
              EventBus.deliver_to_address(to, msg)
            end
        end

      true ->
        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => "send_message",
          "reason" => "recipient #{inspect(to)} not allowed"
        })
    end
  end

  defp run_effect(agent_meta, _caps, effect_id, "timer.schedule", input, emit_event_fn) do
    agent_id = agent_meta.agent_id
    raw_timer_id = Map.get(input, "timer_id")
    timer_id = if is_nil(raw_timer_id), do: ID.generate("tmr"), else: raw_timer_id
    delay_ms = Map.get(input, "delay_ms", 0)
    payload = Map.get(input, "payload", %{})
    max_delay = TimerWheel.max_delay_ms()

    cond do
      not (is_binary(timer_id) and timer_id != "" and byte_size(timer_id) <= 128) ->
        emit_event_fn.("effect.completed", %{
          "effect_id" => effect_id,
          "kind" => "timer.schedule",
          "status" => "error",
          "reason" => "timer_id must be a non-empty string (<= 128 bytes)"
        })

      not (is_integer(delay_ms) and delay_ms >= 0 and delay_ms <= max_delay) ->
        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => "timer.schedule",
          "reason" => "delay_ms must be an integer between 0 and #{max_delay}"
        })

      true ->
        case TimerWheel.schedule(timer_id, agent_id, delay_ms, payload) do
          :ok ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "timer.schedule",
              "timer_id" => timer_id,
              "delay_ms" => delay_ms
            })

          {:error, reason} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "timer.schedule",
              "status" => "error",
              "reason" => inspect(reason)
            })
        end
    end
  end

  defp run_effect(agent_meta, _caps, effect_id, "timer.cancel", input, emit_event_fn) do
    timer_id = Map.get(input, "timer_id")

    if is_binary(timer_id) and timer_id != "" do
      :ok = TimerWheel.cancel(agent_meta.agent_id, timer_id)

      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "timer.cancel",
        "timer_id" => timer_id
      })
    else
      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "timer.cancel",
        "status" => "error",
        "reason" => "missing required key \"timer_id\""
      })
    end
  end

  defp run_effect(agent_meta, caps, effect_id, "kv.put", input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_meta.agent_id
    key = Map.get(input, "key")

    max_bytes =
      case get_in(caps, ["kv", "max_bytes"]) do
        n when is_integer(n) and n > 0 -> n
        _ -> 65_536
      end

    cond do
      not (is_binary(key) and key != "" and byte_size(key) <= 256) ->
        emit_event_fn.("effect.completed", %{
          "effect_id" => effect_id,
          "kind" => "kv.put",
          "status" => "error",
          "reason" => "missing required key \"key\" (1..256 bytes)"
        })

      true ->
        case Jason.encode(Map.get(input, "value")) do
          {:ok, val} ->
            if byte_size(val) > max_bytes do
              emit_event_fn.("capability.denied", %{
                "effect_id" => effect_id,
                "kind" => "kv.put",
                "key" => key,
                "reason" => "kv value (#{byte_size(val)} bytes) exceeds max_bytes (#{max_bytes})"
              })
            else
              :ok = Store.kv_put(ns, key, val)

              emit_event_fn.("effect.completed", %{
                "effect_id" => effect_id,
                "kind" => "kv.put",
                "key" => key
              })
            end

          {:error, reason} ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "kv.put",
              "key" => key,
              "status" => "error",
              "reason" => "value not JSON-encodable: #{inspect(reason)}"
            })
        end
    end
  end

  defp run_effect(agent_meta, caps, effect_id, "kv.delete", input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_meta.agent_id
    key = Map.get(input, "key")

    if is_binary(key) and key != "" do
      :ok = Store.kv_delete(ns, key)

      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "kv.delete",
        "key" => key
      })
    else
      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "kv.delete",
        "status" => "error",
        "reason" => "missing required key \"key\""
      })
    end
  end

  defp run_effect(_agent_meta, _caps, effect_id, "emit_event", input, emit_event_fn) do
    kind = Map.get(input, "kind", "app.event")
    payload = Map.get(input, "payload", %{})

    if is_binary(kind) and String.starts_with?(kind, "app.") and is_map(payload) do
      emit_event_fn.(kind, payload)
    else
      emit_event_fn.("capability.denied", %{
        "effect_id" => effect_id,
        "kind" => "emit_event",
        "reason" => "emit_event kind must start with \"app.\" and payload must be a map"
      })
    end
  end

  defp run_effect(_agent_meta, _caps, effect_id, kind, _input, emit_event_fn) do
    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => kind,
      "status" => "executed"
    })
  end

  @reserved_kind_prefixes ~w(
    lifecycle.
    approval.
    capability.
    effect.
    usage.
    budget.
    actor.spawn
    timer.
    message.
    stream.
    step.
    channel.
  )

  @doc false
  def reserved_runtime_kind?(kind) when is_binary(kind) do
    Enum.any?(@reserved_kind_prefixes, &String.starts_with?(kind, &1))
  end

  def reserved_runtime_kind?(_), do: true

  defp execute_kv_get(agent_id, caps, effect_id, input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_id
    key = Map.get(input, "key")

    if is_binary(key) and key != "" do
      case Store.kv_get(ns, key) do
        {:ok, nil} ->
          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "found" => false
          })

          %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "found" => false,
            "value" => nil,
            "status" => "ok"
          }

        {:ok, raw} ->
          decoded =
            case Jason.decode(raw) do
              {:ok, v} -> v
              {:error, _} -> raw
            end

          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "found" => true
          })

          %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "found" => true,
            "value" => decoded,
            "status" => "ok"
          }

        {:error, reason} ->
          reason_str = inspect(reason)

          emit_event_fn.("effect.completed", %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "status" => "error",
            "reason" => reason_str
          })

          %{
            "effect_id" => effect_id,
            "kind" => "kv.get",
            "key" => key,
            "status" => "error",
            "reason" => reason_str
          }
      end
    else
      reason = "missing required key \"key\""

      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "kv.get",
        "status" => "error",
        "reason" => reason
      })

      %{
        "effect_id" => effect_id,
        "kind" => "kv.get",
        "status" => "error",
        "reason" => reason
      }
    end
  end

  defp execute_kv_list(agent_id, caps, effect_id, input, emit_event_fn) do
    ns = get_in(caps, ["kv", "namespace"]) || agent_id
    prefix = if is_binary(Map.get(input, "prefix")), do: input["prefix"], else: ""
    limit = if is_integer(Map.get(input, "limit")), do: input["limit"], else: 100
    keys = Store.kv_list(ns, prefix, limit)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "kv.list",
      "count" => length(keys)
    })

    %{
      "effect_id" => effect_id,
      "kind" => "kv.list",
      "status" => "ok",
      "keys" => keys,
      "count" => length(keys)
    }
  end

  defp execute_memory_put(agent_id, caps, effect_id, input, emit_event_fn) do
    grant = Map.get(caps, "memory", %{})
    ns = Map.get(grant, "namespace") || agent_id

    max_bytes =
      case Map.get(grant, "max_bytes") do
        n when is_integer(n) and n > 0 -> n
        _ -> 32_768
      end

    max_entries =
      case Map.get(grant, "max_entries") do
        n when is_integer(n) and n > 0 -> n
        _ -> 500
      end

    key = Map.get(input, "key")
    content = Map.get(input, "content")

    tags =
      input
      |> Map.get("tags", [])
      |> List.wrap()
      |> Enum.filter(&(is_binary(&1) and byte_size(&1) <= 64))
      |> Enum.take(16)

    cond do
      not (is_binary(key) and String.trim(key) != "" and byte_size(key) <= 256) ->
        memory_error(
          effect_id,
          "memory.put",
          "missing required non-empty string \"key\" (<= 256 bytes)",
          emit_event_fn
        )

      not (is_binary(content) and String.trim(content) != "") ->
        memory_error(
          effect_id,
          "memory.put",
          "missing required non-empty string \"content\"",
          emit_event_fn
        )

      byte_size(content) > max_bytes ->
        reason = "memory content (#{byte_size(content)} bytes) exceeds max_bytes (#{max_bytes})"

        emit_event_fn.("capability.denied", %{
          "effect_id" => effect_id,
          "kind" => "memory.put",
          "key" => key,
          "reason" => reason
        })

        %{
          "effect_id" => effect_id,
          "kind" => "memory.put",
          "status" => "denied",
          "reason" => reason
        }

      true ->
        case Store.memory_put(ns, String.trim(key), content, tags, max_entries) do
          :ok ->
            emit_event_fn.("effect.completed", %{
              "effect_id" => effect_id,
              "kind" => "memory.put",
              "key" => String.trim(key)
            })

            %{
              "effect_id" => effect_id,
              "kind" => "memory.put",
              "status" => "ok",
              "key" => String.trim(key)
            }

          {:error, :max_entries_exceeded} ->
            reason = "memory namespace exceeded max_entries (#{max_entries})"

            emit_event_fn.("capability.denied", %{
              "effect_id" => effect_id,
              "kind" => "memory.put",
              "reason" => reason
            })

            %{
              "effect_id" => effect_id,
              "kind" => "memory.put",
              "status" => "denied",
              "reason" => reason
            }

          {:error, reason} ->
            memory_error(effect_id, "memory.put", inspect(reason), emit_event_fn)
        end
    end
  end

  defp execute_memory_search(agent_id, caps, effect_id, input, emit_event_fn) do
    ns = get_in(caps, ["memory", "namespace"]) || agent_id
    raw_query = Map.get(input, "query", "")
    query = if is_binary(raw_query), do: raw_query, else: ""
    tag = if is_binary(Map.get(input, "tag")), do: input["tag"], else: nil
    limit = if is_integer(Map.get(input, "limit")), do: input["limit"], else: 10
    results = Store.memory_search(ns, query, tag: tag, limit: limit)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "memory.search",
      "count" => length(results)
    })

    %{
      "effect_id" => effect_id,
      "kind" => "memory.search",
      "status" => "ok",
      "results" => results,
      "count" => length(results)
    }
  end

  defp execute_memory_list(agent_id, caps, effect_id, input, emit_event_fn) do
    ns = get_in(caps, ["memory", "namespace"]) || agent_id
    tag = Map.get(input, "tag")
    limit = if is_integer(Map.get(input, "limit")), do: input["limit"], else: 25
    results = Store.memory_list(ns, tag: tag, limit: limit)

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "memory.list",
      "count" => length(results)
    })

    %{
      "effect_id" => effect_id,
      "kind" => "memory.list",
      "status" => "ok",
      "results" => results,
      "count" => length(results)
    }
  end

  defp execute_memory_delete(agent_id, caps, effect_id, input, emit_event_fn) do
    ns = get_in(caps, ["memory", "namespace"]) || agent_id
    key = Map.get(input, "key")

    if is_binary(key) and String.trim(key) != "" do
      :ok = Store.memory_delete(ns, String.trim(key))

      emit_event_fn.("effect.completed", %{
        "effect_id" => effect_id,
        "kind" => "memory.delete",
        "key" => String.trim(key)
      })

      %{
        "effect_id" => effect_id,
        "kind" => "memory.delete",
        "status" => "ok",
        "key" => String.trim(key)
      }
    else
      memory_error(effect_id, "memory.delete", "missing required string \"key\"", emit_event_fn)
    end
  end

  defp execute_history_search(
         agent_id,
         caps,
         effect_id,
         input,
         emit_event_fn,
         scope_channel_id
       ) do
    grant = Map.get(caps, "history.read", %{})
    max_results = min(Map.get(grant, "max_results", 50), 50)
    allow_kinds = Map.get(grant, "allow_kinds", ["*"])
    query = Map.get(input, "query")
    since_seq = if is_integer(Map.get(input, "since_seq")), do: input["since_seq"], else: 0

    req_limit =
      case Map.get(input, "limit") do
        n when is_integer(n) and n > 0 -> min(n, max_results)
        _ -> min(20, max_results)
      end

    req_kinds =
      input
      |> Map.get("kinds", [])
      |> List.wrap()
      |> Enum.filter(&is_binary/1)

    effective_kinds =
      cond do
        "*" in allow_kinds -> req_kinds
        req_kinds == [] -> allow_kinds
        true -> Enum.filter(req_kinds, &(&1 in allow_kinds))
      end

    events =
      if "*" not in allow_kinds and effective_kinds == [] do
        []
      else
        # Host ALWAYS binds agent_id strictly to the calling actor (no cross-agent log inspection),
        # and when invoked from inside a channel, excludes other channels' & operator DM transcripts.
        Store.search_events(agent_id, query,
          kinds: effective_kinds,
          since_seq: since_seq,
          limit: if(is_binary(scope_channel_id), do: min(req_limit * 3, 150), else: req_limit)
        )
        |> filter_events_for_channel_scope(scope_channel_id)
        |> Enum.take(req_limit)
      end

    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => "history.search",
      "count" => length(events)
    })

    %{
      "effect_id" => effect_id,
      "kind" => "history.search",
      "status" => "ok",
      "events" => events,
      "count" => length(events)
    }
  end

  defp filter_events_for_channel_scope(events, nil), do: events

  defp filter_events_for_channel_scope(events, scope_ch_id) when is_binary(scope_ch_id) do
    Enum.filter(events, fn ev ->
      kind = ev["kind"]
      payload = ev["payload"] || %{}

      cond do
        kind in ["message.received", "chat.message", "actor.message"] ->
          ev_ch =
            payload["channel_id"] ||
              get_in(payload, ["body", "channel_id"]) ||
              extract_channel_from_to(payload["to"])

          ev_ch == scope_ch_id

        kind in ["approval.requested", "approval.resolved"] ->
          payload["channel_id"] == scope_ch_id

        true ->
          ev_ch = payload["channel_id"]
          is_nil(ev_ch) or ev_ch == scope_ch_id
      end
    end)
  end

  defp extract_channel_from_to("channel:" <> cid), do: cid
  defp extract_channel_from_to(_), do: nil

  defp memory_error(effect_id, kind, reason, emit_event_fn) do
    emit_event_fn.("effect.completed", %{
      "effect_id" => effect_id,
      "kind" => kind,
      "status" => "error",
      "reason" => reason
    })

    %{
      "effect_id" => effect_id,
      "kind" => kind,
      "status" => "error",
      "reason" => reason
    }
  end

  defp grant_attenuate_ok?(cap_key, parent_grant, child_grant, parent_agent_id)
       when is_map(parent_grant) and is_map(child_grant) do
    parent_grant = effective_grant(cap_key, parent_grant, parent_agent_id)
    child_grant = effective_grant(cap_key, child_grant, nil)

    list_keys = [
      "allow_hosts",
      "allow_services",
      "allow_regions",
      "allow_methods",
      "allow_path_prefixes",
      "allow_prefixes",
      "allow_write_prefixes",
      "allow_kinds",
      "allow_targets",
      "allow_actions",
      "allow_runtimes",
      "allow_artifacts",
      "models",
      "providers",
      "allow"
    ]

    numeric_keys = [
      "max_tokens_per_call",
      "max_bytes",
      "max_entries",
      "max_results",
      "max_rows",
      "max_result_bytes",
      "max_memory_mb",
      "max_threads",
      "max_sql_bytes",
      "max_keys",
      "max_get_bytes",
      "max_put_bytes",
      "max_response_bytes",
      "max_timeout_ms",
      "max_fuel",
      "max_memory_bytes",
      "max_wall_ms",
      "max_output_bytes",
      "max_code_bytes",
      "max_compile_fuel",
      "max_compile_wall_ms",
      "max_compiled_wasm_bytes",
      "max_depth",
      "max_children"
    ]

    bool_safety_keys = [
      "allow_insecure_http",
      "allow_private_ips"
    ]

    lists_ok? =
      Enum.all?(list_keys, fn key ->
        case Map.fetch(parent_grant, key) do
          :error ->
            true

          {:ok, parent_list} when is_list(parent_list) ->
            case Map.fetch(child_grant, key) do
              {:ok, child_list} when is_list(child_list) ->
                allowlist_subset?(key, parent_list, child_list)

              _ ->
                false
            end

          {:ok, _} ->
            false
        end
      end)

    numerics_ok? =
      Enum.all?(numeric_keys, fn key ->
        case Map.fetch(parent_grant, key) do
          :error ->
            true

          {:ok, parent_val} when is_integer(parent_val) and parent_val > 0 ->
            case Map.fetch(child_grant, key) do
              {:ok, child_val} when is_integer(child_val) ->
                child_val > 0 and child_val <= parent_val

              _ ->
                false
            end

          {:ok, _} ->
            false
        end
      end)

    bools_ok? =
      Enum.all?(bool_safety_keys, fn key ->
        parent_val = Map.get(parent_grant, key, false) == true
        child_val = Map.get(child_grant, key, false) == true
        not child_val or parent_val
      end)

    ns_ok? =
      case Map.fetch(parent_grant, "namespace") do
        :error ->
          # Parent has no explicit namespace and no parent_agent_id context:
          # child must not invent an arbitrary namespace to escape scoping.
          not Map.has_key?(child_grant, "namespace")

        {:ok, parent_ns} when is_binary(parent_ns) ->
          case Map.fetch(child_grant, "namespace") do
            :error ->
              # Child will use its own fresh child_agent_id namespace (isolated) unless parent
              # namespace is required; disallow empty/non-binary.
              true

            {:ok, child_ns} when is_binary(child_ns) ->
              child_ns == parent_ns or String.starts_with?(child_ns, parent_ns <> ":")

            _ ->
              false
          end

        _ ->
          false
      end

    duckdb_ok? =
      if cap_key == "duckdb.query" do
        duckdb_attenuate_ok?(parent_grant, child_grant)
      else
        true
      end

    lists_ok? and numerics_ok? and bools_ok? and ns_ok? and duckdb_ok?
  end

  defp grant_attenuate_ok?(_cap_key, parent_grant, child_grant, _parent_agent_id)
       when is_list(parent_grant) and is_list(child_grant) do
    Enum.all?(child_grant, &(&1 in parent_grant))
  end

  defp grant_attenuate_ok?(_cap_key, parent_grant, child_grant, _parent_agent_id) do
    parent_grant == child_grant
  end

  defp duckdb_attenuate_ok?(parent_grant, child_grant) do
    parent_ro = Map.get(parent_grant, "read_only", true) != false
    child_ro = Map.get(child_grant, "read_only", true) != false
    ro_ok? = not parent_ro or child_ro

    parent_prefixes = Map.get(parent_grant, "allow_prefixes", [])
    parent_views = Map.get(parent_grant, "views", %{})
    child_views = Map.get(child_grant, "views", %{})

    views_ok? =
      is_map(child_views) and
        Enum.all?(child_views, fn {vname, child_spec} ->
          child_uri = extract_view_uri(child_spec)
          parent_uri = extract_view_uri(Map.get(parent_views, vname))

          is_binary(child_uri) and
            ((is_binary(parent_uri) and child_uri == parent_uri) or
               DuckDB.allowed_s3_uri?(child_uri, parent_prefixes))
        end)

    ro_ok? and views_ok?
  end

  defp extract_view_uri(uri) when is_binary(uri), do: uri
  defp extract_view_uri(%{"path" => uri}) when is_binary(uri), do: uri
  defp extract_view_uri(_), do: nil

  defp safe_effect_id(eid) when is_binary(eid) and byte_size(eid) > 0 and byte_size(eid) <= 128,
    do: eid

  defp safe_effect_id(_), do: ID.generate("eff")

  defp maybe_put_channel_id(map, "chn_" <> _ = cid), do: Map.put(map, "channel_id", cid)
  defp maybe_put_channel_id(map, _), do: map

  defp effective_grant(cap_key, grant, parent_agent_id \\ nil)

  defp effective_grant("kv", grant, parent_agent_id) do
    base = Map.merge(%{"max_bytes" => 65_536}, grant)

    case {Map.fetch(base, "namespace"), parent_agent_id} do
      {:error, id} when is_binary(id) and id != "" -> Map.put(base, "namespace", id)
      _ -> base
    end
  end

  defp effective_grant("memory", grant, parent_agent_id) do
    base =
      Map.merge(
        %{
          "max_bytes" => 32_768,
          "max_entries" => 500
        },
        grant
      )

    case {Map.fetch(base, "namespace"), parent_agent_id} do
      {:error, id} when is_binary(id) and id != "" -> Map.put(base, "namespace", id)
      _ -> base
    end
  end

  defp effective_grant("history.read", grant, _parent_agent_id) do
    Map.merge(
      %{
        "max_results" => 50,
        "allow_kinds" => ["*"]
      },
      grant
    )
  end

  defp effective_grant("duckdb.query", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_prefixes" => [],
        "allow_regions" => [],
        "views" => %{},
        "read_only" => true,
        "max_rows" => 500,
        "max_result_bytes" => 262_144,
        "max_memory_mb" => 512,
        "max_threads" => 2,
        "max_timeout_ms" => 30_000,
        "max_sql_bytes" => 32_768
      },
      grant
    )
  end

  defp effective_grant("code.eval", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_runtimes" => ["js"],
        "max_fuel" => 50_000_000,
        "max_memory_bytes" => 32 * 1024 * 1024,
        "max_wall_ms" => 2_000,
        "max_output_bytes" => 64 * 1024,
        "max_code_bytes" => 64 * 1024,
        "max_compile_fuel" => 2_000_000_000,
        "max_compile_wall_ms" => 5_000,
        "max_compiled_wasm_bytes" => 4 * 1024 * 1024
      },
      grant
    )
  end

  defp effective_grant("wasm.compile", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_runtimes" => ["cpp", "c"],
        "max_code_bytes" => 128 * 1024,
        "max_compile_fuel" => 2_000_000_000,
        "max_compile_wall_ms" => 5_000,
        "max_compiled_wasm_bytes" => 4 * 1024 * 1024
      },
      grant
    )
  end

  defp effective_grant("actor.spawn", grant, _parent_agent_id) do
    Map.merge(
      %{
        "max_depth" => 2,
        "max_children" => 8,
        "allow_artifacts" => ["*"]
      },
      grant
    )
  end

  defp effective_grant("http.request", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_hosts" => [],
        "allow_methods" => ["GET", "HEAD"],
        "max_response_bytes" => 1_048_576,
        "max_timeout_ms" => 10_000
      },
      grant
    )
  end

  defp effective_grant("aws.request", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_hosts" => [],
        "allow_services" => [],
        "allow_regions" => [],
        "allow_methods" => ["GET", "HEAD"],
        "max_response_bytes" => 1_048_576
      },
      grant
    )
  end

  defp effective_grant("s3", grant, _parent_agent_id) do
    Map.merge(
      %{
        "allow_prefixes" => [],
        "allow_write_prefixes" => [],
        "allow_regions" => [],
        "max_keys" => 200,
        "max_get_bytes" => 524_288,
        "max_put_bytes" => 1_048_576,
        "max_timeout_ms" => 15_000
      },
      grant
    )
  end

  defp effective_grant("llm.invoke", grant, _parent_agent_id) do
    Map.merge(%{"models" => []}, grant)
  end

  defp effective_grant("actor.send", grant, _parent_agent_id) do
    Map.merge(%{"allow" => []}, grant)
  end

  defp effective_grant(_cap_key, grant, _parent_agent_id), do: grant

  defp allowlist_subset?("allow_hosts", parent_list, child_list) do
    Enum.all?(child_list, fn
      child_host when is_binary(child_host) ->
        ch = String.downcase(child_host)

        Enum.any?(parent_list, fn
          "*" ->
            true

          parent_host when is_binary(parent_host) ->
            ph = String.downcase(parent_host)

            cond do
              ph == ch -> true
              String.starts_with?(ph, "*.") -> String.ends_with?(ch, String.trim_leading(ph, "*"))
              true -> false
            end

          _ ->
            false
        end)

      _ ->
        false
    end)
  end

  defp allowlist_subset?("allow_methods", parent_list, child_list) do
    parent_norm =
      parent_list
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.upcase/1)

    Enum.all?(child_list, fn
      method when is_binary(method) ->
        m = String.upcase(method)
        "*" in parent_norm or m in parent_norm

      _ ->
        false
    end)
  end

  defp allowlist_subset?("allow_path_prefixes", parent_list, child_list) do
    Enum.all?(child_list, fn
      child_prefix when is_binary(child_prefix) ->
        Enum.any?(parent_list, fn
          "*" ->
            true

          parent_prefix when is_binary(parent_prefix) ->
            String.starts_with?(child_prefix, parent_prefix)

          _ ->
            false
        end)

      _ ->
        false
    end)
  end

  defp allowlist_subset?(key, parent_list, child_list)
       when key in ["allow_prefixes", "allow_write_prefixes"] do
    Enum.all?(child_list, fn
      child_prefix when is_binary(child_prefix) ->
        DuckDB.allowed_s3_uri?(child_prefix, parent_list)

      _ ->
        false
    end)
  end

  defp allowlist_subset?(key, parent_list, child_list)
       when key in ["allow", "allow_targets", "allow_actions"] do
    Enum.all?(child_list, fn
      child_target when is_binary(child_target) ->
        target_allowed?(child_target, parent_list)

      _ ->
        false
    end)
  end

  defp allowlist_subset?("allow_runtimes", parent_list, child_list) do
    parent_norm = Enum.map(parent_list, &normalize_runtime/1)

    Enum.all?(child_list, fn
      child_item when is_binary(child_item) ->
        "*" in parent_norm or normalize_runtime(child_item) in parent_norm

      _ ->
        false
    end)
  end

  defp allowlist_subset?("providers", parent_list, child_list) do
    parent_norm =
      parent_list
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&(&1 |> String.trim() |> String.downcase()))

    Enum.all?(child_list, fn
      child_item when is_binary(child_item) ->
        "*" in parent_norm or (child_item |> String.trim() |> String.downcase()) in parent_norm

      _ ->
        false
    end)
  end

  defp allowlist_subset?(_key, parent_list, child_list) do
    Enum.all?(child_list, fn
      child_item when is_binary(child_item) ->
        "*" in parent_list or child_item in parent_list

      _ ->
        false
    end)
  end

  defp normalize_runtime(rt) do
    case rt |> to_string() |> String.trim() |> String.downcase() do
      "c++" -> "cpp"
      "cxx" -> "cpp"
      "javascript" -> "js"
      other -> other
    end
  end

  defp target_allowed?(target, allow_list) do
    Enum.any?(allow_list, fn
      "*" ->
        true

      pattern when is_binary(pattern) ->
        if String.ends_with?(pattern, "*") do
          prefix = String.trim_trailing(pattern, "*")
          String.starts_with?(target, prefix)
        else
          target == pattern
        end

      _ ->
        false
    end)
  end
end
