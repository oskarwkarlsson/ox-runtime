defmodule OxRuntime.Packages do
  @moduledoc """
  Out-of-band, immutable, content-addressed Registry for versioned **Agent Skills**
  and **Dynamic Tools** (`POST /v0/packages`).

  Supports four sandboxed plugin types:
  - `skill` (`runtime: "markdown"`): `SKILL.md` instructions + optional reference docs
    loaded on demand via progressive disclosure (`read_skill`).
  - `tool` (`runtime: "js" | "cpp" | "c"`): versioned script tools executed inside
    `eval_js.wasm` or double-sandboxed `ftlc.wasm`.
  - `tool` (`runtime: "wasm"`): precompiled `.wasm` binaries implementing the
    zero-privilege `ox-tool-v0` ABI (`memory`, `ox_alloc`, `ox_free`, `ox_tool_call`).
  - `tool` (`runtime: "http"`): declarative allowlisted HTTP API tools executed
    through SSRF-safe `HttpClient` with capability intersection against the agent's
    `http.request` grant and host-only `OX_TOOL_SECRET_*` auth env refs.

  Agents attach plugins via exact semver pins (`1.2.0`) or operator-promoted
  channel aliases (`stable`, `canary`) for zero-restart hot upgrades & rollbacks.
  """

  alias OxRuntime.{ArtifactCache, EventBus, Store}
  alias OxRuntime.Egress.FtlcCompiler
  alias OxRuntime.Wasm.Runner

  @valid_kinds ~w(skill tool)
  @valid_tool_runtimes ~w(js cpp c wasm http)
  @name_regex ~r/\A[a-z][a-z0-9_-]{0,63}\z/
  @semver_regex ~r/\A(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?\z/
  @alias_regex ~r/\A[a-z][a-z0-9_-]{0,31}\z/
  @ref_file_regex ~r/\A[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}\z/
  @auth_env_regex ~r/\AOX_TOOL_SECRET_[A-Z0-9_]{1,64}\z/
  @header_name_regex ~r/\A[A-Za-z0-9][A-Za-z0-9_-]{0,63}\z/
  @blocked_http_headers MapSet.new(~w(
    host connection content-length transfer-encoding proxy-authorization
  ))
  @valid_schema_types MapSet.new(~w(string integer number boolean array object null))

  @max_instructions_bytes 60 * 1024
  @max_reference_files 16
  @max_reference_bytes 60 * 1024
  @max_code_bytes 64 * 1024
  @max_wasm_bytes 16 * 1024 * 1024
  @max_schema_bytes 32 * 1024
  @max_body_template_bytes 64 * 1024
  @max_url_bytes 2_048
  @max_header_or_query_bytes 1_024
  @max_attachments_per_agent 64
  @valid_http_methods ~w(GET HEAD POST PUT PATCH DELETE)

  @reserved_tool_names MapSet.new(~w(
    eval_code http_get aws_request kv_get kv_put kv_list
    duckdb_query s3_list s3_head s3_get s3_put
    memory_put memory_search memory_list memory_delete
    history_search schedule_timer cancel_timer
    compile_wasm_agent spawn_agent send_agent_message
    update_purpose read_skill
  ))

  @doc """
  Publishes an immutable `(kind, name, version)` package into the local registry.
  Returns `{:ok, :created | :unchanged, serialized_version}` or `{:error, reason}`.
  """
  @spec publish(map(), String.t()) ::
          {:ok, :created | :unchanged, map()} | {:error, term()}
  def publish(params, principal) when is_map(params) and is_binary(principal) do
    kind = normalize_str(Map.get(params, "kind"))
    name = normalize_str(Map.get(params, "name"))
    version = normalize_str(Map.get(params, "version"))
    description = normalize_description(Map.get(params, "description", ""))
    raw_aliases = Map.get(params, "aliases", [])

    with :ok <- validate_kind(kind),
         :ok <- validate_name(kind, name),
         :ok <- validate_version(version),
         {:ok, aliases} <- validate_aliases(raw_aliases),
         {:ok, runtime, manifest, payload, pending_wasm_bytes} <-
           build_package_content(kind, name, description, params) do
      canonical =
        canonical_json(%{
          "kind" => kind,
          "name" => name,
          "version" => version,
          "runtime" => runtime,
          "manifest" => manifest,
          "payload" => payload
        })

      sha256 = :crypto.hash(:sha256, canonical) |> Base.encode16(case: :lower)

      pkg = %{
        kind: kind,
        name: name,
        version: version,
        sha256: sha256,
        runtime: runtime,
        description: description,
        manifest: manifest,
        payload: payload,
        published_by: principal
      }

      with :ok <- check_immutability_before_persist(kind, name, version, sha256),
           :ok <- maybe_store_wasm_bytes(pending_wasm_bytes) do
        case Store.publish_package_version(pkg, aliases) do
          {:ok, status, stored} ->
            current_aliases =
              Store.list_package_aliases(kind: kind, name: name)
              |> Enum.filter(&(&1.version == stored.version))
              |> Enum.map(& &1.alias)

            {:ok, status, serialize_version(stored, current_aliases)}

          {:error, reason} ->
            {:error, reason}
        end
      end
    end
  end

  def publish(_, _), do: {:error, :invalid_params}

  @doc """
  Lists all registered packages grouped by `(kind, name)` with immutable versions,
  current channel aliases, and attached agent counts.
  """
  @spec list(keyword()) :: [map()]
  def list(opts \\ []) do
    versions = Store.list_package_version_summaries(opts)
    aliases = Store.list_package_aliases(opts)
    attachments = Store.list_all_agent_packages()

    aliases_by_pkg =
      Enum.group_by(aliases, fn a -> {a.kind, a.name} end)

    attachments_by_pkg =
      Enum.group_by(attachments, fn a -> {a.kind, a.name} end)

    versions
    |> Enum.group_by(fn v -> {v.kind, v.name} end)
    |> Enum.map(fn {{kind, name}, vers} ->
      sorted_vers = sort_versions_desc(vers)
      latest = hd(sorted_vers)
      pkg_aliases = Map.get(aliases_by_pkg, {kind, name}, [])
      alias_map = Map.new(pkg_aliases, fn a -> {a.alias, a.version} end)
      pkg_attachments = Map.get(attachments_by_pkg, {kind, name}, [])

      %{
        "kind" => kind,
        "name" => name,
        "latest_version" => latest.version,
        "runtime" => latest.runtime,
        "description" => latest.description,
        "aliases" => alias_map,
        "attached_agents" => length(pkg_attachments),
        "versions" =>
          Enum.map(sorted_vers, fn v ->
            v_aliases =
              pkg_aliases
              |> Enum.filter(&(&1.version == v.version))
              |> Enum.map(& &1.alias)

            serialize_version(v, v_aliases)
          end)
      }
    end)
    |> Enum.sort_by(fn p -> {p["kind"], p["name"]} end)
  end

  @doc """
  Fetches a single package with all immutable versions, aliases, and agent pins.
  """
  @spec get(String.t(), String.t()) :: {:ok, map()} | {:error, :not_found}
  def get(kind, name) when is_binary(kind) and is_binary(name) do
    norm_kind = normalize_str(kind)
    norm_name = normalize_str(name)

    case list(kind: norm_kind, name: norm_name) do
      [pkg] ->
        attached =
          Store.list_all_agent_packages()
          |> Enum.filter(&(&1.kind == norm_kind and &1.name == norm_name))
          |> Enum.map(fn a ->
            %{
              "agent_id" => a.agent_id,
              "version_ref" => a.version_ref,
              "require_approval" => a.require_approval,
              "updated_by" => a.updated_by,
              "updated_at_ms" => a.updated_at_ms
            }
          end)

        {:ok, Map.put(pkg, "attachments", attached)}

      [] ->
        {:error, :not_found}
    end
  end

  def get(_, _), do: {:error, :not_found}

  @doc """
  Promotes or rolls back an alias (e.g. `stable`, `canary`) to an existing immutable version.
  """
  @spec promote_alias(String.t(), String.t(), String.t(), String.t(), String.t()) ::
          {:ok, map()} | {:error, term()}
  def promote_alias(kind, name, alias_name, version, principal)
      when is_binary(kind) and is_binary(name) and is_binary(alias_name) and
             is_binary(version) and is_binary(principal) do
    norm_kind = normalize_str(kind)
    norm_name = normalize_str(name)
    norm_alias = normalize_str(alias_name) |> String.trim_leading("@")
    norm_ver = String.trim(version)

    with :ok <- validate_kind(norm_kind),
         :ok <- validate_single_alias(norm_alias),
         :ok <- validate_version(norm_ver),
         :ok <- Store.set_package_alias(norm_kind, norm_name, norm_alias, norm_ver, principal) do
      {:ok,
       %{
         "kind" => norm_kind,
         "name" => norm_name,
         "alias" => norm_alias,
         "version" => norm_ver,
         "updated_by" => principal
       }}
    end
  end

  def promote_alias(_, _, _, _, _), do: {:error, :invalid_params}

  @spec delete_alias(String.t(), String.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def delete_alias(kind, name, alias_name, opts \\ [])
      when is_binary(kind) and is_binary(name) and is_binary(alias_name) do
    norm_kind = normalize_str(kind)
    norm_name = normalize_str(name)
    norm_alias = normalize_str(alias_name) |> String.trim_leading("@")
    force? = Keyword.get(opts, :force, false) == true

    with :ok <- validate_kind(norm_kind),
         true <-
           (norm_name != "" and Regex.match?(@name_regex, norm_name)) ||
             {:error, :invalid_package_name},
         :ok <- validate_single_alias(norm_alias) do
      active_pins = Store.count_active_pins_for_alias(norm_kind, norm_name, norm_alias)

      if active_pins > 0 and not force? do
        {:error, :alias_in_use}
      else
        Store.delete_package_alias(norm_kind, norm_name, norm_alias)
      end
    end
  end

  @doc """
  Attaches, upgrades, or rolls back a skill or tool pin on an agent.
  Takes effect immediately on the agent's next LLM turn (zero restart).
  """
  @spec attach_to_agent(String.t(), map(), String.t()) :: {:ok, map()} | {:error, term()}
  def attach_to_agent(agent_ref, params, principal)
      when is_binary(agent_ref) and is_map(params) and is_binary(principal) do
    kind = normalize_str(Map.get(params, "kind"))
    name = normalize_str(Map.get(params, "name"))

    version_ref =
      non_empty_trim(Map.get(params, "version")) ||
        non_empty_trim(Map.get(params, "version_ref")) ||
        non_empty_trim(Map.get(params, "alias")) ||
        ""

    require_approval = Map.get(params, "require_approval", false) == true

    with {:ok, %{agent_id: agent_id, status: st}} <- OxRuntime.resolve_agent(agent_ref),
         :ok <- if(st == "terminated", do: {:error, :agent_terminated}, else: :ok),
         :ok <- validate_kind(kind),
         true <- (is_binary(name) and name != "") || {:error, :invalid_package_name},
         :ok <-
           if(kind == "skill" and require_approval,
             do: {:error, :approval_only_for_tools},
             else: :ok
           ),
         true <- version_ref != "" || {:error, :missing_version},
         :ok <- check_attachment_limit(agent_id, kind, name),
         {:ok, resolved} <- Store.resolve_package_ref(kind, name, version_ref),
         canonical_ref = resolved.via_alias || resolved.resolved_version,
         :ok <-
           Store.put_agent_package(%{
             agent_id: agent_id,
             kind: kind,
             name: name,
             version_ref: canonical_ref,
             require_approval: require_approval,
             updated_by: principal
           }) do
      emit_package_audit(agent_id, %{
        "action" => "attached",
        "kind" => kind,
        "name" => name,
        "version_ref" => canonical_ref,
        "resolved_version" => resolved.resolved_version,
        "via_alias" => resolved.via_alias,
        "sha256" => resolved.package.sha256,
        "require_approval" => require_approval,
        "by" => principal
      })

      {:ok,
       %{
         "agent_id" => agent_id,
         "kind" => kind,
         "name" => name,
         "version_ref" => canonical_ref,
         "resolved_version" => resolved.resolved_version,
         "via_alias" => resolved.via_alias,
         "sha256" => resolved.package.sha256,
         "runtime" => resolved.package.runtime,
         "description" => resolved.package.description,
         "require_approval" => require_approval
       }}
    else
      {:error, :not_found} -> {:error, :package_or_agent_not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  def attach_to_agent(_, _, _), do: {:error, :invalid_params}

  @doc """
  Detaches a skill or tool from an agent.
  """
  @spec detach_from_agent(String.t(), String.t(), String.t(), String.t()) ::
          :ok | {:error, term()}
  def detach_from_agent(agent_ref, kind, name, principal)
      when is_binary(agent_ref) and is_binary(kind) and is_binary(name) and is_binary(principal) do
    norm_kind = normalize_str(kind)
    norm_name = normalize_str(name)

    with {:ok, %{agent_id: agent_id, status: st}} <- OxRuntime.resolve_agent(agent_ref),
         :ok <- if(st == "terminated", do: {:error, :agent_terminated}, else: :ok),
         :ok <- validate_kind(norm_kind),
         :ok <- Store.delete_agent_package(agent_id, norm_kind, norm_name) do
      emit_package_audit(agent_id, %{
        "action" => "detached",
        "kind" => norm_kind,
        "name" => norm_name,
        "by" => principal
      })

      :ok
    end
  end

  def detach_from_agent(_, _, _, _), do: {:error, :invalid_params}

  @doc """
  Returns all resolved skills and tools currently attached to `agent_id`
  (with full payload for host-side LLM injection and execution).
  """
  @spec resolve_for_agent(String.t()) :: %{skills: [map()], tools: [map()]}
  def resolve_for_agent(agent_id) when is_binary(agent_id) do
    entries = Store.list_agent_packages(agent_id)

    resolved =
      Enum.flat_map(entries, fn entry ->
        case Store.resolve_package_ref(entry.kind, entry.name, entry.version_ref) do
          {:ok, %{package: pkg, resolved_version: ver, via_alias: alias_name}} ->
            [
              %{
                kind: entry.kind,
                name: entry.name,
                version_ref: entry.version_ref,
                resolved_version: ver,
                via_alias: alias_name,
                require_approval: entry.require_approval,
                sha256: pkg.sha256,
                runtime: pkg.runtime,
                description: pkg.description,
                manifest: pkg.manifest,
                payload: pkg.payload
              }
            ]

          {:error, :not_found} ->
            []
        end
      end)

    %{
      skills: Enum.filter(resolved, &(&1.kind == "skill")),
      tools: Enum.filter(resolved, &(&1.kind == "tool"))
    }
  end

  def resolve_for_agent(_), do: %{skills: [], tools: []}

  @doc """
  Resolves a single attached package (`"skill"` or `"tool"`) for an agent.
  """
  @spec resolve_attached(String.t(), String.t(), String.t()) ::
          {:ok, map()} | {:error, :not_attached | :version_not_found}
  def resolve_attached(agent_id, kind, name)
      when is_binary(agent_id) and is_binary(kind) and is_binary(name) do
    norm_name = normalize_str(name)

    case Enum.find(
           Store.list_agent_packages(agent_id),
           &(&1.kind == kind and &1.name == norm_name)
         ) do
      nil ->
        {:error, :not_attached}

      entry ->
        case Store.resolve_package_ref(kind, norm_name, entry.version_ref) do
          {:ok, %{package: pkg, resolved_version: ver, via_alias: alias_name}} ->
            {:ok,
             %{
               kind: kind,
               name: norm_name,
               version_ref: entry.version_ref,
               resolved_version: ver,
               via_alias: alias_name,
               require_approval: entry.require_approval,
               sha256: pkg.sha256,
               runtime: pkg.runtime,
               description: pkg.description,
               manifest: pkg.manifest,
               payload: pkg.payload
             }}

          {:error, :not_found} ->
            {:error, :version_not_found}
        end
    end
  end

  @doc """
  Lists serialized package attachments for an agent (for REST/WS/UI).
  """
  @spec list_for_agent(String.t()) :: [map()]
  def list_for_agent(agent_id) when is_binary(agent_id) do
    Store.list_agent_packages(agent_id)
    |> Enum.map(fn entry ->
      case Store.resolve_package_ref(entry.kind, entry.name, entry.version_ref) do
        {:ok, %{package: pkg, resolved_version: ver, via_alias: alias_name}} ->
          %{
            "kind" => entry.kind,
            "name" => entry.name,
            "version_ref" => entry.version_ref,
            "resolved_version" => ver,
            "via_alias" => alias_name,
            "sha256" => pkg.sha256,
            "runtime" => pkg.runtime,
            "description" => pkg.description,
            "require_approval" => entry.require_approval,
            "updated_by" => entry.updated_by,
            "updated_at_ms" => entry.updated_at_ms
          }

        {:error, :not_found} ->
          %{
            "kind" => entry.kind,
            "name" => entry.name,
            "version_ref" => entry.version_ref,
            "resolved_version" => nil,
            "via_alias" => nil,
            "sha256" => nil,
            "runtime" => nil,
            "description" => "(unresolved version)",
            "require_approval" => entry.require_approval,
            "updated_by" => entry.updated_by,
            "updated_at_ms" => entry.updated_at_ms
          }
      end
    end)
  end

  @doc """
  Reads full `SKILL.md` instructions (or a named reference file) for a skill
  explicitly attached to `agent_id`.
  """
  @spec read_skill(String.t(), String.t(), String.t() | nil) :: {:ok, map()} | {:error, term()}
  def read_skill(agent_id, skill_name, reference \\ nil)
      when is_binary(agent_id) and is_binary(skill_name) do
    norm_name = normalize_str(skill_name)

    if not Regex.match?(@name_regex, norm_name) do
      {:error, :invalid_skill_name}
    else
      with {:ok, skill} <- resolve_attached(agent_id, "skill", norm_name) do
        refs = Map.get(skill.payload, "references", %{})

        cond do
          is_binary(reference) and String.trim(reference) != "" ->
            ref_key = String.trim(reference)

            case Map.fetch(refs, ref_key) do
              {:ok, content} ->
                {:ok,
                 %{
                   "name" => skill.name,
                   "version" => skill.resolved_version,
                   "sha256" => skill.sha256,
                   "reference" => ref_key,
                   "content" => content
                 }}

              :error ->
                {:error, {:reference_not_found, skill}}
            end

          true ->
            {:ok,
             %{
               "name" => skill.name,
               "version" => skill.resolved_version,
               "sha256" => skill.sha256,
               "description" => skill.description,
               "instructions" => Map.get(skill.payload, "instructions", ""),
               "references" => Map.keys(refs) |> Enum.sort()
             }}
        end
      end
    end
  end

  @doc """
  Builds OpenAI-compatible function tool definitions for an agent's dynamically
  attached tools (plus `read_skill` when the agent has any attached skills).
  """
  @spec llm_tool_definitions_for_agent(map()) :: [map()]
  def llm_tool_definitions_for_agent(%{skills: skills, tools: tools}) do
    skill_tool =
      if skills != [] do
        [
          %{
            "type" => "function",
            "function" => %{
              "name" => "read_skill",
              "description" =>
                "Load the full instructions (SKILL.md) or a reference file for an attached skill before applying it.",
              "parameters" => %{
                "type" => "object",
                "properties" => %{
                  "name" => %{
                    "type" => "string",
                    "description" => "Name of an attached skill"
                  },
                  "reference" => %{
                    "type" => "string",
                    "description" => "Optional reference filename listed by the skill"
                  }
                },
                "required" => ["name"]
              }
            }
          }
        ]
      else
        []
      end

    dynamic_tools =
      Enum.map(tools, fn t ->
        params_schema =
          case Map.get(t.manifest, "parameters") do
            m when is_map(m) -> m
            _ -> %{"type" => "object", "properties" => %{}}
          end

        desc =
          if t.description != "" do
            "#{t.description} [plugin v#{t.resolved_version}]"
          else
            "Attached plugin tool #{t.name} v#{t.resolved_version}"
          end

        %{
          "type" => "function",
          "function" => %{
            "name" => t.name,
            "description" => desc,
            "parameters" => params_schema
          }
        }
      end)

    skill_tool ++ dynamic_tools
  end

  @doc """
  Builds a compact progressive-disclosure skills index block to append to an
  agent's system prompt on `llm.invoke`.
  """
  @spec skill_prompt_appendix([map()]) :: String.t() | nil
  def skill_prompt_appendix([]), do: nil

  def skill_prompt_appendix(skills) when is_list(skills) do
    lines =
      Enum.map_join(skills, "\n", fn s ->
        refs = Map.get(s.payload, "references", %{}) |> Map.keys() |> Enum.sort()
        ref_note = if refs == [], do: "", else: " (refs: #{Enum.join(refs, ", ")})"
        "- `#{s.name}` (v#{s.resolved_version}): #{s.description}#{ref_note}"
      end)

    """
    ## Attached Skills (Progressive Disclosure)
    The following versioned skills are attached to you. Call `read_skill(name)` to load a skill's full instructions before applying it:
    #{lines}
    """
    |> String.trim()
  end

  # -- Validation & Content Builders --

  defp validate_kind(k) when k in @valid_kinds, do: :ok
  defp validate_kind(_), do: {:error, :invalid_package_kind}

  defp validate_name(kind, name) when is_binary(name) do
    cond do
      not Regex.match?(@name_regex, name) ->
        {:error, :invalid_package_name}

      kind == "tool" and MapSet.member?(@reserved_tool_names, name) ->
        {:error, :reserved_tool_name}

      true ->
        :ok
    end
  end

  defp validate_name(_, _), do: {:error, :invalid_package_name}

  defp validate_version(v) when is_binary(v) do
    if Regex.match?(@semver_regex, v), do: :ok, else: {:error, :invalid_semver}
  end

  defp validate_version(_), do: {:error, :invalid_semver}

  defp validate_aliases(nil), do: {:ok, []}
  defp validate_aliases([]), do: {:ok, []}

  defp validate_aliases(list) when is_list(list) do
    list
    |> Enum.take(10)
    |> Enum.reduce_while({:ok, []}, fn raw, {:ok, acc} ->
      cleaned =
        if is_binary(raw),
          do: raw |> String.trim() |> String.trim_leading("@") |> String.downcase(),
          else: ""

      case validate_single_alias(cleaned) do
        :ok -> {:cont, {:ok, [cleaned | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, acc |> Enum.reverse() |> Enum.uniq()}
      err -> err
    end
  end

  defp validate_aliases(_), do: {:error, :invalid_aliases}

  defp validate_single_alias(a) when is_binary(a) do
    if Regex.match?(@alias_regex, a), do: :ok, else: {:error, :invalid_alias}
  end

  defp validate_single_alias(_), do: {:error, :invalid_alias}

  defp build_package_content("skill", _name, description, params) do
    instructions = Map.get(params, "instructions") || Map.get(params, "skill_md")
    raw_refs = Map.get(params, "references", %{})
    tags = normalize_tags(Map.get(params, "tags", []))

    cond do
      not is_binary(instructions) or String.trim(instructions) == "" ->
        {:error, :missing_skill_instructions}

      byte_size(instructions) > @max_instructions_bytes ->
        {:error, :skill_instructions_too_large}

      not is_map(raw_refs) ->
        {:error, :invalid_references}

      map_size(raw_refs) > @max_reference_files ->
        {:error, :too_many_references}

      true ->
        with {:ok, refs} <- validate_references(raw_refs) do
          manifest = %{
            "description" => description,
            "tags" => tags,
            "reference_files" => Map.keys(refs) |> Enum.sort()
          }

          payload = %{
            "instructions" => instructions,
            "references" => refs
          }

          {:ok, "markdown", manifest, payload, nil}
        end
    end
  end

  defp build_package_content("tool", _name, description, params) do
    runtime =
      params
      |> Map.get("runtime", "js")
      |> normalize_tool_runtime()

    raw_params = Map.get(params, "parameters", %{"type" => "object", "properties" => %{}})

    with :ok <- validate_tool_runtime(runtime),
         {:ok, schema} <- validate_tool_schema(raw_params) do
      case runtime do
        rt when rt in ["js", "cpp", "c"] ->
          build_script_tool(rt, description, schema, params)

        "wasm" ->
          build_wasm_tool(description, schema, params)

        "http" ->
          build_http_tool(description, schema, params)
      end
    end
  end

  defp build_script_tool(rt, description, schema, params) do
    code = Map.get(params, "code")
    limits = sanitize_tool_limits(Map.get(params, "limits", %{}))

    cond do
      not is_binary(code) or String.trim(code) == "" ->
        {:error, :missing_tool_code}

      byte_size(code) > @max_code_bytes ->
        {:error, :tool_code_too_large}

      rt in ["cpp", "c"] and match?({:error, _}, FtlcCompiler.validate_source(code)) ->
        {:error, :disallowed_source_directive}

      true ->
        manifest = %{
          "description" => description,
          "parameters" => schema,
          "limits" => limits
        }

        payload = %{"code" => code}
        {:ok, rt, manifest, payload, nil}
    end
  end

  defp build_wasm_tool(description, schema, params) do
    limits = sanitize_tool_limits(Map.get(params, "limits", %{}))

    with {:ok, wasm_bytes, wasm_sha256, needs_store?} <- resolve_wasm_tool_bytes(params),
         :ok <- validate_wasm_tool_abi(wasm_bytes) do
      manifest = %{
        "description" => description,
        "parameters" => schema,
        "abi" => "ox-tool-v0",
        "limits" => limits,
        "wasm_bytes" => byte_size(wasm_bytes)
      }

      payload = %{"wasm_sha256" => wasm_sha256}
      pending = if needs_store?, do: wasm_bytes, else: nil
      {:ok, "wasm", manifest, payload, pending}
    end
  end

  defp resolve_wasm_tool_bytes(%{"wasm_b64" => b64}) when is_binary(b64) and b64 != "" do
    case Base.decode64(b64, ignore: :whitespace) do
      {:ok, <<0, "asm", _::binary>> = bytes} when byte_size(bytes) <= @max_wasm_bytes ->
        sha256 = :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)
        {:ok, bytes, sha256, true}

      {:ok, bytes} when byte_size(bytes) > @max_wasm_bytes ->
        {:error, :wasm_too_large}

      {:ok, _} ->
        {:error, :invalid_wasm_magic}

      :error ->
        {:error, :invalid_base64}
    end
  end

  defp resolve_wasm_tool_bytes(%{"wasm_sha256" => sha}) when is_binary(sha) do
    case ArtifactCache.get_bytes(sha) do
      {:ok, %{bytes: bytes, sha256: valid_sha}} -> {:ok, bytes, valid_sha, false}
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_wasm_tool_bytes(_), do: {:error, :missing_wasm_payload}

  defp validate_wasm_tool_abi(wasm_bytes) do
    with {:ok, engine} <- Wasmex.Engine.new(%Wasmex.EngineConfig{consume_fuel: true}),
         {:ok, store} <-
           Wasmex.Store.new(%Wasmex.StoreLimits{memory_size: 16 * 1024 * 1024}, engine),
         {:ok, module} <- Wasmex.Module.compile(store, wasm_bytes) do
      exports = Wasmex.Module.exports(module)
      import_ns = module |> Wasmex.Module.imports() |> Map.keys()

      missing =
        Enum.reject(["memory", "ox_alloc", "ox_free", "ox_tool_call"], &Map.has_key?(exports, &1))

      bad_sigs =
        []
        |> then(fn acc ->
          if match?({:memory, _}, exports["memory"]), do: acc, else: ["memory" | acc]
        end)
        |> then(fn acc ->
          if match?({:fn, [:i32], [:i32]}, exports["ox_alloc"]), do: acc, else: ["ox_alloc" | acc]
        end)
        |> then(fn acc ->
          if match?({:fn, [:i32, :i32], []}, exports["ox_free"]), do: acc, else: ["ox_free" | acc]
        end)
        |> then(fn acc ->
          if match?({:fn, [:i32, :i32], [:i64]}, exports["ox_tool_call"]),
            do: acc,
            else: ["ox_tool_call" | acc]
        end)

      cond do
        missing != [] ->
          {:error, {:missing_wasm_tool_exports, missing}}

        bad_sigs != [] ->
          {:error, {:invalid_wasm_tool_signatures, Enum.reverse(bad_sigs)}}

        import_ns not in [[], ["wasi_snapshot_preview1"]] ->
          {:error, {:disallowed_wasm_imports, import_ns}}

        true ->
          dry_run_limits = %{
            "max_fuel_per_step" => 5_000_000,
            "max_memory_bytes" => 16 * 1024 * 1024,
            "max_step_wall_ms" => 1_000
          }

          case Runner.start(wasm_bytes, "dry_run_validate", dry_run_limits) do
            {:ok, runner} ->
              Runner.stop(runner)
              :ok

            {:error, _reason} ->
              {:error, :wasm_instantiation_failed}
          end
      end
    else
      {:error, _reason} -> {:error, :invalid_wasm_module}
    end
  end

  defp build_http_tool(description, schema, params) do
    http_cfg = Map.get(params, "http")

    if not is_map(http_cfg) do
      {:error, :missing_http_config}
    else
      raw_method = Map.get(http_cfg, "method", "GET")

      method =
        if is_binary(raw_method),
          do: raw_method |> String.trim() |> String.upcase(),
          else: ""

      raw_url = Map.get(http_cfg, "url")
      raw_headers = Map.get(http_cfg, "headers", %{})
      raw_query = Map.get(http_cfg, "query", %{})
      body_template = Map.get(http_cfg, "body_template")
      forward_args = Map.get(http_cfg, "forward_args", false) == true
      auth_env = Map.get(http_cfg, "auth_env")
      auth_header = Map.get(http_cfg, "auth_header", "Authorization")
      auth_prefix = Map.get(http_cfg, "auth_prefix", "Bearer ")

      with :ok <- if(method in @valid_http_methods, do: :ok, else: {:error, :invalid_http_method}),
           {:ok, parsed_host} <- validate_http_url_template(raw_url),
           {:ok, headers} <- validate_http_headers(raw_headers),
           {:ok, query} <- validate_string_map(raw_query, :invalid_http_query),
           :ok <- validate_body_template(body_template),
           :ok <- validate_optional_auth_env(auth_env, auth_header, auth_prefix) do
        manifest = %{
          "description" => description,
          "parameters" => schema,
          "required_capabilities" => %{
            "http.request" => %{
              "hosts" => [parsed_host],
              "methods" => [method]
            }
          }
        }

        payload =
          %{
            "method" => method,
            "url" => String.trim(raw_url),
            "headers" => headers,
            "query" => query,
            "forward_args" => forward_args
          }
          |> then(fn m ->
            if is_nil(body_template), do: m, else: Map.put(m, "body_template", body_template)
          end)
          |> then(fn m ->
            if is_binary(auth_env) and auth_env != "" do
              m
              |> Map.put("auth_env", auth_env)
              |> Map.put("auth_header", auth_header)
              |> Map.put("auth_prefix", auth_prefix)
            else
              m
            end
          end)

        {:ok, "http", manifest, payload, nil}
      end
    end
  end

  defp validate_http_url_template(url) when is_binary(url) do
    trimmed = String.trim(url)

    cond do
      trimmed == "" or byte_size(trimmed) > @max_url_bytes ->
        {:error, :invalid_http_url}

      String.contains?(trimmed, ["\r", "\n", "\0", " ", "\t", "#"]) ->
        {:error, :invalid_http_url}

      true ->
        case URI.parse(trimmed) do
          %URI{scheme: scheme, host: host}
          when is_binary(scheme) and is_binary(host) and host != "" ->
            scheme_lc = String.downcase(scheme)

            # Extract authority segment before path/query/fragment to ensure host/port contain NO template vars.
            authority =
              trimmed
              |> String.split("://", parts: 2)
              |> List.last()
              |> String.split(["/", "?", "#"], parts: 2)
              |> hd()

            cond do
              scheme_lc not in ["http", "https"] ->
                {:error, :invalid_http_url}

              String.contains?(authority, ["{{", "}}", "@"]) ->
                {:error, :dynamic_http_host_disallowed}

              true ->
                {:ok, String.downcase(host)}
            end

          _ ->
            {:error, :invalid_http_url}
        end
    end
  end

  defp validate_http_url_template(_), do: {:error, :invalid_http_url}

  defp validate_http_headers(map) when is_map(map) do
    if map_size(map) <= 32 and
         Enum.all?(map, fn {k, v} ->
           is_binary(k) and is_binary(v) and
             Regex.match?(@header_name_regex, k) and
             not MapSet.member?(@blocked_http_headers, String.downcase(k)) and
             byte_size(v) <= @max_header_or_query_bytes and
             not String.contains?(v, ["\r", "\n", "\0"])
         end) do
      {:ok, map}
    else
      {:error, :invalid_http_headers}
    end
  end

  defp validate_http_headers(_), do: {:error, :invalid_http_headers}

  defp validate_body_template(nil), do: :ok

  defp validate_body_template(tmpl) when is_map(tmpl) or is_list(tmpl) do
    if byte_size(Jason.encode!(tmpl)) <= @max_body_template_bytes do
      :ok
    else
      {:error, :body_template_too_large}
    end
  end

  defp validate_body_template(_), do: {:error, :invalid_body_template}

  defp validate_optional_auth_env(nil, _, _), do: :ok
  defp validate_optional_auth_env("", _, _), do: :ok

  defp validate_optional_auth_env(env_name, auth_header, auth_prefix)
       when is_binary(env_name) and is_binary(auth_header) and is_binary(auth_prefix) do
    cond do
      not Regex.match?(@auth_env_regex, env_name) ->
        {:error, :invalid_auth_env_prefix}

      not Regex.match?(@header_name_regex, auth_header) or
          MapSet.member?(@blocked_http_headers, String.downcase(auth_header)) ->
        {:error, :invalid_auth_header}

      String.contains?(auth_prefix, ["\r", "\n", "\0"]) or byte_size(auth_prefix) > 64 ->
        {:error, :invalid_auth_prefix}

      true ->
        :ok
    end
  end

  defp validate_optional_auth_env(_, _, _), do: {:error, :invalid_auth_env_prefix}

  defp validate_string_map(map, err_tag) when is_map(map) do
    if map_size(map) <= 32 and
         Enum.all?(map, fn {k, v} ->
           is_binary(k) and k != "" and is_binary(v) and
             byte_size(k) <= @max_header_or_query_bytes and
             byte_size(v) <= @max_header_or_query_bytes and
             not String.contains?(k, ["\r", "\n", "\0"]) and
             not String.contains?(v, ["\r", "\n", "\0"])
         end) do
      {:ok, map}
    else
      {:error, err_tag}
    end
  end

  defp validate_string_map(_, err_tag), do: {:error, err_tag}

  defp validate_references(raw_refs) do
    Enum.reduce_while(raw_refs, {:ok, %{}}, fn {fname, content}, {:ok, acc} ->
      cond do
        not is_binary(fname) or not Regex.match?(@ref_file_regex, fname) ->
          {:halt, {:error, :invalid_reference_filename}}

        not is_binary(content) ->
          {:halt, {:error, :invalid_reference_content}}

        byte_size(content) > @max_reference_bytes ->
          {:halt, {:error, :reference_too_large}}

        true ->
          {:cont, {:ok, Map.put(acc, fname, content)}}
      end
    end)
  end

  defp validate_tool_runtime(rt) when rt in @valid_tool_runtimes, do: :ok
  defp validate_tool_runtime(_), do: {:error, :invalid_tool_runtime}

  defp validate_tool_schema(%{"type" => "object"} = schema) when is_map(schema) do
    props = Map.get(schema, "properties", %{})
    req = Map.get(schema, "required", [])

    cond do
      byte_size(Jason.encode!(schema)) > @max_schema_bytes ->
        {:error, :tool_schema_too_large}

      not is_map(props) or not is_list(req) or not Enum.all?(req, &is_binary/1) ->
        {:error, :invalid_tool_schema}

      not Enum.all?(props, fn {k, v} ->
        is_binary(k) and is_map(v) and valid_schema_type?(Map.get(v, "type"))
      end) ->
        {:error, :invalid_tool_schema}

      true ->
        {:ok, schema}
    end
  end

  defp validate_tool_schema(_), do: {:error, :invalid_tool_schema}

  defp valid_schema_type?(nil), do: true
  defp valid_schema_type?(t) when is_binary(t), do: MapSet.member?(@valid_schema_types, t)

  defp valid_schema_type?(list) when is_list(list) and list != [] do
    Enum.all?(list, &(is_binary(&1) and MapSet.member?(@valid_schema_types, &1)))
  end

  defp valid_schema_type?(_), do: false

  defp sanitize_tool_limits(limits) when is_map(limits) do
    %{}
    |> maybe_clamp_int(limits, "max_fuel", 1_000, 100_000_000)
    |> maybe_clamp_int(limits, "max_memory_bytes", 1_048_576, 67_108_864)
    |> maybe_clamp_int(limits, "max_wall_ms", 100, 5_000)
  end

  defp sanitize_tool_limits(_), do: %{}

  defp maybe_clamp_int(acc, src, key, min_v, max_v) do
    case Map.get(src, key) do
      n when is_integer(n) and n > 0 -> Map.put(acc, key, min(max(n, min_v), max_v))
      _ -> acc
    end
  end

  defp check_immutability_before_persist(kind, name, version, sha256) do
    case Store.get_package_version(kind, name, version) do
      {:ok, %{sha256: ^sha256}} -> :ok
      {:ok, _other} -> {:error, :version_already_exists}
      {:error, :not_found} -> :ok
    end
  end

  defp maybe_store_wasm_bytes(nil), do: :ok

  defp maybe_store_wasm_bytes(bytes) when is_binary(bytes) do
    case ArtifactCache.put(bytes) do
      {:ok, _sha} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp check_attachment_limit(agent_id, kind, name) do
    existing = Store.list_agent_packages(agent_id)
    updating? = Enum.any?(existing, &(&1.kind == kind and &1.name == name))

    if updating? or length(existing) < @max_attachments_per_agent do
      :ok
    else
      {:error, :max_agent_packages_reached}
    end
  end

  defp sort_versions_desc(vers) do
    Enum.sort(vers, fn a, b ->
      case {Version.parse(a.version), Version.parse(b.version)} do
        {{:ok, va}, {:ok, vb}} ->
          case Version.compare(va, vb) do
            :gt -> true
            :lt -> false
            :eq -> a.created_at_ms >= b.created_at_ms
          end

        _ ->
          a.created_at_ms >= b.created_at_ms
      end
    end)
  end

  defp canonical_json(term), do: term |> to_ordered_json() |> Jason.encode!()

  defp to_ordered_json(map) when is_map(map) and not is_struct(map) do
    pairs =
      map
      |> Enum.map(fn {k, v} -> {to_string(k), to_ordered_json(v)} end)
      |> Enum.sort_by(fn {k, _} -> k end)

    Jason.OrderedObject.new(pairs)
  end

  defp to_ordered_json(list) when is_list(list), do: Enum.map(list, &to_ordered_json/1)
  defp to_ordered_json(other), do: other

  defp non_empty_trim(s) when is_binary(s) do
    case String.trim(s) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp non_empty_trim(_), do: nil

  defp normalize_tool_runtime(rt) when is_binary(rt) do
    case rt |> String.trim() |> String.downcase() do
      "c++" -> "cpp"
      "cxx" -> "cpp"
      "javascript" -> "js"
      other -> other
    end
  end

  defp normalize_tool_runtime(_), do: ""

  defp normalize_str(v) when is_binary(v), do: v |> String.trim() |> String.downcase()
  defp normalize_str(_), do: ""

  defp normalize_description(v) when is_binary(v), do: v |> String.trim() |> String.slice(0, 400)
  defp normalize_description(_), do: ""

  defp normalize_tags(tags) when is_list(tags) do
    tags
    |> Enum.filter(&is_binary/1)
    |> Enum.map(&(&1 |> String.trim() |> String.downcase() |> String.slice(0, 48)))
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
    |> Enum.take(12)
  end

  defp normalize_tags(_), do: []

  defp emit_package_audit(agent_id, payload) do
    case Store.append_event(agent_id, "packages.updated", payload) do
      {:ok, ev} -> EventBus.publish(agent_id, ev)
      _ -> :ok
    end
  end

  defp serialize_version(v, aliases) do
    %{
      "kind" => v.kind,
      "name" => v.name,
      "version" => v.version,
      "sha256" => v.sha256,
      "runtime" => v.runtime,
      "description" => v.description,
      "manifest" => v.manifest,
      "aliases" => aliases,
      "published_by" => v.published_by,
      "created_at_ms" => v.created_at_ms
    }
  end
end
