defmodule OxRuntime.Egress.PluginExecutor do
  @moduledoc """
  Sandboxed execution engine for dynamically attached, versioned **Tool Plugins**
  (`tool.invoke` effect).

  Execution guarantees:
  - Always resolves the agent's current pin/alias from `OxRuntime.Packages`
    right before execution (supporting instant hot-upgrades and rollbacks).
  - Enforces approval-pin SHA-256 verification (`expected_sha256`) so an alias
    promotion between approval request and operator approval can never execute
    unreviewed code or endpoints (TOCTOU defense).
  - Validates `arguments` against the package's JSON Schema (required fields,
    strict types + union types, `enum`, `additionalProperties: false`, numeric &
    string bounds, and nested `object`/`array` schemas).
  - Clamps script & WASM tool resource limits to the minimum of the plugin's
    manifest limits, the agent's attenuated `spec["limits"]`, and host `:policy`
    ceilings.
  - Dispatches safely by runtime:
    - `"js" | "cpp" | "c"` → zero-import `eval_js.wasm` / double-sandboxed `ftlc.wasm`.
    - `"wasm"` → fresh zero-privilege Wasmtime instance (`ox-tool-v0` ABI).
    - `"http"` → SSRF-safe `HttpClient` strictly intersected with the agent's own
      `http.request` grant (`allow_hosts`, `allow_methods`) and host-only
      `OX_TOOL_SECRET_*` secret injection (with error scrubbing so raw secrets
      can never leak into logs, events, or LLM context).
  - Stamps every result with `package`, `package_version`, `package_sha256`, and
    `duration_ms` for version-aware observability in Admin Metrics.
  """

  alias OxRuntime.{ArtifactCache, Packages, Policy}
  alias OxRuntime.Egress.{CodeEvaluator, HttpClient}
  alias OxRuntime.Wasm.Runner

  @placeholder_regex ~r/\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}/
  @max_arguments_bytes 256 * 1024

  @spec execute(map(), map(), keyword()) :: {:ok, map()} | {:error, map()}
  def execute(agent_meta, input, opts \\ []) when is_map(agent_meta) and is_map(input) do
    agent_id = agent_meta.agent_id
    spec = agent_meta.spec || %{}
    caps = Map.get(spec, "capabilities", %{}) || %{}
    agent_limits = Map.get(spec, "limits", %{}) || %{}
    tool_name = Map.get(input, "name")
    arguments = Map.get(input, "arguments", %{})
    expected_sha256 = Keyword.get(opts, :expected_sha256)

    t0 = System.monotonic_time(:millisecond)

    cond do
      not is_binary(tool_name) or String.trim(tool_name) == "" ->
        {:error, %{"status" => "error", "reason" => "missing tool name"}}

      not is_map(arguments) ->
        {:error, %{"status" => "error", "reason" => "tool arguments must be a JSON object"}}

      byte_size(Jason.encode!(arguments)) > @max_arguments_bytes ->
        {:error, %{"status" => "error", "reason" => "tool arguments exceed maximum size"}}

      true ->
        case Packages.resolve_attached(agent_id, "tool", tool_name) do
          {:error, :not_attached} ->
            {:error,
             %{
               "status" => "denied",
               "package_kind" => "tool",
               "reason" => "tool #{inspect(tool_name)} is not attached to this agent"
             }}

          {:error, :version_not_found} ->
            {:error,
             %{
               "status" => "error",
               "package" => tool_name,
               "package_kind" => "tool",
               "reason" => "attached tool version could not be resolved"
             }}

          {:ok, tool} ->
            meta_tags = %{
              "package" => tool.name,
              "package_kind" => "tool",
              "package_version" => tool.resolved_version,
              "package_sha256" => tool.sha256,
              "runtime" => tool.runtime
            }

            cond do
              is_binary(expected_sha256) and expected_sha256 != "" and
                  tool.sha256 != expected_sha256 ->
                {:error,
                 Map.merge(meta_tags, %{
                   "status" => "denied",
                   "reason" =>
                     "package #{tool.name} changed since approval (expected #{String.slice(expected_sha256, 0, 12)}, got #{String.slice(tool.sha256, 0, 12)})",
                   "duration_ms" => System.monotonic_time(:millisecond) - t0
                 })}

              not runtime_policy_allowed?(tool.runtime) ->
                {:error,
                 Map.merge(meta_tags, %{
                   "status" => "denied",
                   "reason" => "tool runtime #{tool.runtime} is disallowed by host policy",
                   "duration_ms" => System.monotonic_time(:millisecond) - t0
                 })}

              true ->
                case validate_arguments(arguments, Map.get(tool.manifest, "parameters", %{})) do
                  {:error, reason} ->
                    {:error,
                     Map.merge(meta_tags, %{
                       "status" => "error",
                       "reason" => reason,
                       "duration_ms" => System.monotonic_time(:millisecond) - t0
                     })}

                  :ok ->
                    res =
                      case tool.runtime do
                        rt when rt in ["js", "cpp", "c"] ->
                          run_script_tool(rt, tool, arguments, agent_limits)

                        "wasm" ->
                          run_wasm_tool(agent_id, tool, arguments, agent_limits)

                        "http" ->
                          run_http_tool(caps, tool, arguments)

                        other ->
                          {:error,
                           %{
                             "status" => "error",
                             "reason" => "unsupported runtime #{inspect(other)}"
                           }}
                      end

                    duration_ms = System.monotonic_time(:millisecond) - t0

                    case res do
                      {:ok, ok_map} ->
                        {:ok,
                         ok_map
                         |> Map.merge(meta_tags)
                         |> Map.put("status", "ok")
                         |> Map.put("duration_ms", duration_ms)}

                      {:error, err_map} when is_map(err_map) ->
                        {:error,
                         err_map
                         |> Map.merge(meta_tags)
                         |> Map.put_new("status", "error")
                         |> Map.put("duration_ms", duration_ms)}
                    end
                end
            end
        end
    end
  end

  defp runtime_policy_allowed?(rt) do
    base_ok = Policy.capability_allowed?("tool.invoke")

    runtime_ok =
      case rt do
        r when r in ["js", "cpp", "c"] -> Policy.capability_allowed?("code.eval")
        "http" -> Policy.capability_allowed?("http.request")
        _ -> true
      end

    base_ok and runtime_ok
  end

  # -- Runtime dispatchers --

  defp clamp_plugin_limits(tool_limits, agent_limits) do
    ceilings = Policy.effective_ceilings()

    fuel =
      clamp_min_pos([
        Map.get(tool_limits, "max_fuel", 50_000_000),
        Map.get(agent_limits, "max_fuel_per_step"),
        Map.get(ceilings, "max_fuel_per_step")
      ])

    mem =
      clamp_min_pos([
        Map.get(tool_limits, "max_memory_bytes", 32 * 1024 * 1024),
        Map.get(agent_limits, "max_memory_bytes"),
        Map.get(ceilings, "max_memory_bytes")
      ])

    wall =
      clamp_min_pos([
        Map.get(tool_limits, "max_wall_ms", 2_000),
        Map.get(agent_limits, "max_step_wall_ms"),
        Map.get(ceilings, "max_step_wall_ms")
      ])

    out =
      clamp_min_pos([
        262_144,
        Map.get(agent_limits, "max_output_bytes"),
        Map.get(ceilings, "max_output_bytes")
      ])

    %{fuel: fuel, mem: mem, wall: wall, out: out}
  end

  defp clamp_min_pos(values) do
    values
    |> Enum.filter(&(is_integer(&1) and &1 > 0))
    |> Enum.min()
  end

  defp run_script_tool(rt, tool, arguments, agent_limits) do
    code = Map.get(tool.payload, "code", "")
    limits_cfg = Map.get(tool.manifest, "limits", %{}) || %{}
    clamped = clamp_plugin_limits(limits_cfg, agent_limits)

    grant = %{
      "allow_runtimes" => [rt],
      "max_fuel" => clamped.fuel,
      "max_memory_bytes" => clamped.mem,
      "max_wall_ms" => clamped.wall,
      "max_output_bytes" => clamped.out
    }

    CodeEvaluator.execute(%{"runtime" => rt, "code" => code, "input" => arguments}, grant)
  end

  defp run_wasm_tool(agent_id, tool, arguments, agent_limits) do
    wasm_sha256 = Map.get(tool.payload, "wasm_sha256")
    limits_cfg = Map.get(tool.manifest, "limits", %{}) || %{}
    clamped = clamp_plugin_limits(limits_cfg, agent_limits)

    limits = %{
      "max_fuel_per_step" => clamped.fuel,
      "max_memory_bytes" => clamped.mem,
      "max_step_wall_ms" => clamped.wall,
      "max_output_bytes" => clamped.out
    }

    case ArtifactCache.get_bytes(wasm_sha256) do
      {:ok, %{bytes: bytes}} ->
        case Runner.start(bytes, wasm_sha256, limits) do
          {:ok, runner} ->
            try do
              req = %{
                "args" => arguments,
                "context" => %{
                  "agent_id" => agent_id,
                  "package" => tool.name,
                  "version" => tool.resolved_version
                }
              }

              case Runner.call_tool_guest(runner, req) do
                {:ok, %{result: result, fuel_used: fuel_used}} ->
                  {:ok, %{"result" => result, "fuel_used" => fuel_used}}

                {:error, {:tool_error, msg}} ->
                  {:error, %{"status" => "error", "reason" => format_tool_error(msg)}}

                {:error, reason}
                when reason in [
                       :fuel_exhausted,
                       :wasm_trap,
                       :wall_timeout,
                       :out_of_memory,
                       :stack_overflow
                     ] ->
                  {:error, %{"status" => "error", "reason" => Atom.to_string(reason)}}

                {:error, reason} ->
                  {:error, %{"status" => "error", "reason" => inspect(reason)}}
              end
            after
              Runner.stop(runner)
            end

          {:error, reason} ->
            {:error,
             %{"status" => "error", "reason" => "wasm_tool_start_failed: #{inspect(reason)}"}}
        end

      {:error, reason} ->
        {:error,
         %{"status" => "error", "reason" => "wasm_artifact_unavailable: #{inspect(reason)}"}}
    end
  end

  defp format_tool_error(msg) when is_binary(msg), do: msg

  defp format_tool_error(msg) when is_number(msg) or is_boolean(msg) or is_atom(msg),
    do: to_string(msg)

  defp format_tool_error(msg), do: Jason.encode!(msg)

  defp run_http_tool(caps, tool, arguments) do
    # Strict capability intersection: attaching an HTTP plugin NEVER grants network egress
    # unless the agent's own manifest grants `http.request` for the target host & method.
    case Map.get(caps, "http.request") do
      grant when is_map(grant) ->
        cfg = tool.payload
        method = Map.get(cfg, "method", "GET")
        static_headers = Map.get(cfg, "headers", %{}) || %{}

        with {:ok, url} <- interpolate_url(Map.get(cfg, "url", ""), arguments),
             query = interpolate_map(Map.get(cfg, "query", %{}), arguments),
             full_url = append_query_params(url, query),
             {:ok, headers, secret} <- maybe_attach_host_secret(static_headers, cfg) do
          {body, is_json?} = build_http_body(cfg, arguments, method)
          headers = maybe_default_json_content_type(headers, is_json?)

          http_input =
            %{
              "method" => method,
              "url" => full_url,
              "headers" => headers
            }
            |> then(fn m -> if is_nil(body), do: m, else: Map.put(m, "body", body) end)

          case HttpClient.execute(http_input, grant) do
            {:ok, res} ->
              {:ok, res}

            {:error, err} when is_map(err) ->
              {:error, scrub_secret_from_error(err, secret)}

            {:error, other} ->
              {:error, %{"status" => "error", "reason" => scrub_secret(inspect(other), secret)}}
          end
        end

      _ ->
        {:error,
         %{
           "status" => "denied",
           "reason" => "agent lacks http.request capability required by HTTP tool #{tool.name}"
         }}
    end
  end

  defp maybe_attach_host_secret(headers, %{"auth_env" => env_name} = cfg)
       when is_binary(env_name) and env_name != "" do
    if String.starts_with?(env_name, "OX_TOOL_SECRET_") do
      case System.get_env(env_name) do
        secret when is_binary(secret) and secret != "" ->
          if String.contains?(secret, ["\r", "\n", "\0"]) do
            {:error,
             %{
               "status" => "error",
               "reason" => "host secret env #{env_name} contains invalid control characters"
             }}
          else
            hdr_name = Map.get(cfg, "auth_header", "Authorization")
            prefix = Map.get(cfg, "auth_prefix", "Bearer ")
            {:ok, put_header_ci(headers, hdr_name, prefix <> secret), secret}
          end

        _ ->
          {:error,
           %{"status" => "error", "reason" => "host secret env #{env_name} is not configured"}}
      end
    else
      {:error, %{"status" => "denied", "reason" => "disallowed auth_env #{inspect(env_name)}"}}
    end
  end

  defp maybe_attach_host_secret(headers, _cfg), do: {:ok, headers, nil}

  defp put_header_ci(headers, key, value) when is_map(headers) do
    target = String.downcase(key)

    headers
    |> Enum.reject(fn {k, _} -> String.downcase(to_string(k)) == target end)
    |> Map.new()
    |> Map.put(key, value)
  end

  defp maybe_default_json_content_type(headers, false), do: headers

  defp maybe_default_json_content_type(headers, true) do
    has_ct? = Enum.any?(headers, fn {k, _} -> String.downcase(to_string(k)) == "content-type" end)
    if has_ct?, do: headers, else: Map.put(headers, "Content-Type", "application/json")
  end

  defp scrub_secret_from_error(err, nil), do: err

  defp scrub_secret_from_error(err, secret) when is_map(err) do
    case Map.get(err, "reason") do
      r when is_binary(r) -> Map.put(err, "reason", scrub_secret(r, secret))
      _ -> err
    end
  end

  defp scrub_secret(str, nil), do: str
  defp scrub_secret(str, ""), do: str

  defp scrub_secret(str, secret) when is_binary(str),
    do: String.replace(str, secret, "[REDACTED]")

  defp scrub_secret(other, _), do: other

  defp interpolate_url(url_template, args) do
    # Split off any static query string on the template so dot/empty checks apply strictly to path segments.
    {path_part, query_part} =
      case String.split(url_template, "?", parts: 2) do
        [p, q] -> {p, q}
        [p] -> {p, nil}
      end

    with {:ok, rendered_path} <- render_url_segment(path_part, args, true),
         {:ok, rendered_query} <-
           if(is_nil(query_part),
             do: {:ok, nil},
             else: render_url_segment(query_part, args, false)
           ) do
      full =
        if is_nil(rendered_query),
          do: rendered_path,
          else: rendered_path <> "?" <> rendered_query

      {:ok, full}
    end
  end

  defp render_url_segment(template, args, strict_path?) do
    # Extract all placeholders first to validate before building URL
    matches = Regex.scan(@placeholder_regex, template)

    bad =
      Enum.find_value(matches, fn [_full, key] ->
        val = fetch_arg_string(args, key)

        cond do
          String.contains?(val, ["\r", "\n", "\0"]) ->
            "argument #{inspect(key)} contains invalid control characters"

          strict_path? and (val == "" or val in [".", ".."]) ->
            "argument #{inspect(key)} cannot be empty or a dot path segment in URL path"

          true ->
            nil
        end
      end)

    if bad do
      {:error, %{"status" => "denied", "reason" => bad}}
    else
      rendered =
        Regex.replace(@placeholder_regex, template, fn _, key ->
          val = fetch_arg_string(args, key)
          URI.encode(val, &URI.char_unreserved?/1)
        end)

      {:ok, rendered}
    end
  end

  defp interpolate_map(map, args) when is_map(map) do
    Map.new(map, fn {k, v} ->
      rendered =
        Regex.replace(@placeholder_regex, to_string(v), fn _, key ->
          fetch_arg_string(args, key)
        end)

      {k, rendered}
    end)
  end

  defp interpolate_map(_, _), do: %{}

  defp append_query_params(url, query) when map_size(query) == 0, do: url

  defp append_query_params(url, query) do
    uri = URI.parse(url)
    extra = URI.encode_query(query)

    merged_query =
      case uri.query do
        nil -> extra
        "" -> extra
        existing -> existing <> "&" <> extra
      end

    URI.to_string(%{uri | query: merged_query, fragment: nil})
  end

  defp build_http_body(cfg, args, method) when method in ["POST", "PUT", "PATCH"] do
    cond do
      Map.has_key?(cfg, "body_template") ->
        rendered = render_template_value(cfg["body_template"], args)
        {Jason.encode!(rendered), true}

      Map.get(cfg, "forward_args", false) == true ->
        {Jason.encode!(args), true}

      true ->
        {nil, false}
    end
  end

  defp build_http_body(_, _, _), do: {nil, false}

  defp render_template_value(v, args) when is_binary(v) do
    case Regex.run(~r/\A\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}\z/, v) do
      [_, key] -> fetch_arg_value(args, key)
      _ -> Regex.replace(@placeholder_regex, v, fn _, key -> fetch_arg_string(args, key) end)
    end
  end

  defp render_template_value(v, args) when is_map(v) do
    Map.new(v, fn {k, val} -> {k, render_template_value(val, args)} end)
  end

  defp render_template_value(v, args) when is_list(v) do
    Enum.map(v, &render_template_value(&1, args))
  end

  defp render_template_value(v, _args), do: v

  defp fetch_arg_value(args, key) when is_map(args) do
    case Map.fetch(args, key) do
      {:ok, val} ->
        val

      :error ->
        if String.contains?(key, ".") do
          key
          |> String.split(".")
          |> Enum.reduce_while(args, fn seg, acc ->
            case acc do
              m when is_map(m) ->
                case Map.fetch(m, seg) do
                  {:ok, next} -> {:cont, next}
                  :error -> {:halt, nil}
                end

              _ ->
                {:halt, nil}
            end
          end)
        else
          nil
        end
    end
  end

  defp fetch_arg_string(args, key) do
    case fetch_arg_value(args, key) do
      nil -> ""
      s when is_binary(s) -> s
      n when is_integer(n) or is_float(n) or is_boolean(n) -> to_string(n)
      other -> Jason.encode!(other)
    end
  end

  # -- Strict JSON Schema subset validator --

  defp validate_arguments(args, schema) when is_map(args) and is_map(schema) do
    validate_value(args, schema, "arguments")
  end

  defp validate_arguments(_, _), do: :ok

  defp validate_value(val, schema, path) when is_map(schema) do
    with :ok <- check_type(val, Map.get(schema, "type"), path),
         :ok <- check_enum(val, Map.get(schema, "enum"), path),
         :ok <- check_bounds(val, schema, path) do
      cond do
        is_map(val) ->
          validate_object(val, schema, path)

        is_list(val) ->
          validate_array(val, schema, path)

        true ->
          :ok
      end
    end
  end

  defp validate_value(_val, _schema, _path), do: :ok

  defp validate_object(obj, schema, path) do
    required = Map.get(schema, "required", [])
    props = Map.get(schema, "properties", %{})
    add_props = Map.get(schema, "additionalProperties", true)

    missing =
      if is_list(required) do
        Enum.filter(required, fn key ->
          not Map.has_key?(obj, key) or is_nil(Map.get(obj, key))
        end)
      else
        []
      end

    cond do
      missing != [] ->
        {:error, "missing required argument(s) at #{path}: #{Enum.join(missing, ", ")}"}

      add_props == false and is_map(props) and
          Enum.any?(Map.keys(obj), fn k -> not Map.has_key?(props, k) end) ->
        extra = Enum.reject(Map.keys(obj), &Map.has_key?(props, &1))
        {:error, "unexpected argument(s) at #{path}: #{Enum.join(extra, ", ")}"}

      is_map(props) ->
        Enum.reduce_while(obj, :ok, fn {k, v}, :ok ->
          case Map.get(props, k) do
            prop_schema when is_map(prop_schema) ->
              case validate_value(v, prop_schema, "#{path}.#{k}") do
                :ok -> {:cont, :ok}
                {:error, _} = err -> {:halt, err}
              end

            _ ->
              {:cont, :ok}
          end
        end)

      true ->
        :ok
    end
  end

  defp validate_array(list, schema, path) do
    case Map.get(schema, "items") do
      item_schema when is_map(item_schema) ->
        list
        |> Enum.with_index()
        |> Enum.reduce_while(:ok, fn {item, idx}, :ok ->
          case validate_value(item, item_schema, "#{path}[#{idx}]") do
            :ok -> {:cont, :ok}
            {:error, _} = err -> {:halt, err}
          end
        end)

      _ ->
        :ok
    end
  end

  defp check_type(_val, nil, _path), do: :ok

  defp check_type(val, expected, path) when is_binary(expected) do
    if type_matches?(val, expected) do
      :ok
    else
      {:error, "argument #{path} expected type #{expected}"}
    end
  end

  defp check_type(val, expected_list, path) when is_list(expected_list) do
    if Enum.any?(expected_list, &type_matches?(val, &1)) do
      :ok
    else
      {:error, "argument #{path} expected one of types #{Enum.join(expected_list, ", ")}"}
    end
  end

  defp check_type(_val, _other, _path), do: :ok

  defp check_enum(_val, nil, _path), do: :ok

  defp check_enum(val, allowed, path) when is_list(allowed) do
    if val in allowed do
      :ok
    else
      {:error, "argument #{path} must be one of the allowed enum values"}
    end
  end

  defp check_enum(_val, _other, _path), do: :ok

  defp check_bounds(val, schema, path) when is_number(val) do
    min_v = Map.get(schema, "minimum")
    max_v = Map.get(schema, "maximum")

    cond do
      is_number(min_v) and val < min_v ->
        {:error, "argument #{path} must be >= #{min_v}"}

      is_number(max_v) and val > max_v ->
        {:error, "argument #{path} must be <= #{max_v}"}

      true ->
        :ok
    end
  end

  defp check_bounds(val, schema, path) when is_binary(val) do
    min_len = Map.get(schema, "minLength")
    max_len = Map.get(schema, "maxLength")
    len = String.length(val)

    cond do
      is_integer(min_len) and len < min_len ->
        {:error, "argument #{path} length must be >= #{min_len}"}

      is_integer(max_len) and len > max_len ->
        {:error, "argument #{path} length must be <= #{max_len}"}

      true ->
        :ok
    end
  end

  defp check_bounds(_, _, _), do: :ok

  defp type_matches?(v, "string"), do: is_binary(v)
  defp type_matches?(v, "integer"), do: is_integer(v)
  defp type_matches?(v, "number"), do: is_number(v)
  defp type_matches?(v, "boolean"), do: is_boolean(v)
  defp type_matches?(v, "array"), do: is_list(v)
  defp type_matches?(v, "object"), do: is_map(v)
  defp type_matches?(nil, "null"), do: true
  defp type_matches?(_, _), do: false
end
