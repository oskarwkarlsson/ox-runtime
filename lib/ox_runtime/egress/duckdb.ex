defmodule OxRuntime.Egress.DuckDB do
  @moduledoc """
  Hardened, read-only DuckDB analytical SQL runner for querying Hive-partitioned
  Parquet (and CSV/JSON) datasets on S3 using the Kubernetes Pod IAM role.

  Security boundaries (defense in depth):
  1. **Crash/OOM isolation:** Runs in a short-lived, bounded OS process via an
     Erlang `Port` with a sanitized environment (never leaks host LLM/API tokens
     and cannot crash the BEAM VM).
  2. **Strict read-only SQL validation:** Strips comments, rejects multi-statement
     SQL, dot-commands (`.shell`, `.read`, etc.), DDL/DML/admin statements
     (`ATTACH`, `COPY`, `SET`, `PRAGMA`, `INSTALL`, `LOAD`, `CALL`, etc.), and
     secret/config introspection functions (`duckdb_secrets`, `current_setting`, etc.).
  3. **S3 prefix allowlist & named views:** Every `s3://` URI (both in configured
     views and ad-hoc queries) must match `allow_prefixes` with strict bucket/path
     boundaries; `http://`, `https://`, `file://`, and path traversal (`..`) are
     blocked.
  4. **Engine lockdown:** Bootstrap SQL (passed via a `0600` temp `-init` file,
     never in CLI args) injects short-lived Pod IAM credentials via
     `CREATE TEMPORARY SECRET`, disables extension auto-install/load, sets
     `memory_limit` + `threads` + `temp_directory`, executes
     `SET disabled_filesystems = 'LocalFileSystem'` (in production), and locks
     configuration via `SET lock_configuration = true` before running agent SQL
     via `-c`.
  """

  alias OxRuntime.Aws.Credentials

  @default_max_rows 500
  @default_max_result_bytes 262_144
  @default_max_memory_mb 512
  @default_max_threads 2
  @default_max_timeout_ms 30_000
  @default_max_sql_bytes 32_768
  @default_max_temp_mb 128

  @allowed_first_keywords ~w(select with describe desc show summarize explain values)
  @wrappable_first_keywords ~w(select with values)

  @blocked_keywords MapSet.new(~w(
    attach detach copy export import install load pragma set reset call
    create drop alter insert update delete merge truncate vacuum checkpoint
    use prepare execute deallocate transaction begin commit rollback
    force pivot_longer
  ))

  @blocked_functions MapSet.new(~w(
    duckdb_secrets which_secret duckdb_settings current_setting getenv
    pragma_database_list pragma_storage_info pragma_user_agent
    sqlite_scan sqlite_attach postgres_scan postgres_attach mysql_scan
    read_text read_blob
  ))

  @view_name_regex ~r/\A[a-zA-Z_][a-zA-Z0-9_]{0,63}\z/

  @doc """
  Executes a read-only analytical SQL query against allowlisted S3 Hive-partitioned
  Parquet views or prefixes.
  """
  @spec execute(map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(input, grant) when is_map(input) and is_map(grant) do
    raw_sql = Map.get(input, "sql")
    requested_region = Map.get(input, "region")
    requested_limit = Map.get(input, "max_rows")

    max_rows = resolve_max_rows(requested_limit, grant)

    max_result_bytes =
      clamp_pos_int(Map.get(grant, "max_result_bytes"), @default_max_result_bytes)

    max_memory_mb = clamp_pos_int(Map.get(grant, "max_memory_mb"), @default_max_memory_mb)
    max_threads = clamp_pos_int(Map.get(grant, "max_threads"), @default_max_threads)
    max_timeout_ms = clamp_pos_int(Map.get(grant, "max_timeout_ms"), @default_max_timeout_ms)
    max_sql_bytes = clamp_pos_int(Map.get(grant, "max_sql_bytes"), @default_max_sql_bytes)

    local_opts = local_path_options(grant)

    with {:ok, bin} <- resolve_duckdb_binary(),
         {:ok, normalized_prefixes} <- validate_allow_prefixes(grant, local_opts),
         {:ok, validated_views} <-
           validate_views(Map.get(grant, "views", %{}), normalized_prefixes, local_opts),
         {:ok, %{sql: clean_sql, first_kw: first_kw, uses_s3?: sql_uses_s3?}} <-
           validate_sql(raw_sql, max_sql_bytes, normalized_prefixes, local_opts),
         needs_s3? <- sql_uses_s3? or Enum.any?(validated_views, & &1.is_s3?),
         {:ok, s3_config} <- maybe_resolve_s3_config(needs_s3?, requested_region, grant) do
      exec_sql = wrap_query_if_needed(clean_sql, first_kw, max_rows)

      run_sandboxed_duckdb(bin, exec_sql, %{
        views: validated_views,
        s3_config: s3_config,
        disable_local_fs?: not local_opts.enabled?,
        max_rows: max_rows,
        max_result_bytes: max_result_bytes,
        max_memory_mb: max_memory_mb,
        max_threads: max_threads,
        max_timeout_ms: max_timeout_ms
      })
    else
      {:error, {:denied, reason}} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "error", "reason" => reason}}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

  def execute(_input, _grant) do
    {:error, %{"status" => "error", "reason" => "invalid duckdb.query input or grant"}}
  end

  @doc """
  Validates an S3 URI against an allowlist of `s3://bucket/...` prefixes with
  strict bucket and directory boundary checks.
  """
  @spec allowed_s3_uri?(String.t(), [String.t()]) :: boolean()
  def allowed_s3_uri?(uri, allow_prefixes) when is_binary(uri) and is_list(allow_prefixes) do
    with {:ok, {bucket, path}} <- parse_s3_uri(uri) do
      Enum.any?(allow_prefixes, fn prefix ->
        case parse_s3_uri(prefix) do
          {:ok, {p_bucket, p_path}} when p_bucket == bucket ->
            cond do
              p_path == "" or p_path == "/" ->
                true

              String.ends_with?(p_path, "/") ->
                String.starts_with?(path, p_path)

              true ->
                path == p_path or String.starts_with?(path, p_path <> "/")
            end

          _ ->
            false
        end
      end)
    else
      _ -> false
    end
  end

  def allowed_s3_uri?(_, _), do: false

  @doc false
  @spec parse_s3_uri(String.t()) :: {:ok, {String.t(), String.t()}} | {:error, term()}
  def parse_s3_uri(uri) when is_binary(uri) do
    trimmed = String.trim(uri)

    cond do
      not String.starts_with?(String.downcase(trimmed), "s3://") ->
        {:error, :not_s3_scheme}

      String.contains?(trimmed, ["..", "?", "#", "\\", "@", "\n", "\r", "\0"]) ->
        {:error, :unsafe_s3_uri}

      true ->
        rest = String.slice(trimmed, 5, byte_size(trimmed))

        case String.split(rest, "/", parts: 2) do
          [bucket] when bucket != "" ->
            validate_bucket_and_path(String.downcase(bucket), "")

          [bucket, path] when bucket != "" ->
            validate_bucket_and_path(String.downcase(bucket), path)

          _ ->
            {:error, :missing_bucket}
        end
    end
  end

  def parse_s3_uri(_), do: {:error, :invalid_uri}

  defp validate_bucket_and_path(bucket, path) do
    if Regex.match?(~r/\A[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]\z/, bucket) do
      {:ok, {bucket, path}}
    else
      {:error, :invalid_bucket}
    end
  end

  @doc """
  Validates SQL for read-only safety, single-statement execution, zero dot-commands,
  and strict URI allowlist compliance.
  """
  @spec validate_sql(term(), pos_integer(), [String.t()], map()) ::
          {:ok, %{sql: String.t(), first_kw: String.t(), uses_s3?: boolean()}}
          | {:error, {:denied, String.t()}}
  def validate_sql(
        raw_sql,
        max_sql_bytes,
        allow_prefixes,
        local_opts \\ %{enabled?: false, prefixes: []}
      )

  def validate_sql(raw_sql, max_sql_bytes, allow_prefixes, local_opts) when is_binary(raw_sql) do
    cond do
      byte_size(raw_sql) == 0 ->
        {:error, {:denied, "sql must be a non-empty string"}}

      byte_size(raw_sql) > max_sql_bytes ->
        {:error, {:denied, "sql exceeds max_sql_bytes (#{max_sql_bytes})"}}

      String.contains?(raw_sql, "\0") ->
        {:error, {:denied, "sql contains null byte"}}

      has_dot_command_line?(raw_sql) ->
        {:error, {:denied, "DuckDB CLI dot-commands are forbidden"}}

      true ->
        with {:ok, segments} <- scan_sql(raw_sql),
             :ok <- check_single_statement(segments),
             {:ok, first_kw, code_words} <- extract_and_check_keywords(segments),
             {:ok, uses_s3?} <-
               validate_uris_in_segments(segments, code_words, allow_prefixes, local_opts) do
          clean_sql =
            raw_sql
            |> String.trim()
            |> String.trim_trailing(";")
            |> String.trim()

          {:ok, %{sql: clean_sql, first_kw: first_kw, uses_s3?: uses_s3?}}
        end
    end
  end

  def validate_sql(_, _, _, _), do: {:error, {:denied, "sql must be a string"}}

  # -- SQL scanner & checks --

  defp has_dot_command_line?(sql) do
    sql
    |> String.split(["\r\n", "\n", "\r"])
    |> Enum.any?(fn line -> String.starts_with?(String.trim_leading(line), ".") end)
  end

  defp scan_sql(sql), do: do_scan(sql, [], [])

  defp do_scan(<<>>, code_acc, segs) do
    {:ok, Enum.reverse(flush_code(code_acc, segs))}
  end

  # Line comment -- ...
  defp do_scan(<<"--", rest::binary>>, code_acc, segs) do
    after_comment = drop_until_newline(rest)
    do_scan(after_comment, [?\s | code_acc], segs)
  end

  # Block comment /* ... */
  defp do_scan(<<"/*", rest::binary>>, code_acc, segs) do
    case drop_block_comment(rest, 1) do
      {:ok, after_comment} -> do_scan(after_comment, [?\s | code_acc], segs)
      :error -> {:error, {:denied, "unterminated SQL block comment"}}
    end
  end

  # Single-quoted string literal '...'
  defp do_scan(<<"'", rest::binary>>, code_acc, segs) do
    segs = flush_code(code_acc, segs)

    case read_single_quoted(rest, []) do
      {:ok, str, tail} -> do_scan(tail, [], [{:string, str} | segs])
      :error -> {:error, {:denied, "unterminated SQL string literal"}}
    end
  end

  # Double-quoted identifier "..."
  defp do_scan(<<"\"", rest::binary>>, code_acc, segs) do
    segs = flush_code(code_acc, segs)

    case read_double_quoted(rest, []) do
      {:ok, ident, tail} -> do_scan(tail, [], [{:ident, ident} | segs])
      :error -> {:error, {:denied, "unterminated SQL quoted identifier"}}
    end
  end

  # Dollar-quoted strings ($tag$...$tag$) are blocked to keep string scanning unambiguous.
  defp do_scan(<<"$", rest::binary>>, code_acc, segs) do
    if Regex.match?(~r/\A[a-zA-Z_0-9]*\$/, rest) do
      {:error, {:denied, "dollar-quoted SQL strings are not permitted"}}
    else
      do_scan(rest, [?$ | code_acc], segs)
    end
  end

  defp do_scan(<<ch::utf8, rest::binary>>, code_acc, segs) do
    do_scan(rest, [<<ch::utf8>> | code_acc], segs)
  end

  defp flush_code([], segs), do: segs

  defp flush_code(code_acc, segs) do
    text = code_acc |> Enum.reverse() |> IO.iodata_to_binary()
    [{:code, text} | segs]
  end

  defp drop_until_newline(<<>>), do: <<>>
  defp drop_until_newline(<<"\n", rest::binary>>), do: rest
  defp drop_until_newline(<<"\r\n", rest::binary>>), do: rest
  defp drop_until_newline(<<_::utf8, rest::binary>>), do: drop_until_newline(rest)

  defp drop_block_comment(<<>>, _depth), do: :error
  defp drop_block_comment(<<"*/", rest::binary>>, 1), do: {:ok, rest}
  defp drop_block_comment(<<"*/", rest::binary>>, depth), do: drop_block_comment(rest, depth - 1)
  defp drop_block_comment(<<"/*", rest::binary>>, depth), do: drop_block_comment(rest, depth + 1)
  defp drop_block_comment(<<_::utf8, rest::binary>>, depth), do: drop_block_comment(rest, depth)

  defp read_single_quoted(<<>>, _acc), do: :error
  defp read_single_quoted(<<"''", rest::binary>>, acc), do: read_single_quoted(rest, [?' | acc])

  defp read_single_quoted(<<"'", rest::binary>>, acc) do
    {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary(), rest}
  end

  defp read_single_quoted(<<ch::utf8, rest::binary>>, acc) do
    read_single_quoted(rest, [<<ch::utf8>> | acc])
  end

  defp read_double_quoted(<<>>, _acc), do: :error
  defp read_double_quoted(<<"\"\"", rest::binary>>, acc), do: read_double_quoted(rest, [?" | acc])

  defp read_double_quoted(<<"\"", rest::binary>>, acc) do
    {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary(), rest}
  end

  defp read_double_quoted(<<ch::utf8, rest::binary>>, acc) do
    read_double_quoted(rest, [<<ch::utf8>> | acc])
  end

  defp check_single_statement(segments) do
    # Only a single trailing semicolon (with optional trailing whitespace) is allowed.
    trimmed_rev =
      segments
      |> Enum.reverse()
      |> drop_trailing_blank_code()

    stripped =
      case trimmed_rev do
        [{:code, txt} | rest] ->
          trimmed = String.trim_trailing(txt)

          if String.ends_with?(trimmed, ";") do
            [{:code, String.trim_trailing(trimmed, ";")} | rest]
          else
            trimmed_rev
          end

        other ->
          other
      end

    has_semicolon? =
      Enum.any?(stripped, fn
        {:code, txt} -> String.contains?(txt, ";")
        _ -> false
      end)

    if has_semicolon? do
      {:error, {:denied, "multi-statement SQL (semicolons) is not permitted"}}
    else
      :ok
    end
  end

  defp drop_trailing_blank_code([{:code, txt} | rest]) do
    if String.trim(txt) == "", do: drop_trailing_blank_code(rest), else: [{:code, txt} | rest]
  end

  defp drop_trailing_blank_code(other), do: other

  defp extract_and_check_keywords(segments) do
    words =
      segments
      |> Enum.flat_map(fn
        {:code, txt} ->
          ~r/[a-zA-Z_][a-zA-Z0-9_]*/
          |> Regex.scan(txt)
          |> List.flatten()
          |> Enum.map(&String.downcase/1)

        _ ->
          []
      end)

    ident_words =
      segments
      |> Enum.flat_map(fn
        {:ident, txt} -> [String.downcase(txt)]
        _ -> []
      end)

    first_kw = List.first(words)

    cond do
      is_nil(first_kw) ->
        {:error, {:denied, "empty SQL statement"}}

      first_kw not in @allowed_first_keywords ->
        {:error,
         {:denied,
          "only read-only queries (#{Enum.join(@allowed_first_keywords, ", ")}) are allowed; got #{first_kw}"}}

      blocked = Enum.find(words, &MapSet.member?(@blocked_keywords, &1)) ->
        {:error, {:denied, "SQL keyword '#{blocked}' is forbidden in read-only duckdb.query"}}

      blocked_fn = Enum.find(words ++ ident_words, &MapSet.member?(@blocked_functions, &1)) ->
        {:error, {:denied, "DuckDB function '#{blocked_fn}' is forbidden"}}

      true ->
        {:ok, first_kw, MapSet.new(words)}
    end
  end

  defp validate_uris_in_segments(segments, _code_words, allow_prefixes, local_opts) do
    strings =
      for {:string, s} <- segments do
        s
      end

    # Locate string literals passed to file-scan functions (single or list args)
    # or DuckDB's shorthand `FROM 'path'` / `JOIN 'path'`.
    scan_arg_strings = extract_scan_arg_strings(segments)

    Enum.reduce_while(strings, {:ok, false}, fn str, {:ok, uses_s3?} ->
      cond do
        String.contains?(str, "://") ->
          if allowed_s3_uri?(str, allow_prefixes) do
            {:cont, {:ok, true}}
          else
            {:halt,
             {:error, {:denied, "URI #{inspect(str)} is not in duckdb.query allow_prefixes"}}}
          end

        str in scan_arg_strings ->
          if local_opts.enabled? and allowed_local_path?(str, local_opts.prefixes) do
            {:cont, {:ok, uses_s3?}}
          else
            {:halt,
             {:error,
              {:denied, "file scan path #{inspect(str)} must be an allowlisted s3:// URI"}}}
          end

        true ->
          {:cont, {:ok, uses_s3?}}
      end
    end)
  end

  defp extract_scan_arg_strings(segments) do
    # Walk segments tracking whether we are immediately after FROM/JOIN or inside
    # the first argument (single string or [list of strings]) of a file-scan function.
    do_extract_scan_args(segments, :idle, [])
  end

  defp do_extract_scan_args([], _mode, acc), do: acc

  defp do_extract_scan_args([{:code, code_txt} | rest], :idle, acc) do
    cond do
      Regex.match?(
        ~r/(?:read_parquet|parquet_scan|parquet_metadata|parquet_schema|parquet_file_metadata|read_csv|read_csv_auto|read_json|read_json_auto|read_ndjson|read_ndjson_auto|glob|iceberg_scan|delta_scan)\s*\(\s*\[\s*\z/i,
        code_txt
      ) ->
        do_extract_scan_args(rest, :in_list, acc)

      Regex.match?(
        ~r/(?:read_parquet|parquet_scan|parquet_metadata|parquet_schema|parquet_file_metadata|read_csv|read_csv_auto|read_json|read_json_auto|read_ndjson|read_ndjson_auto|glob|iceberg_scan|delta_scan)\s*\(\s*\z/i,
        code_txt
      ) ->
        do_extract_scan_args(rest, :next_single, acc)

      Regex.match?(~r/(?:\bfrom|\bjoin)\s+\z/i, code_txt) ->
        do_extract_scan_args(rest, :next_single, acc)

      true ->
        do_extract_scan_args(rest, :idle, acc)
    end
  end

  defp do_extract_scan_args([{:string, str} | rest], :next_single, acc) do
    do_extract_scan_args(rest, :idle, [str | acc])
  end

  defp do_extract_scan_args([{:string, str} | rest], :in_list, acc) do
    do_extract_scan_args(rest, :in_list, [str | acc])
  end

  defp do_extract_scan_args([{:code, code_txt} | rest], :in_list, acc) do
    if String.contains?(code_txt, "]") do
      do_extract_scan_args([{:code, code_txt} | rest], :idle, acc)
    else
      do_extract_scan_args(rest, :in_list, acc)
    end
  end

  defp do_extract_scan_args([_other | rest], _mode, acc) do
    do_extract_scan_args(rest, :idle, acc)
  end

  defp allowed_local_path?(path, prefixes) when is_binary(path) and is_list(prefixes) do
    cond do
      String.contains?(path, ["..", "\0", "\n", "\r"]) ->
        false

      prefixes == [] ->
        false

      true ->
        expanded = Path.expand(path)

        Enum.any?(prefixes, fn p ->
          base = Path.expand(p)
          expanded == base or String.starts_with?(expanded, base <> "/")
        end)
    end
  end

  defp allowed_local_path?(_, _), do: false

  # -- Views & S3 config --

  defp validate_allow_prefixes(grant, local_opts) do
    prefixes =
      grant
      |> Map.get("allow_prefixes", [])
      |> List.wrap()
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    bad = Enum.find(prefixes, fn p -> match?({:error, _}, parse_s3_uri(p)) end)

    cond do
      bad != nil ->
        {:error, {:denied, "invalid s3 allow_prefix: #{inspect(bad)}"}}

      prefixes == [] and not local_opts.enabled? and Map.get(grant, "views", %{}) == %{} ->
        # Pure computation SQL (e.g. SELECT 1) or views-only still allowed if no S3 URI is used,
        # while any s3:// URI will fail allowed_s3_uri?([], ...).
        {:ok, []}

      true ->
        {:ok, prefixes}
    end
  end

  defp validate_views(views, allow_prefixes, local_opts) when is_map(views) do
    Enum.reduce_while(views, {:ok, []}, fn {name, spec}, {:ok, acc} ->
      {uri, hive?, union?} =
        case spec do
          u when is_binary(u) ->
            {u, true, false}

          %{"path" => u} = m when is_binary(u) ->
            {u, Map.get(m, "hive_partitioning", true) == true,
             Map.get(m, "union_by_name", false) == true}

          _ ->
            {nil, true, false}
        end

      cond do
        not (is_binary(name) and Regex.match?(@view_name_regex, name)) ->
          {:halt, {:error, {:denied, "invalid duckdb view name: #{inspect(name)}"}}}

        not is_binary(uri) ->
          {:halt, {:error, {:denied, "invalid duckdb view path for #{name}"}}}

        String.contains?(uri, "://") and allowed_s3_uri?(uri, allow_prefixes) ->
          {:cont,
           {:ok, [%{name: name, uri: uri, hive?: hive?, union?: union?, is_s3?: true} | acc]}}

        not String.contains?(uri, "://") and local_opts.enabled? and
            allowed_local_path?(uri, local_opts.prefixes) ->
          {:cont,
           {:ok, [%{name: name, uri: uri, hive?: hive?, union?: union?, is_s3?: false} | acc]}}

        true ->
          {:halt,
           {:error,
            {:denied, "view #{name} URI #{inspect(uri)} is not allowed by allow_prefixes"}}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp validate_views(_, _, _),
    do: {:error, {:denied, "duckdb.query views must be a JSON object"}}

  defp maybe_resolve_s3_config(false, _req_region, _grant), do: {:ok, nil}

  defp maybe_resolve_s3_config(true, req_region, grant) do
    allow_regions =
      grant
      |> Map.get("allow_regions", [])
      |> List.wrap()
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    region =
      cond do
        is_binary(req_region) and String.trim(req_region) != "" -> String.trim(req_region)
        allow_regions != [] -> hd(allow_regions)
        true -> Credentials.default_region()
      end

    region_allowed? =
      allow_regions == [] or "*" in allow_regions or region in allow_regions

    if not region_allowed? do
      {:error, {:denied, "AWS region #{inspect(region)} not in duckdb.query allow_regions"}}
    else
      case Credentials.fetch() do
        {:ok, creds} ->
          {:ok,
           %{
             region: region,
             access_key_id: creds.access_key_id,
             secret_access_key: creds.secret_access_key,
             session_token: creds[:session_token],
             endpoint: host_s3_endpoint(),
             url_style: host_s3_url_style(),
             use_ssl: host_s3_use_ssl()
           }}

        {:error, reason} ->
          {:error,
           "failed to obtain Pod IAM AWS credentials for DuckDB S3 query: #{inspect(reason)}"}
      end
    end
  end

  defp local_path_options(grant) do
    if Application.get_env(:ox_runtime, :duckdb_allow_local_paths, false) == true do
      prefixes =
        grant
        |> Map.get(
          "allow_local_prefixes",
          Application.get_env(:ox_runtime, :duckdb_local_prefixes, [])
        )
        |> List.wrap()
        |> Enum.filter(&is_binary/1)

      %{enabled?: prefixes != [], prefixes: prefixes}
    else
      %{enabled?: false, prefixes: []}
    end
  end

  defp wrap_query_if_needed(clean_sql, first_kw, max_rows) do
    if first_kw in @wrappable_first_keywords do
      "SELECT * FROM (#{clean_sql}) AS _ox_q LIMIT #{max_rows + 1}"
    else
      clean_sql
    end
  end

  # -- Sandboxed Port Execution --

  defp run_sandboxed_duckdb(bin, exec_sql, cfg) do
    start_ms = System.monotonic_time(:millisecond)
    nonce = :crypto.strong_rand_bytes(12) |> Base.url_encode64(padding: false)
    tmp_dir = Path.join(System.tmp_dir!(), "ox_duckdb_#{nonce}")
    spill_dir = Path.join(tmp_dir, "spill")
    boot_path = Path.join(tmp_dir, "boot.sql")

    try do
      File.mkdir_p!(spill_dir)
      _ = File.chmod(tmp_dir, 0o700)
      _ = File.chmod(spill_dir, 0o700)

      boot_sql = build_bootstrap_sql(spill_dir, cfg)
      File.write!(boot_path, boot_sql)
      _ = File.chmod(boot_path, 0o600)

      args = [
        ":memory:",
        "-bail",
        "-batch",
        "-nofollow",
        "-json",
        "-init",
        boot_path,
        "-c",
        exec_sql,
        "-no-stdin"
      ]

      clean_env = [
        {~c"HOME", String.to_charlist(tmp_dir)},
        {~c"TMPDIR", String.to_charlist(tmp_dir)},
        {~c"PATH", ~c"/usr/local/bin:/usr/bin:/bin"}
      ]

      port =
        Port.open(
          {:spawn_executable, bin},
          [:binary, :exit_status, :use_stdio, :stderr_to_stdout, args: args, env: clean_env]
        )

      os_pid =
        case Port.info(port, :os_pid) do
          {:os_pid, pid} -> pid
          _ -> nil
        end

      # Buffer cap allows JSON overhead slightly above max_result_bytes
      raw_byte_cap = cfg.max_result_bytes + 65_536

      case collect_port_output(port, os_pid, [], 0, raw_byte_cap, cfg.max_timeout_ms) do
        {:ok, 0, raw_out} ->
          elapsed_ms = System.monotonic_time(:millisecond) - start_ms
          parse_duckdb_json(raw_out, cfg.max_rows, cfg.max_result_bytes, elapsed_ms)

        {:ok, exit_code, raw_out} ->
          msg = raw_out |> sanitize_error_output(cfg.s3_config) |> String.trim()
          {:error, %{"status" => "error", "reason" => "duckdb error (exit #{exit_code}): #{msg}"}}

        {:error, :timeout} ->
          {:error,
           %{
             "status" => "timeout",
             "reason" => "duckdb query exceeded max_timeout_ms (#{cfg.max_timeout_ms}ms)"
           }}

        {:error, :output_too_large} ->
          {:error,
           %{
             "status" => "error",
             "reason" => "duckdb output exceeded max_result_bytes (#{cfg.max_result_bytes})"
           }}
      end
    after
      _ = File.rm_rf(tmp_dir)
    end
  end

  defp build_bootstrap_sql(spill_dir, cfg) do
    ext_dir = resolve_extension_dir()

    lines = [
      ".output /dev/null",
      "SET memory_limit = '#{cfg.max_memory_mb}MB';",
      "SET threads = #{cfg.max_threads};",
      "SET temp_directory = '#{escape_sql_str(spill_dir)}';",
      "SET max_temp_directory_size = '#{@default_max_temp_mb}MB';",
      "SET allow_persistent_secrets = false;",
      "SET allow_community_extensions = false;",
      "SET allow_unsigned_extensions = false;",
      "SET autoinstall_known_extensions = false;",
      "SET autoload_known_extensions = false;"
    ]

    lines =
      if is_binary(ext_dir) and ext_dir != "" do
        lines ++ ["SET extension_directory = '#{escape_sql_str(ext_dir)}';"]
      else
        lines
      end

    lines =
      if cfg.s3_config != nil do
        lines ++ ["LOAD httpfs;", build_s3_secret_sql(cfg.s3_config)]
      else
        lines
      end

    view_lines =
      Enum.map(cfg.views, fn v ->
        opts =
          ["hive_partitioning=#{v.hive?}"] ++
            if(v.union?, do: ["union_by_name=true"], else: [])

        "CREATE VIEW \"#{v.name}\" AS SELECT * FROM read_parquet('#{escape_sql_str(v.uri)}', #{Enum.join(opts, ", ")});"
      end)

    lock_lines =
      if cfg.disable_local_fs? do
        ["SET disabled_filesystems = 'LocalFileSystem';", "SET lock_configuration = true;"]
      else
        ["SET lock_configuration = true;"]
      end

    (lines ++ view_lines ++ lock_lines ++ [".output stdout", ".mode json"])
    |> Enum.join("\n")
    |> Kernel.<>("\n")
  end

  defp build_s3_secret_sql(s3) do
    parts = [
      "TYPE S3",
      "KEY_ID '#{escape_sql_str(s3.access_key_id)}'",
      "SECRET '#{escape_sql_str(s3.secret_access_key)}'",
      "REGION '#{escape_sql_str(s3.region)}'"
    ]

    parts =
      if is_binary(s3.session_token) and s3.session_token != "" do
        parts ++ ["SESSION_TOKEN '#{escape_sql_str(s3.session_token)}'"]
      else
        parts
      end

    parts =
      if is_binary(s3.endpoint) and s3.endpoint != "" do
        parts ++ ["ENDPOINT '#{escape_sql_str(s3.endpoint)}'"]
      else
        parts
      end

    parts =
      if is_binary(s3.url_style) and s3.url_style != "" do
        parts ++ ["URL_STYLE '#{escape_sql_str(s3.url_style)}'"]
      else
        parts
      end

    parts =
      if s3.use_ssl == false do
        parts ++ ["USE_SSL false"]
      else
        parts
      end

    "CREATE TEMPORARY SECRET _ox_s3 (#{Enum.join(parts, ", ")});"
  end

  defp collect_port_output(port, os_pid, chunks, total_bytes, cap, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_collect(port, os_pid, chunks, total_bytes, cap, deadline)
  end

  defp do_collect(port, os_pid, chunks, total_bytes, cap, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      kill_port_process(port, os_pid)
      {:error, :timeout}
    else
      receive do
        {^port, {:data, chunk}} ->
          next_total = total_bytes + byte_size(chunk)

          if next_total > cap do
            kill_port_process(port, os_pid)
            {:error, :output_too_large}
          else
            do_collect(port, os_pid, [chunk | chunks], next_total, cap, deadline)
          end

        {^port, {:exit_status, code}} ->
          {:ok, code, chunks |> Enum.reverse() |> IO.iodata_to_binary()}
      after
        remaining ->
          kill_port_process(port, os_pid)
          {:error, :timeout}
      end
    end
  end

  defp kill_port_process(port, os_pid) do
    if Port.info(port) != nil do
      Port.close(port)
    end

    if is_integer(os_pid) and os_pid > 0 do
      _ = System.cmd("kill", ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    :ok
  catch
    _, _ -> :ok
  end

  defp parse_duckdb_json(raw_out, max_rows, max_result_bytes, elapsed_ms) do
    trimmed = String.trim(raw_out)

    cond do
      trimmed == "" ->
        {:ok,
         %{
           "status" => "ok",
           "rows" => [],
           "row_count" => 0,
           "truncated" => false,
           "duration_ms" => elapsed_ms
         }}

      true ->
        case Jason.decode(trimmed) do
          {:ok, rows} when is_list(rows) ->
            truncated_rows? = length(rows) > max_rows
            capped_rows = Enum.take(rows, max_rows)
            {final_rows, truncated_bytes?} = cap_rows_by_bytes(capped_rows, max_result_bytes)

            {:ok,
             %{
               "status" => "ok",
               "rows" => final_rows,
               "row_count" => length(final_rows),
               "truncated" => truncated_rows? or truncated_bytes?,
               "duration_ms" => elapsed_ms
             }}

          {:error, _reason} ->
            {:error,
             %{
               "status" => "error",
               "reason" => "failed to parse duckdb JSON output: #{String.slice(trimmed, 0, 500)}"
             }}
        end
    end
  end

  defp cap_rows_by_bytes(rows, max_bytes) do
    {kept, _bytes, truncated?} =
      Enum.reduce_while(rows, {[], 2, false}, fn row, {acc, bytes, _trunc} ->
        row_size = byte_size(Jason.encode!(row)) + 1

        if bytes + row_size > max_bytes do
          {:halt, {acc, bytes, true}}
        else
          {:cont, {[row | acc], bytes + row_size, false}}
        end
      end)

    {Enum.reverse(kept), truncated?}
  end

  defp sanitize_error_output(raw, nil), do: String.slice(raw, 0, 1_000)

  defp sanitize_error_output(raw, s3) do
    raw
    |> redact_secret(s3.access_key_id)
    |> redact_secret(s3.secret_access_key)
    |> redact_secret(s3.session_token)
    |> String.slice(0, 1_000)
  end

  defp redact_secret(text, secret) when is_binary(secret) and byte_size(secret) >= 4 do
    String.replace(text, secret, "[REDACTED]")
  end

  defp redact_secret(text, _), do: text

  defp resolve_duckdb_binary do
    configured =
      Application.get_env(:ox_runtime, :duckdb_bin) ||
        System.get_env("OX_RUNTIME_DUCKDB_BIN")

    bin =
      cond do
        is_binary(configured) and configured != "" and File.exists?(configured) ->
          configured

        found = System.find_executable("duckdb") ->
          found

        true ->
          nil
      end

    if is_binary(bin) do
      {:ok, bin}
    else
      {:error, "duckdb binary not found (install duckdb or set OX_RUNTIME_DUCKDB_BIN)"}
    end
  end

  defp resolve_extension_dir do
    configured =
      Application.get_env(:ox_runtime, :duckdb_extension_dir) ||
        System.get_env("OX_RUNTIME_DUCKDB_EXTENSION_DIR")

    cond do
      is_binary(configured) and configured != "" -> configured
      File.dir?("/app/priv/duckdb_extensions") -> "/app/priv/duckdb_extensions"
      true -> nil
    end
  end

  defp host_s3_endpoint do
    Application.get_env(:ox_runtime, :duckdb_s3_endpoint) ||
      System.get_env("OX_RUNTIME_DUCKDB_S3_ENDPOINT")
  end

  defp host_s3_url_style do
    Application.get_env(:ox_runtime, :duckdb_s3_url_style) ||
      System.get_env("OX_RUNTIME_DUCKDB_S3_URL_STYLE")
  end

  defp host_s3_use_ssl do
    case Application.get_env(:ox_runtime, :duckdb_s3_use_ssl) do
      false -> false
      _ -> System.get_env("OX_RUNTIME_DUCKDB_S3_USE_SSL") != "false"
    end
  end

  defp resolve_max_rows(req, grant) do
    grant_max = clamp_pos_int(Map.get(grant, "max_rows"), @default_max_rows)

    case req do
      n when is_integer(n) and n > 0 -> min(n, grant_max)
      _ -> grant_max
    end
  end

  defp clamp_pos_int(n, _default) when is_integer(n) and n > 0, do: n
  defp clamp_pos_int(_, default), do: default

  defp escape_sql_str(str) when is_binary(str) do
    str
    |> String.replace("\0", "")
    |> String.replace("'", "''")
  end
end
