defmodule OxRuntime.Egress.DuckDB do
  @moduledoc """
  Hardened, read-only DuckDB analytical SQL runner for querying Hive-partitioned
  Parquet (and CSV/JSON) datasets on S3 using the Kubernetes Pod IAM role.

  Security boundaries (defense in depth):
  1. **Crash/OOM/cancellation isolation:** Runs in a short-lived, bounded OS
     process owned by a monitored worker process (pod-wide concurrency capped).
     Even if the calling BEAM Task is killed mid-query (`/steer`, `stop`,
     `hibernate`), the monitor catches `:DOWN`, `SIGKILL`s the DuckDB OS PID
     before closing the port, and deletes the ephemeral `0700` temp directory
     containing `boot.sql` and spill files.
  2. **Strict read-only SQL validation:** Rejects bare `\\r`, `E'...'` escape
     strings, dollar-quoted strings (including Unicode tags), multi-statement
     SQL, CLI dot-commands, DDL/DML/admin statements, shell/file/introspection
     functions (`edit`, `readfile`, `writefile`, `query`, `json_execute_serialized_sql`,
     `duckdb_*`, `pragma_*`, `shell_*`, `getenv`, `current_setting`), and dynamic
     table-function URI expressions.
  3. **S3 prefix allowlist & scoped temporary secrets:** Every `s3://` URI must
     match `allow_prefixes` with strict bucket/directory boundaries; temporary
     S3 secrets are scoped strictly per allowlisted prefix (`SCOPE 's3://...'`).
  4. **Engine lockdown:** Bootstrap SQL (in a `0600` temp `-init` file, never in
     CLI args) disables extension autoload/install, sets `memory_limit`, `threads`,
     and `temp_directory`, executes
     `SET disabled_filesystems = 'LocalFileSystem,HTTPFileSystem,HuggingFaceFileSystem'`
     (in production), and locks configuration via `SET lock_configuration = true`
     before running agent SQL via `-c`.
  """

  alias OxRuntime.Aws.Credentials

  @default_max_rows 500
  @default_max_result_bytes 262_144
  @default_max_memory_mb 512
  @default_max_threads 2
  @default_max_timeout_ms 30_000
  @default_max_sql_bytes 32_768
  @default_max_temp_mb 128
  @default_max_concurrent 4

  # Note: EXPLAIN is excluded because DuckDB CLI emits ASCII diagrams even under -json.
  @allowed_first_keywords ~w(select with describe desc show summarize values)
  @wrappable_first_keywords ~w(select with values)

  @blocked_keywords MapSet.new(~w(
    attach detach copy export import install load pragma set reset call
    create drop alter insert update delete merge truncate vacuum checkpoint
    use prepare execute deallocate transaction begin commit rollback
    force pivot_longer
  ))

  @blocked_functions MapSet.new(~w(
    edit readfile writefile lsmode getvariable getenv
    query query_table json_execute_serialized_sql json_serialize_sql json_deserialize_sql
    which_secret current_setting pg_settings
    sqlite_scan sqlite_attach postgres_scan postgres_attach mysql_scan
    read_text read_blob sniff_csv
  ))

  @blocked_function_prefixes ~w(duckdb_ pragma_ shell_)

  @file_scan_functions MapSet.new(~w(
    read_parquet parquet_scan parquet_metadata parquet_schema parquet_file_metadata parquet_kv_metadata
    read_csv read_csv_auto
    read_json read_json_auto read_json_objects read_json_objects_auto
    read_ndjson read_ndjson_auto read_ndjson_objects
    glob iceberg_scan delta_scan
  ))

  @view_name_regex ~r/\A[a-zA-Z_][a-zA-Z0-9_]{0,63}\z/
  @region_regex ~r/\A[a-z]{2}(?:-[a-z]+)+-\d+\z/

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
         {:ok, s3_config} <-
           maybe_resolve_s3_config(needs_s3?, requested_region, grant, normalized_prefixes) do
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
  no lexer-desync constructs, and strict URI allowlist compliance.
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
    # Normalize CRLF -> LF, then reject any remaining bare CR (prevents -- comment lexer desync).
    normalized_sql = String.replace(raw_sql, "\r\n", "\n")

    cond do
      byte_size(normalized_sql) == 0 ->
        {:error, {:denied, "sql must be a non-empty string"}}

      byte_size(normalized_sql) > max_sql_bytes ->
        {:error, {:denied, "sql exceeds max_sql_bytes (#{max_sql_bytes})"}}

      String.contains?(normalized_sql, "\0") ->
        {:error, {:denied, "sql contains null byte"}}

      String.contains?(normalized_sql, "\r") ->
        {:error, {:denied, "bare carriage-return characters are not permitted in SQL"}}

      has_dot_command_line?(normalized_sql) ->
        {:error, {:denied, "DuckDB CLI dot-commands are forbidden"}}

      true ->
        with {:ok, segments} <- scan_sql(normalized_sql),
             {:ok, stripped_segments} <- check_and_strip_single_statement(segments),
             {:ok, first_kw} <- extract_and_check_keywords(stripped_segments),
             {:ok, uses_s3?} <-
               validate_uris_in_segments(stripped_segments, allow_prefixes, local_opts) do
          clean_sql = reconstruct_sql(stripped_segments)

          if has_dot_command_line?(clean_sql) do
            {:error, {:denied, "DuckDB CLI dot-commands are forbidden"}}
          else
            {:ok, %{sql: clean_sql, first_kw: first_kw, uses_s3?: uses_s3?}}
          end
        end
    end
  end

  def validate_sql(_, _, _, _), do: {:error, {:denied, "sql must be a string"}}

  # -- SQL scanner & checks --

  defp has_dot_command_line?(sql) do
    sql
    |> String.split("\n")
    |> Enum.any?(fn line -> String.starts_with?(String.trim_leading(line), ".") end)
  end

  defp scan_sql(sql), do: do_scan(sql, [], [])

  defp do_scan(<<>>, code_acc, segs) do
    {:ok, Enum.reverse(flush_code(code_acc, segs))}
  end

  # Line comment -- ... (ends at \n or \r)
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

  # Single-quoted string literal '...' (block Postgres/DuckDB E'...' / e'...' escape strings)
  defp do_scan(<<"'", rest::binary>>, code_acc, segs) do
    code_before = code_acc |> Enum.reverse() |> IO.iodata_to_binary()

    if Regex.match?(~r/(?:\A|[^a-zA-Z0-9_])[eE]\z/, code_before) do
      {:error, {:denied, "escape string literals (E'...') are not permitted"}}
    else
      segs = flush_code(code_acc, segs)

      case read_single_quoted(rest, []) do
        {:ok, str, tail} -> do_scan(tail, [], [{:string, str} | segs])
        :error -> {:error, {:denied, "unterminated SQL string literal"}}
      end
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

  # Block ALL dollar-quoted strings ($$...$$, $tag$...$tag$, including Unicode tags like $é$...$é$)
  defp do_scan(<<"$", rest::binary>>, code_acc, segs) do
    if Regex.match?(~r/\A[^\s'"();,]*\$/u, rest) do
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
  defp drop_until_newline(<<"\r", rest::binary>>), do: rest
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

  defp check_and_strip_single_statement(segments) do
    # Only a single trailing semicolon (with optional trailing whitespace/comments) is allowed.
    trimmed_rev =
      segments
      |> Enum.reverse()
      |> drop_trailing_blank_code()

    stripped_rev =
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
      Enum.any?(stripped_rev, fn
        {:code, txt} -> String.contains?(txt, ";")
        _ -> false
      end)

    if has_semicolon? do
      {:error, {:denied, "multi-statement SQL (semicolons) is not permitted"}}
    else
      {:ok, Enum.reverse(stripped_rev)}
    end
  end

  defp drop_trailing_blank_code([{:code, txt} | rest]) do
    if String.trim(txt) == "", do: drop_trailing_blank_code(rest), else: [{:code, txt} | rest]
  end

  defp drop_trailing_blank_code(other), do: other

  defp reconstruct_sql(segments) do
    segments
    |> Enum.map_join("", fn
      {:code, txt} -> txt
      {:string, str} -> "'" <> String.replace(str, "'", "''") <> "'"
      {:ident, ident} -> "\"" <> String.replace(ident, "\"", "\"\"") <> "\""
    end)
    |> String.trim()
  end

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
    all_symbols = words ++ ident_words

    cond do
      is_nil(first_kw) ->
        {:error, {:denied, "empty SQL statement"}}

      first_kw not in @allowed_first_keywords ->
        {:error,
         {:denied,
          "only read-only queries (#{Enum.join(@allowed_first_keywords, ", ")}) are allowed; got #{first_kw}"}}

      blocked = Enum.find(words, &MapSet.member?(@blocked_keywords, &1)) ->
        {:error, {:denied, "SQL keyword '#{blocked}' is forbidden in read-only duckdb.query"}}

      blocked_fn = Enum.find(all_symbols, &blocked_function_name?/1) ->
        {:error, {:denied, "DuckDB function '#{blocked_fn}' is forbidden"}}

      true ->
        {:ok, first_kw}
    end
  end

  defp blocked_function_name?(name) do
    MapSet.member?(@blocked_functions, name) or
      Enum.any?(@blocked_function_prefixes, &String.starts_with?(name, &1))
  end

  defp validate_uris_in_segments(segments, allow_prefixes, local_opts) do
    with :ok <- reject_unsafe_quoted_identifiers(segments),
         {:ok, scan_arg_strings} <- extract_and_verify_scan_args(segments) do
      strings = for {:string, s} <- segments, do: s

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
  end

  # Prevents double-quoted DuckDB replacement scans like `SELECT * FROM "s3://other/a.parquet"`
  # or `SELECT * FROM "/etc/hosts"`.
  defp reject_unsafe_quoted_identifiers(segments) do
    Enum.reduce_while(segments, :ok, fn
      {:ident, id}, :ok ->
        cond do
          String.contains?(id, ["://", "..", "\\", "\0"]) or
              String.starts_with?(id, ["/", "~"]) ->
            {:halt,
             {:error,
              {:denied,
               "quoted identifier #{inspect(id)} looks like a URI or filesystem path and is forbidden"}}}

          true ->
            {:cont, :ok}
        end

      _other, :ok ->
        {:cont, :ok}
    end)
  end

  # Verifies every call to a file-scan table function (unquoted or double-quoted)
  # uses ONLY static single-quoted string literal(s) as its path argument (no concat,
  # ||, named params, nested parens, or dynamic expressions), and collects all path
  # strings passed to file-scan functions or FROM/JOIN shorthands (including comma-joins).
  defp extract_and_verify_scan_args(segments) do
    do_scan_args(segments, :idle, [])
  end

  defp do_scan_args([], :idle, acc), do: {:ok, acc}
  defp do_scan_args([], :after_from, acc), do: {:ok, acc}

  defp do_scan_args([], _mode, _acc) do
    {:error, {:denied, "file-scan function must receive a static string literal path"}}
  end

  # Check quoted file-scan function name: "read_csv"(...) (even immediately after FROM/JOIN)
  defp do_scan_args([{:ident, fn_name}, {:code, code_txt} | rest], mode, acc)
       when mode in [:idle, :after_from, :expect_from_string] do
    if MapSet.member?(@file_scan_functions, String.downcase(fn_name)) and
         Regex.match?(~r/\A\s*\(/, code_txt) do
      after_paren = Regex.replace(~r/\A\s*\(\s*/, code_txt, "")
      consume_scan_fn_first_arg(after_paren, rest, acc)
    else
      if mode == :expect_from_string and not Regex.match?(@view_name_regex, fn_name) do
        {:error,
         {:denied,
          "quoted identifier #{inspect(fn_name)} is not allowed in table-scan position; use an allowlisted s3:// URI"}}
      else
        next_mode = if mode == :expect_from_string, do: :after_from, else: mode
        do_scan_args([{:code, code_txt} | rest], next_mode, acc)
      end
    end
  end

  defp do_scan_args([{:code, code_txt} | rest], mode, acc) when mode in [:idle, :after_from] do
    # Scan for any file-scan function invocation in this code segment
    case find_file_scan_call(code_txt) do
      {:found, after_open_paren} ->
        consume_scan_fn_first_arg(after_open_paren, rest, acc)

      :none ->
        next_mode = next_clause_mode(code_txt, mode)
        do_scan_args(rest, next_mode, acc)
    end
  end

  defp do_scan_args([{:string, str} | rest], :expect_from_string, acc) do
    do_scan_args(rest, :after_from, [str | acc])
  end

  # In table/scan position (FROM/JOIN/DESCRIBE/SUMMARIZE/SHOW/comma-join), only safe
  # identifier names (matching @view_name_regex) are permitted as double-quoted identifiers
  # so quoted relative filenames like `"secret.csv"` cannot trigger replacement scans.
  defp do_scan_args([{:ident, id} | rest], :expect_from_string, acc) do
    if Regex.match?(@view_name_regex, id) do
      do_scan_args(rest, :after_from, acc)
    else
      {:error,
       {:denied,
        "quoted identifier #{inspect(id)} is not allowed in table-scan position; use an allowlisted s3:// URI"}}
    end
  end

  defp do_scan_args([other | rest], :expect_from_string, acc) do
    do_scan_args([other | rest], :after_from, acc)
  end

  defp do_scan_args([_other | rest], mode, acc) do
    do_scan_args(rest, mode, acc)
  end

  # Determines clause state after a `:code` segment using top-level (non-parenthesized)
  # keywords in order so `SELECT * FROM tbl, '...'` and `SELECT * FROM'/path'` both enter
  # `:expect_from_string` reliably, while `ORDER BY col DESC` stays `:idle`.
  defp next_clause_mode(code_txt, current_mode) do
    top_level = strip_balanced_parens(code_txt)

    cond do
      Regex.match?(~r/\A\s*(?:describe|desc|summarize|show)\s*\z/i, top_level) ->
        :expect_from_string

      Regex.match?(~r/(?:\bfrom|\bjoin)\s*\z/i, top_level) ->
        :expect_from_string

      true ->
        clause_mode =
          ~r/\b(from|join|where|group|order|having|limit|union|intersect|except|select)\b/i
          |> Regex.scan(top_level)
          |> Enum.reduce(current_mode, fn [_, kw], _acc ->
            if String.downcase(kw) in ~w(from join) do
              :after_from
            else
              :idle
            end
          end)

        if clause_mode == :after_from and Regex.match?(~r/,\s*\z/, top_level) do
          :expect_from_string
        else
          clause_mode
        end
    end
  end

  defp strip_balanced_parens(str) do
    do_strip_parens(str, 0, [])
  end

  defp do_strip_parens(<<>>, _depth, acc), do: IO.iodata_to_binary(Enum.reverse(acc))

  defp do_strip_parens(<<"(", rest::binary>>, depth, acc),
    do: do_strip_parens(rest, depth + 1, [" " | acc])

  defp do_strip_parens(<<")", rest::binary>>, depth, acc) when depth > 0,
    do: do_strip_parens(rest, depth - 1, [" " | acc])

  defp do_strip_parens(<<")", rest::binary>>, 0, acc), do: do_strip_parens(rest, 0, [")" | acc])
  defp do_strip_parens(<<ch, rest::binary>>, 0, acc), do: do_strip_parens(rest, 0, [<<ch>> | acc])
  defp do_strip_parens(<<_ch, rest::binary>>, depth, acc), do: do_strip_parens(rest, depth, acc)

  defp find_file_scan_call(code_txt) do
    case Regex.run(~r/\b([a-zA-Z_][a-zA-Z0-9_]*)\s*\(/, code_txt, return: :index) do
      [{full_start, full_len}, {name_start, name_len}] ->
        fn_name = binary_part(code_txt, name_start, name_len) |> String.downcase()

        tail =
          binary_part(
            code_txt,
            full_start + full_len,
            byte_size(code_txt) - (full_start + full_len)
          )

        if MapSet.member?(@file_scan_functions, fn_name) do
          {:found, tail}
        else
          find_file_scan_call(tail)
        end

      _ ->
        :none
    end
  end

  # Immediately after `read_parquet(`: allow ONLY `'literal'` or `['lit1', 'lit2']`
  # followed by `,` or `)` (rejecting `||`, `concat(...)`, `((...))`, `filename := ...`, etc.).
  defp consume_scan_fn_first_arg(after_paren, rest, acc) do
    trimmed = String.trim_leading(after_paren)

    cond do
      trimmed == "" ->
        case rest do
          [{:string, str}, {:code, next_code} | tail] ->
            if Regex.match?(~r/\A\s*(?:,|\))/, next_code) do
              do_scan_args([{:code, next_code} | tail], :after_from, [str | acc])
            else
              {:error,
               {:denied, "dynamic expressions inside file-scan function arguments are forbidden"}}
            end

          _ ->
            {:error,
             {:denied, "file-scan function must receive a static string literal or literal list"}}
        end

      String.starts_with?(trimmed, "[") and String.trim(String.trim_leading(trimmed, "[")) == "" ->
        consume_scan_string_list(rest, acc)

      true ->
        {:error,
         {:denied,
          "dynamic expressions or named path parameters inside file-scan functions are forbidden"}}
    end
  end

  defp consume_scan_string_list([{:string, str}, {:code, code_txt} | rest], acc) do
    trimmed = String.trim_leading(code_txt)

    cond do
      String.starts_with?(trimmed, ",") and String.trim(String.trim_leading(trimmed, ",")) == "" ->
        consume_scan_string_list(rest, [str | acc])

      String.starts_with?(trimmed, "]") ->
        after_bracket = String.trim_leading(String.trim_leading(trimmed, "]"))

        if Regex.match?(~r/\A(?:,|\))/, after_bracket) do
          do_scan_args([{:code, after_bracket} | rest], :after_from, [str | acc])
        else
          {:error, {:denied, "dynamic expressions after file-scan literal list are forbidden"}}
        end

      true ->
        {:error, {:denied, "file-scan list argument may only contain static string literals"}}
    end
  end

  defp consume_scan_string_list(_other, _acc) do
    {:error, {:denied, "file-scan list argument may only contain static string literals"}}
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

  defp validate_allow_prefixes(grant, _local_opts) do
    prefixes =
      grant
      |> Map.get("allow_prefixes", [])
      |> List.wrap()
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    bad = Enum.find(prefixes, fn p -> match?({:error, _}, parse_s3_uri(p)) end)

    if bad != nil do
      {:error, {:denied, "invalid s3 allow_prefix: #{inspect(bad)}"}}
    else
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

  defp maybe_resolve_s3_config(false, nil, _grant, _prefixes), do: {:ok, nil}
  defp maybe_resolve_s3_config(false, "", _grant, _prefixes), do: {:ok, nil}

  defp maybe_resolve_s3_config(false, req_region, grant, _prefixes) do
    case validate_region_against_grant(req_region, grant) do
      {:ok, _region} -> {:ok, nil}
      err -> err
    end
  end

  defp maybe_resolve_s3_config(true, req_region, grant, allow_prefixes) do
    with {:ok, region} <- validate_region_against_grant(req_region, grant) do
      if allow_prefixes == [] do
        {:error, {:denied, "duckdb.query allow_prefixes is empty"}}
      else
        case Credentials.fetch() do
          {:ok, creds} ->
            {:ok,
             %{
               region: region,
               scopes: Enum.map(allow_prefixes, &normalize_s3_scope/1),
               access_key_id: creds.access_key_id,
               secret_access_key: creds.secret_access_key,
               session_token: creds[:session_token],
               endpoint: host_s3_endpoint(),
               url_style: host_s3_url_style(),
               use_ssl: host_s3_use_ssl()
             }}

          {:error, _reason} ->
            {:error, "failed to obtain Pod IAM AWS credentials for DuckDB S3 query"}
        end
      end
    end
  end

  defp validate_region_against_grant(req_region, grant) do
    raw_allow_regions = Map.get(grant, "allow_regions")

    allow_regions =
      case raw_allow_regions do
        nil ->
          [Credentials.default_region()]

        list when is_list(list) ->
          list
          |> Enum.filter(&is_binary/1)
          |> Enum.map(&String.trim/1)
          |> Enum.reject(&(&1 == ""))

        _ ->
          []
      end

    region =
      cond do
        is_binary(req_region) and String.trim(req_region) != "" -> String.trim(req_region)
        allow_regions != [] and hd(allow_regions) != "*" -> hd(allow_regions)
        true -> Credentials.default_region()
      end

    cond do
      not is_nil(req_region) and not is_binary(req_region) ->
        {:error, {:denied, "region must be a string"}}

      not Regex.match?(@region_regex, region) ->
        {:error, {:denied, "invalid AWS region format: #{inspect(region)}"}}

      allow_regions == [] ->
        {:error, {:denied, "duckdb.query allow_regions is empty (no regions permitted)"}}

      not ("*" in allow_regions or region in allow_regions) ->
        {:error, {:denied, "AWS region #{inspect(region)} not in duckdb.query allow_regions"}}

      true ->
        {:ok, region}
    end
  end

  defp normalize_s3_scope(prefix) do
    case parse_s3_uri(prefix) do
      {:ok, {bucket, ""}} ->
        "s3://#{bucket}/"

      {:ok, {bucket, path}} ->
        if String.ends_with?(path, "/"),
          do: "s3://#{bucket}/#{path}",
          else: "s3://#{bucket}/#{path}/"

      _ ->
        prefix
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
      "SELECT * FROM (\n#{clean_sql}\n) AS _ox_q LIMIT #{max_rows + 1}"
    else
      clean_sql
    end
  end

  # -- Pod-wide DuckDB concurrency cap --

  defp with_concurrency_slot(fun) do
    counter = concurrency_counter()
    limit = Application.get_env(:ox_runtime, :duckdb_max_concurrent, @default_max_concurrent)
    current = :atomics.add_get(counter, 1, 1)

    if current > limit do
      :atomics.sub(counter, 1, 1)

      {:error,
       %{
         "status" => "error",
         "reason" => "duckdb concurrency limit reached (#{limit} active queries); retry shortly"
       }}
    else
      try do
        fun.()
      after
        :atomics.sub(counter, 1, 1)
      end
    end
  end

  defp concurrency_counter do
    key = {__MODULE__, :concurrency_counter}

    case :persistent_term.get(key, nil) do
      nil ->
        ref = :atomics.new(1, signed: true)
        :persistent_term.put(key, ref)
        ref

      ref ->
        ref
    end
  end

  # -- Sandboxed Monitored Port Execution --

  # Runs the DuckDB OS process inside a dedicated unlinked worker process that monitors
  # the caller Task. Even if the caller is terminated with `:kill` (e.g. `/steer`, `stop`,
  # `hibernate`), the worker receives `:DOWN`, immediately SIGKILLs the DuckDB OS PID,
  # closes the Port, and removes `tmp_dir` (including `boot.sql` with STS credentials).
  defp run_sandboxed_duckdb(bin, exec_sql, cfg) do
    caller = self()
    req_ref = make_ref()

    # Acquire & release the pod-wide concurrency slot inside the unlinked worker so
    # abrupt caller `:kill`/`:shutdown` (from `/steer`, `pause`, `stop`) can NEVER leak slots.
    worker =
      spawn(fn ->
        caller_mon = Process.monitor(caller)

        result =
          receive do
            {:DOWN, ^caller_mon, :process, ^caller, _reason} ->
              {:error, %{"status" => "cancelled", "reason" => "caller terminated"}}
          after
            0 ->
              with_concurrency_slot(fn ->
                execute_in_worker(bin, exec_sql, cfg, caller, caller_mon)
              end)
          end

        Process.demonitor(caller_mon, [:flush])
        send(caller, {req_ref, result})
      end)

    worker_mon = Process.monitor(worker)

    receive do
      {^req_ref, result} ->
        Process.demonitor(worker_mon, [:flush])
        result

      {:DOWN, ^worker_mon, :process, ^worker, reason} ->
        {:error, %{"status" => "error", "reason" => "duckdb worker crashed: #{inspect(reason)}"}}
    end
  end

  defp execute_in_worker(bin, exec_sql, cfg, caller, caller_mon) do
    start_ms = System.monotonic_time(:millisecond)
    nonce = :crypto.strong_rand_bytes(12) |> Base.url_encode64(padding: false)
    tmp_dir = Path.join(System.tmp_dir!(), "ox_duckdb_#{nonce}")
    spill_dir = Path.join(tmp_dir, "spill")
    boot_path = Path.join(tmp_dir, "boot.sql")

    try do
      File.mkdir_p!(tmp_dir)
      _ = File.chmod(tmp_dir, 0o700)
      File.mkdir_p!(spill_dir)
      _ = File.chmod(spill_dir, 0o700)

      boot_sql = build_bootstrap_sql(spill_dir, cfg)
      write_private_file!(boot_path, boot_sql)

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

      # Allow generous raw JSON framing headroom so wide result sets reach cap_rows_by_bytes
      raw_byte_cap = max(cfg.max_result_bytes * 4, cfg.max_result_bytes + 262_144)

      case collect_port_output(
             port,
             os_pid,
             caller,
             caller_mon,
             [],
             0,
             raw_byte_cap,
             cfg.max_timeout_ms
           ) do
        {:ok, 0, raw_out} ->
          elapsed_ms = System.monotonic_time(:millisecond) - start_ms

          parse_duckdb_json(
            raw_out,
            cfg.max_rows,
            cfg.max_result_bytes,
            elapsed_ms,
            cfg.s3_config
          )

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

        {:error, :caller_down} ->
          {:error, %{"status" => "cancelled", "reason" => "caller terminated"}}
      end
    after
      _ = File.rm_rf(tmp_dir)
    end
  end

  defp write_private_file!(path, content) do
    File.write!(path, content)
    _ = File.chmod(path, 0o600)
    :ok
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
        lines ++ ["LOAD httpfs;" | build_s3_secret_sqls(cfg.s3_config)]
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
        [
          "SET disabled_filesystems = 'LocalFileSystem,HTTPFileSystem,HuggingFaceFileSystem';",
          "SET lock_configuration = true;"
        ]
      else
        [
          "SET disabled_filesystems = 'HTTPFileSystem,HuggingFaceFileSystem';",
          "SET lock_configuration = true;"
        ]
      end

    (lines ++ view_lines ++ lock_lines ++ [".output stdout", ".mode json"])
    |> Enum.join("\n")
    |> Kernel.<>("\n")
  end

  defp build_s3_secret_sqls(s3) do
    s3.scopes
    |> Enum.with_index()
    |> Enum.map(fn {scope, idx} ->
      parts = [
        "TYPE S3",
        "SCOPE '#{escape_sql_str(scope)}'",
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

      "CREATE TEMPORARY SECRET _ox_s3_#{idx} (#{Enum.join(parts, ", ")});"
    end)
  end

  defp collect_port_output(port, os_pid, caller, caller_mon, chunks, total_bytes, cap, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_collect(port, os_pid, caller, caller_mon, chunks, total_bytes, cap, deadline)
  end

  defp do_collect(port, os_pid, caller, caller_mon, chunks, total_bytes, cap, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      kill_port_process(port, os_pid)
      {:error, :timeout}
    else
      receive do
        {:DOWN, ^caller_mon, :process, ^caller, _reason} ->
          kill_port_process(port, os_pid)
          {:error, :caller_down}

        {^port, {:data, chunk}} ->
          next_total = total_bytes + byte_size(chunk)

          if next_total > cap do
            kill_port_process(port, os_pid)
            {:error, :output_too_large}
          else
            do_collect(
              port,
              os_pid,
              caller,
              caller_mon,
              [chunk | chunks],
              next_total,
              cap,
              deadline
            )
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
    # SIGKILL BEFORE Port.close to prevent PID reuse windows.
    if is_integer(os_pid) and os_pid > 0 do
      pid_str = Integer.to_string(os_pid)

      case System.find_executable("kill") do
        bin when is_binary(bin) ->
          _ = System.cmd(bin, ["-9", pid_str], stderr_to_stdout: true)

        nil ->
          _ =
            System.cmd("/bin/sh", ["-c", "kill -9 \"$1\"", "--", pid_str], stderr_to_stdout: true)
      end
    end

    if Port.info(port) != nil do
      Port.close(port)
    end

    :ok
  catch
    _, _ -> :ok
  end

  defp parse_duckdb_json(raw_out, max_rows, max_result_bytes, elapsed_ms, s3_config) do
    trimmed = String.trim(raw_out)

    if trimmed == "" do
      {:ok,
       %{
         "status" => "ok",
         "rows" => [],
         "row_count" => 0,
         "truncated" => false,
         "duration_ms" => elapsed_ms
       }}
    else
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

        {:ok, _non_list} ->
          {:error,
           %{
             "status" => "error",
             "reason" => "unexpected non-list JSON output from duckdb"
           }}

        {:error, _reason} ->
          safe_preview = sanitize_error_output(trimmed, s3_config) |> String.slice(0, 500)

          {:error,
           %{
             "status" => "error",
             "reason" => "failed to parse duckdb JSON output: #{safe_preview}"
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
