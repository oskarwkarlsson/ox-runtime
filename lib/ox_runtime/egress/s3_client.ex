defmodule OxRuntime.Egress.S3Client do
  @moduledoc """
  Ergonomic, prefix-scoped Amazon S3 egress client backed by the pod's IAM role
  (`OxRuntime.Aws.Credentials` + `OxRuntime.Aws.SigV4`).

  Supports:
  - `s3.list` — `ListObjectsV2` parsed into clean JSON (`prefixes`, `objects`,
    pagination token) for browsing folders and Hive partitions (`year=.../month=...`),
    post-filtered against `allow_prefixes` so prefixes without trailing slashes
    never leak sibling keys.
  - `s3.head` — `HeadObject` returning size, content type, ETag, and last-modified.
  - `s3.get`  — bounded `GetObject` for UTF-8 text/JSON/YAML/CSV files (tolerating
    partial UTF-8 boundaries on range reads and rejecting binary/compressed blobs
    like `.parquet` with a hint to use `duckdb_query`).
  - `s3.put`  — opt-in, approval-gateable `PutObject` strictly scoped to
    `allow_write_prefixes` (read-only by default when `allow_write_prefixes` is empty).

  Effective permissions are strictly:

      Pod IAM Role  ∩  AgentSpec.capabilities["s3"]

  WASM guests never see AWS credentials or raw S3 XML error plumbing.
  """

  alias OxRuntime.Aws.{Credentials, SigV4}
  alias OxRuntime.Egress.{DuckDB, HttpClient}

  @default_max_keys 200
  @default_max_get_bytes 524_288
  @default_max_put_bytes 1_048_576
  @default_timeout_ms 15_000
  @list_xml_max_bytes 4 * 1024 * 1024
  @region_regex ~r/\A[a-z]{2}(?:-[a-z]+)+-\d+\z/

  @spec execute(String.t(), map(), map()) :: {:ok, map()} | {:error, map()}
  def execute("s3.list", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, prefix}} <- resolve_s3_target(input, :prefix),
         full_uri <- format_s3_uri(bucket, prefix),
         {:ok, allow_prefixes} <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds(),
         {:ok, uri, req_opts} <-
           build_list_uri(bucket, prefix, input, grant, region),
         {:ok, resp} <-
           signed_request(
             "GET",
             uri,
             [],
             "",
             region,
             creds,
             resolve_timeout(grant),
             @list_xml_max_bytes,
             req_opts
           ) do
      delimiter = resolve_delimiter(input)
      handle_list_response(resp, bucket, prefix, delimiter, allow_prefixes)
    else
      err -> normalize_error(err)
    end
  end

  def execute("s3.head", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         {:ok, _prefixes} <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds(),
         {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
         {:ok, resp} <-
           signed_request(
             "HEAD",
             uri,
             [],
             "",
             region,
             creds,
             resolve_timeout(grant),
             65_536,
             req_opts
           ) do
      handle_head_response(resp, bucket, key, full_uri)
    else
      err -> normalize_error(err)
    end
  end

  def execute("s3.get", input, grant) when is_map(input) and is_map(grant) do
    grant_max = clamp_pos_int(Map.get(grant, "max_get_bytes"), @default_max_get_bytes)
    req_max = clamp_pos_int(Map.get(input, "max_bytes"), grant_max)
    max_bytes = min(req_max, grant_max)

    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         {:ok, _prefixes} <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds(),
         {:ok, extra_headers} <- build_range_headers(input, max_bytes),
         {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
         {:ok, resp} <-
           signed_request(
             "GET",
             uri,
             extra_headers,
             "",
             region,
             creds,
             resolve_timeout(grant),
             max_bytes,
             req_opts
           ) do
      handle_get_response(resp, bucket, key, full_uri)
    else
      {:error, %{"reason" => reason} = err} when is_binary(reason) ->
        if String.contains?(reason, "max_response_bytes") do
          {:error,
           %{
             "status" => "denied",
             "reason" =>
               "object exceeds max_get_bytes (#{max_bytes}); use s3_head to inspect size, pass offset+length for a partial read, or use duckdb_query for Parquet/large datasets"
           }}
        else
          {:error, err}
        end

      err ->
        normalize_error(err)
    end
  end

  def execute("s3.put", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         :ok <- check_write_prefix(full_uri, grant),
         {:ok, body, default_ct} <- normalize_put_body(Map.get(input, "body")),
         :ok <- check_put_size(body, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds(),
         content_type <- non_empty_string(Map.get(input, "content_type")) || default_ct,
         {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
         {:ok, resp} <-
           signed_request(
             "PUT",
             uri,
             [{"content-type", content_type}],
             body,
             region,
             creds,
             resolve_timeout(grant),
             65_536,
             req_opts
           ) do
      handle_put_response(resp, bucket, key, full_uri, byte_size(body), content_type)
    else
      err -> normalize_error(err)
    end
  end

  def execute(op, _input, _grant) do
    {:error, %{"status" => "denied", "reason" => "unsupported s3 operation: #{inspect(op)}"}}
  end

  defp normalize_error({:error, %{"status" => _} = err}), do: {:error, err}

  defp normalize_error({:error, {:denied, reason}}),
    do: {:error, %{"status" => "denied", "reason" => reason}}

  defp normalize_error({:error, reason}) when is_binary(reason),
    do: {:error, %{"status" => "error", "reason" => reason}}

  defp normalize_error({:error, reason}),
    do: {:error, %{"status" => "error", "reason" => inspect(reason)}}

  defp build_list_uri(bucket, prefix, input, grant, region) do
    grant_max_keys = clamp_pos_int(Map.get(grant, "max_keys"), @default_max_keys)
    req_max_keys = clamp_pos_int(Map.get(input, "max_keys"), grant_max_keys)
    effective_max_keys = min(req_max_keys, grant_max_keys)
    delimiter = resolve_delimiter(input)

    query_params =
      [{"list-type", "2"}, {"max-keys", Integer.to_string(effective_max_keys)}]
      |> maybe_append_param("prefix", if(prefix != "", do: prefix, else: nil))
      |> maybe_append_param("delimiter", delimiter)
      |> maybe_append_param(
        "continuation-token",
        non_empty_string(Map.get(input, "continuation_token"))
      )

    # AWS SigV4 requires RFC 3986 encoding (%20, not +) for query parameters.
    query = URI.encode_query(query_params, :rfc3986)
    build_s3_uri(bucket, "", query, region)
  end

  defp resolve_delimiter(input) do
    case Map.fetch(input, "delimiter") do
      {:ok, nil} -> nil
      {:ok, ""} -> nil
      {:ok, d} when is_binary(d) -> d
      _ -> "/"
    end
  end

  # -- Target & allowlist validation --

  defp resolve_s3_target(input, mode) do
    raw_uri =
      non_empty_string(Map.get(input, "uri")) ||
        if is_binary(Map.get(input, "prefix")) and
             String.starts_with?(String.downcase(String.trim(input["prefix"])), "s3://") do
          String.trim(input["prefix"])
        else
          nil
        end

    parsed =
      cond do
        is_binary(raw_uri) ->
          DuckDB.parse_s3_uri(raw_uri)

        is_binary(Map.get(input, "bucket")) and String.trim(input["bucket"]) != "" ->
          bucket = String.trim(input["bucket"])
          key = Map.get(input, "key") || Map.get(input, "prefix") || ""
          key_str = if is_binary(key), do: String.trim_leading(key, "/"), else: ""
          DuckDB.parse_s3_uri("s3://#{bucket}/#{key_str}")

        true ->
          {:error, :missing_uri_or_bucket}
      end

    case parsed do
      {:ok, {bucket, raw_key}} ->
        # Normalize leading slashes consistently before allowlist & object-key checks
        key = String.trim_leading(raw_key, "/")

        if mode == :object and String.trim(key) == "" do
          {:error, {:denied, "s3 object operation requires a non-empty object key"}}
        else
          {:ok, {bucket, key}}
        end

      {:error, reason} ->
        {:error,
         {:denied, "invalid S3 target (#{inspect(reason)}); pass uri like s3://bucket/key"}}
    end
  end

  defp check_read_prefix(full_uri, grant) do
    prefixes = normalize_prefixes(Map.get(grant, "allow_prefixes", []))

    if DuckDB.allowed_s3_uri?(full_uri, prefixes) do
      {:ok, prefixes}
    else
      {:error, {:denied, "S3 URI #{full_uri} is not in s3 allow_prefixes"}}
    end
  end

  defp check_write_prefix(full_uri, grant) do
    prefixes = normalize_prefixes(Map.get(grant, "allow_write_prefixes", []))

    if prefixes == [] do
      {:error, {:denied, "s3.put is disabled (no allow_write_prefixes granted)"}}
    else
      if DuckDB.allowed_s3_uri?(full_uri, prefixes) do
        :ok
      else
        {:error, {:denied, "S3 URI #{full_uri} is not in s3 allow_write_prefixes"}}
      end
    end
  end

  defp resolve_region(input, grant) do
    raw_allow = Map.get(grant, "allow_regions")

    allow_regions =
      case raw_allow do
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
      non_empty_string(Map.get(input, "region")) ||
        if(allow_regions != [] and hd(allow_regions) != "*",
          do: hd(allow_regions),
          else: Credentials.default_region()
        )

    cond do
      not Regex.match?(@region_regex, region) ->
        {:error, {:denied, "invalid AWS region format: #{inspect(region)}"}}

      allow_regions == [] ->
        {:error, {:denied, "s3 allow_regions is empty (no regions permitted)"}}

      "*" in allow_regions or region in allow_regions ->
        {:ok, region}

      true ->
        {:error, {:denied, "AWS region #{inspect(region)} not in s3 allow_regions"}}
    end
  end

  defp fetch_creds do
    case Credentials.fetch() do
      {:ok, creds} -> {:ok, creds}
      {:error, _reason} -> {:error, "failed to obtain Pod IAM credentials"}
    end
  end

  defp normalize_put_body(b) when is_binary(b), do: {:ok, b, "text/plain; charset=utf-8"}

  defp normalize_put_body(b) when is_map(b) or is_list(b) do
    {:ok, Jason.encode!(b), "application/json"}
  end

  defp normalize_put_body(nil), do: {:error, {:denied, "s3.put requires 'body'"}}
  defp normalize_put_body(other), do: {:ok, to_string(other), "text/plain; charset=utf-8"}

  defp check_put_size(body, grant) do
    max_put = clamp_pos_int(Map.get(grant, "max_put_bytes"), @default_max_put_bytes)

    if byte_size(body) > max_put do
      {:error,
       {:denied, "s3.put body (#{byte_size(body)} bytes) exceeds max_put_bytes (#{max_put})"}}
    else
      :ok
    end
  end

  defp build_range_headers(input, max_bytes) do
    offset = Map.get(input, "offset")
    length = Map.get(input, "length")

    cond do
      is_nil(offset) and is_nil(length) ->
        {:ok, []}

      is_integer(offset) and offset >= 0 ->
        len =
          case length do
            n when is_integer(n) and n > 0 -> min(n, max_bytes)
            _ -> max_bytes
          end

        {:ok, [{"range", "bytes=#{offset}-#{offset + len - 1}"}]}

      is_integer(length) and length > 0 ->
        len = min(length, max_bytes)
        {:ok, [{"range", "bytes=0-#{len - 1}"}]}

      true ->
        {:error, {:denied, "offset must be a non-negative integer and length a positive integer"}}
    end
  end

  # -- S3 URI & HTTP execution --

  defp build_s3_uri(bucket, key, query, region) do
    encoded_key = encode_key_path(key)

    endpoint_override =
      Application.get_env(:ox_runtime, :s3_endpoint_override) ||
        Application.get_env(:ox_runtime, :aws_endpoint_override) ||
        non_empty_string(System.get_env("OX_RUNTIME_S3_ENDPOINT"))

    if is_binary(endpoint_override) and endpoint_override != "" do
      base = URI.parse(endpoint_override)
      path = if encoded_key == "", do: "/#{bucket}", else: "/#{bucket}/#{encoded_key}"
      {:ok, %{base | path: path, query: query}, []}
    else
      # Use virtual-hosted style unless bucket contains dots (which breaks *.s3.<region> TLS wildcard)
      {host, path} =
        if String.contains?(bucket, ".") do
          h = "s3.#{region}.amazonaws.com"
          p = if encoded_key == "", do: "/#{bucket}", else: "/#{bucket}/#{encoded_key}"
          {h, p}
        else
          h = "#{bucket}.s3.#{region}.amazonaws.com"
          p = if encoded_key == "", do: "/", else: "/#{encoded_key}"
          {h, p}
        end

      uri = %URI{scheme: "https", host: host, port: 443, path: path, query: query}

      case HttpClient.resolve_and_check_ssrf(host) do
        {:ok, ip} -> {:ok, uri, [connect_ip: ip, sni_host: host]}
        :ok -> {:ok, uri, []}
        {:error, reason} -> {:error, {:denied, reason}}
      end
    end
  end

  defp signed_request(method, uri, headers, body, region, creds, timeout_ms, max_bytes, req_opts) do
    signed = SigV4.sign(method, uri, headers, body, "s3", region, creds)
    header_map = Map.new(signed)
    HttpClient.perform_request(method, uri, header_map, body, timeout_ms, max_bytes, req_opts)
  end

  # -- Response handlers --

  defp handle_list_response(
         %{"http_status" => status, "body" => body},
         bucket,
         prefix,
         delimiter,
         allow_prefixes
       )
       when status in 200..299 do
    case parse_list_v2_xml(body, bucket) do
      {:ok, parsed} ->
        # Post-filter against allow_prefixes so a prefix lacking a trailing '/'
        # (e.g. s3://bucket/warehouse) can never leak sibling keys (warehouse-secrets/).
        safe_prefixes =
          Enum.filter(parsed.prefixes, &DuckDB.allowed_s3_uri?(&1, allow_prefixes))

        safe_objects =
          Enum.filter(parsed.objects, &DuckDB.allowed_s3_uri?(&1["uri"], allow_prefixes))

        {:ok,
         %{
           "status" => "ok",
           "bucket" => bucket,
           "prefix" => prefix,
           "delimiter" => delimiter,
           "prefixes" => safe_prefixes,
           "objects" => safe_objects,
           "key_count" => length(safe_objects) + length(safe_prefixes),
           "is_truncated" => parsed.is_truncated,
           "next_continuation_token" => parsed.next_continuation_token
         }}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => reason}}
    end
  end

  defp handle_list_response(
         %{"http_status" => status, "body" => body},
         _bucket,
         _prefix,
         _delim,
         _ap
       ) do
    {:error, s3_http_error(status, body)}
  end

  defp handle_head_response(%{"http_status" => status, "headers" => headers}, bucket, key, uri)
       when status in 200..299 do
    size =
      case Map.get(headers, "content-length") do
        s when is_binary(s) ->
          case Integer.parse(String.trim(s)) do
            {n, ""} -> n
            _ -> nil
          end

        _ ->
          nil
      end

    {:ok,
     %{
       "status" => "ok",
       "uri" => uri,
       "bucket" => bucket,
       "key" => key,
       "size" => size,
       "content_type" => Map.get(headers, "content-type"),
       "etag" => strip_quotes(Map.get(headers, "etag")),
       "last_modified" => Map.get(headers, "last-modified")
     }}
  end

  defp handle_head_response(%{"http_status" => 404}, bucket, key, uri) do
    {:ok,
     %{
       "status" => "not_found",
       "uri" => uri,
       "bucket" => bucket,
       "key" => key,
       "http_status" => 404
     }}
  end

  defp handle_head_response(%{"http_status" => status, "body" => body}, _bucket, _key, _uri) do
    {:error, s3_http_error(status, body)}
  end

  defp handle_get_response(
         %{"http_status" => status, "headers" => headers, "body" => body},
         bucket,
         key,
         uri
       )
       when status in [200, 206] do
    partial? = status == 206 or is_binary(Map.get(headers, "content-range"))

    content_encoding =
      headers |> Map.get("content-encoding", "") |> to_string() |> String.downcase()

    cond do
      compressed_encoding?(content_encoding) or binary_parquet_or_compressed?(key, body) ->
        binary_object_error(uri)

      partial? ->
        case coerce_partial_utf8(body) do
          {:ok, safe_text} ->
            {:ok,
             %{
               "status" => "ok",
               "uri" => uri,
               "bucket" => bucket,
               "key" => key,
               "bytes" => byte_size(body),
               "partial" => true,
               "content_range" => Map.get(headers, "content-range"),
               "content_type" => Map.get(headers, "content-type"),
               "etag" => strip_quotes(Map.get(headers, "etag")),
               "body" => safe_text
             }}

          :error ->
            binary_object_error(uri)
        end

      String.valid?(body) ->
        {:ok,
         %{
           "status" => "ok",
           "uri" => uri,
           "bucket" => bucket,
           "key" => key,
           "bytes" => byte_size(body),
           "partial" => false,
           "content_range" => Map.get(headers, "content-range"),
           "content_type" => Map.get(headers, "content-type"),
           "etag" => strip_quotes(Map.get(headers, "etag")),
           "body" => body
         }}

      true ->
        binary_object_error(uri)
    end
  end

  defp handle_get_response(%{"http_status" => 404}, bucket, key, uri) do
    {:ok,
     %{
       "status" => "not_found",
       "uri" => uri,
       "bucket" => bucket,
       "key" => key,
       "http_status" => 404
     }}
  end

  defp handle_get_response(%{"http_status" => status, "body" => body}, _bucket, _key, _uri) do
    {:error, s3_http_error(status, body)}
  end

  defp binary_object_error(uri) do
    {:error,
     %{
       "status" => "error",
       "reason" =>
         "object #{uri} is binary or compressed (non-UTF-8); use duckdb_query to read Parquet/analytical files or s3_head to inspect metadata"
     }}
  end

  defp handle_put_response(
         %{"http_status" => status, "headers" => headers},
         bucket,
         key,
         uri,
         bytes,
         content_type
       )
       when status in 200..299 do
    {:ok,
     %{
       "status" => "ok",
       "uri" => uri,
       "bucket" => bucket,
       "key" => key,
       "bytes" => bytes,
       "content_type" => content_type,
       "etag" => strip_quotes(Map.get(headers, "etag"))
     }}
  end

  defp handle_put_response(%{"http_status" => status, "body" => body}, _bucket, _key, _uri, _, _) do
    {:error, s3_http_error(status, body)}
  end

  # -- Zero-atom, XXE-immune XML parser for S3 ListObjectsV2 & Error responses --

  @doc false
  def parse_list_v2_xml(xml, bucket) when is_binary(xml) do
    if Regex.match?(~r/<(?:[\w-]+:)?ListBucketResult\b/s, xml) and
         Regex.match?(~r/<\/(?:[\w-]+:)?ListBucketResult>/s, xml) do
      prefixes =
        Regex.scan(
          ~r/<(?:[\w-]+:)?CommonPrefixes(?:\s[^>]*)?>(.*?)<\/(?:[\w-]+:)?CommonPrefixes>/s,
          xml
        )
        |> Enum.flat_map(fn [_, block] ->
          case extract_xml_tag(block, "Prefix") do
            nil -> []
            p -> [format_s3_uri(bucket, p)]
          end
        end)

      objects =
        Regex.scan(~r/<(?:[\w-]+:)?Contents(?:\s[^>]*)?>(.*?)<\/(?:[\w-]+:)?Contents>/s, xml)
        |> Enum.flat_map(fn [_, block] ->
          case extract_xml_tag(block, "Key") do
            nil ->
              []

            key ->
              size =
                case extract_xml_tag(block, "Size") do
                  s when is_binary(s) ->
                    case Integer.parse(s) do
                      {n, ""} -> n
                      _ -> nil
                    end

                  _ ->
                    nil
                end

              [
                %{
                  "uri" => format_s3_uri(bucket, key),
                  "key" => key,
                  "size" => size,
                  "last_modified" => extract_xml_tag(block, "LastModified"),
                  "etag" => strip_quotes(extract_xml_tag(block, "ETag"))
                }
              ]
          end
        end)

      is_truncated = String.downcase(extract_xml_tag(xml, "IsTruncated") || "false") == "true"
      next_token = extract_xml_tag(xml, "NextContinuationToken")

      {:ok,
       %{
         prefixes: prefixes,
         objects: objects,
         is_truncated: is_truncated,
         next_continuation_token: next_token
       }}
    else
      {:error, "invalid or truncated S3 ListBucketResult XML response"}
    end
  end

  defp s3_http_error(status, body) when is_binary(body) do
    code = extract_xml_tag(body, "Code")
    msg = extract_xml_tag(body, "Message")

    reason =
      cond do
        is_binary(code) and is_binary(msg) -> "S3 #{status} (#{code}): #{msg}"
        is_binary(code) -> "S3 #{status} (#{code})"
        true -> "S3 HTTP #{status}"
      end

    %{"status" => "error", "http_status" => status, "reason" => reason}
  end

  defp s3_http_error(status, _),
    do: %{"status" => "error", "http_status" => status, "reason" => "S3 HTTP #{status}"}

  defp extract_xml_tag(xml, tag) do
    case Regex.run(~r/<(?:[\w-]+:)?#{tag}(?:\s[^>]*)?>(.*?)<\/(?:[\w-]+:)?#{tag}>/s, xml) do
      [_, raw] -> raw |> unwrap_cdata() |> unescape_xml()
      _ -> nil
    end
  end

  defp unwrap_cdata(str) do
    Regex.replace(~r/<!\[CDATA\[(.*?)\]\]>/s, str, fn _, inner -> inner end)
  end

  # Single-pass entity decoder (named + decimal + hex) to prevent double-unescaping
  defp unescape_xml(str) do
    Regex.replace(~r/&(?:lt|gt|quot|apos|amp|#\d+|#x[0-9a-fA-F]+);/, str, fn
      "&lt;" -> "<"
      "&gt;" -> ">"
      "&quot;" -> "\""
      "&apos;" -> "'"
      "&amp;" -> "&"
      "&#x" <> hex -> decode_codepoint(String.trim_trailing(hex, ";"), 16, "&#x" <> hex)
      "&#" <> dec -> decode_codepoint(String.trim_trailing(dec, ";"), 10, "&#" <> dec)
    end)
  end

  defp decode_codepoint(num_str, base, fallback) do
    case Integer.parse(num_str, base) do
      {cp, ""} when cp > 0 and cp <= 0x10FFFF and not (cp >= 0xD800 and cp <= 0xDFFF) ->
        <<cp::utf8>>

      _ ->
        fallback
    end
  end

  defp compressed_encoding?(enc) do
    enc != "" and
      Enum.any?(["gzip", "br", "zstd", "deflate", "compress"], &String.contains?(enc, &1))
  end

  defp binary_parquet_or_compressed?(key, body) do
    lower = String.downcase(key)

    String.ends_with?(lower, [
      ".parquet",
      ".gz",
      ".zst",
      ".snappy",
      ".zip",
      ".tar",
      ".orc",
      ".avro"
    ]) or
      String.contains?(body, <<0>>)
  end

  # Tolerate up to 3 leading continuation bytes and 3 trailing incomplete UTF-8 bytes
  # when a byte-range GET splits a multi-byte UTF-8 character at chunk boundaries.
  defp coerce_partial_utf8(body) do
    trimmed_lead = strip_leading_utf8_continuations(body, 3)
    trimmed = strip_trailing_incomplete_utf8(trimmed_lead, 3)
    if String.valid?(trimmed), do: {:ok, trimmed}, else: :error
  end

  defp strip_leading_utf8_continuations(<<byte, rest::binary>>, n)
       when n > 0 and byte >= 0x80 and byte <= 0xBF do
    strip_leading_utf8_continuations(rest, n - 1)
  end

  defp strip_leading_utf8_continuations(bin, _n), do: bin

  defp strip_trailing_incomplete_utf8(bin, n) when n > 0 and byte_size(bin) > 0 do
    if String.valid?(bin) do
      bin
    else
      strip_trailing_incomplete_utf8(binary_part(bin, 0, byte_size(bin) - 1), n - 1)
    end
  end

  defp strip_trailing_incomplete_utf8(bin, _n), do: bin

  defp encode_key_path(""), do: ""

  defp encode_key_path(key) do
    key
    |> String.trim_leading("/")
    |> String.split("/", trim: false)
    |> Enum.map_join("/", fn seg -> URI.encode(seg, &URI.char_unreserved?/1) end)
  end

  defp format_s3_uri(bucket, ""), do: "s3://#{bucket}/"
  defp format_s3_uri(bucket, key), do: "s3://#{bucket}/#{String.trim_leading(key, "/")}"

  defp normalize_prefixes(list) when is_list(list) do
    list
    |> Enum.filter(&is_binary/1)
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp normalize_prefixes(_), do: []

  defp resolve_timeout(grant) do
    clamp_pos_int(Map.get(grant, "max_timeout_ms"), @default_timeout_ms)
  end

  defp clamp_pos_int(n, _default) when is_integer(n) and n > 0, do: n
  defp clamp_pos_int(_, default), do: default

  defp non_empty_string(s) when is_binary(s) do
    case String.trim(s) do
      "" -> nil
      val -> val
    end
  end

  defp non_empty_string(_), do: nil

  defp maybe_append_param(params, _k, nil), do: params
  defp maybe_append_param(params, k, v), do: params ++ [{k, v}]

  defp strip_quotes(s) when is_binary(s), do: String.trim(s, "\"")
  defp strip_quotes(other), do: other
end
