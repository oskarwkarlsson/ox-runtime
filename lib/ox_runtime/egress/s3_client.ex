defmodule OxRuntime.Egress.S3Client do
  @moduledoc """
  Ergonomic, prefix-scoped Amazon S3 egress client backed by the pod's IAM role
  (`OxRuntime.Aws.Credentials` + `OxRuntime.Aws.SigV4`).

  Supports:
  - `s3.list` — `ListObjectsV2` parsed into clean JSON (`prefixes`, `objects`,
    pagination token) for browsing folders and Hive partitions (`year=.../month=...`).
  - `s3.head` — `HeadObject` returning size, content type, ETag, and last-modified.
  - `s3.get`  — bounded `GetObject` for UTF-8 text/JSON/YAML/CSV files (rejecting
    binary blobs like `.parquet` with a hint to use `duckdb_query`).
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

  @spec execute(String.t(), map(), map()) :: {:ok, map()} | {:error, map()}
  def execute("s3.list", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, prefix}} <- resolve_s3_target(input, :prefix),
         full_uri <- format_s3_uri(bucket, prefix),
         :ok <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds() do
      max_keys =
        clamp_pos_int(
          Map.get(input, "max_keys"),
          clamp_pos_int(Map.get(grant, "max_keys"), @default_max_keys)
        )

      grant_max_keys = clamp_pos_int(Map.get(grant, "max_keys"), @default_max_keys)
      effective_max_keys = min(max_keys, grant_max_keys)

      delimiter =
        case Map.fetch(input, "delimiter") do
          {:ok, nil} -> nil
          {:ok, ""} -> nil
          {:ok, d} when is_binary(d) -> d
          _ -> "/"
        end

      query_params =
        [{"list-type", "2"}, {"max-keys", Integer.to_string(effective_max_keys)}]
        |> maybe_append_param("prefix", if(prefix != "", do: prefix, else: nil))
        |> maybe_append_param("delimiter", delimiter)
        |> maybe_append_param(
          "continuation-token",
          non_empty_string(Map.get(input, "continuation_token"))
        )

      query = URI.encode_query(query_params)
      timeout_ms = resolve_timeout(grant)

      with {:ok, uri, req_opts} <- build_s3_uri(bucket, "", query, region),
           {:ok, resp} <-
             signed_request(
               "GET",
               uri,
               [],
               "",
               region,
               creds,
               timeout_ms,
               @list_xml_max_bytes,
               req_opts
             ) do
        handle_list_response(resp, bucket, prefix, delimiter)
      end
    else
      {:error, {:denied, reason}} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "error", "reason" => reason}}
    end
  end

  def execute("s3.head", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         :ok <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds() do
      timeout_ms = resolve_timeout(grant)

      with {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
           {:ok, resp} <-
             signed_request("HEAD", uri, [], "", region, creds, timeout_ms, 65_536, req_opts) do
        handle_head_response(resp, bucket, key, full_uri)
      end
    else
      {:error, {:denied, reason}} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "error", "reason" => reason}}
    end
  end

  def execute("s3.get", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         :ok <- check_read_prefix(full_uri, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds() do
      grant_max = clamp_pos_int(Map.get(grant, "max_get_bytes"), @default_max_get_bytes)
      req_max = clamp_pos_int(Map.get(input, "max_bytes"), grant_max)
      max_bytes = min(req_max, grant_max)
      timeout_ms = resolve_timeout(grant)

      with {:ok, extra_headers} <- build_range_headers(input, max_bytes),
           {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
           {:ok, resp} <-
             signed_request(
               "GET",
               uri,
               extra_headers,
               "",
               region,
               creds,
               timeout_ms,
               max_bytes,
               req_opts
             ) do
        handle_get_response(resp, bucket, key, full_uri)
      else
        {:error, %{"status" => "denied", "reason" => reason}} ->
          if String.contains?(reason, "max_response_bytes") do
            {:error,
             %{
               "status" => "denied",
               "reason" =>
                 "object exceeds max_get_bytes (#{max_bytes}); use s3_head to inspect size, pass offset+length for a partial read, or use duckdb_query for Parquet/large datasets"
             }}
          else
            {:error, %{"status" => "denied", "reason" => reason}}
          end

        {:error, {:denied, reason}} ->
          {:error, %{"status" => "denied", "reason" => reason}}

        {:error, %{} = err} ->
          {:error, err}
      end
    else
      {:error, {:denied, reason}} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "error", "reason" => reason}}
    end
  end

  def execute("s3.put", input, grant) when is_map(input) and is_map(grant) do
    with {:ok, {bucket, key}} <- resolve_s3_target(input, :object),
         full_uri <- format_s3_uri(bucket, key),
         :ok <- check_write_prefix(full_uri, grant),
         {:ok, body, default_ct} <- normalize_put_body(Map.get(input, "body")),
         :ok <- check_put_size(body, grant),
         {:ok, region} <- resolve_region(input, grant),
         {:ok, creds} <- fetch_creds() do
      content_type = non_empty_string(Map.get(input, "content_type")) || default_ct
      timeout_ms = resolve_timeout(grant)

      with {:ok, uri, req_opts} <- build_s3_uri(bucket, key, nil, region),
           {:ok, resp} <-
             signed_request(
               "PUT",
               uri,
               [{"content-type", content_type}],
               body,
               region,
               creds,
               timeout_ms,
               65_536,
               req_opts
             ) do
        handle_put_response(resp, bucket, key, full_uri, byte_size(body), content_type)
      end
    else
      {:error, {:denied, reason}} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "error", "reason" => reason}}
    end
  end

  def execute(op, _input, _grant) do
    {:error, %{"status" => "denied", "reason" => "unsupported s3 operation: #{inspect(op)}"}}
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
      {:ok, {bucket, key}} ->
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
      :ok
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
    allow_regions =
      grant
      |> Map.get("allow_regions", [])
      |> List.wrap()
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    region =
      non_empty_string(Map.get(input, "region")) ||
        List.first(allow_regions) ||
        Credentials.default_region()

    if allow_regions == [] or "*" in allow_regions or region in allow_regions do
      {:ok, region}
    else
      {:error, {:denied, "AWS region #{inspect(region)} not in s3 allow_regions"}}
    end
  end

  defp fetch_creds do
    case Credentials.fetch() do
      {:ok, creds} -> {:ok, creds}
      {:error, reason} -> {:error, "failed to obtain Pod IAM credentials: #{inspect(reason)}"}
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

  defp handle_list_response(%{"http_status" => status, "body" => body}, bucket, prefix, delimiter)
       when status in 200..299 do
    parsed = parse_list_v2_xml(body, bucket)

    {:ok,
     %{
       "status" => "ok",
       "bucket" => bucket,
       "prefix" => prefix,
       "delimiter" => delimiter,
       "prefixes" => parsed.prefixes,
       "objects" => parsed.objects,
       "key_count" => length(parsed.objects) + length(parsed.prefixes),
       "is_truncated" => parsed.is_truncated,
       "next_continuation_token" => parsed.next_continuation_token
     }}
  end

  defp handle_list_response(%{"http_status" => status, "body" => body}, _bucket, _prefix, _delim) do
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
    if String.valid?(body) and not binary_parquet_or_compressed?(key, body) do
      {:ok,
       %{
         "status" => "ok",
         "uri" => uri,
         "bucket" => bucket,
         "key" => key,
         "bytes" => byte_size(body),
         "partial" => status == 206 or is_binary(Map.get(headers, "content-range")),
         "content_range" => Map.get(headers, "content-range"),
         "content_type" => Map.get(headers, "content-type"),
         "etag" => strip_quotes(Map.get(headers, "etag")),
         "body" => body
       }}
    else
      {:error,
       %{
         "status" => "error",
         "reason" =>
           "object #{uri} is binary or compressed (non-UTF-8); use duckdb_query to read Parquet/analytical files or s3_head to inspect metadata"
       }}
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
    prefixes =
      Regex.scan(~r/<CommonPrefixes>(.*?)<\/CommonPrefixes>/s, xml)
      |> Enum.flat_map(fn [_, block] ->
        case extract_xml_tag(block, "Prefix") do
          nil -> []
          p -> [format_s3_uri(bucket, p)]
        end
      end)

    objects =
      Regex.scan(~r/<Contents>(.*?)<\/Contents>/s, xml)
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

    %{
      prefixes: prefixes,
      objects: objects,
      is_truncated: is_truncated,
      next_continuation_token: next_token
    }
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
    case Regex.run(~r/<#{tag}>(.*?)<\/#{tag}>/s, xml) do
      [_, raw] -> unescape_xml(raw)
      _ -> nil
    end
  end

  defp unescape_xml(str) do
    str
    |> String.replace("&lt;", "<")
    |> String.replace("&gt;", ">")
    |> String.replace("&quot;", "\"")
    |> String.replace("&apos;", "'")
    |> String.replace("&amp;", "&")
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
      match?(<<"PAR1", _::binary>>, body) or
      String.contains?(body, <<0>>)
  end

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
