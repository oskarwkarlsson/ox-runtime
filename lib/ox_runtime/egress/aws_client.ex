defmodule OxRuntime.Egress.AwsClient do
  @moduledoc """
  Manifest-scoped AWS SigV4 egress client backed by the pod's IAM role.

  Effective permissions are strictly the intersection:

      Pod IAM Role  ∩  AgentSpec.capabilities["aws.request"]

  WASM guests never receive AWS keys, session tokens, or Authorization headers.
  """

  alias OxRuntime.Aws.{Credentials, SigV4}
  alias OxRuntime.Egress.HttpClient

  @default_methods ["GET", "HEAD"]
  @default_max_bytes 1_048_576
  @default_timeout_ms 10_000
  @blocked_guest_headers ~w(connection content-length transfer-encoding proxy-authorization)
  @region_regex ~r/\A[a-z]{2}(?:-[a-z]+)+-\d+\z/
  @host_regex ~r/\A[a-zA-Z0-9.-]+\z/

  @spec execute(map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(input, grant) when is_map(input) and is_map(grant) do
    service = input |> Map.get("service", "") |> to_string() |> String.downcase()
    region = Map.get(input, "region") || Credentials.default_region()
    method = input |> Map.get("method", "GET") |> to_string() |> String.upcase()
    raw_path = Map.get(input, "path", "/")
    query = encode_query(Map.get(input, "query"))
    headers = Map.get(input, "headers", %{})
    body = normalize_body(Map.get(input, "body"))
    host_override = Map.get(input, "host")
    max_bytes = positive_int(Map.get(grant, "max_response_bytes"), @default_max_bytes)
    timeout_ms = positive_int(Map.get(grant, "max_timeout_ms"), @default_timeout_ms)

    sanitized_headers = sanitize_guest_headers(headers)

    with :ok <- check_service(service, grant),
         :ok <- check_region(region, grant),
         :ok <- check_method(method, grant),
         {:ok, path} <- HttpClient.validate_path(raw_path),
         :ok <- check_path_prefix(path, grant),
         :ok <- check_target(sanitized_headers, grant),
         :ok <- check_action(query, body, sanitized_headers, grant),
         {:ok, uri, req_opts} <- build_uri(service, region, host_override, path, query, grant),
         {:ok, creds} <- fetch_creds() do
      signed_headers = SigV4.sign(method, uri, sanitized_headers, body, service, region, creds)
      header_map = Map.new(signed_headers)

      HttpClient.perform_request(
        method,
        uri,
        header_map,
        body,
        timeout_ms,
        max_bytes,
        req_opts
      )
    else
      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

  defp fetch_creds do
    case Credentials.fetch() do
      {:ok, creds} -> {:ok, creds}
      {:error, _reason} -> {:error, :pod_iam_credentials_unavailable}
    end
  end

  defp positive_int(n, _default) when is_integer(n) and n > 0, do: n
  defp positive_int(_, default), do: default

  defp check_service("", _grant), do: {:error, "missing aws service"}

  defp check_service(service, grant) do
    allowed = grant |> Map.get("allow_services", []) |> Enum.map(&String.downcase/1)

    if service in allowed do
      :ok
    else
      {:error, "aws service #{service} not in allow_services"}
    end
  end

  defp check_region(region, grant) do
    allowed =
      case Map.fetch(grant, "allow_regions") do
        {:ok, list} when is_list(list) -> list
        :error -> [Credentials.default_region()]
        _ -> []
      end

    cond do
      not (is_binary(region) and Regex.match?(@region_regex, region)) ->
        {:error, "invalid aws region #{inspect(region)}"}

      region in allowed ->
        :ok

      true ->
        {:error, "aws region #{region} not allowed"}
    end
  end

  defp check_method(method, grant) do
    allowed = grant |> Map.get("allow_methods", @default_methods) |> Enum.map(&String.upcase/1)

    if method in allowed do
      :ok
    else
      {:error, "aws method #{method} not allowed"}
    end
  end

  defp check_path_prefix(path, grant) do
    case Map.get(grant, "allow_path_prefixes") do
      nil ->
        :ok

      prefixes when is_list(prefixes) ->
        if Enum.any?(prefixes, &String.starts_with?(path, &1)) do
          :ok
        else
          {:error, "aws path #{path} not in allow_path_prefixes"}
        end

      _ ->
        {:error, "invalid allow_path_prefixes in grant"}
    end
  end

  defp check_target(headers, grant) do
    case Map.get(grant, "allow_targets") do
      nil ->
        :ok

      patterns when is_list(patterns) ->
        case find_header(headers, "x-amz-target") do
          nil ->
            {:error, "missing required x-amz-target header"}

          "" ->
            {:error, "missing required x-amz-target header"}

          target ->
            if Enum.any?(patterns, &pattern_match?(target, &1)) do
              :ok
            else
              {:error, "aws target #{target} not in allow_targets"}
            end
        end

      _ ->
        {:error, "invalid allow_targets in grant"}
    end
  end

  defp check_action(query, body, headers, grant) do
    case Map.get(grant, "allow_actions") do
      nil ->
        :ok

      patterns when is_list(patterns) ->
        actions = extract_actions(query, body, headers)

        cond do
          actions == [] ->
            {:error, "missing required Action parameter"}

          Enum.all?(actions, fn act -> Enum.any?(patterns, &pattern_match?(act, &1)) end) ->
            :ok

          true ->
            disallowed =
              Enum.find(actions, fn act -> not Enum.any?(patterns, &pattern_match?(act, &1)) end)

            {:error, "aws action #{disallowed} not in allow_actions"}
        end

      _ ->
        {:error, "invalid allow_actions in grant"}
    end
  end

  defp extract_actions(query, body, _headers) do
    query_actions = decode_action_params(query)
    # Inspect body for Action= regardless of Content-Type to prevent content-type smuggling
    body_actions = if is_binary(body) and body != "", do: decode_action_params(body), else: []
    query_actions ++ body_actions
  end

  defp decode_action_params(""), do: []

  defp decode_action_params(encoded) when is_binary(encoded) do
    encoded
    |> URI.query_decoder()
    |> Enum.flat_map(fn
      {"Action", value} when is_binary(value) and value != "" -> [value]
      _ -> []
    end)
  end

  defp pattern_match?(value, pattern) when is_binary(value) and is_binary(pattern) do
    if String.ends_with?(pattern, "*") do
      prefix = String.trim_trailing(pattern, "*")
      String.starts_with?(value, prefix)
    else
      value == pattern
    end
  end

  defp pattern_match?(_, _), do: false

  defp find_header(headers, name_lower) do
    Enum.find_value(headers, fn {k, v} ->
      if String.downcase(k) == name_lower, do: v
    end)
  end

  defp sanitize_guest_headers(headers) when is_map(headers) do
    headers
    |> Enum.map(fn {k, v} -> {to_string(k), to_string(v)} end)
    |> Enum.reject(fn {k, _} -> String.downcase(k) in @blocked_guest_headers end)
  end

  defp sanitize_guest_headers(_), do: []

  defp build_uri(service, region, host_override, path, query, grant) do
    case Application.get_env(:ox_runtime, :aws_endpoint_override) do
      override when is_binary(override) and override != "" ->
        base = URI.parse(override)
        {:ok, %{base | path: path, query: if(query == "", do: nil, else: query)}, []}

      _ ->
        default_host = "#{service}.#{region}.amazonaws.com"
        host = host_override || default_host
        allowed_hosts = Map.get(grant, "allow_hosts") || [default_host]

        cond do
          not (is_binary(host) and Regex.match?(@host_regex, host)) ->
            {:error, "invalid aws host #{inspect(host)}"}

          HttpClient.host_allowed?(host, allowed_hosts) ->
            uri = %URI{
              scheme: "https",
              host: host,
              port: 443,
              path: if(path == "", do: "/", else: path),
              query: if(query == "", do: nil, else: query)
            }

            case HttpClient.resolve_and_check_ssrf(host) do
              {:ok, ip} -> {:ok, uri, [connect_ip: ip, sni_host: host]}
              :ok -> {:ok, uri, []}
              {:error, reason} -> {:error, reason}
            end

          true ->
            {:error, "aws host #{host} not allowed"}
        end
    end
  end

  defp encode_query(nil), do: ""
  defp encode_query(""), do: ""
  defp encode_query(q) when is_binary(q), do: q
  defp encode_query(q) when is_map(q), do: URI.encode_query(q, :rfc3986)

  defp normalize_body(nil), do: ""
  defp normalize_body(b) when is_binary(b), do: b
  defp normalize_body(b), do: Jason.encode!(b)
end
