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

  @spec execute(map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(input, grant) when is_map(input) and is_map(grant) do
    service = input |> Map.get("service", "") |> to_string() |> String.downcase()
    region = Map.get(input, "region") || Credentials.default_region()
    method = input |> Map.get("method", "GET") |> to_string() |> String.upcase()
    path = Map.get(input, "path", "/")
    query = encode_query(Map.get(input, "query"))
    headers = Map.get(input, "headers", %{})
    body = normalize_body(Map.get(input, "body"))
    host_override = Map.get(input, "host")
    max_bytes = Map.get(grant, "max_response_bytes", @default_max_bytes)

    with :ok <- check_service(service, grant),
         :ok <- check_region(region, grant),
         :ok <- check_method(method, grant),
         :ok <- check_path_prefix(path, grant),
         {:ok, uri} <- build_uri(service, region, host_override, path, query, grant),
         {:ok, creds} <- Credentials.fetch() do
      raw_headers =
        headers
        |> Enum.map(fn {k, v} -> {to_string(k), to_string(v)} end)

      signed_headers = SigV4.sign(method, uri, raw_headers, body, service, region, creds)
      header_map = Map.new(signed_headers)

      HttpClient.perform_request(method, uri, header_map, body, @default_timeout_ms, max_bytes)
    else
      {:error, reason} when is_binary(reason) ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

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
    case Map.get(grant, "allow_regions") do
      nil ->
        :ok

      allowed when is_list(allowed) ->
        if region in allowed, do: :ok, else: {:error, "aws region #{region} not allowed"}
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
    end
  end

  defp build_uri(service, region, host_override, path, query, grant) do
    case Application.get_env(:ox_runtime, :aws_endpoint_override) do
      override when is_binary(override) and override != "" ->
        base = URI.parse(override)
        {:ok, %{base | path: path, query: if(query == "", do: nil, else: query)}}

      _ ->
        default_host = "#{service}.#{region}.amazonaws.com"
        host = host_override || default_host

        allowed_hosts =
          Map.get(grant, "allow_hosts") || [default_host, "*.#{service}.#{region}.amazonaws.com"]

        if HttpClient.host_allowed?(host, allowed_hosts) do
          {:ok,
           %URI{
             scheme: "https",
             host: host,
             port: 443,
             path: if(path == "", do: "/", else: path),
             query: if(query == "", do: nil, else: query)
           }}
        else
          {:error, "aws host #{host} not allowed"}
        end
    end
  end

  defp encode_query(nil), do: ""
  defp encode_query(""), do: ""
  defp encode_query(q) when is_binary(q), do: q
  defp encode_query(q) when is_map(q), do: URI.encode_query(q)

  defp normalize_body(nil), do: ""
  defp normalize_body(b) when is_binary(b), do: b
  defp normalize_body(b), do: Jason.encode!(b)
end
