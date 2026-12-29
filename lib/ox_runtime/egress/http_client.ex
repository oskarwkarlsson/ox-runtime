defmodule OxRuntime.Egress.HttpClient do
  @moduledoc """
  SSRF-hardened, manifest-allowlisted HTTP/HTTPS egress client for WASM agents.

  Defenses enforced on every `http.request` effect:
  - Explicit host allowlist (exact match or `*.domain.com`; no implicit wildcard).
  - Explicit HTTP method allowlist (defaults to `["GET", "HEAD"]`).
  - Optional path prefix allowlist.
  - HTTPS-only by default (plain HTTP requires `allow_insecure_http: true` in manifest).
  - DNS resolution + private/link-local/loopback IP blocklist (blocks `169.254.169.254`
    and `169.254.170.23` IMDS / EKS Pod Identity endpoints).
  - `autoredirect: false` so remote servers cannot bounce requests onto internal IPs.
  - Response size cap and bounded timeouts.
  """

  import Bitwise

  @default_methods ["GET", "HEAD"]
  @default_max_bytes 1_048_576
  @default_timeout_ms 10_000
  @max_timeout_ms 30_000

  @blocked_req_headers ~w(host connection content-length transfer-encoding proxy-authorization)
  @blocked_resp_headers ~w(set-cookie)

  @spec execute(map(), map()) :: {:ok, map()} | {:error, map()}
  def execute(input, grant) when is_map(input) and is_map(grant) do
    method = input |> Map.get("method", "GET") |> to_string() |> String.upcase()
    url_str = Map.get(input, "url", "")
    headers = Map.get(input, "headers", %{})
    body = normalize_body(Map.get(input, "body"))
    timeout_ms = clamp_timeout(Map.get(input, "timeout_ms", @default_timeout_ms))
    max_bytes = Map.get(grant, "max_response_bytes", @default_max_bytes)

    with {:ok, uri} <- parse_url(url_str),
         :ok <- check_scheme(uri, grant),
         :ok <- check_method(method, grant),
         :ok <- check_host_allowlist(uri.host, grant),
         :ok <- check_path_allowlist(uri.path || "/", grant),
         :ok <- check_ssrf(uri.host, grant) do
      perform_request(method, uri, headers, body, timeout_ms, max_bytes)
    else
      {:error, reason} ->
        {:error, %{"status" => "denied", "reason" => reason}}
    end
  end

  @doc false
  def blocked_ip?({a, b, c, d}) do
    cond do
      a == 0 -> true
      a == 10 -> true
      a == 100 and b >= 64 and b <= 127 -> true
      a == 127 -> true
      a == 169 and b == 254 -> true
      a == 172 and b >= 16 and b <= 31 -> true
      a == 192 and b == 168 -> true
      a == 192 and b == 0 and c == 2 -> true
      a >= 224 -> true
      a == 255 and b == 255 and c == 255 and d == 255 -> true
      true -> false
    end
  end

  def blocked_ip?({0, 0, 0, 0, 0, 0, 0, 0}), do: true
  def blocked_ip?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  # IPv4-mapped IPv6 ::ffff:a.b.c.d
  def blocked_ip?({0, 0, 0, 0, 0, 0xFFFF, hi, lo}) do
    blocked_ip?({bsr(hi, 8), band(hi, 0xFF), bsr(lo, 8), band(lo, 0xFF)})
  end

  # fc00::/7 unique local and fe80::/10 link-local and ff00::/8 multicast
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFE00) == 0xFC00, do: true
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFFC0) == 0xFE80, do: true
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFF00) == 0xFF00, do: true
  def blocked_ip?(_), do: false

  def host_allowed?(host, allow_hosts) when is_binary(host) and is_list(allow_hosts) do
    h = String.downcase(host)

    Enum.any?(allow_hosts, fn pattern ->
      p = String.downcase(pattern)

      cond do
        p == h ->
          true

        String.starts_with?(p, "*.") ->
          suffix = String.trim_leading(p, "*")
          String.ends_with?(h, suffix) and byte_size(h) > byte_size(suffix)

        true ->
          false
      end
    end)
  end

  def host_allowed?(_, _), do: false

  # -- Checks --

  defp parse_url(url_str) when is_binary(url_str) and url_str != "" do
    uri = URI.parse(url_str)

    if is_binary(uri.host) and uri.host != "" and uri.scheme in ["http", "https"] do
      {:ok, uri}
    else
      {:error, "invalid url: must be http/https with host"}
    end
  end

  defp parse_url(_), do: {:error, "missing url"}

  defp check_scheme(%URI{scheme: "https"}, _grant), do: :ok

  defp check_scheme(%URI{scheme: "http"}, grant) do
    if Map.get(grant, "allow_insecure_http", false) do
      :ok
    else
      {:error, "plain http is disallowed; use https"}
    end
  end

  defp check_method(method, grant) do
    allowed = grant |> Map.get("allow_methods", @default_methods) |> Enum.map(&String.upcase/1)

    if method in allowed do
      :ok
    else
      {:error, "http method #{method} not allowed"}
    end
  end

  defp check_host_allowlist(host, grant) do
    allow_hosts = Map.get(grant, "allow_hosts", [])

    if host_allowed?(host, allow_hosts) do
      :ok
    else
      {:error, "host #{host} not in allow_hosts"}
    end
  end

  defp check_path_allowlist(path, grant) do
    case Map.get(grant, "allow_path_prefixes") do
      nil ->
        :ok

      prefixes when is_list(prefixes) ->
        if Enum.any?(prefixes, &String.starts_with?(path, &1)) do
          :ok
        else
          {:error, "path #{path} not in allow_path_prefixes"}
        end
    end
  end

  defp check_ssrf(host, grant) do
    if Map.get(grant, "allow_private_ips", false) do
      :ok
    else
      host_cl = String.to_charlist(host)

      case :inet.parse_address(host_cl) do
        {:ok, ip} ->
          if blocked_ip?(ip), do: {:error, "ip #{host} blocked by SSRF policy"}, else: :ok

        {:error, _} ->
          v4 = resolve_ips(host_cl, :inet)
          v6 = resolve_ips(host_cl, :inet6)
          all = v4 ++ v6

          cond do
            all == [] ->
              {:error, "could not resolve host #{host}"}

            Enum.any?(all, &blocked_ip?/1) ->
              {:error, "host #{host} resolves to a blocked internal/link-local IP"}

            true ->
              :ok
          end
      end
    end
  end

  defp resolve_ips(host_cl, family) do
    case :inet.getaddrs(host_cl, family) do
      {:ok, addrs} -> addrs
      {:error, _} -> []
    end
  end

  # -- Request execution --

  @doc false
  def perform_request(method, %URI{} = uri, headers, body, timeout_ms, max_bytes) do
    url_cl = uri |> URI.to_string() |> String.to_charlist()
    req_headers = sanitize_req_headers(headers)

    http_opts = [
      timeout: timeout_ms,
      connect_timeout: min(timeout_ms, 5_000),
      autoredirect: false
    ]

    http_opts =
      if uri.scheme == "https" do
        Keyword.put(http_opts, :ssl, ssl_opts())
      else
        http_opts
      end

    method_atom = method |> String.downcase() |> String.to_atom()

    req =
      if method_atom in [:get, :head, :delete, :options] and body == "" do
        {url_cl, req_headers}
      else
        content_type = find_content_type(req_headers)
        {url_cl, req_headers, String.to_charlist(content_type), body}
      end

    case :httpc.request(method_atom, req, http_opts, [{:body_format, :binary}]) do
      {:ok, {{_http, status, _reason}, resp_headers, resp_body}} ->
        if byte_size(resp_body) > max_bytes do
          {:error,
           %{
             "status" => "error",
             "reason" => "response exceeded max_response_bytes (#{max_bytes})"
           }}
        else
          {:ok,
           %{
             "status" => "ok",
             "http_status" => status,
             "headers" => sanitize_resp_headers(resp_headers),
             "body" => resp_body
           }}
        end

      {:error, reason} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    end
  end

  defp sanitize_req_headers(headers) when is_map(headers) do
    headers
    |> Enum.reject(fn {k, _} -> String.downcase(to_string(k)) in @blocked_req_headers end)
    |> Enum.map(fn {k, v} -> {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))} end)
  end

  defp sanitize_req_headers(_), do: []

  defp sanitize_resp_headers(headers) do
    headers
    |> Enum.map(fn {k, v} -> {to_string(k) |> String.downcase(), to_string(v)} end)
    |> Enum.reject(fn {k, _} -> k in @blocked_resp_headers end)
    |> Map.new()
  end

  defp find_content_type(req_headers) do
    Enum.find_value(req_headers, "application/octet-stream", fn {k, v} ->
      if String.downcase(to_string(k)) == "content-type", do: to_string(v)
    end)
  end

  defp normalize_body(nil), do: ""
  defp normalize_body(b) when is_binary(b), do: b
  defp normalize_body(b), do: Jason.encode!(b)

  defp clamp_timeout(ms) when is_integer(ms) and ms > 0, do: min(ms, @max_timeout_ms)
  defp clamp_timeout(_), do: @default_timeout_ms

  defp ssl_opts do
    [
      verify: :verify_peer,
      cacerts: :public_key.cacerts_get(),
      depth: 3,
      customize_hostname_check: [
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      ]
    ]
  end
end
