defmodule OxRuntime.Egress.HttpClient do
  @moduledoc """
  SSRF-hardened, manifest-allowlisted HTTP/HTTPS egress client for WASM agents.

  Defenses enforced on every `http.request` effect:
  - Explicit host allowlist (exact match or `*.domain.com`; no implicit wildcard).
  - Explicit HTTP method allowlist (defaults to `["GET", "HEAD"]`).
  - Optional path prefix allowlist.
  - HTTPS-only by default (plain HTTP requires host env `:allow_insecure_http`).
  - DNS resolution + private/link-local/loopback IP blocklist (blocks `169.254.169.254`
    and `169.254.170.23` IMDS / EKS Pod Identity endpoints), pinning the validated IP
    to mitigate DNS rebinding TOCTOU.
  - Path traversal validation before prefix allowlist checks.
  - `autoredirect: false` so remote servers cannot bounce requests onto internal IPs.
  - Streaming response size cap and bounded timeouts.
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

    grant_max_timeout =
      case Map.get(grant, "max_timeout_ms") do
        ms when is_integer(ms) and ms > 0 -> min(ms, @max_timeout_ms)
        _ -> @max_timeout_ms
      end

    timeout_ms =
      min(clamp_timeout(Map.get(input, "timeout_ms", @default_timeout_ms)), grant_max_timeout)

    max_bytes = Map.get(grant, "max_response_bytes", @default_max_bytes)

    with {:ok, uri} <- parse_url(url_str),
         :ok <- check_scheme(uri),
         {:ok, _method_atom} <- parse_method(method),
         :ok <- check_method(method, grant),
         :ok <- check_host_allowlist(uri.host, grant),
         {:ok, normalized_path} <- validate_path(uri.path || "/"),
         :ok <- check_path_allowlist(normalized_path, grant),
         {:ok, req_opts} <- check_ssrf_opts(uri.host) do
      normalized_uri = %{uri | path: normalized_path}
      perform_request(method, normalized_uri, headers, body, timeout_ms, max_bytes, req_opts)
    else
      {:error, reason} ->
        {:error, %{"status" => "denied", "reason" => reason}}
    end
  end

  @doc false
  def validate_path(nil), do: {:ok, "/"}

  def validate_path(""), do: {:ok, "/"}

  def validate_path(path) when is_binary(path) do
    cond do
      String.contains?(path, <<0>>) ->
        {:error, "path contains null byte"}

      String.contains?(path, "\\") ->
        {:error, "path contains backslash"}

      String.contains?(path, "..") ->
        {:error, "path contains traversal sequence"}

      Regex.match?(~r/%2e|%2f|%5c/i, path) ->
        {:error, "path contains forbidden percent-encoded sequence"}

      not String.starts_with?(path, "/") ->
        {:error, "path must start with /"}

      true ->
        {:ok, String.replace(path, ~r"/+", "/")}
    end
  end

  def validate_path(_), do: {:error, "invalid path"}

  @doc false
  def resolve_and_check_ssrf(host) when is_binary(host) do
    allow_private = Application.get_env(:ox_runtime, :allow_private_ips, false)
    host_cl = String.to_charlist(host)

    case :inet.parse_address(host_cl) do
      {:ok, ip} ->
        if not allow_private and blocked_ip?(ip) do
          {:error, "ip #{host} blocked by SSRF policy"}
        else
          {:ok, ip}
        end

      {:error, _} ->
        if allow_private do
          :ok
        else
          v4 = resolve_ips(host_cl, :inet)
          v6 = resolve_ips(host_cl, :inet6)
          all = v4 ++ v6

          cond do
            all == [] ->
              {:error, "could not resolve host #{host}"}

            Enum.any?(all, &blocked_ip?/1) ->
              {:error, "host #{host} resolves to a blocked internal/link-local IP"}

            true ->
              {:ok, hd(all)}
          end
        end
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
      a == 198 and b in 18..19 -> true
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

  # IPv4-compatible ::a.b.c.d and IPv4-translated ::ffff:0:a.b.c.d
  def blocked_ip?({0, 0, 0, 0, 0, 0, hi, lo}) do
    blocked_ip?({bsr(hi, 8), band(hi, 0xFF), bsr(lo, 8), band(lo, 0xFF)})
  end

  def blocked_ip?({0, 0, 0, 0, 0xFFFF, 0, hi, lo}) do
    blocked_ip?({bsr(hi, 8), band(hi, 0xFF), bsr(lo, 8), band(lo, 0xFF)})
  end

  # NAT64 well-known 64:ff9b::/96 and local-use 64:ff9b:1::/48
  def blocked_ip?({0x0064, 0xFF9B, 0, 0, 0, 0, hi, lo}) do
    blocked_ip?({bsr(hi, 8), band(hi, 0xFF), bsr(lo, 8), band(lo, 0xFF)})
  end

  def blocked_ip?({0x0064, 0xFF9B, 0x0001, _, _, _, _, _}), do: true
  # 6to4 2002::/16 (embeds IPv4 in w1, w2)
  def blocked_ip?({0x2002, hi, lo, _, _, _, _, _}) do
    blocked_ip?({bsr(hi, 8), band(hi, 0xFF), bsr(lo, 8), band(lo, 0xFF)})
  end

  # fc00::/7 unique local, fe80::/10 link-local, fec0::/10 site-local, ff00::/8 multicast
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFE00) == 0xFC00, do: true
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFFC0) == 0xFE80, do: true
  def blocked_ip?({w0, _, _, _, _, _, _, _}) when band(w0, 0xFFC0) == 0xFEC0, do: true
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

  defp check_scheme(%URI{scheme: "https"}), do: :ok

  defp check_scheme(%URI{scheme: "http"}) do
    if Application.get_env(:ox_runtime, :allow_insecure_http, false) do
      :ok
    else
      {:error, "plain http is disallowed; use https"}
    end
  end

  defp parse_method(method) do
    case String.upcase(to_string(method)) do
      "GET" -> {:ok, :get}
      "HEAD" -> {:ok, :head}
      "POST" -> {:ok, :post}
      "PUT" -> {:ok, :put}
      "PATCH" -> {:ok, :patch}
      "DELETE" -> {:ok, :delete}
      "OPTIONS" -> {:ok, :options}
      other -> {:error, "unsupported http method #{other}"}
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

      _ ->
        {:error, "invalid allow_path_prefixes in grant"}
    end
  end

  defp check_ssrf_opts(host) do
    case resolve_and_check_ssrf(host) do
      {:ok, ip} -> {:ok, [connect_ip: ip, sni_host: host]}
      :ok -> {:ok, []}
      {:error, reason} -> {:error, reason}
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
  def perform_request(method, %URI{} = uri, headers, body, timeout_ms, max_bytes, opts \\ []) do
    max_bytes =
      if is_integer(max_bytes) and max_bytes > 0, do: max_bytes, else: @default_max_bytes

    case parse_method(method) do
      {:error, reason} ->
        {:error, %{"status" => "denied", "reason" => reason}}

      {:ok, method_atom} ->
        connect_ip = Keyword.get(opts, :connect_ip)
        sni_host = Keyword.get(opts, :sni_host) || uri.host

        url_cl = uri |> build_request_url(connect_ip) |> String.to_charlist()
        base_headers = sanitize_req_headers(headers)

        req_headers =
          if is_tuple(connect_ip) do
            base_headers ++ [{~c"host", String.to_charlist(host_header(uri))}]
          else
            base_headers
          end

        http_opts = [
          timeout: timeout_ms,
          connect_timeout: min(timeout_ms, 5_000),
          autoredirect: false
        ]

        http_opts =
          if uri.scheme == "https" do
            Keyword.put(http_opts, :ssl, ssl_opts(sni_host))
          else
            http_opts
          end

        req =
          if method_atom in [:get, :head, :delete, :options] and body == "" do
            {url_cl, req_headers}
          else
            content_type = find_content_type(req_headers)
            headers_without_ct = reject_content_type(req_headers)
            {url_cl, headers_without_ct, String.to_charlist(content_type), body}
          end

        case :httpc.request(
               method_atom,
               req,
               http_opts,
               [{:sync, false}, {:stream, :self}, {:body_format, :binary}]
             ) do
          {:ok, req_id} ->
            deadline = System.monotonic_time(:millisecond) + timeout_ms
            collect_stream(req_id, method_atom, max_bytes, deadline, [], 0, [])

          {:error, reason} ->
            {:error, %{"status" => "error", "reason" => inspect(reason)}}
        end
    end
  end

  defp collect_stream(req_id, method_atom, max_bytes, deadline, resp_headers, acc_bytes, chunks) do
    remaining = max(0, deadline - System.monotonic_time(:millisecond))

    receive do
      {:http, {^req_id, :stream_start, headers}} ->
        if method_atom != :head and content_length_exceeds?(headers, max_bytes) do
          :httpc.cancel_request(req_id)
          drain_req(req_id)
          size_exceeded_error(max_bytes)
        else
          collect_stream(req_id, method_atom, max_bytes, deadline, headers, acc_bytes, chunks)
        end

      {:http, {^req_id, :stream, chunk}} ->
        next_bytes = acc_bytes + byte_size(chunk)

        if next_bytes > max_bytes do
          :httpc.cancel_request(req_id)
          drain_req(req_id)
          size_exceeded_error(max_bytes)
        else
          collect_stream(
            req_id,
            method_atom,
            max_bytes,
            deadline,
            resp_headers,
            next_bytes,
            [chunk | chunks]
          )
        end

      {:http, {^req_id, :stream_end, end_headers}} ->
        headers = sanitize_resp_headers(resp_headers ++ end_headers)
        status = if Map.has_key?(headers, "content-range"), do: 206, else: 200

        {:ok,
         %{
           "status" => "ok",
           "http_status" => status,
           "headers" => headers,
           "body" => chunks |> Enum.reverse() |> IO.iodata_to_binary()
         }}

      {:http, {^req_id, {{_http, status, _reason}, headers, body}}} ->
        bin = IO.iodata_to_binary(body)

        if byte_size(bin) > max_bytes do
          size_exceeded_error(max_bytes)
        else
          {:ok,
           %{
             "status" => "ok",
             "http_status" => status,
             "headers" => sanitize_resp_headers(headers),
             "body" => bin
           }}
        end

      {:http, {^req_id, {:error, reason}}} ->
        {:error, %{"status" => "error", "reason" => inspect(reason)}}
    after
      remaining ->
        :httpc.cancel_request(req_id)
        drain_req(req_id)
        {:error, %{"status" => "error", "reason" => "request timeout"}}
    end
  end

  defp content_length_exceeds?(headers, max_bytes) do
    case Enum.find_value(headers, fn {k, v} ->
           if String.downcase(to_string(k)) == "content-length", do: to_string(v)
         end) do
      nil ->
        false

      val ->
        case Integer.parse(String.trim(val)) do
          {len, ""} when len > max_bytes -> true
          _ -> false
        end
    end
  end

  defp size_exceeded_error(max_bytes) do
    {:error,
     %{
       "status" => "error",
       "reason" => "response exceeded max_response_bytes (#{max_bytes})"
     }}
  end

  defp drain_req(req_id) do
    receive do
      {:http, {^req_id, _}} -> drain_req(req_id)
    after
      0 -> :ok
    end
  end

  defp build_request_url(%URI{} = uri, nil), do: URI.to_string(uri)

  defp build_request_url(%URI{} = uri, ip) when is_tuple(ip) do
    host_str =
      case tuple_size(ip) do
        4 -> :inet.ntoa(ip) |> to_string()
        8 -> "[#{:inet.ntoa(ip)}]"
      end

    port_str =
      cond do
        uri.scheme == "https" and uri.port in [nil, 443] -> ""
        uri.scheme == "http" and uri.port in [nil, 80] -> ""
        is_integer(uri.port) -> ":#{uri.port}"
        true -> ""
      end

    path_str = if uri.path in [nil, ""], do: "/", else: uri.path
    query_str = if uri.query in [nil, ""], do: "", else: "?#{uri.query}"

    "#{uri.scheme}://#{host_str}#{port_str}#{path_str}#{query_str}"
  end

  defp host_header(%URI{scheme: "https", port: p, host: h}) when p in [nil, 443],
    do: format_host_only(h)

  defp host_header(%URI{scheme: "http", port: p, host: h}) when p in [nil, 80],
    do: format_host_only(h)

  defp host_header(%URI{port: nil, host: h}), do: format_host_only(h)
  defp host_header(%URI{port: p, host: h}), do: "#{format_host_only(h)}:#{p}"

  defp format_host_only(h) do
    if String.contains?(h, ":") and not String.starts_with?(h, "["), do: "[#{h}]", else: h
  end

  defp sanitize_req_headers(headers) when is_map(headers) do
    headers
    |> Enum.reject(fn {k, _} -> String.downcase(to_string(k)) in @blocked_req_headers end)
    |> Enum.map(fn {k, v} ->
      {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))}
    end)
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

  defp reject_content_type(req_headers) do
    Enum.reject(req_headers, fn {k, _v} ->
      String.downcase(to_string(k)) == "content-type"
    end)
  end

  defp normalize_body(nil), do: ""
  defp normalize_body(b) when is_binary(b), do: b
  defp normalize_body(b), do: Jason.encode!(b)

  defp clamp_timeout(ms) when is_integer(ms) and ms > 0, do: min(ms, @max_timeout_ms)
  defp clamp_timeout(_), do: @default_timeout_ms

  defp ssl_opts(sni_host) when is_binary(sni_host) do
    host_cl = String.to_charlist(sni_host)
    is_ip = match?({:ok, _}, :inet.parse_address(host_cl))

    base = [
      verify: :verify_peer,
      cacerts: :public_key.cacerts_get(),
      depth: 3,
      customize_hostname_check: [
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      ]
    ]

    if is_ip do
      base
    else
      Keyword.put(base, :server_name_indication, host_cl)
    end
  end
end
