defmodule OxRuntime.Aws.SigV4 do
  @moduledoc """
  Minimal, dependency-free AWS Signature Version 4 request signer using `:crypto`.
  """

  @type credentials :: %{
          required(:access_key_id) => String.t(),
          required(:secret_access_key) => String.t(),
          optional(:session_token) => String.t() | nil
        }

  @spec sign(
          method :: String.t(),
          url :: URI.t(),
          headers :: [{String.t(), String.t()}],
          body :: binary(),
          service :: String.t(),
          region :: String.t(),
          creds :: credentials(),
          datetime :: DateTime.t()
        ) :: [{String.t(), String.t()}]
  def sign(method, %URI{} = uri, headers, body, service, region, creds, now \\ DateTime.utc_now()) do
    amz_date = format_amz_date(now)
    date_stamp = String.slice(amz_date, 0, 8)
    payload_hash = sha256_hex(body || "")
    host = host_header(uri)

    base_headers =
      headers
      |> Enum.map(fn {k, v} -> {String.downcase(k), String.trim(to_string(v))} end)
      |> Enum.reject(fn {k, _} ->
        k in [
          "host",
          "x-amz-date",
          "x-amz-content-sha256",
          "x-amz-security-token",
          "authorization"
        ]
      end)

    extra_headers =
      [
        {"host", host},
        {"x-amz-date", amz_date},
        {"x-amz-content-sha256", payload_hash}
      ]
      |> maybe_add_token(Map.get(creds, :session_token))

    all_headers =
      (base_headers ++ extra_headers)
      |> Enum.group_by(fn {k, _} -> k end, fn {_, v} -> normalize_header_val(v) end)
      |> Enum.map(fn {k, vals} -> {k, Enum.join(vals, ",")} end)
      |> Enum.sort_by(fn {k, _} -> k end)

    canonical_headers =
      all_headers
      |> Enum.map_join("", fn {k, v} -> "#{k}:#{v}\n" end)

    signed_headers =
      all_headers
      |> Enum.map_join(";", fn {k, _} -> k end)

    canonical_uri = encode_canonical_path(uri.path || "/", service)
    canonical_query = encode_canonical_query(uri.query || "")

    canonical_request =
      Enum.join(
        [
          String.upcase(method),
          canonical_uri,
          canonical_query,
          canonical_headers,
          signed_headers,
          payload_hash
        ],
        "\n"
      )

    credential_scope = "#{date_stamp}/#{region}/#{service}/aws4_request"

    string_to_sign =
      Enum.join(
        [
          "AWS4-HMAC-SHA256",
          amz_date,
          credential_scope,
          sha256_hex(canonical_request)
        ],
        "\n"
      )

    signing_key = derive_signing_key(creds.secret_access_key, date_stamp, region, service)
    signature = hmac_sha256(signing_key, string_to_sign) |> Base.encode16(case: :lower)

    auth_header =
      "AWS4-HMAC-SHA256 Credential=#{creds.access_key_id}/#{credential_scope}, " <>
        "SignedHeaders=#{signed_headers}, Signature=#{signature}"

    all_headers ++ [{"authorization", auth_header}]
  end

  defp maybe_add_token(headers, token) when is_binary(token) and token != "" do
    headers ++ [{"x-amz-security-token", token}]
  end

  defp maybe_add_token(headers, _), do: headers

  defp host_header(%URI{scheme: "https", port: p, host: h}) when p in [nil, 443], do: h
  defp host_header(%URI{scheme: "http", port: p, host: h}) when p in [nil, 80], do: h
  defp host_header(%URI{port: nil, host: h}), do: h
  defp host_header(%URI{port: p, host: h}), do: "#{h}:#{p}"

  defp normalize_header_val(val) do
    val |> String.trim() |> String.replace(~r/\s+/, " ")
  end

  defp encode_canonical_path("", _service), do: "/"

  defp encode_canonical_path(path, "s3") do
    path
    |> String.split("/", trim: false)
    |> Enum.map_join("/", &encode_s3_segment/1)
  end

  defp encode_canonical_path(path, _service) do
    path
    |> String.split("/", trim: false)
    |> Enum.map_join("/", &uri_encode_rfc3986/1)
  end

  defp encode_s3_segment(segment), do: do_encode_s3_segment(segment, "")

  defp do_encode_s3_segment("", acc), do: acc

  defp do_encode_s3_segment(<<"%", h1, h2, rest::binary>>, acc) do
    if hex_digit?(h1) and hex_digit?(h2) do
      upper = String.upcase(<<h1, h2>>)
      do_encode_s3_segment(rest, acc <> "%" <> upper)
    else
      do_encode_s3_segment(<<h1, h2, rest::binary>>, acc <> "%25")
    end
  end

  defp do_encode_s3_segment(<<byte, rest::binary>>, acc) do
    encoded =
      if URI.char_unreserved?(byte) do
        <<byte>>
      else
        "%" <> Base.encode16(<<byte>>, case: :upper)
      end

    do_encode_s3_segment(rest, acc <> encoded)
  end

  defp hex_digit?(c), do: c in ?0..?9 or c in ?A..?F or c in ?a..?f

  defp encode_canonical_query(""), do: ""

  defp encode_canonical_query(query) do
    query
    |> URI.query_decoder(:rfc3986)
    |> Enum.map(fn {k, v} -> {uri_encode_rfc3986(k), uri_encode_rfc3986(v)} end)
    |> Enum.sort()
    |> Enum.map_join("&", fn {k, v} -> "#{k}=#{v}" end)
  end

  defp uri_encode_rfc3986(str) do
    URI.encode(to_string(str), &URI.char_unreserved?/1)
  end

  defp derive_signing_key(secret, date_stamp, region, service) do
    ("AWS4" <> secret)
    |> hmac_sha256(date_stamp)
    |> hmac_sha256(region)
    |> hmac_sha256(service)
    |> hmac_sha256("aws4_request")
  end

  defp hmac_sha256(key, data), do: :crypto.mac(:hmac, :sha256, key, data)
  defp sha256_hex(data), do: :crypto.hash(:sha256, data) |> Base.encode16(case: :lower)

  defp format_amz_date(%DateTime{} = dt) do
    Calendar.strftime(DateTime.truncate(dt, :second), "%Y%m%dT%H%M%SZ")
  end
end
