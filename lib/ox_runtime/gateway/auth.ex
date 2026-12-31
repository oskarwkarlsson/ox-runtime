defmodule OxRuntime.Gateway.Auth do
  @moduledoc """
  Fail-closed bearer token authentication Plug for the HTTP/WebSocket gateway.

  Tokens are configured on the host (never exposed to WASM) via:
  - `:api_tokens` application env (`%{token => principal}` map) or `OX_RUNTIME_API_TOKENS` JSON map
  - `:api_token` application env (single secret string) or `OX_RUNTIME_API_TOKEN`
    bound to `:api_principal` / `OX_RUNTIME_API_PRINCIPAL` (default `"operator:api"`)

  When no non-empty token is configured, every request is rejected with `401 Unauthorized`.
  Comparison uses `Plug.Crypto.secure_compare/2` across all configured tokens.

  Supported client headers:
  - `Authorization: Bearer <token>` (HTTP & CLI/SDK WebSockets)
  - `Sec-WebSocket-Protocol: ox-v0, bearer.<token>` (browser WebSockets without URL tokens)
  """

  @behaviour Plug

  import Plug.Conn

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, _opts) do
    case authenticate(conn) do
      {:ok, principal, ws_subprotocol} ->
        conn = assign(conn, :principal, principal)

        if is_binary(ws_subprotocol) do
          put_resp_header(conn, "sec-websocket-protocol", ws_subprotocol)
        else
          conn
        end

      {:error, :auth_not_configured} ->
        reject(conn, "api_auth_not_configured")

      {:error, :unauthorized} ->
        reject(conn, "unauthorized")
    end
  end

  @doc """
  Authenticates a `Plug.Conn`, returning `{:ok, principal, negotiated_ws_protocol}`
  or `{:error, :auth_not_configured | :unauthorized}`.
  """
  @spec authenticate(Plug.Conn.t()) ::
          {:ok, String.t(), String.t() | nil} | {:error, :auth_not_configured | :unauthorized}
  def authenticate(conn) do
    tokens = configured_tokens()

    if map_size(tokens) == 0 do
      {:error, :auth_not_configured}
    else
      case extract_token(conn) do
        {:ok, candidate, ws_proto} when is_binary(candidate) and candidate != "" ->
          case verify_token(candidate, tokens) do
            {:ok, principal} -> {:ok, principal, ws_proto}
            :error -> {:error, :unauthorized}
          end

        _ ->
          {:error, :unauthorized}
      end
    end
  end

  @doc """
  Returns true when the authenticated principal holds an `operator:*` role.
  """
  @spec operator?(term()) :: boolean()
  def operator?(principal) when is_binary(principal),
    do: String.starts_with?(principal, "operator:")

  def operator?(_), do: false

  @doc """
  Returns the map of active `%{token => principal}` pairs from Application env
  and host environment variables.
  """
  @spec configured_tokens() :: %{String.t() => String.t()}
  def configured_tokens do
    from_map_env =
      case Application.get_env(:ox_runtime, :api_tokens) do
        map when is_map(map) -> map
        _ -> parse_tokens_json(System.get_env("OX_RUNTIME_API_TOKENS"))
      end

    single_token =
      Application.get_env(:ox_runtime, :api_token) || System.get_env("OX_RUNTIME_API_TOKEN")

    raw_principal =
      Application.get_env(:ox_runtime, :api_principal) ||
        System.get_env("OX_RUNTIME_API_PRINCIPAL")

    single_principal =
      case raw_principal do
        p when is_binary(p) ->
          case String.trim(p) do
            "" -> "operator:api"
            trimmed -> trimmed
          end

        _ ->
          "operator:api"
      end

    base =
      if is_binary(single_token) and String.trim(single_token) != "" do
        %{String.trim(single_token) => single_principal}
      else
        %{}
      end

    from_map_env
    |> Enum.reduce(base, fn
      {tok, principal}, acc when is_binary(tok) and is_binary(principal) ->
        t = String.trim(tok)
        p = String.trim(principal)
        if t != "" and p != "", do: Map.put(acc, t, p), else: acc

      _, acc ->
        acc
    end)
  end

  defp parse_tokens_json(raw) when is_binary(raw) and raw != "" do
    case Jason.decode(raw) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp parse_tokens_json(_), do: %{}

  defp extract_token(conn) do
    case get_req_header(conn, "authorization") do
      [header | _] ->
        case parse_bearer(header) do
          {:ok, token} -> {:ok, token, nil}
          :error -> extract_ws_protocol_token(conn)
        end

      [] ->
        extract_ws_protocol_token(conn)
    end
  end

  defp parse_bearer(header) when is_binary(header) do
    case String.split(String.trim(header), ~r/\s+/, parts: 2) do
      [scheme, token] ->
        if String.downcase(scheme) == "bearer" and String.trim(token) != "" do
          {:ok, String.trim(token)}
        else
          :error
        end

      _ ->
        :error
    end
  end

  defp extract_ws_protocol_token(conn) do
    protocols =
      conn
      |> get_req_header("sec-websocket-protocol")
      |> Enum.flat_map(&String.split(&1, ","))
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    bearer_token =
      Enum.find_value(protocols, fn proto ->
        cond do
          String.starts_with?(proto, "bearer-b64.") ->
            encoded = String.replace_prefix(proto, "bearer-b64.", "")

            case Base.url_decode64(encoded, padding: false) do
              {:ok, decoded} when decoded != "" -> decoded
              _ -> nil
            end

          String.starts_with?(proto, "bearer.") ->
            token = String.replace_prefix(proto, "bearer.", "")
            if token != "", do: token, else: nil

          true ->
            nil
        end
      end)

    if is_binary(bearer_token) do
      negotiated = if "ox-v0" in protocols, do: "ox-v0", else: nil
      {:ok, bearer_token, negotiated}
    else
      :error
    end
  end

  # Compare against every configured token without short-circuiting.
  defp verify_token(candidate, tokens) do
    Enum.reduce(tokens, :error, fn {expected, principal}, acc ->
      if Plug.Crypto.secure_compare(candidate, expected) do
        {:ok, principal}
      else
        acc
      end
    end)
  end

  defp reject(conn, error_code) do
    body = Jason.encode!(%{"ok" => false, "error" => error_code})

    conn
    |> put_resp_header("www-authenticate", ~s(Bearer realm="ox-runtime"))
    |> put_resp_content_type("application/json")
    |> send_resp(401, body)
    |> halt()
  end
end
