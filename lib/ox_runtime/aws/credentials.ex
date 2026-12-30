defmodule OxRuntime.Aws.Credentials do
  @moduledoc """
  Host-only AWS credential provider supporting the Kubernetes pod IAM chain:

  1. Explicit environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`)
  2. EKS Pod Identity / ECS container credentials (`AWS_CONTAINER_CREDENTIALS_FULL_URI` or relative URI)
  3. IRSA (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` via STS `AssumeRoleWithWebIdentity`)
  4. EC2 IMDSv2 fallback (`169.254.169.254`)

  Credentials are cached in the BEAM host and **never** exposed to WASM guests.
  """

  use GenServer

  @refresh_buffer_sec 120
  @negative_cache_sec 10

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @spec fetch(keyword()) :: {:ok, map()} | {:error, term()}
  def fetch(opts \\ []) do
    server = Keyword.get(opts, :server, __MODULE__)

    case Application.get_env(:ox_runtime, :aws_credentials_provider) do
      nil -> GenServer.call(server, :fetch, 15_000)
      mod when is_atom(mod) -> mod.fetch()
    end
  end

  @spec default_region() :: String.t()
  def default_region do
    Application.get_env(:ox_runtime, :aws_region) ||
      System.get_env("AWS_REGION") ||
      System.get_env("AWS_DEFAULT_REGION") ||
      "us-east-1"
  end

  @impl true
  def init(_opts) do
    {:ok, %{creds: nil, expires_at: 0, last_error: nil, retry_after: 0}}
  end

  @impl true
  def handle_call(:fetch, _from, %{creds: creds, expires_at: exp} = state) do
    now = System.system_time(:second)

    cond do
      creds != nil and (exp == :never or exp - @refresh_buffer_sec > now) ->
        {:reply, {:ok, creds}, state}

      state.last_error != nil and now < state.retry_after ->
        {:reply, {:error, state.last_error}, state}

      true ->
        case resolve_chain() do
          {:ok, new_creds, new_exp} ->
            {:reply, {:ok, new_creds},
             %{state | creds: new_creds, expires_at: new_exp, last_error: nil, retry_after: 0}}

          {:error, reason} ->
            next_state =
              if imds_failure?(reason) do
                %{state | last_error: reason, retry_after: now + @negative_cache_sec}
              else
                state
              end

            {:reply, {:error, reason}, next_state}
        end
    end
  end

  defp imds_failure?({:imds_unavailable, _}), do: true
  defp imds_failure?({:imds_error, _}), do: true
  defp imds_failure?(_), do: false

  defp resolve_chain do
    cond do
      env_creds = from_env() ->
        {:ok, env_creds, :never}

      uri = non_empty_env("AWS_CONTAINER_CREDENTIALS_FULL_URI") ->
        from_container_uri(uri)

      rel = non_empty_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") ->
        from_container_uri("http://169.254.170.2" <> rel)

      token_file = non_empty_env("AWS_WEB_IDENTITY_TOKEN_FILE") ->
        role_arn = non_empty_env("AWS_ROLE_ARN")
        from_web_identity(token_file, role_arn)

      true ->
        from_imdsv2()
    end
  end

  defp non_empty_env(var) do
    case System.get_env(var) do
      val when is_binary(val) ->
        case String.trim(val) do
          "" -> nil
          trimmed -> trimmed
        end

      _ ->
        nil
    end
  end

  defp from_env do
    ak = non_empty_env("AWS_ACCESS_KEY_ID")
    sk = non_empty_env("AWS_SECRET_ACCESS_KEY")

    if is_binary(ak) and is_binary(sk) do
      %{
        access_key_id: ak,
        secret_access_key: sk,
        session_token: non_empty_env("AWS_SESSION_TOKEN")
      }
    else
      nil
    end
  end

  defp from_container_uri(uri) do
    with {:ok, headers} <- container_auth_headers() do
      http_opts = [timeout: 5_000, connect_timeout: 3_000]

      http_opts =
        if String.starts_with?(uri, "https://") do
          Keyword.put(http_opts, :ssl, ssl_opts())
        else
          http_opts
        end

      case :httpc.request(:get, {String.to_charlist(uri), headers}, http_opts, []) do
        {:ok, {{_, 200, _}, _hdrs, body}} ->
          parse_creds_json(IO.iodata_to_binary(body))

        {:ok, {{_, status, _}, _hdrs, body}} ->
          {:error, {:container_creds_http_error, status, IO.iodata_to_binary(body)}}

        {:error, reason} ->
          {:error, {:container_creds_error, reason}}
      end
    end
  end

  defp container_auth_headers do
    cond do
      token_file = System.get_env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") ->
        case File.read(token_file) do
          {:ok, tok} -> {:ok, [{~c"authorization", String.to_charlist(String.trim(tok))}]}
          {:error, reason} -> {:error, {:token_file_read_error, reason}}
        end

      tok = System.get_env("AWS_CONTAINER_AUTHORIZATION_TOKEN") ->
        {:ok, [{~c"authorization", String.to_charlist(tok)}]}

      true ->
        {:ok, []}
    end
  end

  defp from_web_identity(_token_file, nil), do: {:error, :missing_aws_role_arn}

  defp from_web_identity(token_file, role_arn) do
    with {:ok, raw_token} <- File.read(token_file) do
      token = String.trim(raw_token)
      region = default_region()
      endpoint = "https://sts.#{region}.amazonaws.com/"
      session_name = "ox-runtime-#{System.system_time(:second)}"

      query =
        URI.encode_query(%{
          "Action" => "AssumeRoleWithWebIdentity",
          "Version" => "2011-06-15",
          "RoleArn" => role_arn,
          "RoleSessionName" => session_name,
          "WebIdentityToken" => token
        })

      headers = []
      http_opts = [timeout: 8_000, connect_timeout: 5_000, ssl: ssl_opts()]

      case :httpc.request(
             :post,
             {String.to_charlist(endpoint), headers, ~c"application/x-www-form-urlencoded",
              query},
             http_opts,
             []
           ) do
        {:ok, {{_, 200, _}, _hdrs, body}} ->
          parse_sts_xml(IO.iodata_to_binary(body))

        {:ok, {{_, status, _}, _hdrs, body}} ->
          {:error, {:irsa_sts_http_error, status, IO.iodata_to_binary(body)}}

        {:error, reason} ->
          {:error, {:irsa_sts_error, reason}}
      end
    end
  end

  defp from_imdsv2 do
    token_url = ~c"http://169.254.169.254/latest/api/token"
    token_headers = [{~c"x-aws-ec2-metadata-token-ttl-seconds", ~c"21600"}]
    opts = [timeout: 2_000, connect_timeout: 1_000]

    with {:ok, {{_, 200, _}, _h, token_body}} <-
           :httpc.request(:put, {token_url, token_headers, ~c"text/plain", ""}, opts, []),
         token = token_body |> IO.iodata_to_binary() |> String.trim(),
         meta_headers = [{~c"x-aws-ec2-metadata-token", String.to_charlist(token)}],
         {:ok, {{_, 200, _}, _h2, role_body}} <-
           :httpc.request(
             :get,
             {~c"http://169.254.169.254/latest/meta-data/iam/security-credentials/",
              meta_headers},
             opts,
             []
           ),
         role = role_body |> IO.iodata_to_binary() |> String.trim(),
         creds_url =
           String.to_charlist(
             "http://169.254.169.254/latest/meta-data/iam/security-credentials/#{role}"
           ),
         {:ok, {{_, 200, _}, _h3, creds_body}} <-
           :httpc.request(:get, {creds_url, meta_headers}, opts, []) do
      parse_creds_json(IO.iodata_to_binary(creds_body))
    else
      {:error, reason} -> {:error, {:imds_unavailable, reason}}
      other -> {:error, {:imds_error, other}}
    end
  end

  defp parse_creds_json(json) do
    case Jason.decode(json) do
      {:ok, %{"AccessKeyId" => ak, "SecretAccessKey" => sk} = data} ->
        creds = %{
          access_key_id: ak,
          secret_access_key: sk,
          session_token: Map.get(data, "Token")
        }

        exp = parse_expiration(Map.get(data, "Expiration"))
        {:ok, creds, exp}

      {:ok, other} ->
        {:error, {:invalid_creds_payload, other}}

      {:error, reason} ->
        {:error, {:invalid_creds_json, reason}}
    end
  end

  defp parse_sts_xml(xml) do
    ak = extract_xml_tag(xml, "AccessKeyId")
    sk = extract_xml_tag(xml, "SecretAccessKey")
    token = extract_xml_tag(xml, "SessionToken")
    exp = parse_expiration(extract_xml_tag(xml, "Expiration"))

    if ak && sk do
      {:ok, %{access_key_id: ak, secret_access_key: sk, session_token: token}, exp}
    else
      {:error, {:invalid_sts_xml, String.slice(xml, 0, 300)}}
    end
  end

  defp extract_xml_tag(xml, tag) do
    case Regex.run(~r/<#{tag}>([^<]+)<\/#{tag}>/, xml) do
      [_, value] -> String.trim(value)
      _ -> nil
    end
  end

  defp parse_expiration(nil), do: System.system_time(:second) + 900

  defp parse_expiration(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, dt, _} -> DateTime.to_unix(dt, :second)
      _ -> System.system_time(:second) + 900
    end
  end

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
