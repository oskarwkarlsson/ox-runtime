defmodule OxRuntime.EgressAndAwsTest do
  use ExUnit.Case, async: false

  alias OxRuntime.Aws.SigV4
  alias OxRuntime.Egress.{AwsClient, HttpClient}
  alias OxRuntime.HealthServer
  alias OxRuntime.LlmProvider.OpenAI
  alias OxRuntime.Wasm.Runner

  @echo_wasm Path.expand(
               "../guests/echo_agent/target/wasm32-unknown-unknown/release/echo_agent.wasm",
               __DIR__
             )

  defmodule MockAwsCreds do
    def fetch do
      {:ok,
       %{
         access_key_id: "AKIAEXAMPLEROLE",
         secret_access_key: "secret-never-leaves-host",
         session_token: "tok-pod-iam"
       }}
    end
  end

  defp start_mock_http(handler_fn) do
    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)

    pid =
      spawn_link(fn ->
        accept_mock(listen, handler_fn)
      end)

    on_exit(fn ->
      :gen_tcp.close(listen)
      if Process.alive?(pid), do: Process.exit(pid, :kill)
    end)

    port
  end

  defp accept_mock(listen, handler_fn) do
    case :gen_tcp.accept(listen) do
      {:ok, sock} ->
        case :gen_tcp.recv(sock, 0, 2_000) do
          {:ok, req} ->
            {status, headers, body} = handler_fn.(req)

            hdr_lines =
              Enum.map_join(headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

            resp =
              "HTTP/1.1 #{status}\r\n#{hdr_lines}content-length: #{byte_size(body)}\r\nconnection: close\r\n\r\n#{body}"

            _ = :gen_tcp.send(sock, resp)

          _ ->
            :ok
        end

        :gen_tcp.close(sock)
        accept_mock(listen, handler_fn)

      {:error, :closed} ->
        :ok
    end
  end

  test "SSRF filter blocks IMDS, EKS Pod Identity, loopback, and private IPs" do
    assert HttpClient.blocked_ip?({169, 254, 169, 254})
    assert HttpClient.blocked_ip?({169, 254, 170, 23})
    assert HttpClient.blocked_ip?({127, 0, 0, 1})
    assert HttpClient.blocked_ip?({10, 0, 0, 1})
    assert HttpClient.blocked_ip?({172, 16, 0, 5})
    assert HttpClient.blocked_ip?({192, 168, 1, 10})
    assert HttpClient.blocked_ip?({0, 0, 0, 0, 0, 0, 0, 1})
    assert HttpClient.blocked_ip?({0, 0, 0, 0, 0, 0xFFFF, 0xA9FE, 0xA9FE})
    refute HttpClient.blocked_ip?({93, 184, 216, 34})
  end

  test "http.request enforces allowlist, method, path prefix, SSRF, and no redirects" do
    # 1. Host not in allowlist
    assert {:error, %{"status" => "denied", "reason" => reason}} =
             HttpClient.execute(%{"url" => "https://evil.example.com/"}, %{
               "allow_hosts" => ["api.openai.com"]
             })

    assert reason =~ "not in allow_hosts"

    # 2. Metadata IP blocked by SSRF even when host enables plain HTTP and host is in allow_hosts
    Application.put_env(:ox_runtime, :allow_insecure_http, true)

    on_exit(fn ->
      Application.put_env(:ox_runtime, :allow_insecure_http, false)
      Application.put_env(:ox_runtime, :allow_private_ips, false)
    end)

    assert {:error, %{"status" => "denied", "reason" => ssrf_reason}} =
             HttpClient.execute(
               %{"url" => "http://169.254.169.254/latest/meta-data/"},
               %{"allow_hosts" => ["169.254.169.254"]}
             )

    assert ssrf_reason =~ "SSRF"

    # 3. Disallowed method
    assert {:error, %{"status" => "denied", "reason" => method_reason}} =
             HttpClient.execute(
               %{"method" => "DELETE", "url" => "https://api.example.com/v1/x"},
               %{"allow_hosts" => ["api.example.com"], "allow_methods" => ["GET"]}
             )

    assert method_reason =~ "method DELETE"

    # 4. Disallowed path prefix + path traversal bypass blocked
    assert {:error, %{"status" => "denied", "reason" => path_reason}} =
             HttpClient.execute(
               %{"url" => "https://api.example.com/admin/secret"},
               %{
                 "allow_hosts" => ["api.example.com"],
                 "allow_path_prefixes" => ["/v1/"]
               }
             )

    assert path_reason =~ "allow_path_prefixes"

    for bad_url <- [
          "https://api.example.com/v1/../../admin/secret",
          "https://api.example.com/v1/%2e%2e/admin/secret",
          "https://api.example.com/v1/%2E%2E/admin"
        ] do
      assert {:error, %{"status" => "denied"}} =
               HttpClient.execute(
                 %{"url" => bad_url},
                 %{"allow_hosts" => ["api.example.com"], "allow_path_prefixes" => ["/v1/"]}
               )
    end

    # 5. Live mock server: succeeds, strips set-cookie, does NOT follow 302 to IMDS
    Application.put_env(:ox_runtime, :allow_private_ips, true)

    port =
      start_mock_http(fn req ->
        if String.contains?(req, "GET /redirect ") do
          {"302 Found", [{"location", "http://169.254.169.254/latest/meta-data/"}], ""}
        else
          {"200 OK", [{"set-cookie", "session=secret"}, {"content-type", "text/plain"}],
           "hello-http"}
        end
      end)

    grant = %{
      "allow_hosts" => ["127.0.0.1"],
      "allow_methods" => ["GET"],
      "allow_path_prefixes" => ["/ok", "/redirect"]
    }

    assert {:ok, res} =
             HttpClient.execute(%{"url" => "http://127.0.0.1:#{port}/ok"}, grant)

    assert res["http_status"] == 200
    assert res["body"] == "hello-http"
    refute Map.has_key?(res["headers"], "set-cookie")

    # Redirect must NOT be followed
    assert {:ok, redir} =
             HttpClient.execute(%{"url" => "http://127.0.0.1:#{port}/redirect"}, grant)

    assert redir["http_status"] == 302

    # Response size cap
    assert {:error, %{"status" => "error", "reason" => size_reason}} =
             HttpClient.execute(
               %{"url" => "http://127.0.0.1:#{port}/ok"},
               Map.put(grant, "max_response_bytes", 4)
             )

    assert size_reason =~ "max_response_bytes"
  end

  test "SigV4 signs deterministically and includes session token" do
    uri = URI.parse("https://my-bucket.s3.us-east-1.amazonaws.com/prefix/file.txt?list-type=2")
    dt = ~U[2026-12-29 08:00:00Z]

    headers =
      SigV4.sign(
        "GET",
        uri,
        [],
        "",
        "s3",
        "us-east-1",
        %{
          access_key_id: "AKIAEXAMPLE",
          secret_access_key: "secret123",
          session_token: "sess-tok"
        },
        dt
      )
      |> Map.new()

    assert headers["x-amz-date"] == "20261229T080000Z"
    assert headers["x-amz-security-token"] == "sess-tok"

    assert headers["x-amz-content-sha256"] ==
             Base.encode16(:crypto.hash(:sha256, ""), case: :lower)

    assert headers["authorization"] =~
             "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261229/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature="

    # S3 SigV4 must NOT double-encode already percent-encoded paths
    uri_enc = URI.parse("https://my-bucket.s3.us-east-1.amazonaws.com/dir/hello%20world.txt")

    h1 =
      SigV4.sign(
        "GET",
        uri_enc,
        [],
        "",
        "s3",
        "us-east-1",
        %{access_key_id: "AK", secret_access_key: "SK"},
        dt
      )
      |> Map.new()

    uri_raw = URI.parse("https://my-bucket.s3.us-east-1.amazonaws.com/dir/hello%20world.txt")

    h2 =
      SigV4.sign(
        "GET",
        uri_raw,
        [],
        "",
        "s3",
        "us-east-1",
        %{access_key_id: "AK", secret_access_key: "SK"},
        dt
      )
      |> Map.new()

    assert h1["authorization"] == h2["authorization"]
  end

  test "aws.request blocks path traversal, virtual-hosted S3 wildcard bypass, and enforces allow_targets/allow_actions" do
    grant = %{
      "allow_services" => ["s3", "dynamodb", "sqs"],
      "allow_regions" => ["us-east-1"],
      "allow_methods" => ["GET", "POST"],
      "allow_path_prefixes" => ["/bucket/agent-1/"],
      "allow_targets" => ["DynamoDB_20120810.Get*"],
      "allow_actions" => ["ReceiveMessage"]
    }

    # Path traversal rejected
    assert {:error, %{"status" => "denied"}} =
             AwsClient.execute(
               %{
                 "service" => "s3",
                 "region" => "us-east-1",
                 "path" => "/bucket/agent-1/../../other/secret"
               },
               grant
             )

    # Arbitrary virtual-hosted S3 bucket rejected by default
    assert {:error, %{"status" => "denied", "reason" => host_reason}} =
             AwsClient.execute(
               %{
                 "service" => "s3",
                 "region" => "us-east-1",
                 "host" => "other-bucket.s3.us-east-1.amazonaws.com",
                 "path" => "/bucket/agent-1/x"
               },
               Map.drop(grant, ["allow_targets", "allow_actions"])
             )

    assert host_reason =~ "not allowed"

    # Disallowed DynamoDB target rejected
    assert {:error, %{"status" => "denied"}} =
             AwsClient.execute(
               %{
                 "service" => "dynamodb",
                 "region" => "us-east-1",
                 "method" => "POST",
                 "path" => "/bucket/agent-1/",
                 "headers" => %{"x-amz-target" => "DynamoDB_20120810.DeleteTable"}
               },
               Map.delete(grant, "allow_actions")
             )

    # Disallowed SQS action rejected
    assert {:error, %{"status" => "denied"}} =
             AwsClient.execute(
               %{
                 "service" => "sqs",
                 "region" => "us-east-1",
                 "method" => "POST",
                 "path" => "/bucket/agent-1/",
                 "body" => "Action=DeleteQueue&Version=2012-11-05"
               },
               Map.delete(grant, "allow_targets")
             )
  end

  test "Policy.clamp_spec enforces host ceilings and strips host-only flags" do
    spec = %{
      "limits" => %{
        "max_memory_bytes" => 9_999_999_999,
        "max_fuel_per_step" => 999_999_999_999,
        "max_step_wall_ms" => 999_999
      },
      "capabilities" => %{
        "http.request" => %{
          "allow_hosts" => ["api.example.com"],
          "allow_private_ips" => true,
          "allow_insecure_http" => true
        }
      }
    }

    assert {:ok, clamped} = OxRuntime.Policy.clamp_spec(spec)
    assert clamped["limits"]["max_memory_bytes"] == 134_217_728
    assert clamped["limits"]["max_fuel_per_step"] == 200_000_000
    assert clamped["limits"]["max_step_wall_ms"] == 5_000
    refute Map.has_key?(clamped["capabilities"]["http.request"], "allow_private_ips")
    refute Map.has_key?(clamped["capabilities"]["http.request"], "allow_insecure_http")
  end

  test "aws.request enforces service/region/method/path and signs with pod IAM creds" do
    parent = self()

    port =
      start_mock_http(fn req ->
        send(parent, {:aws_raw_req, req})
        {"200 OK", [{"content-type", "text/plain"}], "s3-object-data"}
      end)

    prev_creds = Application.get_env(:ox_runtime, :aws_credentials_provider)
    prev_ep = Application.get_env(:ox_runtime, :aws_endpoint_override)
    Application.put_env(:ox_runtime, :aws_credentials_provider, MockAwsCreds)
    Application.put_env(:ox_runtime, :aws_endpoint_override, "http://127.0.0.1:#{port}")

    on_exit(fn ->
      if prev_creds,
        do: Application.put_env(:ox_runtime, :aws_credentials_provider, prev_creds),
        else: Application.delete_env(:ox_runtime, :aws_credentials_provider)

      if prev_ep,
        do: Application.put_env(:ox_runtime, :aws_endpoint_override, prev_ep),
        else: Application.delete_env(:ox_runtime, :aws_endpoint_override)
    end)

    grant = %{
      "allow_services" => ["s3"],
      "allow_regions" => ["us-east-1"],
      "allow_methods" => ["GET"],
      "allow_path_prefixes" => ["/bucket/agent-1/"]
    }

    # Denied service
    assert {:error, %{"status" => "denied"}} =
             AwsClient.execute(
               %{"service" => "iam", "region" => "us-east-1", "path" => "/"},
               grant
             )

    # Denied path prefix
    assert {:error, %{"status" => "denied"}} =
             AwsClient.execute(
               %{"service" => "s3", "region" => "us-east-1", "path" => "/bucket/other/secret"},
               grant
             )

    # Allowed request succeeds with SigV4 header & token, never returning creds to caller
    assert {:ok, res} =
             AwsClient.execute(
               %{
                 "service" => "s3",
                 "region" => "us-east-1",
                 "path" => "/bucket/agent-1/note.txt"
               },
               grant
             )

    assert res["http_status"] == 200
    assert res["body"] == "s3-object-data"
    refute String.contains?(Jason.encode!(res), "secret-never-leaves-host")

    assert_receive {:aws_raw_req, raw_req}, 1_000
    lower = String.downcase(raw_req)
    assert lower =~ "authorization: aws4-hmac-sha256"
    assert lower =~ "x-amz-security-token: tok-pod-iam"
  end

  test "OpenAI SSE line parser extracts incremental deltas and usage" do
    acc = %{buffer: "", text_parts: [], model: "gpt-4o-mini", input_tokens: 0, output_tokens: 0}
    parent = self()
    emit = fn d -> send(parent, {:delta, d}) end

    acc =
      OpenAI.process_sse_line(
        ~s(data: {"model":"gpt-4o-mini","choices":[{"delta":{"content":"Hello "}}]}),
        acc,
        emit
      )

    acc =
      OpenAI.process_sse_line(
        ~s(data: {"model":"gpt-4o-mini","choices":[{"delta":{"content":"world"}}]}),
        acc,
        emit
      )

    acc =
      OpenAI.process_sse_line(
        ~s(data: {"usage":{"prompt_tokens":15,"completion_tokens":4},"choices":[]}),
        acc,
        emit
      )

    acc = OpenAI.process_sse_line("data: [DONE]", acc, emit)

    assert_received {:delta, "Hello "}
    assert_received {:delta, "world"}
    assert acc.text_parts |> Enum.reverse() |> IO.iodata_to_binary() == "Hello world"
    assert acc.input_tokens == 15
    assert acc.output_tokens == 4
  end

  test "Wasmtime StoreLimits rejects instantiation when memory cap is too small" do
    bytes = File.read!(@echo_wasm)
    # echo_agent requires > 64 KiB initial memory; 64 KiB cap must fail cleanly.
    assert {:error, reason} = Runner.start(bytes, "tiny", %{"max_memory_bytes" => 65_536})
    assert to_string(reason) =~ "memory"
  end

  test "HealthServer serves only /healthz and /readyz" do
    start_supervised!({HealthServer, name: :test_health_srv, port: 0})
    port = HealthServer.port(:test_health_srv)

    assert {:ok, {{_, 200, _}, _, _}} =
             :httpc.request(:get, {~c"http://127.0.0.1:#{port}/healthz", []}, [], [])

    assert {:ok, {{_, 200, _}, _, _}} =
             :httpc.request(:get, {~c"http://127.0.0.1:#{port}/readyz", []}, [], [])

    assert {:ok, {{_, 404, _}, _, _}} =
             :httpc.request(:get, {~c"http://127.0.0.1:#{port}/admin", []}, [], [])
  end
end
