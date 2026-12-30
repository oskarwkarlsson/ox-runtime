defmodule OxRuntime.S3ToolTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, Policy, Presets}
  alias OxRuntime.Egress.S3Client
  alias OxRuntime.LlmProvider.LiteLLM

  defmodule FakePodCreds do
    def fetch do
      {:ok,
       %{
         access_key_id: "ASIATESTKEY12345",
         secret_access_key: "super-secret-pod-iam-key",
         session_token: "FwoGZXIvYXdzEBYaDfakeToken"
       }}
    end
  end

  setup do
    prev_creds = Application.get_env(:ox_runtime, :aws_credentials_provider)
    prev_s3_ep = Application.get_env(:ox_runtime, :s3_endpoint_override)
    prev_default_provider = Application.get_env(:ox_runtime, :default_llm_provider)
    prev_providers = Application.get_env(:ox_runtime, :llm_providers)

    Application.put_env(:ox_runtime, :aws_credentials_provider, FakePodCreds)

    on_exit(fn ->
      restore_app_env(:aws_credentials_provider, prev_creds)
      restore_app_env(:s3_endpoint_override, prev_s3_ep)
      restore_app_env(:default_llm_provider, prev_default_provider)
      restore_app_env(:llm_providers, prev_providers)
    end)

    :ok
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)

  defp unique_name(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  defp start_mock_http_server(handler_fn) do
    {:ok, listen} =
      :gen_tcp.listen(0, [
        :binary,
        packet: :raw,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    {:ok, port} = :inet.port(listen)
    pid = spawn_link(fn -> accept_loop(listen, handler_fn) end)

    on_exit(fn ->
      :gen_tcp.close(listen)
      if Process.alive?(pid), do: Process.exit(pid, :kill)
    end)

    port
  end

  defp accept_loop(listen, handler_fn) do
    case :gen_tcp.accept(listen) do
      {:ok, sock} ->
        raw = read_http_request(sock, "")
        parsed = parse_raw_request(raw)
        {status, headers, resp_body} = handler_fn.(parsed)
        hdr_lines = Enum.map_join(headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

        extra_cl =
          if Enum.any?(headers, fn {k, _} -> String.downcase(k) == "content-length" end) do
            ""
          else
            "content-length: #{byte_size(resp_body)}\r\n"
          end

        body_to_send = if parsed.method == "HEAD", do: "", else: resp_body

        resp =
          "HTTP/1.1 #{status}\r\n#{hdr_lines}#{extra_cl}connection: close\r\n\r\n#{body_to_send}"

        _ = :gen_tcp.send(sock, resp)
        :gen_tcp.close(sock)
        accept_loop(listen, handler_fn)

      {:error, :closed} ->
        :ok
    end
  end

  defp read_http_request(sock, acc) do
    case :gen_tcp.recv(sock, 0, 2_000) do
      {:ok, chunk} ->
        data = acc <> chunk

        case String.split(data, "\r\n\r\n", parts: 2) do
          [head, body] ->
            cl =
              case Regex.run(~r/content-length:\s*(\d+)/i, head) do
                [_, n] -> String.to_integer(n)
                _ -> 0
              end

            if byte_size(body) >= cl, do: data, else: read_http_request(sock, data)

          [_incomplete] ->
            read_http_request(sock, data)
        end

      {:error, _} ->
        acc
    end
  end

  defp parse_raw_request(raw) do
    [head, body] = String.split(raw, "\r\n\r\n", parts: 2)
    [req_line | header_lines] = String.split(head, "\r\n")
    [method, target | _] = String.split(req_line, " ")
    uri = URI.parse(target)

    headers =
      Enum.reduce(header_lines, %{}, fn line, acc ->
        case String.split(line, ":", parts: 2) do
          [k, v] -> Map.put(acc, String.downcase(String.trim(k)), String.trim(v))
          _ -> acc
        end
      end)

    %{method: method, path: uri.path || "/", query: uri.query || "", headers: headers, body: body}
  end

  defp sse_text(text) do
    c1 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{"content" => text}, "finish_reason" => nil}]
        }) <> "\n\n"

    c2 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{}, "finish_reason" => "stop"}],
          "usage" => %{"prompt_tokens" => 14, "completion_tokens" => 7}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], c1 <> c2 <> "data: [DONE]\n\n"}
  end

  defp sse_tool_call(call_id, name, args_map) do
    c1 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [
            %{
              "delta" => %{
                "tool_calls" => [
                  %{
                    "index" => 0,
                    "id" => call_id,
                    "type" => "function",
                    "function" => %{
                      "name" => name,
                      "arguments" => Jason.encode!(args_map)
                    }
                  }
                ]
              },
              "finish_reason" => nil
            }
          ]
        }) <> "\n\n"

    c2 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}],
          "usage" => %{"prompt_tokens" => 20, "completion_tokens" => 14}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], c1 <> c2 <> "data: [DONE]\n\n"}
  end

  defp wait_for_event(agent_id, match_fn, timeout_ms \\ 6_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms

    Stream.repeatedly(fn ->
      OxRuntime.events(agent_id, 0) |> Enum.find(match_fn)
    end)
    |> Enum.find(fn
      nil ->
        if System.monotonic_time(:millisecond) >= deadline do
          true
        else
          Process.sleep(25)
          false
        end

      _found ->
        true
    end)
    |> case do
      true -> nil
      found -> found
    end
  end

  test "S3Client executes SigV4-signed s3.list, s3.head, s3.get (full + range + binary reject), and s3.put" do
    {:ok, uploaded} = Agent.start_link(fn -> %{} end)

    s3_port =
      start_mock_http_server(fn req ->
        # Every single request MUST carry valid Pod IAM SigV4 headers!
        assert String.starts_with?(req.headers["authorization"] || "", "AWS4-HMAC-SHA256 ")
        assert String.contains?(req.headers["authorization"] || "", "/eu-north-1/s3/aws4_request")
        assert req.headers["x-amz-security-token"] == "FwoGZXIvYXdzEBYaDfakeToken"
        assert is_binary(req.headers["x-amz-content-sha256"])

        cond do
          req.method == "GET" and req.path == "/my-lake" and
              String.contains?(req.query, "list-type=2") ->
            xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Name>my-lake</Name>
              <Prefix>warehouse/events/</Prefix>
              <IsTruncated>true</IsTruncated>
              <NextContinuationToken>tok_page_2</NextContinuationToken>
              <Contents>
                <Key>warehouse/events/manifest&amp;v1.json</Key>
                <LastModified>2026-12-29T10:00:00.000Z</LastModified>
                <ETag>"etag-manifest"</ETag>
                <Size>48</Size>
              </Contents>
              <CommonPrefixes>
                <Prefix>warehouse/events/year=2026/</Prefix>
              </CommonPrefixes>
            </ListBucketResult>
            """

            {"200 OK", [{"content-type", "application/xml"}], xml}

          req.method == "HEAD" and req.path == "/my-lake/warehouse/events/manifest.json" ->
            {"200 OK",
             [
               {"content-type", "application/json"},
               {"content-length", "42"},
               {"etag", "\"abc123\""},
               {"last-modified", "Mon, 29 Dec 2026 10:00:00 GMT"}
             ], ""}

          req.method == "HEAD" and req.path == "/my-lake/warehouse/missing.json" ->
            {"404 Not Found", [{"content-length", "0"}], ""}

          req.method == "GET" and req.path == "/my-lake/warehouse/events/manifest.json" ->
            if req.headers["range"] == "bytes=0-4" do
              {"206 Partial Content",
               [{"content-type", "application/json"}, {"content-range", "bytes 0-4/23"}],
               ~s({"ok":)}
            else
              {"200 OK", [{"content-type", "application/json"}, {"etag", "\"abc123\""}],
               ~s({"partition":"year=2026"})}
            end

          req.method == "GET" and req.path == "/my-lake/warehouse/events/year%3D2026/part.parquet" ->
            {"200 OK", [{"content-type", "application/octet-stream"}],
             <<"PAR1", 0, 1, 2, 255, "PAR1">>}

          req.method == "PUT" and req.path == "/my-lake/agent-outputs/summary.json" ->
            Agent.update(uploaded, fn m ->
              Map.put(m, req.path, {req.headers["content-type"], req.body})
            end)

            {"200 OK", [{"etag", "\"put-etag-1\""}], ""}

          true ->
            {"404 Not Found", [{"content-type", "application/xml"}],
             "<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>"}
        end
      end)

    Application.put_env(:ox_runtime, :s3_endpoint_override, "http://127.0.0.1:#{s3_port}")

    grant = %{
      "allow_prefixes" => ["s3://my-lake/warehouse/"],
      "allow_write_prefixes" => ["s3://my-lake/agent-outputs/"],
      "allow_regions" => ["eu-north-1"],
      "max_keys" => 100,
      "max_get_bytes" => 65_536,
      "max_put_bytes" => 1024
    }

    # 1. s3.list parses Hive CommonPrefixes, objects, XML entities, and pagination cleanly
    assert {:ok, list_res} =
             S3Client.execute("s3.list", %{"uri" => "s3://my-lake/warehouse/events/"}, grant)

    assert list_res["status"] == "ok"
    assert list_res["prefixes"] == ["s3://my-lake/warehouse/events/year=2026/"]
    assert [obj] = list_res["objects"]
    assert obj["key"] == "warehouse/events/manifest&v1.json"
    assert obj["size"] == 48
    assert obj["etag"] == "etag-manifest"
    assert list_res["is_truncated"] == true
    assert list_res["next_continuation_token"] == "tok_page_2"

    # 2. s3.head returns metadata & handles 404 cleanly
    assert {:ok, head_res} =
             S3Client.execute(
               "s3.head",
               %{"uri" => "s3://my-lake/warehouse/events/manifest.json"},
               grant
             )

    assert head_res["size"] == 42
    assert head_res["etag"] == "abc123"
    assert head_res["content_type"] == "application/json"

    assert {:ok, %{"status" => "not_found", "http_status" => 404}} =
             S3Client.execute("s3.head", %{"uri" => "s3://my-lake/warehouse/missing.json"}, grant)

    # 3. s3.get reads UTF-8 JSON, supports partial range reads, and rejects Parquet binary with hint
    assert {:ok, get_res} =
             S3Client.execute(
               "s3.get",
               %{"uri" => "s3://my-lake/warehouse/events/manifest.json"},
               grant
             )

    assert get_res["body"] == ~s({"partition":"year=2026"})
    assert get_res["partial"] == false

    assert {:ok, partial_res} =
             S3Client.execute(
               "s3.get",
               %{
                 "uri" => "s3://my-lake/warehouse/events/manifest.json",
                 "offset" => 0,
                 "length" => 5
               },
               grant
             )

    assert partial_res["partial"] == true
    assert partial_res["body"] == ~s({"ok":)

    assert {:error, %{"status" => "error", "reason" => parquet_hint}} =
             S3Client.execute(
               "s3.get",
               %{"uri" => "s3://my-lake/warehouse/events/year=2026/part.parquet"},
               grant
             )

    assert String.contains?(parquet_hint, "duckdb_query")

    # 4. s3.put uploads JSON cleanly inside allow_write_prefixes and enforces max_put_bytes
    assert {:ok, put_res} =
             S3Client.execute(
               "s3.put",
               %{
                 "uri" => "s3://my-lake/agent-outputs/summary.json",
                 "body" => %{"total_usd" => 475}
               },
               grant
             )

    assert put_res["status"] == "ok"
    assert put_res["etag"] == "put-etag-1"

    assert {"application/json", ~s({"total_usd":475})} =
             Agent.get(uploaded, &Map.get(&1, "/my-lake/agent-outputs/summary.json"))

    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.put",
               %{
                 "uri" => "s3://my-lake/agent-outputs/huge.txt",
                 "body" => String.duplicate("x", 2_000)
               },
               grant
             )

    # 5. Prefix, write-prefix, traversal, and region enforcement
    assert {:error, %{"status" => "denied"}} =
             S3Client.execute("s3.list", %{"uri" => "s3://my-lake-evil/warehouse/"}, grant)

    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.get",
               %{"uri" => "s3://my-lake/warehouse/../secrets/k.txt"},
               grant
             )

    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.put",
               %{"uri" => "s3://my-lake/warehouse/cannot-write-here.txt", "body" => "nope"},
               grant
             )

    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.list",
               %{"uri" => "s3://my-lake/warehouse/", "region" => "us-west-2"},
               grant
             )
  end

  test "Policy clamps s3 capability and CapabilityProxy enforces strict read/write prefix & approval attenuation" do
    {:ok, clamped} =
      Policy.clamp_spec(%{
        "name" => "greedy-s3",
        "capabilities" => %{
          "s3" => %{
            "allow_prefixes" => ["s3://lake/raw/"],
            "s3_endpoint" => "http://169.254.169.254",
            "max_keys" => 999_999,
            "max_get_bytes" => 999_999_999,
            "max_put_bytes" => 999_999_999,
            "max_timeout_ms" => 999_999
          }
        }
      })

    s3 = clamped["capabilities"]["s3"]
    refute Map.has_key?(s3, "s3_endpoint")
    assert s3["max_keys"] == 1_000
    assert s3["max_get_bytes"] == 4 * 1024 * 1024
    assert s3["max_put_bytes"] == 10 * 1024 * 1024
    assert s3["max_timeout_ms"] == 30_000

    parent_caps = %{
      "s3" => %{
        "allow_prefixes" => ["s3://company-lake/warehouse/"],
        "allow_write_prefixes" => ["s3://company-lake/outputs/"],
        "allow_regions" => ["eu-north-1"],
        "max_keys" => 200,
        "max_get_bytes" => 524_288,
        "max_put_bytes" => 1_048_576
      },
      "approval.required_for" => ["s3.put"]
    }

    # Read-only child (no allow_write_prefixes) does not hold s3.put, so needs no s3.put approval gate
    assert CapabilityProxy.attenuate_ok?(parent_caps, %{
             "s3" => %{
               "allow_prefixes" => ["s3://company-lake/warehouse/events/"],
               "allow_regions" => ["eu-north-1"],
               "max_keys" => 50,
               "max_get_bytes" => 65_536
             }
           })

    # Write-enabled child MUST preserve s3.put approval gate and narrow write prefix
    assert CapabilityProxy.attenuate_ok?(parent_caps, %{
             "s3" => %{
               "allow_prefixes" => ["s3://company-lake/warehouse/events/"],
               "allow_write_prefixes" => ["s3://company-lake/outputs/team-a/"],
               "allow_regions" => ["eu-north-1"],
               "max_keys" => 50,
               "max_put_bytes" => 65_536
             },
             "approval.required_for" => ["s3.put"]
           })

    # Escalation: write-enabled child dropping s3.put approval gate is rejected
    refute CapabilityProxy.attenuate_ok?(parent_caps, %{
             "s3" => %{
               "allow_prefixes" => ["s3://company-lake/warehouse/events/"],
               "allow_write_prefixes" => ["s3://company-lake/outputs/team-a/"],
               "allow_regions" => ["eu-north-1"]
             }
           })

    # Escalation: child write prefix escaping parent write prefix is rejected
    refute CapabilityProxy.attenuate_ok?(parent_caps, %{
             "s3" => %{
               "allow_prefixes" => ["s3://company-lake/warehouse/"],
               "allow_write_prefixes" => ["s3://company-lake/"],
               "allow_regions" => ["eu-north-1"]
             },
             "approval.required_for" => ["s3.put"]
           })
  end

  test "End-to-end data-analyst agent browses S3 via s3_list, reads JSON via s3_get, and writes approval-gated report via s3_put" do
    {:ok, uploaded} = Agent.start_link(fn -> nil end)

    s3_port =
      start_mock_http_server(fn req ->
        cond do
          req.method == "GET" and req.path == "/demo-lake" ->
            xml = """
            <ListBucketResult>
              <CommonPrefixes><Prefix>data/year=2026/</Prefix></CommonPrefixes>
              <Contents><Key>data/readme.txt</Key><Size>18</Size><ETag>"r1"</ETag></Contents>
              <IsTruncated>false</IsTruncated>
            </ListBucketResult>
            """

            {"200 OK", [{"content-type", "application/xml"}], xml}

          req.method == "GET" and req.path == "/demo-lake/data/readme.txt" ->
            {"200 OK", [{"content-type", "text/plain"}], "Hive lake ready!\n"}

          req.method == "PUT" and req.path == "/demo-lake/reports/daily.md" ->
            Agent.update(uploaded, fn _ -> req.body end)
            {"200 OK", [{"etag", "\"rep-1\""}], ""}

          true ->
            {"404 Not Found", [], ""}
        end
      end)

    Application.put_env(:ox_runtime, :s3_endpoint_override, "http://127.0.0.1:#{s3_port}")

    {:ok, counter} = Agent.start_link(fn -> 0 end)

    llm_port =
      start_mock_http_server(fn _req ->
        n = Agent.get_and_update(counter, fn c -> {c + 1, c + 1} end)

        case n do
          1 ->
            sse_tool_call("tc_s3_1", "s3_list", %{"uri" => "s3://demo-lake/data/"})

          2 ->
            sse_tool_call("tc_s3_2", "s3_get", %{"uri" => "s3://demo-lake/data/readme.txt"})

          3 ->
            sse_tool_call("tc_s3_3", "s3_put", %{
              "uri" => "s3://demo-lake/reports/daily.md",
              "body" => "# Daily Report\nStatus: Hive lake ready!",
              "content_type" => "text/markdown"
            })

          _ ->
            sse_text(
              "Explored s3://demo-lake/data/ and uploaded report to s3://demo-lake/reports/daily.md."
            )
        end
      end)

    Application.put_env(:ox_runtime, :default_llm_provider, "litellm")

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" =>
        {LiteLLM,
         base_url: "http://127.0.0.1:#{llm_port}", api_key: "sk-test", model: "gpt-4o-mini"}
    })

    name = unique_name("s3-analyst")

    assert {:ok, {spec, init}} =
             Presets.build(%{
               "name" => name,
               "preset" => "data-analyst",
               "allow_s3_prefixes" => ["s3://demo-lake/data/"],
               "allow_s3_write_prefixes" => ["s3://demo-lake/reports/"],
               "allow_regions" => ["eu-north-1"]
             })

    assert "s3_list" in init["enabled_tools"]
    assert "s3_head" in init["enabled_tools"]
    assert "s3_get" in init["enabled_tools"]
    assert "s3_put" in init["enabled_tools"]
    assert "s3.put" in spec["capabilities"]["approval.required_for"]

    {:ok, agent_id} = OxRuntime.spawn_agent(spec, init)

    :ok =
      OxRuntime.send_message(agent_id, %{
        "from" => "operator:local",
        "kind" => "chat.message",
        "body" => %{"text" => "List data, read readme, and write a daily report."}
      })

    # s3_list and s3_get run automatically; s3_put pauses at approval.requested!
    approval_ev =
      wait_for_event(agent_id, fn ev ->
        ev["kind"] == "approval.requested" and get_in(ev, ["payload", "kind"]) == "s3.put"
      end)

    assert approval_ev != nil
    eff_id = get_in(approval_ev, ["payload", "effect_id"])
    assert Agent.get(uploaded, & &1) == nil

    # Operator approves s3.put
    :ok = OxRuntime.resolve_approval(agent_id, eff_id, "allow_once", "operator:local")

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               String.contains?(get_in(ev, ["payload", "body", "text"]) || "", "reports/daily.md")
           end) != nil

    assert Agent.get(uploaded, & &1) == "# Daily Report\nStatus: Hive lake ready!"
    :ok = OxRuntime.stop_agent(agent_id)
  end

  test "S3Client filters sibling prefixes on s3.list, encodes RFC 3986 spaces, handles 206 UTF-8 split, XML numeric entities, and normalizes transport/SSRF errors" do
    {:ok, captured_queries} = Agent.start_link(fn -> [] end)

    s3_port =
      start_mock_http_server(fn req ->
        Agent.update(captured_queries, fn acc -> [req.query | acc] end)

        cond do
          req.method == "GET" and req.path == "/my-lake" and
              String.contains?(req.query, "list-type=2") ->
            xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <IsTruncated>false</IsTruncated>
              <CommonPrefixes><Prefix>warehouse/my data/</Prefix></CommonPrefixes>
              <CommonPrefixes><Prefix>warehouse-secrets/private/</Prefix></CommonPrefixes>
              <Contents>
                <Key>warehouse/it&#39;s_ok&#x26;good.json</Key>
                <Size>12</Size>
                <ETag>"e1"</ETag>
              </Contents>
              <Contents>
                <Key>warehouse-secrets/api_keys.txt</Key>
                <Size>99</Size>
                <ETag>"e2"</ETag>
              </Contents>
            </ListBucketResult>
            """

            {"200 OK", [{"content-type", "application/xml"}], xml}

          req.method == "GET" and req.path == "/my-lake/warehouse/emoji.txt" ->
            # Slice right in the middle of the 4-byte UTF-8 rocket emoji 🚀 (<<240, 159, 154, 128>>)
            partial_bytes = <<"hello ", 240, 159>>

            {"206 Partial Content",
             [{"content-type", "text/plain"}, {"content-range", "bytes 0-7/10"}], partial_bytes}

          req.method == "GET" and req.path == "/my-lake/warehouse/big.txt" ->
            {"200 OK", [{"content-type", "text/plain"}], String.duplicate("a", 2_000)}

          true ->
            {"404 Not Found", [], ""}
        end
      end)

    Application.put_env(:ox_runtime, :s3_endpoint_override, "http://127.0.0.1:#{s3_port}")

    # Grant WITHOUT trailing slash on prefix: must still NOT leak `warehouse-secrets/`!
    grant = %{
      "allow_prefixes" => ["s3://my-lake/warehouse"],
      "allow_regions" => ["eu-north-1"],
      "max_get_bytes" => 100
    }

    assert {:ok, list_res} =
             S3Client.execute("s3.list", %{"uri" => "s3://my-lake/warehouse/my data/"}, grant)

    # Sibling prefix & sibling object are strictly filtered out
    assert list_res["prefixes"] == ["s3://my-lake/warehouse/my data/"]
    assert Enum.map(list_res["objects"], & &1["key"]) == ["warehouse/it's_ok&good.json"]

    # Query string uses RFC 3986 `%20`, never `+`, matching SigV4 canonical query string
    [last_q | _] = Agent.get(captured_queries, & &1)
    assert String.contains?(last_q, "my%20data")
    refute String.contains?(last_q, "+")

    # Partial 206 read slicing mid-UTF-8 multibyte rune trims trailing partial bytes cleanly
    assert {:ok, emoji_res} =
             S3Client.execute(
               "s3.get",
               %{"uri" => "s3://my-lake/warehouse/emoji.txt", "offset" => 0, "length" => 8},
               grant
             )

    assert emoji_res["partial"] == true
    assert emoji_res["body"] == "hello "

    # Oversized GET returns actionable hint referencing offset/length & max_get_bytes
    assert {:error, %{"status" => "denied", "reason" => big_reason}} =
             S3Client.execute("s3.get", %{"uri" => "s3://my-lake/warehouse/big.txt"}, grant)

    assert String.contains?(big_reason, "max_get_bytes")

    # Empty allow_regions fails closed; malformed region denied
    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.list",
               %{"uri" => "s3://my-lake/warehouse/"},
               Map.put(grant, "allow_regions", [])
             )

    assert {:error, %{"status" => "denied"}} =
             S3Client.execute(
               "s3.list",
               %{"uri" => "s3://my-lake/warehouse/", "region" => "evil.com/"},
               grant
             )

    # SSRF / transport failure returns normalized map (never raw tuple crash)
    Application.delete_env(:ox_runtime, :s3_endpoint_override)

    assert {:error, %{"status" => "error", "reason" => _}} =
             S3Client.execute(
               "s3.head",
               %{"uri" => "s3://my-lake/warehouse/missing.txt"},
               Map.put(grant, "s3_endpoint", "http://169.254.169.254")
             )
  end
end
