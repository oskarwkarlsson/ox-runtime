defmodule OxRuntime.DuckdbAndMemoryTest do
  use ExUnit.Case, async: false

  alias OxRuntime.{CapabilityProxy, Policy, Presets, Store}
  alias OxRuntime.Egress.DuckDB
  alias OxRuntime.LlmProvider.LiteLLM
  alias OxRuntime.Wasm.Runner

  @chat_wasm Path.expand(
               "../guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm",
               __DIR__
             )

  setup do
    prev_allow_local = Application.get_env(:ox_runtime, :duckdb_allow_local_paths)
    prev_local_prefixes = Application.get_env(:ox_runtime, :duckdb_local_prefixes)
    prev_default_provider = Application.get_env(:ox_runtime, :default_llm_provider)
    prev_providers = Application.get_env(:ox_runtime, :llm_providers)

    on_exit(fn ->
      restore_app_env(:duckdb_allow_local_paths, prev_allow_local)
      restore_app_env(:duckdb_local_prefixes, prev_local_prefixes)
      restore_app_env(:default_llm_provider, prev_default_provider)
      restore_app_env(:llm_providers, prev_providers)
    end)

    :ok
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:ox_runtime, key)
  defp restore_app_env(key, val), do: Application.put_env(:ox_runtime, key, val)

  defp unique_name(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  defp create_hive_parquet_fixture do
    dir = Path.join(System.tmp_dir!(), "ox_hive_#{System.unique_integer([:positive])}")
    events_nov = Path.join(dir, "events/year=2026/month=11")
    events_dec = Path.join(dir, "events/year=2026/month=12")
    users_eu = Path.join(dir, "users/region=eu")
    File.mkdir_p!(events_nov)
    File.mkdir_p!(events_dec)
    File.mkdir_p!(users_eu)

    sql = """
    COPY (
      SELECT 1 AS user_id, 100.0 AS amount, '/api/v1/checkout' AS endpoint
      UNION ALL
      SELECT 2 AS user_id, 50.0 AS amount, '/api/v1/search' AS endpoint
    ) TO '#{events_nov}/part.parquet' (FORMAT PARQUET);

    COPY (
      SELECT 1 AS user_id, 250.0 AS amount, '/api/v1/checkout' AS endpoint
      UNION ALL
      SELECT 1 AS user_id, 150.0 AS amount, '/api/v1/checkout' AS endpoint
      UNION ALL
      SELECT 2 AS user_id, 75.0 AS amount, '/api/v1/billing' AS endpoint
    ) TO '#{events_dec}/part.parquet' (FORMAT PARQUET);

    COPY (
      SELECT 1 AS user_id, 'Acme Corp' AS customer, 'enterprise' AS tier
      UNION ALL
      SELECT 2 AS user_id, 'Beta Labs' AS customer, 'pro' AS tier
    ) TO '#{users_eu}/part.parquet' (FORMAT PARQUET);
    """

    {_out, 0} = System.cmd("duckdb", [":memory:", "-bail", "-batch", "-c", sql, "-no-stdin"])

    on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  defp start_mock_llm_server(handler_fn) do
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
        [_head, body] = String.split(raw, "\r\n\r\n", parts: 2)
        req_json = Jason.decode!(body)
        {status, headers, resp_body} = handler_fn.(req_json)
        hdr_lines = Enum.map_join(headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

        resp =
          "HTTP/1.1 #{status}\r\n#{hdr_lines}content-length: #{byte_size(resp_body)}\r\nconnection: close\r\n\r\n#{resp_body}"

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
          "usage" => %{"prompt_tokens" => 15, "completion_tokens" => 8}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], c1 <> c2 <> "data: [DONE]\n\n"}
  end

  defp sse_tool_calls(calls) when is_list(calls) do
    tc_deltas =
      calls
      |> Enum.with_index()
      |> Enum.map(fn {{call_id, name, args_map}, idx} ->
        %{
          "index" => idx,
          "id" => call_id,
          "type" => "function",
          "function" => %{
            "name" => name,
            "arguments" => Jason.encode!(args_map)
          }
        }
      end)

    c1 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{"tool_calls" => tc_deltas}, "finish_reason" => nil}]
        }) <> "\n\n"

    c2 =
      "data: " <>
        Jason.encode!(%{
          "choices" => [%{"delta" => %{}, "finish_reason" => "tool_calls"}],
          "usage" => %{"prompt_tokens" => 25, "completion_tokens" => 18}
        }) <> "\n\n"

    {"200 OK", [{"content-type", "text/event-stream"}], c1 <> c2 <> "data: [DONE]\n\n"}
  end

  defp wait_for_event(agent_id, match_fn, timeout_ms \\ 8_000) do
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

  # -- 1. DuckDB Security Lockdown, URI Validation, Policy & Attenuation --

  test "DuckDB strictly blocks DDL/DML, dot-commands, secret introspection, SSRF, and LocalFileSystem bypasses" do
    Application.put_env(:ox_runtime, :duckdb_allow_local_paths, false)

    grant = %{
      "allow_prefixes" => ["s3://analytics-lake/warehouse/"],
      "allow_regions" => ["eu-north-1"],
      "read_only" => true
    }

    # Bucket boundary & traversal checks
    assert DuckDB.allowed_s3_uri?(
             "s3://analytics-lake/warehouse/events/year=2026/part.parquet",
             ["s3://analytics-lake/warehouse/"]
           )

    refute DuckDB.allowed_s3_uri?(
             "s3://analytics-lake-evil/warehouse/part.parquet",
             ["s3://analytics-lake"]
           )

    refute DuckDB.allowed_s3_uri?(
             "s3://analytics-lake/warehouse/../secrets/keys.parquet",
             ["s3://analytics-lake/warehouse/"]
           )

    refute DuckDB.allowed_s3_uri?("http://169.254.169.254/latest/meta-data/", [
             "s3://analytics-lake/"
           ])

    refute DuckDB.allowed_s3_uri?("file:///etc/passwd", ["s3://analytics-lake/"])

    # Blocked statements & injection vectors
    blocked_queries = [
      "COPY (SELECT 1) TO '/tmp/out.csv'",
      "ATTACH '/data/runtime.db' AS rt",
      "SET disabled_filesystems = ''",
      "PRAGMA database_list",
      "INSTALL httpfs",
      "LOAD httpfs",
      "SELECT 1; SELECT 2",
      ".shell id",
      "SELECT 1\n.shell id",
      "SELECT * FROM duckdb_secrets()",
      "SELECT current_setting('memory_limit')",
      "SELECT getenv('PATH')",
      "SELECT * FROM read_csv('/etc/hosts')",
      "SELECT * FROM '/etc/hosts'",
      "SELECT * FROM read_parquet(['s3://analytics-lake/warehouse/a.parquet', '/etc/hosts'])",
      "SELECT * FROM read_parquet('s3://other-bucket/a.parquet')",
      "SELECT * FROM read_parquet('https://evil.example.com/a.parquet')"
    ]

    for sql <- blocked_queries do
      assert {:error, %{"status" => "denied"}} = DuckDB.execute(%{"sql" => sql}, grant),
             "Expected query to be denied: #{sql}"
    end

    # Layer 1 SQL validator now immediately denies dynamic expressions inside file-scan calls
    # (in addition to Layer 2 disabling LocalFileSystem/HTTPFileSystem/HuggingFaceFileSystem).
    assert {:error, %{"status" => "denied", "reason" => reason}} =
             DuckDB.execute(
               %{"sql" => "SELECT * FROM read_csv(concat('/', 'etc/', 'hosts'))"},
               grant
             )

    assert String.contains?(reason, "dynamic")

    # Innocent WHERE clause with '/' string does NOT trigger false positive
    assert {:ok, %{"status" => "ok", "rows" => [%{"endpoint" => "/api/v1/checkout"}]}} =
             DuckDB.execute(
               %{
                 "sql" =>
                   "SELECT '/api/v1/checkout' AS endpoint WHERE '/api/v1/checkout' = '/api/v1/checkout'"
               },
               grant
             )
  end

  test "Policy clamps duckdb.query / memory / history.read and CapabilityProxy enforces strict attenuation" do
    {:ok, clamped} =
      Policy.clamp_spec(%{
        "name" => "greedy-sql",
        "capabilities" => %{
          "duckdb.query" => %{
            "allow_prefixes" => ["s3://lake/a/"],
            "allow_local_paths" => true,
            "allow_local_prefixes" => ["/etc"],
            "s3_endpoint" => "evil.local",
            "read_only" => false,
            "max_rows" => 999_999,
            "max_memory_mb" => 65_536,
            "max_threads" => 64,
            "max_timeout_ms" => 999_999
          },
          "memory" => %{"max_bytes" => 999_999, "max_entries" => 999_999},
          "history.read" => %{"max_results" => 999}
        }
      })

    dq = clamped["capabilities"]["duckdb.query"]
    refute Map.has_key?(dq, "allow_local_paths")
    refute Map.has_key?(dq, "allow_local_prefixes")
    refute Map.has_key?(dq, "s3_endpoint")
    assert dq["read_only"] == true
    assert dq["max_rows"] == 5_000
    assert dq["max_memory_mb"] == 1_024
    assert dq["max_threads"] == 4
    assert dq["max_timeout_ms"] == 120_000

    assert clamped["capabilities"]["memory"]["max_bytes"] == 65_536
    assert clamped["capabilities"]["memory"]["max_entries"] == 2_000
    assert clamped["capabilities"]["history.read"]["max_results"] == 50

    # Attenuation checks
    parent_caps = %{
      "duckdb.query" => %{
        "allow_prefixes" => ["s3://company-lake/warehouse/"],
        "allow_regions" => ["eu-north-1"],
        "read_only" => true,
        "max_rows" => 500,
        "max_memory_mb" => 512,
        "max_threads" => 2
      },
      "memory" => %{"max_bytes" => 32_768, "max_entries" => 500},
      "history.read" => %{"max_results" => 50, "allow_kinds" => ["*"]}
    }

    # Valid attenuated child (narrower S3 sub-prefix + lower limits + isolated memory namespace)
    assert CapabilityProxy.attenuate_ok?(
             parent_caps,
             %{
               "duckdb.query" => %{
                 "allow_prefixes" => ["s3://company-lake/warehouse/billing/"],
                 "allow_regions" => ["eu-north-1"],
                 "views" => %{"billing" => "s3://company-lake/warehouse/billing/**/*.parquet"},
                 "read_only" => true,
                 "max_rows" => 100,
                 "max_memory_mb" => 256,
                 "max_threads" => 1
               },
               "memory" => %{"max_bytes" => 8_192, "max_entries" => 100},
               "history.read" => %{"max_results" => 20, "allow_kinds" => ["chat.message"]}
             },
             parent_agent_id: "agt_parent_1"
           )

    # Escalation: child tries broader S3 prefix
    refute CapabilityProxy.attenuate_ok?(
             parent_caps,
             %{
               "duckdb.query" => %{
                 "allow_prefixes" => ["s3://company-lake/"],
                 "allow_regions" => ["eu-north-1"],
                 "max_rows" => 100
               }
             },
             parent_agent_id: "agt_parent_1"
           )

    # Escalation: child view escapes parent S3 prefix
    refute CapabilityProxy.attenuate_ok?(
             parent_caps,
             %{
               "duckdb.query" => %{
                 "allow_prefixes" => ["s3://company-lake/warehouse/billing/"],
                 "allow_regions" => ["eu-north-1"],
                 "views" => %{"evil" => "s3://other-bucket/secret.parquet"},
                 "max_rows" => 100
               }
             },
             parent_agent_id: "agt_parent_1"
           )

    # Escalation: child tries to escape implicit parent memory namespace
    refute CapabilityProxy.attenuate_ok?(
             parent_caps,
             %{"memory" => %{"namespace" => "other_tenant"}},
             parent_agent_id: "agt_parent_1"
           )
  end

  # -- 2. Real DuckDB Hive-Partitioned Parquet JOIN, Pruning, Row Cap & Timeout --

  test "DuckDB executes real Hive-partitioned Parquet JOINs, DESCRIBE, row capping, and query timeouts" do
    fixture_dir = create_hive_parquet_fixture()
    Application.put_env(:ox_runtime, :duckdb_allow_local_paths, true)
    Application.put_env(:ox_runtime, :duckdb_local_prefixes, [fixture_dir])

    grant = %{
      "views" => %{
        "events" => Path.join(fixture_dir, "events/**/*.parquet"),
        "users" => Path.join(fixture_dir, "users/**/*.parquet")
      },
      "max_rows" => 50,
      "max_memory_mb" => 256,
      "max_threads" => 1,
      "max_timeout_ms" => 10_000
    }

    # Join Hive-partitioned events (filtered by year=2026, month=12 AND WHERE endpoint='/api/v1/checkout') with users
    sql = """
    SELECT u.customer, u.region, e.year, e.month, SUM(e.amount) AS total_amount, COUNT(*) AS tx_count
    FROM events e
    JOIN users u ON e.user_id = u.user_id
    WHERE e.year = 2026 AND e.month = 12 AND e.endpoint = '/api/v1/checkout'
    GROUP BY u.customer, u.region, e.year, e.month
    ORDER BY total_amount DESC
    """

    assert {:ok, res} = DuckDB.execute(%{"sql" => sql}, grant)
    assert res["status"] == "ok"
    assert res["truncated"] == false
    assert res["row_count"] == 1
    assert [row] = res["rows"]
    assert row["customer"] == "Acme Corp"
    assert row["region"] == "eu"
    assert row["year"] == 2026
    assert row["month"] == 12
    assert row["total_amount"] == 400.0
    assert row["tx_count"] == 2

    # DESCRIBE view shows Hive partition columns
    assert {:ok, desc} = DuckDB.execute(%{"sql" => "DESCRIBE events"}, grant)
    col_names = Enum.map(desc["rows"], & &1["column_name"])
    assert "user_id" in col_names
    assert "amount" in col_names
    assert "year" in col_names
    assert "month" in col_names

    # Row cap detects truncation cleanly
    assert {:ok, capped} =
             DuckDB.execute(
               %{"sql" => "SELECT i FROM generate_series(1, 20) t(i)", "max_rows" => 5},
               grant
             )

    assert capped["row_count"] == 5
    assert capped["truncated"] == true

    # Empty result set returns [] cleanly
    assert {:ok, empty} =
             DuckDB.execute(%{"sql" => "SELECT * FROM events WHERE year = 1999"}, grant)

    assert empty["rows"] == []
    assert empty["row_count"] == 0

    # Timeout kills runaway DuckDB OS process cleanly
    assert {:error, %{"status" => "timeout"}} =
             DuckDB.execute(
               %{
                 "sql" =>
                   "SELECT COUNT(*) FROM generate_series(1, 50000) a(x), generate_series(1, 50000) b(y)"
               },
               Map.put(grant, "max_timeout_ms", 150)
             )
  end

  test "DuckDB blocks CLI shell RCE functions, lexer desyncs, dynamic/quoted scans, empty regions, and cleans up on caller kill" do
    Application.put_env(:ox_runtime, :duckdb_allow_local_paths, false)

    grant = %{
      "allow_prefixes" => ["s3://analytics-lake/warehouse/"],
      "allow_regions" => ["eu-north-1"],
      "read_only" => true
    }

    # CLI shell RCE & dynamic SQL functions + lexer desyncs + quoted/dynamic scan calls
    rce_and_bypass_queries = [
      "SELECT edit('/etc/hosts')",
      "SELECT readfile('/etc/hosts')",
      "SELECT writefile('/tmp/ox_pwn', 'owned')",
      "SELECT lsmode()",
      "SELECT getvariable('x')",
      "SELECT * FROM query('SELECT * FROM duckdb_secrets()')",
      "SELECT * FROM query_table('duckdb_secrets')",
      "SELECT * FROM json_execute_serialized_sql('{}')",
      "EXPLAIN SELECT 1",
      "SELECT E'\\''; SELECT 2",
      "SELECT 1 -- comment\r.shell id",
      "SELECT $é$hello$é$",
      ~s[SELECT * FROM "read_csv"('/etc/hosts')],
      "SELECT * FROM read_parquet(concat('s3:/', '/other-bucket/a.parquet'))",
      "SELECT * FROM read_parquet(filename := 's3://other-bucket/a.parquet')",
      "SELECT * FROM read_parquet('hf://datasets/org/repo/data.parquet')",
      "SELECT * FROM read_csv('http://169.254.169.254/latest/meta-data/')",
      ~s[SELECT * FROM "s3://other-bucket/secret.parquet"],
      ~s[SELECT * FROM "s3://analytics-lake/warehouse/../secret/a.parquet"],
      ~s[SELECT * FROM "/etc/hosts"],
      ~s[SELECT * FROM "secret.csv"],
      "SELECT * FROM pg_settings",
      "SELECT * FROM'/etc/hosts'",
      "SELECT * FROM events, '/etc/hosts'",
      "SELECT * FROM (SELECT 1) t, '/etc/hosts'",
      "/* comment */.show"
    ]

    for sql <- rce_and_bypass_queries do
      assert {:error, %{"status" => "denied"}} = DuckDB.execute(%{"sql" => sql}, grant),
             "Expected DuckDB escape vector to be denied: #{sql}"
    end

    # Empty allow_regions fails closed on S3 queries; malformed region with SQL injection is denied
    assert {:error, %{"status" => "denied"}} =
             DuckDB.execute(
               %{
                 "sql" => "SELECT * FROM read_parquet('s3://analytics-lake/warehouse/a.parquet')"
               },
               Map.put(grant, "allow_regions", [])
             )

    assert {:error, %{"status" => "denied"}} =
             DuckDB.execute(
               %{"sql" => "SELECT 1", "region" => "eu-north-1'; COPY (SELECT 1) TO '/tmp/x'; --"},
               grant
             )

    # Caller kill cleanup & concurrency-slot recovery:
    # Kill 5 consecutive callers (> default concurrency cap of 4) and verify temp dirs are
    # removed AND the 6th query still acquires a slot and succeeds cleanly!
    for _ <- 1..5 do
      before_dirs =
        Path.wildcard(Path.join(System.tmp_dir!(), "ox_duckdb_*")) |> MapSet.new()

      caller =
        spawn(fn ->
          DuckDB.execute(
            %{
              "sql" =>
                "SELECT COUNT(*) FROM generate_series(1, 100000) a(x), generate_series(1, 100000) b(y)"
            },
            Map.put(grant, "max_timeout_ms", 15_000)
          )
        end)

      created_dir =
        Enum.reduce_while(1..40, nil, fn _, _ ->
          now = Path.wildcard(Path.join(System.tmp_dir!(), "ox_duckdb_*")) |> MapSet.new()
          diff = MapSet.difference(now, before_dirs) |> MapSet.to_list()

          if diff != [] do
            {:halt, hd(diff)}
          else
            Process.sleep(20)
            {:cont, nil}
          end
        end)

      assert is_binary(created_dir)
      Process.exit(caller, :kill)

      cleaned? =
        Enum.reduce_while(1..40, false, fn _, _ ->
          if File.exists?(created_dir) do
            Process.sleep(40)
            {:cont, false}
          else
            {:halt, true}
          end
        end)

      assert cleaned?, "Expected DuckDB temp dir #{created_dir} to be deleted after caller kill"
    end

    assert {:ok, %{"status" => "ok", "rows" => [%{"answer" => 42}]}} =
             DuckDB.execute(%{"sql" => "SELECT 42 AS answer"}, grant)
  end

  # -- 3. SQLite FTS5 Memory, KV List, Self-Only History & Automatic Compaction --

  test "SQLite FTS5 memory search, tag filter, namespace isolation, kv_list, and self-only history search" do
    ns_a = unique_name("ns-a")
    ns_b = unique_name("ns-b")

    # KV list with prefix & namespace isolation
    :ok = Store.kv_put(ns_a, "schema/events", ~s({"cols": ["user_id", "amount"]}))
    :ok = Store.kv_put(ns_a, "schema/users", ~s({"cols": ["user_id", "tier"]}))
    :ok = Store.kv_put(ns_a, "other/flag", "true")
    :ok = Store.kv_put(ns_b, "schema/secret", ~s({"top": "secret"}))

    assert Enum.sort(Store.kv_list(ns_a, "schema/")) == ["schema/events", "schema/users"]
    refute "schema/secret" in Store.kv_list(ns_a, "")

    # FTS5 memory put, BM25 search, tag filter, special-char safety, update, delete, max_entries
    :ok =
      Store.memory_put(
        ns_a,
        "lake/events-schema",
        "S3 Hive-partitioned Parquet table events partitioned by year and month with user_id, amount, endpoint.",
        ["schema", "s3", "parquet"],
        2
      )

    :ok =
      Store.memory_put(
        ns_a,
        "ops/alert-rule",
        "Alert FinOps team when December enterprise checkout revenue drops below $300.",
        ["ops", "billing"],
        2
      )

    # Third distinct key hits max_entries cap
    assert {:error, :max_entries_exceeded} =
             Store.memory_put(ns_a, "overflow/key", "too many entries", [], 2)

    # Updating an existing key still succeeds at cap
    :ok =
      Store.memory_put(
        ns_a,
        "lake/events-schema",
        "S3 Hive-partitioned Parquet events table (year, month) joined on user_id with users.",
        ["schema", "s3", "parquet"],
        2
      )

    # Namespace B is isolated from Namespace A
    :ok =
      Store.memory_put(ns_b, "secret/note", "Parquet Hive secret data for tenant B", ["schema"])

    hits = Store.memory_search(ns_a, "Hive Parquet user_id")
    assert length(hits) == 1
    assert hd(hits)["key"] == "lake/events-schema"
    assert "parquet" in hd(hits)["tags"]

    # FTS5 query with syntax-breaking punctuation is safely sanitized
    punct_hits = Store.memory_search(ns_a, "C++ (Parquet): \"Hive\" -nonexistent* OR ?")
    assert Enum.any?(punct_hits, &(&1["key"] == "lake/events-schema"))

    # Tag filter narrows results
    ops_only = Store.memory_list(ns_a, tag: "billing")
    assert Enum.map(ops_only, & &1["key"]) == ["ops/alert-rule"]

    # Delete removes entry from FTS5 index too
    :ok = Store.memory_delete(ns_a, "lake/events-schema")
    assert Store.memory_search(ns_a, "Hive Parquet") == []
  end

  test "chat_agent automatically compacts dropped turns into durable memory_summary when exceeding 60 messages" do
    wasm_bytes = File.read!(@chat_wasm)
    sha = :crypto.hash(:sha256, wasm_bytes) |> Base.encode16(case: :lower)
    {:ok, runner} = Runner.start(wasm_bytes, sha, %{"max_fuel_per_step" => 100_000_000})

    {:ok, %{state: init_state}} =
      Runner.init_guest(runner, %{
        "owner" => "operator:local",
        "system_prompt" => "Base analyst prompt.",
        "model" => "default"
      })

    # Populate 62 messages so the next user message triggers trim_history compaction
    old_messages =
      for i <- 1..62 do
        %{
          "role" => if(rem(i, 2) == 1, do: "user", else: "assistant"),
          "content" => "Historical turn #{i}: important fact ##{i}"
        }
      end

    stuffed_state = Map.put(init_state, "messages", old_messages)

    {:ok, %{state: next_state, effects: [llm_eff]}} =
      Runner.step(runner, Jason.encode!(stuffed_state), %{
        "from" => "operator:local",
        "kind" => "chat.message",
        "body" => %{"text" => "Latest question on turn 63"}
      })

    assert length(next_state["messages"]) == 60
    assert String.contains?(next_state["memory_summary"], "Historical turn 1: important fact #1")
    assert String.contains?(next_state["memory_summary"], "Historical turn 2: important fact #2")

    # System prompt sent to LLM includes the compacted Working Memory Digest
    sys_msg = llm_eff["input"]["messages"] |> hd()
    assert sys_msg["role"] == "system"
    assert String.contains?(sys_msg["content"], "Base analyst prompt.")
    assert String.contains?(sys_msg["content"], "Working Memory Digest")
    assert String.contains?(sys_msg["content"], "Historical turn 1: important fact #1")

    Runner.stop(runner)
  end

  # -- 4. End-to-End Agent Flow: DuckDB Parquet JOIN + FTS5 Memory + History Search + Timer Wakeup --

  test "End-to-end data-analyst agent joins Hive Parquet via DuckDB, persists FTS5 memory, searches own history, and wakes on timer.fired" do
    fixture_dir = create_hive_parquet_fixture()
    Application.put_env(:ox_runtime, :duckdb_allow_local_paths, true)
    Application.put_env(:ox_runtime, :duckdb_local_prefixes, [fixture_dir])

    {:ok, step_counter} = Agent.start_link(fn -> 0 end)
    {:ok, captured_tool_results} = Agent.start_link(fn -> [] end)

    llm_port =
      start_mock_llm_server(fn req ->
        msgs = req["messages"] || []
        tool_msgs = Enum.filter(msgs, &(&1["role"] == "tool"))
        last_user = msgs |> Enum.filter(&(&1["role"] == "user")) |> List.last()

        if tool_msgs != [] do
          Agent.update(captured_tool_results, fn acc ->
            acc ++ Enum.map(tool_msgs, &Jason.decode!(&1["content"]))
          end)
        end

        n = Agent.get_and_update(step_counter, fn c -> {c + 1, c + 1} end)

        cond do
          # Turn 1 Round 1: Run DuckDB Hive Parquet join
          n == 1 ->
            sse_tool_calls([
              {"tc_sql_1", "duckdb_query",
               %{
                 "sql" =>
                   "SELECT u.customer, SUM(e.amount) AS rev FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.year = 2026 AND e.month = 12 GROUP BY u.customer ORDER BY rev DESC"
               }}
            ])

          # Turn 1 Round 2: Persist schema & finding to FTS5 memory + schedule durable timer
          n == 2 ->
            sse_tool_calls([
              {"tc_mem_put", "memory_put",
               %{
                 "key" => "lake/dec2026-revenue",
                 "content" => "Dec 2026 Hive Parquet revenue: Acme Corp $400, Beta Labs $75.",
                 "tags" => ["revenue", "parquet", "schema"]
               }},
              {"tc_tmr_1", "schedule_timer",
               %{
                 "timer_id" => "dec-recheck",
                 "delay_ms" => 60_000,
                 "prompt" => "Re-verify Dec 2026 Parquet revenue metrics"
               }}
            ])

          # Turn 1 Final reply
          n == 3 ->
            sse_text("Dec 2026 total: Acme Corp $400.0, Beta Labs $75.0 (saved to memory).")

          # Turn 2 (after hibernation!) Round 1: Search FTS5 memory + own durable history
          n == 4 ->
            sse_tool_calls([
              {"tc_mem_search", "memory_search",
               %{"query" => "Acme Parquet revenue", "tag" => "revenue"}},
              {"tc_hist_search", "history_search",
               %{"query" => "Acme", "kinds" => ["chat.message"]}}
            ])

          # Turn 2 Final reply
          n == 5 ->
            sse_text("Recalled from memory & history: Acme Corp $400.0.")

          # Turn 3: Autonomous timer.fired wakeup!
          String.contains?(last_user["content"] || "", "[Scheduled timer 'dec-recheck' fired]") ->
            sse_text("Proactive scheduled check complete for Dec 2026.")

          true ->
            sse_text("fallback")
        end
      end)

    Application.put_env(:ox_runtime, :default_llm_provider, "litellm")

    Application.put_env(:ox_runtime, :llm_providers, %{
      "litellm" =>
        {LiteLLM,
         base_url: "http://127.0.0.1:#{llm_port}", api_key: "sk-test", model: "gpt-4o-mini"}
    })

    name = unique_name("lake-analyst")

    assert {:ok, {spec, init}} =
             Presets.build(%{
               "name" => name,
               "preset" => "data-analyst",
               "duckdb_views" => %{
                 "events" => Path.join(fixture_dir, "events/**/*.parquet"),
                 "users" => Path.join(fixture_dir, "users/**/*.parquet")
               }
             })

    assert "duckdb_query" in init["enabled_tools"]
    assert "memory_put" in init["enabled_tools"]
    assert "memory_search" in init["enabled_tools"]
    assert "history_search" in init["enabled_tools"]
    assert "schedule_timer" in init["enabled_tools"]

    {:ok, agent_id} = OxRuntime.spawn_agent(spec, init)

    # Turn 1: Ask agent to query Hive Parquet + save memory + schedule timer
    :ok =
      OxRuntime.send_message(agent_id, %{
        "from" => "operator:local",
        "kind" => "chat.message",
        "body" => %{
          "text" => "Compute Dec 2026 revenue by customer, remember it, and schedule a recheck."
        }
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               String.contains?(get_in(ev, ["payload", "body", "text"]) || "", "Acme Corp $400.0")
           end) != nil

    # Verify durable timer was persisted in SQLite
    pending_timers = Store.list_pending_timers()

    assert Enum.any?(pending_timers, fn t ->
             t.agent_id == agent_id and t.timer_id == "dec-recheck"
           end)

    # Hibernate and wake up on Turn 2: recall via memory_search + history_search
    :ok = OxRuntime.hibernate_agent(agent_id)

    :ok =
      OxRuntime.send_message(agent_id, %{
        "from" => "operator:local",
        "kind" => "chat.message",
        "body" => %{"text" => "What did we find earlier for Acme?"}
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               String.contains?(
                 get_in(ev, ["payload", "body", "text"]) || "",
                 "Recalled from memory & history"
               )
           end) != nil

    # Verify tool results fed back to LLM included DuckDB rows, FTS5 memory hits, AND own history events
    results = Agent.get(captured_tool_results, & &1)

    assert Enum.any?(results, fn r ->
             r["kind"] == "duckdb.query" and r["status"] == "ok" and r["row_count"] == 2
           end)

    assert Enum.any?(results, fn r ->
             r["kind"] == "memory.search" and r["count"] == 1 and
               hd(r["results"])["key"] == "lake/dec2026-revenue"
           end)

    assert Enum.any?(results, fn r ->
             r["kind"] == "history.search" and r["count"] >= 1
           end)

    # Turn 3: Simulate TimerWheel firing the durable timer!
    :ok =
      OxRuntime.send_message(agent_id, %{
        "from" => "runtime",
        "kind" => "timer.fired",
        "body" => %{
          "timer_id" => "dec-recheck",
          "payload" => %{"prompt" => "Re-verify Dec 2026 Parquet revenue metrics"}
        }
      })

    assert wait_for_event(agent_id, fn ev ->
             ev["kind"] == "chat.message" and
               String.contains?(
                 get_in(ev, ["payload", "body", "text"]) || "",
                 "Proactive scheduled check complete"
               )
           end) != nil

    :ok = Store.delete_timer(agent_id, "dec-recheck")
    :ok = OxRuntime.stop_agent(agent_id)
  end
end
