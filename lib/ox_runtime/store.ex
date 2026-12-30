defmodule OxRuntime.Store do
  @moduledoc """
  SQLite (WAL mode) implementation of `OxRuntime.StoreBehaviour`.

  Stores agent metadata/specs, latest working checkpoints, monotonic `seq`-indexed
  append-only event logs, durable timers, and scoped per-agent KV entries.
  """

  use GenServer

  @behaviour OxRuntime.StoreBehaviour

  alias Exqlite.Sqlite3

  @schema """
  CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    name TEXT,
    spec_json TEXT NOT NULL,
    status TEXT NOT NULL,
    artifact_sha256 TEXT NOT NULL,
    artifact_version TEXT NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS checkpoints (
    agent_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    artifact_version TEXT NOT NULL,
    state_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    FOREIGN KEY (agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS events (
    agent_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, seq),
    FOREIGN KEY (agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS timers (
    agent_id TEXT NOT NULL,
    timer_id TEXT NOT NULL,
    fire_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    fired INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (agent_id, timer_id),
    FOREIGN KEY (agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS kv (
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (namespace, key)
  );

  CREATE TABLE IF NOT EXISTS pending_approvals (
    agent_id TEXT NOT NULL,
    effect_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    input_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, effect_id),
    FOREIGN KEY (agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS memories (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    content TEXT NOT NULL,
    tags_json TEXT NOT NULL DEFAULT '[]',
    tags_text TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL,
    UNIQUE(namespace, key)
  );

  CREATE INDEX IF NOT EXISTS idx_memories_ns_updated ON memories(namespace, updated_at_ms DESC);

  CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
    key,
    content,
    tags_text,
    content='memories',
    content_rowid='id',
    tokenize='porter unicode61'
  );

  CREATE TRIGGER IF NOT EXISTS memories_ai AFTER INSERT ON memories BEGIN
    INSERT INTO memories_fts(rowid, key, content, tags_text)
    VALUES (new.id, new.key, new.content, new.tags_text);
  END;

  CREATE TRIGGER IF NOT EXISTS memories_ad AFTER DELETE ON memories BEGIN
    INSERT INTO memories_fts(memories_fts, rowid, key, content, tags_text)
    VALUES ('delete', old.id, old.key, old.content, old.tags_text);
  END;

  CREATE TRIGGER IF NOT EXISTS memories_au AFTER UPDATE ON memories BEGIN
    INSERT INTO memories_fts(memories_fts, rowid, key, content, tags_text)
    VALUES ('delete', old.id, old.key, old.content, old.tags_text);
    INSERT INTO memories_fts(rowid, key, content, tags_text)
    VALUES (new.id, new.key, new.content, new.tags_text);
  END;
  """

  # -- Client API --

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @impl OxRuntime.StoreBehaviour
  def upsert_agent(agent, server \\ __MODULE__),
    do: GenServer.call(server, {:upsert_agent, agent})

  def insert_agent(agent, opts \\ [], server \\ __MODULE__),
    do: GenServer.call(server, {:insert_agent, agent, opts})

  @impl OxRuntime.StoreBehaviour
  def get_agent(agent_id, server \\ __MODULE__),
    do: GenServer.call(server, {:get_agent, agent_id})

  def get_agent_by_name(name, server \\ __MODULE__),
    do: GenServer.call(server, {:get_agent_by_name, name})

  @impl OxRuntime.StoreBehaviour
  def list_agents(server \\ __MODULE__), do: GenServer.call(server, :list_agents)

  @impl OxRuntime.StoreBehaviour
  def update_agent_status(agent_id, status, updated_at_ms, server \\ __MODULE__) do
    GenServer.call(server, {:update_agent_status, agent_id, status, updated_at_ms})
  end

  @impl OxRuntime.StoreBehaviour
  def update_agent_artifact(agent_id, sha256, version, updated_at_ms, server \\ __MODULE__) do
    GenServer.call(server, {:update_agent_artifact, agent_id, sha256, version, updated_at_ms})
  end

  def update_agent_artifact_and_spec(
        agent_id,
        sha256,
        version,
        spec,
        updated_at_ms,
        server \\ __MODULE__
      ) do
    GenServer.call(
      server,
      {:update_agent_artifact_and_spec, agent_id, sha256, version, spec, updated_at_ms}
    )
  end

  @impl OxRuntime.StoreBehaviour
  def put_checkpoint(agent_id, seq, artifact_version, state_json, server \\ __MODULE__) do
    GenServer.call(server, {:put_checkpoint, agent_id, seq, artifact_version, state_json})
  end

  @impl OxRuntime.StoreBehaviour
  def get_checkpoint(agent_id, server \\ __MODULE__) do
    GenServer.call(server, {:get_checkpoint, agent_id})
  end

  @impl OxRuntime.StoreBehaviour
  def append_event(agent_id, kind, payload, server \\ __MODULE__) do
    GenServer.call(server, {:append_event, agent_id, kind, payload})
  end

  @impl OxRuntime.StoreBehaviour
  def list_events(agent_id, since_seq \\ 0, server \\ __MODULE__) do
    GenServer.call(server, {:list_events, agent_id, since_seq, nil})
  end

  def list_events_limited(agent_id, since_seq, limit, server \\ __MODULE__) do
    GenServer.call(server, {:list_events, agent_id, since_seq, limit})
  end

  @doc """
  Computes durable agent counters (`spent_usd` and `spawned_children`) directly
  in SQLite without loading full event history into BEAM memory.
  """
  def agent_metrics(agent_id, server \\ __MODULE__) do
    GenServer.call(server, {:agent_metrics, agent_id})
  end

  @impl OxRuntime.StoreBehaviour
  def put_timer(timer, server \\ __MODULE__), do: GenServer.call(server, {:put_timer, timer})

  @impl OxRuntime.StoreBehaviour
  def mark_timer_fired(agent_id, timer_id, server \\ __MODULE__) do
    GenServer.call(server, {:mark_timer_fired, agent_id, timer_id})
  end

  @impl OxRuntime.StoreBehaviour
  def delete_timer(agent_id, timer_id, server \\ __MODULE__) do
    GenServer.call(server, {:delete_timer, agent_id, timer_id})
  end

  def delete_timers_for_agent(agent_id, server \\ __MODULE__) do
    GenServer.call(server, {:delete_timers_for_agent, agent_id})
  end

  @impl OxRuntime.StoreBehaviour
  def list_pending_timers(server \\ __MODULE__), do: GenServer.call(server, :list_pending_timers)

  @impl OxRuntime.StoreBehaviour
  def kv_get(namespace, key, server \\ __MODULE__) do
    GenServer.call(server, {:kv_get, namespace, key})
  end

  @impl OxRuntime.StoreBehaviour
  def kv_put(namespace, key, value_json, server \\ __MODULE__) do
    GenServer.call(server, {:kv_put, namespace, key, value_json})
  end

  @impl OxRuntime.StoreBehaviour
  def kv_delete(namespace, key, server \\ __MODULE__) do
    GenServer.call(server, {:kv_delete, namespace, key})
  end

  @impl OxRuntime.StoreBehaviour
  def kv_list(namespace, prefix \\ "", limit \\ 100, server \\ __MODULE__) do
    GenServer.call(server, {:kv_list, namespace, prefix, limit})
  end

  @impl OxRuntime.StoreBehaviour
  def memory_put(namespace, key, content, tags \\ [], max_entries \\ nil, server \\ __MODULE__) do
    GenServer.call(server, {:memory_put, namespace, key, content, tags, max_entries})
  end

  @impl OxRuntime.StoreBehaviour
  def memory_delete(namespace, key, server \\ __MODULE__) do
    GenServer.call(server, {:memory_delete, namespace, key})
  end

  @impl OxRuntime.StoreBehaviour
  def memory_list(namespace, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:memory_list, namespace, opts})
  end

  @impl OxRuntime.StoreBehaviour
  def memory_search(namespace, query, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:memory_search, namespace, query, opts})
  end

  @impl OxRuntime.StoreBehaviour
  def search_events(agent_id, query \\ nil, opts \\ [], server \\ __MODULE__) do
    GenServer.call(server, {:search_events, agent_id, query, opts})
  end

  @impl OxRuntime.StoreBehaviour
  def put_approval(agent_id, effect, server \\ __MODULE__) do
    GenServer.call(server, {:put_approval, agent_id, effect})
  end

  @impl OxRuntime.StoreBehaviour
  def delete_approval(agent_id, effect_id, server \\ __MODULE__) do
    GenServer.call(server, {:delete_approval, agent_id, effect_id})
  end

  def delete_approvals_for_agent(agent_id, server \\ __MODULE__) do
    GenServer.call(server, {:delete_approvals_for_agent, agent_id})
  end

  @impl OxRuntime.StoreBehaviour
  def list_approvals(agent_id, server \\ __MODULE__) do
    GenServer.call(server, {:list_approvals, agent_id})
  end

  # -- Server callbacks --

  @impl true
  def init(opts) do
    db_path = Keyword.get(opts, :db_path) || Application.fetch_env!(:ox_runtime, :db_path)

    if db_path != ":memory:" do
      db_path |> Path.dirname() |> File.mkdir_p!()
    end

    {:ok, conn} = Sqlite3.open(db_path)
    :ok = Sqlite3.execute(conn, "PRAGMA journal_mode = WAL;")
    :ok = Sqlite3.execute(conn, "PRAGMA foreign_keys = ON;")
    :ok = Sqlite3.execute(conn, "PRAGMA busy_timeout = 5000;")
    :ok = Sqlite3.execute(conn, @schema)

    {:ok, %{conn: conn, db_path: db_path}}
  end

  @impl true
  def terminate(_reason, %{conn: conn}) do
    Sqlite3.close(conn)
    :ok
  end

  @impl true
  def handle_call({:upsert_agent, a}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)

    sql = """
    INSERT INTO agents (agent_id, name, spec_json, status, artifact_sha256, artifact_version, last_seq, created_at_ms, updated_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
    ON CONFLICT(agent_id) DO UPDATE SET
      name = excluded.name,
      spec_json = excluded.spec_json,
      status = excluded.status,
      artifact_sha256 = excluded.artifact_sha256,
      artifact_version = excluded.artifact_version,
      updated_at_ms = excluded.updated_at_ms
    """

    res =
      exec_params(conn, sql, [
        a.agent_id,
        Map.get(a, :name),
        Jason.encode!(a.spec),
        to_string(a.status),
        a.artifact_sha256,
        a.artifact_version,
        Map.get(a, :last_seq, 0),
        Map.get(a, :created_at_ms, now),
        Map.get(a, :updated_at_ms, now)
      ])

    {:reply, res, state}
  end

  def handle_call({:insert_agent, a, opts}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    name = Map.get(a, :name)
    unique_name? = Keyword.get(opts, :unique_name, false)

    cond do
      query_all(conn, "SELECT 1 FROM agents WHERE agent_id = ?1 LIMIT 1", [a.agent_id]) != [] ->
        {:reply, {:error, :agent_already_exists}, state}

      unique_name? and is_binary(name) and name != "" and
          query_all(
            conn,
            "SELECT 1 FROM agents WHERE LOWER(name) = LOWER(?1) AND status != 'terminated' LIMIT 1",
            [name]
          ) != [] ->
        {:reply, {:error, :name_already_in_use}, state}

      true ->
        sql = """
        INSERT INTO agents (agent_id, name, spec_json, status, artifact_sha256, artifact_version, last_seq, created_at_ms, updated_at_ms)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
        """

        res =
          exec_params(conn, sql, [
            a.agent_id,
            name,
            Jason.encode!(a.spec),
            to_string(a.status),
            a.artifact_sha256,
            a.artifact_version,
            Map.get(a, :last_seq, 0),
            Map.get(a, :created_at_ms, now),
            Map.get(a, :updated_at_ms, now)
          ])

        {:reply, res, state}
    end
  end

  def handle_call({:get_agent, agent_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT agent_id, name, spec_json, status, artifact_sha256, artifact_version, last_seq, created_at_ms, updated_at_ms
    FROM agents WHERE agent_id = ?1
    """

    reply =
      case query_all(conn, sql, [agent_id]) do
        [row] -> {:ok, row_to_agent(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:get_agent_by_name, name}, _from, %{conn: conn} = state) do
    # Prefer the earliest-created active agent so later spawns can never hijack an active name.
    sql = """
    SELECT agent_id, name, spec_json, status, artifact_sha256, artifact_version, last_seq, created_at_ms, updated_at_ms
    FROM agents
    WHERE LOWER(name) = LOWER(?1)
    ORDER BY CASE WHEN status != 'terminated' THEN 0 ELSE 1 END ASC, created_at_ms ASC
    LIMIT 1
    """

    reply =
      case query_all(conn, sql, [name]) do
        [row] -> {:ok, row_to_agent(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call(:list_agents, _from, %{conn: conn} = state) do
    sql = """
    SELECT agent_id, name, spec_json, status, artifact_sha256, artifact_version, last_seq, created_at_ms, updated_at_ms
    FROM agents ORDER BY created_at_ms ASC
    """

    agents = conn |> query_all(sql, []) |> Enum.map(&row_to_agent/1)
    {:reply, agents, state}
  end

  def handle_call(
        {:update_agent_status, agent_id, status, updated_at_ms},
        _from,
        %{conn: conn} = state
      ) do
    res =
      exec_params(
        conn,
        "UPDATE agents SET status = ?1, updated_at_ms = ?2 WHERE agent_id = ?3",
        [to_string(status), updated_at_ms, agent_id]
      )

    {:reply, res, state}
  end

  def handle_call(
        {:update_agent_artifact, agent_id, sha256, version, updated_at_ms},
        _from,
        %{conn: conn} = state
      ) do
    res =
      exec_params(
        conn,
        "UPDATE agents SET artifact_sha256 = ?1, artifact_version = ?2, updated_at_ms = ?3 WHERE agent_id = ?4",
        [sha256, version, updated_at_ms, agent_id]
      )

    {:reply, res, state}
  end

  def handle_call(
        {:update_agent_artifact_and_spec, agent_id, sha256, version, spec, updated_at_ms},
        _from,
        %{conn: conn} = state
      ) do
    res =
      exec_params(
        conn,
        "UPDATE agents SET artifact_sha256 = ?1, artifact_version = ?2, spec_json = ?3, updated_at_ms = ?4 WHERE agent_id = ?5",
        [sha256, version, Jason.encode!(spec), updated_at_ms, agent_id]
      )

    {:reply, res, state}
  end

  def handle_call(
        {:put_checkpoint, agent_id, seq, artifact_version, state_json},
        _from,
        %{conn: conn} = state
      ) do
    now = System.system_time(:millisecond)

    sql = """
    INSERT INTO checkpoints (agent_id, seq, artifact_version, state_json, updated_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(agent_id) DO UPDATE SET
      seq = excluded.seq,
      artifact_version = excluded.artifact_version,
      state_json = excluded.state_json,
      updated_at_ms = excluded.updated_at_ms
    """

    res = exec_params(conn, sql, [agent_id, seq, artifact_version, state_json, now])
    {:reply, res, state}
  end

  def handle_call({:get_checkpoint, agent_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT agent_id, seq, artifact_version, state_json, updated_at_ms
    FROM checkpoints WHERE agent_id = ?1
    """

    reply =
      case query_all(conn, sql, [agent_id]) do
        [[id, seq, ver, json, updated]] ->
          {:ok,
           %{
             agent_id: id,
             seq: seq,
             artifact_version: ver,
             state_json: json,
             updated_at_ms: updated
           }}

        [] ->
          {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:append_event, agent_id, kind, payload}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    payload_json = Jason.encode!(payload)

    :ok = Sqlite3.execute(conn, "BEGIN IMMEDIATE;")

    try do
      [[current_seq]] =
        query_all(conn, "SELECT last_seq FROM agents WHERE agent_id = ?1", [agent_id])

      next_seq = current_seq + 1

      :ok =
        exec_params(
          conn,
          "UPDATE agents SET last_seq = ?1, updated_at_ms = ?2 WHERE agent_id = ?3",
          [next_seq, now, agent_id]
        )

      :ok =
        exec_params(
          conn,
          "INSERT INTO events (agent_id, seq, kind, payload_json, ts_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
          [agent_id, next_seq, kind, payload_json, now]
        )

      :ok = Sqlite3.execute(conn, "COMMIT;")

      event = %{
        "v" => 0,
        "type" => "event",
        "agent_id" => agent_id,
        "seq" => next_seq,
        "persisted" => true,
        "kind" => kind,
        "payload" => payload,
        "ts_ms" => now
      }

      {:reply, {:ok, event}, state}
    rescue
      e ->
        _ = Sqlite3.execute(conn, "ROLLBACK;")
        {:reply, {:error, e}, state}
    end
  end

  def handle_call({:list_events, agent_id, since_seq, limit}, _from, %{conn: conn} = state) do
    {sql, params} =
      if is_integer(limit) and limit > 0 do
        {"""
         SELECT agent_id, seq, kind, payload_json, ts_ms
         FROM events WHERE agent_id = ?1 AND seq > ?2
         ORDER BY seq ASC
         LIMIT ?3
         """, [agent_id, since_seq, limit]}
      else
        {"""
         SELECT agent_id, seq, kind, payload_json, ts_ms
         FROM events WHERE agent_id = ?1 AND seq > ?2
         ORDER BY seq ASC
         """, [agent_id, since_seq]}
      end

    events =
      conn
      |> query_all(sql, params)
      |> Enum.map(fn [id, seq, kind, payload_json, ts_ms] ->
        %{
          "v" => 0,
          "type" => "event",
          "agent_id" => id,
          "seq" => seq,
          "persisted" => true,
          "kind" => kind,
          "payload" => Jason.decode!(payload_json),
          "ts_ms" => ts_ms
        }
      end)

    {:reply, events, state}
  end

  def handle_call({:agent_metrics, agent_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT
      COALESCE(SUM(CASE
        WHEN kind = 'usage.recorded'
         AND CAST(json_extract(payload_json, '$.estimated_usd') AS REAL) > 0
        THEN CAST(json_extract(payload_json, '$.estimated_usd') AS REAL)
        ELSE 0.0
      END), 0.0),
      COALESCE(SUM(CASE WHEN kind = 'actor.spawned' THEN 1 ELSE 0 END), 0)
    FROM events
    WHERE agent_id = ?1
    """

    metrics =
      case query_all(conn, sql, [agent_id]) do
        [[spent, spawned]] ->
          %{
            spent_usd: if(is_number(spent), do: spent * 1.0, else: 0.0),
            spawned_children: if(is_integer(spawned), do: spawned, else: 0)
          }

        _ ->
          %{spent_usd: 0.0, spawned_children: 0}
      end

    {:reply, metrics, state}
  end

  def handle_call({:put_timer, t}, _from, %{conn: conn} = state) do
    sql = """
    INSERT INTO timers (agent_id, timer_id, fire_at_ms, payload_json, fired)
    VALUES (?1, ?2, ?3, ?4, 0)
    ON CONFLICT(agent_id, timer_id) DO UPDATE SET
      fire_at_ms = excluded.fire_at_ms,
      payload_json = excluded.payload_json,
      fired = 0
    """

    res =
      exec_params(conn, sql, [
        t.agent_id,
        t.timer_id,
        t.fire_at_ms,
        Jason.encode!(t.payload)
      ])

    {:reply, res, state}
  end

  def handle_call({:mark_timer_fired, agent_id, timer_id}, _from, %{conn: conn} = state) do
    res =
      exec_params(
        conn,
        "UPDATE timers SET fired = 1 WHERE agent_id = ?1 AND timer_id = ?2",
        [agent_id, timer_id]
      )

    {:reply, res, state}
  end

  def handle_call({:delete_timer, agent_id, timer_id}, _from, %{conn: conn} = state) do
    res =
      exec_params(
        conn,
        "DELETE FROM timers WHERE agent_id = ?1 AND timer_id = ?2",
        [agent_id, timer_id]
      )

    {:reply, res, state}
  end

  def handle_call({:delete_timers_for_agent, agent_id}, _from, %{conn: conn} = state) do
    res = exec_params(conn, "DELETE FROM timers WHERE agent_id = ?1", [agent_id])
    {:reply, res, state}
  end

  def handle_call(:list_pending_timers, _from, %{conn: conn} = state) do
    sql = """
    SELECT timer_id, agent_id, fire_at_ms, payload_json
    FROM timers WHERE fired = 0
    ORDER BY fire_at_ms ASC
    """

    timers =
      conn
      |> query_all(sql, [])
      |> Enum.map(fn [timer_id, agent_id, fire_at_ms, payload_json] ->
        %{
          timer_id: timer_id,
          agent_id: agent_id,
          fire_at_ms: fire_at_ms,
          payload: Jason.decode!(payload_json)
        }
      end)

    {:reply, timers, state}
  end

  def handle_call({:kv_get, namespace, key}, _from, %{conn: conn} = state) do
    reply =
      case query_all(conn, "SELECT value_json FROM kv WHERE namespace = ?1 AND key = ?2", [
             namespace,
             key
           ]) do
        [[val]] -> {:ok, val}
        [] -> {:ok, nil}
      end

    {:reply, reply, state}
  end

  def handle_call({:kv_put, namespace, key, value_json}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)

    sql = """
    INSERT INTO kv (namespace, key, value_json, updated_at_ms)
    VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(namespace, key) DO UPDATE SET
      value_json = excluded.value_json,
      updated_at_ms = excluded.updated_at_ms
    """

    res = exec_params(conn, sql, [namespace, key, value_json, now])
    {:reply, res, state}
  end

  def handle_call({:kv_delete, namespace, key}, _from, %{conn: conn} = state) do
    res =
      exec_params(conn, "DELETE FROM kv WHERE namespace = ?1 AND key = ?2", [namespace, key])

    {:reply, res, state}
  end

  def handle_call({:kv_list, namespace, prefix, limit}, _from, %{conn: conn} = state) do
    safe_limit = clamp_limit(limit, 100, 200)
    prefix_str = if is_binary(prefix), do: prefix, else: ""

    keys =
      if prefix_str == "" do
        conn
        |> query_all(
          "SELECT key FROM kv WHERE namespace = ?1 ORDER BY updated_at_ms DESC LIMIT ?2",
          [namespace, safe_limit]
        )
        |> Enum.map(fn [k] -> k end)
      else
        pattern = escape_like(prefix_str) <> "%"

        conn
        |> query_all(
          "SELECT key FROM kv WHERE namespace = ?1 AND key LIKE ?2 ESCAPE '\\' ORDER BY updated_at_ms DESC LIMIT ?3",
          [namespace, pattern, safe_limit]
        )
        |> Enum.map(fn [k] -> k end)
      end

    {:reply, keys, state}
  end

  def handle_call(
        {:memory_put, namespace, key, content, tags, max_entries},
        _from,
        %{conn: conn} = state
      ) do
    norm_tags = normalize_tags(tags)
    tags_json = Jason.encode!(norm_tags)
    tags_text = Enum.join(norm_tags, " ")
    now = System.system_time(:millisecond)

    effective_max =
      case max_entries do
        nil -> 500
        n when is_integer(n) and n > 0 -> n
        _ -> 0
      end

    cap_check =
      cond do
        effective_max <= 0 ->
          {:error, :max_entries_exceeded}

        true ->
          case query_all_checked(
                 conn,
                 "SELECT 1 FROM memories WHERE namespace = ?1 AND key = ?2 LIMIT 1",
                 [namespace, key]
               ) do
            {:ok, [_ | _]} ->
              :ok

            {:ok, []} ->
              case query_all_checked(
                     conn,
                     "SELECT COUNT(*) FROM memories WHERE namespace = ?1",
                     [namespace]
                   ) do
                {:ok, [[count]]} when is_integer(count) and count < effective_max -> :ok
                {:ok, [[_]]} -> {:error, :max_entries_exceeded}
                _ -> {:error, :store_query_failed}
              end

            {:error, reason} ->
              {:error, reason}
          end
      end

    res =
      case cap_check do
        :ok ->
          sql = """
          INSERT INTO memories (namespace, key, content, tags_json, tags_text, updated_at_ms)
          VALUES (?1, ?2, ?3, ?4, ?5, ?6)
          ON CONFLICT(namespace, key) DO UPDATE SET
            content = excluded.content,
            tags_json = excluded.tags_json,
            tags_text = excluded.tags_text,
            updated_at_ms = excluded.updated_at_ms
          """

          exec_params(conn, sql, [namespace, key, content, tags_json, tags_text, now])

        {:error, reason} ->
          {:error, reason}
      end

    {:reply, res, state}
  end

  def handle_call({:memory_delete, namespace, key}, _from, %{conn: conn} = state) do
    res =
      exec_params(conn, "DELETE FROM memories WHERE namespace = ?1 AND key = ?2", [namespace, key])

    {:reply, res, state}
  end

  def handle_call({:memory_list, namespace, opts}, _from, %{conn: conn} = state) do
    limit = clamp_limit(Keyword.get(opts, :limit, 25), 25, 50)
    tag = normalize_single_tag(Keyword.get(opts, :tag))
    rows = do_memory_list(conn, namespace, tag, limit)
    {:reply, rows, state}
  end

  def handle_call({:memory_search, namespace, query, opts}, _from, %{conn: conn} = state) do
    limit = clamp_limit(Keyword.get(opts, :limit, 10), 10, 50)
    tag = normalize_single_tag(Keyword.get(opts, :tag))
    tokens = extract_fts_tokens(query)

    rows =
      case tokens do
        [] ->
          do_memory_list(conn, namespace, tag, limit)

        [single] ->
          run_fts_memory_query(conn, namespace, "\"#{single}\"", tag, limit)

        many ->
          and_q = Enum.map_join(many, " ", &"\"#{&1}\"")

          case run_fts_memory_query(conn, namespace, and_q, tag, limit) do
            [] ->
              or_q = Enum.map_join(many, " OR ", &"\"#{&1}\"")
              run_fts_memory_query(conn, namespace, or_q, tag, limit)

            hits ->
              hits
          end
      end

    {:reply, rows, state}
  end

  def handle_call({:search_events, agent_id, query, opts}, _from, %{conn: conn} = state) do
    limit = clamp_limit(Keyword.get(opts, :limit, 20), 20, 50)

    since_seq =
      case Keyword.get(opts, :since_seq, 0) do
        n when is_integer(n) and n > 0 -> n
        _ -> 0
      end

    kinds =
      opts
      |> Keyword.get(:kinds, [])
      |> List.wrap()
      |> Enum.filter(&(is_binary(&1) and &1 != "" and &1 != "*"))
      |> Enum.take(20)

    tokens =
      if is_binary(query) do
        query
        |> String.slice(0, 256)
        |> String.trim()
        |> String.split(~r/\s+/, trim: true)
        |> Enum.take(6)
      else
        []
      end

    {clauses, params, next_idx} = {["agent_id = ?1"], [agent_id], 2}

    {clauses, params, next_idx} =
      if since_seq > 0 do
        {clauses ++ ["seq > ?#{next_idx}"], params ++ [since_seq], next_idx + 1}
      else
        {clauses, params, next_idx}
      end

    {clauses, params, next_idx} =
      if kinds != [] do
        placeholders =
          kinds
          |> Enum.with_index(next_idx)
          |> Enum.map_join(", ", fn {_k, i} -> "?#{i}" end)

        {clauses ++ ["kind IN (#{placeholders})"], params ++ kinds, next_idx + length(kinds)}
      else
        {clauses, params, next_idx}
      end

    {clauses, params, next_idx} =
      Enum.reduce(tokens, {clauses, params, next_idx}, fn tok, {c, p, idx} ->
        like = "%" <> escape_like(String.downcase(tok)) <> "%"

        {
          c ++
            [
              "(LOWER(kind) LIKE ?#{idx} ESCAPE '\\' OR LOWER(payload_json) LIKE ?#{idx} ESCAPE '\\')"
            ],
          p ++ [like],
          idx + 1
        }
      end)

    sql = """
    SELECT seq, kind, payload_json, ts_ms
    FROM events
    WHERE #{Enum.join(clauses, " AND ")}
    ORDER BY seq DESC
    LIMIT ?#{next_idx}
    """

    events =
      conn
      |> query_all(sql, params ++ [limit])
      |> Enum.map(fn [seq, kind, payload_json, ts_ms] ->
        payload =
          if byte_size(payload_json) > 2_000 do
            %{"_truncated" => true, "preview" => String.slice(payload_json, 0, 2_000)}
          else
            case Jason.decode(payload_json) do
              {:ok, decoded} -> decoded
              _ -> %{"raw" => payload_json}
            end
          end

        %{
          "seq" => seq,
          "kind" => kind,
          "payload" => payload,
          "ts_ms" => ts_ms
        }
      end)

    {:reply, events, state}
  end

  def handle_call({:put_approval, agent_id, effect}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    effect_id = Map.fetch!(effect, "effect_id")

    # Reject duplicate effect_id to prevent approval payload swapping (TOCTOU).
    if query_all(
         conn,
         "SELECT 1 FROM pending_approvals WHERE agent_id = ?1 AND effect_id = ?2 LIMIT 1",
         [agent_id, effect_id]
       ) != [] do
      {:reply, {:error, :approval_already_exists}, state}
    else
      sql = """
      INSERT INTO pending_approvals (agent_id, effect_id, kind, input_json, created_at_ms)
      VALUES (?1, ?2, ?3, ?4, ?5)
      """

      res =
        exec_params(conn, sql, [
          agent_id,
          effect_id,
          Map.get(effect, "kind", ""),
          Jason.encode!(Map.get(effect, "input", %{})),
          now
        ])

      {:reply, res, state}
    end
  end

  def handle_call({:delete_approval, agent_id, effect_id}, _from, %{conn: conn} = state) do
    res =
      exec_params(
        conn,
        "DELETE FROM pending_approvals WHERE agent_id = ?1 AND effect_id = ?2",
        [agent_id, effect_id]
      )

    {:reply, res, state}
  end

  def handle_call({:delete_approvals_for_agent, agent_id}, _from, %{conn: conn} = state) do
    res = exec_params(conn, "DELETE FROM pending_approvals WHERE agent_id = ?1", [agent_id])
    {:reply, res, state}
  end

  def handle_call({:list_approvals, agent_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT effect_id, kind, input_json
    FROM pending_approvals
    WHERE agent_id = ?1
    ORDER BY created_at_ms ASC
    """

    approvals =
      conn
      |> query_all(sql, [agent_id])
      |> Enum.map(fn [effect_id, kind, input_json] ->
        %{
          "effect_id" => effect_id,
          "kind" => kind,
          "input" => Jason.decode!(input_json)
        }
      end)

    {:reply, approvals, state}
  end

  # -- Helpers --

  defp valid_sql_params?(params) when is_list(params) do
    Enum.all?(params, fn p -> is_nil(p) or is_binary(p) or is_integer(p) or is_float(p) end)
  end

  defp exec_params(conn, sql, params) do
    if valid_sql_params?(params) do
      case Sqlite3.prepare(conn, sql) do
        {:ok, stmt} ->
          try do
            with :ok <- Sqlite3.bind(stmt, params),
                 :done <- Sqlite3.step(conn, stmt) do
              :ok
            else
              other -> {:error, other}
            end
          rescue
            e -> {:error, e}
          after
            _ = Sqlite3.release(conn, stmt)
          end

        {:error, reason} ->
          {:error, reason}
      end
    else
      {:error, :invalid_sql_params}
    end
  end

  defp query_all(conn, sql, params) do
    case query_all_checked(conn, sql, params) do
      {:ok, rows} -> rows
      {:error, _} -> []
    end
  end

  defp query_all_checked(conn, sql, params) do
    if valid_sql_params?(params) do
      case Sqlite3.prepare(conn, sql) do
        {:ok, stmt} ->
          try do
            case Sqlite3.bind(stmt, params) do
              :ok -> collect_rows(conn, stmt, [])
              err -> {:error, err}
            end
          rescue
            e -> {:error, e}
          after
            _ = Sqlite3.release(conn, stmt)
          end

        err ->
          err
      end
    else
      {:error, :invalid_sql_params}
    end
  end

  defp collect_rows(conn, stmt, acc) do
    case Sqlite3.step(conn, stmt) do
      {:row, row} -> collect_rows(conn, stmt, [row | acc])
      :done -> {:ok, Enum.reverse(acc)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp do_memory_list(conn, namespace, nil, limit) do
    sql = """
    SELECT key, content, tags_json, updated_at_ms
    FROM memories
    WHERE namespace = ?1
    ORDER BY updated_at_ms DESC
    LIMIT ?2
    """

    conn
    |> query_all(sql, [namespace, limit])
    |> Enum.map(&row_to_memory/1)
  end

  defp do_memory_list(conn, namespace, tag, limit) do
    sql = """
    SELECT m.key, m.content, m.tags_json, m.updated_at_ms
    FROM memories m
    WHERE m.namespace = ?1
      AND EXISTS (SELECT 1 FROM json_each(m.tags_json) WHERE lower(value) = ?2)
    ORDER BY m.updated_at_ms DESC
    LIMIT ?3
    """

    conn
    |> query_all(sql, [namespace, tag, limit])
    |> Enum.map(&row_to_memory/1)
  end

  defp run_fts_memory_query(conn, namespace, fts_expr, nil, limit) do
    sql = """
    SELECT m.key, m.content, m.tags_json, m.updated_at_ms
    FROM memories m
    JOIN memories_fts ON memories_fts.rowid = m.id
    WHERE m.namespace = ?1
      AND memories_fts MATCH ?2
    ORDER BY bm25(memories_fts), m.updated_at_ms DESC
    LIMIT ?3
    """

    conn
    |> query_all(sql, [namespace, fts_expr, limit])
    |> Enum.map(&row_to_memory/1)
  end

  defp run_fts_memory_query(conn, namespace, fts_expr, tag, limit) do
    sql = """
    SELECT m.key, m.content, m.tags_json, m.updated_at_ms
    FROM memories m
    JOIN memories_fts ON memories_fts.rowid = m.id
    WHERE m.namespace = ?1
      AND memories_fts MATCH ?2
      AND EXISTS (SELECT 1 FROM json_each(m.tags_json) WHERE lower(value) = ?3)
    ORDER BY bm25(memories_fts), m.updated_at_ms DESC
    LIMIT ?4
    """

    conn
    |> query_all(sql, [namespace, fts_expr, tag, limit])
    |> Enum.map(&row_to_memory/1)
  end

  defp row_to_memory([key, content, tags_json, updated_at_ms]) do
    tags =
      case Jason.decode(tags_json) do
        {:ok, list} when is_list(list) -> list
        _ -> []
      end

    %{
      "key" => key,
      "content" => content,
      "tags" => tags,
      "updated_at_ms" => updated_at_ms
    }
  end

  defp extract_fts_tokens(query) when is_binary(query) do
    ~r/[[:alnum:]_]+/u
    |> Regex.scan(query)
    |> List.flatten()
    |> Enum.map(&String.downcase/1)
    |> Enum.uniq()
    |> Enum.take(12)
  end

  defp extract_fts_tokens(_), do: []

  defp normalize_tags(tags) when is_list(tags) do
    tags
    |> Enum.filter(&is_binary/1)
    |> Enum.map(&(&1 |> String.trim() |> String.downcase()))
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
    |> Enum.take(16)
  end

  defp normalize_tags(_), do: []

  defp normalize_single_tag(tag) when is_binary(tag) do
    case tag |> String.trim() |> String.downcase() do
      "" -> nil
      t -> t
    end
  end

  defp normalize_single_tag(_), do: nil

  defp clamp_limit(n, _default, max_val) when is_integer(n) and n > 0, do: min(n, max_val)
  defp clamp_limit(_, default, _max_val), do: default

  defp escape_like(str) do
    str
    |> String.replace("\\", "\\\\")
    |> String.replace("%", "\\%")
    |> String.replace("_", "\\_")
  end

  defp row_to_agent([id, name, spec_json, status, sha256, version, last_seq, created, updated]) do
    %{
      agent_id: id,
      name: name,
      spec: Jason.decode!(spec_json),
      status: status,
      artifact_sha256: sha256,
      artifact_version: version,
      last_seq: last_seq,
      created_at_ms: created,
      updated_at_ms: updated
    }
  end
end
