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

  CREATE INDEX IF NOT EXISTS idx_events_kind_ts ON events(kind, ts_ms DESC);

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
    channel_id TEXT,
    meta_json TEXT,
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

  CREATE TABLE IF NOT EXISTS channels (
    channel_id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE COLLATE NOCASE,
    topic TEXT NOT NULL DEFAULT '',
    visibility TEXT NOT NULL DEFAULT 'public',
    created_by TEXT NOT NULL,
    max_hops INTEGER NOT NULL DEFAULT 6,
    last_seq INTEGER NOT NULL DEFAULT 0,
    archived INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS channel_members (
    channel_id TEXT NOT NULL,
    member_id TEXT NOT NULL,
    member_type TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'member',
    trigger_mode TEXT NOT NULL DEFAULT 'auto',
    joined_at_ms INTEGER NOT NULL,
    PRIMARY KEY (channel_id, member_id),
    FOREIGN KEY (channel_id) REFERENCES channels(channel_id) ON DELETE CASCADE
  );

  CREATE INDEX IF NOT EXISTS idx_channel_members_member ON channel_members(member_id);

  CREATE TABLE IF NOT EXISTS channel_messages (
    channel_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    sender_name TEXT NOT NULL,
    sender_type TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'chat.message',
    body_json TEXT NOT NULL,
    hop_count INTEGER NOT NULL DEFAULT 0,
    ts_ms INTEGER NOT NULL,
    PRIMARY KEY (channel_id, seq),
    FOREIGN KEY (channel_id) REFERENCES channels(channel_id) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS package_versions (
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    runtime TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    manifest_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    published_by TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (kind, name, version)
  );

  CREATE INDEX IF NOT EXISTS idx_package_versions_lookup ON package_versions(kind, name, created_at_ms DESC);

  CREATE TABLE IF NOT EXISTS package_aliases (
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    alias TEXT NOT NULL,
    version TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (kind, name, alias),
    FOREIGN KEY (kind, name, version) REFERENCES package_versions(kind, name, version) ON DELETE CASCADE
  );

  CREATE TABLE IF NOT EXISTS agent_packages (
    agent_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    version_ref TEXT NOT NULL,
    require_approval INTEGER NOT NULL DEFAULT 0,
    updated_by TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, kind, name),
    FOREIGN KEY (agent_id) REFERENCES agents(agent_id) ON DELETE CASCADE
  );

  CREATE INDEX IF NOT EXISTS idx_agent_packages_agent ON agent_packages(agent_id);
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

  # -- Channels API --

  def create_channel(channel, server \\ __MODULE__),
    do: GenServer.call(server, {:create_channel, channel})

  def get_channel(channel_id, server \\ __MODULE__),
    do: GenServer.call(server, {:get_channel, channel_id})

  def get_channel_by_name(name, server \\ __MODULE__),
    do: GenServer.call(server, {:get_channel_by_name, name})

  def list_channels(server \\ __MODULE__),
    do: GenServer.call(server, :list_channels)

  def update_channel(channel_id, updates, server \\ __MODULE__),
    do: GenServer.call(server, {:update_channel, channel_id, updates})

  def upsert_channel_member(member, server \\ __MODULE__),
    do: GenServer.call(server, {:upsert_channel_member, member})

  def remove_channel_member(channel_id, member_id, server \\ __MODULE__),
    do: GenServer.call(server, {:remove_channel_member, channel_id, member_id})

  def list_channel_members(channel_id, server \\ __MODULE__),
    do: GenServer.call(server, {:list_channel_members, channel_id})

  def channel_member?(channel_id, member_id, server \\ __MODULE__),
    do: GenServer.call(server, {:channel_member?, channel_id, member_id})

  def get_channel_member(channel_id, member_id, server \\ __MODULE__),
    do: GenServer.call(server, {:get_channel_member, channel_id, member_id})

  def channel_turn_agent_stats(channel_id, server \\ __MODULE__),
    do: GenServer.call(server, {:channel_turn_agent_stats, channel_id})

  def list_channels_for_member(member_id, server \\ __MODULE__),
    do: GenServer.call(server, {:list_channels_for_member, member_id})

  def append_channel_message(channel_id, msg, server \\ __MODULE__),
    do: GenServer.call(server, {:append_channel_message, channel_id, msg})

  def list_channel_messages(channel_id, since_seq \\ 0, limit \\ 200, server \\ __MODULE__),
    do: GenServer.call(server, {:list_channel_messages, channel_id, since_seq, limit})

  def latest_channel_messages(server \\ __MODULE__),
    do: GenServer.call(server, :latest_channel_messages)

  def pending_approval_counts(server \\ __MODULE__),
    do: GenServer.call(server, :pending_approval_counts)

  def admin_metrics(server \\ __MODULE__),
    do: GenServer.call(server, :admin_metrics)

  # -- Packages & Skills Registry API --

  def publish_package_version(pkg, aliases \\ [], server \\ __MODULE__),
    do: GenServer.call(server, {:publish_package_version, pkg, aliases})

  def get_package_version(kind, name, version, server \\ __MODULE__),
    do: GenServer.call(server, {:get_package_version, kind, name, version})

  def list_package_versions(opts \\ [], server \\ __MODULE__),
    do: GenServer.call(server, {:list_package_versions, opts})

  def list_package_version_summaries(opts \\ [], server \\ __MODULE__),
    do: GenServer.call(server, {:list_package_version_summaries, opts})

  def set_package_alias(kind, name, alias_name, version, updated_by, server \\ __MODULE__),
    do: GenServer.call(server, {:set_package_alias, kind, name, alias_name, version, updated_by})

  def delete_package_alias(kind, name, alias_name, server \\ __MODULE__),
    do: GenServer.call(server, {:delete_package_alias, kind, name, alias_name})

  def count_active_pins_for_alias(kind, name, alias_name, server \\ __MODULE__),
    do: GenServer.call(server, {:count_active_pins_for_alias, kind, name, alias_name})

  def list_package_aliases(opts \\ [], server \\ __MODULE__),
    do: GenServer.call(server, {:list_package_aliases, opts})

  def resolve_package_ref(kind, name, version_ref, server \\ __MODULE__),
    do: GenServer.call(server, {:resolve_package_ref, kind, name, version_ref})

  def put_agent_package(entry, server \\ __MODULE__),
    do: GenServer.call(server, {:put_agent_package, entry})

  def delete_agent_package(agent_id, kind, name, server \\ __MODULE__),
    do: GenServer.call(server, {:delete_agent_package, agent_id, kind, name})

  def delete_agent_packages_for_agent(agent_id, server \\ __MODULE__),
    do: GenServer.call(server, {:delete_agent_packages_for_agent, agent_id})

  def list_agent_packages(agent_id, server \\ __MODULE__),
    do: GenServer.call(server, {:list_agent_packages, agent_id})

  def list_all_agent_packages(server \\ __MODULE__),
    do: GenServer.call(server, :list_all_agent_packages)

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
    # Safe idempotent migrations for pre-channel / pre-packages SQLite databases
    _ = Sqlite3.execute(conn, "ALTER TABLE pending_approvals ADD COLUMN channel_id TEXT;")
    _ = Sqlite3.execute(conn, "ALTER TABLE pending_approvals ADD COLUMN meta_json TEXT;")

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
      INSERT INTO pending_approvals (agent_id, effect_id, kind, input_json, channel_id, meta_json, created_at_ms)
      VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
      """

      channel_id =
        case Map.get(effect, "channel_id") do
          "chn_" <> _ = cid -> cid
          _ -> nil
        end

      meta =
        Map.take(effect, [
          "package",
          "package_kind",
          "package_version",
          "package_sha256",
          "runtime",
          "http_method",
          "http_url"
        ])

      meta_json = if map_size(meta) > 0, do: Jason.encode!(meta), else: nil

      res =
        exec_params(conn, sql, [
          agent_id,
          effect_id,
          Map.get(effect, "kind", ""),
          Jason.encode!(Map.get(effect, "input", %{})),
          channel_id,
          meta_json,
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
    SELECT effect_id, kind, input_json, channel_id, meta_json
    FROM pending_approvals
    WHERE agent_id = ?1
    ORDER BY created_at_ms ASC
    """

    approvals =
      conn
      |> query_all(sql, [agent_id])
      |> Enum.map(fn [effect_id, kind, input_json, channel_id, meta_json] ->
        base = %{
          "effect_id" => effect_id,
          "kind" => kind,
          "input" => Jason.decode!(input_json)
        }

        base =
          if is_binary(channel_id) and channel_id != "",
            do: Map.put(base, "channel_id", channel_id),
            else: base

        merge_approval_meta(base, meta_json)
      end)

    {:reply, approvals, state}
  end

  # -- Channels handle_call --

  def handle_call({:create_channel, ch}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    created = Map.get(ch, :created_at_ms, now)
    updated = Map.get(ch, :updated_at_ms, now)

    :ok = Sqlite3.execute(conn, "BEGIN IMMEDIATE;")

    reply =
      try do
        case query_all_checked(
               conn,
               "SELECT channel_id FROM channels WHERE LOWER(name) = LOWER(?1) LIMIT 1",
               [ch.name]
             ) do
          {:ok, [_existing]} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, :channel_already_exists}

          {:ok, []} ->
            sql = """
            INSERT INTO channels
              (channel_id, name, topic, visibility, created_by, max_hops, last_seq, archived, created_at_ms, updated_at_ms)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 0, ?7, ?8)
            """

            case exec_params(conn, sql, [
                   ch.channel_id,
                   ch.name,
                   Map.get(ch, :topic, ""),
                   Map.get(ch, :visibility, "public"),
                   Map.get(ch, :created_by, "operator:local"),
                   Map.get(ch, :max_hops, 6),
                   created,
                   updated
                 ]) do
              :ok ->
                :ok = Sqlite3.execute(conn, "COMMIT;")

                {:ok,
                 row_to_channel([
                   ch.channel_id,
                   ch.name,
                   Map.get(ch, :topic, ""),
                   Map.get(ch, :visibility, "public"),
                   Map.get(ch, :created_by, "operator:local"),
                   Map.get(ch, :max_hops, 6),
                   0,
                   0,
                   created,
                   updated
                 ])}

              err ->
                _ = Sqlite3.execute(conn, "ROLLBACK;")
                err
            end

          {:error, reason} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, reason}
        end
      rescue
        e ->
          _ = Sqlite3.execute(conn, "ROLLBACK;")
          {:error, e}
      end

    {:reply, reply, state}
  end

  def handle_call({:get_channel, channel_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT channel_id, name, topic, visibility, created_by, max_hops, last_seq, archived, created_at_ms, updated_at_ms
    FROM channels WHERE channel_id = ?1
    """

    reply =
      case query_all(conn, sql, [channel_id]) do
        [row] -> {:ok, row_to_channel(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:get_channel_by_name, name}, _from, %{conn: conn} = state) do
    sql = """
    SELECT channel_id, name, topic, visibility, created_by, max_hops, last_seq, archived, created_at_ms, updated_at_ms
    FROM channels WHERE LOWER(name) = LOWER(?1) LIMIT 1
    """

    reply =
      case query_all(conn, sql, [name]) do
        [row] -> {:ok, row_to_channel(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call(:list_channels, _from, %{conn: conn} = state) do
    sql = """
    SELECT channel_id, name, topic, visibility, created_by, max_hops, last_seq, archived, created_at_ms, updated_at_ms
    FROM channels
    WHERE archived = 0
    ORDER BY created_at_ms ASC
    """

    channels = conn |> query_all(sql, []) |> Enum.map(&row_to_channel/1)
    {:reply, channels, state}
  end

  def handle_call({:update_channel, channel_id, updates}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)

    sql = """
    SELECT channel_id, name, topic, visibility, created_by, max_hops, last_seq, archived, created_at_ms, updated_at_ms
    FROM channels WHERE channel_id = ?1
    """

    reply =
      case query_all(conn, sql, [channel_id]) do
        [row] ->
          ch = row_to_channel(row)
          topic = Map.get(updates, :topic, ch.topic)
          vis = Map.get(updates, :visibility, ch.visibility)
          max_hops = Map.get(updates, :max_hops, ch.max_hops)
          archived = if Map.get(updates, :archived, ch.archived), do: 1, else: 0

          upd = """
          UPDATE channels
          SET topic = ?1, visibility = ?2, max_hops = ?3, archived = ?4, updated_at_ms = ?5
          WHERE channel_id = ?6
          """

          case exec_params(conn, upd, [topic, vis, max_hops, archived, now, channel_id]) do
            :ok ->
              {:ok,
               %{
                 ch
                 | topic: topic,
                   visibility: vis,
                   max_hops: max_hops,
                   archived: archived == 1,
                   updated_at_ms: now
               }}

            err ->
              err
          end

        [] ->
          {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:upsert_channel_member, m}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    joined = Map.get(m, :joined_at_ms, now)

    sql = """
    INSERT INTO channel_members (channel_id, member_id, member_type, role, trigger_mode, joined_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(channel_id, member_id) DO UPDATE SET
      member_type = excluded.member_type,
      role = excluded.role,
      trigger_mode = excluded.trigger_mode
    """

    res =
      exec_params(conn, sql, [
        m.channel_id,
        m.member_id,
        m.member_type,
        Map.get(m, :role, "member"),
        Map.get(m, :trigger_mode, "auto"),
        joined
      ])

    {:reply, res, state}
  end

  def handle_call({:remove_channel_member, channel_id, member_id}, _from, %{conn: conn} = state) do
    res =
      exec_params(
        conn,
        "DELETE FROM channel_members WHERE channel_id = ?1 AND member_id = ?2",
        [channel_id, member_id]
      )

    {:reply, res, state}
  end

  def handle_call({:list_channel_members, channel_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT channel_id, member_id, member_type, role, trigger_mode, joined_at_ms
    FROM channel_members
    WHERE channel_id = ?1
    ORDER BY joined_at_ms ASC
    """

    members = conn |> query_all(sql, [channel_id]) |> Enum.map(&row_to_channel_member/1)
    {:reply, members, state}
  end

  def handle_call({:channel_member?, channel_id, member_id}, _from, %{conn: conn} = state) do
    rows =
      query_all(
        conn,
        "SELECT 1 FROM channel_members WHERE channel_id = ?1 AND member_id = ?2 LIMIT 1",
        [channel_id, member_id]
      )

    {:reply, rows != [], state}
  end

  def handle_call({:get_channel_member, channel_id, member_id}, _from, %{conn: conn} = state) do
    reply =
      case query_all(
             conn,
             """
             SELECT channel_id, member_id, member_type, role, trigger_mode, joined_at_ms
             FROM channel_members
             WHERE channel_id = ?1 AND member_id = ?2
             LIMIT 1
             """,
             [channel_id, member_id]
           ) do
        [row] -> {:ok, row_to_channel_member(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:channel_turn_agent_stats, channel_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT
      COALESCE(SUM(CASE WHEN sender_type = 'agent' THEN 1 ELSE 0 END), 0),
      COALESCE(SUM(CASE WHEN kind = 'channel.hop_limit' THEN 1 ELSE 0 END), 0)
    FROM channel_messages
    WHERE channel_id = ?1
      AND seq > COALESCE(
        (SELECT MAX(seq) FROM channel_messages WHERE channel_id = ?1 AND sender_type = 'human'),
        0
      )
    """

    stats =
      case query_all(conn, sql, [channel_id]) do
        [[agent_msgs, hop_notices]] ->
          %{
            agent_msgs: if(is_integer(agent_msgs), do: agent_msgs, else: 0),
            hop_notice_emitted: is_integer(hop_notices) and hop_notices > 0
          }

        _ ->
          %{agent_msgs: 0, hop_notice_emitted: false}
      end

    {:reply, stats, state}
  end

  def handle_call({:list_channels_for_member, member_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT c.channel_id, c.name, c.topic, c.visibility, c.created_by, c.max_hops, c.last_seq, c.archived, c.created_at_ms, c.updated_at_ms
    FROM channels c
    JOIN channel_members m ON m.channel_id = c.channel_id
    WHERE m.member_id = ?1 AND c.archived = 0
    ORDER BY c.created_at_ms ASC
    """

    channels = conn |> query_all(sql, [member_id]) |> Enum.map(&row_to_channel/1)
    {:reply, channels, state}
  end

  def handle_call({:append_channel_message, channel_id, msg}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    body = Map.get(msg, :body) || Map.get(msg, "body") || %{}
    body_json = Jason.encode!(body)

    message_id =
      Map.get(msg, :message_id) || Map.get(msg, "message_id") || OxRuntime.ID.generate("cmsg")

    sender_id = Map.get(msg, :sender_id) || Map.get(msg, "sender_id") || "system"
    sender_name = Map.get(msg, :sender_name) || Map.get(msg, "sender_name") || sender_id
    sender_type = Map.get(msg, :sender_type) || Map.get(msg, "sender_type") || "human"
    kind = Map.get(msg, :kind) || Map.get(msg, "kind") || "chat.message"
    hop_count = Map.get(msg, :hop_count) || Map.get(msg, "hop_count") || 0

    :ok = Sqlite3.execute(conn, "BEGIN IMMEDIATE;")

    reply =
      try do
        case query_all_checked(
               conn,
               "SELECT name, last_seq, archived FROM channels WHERE channel_id = ?1",
               [channel_id]
             ) do
          {:ok, [[ch_name, current_seq, 0]]} ->
            next_seq = current_seq + 1

            with :ok <-
                   exec_params(
                     conn,
                     "UPDATE channels SET last_seq = ?1, updated_at_ms = ?2 WHERE channel_id = ?3",
                     [next_seq, now, channel_id]
                   ),
                 :ok <-
                   exec_params(
                     conn,
                     """
                     INSERT INTO channel_messages
                       (channel_id, seq, message_id, sender_id, sender_name, sender_type, kind, body_json, hop_count, ts_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                     """,
                     [
                       channel_id,
                       next_seq,
                       message_id,
                       sender_id,
                       sender_name,
                       sender_type,
                       kind,
                       body_json,
                       hop_count,
                       now
                     ]
                   ) do
              :ok = Sqlite3.execute(conn, "COMMIT;")

              {:ok,
               %{
                 "v" => 0,
                 "type" => "channel.event",
                 "channel_id" => channel_id,
                 "channel_name" => ch_name,
                 "seq" => next_seq,
                 "persisted" => true,
                 "kind" => "channel.message",
                 "message_kind" => kind,
                 "message_id" => message_id,
                 "sender_id" => sender_id,
                 "sender_name" => sender_name,
                 "sender_type" => sender_type,
                 "body" => body,
                 "hop_count" => hop_count,
                 "ts_ms" => now
               }}
            else
              err ->
                _ = Sqlite3.execute(conn, "ROLLBACK;")
                err
            end

          {:ok, [[_ch_name, _seq, 1]]} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, :channel_archived}

          {:ok, []} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, :not_found}

          {:error, reason} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, reason}
        end
      rescue
        e ->
          _ = Sqlite3.execute(conn, "ROLLBACK;")
          {:error, e}
      end

    {:reply, reply, state}
  end

  def handle_call(
        {:list_channel_messages, channel_id, since_seq, limit},
        _from,
        %{conn: conn} = state
      ) do
    safe_since = if is_integer(since_seq) and since_seq >= 0, do: since_seq, else: 0
    safe_limit = clamp_limit(limit, 200, 5_000)

    sql = """
    SELECT m.channel_id, c.name, m.seq, m.message_id, m.sender_id, m.sender_name, m.sender_type, m.kind, m.body_json, m.hop_count, m.ts_ms
    FROM channel_messages m
    JOIN channels c ON c.channel_id = m.channel_id
    WHERE m.channel_id = ?1 AND m.seq > ?2
    ORDER BY m.seq ASC
    LIMIT ?3
    """

    messages =
      conn
      |> query_all(sql, [channel_id, safe_since, safe_limit])
      |> Enum.map(fn [
                       cid,
                       cname,
                       seq,
                       mid,
                       sid,
                       sname,
                       stype,
                       kind,
                       body_json,
                       hop_count,
                       ts
                     ] ->
        %{
          "v" => 0,
          "type" => "channel.event",
          "channel_id" => cid,
          "channel_name" => cname,
          "seq" => seq,
          "persisted" => true,
          "kind" => "channel.message",
          "message_kind" => kind,
          "message_id" => mid,
          "sender_id" => sid,
          "sender_name" => sname,
          "sender_type" => stype,
          "body" => Jason.decode!(body_json),
          "hop_count" => hop_count,
          "ts_ms" => ts
        }
      end)

    {:reply, messages, state}
  end

  def handle_call(:latest_channel_messages, _from, %{conn: conn} = state) do
    sql = """
    SELECT m.channel_id, m.seq, m.sender_name, m.sender_type, m.kind, m.body_json, m.ts_ms
    FROM channel_messages m
    JOIN (
      SELECT channel_id, MAX(seq) AS max_seq
      FROM channel_messages
      GROUP BY channel_id
    ) latest ON latest.channel_id = m.channel_id AND latest.max_seq = m.seq
    """

    by_channel =
      conn
      |> query_all(sql, [])
      |> Enum.reduce(%{}, fn [cid, seq, sname, stype, kind, body_json, ts], acc ->
        text =
          case Jason.decode(body_json) do
            {:ok, %{"text" => t}} when is_binary(t) -> String.slice(String.trim(t), 0, 140)
            _ -> ""
          end

        Map.put(acc, cid, %{
          "seq" => seq,
          "sender_name" => sname,
          "sender_type" => stype,
          "message_kind" => kind,
          "text_preview" => text,
          "ts_ms" => ts
        })
      end)

    {:reply, by_channel, state}
  end

  def handle_call(:pending_approval_counts, _from, %{conn: conn} = state) do
    counts =
      conn
      |> query_all("SELECT agent_id, COUNT(*) FROM pending_approvals GROUP BY agent_id", [])
      |> Map.new(fn [aid, cnt] -> {aid, cnt} end)

    {:reply, counts, state}
  end

  def handle_call(:admin_metrics, _from, %{conn: conn, db_path: db_path} = state) do
    # 1. Agent status breakdown
    status_rows = query_all(conn, "SELECT status, COUNT(*) FROM agents GROUP BY status", [])

    agents_by_status =
      Enum.reduce(
        status_rows,
        %{"active" => 0, "idle" => 0, "hibernated" => 0, "paused" => 0, "terminated" => 0},
        fn [st, cnt], acc -> Map.put(acc, st, cnt) end
      )

    total_agents = Enum.reduce(status_rows, 0, fn [_, cnt], acc -> acc + cnt end)
    agents_by_status = Map.put(agents_by_status, "total", total_agents)

    # 2. Channels summary
    [ch_total, ch_public, ch_private] =
      case query_all(
             conn,
             """
             SELECT
               COUNT(*),
               COALESCE(SUM(CASE WHEN visibility = 'public' THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(CASE WHEN visibility = 'private' THEN 1 ELSE 0 END), 0)
             FROM channels
             WHERE archived = 0
             """,
             []
           ) do
        [[t, pub, priv]] -> [t, pub, priv]
        _ -> [0, 0, 0]
      end

    [ch_msgs, ch_human_msgs, ch_agent_msgs, ch_sys_msgs, ch_hop_hits] =
      case query_all(
             conn,
             """
             SELECT
               COUNT(*),
               COALESCE(SUM(CASE WHEN sender_type = 'human' THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(CASE WHEN sender_type = 'agent' THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(CASE WHEN sender_type = 'system' THEN 1 ELSE 0 END), 0),
               COALESCE(SUM(CASE WHEN kind = 'channel.hop_limit' THEN 1 ELSE 0 END), 0)
             FROM channel_messages
             """,
             []
           ) do
        [[m, h, a, s, hops]] -> [m, h, a, s, hops]
        _ -> [0, 0, 0, 0, 0]
      end

    channels_summary = %{
      "total" => ch_total,
      "public" => ch_public,
      "private" => ch_private,
      "total_messages" => ch_msgs,
      "human_messages" => ch_human_msgs,
      "agent_messages" => ch_agent_msgs,
      "system_messages" => ch_sys_msgs,
      "hop_limit_hits" => ch_hop_hits
    }

    # 3. Storage & queue counts
    events_count = single_count(conn, "SELECT COUNT(*) FROM events")
    memories_count = single_count(conn, "SELECT COUNT(*) FROM memories")
    kv_count = single_count(conn, "SELECT COUNT(*) FROM kv")
    pending_timers = single_count(conn, "SELECT COUNT(*) FROM timers WHERE fired = 0")
    pending_approvals_count = single_count(conn, "SELECT COUNT(*) FROM pending_approvals")

    db_bytes =
      if is_binary(db_path) and db_path != ":memory:" do
        file_size_or_zero(db_path) +
          file_size_or_zero(db_path <> "-wal") +
          file_size_or_zero(db_path <> "-shm")
      else
        0
      end

    storage_summary = %{
      "events_count" => events_count,
      "memories_count" => memories_count,
      "kv_count" => kv_count,
      "pending_timers" => pending_timers,
      "pending_approvals" => pending_approvals_count,
      "db_bytes" => db_bytes
    }

    # 4. LLM Usage totals & by provider/model (strictly excluding WASM step fuel_used rows)
    [llm_calls, in_toks, out_toks, est_usd] =
      case query_all(
             conn,
             """
             SELECT
               COUNT(*),
               COALESCE(SUM(CAST(json_extract(payload_json, '$.input_tokens') AS INTEGER)), 0),
               COALESCE(SUM(CAST(json_extract(payload_json, '$.output_tokens') AS INTEGER)), 0),
               COALESCE(SUM(CAST(json_extract(payload_json, '$.estimated_usd') AS REAL)), 0.0)
             FROM events
             WHERE kind = 'usage.recorded'
               AND (json_extract(payload_json, '$.model') IS NOT NULL OR json_extract(payload_json, '$.input_tokens') IS NOT NULL)
             """,
             []
           ) do
        [[c, i, o, u]] -> [c, i, o, Float.round((u || 0.0) * 1.0, 6)]
        _ -> [0, 0, 0, 0.0]
      end

    by_provider_model =
      conn
      |> query_all(
        """
        SELECT
          COALESCE(NULLIF(json_extract(payload_json, '$.provider'), ''), 'default') AS provider,
          COALESCE(NULLIF(json_extract(payload_json, '$.model'), ''), 'unknown') AS model,
          COUNT(*) AS calls,
          COALESCE(SUM(CAST(json_extract(payload_json, '$.input_tokens') AS INTEGER)), 0) AS in_toks,
          COALESCE(SUM(CAST(json_extract(payload_json, '$.output_tokens') AS INTEGER)), 0) AS out_toks,
          COALESCE(SUM(CAST(json_extract(payload_json, '$.estimated_usd') AS REAL)), 0.0) AS usd
        FROM events
        WHERE kind = 'usage.recorded'
          AND (json_extract(payload_json, '$.model') IS NOT NULL OR json_extract(payload_json, '$.input_tokens') IS NOT NULL)
        GROUP BY provider, model
        ORDER BY (in_toks + out_toks) DESC, calls DESC
        LIMIT 50
        """,
        []
      )
      |> Enum.map(fn [prov, mod, calls, it, ot, usd] ->
        %{
          "provider" => prov,
          "model" => mod,
          "calls" => calls,
          "input_tokens" => it,
          "output_tokens" => ot,
          "total_tokens" => it + ot,
          "estimated_usd" => Float.round((usd || 0.0) * 1.0, 6)
        }
      end)

    # 5. Per-agent usage & activity rollup
    usage_by_agent =
      conn
      |> query_all(
        """
        SELECT
          agent_id,
          COUNT(*),
          COALESCE(SUM(CAST(json_extract(payload_json, '$.input_tokens') AS INTEGER)), 0),
          COALESCE(SUM(CAST(json_extract(payload_json, '$.output_tokens') AS INTEGER)), 0),
          COALESCE(SUM(CAST(json_extract(payload_json, '$.estimated_usd') AS REAL)), 0.0)
        FROM events
        WHERE kind = 'usage.recorded'
          AND (json_extract(payload_json, '$.model') IS NOT NULL OR json_extract(payload_json, '$.input_tokens') IS NOT NULL)
        GROUP BY agent_id
        """,
        []
      )
      |> Map.new(fn [aid, c, it, ot, usd] ->
        {aid,
         %{
           calls: c,
           input_tokens: it,
           output_tokens: ot,
           estimated_usd: Float.round((usd || 0.0) * 1.0, 6)
         }}
      end)

    tools_by_agent =
      conn
      |> query_all(
        """
        SELECT
          agent_id,
          COALESCE(SUM(CASE WHEN kind = 'effect.completed' THEN 1 ELSE 0 END), 0),
          COALESCE(SUM(CASE WHEN kind = 'capability.denied' THEN 1 ELSE 0 END), 0)
        FROM events
        WHERE kind IN ('effect.completed', 'capability.denied')
        GROUP BY agent_id
        """,
        []
      )
      |> Map.new(fn [aid, t, d] -> {aid, %{tools: t, denied: d}} end)

    memories_by_ns =
      conn
      |> query_all("SELECT namespace, COUNT(*) FROM memories GROUP BY namespace", [])
      |> Map.new(fn [ns, cnt] -> {ns, cnt} end)

    channels_by_agent =
      conn
      |> query_all(
        """
        SELECT cm.member_id, COUNT(*)
        FROM channel_members cm
        JOIN channels c ON c.channel_id = cm.channel_id
        WHERE cm.member_type = 'agent' AND c.archived = 0
        GROUP BY cm.member_id
        """,
        []
      )
      |> Map.new(fn [aid, cnt] -> {aid, cnt} end)

    by_agent =
      conn
      |> query_all(
        """
        SELECT agent_id, name, status, last_seq, updated_at_ms, created_at_ms,
               COALESCE(NULLIF(json_extract(spec_json, '$.capabilities.memory.namespace'), ''), agent_id)
        FROM agents
        ORDER BY updated_at_ms DESC
        LIMIT 200
        """,
        []
      )
      |> Enum.map(fn [aid, name, st, last_seq, updated, created, mem_ns] ->
        u =
          Map.get(usage_by_agent, aid, %{
            calls: 0,
            input_tokens: 0,
            output_tokens: 0,
            estimated_usd: 0.0
          })

        t = Map.get(tools_by_agent, aid, %{tools: 0, denied: 0})

        %{
          "agent_id" => aid,
          "name" => name || aid,
          "status" => st,
          "last_seq" => last_seq,
          "llm_calls" => u.calls,
          "input_tokens" => u.input_tokens,
          "output_tokens" => u.output_tokens,
          "total_tokens" => u.input_tokens + u.output_tokens,
          "estimated_usd" => u.estimated_usd,
          "tool_calls" => t.tools,
          "denied_calls" => t.denied,
          "memories_count" => Map.get(memories_by_ns, mem_ns, 0),
          "channels_count" => Map.get(channels_by_agent, aid, 0),
          "created_at_ms" => created,
          "updated_at_ms" => updated
        }
      end)

    # 6. Recent LLM calls for sparkbar chart (LLM calls only)
    recent_calls =
      conn
      |> query_all(
        """
        SELECT e.agent_id, COALESCE(a.name, e.agent_id), e.payload_json, e.ts_ms
        FROM events e
        LEFT JOIN agents a ON a.agent_id = e.agent_id
        WHERE e.kind = 'usage.recorded'
          AND (json_extract(e.payload_json, '$.model') IS NOT NULL OR json_extract(e.payload_json, '$.input_tokens') IS NOT NULL)
        ORDER BY e.ts_ms DESC
        LIMIT 30
        """,
        []
      )
      |> Enum.reverse()
      |> Enum.map(fn [aid, aname, pjson, ts] ->
        p =
          case Jason.decode(pjson) do
            {:ok, m} when is_map(m) -> m
            _ -> %{}
          end

        it = p["input_tokens"] || 0
        ot = p["output_tokens"] || 0

        %{
          "agent_id" => aid,
          "agent_name" => aname,
          "provider" => p["provider"] || "default",
          "model" => p["model"] || "unknown",
          "input_tokens" => it,
          "output_tokens" => ot,
          "total_tokens" => it + ot,
          "estimated_usd" => p["estimated_usd"] || 0.0,
          "ts_ms" => ts
        }
      end)

    # 7. Tool / effect breakdown (mutually exclusive ok + errors + denied == total)
    effects_by_kind =
      conn
      |> query_all(
        """
        SELECT
          COALESCE(NULLIF(json_extract(payload_json, '$.kind'), ''), 'unknown') AS eff_kind,
          COUNT(*) AS total,
          COALESCE(SUM(CASE
            WHEN kind = 'effect.completed'
             AND COALESCE(json_extract(payload_json, '$.status'), 'ok') IN ('ok', 'completed')
            THEN 1 ELSE 0 END), 0) AS ok_cnt,
          COALESCE(SUM(CASE
            WHEN kind = 'effect.completed'
             AND COALESCE(json_extract(payload_json, '$.status'), 'ok') NOT IN ('ok', 'completed', 'denied')
            THEN 1 ELSE 0 END), 0) AS err_cnt,
          COALESCE(SUM(CASE
            WHEN kind = 'capability.denied'
              OR (kind = 'effect.completed' AND json_extract(payload_json, '$.status') = 'denied')
            THEN 1 ELSE 0 END), 0) AS denied_cnt,
          AVG(CASE
            WHEN json_extract(payload_json, '$.duration_ms') IS NOT NULL
            THEN CAST(json_extract(payload_json, '$.duration_ms') AS REAL)
            WHEN json_extract(payload_json, '$.compile_ms') IS NOT NULL
            THEN CAST(json_extract(payload_json, '$.compile_ms') AS REAL)
            ELSE NULL
          END) AS avg_ms
        FROM events
        WHERE kind IN ('effect.completed', 'capability.denied')
        GROUP BY eff_kind
        ORDER BY total DESC
        LIMIT 50
        """,
        []
      )
      |> Enum.map(fn [ekind, total, ok_cnt, err_cnt, denied_cnt, avg_ms] ->
        %{
          "kind" => ekind,
          "total" => total,
          "ok" => ok_cnt,
          "errors" => err_cnt,
          "denied" => denied_cnt,
          "avg_duration_ms" => if(is_number(avg_ms), do: Float.round(avg_ms * 1.0, 1), else: nil)
        }
      end)

    # 8. Live pending approvals across all agents
    pending_approvals =
      conn
      |> query_all(
        """
        SELECT p.agent_id, COALESCE(a.name, p.agent_id), p.effect_id, p.kind, p.input_json, p.meta_json, p.created_at_ms
        FROM pending_approvals p
        LEFT JOIN agents a ON a.agent_id = p.agent_id
        ORDER BY p.created_at_ms ASC
        LIMIT 100
        """,
        []
      )
      |> Enum.map(fn [aid, aname, eid, kind, ijson, mjson, created] ->
        input =
          case Jason.decode(ijson) do
            {:ok, decoded} -> decoded
            _ -> %{}
          end

        %{
          "agent_id" => aid,
          "agent_name" => aname,
          "effect_id" => eid,
          "kind" => kind,
          "input" => input,
          "created_at_ms" => created
        }
        |> merge_approval_meta(mjson)
      end)

    # 9. Recent capability denials (security audit tail)
    recent_denials =
      conn
      |> query_all(
        """
        SELECT e.agent_id, COALESCE(a.name, e.agent_id), e.seq, e.payload_json, e.ts_ms
        FROM events e
        LEFT JOIN agents a ON a.agent_id = e.agent_id
        WHERE e.kind = 'capability.denied'
        ORDER BY e.ts_ms DESC
        LIMIT 25
        """,
        []
      )
      |> Enum.map(fn [aid, aname, seq, pjson, ts] ->
        p =
          case Jason.decode(pjson) do
            {:ok, m} when is_map(m) -> m
            _ -> %{}
          end

        %{
          "agent_id" => aid,
          "agent_name" => aname,
          "seq" => seq,
          "kind" => p["kind"] || "unknown",
          "reason" => p["reason"] || "denied",
          "ts_ms" => ts
        }
      end)

    # 10. Out-of-band package & skill version telemetry
    packages_by_version =
      conn
      |> query_all(
        """
        SELECT
          json_extract(payload_json, '$.package') AS pkg_name,
          COALESCE(NULLIF(json_extract(payload_json, '$.package_version'), ''), 'unknown') AS pkg_ver,
          COALESCE(NULLIF(json_extract(payload_json, '$.package_kind'), ''), 'tool') AS pkg_kind,
          COUNT(*) AS total,
          COALESCE(SUM(CASE
            WHEN kind = 'effect.completed'
             AND COALESCE(json_extract(payload_json, '$.status'), 'ok') IN ('ok', 'completed')
            THEN 1 ELSE 0 END), 0) AS ok_cnt,
          COALESCE(SUM(CASE
            WHEN kind = 'effect.completed'
             AND COALESCE(json_extract(payload_json, '$.status'), 'ok') NOT IN ('ok', 'completed', 'denied')
            THEN 1 ELSE 0 END), 0) AS err_cnt,
          COALESCE(SUM(CASE
            WHEN kind = 'capability.denied'
              OR (kind = 'effect.completed' AND json_extract(payload_json, '$.status') = 'denied')
            THEN 1 ELSE 0 END), 0) AS denied_cnt,
          AVG(CASE
            WHEN json_extract(payload_json, '$.duration_ms') IS NOT NULL
            THEN CAST(json_extract(payload_json, '$.duration_ms') AS REAL)
            ELSE NULL
          END) AS avg_ms
        FROM events
        WHERE kind IN ('effect.completed', 'capability.denied')
          AND json_extract(payload_json, '$.package') IS NOT NULL
          AND json_extract(payload_json, '$.package_version') IS NOT NULL
          AND json_extract(payload_json, '$.package_version') != ''
        GROUP BY pkg_kind, pkg_name, pkg_ver
        ORDER BY total DESC
        LIMIT 100
        """,
        []
      )
      |> Enum.map(fn [pname, pver, pkind, total, ok_cnt, err_cnt, denied_cnt, avg_ms] ->
        %{
          "kind" => pkind,
          "name" => pname,
          "version" => pver,
          "total" => total,
          "ok" => ok_cnt,
          "errors" => err_cnt,
          "denied" => denied_cnt,
          "avg_duration_ms" => if(is_number(avg_ms), do: Float.round(avg_ms * 1.0, 1), else: nil)
        }
      end)

    pkg_versions_total = single_count(conn, "SELECT COUNT(*) FROM package_versions")

    pkg_skills_count =
      single_count(conn, "SELECT COUNT(DISTINCT name) FROM package_versions WHERE kind = 'skill'")

    pkg_tools_count =
      single_count(conn, "SELECT COUNT(DISTINCT name) FROM package_versions WHERE kind = 'tool'")

    pkg_attached_count =
      single_count(
        conn,
        "SELECT COUNT(*) FROM agent_packages ap JOIN agents a ON a.agent_id = ap.agent_id WHERE a.status != 'terminated'"
      )

    reply = %{
      "agents_by_status" => agents_by_status,
      "channels" => channels_summary,
      "storage" => storage_summary,
      "llm_usage" => %{
        "totals" => %{
          "calls" => llm_calls,
          "input_tokens" => in_toks,
          "output_tokens" => out_toks,
          "total_tokens" => in_toks + out_toks,
          "estimated_usd" => est_usd
        },
        "by_provider_model" => by_provider_model,
        "by_agent" => by_agent,
        "recent_calls" => recent_calls
      },
      "effects_by_kind" => effects_by_kind,
      "packages" => %{
        "skills" => pkg_skills_count,
        "tools" => pkg_tools_count,
        "versions" => pkg_versions_total,
        "attachments" => pkg_attached_count,
        "by_version" => packages_by_version
      },
      "pending_approvals" => pending_approvals,
      "recent_denials" => recent_denials
    }

    {:reply, reply, state}
  end

  # -- Packages & Skills handle_call --

  def handle_call({:publish_package_version, pkg, aliases}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    created = Map.get(pkg, :created_at_ms, now)
    manifest_json = Jason.encode!(pkg.manifest)
    payload_json = Jason.encode!(pkg.payload)

    :ok = Sqlite3.execute(conn, "BEGIN IMMEDIATE;")

    reply =
      try do
        case query_all_checked(
               conn,
               """
               SELECT kind, name, version, sha256, runtime, description, manifest_json, payload_json, published_by, created_at_ms
               FROM package_versions
               WHERE kind = ?1 AND name = ?2 AND version = ?3
               LIMIT 1
               """,
               [pkg.kind, pkg.name, pkg.version]
             ) do
          {:ok, [existing_row]} ->
            existing = row_to_package_version(existing_row)

            if existing.sha256 == pkg.sha256 do
              with :ok <-
                     upsert_aliases_tx(
                       conn,
                       pkg.kind,
                       pkg.name,
                       pkg.version,
                       aliases,
                       pkg.published_by,
                       now
                     ) do
                :ok = Sqlite3.execute(conn, "COMMIT;")
                {:ok, :unchanged, existing}
              else
                err ->
                  _ = Sqlite3.execute(conn, "ROLLBACK;")
                  err
              end
            else
              _ = Sqlite3.execute(conn, "ROLLBACK;")
              {:error, :version_already_exists}
            end

          {:ok, []} ->
            sql = """
            INSERT INTO package_versions
              (kind, name, version, sha256, runtime, description, manifest_json, payload_json, published_by, created_at_ms)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            """

            with :ok <-
                   exec_params(conn, sql, [
                     pkg.kind,
                     pkg.name,
                     pkg.version,
                     pkg.sha256,
                     pkg.runtime,
                     pkg.description || "",
                     manifest_json,
                     payload_json,
                     pkg.published_by,
                     created
                   ]),
                 :ok <-
                   upsert_aliases_tx(
                     conn,
                     pkg.kind,
                     pkg.name,
                     pkg.version,
                     aliases,
                     pkg.published_by,
                     now
                   ) do
              :ok = Sqlite3.execute(conn, "COMMIT;")

              {:ok, :created,
               %{
                 kind: pkg.kind,
                 name: pkg.name,
                 version: pkg.version,
                 sha256: pkg.sha256,
                 runtime: pkg.runtime,
                 description: pkg.description || "",
                 manifest: pkg.manifest,
                 payload: pkg.payload,
                 published_by: pkg.published_by,
                 created_at_ms: created
               }}
            else
              err ->
                _ = Sqlite3.execute(conn, "ROLLBACK;")
                err
            end

          {:error, reason} ->
            _ = Sqlite3.execute(conn, "ROLLBACK;")
            {:error, reason}
        end
      rescue
        e ->
          _ = Sqlite3.execute(conn, "ROLLBACK;")
          {:error, e}
      end

    {:reply, reply, state}
  end

  def handle_call({:get_package_version, kind, name, version}, _from, %{conn: conn} = state) do
    sql = """
    SELECT kind, name, version, sha256, runtime, description, manifest_json, payload_json, published_by, created_at_ms
    FROM package_versions
    WHERE kind = ?1 AND name = ?2 AND version = ?3
    LIMIT 1
    """

    reply =
      case query_all(conn, sql, [kind, name, version]) do
        [row] -> {:ok, row_to_package_version(row)}
        [] -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:list_package_versions, opts}, _from, %{conn: conn} = state) do
    kind = Keyword.get(opts, :kind)
    name = Keyword.get(opts, :name)

    {clauses, params} =
      []
      |> then(fn acc -> if is_binary(kind), do: acc ++ [{"kind = ?", kind}], else: acc end)
      |> then(fn acc -> if is_binary(name), do: acc ++ [{"name = ?", name}], else: acc end)
      |> Enum.with_index(1)
      |> Enum.reduce({[], []}, fn {{frag, val}, idx}, {c, p} ->
        {c ++ [String.replace(frag, "?", "?#{idx}")], p ++ [val]}
      end)

    where = if clauses == [], do: "", else: "WHERE " <> Enum.join(clauses, " AND ")

    sql = """
    SELECT kind, name, version, sha256, runtime, description, manifest_json, payload_json, published_by, created_at_ms
    FROM package_versions
    #{where}
    ORDER BY kind ASC, name ASC, created_at_ms DESC
    LIMIT 1000
    """

    rows = conn |> query_all(sql, params) |> Enum.map(&row_to_package_version/1)
    {:reply, rows, state}
  end

  def handle_call({:list_package_version_summaries, opts}, _from, %{conn: conn} = state) do
    kind = Keyword.get(opts, :kind)
    name = Keyword.get(opts, :name)

    {clauses, params} =
      []
      |> then(fn acc -> if is_binary(kind), do: acc ++ [{"kind = ?", kind}], else: acc end)
      |> then(fn acc -> if is_binary(name), do: acc ++ [{"name = ?", name}], else: acc end)
      |> Enum.with_index(1)
      |> Enum.reduce({[], []}, fn {{frag, val}, idx}, {c, p} ->
        {c ++ [String.replace(frag, "?", "?#{idx}")], p ++ [val]}
      end)

    where = if clauses == [], do: "", else: "WHERE " <> Enum.join(clauses, " AND ")

    sql = """
    SELECT kind, name, version, sha256, runtime, description, manifest_json, published_by, created_at_ms
    FROM package_versions
    #{where}
    ORDER BY kind ASC, name ASC, created_at_ms DESC
    LIMIT 1000
    """

    rows = conn |> query_all(sql, params) |> Enum.map(&row_to_package_version_summary/1)
    {:reply, rows, state}
  end

  def handle_call(
        {:set_package_alias, kind, name, alias_name, version, updated_by},
        _from,
        %{conn: conn} = state
      ) do
    now = System.system_time(:millisecond)

    exists =
      query_all(
        conn,
        "SELECT 1 FROM package_versions WHERE kind = ?1 AND name = ?2 AND version = ?3 LIMIT 1",
        [kind, name, version]
      ) != []

    reply =
      if exists do
        upsert_aliases_tx(conn, kind, name, version, [alias_name], updated_by, now)
      else
        {:error, :version_not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:delete_package_alias, kind, name, alias_name}, _from, %{conn: conn} = state) do
    exists =
      query_all(
        conn,
        "SELECT 1 FROM package_aliases WHERE kind = ?1 AND name = ?2 AND alias = ?3 LIMIT 1",
        [kind, name, alias_name]
      ) != []

    res =
      if exists do
        exec_params(
          conn,
          "DELETE FROM package_aliases WHERE kind = ?1 AND name = ?2 AND alias = ?3",
          [kind, name, alias_name]
        )
      else
        {:error, :not_found}
      end

    {:reply, res, state}
  end

  def handle_call(
        {:count_active_pins_for_alias, kind, name, alias_name},
        _from,
        %{conn: conn} = state
      ) do
    sql = """
    SELECT COUNT(*)
    FROM agent_packages ap
    JOIN agents a ON a.agent_id = ap.agent_id
    WHERE a.status != 'terminated'
      AND ap.kind = ?1
      AND ap.name = ?2
      AND LOWER(LTRIM(ap.version_ref, '@')) = LOWER(?3)
    """

    cnt =
      case query_all(conn, sql, [kind, name, alias_name]) do
        [[n]] when is_integer(n) -> n
        _ -> 0
      end

    {:reply, cnt, state}
  end

  def handle_call({:list_package_aliases, opts}, _from, %{conn: conn} = state) do
    kind = Keyword.get(opts, :kind)
    name = Keyword.get(opts, :name)

    {clauses, params} =
      []
      |> then(fn acc -> if is_binary(kind), do: acc ++ [{"kind = ?", kind}], else: acc end)
      |> then(fn acc -> if is_binary(name), do: acc ++ [{"name = ?", name}], else: acc end)
      |> Enum.with_index(1)
      |> Enum.reduce({[], []}, fn {{frag, val}, idx}, {c, p} ->
        {c ++ [String.replace(frag, "?", "?#{idx}")], p ++ [val]}
      end)

    where = if clauses == [], do: "", else: "WHERE " <> Enum.join(clauses, " AND ")

    sql = """
    SELECT kind, name, alias, version, updated_by, updated_at_ms
    FROM package_aliases
    #{where}
    ORDER BY kind ASC, name ASC, alias ASC
    """

    rows =
      conn
      |> query_all(sql, params)
      |> Enum.map(fn [k, n, al, ver, by, ts] ->
        %{kind: k, name: n, alias: al, version: ver, updated_by: by, updated_at_ms: ts}
      end)

    {:reply, rows, state}
  end

  def handle_call({:resolve_package_ref, kind, name, version_ref}, _from, %{conn: conn} = state) do
    clean_ref = version_ref |> String.trim() |> String.trim_leading("@")
    alias_ref = String.downcase(clean_ref)

    # 1. Try case-insensitive alias lookup first, then exact immutable version
    {target_version, via_alias} =
      case query_all(
             conn,
             "SELECT version FROM package_aliases WHERE kind = ?1 AND name = ?2 AND alias = ?3 LIMIT 1",
             [kind, name, alias_ref]
           ) do
        [[ver]] -> {ver, alias_ref}
        [] -> {clean_ref, nil}
      end

    reply =
      case query_all(
             conn,
             """
             SELECT kind, name, version, sha256, runtime, description, manifest_json, payload_json, published_by, created_at_ms
             FROM package_versions
             WHERE kind = ?1 AND name = ?2 AND version = ?3
             LIMIT 1
             """,
             [kind, name, target_version]
           ) do
        [row] ->
          pkg = row_to_package_version(row)
          {:ok, %{package: pkg, resolved_version: pkg.version, via_alias: via_alias}}

        [] ->
          {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:put_agent_package, entry}, _from, %{conn: conn} = state) do
    now = System.system_time(:millisecond)
    req_ap = if Map.get(entry, :require_approval) in [true, 1], do: 1, else: 0

    sql = """
    INSERT INTO agent_packages (agent_id, kind, name, version_ref, require_approval, updated_by, updated_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
    ON CONFLICT(agent_id, kind, name) DO UPDATE SET
      version_ref = excluded.version_ref,
      require_approval = excluded.require_approval,
      updated_by = excluded.updated_by,
      updated_at_ms = excluded.updated_at_ms
    """

    res =
      exec_params(conn, sql, [
        entry.agent_id,
        entry.kind,
        entry.name,
        entry.version_ref,
        req_ap,
        Map.get(entry, :updated_by, "operator:api"),
        now
      ])

    {:reply, res, state}
  end

  def handle_call({:delete_agent_package, agent_id, kind, name}, _from, %{conn: conn} = state) do
    exists =
      query_all(
        conn,
        "SELECT 1 FROM agent_packages WHERE agent_id = ?1 AND kind = ?2 AND name = ?3 LIMIT 1",
        [agent_id, kind, name]
      ) != []

    res =
      if exists do
        exec_params(
          conn,
          "DELETE FROM agent_packages WHERE agent_id = ?1 AND kind = ?2 AND name = ?3",
          [agent_id, kind, name]
        )
      else
        {:error, :not_found}
      end

    {:reply, res, state}
  end

  def handle_call({:delete_agent_packages_for_agent, agent_id}, _from, %{conn: conn} = state) do
    res = exec_params(conn, "DELETE FROM agent_packages WHERE agent_id = ?1", [agent_id])
    {:reply, res, state}
  end

  def handle_call({:list_agent_packages, agent_id}, _from, %{conn: conn} = state) do
    sql = """
    SELECT agent_id, kind, name, version_ref, require_approval, updated_by, updated_at_ms
    FROM agent_packages
    WHERE agent_id = ?1
    ORDER BY kind ASC, name ASC
    """

    rows = conn |> query_all(sql, [agent_id]) |> Enum.map(&row_to_agent_package/1)
    {:reply, rows, state}
  end

  def handle_call(:list_all_agent_packages, _from, %{conn: conn} = state) do
    sql = """
    SELECT ap.agent_id, ap.kind, ap.name, ap.version_ref, ap.require_approval, ap.updated_by, ap.updated_at_ms
    FROM agent_packages ap
    JOIN agents a ON a.agent_id = ap.agent_id
    WHERE a.status != 'terminated'
    ORDER BY ap.agent_id ASC, ap.kind ASC, ap.name ASC
    """

    rows = conn |> query_all(sql, []) |> Enum.map(&row_to_agent_package/1)
    {:reply, rows, state}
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

  defp row_to_channel([
         id,
         name,
         topic,
         visibility,
         created_by,
         max_hops,
         last_seq,
         archived,
         created,
         updated
       ]) do
    %{
      channel_id: id,
      name: name,
      topic: topic,
      visibility: visibility,
      created_by: created_by,
      max_hops: max_hops,
      last_seq: last_seq,
      archived: archived == 1,
      created_at_ms: created,
      updated_at_ms: updated
    }
  end

  defp row_to_channel_member([cid, mid, mtype, role, tmode, joined]) do
    %{
      channel_id: cid,
      member_id: mid,
      member_type: mtype,
      role: role,
      trigger_mode: tmode,
      joined_at_ms: joined
    }
  end

  defp single_count(conn, sql) do
    case query_all(conn, sql, []) do
      [[cnt]] when is_integer(cnt) -> cnt
      _ -> 0
    end
  end

  defp file_size_or_zero(path) do
    case File.stat(path) do
      {:ok, %{size: size}} when is_integer(size) -> size
      _ -> 0
    end
  end

  defp upsert_aliases_tx(_conn, _kind, _name, _version, [], _by, _now), do: :ok

  defp upsert_aliases_tx(conn, kind, name, version, aliases, updated_by, now)
       when is_list(aliases) do
    sql = """
    INSERT INTO package_aliases (kind, name, alias, version, updated_by, updated_at_ms)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(kind, name, alias) DO UPDATE SET
      version = excluded.version,
      updated_by = excluded.updated_by,
      updated_at_ms = excluded.updated_at_ms
    """

    Enum.reduce_while(aliases, :ok, fn alias_name, :ok ->
      case exec_params(conn, sql, [kind, name, alias_name, version, updated_by, now]) do
        :ok -> {:cont, :ok}
        err -> {:halt, err}
      end
    end)
  end

  defp row_to_package_version([
         kind,
         name,
         version,
         sha256,
         runtime,
         description,
         manifest_json,
         payload_json,
         published_by,
         created_at_ms
       ]) do
    %{
      kind: kind,
      name: name,
      version: version,
      sha256: sha256,
      runtime: runtime,
      description: description,
      manifest: Jason.decode!(manifest_json),
      payload: Jason.decode!(payload_json),
      published_by: published_by,
      created_at_ms: created_at_ms
    }
  end

  defp row_to_package_version_summary([
         kind,
         name,
         version,
         sha256,
         runtime,
         description,
         manifest_json,
         published_by,
         created_at_ms
       ]) do
    %{
      kind: kind,
      name: name,
      version: version,
      sha256: sha256,
      runtime: runtime,
      description: description,
      manifest: Jason.decode!(manifest_json),
      published_by: published_by,
      created_at_ms: created_at_ms
    }
  end

  defp merge_approval_meta(base, meta_json) when is_binary(meta_json) and meta_json != "" do
    case Jason.decode(meta_json) do
      {:ok, meta} when is_map(meta) -> Map.merge(meta, base)
      _ -> base
    end
  end

  defp merge_approval_meta(base, _), do: base

  defp row_to_agent_package([
         agent_id,
         kind,
         name,
         version_ref,
         req_ap,
         updated_by,
         updated_at_ms
       ]) do
    %{
      agent_id: agent_id,
      kind: kind,
      name: name,
      version_ref: version_ref,
      require_approval: req_ap == 1,
      updated_by: updated_by,
      updated_at_ms: updated_at_ms
    }
  end
end
