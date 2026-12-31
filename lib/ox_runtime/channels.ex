defmodule OxRuntime.Channels do
  @moduledoc """
  Persisted multi-user, multi-agent conversation channels (`#name` / `chn_<ulid>`).

  Channels allow multiple human principals (`operator:*`, `user:*`) and multiple
  long-lived WASM agents (`agt_*`) to share a single persisted, real-time room:

  - Messages are persisted atomically in SQLite WAL (`channel_messages`) with
    monotonic per-channel `seq` numbers and replayed on join/reconnect.
  - Real-time fan-out over `OxRuntime.EventBus` delivers messages, live agent
    `stream.delta` tokens, tool execution summaries, and inline approval cards
    to every subscribed human simultaneously.
  - Smart multi-agent routing:
    - `trigger_mode: "auto"` (default): responds to every human message when
      the agent is the sole active bot in the channel; requires `@<agent-name>`
      mention when 2+ agents share the channel.
    - `trigger_mode: "always"` / `"mention"` / `"muted"` can be set per agent.
    - A per-channel `max_hops` guard (default `6`) prevents infinite agent-to-agent
      ping-pong while still allowing transparent multi-agent collaboration
      (e.g. `@architect` delegating to `@data-analyst` in front of humans).
  """

  alias OxRuntime.{EventBus, ID, Store}
  alias OxRuntime.Gateway.Auth

  @name_regex ~r/\A[a-z0-9][a-z0-9._-]{0,63}\z/
  @mention_regex ~r/(?:^|[^\w@])@([a-zA-Z0-9](?:[a-zA-Z0-9._-]{0,62}[a-zA-Z0-9])?)/
  @broadcast_mentions ~w(all everyone bots)
  @max_message_bytes 65_536
  @valid_visibilities ~w(public private)
  @valid_trigger_modes ~w(auto always mention muted)
  @valid_roles ~w(owner member observer)

  @doc """
  Normalizes a channel name by trimming whitespace, removing a leading `#`,
  and downcasing.
  """
  @spec normalize_name(term()) :: String.t() | nil
  def normalize_name(raw) when is_binary(raw) do
    raw
    |> String.trim()
    |> String.replace_prefix("#", "")
    |> String.trim()
    |> String.downcase()
    |> case do
      "" -> nil
      name -> name
    end
  end

  def normalize_name(_), do: nil

  @spec valid_name?(term()) :: boolean()
  def valid_name?(raw) do
    case normalize_name(raw) do
      nil -> false
      "chn_" <> _ -> false
      name -> Regex.match?(@name_regex, name)
    end
  end

  @doc """
  Resolves a channel by exact `chn_...` ID, `#name`, or case-insensitive `name`.
  """
  @spec resolve(String.t()) :: {:ok, map()} | {:error, :not_found}
  def resolve(id_or_name) when is_binary(id_or_name) do
    trimmed = String.trim(id_or_name)

    cond do
      trimmed == "" ->
        {:error, :not_found}

      String.starts_with?(trimmed, "chn_") ->
        Store.get_channel(trimmed)

      true ->
        case normalize_name(trimmed) do
          nil -> {:error, :not_found}
          name -> Store.get_channel_by_name(name)
        end
    end
  end

  def resolve(_), do: {:error, :not_found}

  @doc """
  Creates a new persisted channel and adds the creator plus optional initial
  `agents` and `members`.
  """
  @spec create(map(), String.t()) :: {:ok, map()} | {:error, term()}
  def create(params, creator_principal)
      when is_map(params) and is_binary(creator_principal) do
    raw_name = Map.get(params, "name")
    topic = normalize_topic(Map.get(params, "topic", ""))
    visibility = Map.get(params, "visibility", "public")
    max_hops = parse_max_hops(Map.get(params, "max_hops", 6))

    cond do
      not valid_name?(raw_name) ->
        {:error, :invalid_channel_name}

      visibility not in @valid_visibilities ->
        {:error, :invalid_visibility}

      is_nil(max_hops) ->
        {:error, :invalid_max_hops}

      true ->
        name = normalize_name(raw_name)
        channel_id = ID.generate("chn")

        with {:ok, resolved_agents} <- validate_initial_agents(Map.get(params, "agents", [])),
             {:ok, resolved_humans} <- validate_initial_humans(Map.get(params, "members", [])),
             {:ok, ch} <-
               Store.create_channel(%{
                 channel_id: channel_id,
                 name: name,
                 topic: topic,
                 visibility: visibility,
                 created_by: creator_principal,
                 max_hops: max_hops
               }),
             :ok <-
               Store.upsert_channel_member(%{
                 channel_id: channel_id,
                 member_id: creator_principal,
                 member_type: "human",
                 role: "owner",
                 trigger_mode: "muted"
               }),
             :ok <- persist_initial_agents(channel_id, resolved_agents),
             :ok <-
               persist_initial_humans(
                 channel_id,
                 resolved_humans,
                 MapSet.new([creator_principal | Enum.map(resolved_agents, &elem(&1, 0))])
               ) do
          {:ok, enrich_channel(ch)}
        end
    end
  end

  def create(_, _), do: {:error, :invalid_params}

  @doc """
  Lists all non-archived channels visible to `principal`, enriched with member metadata.
  """
  @spec list_for_principal(String.t()) :: [map()]
  def list_for_principal(principal) when is_binary(principal) do
    is_op = Auth.operator?(principal)

    Store.list_channels()
    |> Enum.filter(fn ch ->
      is_op or ch.visibility == "public" or Store.channel_member?(ch.channel_id, principal)
    end)
    |> Enum.map(&enrich_channel/1)
  end

  @doc """
  Returns an enriched channel map if `principal` is authorized to view it.
  """
  @spec get_for_principal(String.t(), String.t()) :: {:ok, map()} | {:error, term()}
  def get_for_principal(id_or_name, principal)
      when is_binary(id_or_name) and is_binary(principal) do
    with {:ok, ch} <- resolve(id_or_name),
         :ok <- authorize_read(ch, principal) do
      {:ok, enrich_channel(ch)}
    end
  end

  @spec authorize_read(map(), String.t()) :: :ok | {:error, :forbidden}
  def authorize_read(ch, principal) do
    if Auth.operator?(principal) or ch.visibility == "public" or
         Store.channel_member?(ch.channel_id, principal) do
      :ok
    else
      {:error, :forbidden}
    end
  end

  @spec authorize_post(map(), String.t()) :: :ok | {:error, :forbidden | :channel_archived}
  def authorize_post(ch, principal) do
    # Enforce private-channel RBAC BEFORE archive state (avoid private-channel existence oracle)
    # and enforce read-only "observer" role for non-operators.
    auth_res =
      cond do
        Auth.operator?(principal) ->
          :ok

        true ->
          case Store.get_channel_member(ch.channel_id, principal) do
            {:ok, %{role: "observer"}} ->
              {:error, :forbidden}

            {:ok, _member} ->
              :ok

            {:error, :not_found} ->
              if(ch.visibility == "public", do: :ok, else: {:error, :forbidden})
          end
      end

    with :ok <- auth_res do
      if ch.archived, do: {:error, :channel_archived}, else: :ok
    end
  end

  @doc """
  Adds (or updates) a human principal or agent member in a channel.
  Operators may add any human or active agent; non-operators may self-join `"public"` channels.
  """
  @spec add_member(String.t(), String.t(), map(), String.t()) ::
          {:ok, map()} | {:error, term()}
  def add_member(channel_ref, member_ref, opts, actor_principal)
      when is_binary(channel_ref) and is_binary(member_ref) and is_map(opts) and
             is_binary(actor_principal) do
    with {:ok, ch} <- resolve(channel_ref) do
      trimmed_ref = String.trim(member_ref)
      role = Map.get(opts, "role", "member")
      trigger_mode = Map.get(opts, "trigger_mode", "auto")

      cond do
        not Auth.operator?(actor_principal) and
            not (ch.visibility == "public" and trimmed_ref == actor_principal) ->
          {:error, :forbidden}

        ch.archived ->
          {:error, :channel_archived}

        trimmed_ref == "" or byte_size(trimmed_ref) > 128 ->
          {:error, :invalid_member}

        role not in @valid_roles ->
          {:error, :invalid_role}

        trigger_mode not in @valid_trigger_modes ->
          {:error, :invalid_trigger_mode}

        not Auth.operator?(actor_principal) and
            match?(
              {:ok, %{role: "observer"}},
              Store.get_channel_member(ch.channel_id, trimmed_ref)
            ) ->
          {:error, :forbidden}

        true ->
          requested_type =
            if Auth.operator?(actor_principal), do: Map.get(opts, "member_type"), else: "human"

          case resolve_member_target(trimmed_ref, requested_type) do
            {:ok, %{member_id: mid, member_type: mtype, display_name: dname}} ->
              eff_trigger = if mtype == "agent", do: trigger_mode, else: "muted"

              eff_role =
                if not Auth.operator?(actor_principal), do: "member", else: role

              member = %{
                channel_id: ch.channel_id,
                member_id: mid,
                member_type: mtype,
                role: eff_role,
                trigger_mode: eff_trigger
              }

              with :ok <- Store.upsert_channel_member(member) do
                EventBus.publish_channel(ch.channel_id, %{
                  "v" => 0,
                  "type" => "channel.event",
                  "channel_id" => ch.channel_id,
                  "channel_name" => ch.name,
                  "persisted" => false,
                  "kind" => "channel.member.joined",
                  "member_id" => mid,
                  "member_type" => mtype,
                  "display_name" => dname,
                  "role" => eff_role,
                  "trigger_mode" => eff_trigger,
                  "by" => actor_principal,
                  "ts_ms" => System.system_time(:millisecond)
                })

                {:ok,
                 %{
                   "channel_id" => ch.channel_id,
                   "member_id" => mid,
                   "member_type" => mtype,
                   "display_name" => dname,
                   "role" => eff_role,
                   "trigger_mode" => eff_trigger
                 }}
              end

            {:error, reason} ->
              {:error, reason}
          end
      end
    end
  end

  @doc """
  Removes a member from a channel (operator or self-leave).
  Verifies channel read authorization and actual membership before removing or
  publishing `channel.member.left` to prevent private-channel probes and forged events.
  """
  @spec remove_member(String.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def remove_member(channel_ref, member_ref, actor_principal)
      when is_binary(channel_ref) and is_binary(member_ref) and is_binary(actor_principal) do
    with {:ok, ch} <- resolve(channel_ref),
         :ok <- authorize_read(ch, actor_principal) do
      resolved_id =
        case OxRuntime.resolve_agent(member_ref) do
          {:ok, %{agent_id: aid}} -> aid
          _ -> String.trim(member_ref)
        end

      cond do
        not (Auth.operator?(actor_principal) or resolved_id == actor_principal) ->
          {:error, :forbidden}

        not Store.channel_member?(ch.channel_id, resolved_id) ->
          {:error, :not_a_member}

        true ->
          with :ok <- Store.remove_channel_member(ch.channel_id, resolved_id) do
            EventBus.publish_channel(ch.channel_id, %{
              "v" => 0,
              "type" => "channel.event",
              "channel_id" => ch.channel_id,
              "channel_name" => ch.name,
              "persisted" => false,
              "kind" => "channel.member.left",
              "member_id" => resolved_id,
              "by" => actor_principal,
              "ts_ms" => System.system_time(:millisecond)
            })

            :ok
          end
      end
    end
  end

  @doc """
  Lists persisted channel messages (`seq > since_seq`) after verifying read authorization.
  """
  @spec list_messages(String.t(), String.t(), non_neg_integer(), pos_integer()) ::
          {:ok, map(), [map()]} | {:error, term()}
  def list_messages(channel_ref, principal, since_seq \\ 0, limit \\ 200) do
    with {:ok, ch} <- resolve(channel_ref),
         :ok <- authorize_read(ch, principal) do
      msgs = Store.list_channel_messages(ch.channel_id, since_seq, limit)
      {:ok, ch, msgs}
    end
  end

  @doc """
  Posts a message to a channel as a human principal, persists it, broadcasts it
  live to all subscribers, and routes it to eligible agent members.
  """
  @spec post_human_message(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def post_human_message(channel_ref, principal, text, opts \\ [])
      when is_binary(channel_ref) and is_binary(principal) and is_binary(text) do
    trimmed = String.trim(text)

    cond do
      trimmed == "" ->
        {:error, :empty_message}

      byte_size(trimmed) > @max_message_bytes ->
        {:error, :message_too_large}

      true ->
        with {:ok, ch} <- resolve(channel_ref),
             :ok <- authorize_post(ch, principal) do
          # Auto-enroll human on first post to a public channel so member list stays accurate.
          unless Store.channel_member?(ch.channel_id, principal) do
            role = if(Auth.operator?(principal), do: "owner", else: "member")

            if Store.upsert_channel_member(%{
                 channel_id: ch.channel_id,
                 member_id: principal,
                 member_type: "human",
                 role: role,
                 trigger_mode: "muted"
               }) == :ok do
              EventBus.publish_channel(ch.channel_id, %{
                "v" => 0,
                "type" => "channel.event",
                "channel_id" => ch.channel_id,
                "channel_name" => ch.name,
                "persisted" => false,
                "kind" => "channel.member.joined",
                "member_id" => principal,
                "member_type" => "human",
                "display_name" => human_display_name(principal),
                "role" => role,
                "trigger_mode" => "muted",
                "by" => principal,
                "ts_ms" => System.system_time(:millisecond)
              })
            end
          end

          mentions = extract_mentions(trimmed)
          sender_name = human_display_name(principal)

          # Only operators may interrupt an agent's in-flight work across shared channels.
          safe_opts =
            if Auth.operator?(principal),
              do: opts,
              else: Keyword.put(opts, :delivery, "queue")

          do_persist_and_route(
            ch,
            %{
              sender_id: principal,
              sender_name: sender_name,
              sender_type: "human",
              kind: "chat.message",
              hop_count: 0,
              body: %{"text" => trimmed, "mentions" => mentions}
            },
            mentions,
            safe_opts
          )
        end
    end
  end

  @doc """
  Posts a message to a channel on behalf of an agent member (`agt_...`).
  Enforces channel membership and applies the `max_hops` anti-loop guard when
  forwarding mentions to peer agents.
  """
  @spec post_agent_message(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def post_agent_message(channel_ref, agent_id, text, opts \\ [])
      when is_binary(channel_ref) and is_binary(agent_id) and is_binary(text) do
    trimmed = String.trim(text)

    cond do
      trimmed == "" ->
        {:error, :empty_message}

      byte_size(trimmed) > @max_message_bytes ->
        {:error, :message_too_large}

      true ->
        with {:ok, ch} <- resolve(channel_ref),
             :ok <- if(ch.archived, do: {:error, :channel_archived}, else: :ok),
             :ok <-
               if(Store.channel_member?(ch.channel_id, agent_id),
                 do: :ok,
                 else: {:error, :not_a_member}
               ) do
          agent_name =
            case Store.get_agent(agent_id) do
              {:ok, %{name: n}} when is_binary(n) and n != "" -> n
              _ -> agent_id
            end

          # Compute authoritative hop count on the host (never trust guest-provided hop_count).
          %{agent_msgs: prior_agent_msgs} = Store.channel_turn_agent_stats(ch.channel_id)
          mentions = extract_mentions(trimmed)

          do_persist_and_route(
            ch,
            %{
              sender_id: agent_id,
              sender_name: agent_name,
              sender_type: "agent",
              kind: "chat.message",
              hop_count: prior_agent_msgs,
              body: %{"text" => trimmed, "mentions" => mentions}
            },
            mentions,
            Keyword.put(opts, :delivery, "queue")
          )
        end
    end
  end

  @doc """
  Publishes ephemeral real-time agent activity (tool badges, approval cards,
  stream lifecycle) to all subscribers of `channel_id` if `agent_id` is a member
  and the channel is not archived.
  """
  @spec publish_agent_activity(String.t(), String.t(), String.t() | nil, String.t(), map()) :: :ok
  def publish_agent_activity(channel_id, agent_id, agent_name, kind, payload)
      when is_binary(channel_id) and is_binary(agent_id) and is_binary(kind) and is_map(payload) do
    with {:ok, %{archived: false, name: ch_name}} <- Store.get_channel(channel_id),
         true <- Store.channel_member?(channel_id, agent_id) do
      publish_channel_activity_direct(channel_id, ch_name, agent_id, agent_name, kind, payload)
    end

    :ok
  end

  def publish_agent_activity(_, _, _, _, _), do: :ok

  @doc """
  Fast-path activity publisher for pre-verified streaming deltas (avoids hitting
  the SQLite Store GenServer on every streamed LLM token).
  """
  @spec publish_channel_activity_direct(
          String.t(),
          String.t(),
          String.t(),
          String.t() | nil,
          String.t(),
          map()
        ) :: :ok
  def publish_channel_activity_direct(channel_id, ch_name, agent_id, agent_name, kind, payload)
      when is_binary(channel_id) and is_binary(ch_name) and is_binary(agent_id) and
             is_binary(kind) and is_map(payload) do
    EventBus.publish_channel(channel_id, %{
      "v" => 0,
      "type" => "channel.event",
      "channel_id" => channel_id,
      "channel_name" => ch_name,
      "persisted" => false,
      "kind" => kind,
      "agent_id" => agent_id,
      "agent_name" => agent_name || agent_id,
      "payload" => payload,
      "ts_ms" => System.system_time(:millisecond)
    })

    :ok
  end

  @doc """
  Resolves `{:ok, channel_name}` if `agent_id` is a member of an active channel.
  Used by `AgentServer` once per LLM stream instead of per token.
  """
  @spec active_channel_name_for_agent(String.t(), String.t()) :: {:ok, String.t()} | :error
  def active_channel_name_for_agent(channel_id, agent_id)
      when is_binary(channel_id) and is_binary(agent_id) do
    with {:ok, %{archived: false, name: ch_name}} <- Store.get_channel(channel_id),
         true <- Store.channel_member?(channel_id, agent_id) do
      {:ok, ch_name}
    else
      _ -> :error
    end
  end

  def active_channel_name_for_agent(_, _), do: :error

  @doc """
  Extracts lowercased `@mention` targets from message text.
  """
  @spec extract_mentions(String.t()) :: [String.t()]
  def extract_mentions(text) when is_binary(text) do
    @mention_regex
    |> Regex.scan(text)
    |> Enum.map(fn [_, target] -> String.downcase(target) end)
    |> Enum.uniq()
  end

  def extract_mentions(_), do: []

  @doc """
  Serializes an enriched channel map to JSON-ready string-keyed map.
  """
  @spec serialize(map()) :: map()
  def serialize(ch) do
    %{
      "channel_id" => ch.channel_id,
      "name" => ch.name,
      "topic" => ch.topic,
      "visibility" => ch.visibility,
      "created_by" => ch.created_by,
      "max_hops" => ch.max_hops,
      "last_seq" => ch.last_seq,
      "archived" => ch.archived,
      "created_at_ms" => ch.created_at_ms,
      "updated_at_ms" => ch.updated_at_ms,
      "members" => Map.get(ch, :members, [])
    }
  end

  # -- Internal routing --

  defp do_persist_and_route(ch, msg_attrs, mentions, opts) do
    with {:ok, ev} <- Store.append_channel_message(ch.channel_id, msg_attrs) do
      EventBus.publish_channel(ch.channel_id, ev)
      dispatch_to_channel_agents(ch, ev, mentions, opts)
      {:ok, ev}
    end
  end

  defp dispatch_to_channel_agents(ch, ev, mentions, opts) do
    members = Store.list_channel_members(ch.channel_id)
    sender_id = ev["sender_id"]
    sender_type = ev["sender_type"]
    delivery = Keyword.get(opts, :delivery, "queue")

    %{agent_msgs: turn_agent_msgs, hop_notice_emitted: hop_notice_emitted} =
      Store.channel_turn_agent_stats(ch.channel_id)

    resolved_agents =
      members
      |> Enum.filter(&(&1.member_type == "agent"))
      |> Enum.flat_map(fn m ->
        case Store.get_agent(m.member_id) do
          {:ok, %{status: st} = ag} when st != "terminated" ->
            [Map.put(m, :agent_name, ag.name || ag.agent_id)]

          _ ->
            []
        end
      end)

    active_agent_count = Enum.count(resolved_agents, &(&1.trigger_mode != "muted"))

    targets =
      Enum.filter(resolved_agents, fn a ->
        a.member_id != sender_id and
          should_trigger?(a, active_agent_count, sender_type, mentions)
      end)

    # Host-authoritative anti-loop & anti-fanout ceiling:
    # A human turn allows 1 initial agent reply + up to `ch.max_hops` agent-to-agent hops.
    cond do
      targets == [] ->
        :ok

      sender_type == "agent" and turn_agent_msgs > ch.max_hops ->
        unless hop_notice_emitted do
          notice =
            "Agent-to-agent hop limit (#{ch.max_hops}) reached in ##{ch.name}; waiting for human input."

          case Store.append_channel_message(ch.channel_id, %{
                 sender_id: "runtime",
                 sender_name: "system",
                 sender_type: "system",
                 kind: "channel.hop_limit",
                 hop_count: turn_agent_msgs,
                 body: %{"text" => notice}
               }) do
            {:ok, sys_ev} -> EventBus.publish_channel(ch.channel_id, sys_ev)
            _ -> :ok
          end
        end

        :ok

      true ->
        # Bound simultaneous dispatches so N agents in `always` mode cannot explode fan-out.
        remaining_budget =
          if sender_type == "agent" do
            max(1, ch.max_hops + 1 - turn_agent_msgs)
          else
            max(1, ch.max_hops + 1)
          end

        bounded_targets = Enum.take(targets, remaining_budget)
        next_hop = if sender_type == "agent", do: turn_agent_msgs, else: 0

        member_roster =
          Enum.map(members, fn m ->
            if m.member_type == "agent" do
              name =
                case Enum.find(resolved_agents, &(&1.member_id == m.member_id)) do
                  %{agent_name: n} -> n
                  _ -> m.member_id
                end

              "@#{name}"
            else
              human_display_name(m.member_id)
            end
          end)

        Enum.each(bounded_targets, fn target ->
          # Delivered strictly as runtime-reserved `channel.message` from `"runtime"` so direct
          # callers or peer agents can never spoof channel routing metadata or sender identity.
          inbound = %{
            "v" => 0,
            "type" => "message",
            "id" => ev["message_id"],
            "from" => "runtime",
            "to" => target.member_id,
            "kind" => "channel.message",
            "delivery" => delivery,
            "body" => %{
              "text" => get_in(ev, ["body", "text"]) || "",
              "channel_id" => ch.channel_id,
              "channel_name" => ch.name,
              "channel_topic" => ch.topic,
              "channel_members" => member_roster,
              "sender_id" => sender_id,
              "sender_name" => ev["sender_name"],
              "sender_type" => sender_type,
              "hop_count" => next_hop,
              "mentions" => mentions
            },
            "ts_ms" => ev["ts_ms"]
          }

          deliver_async(target.member_id, inbound)
        end)
    end
  end

  defp should_trigger?(%{trigger_mode: "muted"}, _count, _sender_type, _mentions), do: false

  # In "always" mode, reply to every human message even in multi-bot channels,
  # while still requiring explicit @mention from peer agents (avoids unwanted ping-pong).
  defp should_trigger?(%{trigger_mode: "always"} = agent, _count, sender_type, mentions) do
    sender_type == "human" or agent_mentioned?(agent, mentions)
  end

  defp should_trigger?(%{trigger_mode: "mention"} = agent, _count, sender_type, mentions) do
    (sender_type == "human" and broadcast_mentioned?(mentions)) or
      agent_mentioned?(agent, mentions)
  end

  defp should_trigger?(%{trigger_mode: "auto"} = agent, active_count, sender_type, mentions) do
    cond do
      sender_type == "human" and (active_count <= 1 or broadcast_mentioned?(mentions)) -> true
      true -> agent_mentioned?(agent, mentions)
    end
  end

  defp should_trigger?(_, _, _, _), do: false

  defp broadcast_mentioned?(mentions) do
    Enum.any?(mentions, &(&1 in @broadcast_mentions))
  end

  defp agent_mentioned?(agent, mentions) do
    name_lc = String.downcase(agent.agent_name || "")
    id_lc = String.downcase(agent.member_id)
    name_lc in mentions or id_lc in mentions
  end

  defp deliver_async(agent_id, msg) do
    if Process.whereis(OxRuntime.TaskSupervisor) do
      _ =
        Task.Supervisor.start_child(OxRuntime.TaskSupervisor, fn ->
          _ = OxRuntime.send_message(agent_id, msg)
        end)
    else
      _ = Task.start(fn -> _ = OxRuntime.send_message(agent_id, msg) end)
    end

    :ok
  end

  defp enrich_channel(ch) do
    members =
      Store.list_channel_members(ch.channel_id)
      |> Enum.map(fn m ->
        {display_name, status} =
          if m.member_type == "agent" do
            case Store.get_agent(m.member_id) do
              {:ok, ag} -> {ag.name || ag.agent_id, ag.status}
              _ -> {m.member_id, "unknown"}
            end
          else
            {human_display_name(m.member_id), "online"}
          end

        %{
          "member_id" => m.member_id,
          "member_type" => m.member_type,
          "display_name" => display_name,
          "status" => status,
          "role" => m.role,
          "trigger_mode" => m.trigger_mode,
          "joined_at_ms" => m.joined_at_ms
        }
      end)

    Map.put(ch, :members, members)
  end

  defp validate_initial_agents([]), do: {:ok, []}
  defp validate_initial_agents(nil), do: {:ok, []}

  defp validate_initial_agents(agents) when is_list(agents) do
    Enum.reduce_while(agents, {:ok, []}, fn entry, {:ok, acc} ->
      {ref, trigger_mode} =
        case entry do
          s when is_binary(s) -> {s, "auto"}
          %{"agent" => s} = m when is_binary(s) -> {s, Map.get(m, "trigger_mode", "auto")}
          %{"id" => s} = m when is_binary(s) -> {s, Map.get(m, "trigger_mode", "auto")}
          %{"name" => s} = m when is_binary(s) -> {s, Map.get(m, "trigger_mode", "auto")}
          _ -> {nil, "auto"}
        end

      if is_binary(ref) and trigger_mode in @valid_trigger_modes do
        case resolve_agent_member(ref) do
          {:ok, %{member_id: mid}} ->
            {:cont, {:ok, [{mid, trigger_mode} | acc]}}

          {:error, reason} ->
            {:halt, {:error, reason}}
        end
      else
        {:halt, {:error, :invalid_agent_member}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp validate_initial_agents(_), do: {:error, :invalid_agents_list}

  defp persist_initial_agents(channel_id, resolved_agents) do
    Enum.each(resolved_agents, fn {mid, trigger_mode} ->
      :ok =
        Store.upsert_channel_member(%{
          channel_id: channel_id,
          member_id: mid,
          member_type: "agent",
          role: "member",
          trigger_mode: trigger_mode
        })
    end)

    :ok
  end

  defp validate_initial_humans([]), do: {:ok, []}
  defp validate_initial_humans(nil), do: {:ok, []}

  defp validate_initial_humans(humans) when is_list(humans) do
    valid =
      humans
      |> Enum.filter(&is_binary/1)
      |> Enum.map(&String.trim/1)
      |> Enum.filter(&(&1 != "" and byte_size(&1) <= 128))
      |> Enum.uniq()

    {:ok, valid}
  end

  defp validate_initial_humans(_), do: {:error, :invalid_members_list}

  defp persist_initial_humans(channel_id, humans, skip_ids) do
    Enum.each(humans, fn principal ->
      unless MapSet.member?(skip_ids, principal) do
        _ =
          Store.upsert_channel_member(%{
            channel_id: channel_id,
            member_id: principal,
            member_type: "human",
            role: "member",
            trigger_mode: "muted"
          })
      end
    end)

    :ok
  end

  defp resolve_member_target(ref, "agent"), do: resolve_agent_member(ref)

  defp resolve_member_target(ref, "human") do
    {:ok, %{member_id: ref, member_type: "human", display_name: human_display_name(ref)}}
  end

  defp resolve_member_target(ref, _auto) do
    cond do
      String.contains?(ref, ":") ->
        {:ok, %{member_id: ref, member_type: "human", display_name: human_display_name(ref)}}

      String.starts_with?(ref, "agt_") ->
        resolve_agent_member(ref)

      true ->
        case resolve_agent_member(ref) do
          {:ok, res} -> {:ok, res}
          {:error, _} -> {:error, :agent_not_found}
        end
    end
  end

  defp resolve_agent_member(ref) do
    case OxRuntime.resolve_agent(ref) do
      {:ok, %{status: "terminated"}} ->
        {:error, :agent_terminated}

      {:ok, %{agent_id: aid, name: name}} ->
        {:ok, %{member_id: aid, member_type: "agent", display_name: name || aid}}

      {:error, :not_found} ->
        {:error, :agent_not_found}
    end
  end

  defp human_display_name(principal) when is_binary(principal) do
    case String.split(principal, ":", parts: 2) do
      [_prefix, name] when name != "" -> name
      _ -> principal
    end
  end

  defp normalize_topic(t) when is_binary(t), do: t |> String.trim() |> String.slice(0, 280)
  defp normalize_topic(_), do: ""

  defp parse_max_hops(n) when is_integer(n) and n >= 1 and n <= 20, do: n
  defp parse_max_hops(nil), do: 6
  defp parse_max_hops(_), do: nil
end
