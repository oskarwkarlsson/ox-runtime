defmodule OxRuntime.Metrics do
  @moduledoc """
  Dashboard summaries and operator-only runtime/usage telemetry.

  - `dashboard_for_principal/1` returns a user-scoped overview of active bots,
    visible channels, latest channel activity previews, and which visible
    channels each bot participates in (strictly enforcing private-channel RBAC).
  - `admin_metrics/0` returns global LLM token/cost usage, tool/effect metrics,
    pending approvals across all agents, capability denials, SQLite/artifact
    storage footprint, and live BEAM VM telemetry (exposed only to `operator:*`).
  """

  alias OxRuntime.{ArtifactCache, Channels, LlmProvider, Store}
  alias OxRuntime.Gateway.Auth

  @spec dashboard_for_principal(String.t()) :: map()
  def dashboard_for_principal(principal) when is_binary(principal) do
    is_op = Auth.operator?(principal)
    visible_channels = Channels.list_for_principal(principal)
    latest_by_ch = Store.latest_channel_messages()
    approval_counts = Store.pending_approval_counts()
    all_agents = Store.list_agents()

    {all_pkgs_by_agent, alias_lookup, version_set} =
      if is_op do
        pkgs = Store.list_all_agent_packages() |> Enum.group_by(& &1.agent_id)

        aliases =
          Store.list_package_aliases()
          |> Map.new(fn a -> {{a.kind, a.name, a.alias}, a.version} end)

        versions =
          Store.list_package_version_summaries()
          |> MapSet.new(fn v -> {v.kind, v.name, v.version} end)

        {pkgs, aliases, versions}
      else
        {%{}, %{}, MapSet.new()}
      end

    {active_agents, terminated_agents} =
      Enum.split_with(all_agents, fn a -> a.status != "terminated" end)

    # Index visible channels by agent_id so private channels NEVER leak to non-member principals.
    channels_by_agent =
      Enum.reduce(visible_channels, %{}, fn ch, acc ->
        Enum.reduce(ch.members || [], acc, fn m, inner ->
          if m["member_type"] == "agent" do
            entry = %{
              "channel_id" => ch.channel_id,
              "name" => ch.name,
              "visibility" => ch.visibility,
              "trigger_mode" => m["trigger_mode"],
              "last_seq" => ch.last_seq
            }

            Map.update(inner, m["member_id"], [entry], fn list -> [entry | list] end)
          else
            inner
          end
        end)
      end)

    channels_payload =
      Enum.map(visible_channels, fn ch ->
        serialized = Channels.serialize(ch)
        agent_count = Enum.count(ch.members || [], &(&1["member_type"] == "agent"))
        human_count = Enum.count(ch.members || [], &(&1["member_type"] == "human"))

        serialized
        |> Map.put("agent_count", agent_count)
        |> Map.put("human_count", human_count)
        |> Map.put("last_message", Map.get(latest_by_ch, ch.channel_id))
      end)

    agents_payload =
      Enum.map(active_agents, fn a ->
        spec = if is_map(a.spec), do: a.spec, else: %{}
        raw_caps = Map.get(spec, "capabilities")
        caps = if is_map(raw_caps), do: raw_caps, else: %{}
        raw_llm = Map.get(caps, "llm.invoke")
        llm_grant = if is_map(raw_llm), do: raw_llm, else: %{}
        provider = Map.get(llm_grant, "default_provider") || LlmProvider.default_provider_name()

        cap_labels =
          caps
          |> Map.keys()
          |> Enum.reject(&(&1 in ["actor.send", "approval.required_for"]))
          |> Enum.sort()

        approval_gated = Map.get(caps, "approval.required_for", [])

        agent_channels =
          channels_by_agent
          |> Map.get(a.agent_id, [])
          |> Enum.sort_by(& &1["name"])

        agent_pkgs =
          if is_op do
            all_pkgs_by_agent
            |> Map.get(a.agent_id, [])
            |> Enum.map(fn p ->
              clean_ref = p.version_ref |> String.trim() |> String.trim_leading("@")

              target_ver =
                Map.get(alias_lookup, {p.kind, p.name, String.downcase(clean_ref)}, clean_ref)

              resolved =
                if MapSet.member?(version_set, {p.kind, p.name, target_ver}),
                  do: target_ver,
                  else: nil

              %{
                "kind" => p.kind,
                "name" => p.name,
                "version_ref" => clean_ref,
                "resolved_version" => resolved,
                "require_approval" => p.require_approval
              }
            end)
          else
            []
          end

        %{
          "agent_id" => a.agent_id,
          "name" => a.name || a.agent_id,
          "status" => a.status,
          "artifact_version" => a.artifact_version,
          "last_seq" => a.last_seq,
          "provider" => provider,
          "capabilities" => cap_labels,
          "approval_gated" => if(is_list(approval_gated), do: approval_gated, else: []),
          "channels" => agent_channels,
          "packages" => agent_pkgs,
          "pending_approvals" => if(is_op, do: Map.get(approval_counts, a.agent_id, 0), else: 0),
          "created_at_ms" => a.created_at_ms,
          "updated_at_ms" => a.updated_at_ms
        }
      end)

    active_count = Enum.count(active_agents, &(&1.status in ["active", "idle"]))
    hibernated_count = Enum.count(active_agents, &(&1.status == "hibernated"))
    paused_count = Enum.count(active_agents, &(&1.status == "paused"))
    total_ch_msgs = Enum.reduce(visible_channels, 0, fn ch, acc -> acc + (ch.last_seq || 0) end)

    total_pending_approvals =
      if is_op do
        Enum.reduce(approval_counts, 0, fn {_aid, c}, acc -> acc + c end)
      else
        0
      end

    %{
      "principal" => principal,
      "is_operator" => is_op,
      "totals" => %{
        "active_agents" => active_count,
        "hibernated_agents" => hibernated_count,
        "paused_agents" => paused_count,
        "terminated_agents" => length(terminated_agents),
        "visible_channels" => length(visible_channels),
        "channel_messages" => total_ch_msgs,
        "pending_approvals" => total_pending_approvals
      },
      "agents" => agents_payload,
      "channels" => channels_payload,
      "ts_ms" => System.system_time(:millisecond)
    }
  end

  @spec admin_metrics() :: map()
  def admin_metrics do
    store_metrics = Store.admin_metrics()
    {uptime_ms, _} = :erlang.statistics(:wall_clock)
    mem = :erlang.memory()

    active_actor_procs =
      if Process.whereis(OxRuntime.AgentSupervisor) do
        DynamicSupervisor.count_children(OxRuntime.AgentSupervisor)[:active] || 0
      else
        0
      end

    artifacts =
      if Process.whereis(OxRuntime.ArtifactCache) do
        ArtifactCache.stats()
      else
        %{count: 0, total_bytes: 0}
      end

    registered_providers = LlmProvider.registry() |> Map.keys() |> Enum.sort()

    runtime = %{
      "uptime_ms" => uptime_ms,
      "beam_memory_bytes" => %{
        "total" => mem[:total],
        "processes" => mem[:processes],
        "ets" => mem[:ets],
        "binary" => mem[:binary],
        "atom" => mem[:atom]
      },
      "beam_processes" => :erlang.system_info(:process_count),
      "schedulers" => :erlang.system_info(:schedulers_online),
      "active_actor_processes" => active_actor_procs,
      "default_llm_provider" => LlmProvider.default_provider_name(),
      "registered_llm_providers" => registered_providers,
      "artifacts_count" => artifacts.count,
      "artifacts_bytes" => artifacts.total_bytes
    }

    store_metrics
    |> Map.put("runtime", runtime)
    |> Map.put("ts_ms", System.system_time(:millisecond))
  end
end
