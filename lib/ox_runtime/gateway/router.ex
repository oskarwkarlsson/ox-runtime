defmodule OxRuntime.Gateway.Router do
  @moduledoc """
  Authenticated HTTP/REST and WebSocket gateway for `ox-runtime` (`/v0/...`).

  All routes require bearer token authentication via `OxRuntime.Gateway.Auth`.
  Kubernetes liveness/readiness probes remain isolated on `OxRuntime.HealthServer`.
  """

  use Plug.Router

  alias OxRuntime.{ArtifactCache, CapabilityProxy, Channels, ID, Metrics, Packages, Store}
  alias OxRuntime.Egress.FtlcCompiler
  alias OxRuntime.Gateway.{Auth, WebUI}

  @max_wasm_bytes 16 * 1024 * 1024
  @max_package_json_bytes 22 * 1024 * 1024
  @max_json_bytes 1 * 1024 * 1024
  @allowed_create_keys ~w(
    name preset prompt system_prompt purpose model provider greeting
    allow_hosts allow_services allow_s3_prefixes allow_s3_write_prefixes
    allow_regions duckdb_views require_approval
  )

  plug(:security_headers)
  plug(:authenticate_api)
  plug(:match)
  plug(:dispatch)

  get "/" do
    WebUI.serve(conn)
  end

  get "/ui" do
    WebUI.serve(conn)
  end

  get "/v0/ping" do
    send_json(conn, 200, %{
      "ok" => true,
      "v" => 0,
      "principal" => conn.assigns.principal,
      "ts_ms" => System.system_time(:millisecond)
    })
  end

  get "/v0/dashboard" do
    dashboard = Metrics.dashboard_for_principal(conn.assigns.principal)
    send_json(conn, 200, Map.put(dashboard, "ok", true))
  end

  get "/v0/admin/metrics" do
    require_operator(conn, fn conn ->
      send_json(conn, 200, Map.put(Metrics.admin_metrics(), "ok", true))
    end)
  end

  # -- Artifacts --

  get "/v0/artifacts" do
    require_operator(conn, fn conn ->
      send_json(conn, 200, %{"ok" => true, "artifacts" => ArtifactCache.list()})
    end)
  end

  post "/v0/artifacts" do
    require_operator(conn, fn conn ->
      content_type =
        conn
        |> get_req_header("content-type")
        |> List.first()
        |> to_string()
        |> String.downcase()

      with {:ok, raw_body, conn} <- read_bounded_body(conn, @max_wasm_bytes),
           {:ok, wasm_bytes} <- decode_artifact_payload(content_type, raw_body),
           :ok <- verify_wasm_magic(wasm_bytes),
           {:ok, sha256} <- OxRuntime.put_artifact(wasm_bytes) do
        send_json(conn, 201, %{
          "ok" => true,
          "sha256" => sha256,
          "bytes" => byte_size(wasm_bytes)
        })
      else
        {:error, :payload_too_large} ->
          send_error(conn, 413, "payload_too_large")

        {:error, reason} when reason in [:invalid_json, :invalid_base64, :invalid_wasm_magic] ->
          send_error(conn, 400, Atom.to_string(reason))

        {:error, reason} ->
          send_error(conn, 400, format_client_error(reason))
      end
    end)
  end

  post "/v0/artifacts/compile" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
        case FtlcCompiler.compile_agent(payload, %{}) do
          {:ok, res} ->
            send_json(conn, 201, Map.put(res, "ok", true))

          {:error, %{"status" => "denied"} = err} ->
            send_json(conn, 403, Map.put(err, "ok", false))

          {:error, err} when is_map(err) ->
            send_json(conn, 400, Map.put(err, "ok", false))
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
      end
    end)
  end

  # -- Agents --

  get "/v0/agents" do
    agents = OxRuntime.list_agents() |> Enum.map(&serialize_agent/1)
    send_json(conn, 200, %{"ok" => true, "agents" => agents})
  end

  post "/v0/agents" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
        if is_map(Map.get(payload, "spec")) do
          spec = Map.get(payload, "spec")
          init_config = Map.get(payload, "init", %{})

          if not is_map(init_config) do
            send_error(conn, 400, "invalid_init_config")
          else
            case OxRuntime.spawn_agent(spec, init_config) do
              {:ok, agent_id} ->
                send_json(conn, 201, %{
                  "ok" => true,
                  "agent_id" => agent_id,
                  "name" => Map.get(spec, "name")
                })

              {:error, :not_found} ->
                send_error(conn, 404, "artifact_not_found")

              {:error, reason} when reason in [:name_already_in_use, :agent_already_exists] ->
                send_error(conn, 409, Atom.to_string(reason))

              {:error, reason} ->
                send_error(conn, 400, format_client_error(reason))
            end
          end
        else
          # Strictly allowlist safe preset fields and forcibly bind owner to authenticated principal.
          params =
            payload
            |> Map.take(@allowed_create_keys)
            |> Map.put("owner", conn.assigns.principal)

          case OxRuntime.create_agent(params) do
            {:ok, %{agent_id: agent_id, name: name}} ->
              send_json(conn, 201, %{"ok" => true, "agent_id" => agent_id, "name" => name})

            {:error, :name_already_in_use} ->
              send_error(conn, 409, "name_already_in_use")

            {:error, :not_found} ->
              send_error(conn, 404, "artifact_not_found")

            {:error, reason} ->
              send_error(conn, 400, format_client_error(reason))
          end
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
      end
    end)
  end

  get "/v0/agents/:id_or_name" do
    require_operator(conn, fn conn ->
      case OxRuntime.read_agent_status(id_or_name) do
        {:error, :not_found} ->
          send_error(conn, 404, "not_found")

        {:ok, status} ->
          send_json(conn, 200, %{
            "ok" => true,
            "agent_id" => status.agent_id,
            "name" => status.name,
            "status" => status.status,
            "artifact_sha256" => status.artifact_sha256,
            "artifact_version" => status.artifact_version,
            "seq" => status.seq,
            "state" => status.state,
            "pending_approvals" => status.pending_approvals,
            "in_flight_effects" => status.in_flight_effects,
            "queued_messages" => status.queued_messages,
            "spent_usd" => status.spent_usd,
            "spawned_children" => status.spawned_children,
            "parent_agent_id" => status.parent_agent_id,
            "spawn_depth" => status.spawn_depth
          })
      end
    end)
  end

  get "/v0/agents/:id_or_name/events" do
    require_operator(conn, fn conn ->
      conn = fetch_query_params(conn)
      since_seq = parse_non_neg_int(conn.query_params["since_seq"], 0)
      limit = min(parse_positive_int(conn.query_params["limit"], 1_000), 10_000)

      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, %{agent_id: agent_id}} ->
          events = Store.list_events_limited(agent_id, since_seq, limit)
          send_json(conn, 200, %{"ok" => true, "agent_id" => agent_id, "events" => events})

        {:error, :not_found} ->
          send_error(conn, 404, "not_found")
      end
    end)
  end

  post "/v0/agents/:id_or_name/messages" do
    require_operator(conn, fn conn ->
      with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
           {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes),
           delivery <- Map.get(payload, "delivery", "queue"),
           true <- delivery in ["queue", "interrupt"] || {:error, :invalid_delivery},
           kind <- Map.get(payload, "kind", "chat.message"),
           true <-
             (is_binary(kind) and not CapabilityProxy.reserved_runtime_kind?(kind)) ||
               {:error, :reserved_message_kind},
           {:ok, body} <- extract_message_body(payload) do
        msg = %{
          "v" => 0,
          "type" => "message",
          "id" =>
            if(is_binary(Map.get(payload, "id")), do: payload["id"], else: ID.generate("msg")),
          "from" => conn.assigns.principal,
          "to" => agent_id,
          "kind" => kind,
          "delivery" => delivery,
          "body" => body,
          "ts_ms" => System.system_time(:millisecond)
        }

        case OxRuntime.send_message(agent_id, msg) do
          :ok ->
            send_json(conn, 202, %{"ok" => true, "delivered" => true, "id" => msg["id"]})

          {:error, :not_found} ->
            send_error(conn, 404, "not_found")

          {:error, :agent_terminated} ->
            send_error(conn, 409, "agent_terminated")

          {:error, :agent_paused} ->
            send_error(conn, 409, "agent_paused")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :not_found} -> send_error(conn, 404, "not_found")
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
        {:error, :invalid_delivery} -> send_error(conn, 400, "invalid_delivery")
        {:error, :reserved_message_kind} -> send_error(conn, 400, "reserved_message_kind")
        {:error, :missing_body} -> send_error(conn, 400, "missing_message_body")
      end
    end)
  end

  post "/v0/agents/:id_or_name/approvals/:effect_id" do
    require_operator(conn, fn conn ->
      with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
           {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes),
           decision <- Map.get(payload, "decision"),
           true <-
             decision in ["allow_once", "allow_session", "deny"] || {:error, :invalid_decision} do
        case OxRuntime.resolve_approval(agent_id, effect_id, decision, conn.assigns.principal) do
          :ok ->
            send_json(conn, 200, %{
              "ok" => true,
              "agent_id" => agent_id,
              "effect_id" => effect_id,
              "decision" => decision
            })

          {:error, :forbidden} ->
            send_error(conn, 403, "operator_principal_required")

          {:error, :approval_not_found} ->
            send_error(conn, 404, "approval_not_found")

          {:error, :not_found} ->
            send_error(conn, 404, "not_found")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :not_found} -> send_error(conn, 404, "not_found")
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
        {:error, :invalid_decision} -> send_error(conn, 400, "invalid_decision")
      end
    end)
  end

  post "/v0/agents/:id_or_name/pause" do
    require_operator(conn, fn conn ->
      with_resolved_agent(conn, id_or_name, fn id ->
        lifecycle_resp(conn, OxRuntime.pause_agent(id), id, "paused")
      end)
    end)
  end

  post "/v0/agents/:id_or_name/resume" do
    require_operator(conn, fn conn ->
      with_resolved_agent(conn, id_or_name, fn id ->
        lifecycle_resp(conn, OxRuntime.resume_agent(id), id, "idle")
      end)
    end)
  end

  post "/v0/agents/:id_or_name/hibernate" do
    require_operator(conn, fn conn ->
      with_resolved_agent(conn, id_or_name, fn id ->
        lifecycle_resp(conn, OxRuntime.hibernate_agent(id), id, "hibernated")
      end)
    end)
  end

  post "/v0/agents/:id_or_name/stop" do
    require_operator(conn, fn conn ->
      with_resolved_agent(conn, id_or_name, fn id ->
        lifecycle_resp(conn, OxRuntime.stop_agent(id), id, "terminated")
      end)
    end)
  end

  post "/v0/agents/:id_or_name/upgrade" do
    require_operator(conn, fn conn ->
      with {:ok, %{agent_id: agent_id}} <- OxRuntime.resolve_agent(id_or_name),
           {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes),
           sha256 when is_binary(sha256) and sha256 != "" <- Map.get(payload, "sha256"),
           version when is_binary(version) and version != "" <- Map.get(payload, "version") do
        case OxRuntime.upgrade_agent(agent_id, sha256, version) do
          :ok ->
            send_json(conn, 200, %{
              "ok" => true,
              "agent_id" => agent_id,
              "sha256" => sha256,
              "version" => version
            })

          {:error, :not_found} ->
            send_error(conn, 404, "not_found")

          {:error, :agent_terminated} ->
            send_error(conn, 409, "agent_terminated")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :not_found} -> send_error(conn, 404, "not_found")
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
        _ -> send_error(conn, 400, "missing_sha256_or_version")
      end
    end)
  end

  # -- Channels (persisted multi-user, multi-agent rooms) --

  get "/v0/channels" do
    channels =
      Channels.list_for_principal(conn.assigns.principal)
      |> Enum.map(&Channels.serialize/1)

    send_json(conn, 200, %{"ok" => true, "channels" => channels})
  end

  post "/v0/channels" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
        case Channels.create(payload, conn.assigns.principal) do
          {:ok, ch} ->
            send_json(conn, 201, %{"ok" => true, "channel" => Channels.serialize(ch)})

          {:error, :channel_already_exists} ->
            send_error(conn, 409, "channel_already_exists")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
      end
    end)
  end

  get "/v0/channels/:id_or_name" do
    case Channels.get_for_principal(id_or_name, conn.assigns.principal) do
      {:ok, ch} -> send_json(conn, 200, %{"ok" => true, "channel" => Channels.serialize(ch)})
      {:error, :not_found} -> send_error(conn, 404, "not_found")
      {:error, :forbidden} -> send_error(conn, 403, "forbidden")
    end
  end

  post "/v0/channels/:id_or_name/members" do
    with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
      member_ref =
        Map.get(payload, "member") || Map.get(payload, "member_id") || Map.get(payload, "agent")

      if not is_binary(member_ref) or String.trim(member_ref) == "" do
        send_error(conn, 400, "missing_member")
      else
        case Channels.add_member(id_or_name, member_ref, payload, conn.assigns.principal) do
          {:ok, member} ->
            send_json(conn, 200, %{"ok" => true, "member" => member})

          {:error, :not_found} ->
            send_error(conn, 404, "not_found")

          {:error, :agent_not_found} ->
            send_error(conn, 404, "agent_not_found")

          {:error, :forbidden} ->
            send_error(conn, 403, "forbidden")

          {:error, :channel_archived} ->
            send_error(conn, 409, "channel_archived")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      end
    else
      {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
      {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
    end
  end

  delete "/v0/channels/:id_or_name/members/:member_id" do
    case Channels.remove_member(id_or_name, member_id, conn.assigns.principal) do
      :ok -> send_json(conn, 200, %{"ok" => true})
      {:error, :not_found} -> send_error(conn, 404, "not_found")
      {:error, :not_a_member} -> send_error(conn, 404, "not_a_member")
      {:error, :forbidden} -> send_error(conn, 403, "forbidden")
      {:error, reason} -> send_error(conn, 400, format_client_error(reason))
    end
  end

  get "/v0/channels/:id_or_name/messages" do
    conn = fetch_query_params(conn)
    since_seq = parse_non_neg_int(conn.query_params["since_seq"], 0)
    limit = min(parse_positive_int(conn.query_params["limit"], 200), 5_000)

    case Channels.list_messages(id_or_name, conn.assigns.principal, since_seq, limit) do
      {:ok, ch, messages} ->
        send_json(conn, 200, %{
          "ok" => true,
          "channel_id" => ch.channel_id,
          "channel_name" => ch.name,
          "messages" => messages
        })

      {:error, :not_found} ->
        send_error(conn, 404, "not_found")

      {:error, :forbidden} ->
        send_error(conn, 403, "forbidden")
    end
  end

  post "/v0/channels/:id_or_name/messages" do
    with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
      text =
        case payload do
          %{"text" => t} when is_binary(t) -> t
          %{"body" => %{"text" => t}} when is_binary(t) -> t
          _ -> nil
        end

      delivery = Map.get(payload, "delivery", "queue")

      cond do
        not is_binary(text) or String.trim(text) == "" ->
          send_error(conn, 400, "missing_message_text")

        delivery not in ["queue", "interrupt"] ->
          send_error(conn, 400, "invalid_delivery")

        true ->
          case Channels.post_human_message(id_or_name, conn.assigns.principal, text,
                 delivery: delivery
               ) do
            {:ok, ev} ->
              send_json(conn, 201, %{"ok" => true, "message" => ev})

            {:error, :not_found} ->
              send_error(conn, 404, "not_found")

            {:error, :forbidden} ->
              send_error(conn, 403, "forbidden")

            {:error, :channel_archived} ->
              send_error(conn, 409, "channel_archived")

            {:error, reason} ->
              send_error(conn, 400, format_client_error(reason))
          end
      end
    else
      {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
      {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
    end
  end

  get "/v0/channels/:id_or_name/ws" do
    conn = fetch_query_params(conn)
    since_seq = parse_non_neg_int(conn.query_params["since_seq"], 0)

    with {:ok, ch} <- Channels.resolve(id_or_name),
         :ok <- Channels.authorize_read(ch, conn.assigns.principal) do
      safe_ws_upgrade(conn, %{
        principal: conn.assigns.principal,
        auto_subscribe_channel: ch.channel_id,
        since_seq: since_seq
      })
    else
      {:error, :not_found} -> send_error(conn, 404, "not_found")
      {:error, :forbidden} -> send_error(conn, 403, "forbidden")
    end
  end

  # -- Packages & Skills Registry (out-of-band versioned plugins) --

  get "/v0/packages" do
    require_operator(conn, fn conn ->
      conn = fetch_query_params(conn)
      raw_kind = conn.query_params["kind"]

      cond do
        is_binary(raw_kind) and raw_kind != "" and raw_kind not in ["skill", "tool"] ->
          send_error(conn, 400, "invalid_package_kind")

        true ->
          opts =
            []
            |> then(fn acc ->
              if raw_kind in ["skill", "tool"], do: Keyword.put(acc, :kind, raw_kind), else: acc
            end)
            |> then(fn acc ->
              case conn.query_params["name"] do
                n when is_binary(n) and n != "" -> Keyword.put(acc, :name, String.downcase(n))
                _ -> acc
              end
            end)

          send_json(conn, 200, %{"ok" => true, "packages" => Packages.list(opts)})
      end
    end)
  end

  get "/v0/packages/:kind/:name" do
    require_operator(conn, fn conn ->
      case Packages.get(kind, name) do
        {:ok, pkg} -> send_json(conn, 200, %{"ok" => true, "package" => pkg})
        {:error, :not_found} -> send_error(conn, 404, "not_found")
      end
    end)
  end

  post "/v0/packages" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_package_json_bytes) do
        case Packages.publish(payload, conn.assigns.principal) do
          {:ok, :created, pkg} ->
            send_json(conn, 201, %{"ok" => true, "status" => "created", "package" => pkg})

          {:ok, :unchanged, pkg} ->
            send_json(conn, 200, %{"ok" => true, "status" => "unchanged", "package" => pkg})

          {:error, :version_already_exists} ->
            send_error(conn, 409, "version_already_exists")

          {:error, :not_found} ->
            send_error(conn, 404, "wasm_artifact_not_found")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
      end
    end)
  end

  put "/v0/packages/:kind/:name/aliases/:alias_name" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes),
           version when is_binary(version) and version != "" <- Map.get(payload, "version") do
        case Packages.promote_alias(kind, name, alias_name, version, conn.assigns.principal) do
          {:ok, res} ->
            send_json(conn, 200, %{"ok" => true, "alias" => res})

          {:error, :version_not_found} ->
            send_error(conn, 404, "version_not_found")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
        _ -> send_error(conn, 400, "missing_version")
      end
    end)
  end

  delete "/v0/packages/:kind/:name/aliases/:alias_name" do
    require_operator(conn, fn conn ->
      conn = fetch_query_params(conn)
      force? = conn.query_params["force"] in ["1", "true"]

      case Packages.delete_alias(kind, name, alias_name, force: force?) do
        :ok -> send_json(conn, 200, %{"ok" => true})
        {:error, :not_found} -> send_error(conn, 404, "not_found")
        {:error, :alias_in_use} -> send_error(conn, 409, "alias_in_use")
        {:error, reason} -> send_error(conn, 400, format_client_error(reason))
      end
    end)
  end

  get "/v0/agents/:id_or_name/packages" do
    require_operator(conn, fn conn ->
      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, %{agent_id: agent_id}} ->
          send_json(conn, 200, %{
            "ok" => true,
            "agent_id" => agent_id,
            "packages" => Packages.list_for_agent(agent_id)
          })

        {:error, :not_found} ->
          send_error(conn, 404, "not_found")
      end
    end)
  end

  post "/v0/agents/:id_or_name/packages" do
    require_operator(conn, fn conn ->
      with {:ok, payload, conn} <- read_json_body(conn, @max_json_bytes) do
        case Packages.attach_to_agent(id_or_name, payload, conn.assigns.principal) do
          {:ok, attachment} ->
            send_json(conn, 200, %{"ok" => true, "attachment" => attachment})

          {:error, :package_or_agent_not_found} ->
            send_error(conn, 404, "package_or_agent_not_found")

          {:error, :agent_terminated} ->
            send_error(conn, 409, "agent_terminated")

          {:error, reason} ->
            send_error(conn, 400, format_client_error(reason))
        end
      else
        {:error, :payload_too_large} -> send_error(conn, 413, "payload_too_large")
        {:error, :invalid_json} -> send_error(conn, 400, "invalid_json")
      end
    end)
  end

  delete "/v0/agents/:id_or_name/packages/:kind/:name" do
    require_operator(conn, fn conn ->
      case Packages.detach_from_agent(id_or_name, kind, name, conn.assigns.principal) do
        :ok -> send_json(conn, 200, %{"ok" => true, "removed" => true})
        {:error, :not_found} -> send_error(conn, 404, "not_found")
        {:error, :agent_terminated} -> send_error(conn, 409, "agent_terminated")
        {:error, reason} -> send_error(conn, 400, format_client_error(reason))
      end
    end)
  end

  # -- WebSocket upgrade --

  get "/v0/ws" do
    safe_ws_upgrade(conn, %{principal: conn.assigns.principal})
  end

  get "/v0/agents/:id_or_name/ws" do
    require_operator(conn, fn conn ->
      conn = fetch_query_params(conn)
      since_seq = parse_non_neg_int(conn.query_params["since_seq"], 0)

      case OxRuntime.resolve_agent(id_or_name) do
        {:ok, %{agent_id: agent_id}} ->
          safe_ws_upgrade(conn, %{
            principal: conn.assigns.principal,
            auto_subscribe: agent_id,
            since_seq: since_seq
          })

        {:error, :not_found} ->
          send_error(conn, 404, "not_found")
      end
    end)
  end

  match _ do
    send_error(conn, 404, "not_found")
  end

  # -- Helpers --

  defp safe_ws_upgrade(conn, state) do
    conn
    |> WebSockAdapter.upgrade(
      OxRuntime.Gateway.Socket,
      state,
      timeout: 60_000,
      max_frame_size: @max_package_json_bytes
    )
    |> halt()
  rescue
    WebSockAdapter.UpgradeError ->
      conn
      |> put_resp_header("upgrade", "websocket")
      |> send_error(426, "websocket_upgrade_required")
  end

  defp require_operator(conn, fun) do
    if Auth.operator?(conn.assigns.principal) do
      fun.(conn)
    else
      send_error(conn, 403, "operator_principal_required")
    end
  end

  defp with_resolved_agent(conn, id_or_name, fun) do
    case OxRuntime.resolve_agent(id_or_name) do
      {:ok, %{agent_id: agent_id}} -> fun.(agent_id)
      {:error, :not_found} -> send_error(conn, 404, "not_found")
    end
  end

  defp parse_positive_int(nil, default), do: default

  defp parse_positive_int(raw, default) when is_binary(raw) do
    case Integer.parse(raw) do
      {n, ""} when n > 0 -> n
      _ -> default
    end
  end

  defp parse_positive_int(_, default), do: default

  defp format_client_error(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_client_error({tag, _detail}) when is_atom(tag), do: Atom.to_string(tag)
  defp format_client_error({tag, field, _}) when is_atom(tag), do: "#{tag}: #{field}"
  defp format_client_error(_other), do: "request_failed"

  defp authenticate_api(%{method: "GET", request_path: path} = conn, _opts)
       when path in ["/", "/ui"] do
    conn
  end

  defp authenticate_api(conn, _opts) do
    Auth.call(conn, [])
  end

  defp security_headers(conn, _opts) do
    conn
    |> put_resp_header("x-content-type-options", "nosniff")
    |> put_resp_header("cache-control", "no-store")
  end

  defp lifecycle_resp(conn, :ok, agent_id, status) do
    send_json(conn, 200, %{"ok" => true, "agent_id" => agent_id, "status" => status})
  end

  defp lifecycle_resp(conn, {:error, :not_found}, _agent_id, _status) do
    send_error(conn, 404, "not_found")
  end

  defp lifecycle_resp(conn, {:error, :agent_terminated}, _agent_id, _status) do
    send_error(conn, 409, "agent_terminated")
  end

  defp lifecycle_resp(conn, {:error, reason}, _agent_id, _status) do
    send_error(conn, 400, format_client_error(reason))
  end

  defp read_bounded_body(conn, max_bytes) do
    read_bounded_body(conn, max_bytes, [])
  end

  defp read_bounded_body(conn, remaining, chunks) do
    case Plug.Conn.read_body(conn, length: min(remaining + 1, 1_048_576), read_length: 262_144) do
      {:ok, chunk, conn} ->
        if byte_size(chunk) > remaining do
          {:error, :payload_too_large}
        else
          {:ok, IO.iodata_to_binary(Enum.reverse([chunk | chunks])), conn}
        end

      {:more, chunk, conn} ->
        if byte_size(chunk) > remaining do
          {:error, :payload_too_large}
        else
          read_bounded_body(conn, remaining - byte_size(chunk), [chunk | chunks])
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp read_json_body(conn, max_bytes) do
    with {:ok, raw, conn} <- read_bounded_body(conn, max_bytes),
         {:ok, decoded} when is_map(decoded) <- Jason.decode(raw) do
      {:ok, decoded, conn}
    else
      {:error, :payload_too_large} -> {:error, :payload_too_large}
      _ -> {:error, :invalid_json}
    end
  end

  defp decode_artifact_payload(content_type, raw_body) do
    if String.contains?(content_type, "application/json") do
      case Jason.decode(raw_body) do
        {:ok, %{"wasm_b64" => b64}} when is_binary(b64) ->
          case Base.decode64(b64) do
            {:ok, bytes} -> {:ok, bytes}
            :error -> {:error, :invalid_base64}
          end

        _ ->
          {:error, :invalid_json}
      end
    else
      {:ok, raw_body}
    end
  end

  defp verify_wasm_magic(<<0, "asm", _::binary>>), do: :ok
  defp verify_wasm_magic(_), do: {:error, :invalid_wasm_magic}

  defp extract_message_body(%{"body" => body}) when is_map(body), do: {:ok, body}
  defp extract_message_body(%{"text" => text}) when is_binary(text), do: {:ok, %{"text" => text}}
  defp extract_message_body(_), do: {:error, :missing_body}

  defp parse_non_neg_int(nil, default), do: default

  defp parse_non_neg_int(raw, default) when is_binary(raw) do
    case Integer.parse(raw) do
      {n, ""} when n >= 0 -> n
      _ -> default
    end
  end

  defp parse_non_neg_int(_, default), do: default

  defp serialize_agent(a) do
    %{
      "agent_id" => a.agent_id,
      "name" => a.name,
      "status" => a.status,
      "artifact_sha256" => a.artifact_sha256,
      "artifact_version" => a.artifact_version,
      "last_seq" => a.last_seq,
      "created_at_ms" => a.created_at_ms,
      "updated_at_ms" => a.updated_at_ms
    }
  end

  defp send_json(conn, status, map) do
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(map))
  end

  defp send_error(conn, status, error) do
    send_json(conn, status, %{"ok" => false, "error" => error})
  end
end
