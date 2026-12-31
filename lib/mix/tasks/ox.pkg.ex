defmodule Mix.Tasks.Ox.Pkg do
  @shortdoc "Publish, promote, list, attach, or detach versioned skills and tool plugins"

  @moduledoc """
  Manage out-of-band versioned skills and tools in `ox-runtime` over local UDS
  or a remote gateway (`--url` + `--token` or `OX_RUNTIME_API_URL` + `OX_RUNTIME_API_TOKEN`).

  Usage:

      # List published skills & tools with versions and aliases:
      mix ox.pkg list [--kind skill|tool] [--name <pkg>]

      # Inspect a single package (versions, aliases, active bot attachments):
      mix ox.pkg get <skill|tool> <name>

      # Publish a package from a JSON bundle file (skill, js/cpp/c script, wasm, or http tool):
      mix ox.pkg publish --file ./pkg.json [--wasm ./tool.wasm] [--alias stable,canary]

      # Quick-publish a SKILL.md directly from Markdown (+ optional --ref reference files):
      mix ox.pkg publish --skill ./SKILL.md --name lakehouse-finops --version 1.0.0 --description "S3 Parquet guide" --ref ./schema.md --alias stable

      # Quick-publish a declarative HTTP API tool:
      mix ox.pkg publish --http-url "https://api.example.com/v1/items/{{id}}" --name ext_lookup --version 1.0.0 --http-method GET --auth-env OX_TOOL_SECRET_EXT --alias stable

      # Promote or roll back an alias (stable, canary) to any immutable version:
      mix ox.pkg promote skill lakehouse-finops stable 1.1.0

      # Delete an alias (use --force if active bots still pin it):
      mix ox.pkg alias-delete skill lakehouse-finops canary [--force]

      # List packages attached to an agent:
      mix ox.pkg attached finops-analyst

      # Attach or upgrade/rollback a skill or tool on an agent (zero restart):
      mix ox.pkg attach finops-analyst skill lakehouse-finops stable
      mix ox.pkg attach finops-analyst tool fx_convert 1.0.0 [--approval]

      # Detach a skill or tool from an agent:
      mix ox.pkg detach finops-analyst tool fx_convert
  """

  use Mix.Task

  alias OxRuntime.Gateway.WsClient
  alias OxRuntime.TerminalChat
  alias OxRuntime.Transport.Client

  @impl true
  def run(args) do
    {opts, positional, invalid} =
      OptionParser.parse(args,
        strict: [
          socket: :string,
          url: :string,
          token: :string,
          from: :string,
          kind: :string,
          file: :string,
          skill: :string,
          ref: :keep,
          wasm: :string,
          http_url: :string,
          http_method: :string,
          auth_env: :string,
          parameters: :string,
          name: :string,
          version: :string,
          description: :string,
          alias: :keep,
          approval: :boolean,
          force: :boolean
        ]
      )

    if invalid != [] do
      Mix.raise("ox.pkg invalid options: #{inspect(invalid)}")
    end

    from_addr = non_empty(opts[:from]) || "operator:local"

    case positional do
      ["list"] ->
        frame =
          %{"type" => "package.list", "from" => from_addr}
          |> maybe_put("kind", opts[:kind])
          |> maybe_put("name", opts[:name])

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "packages" => []}} ->
              IO.puts("(no packages published)")

            {:ok, %{"ok" => true, "packages" => pkgs}} ->
              Enum.each(pkgs, fn p ->
                aliases =
                  (p["aliases"] || %{})
                  |> Enum.map_join(", ", fn {k, v} -> "#{k}->#{v}" end)

                vers = Enum.map_join(p["versions"] || [], ", ", & &1["version"])

                IO.puts(
                  "#{p["kind"]}\t#{p["name"]}\t[#{p["runtime"]}]\tversions=[#{vers}]\taliases=[#{aliases}]\tattached=#{p["attached_agents"]}"
                )
              end)

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg list failed: #{err}")

            other ->
              Mix.raise("ox.pkg list failed: #{inspect(other)}")
          end
        end)

      ["get", kind, name] ->
        frame = %{"type" => "package.get", "from" => from_addr, "kind" => kind, "name" => name}

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "package" => pkg}} ->
              IO.puts(Jason.encode!(pkg, pretty: true))

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg get failed: #{err}")

            other ->
              Mix.raise("ox.pkg get failed: #{inspect(other)}")
          end
        end)

      ["publish"] ->
        payload = build_publish_payload(opts)

        with_conn(opts, fn conn ->
          frame = Map.merge(payload, %{"type" => "package.publish", "from" => from_addr})

          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "status" => st, "package" => p}} ->
              IO.puts(
                "Published #{p["kind"]} #{p["name"]}@#{p["version"]} (#{st}, sha256=#{String.slice(p["sha256"], 0, 12)})"
              )

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg publish failed: #{err}")

            other ->
              Mix.raise("ox.pkg publish failed: #{inspect(other)}")
          end
        end)

      ["promote", kind, name, alias_name, version] ->
        frame = %{
          "type" => "package.promote",
          "from" => from_addr,
          "kind" => kind,
          "name" => name,
          "alias" => alias_name,
          "version" => version
        }

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "alias" => a}} ->
              IO.puts("Promoted #{a["kind"]} #{a["name"]} @#{a["alias"]} -> #{a["version"]}")

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg promote failed: #{err}")

            other ->
              Mix.raise("ox.pkg promote failed: #{inspect(other)}")
          end
        end)

      ["alias-delete", kind, name, alias_name] ->
        frame = %{
          "type" => "package.alias.delete",
          "from" => from_addr,
          "kind" => kind,
          "name" => name,
          "alias" => alias_name,
          "force" => opts[:force] == true
        }

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true}} ->
              IO.puts("Deleted alias @#{alias_name} from #{kind} #{name}")

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg alias-delete failed: #{err}")

            other ->
              Mix.raise("ox.pkg alias-delete failed: #{inspect(other)}")
          end
        end)

      ["attached", agent] ->
        frame = %{"type" => "agent.packages.list", "from" => from_addr, "agent_id" => agent}

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "packages" => []}} ->
              IO.puts("(no packages attached to #{agent})")

            {:ok, %{"ok" => true, "packages" => pkgs}} ->
              Enum.each(pkgs, fn p ->
                ap = if p["require_approval"], do: "approval=required", else: "approval=auto"

                IO.puts(
                  "#{p["kind"]}\t#{p["name"]}\tpin=#{p["version_ref"]}\tresolved=#{p["resolved_version"] || "unresolved"}\t#{ap}"
                )
              end)

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg attached failed: #{err}")

            other ->
              Mix.raise("ox.pkg attached failed: #{inspect(other)}")
          end
        end)

      ["attach", agent, kind, name, version_ref] ->
        frame = %{
          "type" => "agent.packages.set",
          "from" => from_addr,
          "agent_id" => agent,
          "kind" => kind,
          "name" => name,
          "version" => version_ref,
          "require_approval" => opts[:approval] == true
        }

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true, "attachment" => a}} ->
              via = if a["via_alias"], do: " (via @#{a["via_alias"]})", else: ""

              IO.puts(
                "Attached #{a["kind"]} #{a["name"]}@#{a["resolved_version"]}#{via} to #{agent}"
              )

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg attach failed: #{err}")

            other ->
              Mix.raise("ox.pkg attach failed: #{inspect(other)}")
          end
        end)

      ["detach", agent, kind, name] ->
        frame = %{
          "type" => "agent.packages.remove",
          "from" => from_addr,
          "agent_id" => agent,
          "kind" => kind,
          "name" => name
        }

        with_conn(opts, fn conn ->
          case do_req(conn, frame) do
            {:ok, %{"ok" => true}} ->
              IO.puts("Detached #{kind} #{name} from #{agent}")

            {:ok, %{"ok" => false, "error" => err}} ->
              Mix.raise("ox.pkg detach failed: #{err}")

            other ->
              Mix.raise("ox.pkg detach failed: #{inspect(other)}")
          end
        end)

      _ ->
        Mix.raise("""
        Usage:
          mix ox.pkg list [--kind skill|tool] [--name <pkg>]
          mix ox.pkg get <skill|tool> <name>
          mix ox.pkg publish --file <bundle.json> [--wasm <tool.wasm>] [--alias stable,canary]
          mix ox.pkg publish --skill <SKILL.md> --name <name> --version <semver> [--description TEXT] [--ref <file.md>] [--alias stable]
          mix ox.pkg publish --http-url <url> --name <name> --version <semver> [--http-method GET] [--auth-env OX_TOOL_SECRET_*] [--parameters JSON] [--alias stable]
          mix ox.pkg promote <skill|tool> <name> <alias> <version>
          mix ox.pkg alias-delete <skill|tool> <name> <alias> [--force]
          mix ox.pkg attached <agent>
          mix ox.pkg attach <agent> <skill|tool> <name> <version-or-alias> [--approval]
          mix ox.pkg detach <agent> <skill|tool> <name>
        """)
    end
  end

  defp build_publish_payload(opts) do
    aliases =
      opts
      |> Keyword.get_values(:alias)
      |> Enum.flat_map(&String.split(&1, ","))
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))
      |> Enum.uniq()

    base =
      cond do
        is_binary(opts[:file]) ->
          case File.read(opts[:file]) do
            {:ok, raw} ->
              case Jason.decode(raw) do
                {:ok, map} when is_map(map) -> map
                _ -> Mix.raise("Expected JSON object in #{opts[:file]}")
              end

            {:error, reason} ->
              Mix.raise("Failed to read #{opts[:file]}: #{inspect(reason)}")
          end

        is_binary(opts[:skill]) ->
          case File.read(opts[:skill]) do
            {:ok, md} ->
              refs =
                opts
                |> Keyword.get_values(:ref)
                |> Enum.reduce(%{}, fn ref_path, acc ->
                  case File.read(ref_path) do
                    {:ok, content} ->
                      Map.put(acc, Path.basename(ref_path), content)

                    {:error, reason} ->
                      Mix.raise("Failed to read --ref #{ref_path}: #{inspect(reason)}")
                  end
                end)

              %{
                "kind" => "skill",
                "name" => opts[:name] || Mix.raise("--skill requires --name"),
                "version" => opts[:version] || Mix.raise("--skill requires --version"),
                "description" => opts[:description] || "",
                "instructions" => md
              }
              |> then(fn m ->
                if map_size(refs) > 0, do: Map.put(m, "references", refs), else: m
              end)

            {:error, reason} ->
              Mix.raise("Failed to read #{opts[:skill]}: #{inspect(reason)}")
          end

        is_binary(opts[:http_url]) ->
          params_schema =
            case opts[:parameters] do
              nil ->
                %{"type" => "object", "properties" => %{}}

              raw_json ->
                case Jason.decode(raw_json) do
                  {:ok, m} when is_map(m) -> m
                  _ -> Mix.raise("--parameters must be a valid JSON object")
                end
            end

          http_cfg =
            %{
              "method" => opts[:http_method] || "GET",
              "url" => opts[:http_url]
            }
            |> maybe_put("auth_env", opts[:auth_env])

          %{
            "kind" => "tool",
            "runtime" => "http",
            "name" => opts[:name] || Mix.raise("--http-url requires --name"),
            "version" => opts[:version] || Mix.raise("--http-url requires --version"),
            "description" => opts[:description] || "",
            "parameters" => params_schema,
            "http" => http_cfg
          }

        true ->
          Mix.raise(
            "ox.pkg publish requires --file <bundle.json>, --skill <SKILL.md>, or --http-url <url>"
          )
      end

    base =
      if is_binary(opts[:wasm]) do
        case File.read(opts[:wasm]) do
          {:ok, bytes} -> Map.put(base, "wasm_b64", Base.encode64(bytes))
          {:error, reason} -> Mix.raise("Failed to read #{opts[:wasm]}: #{inspect(reason)}")
        end
      else
        base
      end

    if aliases != [] do
      existing = Map.get(base, "aliases", []) |> List.wrap()
      Map.put(base, "aliases", Enum.uniq(existing ++ aliases))
    else
      base
    end
  end

  defp with_conn(opts, fun) do
    case TerminalChat.connect(opts) do
      {:ok, conn} ->
        try do
          fun.(conn)
        after
          close_conn(conn)
        end

      {:error, reason} ->
        Mix.raise("Failed to connect: #{inspect(reason)}")
    end
  end

  defp do_req({:ws, c}, frame), do: WsClient.request(c, frame, 30_000)
  defp do_req({:uds, s}, frame), do: Client.request(s, frame, 30_000)
  defp close_conn({:ws, c}), do: WsClient.close(c)
  defp close_conn({:uds, s}), do: Client.close(s)

  defp non_empty(s) when is_binary(s) do
    t = String.trim(s)
    if t == "", do: nil, else: t
  end

  defp non_empty(_), do: nil

  defp maybe_put(map, _k, nil), do: map
  defp maybe_put(map, k, v), do: Map.put(map, k, v)
end
