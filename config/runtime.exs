import Config

if config_env() == :prod do
  data_dir = System.get_env("OX_RUNTIME_DATA_DIR") || "/data"

  parse_port_env = fn name, default ->
    case System.get_env(name) do
      nil ->
        default

      raw ->
        case raw |> String.trim() |> String.downcase() do
          "" -> nil
          "disabled" -> nil
          value -> String.to_integer(value)
        end
    end
  end

  health_port = parse_port_env.("OX_RUNTIME_HEALTH_PORT", 8080)
  api_port = parse_port_env.("OX_RUNTIME_API_PORT", 4000)

  parse_int_env = fn name, default ->
    case System.get_env(name) do
      nil ->
        default

      raw ->
        case String.trim(raw) do
          "" -> default
          value -> String.to_integer(value)
        end
    end
  end

  config :ox_runtime,
    data_dir: data_dir,
    db_path: System.get_env("OX_RUNTIME_DB_PATH") || Path.join(data_dir, "runtime.db"),
    artifacts_dir: System.get_env("OX_RUNTIME_ARTIFACTS_DIR") || Path.join(data_dir, "artifacts"),
    socket_path: System.get_env("OX_RUNTIME_SOCKET_PATH") || Path.join(data_dir, "runtime.sock"),
    aws_region: System.get_env("AWS_REGION") || System.get_env("AWS_DEFAULT_REGION"),
    default_llm_provider: System.get_env("OX_RUNTIME_LLM_PROVIDER") || "openai",
    health_port: health_port,
    api_port: api_port,
    api_ip: System.get_env("OX_RUNTIME_API_BIND") || "0.0.0.0",
    api_token: System.get_env("OX_RUNTIME_API_TOKEN"),
    auto_start_timers: true,
    auto_start_transport: true,
    policy: %{
      max_memory_bytes: parse_int_env.("OX_RUNTIME_MAX_MEMORY_BYTES", 134_217_728),
      max_fuel_per_step: parse_int_env.("OX_RUNTIME_MAX_FUEL_PER_STEP", 200_000_000),
      max_step_wall_ms: parse_int_env.("OX_RUNTIME_MAX_STEP_WALL_MS", 5_000),
      max_state_bytes: parse_int_env.("OX_RUNTIME_MAX_STATE_BYTES", 2_097_152),
      max_in_flight_effects: parse_int_env.("OX_RUNTIME_MAX_IN_FLIGHT_EFFECTS", 16)
    }
end
