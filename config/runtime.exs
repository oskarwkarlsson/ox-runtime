import Config

if config_env() == :prod do
  data_dir = System.get_env("OX_RUNTIME_DATA_DIR") || "/data"

  config :ox_runtime,
    data_dir: data_dir,
    db_path: System.get_env("OX_RUNTIME_DB_PATH") || Path.join(data_dir, "runtime.db"),
    artifacts_dir:
      System.get_env("OX_RUNTIME_ARTIFACTS_DIR") || Path.join(data_dir, "artifacts"),
    socket_path: System.get_env("OX_RUNTIME_SOCKET_PATH") || Path.join(data_dir, "runtime.sock"),
    aws_region: System.get_env("AWS_REGION") || System.get_env("AWS_DEFAULT_REGION"),
    health_port: String.to_integer(System.get_env("OX_RUNTIME_HEALTH_PORT") || "8080"),
    auto_start_timers: true,
    auto_start_transport: true
end
