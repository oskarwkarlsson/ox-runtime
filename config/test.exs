import Config

tmp_dir = Path.join(System.tmp_dir!(), "ox_runtime_test")

config :ox_runtime,
  data_dir: tmp_dir,
  db_path: Path.join(tmp_dir, "runtime_test.db"),
  artifacts_dir: Path.join(tmp_dir, "artifacts"),
  socket_path: Path.join(tmp_dir, "runtime.sock"),
  health_port: nil,
  api_port: nil,
  auto_start_timers: false,
  auto_start_transport: true,
  allow_insecure_http: false,
  allow_private_ips: false

config :logger, level: :warning
