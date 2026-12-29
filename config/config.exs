import Config

config :ox_runtime,
  data_dir: Path.expand("~/.ox-runtime"),
  db_path: Path.expand("~/.ox-runtime/runtime.db"),
  artifacts_dir: Path.expand("~/.ox-runtime/artifacts"),
  auto_start_timers: true

if File.exists?(Path.expand("#{config_env()}.exs", __DIR__)) do
  import_config "#{config_env()}.exs"
end
