import Config

# For development, we disable any cache and enable
# debugging and code reloading.
#
# The watchers configuration can be used to run external
# watchers to your application. For example, we can use it
# to bundle .js and .css sources.
config :ankusa_console, AnkusaConsoleWeb.Endpoint,
  code_reloader: true,
  debug_errors: true,
  watchers: [
    esbuild: {Esbuild, :install_and_run, [:ankusa_console, ~w(--sourcemap=inline --watch)]},
    tailwind: {Tailwind, :install_and_run, [:ankusa_console, ~w(--watch)]}
  ],
  # Reload browser tabs when matching files change.
  live_reload: [
    web_console_logger: true,
    patterns: [
      # Static assets, except user uploads
      ~r"priv/static/(?!uploads/).*\.(js|css|png|jpeg|jpg|gif|svg)$"E,
      # Router, Controllers, LiveViews and LiveComponents
      ~r"lib/ankusa_console_web/router\.ex$"E,
      ~r"lib/ankusa_console_web/(controllers|live|components)/.*\.(ex|heex)$"E
    ]
  ]

# The console's environment in development, in place of the process's
# (`AnkusaConsole.Config`): the fleet of docker-compose.yml, the console on
# 127.0.0.1:4005, node a's lifecycle events read from the fleet's NATS and
# Kafka, and node b's from its Redis.
config :ankusa_console, :env, %{
  "ANKUSA_CONSOLE_NODES" => "a=127.0.0.1:4102:4103,b=127.0.0.1:4112:4113",
  "ANKUSA_CONSOLE_SERVICE_TOKEN" => "console-service-token",
  "ANKUSA_CONSOLE_AUTH" => "token",
  "ANKUSA_CONSOLE_EVENTS" => "nats,kafka,redis",
  "ANKUSA_CONSOLE_NATS_SERVERS" => "127.0.0.1:4233",
  "ANKUSA_CONSOLE_NATS_SUBJECT" => "console.lifecycle",
  "ANKUSA_CONSOLE_KAFKA_BROKERS" => "127.0.0.1:19192",
  "ANKUSA_CONSOLE_KAFKA_TOPIC" => "console.lifecycle",
  "ANKUSA_CONSOLE_REDIS_URL" => "redis://127.0.0.1:6409",
  "ANKUSA_CONSOLE_REDIS_CHANNEL" => "console.lifecycle",
  "SECRET_KEY_BASE" => "gUdXoGkpIpftJJKwcejdfM3QC19+vhrMQ/U4SJ8lAJ7x82IrLdzFSUIUD6iqYkk1"
}

# Enable dev routes for dashboard and mailbox
config :ankusa_console, dev_routes: true

# Do not include metadata nor timestamps in development logs
config :logger, :default_formatter, format: "[$level] $message\n"

# Set a higher stacktrace during development. Avoid configuring such
# in production as building large stacktraces may be expensive.
config :phoenix, :stacktrace_depth, 20

# Initialize plugs at runtime for faster development compilation
config :phoenix, :plug_init_mode, :runtime

config :phoenix_live_view,
  # Include debug annotations and locations in rendered markup.
  # Changing this configuration will require mix clean and a full recompile.
  debug_heex_annotations: true,
  debug_attributes: true,
  # Enable helpful, but potentially expensive runtime checks
  enable_expensive_runtime_checks: true
