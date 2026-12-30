import Config

# We don't run a server during test. If one is required,
# you can enable the server option below.
config :ankusa_console, AnkusaConsoleWeb.Endpoint, server: false

# The console's environment under test, in place of the process's
# (`AnkusaConsole.Config`): the fleet of docker-compose.yml.
config :ankusa_console, :env, %{
  "ANKUSA_CONSOLE_NODES" => "a=127.0.0.1:4102:4103,b=127.0.0.1:4112:4113",
  "ANKUSA_CONSOLE_SERVICE_TOKEN" => "console-service-token",
  "ANKUSA_CONSOLE_AUTH" => "token",
  "ANKUSA_CONSOLE_PORT" => "4006",
  "SECRET_KEY_BASE" => "3gnUEAYqQko4xspHOPoRxkpXPs6ZOqev+00YDpvt1bfTwKy1esPvCYtl8bfURkto"
}

# The development-only routes (`/dev/gallery`), so the suite can open them.
config :ankusa_console, dev_routes: true

# Print only warnings and errors during test
config :logger, level: :warning

# Initialize plugs at runtime for faster test compilation
config :phoenix, :plug_init_mode, :runtime

# Enable helpful, but potentially expensive runtime checks
config :phoenix_live_view,
  enable_expensive_runtime_checks: true

# Sort query params output of verified routes for robust url comparisons
config :phoenix,
  sort_verified_routes_query_params: true
