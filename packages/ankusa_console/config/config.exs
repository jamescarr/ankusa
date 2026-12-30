# This file is responsible for configuring your application
# and its dependencies with the aid of the Config module.
#
# This configuration file is loaded before any dependency and
# is restricted to this project.

# General application configuration
import Config

# Configure the endpoint
# Its address, URL, origin check and secret come from the environment at boot
# (`AnkusaConsole.Config.endpoint/1`).
config :ankusa_console, AnkusaConsoleWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  render_errors: [
    formats: [html: AnkusaConsoleWeb.ErrorHTML, json: AnkusaConsoleWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: AnkusaConsole.PubSub,
  live_view: [signing_salt: "sOCJJeM1"]

# Configure LiveView
config :phoenix_live_view,
  # the attribute set on all root tags. Used for Phoenix.LiveView.ColocatedCSS.
  root_tag_attribute: "phx-r"

# Configure esbuild (the version is required). Two bundles: app.js, and
# theme.js, which the root layout loads in <head> to apply the stored theme
# before the first paint (the content security policy allows no inline
# script).
config :esbuild,
  version: "0.28.2",
  ankusa_console: [
    args:
      ~w(js/app.js js/theme.js --bundle --target=es2022 --outdir=../priv/static/assets/js --external:/fonts/* --external:/images/* --alias:@=.),
    cd: Path.expand("../assets", __DIR__),
    env: %{"NODE_PATH" => [Path.expand("../deps", __DIR__), Mix.Project.build_path()]}
  ]

# Configure tailwind (the version is required)
config :tailwind,
  version: "4.3.5",
  ankusa_console: [
    args: ~w(
      --input=assets/css/app.css
      --output=priv/static/assets/css/app.css
    ),
    cd: Path.expand("..", __DIR__),
    env: %{"NODE_PATH" => [Path.expand("../deps", __DIR__), Mix.Project.build_path()]}
  ]

# Configure Elixir's Logger
config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

# The sign-in form's `token` is a bearer token: never in a log line.
config :phoenix, :filter_parameters, ["password", "token", "spec"]

# Elixir's own JSON module: no Jason dependency.
config :phoenix, :json_library, JSON

# Import environment specific config. This must remain at the bottom
# of this file so it overrides the configuration defined above.
import_config "#{config_env()}.exs"
