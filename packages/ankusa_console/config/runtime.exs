import Config

# config/runtime.exs is executed for all environments, including
# during releases. It is executed after compilation and before the
# system starts, so it is typically used to load production configuration
# and secrets from environment variables or elsewhere.

# The image sets PHX_SERVER; `mix phx.server` serves on its own.
if System.get_env("PHX_SERVER") do
  config :ankusa_console, AnkusaConsoleWeb.Endpoint, server: true
end

port = String.to_integer(System.get_env("PORT", "4005"))

config :ankusa_console, AnkusaConsoleWeb.Endpoint, http: [port: port]

if config_env() == :dev do
  # Reload browser tabs when matching files change.
  config :ankusa_console, AnkusaConsoleWeb.Endpoint,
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
end

if config_env() == :prod do
  # The secret key base signs and encrypts the session cookie and the
  # LiveView tokens.
  secret_key_base =
    System.get_env("SECRET_KEY_BASE") ||
      raise """
      environment variable SECRET_KEY_BASE is missing.
      You can generate one by calling: mix phx.gen.secret
      """

  config :ankusa_console, AnkusaConsoleWeb.Endpoint,
    url: [host: System.get_env("PHX_HOST") || "localhost", port: port, scheme: "http"],
    # Every interface: a container is reached through its published port.
    http: [ip: {0, 0, 0, 0}],
    secret_key_base: secret_key_base
end
