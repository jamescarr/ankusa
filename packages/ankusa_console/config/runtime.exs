import Config

# config/runtime.exs is executed for all environments, including
# during releases. It is executed after compilation and before the
# system starts, so it is typically used to load production configuration
# and secrets from environment variables or elsewhere.

# The image sets PHX_SERVER; `mix phx.server` serves on its own.
#
# Nothing else is read here: the console's environment (the nodes, the
# listener, the URL, SECRET_KEY_BASE) is checked as a whole when the
# application starts (`AnkusaConsole.Config`), so a bad one is one
# `config error:` line and exit 78, not a crash in this file.
if System.get_env("PHX_SERVER") do
  config :ankusa_console, AnkusaConsoleWeb.Endpoint, server: true
end
