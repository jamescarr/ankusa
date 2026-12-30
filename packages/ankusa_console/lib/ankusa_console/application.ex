defmodule AnkusaConsole.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      AnkusaConsoleWeb.Telemetry,
      {Phoenix.PubSub, name: AnkusaConsole.PubSub},
      AnkusaConsoleWeb.Endpoint
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: AnkusaConsole.Supervisor)
  end

  # Tell Phoenix to update the endpoint configuration
  # whenever the application is updated.
  @impl true
  def config_change(changed, _new, removed) do
    AnkusaConsoleWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
