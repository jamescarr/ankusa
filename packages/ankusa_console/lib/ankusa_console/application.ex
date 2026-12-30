defmodule AnkusaConsole.Application do
  @moduledoc false

  use Application

  alias AnkusaConsole.Config

  @impl true
  def start(_type, _args) do
    # The environment first: a bad one stops the VM (exit 78) before anything
    # starts.
    config = Config.load_or_halt!()

    event_sources =
      case AnkusaConsole.Events.Supervisor.sources(config) do
        {:ok, sources} -> sources
        {:error, message} -> Config.halt!(message)
      end

    Config.put(config)
    AnkusaConsoleWeb.Plugs.SSL.configure(config)
    AnkusaConsoleWeb.Plugs.Session.configure(config)
    put_endpoint_env(Config.endpoint(config))

    # The HTTP pools every request to a node goes through
    # (`AnkusaConsole.Api`), before anything that makes requests; then the
    # fleet, which uses them and PubSub, before the endpoint that shows it.
    children =
      [AnkusaConsoleWeb.Telemetry, {Phoenix.PubSub, name: AnkusaConsole.PubSub}] ++
        AnkusaConsole.Api.pools(config) ++
        [
          {Task.Supervisor, name: AnkusaConsole.TaskSupervisor},
          # What the pollers' audit probes write: before the fleet that runs them.
          AnkusaConsole.Activity,
          AnkusaConsole.Alerts,
          {AnkusaConsole.Fleet.Supervisor, config},
          # The lifecycle event sources: after the fleet, whose pollers an
          # event pokes.
          {AnkusaConsole.Events.Supervisor, sources: event_sources},
          {AnkusaConsole.Sessions, ttl_ms: config.session_ttl_s * 1_000},
          AnkusaConsoleWeb.Endpoint
        ]

    Supervisor.start_link(children, strategy: :one_for_one, name: AnkusaConsole.Supervisor)
  end

  # The endpoint reads its application env when it starts: the settings the
  # environment gives go in on top of config/*.exs, a keyword list merged into
  # a keyword list.
  defp put_endpoint_env(settings) do
    env = Application.get_env(:ankusa_console, AnkusaConsoleWeb.Endpoint, [])

    merged =
      Keyword.merge(env, settings, fn _key, current, new ->
        if Keyword.keyword?(current) and Keyword.keyword?(new),
          do: Keyword.merge(current, new),
          else: new
      end)

    Application.put_env(:ankusa_console, AnkusaConsoleWeb.Endpoint, merged)
  end

  # Tell Phoenix to update the endpoint configuration
  # whenever the application is updated.
  @impl true
  def config_change(changed, _new, removed) do
    AnkusaConsoleWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
