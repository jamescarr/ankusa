defmodule AnkusaServer.Application do
  @moduledoc """
  Boot: read the operator's config file, then start exactly one
  `Ankusa.Instance`, and the gateway (`Ankusa.Gateway`) after it when
  `node.roles` names `claim_check`.

  The instance is owned here rather than by `config :ankusa, autostart: true`
  so there is one place that decides what runs: the YAML file. Core's
  `Ankusa.Application` still starts `Ankusa.Registry` (this application depends
  on core, so it is started first), and `Ankusa.Instance` registers every
  component under this instance's name.

  A bad config exits 78 (`EX_CONFIG` from `sysexits.h`) after printing the
  message — a config error is an operator mistake to be read and fixed, not a
  BEAM crash dump to be decoded.

  On SIGTERM it drains the instance (`prep_stop/1`, `Ankusa.Instance.Drain`)
  before the tree stops.
  """

  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    if Application.get_env(:ankusa_server, :autostart, true) do
      start_instance()
    else
      # `mix test` (and any embedder that wants the supervision tree without a
      # running instance): read no config, bind no port. Otherwise the suite
      # would fight a developer's own Ankusa for 4000/4002 and write into ./data.
      with {:ok, pid} <-
             Supervisor.start_link([], strategy: :one_for_one, name: AnkusaServer.Supervisor),
           do: {:ok, pid, nil}
    end
  end

  # SIGTERM (`docker stop`, a pod deletion): drain the instance before the tree
  # stops, so `/ready` flips first and no request in flight is reset
  # (`Ankusa.Instance.Drain`). The gateway this node runs, if any, flips its own
  # `/ready` first (`Ankusa.Gateway.Health.drain/1`). The state is the instance
  # name `start/2` returned.
  @impl true
  def prep_stop(nil), do: nil

  def prep_stop(instance) do
    with {:ok, _gateway} <- Ankusa.Gateway.fetch_config(instance),
         do: Ankusa.Gateway.Health.drain(instance)

    Ankusa.Instance.Drain.run(instance)
    instance
  end

  defp start_instance do
    loaded = AnkusaServer.Config.load_or_halt!()

    config = loaded.config
    start_logging(loaded.log, config.instance)

    # What the file said, for `AnkusaServer.Reload` (`SIGHUP`, `POST /v1/config/reload`).
    AnkusaServer.Reload.remember(config.instance, loaded)

    Ankusa.Reload.register(
      config.instance,
      &AnkusaServer.Reload.reload(config.instance, audit: &1)
    )

    # Under `log.format: json` stdout is lines of JSON and nothing else.
    if loaded.banner and loaded.log.format == :text, do: AnkusaServer.Banner.print()

    Logger.info(
      "[ankusa] ankusa_server #{version()} roles=#{inspect(config.roles)} http=#{config.port} " <>
        "admin=#{admin(config)} routes=#{routes(config)} wal=#{Ankusa.Queue.label(config.wal)} " <>
        "gateway=#{gateway(loaded.gateway)} sources=#{sources(config)}"
    )

    start_tracing(loaded.tracing)

    # The GCP token cache first: the blob store and Pub/Sub sinks ask it for tokens.
    # The gateway after the instance it runs beside. `SIGHUP` last: a reload
    # needs the instance it reloads.
    gateway = if loaded.gateway, do: [{Ankusa.Gateway, loaded.gateway}], else: []

    with {:ok, pid} <-
           Supervisor.start_link(
             [AnkusaGatewayServer.GcpToken, {Ankusa.Instance, config}] ++
               gateway ++
               [{AnkusaServer.Reload.Signal, instance: config.instance}],
             strategy: :one_for_one,
             name: AnkusaServer.Supervisor
           ),
         do: {:ok, pid, config.instance}
  end

  # Before anything logs: the level the file asks for (`Ankusa.LogLevel`) and the
  # format of every line. A format that cannot be installed is reported in the
  # one we have and the node runs on; logging never keeps the ingest tier down.
  defp start_logging(%{level: level, format: format}, instance) do
    {:ok, _previous} = Ankusa.LogLevel.set(level)

    with {:error, reason} <- AnkusaGatewayServer.LogFormatter.install(format, instance) do
      Logger.error(
        "[ankusa] log.format #{format} did not start (#{inspect(reason)}); logging as text"
      )
    end
  end

  # Before the instance, so the first request is already traced. A failure is
  # logged and the node runs untraced: tracing never keeps the ingest tier down.
  defp start_tracing(%{enabled: false}), do: :ok

  defp start_tracing(tracing) do
    case AnkusaGatewayServer.Tracing.start(tracing, %{name: "ankusa", version: version()}) do
      :ok ->
        Logger.info(
          "[ankusa] tracing on: OTLP to #{tracing.otlp_endpoint}, " <>
            "sample_ratio=#{tracing.sample_ratio}"
        )

      {:error, reason} ->
        Logger.error("[ankusa] tracing did not start (#{inspect(reason)}); running untraced")
    end
  end

  @doc "This image's version. Independently versioned from the Hex packages."
  @spec version() :: String.t()
  def version, do: app_version(:ankusa_server)

  @doc "The version of `ankusa` core this image was built against."
  @spec core_version() :: String.t()
  def core_version, do: app_version(:ankusa)

  @doc """
  The configured source ids, sorted and comma-joined, for the boot banner and
  `check-config`.
  """
  @spec sources(Ankusa.Config.t()) :: String.t()
  def sources(%Ankusa.Config{source_store: {Ankusa.SourceStore.Static, opts}}) do
    opts
    |> Keyword.get(:sources, %{})
    |> Map.keys()
    |> Enum.sort()
    |> Enum.join(",")
  end

  def sources(_config), do: "?"

  defp admin(%{admin: %{enabled: true, port: port}}), do: to_string(port)
  defp admin(_config), do: "off"

  @doc "The gateway's port for the boot line and `check-config`, or `off`."
  @spec gateway(Ankusa.Gateway.Config.t() | nil) :: String.t()
  def gateway(%Ankusa.Gateway.Config{port: port}), do: to_string(port)
  def gateway(nil), do: "off"

  # Off, or on and which store the definitions live in: the one thing about
  # routes an operator needs from the banner is whether an edge is enforcing
  # anything and where its definitions come from. Core starts the store, the
  # guard and the management listener only when routes are enabled *and* this
  # node has the `:edge` role, so a dispatch-only node that set
  # `routes.enabled: true` enforces nothing and must not claim otherwise.
  #
  # Only the store's module name is printed: `store.url` is a connection
  # string, and it may carry a password.
  defp routes(%{routes: %{enabled: true, store: {mod, _opts}}} = config) do
    if Ankusa.Config.role?(config, :edge) do
      "on:#{mod |> Module.split() |> List.last()}"
    else
      "n/a (no edge role)"
    end
  end

  defp routes(%{routes: %{enabled: false}}), do: "off"

  defp routes(_config), do: "?"

  defp app_version(app) do
    # `eval` runs without the applications started, so the spec has to be
    # loaded explicitly. `:already_loaded` is the normal case in a release.
    _ = Application.load(app)
    app |> Application.spec(:vsn) |> List.to_string()
  end
end
