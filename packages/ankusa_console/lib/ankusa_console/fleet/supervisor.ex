defmodule AnkusaConsole.Fleet.Supervisor do
  @moduledoc """
  The fleet's processes and the ETS tables they write.

  The tables are created here, not by the processes that write them, so a
  writer that crashes and restarts finds what it wrote: `:ankusa_console_nodes`
  (`AnkusaConsole.Fleet.Discovery`), `:ankusa_console_snapshots` and
  `:ankusa_console_status` (each node's `AnkusaConsole.Fleet.Poller`),
  `:ankusa_console_replays` (each node's replay jobs, from its poller's
  `AnkusaConsole.Fleet.Probe.Replays`), and `:ankusa_console_changed`
  (`AnkusaConsole.Changed`).

  The children, each restarted with the ones after it: the registry of
  pollers by node id (`AnkusaConsole.Fleet.Pollers`), their supervisor
  (`AnkusaConsole.Fleet.PollerSupervisor`), and `Discovery`, which starts and
  stops a poller per node.
  """

  use Supervisor

  alias AnkusaConsole.{Changed, Config}
  alias AnkusaConsole.Fleet.{Discovery, Probe, Snapshot}

  @doc "Start the fleet for a configuration."
  @spec start_link(Config.t()) :: Supervisor.on_start()
  def start_link(%Config{} = config),
    do: Supervisor.start_link(__MODULE__, config, name: __MODULE__)

  @impl true
  def init(%Config{nodes: entries}) do
    Discovery.create_table()
    Snapshot.create_tables()
    Probe.Replays.create_table()
    Changed.create_table()

    children = [
      {Registry, keys: :unique, name: AnkusaConsole.Fleet.Pollers},
      {DynamicSupervisor,
       name: AnkusaConsole.Fleet.PollerSupervisor,
       strategy: :one_for_one,
       max_restarts: 100,
       max_seconds: 10},
      {Discovery, entries: entries, pollers: []}
    ]

    Supervisor.init(children, strategy: :rest_for_one)
  end
end
