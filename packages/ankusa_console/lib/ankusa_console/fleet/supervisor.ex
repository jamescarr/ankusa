defmodule AnkusaConsole.Fleet.Supervisor do
  @moduledoc """
  The fleet's processes and the ETS tables they write.

  The tables are created here, not by the processes that write them, so a
  writer that crashes and restarts finds what it wrote: `:ankusa_console_nodes`
  (`AnkusaConsole.Fleet.Discovery`).
  """

  use Supervisor

  alias AnkusaConsole.Config
  alias AnkusaConsole.Fleet.Discovery

  @doc "Start the fleet for a configuration."
  @spec start_link(Config.t()) :: Supervisor.on_start()
  def start_link(%Config{} = config),
    do: Supervisor.start_link(__MODULE__, config, name: __MODULE__)

  @impl true
  def init(%Config{nodes: entries}) do
    Discovery.create_table()
    Supervisor.init([{Discovery, entries: entries}], strategy: :one_for_one)
  end
end
