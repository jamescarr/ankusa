defmodule AnkusaConsole.Fleet do
  @moduledoc """
  The fleet the console follows: its nodes and what each one is doing, read
  without calling a process, and the topic that says when they changed.

  The nodes come from `ANKUSA_CONSOLE_NODES` (`AnkusaConsole.Fleet.Discovery`):
  a name with several addresses is one node per address, looked up again every
  30 s, at most 50 nodes. Each node has a poller
  (`AnkusaConsole.Fleet.Poller`) that keeps its snapshot
  (`AnkusaConsole.Fleet.Snapshot`): its status and checks (`:liveness`, every
  5 s), what it is and where its state lives (`:config`, every 60 s), its
  queue (`:queue`, every 5 s), its gauges, rates, series and busiest tenants
  (`:metrics`, every 15 s), and what later probes add.
  """

  import Kernel, except: [node: 1]

  alias AnkusaConsole.Fleet.{Discovery, Node, Poller, Snapshot}

  @topic "fleet"

  @doc "The fleet's nodes, by label."
  @spec nodes() :: [Node.t()]
  def nodes, do: Discovery.nodes()

  @doc "The node with this id, or `nil`."
  @spec node(String.t()) :: Node.t() | nil
  def node(id), do: Discovery.node(id)

  @doc "A node's snapshot, or `nil` for an id the fleet does not have."
  @spec snapshot(String.t()) :: Snapshot.t() | nil
  def snapshot(id), do: Snapshot.get(id)

  @doc "Every node's snapshot, by node id."
  @spec snapshots() :: [Snapshot.t()]
  def snapshots, do: Snapshot.all()

  @doc "Every node's status, by node id, without copying a snapshot."
  @spec statuses() :: %{String.t() => Snapshot.status()}
  def statuses, do: Snapshot.statuses()

  @doc """
  Ask these nodes' pollers to run one probe now (`:liveness`, `:config`,
  `:queue`, `:metrics`, and the probes later bullets add). A probe starts no sooner than
  1 s after its previous run ended, and pokes received meanwhile cause one
  run. An id the fleet does not have, or a probe its poller does not run, is
  ignored.
  """
  @spec poke([String.t()], atom()) :: :ok
  def poke(node_ids, probe) when is_list(node_ids) and is_atom(probe) do
    Enum.each(node_ids, &Poller.poke(&1, probe))
  end

  @doc """
  Subscribe the calling process to `#{inspect(@topic)}`: `{:fleet, :nodes}`
  when the fleet's membership changed, and `{:fleet, :node, node_id}` when a
  node's snapshot did (at most once a second per node; its age alone never
  sends one).
  """
  @spec subscribe() :: :ok | {:error, term()}
  def subscribe, do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, @topic)
end
