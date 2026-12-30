defmodule AnkusaConsole.Overview do
  @moduledoc """
  What the overview page (`AnkusaConsoleWeb.OverviewLive`) shows of the
  fleet, from the nodes' snapshots (`AnkusaConsole.Fleet.Snapshot`):

    * `tile/1`: what one node's tile shows: its status, the checks that are
      not `ok` with their reasons, ingest as a series, the queue, the dead
      letters, the age of its last answer;
    * `summary/1`: the fleet as one strip of numbers, from the tiles: the
      nodes by status, the sums of the five rates and of the queue, the dead
      letters, the held hooks and the open breakers, and the highest count of
      suspended tenants (each node may hold its own copy of one suspension,
      so a sum would count it twice). An unreachable node's last numbers are
      shown on its tile and left out of the sums;
    * `sharing/0`: for limits and suspensions, quota counts, routes, sources
      and lifecycle events, where the facts say each node keeps them, and
      whether every node says the same.

  Everything here is a pure function of snapshots but `sharing/0`, which
  reads the snapshot table; none of it calls a node.
  """

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  @rates [:ingest_committed, :ingest_refused, :delivered_ok, :delivered_failed, :dead_lettered]

  # The gauges a tile shows, by the key it takes and the gauge it reads.
  @gauges [
    queue_pending: :queue_pending,
    dlq_rows: :dlq_rows,
    held_hooks: :quarantine_held_hooks,
    tenants_suspended: :tenants_suspended,
    breakers_open: :dispatch_breakers_open
  ]

  @summed [:queue_pending, :dlq_rows, :held_hooks, :breakers_open]

  # The resources of the sharing table, in its order, and whether only edge
  # nodes hold them (`AnkusaConsole.Fleet.Targets` writes them to edge nodes
  # alone).
  @sharing [limits: true, quota: true, routes: true, sources: false, lifecycle: false]

  @typedoc "A failing readiness check: its name, its state and the node's reason."
  @type check :: %{name: String.t(), state: String.t(), reason: String.t() | nil}

  @typedoc "What one node's tile shows."
  @type tile :: %{
          id: String.t(),
          status: Snapshot.status(),
          stale?: boolean(),
          checked_at_ms: integer() | nil,
          instance: String.t() | nil,
          version: String.t() | nil,
          roles: [String.t()],
          checks: [check()],
          error: String.t() | nil,
          rates: %{atom() => number() | nil},
          ingest_series: [number()],
          queue_pending: number() | nil,
          dlq_rows: number() | nil,
          held_hooks: number() | nil,
          tenants_suspended: number() | nil,
          breakers_open: number() | nil
        }

  @typedoc "The fleet's strip of numbers."
  @type summary :: %{
          total: non_neg_integer(),
          answering: non_neg_integer(),
          by_status: %{Snapshot.status() => pos_integer()},
          unanswered: [String.t()],
          rates: %{atom() => number() | nil},
          queue_pending: number() | nil,
          dlq_rows: number() | nil,
          held_hooks: number() | nil,
          tenants_suspended: number() | nil,
          breakers_open: number() | nil
        }

  @typedoc "A resource of the sharing table."
  @type resource :: :limits | :quota | :routes | :sources | :lifecycle

  @typedoc """
  Where the nodes keep a resource: `:node` (one copy per node), `:memory`
  (one copy per node, which it forgets on restart), `:off`, `:static` (each
  node's config file), `:shared` (one store for every node), `:same` (every
  node publishes lifecycle events to the same places), `:none` (no node holds
  it), `:mixed` (the nodes differ), `:unknown` (no node's facts are known
  yet).
  """
  @type sharing_state ::
          :node | :memory | :off | :static | :shared | :same | :none | :mixed | :unknown

  @typedoc """
  One row of the sharing table: the resource, its state, each distinct value
  with the nodes that have it, and the nodes whose facts are not known.
  """
  @type sharing_row :: %{
          resource: resource(),
          state: sharing_state(),
          values: [%{value: term(), nodes: [String.t()]}],
          unknown: [String.t()]
        }

  @doc "The resources of the sharing table, in its order."
  @spec resources() :: [resource()]
  def resources, do: Keyword.keys(@sharing)

  @doc "What a node's tile shows, from its snapshot."
  @spec tile(Snapshot.t()) :: tile()
  def tile(%Snapshot{} = snapshot) do
    health = snapshot.health || %{}

    %{
      id: snapshot.node_id,
      status: snapshot.status,
      stale?: snapshot.status == :unreachable,
      checked_at_ms: snapshot.checked_at_ms,
      instance: health[:instance] || (snapshot.facts && snapshot.facts.instance),
      version: health[:version],
      roles: health[:roles] || [],
      checks: failing_checks(snapshot.ready),
      error: error(snapshot.last_error),
      rates: Map.new(@rates, &{&1, Map.get(snapshot.rates, &1)}),
      ingest_series: Map.get(snapshot.series, :ingest_committed, [])
    }
    |> Map.merge(Map.new(@gauges, fn {key, gauge} -> {key, Map.get(snapshot.gauges, gauge)} end))
  end

  defp failing_checks(%{checks: checks, reasons: reasons}) do
    for {name, state} <- Enum.sort(checks), state != "ok" do
      %{name: name, state: state, reason: Map.get(reasons, name)}
    end
  end

  defp failing_checks(_ready), do: []

  defp error(%Error{} = error), do: Error.message(error)
  defp error(_none), do: nil

  @doc """
  The fleet's strip, from its tiles. A number no answering node has is `nil`.
  """
  @spec summary([tile()]) :: summary()
  def summary(tiles) when is_list(tiles) do
    unanswered =
      for %{status: status, id: id} <- tiles, status in [:unreachable, :connecting], do: id

    live = Enum.reject(tiles, & &1.stale?)

    %{
      total: length(tiles),
      answering: length(tiles) - length(unanswered),
      by_status: Enum.frequencies_by(tiles, & &1.status),
      unanswered: Enum.sort(unanswered),
      rates: Map.new(@rates, fn rate -> {rate, sum(Enum.map(live, & &1.rates[rate]))} end),
      tenants_suspended: highest(Enum.map(live, & &1.tenants_suspended))
    }
    |> Map.merge(Map.new(@summed, fn key -> {key, sum(Enum.map(live, &Map.get(&1, key)))} end))
  end

  defp sum(values) do
    case Enum.reject(values, &is_nil/1) do
      [] -> nil
      numbers -> Enum.sum(numbers)
    end
  end

  defp highest(values) do
    case Enum.reject(values, &is_nil/1) do
      [] -> nil
      numbers -> Enum.max(numbers)
    end
  end

  @doc "The sharing table of the fleet's snapshots (`sharing/1`)."
  @spec sharing() :: [sharing_row()]
  def sharing, do: sharing(Fleet.snapshots())

  @doc """
  The sharing table: one row per resource, in `resources/0`'s order.

  Limits and suspensions (`overrides`), quota counts (`quota_scope`) and
  routes count only the nodes whose role is `edge`, the nodes that hold them;
  sources and lifecycle events count every node. A node whose facts are not
  known is in every row's `unknown`. Two nodes share only when their stores
  are equal (`AnkusaConsole.Fleet.Facts`), so two stores are two values and
  the row is `:mixed`.
  """
  @spec sharing([Snapshot.t()]) :: [sharing_row()]
  def sharing(snapshots) when is_list(snapshots) do
    {known, unknown} = Enum.split_with(snapshots, &match?(%Facts{}, &1.facts))
    unknown = unknown |> Enum.map(& &1.node_id) |> Enum.sort()

    for {resource, edge_only?} <- @sharing do
      values =
        known
        |> Enum.filter(&(not edge_only? or "edge" in &1.facts.roles))
        |> Enum.map(&{&1.node_id, value(resource, &1.facts)})
        |> Enum.sort()
        |> Enum.group_by(fn {_id, value} -> same(resource, value) end)
        |> Enum.map(fn {_same, [{_first, value} | _] = held} ->
          %{value: value, nodes: Enum.map(held, &elem(&1, 0))}
        end)
        |> Enum.sort_by(&hd(&1.nodes))

      %{
        resource: resource,
        state: state(resource, values, unknown),
        values: values,
        unknown: unknown
      }
    end
  end

  defp value(:limits, facts), do: scope(facts.overrides)
  defp value(:quota, facts), do: scope(facts.quota_scope)
  defp value(:routes, facts), do: facts.routes
  defp value(:sources, facts), do: facts.sources
  defp value(:lifecycle, facts), do: facts.lifecycle_sinks

  # What makes two values one: the same places in another order are the same
  # places (a value keeps the first node's order).
  defp same(:lifecycle, sinks), do: Enum.sort_by(sinks, &{&1.type, &1.address})
  defp same(_resource, value), do: value

  defp scope({:fleet, store}), do: {:shared, store}
  defp scope(:node), do: :node

  defp state(_resource, [], []), do: :none
  defp state(_resource, [], _unknown), do: :unknown
  defp state(_resource, [_, _ | _], _unknown), do: :mixed
  defp state(:lifecycle, [%{value: []}], _unknown), do: :none
  defp state(:lifecycle, [_one], _unknown), do: :same
  defp state(_resource, [%{value: {:shared, _store}}], _unknown), do: :shared
  defp state(_resource, [%{value: value}], _unknown) when is_atom(value), do: value
end
