defmodule AnkusaConsole.Fleet.Targets do
  @moduledoc """
  Who a write goes to: the groups of nodes a write of one resource must reach,
  from what each node's facts say (`AnkusaConsole.Fleet.Facts`).

  A group is one node, or the nodes that share one store; a group is written
  once, through one of its nodes. Two nodes share only when their stores are
  equal: module, URL as `/v1/config` shows it, and namespace.

  | Resource | Nodes | Groups |
  | --- | --- | --- |
  | `:limits`, `:suspension` | role `edge` | by `overrides`: a node of its own when `:node`, the nodes of one store together |
  | `:quota` (a reset) | role `edge` | every node its own group |
  | `:routes` (routes and IP rules) | role `edge` and `routes` not `:off` | by `routes` |
  | `:sources` | every node whose `sources` is not `:static` | by `sources`; `{:error, :read_only}` when no node is left |
  | `:replays` (a dead-letter replay) | role `dispatch` | every node its own group |
  | `:release` (a quarantine replay) | roles `edge` and `dispatch`, `wal` not `none` | every node its own group |
  | `:quarantine` (a purge) | role `edge` | every node its own group |

  A node whose facts are not known (it has not answered since the console
  started, or the service token may not read its config) is a target of every
  resource, as a group of its own whose `unknown` says why.

  `groups/2` is pure: it takes the nodes with their facts.
  `AnkusaConsole.Fleet.targets/1` gives it the fleet's.
  """

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}

  @type resource ::
          :limits | :suspension | :quota | :routes | :sources | :replays | :release | :quarantine

  @typedoc """
  Why a node's facts are not known: it has not answered since the console
  started, or the service token lacks a scope on it.
  """
  @type unknown :: :not_reached | {:forbidden, String.t()}

  @typedoc "A node's facts, or why they are not known (`nil` is `:not_reached`)."
  @type known :: Facts.t() | {:unknown, unknown()} | nil

  defmodule Group do
    @moduledoc """
    The nodes a write reaches through one of them: one node, or the nodes of
    one shared `store`. `unknown` is set on the group of a node whose facts are
    not known.
    """

    @enforce_keys [:nodes]
    defstruct nodes: [], store: nil, unknown: nil

    @type t :: %__MODULE__{
            nodes: [Node.t()],
            store: Facts.store() | nil,
            unknown: AnkusaConsole.Fleet.Targets.unknown() | nil
          }
  end

  @resources ~w(limits suspension quota routes sources replays release quarantine)a

  @doc "The resources a write can be for."
  @spec resources() :: [resource()]
  def resources, do: @resources

  @doc """
  What a node's snapshot says of its facts: the facts, or why they are not
  known. A snapshot without facts whose error is a `403` is
  `{:unknown, {:forbidden, scope}}`; anything else, `nil` included, is
  `{:unknown, :not_reached}`.
  """
  @spec known(Snapshot.t() | nil) :: known()
  def known(%Snapshot{facts: %Facts{} = facts}), do: facts

  def known(%Snapshot{last_error: %Error{kind: :forbidden, scope: scope}}),
    do: {:unknown, {:forbidden, scope || "config:read"}}

  def known(_snapshot), do: {:unknown, :not_reached}

  @doc """
  The groups a write of `resource` goes to, ordered by their first node's id,
  each group's nodes by id. `{:error, :read_only}` for `:sources` when nodes
  were given and every one keeps its sources in its config file.
  """
  @spec groups(resource(), [{Node.t(), known()}]) ::
          {:ok, [Group.t()]} | {:error, :read_only}
  def groups(resource, nodes) when resource in @resources and is_list(nodes) do
    {unknown, known} =
      Enum.split_with(nodes, fn {_node, facts} -> not match?(%Facts{}, facts) end)

    unknown_groups =
      for {node, facts} <- unknown, do: %Group{nodes: [node], unknown: reason(facts)}

    known_groups =
      known
      |> Enum.filter(fn {_node, facts} -> target?(resource, facts) end)
      |> group(resource)

    if resource == :sources and nodes != [] and unknown_groups == [] and known_groups == [] do
      {:error, :read_only}
    else
      {:ok, Enum.sort_by(unknown_groups ++ known_groups, &(&1.nodes |> hd() |> Map.get(:id)))}
    end
  end

  @doc "The ids of a group's nodes."
  @spec node_ids(Group.t()) :: [String.t()]
  def node_ids(%Group{nodes: nodes}), do: Enum.map(nodes, & &1.id)

  defp reason({:unknown, reason}), do: reason
  defp reason(_nil), do: :not_reached

  defp target?(resource, facts) when resource in [:limits, :suspension, :quota, :quarantine],
    do: role?(facts, "edge")

  defp target?(:routes, facts), do: role?(facts, "edge") and facts.routes != :off
  defp target?(:sources, facts), do: facts.sources != :static
  defp target?(:replays, facts), do: role?(facts, "dispatch")

  defp target?(:release, facts),
    do: role?(facts, "edge") and role?(facts, "dispatch") and facts.wal != :none

  defp role?(%Facts{roles: roles}, role), do: role in roles

  # The store a resource shares through, or nil when each node keeps its own.
  defp store(resource, facts) when resource in [:limits, :suspension],
    do: shared(facts.overrides)

  defp store(:routes, facts), do: shared(facts.routes)
  defp store(:sources, facts), do: shared(facts.sources)
  defp store(_each_its_own, _facts), do: nil

  defp shared({_shared_or_fleet, store}), do: store
  defp shared(_own), do: nil

  defp group(nodes, resource) do
    {own, shared} =
      nodes
      |> Enum.map(fn {node, facts} -> {node, store(resource, facts)} end)
      |> Enum.split_with(fn {_node, store} -> is_nil(store) end)

    own_groups = for {node, nil} <- own, do: %Group{nodes: [node]}

    shared_groups =
      shared
      |> Enum.group_by(fn {_node, store} -> store end, fn {node, _store} -> node end)
      |> Enum.map(fn {store, nodes} ->
        %Group{nodes: Enum.sort_by(nodes, & &1.id), store: store}
      end)

    own_groups ++ shared_groups
  end
end
