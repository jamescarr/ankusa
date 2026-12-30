defmodule AnkusaConsole.Tenants.Usage do
  @moduledoc """
  Where one tenant stands on every edge node: each node's answer to
  `GET /v1/tenants/{tenant}/usage`, whether the nodes agree on its limit and
  its suspension, and the totals a fleet adds up.

  A node's usage is its own (docs/multi-tenancy.md, "Reading a tenant's
  usage"): its held hooks are what its own pen holds, and its quota count is
  its own unless `rate_limits.scope: fleet` counts it in Redis. So `read/3`
  asks every edge node at once (`AnkusaConsole.Fleet.read_each/3`), adds the
  held hooks and bytes up, adds each quota dimension's `used` up when the
  count is per node and takes it once when it is the fleet's.

  The limit and the suspension are compared per target group of `:limits`
  (`AnkusaConsole.Fleet.targets/1`): the nodes that keep their own overrides
  are a group each, the nodes that share one store are one group. The limit
  is compared whole, `source` included, so an override on one node and the
  default on another are Drifted even when their numbers match. A
  suspension's `since` is each node's own and is not compared.
  """

  alias AnkusaConsole.{Api, Credential, Fleet}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.Convergence
  alias AnkusaConsole.Fleet.Targets.Group

  @typedoc "One node's answer: the usage body as the node sent it, or why there is none."
  @type answer :: {:ok, map()} | {:error, Error.t()}

  @typedoc """
  The totals over the nodes that answered. `quota` is `nil` when no node
  applies a quota to the tenant; a dimension no node caps is `nil`;
  `degraded` lists the nodes that could not reach the fleet's count and
  showed their own; `fleet_unread` is true when the count is the fleet's but
  no node could read it, so the largest of the nodes' own counts stands in.
  """
  @type totals :: %{
          held: %{hooks: non_neg_integer(), bytes: non_neg_integer()},
          quota:
            nil
            | %{
                scope: :node | :fleet,
                state: String.t(),
                hooks_used: non_neg_integer() | nil,
                bytes_used: non_neg_integer() | nil,
                degraded: [String.t()],
                fleet_unread: boolean()
              }
        }

  @type t :: %__MODULE__{
          tenant: String.t(),
          nodes: [{String.t(), answer()}],
          limit: Convergence.t(),
          suspension: Convergence.t(),
          totals: totals()
        }

  @enforce_keys [:tenant]
  defstruct tenant: nil,
            nodes: [],
            limit: %Convergence{},
            suspension: %Convergence{},
            totals: %{held: %{hooks: 0, bytes: 0}, quota: nil}

  @typedoc "What `changed/2` can name: the header's parts, or one node's column."
  @type change ::
          :state
          | :quota_state
          | :limit
          | :suspension
          | :held
          | :quota
          | {String.t(), :limit | :quota | :queue | :held | :suspension}

  @node_fields [:limit, :quota, :queue, :held, :suspension]
  @quota_states ["exceeded", "warning", "ok"]

  @doc """
  Read `tenant` on every edge node with `credential`.

  A tenant that is not `[A-Za-z0-9_-]{1,64}` is
  `{:error, %Api.Error{kind: :invalid}}` without a request. A node that
  answers `409 role_not_enabled` does not run the edge role and is left out.

  Options: `:targets`, the groups to read in place of
  `Fleet.targets(:limits)` (a list of `AnkusaConsole.Fleet.Targets.Group`, or
  `{:ok, groups}`); `:statuses` and `:timeout_ms`, for `Fleet.read_each/3`.
  """
  @spec read(Credential.t(), String.t(), keyword()) :: {:ok, t()} | {:error, Error.t()}
  def read(%Credential{} = credential, tenant, opts \\ []) do
    if Api.identity?(tenant) do
      groups = groups(opts)
      nodes = Enum.flat_map(groups, & &1.nodes)
      read_opts = Keyword.take(opts, [:statuses, :timeout_ms])

      answers =
        nodes
        |> Fleet.read_each(&Admin.get_tenant_usage(&1, credential, tenant), read_opts)
        |> Map.new(fn {id, result} -> {id, answer(result)} end)

      {:ok, summarize(tenant, groups, answers)}
    else
      {:error, Api.invalid_identity("invalid_tenant", "tenant", tenant)}
    end
  end

  defp groups(opts) do
    case Keyword.get_lazy(opts, :targets, fn -> Fleet.targets(:limits) end) do
      {:ok, groups} -> groups
      groups when is_list(groups) -> groups
    end
  end

  defp answer({:ok, %{body: %{} = body}}), do: {:ok, body}
  defp answer({:error, %Error{} = error}), do: {:error, error}

  defp answer({:ok, %{status: status}}),
    do: {:error, %Error{kind: :unexpected, status: status}}

  defp summarize(tenant, groups, answers) do
    groups =
      groups
      |> Enum.map(fn group ->
        %{group | nodes: Enum.reject(group.nodes, &not_edge?(answers[&1.id]))}
      end)
      |> Enum.reject(&(&1.nodes == []))

    nodes =
      groups
      |> Enum.flat_map(& &1.nodes)
      |> Enum.sort_by(& &1.id)
      |> Enum.map(&{&1.id, Map.fetch!(answers, &1.id)})

    %__MODULE__{
      tenant: tenant,
      nodes: nodes,
      limit: compare(groups, answers, &Map.get(&1, "limit")),
      suspension: compare(groups, answers, &suspension/1),
      totals: totals(nodes)
    }
  end

  defp not_edge?({:error, %Error{code: "role_not_enabled"}}), do: true
  defp not_edge?(_answer), do: false

  # One answer per group: the first of its nodes that answered, else its
  # first node's error.
  defp compare(groups, answers, value) do
    groups
    |> Enum.map(fn %Group{} = group ->
      group_answers = Enum.map(group.nodes, &Map.fetch!(answers, &1.id))

      answer =
        case Enum.find(group_answers, &match?({:ok, _body}, &1)) do
          {:ok, body} -> {:ok, value.(body)}
          nil -> hd(group_answers)
        end

      {group, answer}
    end)
    |> Convergence.compare()
  end

  defp suspension(%{"suspension" => %{} = suspension}),
    do: Map.take(suspension, ["mode", "reason"])

  defp suspension(_body), do: nil

  defp totals(nodes) do
    bodies = for {_id, {:ok, body}} <- nodes, do: body

    held =
      Enum.reduce(bodies, %{hooks: 0, bytes: 0}, fn body, acc ->
        held = body["held"] || %{}
        %{hooks: acc.hooks + int(held["hooks"]), bytes: acc.bytes + int(held["bytes"])}
      end)

    %{held: held, quota: quota(for({id, {:ok, %{"quota" => %{} = q}}} <- nodes, do: {id, q}))}
  end

  defp quota([]), do: nil

  # A node that could not reach the fleet's count answers `"scope": "node"`
  # with `"degraded": true`: its quota is the fleet's all the same.
  defp quota(quotas) do
    degraded? = fn {_id, q} -> q["degraded"] == true end
    {fleet, own} = Enum.split_with(quotas, &(elem(&1, 1)["scope"] == "fleet" or degraded?.(&1)))
    {degraded, counted} = Enum.split_with(fleet, degraded?)

    {scope, hooks_used, bytes_used} =
      if fleet == [] do
        {:node, used(own, "hooks", &Enum.sum/1), used(own, "bytes", &Enum.sum/1)}
      else
        source = if counted == [], do: degraded, else: counted
        {:fleet, used(source, "hooks", &Enum.max/1), used(source, "bytes", &Enum.max/1)}
      end

    %{
      scope: scope,
      state: worst(Enum.map(quotas, fn {_id, q} -> q["state"] end)),
      hooks_used: hooks_used,
      bytes_used: bytes_used,
      degraded: Enum.map(degraded, &elem(&1, 0)),
      fleet_unread: fleet != [] and counted == []
    }
  end

  # A dimension's `used` over the quotas that cap it, or nil when none does.
  defp used(quotas, dimension, combine) do
    case for({_id, %{^dimension => %{"used" => used}}} <- quotas, do: int(used)) do
      [] -> nil
      counts -> combine.(counts)
    end
  end

  defp worst(states), do: Enum.find(@quota_states, "ok", &(&1 in states))

  defp int(value) when is_integer(value), do: value
  defp int(_value), do: 0

  @doc "How many nodes answered."
  @spec answered(t()) :: non_neg_integer()
  def answered(%__MODULE__{nodes: nodes}), do: Enum.count(nodes, &match?({_id, {:ok, _}}, &1))

  @doc "The ids of the nodes that did not answer."
  @spec missing(t()) :: [String.t()]
  def missing(%__MODULE__{nodes: nodes}), do: for({id, {:error, _}} <- nodes, do: id)

  @doc """
  The tenant's state as the header shows it: `:unknown` when no node
  answered, `{:suspended, mode}` when a node that answered has it suspended
  (the first such node's mode), else `:active`.
  """
  @spec state(t()) :: :unknown | :active | {:suspended, String.t()}
  def state(%__MODULE__{nodes: nodes} = usage) do
    suspended = for {_id, {:ok, %{"suspension" => %{"mode" => mode}}}} <- nodes, do: mode

    cond do
      answered(usage) == 0 -> :unknown
      suspended == [] -> :active
      true -> {:suspended, hd(suspended)}
    end
  end

  @doc """
  What differs between two reads of one tenant, so a page can mark the values
  that changed under the operator's eyes: the header's `:state`,
  `:quota_state`, `:limit` and `:suspension` (their convergence), the totals'
  `:held` and `:quota`, and `{node_id, field}` for a node's `:limit`,
  `:quota`, `:queue`, `:held` and `:suspension`. A node whose answer became
  an error, or came back, changed in every field. Nothing has changed from
  `nil`.
  """
  @spec changed(t() | nil, t()) :: MapSet.t(change())
  def changed(nil, %__MODULE__{}), do: MapSet.new()

  def changed(%__MODULE__{} = old, %__MODULE__{} = new) do
    header =
      for {key, fun} <- [
            state: &state/1,
            quota_state: &quota_state/1,
            limit: & &1.limit.status,
            suspension: & &1.suspension.status,
            held: & &1.totals.held,
            quota: & &1.totals.quota
          ],
          fun.(old) != fun.(new),
          do: key

    old_nodes = Map.new(old.nodes)

    per_node =
      for {id, answer} <- new.nodes,
          field <- @node_fields,
          node_field(Map.get(old_nodes, id), field) != node_field(answer, field),
          do: {id, field}

    MapSet.new(header ++ per_node)
  end

  defp quota_state(%__MODULE__{totals: %{quota: %{state: state}}}), do: state
  defp quota_state(_usage), do: nil

  defp node_field({:ok, body}, field), do: {:ok, Map.get(body, Atom.to_string(field))}
  defp node_field(_error_or_nil, _field), do: :none
end
