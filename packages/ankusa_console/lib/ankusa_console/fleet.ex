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
  (`:metrics`, every 15 s), its audit trail as activity, `"changed"` hints and
  alerts (`:audit`, every 2 s), and its replay jobs (`:replays`, every 5 s
  while one is live, else 30 s, kept beside the snapshot in
  `:ankusa_console_replays`).

  From the snapshots it answers who a write goes to (`targets/1`,
  `AnkusaConsole.Fleet.Targets`). It reads every node at once
  (`read_each/3`) and puts several nodes' pages of one list in one key order
  (`merge_pages/3`); `AnkusaConsole.Fleet.Convergence` says whether the nodes
  agree.
  """

  import Kernel, except: [node: 1]

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Discovery, Node, Poller, Snapshot, Targets}

  @topic "fleet"
  @task_supervisor AnkusaConsole.TaskSupervisor

  # A read's own deadline: 2 s for a connection, then 5 s for the answer. The
  # task that makes it is shut down 1 s after.
  @read_deadline_ms 7_000
  @shutdown_grace_ms 1_000
  @max_page 200

  @typedoc "One entry of a merged page (`merge_pages/3`)."
  @type merged_entry :: %{
          key: term(),
          value: term(),
          nodes: non_neg_integer(),
          per_node: %{String.t() => {:ok, term()} | :missing} | nil
        }

  @typedoc "A node's page: its entries in key order, and its next cursor (`nil` on the last)."
  @type page :: %{entries: [term()], next_cursor: term()}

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
  `:queue`, `:metrics`, `:audit`, `:replays`). A probe starts no sooner than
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

  @doc """
  The groups of nodes a write of `resource` goes to, from the snapshots'
  facts (`AnkusaConsole.Fleet.Targets.groups/2`): a node whose facts are not
  known is a group of its own.
  """
  @spec targets(Targets.resource()) :: {:ok, [Targets.Group.t()]} | {:error, :read_only}
  def targets(resource) do
    Targets.groups(resource, for(node <- nodes(), do: {node, Targets.known(snapshot(node.id))}))
  end

  @doc """
  Call `fun` with each node, all at once, one task per node under
  `AnkusaConsole.TaskSupervisor`, and return `[{node_id, result}]` in the order
  given.

  A node whose status is `:unreachable` is not asked: its result is
  `{:error, %Api.Error{kind: :unreachable}}` at once, and the liveness probe
  alone decides when it is back (a node with no status yet is asked). A node
  whose task did not end within
  `:timeout_ms` (#{@read_deadline_ms}, a read's deadline) and 1 s more is shut
  down and has the same error; one whose task crashed has
  `{:error, %Api.Error{kind: :unexpected}}`.

  Options: `:timeout_ms`; `:statuses`, the statuses to go by (`statuses/0`).
  """
  @spec read_each([Node.t()], (Node.t() -> result), keyword()) :: [{String.t(), result}]
        when result: term()
  def read_each(nodes, fun, opts \\ []) when is_list(nodes) and is_function(fun, 1) do
    statuses = Keyword.get_lazy(opts, :statuses, &statuses/0)
    deadline = Keyword.get(opts, :timeout_ms, @read_deadline_ms) + @shutdown_grace_ms

    asked =
      for node <- nodes, Map.get(statuses, node.id) != :unreachable do
        {node.id, Task.Supervisor.async_nolink(@task_supervisor, fn -> fun.(node) end)}
      end

    answers =
      asked
      |> Enum.map(&elem(&1, 1))
      |> Task.yield_many(timeout: deadline, on_timeout: :kill_task)
      |> Enum.zip(asked)
      |> Map.new(fn {{_task, outcome}, {id, _task2}} -> {id, outcome(id, outcome)} end)

    for node <- nodes do
      {node.id,
       Map.get_lazy(answers, node.id, fn -> {:error, Error.unreachable(node.id, :not_asked)} end)}
    end
  end

  defp outcome(_id, {:ok, result}), do: result
  defp outcome(id, nil), do: {:error, Error.unreachable(id, :timeout)}

  defp outcome(id, {:exit, reason}),
    do: {:error, %Error{kind: :unexpected, node_id: id, reason: {:exit, reason}}}

  @doc """
  Several nodes' pages of one list, in one key order. Every node's page was
  asked from the same cursor; `results` is `[{node_id, {:ok, page} | {:error,
  error}}]`, a page being `%{entries: entries, next_cursor: key | nil}` whose
  cursor is its last key when more follow, and `key_fun` gives an entry's key:
  the binary the node uses as its cursor, so the console's order (binary
  order) is the node's.

  The merged page holds the keys up to the smallest `next_cursor` any node
  returned (a node that stopped earlier has not been read past it, so nothing
  it holds beyond is skipped), at most `:limit` (200, the most) of them, and
  its `next_cursor` is the last key it holds when more may follow, else `nil`.

  An entry every node that answered holds alike (compared after `:normalize`)
  keeps one `value` and the node count, `per_node: nil`; otherwise `value` is
  `nil` and `per_node` gives each answering node's entry, or `:missing`. The
  nodes that did not answer are in `failed`.
  """
  @spec merge_pages(
          [{String.t(), {:ok, page()} | {:error, Error.t()}}],
          (term() -> term()),
          keyword()
        ) ::
          %{entries: [merged_entry()], next_cursor: term(), failed: [{String.t(), Error.t()}]}
  def merge_pages(results, key_fun, opts \\ [])
      when is_list(results) and is_function(key_fun, 1) do
    limit = opts |> Keyword.get(:limit, @max_page) |> min(@max_page) |> max(1)
    normalize = Keyword.get(opts, :normalize, & &1)

    {answered, failed} = Enum.split_with(results, &match?({_id, {:ok, _page}}, &1))

    pages =
      for {id, {:ok, page}} <- answered, do: {id, Map.new(page.entries, &{key_fun.(&1), &1})}

    horizon =
      answered
      |> Enum.map(fn {_id, {:ok, page}} -> page.next_cursor end)
      |> Enum.reject(&is_nil/1)
      |> Enum.min(fn -> nil end)

    {keys, rest} =
      pages
      |> Enum.flat_map(fn {_id, by_key} -> Map.keys(by_key) end)
      |> Enum.uniq()
      |> Enum.filter(&(is_nil(horizon) or &1 <= horizon))
      |> Enum.sort()
      |> Enum.split(limit)

    next_cursor =
      cond do
        rest == [] and is_nil(horizon) -> nil
        keys == [] -> horizon
        true -> List.last(keys)
      end

    %{
      entries: Enum.map(keys, &merged_entry(&1, pages, normalize)),
      next_cursor: next_cursor,
      failed: for({id, {:error, error}} <- failed, do: {id, error})
    }
  end

  defp merged_entry(key, pages, normalize) do
    held = for {id, by_key} <- pages, Map.has_key?(by_key, key), do: {id, Map.fetch!(by_key, key)}

    alike? =
      length(held) == length(pages) and
        held |> Enum.map(fn {_id, entry} -> normalize.(entry) end) |> Enum.uniq() |> length() == 1

    if alike? do
      %{key: key, value: held |> hd() |> elem(1), nodes: length(held), per_node: nil}
    else
      per_node = Map.new(pages, fn {id, by_key} -> {id, entry_of(by_key, key)} end)
      %{key: key, value: nil, nodes: length(held), per_node: per_node}
    end
  end

  defp entry_of(by_key, key) do
    case Map.fetch(by_key, key) do
      {:ok, entry} -> {:ok, entry}
      :error -> :missing
    end
  end
end
