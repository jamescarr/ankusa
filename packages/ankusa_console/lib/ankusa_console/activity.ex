defmodule AnkusaConsole.Activity do
  @moduledoc """
  What changed on the fleet: the rows of every node's audit trail the console
  has read (`AnkusaConsole.Fleet.Probe.Audit`), newest first, read without
  calling a process.

  The rows live in the ordered ETS table `:ankusa_console_activity`, keyed
  `{at_ms, node_id, seq}`, so the table's order is time order across nodes.
  It holds at most 2 000 rows: past that, the oldest are dropped. This
  process owns the table and is the only writer (`record/2`, `reset/3`);
  `recent/2` reads it directly.

  A row's `at` (ISO 8601, as the node wrote it) is parsed once, when the row
  is read from the node, into `at_ms`. Besides the node's rows the console
  writes two of its own: `console.gap`, where it jumped over rows it did not
  read, and `console.trail_restarted`, where a node's trail stopped being the
  one it was reading (`AnkusaConsole.Activity.Row`).

  New rows are announced on `"activity"` as `{:activity, rows}`, oldest
  first, at most the newest 200 of one run (`broadcast/2`).

  Besides `recent/2`, a page reads one row by its key (`fetch/2`), the rows
  one write left on every node under its request id (`request/2`), and asks
  whether a row passes its filters (`matches?/2`).
  """

  use GenServer

  alias AnkusaConsole.Activity.Row

  @table :ankusa_console_activity
  @topic "activity"
  @max_rows 2_000
  @max_broadcast 200

  @doc """
  Start the table's owner. Options: `:name` (`#{inspect(__MODULE__)}`),
  `:table` (`#{inspect(@table)}`), `:max_rows` (#{@max_rows}).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @doc "The table's name and its cap."
  @spec info(GenServer.server()) :: %{table: atom(), max_rows: pos_integer()}
  def info(server \\ __MODULE__), do: GenServer.call(server, :info)

  @doc "Add rows; the oldest rows past the cap are dropped."
  @spec record([Row.t()], GenServer.server()) :: :ok
  def record(rows, server \\ __MODULE__) when is_list(rows),
    do: GenServer.call(server, {:record, rows})

  @doc """
  Drop every row of `node_id`, then add `rows`: the trail the console read
  from that node is not the one the node has now.
  """
  @spec reset(String.t(), [Row.t()], GenServer.server()) :: :ok
  def reset(node_id, rows, server \\ __MODULE__) when is_binary(node_id) and is_list(rows),
    do: GenServer.call(server, {:reset, node_id, rows})

  @doc """
  The newest `limit` rows, newest first, that match every filter given:
  `:node` (a node id), `:action` (a prefix of the action), `:tenant` and
  `:actor` (exact). Option `:table` (`#{inspect(@table)}`).
  """
  @spec recent(non_neg_integer(), keyword()) :: [Row.t()]
  def recent(limit \\ 100, opts \\ []) when is_integer(limit) and limit >= 0 do
    table = Keyword.get(opts, :table, @table)
    match = matcher(opts)
    collect(table, :ets.last(table), limit, match, [])
  end

  @doc """
  Whether `row` passes every filter given: `:node` (a node id), `:action` (a
  prefix of the action), `:tenant` and `:actor` (exact). A filter that is
  `nil` or absent passes every row.
  """
  @spec matches?(Row.t(), keyword()) :: boolean()
  def matches?(%Row{} = row, filters) do
    node = Keyword.get(filters, :node)
    action = Keyword.get(filters, :action)
    tenant = Keyword.get(filters, :tenant)
    actor = Keyword.get(filters, :actor)

    (is_nil(node) or row.node_id == node) and
      (is_nil(action) or (is_binary(row.action) and String.starts_with?(row.action, action))) and
      (is_nil(tenant) or row.tenant == tenant) and
      (is_nil(actor) or row.actor == actor)
  end

  @doc """
  The row kept under `key` (`Row.key/1`), or `:error` when it is not, or no
  longer, kept. Option `:table` (`#{inspect(@table)}`).
  """
  @spec fetch(Row.key(), keyword()) :: {:ok, Row.t()} | :error
  def fetch(key, opts \\ []) do
    case :ets.lookup(Keyword.get(opts, :table, @table), key) do
      [{^key, row}] -> {:ok, row}
      [] -> :error
    end
  end

  @doc """
  Every kept row whose `request_id` is `request_id`, newest first: the rows
  one write left on each node it reached. Option `:table`
  (`#{inspect(@table)}`).
  """
  @spec request(String.t(), keyword()) :: [Row.t()]
  def request(request_id, opts \\ []) when is_binary(request_id) do
    opts
    |> Keyword.get(:table, @table)
    |> :ets.select([{{:_, %{request_id: request_id}}, [], [:"$_"]}])
    |> Enum.sort_by(&elem(&1, 0), :desc)
    |> Enum.map(&elem(&1, 1))
  end

  @doc "Subscribe the calling process to `#{inspect(@topic)}`."
  @spec subscribe(String.t()) :: :ok | {:error, term()}
  def subscribe(topic \\ @topic), do: Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)

  @doc """
  Announce new rows, given oldest first, as `{:activity, rows}`: the newest
  #{@max_broadcast} of them, oldest first. Nothing for none.
  """
  @spec broadcast([Row.t()], String.t()) :: :ok
  def broadcast(rows, topic \\ @topic)
  def broadcast([], _topic), do: :ok

  def broadcast(rows, topic) when is_list(rows) do
    rows = Enum.take(rows, -@max_broadcast)
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, topic, {:activity, rows})
  end

  # ── reads ──────────────────────────────────────────────────────────────────

  defp collect(_table, _key, 0, _match, acc), do: Enum.reverse(acc)
  defp collect(_table, :"$end_of_table", _limit, _match, acc), do: Enum.reverse(acc)

  defp collect(table, key, limit, match, acc) do
    # A row the owner dropped between two steps is skipped.
    case :ets.lookup(table, key) do
      [{^key, row}] ->
        if match.(row),
          do: collect(table, :ets.prev(table, key), limit - 1, match, [row | acc]),
          else: collect(table, :ets.prev(table, key), limit, match, acc)

      [] ->
        collect(table, :ets.prev(table, key), limit, match, acc)
    end
  end

  defp matcher(opts), do: &matches?(&1, opts)

  # ── the owner ──────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    table = Keyword.get(opts, :table, @table)
    :ets.new(table, [:named_table, :ordered_set, :protected, read_concurrency: true])
    {:ok, %{table: table, max_rows: Keyword.get(opts, :max_rows, @max_rows)}}
  end

  @impl true
  def handle_call(:info, _from, state),
    do: {:reply, %{table: state.table, max_rows: state.max_rows}, state}

  def handle_call({:record, rows}, _from, state) do
    insert(state, rows)
    {:reply, :ok, state}
  end

  def handle_call({:reset, node_id, rows}, _from, state) do
    :ets.match_delete(state.table, {{:_, node_id, :_}, :_})
    insert(state, rows)
    {:reply, :ok, state}
  end

  defp insert(state, rows) do
    :ets.insert(state.table, Enum.map(rows, &{Row.key(&1), &1}))
    trim(state.table, :ets.info(state.table, :size) - state.max_rows)
  end

  defp trim(_table, over) when over <= 0, do: :ok

  defp trim(table, over) do
    :ets.delete(table, :ets.first(table))
    trim(table, over - 1)
  end
end
