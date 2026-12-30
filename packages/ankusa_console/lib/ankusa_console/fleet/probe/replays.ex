defmodule AnkusaConsole.Fleet.Probe.Replays do
  @moduledoc """
  The node's replay jobs: `GET /v1/replays` every 5 s while one of its jobs is
  running or paused, else every 30 s, and at once on a poke
  (`AnkusaConsole.Fleet.poke(node_ids, :replays)`, which a write of a job
  sends).

  A replay job lives on one node (`Ankusa.Replay`): it re-sends that node's
  dead letters, or releases that node's pen. The console starts one job on
  every node under one id (`AnkusaConsole.Replays`), and this probe is how it
  follows each node's copy.

  The jobs are kept in the public ETS table `:ankusa_console_replays`
  (created by `AnkusaConsole.Fleet.Supervisor`), one row `{node_id, jobs}` per
  node, not in the snapshot: at most 120 jobs a node, the running and paused
  ones first and then the newest finished, newest first. A node keeps at most
  16 live and 100 finished jobs, so nothing live is ever dropped. Each job is
  held as `t:job/0`, with its filter bounded (a filter's `tenants` is kept to
  its first 20, with the whole count beside it).

  A node whose facts say it does not run the dispatch role is not asked: it
  has no jobs. One that answers `409 role_not_enabled` has none either. A `403`
  (the service token lacks `replays:read`) empties the node's row and sets the
  error. Any other answer it cannot use keeps the row it had, with the error. A
  `401` is `{:unauthorized, …}`; no answer is `{:unanswered, …}`.

  Every job that is new, gone or different from the last read is announced as
  `{:changed, :replay, id}` (`AnkusaConsole.Changed.broadcast/3`); the first
  read of a node that has jobs, or a read where more than 20 changed, as
  `{:changed, :replay, :all}`. A read that changed nothing writes nothing and
  says nothing.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.{Api, Changed, UUID}
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  @table :ankusa_console_replays
  @live_interval_ms 5_000
  @idle_interval_ms 30_000
  @timeout_ms 5_000
  @max_jobs 120
  @max_keys 20
  @max_tenants 20
  @max_sinks 64
  @max_text 256
  @max_error 500

  @live_states ["running", "paused"]
  @filter_keys ~w(class reason source_id id since until from to sinks sink error_class tenants)
  @counters ~w(moved scanned skipped delivered dead)a

  @typedoc """
  One node's copy of a job, as `GET /v1/replays` lists it: `kind` (`dlq`,
  `archive`, `quarantine`, `lifecycle`) and `state` (`running`, `paused`,
  `done`, `cancelled`, `failed`) as the node writes them, the filter given at
  creation (string keys, bounded), `tenant_count` (how many tenants the
  filter's `tenants` held), the pace, the times in unix milliseconds, the
  counters, and why the job paused itself or failed.
  """
  @type job :: %{
          id: String.t(),
          kind: String.t(),
          state: String.t(),
          filter: %{optional(String.t()) => term()},
          tenant_count: non_neg_integer(),
          rate: pos_integer() | nil,
          max_lag_ms: pos_integer() | nil,
          created_at: integer() | nil,
          updated_at: integer() | nil,
          finished_at: integer() | nil,
          moved: non_neg_integer(),
          scanned: non_neg_integer(),
          skipped: non_neg_integer(),
          delivered: non_neg_integer(),
          dead: non_neg_integer(),
          error: String.t() | nil
        }

  @type state :: %{
          table: atom(),
          snapshots: atom(),
          changed: keyword(),
          live: boolean()
        }

  @doc "The table's name."
  @spec table() :: atom()
  def table, do: @table

  @doc "The most jobs kept for one node."
  @spec max_jobs() :: pos_integer()
  def max_jobs, do: @max_jobs

  @doc "Create the table: public, named, read concurrently. Returns its name."
  @spec create_table(atom()) :: atom()
  def create_table(name \\ @table),
    do: :ets.new(name, [:named_table, :public, :set, read_concurrency: true])

  @doc "Every node's jobs, as `[{node_id, [job]}]`, by node id."
  @spec rows(atom()) :: [{String.t(), [job()]}]
  def rows(table \\ @table), do: table |> :ets.tab2list() |> Enum.sort_by(&elem(&1, 0))

  @doc false
  # A node that left the fleet.
  @spec delete(String.t(), atom()) :: true
  def delete(node_id, table \\ @table), do: :ets.delete(table, node_id)

  @impl true
  def init(node), do: init(node, [])

  @doc """
  The probe's state for a node, with where it reads and writes: `:table`
  (`#{inspect(@table)}`), `:snapshots` (the snapshot table, for the node's
  facts) and `:changed` (the options of `AnkusaConsole.Changed.broadcast/3`).
  """
  @spec init(Api.node_ref() | nil, keyword()) :: state()
  def init(_node, opts) do
    %{
      table: Keyword.get(opts, :table, @table),
      snapshots: Keyword.get(opts, :snapshots, elem(Snapshot.tables(), 0)),
      changed: Keyword.get(opts, :changed, []),
      live: false
    }
  end

  @impl true
  def interval_ms(%{live: true}), do: @live_interval_ms
  def interval_ms(_state), do: @idle_interval_ms

  @impl true
  def timeout_ms(_state), do: @timeout_ms

  @impl true
  def run(node, credential, state) do
    id = Api.node_id(node)

    if dispatch?(Snapshot.get(id, state.snapshots)) do
      node |> Admin.list_replays(credential, [], timeout_ms: @timeout_ms) |> answer(id, state)
    else
      store(state, id, [])
      {:ok, %{}, %{state | live: false}}
    end
  end

  # A node whose facts are not known yet is asked: it may run the role.
  defp dispatch?(%Snapshot{facts: %Facts{roles: roles}}), do: "dispatch" in roles
  defp dispatch?(_snapshot), do: true

  defp answer({:ok, %{body: %{"replays" => jobs}}}, id, state) when is_list(jobs) do
    jobs = jobs |> Enum.flat_map(&job/1) |> cap()
    store(state, id, jobs)
    {:ok, %{}, %{state | live: Enum.any?(jobs, &(&1.state in @live_states))}}
  end

  defp answer({:ok, %{status: status, body: body}}, id, state),
    do:
      {:ok, %{last_error: %Error{kind: :unexpected, node_id: id, status: status, body: body}},
       state}

  defp answer({:error, %Error{kind: :conflict, code: "role_not_enabled"}}, id, state) do
    store(state, id, [])
    {:ok, %{}, %{state | live: false}}
  end

  defp answer({:error, %Error{kind: :forbidden} = error}, id, state) do
    store(state, id, [])
    {:ok, %{last_error: error}, %{state | live: false}}
  end

  defp answer({:error, %Error{kind: :unauthorized}}, _id, state), do: {:unauthorized, %{}, state}

  defp answer({:error, %Error{kind: :unreachable} = error}, _id, state),
    do: {:unanswered, error, state}

  defp answer({:error, error}, _id, state), do: {:ok, %{last_error: error}, state}

  # ── a job ──────────────────────────────────────────────────────────────────

  @doc """
  A job as the node listed it, held to `t:job/0`: `[job]`, or `[]` for an
  entry without a lowercase UUID `id`, a `kind` and a `state`.
  """
  @spec job(term()) :: [job()]
  def job(%{"id" => id, "kind" => kind, "state" => job_state} = entry)
      when is_binary(kind) and is_binary(job_state) do
    if UUID.valid?(id) do
      filter = if is_map(entry["filter"]), do: entry["filter"], else: %{}
      tenants = filter["tenants"]

      [
        %{
          id: id,
          kind: text(kind),
          state: text(job_state),
          filter: filter(filter),
          tenant_count: if(is_list(tenants), do: length(tenants), else: 0),
          rate: positive(entry["rate"]),
          max_lag_ms: positive(entry["max_lag_ms"]),
          created_at: time(entry["created_at"]),
          updated_at: time(entry["updated_at"]),
          finished_at: time(entry["finished_at"]),
          error: error_text(entry["error"])
        }
        |> Map.merge(Map.new(@counters, &{&1, count(entry[Atom.to_string(&1)])}))
      ]
    else
      []
    end
  end

  def job(_entry), do: []

  defp filter(filter) do
    for {key, value} <- filter,
        key in @filter_keys,
        value = filter_value(key, value),
        into: %{},
        do: {key, value}
  end

  defp filter_value("tenants", tenants) when is_list(tenants),
    do: tenants |> Enum.filter(&is_binary/1) |> Enum.take(@max_tenants) |> Enum.map(&text/1)

  defp filter_value("sinks", sinks) when is_list(sinks),
    do: sinks |> Enum.filter(&is_integer/1) |> Enum.take(@max_sinks)

  defp filter_value(_key, value) when is_binary(value), do: text(value)
  defp filter_value(_key, value) when is_integer(value), do: value
  defp filter_value(_key, _value), do: nil

  defp text(value), do: value |> String.slice(0, @max_text) |> :binary.copy()

  defp error_text(error) when is_binary(error),
    do: error |> String.slice(0, @max_error) |> :binary.copy()

  defp error_text(_error), do: nil

  defp count(n) when is_integer(n) and n >= 0, do: n
  defp count(_n), do: 0

  defp positive(n) when is_integer(n) and n > 0, do: n
  defp positive(_n), do: nil

  defp time(ms) when is_integer(ms), do: ms
  defp time(_ms), do: nil

  # The live jobs first, then the newest finished; kept newest first.
  defp cap(jobs) do
    {live, finished} = Enum.split_with(jobs, &(&1.state in @live_states))

    (newest(live) ++ newest(finished))
    |> Enum.take(@max_jobs)
    |> newest()
  end

  defp newest(jobs), do: Enum.sort_by(jobs, &{&1.created_at || 0, &1.id}, :desc)

  # ── the table ──────────────────────────────────────────────────────────────

  defp store(state, id, jobs) do
    before =
      case :ets.lookup(state.table, id) do
        [{^id, old}] -> old
        [] -> nil
      end

    if before != jobs do
      :ets.insert(state.table, {id, jobs})
      announce(before, jobs, state.changed)
    end

    :ok
  end

  defp announce(nil, [], _opts), do: :ok
  defp announce(nil, _jobs, opts), do: Changed.broadcast(:replay, :all, opts)

  defp announce(before, jobs, opts) do
    old = Map.new(before, &{&1.id, &1})
    new = Map.new(jobs, &{&1.id, &1})

    changed =
      for id <- Enum.uniq(Map.keys(old) ++ Map.keys(new)),
          Map.get(old, id) != Map.get(new, id),
          do: id

    if length(changed) > @max_keys,
      do: Changed.broadcast(:replay, :all, opts),
      else: Enum.each(changed, &Changed.broadcast(:replay, &1, opts))
  end
end
