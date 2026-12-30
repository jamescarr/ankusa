defmodule AnkusaConsole.Fleet.Snapshot do
  @moduledoc """
  What the console knows of one node: one snapshot per node, written by the
  node's poller (`AnkusaConsole.Fleet.Poller`) and read by anyone without
  calling a process.

  Fields, and the probe that fills each:

    * `node_id`; `status` (below) and `since_ms`, the wall-clock time it last
      changed; `checked_at_ms`, the wall-clock time of the node's last answer;
    * `health` (`%{instance, version, roles}` from `/health`) and `ready`
      (`%{status, checks, reasons}` from `/ready`): the liveness probe;
    * `wal` (`%{next_seq, hooks, deliveries, disk_bytes}`, or `:disabled` on
      a node without a queue) and `facts` (`AnkusaConsole.Fleet.Facts`: what
      the node is and where its state lives): the queue and config probes.
      The `/v1/config` body itself is never kept;
    * `gauges` (`%{name => number}`), `rates` (`%{name => per second}`),
      `series` (`%{name => [number]}`, the last 120 values, oldest first) and
      `top_tenants` (at most 20 `%{tenant, pending, inflight, ingest_rate}`):
      the metrics probe (`AnkusaConsole.Fleet.Probe.Metrics`);
    * `audit`: `:following` once the audit probe
      (`AnkusaConsole.Fleet.Probe.Audit`) reads the node's trail, `:forbidden`
      when the service token lacks `audit:read`, `nil` before either;
    * `last_error`: the error of the first probe, in the poller's order, whose
      last run did not answer as it should (the liveness probe's only from its
      third miss in a row), or `nil`.

  The status, first match: `:unreachable` (three liveness probes in a row
  unanswered), `:unauthorized` (a probe was answered `401`), `:connecting`
  (no answer yet), `:draining` (`/ready` says `draining`), `:not_ready`
  (`unavailable`, or `/ready` not read), `:degraded` (ready, and a check is not
  `ok`), `:healthy`. `status/3` is that rule.

  Two public ETS tables, created once by `AnkusaConsole.Fleet.Supervisor` so a
  poller that crashes loses nothing: `:ankusa_console_snapshots` holds
  `{node_id, snapshot}` and `:ankusa_console_status` holds `{node_id, status}`
  alone, so `statuses/1` copies no snapshot.
  """

  @snapshots :ankusa_console_snapshots
  @statuses :ankusa_console_status

  @enforce_keys [:node_id, :since_ms]
  defstruct node_id: nil,
            status: :connecting,
            since_ms: nil,
            checked_at_ms: nil,
            health: nil,
            ready: nil,
            wal: nil,
            facts: nil,
            gauges: %{},
            rates: %{},
            series: %{},
            top_tenants: [],
            audit: nil,
            last_error: nil

  @type status ::
          :connecting
          | :healthy
          | :degraded
          | :not_ready
          | :draining
          | :unauthorized
          | :unreachable

  @type health :: %{
          instance: String.t() | nil,
          version: String.t() | nil,
          roles: [String.t()]
        }

  @type ready :: %{
          status: :ready | :unavailable | :draining,
          checks: %{String.t() => String.t()},
          reasons: %{String.t() => String.t()}
        }

  @type wal :: %{
          next_seq: non_neg_integer() | nil,
          hooks: non_neg_integer() | nil,
          deliveries: non_neg_integer() | nil,
          disk_bytes: non_neg_integer() | nil
        }

  @type top_tenant :: %{
          tenant: String.t(),
          pending: number(),
          inflight: number(),
          ingest_rate: float()
        }

  @type t :: %__MODULE__{
          node_id: String.t(),
          status: status(),
          since_ms: integer(),
          checked_at_ms: integer() | nil,
          health: health() | nil,
          ready: ready() | nil,
          wal: wal() | :disabled | nil,
          facts: AnkusaConsole.Fleet.Facts.t() | nil,
          gauges: %{optional(atom()) => number()},
          rates: %{optional(atom()) => float()},
          series: %{optional(atom()) => [number()]},
          top_tenants: [top_tenant()],
          audit: :following | :forbidden | nil,
          last_error: AnkusaConsole.Api.Error.t() | nil
        }

  @typedoc "The snapshot table and the status table."
  @type tables :: {atom(), atom()}

  @doc "The two tables' names."
  @spec tables() :: tables()
  def tables, do: {@snapshots, @statuses}

  @doc """
  Create the two tables: public, named, read concurrently. Returns their
  names.
  """
  @spec create_tables(atom(), atom()) :: tables()
  def create_tables(snapshots \\ @snapshots, statuses \\ @statuses) do
    for name <- [snapshots, statuses],
        do: :ets.new(name, [:named_table, :public, :set, read_concurrency: true])

    {snapshots, statuses}
  end

  @doc "A node's first snapshot: `:connecting` since `now_ms`."
  @spec new(String.t(), integer()) :: t()
  def new(node_id, now_ms), do: %__MODULE__{node_id: node_id, since_ms: now_ms}

  @doc "The fields a probe may set."
  @spec probe_fields() :: [atom()]
  def probe_fields,
    do: ~w(checked_at_ms health ready wal facts gauges rates series top_tenants audit last_error)a

  @doc "The snapshot with a probe's fields set."
  @spec merge(t(), map()) :: t()
  def merge(%__MODULE__{} = snapshot, fields), do: struct!(snapshot, fields)

  @doc """
  The status of a snapshot, given how many liveness probes in a row went
  unanswered and whether a probe was answered `401`.
  """
  @spec status(t(), non_neg_integer(), boolean()) :: status()
  def status(_snapshot, misses, _refused?) when misses >= 3, do: :unreachable
  def status(_snapshot, _misses, true), do: :unauthorized
  def status(%__MODULE__{health: nil}, _misses, _refused?), do: :connecting
  def status(%__MODULE__{ready: nil}, _misses, _refused?), do: :not_ready
  def status(%__MODULE__{ready: %{status: :draining}}, _misses, _refused?), do: :draining
  def status(%__MODULE__{ready: %{status: :unavailable}}, _misses, _refused?), do: :not_ready

  def status(%__MODULE__{ready: %{checks: checks}}, _misses, _refused?) do
    if Enum.all?(checks, fn {_check, state} -> state == "ok" end),
      do: :healthy,
      else: :degraded
  end

  @doc """
  Whether `new` says anything `old` did not: they differ in more than
  `checked_at_ms`, whose ticking alone is announced to nobody (a page ages it
  in the browser).
  """
  @spec significant?(t(), t()) :: boolean()
  def significant?(%__MODULE__{} = old, %__MODULE__{} = new),
    do: %{old | checked_at_ms: nil} != %{new | checked_at_ms: nil}

  @doc "A node's snapshot, or `nil`."
  @spec get(String.t(), atom()) :: t() | nil
  def get(node_id, table \\ @snapshots) do
    case :ets.lookup(table, node_id) do
      [{^node_id, snapshot}] -> snapshot
      [] -> nil
    end
  end

  @doc "Every snapshot, by node id."
  @spec all(atom()) :: [t()]
  def all(table \\ @snapshots) do
    table |> :ets.tab2list() |> Enum.map(&elem(&1, 1)) |> Enum.sort_by(& &1.node_id)
  end

  @doc """
  Every node as `{node_id, instance}`, the instance its facts name (`nil`
  while they are not known), without copying a snapshot.
  """
  @spec instances(atom()) :: [{String.t(), String.t() | nil}]
  def instances(table \\ @snapshots) do
    :ets.select(table, [
      {{:"$1", %{facts: %{instance: :"$2"}}}, [], [{{:"$1", :"$2"}}]},
      {{:"$1", :_}, [], [{{:"$1", nil}}]}
    ])
  end

  @doc "Every node's status, from the status table alone."
  @spec statuses(atom()) :: %{String.t() => status()}
  def statuses(table \\ @statuses), do: table |> :ets.tab2list() |> Map.new()

  @doc false
  # The poller's write: the snapshot and its status.
  @spec put(t(), tables()) :: true
  def put(%__MODULE__{node_id: id, status: status} = snapshot, {snapshots, statuses}) do
    :ets.insert(snapshots, {id, snapshot})
    :ets.insert(statuses, {id, status})
  end

  @doc false
  # A node that left the fleet.
  @spec delete(String.t(), tables()) :: true
  def delete(node_id, {snapshots, statuses}) do
    :ets.delete(snapshots, node_id)
    :ets.delete(statuses, node_id)
  end
end
