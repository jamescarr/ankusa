defmodule Ankusa.Edge.Quota do
  @moduledoc """
  Exact per-tenant counts of hooks and body bytes over a period (ADR 0007 §2,
  §3): a UTC day, a UTC month, or `manual` (until `reset/4`).

  One process per edge instance owns four ETS tables and never sits on the
  request path; request processes write the first three themselves:

    * `counters`: `{{tenant, window}, hooks, bytes, warned, refused,
      counted_since}`. `window` is `{:day, div(now_ms, 86_400_000)}`,
      `{:month, year * 12 + month - 1}` or `:manual`. `counted_since` is the
      time in milliseconds of the charge that created the row, and nothing else
      writes it: it tells two counts of one window apart (a reset mid-window, a
      `manual` quota).
    * `dirty`: the keys charged or refunded since the last checkpoint.
    * `states`: `{{:warning | :exceeded, window}, tenants}`, how many tenants
      crossed each threshold in each live window. The gauges read it; nothing
      scans `counters` for them.
    * `settled`: `{{tenant, window}, bits}`, written by the process alone: the
      crossings of a `counters` row that are settled (`1` the warning, `2` the
      refusal). One row at most per `counters` row, dropped with it.

  `charge/4` adds the hook and its bytes and reads the two flags in one
  `:ets.update_counter/4`, compares, and undoes the charge when it passes a cap,
  so concurrent charges never pass the quota. The first refusal of a window (the
  request that takes `refused` from 0 to 1) counts the tenant as exceeded and
  tells the process (`crossed/4`); so does the admitted charge that first
  brings a capped dimension to `warn_percent` (default 80) of its cap, with
  `warned` and the tenant counted as warned.

  ## Detected and settled

  In `counters` the `warned` and `refused` columns say a crossing was
  *detected*; in the stored row they say it was *settled* (ADR 0007 §3): with
  lifecycle events on, announced by its audit row (`tenant.quota_warning`,
  `tenant.quota_exceeded`, ADR 0007 §9), which the process commits in one
  synced batch with the tenant's `q:` row carrying the settled flag; with them
  off, settled the moment the process hears of it. No checkpoint writes a flag
  that is not settled, and the boot load takes a stored flag as detected and
  settled. So a node killed between the detection and the commit announces
  nothing twice and loses nothing: the next charge past the threshold detects
  the crossing again. A commit that fails is undone a second later (the flag
  and the state's count), for the same reason.

  `crossed/4` also carries `:hold_full` from `Ankusa.Edge.Hold`: the first hook
  a tenant's share refuses since it last had room. It is a level kept in the
  pen's share table, not a count, so its `tenant.hold_full` row has no ops; a
  commit that fails clears the share's flag again.

  ## Durability

  Every second the process writes the rows of the dirty keys in one unsynced
  store batch, `q:<tenant>` (family `quota_usage`), one row per tenant: the
  window it last wrote. When it stops (it traps exits) and on `flush/1` it
  writes them synced. A stop is exact; a `kill -9` loses at most the charges of
  the last second, in the tenant's favour. A checkpoint that fails marks its
  keys dirty again and emits `[:ankusa, :quota, :checkpoint_failed]`. At boot
  the family is folded into `counters`; a store that cannot be read stops the
  process.

  While the process is restarting its tables are gone: `charge/4` admits
  without counting (`{:ok, nil}`) and `usage/3` reports zeros.

  ## In a fleet

  Under `rate_limits.scope: :fleet` the count is the fleet store's
  (`Ankusa.RateLimiter.Store`, ADR 0007 §10), taken inside the hook's one store
  call by `Ankusa.Edge.Fleet`. The receipt of such a charge names the store's
  count, and `refund/2` gives it back there: best effort, one call inside
  `fleet.timeout_ms`. `usage/3` and `reset/4` go to the store too. A store that
  cannot answer leaves `usage/3` with this node's own count, marked `degraded`,
  and `reset/4` with `{:error, :store_unavailable}`; this node's `counters`
  hold only what it admitted while the store did not answer.

  A crossing in the fleet is announced by the node whose charge took the
  store's lease for it (`crossed/4`, with the store's charge in the snapshot):
  its audit row has no ops, its snapshot is the store's count read when it is
  written, and the store is told once the row is committed (at once with
  lifecycle events off), after which no node announces it again. A node that
  fails in between leaves the lease to run out, and the next charge past the
  threshold, on any node, announces it.

  ## Bounds

  One `counters` row per tenant per live window (a tenant has two only across a
  change of `period`), and at most one `settled` row beside it. Every 60 s a
  sweep deletes the rows of windows that have ended, 1 000 a step, with their
  `q:` row when it still names that window.
  Gauges: `ankusa_quota_rows`, `ankusa_quota_tenants_warning`,
  `ankusa_quota_tenants_exceeded`. Refusal: none; a missing row is a count of
  zero.
  """

  use GenServer

  import Bitwise

  require Logger

  alias Ankusa.{Audit, Lifecycle, Store}
  alias Ankusa.Audit.Context
  alias Ankusa.Edge.Hold
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  @type period :: :day | :month | :manual
  @type window_id :: {:day, non_neg_integer()} | {:month, non_neg_integer()} | :manual
  @type quota :: %{
          required(:period) => period(),
          optional(:hooks) => pos_integer(),
          optional(:bytes) => pos_integer(),
          optional(:on_exceed) => :reject | :quarantine,
          optional(:warn_percent) => 1..99
        }

  @typedoc """
  What a request saw when it crossed a threshold (`crossed/4`): for a quota,
  the count at the crossing and the quota it was charged against (under
  `rate_limits.scope: :fleet`, the quota and the fleet store's charge, `fleet:`,
  whose count the process reads from the store); for a full hold share, what
  the tenant holds and its share.
  """
  @type snapshot :: map()

  @typedoc """
  What `charge/4` admitted, or what the fleet store admitted under
  `rate_limits.scope: :fleet`: hand it to `settle/3` or `refund/2`.
  """
  @opaque receipt ::
            {String.t(), window_id(), non_neg_integer()}
            | {:fleet, Ankusa.RateLimiter.Store.quota_charge()}

  @typedoc """
  A count: `scope` says whose (`:fleet` the fleet store's, `:node` this
  node's), `degraded` that the fleet store could not answer and this node's
  own count stands in.
  """
  @type usage :: %{
          period: period(),
          window_start: integer() | nil,
          resets_at: integer() | nil,
          counted_since: integer() | nil,
          hooks: non_neg_integer(),
          bytes: non_neg_integer(),
          scope: :node | :fleet,
          degraded: boolean()
        }

  @day_ms 86_400_000
  # Seconds between 0000-01-01 and the Unix epoch, for `:calendar`.
  @epoch_seconds 62_167_219_200
  # The tenant's own spread on a `Retry-After`, so the senders of every capped
  # tenant do not all come back in the second the window turns (ADR §2).
  @spread_seconds 900
  @manual_retry_ms 3_600_000
  @warn_percent 80
  # How long the fleet store keeps a count (ADR 0007 §10), and how long a node
  # that took an announcement's lease has to confirm it.
  @day_ttl_ms 2 * @day_ms
  @month_ttl_ms 32 * @day_ms
  @lease_ms 30_000
  # How long a crossing whose announcement could not be committed stays
  # detected before it is undone, so the next charge past it raises it again.
  @undo_ms 1_000

  @checkpoint_ms 1_000
  @sweep_ms 60_000
  @sweep_step 1_000
  @call_timeout 30_000

  @row_version 1

  # ── process ─────────────────────────────────────────────────────────────────

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :quota))
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :instance)},
      start: {__MODULE__, :start_link, [opts]},
      # `terminate/2` writes the dirty rows synced.
      shutdown: 15_000
    }
  end

  # ── windows ─────────────────────────────────────────────────────────────────

  @doc """
  The window of `period` that `now_ms` falls in: its `id` (the counters' key),
  when it started and when it ends, in milliseconds. A `manual` window has
  neither.
  """
  @spec window(period(), integer()) :: %{
          id: window_id(),
          started_at: integer() | nil,
          resets_at: integer() | nil
        }
  def window(:day, now_ms) do
    day = div(now_ms, @day_ms)
    %{id: {:day, day}, started_at: day * @day_ms, resets_at: (day + 1) * @day_ms}
  end

  def window(:month, now_ms) do
    {{year, month, _day}, _time} = :calendar.system_time_to_universal_time(now_ms, :millisecond)
    id = year * 12 + month - 1
    %{id: {:month, id}, started_at: month_start(id), resets_at: month_start(id + 1)}
  end

  def window(:manual, _now_ms), do: %{id: :manual, started_at: nil, resets_at: nil}

  defp month_start(id) do
    seconds =
      :calendar.datetime_to_gregorian_seconds({{div(id, 12), rem(id, 12) + 1, 1}, {0, 0, 0}})

    (seconds - @epoch_seconds) * 1000
  end

  # ── the request path ────────────────────────────────────────────────────────

  @doc """
  Count one hook of `bytes` body bytes against `tenant_id`'s `quota`.

  `{:ok, receipt}` when it fits (settle or refund the receipt once the commit's
  outcome is known), `{:exceeded, retry_after_ms}` with nothing counted when it
  would pass `quota.hooks` or `quota.bytes`: the time to the window's end, a
  day at most, plus the tenant's spread of 0 to 899 s; an hour for `manual`.
  `{:ok, nil}` when the process is not running: the hook is admitted uncounted.
  """
  @spec charge(atom(), String.t(), quota(), non_neg_integer()) ::
          {:ok, receipt() | nil} | {:exceeded, pos_integer()}
  def charge(instance, tenant_id, %{period: period} = quota, bytes)
      when is_binary(tenant_id) and is_integer(bytes) and bytes >= 0 do
    now = System.system_time(:millisecond)
    %{id: window} = current = window(period, now)
    key = {tenant_id, window}
    counters = counters_table(instance)

    [hooks, held, warned, _refused] =
      :ets.update_counter(
        counters,
        key,
        [{2, 1}, {3, bytes}, {4, 0}, {5, 0}],
        {key, 0, 0, 0, 0, now}
      )

    if hooks > Map.get(quota, :hooks, hooks) or held > Map.get(quota, :bytes, held) do
      uncount(counters, key, bytes)
      refused(instance, key, quota)
      {:exceeded, retry_after_ms(current, tenant_id, now)}
    else
      :ets.insert(dirty_table(instance), {key})
      if warned == 0 and warning?(quota, hooks, held), do: warned(instance, key, quota)
      {:ok, {tenant_id, window, bytes}}
    end
  rescue
    # No tables: the process is restarting. In the tenant's favour.
    ArgumentError -> {:ok, nil}
  end

  @doc """
  Whether a count of `hooks` and `bytes` is at or past `quota.warn_percent`
  (default 80) of a capped dimension.
  """
  @spec warning?(quota(), non_neg_integer(), non_neg_integer()) :: boolean()
  def warning?(quota, hooks, bytes) do
    percent = Map.get(quota, :warn_percent, @warn_percent)

    Enum.any?([{:hooks, hooks}, {:bytes, bytes}], fn {dimension, used} ->
      case Map.fetch(quota, dimension) do
        {:ok, cap} -> used * 100 >= cap * percent
        :error -> false
      end
    end)
  end

  # Counters never go below zero: a row that a reset, an erase or the sweep took
  # meanwhile, or that a restart rebuilt without this hook, has nothing of it to
  # give back. An increment of 0 would reset any count above the threshold, so a
  # body of no bytes leaves the column alone.
  defp uncount(counters, key, 0), do: safe_update(counters, key, [{2, -1, 0, 0}])

  defp uncount(counters, key, bytes),
    do: safe_update(counters, key, [{2, -1, 0, 0}, {3, -bytes, 0, 0}])

  defp safe_update(table, key, ops) do
    :ets.update_counter(table, key, ops)
  rescue
    ArgumentError -> nil
  end

  # The first refusal of the window counts the tenant as exceeded and tells the
  # process. `refused` goes 0 -> 1 for the request that wins it and stays at 2
  # for every later one, so exactly one request sees 1.
  defp refused(instance, {tenant_id, window} = key, quota) do
    case safe_update(counters_table(instance), key, [{5, 1, 1, 2}, {2, 0}, {3, 0}, {6, 0}]) do
      [1, hooks, bytes, counted_since] ->
        bump_state(instance, :exceeded, window, 1)
        :ets.insert(dirty_table(instance), {key})

        crossed(
          instance,
          :exceeded,
          tenant_id,
          snapshot(quota, window, hooks, bytes, counted_since)
        )

      _already_or_gone ->
        :ok
    end
  end

  # The admitted charge that first reaches `warn_percent` wins `warned` the
  # same way, and reports the count it made.
  defp warned(instance, {tenant_id, window} = key, quota) do
    case safe_update(counters_table(instance), key, [{4, 1, 1, 2}, {2, 0}, {3, 0}, {6, 0}]) do
      [1, hooks, bytes, counted_since] ->
        bump_state(instance, :warning, window, 1)

        crossed(
          instance,
          :warning,
          tenant_id,
          snapshot(quota, window, hooks, bytes, counted_since)
        )

      _already_or_gone ->
        :ok
    end
  end

  defp snapshot(quota, window, hooks, bytes, counted_since),
    do: %{
      quota: quota,
      window: window,
      hooks: hooks,
      bytes: bytes,
      counted_since: counted_since
    }

  defp retry_after_ms(%{resets_at: nil}, _tenant_id, _now), do: @manual_retry_ms

  defp retry_after_ms(%{resets_at: resets_at}, tenant_id, now),
    do: min(resets_at - now, @day_ms) + :erlang.phash2(tenant_id, @spread_seconds) * 1000

  # ── fleet scope ─────────────────────────────────────────────────────────────

  @doc false
  # What `Ankusa.Edge.Fleet` sends the fleet store for one hook of `bytes` body
  # bytes: a charge to the count of the current window of `quota.period`.
  @spec fleet_charge(String.t(), quota(), non_neg_integer()) ::
          Ankusa.RateLimiter.Store.quota_charge()
  def fleet_charge(tenant_id, %{period: period} = quota, bytes)
      when is_binary(tenant_id) and is_integer(bytes) and bytes >= 0 do
    %{id: window} = window(period, System.system_time(:millisecond))

    %{
      tenant: tenant_id,
      window: window_name(window),
      hooks: Map.get(quota, :hooks),
      bytes: Map.get(quota, :bytes),
      size: bytes,
      ttl_ms: fleet_ttl_ms(period),
      warn_percent: Map.get(quota, :warn_percent, @warn_percent),
      lease_ms: @lease_ms
    }
  end

  @doc false
  @spec fleet_receipt(Ankusa.RateLimiter.Store.quota_charge()) :: receipt()
  def fleet_receipt(charge), do: {:fleet, charge}

  @doc false
  # The fleet store's names of a tenant's windows now: the day's, the month's
  # and `manual`'s. A tenant erase resets all three.
  @spec fleet_windows() :: [String.t()]
  def fleet_windows do
    now = System.system_time(:millisecond)
    for period <- [:day, :month, :manual], do: window_name(window(period, now).id)
  end

  @doc false
  # The `Retry-After` of a hook the fleet store refused: as `charge/4`'s.
  @spec retry_after_ms(period(), String.t()) :: pos_integer()
  def retry_after_ms(period, tenant_id) do
    now = System.system_time(:millisecond)
    retry_after_ms(window(period, now), tenant_id, now)
  end

  defp window_name({:day, id}), do: "d#{id}"
  defp window_name({:month, id}), do: "m#{id}"
  defp window_name(:manual), do: "manual"

  # `manual` first: it starts with `m` too.
  defp window_id("manual"), do: :manual
  defp window_id("d" <> id), do: {:day, String.to_integer(id)}
  defp window_id("m" <> id), do: {:month, String.to_integer(id)}

  defp fleet_ttl_ms(:day), do: @day_ttl_ms
  defp fleet_ttl_ms(:month), do: @month_ttl_ms
  defp fleet_ttl_ms(:manual), do: nil

  # The fleet store under fleet scope, `nil` under node scope.
  defp fleet_store(instance) do
    case Ankusa.config(instance) do
      %{rate_limits: %{scope: :fleet}, fleet: %{store: {store, _opts}, timeout_ms: timeout_ms}} ->
        {store, timeout_ms}

      _node ->
        nil
    end
  end

  # A store call that raises or exits is one that failed.
  defp store_call(fun) do
    fun.()
  catch
    kind, reason -> {:error, {:crashed, {kind, reason}}}
  end

  @doc """
  Give back what `charge/4` counted. Never below zero; a row left all zeros is
  deleted, so the next charge begins a new count. `nil` is nothing counted. A
  fleet store's charge is given back to the store: best effort, one call
  inside `fleet.timeout_ms`.
  """
  @spec refund(atom(), receipt() | nil) :: :ok
  def refund(_instance, nil), do: :ok

  def refund(instance, {:fleet, charge}) do
    %{fleet: %{store: {store, _opts}, timeout_ms: timeout_ms}} = Ankusa.config(instance)
    _ = store_call(fn -> store.quota_refund(instance, charge, timeout_ms) end)
    :ok
  end

  def refund(instance, {tenant_id, window, bytes}) do
    key = {tenant_id, window}
    counters = counters_table(instance)

    if uncount(counters, key, bytes) != nil do
      :ets.insert(dirty_table(instance), {key})
      :ets.select_delete(counters, [{{key, 0, 0, 0, 0, :_}, [], [true]}])
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Settle a charge with the result of the commit it admitted: kept when the hook
  is durable (`{:ok, _}`, or `{:error, {:half, _, _}}` under `wal.type: dual`,
  which the reconciler completes), refunded otherwise.
  """
  @spec settle(atom(), receipt() | nil, term()) :: :ok
  def settle(_instance, nil, _result), do: :ok
  def settle(_instance, _receipt, {:ok, _}), do: :ok
  def settle(_instance, _receipt, {:error, {:half, _, _}}), do: :ok
  def settle(instance, receipt, _result), do: refund(instance, receipt)

  @doc """
  Tell the process that a request crossed a threshold of `tenant_id`'s: its
  quota's warning (`:warning`) or cap (`:exceeded`), or its hold share
  (`:hold_full`); `snapshot` is what the request saw (see `t:snapshot/0`). A
  cast: the request never waits. The process settles it, announcing it as a
  lifecycle event when lifecycle events are on.
  """
  @spec crossed(atom(), :warning | :exceeded | :hold_full, String.t(), snapshot()) :: :ok
  def crossed(instance, kind, tenant_id, snapshot)
      when kind in [:warning, :exceeded, :hold_full],
      do: GenServer.cast(Ankusa.via(instance, :quota), {:crossed, kind, tenant_id, snapshot})

  # ── reads ───────────────────────────────────────────────────────────────────

  @doc """
  `tenant_id`'s count in the current window of `quota.period`. Zeros, and a
  `counted_since` of `nil`, when nothing is counted (or the process is
  restarting). Under `rate_limits.scope: :fleet` the fleet store's count
  (`scope: :fleet`), one call inside five times `fleet.timeout_ms`; this
  node's own, with `degraded: true`, when the store cannot answer.
  """
  @spec usage(atom(), String.t(), quota()) :: usage()
  def usage(instance, tenant_id, %{period: period}) do
    %{id: window, started_at: started_at, resets_at: resets_at} =
      window(period, System.system_time(:millisecond))

    base = %{
      period: period,
      window_start: started_at,
      resets_at: resets_at,
      counted_since: nil,
      hooks: 0,
      bytes: 0,
      scope: :node,
      degraded: false
    }

    case fleet_usage(instance, tenant_id, window) do
      :node -> node_usage(base, instance, tenant_id, window)
      {:ok, count} -> Map.merge(%{base | scope: :fleet}, count)
      :error -> node_usage(%{base | degraded: true}, instance, tenant_id, window)
    end
  end

  defp fleet_usage(instance, tenant_id, window) do
    case fleet_store(instance) do
      nil ->
        :node

      {store, timeout_ms} ->
        name = window_name(window)

        case store_call(fn -> store.quota_usage(instance, tenant_id, name, timeout_ms * 5) end) do
          {:ok, %{hooks: _, bytes: _, counted_since: _} = count} ->
            {:ok, Map.take(count, [:hooks, :bytes, :counted_since])}

          _failed ->
            :error
        end
    end
  end

  defp node_usage(base, instance, tenant_id, window) do
    case lookup(counters_table(instance), {tenant_id, window}) do
      [{_key, hooks, bytes, _warned, _refused, counted_since}] ->
        %{base | hooks: hooks, bytes: bytes, counted_since: counted_since}

      [] ->
        base
    end
  end

  defp lookup(table, key) do
    :ets.lookup(table, key)
  rescue
    ArgumentError -> []
  end

  @doc """
  How many tenants crossed `:warning` and `:exceeded` in the live windows, and
  how many rows `counters` holds: what the gauges report. Zeros while the
  process is restarting.
  """
  @spec states(atom()) :: %{
          warning: non_neg_integer(),
          exceeded: non_neg_integer(),
          rows: non_neg_integer()
        }
  def states(instance) do
    now = System.system_time(:millisecond)

    {warning, exceeded} =
      instance
      |> states_table()
      |> :ets.tab2list()
      |> Enum.reduce({0, 0}, fn
        {{kind, window}, n}, {warning, exceeded} ->
          cond do
            ended?(window, now) -> {warning, exceeded}
            kind == :warning -> {warning + n, exceeded}
            true -> {warning, exceeded + n}
          end
      end)

    %{warning: warning, exceeded: exceeded, rows: :ets.info(counters_table(instance), :size)}
  rescue
    ArgumentError -> %{warning: 0, exceeded: 0, rows: 0}
  end

  # ── control ─────────────────────────────────────────────────────────────────

  @doc """
  Clear `tenant_id`'s count in the current window of `quota.period`, and its
  `q:` row in the batch of its `quota.reset` audit row. Returns what was
  cleared; a count of nothing writes no row. The next charge begins a new
  count, with a new `counted_since`. Options: `audit:`, the
  `Ankusa.Audit.Context` of the change.

  Under `rate_limits.scope: :fleet` the count cleared is the fleet store's: a
  `quota.reset` row (`detail` also says `"scope": "fleet"`) recorded around
  the store's reset (`Ankusa.Audit.record/4`), then this node's own count of
  the window; `{:error, :store_unavailable}` when the store cannot answer.
  """
  @spec reset(atom(), String.t(), quota(), keyword()) ::
          {:ok, %{hooks: non_neg_integer(), bytes: non_neg_integer()}}
          | {:error, :store_unavailable | :audit_backlog}
  def reset(instance, tenant_id, %{period: period}, opts \\ []) do
    %{id: window} = window(period, System.system_time(:millisecond))
    context = Context.from_opts(opts)

    case fleet_store(instance) do
      nil ->
        GenServer.call(
          Ankusa.via(instance, :quota),
          {:reset, tenant_id, period, window, context},
          @call_timeout
        )

      {store, timeout_ms} ->
        fleet_reset(instance, store, timeout_ms * 5, tenant_id, period, window, context)
    end
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  # A count of nothing is still deleted (a refusal alone may have created the
  # key, with its announcement's lease), but writes no row.
  defp fleet_reset(instance, store, budget, tenant_id, period, window, context) do
    name = window_name(window)
    delete = fn -> store_call(fn -> store.quota_reset(instance, tenant_id, name, budget) end) end

    result =
      case store_call(fn -> store.quota_usage(instance, tenant_id, name, budget) end) do
        {:ok, %{hooks: 0, bytes: 0, counted_since: nil}} ->
          with :ok <- delete.(), do: {:ok, %{hooks: 0, bytes: 0}}

        {:ok, %{hooks: hooks, bytes: bytes}} ->
          attrs = %{
            action: "quota.reset",
            tenant: tenant_id,
            resource: tenant_id,
            detail: %{
              "period" => Atom.to_string(period),
              "hooks" => hooks,
              "bytes" => bytes,
              "scope" => "fleet"
            }
          }

          Audit.record(instance, context, attrs, fn ->
            case delete.() do
              :ok -> {{:ok, %{hooks: hooks, bytes: bytes}}, %{result: "ok"}}
              {:error, _reason} = error -> {error, %{result: "failed"}}
            end
          end)

        {:error, _reason} = error ->
          error
      end

    case result do
      {:ok, previous} ->
        drop(instance, tenant_id, window)
        {:ok, previous}

      {:error, :audit_backlog} ->
        {:error, :audit_backlog}

      {:error, _reason} ->
        {:error, :store_unavailable}
    end
  end

  # This node's own count of the window, which only a store outage fills.
  defp drop(instance, tenant_id, window) do
    GenServer.call(Ankusa.via(instance, :quota), {:drop, tenant_id, window}, @call_timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc """
  Drop everything counted for `tenant_id`, in every window: a tenant erase's
  part. The erase deletes the `q:` row itself. `:ok` when the process is not
  running.
  """
  @spec forget(atom(), String.t()) :: :ok
  def forget(instance, tenant_id) do
    GenServer.call(Ankusa.via(instance, :quota), {:forget, tenant_id}, @call_timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc "Write every dirty row to the store now, synced."
  @spec flush(atom()) :: :ok | {:error, term()}
  def flush(instance) do
    GenServer.call(Ankusa.via(instance, :quota), :flush, @call_timeout)
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  # ── server ──────────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    Process.flag(:trap_exit, true)

    counters = new_table(counters_table(instance))
    new_table(dirty_table(instance))
    states = new_table(states_table(instance))

    settled =
      :ets.new(settled_table(instance), [:set, :protected, :named_table, read_concurrency: true])

    case load(instance, counters, states, settled) do
      :ok ->
        Process.send_after(self(), :checkpoint, @checkpoint_ms)

        {:ok,
         %{
           instance: instance,
           sweep: nil,
           sweep_timer: Process.send_after(self(), :sweep, @sweep_ms)
         }}

      {:error, reason} ->
        {:stop, {:quota_load_failed, reason}}
    end
  end

  @impl true
  def handle_call(:flush, _from, state) do
    {:reply, checkpoint(state.instance, true), state}
  end

  def handle_call({:reset, tenant_id, period, window, context}, _from, state) do
    {:reply, do_reset(state.instance, tenant_id, period, window, context), state}
  end

  # The dirty mark goes back so the checkpoint deletes the `q:` row that still
  # names this window.
  def handle_call({:drop, tenant_id, window}, _from, state) do
    instance = state.instance
    key = {tenant_id, window}

    for row <- :ets.take(counters_table(instance), key) do
      :ets.delete(settled_table(instance), key)
      drop_states(instance, row)
    end

    :ets.insert(dirty_table(instance), {key})
    {:reply, :ok, state}
  end

  def handle_call({:forget, tenant_id}, _from, state) do
    instance = state.instance
    counters = counters_table(instance)
    dirty = dirty_table(instance)

    for row <- :ets.select(counters, [{{{tenant_id, :_}, :_, :_, :_, :_, :_}, [], [:"$_"]}]) do
      {key, _hooks, _bytes, _warned, _refused, _since} = row
      :ets.delete(counters, key)
      :ets.delete(dirty, key)
      :ets.delete(settled_table(instance), key)
      drop_states(instance, row)
    end

    {:reply, :ok, state}
  end

  @impl true
  def handle_cast({:crossed, :hold_full, tenant_id, snapshot}, state) do
    instance = state.instance

    if Lifecycle.enabled?(instance) and not Gate.closed?(instance, tenant_id) do
      attrs = event_attrs("tenant.hold_full", tenant_id, hold_entity(tenant_id, snapshot))

      with {:error, reason} <- Audit.commit(instance, Context.system(), attrs, []) do
        undo_later(:hold_full, tenant_id, snapshot, reason)
      end
    end

    {:noreply, state}
  end

  def handle_cast({:crossed, kind, tenant_id, %{fleet: charge, quota: quota}}, state) do
    announce_fleet(state.instance, kind, tenant_id, charge, quota)
    {:noreply, state}
  end

  def handle_cast({:crossed, kind, tenant_id, snapshot}, state) do
    instance = state.instance
    key = {tenant_id, snapshot.window}

    case unsettled(instance, key, kind, snapshot) do
      {:ok, row, bits} ->
        settle_crossing(instance, kind, row, bits ||| bit(kind), snapshot)

      :skip ->
        :ok
    end

    {:noreply, state}
  end

  @impl true
  def handle_info(:checkpoint, state) do
    _ = checkpoint(state.instance, false)
    Process.send_after(self(), :checkpoint, @checkpoint_ms)
    {:noreply, state}
  end

  # A tick sent by hand (a test) must not leave a second timer chain running.
  def handle_info(:sweep, state) do
    Process.cancel_timer(state.sweep_timer)
    state = %{state | sweep_timer: Process.send_after(self(), :sweep, @sweep_ms)}
    {:noreply, if(state.sweep == nil, do: start_sweep(state), else: state)}
  end

  def handle_info({:sweep_step, ref}, %{sweep: {ref, continuation, now}} = state) do
    {:noreply, sweep_step(state, :ets.select(continuation), now)}
  end

  def handle_info({:undo, :hold_full, tenant_id, _snapshot}, state) do
    Hold.unflag(state.instance, tenant_id)
    {:noreply, state}
  end

  # Still the count that crossed, still detected and not settled: the flag and
  # the state's count go, so the next charge past the threshold raises it again.
  def handle_info({:undo, kind, tenant_id, %{window: window} = snapshot}, state) do
    instance = state.instance
    key = {tenant_id, window}

    with {:ok, _row, _bits} <- unsettled(instance, key, kind, snapshot) do
      :ets.update_element(counters_table(instance), key, {column(kind), 0})
      bump_state(instance, kind, window, -1)
    end

    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    _ = checkpoint(state.instance, true)
    :ok
  end

  # ── crossings ───────────────────────────────────────────────────────────────

  defp bit(:warning), do: 1
  defp bit(:exceeded), do: 2

  defp column(:warning), do: 4
  defp column(:exceeded), do: 5

  # The row a crossing was detected on, as long as it is still that count (its
  # `counted_since`), still detected and not yet settled, and the tenant is not
  # being erased; with the row's settled bits.
  defp unsettled(instance, key, kind, %{counted_since: since}) do
    {tenant_id, _window} = key

    with false <- Gate.closed?(instance, tenant_id),
         [{^key, _, _, _, _, ^since} = row] <- lookup(counters_table(instance), key),
         true <- elem(row, column(kind) - 1) > 0,
         bits = settled_bits(instance, key),
         0 <- bits &&& bit(kind) do
      {:ok, row, bits}
    else
      _ -> :skip
    end
  end

  # With lifecycle events off nothing is announced: the crossing is settled, and
  # the next checkpoint writes its flag. With them on, the event's audit row and
  # the `q:` row carrying the settled flag are one synced batch.
  defp settle_crossing(instance, kind, {key, _, _, _, _, _} = row, bits, snapshot) do
    {tenant_id, _window} = key

    if Lifecycle.enabled?(instance) do
      attrs =
        event_attrs("tenant.quota_#{kind}", tenant_id, quota_entity(tenant_id, snapshot))

      case Audit.commit(instance, Context.system(), attrs, [put_op(tenant_id, row, bits)]) do
        :ok -> :ets.insert(settled_table(instance), {key, bits})
        {:error, reason} -> undo_later(kind, tenant_id, snapshot, reason)
      end
    else
      :ets.insert(settled_table(instance), {key, bits})
      :ets.insert(dirty_table(instance), {key})
    end
  end

  # A fleet's crossing (ADR 0007 §9, §10), whose lease the store gave this
  # node. The event's audit row has no ops (the count is the store's) and its
  # snapshot is the store's count, read now; once the row is committed, or at
  # once with lifecycle events off, the store is told. A count that is gone (a
  # reset meanwhile) announces nothing. Anything that fails leaves the lease to
  # run out: the next charge past the threshold, on any node, announces it.
  defp announce_fleet(instance, kind, tenant_id, charge, quota) do
    %{fleet: %{store: {store, _opts}, timeout_ms: timeout_ms}} = Ankusa.config(instance)

    confirm = fn ->
      store.quota_announced(instance, tenant_id, charge.window, kind, timeout_ms)
    end

    with false <- Gate.closed?(instance, tenant_id),
         :ok <- fleet_event(instance, store, timeout_ms, kind, tenant_id, charge, quota),
         :ok <- store_call(confirm) do
      :ok
    else
      done when done in [true, :gone] ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "[ankusa] could not announce tenant #{inspect(tenant_id)}'s fleet #{kind}: " <>
            "#{inspect(reason)}; the next hook past it, on any node, announces it " <>
            "once the lease runs out"
        )
    end
  end

  defp fleet_event(instance, store, timeout_ms, kind, tenant_id, charge, quota) do
    if Lifecycle.enabled?(instance) do
      read = fn -> store.quota_usage(instance, tenant_id, charge.window, timeout_ms) end

      case store_call(read) do
        {:ok, %{counted_since: nil}} ->
          :gone

        {:ok, %{hooks: hooks, bytes: bytes, counted_since: since}} ->
          snapshot = snapshot(quota, window_id(charge.window), hooks, bytes, since)
          entity = quota_entity(tenant_id, snapshot)
          attrs = event_attrs("tenant.quota_#{kind}", tenant_id, entity)
          Audit.commit(instance, Context.system(), attrs, [])

        {:error, _reason} = error ->
          error
      end
    else
      :ok
    end
  end

  defp undo_later(kind, tenant_id, snapshot, reason) do
    Logger.warning(
      "[ankusa] could not announce tenant #{inspect(tenant_id)}'s #{kind}: #{inspect(reason)}; " <>
        "the next hook past it raises it again"
    )

    Process.send_after(self(), {:undo, kind, tenant_id, snapshot}, @undo_ms)
  end

  defp event_attrs(action, tenant_id, entity),
    do: %{action: action, tenant: tenant_id, resource: tenant_id, entity: entity}

  # ADR 0007 §9: `data` of `quota_warning` and `quota_exceeded`. Defaults
  # are applied: a receiver reads what the node enforced.
  defp quota_entity(tenant_id, %{quota: quota, window: window} = snapshot) do
    {started_at, resets_at} = bounds(window)

    %{
      "tenant" => tenant_id,
      "period" => Atom.to_string(quota.period),
      "window_start" => instant(started_at, :second),
      "resets_at" => instant(resets_at, :second),
      "counted_since" => instant(snapshot.counted_since, :millisecond),
      "hooks" => used(Map.get(quota, :hooks), snapshot.hooks),
      "bytes" => used(Map.get(quota, :bytes), snapshot.bytes),
      "warn_percent" => Map.get(quota, :warn_percent, @warn_percent),
      "on_exceed" => quota |> Map.get(:on_exceed, :reject) |> Atom.to_string()
    }
  end

  defp hold_entity(tenant_id, %{held: held, max_hooks: max_hooks, max_bytes: max_bytes}),
    do: %{
      "tenant" => tenant_id,
      "held" => %{"hooks" => held.hooks, "bytes" => held.bytes},
      "max_hooks" => max_hooks,
      "max_bytes" => max_bytes
    }

  defp used(nil, _used), do: nil
  defp used(limit, used), do: %{"limit" => limit, "used" => used}

  defp bounds({:day, day}), do: {day * @day_ms, (day + 1) * @day_ms}
  defp bounds({:month, id}), do: {month_start(id), month_start(id + 1)}
  defp bounds(:manual), do: {nil, nil}

  defp instant(nil, _unit), do: nil

  defp instant(ms, unit),
    do:
      ms |> DateTime.from_unix!(:millisecond) |> DateTime.truncate(unit) |> DateTime.to_iso8601()

  defp settled_bits(instance, key) do
    case :ets.lookup(settled_table(instance), key) do
      [{^key, bits}] -> bits
      [] -> 0
    end
  end

  # ── reset ───────────────────────────────────────────────────────────────────

  # The mark goes first: a charge between the take and the commit creates a
  # new row and marks it again, and a charge before the take is in what is
  # taken. The `q:` row is deleted only when it names this window: a tenant
  # whose period changed may have checkpointed the other window last.
  defp do_reset(instance, tenant_id, period, window, context) do
    counters = counters_table(instance)
    dirty = dirty_table(instance)
    key = {tenant_id, window}
    :ets.delete(dirty, key)

    case :ets.take(counters, key) do
      # Nothing counted. The mark goes back: a refund that emptied the row left
      # it for the checkpoint, which deletes the `q:` row still naming this window.
      [] ->
        :ets.insert(dirty, {key})
        {:ok, %{hooks: 0, bytes: 0}}

      [{^key, hooks, bytes, _warned, _refused, _since} = row] ->
        attrs = %{
          action: "quota.reset",
          tenant: tenant_id,
          resource: tenant_id,
          detail: %{"period" => Atom.to_string(period), "hooks" => hooks, "bytes" => bytes}
        }

        with {:ok, ops} <- reset_ops(instance, tenant_id, window),
             :ok <- Audit.commit(instance, context, attrs, ops) do
          drop_states(instance, row)
          :ets.delete(settled_table(instance), key)
          {:ok, %{hooks: hooks, bytes: bytes}}
        else
          {:error, reason} ->
            restore(instance, row)
            :ets.insert(dirty, {key})
            {:error, if(reason == :audit_backlog, do: :audit_backlog, else: :store_unavailable)}
        end
    end
  end

  defp reset_ops(instance, tenant_id, window) do
    stored_key = Keys.quota_usage(tenant_id)

    case Store.get(instance, :default, stored_key) do
      {:ok, value} ->
        case decode_row(value) do
          {:ok, {^window, _hooks, _bytes, _warned, _refused, _since}} ->
            {:ok, [{:delete, :default, stored_key}]}

          _other_window ->
            {:ok, []}
        end

      :not_found ->
        {:ok, []}

      {:error, _reason} = error ->
        error
    end
  end

  # A reset that could not commit gives the count back: as it was, or added
  # into the row a charge created meanwhile, whose own crossings are already in
  # `states`, so the taken row's are taken out, and with them what it settled.
  defp restore(instance, {key, hooks, bytes, _warned, _refused, _since} = row) do
    counters = counters_table(instance)

    unless :ets.insert_new(counters, row) do
      :ets.update_counter(counters, key, [{2, hooks}, {3, bytes}])
      :ets.delete(settled_table(instance), key)
      drop_states(instance, row)
    end
  end

  defp drop_states(instance, {{_tenant, window}, _hooks, _bytes, warned, refused, _since}) do
    if warned > 0, do: bump_state(instance, :warning, window, -1)
    if refused > 0, do: bump_state(instance, :exceeded, window, -1)
    :ok
  end

  # A threshold on an increment caps it, so only a decrement carries the floor.
  defp bump_state(instance, kind, window, delta) do
    key = {kind, window}
    op = if delta < 0, do: {2, delta, 0, 0}, else: {2, delta}
    :ets.update_counter(states_table(instance), key, op, {key, 0})
    :ok
  end

  # ── checkpoint ──────────────────────────────────────────────────────────────

  # Each dirty mark is deleted before its row is read, so a charge that lands
  # after the read marks the key again for the next checkpoint. One row per
  # tenant: the window created last when a change of period left two. A key
  # whose row is gone (a refund emptied it) deletes the `q:` row only when that
  # still names its window and the tenant has no other row to write. The flags
  # written are the settled ones, never one only detected.
  defp checkpoint(instance, sync) do
    counters = counters_table(instance)
    dirty = dirty_table(instance)
    keys = :ets.select(dirty, [{{:"$1"}, [], [:"$1"]}])

    {rows, gone} =
      Enum.reduce(keys, {%{}, %{}}, fn {tenant_id, _window} = key, {rows, gone} ->
        :ets.delete(dirty, key)

        case :ets.lookup(counters, key) do
          [row] -> {Map.update(rows, tenant_id, row, &newer(&1, row)), gone}
          [] -> {rows, Map.update(gone, tenant_id, [key], &[key | &1])}
        end
      end)

    with {:ok, deletes} <- gone_ops(instance, Map.drop(gone, Map.keys(rows))),
         puts =
           for(
             {tenant_id, {key, _, _, _, _, _} = row} <- rows,
             do: put_op(tenant_id, row, settled_bits(instance, key))
           ),
         :ok <- Store.write(instance, puts ++ deletes, sync: sync) do
      :ok
    else
      {:error, reason} = error ->
        for key <- keys, do: :ets.insert_new(dirty, {key})

        Ankusa.Telemetry.emit([:quota, :checkpoint_failed], %{rows: length(keys)}, %{
          instance: instance
        })

        Logger.warning(
          "[ankusa] quota checkpoint of #{length(keys)} rows failed, retrying: #{inspect(reason)}"
        )

        error
    end
  end

  defp newer(a, b), do: if(elem(b, 5) > elem(a, 5), do: b, else: a)

  defp gone_ops(_instance, gone) when map_size(gone) == 0, do: {:ok, []}

  defp gone_ops(instance, gone) do
    tenants = Map.keys(gone)

    with {:ok, values} <-
           Store.multi_get(instance, :default, Enum.map(tenants, &Keys.quota_usage/1)) do
      deletes =
        for {tenant_id, {:ok, value}} <- Enum.zip(tenants, values),
            {:ok, {window, _, _, _, _, _}} <- [decode_row(value)],
            {tenant_id, window} in Map.fetch!(gone, tenant_id),
            do: {:delete, :default, Keys.quota_usage(tenant_id)}

      {:ok, deletes}
    end
  end

  defp put_op(tenant_id, {{_tenant, window}, hooks, bytes, _warned, _refused, since}, bits),
    do:
      {:put, :default, Keys.quota_usage(tenant_id),
       encode_row(window, hooks, bytes, bits &&& 1, (bits &&& 2) >>> 1, since)}

  # ── the stored row ──────────────────────────────────────────────────────────

  @doc false
  @spec encode_row(window_id(), non_neg_integer(), non_neg_integer(), 0..255, 0..255, integer()) ::
          binary()
  def encode_row(window, hooks, bytes, warned, refused, counted_since) do
    {period, id} =
      case window do
        {:day, id} -> {0, id}
        {:month, id} -> {1, id}
        :manual -> {2, 0}
      end

    <<@row_version, period::8, id::64, counted_since::64, hooks::64, bytes::64, min(warned, 1)::8,
      min(refused, 1)::8>>
  end

  @doc false
  @spec decode_row(binary()) ::
          {:ok, {window_id(), non_neg_integer(), non_neg_integer(), 0 | 1, 0 | 1, integer()}}
          | :error
  def decode_row(
        <<@row_version, period::8, id::64, counted_since::64, hooks::64, bytes::64, warned::8,
          refused::8>>
      )
      when period in 0..2 and warned in 0..1 and refused in 0..1 do
    window =
      case period do
        0 -> {:day, id}
        1 -> {:month, id}
        2 -> :manual
      end

    {:ok, {window, hooks, bytes, warned, refused, counted_since}}
  end

  def decode_row(_value), do: :error

  # ── boot ────────────────────────────────────────────────────────────────────

  # A row that does not decode is skipped, not fatal: it counts nothing, and the
  # tenant's next checkpoint overwrites it. A stored flag is settled: detected
  # and announced (or in need of no announcement).
  defp load(instance, counters, states, settled) do
    %{lo: lo, hi: hi} = Keys.family(:quota_usage)

    result =
      Store.fold(instance, :quota_usage, {lo, hi}, :ok, fn key, value, :ok ->
        tenant_id = Keys.decode_quota_usage(key)

        case decode_row(value) do
          {:ok, {window, hooks, bytes, warned, refused, since}} ->
            :ets.insert(counters, {{tenant_id, window}, hooks, bytes, warned, refused, since})
            if warned == 1, do: count_state(states, :warning, window)
            if refused == 1, do: count_state(states, :exceeded, window)
            bits = warned ||| refused <<< 1
            if bits > 0, do: :ets.insert(settled, {{tenant_id, window}, bits})

          :error ->
            Logger.warning(
              "[ankusa] skipping the stored quota count of tenant #{inspect(tenant_id)}: " <>
                "not a row this version reads"
            )
        end

        {:cont, :ok}
      end)

    case result do
      {:ok, :ok} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp count_state(states, kind, window),
    do: :ets.update_counter(states, {kind, window}, {2, 1}, {{kind, window}, 0})

  # ── sweep ───────────────────────────────────────────────────────────────────

  # Rows of ended windows, 1 000 a step, one step per message so a checkpoint,
  # a reset or a flush is never queued behind a whole pass. The table is fixed
  # for the pass, so a continuation visits every row once while request
  # processes go on writing.
  defp start_sweep(state) do
    instance = state.instance
    now = System.system_time(:millisecond)
    %{id: {:day, today}} = window(:day, now)
    %{id: {:month, month}} = window(:month, now)

    :ets.select_delete(states_table(instance), [
      {{{:_, {:day, :"$1"}}, :_}, [{:<, :"$1", today}], [true]},
      {{{:_, {:month, :"$1"}}, :_}, [{:<, :"$1", month}], [true]}
    ])

    counters = counters_table(instance)
    :ets.safe_fixtable(counters, true)

    first =
      :ets.select(
        counters,
        [
          {{{:_, {:day, :"$1"}}, :_, :_, :_, :_, :_}, [{:<, :"$1", today}],
           [{:element, 1, :"$_"}]},
          {{{:_, {:month, :"$1"}}, :_, :_, :_, :_, :_}, [{:<, :"$1", month}],
           [{:element, 1, :"$_"}]}
        ],
        @sweep_step
      )

    sweep_step(%{state | sweep: {make_ref(), nil, now}}, first, now)
  end

  defp sweep_step(state, :"$end_of_table", _now), do: end_sweep(state)

  defp sweep_step(state, {keys, continuation}, now) do
    case drop_ended(state.instance, keys) do
      :ok when continuation == :"$end_of_table" ->
        end_sweep(state)

      :ok ->
        ref = make_ref()
        send(self(), {:sweep_step, ref})
        %{state | sweep: {ref, continuation, now}}

      {:error, reason} ->
        Logger.warning("[ankusa] quota sweep stopped, retrying next pass: #{inspect(reason)}")
        end_sweep(state)
    end
  end

  defp end_sweep(state) do
    :ets.safe_fixtable(counters_table(state.instance), false)
    %{state | sweep: nil}
  end

  # The store rows first: a step that cannot delete them keeps the memory rows,
  # and the next pass tries again.
  defp drop_ended(instance, keys) do
    gone = Enum.group_by(keys, &elem(&1, 0))

    with {:ok, deletes} <- gone_ops(instance, gone),
         :ok <- Store.write(instance, deletes) do
      counters = counters_table(instance)
      dirty = dirty_table(instance)
      settled = settled_table(instance)

      for key <- keys do
        :ets.delete(counters, key)
        :ets.delete(dirty, key)
        :ets.delete(settled, key)
      end

      :ok
    end
  end

  defp ended?({:day, day}, now), do: day < div(now, @day_ms)

  defp ended?({:month, month}, now) do
    {:month, current} = window(:month, now).id
    month < current
  end

  defp ended?(:manual, _now), do: false

  # ── ETS ─────────────────────────────────────────────────────────────────────

  defp new_table(name),
    do:
      :ets.new(name, [
        :set,
        :public,
        :named_table,
        read_concurrency: true,
        write_concurrency: true
      ])

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp counters_table(instance), do: :"ankusa_quota_counters_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp dirty_table(instance), do: :"ankusa_quota_dirty_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp states_table(instance), do: :"ankusa_quota_states_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp settled_table(instance), do: :"ankusa_quota_settled_#{instance}"
end
