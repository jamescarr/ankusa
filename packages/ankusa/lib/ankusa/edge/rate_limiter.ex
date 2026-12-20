defmodule Ankusa.Edge.RateLimiter do
  @moduledoc """
  Ingest admission, enforced in this node's memory. Two layers, in the order a
  request meets them:

  ## Before the body is read: CPU protection

  Charged by `Ankusa.Edge.Router` after the source is looked up and before a
  byte of the body is read, so none of them depends on verification and a forged
  flood is refused cheaply. They protect this node, they are not a quota.

    * `rate_limits.per_ip` — hooks per second per client address
      (`hit_ip/2`). The address is `Ankusa.Net.ClientIP`'s, with
      `routes.trusted_proxies` deciding whose `X-Forwarded-For` is believed; an
      IPv6 address counts as its `/64`. Addresses hash into a fixed 2^20 buckets
      with a per-boot salt, so the table has a hard ceiling however many
      addresses a flood invents.
    * `rate_limits.node` — hooks per second for the whole node (`hit_node/1`).
    * `rate_limits.sources.default.bytes_per_second` — a body-bytes-per-second
      ceiling per source (`hit_source_bytes/3`), 100 MB/s unless changed. It is
      charged with the declared `Content-Length`; a body with no declared length
      is charged when it has been read.

  A denial is `429` with `Retry-After`; `pre_read/4` says which one answered.

  ## After verification: the tenant's quota

  A limit is `%{rate: number, burst: pos_integer}`: `rate` is hooks per second
  (fractions are allowed — `0.5` means one every two seconds) and `burst` is the
  most hooks admitted back to back. It may also carry:

    * `bytes_per_second`, `burst_bytes` — body bytes, charged with the hook
      (`burst_bytes` defaults to one second's worth and needs
      `bytes_per_second`). A body bigger than `burst_bytes` is admitted only
      into a full bucket and empties it.
    * `max_body_bytes` — the biggest body this tenant may send, at most the
      instance's `max_body_bytes` (`body_limit/2`; the router answers `413`).
    * `max_queue`, `max_queue_bytes` — how many hooks and body bytes the tenant
      may hold in this node's batchers at once, buffered and in flight
      (`acquire_queue/3`, `release_queue/2`). Past either is
      `429 tenant_overload`, never the global `503 overload`, so one tenant
      filling its share cannot starve the rest.
    * `quota` — a period quota on top of the rate (ADR 0007 §1, §2):
      `%{period: :day | :month | :manual, hooks: pos_integer, bytes:
      pos_integer, on_exceed: :reject | :quarantine, warn_percent: 1..99}`, at
      least one of `hooks` and `bytes`; `warn_percent` (default 80) is where a
      capped dimension's count is announced as a warning (ADR 0007 §9). Counted
      by `Ankusa.Edge.Quota` once the buckets admitted the
      hook (`Ankusa.Edge.Fleet`); past it the hook is `429 quota_exceeded`
      under `on_exceed: :reject` (the default), and held in the tenant's `hold`
      share and answered `202` under `on_exceed: :quarantine`
      (`Ankusa.Edge.Hold`), which needs `wal: :disk` or `:dual`. A config limit
      and an override may carry one (in JSON, `{"period": "day", "hooks": 3,
      "on_exceed": "quarantine"}`). Under `rate_limits.scope: :fleet` the
      fleet store counts it, once for every edge node (`fleet_quota/3`).
    * `hold` — the tenant's share of the quarantine pen's policy class (ADR
      0007 §1, §5): `%{max_hooks: pos_integer, max_bytes: pos_integer, days:
      1..365, rate: number, burst: pos_integer}`, each optional. A key left out
      is the node's (`quarantine.hold_max_hooks`, `hold_max_bytes`,
      `retention_days`, `hold_rate`, `hold_burst`); `hold_share/2` merges the
      two, and is what a hold of the tenant is given (`Ankusa.Edge.Hold`).

  Limits come from three places, in precedence order (the first one found
  applies *whole*; its keys do not merge with the next's):

    1. a runtime override set through the admin API (`PUT
       /v1/tenants/:tenant/rate-limit`), persisted to this node's `Ankusa.Store`
       and node-local, exactly like `Ankusa.SourceStore.Persistent`'s sources
       (or shared by the fleet, see "Overrides in a fleet" below).
       Its rate keys are `r:<tenant>` and its quota and hold `p:<tenant>` (ADR
       0007 §7), so a release that predates quotas still reads the rate keys.
       The tenant's suspension (`Ankusa.Tenant.Suspension`) is kept in the same
       `p:` row, and this process owns its table and makes its writes too;
    2. `rate_limits.tenants[tenant]`;
    3. `rate_limits.default`.

  A write that changes nothing does nothing (ADR 0007 §8): a `put_override/4`
  of the limit already in force, or a suspension `put` of the mode and reason
  already in force, writes no store row and no audit row and resets no bucket,
  so a control plane that reconciles on a timer hands nobody a fresh burst.
  `put_overrides/3` sets or deletes up to 1 000 tenants' overrides in one
  synced batch with one `rate_limit.bulk` audit row, all of them or none.
  `page/4` lists the overrides and the config's tenants in name order, a page at
  a time, from an ordered index of the override tenants kept beside the
  overrides table, so a page costs its own size whatever the number of
  overrides (the config's tenants, a list the operator wrote, are sorted per
  page).

  No limit at all (`default: nil` with no tenant entry, the default config)
  means unlimited. There is no "unlimited" value — exempt a single tenant from a
  default by giving it a high limit. A tenant-carrying URL scheme
  (`Ankusa.RouteResolver.TenantPath`) lets the sender name the tenant, so
  `validate_config!/1` refuses it without a `default`.

  A hook that clears the hook bucket and is then denied on bytes has spent its
  hook token; a forged request spends none of these, because the tenant charge
  comes after verification.

  ## Enforcement

  One ETS row per bucket holds its GCRA theoretical arrival time, and `hit/3`
  and friends update it with a compare-and-swap (`:ets.select_replace/2`), so
  concurrent requests on one bucket can never overshoot the limit. A denial
  writes nothing. The rows are spread over 16 tables, a bucket in the one its
  key hashes to (`:erlang.phash2(tenant, 16)`; a tenant's hook and byte buckets
  share one). Rows whose TAT has passed are a full bucket — identical to having
  no row — so a periodic sweep deletes them, which also bounds memory when the
  route resolver lets senders mint tenant ids. Each tick sweeps one shard, in
  turn, every 3.75 s, so a table of a million rows is never scanned whole in
  one tick.

  Queue occupancy is two counters per tenant (`:ets.update_counter/4`: charge,
  compare, undo on refusal), held only while records are in flight and deleted
  at zero, so the table is bounded by the batchers' own caps.

  The tables live on the edge node and nowhere else: with the default
  `rate_limits.scope: :node` a fleet of N edge nodes admits up to N × the limit,
  and an override set against one node's admin port is that node's alone.
  `rate_limits.scope: :fleet` moves the tenant's buckets (hooks and bytes) and
  its quota's count into `fleet.store` (`Ankusa.Edge.Fleet`, `fleet_charges/3`,
  `fleet_quota/3`), so the fleet admits one limit and counts one quota; this
  node's buckets and count then only answer when the store cannot. The override
  is read from this node's tables (see "Overrides in a fleet" below), and
  `per_ip`, `node` and `sources` stay per node under either scope: they protect
  this node's CPU, they are not a quota. Per-tenant queue limits cover the
  group-commit batcher (`wal: disk`); `wal: none` publishes inside the request
  and has no queue.

  ## Overrides in a fleet

  With `rate_limits.overrides: :node` (the default) an override and a
  suspension are this node's: set them on every node. With `:fleet` they live
  in `fleet.store` (ADR 0007 §10), one record per tenant (`{"limit": …,
  "suspension": …}`), and every edge node mirrors them into the tables it
  already reads on the request path (`Ankusa.Edge.PolicySync`, which calls
  `apply_remote/2`). A write (`put_override/4`, `delete_override/3`,
  `put_overrides/3`, a suspension's `put` and `delete`) is then a dual write:
  its audit row pending, one `policy_put_many` into the store (1 000 ms at
  most), then the row's finish. A write the store does not take is
  `{:error, :store_unavailable}`, changes nothing and leaves no audit row. A
  write it takes is applied to this node's tables at once and to the others'
  within about a second; the `r:` and `p:` rows are then this node's cache of
  the fleet's records, written unsynced, which it serves at boot until the
  store answers. A suspension's `revision` is the version the store gave its
  write. A suspension write's pending row carries the hashes of the
  suspension before and after it, without its revision, so a write this node
  did not see finish (it died between the store's answer and the row's
  finish) is settled from the fleet's state once this node has loaded it, and
  announced (`Ankusa.Lifecycle.reconcile/2`).

  A tenant's record is written whole from this node's copy, so the write is
  conditional on that copy being current: each tenant's entry carries the
  version this node's mirror is current to (`Ankusa.Edge.PolicySync.version/1`)
  or, when higher, the version of this node's own last write to the tenant in
  the last minute, and the store refuses it if the tenant changed above that.
  When another node's change got in ahead of a write, this node applies the
  records the store answered, as `apply_remote/2` applies a read of the
  changes, remembers their versions as it remembers its own writes, and runs
  the write again from its first line over them, once: a limit written here
  over a suspension written there keeps both. A re-run that finds nothing left
  to change answers as an unchanged write does, with no audit row. A write
  that conflicts again is `{:error, {:conflict, tenants}}` (the tenants
  sorted; `409 policy_conflict` on the admin API): nothing changed on any
  node, no audit row, and a warning logged; read the tenants again and repeat
  it. A bulk write is all or nothing, its retry too. A node whose mirror is
  not loaded writes nothing: `{:error, :store_unavailable}`.

  A node writes only what it has read whole. A record it reads from the store
  (a page of the changes, the boot load, or a conflict's answer) that has a
  part it cannot take marks the tenant *unreadable* here: a limit it cannot
  parse or that its configuration cannot hold (`quota.on_exceed: quarantine`
  on `wal: :none`), a suspension it cannot parse or that carries a key other
  than `mode`, `reason`, `since` and `revision`, a key other than `limit` and
  `suspension`, or a record that is not a JSON object. It applies the parts it
  can, as before, so what it enforces does not change, but a write for a
  marked tenant (any of the five, alone or in a bulk write) is refused before
  the store is called: `{:error, {:unreadable, tenants}}` (sorted; `409
  policy_unreadable` on the admin API), with nothing written, no audit row and
  no retry, because the same call on this node cannot succeed. A write that
  changes nothing here answers as unchanged, as before. The mark is held in
  memory at the version of the record that set it: a later read of the tenant
  at that version or above that takes whole (a rewritten record, a deleted
  one) clears it, a read below it changes nothing, and a record skipped as
  older than this node's own write neither sets nor clears it. The boot load
  reads every record, so a restart finds the same marks. A tenant's erase
  deletes the record whole: its `delete_override/3` and
  `Ankusa.Tenant.Suspension.delete/3` pass `overwrite_unreadable: true`, and
  it drops the mark (ADR 0007 §10).
  """

  use GenServer

  require Logger

  alias Ankusa.Audit
  alias Ankusa.Audit.Context
  alias Ankusa.Config
  alias Ankusa.Edge.PolicySync
  alias Ankusa.Lifecycle
  alias Ankusa.Net
  alias Ankusa.Net.ClientIP
  alias Ankusa.Store
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Suspension

  @type limit :: %{
          required(:rate) => number(),
          required(:burst) => pos_integer(),
          optional(:bytes_per_second) => number(),
          optional(:burst_bytes) => pos_integer(),
          optional(:max_body_bytes) => pos_integer(),
          optional(:max_queue) => pos_integer(),
          optional(:max_queue_bytes) => pos_integer(),
          optional(:quota) => Ankusa.Edge.Quota.quota(),
          optional(:hold) => hold()
        }

  @typedoc "A limit's `hold` (ADR 0007 §1): each key optional, the node's when absent."
  @type hold :: %{
          optional(:max_hooks) => pos_integer(),
          optional(:max_bytes) => pos_integer(),
          optional(:days) => 1..365,
          optional(:rate) => number(),
          optional(:burst) => pos_integer()
        }

  @typedoc "What `hold_share/2` answers: a `hold` with every key filled in."
  @type hold_share :: %{
          max_hooks: pos_integer(),
          max_bytes: pos_integer(),
          days: 1..365,
          rate: number(),
          burst: pos_integer()
        }
  @type source :: :override | :config | :default
  @type denied :: {:error, {:rate_limited, pos_integer()}}

  @typedoc "What `acquire_queue/3` hands back: pass it to `release_queue/2`. `nil` is nothing counted."
  @type lease :: {String.t(), non_neg_integer()} | nil

  @optional_keys [:bytes_per_second, :burst_bytes, :max_body_bytes, :max_queue, :max_queue_bytes]

  # A bulk write is one synced batch and one audit row: at most this many
  # tenants, so the batch and the row stay bounded.
  @max_bulk 1_000
  # A bulk write waits for its audit commit (`Ankusa.Audit`'s own call allows
  # 15 s), so its call to this process allows longer than that.
  @bulk_call_timeout 20_000

  # Under `rate_limits.overrides: :fleet`: what one write may wait on the fleet
  # store, and how long this node remembers the version of a write it made, so
  # a page of changes read before the write cannot undo it here.
  @policy_timeout_ms 1_000
  @recent_ms 60_000

  # The calls that write overrides or suspensions: under `:fleet` each is run
  # again, once, over a conflict's answer (`handle_call/3`).
  @writes [:put, :delete, :put_many, :suspend, :resume]

  # What an override stores beside its rate keys, in `p:<tenant>` (ADR 0007 §7):
  # `r:<tenant>` keeps exactly the keys a release without quotas parses.
  @policy_keys [:quota, :hold]
  @limit_keys [:rate, :burst | @optional_keys] ++ @policy_keys

  @quota_keys [:period, :hooks, :bytes, :on_exceed, :warn_percent]
  @quota_periods [:day, :month, :manual]
  @quota_on_exceed [:reject, :quarantine]
  @hold_keys [:max_hooks, :max_bytes, :days, :rate, :burst]

  # JSON's names for them: a quota or hold from the admin API never mints an atom.
  @quota_key_names Map.new(@quota_keys, &{Atom.to_string(&1), &1})
  @quota_period_names Map.new(@quota_periods, &{Atom.to_string(&1), &1})
  @quota_on_exceed_names Map.new(@quota_on_exceed, &{Atom.to_string(&1), &1})
  @hold_key_names Map.new(@hold_keys, &{Atom.to_string(&1), &1})

  # The per-IP table's ceiling: addresses hash into this many buckets.
  @ip_buckets 1_048_576

  # The buckets are `@shards` tables; a tick sweeps one, so each is swept once
  # per `@sweep_ms`.
  @shards 16
  @sweep_ms 60_000
  @sweep_tick_ms div(@sweep_ms, @shards)

  # A tenant over its queue share clears as its own commits finish.
  @tenant_overload_retry_ms 1_000

  # ── process ─────────────────────────────────────────────────────────────────

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :rate_limiter))
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.fetch!(opts, :instance)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    config = Ankusa.config(instance)

    :ets.new(overrides_table(instance), [
      :named_table,
      :protected,
      :set,
      read_concurrency: true
    ])

    # `{tenant}`, one row per override, in name order: what `page/4` walks, so a
    # page of the listing never reads the whole overrides table. Written with
    # the overrides table and nowhere else (`put_row/3`, `drop_row/2`).
    :ets.new(index_table(instance), [
      :named_table,
      :protected,
      :ordered_set,
      read_concurrency: true
    ])

    # What the per-IP limiter reads on every request, once, at boot: the parsed
    # `routes.trusted_proxies` and the salt that makes bucket collisions
    # unchoosable from outside.
    settings =
      :ets.new(settings_table(instance), [
        :named_table,
        :protected,
        :set,
        read_concurrency: true
      ])

    proxies =
      for cidr <- config.routes.trusted_proxies,
          {:ok, parsed} <- [Net.parse_cidr(cidr)],
          do: parsed

    :ets.insert(settings, {:settings, :crypto.strong_rand_bytes(8), proxies})

    # `{tenant, suspension}`, one row per suspended tenant: what ingest reads
    # with one lookup (`Ankusa.Tenant.Suspension.mode/2`).
    suspensions =
      :ets.new(Suspension.table(instance), [
        :named_table,
        :protected,
        :set,
        read_concurrency: true
      ])

    # `:public`, because every request process runs `hit/3`'s compare-and-swap
    # against one — that is the whole point of the CAS. The table ids are a
    # tuple in `:persistent_term`, written here and never on the request path:
    # a request finds its shard without a name lookup.
    tables =
      for _shard <- 1..@shards do
        :ets.new(:ankusa_rate_buckets, [
          :public,
          :set,
          read_concurrency: true,
          write_concurrency: true
        ])
      end

    :persistent_term.put({__MODULE__, :buckets, instance}, List.to_tuple(tables))

    # `{tenant, queued_hooks, queued_bytes}`, updated by the request processes.
    :ets.new(queue_table(instance), [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    case load_persisted(instance) do
      :ok ->
        timer = Process.send_after(self(), :sweep, @sweep_tick_ms)

        # The highest suspension revision this node has handed out: the next
        # write takes one above it, whatever the clock says.
        revision = :ets.foldl(fn {_t, %{revision: r}}, acc -> max(r, acc) end, 0, suspensions)

        {:ok,
         %{
           instance: instance,
           config: config,
           shard: 0,
           timer: timer,
           revision: revision,
           policy: policy_store(config),
           recent: %{},
           # `%{tenant => version}`: the tenants whose fleet record this node
           # cannot read whole, at the version that set each (ADR 0007 §10).
           unreadable: %{}
         }}

      {:error, reason} ->
        {:stop, {:rate_limits_load_failed, reason}}
    end
  end

  # Crash reports print the state; the config is the whole instance config,
  # sink options and all.
  @impl true
  def format_status(%{state: %{config: _} = state} = status),
    do: %{status | state: %{state | config: :redacted}}

  def format_status(status), do: status

  @impl true
  def handle_info(:sweep, %{instance: instance, shard: shard, timer: timer} = state) do
    # A tick sent by hand (a test) must not leave a second timer chain running.
    Process.cancel_timer(timer)
    sweep(instance, shard)

    {:noreply,
     %{
       state
       | shard: rem(shard + 1, @shards),
         timer: Process.send_after(self(), :sweep, @sweep_tick_ms),
         recent: prune_recent(state.recent)
     }}
  end

  defp prune_recent(recent) when map_size(recent) == 0, do: recent

  defp prune_recent(recent) do
    horizon = System.monotonic_time(:millisecond) - @recent_ms
    Map.reject(recent, fn {_tenant, {_version, at}} -> at < horizon end)
  end

  # A row with `tat <= now` is a full bucket: dropping it admits exactly what
  # keeping it would. One shard, so a tick's work is a sixteenth of the table.
  @doc false
  @spec sweep(atom(), non_neg_integer()) :: non_neg_integer()
  def sweep(instance, shard) do
    now = System.monotonic_time()

    :ets.select_delete(bucket_table(instance, shard), [
      {{:_, :"$1"}, [{:"=<", :"$1", now}], [true]}
    ])
  end

  # ── config validation ───────────────────────────────────────────────────────

  @doc """
  Validate the `rate_limits` section of a config, raising `ArgumentError` on the
  first problem. Called on every node and role at boot, so a typo fails the
  boot rather than the first limited hook.

  A config whose route resolver is `Ankusa.RouteResolver.TenantPath` must set a
  `rate_limits.default`: the URL names the tenant, so without one every tenant
  the config does not list is unlimited.
  """
  @spec validate_config!(Config.t()) :: :ok
  def validate_config!(%Config{rate_limits: rate_limits} = config) do
    %{default: default, tenants: tenants} = rate_limits

    unless is_map(tenants) do
      raise ArgumentError,
            "rate_limits.tenants must be a map of tenant id to limit, got #{inspect(tenants)}"
    end

    Enum.each(tenants, fn {tenant, limit} ->
      unless Ankusa.ClaimCheck.Ref.valid_tenant?(tenant) do
        raise ArgumentError,
              "rate_limits.tenants: tenant id #{inspect(tenant)} must match [A-Za-z0-9_-]{1,64}"
      end

      validate_limit!(limit, "rate_limits.tenants.#{tenant}", config)
    end)

    if default != nil, do: validate_limit!(default, "rate_limits.default", config)

    validate_hook_limit!(rate_limits.per_ip, "rate_limits.per_ip")
    validate_hook_limit!(rate_limits.node, "rate_limits.node")
    validate_sources!(rate_limits.sources)
    validate_tenant_path!(config)
    validate_overrides!(config)

    :ok
  end

  # Where the runtime overrides and suspensions live. `:fleet` keeps them in
  # `fleet.store`, which must implement the policy callbacks of
  # `Ankusa.RateLimiter.Store` (they are optional: a store written for the
  # quota and the claim alone may not).
  defp validate_overrides!(%Config{rate_limits: %{overrides: :node}}), do: :ok

  defp validate_overrides!(%Config{rate_limits: %{overrides: :fleet}, fleet: fleet}) do
    unless policy_store?(fleet.store) do
      raise ArgumentError,
            "rate_limits.overrides: :fleet needs a fleet.store that implements the " <>
              "policy callbacks of Ankusa.RateLimiter.Store"
    end

    :ok
  end

  defp validate_overrides!(%Config{rate_limits: %{overrides: other}}) do
    raise ArgumentError, "rate_limits.overrides must be :node or :fleet, got #{inspect(other)}"
  end

  defp policy_store?({store, _opts}) when is_atom(store),
    do: Code.ensure_loaded?(store) and function_exported?(store, :policy_put_many, 3)

  defp policy_store?(_store), do: false

  # The fleet store that holds the overrides, `nil` when they are this node's.
  defp policy_store(%Config{rate_limits: %{overrides: :fleet}, fleet: %{store: {store, _}}}),
    do: store

  defp policy_store(_config), do: nil

  defp validate_limit!(limit, name, config) when is_map(limit) do
    keys = Map.keys(limit)

    if :rate in keys and :burst in keys and Enum.all?(keys, &(&1 in @limit_keys)) do
      with :ok <- check_values(limit.rate, limit.burst),
           :ok <- check_optional(limit, config.max_body_bytes),
           :ok <- check_quota(limit),
           :ok <- check_hold(limit),
           :ok <- check_node(limit, config) do
        :ok
      else
        {:error, message} -> raise ArgumentError, "#{name}.#{message}"
      end
    else
      raise ArgumentError, bad_limit(name, limit)
    end
  end

  defp validate_limit!(value, name, _config), do: raise(ArgumentError, bad_limit(name, value))

  defp bad_limit(name, value) do
    optional = Enum.map_join(@optional_keys ++ @policy_keys, ", ", &inspect/1)

    "#{name} must be a map with :rate and :burst and, optionally, #{optional}, " <>
      "got #{inspect(value)}"
  end

  # `per_ip` and `node` are hooks-per-second limits and nothing more.
  defp validate_hook_limit!(nil, _name), do: :ok

  defp validate_hook_limit!(limit, name) when is_map(limit) do
    case Enum.sort(Map.keys(limit)) do
      [:burst, :rate] ->
        case check_values(limit.rate, limit.burst) do
          :ok -> :ok
          {:error, message} -> raise ArgumentError, "#{name}.#{message}"
        end

      _ ->
        raise ArgumentError,
              "#{name} must be a map with exactly :rate and :burst, got #{inspect(limit)}"
    end
  end

  defp validate_hook_limit!(value, name) do
    raise ArgumentError,
          "#{name} must be a map with exactly :rate and :burst, got #{inspect(value)}"
  end

  defp validate_sources!(sources) when is_map(sources) do
    case Map.keys(sources) -- [:default] do
      [] ->
        :ok

      [key | _] ->
        raise ArgumentError,
              "rate_limits.sources: unknown key #{inspect(key)}; only :default is supported"
    end

    case Map.get(sources, :default) do
      nil -> :ok
      limit when is_map(limit) -> validate_source_limit!(limit)
      other -> raise ArgumentError, bad_source_limit(other)
    end
  end

  defp validate_sources!(other) do
    raise ArgumentError, "rate_limits.sources must be a map, got #{inspect(other)}"
  end

  defp validate_source_limit!(limit) do
    keys = Map.keys(limit)

    if :bytes_per_second in keys and Enum.all?(keys, &(&1 in [:bytes_per_second, :burst_bytes])) do
      case check_optional(limit, nil) do
        :ok -> :ok
        {:error, message} -> raise ArgumentError, "rate_limits.sources.default.#{message}"
      end
    else
      raise ArgumentError, bad_source_limit(limit)
    end
  end

  defp bad_source_limit(value) do
    "rate_limits.sources.default must be nil or a map with :bytes_per_second and, " <>
      "optionally, :burst_bytes, got #{inspect(value)}"
  end

  defp validate_tenant_path!(%Config{
         route_resolver: {Ankusa.RouteResolver.TenantPath, _},
         rate_limits: %{default: nil}
       }) do
    raise ArgumentError,
          "rate_limits.default is required with routing: tenant_path " <>
            "(Ankusa.RouteResolver.TenantPath): the URL names the tenant, so any tenant " <>
            "the config does not list would have no limit at all"
  end

  defp validate_tenant_path!(_config), do: :ok

  # Shared by the config validator and the JSON parser, so both accept exactly
  # the same limits.
  defp check_values(rate, burst) do
    cond do
      not (is_number(rate) and rate > 0) ->
        {:error, "rate must be a number greater than 0, got #{inspect(rate)}"}

      not (is_integer(burst) and burst >= 1) ->
        {:error, "burst must be an integer of at least 1, got #{inspect(burst)}"}

      true ->
        :ok
    end
  end

  # The optional keys that are present, in a fixed order. `max_body_bytes` is
  # `nil` for a limit with no instance to compare against.
  defp check_optional(limit, max_body_bytes) do
    Enum.find_value(@optional_keys, :ok, fn key ->
      case Map.fetch(limit, key) do
        {:ok, value} -> optional_error(key, value, limit, max_body_bytes)
        :error -> nil
      end
    end)
  end

  defp optional_error(:bytes_per_second, value, _limit, _max) do
    unless is_number(value) and value > 0,
      do: {:error, "bytes_per_second must be a number greater than 0, got #{inspect(value)}"}
  end

  defp optional_error(:burst_bytes, value, limit, _max) do
    cond do
      not (is_integer(value) and value >= 1) ->
        {:error, "burst_bytes must be an integer of at least 1, got #{inspect(value)}"}

      not Map.has_key?(limit, :bytes_per_second) ->
        {:error, "burst_bytes needs bytes_per_second"}

      true ->
        nil
    end
  end

  defp optional_error(:max_body_bytes, value, _limit, max) do
    unless is_integer(value) and value >= 1 and (max == nil or value <= max) do
      ceiling = if max, do: " and at most the instance's max_body_bytes (#{max})", else: ""

      {:error, "max_body_bytes must be an integer of at least 1#{ceiling}, got #{inspect(value)}"}
    end
  end

  defp optional_error(key, value, _limit, _max) when key in [:max_queue, :max_queue_bytes] do
    unless is_integer(value) and value >= 1,
      do: {:error, "#{key} must be an integer of at least 1, got #{inspect(value)}"}
  end

  # A limit's quota (ADR 0007 §1): atom keys and an atom `period`, which is what
  # a config holds and what `parse_limit/2` makes of JSON's. One set of
  # messages for the boot and the admin API.
  defp check_quota(%{quota: quota}) do
    with :ok <- quota_shape(quota),
         :ok <- quota_period(quota),
         :ok <- quota_counts(quota),
         :ok <- quota_on_exceed(quota) do
      quota_warn_percent(quota)
    end
  end

  defp check_quota(_limit), do: :ok

  # A limit's hold (ADR 0007 §1): atom keys, each optional, so `%{}` is a hold
  # of the node's values. One set of messages for the boot and the admin API.
  defp check_hold(%{hold: hold}) when is_map(hold) do
    case hold |> Map.keys() |> Enum.reject(&(&1 in @hold_keys)) |> Enum.sort() do
      [] -> Enum.find_value(@hold_keys, :ok, &hold_error(&1, hold))
      [key | _] -> {:error, "hold: unknown field #{field_name(key)}"}
    end
  end

  defp check_hold(%{hold: hold}), do: {:error, "hold must be a map, got #{inspect(hold)}"}
  defp check_hold(_limit), do: :ok

  defp hold_error(key, hold) do
    case Map.fetch(hold, key) do
      {:ok, value} ->
        unless hold_value?(key, value),
          do: {:error, "hold.#{key} #{hold_rule(key)}, got #{inspect(value)}"}

      :error ->
        nil
    end
  end

  defp hold_value?(:days, value), do: is_integer(value) and value >= 1 and value <= 365
  defp hold_value?(:rate, value), do: is_number(value) and value > 0
  defp hold_value?(_key, value), do: is_integer(value) and value >= 1

  defp hold_rule(:days), do: "must be an integer from 1 to 365"
  defp hold_rule(:rate), do: "must be a positive number"
  defp hold_rule(_key), do: "must be an integer of at least 1"

  # What the node a limit runs on must offer. A hold needs a queue writer to
  # release it through, and `wal: :none` runs none (ADR 0007 §5).
  defp check_node(%{quota: %{on_exceed: :quarantine}}, %Config{wal: :none}),
    do: {:error, "quota.on_exceed: quarantine needs wal.type disk or dual"}

  defp check_node(_limit, _config), do: :ok

  defp quota_shape(quota) when is_map(quota) do
    case quota |> Map.keys() |> Enum.reject(&(&1 in @quota_keys)) |> Enum.sort() do
      [] -> :ok
      [key | _] -> {:error, "quota: unknown field #{field_name(key)}"}
    end
  end

  defp quota_shape(quota), do: {:error, "quota must be a map, got #{inspect(quota)}"}

  defp field_name(key) when is_atom(key), do: inspect(Atom.to_string(key))
  defp field_name(key), do: inspect(key)

  defp quota_period(%{period: period}) when period in @quota_periods, do: :ok

  defp quota_period(quota) do
    {:error,
     "quota.period must be one of day, month, manual, got #{inspect(Map.get(quota, :period))}"}
  end

  defp quota_counts(quota) when not is_map_key(quota, :hooks) and not is_map_key(quota, :bytes),
    do: {:error, "quota needs at least one of hooks and bytes"}

  defp quota_counts(quota) do
    Enum.find_value([:hooks, :bytes], :ok, fn key ->
      case Map.fetch(quota, key) do
        {:ok, value} when is_integer(value) and value >= 1 ->
          nil

        {:ok, value} ->
          {:error, "quota.#{key} must be an integer of at least 1, got #{inspect(value)}"}

        :error ->
          nil
      end
    end)
  end

  # Absent is `:reject`: a default is never written into the limit.
  defp quota_on_exceed(%{on_exceed: on_exceed}) when on_exceed not in @quota_on_exceed,
    do: {:error, "quota.on_exceed must be one of reject, quarantine, got #{inspect(on_exceed)}"}

  defp quota_on_exceed(_quota), do: :ok

  # Absent is 80, applied by its readers (`Ankusa.Edge.Quota.warning?/3`).
  defp quota_warn_percent(%{warn_percent: percent})
       when not is_integer(percent) or percent < 1 or percent > 99,
       do: {:error, "quota.warn_percent must be an integer from 1 to 99, got #{inspect(percent)}"}

  defp quota_warn_percent(_quota), do: :ok

  # ── limits ──────────────────────────────────────────────────────────────────

  @doc """
  Parse a limit from JSON-shaped attrs (`%{"rate" => …, "burst" => …}` plus any
  of the optional keys, `quota` and `hold`, atom keys accepted). `rate` and
  `burst` are required; neither is inferred. `max_body_bytes` is the
  instance's, the ceiling a tenant's `max_body_bytes` may not pass. A JSON
  quota (`%{"period" => "day", "hooks" => 3}`) and hold (`%{"max_hooks" =>
  2}`) become the config's shape (`%{period: :day, hooks: 3}`, `%{max_hooks:
  2}`), checked with ADR 0007 §1's messages.
  """
  @spec parse_limit(term(), pos_integer()) :: {:ok, limit()} | {:error, :invalid, String.t()}
  def parse_limit(attrs, max_body_bytes) when is_map(attrs) do
    attrs =
      Map.new(attrs, fn
        {key, value} when is_atom(key) -> {Atom.to_string(key), value}
        {key, value} -> {key, value}
      end)

    with :ok <- check_known_keys(attrs),
         {:ok, rate} <- fetch_key(attrs, "rate"),
         {:ok, burst} <- fetch_key(attrs, "burst"),
         :ok <- check_values(rate, burst),
         limit =
           %{rate: rate, burst: burst}
           |> with_optional(attrs)
           |> with_quota(attrs)
           |> with_hold(attrs),
         :ok <- check_optional(limit, max_body_bytes),
         :ok <- check_quota(limit),
         :ok <- check_hold(limit) do
      {:ok, limit}
    else
      {:error, message} -> {:error, :invalid, message}
    end
  end

  def parse_limit(_attrs, _max_body_bytes), do: {:error, :invalid, "body must be a JSON object"}

  defp with_optional(limit, attrs) do
    Enum.reduce(@optional_keys, limit, fn key, acc ->
      case Map.fetch(attrs, Atom.to_string(key)) do
        {:ok, value} -> Map.put(acc, key, value)
        :error -> acc
      end
    end)
  end

  defp with_quota(limit, %{"quota" => quota}), do: Map.put(limit, :quota, quota_from_json(quota))
  defp with_quota(limit, _attrs), do: limit

  # Atom keys and an atom period. A name this release does not know is left as
  # it came, so `check_quota/1` names it in its message.
  defp quota_from_json(quota) when is_map(quota) do
    Map.new(quota, fn {key, value} ->
      key = json_key(key, @quota_key_names)
      {key, quota_value_from_json(key, value)}
    end)
  end

  defp quota_from_json(quota), do: quota

  defp with_hold(limit, %{"hold" => hold}), do: Map.put(limit, :hold, hold_from_json(hold))
  defp with_hold(limit, _attrs), do: limit

  # Atom keys; an unknown name is left for `check_hold/1` to name.
  defp hold_from_json(hold) when is_map(hold),
    do: Map.new(hold, fn {key, value} -> {json_key(key, @hold_key_names), value} end)

  defp hold_from_json(hold), do: hold

  defp json_key(key, names) when is_binary(key), do: Map.get(names, key, key)
  defp json_key(key, _names), do: key

  defp quota_value_from_json(:period, value) when is_binary(value),
    do: Map.get(@quota_period_names, value, value)

  defp quota_value_from_json(:on_exceed, value) when is_binary(value),
    do: Map.get(@quota_on_exceed_names, value, value)

  defp quota_value_from_json(_key, value), do: value

  defp check_known_keys(attrs) do
    known = Enum.map(@limit_keys, &Atom.to_string/1)

    case attrs |> Map.keys() |> Enum.reject(&(&1 in known)) |> Enum.sort() do
      [] -> :ok
      [key | _] -> {:error, "unknown field #{inspect(key)}"}
    end
  end

  defp fetch_key(attrs, key) do
    case Map.fetch(attrs, key) do
      {:ok, value} -> {:ok, value}
      :error -> {:error, "#{key} is required"}
    end
  end

  @doc """
  The limit that applies to `tenant_id` on this node, with where it came from.
  `{nil, :none}` means unlimited.
  """
  @spec effective(atom(), String.t()) :: {limit(), source()} | {nil, :none}
  def effective(instance, tenant_id) do
    case :ets.lookup(overrides_table(instance), tenant_id) do
      [{^tenant_id, limit}] ->
        {limit, :override}

      [] ->
        %{default: default, tenants: tenants} = Ankusa.config(instance).rate_limits

        case Map.fetch(tenants, tenant_id) do
          {:ok, limit} -> {limit, :config}
          :error when default == nil -> {nil, :none}
          :error -> {default, :default}
        end
    end
  end

  @doc """
  The share a hold of `tenant_id` is given on this node (ADR 0007 §1, §5): the
  effective limit's `hold` over the node's `quarantine.hold_max_hooks`,
  `quarantine.hold_max_bytes`, `quarantine.retention_days` (as `days`),
  `quarantine.hold_rate` and `quarantine.hold_burst`. A tenant with no limit,
  or a limit with no `hold`, gets the node's five. Reads this node's tables
  and config only; what `Ankusa.Edge.Hold.put/4` takes as its `share`.
  """
  @spec hold_share(atom(), String.t()) :: hold_share()
  def hold_share(instance, tenant_id) do
    %{quarantine: quarantine} = Ankusa.config(instance)

    node = %{
      max_hooks: quarantine.hold_max_hooks,
      max_bytes: quarantine.hold_max_bytes,
      days: quarantine.retention_days,
      rate: quarantine.hold_rate,
      burst: quarantine.hold_burst
    }

    case effective(instance, tenant_id) do
      {%{hold: hold}, _source} -> Map.merge(node, hold)
      _no_hold -> node
    end
  end

  @doc """
  One page of the limits this node knows, in tenant name order: the runtime
  overrides merged with the config's tenants (an override wins), plus the
  configured default. `after_tenant` is the last tenant of the previous page
  (`nil` for the first); `limit` is the page's size. `next` is the page's last
  tenant when more follow, `nil` on the last page.

  `only` (a list of tenants, or `nil` for all) limits the page to those
  tenants, as a tenant-limited caller of the admin API is limited. The
  overrides are read from an ordered index, so a page costs its own size, not
  the number of overrides.
  """
  @spec page(atom(), String.t() | nil, pos_integer(), [String.t()] | nil) :: %{
          default: limit() | nil,
          tenants: [{String.t(), limit(), :override | :config}],
          next: String.t() | nil
        }
  def page(instance, after_tenant, limit, only \\ nil) when is_integer(limit) and limit > 0 do
    %{default: default, tenants: configured} = Ankusa.config(instance).rate_limits

    {entries, rest} =
      instance |> gather(after_tenant, limit + 1, configured, only, []) |> Enum.split(limit)

    next = if rest != [], do: entries |> List.last() |> elem(0)
    %{default: default, tenants: entries, next: next}
  end

  # `n` entries after `cursor`, in name order. A name whose limit is gone by
  # the time it is read (an override deleted meanwhile, or a tenant of `only`
  # with no limit of its own) is skipped and the walk goes on past it, so a
  # page is short only at the end.
  defp gather(instance, cursor, n, configured, only, acc) do
    want = n - length(acc)
    names = names_after(instance, cursor, want, configured, only)
    acc = acc ++ Enum.flat_map(names, &page_entry(instance, &1, configured))

    if length(names) < want or length(acc) >= n,
      do: acc,
      else: gather(instance, List.last(names), n, configured, only, acc)
  end

  defp names_after(instance, cursor, n, configured, nil) do
    instance
    |> index_after(cursor, n)
    |> merge_names(configured |> Map.keys() |> sorted_after(cursor, n))
    |> Enum.take(n)
  end

  defp names_after(_instance, cursor, n, _configured, only), do: sorted_after(only, cursor, n)

  defp sorted_after(names, cursor, n) do
    names
    |> Enum.filter(&(cursor == nil or &1 > cursor))
    |> Enum.sort()
    |> Enum.dedup()
    |> Enum.take(n)
  end

  # `:ets.next/2` on an ordered set answers the next key whether or not
  # `cursor` is still in the table.
  defp index_after(instance, cursor, n) do
    table = index_table(instance)
    first = if cursor == nil, do: :ets.first(table), else: :ets.next(table, cursor)
    walk_index(table, first, n, [])
  end

  defp walk_index(_table, :"$end_of_table", _n, acc), do: Enum.reverse(acc)
  defp walk_index(_table, _key, 0, acc), do: Enum.reverse(acc)

  defp walk_index(table, key, n, acc),
    do: walk_index(table, :ets.next(table, key), n - 1, [key | acc])

  # Two sorted lists of names as one, each name once.
  defp merge_names([a | as], [b | _] = bs) when a < b, do: [a | merge_names(as, bs)]
  defp merge_names([a | _] = as, [b | bs]) when a > b, do: [b | merge_names(as, bs)]
  defp merge_names([a | as], [_b | bs]), do: [a | merge_names(as, bs)]
  defp merge_names(as, []), do: as
  defp merge_names([], bs), do: bs

  defp page_entry(instance, tenant, configured) do
    case :ets.lookup(overrides_table(instance), tenant) do
      [{^tenant, limit}] ->
        [{tenant, limit, :override}]

      [] ->
        case Map.fetch(configured, tenant) do
          {:ok, limit} -> [{tenant, limit, :config}]
          :error -> []
        end
    end
  end

  @doc """
  Charge one hook of `bytes` body bytes to `tenant_id`'s buckets. `:ok` admits
  it; a denial carries how long the client should wait, in milliseconds. The
  byte bucket is charged only when the limit has `bytes_per_second`; `bytes`
  defaults to `0` (a hook-count charge only).
  """
  @spec hit(atom(), String.t(), non_neg_integer()) :: :ok | denied()
  def hit(instance, tenant_id, bytes \\ 0) do
    case effective(instance, tenant_id) do
      {nil, :none} -> :ok
      {limit, _source} -> hit_limit(instance, tenant_id, limit, bytes)
    end
  end

  @doc """
  `hit/3` against a `limit` the caller already read with `effective/2`: one
  hook of `bytes` body bytes charged to `tenant_id`'s hook bucket, then to its
  byte bucket when the limit has `bytes_per_second`. The quota, if the limit
  carries one, is not charged here (`Ankusa.Edge.Fleet` charges it next).
  """
  @spec hit_limit(atom(), String.t(), limit(), non_neg_integer()) :: :ok | denied()
  def hit_limit(instance, tenant_id, limit, bytes) do
    table = table_for(instance, tenant_id)

    with :ok <- charge(table, tenant_id, limit.rate, limit.burst, 1) do
      hit_bytes(table, tenant_id, limit, bytes)
    end
  end

  defp hit_bytes(table, tenant_id, %{bytes_per_second: rate} = limit, bytes) when bytes > 0,
    do: charge(table, {:bytes, tenant_id}, rate, burst_bytes(limit), bytes)

  defp hit_bytes(_table, _tenant_id, _limit, _bytes), do: :ok

  # Without a `burst_bytes`, one second's worth.
  defp burst_bytes(%{burst_bytes: burst}), do: burst
  defp burst_bytes(%{bytes_per_second: rate}), do: max(1, ceil(rate))

  @doc """
  The buckets `hit/3` would charge for one hook of `bytes` body bytes, as
  `Ankusa.RateLimiter.Store` charges (GCRA increment and capacity in
  microseconds) — `[]` when the tenant has no limit. Reads the effective limit
  on this node and charges nothing.
  """
  @spec fleet_charges(atom(), String.t(), non_neg_integer()) ::
          [Ankusa.RateLimiter.Store.charge()]
  def fleet_charges(instance, tenant_id, bytes) do
    case effective(instance, tenant_id) do
      {nil, :none} ->
        []

      {limit, _source} ->
        {increment, capacity} = gcra(1_000_000, limit.rate, limit.burst, 1)
        hooks = {:hooks, tenant_id, increment, capacity}

        case limit do
          %{bytes_per_second: rate} when bytes > 0 ->
            {increment, capacity} = gcra(1_000_000, rate, burst_bytes(limit), bytes)
            [hooks, {:bytes, tenant_id, increment, capacity}]

          _ ->
            [hooks]
        end
    end
  end

  @doc """
  The quota charge `Ankusa.Edge.Fleet` sends the fleet store with one hook of
  `bytes` body bytes (`c:Ankusa.RateLimiter.Store.hit/5`, ADR 0007 §10), with
  the quota it was built from: one hook and its bytes against the count of the
  current window of the tenant's quota. `nil` when the effective limit has no
  quota. Reads the effective limit on this node and charges nothing.
  """
  @spec fleet_quota(atom(), String.t(), non_neg_integer()) ::
          {Ankusa.RateLimiter.Store.quota_charge(), Ankusa.Edge.Quota.quota()} | nil
  def fleet_quota(instance, tenant_id, bytes) do
    case effective(instance, tenant_id) do
      {%{quota: quota}, _source} ->
        {Ankusa.Edge.Quota.fleet_charge(tenant_id, quota, bytes), quota}

      _no_quota ->
        nil
    end
  end

  @doc """
  The biggest body `tenant_id` may send, when its limit sets `max_body_bytes`
  (otherwise `nil`: the instance's `max_body_bytes` alone applies).
  """
  @spec body_limit(atom(), String.t()) :: pos_integer() | nil
  def body_limit(instance, tenant_id) do
    case effective(instance, tenant_id) do
      {%{max_body_bytes: max}, _source} -> max
      _ -> nil
    end
  end

  # ── before the body: per IP, per node, per source ───────────────────────────

  @doc """
  The checks that run before a request's body is read: the client's address
  (`rate_limits.per_ip`), then the node (`rate_limits.node`), then the source's
  declared `bytes` (`rate_limits.sources`; `nil` is a body with no declared
  length, charged later with `hit_source_bytes/3`). The first to refuse answers,
  with the scope that did and how long to wait in milliseconds. An address
  refused here has not touched the node's bucket.
  """
  @spec pre_read(atom(), Plug.Conn.t(), String.t(), non_neg_integer() | nil) ::
          :ok | {:error, {:ip | :node | :source, pos_integer()}}
  def pre_read(instance, %Plug.Conn{} = conn, source_id, declared) do
    with :ok <- scoped(hit_ip(instance, conn), :ip),
         :ok <- scoped(hit_node(instance), :node) do
      scoped(hit_source_bytes(instance, source_id, declared || 0), :source)
    end
  end

  defp scoped(:ok, _scope), do: :ok
  defp scoped({:error, {:rate_limited, ms}}, scope), do: {:error, {scope, ms}}

  @doc "Charge one hook to the client address's bucket (`rate_limits.per_ip`)."
  @spec hit_ip(atom(), Plug.Conn.t()) :: :ok | denied()
  def hit_ip(instance, %Plug.Conn{} = conn) do
    case Ankusa.config(instance).rate_limits.per_ip do
      nil ->
        :ok

      %{rate: rate, burst: burst} ->
        [{:settings, salt, proxies}] = :ets.lookup(settings_table(instance), :settings)

        case client_address(conn, proxies) do
          nil ->
            :ok

          ip ->
            bucket = :erlang.phash2({salt, ip_prefix(ip)}, @ip_buckets)
            key = {:ip, bucket}
            charge(table_for(instance, key), key, rate, burst, 1)
        end
    end
  end

  # A chain this node cannot account for charges the peer's own address (the
  # proxy pays for what it forwards): `ClientIP.resolve/2` with no trusted
  # proxies is the peer. No peer at all is nothing to charge.
  defp client_address(conn, proxies) do
    with :error <- ClientIP.resolve(conn, proxies),
         :error <- ClientIP.resolve(conn, []) do
      nil
    else
      {:ok, ip} -> ip
    end
  end

  # An IPv6 customer holds a /64, not one address.
  defp ip_prefix({a, b, c, d, _e, _f, _g, _h}), do: {:v6, a, b, c, d}
  defp ip_prefix(ip), do: ip

  @doc "Charge one hook to the node's bucket (`rate_limits.node`)."
  @spec hit_node(atom()) :: :ok | denied()
  def hit_node(instance) do
    case Ankusa.config(instance).rate_limits.node do
      nil -> :ok
      %{rate: rate, burst: burst} -> charge(table_for(instance, :node), :node, rate, burst, 1)
    end
  end

  @doc """
  Charge `bytes` of body to `source_id`'s bucket
  (`rate_limits.sources.default.bytes_per_second`).
  """
  @spec hit_source_bytes(atom(), String.t(), non_neg_integer()) :: :ok | denied()
  def hit_source_bytes(instance, source_id, bytes) when bytes > 0 do
    case Ankusa.config(instance).rate_limits.sources do
      %{default: %{bytes_per_second: rate} = source} ->
        charge(
          table_for(instance, {:src, source_id}),
          {:src, source_id},
          rate,
          burst_bytes(source),
          bytes
        )

      _ ->
        :ok
    end
  end

  def hit_source_bytes(_instance, _source_id, _bytes), do: :ok

  # ── the tenant's share of the batchers ──────────────────────────────────────

  @doc """
  Count one hook of `bytes` body bytes against `tenant_id`'s queue share, when
  its limit sets `max_queue` or `max_queue_bytes`. Returns a lease to hand back
  to `release_queue/2` once the batcher has answered, or
  `{:error, {:tenant_overload, retry_after_ms}}` with nothing counted.

  As in the batcher itself, a hook bigger than `max_queue_bytes` on its own is
  admitted when the tenant holds nothing else.
  """
  @spec acquire_queue(atom(), String.t(), non_neg_integer()) ::
          {:ok, lease()} | {:error, {:tenant_overload, pos_integer()}}
  def acquire_queue(instance, tenant_id, bytes) do
    case effective(instance, tenant_id) do
      {limit, _source}
      when is_map_key(limit, :max_queue) or is_map_key(limit, :max_queue_bytes) ->
        reserve(queue_table(instance), tenant_id, bytes, limit)

      _ ->
        {:ok, nil}
    end
  end

  # Charge first, compare, undo on refusal: two racers at the edge of the limit
  # see different counts, so exactly one of them is over it.
  defp reserve(table, tenant_id, bytes, limit) do
    [count, held] =
      :ets.update_counter(table, tenant_id, [{2, 1}, {3, bytes}], {tenant_id, 0, 0})

    if count > Map.get(limit, :max_queue, count) or
         (count > 1 and held > Map.get(limit, :max_queue_bytes, held)) do
      unreserve(table, tenant_id, bytes)
      {:error, {:tenant_overload, @tenant_overload_retry_ms}}
    else
      {:ok, {tenant_id, bytes}}
    end
  end

  @doc "Give back what `acquire_queue/3` counted. Safe to call with `nil`."
  @spec release_queue(atom(), lease()) :: :ok
  def release_queue(_instance, nil), do: :ok

  def release_queue(instance, {tenant_id, bytes}),
    do: unreserve(queue_table(instance), tenant_id, bytes)

  @doc """
  What `tenant_id` holds in this node's batchers right now, as
  `acquire_queue/3` counted it: `%{hooks: n, bytes: n}`. Counted only while
  the tenant's limit sets `max_queue` or `max_queue_bytes`, so a tenant without
  either reads zeros, as does a limiter that is restarting. One ETS lookup.
  """
  @spec queue_held(atom(), String.t()) :: %{hooks: non_neg_integer(), bytes: non_neg_integer()}
  def queue_held(instance, tenant_id) do
    case :ets.lookup(queue_table(instance), tenant_id) do
      [{^tenant_id, hooks, bytes}] -> %{hooks: hooks, bytes: bytes}
      [] -> %{hooks: 0, bytes: 0}
    end
  rescue
    ArgumentError -> %{hooks: 0, bytes: 0}
  end

  # Counters never go below zero (a limiter that restarted while hooks were in
  # flight has no row for them), and a row at zero is deleted. A charge racing
  # the delete recreates the row, since `reserve/4` supplies a default.
  defp unreserve(table, tenant_id, bytes) do
    :ets.update_counter(table, tenant_id, [{2, -1, 0, 0}, {3, -bytes, 0, 0}])
    :ets.select_delete(table, [{{tenant_id, 0, 0}, [], [true]}])
    :ok
  rescue
    # No row, or the table went away with its instance: nothing is counted.
    ArgumentError -> :ok
  end

  # ── buckets ─────────────────────────────────────────────────────────────────

  # `cost` units against a bucket refilling `rate` units per second with room for
  # `burst` of them. A cost bigger than the whole bucket is clamped to it, so it
  # is admitted only into a full bucket (and empties it) rather than never.
  defp charge(table, key, rate, burst, cost) do
    {increment, capacity} =
      gcra(System.convert_time_unit(1, :second, :native), rate, burst, cost)

    hit_bucket(table, key, increment, capacity)
  end

  # The GCRA parameters for `cost` units against a bucket refilling `rate` units
  # a second with room for `burst`, in a clock of `units_per_second`: the cost's
  # increment (clamped to the bucket) and the bucket's capacity.
  @doc false
  def gcra(units_per_second, rate, burst, cost) do
    interval = max(1, round(units_per_second / rate))
    capacity = interval * burst
    {min(cost * interval, capacity), capacity}
  end

  # A bucket lives in the shard its key hashes to. A tenant's hook bucket
  # (`tenant_id`) and byte bucket (`{:bytes, tenant_id}`) are looked up by the
  # tenant alone, so they share one table; every other key hashes as itself.
  @doc false
  @spec bucket_shard(term()) :: non_neg_integer()
  def bucket_shard(key), do: :erlang.phash2(key, @shards)

  @doc false
  @spec bucket_table(atom(), non_neg_integer()) :: :ets.tid()
  def bucket_table(instance, shard),
    do: elem(:persistent_term.get({__MODULE__, :buckets, instance}), shard)

  defp table_for(instance, key), do: bucket_table(instance, bucket_shard(key))

  # GCRA: a bucket is described by its theoretical arrival time. The next charge
  # is `increment` after that, and it is early — denied — if arriving then would
  # put the bucket more than `capacity` ahead of now. Equivalent to a token
  # bucket with `capacity` room, without ever storing tokens.
  #
  # Every update is a compare-and-swap on the row read, so two concurrent hits
  # on one bucket either both count or one retries: they can never both write.
  @doc false
  def hit_bucket(table, key, increment, capacity) do
    now = System.monotonic_time()

    case :ets.lookup(table, key) do
      [] ->
        # A fresh bucket always admits: `increment <= capacity`.
        if :ets.insert_new(table, {key, now + increment}),
          do: :ok,
          else: hit_bucket(table, key, increment, capacity)

      [{^key, tat} = old] ->
        new_tat = max(tat, now) + increment
        allow_at = new_tat - capacity

        cond do
          now < allow_at ->
            {:error, {:rate_limited, retry_after_ms(allow_at - now)}}

          :ets.select_replace(table, [{old, [], [{:const, {key, new_tat}}]}]) == 1 ->
            :ok

          # Lost the race, or the sweeper deleted the row between the lookup and
          # the swap: re-read and try again.
          true ->
            hit_bucket(table, key, increment, capacity)
        end
    end
  end

  defp retry_after_ms(native) do
    micro = System.convert_time_unit(native, :native, :microsecond)
    max(1, div(micro + 999, 1000))
  end

  # A tenant's buckets: its hooks and its bytes, here and in the fleet store.
  defp reset_buckets(instance, tenant_id) do
    reset_local_buckets(instance, tenant_id)
    Ankusa.Edge.Fleet.reset_tenants(instance, [tenant_id])
  end

  defp reset_local_buckets(instance, tenant_id) do
    table = table_for(instance, tenant_id)
    :ets.delete(table, tenant_id)
    :ets.delete(table, {:bytes, tenant_id})
  end

  # ── overrides ───────────────────────────────────────────────────────────────

  @doc """
  Set `tenant_id`'s runtime override, resetting its buckets on success: without
  the reset a raised limit would stay blocked until the old limit's accumulated
  debt drained. The override replaces the tenant's limit whole, optional keys
  included. A limit equal to the override in force changes nothing: no store
  write, no audit row, no bucket reset. Options: `audit:`, the
  `Ankusa.Audit.Context` of the change.

  Under `rate_limits.overrides: :fleet`, a write another node's change to the
  tenant got in ahead of is made again over that change, once;
  `{:error, {:conflict, [tenant]}}` when the tenant changed again meanwhile:
  nothing changed. `{:error, {:unreadable, [tenant]}}` when this node cannot
  read the tenant's stored record whole: nothing changed, and the same call on
  this node cannot succeed (see "Overrides in a fleet").
  """
  @spec put_override(atom(), term(), term(), keyword()) ::
          {:ok, limit()}
          | {:error, :invalid, String.t()}
          | {:error, :store_unavailable}
          | {:error, {:conflict | :unreadable, [String.t()]}}
  def put_override(instance, tenant_id, attrs, opts \\ []) do
    if Ankusa.ClaimCheck.Ref.valid_tenant?(tenant_id) do
      config = Ankusa.config(instance)

      with {:ok, limit} <- parse_limit(attrs, config.max_body_bytes),
           :ok <- node_allows(limit, config) do
        GenServer.call(
          Ankusa.via(instance, :rate_limiter),
          {:put, tenant_id, limit, Context.from_opts(opts)}
        )
      end
    else
      {:error, :invalid, "tenant #{inspect(tenant_id)} must match [A-Za-z0-9_-]{1,64}"}
    end
  end

  defp node_allows(limit, config) do
    case check_node(limit, config) do
      :ok -> :ok
      {:error, message} -> {:error, :invalid, message}
    end
  end

  @doc """
  Remove `tenant_id`'s runtime override, so the config's limit applies again.
  Resets the buckets too, for the same reason a `put` does. Options: `audit:`;
  `overwrite_unreadable: true`, which only a tenant's erase passes, writes the
  tenant even when this node cannot read its stored record whole (the erase
  removes that record next). Under `rate_limits.overrides: :fleet`,
  `{:error, {:conflict, [tenant]}}` and `{:error, {:unreadable, [tenant]}}` as
  `put_override/4` answers them.
  """
  @spec delete_override(atom(), term(), keyword()) ::
          :ok
          | {:error, :not_found}
          | {:error, :store_unavailable}
          | {:error, {:conflict | :unreadable, [String.t()]}}
  def delete_override(instance, tenant_id, opts \\ []) do
    GenServer.call(
      Ankusa.via(instance, :rate_limiter),
      {:delete, tenant_id, Context.from_opts(opts),
       Keyword.get(opts, :overwrite_unreadable, false)}
    )
  end

  @doc """
  Set or delete the runtime overrides of up to 1 000 tenants at once.
  `entries` is `[{tenant, attrs | nil}]`: `attrs` is a limit as
  `put_override/4` takes it, `nil` deletes the tenant's override.

  Every entry is checked first, in tenant order, and the first that is not
  valid fails the call with nothing applied: `{:error, :invalid, tenant,
  message}` (`tenant` is `nil` when the call itself is refused: more than 1 000
  entries). The entries that change something are then one synced batch with
  one `rate_limit.bulk` audit row (its `detail`: how many were put and deleted,
  and their tenants), and only those tenants' buckets are reset. An entry
  equal to the override in force, or a delete of a tenant without one, is
  `unchanged`; a call that changes nothing writes nothing. Options: `audit:`.

  Under `rate_limits.overrides: :fleet` the write is all or nothing in the
  fleet store too: when another node changed any of the tenants it changes
  since this node read them, the whole call is made again over those changes,
  once, and when they changed again meanwhile it is
  `{:error, {:conflict, tenants}}` (those tenants, sorted) and none of them is
  written. When this node cannot read the stored record of any tenant it
  changes whole, it is `{:error, {:unreadable, tenants}}` (those tenants,
  sorted), before the store is called, and none of them is written.
  """
  @spec put_overrides(atom(), [{term(), term()}], keyword()) ::
          {:ok,
           %{put: non_neg_integer(), deleted: non_neg_integer(), unchanged: non_neg_integer()}}
          | {:error, :invalid, String.t() | nil, String.t()}
          | {:error, :store_unavailable | :audit_backlog}
          | {:error, {:conflict | :unreadable, [String.t()]}}
  def put_overrides(instance, entries, opts \\ []) when is_list(entries) do
    if length(entries) > @max_bulk do
      {:error, :invalid, nil, "at most #{@max_bulk} tenants per call"}
    else
      with {:ok, parsed} <- parse_entries(entries, Ankusa.config(instance)),
           {:ok, counts, changed} <-
             GenServer.call(
               Ankusa.via(instance, :rate_limiter),
               {:put_many, parsed, Context.from_opts(opts)},
               @bulk_call_timeout
             ) do
        # In the caller, not the limiter: one fleet store call per tenant.
        Ankusa.Edge.Fleet.reset_tenants(instance, changed)
        {:ok, counts}
      end
    end
  end

  defp parse_entries(entries, config) do
    entries
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.reduce_while({:ok, [], nil}, fn {tenant, attrs}, {:ok, acc, last} ->
      case parse_entry(tenant, attrs, last, config) do
        {:ok, entry} -> {:cont, {:ok, [entry | acc], tenant}}
        {:error, message} -> {:halt, {:error, :invalid, tenant, message}}
      end
    end)
    |> case do
      {:ok, parsed, _last} -> {:ok, Enum.reverse(parsed)}
      {:error, :invalid, _tenant, _message} = invalid -> invalid
    end
  end

  defp parse_entry(tenant, attrs, last, config) do
    cond do
      not Ankusa.ClaimCheck.Ref.valid_tenant?(tenant) ->
        {:error, "tenant #{inspect(tenant)} must match [A-Za-z0-9_-]{1,64}"}

      tenant == last ->
        {:error, "tenant appears more than once"}

      attrs == nil ->
        {:ok, {tenant, nil}}

      not is_map(attrs) ->
        {:error, "limit must be a JSON object or null"}

      true ->
        with {:ok, limit} <- parse_limit(attrs, config.max_body_bytes),
             :ok <- node_allows(limit, config) do
          {:ok, {tenant, limit}}
        else
          {:error, :invalid, message} -> {:error, message}
        end
    end
  end

  # The writes. Under `rate_limits.overrides: :fleet` a write another node's
  # change got in ahead of is `{:conflict, tenants, state}` out of `write/2`,
  # with the store's answered records already applied here and their versions
  # in `recent` (`apply_conflict/2`), so the same request run again from its
  # first line is built over them and is conditional on them; a second
  # conflict is the caller's (ADR 0007 §10).
  @impl true
  def handle_call(request, _from, state) when elem(request, 0) in @writes do
    with {:conflict, _tenants, state} <- write(request, state),
         {:conflict, tenants, state} <- write(request, state) do
      {:reply, {:error, {:conflict, tenants}}, state}
    end
  end

  def handle_call({:apply_remote, entries}, _from, state) do
    {:reply, :ok, apply_records(state, entries)}
  end

  def handle_call(:unreadable, _from, state), do: {:reply, state.unreadable, state}

  def handle_call({:forget_unreadable, tenant}, _from, state),
    do: {:reply, :ok, %{state | unreadable: Map.delete(state.unreadable, tenant)}}

  defp write({:put, tenant_id, limit, context}, state) do
    case override(state.instance, tenant_id) do
      # The limit in force: nothing to write, nothing to audit, no bucket to
      # reset (ADR 0007 §8).
      ^limit ->
        {:reply, {:ok, limit}, state}

      before ->
        attrs = %{
          action: "rate_limit.put",
          tenant: tenant_id,
          resource: tenant_id,
          before_hash: Audit.digest(state.instance, before),
          after_hash: Audit.digest(state.instance, limit),
          detail: limit_detail(limit)
        }

        case write_overrides(state, context, attrs, [{tenant_id, limit}]) do
          {:ok, state} ->
            reset_buckets(state.instance, tenant_id)
            {:reply, {:ok, limit}, state}

          {:conflict, _tenants, _state} = conflict ->
            conflict

          {:error, {:unreadable, _tenants}} = refused ->
            {:reply, refused, state}

          {:error, reason} ->
            Logger.error("[ankusa] could not persist rate limits: #{inspect(reason)}")
            {:reply, {:error, :store_unavailable}, state}
        end
    end
  end

  defp write({:delete, tenant_id, context, overwrite?}, state) do
    case override(state.instance, tenant_id) do
      nil ->
        {:reply, {:error, :not_found}, state}

      current ->
        attrs = %{
          action: "rate_limit.delete",
          tenant: tenant_id,
          resource: tenant_id,
          before_hash: Audit.digest(state.instance, current),
          detail: limit_detail(current)
        }

        case write_overrides(state, context, attrs, [{tenant_id, nil}], overwrite?) do
          {:ok, state} ->
            reset_buckets(state.instance, tenant_id)
            {:reply, :ok, state}

          {:conflict, _tenants, _state} = conflict ->
            conflict

          {:error, {:unreadable, _tenants}} = refused ->
            {:reply, refused, state}

          {:error, reason} ->
            Logger.error("[ankusa] could not persist rate limits: #{inspect(reason)}")
            {:reply, {:error, :store_unavailable}, state}
        end
    end
  end

  # `put_overrides/3`, parsed: the entries that change something, in one synced
  # batch with one audit row; the tables change only once it is durable.
  defp write({:put_many, entries, context}, state) do
    %{instance: instance} = state

    {changes, unchanged} =
      Enum.reduce(entries, {[], 0}, fn {tenant, limit}, {changes, unchanged} ->
        case override(instance, tenant) do
          ^limit -> {changes, unchanged + 1}
          before -> {[{tenant, before, limit} | changes], unchanged}
        end
      end)

    changes = Enum.reverse(changes)
    {deletes, puts} = Enum.split_with(changes, fn {_tenant, _before, limit} -> limit == nil end)
    counts = %{put: length(puts), deleted: length(deletes), unchanged: unchanged}

    case commit_many(state, context, changes, puts, deletes) do
      {:ok, state} ->
        Enum.each(changes, fn {tenant, _before, _limit} ->
          reset_local_buckets(instance, tenant)
        end)

        {:reply, {:ok, counts, Enum.map(changes, &elem(&1, 0))}, state}

      {:error, :audit_backlog} = refused ->
        {:reply, refused, state}

      {:error, {:unreadable, _tenants}} = refused ->
        {:reply, refused, state}

      {:conflict, _tenants, _state} = conflict ->
        conflict

      {:error, reason} ->
        Logger.error("[ankusa] could not persist rate limits: #{inspect(reason)}")
        {:reply, {:error, :store_unavailable}, state}
    end
  end

  # ── suspensions ─────────────────────────────────────────────────────────────

  # `Ankusa.Tenant.Suspension.put/4`, parsed: set or change. `since` is kept
  # from a suspension in force; the row and its `tenant.suspend` audit row are
  # one synced batch, and the table changes only once it is durable. The mode
  # and reason already in force change nothing: no row, no audit row, no new
  # revision (ADR 0007 §8).
  defp write({:suspend, tenant_id, %{mode: mode, reason: reason}, context}, state) do
    case Suspension.get(state.instance, tenant_id) do
      %{mode: ^mode, reason: ^reason} = current -> {:reply, {:ok, current}, state}
      before -> suspend(state, tenant_id, mode, reason, before, context)
    end
  end

  defp write({:resume, tenant_id, context, overwrite?}, %{policy: store} = state)
       when store != nil do
    %{instance: instance} = state

    case Suspension.get(instance, tenant_id) do
      nil ->
        {:reply, {:error, :not_found}, state}

      current ->
        attrs = %{
          action: "tenant.resume",
          tenant: tenant_id,
          resource: tenant_id,
          before_hash: Suspension.digest(instance, current)
        }

        finish = fn [{_tenant, _limit, nil}], [version] ->
          Map.merge(
            %{result: "ok", revision: version},
            published(instance, fn -> %{"tenant" => tenant_id} end)
          )
        end

        changes = [{tenant_id, override(instance, tenant_id), nil}]

        case fleet_commit(state, context, attrs, changes, finish, overwrite?) do
          {:ok, state, [version]} ->
            {:reply, :ok, %{state | revision: max(state.revision, version)}}

          {:conflict, _tenants, _state} = conflict ->
            conflict

          {:error, _reason} = error ->
            {:reply, error, state}
        end
    end
  end

  defp write({:resume, tenant_id, context, _overwrite?}, state) do
    %{instance: instance} = state

    case Suspension.get(instance, tenant_id) do
      nil ->
        {:reply, {:error, :not_found}, state}

      current ->
        revision = next_revision(state, current)

        attrs =
          Map.merge(
            %{
              action: "tenant.resume",
              tenant: tenant_id,
              resource: tenant_id,
              before_hash: Audit.digest(instance, current),
              revision: revision
            },
            Lifecycle.outbox(instance, fn -> %{"tenant" => tenant_id} end)
          )

        ops = [policy_op(tenant_id, override_policy(instance, tenant_id), nil)]

        case suspension_commit(instance, context, attrs, ops) do
          :ok ->
            :ets.delete(Suspension.table(instance), tenant_id)
            {:reply, :ok, %{state | revision: revision}}

          {:error, _reason} = error ->
            {:reply, error, state}
        end
    end
  end

  # Under `rate_limits.overrides: :fleet` the store's version of the write is
  # its revision (ADR 0007 §6), known once the store answered: the pending row
  # has none, and its finish carries the revision and the event's entity. The
  # pending row's hashes leave the revision out, so a reconciliation can match
  # them against the suspension the fleet holds (`Ankusa.Lifecycle.reconcile/2`).
  defp suspend(%{policy: store} = state, tenant_id, mode, reason, before, context)
       when store != nil do
    %{instance: instance} = state

    suspension = %{
      mode: mode,
      reason: reason,
      since: if(before, do: before.since, else: System.os_time(:millisecond)),
      revision: nil
    }

    attrs = %{
      action: "tenant.suspend",
      tenant: tenant_id,
      resource: tenant_id,
      before_hash: Suspension.digest(instance, before),
      after_hash: Suspension.digest(instance, suspension),
      detail: %{"mode" => Atom.to_string(mode), "reason" => reason}
    }

    finish = fn [{_tenant, _limit, applied}], [version] ->
      Map.merge(
        %{result: "ok", revision: version},
        published(instance, fn -> Suspension.event(tenant_id, applied) end)
      )
    end

    changes = [{tenant_id, override(instance, tenant_id), suspension}]

    case fleet_commit(state, context, attrs, changes, finish) do
      {:ok, state, [version]} ->
        {:reply, {:ok, %{suspension | revision: version}},
         %{state | revision: max(state.revision, version)}}

      {:conflict, _tenants, _state} = conflict ->
        conflict

      {:error, _reason} = error ->
        {:reply, error, state}
    end
  end

  defp suspend(%{instance: instance} = state, tenant_id, mode, reason, before, context) do
    revision = next_revision(state, before)

    suspension = %{
      mode: mode,
      reason: reason,
      since: if(before, do: before.since, else: System.os_time(:millisecond)),
      revision: revision
    }

    attrs =
      Map.merge(
        %{
          action: "tenant.suspend",
          tenant: tenant_id,
          resource: tenant_id,
          before_hash: Audit.digest(instance, before),
          after_hash: Audit.digest(instance, suspension),
          revision: revision,
          detail: %{"mode" => Atom.to_string(mode), "reason" => reason}
        },
        Lifecycle.outbox(instance, fn -> Suspension.event(tenant_id, suspension) end)
      )

    ops = [policy_op(tenant_id, override_policy(instance, tenant_id), suspension)]

    case suspension_commit(instance, context, attrs, ops) do
      :ok ->
        :ets.insert(Suspension.table(instance), {tenant_id, suspension})
        {:reply, {:ok, suspension}, %{state | revision: revision}}

      {:error, _reason} = error ->
        {:reply, error, state}
    end
  end

  # ADR 0007 §6: a number higher than the tenant's last, and than any this node
  # handed out, and the write's time when the clock is past both.
  defp next_revision(state, current) do
    last = if current, do: current.revision, else: 0
    max(System.os_time(:millisecond), max(state.revision, last) + 1)
  end

  defp suspension_commit(instance, context, attrs, ops) do
    case Audit.commit(instance, context, attrs, ops) do
      :ok ->
        :ok

      {:error, :audit_backlog} = refused ->
        refused

      {:error, reason} ->
        Logger.error("[ankusa] could not persist a suspension: #{inspect(reason)}")
        {:error, :store_unavailable}
    end
  end

  # The lifecycle entity of a row finished after the fact, flagged so the
  # finish publishes it (`Ankusa.Audit.finish/3`); nothing with lifecycle
  # events off.
  defp published(instance, entity) do
    case Lifecycle.outbox(instance, entity) do
      %{entity: _} = outbox -> Map.put(outbox, :publish, true)
      none -> none
    end
  end

  # ── writing the overrides: this node's store, or the fleet's ────────────────

  # `changes` is `[{tenant, limit | nil}]`: the overrides after the write, each
  # tenant's suspension unchanged. On this node: the rows and the audit row in
  # one synced batch, then the tables. In a fleet: `fleet_commit/6`, which
  # `overwrite?` (an erase's) lets write a tenant this node cannot read whole.
  defp write_overrides(state, context, attrs, changes, overwrite? \\ false)

  defp write_overrides(%{policy: nil, instance: instance} = state, context, attrs, changes, _) do
    ops = Enum.flat_map(changes, fn {tenant, limit} -> override_ops(instance, tenant, limit) end)

    with :ok <- Audit.commit(instance, context, attrs, ops) do
      Enum.each(changes, fn
        {tenant, nil} -> drop_row(instance, tenant)
        {tenant, limit} -> put_row(instance, tenant, limit)
      end)

      {:ok, state}
    end
  end

  defp write_overrides(%{instance: instance} = state, context, attrs, changes, overwrite?) do
    changes =
      for {tenant, limit} <- changes, do: {tenant, limit, Suspension.get(instance, tenant)}

    finish = fn _applied, _versions -> %{result: "ok"} end

    with {:ok, state, _versions} <-
           fleet_commit(state, context, attrs, changes, finish, overwrite?) do
      {:ok, state}
    end
  end

  # Under `rate_limits.overrides: :fleet` a write is a dual write (ADR 0007
  # §10): its audit row pending, one `policy_put_many/3` into the fleet store,
  # then the row's finish (`finish.(applied, versions)` builds its update). The
  # store answers first, so a write it did not take changed nothing anywhere
  # and leaves no row: `{:error, :store_unavailable}`. `changes` is each
  # tenant's whole state after the write, `{tenant, limit | nil, suspension |
  # nil}`; a suspension with no revision takes its write's version. A write it
  # took is applied to this node's tables and cache rows before the row is
  # finished, and remembered, so a page of changes read before it cannot undo
  # it here (`apply_remote/2`).
  #
  # Each entry is conditional on what this node has read (`expected/3`): a
  # tenant another node changed since is `{:conflict, …}` from the store,
  # which wrote nothing, so this write leaves no row. The records the store
  # answered are applied here and their versions remembered
  # (`apply_conflict/2`), and the answer is `{:conflict, tenants, state}`, for
  # `handle_call/3` to run the request again over them. A node whose mirror is
  # not loaded cannot say what its copy is current to, and writes nothing.
  #
  # A tenant whose stored record this node could not read whole (its mark in
  # `unreadable`) would lose what it could not read to this write, which is
  # made from this node's copy: the write is `{:error, {:unreadable, tenants}}`
  # before the store is called, and leaves no row. Only an erase passes
  # `overwrite?`: it removes the record whole next.
  defp fleet_commit(state, context, attrs, changes, finish, overwrite? \\ false) do
    %{instance: instance, policy: store} = state

    with {:ok, mirror} <- mirror_version(instance),
         :ok <- readable(state, changes, overwrite?) do
      entries =
        for {tenant, limit, suspension} <- changes,
            do: {tenant, record_json(limit, suspension), expected(state, tenant, mirror)}

      instance
      |> Audit.record(context, attrs, fn ->
        fleet_put(state, store, changes, entries, finish)
      end)
      |> remember(state, changes)
    end
  end

  defp mirror_version(instance) do
    with :error <- PolicySync.version(instance) do
      Logger.warning(
        "[ankusa] refusing a policy write: this node has not loaded the fleet's " <>
          "policy store, so it cannot say what its copy is current to"
      )

      {:error, :store_unavailable}
    end
  end

  defp readable(_state, _changes, true), do: :ok

  defp readable(%{unreadable: marks}, changes, false) do
    case Enum.sort(for {tenant, _, _} <- changes, is_map_key(marks, tenant), do: tenant) do
      [] ->
        :ok

      tenants ->
        Logger.warning(
          "[ankusa] refusing a policy write: this node cannot read the fleet's records " <>
            "of #{Enum.join(tenants, ", ")} whole, and the write would drop what it " <>
            "could not read; send it to a node that can"
        )

        {:error, {:unreadable, tenants}}
    end
  end

  # The version this node's copy of `tenant` is current to: its mirror's, or
  # the version the store gave this node's own last write to the tenant when
  # that is higher (ADR 0007 §10).
  defp expected(%{recent: recent}, tenant, mirror) do
    case Map.fetch(recent, tenant) do
      {:ok, {written, _at}} -> max(written, mirror)
      :error -> mirror
    end
  end

  defp fleet_put(%{instance: instance}, store, changes, entries, finish) do
    case policy_put_many(store, instance, entries) do
      {:ok, versions} when length(versions) == length(entries) ->
        applied = Enum.zip_with(changes, versions, &versioned/2)
        mirror(instance, applied)
        {{:ok, versions}, finish.(applied, versions)}

      {:conflict, [_ | _] = conflicts} = conflict ->
        tenants = conflicts |> Enum.map(&elem(&1, 0)) |> Enum.sort()

        Logger.warning(
          "[ankusa] the fleet store refused a policy write: another node changed " <>
            "#{Enum.join(tenants, ", ")} since this node read them"
        )

        {conflict, :discard}

      refused ->
        Logger.error("[ankusa] the fleet store did not take a policy write: #{inspect(refused)}")

        {{:error, :store_unavailable}, :discard}
    end
  end

  defp remember(result, state, changes) do
    case result do
      {:ok, versions} ->
        now = System.monotonic_time(:millisecond)

        recent =
          Enum.zip_reduce(changes, versions, state.recent, fn {tenant, _, _}, version, acc ->
            Map.put(acc, tenant, {version, now})
          end)

        {:ok, %{state | recent: recent}, versions}

      {:conflict, conflicts} ->
        tenants = conflicts |> Enum.map(&elem(&1, 0)) |> Enum.sort()
        {:conflict, tenants, apply_conflict(state, conflicts)}

      {:error, _reason} = error ->
        error
    end
  end

  # The records a conflict answered, `[{tenant, json | nil, version}]`, made
  # this node's as a read of the changes is (`apply_records/2`, marks
  # included), and their versions remembered as this node's own writes are:
  # the next write to the tenants is conditional on them (`expected/3`), and a
  # page of changes read before them cannot put an older record back here
  # (`superseded?/3`).
  defp apply_conflict(state, conflicts) do
    state = apply_records(state, conflicts)
    now = System.monotonic_time(:millisecond)

    recent =
      Enum.reduce(conflicts, state.recent, fn {tenant, _json, version}, acc ->
        Map.put(acc, tenant, {version, now})
      end)

    %{state | recent: recent}
  end

  defp policy_put_many(store, instance, entries) do
    store.policy_put_many(instance, entries, @policy_timeout_ms)
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp versioned({tenant, limit, %{revision: nil} = suspension}, version),
    do: {tenant, limit, %{suspension | revision: version}}

  defp versioned({tenant, limit, suspension}, _version), do: {tenant, limit, suspension}

  # A tenant's record in the fleet store (ADR 0007 §10): `nil` when it has
  # neither an override nor a suspension. A suspension's `revision` is kept
  # when it has one (a limit written for a suspended tenant), so every node
  # reads the revision of the write that set it; one written now has none, and
  # its readers take the record's version.
  defp record_json(nil, nil), do: nil

  defp record_json(limit, suspension) do
    JSON.encode!(%{
      "limit" => limit && limit_detail(limit),
      "suspension" => suspension && suspension_json(suspension)
    })
  end

  defp suspension_json(%{revision: nil, mode: mode, reason: reason, since: since}),
    do: %{"mode" => Atom.to_string(mode), "reason" => reason, "since" => since}

  defp suspension_json(suspension), do: Suspension.to_stored(suspension)

  # A record read from the fleet store, as `{limit, suspension, whole?}` over
  # what this node has now: a part this release cannot take (a key it does not
  # know, a quota `wal: :none` cannot hold) is left as it is here, with a
  # warning. `whole?` is `false` when the record holds anything this node did
  # not take (a part left as it is here, a suspension key `to_stored/1` does
  # not write, a key beside `limit` and `suspension`): a write of the tenant
  # from this node's copy would drop it (ADR 0007 §10). `:error` for a record
  # that is not a JSON object.
  defp decode_record(_instance, _tenant, nil, _version, _config), do: {:ok, nil, nil, true}

  defp decode_record(instance, tenant, json, version, config) do
    case JSON.decode(json) do
      {:ok, %{} = record} ->
        {limit, limit_whole?} = decode_limit(instance, tenant, Map.get(record, "limit"), config)

        {suspension, suspension_whole?} =
          decode_suspension(instance, tenant, Map.get(record, "suspension"), version)

        whole? =
          limit_whole? and suspension_whole? and
            known_keys?(tenant, "record", record, ["limit", "suspension"])

        {:ok, limit, suspension, whole?}

      _other ->
        Logger.warning(
          "[ankusa] skipping the fleet's record for tenant #{inspect(tenant)}: not a JSON object"
        )

        :error
    end
  end

  defp decode_limit(_instance, _tenant, nil, _config), do: {nil, true}

  defp decode_limit(instance, tenant, attrs, config) do
    with {:ok, limit} <- parse_limit(attrs, config.max_body_bytes),
         :ok <- node_allows(limit, config) do
      {limit, true}
    else
      {:error, :invalid, message} ->
        Logger.warning(
          "[ankusa] keeping this node's rate limit for tenant #{inspect(tenant)}: " <>
            "the fleet's cannot be applied here: #{message}"
        )

        {override(instance, tenant), false}
    end
  end

  defp decode_suspension(_instance, _tenant, nil, _version), do: {nil, true}

  defp decode_suspension(instance, tenant, stored, version) do
    stored = if is_map(stored), do: Map.put_new(stored, "revision", version), else: stored

    case Suspension.from_stored(stored) do
      {:ok, suspension} ->
        {suspension, known_keys?(tenant, "suspension", stored, Suspension.stored_keys())}

      {:error, why} ->
        Logger.warning(
          "[ankusa] keeping this node's suspension for tenant #{inspect(tenant)}: " <>
            "the fleet's cannot be applied here: #{why}"
        )

        {Suspension.get(instance, tenant), false}
    end
  end

  defp known_keys?(tenant, what, map, known) do
    case Enum.sort(Map.keys(map) -- known) do
      [] ->
        true

      unknown ->
        Logger.warning(
          "[ankusa] the fleet's #{what} for tenant #{inspect(tenant)} has keys this " <>
            "node does not know (#{Enum.join(unknown, ", ")}): it refuses to write the tenant"
        )

        false
    end
  end

  # Tenants' states made this node's: the cache rows in one unsynced batch (the
  # fleet store holds the truth; the rows are what a boot serves until it
  # answers), then the tables the request path reads.
  defp mirror(_instance, []), do: :ok

  defp mirror(instance, applied) do
    ops =
      Enum.flat_map(applied, fn {tenant, limit, suspension} ->
        cache_ops(tenant, limit, suspension)
      end)

    with {:error, reason} <- Store.write(instance, ops) do
      Logger.warning(
        "[ankusa] could not cache the fleet's overrides in this node's store: #{inspect(reason)}"
      )
    end

    Enum.each(applied, fn {tenant, limit, suspension} ->
      if limit, do: put_row(instance, tenant, limit), else: drop_row(instance, tenant)

      if suspension,
        do: :ets.insert(Suspension.table(instance), {tenant, suspension}),
        else: :ets.delete(Suspension.table(instance), tenant)
    end)
  end

  # ── the fleet's records, mirrored ───────────────────────────────────────────

  @doc """
  Apply records another node wrote to the fleet store (ADR 0007 §10):
  `[{tenant, json | nil, version}]`, as `c:Ankusa.RateLimiter.Store.policy_changes/4`
  and `c:Ankusa.RateLimiter.Store.policy_load/3` answer them (`nil`: the tenant
  has neither an override nor a suspension). A tenant's tables and cache rows
  change only when the record differs from what this node has, and its buckets
  are reset when its limit did, as a write here resets them. A record older
  than a write this node made for the tenant in the last minute is skipped: it
  was read before that write. `Ankusa.Edge.PolicySync` calls it.
  """
  @spec apply_remote(atom(), [{String.t(), String.t() | nil, pos_integer()}]) :: :ok
  def apply_remote(instance, entries) when is_list(entries) do
    GenServer.call(
      Ankusa.via(instance, :rate_limiter),
      {:apply_remote, entries},
      @bulk_call_timeout
    )
  end

  @doc false
  # `%{tenant => version}`: the tenants whose fleet record this node cannot
  # read whole, and the version of the record that marked each (see "Overrides
  # in a fleet").
  @spec unreadable(atom()) :: %{String.t() => pos_integer()}
  def unreadable(instance),
    do: GenServer.call(Ankusa.via(instance, :rate_limiter), :unreadable)

  @doc false
  # Drop `tenant`'s mark: its erase removed the record whole.
  @spec forget_unreadable(atom(), String.t()) :: :ok
  def forget_unreadable(instance, tenant),
    do: GenServer.call(Ankusa.via(instance, :rate_limiter), {:forget_unreadable, tenant})

  @doc false
  # Every tenant with an override or a suspension on this node, in name order:
  # what `Ankusa.Edge.PolicySync` offers a store it has not followed before.
  @spec policy_tenants(atom()) :: [String.t()]
  def policy_tenants(instance) do
    overrides = :ets.select(index_table(instance), [{{:"$1"}, [], [:"$1"]}])
    suspended = :ets.select(Suspension.table(instance), [{{:"$1", :_}, [], [:"$1"]}])
    Enum.sort(Enum.uniq(overrides ++ suspended))
  end

  @doc false
  # `tenant`'s record as this node has it, `nil` when it has neither.
  @spec policy_record(atom(), String.t()) :: String.t() | nil
  def policy_record(instance, tenant),
    do: record_json(override(instance, tenant), Suspension.get(instance, tenant))

  # The fleet's records made this node's (`apply_remote/2`, and a conflict's
  # answer): the tables and cache rows of the tenants they change, the buckets
  # of the ones whose limit changed, and the marks of the tenants this node
  # cannot read whole. Returns the state with its marks.
  defp apply_records(%{instance: instance} = state, entries) do
    {changes, marks} = remote_changes(state, entries)

    mirror(
      instance,
      for({tenant, limit, suspension, _} <- changes, do: {tenant, limit, suspension})
    )

    for {tenant, _limit, _suspension, true} <- changes, do: reset_local_buckets(instance, tenant)
    %{state | unreadable: marks}
  end

  # What the tenants' records change here: `{[{tenant, limit, suspension,
  # limit_changed?}], marks}`, without the ones this node already has or wrote
  # later. Every record read that is not older than this node's own write sets
  # or clears its tenant's mark (`mark/4`), whether it changes anything here or
  # not.
  defp remote_changes(state, entries) do
    %{instance: instance, recent: recent, unreadable: marks} = state
    config = Ankusa.config(instance)

    Enum.flat_map_reduce(entries, marks, fn {tenant, json, version}, marks ->
      with false <- superseded?(recent, tenant, version),
           :ok <- remote_tenant(tenant) do
        case decode_record(instance, tenant, json, version, config) do
          {:ok, limit, suspension, whole?} ->
            {remote_change(instance, tenant, limit, suspension),
             mark(marks, tenant, version, whole?)}

          :error ->
            {[], mark(marks, tenant, version, false)}
        end
      else
        _skipped -> {[], marks}
      end
    end)
  end

  defp remote_change(instance, tenant, limit, suspension) do
    current = override(instance, tenant)

    if limit == current and suspension == Suspension.get(instance, tenant),
      do: [],
      else: [{tenant, limit, suspension, limit != current}]
  end

  # A tenant's mark, `%{tenant => version}` (ADR 0007 §10): set by a record
  # this node cannot read whole, cleared by one it can (a deleted tenant's
  # `nil` included), and changed by neither when the record is older than the
  # one that set it.
  defp mark(marks, tenant, version, whole?) do
    case marks do
      %{^tenant => marked} when marked > version -> marks
      _marks when whole? -> Map.delete(marks, tenant)
      _marks -> Map.put(marks, tenant, version)
    end
  end

  defp superseded?(recent, tenant, version) do
    case Map.fetch(recent, tenant) do
      {:ok, {written, _at}} -> written > version
      :error -> false
    end
  end

  defp remote_tenant(tenant) do
    case stored_tenant(tenant) do
      :ok ->
        :ok

      {:error, :invalid, message} ->
        Logger.warning("[ankusa] skipping the fleet's record: #{message}")
        :error
    end
  end

  # What the tenant's override keeps in its `p:` row: its quota and hold.
  defp override_policy(instance, tenant_id) do
    case override(instance, tenant_id) do
      nil -> %{}
      limit -> Map.take(limit, @policy_keys)
    end
  end

  # The tenant's override in force, `nil` without one.
  defp override(instance, tenant_id) do
    case :ets.lookup(overrides_table(instance), tenant_id) do
      [{^tenant_id, limit}] -> limit
      [] -> nil
    end
  end

  # The overrides table and its ordered index change together, and only here.
  defp put_row(instance, tenant_id, limit) do
    :ets.insert(overrides_table(instance), {tenant_id, limit})
    :ets.insert(index_table(instance), {tenant_id})
  end

  defp drop_row(instance, tenant_id) do
    :ets.delete(overrides_table(instance), tenant_id)
    :ets.delete(index_table(instance), tenant_id)
  end

  # ── persistence ─────────────────────────────────────────────────────────────

  # Two keys per override, in the same synced batch as its audit row, so a
  # `PUT` answers "stored": the rate keys in `r:<tenant>`, the only keys a
  # release that predates quotas reads (its parser refuses an unknown one and
  # would drop the whole override), and the quota and hold in `p:<tenant>`
  # beside the tenant's suspension, deleted when it has none of them (ADR 0007
  # §7). Under `rate_limits.overrides: :fleet` the same two rows are this
  # node's cache of the fleet's record.
  defp override_ops(instance, tenant_id, limit),
    do: cache_ops(tenant_id, limit, Suspension.get(instance, tenant_id))

  # The store ops that make `limit` (`nil`: none) the tenant's override and
  # `suspension` (`nil`: none) its suspension. A tenant without an override
  # keeps its `p:` row while it is suspended: the suspension is not the
  # override's.
  defp cache_ops(tenant_id, nil, suspension) do
    [
      {:delete, :default, Keys.rate_limit(tenant_id)},
      policy_op(tenant_id, %{}, suspension)
    ]
  end

  defp cache_ops(tenant_id, limit, suspension) do
    {policy, rate} = Map.split(limit, @policy_keys)

    [
      {:put, :default, Keys.rate_limit(tenant_id), JSON.encode!(limit_detail(rate))},
      policy_op(tenant_id, policy, suspension)
    ]
  end

  # A bulk write: every changed tenant's ops and one `rate_limit.bulk` audit row
  # in one synced batch (one store call in a fleet). Nothing changed is nothing
  # written.
  defp commit_many(state, _context, [], _puts, _deletes), do: {:ok, state}

  defp commit_many(%{instance: instance} = state, context, changes, puts, deletes) do
    names = fn changes -> Enum.map(changes, &elem(&1, 0)) end

    attrs = %{
      action: "rate_limit.bulk",
      before_hash: Audit.digest(instance, for({t, before, _} <- changes, do: {t, before})),
      after_hash: Audit.digest(instance, for({t, _, limit} <- changes, do: {t, limit})),
      detail: %{
        "put" => length(puts),
        "deleted" => length(deletes),
        "tenants" => %{"put" => names.(puts), "deleted" => names.(deletes)}
      }
    }

    write_overrides(state, context, attrs, for({t, _before, limit} <- changes, do: {t, limit}))
  end

  # The whole `p:<tenant>` row, rebuilt on every write to any of its keys: the
  # override's quota and hold, and the suspension (`nil`: none).
  defp policy_op(tenant_id, policy, suspension) do
    row =
      if suspension,
        do: Map.put(limit_detail(policy), "suspension", Suspension.to_stored(suspension)),
        else: limit_detail(policy)

    if row == %{},
      do: {:delete, :default, Keys.tenant_policy(tenant_id)},
      else: {:put, :default, Keys.tenant_policy(tenant_id), JSON.encode!(row)}
  end

  # The limit as JSON-shaped attrs: what is stored, audited and re-read. A
  # quota's and a hold's keys, and a quota's period, are strings too.
  defp limit_detail(limit),
    do: Map.new(limit, fn {key, value} -> {Atom.to_string(key), detail_value(value)} end)

  defp detail_value(map) when is_map(map),
    do: Map.new(map, fn {key, value} -> {Atom.to_string(key), detail_value(value)} end)

  defp detail_value(value) when is_atom(value) and value not in [nil, true, false],
    do: Atom.to_string(value)

  defp detail_value(value), do: value

  # A store this node cannot read must not boot with silently empty overrides:
  # a tenant's raised or lowered limit would quietly revert to the config's.
  # The `p:` rows are read first and each is merged into its tenant's `r:` row;
  # one with no `r:` row is left over and skipped.
  defp load_persisted(instance) do
    config = Ankusa.config(instance)

    with {:ok, policies} <- load_policies(instance),
         {:ok, orphans} <- load_overrides(instance, policies, config) do
      Enum.each(orphans, fn {tenant, _policy} ->
        skip_policy(tenant, "it has no rate-limit override")
      end)
    end
  end

  # `p:<tenant>` rows by tenant: `{:ok, keys}` with the override's keys this
  # release knows, or `:error` for a row that is not a JSON object. A row
  # holding only a suspension, or only keys a later release writes, is no
  # override, so it is left out. A suspension is loaded into its table here.
  defp load_policies(instance) do
    %{lo: lo, hi: hi} = Keys.family(:tenant_policy)
    known = Enum.map(@policy_keys, &Atom.to_string/1)

    Store.fold(instance, :tenant_policy, {lo, hi}, %{}, fn key, value, acc ->
      tenant = Keys.decode_tenant_policy(key)

      case JSON.decode(value) do
        {:ok, attrs} when is_map(attrs) ->
          load_suspension(instance, tenant, attrs)
          policy = Map.take(attrs, known)
          {:cont, if(policy == %{}, do: acc, else: Map.put(acc, tenant, {:ok, policy}))}

        _ ->
          {:cont, Map.put(acc, tenant, :error)}
      end
    end)
  end

  # Folds the `r:` rows with the policies not yet claimed; answers what is left.
  defp load_overrides(instance, policies, config) do
    %{lo: lo, hi: hi} = Keys.family(:rate_limits)

    Store.fold(instance, :rate_limits, {lo, hi}, policies, fn key, value, policies ->
      tenant = Keys.decode_rate_limit(key)
      {policy, policies} = Map.pop(policies, tenant, {:ok, %{}})
      load_entry(instance, tenant, value, policy, config)
      {:cont, policies}
    end)
  end

  defp load_entry(instance, tenant, value, policy, config) do
    result =
      with :ok <- stored_tenant(tenant),
           {:ok, attrs} <- stored_attrs(value),
           {:ok, limit} <- parse_limit(attrs, config.max_body_bytes) do
        {:ok, with_policy(limit, attrs, policy, tenant, config)}
      end

    case result do
      {:ok, limit} ->
        put_row(instance, tenant, limit)

      {:error, :invalid, message} ->
        Logger.warning(
          "[ankusa] skipping persisted rate limit for tenant #{inspect(tenant)}: #{message}"
        )
    end
  end

  defp stored_tenant(tenant) do
    if Ankusa.ClaimCheck.Ref.valid_tenant?(tenant),
      do: :ok,
      else: {:error, :invalid, "tenant id #{inspect(tenant)} must match [A-Za-z0-9_-]{1,64}"}
  end

  defp stored_attrs(value) do
    case JSON.decode(value) do
      {:ok, attrs} -> {:ok, attrs}
      {:error, _} -> {:error, :invalid, "stored override is not valid JSON"}
    end
  end

  # The `p:` row's keys over the `r:` row's. A quota or hold this node cannot
  # take (a row that is not a JSON object, a value this release does not know,
  # `on_exceed: quarantine` under `wal: :none`) is skipped with a warning and the
  # rate keys still apply: they are a whole override on their own.
  defp with_policy(limit, _attrs, {:ok, policy}, _tenant, _config) when policy == %{},
    do: limit

  defp with_policy(limit, attrs, {:ok, policy}, tenant, config) do
    with {:ok, merged} <- parse_limit(Map.merge(attrs, policy), config.max_body_bytes),
         :ok <- node_allows(merged, config) do
      merged
    else
      {:error, :invalid, message} ->
        skip_policy(tenant, message)
        limit
    end
  end

  defp with_policy(limit, _attrs, :error, tenant, _config) do
    skip_policy(tenant, "the stored row is not a JSON object")
    limit
  end

  defp skip_policy(tenant, reason) do
    Logger.warning("[ankusa] skipping persisted quota for tenant #{inspect(tenant)}: #{reason}")
  end

  # A suspension this release cannot read is skipped with a warning: the
  # tenant's hooks are then answered as if it were not suspended.
  defp load_suspension(instance, tenant, %{"suspension" => stored}) when stored != nil do
    result =
      with :ok <- stored_tenant(tenant) do
        case Suspension.from_stored(stored) do
          {:ok, suspension} -> {:ok, suspension}
          {:error, why} -> {:error, :invalid, why}
        end
      end

    case result do
      {:ok, suspension} ->
        :ets.insert(Suspension.table(instance), {tenant, suspension})

      {:error, :invalid, why} ->
        Logger.warning(
          "[ankusa] skipping persisted suspension for tenant #{inspect(tenant)}: #{why}"
        )
    end
  end

  defp load_suspension(_instance, _tenant, _attrs), do: :ok

  # ── ETS ─────────────────────────────────────────────────────────────────────

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp overrides_table(instance), do: :"ankusa_rate_limits_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp index_table(instance), do: :"ankusa_rate_limit_index_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp queue_table(instance), do: :"ankusa_rate_queue_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp settings_table(instance), do: :"ankusa_rate_settings_#{instance}"
end
