defmodule Ankusa.Edge.Quarantine do
  @moduledoc """
  A durable holding pen for envelopes that failed verification under a
  `:quarantine` policy. A bad secret rotation should never silently eat real
  events, and the pen is how they come back: a `kind: :quarantine` replay job
  (`Ankusa.Replay`) re-verifies each held hook against its source's *current*
  verifier and commits the ones that now pass; `purge/4` drops the rest.

  A flood of forged requests must not fill the disk, or starve another
  source's real failures of room, so the pen is bounded three times:

    * one token bucket per source (`config.quarantine`) — `burst` tokens,
      refilled `rate` per second. Over it, `put/3` answers
      `{:rate_limited, retry_after_ms}` (`429 quarantine_rate_limited`).
    * a cap on the pen's total bytes, `max_bytes`. A write that would cross
      it answers `:full` (`503 quarantine_full`). A full pen refuses new
      hooks; it never evicts one it already acked.
    * at most 1 000 writes waiting for the pen's disk write at once (`pending`,
      the `ankusa_quarantine_pending` gauge). Past it `put/3` answers
      `{:error, :overload}` (`503` with `Retry-After: 1`) and spends nothing.

  ## Who does what

  The decisions are made in the calling request process, not in a queue: a
  source's bucket is one ETS row updated with a compare-and-swap (GCRA, as
  `Ankusa.Edge.RateLimiter`'s buckets are), and the byte, entry and pending
  counts are `:ets.update_counter/3`, so a flood on one source never makes
  another source's `hit/3` or `put/3` wait for it. Only the disk write is
  shared: the caller hands its two rows to the pen process, which commits every
  write that has queued up meanwhile in **one** synced `Ankusa.Store.write/3` (a
  group commit) so a flood costs one fsync per group instead of one per request
  and holds one dirty-IO scheduler however many callers wait. The pen process
  otherwise keeps the node-start recovery of the byte and entry counts, the
  bucket sweep, the retention sweep, and every delete of its entries
  (`delete/5`: a purge, the retention sweep, a tenant erase), which takes the
  deleted bytes and entries off the counts before it answers, so a caller that
  gives up or dies never leaves the pen counting what it no longer holds.
  `held/1` reads the counts in the caller, and a purge or the retention sweep
  scans in its own process, so neither ever queues a write behind a scan.

  ## Claims (ADR 0008 §2, §3)

  A release (`Ankusa.Dispatch.Replayer`) claims the entries of a page before it
  reads them (`claim/3`): a row `{key, size, class, claimant}` in a public table
  the pen owns, inserted by the claimant itself, so a release adds no call to
  the pen per page, only one cast naming the claimant, which the pen monitors.
  `delete/5` marks the hits it deletes the same way, so a claimed entry is
  deleted by its claimant or not at all, and each entry is released or purged,
  never both. A claim ends when its claimant settles it (`settle/3`: the entry
  left the pen, and its bytes and entry are given back, or for a hold its
  tenant's share and the policy class's bytes and hooks), gives it up
  (`unclaim/2`), or exits: the pen then reconciles the claimant's claims in a
  process of its own, once the queue writer is past everything the claimant
  sent it, by looking for the entries in the store. A gone entry is settled; a
  present one keeps its counts. A reconcile that fails is retried, from 1 s
  doubling to 30 s, and the claims hold until one finishes: no timer ever
  expires a claim. At most #{10_000} claims; a page that would pass them is
  `{:error, :overload}` and claims nothing.

  Each record is two keys in this node's `Ankusa.Store`, committed in one synced
  batch: a small summary (id, source, tenant, time, reason, size) that
  `recent/2` and `page/5` list, and the whole envelope, which `envelope/2`
  reads back. `put/3` answers `:ok` only once both are on disk.

  ## Two classes (ADR 0007 §5)

  Everything above is the *verification* class: hooks that failed
  verification, keyed by time, bounded per source and by `max_bytes`. The
  *policy* class holds verified hooks for a tenant (`Ankusa.Edge.Hold`): keyed
  by tenant (`Keys.hold_summary/3`, family `holds`), so a tenant's holds are one
  range, and bounded by a share per tenant, a write bucket per tenant (a row
  keyed `{:hold, tenant}` in the same bucket table as the sources', swept the
  same way) and a ceiling of its own, `quarantine.hold_total_bytes`. The two
  classes share the pen's process, its group commit and its #{1_000} waiting
  writes (`write/4`), and nothing else: neither's bytes count against the
  other's ceiling, and at most #{500} of the waiting writes are policy holds
  (`:hold_pending`), so the verification class always has the other half. The
  pen counts the policy class in `:held_bytes` and `:held_hooks`, and each
  tenant's share in a table of `{tenant, hooks, bytes, full}` rows
  (`shares_table/1`), all rebuilt at boot by one fold of the family. A hold is
  deleted (`Ankusa.Edge.Hold.purge/4`, a tenant erase) and claimed exactly as a
  verification entry is: `delete/5`, `claim/3`, `settle/3`, `unclaim/2` and
  `reconcile/2` take the class, and the pen gives a hold that left back to its
  tenant's share (the key says whose) and to the class's counts, so no caller
  of either class gives anything back itself.
  """

  use GenServer

  require Logger

  alias Ankusa.{Audit, Config, Envelope, Store}
  alias Ankusa.Audit.Context
  alias Ankusa.Edge.{Hold, RateLimiter}
  alias Ankusa.Queue.Tenants
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  # Idle buckets are dropped this often (a missing bucket is a full one).
  @sweep_interval_ms 60_000
  @max_ms 0xFFFF_FFFF_FFFF_FFFF
  @delete_timeout_ms 60_000
  # The most keys one `purge/4` call examines, counted before its filter.
  @purge_max_scan 100_000
  # Claims held at once, by every claimant of the node (ADR 0008 §4).
  @max_claims 10_000
  # A reconcile waits this long for the queue writer to be past a claimant's
  # batch, then fails and is retried with a backoff of 1 s doubling to 30 s.
  @barrier_timeout_ms 5_000
  @reconcile_backoff_ms 1_000
  @reconcile_backoff_max_ms 30_000
  @retention_interval_ms 3_600_000
  @retention_chunk 1_000
  @retention_chunks 100

  # How long a caller waits for the pen's group commit before it answers 503. A
  # write still queued then may land afterwards, so the caller keeps its token
  # and its bytes counted.
  @write_timeout_ms 5_000
  # Writes waiting for the pen (queued or in the group being committed).
  @max_pending 1_000
  # Of those, the most that may be policy holds (ADR 0007 §5): the verification
  # class always has the rest.
  @max_hold_pending 500
  # The most writes one group commit takes.
  @write_group 256
  # The pen's two classes (ADR 0007 §5).
  @classes [:verification, :policy]

  @typedoc "The pen's two classes: hooks that failed verification, and holds."
  @type class :: :verification | :policy

  @typedoc """
  `:source_id`/`:id` match the summary; `:since`/`:until` (ms, inclusive) bound
  `received_at`; `:tenants`, a list of tenant ids (`nil`: every tenant), keeps
  the entries of those tenants.
  """
  @type filter :: %{
          optional(:source_id) => String.t() | nil,
          optional(:id) => String.t() | nil,
          optional(:since) => non_neg_integer() | nil,
          optional(:until) => non_neg_integer() | nil,
          optional(:tenants) => [String.t()] | nil
        }

  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :quarantine))
  end

  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.fetch!(opts, :instance)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @doc "Check `config.quarantine`; raises `ArgumentError` naming the bad key."
  @spec validate_config!(Config.t()) :: :ok
  def validate_config!(%Config{
        quarantine: %{burst: burst, rate: rate, max_bytes: max_bytes} = quarantine
      }) do
    unless is_integer(burst) and burst >= 1 do
      raise ArgumentError, "quarantine.burst must be a positive integer, got #{inspect(burst)}"
    end

    unless is_number(rate) and rate > 0 do
      raise ArgumentError, "quarantine.rate must be a positive number, got #{inspect(rate)}"
    end

    unless is_integer(max_bytes) and max_bytes >= 1 do
      raise ArgumentError,
            "quarantine.max_bytes must be a positive integer, got #{inspect(max_bytes)}"
    end

    for key <- [:hold_total_bytes, :hold_max_hooks, :hold_max_bytes, :hold_burst] do
      value = Map.get(quarantine, key)

      unless is_integer(value) and value >= 1 do
        raise ArgumentError,
              "quarantine.#{key} must be a positive integer, got #{inspect(value)}"
      end
    end

    hold_rate = Map.get(quarantine, :hold_rate)

    unless is_number(hold_rate) and hold_rate > 0 do
      raise ArgumentError,
            "quarantine.hold_rate must be a positive number, got #{inspect(hold_rate)}"
    end

    :ok
  end

  @doc """
  Durably record a quarantined envelope. Returns `:ok` once it is on disk;
  `{:rate_limited, retry_after_ms}` when the source's bucket is empty; `:full`
  when the entry would take the pen past `max_bytes` (no token is spent);
  `{:error, :overload}` when #{1_000} writes already wait for the pen (nothing is
  spent); `{:error, :store_unavailable}` when the store could not take the
  write (no token is spent) or the pen did not answer; `{:error,
  :tenant_erasing}` when an erase of the envelope's tenant is running
  (`Ankusa.Tenant`).
  """
  @spec put(atom(), Envelope.t(), term()) ::
          :ok
          | {:rate_limited, pos_integer()}
          | :full
          | {:error, :store_unavailable | :tenant_erasing | :overload}
  def put(instance, env, reason) do
    tenant = Tenants.normalize(env.tenant_id)

    if Gate.closed?(instance, tenant),
      do: {:error, :tenant_erasing},
      else: charged_put(instance, env, reason, tenant)
  rescue
    # The pen's tables went with the pen: it is restarting.
    ArgumentError -> {:error, :store_unavailable}
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  # The source's token first (a flood on a drained bucket costs one ETS read),
  # then the bytes and the write. Whatever refuses the hook after that gives
  # the token back.
  defp charged_put(instance, env, reason, tenant) do
    %{burst: burst, rate: rate} = Ankusa.config(instance).quarantine
    source_id = env.source_id

    case charge_bucket(instance, source_id, rate, burst) do
      {:error, {:rate_limited, retry_after_ms}} ->
        refused(:rate_limited, instance, source_id, tenant)
        {:rate_limited, retry_after_ms}

      {:ok, increment} ->
        case reserve_and_write(instance, env, reason) do
          :ok ->
            :ok

          :full ->
            refund_bucket(instance, source_id, increment)
            refused(:full, instance, source_id, tenant)
            :full

          {:error, _reason} = error ->
            refund_bucket(instance, source_id, increment)
            error
        end
    end
  end

  @doc """
  Spend one token of `source_id`'s bucket without writing anything: the charge
  for a hook a source accepts *flagged* (`on_verify_failure: :accept_flag`),
  which is committed like any hook but must not be free to forge. Same bucket,
  same arithmetic as `put/3`; `tenant_id` only labels the refusal's telemetry.
  `{:rate_limited, retry_after_ms}` when it is empty; `{:error, :store_unavailable}`
  when the pen's tables are gone (it is restarting).
  """
  @spec hit(atom(), String.t(), String.t() | nil) ::
          :ok | {:rate_limited, pos_integer()} | {:error, :store_unavailable}
  def hit(instance, source_id, tenant_id) do
    %{burst: burst, rate: rate} = Ankusa.config(instance).quarantine

    case charge_bucket(instance, source_id, rate, burst) do
      {:ok, _increment} ->
        :ok

      {:error, {:rate_limited, retry_after_ms}} ->
        refused(:rate_limited, instance, source_id, Tenants.normalize(tenant_id))
        {:rate_limited, retry_after_ms}
    end
  rescue
    ArgumentError -> {:error, :store_unavailable}
  end

  @doc false
  # Claim the `{summary_key, size}` hits a release is about to move (ADR 0008
  # §2): runs in the claimant, as ETS inserts, after one cast that tells the pen
  # to monitor the claimant. Returns the hits this call won; one another
  # claimant, or a delete in flight, holds is not returned. A claim says
  # nothing about presence: the release's own read does. A page that would
  # take the table past #{10_000} claims claims nothing and is `{:error,
  # :overload}` (the check is approximate: concurrent claimants can overshoot
  # it by a page each); a pen that is not running is `{:error,
  # :store_unavailable}`.
  @spec claim(atom(), class(), [{binary(), non_neg_integer()}]) ::
          {:ok, [{binary(), non_neg_integer()}]} | {:error, :overload | :store_unavailable}
  def claim(_instance, class, []) when class in @classes, do: {:ok, []}

  def claim(instance, class, hits) when class in @classes and is_list(hits) do
    claimant = self()
    # Before any insert, so a claimant that dies right after them is monitored.
    GenServer.cast(Ankusa.via(instance, :quarantine), {:claimant, claimant})
    table = claims_table(instance)

    case :ets.info(table, :size) do
      :undefined ->
        {:error, :store_unavailable}

      size when size + length(hits) > @max_claims ->
        {:error, :overload}

      _size ->
        {:ok,
         for(
           {key, size} = hit <- hits,
           :ets.insert_new(table, {key, size, class, claimant}),
           do: hit
         )}
    end
  rescue
    # The table went between the size check and an insert: the pen restarted.
    ArgumentError -> {:error, :store_unavailable}
  end

  @doc false
  # The caller's claims on `keys` end because their entries left the pen (the
  # release's batch committed): each one's recorded bytes and one entry are
  # given back, for a hold to its tenant's share and the policy class. A key
  # the caller holds no claim on (never claimed, or an erase took it) gives
  # nothing back, so a claim is settled once.
  @spec settle(atom(), class(), [binary()]) :: :ok
  def settle(instance, class, keys) when class in @classes and is_list(keys) do
    table = claims_table(instance)
    claimant = self()

    taken =
      for key <- keys,
          {:ok, size, _class} <- [take_claim(table, key, claimant)],
          do: {key, size}

    give_back_hits(instance, class, taken)
  rescue
    ArgumentError -> :ok
  end

  @doc false
  # The caller's claims on `keys` end with their entries still held: nothing
  # is given back.
  @spec unclaim(atom(), [binary()]) :: :ok
  def unclaim(instance, keys) when is_list(keys) do
    table = claims_table(instance)
    claimant = self()
    Enum.each(keys, &:ets.select_delete(table, [{{&1, :_, :_, claimant}, [], [true]}]))
  rescue
    ArgumentError -> :ok
  end

  @doc false
  # The caller cannot tell whether the batch that deletes `keys` committed (the
  # queue writer exited under its call): the pen finds out, as it does for a
  # claimant that exited (ADR 0008 §3), and settles or drops the caller's
  # claims on them. The claims hold until it has.
  @spec reconcile(atom(), [binary()]) :: :ok
  def reconcile(_instance, []), do: :ok

  def reconcile(instance, keys) when is_list(keys),
    do: GenServer.cast(Ankusa.via(instance, :quarantine), {:reconcile, self(), keys})

  @doc """
  Delete up to `limit` entries matching `filter`, oldest first, in one synced
  batch together with the purge's audit row (`quarantine.purge`, with the
  filter, the count and the bytes as its `detail`). Returns how many went, the
  bytes they held, and `more`: `true` when the call examined
  #{@purge_max_scan} entries without finding `limit` matches or reaching the end
  of the range, so later entries may match; a call with a later `since` reaches
  them.

  The scan runs in the caller; only the delete goes through the pen
  (`delete/5`), so a purge never holds up the pen's writes for longer than its
  own commit, and the pen gives the bytes back before it answers. A purge that
  finds nothing calls nothing and writes no audit row. A pen that is not
  running (its domain restarting), or a store that
  cannot be read, is `{:error, :store_unavailable}`. Options: `audit:`, the
  `Ankusa.Audit.Context` of the change.
  """
  @spec purge(atom(), filter(), pos_integer(), keyword()) ::
          {:ok, %{deleted: non_neg_integer(), bytes: non_neg_integer(), more: boolean()}}
          | {:error, :store_unavailable}
  def purge(instance, filter, limit, opts \\ [])
      when is_map(filter) and is_integer(limit) and limit > 0 do
    range = range(Map.get(filter, :since), Map.get(filter, :until))

    case purge_hits(instance, range, filter, limit, @purge_max_scan) do
      {:ok, [], more} ->
        {:ok, %{deleted: 0, bytes: 0, more: more}}

      {:ok, hits, more} ->
        with {:ok, deleted} <-
               delete(
                 instance,
                 :verification,
                 hits,
                 purge_attrs(filter, limit),
                 Context.from_opts(opts)
               ) do
          {:ok, %{deleted: length(deleted), bytes: hits_bytes(deleted), more: more}}
        end

      {:error, error} ->
        Logger.error("[ankusa] quarantine purge failed: #{inspect(error)}")
        {:error, :store_unavailable}
    end
  end

  @doc false
  # Every delete of pen entries goes through here (ADR 0008 §1): a purge, the
  # retention sweep and a tenant erase, of either class. Of `hits`
  # (`{summary_key, size}`, found by a scan in the caller) the pen deletes the
  # ones still in the store in one synced batch, with the audit row `attrs`
  # describes (its `detail` gains `"deleted"` and `"bytes"`) or, for `nil`, with
  # none, and takes their bytes and one entry each off its counts before it
  # replies: for `:verification` `:bytes` and `:entries`, for `:policy` each
  # hold's tenant share (decoded from its key) and `:held_bytes` and
  # `:held_hooks`. A caller that times out or dies therefore changes nothing, and no
  # caller gives anything back itself. Returns the hits it deleted: one a release
  # deleted after the scan is not deleted, counted or given back twice. Nothing
  # left to delete writes nothing.
  #
  # `claims: :skip` (the default) leaves a key a release has claimed (ADR 0008
  # §2): the pen marks each hit as claimed before it reads, deletes only the
  # ones it won, and drops its marks after the commit. `claims: :override` (a
  # tenant erase, whose tenant no release can commit) neither marks nor skips,
  # and takes the claim of each key it deleted, so its claimant settles nothing.
  #
  # A node without the `:edge` role runs no pen, so no counts and no claims: the
  # same presence check and batch run in the caller, for entries left from when
  # it had one.
  @spec delete(
          atom(),
          class(),
          [{binary(), non_neg_integer()}],
          map() | nil,
          Context.t(),
          keyword()
        ) :: {:ok, [{binary(), non_neg_integer()}]} | {:error, :store_unavailable}
  def delete(instance, class, hits, attrs, context, opts \\ [])

  def delete(_instance, class, [], _attrs, %Context{}, _opts) when class in @classes,
    do: {:ok, []}

  def delete(instance, class, hits, attrs, %Context{} = context, opts)
      when class in @classes and is_list(hits) and (is_map(attrs) or is_nil(attrs)) and
             is_list(opts) do
    claims = claims_opt(opts)

    if Config.role?(Ankusa.config(instance), :edge) do
      GenServer.call(
        Ankusa.via(instance, :quarantine),
        {:delete, class, hits, attrs, context, claims},
        @delete_timeout_ms
      )
    else
      delete_present(instance, hits, attrs, context)
    end
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  @doc """
  Delete the entries held longer than `quarantine.retention_days`, oldest first,
  in synced batches of at most #{1_000}, each with its audit row
  (`quarantine.retention`) and each through the pen (`delete/5`), which settles
  its counts before it answers. An entry a live `kind: :quarantine` replay job of
  this class can still reach (received at or after the earliest `since` of one)
  stays; so does everything while the replayer cannot say. Runs hourly, in a
  process of its own, followed by the policy class's expiry
  (`Ankusa.Edge.Hold.expire/1`: each tenant's holds older than its hold
  period); callable on its own. `more` says a pass's budget, not the end of the
  pen, stopped it. Emits `[:ankusa, :quarantine, :pruned]` (`count`, `bytes`;
  `class: :verification`) per batch.
  """
  @spec prune(atom()) ::
          {:ok, %{deleted: non_neg_integer(), bytes: non_neg_integer(), more: boolean()}}
          | {:error, term()}
  def prune(instance) do
    days = Ankusa.config(instance).quarantine.retention_days
    cutoff = System.system_time(:millisecond) - days * 86_400_000

    with {:ok, floor} <- Ankusa.Replay.live_floor(instance, :quarantine, :since, :verification) do
      prune_chunks(instance, range(nil, min(cutoff, floor) - 1), @retention_chunks, %{
        deleted: 0,
        bytes: 0,
        more: false
      })
    end
  end

  @doc """
  What the pen holds: `bytes` (the count the `max_bytes` cap is enforced
  against), `entries` and `pending` (writes waiting for the pen's disk write),
  beside `max_bytes`, the configured `quarantine.max_bytes` (so a gauge can
  show how full the pen is), and `claims`, the entries a release has claimed
  and not yet settled or given up. Those are the verification class; the
  policy class is `held_hooks` and `held_bytes` (the count
  `quarantine.hold_total_bytes`, also returned, is enforced against) and
  `held_tenants`, the tenants holding something. Reads of the pen's tables in
  the caller and the instance's config: no scan, no call to the pen. A pen
  that is not running (its tables went with it) is `{:error,
  :store_unavailable}`.
  """
  @spec held(atom()) ::
          {:ok,
           %{
             bytes: non_neg_integer(),
             entries: non_neg_integer(),
             pending: non_neg_integer(),
             max_bytes: pos_integer(),
             claims: non_neg_integer(),
             held_hooks: non_neg_integer(),
             held_bytes: non_neg_integer(),
             held_tenants: non_neg_integer(),
             hold_total_bytes: pos_integer()
           }}
          | {:error, :store_unavailable}
  def held(instance) do
    counters = counters_table(instance)

    case {:ets.info(claims_table(instance), :size), :ets.info(shares_table(instance), :size)} do
      {claims, tenants} when is_integer(claims) and is_integer(tenants) ->
        limits = Ankusa.config(instance).quarantine

        {:ok,
         %{
           bytes: :ets.lookup_element(counters, :bytes, 2),
           entries: :ets.lookup_element(counters, :entries, 2),
           pending: :ets.lookup_element(counters, :pending, 2),
           max_bytes: limits.max_bytes,
           claims: claims,
           held_hooks: :ets.lookup_element(counters, :held_hooks, 2),
           held_bytes: :ets.lookup_element(counters, :held_bytes, 2),
           held_tenants: tenants,
           hold_total_bytes: limits.hold_total_bytes
         }}

      _missing ->
        {:error, :store_unavailable}
    end
  rescue
    ArgumentError -> {:error, :store_unavailable}
  end

  @doc """
  The most recent quarantined entries matching `filter` (`:source_id`, `:id`,
  `:tenants`), newest first, at most `limit`. Reads the store directly, so it
  never queues behind a write.
  """
  @spec recent(atom(), non_neg_integer(), filter()) :: {:ok, [map()]} | {:error, term()}
  def recent(instance, limit, filter \\ %{})

  def recent(_instance, 0, _filter), do: {:ok, []}

  def recent(instance, limit, filter) when is_integer(limit) and limit > 0 do
    %{lo: lo, hi: hi} = Keys.family(:quarantine)

    result =
      Store.fold(
        instance,
        :quarantine,
        {lo, hi},
        {0, []},
        fn _key, value, {n, acc} = state ->
          # A summary that does not decode is not listed, as in `page/5`.
          with {:ok, summary} <- decode_summary(value),
               true <- matches?(filter, summary) do
            acc = [summary | acc]
            if n + 1 >= limit, do: {:halt, {n + 1, acc}}, else: {:cont, {n + 1, acc}}
          else
            _ -> {:cont, state}
          end
        end,
        reverse: true
      )

    case result do
      {:ok, {_n, entries}} -> {:ok, Enum.reverse(entries)}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  The summary-key range holding entries received in `since..until` (ms,
  inclusive; `nil` is unbounded). A bound outside what the key's 64 bits hold
  is clamped, never wrapped: a negative `until` is an empty range, not the
  whole pen.
  """
  @spec range(integer() | nil, integer() | nil) :: {binary(), binary()}
  def range(since, until) do
    %{hi: hi} = Keys.family(:quarantine)
    lower = <<?s, (since || 0) |> max(0) |> min(@max_ms)::64>>
    upper = if until == nil or until >= @max_ms, do: hi, else: <<?s, max(until + 1, 0)::64>>
    {lower, upper}
  end

  @doc """
  A paged scan over the pen's summaries in `{lower, upper}` (half-open), for
  the replay engine. Keeps entries matching `filter` (`:source_id`, `:id`; the
  range carries time). Stops after `limit` hits or `max_scan` keys examined; a
  summary that does not decode is scanned and skipped. Returns the hits
  ascending as `{summary_key, summary}`, the last key seen (`nil` when the
  range held nothing), whether the range was exhausted, and the keys scanned.
  """
  @spec page(atom(), {binary(), binary()}, filter(), pos_integer(), pos_integer()) ::
          {:ok, [{binary(), map()}], binary() | nil, boolean(), non_neg_integer()}
          | {:error, term()}
  def page(instance, {lower, upper}, filter, limit, max_scan) do
    result =
      Store.fold(instance, :quarantine, {lower, upper}, {0, 0, [], nil}, fn key,
                                                                            value,
                                                                            {scanned, hit_n, hits,
                                                                             last} ->
        # The scan budget is enforced before the filter: a filter that matches
        # little must not make one tick fold the whole range.
        if scanned >= max_scan do
          {:halt, {scanned, hit_n, hits, last}}
        else
          case decode_summary(value) do
            {:ok, summary} ->
              cond do
                not matches?(filter, summary) ->
                  {:cont, {scanned + 1, hit_n, hits, key}}

                hit_n >= limit ->
                  {:halt, {scanned, hit_n, hits, last}}

                true ->
                  {:cont, {scanned + 1, hit_n + 1, [{key, summary} | hits], key}}
              end

            :error ->
              {:cont, {scanned + 1, hit_n, hits, key}}
          end
        end
      end)

    case result do
      {:ok, {scanned, hit_n, hits, last}} ->
        # Only running off the range means every entry in it was examined.
        exhausted? = hit_n < limit and scanned < max_scan
        {:ok, Enum.reverse(hits), last, exhausted?, scanned}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  The held envelope for a `page/5` hit. An entry written before the pen kept
  whole envelopes (by 0.4, or imported from a 0.3 data dir) holds only headers
  and body; it comes back as a `POST /` from the summary's source with no
  tenant (the caller supplies the source's own).
  """
  @spec envelope(atom(), {binary(), map()}) ::
          {:ok, Envelope.t()} | :not_found | {:error, :undecodable | term()}
  def envelope(instance, {<<?s, received_at::64, id::binary>>, summary}) do
    case Store.get(instance, :quarantine, Keys.quarantine_body(received_at, id)) do
      {:ok, bin} -> decode_held(bin, received_at, id, summary)
      :not_found -> :not_found
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  The store ops that delete the entry under `summary_key`: both of its keys,
  for either class (a policy hold's envelope is its `?g` key).
  """
  @spec delete_ops(binary()) :: [Store.op()]
  def delete_ops(<<?s, received_at::64, id::binary>> = summary_key) do
    [
      {:delete, :quarantine, summary_key},
      {:delete, :quarantine, Keys.quarantine_body(received_at, id)}
    ]
  end

  def delete_ops(<<?h, rest::binary>> = summary_key) do
    [{:delete, :quarantine, summary_key}, {:delete, :quarantine, <<?g, rest::binary>>}]
  end

  @doc false
  # The summary as stored, with `:size` — the bytes the entry's two keys hold,
  # to within the few that `:size` itself adds. `Ankusa.Store.Migrate` uses it
  # so imported entries count against the cap like written ones.
  @spec encode_summary(map(), binary()) :: binary()
  def encode_summary(summary, held_bin), do: summary |> sized_summary(held_bin) |> elem(0)

  @doc false
  # `encode_summary/2` and the size it recorded, which is what the entry is
  # charged against its class's ceiling (`Ankusa.Edge.Hold` builds a hold's
  # summary with it).
  @spec sized_summary(map(), binary()) :: {binary(), non_neg_integer()}
  def sized_summary(summary, held_bin) do
    size = byte_size(:erlang.term_to_binary(summary)) + byte_size(held_bin)
    {:erlang.term_to_binary(Map.put(summary, :size, size)), size}
  end

  # ── request-side admission ────────────────────────────────────────────────

  @doc false
  # Take one token of the bucket `key` in the pen's bucket table (GCRA, as
  # `Ankusa.Edge.RateLimiter`'s buckets are): `burst` back to back, refilled
  # `rate` a second. A source's bucket is keyed by its id, a tenant's write
  # bucket for the policy class by `{:hold, tenant}` (`Ankusa.Edge.Hold`); the
  # pen's 60 s sweep drops either once it is full again. Returns the increment
  # to hand `refund_bucket/3` if what follows refuses the hook. A pen that is
  # not running raises `ArgumentError` (its table went with it).
  @spec charge_bucket(atom(), term(), number(), pos_integer()) ::
          {:ok, pos_integer()} | {:error, {:rate_limited, pos_integer()}}
  def charge_bucket(instance, key, rate, burst) do
    {increment, capacity} =
      RateLimiter.gcra(System.convert_time_unit(1, :second, :native), rate, burst, 1)

    case RateLimiter.hit_bucket(buckets_table(instance), key, increment, capacity) do
      :ok -> {:ok, increment}
      {:error, {:rate_limited, _retry_after_ms}} = denied -> denied
    end
  end

  @doc false
  # Moves the row's arrival time back by what `charge_bucket/4` moved it
  # forward: a refusal after the token was taken must not have cost the bucket
  # anything. A row the sweep deleted meanwhile was a full bucket already.
  @spec refund_bucket(atom(), term(), pos_integer()) :: :ok
  def refund_bucket(instance, key, increment) do
    :ets.update_counter(buckets_table(instance), key, {2, -increment})
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp refused(kind, instance, source_id, tenant_id) do
    Ankusa.Telemetry.emit([:quarantine, kind], %{}, %{
      instance: instance,
      source_id: source_id,
      tenant_id: tenant_id
    })
  end

  defp reserve_and_write(instance, env, reason) do
    held = Envelope.to_binary(%{env | seq: nil})

    {summary, size} =
      sized_summary(
        %{
          id: env.id,
          source_id: env.source_id,
          tenant_id: env.tenant_id,
          received_at: env.received_at,
          reason: reason
        },
        held
      )

    ops = [
      {:put, :quarantine, Keys.quarantine_summary(env.received_at, env.id), summary},
      {:put, :quarantine, Keys.quarantine_body(env.received_at, env.id), held}
    ]

    write(instance, :verification, ops, size)
  end

  @doc false
  # The reservation and the group-commit call, for either class: `size` bytes
  # against the class's ceiling (`:verification`: `:bytes` against
  # `quarantine.max_bytes`; `:policy`: `:held_bytes` against
  # `quarantine.hold_total_bytes`), then, for `:policy` only, one of the
  # class's 500 waiting writes (`:hold_pending`), then one of the pen's
  # 1 000, then the class's entry count (`:entries` or `:held_hooks`), then the
  # write. Charge first, compare, undo on refusal: two racers at the edge of a
  # cap see different counts, so the pen never passes a ceiling,
  # `@max_hold_pending` or `@max_pending`, and a refusal leaves every count as
  # it found it (`:full`, `{:error, :overload}`, or `{:error,
  # :store_unavailable}` when the store refused the batch).
  #
  # A pen that does not answer within 5 s exits the caller,
  # with the bytes and the entry still counted: the write may land afterwards.
  # The pen takes the write off `pending` (and a hold off `hold_pending`) once
  # it has answered it, so a caller that gave up, or was killed, still counts
  # while its message is queued and never leaves a count behind. A pen that is
  # not running raises `ArgumentError` (its tables went with it).
  @spec write(atom(), :verification | :policy, [Store.op()], non_neg_integer()) ::
          :ok | :full | {:error, :overload | :store_unavailable}
  def write(instance, class, ops, size) when class in [:verification, :policy] do
    {bytes_key, entries_key} = class_counters(class)
    ceiling = ceiling(Ankusa.config(instance).quarantine, class)
    counters = counters_table(instance)

    cond do
      :ets.update_counter(counters, bytes_key, {2, size}) > ceiling ->
        give_back(counters, bytes_key, size)
        :full

      not class_slot(counters, class) ->
        give_back(counters, bytes_key, size)
        {:error, :overload}

      :ets.update_counter(counters, :pending, {2, 1}) > @max_pending ->
        give_back(counters, :pending, 1)
        release_slot(counters, class)
        give_back(counters, bytes_key, size)
        {:error, :overload}

      true ->
        :ets.update_counter(counters, entries_key, {2, 1})

        case GenServer.call(
               Ankusa.via(instance, :quarantine),
               {:write, class, ops},
               @write_timeout_ms
             ) do
          :ok ->
            :ok

          {:error, _reason} ->
            give_back(counters, bytes_key, size)
            give_back(counters, entries_key, 1)
            {:error, :store_unavailable}
        end
    end
  end

  defp class_counters(:verification), do: {:bytes, :entries}
  defp class_counters(:policy), do: {:held_bytes, :held_hooks}

  # The class's own share of the pen's waiting writes: the policy class may
  # take 500 of them; the verification class has only the pen's own bound.
  defp class_slot(_counters, :verification), do: true

  defp class_slot(counters, :policy) do
    if :ets.update_counter(counters, :hold_pending, {2, 1}) > @max_hold_pending do
      give_back(counters, :hold_pending, 1)
      false
    else
      true
    end
  end

  defp release_slot(_counters, :verification), do: :ok
  defp release_slot(counters, :policy), do: give_back(counters, :hold_pending, 1)

  defp ceiling(limits, :verification), do: limits.max_bytes
  defp ceiling(limits, :policy), do: limits.hold_total_bytes

  # ── server ────────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)

    # The cap is only as good as the count: refuse to start rather than guess
    # an empty pen.
    with {:ok, {bytes, entries}} <- held_totals(instance),
         {:ok, shares} <- hold_totals(instance) do
      new_table(buckets_table(instance))
      new_table(claims_table(instance))
      shares_table = new_table(shares_table(instance))

      {held_hooks, held_bytes} =
        Enum.reduce(shares, {0, 0}, fn {tenant, {hooks, bytes}}, {all_hooks, all_bytes} ->
          :ets.insert(shares_table, {tenant, hooks, bytes, 0})
          {all_hooks + hooks, all_bytes + bytes}
        end)

      counters = new_table(counters_table(instance))

      :ets.insert(counters, [
        {:bytes, bytes},
        {:entries, entries},
        {:pending, 0},
        {:hold_pending, 0},
        {:held_bytes, held_bytes},
        {:held_hooks, held_hooks}
      ])

      schedule_sweep()
      schedule_retention(@retention_interval_ms)

      # `claimants`: pid => monitor ref; `reconciling`: a reconcile process's
      # monitor ref => its job.
      {:ok, %{instance: instance, pruning: nil, claimants: %{}, reconciling: %{}}}
    else
      {:error, reason} -> {:stop, {:quarantine_init_failed, reason}}
    end
  end

  # Group commit: this write and every other one already queued (up to
  # `@write_group`) go to the store in one synced batch, and each caller gets
  # that batch's answer. The rows of different hooks never share a key. The
  # group leaves `pending`, and its holds `hold_pending`, once it is answered.
  @impl true
  def handle_call({:write, class, ops}, from, state) do
    {froms, groups, n, holds} = drain_writes([from], [ops], 1, hold_count(class))

    reply =
      case Store.write(state.instance, Enum.concat(groups), sync: true) do
        :ok ->
          :ok

        {:error, error} ->
          Logger.error("[ankusa] quarantine write failed: #{inspect(error)}")
          {:error, error}
      end

    Enum.each(froms, &GenServer.reply(&1, reply))
    counters = counters_table(state.instance)
    give_back(counters, :hold_pending, holds)
    give_back(counters, :pending, n)
    {:noreply, state}
  end

  # One multi-get and one synced batch: the scan that found `hits` ran in the
  # caller, so this is all a delete holds the pen's writes up for. The counts
  # are settled here, before the reply, so they never depend on the caller.
  # Under `:skip` a claimed key is not deleted, and no key this deletes can be
  # claimed while it does; under `:override` the claims of what it deleted go.
  def handle_call({:delete, class, hits, attrs, context, claims}, _from, state)
      when class in @classes do
    table = claims_table(state.instance)
    won = if claims == :skip, do: mark(table, hits, class), else: hits
    reply = delete_present(state.instance, won, attrs, context)

    case reply do
      {:ok, deleted} ->
        give_back_hits(state.instance, class, deleted)

        if claims == :override,
          do: Enum.each(deleted, fn {key, _size} -> :ets.delete(table, key) end)

      {:error, _reason} ->
        :ok
    end

    # Only the pen deletes its own marks, and nothing else can take them.
    if claims == :skip, do: Enum.each(won, fn {key, _size} -> :ets.delete(table, key) end)

    {:reply, reply, state}
  end

  # A claimant is monitored once: its claims are reconciled when it exits.
  @impl true
  def handle_cast({:claimant, pid}, state) do
    if Map.has_key?(state.claimants, pid),
      do: {:noreply, state},
      else: {:noreply, put_in(state.claimants[pid], Process.monitor(pid))}
  end

  def handle_cast({:reconcile, pid, keys}, state),
    do: {:noreply, start_reconcile(state, %{claimant: pid, keys: keys})}

  defp drain_writes(froms, groups, n, holds) when n >= @write_group,
    do: {froms, groups, n, holds}

  defp drain_writes(froms, groups, n, holds) do
    receive do
      {:"$gen_call", from, {:write, class, ops}} ->
        drain_writes([from | froms], [ops | groups], n + 1, holds + hold_count(class))
    after
      0 -> {froms, groups, n, holds}
    end
  end

  defp hold_count(:policy), do: 1
  defp hold_count(:verification), do: 0

  # The hits still in the store, deleted in one synced batch: `{:ok, deleted}`.
  defp delete_present(_instance, [], _attrs, _context), do: {:ok, []}

  defp delete_present(instance, hits, attrs, context) do
    with {:ok, found} <- Store.multi_get(instance, :quarantine, Enum.map(hits, &elem(&1, 0))),
         present = for({hit, {:ok, _value}} <- Enum.zip(hits, found), do: hit),
         :ok <- commit_delete(instance, present, attrs, context) do
      {:ok, present}
    else
      {:error, error} ->
        Logger.error("[ankusa] quarantine delete failed: #{inspect(error)}")
        {:error, :store_unavailable}
    end
  end

  defp commit_delete(_instance, [], _attrs, _context), do: :ok

  defp commit_delete(instance, hits, nil, _context),
    do: Store.write(instance, Enum.flat_map(hits, &delete_ops(elem(&1, 0))), sync: true)

  defp commit_delete(instance, hits, attrs, context) do
    detail =
      Map.merge(Map.get(attrs, :detail, %{}), %{
        "deleted" => length(hits),
        "bytes" => hits_bytes(hits)
      })

    ops = Enum.flat_map(hits, fn {key, _size} -> delete_ops(key) end)
    Audit.commit(instance, context, Map.put(attrs, :detail, detail), ops)
  end

  defp hits_bytes(hits), do: Enum.reduce(hits, 0, fn {_key, size}, sum -> sum + size end)

  defp claims_opt(opts) do
    case Keyword.get(opts, :claims, :skip) do
      claims when claims in [:skip, :override] ->
        claims

      other ->
        raise ArgumentError, "claims must be :skip or :override, got: #{inspect(other)}"
    end
  end

  # The hits the pen won a mark on: the ones no release has claimed.
  defp mark(table, hits, class) do
    pen = self()
    Enum.filter(hits, fn {key, size} -> :ets.insert_new(table, {key, size, class, pen}) end)
  end

  # Takes `claimant`'s claim on `key`, if it still has one: `{:ok, size,
  # class}`. The select-delete of the exact row is what makes the take atomic
  # against an erase taking the same claim.
  defp take_claim(table, key, claimant) do
    case :ets.lookup(table, key) do
      [{^key, size, class, ^claimant} = row] ->
        if :ets.select_delete(table, [{row, [], [true]}]) == 1,
          do: {:ok, size, class},
          else: :none

      _other ->
        :none
    end
  end

  @doc false
  # Tell the class's counts that `entries` entries holding `bytes` left the
  # pen. For `:policy` the tenants' shares are `Ankusa.Edge.Hold.released/2`'s,
  # which calls this for the class's totals.
  @spec released(atom(), :verification | :policy, non_neg_integer(), non_neg_integer()) :: :ok
  def released(_instance, _class, 0, 0), do: :ok

  def released(instance, class, bytes, entries) do
    {bytes_key, entries_key} = class_counters(class)
    counters = counters_table(instance)
    give_back(counters, bytes_key, bytes)
    give_back(counters, entries_key, entries)
  end

  # What the `{summary_key, size}` hits that left the pen give back: for
  # `:verification` their bytes and one entry each; for `:policy` each tenant's
  # share (the key names the tenant) and the class's bytes and hooks, through
  # `Ankusa.Edge.Hold.released/2`.
  defp give_back_hits(_instance, _class, []), do: :ok

  defp give_back_hits(instance, :verification, hits),
    do: released(instance, :verification, hits_bytes(hits), length(hits))

  defp give_back_hits(instance, :policy, hits) do
    rows =
      hits
      |> Enum.group_by(
        fn {key, _size} -> key |> Keys.decode_hold_summary() |> elem(0) end,
        fn {_key, size} -> size end
      )
      |> Enum.map(fn {tenant, sizes} -> {tenant, length(sizes), Enum.sum(sizes)} end)

    Hold.released(instance, rows)
  end

  # ── claim reconcile (ADR 0008 §3) ─────────────────────────────────────────

  # A process the pen monitors, never the pen: it waits for the queue writer.
  # `keys: :all` is every claim of a claimant that exited.
  defp start_reconcile(state, job) do
    job = Map.put_new(job, :backoff, @reconcile_backoff_ms)
    instance = state.instance
    table = claims_table(instance)
    {_pid, ref} = spawn_monitor(fn -> exit({:shutdown, reconcile_run(instance, table, job)}) end)
    put_in(state.reconciling[ref], job)
  end

  # `{:reconciled, [{key, gone?}]}` or `{:reconcile_failed, reason}`.
  defp reconcile_run(instance, table, %{claimant: claimant, keys: keys}) do
    keys =
      if keys == :all,
        do: :ets.select(table, [{{:"$1", :_, :_, claimant}, [], [:"$1"]}]),
        else: keys

    with [_ | _] <- keys,
         :ok <- writer_barrier(instance),
         {:ok, found} <- Store.multi_get(instance, :quarantine, keys) do
      {:reconciled, Enum.zip_with(keys, found, fn key, read -> {key, read == :not_found} end)}
    else
      [] -> {:reconciled, []}
      {:error, reason} -> {:reconcile_failed, reason}
    end
  rescue
    error -> {:reconcile_failed, error}
  catch
    kind, reason -> {:reconcile_failed, {kind, reason}}
  end

  # The writer is past everything sent to it before this call: a system
  # request is handled after the calls already in its mailbox, with a small
  # reply and nothing copied. Never `:sys.suspend/2`: after a timeout its
  # message would still suspend the writer, with nobody left to resume it. A
  # writer that is not running has nothing in flight.
  defp writer_barrier(instance) do
    case Ankusa.whereis(instance, :queue_writer) do
      nil ->
        :ok

      writer ->
        try do
          {:ok, _statistics} = :sys.statistics(writer, :get, @barrier_timeout_ms)
          :ok
        catch
          :exit, {:noproc, _} -> :ok
          :exit, reason -> {:error, {:writer_barrier, reason}}
        end
    end
  end

  # A key gone from the store left the pen in the claimant's batch: settle it.
  # A key still there stays held: drop the claim, give nothing back. Only the
  # claimant's own claims are touched.
  defp apply_verdicts(instance, claimant, verdicts) do
    table = claims_table(instance)

    verdicts
    |> Enum.flat_map(fn {key, gone?} ->
      case take_claim(table, key, claimant) do
        {:ok, size, class} when gone? -> [{class, {key, size}}]
        _kept_or_none -> []
      end
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.each(fn {class, hits} -> give_back_hits(instance, class, hits) end)
  end

  defp has_claims?(table, claimant),
    do: :ets.select(table, [{{:_, :_, :_, claimant}, [], [true]}], 1) != :"$end_of_table"

  # What a purge says about itself: the filter and what it took (`delete/5` adds
  # the count and the bytes), never a body.
  defp purge_attrs(filter, limit) do
    filter_detail =
      for {key, value} when not is_nil(value) <- filter, into: %{}, do: {to_string(key), value}

    %{
      action: "quarantine.purge",
      resource: "quarantine",
      detail: %{"filter" => filter_detail, "limit" => limit}
    }
  end

  @impl true
  def handle_info(:sweep, state) do
    # A row whose arrival time has passed is a full bucket: dropping it admits
    # exactly what keeping it would.
    :ets.select_delete(buckets_table(state.instance), [
      {{:_, :"$1"}, [{:"=<", :"$1", System.monotonic_time()}], [true]}
    ])

    schedule_sweep()
    {:noreply, state}
  end

  # The retention sweep runs in a process of its own (`prune/1`, then the policy
  # class's `Hold.expire/1`): both ask the replayer for its jobs, which the pen
  # must never wait on.
  def handle_info(:retention, %{pruning: nil} = state) do
    instance = state.instance

    {_pid, ref} =
      spawn_monitor(fn ->
        pruned = prune(instance)

        with {:error, reason} <- Hold.expire(instance),
             do: Logger.warning("[ankusa] hold expiry failed, retrying: #{inspect(reason)}")

        case pruned do
          {:ok, %{more: true}} ->
            exit({:shutdown, :more})

          {:ok, _done} ->
            exit(:normal)

          {:error, reason} ->
            Logger.warning("[ankusa] quarantine retention failed, retrying: #{inspect(reason)}")
            exit(:normal)
        end
      end)

    {:noreply, %{state | pruning: ref}}
  end

  def handle_info(:retention, state) do
    schedule_retention(@retention_interval_ms)
    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{pruning: ref} = state) do
    schedule_retention(if reason == {:shutdown, :more}, do: 1_000, else: @retention_interval_ms)
    {:noreply, %{state | pruning: nil}}
  end

  # A reconcile finished: apply its verdicts, or run it again after a backoff.
  # Until one finishes the claims stay, and keep blocking deletes.
  def handle_info({:DOWN, ref, :process, _pid, reason}, %{reconciling: reconciling} = state)
      when is_map_key(reconciling, ref) do
    {job, reconciling} = Map.pop!(reconciling, ref)
    state = %{state | reconciling: reconciling}

    case reason do
      {:shutdown, {:reconciled, verdicts}} ->
        apply_verdicts(state.instance, job.claimant, verdicts)

      failed ->
        Logger.warning(
          "[ankusa] quarantine claim reconcile failed, retrying in #{job.backoff} ms: " <>
            inspect(failed)
        )

        next = %{job | backoff: min(job.backoff * 2, @reconcile_backoff_max_ms)}
        Process.send_after(self(), {:reconcile, next}, job.backoff)
    end

    {:noreply, state}
  end

  # A claimant exited: whatever it still claims is reconciled.
  def handle_info({:DOWN, ref, :process, pid, _reason}, %{claimants: claimants} = state)
      when :erlang.map_get(pid, claimants) == ref do
    state = %{state | claimants: Map.delete(claimants, pid)}

    if has_claims?(claims_table(state.instance), pid),
      do: {:noreply, start_reconcile(state, %{claimant: pid, keys: :all})},
      else: {:noreply, state}
  end

  def handle_info({:reconcile, job}, state), do: {:noreply, start_reconcile(state, job)}

  def handle_info(_message, state), do: {:noreply, state}

  # ── helpers ───────────────────────────────────────────────────────────────

  # The byte and entry counts, in one fold of the summaries: every summary is
  # an entry, and one that does not decode holds 0 bytes against the cap.
  defp held_totals(instance) do
    %{lo: lo, hi: hi} = Keys.family(:quarantine)

    Store.fold(instance, :quarantine, {lo, hi}, {0, 0}, fn _key, value, {bytes, entries} ->
      {:cont, {bytes + summary_size(decode_summary(value)), entries + 1}}
    end)
  end

  # The policy class's shares, in one fold of the `holds` family: `%{tenant =>
  # {hooks, bytes}}`. The tenant is the key's; a summary that does not decode
  # is a hook of 0 bytes, as in the verification class.
  defp hold_totals(instance) do
    %{lo: lo, hi: hi} = Keys.family(:holds)

    Store.fold(instance, :holds, {lo, hi}, %{}, fn key, value, shares ->
      {tenant, _received_at, _id} = Keys.decode_hold_summary(key)
      size = summary_size(decode_summary(value))
      {:cont, Map.update(shares, tenant, {1, size}, fn {h, b} -> {h + 1, b + size} end)}
    end)
  end

  # Up to `limit` hits `{summary_key, size}`, oldest first, after examining at
  # most `max_scan` keys. The budget is counted before the filter, as in
  # `page/5`: a filter that matches little must not fold the whole pen. `more`
  # is true when the budget, not `limit` or the range's end, stopped the scan.
  # An undecodable summary matches only a purge with no source/id filter, and
  # counts 0 bytes, as it did against the cap.
  defp purge_hits(instance, range, filter, limit, max_scan) do
    result =
      Store.fold(instance, :quarantine, range, {0, 0, [], false}, fn key,
                                                                     value,
                                                                     {scanned, n, hits, _more} =
                                                                       acc ->
        if scanned >= max_scan do
          {:halt, put_elem(acc, 3, true)}
        else
          decoded = decode_summary(value)

          hit? =
            case decoded do
              {:ok, summary} -> matches?(filter, summary)
              :error -> unfiltered?(filter)
            end

          cond do
            not hit? ->
              {:cont, {scanned + 1, n, hits, false}}

            n + 1 >= limit ->
              {:halt, {scanned + 1, n + 1, [{key, summary_size(decoded)} | hits], false}}

            true ->
              {:cont, {scanned + 1, n + 1, [{key, summary_size(decoded)} | hits], false}}
          end
        end
      end)

    case result do
      {:ok, {_scanned, _n, hits, more}} -> {:ok, Enum.reverse(hits), more}
      {:error, reason} -> {:error, reason}
    end
  end

  defp matches?(filter, summary) do
    keep?(filter, :source_id, Map.get(summary, :source_id)) and
      keep?(filter, :id, Map.get(summary, :id)) and tenant_ok?(filter, summary)
  end

  # An entry written before the pen kept the tenant (0.4), or imported from a
  # 0.3 data dir, has none: it belongs to `"default"`, as in
  # `Envelope.idempotency_key/1`.
  defp tenant_ok?(%{tenants: tenants}, summary) when is_list(tenants),
    do: (Map.get(summary, :tenant_id) || "default") in tenants

  defp tenant_ok?(_filter, _summary), do: true

  defp unfiltered?(filter),
    do:
      Map.get(filter, :source_id) == nil and Map.get(filter, :id) == nil and
        Map.get(filter, :tenants) == nil

  defp keep?(filter, key, value) do
    case Map.get(filter, key) do
      nil -> true
      wanted -> wanted == value
    end
  end

  @doc false
  # The bytes a `decode_summary/1` result holds against its class's ceiling: 0
  # for one that does not decode. `Ankusa.Edge.Hold` reads holds with it.
  @spec summary_size({:ok, map()} | :error) :: non_neg_integer()
  def summary_size({:ok, %{size: size}}) when is_integer(size) and size >= 0, do: size
  def summary_size(_decoded), do: 0

  @doc false
  @spec decode_summary(binary()) :: {:ok, map()} | :error
  # Trusted, internally written data (the reason may be any term), but a
  # summary a scan cannot read must not wedge it. Either class's summary.
  # Trusted, internally written data (this node's own store rows); never request input.
  # sobelow_skip ["Misc.BinToTerm"]
  def decode_summary(value) do
    case :erlang.binary_to_term(value) do
      %{} = summary -> {:ok, summary}
      _ -> :error
    end
  rescue
    ArgumentError -> :error
  end

  defp decode_held(<<"AE", _::binary>> = bin, _received_at, _id, _summary),
    do: Envelope.from_binary(bin)

  # Trusted, internally written data (this node's own store rows); never request input.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode_held(bin, received_at, id, summary) do
    case :erlang.binary_to_term(bin) do
      %{method: _} = map ->
        {:ok, struct(Envelope, map)}

      %{headers: headers, body: body} when is_list(headers) and is_binary(body) ->
        env = %Envelope{
          id: id,
          source_id: Map.get(summary, :source_id),
          tenant_id: nil,
          received_at: received_at,
          method: "POST",
          path: "/",
          headers: headers,
          body: body,
          size: byte_size(body)
        }

        {:ok, %{env | content_type: Envelope.header(env, "content-type")}}

      _ ->
        {:error, :undecodable}
    end
  rescue
    ArgumentError -> {:error, :undecodable}
  end

  # Bucket rows `{source_id | {:hold, tenant}, tat}` and the counters `{:bytes,
  # n}`, `{:entries, n}`, `{:pending, n}`, `{:hold_pending, n}`, `{:held_bytes,
  # n}`, `{:held_hooks, n}`: both written by request processes, owned (and
  # recreated at a restart) by the pen.
  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp buckets_table(instance), do: :"ankusa_quarantine_buckets_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp counters_table(instance), do: :"ankusa_quarantine_counters_#{instance}"

  # Claim rows `{summary_key, size, class, claimant}`: written by claimants and
  # by the pen's deletes, owned (and recreated empty at a restart) by the pen.
  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp claims_table(instance), do: :"ankusa_quarantine_claims_#{instance}"

  @doc false
  # The policy class's shares, `{tenant, hooks, bytes, full}` (ADR 0007 §5): one
  # row per tenant holding something, charged and given back by
  # `Ankusa.Edge.Hold` in the caller, owned (and rebuilt from the store at a
  # restart) by the pen. `full` is non-zero once the share refused a hook since
  # it last had room (`Ankusa.Edge.Hold`, the `tenant.hold_full` event).
  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  @spec shares_table(atom()) :: atom()
  def shares_table(instance), do: :"ankusa_quarantine_shares_#{instance}"

  defp new_table(name),
    do:
      :ets.new(name, [
        :set,
        :public,
        :named_table,
        read_concurrency: true,
        write_concurrency: true
      ])

  # Counters never go below zero, and a pen that is not running has nothing to
  # give back to. Nothing to give back must not touch the row: with an
  # increment of 0 the threshold of `{2, 0, 0, 0}` is an upper bound, and any
  # count above 0 would be reset to 0.
  defp give_back(_table, _key, 0), do: :ok

  defp give_back(table, key, amount) do
    :ets.update_counter(table, key, {2, -amount, 0, 0})
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp schedule_sweep, do: Process.send_after(self(), :sweep, @sweep_interval_ms)
  defp schedule_retention(ms), do: Process.send_after(self(), :retention, ms)

  defp prune_chunks(_instance, _range, 0, acc), do: {:ok, %{acc | more: true}}

  defp prune_chunks(instance, range, left, acc) do
    # No filter: every key examined is a hit, so the budget never stops a chunk.
    with {:ok, hits, _more} <- purge_hits(instance, range, %{}, @retention_chunk, @purge_max_scan) do
      case hits do
        [] ->
          {:ok, acc}

        hits ->
          with {:ok, deleted, bytes} <- prune_hits(instance, hits) do
            acc = %{acc | deleted: acc.deleted + deleted, bytes: acc.bytes + bytes}

            if length(hits) < @retention_chunk,
              do: {:ok, acc},
              else: prune_chunks(instance, range, left - 1, acc)
          end
      end
    end
  end

  # One chunk, through the pen (`delete/5`): one synced batch with its audit row
  # (the pen adds the count and the bytes), and the counts settled there.
  # `{:ok, deleted, bytes}`.
  defp prune_hits(instance, hits) do
    <<?s, oldest::64, _::binary>> = hits |> hd() |> elem(0)
    <<?s, newest::64, _::binary>> = hits |> List.last() |> elem(0)

    attrs = %{
      action: "quarantine.retention",
      resource: "quarantine",
      detail: %{"oldest_received_at" => oldest, "newest_received_at" => newest}
    }

    with {:ok, deleted} <- delete(instance, :verification, hits, attrs, Context.system()) do
      bytes = hits_bytes(deleted)

      if deleted != [] do
        Ankusa.Telemetry.emit([:quarantine, :pruned], %{count: length(deleted), bytes: bytes}, %{
          instance: instance,
          class: :verification
        })
      end

      {:ok, length(deleted), bytes}
    end
  end
end
