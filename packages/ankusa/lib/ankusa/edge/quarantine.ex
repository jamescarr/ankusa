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

  Each record is two keys in this node's `Ankusa.Store`, committed in one synced
  batch: a small summary (id, source, tenant, time, reason, size) that
  `recent/2` and `page/5` list, and the whole envelope, which `envelope/2`
  reads back. `put/3` answers `:ok` only once both are on disk.
  """

  use GenServer

  require Logger

  alias Ankusa.{Audit, Config, Envelope, Store}
  alias Ankusa.Audit.Context
  alias Ankusa.Edge.RateLimiter
  alias Ankusa.Queue.Tenants
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  # Idle buckets are dropped this often (a missing bucket is a full one).
  @sweep_interval_ms 60_000
  @max_ms 0xFFFF_FFFF_FFFF_FFFF
  @delete_timeout_ms 60_000
  # The most keys one `purge/4` call examines, counted before its filter.
  @purge_max_scan 100_000
  @retention_interval_ms 3_600_000
  @retention_chunk 1_000
  @retention_chunks 100

  # How long a caller waits for the pen's group commit before it answers 503. A
  # write still queued then may land afterwards, so the caller keeps its token
  # and its bytes counted.
  @write_timeout_ms 5_000
  # Writes waiting for the pen (queued or in the group being committed).
  @max_pending 1_000
  # The most writes one group commit takes.
  @write_group 256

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
  def validate_config!(%Config{quarantine: %{burst: burst, rate: rate, max_bytes: max_bytes}}) do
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
    limits = Ankusa.config(instance).quarantine
    source_id = env.source_id

    case charge(instance, source_id, limits) do
      {:error, {:rate_limited, retry_after_ms}} ->
        refused(:rate_limited, instance, source_id, tenant)
        {:rate_limited, retry_after_ms}

      {:ok, increment} ->
        case reserve_and_write(instance, env, reason, limits.max_bytes) do
          :ok ->
            :ok

          :full ->
            refund(instance, source_id, increment)
            refused(:full, instance, source_id, tenant)
            :full

          {:error, _reason} = error ->
            refund(instance, source_id, increment)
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
    case charge(instance, source_id, Ankusa.config(instance).quarantine) do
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
  # Tell the pen that `entries` entries holding `bytes` left it. Only a release
  # (`Dispatch.Replayer`) still calls it: a purge, the retention sweep and an
  # erase are settled inside `delete/5`. PEN-3 moves the release to claims and
  # makes this private. A no-op when the pen is not running on this node.
  @spec released(atom(), non_neg_integer(), non_neg_integer()) :: :ok
  def released(_instance, 0, 0), do: :ok

  def released(instance, bytes, entries)
      when is_integer(bytes) and bytes >= 0 and is_integer(entries) and entries >= 0 do
    counters = counters_table(instance)
    give_back(counters, :bytes, bytes)
    give_back(counters, :entries, entries)
  end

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
  # retention sweep and a tenant erase; HLD-4 adds the `:policy` class. Of
  # `hits` (`{summary_key, size}`, found by a scan in the caller) the pen deletes
  # the ones still in the store in one synced batch, with the audit row `attrs`
  # describes (its `detail` gains `"deleted"` and `"bytes"`) or, for `nil`, with
  # none, and takes their bytes and one entry each off its counts before it
  # replies. A caller that times out or dies therefore changes nothing, and no
  # caller gives anything back itself. Returns the hits it deleted: one a release
  # deleted after the scan is not deleted, counted or given back twice. Nothing
  # left to delete writes nothing.
  #
  # A node without the `:edge` role runs no pen, so no counts: the same presence
  # check and batch run in the caller, for entries left from when it had one.
  @spec delete(
          atom(),
          :verification,
          [{binary(), non_neg_integer()}],
          map() | nil,
          Context.t()
        ) :: {:ok, [{binary(), non_neg_integer()}]} | {:error, :store_unavailable}
  def delete(_instance, :verification, [], _attrs, %Context{}), do: {:ok, []}

  def delete(instance, :verification = class, hits, attrs, %Context{} = context)
      when is_list(hits) and (is_map(attrs) or is_nil(attrs)) do
    if Config.role?(Ankusa.config(instance), :edge) do
      GenServer.call(
        Ankusa.via(instance, :quarantine),
        {:delete, class, hits, attrs, context},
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
  its counts before it answers. An entry a live `kind: :quarantine` replay job can
  still reach (received at or after the earliest `since` of one) stays; so does
  everything while the replayer cannot say. Runs hourly, in a process of its own;
  callable on its own. `more` says a pass's budget, not the end of the pen,
  stopped it. Emits `[:ankusa, :quarantine, :pruned]` (`count`, `bytes`) per batch.
  """
  @spec prune(atom()) ::
          {:ok, %{deleted: non_neg_integer(), bytes: non_neg_integer(), more: boolean()}}
          | {:error, term()}
  def prune(instance) do
    days = Ankusa.config(instance).quarantine.retention_days
    cutoff = System.system_time(:millisecond) - days * 86_400_000

    with {:ok, floor} <- Ankusa.Replay.live_floor(instance, :quarantine, :since) do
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
  show how full the pen is). Three reads of the pen's counters in the caller
  and the instance's config: no scan, no call to the pen. A pen that is not
  running (its tables went with it) is `{:error, :store_unavailable}`.
  """
  @spec held(atom()) ::
          {:ok,
           %{
             bytes: non_neg_integer(),
             entries: non_neg_integer(),
             pending: non_neg_integer(),
             max_bytes: pos_integer()
           }}
          | {:error, :store_unavailable}
  def held(instance) do
    counters = counters_table(instance)

    {:ok,
     %{
       bytes: :ets.lookup_element(counters, :bytes, 2),
       entries: :ets.lookup_element(counters, :entries, 2),
       pending: :ets.lookup_element(counters, :pending, 2),
       max_bytes: Ankusa.config(instance).quarantine.max_bytes
     }}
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

  @doc "The store ops that delete the entry under `summary_key`: both of its keys."
  @spec delete_ops(binary()) :: [Store.op()]
  def delete_ops(<<?s, received_at::64, id::binary>> = summary_key) do
    [
      {:delete, :quarantine, summary_key},
      {:delete, :quarantine, Keys.quarantine_body(received_at, id)}
    ]
  end

  @doc false
  # The summary as stored, with `:size` — the bytes the entry's two keys hold,
  # to within the few that `:size` itself adds. `Ankusa.Store.Migrate` uses it
  # so imported entries count against the cap like written ones.
  @spec encode_summary(map(), binary()) :: binary()
  def encode_summary(summary, held_bin), do: summary |> sized(held_bin) |> elem(0)

  defp sized(summary, held_bin) do
    size = byte_size(:erlang.term_to_binary(summary)) + byte_size(held_bin)
    {:erlang.term_to_binary(Map.put(summary, :size, size)), size}
  end

  # ── request-side admission ────────────────────────────────────────────────

  defp charge(instance, source_id, %{burst: burst, rate: rate}) do
    {increment, capacity} =
      RateLimiter.gcra(System.convert_time_unit(1, :second, :native), rate, burst, 1)

    case RateLimiter.hit_bucket(buckets_table(instance), source_id, increment, capacity) do
      :ok -> {:ok, increment}
      {:error, {:rate_limited, _retry_after_ms}} = denied -> denied
    end
  end

  # Moves the row's arrival time back by what `charge/3` moved it forward: a
  # refusal after the token was taken must not have cost the source anything.
  # A row the sweep deleted meanwhile was a full bucket already.
  defp refund(instance, source_id, increment) do
    :ets.update_counter(buckets_table(instance), source_id, {2, -increment})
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

  # Charge first, compare, undo on refusal: two racers at the edge of a cap see
  # different counts, so the pen never passes `max_bytes` or `@max_pending`.
  defp reserve_and_write(instance, env, reason, max_bytes) do
    held = Envelope.to_binary(%{env | seq: nil})

    {summary, size} =
      sized(
        %{
          id: env.id,
          source_id: env.source_id,
          tenant_id: env.tenant_id,
          received_at: env.received_at,
          reason: reason
        },
        held
      )

    counters = counters_table(instance)

    cond do
      :ets.update_counter(counters, :bytes, {2, size}) > max_bytes ->
        give_back(counters, :bytes, size)
        :full

      :ets.update_counter(counters, :pending, {2, 1}) > @max_pending ->
        give_back(counters, :pending, 1)
        give_back(counters, :bytes, size)
        {:error, :overload}

      true ->
        :ets.update_counter(counters, :entries, {2, 1})

        ops = [
          {:put, :quarantine, Keys.quarantine_summary(env.received_at, env.id), summary},
          {:put, :quarantine, Keys.quarantine_body(env.received_at, env.id), held}
        ]

        # The pen takes this write off `pending` once it has answered it, so a
        # caller that gave up (the exit goes to `put/3`) still counts while its
        # message is queued, and keeps its bytes and its entry counted.
        case GenServer.call(Ankusa.via(instance, :quarantine), {:write, ops}, @write_timeout_ms) do
          :ok ->
            :ok

          {:error, _reason} ->
            give_back(counters, :bytes, size)
            give_back(counters, :entries, 1)
            {:error, :store_unavailable}
        end
    end
  end

  # ── server ────────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)

    # The cap is only as good as the count: refuse to start rather than guess
    # an empty pen.
    case held_totals(instance) do
      {:ok, {bytes, entries}} ->
        new_table(buckets_table(instance))
        counters = new_table(counters_table(instance))
        :ets.insert(counters, [{:bytes, bytes}, {:entries, entries}, {:pending, 0}])

        schedule_sweep()
        schedule_retention(@retention_interval_ms)
        {:ok, %{instance: instance, pruning: nil}}

      {:error, reason} ->
        {:stop, {:quarantine_init_failed, reason}}
    end
  end

  # Group commit: this write and every other one already queued (up to
  # `@write_group`) go to the store in one synced batch, and each caller gets
  # that batch's answer. The rows of different hooks never share a key.
  @impl true
  def handle_call({:write, ops}, from, state) do
    {froms, groups, n} = drain_writes([from], [ops], 1)

    reply =
      case Store.write(state.instance, Enum.concat(groups), sync: true) do
        :ok ->
          :ok

        {:error, error} ->
          Logger.error("[ankusa] quarantine write failed: #{inspect(error)}")
          {:error, error}
      end

    Enum.each(froms, &GenServer.reply(&1, reply))
    give_back(counters_table(state.instance), :pending, n)
    {:noreply, state}
  end

  # One multi-get and one synced batch: the scan that found `hits` ran in the
  # caller, so this is all a delete holds the pen's writes up for. The counts
  # are settled here, before the reply, so they never depend on the caller.
  def handle_call({:delete, :verification, hits, attrs, context}, _from, state) do
    reply = delete_present(state.instance, hits, attrs, context)

    case reply do
      {:ok, deleted} ->
        counters = counters_table(state.instance)
        give_back(counters, :bytes, hits_bytes(deleted))
        give_back(counters, :entries, length(deleted))

      {:error, _reason} ->
        :ok
    end

    {:reply, reply, state}
  end

  defp drain_writes(froms, groups, n) when n >= @write_group, do: {froms, groups, n}

  defp drain_writes(froms, groups, n) do
    receive do
      {:"$gen_call", from, {:write, ops}} -> drain_writes([from | froms], [ops | groups], n + 1)
    after
      0 -> {froms, groups, n}
    end
  end

  # The hits still in the store, deleted in one synced batch: `{:ok, deleted}`.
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

  # The retention sweep runs in a process of its own (`prune/1`): it asks the
  # replayer for its jobs, which the pen must never wait on.
  def handle_info(:retention, %{pruning: nil} = state) do
    instance = state.instance

    {_pid, ref} =
      spawn_monitor(fn ->
        case prune(instance) do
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

  defp summary_size({:ok, %{size: size}}) when is_integer(size) and size >= 0, do: size
  defp summary_size(_decoded), do: 0

  # Trusted, internally written data (the reason may be any term), but a
  # summary a scan cannot read must not wedge it.
  # Trusted, internally written data (this node's own store rows); never request input.
  # sobelow_skip ["Misc.BinToTerm"]
  defp decode_summary(value) do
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

  # Bucket rows `{source_id, tat}` and the counters `{:bytes, n}`, `{:entries,
  # n}`, `{:pending, n}`: both written by request processes, owned (and
  # recreated at a restart) by the pen.
  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp buckets_table(instance), do: :"ankusa_quarantine_buckets_#{instance}"

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp counters_table(instance), do: :"ankusa_quarantine_counters_#{instance}"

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
          instance: instance
        })
      end

      {:ok, length(deleted), bytes}
    end
  end
end
