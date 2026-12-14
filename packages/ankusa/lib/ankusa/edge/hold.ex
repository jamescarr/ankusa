defmodule Ankusa.Edge.Hold do
  @moduledoc """
  The quarantine pen's policy class (ADR 0007 §5): verified hooks held for a
  tenant, with the reason `:quota_exceeded` or `:suspended`, until they are
  released or purged.

  A hold is two keys in the pen's column family, written by the pen's group
  commit like a verification quarantine: the summary at
  `Keys.hold_summary(tenant, received_at, id)` and the envelope at
  `Keys.hold_body/3`. They lead with the tenant, so a tenant's holds are one
  contiguous range, oldest first.

  A hold is bounded by, in this order (ADR 0007 §5):

    1. the tenant's **share**, `max_hooks` and `max_bytes`: one row per tenant
       in the pen's share table, charged, compared and undone in the caller. A
       hook bigger than `max_bytes` on its own is admitted when the tenant holds
       nothing, as in the batchers;
    2. the tenant's **write bucket**: `burst` holds back to back, refilled
       `rate` a second (GCRA, one row keyed `{:hold, tenant}` in the pen's
       bucket table, dropped by the pen's sweep once it is full again), so a
       tenant flooding past its quota writes to the pen at that rate and no
       faster, whatever its own `rate` limit is;
    3. the class's **ceiling**, `quarantine.hold_total_bytes` for the node, of
       its own: the verification class's `quarantine.max_bytes` neither counts
       these bytes nor is counted by them;
    4. the class's **waiting writes**: of the pen's #{1_000}, at most #{500}
       are holds, so the verification class always has the other half;
    5. the pen's #{1_000} **waiting writes**, which both classes share.

  Whatever refuses the hook after the share took it gives the share back, and
  after the bucket took its token gives the token back. The only wait is the
  pen's group commit, which is the hold's store commit.

  ## Reading and deleting holds

  `recent/3` lists holds tenant by tenant in name order, each tenant's newest
  first; `page/6` walks them ascending for a release; `purge/4` deletes the
  oldest first. All three read the store in the caller, never through the pen,
  and examine at most #{100_000} keys a call. Every delete, a purge's and a tenant
  erase's (`purge_tenant/2`), is one call into the pen (ADR 0008 §1), which
  gives each deleted hold back to its tenant's share and to the class's counts
  before it answers, and leaves a hold a release has claimed where it is.

  ## Releasing and expiring holds

  A `kind: :quarantine` replay job with `class: :policy`
  (`Ankusa.Dispatch.Replayer`) releases holds: it pages them with `page/6`,
  claims them in the pen (ADR 0008 §2), reads each one's envelope
  (`envelope/2`) and commits it as a hook without verifying it again. `expire/1`
  deletes what was held longer than its tenant's hold period; the pen's hourly
  retention process runs it after the verification class's sweep.
  """

  require Logger

  alias Ankusa.Audit.Context
  alias Ankusa.Edge.{Quarantine, Quota, RateLimiter}
  alias Ankusa.{Envelope, Store}
  alias Ankusa.Queue.Tenants
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  @max_ms 0xFFFF_FFFF_FFFF_FFFF
  # The most keys one `recent/3` or `purge/4` call examines, counted before
  # its filter, as `Ankusa.Edge.Quarantine.purge/4` counts them.
  @max_scan 100_000
  # The holds a tenant erase deletes per synced batch.
  @erase_batch 500
  # The holds an expiry deletes per synced batch, and the tenants it reads from
  # the share table at a time.
  @expire_batch 1_000
  @expire_tenants 1_000
  @day_ms 86_400_000

  @type reason :: :quota_exceeded | :suspended

  @typedoc """
  `:tenants`, a list of tenant ids (`nil`: every tenant), keeps those tenants'
  holds; `:reason`, `:source_id` and `:id` match the summary; `:since` and
  `:until` (ms, inclusive) bound `received_at`.
  """
  @type filter :: %{
          optional(:tenants) => [String.t()] | nil,
          optional(:reason) => reason() | nil,
          optional(:source_id) => String.t() | nil,
          optional(:id) => String.t() | nil,
          optional(:since) => non_neg_integer() | nil,
          optional(:until) => non_neg_integer() | nil
        }
  @type share :: %{
          required(:max_hooks) => pos_integer(),
          required(:max_bytes) => pos_integer(),
          optional(:rate) => number(),
          optional(:burst) => pos_integer(),
          optional(atom()) => term()
        }

  @doc """
  Durably hold `env` for its tenant. `:ok` once both keys are on disk;
  `:hold_full` when the tenant's share has no room for it; `{:rate_limited,
  retry_after_ms}` when the tenant's write bucket is empty; `:full` when the
  class's ceiling (`quarantine.hold_total_bytes`) has none; `{:error,
  :overload}` when #{500} holds, or #{1_000} writes of either class, already
  wait for the pen; `{:error, :tenant_erasing}` while the tenant is being
  erased; `{:error, :store_unavailable}` when the store refused the write, or
  the pen is not running or did not answer. A refusal leaves every count and
  the bucket as it found them, except a pen that did not answer in time: the
  write may still land, so the share, the token and the class keep it counted,
  as `Ankusa.Edge.Quarantine.put/3` does.

  `share` is the tenant's `max_hooks` and `max_bytes`, and its write bucket's
  `rate` (holds a second) and `burst`, which default to the node's
  `quarantine.hold_rate` and `quarantine.hold_burst`; other keys are ignored.
  `Ankusa.Edge.RateLimiter.hold_share/2` is the tenant's: its limit's `hold`
  over the node's values. The caller applies the stored-header policy to `env`
  first.
  """
  @spec put(atom(), Envelope.t(), reason(), share()) ::
          :ok
          | :hold_full
          | :full
          | {:rate_limited, pos_integer()}
          | {:error, :overload | :store_unavailable | :tenant_erasing}
  def put(instance, %Envelope{} = env, reason, %{max_hooks: _, max_bytes: _} = share)
      when reason in [:quota_exceeded, :suspended] do
    tenant = Tenants.normalize(env.tenant_id)

    if Gate.closed?(instance, tenant),
      do: {:error, :tenant_erasing},
      else: shared_put(instance, env, reason, tenant, share)
  rescue
    # The pen's tables went with the pen: it is restarting.
    ArgumentError -> {:error, :store_unavailable}
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  defp shared_put(instance, env, reason, tenant, share) do
    %{max_hooks: max_hooks, max_bytes: max_bytes} = share
    held = Envelope.to_binary(%{env | seq: nil})

    {summary, size} =
      Quarantine.sized_summary(
        %{
          id: env.id,
          source_id: env.source_id,
          tenant_id: tenant,
          received_at: env.received_at,
          reason: reason
        },
        held
      )

    shares = Quarantine.shares_table(instance)

    # Charge, compare, undo: two racers at the edge of a share see different
    # counts, so a tenant never holds more than its share.
    [hooks, bytes, full] =
      :ets.update_counter(shares, tenant, [{2, 1}, {3, size}, {4, 0}], {tenant, 0, 0, 0})

    if hooks > max_hooks or (bytes > max_bytes and hooks > 1) do
      uncharge(shares, tenant, 1, size, false)
      if full == 0, do: flag_full(instance, shares, tenant, share)
      :hold_full
    else
      ops = [
        {:put, :quarantine, Keys.hold_summary(tenant, env.received_at, env.id), summary},
        {:put, :quarantine, Keys.hold_body(tenant, env.received_at, env.id), held}
      ]

      case bucketed_write(instance, tenant, share, ops, size) do
        :ok ->
          :ok

        refused ->
          uncharge(shares, tenant, 1, size, false)
          refused
      end
    end
  end

  # The first refusal since the share last had room wins its `full` flag (0 to
  # 1; every later racer sees 2) and tells `Ankusa.Edge.Quota`, which announces
  # `tenant.hold_full` (ADR 0007 §9). A row a release deleted meanwhile has room
  # again: nothing to announce.
  defp flag_full(instance, shares, tenant, %{max_hooks: max_hooks, max_bytes: max_bytes}) do
    case :ets.update_counter(shares, tenant, [{4, 1, 1, 2}, {2, 0}, {3, 0}]) do
      [1, hooks, bytes] ->
        Quota.crossed(instance, :hold_full, tenant, %{
          held: %{hooks: hooks, bytes: bytes},
          max_hooks: max_hooks,
          max_bytes: max_bytes
        })

      _already ->
        :ok
    end
  rescue
    ArgumentError -> :ok
  end

  @doc false
  # The announcement of a full share could not be committed: the flag goes, so
  # the next refusal announces it again.
  @spec unflag(atom(), String.t()) :: :ok
  def unflag(instance, tenant) do
    :ets.update_element(Quarantine.shares_table(instance), tenant, {4, 0})
    :ok
  rescue
    ArgumentError -> :ok
  end

  # The tenant's write bucket, then the pen (the class's ceiling and waiting
  # writes, the pen's waiting writes, the group commit). A refusal after the
  # token was taken gives it back; one that did not answer keeps it.
  defp bucketed_write(instance, tenant, share, ops, size) do
    limits = Ankusa.config(instance).quarantine
    bucket = {:hold, tenant}
    rate = Map.get(share, :rate, limits.hold_rate)
    burst = Map.get(share, :burst, limits.hold_burst)

    case Quarantine.charge_bucket(instance, bucket, rate, burst) do
      {:error, {:rate_limited, retry_after_ms}} ->
        {:rate_limited, retry_after_ms}

      {:ok, increment} ->
        case Quarantine.write(instance, :policy, ops, size) do
          :ok ->
            :ok

          refused ->
            Quarantine.refund_bucket(instance, bucket, increment)
            refused
        end
    end
  end

  @doc """
  What `tenant` holds on this node: `%{hooks: n, bytes: n}`, from its share
  row. A tenant holding nothing, or a pen that is not running, is zeros.
  """
  @spec held(atom(), String.t()) :: %{hooks: non_neg_integer(), bytes: non_neg_integer()}
  def held(instance, tenant) do
    case :ets.lookup(Quarantine.shares_table(instance), tenant) do
      [{^tenant, hooks, bytes, _full}] -> %{hooks: hooks, bytes: bytes}
      [] -> %{hooks: 0, bytes: 0}
    end
  rescue
    ArgumentError -> %{hooks: 0, bytes: 0}
  end

  @doc """
  At most `limit` holds matching `filter` (`:tenants`, `:reason`, `:since`,
  `:until`): tenants in name order, each tenant's newest first, read by a
  reverse fold of the tenant's range. Summaries only (`id`, `source_id`,
  `tenant_id`, `received_at`, `reason`, `size`), never a body. Reads the store
  in the caller and examines at most #{100_000} keys, so it never queues behind
  a write; a summary that does not decode is not listed.
  """
  @spec recent(atom(), non_neg_integer(), filter()) :: {:ok, [map()]} | {:error, term()}
  def recent(instance, limit, filter \\ %{})

  def recent(_instance, 0, _filter), do: {:ok, []}

  def recent(instance, limit, filter) when is_integer(limit) and limit > 0 and is_map(filter) do
    recent_tenants(instance, tenants(Map.get(filter, :tenants)), filter, limit, @max_scan, [])
  end

  @doc """
  A paged scan over the holds of `tenants` (a list, or `nil` for every
  tenant), ascending by key: tenant by tenant in name order, each oldest first.
  Keeps the holds matching `filter` (`:reason`, `:source_id`, `:id`,
  `:since`, `:until`) and resumes after `cursor`, the last key of the previous
  page (`nil` for the first). Stops after `limit` hits or `max_scan` keys
  examined, counted before the filter; a summary that does not decode is
  scanned and skipped. Returns `Ankusa.Edge.Quarantine.page/5`'s shape: the hits
  as `{summary_key, summary}`, the last key examined (`nil` when nothing was),
  whether the walk ran off the end of its last range, and the keys examined.
  """
  @spec page(
          atom(),
          [String.t()] | nil,
          filter(),
          binary() | nil,
          pos_integer(),
          pos_integer()
        ) ::
          {:ok, [{binary(), map()}], binary() | nil, boolean(), non_neg_integer()}
          | {:error, term()}
  def page(instance, tenants, filter, cursor, limit, max_scan)
      when is_integer(limit) and limit > 0 and is_integer(max_scan) and max_scan > 0 do
    walk(instance, tenants, filter, cursor, limit, max_scan, &page_hit/3)
  end

  @doc """
  Delete up to `limit` holds matching `filter` (`:tenants`, `:reason`,
  `:source_id`, `:id`, `:since`, `:until`), oldest first within a tenant and
  tenants in name order, in one synced batch with the purge's audit row
  (`quarantine.purge`, with `"class" => "policy"`, the filter, the count and
  the bytes as its `detail`). Returns how many went, the bytes they held, and
  `more`: `true` when the call examined #{100_000} keys without finding `limit`
  matches or reaching the end, so later holds may match.

  The scan runs in the caller; the delete is one call into the pen (ADR 0008
  §1), which gives the tenants' shares and the class's counts back before it
  answers, and skips a hold a release has claimed. A purge that finds nothing
  calls nothing and writes no audit row. A pen that does not answer, or a
  store that cannot be read, is `{:error,
  :store_unavailable}`. Options: `audit:`, the `Ankusa.Audit.Context` of the
  change.
  """
  @spec purge(atom(), filter(), pos_integer(), keyword()) ::
          {:ok, %{deleted: non_neg_integer(), bytes: non_neg_integer(), more: boolean()}}
          | {:error, :store_unavailable}
  def purge(instance, filter, limit, opts \\ [])
      when is_map(filter) and is_integer(limit) and limit > 0 do
    case walk(instance, Map.get(filter, :tenants), filter, nil, limit, @max_scan, &purge_hit/3) do
      {:ok, hits, _last, exhausted?, _scanned} ->
        more = length(hits) < limit and not exhausted?
        delete_hits(instance, hits, filter, limit, more, opts)

      {:error, error} ->
        Logger.error("[ankusa] hold purge failed: #{inspect(error)}")
        {:error, :store_unavailable}
    end
  end

  @doc """
  Delete every hold of `tenant`, for its erase: its prefix, oldest first, in
  synced batches of #{500}, each one call into the pen with `claims: :override`
  (a release of an erased tenant commits nothing, so its claims do not protect
  the holds). The erase's own audit row covers it, so no batch writes one.
  Returns what went.
  """
  @spec purge_tenant(atom(), String.t()) ::
          {:ok, %{holds: non_neg_integer(), hold_bytes: non_neg_integer()}} | {:error, term()}
  def purge_tenant(instance, tenant) when is_binary(tenant) do
    {lower, upper} = Keys.range(Keys.hold_prefix(tenant))
    erase_from(instance, lower, upper, %{holds: 0, hold_bytes: 0})
  end

  @doc """
  The held envelope for a `page/6` hit, read from the hold's envelope key:
  `{:error, :not_found}` when it is gone (a purge or a release took the hold
  first), `{:error, :undecodable}` or `{:error, :unsupported_envelope_version}`
  when it cannot be read, any other `{:error, reason}` when the store could not
  answer.
  """
  @spec envelope(atom(), {binary(), map()}) :: {:ok, Envelope.t()} | {:error, term()}
  def envelope(instance, {<<?h, rest::binary>>, _summary}) do
    case Store.get(instance, :quarantine, <<?g, rest::binary>>) do
      {:ok, bin} -> Envelope.from_binary(bin)
      :not_found -> {:error, :not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Delete the holds older than their tenant's hold period: for every tenant with
  holds (the pen's share table, #{1_000} tenants at a time), the holds received
  more than `RateLimiter.hold_share(instance, tenant).days` days ago (the
  tenant's limit as it is now, else `quarantine.retention_days`), oldest first,
  in synced batches of at most #{1_000}. A hold a live `class: :policy`
  quarantine replay job can still reach (received at or after the earliest
  `since` of one) stays, and everything stays while the replayer cannot say.
  Each batch is one call into the pen (ADR 0008 §1) with
  its audit row (`quarantine.retention`, with `"class" => "policy"` and the
  tenant), which gives the holds back to the tenant's share and the class's
  counts before it answers and leaves a hold a release has claimed where it is,
  and emits `[:ankusa, :quarantine, :pruned]` (`count`, `bytes`; `class:
  :policy`). Returns what went; a pen that is not running, or a store that
  cannot be read or written, is `{:error, reason}`, with what earlier batches
  deleted already gone.
  """
  @spec expire(atom()) ::
          {:ok, %{deleted: non_neg_integer(), bytes: non_neg_integer()}} | {:error, term()}
  def expire(instance) do
    with {:ok, floor} <- Ankusa.Replay.live_floor(instance, :quarantine, :since, :policy) do
      match = [{{:"$1", :_, :_, :_}, [], [:"$1"]}]

      instance
      |> Quarantine.shares_table()
      |> :ets.select(match, @expire_tenants)
      |> expire_tenants(instance, System.system_time(:millisecond), floor, %{deleted: 0, bytes: 0})
    end
  rescue
    # The share table went with the pen: it is restarting.
    ArgumentError -> {:error, :store_unavailable}
  end

  defp expire_tenants(:"$end_of_table", _instance, _now, _floor, acc), do: {:ok, acc}

  defp expire_tenants({tenants, continuation}, instance, now, floor, acc) do
    result =
      Enum.reduce_while(tenants, {:ok, acc}, fn tenant, {:ok, acc} ->
        # `min/2` with `:infinity` (no live job) is the cutoff: an atom sorts
        # after every number.
        until = min(now - RateLimiter.hold_share(instance, tenant).days * @day_ms, floor) - 1

        case expire_tenant(instance, tenant, until, acc) do
          {:ok, acc} -> {:cont, {:ok, acc}}
          {:error, _reason} = error -> {:halt, error}
        end
      end)

    with {:ok, acc} <- result,
         do: expire_tenants(:ets.select(continuation), instance, now, floor, acc)
  end

  defp expire_tenant(_instance, _tenant, until, acc) when until < 0, do: {:ok, acc}

  defp expire_tenant(instance, tenant, until, acc) do
    {lower, upper} = tenant_range(tenant, nil, until)
    expire_from(instance, tenant, lower, upper, acc)
  end

  defp expire_from(instance, tenant, lower, upper, acc) do
    with {:ok, {_scanned, n, newest_first, last}} <-
           fold(instance, {lower, upper}, %{}, @expire_batch, @max_scan, &purge_hit/3),
         {:ok, deleted} <- expire_batch(instance, tenant, Enum.reverse(newest_first)) do
      acc = %{deleted: acc.deleted + length(deleted), bytes: acc.bytes + bytes(deleted)}

      # A claimed hold is skipped, so the next batch starts past the last key
      # read, not past the last one deleted.
      if n < @expire_batch,
        do: {:ok, acc},
        else: expire_from(instance, tenant, last <> <<0>>, upper, acc)
    end
  end

  defp expire_batch(_instance, _tenant, []), do: {:ok, []}

  defp expire_batch(instance, tenant, [{oldest, _} | _] = hits) do
    {_tenant, oldest_at, _id} = Keys.decode_hold_summary(oldest)
    {_tenant, newest_at, _id} = hits |> List.last() |> elem(0) |> Keys.decode_hold_summary()

    attrs = %{
      action: "quarantine.retention",
      resource: "quarantine",
      tenant: tenant,
      detail: %{
        "class" => "policy",
        "tenant" => tenant,
        "oldest_received_at" => oldest_at,
        "newest_received_at" => newest_at
      }
    }

    with {:ok, deleted} <- Quarantine.delete(instance, :policy, hits, attrs, Context.system()) do
      if deleted != [] do
        Ankusa.Telemetry.emit(
          [:quarantine, :pruned],
          %{count: length(deleted), bytes: bytes(deleted)},
          %{instance: instance, class: :policy}
        )
      end

      {:ok, deleted}
    end
  end

  @doc false
  # Holds left the pen (a purge, a release, an expiry, an erase): each
  # `{tenant, hooks, bytes}` comes off that tenant's share, never below zero,
  # which clears the row's `full` flag and deletes a row left at zero, and their
  # sum comes off the class's counts.
  @spec released(atom(), [{String.t(), non_neg_integer(), non_neg_integer()}]) :: :ok
  def released(instance, rows) when is_list(rows) do
    shares = Quarantine.shares_table(instance)

    {hooks, bytes} =
      Enum.reduce(rows, {0, 0}, fn {tenant, hooks, bytes}, {all_hooks, all_bytes} ->
        uncharge(shares, tenant, hooks, bytes, true)
        {all_hooks + hooks, all_bytes + bytes}
      end)

    Quarantine.released(instance, :policy, bytes, hooks)
  end

  # Takes `hooks` and `bytes` off a share row, floored at zero (a give-back of
  # 0 is left out: with an increment of 0 the threshold is an upper bound, and
  # any count above it would be reset), clears `full` when holds left (not when
  # a refusal undoes its own charge), and deletes the row once both are zero.
  # The select-delete matches the zero row exactly, so a charge that lands in
  # between keeps it.
  defp uncharge(_shares, _tenant, 0, 0, _clear_full?), do: :ok

  defp uncharge(shares, tenant, hooks, bytes, clear_full?) do
    ops = for {pos, n} <- [{2, hooks}, {3, bytes}], n > 0, do: {pos, -n, 0, 0}
    :ets.update_counter(shares, tenant, ops, {tenant, 0, 0, 0})
    if clear_full?, do: :ets.update_element(shares, tenant, {4, 0})
    :ets.select_delete(shares, [{{tenant, 0, 0, :_}, [], [true]}])
    :ok
  rescue
    ArgumentError -> :ok
  end

  # ── reading ─────────────────────────────────────────────────────────────────

  # The tenants to read, in name order: the ones given, or every tenant with
  # holds, found one seek at a time.
  defp tenants(nil), do: {:seek, Keys.family(:holds).lo}
  defp tenants(tenants) when is_list(tenants), do: {:list, tenants |> Enum.uniq() |> Enum.sort()}

  defp next_tenant(_instance, {:list, []}), do: {:ok, nil}
  defp next_tenant(_instance, {:list, [tenant | rest]}), do: {:ok, {tenant, {:list, rest}}}

  defp next_tenant(instance, {:seek, from}) do
    case Store.first(instance, :holds, {from, Keys.family(:holds).hi}) do
      {:ok, {key, _value}} ->
        {tenant, _received_at, _id} = Keys.decode_hold_summary(key)
        {:ok, {tenant, {:seek, tenant_end(tenant)}}}

      other ->
        other
    end
  end

  defp recent_tenants(instance, iter, filter, left, budget, acc) do
    with {:ok, {tenant, iter}} <- next_tenant(instance, iter),
         range = tenant_range(tenant, Map.get(filter, :since), Map.get(filter, :until)),
         {:ok, {scanned, n, entries, _last}} <-
           fold(instance, range, filter, left, budget, &page_hit/3, reverse: true) do
      # A reverse fold meets the newest first; the hits are kept newest last.
      acc = [entries |> Enum.reverse() |> Enum.map(&elem(&1, 1)) | acc]
      left = left - n
      budget = budget - scanned

      if left <= 0 or budget <= 0,
        do: {:ok, acc |> Enum.reverse() |> Enum.concat()},
        else: recent_tenants(instance, iter, filter, left, budget, acc)
    else
      {:ok, nil} -> {:ok, acc |> Enum.reverse() |> Enum.concat()}
      {:error, reason} -> {:error, reason}
    end
  end

  # One linear fold of the family for every tenant; one fold of each tenant's
  # range, narrowed to `since..until`, for a list of them.
  defp walk(instance, nil, filter, cursor, limit, max_scan, hit) do
    %{lo: lo, hi: hi} = Keys.family(:holds)
    lower = if cursor, do: cursor <> <<0>>, else: lo

    with {:ok, acc} <- fold(instance, {lower, hi}, filter, limit, max_scan, hit),
         do: finish(acc, limit, max_scan)
  end

  defp walk(instance, tenants, filter, cursor, limit, max_scan, hit) when is_list(tenants) do
    {from, resume} =
      case cursor do
        nil -> {nil, nil}
        key -> {key |> Keys.decode_hold_summary() |> elem(0), key <> <<0>>}
      end

    {:list, sorted} = tenants(tenants)

    sorted
    |> Enum.drop_while(&(from != nil and &1 < from))
    |> Enum.reduce_while({:ok, {0, 0, [], nil}}, fn tenant, {:ok, acc} ->
      {lower, upper} = tenant_range(tenant, Map.get(filter, :since), Map.get(filter, :until))
      lower = if tenant == from, do: max(lower, resume), else: lower

      case fold(instance, {lower, upper}, filter, limit, max_scan, hit, [], acc) do
        {:ok, {scanned, n, _hits, _last} = acc} when scanned >= max_scan or n >= limit ->
          {:halt, {:ok, acc}}

        {:ok, acc} ->
          {:cont, {:ok, acc}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, acc} -> finish(acc, limit, max_scan)
      {:error, reason} -> {:error, reason}
    end
  end

  # Only running off the last range means every hold in it was examined.
  defp finish({scanned, n, hits, last}, limit, max_scan),
    do: {:ok, Enum.reverse(hits), last, n < limit and scanned < max_scan, scanned}

  # `{scanned, hits_n, hits (newest first), last_key}`. The budget is checked
  # before the filter, so a filter that matches little cannot fold the class.
  defp fold(instance, range, filter, limit, max_scan, hit, opts \\ [], acc \\ {0, 0, [], nil})

  defp fold(_instance, {lower, upper}, _filter, _limit, _max_scan, _hit, _opts, acc)
       when lower >= upper,
       do: {:ok, acc}

  defp fold(instance, range, filter, limit, max_scan, hit, opts, acc) do
    Store.fold(
      instance,
      :holds,
      range,
      acc,
      fn
        _key, _value, {scanned, _n, _hits, _last} = state when scanned >= max_scan ->
          {:halt, state}

        key, value, {scanned, n, hits, _last} ->
          case hit.(key, value, filter) do
            {:hit, found} when n + 1 >= limit ->
              {:halt, {scanned + 1, n + 1, [found | hits], key}}

            {:hit, found} ->
              {:cont, {scanned + 1, n + 1, [found | hits], key}}

            :skip ->
              {:cont, {scanned + 1, n, hits, key}}
          end
      end,
      opts
    )
  end

  defp page_hit(key, value, filter) do
    with {:ok, summary} <- Quarantine.decode_summary(value),
         true <- matches?(filter, key, summary) do
      {:hit, {key, summary}}
    else
      _ -> :skip
    end
  end

  # An undecodable summary matches only a purge with no reason, source or id
  # filter, and counts 0 bytes, as it does against the share.
  defp purge_hit(key, value, filter) do
    decoded = Quarantine.decode_summary(value)

    hit? =
      case decoded do
        {:ok, summary} ->
          matches?(filter, key, summary)

        :error ->
          in_window?(filter, key) and
            Enum.all?([:reason, :source_id, :id], &(Map.get(filter, &1) == nil))
      end

    if hit?, do: {:hit, {key, Quarantine.summary_size(decoded)}}, else: :skip
  end

  defp matches?(filter, key, summary) do
    in_window?(filter, key) and
      Enum.all?([:reason, :source_id, :id], fn field ->
        case Map.get(filter, field) do
          nil -> true
          wanted -> Map.get(summary, field) == wanted
        end
      end)
  end

  # `since..until` from the key, which carries `received_at`.
  defp in_window?(filter, key) do
    {_tenant, received_at, _id} = Keys.decode_hold_summary(key)
    since = Map.get(filter, :since)
    until = Map.get(filter, :until)
    (since == nil or received_at >= since) and (until == nil or received_at <= until)
  end

  # The tenant's summaries received in `since..until` (ms, inclusive; `nil` is
  # unbounded), half-open. A bound outside 64 bits is clamped, never wrapped.
  defp tenant_range(tenant, since, until) do
    prefix = Keys.hold_prefix(tenant)
    lower = <<prefix::binary, (since || 0) |> max(0) |> min(@max_ms)::64>>

    upper =
      if until == nil or until >= @max_ms,
        do: tenant_end(tenant),
        else: <<prefix::binary, max(until + 1, 0)::64>>

    {lower, upper}
  end

  # The first key past every summary of `tenant`: its prefix ends with a 0.
  defp tenant_end(tenant), do: <<?h, tenant::binary, 1>>

  # ── deleting ────────────────────────────────────────────────────────────────

  defp delete_hits(_instance, [], _filter, _limit, more, _opts),
    do: {:ok, %{deleted: 0, bytes: 0, more: more}}

  defp delete_hits(instance, hits, filter, limit, more, opts) do
    case Quarantine.delete(
           instance,
           :policy,
           hits,
           purge_attrs(filter, limit),
           Context.from_opts(opts)
         ) do
      {:ok, deleted} ->
        {:ok, %{deleted: length(deleted), bytes: bytes(deleted), more: more}}

      {:error, :store_unavailable} = error ->
        error
    end
  end

  # What a purge says about itself: the class, the filter and what it took
  # (`Quarantine.delete/5` adds the count and the bytes), never a body.
  defp purge_attrs(filter, limit) do
    filter_detail =
      for {key, value} when not is_nil(value) <- filter, into: %{} do
        {Atom.to_string(key), if(is_atom(value), do: Atom.to_string(value), else: value)}
      end

    %{
      action: "quarantine.purge",
      resource: "quarantine",
      detail: %{"class" => "policy", "filter" => filter_detail, "limit" => limit}
    }
  end

  defp erase_from(instance, lower, upper, counts) do
    result =
      Store.fold(instance, :holds, {lower, upper}, {0, []}, fn key, value, {n, hits} ->
        hits = [{key, Quarantine.summary_size(Quarantine.decode_summary(value))} | hits]
        if n + 1 >= @erase_batch, do: {:halt, {n + 1, hits}}, else: {:cont, {n + 1, hits}}
      end)

    with {:ok, {n, [{last, _size} | _] = newest_first}} <- result,
         {:ok, deleted} <-
           Quarantine.delete(
             instance,
             :policy,
             Enum.reverse(newest_first),
             nil,
             Context.system(),
             claims: :override
           ) do
      counts = %{
        holds: counts.holds + length(deleted),
        hold_bytes: counts.hold_bytes + bytes(deleted)
      }

      if n < @erase_batch,
        do: {:ok, counts},
        else: erase_from(instance, last <> <<0>>, upper, counts)
    else
      {:ok, {0, []}} -> {:ok, counts}
      {:error, reason} -> {:error, reason}
    end
  end

  defp bytes(hits), do: Enum.reduce(hits, 0, fn {_key, size}, sum -> sum + size end)
end
