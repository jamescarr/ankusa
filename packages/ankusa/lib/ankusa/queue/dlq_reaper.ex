defmodule Ankusa.Queue.DlqReaper do
  @moduledoc """
  Keeps the dead-letter queue bounded (`queue.dlq`), without ever discarding a
  hook the provider was told `201` for.

  A dead row is evicted when it is older than `queue.dlq.retention_days`, and
  oldest first while the DLQ holds more than `queue.dlq.max_rows` rows or
  `queue.dlq.max_bytes` stored bytes (the node's `dead` and `dead_bytes`
  counters, one read), and **only while its hook is still recoverable**: no
  archive obligation is left for it, and a segment the catalogue can find holds
  its id (`Ankusa.Storage.fetch/2` answers after the hook is reclaimed), or it is
  a hook a 0.3 node archived. A row that fails the test is skipped, never
  deleted: the compactor drains the archive, the next pass evicts what it
  archived, and that is what keeps the disk flat.

  A DLQ that is still over a ceiling after a pass has nothing left to evict, so
  the node cannot drain: `full?/1` turns `true` (the gauge `ankusa_dlq_full`, a
  warning in the log) and the edge answers new hooks `503 dlq_full` with
  `Retry-After: 60` until a pass finds the DLQ under its ceilings again. An
  acked hook is never deleted to make room.

  **A tenant's share** (ADR 0009 §1). `queue.dlq.max_rows_per_tenant` and
  `max_bytes_per_tenant` cap one tenant's dead rows, read from its own `dead`
  and `dead_bytes` counters. A tenant over its share loses its own oldest rows
  that may go (the same test), read from its `?X` range, with the reasons
  `"max_rows_per_tenant"` and `"max_bytes_per_tenant"`. A tenant still over its
  share when that step ends is *full*: its name goes into an ETS set this
  process owns (at most 10 000 names; a tenant that does not fit is logged and
  admitted), `full?/2` is one `:ets.member/2` in the caller, and the edge
  answers that tenant's new hooks `503 dlq_tenant_full`, and no other tenant's.
  It leaves the set at the first pass that finds it under. A pass examines the
  tenants it found full before and the next 1 000 tenants with dead rows from a
  cursor over the `?X` index (one seek each), which wraps at the end; nothing is
  persisted, so after a restart the walk starts over.

  **A pass**, every 10 s: the shares, then the node's ceilings, then
  `retention_days`, so the two steps that decide a refusal run before the one
  that tidies. They share the pass's 40 chunks of 500 rows: the shares and the
  ceilings may spend three quarters between them and retention has the last
  quarter, plus what they left. In the shares step the tenants over a share take
  turns, one chunk each a round. The next pass runs after 100 ms only when this
  one evicted something and its budget, not the work, stopped it.

  One process per instance, in the dispatch domain next to the Pipeline and the
  Replayer. Every eviction runs in this process and each batch inside the
  Replayer (`{:exclusive, fun}`), so a replay job cannot revive a row it is
  deleting. A batch is at most `@chunk` rows of one tenant, written in one
  synced batch with its audit row (`dlq.evict`, or `dlq.purge` for an operator's
  `DELETE /v1/dlq`): the audit row carries the count, the bytes and the range of
  seqs and ids, not one row per hook. Every batch emits `[:ankusa, :dlq,
  :evicted]` (`count`, `bytes`; metadata `tenant`, `reason` and the `ids` and
  `seqs` evicted).
  """

  use GenServer

  require Logger

  alias Ankusa.{Audit, Storage, Store, Telemetry}
  alias Ankusa.Audit.Context
  alias Ankusa.Queue.{Archive, Deliveries, Reclaim, Tenants}
  alias Ankusa.Queue.Deliveries.Counters
  alias Ankusa.Store.Keys

  @interval_ms 10_000
  @backoff_ms 100
  @chunk 500
  @max_scan 5_000
  @max_chunks 40
  @scan_tenants 1_000
  @max_full 10_000
  @day_ms 86_400_000
  @call_timeout_ms 120_000

  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :dlq_reaper))
  end

  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.fetch!(opts, :instance)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @doc """
  Whether the DLQ is over a ceiling with nothing left that may be evicted: the
  edge refuses new hooks while it is. A `:persistent_term` read, set by the
  reaper only when the answer changes, so the request path pays nothing.
  """
  @spec full?(atom()) :: boolean()
  def full?(instance), do: :persistent_term.get({__MODULE__, instance}, false)

  @doc """
  Whether `tenant_id` (`nil` is the tenant `"default"`) is over its share of the
  DLQ with nothing more evicted for it: the edge refuses its new hooks while it
  is. One `:ets.member/2` in the caller; `false` while the reaper is not running.
  """
  @spec full?(atom(), String.t() | nil) :: boolean()
  def full?(instance, tenant_id) do
    :ets.member(table(instance), Tenants.normalize(tenant_id))
  rescue
    ArgumentError -> false
  end

  @doc "How many tenants are full (`full?/2`): the gauge `ankusa_dlq_tenants_full`."
  @spec tenants_full(atom()) :: non_neg_integer()
  def tenants_full(instance) do
    case :ets.info(table(instance), :size) do
      :undefined -> 0
      size -> size
    end
  end

  @doc """
  One pass, synchronously: evict what the tenants' shares, the node's ceilings
  and retention allow. `{:ok, %{evicted: n, full: boolean, tenants_full: n,
  more: boolean}}`; `more` says the pass's budget, not the end of the work,
  stopped it. `opts` override the pass's `:chunk` (rows a chunk) and
  `:max_chunks` (chunks a pass), and for a test or a drill `:tenants` (tenants
  read from the cursor a pass) and `:max_full` (the set's cap); nothing in
  production passes them.
  """
  @spec reap(atom(), keyword()) ::
          {:ok,
           %{
             evicted: non_neg_integer(),
             full: boolean(),
             tenants_full: non_neg_integer(),
             more: boolean()
           }}
          | {:error, term()}
  def reap(instance, opts \\ []), do: call(instance, {:reap, opts})

  @doc false
  # The delay before the next pass: soon only after a pass that evicted
  # something and was stopped by its budget; a pass that spent its budget on rows
  # that may not go waits the full interval, as does one that failed.
  @spec next_delay({:ok, map()} | {:error, term()}) :: pos_integer()
  def next_delay({:ok, %{more: true, evicted: evicted}}) when evicted > 0, do: @backoff_ms
  def next_delay(_result), do: @interval_ms

  @doc """
  Evict the dead rows matching `filter` (`:source_id`; `:tenants`, a list of
  tenant ids or `nil`; `:since` / `:until`, inclusive bounds on the dead-letter
  time, ms), at most `limit` of them, the oldest first, under the same rule as
  the reaper: a row whose hook is not archived is skipped and counted in
  `unarchived`, never deleted. `opts[:audit]` is the caller's
  `Ankusa.Audit.Context`. `more` says matching rows may remain past `limit` or
  the pass's scan budget.
  """
  @spec evict(atom(), map(), pos_integer(), keyword()) ::
          {:ok,
           %{
             deleted: non_neg_integer(),
             bytes: non_neg_integer(),
             unarchived: non_neg_integer(),
             more: boolean()
           }}
          | {:error, term()}
  def evict(instance, filter, limit, opts \\ []) when is_map(filter) and limit > 0,
    do: call(instance, {:evict, filter, limit, Context.from_opts(opts)})

  defp call(instance, message) do
    GenServer.call(Ankusa.via(instance, :dlq_reaper), message, @call_timeout_ms)
  catch
    :exit, _reason -> {:error, :store_unavailable}
  end

  # ── GenServer ─────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    Process.flag(:trap_exit, true)
    set_full(instance, false)
    :ets.new(table(instance), [:named_table, :set, :protected, read_concurrency: true])
    Process.send_after(self(), :tick, @interval_ms)
    {:ok, %{instance: instance, over: %{}, cursor: 0, turn: 0}}
  end

  @impl true
  def terminate(_reason, %{instance: instance}),
    do: :persistent_term.erase({__MODULE__, instance})

  @impl true
  def handle_call({:reap, opts}, _from, state) do
    {result, state} = reap_pass(state, opts)
    {:reply, result, state}
  end

  def handle_call({:evict, filter, limit, context}, _from, state),
    do: {:reply, operator_evict(state.instance, filter, limit, context), state}

  @impl true
  def handle_info(:tick, state) do
    {result, state} = reap_pass(state, [])

    with {:error, reason} <- result do
      Logger.warning("[ankusa] dlq reaper pass failed, retrying: #{inspect(reason)}")
    end

    Process.send_after(self(), :tick, next_delay(result))
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  # ── a pass ────────────────────────────────────────────────────────────────

  # The shares, the node's ceilings, retention: the first two may spend
  # `front` chunks between them, retention has the rest. `{result, state}`.
  defp reap_pass(%{instance: instance} = state, opts) do
    dlq = Ankusa.config(instance).queue.dlq
    chunk = Keyword.get(opts, :chunk, @chunk)
    max_chunks = Keyword.get(opts, :max_chunks, @max_chunks)
    front = max_chunks - div(max_chunks, 4)
    cutoff = System.system_time(:millisecond) - dlq.retention_days * @day_ms
    %{lo: lo, hi: hi} = Keys.family(:dead)

    with {:ok, shares, state} <- shares_step(state, dlq, chunk, front, opts),
         {:ok, trimmed} <-
           evict_range(instance, {lo, hi}, &over_reason(&1, dlq), %{
             chunk: chunk,
             chunks: max(front - shares.chunks, 0)
           }),
         {:ok, aged} <-
           evict_range(
             instance,
             {lo, <<?x, cutoff::64>>},
             fn _ -> {:ok, "retention", chunk} end,
             %{
               chunk: chunk,
               chunks: max(max_chunks - shares.chunks - trimmed.chunks, 0)
             }
           ),
         {:ok, counters} <- Counters.read(instance, 0) do
      full = over_reason(counters, dlq) != :under
      set_full(instance, full)

      {{:ok,
        %{
          evicted: shares.deleted + trimmed.deleted + aged.deleted,
          full: full,
          tenants_full: tenants_full(instance),
          more: shares.more or trimmed.more or aged.more
        }}, state}
    else
      {:error, reason} -> {{:error, reason}, state}
    end
  end

  # ── a tenant's share ──────────────────────────────────────────────────────

  # The tenants found full before and the next `:tenants` ordinals with dead rows
  # from the cursor; those over a share take turns, one chunk each a round,
  # until none is left that is over and evicted something, or `budget` chunks are
  # spent. Fullness is read from the counters when the step ends.
  defp shares_step(%{instance: instance} = state, dlq, chunk, budget, opts) do
    scan = Keyword.get(opts, :tenants, @scan_tenants)

    with {:ok, found, exhausted?} <- Deliveries.dead_ords(instance, state.cursor, scan),
         examined = (Map.keys(state.over) ++ found) |> Enum.uniq() |> Enum.sort(),
         {:ok, overs} <- over_shares(instance, examined, dlq),
         {:ok, done} <- share_rounds(instance, rotate(overs, state.turn), dlq, chunk, budget),
         {:ok, still} <- over_shares(instance, overs, dlq) do
      state = mark_full(state, still, Keyword.get(opts, :max_full, @max_full))
      cursor = if exhausted?, do: 0, else: List.last(found)
      {:ok, done, %{state | cursor: cursor, turn: done.turn}}
    end
  end

  # The ordinals of `ords` over a share, in order: two counter reads of all of
  # them.
  defp over_shares(_instance, [], _dlq), do: {:ok, []}

  defp over_shares(instance, ords, dlq) do
    with {:ok, rows} <- Counters.read_field(instance, ords, :dead),
         {:ok, bytes} <- Counters.read_field(instance, ords, :dead_bytes) do
      over =
        for {ord, dead, dead_bytes} <- Enum.zip([ords, rows, bytes]),
            dead > dlq.max_rows_per_tenant or dead_bytes > dlq.max_bytes_per_tenant,
            do: ord

      {:ok, over}
    end
  end

  # The tenants after the one served last go first, so successive passes that
  # run out of budget do not always serve the same tenants.
  defp rotate(ords, turn) do
    {before, rest} = Enum.split_with(ords, &(&1 <= turn))
    rest ++ before
  end

  defp share_rounds(instance, ords, dlq, chunk, budget) do
    job = %{instance: instance, dlq: dlq, chunk: chunk}
    share_round(job, ords, [], budget, %{deleted: 0, chunks: 0, more: false, turn: 0})
  end

  # `queue` is this round's tenants, `next` the next round's (reversed).
  defp share_round(_job, [], [], _left, acc), do: {:ok, acc}
  defp share_round(_job, _queue, _next, 0, acc), do: {:ok, %{acc | more: true}}

  defp share_round(job, [], next, left, acc),
    do: share_round(job, Enum.reverse(next), [], left, acc)

  # A tenant's turn: one chunk of its oldest rows while it is over a share. It
  # stays in the rounds while a turn evicts something.
  defp share_round(job, [ord | rest], next, left, acc) do
    with {:ok, counters} <- Counters.read(job.instance, ord) do
      case share_reason(counters, job.dlq) do
        :under -> share_round(job, rest, next, left, acc)
        {:ok, reason, hint} -> share_turn(job, {ord, reason, hint}, {rest, next, left}, acc)
      end
    end
  end

  defp share_turn(job, {ord, reason, hint}, {rest, next, left}, acc) do
    with {:ok, candidates} <- Deliveries.dead_candidates_of(job.instance, ord, job.chunk),
         {:ok, done} <-
           evict_chunk(job.instance, candidates, reason, Context.system(), min(job.chunk, hint)) do
      acc = %{acc | deleted: acc.deleted + done.deleted, chunks: acc.chunks + 1, turn: ord}
      next = if done.deleted > 0, do: [ord | next], else: next
      share_round(job, rest, next, left - 1, acc)
    end
  end

  # `{:ok, reason, rows_over}` while the tenant is over a share, `:under` when it
  # is not.
  defp share_reason(counters, dlq) do
    cond do
      counters.dead > dlq.max_rows_per_tenant ->
        {:ok, "max_rows_per_tenant", counters.dead - dlq.max_rows_per_tenant}

      counters.dead_bytes > dlq.max_bytes_per_tenant ->
        average = max(div(counters.dead_bytes, max(counters.dead, 1)), 1)

        {:ok, "max_bytes_per_tenant",
         div(counters.dead_bytes - dlq.max_bytes_per_tenant, average) + 1}

      true ->
        :under
    end
  end

  # The set follows `still`, the ordinals still over a share: a tenant no longer
  # over leaves it, one newly over enters while the set has room.
  defp mark_full(%{instance: instance, over: over} = state, still, max_full) do
    still = MapSet.new(still)
    {kept, left} = Enum.split_with(over, fn {ord, _name} -> MapSet.member?(still, ord) end)

    for {_ord, name} <- left do
      :ets.delete(table(instance), name)

      Logger.info(
        "[ankusa] tenant #{inspect(name)} is under its share of the dead-letter queue; " <>
          "accepting its hooks again"
      )
    end

    kept = Map.new(kept)

    {over, unfit} =
      still
      |> Enum.reject(&Map.has_key?(kept, &1))
      |> Enum.sort()
      |> Enum.reduce({kept, 0}, fn ord, {over, unfit} ->
        if map_size(over) < max_full,
          do: {enter_full(instance, ord, over), unfit},
          else: {over, unfit + 1}
      end)

    if unfit > 0 do
      Logger.warning(
        "[ankusa] #{unfit} tenant(s) over their share of the dead-letter queue do not fit " <>
          "the set of #{max_full} full tenants and are still admitted; the node's " <>
          "queue.dlq.max_rows / max_bytes bound the DLQ"
      )
    end

    %{state | over: over}
  end

  defp enter_full(instance, ord, over) do
    case Tenants.name(instance, ord) do
      {:ok, name} ->
        :ets.insert(table(instance), {name})

        Logger.warning(
          "[ankusa] tenant #{inspect(name)} is over queue.dlq.max_rows_per_tenant / " <>
            "max_bytes_per_tenant with nothing more evicted for it: refusing its new hooks " <>
            "with 503 dlq_tenant_full (an acked hook is never deleted to make room)"
        )

        Map.put(over, ord, name)

      # A tombstoned or unreadable ordinal has no name to refuse; the next pass
      # looks again.
      _ ->
        over
    end
  end

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp table(instance), do: :"ankusa_dlq_full_#{instance}"

  # `{:ok, reason}` while the DLQ is over a ceiling, `:under` when it is not.
  defp over_reason(counters, dlq) do
    cond do
      counters.dead > dlq.max_rows ->
        {:ok, "max_rows", counters.dead - dlq.max_rows}

      counters.dead_bytes > dlq.max_bytes ->
        average = max(div(counters.dead_bytes, max(counters.dead, 1)), 1)
        {:ok, "max_bytes", div(counters.dead_bytes - dlq.max_bytes, average) + 1}

      true ->
        :under
    end
  end

  defp set_full(instance, full) do
    key = {__MODULE__, instance}

    if :persistent_term.get(key, false) != full do
      if full do
        Logger.warning(
          "[ankusa] the dead-letter queue is over queue.dlq.max_rows / max_bytes and has no row " <>
            "left whose hook is archived: refusing new hooks with 503 dlq_full until the " <>
            "archive drains (an acked hook is never deleted to make room)"
        )
      else
        Logger.info("[ankusa] the dead-letter queue is under its ceilings; accepting hooks again")
      end

      :persistent_term.put(key, full)
    end

    :ok
  end

  # ── operator purge ────────────────────────────────────────────────────────

  defp operator_evict(instance, filter, limit, context) do
    %{lo: lo, hi: hi} = Keys.family(:dead)

    range = {
      case Map.get(filter, :since) do
        nil -> lo
        since -> <<?x, since::64>>
      end,
      case Map.get(filter, :until) do
        nil -> hi
        until -> <<?x, until + 1::64>>
      end
    }

    scan_filter = Map.take(filter, [:source_id, :tenants])

    with {:ok, done} <-
           evict_range(instance, range, fn _ -> {:ok, "purge", @chunk} end, %{
             filter: scan_filter,
             chunks: @max_chunks,
             cap: limit,
             context: context
           }) do
      {:ok, Map.take(done, [:deleted, :bytes, :unarchived, :more])}
    end
  end

  # ── the eviction loop ─────────────────────────────────────────────────────

  @empty %{deleted: 0, bytes: 0, unarchived: 0, chunks: 0, more: false}

  # Walks `range` oldest first, `opts.chunk` (default `@chunk`) candidates at a
  # time. `reason_fun` takes the node's counters and answers `{:ok, reason,
  # hint}` to keep evicting on that reason, `:under` to stop. `opts.cap` bounds
  # the rows evicted (default `:infinity`: no bound) and `opts.chunks` the chunks
  # walked; `more` in the result says a bound, not the end of the range or of
  # the reason, stopped the walk.
  defp evict_range(instance, range, reason_fun, opts) do
    job = %{
      instance: instance,
      filter: Map.get(opts, :filter, %{}),
      cap: Map.get(opts, :cap, :infinity),
      chunk: Map.get(opts, :chunk, @chunk),
      reason_fun: reason_fun,
      context: Map.get(opts, :context, Context.system())
    }

    walk(job, range, opts.chunks, @empty)
  end

  defp walk(job, range, chunks, acc) do
    want = if job.cap == :infinity, do: job.chunk, else: min(job.chunk, job.cap - acc.deleted)

    if want <= 0 do
      {:ok, %{acc | more: true}}
    else
      with {:ok, counters} <- Counters.read(job.instance, 0) do
        case job.reason_fun.(counters) do
          :under ->
            {:ok, acc}

          {:ok, _reason, _hint} when chunks == 0 ->
            {:ok, %{acc | more: true}}

          {:ok, reason, hint} ->
            walk_chunk(job, range, chunks, acc, min(want, hint), reason)
        end
      end
    end
  end

  defp walk_chunk(job, {_lower, upper} = range, chunks, acc, want, reason) do
    with {:ok, candidates, last, exhausted?} <-
           Deliveries.dead_candidates(job.instance, range, job.filter, job.chunk, @max_scan),
         {:ok, done} <- evict_chunk(job.instance, candidates, reason, job.context, want) do
      acc = %{
        acc
        | deleted: acc.deleted + done.deleted,
          bytes: acc.bytes + done.bytes,
          unarchived: acc.unarchived + done.unarchived,
          chunks: acc.chunks + 1
      }

      if exhausted? or last == nil,
        do: {:ok, acc},
        else: walk(job, {last <> <<0>>, upper}, chunks - 1, acc)
    end
  end

  # One chunk: the rows whose hook is recoverable are evicted (a synced batch per
  # tenant with its audit row), the others are counted and left.
  defp evict_chunk(_instance, [], _reason, _context, _want),
    do: {:ok, %{deleted: 0, bytes: 0, unarchived: 0}}

  defp evict_chunk(instance, candidates, reason, context, want) do
    with {:ok, recoverable, unarchived} <- split_recoverable(instance, candidates),
         {:ok, evicted} <-
           evict_by_tenant(instance, Enum.take(recoverable, want), reason, context) do
      {:ok,
       %{
         deleted: length(evicted),
         bytes: evicted |> Enum.map(& &1.size) |> Enum.sum(),
         unarchived: unarchived
       }}
    end
  end

  defp evict_by_tenant(_instance, [], _reason, _context), do: {:ok, []}

  defp evict_by_tenant(instance, recoverable, reason, context) do
    recoverable
    |> Enum.group_by(fn {_key, _seq, _sink, ord, _source, _id} -> ord end)
    |> Enum.reduce_while({:ok, []}, fn {ord, group}, {:ok, done} ->
      case evict_group(instance, ord, group, reason, context) do
        {:ok, evicted} -> {:cont, {:ok, done ++ evicted}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp evict_group(instance, ord, group, reason, context) do
    tenant =
      case Tenants.name(instance, ord) do
        {:ok, name} -> name
        _ -> nil
      end

    with {:ok, ops, evicted} <- Deliveries.evict_ops(instance, group),
         :ok <- commit(instance, context, audit_attrs(tenant, reason, evicted), ops) do
      pairs = Enum.map(evicted, &{&1.seq, Keys.cleared(&1.seq, 0, &1.sink)})

      # A failed reclaim only defers: the markers stay, and the sweep finds them.
      with {:error, why} <- Reclaim.run(instance, pairs) do
        Logger.warning("[ankusa] hook reclaim after a dlq eviction deferred: #{inspect(why)}")
      end

      emit(instance, tenant, reason, evicted)
      {:ok, evicted}
    end
  end

  # The batch, inside the Replayer so no replay step revives a row it deletes.
  defp commit(instance, context, attrs, ops) do
    exclusive(instance, fn -> Audit.commit(instance, context, attrs, ops) end)
  end

  defp exclusive(instance, fun) do
    case Ankusa.whereis(instance, :replayer) do
      pid when is_pid(pid) -> GenServer.call(pid, {:exclusive, fun}, :infinity)
      nil -> fun.()
    end
  end

  defp audit_attrs(tenant, reason, evicted) do
    seqs = Enum.map(evicted, & &1.seq)
    ids = for %{id: id} when is_binary(id) <- evicted, do: id

    %{
      action: if(reason == "purge", do: "dlq.purge", else: "dlq.evict"),
      tenant: tenant,
      resource: "dlq",
      detail: %{
        "reason" => reason,
        "count" => length(evicted),
        "bytes" => evicted |> Enum.map(& &1.size) |> Enum.sum(),
        "seqs" => [Enum.min(seqs), Enum.max(seqs)],
        "ids" => if(ids == [], do: [], else: [Enum.min(ids), Enum.max(ids)])
      }
    }
  end

  defp emit(instance, tenant, reason, evicted) do
    Telemetry.emit(
      [:dlq, :evicted],
      %{count: length(evicted), bytes: evicted |> Enum.map(& &1.size) |> Enum.sum()},
      %{
        instance: instance,
        tenant_id: tenant,
        reason: reason,
        ids: Enum.map(evicted, & &1.id),
        seqs: Enum.map(evicted, & &1.seq)
      }
    )
  end

  # ── is the hook recoverable? ──────────────────────────────────────────────

  # `{:ok, recoverable, unarchived_count}`. A candidate is recoverable when its
  # hook has no archive obligation left and a segment index (or a 0.3 location)
  # holds its id.
  defp split_recoverable(instance, candidates) do
    seqs = Enum.map(candidates, fn {_key, seq, _sink, _ord, _source, _id} -> seq end)

    with {:ok, obligations} <-
           Store.multi_get(instance, :index, Enum.map(seqs, &Keys.archive_pending/1)) do
      {recoverable, _cache, skipped} =
        candidates
        |> Enum.zip(obligations)
        |> Enum.reduce({[], %{}, 0}, fn {candidate, obligation}, {keep, cache, skipped} ->
          {_key, seq, _sink, _ord, _source, id} = candidate

          if is_binary(id) and obligation == :not_found do
            {found?, cache} = archived?(instance, seq, id, cache)
            if found?, do: {[candidate | keep], cache, skipped}, else: {keep, cache, skipped + 1}
          else
            {keep, cache, skipped + 1}
          end
        end)

      {:ok, Enum.reverse(recoverable), skipped}
    end
  end

  # `{boolean, cache}`: `cache` holds the index object of every segment read so
  # far in this chunk.
  defp archived?(instance, seq, id, cache) do
    case Archive.legacy_location(instance, id) do
      {:ok, _location} ->
        {true, cache}

      :error ->
        case Archive.segment_at(instance, seq) do
          {:ok, %{last_seq: last, idx_key: idx_key} = row} when last >= seq ->
            {index, cache} = segment_index(instance, row, idx_key, cache)
            {is_map(index) and Map.has_key?(index, id), cache}

          _ ->
            {false, cache}
        end
    end
  end

  defp segment_index(instance, row, idx_key, cache) do
    case cache do
      %{^idx_key => index} ->
        {index, cache}

      _ ->
        index =
          case Storage.segment_index(instance, row) do
            {:ok, index} -> index
            :error -> nil
          end

        {index, Map.put(cache, idx_key, index)}
    end
  end
end
