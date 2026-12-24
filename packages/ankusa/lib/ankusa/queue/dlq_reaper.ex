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
  a hook a 0.3 node archived, **or the overflow sink confirmed its dead letter**
  (below). A row that fails both tests is skipped, never deleted: the compactor
  drains the archive, the next pass evicts what it archived, and that is what
  keeps the disk flat.

  A DLQ that is still over a ceiling after a pass has nothing left to evict, so
  the node cannot drain: `full?/1` turns `true` (the gauge `ankusa_dlq_full`, a
  warning in the log) and the edge answers new hooks `503 dlq_full` with
  `Retry-After: 60` until a pass finds the DLQ under its ceilings again. An
  acked hook is never deleted to make room.

  **A tenant's share** (ADR 0009 §1). `queue.dlq.max_rows_per_tenant` and
  `max_bytes_per_tenant` cap one tenant's dead rows, read from its own `dead`
  and `dead_bytes` counters. A tenant over its share loses its own oldest rows
  that may go (the same test), read from its `?X` range, with the reasons
  `"max_rows_per_tenant"` and `"max_bytes_per_tenant"`; while the overflow sink
  may still be offered rows, a chunk of them that evicted nothing (rows the sink
  refused for good) is walked past to the rows behind it. A tenant still over its
  share when that step ends is *full*: its name goes into an ETS set this
  process owns (at most 10 000 names; a tenant that does not fit is logged and
  admitted), `full?/2` is one `:ets.member/2` in the caller, and the edge
  answers that tenant's new hooks `503 dlq_tenant_full`, and no other tenant's.
  It leaves the set at the first pass that finds it under. A pass examines the
  tenants it found full before and the next 1 000 tenants with dead rows from a
  cursor over the `?X` index (one seek each), which wraps at the end; nothing is
  persisted, so after a restart the walk starts over.

  **The overflow sink** (ADR 0009 §3). With `queue.dlq.overflow_sink` set, the
  rows a chunk is about to evict on the reaper's own account (retention, a
  share, a ceiling; never an operator's purge) are published first, archived or
  not: their delivery rows and hooks are read with two multi-gets, and each
  hook goes to the sink with `ctx.dead_letter` (`Ankusa.Sink.Message`'s field)
  through `Ankusa.Sink.attempt/5` and `Ankusa.Sink.safe_deliver/4`, in a task of
  this process's own `Task.Supervisor`, at most 8 at a time and each under
  `dispatch.attempt_timeout_ms`, once a row a pass. A row the sink confirmed is
  evicted; any other falls back to the archived test, and a chunk that may
  evict fewer rows than it wants tries the rows behind them. A row the sink
  refused for good (a `:permanent` failure) is entered in a named ETS table
  this process owns (`:"ankusa_dlq_refused_<instance>"`, `seq => retry_at`, an
  hour on, at most 10 000 rows, the expired ones dropped at the start of every
  pass; a refusal that does not fit is not remembered) and is not offered again
  before then, so a cluster of such rows never holds up the rows behind it.
  `overflow_refused/1` is the table's size. A round in which the sink confirmed
  nothing ends the pass's publishing when one of its failures is not a refusal
  the table remembered (the sink is down, throttling or timing out, or the
  table is full), and the pass reports `stalled: true`, so the next one waits
  the full 10 s; that round logs one warning naming the sink's module, how many
  attempts failed and the first failure's reason, cut to 1 024 bytes (never the
  sink's opts), so a failing sink is at most one line every 10 s; a round of
  remembered refusals only goes on. A pass publishes
  for 30 s at most from its start, the shares and the ceilings for the first
  22.5 s of it, and one that stops for time says `more`. Every round emits
  `[:ankusa, :dlq, :overflow]` (`count`; `tenant_id`, `result`: `"published"`
  or `"failed"`) once per tenant and result.

  **A pass**, every 10 s: the shares, then the node's ceilings, then
  `retention_days`, so the two steps that decide a refusal run before the one
  that tidies. They share the pass's 40 chunks of 500 rows: the shares and the
  ceilings may spend three quarters between them and retention has the last
  quarter, plus what they left. In the shares step the tenants over a share take
  turns, one chunk each a round. The next pass runs after 100 ms only when this
  one evicted something, did not stall and its budget, not the work, stopped it.

  One process per instance, in the dispatch domain next to the Pipeline and the
  Replayer. Every eviction runs in this process and each batch inside the
  Replayer (`{:exclusive, fun}`), so a replay job cannot revive a row it is
  deleting: the batch is built there, and keeps only the rows whose dead key is
  still there, so a row a replay revived while its dead letter was being
  published stays. A batch is at most `@chunk` rows of one tenant, written in one
  synced batch with its audit row (`dlq.evict`, or `dlq.purge` for an operator's
  `DELETE /v1/dlq`): the audit row carries the count, the bytes, the range of
  seqs and ids and, on `dlq.evict`, `published` (the rows the overflow sink
  confirmed), not one row per hook. Every batch emits `[:ankusa, :dlq,
  :evicted]` (`count`, `bytes`; metadata `tenant`, `reason` and the `ids` and
  `seqs` evicted).
  """

  use GenServer

  require Logger

  alias Ankusa.{Audit, Sink, Storage, Store, Telemetry}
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
  @publish_ms 30_000
  @round 8
  @refuse_ms 3_600_000
  @max_refused 10_000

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

  @doc """
  How many rows the overflow sink refused for good and are not offered to it
  again before their hour is up: the gauge `ankusa_dlq_overflow_refused`. One
  `:ets.info/2`; 0 while the reaper is not running.
  """
  @spec overflow_refused(atom()) :: non_neg_integer()
  def overflow_refused(instance) do
    case :ets.info(refused_table(instance), :size) do
      :undefined -> 0
      size -> size
    end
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
  and retention allow, publishing first what goes to the overflow sink when one
  is configured. `{:ok, %{evicted: n, full: boolean, tenants_full: n, more:
  boolean, stalled: boolean, published: n}}`; `more` says the pass's budget or
  its publishing time, not the end of the work, stopped it; `stalled` that a
  round of the overflow sink confirmed nothing and had a failure other than a
  remembered refusal, which ended the pass's publishing; `published` how many
  rows the sink confirmed. `opts` override the pass's `:chunk` (rows a chunk),
  `:max_chunks` (chunks a pass) and `:publish_ms` (its publishing time,
  30 000), and for a test or a drill `:tenants` (tenants read from the cursor a
  pass), `:max_full` (the set's cap) and `:max_refused` (the refused table's
  cap); nothing in production passes them.
  """
  @spec reap(atom(), keyword()) ::
          {:ok,
           %{
             evicted: non_neg_integer(),
             full: boolean(),
             tenants_full: non_neg_integer(),
             more: boolean(),
             stalled: boolean(),
             published: non_neg_integer()
           }}
          | {:error, term()}
  def reap(instance, opts \\ []), do: call(instance, {:reap, opts})

  @doc false
  # The delay before the next pass: soon only after a pass that evicted
  # something and was stopped by its budget; a pass that spent its budget on rows
  # that may not go waits the full interval, as do one that failed and one whose
  # overflow sink stalled (so a failing sink sees one round every 10 s).
  @spec next_delay({:ok, map()} | {:error, term()}) :: pos_integer()
  def next_delay({:ok, %{stalled: true}}), do: @interval_ms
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
    :ets.new(refused_table(instance), [:named_table, :set, :protected])
    {:ok, sup} = Task.Supervisor.start_link()
    Process.send_after(self(), :tick, @interval_ms)

    {:ok,
     %{
       instance: instance,
       over: %{},
       cursor: 0,
       turn: 0,
       sink: Ankusa.config(instance).queue.dlq.overflow_sink,
       sup: sup
     }}
  end

  # A crash report prints the state: the overflow sink's opts carry credentials.
  @impl true
  def format_status(%{state: %{sink: {mod, _opts}} = state} = status),
    do: %{status | state: %{state | sink: mod}}

  def format_status(status), do: status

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

  def handle_info({:EXIT, sup, reason}, %{sup: sup} = state), do: {:stop, reason, state}

  def handle_info(_message, state), do: {:noreply, state}

  # ── a pass ────────────────────────────────────────────────────────────────

  # The shares, the node's ceilings, retention: the first two may spend
  # `front` chunks and the first three quarters of the publishing time between
  # them, retention has the rest. `{result, state}`.
  defp reap_pass(%{instance: instance} = state, opts) do
    dlq = Ankusa.config(instance).queue.dlq
    chunk = Keyword.get(opts, :chunk, @chunk)
    max_chunks = Keyword.get(opts, :max_chunks, @max_chunks)
    front = max_chunks - div(max_chunks, 4)
    cutoff = System.system_time(:millisecond) - dlq.retention_days * @day_ms
    %{lo: lo, hi: hi} = Keys.family(:dead)
    pub = publisher(state, opts)

    with {:ok, shares, pub, state} <- shares_step(state, dlq, chunk, front, pub, opts),
         {:ok, trimmed} <-
           evict_range(instance, {lo, hi}, &over_reason(&1, dlq), %{
             chunk: chunk,
             chunks: max(front - shares.chunks, 0),
             pub: pub
           }),
         {:ok, aged} <-
           evict_range(
             instance,
             {lo, <<?x, cutoff::64>>},
             fn _ -> {:ok, "retention", chunk} end,
             %{
               chunk: chunk,
               chunks: max(max_chunks - shares.chunks - trimmed.chunks, 0),
               pub: %{trimmed.pub | deadline: trimmed.pub.end}
             }
           ),
         {:ok, counters} <- Counters.read(instance, 0) do
      full = over_reason(counters, dlq) != :under
      set_full(instance, full)
      pub = aged.pub

      {{:ok,
        %{
          evicted: shares.deleted + trimmed.deleted + aged.deleted,
          full: full,
          tenants_full: tenants_full(instance),
          more: shares.more or trimmed.more or aged.more or pub.more,
          stalled: pub.stalled,
          published: pub.published
        }}, state}
    else
      {:error, reason} -> {{:error, reason}, state}
    end
  end

  # What a pass's publishing carries from chunk to chunk: the sink's attempt
  # (`fun`, `nil` with no overflow sink, a closure so the sink's opts are no
  # argument a crash report prints), whether a round stalled, whether time ran
  # out (`more`), the rows confirmed, the rows offered and not confirmed this
  # pass (`offered`, `{seq, sink}`: once a row a pass), the deadlines in
  # monotonic ms: `deadline` for the step running, `end` for the pass, and the
  # sink's module (`mod`, for the stall warning; the opts stay in the closure).
  defp publisher(%{instance: instance} = state, opts) do
    publish_ms = Keyword.get(opts, :publish_ms, @publish_ms)
    now = now_ms()

    pub = %{
      fun: nil,
      instance: instance,
      sup: state.sup,
      timeout: Ankusa.config(instance).dispatch.attempt_timeout_ms,
      refused: refused_table(instance),
      max_refused: Keyword.get(opts, :max_refused, @max_refused),
      deadline: now + publish_ms - div(publish_ms, 4),
      end: now + publish_ms,
      stalled: false,
      more: false,
      published: 0,
      offered: %{},
      mod: nil
    }

    case state.sink do
      nil ->
        pub

      {mod, sink_opts} ->
        :ets.select_delete(pub.refused, [{{:_, :"$1"}, [{:"=<", :"$1", now}], [true]}])

        attempt = fn env, ctx ->
          Sink.attempt(mod, env, 1, nil, fn -> Sink.safe_deliver(mod, env, ctx, sink_opts) end)
        end

        %{pub | fun: attempt, mod: mod}
    end
  end

  # What an operator's purge walks with: it publishes nothing.
  defp idle_publisher do
    %{fun: nil, stalled: false, more: false, published: 0, offered: %{}, refused: nil}
  end

  defp now_ms, do: System.monotonic_time(:millisecond)

  # ── a tenant's share ──────────────────────────────────────────────────────

  # The tenants found full before and the next `:tenants` ordinals with dead rows
  # from the cursor; those over a share take turns, one chunk each a round,
  # until none is left that is over and evicted something, or `budget` chunks are
  # spent. Fullness is read from the counters when the step ends.
  defp shares_step(%{instance: instance} = state, dlq, chunk, budget, pub, opts) do
    scan = Keyword.get(opts, :tenants, @scan_tenants)

    with {:ok, found, exhausted?} <- Deliveries.dead_ords(instance, state.cursor, scan),
         examined = (Map.keys(state.over) ++ found) |> Enum.uniq() |> Enum.sort(),
         {:ok, overs} <- over_shares(instance, examined, dlq),
         {:ok, done} <-
           share_rounds(instance, rotate(overs, state.turn), dlq, chunk, budget, pub),
         {:ok, still} <- over_shares(instance, overs, dlq) do
      state = mark_full(state, still, Keyword.get(opts, :max_full, @max_full))
      cursor = if exhausted?, do: 0, else: List.last(found)
      {:ok, done, done.pub, %{state | cursor: cursor, turn: done.turn}}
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

  defp share_rounds(instance, ords, dlq, chunk, budget, pub) do
    job = %{instance: instance, dlq: dlq, chunk: chunk}
    queue = Enum.map(ords, &{&1, nil})
    share_round(job, queue, [], budget, %{deleted: 0, chunks: 0, more: false, turn: 0, pub: pub})
  end

  # `queue` is this round's tenants, `next` the next round's (reversed), each
  # `{ord, from}`: its turn reads its rows after the `?X` key `from` (`nil`: from
  # its oldest).
  defp share_round(_job, [], [], _left, acc), do: {:ok, acc}
  defp share_round(_job, _queue, _next, 0, acc), do: {:ok, %{acc | more: true}}

  defp share_round(job, [], next, left, acc),
    do: share_round(job, Enum.reverse(next), [], left, acc)

  # A tenant's turn: one chunk of its oldest rows while it is over a share. It
  # stays in the rounds while a turn evicts something, and, while the overflow
  # sink may still be offered rows, goes on past a chunk that evicted nothing
  # (rows the sink refused for good) to the rows behind it.
  defp share_round(job, [{ord, from} | rest], next, left, acc) do
    with {:ok, counters} <- Counters.read(job.instance, ord) do
      case share_reason(counters, job.dlq) do
        :under -> share_round(job, rest, next, left, acc)
        {:ok, reason, hint} -> share_turn(job, {ord, from, reason, hint}, {rest, next, left}, acc)
      end
    end
  end

  defp share_turn(job, {ord, from, reason, hint}, {rest, next, left}, acc) do
    with {:ok, candidates, last, exhausted?} <-
           Deliveries.dead_candidates_of(job.instance, ord, job.chunk, from),
         {:ok, done} <-
           evict_chunk(
             job.instance,
             candidates,
             {reason, Context.system()},
             min(job.chunk, hint),
             acc.pub
           ) do
      acc = %{
        acc
        | deleted: acc.deleted + done.deleted,
          chunks: acc.chunks + 1,
          turn: ord,
          pub: done.pub
      }

      next =
        cond do
          done.deleted > 0 -> [{ord, from} | next]
          not exhausted? and offering?(done.pub) -> [{ord, last} | next]
          true -> next
        end

      share_round(job, rest, next, left - 1, acc)
    end
  end

  # Whether a chunk may still offer rows to the overflow sink: one is set, the
  # pass has not stalled and the step's time is not up.
  defp offering?(%{fun: nil}), do: false
  defp offering?(%{stalled: true}), do: false
  defp offering?(pub), do: now_ms() < pub.deadline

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

    walk(job, range, opts.chunks, Map.put(@empty, :pub, Map.get(opts, :pub, idle_publisher())))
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
         {:ok, done} <-
           evict_chunk(job.instance, candidates, {reason, job.context}, want, acc.pub) do
      acc = %{
        acc
        | deleted: acc.deleted + done.deleted,
          bytes: acc.bytes + done.bytes,
          unarchived: acc.unarchived + done.unarchived,
          chunks: acc.chunks + 1,
          pub: done.pub
      }

      if exhausted? or last == nil,
        do: {:ok, acc},
        else: walk(job, {last <> <<0>>, upper}, chunks - 1, acc)
    end
  end

  # One chunk: the first `want` rows that are archived or may be offered to the
  # overflow sink are the targets; those that may be offered are published, and
  # the targets the sink confirmed or whose hook is recoverable may go. While
  # fewer than `want` may, the targets behind them are tried for the rest. What
  # may go is evicted (a synced batch per tenant with its audit row); the others
  # are left. `{:ok, done}`, `done.pub` the publishing state after the chunk.
  defp evict_chunk(_instance, [], _why, _want, pub),
    do: {:ok, %{deleted: 0, bytes: 0, unarchived: 0, pub: pub}}

  defp evict_chunk(instance, candidates, {reason, context}, want, pub) do
    with {:ok, recoverable, unarchived} <- split_recoverable(instance, candidates),
         archived = Map.new(recoverable, &{&1, true}),
         {:ok, evictable, confirmed, pub} <-
           pick(instance, candidates, {archived, reason}, want, {pub, [], %{}}),
         {:ok, evicted} <- evict_by_tenant(instance, evictable, {reason, context}, confirmed) do
      forget_refused(pub, evicted)

      {:ok,
       %{
         deleted: length(evicted),
         bytes: evicted |> Enum.map(& &1.size) |> Enum.sum(),
         unarchived: unarchived,
         pub: pub
       }}
    end
  end

  # `{:ok, evictable, confirmed, pub}`: the rows of `candidates` that may go, at
  # most `want` of them, in order, and the `{seq, sink}` the sink confirmed.
  # Each step takes the next targets for what is still wanted, so a target the
  # sink did not confirm is replaced by one behind it, until `want` may go or
  # the candidates run out.
  defp pick(_instance, candidates, _test, want, {pub, kept, confirmed})
       when candidates == [] or want <= 0,
       do: {:ok, Enum.reverse(kept), confirmed, pub}

  defp pick(instance, candidates, {archived, reason} = test, want, {pub, kept, confirmed}) do
    {offerable, pub} = offerable(candidates, reason, pub)
    {targets, rest} = targets(candidates, archived, offerable, want, [])

    with {:ok, now_confirmed, pub} <-
           publish(instance, Enum.filter(targets, &Map.has_key?(offerable, &1)), pub) do
      evictable =
        Enum.filter(targets, &(Map.has_key?(archived, &1) or confirmed?(now_confirmed, &1)))

      pick(
        instance,
        rest,
        test,
        want - length(evictable),
        {pub, Enum.reverse(evictable, kept), Map.merge(confirmed, now_confirmed)}
      )
    end
  end

  # The first `want` candidates archived or offerable, and the candidates
  # behind the last of them (none once the walk reached the end).
  defp targets(rest, _archived, _offerable, 0, acc), do: {Enum.reverse(acc), rest}
  defp targets([], _archived, _offerable, _want, acc), do: {Enum.reverse(acc), []}

  defp targets([row | rest], archived, offerable, want, acc) do
    if Map.has_key?(archived, row) or Map.has_key?(offerable, row),
      do: targets(rest, archived, offerable, want - 1, [row | acc]),
      else: targets(rest, archived, offerable, want, acc)
  end

  # ── the overflow sink ─────────────────────────────────────────────────────

  # The candidates this chunk may offer to the overflow sink, as a set: none for
  # a purge, without a sink or once the pass stalled; otherwise the rows not
  # offered yet this pass and not refused for good within the hour, and none
  # either once the step's time is up, which the pass reports as `more`.
  defp offerable(_candidates, "purge", pub), do: {%{}, pub}
  defp offerable(_candidates, _reason, %{fun: nil} = pub), do: {%{}, pub}
  defp offerable(_candidates, _reason, %{stalled: true} = pub), do: {%{}, pub}

  defp offerable(candidates, _reason, pub) do
    now = now_ms()

    rows =
      Enum.reject(candidates, fn {_key, seq, sink, _ord, _source, _id} ->
        Map.has_key?(pub.offered, {seq, sink}) or refused?(pub.refused, seq, now)
      end)

    cond do
      rows == [] -> {%{}, pub}
      now >= pub.deadline -> {%{}, %{pub | more: true}}
      true -> {Map.new(rows, &{&1, true}), pub}
    end
  end

  defp refused?(table, seq, now) do
    case :ets.lookup(table, seq) do
      [{^seq, retry_at}] -> retry_at > now
      [] -> false
    end
  end

  defp confirmed?(confirmed, {_key, seq, sink, _ord, _source, _id}),
    do: Map.has_key?(confirmed, {seq, sink})

  # `{:ok, confirmed, pub}`: the `{seq, sink}` of the rows the sink confirmed.
  # A row whose delivery row or hook does not read is a failure, never offered.
  defp publish(_instance, [], pub), do: {:ok, %{}, pub}

  defp publish(instance, rows, pub) do
    with {:ok, letters} <- Deliveries.dead_letters(instance, rows) do
      {ready, broken} =
        rows
        |> Enum.zip(letters)
        |> Enum.split_with(fn {_row, letter} -> letter != :error end)

      names =
        rows |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> Map.new(&{&1, tenant_name(instance, &1)})

      broken = Enum.map(broken, &elem(&1, 0))
      pub = Enum.reduce(broken, pub, &offered(&2, &1))
      report(instance, names, broken, "failed")

      ready = for {row, {:ok, env, dead_letter}} <- ready, do: {row, env, dead_letter}
      {pub, confirmed} = rounds(instance, names, ready, pub, %{})
      {:ok, confirmed, %{pub | published: pub.published + map_size(confirmed)}}
    end
  end

  # At most `@round` attempts at a time, until the rows run out, a round confirms
  # nothing and not every failure of it is a refusal the table remembered (the
  # sink may be down or throttling: the pass stalls), or the step's time is up
  # (`more`). A round of remembered refusals only is a run of rows the sink will
  # never take, and the next round goes on past it.
  defp rounds(_instance, _names, [], pub, confirmed), do: {pub, confirmed}

  defp rounds(instance, names, rows, pub, confirmed) do
    if now_ms() >= pub.deadline do
      {%{pub | more: true}, confirmed}
    else
      {round, rest} = Enum.split(rows, @round)
      results = attempt_round(instance, round, pub)

      {ok, failed} =
        round
        |> Enum.zip(results)
        |> Enum.split_with(fn {_row, result} -> result == :ok end)

      ok = Enum.map(ok, fn {{row, _env, _dead}, :ok} -> row end)
      report(instance, names, ok, "published")
      report(instance, names, Enum.map(failed, fn {{row, _env, _dead}, _} -> row end), "failed")

      {pub, forgotten?} =
        Enum.reduce(failed, {pub, false}, fn {{row, _env, _dead}, {:error, reason}},
                                             {pub, forgotten?} ->
          {pub, remembered?} = failed(pub, row, reason)
          {pub, forgotten? or not remembered?}
        end)

      confirmed =
        Enum.reduce(ok, confirmed, fn {_key, seq, sink, _ord, _source, _id}, acc ->
          Map.put(acc, {seq, sink}, true)
        end)

      if ok == [] and forgotten? do
        log_stall(pub, failed)
        {%{pub | stalled: true}, confirmed}
      else
        rounds(instance, names, rest, pub, confirmed)
      end
    end
  end

  # The pass's one line about a stalled sink: its module, the attempts that
  # failed and the first failure's reason, inspected as dispatch records the
  # error `GET /v1/dlq` shows and cut to 1 024 bytes. Never the sink's opts.
  defp log_stall(pub, [{_row, {:error, reason}} | _] = failed) do
    text = Sink.Message.cut_reason(inspect(reason, limit: 50, printable_limit: 4096))

    Logger.warning(
      "[ankusa] dlq overflow sink #{inspect(pub.mod)} confirmed no dead letter this pass " <>
        "(attempts failed: #{length(failed)}), first reason: #{text}"
    )
  end

  # One task per row under the reaper's own supervisor, each given
  # `dispatch.attempt_timeout_ms`: one that has not answered by then is killed
  # and counts as a failure, as does one that exited.
  defp attempt_round(instance, round, pub) do
    round
    |> Enum.map(fn {_row, env, dead_letter} ->
      ctx = %{
        instance: instance,
        source_id: env.source_id,
        tenant_id: env.tenant_id,
        attempt: 1,
        dead_letter: dead_letter
      }

      Task.Supervisor.async_nolink(pub.sup, fn -> pub.fun.(env, ctx) end)
    end)
    |> Task.yield_many(pub.timeout)
    |> Enum.map(fn {task, result} ->
      case result || Task.shutdown(task, :brutal_kill) do
        {:ok, :ok} -> :ok
        {:ok, {:error, _reason} = error} -> error
        {:ok, other} -> {:error, {:bad_return, other}}
        {:exit, reason} -> {:error, {:exit, reason}}
        nil -> {:error, :timeout}
      end
    end)
  end

  defp offered(pub, {_key, seq, sink, _ord, _source, _id}),
    do: %{pub | offered: Map.put(pub.offered, {seq, sink}, true)}

  # A row the sink refused for good is not offered again for an hour, while the
  # table has room; any other failure only waits for the next pass. `{pub,
  # remembered?}`: whether the refusal is in the table.
  defp failed(pub, {_key, seq, _sink, _ord, _source, _id} = row, reason) do
    {offered(pub, row), refuse(pub, seq, reason)}
  end

  defp refuse(%{refused: table, max_refused: max}, seq, reason) do
    with {:permanent, _} <- Sink.classify(reason),
         true <- :ets.member(table, seq) or :ets.info(table, :size) < max do
      :ets.insert(table, {seq, now_ms() + @refuse_ms})
    else
      _ -> false
    end
  end

  defp forget_refused(%{refused: nil}, _evicted), do: :ok
  defp forget_refused(_pub, []), do: :ok

  defp forget_refused(%{refused: table}, evicted),
    do: Enum.each(evicted, &:ets.delete(table, &1.seq))

  # One `[:ankusa, :dlq, :overflow]` per tenant and result.
  defp report(_instance, _names, [], _result), do: :ok

  defp report(instance, names, rows, result) do
    rows
    |> Enum.frequencies_by(fn {_key, _seq, _sink, ord, _source, _id} -> ord end)
    |> Enum.each(fn {ord, count} ->
      Telemetry.emit([:dlq, :overflow], %{count: count}, %{
        instance: instance,
        tenant_id: Map.get(names, ord),
        result: result
      })
    end)
  end

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp refused_table(instance), do: :"ankusa_dlq_refused_#{instance}"

  defp evict_by_tenant(_instance, [], _why, _confirmed), do: {:ok, []}

  defp evict_by_tenant(instance, rows, why, confirmed) do
    rows
    |> Enum.group_by(fn {_key, _seq, _sink, ord, _source, _id} -> ord end)
    |> Enum.reduce_while({:ok, []}, fn {ord, group}, {:ok, done} ->
      case evict_group(instance, ord, group, why, confirmed) do
        {:ok, evicted} -> {:cont, {:ok, done ++ evicted}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp evict_group(instance, ord, group, {reason, context}, confirmed) do
    tenant = tenant_name(instance, ord)

    # Inside the Replayer, so no replay step revives a row the batch deletes:
    # the rows a replay revived since they were read (their dead key is gone)
    # are dropped before the batch is built.
    batch = fn ->
      with {:ok, group} <- Deliveries.still_dead(instance, group),
           {:ok, ops, evicted} <- Deliveries.evict_ops(instance, group) do
        published = Enum.count(evicted, &Map.has_key?(confirmed, {&1.seq, &1.sink}))

        if evicted == [] do
          {:ok, []}
        else
          attrs = audit_attrs(tenant, reason, evicted, published)
          with :ok <- Audit.commit(instance, context, attrs, ops), do: {:ok, evicted}
        end
      end
    end

    with {:ok, [_ | _] = evicted} <- exclusive(instance, batch) do
      pairs = Enum.map(evicted, &{&1.seq, Keys.cleared(&1.seq, 0, &1.sink)})

      # A failed reclaim only defers: the markers stay, and the sweep finds them.
      with {:error, why} <- Reclaim.run(instance, pairs) do
        Logger.warning("[ankusa] hook reclaim after a dlq eviction deferred: #{inspect(why)}")
      end

      emit(instance, tenant, reason, evicted)
      {:ok, evicted}
    end
  end

  defp tenant_name(instance, ord) do
    case Tenants.name(instance, ord) do
      {:ok, name} -> name
      _ -> nil
    end
  end

  defp exclusive(instance, fun) do
    case Ankusa.whereis(instance, :replayer) do
      pid when is_pid(pid) -> GenServer.call(pid, {:exclusive, fun}, :infinity)
      nil -> fun.()
    end
  end

  defp audit_attrs(tenant, reason, evicted, published) do
    seqs = Enum.map(evicted, & &1.seq)
    ids = for %{id: id} when is_binary(id) <- evicted, do: id

    detail = %{
      "reason" => reason,
      "count" => length(evicted),
      "bytes" => evicted |> Enum.map(& &1.size) |> Enum.sum(),
      "seqs" => [Enum.min(seqs), Enum.max(seqs)],
      "ids" => if(ids == [], do: [], else: [Enum.min(ids), Enum.max(ids)])
    }

    if reason == "purge" do
      %{action: "dlq.purge", tenant: tenant, resource: "dlq", detail: detail}
    else
      %{
        action: "dlq.evict",
        tenant: tenant,
        resource: "dlq",
        detail: Map.put(detail, "published", published)
      }
    end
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
