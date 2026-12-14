defmodule Ankusa.Dispatch.Replayer do
  @moduledoc """
  Durable, paced replay jobs over the delivery rows.

  A job (`Ankusa.Replay`) re-sends either dead rows (`kind: :dlq`) or archived
  hooks (`kind: :archive`), or releases hooks held in the quarantine pen that
  now pass verification (`kind: :quarantine`) or that were held for their tenant
  (`kind: :quarantine`, `class: :policy`, released without verifying them
  again), or re-emits lifecycle events from
  the audit trail (`kind: :lifecycle`; those go to the lifecycle sinks through
  `Ankusa.Lifecycle.Publisher`, and the job moves its cursor when the publisher
  reports a page delivered). It never bulk-flips rows: once
  a tick it drips up to `rate` rows into the existing due index, and only while
  the Pipeline's oldest-due lag is at most the job's `max_lag_ms` and its
  in-flight window is not full — so a replay only uses dispatch capacity live
  traffic leaves free, and inherits retries, the DLQ, claim check and
  at-least-once bookkeeping from the Pipeline untouched.

  Every job is durable: its record (id, filter, rate, state, cursor, counters)
  lives in the store, and the cursor is written in the same batch as the rows
  it moved, so a restart resumes from the last committed page and no row is
  skipped or doubled by the engine itself (a crash between dispatch claims and
  their outcomes redelivers, which at-least-once allows).

  Started in the `:dispatch` failure domain next to the Pipeline
  (`Ankusa.Instance`), registered as `Ankusa.via(instance, :replayer)`.
  """

  use GenServer

  require Logger

  alias Ankusa.{
    Audit,
    BlobStore,
    Lifecycle,
    Routing,
    SourceStore,
    Store,
    Telemetry,
    Trace,
    UUIDv7,
    Verification,
    Verifier
  }

  alias Ankusa.Edge.{Hold, Quarantine}
  alias Ankusa.Lifecycle.Publisher
  alias Ankusa.Queue
  alias Ankusa.Queue.{Archive, Deliveries}
  alias Ankusa.Storage.{Index, Segment}
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant

  @tick_ms 200
  @max_items_per_tick 2_000
  @max_scan_per_tick 20_000
  # Audit rows one page of a lifecycle replay looks at.
  @lifecycle_scan 500
  @max_active 16
  @keep_finished 100
  @auto_pause_min_dead 100
  # How long a job with a transient store/blob error is skipped.
  @error_backoff_ms 1_000
  # Load retry after a store error at boot.
  @load_retry_ms 1_000

  @finished_states [:done, :cancelled, :failed]

  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, opts, name: Ankusa.via(instance, :replayer))
  end

  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :instance)},
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  # ── GenServer ─────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    instance = Keyword.fetch!(opts, :instance)
    config = Ankusa.config(instance)

    send(self(), :load)

    {:ok,
     %{
       instance: instance,
       codec: elem(config.storage.codec, 0),
       loaded?: false,
       jobs: %{},
       buckets: %{},
       windows: %{},
       segments: %{},
       backoff: %{},
       # lifecycle replay pages handed to the publisher and not yet reported:
       # `job id => %{last, scanned, skipped, moved, exhausted?, monitor}`
       lifecycle: %{},
       timer: nil
     }}
  end

  @impl true
  def handle_info(:load, state) do
    case load_jobs(state.instance) do
      {:ok, jobs} ->
        # Older jobs may have died mid-restart: their rows are due again from
        # the Pipeline's own recovery, and their cursors resume where the last
        # committed page stopped.
        {:noreply, arm(%{state | jobs: jobs, loaded?: true})}

      {:error, reason} ->
        Logger.warning("[ankusa] replay job load failed, retrying: #{inspect(reason)}")
        Process.send_after(self(), :load, @load_retry_ms)
        {:noreply, state}
    end
  end

  def handle_info(:tick, state) do
    now = System.monotonic_time(:millisecond)

    state =
      case Ankusa.Dispatch.Pipeline.pressure(state.instance) do
        {:ok, pressure} ->
          run_tick(%{state | timer: nil}, pressure, now)

        {:error, :unavailable} ->
          # The pipeline or the store is down: skip every job this tick.
          run_tick(%{state | timer: nil}, :unavailable, now)
      end

    {:noreply, arm(state)}
  end

  def handle_info({:replay_outcomes, counts}, state) do
    {state, to_persist} =
      Enum.reduce(counts, {state, []}, fn {id, counts}, {state, to_persist} ->
        case Map.fetch(state.jobs, id) do
          :error ->
            {state, to_persist}

          {:ok, job} ->
            job = %{
              job
              | delivered: job.delivered + Map.get(counts, :delivered, 0),
                dead: job.dead + Map.get(counts, :dead, 0)
            }

            win = Map.get(state.windows, id, %{delivered: 0, dead: 0, parked: 0})

            win = %{
              delivered: win.delivered + Map.get(counts, :delivered, 0),
              dead: win.dead + Map.get(counts, :dead, 0),
              parked: Map.get(win, :parked, 0) + Map.get(counts, :parked, 0)
            }

            state = %{
              state
              | jobs: Map.put(state.jobs, id, job),
                windows: Map.put(state.windows, id, win)
            }

            state = maybe_auto_pause(state, id)

            # A finished job has no further progress writes to carry these
            # counts, so persist them now.
            if job.state in @finished_states,
              do: {state, [job | to_persist]},
              else: {state, to_persist}
        end
      end)

    case to_persist do
      [] ->
        :ok

      jobs ->
        case Store.write(state.instance, Enum.map(jobs, &job_put/1), sync: false) do
          :ok ->
            :ok

          {:error, reason} ->
            Logger.warning("[ankusa] replay outcome persist failed: #{inspect(reason)}")
        end
    end

    {:noreply, arm(state)}
  end

  # The lifecycle publisher reports a page it was handed: count its deliveries
  # like any replay's outcomes, then move the job's cursor past the page.
  def handle_info({:lifecycle_replayed, id, counts}, state) do
    case Map.pop(state.lifecycle, id) do
      {nil, _lifecycle} ->
        {:noreply, state}

      {page, lifecycle} ->
        Process.demonitor(page.monitor, [:flush])

        {:noreply, state} =
          handle_info({:replay_outcomes, %{id => counts}}, %{state | lifecycle: lifecycle})

        {:noreply, arm(lifecycle_settled(state, id, page))}
    end
  end

  # The publisher died holding a page: the cursor has not moved, so the page is
  # handed over again (the events keep their ids).
  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    lifecycle =
      state.lifecycle |> Enum.reject(fn {_id, page} -> page.monitor == ref end) |> Map.new()

    {:noreply, %{state | lifecycle: lifecycle}}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  # Runs `fun` in this process, between two replay steps: the DLQ reaper's
  # eviction batches go through here, so a step cannot revive a dead row an
  # eviction is deleting (`Ankusa.Queue.DlqReaper`).
  def handle_call({:exclusive, fun}, _from, state), do: {:reply, fun.(), state}

  def handle_call({:start, _spec, _context}, _from, %{loaded?: false} = state),
    do: {:reply, {:error, :store_unavailable}, state}

  # A spec carrying a `job_id` names the job it creates, so a caller that fans
  # one job out to several nodes (`docker-entrypoint replay`) can start it again
  # after a failure without a second job: a job with that id and the same kind
  # and filter, in any state, is the answer (`:existing`). The same id on a
  # different job is refused.
  def handle_call({:start, spec, context}, _from, state) do
    active = active_jobs(state.jobs)
    job_id = Map.get(spec, :job_id)
    named = job_id && Map.get(state.jobs, job_id)

    existing =
      named || Enum.find(active, &(&1.kind == spec.kind and &1.filter == spec.filter))

    cond do
      named != nil and (named.kind != spec.kind or named.filter != spec.filter) ->
        {:reply, {:error, {:invalid, "job_id"}}, state}

      existing != nil ->
        {:reply, {:ok, :existing, existing}, state}

      length(active) >= @max_active ->
        {:reply, {:error, :too_many_replays}, state}

      spec.kind in [:archive, :quarantine] and
          Ankusa.whereis(state.instance, :queue_writer) == nil ->
        {:reply, {:error, {:role_not_enabled, :edge}}, state}

      spec.kind == :lifecycle and Ankusa.whereis(state.instance, :lifecycle) == nil ->
        {:reply, {:error, {:role_not_enabled, :lifecycle}}, state}

      true ->
        start_job(state, spec, context)
    end
  end

  def handle_call(:list, _from, state) do
    if state.loaded? do
      jobs =
        state.jobs
        |> Map.values()
        |> Enum.sort_by(& &1.created_at, :desc)

      {:reply, {:ok, jobs}, state}
    else
      {:reply, {:error, :store_unavailable}, state}
    end
  end

  def handle_call({:get, id}, _from, state) do
    if state.loaded? do
      reply =
        case Map.fetch(state.jobs, id) do
          {:ok, job} -> {:ok, job}
          :error -> {:error, :not_found}
        end

      {:reply, reply, state}
    else
      {:reply, {:error, :store_unavailable}, state}
    end
  end

  def handle_call({:update, _id, _patch, _context}, _from, %{loaded?: false} = state),
    do: {:reply, {:error, :store_unavailable}, state}

  def handle_call({:update, id, patch, context}, _from, state) do
    case Map.fetch(state.jobs, id) do
      :error ->
        {:reply, {:error, :not_found}, state}

      {:ok, %{state: job_state}} when job_state in @finished_states ->
        {:reply, {:error, :finished}, state}

      {:ok, job} ->
        now = System.system_time(:millisecond)

        job =
          Enum.reduce(patch, job, fn
            {:state, :running}, job ->
              %{job | state: :running, error: nil, updated_at: now}

            {:state, state}, job ->
              %{job | state: state, updated_at: now}

            {:rate, rate}, job ->
              %{job | rate: rate, updated_at: now}

            {:max_lag_ms, lag}, job ->
              %{job | max_lag_ms: lag, updated_at: now}
          end)

        # Resuming resets the auto-pause window, so a job the operator has
        # fixed the sink behind gets a fresh look.
        state =
          if patch[:state] == :running,
            do: %{state | windows: Map.delete(state.windows, id)},
            else: state

        action = if patch[:state] == :cancelled, do: "replay.cancel", else: "replay.update"

        case Audit.commit(state.instance, context, job_attrs(action, job, patch), [job_put(job)]) do
          :ok ->
            emit_state(state.instance, job)
            state = state |> put_job(job) |> prune_finished()
            {:reply, {:ok, job}, arm(state)}

          {:error, _reason} ->
            {:reply, {:error, :store_unavailable}, state}
        end
    end
  end

  # What an audit row says about an operator's change to a job: the kind, the
  # filter and the patch, which are JSON values, never a delivery's body.
  defp job_attrs(action, job, patch) do
    detail = %{
      "kind" => to_string(job.kind),
      "filter" => Map.new(job.filter, fn {key, value} -> {to_string(key), value} end)
    }

    detail =
      if patch do
        patch = Map.new(patch, fn {key, value} -> {to_string(key), json_value(value)} end)
        Map.put(detail, "patch", patch)
      else
        detail
      end

    %{action: action, resource: job.id, detail: detail}
  end

  defp json_value(value) when is_atom(value) and not is_nil(value) and not is_boolean(value),
    do: to_string(value)

  defp json_value(value), do: value

  # ── the tick ──────────────────────────────────────────────────────────────

  defp run_tick(state, pressure, mono_now) do
    state.jobs
    |> Map.values()
    |> Enum.filter(&(&1.state == :running))
    |> Enum.sort_by(& &1.created_at)
    |> Enum.reduce(state, fn job, state ->
      bucket = Map.get(state.buckets, job.id, %{tokens: 0.0, at: mono_now})
      dt = max(mono_now - bucket.at, 0)

      # The bucket bursts at most one tick's worth of tokens, so the
      # long-run pace is the configured rate, not rate plus a full
      # second of burst. A rate below one item per tick still moves one.
      tokens =
        min(max(1.0, job.rate * @tick_ms / 1_000), bucket.tokens + job.rate * dt / 1_000)

      bucket = %{tokens: tokens, at: mono_now}

      if in_backoff?(state, job.id, mono_now) do
        %{state | buckets: Map.put(state.buckets, job.id, bucket)}
      else
        case throttle_reason(pressure, job) do
          nil ->
            n = min(trunc(tokens), @max_items_per_tick)

            if n >= 1 do
              case traced_step(state, job, n) do
                {:ok, state, job, moved, _finished?} ->
                  # The step wrote the job's cursor/counters to the store; the
                  # in-memory copy follows it, so the next tick resumes from
                  # the committed cursor instead of re-running the page.
                  state = put_job(state, job)

                  %{
                    state
                    | buckets:
                        Map.put(state.buckets, job.id, %{
                          tokens: max(tokens - moved, 0),
                          at: mono_now
                        })
                  }

                {:error, state, job, reason} ->
                  Logger.warning(
                    "[ankusa] replay job #{job.id} step failed, retrying: #{inspect(reason)}",
                    replay_id: job.id
                  )

                  %{
                    state
                    | backoff: Map.put(state.backoff, job.id, mono_now + @error_backoff_ms)
                  }
              end
            else
              %{state | buckets: Map.put(state.buckets, job.id, bucket)}
            end

          reason ->
            emit_throttled(state.instance, job, reason)
            %{state | buckets: Map.put(state.buckets, job.id, bucket)}
        end
      end
    end)
  end

  # One `ankusa.replay` span per step of a job: the page of rows it moved.
  defp traced_step(state, job, n) do
    # The replayer is one long-lived process for every job: the id is on the
    # process's log lines for the length of this step, and only this step.
    Logger.metadata(replay_id: job.id)

    try do
      Trace.span(
        "ankusa.replay",
        [
          attributes: fn ->
            %{
              "ankusa.replay_id" => to_string(job.id),
              "ankusa.replay.kind" => to_string(job.kind),
              "ankusa.replay.limit" => n
            }
          end
        ],
        fn ->
          result = step(state, job, n)

          case result do
            {:ok, _state, _job, moved, _finished?} ->
              Trace.set_attributes(%{"ankusa.replay.moved" => moved})

            {:error, _state, _job, _reason} ->
              Trace.error(:step_failed)
          end

          result
        end
      )
    after
      Logger.metadata(replay_id: nil)
    end
  end

  defp throttle_reason(:unavailable, _job), do: :unavailable

  defp throttle_reason(%{lag_ms: lag_ms}, job) when lag_ms > job.max_lag_ms, do: :lag
  defp throttle_reason(%{window_full: true}, _job), do: :window_full
  defp throttle_reason(_pressure, _job), do: nil

  defp in_backoff?(%{backoff: backoff}, id, mono_now) do
    case Map.get(backoff, id) do
      nil -> false
      until -> mono_now < until
    end
  end

  # ── DLQ steps ─────────────────────────────────────────────────────────────

  defp step(state, %{kind: :dlq} = job, n) do
    instance = state.instance
    now = System.system_time(:millisecond)

    lower =
      case job.cursor do
        nil -> <<?x, Map.get(job.filter, :since) || 0::64>>
        cursor -> cursor <> <<0>>
      end

    upper = <<?x, job.upto + 1::64>>

    case Deliveries.dead_page(instance, {lower, upper}, job.filter, n, @max_scan_per_tick) do
      {:ok, hits, last, exhausted?, scanned} ->
        case Deliveries.revive_ops(instance, hits, now, job.id, Map.get(job.filter, :error_class)) do
          {:ok, ops, revived} ->
            job = %{
              job
              | cursor: last || job.cursor,
                moved: job.moved + revived,
                scanned: job.scanned + scanned,
                updated_at: now
            }

            finished? = exhausted?

            job =
              if finished?,
                do: %{job | state: :done, finished_at: now},
                else: job

            all_ops = ops ++ [job_put(job)]
            sync = if finished?, do: [sync: true], else: [sync: false]

            case Store.write(instance, all_ops, sync) do
              :ok ->
                case Ankusa.whereis(instance, :dispatch) do
                  pid when is_pid(pid) -> send(pid, {:wake, now})
                  nil -> :ok
                end

                if revived > 0 do
                  Telemetry.emit([:replay, :moved], %{count: revived}, %{
                    instance: instance,
                    replay_id: job.id,
                    kind: job.kind
                  })
                end

                if finished? do
                  emit_state(instance, job)
                end

                {:ok, state, job, revived, finished?}

              {:error, reason} ->
                {:error, state, job, reason}
            end

          {:error, reason} ->
            {:error, state, job, reason}
        end

      {:error, reason} ->
        {:error, state, job, reason}
    end
  end

  # ── archive steps ─────────────────────────────────────────────────────────

  defp step(state, %{kind: :archive} = job, n) do
    case load_segment(state, job) do
      {:ok, state, job, entries, bin, row} ->
        redrive_segment(state, job, entries, bin, row, n)

      {:done, state, job} ->
        finish_job(state, job)

      {:skip, state, job, row} ->
        # The segment's objects are gone (lifecycle): skip its records and
        # advance past it.
        advance_skipped(state, job, row)

      {:error, state, job, reason} ->
        {:error, state, job, reason}
    end
  end

  # Re-verify a page of held hooks against each source's current verifier.
  # The ones that pass commit as new hooks (original id, `replay: job.id` on
  # every delivery row) in one synced batch with their pen deletes and the
  # job's cursor; the rest stay in the pen, counted as skipped, except a hook no
  # sink of its source selects (`Ankusa.Filter`): it leaves the pen with nothing
  # committed, and is counted as skipped too.
  #
  # The page's entries are claimed before any is read (ADR 0008 §2), so a purge
  # or the retention sweep cannot delete one this step moves: an entry another
  # claimant holds is counted skipped, as is one a purge removed before the
  # claim (its read is `:not_found`). Every way out of the step ends its
  # claims: settled for the entries its batch deleted (which gives their bytes
  # back), given up for the rest, or, when the writer exited under the batch
  # and nobody saw its outcome, handed to the pen to reconcile. A step that
  # crashes leaves them to the pen too: it reconciles a claimant that exited.
  #
  # The first clause is the policy class (ADR 0007 §5): hooks that verified and
  # were held for their tenant. They are paged tenant by tenant up to the job's
  # `upto`, claimed as above, and committed without verifying them again: the
  # hook's current source decides its sinks, filters and lanes, and the hook
  # keeps its id, dedupe key and event type. Settling a moved hold gives it
  # back to its tenant's share and to the class's counts.
  defp step(state, %{kind: :quarantine, filter: %{class: :policy}} = job, n) do
    instance = state.instance

    filter =
      job.filter
      |> Map.take([:reason, :source_id, :id, :since])
      |> Map.put(:until, job.upto)

    with {:ok, hits, last, exhausted?, scanned} <-
           Hold.page(
             instance,
             Map.get(job.filter, :tenants),
             filter,
             job.cursor,
             n,
             @max_scan_per_tick
           ),
         {:ok, claimed} <- claim_page(instance, :policy, hits) do
      page = %{
        class: :policy,
        last: last,
        exhausted?: exhausted?,
        scanned: scanned,
        unclaimed: length(hits) - length(claimed)
      }

      case hold_page(instance, claimed, job.id) do
        {:ok, entries, ops, moved_keys, kept_keys, skipped} ->
          release_claimed(state, job, page, {entries, ops, moved_keys, kept_keys, skipped})

        {:error, reason} ->
          Quarantine.unclaim(instance, Enum.map(claimed, &elem(&1, 0)))
          {:error, state, job, reason}
      end
    else
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  defp step(state, %{kind: :quarantine} = job, n) do
    instance = state.instance
    {first, upper} = Quarantine.range(Map.get(job.filter, :since), job.upto)
    lower = if job.cursor, do: job.cursor <> <<0>>, else: first

    with {:ok, hits, last, exhausted?, scanned} <-
           Quarantine.page(instance, {lower, upper}, job.filter, n, @max_scan_per_tick),
         {:ok, claimed} <- claim_page(instance, :verification, hits) do
      page = %{
        class: :verification,
        last: last,
        exhausted?: exhausted?,
        scanned: scanned,
        unclaimed: length(hits) - length(claimed)
      }

      case release_page(instance, claimed, job.id) do
        {:ok, entries, ops, moved_keys, kept_keys, skipped} ->
          release_claimed(state, job, page, {entries, ops, moved_keys, kept_keys, skipped})

        {:error, reason} ->
          Quarantine.unclaim(instance, Enum.map(claimed, &elem(&1, 0)))
          {:error, state, job, reason}
      end
    else
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  # ── lifecycle steps ───────────────────────────────────────────────────────

  # Re-emit the lifecycle events of a window of the audit trail. A page is
  # handed to the lifecycle publisher and the job waits for its report before
  # it moves the cursor: a crash in between sends the page again, never skips it.
  defp step(state, %{kind: :lifecycle} = job, n) do
    if Map.has_key?(state.lifecycle, job.id) do
      {:ok, state, job, 0, false}
    else
      lifecycle_page(state, job, n)
    end
  end

  # Find (and load) the segment the cursor points at, or the next one covering
  # the job's window.
  defp load_segment(state, job) do
    case Map.get(state.segments, job.id) do
      nil ->
        after_first_seq =
          case job.cursor do
            {fs, _offset} -> fs
            _ -> 0
          end

        min_id = UUIDv7.min_for(max(Map.fetch!(job.filter, :from) - 1_000, 0))
        max_id = UUIDv7.max_for(Map.fetch!(job.filter, :to) + 1_000)

        case Archive.next_segment(state.instance, after_first_seq, min_id, max_id) do
          {:ok, nil} -> {:done, state, job}
          {:ok, row} -> fetch_segment(state, job, row)
          {:error, reason} -> {:error, state, job, reason}
        end

      %{row: row, entries: entries, bin: bin} when entries != [] ->
        {:ok, state, job, entries, bin, row}

      %{row: _row} ->
        # The cached segment is exhausted but not yet advanced; load the next.
        advance_loaded(state, job)
    end
  end

  defp fetch_segment(state, job, row) do
    instance = state.instance

    with {:ok, idx_bin} <- BlobStore.get(instance, :segments, row.idx_key),
         {:ok, index} <- decode_index(idx_bin),
         entries <- window_entries(index, job.filter),
         {:ok, bin} <- BlobStore.get(instance, :segments, row.key),
         :ok <- check_segment(bin, row, entries) do
      cache = %{row: row, entries: entries, bin: bin}
      {:ok, %{state | segments: Map.put(state.segments, job.id, cache)}, job, entries, bin, row}
    else
      # Lifecycle removed the segment's objects: the records are gone, so the
      # job skips them and carries on.
      {:error, :not_found} -> {:skip, state, job, row}
      {:error, :undecodable} -> {:skip, state, job, row}
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  # An index or a segment that does not verify (`Ankusa.Storage.Index`,
  # `Ankusa.Storage.Segment`) is a corrupt object: skip the segment rather than
  # crash the Replayer forever on it, and say so.
  defp decode_index(bin) do
    case Index.decode(bin) do
      {:ok, index} -> {:ok, index}
      {:error, _reason} -> {:error, :undecodable}
    end
  end

  # The whole object is in hand: its sha256 is checked (format 1), and every
  # frame the index points at must lie inside it.
  defp check_segment(bin, row, entries) do
    with {:ok, _header} <- Segment.verify(bin, Map.get(row, :format, 0)),
         true <-
           Enum.all?(entries, fn {_ms, offset, length} -> offset + length <= byte_size(bin) end) do
      :ok
    else
      _ ->
        Logger.warning("[ankusa] archive segment #{row.key} does not verify; replay skips it")
        {:error, :undecodable}
    end
  end

  defp advance_loaded(state, job) do
    {fs, _offset} = job.cursor

    min_id = UUIDv7.min_for(max(Map.fetch!(job.filter, :from) - 1_000, 0))
    max_id = UUIDv7.max_for(Map.fetch!(job.filter, :to) + 1_000)

    case Archive.next_segment(state.instance, fs, min_id, max_id) do
      {:ok, nil} -> {:done, state, job}
      {:ok, row} -> fetch_segment(state, job, row)
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  defp window_entries(index, filter) do
    from = Map.fetch!(filter, :from)
    to = Map.fetch!(filter, :to)

    index
    |> Enum.flat_map(fn {id, {offset, length, _seq}} ->
      case UUIDv7.timestamp_ms(id) do
        {:ok, ms} when ms >= from - 1_000 and ms <= to + 1_000 -> [{ms, offset, length}]
        _ -> []
      end
    end)
    |> Enum.sort_by(&elem(&1, 1))
  end

  # The tombstones of erased tenants (`Ankusa.Tenant`) are read once per page: a
  # segment is multi-tenant and outlives an erase, so what it still holds of an
  # erased tenant is skipped here, never redriven.
  defp redrive_segment(state, job, entries, bin, row, n) do
    case Tenant.erased(state.instance) do
      {:ok, erased} -> redrive_entries(state, job, entries, bin, row, n, erased)
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  defp redrive_entries(state, job, entries, bin, row, n, erased) do
    offset0 =
      case job.cursor do
        {_fs, :done} -> 0
        {_fs, offset} -> offset
        _ -> 0
      end

    from = Map.fetch!(job.filter, :from)
    to = Map.fetch!(job.filter, :to)
    codec = Segment.row_codec(row, state.codec)

    {kept, _kept_n, skipped, scanned, done_all?, last_offset} =
      Enum.reduce_while(
        entries,
        {[], 0, 0, 0, true, offset0},
        fn {_ms, offset, length}, {kept, kept_n, skipped, scanned, done_all?, _last} ->
          cond do
            # Entries before the cursor were handled by an earlier page.
            offset < offset0 ->
              {:cont, {kept, kept_n, skipped, scanned, done_all?, offset0}}

            # The page is full: stop here and resume at this entry next tick.
            kept_n >= n ->
              {:halt, {kept, kept_n, skipped, scanned, false, offset}}

            true ->
              case decode_entry(codec, bin, offset, length, from, to, {job.filter, erased}) do
                {:keep, entry} ->
                  {:cont,
                   {[entry | kept], kept_n + 1, skipped, scanned + 1, done_all?, offset + length}}

                :unusable ->
                  {:cont, {kept, kept_n, skipped + 1, scanned + 1, done_all?, offset + length}}

                :skip ->
                  {:cont, {kept, kept_n, skipped, scanned + 1, done_all?, offset + length}}
              end
          end
        end
      )

    commit_archive(state, job, Enum.reverse(kept), skipped, scanned, row, done_all?, last_offset)
  end

  defp decode_entry(codec, bin, offset, length, from, to, {filter, erased}) do
    case codec.decode_record(binary_part(bin, offset, length)) do
      {:ok, payload} ->
        case Ankusa.Envelope.from_binary(payload) do
          {:ok, env} ->
            cond do
              env.received_at < from or env.received_at > to -> :skip
              not matches_source?(filter, env.source_id) -> :skip
              not matches_tenant?(filter, env.tenant_id) -> :skip
              Tenant.erased?(erased, env.tenant_id || "default", env.received_at) -> :unusable
              true -> {:keep, %{bin: payload, size: byte_size(payload), env: env}}
            end

          {:error, _reason} ->
            :unusable
        end

      {:error, _reason} ->
        :unusable
    end
  rescue
    _ -> :unusable
  end

  defp matches_source?(filter, source_id) do
    case Map.get(filter, :source_id) do
      nil -> true
      expected -> expected == source_id
    end
  end

  # An envelope without a tenant belongs to `"default"`, as in
  # `Ankusa.Envelope.idempotency_key/1`.
  defp matches_tenant?(filter, tenant_id) do
    case Map.get(filter, :tenants) do
      nil -> true
      tenants -> (tenant_id || "default") in tenants
    end
  end

  defp commit_archive(state, job, kept, skipped, scanned, row, done_all?, last_offset) do
    # Resolve each kept hook's source once, and keep only entries that bind to
    # at least one current sink. A source store that cannot answer fails the
    # step before anything moves: the cursor stays, the next tick retries it.
    case resolve_archive_entries(state.instance, job, kept, skipped) do
      {:ok, entries, skipped} ->
        write_archive(state, job, entries, skipped, scanned, row, done_all?, last_offset)

      :unavailable ->
        {:error, state, job, :source_store_unavailable}
    end
  end

  defp resolve_archive_entries(instance, job, kept, skipped) do
    filter = job.filter

    Enum.reduce_while(kept, {:ok, [], skipped}, fn %{env: env, bin: bin, size: size},
                                                   {:ok, entries, skipped} ->
      case SourceStore.fetch(instance, env.source_id) do
        {:ok, source} ->
          # The sinks the job names, that the source's filters select for the
          # stored hook (its event type is the one stored with it).
          case filter_sinks(filter, source.sinks) do
            [] ->
              {:cont, {:ok, entries, skipped + 1}}

            named ->
              r = Routing.resolve(instance, source, env, dedupe: false, telemetry: false)

              case selected_sinks(named, r.selected) do
                [] ->
                  {:cont, {:ok, entries, skipped + 1}}

                indexes ->
                  entry = %{
                    bin: bin,
                    size: size,
                    sinks: indexes,
                    lanes: replay_lanes(r.lanes, indexes),
                    replay_id: job.id,
                    source_id: env.source_id,
                    tenant_id: env.tenant_id
                  }

                  {:cont, {:ok, [entry | entries], skipped}}
              end
          end

        {:error, :unavailable} ->
          {:halt, :unavailable}

        :error ->
          {:cont, {:ok, entries, skipped + 1}}
      end
    end)
  end

  defp write_archive(state, job, entries, skipped, scanned, row, done_all?, last_offset) do
    instance = state.instance
    now = System.system_time(:millisecond)
    moved = length(entries)

    job = %{
      job
      | cursor: {row.first_seq, if(done_all?, do: :done, else: last_offset)},
        moved: job.moved + moved,
        skipped: job.skipped + skipped,
        scanned: job.scanned + scanned,
        updated_at: now
    }

    state =
      if done_all?,
        do: %{state | segments: Map.delete(state.segments, job.id)},
        else: state

    result =
      case entries do
        [] ->
          Store.write(instance, [job_put(job)], sync: false)

        entries ->
          # The writer lives in the edge domain: a down or restarting writer
          # must back this job off like any transient error, never crash the
          # Replayer (and with it the dispatch domain).
          try do
            Queue.redrive(instance, entries, [job_put(job)])
          catch
            :exit, reason -> {:error, {:writer_down, reason}}
          end
      end

    case result do
      :ok -> {:ok, state, job, moved, false}
      {:ok, _n} -> {:ok, state, job, moved, false}
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  # The lanes of the sinks an archive replay re-drives: the stored hook is the
  # envelope the lane is resolved from (ADR 0004, section 2).
  defp replay_lanes(nil, _indexes), do: nil
  defp replay_lanes(lanes, indexes), do: Enum.map(indexes, fn {i, _mod} -> Enum.at(lanes, i) end)

  defp selected_sinks(indexes, :all), do: indexes

  defp selected_sinks(indexes, selected),
    do: Enum.filter(indexes, fn {i, _mod} -> i in selected end)

  defp filter_sinks(filter, sinks) do
    case Map.get(filter, :sinks) do
      nil ->
        sinks
        |> Enum.with_index()
        |> Enum.map(fn {{mod, _opts}, i} -> {i, mod} end)

      indexes ->
        Enum.flat_map(indexes, fn i ->
          case Enum.at(sinks, i) do
            nil -> []
            {mod, _opts} -> [{i, mod}]
          end
        end)
    end
  end

  defp finish_job(state, job) do
    now = System.system_time(:millisecond)
    job = %{job | state: :done, finished_at: now, updated_at: now}

    case Store.write(state.instance, [job_put(job)], sync: true) do
      :ok ->
        emit_state(state.instance, job)
        {:ok, prune_finished(state), job, 0, true}

      {:error, reason} ->
        {:error, state, job, reason}
    end
  end

  defp advance_skipped(state, job, row) do
    now = System.system_time(:millisecond)

    job = %{
      job
      | cursor: {row.first_seq, :done},
        skipped: job.skipped + row.count,
        updated_at: now
    }

    state = %{state | segments: Map.delete(state.segments, job.id)}

    case Store.write(state.instance, [job_put(job)], sync: false) do
      :ok -> {:ok, state, job, 0, false}
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  # ── quarantine steps ──────────────────────────────────────────────────────

  # The page's hits this step won a claim on (`Quarantine.claim/3`), in page
  # order. A page that would pass the pen's claim cap fails, and the tick
  # retries it.
  defp claim_page(instance, class, hits) do
    sized = for {key, summary} <- hits, do: {key, Map.get(summary, :size, 0)}

    with {:ok, won} <- Quarantine.claim(instance, class, sized) do
      won = MapSet.new(won, &elem(&1, 0))
      {:ok, Enum.filter(hits, fn {key, _summary} -> MapSet.member?(won, key) end)}
    end
  end

  # Commit what `release_page/3` built, then end every claim of the page: the
  # keys whose pen deletes were in a batch that committed are settled, the rest
  # given up. A writer that exited under the batch leaves its outcome unknown:
  # the pen reconciles those keys. Any other refusal (`:tenant_erasing`, a
  # store error) committed nothing, so every claim is given up.
  defp release_claimed(state, job, page, {entries, ops, moved_keys, kept_keys, skipped}) do
    instance = state.instance
    now = System.system_time(:millisecond)

    job = %{
      job
      | cursor: page.last || job.cursor,
        scanned: job.scanned + page.scanned,
        skipped: job.skipped + page.unclaimed + skipped,
        updated_at: now
    }

    job = if page.exhausted?, do: %{job | state: :done, finished_at: now}, else: job

    case commit_release(instance, job, entries, ops, page.exhausted?) do
      {:ok, moved, duplicates} ->
        Quarantine.settle(instance, page.class, moved_keys)
        Quarantine.unclaim(instance, kept_keys)
        job = %{job | moved: job.moved + moved, skipped: job.skipped + duplicates}

        if moved > 0 do
          Telemetry.emit([:replay, :moved], %{count: moved}, %{
            instance: instance,
            replay_id: job.id,
            kind: job.kind
          })
        end

        state = if page.exhausted?, do: finish_release(state, job), else: state
        {:ok, state, job, moved, page.exhausted?}

      {:error, {:writer_down, _reason} = reason} ->
        Quarantine.reconcile(instance, moved_keys)
        Quarantine.unclaim(instance, kept_keys)
        {:error, state, job, reason}

      {:error, reason} ->
        Quarantine.unclaim(instance, moved_keys ++ kept_keys)
        {:error, state, job, reason}
    end
  end

  # Each claimed hit's envelope, re-verified. Returns the queue entries, the
  # deletes for their pen entries, the keys those deletes are for, the other
  # claimed keys, and how many hits were skipped: a hit that stays held (a
  # failed check, an unknown source, a body gone or unreadable), or one no sink
  # of its source selects (`Ankusa.Filter`), which leaves the pen with nothing
  # to commit, as a filtered hook is never stored. A store error, or a source
  # store that cannot answer, fails the page so the tick retries it: nothing is
  # released and nothing is counted as held.
  defp release_page(instance, hits, replay_id) do
    result =
      Enum.reduce_while(hits, {[], [], [], [], 0}, fn {key, _summary} = hit,
                                                      {entries, ops, moved, kept, skipped} ->
        case Quarantine.envelope(instance, hit) do
          {:ok, env} ->
            case reverify(instance, env) do
              {:ok, entry} ->
                entry = Map.put(entry, :replay_id, replay_id)

                {:cont,
                 {[entry | entries], Quarantine.delete_ops(key) ++ ops, [key | moved], kept,
                  skipped}}

              :filtered ->
                {:cont,
                 {entries, Quarantine.delete_ops(key) ++ ops, [key | moved], kept, skipped + 1}}

              :failed ->
                {:cont, {entries, ops, moved, [key | kept], skipped + 1}}

              :unavailable ->
                {:halt, {:error, :source_store_unavailable}}
            end

          held
          when held in [
                 :not_found,
                 {:error, :undecodable},
                 {:error, :unsupported_envelope_version}
               ] ->
            {:cont, {entries, ops, moved, [key | kept], skipped + 1}}

          {:error, reason} ->
            {:halt, {:error, reason}}
        end
      end)

    case result do
      {:error, reason} ->
        {:error, reason}

      {entries, ops, moved, kept, skipped} ->
        {:ok, Enum.reverse(entries), ops, moved, kept, skipped}
    end
  end

  # Each claimed hold's envelope, as `release_page/3` builds a verification
  # entry's but with no verifier: the hold verified when it arrived. A hold
  # whose source is gone, or whose envelope is gone or unreadable, stays held
  # and is skipped; one no sink of its source selects leaves the pen, skipped.
  # A store error, or a source store that cannot answer, fails the page.
  defp hold_page(instance, hits, replay_id) do
    result =
      Enum.reduce_while(hits, {[], [], [], [], 0}, fn {key, _summary} = hit,
                                                      {entries, ops, moved, kept, skipped} ->
        with {:ok, env} <- Hold.envelope(instance, hit),
             {:ok, source} <- SourceStore.fetch(instance, env.source_id) do
          r = Routing.resolve(instance, source, env, dedupe: false, telemetry: false)

          if r.selected == [] do
            {:cont,
             {entries, Quarantine.delete_ops(key) ++ ops, [key | moved], kept, skipped + 1}}
          else
            entry = %{
              envelope: %{env | seq: nil},
              sinks: source.sinks,
              lanes: r.lanes,
              selected: r.selected,
              dedupe_ttl_ms: source.dedupe && source.dedupe.ttl_ms,
              replay_id: replay_id
            }

            {:cont,
             {[entry | entries], Quarantine.delete_ops(key) ++ ops, [key | moved], kept, skipped}}
          end
        else
          held
          when held in [
                 :error,
                 {:error, :not_found},
                 {:error, :undecodable},
                 {:error, :unsupported_envelope_version}
               ] ->
            {:cont, {entries, ops, moved, [key | kept], skipped + 1}}

          {:error, :unavailable} ->
            {:halt, {:error, :source_store_unavailable}}

          {:error, reason} ->
            {:halt, {:error, reason}}
        end
      end)

    case result do
      {:error, reason} ->
        {:error, reason}

      {entries, ops, moved, kept, skipped} ->
        {:ok, Enum.reverse(entries), ops, moved, kept, skipped}
    end
  end

  # The timestamp window is judged at the hook's receive time (`:now`, see
  # `Ankusa.Verifier.check_timestamp/2`): the release is late, the hook was
  # not. A verifier that raises fails the check like any other.
  defp reverify(instance, env) do
    case SourceStore.fetch(instance, env.source_id) do
      {:ok, source} ->
        env = %{env | tenant_id: env.tenant_id || source.tenant_id}
        {mod, opts} = source.verifier

        case safe_verify(mod, env, opts) do
          :ok ->
            verification = %Verification{
              status: :ok,
              provider: mod,
              scheme: Verifier.scheme_name(mod, opts)
            }

            env = %{env | verification: verification, seq: nil}
            r = Routing.resolve(instance, source, env, dedupe: true)

            if r.selected == [] do
              :filtered
            else
              {:ok,
               %{
                 envelope: %{env | dedupe_key: r.dedupe_key, event_type: r.event_type},
                 sinks: source.sinks,
                 lanes: r.lanes,
                 selected: r.selected,
                 dedupe_ttl_ms: source.dedupe && source.dedupe.ttl_ms
               }}
            end

          _failed ->
            :failed
        end

      :error ->
        :failed

      {:error, :unavailable} ->
        :unavailable
    end
  end

  defp safe_verify(mod, env, opts) do
    mod.verify(env, Keyword.put(opts, :now, div(env.received_at, 1000)))
  rescue
    error -> {:error, {:raised, error}}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  # Nothing passed: only the cursor moves, with the pen deletes of the hooks no
  # sink selected (`reverify/2`). Otherwise the writer commits the
  # hooks, the pen deletes and the cursor as one synced batch. A duplicate
  # (the provider's own retry already got through) still leaves the pen. The
  # record written here predates this page's moved/duplicate counts; the next
  # progress write (or `finish_release/2`) carries them.
  defp commit_release(instance, job, [], ops, finished?) do
    case Store.write(instance, ops ++ [job_put(job)], sync: finished?) do
      :ok -> {:ok, 0, 0}
      {:error, reason} -> {:error, reason}
    end
  end

  defp commit_release(instance, job, entries, ops, _finished?) do
    # The writer lives in the edge domain: a down or restarting writer must
    # back this job off like any transient error, never crash the Replayer.
    result =
      try do
        Queue.release(instance, entries, ops ++ [job_put(job)])
      catch
        :exit, reason -> {:error, {:writer_down, reason}}
      end

    case result do
      {:ok, results} ->
        {:ok, Enum.count(results, &match?({:committed, _}, &1)),
         Enum.count(results, &match?({:duplicate, _}, &1))}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # The counters the commit just settled (moved, duplicates) were not in the
  # record it wrote; a finished job gets no further progress write, so persist
  # them now.
  defp finish_release(state, job) do
    case Store.write(state.instance, [job_put(job)], sync: true) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("[ankusa] replay job #{job.id} final persist failed: #{inspect(reason)}")
    end

    emit_state(state.instance, job)
    prune_finished(put_job(state, job))
  end

  # ── job bookkeeping ───────────────────────────────────────────────────────

  # `:dlq` and `:quarantine` jobs only touch entries at or before their own
  # creation (or their `until`), so what fails again during the job is never
  # picked up a second time.
  defp upto(%{kind: kind, filter: filter}, now) when kind in [:dlq, :quarantine] do
    min(Map.get(filter, :until, now), now)
  end

  defp upto(_spec, _now), do: nil

  # A new job. A lifecycle job covers the trail as it is now (`ceiling`), so
  # events the replay itself provokes are never picked up.
  defp start_job(state, spec, context) do
    now = System.system_time(:millisecond)

    with {:ok, ceiling} <- ceiling(state.instance, spec),
         job = %{
           id: Map.get(spec, :job_id) || UUIDv7.generate(),
           kind: spec.kind,
           filter: spec.filter,
           rate: spec.rate,
           max_lag_ms: spec.max_lag_ms,
           state: :running,
           created_at: now,
           updated_at: now,
           finished_at: nil,
           cursor: nil,
           upto: upto(spec, now),
           ceiling: ceiling,
           moved: 0,
           scanned: 0,
           skipped: 0,
           delivered: 0,
           dead: 0,
           error: nil
         },
         :ok <-
           Audit.commit(state.instance, context, job_attrs("replay.create", job, nil), [
             job_put(job)
           ]) do
      emit_state(state.instance, job)
      {:reply, {:ok, :created, job}, arm(put_job(state, job))}
    else
      {:error, _reason} -> {:reply, {:error, :store_unavailable}, state}
    end
  end

  defp ceiling(instance, %{kind: :lifecycle}), do: Audit.last_seq(instance)
  defp ceiling(_instance, _spec), do: {:ok, nil}

  # The next page of the window: up to `n` flagged rows in the filter, with
  # their entities, within @lifecycle_scan rows of the trail.
  defp lifecycle_page(state, job, n) do
    cursor = job.cursor || 0

    with {:ok, entries} <- Audit.page(state.instance, cursor, @lifecycle_scan),
         taken = Enum.take_while(entries, fn {seq, _row} -> seq <= job.ceiling end),
         {:ok, erased} <- Tenant.erased(state.instance),
         {:ok, page} <- lifecycle_collect({state.instance, erased}, taken, job, n) do
      page = %{
        page
        | exhausted?:
            length(taken) < length(entries) or
              (page.all? and length(entries) < @lifecycle_scan) or page.last >= job.ceiling
      }

      lifecycle_hand_over(state, job, page)
    else
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  defp lifecycle_collect(context, entries, job, n) do
    acc = %{
      rows: [],
      last: job.cursor || 0,
      scanned: 0,
      skipped: 0,
      moved: 0,
      all?: true,
      exhausted?: false
    }

    result =
      Enum.reduce_while(entries, acc, fn
        _entry, %{moved: moved} = acc when moved >= n ->
          {:halt, %{acc | all?: false}}

        {seq, decoded}, acc ->
          acc = %{acc | last: seq, scanned: acc.scanned + 1}

          case lifecycle_entry(context, decoded, job) do
            :skip -> {:cont, acc}
            :gone -> {:cont, %{acc | skipped: acc.skipped + 1}}
            {:ok, pair} -> {:cont, %{acc | rows: [pair | acc.rows], moved: acc.moved + 1}}
            {:error, reason} -> {:halt, {:error, reason}}
          end
      end)

    case result do
      {:error, reason} -> {:error, reason}
      page -> {:ok, %{page | rows: Enum.reverse(page.rows)}}
    end
  end

  # A tenant that is being erased, or was erased after the row was written, has
  # nothing to re-emit: its entities are gone or going (`Ankusa.Tenant`), and a
  # replayed `source.created` would announce an endpoint the erase removed.
  defp lifecycle_entry({instance, erased}, {:ok, %{publish: true} = row}, job) do
    cond do
      not Lifecycle.in_window?(row, job.filter) ->
        :skip

      Tenant.suppressed?(instance, erased, row) ->
        :gone

      true ->
        case Audit.entity(instance, row.seq) do
          {:ok, entity} -> {:ok, {row, entity}}
          :not_found -> :gone
          {:error, reason} -> {:error, reason}
        end
    end
  end

  # A row that cannot be read is a row that cannot be replayed.
  defp lifecycle_entry(_context, {:error, _reason}, _job), do: :gone
  defp lifecycle_entry(_context, {:ok, _row}, _job), do: :skip

  # Nothing to send in this page: the cursor moves on its own.
  defp lifecycle_hand_over(state, job, %{rows: []} = page) do
    case lifecycle_advance(state, job, page) do
      {:ok, job} -> {:ok, prune_finished(state), job, 0, job.state == :done}
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  defp lifecycle_hand_over(state, job, page) do
    with pid when is_pid(pid) <- Ankusa.whereis(state.instance, :lifecycle),
         :ok <- Publisher.replay(state.instance, job.id, page.rows, self()) do
      page = %{page | rows: []} |> Map.put(:monitor, Process.monitor(pid))
      {:ok, %{state | lifecycle: Map.put(state.lifecycle, job.id, page)}, job, page.moved, false}
    else
      # The replay backlog is full: ask again next tick, spending nothing.
      {:error, :busy} -> {:ok, state, job, 0, false}
      nil -> {:error, state, job, :not_running}
      {:error, reason} -> {:error, state, job, reason}
    end
  end

  # The job's cursor moves past a page, with its counters, and is written with
  # the job record; the job is done when the page was the last one.
  defp lifecycle_advance(state, job, page) do
    now = System.system_time(:millisecond)

    job = %{
      job
      | cursor: page.last,
        moved: job.moved + page.moved,
        scanned: job.scanned + page.scanned,
        skipped: job.skipped + page.skipped,
        updated_at: now
    }

    finished? = page.exhausted? and job.state == :running
    job = if finished?, do: %{job | state: :done, finished_at: now}, else: job

    case Store.write(state.instance, [job_put(job)], sync: finished?) do
      :ok ->
        if finished?, do: emit_state(state.instance, job)
        {:ok, job}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp lifecycle_settled(state, id, page) do
    with {:ok, job} <- Map.fetch(state.jobs, id),
         {:ok, job} <- lifecycle_advance(state, job, page) do
      state |> put_job(job) |> prune_finished()
    else
      :error ->
        state

      {:error, reason} ->
        Logger.warning(
          "[ankusa] replay job #{id} could not move past a lifecycle page, " <>
            "sending it again: #{inspect(reason)}"
        )

        state
    end
  end

  defp job_put(job) do
    {:put, :default, Keys.replay_job(job.id), :erlang.term_to_binary(job)}
  end

  defp put_job(state, job) do
    %{state | jobs: Map.put(state.jobs, job.id, job)}
  end

  defp active_jobs(jobs) do
    jobs
    |> Map.values()
    |> Enum.reject(&(&1.state in @finished_states))
  end

  # A job that just finished may leave finished jobs piling up: keep the newest
  # `@keep_finished` and delete the rest.
  defp prune_finished(state) do
    stale =
      state.jobs
      |> Map.values()
      |> Enum.filter(&(&1.state in @finished_states))
      |> Enum.sort_by(& &1.created_at, :desc)
      |> Enum.drop(@keep_finished)
      |> Enum.map(& &1.id)

    if stale == [] do
      state
    else
      case Store.write(
             state.instance,
             Enum.map(stale, &{:delete, :default, Keys.replay_job(&1)}),
             sync: false
           ) do
        :ok ->
          %{state | jobs: Map.drop(state.jobs, stale)}

        {:error, _reason} ->
          state
      end
    end
  end

  defp maybe_auto_pause(state, id) do
    case Map.fetch(state.jobs, id) do
      {:ok, %{state: :running} = job} ->
        win = Map.fetch!(state.windows, id)
        # Parked rows count as failures: a replay into a destination whose
        # breaker is open would otherwise never dead-letter again, and so never
        # pause, while it drains the whole DLQ into rows waiting on the breaker.
        failed = win.dead + Map.get(win, :parked, 0)

        if failed >= @auto_pause_min_dead and failed > win.delivered do
          now = System.system_time(:millisecond)

          job = %{
            job
            | state: :paused,
              error:
                "auto-paused: #{win.dead} replayed deliveries dead-lettered again and " <>
                  "#{Map.get(win, :parked, 0)} parked behind an open circuit breaker, " <>
                  "#{win.delivered} delivered, since it last resumed",
              updated_at: now
          }

          case Store.write(state.instance, [job_put(job)], sync: true) do
            :ok ->
              emit_state(state.instance, job)
              put_job(state, job)

            {:error, _reason} ->
              state
          end
        else
          state
        end

      _ ->
        state
    end
  end

  # ── timer ─────────────────────────────────────────────────────────────────

  defp arm(state) do
    any_running? = Enum.any?(state.jobs, fn {_id, job} -> job.state == :running end)

    cond do
      any_running? and state.timer == nil ->
        %{state | timer: Process.send_after(self(), :tick, @tick_ms)}

      not any_running? and state.timer != nil ->
        Process.cancel_timer(state.timer)
        %{state | timer: nil}

      true ->
        state
    end
  end

  # ── load ──────────────────────────────────────────────────────────────────

  # Trusted, internally written data (this node's own store rows); never request input.
  # sobelow_skip ["Misc.BinToTerm"]
  defp load_jobs(instance) do
    %{lo: lo, hi: hi} = Keys.family(:replays)

    Store.fold(instance, :replays, {lo, hi}, %{}, fn _key, value, acc ->
      job = :erlang.binary_to_term(value)
      {:cont, Map.put(acc, job.id, job)}
    end)
  end

  # ── telemetry ─────────────────────────────────────────────────────────────

  defp emit_throttled(instance, job, reason) do
    Telemetry.emit([:replay, :throttled], %{}, %{
      instance: instance,
      replay_id: job.id,
      reason: reason
    })
  end

  defp emit_state(instance, job) do
    Telemetry.emit([:replay, :state], %{}, %{
      instance: instance,
      replay_id: job.id,
      kind: job.kind,
      state: job.state
    })
  end
end
