defmodule Ankusa.Replay do
  @moduledoc """
  Operator API for replay jobs (`Ankusa.Dispatch.Replayer`).

  A replay re-sends dead delivery rows (`kind: :dlq`) or archived hooks over a
  time window (`kind: :archive`) through the normal dispatch pipeline, keeping
  each hook's original `id` and `dedupe_key` and stamping the delivery with the
  job's `replay_id`. A third kind, `kind: :quarantine`, re-verifies hooks held
  in the quarantine pen (`Ankusa.Edge.Quarantine`) against the source's
  current verifier and commits the ones that now pass, as new hooks with their
  original `id`; the rest stay in the pen. Every kind only ever uses dispatch
  capacity live traffic leaves free: rows are dripped in at `rate` items per
  second, and only while the Pipeline's oldest-due lag is at most `max_lag_ms`
  and its in-flight window is not full.

  A `kind: :quarantine` job with `class: :policy` releases the pen's other
  class instead (ADR 0007 §5): verified hooks held for a tenant
  (`Ankusa.Edge.Hold`), optionally only those held for one `reason`
  (`:quota_exceeded` or `:suspended`). Nothing is verified again: the hook's
  current source decides its sinks, filters and lanes, the hook keeps its `id`,
  `dedupe_key` and `event_type`, and its tenant's share of the pen is given
  back. A hook whose source is gone stays held and counts as `skipped`.

  A fourth kind, `kind: :lifecycle`, re-emits lifecycle events
  (`Ankusa.Lifecycle`) from the audit trail over a `since`/`until` window of
  the change's time, optionally for some `tenants` (route events belong to
  `"default"`). It re-delivers to the node's lifecycle sinks through the
  lifecycle publisher, not through dispatch: each event keeps the `id` it was
  first emitted with (the id is derived from the audit row) and carries the
  job's id as `replayid`, so a consumer that dedupes on `id` drops what it
  already has. `rate` is rows per second; `max_lag_ms` is not used.

  Jobs are durable and resumable: every job is a store record, its cursor is
  committed in the same batch as the rows it moved, and a restart resumes from
  the last committed page. A job that keeps dead-lettering its deliveries
  pauses itself (auto-pause) instead of feeding a sink that is still down.

  ## Runbook for a Salesforce-sized incident

    1. One job per node — a fleet replay is one `POST /v1/replays` per node, with
       the same `job_id`: `docker-entrypoint replay --nodes … --filter …` (the
       server image) does that and aggregates the status.
    2. Start low: `rate: 100` or so, and watch the node's metrics.
    3. PATCH `rate` upward while live latency stays flat. The replay takes only
       spare capacity, so it is always safe to leave running; the only knob is
       how long it takes.
    4. A `kind: :dlq` job only touches rows dead-lettered at or before its own
       creation, so rows that die again during the replay are never picked up a
       second time. To re-send those, start another job.
    5. A `kind: :archive` job covers only what the compactor has already
       archived: `to` must be at least `storage.roll_ms + storage.interval_ms`
       in the past.
    6. A `kind: :quarantine` job, like `:dlq`, only touches entries quarantined
       at or before its own creation. Fix the source's secret first (or add the
       new one: `secret: [new, old]`), then start the job; an entry that still
       fails verification stays in the pen and counts as `skipped`. With
       `class: :policy` it releases what was held for tenants: start it once the
       tenant's plan allows the hooks, `tenants: [tenant]` for one of them.
    7. A `kind: :lifecycle` job covers the events the trail held when it was
       created, in `since`/`until`. It is the way back for a lifecycle sink
       that was down for longer than `dispatch.retry` waits, or that lost
       events: start it at the time the outage began.
  """

  alias Ankusa.Audit.Context

  @default_rate 1_000
  @default_max_lag_ms 2_000
  @min_rate 1
  @max_rate 100_000
  @min_max_lag_ms 100
  @max_max_lag_ms 600_000

  @dlq_keys [
    :kind,
    :source_id,
    :id,
    :since,
    :until,
    :tenants,
    :sink,
    :error_class,
    :job_id,
    :rate,
    :max_lag_ms
  ]
  @quarantine_keys [
    :kind,
    :class,
    :reason,
    :source_id,
    :id,
    :since,
    :until,
    :tenants,
    :job_id,
    :rate,
    :max_lag_ms
  ]
  @classes [:verification, :policy]
  @reasons [:quota_exceeded, :suspended]
  @archive_keys [:kind, :from, :to, :source_id, :tenants, :sinks, :job_id, :rate, :max_lag_ms]
  @lifecycle_keys [:kind, :since, :until, :tenants, :job_id, :rate, :max_lag_ms]
  @patch_keys [:state, :rate, :max_lag_ms]
  @max_tenants 1_000
  @job_id_re ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z/

  @doc """
  Create a replay job. `spec` (map or keyword) takes the admin API's keys as
  atoms: for `kind: :dlq` and `kind: :quarantine` the optional `:source_id`,
  `:id`, `:since`, `:until`; for `kind: :dlq` also `:sink` (the sink's index in
  the source) and `:error_class` (`t:Ankusa.Sink.error_class/0`: only rows
  dead-lettered as that class are revived); for `kind: :quarantine` also
  `:class` (`:verification`, the default, or `:policy`, the hooks held for
  tenants) and, with `class: :policy`, `:reason` (`:quota_exceeded` or
  `:suspended`); for `kind: :archive` the required
  `:from`, `:to`, and the optional `:source_id` and `:sinks`; for
  `kind: :lifecycle` the optional `:since` and `:until`; plus `:rate` and
  `:max_lag_ms`. Every kind also takes `:tenants`, a non-empty list of tenant
  ids: the job only touches hooks (a lifecycle job, events) owned by those
  tenants (the admin API sets it from the caller's `tenant:` scopes), and
  `:job_id`, a lowercase UUID that names the job: starting again with the same
  `:job_id`, kind and filter answers `:existing` whatever the job's state, which
  is how one job is fanned out to every node of a fleet and started again after
  a failure (`docker-entrypoint replay`).

  Returns `{:ok, :created, job}`, or `{:ok, :existing, job}` when a `running`
  or `paused` job with the same kind and filter already exists (a proxy retry
  is idempotent). `{:error, {:invalid, field}}` names a bad field (`"job_id"`
  also when that id belongs to a job with another kind or filter),
  `{:error, :too_many_replays}` the 16-job cap, and
  `{:error, {:role_not_enabled, :edge}}` an archive or quarantine job on a
  node without a queue writer (`{:role_not_enabled, :lifecycle}`: a lifecycle
  job on a node with no lifecycle sinks).
  """
  @spec start(atom(), map() | keyword(), keyword()) ::
          {:ok, :created | :existing, map()}
          | {:error,
             {:invalid, String.t()}
             | :too_many_replays
             | {:role_not_enabled, atom()}
             | :store_unavailable}
  def start(instance, spec, opts \\ []) do
    with {:ok, spec} <- validate_spec(instance, spec) do
      call(instance, {:start, spec, Context.from_opts(opts)})
    end
  end

  @doc """
  Every job, newest first. `tenants` limits the list to the jobs scoped to
  tenants inside that list (`nil` is every job, including unscoped ones).
  """
  @spec list(atom(), [String.t()] | nil) :: {:ok, [map()]} | {:error, :store_unavailable}
  def list(instance, tenants \\ nil) do
    with {:ok, jobs} <- call(instance, :list) do
      {:ok, Enum.filter(jobs, &visible?(&1, tenants))}
    end
  end

  @doc """
  The earliest `key` (`:since` of a quarantine job, `:from` of an archive job)
  among the live (`running` or `paused`) jobs of `kind`: what retention must not
  delete past, because a job still reads from there. A job without the key needs
  everything (`0`). `class` (`:verification` or `:policy`; `nil`, every job of
  the kind) counts only the quarantine jobs of that class of the pen, a job
  whose filter names no class being `:verification`. `:infinity` when this node
  runs no replayer, so no job can exist; `{:error, :store_unavailable}` when the
  replayer cannot say, and retention then deletes nothing.
  """
  @spec live_floor(atom(), :quarantine | :archive, :since | :from, :verification | :policy | nil) ::
          {:ok, non_neg_integer() | :infinity} | {:error, :store_unavailable}
  def live_floor(instance, kind, key, class \\ nil) when class in [nil | @classes] do
    case Ankusa.whereis(instance, :replayer) do
      nil ->
        {:ok, :infinity}

      _pid ->
        with {:ok, jobs} <- list(instance) do
          floor =
            for %{kind: ^kind, state: state, filter: filter} <- jobs,
                state in [:running, :paused],
                class == nil or Map.get(filter, :class, :verification) == class,
                reduce: :infinity do
              floor -> min(floor, Map.get(filter, key) || 0)
            end

          {:ok, floor}
        end
    end
  end

  @doc "One job by id; a job outside `tenants` (see `list/2`) is `:not_found`."
  @spec get(atom(), String.t(), [String.t()] | nil) ::
          {:ok, map()} | {:error, :not_found | :store_unavailable}
  def get(instance, id, tenants \\ nil) do
    with {:ok, job} <- call(instance, {:get, id}) do
      if visible?(job, tenants), do: {:ok, job}, else: {:error, :not_found}
    end
  end

  @doc """
  Patch a job: `:state` (`:running | :paused | :cancelled`), `:rate` and/or
  `:max_lag_ms`. `{:error, :finished}` for a `done`, `cancelled` or `failed`
  job; a job outside the `tenants:` option (see `list/2`) is `:not_found`. Resuming clears
  `error` and resets the auto-pause window.
  """
  @spec update(atom(), String.t(), map() | keyword(), keyword()) ::
          {:ok, map()}
          | {:error, :not_found | :finished | {:invalid, String.t()} | :store_unavailable}
  def update(instance, id, patch, opts \\ []) do
    with {:ok, patch} <- validate_patch(patch),
         :ok <- check_visible(instance, id, Keyword.get(opts, :tenants)) do
      call(instance, {:update, id, patch, Context.from_opts(opts)})
    end
  end

  defp check_visible(_instance, _id, nil), do: :ok

  defp check_visible(instance, id, tenants) do
    with {:ok, _job} <- get(instance, id, tenants), do: :ok
  end

  # A job scoped to tenants (its filter's `:tenants`) is visible to a caller
  # limited to `tenants` only when every tenant it touches is one of theirs. An
  # unscoped job touches every tenant, so only an unlimited caller sees it.
  defp visible?(_job, nil), do: true

  defp visible?(%{filter: filter}, tenants) do
    case Map.get(filter, :tenants) do
      [_ | _] = scoped -> Enum.all?(scoped, &(&1 in tenants))
      _ -> false
    end
  end

  @doc "The admin API's Replay object for a job map (atoms to strings)."
  @spec to_json(map()) :: map()
  def to_json(job) do
    %{
      "id" => job.id,
      "kind" => to_string(job.kind),
      "state" => to_string(job.state),
      "filter" => Map.new(job.filter, fn {k, v} -> {to_string(k), v} end),
      "rate" => job.rate,
      "max_lag_ms" => job.max_lag_ms,
      "created_at" => job.created_at,
      "updated_at" => job.updated_at,
      "finished_at" => job.finished_at,
      "moved" => job.moved,
      "scanned" => job.scanned,
      "skipped" => job.skipped,
      "delivered" => job.delivered,
      "dead" => job.dead,
      "error" => job.error
    }
  end

  defp call(instance, message) do
    GenServer.call(Ankusa.via(instance, :replayer), message, 5_000)
  catch
    :exit, _ -> {:error, :store_unavailable}
  end

  # ── validation ────────────────────────────────────────────────────────────

  defp validate_spec(instance, spec) do
    spec = Map.new(spec)

    with :ok <- kind_ok(Map.get(spec, :kind)),
         :ok <- rate_ok(Map.get(spec, :rate, @default_rate)),
         :ok <- max_lag_ok(Map.get(spec, :max_lag_ms, @default_max_lag_ms)) do
      kind = Map.fetch!(spec, :kind)

      # Keys are validated per kind: a `from`/`to` on a dlq spec (or a
      # `since`/`until` on an archive spec) is a typo, not a silently dropped
      # bound — the former would otherwise replay the whole DLQ.
      keys = keys_for(kind)

      with :ok <- reject_unknown(spec, keys),
           :ok <- job_id_ok(Map.get(spec, :job_id)) do
        case kind do
          kind when kind in [:dlq, :quarantine] ->
            with :ok <- optional_field(spec, :source_id, :string),
                 :ok <- optional_field(spec, :id, :string),
                 :ok <- optional_field(spec, :since, :integer),
                 :ok <- optional_field(spec, :until, :integer),
                 :ok <- sink_ok(Map.get(spec, :sink)),
                 :ok <- error_class_ok(Map.get(spec, :error_class)),
                 :ok <- tenants_ok(Map.get(spec, :tenants)),
                 :ok <- class_ok(spec),
                 :ok <- until_ok(spec) do
              {:ok,
               %{
                 kind: kind,
                 job_id: Map.get(spec, :job_id),
                 filter:
                   spec
                   |> Map.take([
                     :class,
                     :reason,
                     :source_id,
                     :id,
                     :since,
                     :until,
                     :tenants,
                     :sink,
                     :error_class
                   ])
                   # The verification class is what a job without `class` has
                   # always been, so its filter stays the one it always was.
                   |> drop_default_class(),
                 rate: Map.get(spec, :rate, @default_rate),
                 max_lag_ms: Map.get(spec, :max_lag_ms, @default_max_lag_ms)
               }}
            end

          :archive ->
            with :ok <- from_to_ok(instance, spec),
                 :ok <- optional_field(spec, :source_id, :string),
                 :ok <- tenants_ok(Map.get(spec, :tenants)),
                 :ok <- sinks_ok(Map.get(spec, :sinks)) do
              {:ok,
               %{
                 kind: :archive,
                 job_id: Map.get(spec, :job_id),
                 filter: Map.take(spec, [:from, :to, :source_id, :tenants, :sinks]),
                 rate: Map.get(spec, :rate, @default_rate),
                 max_lag_ms: Map.get(spec, :max_lag_ms, @default_max_lag_ms)
               }}
            end

          :lifecycle ->
            with :ok <- tenants_ok(Map.get(spec, :tenants)),
                 :ok <- optional_field(spec, :since, :integer),
                 :ok <- optional_field(spec, :until, :integer),
                 :ok <- until_ok(spec) do
              {:ok,
               %{
                 kind: :lifecycle,
                 job_id: Map.get(spec, :job_id),
                 filter: Map.take(spec, [:since, :until, :tenants]),
                 rate: Map.get(spec, :rate, @default_rate),
                 max_lag_ms: Map.get(spec, :max_lag_ms, @default_max_lag_ms)
               }}
            end
        end
      end
    end
  end

  defp keys_for(:archive), do: @archive_keys
  defp keys_for(:lifecycle), do: @lifecycle_keys
  defp keys_for(:quarantine), do: @quarantine_keys
  defp keys_for(_kind), do: @dlq_keys

  defp validate_patch(patch) do
    patch = Map.new(patch)

    with :ok <- reject_unknown(patch, @patch_keys),
         :ok <- state_ok(Map.get(patch, :state)),
         :ok <- rate_ok(Map.get(patch, :rate)),
         :ok <- max_lag_ok(Map.get(patch, :max_lag_ms)) do
      {:ok, patch}
    end
  end

  # Sorted so the key named in the error does not depend on map internals.
  defp reject_unknown(map, allowed) do
    case map |> Map.keys() |> Enum.sort() |> Enum.find(&(&1 not in allowed)) do
      nil -> :ok
      key -> {:error, {:invalid, to_string(key)}}
    end
  end

  defp kind_ok(:dlq), do: :ok
  defp kind_ok(:quarantine), do: :ok
  defp kind_ok(:archive), do: :ok
  defp kind_ok(:lifecycle), do: :ok
  defp kind_ok(_), do: {:error, {:invalid, "kind"}}

  defp state_ok(nil), do: :ok
  defp state_ok(s) when s in [:running, :paused, :cancelled], do: :ok
  defp state_ok(_), do: {:error, {:invalid, "state"}}

  defp rate_ok(nil), do: :ok

  defp rate_ok(rate) when is_integer(rate) and rate >= @min_rate and rate <= @max_rate,
    do: :ok

  defp rate_ok(_), do: {:error, {:invalid, "rate"}}

  defp max_lag_ok(nil), do: :ok

  defp max_lag_ok(lag)
       when is_integer(lag) and lag >= @min_max_lag_ms and lag <= @max_max_lag_ms,
       do: :ok

  defp max_lag_ok(_), do: {:error, {:invalid, "max_lag_ms"}}

  # An optional key: absent or nil is fine, anything else must be `kind`.
  defp optional_field(spec, key, kind) do
    case Map.get(spec, key) do
      nil -> :ok
      value -> if match_type?(value, kind), do: :ok, else: {:error, {:invalid, to_string(key)}}
    end
  end

  defp match_type?(value, :string), do: is_binary(value)
  defp match_type?(value, :integer), do: is_integer(value)

  # A quarantine job's class of the pen, and the reason of the holds it
  # releases: only the policy class carries one.
  defp class_ok(spec) do
    case {Map.get(spec, :class), Map.get(spec, :reason)} do
      {class, _reason} when class not in [nil | @classes] -> {:error, {:invalid, "class"}}
      {_class, nil} -> :ok
      {:policy, reason} when reason in @reasons -> :ok
      {_class, _reason} -> {:error, {:invalid, "reason"}}
    end
  end

  defp drop_default_class(%{class: :verification} = filter), do: Map.delete(filter, :class)
  defp drop_default_class(filter), do: filter

  defp until_ok(spec) do
    case {Map.get(spec, :since), Map.get(spec, :until)} do
      {since, until} when is_integer(since) and is_integer(until) and until < since ->
        {:error, {:invalid, "until"}}

      _ ->
        :ok
    end
  end

  # `from`/`to` are inclusive bounds on `received_at`. `to` must be old enough
  # that the compactor has already archived the whole window.
  defp from_to_ok(instance, spec) do
    from = Map.get(spec, :from)
    to = Map.get(spec, :to)

    cond do
      not is_integer(from) ->
        {:error, {:invalid, "from"}}

      not is_integer(to) ->
        {:error, {:invalid, "to"}}

      from < 0 ->
        {:error, {:invalid, "from"}}

      to <= from ->
        {:error, {:invalid, "to"}}

      true ->
        config = Ankusa.config(instance)
        roll_ms = config.storage.roll_ms
        interval_ms = config.storage.interval_ms

        if to <= System.system_time(:millisecond) - (roll_ms + interval_ms) do
          :ok
        else
          {:error, {:invalid, "to"}}
        end
    end
  end

  defp job_id_ok(nil), do: :ok

  defp job_id_ok(id) do
    if is_binary(id) and Regex.match?(@job_id_re, id),
      do: :ok,
      else: {:error, {:invalid, "job_id"}}
  end

  defp sink_ok(nil), do: :ok
  defp sink_ok(sink) when is_integer(sink) and sink >= 0 and sink <= 0xFFFD, do: :ok
  defp sink_ok(_), do: {:error, {:invalid, "sink"}}

  defp error_class_ok(nil), do: :ok

  defp error_class_ok(class) do
    if class in Ankusa.Sink.error_classes(), do: :ok, else: {:error, {:invalid, "error_class"}}
  end

  defp sinks_ok(nil), do: :ok

  defp sinks_ok(sinks) do
    if is_list(sinks) and sinks != [] and length(sinks) <= 64 and
         Enum.all?(sinks, &(is_integer(&1) and &1 >= 0)) do
      :ok
    else
      {:error, {:invalid, "sinks"}}
    end
  end

  defp tenants_ok(nil), do: :ok

  defp tenants_ok(tenants) do
    if is_list(tenants) and tenants != [] and length(tenants) <= @max_tenants and
         Enum.all?(tenants, &is_binary/1) do
      :ok
    else
      {:error, {:invalid, "tenants"}}
    end
  end
end
