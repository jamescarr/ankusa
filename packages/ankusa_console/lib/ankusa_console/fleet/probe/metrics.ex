defmodule AnkusaConsole.Fleet.Probe.Metrics do
  @moduledoc """
  The node's numbers: `GET /metrics` every 15 s (a node samples its gauges
  every `admin.gauge_interval_ms`, 15 s by default). When a scrape took more
  than 2 s the next one is 60 s later, until one is quick again.

  Only the 30 families of `families/0` are read (`AnkusaConsole.Prometheus`);
  the body is dropped. It sets:

    * `gauges`: `%{name => number}`, the sum over its label sets of each gauge
      family the scrape has, named without `ankusa_` (`:queue_pending`,
      `:dlq_rows`, `:quarantine_held_hooks`, `:tenants_suspended`,
      `:audit_outbox_backlog`, …), and the node's running totals
      `:lifecycle_delivered_total` and `:lifecycle_dropped_total`;
    * `rates`: per second since the previous scrape, `:ingest_committed`,
      `:ingest_refused`, `:delivered_ok`, `:delivered_failed` and
      `:dead_lettered`. A counter that went down means the node restarted, and
      its rate is `0.0`. The first scrape sets none: a rate takes two;
    * `series`: the last 120 values of the five rates but `:dead_lettered`,
      and of the gauges `:queue_pending` and `:dlq_rows`, oldest first;
    * `top_tenants`: at most 20 `%{tenant, pending, inflight, ingest_rate}`:
      the busiest by pending (`ankusa_tenant_pending`), by in-flight
      deliveries (`ankusa_dispatch_tenant_inflight`) and by hooks ingested per
      second, rank by rank across the three, so the first of each is always
      listed. The node's `"other"` series is never one. Empty on a node under
      `metrics.detail: none`, whose metrics carry no tenant.

  The previous sample lives in the probe's state, which the poller keeps, not
  in the snapshot: the counters, the series, and each tenant's ingest total,
  for at most 5 000 tenants. Past that, the tenants it already follows are
  kept and the rest are added to `"other"`, as a node itself folds its own
  series past `metrics.max_series_per_metric`.

  A body over 32 MiB is not parsed: `last_error` is an `:unexpected` error
  whose `reason` is `:metrics_too_large`, and the fields stay as they were. A
  `403` (the service token lacks `metrics:read`) empties the four fields, with
  the error; any other answer it cannot use keeps them, with the error. A
  `401` is `{:unauthorized, …}`; no answer is `{:unanswered, …}`.
  """

  @behaviour AnkusaConsole.Fleet.Probe

  alias AnkusaConsole.{Api, Prometheus}
  alias AnkusaConsole.Api.{Admin, Error}

  @interval_ms 15_000
  @slow_interval_ms 60_000
  @slow_ms 2_000
  @timeout_ms 5_000
  @max_body 32 * 1024 * 1024
  @series_max 120
  @top_max 20
  @tenants_max 5_000

  @ingest "ankusa_ingest_requests_total"
  @refused "ankusa_ingest_refused_total"
  @deliveries "ankusa_dispatch_deliveries_total"
  @dead_lettered "ankusa_dispatch_dead_lettered_total"
  @tenant_pending "ankusa_tenant_pending"
  @tenant_inflight "ankusa_dispatch_tenant_inflight"

  # The gauges, and the two lifecycle counters kept as totals, by the key they
  # take in `gauges`.
  @gauges [
    {"ankusa_queue_pending", :queue_pending},
    {"ankusa_queue_scheduled", :queue_scheduled},
    {"ankusa_queue_inflight", :queue_inflight},
    {"ankusa_queue_oldest_due_age_seconds", :queue_oldest_due_age_seconds},
    {"ankusa_dlq_rows", :dlq_rows},
    {"ankusa_dlq_bytes", :dlq_bytes},
    {"ankusa_quarantine_entries", :quarantine_entries},
    {"ankusa_quarantine_bytes", :quarantine_bytes},
    {"ankusa_quarantine_max_bytes", :quarantine_max_bytes},
    {"ankusa_quarantine_held_hooks", :quarantine_held_hooks},
    {"ankusa_quarantine_held_tenants", :quarantine_held_tenants},
    {"ankusa_tenants", :tenants},
    {"ankusa_tenants_suspended", :tenants_suspended},
    {"ankusa_quota_tenants_warning", :quota_tenants_warning},
    {"ankusa_quota_tenants_exceeded", :quota_tenants_exceeded},
    {"ankusa_dispatch_breakers_open", :dispatch_breakers_open},
    {"ankusa_disk_free_bytes", :disk_free_bytes},
    {"ankusa_disk_total_bytes", :disk_total_bytes},
    {"ankusa_store_disk_bytes", :store_disk_bytes},
    {"ankusa_vm_memory_bytes", :vm_memory_bytes},
    {"ankusa_lifecycle_delivered_total", :lifecycle_delivered_total},
    {"ankusa_lifecycle_dropped_total", :lifecycle_dropped_total},
    {"ankusa_audit_outbox_backlog", :audit_outbox_backlog},
    {"ankusa_fleet_limiter_degraded", :fleet_limiter_degraded}
  ]

  @families [
    @ingest,
    @refused,
    @deliveries,
    @dead_lettered,
    "ankusa_queue_pending",
    "ankusa_queue_scheduled",
    "ankusa_queue_inflight",
    "ankusa_queue_oldest_due_age_seconds",
    "ankusa_dlq_rows",
    "ankusa_dlq_bytes",
    "ankusa_quarantine_entries",
    "ankusa_quarantine_bytes",
    "ankusa_quarantine_max_bytes",
    "ankusa_quarantine_held_hooks",
    "ankusa_quarantine_held_tenants",
    "ankusa_tenants",
    "ankusa_tenants_suspended",
    "ankusa_quota_tenants_warning",
    "ankusa_quota_tenants_exceeded",
    "ankusa_dispatch_breakers_open",
    "ankusa_disk_free_bytes",
    "ankusa_disk_total_bytes",
    "ankusa_store_disk_bytes",
    "ankusa_vm_memory_bytes",
    @tenant_pending,
    @tenant_inflight,
    "ankusa_lifecycle_delivered_total",
    "ankusa_lifecycle_dropped_total",
    "ankusa_audit_outbox_backlog",
    "ankusa_fleet_limiter_degraded"
  ]

  @rates [:ingest_committed, :ingest_refused, :delivered_ok, :delivered_failed, :dead_lettered]
  @rate_series [:ingest_committed, :ingest_refused, :delivered_ok, :delivered_failed]
  @gauge_series [:queue_pending, :dlq_rows]

  # Ingest outcomes that are neither a commit nor a refusal.
  @not_refused ["committed", "duplicate", "filtered"]

  @type state :: %{
          at_ms: integer() | nil,
          counters: %{atom() => number()} | nil,
          tenants: %{String.t() => number()},
          series: %{atom() => [number()]},
          slow?: boolean()
        }

  @doc "The metric families the probe reads, in the order of the plan's list."
  @spec families() :: [String.t()]
  def families, do: @families

  @impl true
  def init(_node), do: %{at_ms: nil, counters: nil, tenants: %{}, series: %{}, slow?: false}

  @impl true
  def interval_ms(%{slow?: true}), do: @slow_interval_ms
  def interval_ms(_state), do: @interval_ms

  @impl true
  def timeout_ms(_state), do: @timeout_ms

  @impl true
  def run(node, credential, state) do
    started = now_ms()
    answer = Admin.get_metrics(node, credential, timeout_ms: @timeout_ms)
    now = now_ms()
    state = %{state | slow?: now - started > @slow_ms}

    case answer do
      {:ok, %{body: body}} when byte_size(body) > @max_body ->
        {:ok, %{last_error: too_large(node)}, state}

      {:ok, %{body: body}} when is_binary(body) ->
        scrape(Prometheus.parse(body, @families), now, state)

      {:ok, %{status: status}} ->
        {:ok, %{last_error: Error.unexpected(Api.node_id(node), status, "")}, state}

      {:error, %Error{kind: :unauthorized}} ->
        {:unauthorized, %{}, state}

      {:error, %Error{kind: :unreachable} = error} ->
        {:unanswered, error, state}

      {:error, %Error{kind: :forbidden} = error} ->
        fields = %{gauges: %{}, rates: %{}, series: %{}, top_tenants: [], last_error: error}
        {:ok, fields, %{init(node) | slow?: state.slow?}}

      {:error, error} ->
        {:ok, %{last_error: error}, state}
    end
  end

  defp too_large(node) do
    id = Api.node_id(node)

    %Error{
      kind: :unexpected,
      node_id: id,
      status: 200,
      reason: :metrics_too_large,
      message: "#{id}'s metrics are over 32 MiB; the console does not read them."
    }
  end

  defp now_ms, do: System.monotonic_time(:millisecond)

  # ── one scrape ─────────────────────────────────────────────────────────────

  defp scrape(families, now, state) do
    gauges = gauges(families)
    counters = counters(families)
    seconds = if state.at_ms, do: max(now - state.at_ms, 1) / 1_000
    rates = if state.counters, do: rates(counters, state.counters, seconds)
    {tenants, tenant_rates} = tenants(families[@ingest], state.tenants, seconds)
    series = series(state.series, rates, gauges)

    fields = %{
      gauges: gauges,
      series: series,
      top_tenants: top_tenants(families, tenant_rates)
    }

    fields = if rates, do: Map.put(fields, :rates, rates), else: fields
    state = %{state | at_ms: now, counters: counters, tenants: tenants, series: series}
    {:ok, fields, state}
  end

  defp gauges(families) do
    for {family, key} <- @gauges, families[family] != [], into: %{} do
      {key, sum(families[family])}
    end
  end

  defp counters(families) do
    ingest = families[@ingest]
    deliveries = families[@deliveries]

    %{
      ingest_committed: sum(ingest, &(&1["outcome"] == "committed")),
      ingest_refused: sum(ingest, &(&1["outcome"] not in @not_refused)) + sum(families[@refused]),
      delivered_ok: sum(deliveries, &(&1["result"] == "ok")),
      delivered_failed: sum(deliveries, &(&1["result"] != "ok")),
      dead_lettered: sum(families[@dead_lettered])
    }
  end

  defp rates(counters, previous, seconds),
    do: Map.new(@rates, &{&1, rate(counters[&1], previous[&1], seconds)})

  # A counter that went down is a node that restarted: no rate for that
  # interval.
  defp rate(now, before, seconds) when now >= before, do: (now - before) / seconds
  defp rate(_now, _before, _seconds), do: 0.0

  defp series(series, rates, gauges) do
    values =
      Enum.map(@rate_series, &{&1, rates && rates[&1]}) ++
        Enum.map(@gauge_series, &{&1, gauges[&1]})

    Enum.reduce(values, series, fn
      {_key, nil}, series -> series
      {key, value}, series -> Map.put(series, key, push(Map.get(series, key, []), value))
    end)
  end

  defp push(list, value), do: Enum.take(list ++ [value], -@series_max)

  defp sum(samples, keep? \\ fn _labels -> true end) do
    Enum.reduce(samples, 0, fn {labels, value}, acc ->
      if is_number(value) and keep?.(labels), do: acc + value, else: acc
    end)
  end

  # ── tenants ────────────────────────────────────────────────────────────────

  # Each tenant's ingest total, at most 5 000 tenants with "other", and each
  # one's rate since the previous scrape (none on the first).
  defp tenants(samples, previous, seconds) do
    totals =
      Enum.reduce(samples, %{}, fn {labels, value}, acc ->
        case labels do
          %{"tenant_id" => tenant} when is_number(value) ->
            Map.update(acc, tenant, value, &(&1 + value))

          _other ->
            acc
        end
      end)

    tenants = cap(totals, previous)

    rates =
      if seconds do
        Map.new(tenants, fn {tenant, total} ->
          {tenant, rate(total, Map.get(previous, tenant, 0), seconds)}
        end)
      else
        %{}
      end

    {tenants, rates}
  end

  defp cap(totals, previous) do
    {other, named} = Map.pop(totals, "other")

    if map_size(named) < @tenants_max do
      totals
    else
      {known, new} = named |> Map.keys() |> Enum.split_with(&Map.has_key?(previous, &1))
      new = Enum.sort_by(new, &{-named[&1], &1})
      {kept, folded} = (Enum.sort(known) ++ new) |> Enum.split(@tenants_max - 1)
      folded = Enum.reduce(folded, other || 0, &(&2 + named[&1]))
      named |> Map.take(kept) |> Map.put("other", folded)
    end
  end

  defp top_tenants(families, ingest_rates) do
    pending = by_tenant(families[@tenant_pending])
    inflight = by_tenant(families[@tenant_inflight])

    rankings = Enum.map([pending, inflight, ingest_rates], &ranking/1)

    rankings
    |> interleave()
    |> Enum.uniq()
    |> Enum.take(@top_max)
    |> Enum.map(fn tenant ->
      %{
        tenant: tenant,
        pending: Map.get(pending, tenant, 0),
        inflight: Map.get(inflight, tenant, 0),
        ingest_rate: Map.get(ingest_rates, tenant, 0.0)
      }
    end)
    |> Enum.sort_by(&{-&1.pending, -&1.inflight, -&1.ingest_rate, &1.tenant})
  end

  defp by_tenant(samples) do
    Enum.reduce(samples, %{}, fn {labels, value}, acc ->
      case labels do
        %{"tenant" => tenant} when is_number(value) ->
          Map.update(acc, tenant, value, &(&1 + value))

        _other ->
          acc
      end
    end)
  end

  defp ranking(values) do
    values
    |> Enum.filter(fn {tenant, value} -> tenant != "other" and value > 0 end)
    |> Enum.sort_by(fn {tenant, value} -> {-value, tenant} end)
    |> Enum.take(@top_max)
    |> Enum.map(&elem(&1, 0))
  end

  defp interleave(rankings) do
    rankings
    |> Enum.map(&Enum.with_index/1)
    |> Enum.concat()
    |> Enum.sort_by(fn {_tenant, rank} -> rank end)
    |> Enum.map(&elem(&1, 0))
  end
end
