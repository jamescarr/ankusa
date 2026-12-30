# FLT-4: the metrics probe. The running console's snapshot of node a carries
# its gauges. Two runs of the probe on node a, around five hooks posted for a
# new tenant, count five committed and list the tenant among the busiest.
# Stub nodes serving scrapes the case writes show what the fleet cannot on
# demand: a series capped at 120 samples, a counter that went down (a restart)
# read as no rate, an unreadable line skipped, at most 5 000 tenants followed,
# and a body over 32 MiB not read. Nothing of the fleet is changed but the
# case's own tenant's five hooks.

fn ->
  alias AnkusaConsole.{Credential, Fleet, Prometheus}
  alias AnkusaConsole.Fleet.Probe.Metrics

  service = Credential.service(Drill.token(:service))

  run = fn node, state ->
    {:ok, fields, state} = Metrics.run(node, service, state)
    {fields, state}
  end

  # A stub node whose `/metrics` serves the bodies in turn, the last one from
  # then on.
  scrapes = fn bodies ->
    {:ok, agent} = Agent.start_link(fn -> bodies end)

    %{port: port} =
      Drill.stub_node(fn %{request_path: "/metrics"} ->
        body =
          Agent.get_and_update(agent, fn
            [last] -> {last, [last]}
            [next | rest] -> {next, rest}
          end)

        {200, [{"content-type", "text/plain; version=0.0.4"}], body}
      end)

    %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
  end

  committed = fn n ->
    ~s(ankusa_ingest_requests_total{instance="default",tenant_id="acme",outcome="committed"} #{n}\n)
  end

  # The running console's own poller.
  queue_pending =
    Drill.eventually(fn -> is_number(Fleet.snapshot("a").gauges[:queue_pending]) end, 20_000)

  # Five hooks between two runs on node a.
  a = Fleet.node("a")
  tenant = Drill.fresh("metrics")

  tenant_committed = fn ->
    Drill.admin(:a, :service, :get, "/metrics").body
    |> Prometheus.parse(["ankusa_ingest_requests_total"])
    |> Map.fetch!("ankusa_ingest_requests_total")
    |> Enum.filter(fn {labels, _v} ->
      labels["tenant_id"] == tenant and labels["outcome"] == "committed"
    end)
    |> Enum.map(&elem(&1, 1))
    |> Enum.sum()
  end

  {_first, before} = run.(a, Metrics.init(a))

  statuses =
    for n <- 1..5, do: Drill.post_hook(:a, tenant, "orders", %{n: n, tenant: tenant}).status

  Drill.eventually(fn -> tenant_committed.() == 5 end, 10_000)
  {second, later} = run.(a, before)
  seconds = (later.at_ms - before.at_ms) / 1_000
  committed_delta = round(second.rates.ingest_committed * seconds)
  top_tenant_listed = Enum.any?(second.top_tenants, &(&1.tenant == tenant))

  # 130 scrapes of one stub.
  series_node = scrapes.([committed.(1) <> "ankusa_queue_pending 1\n"])

  {series_fields, _state} =
    Enum.reduce(1..130, {nil, Metrics.init(nil)}, fn _n, {_fields, state} ->
      run.(series_node, state)
    end)

  series_max = series_fields.series |> Map.values() |> Enum.map(&length/1) |> Enum.max()

  # A counter that went down: the node restarted.
  reset_node = scrapes.([committed.(50), committed.(3)])
  {_fields, reset_state} = run.(reset_node, Metrics.init(reset_node))
  {reset_fields, _state} = run.(reset_node, reset_state)
  counter_reset_rate = trunc(reset_fields.rates.ingest_committed)

  # A line that cannot be read, between two that can.
  broken = "ankusa_queue_pending 7\nankusa_dlq_rows{broken=\"x 9\nankusa_dlq_bytes 11\n"
  {broken_fields, _state} = run.(scrapes.([broken]), Metrics.init(nil))

  unreadable_line_skipped =
    broken_fields.gauges == %{queue_pending: 7, dlq_bytes: 11}

  # 6 000 tenants in one scrape.
  many =
    IO.iodata_to_binary(
      for n <- 1..6_000,
          do: ~s(ankusa_ingest_requests_total{tenant_id="t#{n}",outcome="committed"} #{n}\n)
    )

  {_fields, many_state} = run.(scrapes.([many]), Metrics.init(nil))

  # A body over 32 MiB.
  {oversize_fields, _state} =
    run.(scrapes.([:binary.copy("#", 32 * 1024 * 1024 + 1)]), Metrics.init(nil))

  checks = [
    {statuses == [201, 201, 201, 201, 201], "the five hooks answered #{inspect(statuses)}"},
    {committed_delta == 5, "two runs around five hooks counted #{committed_delta} committed"},
    {top_tenant_listed,
     "#{tenant} is not among the busiest: #{inspect(Enum.map(second.top_tenants, & &1.tenant))}"},
    {series_max == 120, "a series holds #{series_max} samples after 130 scrapes"},
    {counter_reset_rate == 0, "a counter that went down gave the rate #{counter_reset_rate}"},
    {unreadable_line_skipped,
     "the broken scrape gave the gauges #{inspect(broken_fields.gauges)}"},
    {map_size(many_state.tenants) == 5_000,
     "6 000 tenants left #{map_size(many_state.tenants)} followed"},
    {match?(%{last_error: %{reason: :metrics_too_large}}, oversize_fields),
     "a body over 32 MiB gave #{inspect(Map.keys(oversize_fields))}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       families: length(Metrics.families()),
       queue_pending: if(queue_pending, do: "present", else: "missing"),
       committed_delta: committed_delta,
       top_tenant_listed: top_tenant_listed,
       series_max: series_max,
       counter_reset_rate: counter_reset_rate,
       unreadable_line_skipped: unreadable_line_skipped,
       tenant_counters_max: map_size(many_state.tenants),
       oversize: oversize_fields.last_error.reason}

    {false, why} ->
      {:error, why}
  end
end
