defmodule AnkusaConsole.Fleet.Probe.MetricsTest do
  # The metrics probe against node a of the test fleet, and against stub nodes
  # serving scrapes a test writes.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Probe.Metrics

  defp service, do: Credential.service(token(:service))

  defp stub_ref(port), do: %{id: "stub", scheme: "http", host: "127.0.0.1", port: port}

  # A stub node whose `/metrics` serves the scrapes of `bodies` in turn, the
  # last one from then on.
  defp scrapes(bodies) do
    {:ok, agent} = Agent.start_link(fn -> bodies end)

    %{port: port} =
      stub_node(fn %{request_path: "/metrics"} ->
        body =
          Agent.get_and_update(agent, fn
            [last] -> {last, [last]}
            [next | rest] -> {next, rest}
          end)

        {200, [{"content-type", "text/plain; version=0.0.4"}], body}
      end)

    stub_ref(port)
  end

  defp stub(status, body) do
    %{port: port} = stub_node(fn %{request_path: "/metrics"} -> {status, body} end)
    stub_ref(port)
  end

  # `count` runs from the probe's first state; the last run's fields and state.
  defp runs(node, count) do
    Enum.reduce(1..count, {nil, Metrics.init(node)}, fn _n, {_fields, state} ->
      {:ok, fields, state} = Metrics.run(node, service(), state)
      {fields, state}
    end)
  end

  defp counters(committed, opts) do
    """
    ankusa_ingest_requests_total{instance="default",tenant_id="acme",outcome="committed"} #{committed}
    ankusa_ingest_requests_total{instance="default",tenant_id="acme",outcome="duplicate"} 100
    ankusa_ingest_requests_total{instance="default",tenant_id="acme",outcome="rate_limited"} #{opts[:limited] || 0}
    ankusa_ingest_refused_total{instance="default",reason="unknown_source"} #{opts[:refused] || 0}
    ankusa_dispatch_deliveries_total{instance="default",tenant_id="acme",result="ok",sink="log"} #{opts[:ok] || 0}
    ankusa_dispatch_deliveries_total{instance="default",tenant_id="acme",result="retry",sink="http"} #{opts[:failed] || 0}
    ankusa_dispatch_dead_lettered_total{instance="default",tenant_id="acme",sink="http"} #{opts[:dead] || 0}
    ankusa_queue_pending{instance="default"} #{opts[:pending] || 0}
    ankusa_dlq_rows{instance="default"} 2
    """
  end

  test "node a: its gauges and series, and no rate from a first scrape" do
    a = Enum.find(AnkusaConsole.Config.get().nodes, &(&1.label == "a"))

    # A node exports its gauges from its first sample, up to 15 s after boot.
    {fields, state} =
      eventually(
        fn ->
          {:ok, fields, state} = Metrics.run(a, service(), Metrics.init(a))
          is_map_key(fields.gauges, :queue_pending) && {fields, state}
        end,
        20_000
      )

    assert Enum.sort(Map.keys(fields)) == [:gauges, :series, :top_tenants]
    assert is_number(fields.gauges.queue_pending)
    assert is_number(fields.gauges.vm_memory_bytes)
    assert fields.series.queue_pending == [fields.gauges.queue_pending]
    assert is_integer(state.at_ms)
  end

  test "rates from two scrapes; a counter that went down is 0" do
    node =
      scrapes([
        counters(10, limited: 1, refused: 2, ok: 5, failed: 1, dead: 0, pending: 7),
        counters(20, limited: 4, refused: 3, ok: 9, failed: 3, dead: 2, pending: 8),
        counters(3, limited: 4, refused: 3, ok: 9, failed: 3, dead: 2, pending: 9)
      ])

    {first, state} = runs(node, 1)
    refute Map.has_key?(first, :rates)
    assert first.gauges == %{queue_pending: 7, dlq_rows: 2}

    {:ok, second, state2} = Metrics.run(node, service(), state)
    # As the probe divides: a millisecond at least.
    seconds = max(state2.at_ms - state.at_ms, 1) / 1_000
    per = fn delta -> delta / seconds end

    assert_in_delta second.rates.ingest_committed, per.(10), 0.001
    assert_in_delta second.rates.ingest_refused, per.(4), 0.001
    assert_in_delta second.rates.delivered_ok, per.(4), 0.001
    assert_in_delta second.rates.delivered_failed, per.(2), 0.001
    assert_in_delta second.rates.dead_lettered, per.(2), 0.001
    assert second.series.queue_pending == [7, 8]
    assert length(second.series.ingest_committed) == 1
    refute Map.has_key?(second.series, :dead_lettered)

    {:ok, third, _state} = Metrics.run(node, service(), state2)
    assert third.rates.ingest_committed == 0.0
    assert third.rates.ingest_refused == 0.0
  end

  test "a series never holds more than 120 samples" do
    {fields, state} = runs(scrapes([counters(1, pending: 1)]), 125)

    assert length(fields.series.queue_pending) == 120
    assert length(fields.series.ingest_committed) == 120
    assert state.series == fields.series
  end

  test "the busiest tenants: the first of each measure, never other, at most 20" do
    pending = for n <- 1..30, do: ~s(ankusa_tenant_pending{tenant="p#{n}"} #{n}\n)
    inflight = for n <- 1..30, do: ~s(ankusa_dispatch_tenant_inflight{tenant="i#{n}"} #{n}\n)

    body =
      IO.iodata_to_binary([
        pending,
        inflight,
        ~s(ankusa_tenant_pending{tenant="other"} 1000\n),
        ~s(ankusa_tenant_pending{tenant="idle"} 0\n)
      ])

    ingest = fn n ->
      ~s(ankusa_ingest_requests_total{tenant_id="fast",outcome="committed"} #{n}\n)
    end

    node = scrapes([body <> ingest.(0), body <> ingest.(500)])

    {fields, _state} = runs(node, 2)
    names = Enum.map(fields.top_tenants, & &1.tenant)

    assert length(names) == 20
    assert "p30" in names and "i30" in names and "fast" in names
    refute "other" in names or "idle" in names
    assert hd(fields.top_tenants) == %{tenant: "p30", pending: 30, inflight: 0, ingest_rate: 0.0}

    assert %{inflight: 30, pending: 0} = Enum.find(fields.top_tenants, &(&1.tenant == "i30"))
    assert Enum.find(fields.top_tenants, &(&1.tenant == "fast")).ingest_rate > 0
  end

  test "no tenant label, as under metrics.detail none, lists no tenant" do
    body = ~s(ankusa_ingest_requests_total{instance="default",outcome="committed"} 5\n)
    {fields, state} = runs(scrapes([body]), 2)

    assert fields.top_tenants == []
    assert state.tenants == %{}
  end

  test "at most 5 000 tenants are followed; the rest are summed as other" do
    line = fn n ->
      ~s(ankusa_ingest_requests_total{tenant_id="t#{n}",outcome="committed"} #{n}\n)
    end

    body = IO.iodata_to_binary(for n <- 1..6_000, do: line.(n))

    {_fields, state} = runs(scrapes([body]), 1)
    assert map_size(state.tenants) == 5_000
    assert state.tenants["t6000"] == 6_000
    refute Map.has_key?(state.tenants, "t1")
    assert state.tenants["other"] == Enum.sum(1..1_001)

    # The tenants already followed stay, whatever a new one's total.
    body = (body <> line.(1_000_000)) |> String.replace(~s("t1000000"), ~s("new"))
    {:ok, _fields, state} = Metrics.run(scrapes([body]), service(), state)
    assert map_size(state.tenants) == 5_000
    refute Map.has_key?(state.tenants, "new")
    assert state.tenants["t6000"] == 6_000
  end

  test "a body over 32 MiB is not read, and changes no field" do
    node = stub(200, :binary.copy("#", 32 * 1024 * 1024 + 1))

    assert {:ok, fields, state} = Metrics.run(node, service(), Metrics.init(node))
    assert %{last_error: %Error{kind: :unexpected, reason: :metrics_too_large} = error} = fields
    assert Map.keys(fields) == [:last_error]
    assert Error.message(error) =~ "over 32 MiB"
    assert state.counters == nil
  end

  test "a 403 empties the fields; another failure keeps them; 401 and no answer" do
    node = stub(403, %{error: "forbidden", scope: "metrics:read"})

    assert {:ok, fields, state} =
             Metrics.run(node, service(), %{Metrics.init(node) | tenants: %{"a" => 1}})

    assert %{
             gauges: %{},
             rates: %{},
             series: %{},
             top_tenants: [],
             last_error: %Error{kind: :forbidden}
           } = fields

    assert state.tenants == %{}

    assert {:ok, fields, _state} =
             Metrics.run(stub(500, %{error: "boom"}), service(), Metrics.init(nil))

    assert Map.keys(fields) == [:last_error]

    assert {:ok, %{last_error: %Error{kind: :unexpected, status: 204}}, _state} =
             Metrics.run(stub(204, nil), service(), Metrics.init(nil))

    assert {:unauthorized, %{}, _state} =
             Metrics.run(stub(401, %{error: "unauthenticated"}), service(), Metrics.init(nil))

    %{port: port} = stub_node(:silent)

    assert {:unanswered, %Error{kind: :unreachable}, _state} =
             Metrics.run(stub_ref(port), service(), Metrics.init(nil))
  end

  test "every 15 s, and 60 s after a scrape that took over 2 s" do
    assert Metrics.interval_ms(Metrics.init(nil)) == 15_000
    assert Metrics.timeout_ms(Metrics.init(nil)) == 5_000

    %{port: port} =
      stub_node(fn %{request_path: "/metrics"} ->
        Process.sleep(2_100)
        {200, "ankusa_queue_pending 1\n"}
      end)

    {:ok, _fields, slow} = Metrics.run(stub_ref(port), service(), Metrics.init(nil))
    assert Metrics.interval_ms(slow) == 60_000

    {:ok, _fields, quick} = Metrics.run(stub(200, "ankusa_queue_pending 1\n"), service(), slow)
    assert Metrics.interval_ms(quick) == 15_000
  end

  test "30 families" do
    assert length(Metrics.families()) == 30
    assert length(Enum.uniq(Metrics.families())) == 30
  end
end
