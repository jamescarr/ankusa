defmodule Ankusa.MetricsTest do
  @moduledoc """
  The built-in Prometheus mapping, proved end to end: a real instance emits real
  telemetry, and the scrape shows it. `Ankusa.Metrics` is only meaningful as a
  whole — a definition that compiles but drops every event (a tag missing from
  the metadata, a `:keep` that never matches) is indistinguishable from a
  working one until someone looks at a scrape.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.SourceStore.Static

  defp start_instance(extra \\ []) do
    config =
      test_config(
        Keyword.merge(
          [
            roles: [:edge],
            admin: %{enabled: true, port: 0},
            source_store:
              {Static,
               sources: %{
                 "demo" => [
                   verifier: {Ankusa.Verifier.None, []},
                   sinks: [{Ankusa.Sink.Log, []}]
                 ],
                 "strict" => [
                   verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
                   on_verify_failure: :quarantine
                 ]
               }}
          ],
          extra
        )
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    config
  end

  test "a scrape reports a committed ingest by tenant, with bounded labels" do
    config = start_instance()

    assert {:ok, _env} =
             Ankusa.Edge.Ingest.ingest(config.instance, request("demo", ~s({"id":"evt_1"})))

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ "ankusa_ingest_requests_total{"
    assert scrape =~ ~s(outcome="committed")
    assert scrape =~ ~s(tenant_id="default")
    assert scrape =~ ~s(instance="#{config.instance}")
    # `metrics.detail` defaults to `:tenant`: a source is not a label.
    refute scrape =~ "source_id="
  end

  test "histogram samples are folded into buckets without anyone scraping, and none is lost" do
    config = start_instance(admin: %{enabled: true, port: 0, gauge_interval_ms: 50})
    inst = config.instance
    samples = :"#{Ankusa.Metrics.reporter_name(inst)}_dist"

    for n <- 1..5 do
      assert {:ok, _env} =
               Ankusa.Edge.Ingest.ingest(inst, request("demo", ~s({"id":"evt_#{n}"})))
    end

    assert eventually(fn -> :ets.info(samples, :size) == 0 end)

    count =
      inst
      |> Ankusa.Metrics.scrape()
      |> String.split("\n")
      |> Enum.filter(&String.starts_with?(&1, "ankusa_ingest_duration_seconds_count"))
      |> Enum.map(fn line ->
        line |> String.split(" ") |> List.last() |> Float.parse() |> elem(0)
      end)
      |> Enum.sum()

    assert count == 5
  end

  defp eventually(fun, tries \\ 40) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(50) && eventually(fun, tries - 1)
    end
  end

  defmodule ExtraMetrics do
    @moduledoc false
    import Telemetry.Metrics

    def metrics(instance) do
      [
        counter(
          "ankusa.extra_test.events.total",
          Ankusa.Metrics.scope(instance,
            event_name: [:ankusa, :extra_test],
            tags: [:instance, :kind]
          )
        )
      ]
    end
  end

  describe "metrics.extra" do
    test "a module's definitions join the scrape, scoped to the instance" do
      config = start_instance(metrics: %{extra: [ExtraMetrics]})

      :telemetry.execute([:ankusa, :extra_test], %{}, %{instance: config.instance, kind: :a})
      :telemetry.execute([:ankusa, :extra_test], %{}, %{instance: :someone_else, kind: :a})

      scrape = Ankusa.Metrics.scrape(config.instance)

      assert scrape =~
               ~s(ankusa_extra_test_events_total{instance="#{config.instance}",kind="a"} 1)

      refute scrape =~ ~s(instance="someone_else")
    end

    test "a module without metrics/1 is refused" do
      for extra <- [[Enum], [:no_such_module], ExtraMetrics] do
        assert_raise ArgumentError,
                     ~r/metrics.extra must be a list of modules that export metrics\/1/,
                     fn ->
                       Ankusa.Config.new(metrics: %{extra: extra})
                     end
      end
    end
  end

  test "unknown sources never mint a source_id series" do
    config = start_instance()
    ids = for _ <- 1..50, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    for id <- ids do
      assert route_through_edge(config, request(id, "{}")).status == 404
    end

    scrape = Ankusa.Metrics.scrape(config.instance)

    for id <- ids, do: refute(scrape =~ id)

    assert [refused] =
             scrape
             |> String.split("\n")
             |> Enum.filter(&String.starts_with?(&1, "ankusa_ingest_refused_total{"))

    assert refused =~ ~s(instance="#{config.instance}")
    assert refused =~ ~s(reason="unknown_source")
    assert String.ends_with?(refused, "} 50")
    refute scrape =~ ~s(outcome="unknown_source")
  end

  test "an oversize body is a refusal, not a request" do
    config = start_instance(max_body_bytes: 16)

    assert route_through_edge(config, request("demo", String.duplicate("x", 100))).status == 413

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ ~r/^ankusa_ingest_refused_total\{[^}]*reason="payload_too_large"[^}]*\} 1$/m
    refute scrape =~ ~s(source_id="demo")
  end

  test "a header no sink can carry is a refusal" do
    config = start_instance()

    conn = route_through_edge(config, request("demo", "x", [{"x-note", "caf\xC3\xA9"}]))
    assert conn.status == 400

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ ~r/^ankusa_ingest_refused_total\{[^}]*reason="invalid_header"[^}]*\} 1$/m
  end

  test "only failed verifications count as verify failures" do
    config = start_instance()

    assert {:quarantined, _reason} =
             Ankusa.Edge.Ingest.ingest(config.instance, request("strict", ~s({"id":"q1"})))

    assert {:ok, _env} =
             Ankusa.Edge.Ingest.ingest(config.instance, request("demo", ~s({"id":"evt_ok"})))

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ "ankusa_verify_failures_total{"
    assert scrape =~ ~s(provider="Ankusa.Verifier.Hmac")
    assert scrape =~ ~s(scheme="stripe")
    # ...and the successful verification above left no series at all: only
    # `status: :failed` events are kept.
    refute scrape =~ ~s(provider="Ankusa.Verifier.None")
  end

  test "event_type: a hook with none counts on ankusa_ingest_event_type_missing_total, by source" do
    config =
      start_instance(
        source_store:
          {Static,
           sources: %{
             "named" => [
               verifier: {Ankusa.Verifier.None, []},
               event_type: :github,
               sinks: [{Ankusa.Sink.Log, []}]
             ],
             "plain" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{Ankusa.Sink.Log, []}]]
           }},
        metrics: %{detail: :source}
      )

    inst = config.instance
    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("named", "{}"))
    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("plain", "{}"))

    assert {:ok, _} =
             Ankusa.Edge.Ingest.ingest(inst, request("named", "{}", [{"x-github-event", "push"}]))

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~
             ~r/^ankusa_ingest_event_type_missing_total\{[^}]*source_id="named"[^}]*\} 1(\.0)?$/m

    # One miss only: the hook that carried an event type, and the source that
    # reads none, leave no series.
    refute scrape =~ ~r/^ankusa_ingest_event_type_missing_total\{[^}]*source_id="plain"/m
  end

  test "filter: a dropped sink counts ankusa_dispatch_filtered_total, a filtered hook is an ingest outcome" do
    config =
      start_instance(
        source_store:
          {Static,
           sources: %{
             "routed" => [
               verifier: {Ankusa.Verifier.None, []},
               event_type: %{json: "type"},
               sinks: [
                 {Ankusa.Sink.Log, filter: %{event_type: "invoice.paid"}},
                 {Ankusa.Sink.Http,
                  url: "https://x.test/", allow_unsigned: true, filter: %{event_type: "never"}}
               ]
             ]
           }},
        metrics: %{detail: :source}
      )

    inst = config.instance

    assert {:ok, _} =
             Ankusa.Edge.Ingest.ingest(inst, request("routed", ~s({"type":"invoice.paid"})))

    assert {:filtered, _} = Ankusa.Edge.Ingest.ingest(inst, request("routed", ~s({"type":"x"})))
    assert {:filtered, _} = Ankusa.Edge.Ingest.ingest(inst, request("routed", ~s({"type":"y"})))

    scrape = Ankusa.Metrics.scrape(inst)

    # The Http sink was dropped by all three hooks, the Log sink by the two that did not match.
    assert scrape =~
             ~r/^ankusa_dispatch_filtered_total\{[^}]*sink="Ankusa.Sink.Http"[^}]*source_id="routed"[^}]*\} 3(\.0)?$/m or
             scrape =~
               ~r/^ankusa_dispatch_filtered_total\{[^}]*source_id="routed"[^}]*sink="Ankusa.Sink.Http"[^}]*\} 3(\.0)?$/m

    assert scrape =~
             ~r/^ankusa_dispatch_filtered_total\{[^}]*sink="Ankusa.Sink.Log"[^}]*\} 2(\.0)?$/m

    assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="filtered"[^}]*\} 2(\.0)?$/m
    assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="committed"[^}]*\} 1(\.0)?$/m
  end

  test "filter: an unjudgeable json filter counts ankusa_dispatch_filter_unevaluable_total" do
    config =
      start_instance(
        source_store:
          {Static,
           sources: %{
             "jsonf" => [
               verifier: {Ankusa.Verifier.None, []},
               sinks: [{Ankusa.Sink.Log, filter: %{"json.type" => "a"}}]
             ]
           }}
      )

    inst = config.instance
    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("jsonf", "not json"))
    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("jsonf", ~s({"type":"a"})))

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~
             ~r/^ankusa_dispatch_filter_unevaluable_total\{[^}]*sink="Ankusa.Sink.Log"[^}]*\} 1(\.0)?$/m

    refute scrape =~ "ankusa_dispatch_filtered_total{"
  end

  test "a SHA-1 source counts every verification, ok or failed, and nothing else does" do
    scheme = %Ankusa.Verifier.Hmac.Scheme{signature_header: "x-sig", hash: :sha1}

    config =
      start_instance(
        source_store:
          {Static,
           sources: %{
             "legacy" => [
               verifier: {Ankusa.Verifier.Hmac, scheme: scheme, secret: "k"},
               on_verify_failure: :accept_flag,
               sinks: [{Ankusa.Sink.Log, []}]
             ],
             "modern" => [
               verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
               on_verify_failure: :accept_flag,
               sinks: [{Ankusa.Sink.Log, []}]
             ]
           }},
        metrics: %{detail: :source}
      )

    good = Base.encode16(:crypto.mac(:hmac, :sha, "k", "{}"), case: :lower)

    assert {:ok, _} =
             Ankusa.Edge.Ingest.ingest(
               config.instance,
               request("legacy", "{}", [{"x-sig", good}])
             )

    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(config.instance, request("legacy", "{}"))
    assert {:ok, _} = Ankusa.Edge.Ingest.ingest(config.instance, request("modern", "{}"))

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~
             ~r/^ankusa_verifier_weak_hash_total\{(?=[^}]*scheme="custom")(?=[^}]*source_id="legacy")[^}]*\} 2$/m

    refute scrape =~ ~r/^ankusa_verifier_weak_hash_total\{[^}]*source_id="modern"/m
  end

  test "a denied hook is counted once, with its tenant, and tagged rate_limited" do
    config = start_instance(rate_limits: %{tenants: %{"acme" => %{rate: 0.001, burst: 1}}})

    req = Map.put(request("demo", "x"), :tenant_id, "acme")

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(config.instance, req)
    assert {:error, {:rate_limited, _}} = Ankusa.Edge.Ingest.ingest(config.instance, req)

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ "ankusa_rate_limit_rejected_total{"
    assert scrape =~ ~s(tenant_id="acme")
    assert scrape =~ ~s(outcome="rate_limited")
  end

  test "quota: a refused hook is counted once, with its tenant and action, and tagged quota_exceeded" do
    config =
      start_instance(
        rate_limits: %{
          tenants: %{"acme" => %{rate: 1_000, burst: 1_000, quota: %{period: :day, hooks: 1}}}
        }
      )

    req = Map.put(request("demo", "x"), :tenant_id, "acme")

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(config.instance, req)
    assert {:error, {:quota_exceeded, _}} = Ankusa.Edge.Ingest.ingest(config.instance, req)

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert [line] = series(scrape, "ankusa_quota_exceeded_total")
    assert label(line, "tenant_id") == "acme"
    assert label(line, "action") == "rejected"
    assert line =~ ~r/ 1(\.0)?$/
    assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="quota_exceeded"[^}]*\} 1$/m
  end

  test "quota: a held hook is counted as quarantined, by the quota and by the ingest outcome" do
    quota = %{period: :day, hooks: 1, on_exceed: :quarantine}

    config =
      start_instance(
        rate_limits: %{tenants: %{"acme" => %{rate: 1_000, burst: 1_000, quota: quota}}}
      )

    req = Map.put(request("demo", "x"), :tenant_id, "acme")

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(config.instance, req)
    assert {:quarantined, :quota_exceeded} = Ankusa.Edge.Ingest.ingest(config.instance, req)

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert [line] = series(scrape, "ankusa_quota_exceeded_total")
    assert label(line, "tenant_id") == "acme"
    assert label(line, "action") == "quarantined"
    assert line =~ ~r/ 1(\.0)?$/
    assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="quarantined"[^}]*\} 1$/m
  end

  test "suspension: a refused hook is tagged tenant_suspended, and the gauge counts suspended tenants" do
    config = start_instance()
    inst = config.instance
    req = Map.put(request("demo", "x"), :tenant_id, "acme")

    gauge = fn ->
      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)
      [_, value] = Regex.run(~r/^ankusa_tenants_suspended\{instance="#{inst}"\} (\S+)$/m, scrape)
      value |> Float.parse() |> elem(0)
    end

    assert gauge.() == 0.0
    assert {:ok, _} = Ankusa.Tenant.Suspension.put(inst, "acme", %{"mode" => "reject"})
    assert gauge.() == 1.0

    assert {:error, :tenant_suspended} = Ankusa.Edge.Ingest.ingest(inst, req)
    assert {:error, :tenant_suspended} = Ankusa.Edge.Ingest.ingest(inst, req)

    scrape = Ankusa.Metrics.scrape(inst)
    assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="tenant_suspended"[^}]*\} 2$/m

    assert :ok = Ankusa.Tenant.Suspension.delete(inst, "acme")
    assert gauge.() == 0.0
  end

  test "duration histograms are exported in seconds, not native units" do
    config = start_instance()

    assert {:ok, _env} =
             Ankusa.Edge.Ingest.ingest(config.instance, request("demo", ~s({"id":"evt_2"})))

    scrape = Ankusa.Metrics.scrape(config.instance)

    assert scrape =~ "ankusa_ingest_duration_seconds_bucket{"

    [_, sum] = Regex.run(~r/ankusa_ingest_duration_seconds_sum\{[^}]*\} ([\d.e-]+)/, scrape)
    seconds = String.to_float(sum)

    # A local commit is milliseconds; native (nanosecond) units would be ~1e6.
    assert seconds < 60
    assert seconds >= 0
  end

  test "two instances in one VM each scrape only their own series" do
    a = start_instance()
    b = start_instance()

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(a.instance, request("demo", ~s({"id":"a1"})))
    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(b.instance, request("demo", ~s({"id":"b1"})))

    scrape_a = Ankusa.Metrics.scrape(a.instance)

    assert scrape_a =~ ~s(instance="#{a.instance}")
    refute scrape_a =~ ~s(instance="#{b.instance}")
    assert Ankusa.Metrics.scrape(b.instance) =~ ~s(instance="#{b.instance}")
  end

  defmodule OkSink do
    @behaviour Ankusa.Sink
    @impl true
    def deliver(_env, _ctx, _opts), do: :ok
  end

  test "a failed backup verify is counted per target, a clean one is not" do
    config = start_instance()
    inst = config.instance

    verify = fn target, result ->
      Ankusa.Telemetry.emit([:backup, :verify], %{duration: 1, files: 3, bytes: 9}, %{
        instance: inst,
        target: target,
        result: result,
        reason: nil
      })
    end

    verify.(:primary, :ok)
    verify.(:primary, :none)
    verify.(:secondary, :error)
    verify.(:secondary, :error)

    scrape = Ankusa.Metrics.scrape(inst)
    assert scrape =~ ~r/ankusa_backup_verify_failed_total\{[^}]*target="secondary"[^}]*\} 2/
    refute scrape =~ ~r/ankusa_backup_verify_failed_total\{[^}]*target="primary"/
  end

  test "dropped forwarded headers are counted per reason, never per source" do
    inst = start_instance().instance

    for {reason, count} <- [bytes: 2, bytes: 1, count: 4] do
      Ankusa.Telemetry.emit([:sink, :headers_dropped], %{count: count}, %{
        instance: inst,
        source_id: "demo",
        tenant_id: "default",
        reason: reason
      })
    end

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~
             ~r/^ankusa_sink_headers_dropped_total\{[^}]*reason="bytes"[^}]*\} 3$/m

    assert scrape =~
             ~r/^ankusa_sink_headers_dropped_total\{[^}]*reason="count"[^}]*\} 4$/m

    refute scrape =~ ~r/^ankusa_sink_headers_dropped_total\{[^}]*source_id=/m
  end

  test "the store's failure series follow its write failures and reopens" do
    config = start_instance()
    inst = config.instance
    store = Ankusa.via(inst, :store)

    # Booted: the outage gauge is there to alert on, at 0.
    assert gauge(Ankusa.Metrics.scrape(inst), "ankusa_store_unavailable_seconds", inst) == 0.0

    # A failed write is counted by class, and the reopen it asks for is timed.
    Ankusa.Store.report_write_failure(inst, ~c"IO error: No space left on device: While append")

    scrape =
      scrape_until(inst, ~r/^ankusa_store_wal_replay_seconds_count\{instance="#{inst}"\} 1$/m)

    assert scrape =~
             ~r/^ankusa_store_write_failures_total\{class="no_space",instance="#{inst}"\} 1$/m

    assert scrape =~ ~r/^ankusa_store_reopen_total\{instance="#{inst}",result="ok"\} 1$/m
    assert gauge(scrape, "ankusa_store_unavailable_seconds", inst) == 0.0

    # A reopen that fails is counted, adds nothing to the replay histogram, and
    # the one that works again resets the gauge.
    pid = GenServer.whereis(store)
    good = :sys.get_state(pid).path
    blocker = Path.join(config.data_dir, "blocker")
    File.write!(blocker, "a file where a directory has to be")
    :sys.replace_state(pid, fn state -> %{state | path: Path.join(blocker, "store")} end)
    assert {:error, _reason} = Ankusa.Store.reopen(inst)

    scrape = Ankusa.Metrics.scrape(inst)
    assert scrape =~ ~r/^ankusa_store_reopen_total\{instance="#{inst}",result="error"\} 1$/m
    assert scrape =~ ~r/^ankusa_store_wal_replay_seconds_count\{instance="#{inst}"\} 1$/m
    assert gauge(scrape, "ankusa_store_unavailable_seconds", inst) >= 0.0

    :sys.replace_state(pid, fn state -> %{state | path: good} end)
    assert :ok = Ankusa.Store.reopen(inst)

    scrape = Ankusa.Metrics.scrape(inst)
    assert scrape =~ ~r/^ankusa_store_reopen_total\{instance="#{inst}",result="ok"\} 2$/m
    assert scrape =~ ~r/^ankusa_store_wal_replay_seconds_count\{instance="#{inst}"\} 2$/m
    assert gauge(scrape, "ankusa_store_unavailable_seconds", inst) == 0.0
  end

  # The scrape once `pattern` shows in it (a write failure's reopen runs in the
  # store process, after the report returns), or the last one after 2 s.
  defp scrape_until(inst, pattern, tries \\ 100) do
    scrape = Ankusa.Metrics.scrape(inst)

    if scrape =~ pattern or tries == 0 do
      scrape
    else
      Process.sleep(20)
      scrape_until(inst, pattern, tries - 1)
    end
  end

  test "deliveries are counted per sink under dispatch and in direct mode" do
    sources = %{"q" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{OkSink, []}]]}

    queued = start_instance(roles: [:edge, :dispatch], source_store: {Static, sources: sources})
    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(queued.instance, request("q", ~s({"id":"1"})))
    assert {:ok, _} = Ankusa.Dispatch.Pipeline.tick(queued.instance)

    direct = start_instance(wal: :none, source_store: {Static, sources: sources})
    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(direct.instance, request("q", ~s({"id":"2"})))

    for config <- [queued, direct] do
      assert Ankusa.Metrics.scrape(config.instance) =~
               ~r/^ankusa_dispatch_deliveries_total\{[^}]*result="ok"[^}]*sink="Ankusa.MetricsTest.OkSink"[^}]*\} 1$/m
    end
  end

  defmodule GateSink do
    @moduledoc "Holds each delivery until the test sends `:go` to the delivering process."
    @behaviour Ankusa.Sink

    @impl true
    def deliver(env, _ctx, opts) do
      send(Keyword.fetch!(opts, :pid), {:gated, self(), env.id})

      receive do
        :go -> :ok
      after
        5_000 -> {:error, :gate_timeout}
      end
    end
  end

  defmodule ErrorSink do
    @behaviour Ankusa.Sink
    @impl true
    def deliver(_env, _ctx, _opts), do: {:error, :boom}
  end

  def forward(event, measurements, meta, pid),
    do: send(pid, {:telemetry, event, measurements, meta})

  defp attach(events) do
    id = {__MODULE__, System.unique_integer([:positive])}
    :telemetry.attach_many(id, events, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  # The `_sum` sample of a histogram family, or nil without one.
  defp histogram_sum(scrape, name) do
    case Regex.run(~r/^#{name}_sum\{[^}]*\} (\S+)$/m, scrape) do
      [_, value] -> value |> Float.parse() |> elem(0)
      nil -> nil
    end
  end

  test "delivery latency histogram: a held delivery shows in _sum, the attempt series and the stop event" do
    sources = %{
      "g" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{GateSink, pid: self()}]]
    }

    config = start_instance(roles: [:edge, :dispatch], source_store: {Static, sources: sources})
    inst = config.instance
    attach([[:ankusa, :dispatch, :stop], [:ankusa, :dispatch, :attempt]])

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("g", ~s({"id":"1"})))
    assert_receive {:gated, pid, _id}, 5_000
    Process.sleep(250)
    send(pid, :go)

    scrape = scrape_until(inst, ~r/^ankusa_delivery_latency_seconds_count\{[^}]*\} 1(\.0)?$/m)

    assert scrape =~
             ~r/^ankusa_delivery_latency_seconds_count\{[^}]*result="ok"[^}]*sink="Ankusa.MetricsTest.GateSink"[^}]*\} 1(\.0)?$/m

    assert scrape =~ "ankusa_delivery_latency_seconds_bucket{"
    # The held 250 ms is in the sample, and nothing like a native-unit value is.
    assert histogram_sum(scrape, "ankusa_delivery_latency_seconds") >= 0.25
    assert histogram_sum(scrape, "ankusa_delivery_latency_seconds") < 30

    assert scrape =~
             ~r/^ankusa_dispatch_attempt_duration_seconds_count\{[^}]*result="ok"[^}]*\} 1(\.0)?$/m

    assert histogram_sum(scrape, "ankusa_dispatch_attempt_duration_seconds") >= 0.25

    assert_receive {:telemetry, [:ankusa, :dispatch, :attempt], %{attempt_ms: attempt_ms},
                    %{instance: ^inst, result: :ok, attempt: 1}}

    assert is_float(attempt_ms) and attempt_ms >= 250

    assert_receive {:telemetry, [:ankusa, :dispatch, :stop], measurements,
                    %{instance: ^inst, result: :ok, attempts: 1}}

    assert measurements.attempt_ms >= 250
    assert is_integer(measurements.since_received_ms) and measurements.since_received_ms >= 250
  end

  test "attempts are sampled by result, and a delivery that gave up is a latency sample too" do
    me = self()

    sources = %{
      "bad" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{ErrorSink, []}]],
      "hang" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{GateSink, pid: me}]]
    }

    config =
      start_instance(
        roles: [:edge, :dispatch],
        source_store: {Static, sources: sources},
        dispatch: %{
          attempt_timeout_ms: 100,
          retry: {Ankusa.RetryPolicy.Exponential, base_ms: 0, max_attempts: 1, jitter: false}
        }
      )

    inst = config.instance
    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("bad", ~s({"id":"1"})))
    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("hang", ~s({"id":"2"})))

    pattern = fn result ->
      ~r/^ankusa_dispatch_attempt_duration_seconds_count\{[^}]*result="#{result}"[^}]*\} 1(\.0)?$/m
    end

    scrape_until(inst, pattern.("error"))
    scrape = scrape_until(inst, pattern.("timeout"))

    assert scrape =~ pattern.("error")
    assert scrape =~ pattern.("timeout")

    # Both gave up after their one attempt: dead-lettered, and sampled as such.
    scrape = scrape_until(inst, ~r/ankusa_delivery_latency_seconds_count\{[^}]*result="dlq"/)

    assert scrape =~
             ~r/^ankusa_delivery_latency_seconds_count\{[^}]*result="dlq"[^}]*sink="Ankusa.MetricsTest.ErrorSink"[^}]*\} 1(\.0)?$/m

    assert scrape =~
             ~r/^ankusa_delivery_latency_seconds_count\{[^}]*result="dlq"[^}]*sink="Ankusa.MetricsTest.GateSink"[^}]*\} 1(\.0)?$/m
  end

  test "direct mode samples the same delivery and attempt series" do
    sources = %{"q" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{OkSink, []}]]}
    inst = start_instance(wal: :none, source_store: {Static, sources: sources}).instance
    attach([[:ankusa, :dispatch, :stop], [:ankusa, :dispatch, :attempt]])

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("q", ~s({"id":"1"})))

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~
             ~r/^ankusa_delivery_latency_seconds_count\{[^}]*result="ok"[^}]*\} 1(\.0)?$/m

    assert scrape =~
             ~r/^ankusa_dispatch_attempt_duration_seconds_count\{[^}]*result="ok"[^}]*\} 1(\.0)?$/m

    assert_receive {:telemetry, [:ankusa, :dispatch, :stop],
                    %{attempt_ms: _, since_received_ms: _}, %{instance: ^inst, result: :ok}}
  end

  test "compact, claim check and backup failures are counted by stage, op and run" do
    inst = start_instance().instance

    for stage <- [:segment, :segment, :retention] do
      Ankusa.Telemetry.emit([:compact, :failure], %{}, %{instance: inst, stage: stage})
    end

    for op <- [:check_in, :check_in, :redeem] do
      Ankusa.Telemetry.emit([:claim_check, :failure], %{}, %{
        instance: inst,
        op: op,
        tenant_id: "acme",
        reason: {:unavailable, :timeout}
      })
    end

    for result <- [:ok, :error, :error] do
      Ankusa.Telemetry.emit([:backup, :stop], %{duration: 1, files: 0, bytes: 0}, %{
        instance: inst,
        result: result,
        reason: nil
      })
    end

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~ ~r/^ankusa_compact_failures_total\{[^}]*stage="segment"[^}]*\} 2$/m
    assert scrape =~ ~r/^ankusa_compact_failures_total\{[^}]*stage="retention"[^}]*\} 1$/m
    assert scrape =~ ~r/^ankusa_claim_check_failures_total\{[^}]*op="check_in"[^}]*\} 2$/m
    assert scrape =~ ~r/^ankusa_claim_check_failures_total\{[^}]*op="redeem"[^}]*\} 1$/m
    assert scrape =~ ~r/^ankusa_backup_failures_total\{instance="#{inst}"\} 2$/m

    # Neither an op nor a stage carries a tenant or a reason.
    for name <- ~w(ankusa_compact_failures_total ankusa_claim_check_failures_total),
        line <- series(scrape, name),
        key <- ~w(tenant_id reason) do
      assert label(line, key) == nil
    end
  end

  test "a subtree outage is counted per domain, and never carries its reason" do
    inst = start_instance().instance

    for domain <- [:dispatch, :dispatch, :edge] do
      Ankusa.Telemetry.emit([:instance, :subtree_down], %{delay_ms: 1_000}, %{
        instance: inst,
        domain: domain,
        reason: {:shutdown, {:failed_to_start_child, :worker, :eacces}}
      })
    end

    scrape = Ankusa.Metrics.scrape(inst)

    assert scrape =~
             ~r/^ankusa_instance_subtree_down_total\{[^}]*domain="dispatch"[^}]*\} 2$/m

    assert scrape =~ ~r/^ankusa_instance_subtree_down_total\{[^}]*domain="edge"[^}]*\} 1$/m

    for line <- series(scrape, "ankusa_instance_subtree_down_total") do
      assert label(line, "reason") == nil
    end
  end

  # What a metric definition puts on a scrape, and how a rule or a panel may
  # name it: a histogram is the family's name and three series.
  defp exposed_names(%Telemetry.Metrics.Distribution{name: name}) do
    base = Enum.join(name, "_")
    [base, base <> "_bucket", base <> "_sum", base <> "_count"]
  end

  defp exposed_names(%{name: name}), do: [Enum.join(name, "_")]

  test "the alert rules, their unit tests and the dashboard name only series /metrics can serve" do
    inst = start_instance().instance

    defined =
      inst
      |> Ankusa.Metrics.metrics()
      |> Enum.flat_map(&exposed_names/1)
      |> MapSet.new()

    monitoring = Path.expand("../../../../deploy/monitoring", __DIR__)
    files = ["prometheus-rules.yaml", "prometheus-rules.test.yaml", "grafana/ankusa.json"]

    for file <- files do
      used =
        monitoring
        |> Path.join(file)
        |> File.read!()
        |> then(&Regex.scan(~r/\bankusa_[a-z0-9_]+/, &1))
        |> List.flatten()
        |> Enum.uniq()

      assert used != [], "#{file} names no ankusa_ series"

      for name <- used do
        assert MapSet.member?(defined, name),
               "#{file} uses #{name}, which Ankusa.Metrics does not define"
      end
    end
  end

  test "slo series present: every metric the SLO table names is on /metrics" do
    sources = %{"q" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{OkSink, []}]]}
    config = start_instance(roles: [:edge, :dispatch], source_store: {Static, sources: sources})
    inst = config.instance

    assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("q", ~s({"id":"1"})))
    assert {:ok, _} = Ankusa.Dispatch.Pipeline.tick(inst)
    :ok = Ankusa.Metrics.Gauges.measure(inst)

    doc = Path.expand("../../../../docs/architecture.md", __DIR__)
    [_, section] = doc |> File.read!() |> String.split("### SLIs and SLOs", parts: 2)

    names =
      section
      |> String.split("\n")
      |> Enum.filter(&String.starts_with?(&1, "| "))
      |> Enum.map(fn row -> row |> String.split("|", trim: true) |> List.last() end)
      |> Enum.flat_map(&Regex.scan(~r/`(ankusa_[a-z_]+)`/, &1, capture: :all_but_first))
      |> List.flatten()

    # The table is the contract: these rows must still be in it.
    for name <-
          ~w(ankusa_ingest_duration_seconds ankusa_delivery_latency_seconds
             ankusa_queue_oldest_due_age_seconds) do
      assert name in names, "#{name} is missing from the SLO table"
    end

    scrape = Ankusa.Metrics.scrape(inst)

    for name <- names do
      assert scrape =~ ~r/^#{name}(_bucket|_sum|_count)?\{/m, "#{name} is not on /metrics"
    end
  end

  describe "gauges" do
    defp gauge(scrape, name, instance) do
      case Regex.run(~r/^#{name}\{instance="#{instance}"\} (\S+)$/m, scrape) do
        [_, value] -> value |> Float.parse() |> elem(0)
        nil -> nil
      end
    end

    test "the store, queue and pen gauges report what is held" do
      config = start_instance()
      inst = config.instance

      for i <- 1..3 do
        assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("demo", ~s({"id":"g#{i}"})))
      end

      # A forged hook for a quarantining source goes to the pen.
      assert {:quarantined, _} = Ankusa.Edge.Ingest.ingest(inst, request("strict", "{}"))

      # One hook held for a tenant: the pen's policy class, counted apart.
      held = %Ankusa.Envelope{
        id: Ankusa.UUIDv7.generate(),
        source_id: "demo",
        tenant_id: "acme",
        received_at: System.system_time(:millisecond),
        method: "POST",
        path: "/",
        headers: [],
        body: "{}",
        size: 2
      }

      assert :ok =
               Ankusa.Edge.Hold.put(inst, held, :quota_exceeded, %{
                 max_hooks: 10,
                 max_bytes: 1_000_000
               })

      # One tenant past its quota: one counter row, one exceeded tenant, and one
      # warned tenant (its one hook was past 80 % of a cap of one).
      quota = %{period: :day, hooks: 1}
      assert {:ok, _} = Ankusa.Edge.Quota.charge(inst, "acme", quota, 2)
      assert {:exceeded, _} = Ankusa.Edge.Quota.charge(inst, "acme", quota, 2)

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      # No dispatch role here: the three hooks' rows are due and stay due.
      assert gauge(scrape, "ankusa_queue_pending", inst) == 3.0
      assert gauge(scrape, "ankusa_queue_scheduled", inst) == 0.0
      assert gauge(scrape, "ankusa_queue_inflight", inst) == 0.0
      assert gauge(scrape, "ankusa_queue_dead", inst) == 0.0
      assert gauge(scrape, "ankusa_queue_oldest_due_age_seconds", inst) >= 0.0
      assert gauge(scrape, "ankusa_store_hooks", inst) != nil
      assert gauge(scrape, "ankusa_store_disk_bytes", inst) != nil
      # RocksDB's memory outside the VM: the three hooks sit in a memtable, and the
      # block cache never holds more than its capacity.
      assert memtables = gauge(scrape, "ankusa_store_memtable_bytes", inst)
      assert memtables > 0.0
      assert cache = gauge(scrape, "ankusa_store_block_cache_bytes", inst)
      assert cache <= config.queue.rocksdb.block_cache_bytes
      assert gauge(scrape, "ankusa_quarantine_entries", inst) == 1.0
      assert gauge(scrape, "ankusa_quarantine_bytes", inst) > 0.0
      assert gauge(scrape, "ankusa_quarantine_pending", inst) == 0.0
      # The cap beside the count, so a dashboard and an alert can divide them.
      assert gauge(scrape, "ankusa_quarantine_max_bytes", inst) == 1_073_741_824.0
      # No release holds any entry claimed.
      assert gauge(scrape, "ankusa_quarantine_claims", inst) == 0.0
      # The held hook is the policy class's, beside its own ceiling.
      assert gauge(scrape, "ankusa_quarantine_held_hooks", inst) == 1.0
      assert gauge(scrape, "ankusa_quarantine_held_bytes", inst) > 0.0
      assert gauge(scrape, "ankusa_quarantine_held_tenants", inst) == 1.0
      assert gauge(scrape, "ankusa_quarantine_hold_total_bytes", inst) == 1_073_741_824.0
      assert gauge(scrape, "ankusa_http_pools", inst) == 0.0
      # `demo` and `strict` both declare no `dedupe`.
      assert gauge(scrape, "ankusa_sources_without_dedupe", inst) == 2.0
      assert gauge(scrape, "ankusa_quota_rows", inst) == 1.0
      assert gauge(scrape, "ankusa_quota_tenants_exceeded", inst) == 1.0
      assert gauge(scrape, "ankusa_quota_tenants_warning", inst) == 1.0
    end

    test "the VM memory gauge reports what the Erlang VM holds" do
      inst = start_instance().instance

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      assert bytes = gauge(scrape, "ankusa_vm_memory_bytes", inst)
      assert bytes > 0.0
      assert bytes <= :erlang.memory(:total) * 2
    end

    test "config errors are counted per sink, and carry no tenant or source label" do
      config = start_instance()
      inst = config.instance

      for _ <- 1..2 do
        :telemetry.execute([:ankusa, :dispatch, :config_error], %{}, %{
          instance: inst,
          sink: Ankusa.Sink.SQS,
          source_id: "acme.billing",
          tenant_id: "acme"
        })
      end

      scrape = Ankusa.Metrics.scrape(inst)

      assert scrape =~
               ~r/^ankusa_dispatch_config_errors_total\{[^}]*sink="Ankusa.Sink.SQS"[^}]*\} 2(\.0)?$/m

      refute scrape =~ ~r/ankusa_dispatch_config_errors_total\{[^}]*(tenant_id|source_id)/
    end

    test "the sink batch series: counters follow their events, gauges the batchers" do
      config = start_instance()
      inst = config.instance
      sqs = Ankusa.Sink.SQS
      pubsub = Ankusa.Sink.GooglePubSub

      :telemetry.execute(
        [:ankusa, :sink_batch, :flush],
        %{entries: 10, bytes: 4_000, requests: 1, bisections: 0, duration_ms: 3},
        %{instance: inst, sink: sqs}
      )

      :telemetry.execute(
        [:ankusa, :sink_batch, :flush],
        %{entries: 40, bytes: 4_000, requests: 7, bisections: 6, duration_ms: 90},
        %{instance: inst, sink: pubsub}
      )

      :telemetry.execute([:ankusa, :sink_batch, :refused], %{}, %{
        instance: inst,
        sink: sqs,
        reason: :tenant
      })

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      assert scrape =~
               ~r/^ankusa_sink_batch_entries_total\{[^}]*sink="Ankusa.Sink.SQS"[^}]*\} 10$/m

      assert scrape =~
               ~r/^ankusa_sink_batch_requests_total\{[^}]*sink="Ankusa.Sink.GooglePubSub"[^}]*\} 7$/m

      assert scrape =~
               ~r/^ankusa_sink_batch_bisections_total\{[^}]*sink="Ankusa.Sink.GooglePubSub"[^}]*\} 6$/m

      assert scrape =~
               ~r/^ankusa_sink_batch_refused_total\{[^}]*reason="tenant"[^}]*sink="Ankusa.Sink.SQS"[^}]*\} 1$/m

      # the labels are the sink and the refusal, never a tenant or a source
      for name <- ~w(entries requests bisections refused) do
        for line <- series(scrape, "ankusa_sink_batch_#{name}_total") do
          refute line =~ "tenant_id="
          refute line =~ "source_id="
        end
      end

      assert gauge(scrape, "ankusa_sink_batch_batchers", inst) == 0.0
      assert gauge(scrape, "ankusa_sink_batch_queued", inst) == 0.0
      assert gauge(scrape, "ankusa_sink_batch_queued_bytes", inst) == 0.0
    end

    test "the dedupe and audit-retention series follow their events" do
      config = start_instance()
      inst = config.instance

      :telemetry.execute([:ankusa, :audit, :retention], %{blocked_by_cursor: 7}, %{instance: inst})

      :telemetry.execute([:ankusa, :dedupe, :pruned], %{count: 5}, %{instance: inst})
      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      assert gauge(scrape, "ankusa_audit_retention_blocked_by_cursor", inst) == 7.0
      assert gauge(scrape, "ankusa_dedupe_keys", inst) == 0.0
      assert scrape =~ ~r/^ankusa_dedupe_pruned_total\{instance="#{inst}"\} 5(\.0)?$/m
    end

    test "the dlq, audit-size and pruned series follow the counters and events" do
      config = start_instance()
      inst = config.instance

      :telemetry.execute([:ankusa, :dlq, :evicted], %{count: 4, bytes: 40}, %{
        instance: inst,
        tenant_id: "acme",
        reason: "max_rows",
        ids: ["a"],
        seqs: [1]
      })

      :telemetry.execute([:ankusa, :dlq, :overflow], %{count: 3}, %{
        instance: inst,
        tenant_id: "acme",
        result: "failed"
      })

      :telemetry.execute([:ankusa, :quarantine, :pruned], %{count: 2, bytes: 9}, %{instance: inst})

      for _ <- 1..2,
          do:
            :telemetry.execute([:ankusa, :quota, :checkpoint_failed], %{rows: 5}, %{
              instance: inst
            })

      :telemetry.execute([:ankusa, :archive, :pruned], %{segments: 3, objects: 0, legacy: 1}, %{
        instance: inst
      })

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      assert gauge(scrape, "ankusa_dlq_rows", inst) == 0.0
      assert gauge(scrape, "ankusa_dlq_bytes", inst) == 0.0
      assert gauge(scrape, "ankusa_dlq_full", inst) == 0.0
      assert gauge(scrape, "ankusa_dlq_tenants_full", inst) == 0.0
      assert gauge(scrape, "ankusa_dlq_overflow_refused", inst) == 0.0
      assert scrape =~ ~r/^ankusa_dlq_overflow_total\{.*result="failed".*\} 3(\.0)?$/m
      assert gauge(scrape, "ankusa_audit_rows", inst) != nil
      assert gauge(scrape, "ankusa_audit_outbox_backlog", inst) == 0.0
      assert scrape =~ ~r/^ankusa_dlq_evicted_total\{.*reason="max_rows".*\} 4(\.0)?$/m
      assert scrape =~ ~r/^ankusa_quarantine_pruned_total\{instance="#{inst}"\} 2(\.0)?$/m
      assert scrape =~ ~r/^ankusa_quota_checkpoint_failures_total\{instance="#{inst}"\} 2(\.0)?$/m
      assert scrape =~ ~r/^ankusa_archive_catalogue_pruned_total\{instance="#{inst}"\} 3(\.0)?$/m
    end

    test "the claim lease gauge follows the counter, the sweep series its event" do
      config = start_instance()
      inst = config.instance

      :telemetry.execute(
        [:ankusa, :claim_check, :sweep],
        %{
          deleted: 1,
          scanned: 3,
          packs: 4,
          kept: 2,
          leases_pruned: 6,
          backlog: 9,
          partitions_left: 2,
          tenants_left: 4,
          duration: 1
        },
        %{instance: inst, deleted: true}
      )

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      assert gauge(scrape, "ankusa_claim_leases", inst) == 0.0
      assert gauge(scrape, "ankusa_claim_check_sweep_backlog", inst) == 9.0
      assert gauge(scrape, "ankusa_claim_check_sweep_partitions_left", inst) == 2.0
      assert gauge(scrape, "ankusa_claim_check_sweep_tenants_left", inst) == 4.0
      assert scrape =~ ~r/^ankusa_claim_check_pruned_total\{instance="#{inst}"\} 4(\.0)?$/m
      assert scrape =~ ~r/^ankusa_claim_check_leases_pruned_total\{instance="#{inst}"\} 6(\.0)?$/m
    end

    test "sweeps are counted by whether they deleted" do
      config = start_instance()
      inst = config.instance

      for deleted <- [true, false, false] do
        :telemetry.execute(
          [:ankusa, :claim_check, :sweep],
          %{
            deleted: 0,
            scanned: 0,
            packs: 0,
            kept: 0,
            leases_pruned: 0,
            backlog: 0,
            partitions_left: 0,
            tenants_left: 0,
            duration: 1
          },
          %{instance: inst, deleted: deleted}
        )
      end

      scrape = Ankusa.Metrics.scrape(inst)
      assert scrape =~ ~r/^ankusa_claim_sweeps_total\{[^}]*deleted="true"[^}]*\} 1(\.0)?$/m
      assert scrape =~ ~r/^ankusa_claim_sweeps_total\{[^}]*deleted="false"[^}]*\} 2(\.0)?$/m
    end

    test "archive metrics: failures count, and the oldest unarchived age is a gauge" do
      config = start_instance()
      inst = config.instance

      :telemetry.execute([:ankusa, :archive, :failure], %{}, %{instance: inst})
      :telemetry.execute([:ankusa, :archive, :failure], %{}, %{instance: inst})

      :telemetry.execute(
        [:ankusa, :archive, :state],
        %{oldest_unarchived_age_ms: 90_000},
        %{instance: inst}
      )

      scrape = Ankusa.Metrics.scrape(inst)
      assert scrape =~ ~r/^ankusa_archive_failures_total\{instance="#{inst}"\} 2(\.0)?$/m
      assert gauge(scrape, "ankusa_archive_oldest_unarchived_age_seconds", inst) == 90.0

      :telemetry.execute(
        [:ankusa, :archive, :state],
        %{oldest_unarchived_age_ms: 0},
        %{instance: inst}
      )

      assert gauge(
               Ankusa.Metrics.scrape(inst),
               "ankusa_archive_oldest_unarchived_age_seconds",
               inst
             ) ==
               0.0
    end

    test "a probe that fails emits nothing and the others still run" do
      config = start_instance()
      inst = config.instance
      # The pen's gauge reads its counters table; without it (the pen is
      # restarting) the probe fails.
      :ets.delete(:"ankusa_quarantine_counters_#{inst}")

      assert Ankusa.Metrics.Gauges.measure(inst) == :ok

      scrape = Ankusa.Metrics.scrape(inst)
      assert gauge(scrape, "ankusa_quarantine_entries", inst) == nil
      assert gauge(scrape, "ankusa_queue_pending", inst) == 0.0
    end

    test "dispatch reports its scheduler on every housekeeping tick" do
      config = start_instance(roles: [:edge, :dispatch])
      Process.sleep(1_200)

      scrape = Ankusa.Metrics.scrape(config.instance)
      assert gauge(scrape, "ankusa_dispatch_running", config.instance) == 0.0
      assert gauge(scrape, "ankusa_dispatch_breakers_open", config.instance) == 0.0
      assert gauge(scrape, "ankusa_dispatch_runnable", config.instance) == 0.0
    end

    # The families `Ankusa.Store` is asked to fold (`fold/6`) and to seek in
    # (`first/4`) while `Gauges.measure/1` runs. The trace must have seen reads,
    # so a broken trace cannot pass.
    defp gauge_scans(inst) do
      {_result, calls} = store_calls(fn -> Ankusa.Metrics.Gauges.measure(inst) end)
      assert calls != []
      %{folds: for({:fold, f} <- calls, do: f), seeks: for({:first, f} <- calls, do: f)}
    end

    defp tenant_gauge(scrape, tenant) do
      case Regex.run(~r/^ankusa_tenant_pending\{[^}]*tenant="#{tenant}"[^}]*\} (\S+)$/m, scrape) do
        [_, value] -> value |> Float.parse() |> elem(0)
        nil -> nil
      end
    end

    test "queue gauges read counters" do
      config = start_instance()
      inst = config.instance

      for i <- 1..3 do
        assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, request("demo", ~s({"id":"c#{i}"})))
      end

      scans = gauge_scans(inst)

      # Nothing folds a queue family: the gauges are counter reads and one seek
      # into the active index (plus the first due row it names).
      refute Enum.any?(
               scans.folds,
               &(&1 in [:due, :inflight, :dead, :dead_by_tenant, :archive_pending])
             )

      assert Enum.count(scans.seeks, &(&1 == :due)) <= 1

      scrape = Ankusa.Metrics.scrape(inst)
      assert gauge(scrape, "ankusa_queue_pending", inst) == 3.0
      assert gauge(scrape, "ankusa_queue_scheduled", inst) == 0.0
      assert gauge(scrape, "ankusa_tenants", inst) == 1.0
    end

    test "oldest due age comes from the active index" do
      config = start_instance()
      inst = config.instance
      now = System.system_time(:millisecond)

      :ok = Ankusa.Store.write(inst, due_index_ops(inst, 700, 0, now - 7_000, 10), sync: true)

      scans = gauge_scans(inst)

      refute Enum.any?(
               scans.folds,
               &(&1 in [:due, :inflight, :dead, :dead_by_tenant, :archive_pending])
             )

      assert :active in scans.seeks or :active in scans.folds

      scrape = Ankusa.Metrics.scrape(inst)
      age = gauge(scrape, "ankusa_queue_oldest_due_age_seconds", inst)
      assert age >= 7.0 and age < 30.0
    end

    test "top tenants by pending" do
      config = start_instance()
      inst = config.instance

      for {tenant, n} <- [{"acme", 3}, {"globex", 1}, {"initech", 2}], i <- 1..n do
        req = request("demo", ~s({"id":"#{tenant}#{i}"})) |> Map.put(:tenant_id, tenant)
        assert {:ok, _} = Ankusa.Edge.Ingest.ingest(inst, req)
      end

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)
      assert tenant_gauge(scrape, "acme") == 3.0
      assert tenant_gauge(scrape, "initech") == 2.0
      assert tenant_gauge(scrape, "globex") == 1.0

      # A tenant that leaves the list is reported once as 0, not left at its last value.
      assert {:ok, %{pending: 3}} = Ankusa.Queue.purge_tenant(inst, "acme", [:pending])
      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)
      assert tenant_gauge(scrape, "acme") == 0.0
      assert tenant_gauge(scrape, "initech") == 2.0
    end
  end

  describe "cardinality policy" do
    defp series(scrape, name) do
      scrape |> String.split("\n") |> Enum.filter(&String.starts_with?(&1, name <> "{"))
    end

    defp label(line, key) do
      case Regex.run(~r/[{,]#{key}="([^"]*)"/, line) do
        [_, value] -> value
        nil -> nil
      end
    end

    defp sample(line) do
      line |> String.split(" ") |> List.last() |> Float.parse() |> elem(0)
    end

    # Every series of a scrape, without its value and its instance label: what two
    # instances are compared on.
    defp series_set(scrape, instance) do
      scrape
      |> String.split("\n", trim: true)
      |> Enum.reject(&String.starts_with?(&1, "#"))
      |> Enum.map(fn line ->
        line
        |> String.replace(~s(instance="#{instance}"), "instance=\"-\"")
        |> String.replace(~r/ \S+$/, "")
      end)
      |> MapSet.new()
    end

    defp ingest_as(inst, tenant, n) do
      req = request("demo", ~s({"id":"#{tenant}-#{n}"})) |> Map.put(:tenant_id, tenant)
      assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, req)
    end

    @tag timeout: 180_000
    test "bounded series under 10k sources" do
      sources =
        for i <- 1..10_000, into: %{} do
          {"s#{i}",
           [
             verifier: {Ankusa.Verifier.None, []},
             sinks: [{Ankusa.Sink.Log, []}],
             tenant_id: "t#{i}"
           ]}
        end

      config = start_instance(source_store: {Static, sources: sources})
      inst = config.instance

      1..10_000
      |> Task.async_stream(
        fn i -> Ankusa.Edge.Ingest.ingest(inst, request("s#{i}", ~s({"id":"#{i}"}))) end,
        max_concurrency: 64,
        timeout: 120_000
      )
      |> Enum.each(fn {:ok, result} -> assert {:ok, _env} = result end)

      cap = config.metrics.max_series_per_metric
      assert cap == 5_000

      micros =
        for _ <- 1..3 do
          {us, scrape} = :timer.tc(fn -> Ankusa.Metrics.scrape(inst) end)
          {us, scrape}
        end

      {fastest, scrape} = Enum.min_by(micros, &elem(&1, 0))
      assert fastest < 100_000, "a scrape took #{fastest} µs"

      lines = series(scrape, "ankusa_ingest_requests_total")
      others = Enum.filter(lines, &(label(&1, "tenant_id") == "other"))

      assert length(lines) <= cap
      assert length(others) == 1
      # Folded, not dropped: every request is counted once.
      assert lines |> Enum.map(&sample/1) |> Enum.sum() == 10_000.0
      assert sample(hd(others)) == 10_000.0 - (length(lines) - 1)

      # By default no series carries a source, and the whole scrape stays small.
      refute scrape =~ "source_id="
      assert length(String.split(scrape, "\n")) <= 10_000
    end

    test "past the ceiling a source is folded into other, with detail: :source" do
      sources =
        for i <- 1..20, into: %{} do
          {"s#{i}", [verifier: {Ankusa.Verifier.None, []}, sinks: [{Ankusa.Sink.Log, []}]]}
        end

      config =
        start_instance(
          source_store: {Static, sources: sources},
          metrics: %{detail: :source, max_series_per_metric: 6}
        )

      for i <- 1..20 do
        assert {:ok, _env} =
                 Ankusa.Edge.Ingest.ingest(config.instance, request("s#{i}", ~s({"id":"#{i}"})))
      end

      lines = series(Ankusa.Metrics.scrape(config.instance), "ankusa_ingest_requests_total")
      named = Enum.reject(lines, &(label(&1, "source_id") == "other"))

      # Five admitted, the sixth slot is `other`'s.
      assert length(named) == 5
      assert length(lines) == 6
      assert Enum.all?(lines, &(label(&1, "tenant_id") in ["default", "other"]))
      assert lines |> Enum.map(&sample/1) |> Enum.sum() == 20.0

      other = Enum.find(lines, &(label(&1, "source_id") == "other"))
      assert label(other, "tenant_id") == "other"
      assert sample(other) == 15.0
    end

    test "detail: :source carries tenant and source, and its duration histogram too" do
      config = start_instance(metrics: %{detail: :source})
      inst = config.instance

      assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, request("demo", ~s({"id":"d1"})))
      scrape = Ankusa.Metrics.scrape(inst)

      assert scrape =~
               ~r/^ankusa_ingest_requests_total\{(?=[^}]*source_id="demo")(?=[^}]*tenant_id="default")[^}]*\} 1$/m

      assert scrape =~
               ~r/^ankusa_ingest_duration_seconds_bucket\{(?=[^}]*source_id="demo")(?=[^}]*tenant_id="default")/m
    end

    test "detail: :tenant leaves the duration histogram without an identity" do
      config = start_instance()
      inst = config.instance

      ingest_as(inst, "acme", 1)
      scrape = Ankusa.Metrics.scrape(inst)

      assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*tenant_id="acme"/m
      assert scrape =~ "ankusa_ingest_duration_seconds_bucket{"
      refute scrape =~ ~r/^ankusa_ingest_duration_seconds_bucket\{[^}]*tenant_id/m
    end

    test "delivery latency carries an identity only at detail: :source" do
      sources = %{"q" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{OkSink, []}]]}

      deliver = fn detail ->
        config =
          start_instance(
            wal: :none,
            source_store: {Static, sources: sources},
            metrics: %{detail: detail}
          )

        req = "q" |> request(~s({"id":"x"})) |> Map.put(:tenant_id, "acme")
        assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(config.instance, req)
        Ankusa.Metrics.scrape(config.instance)
      end

      tenant = deliver.(:tenant)
      lines = series(tenant, "ankusa_delivery_latency_seconds_bucket")
      assert [_ | _] = lines
      for line <- lines, key <- ~w(tenant_id source_id), do: assert(label(line, key) == nil)

      source = deliver.(:source)
      lines = series(source, "ankusa_delivery_latency_seconds_bucket")
      assert [_ | _] = lines

      for line <- lines do
        assert label(line, "tenant_id") == "acme"
        assert label(line, "source_id") == "q"
      end

      # An attempt's duration is per sink and result, whatever the detail.
      for scrape <- [tenant, source],
          line <- series(scrape, "ankusa_dispatch_attempt_duration_seconds_bucket"),
          key <- ~w(tenant_id source_id) do
        assert label(line, key) == nil
      end
    end

    test "detail: :none has no identity label and no per-tenant gauge, at any tenant count" do
      one = start_instance(metrics: %{detail: :none})
      many = start_instance(metrics: %{detail: :none})

      ingest_as(one.instance, "t0", 0)
      for i <- 1..40, do: ingest_as(many.instance, "t#{i}", i)

      for config <- [one, many], do: :ok = Ankusa.Metrics.Gauges.measure(config.instance)

      scrape_one = Ankusa.Metrics.scrape(one.instance)
      scrape_many = Ankusa.Metrics.scrape(many.instance)

      for scrape <- [scrape_one, scrape_many] do
        refute scrape =~ "tenant_id="
        refute scrape =~ "source_id="
        refute scrape =~ "ankusa_tenant_pending"
        refute scrape =~ "ankusa_dispatch_tenant_inflight"
        assert scrape =~ ~r/^ankusa_ingest_requests_total\{[^}]*outcome="committed"/m
      end

      # The series set is the same for one tenant and for forty.
      assert series_set(scrape_one, one.instance) == series_set(scrape_many, many.instance)

      assert gauge(scrape_many, "ankusa_tenants", many.instance) == 40.0
      assert gauge(scrape_one, "ankusa_tenants", one.instance) == 1.0
    end

    test "the default scrape names tenants, never sources, and keeps the series families" do
      config = start_instance(rate_limits: %{tenants: %{"acme" => %{rate: 0.001, burst: 1}}})
      inst = config.instance

      ingest_as(inst, "acme", 1)
      req = Map.put(request("demo", "x"), :tenant_id, "acme")
      assert {:error, {:rate_limited, _}} = Ankusa.Edge.Ingest.ingest(inst, req)
      assert {:quarantined, _} = Ankusa.Edge.Ingest.ingest(inst, request("strict", "{}"))
      :ok = Ankusa.Metrics.Gauges.measure(inst)
      scrape = Ankusa.Metrics.scrape(inst)

      refute scrape =~ "source_id="

      families =
        scrape
        |> String.split("\n", trim: true)
        |> Enum.reject(&String.starts_with?(&1, "#"))
        |> Enum.map(&(&1 |> String.split("{") |> hd()))
        |> MapSet.new()

      for family <- ~w(ankusa_ingest_requests_total ankusa_ingest_duration_seconds_bucket
                       ankusa_ingest_duration_seconds_count ankusa_ingest_duration_seconds_sum
                       ankusa_verify_failures_total ankusa_rate_limit_rejected_total
                       ankusa_wal_commit_duration_seconds_bucket ankusa_tenant_pending
                       ankusa_queue_pending ankusa_tenants) do
        assert family in families, "#{family} missing from the scrape"
      end

      # Every identity-carrying series names the tenant.
      for name <-
            ~w(ankusa_ingest_requests_total ankusa_verify_failures_total ankusa_rate_limit_rejected_total) do
        assert [_ | _] = lines = series(scrape, name)
        assert Enum.all?(lines, &(label(&1, "tenant_id") != nil)), name
      end
    end

    test "a gauge past the ceiling drops the tenant instead of writing to other" do
      config = start_instance(metrics: %{max_series_per_metric: 2})
      inst = config.instance

      for {tenant, n} <- [{"acme", 3}, {"globex", 1}, {"initech", 2}], i <- 1..n do
        ingest_as(inst, tenant, i)
      end

      :ok = Ankusa.Metrics.Gauges.measure(inst)
      lines = series(Ankusa.Metrics.scrape(inst), "ankusa_tenant_pending")

      # One slot for the gauge, none for an "other" that would hold a stray value.
      assert [line] = lines
      refute label(line, "tenant") == "other"
    end

    test "the quarantine and dispatch counters carry the tenant" do
      sources = %{
        "strict" => [
          verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
          on_verify_failure: :quarantine
        ],
        "q" => [verifier: {Ankusa.Verifier.None, []}, sinks: [{OkSink, []}]]
      }

      config =
        start_instance(
          roles: [:edge, :dispatch],
          source_store: {Static, sources: sources},
          quarantine: %{rate: 0.001, burst: 1}
        )

      inst = config.instance
      forged = Map.put(request("strict", "{}"), :tenant_id, "acme")

      assert {:quarantined, _} = Ankusa.Edge.Ingest.ingest(inst, forged)
      assert {:error, {:quarantine_rate_limited, _}} = Ankusa.Edge.Ingest.ingest(inst, forged)

      req = Map.put(request("q", ~s({"id":"1"})), :tenant_id, "globex")
      assert {:ok, _env} = Ankusa.Edge.Ingest.ingest(inst, req)
      assert {:ok, _} = Ankusa.Dispatch.Pipeline.tick(inst)

      scrape = Ankusa.Metrics.scrape(inst)

      assert scrape =~ ~r/^ankusa_quarantine_rate_limited_total\{[^}]*tenant_id="acme"[^}]*\} 1$/m

      assert scrape =~
               ~r/^ankusa_dispatch_deliveries_total\{[^}]*result="ok"[^}]*tenant_id="globex"[^}]*\} 1$/m

      refute scrape =~ "source_id="
    end

    test "admission never exceeds its ceiling and leaks no slot under concurrent first sightings" do
      inst = :"cardinality_#{System.unique_integer([:positive])}"
      start_supervised!({Ankusa.Metrics.Cardinality, instance: inst})
      table = Ankusa.Metrics.Cardinality.table(inst)

      outcomes =
        for key <- 1..500, _worker <- 1..8 do
          Task.async(fn ->
            Ankusa.Metrics.Cardinality.admit(table, [:m], [:tenant_id], 50, %{
              tenant_id: Integer.to_string(key)
            })
          end)
        end
        |> Task.await_many(30_000)

      admitted = for {{[:m], %{tenant_id: _}}} <- :ets.tab2list(table), do: 1

      assert length(outcomes) == 4_000
      assert Enum.all?(outcomes, &(&1 in [:admitted, :overflow]))
      # 50 slots, one of them `other`'s: never more than 49 label sets, and the
      # counter holds exactly the sets that were inserted (a slot reserved by a
      # process that lost the race for its set was given back).
      assert length(admitted) in 1..49
      assert :ets.lookup(table, {:count, [:m]}) == [{{:count, [:m]}, length(admitted)}]
    end
  end
end
