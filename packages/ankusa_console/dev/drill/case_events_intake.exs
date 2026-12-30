# EVT-1: the event intake. With an intake of the case's own (its tables, its
# "events" and "changed" topics, its alerts, two made-up nodes of instances
# drill-1 and drill-2, and a poke that tells the case), sink messages the case
# builds as a node's lifecycle sink would: a tenant.suspended event that two
# sources deliver at the same moment is one ring row naming both, one hint,
# one alert and one poke of the node that published it; fifty more such races
# each accept once; a hook's message is ignored without a decode; a message
# whose body is a claim ref makes no row; a replayed or late event raises no
# alert; a source event's hint is keyed {tenant, name}; a payload that is not
# a message is invalid and the next one is still taken; the ring holds 500.

fn ->
  alias AnkusaConsole.{Alerts, Changed, Events, UUID}

  me = self()
  key = System.unique_integer([:positive])

  tables =
    Events.create_tables(%{
      ring: :"drill_events_ring_#{key}",
      ids: :"drill_events_ids_#{key}",
      order: :"drill_events_order_#{key}",
      stats: :"drill_events_stats_#{key}"
    })

  topics = %{
    events: "drill-events-#{key}",
    changed: "drill-changed-#{key}",
    alerts: "drill-alerts-#{key}"
  }

  alerts = :"drill_alerts_#{key}"
  {:ok, _} = Alerts.start_link(name: alerts, topic: topics.alerts)
  changed_table = Changed.create_table(:"drill_changed_#{key}")

  for {sub, topic} <- [
        {Events, topics.events},
        {Changed, topics.changed},
        {Alerts, topics.alerts}
      ],
      do: :ok = sub.subscribe(topic)

  intake =
    Events.intake(
      tables: tables,
      topic: topics.events,
      changed: [table: changed_table, topic: topics.changed],
      alerts: alerts,
      instances: fn -> [{"n1", "drill-1"}, {"n2", "drill-2"}] end,
      poke: fn ids -> send(me, {:poked, ids}) end
    )

  # Every message the intake sent the case, taken out after `wait_ms`.
  take = fn wait_ms ->
    Process.sleep(wait_ms)
    {:messages, messages} = Process.info(self(), :messages)

    matched =
      Enum.filter(messages, fn
        {:event, _row} -> true
        {:changed, _kind, _key} -> true
        {:alert, _alert} -> true
        {:poked, _ids} -> true
        _other -> false
      end)

    for message <- matched, do: receive(do: (^message -> :ok))
    matched
  end

  iso = fn ms -> ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601() end
  now = fn -> System.system_time(:millisecond) end

  # A CloudEvent as a node builds it, overridden by `fields`.
  event = fn type, subject, fields ->
    Map.merge(
      %{
        "specversion" => "1.0",
        "id" => UUID.v7(),
        "source" => "urn:ankusa:instance:drill-1",
        "type" => type,
        "subject" => subject,
        "time" => iso.(now.()),
        "datacontenttype" => "application/json",
        "data" => %{},
        "actor" => "drill",
        "instance" => "drill-1",
        "sequence" => "1"
      },
      fields
    )
  end

  # The sink message carrying `body` inline, or `extra` in its place.
  message = fn id, tenant, source_id, body, extra ->
    base = %{
      "v" => 1,
      "id" => id,
      "source_id" => source_id,
      "tenant_id" => tenant,
      "received_at" => now.(),
      "content_type" => "application/cloudevents+json",
      "headers" => %{}
    }

    fields =
      if body,
        do: %{
          "size" => byte_size(body),
          "sha256" => Base.encode16(:crypto.hash(:sha256, body), case: :lower),
          "body_base64" => Base.encode64(body)
        },
        else: extra

    base |> Map.merge(fields) |> JSON.encode!()
  end

  lifecycle = fn ev, tenant ->
    message.(ev["id"], tenant, "ankusa:lifecycle", JSON.encode!(ev), nil)
  end

  # Two sources ingesting one payload at the same moment.
  race = fn payload ->
    tasks =
      for source <- [:nats, :kafka] do
        Task.async(fn ->
          receive do
            :go -> Events.ingest(source, payload, intake)
          end
        end)
      end

    Enum.each(tasks, &send(&1.pid, :go))
    tasks |> Task.await_many() |> Enum.sort()
  end

  counter = fn name ->
    tables |> Events.sources() |> Enum.map(& &1.counters[name]) |> Enum.sum()
  end

  # How many times `Ankusa.SDK.Message.decode/1` ran in the case's process
  # while `fun` did, counted by a tracer process of its own (a process does
  # not receive its own call traces).
  decodes = fn fun ->
    Code.ensure_loaded!(Ankusa.SDK.Message)
    mfa = {Ankusa.SDK.Message, :decode, 1}

    tracer =
      spawn_link(fn ->
        count = fn count, n ->
          receive do
            {:trace, _pid, :call, {Ankusa.SDK.Message, :decode, _args}} -> count.(count, n + 1)
            {:done, from} -> send(from, {:decodes, n})
          end
        end

        count.(count, 0)
      end)

    1 = :erlang.trace_pattern(mfa, true, [:global])
    1 = :erlang.trace(self(), true, [:call, {:tracer, tracer}])

    try do
      fun.()
    after
      :erlang.trace(self(), false, [:call])
      :erlang.trace_pattern(mfa, false, [:global])
    end

    send(tracer, {:done, self()})

    receive do
      {:decodes, n} -> n
    after
      1_000 -> raise "the tracer did not answer"
    end
  end

  tenant = Drill.fresh("events")
  checks = []

  # ── one event, two sources ─────────────────────────────────────────────────
  suspended = event.("io.ankusa.tenant.suspended", tenant, %{"actor" => "alice"})
  outcomes = race.(lifecycle.(suspended, tenant))
  first = take.(200)
  rows = Events.recent(1_000, tables: tables)
  row = List.first(rows)
  changed = for {:changed, kind, key} <- first, do: {kind, key}
  alerts_raised = for {:alert, alert} <- first, do: alert
  pokes = for {:poked, ids} <- first, do: ids
  events_sent = for {:event, sent} <- first, do: sent

  checks = [
    {outcomes == [:accepted, :duplicate], "two sources made #{inspect(outcomes)}"},
    {length(rows) == 1, "the ring holds #{length(rows)} rows"},
    {changed == [{:tenant, tenant}], "the hints were #{inspect(changed)}"},
    {length(alerts_raised) == 1 and hd(alerts_raised).node_id == "n1",
     "the alerts were #{inspect(alerts_raised)}"},
    {pokes == [["n1"]], "the pokes were #{inspect(pokes)}"},
    {length(events_sent) == 1, "#{length(events_sent)} {:event, _} messages"}
    | checks
  ]

  # ── fifty more races ──────────────────────────────────────────────────────
  raced =
    for n <- 1..50 do
      ev = event.("io.ankusa.route.updated", "drill-route-#{n}", %{})
      race.(lifecycle.(ev, tenant))
    end

  take.(100)

  checks = [
    {Enum.all?(raced, &(&1 == [:accepted, :duplicate])),
     "fifty races made #{inspect(Enum.frequencies(raced))}"}
    | checks
  ]

  # ── a hook's message, and a lifecycle one, traced ─────────────────────────
  hook = message.(UUID.v7(), tenant, "stripe", ~s({"id":"evt_1"}), nil)
  # A hook whose header holds the marker: the body is base64 and never would.
  marked_hook =
    UUID.v7()
    |> message.(tenant, "stripe", ~s({"id":"evt_2"}), nil)
    |> JSON.decode!()
    |> Map.put("headers", %{"x-note" => "ankusa:lifecycle"})
    |> JSON.encode!()

  ignored_before = counter.(:ignored)
  hook_decodes = decodes.(fn -> :ignored = Events.ingest(:redis, hook, intake) end)
  ignored = counter.(:ignored) - ignored_before

  marked_decodes =
    decodes.(fn ->
      :accepted =
        Events.ingest(
          :redis,
          lifecycle.(event.("io.ankusa.route.created", "traced", %{}), tenant),
          intake
        )
    end)

  :ignored = Events.ingest(:redis, marked_hook, intake)
  take.(100)

  checks = [
    {marked_decodes == 1, "a lifecycle message was decoded #{marked_decodes} times"}
    | checks
  ]

  # ── a claim ref ───────────────────────────────────────────────────────────
  ring_before = length(Events.recent(1_000, tables: tables))

  claim =
    message.(UUID.v7(), tenant, "ankusa:lifecycle", nil, %{
      "size" => 3_000_000,
      "sha256" => String.duplicate("a", 64),
      "claim" => "urn:ankusa:claim:v1:#{tenant}:01M39VMD8RA3C5HR4RBV67Y002"
    })

  claim_outcome = Events.ingest(:nats, claim, intake)
  claim_messages = take.(100)
  ring_after = length(Events.recent(1_000, tables: tables))

  checks = [
    {claim_outcome == :claimed, "a claim ref was #{claim_outcome}"},
    {ring_after == ring_before, "a claim ref added #{ring_after - ring_before} rows"},
    {claim_messages == [{:poked, ["n1", "n2"]}], "a claim ref sent #{inspect(claim_messages)}"}
    | checks
  ]

  # ── replayed and late ─────────────────────────────────────────────────────
  replayed = event.("io.ankusa.tenant.suspended", tenant, %{"replayid" => UUID.v7()})
  late = event.("io.ankusa.tenant.resumed", tenant, %{"time" => iso.(now.() - 11 * 60_000)})
  :accepted = Events.ingest(:nats, lifecycle.(replayed, tenant), intake)
  :accepted = Events.ingest(:nats, lifecycle.(late, tenant), intake)
  marked = take.(200)
  replayed_alerts = for {:alert, alert} <- marked, do: alert
  marks = Events.recent(2, tables: tables) |> Enum.map(& &1.mark) |> Enum.sort()

  checks = [
    {marks == [:late, :replayed], "the two rows are marked #{inspect(marks)}"}
    | checks
  ]

  # ── a source event ────────────────────────────────────────────────────────
  source_event = event.("io.ankusa.source.updated", "#{tenant}.billing", %{})
  :accepted = Events.ingest(:kafka, lifecycle.(source_event, tenant), intake)
  source_hints = for {:changed, kind, key} <- take.(200), do: {kind, key}

  source_key =
    if source_hints == [{:source, {tenant, "billing"}}],
      do: [:tenant, :name],
      else: inspect(source_hints)

  # ── not a message ─────────────────────────────────────────────────────────
  invalid_outcome = Events.ingest(:kafka, "ankusa:lifecycle, but not JSON", intake)

  after_invalid =
    Events.ingest(:kafka, lifecycle.(event.("io.ankusa.route.deleted", "x", %{}), tenant), intake)

  take.(100)

  checks = [
    {invalid_outcome == :invalid, "a payload that is not JSON was #{invalid_outcome}"},
    {after_invalid == :accepted, "the payload after it was #{after_invalid}"}
    | checks
  ]

  # ── the ring's cap ────────────────────────────────────────────────────────
  for n <- 1..600 do
    :accepted =
      Events.ingest(
        :nats,
        lifecycle.(event.("io.ankusa.drill.noise", "noise-#{n}", %{}), tenant),
        intake
      )
  end

  take.(100)
  ring_cap = :ets.info(tables.ring, :size)

  case Enum.find(Enum.reverse(checks), fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       type: row.event.type,
       rows: length(rows),
       changed: if(changed == [{:tenant, tenant}], do: :tenant, else: inspect(changed)),
       alert: length(alerts_raised),
       pokes: length(pokes),
       concurrent_duplicate: Enum.count(outcomes, &(&1 == :duplicate)),
       row_sources: length(row.sources),
       ignored: ignored,
       ignored_decoded: hook_decodes > 0,
       claimed: counter.(:claimed),
       replayed_alert: length(replayed_alerts),
       source_key: source_key,
       invalid: counter.(:invalid),
       ring_cap: ring_cap}

    {false, why} ->
      {:error, why}
  end
end
