defmodule AnkusaConsole.EventsTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.{Alerts, Changed, Events, UUID}
  alias AnkusaConsole.Fleet.Probe.Audit

  setup do
    key = System.unique_integer([:positive])
    me = self()

    tables =
      Events.create_tables(%{
        ring: :"events_ring_#{key}",
        ids: :"events_ids_#{key}",
        order: :"events_order_#{key}",
        stats: :"events_stats_#{key}"
      })

    topics = %{events: "events-#{key}", changed: "changed-#{key}", alerts: "alerts-#{key}"}
    alerts = :"alerts_#{key}"
    start_supervised!({Alerts, name: alerts, topic: topics.alerts})
    changed_table = Changed.create_table(:"changed_#{key}")

    :ok = Events.subscribe(topics.events)
    :ok = Changed.subscribe(topics.changed)
    :ok = Alerts.subscribe(topics.alerts)

    opts = [
      tables: tables,
      topic: topics.events,
      changed: [table: changed_table, topic: topics.changed],
      alerts: alerts,
      instances: fn -> [{"n1", "inst-1"}, {"n2", "inst-2"}] end,
      poke: fn ids -> send(me, {:poked, ids}) end
    ]

    %{intake: Events.intake(opts), opts: opts, tables: tables}
  end

  defp now_ms, do: System.system_time(:millisecond)
  defp iso(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  defp event(type, subject, fields \\ %{}) do
    Map.merge(
      %{
        "specversion" => "1.0",
        "id" => UUID.v7(),
        "source" => "urn:ankusa:instance:inst-1",
        "type" => type,
        "subject" => subject,
        "time" => iso(now_ms()),
        "data" => %{},
        "actor" => "alice",
        "instance" => "inst-1",
        "sequence" => "7"
      },
      fields
    )
  end

  defp message(id, body, fields \\ %{}) do
    %{
      "v" => 1,
      "id" => id,
      "source_id" => "ankusa:lifecycle",
      "tenant_id" => "acme",
      "received_at" => now_ms(),
      "content_type" => "application/cloudevents+json",
      "size" => byte_size(body),
      "sha256" => Base.encode16(:crypto.hash(:sha256, body), case: :lower),
      "body_base64" => Base.encode64(body)
    }
    |> Map.merge(fields)
    |> JSON.encode!()
  end

  defp lifecycle(event, fields \\ %{}), do: message(event["id"], JSON.encode!(event), fields)

  defp counters(tables, source),
    do: tables |> Events.sources() |> Enum.find(&(&1.source == source)) |> Map.fetch!(:counters)

  describe "an accepted event" do
    test "is one row, one event message, one hint, one alert and one poke of its node",
         %{intake: intake, tables: tables} do
      suspended = event("io.ankusa.tenant.suspended", "acme")

      assert Events.ingest(:nats, lifecycle(suspended), intake) == :accepted

      assert [%{source: :nats, sources: [:nats], tenant: "acme", mark: nil, event: ev}] =
               Events.recent(10, tables: tables)

      assert ev.type == "io.ankusa.tenant.suspended" and ev.actor == "alice"
      id = suspended["id"]
      assert_receive {:event, %{event: %{id: ^id}}}
      assert_receive {:changed, :tenant, "acme"}

      assert_receive {:alert,
                      %{type: "io.ankusa.tenant.suspended", subject: "acme", node_id: "n1"}}

      assert_receive {:poked, ["n1"]}

      assert %{received: 1, accepted: 1, duplicate: 0, ignored: 0, invalid: 0, claimed: 0} =
               counters(tables, :nats)

      assert [%{source: :nats, last_event_id: last, last_event_ms: at}] = Events.sources(tables)
      assert last == suspended["id"] and is_integer(at)
    end

    test "from a second source, or again from the same one, adds only that source to the row",
         %{intake: intake, tables: tables} do
      payload = lifecycle(event("io.ankusa.tenant.resumed", "acme"))

      assert Events.ingest(:nats, payload, intake) == :accepted
      assert_receive {:event, _}
      assert_receive {:changed, :tenant, "acme"}
      assert_receive {:alert, _}
      assert_receive {:poked, _}

      assert Events.ingest(:kafka, payload, intake) == :duplicate
      assert Events.ingest(:nats, payload, intake) == :duplicate
      assert Events.ingest(:kafka, payload, intake) == :duplicate

      assert [%{sources: [:nats, :kafka]}] = Events.recent(10, tables: tables)
      assert %{duplicate: 2, accepted: 0} = counters(tables, :kafka)
      refute_receive {:event, _}, 50
      refute_receive {:changed, _, _}
      refute_receive {:alert, _}
      refute_receive {:poked, _}
    end

    test "raced by two sources is accepted once, every time", %{intake: intake, tables: tables} do
      for n <- 1..50 do
        payload = lifecycle(event("io.ankusa.route.updated", "r#{n}"))

        outcomes =
          [:nats, :kafka]
          |> Enum.map(&Task.async(fn -> Events.ingest(&1, payload, intake) end))
          |> Task.await_many()
          |> Enum.sort()

        assert outcomes == [:accepted, :duplicate]
      end

      assert length(Events.recent(100, tables: tables)) == 50
    end
  end

  describe "what is not an event" do
    test "a payload without the marker is ignored, never decoded", %{intake: intake, tables: t} do
      # Not JSON: decoding it would make it invalid.
      assert Events.ingest(:redis, "a hook, not JSON", intake) == :ignored
      assert %{received: 1, ignored: 1, invalid: 0} = counters(t, :redis)
    end

    test "a hook's message is ignored, even when a header holds the marker",
         %{intake: intake, tables: tables} do
      hook =
        message(UUID.v7(), ~s({"id":"evt_1"}), %{
          "source_id" => "stripe",
          "headers" => %{"x-note" => "ankusa:lifecycle"}
        })

      assert Events.ingest(:redis, hook, intake) == :ignored
      assert Events.recent(10, tables: tables) == []
      refute_receive {:poked, _}, 50
    end

    test "a claim ref makes no row and pokes every node", %{intake: intake, tables: tables} do
      claim =
        JSON.encode!(%{
          "v" => 1,
          "id" => UUID.v7(),
          "source_id" => "ankusa:lifecycle",
          "tenant_id" => "acme",
          "received_at" => now_ms(),
          "size" => 3_000_000,
          "sha256" => String.duplicate("a", 64),
          "claim" => "urn:ankusa:claim:v1:acme:01M39VMD8RA3C5HR4RBV67Y002"
        })

      assert Events.ingest(:nats, claim, intake) == :claimed
      assert Events.ingest(:kafka, claim, intake) == :duplicate
      assert Events.recent(10, tables: tables) == []
      assert_receive {:poked, ["n1", "n2"]}
      refute_receive {:poked, _}, 50
      assert %{claimed: 1} = counters(tables, :nats)
    end

    test "a marked payload that is not a message, or a body that is not an event, is invalid",
         %{intake: intake, tables: tables} do
      assert Events.ingest(:kafka, "ankusa:lifecycle {", intake) == :invalid

      assert Events.ingest(:kafka, message(UUID.v7(), ~s({"specversion":"0.3"})), intake) ==
               :invalid

      assert %{invalid: 2, received: 2} = counters(tables, :kafka)
      assert Events.recent(10, tables: tables) == []

      assert Events.ingest(:kafka, lifecycle(event("io.ankusa.route.created", "r")), intake) ==
               :accepted
    end
  end

  describe "marks" do
    test "a replayed, a late or an unreadable time raises no alert but keeps its row",
         %{intake: intake, tables: tables} do
      replayed = event("io.ankusa.tenant.suspended", "a1", %{"replayid" => UUID.v7()})
      by_message = event("io.ankusa.tenant.suspended", "a2")
      late = event("io.ankusa.tenant.suspended", "a3", %{"time" => iso(now_ms() - 11 * 60_000)})
      unreadable = event("io.ankusa.tenant.suspended", "a4", %{"time" => "yesterday"})

      for payload <- [
            lifecycle(replayed),
            lifecycle(by_message, %{"replay_id" => UUID.v7()}),
            lifecycle(late),
            lifecycle(unreadable)
          ],
          do: assert(Events.ingest(:nats, payload, intake) == :accepted)

      assert Enum.map(Events.recent(10, tables: tables), & &1.mark) ==
               [:late, :late, :replayed, :replayed]

      refute_receive {:alert, _}, 50
      assert_receive {:changed, :tenant, "a1"}
    end
  end

  describe "hints" do
    test "each type's key", %{intake: intake} do
      cases = [
        {event("io.ankusa.source.updated", "acme.billing"), [{:source, {"acme", "billing"}}]},
        {event("io.ankusa.source.deleted", "other.billing"), [{:source, :all}]},
        {event("io.ankusa.route.deleted", "r1"), [{:route, "r1"}]},
        {event("io.ankusa.tenant.deleted", "acme"), [{:tenant, "acme"}]},
        {event("io.ankusa.drill.unknown", "x"), []}
      ]

      for {ev, hints} <- cases do
        assert Events.ingest(:nats, lifecycle(ev), intake) == :accepted
        for {kind, key} <- hints, do: assert_receive({:changed, ^kind, ^key})
        refute_receive {:changed, _, _}, 20
      end

      # A tenant erased is a hint, not an alert.
      refute_receive {:alert, _}
    end

    test "a restore is every kind for all, and an alert", %{intake: intake} do
      restored = event("io.ankusa.instance.restored", "inst-1")
      assert Events.ingest(:nats, lifecycle(restored), intake) == :accepted

      for kind <- Audit.kinds(), do: assert_receive({:changed, ^kind, :all})
      assert_receive {:alert, %{type: "io.ankusa.instance.restored", node_id: "n1"}}
    end

    test "the source key needs the message's tenant" do
      ev = %Ankusa.SDK.LifecycleEvent{type: "io.ankusa.source.created", subject: "acme.billing"}
      assert Events.changes(ev, nil) == [{:source, :all}]
      assert Events.changes(%{ev | subject: "acme."}, "acme") == [{:source, :all}]
    end
  end

  describe "who is poked" do
    test "every node when no node's instance matches; no node named when several do",
         %{opts: opts} do
      intake =
        Events.intake(
          Keyword.put(opts, :instances, fn ->
            [{"n1", "inst-1"}, {"n2", "inst-1"}, {"n3", nil}]
          end)
        )

      ev = event("io.ankusa.tenant.suspended", "acme")
      assert Events.ingest(:nats, lifecycle(ev), intake) == :accepted
      assert_receive {:poked, ["n1", "n2"]}
      assert_receive {:alert, %{node_id: nil}}

      other = event("io.ankusa.route.created", "r", %{"instance" => "elsewhere"})
      assert Events.ingest(:nats, lifecycle(other), intake) == :accepted
      assert_receive {:poked, ["n1", "n2", "n3"]}

      # No instance is no match, not the nodes whose facts are unknown.
      nameless = event("io.ankusa.tenant.resumed", "acme", %{"instance" => nil})
      assert Events.ingest(:nats, lifecycle(nameless), intake) == :accepted
      assert_receive {:poked, ["n1", "n2", "n3"]}
      assert_receive {:alert, %{type: "io.ankusa.tenant.resumed", node_id: nil}}
    end
  end

  describe "bounds" do
    test "the ring keeps its newest rows, and a forgotten id is taken again", %{opts: opts} do
      intake = Events.intake(Keyword.merge(opts, ring_max: 3, ids_max: 4))
      events = for n <- 1..6, do: event("io.ankusa.drill.noise", "n#{n}")

      for ev <- events, do: assert(Events.ingest(:nats, lifecycle(ev), intake) == :accepted)

      assert Enum.map(Events.recent(10, tables: intake.tables), & &1.event.subject) ==
               ["n6", "n5", "n4"]

      assert :ets.info(intake.tables.ids, :size) == 4
      assert Events.ingest(:kafka, lifecycle(hd(events)), intake) == :accepted
      assert Events.ingest(:kafka, lifecycle(List.last(events)), intake) == :duplicate
    end
  end

  describe "one row of the ring" do
    test "is read by its seq with every source, and is nil once dropped", %{opts: opts} do
      intake = Events.intake(Keyword.put(opts, :ring_max, 2))
      tables = intake.tables
      first = event("io.ankusa.route.created", "r1")

      assert Events.ingest(:nats, lifecycle(first), intake) == :accepted
      assert Events.ingest(:kafka, lifecycle(first), intake) == :duplicate
      [%{seq: seq}] = Events.recent(1, tables: tables)

      assert %{seq: ^seq, sources: sources} = Events.get(seq, tables: tables)
      assert Enum.sort(sources) == [:kafka, :nats]

      for n <- 2..3,
          do: Events.ingest(:nats, lifecycle(event("io.ankusa.route.created", "r#{n}")), intake)

      assert Events.get(seq, tables: tables) == nil
    end
  end

  describe "status" do
    test "a source's status and since when", %{intake: intake, tables: tables} do
      assert Events.status(:redis, :connecting, intake) == :ok
      assert Events.status(:redis, {:disconnected, :econnrefused}, intake) == :ok

      assert [
               %{
                 source: :redis,
                 status: {:disconnected, :econnrefused},
                 since_ms: since,
                 counters: %{received: 0},
                 last_event_id: nil
               }
             ] = Events.sources(tables)

      assert is_integer(since)
    end
  end

  test "the running application's intake takes an event" do
    ev = event("io.ankusa.drill.unknown", "app-#{System.unique_integer([:positive])}")

    assert Events.ingest(:nats, lifecycle(ev), Events.intake(poke: fn _ids -> :ok end)) ==
             :accepted

    assert [%{event: %{subject: subject}} | _] = Events.recent(1)
    assert subject == ev["subject"]
  end
end
