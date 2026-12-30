defmodule AnkusaConsole.OverviewTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Facts, Snapshot}
  alias AnkusaConsole.Overview

  @redis {"Ankusa.RateLimiter.Store.Redis", "redis://redis:6379", "ankusa:fleet:one"}
  @other_redis {"Ankusa.RateLimiter.Store.Redis", "redis://other:6379", "ankusa:fleet:one"}

  defp snapshot(id, fields \\ []) do
    struct!(Snapshot.new(id, 0), fields)
  end

  defp tile(id, fields), do: id |> snapshot(fields) |> Overview.tile()

  defp facts(fields), do: struct!(%Facts{roles: ["dispatch", "edge", "storage"]}, fields)

  defp row(rows, resource), do: Enum.find(rows, &(&1.resource == resource))

  describe "tile/1" do
    test "a node that has not answered yet" do
      assert %{
               id: "a",
               status: :connecting,
               stale?: false,
               checked_at_ms: nil,
               instance: nil,
               version: nil,
               roles: [],
               checks: [],
               error: nil,
               ingest_series: [],
               queue_pending: nil,
               dlq_rows: nil
             } = Overview.tile(snapshot("a"))
    end

    test "only the checks that are not ok, with their reasons, and the node's numbers" do
      tile =
        tile("a",
          status: :degraded,
          checked_at_ms: 1_000,
          health: %{instance: "node-a", version: "1.2.0", roles: ["dispatch", "edge"]},
          ready: %{
            status: :ready,
            checks: %{"store" => "ok", "sinks" => "failing", "disk" => "failing"},
            reasons: %{"sinks" => "orders: timeout"}
          },
          rates: %{ingest_committed: 4.5, delivered_ok: 4.0},
          series: %{ingest_committed: [1.0, 4.5]},
          gauges: %{
            queue_pending: 12,
            dlq_rows: 3,
            quarantine_held_hooks: 2,
            tenants_suspended: 1,
            dispatch_breakers_open: 0
          }
        )

      assert tile.instance == "node-a"
      assert tile.version == "1.2.0"
      assert tile.roles == ["dispatch", "edge"]

      assert tile.checks == [
               %{name: "disk", state: "failing", reason: nil},
               %{name: "sinks", state: "failing", reason: "orders: timeout"}
             ]

      assert tile.rates.ingest_committed == 4.5
      assert tile.rates.dead_lettered == nil
      assert tile.ingest_series == [1.0, 4.5]

      assert %{queue_pending: 12, dlq_rows: 3, held_hooks: 2, tenants_suspended: 1} = tile
      assert tile.breakers_open == 0
    end

    test "an unreachable node keeps its last numbers, marked stale, with the reason" do
      tile =
        tile("b",
          status: :unreachable,
          checked_at_ms: 5,
          gauges: %{queue_pending: 7},
          last_error: Error.unreachable("b", :econnrefused)
        )

      assert tile.stale?
      assert tile.queue_pending == 7
      assert tile.error == "b did not answer."
    end

    test "the instance comes from the facts while /health has not said it" do
      assert tile("a", facts: %Facts{instance: "from-config"}).instance == "from-config"
    end
  end

  describe "summary/1" do
    test "counts the nodes by status and sums the numbers of the nodes that answer" do
      summary =
        Overview.summary([
          tile("a",
            status: :healthy,
            rates: %{ingest_committed: 2.0},
            gauges: %{queue_pending: 10, dlq_rows: 3, tenants_suspended: 2}
          ),
          tile("b",
            status: :degraded,
            rates: %{ingest_committed: 1.5},
            gauges: %{queue_pending: 5, tenants_suspended: 1}
          ),
          tile("c",
            status: :unreachable,
            rates: %{ingest_committed: 100.0},
            gauges: %{queue_pending: 1_000, dlq_rows: 9, tenants_suspended: 9}
          ),
          tile("d", status: :connecting)
        ])

      assert summary.total == 4
      assert summary.answering == 2
      assert summary.unanswered == ["c", "d"]
      assert summary.by_status == %{healthy: 1, degraded: 1, unreachable: 1, connecting: 1}
      assert summary.rates.ingest_committed == 3.5
      assert summary.queue_pending == 15
      assert summary.dlq_rows == 3
      # Each node may hold its own copy of one suspension: the highest, not a sum.
      assert summary.tenants_suspended == 2
    end

    test "a number no answering node has is nil" do
      summary = Overview.summary([tile("a", status: :healthy)])

      assert summary.queue_pending == nil
      assert summary.tenants_suspended == nil
      assert summary.rates.delivered_ok == nil
    end

    test "an empty fleet" do
      assert %{total: 0, answering: 0, by_status: %{}, unanswered: []} = Overview.summary([])
    end
  end

  describe "sharing/1" do
    test "the test fleet's shape: per-node limits and sources, routes in memory" do
      a =
        snapshot("a",
          facts:
            facts(
              routes: :memory,
              lifecycle_sinks: [
                %{type: :nats, address: "console.lifecycle"},
                %{type: :kafka, address: "console.lifecycle"}
              ]
            )
        )

      b =
        snapshot("b",
          facts:
            facts(
              routes: :memory,
              lifecycle_sinks: [%{type: :redis, address: "console.lifecycle"}]
            )
        )

      rows = Overview.sharing([a, b])

      assert Enum.map(rows, & &1.resource) == Overview.resources()

      assert Enum.map(rows, &{&1.resource, &1.state}) == [
               limits: :node,
               quota: :node,
               routes: :memory,
               sources: :node,
               lifecycle: :mixed
             ]

      assert row(rows, :limits).values == [%{value: :node, nodes: ["a", "b"]}]
      assert [%{nodes: ["a"]}, %{nodes: ["b"]}] = row(rows, :lifecycle).values
    end

    test "edge nodes on one fleet store share it; on another host they do not" do
      shared = facts(overrides: {:fleet, @redis}, quota_scope: {:fleet, @redis})

      rows =
        Overview.sharing([snapshot("a", facts: shared), snapshot("b", facts: shared)])

      assert row(rows, :limits).state == :shared
      assert row(rows, :limits).values == [%{value: {:shared, @redis}, nodes: ["a", "b"]}]
      assert row(rows, :quota).state == :shared

      rows =
        Overview.sharing([
          snapshot("a", facts: shared),
          snapshot("b", facts: facts(overrides: {:fleet, @other_redis}))
        ])

      assert row(rows, :limits).state == :mixed
      assert length(row(rows, :limits).values) == 2
    end

    test "a node whose facts are not known is listed apart in every row" do
      rows = Overview.sharing([snapshot("a", facts: facts([])), snapshot("b")])

      assert Enum.all?(rows, &(&1.unknown == ["b"]))
      assert row(rows, :limits).state == :node

      assert Enum.all?(Overview.sharing([snapshot("b")]), &(&1.state == :unknown))
    end

    test "limits, quota counts and routes count edge nodes only" do
      dispatch_only = facts(roles: ["dispatch"], overrides: {:fleet, @redis}, routes: :off)

      rows =
        Overview.sharing([
          snapshot("a", facts: facts(routes: :memory)),
          snapshot("z", facts: dispatch_only)
        ])

      assert row(rows, :limits).values == [%{value: :node, nodes: ["a"]}]
      assert row(rows, :routes).state == :memory
      assert row(rows, :sources).values == [%{value: :node, nodes: ["a", "z"]}]

      assert row(Overview.sharing([snapshot("z", facts: dispatch_only)]), :limits).state == :none
    end

    test "routes off, static sources, and a fleet that publishes no lifecycle event" do
      rows = Overview.sharing([snapshot("a", facts: facts(routes: :off, sources: :static))])

      assert row(rows, :routes).state == :off
      assert row(rows, :sources).state == :static
      assert row(rows, :lifecycle).state == :none
    end

    test "every node publishing to the same places is one value" do
      sinks = [%{type: :nats, address: "events"}]

      rows =
        Overview.sharing([
          snapshot("a", facts: facts(lifecycle_sinks: sinks)),
          snapshot("b", facts: facts(lifecycle_sinks: sinks))
        ])

      assert row(rows, :lifecycle).state == :same
      assert row(rows, :lifecycle).values == [%{value: sinks, nodes: ["a", "b"]}]

      two = [%{type: :nats, address: "events"}, %{type: :kafka, address: "events"}]

      rows =
        Overview.sharing([
          snapshot("a", facts: facts(lifecycle_sinks: two)),
          snapshot("b", facts: facts(lifecycle_sinks: Enum.reverse(two)))
        ])

      assert row(rows, :lifecycle).state == :same
    end
  end
end
