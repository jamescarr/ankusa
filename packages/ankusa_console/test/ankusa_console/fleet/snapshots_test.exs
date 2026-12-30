defmodule AnkusaConsole.Fleet.SnapshotsTest do
  # The running application's pollers over the test fleet, read through
  # `AnkusaConsole.Fleet` without calling a process.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  test "both nodes are healthy, each with its roles and version" do
    eventually(fn -> Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} end, 6_000)

    assert [%Snapshot{node_id: "a"} = a, %Snapshot{node_id: "b"}] = Fleet.snapshots()
    assert a.health.roles == ["dispatch", "edge", "storage"]
    assert is_binary(a.health.version)
    assert a.ready.status == :ready
    assert is_integer(a.checked_at_ms)
    assert a.last_error == nil
    assert Fleet.snapshot("nope") == nil
  end

  test "each node's facts and queue within 6 s; the config body is not kept" do
    eventually(
      fn ->
        Enum.all?(Fleet.snapshots(), &match?(%Snapshot{facts: %Facts{}, wal: %{}}, &1)) and
          length(Fleet.snapshots()) == 2
      end,
      6_000
    )

    for snapshot <- Fleet.snapshots() do
      assert %Facts{routes: :memory, sources: :node, overrides: :node} = snapshot.facts
      assert is_integer(snapshot.wal.next_seq)
      assert :erlang.external_size(snapshot.facts) < 8_192
    end

    assert Fleet.snapshot("a").facts.lifecycle_sinks |> Enum.map(& &1.type) == [:nats, :kafka]
    assert Fleet.snapshot("b").facts.lifecycle_sinks |> Enum.map(& &1.type) == [:redis]

    # The entry's routes port is the one the console reaches the node on.
    assert Fleet.node("a").routes_port == 4103
  end

  test "a poke runs the probe now; an unknown node or probe is ignored" do
    eventually(
      fn -> match?(%Snapshot{checked_at_ms: at} when is_integer(at), Fleet.snapshot("a")) end,
      6_000
    )

    before = Fleet.snapshot("a").checked_at_ms

    assert Fleet.poke(["a", "nope"], :liveness) == :ok
    assert Fleet.poke(["a"], :audit) == :ok
    eventually(fn -> Fleet.snapshot("a").checked_at_ms > before end, 3_000)
  end
end
