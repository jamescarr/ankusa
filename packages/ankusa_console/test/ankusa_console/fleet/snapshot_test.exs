defmodule AnkusaConsole.Fleet.SnapshotTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Fleet.Snapshot

  @health %{instance: "default", version: "1.0.0", roles: ["edge"]}

  defp ready(status, checks \\ %{"store" => "ok"}),
    do: %{status: status, checks: checks, reasons: %{}}

  defp answered(fields \\ %{}),
    do:
      Snapshot.merge(
        Snapshot.new("a", 0),
        Map.merge(%{health: @health, ready: ready(:ready)}, fields)
      )

  describe "status/3" do
    test "before any answer a node is connecting" do
      assert Snapshot.status(Snapshot.new("a", 0), 0, false) == :connecting
    end

    test "ready with every check ok is healthy; a check that is not ok is degraded" do
      assert Snapshot.status(answered(), 0, false) == :healthy

      degraded = answered(%{ready: ready(:ready, %{"store" => "ok", "archive" => "failing"})})
      assert Snapshot.status(degraded, 0, false) == :degraded
    end

    test "unavailable, or /ready not read, is not ready; draining is draining" do
      assert Snapshot.status(answered(%{ready: ready(:unavailable)}), 0, false) == :not_ready
      assert Snapshot.status(answered(%{ready: nil}), 0, false) == :not_ready
      assert Snapshot.status(answered(%{ready: ready(:draining)}), 0, false) == :draining
    end

    test "three misses make it unreachable, over a 401 and over what it last said" do
      assert Snapshot.status(answered(), 2, false) == :healthy
      assert Snapshot.status(answered(), 3, false) == :unreachable
      assert Snapshot.status(answered(), 3, true) == :unreachable
      assert Snapshot.status(Snapshot.new("a", 0), 3, false) == :unreachable
    end

    test "a 401 is unauthorized, over draining and before any answer" do
      assert Snapshot.status(answered(%{ready: ready(:draining)}), 0, true) == :unauthorized
      assert Snapshot.status(Snapshot.new("a", 0), 0, true) == :unauthorized
    end
  end

  test "significant?/2 ignores the age of the last answer alone" do
    old = answered(%{checked_at_ms: 1})
    refute Snapshot.significant?(old, %{old | checked_at_ms: 2})
    assert Snapshot.significant?(old, %{old | checked_at_ms: 2, status: :degraded})
    assert Snapshot.significant?(old, %{old | ready: ready(:unavailable)})
  end

  test "merge/2 refuses a field a snapshot does not have" do
    assert_raise KeyError, fn -> Snapshot.merge(Snapshot.new("a", 0), %{nope: 1}) end
  end

  test "the tables: put, get, all by node id, statuses from its own table, delete" do
    key = System.unique_integer([:positive])
    {snapshots, statuses} = tables = Snapshot.create_tables(:"snap_#{key}", :"status_#{key}")

    Snapshot.put(%{Snapshot.new("b", 0) | status: :healthy}, tables)
    Snapshot.put(Snapshot.new("a", 0), tables)

    assert %Snapshot{node_id: "b", status: :healthy} = Snapshot.get("b", snapshots)
    assert Snapshot.get("nope", snapshots) == nil
    assert Enum.map(Snapshot.all(snapshots), & &1.node_id) == ["a", "b"]
    assert Snapshot.statuses(statuses) == %{"a" => :connecting, "b" => :healthy}

    Snapshot.delete("b", tables)
    assert Snapshot.get("b", snapshots) == nil
    assert Snapshot.statuses(statuses) == %{"a" => :connecting}
  end

  test "instances/1 names each node's instance, nil while its facts are unknown" do
    key = System.unique_integer([:positive])
    {snapshots, _statuses} = tables = Snapshot.create_tables(:"inst_#{key}", :"inst_st_#{key}")

    Snapshot.put(
      Snapshot.merge(Snapshot.new("a", 0), %{facts: %AnkusaConsole.Fleet.Facts{instance: "east"}}),
      tables
    )

    Snapshot.put(Snapshot.new("b", 0), tables)

    assert Enum.sort(Snapshot.instances(snapshots)) == [{"a", "east"}, {"b", nil}]
  end
end
