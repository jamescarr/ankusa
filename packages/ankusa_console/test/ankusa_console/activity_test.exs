defmodule AnkusaConsole.ActivityTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Activity
  alias AnkusaConsole.Activity.Row

  setup do
    key = System.unique_integer([:positive])
    name = :"activity_#{key}"
    table = :"activity_table_#{key}"
    start_supervised!({Activity, name: name, table: table, max_rows: 10})
    %{name: name, table: table}
  end

  defp row(node, seq, at_ms, fields \\ []) do
    struct!(
      Row,
      [node_id: node, seq: seq, at_ms: at_ms, at: iso(at_ms), action: "rate_limit.put"] ++ fields
    )
  end

  defp iso(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  defp seqs(rows), do: Enum.map(rows, &{&1.node_id, &1.seq})

  test "newest first across nodes, filtered, limited", %{name: name, table: table} do
    :ok =
      Activity.record(
        [
          row("a", 1, 1_000, tenant: "acme", actor: "alice"),
          row("b", 1, 2_000, tenant: "globex", actor: "bob", action: "route.create"),
          row("a", 2, 3_000, tenant: "acme", actor: "bob", action: "tenant.suspend")
        ],
        name
      )

    assert seqs(Activity.recent(10, table: table)) == [{"a", 2}, {"b", 1}, {"a", 1}]
    assert seqs(Activity.recent(2, table: table)) == [{"a", 2}, {"b", 1}]
    assert seqs(Activity.recent(10, table: table, node: "a")) == [{"a", 2}, {"a", 1}]
    assert seqs(Activity.recent(10, table: table, action: "rate_")) == [{"a", 1}]
    assert seqs(Activity.recent(10, table: table, tenant: "acme", actor: "bob")) == [{"a", 2}]
    assert Activity.recent(0, table: table) == []
  end

  test "never more rows than the cap: the oldest go first", %{name: name, table: table} do
    :ok = Activity.record(for(n <- 1..25, do: row("a", n, n * 1_000)), name)

    assert length(Activity.recent(100, table: table)) == 10
    assert hd(Activity.recent(100, table: table)).seq == 25
    assert List.last(Activity.recent(100, table: table)).seq == 16
  end

  test "the default cap is 2 000 rows" do
    name = :"activity_default_#{System.unique_integer([:positive])}"
    table = :"#{name}_table"
    start_supervised!({Activity, name: name, table: table}, id: :default_cap)

    :ok = Activity.record(for(n <- 1..2_500, do: row("a", n, n)), name)

    assert Activity.info(name).max_rows == 2_000
    assert :ets.info(table, :size) == 2_000
  end

  test "a reset drops only that node's rows", %{name: name, table: table} do
    :ok = Activity.record([row("a", 1, 1_000), row("a", 2, 2_000), row("b", 9, 1_500)], name)
    :ok = Activity.reset("a", [row("a", 1, 5_000, action: "console.trail_restarted")], name)

    assert seqs(Activity.recent(10, table: table)) == [{"a", 1}, {"b", 9}]
    assert hd(Activity.recent(10, table: table)).action == "console.trail_restarted"
  end

  test "a row is read once from the node's JSON" do
    json = %{
      "seq" => 7,
      "at" => "2026-12-30T10:00:00.250Z",
      "actor" => "alice",
      "action" => "tenant.suspend",
      "tenant" => "acme",
      "resource" => "acme",
      "result" => "ok",
      "revision" => 3,
      "detail" => %{"mode" => "reject"}
    }

    assert {:ok, %Row{} = row} = Row.from_json("a", json)
    assert row.at_ms == DateTime.to_unix(~U[2026-12-30 10:00:00.250Z], :millisecond)
    assert {row.node_id, row.seq, row.actor, row.revision} == {"a", 7, "alice", 3}
    assert row.detail == %{"mode" => "reject"}

    assert Row.from_json("a", %{json | "seq" => 0}) == :error
    assert Row.from_json("a", %{json | "at" => "yesterday"}) == :error
    assert Row.from_json("a", %{"seq" => 1}) == :error
  end

  test "a row by its key, the rows of one request id, and the filters one row passes",
       %{name: name, table: table} do
    write = "console.0123456789abcdef01234567"

    :ok =
      Activity.record(
        [
          row("a", 4, 1_000, request_id: write, tenant: "acme", actor: "alice"),
          row("b", 9, 1_010, request_id: write, tenant: "acme", actor: "alice"),
          row("a", 5, 2_000, request_id: "other", tenant: "globex")
        ],
        name
      )

    assert {:ok, %Row{seq: 9}} = Activity.fetch({1_010, "b", 9}, table: table)
    assert Activity.fetch({1_010, "b", 8}, table: table) == :error
    assert seqs(Activity.request(write, table: table)) == [{"b", 9}, {"a", 4}]
    assert Activity.request("console.none", table: table) == []

    [one] = Activity.request("other", table: table)
    assert Activity.matches?(one, [])
    assert Activity.matches?(one, node: "a", action: "rate_", tenant: "globex", actor: nil)
    refute Activity.matches?(one, node: "b")
    refute Activity.matches?(one, action: "route")
    refute Activity.matches?(one, actor: "alice")
  end

  test "a row is written back as the node wrote it" do
    json = %{
      "seq" => 7,
      "at" => "2026-12-30T10:00:00.250Z",
      "actor" => "alice",
      "remote_ip" => "10.0.0.1",
      "action" => "tenant.suspend",
      "tenant" => "acme",
      "resource" => "acme",
      "before_hash" => "b",
      "after_hash" => "c",
      "request_id" => "console.0123456789abcdef01234567",
      "result" => "ok",
      "revision" => 3,
      "detail" => %{"mode" => "reject"}
    }

    assert {:ok, row} = Row.from_json("a", json)
    assert Row.to_json(row) == json
  end

  test "a broadcast carries the newest 200 rows, oldest first" do
    topic = "activity-#{System.unique_integer([:positive])}"
    :ok = Activity.subscribe(topic)

    :ok = Activity.broadcast(for(n <- 1..250, do: row("a", n, n)), topic)
    assert_receive {:activity, rows}
    assert length(rows) == 200
    assert {hd(rows).seq, List.last(rows).seq} == {51, 250}

    :ok = Activity.broadcast([], topic)
    refute_receive {:activity, _}, 50
  end
end
