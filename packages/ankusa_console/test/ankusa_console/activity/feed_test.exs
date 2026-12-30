defmodule AnkusaConsole.Activity.FeedTest do
  # The Activity page's groups, and reading older rows from nodes whose trails
  # are stub nodes that page as a node does: newest first, below the cursor,
  # `next_cursor` the last seq of a page when more remain.
  use ExUnit.Case, async: true

  import AnkusaConsole.FleetCase, only: [stub_node: 1, ensure_fleet!: 0]

  alias AnkusaConsole.Activity.{Feed, Row}
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Node

  setup_all do
    ensure_fleet!()
  end

  @write "console.0123456789abcdef01234567"

  defp row(node, seq, at_ms, fields \\ []) do
    struct!(
      Row,
      [node_id: node, seq: seq, at_ms: at_ms, at: iso(at_ms), action: "rate_limit.put"] ++ fields
    )
  end

  defp iso(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  defp ids(rows), do: Enum.map(rows, &{&1.node_id, &1.seq})

  describe "groups" do
    test "the rows of one console write and action are one group, at its newest row" do
      rows = [
        row("a", 4, 1_000, request_id: @write),
        row("b", 9, 1_010, request_id: @write),
        row("a", 5, 1_005, request_id: @write, action: "tenant.suspend"),
        row("a", 6, 2_000, request_id: "req-from-curl"),
        row("b", 10, 2_000, request_id: "req-from-curl")
      ]

      groups = Feed.group(Enum.shuffle(rows))

      assert Enum.map(groups, &ids(&1.rows)) == [
               [{"b", 10}],
               [{"a", 6}],
               [{"b", 9}, {"a", 4}],
               [{"a", 5}]
             ]

      [_b10, _a6, write, _suspend] = groups
      assert write.lead.seq == 9 and write.at_ms == 1_010
      assert write.key == {:request, @write, "rate_limit.put"}
      assert write.id == Feed.dom_id(write.key)
      assert write.id =~ ~r/\Achg-[A-Za-z0-9_-]{16}\z/
      assert groups |> Enum.map(& &1.id) |> Enum.uniq() |> length() == 4
    end

    test "a console row beside a node's row with the same key is a group of its own" do
      node_row = row("a", 7, 1_000)
      gap = row("a", 7, 1_000, action: "console.gap", actor: "console")

      assert [_one, _two] = Feed.group([node_row, gap])
      assert Feed.marker?(gap) and not Feed.marker?(node_row)

      assert Feed.cursors([node_row, gap, row("a", 9, 2_000), row("b", 3, 1)]) == %{
               "a" => 7,
               "b" => 3
             }
    end

    test "a reference names a row, a node id with dots and @ included" do
      row = row("svc@10.0.0.1", 42, 1_767_000_000_123)
      assert Feed.ref(row) == "1767000000123.42.svc@10.0.0.1"
      assert Feed.parse_ref(Feed.ref(row)) == {:ok, Row.key(row)}

      for bad <- ["", "1.2", "x.2.a", "1.x.a", "1.2.", "1.-2.a", nil],
          do: assert(Feed.parse_ref(bad) == :error, inspect(bad))
    end
  end

  describe "the cut" do
    test "each node down to the newest of the full pages' oldest rows" do
      a = [row("a", 30, 5_000), row("a", 29, 4_000), row("a", 28, 3_000)]
      b = [row("b", 12, 4_500), row("b", 11, 3_000), row("b", 10, 2_000)]

      result = Feed.cut([{"a", {:ok, %{rows: a, next: 28}}}, {"b", {:ok, %{rows: b, next: 10}}}])

      # Two rows of one millisecond: the table's order, by node id.
      assert ids(result.rows) == [{"a", 30}, {"b", 12}, {"a", 29}, {"b", 11}, {"a", 28}]
      assert result.cursors == %{"a" => 28, "b" => 11}
      assert result.done == [] and result.failed == []
    end

    test "an empty page with a cursor goes on from it; a node held back keeps its own" do
      a = [row("a", 30, 5_000), row("a", 29, 4_000)]
      late = [row("c", 3, 1_000)]
      error = %AnkusaConsole.Api.Error{kind: :unreachable, node_id: "d"}

      result =
        Feed.cut([
          {"a", {:ok, %{rows: a, next: 29}}},
          {"b", {:ok, %{rows: [], next: 77}}},
          {"c", {:ok, %{rows: late, next: nil}}},
          {"d", {:error, error}},
          {"e", {:ok, %{rows: [], next: nil}}}
        ])

      assert ids(result.rows) == [{"a", 30}, {"a", 29}]
      assert result.cursors == %{"a" => 29, "b" => 77}
      assert result.done == ["e"]
      assert result.failed == [{"d", error}]
    end

    test "a clock that went back still shows a prefix of the node's page" do
      a = [row("a", 9, 9_000), row("a", 8, 3_000)]
      c = [row("c", 4, 5_000), row("c", 3, 1_000), row("c", 2, 4_000), row("c", 1, 500)]

      result = Feed.cut([{"a", {:ok, %{rows: a, next: 8}}}, {"c", {:ok, %{rows: c, next: nil}}}])

      assert ids(result.rows) == [{"a", 9}, {"c", 4}, {"c", 2}, {"a", 8}, {"c", 3}]
      assert result.cursors == %{"a" => 8, "c" => 2}
      assert result.done == []
    end
  end

  describe "older rows from the nodes" do
    # A node whose trail is `rows` (`{seq, at_ms}`), answering as `GET
    # /v1/audit` does; every query it is sent is kept.
    defp trail(id, entries) do
      {:ok, log} = Agent.start_link(fn -> [] end)

      %{port: port} =
        stub_node(fn conn ->
          Agent.update(log, &[conn.query_params | &1])
          params = conn.query_params
          limit = String.to_integer(params["limit"])

          below =
            case params["cursor"] do
              nil -> entries
              cursor -> Enum.filter(entries, fn {seq, _at} -> seq < String.to_integer(cursor) end)
            end

          {page, rest} = below |> Enum.sort(:desc) |> Enum.split(limit)

          json =
            for {seq, at} <- page,
                do: %{"seq" => seq, "at" => iso(at), "action" => "route.update"}

          next = if rest != [] and page != [], do: page |> List.last() |> elem(0) |> to_string()
          {200, %{"entries" => json, "next_cursor" => next}}
        end)

      node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
      {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
    end

    defp credential, do: Credential.operator("alice-operator-token")

    test "pressed until every node is done, two unequal histories show every row once, in order" do
      {a, _log_a} = trail("fa", for(seq <- 1..250, do: {seq, seq * 1_000}))
      {b, _log_b} = trail("fb", for(seq <- 1..40, do: {seq, seq * 7_000}))

      shown = press([a, b], %{}, [], [])

      expected =
        (for(seq <- 1..250, do: {seq * 1_000, "fa", seq}) ++
           for(seq <- 1..40, do: {seq * 7_000, "fb", seq}))
        |> Enum.sort(:desc)

      assert Enum.map(shown, &Row.key/1) == expected
    end

    # Load older pressed again and again, as the page does, until every node
    # said it has no older row. Returns every row shown, in the order shown.
    defp press(nodes, cursors, done, shown) do
      asks = for node <- nodes, node.id not in done, do: {node, Map.get(cursors, node.id)}

      if asks == [] do
        shown
      else
        result = Feed.older(credential(), asks, [])
        assert result.failed == []

        if shown != [] and result.rows != [] do
          assert Row.key(hd(result.rows)) < Row.key(List.last(shown))
        end

        press(
          nodes,
          Map.merge(cursors, result.cursors),
          done ++ result.done,
          shown ++ result.rows
        )
      end
    end

    test "an empty page is followed three times, and the filters and cursor are sent" do
      {:ok, log} = Agent.start_link(fn -> [] end)

      %{port: port} =
        stub_node(fn conn ->
          Agent.update(log, &[conn.query_params | &1])

          next =
            case conn.query_params["cursor"] do
              nil -> 900
              cursor -> String.to_integer(cursor) - 100
            end

          {200, %{"entries" => [], "next_cursor" => to_string(next)}}
        end)

      node = %Node{id: "sparse", label: "sparse", scheme: "http", host: "127.0.0.1", port: port}

      result =
        Feed.older(credential(), [{node, 1_000}],
          tenant: "acme",
          actor: "alice",
          action: "rate_limit.put",
          node: "ignored"
        )

      assert result.rows == [] and result.done == []
      assert result.cursors == %{"sparse" => 600}

      filters = %{
        "limit" => "100",
        "tenant" => "acme",
        "actor" => "alice",
        "action" => "rate_limit.put"
      }

      assert Agent.get(log, &Enum.reverse/1) ==
               for(cursor <- ~w(1000 900 800 700), do: Map.put(filters, "cursor", cursor))
    end

    test "a node that fails, or answers what is not a trail, is failed" do
      %{port: down} = stub_node(fn _conn -> {500, %{"error" => "store_unavailable"}} end)
      %{port: odd} = stub_node(fn _conn -> {200, %{"entries" => [%{"seq" => 0}]}} end)
      %{port: bad} = stub_node(fn _conn -> {200, %{"entries" => [], "next_cursor" => "x"}} end)

      nodes =
        for {id, port} <- [down: down, odd: odd, bad: bad],
            do:
              {%Node{id: "#{id}", label: "#{id}", scheme: "http", host: "127.0.0.1", port: port},
               nil}

      result = Feed.older(credential(), nodes, [])

      assert [
               {"down", %{kind: :unavailable}},
               {"odd", %{kind: :unexpected}},
               {"bad", %{kind: :unexpected}}
             ] = result.failed

      assert result.rows == [] and result.cursors == %{} and result.done == []
    end
  end
end
