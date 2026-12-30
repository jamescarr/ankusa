defmodule AnkusaConsole.DeadLettersTest do
  # A node's dead letters: what a page asks a stub node passed as `:node`, and
  # what the real node a lists for hooks a test sends to its `dead` source,
  # whose only sink the egress policy refuses for good.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, DeadLetters}
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}

  @stub Credential.operator("stub-token")
  @alice Credential.operator("alice-operator-token")

  defp node(id, port), do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}

  # A stub node that records each request's query and answers as `answer` says.
  defp recorded(answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[conn.query_params | &1])
        answer.(conn)
      end)

    {node("stub", port), fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp entry(n, fields \\ []) do
    Map.merge(
      %{
        "id" => "0190c7a2-0000-7000-8000-#{String.pad_leading(to_string(n), 12, "0")}",
        "source_id" => "dead",
        "tenant_id" => "acme",
        "seq" => n,
        "received_at" => 1_767_000_000_000 + n,
        "dead_lettered_at" => 1_767_000_000_500 + n,
        "size" => 12,
        "content_type" => "application/json",
        "sink" => 0,
        "error_class" => "permanent",
        "reason" => "{:sink, Ankusa.Sink.Http, :egress_denied}"
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  defp page!(stub, filters, cursor \\ nil) do
    {:ok, page} = DeadLetters.page(@stub, "stub", filters, cursor, node: stub, statuses: %{})
    page
  end

  describe "a page, from a stub node" do
    test "asks for 100 with the filters given and the node's own cursor, and sends no empty one" do
      {stub, log} =
        recorded(fn _conn ->
          {200,
           %{"total" => nil, "entries" => [entry(1)], "next_cursor" => "AAAAAAAAAAAAAAAAAAAAAAAA"}}
        end)

      page = page!(stub, %{tenant: "acme", source_id: nil, sink: "0", error_class: "", since: 17})
      page!(stub, %{}, "AAAAAAAAAAAAAAAAAAAAAAAA")

      assert log.() == [
               %{"limit" => "100", "tenant" => "acme", "sink" => "0", "since" => "17"},
               %{"limit" => "100", "cursor" => "AAAAAAAAAAAAAAAAAAAAAAAA"}
             ]

      assert %{node_id: "stub", entries: [%{"id" => _}], total: nil, short: true} = page
      assert page.next_cursor == "AAAAAAAAAAAAAAAAAAAAAAAA"
    end

    test "a full page or the last one is not short" do
      full = for n <- 1..100, do: entry(n)

      {stub, _log} =
        recorded(fn _conn ->
          {200, %{"total" => 300, "entries" => full, "next_cursor" => "x"}}
        end)

      assert %{short: false, total: 300} = page!(stub, %{})

      {last, _log} =
        recorded(fn _conn ->
          {200, %{"total" => 2, "entries" => [entry(1)], "next_cursor" => nil}}
        end)

      assert %{short: false, next_cursor: nil} = page!(last, %{})
    end

    test "an answer that is not a page of dead letters is unexpected" do
      for body <- [
            %{"dead" => []},
            %{
              "total" => 1,
              "entries" => [Map.delete(entry(1), "dead_lettered_at")],
              "next_cursor" => nil
            },
            %{"total" => "1", "entries" => [], "next_cursor" => nil},
            %{"total" => 1, "entries" => [], "next_cursor" => 5}
          ] do
        {stub, _log} = recorded(fn _conn -> {200, body} end)

        assert {:error, %Error{kind: :unexpected, node_id: "stub"}} =
                 DeadLetters.page(@stub, "stub", %{}, nil, node: stub, statuses: %{})
      end
    end

    test "the node's refusals pass through with what they name" do
      {stub, _log} =
        recorded(fn _conn -> {403, %{"error" => "forbidden", "scope" => "dlq:read"}} end)

      assert {:error, %Error{kind: :forbidden, scope: "dlq:read"}} =
               DeadLetters.page(@stub, "stub", %{}, nil, node: stub, statuses: %{})

      {stub, _log} =
        recorded(fn _conn -> {400, %{"error" => "invalid_filter", "field" => "sink"}} end)

      assert {:error, %Error{kind: :invalid, code: "invalid_filter", field: "sink"}} =
               DeadLetters.page(@stub, "stub", %{sink: "-1"}, nil, node: stub, statuses: %{})
    end

    test "an unreachable node is not asked; an id the fleet does not have is not found" do
      {stub, log} = recorded(fn _conn -> {200, %{"entries" => [], "next_cursor" => nil}} end)

      assert {:error, %Error{kind: :unreachable}} =
               DeadLetters.page(@stub, "stub", %{}, nil,
                 node: stub,
                 statuses: %{"stub" => :unreachable}
               )

      assert log.() == []

      assert {:error, %Error{kind: :not_found, code: "node_not_found"} = error} =
               DeadLetters.page(@stub, fresh("node"), %{}, nil)

      assert Error.message(error) =~ "The fleet has no node"
    end
  end

  test "an entry's key is its id and its sink" do
    assert DeadLetters.entry_key(%{"id" => "abc", "sink" => 2}) == "abc-2"
    assert DeadLetters.entry_key(%{"id" => "abc", "sink" => nil}) == "abc"
  end

  defp snapshot(id, roles, gauges) do
    health = %{"instance" => id, "version" => "0.8.0", "roles" => roles}
    %{Snapshot.new(id, 0) | facts: Facts.derive(health, %{}), gauges: gauges}
  end

  describe "the counts" do
    test "one per dispatch node and per node whose facts are not known, with its dlq_rows" do
      nodes = [
        {node("c", 1), nil},
        {node("b", 1), snapshot("b", ["edge"], %{dlq_rows: 9})},
        {node("a", 1), snapshot("a", ["dispatch", "edge"], %{dlq_rows: 3.0})},
        {node("d", 1), snapshot("d", ["dispatch"], %{})}
      ]

      assert DeadLetters.counts(nodes) == [
               %{node_id: "a", rows: 3, unknown: nil},
               %{node_id: "c", rows: nil, unknown: :not_reached},
               %{node_id: "d", rows: nil, unknown: nil}
             ]

      assert DeadLetters.counts([]) == []
    end
  end

  describe "against the fleet" do
    test "three hooks dead on node a are listed there with their tenant, sink and reason, and none on b" do
      tenant = fresh("dl")
      for n <- 1..3, do: assert(post_hook(:a, tenant, "dead", %{n: n}).status == 201)

      page =
        eventually(
          fn ->
            case DeadLetters.page(@alice, "a", %{tenant: tenant}, nil) do
              {:ok, %{entries: [_, _, _]} = page} -> page
              _fewer -> nil
            end
          end,
          30_000
        )

      assert page.total == 3

      for entry <- page.entries do
        assert %{"tenant_id" => ^tenant, "source_id" => "dead", "sink" => 0} = entry
        assert entry["error_class"] == "permanent"
        assert entry["reason"] != ""
      end

      assert {:ok, %{entries: []}} = DeadLetters.page(@alice, "b", %{tenant: tenant}, nil)

      assert {:ok, %{entries: []}} =
               DeadLetters.page(@alice, "a", %{tenant: tenant, error_class: "transient"}, nil)

      assert {:error, %Error{code: "invalid_filter", field: "cursor"}} =
               DeadLetters.page(@alice, "a", %{}, "!")
    end
  end
end
