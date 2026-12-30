defmodule AnkusaConsoleWeb.DlqLiveTest do
  # The Dead letters page. A dispatch node of its own is a stub on a free
  # port, added to the application's node table with a snapshot for one test,
  # so its pages and answers are the test's to choose; two tests read the
  # real nodes a and b of the test fleet.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [stub_node: 1, fresh: 1, eventually: 2, post_hook: 4]

  alias AnkusaConsole.{DeadLetters, Fleet}
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}

  @nodes :ankusa_console_nodes

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn}, do: {:ok, conn: sign_in(conn)}

  # A dispatch node of the fleet for this test only, with `rows` dead letters
  # by its metrics, answering as `answer` says; every query it is sent is
  # kept, in order.
  defp dispatch_node(answer, rows \\ 3) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[conn.query_params | &1])
        answer.(conn)
      end)

    id = fresh("dlqv")
    node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
    nodes = Fleet.nodes()
    :ets.insert(@nodes, [{:nodes, nodes ++ [node]}, {id, node}])

    on_exit(fn ->
      :ets.insert(@nodes, {:nodes, nodes})
      :ets.delete(@nodes, id)
      Snapshot.delete(id, Snapshot.tables())
    end)

    put_snapshot(id, rows)
    {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp put_snapshot(id, rows) do
    health = %{"instance" => id, "version" => "0.8.0", "roles" => ["dispatch", "edge"]}

    snapshot = %{
      Snapshot.new(id, System.system_time(:millisecond))
      | status: :healthy,
        facts: Facts.derive(health, %{}),
        gauges: %{dlq_rows: rows}
    }

    Snapshot.put(snapshot, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})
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
        "size" => 2048,
        "content_type" => "application/json",
        "sink" => 0,
        "error_class" => "permanent",
        "reason" => "{:sink, Ankusa.Sink.Http, :egress_denied}"
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  defp dlq_page(entries, next \\ nil, total \\ nil),
    do: {200, %{"total" => total, "entries" => entries, "next_cursor" => next}}

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  test "a tab per dispatch node with its count, the table, the total and an entry in the panel",
       %{conn: conn} do
    first = entry(1)
    second = entry(2, tenant_id: "globex", sink: 1, error_class: "transient", reason: "timeout")
    {node, _log} = dispatch_node(fn _conn -> dlq_page([first, second], nil, 2) end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id]}")
    loaded(view)

    assert has_element?(view, ~s|#dlq-tab-#{node.id}[aria-current="page"] [data-count]|, "3")
    assert has_element?(view, "#dlq-tab-a")
    assert has_element?(view, "#dlq-total", "2 dead letters on #{node.id}.")

    row = "#dlq-#{DeadLetters.entry_key(first)}"

    for text <- [
          "acme",
          "dead",
          "Permanent",
          "{:sink, Ankusa.Sink.Http, :egress_denied}",
          "2.0 KiB",
          first["id"]
        ],
        do: assert(has_element?(view, row, text), text)

    other = "#dlq-#{DeadLetters.entry_key(second)}"
    assert has_element?(view, other, "globex")
    assert has_element?(view, other, "Transient")

    view |> element(row) |> render_click()
    key = DeadLetters.entry_key(first)
    assert_patch(view, ~p"/dlq?#{[node: node.id, entry: key]}")

    assert has_element?(view, "#dlq-entry-reason", "egress_denied")
    assert has_element?(view, "#dlq-entry-body", "Bodies are never returned")
    assert has_element?(view, ~s|#dlq-entry a[href="/tenants/acme"]|)
    assert has_element?(view, "#dlq-entry-json", first["id"])

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id, entry: "nope"]}")
    loaded(view)
    assert has_element?(view, "#dlq-entry-gone")
  end

  test "Next carries the node's cursor, and a short page says the scan is bounded", %{conn: conn} do
    {node, log} =
      dispatch_node(fn conn ->
        case conn.query_params["cursor"] do
          nil -> dlq_page([entry(1)], "CURSOR1")
          "CURSOR1" -> dlq_page([entry(2)])
        end
      end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id, tenant: "acme"]}")
    loaded(view)

    assert has_element?(view, "#dlq-short", "examines at most 10,000 dead letters")
    refute has_element?(view, "#dlq-total")
    refute has_element?(view, "#dlq-first")

    view |> element("#dlq-next") |> render_click()
    assert_patch(view, ~p"/dlq?#{[node: node.id, tenant: "acme", cursor: "CURSOR1"]}")
    loaded(view)

    assert has_element?(view, "#dlq-#{DeadLetters.entry_key(entry(2))}")
    assert has_element?(view, "#dlq-first")
    refute has_element?(view, "#dlq-next")
    refute has_element?(view, "#dlq-short")

    assert log.() == [
             %{"limit" => "100", "tenant" => "acme"},
             %{"limit" => "100", "tenant" => "acme", "cursor" => "CURSOR1"}
           ]
  end

  test "the filters change the address, drop the cursor, and go to the node", %{conn: conn} do
    {node, log} = dispatch_node(fn _conn -> dlq_page([]) end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id, cursor: "CURSOR1"]}")
    loaded(view)

    view
    |> form("#dlq-filter",
      tenant: " acme ",
      sink: "1",
      error_class: "permanent",
      since: "2026-12-30T10:00:00"
    )
    |> render_change()

    since = ~U[2026-12-30 10:00:00Z] |> DateTime.to_unix(:millisecond) |> Integer.to_string()

    assert_patch(
      view,
      ~p"/dlq?#{[node: node.id, tenant: "acme", sink: "1", error_class: "permanent", since: since]}"
    )

    loaded(view)

    assert List.last(log.()) == %{
             "limit" => "100",
             "tenant" => "acme",
             "sink" => "1",
             "error_class" => "permanent",
             "since" => since
           }

    assert has_element?(view, "#dlq-none", "matches these filters")
    assert has_element?(view, ~s|#dlq-since[value="2026-12-30T10:00:00"]|)

    replay =
      ~p"/replays?#{[new: "dlq", tenant: "acme", sink: "1", error_class: "permanent", since: since]}"

    assert has_element?(view, ~s|a#dlq-replay[href="#{replay}"]|)
    assert has_element?(view, ~s|#dlq-filter a[href="/dlq?node=#{node.id}"]|, "Clear")
  end

  test "a change on the node shows the changed banner without reading; Reload reads", %{
    conn: conn
  } do
    {node, log} = dispatch_node(fn _conn -> dlq_page([entry(1)]) end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id]}")
    loaded(view)
    assert length(log.()) == 1

    send(view.pid, {:changed, :dlq, "some-other-node"})
    send(view.pid, {:changed, :dlq, node.id})

    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    assert length(log.()) == 1

    view |> element("#dlq-changed button", "Reload") |> render_click()
    loaded(view)
    assert length(log.()) == 2
    refute has_element?(view, ~s|[data-banner="changed"]|)

    # Its count moving, by its metrics, is a change too.
    put_snapshot(node.id, 4)
    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    assert has_element?(view, "#dlq-tab-#{node.id} [data-count]", "4")
  end

  test "what the node refuses is said in words", %{conn: conn} do
    {node, _log} =
      dispatch_node(fn _conn -> {403, %{"error" => "forbidden", "scope" => "dlq:read"}} end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id, entry: "some-entry"]}")
    loaded(view)
    assert has_element?(view, "#dlq-error", "This token lacks dlq:read.")
    assert has_element?(view, "#dlq-entry-unread", "could not be read")
    refute has_element?(view, "#dlq-entry-gone")

    {node, _log} =
      dispatch_node(fn _conn -> {400, %{"error" => "invalid_filter", "field" => "cursor"}} end)

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: node.id, cursor: "bogus"]}")
    loaded(view)
    assert has_element?(view, "#dlq-error", "Start again from the first page")
    assert has_element?(view, ~s|#dlq-first[href="/dlq?node=#{node.id}"]|)
  end

  test "a node that is not a dispatch node of the fleet is said so", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/dlq?#{[node: "nope"]}")

    assert has_element?(view, "#dlq-no-node", "nope")
    assert has_element?(view, ~s|#dlq-no-node a[href="/dlq"]|)
    refute has_element?(view, "#dlq-list")
  end

  test "three hooks dead on node a are its rows for their tenant, and node b's tab has none",
       %{conn: conn} do
    tenant = fresh("dlqv")
    for n <- 1..3, do: assert(post_hook(:a, tenant, "dead", %{n: n}).status == 201)

    eventually(
      fn ->
        match?(
          {:ok, %{entries: [_, _, _]}},
          DeadLetters.page(
            AnkusaConsole.Credential.operator("alice-operator-token"),
            "a",
            %{tenant: tenant},
            nil
          )
        )
      end,
      30_000
    )

    {:ok, view, _html} = live(conn, ~p"/dlq?#{[tenant: tenant]}")
    loaded(view)

    assert has_element?(view, ~s|#dlq-tab-a[aria-current="page"]|)

    rows =
      view |> render() |> LazyHTML.from_fragment() |> LazyHTML.query("#dead-letters tr[id^=dlq-]")

    assert Enum.count(rows) == 3
    assert has_element?(view, "#dlq-total", "3 dead letters on a match these filters.")
    assert has_element?(view, "#dead-letters", tenant)

    view |> element("#dlq-tab-b") |> render_click()
    assert_patch(view, ~p"/dlq?#{[node: "b", tenant: tenant]}")
    loaded(view)
    assert has_element?(view, "#dlq-none", "No dead letter on b matches these filters.")
  end

  test "a token the fleet no longer accepts ends the session", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn, "a-token-no-node-knows"), ~p"/dlq?node=a")
    assert_redirect(view, "/sign-in", 10_000)
  end
end
