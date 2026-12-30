defmodule AnkusaConsoleWeb.OverviewLiveTest do
  # The overview reads the application's snapshot and activity tables and
  # follows its "fleet", "activity" and "changed" topics; the tests put nodes
  # of their own into those tables beside the test fleet's two.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [fresh: 1, eventually: 2]

  alias AnkusaConsole.{Activity, Fleet}
  alias AnkusaConsole.Activity.Row
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  @shared {"Ankusa.RateLimiter.Store.Redis", "redis://redis:6379", "ankusa:fleet:test"}

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup do
    # The test fleet's facts, so its sharing rows are what the page shows.
    eventually(
      fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
      10_000
    )

    :ok
  end

  # A node of the test's own, in the application's tables, announced as a
  # poller announces it; gone, and its leaving announced, after the test.
  defp put_node(id, fields) do
    on_exit(fn -> forget_node(id) end)
    snapshot = struct!(Snapshot.new(id, System.system_time(:millisecond)), fields)
    Snapshot.put(snapshot, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})
  end

  defp forget_node(id) do
    Snapshot.delete(id, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :nodes})
  end

  defp tile_status(view, id) do
    view
    |> render()
    |> LazyHTML.from_fragment()
    |> LazyHTML.query(~s|li[data-node-id="#{id}"]|)
    |> LazyHTML.attribute("data-status")
  end

  test "the first render carries a tile per node and how the fleet shares its state",
       %{conn: conn} do
    html = conn |> sign_in() |> get(~p"/") |> html_response(200)
    document = LazyHTML.from_document(html)

    for id <- ~w(a b) do
      tile = LazyHTML.query(document, ~s|#tiles li[data-node-id="#{id}"]|)
      assert LazyHTML.attribute(tile, "data-status") != [], id
      assert tile |> LazyHTML.query("a") |> LazyHTML.attribute("href") == ["/nodes/#{id}"]
    end

    for state <- ~w(limits:node quota:node routes:memory sources:node) do
      refute document |> LazyHTML.query(~s|[data-sharing="#{state}"]|) |> Enum.empty?(), state
    end

    assert html =~ "forgets the routes made through the API when it restarts"
    assert document |> LazyHTML.query("#placeholder") |> Enum.empty?()
  end

  test "a node's tile follows its snapshot, and the strip leaves an unreachable node out",
       %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/")
    id = fresh("overview-node")

    put_node(id,
      status: :degraded,
      checked_at_ms: System.system_time(:millisecond),
      ready: %{status: :ready, checks: %{"disk" => "failing"}, reasons: %{"disk" => "no_space"}},
      gauges: %{queue_pending: 4_000_000}
    )

    assert eventually(fn -> tile_status(view, id) == ["degraded"] end, 5_000)
    tile = view |> element(~s|li[data-node-id="#{id}"]|) |> render()
    assert tile =~ "no_space"
    assert tile =~ "Failing"
    assert view |> element("#stat-pending") |> render() =~ "4\u202F000\u202F0"

    put_node(id, status: :unreachable, checked_at_ms: 1, gauges: %{queue_pending: 4_000_000})

    assert eventually(fn -> tile_status(view, id) == ["unreachable"] end, 5_000)
    assert view |> element(~s|li[data-node-id="#{id}"]|) |> render() =~ "Last answer"
    assert view |> element("#overview-partial") |> render() =~ id
    refute view |> element("#stat-pending") |> render() =~ "4\u202F000\u202F0"

    forget_node(id)
    assert eventually(fn -> tile_status(view, id) == [] end, 5_000)
  end

  test "the sharing table is read again when a node's facts change", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/")
    assert has_element?(view, ~s|[data-sharing="limits:node"]|)

    id = fresh("overview-shared")

    put_node(id,
      status: :healthy,
      facts: %Facts{roles: ["edge"], overrides: {:fleet, @shared}, routes: :memory}
    )

    assert eventually(fn -> has_element?(view, ~s|[data-sharing="limits:mixed"]|) end, 3_000)
    assert view |> element("#sharing-limits") |> render() =~ "ankusa:fleet:test"

    forget_node(id)
    assert eventually(fn -> has_element?(view, ~s|[data-sharing="limits:node"]|) end, 3_000)
  end

  test "a change recorded from a node shows under the latest changes", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/")
    node_id = fresh("overview-activity")
    tenant = fresh("tenant")
    on_exit(fn -> Activity.reset(node_id, []) end)

    {:ok, row} =
      Row.from_json(node_id, %{
        "seq" => 1,
        "at" => DateTime.to_iso8601(DateTime.utc_now()),
        "actor" => "alice",
        "action" => "tenant.suspend",
        "tenant" => tenant,
        "result" => "ok"
      })

    :ok = Activity.record([row])
    :ok = Activity.broadcast([row])

    assert eventually(
             fn -> has_element?(view, ~s|#overview-activity a[href="/tenants/#{tenant}"]|) end,
             3_000
           )

    assert view |> element("#overview-activity") |> render() =~ "tenant.suspend"
  end
end
