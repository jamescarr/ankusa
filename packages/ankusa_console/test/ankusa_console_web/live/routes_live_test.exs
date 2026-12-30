defmodule AnkusaConsoleWeb.RoutesLiveTest do
  # The Routes page against the test fleet: its four seed routes (one of them
  # on node a only), and routes a test makes through the nodes' APIs under ids
  # of its own, deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [routes: 4, routes: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn ->
        Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
          Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
      end,
      30_000
    )

    %{conn: sign_in(conn)}
  end

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  defp put_route(nodes, id, fields) do
    for node <- nodes do
      assert routes(node, :alice, :put, "/admin/routes/#{id}", json: fields).status == 200
    end

    on_exit(fn ->
      for node <- [:a, :b], do: routes(node, :alice, :delete, "/admin/routes/#{id}")
    end)
  end

  defp row_ids(view) do
    view
    |> render()
    |> LazyHTML.from_fragment()
    |> LazyHTML.query("#routes tr[id^=route-]")
    |> LazyHTML.attribute("id")
    |> Enum.map(&String.replace_prefix(&1, "route-", ""))
  end

  test "the seed routes in id order: orders in sync, drift-demo drifted with b lacking it",
       %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/routes")
    assert html =~ ~s|id="routes-loading"|
    loaded(view)

    ids = row_ids(view)
    assert Enum.all?(~w(acme-billing dead drift-demo orders), &(&1 in ids))
    assert ids == Enum.sort(ids)

    assert has_element?(view, ~s|#route-orders [data-status="convergence:in_sync"]|)
    assert has_element?(view, ~s|#route-drift-demo [data-status="convergence:drifted"]|)
    assert has_element?(view, ~s|#route-drift-demo li[data-node="a"]|, "has it")
    assert has_element?(view, ~s|#route-drift-demo li[data-node="b"]|, "lacks it")
    assert has_element?(view, "#route-acme-billing", "/webhooks/acme/acme.billing")
    assert has_element?(view, ~s|#route-acme-billing [data-enabled="false"]|, "Disabled")
  end

  test "the page says the nodes keep routes in memory", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes")
    assert has_element?(view, "#routes-memory", "forgets the ones made here when it restarts")
    refute has_element?(view, "#routes-off")
  end

  test "a drifted route's panel names the node that lacks it; an in-sync one shows each node",
       %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes")
    loaded(view)

    view |> element("#route-drift-demo") |> render_click()
    assert_patch(view, ~p"/routes?#{[route: "drift-demo"]}")
    loaded(view)

    assert has_element?(view, "#route-panel h2", "drift-demo")
    assert has_element?(view, "#route-lacking", "b")
    assert has_element?(view, "#route-lacking", "lacks this route")
    assert has_element?(view, "#route-node-b", "Lacks this route")
    assert has_element?(view, "#route-panel", "/webhooks/:tenant/drift")

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: "orders"]}")
    loaded(view)

    refute has_element?(view, "#route-lacking")
    assert has_element?(view, ~s|#route-panel [data-status="convergence:in_sync"]|)
    assert has_element?(view, "#route-node-a")
    assert has_element?(view, "#route-node-b")
    edit = ~p"/routes?#{[route: "orders", edit: "1"]}"
    assert has_element?(view, ~s|#route-panel a#route-edit[href="#{edit}"]|)
  end

  test "two definitions of one route show how the nodes differ", %{conn: conn} do
    id = fresh("rlv")
    put_route([:a], id, %{path: "/webhooks/#{id}/a"})
    put_route([:b], id, %{path: "/webhooks/#{id}/b"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id]}")
    loaded(view)

    assert has_element?(view, ~s|#route-panel [data-status="convergence:drifted"]|)
    assert has_element?(view, "#route-diff")
    refute has_element?(view, "#route-lacking")
  end

  test "an id no node has is said so; an id a node would refuse is refused where it was typed",
       %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes")

    view |> form("#routes-filter", route: "Not An Id") |> render_submit()
    assert has_element?(view, "#routes-open-error", "lowercase slug")
    assert has_element?(view, ~s|#routes-open-id[aria-invalid="true"]|)

    id = fresh("rlv-none")
    view |> form("#routes-filter", route: " #{id} ") |> render_submit()
    assert_patch(view, ~p"/routes?#{[route: id]}")
    loaded(view)

    assert has_element?(view, "#route-not-found", id)
  end

  test "the disabled filter keeps the page's disabled routes and says so", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes")
    loaded(view)

    view |> form("#routes-filter", enabled: "false") |> render_change()
    assert_patch(view, ~p"/routes?#{[enabled: "false"]}")

    assert has_element?(view, "#routes-enabled-note", "disabled routes of this page")
    assert has_element?(view, "#route-acme-billing")
    refute has_element?(view, "#route-orders")
  end

  test "a route made on a node appears after it is announced", %{conn: conn} do
    id = fresh("rlv")
    {:ok, view, _html} = live(conn, ~p"/routes")
    loaded(view)
    refute has_element?(view, "#route-#{id}")

    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})
    send(view.pid, {:changed, :route, id})

    assert eventually(fn -> has_element?(view, "#route-#{id}") end, 5_000)
    assert has_element?(view, ~s|#route-#{id} [data-status="convergence:in_sync"]|)
  end

  test "a paged list says it changed instead of moving, and Reload reads it", %{conn: conn} do
    id = "zz-" <> fresh("rlv")
    {:ok, view, _html} = live(conn, ~p"/routes?#{[cursor: "drift-demo"]}")
    loaded(view)
    refute has_element?(view, "#route-drift-demo")
    assert has_element?(view, "#route-orders")
    assert has_element?(view, "#routes-first")

    put_route([:a], id, %{path: "/webhooks/#{id}"})
    send(view.pid, {:changed, :route, id})

    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    refute has_element?(view, "#route-#{id}")

    view |> element("#routes-changed button", "Reload") |> render_click()
    loaded(view)

    assert has_element?(view, "#route-#{id}")
  end

  test "the tabs, and the editor's panel for a new route and an edit", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes?#{[tab: "ip-rules"]}")
    assert has_element?(view, "#tab-ip-rules.tab-active")
    assert eventually(fn -> has_element?(view, "#ip-rules-form") end, 10_000)
    refute has_element?(view, "#routes-list")

    {:ok, view, _html} = live(conn, ~p"/routes?#{[tab: "test", path: "/webhooks/x"]}")
    assert has_element?(view, "#tab-test.tab-active")
    assert has_element?(view, ~s|#dry-run-path[value="/webhooks/x"]|)

    {:ok, view, _html} = live(conn, ~p"/routes")
    view |> element("#route-new") |> render_click()
    assert_patch(view, ~p"/routes?#{[new: "1"]}")
    assert has_element?(view, "#route-panel h2", "New route")
    assert has_element?(view, "#route-panel [data-placeholder=route-editor]")

    # The editor of a route opens once the route is read, never as a blank form.
    {:ok, view, html} = live(conn, ~p"/routes?#{[route: "orders", edit: "1"]}")
    assert html =~ ~s|id="route-loading"|
    refute html =~ "route-editor"
    loaded(view)
    assert has_element?(view, "#route-panel h2", "Edit orders")
    assert has_element?(view, "#route-panel [data-placeholder=route-editor]")

    id = fresh("rlv-none")
    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id, edit: "1"]}")
    loaded(view)
    assert has_element?(view, "#route-not-found")
    refute has_element?(view, "[data-placeholder=route-editor]")
  end

  test "a paged list's open route follows a change to that route", %{conn: conn} do
    id = "zz-" <> fresh("rlv")
    put_route([:a], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[cursor: "drift-demo", route: id]}")
    loaded(view)
    assert has_element?(view, "#route-lacking", "b")

    put_route([:b], id, %{path: "/webhooks/#{id}"})
    send(view.pid, {:changed, :route, id})

    assert eventually(fn -> not has_element?(view, "#route-lacking") end, 5_000)
    assert has_element?(view, ~s|#route-panel [data-status="convergence:in_sync"]|)
  end

  test "a token the fleet no longer accepts ends the session", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn, "a-token-no-node-knows"), ~p"/routes")
    assert_redirect(view, "/sign-in", 10_000)
  end
end
