defmodule AnkusaConsoleWeb.RoutesLive.EditorComponentTest do
  # The Routes page's writes against the test fleet: a route created from the
  # New form, refused by the console or by the nodes, edited, disabled from
  # its row, deleted, and repaired when the nodes differ. Every route id and
  # tenant is made up (`fresh/1`), and every route is deleted again.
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

    %{conn: sign_in(conn), tenant: fresh("rwt")}
  end

  defp cleanup(id),
    do:
      on_exit(fn ->
        for node <- [:a, :b], do: routes(node, :alice, :delete, "/admin/routes/#{id}")
      end)

  defp put_route(nodes, id, fields) do
    for node <- nodes do
      assert routes(node, :alice, :put, "/admin/routes/#{id}", json: fields).status == 200
    end

    cleanup(id)
  end

  defp on(node, id), do: routes(node, :alice, :get, "/admin/routes/#{id}")

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  defp result(view, status),
    do:
      eventually(fn -> has_element?(view, ~s|#route-result[data-status="#{status}"]|) end, 15_000)

  defp submit(view, fields),
    do: view |> form("#route-editor-form", route: fields) |> render_submit()

  test "a new route, prefilled from the address, is reviewed and written to both nodes",
       %{conn: conn, tenant: tenant} do
    id = fresh("rwt")
    cleanup(id)
    path = "/webhooks/#{tenant}/plain"

    {:ok, view, _html} =
      live(conn, ~p"/routes?#{[new: "1", tenant: tenant, source_id: "plain", path: path]}")

    assert has_element?(view, ~s|#route-editor-tenant_id[value="#{tenant}"]|)
    assert has_element?(view, ~s|#route-editor-source_id[value="plain"]|)
    assert has_element?(view, ~s|#route-editor-path[value="#{path}"]|)
    assert has_element?(view, ~s|#route-editor-methods[value="POST"]|)

    submit(view, %{id: id})
    loaded(view)

    assert has_element?(view, "#route-editor-review h3", "Review route #{id}")
    assert has_element?(view, ~s|#route-editor-diff tr[data-path="path"][data-change=added]|)
    assert has_element?(view, "#route-editor-where", "on 2 nodes: a and b")
    assert has_element?(view, "#route-editor-memory", "a and b keep routes in memory")
    assert has_element?(view, "#route-editor-apply", "Apply on 2 nodes")

    view |> element("#route-editor-apply") |> render_click()
    assert_patch(view, ~p"/routes?#{[route: id]}", 15_000)
    result(view, "applied")

    for node <- [:a, :b] do
      assert %{"tenant_id" => ^tenant, "source_id" => "plain", "path" => ^path} =
               on(node, id).body
    end

    loaded(view)
    assert has_element?(view, ~s|#route-panel [data-status="convergence:in_sync"]|)
  end

  test "an empty path is refused before anything is sent; a generated id is reviewed",
       %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes?#{[new: "1"]}")

    submit(view, %{path: ""})
    assert has_element?(view, "#route-editor-form", "Required.")
    refute has_element?(view, "#route-editor-review")

    submit(view, %{path: "/webhooks/" <> fresh("rwt")})
    assert render(view) =~ ~r/Review route r[a-z2-7]{12}/
  end

  test "a typed id a node already has is refused, with a link to it", %{conn: conn} do
    id = fresh("rwt")
    put_route([:a], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[new: "1"]}")
    submit(view, %{id: id, path: "/webhooks/#{id}/other"})
    loaded(view)

    assert has_element?(view, "#route-editor-form", "A route #{id} already exists on a.")
    assert has_element?(view, ~s|#route-editor-taken[href="/routes?route=#{id}"]|)
    refute has_element?(view, "#route-editor-review")
  end

  test "a path the nodes refuse comes back beside the path, in their words", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes?#{[new: "1"]}")
    submit(view, %{path: "/webhooks/x/../y"})

    view |> element("#route-editor-apply") |> render_click()
    result(view, "failed")

    assert has_element?(view, "#route-editor-form", ~s|a and b: invalid segment ".."|)
    assert has_element?(view, ~s|#route-editor-path[value="/webhooks/x/../y"]|)

    # A change takes the refusal away; the result stays as the record.
    view |> form("#route-editor-form", route: %{path: "/webhooks/x/y"}) |> render_change()
    refute has_element?(view, "#route-editor-form", "invalid segment")
    assert has_element?(view, ~s|#route-result[data-status="failed"]|)
  end

  test "a second enabled route for the same path names the first as a link", %{conn: conn} do
    first = fresh("rwt")
    path = "/webhooks/#{first}/dup"
    put_route([:a, :b], first, %{path: path})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[new: "1"]}")
    submit(view, %{path: path})
    view |> element("#route-editor-apply") |> render_click()
    result(view, "failed")

    assert has_element?(view, ~s|#route-editor-duplicate a[href="/routes?route=#{first}"]|)
    assert has_element?(view, "#route-editor-duplicate", "(on a and b)")
  end

  test "an edit changes the route's methods on both nodes", %{conn: conn} do
    id = fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id, edit: "1"]}")
    loaded(view)

    submit(view, %{methods: "post, put"})

    assert has_element?(
             view,
             ~s|#route-editor-diff tr[data-path="methods[1]"][data-change=added]|
           )

    view |> element("#route-editor-apply") |> render_click()
    assert_patch(view, ~p"/routes?#{[route: id]}", 15_000)
    result(view, "applied")

    assert Enum.map([:a, :b], &on(&1, id).body["methods"]) == [["POST", "PUT"], ["POST", "PUT"]]
  end

  test "an edit refused by the nodes shows their words; reopened, the form starts clean",
       %{conn: conn} do
    id = fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id, edit: "1"]}")
    loaded(view)
    submit(view, %{path: "/webhooks/#{id}/../x"})
    view |> element("#route-editor-apply") |> render_click()
    result(view, "failed")
    assert has_element?(view, "#route-editor-form", "invalid segment")

    view |> element("#route-editor-form a", "Cancel") |> render_click()
    assert_patch(view, ~p"/routes?#{[route: id]}")
    view |> element("#route-edit") |> render_click()

    assert has_element?(view, ~s|#route-editor-path[value="/webhooks/#{id}"]|)
    refute has_element?(view, "#route-editor-form", "invalid segment")
  end

  test "on a paged list, a change to the route does not tear down the form being edited",
       %{conn: conn} do
    id = "zz-" <> fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[cursor: "drift-demo", route: id, edit: "1"]}")
    loaded(view)
    view |> form("#route-editor-form", route: %{methods: "PUT"}) |> render_change()

    send(view.pid, {:changed, :route, id})
    loaded(view)

    assert has_element?(view, ~s|#route-editor-methods[value="PUT"]|)
    refute has_element?(view, "#route-editor-stale")
  end

  test "a row's switch disables the route on both nodes and opens it with the result",
       %{conn: conn} do
    id = fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes")
    loaded(view)
    assert has_element?(view, ~s|#route-#{id}-enabled[aria-checked="true"]|)

    view |> element("#route-#{id}-enabled") |> render_click()
    assert_patch(view, ~p"/routes?#{[route: id]}")
    result(view, "applied")

    assert Enum.map([:a, :b], &on(&1, id).body["enabled"]) == [false, false]

    eventually(
      fn -> has_element?(view, ~s|#route-enabled-switch[aria-checked="false"]|) end,
      5_000
    )
  end

  test "Delete, behind its confirmation, removes the route from both nodes", %{conn: conn} do
    id = fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id]}")
    loaded(view)
    assert has_element?(view, "dialog#route-delete", "It is removed from a, b.")

    view |> element("dialog#route-delete button.btn-error") |> render_click()
    result(view, "applied")

    assert Enum.map([:a, :b], &on(&1, id).status) == [404, 404]
    eventually(fn -> has_element?(view, "#route-not-found") end, 5_000)
  end

  test "on a drifted route, node a's definition is made the route of all", %{conn: conn} do
    id = fresh("rwt")
    put_route([:a], id, %{path: "/webhooks/#{id}", methods: ["PUT"]})

    {:ok, view, _html} = live(conn, ~p"/routes?#{[route: id]}")
    loaded(view)
    assert has_element?(view, "#route-lacking", "b")

    view |> element("#route-apply-from-a") |> render_click()
    result(view, "applied")

    assert has_element?(view, ~s|#route-result [data-node="b"][data-result="applied"]|)
    refute has_element?(view, ~s|#route-result [data-node="a"]|)
    assert on(:b, id).body["methods"] == ["PUT"]

    eventually(
      fn -> has_element?(view, ~s|#route-panel [data-status="convergence:in_sync"]|) end,
      5_000
    )
  end

  test "a token without routes:write is told so and nothing is written" do
    id = fresh("rwt")
    put_route([:a, :b], id, %{path: "/webhooks/#{id}"})

    {:ok, view, _html} =
      live(sign_in(build_conn(), "bob-readonly-token"), ~p"/routes?#{[route: id]}")

    loaded(view)

    view |> element("#route-enabled-switch") |> render_click()
    result(view, "failed")

    assert has_element?(view, "#route-result", "This token lacks routes:write.")
    assert Enum.map([:a, :b], &on(&1, id).body["enabled"]) == [true, true]
  end
end
