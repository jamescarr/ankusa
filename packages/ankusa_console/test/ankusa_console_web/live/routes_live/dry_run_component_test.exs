defmodule AnkusaConsoleWeb.RoutesLive.DryRunComponentTest do
  # The Test a request tab of the Routes page against the test fleet: the form
  # prefilled from the address, a request tested on both nodes, a deny rule
  # deciding it, a request a node refuses, and nodes that would not treat a
  # request alike. Each node's rules are put back, and every route a test
  # makes deleted.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [routes: 4, routes: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet

  @moduletag :global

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

    originals =
      for node <- [:a, :b], do: {node, routes(node, :alice, :get, "/admin/ip-rules").body}

    on_exit(fn ->
      for {node, body} <- originals, do: routes(node, :alice, :put, "/admin/ip-rules", json: body)
    end)

    %{conn: sign_in(conn), tenant: fresh("dry")}
  end

  defp results(view) do
    eventually(fn -> has_element?(view, "#dry-run-results") end, 10_000)
    view
  end

  test "a full address is tested at once: a row per node, the route a link that opens it",
       %{conn: conn, tenant: tenant} do
    path = "/webhooks/#{tenant}/orders"

    {:ok, view, html} =
      live(conn, ~p"/routes?#{[tab: "test", path: path, method: "post", ip: "198.51.100.7"]}")

    # The test runs in a task: the first render has no result yet.
    refute html =~ "dry-run-results"
    results(view)

    assert has_element?(view, ~s|#dry-run-method option[value=POST][selected]|)
    assert has_element?(view, ~s|#dry-run-path[value="#{path}"]|)

    for node <- ~w(a b) do
      assert has_element?(view, ~s|#dry-run-node-#{node} [data-decision=allow]|, "Allow")

      assert has_element?(
               view,
               ~s|#dry-run-node-#{node} [data-reason=matched]|,
               "A route admits it"
             )
    end

    refute has_element?(view, "#dry-run-differ")

    view |> element("#dry-run-node-a a", "orders") |> render_click()
    assert has_element?(view, "#route-panel h2", "orders")
    assert has_element?(view, "#tab-test.tab-active")
  end

  test "Test writes the request into the address; a saved deny rule decides it, outside it a route admits it",
       %{conn: conn, tenant: tenant} do
    rules = %{
      "default" => "allow",
      "rules" => [%{"action" => "deny", "cidr" => "203.0.113.0/28"}]
    }

    for node <- [:a, :b], do: routes(node, :alice, :put, "/admin/ip-rules", json: rules)

    {:ok, view, _html} = live(conn, ~p"/routes?#{[tab: "test"]}")
    path = "/webhooks/#{tenant}/orders"

    view
    |> form("#dry-run-form", dry_run: %{method: "POST", path: path, ip: "203.0.113.7"})
    |> render_submit()

    assert_patch(
      view,
      ~p"/routes?#{[tab: "test", path: path, method: "POST", ip: "203.0.113.7"]}"
    )

    results(view)

    for node <- ~w(a b) do
      assert has_element?(view, ~s|#dry-run-node-#{node} [data-decision=deny]|, "Deny")
      assert has_element?(view, ~s|#dry-run-node-#{node} [data-reason=ip_denied]|)

      assert has_element?(
               view,
               ~s|#dry-run-node-#{node} [data-scope=global]|,
               "deny 203.0.113.0/28"
             )
    end

    assert has_element?(view, ~s|#dry-run-node-a a[href="/routes?tab=ip-rules"]|, "global rules")

    view
    |> form("#dry-run-form", dry_run: %{method: "POST", path: path, ip: "198.51.100.7"})
    |> render_submit()

    eventually(fn -> has_element?(view, "#dry-run-node-b [data-reason=matched]") end, 10_000)
    assert has_element?(view, "#dry-run-node-a [data-reason=matched]")
  end

  test "a malformed request is refused beside its field; a path a node cannot match is shown in its words",
       %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/routes?#{[tab: "test"]}")

    view
    |> form("#dry-run-form", dry_run: %{method: "POST", path: "/x", ip: "999.1.1.1"})
    |> render_submit()

    assert has_element?(view, "#dry-run-form", "Must be an IPv4 or IPv6 address.")
    refute has_element?(view, "#dry-run-loading")

    view
    |> form("#dry-run-form", dry_run: %{method: "POST", path: "/a/../b", ip: "10.0.0.1"})
    |> render_submit()

    eventually(
      fn -> has_element?(view, "#dry-run-form", "is not a matchable request path") end,
      10_000
    )

    refute has_element?(view, "#dry-run-results")
  end

  test "nodes that would not treat a request alike are said so", %{conn: conn, tenant: tenant} do
    id = fresh("dry")
    path = "/webhooks/#{tenant}/#{id}"

    assert routes(:a, :alice, :put, "/admin/routes/#{id}", json: %{tenant_id: tenant, path: path}).status ==
             200

    on_exit(fn -> routes(:a, :alice, :delete, "/admin/routes/#{id}") end)

    {:ok, view, _html} =
      live(conn, ~p"/routes?#{[tab: "test", path: path, method: "POST", ip: "198.51.100.7"]}")

    results(view)

    assert has_element?(view, "#dry-run-differ", "would not treat this request alike")
    assert has_element?(view, "#dry-run-node-a [data-reason=matched]")
    assert has_element?(view, "#dry-run-node-b [data-reason=no_route]", "No enabled route")
    assert has_element?(view, "#dry-run-node-b [data-differs]", "Differs")
  end

  test "an address whose request cannot be tested says why and asks nothing", %{conn: conn} do
    {:ok, view, _html} =
      live(conn, ~p"/routes?#{[tab: "test", path: "/webhooks/x", method: "POST", ip: "nope"]}")

    assert has_element?(view, "#dry-run-form", "Must be an IPv4 or IPv6 address.")
    refute has_element?(view, "#dry-run-loading")
    refute has_element?(view, "#dry-run-results")
  end
end
