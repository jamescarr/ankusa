defmodule AnkusaConsoleWeb.TenantLive.RoutesComponentTest do
  # A tenant's Routes tab against the test fleet: `acme` owns the seed route
  # `acme-billing` on both nodes; a tenant made up for a test owns none.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn -> Enum.all?(~w(a b), &match?(%{facts: %{}}, Fleet.snapshot(&1))) end,
      30_000
    )

    %{conn: sign_in(conn)}
  end

  defp open(conn, tenant) do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "routes"]}")
    eventually(fn -> not has_element?(view, "#tenant-routes-loading") end, 10_000)
    view
  end

  test "lists only the routes the tenant owns, each opening on the Routes page", %{conn: conn} do
    view = open(conn, "acme")

    assert has_element?(view, "#tenant-route-acme-billing", "/webhooks/acme/acme.billing")
    assert has_element?(view, ~s|#tenant-route-acme-billing [data-status="convergence:in_sync"]|)
    refute has_element?(view, "#tenant-route-orders")
    refute has_element?(view, "#tenant-route-drift-demo")

    view |> element("#tenant-route-acme-billing") |> render_click()
    assert_redirect(view, "/routes?route=acme-billing")
  end

  test "a tenant with no route says so and offers to make one", %{conn: conn} do
    tenant = fresh("rc")
    view = open(conn, tenant)

    assert has_element?(view, "#tenant-routes-none", "No route is owned by #{tenant}")
    assert has_element?(view, ~s|#tenant-routes-none a[href="/routes?new=1&tenant=#{tenant}"]|)

    view |> element("#tenant-routes-reload") |> render_click()
    assert eventually(fn -> has_element?(view, "#tenant-routes-none") end, 10_000)
  end
end
