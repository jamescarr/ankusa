defmodule AnkusaConsoleWeb.TenantLive.SourcesComponentTest do
  # A tenant's Sources tab against the test fleet, with a tenant made up for
  # each test and its sources made through the nodes' APIs, deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 4, admin: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Fleet

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn -> Enum.all?(~w(a b), &match?(%{facts: %{}}, Fleet.snapshot(&1))) end,
      30_000
    )

    %{conn: sign_in(conn), tenant: fresh("sc")}
  end

  defp open(conn, tenant) do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "sources"]}")
    eventually(fn -> not has_element?(view, "#tenant-sources-loading") end, 10_000)
    view
  end

  test "lists the tenant's sources, each opening on the Sources page", %{
    conn: conn,
    tenant: tenant
  } do
    spec = %{name: "hooks", verify: %{type: "none"}, sinks: [%{type: "log"}]}

    for node <- [:a, :b] do
      assert admin(node, :alice, :post, "/v1/tenants/#{tenant}/sources", json: spec).status ==
               201
    end

    on_exit(fn ->
      for node <- [:a, :b],
          do: admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/hooks")
    end)

    view = open(conn, tenant)

    assert has_element?(view, "#tenant-source-hooks", "#{tenant}.hooks")
    assert has_element?(view, ~s|#tenant-source-hooks [data-status="convergence:in_sync"]|)

    view |> element("#tenant-source-hooks") |> render_click()
    assert_redirect(view, ~p"/sources?#{[tenant: tenant, source: "hooks"]}")
  end

  test "a tenant with no source says so and links to its Sources page", %{
    conn: conn,
    tenant: tenant
  } do
    view = open(conn, tenant)

    assert has_element?(view, "#tenant-sources-none", "No source has been made for #{tenant}")
    assert has_element?(view, ~s|#tenant-sources-none a[href="/sources?tenant=#{tenant}"]|)

    view |> element("#tenant-sources-reload") |> render_click()
    assert eventually(fn -> has_element?(view, "#tenant-sources-none") end, 10_000)
  end
end
