defmodule AnkusaConsoleWeb.TenantLiveTest do
  # A tenant's page against the test fleet: every edge node's usage, whether
  # they agree, and a change made straight to a node's API followed without a
  # reload. Every tenant is made up (`fresh/1`), and an override a test puts is
  # deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 4, admin: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.Convergence
  alias AnkusaConsole.Tenants.Usage
  alias AnkusaConsoleWeb.TenantLive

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

    tenant = fresh("tenant")

    on_exit(fn ->
      for node <- [:a, :b], do: admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit")
    end)

    %{conn: sign_in(conn), tenant: tenant}
  end

  defp loaded(view) do
    eventually(fn -> has_element?(view, "#tenant-nodes") end, 5_000)
    view
  end

  defp put_limit(node, tenant, limit) do
    assert admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: limit).status ==
             200
  end

  test "a tenant nobody configured has the default limit on both nodes, in sync; an override on node a alone is Drifted without a reload",
       %{conn: conn, tenant: tenant} do
    {:ok, view, html} = live(conn, ~p"/tenants/#{tenant}")
    assert html =~ ~s|id="tenant-loading"|
    loaded(view)

    assert has_element?(view, "#tenant-node-a [data-source=default]", "Default")
    assert has_element?(view, "#tenant-node-b [data-source=default]", "Default")
    assert has_element?(view, ~s|[data-part=tenant-limit] [data-status="convergence:in_sync"]|)
    assert has_element?(view, ~s|[data-part=tenant-state] [data-status="tenant:active"]|)
    refute has_element?(view, "[data-part=tenant-quota]")
    assert has_element?(view, "header", "On 2 edge nodes")

    put_limit(:a, tenant, %{rate: 7, burst: 9})

    eventually(
      fn ->
        has_element?(view, ~s|[data-part=tenant-limit] [data-status="convergence:drifted"]|)
      end,
      4_000
    )

    assert has_element?(view, "#tenant-node-a [data-source=override]", "Override")
    assert has_element?(view, "#tenant-node-a", "7/s, burst 9")
    assert has_element?(view, "#tenant-node-b [data-source=default]")
    # What changed under the operator's eyes flashes once.
    assert has_element?(view, "[data-part=tenant-limit].value-changed")
  end

  test "the quota and held hooks of a tenant held past its quota", %{conn: conn, tenant: tenant} do
    quota = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}}
    for node <- [:a, :b], do: put_limit(node, tenant, quota)

    on_exit(fn ->
      admin(:a, :alice, :delete, "/v1/quarantine", params: [class: "policy", tenant: tenant])
    end)

    assert AnkusaConsole.FleetCase.post_hook(:a, tenant, "orders", %{n: 1}).status == 201
    assert AnkusaConsole.FleetCase.post_hook(:a, tenant, "orders", %{n: 2}).status == 202

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}")
    loaded(view)

    assert has_element?(view, "#tenant-held", "1")
    assert has_element?(view, "#tenant-quota-hooks", "1")
    assert has_element?(view, "#tenant-quota-hooks", "added up over the nodes")
    assert has_element?(view, ~s|[data-part=tenant-quota] [data-status="quota:exceeded"]|)
    assert has_element?(view, "#tenant-node-a-quota", "1 of 1 hooks")
    assert has_element?(view, "#tenant-node-a-quota", "Until reset")
  end

  test "the overview links to the tenant's held hooks and dead letters", %{
    conn: conn,
    tenant: tenant
  } do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}")
    loaded(view)

    assert has_element?(
             view,
             ~s|a#tenant-held-link[href="/quarantine?class=policy&tenant=#{tenant}"]|
           )

    assert has_element?(view, ~s|a#tenant-dlq-link[href="/dlq?tenant=#{tenant}"]|)
  end

  test "each tab is addressable and marked; an unknown tab is the overview", %{
    conn: conn,
    tenant: tenant
  } do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "sources"]}")
    assert has_element?(view, "[data-placeholder=sources]")
    assert has_element?(view, "#tab-sources.tab-active")
    refute has_element?(view, "#tenant-overview")
    assert has_element?(view, "header h1", tenant)

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "routes"]}")
    assert has_element?(view, "#tenant-routes")
    assert has_element?(view, "#tab-routes.tab-active")
    refute has_element?(view, "[data-placeholder=routes]")
    refute has_element?(view, "#tenant-overview")

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "limit"]}")
    assert has_element?(view, "#tenant-limit-editor")
    assert has_element?(view, "#tab-limit.tab-active")
    refute has_element?(view, "[data-placeholder=limit]")
    refute has_element?(view, "#tenant-overview")

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "suspension"]}")
    assert has_element?(view, "#tenant-suspension-editor")
    assert has_element?(view, "#tab-suspension.tab-active")
    refute has_element?(view, "[data-placeholder=suspension]")
    refute has_element?(view, "#tenant-overview")

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "nope"]}")
    assert has_element?(view, "#tenant-overview")
    assert has_element?(view, "#tab-overview.tab-active")

    view |> element("#tab-routes") |> render_click()
    assert_patch(view, ~p"/tenants/#{tenant}?#{[tab: "routes"]}")
    assert has_element?(view, "#tenant-routes")
  end

  test "an id that cannot name a tenant reads nothing and says so", %{conn: conn} do
    {:ok, view, _html} = live(conn, "/tenants/not%20valid")
    assert has_element?(view, "#tenant-invalid")
    refute has_element?(view, "nav[aria-label=Tenant]")
    refute has_element?(view, "#tenant-nodes")
  end

  test "opening another tenant while a read runs shows that tenant, never the first one's answer",
       %{conn: conn, tenant: first} do
    for node <- [:a, :b], do: put_limit(node, first, %{rate: 7, burst: 9})
    second = fresh("tenant")

    {:ok, view, _html} = live(conn, ~p"/tenants/#{first}")
    render_patch(view, ~p"/tenants/#{second}")
    loaded(view)

    assert has_element?(view, "header h1", second)
    assert has_element?(view, "#tenant-node-a [data-source=default]")
    Process.sleep(1_500)
    refute has_element?(view, "[data-source=override]")
    assert has_element?(view, "#tab-overview[aria-current=page]")
  end

  test "a token the fleet refuses ends the session", %{tenant: tenant} do
    conn = sign_in(build_conn(), "no-such-token")
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}")
    assert_redirect(view, "/sign-in", 5_000)
  end

  test "the activity tab lists the tenant's changes from each node, and says when they changed",
       %{conn: conn, tenant: tenant} do
    put_limit(:a, tenant, %{rate: 7, burst: 9})

    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "activity"]}")

    eventually(fn -> has_element?(view, "#tenant-activity-rows", "rate_limit.put") end, 5_000)
    assert has_element?(view, "#tenant-activity-rows tr[id^=tenant-activity-a-]", "alice")
    refute has_element?(view, "#tenant-activity-rows tr[id^=tenant-activity-b-]")

    send(view.pid, {:changed, :tenant, tenant})
    assert has_element?(view, "#tenant-activity-changed")

    view |> element("#tenant-activity-changed button") |> render_click()
    refute has_element?(view, "#tenant-activity-changed")
  end

  describe "the overview, rendered alone" do
    @body %{
      "limit" => %{"rate" => 50, "burst" => 100, "source" => "default"},
      "quota" => nil,
      "queue" => %{"hooks" => 0, "bytes" => 0},
      "held" => %{"hooks" => 3, "bytes" => 2048, "max_hooks" => 100, "max_bytes" => 65_536},
      "suspension" => nil
    }

    defp usage(nodes) do
      %Usage{
        tenant: "t",
        nodes: nodes,
        limit: %Convergence{status: :unknown},
        suspension: %Convergence{status: :unknown},
        totals: %{held: %{hooks: 3, bytes: 2048}, quota: nil}
      }
    end

    test "a node that did not answer is a row saying so, under a banner naming it" do
      html =
        render_component(&TenantLive.overview/1,
          tenant: "t",
          usage: usage([{"a", {:ok, @body}}, {"b", {:error, Error.unreachable("b", :timeout)}}])
        )

      assert html =~ "1 of 2 nodes answered."
      assert html =~ "b did not answer."

      row_b =
        html |> LazyHTML.from_fragment() |> LazyHTML.query("#tenant-node-b") |> LazyHTML.text()

      assert row_b =~ "b did not answer."
      assert html =~ "3 of 100"
    end

    test "the skeleton while the first read runs, the error with Retry when it failed" do
      assert render_component(&TenantLive.overview/1, tenant: "t", usage: nil) =~
               ~s|id="tenant-loading"|

      html =
        render_component(&TenantLive.overview/1,
          tenant: "t",
          error: "The console could not read this tenant."
        )

      assert html =~ "This tenant could not be read"
      assert html =~ "Retry"
      refute html =~ ~s|id="tenant-loading"|
    end

    test "no edge node is said plainly" do
      assert render_component(&TenantLive.overview/1, tenant: "t", usage: usage([])) =~
               "No node of this fleet runs the edge role"
    end
  end
end
