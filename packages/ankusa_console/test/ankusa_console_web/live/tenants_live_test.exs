defmodule AnkusaConsoleWeb.TenantsLiveTest do
  # The Tenants page against the test fleet: the limits and suspensions it
  # lists are written to the nodes' APIs by each test, under tenants of its
  # own, and removed after.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest

  import AnkusaConsole.FleetCase,
    only: [admin: 4, admin: 5, fresh: 1, eventually: 2, audit_settled: 0]

  alias AnkusaConsole.Fleet.Snapshot

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  defp put_limit(node, tenant, rate) do
    body = %{rate: rate, burst: rate * 2}
    assert admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: body).status == 200
    on_exit(fn -> admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit") end)
  end

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  test "the page says why it cannot list every tenant, and shows its three lists", %{conn: conn} do
    {:ok, view, html} = live(sign_in(conn), ~p"/tenants")

    assert html =~ "No Ankusa endpoint lists a fleet&#39;s tenants or its suspensions"

    for id <- ~w(tenants-why custom-limits busiest suspended open-tenant),
        do: assert(has_element?(view, "##{id}"), id)

    assert has_element?(view, "#suspended-open")
    refute has_element?(view, "#suspended-tenants")
  end

  test "a tenant id opens its page; anything else is refused where it was typed", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants")

    view |> form("#open-tenant", tenant: "a/b") |> render_submit()
    assert has_element?(view, "#open-tenant-error", "1 to 64 letters")
    assert has_element?(view, ~s|#open-tenant-id[aria-invalid="true"]|)

    view |> form("#open-tenant", tenant: " acme ") |> render_submit()
    assert_redirect(view, "/tenants/acme")
  end

  test "a limit on one node only is drifted and names both nodes; the same on both is in sync",
       %{conn: conn} do
    base = fresh("tl")
    put_limit(:a, base <> "-a", 120)
    put_limit(:a, base <> "-b", 60)
    put_limit(:b, base <> "-b", 60)

    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants?cursor=#{base}")
    loaded(view)

    assert has_element?(view, ~s|#limit-#{base}-a [data-status="convergence:drifted"]|)
    assert has_element?(view, ~s|#limit-#{base}-a li[data-node="a"]|, "120/s")
    assert has_element?(view, ~s|#limit-#{base}-a li[data-node="b"]|, "none of its own")

    assert has_element?(view, ~s|#limit-#{base}-b [data-status="convergence:in_sync"]|)
    assert has_element?(view, "#limit-#{base}-b", "60/s")
    refute has_element?(view, ~s|#limit-#{base}-b li[data-node]|)
  end

  test "a paged list says it changed instead of moving, and Reload reads it", %{conn: conn} do
    base = fresh("tl")
    put_limit(:a, base <> "-a", 10)

    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants?cursor=#{base}")
    loaded(view)
    refute has_element?(view, "#limit-#{base}-b")

    put_limit(:a, base <> "-b", 10)
    send(view.pid, {:changed, :tenant, base <> "-b"})

    assert has_element?(view, ~s|[data-banner="changed"]|)
    refute has_element?(view, "#limit-#{base}-b")

    # The nodes say the same change again from their audit trails, up to two
    # seconds later, and so do the limits earlier tests put back. Reload once
    # the page has heard all of it, so the banner it clears stays cleared.
    audit_settled()
    view |> element("#limits-changed button", "Reload") |> render_click()
    loaded(view)

    assert has_element?(view, "#limit-#{base}-b")
    refute has_element?(view, ~s|[data-banner="changed"]|)
  end

  test "more than a page has Next, and Next shows the tenants after it", %{conn: conn} do
    base = fresh("tl")
    tenants = for i <- 1..101, do: "#{base}-p#{String.pad_leading("#{i}", 3, "0")}"
    limit = %{rate: 7, burst: 7}

    assert admin(:a, :alice, :put, "/v1/rate-limits",
             json: %{tenants: Map.new(tenants, &{&1, limit})}
           ).status == 200

    on_exit(fn ->
      admin(:a, :alice, :put, "/v1/rate-limits", json: %{tenants: Map.new(tenants, &{&1, nil})})
    end)

    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants?cursor=#{base}")
    loaded(view)

    assert has_element?(view, "#limit-#{base}-p001")
    refute has_element?(view, "#limit-#{base}-p101")
    assert view |> element("#limits-next") |> render() =~ "cursor="

    view |> element("#limits-next") |> render_click()
    loaded(view)

    assert has_element?(view, "#limit-#{base}-p101")
    refute has_element?(view, "#limit-#{base}-p001")
    assert has_element?(view, "#limits-first")
  end

  test "Suspended lists a tenant suspended through the API, and not one resumed since",
       %{conn: conn} do
    suspended = fresh("tl-s")
    resumed = fresh("tl-r")
    body = %{mode: "reject", reason: "page test"}

    for tenant <- [suspended, resumed] do
      assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension", json: body).status == 200
      on_exit(fn -> admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension") end)
    end

    assert admin(:a, :alice, :delete, "/v1/tenants/#{resumed}/suspension").status in [200, 204]

    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants?suspended=1")
    loaded(view)

    assert has_element?(view, ~s|#suspended-#{suspended} [data-status="tenant:suspended_reject"]|)
    assert has_element?(view, "#suspended-#{suspended}", "page test")
    refute has_element?(view, "#suspended-#{resumed}")

    view |> element("#suspended-hide") |> render_click()
    refute has_element?(view, "#suspended-tenants")
  end

  test "Busiest now and each node's count of suspended tenants follow the snapshots",
       %{conn: conn} do
    id = fresh("tl-node")
    tenant = fresh("tl-busy")

    on_exit(fn ->
      Snapshot.delete(id, Snapshot.tables())
      Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :nodes})
    end)

    {:ok, view, _html} = live(sign_in(conn), ~p"/tenants")
    refute has_element?(view, "#busy-#{tenant}")

    snapshot = %{
      Snapshot.new(id, System.system_time(:millisecond))
      | status: :healthy,
        top_tenants: [%{tenant: tenant, pending: 9_999_999, inflight: 3, ingest_rate: 1.5}],
        gauges: %{tenants_suspended: 4}
    }

    Snapshot.put(snapshot, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})

    assert eventually(fn -> has_element?(view, "#busy-#{tenant}", id) end, 2_000)
    assert has_element?(view, ~s|#suspended-counts li[data-node="#{id}"]|, "4")
  end

  test "a token the fleet no longer accepts ends the session", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn, "a-token-no-node-knows"), ~p"/tenants")
    assert_redirect(view, "/sign-in", 10_000)
  end
end
