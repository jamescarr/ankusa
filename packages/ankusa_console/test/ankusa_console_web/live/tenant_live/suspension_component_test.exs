defmodule AnkusaConsoleWeb.TenantLive.SuspensionComponentTest do
  # The suspension tab against the test fleet: a tenant suspended and resumed
  # on both nodes, seen from a second session; a reason too long; a token that
  # may not write; a suspension on one node only; a quota reset with and
  # without a quota. Every tenant is made up (`fresh/1`), and its suspension
  # and override are deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest

  import AnkusaConsole.FleetCase,
    only: [admin: 4, admin: 5, fresh: 1, eventually: 2, post_hook: 4]

  alias AnkusaConsole.Fleet
  alias AnkusaConsoleWeb.TenantLive.SuspensionComponent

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

    tenant = fresh("suspension")

    on_exit(fn ->
      for node <- [:a, :b] do
        admin(node, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
        admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit")
      end
    end)

    %{conn: sign_in(conn), tenant: tenant}
  end

  defp open(conn, tenant) do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "suspension"]}")
    eventually(fn -> has_element?(view, "#suspension-form") end, 5_000)
    view
  end

  defp confirm(view, dialog) do
    view |> element("dialog##{dialog} button.btn-error") |> render_click()
    eventually(fn -> has_element?(view, "#suspension-result") end, 15_000)
  end

  defp suspension_on(node, tenant),
    do: admin(node, :alice, :get, "/v1/tenants/#{tenant}/usage").body["suspension"]

  defp hooks(tenant),
    do: for(node <- [:a, :b], do: post_hook(node, tenant, "orders", %{n: 1}).status)

  @suspended ~s|[data-part=tenant-state] [data-status="tenant:suspended_reject"]|

  test "a tenant suspended in the page is refused on both nodes and shown in a second session; resumed, it is taken again",
       %{conn: conn, tenant: tenant} do
    view = open(conn, tenant)
    {:ok, other, _html} = live(sign_in(build_conn()), ~p"/tenants/#{tenant}")

    assert has_element?(view, ~s|#suspension-node-a [data-status="tenant:active"]|)
    refute has_element?(view, "#suspension-resume-button")
    assert has_element?(view, "dialog#suspension-confirm", "on 2 nodes: a and b")

    view
    |> form("#suspension-form", suspension: %{"mode" => "reject", "reason" => "non-payment"})
    |> render_change()

    confirm(view, "suspension-confirm")
    assert has_element?(view, "#suspension-result[data-status=applied]")
    assert Enum.map([:a, :b], &suspension_on(&1, tenant)["mode"]) == ["reject", "reject"]
    assert hooks(tenant) == [403, 403]

    # The other session follows without a reload.
    eventually(fn -> has_element?(other, @suspended) end, 4_000)

    eventually(fn -> has_element?(view, "#suspension-resume-button") end, 5_000)
    assert has_element?(view, "#suspension-node-b", "non-payment")

    assert has_element?(
             view,
             ~s|a#suspension-held-link[href="/quarantine?class=policy&tenant=#{tenant}&reason=suspended"]|
           )

    view |> element("#suspension-resume-button") |> render_click()

    eventually(
      fn -> has_element?(view, ~s|#suspension-node-a [data-status="tenant:active"]|) end,
      15_000
    )

    assert has_element?(view, "#suspension-result[data-status=applied]")
    assert hooks(tenant) == [201, 201]
    # What was held stays held: the link to it stays after the resume.
    refute has_element?(view, "#suspension-resume-button")
    assert has_element?(view, "#suspension-held-link")
  end

  test "a reason over 256 bytes is refused before anything is sent", %{conn: conn, tenant: tenant} do
    view = open(conn, tenant)

    view
    |> form("#suspension-form", suspension: %{"reason" => String.duplicate("x", 257)})
    |> render_change()

    assert has_element?(view, "#suspension-form", "At most 256 bytes; this is 257.")
    assert has_element?(view, "#suspension-suspend-button[disabled]")

    view |> element("dialog#suspension-confirm button.btn-error") |> render_click()
    refute has_element?(view, "#suspension-result")
    assert suspension_on(:a, tenant) == nil
  end

  test "a token without tenants:write is told so and nothing is written", %{tenant: tenant} do
    view = open(sign_in(build_conn(), "bob-readonly-token"), tenant)
    confirm(view, "suspension-confirm")

    assert has_element?(view, "#suspension-result[data-status=failed]")
    assert has_element?(view, "#suspension-result", "This token lacks tenants:write.")
    assert Enum.map([:a, :b], &suspension_on(&1, tenant)) == [nil, nil]
  end

  test "suspended on node a alone: Drifted, and Resume is applied on a and no change on b",
       %{conn: conn, tenant: tenant} do
    assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension", json: %{mode: "reject"}).status ==
             200

    view = open(conn, tenant)

    eventually(
      fn -> has_element?(view, ~s|#suspension-in-force [data-status="convergence:drifted"]|) end,
      5_000
    )

    # The form holds the suspension in force.
    assert has_element?(view, "#suspension-mode-reject[checked]")

    view |> element("#suspension-resume-button") |> render_click()
    eventually(fn -> has_element?(view, "#suspension-result") end, 15_000)

    assert has_element?(view, "#suspension-result [data-node=a][data-result=applied]")
    assert has_element?(view, "#suspension-result [data-node=b][data-result=unchanged]")
    assert suspension_on(:a, tenant) == nil
  end

  test "Reset quota: not applicable without a quota; with one, what each node's count was",
       %{conn: conn, tenant: tenant} do
    view = open(conn, tenant)
    assert has_element?(view, "#quota-reset [data-node=a]", "No quota")

    confirm(view, "quota-reset-confirm")
    assert has_element?(view, "#suspension-result [data-node=a][data-result=skipped]")
    assert has_element?(view, "#suspension-result [data-node=b][data-result=skipped]")
    assert has_element?(view, "#suspension-result", "No quota applies to this tenant on a")
    refute has_element?(view, "#quota-reset-previous")

    quota = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 100}}

    for node <- [:a, :b] do
      assert admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: quota).status ==
               200
    end

    for _ <- 1..3, do: assert(post_hook(:a, tenant, "orders", %{n: 1}).status == 201)
    # A hook writes no audit row: tell the page its tenant changed.
    AnkusaConsole.Changed.broadcast(:tenant, tenant)

    eventually(
      fn -> has_element?(view, "#quota-reset [data-node=a]", "3 of 100 hooks") end,
      5_000
    )

    confirm(view, "quota-reset-confirm")
    eventually(fn -> has_element?(view, "#quota-reset-previous") end, 15_000)
    assert has_element?(view, "#quota-reset-previous [data-node=a]", "cleared 3 hooks")
    assert has_element?(view, "#quota-reset-previous [data-node=b]", "cleared 0 hooks")
  end

  test "the form names the nodes without a disk queue under Quarantine" do
    html =
      render_component(&SuspensionComponent.suspension_form/1,
        tenant: "t",
        params: %{"mode" => "quarantine", "reason" => ""},
        wal_none: ["b"]
      )

    assert html =~ ~s|id="suspension-wal-none"|
    assert html =~ "b has no disk queue and refuses Quarantine."

    refute render_component(&SuspensionComponent.suspension_form/1,
             tenant: "t",
             params: %{"mode" => "reject", "reason" => ""}
           ) =~ "suspension-wal-none"
  end
end
