defmodule AnkusaConsoleWeb.TenantLive.LimitComponentTest do
  # The limit tab against the test fleet: a limit edited, reviewed and written
  # to both nodes, a node's refusal, a token that may not write, the override
  # removed, a drifted limit repaired, and a change made on the nodes while the
  # operator edits. Every tenant is made up (`fresh/1`), and its overrides are
  # deleted again.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 4, admin: 5, fresh: 1, eventually: 2]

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

    tenant = fresh("limit")
    path = "/v1/tenants/#{tenant}/rate-limit"
    on_exit(fn -> for node <- [:a, :b], do: admin(node, :alice, :delete, path) end)

    %{conn: sign_in(conn), tenant: tenant, path: path}
  end

  defp open(conn, tenant) do
    {:ok, view, _html} = live(conn, ~p"/tenants/#{tenant}?#{[tab: "limit"]}")
    eventually(fn -> has_element?(view, "#limit-form") end, 5_000)
    view
  end

  defp review(view, params), do: view |> form("#limit-form", limit: params) |> render_submit()

  defp apply_reviewed(view) do
    view |> element("#limit-apply") |> render_click()
    eventually(fn -> has_element?(view, "#limit-result") end, 15_000)
  end

  defp limit_on(node, path), do: admin(node, :alice, :get, path).body

  defp put!(node, path, limit),
    do: assert(admin(node, :alice, :put, path, json: limit).status == 200)

  @in_sync ~s|[data-part=tenant-limit] [data-status="convergence:in_sync"]|

  test "the form holds the limit in force; an empty rate is refused before anything is sent",
       %{conn: conn, tenant: tenant} do
    view = open(conn, tenant)

    assert has_element?(view, ~s|#limit-rate[value="50"]|)
    assert has_element?(view, ~s|#limit-burst[value="100"]|)
    assert has_element?(view, ~s|#limit-in-force [data-status="convergence:in_sync"]|)
    assert has_element?(view, "#limit-in-force [data-node=a]", "Default")
    refute has_element?(view, "#limit-remove-button")

    review(view, %{"rate" => "", "burst" => "100"})
    assert has_element?(view, "#limit-form", "Required.")
    refute has_element?(view, "#limit-review")

    # Once tried, an error follows each change.
    view |> form("#limit-form", limit: %{"rate" => "5"}) |> render_change()
    refute has_element?(view, "#limit-form", "Required.")
  end

  test "a limit is reviewed, written to both nodes, and the header says In sync",
       %{conn: conn, tenant: tenant, path: path} do
    view = open(conn, tenant)

    review(view, %{
      "rate" => "120",
      "burst" => "240",
      "quota" => %{"period" => "month", "hooks" => "100000"}
    })

    assert has_element?(view, "#limit-diff tr[data-path=rate][data-change=changed]")
    assert has_element?(view, ~s|#limit-diff tr[data-path="quota.hooks"][data-change=added]|)
    assert has_element?(view, "#limit-where", "on 2 nodes: a and b")
    assert has_element?(view, "#limit-apply", "Apply on 2 nodes")

    apply_reviewed(view)
    assert has_element?(view, "#limit-result[data-status=applied]")

    for node <- [:a, :b] do
      assert %{"rate" => 120, "quota" => %{"period" => "month", "hooks" => 100_000}} =
               limit_on(node, path)
    end

    # The page reads the usage again: both nodes now hold the override, alike.
    eventually(fn -> has_element?(view, "#limit-in-force [data-node=b]", "Override") end, 5_000)
    assert has_element?(view, "#limit-in-force [data-node=a]", "Override")
    assert has_element?(view, @in_sync)
    assert has_element?(view, ~s|#limit-rate[value="120"]|)
  end

  test "a limit the nodes refuse shows their sentence under the form",
       %{conn: conn, tenant: tenant, path: path} do
    view = open(conn, tenant)
    review(view, %{"rate" => "50", "burst" => "100", "max_body_bytes" => "9000000"})
    apply_reviewed(view)

    assert has_element?(view, "#limit-result[data-status=failed]")
    assert has_element?(view, "#limit-refused-a", "a and b refused this limit")
    assert has_element?(view, "#limit-refused-a", "max_body_bytes must be")
    # The operator's input is still there to fix.
    assert has_element?(view, ~s|#limit-max_body_bytes[value="9000000"]|)
    assert limit_on(:a, path)["source"] == "default"

    # Fixing the field takes the refusal away; the result stays as the record.
    view |> form("#limit-form", limit: %{"max_body_bytes" => "1000000"}) |> render_change()
    refute has_element?(view, "#limit-refused-a")
    assert has_element?(view, "#limit-result[data-status=failed]")
  end

  test "a token without rate_limits:write is told so and nothing is written",
       %{tenant: tenant, path: path} do
    view = open(sign_in(build_conn(), "bob-readonly-token"), tenant)
    review(view, %{"rate" => "120", "burst" => "240"})
    apply_reviewed(view)

    assert has_element?(view, "#limit-result[data-status=failed]")
    assert has_element?(view, "#limit-result", "This token lacks rate_limits:write.")
    assert Enum.map([:a, :b], &limit_on(&1, path)["source"]) == ["default", "default"]
  end

  test "Remove override hands both nodes back their configured limit",
       %{conn: conn, tenant: tenant, path: path} do
    for node <- [:a, :b], do: put!(node, path, %{rate: 7, burst: 9})

    view = open(conn, tenant)
    eventually(fn -> has_element?(view, "#limit-remove-button") end, 5_000)
    assert has_element?(view, "dialog#limit-remove", "It is removed on a and b")

    view |> element("dialog#limit-remove button.btn-error") |> render_click()
    eventually(fn -> has_element?(view, "#limit-result[data-status=applied]") end, 15_000)

    assert Enum.map([:a, :b], &limit_on(&1, path)["source"]) == ["default", "default"]
    eventually(fn -> has_element?(view, ~s|#limit-rate[value="50"]|) end, 5_000)
  end

  test "on a drifted limit, node a's limit is made the limit of all",
       %{conn: conn, tenant: tenant, path: path} do
    put!(:a, path, %{rate: 7, burst: 9})

    view = open(conn, tenant)
    eventually(fn -> has_element?(view, "#limit-drift") end, 5_000)
    assert has_element?(view, "#limit-value-b", "b has no override")

    view |> element("#limit-value-a button", "Apply node a's limit to all") |> render_click()
    eventually(fn -> has_element?(view, "#limit-result[data-status=applied]") end, 15_000)

    assert %{"rate" => 7, "source" => "override"} = limit_on(:b, path)
    assert has_element?(view, "#limit-result [data-node=b][data-result=applied]")
    refute has_element?(view, "#limit-result [data-node=a]")
    eventually(fn -> has_element?(view, @in_sync) end, 5_000)
  end

  test "a change on the nodes while the operator edits does not move the form; the banner loads it",
       %{conn: conn, tenant: tenant, path: path} do
    view = open(conn, tenant)
    view |> form("#limit-form", limit: %{"rate" => "77"}) |> render_change()

    for node <- [:a, :b], do: put!(node, path, %{rate: 33, burst: 44})

    eventually(fn -> has_element?(view, "#limit-stale") end, 10_000)
    assert has_element?(view, ~s|#limit-rate[value="77"]|)

    view |> element("#limit-stale button") |> render_click()
    assert has_element?(view, ~s|#limit-rate[value="33"]|)
    refute has_element?(view, "#limit-stale")
  end
end
