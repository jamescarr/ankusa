defmodule AnkusaConsoleWeb.QuarantineLiveTest do
  # The Quarantine page. An edge node of its own is a stub on a free port,
  # added to the application's node table with a snapshot for one test, so
  # its pen and answers are the test's to choose. A purge or a release also
  # reaches the real nodes a and b of the test fleet: each one the page makes
  # here is filtered by a tenant of the test's own, so they match nothing of
  # anyone else's. One test reads the hooks the real node a holds for a tenant
  # past its quota.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest

  import AnkusaConsole.FleetCase,
    only: [stub_node: 1, fresh: 1, eventually: 2, post_hook: 4, admin: 5]

  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}

  @nodes :ankusa_console_nodes

  @gauges %{
    quarantine_entries: 4,
    quarantine_bytes: 2048,
    quarantine_max_bytes: 1_048_576,
    quarantine_held_hooks: 2
  }

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
      30_000
    )

    {:ok, conn: sign_in(conn)}
  end

  # An edge node of the fleet for this test only, with the pen `gauges` by
  # its metrics, answering every request as `answer` says; every request it is
  # sent is kept, as `{method, query, body}`.
  defp edge_node(answer, opts \\ []) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[{conn.method, conn.query_params, conn.assigns.body} | &1])
        answer.(conn)
      end)

    id = fresh("qrnv")
    node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
    nodes = Fleet.nodes()
    :ets.insert(@nodes, [{:nodes, nodes ++ [node]}, {id, node}])

    on_exit(fn ->
      :ets.insert(@nodes, {:nodes, nodes})
      :ets.delete(@nodes, id)
      Snapshot.delete(id, Snapshot.tables())
    end)

    put_snapshot(
      id,
      Keyword.get(opts, :roles, ~w(dispatch edge)),
      Keyword.get(opts, :gauges, @gauges)
    )

    {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp put_snapshot(id, roles, gauges) do
    snapshot = %{
      Snapshot.new(id, System.system_time(:millisecond))
      | status: :healthy,
        facts: %Facts{instance: id, roles: roles, wal: :disk},
        gauges: gauges
    }

    Snapshot.put(snapshot, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})
  end

  defp entry(n, fields \\ []) do
    Map.merge(
      %{
        "id" => "0190c7a2-0000-7000-8000-#{String.pad_leading(to_string(n), 12, "0")}",
        "class" => "verification",
        "source_id" => "orders",
        "tenant_id" => "acme",
        "received_at" => 1_767_000_000_000 + n,
        "reason" => ":no_match",
        "size" => 2048
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  # A pen: the policy class lists `held`, the verification class `failed`; a
  # purge answers `purged`; a release creates the job it is sent.
  defp pen(failed, held, purged \\ %{"deleted" => 0, "bytes" => 0, "more" => false}) do
    fn conn ->
      case {conn.method, conn.request_path, conn.query_params["class"]} do
        {"GET", "/v1/quarantine", "policy"} -> {200, %{"entries" => held}}
        {"GET", "/v1/quarantine", _verification} -> {200, %{"entries" => failed}}
        {"DELETE", "/v1/quarantine", _class} -> {200, purged}
        {"POST", "/v1/replays", _} -> created(conn)
      end
    end
  end

  defp created(conn) do
    body = JSON.decode!(conn.assigns.body)
    {202, Map.merge(body, %{"id" => body["job_id"], "state" => "running"})}
  end

  defp gets(log), do: for({"GET", query, _body} <- log.(), do: query)
  defp deletes(log), do: for({"DELETE", query, _body} <- log.(), do: query)

  defp loaded(view) do
    render_async(view, 10_000)
    view
  end

  test "a tab per edge node with its count and its pen, the classes, the table and the panel",
       %{conn: conn} do
    failed = [entry(2), entry(1, tenant_id: "globex", source_id: "billing")]
    held = [entry(3, class: "policy", reason: "quota_exceeded")]
    {node, _log} = edge_node(pen(failed, held))

    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: node.id]}")
    loaded(view)

    assert has_element?(
             view,
             ~s|#quarantine-tab-#{node.id}[aria-current="page"] [data-count]|,
             "4"
           )

    assert has_element?(view, "#quarantine-tab-a")
    assert has_element?(view, "#quarantine-pen-entries", "4")
    assert has_element?(view, "#quarantine-pen-bytes", "1.0 MiB")
    assert has_element?(view, "#quarantine-pen-held", "2")
    assert has_element?(view, ~s|#quarantine-class-verification[aria-current="page"]|)
    assert has_element?(view, "#quarantine-class-sentence", "failed verification")
    assert has_element?(view, "#quarantine-count", "2 hooks read on #{node.id}, newest first.")

    row = "#hook-#{entry(2)["id"]}"

    for text <- ["acme", "orders", ":no_match", "2.0 KiB"],
        do: assert(has_element?(view, row, text))

    assert has_element?(view, "#hook-#{entry(1)["id"]}", "globex")

    view |> element(row) |> render_click()
    assert_patch(view, ~p"/quarantine?#{[node: node.id, entry: entry(2)["id"]]}")
    assert has_element?(view, "#quarantine-entry-reason", ":no_match")
    assert has_element?(view, "#quarantine-entry-body", "Bodies are never returned")
    assert has_element?(view, ~s|#quarantine-entry a[href="/tenants/acme"]|)
    assert has_element?(view, "#quarantine-purge-entry")

    view |> element("#quarantine-class-policy") |> render_click()
    assert_patch(view, ~p"/quarantine?#{[class: "policy", node: node.id]}")
    loaded(view)

    assert has_element?(view, ~s|#quarantine-tab-#{node.id} [data-count]|, "2")
    assert has_element?(view, "#hook-#{entry(3)["id"]}", "Past its quota")
    assert has_element?(view, "#quarantine-reason")
  end

  test "the policy class asks the node for the tenant and reason; verification narrows itself",
       %{conn: conn} do
    {node, log} = edge_node(pen([entry(1, tenant_id: "globex")], []))

    {:ok, view, _html} =
      live(
        conn,
        ~p"/quarantine?#{[class: "policy", node: node.id, tenant: "acme", reason: "suspended"]}"
      )

    loaded(view)

    assert List.last(gets(log)) == %{
             "class" => "policy",
             "limit" => "100",
             "tenant" => "acme",
             "reason" => "suspended"
           }

    refute has_element?(view, "#quarantine-narrowed-tenant")
    assert has_element?(view, "#quarantine-none", "matches these filters")

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[node: node.id, tenant: "acme", reason: "x"]}")

    loaded(view)

    assert List.last(gets(log)) == %{"class" => "verification", "limit" => "100"}
    assert has_element?(view, "#quarantine-narrowed-tenant", "applies to the 1 read")
    assert has_element?(view, "#quarantine-count", "0 match the filters")
    refute has_element?(view, "#quarantine-reason")
  end

  test "a list as long as its limit says older ones may follow, and shows more", %{conn: conn} do
    {node, log} = edge_node(pen(for(n <- 1..100, do: entry(n)), []))

    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: node.id]}")
    loaded(view)

    assert has_element?(view, "#quarantine-full", "newest 100")
    view |> element("#quarantine-limit-500") |> render_click()
    assert_patch(view, ~p"/quarantine?#{[node: node.id, limit: "500"]}")
    loaded(view)

    assert List.last(gets(log)) == %{"class" => "verification", "limit" => "500"}
    refute has_element?(view, "#quarantine-full")
  end

  test "Purge asks first, says what each node deleted, and purges again where more remain",
       %{conn: conn} do
    tenant = fresh("qrnv-t")

    {node, log} =
      edge_node(pen([], [], %{"deleted" => 1000, "bytes" => 4096, "more" => false}))

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[class: "policy", node: node.id, tenant: tenant]}")

    loaded(view)

    assert has_element?(
             view,
             "#quarantine-purge-words",
             "the hooks held for tenant #{tenant}"
           )

    assert has_element?(
             view,
             "dialog#quarantine-purge-confirm button.btn-error",
             "Purge on 3 nodes"
           )

    view |> element("dialog#quarantine-purge-confirm button.btn-error") |> render_click()
    eventually(fn -> has_element?(view, "#quarantine-result") end, 15_000)

    assert deletes(log) == [%{"class" => "policy", "limit" => "1000", "tenant" => tenant}]

    assert has_element?(
             view,
             ~s|#quarantine-purged [data-node="#{node.id}"]|,
             "1000 hooks deleted"
           )

    assert has_element?(view, ~s|#quarantine-purged [data-node="#{node.id}"]|, "More may remain.")
    assert has_element?(view, ~s|#quarantine-purged [data-node="a"]|, "None matched.")
    assert has_element?(view, "#quarantine-purge-again", "Purge again on #{node.id}")

    view |> element("#quarantine-purge-again") |> render_click()
    eventually(fn -> length(deletes(log)) == 2 end, 15_000)
    eventually(fn -> has_element?(view, "#quarantine-result") end, 15_000)
    refute has_element?(view, ~s|#quarantine-purged [data-node="a"]|)
  end

  test "Purge this hook deletes it by id on its node alone", %{conn: conn} do
    held = [entry(7, class: "policy", reason: "quota_exceeded")]
    {node, log} = edge_node(pen([], held, %{"deleted" => 1, "bytes" => 2048, "more" => false}))

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[class: "policy", node: node.id, entry: entry(7)["id"]]}")

    loaded(view)

    view |> element("dialog#quarantine-purge-entry-confirm button.btn-error") |> render_click()
    eventually(fn -> has_element?(view, "#quarantine-result") end, 15_000)

    assert deletes(log) == [%{"class" => "policy", "limit" => "1000", "id" => entry(7)["id"]}]
    assert has_element?(view, ~s|#quarantine-purged [data-node="#{node.id}"]|, "1 hook deleted")
    refute has_element?(view, ~s|#quarantine-purged [data-node="a"]|)
  end

  test "Release names the nodes it runs on, then starts one job and opens it", %{conn: conn} do
    tenant = fresh("qrnv-t")
    {node, log} = edge_node(pen([], []))

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[class: "policy", node: node.id, tenant: tenant]}")

    loaded(view)

    view |> element("#quarantine-release") |> render_click()
    assert has_element?(view, "#quarantine-release-review", "for tenant #{tenant}")
    assert has_element?(view, "#quarantine-release-nodes", node.id)
    assert has_element?(view, "#quarantine-release-start", "on 3 nodes")

    view |> element("#quarantine-release-start") |> render_click()
    {path, _flash} = assert_redirect(view, 15_000)

    assert [{"POST", _query, body}] = for({"POST", _, _} = post <- log.(), do: post)
    sent = JSON.decode!(body)
    assert path == "/replays?job=#{sent["job_id"]}"

    assert Map.delete(sent, "job_id") == %{
             "kind" => "quarantine",
             "class" => "policy",
             "tenant" => tenant
           }
  end

  test "an edge node without the dispatch role cannot release its own pen", %{conn: conn} do
    {node, _log} = edge_node(pen([], []), roles: ~w(edge))

    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: node.id]}")
    loaded(view)

    assert has_element?(view, "#quarantine-no-release", "does not run the dispatch role")
    refute has_element?(view, "#quarantine-release")
  end

  test "a change shows the changed banner without reading; after its own write it reads itself",
       %{conn: conn} do
    tenant = fresh("qrnv-t")
    {node, log} = edge_node(pen([entry(1)], []))

    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: node.id, tenant: tenant]}")
    loaded(view)
    assert length(gets(log)) == 1

    send(view.pid, {:changed, :quarantine, "some-other-node"})
    send(view.pid, {:changed, :quarantine, node.id})
    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    assert length(gets(log)) == 1

    view |> element("#quarantine-changed button", "Reload") |> render_click()
    loaded(view)
    assert length(gets(log)) == 2

    # Its count moving, by its metrics, is a change too.
    put_snapshot(node.id, ~w(dispatch edge), %{@gauges | quarantine_entries: 5})
    assert eventually(fn -> has_element?(view, ~s|[data-banner="changed"]|) end, 3_000)
    assert has_element?(view, "#quarantine-tab-#{node.id} [data-count]", "5")

    view |> element("dialog#quarantine-purge-confirm button.btn-error") |> render_click()
    eventually(fn -> has_element?(view, "#quarantine-result") end, 15_000)
    eventually(fn -> length(gets(log)) == 3 end, 5_000)
    refute has_element?(view, ~s|[data-banner="changed"]|)

    send(view.pid, {:changed, :quarantine, :all})
    eventually(fn -> length(gets(log)) == 4 end, 5_000)
    refute has_element?(view, ~s|[data-banner="changed"]|)
  end

  test "what the node refuses, or the console does, is said in words", %{conn: conn} do
    {node, _log} =
      edge_node(fn _conn -> {403, %{"error" => "forbidden", "scope" => "quarantine:read"}} end)

    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: node.id, entry: "some-hook"]}")
    loaded(view)
    assert has_element?(view, "#quarantine-error", "This token lacks quarantine:read.")
    assert has_element?(view, "#quarantine-entry-unread", "could not be read")

    {node, log} = edge_node(pen([], []))

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[class: "policy", node: node.id, tenant: "not a tenant"]}")

    loaded(view)
    assert has_element?(view, "#quarantine-error", "refused the filter tenant")
    assert gets(log) == []
  end

  test "a node that is not an edge node of the fleet is said so", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/quarantine?#{[node: "nope"]}")

    assert has_element?(view, "#quarantine-no-node", "nope")
    assert has_element?(view, ~s|#quarantine-no-node a[href="/quarantine"]|)
    refute has_element?(view, "#quarantine-list")
  end

  test "the hooks node a holds for a tenant past its quota are on its policy tab, not b's",
       %{conn: conn} do
    tenant = fresh("qrnv-t")
    limit = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}}
    assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: limit).status == 200

    on_exit(fn ->
      admin(:a, :alice, :delete, "/v1/quarantine", params: [class: "policy", tenant: tenant])
      admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit", [])
    end)

    assert [201, 202, 202] = for(n <- 1..3, do: post_hook(:a, tenant, "orders", %{n: n}).status)

    {:ok, view, _html} =
      live(conn, ~p"/quarantine?#{[class: "policy", node: "a", tenant: tenant]}")

    loaded(view)

    rows =
      view
      |> render()
      |> LazyHTML.from_fragment()
      |> LazyHTML.query("#quarantined tr[id^=hook-]")

    assert Enum.count(rows) == 2
    assert has_element?(view, "#quarantined", "Past its quota")

    view |> element("#quarantine-tab-b") |> render_click()
    assert_patch(view, ~p"/quarantine?#{[class: "policy", node: "b", tenant: tenant]}")
    loaded(view)
    assert has_element?(view, "#quarantine-none", "No hook held on b matches these filters.")
  end

  test "a token the fleet no longer accepts ends the session", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn, "a-token-no-node-knows"), ~p"/quarantine?node=a")
    assert_redirect(view, "/sign-in", 10_000)
  end
end
