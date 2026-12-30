defmodule AnkusaConsole.RoutesTest do
  # The fleet's routes, read from stub nodes passed as `:targets`: the pages
  # and answers (a route one node lacks, a page cut short, a node that fails)
  # are the test's to choose, and every request is recorded.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Routes

  @cred Credential.operator("stub-token")

  defp node(id, port),
    do: %Node{
      id: id,
      label: id,
      scheme: "http",
      host: "127.0.0.1",
      port: port,
      routes_port: port
    }

  # A stub node that records every request (path and query) and answers as
  # `answer` says.
  defp recorded(id, answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[{conn.request_path, conn.query_params} | &1])
        answer.(conn)
      end)

    {node(id, port), fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp route(id, fields \\ []) do
    Map.merge(
      %{
        "id" => id,
        "tenant_id" => "default",
        "source_id" => nil,
        "path" => "/webhooks/#{id}",
        "methods" => ["POST"],
        "enabled" => true,
        "ip_rules" => [],
        "metadata" => %{},
        "revision" => 1,
        "inserted_at" => "2026-12-30T10:00:00Z",
        "updated_at" => "2026-12-30T10:00:00Z"
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  # A node serving the list, a tenant's list and one route from `routes`, in
  # pages of the `limit` asked.
  defp routes_node(id, routes) do
    recorded(id, fn %{request_path: path, query_params: query} ->
      case path do
        "/admin/routes/" <> route_id ->
          case Enum.find(routes, &(&1["id"] == route_id)) do
            nil -> {404, %{"error" => "not_found"}}
            route -> {200, route}
          end

        _list ->
          tenant =
            case path do
              "/v1/tenants/" <> rest -> rest |> String.split("/") |> hd()
              "/admin/routes" -> nil
            end

          size = String.to_integer(query["limit"])

          after_cursor =
            Enum.filter(
              routes,
              &((is_nil(tenant) or &1["tenant_id"] == tenant) and
                  (is_nil(query["cursor"]) or &1["id"] > query["cursor"]))
            )

          {page, rest} = Enum.split(after_cursor, size)
          next = if rest != [], do: List.last(page)["id"]
          {200, %{"routes" => page, "next_cursor" => next}}
      end
    end)
  end

  defp failing_node(id),
    do: recorded(id, fn _conn -> {503, %{"error" => "store_unavailable"}} end)

  defp groups(nodes), do: Enum.map(nodes, &%Group{nodes: [&1]})

  defp page!(nodes, opts \\ []) do
    {:ok, page} = Routes.page(@cred, [targets: groups(nodes), statuses: %{}] ++ opts)
    page
  end

  defp entry(page, id), do: Enum.find(page.entries, &(&1.id == id))

  describe "route_id/1" do
    test "trims and accepts what a node accepts" do
      assert Routes.route_id("  orders-1_x ") == {:ok, "orders-1_x"}
    end

    test "refuses the rest with one sentence" do
      for bad <- ["", "Orders", "-orders", "orders-", "a/b", String.duplicate("a", 65), nil] do
        assert {:error, "A route id is a lowercase slug" <> _} = Routes.route_id(bad)
      end
    end
  end

  describe "page/2" do
    test "asks one page of 100, from the cursor when there is one, never enabled" do
      {a, log} = routes_node("a", [route("orders")])

      page!([a])
      page!([a], cursor: "orders")

      assert [{"/admin/routes", first}, {"/admin/routes", second}] = log.()
      assert first == %{"limit" => "100"}
      assert second == %{"limit" => "100", "cursor" => "orders"}
    end

    test "a route alike on both nodes is in sync, whatever their revisions and times" do
      {a, _} = routes_node("a", [route("orders")])

      {b, _} =
        routes_node("b", [route("orders", revision: 4, updated_at: "2026-12-30T11:00:00Z")])

      assert %{route: %{"path" => "/webhooks/orders"}, convergence: %{status: :in_sync}} =
               entry(page!([a, b]), "orders")
    end

    test "a route one node lacks is drifted, and that node answered none" do
      {a, _} = routes_node("a", [route("drift-demo"), route("orders")])
      {b, _} = routes_node("b", [route("orders")])

      page = page!([a, b])

      assert Enum.map(page.entries, & &1.id) == ["drift-demo", "orders"]

      assert %{route: %{"id" => "drift-demo"}, convergence: %{status: :drifted, values: values}} =
               entry(page, "drift-demo")

      assert [
               %{value: %{"path" => "/webhooks/drift-demo"}, nodes: ["a"]},
               %{value: nil, nodes: ["b"]}
             ] =
               values
    end

    test "a route defined otherwise on each node is drifted, and keeps a definition to show" do
      {a, _} = routes_node("a", [route("orders", enabled: true)])
      {b, _} = routes_node("b", [route("orders", enabled: false)])

      entry = entry(page!([a, b]), "orders")
      assert entry.convergence.status == :drifted
      assert %{"enabled" => true} = entry.route
      assert Routes.enabled?(entry, true)
      assert Routes.enabled?(entry, false)
    end

    test "one group of two nodes is read through its first node and is shared" do
      {a, log_a} = routes_node("a", [route("orders")])
      {b, log_b} = routes_node("b", [route("orders")])

      {:ok, page} =
        Routes.page(@cred, targets: [%Group{nodes: [a, b]}], statuses: %{})

      assert entry(page, "orders").convergence.status == :shared
      assert page.asked == ["a"]
      assert length(log_a.()) == 1
      assert log_b.() == []
    end

    test "a node that does not answer is named, and the routes the others hold are unknown" do
      {a, _} = routes_node("a", [route("orders")])
      {b, _} = failing_node("b")

      page = page!([a, b])

      assert page.asked == ["a", "b"]
      assert [{"b", %Error{kind: :unavailable}}] = page.failed

      assert %{convergence: %{status: :unknown, unanswered: ["b"]}, route: %{"id" => "orders"}} =
               entry(page, "orders")
    end

    test "the merged page stops where the shorter page stops, so nothing is skipped" do
      many = for i <- 1..150, do: route("r#{String.pad_leading("#{i}", 3, "0")}")
      {a, _} = routes_node("a", many)
      {b, _} = routes_node("b", Enum.take_every(many, 2))

      page = page!([a, b])

      assert List.last(page.entries).id == page.next_cursor
      assert page.next_cursor == "r100"
      assert length(page.entries) == 100

      next = page!([a, b], cursor: page.next_cursor)
      assert hd(next.entries).id == "r101"
      assert next.next_cursor == nil
    end

    test "a cursor that is not a route id is refused without a request" do
      {a, log} = routes_node("a", [])

      assert {:error, %Error{kind: :invalid, code: "invalid_filter"}} =
               Routes.page(@cred, cursor: "Not An Id", targets: groups([a]), statuses: %{})

      assert log.() == []
    end

    test "a node that is unreachable is not asked" do
      {a, log} = routes_node("a", [route("orders")])

      {:ok, page} = Routes.page(@cred, targets: groups([a]), statuses: %{"a" => :unreachable})

      assert [{"a", %Error{kind: :unreachable}}] = page.failed
      assert page.entries == []
      assert log.() == []
    end
  end

  describe "for_tenant/4" do
    test "asks the tenant's list, 100 at a time, and holds only its routes" do
      {a, log} =
        routes_node("a", [route("acme-billing", tenant_id: "acme"), route("orders")])

      {:ok, page} = Routes.for_tenant(@cred, "acme", nil, targets: groups([a]), statuses: %{})

      assert Enum.map(page.entries, & &1.id) == ["acme-billing"]
      assert [{"/v1/tenants/acme/routes", %{"limit" => "100"}}] = log.()
    end

    test "a tenant or a cursor a node would refuse is refused without a request" do
      {a, log} = routes_node("a", [])
      opts = [targets: groups([a]), statuses: %{}]

      assert {:error, %Error{kind: :invalid, code: "invalid_tenant"}} =
               Routes.for_tenant(@cred, "a/b", nil, opts)

      assert {:error, %Error{kind: :invalid, code: "invalid_filter"}} =
               Routes.for_tenant(@cred, "acme", "Bad Cursor", opts)

      assert log.() == []
    end
  end

  describe "get/3" do
    test "a route one node lacks names that node, and keeps each node's revision" do
      {a, _} = routes_node("a", [route("drift-demo", revision: 3)])
      {b, _} = routes_node("b", [])

      assert {:ok, detail} =
               Routes.get(@cred, "drift-demo", targets: groups([a, b]), statuses: %{})

      assert detail.convergence.status == :drifted
      assert detail.lacking == ["b"]
      assert detail.route["revision"] == 3

      assert [
               %{group: ["a"], through: "a", answer: {:ok, %{"revision" => 3}}},
               %{group: ["b"], through: "b", answer: :missing}
             ] = detail.nodes
    end

    test "a route alike everywhere is in sync; a shared group of two nodes is shared" do
      {a, _} = routes_node("a", [route("orders", revision: 1)])
      {b, _} = routes_node("b", [route("orders", revision: 2)])

      assert {:ok, %{convergence: %{status: :in_sync}, lacking: []}} =
               Routes.get(@cred, "orders", targets: groups([a, b]), statuses: %{})

      assert {:ok, %{convergence: %{status: :shared}, asked: ["a"]}} =
               Routes.get(@cred, "orders", targets: [%Group{nodes: [a, b]}], statuses: %{})
    end

    test "a route no node has is not found; a fleet that did not answer is its error" do
      {a, _} = routes_node("a", [])
      {b, _} = routes_node("b", [])
      {c, _} = failing_node("c")

      assert {:error, %Error{kind: :not_found}} =
               Routes.get(@cred, "nope", targets: groups([a, b]), statuses: %{})

      assert {:error, %Error{kind: :unavailable, node_id: "c"}} =
               Routes.get(@cred, "nope", targets: groups([c]), statuses: %{})
    end

    test "a node that did not answer leaves the others' answer, and is named" do
      {a, _} = routes_node("a", [route("orders")])
      {c, _} = failing_node("c")

      assert {:ok, %{convergence: %{status: :unknown}, failed: [{"c", %Error{}}], lacking: []}} =
               Routes.get(@cred, "orders", targets: groups([a, c]), statuses: %{})
    end

    test "an id that is not a route id is refused without a request" do
      {a, log} = routes_node("a", [])

      assert {:error, %Error{kind: :invalid, field: "id", status: nil}} =
               Routes.get(@cred, "Bad_ID", targets: groups([a]), statuses: %{})

      assert log.() == []
    end
  end

  describe "storage/1" do
    test "edge nodes by where they keep routes; a node without facts or the edge role is in none" do
      store = {"Ankusa.Routes.Store.Redis", "redis://r:6379", "ns"}

      facts = %{
        "b" => %Facts{roles: ["edge"], routes: :memory},
        "a" => %Facts{roles: ["dispatch", "edge"], routes: :memory},
        "c" => %Facts{roles: ["edge"], routes: {:shared, store}},
        "d" => %Facts{roles: ["edge"], routes: :off},
        "e" => %Facts{roles: ["dispatch"], routes: :memory},
        "f" => nil
      }

      assert Routes.storage(facts) == %{memory: ["a", "b"], shared: ["c"], off: ["d"]}
    end
  end

  test "definition/1 drops what is each node's own" do
    assert Routes.definition(route("orders")) |> Map.keys() |> Enum.sort() ==
             ~w(enabled ip_rules metadata methods path source_id tenant_id)

    assert Routes.definition(nil) == nil
  end
end
