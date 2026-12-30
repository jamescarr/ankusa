# RTE-1: the fleet's routes across its nodes. Every page of the routes is
# walked in id order with the four seed routes among them: `orders`, alike on
# both nodes, is in sync, and `drift-demo`, on node a only, is drifted, its
# detail naming node b as lacking it. A route made through both nodes' APIs
# for a tenant of the case's own is the one route of that tenant's list. Two
# stub nodes passed as the targets record what a list asks: never more than
# 100 routes, never `enabled`. A route id no node has is not found. The
# case's route is deleted whatever happens.

fn ->
  alias AnkusaConsole.{Credential, Fleet, Routes}
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group

  alice = Credential.operator(Drill.token(:alice))
  seeded = ~w(acme-billing dead drift-demo orders)

  Drill.eventually(
    fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
    10_000
  )

  tenant = Drill.fresh("rl")
  route_id = Drill.fresh("rl")

  # Every page, in order.
  walk = fn walk, cursor, acc, pages ->
    {:ok, page} = Routes.page(alice, cursor: cursor)

    if page.failed != [], do: raise("#{inspect(page.failed)} did not answer")

    acc = Enum.reverse(page.entries, acc)

    if page.next_cursor && pages < 200,
      do: walk.(walk, page.next_cursor, acc, pages + 1),
      else: Enum.reverse(acc)
  end

  # Two stub nodes that record each list request's query.
  {:ok, seen} = Agent.start_link(fn -> [] end)

  stub = fn ->
    %{port: port} =
      Drill.stub_node(fn conn ->
        Agent.update(seen, &[conn.query_params | &1])
        {200, %{routes: [], next_cursor: nil}}
      end)

    %Group{
      nodes: [
        %Node{
          id: "stub-#{port}",
          label: "stub",
          scheme: "http",
          host: "127.0.0.1",
          port: port,
          routes_port: port
        }
      ]
    }
  end

  try do
    for node <- Drill.nodes() do
      %{status: 200} =
        Drill.routes(node, :alice, :put, "/admin/routes/#{route_id}",
          json: %{tenant_id: tenant, path: "/webhooks/#{tenant}/plain"}
        )
    end

    entries = walk.(walk, nil, [], 0)
    ids = Enum.map(entries, & &1.id)
    by_id = Map.new(entries, &{&1.id, &1})
    status = fn id -> get_in(by_id, [id, :convergence, Access.key(:status)]) end

    {:ok, drift} = Routes.get(alice, "drift-demo")
    {:ok, tenant_page} = Routes.for_tenant(alice, tenant, nil)

    targets = [stub.(), stub.()]
    {:ok, _} = Routes.page(alice, targets: targets, statuses: %{})
    {:ok, _} = Routes.page(alice, cursor: "orders", targets: targets, statuses: %{})
    {:ok, _} = Routes.for_tenant(alice, tenant, nil, targets: targets, statuses: %{})
    queries = Agent.get(seen, & &1)
    limit_max = queries |> Enum.map(&String.to_integer(&1["limit"])) |> Enum.max()
    enabled_sent = Enum.any?(queries, &Map.has_key?(&1, "enabled"))

    unknown = Routes.get(alice, Drill.fresh("rl-none"))
    contains = Enum.count(seeded, &(&1 in ids))
    sorted = ids == ids |> Enum.uniq() |> Enum.sort()

    checks = [
      {contains == 4, "the walk lacks #{inspect(Enum.reject(seeded, &(&1 in ids)))}"},
      {sorted, "the walk is not in id order, or repeats a route"},
      {status.("orders") == :in_sync, "orders is #{inspect(status.("orders"))}"},
      {status.("drift-demo") == :drifted, "drift-demo is #{inspect(status.("drift-demo"))}"},
      {drift.lacking == ["b"],
       "drift-demo's detail names #{inspect(drift.lacking)} as lacking it"},
      {Enum.map(tenant_page.entries, & &1.id) == [route_id],
       "#{tenant}'s routes are #{inspect(Enum.map(tenant_page.entries, & &1.id))}"},
      {Enum.all?(tenant_page.entries, &(&1.route["tenant_id"] == tenant)),
       "#{tenant}'s list holds another tenant's route"},
      {length(queries) == 6, "the stub nodes saw #{length(queries)} list requests, not 6"},
      {limit_max <= 100, "a list asked a node for #{limit_max} routes"},
      {not enabled_sent, "a list sent enabled"},
      {match?({:error, %{kind: :not_found}}, unknown), "an unknown id read #{inspect(unknown)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         sorted: sorted,
         contains: contains,
         both: status.("orders"),
         a_only: status.("drift-demo"),
         lacking: drift.lacking,
         tenant_routes: length(tenant_page.entries),
         limit_max: limit_max,
         enabled_param_sent: enabled_sent,
         unknown: elem(unknown, 1).kind}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes(),
        do: Drill.routes(node, :alice, :delete, "/admin/routes/#{route_id}")
  end
end
