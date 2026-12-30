# TEN-1: the lists of tenants the nodes can give. Overrides written to the
# nodes' APIs (one on node a only, one alike on both, one with other numbers
# on each, and 101 more on node a) are walked page by page in name order with
# the seeded tenants among them, the first drifted and the second in sync; a
# page started at the case's prefix has a next cursor. A tenant suspended on
# node a is under the recent suspensions and one suspended then resumed is
# not. Two stub nodes holding the same tenant's suspension show one usage
# request per tenant confirms it. A tenant sending hooks becomes one of the
# busiest. Everything the case writes is removed again.

fn ->
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Facts, Node}
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Tenants.Directory

  alice = Credential.operator(Drill.token(:alice))

  Drill.eventually(
    fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
    10_000
  )

  base = Drill.fresh("tl")
  a_only = base <> "-a"
  both = base <> "-b"
  differ = base <> "-c"
  paged = for i <- 1..101, do: "#{base}-p#{String.pad_leading("#{i}", 3, "0")}"
  suspended = Drill.fresh("tl-s")
  resumed = Drill.fresh("tl-r")
  busy = Drill.fresh("tl-busy")

  put = fn node, tenant, rate ->
    %{status: 200} =
      Drill.admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit",
        json: %{rate: rate, burst: rate * 2}
      )
  end

  bulk = fn node, tenants, limit ->
    %{status: 200} =
      Drill.admin(node, :alice, :put, "/v1/rate-limits",
        json: %{tenants: Map.new(tenants, &{&1, limit})}
      )
  end

  suspend = fn tenant ->
    %{status: 200} =
      Drill.admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension",
        json: %{mode: "reject", reason: "tenant_lists drill"}
      )
  end

  try do
    put.(:a, a_only, 120)
    put.(:a, both, 60)
    put.(:b, both, 60)
    put.(:a, differ, 10)
    put.(:b, differ, 20)
    bulk.(:a, paged, %{rate: 7, burst: 7})

    # A page from the case's prefix: 104 of its tenants follow on node a.
    {:ok, from_base} = Directory.limits_page(alice, base)

    # Every page, in order.
    walk = fn walk, cursor, acc, pages ->
      {:ok, page} = Directory.limits_page(alice, cursor)
      acc = Enum.reverse(page.entries, acc)

      if page.next_cursor && pages < 200,
        do: walk.(walk, page.next_cursor, acc, pages + 1),
        else: {Enum.reverse(acc), pages + 1}
    end

    {entries, pages} = walk.(walk, nil, [], 0)
    keys = Enum.map(entries, & &1.tenant)
    by_tenant = Map.new(entries, &{&1.tenant, &1})
    wanted = ["acme", "globex", "initech", a_only, both, differ]
    status = fn tenant -> get_in(by_tenant, [tenant, :convergence, Access.key(:status)]) end

    # Recent suspensions.
    suspend.(suspended)
    suspend.(resumed)

    %{status: resumed_status} =
      Drill.admin(:a, :alice, :delete, "/v1/tenants/#{resumed}/suspension")

    recent = Directory.recent_suspensions(alice)
    listed = Enum.map(recent.entries, & &1.tenant)

    # One usage request per tenant: "dup" is suspended on both stub nodes.
    {:ok, counts} = Agent.start_link(fn -> %{} end)
    iso = fn s -> DateTime.to_iso8601(DateTime.from_unix!(1_800_000_000 + s)) end

    row = fn seq, tenant, at ->
      %{
        "seq" => seq,
        "at" => iso.(at),
        "action" => "tenant.suspend",
        "tenant" => tenant,
        "result" => "ok",
        "detail" => %{"mode" => "reject"}
      }
    end

    trail = fn rows ->
      %{port: port} =
        Drill.stub_node(fn
          %{request_path: "/v1/audit", query_params: %{"action" => "tenant.suspend"}} ->
            {200, %{entries: rows, next_cursor: nil}}

          %{request_path: "/v1/audit"} ->
            {200, %{entries: [], next_cursor: nil}}

          %{request_path: "/v1/tenants/" <> rest} ->
            tenant = rest |> String.split("/") |> hd()
            Agent.update(counts, &Map.update(&1, tenant, 1, fn n -> n + 1 end))
            {200, %{tenant: tenant, suspension: %{mode: "reject", reason: nil, since: iso.(0)}}}
        end)

      %Group{
        nodes: [
          %Node{id: "stub-#{port}", label: "stub", scheme: "http", host: "127.0.0.1", port: port}
        ]
      }
    end

    stubbed =
      Directory.recent_suspensions(alice,
        targets: [trail.([row.(5, "dup", 10), row.(6, "solo", 11)]), trail.([row.(3, "dup", 20)])],
        statuses: %{}
      )

    per_tenant = counts |> Agent.get(& &1) |> Map.values() |> Enum.uniq()

    # A tenant sending hooks is among the busiest once a scrape has its rate.
    busiest_has =
      try do
        Drill.eventually(
          fn ->
            Drill.post_hook(:a, busy, "orders", %{tenant: busy})
            Fleet.poke(["a"], :metrics)
            Process.sleep(1_000)
            Enum.any?(Directory.busiest(), &(&1.tenant == busy))
          end,
          60_000
        )
      rescue
        _timeout -> false
      end

    bad_id = match?({:error, _sentence}, Directory.tenant_id("no/such tenant"))

    checks = [
      {Enum.all?(wanted, &(&1 in keys)),
       "the walk of #{pages} pages lacks #{inspect(Enum.reject(wanted, &(&1 in keys)))}"},
      {keys == keys |> Enum.uniq() |> Enum.sort(),
       "the walk is not in order, or repeats a tenant"},
      {status.(a_only) == :drifted, "#{a_only}, on node a only, is #{inspect(status.(a_only))}"},
      {status.(both) == :in_sync, "#{both}, alike on both, is #{inspect(status.(both))}"},
      {status.(differ) == :drifted, "#{differ}, other numbers, is #{inspect(status.(differ))}"},
      {from_base.next_cursor != nil, "a page from #{base} has no next cursor"},
      {resumed_status in [200, 204], "resuming #{resumed} answered #{resumed_status}"},
      {suspended in listed,
       "#{suspended} is not under the recent suspensions: #{inspect(listed)}"},
      {resumed not in listed, "#{resumed}, resumed, is still listed"},
      {match?(%{entries: [%{tenant: "dup", nodes: [_, _]}, %{tenant: "solo"}]}, stubbed),
       "the stub nodes' suspensions read #{inspect(stubbed.entries)}"},
      {per_tenant == [1], "the usage requests per tenant were #{inspect(per_tenant)}"},
      {busiest_has, "#{busy} did not become one of the busiest within 60 s"},
      {bad_id, "a tenant id with a slash and a space was accepted"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         contains_all: Enum.count(wanted, &(&1 in keys)),
         sorted: keys == keys |> Enum.uniq() |> Enum.sort(),
         a_only: status.(a_only),
         both: status.(both),
         next_cursor: if(from_base.next_cursor, do: "present", else: "missing"),
         suspended_listed: suspended in listed,
         resumed_listed: resumed in listed,
         confirm_requests_per_tenant: hd(per_tenant),
         busiest_has: busiest_has,
         bad_id: if(bad_id, do: "refused", else: "accepted")}

      {false, why} ->
        {:error, why}
    end
  after
    bulk.(:a, [a_only, both, differ | paged], nil)
    bulk.(:b, [both, differ], nil)
    Drill.admin(:a, :alice, :delete, "/v1/tenants/#{suspended}/suspension")
    Drill.admin(:a, :alice, :delete, "/v1/tenants/#{resumed}/suspension")
  end
end
