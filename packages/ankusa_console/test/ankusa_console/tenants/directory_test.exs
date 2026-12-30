defmodule AnkusaConsole.Tenants.DirectoryTest do
  # The lists of tenants a fleet can give, read from stub nodes passed as
  # `:targets`: the answers (a page cut short, a node that lacks a tenant, a
  # trail of suspensions and resumes) are the test's to choose.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Tenants.Directory

  @cred Credential.operator("stub-token")
  @default %{"rate" => 50, "burst" => 100}

  defp node(id, port),
    do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}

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

  defp limit(tenant, rate, source \\ "override"),
    do: %{"tenant" => tenant, "rate" => rate, "burst" => rate * 2, "source" => source}

  # A node serving `GET /v1/rate-limits` from `tenants`, pages of `limit`.
  defp limits_node(id, tenants, default \\ @default) do
    recorded(id, fn %{request_path: "/v1/rate-limits", query_params: query} ->
      size = String.to_integer(query["limit"])

      after_cursor =
        Enum.filter(tenants, &(is_nil(query["cursor"]) or &1["tenant"] > query["cursor"]))

      {page, rest} = Enum.split(after_cursor, size)
      next = if rest != [], do: List.last(page)["tenant"]
      {200, %{"default" => default, "tenants" => page, "next_cursor" => next}}
    end)
  end

  defp groups(nodes), do: Enum.map(nodes, &%Group{nodes: [&1]})

  defp page!(nodes_or_groups, cursor \\ nil) do
    groups =
      Enum.map(nodes_or_groups, fn
        %Group{} = group -> group
        %Node{} = node -> %Group{nodes: [node]}
      end)

    {:ok, page} = Directory.limits_page(@cred, cursor, targets: groups, statuses: %{})
    page
  end

  defp entry(page, tenant), do: Enum.find(page.entries, &(&1.tenant == tenant))

  describe "tenant_id/1" do
    test "trims and accepts what a node accepts" do
      assert Directory.tenant_id("  acme_1-x ") == {:ok, "acme_1-x"}
    end

    test "refuses the rest with one sentence" do
      for bad <- ["", "   ", String.duplicate("a", 65), "a/b", "a b", nil] do
        assert {:error, "A tenant id is 1 to 64 letters, digits, hyphens or underscores."} =
                 Directory.tenant_id(bad)
      end
    end
  end

  describe "limits_page/3" do
    test "asks one page of 100, from the cursor when there is one" do
      {a, log} = limits_node("a", [limit("acme", 10)])

      page!([a])
      page!([a], "acme")

      assert [{"/v1/rate-limits", first}, {"/v1/rate-limits", second}] = log.()
      assert first == %{"limit" => "100"}
      assert second == %{"limit" => "100", "cursor" => "acme"}
    end

    test "a tenant alike on both nodes is in sync and carries its limit" do
      {a, _} = limits_node("a", [limit("acme", 10)])
      {b, _} = limits_node("b", [limit("acme", 10)])

      assert %{tenant: "acme", limit: %{"rate" => 10, "source" => "override"} = limit} =
               entry = entry(page!([a, b]), "acme")

      refute Map.has_key?(limit, "tenant")
      assert entry.convergence.status == :in_sync
    end

    test "a tenant one node lacks, or with other numbers, is drifted and names each node" do
      {a, _} = limits_node("a", [limit("acme", 10), limit("globex", 10)])
      {b, _} = limits_node("b", [limit("globex", 20)])

      page = page!([a, b])

      assert %{limit: nil, convergence: %{status: :drifted, values: values}} = entry(page, "acme")
      assert [%{value: %{"rate" => 10}, nodes: ["a"]}, %{value: nil, nodes: ["b"]}] = values

      assert %{limit: nil, convergence: %{status: :drifted}} = entry(page, "globex")
    end

    test "the same numbers from an override and from the config file are in sync" do
      {a, _} = limits_node("a", [limit("acme", 10, "override")])
      {b, _} = limits_node("b", [limit("acme", 10, "config")])

      assert %{convergence: %{status: :in_sync}} = entry(page!([a, b]), "acme")
    end

    test "the merged page stops where the shorter page stops, and says where to go on" do
      many = for i <- 1..150, do: limit("t#{String.pad_leading("#{i}", 3, "0")}", 1)
      {a, _} = limits_node("a", many)
      {b, _} = limits_node("b", Enum.take(many, 30))

      page = page!([a, b])

      assert length(page.entries) == 100
      assert page.next_cursor == "t100"
      assert %{convergence: %{status: :in_sync}} = entry(page, "t030")
      assert %{convergence: %{status: :drifted}} = entry(page, "t031")
    end

    test "a group of several nodes is asked through one of them and is shared" do
      {a, log_a} = limits_node("a", [limit("acme", 10)])
      {b, log_b} = limits_node("b", [limit("acme", 10)])

      page = page!([%Group{nodes: [a, b]}])

      assert %{convergence: %{status: :shared}} = entry(page, "acme")
      assert page.asked == ["a"]
      assert length(log_a.()) + length(log_b.()) == 1
    end

    test "a node that does not answer is in failed, and what the rest agree on is unknown" do
      {a, _} = limits_node("a", [limit("acme", 10)])
      {b, _} = recorded("b", fn _conn -> {500, %{"error" => "store_unavailable"}} end)

      {c, _} =
        recorded("c", fn _conn ->
          {403, %{"error" => "forbidden", "scope" => "rate_limits:read"}}
        end)

      page = page!([a, b, c])

      assert %{convergence: %{status: :unknown, unanswered: ["b", "c"]}} = entry(page, "acme")
      assert [{"b", %{kind: :unavailable}}, {"c", %{kind: :forbidden}}] = page.failed
      assert page.asked == ["a", "b", "c"]
    end

    test "a node without the edge role holds no limits and is left out" do
      {a, _} = limits_node("a", [limit("acme", 10)])

      {b, _} =
        recorded("b", fn _conn ->
          {409, %{"error" => "role_not_enabled", "role" => "edge"}}
        end)

      page = page!([a, b])

      assert %{convergence: %{status: :in_sync}} = entry(page, "acme")
      assert page.asked == ["a"]
      assert page.failed == []
    end

    test "the nodes' default limits are compared" do
      {a, _} = limits_node("a", [], @default)
      {b, _} = limits_node("b", [], @default)
      {c, _} = limits_node("c", [], %{"rate" => 5, "burst" => 5})

      assert %{default: %{status: :in_sync, values: [%{value: @default}]}} = page!([a, b])
      assert %{default: %{status: :drifted}} = page!([a, c])
    end

    test "a cursor that is not a tenant id is refused without a request" do
      {a, log} = limits_node("a", [])

      assert {:error, %{kind: :invalid, code: "invalid_filter"}} =
               Directory.limits_page(@cred, "a b", targets: groups([a]), statuses: %{})

      assert log.() == []
    end

    test "no group is an empty page that asked nobody" do
      assert %{entries: [], asked: [], failed: [], next_cursor: nil} = page!([])
    end
  end

  describe "merge_busiest/1" do
    defp top(tenant, pending, inflight \\ 0, rate \\ 0.0),
      do: %{tenant: tenant, pending: pending, inflight: inflight, ingest_rate: rate}

    test "sums each tenant over the nodes that list it, and names them" do
      assert [
               %{tenant: "acme", pending: 7, inflight: 3, ingest_rate: 1.5, nodes: ["a", "b"]},
               %{tenant: "globex", pending: 1, nodes: ["b"]}
             ] =
               Directory.merge_busiest([
                 {"b", [top("acme", 5, 1, 0.5), top("globex", 1)]},
                 {"a", [top("acme", 2, 2, 1.0)]}
               ])
    end

    test "keeps 20, the first of each ranking among them, and never a tenant with nothing" do
      pending = for i <- 1..30, do: top("p#{i}", 100 + i)

      busy =
        Directory.merge_busiest([
          {"a", pending ++ [top("flight", 0, 1), top("fast", 0, 0, 0.1), top("idle", 0)]}
        ])

      tenants = Enum.map(busy, & &1.tenant)
      assert length(busy) == 20
      assert "p30" in tenants
      assert "flight" in tenants
      assert "fast" in tenants
      refute "idle" in tenants
    end

    test "busiest/0 reads the snapshots" do
      assert is_list(Directory.busiest())
    end
  end

  describe "recent_suspensions/2" do
    defp row(seq, action, tenant, at_s, extra \\ %{}) do
      Map.merge(
        %{
          "seq" => seq,
          "at" => DateTime.to_iso8601(DateTime.from_unix!(1_800_000_000 + at_s)),
          "action" => action,
          "tenant" => tenant,
          "resource" => tenant,
          "actor" => "alice",
          "result" => "ok",
          "detail" =>
            if(action == "tenant.suspend", do: %{"mode" => "reject", "reason" => "r#{seq}"})
        },
        extra
      )
    end

    # A node serving its audit rows by action, and a tenant's usage from
    # `usage` (a function of the tenant).
    defp trail_node(id, rows, usage \\ &suspended_usage/1) do
      recorded(id, fn
        %{request_path: "/v1/audit", query_params: %{"action" => action}} ->
          {200,
           %{"entries" => Enum.filter(rows, &(&1["action"] == action)), "next_cursor" => nil}}

        %{request_path: "/v1/tenants/" <> rest} ->
          tenant = rest |> String.split("/") |> hd()
          usage.(tenant)
      end)
    end

    defp suspended_usage(tenant) do
      {200,
       %{
         "tenant" => tenant,
         "suspension" => %{
           "mode" => "quarantine",
           "reason" => "from usage",
           "since" => "2027-01-01T00:00:00Z"
         }
       }}
    end

    defp usages(log), do: for({"/v1/tenants/" <> _ = path, _q} <- log.(), do: path)

    defp suspensions(nodes, opts \\ []),
      do: Directory.recent_suspensions(@cred, [targets: groups(nodes), statuses: %{}] ++ opts)

    test "two audit requests per node, the tenants whose latest row is a suspension, confirmed" do
      rows = [
        row(1, "tenant.suspend", "acme", 1),
        row(2, "tenant.suspend", "globex", 2),
        row(3, "tenant.resume", "globex", 3),
        row(4, "tenant.resume", "initech", 4),
        row(5, "tenant.suspend", "initech", 5),
        row(6, "tenant.suspend", "failed", 6, %{"result" => "error"})
      ]

      {a, log} = trail_node("a", rows)

      assert %{entries: entries, asked: ["a"], failed: [], truncated: false} = suspensions([a])

      assert [
               %{tenant: "initech", node_id: "a", confirmed: true, mode: "quarantine"},
               %{
                 tenant: "acme",
                 confirmed: true,
                 reason: "from usage",
                 since: "2027-01-01T00:00:00Z",
                 actor: "alice"
               }
             ] = entries

      audits = for {"/v1/audit", query} <- log.(), do: query

      assert Enum.sort_by(audits, & &1["action"]) == [
               %{"action" => "tenant.resume", "limit" => "100"},
               %{"action" => "tenant.suspend", "limit" => "100"}
             ]

      assert Enum.sort(usages(log)) == ["/v1/tenants/acme/usage", "/v1/tenants/initech/usage"]
    end

    test "one tenant on two nodes is confirmed once, on the node with its latest row" do
      {a, log_a} = trail_node("a", [row(1, "tenant.suspend", "acme", 10)])
      {b, log_b} = trail_node("b", [row(7, "tenant.suspend", "acme", 20)])

      assert %{entries: [%{tenant: "acme", node_id: "b", nodes: ["a", "b"]}]} =
               suspensions([a, b])

      assert usages(log_a) == []
      assert usages(log_b) == ["/v1/tenants/acme/usage"]
    end

    test "a tenant its node says is not suspended is dropped" do
      {a, _} =
        trail_node("a", [row(1, "tenant.suspend", "acme", 1)], fn tenant ->
          {200, %{"tenant" => tenant, "suspension" => nil}}
        end)

      assert %{entries: []} = suspensions([a])
    end

    test "a tenant its node did not confirm is listed as not confirmed, from its row" do
      {a, _} =
        trail_node("a", [row(3, "tenant.suspend", "acme", 1)], fn _tenant ->
          {500, %{"error" => "store_unavailable"}}
        end)

      assert %{entries: [%{tenant: "acme", confirmed: false, mode: "reject", reason: "r3"}]} =
               suspensions([a])
    end

    test "50 at most, the most recent, confirmed eight at a time" do
      rows = for i <- 1..60, do: row(i, "tenant.suspend", "t#{i}", i)
      {:ok, gauge} = Agent.start_link(fn -> %{now: 0, max: 0} end)

      {a, log} =
        trail_node("a", rows, fn tenant ->
          Agent.update(gauge, &%{now: &1.now + 1, max: max(&1.max, &1.now + 1)})
          Process.sleep(20)
          Agent.update(gauge, &%{&1 | now: &1.now - 1})
          suspended_usage(tenant)
        end)

      assert %{entries: entries, truncated: true} = suspensions([a])
      assert length(entries) == 50
      assert hd(entries).tenant == "t60"
      assert length(usages(log)) == 50
      assert Agent.get(gauge, & &1.max) <= 8
    end

    test "past the deadline every candidate is still listed, the late ones not confirmed" do
      rows = for i <- 1..20, do: row(i, "tenant.suspend", "t#{i}", i)

      {a, _} =
        trail_node("a", rows, fn tenant ->
          Process.sleep(300)
          suspended_usage(tenant)
        end)

      # Eight at a time: the first eight answer within the deadline; the next
      # eight start with 100 ms left and the last four after it.
      assert %{entries: entries} = suspensions([a], deadline_ms: 400)
      assert length(entries) == 20
      assert {first, rest} = Enum.split(entries, 8)
      assert Enum.all?(first, & &1.confirmed)
      refute Enum.any?(rest, & &1.confirmed)
    end

    test "a node whose audit trail it may not read is in failed; the others still list" do
      {a, _} =
        recorded("a", fn _conn -> {403, %{"error" => "forbidden", "scope" => "audit:read"}} end)

      {b, _} = trail_node("b", [row(1, "tenant.suspend", "acme", 1)])

      assert %{
               entries: [%{tenant: "acme"}],
               asked: ["a", "b"],
               failed: [{"a", %{kind: :forbidden, scope: "audit:read"}}]
             } = suspensions([a, b])
    end
  end
end
