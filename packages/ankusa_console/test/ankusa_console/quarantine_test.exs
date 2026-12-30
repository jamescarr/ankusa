defmodule AnkusaConsole.QuarantineTest do
  # The quarantine pen: what a list asks a stub node passed as `:node`, and
  # what it applies to the rows itself; purges and releases against stub nodes
  # passed as targets; the pens from built snapshots; and one tenant's held
  # hooks on the test fleet, for a tenant of the test's own.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Quarantine}
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}
  alias AnkusaConsole.Fleet.Targets.Group

  @stub Credential.operator("stub-token")
  @alice Credential.operator("alice-operator-token")

  defp node(id, port), do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}

  # A stub node that keeps each request's method, query and body, and answers
  # as `answer` says.
  defp recorded(answer) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[{conn.method, conn.query_params, conn.assigns.body} | &1])
        answer.(conn)
      end)

    {node("stub-#{port}", port), fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp queries(log), do: Enum.map(log.(), &elem(&1, 1))

  defp entry(n, fields \\ []) do
    Map.merge(
      %{
        "id" => "0190c7a2-0000-7000-8000-#{String.pad_leading(to_string(n), 12, "0")}",
        "class" => "verification",
        "source_id" => "orders",
        "tenant_id" => "acme",
        "received_at" => 1_767_000_000_000 + n,
        "reason" => ":no_match",
        "size" => 12
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  defp listed(entries), do: fn _conn -> {200, %{"entries" => entries}} end

  defp list!(stub, filters) do
    {:ok, listing} = Quarantine.list(@stub, stub.id, filters, node: stub, statuses: %{})
    listing
  end

  describe "list/4, from a stub node" do
    test "the policy class sends its filters to the node, and no blank one" do
      {stub, log} = recorded(listed([entry(1, class: "policy", reason: "quota_exceeded")]))

      listing =
        list!(stub, %{
          class: "policy",
          tenant: "acme",
          reason: "quota_exceeded",
          since: 10,
          until: "",
          source_id: nil
        })

      assert queries(log) == [
               %{
                 "class" => "policy",
                 "limit" => "100",
                 "tenant" => "acme",
                 "reason" => "quota_exceeded",
                 "since" => "10"
               }
             ]

      assert %{class: "policy", fetched: 1, limit: 100, full: false, narrowed: []} = listing
      assert [%{"reason" => "quota_exceeded"}] = listing.entries
    end

    test "the verification class sends no tenant, and narrows the rows it gets back" do
      entries = [
        entry(4, tenant_id: "acme", source_id: "billing"),
        entry(3, tenant_id: "globex"),
        entry(2, tenant_id: "acme"),
        entry(1, tenant_id: "acme")
      ]

      {stub, log} = recorded(listed(entries))

      listing =
        list!(stub, %{
          tenant: "acme",
          source_id: "orders",
          since: 1_767_000_000_002,
          until: "1767000000004",
          limit: "500"
        })

      assert queries(log) == [%{"class" => "verification", "limit" => "500"}]
      assert Enum.map(listing.entries, & &1["id"]) == [entry(2)["id"]]
      assert listing.fetched == 4
      assert listing.narrowed == [:since, :source_id, :tenant, :until]
      refute listing.full
    end

    test "a list as long as its limit is full: the route has no next page" do
      {stub, _log} = recorded(listed(for n <- 1..100, do: entry(n)))
      assert %{full: true, fetched: 100} = list!(stub, %{})
    end

    test "the limit is 100, 500 or 1000; anything else is 100" do
      assert Quarantine.limit(1000) == 1000
      assert Quarantine.limit("500") == 500
      assert Quarantine.limit("250") == 100
      assert Quarantine.limit(nil) == 100
      assert Quarantine.limit("lots") == 100
    end

    test "a reason with the verification class, an unknown class or a bad tenant is refused unsent" do
      {stub, log} = recorded(listed([]))
      opts = [node: stub, statuses: %{}]

      assert {:error, %Error{kind: :invalid, code: "invalid_filter", field: "reason"}} =
               Quarantine.list(@stub, stub.id, %{reason: "suspended"}, opts)

      assert {:error, %Error{code: "invalid_filter", field: "reason"}} =
               Quarantine.list(@stub, stub.id, %{class: "policy", reason: "bored"}, opts)

      assert {:error, %Error{code: "invalid_filter", field: "class"}} =
               Quarantine.list(@stub, stub.id, %{class: "held"}, opts)

      assert {:error, %Error{code: "invalid_filter", field: "tenant"} = error} =
               Quarantine.list(@stub, stub.id, %{class: "policy", tenant: "a b"}, opts)

      assert Error.message(error) =~ "letters, digits"
      assert log.() == []
    end

    test "an answer that is not a list of entries is unexpected; a refusal passes through" do
      {stub, _log} = recorded(fn _conn -> {200, %{"entries" => [%{"id" => 1}]}} end)

      assert {:error, %Error{kind: :unexpected}} =
               Quarantine.list(@stub, stub.id, %{}, node: stub, statuses: %{})

      {stub, _log} =
        recorded(fn _conn -> {403, %{"error" => "forbidden", "scope" => "quarantine:read"}} end)

      assert {:error, %Error{kind: :forbidden, scope: "quarantine:read"}} =
               Quarantine.list(@stub, stub.id, %{}, node: stub, statuses: %{})
    end

    test "a node the fleet does not have is not found" do
      assert {:error, %Error{kind: :not_found, code: "node_not_found"} = error} =
               Quarantine.list(@stub, "nope", %{})

      assert Error.message(error) == "The fleet has no node nope."
    end
  end

  describe "purge/3 and deleted/1, on stub nodes" do
    defp targets(nodes), do: [targets: Enum.map(nodes, &%Group{nodes: [&1]}), statuses: %{}]

    test "every filter is sent with a limit of 1000; none deleted is no change" do
      {a, a_log} =
        recorded(fn _conn -> {200, %{"deleted" => 3, "bytes" => 96, "more" => false}} end)

      {b, b_log} =
        recorded(fn _conn -> {200, %{"deleted" => 0, "bytes" => 0, "more" => false}} end)

      result =
        Quarantine.purge(
          @stub,
          %{class: "policy", tenant: "acme", reason: "quota_exceeded", id: "", source_id: nil},
          targets([a, b])
        )

      assert [{"DELETE", query, _body}] = a_log.()

      assert query == %{
               "class" => "policy",
               "limit" => "1000",
               "tenant" => "acme",
               "reason" => "quota_exceeded"
             }

      assert queries(b_log) == [query]
      assert result.status == :applied
      assert Enum.map(result.outcomes, & &1.result) == [:applied, :unchanged]

      assert Quarantine.deleted(result) == [
               {a.id, %{deleted: 3, bytes: 96, more: false}},
               {b.id, %{deleted: 0, bytes: 0, more: false}}
             ]
    end

    test "more remain when the node says so, or when it deleted as many as one call deletes" do
      {a, _} =
        recorded(fn _conn -> {200, %{"deleted" => 1000, "bytes" => 1, "more" => false}} end)

      {b, _} = recorded(fn _conn -> {200, %{"deleted" => 2, "bytes" => 1, "more" => true}} end)

      result = Quarantine.purge(@stub, %{id: "x"}, targets([a, b]))

      assert [{_, %{more: true}}, {_, %{more: true}}] = Quarantine.deleted(result)
    end

    test "an answer that is not a purge's is failed as a write the node may have applied" do
      {a, _log} = recorded(fn _conn -> {200, %{"deleted" => "lots"}} end)
      result = Quarantine.purge(@stub, %{}, targets([a]))

      assert [%{result: :failed, error: %Error{kind: :unexpected} = error}] = result.outcomes
      assert Error.message(error) =~ "may have applied"
      assert Quarantine.deleted(result) == []
    end

    test "a class that is not one of the two is refused before anything is sent" do
      assert_raise ArgumentError, fn -> Quarantine.purge(@stub, %{class: "held"}) end
    end
  end

  describe "release/3, on stub nodes" do
    test "one quarantine job under one id; the verification class sends no class" do
      created = fn conn ->
        body = JSON.decode!(conn.assigns.body)
        {202, Map.put(body, "id", body["job_id"])}
      end

      {a, a_log} = recorded(created)
      {b, b_log} = recorded(created)
      targets = [targets: [%Group{nodes: [a]}, %Group{nodes: [b]}], statuses: %{}]

      assert {:ok, {job_id, result}} =
               Quarantine.release(
                 @stub,
                 %{class: "policy", tenant: "acme", reason: nil, source_id: ""},
                 targets
               )

      assert result.status == :applied

      for log <- [a_log, b_log] do
        assert [{"POST", _query, body}] = log.()

        assert JSON.decode!(body) == %{
                 "kind" => "quarantine",
                 "class" => "policy",
                 "tenant" => "acme",
                 "job_id" => job_id
               }
      end

      {c, c_log} = recorded(created)

      assert {:ok, {_id, _result}} =
               Quarantine.release(@stub, %{class: "verification", source_id: "orders"},
                 targets: [%Group{nodes: [c]}],
                 statuses: %{}
               )

      assert [{"POST", _query, body}] = c_log.()
      refute Map.has_key?(JSON.decode!(body), "class")
    end

    test "a filter the job does not take is refused before anything is sent" do
      assert {:error, %{"tenant" => _}} = Quarantine.release(@stub, %{tenant: "a b"})
    end
  end

  describe "pens/1" do
    defp snapshot(id, roles, wal, gauges) do
      %{
        Snapshot.new(id, 0)
        | status: :healthy,
          facts: %Facts{roles: roles, wal: wal},
          gauges: gauges
      }
    end

    test "each edge node with its gauges and whether it can release its own pen" do
      nodes = [
        {node("a", 1),
         snapshot("a", ~w(dispatch edge), :disk, %{
           quarantine_entries: 4.0,
           quarantine_bytes: 2048,
           quarantine_max_bytes: 1_048_576,
           quarantine_held_hooks: 2
         })},
        {node("b", 2), snapshot("b", ~w(edge), :disk, %{})},
        {node("c", 3), snapshot("c", ~w(dispatch edge), :none, %{})},
        {node("d", 4), snapshot("d", ~w(dispatch), :disk, %{quarantine_entries: 9})},
        {node("e", 5), nil}
      ]

      assert Quarantine.pens(nodes) == [
               %{
                 node_id: "a",
                 unknown: nil,
                 entries: 4,
                 bytes: 2048,
                 max_bytes: 1_048_576,
                 held_hooks: 2,
                 release: :ok
               },
               %{
                 node_id: "b",
                 unknown: nil,
                 entries: nil,
                 bytes: nil,
                 max_bytes: nil,
                 held_hooks: nil,
                 release: :no_dispatch
               },
               %{
                 node_id: "c",
                 unknown: nil,
                 entries: nil,
                 bytes: nil,
                 max_bytes: nil,
                 held_hooks: nil,
                 release: :no_queue
               },
               %{
                 node_id: "e",
                 unknown: :not_reached,
                 entries: nil,
                 bytes: nil,
                 max_bytes: nil,
                 held_hooks: nil,
                 release: :unknown
               }
             ]
    end
  end

  describe "on the test fleet" do
    setup do
      tenant = fresh("qrn-t")

      limit = %{
        rate: 50,
        burst: 100,
        quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}
      }

      assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: limit).status ==
               200

      on_exit(fn -> admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit") end)
      {:ok, tenant: tenant}
    end

    test "a tenant's held hooks are listed on the node that holds them, and purged by id",
         %{tenant: tenant} do
      assert [201, 202, 202] =
               for(n <- 1..3, do: post_hook(:a, tenant, "orders", %{n: n}).status)

      filters = %{class: "policy", tenant: tenant}
      {:ok, on_a} = Quarantine.list(@alice, "a", filters)
      {:ok, on_b} = Quarantine.list(@alice, "b", filters)

      assert length(on_a.entries) == 2
      assert Enum.all?(on_a.entries, &(&1["reason"] == "quota_exceeded"))
      assert Enum.all?(on_a.entries, &(&1["tenant_id"] == tenant))
      assert on_b.entries == []

      [first | _] = on_a.entries
      result = Quarantine.purge(@alice, %{class: "policy", id: first["id"]})

      assert result.status == :applied
      assert [{"a", %{deleted: 1}}, {"b", %{deleted: 0}}] = Quarantine.deleted(result)

      {:ok, after_purge} = Quarantine.list(@alice, "a", filters)

      assert Enum.map(after_purge.entries, & &1["id"]) -- [first["id"]] ==
               Enum.map(after_purge.entries, & &1["id"])

      assert length(after_purge.entries) == 1
    end
  end
end
