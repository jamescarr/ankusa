defmodule AnkusaConsole.Tenants.UsageTest do
  # One tenant on every edge node: stub nodes passed as `:targets` for the
  # answers a real fleet cannot give on demand (a fleet-scoped quota, a node
  # without the edge role, a 503), and the real fleet for a tenant nobody
  # configured.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Tenants.Usage

  @default %{"rate" => 50, "burst" => 100, "source" => "default"}

  defp body(overrides \\ %{}) do
    Map.merge(
      %{
        "tenant" => "t",
        "limit" => @default,
        "quota" => nil,
        "queue" => %{"hooks" => 0, "bytes" => 0},
        "held" => %{"hooks" => 0, "bytes" => 0, "max_hooks" => 100, "max_bytes" => 1024},
        "suspension" => nil
      },
      overrides
    )
  end

  defp quota(scope, used, extra \\ %{}) do
    Map.merge(
      %{
        "period" => "month",
        "scope" => scope,
        "window_start" => "2026-12-01T00:00:00Z",
        "resets_at" => "2027-01-01T00:00:00Z",
        "hooks" => %{"limit" => 10, "used" => used, "remaining" => max(10 - used, 0)},
        "bytes" => nil,
        "state" => if(used >= 10, do: "exceeded", else: "ok")
      },
      extra
    )
  end

  # A stub node answering `answer`; it tells the test each path it was asked.
  defp stub(id, answer) do
    test = self()

    %{port: port} =
      stub_node(fn conn ->
        send(test, {:asked, id, conn.request_path})
        answer
      end)

    %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
  end

  defp read(groups, tenant \\ "t") do
    Usage.read(Credential.operator("stub-token"), tenant, targets: groups, statuses: %{})
  end

  defp own(nodes), do: Enum.map(nodes, &%Group{nodes: [&1]})

  test "a tenant that is not an identity is refused without a request" do
    a = stub("a", {200, body()})

    assert {:error, %Error{kind: :invalid, code: "invalid_tenant", status: nil}} =
             read(own([a]), "not valid")

    refute_received {:asked, _id, _path}
  end

  test "each node's answer, and the limit compared whole across groups" do
    a = stub("a", {200, body(%{"limit" => %{@default | "source" => "override"}})})
    b = stub("b", {200, body()})

    assert {:ok, usage} = read(own([a, b]))
    assert_received {:asked, "a", "/v1/tenants/t/usage"}
    assert [{"a", {:ok, %{"limit" => %{"source" => "override"}}}}, {"b", {:ok, _}}] = usage.nodes

    assert usage.limit.status == :drifted
    assert Enum.map(usage.limit.values, & &1.nodes) == [["a"], ["b"]]
    assert usage.suspension.status == :in_sync
    assert Usage.state(usage) == :active
    assert Usage.answered(usage) == 2
  end

  test "a suspension's since is each node's own: equal mode and reason are in sync" do
    suspended = fn since ->
      body(%{"suspension" => %{"mode" => "reject", "reason" => "late", "since" => since}})
    end

    a = stub("a", {200, suspended.("2026-12-30T10:00:00Z")})
    b = stub("b", {200, suspended.("2026-12-30T10:00:01Z")})

    assert {:ok, usage} = read(own([a, b]))
    assert usage.suspension.status == :in_sync
    assert Usage.state(usage) == {:suspended, "reject"}
  end

  test "a node that did not answer keeps its error; the totals come from the others" do
    a =
      stub(
        "a",
        {200, body(%{"held" => %{"hooks" => 2, "bytes" => 300}, "quota" => quota("node", 3)})}
      )

    b = stub("b", {503, %{"error" => "store_unavailable"}})

    assert {:ok, usage} = read(own([a, b]))
    assert [{"a", {:ok, _}}, {"b", {:error, %Error{kind: :unavailable}}}] = usage.nodes
    assert usage.limit.status == :unknown
    assert usage.limit.unanswered == ["b"]
    assert Usage.missing(usage) == ["b"]
    assert usage.totals.held == %{hooks: 2, bytes: 300}
    assert %{scope: :node, hooks_used: 3, bytes_used: nil} = usage.totals.quota
  end

  test "a per-node quota count is added up, and held hooks too" do
    a =
      stub(
        "a",
        {200, body(%{"held" => %{"hooks" => 2, "bytes" => 10}, "quota" => quota("node", 4)})}
      )

    b =
      stub(
        "b",
        {200, body(%{"held" => %{"hooks" => 1, "bytes" => 5}, "quota" => quota("node", 7)})}
      )

    assert {:ok, %{totals: totals}} = read(own([a, b]))
    assert totals.held == %{hooks: 3, bytes: 15}
    assert %{scope: :node, hooks_used: 11, state: "ok", degraded: []} = totals.quota
  end

  test "a fleet's quota count is taken once, and a node that fell back to its own is named" do
    a = stub("a", {200, body(%{"quota" => quota("fleet", 6)})})
    b = stub("b", {200, body(%{"quota" => quota("fleet", 6)})})
    c = stub("c", {200, body(%{"quota" => quota("node", 2, %{"degraded" => true})})})

    assert {:ok, usage} = read([%Group{nodes: [a, b, c]}])
    assert usage.limit.status == :shared

    assert %{scope: :fleet, hooks_used: 6, degraded: ["c"], fleet_unread: false} =
             usage.totals.quota
  end

  test "when no node could read the fleet's count, the largest of their own stands in, said so" do
    a = stub("a", {200, body(%{"quota" => quota("node", 4, %{"degraded" => true})})})
    b = stub("b", {200, body(%{"quota" => quota("node", 2, %{"degraded" => true})})})

    assert {:ok, usage} = read([%Group{nodes: [a, b]}])

    assert %{scope: :fleet, hooks_used: 4, degraded: ["a", "b"], fleet_unread: true} =
             usage.totals.quota
  end

  test "the quota's state is the worst any node reports" do
    a = stub("a", {200, body(%{"quota" => quota("node", 10)})})
    b = stub("b", {200, body(%{"quota" => quota("node", 1, %{"state" => "warning"})})})

    assert {:ok, %{totals: %{quota: %{state: "exceeded"}}}} = read(own([a, b]))
  end

  test "a node without the edge role is left out" do
    a = stub("a", {200, body()})
    b = stub("b", {409, %{"error" => "role_not_enabled", "role" => "edge"}})

    assert {:ok, usage} = read(own([a, b]))
    assert [{"a", {:ok, _}}] = usage.nodes
    assert usage.limit.status == :in_sync
  end

  test "state/1 is unknown when no node answered" do
    a = stub("a", {503, %{"error" => "store_unavailable"}})
    assert {:ok, usage} = read(own([a]))
    assert Usage.state(usage) == :unknown
  end

  test "changed/2 names what differs: the header's parts and each node's column" do
    a = stub("a", {200, body()})
    b = stub("b", {200, body()})
    {:ok, before} = read(own([a, b]))

    a = stub("a", {200, body(%{"limit" => %{@default | "source" => "override", "rate" => 5}})})
    b = stub("b", {503, %{"error" => "store_unavailable"}})
    {:ok, now} = read(own([a, b]))

    changed = Usage.changed(before, now)
    assert :limit in changed
    assert {"a", :limit} in changed
    refute {"a", :held} in changed
    for field <- [:limit, :quota, :queue, :held, :suspension], do: assert({"b", field} in changed)

    assert Usage.changed(nil, now) == MapSet.new()
    assert Usage.changed(now, now) == MapSet.new()
  end

  describe "on the fleet" do
    setup do
      eventually(
        fn ->
          Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
            Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
        end,
        10_000
      )

      :ok
    end

    test "a tenant nobody configured has the default limit on both nodes, in sync" do
      tenant = fresh("usage")

      assert {:ok, usage} = Usage.read(Credential.operator(token(:alice)), tenant)

      assert [{"a", {:ok, %{"limit" => %{"source" => "default"}}}}, {"b", {:ok, b}}] =
               usage.nodes

      assert b["limit"]["source"] == "default"
      assert usage.limit.status == :in_sync
      assert usage.suspension.status == :in_sync
      assert usage.totals == %{held: %{hooks: 0, bytes: 0}, quota: nil}
    end
  end
end
