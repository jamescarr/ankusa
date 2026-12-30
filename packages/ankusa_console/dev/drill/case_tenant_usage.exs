# TEN-2: a tenant on every edge node. A tenant nobody configured reads the
# default limit on both nodes, in sync. An override put on node a alone
# through its API makes the limit drifted. With the same manual quota on both
# nodes and three hooks posted to node a (one accepted, two held), the held
# hooks are the sum of the nodes' and the quota is counted per node. With node
# b killed the limit is unknown. The case starts node b again and deletes the
# overrides and the held hooks it made.

fn ->
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Tenants.Usage

  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("usage")
  path = "/v1/tenants/#{tenant}/rate-limit"
  quota = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}}

  ready = fn ->
    Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
      Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
  end

  read = fn ->
    {:ok, usage} = Usage.read(alice, tenant)
    usage
  end

  answer = fn usage, id ->
    {:ok, body} = usage.nodes |> Map.new() |> Map.fetch!(id)
    body
  end

  put! = fn node, limit ->
    %{status: 200} = Drill.admin(node, :alice, :put, path, json: limit)
  end

  Drill.eventually(ready, 30_000)

  try do
    # Nobody configured it.
    fresh = read.()
    sources = Enum.map(~w(a b), &answer.(fresh, &1)["limit"]["source"])

    # An override on node a alone.
    put!.(:a, %{rate: 7, burst: 9})
    after_a_override = read.().limit.status

    # The same quota on both; one hook accepted and two held on node a.
    put!.(:a, quota)
    put!.(:b, quota)

    hooks =
      for _ <- 1..3, do: Drill.post_hook(:a, tenant, "orders", %{at: System.os_time()}).status

    held = Drill.eventually(fn -> (u = read.()).totals.held.hooks == 2 and u end)

    # Node b gone.
    Drill.compose(["kill", "ankusa-b"])
    b_stopped = read.().limit.status

    checks = [
      {length(fresh.nodes) == 2, "nodes: #{inspect(Enum.map(fresh.nodes, &elem(&1, 0)))}"},
      {hooks == [201, 202, 202], "hooks answered #{inspect(hooks)}"},
      {after_a_override == :drifted, "after an override on a: #{after_a_override}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         nodes: length(fresh.nodes),
         sources: sources,
         limit: fresh.limit.status,
         suspension: fresh.suspension.status,
         after_a_override: after_a_override,
         held_total: held.totals.held.hooks,
         held_a: answer.(held, "a")["held"]["hooks"],
         held_b: answer.(held, "b")["held"]["hooks"],
         quota_scope: held.totals.quota.scope,
         b_stopped: b_stopped}

      {false, why} ->
        {:error, why}
    end
  after
    Drill.compose(["up", "-d", "--wait", "ankusa-b"])
    Drill.eventually(fn -> Fleet.statuses()["b"] == :healthy end, 30_000)

    for node <- Drill.nodes(), do: Drill.admin(node, :alice, :delete, path)

    Drill.admin(:a, :alice, :delete, "/v1/quarantine", params: [class: "policy", tenant: tenant])
  end
end
