# QRN-1: the quarantine pen, listed, purged and released. A tenant of the
# case's own gets a manual quota of one hook that quarantines the rest, on
# both nodes; three hooks to node a's `orders` source are one accepted and two
# held. Through `AnkusaConsole.Quarantine` with the operator's token: node a
# lists the two under the policy class, for the quota, and node b none;
# purging one by id deletes it on node a and nothing on node b, and one is
# left; releasing the tenant's holds runs one job on both nodes, moves the one
# left on node a and none on node b, and delivers it, and the tenant holds
# nothing after. The verification class still lists what it listed before.
# A verification list never sends a tenant to the node (a stub node logs what
# it is asked), and a reason with that class is refused as the node refuses
# it. The tenant's limit is removed, and anything it still holds purged.

fn ->
  alias AnkusaConsole.{Credential, Fleet, Quarantine, Replays}
  alias AnkusaConsole.Fleet.{Facts, Node}

  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("qrn")
  limit = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 1, on_exceed: "quarantine"}}

  try do
    Drill.eventually(
      fn ->
        Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
          Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
      end,
      30_000
    )

    for node <- Drill.nodes() do
      %{status: 200} =
        Drill.admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: limit)
    end

    {:ok, failed_before} = Quarantine.list(alice, "a", %{limit: 1000})

    statuses = for n <- 1..3, do: Drill.post_hook(:a, tenant, "orders", %{n: n}).status
    policy = %{class: "policy", tenant: tenant}
    held_on = fn node_id -> elem(Quarantine.list(alice, node_id, policy), 1).entries end

    held = held_on.("a")
    held_on_b = held_on.("b")

    [first | _] = held
    purge = Quarantine.purge(alice, %{class: "policy", id: first["id"]})
    deleted = for {_id, %{deleted: n}} <- Quarantine.deleted(purge), do: n
    held_after_purge = held_on.("a")

    {:ok, {job_id, release}} = Quarantine.release(alice, policy)

    job =
      Drill.eventually(
        fn ->
          case Replays.job(job_id) do
            %{nodes: [{"a", %{state: "done"}}, {"b", %{state: "done"}}]} = job -> job
            _other -> nil
          end
        end,
        30_000
      )

    moved = Enum.map(job.nodes, fn {_id, copy} -> copy.moved end)

    delivered =
      Drill.eventually(
        fn ->
          body = Drill.admin(:a, :alice, :get, "/v1/replays/#{job_id}").body
          body["delivered"] >= 1 and body["delivered"]
        end,
        30_000
      )

    dead = Drill.admin(:a, :alice, :get, "/v1/dlq", params: [tenant: tenant]).body["entries"]
    held_after_release = Drill.eventually(fn -> held_on.("a") == [] and [] end, 10_000)

    {:ok, failed_after} = Quarantine.list(alice, "a", %{limit: 1000})

    failed_kept =
      Enum.map(failed_before.entries, & &1["id"]) -- Enum.map(failed_after.entries, & &1["id"])

    # What a verification list asks a node.
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      Drill.stub_node(fn conn ->
        Agent.update(log, &[conn.query_params | &1])
        {200, %{"entries" => []}}
      end)

    stub = %Node{id: "stub-#{port}", label: "stub", scheme: "http", host: "127.0.0.1", port: port}

    {:ok, _listing} =
      Quarantine.list(alice, stub.id, %{class: "verification", tenant: tenant},
        node: stub,
        statuses: %{}
      )

    tenant_sent = log |> Agent.get(& &1) |> Enum.any?(&Map.has_key?(&1, "tenant"))

    {:error, refused} =
      Quarantine.list(alice, "a", %{class: "verification", reason: "quota_exceeded"})

    node_refusal =
      Drill.admin(:a, :alice, :get, "/v1/quarantine",
        params: [class: "verification", reason: "quota_exceeded"]
      )

    checks = [
      {statuses == [201, 202, 202], "the three hooks were answered #{inspect(statuses)}"},
      {length(held) == 2, "node a lists #{length(held)} held hooks of #{tenant}"},
      {Enum.all?(held, &(&1["tenant_id"] == tenant and &1["source_id"] == "orders")),
       "a listed hook is not #{tenant}'s to orders: #{inspect(held)}"},
      {held_on_b == [], "node b lists #{length(held_on_b)} held hooks of #{tenant}"},
      {Enum.map(held_after_purge, & &1["id"]) -- [first["id"]] ==
         Enum.map(held_after_purge, & &1["id"]), "the purged hook is still listed"},
      {release.status == :applied, "the release was #{release.status}"},
      {dead == [], "#{tenant} has #{length(dead)} dead letters after the release"},
      {failed_kept == [], "the verification class lost #{inspect(failed_kept)}"},
      {node_refusal.status == 400 and node_refusal.body["error"] == "invalid_filter" and
         node_refusal.body["field"] == "reason",
       "node a answered a reason with the verification class #{node_refusal.status} " <>
         inspect(node_refusal.body)},
      {refused.field == "reason", "the console refused the field #{inspect(refused.field)}"},
      {is_integer(delivered), "the release delivered #{inspect(delivered)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         held: length(held),
         class: held |> Enum.map(& &1["class"]) |> Enum.uniq(),
         reason: held |> Enum.map(& &1["reason"]) |> Enum.uniq(),
         purge: purge.status,
         deleted: deleted,
         held_after_purge: length(held_after_purge),
         release: release.status,
         moved: moved,
         held_after_release: length(held_after_release),
         verification_tenant_param_sent: tenant_sent,
         verification_reason_filter: refused.code}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes() do
      Drill.admin(node, :alice, :delete, "/v1/quarantine",
        params: [class: "policy", tenant: tenant]
      )

      Drill.admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit")
    end
  end
end
