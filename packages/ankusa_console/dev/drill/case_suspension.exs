# TEN-4: a tenant suspended, resumed and its quota count reset on every node.
# Suspended in reject mode, both nodes hold the suspension and answer its
# hooks 403, and the write announces the tenant on "changed"; resumed, both
# take its hooks again (201), and a second resume changes nothing. A reset on
# a tenant without a quota does not apply on either node; with a manual quota
# on both and three hooks taken by node a, the reset answers node a's count of
# 3. The tenant is made up, and its suspension and override are deleted
# whatever happens.

fn ->
  alias AnkusaConsole.{Changed, Credential, Fleet}
  alias AnkusaConsole.Api.Admin
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Tenants.Suspension

  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("suspension")
  limit_path = "/v1/tenants/#{tenant}/rate-limit"
  suspension_path = "/v1/tenants/#{tenant}/suspension"

  usage = fn id ->
    {:ok, %{body: body}} = Admin.get_tenant_usage(Fleet.node(id), alice, tenant)
    body
  end

  hooks = fn ->
    for node <- Drill.nodes(),
        do: Drill.post_hook(node, tenant, "orders", %{at: System.os_time()}).status
  end

  results = fn result -> Enum.map(result.outcomes, & &1.result) end

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  try do
    :ok = Changed.subscribe()

    suspend = Suspension.suspend(alice, tenant, "reject", "drill")

    changed =
      receive do
        {:changed, kind, ^tenant} -> kind
      after
        5_000 -> nil
      end

    modes = Enum.map(~w(a b), &usage.(&1)["suspension"]["mode"])
    suspended_hooks = hooks.()

    resume = Suspension.resume(alice, tenant)
    hooks_after = hooks.()
    again = Suspension.resume(alice, tenant)

    reset_no_quota = Suspension.reset_quota(alice, tenant)

    quota = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 100}}

    for node <- Drill.nodes(),
        do: %{status: 200} = Drill.admin(node, :alice, :put, limit_path, json: quota)

    counted =
      for _ <- 1..3, do: Drill.post_hook(:a, tenant, "orders", %{at: System.os_time()}).status

    reset = Suspension.reset_quota(alice, tenant)
    previous = Map.new(Suspension.previous(reset))
    used_after = usage.("a")["quota"]["hooks"]["used"]

    checks = [
      {counted == [201, 201, 201], "the hooks node a counted answered #{inspect(counted)}"},
      {Map.has_key?(previous, "a"), "the reset answered no count for a: #{inspect(previous)}"},
      {used_after == 0, "node a's count after the reset: #{inspect(used_after)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         suspend: suspend.status,
         modes: modes,
         hooks: suspended_hooks,
         resume: resume.status,
         hooks_after: hooks_after,
         resume_again: again |> results.() |> Enum.uniq(),
         reset_no_quota: results.(reset_no_quota),
         reset: reset.status,
         previous_hooks_a: previous["a"].hooks,
         changed: changed}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes() do
      Drill.admin(node, :alice, :delete, suspension_path)
      Drill.admin(node, :alice, :delete, limit_path)
    end
  end
end
