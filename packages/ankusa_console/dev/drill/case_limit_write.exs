# TEN-3: a tenant's limit written to every node. A limit the editor's form
# validates (rate 120, burst 240, a month quota) is put on both nodes and
# reads back from each, in sync. A body larger than the nodes' own largest is
# refused by both in their words, and a token without rate_limits:write writes
# nothing. An override put on node a alone through its API is made node b's
# with apply_from. Deleting the override hands both nodes back the default; a
# second delete changes nothing. The tenant is made up and its overrides
# deleted whatever happens.

fn ->
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Api.Admin
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Tenants.{Limits, Usage}

  alice = Credential.operator(Drill.token(:alice))
  bob = Credential.operator(Drill.token(:bob))
  tenant = Drill.fresh("limit")
  path = "/v1/tenants/#{tenant}/rate-limit"

  on = fn id ->
    {:ok, %{body: body}} = Admin.get_tenant_rate_limit(Fleet.node(id), alice, tenant)
    body
  end

  each = fn fun -> Enum.map(~w(a b), &fun.(on.(&1))) end
  errors = fn result, fun -> result.outcomes |> Enum.map(&fun.(&1.error)) |> Enum.uniq() end

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  try do
    params =
      Limits.params(%{
        "rate" => 120,
        "burst" => 240,
        "quota" => %{"period" => "month", "hooks" => 100_000}
      })

    {:ok, limit} = Limits.validate(params)

    put = Limits.put(alice, tenant, limit)
    rates = each.(& &1["rate"])
    quota_period = each.(& &1["quota"]["period"])
    {:ok, usage} = Usage.read(alice, tenant)

    invalid = Limits.put(alice, tenant, Map.put(limit, "max_body_bytes", 9_000_000))
    after_invalid = each.(& &1["rate"])

    denied = Limits.put(bob, tenant, %{limit | "rate" => 5})
    after_bob = each.(& &1["rate"])

    %{status: 200} = Drill.admin(:a, :alice, :put, path, json: %{rate: 7, burst: 9})
    {:ok, from_a} = Limits.apply_from(alice, tenant, "a")
    after_apply = each.(& &1["rate"])

    delete = Limits.delete(alice, tenant)
    sources_after = each.(& &1["source"])
    again = Limits.delete(alice, tenant)

    checks = [
      {after_invalid == [120, 120], "after the refused write: #{inspect(after_invalid)}"},
      {after_bob == [120, 120], "after bob's write: #{inspect(after_bob)}"},
      {Enum.map(from_a.outcomes, & &1.node_id) == ["b"] and after_apply == [7, 7],
       "apply_from a wrote to #{inspect(Enum.map(from_a.outcomes, & &1.node_id))}, " <>
         "rates #{inspect(after_apply)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         put: put.status,
         rates: rates,
         quota_period: quota_period,
         convergence: usage.limit.status,
         invalid: errors.(invalid, & &1.code),
         bob: errors.(denied, &"#{&1.kind}:#{&1.scope}"),
         apply_from_a: from_a.status,
         delete: delete.status,
         sources_after: sources_after,
         delete_again: again.outcomes |> Enum.map(& &1.result) |> Enum.uniq()}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes(), do: Drill.admin(node, :alice, :delete, path)
  end
end
