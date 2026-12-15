# CAS-1: a fleet policy write against a stale copy is refused, never silently
# kept (ADR 0007 §10, as amended by ADR-3 of ANKUSA_FLEET_POLICY_CAS_PLAN.md),
# through the real routers. Two edge nodes with `rate_limits.overrides: :fleet`
# on one in-memory policy store (`Ankusa.Test.PolicyStore`), as in
# `case_policy_sync`. A's mirror is held behind without a sleep: the stub store
# answers every read of the changes with nothing above the version it had when
# `hold_changes/2` was called, so a write made after it is one A has not read.
# Since CAS-2 a node makes a conflicting write again over what the store
# answered, once, so each `409` below is armed with
# `PolicyStore.change_on_conflict/2`: the tenant changes once more between the
# two attempts, as a third write elsewhere would change it (`case_policy_cas_retry`
# is the retry that succeeds).
#
#   * a suspension put on B, then `PUT …/rate-limit` for that tenant on A:
#     `409 policy_conflict` naming it; B still answers its hooks `403`, the
#     store's record still has the suspension and no limit; once A's mirror
#     catches up the same `PUT` is `200` and the record holds both;
#   * two `PUT`s to one tenant through A with no poll between them, and a `PUT`
#     for a tenant nobody else changed, are `200` while A is stale;
#   * two nodes creating one tenant's override: the second is `409`;
#   * a bulk `PUT /v1/rate-limits` of three tenants, one of them changed on B,
#     is `409` naming it and writes none of the three;
#   * none of the `409`s wrote an audit row on either node;
#   * A restarted while the store is down has not loaded it: its `PUT` is
#     `503 store_unavailable` and never reaches the store.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.PolicySync
alias Ankusa.Test.PolicyStore

fn ->
  {:ok, agent} = PolicyStore.start()
  fleet = [rate_limits: %{overrides: :fleet}, fleet: %{store: {PolicyStore, agent: agent}}]
  a = Drill.edge(fleet)
  b = Drill.edge(fleet)

  limit = fn n -> %{"rate" => n, "burst" => n} end

  put_limit = fn config, tenant, n ->
    Drill.admin(config, :put, "/v1/tenants/#{tenant}/rate-limit", limit.(n))
  end

  status = fn config, tenant -> config |> Drill.post(tenant) |> elem(0) end

  record = fn tenant ->
    case PolicyStore.records(agent)[tenant] do
      nil -> nil
      json -> JSON.decode!(json)
    end
  end

  # Both nodes' audit rows: a `409` must add none to either.
  rows = fn ->
    Enum.sum(
      for config <- [a, b] do
        {:ok, entries} = Ankusa.Audit.page(config.instance, 0, 100_000)
        length(entries)
      end
    )
  end

  # A's (and B's) mirror stops at the store as it is now.
  hold = fn -> PolicyStore.hold_changes(agent, PolicyStore.version(agent)) end

  # The tenant changes again, to `record`, while the node writes it once more
  # over the conflict's answer: its second attempt conflicts too.
  race = fn tenant, record ->
    PolicyStore.change_on_conflict(agent, [{tenant, JSON.encode!(record)}])
  end

  suspended = %{
    "limit" => nil,
    "suspension" => %{"mode" => "reject", "reason" => "raced", "since" => 1}
  }

  conflict? = fn
    {409, %{"error" => "policy_conflict", "tenants" => tenants, "message" => message}, _},
    expected ->
      tenants == expected and is_binary(message)

    _answer, _expected ->
      false
  end

  # ── a limit on A over a suspension it has not read ────────────────────────

  hold.()

  {suspend_status, _, _} =
    Drill.admin(b, :put, "/v1/tenants/acme/suspension", %{"mode" => "reject"})

  rows_before = rows.()
  race.("acme", suspended)
  stale = put_limit.(a, "acme", 100)
  stale_rows = rows.() - rows_before
  b_acme = status.(b, "acme")
  kept = record.("acme")

  suspension_kept =
    b_acme == 403 and match?(%{"limit" => nil, "suspension" => %{"mode" => "reject"}}, kept)

  # ── what A may still write while it is stale ──────────────────────────────

  own = [put_limit.(a, "globex", 10), put_limit.(a, "globex", 20)]
  {other_tenant, _, _} = put_limit.(a, "initech", 30)

  # ── A catches up: the same write is taken, over the suspension ────────────

  PolicyStore.release_changes(agent)
  PolicySync.sync(a.instance)
  {caught_up, _, _} = put_limit.(a, "acme", 100)
  both = record.("acme")

  # ── a create racing a create ──────────────────────────────────────────────

  hold.()
  {first_create, _, _} = put_limit.(a, "hooli", 5)
  rows_before = rows.()
  race.("hooli", %{"limit" => limit.(5), "suspension" => nil})
  second_create = put_limit.(b, "hooli", 6)
  create_rows = rows.() - rows_before
  hooli = record.("hooli")

  # ── a bulk write with one stale tenant ────────────────────────────────────

  {umbrella_status, _, _} =
    Drill.admin(b, :put, "/v1/tenants/umbrella/suspension", %{"mode" => "reject"})

  rows_before = rows.()
  race.("umbrella", suspended)

  bulk =
    Drill.admin(a, :put, "/v1/rate-limits", %{
      "tenants" => %{"umbrella" => limit.(9), "vandelay" => limit.(9), "wayne" => limit.(9)}
    })

  bulk_rows = rows.() - rows_before

  bulk_atomic =
    conflict?.(bulk, ["umbrella"]) and
      match?(%{"limit" => nil, "suspension" => %{"mode" => "reject"}}, record.("umbrella")) and
      record.("vandelay") == nil and record.("wayne") == nil

  PolicyStore.release_changes(agent)

  # ── a node that has not loaded the store ──────────────────────────────────

  PolicyStore.down(agent)
  a = Drill.restart(a)
  loaded_after_restart = PolicySync.loaded?(a.instance)
  puts_before = PolicyStore.calls(agent, :policy_put_many)
  {unloaded, unloaded_body, _} = put_limit.(a, "acme", 1)
  puts_after = PolicyStore.calls(agent, :policy_put_many)
  PolicyStore.up(agent)

  audit_rows_on_409 = stale_rows + create_rows + bulk_rows

  checks = [
    {suspend_status == 200, "PUT suspension on B answered #{suspend_status}"},
    {conflict?.(stale, ["acme"]), "PUT rate-limit on stale A answered #{inspect(stale)}"},
    {suspension_kept,
     "after the 409 B answered acme's hook #{b_acme}; the store holds #{inspect(kept)}"},
    {Enum.map(own, &elem(&1, 0)) == [200, 200],
     "two PUTs for globex through A answered #{inspect(Enum.map(own, &elem(&1, 0)))}"},
    {other_tenant == 200, "PUT for initech on stale A answered #{other_tenant}"},
    {caught_up == 200 and
       match?(
         %{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}},
         both
       ), "after A caught up its PUT answered #{caught_up}; the store holds #{inspect(both)}"},
    {first_create == 200 and conflict?.(second_create, ["hooli"]) and
       match?(%{"limit" => %{"rate" => 5}}, hooli),
     "creating hooli answered #{first_create} on A and #{inspect(second_create)} on B; " <>
       "the store holds #{inspect(hooli)}"},
    {umbrella_status == 200 and bulk_atomic,
     "the bulk write answered #{inspect(bulk)}; umbrella's suspension answered " <>
       "#{umbrella_status}; the store holds umbrella #{inspect(record.("umbrella"))}, " <>
       "vandelay #{inspect(record.("vandelay"))}, wayne #{inspect(record.("wayne"))}"},
    {not loaded_after_restart and unloaded == 503 and
       unloaded_body == %{"error" => "store_unavailable"} and puts_after == puts_before,
     "A restarted without the store (loaded #{loaded_after_restart}) answered #{unloaded} " <>
       "#{inspect(unloaded_body)}; store puts #{puts_before} -> #{puts_after}"},
    {audit_rows_on_409 == 0,
     "the 409s wrote #{audit_rows_on_409} audit rows (#{stale_rows}, #{create_rows}, #{bulk_rows})"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       stale_limit: elem(stale, 0),
       suspension_kept: suspension_kept,
       own_back_to_back: own |> List.last() |> elem(0),
       other_tenant: other_tenant,
       create_race: elem(second_create, 0),
       bulk_atomic: bulk_atomic,
       unloaded: unloaded,
       audit_rows_on_409: audit_rows_on_409}

    {false, why} ->
      {:error, why}
  end
end
