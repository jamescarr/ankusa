# CAS-2: a fleet policy write that another node's change got in ahead of is
# made again over that change, once (ADR 0007 §10, as amended by ADR-3 of
# ANKUSA_FLEET_POLICY_CAS_PLAN.md), through the real routers. Two edge nodes
# with `rate_limits.overrides: :fleet` on one in-memory policy store
# (`Ankusa.Test.PolicyStore`), as in `case_policy_cas`. A's mirror is held
# behind without a sleep: the stub store answers every read of the changes
# with nothing above the version it had when `hold_changes/2` was called.
#
#   * a suspension put on B, then `PUT …/rate-limit` for that tenant on A:
#     `200`; the store's record holds both the limit and the suspension, A
#     answers the tenant's hooks `403`, B serves the limit within 2 s (and
#     still answers `403`), and A wrote one `rate_limit.put` audit row;
#   * a `PUT` on A of the limit B had already written (and then suspended):
#     `200` with no audit row, and a page of changes read before the conflict
#     and applied after it (B's record from before its suspension) leaves A
#     answering `403`;
#   * a bulk `PUT /v1/rate-limits` of three tenants, one of them suspended on
#     B, is `200` for all three, the suspension kept;
#   * a store that changes the tenant again between A's two attempts
#     (`PolicyStore.change_on_conflict/2`): `409 policy_conflict` naming it,
#     the store's record is the other change, two store calls, no audit row.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.RateLimiter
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

  suspend = fn config, tenant ->
    config
    |> Drill.admin(:put, "/v1/tenants/#{tenant}/suspension", %{"mode" => "reject"})
    |> elem(0)
  end

  status = fn config, tenant -> config |> Drill.post(tenant) |> elem(0) end

  record = fn tenant ->
    case PolicyStore.records(agent)[tenant] do
      nil -> nil
      json -> JSON.decode!(json)
    end
  end

  # A's audit rows of `actions` (every action when `nil`).
  rows_on_a = fn actions ->
    {:ok, entries} = Ankusa.Audit.page(a.instance, 0, 100_000)

    Enum.count(entries, fn
      {_seq, {:ok, row}} -> actions == nil or row.action in actions
      _other -> false
    end)
  end

  store_puts = fn -> PolicyStore.calls(agent, :policy_put_many) end

  # A's (and B's) mirror stops at the store as it is now.
  hold = fn -> PolicyStore.hold_changes(agent, PolicyStore.version(agent)) end

  # `true` once `check` holds, within `ms`.
  within = fn ms, check ->
    deadline = System.monotonic_time(:millisecond) + ms

    Stream.repeatedly(fn ->
      ok? = check.()
      unless ok?, do: Process.sleep(50)
      ok?
    end)
    |> Enum.find(fn ok? -> ok? or System.monotonic_time(:millisecond) > deadline end)
  end

  # ── a limit on A over a suspension it has not read ────────────────────────

  hold.()
  acme_suspended = suspend.(b, "acme")
  rows_before = rows_on_a.(["rate_limit.put"])
  {limit_over_suspension, _, _} = put_limit.(a, "acme", 100)
  audit_rows = rows_on_a.(["rate_limit.put"]) - rows_before
  stored = record.("acme")
  a_acme = status.(a, "acme")

  PolicyStore.release_changes(agent)

  b_has_limit =
    within.(2_000, fn ->
      match?({%{rate: 100}, :override}, RateLimiter.effective(b.instance, "acme"))
    end)

  b_acme = status.(b, "acme")

  both_kept =
    match?(%{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}}, stored) and
      a_acme == 403 and b_has_limit and b_acme == 403

  # ── a limit B had already written ─────────────────────────────────────────

  hold.()
  {globex_limited, _, _} = put_limit.(b, "globex", 50)

  page_before =
    {"globex", PolicyStore.records(agent)["globex"], PolicyStore.versions(agent)["globex"]}

  globex_suspended = suspend.(b, "globex")
  rows_before = rows_on_a.(nil)
  {noop_after_apply, _, _} = put_limit.(a, "globex", 50)
  noop_rows = rows_on_a.(nil) - rows_before

  # A page of changes PolicySync read before the conflict, applied after it.
  :ok = RateLimiter.apply_remote(a.instance, [page_before])
  a_globex = status.(a, "globex")
  no_rollback = a_globex == 403

  # ── a bulk write with one stale tenant ────────────────────────────────────

  umbrella_suspended = suspend.(b, "umbrella")

  {bulk, _, _} =
    Drill.admin(a, :put, "/v1/rate-limits", %{
      "tenants" => %{"umbrella" => limit.(9), "vandelay" => limit.(9), "wayne" => limit.(9)}
    })

  bulk_written =
    Enum.all?(["umbrella", "vandelay", "wayne"], fn tenant ->
      match?(%{"limit" => %{"rate" => 9}}, record.(tenant))
    end) and match?(%{"suspension" => %{"mode" => "reject"}}, record.("umbrella"))

  # ── a tenant changed again between the two attempts ───────────────────────

  hooli_suspended = suspend.(b, "hooli")

  raced =
    JSON.encode!(%{
      "limit" => nil,
      "suspension" => %{"mode" => "reject", "reason" => "raced", "since" => 1}
    })

  PolicyStore.change_on_conflict(agent, [{"hooli", raced}])
  rows_before = rows_on_a.(nil)
  puts_before = store_puts.()
  second = put_limit.(a, "hooli", 7)
  second_puts = store_puts.() - puts_before
  second_rows = rows_on_a.(nil) - rows_before
  PolicyStore.release_changes(agent)

  second_refused =
    match?(
      {409, %{"error" => "policy_conflict", "tenants" => ["hooli"], "message" => _}, _},
      second
    ) and PolicyStore.records(agent)["hooli"] == raced and second_puts == 2 and
      second_rows == 0

  checks = [
    {acme_suspended == 200 and globex_limited == 200 and globex_suspended == 200 and
       umbrella_suspended == 200 and hooli_suspended == 200,
     "the writes on B answered #{acme_suspended}, #{globex_limited}, #{globex_suspended}, " <>
       "#{umbrella_suspended}, #{hooli_suspended}"},
    {limit_over_suspension == 200,
     "PUT rate-limit on stale A over B's suspension answered #{limit_over_suspension}"},
    {both_kept,
     "the store holds #{inspect(stored)}; A answered acme's hook #{a_acme}, B #{b_acme}; " <>
       "B had the limit within 2 s: #{b_has_limit}"},
    {audit_rows == 1, "A wrote #{audit_rows} rate_limit.put rows for acme"},
    {noop_after_apply == 200 and noop_rows == 0,
     "PUT of B's own limit on A answered #{noop_after_apply} with #{noop_rows} audit rows"},
    {no_rollback, "after a page read before the conflict A answered globex's hook #{a_globex}"},
    {bulk == 200 and bulk_written,
     "the bulk write answered #{bulk}; the store holds umbrella #{inspect(record.("umbrella"))}, " <>
       "vandelay #{inspect(record.("vandelay"))}, wayne #{inspect(record.("wayne"))}"},
    {second_refused,
     "the write raced twice answered #{inspect(second)} after #{second_puts} store calls and " <>
       "#{second_rows} audit rows; the store holds #{inspect(record.("hooli"))}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       limit_over_suspension: limit_over_suspension,
       both_kept: both_kept,
       noop_after_apply: noop_after_apply,
       audit_rows: audit_rows,
       bulk: bulk,
       second_conflict: elem(second, 0),
       no_rollback: no_rollback}

    {false, why} ->
      {:error, why}
  end
end
