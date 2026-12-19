# UNR-1: a node refuses to write a tenant whose fleet record it cannot read
# whole (ADR 0007 §10, as amended by ADR-4 of
# ANKUSA_FLEET_POLICY_UNREADABLE_PLAN.md), through the real routers. Two edge
# nodes with `rate_limits.overrides: :fleet` on one in-memory policy store
# (`Ankusa.Test.PolicyStore`), as in `case_policy_cas`. Records are written
# straight to the stub store as a later release would write them
# (`PolicyStore.write/2`), and A's mirror is caught up with
# `PolicySync.sync/1`, or held behind with `hold_changes/2`, never by waiting
# on the 1 s poll.
#
#   * acme's record holds a limit and a suspension A can read beside a key it
#     does not know: `PUT` and `DELETE …/rate-limit`, `PUT` and
#     `DELETE …/suspension` on A are each `409 policy_unreadable` naming it,
#     with a message that says to send the write to a node that can; the
#     store's record is byte-identical afterwards, A wrote no audit row for
#     them and called the store not once, and both nodes still answer acme's
#     hooks `403`;
#   * a bulk `PUT /v1/rate-limits` of three tenants, acme among them, is `409`
#     naming acme and writes none of the three; the same write without acme is
#     `200`, and a `PUT` for another tenant is `200` meanwhile;
#   * a record that is not a JSON object is refused the same way, and kept;
#   * a suspension with a key this release does not know (`until`) is
#     enforced on A (`403`), its tenant's `PUT …/rate-limit` is `409
#     policy_unreadable`, and the stored suspension still has the key;
#   * with A's mirror held behind, a record written unreadable and then a
#     `PUT` on A: the store's conflict answer is applied, and the re-run ends
#     in `409 policy_unreadable` after one store call, not in
#     `policy_conflict`;
#   * acme rewritten without the unknown key and read by A: the same `PUT` is
#     `200` and the record holds the new limit and the suspension;
#   * the erase of two marked tenants completes, the store holds no record or
#     version of them, A holds no mark, and a `PUT` creating one is `200`.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{PolicySync, RateLimiter}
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

  record = fn tenant -> PolicyStore.records(agent)[tenant] end

  # What a later release wrote, straight to the store; both nodes read it.
  later_release = fn records ->
    PolicyStore.write(agent, records)
    PolicySync.sync(a.instance)
    PolicySync.sync(b.instance)
  end

  # A's audit rows of the policy writes.
  rows_on_a = fn ->
    {:ok, entries} = Ankusa.Audit.page(a.instance, 0, 100_000)

    Enum.count(entries, fn
      {_seq, {:ok, row}} ->
        row.action in ~w(rate_limit.put rate_limit.delete rate_limit.bulk
                         tenant.suspend tenant.resume)

      _other ->
        false
    end)
  end

  store_puts = fn -> PolicyStore.calls(agent, :policy_put_many) end

  # `409 policy_unreadable` naming `tenants`, with the message a control plane
  # acts on.
  unreadable? = fn {status, body, _headers}, tenants ->
    status == 409 and
      match?(%{"error" => "policy_unreadable", "tenants" => ^tenants}, body) and
      String.contains?(body["message"], "send the write to a node that can")
  end

  answer = fn response, tenants ->
    if unreadable?.(response, tenants), do: 409, else: inspect(response)
  end

  erase = fn tenant ->
    {status, _, _} = Drill.admin(a, :delete, "/v1/tenants/#{tenant}?confirm=#{tenant}")
    deadline = System.monotonic_time(:millisecond) + 30_000

    done =
      Stream.repeatedly(fn ->
        erased? =
          match?(
            {200, %{"state" => "erased"}, _},
            Drill.admin(a, :get, "/v1/tenants/#{tenant}/erase")
          )

        unless erased?, do: Process.sleep(50)
        erased?
      end)
      |> Enum.find(fn erased? -> erased? or System.monotonic_time(:millisecond) > deadline end)

    status == 202 and done and not Map.has_key?(PolicyStore.records(agent), tenant) and
      not Map.has_key?(PolicyStore.versions(agent), tenant)
  end

  # ── a record with a key this release does not know ────────────────────────

  acme_parts = %{
    "limit" => limit.(50),
    "suspension" => %{"mode" => "reject", "reason" => "billing", "since" => 1}
  }

  later_release.([{"acme", JSON.encode!(Map.put(acme_parts, "plan", "gold"))}])
  acme_before = record.("acme")
  rows_before = rows_on_a.()
  puts_before = store_puts.()

  put = answer.(put_limit.(a, "acme", 100), ["acme"])
  delete = answer.(Drill.admin(a, :delete, "/v1/tenants/acme/rate-limit"), ["acme"])

  suspend =
    answer.(
      Drill.admin(a, :put, "/v1/tenants/acme/suspension", %{"mode" => "reject"}),
      ["acme"]
    )

  resume = answer.(Drill.admin(a, :delete, "/v1/tenants/acme/suspension"), ["acme"])

  bulk_with =
    Drill.admin(a, :put, "/v1/rate-limits", %{
      "tenants" => %{"acme" => limit.(9), "globex" => limit.(9), "initech" => limit.(9)}
    })

  refused_puts = store_puts.() - puts_before
  audit_rows = rows_on_a.() - rows_before
  record_intact = record.("acme") == acme_before
  bulk_none = record.("globex") == nil and record.("initech") == nil

  enforced_a = status.(a, "acme")
  enforced_b = status.(b, "acme")
  enforced = if enforced_a == enforced_b, do: enforced_a, else: {enforced_a, enforced_b}

  {other_tenant, _, _} = put_limit.(a, "hooli", 7)

  {bulk_without, _, _} =
    Drill.admin(a, :put, "/v1/rate-limits", %{
      "tenants" => %{"globex" => limit.(9), "initech" => limit.(9)}
    })

  bulk_atomic =
    unreadable?.(bulk_with, ["acme"]) and bulk_none and bulk_without == 200 and
      match?(%{"limit" => %{"rate" => 9}}, JSON.decode!(record.("globex")))

  # ── a record that is not a JSON object ────────────────────────────────────

  later_release.([{"umbrella", "[1, 2]"}])
  not_object = answer.(put_limit.(a, "umbrella", 5), ["umbrella"])
  not_object_kept = record.("umbrella") == "[1, 2]"

  # ── a suspension with a key this release does not know ────────────────────

  until = System.os_time(:millisecond) + 86_400_000

  later_release.([
    {"vandelay",
     JSON.encode!(%{
       "limit" => nil,
       "suspension" => %{"mode" => "reject", "reason" => nil, "since" => 1, "until" => until}
     })}
  ])

  vandelay_enforced = status.(a, "vandelay")
  suspension_key = answer.(put_limit.(a, "vandelay", 5), ["vandelay"])

  suspension_key_kept =
    match?(%{"suspension" => %{"until" => ^until}}, JSON.decode!(record.("vandelay")))

  # ── a conflict whose answered record A cannot read whole ──────────────────

  PolicyStore.hold_changes(agent, PolicyStore.version(agent))

  PolicyStore.write(agent, [
    {"wayne",
     JSON.encode!(%{
       "limit" => nil,
       "suspension" => %{"mode" => "reject", "since" => 1, "until" => until}
     })}
  ])

  wayne_before = record.("wayne")
  puts_before = store_puts.()
  conflict_then_unreadable = answer.(put_limit.(a, "wayne", 5), ["wayne"])
  store_calls = store_puts.() - puts_before
  wayne_intact = record.("wayne") == wayne_before
  PolicyStore.release_changes(agent)

  # ── rewritten readable ────────────────────────────────────────────────────

  later_release.([{"acme", JSON.encode!(acme_parts)}])
  {cleared, _, _} = put_limit.(a, "acme", 100)

  cleared_record =
    match?(
      %{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}},
      JSON.decode!(record.("acme"))
    )

  # ── the erase ─────────────────────────────────────────────────────────────

  erased = erase.("vandelay") and erase.("umbrella")
  marks_left = RateLimiter.unreadable(a.instance) |> Map.take(["vandelay", "umbrella"])
  {recreated, _, _} = put_limit.(a, "umbrella", 5)
  erase_result = if erased and marks_left == %{} and recreated == 200, do: :ok, else: :failed

  checks = [
    {put == 409 and delete == 409 and suspend == 409 and resume == 409,
     "acme's writes on A answered #{put}, #{delete}, #{suspend}, #{resume}"},
    {record_intact,
     "the store's acme record was #{acme_before} and is #{inspect(record.("acme"))}"},
    {audit_rows == 0 and refused_puts == 0,
     "the refused writes left #{audit_rows} audit rows and made #{refused_puts} store calls"},
    {enforced == 403, "acme's hooks were answered #{inspect(enforced)} (A, B)"},
    {bulk_atomic,
     "the bulk write with acme answered #{inspect(bulk_with)} (none written: #{bulk_none}), " <>
       "without it #{bulk_without}"},
    {other_tenant == 200, "a PUT for hooli answered #{other_tenant}"},
    {not_object == 409 and not_object_kept,
     "umbrella's PUT answered #{not_object}; its record is #{inspect(record.("umbrella"))}"},
    {vandelay_enforced == 403 and suspension_key == 409,
     "vandelay's hook answered #{vandelay_enforced}, its PUT #{suspension_key}"},
    {suspension_key_kept, "the store's vandelay record is #{inspect(record.("vandelay"))}"},
    {conflict_then_unreadable == 409 and store_calls == 1 and wayne_intact,
     "the conflicting PUT for wayne answered #{conflict_then_unreadable} after " <>
       "#{store_calls} store calls; record kept: #{wayne_intact}"},
    {cleared == 200 and cleared_record,
     "after the rewrite acme's PUT answered #{cleared}; the store holds #{inspect(record.("acme"))}"},
    {erase_result == :ok,
     "the erases completed: #{erased}; marks left #{inspect(marks_left)}; " <>
       "recreating umbrella answered #{recreated}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put: put,
       delete: delete,
       suspend: suspend,
       resume: resume,
       record_intact: record_intact,
       audit_rows: audit_rows,
       enforced: enforced,
       bulk_atomic: bulk_atomic,
       other_tenant: other_tenant,
       not_object: not_object,
       suspension_key: suspension_key,
       suspension_key_kept: suspension_key_kept,
       conflict_then_unreadable: conflict_then_unreadable,
       store_calls: store_calls,
       cleared: cleared,
       erase: erase_result}

    {false, why} ->
      {:error, why}
  end
end
