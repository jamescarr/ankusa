# FLT-3: overrides and suspensions shared by a fleet (ADR 0007 §10), through
# the real routers. Two edge nodes with `rate_limits.overrides: :fleet` on one
# in-memory policy store (`Ankusa.Test.PolicyStore`, compiled with the library
# under MIX_ENV=test: the records, a version per change and an id, as the
# Redis store of FLT-5 keeps them), each mirroring it every second
# (`Ankusa.Edge.PolicySync`).
#
#   * `PUT …/rate-limit` on A is B's effective limit, `source: override`,
#     within 2 s;
#   * `PUT …/suspension` on A makes B answer `403 tenant_suspended` within 2 s,
#     and A's `tenant.suspend` audit row carries the store's version of the
#     write as its `revision`;
#   * `DELETE` of the suspension and of the override on B: gone on A within 2 s;
#   * two bulk `PUT /v1/rate-limits` of 600 and 700 tenants on A, back to back:
#     all 1 300 on B within 5 s (a burst that ends in the middle of a page);
#   * the store refusing: `PUT …/rate-limit` and `PUT …/suspension` are
#     `503 store_unavailable`, neither node changed and neither wrote an audit
#     row;
#   * A restarted while the store is unreachable serves the overrides it had
#     and reports `ankusa_fleet_limiter_degraded{kind="policy"} 1`, and `0`
#     once the store answers again;
#   * the store emptied under a new id (it lost its data): both nodes keep their
#     overrides and the store holds them all again within 5 s;
#   * a tenant erased through A has no record and no version left in the store.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.RateLimiter
alias Ankusa.Test.PolicyStore

fn ->
  {:ok, agent} = PolicyStore.start()
  fleet = [rate_limits: %{overrides: :fleet}, fleet: %{store: {PolicyStore, agent: agent}}]
  a = Drill.edge(fleet)
  b = Drill.edge(fleet)

  # `true` once `check` holds, within `ms`.
  within = fn ms, check ->
    deadline = System.monotonic_time(:millisecond) + ms

    Stream.repeatedly(fn ->
      ok? = check.()
      unless ok?, do: Process.sleep(50)
      ok?
    end)
    |> Enum.find(fn ok? -> ok? or System.monotonic_time(:millisecond) > deadline end)
    |> Kernel.==(true)
  end

  limit_of = fn config, tenant ->
    {200, body, _} = Drill.admin(config, :get, "/v1/tenants/#{tenant}/rate-limit")
    body
  end

  status = fn config, tenant -> config |> Drill.post(tenant) |> elem(0) end
  audit_rows = fn config -> length(elem(Ankusa.Audit.page(config.instance, 0, 100_000), 1)) end

  overrides = fn config ->
    config.instance
    |> RateLimiter.page(nil, 10_000)
    |> Map.fetch!(:tenants)
    |> Enum.count(&match?({_, _, :override}, &1))
  end

  # ── a write on A, in force on B ───────────────────────────────────────────

  {put_status, _, _} =
    Drill.admin(a, :put, "/v1/tenants/acme/rate-limit", %{"rate" => 100, "burst" => 200})

  put_seen =
    within.(2_000, fn ->
      match?(%{"source" => "override", "rate" => 100, "burst" => 200}, limit_of.(b, "acme"))
    end)

  {suspend_status, suspended, _} =
    Drill.admin(a, :put, "/v1/tenants/acme/suspension", %{"mode" => "reject"})

  suspend_seen = if within.(2_000, fn -> status.(b, "acme") == 403 end), do: 403, else: 201
  suspend_version = PolicyStore.versions(agent)["acme"]

  {_, %{"entries" => suspend_rows}, _} =
    Drill.admin(a, :get, "/v1/audit?action=tenant.suspend&tenant=acme")

  # ── deletes on B, in force on A ───────────────────────────────────────────

  {lift_status, _, _} = Drill.admin(b, :delete, "/v1/tenants/acme/suspension")
  {delete_status, _, _} = Drill.admin(b, :delete, "/v1/tenants/acme/rate-limit")

  delete_seen =
    within.(2_000, fn ->
      status.(a, "acme") == 201 and limit_of.(a, "acme")["source"] == "default"
    end)

  # ── a burst of bulk writes ────────────────────────────────────────────────

  bulk = fn range ->
    tenants =
      Map.new(
        range,
        &{"t#{String.pad_leading(to_string(&1), 4, "0")}", %{"rate" => 50, "burst" => 50}}
      )

    {status, body, _} = Drill.admin(a, :put, "/v1/rate-limits", %{"tenants" => tenants})
    {status, body["put"]}
  end

  bulk_puts = [bulk.(1..600), bulk.(601..1300)]
  within.(5_000, fn -> overrides.(b) == 1300 end)
  bulk_seen = overrides.(b)

  # ── the store refusing ────────────────────────────────────────────────────

  rows_before = {audit_rows.(a), audit_rows.(b)}
  PolicyStore.down(agent)

  {refused_put, refused_body, _} =
    Drill.admin(a, :put, "/v1/tenants/globex/rate-limit", %{"rate" => 1, "burst" => 1})

  {refused_suspend, _, _} =
    Drill.admin(a, :put, "/v1/tenants/globex/suspension", %{"mode" => "reject"})

  unchanged? =
    limit_of.(a, "globex")["source"] == "default" and status.(a, "globex") == 201 and
      limit_of.(b, "globex")["source"] == "default" and status.(b, "globex") == 201

  rows_after = {audit_rows.(a), audit_rows.(b)}
  PolicyStore.up(agent)

  # ── a boot without the store ──────────────────────────────────────────────

  {initech_status, _, _} =
    Drill.admin(a, :put, "/v1/tenants/initech/rate-limit", %{"rate" => 7, "burst" => 7})

  PolicyStore.down(agent)
  a = Drill.restart(a)
  cached? = match?(%{"source" => "override", "rate" => 7}, limit_of.(a, "initech"))

  degraded? =
    within.(3_000, fn ->
      Drill.metric(a, "ankusa_fleet_limiter_degraded", kind: "policy") == 1
    end)

  PolicyStore.up(agent)

  recovered? =
    within.(3_000, fn ->
      Drill.metric(a, "ankusa_fleet_limiter_degraded", kind: "policy") == 0
    end)

  boot_without_store = if cached? and degraded? and recovered?, do: "cached", else: "lost"

  # ── the store loses its data ──────────────────────────────────────────────

  PolicyStore.reset(agent)

  reseeded? =
    within.(5_000, fn -> map_size(PolicyStore.records(agent)) == 1301 end) and
      overrides.(a) == 1301 and overrides.(b) == 1301

  store_lost = if reseeded?, do: "reseeded", else: "emptied"

  # ── an erase ──────────────────────────────────────────────────────────────

  {erase_status, _, _} = Drill.admin(a, :delete, "/v1/tenants/initech?confirm=initech")

  erase_done =
    within.(30_000, fn ->
      match?(
        {200, %{"state" => "erased"}, _},
        Drill.admin(a, :get, "/v1/tenants/initech/erase")
      )
    end)

  erased =
    if erase_done and not Map.has_key?(PolicyStore.records(agent), "initech") and
         not Map.has_key?(PolicyStore.versions(agent), "initech"),
       do: "forgotten",
       else: "kept"

  checks = [
    {put_status == 200 and put_seen,
     "PUT on A answered #{put_status}; B's limit for acme is #{inspect(limit_of.(b, "acme"))}"},
    {suspend_status == 200 and suspend_seen == 403,
     "PUT suspension on A answered #{suspend_status}; B answered acme's hook #{suspend_seen}"},
    {suspended["revision"] == suspend_version and
       match?([%{"revision" => ^suspend_version}], suspend_rows),
     "the suspension's revision is #{inspect(suspended["revision"])}, its audit rows " <>
       "#{inspect(suspend_rows)}, the store's version #{inspect(suspend_version)}"},
    {lift_status == 204 and delete_status == 204 and delete_seen,
     "DELETEs on B answered #{lift_status}, #{delete_status}; A's limit for acme is " <>
       inspect(limit_of.(a, "acme"))},
    {bulk_puts == [{200, 600}, {200, 700}] and bulk_seen == 1300,
     "the bulk writes answered #{inspect(bulk_puts)}; B holds #{bulk_seen} overrides"},
    {refused_put == 503 and refused_body == %{"error" => "store_unavailable"} and
       refused_suspend == 503,
     "with the store refusing, PUTs answered #{refused_put} #{inspect(refused_body)}, " <>
       "#{refused_suspend}"},
    {unchanged? and rows_before == rows_after,
     "a refused write changed a node (#{unchanged?}) or wrote audit rows " <>
       "(#{inspect(rows_before)} -> #{inspect(rows_after)})"},
    {initech_status == 200 and boot_without_store == "cached",
     "restarted without the store: cached #{cached?}, degraded #{degraded?}, " <>
       "recovered #{recovered?}"},
    {store_lost == "reseeded",
     "after the store lost its data it holds #{map_size(PolicyStore.records(agent))} records; " <>
       "A #{overrides.(a)}, B #{overrides.(b)} overrides"},
    {erase_status == 202 and erased == "forgotten",
     "the erase answered #{erase_status}, done #{erase_done}; the store still has initech"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put_seen: put_seen,
       suspend_seen: suspend_seen,
       delete_seen: delete_seen,
       bulk_seen: bulk_seen,
       boot_without_store: boot_without_store,
       store_lost: store_lost,
       erased: erased}

    {false, why} ->
      {:error, why}
  end
end
