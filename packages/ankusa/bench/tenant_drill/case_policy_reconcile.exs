# FLT-4: a suspension write nobody saw finish is settled from the fleet's
# state, and announced (ADR 0007 §10). One edge node with
# `rate_limits.overrides: :fleet` on the in-memory policy store of
# `case_policy_sync` (`Ankusa.Test.PolicyStore`) and a lifecycle sink that
# records every CloudEvent. Under that key a suspension write is a dual write:
# the pending audit row, the store's write, then the row's finish. The case
# leaves the pending row as a writer killed before its finish would
# (`Audit.begin/3` and no `finish/3`), and restarts the node each time:
#
#   * acme: the store took the suspension. The node settles the row as `ok`
#     and announces one `io.ankusa.tenant.suspended` carrying that suspension
#     and the store's version of the write as its `revision`; acme's hooks are
#     `403`;
#   * globex: the store never got it. The row is `failed`, nothing is
#     announced, and globex's hooks are `201`;
#   * initech: suspended through the admin API, then a change of its reason
#     left pending while another node lifted the suspension in the store. The
#     row stays `interrupted` and announces what is there now:
#     `io.ankusa.tenant.resumed`, with a revision above the suspension's;
#   * no suspension row ever produces `io.ankusa.tenant.deleted`, which is an
#     erase.

defmodule Bench.TenantDrill.PolicyReconcileSink do
  @moduledoc false
  # Records each lifecycle event it is handed, decoded, under the case's key.
  @behaviour Ankusa.Sink

  @impl true
  def deliver(env, _ctx, opts) do
    key = {:lifecycle_event, Keyword.fetch!(opts, :key), System.unique_integer([:monotonic])}
    :ets.insert(Bench.TenantDrill, {key, JSON.decode!(env.body)})
    :ok
  end
end

alias Bench.TenantDrill, as: Drill
alias Ankusa.Audit
alias Ankusa.Audit.Context
alias Ankusa.Tenant.Suspension
alias Ankusa.Test.PolicyStore

fn ->
  key = make_ref()
  {:ok, agent} = PolicyStore.start()

  config =
    Drill.edge(
      rate_limits: %{overrides: :fleet},
      fleet: %{store: {PolicyStore, agent: agent}},
      lifecycle: %{sinks: [{Bench.TenantDrill.PolicyReconcileSink, key: key}]}
    )

  inst = config.instance

  events = fn ->
    Drill
    |> :ets.match({{:lifecycle_event, key, :_}, :"$1"})
    |> Enum.map(fn [event] -> event end)
  end

  of = fn tenant -> Enum.filter(events.(), &(&1["subject"] == tenant)) end

  # The value `check` returns once it is truthy, within `ms`; `nil` after.
  within = fn ms, check ->
    deadline = System.monotonic_time(:millisecond) + ms

    Stream.repeatedly(fn ->
      value = check.()
      unless value, do: Process.sleep(50)
      value
    end)
    |> Enum.find(fn value -> value || System.monotonic_time(:millisecond) > deadline end)
    |> then(&(&1 || nil))
  end

  # The finished audit row of `action` for `tenant`, once it is in the trail.
  finished = fn action, tenant ->
    within.(10_000, fn ->
      {:ok, entries} = Audit.page(inst, 0, 100_000)

      Enum.find_value(entries, fn
        {_seq, {:ok, %{action: ^action, resource: ^tenant} = row}} -> row
        _other -> nil
      end)
    end)
  end

  status = fn tenant -> config |> Drill.post(tenant) |> elem(0) end

  # The pending row a fleet suspension write leaves when its writer dies
  # before the finish: the hashes of the suspension before and after it,
  # without its revision.
  pending = fn tenant, before, after_write ->
    {:ok, _seq} =
      Audit.begin(inst, Context.system(), %{
        action: "tenant.suspend",
        tenant: tenant,
        resource: tenant,
        before_hash: Suspension.digest(inst, before),
        after_hash: Suspension.digest(inst, after_write),
        detail: %{"mode" => "reject", "reason" => after_write.reason}
      })
  end

  # What the writer sent the store: the tenant's record, or `nil` for none,
  # against the tenant's last change, so the store takes it.
  write_store = fn tenant, suspension ->
    json =
      suspension &&
        JSON.encode!(%{
          "limit" => nil,
          "suspension" => %{
            "mode" => Atom.to_string(suspension.mode),
            "reason" => suspension.reason,
            "since" => suspension.since
          }
        })

    expected = Map.get(PolicyStore.versions(agent), tenant, 0)
    {:ok, [version]} = PolicyStore.policy_put_many(inst, [{tenant, json, expected}], 1_000)
    version
  end

  try do
    # ── applied: the store took it ────────────────────────────────────────
    unpaid = %{mode: :reject, reason: "unpaid", since: System.os_time(:millisecond)}
    pending.("acme", nil, unpaid)
    applied_version = write_store.("acme", unpaid)
    Drill.restart(config)

    applied_event = within.(15_000, fn -> List.first(of.("acme")) end)
    applied_row = finished.("tenant.suspend", "acme")
    acme_status = status.("acme")

    # ── not applied: the store never got it ───────────────────────────────
    pending.("globex", nil, %{unpaid | since: System.os_time(:millisecond)})
    Drill.restart(config)

    not_applied_row = finished.("tenant.suspend", "globex")
    Process.sleep(500)
    globex_events = of.("globex")
    globex_status = status.("globex")

    # ── diverged: another node lifted it meanwhile ────────────────────────
    {put_status, %{"revision" => suspended_revision}, _} =
      Drill.admin(config, :put, "/v1/tenants/initech/suspension", %{
        "mode" => "reject",
        "reason" => "unpaid"
      })

    within.(5_000, fn -> of.("initech") != [] end)
    current = Suspension.get(inst, "initech")
    pending.("initech", current, %{current | reason: "abuse"})
    write_store.("initech", nil)
    Drill.restart(config)

    diverged_event =
      within.(15_000, fn ->
        Enum.find(of.("initech"), &(&1["type"] != "io.ankusa.tenant.suspended"))
      end)

    diverged_row =
      within.(10_000, fn ->
        {:ok, entries} = Audit.page(inst, 0, 100_000)

        Enum.find_value(entries, fn
          {_seq, {:ok, %{action: "tenant.suspend", resource: "initech", result: r} = row}}
          when r != "ok" ->
            row

          _other ->
            nil
        end)
      end)

    initech_status = status.("initech")
    erase_events = Enum.count(events.(), &(&1["type"] == "io.ankusa.tenant.deleted"))

    verb = fn
      nil -> "none"
      event -> String.replace_prefix(event["type"], "io.ankusa.tenant.", "")
    end

    checks = [
      {match?(%{"type" => "io.ankusa.tenant.suspended"}, applied_event) and
         length(of.("acme")) == 1 and applied_event["revision"] == applied_version and
         applied_event["data"] == Suspension.event("acme", unpaid),
       "acme's events are #{inspect(of.("acme"))}; the store's version is #{applied_version}"},
      {match?(%{result: "ok"}, applied_row) and applied_row.revision == applied_version,
       "acme's row is #{inspect(applied_row)}"},
      {acme_status == 403, "acme's hook after the restart answered #{acme_status}"},
      {match?(%{result: "failed"}, not_applied_row) and globex_events == [],
       "globex's row is #{inspect(not_applied_row)}, its events #{inspect(globex_events)}"},
      {globex_status == 201, "globex's hook after the restart answered #{globex_status}"},
      {put_status == 200 and match?(%{"type" => "io.ankusa.tenant.resumed"}, diverged_event) and
         diverged_event["data"] == %{"tenant" => "initech"} and
         diverged_event["revision"] > suspended_revision,
       "initech's events are #{inspect(of.("initech"))} (suspended at #{suspended_revision})"},
      {match?(%{result: "interrupted"}, diverged_row),
       "initech's pending row settled as #{inspect(diverged_row)}"},
      {initech_status == 201, "initech's hook after the restart answered #{initech_status}"},
      {erase_events == 0, "#{erase_events} io.ankusa.tenant.deleted events"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         applied: verb.(applied_event),
         not_applied: verb.(List.first(globex_events)),
         diverged: verb.(diverged_event),
         erase_events: erase_events}

      {false, why} ->
        {:error, why}
    end
  after
    :ets.match_delete(Drill, {{:lifecycle_event, key, :_}, :_})
  end
end
