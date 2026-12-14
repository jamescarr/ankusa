# SUS-1: suspend a tenant (ADR 0007 §6), through the real routers. `acme`
# has a limit of `rate: 0.001, burst: 2` (two hooks, then nothing for a long
# while) and a day quota, so a suspended hook that spent anything would show.
#
#   * `PUT …/suspension {"mode":"reject","reason":"non-payment"}`: acme's hooks
#     are `403 {"error":"tenant_suspended"}`, globex's are `201`, a forged hook
#     on a `reject` source is still `401`, acme's quota count stays 0,
#     `ankusa_ingest_requests_total{outcome="tenant_suspended"}` counts the
#     refusals and `ankusa_tenants_suspended` is 1;
#   * `PUT` again with `mode: quarantine`: `since` is kept and the revision
#     rises; a verified hook is `202 {"status":"quarantined","reason":
#     "suspended"}` and held in acme's share (listed under `class=policy`,
#     `reason=suspended`), a flagged one is `403`;
#   * `DELETE`: `204`, and acme's next two hooks are `201` (its burst is whole:
#     the refusals spent none of it), the third `429`; a second `DELETE` is
#     `404 not_suspended`; the `tenant.resume` audit row's revision is above
#     both writes';
#   * suspended again, the suspension survives a restart, `since` and
#     `revision` included.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{Hold, Quota}
alias Ankusa.Tenant.Suspension

fn ->
  secret = "whsec_" <> Base.encode64("drill-suspension-secret")
  quota = %{period: :day, hooks: 100}

  signed = fn verify_failure ->
    [
      verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: secret},
      trust_url_tenant: true,
      on_verify_failure: verify_failure,
      sinks: [{Drill.Sink, []}]
    ]
  end

  config =
    Drill.edge(
      rate_limits: %{tenants: %{"acme" => %{rate: 0.001, burst: 2, quota: quota}}},
      sources: %{"signed" => signed.(:reject), "flagging" => signed.(:accept_flag)}
    )

  inst = config.instance

  forged = [
    {"webhook-id", "msg_forged"},
    {"webhook-timestamp", to_string(System.system_time(:second))},
    {"webhook-signature", "v1,deadbeef"}
  ]

  status = fn tenant, source -> config |> Drill.post(tenant, source) |> elem(0) end

  # ── reject ────────────────────────────────────────────────────────────────

  {put_reject, set, _} =
    Drill.admin(config, :put, "/v1/tenants/acme/suspension", %{
      "mode" => "reject",
      "reason" => "non-payment"
    })

  rejected = for _ <- 1..3, do: Drill.post(config, "acme")
  reject_statuses = Enum.map(rejected, &elem(&1, 0))
  reject_bodies = Enum.map(rejected, &elem(&1, 1))
  other_tenant = status.("globex", "demo")
  forged_status = config |> Drill.post("acme", "signed", "{}", forged) |> elem(0)
  used_while_rejected = Quota.usage(inst, "acme", quota).hooks

  refusals =
    Drill.metric(config, "ankusa_ingest_requests_total",
      tenant_id: "acme",
      outcome: "tenant_suspended"
    )

  suspended_gauge = Drill.metric(config, "ankusa_tenants_suspended")

  # ── quarantine ────────────────────────────────────────────────────────────

  {put_quarantine, change, _} =
    Drill.admin(config, :put, "/v1/tenants/acme/suspension", %{"mode" => "quarantine"})

  {held_status, held_body, _} = Drill.post(config, "acme")
  held = Hold.held(inst, "acme").hooks

  {list_status, %{"entries" => listed}, _} =
    Drill.admin(config, :get, "/v1/quarantine?class=policy&tenant=acme&reason=suspended")

  flagged = config |> Drill.post("acme", "flagging", "{}", forged) |> elem(0)
  used_while_held = Quota.usage(inst, "acme", quota).hooks

  # ── resume ────────────────────────────────────────────────────────────────

  {delete_status, _, _} = Drill.admin(config, :delete, "/v1/tenants/acme/suspension")
  resumed = for _ <- 1..3, do: status.("acme", "demo")
  {delete_again, not_suspended, _} = Drill.admin(config, :delete, "/v1/tenants/acme/suspension")

  {_, %{"entries" => resume_rows}, _} =
    Drill.admin(config, :get, "/v1/audit?action=tenant.resume&tenant=acme")

  resume_revision =
    case resume_rows do
      [%{"revision" => revision}] -> revision
      _ -> nil
    end

  # ── restart ───────────────────────────────────────────────────────────────

  {_, again, _} = Drill.admin(config, :put, "/v1/tenants/acme/suspension", %{"mode" => "reject"})
  before_restart = Suspension.get(inst, "acme")
  config = Drill.restart(config)
  after_restart = status.("acme", "demo")
  after_restart_suspension = Suspension.get(inst, "acme")

  revisions = [set["revision"], change["revision"], resume_revision, again["revision"]]
  rising? = Enum.all?(revisions, &is_integer/1) and revisions == Enum.sort(Enum.uniq(revisions))

  checks = [
    {put_reject == 200 and set["mode"] == "reject" and set["reason"] == "non-payment",
     "PUT reject answered #{put_reject} #{inspect(set)}"},
    {reject_statuses == [403, 403, 403],
     "acme's hooks under reject answered #{inspect(reject_statuses)}"},
    {Enum.all?(reject_bodies, &(&1 == %{"error" => "tenant_suspended"})),
     "the 403s said #{inspect(reject_bodies)}"},
    {other_tenant == 201, "globex's hook answered #{other_tenant}"},
    {forged_status == 401, "a forged hook of acme answered #{forged_status}"},
    {used_while_rejected == 0, "acme's quota counted #{used_while_rejected} while rejected"},
    {refusals == 3,
     "ankusa_ingest_requests_total{outcome=tenant_suspended,tenant_id=acme} is #{inspect(refusals)}"},
    {suspended_gauge == 1, "ankusa_tenants_suspended is #{inspect(suspended_gauge)}"},
    {put_quarantine == 200 and change["since"] == set["since"],
     "PUT quarantine answered #{put_quarantine} #{inspect(change)} after #{inspect(set)}"},
    {held_status == 202 and held_body == %{"status" => "quarantined", "reason" => "suspended"},
     "a hook under quarantine answered #{held_status} #{inspect(held_body)}"},
    {held == 1, "acme's share holds #{held} hooks"},
    {list_status == 200 and match?([%{"class" => "policy", "reason" => "suspended"}], listed),
     "GET /v1/quarantine?class=policy answered #{list_status} #{inspect(listed)}"},
    {flagged == 403, "a flagged hook under quarantine answered #{flagged}"},
    {used_while_held == 0, "acme's quota counted #{used_while_held} while held"},
    {delete_status == 204, "DELETE answered #{delete_status}"},
    {resumed == [201, 201, 429],
     "acme's hooks after the lift answered #{inspect(resumed)} (its burst of two was spent?)"},
    {delete_again == 404 and not_suspended == %{"error" => "not_suspended"},
     "a second DELETE answered #{delete_again} #{inspect(not_suspended)}"},
    {after_restart == 403, "acme's hook after a restart answered #{after_restart}"},
    {after_restart_suspension == before_restart and before_restart != nil,
     "the suspension after a restart is #{inspect(after_restart_suspension)}, " <>
       "before it #{inspect(before_restart)}"},
    {rising?, "the revisions (set, change, resume, set again) are #{inspect(revisions)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       reject: hd(reject_statuses),
       quarantine: held_status,
       held: held,
       flagged: flagged,
       resumed: hd(resumed),
       after_restart: after_restart,
       revisions: "rising"}

    {false, why} ->
      {:error, why}
  end
end
