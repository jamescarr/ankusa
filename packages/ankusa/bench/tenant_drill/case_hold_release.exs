# HLD-5: held hooks leave the pen's policy class by a release or by expiry
# (ADR 0007 §5, ADR 0008 §2). A tenant on `quota: {period: day, hooks: 3}`
# has three hooks delivered and two more held with `Hold.put/4` (nothing at
# ingest holds a hook before HLD-6). Over the real admin router,
# `POST /v1/replays {"kind":"quarantine","class":"policy","tenant":"acme"}` is
# 202 and the job reaches `done` with `moved: 2`: the sink has five
# deliveries, the two released ones with their own ids and the job's id as
# `replay_id`; the tenant's share is empty, its quota usage is still 3 (a
# release charges nothing), and a verification-class entry beside them is
# untouched. Then `Hold.expire/1`, with a paused policy-class job whose
# `since` lies between two holds of a tenant on `hold: {days: 1}`, deletes
# the older one with one `quarantine.retention` row naming the class and the
# tenant, and keeps the one the live job can still reach.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{Hold, Quarantine, Quota, RateLimiter}

fn ->
  quota = %{period: :day, hooks: 3}
  day = 86_400_000

  config =
    Drill.edge(
      rate_limits: %{
        default: %{rate: 1_000_000, burst: 1_000_000, quota: quota},
        tenants: %{"lapsed" => %{rate: 1_000_000, burst: 1_000_000, hold: %{days: 1}}}
      }
    )

  inst = config.instance
  now = System.system_time(:millisecond)

  hold = fn tenant, received_at ->
    env = %{Drill.envelope(tenant) | received_at: received_at}
    :ok = Hold.put(inst, env, :quota_exceeded, RateLimiter.hold_share(inst, tenant))
    env
  end

  await = fn await, fun, deadline ->
    case fun.() do
      {:ok, value} ->
        {:ok, value}

      :retry ->
        if System.monotonic_time(:millisecond) > deadline,
          do: :timeout,
          else: Process.sleep(20) && await.(await, fun, deadline)
    end
  end

  # ── the release ───────────────────────────────────────────────────────────

  posts = for _ <- 1..3, do: Drill.post(config, "acme") |> elem(0)
  {refused, _, _} = Drill.post(config, "acme")
  held_envs = for i <- 1..2, do: hold.("acme", now - 1_000 + i)
  verification = Drill.envelope("acme")
  :ok = Quarantine.put(inst, verification, :bad_signature)
  held = Hold.held(inst, "acme").hooks
  _before = Drill.delivered(config)

  {create_status, %{"id" => job_id}, _} =
    Drill.admin(config, :post, "/v1/replays", %{
      "kind" => "quarantine",
      "class" => "policy",
      "tenant" => "acme"
    })

  job =
    await.(
      await,
      fn ->
        case Drill.admin(config, :get, "/v1/replays/#{job_id}") do
          {200, %{"state" => "done"} = job, _} -> {:ok, job}
          _ -> :retry
        end
      end,
      System.monotonic_time(:millisecond) + 30_000
    )

  delivered = Drill.delivered(config)
  held_ids = MapSet.new(held_envs, & &1.id)

  replayed =
    Enum.filter(delivered, fn {tenant, id, replay_id} ->
      tenant == "acme" and replay_id == job_id and MapSet.member?(held_ids, id)
    end)

  held_after = Hold.held(inst, "acme").hooks
  used = Quota.usage(inst, "acme", quota).hooks
  {:ok, pen_entries} = Quarantine.recent(inst, 10)
  {:ok, pen} = Quarantine.held(inst)

  # ── the expiry ────────────────────────────────────────────────────────────

  older = hold.("lapsed", now - 5 * day)
  newer = hold.("lapsed", now - 2 * day)
  # A policy job kept live (paused) whose `since` lies between the two: what
  # it can reach stays. Its tenant has enough holds that it cannot finish
  # between its start and its pause, at one hook a tick.
  for i <- 1..20, do: hold.("slow", now - i)

  {202, %{"id" => slow_id}, _} =
    Drill.admin(config, :post, "/v1/replays", %{
      "kind" => "quarantine",
      "class" => "policy",
      "tenant" => "slow",
      "since" => now - 3 * day,
      "rate" => 1
    })

  {pause_status, %{"state" => paused}, _} =
    Drill.admin(config, :patch, "/v1/replays/#{slow_id}", %{"state" => "paused"})

  expired = Hold.expire(inst)
  {:ok, lapsed_left} = Hold.recent(inst, 10, %{tenants: ["lapsed"]})
  {:ok, %{entries: retention_rows}} = Ankusa.Audit.list(inst, action: "quarantine.retention")

  checks = [
    {posts == [201, 201, 201] and refused == 429,
     "acme's hooks were answered #{inspect(posts)} then #{refused}"},
    {held == 2, "acme holds #{held} hooks before the release"},
    {create_status == 202, "POST /v1/replays answered #{create_status}"},
    {match?({:ok, %{"moved" => 2, "skipped" => 0}}, job), "the job ended #{inspect(job)}"},
    {length(delivered) == 5, "the sink has #{length(delivered)} deliveries"},
    {length(replayed) == 2,
     "#{length(replayed)} of the released hooks reached the sink with the job's id"},
    {held_after == 0, "acme still holds #{held_after} hooks"},
    {used == 3, "acme's quota usage is #{used}"},
    {Enum.map(pen_entries, & &1.id) == [verification.id] and pen.entries == 1,
     "the verification class holds #{inspect(pen_entries)}"},
    {pen.claims == 0, "#{pen.claims} claims are left"},
    {pause_status == 200 and paused == "paused", "the slow job is #{paused}"},
    {match?({:ok, %{deleted: 1}}, expired), "Hold.expire/1 answered #{inspect(expired)}"},
    {Enum.map(lapsed_left, & &1.id) == [newer.id],
     "lapsed holds #{inspect(Enum.map(lapsed_left, & &1.id))}, expected only #{newer.id} " <>
       "(#{older.id} expired)"},
    {match?(
       [
         %{tenant: "lapsed", detail: %{"class" => "policy", "tenant" => "lapsed", "deleted" => 1}}
       ],
       retention_rows
     ), "the retention rows are #{inspect(retention_rows)}"}
  ]

  Drill.stop(config)

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       held: held,
       moved: elem(job, 1)["moved"],
       delivered: length(delivered),
       replayed: length(replayed),
       held_after: held_after,
       used: used,
       expired: elem(expired, 1).deleted}

    {false, why} ->
      {:error, why}
  end
end
