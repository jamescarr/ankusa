# QUO-2: a quota on a limit the config holds, enforced at ingest (ADR 0007 §1,
# §2, §4), through the real router. Five hooks of `acme` against a default of
# `hooks: 3` a day are 201, 201, 201, 429, 429, the 429s say `quota_exceeded`
# with a `Retry-After` of at most the day's end plus the tenant's spread, and
# the store holds three; `globex` has a count of its own; `bytes-co`'s byte
# quota admits a 6-byte body and refuses the next; a duplicate and a forged
# hook spend nothing; the count survives a restart; and `/metrics` counts the
# two refusals with their tenant and action.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.Quota

fn ->
  quota = %{period: :day, hooks: 3}
  secret = "whsec_" <> Base.encode64("quota-reject-drill")
  # The day's end plus a spread of up to 899 s, in whole seconds.
  ceiling = 87_299

  config =
    Drill.edge(
      rate_limits: %{
        default: %{rate: 1000, burst: 1000, quota: quota},
        tenants: %{"bytes-co" => %{rate: 1000, burst: 1000, quota: %{period: :day, bytes: 10}}}
      },
      sources: %{
        "signed" => [
          verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: secret},
          on_verify_failure: :reject,
          sinks: [{Bench.TenantDrill.Sink, []}]
        ],
        "deduped" => [
          verifier: {Ankusa.Verifier.None, []},
          trust_url_tenant: true,
          dedupe: %{header: "x-event-id"},
          sinks: [{Bench.TenantDrill.Sink, []}]
        ]
      }
    )

  answers = for _ <- 1..5, do: Drill.post(config, "acme")
  statuses = Enum.map(answers, &elem(&1, 0))
  refusals = Enum.drop(answers, 3)
  errors = Enum.map(refusals, fn {_status, body, _headers} -> body["error"] end)

  waits =
    for {_status, _body, headers} <- refusals do
      case List.keyfind(headers, "retry-after", 0) do
        {_, value} -> String.to_integer(value)
        nil -> nil
      end
    end

  stored = Drill.stored(config, "acme")

  counted =
    Drill.metric(config, "ankusa_quota_exceeded_total", tenant_id: "acme", action: "rejected")

  {other_tenant, _, _} = Drill.post(config, "globex")

  bytes =
    for _ <- 1..2 do
      {status, _, _} = Drill.post(config, "bytes-co", "demo", "123456")
      status
    end

  duplicate =
    for _ <- 1..2 do
      {status, body, _} =
        Drill.post(config, "dupes-co", "deduped", "{}", [{"x-event-id", "evt-1"}])

      {status, body["duplicate"] == true}
    end

  duplicate_used = Quota.usage(config.instance, "dupes-co", quota).hooks

  forged_headers = [
    {"webhook-id", "msg_forged"},
    {"webhook-timestamp", Integer.to_string(System.system_time(:second))},
    {"webhook-signature", "v1,deadbeef"}
  ]

  {forged, _, _} = Drill.post(config, "acme", "signed", "{}", forged_headers)
  used_after_forged = Quota.usage(config.instance, "acme", quota).hooks

  config = Drill.restart(config)
  {after_restart, _, _} = Drill.post(config, "acme")
  Drill.stop(config)

  checks = [
    {statuses == [201, 201, 201, 429, 429], "five hooks of acme answered #{inspect(statuses)}"},
    {errors == ["quota_exceeded", "quota_exceeded"], "the refusals said #{inspect(errors)}"},
    {Enum.all?(waits, &(is_integer(&1) and &1 in 1..ceiling)) and
       Enum.max(waits) - Enum.min(waits) <= 1,
     "the refusals asked for Retry-After #{inspect(waits)}, not one wait of 1 to #{ceiling} s"},
    {stored == 3, "the store holds #{stored} of acme's hooks"},
    {counted == 2,
     "ankusa_quota_exceeded_total{tenant_id=acme,action=rejected} is #{inspect(counted)}"},
    {other_tenant == 201, "globex's first hook answered #{other_tenant}"},
    {bytes == [201, 429], "two 6-byte bodies of bytes-co answered #{inspect(bytes)}"},
    {duplicate == [{201, false}, {201, true}] and duplicate_used == 1,
     "a duplicate answered #{inspect(duplicate)} and left a count of #{duplicate_used}"},
    {forged == 401, "a forged hook answered #{forged}"},
    {used_after_forged == 3, "acme's count after a forged hook is #{used_after_forged}"},
    {after_restart == 429, "acme's hook after a restart answered #{after_restart}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       statuses: statuses,
       error: hd(errors),
       stored: stored,
       other_tenant: other_tenant,
       bytes: bytes,
       forged: forged,
       used_after_forged: used_after_forged,
       after_restart: after_restart}

    {false, why} ->
      {:error, why}
  end
end
