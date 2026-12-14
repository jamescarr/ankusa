# QUO-5: `POST /v1/tenants/{tenant}/quota/reset` (ADR 0007 §3, §8), through the
# real routers with token authentication. A tenant refused with
# `429 quota_exceeded` is reset by an operator: the answer is 200 with the
# count it cleared, one `quota.reset` audit row is written, the stored `q:` row
# is gone, and after a restart the tenant's next hook is 201. A token for
# another tenant is 403 and resets nothing. A `manual` quota refuses (asking
# for an hour, its window having no end) until it is reset; a count of nothing
# resets to nothing and writes no row; a tenant whose limit has no quota is
# `409 no_quota`; a bad tenant is `400 invalid_tenant`.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Admin.Auth.Token
alias Ankusa.Edge.Quota
alias Ankusa.Store.Keys

fn ->
  token = fn id, scopes -> %{id: id, sha256: Token.hash(id), scopes: scopes} end
  bearer = fn id -> [{"authorization", "Bearer " <> id}] end
  every = Ankusa.Principal.scopes()
  day = %{period: :day, hooks: 3}
  manual = %{period: :manual, hooks: 1}

  config =
    Drill.edge(
      admin: %{
        auth: %{
          mode: :token,
          tokens: [
            token.("operator", every ++ ["tenant:*"]),
            token.("globex", every ++ ["tenant:globex"])
          ]
        }
      },
      rate_limits: %{
        tenants: %{
          "acme" => %{rate: 1000, burst: 1000, quota: day},
          "manual-co" => %{rate: 1000, burst: 1000, quota: manual},
          "idle" => %{rate: 1000, burst: 1000, quota: day}
        }
      }
    )

  reset = fn config, tenant, as ->
    Drill.admin(config, :post, "/v1/tenants/#{tenant}/quota/reset", nil, bearer.(as))
  end

  audit_rows = fn config ->
    {200, %{"entries" => entries}, _} =
      Drill.admin(config, :get, "/v1/audit?action=quota.reset", nil, bearer.("operator"))

    entries
  end

  q_row = fn config ->
    case Ankusa.Store.get(config.instance, :default, Keys.quota_usage("acme")) do
      {:ok, _row} -> :present
      other -> other
    end
  end

  status = fn config, tenant -> config |> Drill.post(tenant) |> elem(0) end

  answers = for _ <- 1..4, do: Drill.post(config, "acme")
  statuses = Enum.map(answers, &elem(&1, 0))
  {before, before_body, _} = List.last(answers)
  :ok = Quota.flush(config.instance)
  row_before = q_row.(config)

  {forbidden, _, _} = reset.(config, "acme", "globex")
  after_forbidden = Quota.usage(config.instance, "acme", day).hooks

  {reset_status, reset_body, _} = reset.(config, "acme", "operator")
  row_after = q_row.(config)
  rows_after_reset = audit_rows.(config)

  config = Drill.restart(config)
  after_restart = status.(config, "acme")
  usage_after = Quota.usage(config.instance, "acme", day)

  manual_first = status.(config, "manual-co")
  {manual_refused, _, manual_headers} = Drill.post(config, "manual-co")
  manual_retry = for {"retry-after", value} <- manual_headers, do: value
  manual_window = Quota.usage(config.instance, "manual-co", manual)
  {manual_reset, _, _} = reset.(config, "manual-co", "operator")
  manual_after = status.(config, "manual-co")

  {idle_status, idle_body, _} = reset.(config, "idle", "operator")
  {no_quota, no_quota_body, _} = reset.(config, "globex", "operator")
  {invalid, invalid_body, _} = reset.(config, "bad.tenant", "operator")
  rows_at_end = audit_rows.(config)
  Drill.stop(config)

  checks = [
    {statuses == [201, 201, 201, 429] and before_body == %{"error" => "quota_exceeded"},
     "four hooks of acme answered #{inspect(statuses)}, the last #{inspect(before_body)}"},
    {row_before == :present, "before the reset the q:acme row is #{inspect(row_before)}"},
    {forbidden == 403 and after_forbidden == 3,
     "a globex token's reset of acme answered #{forbidden} and left #{after_forbidden} hooks"},
    {reset_status == 200 and
       reset_body == %{
         "tenant" => "acme",
         "reset" => true,
         "previous" => %{"hooks" => 3, "bytes" => 6}
       }, "the reset answered #{reset_status} #{inspect(reset_body)}"},
    {row_after == :not_found, "after the reset the q:acme row is #{inspect(row_after)}"},
    {match?(
       [
         %{
           "action" => "quota.reset",
           "tenant" => "acme",
           "actor" => "operator",
           "detail" => %{"period" => "day", "hooks" => 3, "bytes" => 6}
         }
       ],
       rows_after_reset
     ), "the reset left the audit rows #{inspect(rows_after_reset)}"},
    {after_restart == 201 and usage_after.hooks == 1,
     "after a restart acme answered #{after_restart} with usage #{inspect(usage_after)}"},
    {manual_first == 201 and manual_refused == 429 and manual_retry == ["3600"] and
       manual_window.resets_at == nil,
     "manual-co answered #{manual_first}, #{manual_refused} (Retry-After #{inspect(manual_retry)}), " <>
       "window #{inspect(manual_window)}"},
    {manual_reset == 200 and manual_after == 201,
     "manual-co's reset answered #{manual_reset}, its next hook #{manual_after}"},
    {idle_status == 200 and idle_body["previous"] == %{"hooks" => 0, "bytes" => 0},
     "a reset of nothing answered #{idle_status} #{inspect(idle_body)}"},
    {length(rows_at_end) == 2,
     "#{length(rows_at_end)} quota.reset rows at the end, wanted 2 (acme, manual-co)"},
    {no_quota == 409 and no_quota_body == %{"error" => "no_quota"},
     "a tenant without a quota answered #{no_quota} #{inspect(no_quota_body)}"},
    {invalid == 400 and invalid_body == %{"error" => "invalid_tenant"},
     "a bad tenant answered #{invalid} #{inspect(invalid_body)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       before: before,
       reset: reset_status,
       previous_hooks: reset_body["previous"]["hooks"],
       after: after_restart,
       no_quota: no_quota}

    {false, why} ->
      {:error, why}
  end
end
