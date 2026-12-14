# CP-1: `GET /v1/tenants/{tenant}/usage` (ADR 0007 §8), through the real
# routers with token authentication. `acme` has
# `quota: {period: day, hooks: 3, on_exceed: quarantine}` and sends five hooks
# (`201, 201, 201, 202, 202`), then an operator suspends it with
# `mode: reject`. The read, by the operator and by acme's own token, answers
# `quota.hooks` `{"limit":3,"used":3,"remaining":0}`, `quota.state`
# `"exceeded"`, `held.hooks` 2 and `suspension.mode` `"reject"`, and its
# `limit` is what `GET …/rate-limit` answers, less `tenant`. `globex`, on the
# node's default limit with no quota, answers `"quota": null`; a token for
# globex reading acme is `403`; a bad tenant is `400 invalid_tenant`. The reads
# write no audit row, and the read answers the same while the rate limiter,
# the quota process and the pen are suspended (`:sys.suspend/1`): it calls no
# process.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Admin.Auth.Token

fn ->
  token = fn id, scopes -> %{id: id, sha256: Token.hash(id), scopes: scopes} end
  bearer = fn id -> [{"authorization", "Bearer " <> id}] end
  every = Ankusa.Principal.scopes()

  config =
    Drill.edge(
      admin: %{
        auth: %{
          mode: :token,
          tokens: [
            token.("operator", every ++ ["tenant:*"]),
            token.("acme", every ++ ["tenant:acme"]),
            token.("globex", every ++ ["tenant:globex"])
          ]
        }
      },
      rate_limits: %{
        tenants: %{
          "acme" => %{
            rate: 1000,
            burst: 1000,
            quota: %{period: :day, hooks: 3, on_exceed: :quarantine}
          }
        }
      }
    )

  inst = config.instance

  read = fn tenant, as ->
    Drill.admin(config, :get, "/v1/tenants/#{tenant}/usage", nil, bearer.(as))
  end

  audit_rows = fn ->
    {200, %{"entries" => entries}, _} =
      Drill.admin(config, :get, "/v1/audit?limit=1000", nil, bearer.("operator"))

    length(entries)
  end

  statuses = for _ <- 1..5, do: config |> Drill.post("acme") |> elem(0)

  {suspend_status, suspended, _} =
    Drill.admin(
      config,
      :put,
      "/v1/tenants/acme/suspension",
      %{"mode" => "reject", "reason" => "non-payment"},
      bearer.("operator")
    )

  {200, limit_entry, _} =
    Drill.admin(config, :get, "/v1/tenants/acme/rate-limit", nil, bearer.("operator"))

  rows_before = audit_rows.()
  {status, body, _} = read.("acme", "operator")
  {own_status, own_body, _} = read.("acme", "acme")
  {other_tenant, _, _} = read.("acme", "globex")
  {globex_status, globex, _} = read.("globex", "operator")
  {invalid, invalid_body, _} = read.("bad.tenant", "operator")

  processes = for name <- [:rate_limiter, :quota, :quarantine], do: Ankusa.via(inst, name)
  Enum.each(processes, &:sys.suspend/1)

  suspended_read =
    try do
      read.("acme", "operator")
    after
      Enum.each(processes, &:sys.resume/1)
    end

  rows_after = audit_rows.()
  Drill.stop(config)

  quota = body["quota"] || %{}
  held = body["held"] || %{}
  suspension = body["suspension"] || %{}

  window_ok? =
    with start when is_binary(start) <- quota["window_start"],
         reset when is_binary(reset) <- quota["resets_at"],
         {:ok, start, 0} <- DateTime.from_iso8601(start),
         {:ok, reset, 0} <- DateTime.from_iso8601(reset) do
      DateTime.diff(reset, start) == 86_400
    else
      _ -> false
    end

  checks = [
    {statuses == [201, 201, 201, 202, 202], "acme's five hooks answered #{inspect(statuses)}"},
    {suspend_status == 200, "the suspension answered #{suspend_status} #{inspect(suspended)}"},
    {status == 200, "the read answered #{status} #{inspect(body)}"},
    {quota["hooks"] == %{"limit" => 3, "used" => 3, "remaining" => 0},
     "quota.hooks is #{inspect(quota["hooks"])}"},
    {quota["state"] == "exceeded", "quota.state is #{inspect(quota["state"])}"},
    {quota["bytes"] == nil and quota["period"] == "day" and quota["scope"] == "node",
     "the quota read #{inspect(quota)}"},
    {window_ok?, "the window is #{quota["window_start"]} to #{quota["resets_at"]}"},
    {body["limit"] == Map.delete(limit_entry, "tenant"),
     "limit is #{inspect(body["limit"])}, GET rate-limit answered #{inspect(limit_entry)}"},
    {body["queue"] == %{"hooks" => 0, "bytes" => 0}, "queue is #{inspect(body["queue"])}"},
    {held["hooks"] == 2 and is_integer(held["bytes"]) and held["bytes"] > 0 and
       held["max_hooks"] == 10_000, "held is #{inspect(held)}"},
    {suspension == %{
       "mode" => "reject",
       "reason" => "non-payment",
       "since" => suspended["since"]
     }, "suspension is #{inspect(body["suspension"])}"},
    {own_status == 200 and own_body == body,
     "acme's own token read #{own_status} #{inspect(own_body)}"},
    {other_tenant == 403, "a globex token reading acme answered #{other_tenant}"},
    {globex_status == 200 and globex["quota"] == nil and globex["suspension"] == nil and
       globex["limit"]["source"] == "default", "globex read #{globex_status} #{inspect(globex)}"},
    {invalid == 400 and invalid_body == %{"error" => "invalid_tenant"},
     "a bad tenant answered #{invalid} #{inspect(invalid_body)}"},
    {match?({200, ^body, _}, suspended_read),
     "with the limiter, the quota process and the pen suspended the read answered " <>
       inspect(Tuple.delete_at(suspended_read, 2))},
    {rows_after == rows_before,
     "the reads wrote #{rows_after - rows_before} audit rows, wanted none"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       used: quota["hooks"]["used"],
       remaining: quota["hooks"]["remaining"],
       state: quota["state"],
       held: held["hooks"],
       suspension: suspension["mode"],
       other_tenant: other_tenant}

    {false, why} ->
      {:error, why}
  end
end
