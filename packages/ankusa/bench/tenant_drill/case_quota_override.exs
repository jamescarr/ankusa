# QUO-3: a quota on an override (ADR 0007 §1, §7), through the real routers.
# `PUT /v1/tenants/acme/rate-limit` with a quota is 200, and its body, a later
# GET and the listing show the quota as the override's; five hooks of `acme`
# are 201, 201, 201, 429, 429; the stored `r:acme` row holds the rate keys only
# (what a release that predates quotas reads) and `p:acme` the quota; a quota
# with a bad period is 400 with ADR 0007's message and changes nothing; after a
# restart the limit and the count are both still there; and a DELETE removes
# both rows and hands the tenant back to the default, which has no quota.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Store.Keys

fn ->
  path = "/v1/tenants/acme/rate-limit"
  limit = %{"rate" => 1000, "burst" => 1000, "quota" => %{"period" => "day", "hooks" => 3}}
  entry = Map.merge(limit, %{"tenant" => "acme", "source" => "override"})

  stored_keys = fn config, key ->
    case Ankusa.Store.get(config.instance, :default, key) do
      {:ok, value} -> value |> JSON.decode!() |> Map.keys() |> Enum.sort()
      :not_found -> :not_found
    end
  end

  status = fn config -> config |> Drill.post("acme") |> elem(0) end

  config = Drill.edge()

  {put, put_body, _} = Drill.admin(config, :put, path, limit)
  {_, got, _} = Drill.admin(config, :get, path)
  {_, %{"tenants" => listed}, _} = Drill.admin(config, :get, "/v1/rate-limits")

  answers = for _ <- 1..5, do: Drill.post(config, "acme")
  statuses = Enum.map(answers, &elem(&1, 0))
  errors = for {429, body, _} <- answers, do: body["error"]

  r_keys = stored_keys.(config, Keys.rate_limit("acme"))
  p_keys = stored_keys.(config, Keys.tenant_policy("acme"))

  bad = %{"rate" => 1, "burst" => 1, "quota" => %{"period" => "week", "hooks" => 3}}
  {invalid, invalid_body, _} = Drill.admin(config, :put, path, bad)
  {_, after_invalid, _} = Drill.admin(config, :get, path)

  config = Drill.restart(config)
  after_restart = status.(config)
  {_, after_restart_get, _} = Drill.admin(config, :get, path)

  {delete, _, _} = Drill.admin(config, :delete, path)

  rows_after_delete =
    {stored_keys.(config, Keys.rate_limit("acme")),
     stored_keys.(config, Keys.tenant_policy("acme"))}

  after_delete = status.(config)
  Drill.stop(config)

  checks = [
    {put == 200 and put_body == entry, "the PUT answered #{put} #{inspect(put_body)}"},
    {got == entry, "a later GET answered #{inspect(got)}"},
    {entry in listed, "GET /v1/rate-limits listed #{inspect(listed)}"},
    {statuses == [201, 201, 201, 429, 429], "five hooks of acme answered #{inspect(statuses)}"},
    {errors == ["quota_exceeded", "quota_exceeded"], "the refusals said #{inspect(errors)}"},
    {r_keys == ["burst", "rate"], "the r:acme row holds #{inspect(r_keys)}"},
    {p_keys == ["quota"], "the p:acme row holds #{inspect(p_keys)}"},
    {invalid == 400 and
       invalid_body == %{
         "error" => "invalid_rate_limit",
         "message" => ~s(quota.period must be one of day, month, manual, got "week")
       }, "a quota with period week answered #{invalid} #{inspect(invalid_body)}"},
    {after_invalid == entry, "after the refused PUT the limit is #{inspect(after_invalid)}"},
    {after_restart == 429, "acme's hook after a restart answered #{after_restart}"},
    {after_restart_get == entry, "after a restart GET answered #{inspect(after_restart_get)}"},
    {delete == 204, "the DELETE answered #{delete}"},
    {rows_after_delete == {:not_found, :not_found},
     "after the DELETE the r: and p: rows are #{inspect(rows_after_delete)}"},
    {after_delete == 201, "acme's hook after the DELETE answered #{after_delete}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put: put,
       statuses: statuses,
       after_restart: after_restart,
       r_keys: r_keys,
       p_keys: p_keys,
       invalid: invalid,
       delete: delete,
       after_delete: after_delete}

    {false, why} ->
      {:error, why}
  end
end
