# HLD-3: `hold` on a tenant limit (ADR 0007 §1, §7), through the real admin
# router. `PUT /v1/tenants/acme/rate-limit` with a hold is 200 and a later GET
# shows it as the override's; `RateLimiter.hold_share/2` merges it over the
# node's `quarantine.*` values, and a tenant with no override gets the node's
# five; the share is the one the pen takes (two holds, then `:hold_full`); a
# hold of 0 days is 400 with ADR 0007's message and changes nothing; the stored
# `r:acme` row holds the rate keys only and `p:acme` the hold; and after a
# restart the override's hold, and so the share, are still there.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{Hold, RateLimiter}
alias Ankusa.Store.Keys

fn ->
  path = "/v1/tenants/acme/rate-limit"
  limit = %{"rate" => 10, "burst" => 10, "hold" => %{"max_hooks" => 2, "days" => 7}}
  entry = Map.merge(limit, %{"tenant" => "acme", "source" => "override"})
  share = %{max_hooks: 2, max_bytes: 67_108_864, days: 7, rate: 20, burst: 100}
  node_share = %{max_hooks: 10_000, max_bytes: 67_108_864, days: 14, rate: 20, burst: 100}
  order = [:max_hooks, :max_bytes, :days, :rate, :burst]

  stored_keys = fn config, key ->
    case Ankusa.Store.get(config.instance, :default, key) do
      {:ok, value} -> value |> JSON.decode!() |> Map.keys() |> Enum.sort()
      :not_found -> :not_found
    end
  end

  answer = fn
    :ok -> :ok
    :hold_full -> :hold_full
    other -> inspect(other)
  end

  config = Drill.edge()

  {put, put_body, _} = Drill.admin(config, :put, path, limit)
  {_, got, _} = Drill.admin(config, :get, path)
  acme_share = RateLimiter.hold_share(config.instance, "acme")
  default_share = RateLimiter.hold_share(config.instance, "globex")

  holds =
    for _ <- 1..3 do
      answer.(Hold.put(config.instance, Drill.envelope("acme"), :quota_exceeded, acme_share))
    end

  bad = %{"rate" => 10, "burst" => 10, "hold" => %{"days" => 0}}
  {invalid, invalid_body, _} = Drill.admin(config, :put, path, bad)
  {_, after_invalid, _} = Drill.admin(config, :get, path)

  r_keys = stored_keys.(config, Keys.rate_limit("acme"))
  p_keys = stored_keys.(config, Keys.tenant_policy("acme"))

  config = Drill.restart(config)
  share_after_restart = RateLimiter.hold_share(config.instance, "acme")
  {_, after_restart_get, _} = Drill.admin(config, :get, path)
  r_keys_after_restart = stored_keys.(config, Keys.rate_limit("acme"))
  Drill.stop(config)

  checks = [
    {put == 200 and put_body == entry, "the PUT answered #{put} #{inspect(put_body)}"},
    {got == entry, "a later GET answered #{inspect(got)}"},
    {acme_share == share, "acme's hold share is #{inspect(acme_share)}"},
    {default_share == node_share,
     "a tenant without an override has the share #{inspect(default_share)}"},
    {holds == [:ok, :ok, :hold_full], "three holds on acme's share answered #{inspect(holds)}"},
    {invalid == 400 and
       invalid_body == %{
         "error" => "invalid_rate_limit",
         "message" => "hold.days must be an integer from 1 to 365, got 0"
       }, "a hold of 0 days answered #{invalid} #{inspect(invalid_body)}"},
    {after_invalid == entry, "after the refused PUT the limit is #{inspect(after_invalid)}"},
    {r_keys == ["burst", "rate"], "the r:acme row holds #{inspect(r_keys)}"},
    {p_keys == ["hold"], "the p:acme row holds #{inspect(p_keys)}"},
    {share_after_restart == share,
     "after a restart acme's hold share is #{inspect(share_after_restart)}"},
    {after_restart_get == entry, "after a restart GET answered #{inspect(after_restart_get)}"},
    {r_keys_after_restart == ["burst", "rate"],
     "after a restart the r:acme row holds #{inspect(r_keys_after_restart)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put: put,
       share: Enum.map(order, &acme_share[&1]),
       default_share: Enum.map(order, &default_share[&1]),
       invalid: invalid,
       after_restart: share_after_restart.max_hooks,
       r_keys: r_keys_after_restart}

    {false, why} ->
      {:error, why}
  end
end
