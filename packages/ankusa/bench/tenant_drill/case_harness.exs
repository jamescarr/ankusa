# DRL-1: the drill's own helpers, end to end. Two hooks for `acme` and one for
# `globex` through the edge router, every one delivered and stored; the admin
# router answers; the ingest counter has `acme`'s two; and after a restart the
# store still holds what it held, and nothing is delivered twice.

alias Bench.TenantDrill, as: Drill

fn ->
  config = Drill.edge()

  posts = [
    {"acme", Drill.post(config, "acme", "demo", ~s({"n":1}))},
    {"acme", Drill.post(config, "acme", "demo", ~s({"n":2}))},
    {"globex", Drill.post(config, "globex", "demo", ~s({"n":3}))}
  ]

  statuses = for {_tenant, {status, _body, _headers}} <- posts, do: status
  accepted = for {tenant, {201, %{"id" => id}, _headers}} <- posts, do: {tenant, id, nil}

  delivered = Drill.delivered(config)
  stored_acme = Drill.stored(config, "acme")
  stored_globex = Drill.stored(config, "globex")
  {admin_status, limits, _headers} = Drill.admin(config, :get, "/v1/rate-limits")

  committed =
    Drill.metric(config, "ankusa_ingest_requests_total", tenant_id: "acme", outcome: "committed")

  env = Drill.envelope("acme")
  {:ok, round_trip} = env |> Ankusa.Envelope.to_binary() |> Ankusa.Envelope.from_binary()

  config = Drill.restart(config)
  stored_after_restart = Drill.stored(config, "acme")
  delivered_after_restart = Drill.delivered(config)
  Drill.stop(config)

  checks = [
    {statuses == [201, 201, 201], "posts answered #{inspect(statuses)}, not 201,201,201"},
    {Enum.sort(delivered) == Enum.sort(accepted),
     "the sink delivered #{inspect(delivered)}, the edge accepted #{inspect(accepted)}"},
    {stored_acme == 2 and stored_globex == 1,
     "the store holds #{stored_acme} acme and #{stored_globex} globex hooks, not 2 and 1"},
    {admin_status == 200 and is_map(limits) and Map.has_key?(limits, "default"),
     "GET /v1/rate-limits answered #{admin_status} #{inspect(limits)}"},
    {committed == 2, "ankusa_ingest_requests_total for acme's commits is #{inspect(committed)}"},
    {round_trip.id == env.id and round_trip.tenant_id == "acme",
     "envelope/3 does not survive Envelope.to_binary/1: #{inspect(round_trip)}"},
    {stored_after_restart == 2,
     "after a restart the store holds #{stored_after_restart} acme hooks"},
    {Enum.sort(delivered_after_restart) == Enum.sort(accepted),
     "after a restart the sink has #{inspect(delivered_after_restart)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       posts: statuses,
       delivered: length(delivered),
       stored_acme: stored_acme,
       admin: admin_status,
       stored_after_restart: stored_after_restart}

    {false, why} ->
      {:error, why}
  end
end
