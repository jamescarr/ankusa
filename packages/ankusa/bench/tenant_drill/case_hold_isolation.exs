# HLD-6: a tenant flooding past its quota at 99:1 costs another tenant's
# verification quarantine no refusal and at most 2x its p99 (ADR 0007 §5,
# ground rule 4), over the real routers: the run `bench/hold_isolation_bench.exs`
# makes on the pen, repeated through `Ankusa.Edge.Router`. Five sources
# `rotated-1` to `rotated-5` fail every signature check and quarantine
# (`on_verify_failure: :quarantine`, as after a bad secret rotation); tenant
# `flood` posts to `demo` on `rate: 100_000`, `burst: 100_000` and
# `quota: {period: day, hooks: 1, on_exceed: quarantine}` with the node's
# default `hold` (a write bucket of 100 back to back, 20 a second).
#
#   1. 50 forged hooks a second over the five sources for 3 s: their p99 is
#      the baseline;
#   2. the same, while `flood` posts 5 000 hooks a second for 3 s.
#
# Both are paced open-loop on a 10 ms clock (a request starts when it is due,
# whatever the node answered), so a slow node shows as latency rather than as
# fewer requests. It fails unless every forged hook was `202`; the forged
# hooks' p99 beside the flood is within 2x of their p99 alone, or under 25 ms
# (at that scale a scheduler hiccup is the whole difference); `flood` got
# exactly one `201` and otherwise only `202` and `429 quota_exceeded`; its
# `202`s number between the bucket's burst and burst + rate x (elapsed s + 1);
# and its share holds exactly as many hooks as it got `202`s.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.Hold

fn ->
  tick_ms = 10
  seconds = 3
  light_rate = 50
  flood_rate = 5_000
  sources = 5
  secret = "whsec_" <> Base.encode64("hold-isolation-drill")

  rotated =
    Map.new(1..sources, fn i ->
      {"rotated-#{i}",
       [
         verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: secret},
         on_verify_failure: :quarantine,
         trust_url_tenant: true,
         sinks: [{Bench.TenantDrill.Sink, []}]
       ]}
    end)

  flood_limit = %{
    rate: 100_000,
    burst: 100_000,
    quota: %{period: :day, hooks: 1, on_exceed: :quarantine}
  }

  config = Drill.edge(rate_limits: %{tenants: %{"flood" => flood_limit}}, sources: rotated)
  %{hold_rate: hold_rate, hold_burst: hold_burst} = config.quarantine

  forged_headers = fn n ->
    [
      {"webhook-id", "msg_forged_#{n}"},
      {"webhook-timestamp", Integer.to_string(System.system_time(:second))},
      {"webhook-signature", "v1,deadbeef"}
    ]
  end

  forged = fn n ->
    source = "rotated-#{rem(n, sources) + 1}"
    Drill.post(config, "light", source, ~s({"n":#{n}}), forged_headers.(n))
  end

  flood = fn n -> Drill.post(config, "flood", "demo", ~s({"n":#{n}})) end

  # `rate` calls of `fun.(n)` a second for `seconds`, each in a process of its
  # own, started on a 10 ms clock: at every tick the calls due by then. A
  # task whose result is the elapsed ms and every call's
  # `{latency_us, {status, body, headers}}`.
  paced = fn rate, fun ->
    Task.async(fn ->
      total = rate * seconds
      table = :ets.new(:drill_latencies, [:duplicate_bag, :public, write_concurrency: true])
      t0 = System.monotonic_time(:millisecond)

      issue = fn issue, issued ->
        elapsed = System.monotonic_time(:millisecond) - t0
        due = min(total, div(rate * elapsed, 1000) + 1)

        for n <- (issued + 1)..due//1 do
          spawn(fn ->
            started = System.monotonic_time(:microsecond)
            answer = fun.(n)
            :ets.insert(table, {System.monotonic_time(:microsecond) - started, answer})
          end)
        end

        issued = max(issued, due)

        if issued < total do
          next = t0 + (div(elapsed, tick_ms) + 1) * tick_ms
          wait = next - System.monotonic_time(:millisecond)
          if wait > 0, do: Process.sleep(wait)
          issue.(issue, issued)
        end
      end

      issue.(issue, 0)

      deadline = System.monotonic_time(:millisecond) + 120_000

      await = fn await ->
        cond do
          :ets.info(table, :size) >= total -> :ok
          System.monotonic_time(:millisecond) > deadline -> raise "#{total} calls never answered"
          true -> Process.sleep(20) && await.(await)
        end
      end

      await.(await)
      results = :ets.tab2list(table)
      :ets.delete(table)
      {System.monotonic_time(:millisecond) - t0, results}
    end)
  end

  p99_ms = fn results ->
    sorted = results |> Enum.map(&elem(&1, 0)) |> Enum.sort() |> List.to_tuple()
    idx = max(0, min(tuple_size(sorted) - 1, ceil(0.99 * tuple_size(sorted)) - 1))
    elem(sorted, idx) / 1000
  end

  status = fn {_latency, {status, _body, _headers}} -> status end

  # Warm the paths every phase takes, on tenants nobody counts.
  for n <- 1..(sources * 2), do: forged.(n)
  Drill.post(config, "warm", "demo")

  # ── phase 1: the forged hooks alone ───────────────────────────────────────

  {_ms, solo} = Task.await(paced.(light_rate, forged), 180_000)

  # ── phase 2: beside a tenant flooding past its quota, 99:1 ────────────────

  light_task = paced.(light_rate, forged)
  flood_task = paced.(flood_rate, flood)
  {flood_ms, flooded} = Task.await(flood_task, 180_000)
  {_ms, beside} = Task.await(light_task, 180_000)

  light_refused = Enum.count(solo ++ beside, &(status.(&1) != 202))
  solo_p99 = p99_ms.(solo)
  beside_p99 = p99_ms.(beside)
  light_p99_ok = beside_p99 <= max(2 * solo_p99, 25.0)

  by_status = Enum.frequencies_by(flooded, status)
  accepted = Map.get(by_status, 201, 0)
  held_202 = Map.get(by_status, 202, 0)

  refusals =
    flooded
    |> Enum.filter(&(status.(&1) == 429))
    |> Enum.map(fn {_latency, {_status, body, _headers}} -> body["error"] end)
    |> Enum.uniq()

  bucket_max = hold_burst + hold_rate * (flood_ms / 1000 + 1)
  bucket_bound = held_202 >= hold_burst and held_202 <= bucket_max
  held = Hold.held(config.instance, "flood").hooks
  Drill.stop(config)

  checks = [
    {light_refused == 0,
     "#{light_refused} forged hook(s) were not 202: " <>
       inspect((solo ++ beside) |> Enum.map(status) |> Enum.frequencies())},
    {light_p99_ok,
     "the forged hooks' p99 beside the flood is #{beside_p99} ms, over 2x their #{solo_p99} ms alone"},
    {accepted == 1 and Map.keys(by_status) -- [201, 202, 429] == [] and
       refusals in [[], ["quota_exceeded"]],
     "flood was answered #{inspect(by_status)}, its 429s said #{inspect(refusals)}"},
    {bucket_bound,
     "flood got #{held_202} 202s in #{flood_ms} ms, wanted #{hold_burst}..#{Float.round(bucket_max * 1.0, 1)}"},
    {held == held_202, "flood's share holds #{held}, it got #{held_202} 202s"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       light_refused: light_refused,
       light_p99_ok: light_p99_ok,
       flood: by_status |> Map.keys() |> Enum.sort(),
       held_matches_202: held == held_202,
       bucket_bound: bucket_bound}

    {false, why} ->
      {:error, why}
  end
end
