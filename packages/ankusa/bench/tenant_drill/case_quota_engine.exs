# QUO-1: the quota counter (`Ankusa.Edge.Quota`, ADR 0007 §2–§3) called
# directly, on an edge node. Five charges against `hooks: 3` admit three and
# refuse two with a `retry_after_ms` of at most the day's end plus the
# tenant's spread; a refund brings the count to 2, and a restart keeps it;
# 200 concurrent charges against `hooks: 50` admit exactly 50; the count's
# `counted_since` is kept across all of that and is later after a reset; a
# manual window has no end; and `/metrics` carries `ankusa_quota_rows`.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.Quota

fn ->
  config = Drill.edge()
  quota = %{period: :day, hooks: 3}
  # The day's end plus a spread of up to 900 s.
  ceiling = 86_400_000 + 900_000

  results = for _ <- 1..5, do: Quota.charge(config.instance, "acme", quota, 2)
  admitted = for {:ok, receipt} <- results, do: receipt
  refused = for {:exceeded, ms} <- results, do: ms
  first = Quota.usage(config.instance, "acme", quota)

  :ok = Quota.refund(config.instance, hd(admitted))
  after_refund = Quota.usage(config.instance, "acme", quota)

  config = Drill.restart(config)
  after_restart = Quota.usage(config.instance, "acme", quota)

  concurrent =
    1..200
    |> Task.async_stream(
      fn _ -> Quota.charge(config.instance, "crowd", %{period: :day, hooks: 50}, 1) end,
      max_concurrency: 200
    )
    |> Enum.count(&match?({:ok, {:ok, _}}, &1))

  Process.sleep(2)
  reset = Quota.reset(config.instance, "acme", quota)
  Process.sleep(2)
  {:ok, _} = Quota.charge(config.instance, "acme", quota, 2)
  renewed = Quota.usage(config.instance, "acme", quota)

  manual = Quota.window(:manual, System.system_time(:millisecond))
  rows = Drill.metric(config, "ankusa_quota_rows")
  Drill.stop(config)

  checks = [
    {length(admitted) == 3 and length(refused) == 2,
     "five charges against hooks: 3 answered #{inspect(results)}"},
    {Enum.all?(refused, &(&1 <= ceiling)) and
       Enum.max(refused, fn -> 0 end) - Enum.min(refused, fn -> 0 end) <= 1_000,
     "the refusals asked for #{inspect(refused)} ms, not one wait of at most #{ceiling}"},
    {first.hooks == 3 and first.bytes == 6 and is_integer(first.counted_since),
     "usage after the charges is #{inspect(first)}"},
    {after_refund.hooks == 2, "usage after a refund is #{inspect(after_refund)}"},
    {after_restart.hooks == 2 and after_restart.bytes == 4,
     "usage after a restart is #{inspect(after_restart)}"},
    {concurrent == 50, "200 concurrent charges against hooks: 50 admitted #{concurrent}"},
    {after_refund.counted_since == first.counted_since and
       after_restart.counted_since == first.counted_since,
     "counted_since moved: #{first.counted_since}, #{after_refund.counted_since}, " <>
       "#{after_restart.counted_since}"},
    {reset == {:ok, %{hooks: 2, bytes: 4}}, "the reset answered #{inspect(reset)}"},
    {renewed.hooks == 1 and renewed.counted_since > first.counted_since,
     "after a reset and a charge usage is #{inspect(renewed)}, first #{inspect(first)}"},
    {manual.resets_at == nil and manual.started_at == nil,
     "a manual window is #{inspect(manual)}"},
    {is_number(rows) and rows >= 2, "ankusa_quota_rows is #{inspect(rows)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       admitted: length(admitted),
       refused: length(refused),
       after_refund: after_refund.hooks,
       after_restart: after_restart.hooks,
       concurrent: "#{concurrent}/200",
       counted_since: ["kept", "renewed_after_reset"]}

    {false, why} ->
      {:error, why}
  end
end
