# HLD-1: the pen's policy class (`Ankusa.Edge.Hold`, ADR 0007 §5) called
# directly, on edge nodes: nothing at ingest holds a hook before HLD-6. A share
# of two hooks answers ok, ok, hold_full; the class's counts (and not the
# verification class's) carry them, and equal a fold of the `holds` family;
# another tenant has a share of its own; a restart rebuilds the counts; each
# class's ceiling refuses its own hooks and never the other's; and `/metrics`
# carries the class's ceiling.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{Hold, Quarantine}
alias Ankusa.Store.Keys

share = %{max_hooks: 2, max_bytes: 1_000_000}

# `{hooks, bytes}` of every hold the store has, by one fold of the family.
fold = fn config ->
  %{lo: lo, hi: hi} = Keys.family(:holds)

  {:ok, totals} =
    Ankusa.Store.fold(config.instance, :holds, {lo, hi}, {0, 0}, fn _key, value, {h, b} ->
      {:cont, {h + 1, b + :erlang.binary_to_term(value).size}}
    end)

  totals
end

answer = fn
  :ok -> :ok
  :hold_full -> :hold_full
  :full -> :full
  other -> inspect(other)
end

fn ->
  config = Drill.edge()

  puts =
    for _ <- 1..3,
        do: answer.(Hold.put(config.instance, Drill.envelope("acme"), :quota_exceeded, share))

  held = Hold.held(config.instance, "acme")
  {:ok, pen} = Quarantine.held(config.instance)
  stored = fold.(config)
  total_bytes = Drill.metric(config, "ankusa_quarantine_hold_total_bytes")

  config = Drill.restart(config)
  after_restart = Hold.held(config.instance, "acme")
  {:ok, pen_after} = Quarantine.held(config.instance)

  other =
    answer.(Hold.put(config.instance, Drill.envelope("globex"), :quota_exceeded, share))

  {:ok, pen_other} = Quarantine.held(config.instance)
  Drill.stop(config)

  # The policy class's ceiling smaller than one hook.
  tight = Drill.edge(quarantine: %{hold_total_bytes: 1})

  policy_full = [
    answer.(Hold.put(tight.instance, Drill.envelope("acme"), :quota_exceeded, share)),
    answer.(Quarantine.put(tight.instance, Drill.envelope("acme"), :bad_signature))
  ]

  Drill.stop(tight)

  # The verification class's ceiling smaller than one hook.
  tight = Drill.edge(quarantine: %{max_bytes: 1})

  verification_full = [
    answer.(Quarantine.put(tight.instance, Drill.envelope("acme"), :bad_signature)),
    answer.(Hold.put(tight.instance, Drill.envelope("acme"), :quota_exceeded, share))
  ]

  Drill.stop(tight)

  checks = [
    {puts == [:ok, :ok, :hold_full], "three holds on a share of two answered #{inspect(puts)}"},
    {held.hooks == 2 and held.bytes > 0, "the tenant holds #{inspect(held)}"},
    {pen.held_hooks == 2 and pen.held_bytes == held.bytes and pen.held_tenants == 1,
     "the pen counts #{inspect(pen)} for a share of #{inspect(held)}"},
    {pen.entries == 0 and pen.bytes == 0,
     "the verification class counts #{pen.entries} entries and #{pen.bytes} bytes"},
    {stored == {2, held.bytes}, "a fold of the holds family is #{inspect(stored)}"},
    {total_bytes == 1_073_741_824,
     "ankusa_quarantine_hold_total_bytes is #{inspect(total_bytes)}"},
    {after_restart == held and
       Map.take(pen_after, [:held_hooks, :held_bytes, :held_tenants]) ==
         Map.take(pen, [:held_hooks, :held_bytes, :held_tenants]),
     "after a restart the tenant holds #{inspect(after_restart)} and the pen counts " <>
       inspect(pen_after)},
    {other == :ok and pen_other.held_hooks == 3 and pen_other.held_tenants == 2,
     "another tenant's hold answered #{inspect(other)}, the pen counts #{inspect(pen_other)}"},
    {policy_full == [:full, :ok],
     "with hold_total_bytes: 1 a hold and a quarantine answered #{inspect(policy_full)}"},
    {verification_full == [:full, :ok],
     "with max_bytes: 1 a quarantine and a hold answered #{inspect(verification_full)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       put: puts,
       held: held.hooks,
       verification_entries: pen.entries,
       after_restart: after_restart.hooks,
       other_tenant: other,
       policy_full: policy_full,
       verification_full: verification_full}

    {false, why} ->
      {:error, why}
  end
end
