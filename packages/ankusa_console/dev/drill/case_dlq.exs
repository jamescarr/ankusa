# DLQ-1: dead letters, on the node that took the hooks, for whom. Three hooks
# for a tenant of the case's own, and one for a second, go to node a's `dead`
# source, whose only sink the egress policy refuses for good, so each is
# dead-lettered at once. Through `AnkusaConsole.DeadLetters` with the
# operator's token: node a lists the tenant's three, each with its tenant, its
# sink (0) and a reason, and their count; node b lists none of them; the
# tenant filter lists none of the other tenant's; a class they are not is
# empty; a cursor node a did not give is refused. Both nodes are dispatch
# tabs. Dead letters are the node's to keep: nothing is put back.

fn ->
  alias AnkusaConsole.{Credential, DeadLetters, Fleet}
  alias AnkusaConsole.Fleet.Facts

  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("dlq")
  other = Drill.fresh("dlq-other")

  Drill.eventually(
    fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
    10_000
  )

  for {who, n} <- [{tenant, 1}, {tenant, 2}, {tenant, 3}, {other, 1}] do
    %{status: 201} = Drill.post_hook(:a, who, "dead", %{n: n})
  end

  # The node's own list, until every hook is dead.
  dead = fn who ->
    length(Drill.admin(:a, :alice, :get, "/v1/dlq", params: [tenant: who]).body["entries"])
  end

  Drill.eventually(fn -> dead.(tenant) == 3 and dead.(other) == 1 end, 30_000)

  {:ok, on_a} = DeadLetters.page(alice, "a", %{tenant: tenant}, nil)
  {:ok, on_b} = DeadLetters.page(alice, "b", %{tenant: tenant}, nil)
  {:ok, others} = DeadLetters.page(alice, "a", %{tenant: other}, nil)

  {:ok, transient} =
    DeadLetters.page(alice, "a", %{tenant: tenant, error_class: "transient"}, nil)

  bad_cursor = DeadLetters.page(alice, "a", %{}, "!")
  tabs = Enum.map(DeadLetters.counts(), & &1.node_id)

  classes = on_a.entries |> Enum.map(& &1["error_class"]) |> Enum.uniq()
  foreign = Enum.count(on_a.entries, &(&1["tenant_id"] != tenant))

  checks = [
    {length(on_a.entries) == 3,
     "node a lists #{length(on_a.entries)} of #{tenant}'s dead letters"},
    {foreign == 0, "node a's list for #{tenant} holds #{foreign} of another tenant"},
    {Enum.all?(on_a.entries, &(&1["sink"] == 0 and &1["source_id"] == "dead")),
     "an entry does not name sink 0 of dead: #{inspect(on_a.entries)}"},
    {Enum.all?(on_a.entries, &(is_binary(&1["reason"]) and &1["reason"] != "")),
     "an entry has no reason"},
    {Enum.map(others.entries, & &1["tenant_id"]) == [other],
     "#{other}'s list is #{inspect(Enum.map(others.entries, & &1["tenant_id"]))}"},
    {transient.entries == [], "the transient filter lists #{length(transient.entries)}"},
    {on_a.total == 3, "node a's total is #{inspect(on_a.total)}"},
    {tabs == ["a", "b"], "the dispatch tabs are #{inspect(tabs)}"},
    {match?({:error, %{code: "invalid_filter", field: "cursor"}}, bad_cursor),
     "a cursor node a did not give read #{inspect(bad_cursor)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       listed_on_a: length(on_a.entries),
       listed_on_b: length(on_b.entries),
       other_tenant_filter: foreign,
       error_class: classes,
       total_known: is_integer(on_a.total),
       bad_cursor: elem(bad_cursor, 1).code}

    {false, why} ->
      {:error, why}
  end
end
