# RTE-3: the global IP rules, written to every node, and the dry run. A list
# with a deny rule inside an allow rule is put on both nodes and reads back
# from each in order, in sync. The dry run of a hook to the seed route
# `orders` from an address inside the deny rule is ip_denied on both nodes by
# that global rule; one outside every rule is matched, and so is one inside
# the allow rule but past the deny (the first match wins). A path no route
# has is no_route. A list with a network a node cannot read is refused by the
# nodes and changes nothing. The rules found at the start are put back, and
# each node's own list again whatever happens.

fn ->
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Routes.IpRules

  alice = Credential.operator(Drill.token(:alice))

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  # Each node's own list, as it holds it, to put back whatever happens.
  originals =
    for node <- Drill.nodes() do
      %{status: 200, body: body} = Drill.routes(node, :alice, :get, "/admin/ip-rules")
      {node, IpRules.definition(body)}
    end

  on_node = fn node ->
    %{status: 200, body: body} = Drill.routes(node, :alice, :get, "/admin/ip-rules")
    IpRules.definition(body)
  end

  rules = %{
    "default" => "allow",
    "rules" => [
      %{"action" => "deny", "cidr" => "203.0.113.0/28"},
      %{"action" => "allow", "cidr" => "203.0.113.0/24"},
      %{"action" => "deny", "cidr" => "198.18.0.0/15"}
    ]
  }

  tenant = Drill.fresh("ipr")
  hook = fn ip -> %{"method" => "POST", "path" => "/webhooks/#{tenant}/orders", "ip" => ip} end
  reasons = fn run -> Enum.map(run.rows, fn %{answer: {:ok, a}} -> a["reason"] end) end

  try do
    before = IpRules.read(alice)
    put = IpRules.put(alice, rules)
    read_back = Enum.map(Drill.nodes(), on_node)
    after_put = IpRules.read(alice)

    denied = IpRules.dry_run(alice, hook.("203.0.113.7"))
    allowed = IpRules.dry_run(alice, hook.("198.51.100.7"))
    first_match = IpRules.dry_run(alice, hook.("203.0.113.200"))

    no_route =
      IpRules.dry_run(alice, %{
        "method" => "POST",
        "path" => "/nowhere/#{tenant}",
        "ip" => "198.51.100.7"
      })

    bad =
      IpRules.put(alice, %{rules | "rules" => [%{"action" => "deny", "cidr" => "not-a-cidr"}]})

    after_bad = Enum.map(Drill.nodes(), on_node)

    restored = IpRules.put(alice, before.rules)
    after_restore = IpRules.read(alice)

    scopes =
      denied.rows
      |> Enum.map(fn %{answer: {:ok, a}} -> a["ip_rule"]["scope"] end)
      |> Enum.uniq()

    checks = [
      {before.failed == [] and before.convergence.status == :in_sync,
       "the rules before were #{inspect(before.convergence.status)}, " <>
         "failed #{inspect(before.failed)}"},
      {read_back == [rules, rules], "the nodes read back #{inspect(read_back)}"},
      {after_put.convergence.status == :in_sync,
       "after the write the rules are #{after_put.convergence.status}"},
      {Enum.map(denied.rows, fn %{answer: {:ok, a}} -> a["ip_rule"]["cidr"] end) ==
         ["203.0.113.0/28", "203.0.113.0/28"],
       "the denied run's rules are #{inspect(denied.rows)}"},
      {reasons.(first_match) == ~w(matched matched),
       "203.0.113.200 is #{inspect(reasons.(first_match))}: the first match did not win"},
      {after_bad == [rules, rules], "the refused list changed the rules: #{inspect(after_bad)}"},
      {after_restore.rules == before.rules,
       "the rules put back read #{inspect(after_restore.rules)}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         before: before.rules["default"],
         put: put.status,
         denied: reasons.(denied),
         rule_scope: scopes,
         allowed: reasons.(allowed),
         no_route: reasons.(no_route),
         bad_cidr: bad.outcomes |> Enum.map(& &1.error.code) |> Enum.uniq(),
         restored: restored.status,
         after: after_restore.rules["default"]}

      {false, why} ->
        {:error, why}
    end
  after
    for {node, original} <- originals,
        do: Drill.routes(node, :alice, :put, "/admin/ip-rules", json: original)
  end
end
