# FLT-6: a write fans out. A limit written through `Fleet.Write.run/4` reaches
# both nodes under one request id, and both audit trails name alice. With node
# b killed the next write is partial and names b; once b is back, a run with
# `only: ["b"]` applies it there. Stub nodes passed as `:targets` give what the
# fleet cannot on demand: a node without the role, a policy_conflict, a
# refused connection, a node that cannot read the record, one that accepts a
# request and never answers, a 503 from something between the console and the
# node, and a node whose facts are not known. The tenant is made up, its
# override removed, and node b is started again whatever happens.

fn ->
  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Facts, Node, Write}
  alias AnkusaConsole.Fleet.Targets.Group

  may_have_applied = "The node may have applied this; read it again before repeating."
  alice = Credential.operator(Drill.token(:alice))
  tenant = Drill.fresh("fan")
  put = fn rate -> &Admin.put_tenant_rate_limit(&1, &2, tenant, %{rate: rate, burst: 9}, &3) end

  rate_on = fn id ->
    case Admin.get_tenant_rate_limit(Fleet.node(id), alice, tenant) do
      {:ok, %{body: %{"rate" => rate}}} -> rate
      other -> other
    end
  end

  # A stub node that counts the requests it was sent.
  stub = fn answer ->
    hits = :counters.new(1, [])

    %{port: port} =
      Drill.stub_node(fn conn ->
        :counters.add(hits, 1, 1)
        answer.(conn)
      end)

    {%Node{id: "stub-#{port}", label: "stub", scheme: "http", host: "127.0.0.1", port: port},
     hits}
  end

  hits = fn counter -> :counters.get(counter, 1) end
  ok = fn _conn -> {200, %{"rate" => 1, "burst" => 1, "source" => "override"}} end

  on_stubs = fn groups, fun ->
    Write.run(:limits, alice, fun, targets: groups, statuses: %{})
  end

  stub_put = fn extra ->
    fn node, credential, opts ->
      Admin.put_tenant_rate_limit(node, credential, "t", %{rate: 1, burst: 1}, opts ++ extra)
    end
  end

  # A group of two whose first node answers as given: whether the second was
  # asked, and the outcome.
  pair = fn first, fun ->
    {second, second_hits} = stub.(ok)
    %{outcomes: [outcome]} = on_stubs.([%Group{nodes: [first, second]}], fun)
    {outcome, outcome.node_id == second.id and hits.(second_hits) == 1, hits.(second_hits)}
  end

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  try do
    # Both nodes, one request id.
    first = Write.run(:limits, alice, put.(7), changed: {:tenant, tenant})

    rows =
      for id <- ~w(a b) do
        Drill.eventually(fn ->
          {:ok, %{body: %{"entries" => entries}}} =
            Admin.list_audit(Fleet.node(id), alice, tenant: tenant, limit: 10)

          Enum.find(entries, &(&1["request_id"] == first.request_id))
        end)
      end

    rates = Enum.map(~w(a b), rate_on)

    # Node b killed: the next write is partial and names it.
    {stopped, retried, rates_after} =
      try do
        Drill.compose(["kill", "ankusa-b"])
        stopped = Write.run(:limits, alice, put.(8), changed: {:tenant, tenant})
        Drill.compose(["up", "-d", "--wait", "ankusa-b"])
        Drill.eventually(fn -> Fleet.statuses()["b"] == :healthy end, 30_000)
        retried = Write.run(:limits, alice, put.(8), only: ["b"])
        {stopped, retried, Enum.map(~w(a b), rate_on)}
      after
        Drill.compose(["up", "-d", "--wait", "ankusa-b"])
      end

    failed = for %{result: :failed, node_id: id} <- stopped.outcomes, do: id

    # A node without the role.
    {no_role, _} =
      stub.(fn _conn -> {409, %{"error" => "role_not_enabled", "role" => "edge"}} end)

    %{outcomes: [%{result: role_not_enabled}]} =
      on_stubs.([%Group{nodes: [no_role]}], stub_put.([]))

    # A policy_conflict, every time: repeated once.
    {conflicted, conflict_hits} = stub.(fn _conn -> {409, %{"error" => "policy_conflict"}} end)
    %{outcomes: [conflict]} = on_stubs.([%Group{nodes: [conflicted]}], stub_put.([]))
    conflict_repeats = hits.(conflict_hits) - 1

    # A connection refused, a node's own 503 and policy_unreadable: the next node.
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, closed_port} = :inet.port(socket)
    :gen_tcp.close(socket)

    refused = %Node{
      id: "refused",
      label: "refused",
      scheme: "http",
      host: "127.0.0.1",
      port: closed_port
    }

    {_, refused_moves_on, _} = pair.(refused, stub_put.([]))

    {store_down, _} = stub.(fn _conn -> {503, %{"error" => "store_unavailable"}} end)
    {_, store_503_moves_on, _} = pair.(store_down, stub_put.([]))

    {unreadable, _} = stub.(fn _conn -> {409, %{"error" => "policy_unreadable"}} end)
    {_, unreadable_moves_on, _} = pair.(unreadable, stub_put.([]))

    # A node that took the request and never answered: no second request.
    %{port: silent_port} = Drill.stub_node(:silent)

    silent = %Node{
      id: "silent",
      label: "silent",
      scheme: "http",
      host: "127.0.0.1",
      port: silent_port
    }

    calls = :counters.new(1, [])

    counting = fn node, credential, opts ->
      :counters.add(calls, 1, 1)
      stub_put.(timeout_ms: 300).(node, credential, opts)
    end

    {timeout, _, timeout_second} = pair.(silent, counting)
    timeout_requests = hits.(calls)

    # A 503 with no node code, from a proxy: no second request.
    {proxy, proxy_hits} =
      stub.(fn _conn -> {503, [{"content-type", "text/plain"}], "upstream connect error"} end)

    {bare_503, _, bare_503_second} = pair.(proxy, stub_put.([]))

    # A node whose facts are not known: sent nothing.
    {unknown, unknown_hits} = stub.(ok)

    %{outcomes: [no_facts]} =
      on_stubs.([%Group{nodes: [unknown], unknown: :not_reached}], stub_put.([]))

    checks = [
      {rates == [7, 7], "the first write read back as #{inspect(rates)}"},
      {retried.status == :applied and rates_after == [8, 8],
       "after the retry on b: #{inspect(retried.status)}, rates #{inspect(rates_after)}"},
      {conflict.result == :failed and conflict.error.code == "policy_conflict",
       "two conflicts ended as #{inspect(conflict)}"},
      {store_503_moves_on, "a 503 store_unavailable did not move on to the second node"},
      {Error.message(timeout.error) == may_have_applied and timeout_second == 0,
       "the timeout: #{Error.message(timeout.error)}, second node asked #{timeout_second} times"},
      {Error.message(bare_503.error) == may_have_applied and bare_503_second == 0,
       "the bare 503: #{Error.message(bare_503.error)}, second node asked #{bare_503_second} times"},
      {hits.(unknown_hits) == 0 and
         Error.message(no_facts.error) ==
           "Not reached since the console started; its roles are unknown.",
       "the node with no facts: #{Error.message(no_facts.error)}, asked #{hits.(unknown_hits)} times"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         status: first.status,
         outcomes: Enum.map(first.outcomes, & &1.result),
         request_ids: rows |> Enum.map(& &1["request_id"]) |> Enum.uniq() |> length(),
         actors: Enum.map(rows, & &1["actor"]),
         b_stopped: stopped.status,
         failed: failed,
         retry_only_b: retried.status,
         role_not_enabled: role_not_enabled,
         conflict_repeats: conflict_repeats,
         refused_moves_on: refused_moves_on,
         unreadable_moves_on: unreadable_moves_on,
         timeout_requests: timeout_requests,
         timeout_result: timeout.result,
         bare_503_requests: hits.(proxy_hits),
         bare_503_result: bare_503.result,
         no_facts: no_facts.result}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes(),
        do: Drill.admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit")
  end
end
