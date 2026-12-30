# FLT-1: the nodes of the fleet. The running console lists the test fleet's
# two nodes with their ports. A Discovery of the case's own (its own table and
# topic, a resolver the case answers for, a 50 ms interval) shows the
# membership rules: a name with two addresses is two nodes, losing one removes
# it, a failed lookup keeps what was there. An https name is one node, and past
# 50 nodes the 51st is dropped. Nothing of the running console is changed.

fn ->
  alias AnkusaConsole.Fleet
  alias AnkusaConsole.Fleet.Discovery

  entry = fn label, scheme ->
    %{label: label, scheme: scheme, host: label, port: 4002, routes_port: nil}
  end

  live = Fleet.nodes()

  # The membership rules, on an instance of the case's own.
  key = System.unique_integer([:positive])
  table = Discovery.create_table(:"drill_nodes_#{key}")
  {:ok, answers} = Agent.start_link(fn -> %{answer: {:error, :nxdomain}, lookups: 0} end)

  resolver = fn "svc" ->
    Agent.get_and_update(answers, &{&1.answer, %{&1 | lookups: &1.lookups + 1}})
  end

  answer = fn value -> Agent.update(answers, &%{&1 | answer: value}) end
  lookups = fn -> Agent.get(answers, & &1.lookups) end
  ids = fn -> Enum.map(Discovery.nodes(table), & &1.id) end

  answer.({:ok, [{10, 0, 0, 2}, {10, 0, 0, 1}]})

  {:ok, discovery} =
    Discovery.start_link(
      name: nil,
      entries: [entry.("svc", "http")],
      resolver: resolver,
      interval_ms: 50,
      table: table,
      topic: "drill-nodes-#{key}"
    )

  multi_address = ids.()

  answer.({:ok, [{10, 0, 0, 1}]})
  after_one_left = Drill.eventually(fn -> ids.() == ["svc@10.0.0.1"] && ids.() end, 2_000)

  answer.({:error, :nxdomain})
  seen = lookups.()
  Drill.eventually(fn -> lookups.() >= seen + 3 end, 2_000)
  lookup_failed = ids.()

  GenServer.stop(discovery)
  Agent.stop(answers)

  two_addresses = fn _host -> {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]} end
  {https_nodes, []} = Discovery.expand([entry.("tls", "https")], two_addresses)

  {kept, dropped} =
    Discovery.expand(for(n <- 1..51, do: entry.("n#{n}", "http")), fn _host ->
      {:ok, [{127, 0, 0, 1}]}
    end)

  checks = [
    {Enum.map(live, & &1.id) == ["a", "b"], "the console lists #{inspect(live)}"},
    {multi_address == ["svc@10.0.0.1", "svc@10.0.0.2"],
     "two addresses gave #{inspect(multi_address)}"},
    {after_one_left == ["svc@10.0.0.1"], "one address left gave #{inspect(after_one_left)}"},
    {lookup_failed == after_one_left,
     "a failed lookup changed #{inspect(after_one_left)} to #{inspect(lookup_failed)}"},
    {length(https_nodes) == 1, "an https name gave #{inspect(https_nodes)}"},
    {length(kept) == 50 and dropped == ["n51"],
     "51 nodes kept #{length(kept)} and dropped #{inspect(dropped)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       live: Enum.map(live, & &1.id),
       ports: Enum.map(live, & &1.port),
       routes_ports: Enum.map(live, & &1.routes_port),
       multi_address: multi_address,
       after_one_left: after_one_left,
       lookup_failed_kept: length(lookup_failed),
       https_single: length(https_nodes),
       fifty_first: if("n51" in dropped, do: "dropped", else: "kept")}

    {false, why} ->
      {:error, why}
  end
end
