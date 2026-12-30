defmodule AnkusaConsole.Fleet.DiscoveryTest do
  # Membership from made-up lookups: nothing here needs the fleet, and every
  # Discovery started here has its own table and topic.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias AnkusaConsole.Fleet.{Discovery, Node}

  defp entry(label, opts \\ []) do
    %{
      label: label,
      scheme: Keyword.get(opts, :scheme, "http"),
      host: Keyword.get(opts, :host, label),
      port: Keyword.get(opts, :port, 4002),
      routes_port: Keyword.get(opts, :routes_port)
    }
  end

  defp answering(map), do: fn host -> Map.get(map, host, {:error, :nxdomain}) end
  defp ids({nodes, _dropped}), do: Enum.map(nodes, & &1.id)

  describe "expand/3" do
    test "an https entry is one node by its name and is never looked up" do
      resolver = fn host -> flunk("looked up #{host}") end
      entry = entry("tls", scheme: "https", host: "tls.example")

      assert {[%Node{id: "tls", host: "tls.example", scheme: "https"}], []} =
               Discovery.expand([entry], resolver)
    end

    test "a name with one address is one node by its name" do
      entry = entry("a", host: "node-a", port: 4102, routes_port: 4103)

      assert {[node], []} =
               Discovery.expand([entry], answering(%{"node-a" => {:ok, [{10, 0, 0, 9}]}}))

      assert node == %Node{
               id: "a",
               label: "a",
               scheme: "http",
               host: "node-a",
               port: 4102,
               routes_port: 4103
             }

      refute Node.pinned?(node)
    end

    test "a name with several addresses is one node per address, in address order" do
      resolver = answering(%{"svc" => {:ok, [{10, 0, 0, 2}, {10, 0, 0, 1}, {10, 0, 0, 2}]}})

      assert {[one, two], []} = Discovery.expand([entry("svc", routes_port: 4003)], resolver)

      assert {one.id, one.host, one.port, one.routes_port} ==
               {"svc@10.0.0.1", "10.0.0.1", 4002, 4003}

      assert {two.id, two.host} == {"svc@10.0.0.2", "10.0.0.2"}
      assert Node.pinned?(one)
    end

    test "an IPv6 address is the host as written, without brackets" do
      resolver =
        answering(%{
          "svc" => {:ok, [{0xFD00, 0, 0, 0, 0, 0, 0, 1}, {0xFD00, 0, 0, 0, 0, 0, 0, 2}]}
        })

      assert {[%Node{id: "svc@fd00::1", host: "fd00::1"}, %Node{id: "svc@fd00::2"}], []} =
               Discovery.expand([entry("svc")], resolver)
    end

    test "a lookup that fails or finds nothing is one node by its name, or keeps what it had" do
      for answer <- [{:error, :nxdomain}, {:ok, []}] do
        resolver = fn _host -> answer end
        assert ids(Discovery.expand([entry("svc")], resolver)) == ["svc"]

        previous =
          Discovery.expand(
            [entry("svc")],
            answering(%{"svc" => {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]}})
          )

        {nodes, _} = previous

        assert ids(Discovery.expand([entry("svc")], resolver, previous: nodes)) == [
                 "svc@10.0.0.1",
                 "svc@10.0.0.2"
               ]
      end
    end

    test "a name that was several stays pinned when one address is left" do
      {nodes, _} =
        Discovery.expand(
          [entry("svc")],
          answering(%{"svc" => {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]}})
        )

      one_left = answering(%{"svc" => {:ok, [{10, 0, 0, 1}]}})

      assert ids(Discovery.expand([entry("svc")], one_left, previous: nodes)) == ["svc@10.0.0.1"]
      assert ids(Discovery.expand([entry("svc")], one_left)) == ["svc"]
    end

    test "a lookup past the deadline is a failed lookup, and the others still count" do
      resolver = fn
        "slow" -> Process.sleep(1_000) && {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]}
        "fast" -> {:ok, [{10, 0, 0, 3}, {10, 0, 0, 4}]}
      end

      assert ids(Discovery.expand([entry("slow"), entry("fast")], resolver, timeout_ms: 50)) ==
               ["fast@10.0.0.3", "fast@10.0.0.4", "slow"]
    end

    test "the nodes are listed by label, whatever the entries' order" do
      resolver = fn _host -> {:ok, [{127, 0, 0, 1}]} end

      assert ids(Discovery.expand([entry("b"), entry("c"), entry("a")], resolver)) == [
               "a",
               "b",
               "c"
             ]
    end

    test "past 50 nodes the rest are dropped, in the entries' order" do
      resolver = fn
        "many" -> {:ok, for(n <- 1..49, do: {10, 0, 0, n})}
        _one -> {:ok, [{10, 1, 0, 1}]}
      end

      entries = [entry("many"), entry("x"), entry("y")]

      assert {nodes, ["y"]} = Discovery.expand(entries, resolver)

      assert length(nodes) == 50
      assert "x" in Enum.map(nodes, & &1.id)
    end

    test "only the first 50 entries are looked up" do
      parent = self()
      entries = for n <- 1..51, do: entry("n#{n}")

      resolver = fn host ->
        send(parent, {:looked_up, host})
        {:ok, [{127, 0, 0, 1}]}
      end

      assert {nodes, ["n51"]} = Discovery.expand(entries, resolver)
      assert length(nodes) == 50
      assert_received {:looked_up, "n50"}
      refute_received {:looked_up, "n51"}
    end
  end

  describe "the process" do
    setup do
      key = System.unique_integer([:positive])
      table = Discovery.create_table(:"discovery_test_#{key}")
      topic = "fleet-test-#{key}"
      :ok = Phoenix.PubSub.subscribe(AnkusaConsole.PubSub, topic)
      {:ok, answers} = Agent.start_link(fn -> %{} end)
      parent = self()

      resolver = fn host ->
        send(parent, {:looked_up, host})
        Agent.get(answers, &Map.get(&1, host, {:error, :nxdomain}))
      end

      start = fn entries ->
        start_supervised!(
          {Discovery,
           name: nil,
           entries: entries,
           resolver: resolver,
           interval_ms: 20,
           table: table,
           topic: topic},
          id: Discovery
        )
      end

      answer = fn host, answer -> Agent.update(answers, &Map.put(&1, host, answer)) end
      %{table: table, start: start, answer: answer}
    end

    # Wait for `n` lookups of `host` after this point, so as many refreshes
    # have run since.
    defp lookups(host, n) do
      flush_lookups()
      for _ <- 1..n, do: assert_receive({:looked_up, ^host}, 1_000)
    end

    defp flush_lookups do
      receive do
        {:looked_up, _host} -> flush_lookups()
      after
        0 -> :ok
      end
    end

    test "a name with two addresses is two nodes; losing one removes it, announced once",
         %{table: table, start: start, answer: answer} do
      answer.("svc", {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]})
      start.([entry("svc")])

      assert Enum.map(Discovery.nodes(table), & &1.id) == ["svc@10.0.0.1", "svc@10.0.0.2"]
      assert %Node{host: "10.0.0.2"} = Discovery.node("svc@10.0.0.2", table)
      assert_receive {:fleet, :nodes}

      answer.("svc", {:ok, [{10, 0, 0, 1}]})
      assert_receive {:fleet, :nodes}, 1_000
      assert Enum.map(Discovery.nodes(table), & &1.id) == ["svc@10.0.0.1"]
      assert Discovery.node("svc@10.0.0.2", table) == nil

      lookups("svc", 3)
      refute_received {:fleet, :nodes}
    end

    test "a failed lookup changes nothing and announces nothing",
         %{table: table, start: start, answer: answer} do
      answer.("svc", {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]})
      start.([entry("svc")])
      assert_receive {:fleet, :nodes}
      before = Discovery.nodes(table)

      answer.("svc", {:error, :nxdomain})
      lookups("svc", 4)

      assert Discovery.nodes(table) == before
      refute_received {:fleet, :nodes}
    end

    test "a restarted process starts from the table's last answer",
         %{table: table, start: start, answer: answer} do
      answer.("svc", {:ok, [{10, 0, 0, 1}, {10, 0, 0, 2}]})
      start.([entry("svc")])
      assert_receive {:fleet, :nodes}
      stop_supervised!(Discovery)

      answer.("svc", {:error, :timeout})
      start.([entry("svc")])
      lookups("svc", 2)

      assert Enum.map(Discovery.nodes(table), & &1.id) == ["svc@10.0.0.1", "svc@10.0.0.2"]
      refute_received {:fleet, :nodes}
    end

    test "a routes port the node's config gives is kept for a node whose entry gives none",
         %{table: table, start: start, answer: answer} do
      answer.("svc", {:ok, [{10, 0, 0, 1}]})
      answer.("fixed", {:ok, [{10, 0, 0, 2}]})
      answer.("other", {:ok, [{10, 0, 0, 3}]})
      entries = [entry("svc"), entry("fixed", routes_port: 4113), entry("other")]
      pid = start.(entries)
      assert_receive {:fleet, :nodes}

      Discovery.learn_routes_port(pid, "svc", 4003)
      Discovery.learn_routes_port(pid, "fixed", 4003)
      Discovery.learn_routes_port(pid, "nope", 4003)
      lookups("svc", 2)

      assert Discovery.node("svc", table).routes_port == 4003
      assert Enum.find(Discovery.nodes(table), &(&1.id == "svc")).routes_port == 4003
      assert Discovery.node("fixed", table).routes_port == 4113
      assert Discovery.node("nope", table) == nil
      refute_received {:fleet, :nodes}

      # Another entry's membership changes; the port stays.
      answer.("other", {:ok, [{10, 0, 0, 3}, {10, 0, 0, 4}]})
      assert_receive {:fleet, :nodes}, 1_000
      assert Discovery.node("svc", table).routes_port == 4003

      # A restarted process keeps it.
      stop_supervised!(Discovery)
      start.(entries)
      lookups("svc", 2)
      assert Discovery.node("svc", table).routes_port == 4003
      assert Enum.find(Discovery.nodes(table), &(&1.id == "svc")).routes_port == 4003
    end

    test "more than 50 nodes logs one warning naming the dropped, not one per lookup",
         %{table: table, start: start, answer: answer} do
      answer.("many", {:ok, for(n <- 1..50, do: {10, 0, 0, n})})
      answer.("extra", {:ok, [{10, 0, 1, 1}]})

      log =
        capture_log(fn ->
          start.([entry("many"), entry("extra")])
          lookups("many", 4)
        end)

      assert length(Discovery.nodes(table)) == 50
      assert Discovery.node("extra", table) == nil
      assert [_one] = Regex.scan(~r/more than 50 nodes/, log)
      assert log =~ "drops 1: extra"
    end
  end
end
