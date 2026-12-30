defmodule AnkusaConsole.Fleet.ReadsTest do
  # Who a write goes to on the running fleet, reading every node at once, and
  # several nodes' pages of one list put in one key order.
  use AnkusaConsole.FleetCase, async: false

  import ExUnit.CaptureLog

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.{Node, Targets}

  defp stub(%{port: port}),
    do: %Node{id: "stub-#{port}", label: "stub", scheme: "http", host: "127.0.0.1", port: port}

  describe "targets/1" do
    test "on the test fleet, limits, routes and sources are two groups of one node" do
      eventually(fn -> Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1)) end, 10_000)

      for resource <- [:limits, :suspension, :quota, :routes, :sources, :replays, :release] do
        assert {:ok, groups} = Fleet.targets(resource)
        assert Enum.map(groups, &Targets.node_ids/1) == [["a"], ["b"]], "#{resource}"
        assert Enum.all?(groups, &is_nil(&1.unknown))
      end
    end
  end

  describe "read_each/3" do
    test "asks every node at once and answers in the order given" do
      service = Credential.service(token(:service))

      assert [
               {"b", {:ok, %{body: %{"status" => "ok"}}}},
               {"a", {:ok, %{body: %{"status" => "ok"}}}}
             ] =
               Fleet.read_each([Fleet.node("b"), Fleet.node("a")], &Admin.get_health(&1, service))
    end

    test "a node whose status is unreachable is not asked" do
      test = self()

      node =
        stub(
          stub_node(fn _conn ->
            send(test, :asked)
            {200, %{"status" => "ok"}}
          end)
        )

      started = System.monotonic_time(:millisecond)

      assert [{id, {:error, %Error{kind: :unreachable, node_id: id}}}] =
               Fleet.read_each([node], &Admin.get_health(&1, Credential.service(nil)),
                 statuses: %{node.id => :unreachable}
               )

      assert System.monotonic_time(:millisecond) - started < 1_000
      refute_received :asked
    end

    test "a node that does not finish by its deadline is unreachable, and leaves nothing behind" do
      slow = %Node{id: "slow", label: "slow", scheme: "http", host: "127.0.0.1", port: 1}
      fast = %{slow | id: "fast"}
      started = System.monotonic_time(:millisecond)

      assert [
               {"slow", {:error, %Error{kind: :unreachable, reason: :timeout}}},
               {"fast", {:ok, :fast}}
             ] =
               Fleet.read_each(
                 [slow, fast],
                 fn
                   %{id: "slow"} -> Process.sleep(10_000)
                   %{id: "fast"} -> {:ok, :fast}
                 end,
                 timeout_ms: 100,
                 statuses: %{}
               )

      assert System.monotonic_time(:millisecond) - started < 1_500
      refute_receive _anything, 200
    end

    test "a silent node is unreachable within the request's own deadline" do
      node = stub(stub_node(:silent))

      assert [{_id, {:error, %Error{kind: :unreachable}}}] =
               Fleet.read_each(
                 [node],
                 &Admin.get_health(&1, Credential.service(nil), timeout_ms: 200),
                 timeout_ms: 5_000,
                 statuses: %{}
               )
    end

    test "a crash in one node's read is that node's error, not the caller's" do
      node = %Node{id: "x", label: "x", scheme: "http", host: "127.0.0.1", port: 1}

      capture_log(fn ->
        assert [{"x", {:error, %Error{kind: :unexpected, node_id: "x"}}}] =
                 Fleet.read_each([node], fn _node -> raise "boom" end, statuses: %{})
      end)
    end
  end

  describe "merge_pages/3" do
    # A node's list page as the nodes serve it: the keys after `cursor`, in
    # order, `limit` of them, and the last one as the cursor when more follow.
    defp page(keys, cursor, limit) do
      {page, rest} = keys |> Enum.filter(&(is_nil(cursor) or &1 > cursor)) |> Enum.split(limit)
      next = if rest != [], do: List.last(page)
      {:ok, %{entries: Enum.map(page, &%{"tenant" => &1}), next_cursor: next}}
    end

    defp walk(nodes, limit, cursor \\ nil, acc \\ []) do
      results = for {id, keys} <- nodes, do: {id, page(keys, cursor, limit)}
      merged = Fleet.merge_pages(results, & &1["tenant"])
      assert length(merged.entries) <= 200
      acc = acc ++ [merged]
      if merged.next_cursor, do: walk(nodes, limit, merged.next_cursor, acc), else: acc
    end

    test "walking the merged pages yields every key of every node once, in order" do
      keys = for i <- 1..1_000, do: "t#{String.pad_leading("#{i}", 4, "0")}"
      a = Enum.filter(keys, &(rem(:erlang.phash2(&1), 3) != 0))
      b = Enum.filter(keys, &(rem(:erlang.phash2(&1), 5) != 0))

      for limit <- [1, 7, 100, 200] do
        pages = walk([{"a", a}, {"b", b}], limit)
        walked = Enum.flat_map(pages, fn page -> Enum.map(page.entries, & &1.key) end)

        assert walked == Enum.sort(Enum.uniq(a ++ b)), "limit #{limit}"
      end
    end

    test "a merged page holds at most 200 keys, and continues from the last one" do
      a = for i <- 1..150, do: "a#{String.pad_leading("#{i}", 3, "0")}"
      b = for i <- 1..150, do: "b#{String.pad_leading("#{i}", 3, "0")}"

      merged =
        Fleet.merge_pages(
          [
            {"a", {:ok, %{entries: a, next_cursor: nil}}},
            {"b", {:ok, %{entries: b, next_cursor: nil}}}
          ],
          & &1
        )

      assert length(merged.entries) == 200
      assert merged.next_cursor == "b050"

      assert length(
               Fleet.merge_pages([{"a", {:ok, %{entries: a, next_cursor: nil}}}], & &1, limit: 20).entries
             ) ==
               20
    end

    test "an entry alike everywhere keeps one value; per-node values only when they differ or one is missing" do
      results = [
        {"a",
         {:ok,
          %{
            entries: [
              %{"k" => "same", "v" => 1},
              %{"k" => "differ", "v" => 1},
              %{"k" => "only-a", "v" => 1}
            ],
            next_cursor: nil
          }}},
        {"b",
         {:ok,
          %{entries: [%{"k" => "same", "v" => 1}, %{"k" => "differ", "v" => 2}], next_cursor: nil}}},
        {"c", {:error, Error.unreachable("c", :timeout)}}
      ]

      assert %{entries: entries, next_cursor: nil, failed: [{"c", %Error{kind: :unreachable}}]} =
               Fleet.merge_pages(results, & &1["k"])

      assert [
               %{
                 key: "differ",
                 value: nil,
                 nodes: 2,
                 per_node: %{"a" => {:ok, %{"v" => 1}}, "b" => {:ok, %{"v" => 2}}}
               },
               %{
                 key: "only-a",
                 value: nil,
                 nodes: 1,
                 per_node: %{"a" => {:ok, _}, "b" => :missing}
               },
               %{key: "same", value: %{"v" => 1}, nodes: 2, per_node: nil}
             ] = entries

      assert %{entries: [%{key: "differ", per_node: nil}, _, _]} =
               Fleet.merge_pages(results, & &1["k"], normalize: &Map.delete(&1, "v"))
    end

    test "no page answered is an empty page whose failures are named" do
      assert %{entries: [], next_cursor: nil, failed: [{"a", _}]} =
               Fleet.merge_pages([{"a", {:error, Error.unreachable("a", :timeout)}}], & &1)
    end
  end
end
