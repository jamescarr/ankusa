defmodule AnkusaConsole.Fleet.WriteTest do
  # A write spread over the fleet: one request id on every node, an outcome per
  # group, and the only retries that cannot apply a change twice. The real
  # fleet for what a node records; stub nodes passed as `:targets` for the
  # answers a real fleet cannot give on demand.
  use AnkusaConsole.FleetCase, async: false

  import ExUnit.CaptureLog

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Changed, Credential, Fleet}
  alias AnkusaConsole.Fleet.{Node, Write}
  alias AnkusaConsole.Fleet.Targets.Group

  @may_have_applied "The node may have applied this; read it again before repeating."

  setup do
    %{alice: Credential.operator(token(:alice)), tenant: fresh("write")}
  end

  # A stub node that counts the requests it was sent.
  defp counted(answer) do
    hits = :counters.new(1, [])

    %{port: port} =
      stub_node(fn conn ->
        :counters.add(hits, 1, 1)
        answer.(conn)
      end)

    {node("s#{port}", port), hits}
  end

  defp node(id, port),
    do: %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}

  defp hits(counter), do: :counters.get(counter, 1)

  defp closed_port do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    port
  end

  defp ok(_conn), do: {200, %{"rate" => 1, "burst" => 1, "source" => "override"}}

  defp put_limit(extra \\ []) do
    fn node, credential, opts ->
      Admin.put_tenant_rate_limit(node, credential, "t", %{rate: 1, burst: 1}, opts ++ extra)
    end
  end

  defp run(groups, fun \\ put_limit(), opts \\ []) do
    Write.run(
      :limits,
      Credential.operator("stub-token"),
      fun,
      Keyword.merge([targets: groups, statuses: %{}], opts)
    )
  end

  describe "on the fleet" do
    setup do
      eventually(fn -> Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1)) end, 10_000)
      :ok
    end

    test "a limit reaches both nodes under one request id and the operator's name",
         %{alice: alice, tenant: tenant} do
      :ok = Changed.subscribe()

      result =
        Write.run(
          :limits,
          alice,
          &Admin.put_tenant_rate_limit(&1, &2, tenant, %{rate: 7, burst: 9}, &3),
          changed: {:tenant, tenant}
        )

      assert %Write.Result{status: :applied, request_id: "console." <> _} = result

      assert [
               %{node_id: "a", group: ["a"], result: :applied, response: %{status: 200}},
               %{node_id: "b", group: ["b"], result: :applied}
             ] = result.outcomes

      assert_receive {:changed, :tenant, ^tenant}, 1_000

      for node <- ["a", "b"] do
        assert {:ok, %{body: %{"entries" => rows}}} =
                 Admin.list_audit(Fleet.node(node), alice, tenant: tenant, limit: 10)

        assert Enum.any?(
                 rows,
                 &(&1["request_id"] == result.request_id and &1["actor"] == "alice")
               ),
               "node #{node}"
      end

      delete = &Admin.delete_tenant_rate_limit(&1, &2, tenant, &3)

      assert %{status: :applied, outcomes: [%{result: :applied}, %{result: :applied}]} =
               Write.run(:limits, alice, delete, absent_is_unchanged: true)

      assert %{status: :applied, outcomes: [%{result: :unchanged}, %{result: :unchanged}]} =
               Write.run(:limits, alice, delete, absent_is_unchanged: true)

      assert %{status: :failed, outcomes: [%{error: %Error{kind: :not_found}}, _]} =
               Write.run(:limits, alice, delete)
    end

    test "a token without the scope is refused by every node, and nothing is announced",
         %{tenant: tenant} do
      :ok = Changed.subscribe()
      bob = Credential.operator(token(:bob))

      result =
        Write.run(
          :limits,
          bob,
          &Admin.put_tenant_rate_limit(&1, &2, tenant, %{rate: 7, burst: 9}, &3),
          changed: {:tenant, tenant}
        )

      assert %{status: :failed, outcomes: [a, b]} = result

      for outcome <- [a, b] do
        assert %{result: :failed, error: %Error{kind: :forbidden} = error} = outcome
        assert Error.message(error) == "This token lacks rate_limits:write."
      end

      refute_receive {:changed, :tenant, ^tenant}, 600
    end

    test "only: runs the groups that hold the named nodes", %{alice: alice, tenant: tenant} do
      put = &Admin.put_tenant_rate_limit(&1, &2, tenant, %{rate: 7, burst: 9}, &3)

      assert %{status: :applied, outcomes: [%{node_id: "b", result: :applied}]} =
               Write.run(:limits, alice, put, only: ["b"])

      assert {:ok, %{body: %{"source" => "default"}}} =
               Admin.get_tenant_rate_limit(Fleet.node("a"), alice, tenant)

      assert {:ok, %{body: %{"source" => "override", "rate" => 7}}} =
               Admin.get_tenant_rate_limit(Fleet.node("b"), alice, tenant)

      Write.run(:limits, alice, &Admin.delete_tenant_rate_limit(&1, &2, tenant, &3))
    end
  end

  describe "the retries that are safe" do
    test "a policy_conflict is repeated once on the same node, after a pause" do
      {:ok, answers} = Agent.start_link(fn -> [409, 200] end)

      {conflicted, hits} =
        counted(fn conn ->
          case Agent.get_and_update(answers, fn [next | rest] -> {next, rest ++ [200]} end) do
            409 -> {409, %{"error" => "policy_conflict", "tenants" => ["t"]}}
            200 -> ok(conn)
          end
        end)

      started = System.monotonic_time(:millisecond)

      assert %{status: :applied, outcomes: [%{result: :applied}]} =
               run([%Group{nodes: [conflicted]}])

      assert System.monotonic_time(:millisecond) - started >= 1_200
      assert hits(hits) == 2
    end

    test "a second policy_conflict fails, with no third request" do
      {node, hits} = counted(fn _conn -> {409, %{"error" => "policy_conflict"}} end)

      assert %{status: :failed, outcomes: [%{error: %Error{code: "policy_conflict"} = error}]} =
               run([%Group{nodes: [node]}])

      assert hits(hits) == 2
      assert Error.message(error) =~ "Nothing was written"
    end

    test "a group moves on only when the node provably did not take the write" do
      refused = node("refused", closed_port())

      firsts = [
        {refused, nil},
        counted(fn _conn -> {503, %{"error" => "store_unavailable"}} end),
        counted(fn _conn -> {503, %{"error" => "audit_backlog"}} end),
        counted(fn _conn -> {409, %{"error" => "policy_unreadable", "tenants" => ["t"]}} end)
      ]

      for {first, _hits} <- firsts do
        {second, second_hits} = counted(&ok/1)

        assert %{status: :applied, outcomes: [outcome]} =
                 run([%Group{nodes: [first, second]}]),
               first.id

        assert %{node_id: id, group: [_, _], result: :applied} = outcome
        assert id == second.id
        assert hits(second_hits) == 1
      end
    end

    test "a write that may have reached the node ends its group, unrepeated" do
      %{port: silent_port} = stub_node(:silent)

      firsts = [
        {node("silent", silent_port), nil},
        counted(fn _conn ->
          {503, [{"content-type", "text/plain"}], "upstream connect error"}
        end),
        counted(fn _conn -> {500, %{"error" => "internal"}} end),
        counted(fn _conn -> {200, [{"content-type", "text/plain"}], "not json"} end)
      ]

      for {first, first_hits} <- firsts do
        {second, second_hits} = counted(&ok/1)

        assert %{status: :failed, outcomes: [outcome]} =
                 run([%Group{nodes: [first, second]}], put_limit(timeout_ms: 300))

        assert %{node_id: id, result: :failed, error: %Error{} = error} = outcome
        assert id == first.id
        assert Error.message(error) == @may_have_applied
        if first_hits, do: assert(hits(first_hits) == 1)
        assert hits(second_hits) == 0
      end
    end

    test "a group of four nodes tries three at most" do
      nodes = for _ <- 1..4, do: counted(fn _conn -> {503, %{"error" => "store_unavailable"}} end)

      assert %{status: :failed, outcomes: [%{error: %Error{code: "store_unavailable"}}]} =
               run([%Group{nodes: Enum.map(nodes, &elem(&1, 0))}])

      assert Enum.map(nodes, fn {_node, hits} -> hits(hits) end) == [1, 1, 1, 0]
    end

    test "an unreachable node is not asked and an unauthorized one is asked last" do
      {gone, gone_hits} = counted(&ok/1)
      {refusing, refusing_hits} = counted(&ok/1)
      {fine, fine_hits} = counted(&ok/1)

      assert %{outcomes: [%{node_id: id, result: :applied}]} =
               run([%Group{nodes: [gone, refusing, fine]}], put_limit(),
                 statuses: %{gone.id => :unreachable, refusing.id => :unauthorized}
               )

      assert id == fine.id
      assert {hits(gone_hits), hits(refusing_hits), hits(fine_hits)} == {0, 0, 1}

      assert %{outcomes: [%{result: :failed, error: %Error{kind: :unreachable} = error}]} =
               run([%Group{nodes: [gone]}], put_limit(), statuses: %{gone.id => :unreachable})

      assert Error.message(error) == "#{gone.id} did not answer."
      assert hits(gone_hits) == 0
    end
  end

  describe "outcomes" do
    test "role_not_enabled is skipped, and the write still applied elsewhere" do
      {skipping, _} =
        counted(fn _conn -> {409, %{"error" => "role_not_enabled", "role" => "edge"}} end)

      {taking, _} = counted(&ok/1)

      assert %{status: :applied, outcomes: [%{result: :skipped}, %{result: :applied}]} =
               run([%Group{nodes: [skipping]}, %Group{nodes: [taking]}])
    end

    test "a node whose facts are not known is sent nothing and says why" do
      {node, hits} = counted(&ok/1)

      assert %{status: :failed, outcomes: [not_reached, forbidden]} =
               run([
                 %Group{nodes: [node], unknown: :not_reached},
                 %Group{nodes: [%{node | id: "x"}], unknown: {:forbidden, "config:read"}}
               ])

      assert Error.message(not_reached.error) ==
               "Not reached since the console started; its roles are unknown."

      assert Error.message(forbidden.error) ==
               "The service token lacks config:read on x; its roles are unknown."

      assert hits(hits) == 0
    end

    test "the caller's own judgement of an answer is kept" do
      {node, _} = counted(fn _conn -> {409, %{"error" => "no_quota"}} end)

      skip = fn node, credential, opts ->
        case Admin.reset_tenant_quota(node, credential, "t", opts) do
          {:error, %Error{code: "no_quota"}} = answer -> {:skipped, answer}
          answer -> answer
        end
      end

      assert %{status: :applied, outcomes: [%{result: :skipped, error: %Error{code: "no_quota"}}]} =
               run([%Group{nodes: [node]}], skip)

      unchanged = fn _node, _credential, _opts ->
        {:unchanged, {:ok, %{status: 200, body: %{}}}}
      end

      assert %{outcomes: [%{result: :unchanged, response: %{status: 200}}]} =
               run([%Group{nodes: [node]}], unchanged)
    end

    test "a request that raises or never returns fails that node alone, leaving nothing behind" do
      {taking, _} = counted(&ok/1)
      raising = %{taking | id: "raising"}
      hanging = %{taking | id: "hanging"}

      fun = fn
        %{id: "raising"}, _credential, _opts -> raise "boom"
        %{id: "hanging"}, _credential, _opts -> Process.sleep(:infinity)
        node, credential, opts -> put_limit().(node, credential, opts)
      end

      capture_log(fn ->
        assert %{status: :partial, outcomes: [raised, hung, applied]} =
                 run(
                   [%Group{nodes: [raising]}, %Group{nodes: [hanging]}, %Group{nodes: [taking]}],
                   fun,
                   timeout_ms: 100
                 )

        assert %{result: :failed, error: %Error{kind: :unexpected}} = raised
        assert Error.message(raised.error) == @may_have_applied
        assert %{result: :failed, error: %Error{kind: :unreachable, reason: :timeout}} = hung
        assert %{result: :applied} = applied
      end)

      refute_receive _anything, 200
    end

    test "only: keeps the groups that hold a named node" do
      {a, _} = counted(&ok/1)
      {b, b_hits} = counted(&ok/1)

      assert %{outcomes: [%{node_id: id}]} =
               run([%Group{nodes: [a]}, %Group{nodes: [b]}], put_limit(), only: [b.id])

      assert id == b.id
      assert hits(b_hits) == 1
    end

    test "a fleet whose sources are all in config files fails on every node, unasked" do
      assert %{status: :failed, outcomes: outcomes} =
               Write.run(:sources, Credential.operator("t"), fn _, _, _ -> flunk("asked") end,
                 targets: {:error, :read_only},
                 only: ["a"]
               )

      assert [%{node_id: "a", result: :failed, error: error}] = outcomes

      assert Error.message(error) ==
               "Sources come from the config file on a; the API cannot change them."
    end

    test "nothing to write to is a failed write" do
      assert %{status: :failed, outcomes: []} = run([])
    end
  end
end
