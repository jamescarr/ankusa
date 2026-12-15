defmodule Ankusa.Edge.PolicySyncTest do
  @moduledoc """
  Overrides and suspensions shared by a fleet (`rate_limits.overrides: :fleet`,
  ADR 0007 §10): real edge instances on one in-memory policy store
  (`Ankusa.Test.PolicyStore`), the writes through `Ankusa.Edge.RateLimiter` and
  `Ankusa.Tenant.Suspension`, and the mirror (`Ankusa.Edge.PolicySync`) made to
  poll with `PolicySync.sync/1` instead of a sleep. The Redis store is
  `ankusa_redis`'s; this file owns what core promises whatever the store.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Audit.Context
  alias Ankusa.Edge.{PolicySync, RateLimiter}
  alias Ankusa.Store
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.{Erase, Suspension}
  alias Ankusa.Test.PolicyStore

  @limit %{"rate" => 100, "burst" => 200}

  setup do
    agent = start_supervised!(%{id: PolicyStore, start: {PolicyStore, :start, [[]]}})
    %{agent: agent}
  end

  defp fleet(agent, overrides \\ []) do
    test_config(
      Keyword.merge(
        [
          roles: [:edge],
          rate_limits: %{overrides: :fleet},
          fleet: %{store: {PolicyStore, agent: agent}}
        ],
        overrides
      )
    )
  end

  defp start(config) do
    start_supervised!({Ankusa.Instance, config}, id: config.instance)
    config
  end

  defp restart(config) do
    stop_supervised!(config.instance)
    start(config)
  end

  defp audit_rows(inst, actions) do
    {:ok, entries} = Ankusa.Audit.page(inst, 0, 10_000)
    for {_seq, {:ok, row}} <- entries, row.action in actions, do: row
  end

  defp overrides(inst), do: RateLimiter.page(inst, nil, 10_000).tenants

  # A node's later reads of the changes answer nothing written from now on:
  # its mirror is behind every write made after this call.
  defp hold(agent), do: PolicyStore.hold_changes(agent, PolicyStore.version(agent))

  defp record(agent, tenant), do: agent |> PolicyStore.records() |> Map.get(tenant)

  defp admin(config, method, path, body \\ nil) do
    conn =
      method
      |> Plug.Test.conn(path, if(body, do: JSON.encode!(body), else: ""))
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Ankusa.Admin.Router.call(Ankusa.Admin.Router.init(instance: config.instance))

    {conn.status, if(conn.resp_body in [nil, ""], do: nil, else: JSON.decode!(conn.resp_body))}
  end

  describe "config" do
    test "overrides is :node or :fleet, and :fleet needs a store with the policy callbacks" do
      needs =
        "rate_limits.overrides: :fleet needs a fleet.store that implements the " <>
          "policy callbacks of Ankusa.RateLimiter.Store"

      for {rate_limits, fleet, message} <- [
            {%{overrides: :cluster}, %{},
             "rate_limits.overrides must be :node or :fleet, got :cluster"},
            {%{overrides: :fleet}, %{}, needs},
            {%{overrides: :fleet}, %{store: {Ankusa.Test.Dual.FleetStub, table: :none}}, needs}
          ] do
        config = Ankusa.Config.new(rate_limits: rate_limits, fleet: fleet)
        assert_raise ArgumentError, message, fn -> RateLimiter.validate_config!(config) end
      end

      config =
        Ankusa.Config.new(
          rate_limits: %{overrides: :fleet},
          fleet: %{store: {PolicyStore, agent: self()}}
        )

      assert :ok = RateLimiter.validate_config!(config)
    end
  end

  describe "writes" do
    test "an override, a suspension and their deletes made on one node are in force on the other",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))

      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")
      assert {nil, :none} = RateLimiter.effective(b.instance, "acme")

      PolicySync.sync(b.instance)
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(b.instance, "acme")

      # A suspension's revision is the store's version of its write, on its
      # audit row too.
      assert {:ok, suspension} =
               Suspension.put(a.instance, "acme", %{"mode" => "reject", "reason" => "unpaid"})

      assert suspension.revision == PolicyStore.versions(agent)["acme"]
      assert [row] = audit_rows(a.instance, ["tenant.suspend"])
      assert row.result == "ok" and row.revision == suspension.revision

      PolicySync.sync(b.instance)
      assert Suspension.get(b.instance, "acme") == suspension

      # A limit written for a suspended tenant keeps the suspension's revision.
      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", %{"rate" => 5, "burst" => 5})
      PolicySync.sync(a.instance)
      assert {%{rate: 5, burst: 5}, :override} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == suspension

      assert :ok = Suspension.delete(b.instance, "acme")
      assert [resume] = audit_rows(b.instance, ["tenant.resume"])
      assert resume.revision == PolicyStore.versions(agent)["acme"]
      assert resume.revision > suspension.revision
      assert :ok = RateLimiter.delete_override(b.instance, "acme")

      PolicySync.sync(a.instance)
      assert Suspension.get(a.instance, "acme") == nil
      assert {nil, :none} = RateLimiter.effective(a.instance, "acme")
      assert PolicyStore.records(agent) == %{}
    end

    test "a write the store refuses changes nothing anywhere and leaves no audit row",
         %{agent: agent} do
      a = start(fleet(agent))
      PolicyStore.down(agent)

      assert {:error, :store_unavailable} = RateLimiter.put_override(a.instance, "acme", @limit)

      assert {:error, :store_unavailable} =
               RateLimiter.put_overrides(a.instance, [{"acme", @limit}])

      assert {:error, :store_unavailable} =
               Suspension.put(a.instance, "acme", %{"mode" => "reject"})

      assert {nil, :none} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == nil
      assert :not_found = Store.get(a.instance, :default, Keys.rate_limit("acme"))
      assert :not_found = Store.get(a.instance, :default, Keys.tenant_policy("acme"))

      assert audit_rows(a.instance, ["rate_limit.put", "rate_limit.bulk", "tenant.suspend"]) ==
               []

      PolicyStore.up(agent)
      assert PolicyStore.records(agent) == %{}
    end

    test "a change made elsewhere resets the tenant's buckets here, and a record it has does not",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))

      assert {:ok, _} =
               RateLimiter.put_override(a.instance, "acme", %{"rate" => 0.001, "burst" => 1})

      PolicySync.sync(b.instance)
      assert :ok = RateLimiter.hit(b.instance, "acme")
      assert {:error, {:rate_limited, _}} = RateLimiter.hit(b.instance, "acme")

      # The same record again: nothing changed, the bucket stays drained.
      version = PolicyStore.versions(agent)["acme"]
      record = PolicyStore.records(agent)["acme"]
      assert :ok = RateLimiter.apply_remote(b.instance, [{"acme", record, version}])
      assert {:error, {:rate_limited, _}} = RateLimiter.hit(b.instance, "acme")

      assert {:ok, _} =
               RateLimiter.put_override(a.instance, "acme", %{"rate" => 0.001, "burst" => 2})

      PolicySync.sync(b.instance)
      assert :ok = RateLimiter.hit(b.instance, "acme")
    end

    test "a page read before this node's own write does not undo it", %{agent: agent} do
      a = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      version = PolicyStore.versions(agent)["acme"]
      older = JSON.encode!(%{"limit" => %{"rate" => 1, "burst" => 1}, "suspension" => nil})

      assert :ok = RateLimiter.apply_remote(a.instance, [{"acme", older, version - 1}])
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")

      assert :ok = RateLimiter.apply_remote(a.instance, [{"acme", older, version + 1}])
      assert {%{rate: 1, burst: 1}, :override} = RateLimiter.effective(a.instance, "acme")
    end

    test "a burst of bulk writes that ends in the middle of a page arrives whole",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      tenant = fn n -> "t#{String.pad_leading(Integer.to_string(n), 4, "0")}" end

      assert {:ok, %{put: 600}} =
               RateLimiter.put_overrides(a.instance, for(n <- 1..600, do: {tenant.(n), @limit}))

      assert {:ok, %{put: 700}} =
               RateLimiter.put_overrides(
                 a.instance,
                 for(n <- 601..1300, do: {tenant.(n), @limit})
               )

      assert overrides(b.instance) == []
      PolicySync.sync(b.instance)
      assert length(overrides(b.instance)) == 1300
    end
  end

  describe "a write against a stale copy" do
    @policy_actions [
      "rate_limit.put",
      "rate_limit.delete",
      "rate_limit.bulk",
      "tenant.suspend",
      "tenant.resume"
    ]

    test "a limit put on a node that has not read another node's suspension changes nothing",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)

      assert {:ok, suspension} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      suspended = record(agent, "acme")
      PolicySync.sync(a.instance)

      assert {:error, {:conflict, ["acme"]}} =
               RateLimiter.put_override(a.instance, "acme", @limit)

      assert {:error, {:conflict, ["acme"]}} =
               Suspension.put(a.instance, "acme", %{"mode" => "reject", "reason" => "late"})

      # Nothing changed anywhere: the store, either node's tables and cache.
      assert record(agent, "acme") == suspended
      assert {nil, :none} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == nil
      assert :not_found = Store.get(a.instance, :default, Keys.rate_limit("acme"))
      assert :not_found = Store.get(a.instance, :default, Keys.tenant_policy("acme"))
      assert Suspension.get(b.instance, "acme") == suspension
      assert audit_rows(a.instance, @policy_actions) == []
      assert [%{action: "tenant.suspend"}] = audit_rows(b.instance, @policy_actions)

      # Once the node has read the suspension the same write is taken, over it.
      PolicyStore.release_changes(agent)
      PolicySync.sync(a.instance)
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)

      assert %{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "acme"))
    end

    test "a delete and a lift of what another node changed since are refused",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", @limit)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      PolicySync.sync(a.instance)
      hold(agent)

      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", %{"rate" => 5, "burst" => 5})
      changed = record(agent, "acme")

      assert {:error, {:conflict, ["acme"]}} = RateLimiter.delete_override(a.instance, "acme")
      assert {:error, {:conflict, ["acme"]}} = Suspension.delete(a.instance, "acme")

      assert record(agent, "acme") == changed
      assert {%{rate: 100}, :override} = RateLimiter.effective(a.instance, "acme")
      assert %{mode: :reject} = Suspension.get(a.instance, "acme")
      assert audit_rows(a.instance, @policy_actions) == []
    end

    test "a bulk write with one stale tenant writes none of them", %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)
      assert {:ok, _} = Suspension.put(b.instance, "globex", %{"mode" => "reject"})
      before = PolicyStore.records(agent)

      assert {:error, {:conflict, ["globex"]}} =
               RateLimiter.put_overrides(a.instance, [
                 {"acme", @limit},
                 {"globex", @limit},
                 {"initech", @limit}
               ])

      assert PolicyStore.records(agent) == before
      assert overrides(a.instance) == []
      assert audit_rows(a.instance, @policy_actions) == []
    end

    test "a node's own writes, and writes to tenants nobody else changed, are taken while it is stale",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})

      assert {:ok, _} = RateLimiter.put_override(a.instance, "globex", @limit)

      assert {:ok, _} =
               RateLimiter.put_override(a.instance, "globex", %{"rate" => 5, "burst" => 5})

      assert {:ok, _} = Suspension.put(a.instance, "globex", %{"mode" => "reject"})
      assert :ok = RateLimiter.delete_override(a.instance, "globex")
      assert {:ok, _} = RateLimiter.put_override(a.instance, "initech", @limit)

      assert %{"limit" => nil, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "globex"))

      assert record(agent, "initech") != nil
    end

    test "two nodes creating one tenant's override: the second is refused", %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)

      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)

      assert {:error, {:conflict, ["acme"]}} =
               RateLimiter.put_override(b.instance, "acme", %{"rate" => 5, "burst" => 5})

      assert %{"limit" => %{"rate" => 100}} = JSON.decode!(record(agent, "acme"))
      assert {nil, :none} = RateLimiter.effective(b.instance, "acme")
    end

    test "a node that has not loaded the store writes nothing and does not call it",
         %{agent: agent} do
      a = start(fleet(agent))
      PolicyStore.down(agent)
      a = restart(a)
      refute PolicySync.loaded?(a.instance)
      calls = PolicyStore.calls(agent, :policy_put_many)

      assert {:error, :store_unavailable} = RateLimiter.put_override(a.instance, "acme", @limit)

      assert {:error, :store_unavailable} =
               RateLimiter.put_overrides(a.instance, [{"acme", @limit}])

      assert {:error, :store_unavailable} =
               Suspension.put(a.instance, "acme", %{"mode" => "reject"})

      assert PolicyStore.calls(agent, :policy_put_many) == calls
      assert {nil, :none} = RateLimiter.effective(a.instance, "acme")
      assert audit_rows(a.instance, @policy_actions) == []
    end

    test "the admin API answers a refused write 409 policy_conflict, naming the tenants sorted",
         %{agent: agent} do
      a = start(fleet(agent, admin: %{enabled: true, port: 0}))
      b = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", @limit)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      PolicySync.sync(a.instance)
      hold(agent)

      # B changes acme and creates globex after A's mirror.
      for tenant <- ["acme", "globex"] do
        assert {:ok, _} =
                 RateLimiter.put_override(b.instance, tenant, %{"rate" => 5, "burst" => 5})
      end

      conflict = fn tenants ->
        %{
          "error" => "policy_conflict",
          "tenants" => tenants,
          "message" =>
            "another node changed these tenants since this node read them; " <>
              "read them again and repeat the write"
        }
      end

      limit = %{"rate" => 7, "burst" => 7}

      assert {409, conflict.(["acme"])} ==
               admin(a, :put, "/v1/tenants/acme/rate-limit", limit)

      assert {409, conflict.(["acme"])} == admin(a, :delete, "/v1/tenants/acme/rate-limit")

      assert {409, conflict.(["acme"])} ==
               admin(a, :put, "/v1/tenants/acme/suspension", %{
                 "mode" => "reject",
                 "reason" => "x"
               })

      assert {409, conflict.(["acme"])} == admin(a, :delete, "/v1/tenants/acme/suspension")

      bulk = %{"tenants" => %{"initech" => limit, "globex" => limit, "acme" => limit}}
      assert {409, conflict.(["acme", "globex"])} == admin(a, :put, "/v1/rate-limits", bulk)

      assert audit_rows(a.instance, @policy_actions) == []
      refute Map.has_key?(PolicyStore.records(agent), "initech")
    end

    test "under overrides: node a write never goes to a store and is never refused",
         %{agent: agent} do
      a = start(test_config(roles: [:edge], fleet: %{store: {PolicyStore, agent: agent}}))

      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", %{"rate" => 5, "burst" => 5})
      assert {:ok, _} = Suspension.put(a.instance, "acme", %{"mode" => "reject"})
      assert :ok = Suspension.delete(a.instance, "acme")
      assert :ok = RateLimiter.delete_override(a.instance, "acme")
      assert {:ok, %{put: 1}} = RateLimiter.put_overrides(a.instance, [{"globex", @limit}])

      assert PolicyStore.calls(agent, :policy_put_many) == 0
      assert PolicyStore.records(agent) == %{}
    end
  end

  describe "boot" do
    test "a node that boots without the store serves its cache, and loads once it answers",
         %{agent: agent} do
      a = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert PolicySync.loaded?(a.instance)

      PolicyStore.down(agent)
      a = restart(a)

      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")
      refute PolicySync.loaded?(a.instance)

      test = self()
      handler = {__MODULE__, make_ref()}

      :telemetry.attach(
        handler,
        [:ankusa, :fleet, :degraded],
        fn _event, %{degraded: degraded}, %{instance: inst, kind: kind}, _ ->
          if inst == a.instance, do: send(test, {:degraded, kind, degraded})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      PolicySync.sync(a.instance)
      assert_received {:degraded, :policy, 1}

      PolicyStore.up(agent)
      PolicySync.sync(a.instance)
      assert PolicySync.loaded?(a.instance)
      assert_received {:degraded, :policy, 0}
    end

    test "a node offers its own overrides once to each store it has not followed",
         %{agent: agent} do
      node = test_config(roles: [:edge])
      start(node)
      assert {:ok, _} = RateLimiter.put_override(node.instance, "acme", @limit)
      assert {:ok, suspended} = Suspension.put(node.instance, "globex", %{"mode" => "reject"})
      stop_supervised!(node.instance)

      # The key switched on: the store takes the node's own.
      a =
        start(%{
          node
          | rate_limits: %{node.rate_limits | overrides: :fleet},
            fleet: %{node.fleet | store: {PolicyStore, agent: agent}}
        })

      assert PolicySync.loaded?(a.instance)
      assert PolicyStore.calls(agent, :policy_import) == 1
      assert Map.keys(PolicyStore.records(agent)) == ["acme", "globex"]
      assert Suspension.get(a.instance, "globex") == suspended

      # The same store again: no offer.
      a = restart(a)
      assert PolicyStore.calls(agent, :policy_import) == 1
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")

      # The store lost its data: the next poll offers the node's copy again.
      PolicyStore.reset(agent)
      PolicySync.sync(a.instance)
      assert PolicyStore.calls(agent, :policy_import) == 2
      assert Map.keys(PolicyStore.records(agent)) == ["acme", "globex"]
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "globex").mode == :reject
    end

    test "a boot load drops what the store it followed no longer holds", %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert {:ok, _} = RateLimiter.put_override(a.instance, "globex", @limit)
      stop_supervised!(a.instance)

      PolicySync.sync(b.instance)
      assert :ok = RateLimiter.delete_override(b.instance, "acme")
      # Gone without a trace (an erase): no change for a poll to see.
      assert :ok = PolicySync.forget(b.instance, "acme")

      a = start(a)
      assert {nil, :none} = RateLimiter.effective(a.instance, "acme")
      assert {%{rate: 100}, :override} = RateLimiter.effective(a.instance, "globex")
      assert PolicyStore.calls(agent, :policy_import) == 0
    end
  end

  test "an erase deletes the tenant through the store and leaves no trace of it there",
       %{agent: agent} do
    a = start(fleet(agent))
    assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
    assert {:ok, _} = Suspension.put(a.instance, "acme", %{"mode" => "reject"})
    assert {:ok, _} = RateLimiter.put_override(a.instance, "globex", @limit)

    assert {:ok, %{rate_limits: 1}} =
             Erase.run(:rate_limit, %{
               instance: a.instance,
               tenant: "acme",
               context: Context.system()
             })

    refute Map.has_key?(PolicyStore.records(agent), "acme")
    refute Map.has_key?(PolicyStore.versions(agent), "acme")
    assert Map.has_key?(PolicyStore.records(agent), "globex")
    assert Suspension.get(a.instance, "acme") == nil
  end
end
