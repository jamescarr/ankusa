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

  defp puts(agent), do: PolicyStore.calls(agent, :policy_put_many)

  defp encoded(records), do: for({tenant, record} <- records, do: {tenant, JSON.encode!(record)})

  # Another node's write of whole records, straight to the store, over
  # whatever it holds.
  defp elsewhere(node, agent, records) do
    entries =
      for {tenant, json} <- encoded(records), do: {tenant, json, PolicyStore.version(agent)}

    assert {:ok, _versions} = PolicyStore.policy_put_many(node.instance, entries, 1_000)
  end

  # Another node's change to the tenants made while this node writes them again
  # over a conflict's answer: the retry conflicts too.
  defp race(agent, records), do: PolicyStore.change_on_conflict(agent, encoded(records))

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

    test "a limit put on a node that has not read another node's suspension is made over it",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)

      assert {:ok, suspension} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      calls = puts(agent)

      assert {:ok, %{rate: 100}} = RateLimiter.put_override(a.instance, "acme", @limit)

      # One refused attempt, then the write over the suspension it answered.
      assert puts(agent) == calls + 2

      assert %{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "acme"))

      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == suspension
      assert [%{action: "rate_limit.put"}] = audit_rows(a.instance, @policy_actions)

      # The other node reads the limit and keeps its suspension.
      PolicyStore.release_changes(agent)
      PolicySync.sync(b.instance)
      assert {%{rate: 100, burst: 200}, :override} = RateLimiter.effective(b.instance, "acme")
      assert Suspension.get(b.instance, "acme") == suspension
    end

    test "a suspension put on a node that has not read another node's limit keeps the limit",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)

      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", @limit)
      assert {:ok, suspension} = Suspension.put(a.instance, "acme", %{"mode" => "reject"})
      assert suspension.revision == PolicyStore.versions(agent)["acme"]

      assert %{"limit" => %{"rate" => 100}, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "acme"))

      assert {%{rate: 100}, :override} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == suspension
      assert [%{action: "tenant.suspend"}] = audit_rows(a.instance, @policy_actions)
    end

    test "a delete and a lift are made over what another node changed since",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))

      for tenant <- ["acme", "globex"] do
        assert {:ok, _} = RateLimiter.put_override(b.instance, tenant, @limit)
        assert {:ok, _} = Suspension.put(b.instance, tenant, %{"mode" => "reject"})
      end

      PolicySync.sync(a.instance)
      hold(agent)

      for tenant <- ["acme", "globex"] do
        assert {:ok, _} =
                 RateLimiter.put_override(b.instance, tenant, %{"rate" => 5, "burst" => 5})
      end

      assert :ok = Suspension.delete(a.instance, "acme")
      assert :ok = RateLimiter.delete_override(a.instance, "globex")

      assert %{"limit" => %{"rate" => 5}, "suspension" => nil} =
               JSON.decode!(record(agent, "acme"))

      assert %{"limit" => nil, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "globex"))

      assert {%{rate: 5}, :override} = RateLimiter.effective(a.instance, "acme")
      assert Suspension.get(a.instance, "acme") == nil
      assert {nil, :none} = RateLimiter.effective(a.instance, "globex")
      assert %{mode: :reject} = Suspension.get(a.instance, "globex")

      assert [%{action: "tenant.resume"}, %{action: "rate_limit.delete"}] =
               audit_rows(a.instance, @policy_actions)
    end

    test "a write another node already made is unchanged, and a page read before the conflict does not undo it",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(b.instance, "globex", @limit)
      PolicySync.sync(a.instance)
      hold(agent)

      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", @limit)
      limited = {"acme", record(agent, "acme"), PolicyStore.versions(agent)["acme"]}
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      assert :ok = RateLimiter.delete_override(b.instance, "globex")
      calls = puts(agent)

      # Each conflict answers what the write would make: nothing left to write.
      assert {:ok, %{rate: 100}} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert {:error, :not_found} = RateLimiter.delete_override(a.instance, "globex")
      assert puts(agent) == calls + 2
      assert audit_rows(a.instance, @policy_actions) == []
      assert %{mode: :reject} = Suspension.get(a.instance, "acme")

      # A page of changes read before the conflict and applied after it.
      assert :ok = RateLimiter.apply_remote(a.instance, [limited])
      assert %{mode: :reject} = Suspension.get(a.instance, "acme")
      assert {%{rate: 100}, :override} = RateLimiter.effective(a.instance, "acme")
    end

    test "a bulk write with one stale tenant is made whole over it, and refused whole when it changes again",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)
      assert {:ok, _} = Suspension.put(b.instance, "globex", %{"mode" => "reject"})
      tenants = ["acme", "globex", "initech"]

      assert {:ok, %{put: 3, deleted: 0, unchanged: 0}} =
               RateLimiter.put_overrides(a.instance, for(t <- tenants, do: {t, @limit}))

      for tenant <- tenants do
        assert %{"limit" => %{"rate" => 100}} = JSON.decode!(record(agent, tenant))
      end

      assert %{"suspension" => %{"mode" => "reject"}} = JSON.decode!(record(agent, "globex"))
      assert [%{action: "rate_limit.bulk"}] = audit_rows(a.instance, @policy_actions)

      # globex changes on B, and again while A makes the write over that.
      assert {:ok, _} =
               Suspension.put(b.instance, "globex", %{"mode" => "reject", "reason" => "late"})

      race(agent, [
        {"globex",
         %{
           "limit" => nil,
           "suspension" => %{"mode" => "reject", "reason" => "later", "since" => 1}
         }}
      ])

      before = PolicyStore.records(agent)
      five = %{"rate" => 5, "burst" => 5}

      assert {:error, {:conflict, ["globex"]}} =
               RateLimiter.put_overrides(a.instance, for(t <- tenants, do: {t, five}))

      assert Map.delete(PolicyStore.records(agent), "globex") == Map.delete(before, "globex")
      assert {%{rate: 100}, :override} = RateLimiter.effective(a.instance, "acme")
      assert [%{action: "rate_limit.bulk"}] = audit_rows(a.instance, @policy_actions)
    end

    test "a node's own writes, and writes to tenants nobody else changed, are taken while it is stale",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      calls = puts(agent)

      assert {:ok, _} = RateLimiter.put_override(a.instance, "globex", @limit)

      assert {:ok, _} =
               RateLimiter.put_override(a.instance, "globex", %{"rate" => 5, "burst" => 5})

      assert {:ok, _} = Suspension.put(a.instance, "globex", %{"mode" => "reject"})
      assert :ok = RateLimiter.delete_override(a.instance, "globex")
      assert {:ok, _} = RateLimiter.put_override(a.instance, "initech", @limit)

      # Each took the store once: none of them conflicted.
      assert puts(agent) == calls + 5

      assert %{"limit" => nil, "suspension" => %{"mode" => "reject"}} =
               JSON.decode!(record(agent, "globex"))

      assert record(agent, "initech") != nil
    end

    test "two nodes creating one tenant's override: the second is made over the first",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)

      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      calls = puts(agent)

      assert {:ok, %{rate: 5}} =
               RateLimiter.put_override(b.instance, "acme", %{"rate" => 5, "burst" => 5})

      assert puts(agent) == calls + 2
      assert %{"limit" => %{"rate" => 5}} = JSON.decode!(record(agent, "acme"))
      assert {%{rate: 5}, :override} = RateLimiter.effective(b.instance, "acme")
    end

    test "a write that conflicts again while it is made over the first conflict changes nothing",
         %{agent: agent} do
      a = start(fleet(agent))
      b = start(fleet(agent))
      hold(agent)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})

      raced = %{
        "limit" => %{"rate" => 3, "burst" => 3},
        "suspension" => %{"mode" => "reject", "reason" => "raced", "since" => 1}
      }

      race(agent, [{"acme", raced}])
      calls = puts(agent)

      assert {:error, {:conflict, ["acme"]}} =
               RateLimiter.put_override(a.instance, "acme", @limit)

      assert puts(agent) == calls + 2
      assert record(agent, "acme") == JSON.encode!(raced)
      assert audit_rows(a.instance, @policy_actions) == []

      # What the store answered is this node's, and the call repeated is made
      # over it.
      assert {%{rate: 3, burst: 3}, :override} = RateLimiter.effective(a.instance, "acme")
      assert %{reason: "raced"} = Suspension.get(a.instance, "acme")
      assert {:ok, _} = RateLimiter.put_override(a.instance, "acme", @limit)
      assert puts(agent) == calls + 3

      assert %{"limit" => %{"rate" => 100}, "suspension" => %{"reason" => "raced"}} =
               JSON.decode!(record(agent, "acme"))

      assert [%{action: "rate_limit.put"}] = audit_rows(a.instance, @policy_actions)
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

    test "the admin API answers a write that conflicts twice 409 policy_conflict, naming the tenants sorted",
         %{agent: agent} do
      a = start(fleet(agent, admin: %{enabled: true, port: 0}))
      b = start(fleet(agent))
      assert {:ok, _} = RateLimiter.put_override(b.instance, "acme", @limit)
      assert {:ok, _} = Suspension.put(b.instance, "acme", %{"mode" => "reject"})
      PolicySync.sync(a.instance)
      hold(agent)

      # Before each write another node changes its tenants after A's mirror,
      # and again while A makes the write over that change.
      changed = fn n ->
        %{
          "limit" => %{"rate" => n, "burst" => n},
          "suspension" => %{"mode" => "reject", "reason" => "r#{n}", "since" => 1}
        }
      end

      stale = fn tenants, n ->
        elsewhere(b, agent, for(t <- tenants, do: {t, changed.(n)}))
        race(agent, for(t <- tenants, do: {t, changed.(n + 1)}))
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

      stale.(["acme"], 10)

      assert {409, conflict.(["acme"])} ==
               admin(a, :put, "/v1/tenants/acme/rate-limit", limit)

      stale.(["acme"], 20)
      assert {409, conflict.(["acme"])} == admin(a, :delete, "/v1/tenants/acme/rate-limit")
      stale.(["acme"], 30)

      assert {409, conflict.(["acme"])} ==
               admin(a, :put, "/v1/tenants/acme/suspension", %{
                 "mode" => "reject",
                 "reason" => "x"
               })

      stale.(["acme"], 40)
      assert {409, conflict.(["acme"])} == admin(a, :delete, "/v1/tenants/acme/suspension")
      stale.(["acme", "globex"], 50)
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
