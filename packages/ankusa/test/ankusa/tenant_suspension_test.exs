defmodule Ankusa.Tenant.SuspensionTest do
  @moduledoc """
  A tenant's suspension (ADR 0007 §6), end to end: the switch itself
  (`Ankusa.Tenant.Suspension`), what ingest answers through the real edge
  router while it lasts, and the `p:` row it lives in across a restart.
  The admin routes are in `Ankusa.Admin.RouterTest`.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Edge.{Hold, Ingest, Quota, RateLimiter, Router}
  alias Ankusa.Store
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Suspension

  # Accepts everything and says nothing of durability, so it counts as durable:
  # a `wal: :none` node boots with it.
  defmodule Sink do
    @moduledoc false
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: :ok
  end

  @secret "whsec_" <> Base.encode64("supersecret-key")
  @open %{rate: 1_000_000, burst: 1_000_000}
  @day_quota %{period: :day, hooks: 100}

  @sources %{
    "demo" => [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{__MODULE__.Sink, []}]
    ],
    "signed" => [
      verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
      trust_url_tenant: true,
      on_verify_failure: :reject,
      sinks: [{__MODULE__.Sink, []}]
    ],
    "flagging" => [
      verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
      trust_url_tenant: true,
      on_verify_failure: :accept_flag,
      sinks: [{__MODULE__.Sink, []}]
    ],
    "picky" => [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{__MODULE__.Sink, filter: %{"header.x-kind" => "keep"}}]
    ]
  }

  defp start_edge(overrides \\ []) do
    config =
      test_config(
        [
          roles: [:edge],
          route_resolver: {Ankusa.RouteResolver.TenantPath, []},
          rate_limits: %{
            default: @open,
            tenants: %{"acme" => %{rate: 0.001, burst: 2, quota: @day_quota}}
          },
          source_store: {Ankusa.SourceStore.Static, sources: @sources}
        ] ++ overrides
      )

    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp restart(config) do
    stop_supervised!({Ankusa.Instance, config.instance})
    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp post(config, tenant, source, body \\ "{}", headers \\ []) do
    conn =
      Plug.Test.conn(:post, "/webhooks/#{tenant}/#{source}", body)
      |> then(fn c ->
        Enum.reduce(headers, c, fn {k, v}, c -> Plug.Conn.put_req_header(c, k, v) end)
      end)

    Router.call(conn, Router.init(instance: config.instance))
  end

  defp status(config, tenant, source \\ "demo"), do: post(config, tenant, source).status

  defp forged do
    [
      {"webhook-id", "msg_forged"},
      {"webhook-timestamp", to_string(System.system_time(:second))},
      {"webhook-signature", "v1,deadbeef"}
    ]
  end

  defp stored_tenants(config) do
    %{lo: lo, hi: hi} = Keys.family(:hooks)

    {:ok, tenants} =
      Store.fold(config.instance, :hooks, {lo, hi}, [], fn _key, bin, acc ->
        {:ok, env} = Ankusa.Envelope.from_binary(bin)
        {:cont, [env.tenant_id | acc]}
      end)

    tenants
  end

  defp policy_row(config, tenant) do
    case Store.get(config.instance, :default, Keys.tenant_policy(tenant)) do
      {:ok, value} -> JSON.decode!(value)
      :not_found -> :not_found
    end
  end

  describe "the switch" do
    test "put validates the body with ADR 0007's messages and changes nothing on a refusal" do
      inst = start_edge().instance

      for {attrs, message} <- [
            {%{}, "mode must be one of reject, quarantine"},
            {%{"mode" => "pause"}, "mode must be one of reject, quarantine"},
            {%{"mode" => "reject", "reason" => 7},
             "reason must be a string of at most 256 bytes"},
            {%{"mode" => "reject", "reason" => String.duplicate("x", 257)},
             "reason must be a string of at most 256 bytes"},
            {%{"mode" => "reject", "until" => 1}, ~s(unknown field "until")},
            {"reject", "body must be a JSON object"}
          ] do
        assert Suspension.put(inst, "acme", attrs) == {:error, :invalid, message},
               inspect(attrs)
      end

      assert {:error, :invalid, _} = Suspension.put(inst, "not valid", %{"mode" => "reject"})
      assert Suspension.get(inst, "acme") == nil
      assert Suspension.count(inst) == 0

      reason = String.duplicate("x", 256)

      assert {:ok, %{reason: ^reason}} =
               Suspension.put(inst, "acme", %{"mode" => "reject", "reason" => reason})
    end

    test "mode: quarantine needs wal.type disk or dual" do
      inst = start_edge(wal: :none).instance

      assert Suspension.put(inst, "acme", %{"mode" => "quarantine"}) ==
               {:error, :invalid, "mode: quarantine needs wal.type disk or dual"}

      assert {:ok, %{mode: :reject}} = Suspension.put(inst, "acme", %{"mode" => "reject"})
    end

    test "since is kept by a later put, every write takes a higher revision, and delete lifts it" do
      inst = start_edge().instance

      assert {:ok, first} = Suspension.put(inst, "acme", %{"mode" => "reject", "reason" => "a"})
      assert %{mode: :reject, reason: "a", since: since, revision: r1} = first
      assert r1 >= since

      assert {:ok, second} = Suspension.put(inst, "acme", %{"mode" => "quarantine"})
      assert %{mode: :quarantine, reason: nil, since: ^since, revision: r2} = second
      assert r2 > r1
      assert Suspension.get(inst, "acme") == second
      assert Suspension.mode(inst, "acme") == :quarantine
      assert Suspension.count(inst) == 1

      assert Suspension.delete(inst, "acme") == :ok
      assert Suspension.get(inst, "acme") == nil
      assert Suspension.mode(inst, "acme") == nil
      assert Suspension.delete(inst, "acme") == {:error, :not_found}

      # Suspended again: a new since, and a revision above the lift's.
      Process.sleep(2)
      assert {:ok, third} = Suspension.put(inst, "acme", %{"mode" => "reject"})
      assert third.since > since
      assert third.revision > r2 + 1
    end

    test "a put of the mode and reason in force writes nothing and keeps the revision" do
      inst = start_edge().instance
      rows = fn -> Ankusa.Audit.list(inst, action: "tenant.suspend") end

      assert {:ok, first} = Suspension.put(inst, "acme", %{"mode" => "reject", "reason" => "a"})
      before = rows.()

      assert Suspension.put(inst, "acme", %{"mode" => "reject", "reason" => "a"}) == {:ok, first}
      assert rows.() == before

      # Another reason is a write, with a higher revision.
      assert {:ok, second} = Suspension.put(inst, "acme", %{"mode" => "reject"})
      assert second.revision > first.revision
    end

    test "the p: row holds the suspension beside an override's quota, and survives a restart" do
      config = start_edge()
      inst = config.instance

      # Suspended only: a p: row and no r: row.
      assert {:ok, suspension} =
               Suspension.put(inst, "globex", %{"mode" => "reject", "reason" => "non-payment"})

      assert policy_row(config, "globex") == %{"suspension" => Suspension.to_stored(suspension)}
      assert Store.get(inst, :default, Keys.rate_limit("globex")) == :not_found

      # An override joins it in the row, and its delete leaves the suspension.
      override = %{"rate" => 5, "burst" => 5, "quota" => %{"period" => "day", "hooks" => 3}}
      assert {:ok, _} = RateLimiter.put_override(inst, "globex", override)

      assert policy_row(config, "globex") == %{
               "quota" => %{"period" => "day", "hooks" => 3},
               "suspension" => Suspension.to_stored(suspension)
             }

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          restart(config)
        end)

      refute log =~ "globex"
      assert Suspension.get(inst, "globex") == suspension

      assert {%{quota: %{period: :day, hooks: 3}}, :override} =
               RateLimiter.effective(inst, "globex")

      assert status(config, "globex") == 403

      assert RateLimiter.delete_override(inst, "globex") == :ok
      assert policy_row(config, "globex") == %{"suspension" => Suspension.to_stored(suspension)}

      # Lifted: the row goes with the last of its keys; with an override, it
      # keeps the override's.
      assert {:ok, _} = RateLimiter.put_override(inst, "globex", override)
      assert Suspension.delete(inst, "globex") == :ok
      assert policy_row(config, "globex") == %{"quota" => %{"period" => "day", "hooks" => 3}}
      assert RateLimiter.delete_override(inst, "globex") == :ok
      assert policy_row(config, "globex") == :not_found

      restart(config)
      assert Suspension.get(inst, "globex") == nil
      assert status(config, "globex") == 201
    end

    test "a revision after a restart is still above the last one handed out" do
      config = start_edge()
      inst = config.instance

      # A stored revision far ahead of the clock: the next write goes past it.
      ahead = System.os_time(:millisecond) + 3_600_000
      stored = %{"mode" => "reject", "reason" => nil, "since" => 1, "revision" => ahead}

      :ok =
        Store.write(
          inst,
          [{:put, :default, Keys.tenant_policy("acme"), JSON.encode!(%{"suspension" => stored})}],
          sync: true
        )

      restart(config)

      assert %{revision: ^ahead, since: 1} = Suspension.get(inst, "acme")
      assert {:ok, %{revision: next}} = Suspension.put(inst, "globex", %{"mode" => "reject"})
      assert next == ahead + 1
    end

    test "a stored suspension this release cannot read is skipped with a warning" do
      config = test_config()
      put_config(config)
      inst = config.instance
      start_supervised!({Ankusa.Store, instance: inst})
      start_supervised!({Ankusa.Audit, instance: inst})

      :ok =
        Store.write(
          inst,
          [
            {:put, :default, Keys.tenant_policy("acme"),
             JSON.encode!(%{"suspension" => %{"mode" => "pause", "since" => 1, "revision" => 1}})}
          ],
          sync: true
        )

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          {:ok, pid} = RateLimiter.start_link(instance: inst)
          on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
        end)

      assert log =~ ~s(skipping persisted suspension for tenant "acme")
      assert Suspension.get(inst, "acme") == nil
    end

    test "mode and count answer nil and 0 while the table is gone" do
      inst = unique_instance()
      assert Suspension.mode(inst, "acme") == nil
      assert Suspension.get(inst, "acme") == nil
      assert Suspension.count(inst) == 0
    end
  end

  describe "at ingest" do
    test "mode: reject refuses every hook of the tenant with 403, charges nothing, and lifts with one call" do
      config = start_edge()
      inst = config.instance

      assert {:ok, _} =
               Suspension.put(inst, "acme", %{"mode" => "reject", "reason" => "non-payment"})

      for _ <- 1..3 do
        conn = post(config, "acme", "demo")
        assert conn.status == 403
        assert JSON.decode!(conn.resp_body) == %{"error" => "tenant_suspended"}
      end

      # A forged hook is still 401: verification comes first, and learns nothing.
      assert post(config, "acme", "signed", "{}", forged()).status == 401
      # Another tenant is untouched.
      assert status(config, "globex") == 201

      assert Ingest.ingest(inst, %{
               source_id: "demo",
               tenant_id: "acme",
               method: "POST",
               path: "/",
               headers: [],
               body: "{}"
             }) == {:error, :tenant_suspended}

      assert stored_tenants(config) == ["globex"]
      # No rate token and no quota were spent: the burst of two is whole.
      assert %{hooks: 0} = Quota.usage(inst, "acme", @day_quota)

      assert Suspension.delete(inst, "acme") == :ok
      assert status(config, "acme") == 201
      assert status(config, "acme") == 201
      assert status(config, "acme") == 429
      assert %{hooks: 2} = Quota.usage(inst, "acme", @day_quota)
    end

    test "mode: quarantine holds a verified hook and answers 202, refuses a flagged one, and leaves a filtered one filtered" do
      config = start_edge()
      inst = config.instance

      assert {:ok, _} = Suspension.put(inst, "acme", %{"mode" => "quarantine"})

      conn = post(config, "acme", "demo")
      assert conn.status == 202
      assert JSON.decode!(conn.resp_body) == %{"status" => "quarantined", "reason" => "suspended"}
      assert %{hooks: 1} = Hold.held(inst, "acme")
      assert {:ok, [%{tenant_id: "acme", reason: :suspended}]} = Hold.recent(inst, 10)

      body = ~s({"event":"real"})
      signed = standard_webhooks_headers("msg_1", body, @secret)
      assert post(config, "acme", "signed", body, signed).status == 202

      # Flagged: it did not verify, so it is never held.
      flagged = post(config, "acme", "flagging", "{}", forged())
      assert flagged.status == 403
      assert JSON.decode!(flagged.resp_body) == %{"error" => "tenant_suspended"}

      # Forged on a `reject` source: still 401.
      assert post(config, "acme", "signed", "{}", forged()).status == 401

      # No sink selects it: acknowledged, not held.
      assert %{"filtered" => true} = JSON.decode!(post(config, "acme", "picky").resp_body)

      assert %{hooks: 2} = Hold.held(inst, "acme")
      assert stored_tenants(config) == []
      assert %{hooks: 0} = Quota.usage(inst, "acme", @day_quota)
    end

    test "mode: quarantine refuses with 403 a hook its tenant's share cannot hold" do
      config =
        start_edge(
          rate_limits: %{
            default: @open,
            tenants: %{"acme" => %{rate: 1_000, burst: 1_000, hold: %{max_hooks: 1}}}
          }
        )

      inst = config.instance
      assert {:ok, _} = Suspension.put(inst, "acme", %{"mode" => "quarantine"})

      assert status(config, "acme") == 202
      assert status(config, "acme") == 403
      assert %{hooks: 1} = Hold.held(inst, "acme")
    end

    test "a quarantine suspension on a node whose wal is now none refuses" do
      config = start_edge()
      inst = config.instance
      assert {:ok, _} = Suspension.put(inst, "acme", %{"mode" => "quarantine"})

      config = %{config | wal: :none}
      stop_supervised!({Ankusa.Instance, inst})
      start_supervised!({Ankusa.Instance, config})

      assert Suspension.mode(inst, "acme") == :quarantine
      assert status(config, "acme") == 403
    end
  end
end
