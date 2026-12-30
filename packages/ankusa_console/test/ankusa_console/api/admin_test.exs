defmodule AnkusaConsole.Api.AdminTest do
  # Every operation against the real fleet: what each node really answers.
  # Each test makes up its own tenant and removes what it wrote.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.{Admin, Error}
  alias AnkusaConsole.{Config, Credential, UUID}

  defp node!(label), do: Enum.find(Config.get().nodes, &(&1.label == label))

  defp cred(:service), do: Credential.service(token(:service))
  defp cred(name), do: Credential.operator(token(name))

  setup do
    %{a: node!("a"), b: node!("b"), alice: cred(:alice), tenant: fresh("api")}
  end

  describe "the node" do
    test "health, readiness, metrics, config and queue on both nodes", ctx do
      service = cred(:service)

      for node <- [ctx.a, ctx.b] do
        assert {:ok, %{status: 200, body: %{"status" => "ok", "roles" => roles}}} =
                 Admin.get_health(node, service)

        assert length(roles) == 3

        assert {:ok, %{status: 200, body: %{"status" => "ready"}}} =
                 Admin.get_ready(node, service)

        assert {:ok, %{status: 200, body: metrics}} = Admin.get_metrics(node, service)
        assert is_binary(metrics) and metrics =~ "ankusa_"

        assert {:ok, %{body: %{"roles" => _, "rate_limits" => _}}} =
                 Admin.get_config(node, service)

        assert {:ok, %{body: %{"wal" => %{}}}} = Admin.get_wal(node, service)
      end
    end

    test "a 503 readiness report is an answer; a bare 503 is not", %{alice: alice} do
      report = stub_node(fn _conn -> {503, %{status: "unavailable", store: "failing"}} end)
      bare = stub_node(fn _conn -> {503, "no"} end)
      stub = &%{label: "stub", scheme: "http", host: "127.0.0.1", port: &1.port}

      assert {:ok, %{status: 503, body: %{"status" => "unavailable"}}} =
               Admin.get_ready(stub.(report), alice)

      assert {:error, %Error{kind: :unavailable, status: 503}} =
               Admin.get_ready(stub.(bare), alice)
    end
  end

  describe "lists" do
    test "dead letters, the audit trail, rate limits and the pen", %{a: a, alice: alice} = ctx do
      assert {:ok, %{body: %{"entries" => _, "next_cursor" => _}}} =
               Admin.list_dead_letters(a, alice, limit: 5)

      assert {:ok, %{body: %{"entries" => entries}}} = Admin.list_audit(a, alice, limit: 5)
      assert length(entries) <= 5

      assert {:ok, %{body: %{"default" => %{"rate" => _}, "tenants" => _}}} =
               Admin.list_rate_limits(a, alice, limit: 10)

      assert {:ok, %{body: %{"entries" => []}}} =
               Admin.list_quarantined(a, alice, class: "policy", tenant: ctx.tenant)

      assert {:ok, %{body: %{"deleted" => 0}}} =
               Admin.purge_quarantined(a, alice, class: "policy", tenant: ctx.tenant)

      assert {:error, %Error{kind: :invalid, code: "invalid_filter", field: "cursor"}} =
               Admin.list_audit(a, alice, cursor: "x")
    end
  end

  describe "a tenant's limit" do
    test "put, read, reset its quota, delete", %{a: a, alice: alice, tenant: tenant} do
      assert {:ok, %{body: %{"limit" => %{"source" => "default"}, "suspension" => nil}}} =
               Admin.get_tenant_usage(a, alice, tenant)

      assert {:error, %Error{kind: :conflict, code: "no_quota"}} =
               Admin.reset_tenant_quota(a, alice, tenant)

      limit = %{rate: 7, burst: 9, quota: %{period: "manual", hooks: 5}}

      assert {:ok, %{status: 200, body: %{"rate" => 7, "source" => "override"}}} =
               Admin.put_tenant_rate_limit(a, alice, tenant, limit, request_id: "console.t1")

      assert {:ok, %{body: %{"source" => "override", "burst" => 9}}} =
               Admin.get_tenant_rate_limit(a, alice, tenant)

      assert {:ok, %{body: %{"reset" => true}}} = Admin.reset_tenant_quota(a, alice, tenant)

      assert {:ok, %{status: 204, body: nil}} = Admin.delete_tenant_rate_limit(a, alice, tenant)

      assert {:error, %Error{kind: :not_found, code: "rate_limit_not_found"}} =
               Admin.delete_tenant_rate_limit(a, alice, tenant)

      assert {:error, %Error{kind: :invalid, code: "invalid_rate_limit", message: message}} =
               Admin.put_tenant_rate_limit(a, alice, tenant, %{rate: -1, burst: 1})

      assert is_binary(message)
    end

    test "the request id reaches the node's audit trail", %{a: a, alice: alice, tenant: tenant} do
      id = AnkusaConsole.RequestId.generate()

      assert {:ok, _} =
               Admin.put_tenant_rate_limit(a, alice, tenant, %{rate: 3, burst: 3}, request_id: id)

      assert {:ok, _} = Admin.delete_tenant_rate_limit(a, alice, tenant)

      assert {:ok, %{body: %{"entries" => rows}}} =
               Admin.list_audit(a, alice, tenant: tenant, limit: 10)

      assert Enum.any?(rows, &(&1["request_id"] == id and &1["actor"] == "alice"))
    end
  end

  describe "a suspension" do
    test "suspend, read it in usage, resume", %{b: b, alice: alice, tenant: tenant} do
      assert {:ok, %{status: 200, body: %{"mode" => "reject"}}} =
               Admin.suspend_tenant(b, alice, tenant, %{mode: "reject", reason: "test"})

      assert {:ok, %{body: %{"suspension" => %{"mode" => "reject", "reason" => "test"}}}} =
               Admin.get_tenant_usage(b, alice, tenant)

      assert {:ok, %{status: 204}} = Admin.resume_tenant(b, alice, tenant)

      assert {:error, %Error{kind: :not_found, code: "not_suspended"}} =
               Admin.resume_tenant(b, alice, tenant)
    end
  end

  describe "replays" do
    test "create, find again, list, read, cancel", %{a: a, alice: alice, tenant: tenant} do
      id = UUID.v7()
      spec = %{kind: "dlq", tenant: tenant, job_id: id}

      assert {:ok, %{status: 202, body: %{"id" => ^id}}} = Admin.create_replay(a, alice, spec)
      assert {:ok, %{status: 200, body: %{"id" => ^id}}} = Admin.create_replay(a, alice, spec)

      assert {:ok, %{body: %{"replays" => jobs}}} = Admin.list_replays(a, alice, tenant: tenant)
      assert Enum.any?(jobs, &(&1["id"] == id))
      assert {:ok, %{status: 200, body: %{"id" => ^id}}} = Admin.get_replay(a, alice, id)

      # A job over no rows may be done before the cancel arrives.
      case Admin.update_replay(a, alice, id, %{state: "cancelled"}) do
        {:ok, %{body: %{"id" => ^id}}} -> :ok
        {:error, %Error{kind: :conflict, code: "replay_finished"}} -> :ok
      end

      assert {:error, %Error{kind: :not_found, code: "replay_not_found"}} =
               Admin.get_replay(a, alice, UUID.v7())
    end
  end

  describe "sources" do
    test "create, refuse a second, list, read, update, delete", %{a: a, alice: alice, tenant: t} do
      spec = %{verify: %{type: "none"}, sinks: [%{type: "log"}]}

      assert {:ok, %{status: 201, body: %{"name" => "s1", "tenant" => ^t}}} =
               Admin.create_source(a, alice, t, Map.put(spec, :name, "s1"))

      assert {:error, %Error{kind: :conflict, code: "source_exists"}} =
               Admin.create_source(a, alice, t, Map.put(spec, :name, "s1"))

      assert {:ok, %{body: %{"entries" => [%{"name" => "s1"}]}}} = Admin.list_sources(a, alice, t)
      assert {:ok, %{status: 200, body: %{"name" => "s1"}}} = Admin.get_source(a, alice, t, "s1")

      assert {:ok, %{status: 200}} =
               Admin.update_source(a, alice, t, "s1", Map.put(spec, :trust_url_tenant, true))

      assert {:ok, %{status: 204}} =
               Admin.delete_source(a, alice, t, "s1", deliveries: :dead_letter)

      assert {:error, %Error{kind: :not_found, code: "source_not_found"}} =
               Admin.get_source(a, alice, t, "s1")
    end
  end

  describe "tokens" do
    test "a wrong token, a tenant-limited one, a read-only one", %{a: a, tenant: tenant} do
      assert {:error, %Error{kind: :unauthorized} = wrong} =
               Admin.get_config(a, Credential.operator("not-a-token"))

      assert Error.message(wrong) == "The fleet did not accept this token."

      scope = "tenant:" <> tenant

      assert {:error, %Error{kind: :forbidden, scope: ^scope}} =
               Admin.get_tenant_rate_limit(a, cred(:acme_only), tenant)

      assert {:error, %Error{kind: :forbidden, scope: "rate_limits:write"} = bob} =
               Admin.put_tenant_rate_limit(a, cred(:bob), tenant, %{rate: 1, burst: 1})

      assert Error.message(bob) == "This token lacks rate_limits:write."
    end
  end

  describe "refused without a request" do
    test "a bad tenant, source name or replay id", %{alice: alice} do
      parent = self()

      stub =
        stub_node(fn _conn ->
          send(parent, :asked)
          {200, %{}}
        end)

      node = %{label: "stub", scheme: "http", host: "127.0.0.1", port: stub.port}

      assert {:error, %Error{kind: :invalid, code: "invalid_tenant", status: nil}} =
               Admin.get_tenant_usage(node, alice, "no/such")

      assert {:error, %Error{kind: :invalid, code: "invalid_tenant"}} =
               Admin.get_source(node, alice, "", "s1")

      assert {:error, %Error{kind: :invalid, code: "invalid_source", message: message}} =
               Admin.delete_source(node, alice, "acme", "a b")

      assert message == ~s(name "a b" must match [A-Za-z0-9_-]{1,64})

      assert {:error, %Error{kind: :invalid, code: "invalid_request"}} =
               Admin.update_replay(node, alice, "0190C1E2-3F4A-7B5C-8D6E-7F8091A2B3C4", %{})

      refute_received :asked
    end
  end

  test "operations/0 names every operation function, and only those" do
    names = for {name, _method, _path} <- Admin.operations(), do: name
    assert length(names) == 26

    exported =
      for {name, _arity} <- Admin.__info__(:functions), name != :operations, uniq: true, do: name

    assert Enum.sort(names) == Enum.sort(exported)
  end
end
