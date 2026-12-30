defmodule AnkusaConsole.Tenants.SuspensionTest do
  # A tenant's suspension and quota reset: the form checked before anything is
  # sent, and the writes against the test fleet. Every tenant is made up
  # (`fresh/1`), and its suspension and override are deleted again.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Tenants.Suspension

  describe "validate/1" do
    test "a mode and an optional reason; a blank reason is none" do
      assert Suspension.validate(%{"mode" => "reject", "reason" => "  "}) ==
               {:ok, %{mode: "reject", reason: nil}}

      assert Suspension.validate(%{"mode" => "quarantine"}) ==
               {:ok, %{mode: "quarantine", reason: nil}}

      assert Suspension.validate(%{"mode" => "reject", "reason" => " non-payment "}) ==
               {:ok, %{mode: "reject", reason: " non-payment "}}
    end

    test "a reason is at most 256 bytes, counted as bytes; the mode is one of two" do
      assert {:ok, _} =
               Suspension.validate(%{"mode" => "reject", "reason" => String.duplicate("a", 256)})

      # 129 two-byte characters: 258 bytes.
      assert Suspension.validate(%{"mode" => "reject", "reason" => String.duplicate("é", 129)}) ==
               {:error, %{"reason" => "At most 256 bytes; this is 258."}}

      assert Suspension.validate(%{"mode" => "pause", "reason" => ""}) ==
               {:error, %{"mode" => "Choose reject or quarantine."}}
    end
  end

  describe "against the fleet" do
    setup do
      eventually(
        fn ->
          Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
            Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
        end,
        30_000
      )

      tenant = fresh("suspend")

      on_exit(fn ->
        for node <- [:a, :b] do
          admin(node, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
          admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit")
        end
      end)

      %{alice: Credential.operator(token(:alice)), tenant: tenant}
    end

    defp usage(node, tenant), do: admin(node, :alice, :get, "/v1/tenants/#{tenant}/usage").body

    defp hooks(tenant),
      do: for(node <- [:a, :b], do: post_hook(node, tenant, "orders", %{n: 1}).status)

    test "suspend refuses the tenant's hooks on both nodes; resume takes them again; a second resume changes nothing",
         %{alice: alice, tenant: tenant} do
      suspend = Suspension.suspend(alice, tenant, "reject", "non-payment")
      assert suspend.status == :applied
      assert Enum.map(suspend.outcomes, & &1.node_id) == ["a", "b"]

      for node <- [:a, :b] do
        assert %{"mode" => "reject", "reason" => "non-payment"} =
                 usage(node, tenant)["suspension"]
      end

      assert hooks(tenant) == [403, 403]

      assert Suspension.resume(alice, tenant).status == :applied
      assert Enum.map([:a, :b], &usage(&1, tenant)["suspension"]) == [nil, nil]
      assert hooks(tenant) == [201, 201]

      again = Suspension.resume(alice, tenant)
      assert again.status == :applied
      assert Enum.map(again.outcomes, & &1.result) == [:unchanged, :unchanged]
    end

    test "a token without tenants:write writes nothing; a mode a node refuses keeps its sentence",
         %{alice: alice, tenant: tenant} do
      bob = Suspension.suspend(Credential.operator(token(:bob)), tenant, "reject", nil)
      assert bob.status == :failed

      for %{error: %Error{} = error} <- bob.outcomes do
        assert Error.message(error) == "This token lacks tenants:write."
      end

      assert Enum.map([:a, :b], &usage(&1, tenant)["suspension"]) == [nil, nil]

      refused = Suspension.suspend(alice, tenant, "pause", nil)
      assert refused.status == :failed

      for %{error: error} <- refused.outcomes do
        assert error.code == "invalid_suspension"
        assert Error.message(error) =~ "mode must be one of reject, quarantine"
      end
    end

    test "a reset without a quota does not apply; with one, each node answers what its count was",
         %{alice: alice, tenant: tenant} do
      none = Suspension.reset_quota(alice, tenant)
      assert none.status == :applied
      assert Enum.map(none.outcomes, & &1.result) == [:skipped, :skipped]

      assert Enum.map(none.outcomes, &Error.message(&1.error)) == [
               "No quota applies to this tenant on a; there is nothing to reset.",
               "No quota applies to this tenant on b; there is nothing to reset."
             ]

      assert Suspension.previous(none) == []

      quota = %{rate: 50, burst: 100, quota: %{period: "manual", hooks: 100}}

      for node <- [:a, :b] do
        assert admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit", json: quota).status ==
                 200
      end

      for _ <- 1..3, do: assert(post_hook(:a, tenant, "orders", %{n: 1}).status == 201)

      reset = Suspension.reset_quota(alice, tenant)
      assert reset.status == :applied

      assert [{"a", %{hooks: 3, bytes: bytes}}, {"b", %{hooks: 0, bytes: 0}}] =
               Suspension.previous(reset)

      assert bytes > 0
      assert usage(:a, tenant)["quota"]["hooks"]["used"] == 0
    end

    test "resume fails a 404 that is not not_suspended", %{alice: alice, tenant: tenant} do
      %{port: port} = stub_node(fn _conn -> {404, %{"error" => "not_found"}} end)
      stub = %Node{id: "s1", label: "s1", scheme: "http", host: "127.0.0.1", port: port}

      result = Suspension.resume(alice, tenant, targets: [%Group{nodes: [stub]}], statuses: %{})

      assert [%{node_id: "s1", result: :failed, error: %Error{code: "not_found"}}] =
               result.outcomes
    end
  end
end
