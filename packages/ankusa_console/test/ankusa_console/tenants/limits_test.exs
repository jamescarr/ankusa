defmodule AnkusaConsole.Tenants.LimitsTest do
  # A tenant's override: the editor's form checked before anything is sent,
  # and the writes against the test fleet. Every tenant is made up
  # (`fresh/1`), and its overrides are deleted again.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group
  alias AnkusaConsole.Tenants.Limits

  defp form(fields) do
    Enum.reduce(fields, Limits.params(nil), fn
      {key, %{} = section}, acc -> Map.update!(acc, key, &Map.merge(&1, section))
      {key, value}, acc -> Map.put(acc, key, value)
    end)
  end

  defp errors(fields) do
    {:error, errors} = fields |> form() |> Limits.validate()
    errors
  end

  describe "validate/1" do
    test "the form's strings become the limit a node takes; blank is absent" do
      params =
        form(%{
          "rate" => "120",
          "burst" => " 240 ",
          "max_body_bytes" => "1048576",
          "quota" => %{"period" => "month", "hooks" => "100000"}
        })

      assert Limits.validate(params) ==
               {:ok,
                %{
                  "rate" => 120,
                  "burst" => 240,
                  "max_body_bytes" => 1_048_576,
                  "quota" => %{"period" => "month", "hooks" => 100_000}
                }}
    end

    test "a rate may be a fraction; a whole number written as a decimal is that integer" do
      assert {:ok, %{"rate" => 0.5, "burst" => 10}} =
               Limits.validate(form(%{"rate" => "0.5", "burst" => "10.0"}))
    end

    test "each rule says what is wrong at the field's path" do
      assert errors(%{}) == %{"rate" => "Required.", "burst" => "Required."}

      assert errors(%{"rate" => "0", "burst" => "1.5"}) == %{
               "rate" => "Must be a number greater than 0.",
               "burst" => "Must be a whole number of at least 1."
             }

      assert errors(%{"rate" => "ten", "burst" => "1"}) == %{
               "rate" => "Must be a number greater than 0."
             }

      base = %{"rate" => "1", "burst" => "1"}

      assert errors(Map.put(base, "burst_bytes", "10")) == %{
               "burst_bytes" => "Needs bytes per second."
             }

      assert errors(Map.put(base, "quota", %{"hooks" => "5"})) == %{
               "quota.period" => "Choose a period, or clear the quota's other fields."
             }

      assert errors(Map.put(base, "quota", %{"period" => "month"})) == %{
               "quota.hooks" => "A quota needs at least one of hooks and bytes."
             }

      assert errors(Map.put(base, "quota", %{"period" => "week", "hooks" => "1"})) == %{
               "quota.period" => "Must be one of day, month, manual."
             }

      assert errors(
               Map.put(base, "quota", %{
                 "period" => "day",
                 "bytes" => "1",
                 "warn_percent" => "100",
                 "on_exceed" => "drop"
               })
             ) == %{
               "quota.warn_percent" => "Must be a whole number from 1 to 99.",
               "quota.on_exceed" => "Must be one of reject, quarantine."
             }

      assert errors(Map.put(base, "hold", %{"days" => "366", "rate" => "-1"})) == %{
               "hold.days" => "Must be a whole number from 1 to 365.",
               "hold.rate" => "Must be a number greater than 0."
             }
    end

    test "reject past the quota is the default: alone it is no quota, and it is left out" do
      base = %{"rate" => "1", "burst" => "1"}

      assert Limits.validate(form(Map.put(base, "quota", %{"on_exceed" => "reject"}))) ==
               {:ok, %{"rate" => 1, "burst" => 1}}

      assert Limits.validate(
               form(
                 Map.put(base, "quota", %{
                   "period" => "day",
                   "hooks" => "3",
                   "on_exceed" => "reject"
                 })
               )
             ) ==
               {:ok, %{"rate" => 1, "burst" => 1, "quota" => %{"period" => "day", "hooks" => 3}}}

      assert {:error, %{"quota.period" => _}} =
               Limits.validate(form(Map.put(base, "quota", %{"on_exceed" => "quarantine"})))
    end

    test "a node's limit as the form shows it validates back to itself" do
      limit = %{
        "rate" => 0.5,
        "burst" => 3,
        "bytes_per_second" => 1000,
        "burst_bytes" => 2000,
        "max_body_bytes" => 10,
        "max_queue" => 2,
        "max_queue_bytes" => 3,
        "quota" => %{
          "period" => "manual",
          "bytes" => 5,
          "on_exceed" => "quarantine",
          "warn_percent" => 50
        },
        "hold" => %{"max_hooks" => 1, "max_bytes" => 2, "days" => 3, "rate" => 1.5, "burst" => 4}
      }

      assert Limits.validate(Limits.params(limit)) == {:ok, limit}

      assert Limits.definition(Map.merge(limit, %{"tenant" => "t", "source" => "override"})) ==
               limit
    end
  end

  test "definition/1 leaves out what reads the same as its absence, and an unlimited tenant has none" do
    entry = %{
      "tenant" => "t",
      "rate" => 1,
      "burst" => 1,
      "source" => "override",
      "quota" => %{"period" => "day", "hooks" => 1, "on_exceed" => "reject"},
      "hold" => %{}
    }

    assert Limits.definition(entry) == %{
             "rate" => 1,
             "burst" => 1,
             "quota" => %{"period" => "day", "hooks" => 1}
           }

    assert Limits.definition(%{"rate" => nil, "burst" => nil, "source" => "none"}) == nil
    assert Limits.params(nil)["quota"]["period"] == ""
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

      tenant = fresh("limits")
      path = "/v1/tenants/#{tenant}/rate-limit"
      on_exit(fn -> for node <- [:a, :b], do: admin(node, :alice, :delete, path) end)

      %{alice: Credential.operator(token(:alice)), tenant: tenant, path: path}
    end

    defp limit_on(node, path), do: admin(node, :alice, :get, path).body

    test "put writes the override on both nodes; delete hands them back; a second delete changes nothing",
         %{alice: alice, tenant: tenant, path: path} do
      put = Limits.put(alice, tenant, %{"rate" => 120, "burst" => 240})
      assert put.status == :applied
      assert Enum.map(put.outcomes, & &1.node_id) == ["a", "b"]

      for node <- [:a, :b] do
        assert %{"rate" => 120, "burst" => 240, "source" => "override"} = limit_on(node, path)
      end

      assert Limits.delete(alice, tenant).status == :applied
      assert Enum.map([:a, :b], &limit_on(&1, path)["source"]) == ["default", "default"]

      again = Limits.delete(alice, tenant)
      assert Enum.map(again.outcomes, & &1.result) == [:unchanged, :unchanged]
    end

    test "a token without rate_limits:write writes nothing; a node's refusal keeps its sentence",
         %{alice: alice, tenant: tenant, path: path} do
      bob = Limits.put(Credential.operator(token(:bob)), tenant, %{"rate" => 120, "burst" => 240})
      assert bob.status == :failed

      for %{result: :failed, error: %Error{} = error} <- bob.outcomes do
        assert {error.kind, error.scope} == {:forbidden, "rate_limits:write"}
        assert Error.message(error) == "This token lacks rate_limits:write."
      end

      assert Enum.map([:a, :b], &limit_on(&1, path)["source"]) == ["default", "default"]

      refused =
        Limits.put(alice, tenant, %{"rate" => 1, "burst" => 1, "max_body_bytes" => 9_000_000})

      assert refused.status == :failed

      for %{error: error} <- refused.outcomes do
        assert error.code == "invalid_rate_limit"
        assert Error.message(error) =~ "max_body_bytes"
      end
    end

    test "apply_from writes node a's override to node b, or removes b's when a has none",
         %{alice: alice, tenant: tenant, path: path} do
      assert admin(:a, :alice, :put, path, json: %{rate: 7, burst: 9}).status == 200

      assert {:ok, result} = Limits.apply_from(alice, tenant, "a")
      assert result.status == :applied
      assert Enum.map(result.outcomes, & &1.node_id) == ["b"]
      assert %{"rate" => 7, "burst" => 9, "source" => "override"} = limit_on(:b, path)

      assert admin(:a, :alice, :delete, path).status == 204

      assert {:ok, %{status: :applied, outcomes: [%{node_id: "b", result: :applied}]}} =
               Limits.apply_from(alice, tenant, "a")

      assert limit_on(:b, path)["source"] == "default"
    end

    test "apply_from from a node that is not an edge target, or whose limit cannot be read",
         %{alice: alice, tenant: tenant} do
      assert {:error, %Error{kind: :not_found, message: "zz is not an edge node of this fleet."}} =
               Limits.apply_from(alice, tenant, "zz")

      %{port: down} = stub_node(fn _conn -> {503, %{"error" => "store_unavailable"}} end)
      %{port: other} = stub_node(fn _conn -> {200, %{}} end)

      stub = fn id, port ->
        %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
      end

      assert {:error, %Error{kind: :unavailable, code: "store_unavailable", node_id: "s1"}} =
               Limits.apply_from(alice, tenant, "s1",
                 targets: [
                   %Group{nodes: [stub.("s1", down)]},
                   %Group{nodes: [stub.("s2", other)]}
                 ],
                 statuses: %{}
               )
    end
  end
end
