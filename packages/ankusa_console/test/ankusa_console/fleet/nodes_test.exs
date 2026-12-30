defmodule AnkusaConsole.Fleet.NodesTest do
  # The running application's fleet: the two nodes of config/test.exs, read
  # without calling a process.
  use ExUnit.Case, async: true

  alias AnkusaConsole.{Api, Fleet}
  alias AnkusaConsole.Fleet.Node

  test "the running app lists the fleet's two nodes, by label, with their ports" do
    assert [
             %Node{
               id: "a",
               label: "a",
               scheme: "http",
               host: "127.0.0.1",
               port: 4102,
               routes_port: 4103
             },
             %Node{
               id: "b",
               label: "b",
               scheme: "http",
               host: "127.0.0.1",
               port: 4112,
               routes_port: 4113
             }
           ] = Fleet.nodes()
  end

  test "a node by its id, nil for an id the fleet does not have" do
    assert %Node{port: 4112} = Fleet.node("b")
    assert Fleet.node("nope") == nil
  end

  test "a node is what a request takes" do
    assert Api.node_id(Fleet.node("a")) == "a"
  end

  test "subscribe/0 is the fleet topic" do
    :ok = Fleet.subscribe()
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :nodes})
    assert_receive {:fleet, :nodes}
  end
end
