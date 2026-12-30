defmodule AnkusaConsole.Fleet.ConvergenceTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.{Convergence, Node}
  alias AnkusaConsole.Fleet.Targets.Group

  defp group(ids),
    do: %Group{
      nodes: for(id <- ids, do: %Node{id: id, label: id, scheme: "http", host: "h", port: 1})
    }

  @limit %{"rate" => 50, "burst" => 100}

  test "every group answering the same value is in sync" do
    assert %Convergence{
             status: :in_sync,
             values: [%{value: @limit, nodes: ["a", "b"]}],
             unanswered: []
           } =
             Convergence.compare([{"b", {:ok, @limit}}, {"a", {:ok, @limit}}])
  end

  test "two values are drifted, naming the nodes of each" do
    other = %{@limit | "rate" => 500}

    assert %Convergence{
             status: :drifted,
             values: [%{value: @limit, nodes: ["a", "c"]}, %{value: ^other, nodes: ["b"]}]
           } =
             Convergence.compare([
               {group(["a"]), {:ok, @limit}},
               {group(["b"]), {:ok, other}},
               {group(["c"]), {:ok, @limit}}
             ])
  end

  test "a difference is drifted even when a group did not answer" do
    assert %Convergence{status: :drifted, unanswered: ["c"]} =
             Convergence.compare([
               {"a", {:ok, 1}},
               {"b", {:ok, 2}},
               {"c", {:error, Error.unreachable("c", :timeout)}}
             ])
  end

  test "a group that did not answer, the rest agreeing, is unknown; so is no answer at all" do
    assert %Convergence{status: :unknown, values: [%{nodes: ["a"]}], unanswered: ["b"]} =
             Convergence.compare([{"a", {:ok, @limit}}, {"b", {:error, :timeout}}])

    assert %Convergence{status: :unknown, values: [], unanswered: ["a"]} =
             Convergence.compare([{"a", {:error, :timeout}}])

    assert %Convergence{status: :unknown, values: [], unanswered: []} = Convergence.compare([])
  end

  test "one group of several nodes is shared; one group of one node is in sync" do
    assert %Convergence{status: :shared, values: [%{nodes: ["a", "b"]}]} =
             Convergence.compare([{group(["b", "a"]), {:ok, @limit}}])

    assert %Convergence{status: :in_sync} = Convergence.compare([{group(["a"]), {:ok, @limit}}])
    assert %Convergence{status: :shared} = Convergence.compare([{["a", "b"], {:ok, @limit}}])
  end

  test "values are compared after normalizing, which drops what is each node's own" do
    a = %{"path" => "/x", "revision" => 3}
    b = %{"path" => "/x", "revision" => 9}

    assert %Convergence{status: :drifted} =
             Convergence.compare([{"a", {:ok, a}}, {"b", {:ok, b}}])

    assert %Convergence{status: :in_sync, values: [%{value: %{"path" => "/x"}}]} =
             Convergence.compare([{"a", {:ok, a}}, {"b", {:ok, b}}], &Map.delete(&1, "revision"))
  end
end
