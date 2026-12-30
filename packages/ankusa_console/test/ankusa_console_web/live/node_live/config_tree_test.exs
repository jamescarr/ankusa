defmodule AnkusaConsoleWeb.NodeLive.ConfigTreeTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.ConfigFixture
  alias AnkusaConsoleWeb.NodeLive.ConfigTree

  defp paths(entries) do
    Enum.flat_map(entries, fn
      %{kind: :leaf, path: path} -> [path]
      %{children: children} -> paths(children)
    end)
  end

  test "an object's keys are sorted, a list's items are indexed, and a value is shown as JSON" do
    config = %{
      "b" => %{"z" => 1, "a" => "x"},
      "a" => [%{"id" => "svc", "sha256" => "[REDACTED]"}],
      "c" => %{},
      "d" => nil
    }

    tree = ConfigTree.build(config, nil)

    assert paths(tree.entries) == ["a[0].id", "a[0].sha256", "b.a", "b.z", "c", "d"]
    assert tree.leaves == 6
    assert tree.matched == 6
    refute tree.truncated

    [list, object, empty, null] = tree.entries
    assert %{kind: :list, key: "a", size: 1, id: "0"} = list

    assert [%{kind: :object, key: "[0]", path: "a[0]", id: "0-0", children: [id, sha]}] =
             list.children

    assert id.value == ~s("svc")
    assert sha.value == ~s("[REDACTED]")
    assert %{kind: :object, size: 2, id: "1"} = object
    assert %{kind: :leaf, value: "{}"} = empty
    assert %{kind: :leaf, value: "null"} = null
  end

  test "typing overrides finds rate_limits.overrides in a node's config, and nothing else" do
    tree = ConfigTree.build(ConfigFixture.body(), "overrides")

    assert paths(tree.entries) == ["rate_limits.overrides"]
    assert tree.matched == 1
    assert tree.leaves > 300

    # The kept branch keeps its place in the whole tree.
    [%{key: "rate_limits", id: id}] = tree.entries
    full = ConfigTree.build(ConfigFixture.body(), "")
    assert Enum.find(full.entries, &(&1.key == "rate_limits")).id == id
  end

  test "a filter matches a value too, ignoring case and the spaces around it" do
    config = %{"data_dir" => "/var/lib/ankusa", "port" => 4000, "admin" => %{"mode" => "token"}}

    assert paths(ConfigTree.build(config, "  VAR/LIB ").entries) == ["data_dir"]
    assert paths(ConfigTree.build(config, "4000").entries) == ["port"]
    assert paths(ConfigTree.build(config, "admin").entries) == ["admin.mode"]

    assert ConfigTree.build(config, "nothing like it") == %{
             entries: [],
             leaves: 3,
             matched: 0,
             truncated: false
           }
  end

  test "at most the limit of entries, depth first, and it says some were left out" do
    config = Map.new(1..10, &{"k#{String.pad_leading("#{&1}", 2, "0")}", &1})

    assert %{entries: entries, truncated: true, matched: 10} = ConfigTree.build(config, nil, 4)
    assert paths(entries) == ["k01", "k02", "k03", "k04"]

    nested = %{"a" => %{"b" => 1, "c" => 2}, "d" => 3}

    assert %{entries: [%{children: [%{path: "a.b"}]}], truncated: true} =
             ConfigTree.build(nested, nil, 2)

    assert %{truncated: false} = ConfigTree.build(nested, nil, 4)
  end
end
