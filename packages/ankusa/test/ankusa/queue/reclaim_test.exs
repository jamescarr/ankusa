defmodule Ankusa.Queue.ReclaimTest do
  use ExUnit.Case, async: false

  alias Ankusa.{Config, Store}
  alias Ankusa.Queue.Reclaim
  alias Ankusa.Store.Keys

  setup do
    inst = :"rc#{System.unique_integer([:positive])}"
    dir = Ankusa.TestHelpers.unique_data_dir(inst)
    on_exit(fn -> File.rm_rf(dir) end)

    Ankusa.put_config(Config.new(instance: inst, data_dir: dir, roles: [:storage]))
    start_supervised!({Store, instance: inst})

    %{inst: inst}
  end

  test "a reclaim deletes the markers it was given, and sweep deletes the rest", %{inst: inst} do
    mine = Keys.cleared(1, 0, 0)
    other_clearers = Keys.cleared(1, 0, 1)

    :ok =
      Store.write(
        inst,
        [
          {:put, :hooks, Keys.hook(1), "hook"},
          {:put, :index, mine, ""},
          {:put, :index, other_clearers, ""}
        ],
        sync: true
      )

    # No obligation is left for hook 1, so it goes; only the marker this call
    # was handed goes with it.
    assert :ok = Reclaim.run(inst, [{1, mine}])

    assert :not_found = Store.get(inst, :hooks, Keys.hook(1))
    assert :not_found = Store.get(inst, :index, mine)
    assert {:ok, ""} = Store.get(inst, :index, other_clearers)

    # A marker whose clearer never ran its own reclaim is found by the sweep.
    assert :ok = Reclaim.sweep(inst)
    assert :not_found = Store.get(inst, :index, other_clearers)
  end
end
