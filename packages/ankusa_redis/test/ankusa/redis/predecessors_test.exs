defmodule Ankusa.Redis.PredecessorsTest do
  use ExUnit.Case, async: true

  alias Ankusa.Redis.Predecessors

  test "waits until the old holder of a name exits, after which the name can be registered" do
    instance = :"predecessors_#{System.unique_integer([:positive])}"
    holder = hold(instance, :conn)

    waiter = Task.async(fn -> Predecessors.await_exit(instance, [:unheld, :conn]) end)
    refute Task.yield(waiter, 200)

    Process.exit(holder, :kill)
    assert Task.await(waiter) == :ok
    assert {:ok, _pid} = Agent.start_link(fn -> nil end, name: Ankusa.via(instance, :conn))
  end

  defp hold(instance, key) do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, _owner} = Registry.register(Ankusa.Registry, {instance, key}, nil)
        send(parent, {:holding, self()})
        Process.sleep(:infinity)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)
    assert_receive {:holding, ^pid}
    pid
  end
end
