defmodule Ankusa.Redis.Predecessors do
  @moduledoc false
  # A store supervisor that is killed (`exit(pid, :kill)`, or its own parent
  # giving up on it) stops none of its children itself: each one exits when the
  # supervisor's exit signal reaches it, while the parent is already starting
  # the next supervisor. That one's named children (`Redix`, `Redix.PubSub`, the
  # state process) then find their `Ankusa.Registry` names still held, the
  # start fails with `:already_started`, and every failed attempt spends one of
  # the parent's restarts — three in a row and the parent gives up too, which
  # during a Redis outage turns a resume from the mirror into a first boot that
  # cannot connect. Waiting for the previous holders to exit first closes that
  # window.

  @exit_timeout_ms 5_000

  @doc """
  Wait until no process holds any of `keys` for `instance`: at most 5 s in all.
  Past that the caller's start fails on the name, as it would have without the
  wait.
  """
  @spec await_exit(atom(), [term()]) :: :ok
  def await_exit(instance, keys) do
    deadline = System.monotonic_time(:millisecond) + @exit_timeout_ms

    for key <- keys, pid <- List.wrap(Ankusa.whereis(instance, key)) do
      ref = Process.monitor(pid)
      left = max(deadline - System.monotonic_time(:millisecond), 0)

      receive do
        {:DOWN, ^ref, :process, _pid, _reason} -> :ok
      after
        left -> Process.demonitor(ref, [:flush])
      end
    end

    :ok
  end
end
