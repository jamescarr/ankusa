defmodule Ankusa.Test.BatcherAdmission do
  @moduledoc """
  What a test of a batching sink can know about the batcher's admission order.

  A batcher admits an entry when it handles the entry's `{:enqueue, _}` call, so
  the order the callers' messages reach it is the order a batch must keep. A test
  that starts its callers one after another and sleeps a few milliseconds between
  them is assuming that order, and on a loaded runner the assumption fails: a
  process that was started first is not always scheduled first, and the first
  caller of all has to wait for the batcher to start. This module observes the
  order instead of assuming it.

    * `await_queued/2` waits until a batcher holds a given number of entries. It
      counts only while nothing flushes (a request in flight for the entries'
      ordered group, or a linger that is longer than the test), so it can tell
      "this entry is admitted" from "this entry is on its way".
    * `admission_order/2` runs callers all at once and reports the order the
      batcher admitted them in, by tracing the batcher's receives. Use it where
      entries do flush while the test admits them, as against an emulator that a
      test cannot hold a request in.
  """

  import ExUnit.Assertions

  alias Ankusa.Sink.Batcher

  @doc """
  Waits until `instance`'s batchers hold `queued` entries in all.

  An entry is admitted when its call is handled, so once a caller has been
  awaited here the next caller's entry is admitted behind it.
  """
  @spec await_queued(atom(), non_neg_integer(), pos_integer()) :: :ok
  def await_queued(instance, queued, timeout_ms \\ 5_000) do
    poll_queued(instance, queued, System.monotonic_time(:millisecond) + timeout_ms)
  end

  defp poll_queued(instance, queued, deadline) do
    case Batcher.stats(instance).queued do
      ^queued ->
        :ok

      other ->
        if System.monotonic_time(:millisecond) > deadline do
          flunk("the batchers hold #{other} entries, waited for #{queued}")
        else
          Process.sleep(1)
          poll_queued(instance, queued, deadline)
        end
    end
  end

  @doc """
  The one running batcher of `instance`. Deliver once before calling this: a
  batcher starts on its first delivery.
  """
  @spec batcher!(atom()) :: pid()
  def batcher!(instance) do
    pids =
      Registry.select(Ankusa.Registry, [
        {{{instance, {:sink_batcher, :_, :_}}, :"$1", :_}, [], [:"$1"]}
      ])

    case Enum.filter(pids, &Process.alive?/1) do
      [pid] ->
        pid

      other ->
        flunk("expected one running batcher for #{inspect(instance)}, found #{inspect(other)}")
    end
  end

  @doc """
  Runs every `{id, fun}` of `calls` at once, each in its own process, and returns
  `{results, admitted}`: what each call returned, by id, and the ids in the order
  `batcher` admitted them.

  The calls must reach `batcher` (a call that does not leaves its id out of
  `admitted`, which a test compares with the ids it started). `batcher` must be
  running already (`batcher!/1`) and stay up for the run.
  """
  @spec admission_order(pid(), [{term(), (-> term())}]) :: {%{term() => term()}, [term()]}
  def admission_order(batcher, calls) do
    1 = :erlang.trace(batcher, true, [:receive, {:tracer, self()}])

    try do
      tasks = for {id, fun} <- calls, do: {id, Task.async(fun)}
      results = Map.new(tasks, fn {id, task} -> {id, Task.await(task, 30_000)} end)

      # Every receive the batcher made is in this mailbox before the next line.
      ref = :erlang.trace_delivered(batcher)

      receive do
        {:trace_delivered, ^batcher, ^ref} -> :ok
      after
        5_000 -> flunk("the batcher's trace was not delivered")
      end

      ids = Map.new(tasks, fn {id, task} -> {task.pid, id} end)
      {results, admitted(batcher, ids)}
    after
      :erlang.trace(batcher, false, [:receive])
    end
  end

  defp admitted(batcher, ids) do
    receive do
      {:trace, ^batcher, :receive, {:"$gen_call", {from, _tag}, {:enqueue, _entry}}} ->
        [Map.fetch!(ids, from) | admitted(batcher, ids)]

      {:trace, ^batcher, :receive, _other} ->
        admitted(batcher, ids)
    after
      0 -> []
    end
  end
end
