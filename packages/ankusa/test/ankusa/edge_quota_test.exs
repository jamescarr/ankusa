defmodule Ankusa.Edge.QuotaTest do
  @moduledoc """
  The quota counter (`Ankusa.Edge.Quota`, ADR 0007 §2–§3) against a real store:
  UTC windows, exact counts under concurrency, refunds, the checkpoint and the
  boot load, the sweep of ended windows, a reset and an erase's forget.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.{Audit, Store}
  alias Ankusa.Edge.Quota
  alias Ankusa.Store.Keys

  @day_ms 86_400_000
  @quota %{period: :day, hooks: 3}

  defp unix(datetime), do: DateTime.to_unix(datetime, :millisecond)

  defp start_store!(inst) do
    start_supervised!({Store, instance: inst})
    start_supervised!({Audit, instance: inst})
  end

  defp restart_quota!(inst) do
    :ok = stop_supervised({Quota, inst})
    start_supervised!({Quota, instance: inst})
  end

  defp stored(inst, tenant) do
    case Store.get(inst, :default, Keys.quota_usage(tenant)) do
      {:ok, value} ->
        {:ok, row} = Quota.decode_row(value)
        row

      :not_found ->
        nil
    end
  end

  defp eventually(fun, deadline \\ System.monotonic_time(:millisecond) + 5_000) do
    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("the condition was still false after the deadline")

      true ->
        Process.sleep(20)
        eventually(fun, deadline)
    end
  end

  # A window's bound as an event carries it: to the second.
  defp iso(ms),
    do:
      ms
      |> DateTime.from_unix!(:millisecond)
      |> DateTime.truncate(:second)
      |> DateTime.to_iso8601()

  defp audit_rows(inst, action) do
    {:ok, entries} = Audit.page(inst, 0, 10_000)
    for {_seq, {:ok, row}} <- entries, row.action == action, do: row
  end

  test "windows are UTC days and months, and a manual one has no bounds" do
    last = unix(~U[2026-12-31 23:59:59.999Z])

    assert %{id: {:day, day}, started_at: started, resets_at: resets} = Quota.window(:day, last)
    assert started == unix(~U[2026-12-31 00:00:00Z])
    assert resets == last + 1
    assert Quota.window(:day, last + 1).id == {:day, day + 1}

    assert Quota.window(:month, last) == %{
             id: {:month, 2026 * 12 + 11},
             started_at: unix(~U[2026-12-01 00:00:00Z]),
             resets_at: last + 1
           }

    assert Quota.window(:month, last + 1) == %{
             id: {:month, 2027 * 12},
             started_at: last + 1,
             resets_at: unix(~U[2027-02-01 00:00:00Z])
           }

    assert Quota.window(:month, unix(~U[2028-02-29 12:00:00Z])).resets_at ==
             unix(~U[2028-03-01 00:00:00Z])

    assert Quota.window(:manual, last) == %{id: :manual, started_at: nil, resets_at: nil}
  end

  describe "with the counter running" do
    setup do
      config = test_config()
      put_config(config)
      start_store!(config.instance)
      start_supervised!({Quota, instance: config.instance})
      %{inst: config.instance}
    end

    test "a quota admits up to its cap and refuses the rest until the window ends", %{inst: inst} do
      results = for _ <- 1..5, do: Quota.charge(inst, "acme", @quota, 10)
      now = System.system_time(:millisecond)

      assert [{:ok, _}, {:ok, _}, {:ok, _}, {:exceeded, first}, {:exceeded, second}] = results

      # The window's end plus the tenant's own spread, the same for every refusal.
      to_end = Quota.window(:day, now).resets_at - now
      spread = :erlang.phash2("acme", 900) * 1000

      for ms <- [first, second] do
        assert ms <= 87_300_000
        assert_in_delta ms, to_end + spread, 1_000
      end

      assert %{hooks: 3, bytes: 30, period: :day} = Quota.usage(inst, "acme", @quota)

      # Another tenant has a count of its own; the third hook (80 % of 3 is 2.4)
      # warned acme, and one refusal made one exceeded tenant.
      assert {:ok, _} = Quota.charge(inst, "globex", @quota, 10)
      assert Quota.states(inst) == %{warning: 1, exceeded: 1, rows: 2}
    end

    test "a bytes cap counts body bytes, and a manual quota asks for an hour", %{inst: inst} do
      bytes = %{period: :month, bytes: 10}
      assert {:ok, _} = Quota.charge(inst, "acme", bytes, 6)
      assert {:exceeded, _} = Quota.charge(inst, "acme", bytes, 6)
      assert {:ok, _} = Quota.charge(inst, "acme", bytes, 4)
      assert %{hooks: 2, bytes: 10, resets_at: resets} = Quota.usage(inst, "acme", bytes)
      assert is_integer(resets)

      manual = %{period: :manual, hooks: 1}
      assert {:ok, _} = Quota.charge(inst, "acme", manual, 0)
      assert {:exceeded, 3_600_000} = Quota.charge(inst, "acme", manual, 0)
      assert %{hooks: 1, window_start: nil, resets_at: nil} = Quota.usage(inst, "acme", manual)
    end

    test "concurrent charges never pass the quota", %{inst: inst} do
      quota = %{period: :day, hooks: 50}

      results =
        1..200
        |> Task.async_stream(fn _ -> Quota.charge(inst, "acme", quota, 1) end,
          max_concurrency: 200
        )
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.count(results, &match?({:ok, _}, &1)) == 50
      assert Enum.count(results, &match?({:exceeded, _}, &1)) == 150
      assert %{hooks: 50, bytes: 50} = Quota.usage(inst, "acme", quota)
      # One charge of the 200 won each threshold.
      assert %{warning: 1, exceeded: 1} = Quota.states(inst)
    end

    test "warn_percent sets where the warning is, on whichever dimension reaches it first",
         %{inst: inst} do
      hooks = %{period: :day, hooks: 10, warn_percent: 50}
      for _ <- 1..4, do: {:ok, _} = Quota.charge(inst, "acme", hooks, 0)
      assert %{warning: 0} = Quota.states(inst)
      {:ok, _} = Quota.charge(inst, "acme", hooks, 0)
      assert %{warning: 1} = Quota.states(inst)
      for _ <- 1..3, do: {:ok, _} = Quota.charge(inst, "acme", hooks, 0)
      assert %{warning: 1} = Quota.states(inst)

      # A bytes cap at the default 80 %: the hooks are nowhere near theirs.
      both = %{period: :month, hooks: 1_000, bytes: 100}
      {:ok, _} = Quota.charge(inst, "globex", both, 79)
      assert %{warning: 1} = Quota.states(inst)
      {:ok, _} = Quota.charge(inst, "globex", both, 1)
      assert %{warning: 2} = Quota.states(inst)

      assert Quota.warning?(%{period: :day, hooks: 5}, 4, 0)
      refute Quota.warning?(%{period: :day, hooks: 5}, 3, 1_000_000)
      refute Quota.warning?(%{period: :day, bytes: 100, warn_percent: 99}, 1_000, 98)
    end

    test "with lifecycle events off a crossing is settled at once and stored", %{inst: inst} do
      quota = %{period: :day, hooks: 2}
      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 1)
      :ok = Quota.flush(inst)

      assert {{:day, _}, 2, 2, 1, 1, _since} = stored(inst, "acme")
      assert audit_rows(inst, "tenant.quota_warning") == []
      assert audit_rows(inst, "tenant.quota_exceeded") == []

      restart_quota!(inst)
      assert %{warning: 1, exceeded: 1} = Quota.states(inst)
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 1)
      assert %{warning: 1, exceeded: 1} = Quota.states(inst)
    end

    test "a refund floors at zero, and the row it empties is gone", %{inst: inst} do
      {:ok, big} = Quota.charge(inst, "acme", @quota, 5)
      {:ok, _small} = Quota.charge(inst, "acme", @quota, 1)
      since = Quota.usage(inst, "acme", @quota).counted_since
      assert is_integer(since)

      :ok = Quota.refund(inst, big)
      assert %{hooks: 1, bytes: 1, counted_since: ^since} = Quota.usage(inst, "acme", @quota)

      # Refunding the big one again takes the hooks to 0 and the bytes below 0:
      # floored, so the row is all zeros and deleted.
      :ok = Quota.refund(inst, big)
      assert %{hooks: 0, bytes: 0, counted_since: nil} = Quota.usage(inst, "acme", @quota)
      assert %{rows: 0} = Quota.states(inst)

      # A refund of a row that is gone counts nothing back into existence.
      :ok = Quota.refund(inst, big)
      assert %{rows: 0} = Quota.states(inst)

      # The next charge begins a new count.
      Process.sleep(2)
      {:ok, _} = Quota.charge(inst, "acme", @quota, 1)
      assert Quota.usage(inst, "acme", @quota).counted_since > since
    end

    test "settle keeps a durable hook and refunds the rest", %{inst: inst} do
      {:ok, committed} = Quota.charge(inst, "acme", @quota, 1)
      assert :ok = Quota.settle(inst, committed, {:ok, :env})
      {:ok, half} = Quota.charge(inst, "acme", @quota, 1)
      assert :ok = Quota.settle(inst, half, {:error, {:half, :local, :intake}})
      {:ok, failed} = Quota.charge(inst, "acme", @quota, 1)
      assert :ok = Quota.settle(inst, failed, {:error, :overload})
      assert :ok = Quota.settle(inst, nil, {:error, :overload})

      assert %{hooks: 2, bytes: 2} = Quota.usage(inst, "acme", @quota)
    end

    test "a flush and a stop write the rows, and the boot load reads them back", %{inst: inst} do
      quota = %{period: :day, hooks: 2}
      {:ok, _} = Quota.charge(inst, "acme", quota, 7)
      :ok = Quota.flush(inst)

      assert {{:day, _}, 1, 7, 0, 0, since} = stored(inst, "acme")
      assert Quota.usage(inst, "acme", quota).counted_since == since

      # Not flushed: the stop writes it, refusal flag and all.
      {:ok, _} = Quota.charge(inst, "acme", quota, 7)
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 7)
      before = Quota.usage(inst, "acme", quota)

      restart_quota!(inst)

      assert Quota.usage(inst, "acme", quota) == before
      assert %{hooks: 2, bytes: 14, counted_since: ^since} = before
      assert {{:day, _}, 2, 14, 1, 1, ^since} = stored(inst, "acme")
      assert %{warning: 1, exceeded: 1, rows: 1} = Quota.states(inst)

      # The loaded refusal is the window's first: a later one counts nobody again.
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 7)
      assert %{exceeded: 1} = Quota.states(inst)
    end

    @tag :capture_log
    test "a checkpoint that fails keeps its rows dirty and says so", %{inst: inst} do
      test = self()

      :telemetry.attach(
        "quota-checkpoint-failed",
        [:ankusa, :quota, :checkpoint_failed],
        fn _event, measurements, meta, _ -> send(test, {:failed, measurements, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("quota-checkpoint-failed") end)

      # The store goes first, so no periodic checkpoint can write the row before it does.
      :ok = stop_supervised({Audit, inst})
      :ok = stop_supervised({Store, inst})
      {:ok, _} = Quota.charge(inst, "acme", @quota, 1)

      assert {:error, _} = Quota.flush(inst)
      assert_receive {:failed, %{rows: 1}, %{instance: ^inst}}

      start_store!(inst)
      assert :ok = Quota.flush(inst)
      assert {{:day, _}, 1, 1, 0, 0, _since} = stored(inst, "acme")
    end

    test "the sweep drops ended windows, their stored rows and their states", %{inst: inst} do
      now = System.system_time(:millisecond)
      yesterday = {:day, div(now, @day_ms) - 1}

      # Two tenants whose stored count is of yesterday, one of them refused.
      :ok =
        Store.write(
          inst,
          [
            {:put, :default, Keys.quota_usage("old"),
             Quota.encode_row(yesterday, 4, 40, 0, 1, now - @day_ms)},
            {:put, :default, Keys.quota_usage("switch"),
             Quota.encode_row(yesterday, 1, 1, 0, 0, now - @day_ms)}
          ],
          sync: true
        )

      restart_quota!(inst)

      # `switch` changed period: its live month count is the row it stores now.
      month = %{period: :month, hooks: 10}
      {:ok, _} = Quota.charge(inst, "switch", month, 1)
      {:ok, _} = Quota.charge(inst, "live", @quota, 1)
      :ok = Quota.flush(inst)

      assert {{:month, _}, 1, 1, 0, 0, _} = stored(inst, "switch")
      # An ended window's refusal is not counted as exceeded.
      assert Quota.states(inst) == %{warning: 0, exceeded: 0, rows: 4}

      send(Ankusa.whereis(inst, :quota), :sweep)
      :ok = Quota.flush(inst)

      assert Quota.states(inst) == %{warning: 0, exceeded: 0, rows: 2}
      assert stored(inst, "old") == nil
      assert {{:month, _}, 1, 1, 0, 0, _} = stored(inst, "switch")
      assert {{:day, _}, 1, 1, 0, 0, _} = stored(inst, "live")
      assert :ets.tab2list(:"ankusa_quota_states_#{inst}") == []

      # Nothing ended comes back after a restart.
      restart_quota!(inst)
      assert %{rows: 2} = Quota.states(inst)
    end

    test "a reset clears the count and its stored row, audited once", %{inst: inst} do
      for _ <- 1..3, do: {:ok, _} = Quota.charge(inst, "acme", @quota, 1)
      {:exceeded, _} = Quota.charge(inst, "acme", @quota, 1)
      :ok = Quota.flush(inst)
      since = Quota.usage(inst, "acme", @quota).counted_since

      context = %Ankusa.Audit.Context{actor: "tester"}
      assert {:ok, %{hooks: 3, bytes: 3}} = Quota.reset(inst, "acme", @quota, audit: context)

      assert %{hooks: 0, bytes: 0, counted_since: nil} = Quota.usage(inst, "acme", @quota)
      assert %{exceeded: 0, rows: 0} = Quota.states(inst)
      assert stored(inst, "acme") == nil

      assert [row] = audit_rows(inst, "quota.reset")
      assert %{tenant: "acme", resource: "acme", actor: "tester"} = row
      assert row.detail == %{"period" => "day", "hooks" => 3, "bytes" => 3}

      # The next charge begins a new count of the same window.
      Process.sleep(2)
      {:ok, _} = Quota.charge(inst, "acme", @quota, 1)
      assert Quota.usage(inst, "acme", @quota).counted_since > since

      # A reset of nothing changes nothing and writes no row; the reset survives a restart.
      assert {:ok, %{hooks: 0, bytes: 0}} = Quota.reset(inst, "nobody", @quota)
      assert [_one] = audit_rows(inst, "quota.reset")
      restart_quota!(inst)
      assert %{hooks: 1} = Quota.usage(inst, "acme", @quota)
    end

    test "a reset after a refund emptied the row still lets the stored row go", %{inst: inst} do
      {:ok, receipt} = Quota.charge(inst, "acme", @quota, 1)
      :ok = Quota.flush(inst)
      assert {{:day, _}, 1, 1, 0, 0, _} = stored(inst, "acme")

      :ok = Quota.refund(inst, receipt)
      assert {:ok, %{hooks: 0, bytes: 0}} = Quota.reset(inst, "acme", @quota)

      restart_quota!(inst)
      assert stored(inst, "acme") == nil
      assert %{hooks: 0, counted_since: nil} = Quota.usage(inst, "acme", @quota)
    end

    test "forget drops every window of one tenant and nothing of another", %{inst: inst} do
      month = %{period: :month, hooks: 1}
      {:ok, _} = Quota.charge(inst, "acme", @quota, 1)
      {:ok, _} = Quota.charge(inst, "acme", month, 1)
      {:exceeded, _} = Quota.charge(inst, "acme", month, 1)
      {:ok, _} = Quota.charge(inst, "globex", @quota, 1)

      assert :ok = Quota.forget(inst, "acme")

      assert %{hooks: 0, counted_since: nil} = Quota.usage(inst, "acme", @quota)
      assert %{hooks: 0} = Quota.usage(inst, "acme", month)
      assert %{hooks: 1} = Quota.usage(inst, "globex", @quota)
      assert Quota.states(inst) == %{warning: 0, exceeded: 0, rows: 1}

      # Its dirty marks went too: the next checkpoint writes no row for it.
      :ok = Quota.flush(inst)
      assert stored(inst, "acme") == nil
      assert {{:day, _}, 1, 1, 0, 0, _} = stored(inst, "globex")
    end
  end

  describe "with lifecycle events on" do
    setup do
      config = test_config(lifecycle: %{sinks: [{Ankusa.Sink.Log, []}]})
      put_config(config)
      start_store!(config.instance)
      start_supervised!({Quota, instance: config.instance})
      %{inst: config.instance}
    end

    test "a crossing is announced by its audit row, in the batch that stores its flag",
         %{inst: inst} do
      quota = %{period: :day, hooks: 5, on_exceed: :quarantine}
      for _ <- 1..4, do: {:ok, _} = Quota.charge(inst, "acme", quota, 3)
      since = Quota.usage(inst, "acme", quota).counted_since
      :ok = eventually(fn -> audit_rows(inst, "tenant.quota_warning") != [] end)

      # No checkpoint ran: the row the event's batch wrote is the stored one.
      assert {{:day, _}, 4, 12, 1, 0, ^since} = stored(inst, "acme")
      assert [row] = audit_rows(inst, "tenant.quota_warning")
      assert %{tenant: "acme", resource: "acme", actor: "system", publish: true} = row
      {:ok, entity} = Audit.entity(inst, row.seq)

      assert entity == %{
               "tenant" => "acme",
               "period" => "day",
               "window_start" => iso(Quota.window(:day, since).started_at),
               "resets_at" => iso(Quota.window(:day, since).resets_at),
               "counted_since" =>
                 since |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601(),
               "hooks" => %{"limit" => 5, "used" => 4},
               "bytes" => nil,
               "warn_percent" => 80,
               "on_exceed" => "quarantine"
             }

      {:ok, _} = Quota.charge(inst, "acme", quota, 3)
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 3)
      {:exceeded, _} = Quota.charge(inst, "acme", quota, 3)
      :ok = eventually(fn -> audit_rows(inst, "tenant.quota_exceeded") != [] end)
      :ok = Quota.flush(inst)

      assert [_one] = audit_rows(inst, "tenant.quota_warning")
      assert [exceeded] = audit_rows(inst, "tenant.quota_exceeded")
      assert {:ok, %{"hooks" => %{"limit" => 5, "used" => 5}}} = Audit.entity(inst, exceeded.seq)
      assert {{:day, _}, 5, 15, 1, 1, ^since} = stored(inst, "acme")
    end

    @tag :capture_log
    test "a crossing whose announcement fails is not stored, and the next charge raises it again",
         %{inst: inst} do
      quota = %{period: :day, hooks: 5}
      for _ <- 1..3, do: {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      :ok = stop_supervised({Audit, inst})

      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      assert %{warning: 1} = Quota.states(inst)
      :ok = Quota.flush(inst)
      assert {{:day, _}, 4, 4, 0, 0, _} = stored(inst, "acme")

      # Undone a second later: the flag and the state's count.
      :ok = eventually(fn -> Quota.states(inst).warning == 0 end)
      start_supervised!({Audit, instance: inst})

      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      :ok = eventually(fn -> audit_rows(inst, "tenant.quota_warning") != [] end)
      assert [%{tenant: "acme"}] = audit_rows(inst, "tenant.quota_warning")
      assert {{:day, _}, 5, 5, 1, 0, _} = stored(inst, "acme")
      assert %{warning: 1} = Quota.states(inst)
    end

    test "a crossing detected but not settled when the process is killed is raised again",
         %{inst: inst} do
      quota = %{period: :day, hooks: 5}
      for _ <- 1..3, do: {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      :ok = Quota.flush(inst)

      # The process cannot hear of the crossing before it dies.
      pid = Ankusa.whereis(inst, :quota)
      :ok = :sys.suspend(pid)
      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      Process.exit(pid, :kill)
      restart_quota!(inst)

      # The last checkpoint knew 3 hooks and no warning.
      assert %{hooks: 3} = Quota.usage(inst, "acme", quota)
      assert %{warning: 0} = Quota.states(inst)
      {:ok, _} = Quota.charge(inst, "acme", quota, 1)
      :ok = eventually(fn -> audit_rows(inst, "tenant.quota_warning") != [] end)
      assert [_one] = audit_rows(inst, "tenant.quota_warning")
    end
  end

  describe "without the counter" do
    test "a charge is admitted uncounted and usage reads zeros" do
      config = test_config()
      put_config(config)
      inst = config.instance

      assert Quota.charge(inst, "acme", @quota, 1) == {:ok, nil}
      assert :ok = Quota.refund(inst, nil)
      assert Quota.states(inst) == %{warning: 0, exceeded: 0, rows: 0}

      assert %{hooks: 0, bytes: 0, counted_since: nil, period: :day} =
               Quota.usage(inst, "acme", @quota)

      assert {:error, :store_unavailable} = Quota.reset(inst, "acme", @quota)
      assert :ok = Quota.forget(inst, "acme")
    end

    @tag :capture_log
    test "the counter refuses to boot when the store cannot be read" do
      config = test_config()
      put_config(config)
      Process.flag(:trap_exit, true)

      assert {:error, {:quota_load_failed, :store_unavailable}} =
               Quota.start_link(instance: config.instance)
    end
  end
end
