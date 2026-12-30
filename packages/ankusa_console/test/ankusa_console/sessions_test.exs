defmodule AnkusaConsole.SessionsTest do
  # Each test runs a sessions process of its own, on a table of its own.
  use ExUnit.Case, async: true

  alias AnkusaConsole.{Credential, Sessions}

  defp start(opts \\ []) do
    table = :"sessions_test_#{System.unique_integer([:positive])}"
    opts = Keyword.merge([ttl_ms: 60_000, name: nil, table: table], opts)
    pid = start_supervised!({Sessions, opts}, id: table)
    %{pid: pid, table: table}
  end

  defp alice, do: Credential.operator("alice-operator-token")

  describe "sessions" do
    test "an id is 32 random bytes and fetches its credential until deleted" do
      %{pid: pid, table: table} = start()

      id = Sessions.create(alice(), pid)
      assert byte_size(id) == 32
      refute id == Sessions.create(alice(), pid)

      assert %Credential{kind: :operator, token: "alice-operator-token"} =
               Sessions.fetch(id, table)

      assert :ok = Sessions.delete(id, table)
      assert Sessions.fetch(id, table) == nil
      assert :ok = Sessions.delete(id, table)
    end

    test "an unknown or malformed id is no session" do
      %{table: table} = start()

      assert Sessions.fetch(:crypto.strong_rand_bytes(32), table) == nil
      assert Sessions.fetch(nil, table) == nil
      assert Sessions.fetch(%{}, table) == nil
    end

    test "a session used within its TTL lives on; one left idle expires" do
      %{pid: pid, table: table} = start(ttl_ms: 200)
      used = Sessions.create(alice(), pid)
      idle = Sessions.create(alice(), pid)

      for _ <- 1..4 do
        Process.sleep(80)
        assert Sessions.fetch(used, table)
      end

      assert Sessions.fetch(idle, table) == nil
      assert Sessions.fetch(used, table)
    end

    test "the sweep drops idle sessions nobody fetches" do
      %{pid: pid, table: table} = start(ttl_ms: 50, sweep_ms: 30)
      Sessions.create(alice(), pid)
      Sessions.create(alice(), pid)
      assert Sessions.count(table) == 2

      Process.sleep(150)
      assert Sessions.count(table) == 0
    end

    test "past the cap, the session unused the longest is the one dropped" do
      %{pid: pid, table: table} = start(max_sessions: 3)
      first = Sessions.create(alice(), pid)
      Process.sleep(5)
      second = Sessions.create(alice(), pid)
      Process.sleep(5)
      third = Sessions.create(alice(), pid)
      Process.sleep(5)

      # Using the first makes the second the longest idle.
      assert Sessions.fetch(first, table)
      fourth = Sessions.create(alice(), pid)

      assert Sessions.count(table) == 3
      assert Sessions.fetch(second, table) == nil
      assert Enum.all?([first, third, fourth], &Sessions.fetch(&1, table))
    end
  end

  describe "throttle/2" do
    test "ten attempts a minute from one address; the eleventh is refused" do
      %{pid: pid} = start()

      for _ <- 1..10, do: assert(:ok = Sessions.throttle({10, 0, 0, 1}, pid))
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 1}, pid)
      assert :ok = Sessions.throttle({10, 0, 0, 2}, pid)
    end

    test "a new window counts again, and the sweep empties finished windows" do
      %{pid: pid} = start(window_ms: 100, sweep_ms: 60_000)

      for _ <- 1..10, do: Sessions.throttle({10, 0, 0, 1}, pid)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 1}, pid)

      Process.sleep(110)
      assert :ok = Sessions.throttle({10, 0, 0, 1}, pid)

      %{pid: swept} = start(window_ms: 50, sweep_ms: 60, max_addresses: 1)
      assert :ok = Sessions.throttle({10, 0, 0, 1}, swept)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 2}, swept)
      Process.sleep(200)
      assert :ok = Sessions.throttle({10, 0, 0, 2}, swept)
    end

    test "an IPv6 address counts as its /64, and an IPv4-mapped one as its IPv4" do
      %{pid: pid} = start()

      for n <- 1..10, do: assert(:ok = Sessions.throttle({0x2001, 0xDB8, 0, 1, 0, 0, 0, n}, pid))
      assert {:error, :throttled} = Sessions.throttle({0x2001, 0xDB8, 0, 1, 9, 9, 9, 9}, pid)
      assert :ok = Sessions.throttle({0x2001, 0xDB8, 0, 2, 0, 0, 0, 1}, pid)

      for _ <- 1..10, do: Sessions.throttle({192, 0, 2, 7}, pid)

      assert {:error, :throttled} =
               Sessions.throttle({0, 0, 0, 0, 0, 0xFFFF, 0xC000, 0x0207}, pid)
    end

    test "while the table is full a new address is refused and a counted one is not" do
      %{pid: pid} = start(max_addresses: 2)

      assert :ok = Sessions.throttle({10, 0, 0, 1}, pid)
      assert :ok = Sessions.throttle({10, 0, 0, 2}, pid)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 3}, pid)
      assert :ok = Sessions.throttle({10, 0, 0, 1}, pid)
    end
  end

  describe "verification slots" do
    test "five at once; a slot comes back on checkin and when its holder dies" do
      %{pid: pid} = start()
      test = self()

      holders =
        for _ <- 1..4 do
          spawn(fn ->
            send(test, {:slot, Sessions.checkout(pid)})
            Process.sleep(:infinity)
          end)
        end

      for _ <- holders, do: assert_receive({:slot, {:ok, _ref}})

      assert {:ok, mine} = Sessions.checkout(pid)
      assert {:error, :throttled} = Sessions.checkout(pid)

      assert :ok = Sessions.checkin(mine, pid)
      assert {:ok, _again} = Sessions.checkout(pid)
      assert {:error, :throttled} = Sessions.checkout(pid)

      holder = hd(holders)
      ref = Process.monitor(holder)
      Process.exit(holder, :kill)
      assert_receive {:DOWN, ^ref, :process, ^holder, :killed}

      # The sessions process hears of the death on its own monitor.
      assert {:ok, _freed} = checkout_within(pid, 1_000)
    end
  end

  defp checkout_within(pid, ms) do
    case Sessions.checkout(pid) do
      {:ok, ref} ->
        {:ok, ref}

      {:error, :throttled} when ms > 0 ->
        Process.sleep(10)
        checkout_within(pid, ms - 10)

      refused ->
        refused
    end
  end
end
