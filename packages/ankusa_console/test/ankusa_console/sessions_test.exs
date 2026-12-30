defmodule AnkusaConsole.SessionsTest do
  # Each test runs a sessions process of its own, on a table of its own, with
  # a clock of its own: time moves only when the test moves it, so nothing
  # here depends on how fast the machine runs.
  use ExUnit.Case, async: true

  alias AnkusaConsole.{Credential, Sessions}

  defp start(opts \\ []) do
    table = :"sessions_test_#{System.unique_integer([:positive])}"
    clock = :atomics.new(1, signed: true)
    now = fn -> :atomics.get(clock, 1) end
    opts = Keyword.merge([ttl_ms: 60_000, name: nil, table: table, now: now], opts)
    pid = start_supervised!({Sessions, opts}, id: table)
    %{pid: pid, table: table, clock: clock}
  end

  defp advance(%{clock: clock}, ms), do: :atomics.add(clock, 1, ms)

  defp fetch(id, %{table: table, clock: clock}),
    do: Sessions.fetch(id, table, :atomics.get(clock, 1))

  # A sweep, run now: the process answers the call after the sweep ahead of it.
  defp sweep(%{pid: pid}) do
    send(pid, :sweep)
    _ = :sys.get_state(pid)
    :ok
  end

  defp alice, do: Credential.operator("alice-operator-token")

  describe "sessions" do
    test "an id is 32 random bytes and fetches its credential until deleted" do
      %{pid: pid, table: table} = ctx = start()

      id = Sessions.create(alice(), pid)
      assert byte_size(id) == 32
      refute id == Sessions.create(alice(), pid)

      assert %Credential{kind: :operator, token: "alice-operator-token"} = fetch(id, ctx)

      assert :ok = Sessions.delete(id, table)
      assert fetch(id, ctx) == nil
      assert :ok = Sessions.delete(id, table)
    end

    test "an unknown or malformed id is no session" do
      ctx = start()

      assert fetch(:crypto.strong_rand_bytes(32), ctx) == nil
      assert fetch(nil, ctx) == nil
      assert fetch(%{}, ctx) == nil
    end

    test "a session used within its TTL lives on; one left idle expires" do
      %{pid: pid} = ctx = start(ttl_ms: 200)
      used = Sessions.create(alice(), pid)
      idle = Sessions.create(alice(), pid)

      for _ <- 1..4 do
        advance(ctx, 80)
        assert fetch(used, ctx)
      end

      assert fetch(idle, ctx) == nil
      assert fetch(used, ctx)
    end

    test "a session lives exactly its TTL after its last use, and not a millisecond more" do
      %{pid: pid} = ctx = start(ttl_ms: 200)
      id = Sessions.create(alice(), pid)

      advance(ctx, 200)
      assert fetch(id, ctx)

      advance(ctx, 201)
      assert fetch(id, ctx) == nil
    end

    test "the sweep drops idle sessions nobody fetches" do
      %{pid: pid, table: table} = ctx = start(ttl_ms: 50)
      Sessions.create(alice(), pid)
      Sessions.create(alice(), pid)
      assert Sessions.count(table) == 2

      advance(ctx, 51)
      Sessions.create(alice(), pid)
      sweep(ctx)
      assert Sessions.count(table) == 1
    end

    test "past the cap, the session unused the longest is the one dropped" do
      %{pid: pid, table: table} = ctx = start(max_sessions: 3)
      first = Sessions.create(alice(), pid)
      advance(ctx, 5)
      second = Sessions.create(alice(), pid)
      advance(ctx, 5)
      third = Sessions.create(alice(), pid)
      advance(ctx, 5)

      # Using the first makes the second the longest idle.
      assert fetch(first, ctx)
      fourth = Sessions.create(alice(), pid)

      assert Sessions.count(table) == 3
      assert fetch(second, ctx) == nil
      assert Enum.all?([first, third, fourth], &fetch(&1, ctx))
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
      %{pid: pid} = ctx = start(window_ms: 100, sweep_ms: 60_000)

      for _ <- 1..10, do: Sessions.throttle({10, 0, 0, 1}, pid)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 1}, pid)

      advance(ctx, 100)
      assert :ok = Sessions.throttle({10, 0, 0, 1}, pid)

      %{pid: swept} = full = start(window_ms: 50, sweep_ms: 60_000, max_addresses: 1)
      assert :ok = Sessions.throttle({10, 0, 0, 1}, swept)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 2}, swept)

      # A finished window still fills the table until a sweep empties it.
      advance(full, 50)
      assert {:error, :throttled} = Sessions.throttle({10, 0, 0, 2}, swept)
      sweep(full)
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

      for _ <- holders, do: assert_receive({:slot, {:ok, _ref}}, 30_000)

      assert {:ok, mine} = Sessions.checkout(pid)
      assert {:error, :throttled} = Sessions.checkout(pid)

      assert :ok = Sessions.checkin(mine, pid)
      assert {:ok, _again} = Sessions.checkout(pid)
      assert {:error, :throttled} = Sessions.checkout(pid)

      # The sessions process hears of the death on its own monitor: wait until
      # that `:DOWN` is in its mailbox, and the checkout behind it finds the
      # slot freed.
      holder = hd(holders)
      :erlang.trace(pid, true, [:receive])
      Process.exit(holder, :kill)
      assert_receive {:trace, ^pid, :receive, {:DOWN, _slot, :process, ^holder, :killed}}, 30_000
      :erlang.trace(pid, false, [:receive])

      assert {:ok, _freed} = Sessions.checkout(pid)
    end
  end
end
