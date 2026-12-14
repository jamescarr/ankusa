defmodule Ankusa.Edge.HoldTest do
  @moduledoc """
  The pen's policy class (`Ankusa.Edge.Hold`, ADR 0007 §5) against a real
  store: the tenant-keyed shelf, a tenant's share under concurrency, a class
  ceiling of its own beside the verification class's, every refusal giving
  back what it took, and the counts a restart rebuilds.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Edge.{Hold, Quarantine}
  alias Ankusa.{Envelope, Store}
  alias Ankusa.Store.Keys
  alias Ankusa.Tenant.Gate

  @share %{max_hooks: 2, max_bytes: 1_000_000}

  defp start_edge(overrides \\ []) do
    config =
      test_config(
        [roles: [:edge], source_store: {Ankusa.SourceStore.Static, sources: %{}}] ++ overrides
      )

    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp restart(config) do
    stop_supervised!({Ankusa.Instance, config.instance})
    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp envelope(tenant, body \\ "{}") do
    %Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: "demo",
      tenant_id: tenant,
      received_at: System.system_time(:millisecond),
      method: "POST",
      path: "/webhooks/#{tenant}/demo",
      headers: [],
      body: body,
      size: byte_size(body)
    }
  end

  defp held!(inst) do
    {:ok, held} = Quarantine.held(inst)
    held
  end

  defp shares(inst),
    do: inst |> Quarantine.shares_table() |> :ets.tab2list() |> Enum.sort()

  # The share rows a fold of the `holds` family gives, and the summaries' sizes.
  defp folded(inst) do
    %{lo: lo, hi: hi} = Keys.family(:holds)

    {:ok, by_tenant} =
      Store.fold(inst, :holds, {lo, hi}, %{}, fn key, value, acc ->
        {tenant, _at, _id} = Keys.decode_hold_summary(key)
        %{size: size} = :erlang.binary_to_term(value)
        {:cont, Map.update(acc, tenant, {1, size}, fn {h, b} -> {h + 1, b + size} end)}
      end)

    by_tenant |> Enum.map(fn {t, {h, b}} -> {t, h, b, 0} end) |> Enum.sort()
  end

  test "the keys put a tenant's holds in one range, oldest first, apart from its neighbours" do
    key = Keys.hold_summary("acme", 1_700_000_000_000, "id-1")
    assert Keys.decode_hold_summary(key) == {"acme", 1_700_000_000_000, "id-1"}
    assert String.starts_with?(key, Keys.hold_prefix("acme"))
    refute String.starts_with?(Keys.hold_summary("acme-2", 1, "id"), Keys.hold_prefix("acme"))

    {lower, upper} = Keys.range(Keys.hold_prefix("acme"))
    assert key >= lower and key < upper
    assert Keys.hold_summary("acme", 1, "z") < Keys.hold_summary("acme", 2, "a")
    assert Keys.hold_summary("acme-2", 0, "a") >= upper

    %{lo: lo, hi: hi} = Keys.family(:holds)
    assert lo < key and key < hi

    assert Quarantine.delete_ops(key) == [
             {:delete, :quarantine, key},
             {:delete, :quarantine, Keys.hold_body("acme", 1_700_000_000_000, "id-1")}
           ]
  end

  test "a tenant's share admits its hooks and refuses the next; the verification class is untouched" do
    config = start_edge()
    inst = config.instance

    answers = for _ <- 1..3, do: Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert answers == [:ok, :ok, :hold_full]

    assert %{hooks: 2, bytes: bytes} = Hold.held(inst, "acme")
    assert bytes > 0

    assert %{held_hooks: 2, held_bytes: ^bytes, held_tenants: 1, bytes: 0, entries: 0} =
             held!(inst)

    assert shares(inst) == folded(inst)

    # Another tenant has a share of its own.
    assert :ok = Hold.put(inst, envelope("globex"), :suspended, @share)
    assert %{hooks: 1} = Hold.held(inst, "globex")
    assert %{held_hooks: 3, held_tenants: 2} = held!(inst)

    # The stored summary carries the reason and the tenant; the envelope reads back.
    env = envelope("initech", ~s({"n":1}))
    assert :ok = Hold.put(inst, env, :suspended, @share)
    key = Keys.hold_summary("initech", env.received_at, env.id)
    {:ok, summary} = Store.get(inst, :quarantine, key)

    assert %{reason: :suspended, tenant_id: "initech", id: id, size: size} =
             :erlang.binary_to_term(summary)

    assert id == env.id
    assert Hold.held(inst, "initech") == %{hooks: 1, bytes: size}

    {:ok, body} = Store.get(inst, :quarantine, Keys.hold_body("initech", env.received_at, env.id))
    assert {:ok, %Envelope{body: ~s({"n":1}), id: ^id}} = Envelope.from_binary(body)
  end

  test "concurrent holds never pass a share" do
    config = start_edge()
    inst = config.instance
    share = %{max_hooks: 50, max_bytes: 10_000_000}

    answers =
      1..200
      |> Task.async_stream(fn _ -> Hold.put(inst, envelope("crowd"), :quota_exceeded, share) end,
        max_concurrency: 200
      )
      |> Enum.map(fn {:ok, answer} -> answer end)

    assert Enum.count(answers, &(&1 == :ok)) == 50
    assert Enum.count(answers, &(&1 == :hold_full)) == 150
    assert %{hooks: 50} = Hold.held(inst, "crowd")
    assert %{held_hooks: 50} = held!(inst)
    assert shares(inst) == folded(inst)
  end

  test "a hook bigger than the share's bytes is held only when the tenant holds nothing" do
    config = start_edge()
    inst = config.instance
    share = %{max_hooks: 10, max_bytes: 100}
    big = String.duplicate("x", 500)

    assert :ok = Hold.put(inst, envelope("acme", big), :quota_exceeded, share)
    assert :hold_full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert %{hooks: 1} = Hold.held(inst, "acme")

    assert :ok = Hold.put(inst, envelope("globex"), :quota_exceeded, share)
    assert :hold_full = Hold.put(inst, envelope("globex", big), :quota_exceeded, share)
    assert %{hooks: 1} = Hold.held(inst, "globex")
  end

  test "each class has its own ceiling" do
    # The policy class full: a hold is refused, a verification quarantine is not.
    config = start_edge(quarantine: %{hold_total_bytes: 1})
    inst = config.instance

    assert :full = Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert Hold.held(inst, "acme") == %{hooks: 0, bytes: 0}
    assert shares(inst) == []
    assert %{held_hooks: 0, held_bytes: 0} = held!(inst)
    assert :ok = Quarantine.put(inst, envelope("acme"), :bad_signature)
    assert %{entries: 1, held_hooks: 0} = held!(inst)

    stop_supervised!({Ankusa.Instance, inst})

    # The verification class full: a quarantine is refused, a hold is not.
    config = start_edge(quarantine: %{max_bytes: 1})
    inst = config.instance

    assert :full = Quarantine.put(inst, envelope("acme"), :bad_signature)
    assert :ok = Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert %{entries: 0, bytes: 0, held_hooks: 1} = held!(inst)
  end

  test "holds take at most half of the pen's waiting writes; a refused one gives back everything" do
    # A verification bucket big enough for 500 quarantines of one source.
    config = start_edge(quarantine: %{burst: 10_000, rate: 10_000})
    inst = config.instance
    # A write bucket of 501 tokens that refills about never: whether the
    # refused hold kept its token decides the next hold's answer.
    share = %{max_hooks: 2_000, max_bytes: 100_000_000, rate: 0.001, burst: 501}

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    holds =
      for _ <- 1..500 do
        Task.async(fn -> Hold.put(inst, envelope("flood"), :quota_exceeded, share) end)
      end

    wait_until(fn -> counter(inst, :hold_pending) == 500 end)
    assert counter(inst, :pending) == 500
    before = held!(inst)

    # The 501st hold is refused while the pen still has 500 waiting writes free.
    assert {:error, :overload} = Hold.put(inst, envelope("flood"), :quota_exceeded, share)
    assert {:error, :overload} = Hold.put(inst, envelope("late"), :quota_exceeded, share)
    assert Hold.held(inst, "late") == %{hooks: 0, bytes: 0}
    assert held!(inst) == before
    assert counter(inst, :hold_pending) == 500

    # The verification class still has its half, and then the pen is full.
    quarantines =
      for _ <- 1..500 do
        Task.async(fn -> Quarantine.put(inst, envelope("acme"), :bad_signature) end)
      end

    wait_until(fn -> counter(inst, :pending) == 1_000 end)
    assert {:error, :overload} = Quarantine.put(inst, envelope("acme"), :bad_signature)

    :ok = :sys.resume(pen)
    assert Enum.all?(Task.await_many(holds ++ quarantines, 20_000), &(&1 == :ok))

    assert %{held_hooks: 500, entries: 500, pending: 0, held_tenants: 1} = held!(inst)
    assert counter(inst, :hold_pending) == 0
    assert shares(inst) == folded(inst)

    # The refused hold gave its token back: the 501st token is still there.
    assert :ok = Hold.put(inst, envelope("flood"), :quota_exceeded, share)
    assert {:rate_limited, _ms} = Hold.put(inst, envelope("flood"), :quota_exceeded, share)
  end

  test "an empty write bucket refuses the hold and leaves the share untouched" do
    config = start_edge()
    inst = config.instance
    share = %{max_hooks: 10, max_bytes: 1_000_000, rate: 0.001, burst: 2}

    answers = for _ <- 1..3, do: Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert [:ok, :ok, {:rate_limited, retry_after_ms}] = answers
    assert is_integer(retry_after_ms) and retry_after_ms > 0

    assert %{hooks: 2} = Hold.held(inst, "acme")
    assert %{held_hooks: 2} = held!(inst)
    assert shares(inst) == folded(inst)

    # Another tenant has a bucket of its own.
    assert :ok = Hold.put(inst, envelope("globex"), :quota_exceeded, share)
  end

  test "a share without a bucket gets the node's quarantine.hold_rate and hold_burst" do
    config = start_edge(quarantine: %{hold_rate: 0.001, hold_burst: 1})
    inst = config.instance

    assert :ok = Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert {:rate_limited, _ms} = Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert %{hooks: 1} = Hold.held(inst, "acme")
  end

  test "a hold the class's ceiling refuses gives its token back" do
    config = start_edge(quarantine: %{hold_total_bytes: 1})
    inst = config.instance
    share = %{max_hooks: 10, max_bytes: 1_000_000, rate: 0.001, burst: 1}

    # A one-token bucket: the second call would be rate limited had the first
    # kept its token.
    assert :full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert :full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert shares(inst) == []
  end

  test "a caller killed while its hold waits for the pen leaves no waiting write counted" do
    config = start_edge()
    inst = config.instance

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    caller = spawn(fn -> Hold.put(inst, envelope("acme"), :quota_exceeded, @share) end)
    wait_until(fn -> counter(inst, :hold_pending) == 1 end)
    Process.exit(caller, :kill)

    :ok = :sys.resume(pen)
    wait_until(fn -> counter(inst, :hold_pending) == 0 and counter(inst, :pending) == 0 end)

    # The write was queued, so it landed, and the counts say so.
    assert %{held_hooks: 1, held_tenants: 1} = held!(inst)
    assert shares(inst) == folded(inst)
  end

  test "the counts and shares are rebuilt from the store at a restart" do
    config = start_edge()
    inst = config.instance

    for tenant <- ["acme", "acme", "globex"],
        do: assert(:ok = Hold.put(inst, envelope(tenant), :quota_exceeded, @share))

    assert :ok = Quarantine.put(inst, envelope("acme"), :bad_signature)
    before = held!(inst)
    rows = shares(inst)

    restart(config)

    assert held!(inst) == before
    assert shares(inst) == rows
    assert %{held_hooks: 3, held_tenants: 2, entries: 1} = before
  end

  test "a tenant being erased is not held, and nothing is charged" do
    config = start_edge()
    inst = config.instance

    Gate.close(inst, "acme", nil)
    on_exit(fn -> Gate.open(inst, "acme") end)

    assert {:error, :tenant_erasing} = Hold.put(inst, envelope("acme"), :quota_exceeded, @share)
    assert shares(inst) == []
    assert %{held_hooks: 0, held_bytes: 0} = held!(inst)
  end

  test "released/2 gives back, clears the full flag, deletes a row at zero and never goes below it" do
    config = start_edge()
    inst = config.instance

    for _ <- 1..2, do: assert(:ok = Hold.put(inst, envelope("acme"), :quota_exceeded, @share))
    assert :ok = Hold.put(inst, envelope("globex"), :quota_exceeded, @share)
    %{bytes: acme_bytes} = Hold.held(inst, "acme")
    %{bytes: globex_bytes} = Hold.held(inst, "globex")
    one = div(acme_bytes, 2)

    table = Quarantine.shares_table(inst)
    :ets.update_element(table, "acme", {4, 1})

    :ok = Hold.released(inst, [{"acme", 1, one}])
    assert [{"acme", 1, rest, 0}] = :ets.lookup(table, "acme")
    assert rest == acme_bytes - one

    # More than it holds: floored at zero, and the row goes.
    :ok = Hold.released(inst, [{"acme", 5, acme_bytes * 2}, {"globex", 1, globex_bytes}])
    assert shares(inst) == []
    assert %{held_hooks: 0, held_bytes: 0, held_tenants: 0} = held!(inst)
  end

  test "a pen that is not running answers store_unavailable" do
    assert {:error, :store_unavailable} =
             Hold.put(:no_such_pen, envelope("acme"), :quota_exceeded, @share)

    assert Hold.held(:no_such_pen, "acme") == %{hooks: 0, bytes: 0}
  end

  test "the policy class's config keys are checked" do
    for key <- [:hold_total_bytes, :hold_max_hooks, :hold_max_bytes, :hold_burst],
        bad <- [0, -1, 1.5, "10", nil] do
      assert_raise ArgumentError,
                   "quarantine.#{key} must be a positive integer, got #{inspect(bad)}",
                   fn -> Quarantine.validate_config!(test_config(quarantine: %{key => bad})) end
    end

    for bad <- [0, -1, -0.5, "10", nil] do
      assert_raise ArgumentError,
                   "quarantine.hold_rate must be a positive number, got #{inspect(bad)}",
                   fn ->
                     Quarantine.validate_config!(test_config(quarantine: %{hold_rate: bad}))
                   end
    end

    assert :ok = Quarantine.validate_config!(test_config(quarantine: %{hold_rate: 0.5}))

    assert %{
             hold_total_bytes: 1_073_741_824,
             hold_max_hooks: 10_000,
             hold_max_bytes: 67_108_864,
             hold_rate: 20,
             hold_burst: 100
           } = Ankusa.Config.new().quarantine
  end

  defp counter(inst, key),
    do: :ets.lookup_element(:"ankusa_quarantine_counters_#{inst}", key, 2)

  defp wait_until(fun, tries \\ 500) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition never held")
      true -> Process.sleep(10) && wait_until(fun, tries - 1)
    end
  end
end
