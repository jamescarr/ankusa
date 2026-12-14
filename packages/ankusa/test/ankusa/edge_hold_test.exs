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

  # The share rows' counts; the `full` flag is a level kept in memory alone.
  defp shares(inst),
    do:
      inst
      |> Quarantine.shares_table()
      |> :ets.tab2list()
      |> Enum.map(fn {t, h, b, _full} -> {t, h, b} end)
      |> Enum.sort()

  defp full_flag(inst, tenant) do
    [{^tenant, _hooks, _bytes, full}] = :ets.lookup(Quarantine.shares_table(inst), tenant)
    full
  end

  # The share rows a fold of the `holds` family gives, and the summaries' sizes.
  defp folded(inst) do
    %{lo: lo, hi: hi} = Keys.family(:holds)

    {:ok, by_tenant} =
      Store.fold(inst, :holds, {lo, hi}, %{}, fn key, value, acc ->
        {tenant, _at, _id} = Keys.decode_hold_summary(key)
        %{size: size} = :erlang.binary_to_term(value)
        {:cont, Map.update(acc, tenant, {1, size}, fn {h, b} -> {h + 1, b + size} end)}
      end)

    by_tenant |> Enum.map(fn {t, {h, b}} -> {t, h, b} end) |> Enum.sort()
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

  test "the first refusal of a full share wins its flag, until a hold leaves the share" do
    config = start_edge()
    inst = config.instance
    share = %{max_hooks: 1, max_bytes: 1_000_000}

    assert :ok = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert full_flag(inst, "acme") == 0

    # The first refusal takes the flag from 0 to 1 (and announces); later ones see it taken.
    assert :hold_full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert full_flag(inst, "acme") == 1
    assert :hold_full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert full_flag(inst, "acme") == 1

    # A hold that leaves gives the share room again: the next fill is a new one.
    %{bytes: bytes} = Hold.held(inst, "acme")
    :ok = Hold.released(inst, [{"acme", 1, bytes}])
    assert :ok = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert full_flag(inst, "acme") == 0
    assert :hold_full = Hold.put(inst, envelope("acme"), :quota_exceeded, share)
    assert full_flag(inst, "acme") == 1

    # An announcement that could not be committed gives the flag back.
    :ok = Hold.unflag(inst, "acme")
    assert full_flag(inst, "acme") == 0
    assert :ok = Hold.unflag(inst, "nobody")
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

  describe "reading and deleting holds" do
    alias Ankusa.Audit.Context

    @wide %{max_hooks: 10_000, max_bytes: 100_000_000, rate: 1_000_000, burst: 1_000_000}

    # Holds `{tenant, reason}` received 1 ms apart from `at`, in that order.
    defp hold_all(inst, specs, at \\ 1_700_000_000_000) do
      specs
      |> Enum.with_index()
      |> Enum.map(fn {{tenant, reason}, i} ->
        env = %{envelope(tenant) | received_at: at + i}
        assert :ok = Hold.put(inst, env, reason, @wide)
        env
      end)
    end

    defp ids(entries), do: Enum.map(entries, & &1.id)

    test "recent/3 lists tenants in name order, each newest first, by reason and window" do
      config = start_edge()
      inst = config.instance

      [g1, a1, a2, a3, z1] =
        hold_all(inst, [
          {"globex", :quota_exceeded},
          {"acme", :quota_exceeded},
          {"acme", :suspended},
          {"acme", :quota_exceeded},
          {"zeta", :suspended}
        ])

      assert {:ok, all} = Hold.recent(inst, 100)
      assert ids(all) == ids([a3, a2, a1, g1, z1])
      assert %{tenant_id: "acme", reason: :quota_exceeded, source_id: "demo"} = hd(all)

      assert {:ok, two} = Hold.recent(inst, 2)
      assert ids(two) == ids([a3, a2])

      assert {:ok, listed} = Hold.recent(inst, 100, %{tenants: ["zeta", "acme", "zeta"]})
      assert ids(listed) == ids([a3, a2, a1, z1])

      assert {:ok, quota} = Hold.recent(inst, 100, %{reason: :quota_exceeded})
      assert ids(quota) == ids([a3, a1, g1])

      assert {:ok, window} =
               Hold.recent(inst, 100, %{since: a2.received_at, until: a3.received_at})

      assert ids(window) == ids([a3, a2])
      assert {:ok, []} = Hold.recent(inst, 100, %{tenants: ["nobody"]})
      assert {:ok, []} = Hold.recent(inst, 0)
    end

    test "page/6 walks ascending, resumes after its cursor, and stops at its limit or budget" do
      config = start_edge()
      inst = config.instance

      [a1, a2, g1, g2] =
        hold_all(inst, [
          {"acme", :quota_exceeded},
          {"acme", :suspended},
          {"globex", :quota_exceeded},
          {"globex", :quota_exceeded}
        ])

      key = fn env -> Keys.hold_summary(env.tenant_id, env.received_at, env.id) end

      for tenants <- [nil, ["globex", "acme"]] do
        assert {:ok, [{k1, %{id: id1}}, {k2, _}, {k3, _}], last, false, 3} =
                 Hold.page(inst, tenants, %{}, nil, 3, 100)

        assert [k1, k2, k3] == Enum.map([a1, a2, g1], key)
        assert id1 == a1.id
        assert last == k3

        assert {:ok, [{k4, _}], last, true, 1} = Hold.page(inst, tenants, %{}, last, 3, 100)
        assert k4 == key.(g2) and last == k4
      end

      # The filter keeps what matches; the budget counts every key examined.
      assert {:ok, [{k, _}], _last, true, 4} =
               Hold.page(inst, nil, %{reason: :suspended}, nil, 10, 100)

      assert k == key.(a2)
      assert {:ok, [], last, false, 2} = Hold.page(inst, nil, %{id: g2.id}, nil, 10, 2)
      assert last == key.(a2)

      assert {:ok, [{_, %{id: id}}], _, _exhausted, 2} =
               Hold.page(inst, nil, %{id: g2.id}, last, 10, 2)

      assert id == g2.id

      assert {:ok, [{k, _}], _last, true, 1} =
               Hold.page(inst, ["globex"], %{since: g2.received_at}, nil, 10, 100)

      assert k == key.(g2)
    end

    test "purge/4 deletes the oldest first in the pen, which gives the shares back, audited" do
      config = start_edge()
      inst = config.instance

      [a1, _a2, _g1] =
        hold_all(inst, [
          {"acme", :quota_exceeded},
          {"acme", :quota_exceeded},
          {"globex", :quota_exceeded}
        ])

      %{bytes: acme_bytes} = Hold.held(inst, "acme")
      %{held_bytes: total} = held!(inst)

      assert {:ok, %{deleted: 1, bytes: bytes, more: false}} =
               Hold.purge(inst, %{tenants: ["acme"]}, 1, audit: %Context{actor: "tester"})

      assert :not_found =
               Store.get(inst, :quarantine, Keys.hold_summary("acme", a1.received_at, a1.id))

      assert :not_found =
               Store.get(inst, :quarantine, Keys.hold_body("acme", a1.received_at, a1.id))

      assert Hold.held(inst, "acme") == %{hooks: 1, bytes: acme_bytes - bytes}
      assert %{held_hooks: 2, held_bytes: held_bytes, held_tenants: 2} = held!(inst)
      assert held_bytes == total - bytes
      assert shares(inst) == folded(inst)

      assert {:ok, %{entries: [row]}} = Ankusa.Audit.list(inst, action: "quarantine.purge")
      assert row.actor == "tester"

      assert %{
               "class" => "policy",
               "deleted" => 1,
               "bytes" => ^bytes,
               "limit" => 1,
               "filter" => %{"tenants" => ["acme"]}
             } = row.detail

      # Nothing that matches: no call to the pen, no audit row.
      assert {:ok, %{deleted: 0, bytes: 0, more: false}} =
               Hold.purge(inst, %{reason: :suspended}, 10)

      assert {:ok, %{entries: [_one]}} = Ankusa.Audit.list(inst, action: "quarantine.purge")

      # The verification class is not the policy class's to purge.
      assert :ok = Quarantine.put(inst, envelope("acme"), :bad_signature)
      assert {:ok, %{deleted: 2}} = Hold.purge(inst, %{}, 10)
      assert %{held_hooks: 0, held_bytes: 0, held_tenants: 0, entries: 1} = held!(inst)
      assert shares(inst) == []
    end

    test "a hold a release has claimed is not purged until its claim ends" do
      config = start_edge()
      inst = config.instance
      hold_all(inst, [{"acme", :quota_exceeded}, {"acme", :quota_exceeded}])
      {:ok, hits, _last, true, 2} = Hold.page(inst, ["acme"], %{}, nil, 10, 100)
      sized = for {key, summary} <- hits, do: {key, summary.size}
      [{k1, _s1}, {k2, s2}] = sized

      assert {:ok, ^sized} = Quarantine.claim(inst, :policy, sized)
      assert {:ok, %{deleted: 0}} = Hold.purge(inst, %{}, 10)
      assert %{hooks: 2} = Hold.held(inst, "acme")

      # The release's batch deleted the first, then it settles: the share
      # gets the first back. The second it gives up, and a purge takes it.
      :ok = Store.write(inst, Quarantine.delete_ops(k1), sync: true)
      :ok = Quarantine.settle(inst, :policy, [k1])
      assert Hold.held(inst, "acme") == %{hooks: 1, bytes: s2}
      :ok = Quarantine.unclaim(inst, [k2])
      assert {:ok, %{deleted: 1, bytes: ^s2}} = Hold.purge(inst, %{}, 10)
      assert %{held_hooks: 0, held_bytes: 0, claims: 0} = held!(inst)
    end

    test "a claimant of holds that exits is reconciled into the shares" do
      config = start_edge()
      inst = config.instance
      hold_all(inst, [{"acme", :quota_exceeded}, {"acme", :quota_exceeded}])
      {:ok, hits, _last, true, 2} = Hold.page(inst, ["acme"], %{}, nil, 10, 100)
      [{gone, _}, {kept, kept_summary}] = hits
      parent = self()

      pid =
        spawn(fn ->
          sized = for {key, summary} <- hits, do: {key, summary.size}
          send(parent, {:claimed, Quarantine.claim(inst, :policy, sized)})
          Process.sleep(:infinity)
        end)

      assert_receive {:claimed, {:ok, [_, _]}}
      :ok = Store.write(inst, Quarantine.delete_ops(gone), sync: true)
      Process.exit(pid, :kill)
      wait_until(fn -> held!(inst).claims == 0 end)

      assert Hold.held(inst, "acme") == %{hooks: 1, bytes: kept_summary.size}
      assert shares(inst) == folded(inst)
      assert {:ok, [{^kept, _}], _, true, 1} = Hold.page(inst, ["acme"], %{}, nil, 10, 100)
    end

    test "purge_tenant/2 removes a tenant's holds in batches, claimed or not, and nobody else's" do
      config = start_edge()
      inst = config.instance

      [first | _] =
        hold_all(inst, List.duplicate({"acme", :quota_exceeded}, 501) ++ [{"acme-2", :suspended}])

      hold_all(inst, [{"globex", :quota_exceeded}])
      {:ok, [{key, summary}], _, _, _} = Hold.page(inst, ["acme"], %{}, nil, 1, 10)
      assert {:ok, [_]} = Quarantine.claim(inst, :policy, [{key, summary.size}])
      %{bytes: acme_bytes} = Hold.held(inst, "acme")

      assert {:ok, %{holds: 501, hold_bytes: ^acme_bytes}} = Hold.purge_tenant(inst, "acme")
      assert Hold.held(inst, "acme") == %{hooks: 0, bytes: 0}
      assert %{hooks: 1} = Hold.held(inst, "acme-2")
      assert %{hooks: 1} = Hold.held(inst, "globex")
      assert %{held_hooks: 2, held_tenants: 2, claims: 0} = held!(inst)
      assert shares(inst) == folded(inst)

      assert :not_found =
               Store.get(inst, :quarantine, Keys.hold_body("acme", first.received_at, first.id))

      assert {:ok, %{holds: 0, hold_bytes: 0}} = Hold.purge_tenant(inst, "acme")
    end

    test "envelope/2 reads a hold's envelope back, and one that is gone is :not_found" do
      config = start_edge()
      inst = config.instance
      [env] = hold_all(inst, [{"acme", :quota_exceeded}])
      {:ok, [hit], _, true, 1} = Hold.page(inst, ["acme"], %{}, nil, 10, 100)

      assert {:ok, read} = Hold.envelope(inst, hit)

      assert {read.id, read.tenant_id, read.source_id, read.received_at, read.body} ==
               {env.id, "acme", "demo", env.received_at, env.body}

      assert {:ok, %{deleted: 1}} = Hold.purge(inst, %{}, 10)
      assert {:error, :not_found} = Hold.envelope(inst, hit)
    end

    test "expire/1 deletes each tenant's holds past its own hold period, audited" do
      config =
        start_edge(
          rate_limits: %{
            default: %{rate: 1_000, burst: 1_000},
            tenants: %{"week" => %{rate: 1_000, burst: 1_000, hold: %{days: 7}}}
          }
        )

      inst = config.instance
      now = System.system_time(:millisecond)
      day = 86_400_000

      # `week` keeps its holds 7 days, `globex` the node's 14.
      [_week_old] = hold_all(inst, [{"week", :quota_exceeded}], now - 8 * day)
      [week_new] = hold_all(inst, [{"week", :quota_exceeded}], now - 6 * day)
      [_globex_old] = hold_all(inst, [{"globex", :suspended}], now - 15 * day)
      [globex_new] = hold_all(inst, [{"globex", :suspended}], now - 8 * day)

      ref = make_ref()
      me = self()

      :telemetry.attach(
        "hold-expiry-#{inspect(ref)}",
        [:ankusa, :quarantine, :pruned],
        fn _event, measurements, meta, _ -> send(me, {:pruned, measurements, meta.class}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("hold-expiry-#{inspect(ref)}") end)

      assert {:ok, %{deleted: 2, bytes: bytes}} = Hold.expire(inst)
      assert {:ok, left} = Hold.recent(inst, 10)
      assert Enum.sort(ids(left)) == Enum.sort([week_new.id, globex_new.id])
      assert shares(inst) == folded(inst)
      assert %{held_hooks: 2} = held!(inst)

      assert {:ok, %{entries: rows}} = Ankusa.Audit.list(inst, action: "quarantine.retention")

      assert rows
             |> Enum.map(&{&1.tenant, &1.detail["tenant"], &1.detail["class"]})
             |> Enum.sort() ==
               [{"globex", "globex", "policy"}, {"week", "week", "policy"}]

      assert rows |> Enum.map(& &1.detail["bytes"]) |> Enum.sum() == bytes
      assert_receive {:pruned, %{count: 1}, :policy}
      assert_receive {:pruned, %{count: 1}, :policy}

      # Nothing more is past its period.
      assert {:ok, %{deleted: 0, bytes: 0}} = Hold.expire(inst)
    end

    test "expire/1 deletes at most 1 000 holds a batch, and leaves one a release has claimed" do
      config = start_edge()
      inst = config.instance
      hold_all(inst, List.duplicate({"acme", :quota_exceeded}, 1_001))
      {:ok, [{key, summary}], _, _, _} = Hold.page(inst, ["acme"], %{}, nil, 1, 10)
      parent = self()

      claimant =
        spawn(fn ->
          send(parent, {:claimed, Quarantine.claim(inst, :policy, [{key, summary.size}])})

          receive do
            :unclaim ->
              :ok = Quarantine.unclaim(inst, [key])
              send(parent, :unclaimed)
          end
        end)

      assert_receive {:claimed, {:ok, [_]}}

      assert {:ok, %{deleted: 1_000}} = Hold.expire(inst)
      assert {:ok, %{entries: rows}} = Ankusa.Audit.list(inst, action: "quarantine.retention")
      assert rows |> Enum.map(& &1.detail["deleted"]) |> Enum.sort() == [1, 999]
      assert {:ok, [{^key, _}], _, true, 1} = Hold.page(inst, ["acme"], %{}, nil, 10, 100)
      assert %{hooks: 1} = Hold.held(inst, "acme")

      send(claimant, :unclaim)
      assert_receive :unclaimed
      assert {:ok, %{deleted: 1}} = Hold.expire(inst)
      assert shares(inst) == []
      assert %{held_hooks: 0, held_bytes: 0, claims: 0} = held!(inst)
    end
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
