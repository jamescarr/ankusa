defmodule Ankusa.Gateway.ClaimCheckTest do
  use ExUnit.Case, async: false

  alias Ankusa.Gateway.BlobStore.LocalFS
  alias Ankusa.Gateway.{ClaimCheck, UUIDv7}
  alias Ankusa.Gateway.ClaimCheck.{Config, Ref, Stores}
  alias Ankusa.Gateway.Test.CountingBlobStore

  setup do
    inst = :"cc#{System.unique_integer([:positive])}"
    dir = Ankusa.Gateway.TestHelpers.unique_data_dir(inst)
    on_exit(fn -> File.rm_rf(dir) end)

    config = Config.new(instance: inst, blob_stores: [{LocalFS, root: dir}])
    ClaimCheck.put_config(config)
    %{inst: inst, config: config, dir: dir}
  end

  defp use_store(%{config: config, dir: dir}, store_opts, claim_check \\ %{}) do
    store = {CountingBlobStore, [pid: self(), root: dir] ++ store_opts}

    config
    |> struct!(claim_check)
    |> struct!(blob_stores: [store])
    |> ClaimCheck.put_config()
  end

  # One `CountingBlobStore` claim store per entry of `stores_opts`, each on a
  # tmp root of its own unless the entry names one. Returns the roots.
  defp use_stores(%{config: config}, stores_opts, claim_check \\ %{}) do
    stores =
      for opts <- stores_opts do
        {root, opts} =
          Keyword.pop_lazy(opts, :root, fn ->
            root =
              Path.join(System.tmp_dir!(), "ankusa_claims_#{System.unique_integer([:positive])}")

            on_exit(fn -> File.rm_rf(root) end)
            root
          end)

        {CountingBlobStore, [pid: self(), root: root] ++ opts}
      end

    config
    |> struct!(claim_check)
    |> struct!(blob_stores: stores)
    |> ClaimCheck.put_config()

    Enum.map(stores, fn {_mod, opts} -> opts[:root] end)
  end

  # Telemetry `events` of this test's instance, as `{:telemetry, event, meta}`.
  defp attach(inst, events) do
    handler = "claim-check-test-#{System.unique_integer([:positive])}"
    test = self()

    :ok =
      :telemetry.attach_many(
        handler,
        events,
        fn event, _measurements, meta, _config ->
          if meta.instance == inst, do: send(test, {:telemetry, event, meta})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp item(tenant, body), do: %{id: UUIDv7.generate(), tenant_id: tenant, body: body}

  defp puts do
    receive do
      {:blob_put, key} -> [key | puts()]
    after
      0 -> []
    end
  end

  defp redeem(inst, %{ref: ref, sha256: sha256}), do: ClaimCheck.redeem(inst, ref, sha256)

  describe "config" do
    test "put_config/1 stores the engine's config per instance; fetch_config/1 finds it", ctx do
      assert ClaimCheck.config(ctx.inst) == ctx.config
      assert {:ok, ctx.config} == ClaimCheck.fetch_config(ctx.inst)

      changed = struct!(ctx.config, pack_max_bytes: 1_000)
      ClaimCheck.put_config(changed)
      assert ClaimCheck.config(ctx.inst).pack_max_bytes == 1_000

      missing = :"cc_missing#{System.unique_integer([:positive])}"
      assert :error == ClaimCheck.fetch_config(missing)
      assert_raise ArgumentError, fn -> ClaimCheck.config(missing) end
    end

    test "check_in/4 runs the write through opts[:around], with the call's meta", ctx do
      test = self()

      around = fn meta, fun ->
        send(test, {:around, meta})
        fun.()
      end

      items = [item("acme", "one"), item("acme", "three")]
      assert {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", items, around: around)
      assert map_size(claims) == 2
      assert_received {:around, %{tenant_id: "acme", claims: 2, bytes: 8}}

      # A batch passes it to every pack's check-in.
      results = ClaimCheck.check_in_batch(ctx.inst, [item("globex", "g")], around: around)
      assert [{:ok, _claim}] = Map.values(results)
      assert_received {:around, %{tenant_id: "globex", claims: 1, bytes: 1}}
    end
  end

  test "check_in/4 then redeem/3 round-trips every claim in a pack", %{inst: inst} do
    a = item("acme", :crypto.strong_rand_bytes(100_000))
    b = item("acme", "small")
    c = item("acme", "")

    assert {:ok, claims} = ClaimCheck.check_in(inst, "acme", [a, b, c])

    for it <- [a, b, c] do
      assert {:ok, it.body} == redeem(inst, claims[it.id])
      assert claims[it.id].sha256 == Base.encode16(:crypto.hash(:sha256, it.body), case: :lower)
    end

    # a ref's URN string redeems the same way
    assert {:ok, b.body} ==
             ClaimCheck.redeem(inst, Ref.to_string(claims[b.id].ref), claims[b.id].sha256)

    # one pack, claims numbered in input order
    pack_ids =
      for it <- [a, b, c] do
        {:ok, pack_id, index} = Ref.locate(claims[it.id].ref.claim_id)
        {pack_id, index}
      end

    assert [{pack_id, 0}, {pack_id, 1}, {pack_id, 2}] = pack_ids
  end

  test "a digest that doesn't match the bytes fails redeem with :integrity_mismatch", %{
    inst: inst
  } do
    a = item("acme", "original bytes")
    {:ok, claims} = ClaimCheck.check_in(inst, "acme", [a])
    %{ref: ref, sha256: sha256} = claims[a.id]

    [{0, mod, opts}] = Stores.list(ClaimCheck.config(inst))
    key = Ref.key(ref, :flat)

    {:ok, packed} = mod.get(inst, key, opts)
    tampered = :binary.replace(packed, "original", "ORIGINAL")
    :ok = mod.put(inst, key, tampered, opts)

    assert {:error, :integrity_mismatch} = ClaimCheck.redeem(inst, ref, sha256)

    :ok = mod.put(inst, key, packed, opts)
    assert {:error, :integrity_mismatch} = ClaimCheck.redeem(inst, ref, String.upcase(sha256))
  end

  test "redeem/3 of a pack that was never written is :not_found", %{inst: inst} do
    ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}

    assert {:error, :not_found} = ClaimCheck.redeem(inst, ref, String.duplicate("0", 64))
  end

  test "check_in/4 refuses a pack id with position bits set", %{inst: inst} do
    claim_id = Ref.claim_id(Ref.new_pack_id(), 1)

    assert {:error, :invalid_id} =
             ClaimCheck.check_in(inst, "acme", [item("acme", "b")], pack_id: claim_id)
  end

  test "check_in/4 refuses a tenant outside the grammar", %{inst: inst} do
    assert {:error, :invalid_tenant} = ClaimCheck.check_in(inst, "../etc", [item("x", "b")])
  end

  test "with no claim store, a check-in is unavailable and a read is :not_found", ctx do
    ClaimCheck.put_config(struct!(ctx.config, blob_stores: []))

    assert {:error, {:unavailable, :no_stores}} =
             ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "nowhere")])

    ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}
    assert {:error, :not_found} = ClaimCheck.redeem(ctx.inst, ref, String.duplicate("0", 64))
  end

  describe "signed refs" do
    @key "claim-check-test-signing-key-0123"
    @previous "claim-check-test-previous-key-4567"

    defp sign_with(%{config: config}, keys, claim_check \\ %{}) do
      config
      |> struct!(claim_check)
      |> struct!(ref_signing_keys: keys)
      |> ClaimCheck.put_config()
    end

    test "without keys, check_in/4 mints v1 refs, and redeem/3 serves them", %{inst: inst} do
      a = item("acme", "plain")
      assert {:ok, [claim]} = checked_in(inst, [a])

      assert %Ref{signature: nil, expires_at: nil} = claim.ref
      assert Ref.to_string(claim.ref) =~ ":v1:"
      assert {:ok, "plain"} = redeem(inst, claim)
    end

    test "with keys, check_in/4 mints v2 refs that expire ref_ttl_ms from now", ctx do
      sign_with(ctx, [@key, @previous], %{ref_ttl_ms: 90_000})
      before = System.system_time(:second)
      assert {:ok, [claim]} = checked_in(ctx.inst, [item("acme", "signed")])

      assert %Ref{signature: signature, expires_at: exp} = claim.ref
      assert byte_size(signature) == 43
      assert exp in (before + 90)..(System.system_time(:second) + 91)
      assert Ref.to_string(claim.ref) =~ ":v2:acme:"
      assert Ref.verify(claim.ref, [@key], before) == :ok
      assert Ref.verify(claim.ref, [@previous], before) == {:error, :bad_signature}
      assert {:ok, "signed"} = redeem(ctx.inst, claim)
    end

    test "the TTL is ref_ttl_ms when set, else 30 days", ctx do
      sign_with(ctx, [@key], %{ref_ttl_ms: 2 * 86_400_000})
      {:ok, [two_days]} = checked_in(ctx.inst, [item("acme", "a")])
      assert_in_delta two_days.ref.expires_at, System.system_time(:second) + 2 * 86_400, 2

      sign_with(ctx, [@key], %{ref_ttl_ms: nil})
      {:ok, [default]} = checked_in(ctx.inst, [item("acme", "b")])
      assert_in_delta default.ref.expires_at, System.system_time(:second) + 30 * 86_400, 2
    end

    test "redeem/3 refuses an expired, forged or foreign-signed ref before reading", ctx do
      sign_with(ctx, [@key])
      {:ok, [claim]} = checked_in(ctx.inst, [item("acme", "guarded")])
      bare = %Ref{tenant_id: "acme", claim_id: claim.ref.claim_id}
      now = System.system_time(:second)

      expired = Ref.sign(bare, @key, now - 1)
      foreign = Ref.sign(bare, "a-key-nobody-configured-0000", now + 60)
      forged = %{claim.ref | expires_at: claim.ref.expires_at + 1}

      assert {:error, :ref_expired} = ClaimCheck.redeem(ctx.inst, expired, claim.sha256)
      assert {:error, :bad_signature} = ClaimCheck.redeem(ctx.inst, foreign, claim.sha256)
      assert {:error, :bad_signature} = ClaimCheck.redeem(ctx.inst, forged, claim.sha256)

      # the URN a queue message carries goes through the same check
      urn = Ref.to_string(expired)
      assert {:error, :ref_expired} = ClaimCheck.redeem(ctx.inst, urn, claim.sha256)
    end

    test "a v1 ref is refused once keys are set, unless accept_unsigned_refs says so", ctx do
      {:ok, [claim]} = checked_in(ctx.inst, [item("acme", "old ref")])
      assert {:ok, "old ref"} = redeem(ctx.inst, claim)

      sign_with(ctx, [@key])
      assert {:error, :unsigned_ref} = redeem(ctx.inst, claim)

      sign_with(ctx, [@key], %{accept_unsigned_refs: true})
      assert {:ok, "old ref"} = redeem(ctx.inst, claim)

      # explicit false refuses v1 even without keys' default saying so
      sign_with(ctx, [@key], %{accept_unsigned_refs: false})
      assert {:error, :unsigned_ref} = redeem(ctx.inst, claim)
    end

    test "a previous key still verifies after the rotation", ctx do
      sign_with(ctx, [@previous])
      {:ok, [claim]} = checked_in(ctx.inst, [item("acme", "rotated")])

      sign_with(ctx, [@key, @previous])
      assert {:ok, "rotated"} = redeem(ctx.inst, claim)

      sign_with(ctx, [@key])
      assert {:error, :bad_signature} = redeem(ctx.inst, claim)
    end

    defp checked_in(inst, items) do
      results = ClaimCheck.check_in_batch(inst, items)
      {:ok, for(item <- items, do: ok!(results[item.id]))}
    end

    defp ok!({:ok, claim}), do: claim
  end

  describe "check_in_batch/3" do
    test "writes one object per tenant, and every ref redeems to its own body", ctx do
      use_store(ctx, [])
      items = [item("acme", "a1"), item("globex", "g1"), item("acme", "a2")]

      results = ClaimCheck.check_in_batch(ctx.inst, items)

      assert length(puts()) == 2

      for it <- items do
        assert {:ok, claim} = results[it.id]
        assert claim.ref.tenant_id == it.tenant_id
        assert {:ok, it.body} == redeem(ctx.inst, claim)
      end
    end

    test "splits a tenant's claims at pack_max_bytes; an oversized body gets its own pack", ctx do
      use_store(ctx, [], %{pack_max_bytes: 5_000})

      small = for _ <- 1..3, do: item("acme", :crypto.strong_rand_bytes(2_000))
      huge = item("acme", :crypto.strong_rand_bytes(20_000))

      results = ClaimCheck.check_in_batch(ctx.inst, small ++ [huge])

      # 2 KB claims with overhead: two fit under 5 KB, the third starts a pack,
      # and the 20 KB body can't share one.
      assert length(puts()) == 3

      packs =
        results
        |> Map.values()
        |> Enum.map(fn {:ok, claim} -> elem(Ref.locate(claim.ref.claim_id), 1) end)

      assert packs |> Enum.uniq() |> length() == 3

      for it <- small ++ [huge] do
        assert {:ok, it.body} == redeem(ctx.inst, elem(results[it.id], 1))
      end
    end

    test "a failed pack fails only its own claims", ctx do
      use_store(ctx, fail_tenant: "globex")
      acme = item("acme", "ok")
      globex = item("globex", "lost")

      results = ClaimCheck.check_in_batch(ctx.inst, [acme, globex])

      assert {:ok, _ref} = results[acme.id]
      assert {:error, {:unavailable, :injected_failure}} = results[globex.id]
    end
  end

  describe "a dedicated claim store" do
    test "packs land there, and read/4 reads them back", %{inst: inst, config: config} = ctx do
      claims_root =
        Path.join(System.tmp_dir!(), "ankusa_claims_#{System.unique_integer([:positive])}")

      on_exit(fn -> File.rm_rf(claims_root) end)

      ClaimCheck.put_config(struct!(config, blob_stores: [{LocalFS, root: claims_root}]))

      a = item("acme", "dedicated bytes")
      {:ok, claims} = ClaimCheck.check_in(inst, "acme", [a])
      %{ref: ref} = claims[a.id]

      assert File.exists?(Path.join(claims_root, Ref.key(ref, :flat)))
      refute File.exists?(Path.join(ctx.dir, Ref.key(ref, :flat)))
      assert {:ok, "dedicated bytes"} = ClaimCheck.read(inst, "acme", ref.claim_id)
    end
  end

  # A claim store that says every key is taken, counting the writes it refused.
  defmodule TakenStore do
    @moduledoc false
    @behaviour Ankusa.Gateway.BlobStore

    @impl true
    def put(_instance, _key, _data, _opts), do: :ok
    @impl true
    def put_if_absent(_instance, key, _data, opts) do
      send(Keyword.fetch!(opts, :pid), {:refused, key})
      {:error, :already_exists}
    end

    @impl true
    def get(_instance, _key, _opts), do: {:error, :not_found}
    @impl true
    def get_range(_instance, _key, _offset, _length, _opts), do: {:error, :not_found}
    @impl true
    def delete(_instance, _key, _opts), do: :ok
    @impl true
    def list(_instance, _prefix, _opts), do: {:ok, []}
  end

  describe "conditional pack writes" do
    test "a pack id that already holds an object gets a fresh id, and the original stays intact",
         ctx do
      attach(ctx.inst, [
        [:ankusa, :claim_check, :pack_collision],
        [:ankusa, :claim_check, :check_in]
      ])

      [root] = use_stores(ctx, [[]])
      pack_id = Ref.new_pack_id()

      first = item("acme", "the original")
      assert {:ok, claims_1} = ClaimCheck.check_in(ctx.inst, "acme", [first], pack_id: pack_id)
      original_path = Path.join(root, Ref.object_key("acme", pack_id, :flat))
      original = File.read!(original_path)

      second = item("acme", "a different body")
      assert {:ok, claims_2} = ClaimCheck.check_in(ctx.inst, "acme", [second], pack_id: pack_id)

      # The object under the colliding id is byte for byte what it was.
      assert File.read!(original_path) == original
      assert {:ok, "the original"} = redeem(ctx.inst, claims_1[first.id])

      # The second claim went under another id, and redeems.
      assert {:ok, new_pack_id, 0} = Ref.locate(claims_2[second.id].ref.claim_id)
      refute new_pack_id == pack_id
      assert {:ok, "a different body"} = redeem(ctx.inst, claims_2[second.id])

      assert_received {:telemetry, [:ankusa, :claim_check, :pack_collision], %{pack_id: ^pack_id}}

      assert_received {:telemetry, [:ankusa, :claim_check, :check_in],
                       %{pack_id: ^new_pack_id, result: :ok}}
    end

    test "an id that collides on every attempt is :pack_id_collision after three", ctx do
      ClaimCheck.put_config(struct!(ctx.config, blob_stores: [{TakenStore, pid: self()}]))

      attach(ctx.inst, [[:ankusa, :claim_check, :failure]])

      assert {:error, {:unavailable, :pack_id_collision}} =
               ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "never lands")])

      # A store that cannot take the pack is the node's to fix: counted by op.
      assert_received {:telemetry, [:ankusa, :claim_check, :failure],
                       %{op: :check_in, tenant_id: "acme", reason: {:unavailable, _}}}

      keys =
        for _attempt <- 1..3 do
          assert_received {:refused, key}
          key
        end

      assert length(Enum.uniq(keys)) == 3
      refute_received {:refused, _}
    end

    # An S3 claim store answering through a stub.
    defp use_s3_stub(ctx, tag, extra) do
      store =
        Ankusa.Gateway.Test.BlobStoreAdapters.opts(
          Ankusa.Gateway.BlobStore.S3,
          tag,
          __MODULE__,
          extra
        )

      ClaimCheck.put_config(struct!(ctx.config, blob_stores: [store]))
    end

    test "a Retry-After that does not fit the deadline is returned at once, not slept", ctx do
      Req.Test.stub(__MODULE__, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("retry-after", "3600")
        |> Plug.Conn.send_resp(503, "SlowDown")
      end)

      use_s3_stub(ctx, "cc-throttle", op_deadline_ms: 5_000)

      {us, result} =
        :timer.tc(fn -> ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "throttled")]) end)

      assert {:error, {:unavailable, {:throttled, 3600}}} = result
      assert div(us, 1000) < 1_000

      # A batch says the same for every item, and returns.
      items = [item("acme", "one"), item("globex", "two")]
      results = ClaimCheck.check_in_batch(ctx.inst, items)

      for it <- items do
        assert {:error, {:unavailable, {:throttled, 3600}}} = results[it.id]
      end
    end

    test "a store that keeps failing is given up on at the operation deadline", ctx do
      Req.Test.stub(__MODULE__, &Plug.Conn.send_resp(&1, 500, "boom"))
      use_s3_stub(ctx, "cc-deadline", op_deadline_ms: 1_000, retries: 10, breaker_failures: 0)

      {us, result} =
        :timer.tc(fn -> ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "failing")]) end)

      assert {:error, {:unavailable, {:status, 500, "boom"}}} = result
      assert us < 1_500_000
    end

    test "a store that answers slowly cannot hold a check-in past the deadline", ctx do
      Req.Test.stub(__MODULE__, fn conn ->
        Process.sleep(400)
        Plug.Conn.send_resp(conn, 500, "slow")
      end)

      use_s3_stub(ctx, "cc-slow", op_deadline_ms: 1_000, retries: 10, breaker_failures: 0)

      {us, result} =
        :timer.tc(fn -> ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "slow")]) end)

      assert {:error, {:unavailable, _reason}} = result
      assert us < 2_000_000
    end
  end

  describe "stores" do
    test ":ordered writes to the first store, and to the next while it fails", ctx do
      attach(ctx.inst, [[:ankusa, :claim_check, :check_in]])
      [root_0, root_1] = use_stores(ctx, [[fail_tenant: "acme"], []])
      a = item("acme", "failed over")

      assert {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a])
      key = Ref.key(claims[a.id].ref, :flat)

      refute File.exists?(Path.join(root_0, key))
      assert File.exists?(Path.join(root_1, key))
      assert {:ok, "failed over"} = redeem(ctx.inst, claims[a.id])
      assert_received {:telemetry, [:ankusa, :claim_check, :check_in], %{store: 1, result: :ok}}
    end

    test ":hash spreads packs by the pack id's random bits, and each redeems", ctx do
      roots = use_stores(ctx, [[], []], %{placement: :hash})
      ms = System.system_time(:millisecond)

      for {entropy, home} <- [{<<0::64>>, 0}, {<<1::64>>, 1}] do
        pack_id = Ref.pack_id(ms, entropy)
        a = item("acme", "home #{home}")

        {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a], pack_id: pack_id)
        key = Ref.object_key("acme", pack_id, :flat)

        for {root, index} <- Enum.with_index(roots) do
          assert File.exists?(Path.join(root, key)) == (index == home)
        end

        assert {:ok, a.body} == redeem(ctx.inst, claims[a.id])
      end
    end

    test "home/2 is 0 for :ordered and for no store at all", ctx do
      pack_id = Ref.pack_id(System.system_time(:millisecond), <<1::64>>)

      assert Stores.home(ctx.config, pack_id) == 0
      assert Stores.home(struct!(ctx.config, blob_stores: [], placement: :hash), pack_id) == 0
    end

    @tag :capture_log
    test "a failed store is skipped for store_cooldown_ms, then tried again", ctx do
      start_supervised!({Stores, instance: ctx.inst})
      attach(ctx.inst, [[:ankusa, :claim_check, :store_breaker]])
      {:ok, failures} = Agent.start_link(fn -> 1 end)
      # long enough to outlast store 1's durable (fsynced) write of the first pack
      [root_0, root_1] = use_stores(ctx, [[failures: failures], []], %{store_cooldown_ms: 500})

      # store 0 fails, store 1 takes the pack, store 0's breaker opens
      assert {:ok, _claims} = ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "1")])
      assert length(puts()) == 2
      assert_received {:telemetry, _event, %{store: 0, state: :open}}

      # inside the cooldown store 0 is not even tried
      b = item("acme", "2")
      assert {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [b])
      assert length(puts()) == 1
      assert File.exists?(Path.join(root_1, Ref.key(claims[b.id].ref, :flat)))

      # after it, store 0 is tried again, takes the pack, and its breaker closes
      Process.sleep(550)
      c = item("acme", "3")
      assert {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [c])
      assert length(puts()) == 1
      assert File.exists?(Path.join(root_0, Ref.key(claims[c.id].ref, :flat)))
      assert_received {:telemetry, _event, %{store: 0, state: :closed}}
      refute_received {:telemetry, _event, %{state: :open}}
    end

    test "every store failing is :unavailable with each store's reason, in attempt order", ctx do
      use_stores(ctx, [[fail_tenant: "acme"], [fail_tenant: "acme"]])

      assert {:error, {:unavailable, [{0, :injected_failure}, {1, :injected_failure}]}} =
               ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "nowhere")])

      assert length(puts()) == 2
    end

    test "a miss is :not_found only when every store answered", ctx do
      ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}
      digest = String.duplicate("0", 64)

      use_stores(ctx, [[range_error: :econnrefused], []])
      assert {:error, {:unavailable, :econnrefused}} = ClaimCheck.redeem(ctx.inst, ref, digest)

      use_stores(ctx, [[], []])
      assert {:error, :not_found} = ClaimCheck.redeem(ctx.inst, ref, digest)
    end

    test "a read searches past a store that cannot answer to the one holding the pack", ctx do
      [root_0, root_1] = use_stores(ctx, [[], []], %{placement: :hash})
      pack_id = Ref.pack_id(System.system_time(:millisecond), <<1::64>>)
      a = item("acme", "in store 1")
      {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a], pack_id: pack_id)

      # the pack's home is now store 0, which errors on every read
      use_stores(ctx, [[root: root_0, range_error: :econnrefused], [root: root_1]], %{
        placement: :ordered
      })

      assert {:ok, "in store 1"} = redeem(ctx.inst, claims[a.id])
    end

    @tag :capture_log
    test "a store that cannot answer a read is searched last, but still searched", ctx do
      start_supervised!({Stores, instance: ctx.inst})
      attach(ctx.inst, [[:ankusa, :claim_check, :store_breaker]])
      [root_0, root_1] = use_stores(ctx, [[], []], %{placement: :hash})
      pack_id = Ref.pack_id(System.system_time(:millisecond), <<1::64>>)
      a = item("acme", "in store 1")
      {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a], pack_id: pack_id)

      # Store 0 is the pack's home now, and cannot answer a read.
      use_stores(
        ctx,
        [
          [root: root_0, range_error: :econnrefused, notify_range: {self(), 0}],
          [root: root_1, notify_range: {self(), 1}]
        ],
        %{placement: :ordered}
      )

      ranges = fn ->
        for _ <- 1..3,
            do:
              (receive do
                 {:blob_range, s} -> s
               after
                 0 -> nil
               end)
      end

      # The first read pays for store 0 and opens its breaker...
      assert {:ok, "in store 1"} = redeem(ctx.inst, claims[a.id])
      assert ranges.() == [0, 1, 1]
      assert_received {:telemetry, _event, %{store: 0, state: :open, reason: :econnrefused}}

      # ...so the next goes to store 1 first, and store 0 is never reached.
      assert {:ok, "in store 1"} = redeem(ctx.inst, claims[a.id])
      assert ranges.() == [1, 1, nil]

      # A store that is down is still searched: a miss is not :not_found.
      ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}

      assert {:error, {:unavailable, :econnrefused}} =
               ClaimCheck.redeem(ctx.inst, ref, String.duplicate("0", 64))
    end

    @tag :capture_log
    test "a throttled read never opens the store's breaker; a 500 does", ctx do
      start_supervised!({Stores, instance: ctx.inst})
      attach(ctx.inst, [[:ankusa, :claim_check, :store_breaker]])
      ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}
      digest = String.duplicate("0", 64)

      use_stores(ctx, [[range_error: {:status, 503, "SlowDown"}]])

      assert {:error, {:unavailable, {:status, 503, "SlowDown"}}} =
               ClaimCheck.redeem(ctx.inst, ref, digest)

      refute_received {:telemetry, [:ankusa, :claim_check, :store_breaker], _meta}

      use_stores(ctx, [[range_error: {:status, 500, "boom"}]])

      assert {:error, {:unavailable, {:status, 500, "boom"}}} =
               ClaimCheck.redeem(ctx.inst, ref, digest)

      assert_received {:telemetry, _event, %{store: 0, state: :open}}
    end

    @tag :capture_log
    test "a throttled read is an answer: it closes an open breaker", ctx do
      start_supervised!({Stores, instance: ctx.inst})
      attach(ctx.inst, [[:ankusa, :claim_check, :store_breaker]])
      {:ok, failures} = Agent.start_link(fn -> 1 end)
      {:ok, throttles} = Agent.start_link(fn -> 1 end)
      use_stores(ctx, [[failures: failures, range_failures: throttles], []])

      assert {:ok, _claims} = ClaimCheck.check_in(ctx.inst, "acme", [item("acme", "1")])
      assert_received {:telemetry, _event, %{store: 0, state: :open}}

      ref = %Ref{tenant_id: "acme", claim_id: Ref.claim_id(Ref.new_pack_id(), 0)}

      assert {:error, {:unavailable, {:status, 503, "SlowDown"}}} =
               ClaimCheck.redeem(ctx.inst, ref, String.duplicate("0", 64))

      assert_received {:telemetry, _event, %{store: 0, state: :closed}}
    end

    @tag :capture_log
    test "a store that could not answer is not asked again at the other layout; a 403 is", ctx do
      start_supervised!({Stores, instance: ctx.inst})
      [root_0, root_1] = use_stores(ctx, [[], []], %{placement: :hash, key_layout: :sharded})
      pack_id = Ref.pack_id(System.system_time(:millisecond), <<1::64>>)
      a = item("acme", "in store 1, sharded")
      {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a], pack_id: pack_id)

      ranges = fn ->
        Stream.repeatedly(fn ->
          receive do
            {:blob_range, s} -> s
          after
            0 -> nil
          end
        end)
        |> Enum.take_while(&(&1 != nil))
      end

      stores = fn store_0 ->
        use_stores(
          ctx,
          [
            [root: root_0, notify_range: {self(), 0}] ++ store_0,
            [root: root_1, notify_range: {self(), 1}]
          ],
          %{placement: :ordered, key_layout: :flat}
        )
      end

      # Store 0 is the home now and refuses the credential: it is asked at
      # both layouts before the pack is found in store 1 at the other one.
      stores.(range_error: {:status, 403, "denied"})
      assert {:ok, "in store 1, sharded"} = redeem(ctx.inst, claims[a.id])
      assert ranges.() == [0, 1, 0, 1, 1]

      # Unreachable, it is asked once, and its breaker opens...
      stores.(range_error: :econnrefused)
      assert {:ok, "in store 1, sharded"} = redeem(ctx.inst, claims[a.id])
      assert ranges.() == [0, 1, 1, 1]

      # ...so the next read asks the healthy store at both layouts first.
      assert {:ok, "in store 1, sharded"} = redeem(ctx.inst, claims[a.id])
      assert ranges.() == [1, 1, 1]
    end

    test "a pack written under one key layout is read under the other", ctx do
      for {written, configured} <- [{:flat, :sharded}, {:sharded, :flat}] do
        [root] = use_stores(ctx, [[]], %{key_layout: written})
        a = item("acme", "written #{written}")
        {:ok, claims} = ClaimCheck.check_in(ctx.inst, "acme", [a])

        assert File.exists?(Path.join(root, Ref.key(claims[a.id].ref, written)))
        refute File.exists?(Path.join(root, Ref.key(claims[a.id].ref, configured)))

        use_stores(ctx, [[root: root]], %{key_layout: configured})
        assert {:ok, a.body} == redeem(ctx.inst, claims[a.id])
      end
    end
  end
end
