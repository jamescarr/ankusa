defmodule Ankusa.ClaimCheckTest do
  use ExUnit.Case, async: false

  alias Ankusa.BlobStore.LocalFS
  alias Ankusa.{ClaimCheck, Config, UUIDv7}
  alias Ankusa.ClaimCheck.Ref
  alias Ankusa.Gateway.BlobStore.S3
  alias Ankusa.Test.CountingBlobStore

  setup do
    inst = :"cc#{System.unique_integer([:positive])}"
    dir = Ankusa.TestHelpers.unique_data_dir(inst)
    on_exit(fn -> File.rm_rf(dir) end)

    config = Config.new(instance: inst, data_dir: dir, roles: [])
    Ankusa.put_config(config)
    %{inst: inst, config: config}
  end

  defp use_store(%{config: config}, store_opts, claim_check \\ %{}) do
    config = %{
      config
      | storage: %{config.storage | blob_store: {CountingBlobStore, [pid: self()] ++ store_opts}},
        claim_check: Map.merge(config.claim_check, claim_check)
    }

    Ankusa.put_config(config)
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

  describe "ref expiry" do
    @key "claim-check-test-signing-key-0123"

    defp sign_with(%{config: config}, keys, claim_check) do
      cc = config.claim_check |> Map.merge(claim_check) |> Map.put(:ref_signing_keys, keys)
      Ankusa.put_config(%{config | claim_check: cc})
    end

    test "the TTL is the retention when ref_ttl_ms is nil, else 30 days", ctx do
      sign_with(ctx, [@key], %{retention_days: 2})
      {:ok, [two_days]} = checked_in(ctx.inst, [item("acme", "a")])
      assert_in_delta two_days.ref.expires_at, System.system_time(:second) + 2 * 86_400, 2

      sign_with(ctx, [@key], %{retention_days: nil})
      {:ok, [default]} = checked_in(ctx.inst, [item("acme", "b")])
      assert_in_delta default.ref.expires_at, System.system_time(:second) + 30 * 86_400, 2
    end

    defp checked_in(inst, items) do
      results = ClaimCheck.check_in_batch(inst, items)
      {:ok, for(item <- items, do: ok!(results[item.id]))}
    end

    defp ok!({:ok, claim}), do: claim
  end

  describe "check_in_batch/2" do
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
  end

  describe "validate_config!/1" do
    test "rejects a non-positive pack_max_bytes" do
      for bad <- [0, -1, 1.5] do
        config = Config.new(claim_check: %{pack_max_bytes: bad})

        assert_raise ArgumentError, ~r/pack_max_bytes must be a positive integer/, fn ->
          ClaimCheck.validate_config!(config)
        end
      end
    end

    test "rejects retention_days against a non-LocalFS blob store" do
      config =
        Config.new(
          storage: %{blob_store: {S3, bucket: "b", region: "us-east-1"}},
          claim_check: %{retention_days: 7}
        )

      assert_raise ArgumentError, ~r/bucket lifecycle rule/, fn ->
        ClaimCheck.validate_config!(config)
      end
    end

    test "rejects a max_body_bytes a pack can't hold" do
      config = Config.new(max_body_bytes: 0xFFFFFFFF)

      assert_raise ArgumentError, ~r/under 4 GiB/, fn ->
        ClaimCheck.validate_config!(config)
      end
    end

    test "accepts the defaults and LocalFS retention" do
      assert :ok = ClaimCheck.validate_config!(Config.new(claim_check: %{retention_days: 7}))
    end

    test "rejects a retention of less than a day, and a non-positive sweep interval" do
      assert_raise ArgumentError,
                   "claim_check.retention_days must be nil or an integer >= 1, got 0",
                   fn ->
                     ClaimCheck.validate_config!(Config.new(claim_check: %{retention_days: 0}))
                   end

      assert_raise ArgumentError,
                   ~r/claim_check.sweep_interval_ms must be a positive integer/,
                   fn ->
                     ClaimCheck.validate_config!(Config.new(claim_check: %{sweep_interval_ms: 0}))
                   end
    end

    test "bucket_expiry_days must outlast retry horizon + DLQ retention + redeem grace" do
      s3 = {S3, bucket: "b", region: "us-east-1"}

      config = fn days, extra ->
        Config.new(
          storage: %{blob_store: s3},
          claim_check: Map.merge(%{bucket_expiry_days: days}, extra)
        )
      end

      # 1 (the default 24 h retry horizon) + 30 (queue.dlq.retention_days) + 1 (24 h grace)
      assert_raise ArgumentError,
                   ~r/bucket_expiry_days is 31 but a claim can be needed for 32 days/,
                   fn -> ClaimCheck.validate_config!(config.(31, %{})) end

      assert :ok = ClaimCheck.validate_config!(config.(32, %{}))

      # A longer grace raises the floor: 2 days of grace make it 33.
      assert_raise ArgumentError,
                   ~r/for 33 days/,
                   fn ->
                     ClaimCheck.validate_config!(config.(32, %{redeem_grace_ms: 172_800_000}))
                   end

      # A LocalFS claim store has leases instead: the key is not consulted.
      assert :ok = ClaimCheck.validate_config!(Config.new(claim_check: %{bucket_expiry_days: 1}))
    end

    @sqs {Ankusa.Sink.SQS,
          queue_url: "https://sqs.us-east-1.amazonaws.com/1/q", region: "us-east-1"}
    @day_ms 86_400_000

    test "the horizon is the longest of the global and every claim-using source's max_elapsed_ms" do
      s3 = {S3, bucket: "b", region: "us-east-1"}

      config = fn days, dispatch, sources ->
        Config.new(
          storage: %{blob_store: s3},
          dispatch: dispatch,
          claim_check: %{bucket_expiry_days: days},
          source_store: {Ankusa.SourceStore.Static, sources: sources}
        )
      end

      long = %{"long" => [sinks: [@sqs], retry: [max_elapsed_ms: 10 * @day_ms]]}

      # global 1 day, but a configured claim-using source retries for 10: 10 + 30 + 1 = 41
      assert_raise ArgumentError,
                   ~r/bucket_expiry_days is 40 .* 41 days \(retry horizon 10 \+/,
                   fn ->
                     ClaimCheck.validate_config!(config.(40, %{}, long))
                   end

      assert :ok = ClaimCheck.validate_config!(config.(41, %{}, long))

      # a source with no claim-checking sink does not count (Log has no inline threshold)
      quiet = %{
        "quiet" => [sinks: [{Ankusa.Sink.Log, []}], retry: [max_elapsed_ms: 10 * @day_ms]]
      }

      assert :ok = ClaimCheck.validate_config!(config.(32, %{}, quiet))

      # the global horizon counts whatever the sources are: 7 + 30 + 1 = 38
      global = %{retry: {Ankusa.RetryPolicy.Exponential, [max_elapsed_ms: 7 * @day_ms]}}

      assert_raise ArgumentError, ~r/bucket_expiry_days is 37 .* 38 days/, fn ->
        ClaimCheck.validate_config!(config.(37, global, %{}))
      end

      assert :ok = ClaimCheck.validate_config!(config.(38, global, %{}))
    end

    test "check_retry_horizon/2 refuses a source that outlives the bucket rule" do
      s3 = {S3, bucket: "b", region: "us-east-1"}

      config = fn days ->
        Config.new(storage: %{blob_store: s3}, claim_check: %{bucket_expiry_days: days})
      end

      source = fn sinks, retry ->
        Ankusa.Source.new("acme.hook", sinks: sinks, retry: retry)
      end

      long = source.([@sqs], max_elapsed_ms: 10 * @day_ms)

      assert {:error, message} = ClaimCheck.check_retry_horizon(config.(40), long)
      assert message =~ "source acme.hook"
      assert message =~ "claim_check.bucket_expiry_days is 40"
      assert message =~ "retry.max_elapsed_ms"

      assert :ok = ClaimCheck.check_retry_horizon(config.(41), long)
      # no override: the global horizon, already checked at boot
      assert :ok = ClaimCheck.check_retry_horizon(config.(40), source.([@sqs], nil))
      # no claim-checking sink: nothing to expire
      assert :ok =
               ClaimCheck.check_retry_horizon(
                 config.(1),
                 source.([{Ankusa.Sink.Log, []}], max_elapsed_ms: 10 * @day_ms)
               )

      # undeclared bucket rule: boot warns, a write is not refused
      assert :ok = ClaimCheck.check_retry_horizon(config.(nil), long)
      # LocalFS claims have leases, not a bucket rule
      assert :ok =
               ClaimCheck.check_retry_horizon(
                 Config.new(claim_check: %{bucket_expiry_days: 1}),
                 long
               )
    end

    test "validate_stored_horizons!/2 refuses a stored source that outlives the bucket rule" do
      s3 = {S3, bucket: "b", region: "us-east-1"}
      config = Config.new(storage: %{blob_store: s3}, claim_check: %{bucket_expiry_days: 40})
      fine = Ankusa.Source.new("acme.fine", sinks: [@sqs])
      long = Ankusa.Source.new("acme.long", sinks: [@sqs], retry: [max_elapsed_ms: 10 * @day_ms])

      assert :ok = ClaimCheck.validate_stored_horizons!(config, [fine])

      assert_raise ArgumentError, ~r/source acme.long: its retry horizon \(10 days\)/, fn ->
        ClaimCheck.validate_stored_horizons!(config, [fine, long])
      end
    end

    @tag :capture_log
    test "an undeclared bucket expiry boots with a warning that names the minimum" do
      s3 = {S3, bucket: "b", region: "us-east-1"}

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert :ok =
                   ClaimCheck.validate_config!(
                     Config.new(roles: [:dispatch], storage: %{blob_store: s3})
                   )
        end)

      assert log =~ "claim_check.bucket_expiry_days is not declared"
      assert log =~ "no earlier than 32 days"
    end

    test "retention is judged against the claim stores, not the segment store" do
      s3 = {S3, bucket: "b", region: "us-east-1"}

      dedicated_local =
        Config.new(
          storage: %{blob_store: s3},
          claim_check: %{retention_days: 7, blob_stores: [{LocalFS, root: "/x"}]}
        )

      assert :ok = ClaimCheck.validate_config!(dedicated_local)

      dedicated_s3 = Config.new(claim_check: %{retention_days: 7, blob_stores: [s3]})

      assert_raise ArgumentError, ~r/bucket lifecycle rule/, fn ->
        ClaimCheck.validate_config!(dedicated_s3)
      end

      # one non-LocalFS store among several is enough to refuse
      mixed =
        Config.new(claim_check: %{retention_days: 7, blob_stores: [s3, {LocalFS, root: "/x"}]})

      assert_raise ArgumentError,
                   ~r/claim store is Ankusa.Gateway.BlobStore.S3 .* bucket lifecycle rule/,
                   fn ->
                     ClaimCheck.validate_config!(mixed)
                   end
    end

    test "rejects a malformed blob_stores, placement or key_layout" do
      for bad <- [[], {LocalFS, []}, [LocalFS], [{LocalFS, %{}}], [{"LocalFS", []}]] do
        assert_raise ArgumentError,
                     "claim_check.blob_stores must be nil or a non-empty list of {module, opts}, " <>
                       "got #{inspect(bad)}",
                     fn ->
                       ClaimCheck.validate_config!(Config.new(claim_check: %{blob_stores: bad}))
                     end
      end

      assert_raise ArgumentError,
                   "claim_check.placement must be :ordered or :hash, got :random",
                   fn ->
                     ClaimCheck.validate_config!(Config.new(claim_check: %{placement: :random}))
                   end

      assert_raise ArgumentError,
                   "claim_check.key_layout must be :flat or :sharded, got :hashed",
                   fn ->
                     ClaimCheck.validate_config!(Config.new(claim_check: %{key_layout: :hashed}))
                   end
    end

    test "ref_signing_keys: a list of strings of at least 16 bytes; the error never echoes one" do
      good = String.duplicate("k", 16)

      assert :ok =
               ClaimCheck.validate_config!(Config.new(claim_check: %{ref_signing_keys: [good]}))

      for bad <- [["short"], [good, 42], "not-a-list", [nil]] do
        error =
          assert_raise ArgumentError, ~r/ref_signing_keys must be a list of strings/, fn ->
            ClaimCheck.validate_config!(Config.new(claim_check: %{ref_signing_keys: bad}))
          end

        refute error.message =~ "short"
      end
    end

    test "accept_unsigned_refs: false needs a key, or no ref could be minted or accepted" do
      key = String.duplicate("k", 16)

      assert_raise ArgumentError, ~r/accept_unsigned_refs is false but .* is empty/, fn ->
        ClaimCheck.validate_config!(Config.new(claim_check: %{accept_unsigned_refs: false}))
      end

      assert :ok =
               ClaimCheck.validate_config!(
                 Config.new(claim_check: %{accept_unsigned_refs: false, ref_signing_keys: [key]})
               )
    end
  end

  test "the removed claim_check keys fail at Config.new/1" do
    for key <- [:api_tokens, :adapter, :max_bytes, :blob_store] do
      assert_raise ArgumentError, ~r/unknown Ankusa.Config key: claim_check.#{key}/, fn ->
        Config.new(claim_check: %{key => nil})
      end
    end
  end

  describe "the engine seam" do
    test "the :ankusa_gateway dependency is loaded here" do
      assert ClaimCheck.available?()
      assert [_ | _] = ClaimCheck.metrics(:default)
    end

    test "check_in/4 returns core's ref struct, and it redeems", %{inst: inst} do
      a = item("acme", "through the seam")

      assert {:ok, claims} = ClaimCheck.check_in(inst, "acme", [a])

      assert %{ref: %Ankusa.ClaimCheck.Ref{tenant_id: "acme", signature: nil}, sha256: sha256} =
               claims[a.id]

      assert sha256 == Base.encode16(:crypto.hash(:sha256, a.body), case: :lower)
      assert {:ok, "through the seam"} = redeem(inst, claims[a.id])
    end

    test "check_in_batch/2 returns core's ref struct too", %{inst: inst} do
      a = item("acme", "batched")

      assert %{} = results = ClaimCheck.check_in_batch(inst, [a])
      assert {:ok, %{ref: %Ankusa.ClaimCheck.Ref{tenant_id: "acme"}}} = results[a.id]
      assert ClaimCheck.check_in_batch(inst, []) == %{}
    end

    test "a claim written through Deliveries.claim_ops/3 reads back with core's ref struct", %{
      inst: inst
    } do
      a = item("acme", "leased")
      {:ok, claims} = ClaimCheck.check_in(inst, "acme", [a])

      # The `?k` row is `term_to_binary/1` of the claim, and the readers
      # (`Ankusa.Queue.Reclaim`, the sweeper) match `%Ankusa.ClaimCheck.Ref{}` on it.
      assert [{:put, :index, _claim_key, row}, {:put, :index, lease_key, <<0::64>>} | _counters] =
               Ankusa.Queue.Deliveries.claim_ops(7, 0, claims[a.id])

      assert %{ref: %Ankusa.ClaimCheck.Ref{} = ref, sha256: sha256} = :erlang.binary_to_term(row)
      assert ref == claims[a.id].ref
      assert lease_key == Ankusa.Queue.Deliveries.claim_lease_key(%{ref: ref}, 7)
      assert {:ok, "leased"} = ClaimCheck.redeem(inst, ref, sha256)
    end

    test "Ankusa.put_config/1 publishes the engine's config", %{inst: inst, config: config} do
      assert Ankusa.Gateway.ClaimCheck.config(inst).pack_max_bytes ==
               config.claim_check.pack_max_bytes

      Ankusa.put_config(%{config | claim_check: %{config.claim_check | pack_max_bytes: 4_096}})

      assert Ankusa.Gateway.ClaimCheck.config(inst).pack_max_bytes == 4_096
      assert Ankusa.Gateway.ClaimCheck.config(inst).instance == inst
    end

    test "stores/1 is the claim stores, or the segment store when none is named", %{
      config: config
    } do
      {mod, opts} = config.storage.blob_store
      assert ClaimCheck.stores(config) == [{0, mod, opts}]

      named = [{LocalFS, root: "/a"}, {S3, bucket: "b", region: "us-east-1"}]
      config = %{config | claim_check: %{config.claim_check | blob_stores: named}}

      assert ClaimCheck.stores(config) == [
               {0, LocalFS, [root: "/a"]},
               {1, S3, [bucket: "b", region: "us-east-1"]}
             ]
    end

    test "engine_fields/1 carries the engine's keys, with the segment store as the default", %{
      inst: inst,
      config: config
    } do
      fields = ClaimCheck.engine_fields(config)

      assert fields[:instance] == inst
      assert fields[:blob_stores] == [config.storage.blob_store]

      for key <- [:placement, :store_cooldown_ms, :key_layout, :pack_max_bytes, :read_retries] do
        assert fields[key] == Map.fetch!(config.claim_check, key)
      end

      # every key is one the engine's config knows
      assert %{instance: ^inst} = struct!(Ankusa.Gateway.ClaimCheck.Config, fields)
    end

    test "engine_fields/1 folds retention_days into ref_ttl_ms, and drops a malformed store", %{
      config: config
    } do
      ttl = fn changes ->
        config = %{config | claim_check: Map.merge(config.claim_check, changes)}
        ClaimCheck.engine_fields(config)[:ref_ttl_ms]
      end

      assert ttl.(%{retention_days: nil, ref_ttl_ms: nil}) == nil
      assert ttl.(%{retention_days: 2, ref_ttl_ms: nil}) == 2 * 86_400_000
      assert ttl.(%{retention_days: 2, ref_ttl_ms: 90_000}) == 90_000

      cc = %{config.claim_check | blob_stores: [{LocalFS, root: "/a"}, :not_a_store]}
      malformed = %{config | claim_check: cc}
      assert ClaimCheck.engine_fields(malformed)[:blob_stores] == [{LocalFS, [root: "/a"]}]
    end

    test "child_specs/1 is the engine's store process", %{inst: inst, config: config} do
      assert ClaimCheck.child_specs(config) == [
               {Ankusa.Gateway.ClaimCheck.Stores, [instance: inst]}
             ]
    end
  end
end
