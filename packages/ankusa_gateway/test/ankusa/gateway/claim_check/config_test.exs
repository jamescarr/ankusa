defmodule Ankusa.Gateway.ClaimCheck.ConfigTest do
  use ExUnit.Case, async: true

  alias Ankusa.Gateway.BlobStore.LocalFS
  alias Ankusa.Gateway.ClaimCheck.Config

  test "new/2 takes a keyword list or a map, and defaults every key" do
    assert Config.new() == %Config{}

    assert %Config{instance: :other, pack_max_bytes: 1_000} =
             Config.new(instance: :other, pack_max_bytes: 1_000)

    assert %Config{placement: :hash} = Config.new(%{placement: :hash})
    assert %Config{blob_stores: []} = Config.new(blob_stores: [])
  end

  test "an unknown key raises" do
    assert_raise KeyError, fn -> Config.new(retention_days: 7) end
  end

  test "rejects a non-positive pack_max_bytes" do
    for bad <- [0, -1, 1.5] do
      assert_raise ArgumentError, ~r/pack_max_bytes must be a positive integer/, fn ->
        Config.new(pack_max_bytes: bad)
      end
    end
  end

  test "rejects a malformed blob_stores, placement or key_layout" do
    for bad <- [nil, {LocalFS, []}, [LocalFS], [{LocalFS, %{}}], [{"LocalFS", []}]] do
      assert_raise ArgumentError,
                   "claim_check.blob_stores must be a list of {module, opts}, got #{inspect(bad)}",
                   fn -> Config.new(blob_stores: bad) end
    end

    assert_raise ArgumentError,
                 "claim_check.placement must be :ordered or :hash, got :random",
                 fn -> Config.new(placement: :random) end

    assert_raise ArgumentError,
                 "claim_check.key_layout must be :flat or :sharded, got :hashed",
                 fn -> Config.new(key_layout: :hashed) end
  end

  test "each claim store is checked under its index, unless validate_stores: false" do
    dir = System.tmp_dir!()

    assert %Config{} = Config.new(blob_stores: [{LocalFS, root: dir}])

    assert_raise ArgumentError,
                 "claim_check.blob_stores[1]: Ankusa.Gateway.BlobStore.LocalFS needs root: a directory",
                 fn -> Config.new(blob_stores: [{LocalFS, root: dir}, {LocalFS, []}]) end

    assert %Config{blob_stores: [{LocalFS, []}]} =
             Config.new([blob_stores: [{LocalFS, []}]], validate_stores: false)
  end

  test "ref_signing_keys: a list of strings of at least 16 bytes; the error never echoes one" do
    good = String.duplicate("k", 16)

    assert %Config{ref_signing_keys: [^good]} = Config.new(ref_signing_keys: [good])

    for bad <- [["short"], [good, 42], "not-a-list", [nil]] do
      error =
        assert_raise ArgumentError, ~r/ref_signing_keys must be a list of strings/, fn ->
          Config.new(ref_signing_keys: bad)
        end

      refute error.message =~ "short"
    end
  end

  test "accept_unsigned_refs: false needs a key, or no ref could be minted or accepted" do
    key = String.duplicate("k", 16)

    assert_raise ArgumentError, ~r/accept_unsigned_refs is false but .* is empty/, fn ->
      Config.new(accept_unsigned_refs: false)
    end

    assert %Config{accept_unsigned_refs: false} =
             Config.new(accept_unsigned_refs: false, ref_signing_keys: [key])
  end

  test "accept_unsigned_refs is nil or a boolean" do
    assert_raise ArgumentError,
                 "claim_check.accept_unsigned_refs must be nil or a boolean, got \"yes\"",
                 fn -> Config.new(accept_unsigned_refs: "yes") end
  end

  test "the read and cooldown settings must be positive integers" do
    for key <- [
          :store_cooldown_ms,
          :read_deadline_ms,
          :read_timeout_ms,
          :read_max_inflight,
          :read_cache_max_entry_bytes
        ],
        bad <- [0, -1, 1.5, nil] do
      assert_raise ArgumentError,
                   "claim_check.#{key} must be a positive integer, got #{inspect(bad)}",
                   fn -> Config.new([{key, bad}]) end
    end
  end

  test "read_retries, read_queue_max and read_cache_bytes may be zero, not negative" do
    for key <- [:read_retries, :read_queue_max, :read_cache_bytes] do
      assert %Config{} = Config.new([{key, 0}])

      for bad <- [-1, 1.5, nil] do
        assert_raise ArgumentError,
                     "claim_check.#{key} must be a non-negative integer, got #{inspect(bad)}",
                     fn -> Config.new([{key, bad}]) end
      end
    end
  end

  test "ref_ttl_ms is nil or a positive integer" do
    assert %Config{ref_ttl_ms: nil} = Config.new(ref_ttl_ms: nil)
    assert %Config{ref_ttl_ms: 1_000} = Config.new(ref_ttl_ms: 1_000)

    for bad <- [0, -1, "1000"] do
      assert_raise ArgumentError,
                   "claim_check.ref_ttl_ms must be nil or a positive integer, got #{inspect(bad)}",
                   fn -> Config.new(ref_ttl_ms: bad) end
    end
  end
end
