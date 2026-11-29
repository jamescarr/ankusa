defmodule Ankusa.BlobStoreTest do
  @moduledoc """
  Core's side of object storage: `Ankusa.BlobStore.LocalFS` (the store core
  ships), the `:segments`/`:backup` facade over an instance's config, and the
  seam to the object-store package (`pool_child_specs/1`, `validate_config!/1`).
  The cloud adapters and their transport are that package's, and tested there.
  """

  use ExUnit.Case, async: true

  alias Ankusa.{BlobStore, Config}
  alias Ankusa.BlobStore.LocalFS
  alias Ankusa.Gateway.BlobStore.{Azure, GCS, Options, Pool, S3}

  @s3 [
    bucket: "b",
    region: "us-east-1",
    endpoint: "http://localhost:4566",
    access_key_id: "test",
    secret_access_key: "test"
  ]

  @gcs [bucket: "b", endpoint: "http://gcs.test"]
  @azure [account_name: "acct", container: "cont", endpoint: "http://localhost:10000/acct"]

  defp tmp_dir(label) do
    dir = Path.join(System.tmp_dir!(), "ankusa_#{label}_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  # A config of its own instance, published, with `overrides` over the defaults.
  defp instance(overrides) do
    inst = Ankusa.TestHelpers.unique_instance()
    dir = Ankusa.TestHelpers.unique_data_dir(inst)
    on_exit(fn -> File.rm_rf(dir) end)

    config = Config.new([instance: inst, data_dir: dir, roles: []] ++ overrides)
    Ankusa.put_config(config)
    config
  end

  defp s3(endpoint, extra \\ []) do
    {S3,
     [
       bucket: "b",
       region: "us-east-1",
       endpoint: endpoint,
       access_key_id: "AKID",
       secret_access_key: "secret"
     ] ++ extra}
  end

  defp with_stores(config, storage_store, claim_stores, backup \\ %{}) do
    %{
      config
      | storage: %{config.storage | blob_store: storage_store},
        claim_check: Map.put(config.claim_check, :blob_stores, claim_stores),
        backup: Map.merge(config.backup, backup)
    }
  end

  defp pools(%{start: {Finch, :start_link, [opts]}}), do: opts[:pools]

  describe "Ankusa.BlobStore.LocalFS" do
    setup do
      %{opts: [root: tmp_dir("localfs")]}
    end

    test "put/4 then get/3 round-trips the bytes, iodata included", %{opts: opts} do
      assert :ok = LocalFS.put(:i, "seg/1-2", "hello", opts)
      assert {:ok, "hello"} = LocalFS.get(:i, "seg/1-2", opts)

      assert :ok = LocalFS.put(:i, "seg/3-4", ["io", [?d, "ata"]], opts)
      assert {:ok, "iodata"} = LocalFS.get(:i, "seg/3-4", opts)

      # a put replaces
      assert :ok = LocalFS.put(:i, "seg/1-2", "again", opts)
      assert {:ok, "again"} = LocalFS.get(:i, "seg/1-2", opts)
    end

    test "a missing key is :not_found", %{opts: opts} do
      assert {:error, :not_found} = LocalFS.get(:i, "seg/none", opts)
      assert {:error, :not_found} = LocalFS.get_range(:i, "seg/none", 0, 4, opts)
    end

    test "get_range/5 reads exactly the window, and past the end is :eof", %{opts: opts} do
      assert :ok = LocalFS.put(:i, "seg/digits", "0123456789", opts)

      assert {:ok, "2345"} = LocalFS.get_range(:i, "seg/digits", 2, 4, opts)
      assert {:ok, "89"} = LocalFS.get_range(:i, "seg/digits", 8, 100, opts)
      assert {:error, :eof} = LocalFS.get_range(:i, "seg/digits", 10, 4, opts)
    end

    test "put_if_absent/4 refuses to replace a file, and accepts the same bytes", %{opts: opts} do
      assert :ok = LocalFS.put_if_absent(:i, "claims/p", "first", opts)
      assert {:error, :already_exists} = LocalFS.put_if_absent(:i, "claims/p", "second", opts)

      assert :ok = LocalFS.put_if_absent(:i, "claims/p", "first", opts)
      assert {:ok, "first"} = LocalFS.get(:i, "claims/p", opts)
    end

    test "delete/3 removes the object, and a missing one is :ok", %{opts: opts} do
      assert :ok = LocalFS.put(:i, "seg/gone", "bye", opts)
      assert :ok = LocalFS.delete(:i, "seg/gone", opts)
      assert {:error, :not_found} = LocalFS.get(:i, "seg/gone", opts)
      assert :ok = LocalFS.delete(:i, "seg/gone", opts)
    end

    test "list/3 is every key under the prefix, sorted; a root that does not exist is empty",
         %{opts: opts} do
      assert {:ok, []} = LocalFS.list(:i, "", opts)

      for key <- ["seg/2", "seg/10", "seg/1", "claims/tenant=a/dt=2026-01-01/p", "top"] do
        assert :ok = LocalFS.put(:i, key, key, opts)
      end

      assert {:ok, ["seg/1", "seg/10", "seg/2"]} = LocalFS.list(:i, "seg/", opts)
      assert {:ok, ["seg/1", "seg/10"]} = LocalFS.list(:i, "seg/1", opts)

      assert {:ok, ["claims/tenant=a/dt=2026-01-01/p"]} =
               LocalFS.list(:i, "claims/tenant=a/", opts)

      assert {:ok, [_, _, _, _, _]} = LocalFS.list(:i, "", opts)
      assert {:ok, []} = LocalFS.list(:i, "nope/", opts)
    end

    test "root/2 is opts[:root], else the instance's segments directory" do
      config = instance([])

      assert LocalFS.root(config.instance, root: "/shared/claims") == "/shared/claims"
      assert LocalFS.root(config.instance, []) == Config.path(config, "segments")

      assert :ok = LocalFS.put(config.instance, "seg/1", "default root", [])
      assert File.read!(Path.join(Config.path(config, "segments"), "seg/1")) == "default root"
    end
  end

  describe "the :segments and :backup facade" do
    test ":segments is storage.blob_store; object_key/3 and list/3 apply storage.key_prefix" do
      root = tmp_dir("facade")
      store = {LocalFS, root: root}
      config = instance(storage: %{key_prefix: "node-a/", blob_store: store})
      inst = config.instance

      assert BlobStore.store(inst, :segments) == store
      assert BlobStore.object_key(inst, :segments, "seg/1-2") == "node-a/seg/1-2"

      # put/get/get_range/delete take the full key verbatim
      key = BlobStore.object_key(inst, :segments, "seg/1-2")
      assert :ok = BlobStore.put(inst, :segments, key, "0123456789")
      assert File.read!(Path.join(root, "node-a/seg/1-2")) == "0123456789"
      assert {:ok, "0123456789"} = BlobStore.get(inst, :segments, key)
      assert {:ok, "345"} = BlobStore.get_range(inst, :segments, key, 3, 3)

      # another node's objects in the same root are not this node's
      assert :ok = LocalFS.put(inst, "node-b/seg/1-2", "theirs", root: root)
      assert {:ok, ["node-a/seg/1-2"]} = BlobStore.list(inst, :segments, "seg/")

      assert {:error, :already_exists} = BlobStore.put_if_absent(inst, :segments, key, "other")
      assert :ok = BlobStore.put_if_absent(inst, :segments, key, "0123456789")

      assert :ok = BlobStore.delete(inst, :segments, key)
      assert {:error, :not_found} = BlobStore.get(inst, :segments, key)
    end

    test ":backup is the segment store until backup.blob_store names one, under the same prefix" do
      segments = {LocalFS, root: tmp_dir("facade_seg")}
      backups = {LocalFS, root: tmp_dir("facade_bak")}

      shared = instance(storage: %{key_prefix: "n/", blob_store: segments})
      assert BlobStore.store(shared.instance, :backup) == segments
      assert BlobStore.object_key(shared.instance, :backup, "backup/1") == "n/backup/1"
      assert BlobStore.secondary_config(shared) == nil

      own =
        instance(
          storage: %{key_prefix: "n/", blob_store: segments},
          backup: %{blob_store: backups, secondary: segments}
        )

      assert BlobStore.store(own.instance, :backup) == backups
      assert BlobStore.store(own.instance, :segments) == segments
      assert BlobStore.object_key(own.instance, :backup, "backup/1") == "n/backup/1"

      {mod, opts} = segments
      assert BlobStore.secondary_config(own) == {mod, opts, "n/"}

      assert :ok = BlobStore.put(own.instance, :backup, "n/backup/1", "sst")
      assert {:ok, ["n/backup/1"]} = BlobStore.list(own.instance, :backup, "backup/")
      assert {:ok, []} = BlobStore.list(own.instance, :segments, "backup/")
    end
  end

  describe "the seam to the object-store package" do
    test "gateway?/0 is true here, and local_fs?/1 knows both local stores" do
      assert BlobStore.gateway?()

      assert BlobStore.local_fs?(LocalFS)
      assert BlobStore.local_fs?(Ankusa.Gateway.BlobStore.LocalFS)
      refute BlobStore.local_fs?(S3)
      refute BlobStore.local_fs?(Ankusa.Test.CountingBlobStore)
    end
  end

  describe "pool_child_specs/1" do
    test "one pool per distinct endpoint, sized by the largest store that shares it" do
      config =
        with_stores(
          instance([]),
          s3("http://pool-a.test", pool_size: 7, pool_count: 2),
          [
            s3("http://pool-a.test", pool_size: 9),
            {GCS, bucket: "b", endpoint: "http://pool-b.test"},
            {LocalFS, []}
          ]
        )

      assert [a, b] = Enum.sort_by(BlobStore.pool_child_specs(config), &elem(&1.id, 2))
      assert a.id == {Pool, config.instance, "http://pool-a.test"}
      assert b.id == {Pool, config.instance, "http://pool-b.test"}

      assert %{default: pool_a} = pools(a)
      assert pool_a[:size] == 9
      assert pool_a[:count] == 2

      # The defaults, for the store that sets nothing.
      assert %{default: pool_b} = pools(b)
      assert pool_b[:size] == Options.default(:pool_size)
      assert pool_b[:count] == Options.default(:pool_count)
    end

    test "the backup store and its secondary get pools too" do
      config =
        with_stores(instance([]), {LocalFS, []}, nil, %{
          blob_store: s3("http://pool-backup.test"),
          secondary: {GCS, bucket: "b", endpoint: "http://pool-secondary.test"}
        })

      endpoints = for spec <- BlobStore.pool_child_specs(config), do: elem(spec.id, 2)
      assert Enum.sort(endpoints) == ["http://pool-backup.test", "http://pool-secondary.test"]
    end

    test "a store with its own transport (finch: or plug:) gets no pool; nor does LocalFS" do
      config =
        with_stores(
          instance([]),
          s3("http://pool-own.test", req_options: [finch: Some.Finch]),
          [s3("http://pool-plug.test", req_options: [plug: {Req.Test, __MODULE__}])]
        )

      assert BlobStore.pool_child_specs(config) == []
      assert BlobStore.pool_child_specs(instance([])) == []
    end

    test "an endpoint already pooled for the instance gets no second spec" do
      config = with_stores(instance([]), s3("http://pool-once.test"), nil)

      assert [spec] = BlobStore.pool_child_specs(config)
      start_supervised!(spec)
      assert BlobStore.pool_child_specs(config) == []
    end
  end

  describe "validate_config!/1" do
    defp storage(store), do: Config.new(storage: %{blob_store: store})

    test "accepts the defaults, every adapter's shapes, and a store it does not know" do
      assert :ok = BlobStore.validate_config!(Config.new())

      for store <- [
            {S3, @s3 ++ [sse: %{type: :aes256}]},
            {S3, @s3 ++ [sse: %{type: :kms, key_id: "arn:aws:kms:us-east-1:1:key/0"}]},
            {S3, @s3 ++ [sse: nil]},
            {GCS, @gcs ++ [sse: %{type: :kms, key_id: "projects/p/k"}]},
            {Azure, @azure ++ [sse: %{type: :kms, key_id: "scope"}]},
            {LocalFS, []},
            {LocalFS, [root: "/x", sse: nil]},
            {Ankusa.Gateway.BlobStore.LocalFS, [root: "/x"]},
            {SomeThirdPartyStore, [sse: :whatever_it_means]}
          ] do
        assert :ok = BlobStore.validate_config!(storage(store))
      end
    end

    test "a bad option names the key that holds it" do
      for {store, message} <- [
            {{S3, @s3 ++ [sse: %{type: :bogus}]},
             "storage.blob_store: sse type must be :aes256 or :kms, got :bogus"},
            {{GCS, @gcs ++ [sse: %{type: :kms}]},
             "storage.blob_store: sse type :kms needs a key_id on gcs"},
            {{S3, @s3 ++ [op_deadline_ms: 0]}, "storage.blob_store: op_deadline_ms"},
            {{LocalFS, [sse: %{type: :aes256}]},
             "storage.blob_store: sse is not supported by Ankusa.BlobStore.LocalFS"},
            {{Ankusa.Gateway.BlobStore.LocalFS, []},
             "storage.blob_store: Ankusa.Gateway.BlobStore.LocalFS needs root: a directory"}
          ] do
        error =
          assert_raise ArgumentError, fn -> BlobStore.validate_config!(storage(store)) end

        assert error.message =~ message
      end
    end

    test "a store of the object-store package that does not load names the dependency" do
      assert_raise ArgumentError,
                   "storage.blob_store: Ankusa.Gateway.BlobStore.NoSuchAdapter is not available: " <>
                     "add {:ankusa_gateway, \"~> 0.1\"} to your deps",
                   fn ->
                     BlobStore.validate_config!(
                       storage({Ankusa.Gateway.BlobStore.NoSuchAdapter, bucket: "b"})
                     )
                   end
    end

    test "the backup store, its secondary and every claim store are checked too" do
      bad_gcs = {GCS, @gcs ++ [sse: %{type: :kms}]}

      assert_raise ArgumentError,
                   ~r/backup.blob_store: sse type :kms needs a key_id on gcs/,
                   fn ->
                     BlobStore.validate_config!(Config.new(backup: %{blob_store: bad_gcs}))
                   end

      assert_raise ArgumentError,
                   ~r/backup.secondary: sse type :kms needs a key_id on gcs/,
                   fn ->
                     config = Config.new()
                     backup = Map.put(config.backup, :secondary, bad_gcs)
                     BlobStore.validate_config!(%{config | backup: backup})
                   end

      claims =
        Config.new(
          claim_check: %{blob_stores: [{S3, @s3}, {Azure, @azure ++ [sse: %{type: :kms}]}]}
        )

      assert_raise ArgumentError,
                   ~r/claim_check.blob_stores\[1\]: sse type :kms needs a key_id on azure/,
                   fn ->
                     BlobStore.validate_config!(claims)
                   end
    end
  end
end
