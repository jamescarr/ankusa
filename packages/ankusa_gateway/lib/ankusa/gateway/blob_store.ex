defmodule Ankusa.Gateway.BlobStore do
  @moduledoc """
  The object-store behaviour: `PUT` whole immutable objects, range `GET` one
  record, `DELETE` for retention, `LIST` by prefix, plus the optional object
  operations the objects API needs. The local filesystem
  (`Ankusa.Gateway.BlobStore.LocalFS`) is the development store; S3, GCS, Azure
  Blob and OCI are drop-in adapters.

  Every callback takes the instance and the store's own options, so one module
  serves every store an operator configures: the claim engine's
  `claim_check.blob_stores` (`Ankusa.Gateway.ClaimCheck.Stores` writes and reads
  packs across them) and each space's store.

  ## Encryption at rest

  The object-store adapters take an `:sse` option
  (`Ankusa.Gateway.BlobStore.SSE`) that asks the provider to encrypt every object
  a `put/4` writes, with a KMS key or the provider's own. It is per store, so it
  covers every claim store and every space's store as each is configured.

  ## Transport

  The HTTP adapters share their transport options
  (`Ankusa.Gateway.BlobStore.Options`): one deadline per operation, jittered
  retries that honour `Retry-After` (`Ankusa.Gateway.BlobStore.Retry`), a breaker
  per bucket (`Ankusa.Gateway.BlobStore.Breaker`), multipart uploads above a
  size, integrity checksums (`Ankusa.Gateway.BlobStore.Checksum`) and a
  connection pool per endpoint (`Ankusa.Gateway.BlobStore.Pool`).
  """

  alias Ankusa.Gateway.BlobStore.{LocalFS, Options, SSE}

  @callback put(instance :: atom(), key :: String.t(), data :: iodata(), opts :: keyword()) ::
              :ok | {:error, term()}

  @doc """
  `put/4`, but only if no object exists under `key`: `{:error, :already_exists}`
  when one does, with that object left exactly as it was. The adapters use the
  store's own precondition (S3 and Azure `If-None-Match: *`, GCS
  `ifGenerationMatch=0`, OCI `if-none-match: *`), so the check and the write are
  one atomic request. `Ankusa.Gateway.ClaimCheck` writes every pack with it: a
  reused or colliding pack id then refuses instead of overwriting claims that
  are already referenced.

  An object that exists with exactly the bytes being written is `:ok`
  (`same_object/5`): a retried request whose first attempt landed is not a
  collision with another writer.
  """
  @callback put_if_absent(
              instance :: atom(),
              key :: String.t(),
              data :: iodata(),
              opts :: keyword()
            ) :: :ok | {:error, :already_exists} | {:error, term()}
  @callback get(instance :: atom(), key :: String.t(), opts :: keyword()) ::
              {:ok, binary()} | {:error, term()}
  @callback get_range(
              instance :: atom(),
              key :: String.t(),
              offset :: non_neg_integer(),
              length :: pos_integer(),
              opts :: keyword()
            ) :: {:ok, binary()} | {:error, term()}
  @callback delete(instance :: atom(), key :: String.t(), opts :: keyword()) :: :ok

  @doc """
  Every key under `prefix`, sorted, across all of the store's result pages. A
  page that fails fails the call: a partial listing is never presented as the
  whole.
  """
  @callback list(instance :: atom(), prefix :: String.t(), opts :: keyword()) ::
              {:ok, [String.t()]} | {:error, term()}

  # ── object operations (optional) ───────────────────────────────────────────
  #
  # What the objects API needs beyond immutable packs: metadata, versions,
  # conditions, one page of a listing. Per-call keys ride in `opts` beside the
  # store's own options:
  #
  #   * `get_object/3`: `:range` (`{first, last}`, inclusive), `:if`
  #     (`{:version, v}`), `:max_bytes` (a body past it is `{:error, :too_large}`);
  #   * `put_object/4`: `:content_type` (default `"application/octet-stream"`),
  #     `:metadata` (a string map), `:if` (`:absent | {:version, v}`);
  #   * `list_page/3`: `:cursor`, `:limit` (1..1000, default 1000), `:delimiter`
  #     (`nil | "/"`).
  #
  # `meta.size` is always the whole object's size (from `content-range` on a
  # ranged read); `version` is opaque, its surrounding double quotes stripped;
  # metadata names are lowercase. A missing key on `delete_object/3` is `:ok`.

  @typedoc "What `head_object/3` and `get_object/3` report about an object."
  @type object_meta :: %{
          size: non_neg_integer(),
          version: String.t(),
          content_type: String.t() | nil,
          last_modified: integer() | nil,
          metadata: %{String.t() => String.t()}
        }

  @typedoc "One page of `list_page/3`: keys with sizes, common prefixes, the next cursor."
  @type page :: %{
          objects: [%{key: String.t(), size: non_neg_integer()}],
          prefixes: [String.t()],
          next: String.t() | nil
        }

  @doc "The object's metadata, without its bytes."
  @callback head_object(instance :: atom(), key :: String.t(), opts :: keyword()) ::
              {:ok, object_meta()} | {:error, :not_found | term()}

  @doc "The object's metadata and bytes (or the `:range` of them)."
  @callback get_object(instance :: atom(), key :: String.t(), opts :: keyword()) ::
              {:ok, object_meta(), binary()}
              | {:error,
                 :not_found | :range_not_satisfiable | :version_mismatch | :too_large | term()}

  @doc "Write the object, under the `:if` condition when given; returns the new version."
  @callback put_object(
              instance :: atom(),
              key :: String.t(),
              data :: iodata(),
              opts :: keyword()
            ) ::
              {:ok, version :: String.t()}
              | {:error, :already_exists | :version_mismatch | term()}

  @doc "Delete the object; a missing one is `:ok`."
  @callback delete_object(instance :: atom(), key :: String.t(), opts :: keyword()) ::
              :ok | {:error, term()}

  @doc "One page of the keys under `prefix`, in key order."
  @callback list_page(instance :: atom(), prefix :: String.t(), opts :: keyword()) ::
              {:ok, page()} | {:error, term()}

  @optional_callbacks head_object: 3,
                      get_object: 3,
                      put_object: 4,
                      delete_object: 3,
                      list_page: 3

  @doc """
  Settle an `:already_exists`: `:ok` when `key` already holds exactly `data` (a
  conditional `PUT` that landed, whose answer was lost and which was then sent
  again, finds its own object), else `{:error, :already_exists}`. A store that
  cannot be read back is `{:error, :already_exists}` too: the caller mints a new
  key rather than assume.
  """
  @spec same_object(module(), atom(), String.t(), iodata(), keyword()) ::
          :ok | {:error, :already_exists}
  def same_object(mod, instance, key, data, opts) do
    expected = IO.iodata_to_binary(data)

    case mod.get(instance, key, opts) do
      {:ok, ^expected} -> :ok
      _other -> {:error, :already_exists}
    end
  end

  @doc """
  Check one configured store, named `where` in every error: its `:sse` option
  (`Ankusa.Gateway.BlobStore.SSE`), its transport options
  (`Ankusa.Gateway.BlobStore.Options`), and for
  `Ankusa.Gateway.BlobStore.LocalFS` a `root:` directory, which it has no
  default for. Raises `ArgumentError`.
  """
  @spec validate_store!(module(), keyword(), String.t()) :: :ok
  def validate_store!(mod, opts, where) when is_atom(mod) and is_list(opts) do
    SSE.validate!(mod, opts, where)
    Options.validate!(mod, opts, where)

    if mod == LocalFS do
      case Keyword.get(opts, :root) do
        root when is_binary(root) and root != "" ->
          :ok

        _missing ->
          raise ArgumentError,
                "#{where}: Ankusa.Gateway.BlobStore.LocalFS needs root: a directory"
      end
    end

    :ok
  end
end
