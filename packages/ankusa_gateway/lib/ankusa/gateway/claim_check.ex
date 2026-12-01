defmodule Ankusa.Gateway.ClaimCheck do
  @moduledoc """
  Claim check: store payloads too large to ride inline in a message, and hand
  each one back by reference.

  A writer (`check_in/4`, `check_in_batch/3`) writes directly to the
  instance's claim stores (`Ankusa.Gateway.ClaimCheck.Stores`: one or more
  object stores, with failover between them), packing every claim of one call
  for one tenant into one object (`Ankusa.Gateway.ClaimCheck.Pack`), so one
  `PUT` covers many claims. Each claim gets an `Ankusa.Gateway.ClaimCheck.Ref`
  (a URN naming its tenant and claim id — and, with
  `claim_check.ref_signing_keys`, an expiry and an HMAC over both) and the
  sha256 of its bytes, which travel together as a `t:claim/0`.

  Readers either call `redeem/3` in-process, fetch
  `GET /v1/claims/<tenant>/<claim_id>` from the gateway (`Ankusa.Gateway`), or
  read the objects straight from the bucket.
  The gateway authenticates and authorizes every request (`gateway.auth`,
  `gateway.authz`) and holds the ref to `verify_ref/2`; `read/4`, `locate/4`
  and `read_bytes/5` below do neither, so code calling them has already
  decided who may read what.

  Objects are written once under a freshly minted id and never rewritten, so
  every read is safe to cache forever.

  The gateway checks what it serves against the pack's manifest
  (`gateway.claims.integrity_check: :manifest`, the default): see `digest/3`.

  The engine's settings are an `Ankusa.Gateway.ClaimCheck.Config` per
  instance, stored with `put_config/1` and read with `config/1`.

  Permanent errors (`:not_found`, `:integrity_mismatch`, `:invalid_ref`,
  `:invalid_tenant`, `:invalid_id`, `:unsigned_ref`, `:bad_signature`,
  `:ref_expired`, `:too_large`) mean retrying won't help — callers should dead-letter.
  `{:unavailable, reason}` is transient, and so is `:forbidden` (the object
  store refused this node's credential: a configuration fault to fix, not a
  reason to drop the claim).
  """

  alias Ankusa.Gateway.ClaimCheck.{Cache, Config, Pack, Reader, Ref, Stores}
  alias Ankusa.Gateway.Telemetry

  # ZIP without ZIP64 caps an archive at 65,534 entries (two are the index and
  # the manifest) and 4 GiB; a claim id's 16 position bits cap it at 65,536.
  # Packs split well inside both regardless of pack_max_bytes.
  @max_pack_claims 65_000
  @max_pack_bytes 0xFFFFFFFF - 16 * 1024 * 1024

  # How long a signed ref is good for when `claim_check.ref_ttl_ms` does not
  # say.
  @default_ref_ttl_ms 30 * 24 * 3_600_000

  @type item :: %{
          required(:id) => String.t(),
          required(:body) => binary(),
          optional(:tenant_id) => String.t(),
          optional(:content_type) => String.t() | nil,
          optional(:received_at) => integer() | nil
        }

  @type reason ::
          :invalid_ref
          | :invalid_tenant
          | :invalid_id
          | :not_found
          | :integrity_mismatch
          | :unsigned_ref
          | :bad_signature
          | :ref_expired
          | :forbidden
          | :too_large
          | {:unavailable, term()}

  @typedoc "A checked-in claim: its ref, and the lowercase hex sha256 of its bytes."
  @type claim :: %{ref: Ref.t(), sha256: String.t()}

  # Uploads are network-bound, so more than the scheduler count is fine; the
  # cap exists so one huge batch can't open an unbounded number of sockets.
  @upload_concurrency 16

  # A manifest row per claim: its ids, digest, JSON keys, and numbers. The
  # content type is added on top. Only used to size packs against the cap.
  @manifest_row_bytes 200

  # A pack's index is read this far on a miss, whatever the claim asked for:
  # the first 1 024 claims' rows (8 231 bytes), which is every claim of every
  # pack dispatch builds at `dispatch.batch` 128, so one read and one cache
  # entry locate them all.
  @index_read_bytes Pack.index_prefix_bytes(1023)

  # A pack id is 48 bits of time and 64 random bits, so a claim store already
  # holding an object under a new one is a reused id, not luck. `check_in/4`
  # mints a fresh id this many times before it gives up.
  @max_pack_attempts 3

  @doc """
  The claim engine's config for `instance`, as `put_config/1` stored it.
  Raises `ArgumentError` when none was stored.
  """
  @spec config(atom()) :: Config.t()
  def config(instance), do: :persistent_term.get(config_key(instance))

  @doc "The claim engine's config for `instance`, or `:error` when none was stored."
  @spec fetch_config(atom()) :: {:ok, Config.t()} | :error
  def fetch_config(instance) do
    case :persistent_term.get(config_key(instance), nil) do
      nil -> :error
      config -> {:ok, config}
    end
  end

  @doc """
  Store the claim engine's config for its `instance` in `:persistent_term`,
  where every check-in and read takes it from.
  """
  @spec put_config(Config.t()) :: :ok
  def put_config(%Config{instance: instance} = config),
    do: :persistent_term.put(config_key(instance), config)

  defp config_key(instance), do: {__MODULE__, :config, instance}

  @doc """
  Store `items` for one tenant as a single pack object, with one conditional
  `PUT` (`c:Ankusa.Gateway.BlobStore.put_if_absent/4`): a claim store that
  already holds an object under the pack's key refuses, and `check_in/4`
  writes the pack under a **fresh pack id** (at most 3 attempts), so a reused
  or colliding id can never overwrite claims that are already referenced. The
  refs it returns name the id the pack was written under.

  Returns a `t:claim/0` per item id once the write is durable in one of the
  claim stores (`Ankusa.Gateway.ClaimCheck.Stores.write/6`). The whole call,
  every store tried, every attempt and multipart part, and every pack-id
  retry, shares one deadline (`Ankusa.Gateway.ClaimCheck.Stores.write_deadline/1`,
  the largest claim store `op_deadline_ms`): past it the call returns an error
  rather than keep the caller and its connections busy. A store that throttles
  with a `Retry-After` that does not fit is `{:error, {:unavailable,
  {:throttled, seconds}}}` at once, for the caller's own backoff to schedule.
  Items that no single pack can hold (more than 65 000 claims, or about 4 GiB
  of them) are `{:error, :too_large}` before anything is built;
  `check_in_batch/3` splits its packs inside both limits. opts:

    * `:pack_id` — the first pack id tried (`Ankusa.Gateway.ClaimCheck.Ref.pack_id/2`);
      default a freshly minted one (`Ref.new_pack_id/0`: now plus 64 random bits).
    * `:around` — a `(meta, (-> result)) -> result` function the write runs
      through (a tracing span, say), `meta` being `%{tenant_id: tenant_id,
      claims: count, bytes: total_body_bytes}`; it returns what the function
      it was given returns. Default `fn _meta, fun -> fun.() end`.
  """
  @spec check_in(atom(), String.t(), [item()], keyword()) ::
          {:ok, %{String.t() => claim()}} | {:error, reason()}
  def check_in(instance, tenant_id, [_ | _] = items, opts \\ []) do
    around = Keyword.get(opts, :around, fn _meta, fun -> fun.() end)

    meta = %{
      tenant_id: tenant_id,
      claims: length(items),
      bytes: Enum.reduce(items, 0, &(byte_size(&1.body) + &2))
    }

    around.(meta, fn -> write_claims(instance, tenant_id, items, opts) end)
  end

  defp write_claims(instance, tenant_id, items, opts) do
    first_id = Keyword.get_lazy(opts, :pack_id, &Ref.new_pack_id/0)
    started = System.monotonic_time()

    {result, pack_id} =
      with :ok <- Ref.validate_tenant(tenant_id),
           :ok <- Ref.validate_pack_id(first_id),
           :ok <- fits(items) do
        config = config(instance)
        deadline = Stores.write_deadline(config)
        write_pack(instance, config, tenant_id, items, first_id, deadline, @max_pack_attempts)
      else
        {:error, _reason} = error -> {error, first_id}
      end

    Telemetry.emit(
      [:claim_check, :check_in],
      %{
        duration: System.monotonic_time() - started,
        size: Enum.reduce(items, 0, &(byte_size(&1.body) + &2)),
        claims: length(items)
      },
      %{
        instance: instance,
        tenant_id: tenant_id,
        pack_id: pack_id,
        result: result_tag(result),
        store: store(result)
      }
    )

    report_failure(instance, tenant_id, :check_in, result)

    case result do
      {:ok, claims, _store} -> {:ok, claims}
      {:error, _reason} = error -> error
    end
  end

  # One pack written under `pack_id`; on a collision, again under a fresh id.
  # Returns the result and the id it ended on.
  defp write_pack(instance, config, tenant_id, items, pack_id, deadline, attempts_left) do
    expires_at = ref_expires_at(config)

    claims =
      items
      |> Enum.with_index()
      |> Enum.map(fn {item, index} -> claim(item, Ref.claim_id(pack_id, index)) end)

    {data, _placements} = Pack.build(claims)
    key = Ref.object_key(tenant_id, pack_id, config.key_layout)

    case Stores.write(instance, config, pack_id, key, data, deadline: deadline) do
      {:ok, store} ->
        {{:ok, Map.new(claims, &{&1.id, checked_in(config, expires_at, tenant_id, &1)}), store},
         pack_id}

      {:error, :already_exists} ->
        Telemetry.emit([:claim_check, :pack_collision], %{}, %{
          instance: instance,
          tenant_id: tenant_id,
          pack_id: pack_id
        })

        cond do
          attempts_left <= 1 ->
            {{:error, {:unavailable, :pack_id_collision}}, pack_id}

          System.monotonic_time(:millisecond) >= deadline ->
            {{:error, {:unavailable, :deadline}}, pack_id}

          true ->
            write_pack(
              instance,
              config,
              tenant_id,
              items,
              Ref.new_pack_id(),
              deadline,
              attempts_left - 1
            )
        end

      {:error, _reason} = error ->
        {error, pack_id}
    end
  end

  @doc """
  Store many items, possibly for many tenants: group them by tenant, split each
  group into packs of at most `claim_check.pack_max_bytes`, and upload the
  packs concurrently. A body larger than the cap gets a pack of its own.

  Returns a result per item id. A failed pack fails only its own items: a store
  that raises, or an upload process that dies, is `{:error, {:unavailable,
  reason}}` for that pack's items and never takes the caller down. An item no
  pack can hold (over ZIP's 4 GiB) is `{:error, :too_large}`.

  `opts` go to each pack's `check_in/4` (`:around`), except `:pack_id`: every
  pack mints its own.
  """
  @spec check_in_batch(atom(), [item()], keyword()) ::
          %{String.t() => {:ok, claim()} | {:error, reason()}}
  def check_in_batch(instance, items, opts \\ [])

  def check_in_batch(_instance, [], _opts), do: %{}

  def check_in_batch(instance, items, opts) do
    %Config{pack_max_bytes: cap} = config(instance)
    opts = Keyword.delete(opts, :pack_id)

    splits =
      items
      |> Enum.group_by(& &1.tenant_id)
      |> Enum.map(fn {tenant_id, group} -> {tenant_id, split(group, cap)} end)

    packs = for {tenant_id, {chunks, _over}} <- splits, chunk <- chunks, do: {tenant_id, chunk}
    refused = for {_tenant_id, {_chunks, over}} <- splits, item <- over, do: item

    results = Map.new(refused, &{&1.id, {:error, :too_large}})

    packs
    |> upload(instance, opts)
    |> Enum.reduce(results, fn {pack, result}, acc ->
      Enum.reduce(pack, acc, fn item, acc ->
        Map.put(acc, item.id, item_result(result, item.id))
      end)
    end)
  end

  # Every pack's `{items, check_in/4's result}`. The uploads run unlinked under a
  # supervisor of this call's own, so one that dies (killed, or a crash past
  # `check_in/4`'s own guards) is that pack's `:unavailable` and not the
  # caller's exit.
  defp upload([], _instance, _opts), do: []

  defp upload(packs, instance, opts) do
    {:ok, sup} = Task.Supervisor.start_link()

    try do
      sup
      |> Task.Supervisor.async_stream_nolink(
        packs,
        fn {tenant_id, pack} -> check_in(instance, tenant_id, pack, opts) end,
        max_concurrency: @upload_concurrency,
        timeout: :infinity
      )
      |> Enum.zip(packs)
      |> Enum.map(fn
        {{:ok, result}, {_tenant_id, pack}} -> {pack, result}
        {{:exit, reason}, {_tenant_id, pack}} -> {pack, {:error, {:unavailable, reason}}}
      end)
    after
      # Unlinked first: stopping it must not signal a caller that traps exits.
      Process.unlink(sup)
      Supervisor.stop(sup)
    end
  end

  @doc """
  Check a ref against this node's policy, as the gateway does before it reads
  anything:

    * a v2 ref must carry a signature some `claim_check.ref_signing_keys` entry
      produced (`{:error, :bad_signature}` otherwise) and must not be past its
      expiry (`{:error, :ref_expired}`)
    * a v1 ref is `{:error, :unsigned_ref}` unless `claim_check.accept_unsigned_refs`
      is true (the default only while `ref_signing_keys` is empty)
  """
  @spec verify_ref(atom() | Config.t(), Ref.t()) ::
          :ok | {:error, :unsigned_ref | :bad_signature | :ref_expired}
  def verify_ref(%Config{} = config, %Ref{signature: nil}) do
    if accept_unsigned?(config), do: :ok, else: {:error, :unsigned_ref}
  end

  def verify_ref(%Config{ref_signing_keys: keys}, %Ref{} = ref),
    do: Ref.verify(ref, keys, System.system_time(:second))

  def verify_ref(instance, %Ref{} = ref), do: verify_ref(config(instance), ref)

  defp accept_unsigned?(%{accept_unsigned_refs: nil, ref_signing_keys: keys}), do: keys == []
  defp accept_unsigned?(%{accept_unsigned_refs: accept}), do: accept

  @doc """
  Redeem a ref (a `%Ref{}` or its URN) for its bytes and check them against
  `sha256`, the lowercase hex digest the queue message carried with the ref.
  Integrity is never trusted from the store. The ref is held to the node's
  policy first (`verify_ref/2`): a forged, expired or (when refused) unsigned
  ref reads nothing.
  """
  @spec redeem(atom(), Ref.t() | String.t(), String.t()) :: {:ok, binary()} | {:error, reason()}
  def redeem(instance, urn, sha256) when is_binary(urn) do
    with {:ok, ref} <- Ref.parse(urn), do: redeem(instance, ref, sha256)
  end

  def redeem(instance, %Ref{} = ref, sha256) do
    started = System.monotonic_time()
    opts = [deadline: deadline(instance)]

    result =
      with :ok <- verify_ref(instance, ref),
           {:ok, location} <- locate(instance, ref.tenant_id, ref.claim_id, opts) do
        read_verified(instance, location, sha256, opts)
      end

    size =
      case result do
        {:ok, bin} -> byte_size(bin)
        {:error, _} -> 0
      end

    Telemetry.emit(
      [:claim_check, :redeem],
      %{duration: System.monotonic_time() - started, size: size},
      %{
        instance: instance,
        tenant_id: ref.tenant_id,
        claim_id: ref.claim_id,
        result: result_tag(result)
      }
    )

    report_failure(instance, ref.tenant_id, :redeem, result)

    result
  end

  @typedoc """
  A located claim: its tenant, pack and index in the pack, the index of the
  claim store the pack was found in, its object key there, and the claim's
  offset and length in it; and how many claims the pack holds (`nil` if its
  index does not say) and the offset where its last claim ends, when the index
  bytes read have that row (`nil` otherwise); and the pack's digests when its
  cached entry already held them (`nil` otherwise: `digest/3` reads them).
  """
  @type location :: %{
          required(:tenant_id) => String.t(),
          required(:pack_id) => String.t(),
          required(:index) => non_neg_integer(),
          required(:store) => non_neg_integer(),
          required(:key) => String.t(),
          required(:offset) => non_neg_integer(),
          required(:length) => non_neg_integer(),
          required(:claims) => pos_integer() | nil,
          required(:claims_end) => non_neg_integer() | nil,
          optional(:digests) => binary() | nil
        }

  @doc """
  The `:deadline` of a read starting now: `claim_check.read_deadline_ms` from
  now, as an absolute `System.monotonic_time(:millisecond)`.
  """
  @spec deadline(atom() | Config.t()) :: integer()
  def deadline(%Config{read_deadline_ms: ms}), do: System.monotonic_time(:millisecond) + ms

  def deadline(instance), do: deadline(config(instance))

  @doc """
  Read a claim's bytes, with no digest check: `locate/4`, then `read_bytes/5`
  over the whole claim, both under one `:deadline` (default `deadline/1`). A
  claim id past the end of its pack's index, a missing pack, or a pack that
  ends before the claim does is `:not_found`.
  """
  @spec read(atom(), String.t(), String.t(), keyword()) :: {:ok, binary()} | {:error, reason()}
  def read(instance, tenant_id, claim_id, opts \\ []) do
    opts = Keyword.put_new_lazy(opts, :deadline, fn -> deadline(instance) end)

    with {:ok, location} <- locate(instance, tenant_id, claim_id, opts) do
      read_bytes(instance, location, 0, location.length, opts)
    end
  end

  @doc """
  Find a claim without reading it: its pack's index, from
  `Ankusa.Gateway.ClaimCheck.Cache`, else one ranged read of the index's first
  8 231 bytes (the first 1 024 claims' rows), or up to the claim's row when
  that is further, searching every claim store under both key layouts
  (`Ankusa.Gateway.ClaimCheck.Stores.read_range/6`). A claim id past the end of the
  index, or a pack no store has, is `:not_found`; a pack not found while some
  store could not answer is that store's error.

  On a gateway node the read goes through `Ankusa.Gateway.ClaimCheck.Reader`,
  and gives up with `{:unavailable, :deadline}` at `opts[:deadline]` (default
  `deadline/1`); elsewhere it goes straight to the store.
  """
  @spec locate(atom(), String.t(), String.t(), keyword()) ::
          {:ok, location()} | {:error, reason()}
  def locate(instance, tenant_id, claim_id, opts \\ []) do
    with :ok <- Ref.validate_tenant(tenant_id),
         {:ok, pack_id, index} <- Ref.locate(claim_id) do
      config = config(instance)
      deadline = Keyword.get_lazy(opts, :deadline, fn -> deadline(config) end)
      locate_in(instance, config, tenant_id, pack_id, index, deadline)
    end
  end

  # `read` is how far the cached (or fetched) index was asked for: when that
  # covers this claim's row, a shorter prefix means the pack ends before it.
  # A fetch this caller joined may have asked for less than it needs (only
  # for a claim past row 1 023): it fetches again.
  defp locate_in(instance, config, tenant_id, pack_id, index, deadline) do
    needed = Pack.index_prefix_bytes(index)

    case Cache.pack(instance, tenant_id, pack_id) do
      {:ok, %{read: read} = pack} when read >= needed ->
        Reader.emit_read(instance, :index, :cache, {:ok, pack}, pack.store, 0)
        located(pack, tenant_id, pack_id, index)

      _miss_or_short ->
        length = max(needed, @index_read_bytes)

        case fetch_index(instance, config, tenant_id, pack_id, length, deadline) do
          {:ok, %{read: read} = pack} when read >= needed ->
            located(pack, tenant_id, pack_id, index)

          {:ok, _shorter} ->
            locate_in(instance, config, tenant_id, pack_id, index, deadline)

          {:error, _reason} = error ->
            error
        end
    end
  end

  # The cache is filled inside the fetch, so a read that outlives its
  # caller's deadline still leaves the index for the retry. The closure reads
  # the config itself (a `persistent_term` read) rather than closing over it:
  # it is copied into the reader and its task, and queued there, and the
  # config carries every store's credentials.
  defp fetch_index(instance, config, tenant_id, pack_id, length, deadline) do
    keys = Ref.object_keys(tenant_id, pack_id, config.key_layout)

    fun = fn ->
      case Stores.read_range(instance, config(instance), pack_id, keys, 0, length) do
        {:ok, prefix, store, key} ->
          pack = %{store: store, key: key, prefix: prefix, read: length}
          Cache.put_pack(instance, tenant_id, pack_id, pack)
          {:ok, pack}

        {:error, _reason} = error ->
          error
      end
    end

    run(instance, {:index, tenant_id, pack_id}, Stores.home(config, pack_id), fun, deadline)
  end

  defp located(pack, tenant_id, pack_id, index) do
    case Pack.locate(pack.prefix, index) do
      {:ok, offset, length} ->
        {claims, claims_end} = extent(pack.prefix)

        {:ok,
         %{
           tenant_id: tenant_id,
           pack_id: pack_id,
           index: index,
           store: pack.store,
           key: pack.key,
           offset: offset,
           length: length,
           claims: claims,
           claims_end: claims_end,
           digests: Map.get(pack, :digests)
         }}

      :error ->
        {:error, :not_found}
    end
  end

  # How many claims the pack holds, and where its last one ends (where the
  # manifest's entry starts) when the index bytes read reach the last row.
  defp extent(prefix) do
    case Pack.count(prefix) do
      {:ok, claims} -> {claims, last_claim_end(prefix, claims)}
      :error -> {nil, nil}
    end
  end

  defp last_claim_end(prefix, claims) do
    case Pack.locate(prefix, claims - 1) do
      {:ok, offset, length} -> offset + length
      :error -> nil
    end
  end

  @doc """
  `length` bytes of a located claim, starting `first` bytes into it: from the
  whole claim in `Ankusa.Gateway.ClaimCheck.Cache` when it is there (a range of
  it too), else one ranged read, through `Ankusa.Gateway.ClaimCheck.Reader` on a
  gateway node (see `locate/4` for `opts[:deadline]`). A whole claim of at most
  `claim_check.read_cache_max_entry_bytes` is cached; a range is never inserted.
  The caller keeps the range inside the claim's `length`; a pack that ends before
  the range does is `:not_found`, and forgets the cached pack (it was swept).
  """
  @spec read_bytes(atom(), location(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, binary()} | {:error, reason()}
  def read_bytes(instance, location, first, length, opts \\ [])

  def read_bytes(_instance, _location, _first, 0, _opts), do: {:ok, <<>>}

  def read_bytes(instance, location, first, length, opts) do
    %{tenant_id: tenant_id, pack_id: pack_id, index: index} = location
    whole? = first == 0 and length == location.length

    # A cached body is the whole claim (`fetch_bytes/6` inserts only when it
    # holds `location.length` bytes) and the caller keeps the range inside
    # `location.length`, so a range of it needs no store read.
    case Cache.body(instance, tenant_id, pack_id, index) do
      {:ok, bin} ->
        part = if whole?, do: bin, else: binary_part(bin, first, length)
        Reader.emit_read(instance, :bytes, :cache, {:ok, part}, location.store, 0)
        {:ok, part}

      :error ->
        fetch_bytes(instance, location, first, length, whole?, opts)
    end
  end

  @doc """
  A located claim's whole bytes, checked against `sha256` (the lowercase hex
  digest the pack's manifest records, `digest/3`): `{:error, :integrity_mismatch}`
  when they hash to anything else. Bytes the cache holds that were already
  checked against this very digest are returned without hashing them again
  (`Ankusa.Gateway.ClaimCheck.Cache.mark_verified/6`); the memo is of one digest
  and never vouches for another. `opts` are `read_bytes/5`'s.
  """
  @spec read_verified(atom(), location(), String.t(), keyword()) ::
          {:ok, binary()} | {:error, reason()}
  def read_verified(instance, location, sha256, opts \\ []) do
    %{tenant_id: tenant_id, pack_id: pack_id, index: index} = location

    case Cache.verified_body(instance, tenant_id, pack_id, index) do
      {:ok, bin, ^sha256} ->
        Reader.emit_read(instance, :bytes, :cache, {:ok, bin}, location.store, 0)
        {:ok, bin}

      _unverified_or_miss ->
        with {:ok, bin} <- read_bytes(instance, location, 0, location.length, opts) do
          if sha256(bin) == sha256 do
            Cache.mark_verified(instance, tenant_id, pack_id, index, bin, sha256)
            {:ok, bin}
          else
            {:error, :integrity_mismatch}
          end
        end
    end
  end

  defp fetch_bytes(instance, location, first, length, whole?, opts) do
    %{tenant_id: tenant_id, pack_id: pack_id, index: index} = location
    config = config(instance)
    deadline = Keyword.get_lazy(opts, :deadline, fn -> deadline(config) end)
    cache? = whole? and length <= config.read_cache_max_entry_bytes

    key =
      if whole?,
        do: {:bytes, tenant_id, pack_id, index},
        else: {:range, tenant_id, pack_id, index, first, length}

    %{store: store, key: object_key, offset: offset} = location

    fun = fn ->
      case Stores.get_range(
             instance,
             config(instance),
             store,
             object_key,
             offset + first,
             length
           ) do
        {:ok, bin} when byte_size(bin) == length ->
          if cache?, do: Cache.put_body(instance, tenant_id, pack_id, index, bin)
          {:ok, bin}

        {:ok, _short} ->
          {:error, :not_found}

        {:error, _reason} = error ->
          error
      end
    end

    case run(instance, key, location.store, fun, deadline) do
      {:error, :not_found} = error ->
        Cache.forget_pack(instance, tenant_id, pack_id)
        error

      result ->
        result
    end
  end

  # The manifest's rows are about 250 bytes of JSON each: one ranged read of
  # the entry's header and this much more usually has all of it.
  @manifest_row_estimate 320
  @manifest_first_read_floor 2048
  @manifest_first_read_cap 4 * 1024 * 1024

  @doc """
  The lowercase hex sha256 of a located claim, as its pack's manifest records
  it (`gateway.claims.integrity_check: :manifest`, the gateway's check).

  The pack's digests come from `Ankusa.Gateway.ClaimCheck.Cache` (inside the pack's
  entry, so under `claim_check.read_cache_bytes` and aged with it), else from
  one ranged read of the manifest where the last claim ends (a second one for
  a manifest longer than the first guessed), shared by every concurrent caller
  through `Ankusa.Gateway.ClaimCheck.Reader` like any other read. A manifest that does
  not parse, or does not list exactly this pack's claims, is
  `{:error, :integrity_mismatch}`; a pack that ends before its manifest does is
  `:not_found`. `opts[:deadline]` is as for `locate/4`.
  """
  @spec digest(atom(), location(), keyword()) :: {:ok, String.t()} | {:error, reason()}
  def digest(instance, location, opts \\ [])

  # The location carries its pack's digests when `locate/4` found them in the
  # cached pack: no second read of the cache for the claim's own digest.
  def digest(instance, %{digests: digests} = location, _opts) when is_binary(digests) do
    Reader.emit_read(instance, :manifest, :cache, {:ok, digests}, location.store, 0)
    digest_at(digests, location.index)
  end

  def digest(instance, location, opts) do
    %{tenant_id: tenant_id, pack_id: pack_id, index: index} = location

    case Cache.digests(instance, tenant_id, pack_id) do
      {:ok, digests} ->
        Reader.emit_read(instance, :manifest, :cache, {:ok, digests}, location.store, 0)
        digest_at(digests, index)

      :error ->
        config = config(instance)
        deadline = Keyword.get_lazy(opts, :deadline, fn -> deadline(config) end)

        with {:ok, digests} <- fetch_digests(instance, config, location, deadline) do
          digest_at(digests, index)
        end
    end
  end

  defp digest_at(digests, index) do
    case Pack.digest(digests, index) do
      {:ok, digest} -> {:ok, Base.encode16(digest, case: :lower)}
      :error -> {:error, :integrity_mismatch}
    end
  end

  defp fetch_digests(_instance, _config, %{claims: nil}, _deadline),
    do: {:error, :integrity_mismatch}

  defp fetch_digests(instance, config, location, deadline) do
    %{tenant_id: tenant_id, pack_id: pack_id, claims: claims} = location

    with {:ok, claims_end} <- claims_end(instance, config, location, deadline) do
      fun = fn -> read_manifest(instance, location, claims_end, claims) end

      case run(instance, {:manifest, tenant_id, pack_id}, location.store, fun, deadline) do
        {:error, :not_found} = error ->
          Cache.forget_pack(instance, tenant_id, pack_id)
          error

        result ->
          result
      end
    end
  end

  # Where the last claim ends, which is where the manifest's entry starts: from
  # the located claim when its index read reached the last row, else the last
  # row's own location (a pack of more than 1 024 claims).
  defp claims_end(_instance, _config, %{claims_end: claims_end}, _deadline)
       when is_integer(claims_end),
       do: {:ok, claims_end}

  defp claims_end(instance, config, location, deadline) do
    %{tenant_id: tenant_id, pack_id: pack_id, claims: claims} = location

    case locate_in(instance, config, tenant_id, pack_id, claims - 1, deadline) do
      {:ok, %{claims_end: claims_end}} when is_integer(claims_end) -> {:ok, claims_end}
      {:ok, _no_end} -> {:error, :integrity_mismatch}
      {:error, _reason} = error -> error
    end
  end

  # Runs in the reader's task, so it fills the cache even if its callers gave
  # up. It reads the config itself, for the reason `fetch_index/6` does.
  defp read_manifest(instance, location, start, claims) do
    %{tenant_id: tenant_id, pack_id: pack_id, store: store, key: key} = location
    config = config(instance)
    header = Pack.manifest_header_bytes()

    first =
      header +
        min(
          max(claims * @manifest_row_estimate, @manifest_first_read_floor),
          @manifest_first_read_cap
        )

    with {:ok, bin} <- Stores.get_range(instance, config, store, key, start, first),
         {:ok, size} <- manifest_size(bin, header),
         {:ok, json} <- manifest_json(instance, config, location, start, bin, header, size),
         {:ok, digests} <- manifest_digests(json, pack_id, claims) do
      Cache.put_digests(instance, tenant_id, pack_id, digests)
      {:ok, digests}
    end
  end

  # Too few bytes for the header: the pack ends before its manifest.
  defp manifest_size(bin, header) when byte_size(bin) < header, do: {:error, :not_found}

  defp manifest_size(bin, _header) do
    case Pack.manifest_size(bin) do
      {:ok, size} -> {:ok, size}
      :error -> {:error, :integrity_mismatch}
    end
  end

  defp manifest_json(_instance, _config, _location, _start, bin, header, size)
       when byte_size(bin) >= header + size,
       do: {:ok, binary_part(bin, header, size)}

  defp manifest_json(instance, config, location, start, _bin, header, size) do
    case Stores.get_range(instance, config, location.store, location.key, start + header, size) do
      {:ok, json} when byte_size(json) == size -> {:ok, json}
      {:ok, _short} -> {:error, :not_found}
      {:error, _reason} = error -> error
    end
  end

  defp manifest_digests(json, pack_id, claims) do
    case Pack.digests(json, pack_id, claims) do
      {:ok, digests} -> {:ok, digests}
      :error -> {:error, :integrity_mismatch}
    end
  end

  # Through the reader when it runs (a gateway node), else straight to
  # the store: no limit, no coalescing, no deadline but the store's timeout.
  defp run(instance, key, store, fun, deadline) do
    case Ankusa.Gateway.whereis(instance, :claim_reader) do
      nil ->
        started = System.monotonic_time()
        result = fun.()
        duration = System.monotonic_time() - started
        Reader.emit_read(instance, elem(key, 0), :direct, result, store, duration)
        result

      _pid ->
        Reader.fetch(instance, key, store, fun, deadline)
    end
  end

  # ── internals ─────────────────────────────────────────────────────────────

  defp claim(item, claim_id) do
    %{
      claim_id: claim_id,
      id: item.id,
      body: item.body,
      sha256: sha256(item.body),
      content_type: Map.get(item, :content_type),
      received_at: Map.get(item, :received_at)
    }
  end

  # A v2 ref when `claim_check.ref_signing_keys` has a key (signed with the
  # first, expiring at `expires_at`), else a v1 ref.
  defp checked_in(config, expires_at, tenant_id, claim) do
    ref = %Ref{tenant_id: tenant_id, claim_id: claim.claim_id}

    case config.ref_signing_keys do
      [] -> %{ref: ref, sha256: claim.sha256}
      [key | _previous] -> %{ref: Ref.sign(ref, key, expires_at), sha256: claim.sha256}
    end
  end

  # The Unix second a ref minted now stops being served: `ref_ttl_ms` from now,
  # or 30 days when it is not set. Rounded up to the second, so a ref never
  # expires before its TTL.
  defp ref_expires_at(%Config{ref_ttl_ms: ref_ttl_ms}) do
    ttl_ms = ref_ttl_ms || @default_ref_ttl_ms
    div(System.system_time(:millisecond) + ttl_ms + 999, 1000)
  end

  @doc false
  # Greedy, order-preserving: start a new pack when the next item would push
  # this one past `cap` (or past what a ZIP can hold: `max_bytes`) or past the
  # claims a ZIP index holds. A single item bigger than `cap` still gets a
  # pack of its own; one that no pack `Pack.build/1` can write (its cost alone
  # is over `max_bytes`) is returned apart, for the caller to refuse. So every
  # pack this returns builds: the limits live here, and `Pack.build/1` raises
  # only for a caller that skipped them.
  @spec split([item()], pos_integer(), pos_integer()) :: {[[item()]], [item()]}
  def split(items, cap, max_bytes \\ @max_pack_bytes) do
    cap = min(cap, max_bytes)
    {fit, too_large} = Enum.split_with(items, &(cost(&1) <= max_bytes))

    {packs, current, _size, _count} =
      Enum.reduce(fit, {[], [], 0, 0}, fn item, {packs, current, size, count} ->
        cost = cost(item)

        if current != [] and (size + cost > cap or count == @max_pack_claims) do
          {[Enum.reverse(current) | packs], [item], cost, 1}
        else
          {packs, [item | current], size + cost, count + 1}
        end
      end)

    packs = if current == [], do: packs, else: [Enum.reverse(current) | packs]
    {Enum.reverse(packs), too_large}
  end

  # Whether `items` are one pack `Pack.build/1` can write: the claim count and
  # byte limits `split/3` keeps every batch pack inside.
  defp fits(items) do
    if length(items) <= @max_pack_claims and
         Enum.reduce(items, 0, &(cost(&1) + &2)) <= @max_pack_bytes,
       do: :ok,
       else: {:error, :too_large}
  end

  defp cost(item) do
    content_type = Map.get(item, :content_type) || ""

    byte_size(item.body) + Pack.entry_overhead() + byte_size(item.id) + @manifest_row_bytes +
      byte_size(content_type)
  end

  defp item_result({:ok, refs}, id), do: {:ok, Map.fetch!(refs, id)}
  defp item_result({:error, reason}, _id), do: {:error, reason}

  @doc false
  @spec sha256(binary()) :: String.t()
  def sha256(bin), do: Base.encode16(:crypto.hash(:sha256, bin), case: :lower)

  # `ankusa_claim_check_failures_total{op}`: a failure that is this node's or its
  # claim stores' to fix. A ref that is missing, expired or forged is the
  # caller's and is only on the operation's own `:result`.
  defp report_failure(instance, tenant_id, op, {:error, reason}) do
    if store_fault?(reason) do
      Telemetry.emit([:claim_check, :failure], %{}, %{
        instance: instance,
        op: op,
        tenant_id: tenant_id,
        reason: reason
      })
    end

    :ok
  end

  defp report_failure(_instance, _tenant_id, _op, _ok), do: :ok

  defp store_fault?(:forbidden), do: true
  defp store_fault?(:integrity_mismatch), do: true
  defp store_fault?({:unavailable, _reason}), do: true
  defp store_fault?(_other), do: false

  defp result_tag({:ok, _bin}), do: :ok
  defp result_tag({:ok, _claims, _store}), do: :ok
  defp result_tag({:error, reason}), do: reason

  defp store({:ok, _claims, store}), do: store
  defp store({:error, _reason}), do: nil
end
