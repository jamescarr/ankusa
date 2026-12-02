defmodule Ankusa.Gateway.ClaimCheck.Cache do
  @moduledoc """
  The claim gateway's memory of what it has read: pack indexes, pack digests
  and whole claim bodies, so a repeat read never reaches the object store.

  ## What is cached

    * a pack — the store and key it was found under, and its first bytes
      (`Ankusa.Gateway.ClaimCheck.Pack`'s index), with how many bytes were asked for
      (`read`), so a short prefix (a small pack) is told apart from one that
      was never asked for that far. Every later claim of the pack is located
      without a store read. Once the gateway has checked a claim of the pack
      (`gateway.claims.integrity_check: :manifest`) the entry also holds the
      sha256 of every claim in it, 32 bytes each, taken from the pack's
      manifest: the rest of the pack's claims are checked without a store
      read. Kept 10 minutes.
    * a claim's whole bytes, when they are at most
      `claim_check.read_cache_max_entry_bytes`; larger claims are served and
      never inserted, and a range of a cached claim is cut from its bytes
      (ranges are never inserted themselves). Once the gateway has checked the
      bytes against the pack's digest, the entry remembers which, so a repeat
      read hashes nothing. Kept 2 minutes.

  Packs and claims are written once and never rewritten, so an entry is never
  wrong while its pack exists. The only staleness is a pack swept by
  retention: a cached index answers `HEAD` `200` for up to 10 minutes after
  the sweep, a cached claim is served for up to 2, and a `GET` whose bytes
  read answers `:not_found` forgets the pack (`Ankusa.Gateway.ClaimCheck.read_bytes/5`).

  ## Memory

  `claim_check.read_cache_bytes` bounds what is held, counted as each entry's
  bytes plus a fixed per-entry overhead. The entries live in two generations,
  each an ETS table: inserts go to the newer one, and when it holds half the
  budget it becomes the older one and the previous older one is dropped whole.
  A hit in the older generation is copied into the newer one (and counted
  again), so an entry that keeps being read outlives the generation it was
  written in, up to its own TTL. Every 10 minutes the generations turn over
  regardless, so an idle cache empties within 20.

  An insert reserves its bytes before it lands, and one that finds the newer
  generation already full is dropped (the next read goes to the store), so a
  generation never holds more than half the budget plus the one entry that
  filled it; an entry larger than half the budget on its own is never
  inserted. The insert that fills a generation asks this process for the
  turnover, and this process also checks every second, in case that insert's
  caller died first; inserts dropped until the turnover is handled are what
  keeps the bound while it is pending.

  This cache can't use Nebulex. Nebulex bounds memory
  by `:ets.info(tab, :memory)`, which counts a binary longer than 64 bytes as
  the few words of its reference, never its bytes (a thousand cached 50 KiB
  claims measure about 140 KB), and every claim and pack index here is such a
  binary.

  Instance-scoped: this process registers under
  `Ankusa.Gateway.via(instance, :claim_cache)` and owns the tables. When it isn't
  running (no gateway on this node, or `read_cache_bytes: 0`) every lookup
  misses and every insert is dropped.
  """

  use GenServer

  @index_ttl :timer.minutes(10)
  @body_ttl :timer.minutes(2)
  @check_ms :timer.seconds(1)
  @turnover_ms :timer.minutes(10)
  # The ETS tuple, the key's strings, and the binary's own header, roughly.
  @entry_overhead 256

  @typedoc """
  A located pack: the claim store it was found in, its key there, its first
  bytes, and how many bytes were asked for (`prefix` is shorter only when the
  object is); `digests` once its manifest has been read
  (`Ankusa.Gateway.ClaimCheck.Pack.digests/3`).
  """
  @type pack :: %{
          required(:store) => non_neg_integer(),
          required(:key) => String.t(),
          required(:prefix) => binary(),
          required(:read) => pos_integer(),
          optional(:digests) => binary()
        }

  # ── process ─────────────────────────────────────────────────────────────────

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    GenServer.start_link(__MODULE__, instance, name: Ankusa.Gateway.via(instance, :claim_cache))
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: {__MODULE__, Keyword.fetch!(opts, :instance)}, start: {__MODULE__, :start_link, [opts]}}
  end

  @impl true
  def init(instance) do
    half = div(Ankusa.Gateway.ClaimCheck.config(instance).read_cache_bytes, 2)
    # `:protected`: only this process turns generations over; every reader
    # looks the current pair up here.
    :ets.new(table(instance), [:named_table, :protected, :set, read_concurrency: true])
    :ets.insert(table(instance), {:gens, generation(), nil, half})
    Process.send_after(self(), :turnover, @turnover_ms)
    Process.send_after(self(), :check, @check_ms)
    {:ok, %{instance: instance}}
  end

  @impl true
  def handle_cast({:turn_over, full}, state) do
    case gens(state.instance) do
      {^full, _older, _half} -> turn_over(state.instance)
      _already -> :ok
    end

    {:noreply, state}
  end

  @impl true
  def handle_info(:turnover, state) do
    turn_over(state.instance)
    Process.send_after(self(), :turnover, @turnover_ms)
    {:noreply, state}
  end

  # The insert that filled the newer generation asks for the turnover; if its
  # process died before it could, this notices within a second.
  def handle_info(:check, state) do
    case gens(state.instance) do
      {{_table, bytes}, _older, half} ->
        if :atomics.get(bytes, 1) >= half, do: turn_over(state.instance)
    end

    Process.send_after(self(), :check, @check_ms)
    {:noreply, state}
  end

  defp turn_over(instance) do
    {newer, older, half} = gens(instance)
    :ets.insert(table(instance), {:gens, generation(), newer, half})
    if older, do: :ets.delete(elem(older, 0))
    :ok
  end

  # A generation: its table, and the bytes inserted into it. `:public`: every
  # request process inserts itself.
  defp generation do
    table =
      :ets.new(:ankusa_gateway_claim_cache_gen, [
        :public,
        :set,
        read_concurrency: true,
        write_concurrency: true
      ])

    {table, :atomics.new(1, signed: false)}
  end

  # ── packs ───────────────────────────────────────────────────────────────────

  @doc "The cached pack `pack_id` of `tenant_id`, if any."
  @spec pack(atom(), String.t(), String.t()) :: {:ok, pack()} | :error
  def pack(instance, tenant_id, pack_id), do: get(instance, {:pack, tenant_id, pack_id})

  @doc "Cache a located pack, or do nothing if the cache isn't running."
  @spec put_pack(atom(), String.t(), String.t(), pack()) :: :ok
  def put_pack(instance, tenant_id, pack_id, pack) do
    pack = %{pack | prefix: own(pack.prefix)}
    weight = byte_size(pack.prefix) + byte_size(pack.key) + byte_size(Map.get(pack, :digests, ""))
    put(instance, {:pack, tenant_id, pack_id}, pack, weight, @index_ttl)
  end

  @doc """
  The sha256 of every claim of a cached pack
  (`Ankusa.Gateway.ClaimCheck.Pack.digests/3`), if known.
  """
  @spec digests(atom(), String.t(), String.t()) :: {:ok, binary()} | :error
  def digests(instance, tenant_id, pack_id) do
    case pack(instance, tenant_id, pack_id) do
      {:ok, %{digests: digests}} -> {:ok, digests}
      _none -> :error
    end
  end

  @doc """
  Add a pack's digests to its cached entry, counted against the same budget as
  the entry itself. Nothing happens when the pack is not cached (the next read
  of it reads the index again, and its manifest after it).
  """
  @spec put_digests(atom(), String.t(), String.t(), binary()) :: :ok
  def put_digests(instance, tenant_id, pack_id, digests) do
    case pack(instance, tenant_id, pack_id) do
      {:ok, pack} -> put_pack(instance, tenant_id, pack_id, Map.put(pack, :digests, digests))
      :error -> :ok
    end
  end

  @doc "Forget a pack (one that turned out to be gone), if it was cached."
  @spec forget_pack(atom(), String.t(), String.t()) :: :ok
  def forget_pack(instance, tenant_id, pack_id) do
    {{newer, _bytes}, older, _half} = gens(instance)
    key = {:pack, tenant_id, pack_id}
    # Older first: a read promoting the pack meanwhile re-checks the older
    # copy after its insert, so this order leaves it nothing to resurrect.
    if older, do: :ets.delete(elem(older, 0), key)
    :ets.delete(newer, key)
    :ok
  rescue
    # not running, or a generation dropped under us
    ArgumentError -> :ok
  end

  # ── bodies ──────────────────────────────────────────────────────────────────

  @doc "The cached whole bytes of the claim at `index` of pack `pack_id`, if any."
  @spec body(atom(), String.t(), String.t(), non_neg_integer()) :: {:ok, binary()} | :error
  def body(instance, tenant_id, pack_id, index) do
    case get(instance, {:body, tenant_id, pack_id, index}) do
      {:ok, {bin, _verified}} -> {:ok, bin}
      :error -> :error
    end
  end

  @doc """
  `body/4`, with the sha256 (lowercase hex) the bytes were last checked against
  (`mark_verified/6`), or `nil` when they have not been.
  """
  @spec verified_body(atom(), String.t(), String.t(), non_neg_integer()) ::
          {:ok, binary(), String.t() | nil} | :error
  def verified_body(instance, tenant_id, pack_id, index) do
    case get(instance, {:body, tenant_id, pack_id, index}) do
      {:ok, {bin, verified}} -> {:ok, bin, verified}
      :error -> :error
    end
  end

  @doc """
  Cache a claim's whole bytes, or do nothing if the cache isn't running. The
  caller keeps them under `claim_check.read_cache_max_entry_bytes`.
  """
  @spec put_body(atom(), String.t(), String.t(), non_neg_integer(), binary()) :: :ok
  def put_body(instance, tenant_id, pack_id, index, bin) do
    bin = own(bin)
    put(instance, {:body, tenant_id, pack_id, index}, {bin, nil}, byte_size(bin), @body_ttl)
  end

  @doc """
  Remember that the cached bytes of a claim hash to `sha256`, so a read that
  must check them against that digest hashes them once, not on every hit.

  `bin` is the body that was hashed. A generation's entry takes the digest only
  if it holds bytes equal to `bin`, and keeps the bytes it already owns: nothing
  is copied, so a claim too large to be cached (no entry) costs one lookup, and
  an entry never carries a digest for bytes other than its own. Does nothing
  when the claim is not cached (or the cache isn't running).
  """
  @spec mark_verified(
          atom(),
          String.t(),
          String.t(),
          non_neg_integer(),
          binary(),
          String.t()
        ) :: :ok
  def mark_verified(instance, tenant_id, pack_id, index, bin, sha256) do
    {{newer, _bytes}, older, _half} = gens(instance)
    key = {:body, tenant_id, pack_id, index}

    mark(newer, key, bin, sha256)
    if older, do: mark(elem(older, 0), key, bin, sha256)
    :ok
  rescue
    # not running, or a generation dropped under us
    ArgumentError -> :ok
  end

  # An entry replaced between the lookup and the update holds the same bytes
  # (packs are written once), so the pair stays consistent.
  defp mark(table, key, bin, sha256) do
    case :ets.lookup(table, key) do
      [{^key, {stored, _verified}, _expires, _weight}] when stored == bin ->
        :ets.update_element(table, key, {2, {stored, sha256}})

      _absent_or_other_bytes ->
        false
    end
  end

  @doc false
  # Bytes held across both generations, as the budget counts them (each
  # entry's bytes plus the overhead); 0 when the cache isn't running.
  @spec bytes(atom()) :: non_neg_integer()
  def bytes(instance) do
    {{_newer, newer_bytes}, older, _half} = gens(instance)
    :atomics.get(newer_bytes, 1) + if(older, do: :atomics.get(elem(older, 1), 1), else: 0)
  rescue
    ArgumentError -> 0
  end

  # A body from an HTTP adapter can be a slice of a larger buffer, and ETS
  # would keep the whole buffer alive: store, and count, only the bytes.
  defp own(bin) do
    if :binary.referenced_byte_size(bin) > byte_size(bin), do: :binary.copy(bin), else: bin
  end

  # ── tables ──────────────────────────────────────────────────────────────────

  # Entries are `{key, value, expires_at_ms, weight}`. An expired entry is a
  # miss; it goes when its generation does.
  defp get(instance, key) do
    {{newer, _bytes} = gen, older, half} = gens(instance)
    now = now_ms()

    case :ets.lookup(newer, key) do
      [{^key, value, expires, _weight}] when expires > now ->
        {:ok, value}

      [_expired] ->
        :error

      [] when older != nil ->
        older_table = elem(older, 0)

        case :ets.lookup(older_table, key) do
          [{^key, value, expires, _weight} = entry] when expires > now ->
            insert(instance, gen, entry, half)

            # A `forget_pack/3` that ran meanwhile deleted the older copy:
            # don't bring it back.
            case :ets.lookup(older_table, key) do
              [] ->
                :ets.delete(newer, key)
                :error

              _still ->
                {:ok, value}
            end

          _miss ->
            :error
        end

      [] ->
        :error
    end
  rescue
    ArgumentError -> :error
  end

  defp put(instance, key, value, weight, ttl) do
    {gen, _older, half} = gens(instance)
    insert(instance, gen, {key, value, now_ms() + ttl, weight + @entry_overhead}, half)
  rescue
    ArgumentError -> :ok
  end

  # The bytes are reserved first: a generation that already holds half the
  # budget takes nothing more (and gives the reservation back, so the count
  # is what the table holds), and only the insert that filled it asks for
  # the turnover, so one is asked for per generation. An entry no generation
  # can hold is never reserved.
  defp insert(_instance, _gen, {_key, _value, _expires, weight}, half) when weight > half, do: :ok

  defp insert(instance, {table, bytes} = gen, {_key, _value, _expires, weight} = entry, half) do
    total = :atomics.add_get(bytes, 1, weight)

    cond do
      total - weight >= half ->
        :atomics.sub(bytes, 1, weight)

      total >= half ->
        :ets.insert(table, entry)
        GenServer.cast(Ankusa.Gateway.via(instance, :claim_cache), {:turn_over, gen})

      true ->
        :ets.insert(table, entry)
    end

    :ok
  end

  # Raises `ArgumentError` when the cache isn't running.
  defp gens(instance) do
    [{:gens, newer, older, half}] = :ets.lookup(table(instance), :gens)
    {newer, older, half}
  end

  defp now_ms, do: System.monotonic_time(:millisecond)

  # The instance name is operator config: one atom per instance, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  defp table(instance), do: :"ankusa_gateway_claim_cache_#{instance}"
end
