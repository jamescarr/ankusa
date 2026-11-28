defmodule Ankusa.ClaimCheck do
  @moduledoc """
  Claim check: store payloads too large to ride inline in a queue message, and
  hand each one back by reference.

  The engine that writes and reads claims is `Ankusa.Gateway.ClaimCheck`, in
  the optional `ankusa_gateway` package: it packs every claim a WAL read batch
  needs for one tenant into one object, so one `PUT` covers many claims, and
  writes it to the instance's claim stores with failover between them. This
  module is Ankusa's side of the feature: it hands the engine its settings
  (`publish/1`, from `claim_check` and `storage.blob_store`), starts the
  engine's store process under the instance (`child_specs/1`), runs check-ins
  inside a trace span, and owns the lease and retry policy (retention, the
  bucket-expiry rule, retry horizons).

  Ankusa's dispatch pipeline is the only writer. Each claim gets an
  `Ankusa.ClaimCheck.Ref` (a URN naming its tenant and claim id — and, with
  `claim_check.ref_signing_keys`, an expiry and an HMAC over both) and the
  sha256 of its bytes, which travel together as a `t:claim/0`.

  Readers either call `redeem/3` in-process, fetch
  `GET /v1/claims/<tenant>/<claim_id>` from the gateway (`Ankusa.Gateway`), or
  read the objects straight from the bucket.

  ## Without the dependency

  `available?/0` is false when `ankusa_gateway` is not among the application's
  dependencies. `check_in/4`, `check_in_batch/2` and `redeem/3` then answer
  `{:error, {:unavailable, :no_engine}}`: a body over a sink's
  `inline_max_bytes` fails its delivery (retried, then dead-lettered by the
  retry policy), and boot warns once when a configured source could need a
  claim. Add `{:ankusa_gateway, "~> 0.1"}` to the deps to turn claim checks on.

  Permanent errors (`:not_found`, `:integrity_mismatch`, `:invalid_ref`,
  `:invalid_tenant`, `:invalid_id`, `:unsigned_ref`, `:bad_signature`,
  `:ref_expired`, `:too_large`) mean retrying won't help — callers should dead-letter.
  `{:unavailable, reason}` is transient, and so is `:forbidden` (the object
  store refused this node's credential: a configuration fault to fix, not a
  reason to drop the claim).
  """

  # The product modules this one calls; absent without the optional
  # `ankusa_gateway` dependency, and every call is behind `available?/0`.
  @compile {:no_warn_undefined,
            [
              Ankusa.Gateway.ClaimCheck,
              Ankusa.Gateway.ClaimCheck.Config,
              Ankusa.Gateway.ClaimCheck.Metrics
            ]}

  require Logger

  alias Ankusa.ClaimCheck.Ref
  alias Ankusa.{Config, RetryPolicy, Sink, Trace}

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

  # The keys of `claim_check` the engine reads as they are. `blob_stores` and
  # `ref_ttl_ms` are derived (`engine_fields/1`).
  @engine_keys [
    :placement,
    :store_cooldown_ms,
    :key_layout,
    :pack_max_bytes,
    :read_deadline_ms,
    :read_timeout_ms,
    :read_retries,
    :read_max_inflight,
    :read_queue_max,
    :read_cache_bytes,
    :read_cache_max_entry_bytes,
    :ref_signing_keys,
    :accept_unsigned_refs
  ]

  @no_engine {:error, {:unavailable, :no_engine}}
  @day_ms 86_400_000

  # ── the engine ────────────────────────────────────────────────────────────

  @doc """
  Is the claim engine (`Ankusa.Gateway.ClaimCheck`, the optional
  `ankusa_gateway` dependency) part of this application?
  """
  @spec available?() :: boolean()
  def available?, do: Code.ensure_loaded?(Ankusa.Gateway.ClaimCheck)

  @doc """
  The claim stores of `config`, indexed in config order:
  `claim_check.blob_stores`, else the segment store (`storage.blob_store`).
  """
  @spec stores(Config.t()) :: [{index :: non_neg_integer(), module(), keyword()}]
  def stores(%Config{claim_check: cc, storage: storage}) do
    (cc.blob_stores || [storage.blob_store])
    |> Enum.with_index(fn {mod, opts}, index -> {index, mod, opts} end)
  end

  @doc """
  The engine's settings for `config`, as the fields of
  `Ankusa.Gateway.ClaimCheck.Config`: the instance, the claim stores
  (`stores/1`, without the index), the placement, layout, pack and read keys
  of `claim_check` as they are, and `ref_ttl_ms` falling back to the retention
  window (`claim_check.retention_days`) when that is set.
  """
  @spec engine_fields(Config.t()) :: keyword()
  def engine_fields(%Config{instance: instance, claim_check: cc, storage: storage}) do
    # A filtering comprehension: a malformed entry is `validate_config!/1`'s to
    # refuse, and never makes `publish/1` raise.
    blob_stores =
      for {mod, opts} <- List.wrap(Map.get(cc, :blob_stores) || [storage.blob_store]),
          do: {mod, opts}

    retention_days = Map.get(cc, :retention_days)
    ref_ttl_ms = Map.get(cc, :ref_ttl_ms) || (retention_days && retention_days * @day_ms)
    as_is = for key <- @engine_keys, {:ok, value} <- [Map.fetch(cc, key)], do: {key, value}

    [instance: instance, blob_stores: blob_stores, ref_ttl_ms: ref_ttl_ms] ++ as_is
  end

  @doc """
  Hand the engine its settings for `config`'s instance
  (`Ankusa.Gateway.ClaimCheck.put_config/1`). `Ankusa.put_config/1` calls it,
  so the engine's config is always a function of the instance's. Nothing is
  validated here (`validate_config!/1` does that at boot). `:ok` without the
  engine.
  """
  @spec publish(Config.t()) :: :ok
  def publish(%Config{} = config) do
    if available?() do
      Ankusa.Gateway.ClaimCheck.Config
      |> struct!(engine_fields(config))
      |> Ankusa.Gateway.ClaimCheck.put_config()
    else
      :ok
    end
  end

  @doc """
  The engine's children under an instance: the claim stores' write breakers
  (`Ankusa.Gateway.ClaimCheck.Stores`), an ETS table every claim writer shares
  — dispatch, the edge's direct-mode publish — so it starts before them. One
  small process, in every role; `[]` without the engine.
  """
  @spec child_specs(Config.t()) :: [Supervisor.child_spec() | {module(), keyword()}]
  def child_specs(%Config{instance: instance}) do
    if available?(),
      do: [{Ankusa.Gateway.ClaimCheck.Stores, [instance: instance]}],
      else: []
  end

  @doc """
  The engine's `Telemetry.Metrics` definitions for `instance`
  (`Ankusa.Gateway.ClaimCheck.Metrics.metrics/1`); `[]` without the engine.
  """
  @spec metrics(atom()) :: [Telemetry.Metrics.t()]
  def metrics(instance) do
    if available?(), do: Ankusa.Gateway.ClaimCheck.Metrics.metrics(instance), else: []
  end

  @doc """
  Store `items` for one tenant as a single pack object
  (`Ankusa.Gateway.ClaimCheck.check_in/4`, which documents the write, its
  deadline and its options), inside an `ankusa.claim_check` trace span.

  Returns a `t:claim/0` per item id once the write is durable in one of the
  claim stores. Items that no single pack can hold are `{:error, :too_large}`;
  `{:error, {:unavailable, :no_engine}}` without the engine. opts:

    * `:pack_id` — the first pack id tried (`Ankusa.ClaimCheck.Ref.pack_id/2`);
      default a freshly minted one (`Ankusa.ClaimCheck.Ref.new_pack_id/0`).
  """
  @spec check_in(atom(), String.t(), [item()], keyword()) ::
          {:ok, %{String.t() => claim()}} | {:error, reason()}
  def check_in(instance, tenant_id, [_ | _] = items, opts \\ []) do
    if available?() do
      opts = Keyword.put(opts, :around, &traced/2)

      with {:ok, claims} <-
             Ankusa.Gateway.ClaimCheck.check_in(instance, tenant_id, items, opts) do
        {:ok, Map.new(claims, fn {id, claim} -> {id, core_claim(claim)} end)}
      end
    else
      @no_engine
    end
  end

  @doc """
  Store many items, possibly for many tenants
  (`Ankusa.Gateway.ClaimCheck.check_in_batch/3`): grouped by tenant, split
  into packs of at most `claim_check.pack_max_bytes`, uploaded concurrently,
  each pack inside its own `ankusa.claim_check` trace span.

  Returns a result per item id. A failed pack fails only its own items, and
  never takes the caller down. Without the engine every item is
  `{:error, {:unavailable, :no_engine}}`.
  """
  @spec check_in_batch(atom(), [item()]) :: %{String.t() => {:ok, claim()} | {:error, reason()}}
  def check_in_batch(instance, items) do
    if available?() do
      instance
      |> Ankusa.Gateway.ClaimCheck.check_in_batch(items, around: &traced/2)
      |> Map.new(fn
        {id, {:ok, claim}} -> {id, {:ok, core_claim(claim)}}
        {id, {:error, _reason} = error} -> {id, error}
      end)
    else
      Map.new(items, &{&1.id, @no_engine})
    end
  end

  @doc """
  Redeem a ref (a `%Ref{}` or its URN) for its bytes and check them against
  `sha256`, the lowercase hex digest the queue message carried with the ref
  (`Ankusa.Gateway.ClaimCheck.redeem/3`). Integrity is never trusted from the
  store, and the ref is held to the node's policy first: a forged, expired or
  (when refused) unsigned ref reads nothing.
  `{:error, {:unavailable, :no_engine}}` without the engine.
  """
  @spec redeem(atom(), Ref.t() | String.t(), String.t()) :: {:ok, binary()} | {:error, reason()}
  def redeem(instance, %Ref{} = ref, sha256), do: redeem(instance, Ref.to_string(ref), sha256)

  def redeem(instance, urn, sha256) when is_binary(urn) do
    if available?(),
      do: Ankusa.Gateway.ClaimCheck.redeem(instance, urn, sha256),
      else: @no_engine
  end

  # The engine's claim with its ref as core's struct: the one a claim lease
  # row stores and every sink and queue function matches on.
  defp core_claim(%{ref: ref} = claim), do: %{claim | ref: struct!(Ref, Map.from_struct(ref))}

  # The span one pack write runs in (the engine's `:around` option).
  defp traced(meta, fun) do
    Trace.span(
      "ankusa.claim_check",
      [
        kind: :client,
        attributes: fn ->
          %{
            "ankusa.tenant_id" => to_string(meta.tenant_id),
            "ankusa.claims" => meta.claims,
            "ankusa.bytes" => meta.bytes
          }
        end
      ],
      fn ->
        result = fun.()
        with {:error, reason} <- result, do: Trace.error(error_label(reason))
        result
      end
    )
  end

  defp error_label(reason) when is_atom(reason), do: Atom.to_string(reason)

  defp error_label(reason) when is_tuple(reason) and is_atom(elem(reason, 0)),
    do: Atom.to_string(elem(reason, 0))

  defp error_label(_reason), do: "error"

  # ── policy ────────────────────────────────────────────────────────────────

  @doc """
  Validate `config.claim_check` at boot. Raises rather than surfacing a
  misconfiguration at runtime:

    * `claim_check.retention_days` must be `nil` or an integer >= 1, and
      `claim_check.sweep_interval_ms` an integer >= 1
    * `max_body_bytes` of 4 GiB or more: a pack can't hold a body that large
    * `claim_check.blob_stores` must be `nil` or a non-empty list of
      `{module, opts}`
    * `claim_check.retention_days` set with any non-`LocalFS` claim store (the
      sweeper only ever covers `LocalFS`; S3/GCS need a bucket lifecycle rule)
    * `claim_check.bucket_expiry_days` declared with an object-store claim store
      shorter than the longest a claim can be needed: the retry horizon (the
      instance's `dispatch.retry` `max_elapsed_ms`, 24 hours by default, or the
      longest `retry.max_elapsed_ms` of a configured source that uses the claim
      check) + `queue.dlq.retention_days` + `claim_check.redeem_grace_ms`, each
      rounded up to days. A bucket lifecycle rule cannot see claim leases, so
      the declared age is the real cutoff; undeclared, boot warns with the
      minimum. Sources written later are held to it too
      (`check_retry_horizon/2`)
    * the engine's own keys, checked by
      `Ankusa.Gateway.ClaimCheck.Config.new/2`: `claim_check.pack_max_bytes` a
      positive integer; `claim_check.placement` `:ordered` or `:hash`;
      `claim_check.key_layout` `:flat` or `:sharded`; the read limits in
      range; `claim_check.ref_signing_keys` a list of strings of at least 16
      bytes, and not empty while `claim_check.accept_unsigned_refs` is `false`.
      The stores themselves are `Ankusa.BlobStore.validate_config!/1`'s to check

  Without the engine (`available?/0`), `claim_check.blob_stores` being set
  raises, and a node that dispatches (or runs `wal: :none`) with a configured
  source whose sink has an inline limit logs one warning: its oversized bodies
  will fail delivery with `{:claim_check, {:unavailable, :no_engine}}`.
  """
  @spec validate_config!(Config.t()) :: :ok
  def validate_config!(%Config{claim_check: cc} = config) do
    unless cc.retention_days == nil or (is_integer(cc.retention_days) and cc.retention_days >= 1) do
      raise ArgumentError,
            "claim_check.retention_days must be nil or an integer >= 1, got #{inspect(cc.retention_days)}"
    end

    unless is_integer(cc.sweep_interval_ms) and cc.sweep_interval_ms >= 1 do
      raise ArgumentError,
            "claim_check.sweep_interval_ms must be a positive integer, got #{inspect(cc.sweep_interval_ms)}"
    end

    if config.max_body_bytes >= 0xFFFFFFFF do
      raise ArgumentError,
            "max_body_bytes must be under 4 GiB: a claim pack can't hold a larger body"
    end

    unless cc.blob_stores == nil or valid_stores?(cc.blob_stores) do
      raise ArgumentError,
            "claim_check.blob_stores must be nil or a non-empty list of {module, opts}, " <>
              "got #{inspect(cc.blob_stores)}"
    end

    modules = for {_index, mod, _opts} <- stores(config), do: mod

    case Enum.find(modules, &(not Ankusa.BlobStore.local_fs?(&1))) do
      store when store != nil and cc.retention_days != nil ->
        raise ArgumentError,
              "claim_check.retention_days is set but the claim store is #{inspect(store)} — " <>
                "the LocalFS sweeper doesn't cover it. Use a bucket lifecycle rule on the " <>
                "claims/ prefix instead, and leave retention_days nil."

      _ ->
        :ok
    end

    validate_bucket_expiry!(config, modules)

    validate_engine!(config)
  end

  # With the engine, its own constructor checks its keys (the stores are
  # `Ankusa.BlobStore.validate_config!/1`'s, under their own config keys).
  defp validate_engine!(%Config{claim_check: cc} = config) do
    cond do
      available?() ->
        _ = Ankusa.Gateway.ClaimCheck.Config.new(engine_fields(config), validate_stores: false)
        :ok

      cc.blob_stores != nil ->
        raise ArgumentError,
              "claim_check.blob_stores is set but the :ankusa_gateway dependency is not " <>
                "available: add {:ankusa_gateway, \"~> 0.1\"} to your deps"

      true ->
        warn_no_engine(config)
    end
  end

  # Sources can be added at runtime, so boot cannot refuse: it says what will
  # happen to the ones it can see.
  defp warn_no_engine(config) do
    if (Config.role?(config, :dispatch) or config.wal == :none) and
         Enum.any?(Ankusa.Queue.static_sources(config), fn {_id, source} ->
           uses_claims?(source)
         end) do
      Logger.warning(
        "[ankusa] claim checks are off (the :ankusa_gateway dependency is not available): " <>
          "a body over a sink's inline_max_bytes fails its delivery with " <>
          "{:claim_check, {:unavailable, :no_engine}}"
      )
    end

    :ok
  end

  # A bucket lifecycle rule expires claim objects by age and cannot see claim
  # leases, so for object-store claims the declared bucket age is the real
  # cutoff: it has to outlast a claim's longest need, or a hook that is still
  # retrying, dead-lettered or just delivered loses its body.
  defp validate_bucket_expiry!(config, modules) do
    %Config{claim_check: cc} = config

    if Enum.any?(modules, &(not Ankusa.BlobStore.local_fs?(&1))) do
      sources = for {_id, source} <- Ankusa.Queue.static_sources(config), do: source
      horizon_ms = retry_horizon_ms(config, sources)
      horizon_days = ceil_days(horizon_ms)
      grace_days = ceil_days(cc.redeem_grace_ms)
      needed = horizon_days + config.queue.dlq.retention_days + grace_days

      cond do
        cc.bucket_expiry_days == nil and Config.role?(config, :dispatch) ->
          Logger.warning(
            "[ankusa] claim packs are in an object store and claim_check.bucket_expiry_days " <>
              "is not declared: a bucket lifecycle rule cannot see claim leases, so it must " <>
              "expire claims/ objects no earlier than #{needed} days (retry horizon " <>
              "#{horizon_days} + queue.dlq.retention_days " <>
              "#{config.queue.dlq.retention_days} + redeem grace #{grace_days})"
          )

        cc.bucket_expiry_days != nil and cc.bucket_expiry_days < needed ->
          raise ArgumentError,
                "claim_check.bucket_expiry_days is #{cc.bucket_expiry_days} but a claim can be " <>
                  "needed for #{needed} days (retry horizon #{horizon_days} + " <>
                  "queue.dlq.retention_days #{config.queue.dlq.retention_days} + redeem grace " <>
                  "#{grace_days}): raise the bucket rule and this key, or lower the others"

        true ->
          :ok
      end
    end
  end

  defp ceil_days(ms), do: div(ms + @day_ms - 1, @day_ms)

  @doc """
  The longest, in milliseconds, a hook can keep retrying: the instance's
  `dispatch.retry` horizon (`max_elapsed_ms`), or a longer one of any of
  `sources` that routes to a sink using the claim check. The first term of how
  long a claim in an object store is needed (then `queue.dlq.retention_days` and
  `claim_check.redeem_grace_ms`); the 24-hour default is what the bucket rule
  has to outlast, not the 21 days the old 84-attempt policy was assumed to take.
  """
  @spec retry_horizon_ms(Config.t(), [Ankusa.Source.t()]) :: pos_integer()
  def retry_horizon_ms(%Config{dispatch: %{retry: retry}}, sources) do
    {_mod, opts} = retry

    Enum.reduce(sources, RetryPolicy.max_elapsed_ms(opts), fn source, longest ->
      if uses_claims?(source) do
        {_mod, source_opts} = RetryPolicy.for_source(retry, source.retry)
        max(longest, RetryPolicy.max_elapsed_ms(source_opts))
      else
        longest
      end
    end)
  end

  # Does any sink of the source declare an inline threshold, i.e. could a hook
  # of this source be checked in?
  defp uses_claims?(%Ankusa.Source{sinks: sinks}) do
    Enum.any?(sinks, fn {mod, opts} ->
      match?({:ok, max} when is_integer(max), Sink.inline_max_bytes(mod, opts))
    end)
  end

  @doc """
  Refuse a source whose retry horizon outlasts the bucket's lifecycle rule:
  `{:error, message}` when the source routes to a claim-checking sink, claims
  are in an object store, `claim_check.bucket_expiry_days` is declared, and
  `max(dispatch.retry horizon, the source's) + queue.dlq.retention_days +
  claim_check.redeem_grace_ms` (in days) exceeds it. A pack the rule deleted
  mid-retry would be a silent loss, so this runs on every source write
  (`Ankusa.SourceStore.put/6` answers `422 retry_exceeds_claim_expiry`) and
  over the stored sources at boot (`validate_stored_horizons!/2`).
  """
  @spec check_retry_horizon(Config.t(), Ankusa.Source.t()) :: :ok | {:error, String.t()}
  def check_retry_horizon(%Config{claim_check: cc} = config, %Ankusa.Source{} = source) do
    cond do
      cc.bucket_expiry_days == nil ->
        :ok

      Enum.all?(stores(config), fn {_index, mod, _opts} -> Ankusa.BlobStore.local_fs?(mod) end) ->
        :ok

      not uses_claims?(source) ->
        :ok

      true ->
        horizon_days = ceil_days(retry_horizon_ms(config, [source]))
        grace_days = ceil_days(cc.redeem_grace_ms)
        needed = horizon_days + config.queue.dlq.retention_days + grace_days

        if cc.bucket_expiry_days >= needed do
          :ok
        else
          {:error,
           "source #{source.id}: its retry horizon (#{horizon_days} days) makes a claim " <>
             "needed for #{needed} days (+ queue.dlq.retention_days " <>
             "#{config.queue.dlq.retention_days} + redeem grace #{grace_days}), but " <>
             "claim_check.bucket_expiry_days is #{cc.bucket_expiry_days}: the bucket rule " <>
             "would delete the pack mid-retry. Lower the source's retry.max_elapsed_ms, or " <>
             "raise the rule and claim_check.bucket_expiry_days"}
        end
    end
  end

  @doc """
  `check_retry_horizon/2` over the sources a writable store loaded at boot:
  raises `ArgumentError` naming the first source whose horizon outlasts the
  bucket rule, as `validate_config!/1` does for the configured ones.
  """
  @spec validate_stored_horizons!(Config.t(), [Ankusa.Source.t()]) :: :ok
  def validate_stored_horizons!(%Config{} = config, sources) do
    for source <- sources, {:error, message} <- [check_retry_horizon(config, source)] do
      raise ArgumentError, message
    end

    :ok
  end

  defp valid_stores?([_ | _] = stores),
    do: Enum.all?(stores, &match?({mod, opts} when is_atom(mod) and is_list(opts), &1))

  defp valid_stores?(_), do: false
end
