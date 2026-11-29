defmodule Ankusa.Gateway.ClaimCheck.Config do
  @moduledoc """
  The claim engine's settings for one instance: where packs go, how big they
  get, how reads are bounded and cached, and how refs are signed.

    * `blob_stores` — the claim stores, `[{module, opts}]`, in placement order
      (`Ankusa.Gateway.ClaimCheck.Stores`); may be empty when nothing writes
      or reads claims
    * `placement` — `:ordered` or `:hash`; `store_cooldown_ms` how long a
      failed store is skipped
    * `key_layout` — `:flat` or `:sharded` (`Ankusa.Gateway.ClaimCheck.Ref.object_key/3`)
    * `pack_max_bytes` — the size a batch splits its packs at
    * `read_deadline_ms`, `read_timeout_ms`, `read_retries` — one read's
      budget; `read_max_inflight`, `read_queue_max` — the per-store limit and
      queue of `Ankusa.Gateway.ClaimCheck.Reader`; `read_cache_bytes`,
      `read_cache_max_entry_bytes` — `Ankusa.Gateway.ClaimCheck.Cache`'s budget
    * `ref_signing_keys` — `[current | previous]`, each at least 16 bytes; a
      ref minted with a key is signed and expires `ref_ttl_ms` after it was
      minted (30 days when `nil`); `accept_unsigned_refs` — whether an unsigned
      ref is served (`nil`: only while there is no signing key)

  `new/2` validates; the struct is stored per instance with
  `Ankusa.Gateway.ClaimCheck.put_config/1`. Every message names the YAML key,
  `claim_check.<key>`.
  """

  defstruct instance: :default,
            blob_stores: [],
            placement: :ordered,
            store_cooldown_ms: 30_000,
            key_layout: :flat,
            pack_max_bytes: 16 * 1024 * 1024,
            read_deadline_ms: 5_000,
            read_timeout_ms: 3_000,
            read_retries: 1,
            read_max_inflight: 48,
            read_queue_max: 256,
            read_cache_bytes: 128 * 1024 * 1024,
            read_cache_max_entry_bytes: 1024 * 1024,
            ref_signing_keys: [],
            ref_ttl_ms: nil,
            accept_unsigned_refs: nil

  @type t :: %__MODULE__{
          instance: atom(),
          blob_stores: [{module(), keyword()}],
          placement: :ordered | :hash,
          store_cooldown_ms: pos_integer(),
          key_layout: :flat | :sharded,
          pack_max_bytes: pos_integer(),
          read_deadline_ms: pos_integer(),
          read_timeout_ms: pos_integer(),
          read_retries: non_neg_integer(),
          read_max_inflight: pos_integer(),
          read_queue_max: non_neg_integer(),
          read_cache_bytes: non_neg_integer(),
          read_cache_max_entry_bytes: pos_integer(),
          ref_signing_keys: [binary()],
          ref_ttl_ms: pos_integer() | nil,
          accept_unsigned_refs: boolean() | nil
        }

  @min_signing_key_bytes 16

  @positive [
    :store_cooldown_ms,
    :read_deadline_ms,
    :read_timeout_ms,
    :read_max_inflight,
    :read_cache_max_entry_bytes
  ]
  @non_negative [:read_retries, :read_queue_max, :read_cache_bytes]

  @doc """
  A validated config from a keyword list or map of the struct's keys; an
  unknown key raises. Raises `ArgumentError` naming `claim_check.<key>` for a
  value out of range. opts:

    * `:validate_stores` — check each of `blob_stores` with
      `Ankusa.Gateway.BlobStore.validate_store!/3` (default `true`); a caller
      that checks the stores itself, under its own keys, passes `false`
  """
  @spec new(keyword() | map(), keyword()) :: t()
  def new(opts \\ [], new_opts \\ [validate_stores: true])

  def new(opts, new_opts) when is_list(opts) or is_map(opts) do
    config = struct!(__MODULE__, opts)
    validate!(config, Keyword.get(new_opts, :validate_stores, true))
    config
  end

  defp validate!(config, validate_stores?) do
    validate_blob_stores!(config.blob_stores, validate_stores?)

    unless is_integer(config.pack_max_bytes) and config.pack_max_bytes > 0 do
      raise ArgumentError,
            "claim_check.pack_max_bytes must be a positive integer, got #{inspect(config.pack_max_bytes)}"
    end

    unless config.placement in [:ordered, :hash] do
      raise ArgumentError,
            "claim_check.placement must be :ordered or :hash, got #{inspect(config.placement)}"
    end

    unless config.key_layout in [:flat, :sharded] do
      raise ArgumentError,
            "claim_check.key_layout must be :flat or :sharded, got #{inspect(config.key_layout)}"
    end

    for key <- @positive, not pos_integer?(Map.fetch!(config, key)) do
      raise ArgumentError,
            "claim_check.#{key} must be a positive integer, got #{inspect(Map.fetch!(config, key))}"
    end

    for key <- @non_negative, not non_neg_integer?(Map.fetch!(config, key)) do
      raise ArgumentError,
            "claim_check.#{key} must be a non-negative integer, " <>
              "got #{inspect(Map.fetch!(config, key))}"
    end

    unless config.ref_ttl_ms == nil or pos_integer?(config.ref_ttl_ms) do
      raise ArgumentError,
            "claim_check.ref_ttl_ms must be nil or a positive integer, got #{inspect(config.ref_ttl_ms)}"
    end

    unless config.accept_unsigned_refs in [nil, true, false] do
      raise ArgumentError,
            "claim_check.accept_unsigned_refs must be nil or a boolean, " <>
              "got #{inspect(config.accept_unsigned_refs)}"
    end

    validate_refs!(config)
  end

  defp validate_blob_stores!(stores, validate_stores?) do
    unless is_list(stores) and
             Enum.all?(stores, &match?({mod, opts} when is_atom(mod) and is_list(opts), &1)) do
      raise ArgumentError,
            "claim_check.blob_stores must be a list of {module, opts}, got #{inspect(stores)}"
    end

    if validate_stores? do
      stores
      |> Enum.with_index()
      |> Enum.each(fn {{mod, opts}, i} ->
        Ankusa.Gateway.BlobStore.validate_store!(mod, opts, "claim_check.blob_stores[#{i}]")
      end)
    end

    :ok
  end

  defp validate_refs!(config) do
    keys = config.ref_signing_keys

    unless is_list(keys) and
             Enum.all?(keys, &(is_binary(&1) and byte_size(&1) >= @min_signing_key_bytes)) do
      raise ArgumentError,
            "claim_check.ref_signing_keys must be a list of strings of at least " <>
              "#{@min_signing_key_bytes} bytes, [current | previous], got " <>
              inspect(Enum.map(List.wrap(keys), &redacted_key/1))
    end

    if config.accept_unsigned_refs == false and keys == [] do
      raise ArgumentError,
            "claim_check.accept_unsigned_refs is false but claim_check.ref_signing_keys is " <>
              "empty: no ref could be minted or accepted"
    end

    :ok
  end

  defp redacted_key(key) when is_binary(key), do: "<#{byte_size(key)} bytes>"
  defp redacted_key(_other), do: "<not a string>"

  defp pos_integer?(value), do: is_integer(value) and value > 0
  defp non_neg_integer?(value), do: is_integer(value) and value >= 0
end
