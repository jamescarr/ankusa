defmodule Ankusa.ClaimCheck.Ref do
  @moduledoc """
  A claim-check reference: one string that names a claim's bytes.

      urn:ankusa:claim:v1:<tenant>:<claim_id>
      urn:ankusa:claim:v2:<tenant>:<claim_id>:<exp_unix>:<signature>

    * `tenant` — `[A-Za-z0-9_-]{1,64}`; the same string in the URN, the gateway
      path, and the storage key, with no encoding anywhere
    * `claim_id` — a canonical (uppercase) `Ankusa.ULID`. Its first 48 bits
      are the pack's creation time and pick the pack's `dt=` folder; its next
      5 bits (the id's eleventh character) pick the pack's `shard=` folder
      under the `:sharded` layout; its last 16 bits are the claim's position
      in the pack. The pack's own id is the claim id with those 16 bits
      zeroed, so the ref locates the pack without an index lookup.
    * `exp_unix` (v2) — the Unix second after which the gateway refuses the
      ref (`410`), decimal, no leading zero.
    * `signature` (v2) — the unpadded base64url (43 characters) HMAC-SHA256,
      under one of `claim_check.ref_signing_keys`, of the URN up to and
      excluding the last colon: `urn:ankusa:claim:v2:<tenant>:<claim_id>:<exp_unix>`.

  A v1 ref is an unexpiring bearer string; v2 binds the tenant, the claim and
  an expiry to a key only the operator holds, so a leaked queue message stops
  granting reads when it expires and a guessed claim id grants nothing.

  This module is the struct a checked-in claim carries through the node (it is
  what a claim lease row stores, so its name and fields are fixed), its URN
  form, and the id arithmetic. Parsing, signing, verifying, the gateway path
  and the storage keys are the claim engine's, on its own struct of the same
  fields: `Ankusa.Gateway.ClaimCheck.Ref` in the optional `ankusa_gateway`
  package (`Ankusa.Gateway.ClaimCheck.Ref.parse/1` of `to_string/1` gives
  one).

  The digest isn't part of the ref: a queue message carries it next to the
  ref, as `sha256`, and the reader checks it.

  A ref maps to a gateway path by dropping the prefix:
  `GET /v1/claims/<tenant>/<claim_id>` for v1, and the same path with
  `?exp=<exp_unix>&sig=<signature>` for v2.
  """

  alias Ankusa.ULID

  @enforce_keys [:tenant_id, :claim_id]
  defstruct [:tenant_id, :claim_id, :expires_at, :signature]

  @type t :: %__MODULE__{
          tenant_id: String.t(),
          claim_id: String.t(),
          expires_at: pos_integer() | nil,
          signature: String.t() | nil
        }

  @prefix "urn:ankusa:claim:v1:"
  @prefix_v2 "urn:ankusa:claim:v2:"
  @claims_prefix "claims/"

  @doc "The fixed storage prefix every claim object lives under."
  @spec claims_prefix() :: String.t()
  def claims_prefix, do: @claims_prefix

  @doc "The URN form: v2 when the ref is signed, else v1."
  @spec to_string(t()) :: String.t()
  def to_string(%__MODULE__{tenant_id: tenant_id, claim_id: claim_id, signature: nil}),
    do: @prefix <> tenant_id <> ":" <> claim_id

  def to_string(%__MODULE__{} = ref),
    do: signing_input(ref) <> ":" <> ref.signature

  defp signing_input(%__MODULE__{tenant_id: tenant_id, claim_id: claim_id, expires_at: exp}),
    do: @prefix_v2 <> tenant_id <> ":" <> claim_id <> ":" <> Integer.to_string(exp)

  @doc "A fresh pack id, stamped with the current time."
  @spec new_pack_id() :: String.t()
  def new_pack_id,
    do: pack_id(System.system_time(:millisecond), :crypto.strong_rand_bytes(8))

  @doc """
  The pack id for a Unix millisecond timestamp and 64 bits of entropy: the
  timestamp, the entropy, and 16 zero bits that each claim's id fills with
  its position in the pack.
  """
  @spec pack_id(non_neg_integer(), <<_::64>>) :: String.t()
  def pack_id(ms, <<entropy::64>>) when is_integer(ms) and ms >= 0,
    do: ULID.encode(<<ms::48, entropy::64, 0::16>>)

  @doc "Split a claim id into its pack's id and its position in that pack."
  @spec locate(term()) :: {:ok, String.t(), non_neg_integer()} | {:error, :invalid_id}
  def locate(claim_id) do
    case ULID.decode(claim_id) do
      {:ok, <<pack::112, index::16>>} -> {:ok, ULID.encode(<<pack::112, 0::16>>), index}
      :error -> {:error, :invalid_id}
    end
  end

  @doc "`:ok` if `pack_id` is a ULID whose position bits are all zero."
  @spec validate_pack_id(term()) :: :ok | {:error, :invalid_id}
  def validate_pack_id(pack_id) do
    case ULID.decode(pack_id) do
      {:ok, <<_::112, 0::16>>} -> :ok
      _ -> {:error, :invalid_id}
    end
  end

  @doc "`:ok` if `tenant_id` is a valid tenant name: `[A-Za-z0-9_-]{1,64}`."
  @spec validate_tenant(term()) :: :ok | {:error, :invalid_tenant}
  def validate_tenant(tenant_id) when is_binary(tenant_id) and byte_size(tenant_id) in 1..64,
    do: if(tenant_bytes?(tenant_id), do: :ok, else: {:error, :invalid_tenant})

  def validate_tenant(_), do: {:error, :invalid_tenant}

  defp tenant_bytes?(<<c, rest::binary>>)
       when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?-,
       do: tenant_bytes?(rest)

  defp tenant_bytes?(<<>>), do: true
  defp tenant_bytes?(_), do: false

  @doc "Is `tenant_id` a valid tenant name?"
  @spec valid_tenant?(term()) :: boolean()
  def valid_tenant?(tenant_id), do: validate_tenant(tenant_id) == :ok

  defimpl String.Chars do
    def to_string(ref), do: Ankusa.ClaimCheck.Ref.to_string(ref)
  end
end
