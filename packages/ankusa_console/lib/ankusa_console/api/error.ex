defmodule AnkusaConsole.Api.Error do
  @moduledoc """
  What a request to a node answered when it did not succeed, or why it got no
  answer.

  | `kind` | When |
  | --- | --- |
  | `:unreachable` | no answer: a transport error, a timeout, no connection free in time |
  | `:unauthorized` | `401` |
  | `:forbidden` | `403`, with the `scope` the token lacks |
  | `:not_found` | `404` |
  | `:conflict` | `409` |
  | `:invalid` | `400` or `422`, or a refusal made without a request (`status` is `nil`) |
  | `:unavailable` | `5xx`, with `retry_after_s` from `retry-after` |
  | `:unexpected` | any other status, or a success whose body is not what the route answers |

  A node's error body is `{"error": "<code>", …}`: `code` is that string, and
  `message`, `field`, `scope`, `role`, `tenants`, `conflicting_id`,
  `max_routes`, `pending` and `inflight` are lifted from the body when the
  node sent them. Every error keeps the `node_id` it came from, the `status`
  and the decoded `body` (a body that is not JSON is kept as its first 2 048
  bytes). It never holds the token the request was sent under.

  `message/1` is the sentence a page shows; `not_sent?/1` says whether the
  request provably never reached the node, the one case a write may be tried
  again through another node.
  """

  @type kind ::
          :unreachable
          | :unauthorized
          | :forbidden
          | :not_found
          | :conflict
          | :invalid
          | :unavailable
          | :unexpected

  @type t :: %__MODULE__{
          kind: kind(),
          node_id: String.t() | nil,
          status: non_neg_integer() | nil,
          body: term(),
          code: String.t() | nil,
          message: String.t() | nil,
          field: String.t() | nil,
          scope: String.t() | nil,
          role: String.t() | nil,
          tenants: [String.t()] | nil,
          conflicting_id: String.t() | nil,
          max_routes: integer() | nil,
          pending: integer() | nil,
          inflight: integer() | nil,
          retry_after_s: non_neg_integer() | nil,
          reason: term()
        }

  @enforce_keys [:kind]
  defstruct [
    :kind,
    :node_id,
    :status,
    :body,
    :code,
    :message,
    :field,
    :scope,
    :role,
    :tenants,
    :conflicting_id,
    :max_routes,
    :pending,
    :inflight,
    :retry_after_s,
    :reason
  ]

  @max_raw_body 2_048

  @binary_fields ~w(message field scope role conflicting_id)a
  @integer_fields ~w(max_routes pending inflight)a

  # The transport reasons that mean no connection was ever made, so the node
  # cannot have seen the request; and the console's own: no connection of the
  # pool was free in time, or the node's route-management port is not known.
  @not_sent [
    :econnrefused,
    :nxdomain,
    :ehostunreach,
    :enetunreach,
    :pool_timeout,
    :no_routes_port
  ]

  @doc false
  @spec from_response(String.t() | nil, non_neg_integer(), map(), binary()) :: t()
  def from_response(node_id, status, headers, raw_body) do
    body = decode(raw_body)

    %__MODULE__{
      kind: kind(status),
      node_id: node_id,
      status: status,
      body: body,
      retry_after_s: retry_after(headers)
    }
    |> lift(body)
  end

  @doc false
  @spec unexpected(String.t() | nil, non_neg_integer(), binary()) :: t()
  def unexpected(node_id, status, raw_body),
    do: %__MODULE__{kind: :unexpected, node_id: node_id, status: status, body: decode(raw_body)}

  @doc false
  @spec unreachable(String.t() | nil, term()) :: t()
  def unreachable(node_id, reason),
    do: %__MODULE__{kind: :unreachable, node_id: node_id, reason: reason}

  @doc false
  @spec invalid(String.t(), String.t()) :: t()
  def invalid(code, message), do: %__MODULE__{kind: :invalid, code: code, message: message}

  @doc """
  Whether the request provably never reached the node: the connection was
  refused or never made, or no connection was free in time. A timeout or a
  closed connection is not: the node may have taken the request.
  """
  @spec not_sent?(t()) :: boolean()
  def not_sent?(%__MODULE__{kind: :unreachable, reason: reason}), do: reason in @not_sent
  def not_sent?(%__MODULE__{}), do: false

  @doc "The sentence a page shows for this error."
  @spec message(t()) :: String.t()
  def message(%__MODULE__{message: message}) when is_binary(message), do: message

  def message(%__MODULE__{code: "policy_conflict"}),
    do: "Another node changed this tenant at the same moment. Nothing was written; try again."

  def message(%__MODULE__{code: "policy_unreadable"} = error),
    do:
      "#{who(error)} cannot read this tenant's stored record whole. " <>
        "Write through another node, or upgrade it."

  def message(%__MODULE__{code: "audit_backlog", retry_after_s: nil} = error),
    do: "#{who(error)} refuses changes until its audit trail has room."

  def message(%__MODULE__{code: "audit_backlog", retry_after_s: seconds} = error),
    do: "#{who(error)} refuses changes until its audit trail has room (retry in #{seconds} s)."

  def message(%__MODULE__{code: "source_store_read_only"} = error),
    do: "Sources come from the config file on #{who(error)}; the API cannot change them."

  def message(%__MODULE__{code: "role_not_enabled", role: role} = error),
    do: "#{who(error)} does not run the #{role || "required"} role."

  def message(%__MODULE__{kind: :forbidden, scope: scope}) when is_binary(scope),
    do: "This token lacks #{scope}."

  def message(%__MODULE__{kind: :unauthorized}), do: "The fleet did not accept this token."
  def message(%__MODULE__{kind: :unreachable} = error), do: "#{who(error)} did not answer."
  def message(%__MODULE__{code: code}) when is_binary(code), do: code
  def message(%__MODULE__{status: status} = error), do: "#{who(error)} answered #{status}."

  defp who(%__MODULE__{node_id: nil}), do: "The node"
  defp who(%__MODULE__{node_id: node_id}), do: node_id

  defp kind(401), do: :unauthorized
  defp kind(403), do: :forbidden
  defp kind(404), do: :not_found
  defp kind(409), do: :conflict
  defp kind(status) when status in [400, 422], do: :invalid
  defp kind(status) when status in 500..599, do: :unavailable
  defp kind(_status), do: :unexpected

  defp decode(""), do: nil

  defp decode(raw) when is_binary(raw) do
    case JSON.decode(raw) do
      {:ok, decoded} ->
        decoded

      {:error, _reason} ->
        raw |> binary_part(0, min(byte_size(raw), @max_raw_body)) |> :binary.copy()
    end
  end

  defp lift(error, %{} = body) do
    error = %{error | code: binary(body["error"]), tenants: list(body["tenants"])}

    error =
      Enum.reduce(@binary_fields, error, fn field, acc ->
        Map.put(acc, field, binary(body[Atom.to_string(field)]))
      end)

    Enum.reduce(@integer_fields, error, fn field, acc ->
      Map.put(acc, field, integer(body[Atom.to_string(field)]))
    end)
  end

  defp lift(error, _body), do: error

  defp binary(value) when is_binary(value), do: value
  defp binary(_value), do: nil

  defp integer(value) when is_integer(value), do: value
  defp integer(_value), do: nil

  defp list(value) when is_list(value), do: Enum.filter(value, &is_binary/1)
  defp list(_value), do: nil

  defp retry_after(headers) do
    with [value | _] <- Map.get(headers, "retry-after", []),
         {seconds, ""} when seconds >= 0 <- Integer.parse(String.trim(value)) do
      seconds
    else
      _ -> nil
    end
  end
end
