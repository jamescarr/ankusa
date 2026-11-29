defmodule Ankusa.Gateway.RequestContext do
  @moduledoc """
  Who is making a change, from where, and under which request: the part of an
  audit record (`Ankusa.Gateway.Sharing`) that the mutation itself does not
  know.

  Mounted as a plug after `Ankusa.Gateway.Authn` on the gateway's router, it
  builds the context from the authenticated `Ankusa.Gateway.Principal` (the
  `actor`), the peer address (`remote_ip`) and the caller's `X-Request-Id` (a
  fresh UUIDv7 when absent or not a plain token), assigns it to
  `conn.assigns.request_context`, and answers the request id in the
  `x-request-id` response header.

  `remote_ip` is the address the connection came from: the gateway sits behind
  no trusted-proxy list, so a forwarded header is never believed. An
  IPv4-mapped IPv6 peer address (`::ffff:1.2.3.4`, what a dual-stack listener
  reports for an IPv4 client) is rendered in its IPv4 form. `Plug.Conn`
  always carries the peer address, so there is no fallback.
  """

  @behaviour Plug

  import Bitwise

  alias Ankusa.Gateway.{Principal, UUIDv7}

  @enforce_keys [:actor]
  defstruct actor: "system", remote_ip: nil, request_id: nil

  @type t :: %__MODULE__{
          actor: String.t(),
          remote_ip: String.t() | nil,
          request_id: String.t() | nil
        }

  @max_request_id 128
  @request_id ~r/\A[A-Za-z0-9._:\-]+\z/

  @doc "The context carried by `conn`; the plug's one, or a system context."
  @spec from_conn(Plug.Conn.t()) :: t()
  def from_conn(%Plug.Conn{assigns: %{request_context: %__MODULE__{} = context}}), do: context
  def from_conn(%Plug.Conn{}), do: %__MODULE__{actor: "system"}

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(%Plug.Conn{} = conn, _opts) do
    request_id = request_id(conn)

    context = %__MODULE__{
      actor: actor(conn),
      remote_ip: remote_ip(conn),
      request_id: request_id
    }

    conn
    |> Plug.Conn.assign(:request_context, context)
    |> Plug.Conn.put_resp_header("x-request-id", request_id)
  end

  defp actor(%Plug.Conn{assigns: %{principal: %Principal{id: id}}}), do: id
  defp actor(%Plug.Conn{}), do: "anonymous"

  defp remote_ip(%Plug.Conn{remote_ip: ip}) do
    ip |> normalize_ip() |> :inet.ntoa() |> to_string()
  end

  # An IPv4-mapped IPv6 address is an IPv4 client; everything else stays as
  # the transport reported it.
  defp normalize_ip({0, 0, 0, 0, 0, 0xFFFF, hi, lo}),
    do: {hi >>> 8, hi &&& 0xFF, lo >>> 8, lo &&& 0xFF}

  defp normalize_ip(ip), do: ip

  defp request_id(conn) do
    case Plug.Conn.get_req_header(conn, "x-request-id") do
      [id] when byte_size(id) in 1..@max_request_id ->
        if Regex.match?(@request_id, id), do: id, else: UUIDv7.generate()

      _ ->
        UUIDv7.generate()
    end
  end
end
