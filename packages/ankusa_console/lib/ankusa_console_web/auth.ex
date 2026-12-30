defmodule AnkusaConsoleWeb.Auth do
  @moduledoc """
  Who is signed in, for a request and for a LiveView.

  The session cookie holds only `"session_id"`, the id of a session kept on
  the server (`AnkusaConsole.Sessions`), and `"live_socket_id"`, the topic a
  sign-out disconnects that session's LiveViews on. The operator is the
  session's credential; under `ANKUSA_CONSOLE_AUTH=none` there is no sign-in
  and the operator is the service credential.

    * As a plug, `plug AnkusaConsoleWeb.Auth, :require_operator` assigns
      `:operator`, or redirects to `/sign-in`.
    * As `on_mount {AnkusaConsoleWeb.Auth, :require_operator}` it does the
      same for a LiveView, whose socket also keeps the session id, so
      `token_refused/1` can end the session.

  `token_refused/1` is what a page does when a node answers `401` to a request
  made with the operator's token: the session is deleted and the operator is
  sent to `/sign-in` with "The fleet no longer accepts this token."
  """

  @behaviour Plug

  import Plug.Conn
  import Phoenix.Controller, only: [redirect: 2, put_flash: 3]

  alias AnkusaConsole.{Config, Credential, Sessions}

  @session_key "session_id"
  @refused "The fleet no longer accepts this token."

  @doc "The operator of a session id: the session's credential, or `nil`."
  @spec operator(term()) :: Credential.t() | nil
  def operator(session_id) do
    case Config.get() do
      %Config{auth: :none, service_token: token} -> Credential.service(token)
      %Config{auth: :token} -> Sessions.fetch(session_id)
    end
  end

  @impl Plug
  def init(:require_operator), do: :require_operator

  @impl Plug
  def call(conn, :require_operator) do
    case operator(get_session(conn, @session_key)) do
      nil -> conn |> redirect(to: "/sign-in") |> halt()
      credential -> assign(conn, :operator, credential)
    end
  end

  @doc false
  def on_mount(:require_operator, _params, session, socket) do
    id = session[@session_key]

    case operator(id) do
      nil ->
        {:halt, Phoenix.LiveView.redirect(socket, to: "/sign-in")}

      credential ->
        {:cont,
         socket
         |> Phoenix.LiveView.put_private(:session_id, id)
         |> Phoenix.Component.assign(:operator, credential)}
    end
  end

  @doc """
  Signs the operator in: a new server-side session (any earlier one of this
  browser deleted), and a renewed cookie that holds only its id.
  """
  @spec sign_in(Plug.Conn.t(), Credential.t()) :: Plug.Conn.t()
  def sign_in(conn, %Credential{} = credential) do
    Sessions.delete(get_session(conn, @session_key))
    id = Sessions.create(credential)

    conn
    |> configure_session(renew: true)
    |> clear_session()
    |> put_session(@session_key, id)
    |> put_session(:live_socket_id, live_socket_id(id))
  end

  @doc "Signs the operator out: the session deleted, its LiveViews disconnected."
  @spec sign_out(Plug.Conn.t()) :: Plug.Conn.t()
  def sign_out(conn) do
    end_session(conn)
    configure_session(conn, drop: true)
  end

  @doc """
  A node refused the operator's token: the session is deleted and the
  operator sent to `/sign-in`, which says so.
  """
  @spec token_refused(Plug.Conn.t()) :: Plug.Conn.t()
  @spec token_refused(Phoenix.LiveView.Socket.t()) :: Phoenix.LiveView.Socket.t()
  def token_refused(%Plug.Conn{} = conn) do
    end_session(conn)

    conn
    |> configure_session(renew: true)
    |> clear_session()
    |> put_flash(:error, @refused)
    |> redirect(to: "/sign-in")
    |> halt()
  end

  def token_refused(%Phoenix.LiveView.Socket{} = socket) do
    Sessions.delete(socket.private[:session_id])

    socket
    |> Phoenix.LiveView.put_flash(:error, @refused)
    |> Phoenix.LiveView.redirect(to: "/sign-in")
  end

  defp end_session(conn) do
    Sessions.delete(get_session(conn, @session_key))

    case get_session(conn, :live_socket_id) do
      nil -> :ok
      topic -> AnkusaConsoleWeb.Endpoint.broadcast(topic, "disconnect", %{})
    end
  end

  # Names the session without carrying its id.
  defp live_socket_id(id),
    do: "operators:" <> Base.url_encode64(:crypto.hash(:sha256, id), padding: false)
end
