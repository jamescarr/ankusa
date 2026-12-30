defmodule AnkusaConsoleWeb.SessionController do
  @moduledoc """
  `GET /sign-in`, `POST /sign-in` and `DELETE /sign-out`.

  A sign-in is counted against the remote address first (ten a minute,
  `AnkusaConsole.Sessions.throttle/2`), then the token is checked against the
  fleet (`AnkusaConsole.Auth.verify/2`). A refusal renders the form again
  with its sentence: `401` for a token the fleet does not accept, `403` for
  one that lacks a scope or `tenant:*`, `503` when no node answered, `429`
  when too many attempts or verifications are under way. The token is never
  put back in the form. Under `ANKUSA_CONSOLE_AUTH=none` there is no sign-in:
  each of these redirects to `/`.
  """
  use AnkusaConsoleWeb, :controller

  alias AnkusaConsole.{Auth, Config, Sessions}
  alias AnkusaConsoleWeb.Auth, as: WebAuth

  @address_throttled "Too many sign-in attempts from this address. Try again in a minute."

  def new(conn, _params) do
    if signed_in?(conn),
      do: redirect(conn, to: ~p"/"),
      else: form(conn, 200, nil)
  end

  def create(conn, params) do
    if Config.get().auth == :none do
      redirect(conn, to: ~p"/")
    else
      sign_in(conn, token(params))
    end
  end

  def delete(conn, _params) do
    conn
    |> WebAuth.sign_out()
    |> redirect(to: ~p"/sign-in")
  end

  defp sign_in(conn, token) do
    with {:address, :ok} <- {:address, Sessions.throttle(conn.remote_ip)},
         {:ok, credential} <- Auth.verify(token) do
      conn
      |> WebAuth.sign_in(credential)
      |> redirect(to: ~p"/")
    else
      {:address, {:error, :throttled}} ->
        form(conn, 429, @address_throttled)

      {:error, reason} ->
        form(conn, status(reason), Auth.message(reason))
    end
  end

  defp signed_in?(conn), do: WebAuth.operator(get_session(conn, "session_id")) != nil

  defp token(%{"token" => token}) when is_binary(token), do: String.trim(token)
  defp token(_params), do: nil

  defp status(:invalid_token), do: 401
  defp status(:fleet_unreachable), do: 503
  defp status(:throttled), do: 429
  defp status(_scope_or_tenant), do: 403

  defp form(conn, status, error) do
    conn
    |> put_status(status)
    |> render(:new, page_title: "Sign in", error: error, form: Phoenix.Component.to_form(%{}))
  end
end
