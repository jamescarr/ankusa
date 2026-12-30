defmodule AnkusaConsoleWeb.AuthTest do
  use AnkusaConsoleWeb.ConnCase, async: true

  alias AnkusaConsole.{Credential, Sessions}
  alias AnkusaConsoleWeb.Auth

  defp browser(conn) do
    conn
    |> bypass_through(AnkusaConsoleWeb.Router, [:browser])
    |> get(~p"/")
  end

  describe "on_mount :require_operator" do
    test "assigns the session's operator and keeps the session id" do
      id = Sessions.create(Credential.operator("alice-operator-token"))

      assert {:cont, socket} =
               Auth.on_mount(:require_operator, %{}, %{"session_id" => id}, socket())

      assert %Credential{kind: :operator} = socket.assigns.operator
      assert socket.private[:session_id] == id
    end

    test "halts with a redirect to /sign-in without a live session" do
      for session <- [%{}, %{"session_id" => :crypto.strong_rand_bytes(32)}] do
        assert {:halt, socket} = Auth.on_mount(:require_operator, %{}, session, socket())
        assert {:redirect, %{to: "/sign-in"}} = socket.redirected
      end
    end
  end

  describe "token_refused/1" do
    test "on a request: the session is deleted and the operator sent to sign in",
         %{conn: conn} do
      conn = conn |> sign_in() |> browser()
      id = get_session(conn, "session_id")

      refused = Auth.token_refused(conn)

      assert refused.halted
      assert redirected_to(refused) == "/sign-in"

      assert Phoenix.Flash.get(refused.assigns.flash, :error) ==
               "The fleet no longer accepts this token."

      assert get_session(refused, "session_id") == nil
      assert Sessions.fetch(id) == nil
    end

    test "in a LiveView: the session is deleted and the operator sent to sign in" do
      id = Sessions.create(Credential.operator("alice-operator-token"))
      {:cont, socket} = Auth.on_mount(:require_operator, %{}, %{"session_id" => id}, socket())

      refused = Auth.token_refused(socket)

      assert {:redirect, %{to: "/sign-in"}} = refused.redirected
      assert refused.assigns.flash["error"] == "The fleet no longer accepts this token."
      assert Sessions.fetch(id) == nil
    end
  end

  test "sign_in/2 replaces the browser's earlier session", %{conn: conn} do
    conn = conn |> sign_in() |> browser()
    earlier = get_session(conn, "session_id")

    conn = Auth.sign_in(conn, Credential.operator("bob-readonly-token"))

    assert Sessions.fetch(earlier) == nil
    assert %{token: "bob-readonly-token"} = Sessions.fetch(get_session(conn, "session_id"))
    assert "operators:" <> _hash = get_session(conn, "live_socket_id")

    refute get_session(conn, "live_socket_id") =~
             Base.url_encode64(get_session(conn, "session_id"))
  end

  defp socket, do: %Phoenix.LiveView.Socket{assigns: %{__changed__: %{}, flash: %{}}}
end
