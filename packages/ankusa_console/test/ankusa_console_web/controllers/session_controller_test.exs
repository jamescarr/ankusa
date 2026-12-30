defmodule AnkusaConsoleWeb.SessionControllerTest do
  # Signs in against the test fleet, and shares the application's sessions,
  # its sign-in counts and its verification slots.
  use AnkusaConsoleWeb.ConnCase, async: false

  import ExUnit.CaptureLog
  import Phoenix.LiveViewTest, only: [live: 2]

  alias AnkusaConsole.{Config, Sessions}

  @alice "alice-operator-token"

  # Each test signs in from an address of its own: ten attempts a minute each.
  defp from_own_address(conn) do
    n = System.unique_integer([:positive])
    %{conn | remote_ip: {10, 77, rem(div(n, 256), 256), rem(n, 256)}}
  end

  setup %{conn: conn}, do: {:ok, conn: from_own_address(conn)}

  describe "GET /sign-in" do
    test "is a form with one password field", %{conn: conn} do
      html = conn |> get(~p"/sign-in") |> html_response(200)

      document = LazyHTML.from_document(html)
      [input] = document |> LazyHTML.query(~s|form#sign-in input[name="token"]|) |> Enum.to_list()
      assert LazyHTML.attribute(input, "type") == ["password"]
      assert LazyHTML.attribute(input, "value") in [[], [""]]
      refute html =~ ~s|id="sign-in-error"|
    end

    test "a signed-in operator is sent on to the console", %{conn: conn} do
      assert conn |> sign_in() |> get(~p"/sign-in") |> redirected_to() == "/"
    end
  end

  describe "POST /sign-in" do
    test "an operator token and a read-only one sign in, and the cookie holds no token",
         %{conn: conn} do
      for token <- [@alice, "bob-readonly-token"] do
        signed_in = post(conn, ~p"/sign-in", %{"token" => "  " <> token <> "\n"})

        assert redirected_to(signed_in) == "/"
        assert [cookie] = get_resp_header(signed_in, "set-cookie")
        refute cookie =~ token
        refute cookie =~ Base.encode64(token)

        session = get_session(signed_in)
        assert Map.keys(session) |> Enum.sort() == ["live_socket_id", "session_id"]
        refute inspect(session) =~ token
        assert %{token: ^token} = Sessions.fetch(session["session_id"])

        page = signed_in |> recycle() |> get(~p"/")
        assert html_response(page, 200) =~ "Ankusa console"
        refute page.resp_body =~ token
      end
    end

    test "a token limited to one tenant is refused with a sentence naming tenant:*",
         %{conn: conn} do
      conn = post(conn, ~p"/sign-in", %{"token" => "acme-tenant-token"})

      html = html_response(conn, 403)
      assert html =~ "tenant:*"
      assert html =~ ~s|id="sign-in-error"|
      refute html =~ "acme-tenant-token"
      assert get_session(conn, "session_id") == nil
    end

    test "a wrong token, a blank one or none is refused", %{conn: conn} do
      for params <- [%{"token" => "not-a-token"}, %{"token" => "  "}, %{}, %{"token" => ["x"]}] do
        html = conn |> post(~p"/sign-in", params) |> html_response(401)
        assert html =~ "The fleet did not accept this token."
      end
    end

    test "the eleventh attempt in a minute from one address is 429", %{conn: conn} do
      for _ <- 1..10,
          do: assert(conn |> post(~p"/sign-in", %{"token" => "nope"}) |> Map.get(:status) == 401)

      throttled = post(conn, ~p"/sign-in", %{"token" => @alice})
      assert html_response(throttled, 429) =~ "Too many sign-in attempts from this address."

      other = conn |> from_own_address() |> post(~p"/sign-in", %{"token" => @alice})
      assert redirected_to(other) == "/"
    end

    test "the token is filtered out of the log", %{conn: conn} do
      level = Logger.level()
      Logger.configure(level: :debug)
      on_exit(fn -> Logger.configure(level: level) end)

      log =
        capture_log([level: :debug], fn ->
          post(conn, ~p"/sign-in", %{"token" => @alice})
        end)

      assert log =~ "[FILTERED]"
      refute log =~ @alice
    end
  end

  describe "pages need a session" do
    test "without one, an unknown one or a deleted one, / redirects to /sign-in",
         %{conn: conn} do
      assert conn |> get(~p"/") |> redirected_to() == "/sign-in"

      unknown = init_test_session(conn, %{"session_id" => :crypto.strong_rand_bytes(32)})
      assert unknown |> get(~p"/") |> redirected_to() == "/sign-in"

      conn = sign_in(conn)
      Sessions.delete(get_session(conn, "session_id"))
      assert conn |> get(~p"/") |> redirected_to() == "/sign-in"
    end

    test "a LiveView without a session is redirected", %{conn: conn} do
      assert {:error, {:redirect, %{to: "/sign-in"}}} = live(conn, ~p"/")
    end
  end

  test "DELETE /sign-out ends the session", %{conn: conn} do
    conn = sign_in(conn)
    id = get_session(conn, "session_id")

    signed_out = delete(conn, ~p"/sign-out")
    assert redirected_to(signed_out) == "/sign-in"
    assert Sessions.fetch(id) == nil
    assert signed_out |> recycle() |> get(~p"/") |> redirected_to() == "/sign-in"
  end

  describe "with ANKUSA_CONSOLE_AUTH=none" do
    setup do
      booted = Config.get()
      Config.put(%{booted | auth: :none})
      on_exit(fn -> Config.put(booted) end)
    end

    test "pages are served without a session, and there is no sign-in", %{conn: conn} do
      assert conn |> get(~p"/") |> html_response(200) =~ "Ankusa console"
      refute conn |> get(~p"/") |> html_response(200) =~ "Sign out"
      assert conn |> get(~p"/sign-in") |> redirected_to() == "/"
      assert conn |> post(~p"/sign-in", %{"token" => @alice}) |> redirected_to() == "/"
    end
  end
end
