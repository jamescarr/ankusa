defmodule AnkusaConsoleWeb.Plugs.SSLTest do
  # Swaps what every request of the endpoint goes through.
  use AnkusaConsoleWeb.ConnCase, async: false

  alias AnkusaConsole.Config
  alias AnkusaConsoleWeb.Plugs.SSL

  test "the app booted with the environment of config/test.exs" do
    config = Config.get()
    assert Enum.map(config.nodes, & &1.label) == ["a", "b"]
    assert config.port == 4006

    endpoint = AnkusaConsoleWeb.Endpoint

    assert Keyword.take(endpoint.config(:url), [:scheme, :host, :port]) ==
             [scheme: "http", host: "localhost", port: 4006]

    assert endpoint.config(:check_origin) == ["http://localhost:4006"]
    assert endpoint.config(:secret_key_base) == config.secret_key_base
    assert endpoint.config(:http)[:ip] == {127, 0, 0, 1}
  end

  test "with an http URL, a request for any host is served as it came", %{conn: conn} do
    conn = get(%{conn | host: "console.example.com"}, ~p"/health")

    assert conn.status == 200
    assert get_resp_header(conn, "strict-transport-security") == []
  end

  describe "with an https URL" do
    setup do
      booted = Config.get()
      SSL.configure(%{booted | url: URI.parse("https://console.example.com:8443")})
      on_exit(fn -> SSL.configure(booted) end)
    end

    test "a plain request for another host is redirected to the URL's host", %{conn: conn} do
      conn = get(%{conn | host: "10.0.0.7"}, "/health?probe=1")

      assert conn.status == 301

      assert get_resp_header(conn, "location") == [
               "https://console.example.com:8443/health?probe=1"
             ]
    end

    test "a request for 127.0.0.1 or localhost is not", %{conn: conn} do
      for host <- ["127.0.0.1", "localhost"] do
        assert get(%{conn | host: host}, ~p"/health").status == 200
      end
    end

    test "a request a proxy took over https is served with HSTS", %{conn: conn} do
      conn =
        %{conn | host: "console.example.com"}
        |> put_req_header("x-forwarded-proto", "https")
        |> get(~p"/health")

      assert conn.status == 200
      assert [hsts] = get_resp_header(conn, "strict-transport-security")
      assert hsts =~ "max-age="
    end
  end
end
