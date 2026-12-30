defmodule AnkusaConsoleWeb.HealthControllerTest do
  use AnkusaConsoleWeb.ConnCase, async: true

  test "GET /health answers the status and version, without a session", %{conn: conn} do
    conn = get(conn, ~p"/health")

    assert conn.status == 200
    version = to_string(Application.spec(:ankusa_console, :vsn))
    assert conn.resp_body == ~s({"status":"ok","version":"#{version}"})
    assert get_resp_header(conn, "set-cookie") == []
  end
end
