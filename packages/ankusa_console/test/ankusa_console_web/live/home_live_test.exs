defmodule AnkusaConsoleWeb.HomeLiveTest do
  use AnkusaConsoleWeb.ConnCase, async: true

  import Phoenix.LiveViewTest

  alias AnkusaConsole.Credential

  @csp "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; " <>
         "frame-ancestors 'none'; base-uri 'self'; form-action 'self'"

  setup %{conn: conn}, do: {:ok, conn: sign_in(conn)}

  test "the page names the product once connected", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/")

    assert view |> element("h1") |> render() =~ "Ankusa console"
  end

  test "the page shows the operator's fingerprint, never the token, and Sign out",
       %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/")

    fingerprint = Credential.fingerprint("alice-operator-token")
    assert view |> element("#operator") |> render() =~ fingerprint
    assert has_element?(view, ~s|#operator a[href="/sign-out"][data-method="delete"]|)
    refute html =~ "alice-operator-token"
    refute render(view) =~ "alice-operator-token"
  end

  test "the page is served under a policy that allows no inline script", %{conn: conn} do
    conn = get(conn, ~p"/")
    html = html_response(conn, 200)

    assert get_resp_header(conn, "content-security-policy") == [@csp]

    document = LazyHTML.from_document(html)
    assert document |> LazyHTML.query("title") |> LazyHTML.text() == "Ankusa console"

    scripts = LazyHTML.query(document, "script")
    refute Enum.empty?(scripts)
    assert Enum.all?(LazyHTML.attribute(scripts, "src"), &(&1 not in [nil, ""]))
    assert Enum.count(LazyHTML.attribute(scripts, "src")) == Enum.count(scripts)
  end
end
