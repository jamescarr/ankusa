defmodule AnkusaConsoleWeb.ShellTest do
  # The shell reads the application's fleet tables and its "fleet" and
  # "alerts" topics, and one test suspends a tenant on the test fleet.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 4, admin: 5, fresh: 1, eventually: 2]

  alias AnkusaConsole.{Credential, Fleet}
  alias AnkusaConsole.Fleet.Snapshot
  alias AnkusaConsoleWeb.{Layouts, ShellLive}

  @token "alice-operator-token"

  @csp "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; " <>
         "frame-ancestors 'none'; base-uri 'self'; form-action 'self'"

  # Every address of the console: the page's title and the rail entry it marks.
  @pages [
    {"/", "Overview", "overview"},
    {"/nodes/a", "Node a", "overview"},
    {"/tenants", "Tenants", "tenants"},
    {"/tenants/acme", "acme", "tenants"},
    {"/routes", "Routes", "routes"},
    {"/sources", "Sources", "sources"},
    {"/dlq", "Dead letters", "dlq"},
    {"/replays", "Replays", "replays"},
    {"/quarantine", "Quarantine", "quarantine"},
    {"/activity", "Activity", "activity"}
  ]

  # The pages built so far; every other address is a placeholder until its
  # bullet builds it.
  @built [
    "/",
    "/nodes/a",
    "/tenants",
    "/tenants/acme",
    "/routes",
    "/sources",
    "/dlq",
    "/replays",
    "/quarantine",
    "/activity"
  ]

  @rail ~w(overview tenants routes sources dlq replays quarantine activity)
  @labels [
    "Overview",
    "Tenants",
    "Routes",
    "Sources",
    "Dead letters",
    "Replays",
    "Quarantine",
    "Activity"
  ]

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  defp shell(view), do: find_live_child(view, "shell")

  # Waits until the shell has handled what was sent to it, so its next render
  # is in the test's view of it.
  defp settle(shell) do
    _ = :sys.get_state(shell.pid)
    shell
  end

  defp texts(html, selector) do
    html
    |> LazyHTML.from_fragment()
    |> LazyHTML.query(selector)
    |> Enum.map(&(&1 |> LazyHTML.text() |> String.trim()))
  end

  defp attributes(html, selector, name) do
    html |> LazyHTML.from_fragment() |> LazyHTML.query(selector) |> LazyHTML.attribute(name)
  end

  describe "the pages" do
    test "each of the ten addresses renders inside the shell, the rail in one order and its entry marked",
         %{conn: conn} do
      conn = sign_in(conn)

      for {path, title, current} <- @pages do
        {:ok, view, _html} = live(conn, path)
        rail = view |> element("#rail nav") |> render()

        assert attributes(rail, "a[data-destination]", "data-destination") == @rail, path
        assert texts(rail, "a[data-destination]") == @labels, path

        assert attributes(rail, ~s|a[aria-current="page"]|, "data-destination") == [current],
               path

        assert view |> element("header h1") |> render() =~ title, path
        assert path in @built or has_element?(view, "main#main #placeholder"), path
        assert has_element?(shell(view), "#fleet-status"), path
        assert page_title(view) == "#{title} · Ankusa console", path
      end
    end

    test "the rail's destinations are the eight of DESIGN.md, in its order" do
      assert Enum.map(Layouts.destinations(), &Atom.to_string(&1.id)) == @rail
      assert Enum.map(Layouts.destinations(), & &1.label) == @labels
    end

    test "each of the ten addresses redirects to /sign-in without a session", %{conn: conn} do
      for {path, _title, _current} <- @pages do
        assert conn |> get(path) |> redirected_to() == "/sign-in", path
        assert {:error, {:redirect, %{to: "/sign-in"}}} = live(conn, path)
      end
    end

    test "the first render already carries the shell, under a policy that allows no inline script",
         %{conn: conn} do
      conn = conn |> sign_in() |> get(~p"/tenants")
      html = html_response(conn, 200)
      assert get_resp_header(conn, "content-security-policy") == [@csp]

      document = LazyHTML.from_document(html)
      refute document |> LazyHTML.query("#rail #fleet-status") |> Enum.empty?()
      assert document |> LazyHTML.query("title") |> LazyHTML.text() == "Tenants · Ankusa console"

      scripts = LazyHTML.query(document, "script")
      sources = LazyHTML.attribute(scripts, "src")
      assert Enum.count(sources) == Enum.count(scripts)
      assert [theme, app] = sources
      assert theme =~ ~r"^/assets/js/theme\.js"
      assert app =~ ~r"^/assets/js/app\.js"

      # The theme is applied before the first paint: theme.js is not deferred.
      assert document
             |> LazyHTML.query(~s|script[src^="/assets/js/theme.js"][defer]|)
             |> Enum.empty?()

      refute document
             |> LazyHTML.query(~s|script[src^="/assets/js/app.js"][defer]|)
             |> Enum.empty?()
    end
  end

  describe "the rail's foot" do
    test "shows the token's fingerprint and Sign out, never the token", %{conn: conn} do
      conn = sign_in(conn)
      {:ok, view, html} = live(conn, ~p"/routes")
      shell = shell(view)

      assert shell |> element("#operator") |> render() =~ Credential.fingerprint(@token)
      assert has_element?(shell, ~s|#operator a[href="/sign-out"][data-method="delete"]|)
      assert has_element?(shell, "#theme-toggle button[data-set-theme]")

      refute html =~ @token
      refute render(view) =~ @token
      refute render(shell) =~ @token
      refute conn |> get(~p"/routes") |> html_response(200) =~ @token
    end

    test "the fleet's dot follows a node's status without a reload", %{conn: conn} do
      {:ok, view, _html} = live(sign_in(conn), ~p"/")
      shell = shell(view)
      id = fresh("shell-node")

      on_exit(fn ->
        Snapshot.delete(id, Snapshot.tables())
        Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :nodes})
      end)

      put = fn status ->
        snapshot = %{Snapshot.new(id, System.system_time(:millisecond)) | status: status}
        Snapshot.put(snapshot, Snapshot.tables())
        Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})
      end

      # The test fleet's two nodes are polled meanwhile: the count is read
      # back from the status table each time.
      shows? = fn level ->
        statuses = Fleet.statuses()
        healthy = Enum.count(statuses, fn {_id, status} -> status == :healthy end)
        dot = shell |> settle() |> element("#fleet-status") |> render()

        dot =~ ~s|data-level="#{level}"| and
          dot =~ "#{healthy} of #{map_size(statuses)} nodes"
      end

      put.(:healthy)

      assert eventually(
               fn -> Fleet.statuses()[id] == :healthy and shows?.(level(Fleet.statuses())) end,
               5_000
             )

      put.(:unreachable)
      assert eventually(fn -> shows?.("error") end, 5_000)

      put.(:degraded)

      assert eventually(
               fn -> Fleet.statuses()[id] == :degraded and shows?.(level(Fleet.statuses())) end,
               5_000
             )
    end

    test "a suspension made on a node raises an alert in the open page", %{conn: conn} do
      tenant = fresh("shell")
      on_exit(fn -> admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension") end)

      {:ok, view, _html} = live(sign_in(conn), ~p"/quarantine")
      shell = shell(view)

      body = %{mode: "reject", reason: "shell test"}
      assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension", json: body).status == 200

      assert eventually(
               fn ->
                 has_element?(shell, ~s|#alerts a[href="/tenants/#{tenant}"]|, "Open #{tenant}")
               end,
               8_000
             )

      assert shell |> element("#alerts") |> render() =~ "#{tenant} was suspended on a"
    end

    test "keeps the newest five alerts, and one can be dismissed", %{conn: conn} do
      {:ok, view, _html} = live(sign_in(conn), ~p"/activity")
      shell = shell(view)

      for n <- 1..6 do
        alert = %{
          type: "io.ankusa.tenant.quota_warning",
          subject: "shell-t#{n}",
          time: "2026-12-30T00:00:0#{n}Z",
          node_id: "b"
        }

        send(shell.pid, {:alert, alert})
      end

      html = shell |> settle() |> render()
      shown = texts(html, "#alerts > div p")
      assert length(shown) == 5
      assert "shell-t6 is near its quota on b" in shown
      refute "shell-t1 is near its quota on b" in shown

      [id] =
        for node <- html |> LazyHTML.from_fragment() |> LazyHTML.query("#alerts > div"),
            LazyHTML.text(node) =~ "shell-t6",
            do: node |> LazyHTML.attribute("id") |> hd()

      shell |> element("##{id} button[aria-label=Dismiss]") |> render_click()

      # A real alert from the fleet may arrive meanwhile; the next newest stays.
      shown = shell |> render() |> texts("#alerts > div p")
      refute "shell-t6 is near its quota on b" in shown
      assert "shell-t5 is near its quota on b" in shown
    end

    test "an alert names its subject and links to its page" do
      alert = %{type: "io.ankusa.instance.restored", subject: "x", time: "t", node_id: "a"}

      assert {:ok, view, _html} = live_isolated(build_conn() |> sign_in(), ShellLive)
      send(view.pid, {:alert, alert})
      html = view |> settle() |> render()

      assert html =~ "a was restored from a backup"
      assert attributes(html, ~s|#alerts a[href^="/nodes/"]|, "href") == ["/nodes/a"]

      send(
        view.pid,
        {:alert, %{alert | type: "io.ankusa.tenant.hold_full", subject: "not a tenant!"}}
      )

      html = view |> settle() |> render()
      assert html =~ "not a tenant! has a full hold share on a"
      assert attributes(html, ~s|#alerts a[href^="/nodes/"]|, "href") == ["/nodes/a"]
      refute html =~ "/tenants/not"
    end

    test "with no operator it shows nothing" do
      {:ok, view, html} = live_isolated(build_conn(), ShellLive)

      refute html =~ "fleet-status"
      refute has_element?(view, "#operator")
      refute has_element?(view, "#alerts")
    end
  end

  test "the fleet's level is the worst status among its nodes" do
    assert ShellLive.fleet_summary(%{}) == %{healthy: 0, total: 0, level: "neutral"}
    assert ShellLive.fleet_summary(%{"a" => :healthy, "b" => :healthy}).level == "success"
    assert ShellLive.fleet_summary(%{"a" => :healthy, "b" => :connecting}).level == "neutral"
    assert ShellLive.fleet_summary(%{"a" => :draining, "b" => :connecting}).level == "info"
    assert ShellLive.fleet_summary(%{"a" => :degraded, "b" => :draining}).level == "warning"

    for worst <- [:unreachable, :unauthorized, :not_ready] do
      assert %{healthy: 1, total: 3, level: "error"} =
               ShellLive.fleet_summary(%{"a" => :healthy, "b" => :degraded, "c" => worst})
    end
  end

  test "the sign-in page has the theme toggle and no rail", %{conn: conn} do
    html = conn |> get(~p"/sign-in") |> html_response(200)
    document = LazyHTML.from_document(html)

    refute document |> LazyHTML.query("#theme-toggle button[data-set-theme]") |> Enum.empty?()
    assert document |> LazyHTML.query("#rail") |> Enum.empty?()
    assert document |> LazyHTML.query("title") |> LazyHTML.text() == "Sign in · Ankusa console"
  end

  defp level(statuses), do: ShellLive.fleet_summary(statuses).level
end
