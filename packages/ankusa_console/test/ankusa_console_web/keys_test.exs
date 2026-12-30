defmodule AnkusaConsoleWeb.KeysTest do
  # The keys of DESIGN.md and the command palette. What a key press does is
  # assets/js/keys.js, run under Node by the last test; the rest is what the
  # server renders for it on every page. It changes the application's node
  # table for one test, so it is not async.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest

  alias AnkusaConsole.{Credential, Fleet, Sessions}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsoleWeb.Layouts

  @design Path.expand("../../DESIGN.md", __DIR__)
  @script Path.expand("../js/keys_test.mjs", __DIR__)

  # Every address of the console, and the gallery of components.
  @pages ~w(/ /nodes/a /tenants /tenants/acme /routes /sources /dlq /replays /quarantine /activity /dev/gallery)

  defp shell(view), do: find_live_child(view, "shell")

  # Waits until the shell has handled what was sent to it.
  defp settle(shell) do
    _ = :sys.get_state(shell.pid)
    shell
  end

  defp query(html, selector), do: html |> LazyHTML.from_fragment() |> LazyHTML.query(selector)
  defp attribute(html, selector, name), do: html |> query(selector) |> LazyHTML.attribute(name)
  defp squish(text), do: text |> String.split() |> Enum.join(" ")

  defp texts(html, selector),
    do: html |> query(selector) |> Enum.map(&(&1 |> LazyHTML.text() |> squish()))

  # DESIGN.md's "Keys" table: for each row, the backquoted keys of its first
  # column and what its second says.
  defp design_keys do
    [_before, section] = @design |> File.read!() |> String.split("\n## Keys\n", parts: 2)
    [table | _rest] = String.split(section, "\n## ", parts: 2)

    for "| " <> row <- String.split(table, "\n"),
        [keys, does] <- [row |> String.trim_trailing(" |") |> String.split(" | ")],
        keys != "Key" and not String.starts_with?(keys, "---") do
      {~r/`([^`]+)`/ |> Regex.scan(keys, capture: :all_but_first) |> List.flatten(), does}
    end
  end

  test "on every page the palette lists the rail's destinations with their chords, and the rail and the header name them",
       %{conn: conn} do
    conn = sign_in(conn)
    destinations = Layouts.destinations()

    for path <- @pages do
      {:ok, view, _html} = live(conn, path)
      palette = view |> shell() |> element("#command-palette") |> render()

      assert attribute(palette, "a[data-palette-key]", "href") ==
               Enum.map(destinations, & &1.path),
             path

      assert attribute(palette, "a[data-palette-key]", "data-palette-key") ==
               Enum.map(destinations, & &1.key),
             path

      assert attribute(palette, "a[data-palette-key]", "data-palette-text") ==
               Enum.map(destinations, &String.downcase(&1.label)),
             path

      assert texts(palette, "a[data-palette-key] kbd") ==
               Enum.flat_map(destinations, &["g", &1.key]),
             path

      rail = view |> element("#rail nav") |> render()

      assert attribute(rail, "a[data-destination]", "title") ==
               Enum.map(destinations, &"#{&1.label} (g then #{&1.key})"),
             path

      [hint] = view |> render() |> attribute("#palette-hint", "phx-click")
      assert hint =~ "ankusa:open" and hint =~ "#command-palette", path
    end
  end

  test "the palette opens a typed tenant or route, each node, and has its actions and Sign out",
       %{conn: conn} do
    conn = sign_in(conn)
    {:ok, view, _html} = live(conn, ~p"/tenants")
    palette = view |> shell() |> element("#command-palette") |> render()

    # The typed id is appended to the base: both are pages of the console.
    for {param, base} <- [{"tenant", "/tenants/"}, {"route", "/routes?route="}] do
      assert attribute(palette, ~s|button[data-palette-param="#{param}"]|, "data-palette-base") ==
               [base]

      assert {:ok, _view, _html} = live(conn, base <> "acme")
    end

    node_ids = Enum.map(Fleet.nodes(), & &1.id)
    assert node_ids == ["a", "b"]

    assert attribute(palette, ~s|a[href^="/nodes/"][role=option]|, "href") ==
             Enum.map(node_ids, &"/nodes/#{&1}")

    assert attribute(palette, "[data-palette-action]", "data-palette-action") ==
             ~w(theme rail shortcuts)

    assert attribute(palette, "#palette-sign-out", "href") == ["/sign-out"]
    assert attribute(palette, "#palette-sign-out", "data-method") == ["delete"]

    # Every option is filtered by its text, and names itself to assistive technology.
    options = query(palette, "[role=listbox] [role=option]")
    assert Enum.count(options) == 8 + 2 + length(node_ids) + 3 + 1
    assert Enum.all?(LazyHTML.attribute(options, "data-palette-text"), &(&1 =~ ~r/\S/))
    assert Enum.all?(LazyHTML.attribute(options, "id"), &(&1 =~ ~r/\S/))
  end

  test "a session without an operator's token has no Sign out in the palette", %{conn: conn} do
    id = Sessions.create(Credential.service("console-service-token"))
    conn = init_test_session(conn, %{"session_id" => id})
    {:ok, view, _html} = live(conn, ~p"/routes")
    shell = shell(view)

    assert has_element?(shell, "#command-palette #palette-theme")
    refute has_element?(shell, "#palette-sign-out")
  end

  test "a node that joins the fleet is in the palette without a reload", %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/")
    shell = shell(view)

    table = :ankusa_console_nodes
    nodes = Fleet.nodes()
    id = "keys-#{System.unique_integer([:positive])}"
    joined = %Node{id: id, label: "keys", scheme: "http", host: "127.0.0.1", port: 9}

    on_exit(fn ->
      :ets.insert(table, {:nodes, nodes})
      :ets.delete(table, joined.id)
    end)

    :ets.insert(table, [{:nodes, nodes ++ [joined]}, {joined.id, joined}])
    option = ~s|#command-palette a[href="/nodes/#{joined.id}"]|

    # A node's own change is a status: the palette's nodes are not read again.
    send(shell.pid, {:fleet, :node, "a"})
    refute shell |> settle() |> has_element?(option)

    send(shell.pid, {:fleet, :nodes})
    assert shell |> settle() |> has_element?(option, "Node #{joined.id}")
  end

  test "the list of keys shows every key of DESIGN.md's table, and the switch of the single-letter keys",
       %{conn: conn} do
    {:ok, view, _html} = live(sign_in(conn), ~p"/activity")
    sheet = view |> shell() |> element("#shortcuts") |> render()
    rows = query(sheet, "tbody tr")

    shown =
      Enum.map(rows, fn row ->
        {row |> LazyHTML.query("td:first-child kbd") |> Enum.map(&squish(LazyHTML.text(&1))),
         row |> LazyHTML.query("td:last-child") |> LazyHTML.text() |> squish()}
      end)

    design = design_keys()
    assert length(design) == 7

    for {keys, does} <- design do
      case keys do
        ["Cmd/Ctrl+K"] ->
          # Ctrl, or ⌘ on a Mac (the browser shows one of the two).
          assert [modifier] =
                   for({[modifier, "K"], "The command palette"} <- shown, do: modifier)

          assert modifier =~ "Ctrl" and modifier =~ "⌘"

        ["g" | letters] ->
          destinations = Layouts.destinations()
          assert letters == Enum.map(destinations, & &1.key)
          assert does == Enum.map_join(destinations, ", ", & &1.label)

          for d <- destinations, do: assert({["g", d.key], d.label} in shown)

        keys ->
          assert Enum.any?(shown, fn {kbds, text} ->
                   keys -- kbds == [] and String.downcase(text) == String.downcase(does)
                 end),
                 "#{inspect(keys)} #{does}"
      end
    end

    assert attribute(sheet, "input#single-keys[type=checkbox]", "phx-hook") == ["SingleKeys"]
    assert sheet =~ "Single-letter keys"
  end

  test "the sign-in page has no palette and no list of keys", %{conn: conn} do
    html = conn |> get(~p"/sign-in") |> html_response(200)

    for selector <- ["#command-palette", "#shortcuts", "#palette-hint"] do
      assert html |> LazyHTML.from_document() |> LazyHTML.query(selector) |> Enum.empty?(),
             selector
    end
  end

  test "what each key does, and what the palette shows for what is typed (assets/js/keys.js)" do
    node =
      System.find_executable("node") ||
        flunk("the console's suite needs Node for #{@script}; `mise install` provides it")

    {output, status} =
      System.cmd(node, ["--no-warnings", "--test-reporter=spec", @script], stderr_to_stdout: true)

    assert status == 0, output
  end
end
