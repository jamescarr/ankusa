defmodule AnkusaConsoleWeb.RoutesLive.IpRulesComponentTest do
  # The IP rules tab of the Routes page against the test fleet: the rules in
  # force, edited, reviewed and written to both nodes, a list a node refuses, a
  # token that may not write, and a change made on the nodes while the form is
  # open. Each node's rules are put back after every test.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [routes: 4, routes: 5, eventually: 2]

  alias AnkusaConsole.Fleet

  @moduletag :global

  @rules %{
    "default" => "allow",
    "rules" => [
      %{"action" => "deny", "cidr" => "203.0.113.0/28"},
      %{"action" => "allow", "cidr" => "203.0.113.0/24"}
    ]
  }

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn ->
        Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
          Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
      end,
      30_000
    )

    originals = for node <- [:a, :b], do: {node, on_node(node)}

    on_exit(fn ->
      for {node, body} <- originals, do: put_on(node, body)
    end)

    %{conn: sign_in(conn)}
  end

  defp on_node(node), do: routes(node, :alice, :get, "/admin/ip-rules").body
  defp put_on(node, body), do: routes(node, :alice, :put, "/admin/ip-rules", json: body)

  defp open(conn) do
    {:ok, view, _html} = live(conn, ~p"/routes?#{[tab: "ip-rules"]}")
    eventually(fn -> has_element?(view, "#ip-rules-form") end, 10_000)
    view
  end

  # The form holds as many rows as `rules`, then is submitted with them.
  defp review(view, default, rules) do
    rows = Enum.count(0..19, &has_element?(view, "#ip-rule-#{&1}"))

    cond do
      rows < length(rules) ->
        for _ <- 1..(length(rules) - rows), do: view |> element("#ip-rules-add") |> render_click()

      rows > length(rules) ->
        for _ <- 1..(rows - length(rules)),
            do: view |> element("#ip-rule-0-remove") |> render_click()

      true ->
        :ok
    end

    view |> form("#ip-rules-form", ip_rules: form_params(default, rules)) |> render_submit()
  end

  defp form_params(default, rules) do
    %{
      "default" => default,
      "rules" =>
        rules
        |> Enum.with_index()
        |> Map.new(fn {{action, cidr}, i} ->
          {to_string(i), %{"action" => action, "cidr" => cidr}}
        end)
    }
  end

  test "the rules in force, the lines that explain them, and the rows edited in place",
       %{conn: conn} do
    for node <- [:a, :b], do: put_on(node, @rules)
    view = open(conn)

    assert has_element?(view, ~s|#ip-rules-in-force [data-status="convergence:in_sync"]|)
    assert has_element?(view, "#ip-rules-in-force", "allow, 2 rules")
    assert has_element?(view, "#ip-rules-whole", "first rule that matches")
    assert has_element?(view, "#ip-rules-memory", "returns to its configured rules")
    assert has_element?(view, ~s|#ip-rule-0-cidr[value="203.0.113.0/28"]|)
    assert has_element?(view, ~s|#ip-rule-1-cidr[value="203.0.113.0/24"]|)
    assert has_element?(view, "#ip-rule-0-up[disabled]")
    assert has_element?(view, "#ip-rule-1-down[disabled]")

    view |> element("#ip-rule-0-down") |> render_click()
    assert has_element?(view, ~s|#ip-rule-0-cidr[value="203.0.113.0/24"]|)
    assert has_element?(view, ~s|#ip-rule-1-cidr[value="203.0.113.0/28"]|)

    view |> element("#ip-rules-add") |> render_click()
    assert has_element?(view, ~s|#ip-rule-2-cidr[value=""]|)

    view |> element("#ip-rule-0-remove") |> render_click()
    assert has_element?(view, ~s|#ip-rule-0-cidr[value="203.0.113.0/28"]|)
    refute has_element?(view, "#ip-rule-2")
  end

  test "a bad network is refused beside its field; a good list is reviewed, applied on both nodes and the result stays",
       %{conn: conn} do
    for node <- [:a, :b], do: put_on(node, %{"default" => "allow", "rules" => []})
    view = open(conn)
    assert has_element?(view, "#ip-rules-none")

    review(view, "allow", [{"deny", "203.0.113.0/33"}])

    assert has_element?(view, "#ip-rule-0-cidr-error", "Not an IPv4 or IPv6 network")
    assert has_element?(view, ~s|#ip-rule-0-cidr[aria-invalid="true"]|)
    refute has_element?(view, "#ip-rules-review")

    review(view, "allow", [{"deny", "203.0.113.0/28"}, {"allow", "203.0.113.0/24"}])

    assert has_element?(view, "#ip-rules-review")

    assert has_element?(
             view,
             ~s|#ip-rules-diff tr[data-path="rules[0].cidr"][data-change="added"]|
           )

    assert has_element?(view, "#ip-rules-where", "on 2 nodes: a and b")
    assert has_element?(view, "#ip-rules-review-memory")
    refute has_element?(view, "#ip-rules-lockout")

    view |> element("#ip-rules-apply") |> render_click()
    eventually(fn -> has_element?(view, "#ip-rules-result") end, 15_000)

    assert has_element?(view, "#ip-rules-result[data-status=applied]")
    assert Enum.map([:a, :b], &on_node/1) == [@rules, @rules]

    # The page reads the rules again and the form follows them.
    eventually(fn -> has_element?(view, "#ip-rules-in-force", "allow, 2 rules") end, 5_000)
    assert has_element?(view, "#ip-rules-result")
  end

  test "a deny default with no allow rule is warned of before it is applied", %{conn: conn} do
    view = open(conn)

    review(view, "deny", [{"deny", "10.0.0.0/8"}])

    assert has_element?(view, "#ip-rules-lockout", "every node will refuse every request")
  end

  test "a list the nodes refuse shows their words, and nothing changes", %{conn: conn} do
    before = Enum.map([:a, :b], &on_node/1)
    view = open(conn)

    # An IPv4-mapped range parses, but a node refuses it: it could never match.
    review(view, "allow", [{"deny", "::ffff:10.0.0.0/104"}])

    view |> element("#ip-rules-apply") |> render_click()
    eventually(fn -> has_element?(view, "#ip-rules-result") end, 15_000)

    assert has_element?(view, "#ip-rules-result[data-status=failed]")
    assert has_element?(view, "#ip-rules-refused-a", "a and b refused these rules")
    assert has_element?(view, "#ip-rules-refused-a", "::ffff:0:0/96")
    assert has_element?(view, "#ip-rules-form")
    assert Enum.map([:a, :b], &on_node/1) == before
  end

  test "a read-only token is told it lacks routes:write", %{conn: conn} do
    {:ok, view, _html} =
      live(sign_in(conn, "bob-readonly-token"), ~p"/routes?#{[tab: "ip-rules"]}")

    eventually(fn -> has_element?(view, "#ip-rules-form") end, 10_000)

    review(view, "allow", [{"deny", "10.0.0.0/8"}])

    view |> element("#ip-rules-apply") |> render_click()
    eventually(fn -> has_element?(view, "#ip-rules-result") end, 15_000)

    assert has_element?(view, "#ip-rules-result", "This token lacks routes:write.")
    assert has_element?(view, "#ip-rules-result button", "Retry on a, b")
  end

  test "an untouched form follows a change on the nodes; a touched one says it changed",
       %{conn: conn} do
    for node <- [:a, :b], do: put_on(node, %{"default" => "allow", "rules" => []})
    view = open(conn)

    for node <- [:a, :b], do: put_on(node, @rules)
    send(view.pid, {:changed, :ip_rules, :all})
    eventually(fn -> has_element?(view, ~s|#ip-rule-1-cidr[value="203.0.113.0/24"]|) end, 5_000)

    view |> element("#ip-rules-add") |> render_click()

    put_on(:a, %{"default" => "deny", "rules" => []})
    send(view.pid, {:changed, :ip_rules, :all})
    eventually(fn -> has_element?(view, "#ip-rules-stale") end, 5_000)
    assert has_element?(view, ~s|#ip-rules-in-force [data-status="convergence:drifted"]|)
    assert has_element?(view, "#ip-rule-2")

    # Drifted: one node's list is put in the form to start from.
    view |> element("#ip-rules-value-a button", "Edit node a's rules") |> render_click()
    assert has_element?(view, "#ip-rules-none")
    assert has_element?(view, "#ip-rules-default option[value=deny][selected]")
  end
end
