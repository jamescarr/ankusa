defmodule AnkusaConsoleWeb.UITest do
  use AnkusaConsoleWeb.ConnCase, async: true

  import Phoenix.Component, only: [sigil_H: 2]
  import Phoenix.LiveViewTest

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Write.Result
  alias AnkusaConsoleWeb.UI

  # DESIGN.md, "Status words", as written there.
  @words [
    node: [
      {:healthy, "Healthy"},
      {:degraded, "Degraded"},
      {:not_ready, "Not ready"},
      {:draining, "Draining"},
      {:unreachable, "Unreachable"},
      {:unauthorized, "Unauthorized"},
      {:connecting, "Connecting"}
    ],
    convergence: [
      {:shared, "Shared"},
      {:in_sync, "In sync"},
      {:drifted, "Drifted"},
      {:unknown, "Unknown"}
    ],
    outcome: [
      {:applied, "Applied"},
      {:unchanged, "No change"},
      {:skipped, "Not applicable"},
      {:failed, "Failed"}
    ],
    tenant: [
      {:active, "Active"},
      {{:suspended, "reject"}, "Suspended (reject)"},
      {{:suspended, "quarantine"}, "Suspended (quarantine)"}
    ],
    quota: [{:ok, "Within quota"}, {:warning, "Near quota"}, {:exceeded, "Over quota"}],
    replay: [
      {:running, "Running"},
      {:paused, "Paused"},
      {:done, "Done"},
      {:cancelled, "Cancelled"},
      {:failed, "Failed"}
    ],
    check: [{:ok, "OK"}, {:failing, "Failing"}, {:draining, "Draining"}]
  ]

  defp query(html, selector), do: html |> LazyHTML.from_fragment() |> LazyHTML.query(selector)

  defp texts(html, selector),
    do: html |> query(selector) |> Enum.map(&(&1 |> LazyHTML.text() |> squish()))

  defp text(html), do: html |> LazyHTML.from_fragment() |> LazyHTML.text() |> squish()

  defp squish(text), do: text |> String.split() |> Enum.join(" ")

  defp last_event(view), do: view |> element("#last-event span") |> render() |> text()

  defp gallery(conn) do
    {:ok, view, html} = live(sign_in(conn), ~p"/dev/gallery")
    {view, html}
  end

  describe "status/1" do
    test "every state of every kind shows DESIGN.md's word after a mark, in base-content" do
      for {kind, states} <- @words, {state, word} <- states do
        html = render_component(&UI.status/1, kind: kind, state: state)

        assert text(html) == word, "#{kind} #{inspect(state)}"
        assert [_mark] = Enum.to_list(query(html, ~s|[aria-hidden="true"], span[class*="hero-"]|))
        assert query(html, ~s|[class*="text-success"], [class*="text-warning"]|) |> Enum.empty?()
      end
    end

    test "a state given as a string reads as the same state" do
      assert render_component(&UI.status/1, kind: :convergence, state: "in_sync") ==
               render_component(&UI.status/1, kind: :convergence, state: :in_sync)
    end

    test "marks: a hollow dot for an unreachable node, the link icon for a shared object" do
      unreachable = render_component(&UI.status/1, kind: :node, state: :unreachable)
      assert [_] = Enum.to_list(query(unreachable, ".status.bg-transparent\\!.border-error"))

      shared = render_component(&UI.status/1, kind: :convergence, state: :shared)
      assert [_] = Enum.to_list(query(shared, ".hero-link-micro"))
      assert query(shared, ".status") |> Enum.empty?()

      drifted = render_component(&UI.status/1, kind: :convergence, state: :drifted)
      assert [_] = Enum.to_list(query(drifted, ".status.status-warning"))
    end

    test "a state the table does not have shows its own name, neutral" do
      html = render_component(&UI.status/1, kind: :replay, state: "rate_limited")
      assert text(html) == "Rate limited"
      assert [_] = Enum.to_list(query(html, ~s|.status[class*="bg-base-content"]|))
    end

    test "UI.statuses/0 is DESIGN.md's table" do
      expected =
        for {kind, states} <- @words do
          {kind,
           for {state, word} <- states do
             key =
               case state do
                 {:suspended, mode} -> "suspended_#{mode}"
                 atom -> Atom.to_string(atom)
               end

             {key, word}
           end}
        end

      assert UI.statuses() == expected
    end
  end

  describe "the gallery" do
    test "shows each status kind with every word of DESIGN.md's table", %{conn: conn} do
      {_view, html} = gallery(conn)

      for {kind, states} <- @words do
        assert texts(html, ~s|#status tr[data-kind="#{kind}"] [data-status]|) ==
                 Enum.map(states, &elem(&1, 1)),
               "#{kind}"
      end
    end

    test "colors no text: a colored class is only ever on a mark", %{conn: conn} do
      {_view, html} = gallery(conn)

      colored =
        ~w(text-success text-warning text-error text-info text-primary text-secondary text-accent)
        |> Enum.map_join(", ", &~s|[class~="#{&1}"]|)

      offenders =
        for node <- query(html, colored), squish(LazyHTML.text(node)) != "" do
          node |> LazyHTML.to_html() |> String.slice(0, 120)
        end

      assert offenders == []
      refute query(html, colored) |> Enum.empty?()
    end

    test "has every state of a table: rows, loading, empty, error, partial and changed",
         %{conn: conn} do
      {_view, html} = gallery(conn)

      assert texts(html, "#gallery-nodes tr[id^=gallery_nodes-] td:first-child") ==
               ["a", "b", "c"]

      refute query(html, "#table-loading[role=status] .skeleton") |> Enum.empty?()

      assert texts(html, "#gallery-empty #table-empty p") ==
               ["No route on this page. A route admits hooks for one path."]

      assert texts(html, "#table-error p") == [
               "The routes could not be read",
               "b did not answer."
             ]

      assert texts(html, "#table-partial p") == ["2 of 3 nodes answered. c did not answer."]
      assert texts(html, "#table-changed p") == ["This list changed."]
    end

    test "a table's rows open with a click or Enter; the panel closes back to the list",
         %{conn: conn} do
      {view, html} = gallery(conn)

      [row] = Enum.to_list(query(html, "#gallery_nodes-b"))
      assert LazyHTML.attribute(row, "tabindex") == ["0"]
      assert LazyHTML.attribute(row, "phx-key") == ["Enter"]
      refute has_element?(view, "#gallery-panel")

      view |> element("#gallery_nodes-b") |> render_click()
      assert_patch(view, ~p"/dev/gallery?panel=b")
      assert has_element?(view, "#gallery-panel[role=region][tabindex='-1']", "Node b")
      assert has_element?(view, ~s|#gallery-panel[data-close="/dev/gallery"]|)
      assert has_element?(view, "#gallery-panel [data-status='node:degraded']")

      view |> element("#gallery-panel a[aria-label=Close]") |> render_click()
      assert_patch(view, ~p"/dev/gallery")
      refute has_element?(view, "#gallery-panel")

      view |> element("#gallery_nodes-a") |> render_keydown(%{"key" => "Enter"})
      assert_patch(view, ~p"/dev/gallery?panel=a")
      assert has_element?(view, "#gallery-panel", "Node a")
    end

    test "a button inside a row that opens runs its own action, and the table guards it",
         %{conn: conn} do
      {view, html} = gallery(conn)

      [table] = Enum.to_list(query(html, "#gallery-nodes-table"))
      assert [hook] = LazyHTML.attribute(table, "phx-hook")
      assert hook =~ "DataTable"
      assert LazyHTML.attribute(table, "data-own-click") == ["[]"]

      view |> form("#gallery_nodes-b form", %{}) |> render_submit(%{"what" => "check-b"})
      assert last_event(view) == ~s|gallery %{"what" => "check-b"}|
      refute has_element?(view, "#gallery-panel")
    end

    test "a confirmation is a native dialog whose button is the verb, and sends its event",
         %{conn: conn} do
      {view, _html} = gallery(conn)

      assert has_element?(
               view,
               "dialog#gallery-confirm button.btn-error",
               "Delete route drift-demo"
             )

      assert has_element?(view, "dialog#gallery-confirm form[method=dialog] button", "Cancel")

      view |> element("dialog#gallery-confirm button.btn-error") |> render_click()
      assert last_event(view) == ~s|gallery %{"what" => "delete-route"}|
    end

    test "a write result's Retry names the nodes that failed", %{conn: conn} do
      {view, _html} = gallery(conn)

      view |> element("#gallery-write-1 button", "Retry on b") |> render_click()
      assert last_event(view) == ~s|gallery %{"nodes" => "b"}|
      refute has_element?(view, "#gallery-write-0 button")
    end
  end

  describe "data_table/1" do
    test "a list's empty slot shows only when there is no row; columns from the third hide on a phone" do
      assigns = %{rows: []}

      empty =
        rendered_to_string(~H"""
        <UI.data_table id="t" rows={@rows}>
          <:col label="A">a</:col>
          <:col label="B">b</:col>
          <:col label="C">c</:col>
          <:empty>Nothing here.</:empty>
        </UI.data_table>
        """)

      assert texts(empty, "tbody tr") == ["Nothing here."]
      assert texts(empty, "th.max-md\\:hidden") == ["C"]

      assigns = %{rows: [%{id: 1}, %{id: 2}]}

      full =
        rendered_to_string(~H"""
        <UI.data_table id="t" rows={@rows} row_id={fn row -> "r#{row.id}" end}>
          <:col :let={row} label="Id" numeric>{row.id}</:col>
          <:empty>Nothing here.</:empty>
        </UI.data_table>
        """)

      assert texts(full, "tbody tr[id^=r]") == ["1", "2"]
      assert texts(full, "td.text-right") == ["1", "2"]
      assert query(full, "tr[tabindex]") |> Enum.empty?()
      assert [_] = Enum.to_list(query(full, "tr#t-empty.hidden.only\\:table-row"))
    end

    test "a click on a control in a row is the control's, not the row's (assets/js/rows.js)" do
      script = Path.expand("../../js/rows_test.mjs", __DIR__)

      node =
        System.find_executable("node") ||
          flunk("the console's suite needs Node for #{script}; `mise install` provides it")

      {output, status} =
        System.cmd(node, ["--no-warnings", "--test-reporter=spec", script],
          stderr_to_stdout: true
        )

      assert status == 0, output
    end
  end

  describe "json/1 and diff/1" do
    test "JSON is pretty, its keys sorted, its text escaped" do
      assert UI.pretty(%{
               "b" => [1, %{"z" => nil, "a" => true}],
               "a" => "<x>",
               "c" => %{},
               "d" => []
             }) ==
               """
               {
                 "a": "<x>",
                 "b": [
                   1,
                   {
                     "a": true,
                     "z": null
                   }
                 ],
                 "c": {},
                 "d": []
               }\
               """

      html = render_component(&UI.json/1, id: "j", value: %{"a" => "<x>"})
      assert html =~ "&quot;&lt;x&gt;&quot;"
      assert [_] = Enum.to_list(query(html, ~s|button#j-copy[data-copy="j-text"]|))
      assert [_] = Enum.to_list(query(html, "pre#j-text[tabindex='0']"))
    end

    test "a diff marks the keys that change, appear or go away, and no others" do
      before = %{
        "rate" => 50,
        "burst" => 100,
        "hold" => %{"max_hooks" => 10},
        "ip" => ["10.0.0.0/8"]
      }

      after_ = %{
        "rate" => 120,
        "burst" => 100,
        "quota" => %{"hooks" => 5},
        "ip" => ["10.0.0.0/8", "::1/128"]
      }

      assert UI.diff_rows(before, after_) == [
               %{path: "burst", before: "100", after: "100", change: :same},
               %{path: "hold.max_hooks", before: "10", after: "—", change: :removed},
               %{path: "ip[0]", before: ~s|"10.0.0.0/8"|, after: ~s|"10.0.0.0/8"|, change: :same},
               %{path: "rate", before: "50", after: "120", change: :changed},
               %{path: "ip[1]", before: "—", after: ~s|"::1/128"|, change: :added},
               %{path: "quota.hooks", before: "—", after: "5", change: :added}
             ]

      html = render_component(&UI.diff/1, id: "d", before: before, after: after_)
      assert texts(html, "p") == ["4 of 6 keys change."]
      assert texts(html, "tr[data-change=changed] td:last-child") == ["Changed"]
      assert texts(html, "tr[data-change=added] td:first-child") == ["ip[1]", "quota.hooks"]
      assert texts(html, "tr[data-change=removed] td:first-child") == ["hold.max_hooks"]

      same = render_component(&UI.diff/1, id: "d", before: before, after: before)
      assert texts(same, "p") == ["No changes."]
      assert query(same, "tr[data-change=changed], tr[data-change=added]") |> Enum.empty?()

      assert [%{path: "rate", change: :added}] = UI.diff_rows(nil, %{"rate" => 1})
      assert [%{path: "rate", change: :added}] = UI.diff_rows(%{}, %{"rate" => 1})

      assert UI.diff_rows(%{"hooks" => [], "m" => %{}}, %{"hooks" => [1], "m" => %{}}) == [
               %{path: "m", before: "{}", after: "{}", change: :same},
               %{path: "hooks[0]", before: "—", after: "1", change: :added}
             ]

      assert UI.diff_rows(%{"ip" => ["a"]}, %{"ip" => []}) == [
               %{path: "ip[0]", before: ~s|"a"|, after: "—", change: :removed}
             ]
    end
  end

  describe "sparkline/1, stat/1 and node_chips/1" do
    test "a sparkline spans its box and shows its last value" do
      assert UI.sparkline_points([0, 10, 5]) == "0.0,22.0 50.0,2.0 100.0,12.0"
      assert UI.sparkline_points([3, 3]) == "0.0,12.0 100.0,12.0"
      assert UI.sparkline_points([7]) == "0.0,12.0 100.0,12.0"
      assert UI.sparkline_points([]) == "0,12 100,12"

      html = render_component(&UI.sparkline/1, values: [1, 12_345], label: "Ingest", unit: "/s")
      assert text(html) == "12\u202F345 /s"
      assert [label] = query(html, "svg[role=img]") |> LazyHTML.attribute("aria-label")
      assert label == "Ingest: 12\u202F345 /s"

      assert render_component(&UI.sparkline/1, values: [], label: "x") |> text() == "—"
    end

    test "a stat writes its number; node chips show a value or a status per node" do
      assert render_component(&UI.stat/1, label: "Pending", value: 124_801) |> text() ==
               "Pending 124\u202F801"

      html =
        render_component(&UI.node_chips/1,
          nodes: [{"a", 120}, {"b", {:node, :unreachable}}, {"c", nil}]
        )

      assert texts(html, "li") == ["a 120", "b Unreachable", "c —"]

      assert [_] =
               Enum.to_list(query(html, ~s|li[data-node="b"] [data-status="node:unreachable"]|))
    end
  end

  describe "write_result/1" do
    defp outcome(node_id, group, result, extra \\ %{}) do
      Map.merge(
        %{node_id: node_id, group: group, result: result, response: nil, error: nil},
        extra
      )
    end

    test "says what every node answered, a shared group through its node, and Retry on the failed ones" do
      result = %Result{
        request_id: "console.0123456789abcdef01234567",
        status: :partial,
        outcomes: [
          outcome("a", ["a", "b"], :applied, %{response: %{status: 200, body: %{}}}),
          outcome("c", ["c"], :failed, %{
            error: %Error{kind: :forbidden, node_id: "c", status: 403, scope: "rate_limits:write"}
          }),
          outcome("d", ["d"], :skipped, %{
            error: %Error{kind: :conflict, node_id: "d", code: "role_not_enabled", role: "edge"}
          }),
          outcome("e", ["e"], :unchanged),
          outcome("f", ["f"], :failed, %{error: Error.unreachable("f", :econnrefused)})
        ]
      }

      html = render_component(&UI.write_result/1, result: result, retry: "retry")

      assert texts(html, "header > span:first-child") == ["Applied on 4 of 6 nodes; 2 failed"]
      assert texts(html, "header > span:last-child") == ["console.0123456789abcdef01234567"]

      assert texts(html, "li") == [
               "a, b through a Applied Answered 200.",
               "c Failed This token lacks rate_limits:write.",
               "d Not applicable d does not run the edge role.",
               "e No change Nothing to change.",
               "f Failed f did not answer."
             ]

      assert [button] = Enum.to_list(query(html, "footer button"))
      assert LazyHTML.attribute(button, "phx-value-nodes") == ["c,f"]
      assert squish(LazyHTML.text(button)) == "Retry on c, f"

      applied = %Result{result | status: :applied, outcomes: Enum.take(result.outcomes, 1)}
      html = render_component(&UI.write_result/1, result: applied, retry: "retry")
      assert texts(html, "header > span:first-child") == ["Applied on 2 nodes"]
      assert query(html, "footer") |> Enum.empty?()

      none = %Result{result | status: :failed, outcomes: []}

      assert render_component(&UI.write_result/1, result: none)
             |> texts("header > span:first-child") ==
               ["No node to write to"]
    end
  end

  describe "banners and states" do
    test "partial and changed banners, empty, error" do
      assert render_component(&UI.partial_banner/1, answered: 1, total: 3, missing: ["b", "c"])
             |> text() == "1 of 3 nodes answered. b and c did not answer."

      assert render_component(&UI.partial_banner/1, answered: 0, total: 1, missing: ["a"])
             |> text() == "0 of 1 node answered. a did not answer."

      changed = render_component(&UI.changed_banner/1, %{})
      assert text(changed) == "This list changed. Reload"
      assert query(changed, "button") |> LazyHTML.attribute("phx-click") == ["refresh"]

      error =
        render_component(&UI.error/1,
          title: "The limit was not written",
          error: %Error{
            kind: :invalid,
            node_id: "a",
            code: "invalid_rate_limit",
            message: "burst must be at least 1"
          },
          retry: "retry"
        )

      assert text(error) == "The limit was not written a: burst must be at least 1 Retry"

      assert render_component(&UI.error/1, title: "T", error: "No node answered.") |> text() ==
               "T No node answered."

      assert render_component(&UI.error/1, title: "T", error: Error.unreachable("b", :timeout))
             |> text() == "T b did not answer."
    end

    test "a skeleton has its shape and says Loading to a screen reader" do
      for {shape, selector} <- [
            table: ".flex .skeleton",
            tiles: ".grid > .skeleton",
            kv: ".grid > .skeleton"
          ] do
        html = render_component(&UI.skeleton/1, shape: shape, rows: 2)
        assert text(html) == "Loading"
        refute query(html, selector) |> Enum.empty?(), "#{shape}"

        assert query(html, "[data-skeleton]") |> LazyHTML.attribute("class") |> hd() =~
                 "delay-200"
      end
    end
  end

  describe "relative_time/1 and words" do
    test "an age in words, with its absolute UTC time and ISO 8601 for the browser" do
      at = ~U[2026-12-30 10:00:00.000Z]
      now = DateTime.to_unix(at, :millisecond)

      html = render_component(&UI.relative_time/1, id: "t", at: at, now: now + 12_000)
      assert text(html) == "12 s ago"
      [time] = Enum.to_list(query(html, "time#t"))
      assert LazyHTML.attribute(time, "title") == ["2026-12-30 10:00:00 UTC"]
      assert LazyHTML.attribute(time, "datetime") == ["2026-12-30T10:00:00.000Z"]
      assert LazyHTML.attribute(time, "data-at") == [Integer.to_string(now)]

      assert render_component(&UI.relative_time/1,
               id: "t",
               at: "2026-12-30T10:00:00Z",
               now: now + 7_200_000
             )
             |> text() == "2 h ago"

      assert render_component(&UI.relative_time/1, id: "t", at: now, now: now) |> text() == "now"

      assert Enum.map([-5_000, 4_999, 59_999, 60_000, 3_599_999, 86_400_000], &UI.ago/1) ==
               ["now", "now", "59 s ago", "1 min ago", "59 min ago", "1 d ago"]
    end

    test "numbers above 9 999 are grouped; bytes are in binary units" do
      assert Enum.map([nil, 0, 9_999, 10_000, -1_234_567, 3.14159, 1_284.5], &UI.number/1) ==
               ["—", "0", "9999", "10\u202F000", "-1\u202F234\u202F567", "3.1", "1285"]

      assert Enum.map(
               [nil, 512, 1_536, 12 * 1024 * 1024, 64_424_509_440, 5 * 1024 ** 5],
               &UI.bytes/1
             ) ==
               ["—", "512 B", "1.5 KiB", "12 MiB", "60 GiB", "5120 TiB"]
    end
  end
end
