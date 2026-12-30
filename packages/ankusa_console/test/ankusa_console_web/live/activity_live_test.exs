defmodule AnkusaConsoleWeb.ActivityLiveTest do
  # The Activity page, against the test fleet: real writes to nodes a and b
  # reach it through their audit trails. Two tests add stub nodes to the
  # application's node table for one test, with trails of the test's choosing;
  # a few send the page rows of their own, to count what it holds.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [admin: 5, eventually: 2, fresh: 1, stub_node: 1]

  alias AnkusaConsole.Activity.{Feed, Row}
  alias AnkusaConsole.{Credential, Events, Fleet, UUID}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Tenants.Limits
  alias AnkusaConsoleWeb.ActivityLive

  @nodes :ankusa_console_nodes

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn}, do: {:ok, conn: sign_in(conn)}

  defp put_limit(node, tenant, rate) do
    response =
      admin(node, :alice, :put, "/v1/tenants/#{tenant}/rate-limit",
        json: %{rate: rate, burst: rate}
      )

    assert response.status in [200, 201], inspect(response.body)
    on_exit(fn -> admin(node, :alice, :delete, "/v1/tenants/#{tenant}/rate-limit", []) end)
  end

  defp row_ids(view) do
    view
    |> render()
    |> LazyHTML.from_fragment()
    |> LazyHTML.query("#changes tr[id^=chg-]")
    |> Enum.map(&(&1 |> LazyHTML.attribute("id") |> hd()))
  end

  defp iso(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  defp row(node, seq, at_ms, fields \\ []) do
    struct!(
      Row,
      [node_id: node, seq: seq, at_ms: at_ms, at: iso(at_ms), action: "rate_limit.put"] ++ fields
    )
  end

  describe "changes" do
    test "a limit written to both nodes in one write is one row with a chip per node",
         %{conn: conn} do
      tenant = fresh("act")
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tenant: tenant]}")

      result =
        Limits.put(Credential.operator("alice-operator-token"), tenant, %{
          "rate" => 42,
          "burst" => 42
        })

      on_exit(fn -> Limits.delete(Credential.operator("alice-operator-token"), tenant) end)
      assert result.status == :applied

      id = Feed.dom_id({:request, result.request_id, "rate_limit.put"})

      assert eventually(
               fn ->
                 has_element?(view, ~s|##{id} [data-node="a"]|) and
                   has_element?(view, ~s|##{id} [data-node="b"]|)
               end,
               8_000
             )

      assert row_ids(view) == [id]
      assert has_element?(view, "##{id}", "Set the rate limit")
      assert has_element?(view, ~s|##{id} a[href="/tenants/#{tenant}"]|)
      assert has_element?(view, ~s|##{id} [data-result="ok"]|, "OK")

      # Opened afterwards, it is the same one row.
      {:ok, again, _html} = live(conn, ~p"/activity?#{[tenant: tenant]}")
      assert row_ids(again) == [id]

      again |> element("##{id}") |> render_click()
      assert has_element?(again, "#activity-row-panel", result.request_id)

      for node <- ~w(a b),
          do: assert(has_element?(again, "#activity-row-panel", "As #{node} wrote it"))
    end

    test "a change made on one node appears at the top within 3 s", %{conn: conn} do
      tenant = fresh("act")
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tenant: tenant]}")

      put_limit(:a, tenant, 9)
      started = System.monotonic_time(:millisecond)

      assert eventually(
               fn ->
                 case row_ids(view) do
                   [top | _rest] -> has_element?(view, "##{top}", tenant)
                   [] -> false
                 end
               end,
               3_000
             )

      assert System.monotonic_time(:millisecond) - started <= 3_000
    end

    test "Pause holds new rows behind a count, and the count shows them", %{conn: conn} do
      tenant = fresh("act")
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tenant: tenant]}")
      assert row_ids(view) == []

      view |> element("#activity-pause") |> render_click()
      assert has_element?(view, ~s|#activity-state[data-state="paused"]|, "Paused")

      put_limit(:b, tenant, 11)
      assert eventually(fn -> has_element?(view, "#activity-new", "1 new") end, 8_000)
      assert row_ids(view) == []

      view |> element("#activity-new") |> render_click()
      assert [_one] = row_ids(view)
      assert has_element?(view, "#changes", tenant)
      refute has_element?(view, "#activity-new")

      # Still paused: the next change waits too, and Resume shows it.
      put_limit(:a, tenant, 12)
      assert eventually(fn -> has_element?(view, "#activity-new", "1 new") end, 8_000)
      view |> element("#activity-pause", "Resume") |> render_click()
      assert [_one, _two] = row_ids(view)
      assert has_element?(view, ~s|#activity-state[data-state="live"]|, "Live")
    end

    test "a list read below its top holds still", %{conn: conn} do
      tenant = fresh("act")
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tenant: tenant]}")

      render_hook(view, "scrolled", %{"away" => true})
      assert has_element?(view, ~s|#activity-state[data-state="holding"]|)

      now = System.system_time(:millisecond)
      send(view.pid, {:activity, [row("a", 1, now, tenant: tenant)]})
      send(view.pid, {:activity, [row("a", 2, now + 1, tenant: "someone-else")]})

      assert has_element?(view, "#activity-new", "1 new")
      assert row_ids(view) == []

      render_hook(view, "scrolled", %{"away" => false})
      assert has_element?(view, "#activity-new", "1 new")
    end

    test "a tab left open for a day holds 500 rows, the newest", %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/activity?#{[node: "a"]}")
      base = System.system_time(:millisecond) + 60_000
      node = fresh("act")

      for chunk <- Enum.chunk_every(1..600, 200) do
        rows = for n <- chunk, do: row("a", n, base + n, tenant: node)
        send(view.pid, {:activity, rows})
      end

      ids = row_ids(view)
      assert length(ids) == 500
      top = Feed.dom_id(Feed.key(row("a", 600, base + 600, tenant: node)))
      assert hd(ids) == top
    end

    test "the filters are in the address", %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/activity")

      view
      |> form("#activity-filter", node: "b", action: " rate_limit. ", tenant: "acme", actor: "")
      |> render_change()

      assert_patch(view, ~p"/activity?#{[node: "b", action: "rate_limit.", tenant: "acme"]}")
      assert has_element?(view, "#activity-action-note", "rate_limit.")
      assert has_element?(view, ~s|#activity-filter a[href="/activity"]|, "Clear")
    end

    test "a node's restarted trail reads the list again", %{conn: conn} do
      node = fresh("gone")
      {:ok, view, _html} = live(conn, ~p"/activity?#{[node: node]}")
      now = System.system_time(:millisecond)

      send(view.pid, {:activity, [row(node, 5, now)]})
      assert [_one] = row_ids(view)

      send(view.pid, {:activity, [row(node, 0, now + 1, action: "console.trail_restarted")]})
      assert row_ids(view) == []
    end
  end

  describe "load older" do
    # A node of the fleet for this test only, whose trail is `entries`
    # (`{seq, at_ms}`), answering as `GET /v1/audit` does; every query it is
    # sent is kept.
    defp trail_node(answer_or_entries) do
      {:ok, log} = Agent.start_link(fn -> [] end)

      answer =
        case answer_or_entries do
          fun when is_function(fun, 1) -> fun
          entries -> &trail_page(&1, entries)
        end

      %{port: port} =
        stub_node(fn conn ->
          Agent.update(log, &[conn.query_params | &1])
          answer.(conn)
        end)

      id = fresh("old")
      node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
      nodes = Fleet.nodes()
      :ets.insert(@nodes, [{:nodes, nodes ++ [node]}, {id, node}])

      on_exit(fn ->
        :ets.insert(@nodes, {:nodes, Enum.reject(Fleet.nodes(), &(&1.id == id))})
        :ets.delete(@nodes, id)
      end)

      {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
    end

    defp trail_page(conn, entries) do
      params = conn.query_params
      limit = String.to_integer(params["limit"])

      below =
        case params["cursor"] do
          nil -> entries
          cursor -> Enum.filter(entries, fn {seq, _at} -> seq < String.to_integer(cursor) end)
        end

      {page, rest} = below |> Enum.sort(:desc) |> Enum.split(limit)

      json =
        for {seq, at} <- page,
            do: %{
              "seq" => seq,
              "at" => iso(at),
              "action" => "route.update",
              "actor" => params["actor"],
              "resource" => "r-#{seq}",
              "result" => "ok"
            }

      next = if rest != [] and page != [], do: page |> List.last() |> elem(0) |> to_string()
      {200, %{"entries" => json, "next_cursor" => next}}
    end

    test "two nodes with unequal histories, pressed until the end, skip no row", %{conn: conn} do
      actor = fresh("actor")
      base = System.system_time(:millisecond) - 86_400_000
      {long, long_log} = trail_node(for seq <- 1..250, do: {seq, base + seq * 1_000})
      # Both longer than a page, spaced differently: each press cuts one of
      # them short, and the short node's newest rows wait a press.
      {short, _short_log} = trail_node(for seq <- 1..140, do: {seq, base + seq * 7_000})

      {:ok, view, _html} = live(conn, ~p"/activity?#{[actor: actor]}")
      assert row_ids(view) == []

      press_until_done(view)
      assert has_element?(view, "#activity-newest", "Back to the newest")
      refute has_element?(view, "#activity-older")

      expected =
        (for(seq <- 1..250, do: {base + seq * 1_000, long.id, seq}) ++
           for(seq <- 1..140, do: {base + seq * 7_000, short.id, seq}))
        |> Enum.sort(:desc)
        |> Enum.map(&Feed.dom_id({:row, &1, "route.update"}))

      assert row_ids(view) == expected

      queries = long_log.()
      assert Enum.all?(queries, &(&1["limit"] == "100" and &1["actor"] == actor))
      assert Enum.map(queries, & &1["cursor"]) == [nil, nil, "151", "51"]
    end

    defp press_until_done(view) do
      unless has_element?(view, "#activity-older-done") do
        view |> element("#activity-older") |> render_click()
        render_async(view, 30_000)
        press_until_done(view)
      end
    end

    test "a node that refuses the token ends the session", %{conn: conn} do
      trail_node(fn _conn -> {401, %{"error" => "unauthenticated"}} end)
      {:ok, view, _html} = live(conn, ~p"/activity?#{[actor: fresh("actor")]}")

      view |> element("#activity-older") |> render_click()
      assert_redirect(view, "/sign-in", 30_000)
    end

    test "a node that does not answer is named, and the others' rows are shown", %{conn: conn} do
      actor = fresh("actor")
      base = System.system_time(:millisecond) - 3_600_000
      {down, _log} = trail_node(fn _conn -> {503, %{"error" => "store_unavailable"}} end)
      {_up, _log} = trail_node([{1, base}, {2, base + 1_000}])

      {:ok, view, _html} = live(conn, ~p"/activity?#{[actor: actor]}")
      view |> element("#activity-older") |> render_click()
      render_async(view, 30_000)

      assert length(row_ids(view)) == 2
      assert has_element?(view, "#activity-older-partial", down.id)
      assert has_element?(view, "#activity-older-partial", "did not answer")
    end
  end

  describe "events" do
    defp suspended(subject, fields \\ %{}) do
      event =
        Map.merge(
          %{
            "specversion" => "1.0",
            "id" => UUID.v7(),
            "source" => "urn:ankusa:instance:default",
            "type" => "io.ankusa.tenant.suspended",
            "subject" => subject,
            "time" => DateTime.utc_now() |> DateTime.to_iso8601(),
            "data" => %{"mode" => "reject"},
            "actor" => "alice",
            "instance" => "default",
            "sequence" => "7"
          },
          fields
        )

      body = JSON.encode!(event)

      message =
        JSON.encode!(%{
          "v" => 1,
          "id" => event["id"],
          "source_id" => "ankusa:lifecycle",
          "tenant_id" => subject,
          "received_at" => System.system_time(:millisecond),
          "content_type" => "application/cloudevents+json",
          "size" => byte_size(body),
          "sha256" => Base.encode16(:crypto.hash(:sha256, body), case: :lower),
          "body_base64" => Base.encode64(body)
        })

      {event, message}
    end

    defp intake, do: Events.intake(poke: fn _ids -> :ok end)

    test "an event arrives as a row; another source's copy adds that source", %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tab: "events"]}")
      tenant = fresh("evt")
      {event, message} = suspended(tenant)

      assert Events.ingest(:nats, message, intake()) == :accepted
      assert eventually(fn -> has_element?(view, "#events", tenant) end, 3_000)

      [%{seq: seq}] = Enum.filter(Events.recent(50), &(&1.event.id == event["id"]))
      assert has_element?(view, ~s|#evt-#{seq} [data-sources="nats"]|)
      assert has_element?(view, ~s|#evt-#{seq} a[href="/tenants/#{tenant}"]|)
      assert has_element?(view, "#evt-#{seq}", "tenant.suspended")

      assert Events.ingest(:redis, message, intake()) == :duplicate

      assert eventually(
               fn -> has_element?(view, ~s|#evt-#{seq} [data-sources="nats,redis"]|) end,
               3_000
             )

      view |> element("#evt-#{seq}") |> render_click()
      assert_patch(view, ~p"/activity?#{[tab: "events", event: seq]}")
      assert has_element?(view, "#activity-event-json", event["id"])
      assert has_element?(view, "#activity-event-panel", "NATS, Redis")
    end

    test "a replayed event says so", %{conn: conn} do
      tenant = fresh("evt")
      {_event, message} = suspended(tenant, %{"replayid" => UUID.v7()})
      assert Events.ingest(:kafka, message, intake()) == :accepted

      {:ok, view, _html} = live(conn, ~p"/activity?#{[tab: "events"]}")
      [%{seq: seq}] = Enum.filter(Events.recent(50), &(&1.event.subject == tenant))
      assert has_element?(view, ~s|#evt-#{seq} [data-mark="replayed"]|, "Replayed")
    end

    test "with no source configured: how to configure one, and where each node publishes",
         %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/activity?#{[tab: "events"]}")

      assert has_element?(view, "#activity-no-source", "ANKUSA_CONSOLE_EVENTS")

      assert eventually(
               fn -> has_element?(view, ~s|#activity-publisher-a [data-sink="nats"]|) end,
               10_000
             )

      assert has_element?(view, ~s|#activity-publisher-a [data-sink="kafka"][data-heard="false"]|)
      assert has_element?(view, "#activity-publisher-a", "from its audit trail every 2 s")
      refute has_element?(view, ~s|#activity-publisher-a [data-warning]|)

      assert has_element?(
               view,
               ~s|#activity-publisher-b [data-warning="redis"]|,
               "b publishes to Redis and nothing here subscribes"
             )
    end

    test "three connected sources, and the nodes they hear" do
      now = System.system_time(:millisecond)

      sources =
        for {source, address} <- [
              nats: "console.>",
              kafka: "console.lifecycle",
              redis: "console.lifecycle"
            ],
            do: %{
              source: source,
              address: address,
              status: :connected,
              since_ms: now,
              events: 3,
              last_event_ms: now - 4_000
            }

      nodes = [
        %{
          node_id: "a",
          known?: true,
          sinks: [
            %{type: :nats, address: "console.lifecycle", heard?: true},
            %{type: :kafka, address: "console.lifecycle", heard?: true}
          ],
          audit_only?: false,
          warning: nil
        },
        %{
          node_id: "b",
          known?: true,
          sinks: [%{type: :redis, address: "console.lifecycle", heard?: false}],
          audit_only?: true,
          warning: %{backlog: 1_234}
        },
        %{node_id: "c", known?: false, sinks: [], audit_only?: true, warning: nil}
      ]

      html =
        (&ActivityLive.intake/1)
        |> render_component(sources: sources, nodes: nodes)
        |> LazyHTML.from_fragment()

      connected = LazyHTML.query(html, ~s|#activity-sources [data-source-status="connected"]|)
      assert Enum.count(connected) == 3
      assert LazyHTML.text(LazyHTML.query(html, "#activity-source-nats")) =~ "3 events received"

      heard = LazyHTML.query(html, ~s|#activity-publisher-a [data-heard="true"]|)
      assert Enum.count(heard) == 2

      warning = LazyHTML.text(LazyHTML.query(html, ~s|#activity-publisher-b [data-warning]|))
      assert warning =~ "1234 audit rows wait in its outbox"
      assert LazyHTML.text(LazyHTML.query(html, "#activity-publisher-c")) =~ "not known yet"
      assert Enum.empty?(LazyHTML.query(html, "#activity-no-source"))
    end
  end
end
