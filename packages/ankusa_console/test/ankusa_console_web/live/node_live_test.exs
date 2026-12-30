defmodule AnkusaConsoleWeb.NodeLiveTest do
  # The page reads the application's node and snapshot tables and its "fleet"
  # and "changed" topics; a node of its own is a stub on a free port, added to
  # the node table for one test. Two tests read node a of the test fleet.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [stub_node: 1, fresh: 1, eventually: 2]

  alias AnkusaConsole.{ConfigFixture, Fleet}
  alias AnkusaConsole.Fleet.{Node, Snapshot}

  @nodes :ankusa_console_nodes

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn}, do: {:ok, conn: sign_in(conn)}

  # A node of the fleet for this test only, answering as `answer` says, with
  # no snapshot until the test puts one.
  defp fake_node(answer \\ fn _conn -> {404, %{error: "not_found"}} end) do
    %{port: port} = stub_node(answer)
    id = fresh("node")
    node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
    :ets.insert(@nodes, {id, node})

    on_exit(fn ->
      :ets.delete(@nodes, id)
      Snapshot.delete(id, Snapshot.tables())
    end)

    node
  end

  # What a poller does: the snapshot written, then announced.
  defp put_snapshot(id, fields) do
    snapshot = struct!(Snapshot.new(id, System.system_time(:millisecond)), fields)
    Snapshot.put(snapshot, Snapshot.tables())
    Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "fleet", {:fleet, :node, id})
  end

  defp healthy(fields \\ []) do
    Keyword.merge(
      [
        status: :healthy,
        checked_at_ms: System.system_time(:millisecond),
        health: %{instance: "edge-1", version: "0.8.0", roles: ["dispatch", "edge"]},
        ready: %{status: :ready, checks: %{"store" => "ok"}, reasons: %{}}
      ],
      fields
    )
  end

  # A stub whose every `/v1/config` request is reported to the test, with the
  # token it came with, and answered by `answer`.
  defp config_node(answer) do
    test = self()

    fake_node(fn conn ->
      send(test, {:asked, conn.request_path, Plug.Conn.get_req_header(conn, "authorization")})
      answer.()
    end)
  end

  describe "the header and the checks" do
    test "say what the node is and how it stands", %{conn: conn} do
      node = fake_node()
      put_snapshot(node.id, healthy())

      {:ok, view, html} = live(conn, ~p"/nodes/#{node.id}")

      assert html =~ "Node #{node.id}"
      assert page_title(view) == "Node #{node.id} · Ankusa console"

      assert view |> element(~s|[data-fact="address"]|) |> render() =~
               "http://127.0.0.1:#{node.port}"

      assert view |> element(~s|[data-fact="instance"]|) |> render() =~ "edge-1"
      assert view |> element(~s|[data-fact="version"]|) |> render() =~ "0.8.0"
      assert view |> element(~s|[data-fact="roles"]|) |> render() =~ "dispatch, edge"
      assert has_element?(view, ~s|#node-status[data-status="node:healthy"]|, "Healthy")
      assert has_element?(view, ~s|#rail a[aria-current="page"][data-destination="overview"]|)
      assert has_element?(view, ~s|#node-tab-checks[aria-selected="true"]|)
    end

    test "every check of /ready is a row, and a failing one shows its reason", %{conn: conn} do
      node = fake_node()

      ready = %{
        status: :unavailable,
        checks: %{"store" => "failing", "archive" => "ok", "mystery" => "failing"},
        reasons: %{"store" => "no_space", "mystery" => "weird_code"}
      }

      put_snapshot(node.id, healthy(status: :not_ready, ready: ready))
      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}")

      assert has_element?(view, "#node-ready", "unavailable (503)")
      assert has_element?(view, ~s|[data-check="archive"]|)

      store = view |> element("tr", "The node's store takes a synced write.") |> render()
      assert store =~ ~s|data-status="check:failing"|
      assert store =~ ~s|data-reason="no_space"|
      assert store =~ "The disk is full."
      assert store =~ "Yes"

      # A check or a reason the doc does not name is shown as the node wrote it.
      mystery = view |> element("tr", "mystery") |> render()
      assert mystery =~ ~s|data-reason="weird_code"|
      assert mystery =~ ~s|data-status="check:failing"|
    end

    test "node a of the test fleet: its roles and its store check, from its poller", %{
      conn: conn
    } do
      eventually(fn -> match?(%{health: %{}, ready: %{}}, Fleet.snapshot("a")) end, 10_000)
      {:ok, view, _html} = live(conn, ~p"/nodes/a")

      assert view |> element(~s|[data-fact="roles"]|) |> render() =~ "dispatch, edge, storage"
      assert has_element?(view, ~s|[data-check="store"]|)
      assert view |> element(~s|[data-fact="address"]|) |> render() =~ "http://127.0.0.1:4102"
    end

    test "the page follows the node live, and keeps an unreachable node's last snapshot", %{
      conn: conn
    } do
      node = fake_node()
      put_snapshot(node.id, healthy())
      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}")
      refute has_element?(view, ~s|[data-reason]|)

      ready = %{
        status: :ready,
        checks: %{"store" => "ok", "backlog" => "failing"},
        reasons: %{"backlog" => "over_threshold"}
      }

      put_snapshot(node.id, healthy(status: :degraded, ready: ready))

      assert eventually(
               fn -> has_element?(view, ~s|#node-status[data-status="node:degraded"]|) end,
               2_000
             )

      assert has_element?(view, ~s|[data-reason="over_threshold"]|)
      refute has_element?(view, "#node-stale")

      put_snapshot(node.id, healthy(status: :unreachable, ready: ready))

      assert eventually(fn -> has_element?(view, "#node-stale") end, 2_000)
      assert has_element?(view, ~s|#node-status[data-status="node:unreachable"]|)
      # What it last said is still on the page.
      assert has_element?(view, ~s|[data-reason="over_threshold"]|)
    end

    test "an id the fleet does not have is the empty state, with a link to the overview", %{
      conn: conn
    } do
      {:ok, view, _html} = live(conn, ~p"/nodes/nope-not-a-node")

      assert has_element?(view, "#node-unknown", "The fleet has no node nope-not-a-node")
      assert has_element?(view, ~s|#node-unknown a[href="/"]|, "Open the overview")
      refute has_element?(view, "#node-tab-checks")
    end

    test "an unknown tab is the checks", %{conn: conn} do
      node = fake_node()
      put_snapshot(node.id, healthy())
      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=bogus")

      assert has_element?(view, "#node-checks")
    end
  end

  describe "the queue" do
    test "its numbers, the six series and the busiest tenants", %{conn: conn} do
      node = fake_node()

      put_snapshot(
        node.id,
        healthy(
          wal: %{next_seq: 42, hooks: 7, deliveries: 3, disk_bytes: 2048},
          gauges: %{queue_pending: 12_480.0, dlq_rows: 3, quarantine_max_bytes: 1_048_576},
          rates: %{dead_lettered: 0.5},
          series: %{ingest_committed: [1.0, 2.0, 4.5], queue_pending: [10, 12_480]},
          top_tenants: [
            %{tenant: "acme", pending: 5.0, inflight: 1, ingest_rate: 2.5},
            %{tenant: "not a tenant!", pending: 1, inflight: 0, ingest_rate: 0.0}
          ]
        )
      )

      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=queue")

      assert has_element?(view, "#q-pending", "12\u202F480")
      assert has_element?(view, "#wal-next-seq", "42")
      assert has_element?(view, "#wal-disk", "2.0 KiB")
      assert has_element?(view, "#dlq-rows", "3")
      assert has_element?(view, "#dlq-rate", "0.5")
      assert has_element?(view, "#pen-bytes", "of 1.0 MiB")
      assert has_element?(view, "#q-scheduled", "—")

      assert has_element?(view, ~s|[data-series="ingest_committed"]|, "4.5")
      assert has_element?(view, ~s|[data-series="queue_pending"]|, "12\u202F480")
      assert has_element?(view, ~s|[data-series="dlq_rows"]|, "No sample yet.")
      series = view |> render() |> LazyHTML.from_fragment() |> LazyHTML.query("[data-series]")
      assert Enum.count(series) == 6

      assert has_element?(view, ~s|#node-tenants a[href="/tenants/acme"]|, "acme")
      assert has_element?(view, "#node-tenants", "not a tenant!")
      refute has_element?(view, ~s|#node-tenants a[href^="/tenants/not"]|)
      assert has_element?(view, ~s|a[href="/dlq?node=#{node.id}"]|)
    end

    test "a node without a disk queue, and one whose metrics carry no tenant", %{conn: conn} do
      node = fake_node()

      put_snapshot(
        node.id,
        healthy(wal: :disabled, facts: %AnkusaConsole.Fleet.Facts{metrics_detail: :none})
      )

      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=queue")

      assert has_element?(view, "#node-wal-disabled", "wal.type: none")
      refute has_element?(view, "#wal-next-seq")
      assert has_element?(view, "#node-tenants", "metrics.detail: none")
    end
  end

  describe "the config" do
    test "is read once, with the operator's token, when the tab opens; never on the dead render",
         %{conn: conn} do
      node = config_node(fn -> {200, ConfigFixture.body()} end)
      put_snapshot(node.id, healthy())

      assert conn |> get(~p"/nodes/#{node.id}?tab=config") |> html_response(200) =~
               ~s|data-skeleton="kv"|

      refute_received {:asked, _, _}

      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=config")
      render_async(view)

      assert_received {:asked, "/v1/config", ["Bearer alice-operator-token"]}
      refute_received {:asked, _, _}
      assert has_element?(view, ~s|li[data-path="admin.auth.tokens[0].sha256"]|, "[REDACTED]")

      view |> element("#node-config-filter") |> render_change(%{"q" => "overrides"})
      assert_patch(view, ~p"/nodes/#{node.id}?#{[tab: "config", q: "overrides"]}")

      assert has_element?(view, ~s|li[data-path="rate_limits.overrides"]|, ~s("node"))
      refute has_element?(view, ~s|li[data-path="data_dir"]|)
      assert has_element?(view, "#node-config-count", "1 of")
      # The filter reads nothing again.
      refute_received {:asked, _, _}

      view |> element("#node-config-filter") |> render_change(%{"q" => "no such key"})
      assert has_element?(view, "#node-config-none", "no such key")

      # Leaving the tab drops the body; coming back reads it again.
      view |> element("#node-tab-checks") |> render_click()
      refute has_element?(view, "#node-config")
      view |> element("#node-tab-config") |> render_click()
      render_async(view)
      assert_received {:asked, "/v1/config", _}
    end

    test "node a of the test fleet: typing overrides finds rate_limits.overrides", %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/nodes/a?tab=config")
      render_async(view, 10_000)

      assert has_element?(view, ~s|li[data-path="data_dir"]|)
      view |> element("#node-config-filter") |> render_change(%{"q" => "overrides"})

      assert has_element?(view, ~s|li[data-path="rate_limits.overrides"]|)
      refute has_element?(view, ~s|li[data-path="data_dir"]|)
    end

    test "a token that may not read it is told so, and Retry reads again", %{conn: conn} do
      {:ok, answers} =
        Agent.start_link(fn -> [{403, %{error: "forbidden", scope: "config:read"}}] end)

      node =
        config_node(fn ->
          Agent.get_and_update(answers, fn
            [answer | rest] -> {answer, rest}
            [] -> {{200, %{"data_dir" => "/var/lib/ankusa"}}, []}
          end)
        end)

      put_snapshot(node.id, healthy())
      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=config")
      render_async(view)

      assert has_element?(view, "#node-config-error", "This token lacks config:read.")

      view |> element("#node-config-error button", "Retry") |> render_click()
      render_async(view)

      assert has_element?(view, ~s|li[data-path="data_dir"]|)
    end

    test "a token the node refuses ends the session", %{conn: conn} do
      node = config_node(fn -> {401, %{error: "unauthenticated"}} end)
      put_snapshot(node.id, healthy())

      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=config")
      assert_redirect(view, "/sign-in", 3_000)
    end

    test "is read again when the node's config changed, and not for another node's", %{
      conn: conn
    } do
      node = config_node(fn -> {200, %{"data_dir" => "/var/lib/ankusa"}} end)
      put_snapshot(node.id, healthy())
      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=config")
      render_async(view)
      assert_received {:asked, "/v1/config", _}

      Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "changed", {:changed, :node_config, "other"})
      refute_receive {:asked, _, _}, 1_500

      Phoenix.PubSub.broadcast(AnkusaConsole.PubSub, "changed", {:changed, :node_config, node.id})
      assert_receive {:asked, "/v1/config", _}, 3_000
    end

    test "an unreachable node is not asked, and is read once it answers again", %{conn: conn} do
      node = config_node(fn -> {200, %{"data_dir" => "/var/lib/ankusa"}} end)
      put_snapshot(node.id, healthy(status: :unreachable))

      {:ok, view, _html} = live(conn, ~p"/nodes/#{node.id}?tab=config")
      render_async(view)

      assert has_element?(view, "#node-config-error", "#{node.id} did not answer.")
      refute_received {:asked, _, _}

      put_snapshot(node.id, healthy())
      assert_receive {:asked, "/v1/config", _}, 3_000
      assert eventually(fn -> has_element?(view, ~s|li[data-path="data_dir"]|) end, 2_000)
    end
  end
end
