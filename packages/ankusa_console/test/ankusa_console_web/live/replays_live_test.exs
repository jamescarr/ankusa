defmodule AnkusaConsoleWeb.ReplaysLiveTest do
  # The Replays page. A dispatch node of its own is a stub on a free port,
  # added to the application's node table with a snapshot and a row of jobs
  # for one test, so its jobs and answers are the test's to choose. A write
  # also reaches the real nodes a and b of the test fleet: every job it starts
  # is for a tenant of the test's own, and a patch of a stub's job is answered
  # `404` by them.
  use AnkusaConsoleWeb.ConnCase, async: false

  import Phoenix.LiveViewTest
  import AnkusaConsole.FleetCase, only: [stub_node: 1, fresh: 1, eventually: 2]

  alias AnkusaConsole.{Fleet, UUID}
  alias AnkusaConsole.Fleet.{Facts, Node, Snapshot}
  alias AnkusaConsole.Fleet.Probe.Replays, as: Probe

  @nodes :ankusa_console_nodes

  setup_all do
    AnkusaConsole.FleetCase.ensure_fleet!()
  end

  setup %{conn: conn} do
    eventually(
      fn -> Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1))) end,
      30_000
    )

    {:ok, conn: sign_in(conn)}
  end

  # A dispatch node of the fleet for this test only, listing `jobs`, and
  # answering every request as `answer` says; every request it is sent is
  # kept, as `{method, path, body}`.
  defp dispatch_node(jobs, answer \\ fn _conn -> {200, %{}} end) do
    {:ok, log} = Agent.start_link(fn -> [] end)

    %{port: port} =
      stub_node(fn conn ->
        Agent.update(log, &[{conn.method, conn.request_path, conn.assigns.body} | &1])
        answer.(conn)
      end)

    id = fresh("rplv")
    node = %Node{id: id, label: id, scheme: "http", host: "127.0.0.1", port: port}
    nodes = Fleet.nodes()
    :ets.insert(@nodes, [{:nodes, nodes ++ [node]}, {id, node}])

    on_exit(fn ->
      :ets.insert(@nodes, {:nodes, nodes})
      :ets.delete(@nodes, id)
      Snapshot.delete(id, Snapshot.tables())
      Probe.delete(id)
    end)

    health = %{"instance" => id, "version" => "0.8.0", "roles" => ["dispatch", "edge"]}

    snapshot = %{
      Snapshot.new(id, System.system_time(:millisecond))
      | status: :healthy,
        facts: Facts.derive(health, %{"wal" => %{"type" => "disk"}})
    }

    Snapshot.put(snapshot, Snapshot.tables())
    put_jobs(id, jobs)
    {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
  end

  defp put_jobs(id, jobs), do: :ets.insert(Probe.table(), {id, Enum.flat_map(jobs, &Probe.job/1)})

  defp job(id, fields) do
    Map.merge(
      %{
        "id" => id,
        "kind" => "dlq",
        "state" => "running",
        "filter" => %{"tenants" => ["acme"], "source_id" => "dead", "error_class" => "permanent"},
        "rate" => 250,
        "max_lag_ms" => 2000,
        "created_at" => System.system_time(:millisecond),
        "updated_at" => System.system_time(:millisecond),
        "finished_at" => nil,
        "moved" => 3,
        "scanned" => 7,
        "skipped" => 1,
        "delivered" => 2,
        "dead" => 1,
        "error" => nil
      },
      Map.new(fields, fn {k, v} -> {to_string(k), v} end)
    )
  end

  test "the list: a row per job, its nodes' states, its counters; the panel per node",
       %{conn: conn} do
    id = UUID.v7()
    {node, _log} = dispatch_node([job(id, state: "paused", error: "auto-paused: sink down")])

    {:ok, view, _html} = live(conn, ~p"/replays")

    row = "#replay-#{id}"
    assert has_element?(view, row, "Dead letters")
    assert has_element?(view, row, "tenant acme · source dead · permanent")
    assert has_element?(view, ~s|#{row} [data-node="#{node.id}"] [data-status="replay:paused"]|)
    assert has_element?(view, row, "250/s")

    view |> element(row) |> render_click()
    assert_patch(view, ~p"/replays?#{[job: id]}")

    assert has_element?(view, "#replay-panel", id)
    assert has_element?(view, "#replay-moved", "3")
    assert has_element?(view, "#replay-node-#{node.id}", "auto-paused: sink down")
    assert has_element?(view, "#replay-node-#{node.id}", "7")
    assert has_element?(view, "#replay-resume")
    refute has_element?(view, "#replay-pause")
    assert has_element?(view, "#replay-cancel")
    assert has_element?(view, ~s|#replay-rate-input[value="250"]|)
  end

  test "a job no node lists says so", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/replays?#{[job: UUID.v7()]}")
    assert has_element?(view, "#replay-unknown", "No node lists this job")
  end

  test "a new job's row arrives on \"changed\" without a reload", %{conn: conn} do
    {node, _log} = dispatch_node([])
    {:ok, view, _html} = live(conn, ~p"/replays")

    id = UUID.v7()
    put_jobs(node.id, [job(id, state: "done")])
    refute has_element?(view, "#replay-#{id}")

    send(view.pid, {:changed, :replay, id})

    assert eventually(
             fn ->
               render_async(view)
               has_element?(view, ~s|#replay-#{id} [data-status="replay:done"]|)
             end,
             5_000
           )
  end

  test "Pause goes to every node; the one with the job applies it", %{conn: conn} do
    id = UUID.v7()

    {node, log} =
      dispatch_node([job(id, state: "running")], fn _conn ->
        {200, job(id, state: "paused")}
      end)

    {:ok, view, _html} = live(conn, ~p"/replays?#{[job: id]}")
    view |> element("#replay-pause") |> render_click()
    render_async(view, 15_000)

    assert [{"PATCH", path, body}] = log.()
    assert path == "/v1/replays/#{id}"
    assert JSON.decode!(body) == %{"state" => "paused"}

    assert has_element?(view, ~s|#replay-result [data-node="#{node.id}"][data-result="applied"]|)
    assert has_element?(view, ~s|#replay-result [data-node="a"][data-result="skipped"]|)
    assert has_element?(view, "#replay-result", "a does not have this job.")

    # The rate goes the same way.
    view |> form("#replay-rate", rate: "40") |> render_submit()
    render_async(view, 15_000)
    assert JSON.decode!(elem(List.last(log.()), 2)) == %{"rate" => 40}

    view |> form("#replay-rate", rate: "0") |> render_submit()
    assert has_element?(view, "#replay-rate-error", "From 1 to 100,000")
  end

  test "Cancel is asked first, then sent", %{conn: conn} do
    id = UUID.v7()
    {_node, log} = dispatch_node([job(id, state: "running")])

    {:ok, view, _html} = live(conn, ~p"/replays?#{[job: id]}")
    assert has_element?(view, "#replay-cancel-confirm", "cannot be resumed")
    view |> element("#replay-cancel-confirm button", "Cancel the job") |> render_click()
    render_async(view, 15_000)

    assert [{"PATCH", _path, body}] = log.()
    assert JSON.decode!(body) == %{"state" => "cancelled"}
  end

  test "a 401 from a node ends the session", %{conn: conn} do
    id = UUID.v7()

    {_node, _log} =
      dispatch_node([job(id, [])], fn _conn -> {401, %{"error" => "unauthenticated"}} end)

    {:ok, view, _html} = live(conn, ~p"/replays?#{[job: id]}")
    view |> element("#replay-pause") |> render_click()
    assert_redirect(view, "/sign-in", 15_000)
  end

  test "New from the dead letters: prefilled, checked, reviewed, started under one id",
       %{conn: conn} do
    tenant = fresh("rplnew")

    {node, log} =
      dispatch_node([], fn conn ->
        {202, job(JSON.decode!(conn.assigns.body)["job_id"], state: "done")}
      end)

    since = "1767000000000"
    path = ~p"/replays?#{[new: "dlq", tenant: tenant, error_class: "permanent", since: since]}"
    {:ok, view, _html} = live(conn, path)

    refute has_element?(view, "#replay-new-button")
    assert has_element?(view, ~s|#replay-tenant[value="#{tenant}"]|)
    assert has_element?(view, ~s|#replay-error-class option[selected][value="permanent"]|)
    assert has_element?(view, ~s|#replay-since[value="2025-12-29T09:20:00"]|)

    view |> form("#replay-form", replay: %{sink: "-1"}) |> render_change()
    assert has_element?(view, "#replay-form", "0 or more")
    assert has_element?(view, "#replay-review-button[disabled]")

    view |> form("#replay-form", replay: %{sink: "0"}) |> render_change()
    view |> form("#replay-form") |> render_submit()

    assert has_element?(view, "#replay-review", "tenant #{tenant} · sink 0 · permanent")
    assert has_element?(view, "#replay-review-nodes", "a, b and #{node.id}")
    assert has_element?(view, "#replay-start", "Start on 3 nodes")

    view |> element("#replay-start") |> render_click()
    render_async(view, 15_000)

    assert [{"POST", "/v1/replays", body}] = log.()
    body = JSON.decode!(body)

    assert Map.delete(body, "job_id") == %{
             "kind" => "dlq",
             "tenant" => tenant,
             "error_class" => "permanent",
             "since" => 1_767_000_000_000,
             "sink" => 0
           }

    job_id = body["job_id"]
    assert_patch(view, ~p"/replays?#{[job: job_id]}")
    assert has_element?(view, ~s|#replay-result [data-node="#{node.id}"][data-result="applied"]|)
    assert has_element?(view, ~s|#replay-result [data-node="a"][data-result="applied"]|)
  end

  test "a node that already runs the same job under another id says which", %{conn: conn} do
    other = UUID.v7()
    {node, _log} = dispatch_node([], fn _conn -> {200, job(other, state: "running")} end)

    {:ok, view, _html} = live(conn, ~p"/replays?#{[new: "dlq", tenant: fresh("rplother")]}")
    view |> form("#replay-form") |> render_submit()
    view |> element("#replay-start") |> render_click()
    render_async(view, 15_000)

    assert has_element?(view, "#replay-others", "#{node.id} already runs a job")
    assert has_element?(view, ~s|#replay-others a[href="/replays?job=#{other}"]|)
  end

  test "a time too far for a date is refused, not shown", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/replays?#{[new: "dlq", since: "999999999999999999"]}")
    view |> form("#replay-form") |> render_submit()
    assert has_element?(view, "#replay-form", "A time, in unix milliseconds.")
    refute has_element?(view, "#replay-review")
  end

  test "New for the pen names the nodes that cannot release theirs", %{conn: conn} do
    {:ok, view, _html} =
      live(conn, ~p"/replays?#{[new: "quarantine", tenant: "acme", class: "policy"]}")

    assert has_element?(view, "#replay-class-policy[checked]")
    assert has_element?(view, "#replay-reason")
    refute has_element?(view, "#replay-sink")

    view |> form("#replay-form", replay: %{reason: "suspended"}) |> render_change()
    view |> form("#replay-form") |> render_submit()

    assert has_element?(view, "#replay-review", "Quarantine (policy)")
    assert has_element?(view, "#replay-review", "tenant acme · while suspended")

    view |> element("#replay-edit") |> render_click()
    assert has_element?(view, "#replay-form")

    view |> element("#replay-kind-dlq") |> render_click()
    assert_patch(view, ~p"/replays?#{[new: "dlq", tenant: "acme"]}")
    assert has_element?(view, "#replay-sink")
  end
end
