defmodule AnkusaConsole.Fleet.Probe.AuditTest do
  # The audit probe against stub nodes whose trail each test scripts, and
  # against node a of the test fleet. Each test writes to its own activity
  # table, alerts and "changed" topic, never the running console's.
  use AnkusaConsole.FleetCase, async: true

  alias AnkusaConsole.{Activity, Alerts, Changed, Credential, Fleet}
  alias AnkusaConsole.Activity.Row
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Probe.Audit

  @base_ms 1_798_000_000_000

  setup do
    key = System.unique_integer([:positive])
    activity = :"audit_activity_#{key}"
    table = :"audit_activity_table_#{key}"
    alerts = :"audit_alerts_#{key}"
    topics = %{activity: "activity-#{key}", changed: "changed-#{key}", alerts: "alerts-#{key}"}

    start_supervised!({Activity, name: activity, table: table})
    start_supervised!({Alerts, name: alerts, topic: topics.alerts})
    changed_table = Changed.create_table(:"audit_changed_#{key}")

    :ok = Activity.subscribe(topics.activity)
    :ok = Changed.subscribe(topics.changed)
    :ok = Alerts.subscribe(topics.alerts)

    state =
      Audit.init(nil,
        activity: activity,
        activity_topic: topics.activity,
        changed: [table: changed_table, topic: topics.changed],
        alerts: alerts
      )

    %{state: state, table: table}
  end

  defp service, do: Credential.service(token(:service))

  defp iso(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  defp row(seq, action, fields \\ []) do
    Map.merge(
      %{
        "seq" => seq,
        "at" => iso(@base_ms + seq * 1_000),
        "actor" => "alice",
        "action" => action,
        "tenant" => "t#{seq}",
        "resource" => "t#{seq}",
        "result" => "ok"
      },
      Map.new(fields, fn {key, value} -> {Atom.to_string(key), value} end)
    )
  end

  # Rows newest first, as a node lists them.
  defp rows(range, action \\ "rate_limit.put"),
    do: range |> Enum.map(&row(&1, action)) |> Enum.sort_by(& &1["seq"], :desc)

  # A stub node serving `GET /v1/audit` from a trail the test can change, as
  # a node pages it (newest first, an exclusive `cursor`), counting requests.
  defp trail(rows) do
    {:ok, agent} = Agent.start_link(fn -> %{rows: rows, requests: []} end)

    %{port: port} =
      stub_node(fn %{request_path: "/v1/audit", query_params: query} ->
        Agent.get_and_update(agent, fn state ->
          limit = String.to_integer(Map.get(query, "limit", "100"))

          rows =
            case query["cursor"] do
              nil -> state.rows
              cursor -> Enum.drop_while(state.rows, &(&1["seq"] >= String.to_integer(cursor)))
            end

          {page, rest} = Enum.split(rows, limit)
          next = if rest != [] and page != [], do: Integer.to_string(List.last(page)["seq"])
          answer = {200, %{entries: page, next_cursor: next}}
          {answer, %{state | requests: state.requests ++ [query]}}
        end)
      end)

    node = %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
    {node, agent}
  end

  defp set_rows(agent, rows), do: Agent.update(agent, &%{&1 | rows: rows})

  defp take_requests(agent),
    do: Agent.get_and_update(agent, &{&1.requests, %{&1 | requests: []}})

  defp run!(node, state) do
    assert {:ok, %{audit: :following}, state} = Audit.run(node, service(), state)
    state
  end

  defp drain(acc \\ []) do
    receive do
      {kind, _, _} = message when kind == :changed -> drain([message | acc])
      {:activity, _} = message -> drain([message | acc])
      {:alert, _} = message -> drain([message | acc])
    after
      100 -> Enum.reverse(acc)
    end
  end

  defp changed(messages), do: for({:changed, kind, key} <- messages, do: {kind, key})

  defp every_kind_all, do: Enum.map(Audit.kinds(), &{&1, :all})

  test "the first run reads 50 rows as history and announces nothing", ctx do
    {node, agent} = trail(rows(1..60))
    state = run!(node, ctx.state)

    assert [%{"limit" => "50"}] = take_requests(agent)
    assert length(Activity.recent(100, table: ctx.table)) == 50
    assert state.newest == {60, iso(@base_ms + 60_000)}
    assert drain() == []

    # Nothing new: one request, nothing said.
    run!(node, state)
    assert [%{"limit" => "1"}] = take_requests(agent)
    assert drain() == []
  end

  test "new rows: recorded, announced oldest first, one hint per subject, alerts", ctx do
    {node, agent} = trail(rows(1..2))
    state = run!(node, ctx.state)
    take_requests(agent)
    id = node.id

    new = [
      row(3, "rate_limit.put", tenant: "acme", resource: "acme"),
      row(4, "quota.reset", tenant: "acme", resource: "acme"),
      row(5, "tenant.suspend", tenant: "globex", resource: "globex"),
      row(6, "tenant.resume", tenant: "initech", resource: "initech", result: "failed"),
      row(7, "route.create", tenant: "acme", resource: "r1"),
      row(8, "ip_rules.put", tenant: nil, resource: "ip_rules"),
      row(9, "source.create", tenant: "acme", resource: "acme.billing"),
      row(10, "replay.create", tenant: nil, resource: "0190a3c2-job"),
      row(11, "quarantine.purge", tenant: nil, resource: nil),
      row(12, "dlq.purge", tenant: nil, resource: nil),
      row(13, "config.reload", tenant: nil, resource: nil),
      row(14, "log_level.put", tenant: nil, resource: nil),
      row(15, "something.else", tenant: nil, resource: nil)
    ]

    set_rows(agent, Enum.reverse(new) ++ rows(1..2))
    state = run!(node, state)

    assert [%{"limit" => "1"}, %{"limit" => "200"}] = take_requests(agent)
    assert state.newest == {15, iso(@base_ms + 15_000)}
    messages = drain()

    assert [{:activity, announced}] = for({:activity, _} = m <- messages, do: m)
    assert Enum.map(announced, & &1.seq) == Enum.to_list(3..15)

    assert changed(messages) == [
             {:tenant, "acme"},
             {:tenant, "globex"},
             {:tenant, "initech"},
             {:route, "r1"},
             {:ip_rules, :all},
             {:source, {"acme", "billing"}},
             {:replay, "0190a3c2-job"},
             {:quarantine, id},
             {:dlq, id},
             {:node_config, id}
           ]

    assert [{:alert, alert}] = for({:alert, _} = m <- messages, do: m)

    assert alert == %{
             type: "io.ankusa.tenant.suspended",
             subject: "globex",
             time: iso(@base_ms + 5_000),
             node_id: id
           }

    assert length(Activity.recent(100, table: ctx.table)) == 15
  end

  test "more than 20 tenants in a run is one hint for all of them; 20 is 20", ctx do
    {node, agent} = trail(rows(1..1))
    state = run!(node, ctx.state)

    set_rows(agent, rows(1..31))
    state = run!(node, state)
    assert changed(drain()) == [{:tenant, :all}]

    set_rows(agent, rows(1..51))
    run!(node, state)
    assert changed(drain()) |> Enum.map(&elem(&1, 1)) == for(n <- 32..51, do: "t#{n}")
  end

  test "a row that names no subject is a hint for all", %{state: state} do
    bulk = %Row{node_id: "a", seq: 1, at_ms: 0, at: iso(0), action: "rate_limit.bulk"}
    assert Audit.change(bulk, "a") == [{:tenant, :all}]

    rows = [%{bulk | action: "rate_limit.put", tenant: "acme"}, bulk]
    assert Audit.changes(rows, "a") == [{:tenant, :all}]

    source = %{bulk | action: "source.delete", tenant: "acme", resource: "other.billing"}
    assert Audit.change(source, "a") == [{:source, :all}]
    assert Audit.change(%{bulk | action: "instance.restore"}, "a") == every_kind_all()
    assert Audit.interval_ms(state) == 2_000
    assert Audit.timeout_ms(state) == 35_000
  end

  for {name, change} <- [
        lower_seq: :lower_seq,
        same_seq_other_at: :same_seq_other_at,
        emptied: :emptied,
        restore_row: :restore_row
      ] do
    test "a trail that is not the one read restarts: #{name}", ctx do
      {node, agent} = trail(rows(1..40))
      state = run!(node, ctx.state)
      take_requests(agent)

      # Before the restart row the probe writes at its own now.
      restored_at = System.system_time(:millisecond) - 1_000

      trail =
        case unquote(change) do
          :lower_seq ->
            rows(1..5)

          :same_seq_other_at ->
            [row(40, "rate_limit.put", at: iso(@base_ms)) | rows(1..39)]

          :emptied ->
            []

          :restore_row ->
            [row(41, "instance.restore", at: iso(restored_at), tenant: nil, resource: "default")] ++
              rows(1..40)
        end

      set_rows(agent, trail)
      state = run!(node, state)
      messages = drain()

      assert changed(messages) == every_kind_all()

      assert [{:activity, [%Row{action: "console.trail_restarted"}]}] =
               for({:activity, _} = m <- messages, do: m)

      kept = Activity.recent(100, table: ctx.table, node: node.id)
      assert hd(kept).action == "console.trail_restarted"
      assert length(kept) == min(length(trail), 50) + 1
      assert state.newest == if(trail == [], do: nil, else: {hd(trail)["seq"], hd(trail)["at"]})

      alerts = for {:alert, alert} <- messages, do: alert.type

      if unquote(change) == :restore_row,
        do: assert(alerts == ["io.ankusa.instance.restored"]),
        else: assert(alerts == [])

      # Followed again from there: nothing new, nothing said.
      run!(node, state)
      assert drain() == []
    end
  end

  test "five pages all new: a gap row, the newest 1 000, every kind for all", ctx do
    {node, agent} = trail(rows(1..1))
    state = run!(node, ctx.state)
    take_requests(agent)

    set_rows(agent, rows(1..1_201))
    state = run!(node, state)

    requests = take_requests(agent)
    assert length(requests) == 6
    assert Enum.map(requests, & &1["limit"]) == ["1" | List.duplicate("200", 5)]
    assert state.newest == {1_201, iso(@base_ms + 1_201_000)}

    messages = drain()
    assert changed(messages) == every_kind_all()

    kept = Activity.recent(2_000, table: ctx.table, node: node.id)
    assert length(kept) == 1 + 1_000 + 1

    assert [%Row{action: "console.gap", seq: 201}] =
             Enum.filter(kept, &(&1.action == "console.gap"))

    assert [{:activity, announced}] = for({:activity, _} = m <- messages, do: m)
    assert length(announced) == 200
  end

  test "a 403 says so and asks every 30 s until the token may read again", ctx do
    {:ok, answer} = Agent.start_link(fn -> {403, %{error: "forbidden", scope: "audit:read"}} end)
    %{port: port} = stub_node(fn _conn -> Agent.get(answer, & &1) end)
    node = %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}

    assert {:ok, %{audit: :forbidden, last_error: %Error{kind: :forbidden}}, state} =
             Audit.run(node, service(), ctx.state)

    assert Audit.interval_ms(state) == 30_000

    Agent.update(answer, fn _ -> {200, %{entries: [], next_cursor: nil}} end)
    assert {:ok, fields, state} = Audit.run(node, service(), state)
    assert fields == %{audit: :following}
    assert Audit.interval_ms(state) == 2_000
  end

  test "401, no answer, a failure and a body it cannot read keep its place", ctx do
    stub = fn status, body ->
      %{port: port} = stub_node(fn _conn -> {status, body} end)
      %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
    end

    state = ctx.state

    assert {:unauthorized, %{}, ^state} =
             Audit.run(stub.(401, %{error: "unauthenticated"}), service(), state)

    assert {:ok, %{last_error: %Error{status: 503}}, ^state} =
             Audit.run(stub.(503, %{error: "store_unavailable"}), service(), state)

    assert {:ok, %{last_error: %Error{kind: :unexpected, reason: :audit_body}}, ^state} =
             Audit.run(stub.(200, %{rows: []}), service(), state)

    bad = %{entries: [%{"seq" => "1", "at" => "now"}], next_cursor: nil}

    assert {:ok, %{last_error: %Error{kind: :unexpected}}, ^state} =
             Audit.run(stub.(200, bad), service(), state)

    %{port: port} = stub_node(:silent)
    silent = %{id: "silent", scheme: "http", host: "127.0.0.1", port: port}
    assert {:unanswered, %Error{kind: :unreachable}, ^state} = Audit.run(silent, service(), state)
    assert drain() == []
  end

  describe "node a" do
    setup do
      tenant = fresh("audit")
      on_exit(fn -> admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension") end)
      %{tenant: tenant}
    end

    test "a suspension made on the node: its row, its hint, its alert", ctx do
      a = Fleet.node("a")
      state = run!(a, ctx.state)
      assert drain() == []

      tenant = ctx.tenant
      body = %{mode: "reject", reason: "audit probe test"}
      assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension", json: body).status == 200

      run!(a, state)
      messages = drain()

      assert [%Row{action: "tenant.suspend", actor: "alice", node_id: "a"}] =
               Activity.recent(10, table: ctx.table, tenant: tenant)

      # Other tests change node a meanwhile: more than 20 tenants in one run
      # is one hint for all of them.
      hints = changed(messages)
      assert {:tenant, tenant} in hints or {:tenant, :all} in hints

      assert [%{type: "io.ankusa.tenant.suspended", node_id: "a"}] =
               for({:alert, %{subject: ^tenant} = alert} <- messages, do: alert)
    end

    test "the running console follows it within 3 s", ctx do
      eventually(fn -> Fleet.snapshot("a").audit == :following end, 6_000)

      tenant = ctx.tenant
      body = %{mode: "reject", reason: "audit probe test"}
      assert admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension", json: body).status == 200

      eventually(fn -> Activity.recent(10, tenant: tenant) != [] end, 3_000)
      assert [%Row{action: "tenant.suspend", node_id: "a"}] = Activity.recent(10, tenant: tenant)
    end
  end
end
