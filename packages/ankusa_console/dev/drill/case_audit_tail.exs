# FLT-7: the audit tail. The running console follows node a's audit trail: a
# suspension written straight to the node's API is in `Activity`, announced on
# "changed" and raised as one alert within 3 s. With an activity table, alerts
# and "changed" topic of the case's own, the probe reads node a's history and
# announces nothing; stub nodes serving a trail the case scripts show what the
# fleet cannot on demand: an idle run is one request, a trail whose seq went
# down or that holds a restore is read again from the start, 30 tenants in a
# run are one hint for all, five pages of new rows leave a gap row. The table
# never holds more than 2 000 rows. The case's tenant is resumed whatever
# happens.

fn ->
  alias AnkusaConsole.{Activity, Alerts, Changed, Credential, Fleet}
  alias AnkusaConsole.Fleet.Probe.Audit

  service = Credential.service(Drill.token(:service))
  key = System.unique_integer([:positive])
  base_ms = System.system_time(:millisecond) - 86_400_000
  iso = fn ms -> ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601() end

  # Messages in the mailbox that match `pattern?`, taken out after `wait_ms`.
  take = fn pattern?, wait_ms ->
    Process.sleep(wait_ms)
    {:messages, messages} = Process.info(self(), :messages)
    matched = Enum.filter(messages, pattern?)
    for message <- matched, do: receive(do: (^message -> :ok))
    matched
  end

  # The case's own sinks.
  activity = :"drill_activity_#{key}"
  table = :"drill_activity_table_#{key}"
  alerts = :"drill_alerts_#{key}"

  topics = %{
    activity: "drill-activity-#{key}",
    changed: "drill-changed-#{key}",
    alerts: "drill-alerts-#{key}"
  }

  {:ok, _} = Activity.start_link(name: activity, table: table)
  {:ok, _} = Alerts.start_link(name: alerts, topic: topics.alerts)

  for {sub, topic} <- [
        {Activity, topics.activity},
        {Changed, topics.changed},
        {Alerts, topics.alerts}
      ],
      do: :ok = sub.subscribe(topic)

  # A probe's state with the case's sinks. Each has its own "changed" table:
  # a hint is sent once per 500 ms, and the steps follow each other faster.
  own = fn ->
    changed_table = Changed.create_table(:"drill_changed_#{System.unique_integer([:positive])}")

    Audit.init(nil,
      activity: activity,
      activity_topic: topics.activity,
      changed: [table: changed_table, topic: topics.changed],
      alerts: alerts
    )
  end

  own_messages = fn ->
    take.(
      fn
        {:activity, _rows} -> true
        {:alert, _alert} -> true
        {:changed, _kind, _key} -> true
        _other -> false
      end,
      200
    )
  end

  run! = fn node, state ->
    {:ok, %{audit: :following}, state} = Audit.run(node, service, state)
    state
  end

  row = fn seq, action ->
    %{
      "seq" => seq,
      "at" => iso.(base_ms + seq * 1_000),
      "actor" => "drill",
      "action" => action,
      "tenant" => if(action == "instance.restore", do: nil, else: "t#{seq}"),
      "resource" => if(action == "instance.restore", do: "default", else: "t#{seq}"),
      "result" => "ok"
    }
  end

  rows = fn range -> range |> Enum.map(&row.(&1, "rate_limit.put")) |> Enum.reverse() end

  # A stub node serving `GET /v1/audit` from a trail the case can change, as
  # a node pages it, counting requests.
  trail = fn initial ->
    {:ok, agent} = Agent.start_link(fn -> %{rows: initial, requests: 0} end)

    %{port: port} =
      Drill.stub_node(fn %{request_path: "/v1/audit", query_params: query} ->
        Agent.get_and_update(agent, fn state ->
          limit = String.to_integer(Map.get(query, "limit", "100"))

          listed =
            case query["cursor"] do
              nil -> state.rows
              cursor -> Enum.drop_while(state.rows, &(&1["seq"] >= String.to_integer(cursor)))
            end

          {page, rest} = Enum.split(listed, limit)
          next = if rest != [] and page != [], do: Integer.to_string(List.last(page)["seq"])
          {{200, %{entries: page, next_cursor: next}}, %{state | requests: state.requests + 1}}
        end)
      end)

    set = fn new_rows -> Agent.update(agent, &%{&1 | rows: new_rows}) end
    requests = fn -> Agent.get_and_update(agent, &{&1.requests, %{&1 | requests: 0}}) end
    {%{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}, set, requests}
  end

  every_kind_all = Enum.map(Audit.kinds(), &{:changed, &1, :all})

  # A trail read, then changed to `after_rows`: "reset" when the probe read it
  # again from the start.
  restart_after = fn before_rows, after_rows ->
    {node, set, _requests} = trail.(before_rows)
    state = run!.(node, own.())
    own_messages.()
    set.(after_rows)
    run!.(node, state)
    messages = own_messages.()

    marker? =
      match?(
        [%{action: "console.trail_restarted"} | _],
        Activity.recent(1, table: table, node: node.id)
      )

    if marker? and Enum.filter(messages, &match?({:changed, _, _}, &1)) == every_kind_all,
      do: "reset",
      else: "not_reset: #{inspect(messages, limit: 5)}"
  end

  tenant = Drill.fresh("audit")

  try do
    # ── the running console ─────────────────────────────────────────────────
    Drill.eventually(fn -> match?(%{audit: :following}, Fleet.snapshot("a")) end, 20_000)
    :ok = Changed.subscribe()
    :ok = Alerts.subscribe()

    started = System.monotonic_time(:millisecond)

    %{status: 200} =
      Drill.admin(:a, :alice, :put, "/v1/tenants/#{tenant}/suspension",
        json: %{mode: "reject", reason: "drill"}
      )

    suspended_row =
      Drill.eventually(
        fn -> List.first(Activity.recent(10, tenant: tenant)) end,
        5_000
      )

    changed_kind =
      receive do
        {:changed, :tenant, key} when key in [tenant, :all] -> :tenant
      after
        5_000 -> :none
      end

    alert =
      receive do
        {:alert, %{subject: ^tenant} = alert} -> alert
      after
        5_000 -> nil
      end

    elapsed = System.monotonic_time(:millisecond) - started

    # Two more runs of the probe: still one alert.
    more_alerts = take.(&match?({:alert, %{subject: ^tenant}}, &1), 4_500)

    # ── the case's own sinks ────────────────────────────────────────────────
    # The running console's topics are left, and what they sent dropped, so
    # every message from here on is the case's own.
    :ok = Phoenix.PubSub.unsubscribe(AnkusaConsole.PubSub, "changed")
    :ok = Phoenix.PubSub.unsubscribe(AnkusaConsole.PubSub, "alerts")
    own_messages.()
    # node a's history: nothing announced.
    run!.(Fleet.node("a"), own.())
    history_broadcasts = length(own_messages.())

    # An idle run.
    {idle, _set, idle_requests} = trail.(rows.(1..3))
    idle_state = run!.(idle, own.())
    idle_requests.()
    run!.(idle, idle_state)
    idle_run_requests = idle_requests.()

    lower_seq = restart_after.(rows.(1..40), rows.(1..5))
    restore_row = restart_after.(rows.(1..40), [row.(41, "instance.restore") | rows.(1..40)])

    # Thirty tenants in a run.
    {thirty, set_thirty, _requests} = trail.(rows.(1..1))
    thirty_state = run!.(thirty, own.())
    set_thirty.(rows.(1..31))
    run!.(thirty, thirty_state)
    thirty_hints = for {:changed, kind, key} <- own_messages.(), do: {kind, key}

    thirty_tenants =
      if thirty_hints == [{:tenant, :all}], do: "all", else: inspect(thirty_hints)

    # Five pages of new rows.
    {gap, set_gap, gap_requests} = trail.(rows.(1..1))
    gap_state = run!.(gap, own.())
    gap_requests.()
    set_gap.(rows.(1..1_201))
    run!.(gap, gap_state)
    gap_request_count = gap_requests.()
    own_messages.()
    gap_rows = Activity.recent(2_000, table: table, node: gap.id, action: "console.gap")
    gap_after_5_pages = gap_request_count == 6 and length(gap_rows) == 1

    # The cap.
    Activity.record(
      for(
        n <- 1..2_500,
        do: %AnkusaConsole.Activity.Row{node_id: "cap", seq: n, at_ms: n, at: iso.(n)}
      ),
      activity
    )

    cap = :ets.info(table, :size)

    checks = [
      {suspended_row != nil and suspended_row.action == "tenant.suspend",
       "the suspension's row is #{inspect(suspended_row)}"},
      {changed_kind == :tenant, "no {:changed, :tenant, _} for #{tenant}"},
      {alert != nil, "no alert for #{tenant}"},
      {more_alerts == [], "the suspension raised #{length(more_alerts) + 1} alerts"},
      {history_broadcasts == 0, "the history run announced #{history_broadcasts} messages"},
      {idle_run_requests == 1, "an idle run made #{idle_run_requests} requests"},
      {lower_seq == "reset", "a lower seq: #{lower_seq}"},
      {restore_row == "reset", "a restore row: #{restore_row}"},
      {thirty_tenants == "all", "thirty tenants sent #{thirty_tenants}"},
      {gap_after_5_pages,
       "1 200 new rows made #{gap_request_count} requests and #{length(gap_rows)} gap rows"},
      {cap == 2_000, "the table holds #{cap} rows"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         action: suspended_row.action,
         node: suspended_row.node_id,
         actor: suspended_row.actor,
         changed: changed_kind,
         alert: alert.type,
         within_3s: elapsed <= 3_000,
         history_broadcasts: history_broadcasts,
         idle_run_requests: idle_run_requests,
         lower_seq: lower_seq,
         restore_row: restore_row,
         thirty_tenants: thirty_tenants,
         cap: cap,
         gap_after_5_pages: gap_after_5_pages}

      {false, why} ->
        {:error, why}
    end
  after
    Drill.admin(:a, :alice, :delete, "/v1/tenants/#{tenant}/suspension")
  end
end
