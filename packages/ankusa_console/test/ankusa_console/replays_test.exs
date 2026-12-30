defmodule AnkusaConsole.ReplaysTest do
  # Replay jobs across the fleet: the grouping of each node's copies, the New
  # form, starts and patches against stub nodes passed as targets, and one
  # dead-letter replay on the test fleet for a tenant of the test's own.
  use AnkusaConsole.FleetCase, async: false

  alias AnkusaConsole.{Credential, Fleet, Replays}
  alias AnkusaConsole.Fleet.Node
  alias AnkusaConsole.Fleet.Targets.Group

  @alice Credential.operator("alice-operator-token")

  defp uuid(n), do: "0190c7a2-0000-7000-8000-" <> String.pad_leading(to_string(n), 12, "0")

  defp copy(n, state, fields \\ []) do
    Map.merge(
      %{
        id: uuid(n),
        kind: "dlq",
        state: state,
        filter: %{"tenants" => ["acme"]},
        tenant_count: 1,
        rate: 1000,
        max_lag_ms: 2000,
        created_at: 1_767_000_000_000 + n,
        updated_at: 1_767_000_000_000 + n,
        finished_at: nil,
        moved: 1,
        scanned: 2,
        skipped: 0,
        delivered: 1,
        dead: 0,
        error: nil
      },
      Map.new(fields)
    )
  end

  describe "jobs/1" do
    test "one entry per job id, newest first, its counters summed and each node's copy kept" do
      rows = [
        {"b", [copy(2, "done", created_at: 1_767_000_000_005, moved: 0), copy(1, "done")]},
        {"a", [copy(2, "running", moved: 3)]}
      ]

      assert [second, first] = Replays.jobs(rows)
      assert second.id == uuid(2)
      assert second.state == "running"
      assert second.moved == 3
      assert second.scanned == 4
      assert second.created_at == 1_767_000_000_002
      assert Enum.map(second.nodes, &elem(&1, 0)) == ["a", "b"]
      assert first.id == uuid(1)
      assert first.nodes == [{"b", copy(1, "done")}]
    end

    test "the fleet's state: running, then paused, failed, cancelled, done" do
      state = fn states ->
        [job] = Replays.jobs(for {s, i} <- Enum.with_index(states), do: {"n#{i}", [copy(1, s)]})
        job.state
      end

      assert state.(["done", "paused"]) == "paused"
      assert state.(["failed", "paused", "running"]) == "running"
      assert state.(["done", "cancelled", "failed"]) == "failed"
      assert state.(["done", "cancelled"]) == "cancelled"
      assert state.(["done", "done"]) == "done"
    end
  end

  describe "validate/1" do
    test "a dead-letter replay: its filters typed, blanks dropped, fields of another kind dropped" do
      assert Replays.validate(%{
               "kind" => "dlq",
               "tenant" => " acme ",
               "source_id" => "dead",
               "sink" => "0",
               "error_class" => "permanent",
               "since" => "1767000000000",
               "rate" => "",
               "max_lag_ms" => "500",
               "class" => "policy"
             }) ==
               {:ok,
                %{
                  "kind" => "dlq",
                  "tenant" => "acme",
                  "source_id" => "dead",
                  "sink" => 0,
                  "error_class" => "permanent",
                  "since" => 1_767_000_000_000,
                  "max_lag_ms" => 500
                }}
    end

    test "a quarantine release: verification is the default, a reason only with policy" do
      assert Replays.validate(%{"kind" => "quarantine", "class" => "verification"}) ==
               {:ok, %{"kind" => "quarantine"}}

      assert Replays.validate(%{
               "kind" => "quarantine",
               "class" => "policy",
               "reason" => "suspended",
               "tenant" => "acme"
             }) ==
               {:ok,
                %{
                  "kind" => "quarantine",
                  "class" => "policy",
                  "reason" => "suspended",
                  "tenant" => "acme"
                }}

      # A reason left from the policy class is dropped with it.
      assert Replays.validate(%{"kind" => "quarantine", "reason" => "suspended"}) ==
               {:ok, %{"kind" => "quarantine"}}

      assert {:error, %{"reason" => _}} =
               Replays.validate(%{"kind" => "quarantine", "class" => "policy", "reason" => "x"})
    end

    test "each field's rule" do
      assert {:error, errors} =
               Replays.validate(%{
                 "kind" => "dlq",
                 "tenant" => "no spaces",
                 "sink" => "-1",
                 "error_class" => "fatal",
                 "since" => "999999999999999999",
                 "rate" => "100001",
                 "max_lag_ms" => "99"
               })

      assert Map.keys(errors) == ~w(error_class max_lag_ms rate since sink tenant)

      assert Replays.validate(%{"kind" => "archive"}) ==
               {:error, %{"kind" => "Choose dead letters or quarantine."}}
    end
  end

  describe "writes, on stub nodes" do
    # A stub node that keeps every request's method, path and body.
    defp recording(answer) do
      {:ok, log} = Agent.start_link(fn -> [] end)

      %{port: port} =
        stub_node(fn conn ->
          Agent.update(log, &[{conn.method, conn.request_path, conn.assigns.body} | &1])
          answer.(conn)
        end)

      node = %Node{
        id: "stub-#{port}",
        label: "stub",
        scheme: "http",
        host: "127.0.0.1",
        port: port
      }

      {node, fn -> log |> Agent.get(& &1) |> Enum.reverse() end}
    end

    defp targets(nodes), do: [targets: Enum.map(nodes, &%Group{nodes: [&1]}), statuses: %{}]

    defp body(raw), do: JSON.decode!(raw)

    test "start sends one job id to every node: 202 applied, 200 unchanged" do
      created = fn conn ->
        {202, Map.put(body(conn.assigns.body), "id", body(conn.assigns.body)["job_id"])}
      end

      {a, log_a} = recording(created)
      {b, log_b} = recording(fn conn -> {200, %{"id" => body(conn.assigns.body)["job_id"]}} end)

      {job_id, result} =
        Replays.start(@alice, %{"kind" => "dlq", "tenant" => "acme"}, targets([a, b]))

      assert result.status == :applied
      assert Enum.map(result.outcomes, & &1.result) == [:applied, :unchanged]

      for log <- [log_a, log_b] do
        assert [{"POST", "/v1/replays", raw}] = log.()
        assert body(raw) == %{"kind" => "dlq", "tenant" => "acme", "job_id" => job_id}
      end

      assert Replays.other_jobs(job_id, result) == []

      # The retry on the nodes that failed keeps the id.
      {^job_id, _result} =
        Replays.start(@alice, %{"kind" => "dlq"}, [job_id: job_id] ++ targets([a]))

      assert body(elem(List.last(log_a.()), 2))["job_id"] == job_id
    end

    test "a node that already runs the same job under another id says which" do
      {a, _log} = recording(fn _conn -> {200, %{"id" => uuid(7)}} end)
      {job_id, result} = Replays.start(@alice, %{"kind" => "dlq"}, targets([a]))
      assert Replays.other_jobs(job_id, result) == [{a.id, uuid(7)}]
    end

    test "a node's refusals are failures with a sentence" do
      {full, _log} = recording(fn _conn -> {409, %{"error" => "too_many_replays"}} end)

      {bad, _log} =
        recording(fn _conn -> {400, %{"error" => "invalid_filter", "field" => "sink"}} end)

      {forbidden, _log} =
        recording(fn _conn -> {403, %{"error" => "forbidden", "scope" => "replays:write"}} end)

      {_id, result} = Replays.start(@alice, %{"kind" => "dlq"}, targets([full, bad, forbidden]))

      assert result.status == :failed

      assert Enum.map(result.outcomes, &AnkusaConsoleWeb.UI.outcome_sentence/1) == [
               "#{full.id} already runs 16 replay jobs; let one finish, or cancel one.",
               "#{bad.id} refused the field sink.",
               "This token lacks replays:write."
             ]
    end

    test "patch: applied where the job runs, unchanged where it finished, skipped where it is not" do
      {running, log} = recording(fn _conn -> {200, %{"id" => uuid(1), "state" => "paused"}} end)
      {finished, _log} = recording(fn _conn -> {409, %{"error" => "replay_finished"}} end)
      {other, _log} = recording(fn _conn -> {404, %{"error" => "replay_not_found"}} end)

      result =
        Replays.patch(
          @alice,
          uuid(1),
          %{"state" => "paused", "ignored" => 1},
          targets([running, finished, other])
        )

      assert result.status == :applied
      assert Enum.map(result.outcomes, & &1.result) == [:applied, :unchanged, :skipped]
      assert [{"PATCH", path, raw}] = log.()
      assert path == "/v1/replays/#{uuid(1)}"
      assert body(raw) == %{"state" => "paused"}

      assert AnkusaConsoleWeb.UI.outcome_sentence(List.last(result.outcomes)) ==
               "#{other.id} does not have this job."
    end

    test "a kind other than dlq or quarantine is refused before anything is sent" do
      assert_raise ArgumentError, fn -> Replays.start(@alice, %{"kind" => "archive"}) end
      assert_raise ArgumentError, fn -> Replays.patch(@alice, uuid(1), %{"state" => "done"}) end
    end
  end

  describe "on the fleet" do
    setup do
      eventually(
        fn ->
          Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
            Enum.all?(Fleet.snapshots(), &match?(%{facts: %{}}, &1))
        end,
        30_000
      )

      :ok
    end

    test "a dead-letter replay runs on both nodes under one id and moves node a's rows" do
      tenant = fresh("rpl")

      for n <- 1..2, do: assert(post_hook(:a, tenant, "dead", %{n: n}).status == 201)

      eventually(
        fn ->
          length(admin(:a, :alice, :get, "/v1/dlq", params: [tenant: tenant]).body["entries"]) ==
            2
        end,
        30_000
      )

      assert Replays.targets("dlq") == %{nodes: ["a", "b"], unknown: []}

      {job_id, result} = Replays.start(@alice, %{"kind" => "dlq", "tenant" => tenant})
      assert result.status == :applied
      assert Enum.map(result.outcomes, & &1.node_id) == ["a", "b"]
      assert Enum.all?(result.outcomes, &(&1.response.body["id"] == job_id))

      job =
        eventually(
          fn ->
            case Replays.job(job_id) do
              %{nodes: [{"a", %{state: "done"}}, {"b", %{state: "done"}}]} = job -> job
              _other -> nil
            end
          end,
          30_000
        )

      assert job.moved == 2
      assert [{"a", %{moved: 2}}, {"b", %{moved: 0}}] = job.nodes
      assert job.state == "done"

      cancel = Replays.patch(@alice, job_id, %{"state" => "cancelled"})
      assert Enum.map(cancel.outcomes, & &1.result) == [:unchanged, :unchanged]
    end
  end
end
