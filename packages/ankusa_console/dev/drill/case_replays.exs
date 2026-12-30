# RPL-1: one replay job on every node, followed and steered. Three hooks for a
# tenant of the case's own go to node a's `dead` source and are dead-lettered
# at once (its only sink is refused for good). A dead-letter replay started
# through `AnkusaConsole.Replays` runs on both dispatch nodes under one job id,
# moves the three rows on node a and none on node b, and the console lists it
# once, done on both. A second job, for six rows of another tenant at one a
# second, is paused at once and is still paused, short of its rows, 1.5 s
# later; resumed, it finishes. Cancelling the finished first job changes
# nothing on either node. Bob, whose token reads but does not write, is
# refused the scope. The replays probe keeps 120 of a node's jobs at most,
# from a stub node that lists 130. Dead letters and finished jobs are the
# nodes' to keep: nothing is put back.

fn ->
  alias AnkusaConsole.{Credential, Fleet, Replays}
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Fleet.Probe.Replays, as: Probe

  alice = Credential.operator(Drill.token(:alice))
  bob = Credential.operator(Drill.token(:bob))

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  # `n` hooks for a new tenant, dead on node a.
  dead_letters = fn prefix, n ->
    tenant = Drill.fresh(prefix)
    for i <- 1..n, do: %{status: 201} = Drill.post_hook(:a, tenant, "dead", %{n: i})

    Drill.eventually(
      fn ->
        entries =
          Drill.admin(:a, :alice, :get, "/v1/dlq", params: [tenant: tenant]).body["entries"]

        length(entries) == n
      end,
      30_000
    )

    tenant
  end

  # The console's view of a job, once every node lists it in `state`.
  settled = fn job_id, state ->
    Drill.eventually(
      fn ->
        case Replays.job(job_id) do
          %{nodes: [{"a", %{state: ^state}}, {"b", %{state: ^state}}]} = job -> job
          _other -> nil
        end
      end,
      30_000
    )
  end

  on_node = fn node, job_id ->
    Drill.admin(node, :alice, :get, "/v1/replays/#{job_id}").body
  end

  results = fn result -> result.outcomes |> Enum.map(& &1.result) |> Enum.uniq() end

  # One job on both nodes.
  tenant = dead_letters.("rpl", 3)
  {job_id, started} = Replays.start(alice, %{"kind" => "dlq", "tenant" => tenant})
  answered_ids = started.outcomes |> Enum.map(& &1.response.body["id"]) |> Enum.uniq()
  job = settled.(job_id, "done")
  grouped = Enum.count(Replays.jobs(), &(&1.id == job_id))

  # Paused at once, it stays paused until resumed.
  slow = dead_letters.("rpl-slow", 6)

  {slow_id, slow_started} =
    Replays.start(alice, %{"kind" => "dlq", "tenant" => slow, "rate" => 1})

  pause = Replays.patch(alice, slow_id, %{"state" => "paused"})
  Process.sleep(1_500)
  held = on_node.(:a, slow_id)
  resume = Replays.patch(alice, slow_id, %{"state" => "running"})
  slow_job = settled.(slow_id, "done")

  cancel = Replays.patch(alice, job_id, %{"state" => "cancelled"})
  {_bob_id, refused} = Replays.start(bob, %{"kind" => "dlq", "tenant" => Drill.fresh("rpl-bob")})

  bob_errors =
    refused.outcomes
    |> Enum.map(fn %{error: error} -> "#{error && error.kind}:#{error && error.scope}" end)
    |> Enum.uniq()

  # The probe's cap, against a stub node listing 130 jobs.
  listed =
    for n <- 1..130 do
      %{
        "id" => "0190c7a2-0000-7000-8000-" <> String.pad_leading(to_string(n), 12, "0"),
        "kind" => "dlq",
        "state" => "done",
        "filter" => %{},
        "created_at" => n
      }
    end

  %{port: port} = Drill.stub_node(fn _conn -> {200, %{"replays" => listed}} end)
  table = Probe.create_table(:"drill_replays_#{port}")
  stub = %{id: "stub-#{port}", scheme: "http", host: "127.0.0.1", port: port}
  {:ok, _fields, _state} = Probe.run(stub, Credential.service(nil), Probe.init(nil, table: table))
  [{_id, kept}] = :ets.lookup(table, stub.id)

  moved = Enum.map(job.nodes, fn {_id, copy} -> copy.moved end)
  states = Enum.map(job.nodes, fn {_id, copy} -> copy.state end)

  checks = [
    {started.status == :applied, "the start was #{started.status}: #{inspect(started.outcomes)}"},
    {answered_ids == [job_id], "the nodes answered the ids #{inspect(answered_ids)}"},
    {moved == [3, 0], "the job moved #{inspect(moved)}"},
    {slow_started.status == :applied, "the second start was #{slow_started.status}"},
    {held["state"] == "paused" and held["moved"] < 6,
     "1.5 s after the pause node a's job is #{held["state"]}, #{held["moved"]} moved"},
    {Enum.map(slow_job.nodes, fn {_id, copy} -> copy.moved end) == [6, 0],
     "the resumed job moved #{inspect(slow_job.nodes)}"},
    {bob_errors == ["forbidden:replays:write"], "bob's start answered #{inspect(bob_errors)}"}
  ]

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       started: started.status,
       nodes: length(started.outcomes),
       job_ids: length(answered_ids),
       moved: moved,
       states: states,
       grouped: grouped,
       pause_running: pause.status,
       resume: resume.status,
       cancel_finished: results.(cancel),
       bob: bob_errors,
       jobs_per_node_max: length(kept)}

    {false, why} ->
      {:error, why}
  end
end
