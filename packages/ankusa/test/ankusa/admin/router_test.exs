defmodule Ankusa.Admin.RouterTest do
  @moduledoc """
  Exercises `Ankusa.Admin.Router`'s HTTP semantics directly via
  `Plug.Test`/`Router.call`, the same pattern the gateway's router tests
  uses — no real socket needed to prove status-code mapping, role gating, and
  redaction are correct.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Admin.Router
  alias Ankusa.Config
  alias Ankusa.Dispatch.Pipeline
  alias Ankusa.Queue.Deliveries
  alias Ankusa.Store
  alias Ankusa.Store.Keys

  # Always fails, so with `max_attempts: 1` one attempt dead-letters the row.
  defmodule AlwaysFailSink do
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: {:error, :always}
  end

  # Fails permanently: dead-lettered at once, whatever the retry policy says.
  defmodule PermanentFailSink do
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: {:error, {:permanent, :nope}}
  end

  # Fails while its agent holds `false`; once it holds `true` it delivers the
  # body to the test pid.
  defmodule GatedSink do
    @behaviour Ankusa.Sink

    @impl true
    def deliver(env, _ctx, opts) do
      if Agent.get(Keyword.fetch!(opts, :agent), & &1) do
        send(Keyword.fetch!(opts, :pid), {:delivered, env.id, env.body})
        :ok
      else
        {:error, :gated}
      end
    end
  end

  setup do
    config = test_config(roles: [:dispatch], admin: %{enabled: true})
    put_config(config)
    %{inst: config.instance, config: config}
  end

  defp call(inst, method, path, body \\ "", headers \\ []) do
    conn =
      Plug.Test.conn(method, path, body)
      |> then(fn c ->
        Enum.reduce(headers, c, fn {k, v}, c -> Plug.Conn.put_req_header(c, k, v) end)
      end)

    Router.call(conn, Router.init(instance: inst))
  end

  # Boots an edge+dispatch instance whose dispatch dead-letters on the first
  # failure (`max_attempts: 1`), so ingesting through it creates real dead rows.
  defp start_dlq_instance(sources) do
    config =
      test_config(
        roles: [:edge, :dispatch],
        admin: %{enabled: true, port: 0},
        source_store: {Ankusa.SourceStore.Static, sources: sources},
        dispatch: %{
          retry: {Ankusa.RetryPolicy.Exponential, base_ms: 0, max_attempts: 1, jitter: false},
          # These tests fill the DLQ: a breaker would park the rows instead.
          breaker_failures: 0
        }
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp ingest!(config, source_id, body) do
    {:ok, env} = Ankusa.Edge.Ingest.ingest(config.instance, request(source_id, body))
    env
  end

  # ── no auth ────────────────────────────────────────────────────────────────

  test "every route answers with no authorization header at all" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})

    for path <- ["/health", "/v1/config", "/v1/dlq", "/v1/dlq?source_id=x"] do
      conn = call(config.instance, :get, path)
      assert conn.status == 200, "#{path} returned #{conn.status}"
    end

    assert call(config.instance, :post, "/v1/replays", ~s({"kind":"dlq"})).status == 202
  end

  test "an unrouted path is 404", %{inst: inst} do
    conn = call(inst, :get, "/nope")
    assert conn.status == 404
    assert %{"error" => "not_found"} = JSON.decode!(conn.resp_body)
  end

  test "GET /health reports the instance, its roles, and the ankusa version", %{inst: inst} do
    assert %{"status" => "ok", "instance" => inst_name, "roles" => ["dispatch"], "version" => vsn} =
             JSON.decode!(call(inst, :get, "/health").resp_body)

    assert inst_name == to_string(inst)
    assert is_binary(vsn) and vsn != ""
    assert vsn == to_string(Application.spec(:ankusa, :vsn))
  end

  # ── store stats ────────────────────────────────────────────────────────────

  test "GET /v1/wal reports this node's store, 409 when this node has none" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true, port: 0},
        source_store:
          {Ankusa.SourceStore.Static, sources: %{"a" => [sinks: [{Ankusa.Sink.Log, []}]]}}
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})

    # Exactly one successful commit: its seq is 1, so the next is 2.
    _env = ingest!(config, "a", ~s({"id":"one"}))

    assert %{"instance" => inst_name, "wal" => wal} =
             JSON.decode!(call(config.instance, :get, "/v1/wal").resp_body)

    assert inst_name == to_string(config.instance)
    assert Enum.sort(Map.keys(wal)) == ["deliveries", "disk_bytes", "hooks", "next_seq"]
    assert wal["next_seq"] == 2
    # The store's own end-of-range sentinel keys are not hooks or deliveries.
    assert wal["hooks"] == 1
    assert wal["deliveries"] == 1

    none = test_config(roles: [:edge], admin: %{enabled: true}, wal: :none)
    put_config(none)

    conn = call(none.instance, :get, "/v1/wal")
    assert conn.status == 409
    assert %{"error" => "wal_disabled"} = JSON.decode!(conn.resp_body)
  end

  test "GET /v1/wal on an empty store reports zero hooks and deliveries" do
    config = test_config(roles: [:edge], admin: %{enabled: true, port: 0})
    put_config(config)
    start_supervised!({Ankusa.Instance, config})

    assert %{"wal" => wal} =
             JSON.decode!(call(config.instance, :get, "/v1/wal").resp_body)

    assert wal["next_seq"] == 1
    assert wal["hooks"] == 0
    assert wal["deliveries"] == 0
  end

  # ── role gating ────────────────────────────────────────────────────────────

  test "a route needing a role this node does not run is 409" do
    config = test_config(roles: [:edge], admin: %{enabled: true})
    put_config(config)

    conn = call(config.instance, :get, "/v1/dlq")

    assert conn.status == 409
    assert %{"error" => "role_not_enabled", "role" => "dispatch"} = JSON.decode!(conn.resp_body)
  end

  test "the rate-limit routes are edge-only, like the quarantine pen", %{inst: inst} do
    for {method, path} <- [
          get: "/v1/rate-limits",
          put: "/v1/rate-limits",
          post: "/v1/tenants/acme/quota/reset",
          get: "/v1/tenants/acme/usage",
          get: "/v1/quarantine",
          delete: "/v1/quarantine"
        ] do
      conn = call(inst, method, path)

      assert conn.status == 409
      assert %{"error" => "role_not_enabled", "role" => "edge"} = JSON.decode!(conn.resp_body)
    end
  end

  # ── DLQ ────────────────────────────────────────────────────────────────────

  test "GET /v1/dlq filters by source and never returns bodies" do
    config =
      start_dlq_instance(%{
        "a" => [sinks: [{AlwaysFailSink, []}]],
        "b" => [sinks: [{AlwaysFailSink, []}]]
      })

    a = ingest!(config, "a", ~s({"secret":"top-secret-payload"}))
    _b = ingest!(config, "b", ~s({"id":"b1"}))
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    conn = call(config.instance, :get, "/v1/dlq?source_id=a")
    assert conn.status == 200

    assert %{"total" => 1, "entries" => [entry]} = JSON.decode!(conn.resp_body)
    assert entry["id"] == a.id
    assert entry["source_id"] == "a"
    assert entry["seq"] == 1
    assert entry["reason"] == inspect({:sink, AlwaysFailSink, :always})
    refute Map.has_key?(entry, "body")
    refute conn.resp_body =~ "top-secret-payload"
  end

  test "GET /v1/dlq returns the newest write first, up to limit" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})

    old = ingest!(config, "a", "{}")
    new = ingest!(config, "a", "{}")
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    assert %{"total" => 2, "entries" => [only]} =
             JSON.decode!(call(config.instance, :get, "/v1/dlq?limit=1").resp_body)

    assert only["id"] == new.id

    assert %{"total" => 2, "entries" => [first, second]} =
             JSON.decode!(call(config.instance, :get, "/v1/dlq").resp_body)

    assert first["id"] == new.id
    assert second["id"] == old.id
  end

  test "GET /v1/dlq clamps limit to 1000" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})

    for _ <- 1..1001, do: ingest!(config, "a", "{}")
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    assert %{"total" => 1001, "entries" => entries} =
             JSON.decode!(call(config.instance, :get, "/v1/dlq?limit=5000").resp_body)

    assert length(entries) == 1000
  end

  defp walk_dlq(inst, query, cursor \\ nil, pages \\ []) do
    assert length(pages) < 50, "the DLQ walk does not end"
    path = "/v1/dlq?" <> query <> if(cursor, do: "&cursor=" <> cursor, else: "")
    page = JSON.decode!(call(inst, :get, path).resp_body)

    case page["next_cursor"] do
      nil -> Enum.reverse([page | pages])
      next -> walk_dlq(inst, query, next, [page | pages])
    end
  end

  test "GET /v1/dlq cursor page: next_cursor walks the DLQ newest first and ends with null" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    envs = for n <- 1..5, do: ingest!(config, "a", ~s({"n":#{n}}))
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    pages = walk_dlq(config.instance, "limit=2")

    assert Enum.map(pages, &length(&1["entries"])) == [2, 2, 1]

    assert Enum.flat_map(pages, & &1["entries"]) |> Enum.map(& &1["id"]) ==
             envs |> Enum.reverse() |> Enum.map(& &1.id)

    # No filter: the node's counter, on every page.
    assert Enum.map(pages, & &1["total"]) == [5, 5, 5]

    assert [%{"next_cursor" => first}, %{"next_cursor" => second}, %{"next_cursor" => nil}] =
             pages

    assert is_binary(first) and first != second

    # A cursor this API did not hand out is a 400, not a silent first page.
    for bad <- ["garbage", "AAAA", Base.url_encode64("short", padding: false)] do
      conn = call(config.instance, :get, "/v1/dlq?cursor=#{bad}")
      assert conn.status == 400
      assert %{"error" => "invalid_filter", "field" => "cursor"} = JSON.decode!(conn.resp_body)
    end
  end

  test "GET /v1/dlq filters by sink and error_class and pages a filtered listing" do
    config =
      start_dlq_instance(%{
        "a" => [sinks: [{AlwaysFailSink, []}, {PermanentFailSink, []}]]
      })

    for n <- 1..3, do: ingest!(config, "a", ~s({"n":#{n}}))
    assert {:ok, _settled} = Pipeline.tick(config.instance)
    inst = config.instance

    assert %{"total" => 6} = JSON.decode!(call(inst, :get, "/v1/dlq").resp_body)

    assert %{"total" => 3, "entries" => entries} =
             JSON.decode!(call(inst, :get, "/v1/dlq?sink=1").resp_body)

    assert Enum.all?(entries, &(&1["sink"] == 1 and &1["error_class"] == "permanent"))

    assert Enum.all?(
             entries,
             &(&1["reason"] == inspect({:sink, PermanentFailSink, {:permanent, :nope}}))
           )

    assert %{"total" => 3, "entries" => entries} =
             JSON.decode!(call(inst, :get, "/v1/dlq?error_class=transient").resp_body)

    assert Enum.all?(entries, &(&1["sink"] == 0 and &1["error_class"] == "transient"))

    assert %{"total" => 0, "entries" => []} =
             JSON.decode!(call(inst, :get, "/v1/dlq?sink=7").resp_body)

    assert %{"total" => 0, "entries" => []} =
             JSON.decode!(call(inst, :get, "/v1/dlq?sink=0&error_class=permanent").resp_body)

    # A filtered walk: a page short of `limit` never ends it, only a null cursor.
    pages = walk_dlq(inst, "error_class=transient&limit=2")
    assert Enum.map(pages, &length(&1["entries"])) == [2, 1]
    assert Enum.map(pages, & &1["total"]) == [nil, nil]

    for {query, field} <- [
          {"sink=-1", "sink"},
          {"sink=x", "sink"},
          {"error_class=weird", "error_class"}
        ] do
      conn = call(inst, :get, "/v1/dlq?" <> query)
      assert conn.status == 400
      assert %{"error" => "invalid_filter", "field" => ^field} = JSON.decode!(conn.resp_body)
    end
  end

  test "GET /v1/dlq is bounded: a filter that matches nothing examines a fixed number of keys per page" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance
    at = System.system_time(:millisecond) - 60_000

    for chunk <- Enum.chunk_every(1..10_500, 1_000) do
      ops =
        Enum.flat_map(
          chunk,
          &dead_index_ops(inst, 9_000_000 + &1, 0, at + &1, "other", "id-#{&1}")
        )

      :ok = Store.write(inst, ops, sync: true)
    end

    # The first page examines 10 000 keys and stops, short, with a cursor.
    assert %{"entries" => [], "total" => nil, "next_cursor" => cursor} =
             JSON.decode!(call(inst, :get, "/v1/dlq?source_id=nomatch").resp_body)

    assert is_binary(cursor)

    # The next reaches the oldest 500 and ends.
    assert %{"entries" => [], "total" => nil, "next_cursor" => nil} =
             JSON.decode!(
               call(inst, :get, "/v1/dlq?source_id=nomatch&cursor=#{cursor}").resp_body
             )
  end

  test "a non-integer since or limit is 400 invalid_filter", %{inst: inst} do
    assert %{"error" => "invalid_filter", "field" => "since"} =
             JSON.decode!(call(inst, :get, "/v1/dlq?since=tuesday").resp_body)

    conn = call(inst, :get, "/v1/dlq?limit=many")
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "limit"} = JSON.decode!(conn.resp_body)
  end

  # ── replay jobs ────────────────────────────────────────────────────────────

  defp poll_job(inst, id, fun, deadline) do
    {:ok, job} = Ankusa.Replay.get(inst, id)

    if fun.(job) do
      job
    else
      if System.monotonic_time(:millisecond) > deadline do
        flunk("replay job #{id} never reached the expected state: #{inspect(job)}")
      else
        Process.sleep(50)
        poll_job(inst, id, fun, deadline)
      end
    end
  end

  # The replayer loads its jobs from the store asynchronously at boot; a call
  # before that is a (correct) `:store_unavailable`. Tests that hit the API
  # right after boot wait for the load.
  defp wait_loaded(inst) do
    deadline = System.monotonic_time(:millisecond) + 3_000
    wait_loaded(inst, deadline)
  end

  defp wait_loaded(inst, deadline) do
    case Ankusa.Replay.list(inst) do
      {:ok, _jobs} ->
        :ok

      {:error, :store_unavailable} ->
        if System.monotonic_time(:millisecond) > deadline do
          flunk("replayer never loaded")
        else
          Process.sleep(25)
          wait_loaded(inst, deadline)
        end
    end
  end

  test "POST /v1/replays creates a dlq job that re-delivers the matching entry" do
    {:ok, agent} = Agent.start_link(fn -> false end)
    config = start_dlq_instance(%{"a" => [sinks: [{GatedSink, agent: agent, pid: self()}]]})

    target = ingest!(config, "a", ~s({"id":"evt_replay"}))
    _other = ingest!(config, "a", ~s({"id":"evt_other"}))
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    # The sink recovers only after both hooks are dead-lettered.
    Agent.update(agent, fn _ -> true end)

    conn =
      call(
        config.instance,
        :post,
        "/v1/replays",
        JSON.encode!(%{"kind" => "dlq", "id" => target.id})
      )

    assert conn.status == 202
    replay = JSON.decode!(conn.resp_body)
    assert replay["kind"] == "dlq"
    assert replay["state"] == "running"
    assert replay["filter"] == %{"id" => target.id}
    assert replay["rate"] == 1000
    assert replay["max_lag_ms"] == 2000
    assert replay["finished_at"] == nil

    assert_receive {:delivered, id, body}, 5_000
    assert id == target.id
    assert body == target.body
    refute_received {:delivered, _, _}

    # The job flips to done when its range is exhausted, before the pipeline's
    # next housekeeping reports the delivery outcome; wait for both.
    deadline = System.monotonic_time(:millisecond) + 5_000

    job =
      poll_job(
        config.instance,
        replay["id"],
        fn job ->
          job.state == :done and job.delivered == 1
        end,
        deadline
      )

    assert job.moved == 1
    assert job.state == :done
  end

  test "the same create is idempotent: 202 then 200 with the same job" do
    {:ok, agent} = Agent.start_link(fn -> false end)
    config = start_dlq_instance(%{"a" => [sinks: [{GatedSink, agent: agent, pid: self()}]]})
    ingest!(config, "a", ~s({"id":"1"}))
    assert {:ok, _settled} = Pipeline.tick(config.instance)

    body = ~s({"kind":"dlq","source_id":"a","rate":500})

    first = call(config.instance, :post, "/v1/replays", body)
    assert first.status == 202
    job = JSON.decode!(first.resp_body)

    second = call(config.instance, :post, "/v1/replays", body)
    assert second.status == 200
    assert JSON.decode!(second.resp_body)["id"] == job["id"]
  end

  test "GET /v1/replays/:id, GET /v1/replays and PATCH state transitions" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance

    created = JSON.decode!(call(inst, :post, "/v1/replays", ~s({"kind":"dlq"})).resp_body)
    id = created["id"]

    # Pause before it finishes.
    paused = call(inst, :patch, "/v1/replays/#{id}", ~s({"state":"paused"}))
    assert paused.status == 200
    assert JSON.decode!(paused.resp_body)["state"] == "paused"

    assert %{"id" => ^id, "state" => "paused"} =
             JSON.decode!(call(inst, :get, "/v1/replays/#{id}").resp_body)

    listed = JSON.decode!(call(inst, :get, "/v1/replays").resp_body)
    assert [%{"id" => ^id} | _] = listed["replays"]

    resumed = call(inst, :patch, "/v1/replays/#{id}", ~s({"state":"running"}))
    assert JSON.decode!(resumed.resp_body)["state"] == "running"

    cancelled = call(inst, :patch, "/v1/replays/#{id}", ~s({"state":"cancelled"}))
    assert cancelled.status == 200
    assert JSON.decode!(cancelled.resp_body)["state"] == "cancelled"

    # A finished job refuses further patches.
    again = call(inst, :patch, "/v1/replays/#{id}", ~s({"state":"running"}))
    assert again.status == 409
    assert JSON.decode!(again.resp_body) == %{"error" => "replay_finished"}
  end

  test "GET /v1/replays/:id is 404 replay_not_found for an unknown id" do
    config = test_config(roles: [:dispatch], admin: %{enabled: true, port: 0})
    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    wait_loaded(config.instance)
    conn = call(config.instance, :get, "/v1/replays/nope")
    assert conn.status == 404
    assert JSON.decode!(conn.resp_body) == %{"error" => "replay_not_found"}
  end

  test "unknown keys and malformed bodies are 400 invalid_filter" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance

    conn = call(inst, :post, "/v1/replays", ~s({"kind":"dlq","bogus":1}))
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "bogus"} = JSON.decode!(conn.resp_body)

    conn = call(inst, :post, "/v1/replays", ~s({"kind":"nope"}))
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "kind"} = JSON.decode!(conn.resp_body)

    conn = call(inst, :post, "/v1/replays", "not json")
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "body"} = JSON.decode!(conn.resp_body)

    conn = call(inst, :post, "/v1/replays", "")
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "kind"} = JSON.decode!(conn.resp_body)

    # A key from the other kind is refused, not dropped: a dlq spec carrying
    # an archive window must never become an unbounded DLQ replay.
    conn = call(inst, :post, "/v1/replays", ~s({"kind":"dlq","from":0,"to":1000}))
    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "from"} = JSON.decode!(conn.resp_body)

    conn =
      call(inst, :post, "/v1/replays", ~s({"kind":"archive","from":0,"to":1000,"since":5}))

    assert conn.status == 400
    assert %{"error" => "invalid_filter", "field" => "since"} = JSON.decode!(conn.resp_body)
  end

  test "POST /v1/replays takes a quarantine job's class and, for the policy class, a reason" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance
    wait_loaded(inst)

    body = ~s({"kind":"quarantine","class":"policy","reason":"suspended","tenant":"acme"})
    conn = call(inst, :post, "/v1/replays", body)
    assert conn.status == 202

    assert %{
             "kind" => "quarantine",
             "filter" => %{"class" => "policy", "reason" => "suspended", "tenants" => ["acme"]}
           } = JSON.decode!(conn.resp_body)

    # The verification class is the default, and its job's filter names none.
    conn = call(inst, :post, "/v1/replays", ~s({"kind":"quarantine","class":"verification"}))
    assert conn.status == 202
    assert %{"filter" => filter} = JSON.decode!(conn.resp_body)
    refute Map.has_key?(filter, "class")

    for {body, field} <- [
          {~s({"kind":"quarantine","reason":"suspended"}), "reason"},
          {~s({"kind":"quarantine","class":"verification","reason":"suspended"}), "reason"},
          {~s({"kind":"quarantine","class":"policy","reason":"late"}), "reason"},
          {~s({"kind":"quarantine","class":"held"}), "class"},
          {~s({"kind":"dlq","class":"policy"}), "class"}
        ] do
      conn = call(inst, :post, "/v1/replays", body)
      assert conn.status == 400
      assert %{"error" => "invalid_filter", "field" => ^field} = JSON.decode!(conn.resp_body)
    end
  end

  test "an archive job on a node without a queue writer is 409 role_not_enabled/edge" do
    config = test_config(roles: [:dispatch], admin: %{enabled: true, port: 0})
    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    wait_loaded(config.instance)
    conn = call(config.instance, :post, "/v1/replays", ~s({"kind":"archive","from":0,"to":1}))
    assert conn.status == 409
    assert JSON.decode!(conn.resp_body) == %{"error" => "role_not_enabled", "role" => "edge"}
  end

  test "17 concurrent jobs is 409 too_many_replays" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance

    # Seed 16 paused jobs directly, so they count as active without racing the
    # replayer tick.
    now = System.system_time(:millisecond)

    jobs =
      for i <- 1..16 do
        %{
          id: "seed-#{i}",
          kind: :dlq,
          filter: %{id: "seed-#{i}"},
          rate: 1_000,
          max_lag_ms: 2_000,
          state: :paused,
          created_at: now + i,
          updated_at: now + i,
          finished_at: nil,
          cursor: nil,
          upto: now,
          moved: 0,
          scanned: 0,
          skipped: 0,
          delivered: 0,
          dead: 0,
          error: nil
        }
      end

    :ok =
      Ankusa.Store.write(
        inst,
        Enum.map(jobs, fn job ->
          {:put, :default, Ankusa.Store.Keys.replay_job(job.id), :erlang.term_to_binary(job)}
        end),
        sync: true
      )

    # A restarted replayer loads the seeded jobs.
    subtree = Ankusa.Instance.Isolated.subtree(inst, :dispatch)

    :ok = Supervisor.terminate_child(subtree, {Ankusa.Dispatch.Replayer, inst})
    {:ok, _} = Supervisor.restart_child(subtree, {Ankusa.Dispatch.Replayer, inst})

    deadline = System.monotonic_time(:millisecond) + 3_000

    until_loaded = fn until_loaded ->
      case Ankusa.Replay.list(inst) do
        {:ok, jobs} when length(jobs) == 16 ->
          :ok

        _other ->
          if System.monotonic_time(:millisecond) > deadline do
            flunk("seeded jobs were not loaded")
          else
            Process.sleep(50)
            until_loaded.(until_loaded)
          end
      end
    end

    until_loaded.(until_loaded)

    conn = call(inst, :post, "/v1/replays", ~s({"kind":"dlq"}))
    assert conn.status == 409
    assert JSON.decode!(conn.resp_body) == %{"error" => "too_many_replays"}
  end

  @tag :capture_log
  test "an unreachable store is 503 on dlq, replays and quarantine, and {} on /v1/wal" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance
    :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

    conn = call(inst, :get, "/v1/dlq")
    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}

    conn = call(inst, :post, "/v1/replays", ~s({"kind":"dlq"}))
    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}

    conn = call(inst, :get, "/v1/quarantine")
    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}

    conn = call(inst, :get, "/v1/wal")
    assert conn.status == 200
    assert %{"instance" => _, "wal" => %{}} = JSON.decode!(conn.resp_body)
  end

  @tag :capture_log
  test "replays while the dispatch domain is down is a 503, not a crashed request" do
    config = start_dlq_instance(%{"a" => [sinks: [{AlwaysFailSink, []}]]})
    inst = config.instance

    :ok =
      Supervisor.terminate_child(
        Ankusa.via(inst, :instance),
        {Ankusa.Instance.Isolated, :dispatch}
      )

    conn = call(inst, :post, "/v1/replays", ~s({"kind":"dlq"}))
    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
  end

  # ── quarantine ─────────────────────────────────────────────────────────────

  test "GET /v1/quarantine lists this node's recent entries without bodies" do
    sources = %{
      "strict" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
        on_verify_failure: :quarantine
      ]
    }

    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true, port: 0},
        source_store: {Ankusa.SourceStore.Static, sources: sources}
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})

    assert {:quarantined, _reason} =
             Ankusa.Edge.Ingest.ingest(config.instance, request("strict", ~s({"id":"q1"})))

    conn = call(config.instance, :get, "/v1/quarantine")
    assert conn.status == 200

    assert %{"entries" => [entry]} = JSON.decode!(conn.resp_body)
    assert entry["source_id"] == "strict"
    assert entry["class"] == "verification"
    assert entry["reason"] =~ "missing_signature"
    refute Map.has_key?(entry, "body")

    # The class is explicit or the default; holds are another class, and a
    # reason filter is the policy class's alone.
    conn = call(config.instance, :get, "/v1/quarantine?class=verification")
    assert %{"entries" => [_]} = JSON.decode!(conn.resp_body)
    conn = call(config.instance, :get, "/v1/quarantine?class=policy")
    assert %{"entries" => []} = JSON.decode!(conn.resp_body)

    for {query, field} <- [
          {"class=holds", "class"},
          {"reason=suspended", "reason"},
          {"class=verification&reason=suspended", "reason"},
          {"class=policy&reason=bad_signature", "reason"},
          {"class=policy&since=10&until=5", "until"}
        ],
        method <- [:get, :delete] do
      conn = call(config.instance, method, "/v1/quarantine?" <> query)
      assert conn.status == 400, "#{method} #{query} was #{conn.status}"
      assert JSON.decode!(conn.resp_body) == %{"error" => "invalid_filter", "field" => field}
    end
  end

  test "DELETE /v1/quarantine purges the matching entries and reports their bytes" do
    sources =
      Map.new(["strict", "other"], fn id ->
        {id,
         [
           verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
           on_verify_failure: :quarantine
         ]}
      end)

    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true, port: 0},
        source_store: {Ankusa.SourceStore.Static, sources: sources}
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})

    for id <- ["strict", "strict", "other"] do
      assert {:quarantined, _reason} =
               Ankusa.Edge.Ingest.ingest(config.instance, request(id, ~s({"id":"q"})))
    end

    %{"entries" => listed} = JSON.decode!(call(config.instance, :get, "/v1/quarantine").resp_body)
    strict_bytes = for %{"source_id" => "strict", "size" => size} <- listed, do: size
    assert [_, _] = strict_bytes

    for {query, field} <- [
          {"until=-1", "until"},
          {"since=10&until=5", "until"},
          {"limit=x", "limit"}
        ] do
      conn = call(config.instance, :delete, "/v1/quarantine?" <> query)
      assert conn.status == 400
      assert JSON.decode!(conn.resp_body) == %{"error" => "invalid_filter", "field" => field}
    end

    conn = call(config.instance, :delete, "/v1/quarantine?source_id=strict")
    assert conn.status == 200

    assert JSON.decode!(conn.resp_body) == %{
             "deleted" => 2,
             "bytes" => Enum.sum(strict_bytes),
             "more" => false
           }

    %{"entries" => [left]} = JSON.decode!(call(config.instance, :get, "/v1/quarantine").resp_body)
    assert left["source_id"] == "other"

    conn = call(config.instance, :delete, "/v1/quarantine?source_id=strict")
    assert JSON.decode!(conn.resp_body) == %{"deleted" => 0, "bytes" => 0, "more" => false}
  end

  test "DELETE /v1/quarantine says more: true when its scan budget ran out before limit or the end" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true, port: 0},
        source_store: {Ankusa.SourceStore.Static, sources: %{}}
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    inst = config.instance

    # One more entry than a purge examines, none of which the filter matches:
    # summaries only, received at 1..100_001 ms.
    1..100_001
    |> Stream.map(fn at ->
      id = "bulk-#{at}"

      summary =
        :erlang.term_to_binary(%{
          id: id,
          source_id: "bulk",
          tenant_id: "default",
          received_at: at,
          reason: :bad_signature,
          size: 0
        })

      {:put, :quarantine, Keys.quarantine_summary(at, id), summary}
    end)
    |> Stream.chunk_every(10_000)
    |> Enum.each(&(:ok = Store.write(inst, &1)))

    conn = call(inst, :delete, "/v1/quarantine?source_id=nope")
    assert conn.status == 200
    assert JSON.decode!(conn.resp_body) == %{"deleted" => 0, "bytes" => 0, "more" => true}

    # Past the entries it examined, the rest of the range is scanned to its end.
    conn = call(inst, :delete, "/v1/quarantine?source_id=nope&since=100001")
    assert JSON.decode!(conn.resp_body) == %{"deleted" => 0, "bytes" => 0, "more" => false}
  end

  # ── config redaction ───────────────────────────────────────────────────────

  test "GET /v1/config redacts a verifier secret and a URL password" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true},
        source_store:
          {Ankusa.SourceStore.Static,
           sources: %{
             "stripe" => [
               verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_leakhunter"},
               sinks: [
                 {Ankusa.Sink.Http,
                  url: "https://hooks:leakhunter@sink.internal/h", allow_unsigned: true}
               ]
             ]
           }}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200

    refute conn.resp_body =~ "leakhunter"
    assert conn.resp_body =~ "https://hooks:[REDACTED]@sink.internal/h"
    # sources, module pairs, and booleans all survive as themselves
    assert conn.resp_body =~ "stripe"
    assert conn.resp_body =~ ~s("module":"Ankusa.Verifier.Hmac")

    decoded = JSON.decode!(conn.resp_body)
    assert decoded["admin"]["enabled"] == true

    assert decoded["source_store"]["opts"]["sources"]["stripe"]["verifier"]["opts"]["secret"] ==
             "[REDACTED]"
  end

  test "GET /v1/config redacts the fleet store's URL password and shows its scopes" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true},
        rate_limits: %{scope: :fleet},
        dedupe: %{scope: :fleet},
        fleet: %{
          store:
            {Ankusa.RateLimiter.Store.Redis,
             url: "redis://fleet:leakhunter@redis.internal:6379", namespace: "ankusa:fleet"}
        }
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200
    refute conn.resp_body =~ "leakhunter"

    decoded = JSON.decode!(conn.resp_body)
    assert decoded["rate_limits"]["scope"] == "fleet"
    assert decoded["dedupe"]["scope"] == "fleet"

    assert decoded["fleet"]["store"]["opts"]["url"] ==
             "redis://fleet:[REDACTED]@redis.internal:6379"
  end

  test "GET /v1/config shows the readiness keys (OPS-5) as they are: none is a secret" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true},
        listener: %{ready_sink_error_window_ms: 2_500, ready_min_free_bytes: 10_737_418_240},
        queue: %{max_oldest_due_ms: 300_000}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200

    decoded = JSON.decode!(conn.resp_body)
    assert decoded["listener"]["ready_sink_error_window_ms"] == 2_500
    assert decoded["listener"]["ready_min_free_bytes"] == 10_737_418_240
    assert decoded["queue"]["max_oldest_due_ms"] == 300_000
  end

  test "GET /v1/config shows the drain keys (OPS-4) as they are: neither is a secret" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true},
        listener: %{drain_delay_ms: 1_500, drain_timeout_ms: 45_000}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200

    decoded = JSON.decode!(conn.resp_body)
    assert decoded["listener"]["drain_delay_ms"] == 1_500
    assert decoded["listener"]["drain_timeout_ms"] == 45_000
  end

  test "GET /v1/config shows a {module, fun, args} callback without its args" do
    config =
      test_config(
        roles: [:dispatch],
        admin: %{enabled: true},
        storage: %{
          blob_store:
            {Ankusa.Gateway.BlobStore.GCS,
             bucket: "hooks", token_provider: {Function, :identity, [{:ok, "ya29.leakhunter"}]}}
        }
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")

    refute conn.resp_body =~ "leakhunter"

    assert JSON.decode!(conn.resp_body)["storage"]["blob_store"]["opts"]["token_provider"] ==
             "Function.identity/1"
  end

  test "GET /v1/config keeps header names and redacts every header value" do
    sink =
      {Ankusa.Sink.Http,
       url: "https://sink.example/hook",
       allow_unsigned: true,
       headers: [{"authorization", "Bearer leakhunter"}, {"x-team", "payments"}]}

    config =
      test_config(
        roles: [:dispatch],
        admin: %{enabled: true},
        source_store: {Ankusa.SourceStore.Static, sources: %{"a" => [sinks: [sink]]}}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")

    refute conn.resp_body =~ "leakhunter"

    assert [%{"opts" => %{"headers" => headers}}] =
             JSON.decode!(conn.resp_body)["source_store"]["opts"]["sources"]["a"]["sinks"]

    assert headers == %{"authorization" => "[REDACTED]", "x-team" => "[REDACTED]"}
  end

  test "GET /v1/config hides a sink's secret and shows whether a sink is unsigned" do
    signed = {Ankusa.Sink.Http, url: "https://sink.example/a", secret: "whsec_leakhunter"}
    unsigned = {Ankusa.Sink.Http, url: "https://sink.example/b", allow_unsigned: true}

    config =
      test_config(
        roles: [:dispatch],
        admin: %{enabled: true},
        source_store: {Ankusa.SourceStore.Static, sources: %{"a" => [sinks: [signed, unsigned]]}}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")

    refute conn.resp_body =~ "leakhunter"

    assert [%{"opts" => signed_opts}, %{"opts" => unsigned_opts}] =
             JSON.decode!(conn.resp_body)["source_store"]["opts"]["sources"]["a"]["sinks"]

    assert signed_opts["secret"] == "[REDACTED]"
    assert unsigned_opts["allow_unsigned"] == true
  end

  test "GET /v1/config shows only allowlisted adapter options and hides the rest" do
    custom =
      {MyApp.CustomSink,
       credentials: "LEAK",
       region: "us-1",
       ssl: [keyfile: "/k/LEAK", password: ~c"LEAK"],
       sasl: {:plain, "u", "LEAK"}}

    config =
      test_config(
        roles: [:dispatch],
        admin: %{enabled: true},
        storage: %{
          blob_store:
            {Ankusa.Gateway.BlobStore.Azure,
             account_name: "acct", container: "c", sas_token: "sv=1&sig=LEAK"}
        },
        source_store:
          {Ankusa.SourceStore.Static,
           sources: %{
             "a" => [
               sinks: [
                 {Ankusa.Sink.Http,
                  url: "https://h.example/p?token=LEAK&x=1", allow_unsigned: true},
                 custom
               ]
             ]
           }}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200

    refute conn.resp_body =~ "LEAK"
    assert conn.resp_body =~ ~s("acct")
    assert conn.resp_body =~ ~s("us-1")
    assert conn.resp_body =~ "https://h.example/p?token=[REDACTED]&x=[REDACTED]"
  end

  test "GET /v1/config closes a pair headed by an Erlang module, alone or in a list" do
    config =
      test_config(
        roles: [:dispatch],
        admin: %{enabled: true},
        storage: %{blob_store: {:erl_blob, secret_key: "LEAK", region: "us-1"}},
        lifecycle: %{sinks: [{:erl_sink, password: "LEAK", topic: "t"}]}
      )

    put_config(config)

    conn = call(config.instance, :get, "/v1/config")
    assert conn.status == 200
    refute conn.resp_body =~ "LEAK"

    body = JSON.decode!(conn.resp_body)

    assert body["storage"]["blob_store"] == %{
             "module" => ":erl_blob",
             "opts" => %{"secret_key" => "[REDACTED]", "region" => "us-1"}
           }

    assert body["lifecycle"]["sinks"] == [
             %{
               "module" => ":erl_sink",
               "opts" => %{"password" => "[REDACTED]", "topic" => "t"}
             }
           ]
  end

  # ── AsyncAPI ───────────────────────────────────────────────────────────────

  test "GET /asyncapi.json serves the channels the sources publish to, without credentials" do
    config =
      test_config(
        roles: [:edge],
        admin: %{enabled: true},
        source_store:
          {Ankusa.SourceStore.Static,
           sources: %{
             "stripe" => [
               sinks: [
                 {Ankusa.Test.DescribedSink, address: "ankusa.hooks", password: "leakhunter"}
               ]
             ]
           }}
      )

    put_config(config)

    conn = call(config.instance, :get, "/asyncapi.json")

    assert conn.status == 200
    assert [content_type] = Plug.Conn.get_resp_header(conn, "content-type")
    assert content_type =~ "application/asyncapi+json"

    refute conn.resp_body =~ "leakhunter"

    document = JSON.decode!(conn.resp_body)
    assert document["asyncapi"] == "3.0.0"
    assert document["id"] == "urn:ankusa:instance:#{config.instance}"

    assert [%{"address" => "ankusa.hooks", "messages" => %{"stripe" => _}}] =
             Map.values(document["channels"])
  end

  test "Config.new/1 rejects an unknown admin key like any other section" do
    assert_raise ArgumentError, ~r/unknown Ankusa.Config key: admin.tokens/, fn ->
      Config.new(admin: %{enabled: true, tokens: ["nope"]})
    end
  end

  # ── tenant-scoped sources ──────────────────────────────────────────────────

  test "writing a source against a read-only store is 409", %{inst: inst} do
    # The module-level setup configures the default read-only (Static) store.
    conn =
      call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec(%{"name" => "billing"})))

    assert conn.status == 409
    assert %{"error" => "source_store_read_only"} = JSON.decode!(conn.resp_body)

    conn = call(inst, :delete, "/v1/tenants/acme/sources/billing")
    assert conn.status == 409
    assert %{"error" => "source_store_read_only"} = JSON.decode!(conn.resp_body)
  end

  describe "a source against the claim bucket's lifecycle rule" do
    @day_ms 86_400_000

    setup do
      # 40 days of bucket rule: the 1-day default horizon + 30 days of DLQ + 1 of
      # grace leaves 8 days of retry a claim-checking source may add
      config =
        test_config(
          roles: [:dispatch],
          admin: %{enabled: true},
          storage: %{
            blob_store: {Ankusa.Gateway.BlobStore.S3, bucket: "b", region: "us-east-1"}
          },
          claim_check: %{bucket_expiry_days: 40},
          source_store: {Ankusa.SourceStore.Persistent, decoder: &decoder/2}
        )

      put_config(config)
      start_supervised!({Ankusa.Store, instance: config.instance})
      start_supervised!({Ankusa.Audit, instance: config.instance})
      {:ok, pid} = Ankusa.SourceStore.Persistent.start_link(instance: config.instance)
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      %{inst: config.instance}
    end

    defp sqs_spec(days, extra \\ %{}) do
      spec(
        Map.merge(
          %{"sinks" => [%{"type" => "sqs"}], "retry" => %{"max_elapsed_ms" => days * @day_ms}},
          extra
        )
      )
    end

    test "a retry horizon past the rule is 422 retry_exceeds_claim_expiry on create, nothing stored",
         %{inst: inst} do
      body = JSON.encode!(sqs_spec(10, %{"name" => "billing"}))
      conn = call(inst, :post, "/v1/tenants/acme/sources", body)

      assert conn.status == 422

      assert %{"error" => "retry_exceeds_claim_expiry", "message" => message} =
               JSON.decode!(conn.resp_body)

      assert message =~ "claim_check.bucket_expiry_days is 40"
      assert message =~ "retry.max_elapsed_ms"
      assert call(inst, :get, "/v1/tenants/acme/sources/billing").status == 404
    end

    test "within the rule it is stored and shown; an update past it is 422 and changes nothing",
         %{inst: inst} do
      ok = JSON.encode!(sqs_spec(5, %{"name" => "billing"}))
      conn = call(inst, :post, "/v1/tenants/acme/sources", ok)
      assert conn.status == 201
      assert JSON.decode!(conn.resp_body)["retry"] == %{"max_elapsed_ms" => 5 * @day_ms}

      conn = call(inst, :put, "/v1/tenants/acme/sources/billing", JSON.encode!(sqs_spec(10)))
      assert conn.status == 422
      assert %{"error" => "retry_exceeds_claim_expiry"} = JSON.decode!(conn.resp_body)

      conn = call(inst, :get, "/v1/tenants/acme/sources/billing")
      assert conn.status == 200
      assert JSON.decode!(conn.resp_body)["retry"] == %{"max_elapsed_ms" => 5 * @day_ms}
    end

    test "a source with no claim-checking sink may retry as long as it likes", %{inst: inst} do
      body =
        JSON.encode!(spec(%{"name" => "logs", "retry" => %{"max_elapsed_ms" => 20 * @day_ms}}))

      assert call(inst, :post, "/v1/tenants/acme/sources", body).status == 201
    end
  end

  describe "tenant-scoped sources with a writable store" do
    setup do
      config =
        test_config(
          roles: [:dispatch],
          admin: %{enabled: true},
          source_store: {Ankusa.SourceStore.Persistent, decoder: &decoder/2}
        )

      put_config(config)
      start_supervised!({Ankusa.Store, instance: config.instance})
      start_supervised!({Ankusa.Audit, instance: config.instance})
      {:ok, pid} = Ankusa.SourceStore.Persistent.start_link(instance: config.instance)
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      %{inst: config.instance, config: config}
    end

    test "create, then list, then get one source", %{inst: inst} do
      conn =
        call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec(%{"name" => "billing"})))

      assert conn.status == 201
      created = JSON.decode!(conn.resp_body)

      assert created["tenant"] == "acme"
      assert created["name"] == "billing"
      assert created["source_id"] == "acme.billing"
      assert created["ingest_path"] == "/webhooks/acme.billing"

      assert created["verify"] == %{
               "type" => "hmac",
               "secret" => "[REDACTED]",
               "signature_header" => "X-Sig"
             }

      assert created["on_verify_failure"] == "reject"
      assert created["trust_url_tenant"] == false
      assert created["sinks"] == [%{"type" => "log"}]
      refute conn.resp_body =~ "s3cr3t"

      conn = call(inst, :get, "/v1/tenants/acme/sources")
      assert conn.status == 200
      assert %{"tenant" => "acme", "entries" => [listed]} = JSON.decode!(conn.resp_body)
      assert listed == created

      conn = call(inst, :get, "/v1/tenants/acme/sources/billing")
      assert conn.status == 200
      assert JSON.decode!(conn.resp_body) == created
    end

    test "event_type: a source's view shows its event type, a preset name or a header/json map",
         %{inst: inst} do
      for {name, event_type} <- [
            {"preset", "github"},
            {"header", %{"header" => "X-Event"}},
            {"json", %{"json" => "data.kind"}}
          ] do
        body = JSON.encode!(spec(%{"name" => name, "event_type" => event_type}))
        conn = call(inst, :post, "/v1/tenants/acme/sources", body)
        assert conn.status == 201
        assert JSON.decode!(conn.resp_body)["event_type"] == event_type

        conn = call(inst, :get, "/v1/tenants/acme/sources/#{name}")
        assert conn.status == 200
        assert JSON.decode!(conn.resp_body)["event_type"] == event_type
      end

      # A source with none shows none.
      conn =
        call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec(%{"name" => "bare"})))

      assert conn.status == 201
      refute Map.has_key?(JSON.decode!(conn.resp_body), "event_type")
    end

    test "filter: a sink's filter is shown as written, never redacted", %{inst: inst} do
      filter = %{
        "all" => [
          %{"tenant" => "acme"},
          %{"header.x-github-event" => ["push", "ping"]},
          %{"not" => %{"json.repository.private" => %{"eq" => "true"}}}
        ]
      }

      body =
        JSON.encode!(
          spec(%{
            "name" => "routed",
            "sinks" => [%{"type" => "log", "filter" => filter}, %{"type" => "log"}]
          })
        )

      conn = call(inst, :post, "/v1/tenants/acme/sources", body)
      assert conn.status == 201
      assert [%{"filter" => ^filter}, second] = JSON.decode!(conn.resp_body)["sinks"]
      refute Map.has_key?(second, "filter")

      conn = call(inst, :get, "/v1/tenants/acme/sources/routed")
      assert conn.status == 200
      assert [%{"type" => "log", "filter" => ^filter}, _] = JSON.decode!(conn.resp_body)["sinks"]
    end

    test "filter: a malformed filter is 400 invalid_source and nothing is stored", %{inst: inst} do
      body =
        JSON.encode!(
          spec(%{
            "name" => "bad",
            "sinks" => [%{"type" => "log", "filter" => %{"nope" => "x"}}]
          })
        )

      conn = call(inst, :post, "/v1/tenants/acme/sources", body)
      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "filter"
      assert call(inst, :get, "/v1/tenants/acme/sources/bad").status == 404
    end

    test "filter: a header the store_headers policy drops is 400 invalid_source", %{inst: inst} do
      body =
        JSON.encode!(
          spec(%{
            "name" => "dropped",
            "sinks" => [%{"type" => "log", "filter" => %{"header.authorization" => "x"}}]
          })
        )

      conn = call(inst, :post, "/v1/tenants/acme/sources", body)
      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "drops or hashes"
      assert call(inst, :get, "/v1/tenants/acme/sources/dropped").status == 404
    end

    test "list is sorted by name and scoped to its tenant", %{inst: inst} do
      for name <- ~w(zebra apple mango) do
        assert call(
                 inst,
                 :post,
                 "/v1/tenants/acme/sources",
                 JSON.encode!(spec(%{"name" => name}))
               ).status ==
                 201
      end

      assert call(
               inst,
               :post,
               "/v1/tenants/beta/sources",
               JSON.encode!(spec(%{"name" => "apple"}))
             ).status ==
               201

      assert %{"entries" => entries} =
               JSON.decode!(call(inst, :get, "/v1/tenants/acme/sources").resp_body)

      assert Enum.map(entries, & &1["name"]) == ~w(apple mango zebra)

      assert %{"entries" => beta} =
               JSON.decode!(call(inst, :get, "/v1/tenants/beta/sources").resp_body)

      assert Enum.map(beta, & &1["source_id"]) == ["beta.apple"]
    end

    test "verify defaults to type none when absent", %{inst: inst} do
      body = %{"name" => "plain", "sinks" => [%{"type" => "log"}]}

      conn = call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(body))
      assert conn.status == 201

      entry = JSON.decode!(conn.resp_body)
      assert entry["verify"] == %{"type" => "none"}
      assert entry["on_verify_failure"] == nil
    end

    test "a token secret and a public key are hidden; where a credential travels and what is pinned is shown",
         %{inst: inst} do
      fingerprint = String.duplicate("ab", 32)

      verifiers = %{
        "tok" => %{
          "type" => "token",
          "secret" => "tok-canary",
          "location" => "header",
          "header" => "X-Hook"
        },
        "query" => %{
          "type" => "token",
          "secret" => "tok-canary-2",
          "location" => "query",
          "param" => "token"
        },
        "asym" => %{
          "type" => "asymmetric",
          "public_key" => "whpk_canary-key",
          "algorithm" => "rsa_sha256",
          "signature_header" => "X-Sig",
          "encoding" => "hex"
        },
        "cert" => %{
          "type" => "client_cert",
          "fingerprints" => [fingerprint],
          "subjects" => ["cn:ops"]
        }
      }

      for {name, verify} <- verifiers do
        conn =
          call(
            inst,
            :post,
            "/v1/tenants/acme/sources",
            JSON.encode!(spec(%{"name" => name, "verify" => verify}))
          )

        assert conn.status == 201
        refute conn.resp_body =~ "canary"

        expected =
          verify
          |> Map.replace_lazy("secret", fn _ -> "[REDACTED]" end)
          |> Map.replace_lazy("public_key", fn _ -> "[REDACTED]" end)

        assert JSON.decode!(conn.resp_body)["verify"] == expected
      end

      listed = call(inst, :get, "/v1/tenants/acme/sources")
      refute listed.resp_body =~ "canary"
      assert listed.resp_body =~ fingerprint
    end

    test "PUT replaces the spec and a name in the body is ignored", %{inst: inst} do
      call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec(%{"name" => "billing"})))

      edit = %{"name" => "not-billing", "sinks" => [%{"type" => "log"}]}

      conn = call(inst, :put, "/v1/tenants/acme/sources/billing", JSON.encode!(edit))
      assert conn.status == 200

      entry = JSON.decode!(conn.resp_body)
      assert entry["name"] == "billing"
      assert entry["source_id"] == "acme.billing"
      assert entry["verify"] == %{"type" => "none"}
      assert entry["sinks"] == [%{"type" => "log"}]
    end

    test "redacts secrets at any depth, http headers, and URL passwords", %{inst: inst} do
      spec =
        spec(%{
          "name" => "hooks",
          "sinks" => [
            %{
              "type" => "http",
              "url" => "https://user:leakhunter@example.test/hook",
              "headers" => %{"authorization" => "Bearer leakhunter", "x-team" => "payments"}
            },
            %{"type" => "log", "password" => "leakhunter", "nested" => %{"token" => "leakhunter"}}
          ]
        })

      conn = call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec))
      assert conn.status == 201
      refute conn.resp_body =~ "leakhunter"

      entry = JSON.decode!(conn.resp_body)
      assert [http, log] = entry["sinks"]
      assert http["url"] == "https://user:[REDACTED]@example.test/hook"
      assert http["headers"] == %{"authorization" => "[REDACTED]", "x-team" => "[REDACTED]"}
      assert log["password"] == "[REDACTED]"
      assert log["nested"]["token"] == "[REDACTED]"
    end

    test "a bad tenant is 400 invalid_tenant on every route", %{inst: inst} do
      for {method, path, body} <- [
            {:get, "/v1/tenants/bad.tenant/sources", ""},
            {:post, "/v1/tenants/bad.tenant/sources", JSON.encode!(spec(%{"name" => "billing"}))},
            {:get, "/v1/tenants/bad.tenant/sources/billing", ""},
            {:put, "/v1/tenants/bad.tenant/sources/billing", JSON.encode!(spec())}
          ] do
        conn = call(inst, method, path, body)
        assert conn.status == 400, "#{method} #{path} returned #{conn.status}"
        assert %{"error" => "invalid_tenant"} = JSON.decode!(conn.resp_body)
      end
    end

    test "a bad name is 400 invalid_source with a message", %{inst: inst} do
      long = String.duplicate("a", 65)

      conn = call(inst, :get, "/v1/tenants/acme/sources/#{long}")
      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "name"

      conn = call(inst, :put, "/v1/tenants/acme/sources/#{long}", JSON.encode!(spec()))
      assert conn.status == 400
      assert %{"error" => "invalid_source"} = JSON.decode!(conn.resp_body)
    end

    test "a non-JSON or non-object body is 400 invalid_source", %{inst: inst} do
      for body <- ["not json", "[]", "", ~s("string")] do
        conn = call(inst, :post, "/v1/tenants/acme/sources", body)
        assert conn.status == 400, "body #{inspect(body)} returned #{conn.status}"
        assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
        assert message =~ "JSON object"
      end
    end

    test "a spec the decoder rejects is 400 invalid_source with the decoder's message", %{
      inst: inst
    } do
      conn =
        call(
          inst,
          :post,
          "/v1/tenants/acme/sources",
          JSON.encode!(%{"name" => "billing", "sinks" => []})
        )

      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "sinks"
    end

    test "getting or updating a missing source is 404", %{inst: inst} do
      conn = call(inst, :get, "/v1/tenants/acme/sources/nope")
      assert conn.status == 404
      assert %{"error" => "source_not_found"} = JSON.decode!(conn.resp_body)

      conn = call(inst, :put, "/v1/tenants/acme/sources/nope", JSON.encode!(spec()))
      assert conn.status == 404
      assert %{"error" => "source_not_found"} = JSON.decode!(conn.resp_body)
    end

    test "DELETE removes the source and it disappears from the list", %{inst: inst} do
      body = JSON.encode!(spec(%{"name" => "billing"}))
      assert call(inst, :post, "/v1/tenants/acme/sources", body).status == 201

      assert call(
               inst,
               :post,
               "/v1/tenants/acme/sources",
               JSON.encode!(spec(%{"name" => "other"}))
             ).status == 201

      conn = call(inst, :delete, "/v1/tenants/acme/sources/billing")
      assert conn.status == 204
      assert conn.resp_body in ["", nil]

      assert call(inst, :get, "/v1/tenants/acme/sources/billing").status == 404

      assert %{"entries" => entries} =
               JSON.decode!(call(inst, :get, "/v1/tenants/acme/sources").resp_body)

      assert Enum.map(entries, & &1["name"]) == ["other"]
    end

    test "DELETE of a missing source is 404", %{inst: inst} do
      conn = call(inst, :delete, "/v1/tenants/acme/sources/nope")
      assert conn.status == 404
      assert %{"error" => "source_not_found"} = JSON.decode!(conn.resp_body)
    end

    test "a seeded source is not deletable: 400 invalid_source", %{inst: _inst} do
      config =
        test_config(
          roles: [:dispatch],
          admin: %{enabled: true},
          source_store:
            {Ankusa.SourceStore.Persistent,
             [
               decoder: &decoder/2,
               sources: %{
                 "acme.billing" => [tenant_id: "acme", sinks: [{Ankusa.Sink.Log, []}]]
               }
             ]}
        )

      put_config(config)
      start_supervised!({Ankusa.Store, instance: config.instance})
      start_supervised!({Ankusa.Audit, instance: config.instance})
      {:ok, pid} = Ankusa.SourceStore.Persistent.start_link(instance: config.instance)
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      conn = call(config.instance, :delete, "/v1/tenants/acme/sources/billing")
      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "read-only"
    end

    test "a bad tenant is 400 invalid_tenant on delete", %{inst: inst} do
      conn = call(inst, :delete, "/v1/tenants/bad.tenant/sources/billing")
      assert conn.status == 400
      assert %{"error" => "invalid_tenant"} = JSON.decode!(conn.resp_body)
    end

    test "a bad name is 400 invalid_source on delete", %{inst: inst} do
      conn = call(inst, :delete, "/v1/tenants/acme/sources/#{String.duplicate("a", 65)}")
      assert conn.status == 400
      assert %{"error" => "invalid_source", "message" => message} = JSON.decode!(conn.resp_body)
      assert message =~ "name"
    end

    test "creating an existing source is 409 source_exists", %{inst: inst} do
      body = JSON.encode!(spec(%{"name" => "billing"}))
      assert call(inst, :post, "/v1/tenants/acme/sources", body).status == 201

      conn = call(inst, :post, "/v1/tenants/acme/sources", body)
      assert conn.status == 409
      assert %{"error" => "source_exists"} = JSON.decode!(conn.resp_body)
    end

    test "a body over 64 KiB is 400 invalid_source", %{inst: inst} do
      oversized =
        JSON.encode!(spec(%{"name" => "billing", "padding" => String.duplicate("x", 70_000)}))

      conn = call(inst, :post, "/v1/tenants/acme/sources", oversized)
      assert conn.status == 400
      assert %{"error" => "invalid_source"} = JSON.decode!(conn.resp_body)
    end

    test "a write the store cannot persist is 503 store_unavailable, not 400", %{
      inst: inst
    } do
      body = JSON.encode!(spec(%{"name" => "billing"}))
      assert call(inst, :post, "/v1/tenants/acme/sources", body).status == 201

      # The source table survives; the store it persists to is gone.
      stop_supervised!({Ankusa.Store, inst})

      for conn <- [
            call(inst, :post, "/v1/tenants/acme/sources", JSON.encode!(spec(%{"name" => "x"}))),
            call(inst, :put, "/v1/tenants/acme/sources/billing", JSON.encode!(spec(%{}))),
            call(inst, :delete, "/v1/tenants/acme/sources/billing")
          ] do
        assert conn.status == 503
        assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
        assert Plug.Conn.get_resp_header(conn, "retry-after") == ["1"]
      end

      assert call(inst, :get, "/v1/tenants/acme/sources/billing").status == 200
    end
  end

  describe "a shared source under a tenant-path resolver" do
    setup do
      config =
        test_config(
          roles: [:dispatch],
          admin: %{enabled: true},
          route_resolver: {Ankusa.RouteResolver.TenantPath, []},
          rate_limits: %{default: %{rate: 1_000, burst: 1_000}},
          source_store: {Ankusa.SourceStore.Persistent, decoder: &decoder/2}
        )

      put_config(config)
      start_supervised!({Ankusa.Store, instance: config.instance})
      start_supervised!({Ankusa.Audit, instance: config.instance})
      {:ok, pid} = Ankusa.SourceStore.Persistent.start_link(instance: config.instance)
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      %{inst: config.instance}
    end

    test "trust_url_tenant is what lets an unverified one be written, and the view shows it", %{
      inst: inst
    } do
      open = %{"name" => "open", "verify" => %{"type" => "none"}}

      conn = call(inst, :post, "/v1/tenants/default/sources", JSON.encode!(spec(open)))
      assert conn.status == 400
      assert JSON.decode!(conn.resp_body)["error"] == "invalid_source"

      conn =
        call(
          inst,
          :post,
          "/v1/tenants/default/sources",
          JSON.encode!(spec(Map.put(open, "trust_url_tenant", true)))
        )

      assert conn.status == 201

      assert %{"name" => "open", "trust_url_tenant" => true} =
               created = JSON.decode!(conn.resp_body)

      conn = call(inst, :get, "/v1/tenants/default/sources/open")
      assert conn.status == 200
      assert JSON.decode!(conn.resp_body) == created

      conn = call(inst, :get, "/v1/tenants/default/sources")
      assert %{"entries" => [^created]} = JSON.decode!(conn.resp_body)
    end
  end

  describe "source delete with undelivered rows" do
    test "DELETE with queued rows is 409 source_has_deliveries and keeps the source" do
      config = start_backlog_instance([:edge, :dispatch])
      create_source!(config.instance, "billing")
      ingest!(config, "acme.billing", "one")
      ingest!(config, "acme.billing", "two")
      # One failed attempt each; then both rows wait out an hour's backoff.
      assert {:ok, 0} = Pipeline.tick(config.instance)

      conn = call(config.instance, :delete, "/v1/tenants/acme/sources/billing")
      assert conn.status == 409

      assert JSON.decode!(conn.resp_body) == %{
               "error" => "source_has_deliveries",
               "pending" => 2,
               "inflight" => 0
             }

      assert call(config.instance, :get, "/v1/tenants/acme/sources/billing").status == 200
    end

    test "?deliveries=dead_letter dead-letters the backlog, then deletes; a re-created source starts empty" do
      config = start_backlog_instance([:edge, :dispatch])
      inst = config.instance
      create_source!(inst, "billing")
      create_source!(inst, "other")
      ingest!(config, "acme.billing", "one")
      ingest!(config, "acme.billing", "two")
      ingest!(config, "acme.other", "three")
      assert {:ok, 0} = Pipeline.tick(inst)

      conn = call(inst, :delete, "/v1/tenants/acme/sources/billing?deliveries=dead_letter")
      assert conn.status == 204

      assert {:ok, %{total: 2, entries: entries}} = Ankusa.Queue.dead(inst, limit: 10)
      assert Enum.map(entries, & &1.envelope.body) |> Enum.sort() == ["one", "two"]
      assert Enum.all?(entries, &(&1.reason == inspect({:source_gone, "acme.billing"})))
      assert call(inst, :get, "/v1/tenants/acme/sources/billing").status == 404

      # Another source's backlog is untouched.
      assert {:ok, %{pending: 1, inflight: 0}} =
               Ankusa.Queue.pending_for_source(inst, "acme.other")

      create_source!(inst, "billing")

      assert {:ok, %{pending: 0, inflight: 0}} =
               Ankusa.Queue.pending_for_source(inst, "acme.billing")

      assert {:ok, 0} = Pipeline.tick(inst)
      assert {:ok, %{total: 2}} = Ankusa.Queue.dead(inst, limit: 10)
    end

    test "an unknown ?deliveries= value is 400 invalid_filter" do
      config = start_backlog_instance([:edge, :dispatch])
      create_source!(config.instance, "billing")

      conn = call(config.instance, :delete, "/v1/tenants/acme/sources/billing?deliveries=drop")
      assert conn.status == 400

      assert JSON.decode!(conn.resp_body) == %{
               "error" => "invalid_filter",
               "field" => "deliveries"
             }

      assert call(config.instance, :get, "/v1/tenants/acme/sources/billing").status == 200
    end

    test "?deliveries=dead_letter on a node without dispatch is 409 role_not_enabled" do
      config = start_backlog_instance([:edge])
      create_source!(config.instance, "billing")
      ingest!(config, "acme.billing", "one")

      conn =
        call(config.instance, :delete, "/v1/tenants/acme/sources/billing?deliveries=dead_letter")

      assert conn.status == 409

      assert JSON.decode!(conn.resp_body) == %{
               "error" => "role_not_enabled",
               "role" => "dispatch"
             }

      assert call(config.instance, :get, "/v1/tenants/acme/sources/billing").status == 200
    end

    test "rows written before rows carried their source are matched by their hook" do
      config = start_backlog_instance([:edge])
      inst = config.instance
      create_source!(inst, "billing")
      create_source!(inst, "other")
      ingest!(config, "acme.billing", "one")
      ingest!(config, "acme.billing", "two")
      ingest!(config, "acme.other", "three")

      {:ok, ord} = Ankusa.Queue.Tenants.ord(inst, "acme")

      {:ok, dues} =
        Deliveries.due_for_tenant(inst, ord, System.system_time(:millisecond), 0, 10, 1_000_000)

      assert [first, second, third] = Enum.sort_by(dues, & &1.seq)

      # `first` and `third` lose `source_id`, as rows from before it existed;
      # `second` is claimed (in flight).
      for due <- [first, third] do
        {:ok, row} = Deliveries.row(inst, due.seq, due.sink)
        legacy = Deliveries.encode_row(Map.delete(row, :source_id))
        :ok = Store.write(inst, [{:put, :deliveries, Keys.delivery(due.seq, due.sink), legacy}])
      end

      :ok = Deliveries.claim(inst, [second])

      assert {:ok, %{pending: 1, inflight: 1}} =
               Ankusa.Queue.pending_for_source(inst, "acme.billing")

      assert {:ok, %{pending: 1, inflight: 0}} =
               Ankusa.Queue.pending_for_source(inst, "acme.other")

      conn = call(inst, :delete, "/v1/tenants/acme/sources/billing")
      assert conn.status == 409
      assert %{"pending" => 1, "inflight" => 1} = JSON.decode!(conn.resp_body)
    end
  end

  describe "per-tenant rate limits" do
    setup do
      config =
        test_config(
          roles: [:edge],
          admin: %{enabled: true, port: 0},
          rate_limits: %{
            default: %{rate: 5, burst: 10},
            tenants: %{"acme" => %{rate: 1, burst: 2}}
          }
        )

      put_config(config)
      start_supervised!({Ankusa.Instance, config})
      %{inst: config.instance, config: config}
    end

    test "GET reports the config's limit, or the default", %{inst: inst} do
      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body) ==
               %{"tenant" => "acme", "rate" => 1, "burst" => 2, "source" => "config"}

      assert JSON.decode!(call(inst, :get, "/v1/tenants/globex/rate-limit").resp_body) ==
               %{"tenant" => "globex", "rate" => 5, "burst" => 10, "source" => "default"}
    end

    test "PUT takes effect at once, and DELETE hands the tenant back to config", %{inst: inst} do
      put = call(inst, :put, "/v1/tenants/acme/rate-limit", ~s({"rate":2.5,"burst":4}))

      assert put.status == 200

      assert JSON.decode!(put.resp_body) ==
               %{"tenant" => "acme", "rate" => 2.5, "burst" => 4, "source" => "override"}

      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body)["source"] ==
               "override"

      assert JSON.decode!(call(inst, :get, "/v1/rate-limits").resp_body) == %{
               "default" => %{"rate" => 5, "burst" => 10},
               "tenants" => [
                 %{"tenant" => "acme", "rate" => 2.5, "burst" => 4, "source" => "override"}
               ],
               "next_cursor" => nil
             }

      # 204 carries no body.
      assert call(inst, :delete, "/v1/tenants/acme/rate-limit").status == 204

      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body)["source"] ==
               "config"

      assert JSON.decode!(call(inst, :delete, "/v1/tenants/acme/rate-limit").resp_body) ==
               %{"error" => "rate_limit_not_found"}
    end

    @tag :capture_log
    test "an override the node cannot persist is 503 and changes nothing", %{inst: inst} do
      # The store under the limiter goes away: the write cannot land, so the
      # override is refused rather than applied in memory only.
      :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

      conn = call(inst, :put, "/v1/tenants/acme/rate-limit", ~s({"rate":100,"burst":100}))

      assert conn.status == 503
      assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}

      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body)["source"] ==
               "config"
    end

    test "a bad limit is 400 invalid_rate_limit, named", %{inst: inst} do
      for {body, message} <- [
            {~s({"rate":0,"burst":1}), "rate must be a number greater than 0, got 0"},
            {~s({"rate":1}), "burst is required"},
            {~s({"rate":1,"burst":1.5}), "burst must be an integer of at least 1, got 1.5"},
            {~s({"rate":1,"burst":1,"per":"s"}), ~s(unknown field "per")},
            {~s({"rate":1,"burst":1,"max_queue":0}),
             "max_queue must be an integer of at least 1, got 0"},
            {~s({"rate":1,"burst":1,"burst_bytes":5}), "burst_bytes needs bytes_per_second"},
            {~s({"rate":1,"burst":1,"quota":{"period":"week","hooks":3}}),
             ~s(quota.period must be one of day, month, manual, got "week")},
            {"[1]", "body must be a JSON object"},
            {"not json", "body must be a JSON object"}
          ] do
        conn = call(inst, :put, "/v1/tenants/acme/rate-limit", body)

        assert conn.status == 400, "#{body} returned #{conn.status}"

        assert %{"error" => "invalid_rate_limit", "message" => ^message} =
                 JSON.decode!(conn.resp_body)
      end
    end

    test "PUT takes the optional admission keys, and GET and the listing return them", %{
      inst: inst
    } do
      body =
        ~s({"rate":2,"burst":4,"bytes_per_second":1000,"burst_bytes":2000,) <>
          ~s("max_body_bytes":512,"max_queue":3,"max_queue_bytes":4096})

      put = call(inst, :put, "/v1/tenants/acme/rate-limit", body)
      assert put.status == 200

      expected = %{
        "tenant" => "acme",
        "rate" => 2,
        "burst" => 4,
        "bytes_per_second" => 1000,
        "burst_bytes" => 2000,
        "max_body_bytes" => 512,
        "max_queue" => 3,
        "max_queue_bytes" => 4096,
        "source" => "override"
      }

      assert JSON.decode!(put.resp_body) == expected
      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body) == expected

      assert %{"tenants" => [^expected]} =
               JSON.decode!(call(inst, :get, "/v1/rate-limits").resp_body)

      # A limit that sets none of them reads exactly as it always did.
      assert JSON.decode!(call(inst, :get, "/v1/tenants/globex/rate-limit").resp_body) ==
               %{"tenant" => "globex", "rate" => 5, "burst" => 10, "source" => "default"}
    end

    test "PUT takes a quota, and GET and the listing return it", %{inst: inst} do
      body = ~s({"rate":2,"burst":4,"quota":{"period":"day","hooks":3}})
      put = call(inst, :put, "/v1/tenants/acme/rate-limit", body)
      assert put.status == 200

      expected = %{
        "tenant" => "acme",
        "rate" => 2,
        "burst" => 4,
        "quota" => %{"period" => "day", "hooks" => 3},
        "source" => "override"
      }

      assert JSON.decode!(put.resp_body) == expected
      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body) == expected

      assert %{"tenants" => [^expected]} =
               JSON.decode!(call(inst, :get, "/v1/rate-limits").resp_body)
    end

    test "PUT takes a hold, GET and the listing return it, and a bad one is 400", %{inst: inst} do
      body = ~s({"rate":2,"burst":4,"hold":{"max_hooks":2,"days":7}})
      put = call(inst, :put, "/v1/tenants/acme/rate-limit", body)
      assert put.status == 200

      expected = %{
        "tenant" => "acme",
        "rate" => 2,
        "burst" => 4,
        "hold" => %{"max_hooks" => 2, "days" => 7},
        "source" => "override"
      }

      assert JSON.decode!(put.resp_body) == expected
      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body) == expected

      assert %{"tenants" => [^expected]} =
               JSON.decode!(call(inst, :get, "/v1/rate-limits").resp_body)

      bad =
        call(
          inst,
          :put,
          "/v1/tenants/acme/rate-limit",
          ~s({"rate":2,"burst":4,"hold":{"days":0}})
        )

      assert bad.status == 400

      assert JSON.decode!(bad.resp_body) == %{
               "error" => "invalid_rate_limit",
               "message" => "hold.days must be an integer from 1 to 365, got 0"
             }

      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body) == expected
    end

    test "a bad tenant is 400 invalid_tenant on every route", %{inst: inst} do
      for {method, body} <- [
            {:get, ""},
            {:put, ~s({"rate":1,"burst":1})},
            {:delete, ""}
          ] do
        conn = call(inst, method, "/v1/tenants/bad.tenant/rate-limit", body)
        assert conn.status == 400, "#{method} returned #{conn.status}"
        assert %{"error" => "invalid_tenant"} = JSON.decode!(conn.resp_body)
      end
    end

    defp audit_actions(inst) do
      %{"entries" => entries} = JSON.decode!(call(inst, :get, "/v1/audit").resp_body)
      Enum.map(entries, & &1["action"])
    end

    defp page_tenants(conn),
      do: for(%{"tenant" => t} <- JSON.decode!(conn.resp_body)["tenants"], do: t)

    test "a PUT of the limit in force is 200 and writes nothing", %{inst: inst} do
      body = ~s({"rate":2,"burst":4,"quota":{"period":"day","hooks":3}})
      assert call(inst, :put, "/v1/tenants/acme/rate-limit", body).status == 200
      rows = audit_actions(inst)

      again = call(inst, :put, "/v1/tenants/acme/rate-limit", body)
      assert again.status == 200
      assert JSON.decode!(again.resp_body)["source"] == "override"
      assert audit_actions(inst) == rows
    end

    test "the listing is paged in name order, the config's tenants among the overrides", %{
      inst: inst
    } do
      for tenant <- ["bravo", "delta", "echo"],
          do:
            assert(
              call(inst, :put, "/v1/tenants/#{tenant}/rate-limit", ~s({"rate":1,"burst":1})).status ==
                200
            )

      first = call(inst, :get, "/v1/rate-limits?limit=2")
      assert first.status == 200
      assert page_tenants(first) == ["acme", "bravo"]

      assert %{"default" => %{"rate" => 5, "burst" => 10}, "next_cursor" => "bravo"} =
               JSON.decode!(first.resp_body)

      second = call(inst, :get, "/v1/rate-limits?limit=2&cursor=bravo")
      assert page_tenants(second) == ["delta", "echo"]
      assert JSON.decode!(second.resp_body)["next_cursor"] == nil

      last = call(inst, :get, "/v1/rate-limits?limit=2&cursor=echo")

      assert JSON.decode!(last.resp_body) == %{
               "default" => %{"rate" => 5, "burst" => 10},
               "tenants" => [],
               "next_cursor" => nil
             }

      # A cursor naming a tenant that is gone still pages on from its place.
      assert call(inst, :delete, "/v1/tenants/bravo/rate-limit").status == 204
      assert page_tenants(call(inst, :get, "/v1/rate-limits?limit=1&cursor=bravo")) == ["delta"]

      # Out of range is clamped: 0 is a page of one.
      assert page_tenants(call(inst, :get, "/v1/rate-limits?limit=0")) == ["acme"]

      for {query, field} <- [{"limit=x", "limit"}, {"cursor=bad.name", "cursor"}] do
        conn = call(inst, :get, "/v1/rate-limits?" <> query)
        assert conn.status == 400, query
        assert JSON.decode!(conn.resp_body) == %{"error" => "invalid_filter", "field" => field}
      end
    end

    test "PUT /v1/rate-limits sets and deletes many overrides in one audited write", %{
      inst: inst
    } do
      assert call(inst, :put, "/v1/tenants/gone/rate-limit", ~s({"rate":1,"burst":1})).status ==
               200

      assert call(inst, :put, "/v1/tenants/same/rate-limit", ~s({"rate":1,"burst":1})).status ==
               200

      rows = length(audit_actions(inst))

      body =
        JSON.encode!(%{
          "tenants" => %{
            "acme" => %{
              "rate" => 7,
              "burst" => 7,
              "quota" => %{"period" => "month", "hooks" => 9}
            },
            "new" => %{"rate" => 2, "burst" => 3},
            "same" => %{"rate" => 1, "burst" => 1},
            "gone" => nil,
            "never" => nil
          }
        })

      conn = call(inst, :put, "/v1/rate-limits", body)
      assert conn.status == 200
      assert JSON.decode!(conn.resp_body) == %{"put" => 2, "deleted" => 1, "unchanged" => 2}

      assert [%{"action" => "rate_limit.bulk", "tenant" => nil} = row | _] =
               JSON.decode!(call(inst, :get, "/v1/audit").resp_body)["entries"]

      assert row["detail"] == %{
               "put" => 2,
               "deleted" => 1,
               "tenants" => %{"put" => ["acme", "new"], "deleted" => ["gone"]}
             }

      assert length(audit_actions(inst)) == rows + 1

      assert %{
               "source" => "override",
               "rate" => 7,
               "quota" => %{"period" => "month", "hooks" => 9}
             } =
               JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body)

      assert JSON.decode!(call(inst, :get, "/v1/tenants/gone/rate-limit").resp_body)["source"] ==
               "default"

      # The same body again changes nothing and writes nothing.
      again = call(inst, :put, "/v1/rate-limits", body)
      assert JSON.decode!(again.resp_body) == %{"put" => 0, "deleted" => 0, "unchanged" => 5}
      assert length(audit_actions(inst)) == rows + 1
    end

    test "PUT /v1/rate-limits with one bad limit is 400 naming it, and changes nothing", %{
      inst: inst
    } do
      rows = audit_actions(inst)

      body =
        JSON.encode!(%{
          "tenants" => %{
            "aaa" => %{"rate" => 1, "burst" => 1},
            "bbb" => %{"rate" => 0, "burst" => 1},
            "ccc" => %{"rate" => 1, "burst" => 1}
          }
        })

      conn = call(inst, :put, "/v1/rate-limits", body)
      assert conn.status == 400

      assert JSON.decode!(conn.resp_body) == %{
               "error" => "invalid_rate_limit",
               "tenant" => "bbb",
               "message" => "rate must be a number greater than 0, got 0"
             }

      for tenant <- ["aaa", "ccc"] do
        assert JSON.decode!(call(inst, :get, "/v1/tenants/#{tenant}/rate-limit").resp_body)[
                 "source"
               ] ==
                 "default"
      end

      assert audit_actions(inst) == rows

      for {body, tenant, message} <- [
            {~s({"tenants":{"bad.name":{"rate":1,"burst":1}}}), "bad.name",
             ~s(tenant "bad.name" must match [A-Za-z0-9_-]{1,64})},
            {~s({"tenants":{"acme":[1]}}), "acme", "limit must be a JSON object or null"}
          ] do
        conn = call(inst, :put, "/v1/rate-limits", body)
        assert conn.status == 400, body

        assert JSON.decode!(conn.resp_body) == %{
                 "error" => "invalid_rate_limit",
                 "tenant" => tenant,
                 "message" => message
               }
      end

      too_many = JSON.encode!(%{"tenants" => Map.new(1..1001, &{"t#{&1}", nil})})

      for {body, message} <- [
            {too_many, "at most 1000 tenants per call"},
            {~s({"tenants":[]}), "tenants must be an object of tenant id to limit or null"},
            {~s({}), "tenants must be an object of tenant id to limit or null"},
            {~s({"tenants":{},"dry_run":true}), ~s(unknown field "dry_run")},
            {"[1]", "body must be a JSON object"},
            {String.duplicate(" ", 1_048_577), "body must be at most 1048576 bytes"}
          ] do
        conn = call(inst, :put, "/v1/rate-limits", body)
        assert conn.status == 400, message

        assert JSON.decode!(conn.resp_body) == %{
                 "error" => "invalid_rate_limit",
                 "message" => message
               }
      end
    end

    @tag :capture_log
    test "PUT /v1/rate-limits the node cannot persist is 503 and changes nothing", %{inst: inst} do
      :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

      conn =
        call(inst, :put, "/v1/rate-limits", ~s({"tenants":{"acme":{"rate":100,"burst":100}}}))

      assert conn.status == 503
      assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}

      assert JSON.decode!(call(inst, :get, "/v1/tenants/acme/rate-limit").resp_body)["source"] ==
               "config"
    end
  end

  describe "quota reset" do
    alias Ankusa.Edge.Quota

    @day %{period: :day, hooks: 3}
    @manual %{period: :manual, hooks: 1}

    setup do
      config =
        test_config(
          roles: [:edge],
          admin: %{enabled: true, port: 0},
          rate_limits: %{
            default: %{rate: 5, burst: 10},
            tenants: %{
              "acme" => %{rate: 5, burst: 10, quota: @day},
              "manual-co" => %{rate: 5, burst: 10, quota: @manual}
            }
          }
        )

      put_config(config)
      start_supervised!({Ankusa.Instance, config})
      %{inst: config.instance}
    end

    defp reset(inst, tenant), do: call(inst, :post, "/v1/tenants/#{tenant}/quota/reset")

    defp reset_rows(inst),
      do: JSON.decode!(call(inst, :get, "/v1/audit?action=quota.reset").resp_body)["entries"]

    test "clears the count it reports, audited, and the next charge is admitted", %{inst: inst} do
      for _ <- 1..3, do: assert({:ok, _} = Quota.charge(inst, "acme", @day, 5))
      assert {:exceeded, _ms} = Quota.charge(inst, "acme", @day, 5)
      :ok = Quota.flush(inst)
      assert {:ok, _row} = Store.get(inst, :default, Keys.quota_usage("acme"))

      conn = reset(inst, "acme")
      assert conn.status == 200

      assert JSON.decode!(conn.resp_body) == %{
               "tenant" => "acme",
               "reset" => true,
               "previous" => %{"hooks" => 3, "bytes" => 15}
             }

      # The stored count went with the reset, in its audit row's batch.
      assert Store.get(inst, :default, Keys.quota_usage("acme")) == :not_found

      assert [row] = reset_rows(inst)

      assert %{
               "action" => "quota.reset",
               "tenant" => "acme",
               "resource" => "acme",
               "result" => "ok",
               "detail" => %{"period" => "day", "hooks" => 3, "bytes" => 15}
             } = row

      assert {:ok, _} = Quota.charge(inst, "acme", @day, 5)
      assert %{hooks: 1} = Quota.usage(inst, "acme", @day)
    end

    test "a manual quota refuses until it is reset", %{inst: inst} do
      assert {:ok, _} = Quota.charge(inst, "manual-co", @manual, 1)
      assert {:exceeded, 3_600_000} = Quota.charge(inst, "manual-co", @manual, 1)

      assert %{"previous" => %{"hooks" => 1, "bytes" => 1}} =
               JSON.decode!(reset(inst, "manual-co").resp_body)

      assert {:ok, _} = Quota.charge(inst, "manual-co", @manual, 1)
    end

    test "a count of nothing is reset to nothing and writes no audit row", %{inst: inst} do
      conn = reset(inst, "acme")
      assert conn.status == 200

      assert JSON.decode!(conn.resp_body) == %{
               "tenant" => "acme",
               "reset" => true,
               "previous" => %{"hooks" => 0, "bytes" => 0}
             }

      assert reset_rows(inst) == []
    end

    test "a tenant whose limit has no quota is 409 no_quota", %{inst: inst} do
      # `globex` gets the default, which has none.
      conn = reset(inst, "globex")
      assert conn.status == 409
      assert JSON.decode!(conn.resp_body) == %{"error" => "no_quota"}

      # An override without a quota replaces `acme`'s configured one.
      assert call(inst, :put, "/v1/tenants/acme/rate-limit", ~s({"rate":1,"burst":1})).status ==
               200

      assert reset(inst, "acme").status == 409
      assert reset_rows(inst) == []
    end

    test "a bad tenant is 400 invalid_tenant", %{inst: inst} do
      conn = reset(inst, "bad.tenant")
      assert conn.status == 400
      assert JSON.decode!(conn.resp_body) == %{"error" => "invalid_tenant"}
    end

    @tag :capture_log
    test "a reset the store cannot record is 503 and keeps the count", %{inst: inst} do
      for _ <- 1..2, do: assert({:ok, _} = Quota.charge(inst, "acme", @day, 5))
      :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

      conn = reset(inst, "acme")
      assert conn.status == 503
      assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
      assert %{hooks: 2, bytes: 10} = Quota.usage(inst, "acme", @day)
    end
  end

  describe "tenant suspension" do
    setup do
      config =
        test_config(
          roles: [:edge],
          admin: %{enabled: true, port: 0},
          rate_limits: %{default: %{rate: 5, burst: 10}}
        )

      put_config(config)
      start_supervised!({Ankusa.Instance, config})
      %{inst: config.instance}
    end

    defp suspend(inst, tenant, body),
      do: call(inst, :put, "/v1/tenants/#{tenant}/suspension", body)

    defp suspension_rows(inst) do
      %{"entries" => entries} = JSON.decode!(call(inst, :get, "/v1/audit").resp_body)
      Enum.filter(entries, &(&1["action"] in ["tenant.suspend", "tenant.resume"]))
    end

    test "PUT suspends, a second PUT keeps since with a higher revision, DELETE lifts it, each audited",
         %{inst: inst} do
      conn = suspend(inst, "acme", ~s({"mode":"reject","reason":"non-payment"}))
      assert conn.status == 200

      assert %{
               "tenant" => "acme",
               "mode" => "reject",
               "reason" => "non-payment",
               "since" => since,
               "revision" => r1
             } = first = JSON.decode!(conn.resp_body)

      assert {:ok, _at, 0} = DateTime.from_iso8601(since)
      assert map_size(first) == 5

      conn = suspend(inst, "acme", ~s({"mode":"quarantine"}))
      assert conn.status == 200

      assert %{"mode" => "quarantine", "reason" => nil, "since" => ^since, "revision" => r2} =
               JSON.decode!(conn.resp_body)

      assert r2 > r1

      conn = call(inst, :delete, "/v1/tenants/acme/suspension")
      assert conn.status == 204
      assert conn.resp_body == ""

      # Newest first: the lift, then the two writes, each with its own revision.
      assert [resume, change, set] = suspension_rows(inst)

      assert %{"action" => "tenant.suspend", "tenant" => "acme", "resource" => "acme"} = set
      assert set["revision"] == r1
      assert set["detail"] == %{"mode" => "reject", "reason" => "non-payment"}
      assert %{"action" => "tenant.suspend", "revision" => ^r2} = change
      assert change["detail"] == %{"mode" => "quarantine", "reason" => nil}
      assert %{"action" => "tenant.resume", "tenant" => "acme", "result" => "ok"} = resume
      assert resume["revision"] > r2
    end

    test "DELETE of a tenant that is not suspended is 404 not_suspended and writes no row",
         %{inst: inst} do
      conn = call(inst, :delete, "/v1/tenants/acme/suspension")
      assert conn.status == 404
      assert JSON.decode!(conn.resp_body) == %{"error" => "not_suspended"}
      assert suspension_rows(inst) == []
    end

    test "a bad body is 400 invalid_suspension with the parser's message, a bad tenant 400 invalid_tenant",
         %{inst: inst} do
      for {body, message} <- [
            {"", "body must be a JSON object"},
            {"[1]", "body must be a JSON object"},
            {~s({"reason":"x"}), "mode must be one of reject, quarantine"},
            {~s({"mode":"stop"}), "mode must be one of reject, quarantine"},
            {~s({"mode":"reject","reason":#{JSON.encode!(String.duplicate("x", 257))}}),
             "reason must be a string of at most 256 bytes"},
            {~s({"mode":"reject","note":"x"}), ~s(unknown field "note")}
          ] do
        conn = suspend(inst, "acme", body)
        assert conn.status == 400, body

        assert JSON.decode!(conn.resp_body) == %{
                 "error" => "invalid_suspension",
                 "message" => message
               }
      end

      assert suspend(inst, "bad.tenant", ~s({"mode":"reject"})).status == 400

      assert JSON.decode!(call(inst, :delete, "/v1/tenants/bad.tenant/suspension").resp_body) ==
               %{"error" => "invalid_tenant"}

      assert suspension_rows(inst) == []
    end

    test "a node without the edge role is 409 role_not_enabled" do
      config = test_config(roles: [:dispatch], admin: %{enabled: true, port: 0})
      put_config(config)
      start_supervised!({Ankusa.Instance, config}, id: :dispatch_only)

      conn = suspend(config.instance, "acme", ~s({"mode":"reject"}))
      assert conn.status == 409
      assert %{"error" => "role_not_enabled"} = JSON.decode!(conn.resp_body)
    end

    @tag :capture_log
    test "a suspension the store cannot record is 503 and changes nothing", %{inst: inst} do
      :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

      conn = suspend(inst, "acme", ~s({"mode":"reject"}))
      assert conn.status == 503
      assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
      assert Ankusa.Tenant.Suspension.get(inst, "acme") == nil
    end
  end

  describe "tenant usage" do
    alias Ankusa.Edge.{Hold, Quota, RateLimiter}

    @usage_day %{period: :day, hooks: 3, bytes: 100}
    @usage_month %{period: :month, hooks: 10}
    @usage_manual %{period: :manual, bytes: 50}

    setup do
      config =
        test_config(
          roles: [:edge],
          admin: %{enabled: true, port: 0},
          source_store: {Ankusa.SourceStore.Static, sources: %{}},
          rate_limits: %{
            tenants: %{
              "acme" => %{rate: 5, burst: 10, quota: @usage_day},
              "monthly" => %{rate: 5, burst: 10, quota: @usage_month},
              "manual-co" => %{rate: 5, burst: 10, quota: @usage_manual}
            }
          }
        )

      put_config(config)
      start_supervised!({Ankusa.Instance, config})
      %{inst: config.instance}
    end

    defp usage(inst, tenant) do
      conn = call(inst, :get, "/v1/tenants/#{tenant}/usage")
      {conn.status, JSON.decode!(conn.resp_body)}
    end

    defp audit_count(inst),
      do: length(JSON.decode!(call(inst, :get, "/v1/audit").resp_body)["entries"])

    defp held_envelope(tenant) do
      %Ankusa.Envelope{
        id: Ankusa.UUIDv7.generate(),
        source_id: "demo",
        tenant_id: tenant,
        received_at: System.system_time(:millisecond),
        method: "POST",
        path: "/webhooks/#{tenant}/demo",
        headers: [],
        body: "{}",
        size: 2
      }
    end

    test "a tenant with no limit reads unlimited, no quota, nothing held, not suspended",
         %{inst: inst} do
      assert {200, body} = usage(inst, "globex")

      assert body == %{
               "tenant" => "globex",
               "limit" => %{"rate" => nil, "burst" => nil, "source" => "none"},
               "quota" => nil,
               "queue" => %{"hooks" => 0, "bytes" => 0},
               "held" => %{
                 "hooks" => 0,
                 "bytes" => 0,
                 "max_hooks" => 10_000,
                 "max_bytes" => 67_108_864
               },
               "suspension" => nil
             }
    end

    test "a day quota reads its count, what is left, its window and its state", %{inst: inst} do
      for _ <- 1..2, do: assert({:ok, _} = Quota.charge(inst, "acme", @usage_day, 5))

      assert {200, body} = usage(inst, "acme")

      assert body["limit"] == %{
               "rate" => 5,
               "burst" => 10,
               "quota" => %{"period" => "day", "hooks" => 3, "bytes" => 100},
               "source" => "config"
             }

      assert %{
               "period" => "day",
               "scope" => "node",
               "hooks" => %{"limit" => 3, "used" => 2, "remaining" => 1},
               "bytes" => %{"limit" => 100, "used" => 10, "remaining" => 90},
               "state" => "ok",
               "window_start" => window_start,
               "resets_at" => resets_at
             } = body["quota"]

      assert String.ends_with?(window_start, "T00:00:00Z")
      {:ok, start, 0} = DateTime.from_iso8601(window_start)
      {:ok, reset, 0} = DateTime.from_iso8601(resets_at)
      assert DateTime.diff(reset, start) == 86_400
      assert DateTime.compare(start, DateTime.utc_now()) != :gt

      assert {:ok, _} = Quota.charge(inst, "acme", @usage_day, 5)
      assert {200, %{"quota" => quota}} = usage(inst, "acme")
      assert quota["hooks"] == %{"limit" => 3, "used" => 3, "remaining" => 0}
      assert quota["state"] == "exceeded"
    end

    test "a capped dimension at warn_percent reads warning, until one is at its cap",
         %{inst: inst} do
      for _ <- 1..7, do: assert({:ok, _} = Quota.charge(inst, "monthly", @usage_month, 1))
      assert {200, %{"quota" => %{"state" => "ok"}}} = usage(inst, "monthly")

      # 8 of 10 is the default 80 %.
      assert {:ok, _} = Quota.charge(inst, "monthly", @usage_month, 1)
      assert {200, %{"quota" => %{"state" => "warning"}}} = usage(inst, "monthly")

      # The bytes reach 80 % of their cap while the hooks are at 1 of 3.
      assert {:ok, _} = Quota.charge(inst, "acme", @usage_day, 80)
      assert {200, %{"quota" => %{"state" => "warning"}}} = usage(inst, "acme")

      for _ <- 1..2, do: assert({:ok, _} = Quota.charge(inst, "monthly", @usage_month, 1))
      assert {200, %{"quota" => %{"state" => "exceeded"}}} = usage(inst, "monthly")
    end

    test "a month quota's window starts on the first, a manual one has none, an uncapped dimension is null",
         %{inst: inst} do
      assert {200, %{"quota" => month}} = usage(inst, "monthly")
      assert month["hooks"] == %{"limit" => 10, "used" => 0, "remaining" => 10}
      assert month["bytes"] == nil
      assert month["state"] == "ok"
      assert String.ends_with?(month["window_start"], "-01T00:00:00Z")
      assert String.ends_with?(month["resets_at"], "-01T00:00:00Z")

      assert {:ok, _} = Quota.charge(inst, "manual-co", @usage_manual, 50)
      assert {200, %{"quota" => manual}} = usage(inst, "manual-co")

      assert manual == %{
               "period" => "manual",
               "scope" => "node",
               "window_start" => nil,
               "resets_at" => nil,
               "hooks" => nil,
               "bytes" => %{"limit" => 50, "used" => 50, "remaining" => 0},
               "state" => "exceeded"
             }
    end

    test "a count above a lowered quota has nothing left and is exceeded", %{inst: inst} do
      for _ <- 1..2, do: assert({:ok, _} = Quota.charge(inst, "acme", @usage_day, 5))

      put =
        call(
          inst,
          :put,
          "/v1/tenants/acme/rate-limit",
          ~s({"rate":5,"burst":10,"quota":{"period":"day","hooks":1}})
        )

      assert put.status == 200
      assert {200, body} = usage(inst, "acme")
      assert body["limit"]["source"] == "override"
      assert body["quota"]["hooks"] == %{"limit" => 1, "used" => 2, "remaining" => 0}
      assert body["quota"]["bytes"] == nil
      assert body["quota"]["state"] == "exceeded"
    end

    test "it reads the tenant's queue share, its holds against its own share, and its suspension",
         %{inst: inst} do
      put =
        call(
          inst,
          :put,
          "/v1/tenants/holder/rate-limit",
          ~s({"rate":5,"burst":10,"max_queue":5,"hold":{"max_hooks":5}})
        )

      assert put.status == 200
      assert {:ok, _lease} = RateLimiter.acquire_queue(inst, "holder", 7)
      share = RateLimiter.hold_share(inst, "holder")
      for _ <- 1..2, do: assert(:ok = Hold.put(inst, held_envelope("holder"), :suspended, share))

      suspended = call(inst, :put, "/v1/tenants/holder/suspension", ~s({"mode":"reject"}))
      assert suspended.status == 200
      %{"since" => since} = JSON.decode!(suspended.resp_body)

      assert {200, body} = usage(inst, "holder")
      assert body["queue"] == %{"hooks" => 1, "bytes" => 7}

      assert %{"hooks" => 2, "bytes" => bytes, "max_hooks" => 5, "max_bytes" => 67_108_864} =
               body["held"]

      assert bytes == Hold.held(inst, "holder").bytes and bytes > 0
      assert body["suspension"] == %{"mode" => "reject", "reason" => nil, "since" => since}
      assert body["quota"] == nil
    end

    test "the read writes no audit row and calls no process", %{inst: inst} do
      assert {:ok, _} = Quota.charge(inst, "acme", @usage_day, 5)
      assert call(inst, :put, "/v1/tenants/acme/suspension", ~s({"mode":"reject"})).status == 200
      rows = audit_count(inst)
      assert {200, before} = usage(inst, "acme")

      processes = for name <- [:rate_limiter, :quota, :quarantine], do: Ankusa.via(inst, name)
      Enum.each(processes, &:sys.suspend/1)

      try do
        assert usage(inst, "acme") == {200, before}
      after
        Enum.each(processes, &:sys.resume/1)
      end

      assert audit_count(inst) == rows
    end

    test "a bad tenant is 400 invalid_tenant", %{inst: inst} do
      assert usage(inst, "bad.tenant") == {400, %{"error" => "invalid_tenant"}}
    end
  end

  # ── source-test helpers ────────────────────────────────────────────────────

  defp spec(overrides \\ %{}) do
    Map.merge(
      %{
        "verify" => %{"type" => "hmac", "secret" => "s3cr3t", "signature_header" => "X-Sig"},
        "on_verify_failure" => "reject",
        "sinks" => [%{"type" => "log"}]
      },
      overrides
    )
  end

  # An instance with `roles` over a writable source store. Dispatch fails every
  # attempt and backs off for an hour, so after one `Pipeline.tick/1` each row
  # sits pending for the rest of the test.
  defp start_backlog_instance(roles) do
    config =
      test_config(
        roles: roles,
        admin: %{enabled: true, port: 0},
        source_store: {Ankusa.SourceStore.Persistent, decoder: &decoder/2},
        dispatch: %{
          retry:
            {Ankusa.RetryPolicy.Exponential, base_ms: 3_600_000, max_attempts: 10, jitter: false},
          breaker_failures: 0
        }
      )

    put_config(config)
    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp create_source!(inst, name) do
    body = JSON.encode!(%{"name" => name, "sinks" => [%{"type" => "fail"}]})
    assert call(inst, :post, "/v1/tenants/acme/sources", body).status == 201
  end

  # Stands in for `AnkusaServer.Config.source_from_map!/2`: the store only cares
  # that the decoder returns source options or raises.
  defp decoder(_source_id, spec) do
    case Map.get(spec, "sinks") do
      [_ | _] = sinks ->
        [sinks: Enum.map(sinks, &sink/1), trust_url_tenant: spec["trust_url_tenant"] || false] ++
          retry_opts(spec)

      _ ->
        raise ArgumentError, "sinks must be a non-empty list"
    end
  end

  defp retry_opts(%{"retry" => %{} = retry}),
    do: [retry: for({key, value} <- retry, do: {String.to_atom(key), value})]

  defp retry_opts(_spec), do: []

  # The decoder is where a spec is validated (the server's `source_from_map!/2`
  # refuses a malformed filter before core builds the source).
  defp sink(%{"type" => "log", "filter" => filter}) do
    case Ankusa.Filter.parse(filter) do
      {:ok, _filter} -> {Ankusa.Sink.Log, [filter: filter]}
      {:error, reason} -> raise ArgumentError, "filter #{reason}"
    end
  end

  defp sink(%{"type" => "log"}), do: {Ankusa.Sink.Log, []}

  defp sink(%{"type" => "fail"}), do: {AlwaysFailSink, []}
  defp sink(%{"type" => "http"} = spec), do: {Ankusa.Sink.Http, [url: spec["url"] || "http://x"]}

  defp sink(%{"type" => "sqs"}),
    do:
      {Ankusa.Sink.SQS, queue_url: "https://sqs.us-east-1.amazonaws.com/1/q", region: "us-east-1"}

  defp sink(other), do: raise(ArgumentError, "unknown sink: #{inspect(other)}")

  # ── tenant-scoped reads and writes ─────────────────────────────────────────

  describe "tenant scoped admin routes" do
    alias Ankusa.Admin.Auth.Token

    @every_scope Ankusa.Principal.scopes()

    defp token(id, scopes), do: %{id: id, sha256: Token.hash(id), scopes: scopes}

    # `acme` and `globex` each hold every operation scope for their own tenant;
    # `operator` holds `tenant:*`; `nobody` holds a scope and no tenant.
    defp start_tenant_instance(sources, extra \\ []) do
      tokens = [
        token("operator", @every_scope ++ ["tenant:*"]),
        token("acme", @every_scope ++ ["tenant:acme"]),
        token("globex", @every_scope ++ ["tenant:globex"]),
        token("both", @every_scope ++ ["tenant:acme", "tenant:globex"]),
        token("nobody", ["dlq:read", "quarantine:write", "replays:write"])
      ]

      config =
        test_config(
          Keyword.merge(
            [
              roles: [:edge, :dispatch],
              admin: %{enabled: true, port: 0, auth: %{mode: :token, tokens: tokens}},
              source_store: {Ankusa.SourceStore.Static, sources: sources},
              rate_limits: %{
                default: %{rate: 5, burst: 10},
                tenants: %{"acme" => %{rate: 1, burst: 2}, "globex" => %{rate: 3, burst: 4}}
              },
              dispatch: %{
                retry:
                  {Ankusa.RetryPolicy.Exponential, base_ms: 0, max_attempts: 1, jitter: false},
                breaker_failures: 0
              }
            ],
            extra
          )
        )

      put_config(config)
      start_supervised!({Ankusa.Instance, config})
      config
    end

    defp tcall(inst, method, path, token, body \\ "") do
      Plug.Test.conn(method, path, body)
      |> Plug.Conn.put_req_header("authorization", "Bearer " <> token)
      |> then(&Router.call(&1, Router.init(instance: inst)))
    end

    defp json(conn), do: JSON.decode!(conn.resp_body)

    defp failing_sources do
      %{
        "acme.hooks" => [tenant_id: "acme", sinks: [{AlwaysFailSink, []}]],
        "globex.hooks" => [tenant_id: "globex", sinks: [{AlwaysFailSink, []}]]
      }
    end

    defp quarantining_sources do
      for tenant <- ["acme", "globex"], into: %{} do
        {"#{tenant}.strict",
         [
           tenant_id: tenant,
           verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: "whsec_x"},
           on_verify_failure: :quarantine
         ]}
      end
    end

    test "tenant scoped dlq" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance

      acme_old = ingest!(config, "acme.hooks", ~s({"n":1}))
      acme_new = ingest!(config, "acme.hooks", ~s({"n":2}))
      globex = ingest!(config, "globex.hooks", ~s({"n":3}))
      assert {:ok, _settled} = Pipeline.tick(inst)

      # A tenant-limited principal sees its own rows and nothing else, newest
      # first; `total` counts only its rows too.
      conn = tcall(inst, :get, "/v1/dlq", "acme")
      assert conn.status == 200
      assert %{"total" => 2, "entries" => [first, second]} = json(conn)
      assert {first["id"], second["id"]} == {acme_new.id, acme_old.id}
      assert first["tenant_id"] == "acme" and second["tenant_id"] == "acme"

      assert %{"total" => 2, "entries" => [only]} =
               json(tcall(inst, :get, "/v1/dlq?limit=1", "acme"))

      assert only["id"] == acme_new.id

      assert %{"total" => 1, "entries" => [entry]} = json(tcall(inst, :get, "/v1/dlq", "globex"))
      assert entry["id"] == globex.id

      # Naming its own tenant is fine; naming another is 403, never an empty 200.
      assert %{"total" => 2} = json(tcall(inst, :get, "/v1/dlq?tenant=acme", "acme"))
      conn = tcall(inst, :get, "/v1/dlq?tenant=globex", "acme")
      assert conn.status == 403
      assert %{"error" => "forbidden", "scope" => "tenant:globex"} = json(conn)

      # The filter cannot be dodged by smuggling a source of another tenant in.
      assert %{"total" => 0, "entries" => []} =
               json(tcall(inst, :get, "/v1/dlq?source_id=globex.hooks", "acme"))

      # An operator sees every tenant, and may narrow to one.
      assert %{"total" => 3} = json(tcall(inst, :get, "/v1/dlq", "operator"))

      assert %{"total" => 1, "entries" => [only]} =
               json(tcall(inst, :get, "/v1/dlq?tenant=globex", "operator"))

      assert only["id"] == globex.id

      # A principal holding two tenants sees both, or either.
      assert %{"total" => 3} = json(tcall(inst, :get, "/v1/dlq", "both"))
      assert %{"total" => 2} = json(tcall(inst, :get, "/v1/dlq?tenant=acme", "both"))

      # No tenant at all is 403 naming `tenant:*`; a malformed tenant is 403 to
      # a limited principal and 400 to one that may name anything.
      assert %{"scope" => "tenant:*"} = json(tcall(inst, :get, "/v1/dlq", "nobody"))
      assert tcall(inst, :get, "/v1/dlq?tenant=not%20valid", "acme").status == 403

      conn = tcall(inst, :get, "/v1/dlq?tenant=not%20valid", "operator")
      assert conn.status == 400
      assert %{"error" => "invalid_filter", "field" => "tenant"} = json(conn)
      assert tcall(inst, :get, "/v1/dlq?tenant[]=acme", "operator").status == 400
    end

    # ADR 0001 §6: a tenant-limited listing is one reverse range scan of that
    # tenant's by-tenant dead index; it never folds the global dead family and
    # reads a hook only for each row it returns (here one of acme's two).
    test "tenant scoped dlq reads one range" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance

      acme_old = ingest!(config, "acme.hooks", ~s({"n":1}))
      acme_new = ingest!(config, "acme.hooks", ~s({"n":2}))
      _globex = ingest!(config, "globex.hooks", ~s({"n":3}))
      assert {:ok, _settled} = Pipeline.tick(inst)

      {body, calls} =
        store_calls(fn -> json(tcall(inst, :get, "/v1/dlq?limit=1", "acme")) end)

      assert %{"total" => 2, "entries" => [only]} = body
      assert only["id"] == acme_new.id
      refute only["id"] == acme_old.id

      folds = for {:fold, family} <- calls, do: family
      hook_reads = for {fun, :hooks, keys} <- calls, fun in [:get, :multi_get], do: length(keys)

      assert folds == [:dead_by_tenant]
      assert hook_reads == [1]
    end

    test "tenant scoped dlq cursor page walks one tenant newest first" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance

      # the tenants' burst limits: acme 2, globex 4
      acme = for n <- 1..2, do: ingest!(config, "acme.hooks", ~s({"n":#{n}}))
      globex = for n <- 1..4, do: ingest!(config, "globex.hooks", ~s({"n":#{n}}))
      assert {:ok, _settled} = Pipeline.tick(inst)

      ids = fn envs -> envs |> Enum.reverse() |> Enum.map(& &1.id) end

      # `total` is the tenant's own counter on every page of the walk.
      assert %{"total" => 4, "entries" => first, "next_cursor" => cursor} =
               json(tcall(inst, :get, "/v1/dlq?limit=3", "globex"))

      assert %{"total" => 4, "entries" => [last], "next_cursor" => nil} =
               json(tcall(inst, :get, "/v1/dlq?limit=3&cursor=#{cursor}", "globex"))

      assert Enum.map(first ++ [last], & &1["id"]) == ids.(globex)

      # A source filter reads each candidate's hook source: no total mid-walk.
      path = "/v1/dlq?limit=3&source_id=globex.hooks"

      assert %{"total" => nil, "entries" => [_, _, _], "next_cursor" => next} =
               json(tcall(inst, :get, path, "globex"))

      assert %{"total" => nil, "entries" => [_], "next_cursor" => nil} =
               json(tcall(inst, :get, path <> "&cursor=#{next}", "globex"))

      # Two tenants merge by key: the page is the newest rows of both.
      assert %{"total" => 6, "entries" => first, "next_cursor" => next} =
               json(tcall(inst, :get, "/v1/dlq?limit=4", "both"))

      assert %{"total" => 6, "entries" => rest, "next_cursor" => nil} =
               json(tcall(inst, :get, "/v1/dlq?limit=4&cursor=#{next}", "both"))

      assert Enum.map(first ++ rest, & &1["id"]) == ids.(acme ++ globex)
    end

    # `merge_scans/1` cuts the merged page at the highest unfinished scan's
    # frontier when several tenant indexes are scanned at once: hits below it
    # are dropped from the page and re-found on the next one. Here acme's scan
    # runs out on every page (4 000 rows: under its half of the split budget)
    # while globex's stops at its share (30 000 rows), so globex's frontier
    # drops acme's hits again and again until the cursor passes them — and
    # later pages must find each wanted row exactly once.
    test "a two-tenant filtered walk where one scan runs out and the other stops at its budget" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance
      at = System.system_time(:millisecond) - 60_000

      # acme: odd seqs 1..7 999 (4 000 rows); globex: even seqs 2..60 000
      # (30 000 rows). Every row's owner is "other" except three per tenant
      # ("wanted"), so the sparse `source_id` predicate walks each scan to its
      # budget instead of stopping at `limit + 1`, and a matched row needs the
      # deferred owner read.
      wanted = %{"acme" => [7_999, 3_997, 1], "globex" => [60_000, 40_000, 2]}

      for {tenant, seqs} <- [
            {"acme", Enum.take_every(1..7_999, 2)},
            {"globex", Enum.take_every(2..60_000, 2)}
          ],
          chunk <- Enum.chunk_every(seqs, 5_000) do
        ops =
          Enum.flat_map(chunk, fn seq ->
            source_id = if(seq in wanted[tenant], do: "wanted", else: "other")

            # A listed entry needs its row and hook; the `source_id` predicate
            # keeps only the wanted rows on a page, so only they get them.
            dead_index_ops(
              inst,
              seq,
              0,
              at + seq,
              source_id,
              "#{tenant}-#{seq}",
              tenant
            ) ++
              if source_id == "wanted" do
                [
                  {:put, :deliveries, Keys.delivery(seq, 0),
                   Deliveries.encode_row(%{
                     module: Ankusa.Sink.Log,
                     state: :dead,
                     at: at + seq,
                     error: "sink returned an error",
                     attempts: 3,
                     size: 2,
                     source_id: source_id,
                     id: "#{tenant}-#{seq}"
                   })},
                  {:put, :hooks, Keys.hook(seq),
                   Ankusa.Envelope.to_binary(%Ankusa.Envelope{
                     id: "#{tenant}-#{seq}",
                     source_id: source_id,
                     received_at: at + seq,
                     method: "POST",
                     path: "/hooks/#{source_id}",
                     headers: [{"content-type", "application/json"}],
                     content_type: "application/json",
                     body: "{}",
                     size: 2,
                     seq: seq
                   })}
                ]
              else
                []
              end
          end)

        :ok = Store.write(inst, ops)
      end

      walk = fn walk, cursor, acc ->
        {:ok, %{entries: entries, next_cursor: next}} =
          Ankusa.Queue.dead(inst,
            tenants: ["acme", "globex"],
            source_id: "wanted",
            limit: 10,
            cursor: cursor
          )

        acc = acc ++ Enum.map(entries, & &1.envelope.id)

        if next, do: walk.(walk, next, acc), else: acc
      end

      # Every wanted row, exactly once, in the merged order: acme's rows sit
      # below globex's frontier until the cursor passes them, and the pages
      # where they are dropped (and some empty pages) must not lose or repeat
      # anything.
      assert walk.(walk, nil, []) == [
               "globex-60000",
               "globex-40000",
               "acme-7999",
               "acme-3997",
               "globex-2",
               "acme-1"
             ]
    end

    # The bound of the split budget, pinned: a tenant-scoped page through the
    # router (`authorize_tenants` hands a multi-tenant principal's list to
    # `dlq_index/2`) with both deferred predicates set — every candidate
    # survives the `source_id` read (a global dead key) and none the
    # `error_class` one (a delivery row) — reads 5 000 of each per tenant
    # index: the call's 10 000 budget, not one budget per index. A revert of
    # the split reads 10 000 of each per index and fails both asserts.
    test "an HTTP two-tenant page with both deferred filters reads within the call's split budget" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance
      at = System.system_time(:millisecond) - 60_000
      rows = 10_000

      for {tenant, seqs} <- [{"acme", 1..rows}, {"globex", (rows + 1)..(2 * rows)}],
          chunk <- Enum.chunk_every(seqs, 5_000) do
        ops =
          Enum.flat_map(chunk, fn seq ->
            dead_index_ops(inst, seq, 0, at + seq, "common.hooks", "#{tenant}-#{seq}", tenant) ++
              [
                {:put, :deliveries, Keys.delivery(seq, 0),
                 Deliveries.encode_row(%{
                   module: Ankusa.Sink.Log,
                   state: :dead,
                   at: at + seq,
                   error: "sink returned an error",
                   attempts: 3,
                   size: 2,
                   source_id: "common.hooks",
                   error_class: :transient,
                   id: "#{tenant}-#{seq}"
                 })}
              ]
          end)

        :ok = Store.write(inst, ops)
      end

      {conn, calls} =
        store_calls(fn ->
          tcall(
            inst,
            :get,
            "/v1/dlq?limit=10&source_id=common.hooks&error_class=throttled",
            "both"
          )
        end)

      assert conn.status == 200
      assert %{"total" => nil, "entries" => [], "next_cursor" => cursor} = json(conn)
      assert is_binary(cursor)

      index_keys = for {:multi_get, :index, keys} <- calls, do: length(keys)
      row_keys = for {:multi_get, :deliveries, keys} <- calls, do: length(keys)

      assert for({:fold, family} <- calls, do: family) == [:dead_by_tenant, :dead_by_tenant]
      assert Enum.sum(index_keys) == 10_000
      assert Enum.sum(row_keys) == 10_000
    end

    test "a listing for more than eight tenants scans the global family with the tenants as a predicate" do
      tenants = for i <- 1..10, do: "t#{i}"

      sources =
        Map.new(tenants, &{"#{&1}.hooks", [tenant_id: &1, sinks: [{AlwaysFailSink, []}]]})

      config = start_tenant_instance(sources)
      inst = config.instance
      envs = for t <- tenants, do: ingest!(config, "#{t}.hooks", "{}")
      assert {:ok, _settled} = Pipeline.tick(inst)

      {first, calls} =
        store_calls(fn -> Ankusa.Queue.dead(inst, tenants: tenants, limit: 4) end)

      assert {:ok, %{total: 10, entries: entries, next_cursor: cursor}} = first
      assert length(entries) == 4 and is_binary(cursor)
      assert for({:fold, family} <- calls, do: family) == [:dead]

      walk = fn walk, cursor, acc ->
        assert {:ok, %{entries: page, next_cursor: next}} =
                 Ankusa.Queue.dead(inst, tenants: tenants, limit: 4, cursor: cursor)

        if next, do: walk.(walk, next, acc ++ page), else: acc ++ page
      end

      all = walk.(walk, cursor, entries)
      assert Enum.map(all, & &1.envelope.id) == envs |> Enum.reverse() |> Enum.map(& &1.id)

      # Fewer tenants than the hosts of the rows: the others' rows are not listed.
      assert {:ok, %{total: 2, entries: two, next_cursor: nil}} =
               Ankusa.Queue.dead(inst, tenants: ["t1", "t2"], limit: 10)

      assert length(two) == 2
    end

    test "tenant scoped quarantine purge" do
      config = start_tenant_instance(quarantining_sources())
      inst = config.instance

      for source <- ["acme.strict", "acme.strict", "globex.strict"] do
        assert {:quarantined, _reason} =
                 Ankusa.Edge.Ingest.ingest(inst, request(source, ~s({"id":"q"})))
      end

      assert %{"entries" => entries} = json(tcall(inst, :get, "/v1/quarantine", "acme"))
      assert length(entries) == 2
      assert Enum.all?(entries, &(&1["tenant_id"] == "acme"))

      assert %{"entries" => [globex_entry]} = json(tcall(inst, :get, "/v1/quarantine", "globex"))
      assert globex_entry["source_id"] == "globex.strict"

      assert %{"entries" => all} = json(tcall(inst, :get, "/v1/quarantine", "operator"))
      assert length(all) == 3

      conn = tcall(inst, :get, "/v1/quarantine?tenant=globex", "acme")
      assert conn.status == 403
      assert %{"scope" => "tenant:globex"} = json(conn)

      # Naming another tenant is refused before anything is deleted, and a
      # source filter cannot reach across tenants.
      conn = tcall(inst, :delete, "/v1/quarantine?tenant=globex", "acme")
      assert conn.status == 403
      assert %{"scope" => "tenant:globex"} = json(conn)

      assert %{"deleted" => 0, "bytes" => 0} =
               json(tcall(inst, :delete, "/v1/quarantine?source_id=acme.strict", "globex"))

      assert %{"entries" => all} = json(tcall(inst, :get, "/v1/quarantine", "operator"))
      assert length(all) == 3

      # An unfiltered purge by a tenant-limited principal deletes only its own.
      assert %{"deleted" => 2, "bytes" => bytes} =
               json(tcall(inst, :delete, "/v1/quarantine", "acme"))

      assert bytes > 0

      assert %{"entries" => [left]} = json(tcall(inst, :get, "/v1/quarantine", "operator"))
      assert left["tenant_id"] == "globex"

      assert %{"scope" => "tenant:*"} = json(tcall(inst, :delete, "/v1/quarantine", "nobody"))

      # An operator's unfiltered purge takes everything; `tenant` narrows it.
      assert %{"deleted" => 0} =
               json(tcall(inst, :delete, "/v1/quarantine?tenant=acme", "operator"))

      assert %{"deleted" => 1} = json(tcall(inst, :delete, "/v1/quarantine", "operator"))
    end

    test "tenant scoped holds: list and purge only the caller's tenants, oldest purged first" do
      config = start_tenant_instance(quarantining_sources())
      inst = config.instance
      share = %{max_hooks: 10, max_bytes: 1_000_000}
      at = System.system_time(:millisecond) - 10_000

      [old, new, globex] =
        for {tenant, i} <- [{"acme", 0}, {"acme", 1}, {"globex", 2}] do
          body = ~s({"n":#{i}})

          env = %Ankusa.Envelope{
            id: Ankusa.UUIDv7.generate(),
            source_id: "#{tenant}.strict",
            tenant_id: tenant,
            received_at: at + i,
            method: "POST",
            path: "/webhooks/#{tenant}.strict",
            headers: [],
            body: body,
            size: byte_size(body)
          }

          assert :ok = Ankusa.Edge.Hold.put(inst, env, :quota_exceeded, share)
          env
        end

      # The verification class is what an unqualified list shows.
      assert %{"entries" => []} = json(tcall(inst, :get, "/v1/quarantine", "operator"))

      assert %{"entries" => [first, second]} =
               json(tcall(inst, :get, "/v1/quarantine?class=policy", "acme"))

      assert [first["id"], second["id"]] == [new.id, old.id]

      assert %{"class" => "policy", "reason" => "quota_exceeded", "tenant_id" => "acme"} =
               first

      assert %{"entries" => [%{"id" => globex_id}]} =
               json(tcall(inst, :get, "/v1/quarantine?class=policy", "globex"))

      assert globex_id == globex.id

      assert %{"entries" => all} =
               json(tcall(inst, :get, "/v1/quarantine?class=policy", "operator"))

      assert Enum.map(all, & &1["id"]) == [new.id, old.id, globex.id]

      assert %{"entries" => []} =
               json(tcall(inst, :get, "/v1/quarantine?class=policy&reason=suspended", "operator"))

      for method <- [:get, :delete] do
        conn = tcall(inst, method, "/v1/quarantine?class=policy&tenant=globex", "acme")
        assert conn.status == 403
        assert %{"scope" => "tenant:globex"} = json(conn)
      end

      # An unfiltered purge by a tenant-limited principal takes only its own,
      # oldest first, in one audited batch naming the class.
      assert %{"deleted" => 1, "bytes" => bytes, "more" => false} =
               json(tcall(inst, :delete, "/v1/quarantine?class=policy&limit=1", "acme"))

      assert %{"entries" => [%{"id" => left_id}]} =
               json(tcall(inst, :get, "/v1/quarantine?class=policy", "acme"))

      assert left_id == new.id
      assert %{hooks: 1, bytes: acme_bytes} = Ankusa.Edge.Hold.held(inst, "acme")
      assert acme_bytes > 0 and bytes > 0

      assert {:ok, %{entries: [row]}} = Ankusa.Audit.list(inst, action: "quarantine.purge")

      assert %{"class" => "policy", "deleted" => 1, "filter" => %{"tenants" => ["acme"]}} =
               row.detail

      # A verification purge does not touch holds.
      assert %{"deleted" => 0} = json(tcall(inst, :delete, "/v1/quarantine", "operator"))

      assert %{"deleted" => 2} =
               json(tcall(inst, :delete, "/v1/quarantine?class=policy", "operator"))

      assert {:ok, %{held_hooks: 0, held_bytes: 0, held_tenants: 0}} =
               Ankusa.Edge.Quarantine.held(inst)
    end

    test "DELETE /v1/dlq evicts archived rows of the caller's tenants, is 401/403 without scope, and is audited" do
      config =
        start_tenant_instance(failing_sources(),
          roles: [:edge, :dispatch, :storage],
          storage: %{interval_ms: 0}
        )

      inst = config.instance
      acme = ingest!(config, "acme.hooks", ~s({"n":1}))
      _globex = ingest!(config, "globex.hooks", ~s({"n":2}))
      assert {:ok, _settled} = Pipeline.tick(inst)
      assert %{"total" => 2} = json(tcall(inst, :get, "/v1/dlq", "operator"))

      # Not archived yet: nothing is deleted, and the response says so.
      assert %{"deleted" => 0, "unarchived" => 2} =
               json(tcall(inst, :delete, "/v1/dlq", "operator"))

      assert %{"total" => 2} = json(tcall(inst, :get, "/v1/dlq", "operator"))
      assert {:ok, _segments} = Ankusa.Storage.Compactor.tick(inst)

      # No credential is 401; a principal without `dlq:write` is 403 (`nobody` holds
      # no tenant either), and so is naming a tenant the caller does not hold.
      assert Plug.Test.conn(:delete, "/v1/dlq")
             |> then(&Router.call(&1, Router.init(instance: inst)))
             |> Map.fetch!(:status) == 401

      conn = tcall(inst, :delete, "/v1/dlq", "nobody")
      assert conn.status == 403
      assert %{"error" => "forbidden"} = json(conn)
      assert tcall(inst, :delete, "/v1/dlq?tenant=globex", "acme").status == 403
      assert %{"total" => 2} = json(tcall(inst, :get, "/v1/dlq", "operator"))

      for query <- ["until=-1", "since=10&until=5", "limit=x"] do
        assert tcall(inst, :delete, "/v1/dlq?" <> query, "operator").status == 400
      end

      # A tenant-limited caller deletes its own rows only.
      assert %{"deleted" => 1, "unarchived" => 0, "bytes" => bytes} =
               json(tcall(inst, :delete, "/v1/dlq", "acme"))

      assert bytes > 0
      assert %{"total" => 1, "entries" => [left]} = json(tcall(inst, :get, "/v1/dlq", "operator"))
      refute left["id"] == acme.id

      # The change is audited, in the tenant's trail, with the caller as the actor.
      assert %{"entries" => [row]} =
               json(tcall(inst, :get, "/v1/audit?action=dlq.purge", "operator"))

      assert %{"action" => "dlq.purge", "actor" => "acme", "tenant" => "acme"} = row
      assert %{"count" => 1, "reason" => "purge"} = row["detail"]

      assert %{"entries" => []} =
               json(tcall(inst, :get, "/v1/audit?action=dlq.purge", "globex"))
    end

    test "a change is 503 audit_backlog with Retry-After while the trail is over its ceiling, and nothing is dropped" do
      # A lifecycle sink that never confirms keeps the outbox cursor at 0, so no row
      # may be pruned to make room.
      config =
        start_tenant_instance(failing_sources(),
          audit: %{max_rows: 1, outbox_max_backlog: 100},
          lifecycle: %{sinks: [{AlwaysFailSink, []}]}
        )

      inst = config.instance
      wait_for_cursor(inst)

      # Two changes fill the trail (a PUT of the limit in force writes no row).
      body = ~s({"rate":2.5,"burst":4})
      assert tcall(inst, :put, "/v1/tenants/acme/rate-limit", "operator", body).status == 200

      assert tcall(
               inst,
               :put,
               "/v1/tenants/acme/rate-limit",
               "operator",
               ~s({"rate":2.5,"burst":5})
             ).status ==
               200

      assert %{"entries" => before} = json(tcall(inst, :get, "/v1/audit", "operator"))

      conn = tcall(inst, :put, "/v1/tenants/acme/rate-limit", "operator", body)
      assert conn.status == 503
      assert Plug.Conn.get_resp_header(conn, "retry-after") == ["60"]
      assert json(conn) == %{"error" => "audit_backlog"}

      # Every mutating method is refused, reads are not, and no row went.
      assert tcall(inst, :delete, "/v1/dlq", "operator").status == 503
      assert tcall(inst, :delete, "/v1/tenants/acme/rate-limit", "operator").status == 503
      assert tcall(inst, :get, "/v1/dlq", "operator").status == 200
      assert %{"entries" => ^before} = json(tcall(inst, :get, "/v1/audit", "operator"))

      # An unauthorized caller learns nothing about it: 403, not 503.
      assert tcall(inst, :put, "/v1/tenants/acme/rate-limit", "nobody", body).status == 403
    end

    @tag :capture_log
    test "runtime level: PUT /v1/log-level changes the VM's level at once, audited, and is 401/403 without config:write + tenant:*" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance

      original = Logger.level()
      on_exit(fn -> Logger.configure(level: original) end)
      Logger.configure(level: :info)
      refute :logger.allow(:debug, __MODULE__)

      put = fn token, body -> tcall(inst, :put, "/v1/log-level", token, body) end
      audited = fn -> json(tcall(inst, :get, "/v1/audit?action=log_level.put", "operator")) end

      # No credential is 401; without `config:write` (`nobody`), or for a caller
      # limited to one tenant (`acme` holds every scope), it is 403: the level is
      # the node's, for every tenant.
      assert Plug.Test.conn(:put, "/v1/log-level", ~s({"level":"debug"}))
             |> then(&Router.call(&1, Router.init(instance: inst)))
             |> Map.fetch!(:status) == 401

      assert put.("nobody", ~s({"level":"debug"})).status == 403
      assert put.("acme", ~s({"level":"debug"})).status == 403
      assert Logger.level() == :info

      # A body that is not `{"level": <level>}` is refused, and nothing is recorded.
      for body <- [
            "",
            "[]",
            ~s({"level":"loud"}),
            ~s({"level":7}),
            ~s({"lvl":"debug"}),
            ~s({"level":"debug","extra":1}),
            ~s({"level":"#{String.duplicate("x", 2_048)}"})
          ] do
        conn = put.("operator", body)
        assert conn.status == 400
        assert %{"error" => "invalid_log_level"} = json(conn)
      end

      assert Logger.level() == :info
      assert %{"entries" => []} = audited.()

      # The change is made at once, with no restart, and answers the old level.
      conn = put.("operator", ~s({"level":"debug"}))
      assert conn.status == 200
      assert json(conn) == %{"level" => "debug", "previous" => "info"}
      assert Logger.level() == :debug
      assert :logger.allow(:debug, __MODULE__)

      assert json(put.("operator", ~s({"level":"error"}))) ==
               %{"level" => "error", "previous" => "debug"}

      assert Logger.level() == :error

      # Both changes are in the trail, newest first, with the caller as the actor.
      assert %{"entries" => [newest, oldest]} = audited.()
      assert %{"action" => "log_level.put", "actor" => "operator", "tenant" => nil} = newest
      assert %{"level" => "error", "previous" => "debug"} = newest["detail"]
      assert %{"level" => "debug", "previous" => "info"} = oldest["detail"]

      # A change the trail cannot record is not made.
      :ok = Supervisor.terminate_child(Ankusa.via(inst, :instance), {Ankusa.Store, inst})

      conn = put.("operator", ~s({"level":"info"}))
      assert conn.status == 503
      assert json(conn) == %{"error" => "store_unavailable"}
      assert Logger.level() == :error
    end

    defp wait_for_cursor(inst, left \\ 200) do
      case Ankusa.Store.get(inst, :default, Ankusa.Store.Keys.lifecycle_cursor()) do
        {:ok, _cursor} ->
          :ok

        _ when left > 0 ->
          Process.sleep(10)
          wait_for_cursor(inst, left - 1)

        _ ->
          flunk("the lifecycle publisher never wrote its cursor")
      end
    end

    test "tenant scoped replay" do
      {:ok, agent} = Agent.start_link(fn -> false end)
      sink = {GatedSink, agent: agent, pid: self()}

      config =
        start_tenant_instance(%{
          "acme.hooks" => [tenant_id: "acme", sinks: [sink]],
          "globex.hooks" => [tenant_id: "globex", sinks: [sink]]
        })

      inst = config.instance
      wait_loaded(inst)

      acme = ingest!(config, "acme.hooks", ~s({"n":1}))
      globex = ingest!(config, "globex.hooks", ~s({"n":2}))
      assert {:ok, _settled} = Pipeline.tick(inst)
      Agent.update(agent, fn _ -> true end)

      # Naming another tenant is 403, and nothing is started.
      conn = tcall(inst, :post, "/v1/replays", "acme", ~s({"kind":"dlq","tenant":"globex"}))
      assert conn.status == 403
      assert %{"scope" => "tenant:globex"} = json(conn)
      assert %{"replays" => []} = json(tcall(inst, :get, "/v1/replays", "operator"))

      assert %{"scope" => "tenant:*"} =
               json(tcall(inst, :post, "/v1/replays", "nobody", ~s({"kind":"dlq"})))

      # The job a tenant-limited principal starts is limited to its tenant,
      # whatever the body says: the other tenant's dead row is left alone.
      conn = tcall(inst, :post, "/v1/replays", "acme", ~s({"kind":"dlq"}))
      assert conn.status == 202
      job = json(conn)
      assert job["filter"] == %{"tenants" => ["acme"]}

      acme_id = acme.id
      assert_receive {:delivered, ^acme_id, _body}, 5_000
      globex_id = globex.id
      refute_receive {:delivered, ^globex_id, _body}, 300

      poll_job(inst, job["id"], &(&1.state == :done), System.monotonic_time(:millisecond) + 5_000)

      assert %{"total" => 1, "entries" => [left]} = json(tcall(inst, :get, "/v1/dlq", "operator"))
      assert left["id"] == globex.id

      # Jobs are visible to the tenants they are scoped to, and to an operator.
      assert %{"replays" => [%{"id" => id}]} = json(tcall(inst, :get, "/v1/replays", "acme"))
      assert id == job["id"]
      assert %{"replays" => [_]} = json(tcall(inst, :get, "/v1/replays", "operator"))
      assert tcall(inst, :get, "/v1/replays/#{job["id"]}", "acme").status == 200

      assert %{"replays" => []} = json(tcall(inst, :get, "/v1/replays", "globex"))
      assert %{"replays" => []} = json(tcall(inst, :get, "/v1/replays?tenant=globex", "operator"))
      assert tcall(inst, :get, "/v1/replays/#{job["id"]}", "globex").status == 404

      conn = tcall(inst, :patch, "/v1/replays/#{job["id"]}", "globex", ~s({"state":"cancelled"}))
      assert conn.status == 404
      assert %{"error" => "replay_not_found"} = json(conn)

      assert tcall(inst, :get, "/v1/replays?tenant=globex", "acme").status == 403

      # An operator's unscoped job is invisible to every tenant-limited principal.
      conn = tcall(inst, :post, "/v1/replays", "operator", ~s({"kind":"dlq","rate":10}))
      assert conn.status == 202
      unscoped = json(conn)
      assert unscoped["filter"] == %{}

      assert_receive {:delivered, ^globex_id, _body}, 5_000

      assert tcall(inst, :get, "/v1/replays/#{unscoped["id"]}", "acme").status == 404
      assert %{"replays" => [%{"id" => ^id}]} = json(tcall(inst, :get, "/v1/replays", "acme"))
    end

    test "tenant scoped rate-limit listing" do
      config = start_tenant_instance(failing_sources())
      inst = config.instance

      assert %{"default" => %{"rate" => 5}, "tenants" => [%{"tenant" => "acme"}]} =
               json(tcall(inst, :get, "/v1/rate-limits", "acme"))

      assert %{"tenants" => [%{"tenant" => "globex"}]} =
               json(tcall(inst, :get, "/v1/rate-limits", "globex"))

      assert %{"tenants" => both} = json(tcall(inst, :get, "/v1/rate-limits", "operator"))
      assert Enum.sort(for %{"tenant" => tenant} <- both, do: tenant) == ["acme", "globex"]

      assert %{"tenants" => [%{"tenant" => "globex"}]} =
               json(tcall(inst, :get, "/v1/rate-limits?tenant=globex", "operator"))

      assert tcall(inst, :get, "/v1/rate-limits?tenant=globex", "acme").status == 403

      # A tenant-limited page holds its own tenants only, and pages them.
      assert %{"tenants" => [%{"tenant" => "acme"}], "next_cursor" => "acme"} =
               json(tcall(inst, :get, "/v1/rate-limits?limit=1", "both"))

      assert %{"tenants" => [%{"tenant" => "globex"}], "next_cursor" => nil} =
               json(tcall(inst, :get, "/v1/rate-limits?limit=1&cursor=acme", "both"))

      # The bulk write needs tenant:*, whatever tenants its body names.
      body = ~s({"tenants":{"acme":{"rate":9,"burst":9}}})
      conn = tcall(inst, :put, "/v1/rate-limits", "acme", body)
      assert conn.status == 403
      assert %{"scope" => "tenant:*"} = json(conn)
      assert tcall(inst, :put, "/v1/rate-limits", "operator", body).status == 200

      assert [%{"action" => "rate_limit.bulk", "actor" => "operator"} | _] =
               json(tcall(inst, :get, "/v1/audit", "operator"))["entries"]
    end

    test "a fleet write of a tenant this node cannot read whole is 401 without a credential, 403 out of scope, else 409 policy_unreadable, and never audited" do
      alias Ankusa.Test.PolicyStore

      agent = start_supervised!(%{id: PolicyStore, start: {PolicyStore, :start, [[]]}})

      config =
        start_tenant_instance(failing_sources(),
          rate_limits: %{default: %{rate: 5, burst: 10}, overrides: :fleet},
          fleet: %{store: {PolicyStore, agent: agent}}
        )

      inst = config.instance

      # acme as a later release wrote it: a limit and a suspension this node
      # reads, beside a key it does not know.
      record = %{
        "limit" => %{"rate" => 9, "burst" => 9},
        "suspension" => %{"mode" => "reject", "since" => 1},
        "plan" => "gold"
      }

      PolicyStore.write(agent, [{"acme", JSON.encode!(record)}])
      Ankusa.Edge.PolicySync.sync(inst)
      stored = PolicyStore.records(agent)

      limit = ~s({"rate":2,"burst":2})

      writes = [
        {:put, "/v1/tenants/acme/rate-limit", limit},
        {:delete, "/v1/tenants/acme/rate-limit", ""},
        {:put, "/v1/tenants/acme/suspension", ~s({"mode":"reject","reason":"x"})},
        {:delete, "/v1/tenants/acme/suspension", ""},
        {:put, "/v1/rate-limits", ~s({"tenants":{"acme":{"rate":2,"burst":2}}})}
      ]

      for {method, path, body} <- writes, do: assert(call(inst, method, path, body).status == 401)

      # Out of scope is 403, never a 409 that would say something of acme's record.
      assert tcall(inst, :put, "/v1/tenants/acme/rate-limit", "globex", limit).status == 403
      assert tcall(inst, :delete, "/v1/tenants/acme/rate-limit", "globex").status == 403

      for {method, path, body} <- Enum.drop(writes, 2),
          do: assert(tcall(inst, method, path, "acme", body).status == 403)

      for {method, path, body} <- writes do
        conn = tcall(inst, method, path, "operator", body)
        assert conn.status == 409

        assert %{"error" => "policy_unreadable", "tenants" => ["acme"], "message" => message} =
                 json(conn)

        assert message =~ "send the write to a node that can"
      end

      assert PolicyStore.records(agent) == stored
      assert %{"entries" => entries} = json(tcall(inst, :get, "/v1/audit", "operator"))

      assert Enum.filter(
               entries,
               &(&1["action"] in ~w(rate_limit.put rate_limit.delete rate_limit.bulk
                                    tenant.suspend tenant.resume))
             ) == []
    end
  end
end
