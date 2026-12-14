defmodule Ankusa.EdgeTest do
  use ExUnit.Case, async: false

  import Ankusa.TestHelpers
  alias Ankusa.Edge.{Batcher, Ingest}
  alias Ankusa.{Envelope, Store}
  alias Ankusa.Store.Keys

  @secret "whsec_" <> Base.encode64("supersecret-key")

  # A hook is only stored when something is obliged to handle it, so sources
  # without sinks of their own get a log sink: stored hooks stay pending (no
  # dispatch role runs here), which is what these tests look at.
  defp start_edge(sources, overrides \\ []) do
    sources =
      Map.new(sources, fn {id, opts} ->
        {id, Keyword.put_new(opts, :sinks, [{Ankusa.Sink.Log, []}])}
      end)

    config =
      test_config(
        [roles: [:edge], source_store: {Ankusa.SourceStore.Static, sources: sources}] ++
          overrides
      )

    start_supervised!({Ankusa.Instance, config})
    config
  end

  test "accepts and durably commits a hook, returning 201 with id after commit" do
    config = start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]})
    conn = route_through_edge(config, request("demo", ~s({"hello":"world"})))

    assert conn.status == 201
    assert %{"status" => "accepted", "id" => id} = JSON.decode!(conn.resp_body)
    # Exactly these two keys: the ingest surface carries no node-local state.
    assert Map.keys(JSON.decode!(conn.resp_body)) == ["id", "status"]
    # durably readable straight after the ack
    assert {:ok, [env]} = Ankusa.Queue.hooks(config.instance, 0, 10)
    assert env.id == id
    assert env.body == ~s({"hello":"world"})
  end

  test "unknown source returns 404 and stores nothing" do
    config = start_edge(%{})
    conn = route_through_edge(config, request("nope", "x"))
    assert conn.status == 404
    assert stored_ids(config.instance) == []
  end

  test "the same body posted twice is stored twice" do
    config = start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]})

    body = ~s({"id":"evt_123"})
    first = route_through_edge(config, request("demo", body))
    second = route_through_edge(config, request("demo", body))

    assert first.status == 201
    assert second.status == 201
    assert %{"status" => "accepted", "id" => id1} = JSON.decode!(first.resp_body)
    assert %{"status" => "accepted", "id" => id2} = JSON.decode!(second.resp_body)
    assert id1 != id2
    assert length(stored_ids(config.instance)) == 2
  end

  test "valid Standard Webhooks signature is accepted; a bad one is rejected (401)" do
    sources = %{
      "swh" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
        on_verify_failure: :reject
      ]
    }

    config = start_edge(sources)
    body = ~s({"event":"ok"})
    headers = standard_webhooks_headers("msg_1", body, @secret)

    good = route_through_edge(config, request("swh", body, headers))
    assert good.status == 201

    bad =
      route_through_edge(
        config,
        request("swh", body, [
          {"webhook-id", "msg_2"},
          {"webhook-timestamp", "#{System.system_time(:second)}"},
          {"webhook-signature", "v1,deadbeef"}
        ])
      )

    assert bad.status == 401
    assert %{"error" => "verification_failed"} = JSON.decode!(bad.resp_body)

    # only the verified hook was stored
    assert length(stored_ids(config.instance)) == 1
  end

  test "quarantine policy durably holds a failed hook and returns 202" do
    sources = %{
      "q" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
        on_verify_failure: :quarantine
      ]
    }

    config = start_edge(sources)
    conn = route_through_edge(config, request("q", "forged", [{"webhook-signature", "v1,nope"}]))

    assert conn.status == 202
    assert %{"status" => "quarantined"} = JSON.decode!(conn.resp_body)
    assert stored_ids(config.instance) == []
    assert {:ok, [entry]} = Ankusa.Edge.Quarantine.recent(config.instance, 10)
    assert entry.source_id == "q"
  end

  describe "stored-header policy" do
    @credentials [
      {"authorization", "Bearer sk_live_topsecret"},
      {"cookie", "sid=topsecret-session"},
      {"x-keep", "visible"}
    ]

    defp signed_source(extra \\ []) do
      %{
        "swh" =>
          [verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret}] ++
            extra
      }
    end

    defp raw_hook_row(inst, %Envelope{seq: seq}) do
      assert {:ok, row} = Store.get(inst, :hooks, Keys.hook(seq))
      row
    end

    test "drops stored headers: a signed POST with authorization and cookie verifies, and neither is stored" do
      config = start_edge(signed_source())
      body = ~s({"event":"ok"})
      headers = standard_webhooks_headers("msg_1", body, @secret) ++ @credentials

      conn = route_through_edge(config, request("swh", body, headers))
      assert conn.status == 201

      assert {:ok, [env]} = Ankusa.Queue.hooks(config.instance, 0, 10)
      names = Enum.map(env.headers, &elem(&1, 0))
      refute "authorization" in names
      refute "cookie" in names
      assert Envelope.header(env, "x-keep") == "visible"
      assert Envelope.header(env, "webhook-id") == "msg_1"
      assert env.verification.status == :ok

      # not in the store's bytes either, names or values
      row = raw_hook_row(config.instance, env)
      refute row =~ "topsecret"
      refute row =~ "authorization"
      refute row =~ "cookie"

      # and never in a message to a sink, whatever `forward_headers` says
      ctx = %{instance: config.instance, attempt: 1, forward_headers: :default}
      assert {:ok, json} = Ankusa.Sink.Message.encode(env, ctx, 1_000)
      refute json =~ "topsecret"
      refute json =~ "authorization"
      assert JSON.decode!(json)["headers"]["x-keep"] == "visible"
    end

    test "the header is matched in any case, and the ingest span reports how many were dropped" do
      config = start_edge(signed_source())
      body = ~s({"event":"ok"})

      headers =
        standard_webhooks_headers("msg_1", body, @secret) ++
          [{"Authorization", "Bearer topsecret"}, {"X-API-Key", "topsecret"}, {"x-keep", "1"}]

      ref = make_ref()
      me = self()

      :telemetry.attach(
        "dropped-#{inspect(ref)}",
        [:ankusa, :ingest, :stop],
        fn _event, _measurements, meta, _ -> send(me, {:ingest, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("dropped-#{inspect(ref)}") end)

      assert {:ok, env} = Ingest.ingest(config.instance, request("swh", body, headers))
      assert_receive {:ingest, %{outcome: :committed, dropped_headers: 2}}

      assert Enum.map(env.headers, &elem(&1, 0)) |> Enum.sort() ==
               ["webhook-id", "webhook-signature", "webhook-timestamp", "x-keep"]
    end

    test "a hook that stores nothing drops nothing" do
      config = start_edge(signed_source())
      body = ~s({"event":"ok"})

      ref = make_ref()
      me = self()

      :telemetry.attach(
        "none-#{inspect(ref)}",
        [:ankusa, :ingest, :stop],
        fn _event, _measurements, meta, _ -> send(me, {:ingest, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("none-#{inspect(ref)}") end)

      bad = [{"webhook-id", "m"}, {"webhook-timestamp", "1"}, {"webhook-signature", "v1,no"}]

      assert {:rejected, _} =
               Ingest.ingest(config.instance, request("swh", body, bad ++ @credentials))

      assert_receive {:ingest, %{outcome: :rejected, dropped_headers: 0}}
    end

    test "a source override hashes a header, and the instance policy can be replaced" do
      sources =
        signed_source(store_headers: %{hash: ["Authorization"]}) |> Map.put("plain", [])

      config = start_edge(sources, store_headers: %{drop: ["x-keep"]})
      body = ~s({"event":"ok"})
      signed = standard_webhooks_headers("msg_1", body, @secret)

      # `swh` inherits the instance's `drop: ["x-keep"]` and hashes authorization
      assert {:ok, env} =
               Ingest.ingest(config.instance, request("swh", body, signed ++ @credentials))

      digest =
        "sha256:" <>
          Base.encode16(:crypto.hash(:sha256, "Bearer sk_live_topsecret"), case: :lower)

      assert Envelope.header(env, "authorization") == digest
      assert Envelope.header(env, "cookie") == "sid=topsecret-session"
      assert Envelope.header(env, "x-keep") == nil

      assert {:ok, [stored]} = Ankusa.Queue.hooks(config.instance, 0, 10)
      assert Envelope.header(stored, "authorization") == digest
      refute raw_hook_row(config.instance, stored) =~ "sk_live_topsecret"

      # a source with no override runs the instance policy as configured
      assert {:ok, plain} = Ingest.ingest(config.instance, request("plain", "x", @credentials))
      assert Envelope.header(plain, "authorization") == "Bearer sk_live_topsecret"
      assert Envelope.header(plain, "x-keep") == nil
    end

    test "the dedupe key is read before the header is dropped" do
      source = [dedupe: %{header: "x-api-key"}, verifier: {Ankusa.Verifier.None, []}]
      config = start_edge(%{"d" => source})

      req = request("d", "{}", [{"x-api-key", "evt-1"}])
      assert {:ok, first} = Ingest.ingest(config.instance, req)
      assert first.dedupe_key == "evt-1"
      assert Envelope.header(first, "x-api-key") == nil
      assert {:duplicate, %Envelope{id: id}} = Ingest.ingest(config.instance, req)
      assert id == first.id
    end

    test "a quarantined hook is held without the dropped headers" do
      config = start_edge(quarantining(["q"]))

      assert {:quarantined, _} =
               Ingest.ingest(config.instance, request("q", "forged", @credentials))

      # the held entry's body is the stored envelope
      assert {:ok, [%{id: id, received_at: received_at}]} =
               Ankusa.Edge.Quarantine.recent(config.instance, 10)

      assert {:ok, held} =
               Store.get(config.instance, :quarantine, Keys.quarantine_body(received_at, id))

      assert held =~ "x-keep"
      refute held =~ "topsecret"
      refute held =~ "authorization"
    end
  end

  defp quarantining(ids) do
    Map.new(ids, fn id ->
      {id,
       [
         verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
         on_verify_failure: :quarantine
       ]}
    end)
  end

  defp forged(config, source_id, body \\ "forged"),
    do: route_through_edge(config, request(source_id, body, [{"webhook-signature", "v1,nope"}]))

  test "each source has its own quarantine bucket; over it is 429 with Retry-After" do
    config = start_edge(quarantining(["q1", "q2"]), quarantine: %{burst: 2, rate: 1})

    assert forged(config, "q1").status == 202
    assert forged(config, "q1").status == 202

    limited = forged(config, "q1")
    assert limited.status == 429
    assert JSON.decode!(limited.resp_body) == %{"error" => "quarantine_rate_limited"}
    assert [retry_after] = Plug.Conn.get_resp_header(limited, "retry-after")
    assert String.to_integer(retry_after) >= 1

    # q1's flood never spent q2's tokens.
    assert forged(config, "q2").status == 202
    assert {:ok, entries} = Ankusa.Edge.Quarantine.recent(config.instance, 10)
    assert Enum.frequencies_by(entries, & &1.source_id) == %{"q1" => 2, "q2" => 1}
  end

  test "a full pen refuses with 503 and evicts nothing; a purge makes room again" do
    # One entry (a 2 KB body plus its envelope) fits under 3 KB; two never do.
    body = String.duplicate("x", 2_000)
    config = start_edge(quarantining(["q"]), quarantine: %{max_bytes: 3_000})

    assert forged(config, "q", body).status == 202
    assert {:ok, [held]} = Ankusa.Edge.Quarantine.recent(config.instance, 10)

    full = forged(config, "q", body)
    assert full.status == 503
    assert JSON.decode!(full.resp_body) == %{"error" => "quarantine_full"}
    assert Plug.Conn.get_resp_header(full, "retry-after") == ["60"]
    assert {:ok, [^held]} = Ankusa.Edge.Quarantine.recent(config.instance, 10)
    # The refused hook gave back its entry with its bytes.
    held_size = held.size

    assert {:ok, %{entries: 1, bytes: ^held_size}} =
             Ankusa.Edge.Quarantine.held(config.instance)

    assert {:ok, %{deleted: 1, bytes: ^held_size, more: false}} =
             Ankusa.Edge.Quarantine.purge(config.instance, %{}, 10)

    assert {:ok, %{entries: 0, bytes: 0}} = Ankusa.Edge.Quarantine.held(config.instance)
    assert forged(config, "q", body).status == 202
  end

  test "a hook the pen has no room for spends no token" do
    body = String.duplicate("x", 2_000)

    config =
      start_edge(quarantining(["q"]),
        quarantine: %{burst: 2, rate: 0.001, max_bytes: 3_000}
      )

    assert forged(config, "q", body).status == 202
    assert forged(config, "q", body).status == 503
    assert {:ok, %{deleted: 1}} = Ankusa.Edge.Quarantine.purge(config.instance, %{}, 10)

    # The refused hook gave its token back: the bucket still holds the second.
    assert forged(config, "q", body).status == 202
  end

  test "concurrent charges on one source's bucket never pass its burst" do
    config = start_edge(quarantining(["q"]), quarantine: %{burst: 50, rate: 0.001})

    results =
      1..200
      |> Task.async_stream(fn _ -> Ankusa.Edge.Quarantine.hit(config.instance, "q", nil) end,
        max_concurrency: 200
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &(&1 == :ok)) == 50
    assert Enum.all?(results -- List.duplicate(:ok, 50), &match?({:rate_limited, _}, &1))
  end

  test "a pen with 1 000 writes waiting refuses the next with 503, and counts nothing for it" do
    config =
      start_edge(quarantining(["q"]), quarantine: %{burst: 100_000, rate: 100_000})

    inst = config.instance
    assert {:ok, %{bytes: 0, pending: 0, entries: 0}} = Ankusa.Edge.Quarantine.held(inst)

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    waiting =
      for i <- 1..1_000 do
        Task.async(fn ->
          Ingest.ingest(inst, request("q", "forged-#{i}", [{"webhook-signature", "v1,nope"}]))
        end)
      end

    counters = :"ankusa_quarantine_counters_#{inst}"
    eventually(fn -> :ets.lookup_element(counters, :pending, 2) == 1_000 end)
    bytes_waiting = :ets.lookup_element(counters, :bytes, 2)

    refused = forged(config, "q")
    assert refused.status == 503
    assert JSON.decode!(refused.resp_body) == %{"error" => "overload"}
    assert Plug.Conn.get_resp_header(refused, "retry-after") == ["1"]
    assert :ets.lookup_element(counters, :bytes, 2) == bytes_waiting
    assert :ets.lookup_element(counters, :entries, 2) == 1_000
    assert :ets.lookup_element(counters, :pending, 2) == 1_000

    :ok = :sys.resume(pen)
    assert Enum.all?(Task.await_many(waiting, 20_000), &match?({:quarantined, _}, &1))

    # Every waiting write landed, group-committed, and the count is exactly
    # their bytes.
    assert {:ok, %{bytes: bytes, entries: 1_000, pending: 0}} =
             Ankusa.Edge.Quarantine.held(inst)

    assert {:ok, entries} = Ankusa.Edge.Quarantine.recent(inst, 2_000)
    assert length(entries) == 1_000
    assert bytes == Enum.sum(Enum.map(entries, & &1.size))
  end

  test "the pen's byte count survives a restart" do
    body = String.duplicate("x", 2_000)
    config = start_edge(quarantining(["q"]), quarantine: %{max_bytes: 3_000})

    assert forged(config, "q", body).status == 202
    assert {:ok, %{entries: 1, bytes: bytes}} = Ankusa.Edge.Quarantine.held(config.instance)
    assert bytes > 0

    stop_supervised!({Ankusa.Instance, config.instance})
    start_supervised!({Ankusa.Instance, config})

    # The restarted pen counted the held entry back from the store.
    assert {:ok, %{entries: 1, bytes: ^bytes, pending: 0}} =
             Ankusa.Edge.Quarantine.held(config.instance)

    assert forged(config, "q", body).status == 503
  end

  # Held entries received one millisecond apart, oldest first, as the pen
  # lists them, with their summary keys.
  defp hold_entries(inst, n) do
    base = System.system_time(:millisecond)

    for i <- 1..n do
      env = %Envelope{
        id: Ankusa.UUIDv7.generate(),
        source_id: "q",
        tenant_id: "default",
        received_at: base + i,
        method: "POST",
        path: "/webhooks/q",
        headers: [],
        body: "held-#{i}",
        size: byte_size("held-#{i}")
      }

      assert :ok = Ankusa.Edge.Quarantine.put(inst, env, :bad_signature)
    end

    {:ok, entries} = Ankusa.Edge.Quarantine.recent(inst, n)

    entries
    |> Enum.reverse()
    |> Enum.map(&{Keys.quarantine_summary(&1.received_at, &1.id), &1})
  end

  test "held/1 and a purge that finds nothing never wait for the pen" do
    config = start_edge(quarantining(["q"]))
    inst = config.instance
    [{_key, entry}] = hold_entries(inst, 1)
    size = entry.size

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    # Both used to queue behind whatever the pen was doing; with it suspended
    # they would time out.
    assert {:ok, %{entries: 1, bytes: ^size, pending: 0}} = Ankusa.Edge.Quarantine.held(inst)

    assert {:ok, %{deleted: 0, bytes: 0, more: false}} =
             Ankusa.Edge.Quarantine.purge(inst, %{source_id: "nope"}, 10)

    :ok = :sys.resume(pen)
    assert {:ok, %{entries: []}} = Ankusa.Audit.list(inst, action: "quarantine.purge")
  end

  test "an entry released between a purge's scan and its commit is neither deleted nor given back twice" do
    config = start_edge(quarantining(["q"]))
    inst = config.instance
    [{first_key, first}, _second, _third, {_key, fourth}] = hold_entries(inst, 4)

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    # The purge scans in its own process, finds the three oldest, and waits for
    # the pen to commit them.
    purge = Task.async(fn -> Ankusa.Edge.Quarantine.purge(inst, %{}, 3) end)
    eventually(fn -> Process.info(pen, :message_queue_len) == {:message_queue_len, 1} end)

    # Meanwhile a release takes the oldest one out, as a replay does: it claims
    # it, commits its delete, and settles the claim, which gives the bytes back.
    first_hit = {first_key, first.size}
    assert {:ok, [^first_hit]} = Ankusa.Edge.Quarantine.claim(inst, :verification, [first_hit])
    :ok = Store.write(inst, Ankusa.Edge.Quarantine.delete_ops(first_key), sync: true)
    :ok = Ankusa.Edge.Quarantine.settle(inst, :verification, [first_key])

    :ok = :sys.resume(pen)
    assert {:ok, %{deleted: 2, more: false}} = Task.await(purge)

    fourth_size = fourth.size
    assert {:ok, %{entries: 1, bytes: ^fourth_size}} = Ankusa.Edge.Quarantine.held(inst)
    assert {:ok, [%{id: id}]} = Ankusa.Edge.Quarantine.recent(inst, 10)
    assert id == fourth.id

    assert {:ok, %{entries: [%{detail: %{"deleted" => 2}}]}} =
             Ankusa.Audit.list(inst, action: "quarantine.purge")
  end

  test "a delete whose caller died still gives its bytes and entries back" do
    config = start_edge(quarantining(["q"]))
    inst = config.instance
    [{first_key, first}, {second_key, second}, {_key, third}] = hold_entries(inst, 3)
    hits = [{first_key, first.size}, {second_key, second.size}]
    attrs = %{action: "quarantine.purge", resource: "quarantine", detail: %{}}

    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    # The caller's request is queued in the pen; the caller dies before the pen
    # gets to it, so nobody is left to give anything back but the pen.
    caller =
      spawn(fn ->
        Ankusa.Edge.Quarantine.delete(
          inst,
          :verification,
          hits,
          attrs,
          Ankusa.Audit.Context.system()
        )
      end)

    eventually(fn -> Process.info(pen, :message_queue_len) == {:message_queue_len, 1} end)
    Process.exit(caller, :kill)
    :ok = :sys.resume(pen)
    _ = :sys.get_state(pen)

    third_size = third.size
    assert {:ok, %{entries: 1, bytes: ^third_size}} = Ankusa.Edge.Quarantine.held(inst)
    assert {:ok, [%{id: id}]} = Ankusa.Edge.Quarantine.recent(inst, 10)
    assert id == third.id

    assert {:ok, %{entries: [%{detail: %{"deleted" => 2, "bytes" => bytes}}]}} =
             Ankusa.Audit.list(inst, action: "quarantine.purge")

    assert bytes == first.size + second.size
  end

  test "delete/5 without an audit row, with nothing left to delete, and of an unknown class" do
    config = start_edge(quarantining(["q"]))
    inst = config.instance
    [{key, first}, {_key, second}] = hold_entries(inst, 2)
    context = Ankusa.Audit.Context.system()
    hit = {key, first.size}
    second_size = second.size

    assert {:ok, [^hit]} = Ankusa.Edge.Quarantine.delete(inst, :verification, [hit], nil, context)
    assert {:ok, %{entries: 1, bytes: ^second_size}} = Ankusa.Edge.Quarantine.held(inst)

    # Already gone: nothing is deleted, and nothing is given back twice.
    assert {:ok, []} = Ankusa.Edge.Quarantine.delete(inst, :verification, [hit], nil, context)
    assert {:ok, %{entries: 1, bytes: ^second_size}} = Ankusa.Edge.Quarantine.held(inst)
    assert {:ok, %{entries: []}} = Ankusa.Audit.list(inst, action: "quarantine.purge")

    # Nothing to delete never waits for the pen.
    pen = Ankusa.whereis(inst, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)
    assert {:ok, []} = Ankusa.Edge.Quarantine.delete(inst, :verification, [], nil, context)
    :ok = :sys.resume(pen)

    # The pen has two classes, `:verification` and `:policy`; nothing else is one.
    class = String.to_atom("holds")

    assert_raise FunctionClauseError, fn ->
      Ankusa.Edge.Quarantine.delete(inst, class, [hit], nil, context)
    end
  end

  test "the retention sweep deletes through the pen, which settles the counts" do
    config = start_edge(quarantining(["q"]))
    inst = config.instance
    # Past the default 14 days of `quarantine.retention_days`.
    old_at = System.system_time(:millisecond) - 15 * 86_400_000

    for i <- 1..3 do
      assert :ok = Ankusa.Edge.Quarantine.put(inst, held_envelope(old_at + i), :bad_signature)
    end

    [{_key, kept}] = hold_entries(inst, 1)

    ref = make_ref()
    me = self()

    :telemetry.attach(
      "pruned-#{inspect(ref)}",
      [:ankusa, :quarantine, :pruned],
      fn _event, measurements, _meta, _ -> send(me, {:pruned, measurements}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach("pruned-#{inspect(ref)}") end)

    assert {:ok, %{deleted: 3, bytes: bytes, more: false}} = Ankusa.Edge.Quarantine.prune(inst)
    assert_receive {:pruned, %{count: 3, bytes: ^bytes}}

    kept_size = kept.size
    assert {:ok, %{entries: 1, bytes: ^kept_size}} = Ankusa.Edge.Quarantine.held(inst)

    assert {:ok, %{entries: [%{detail: detail}]}} =
             Ankusa.Audit.list(inst, action: "quarantine.retention")

    assert %{"deleted" => 3, "bytes" => ^bytes} = detail
    assert detail["oldest_received_at"] == old_at + 1
    assert detail["newest_received_at"] == old_at + 3

    # A second pass finds nothing, writes nothing and reports nothing.
    assert {:ok, %{deleted: 0, bytes: 0, more: false}} = Ankusa.Edge.Quarantine.prune(inst)
    refute_receive {:pruned, _}
  end

  describe "claims (ADR 0008 §2, §3)" do
    alias Ankusa.Audit.Context
    alias Ankusa.Edge.Quarantine

    defp hits(entries), do: Enum.map(entries, fn {key, entry} -> {key, entry.size} end)

    defp claims(inst) do
      {:ok, %{claims: claims}} = Quarantine.held(inst)
      claims
    end

    # A claimant in a process of its own, alive until killed.
    defp claimant(inst, hits) do
      parent = self()

      pid =
        spawn(fn ->
          send(parent, {:claimed, self(), Quarantine.claim(inst, :verification, hits)})
          Process.sleep(:infinity)
        end)

      on_exit(fn -> Process.exit(pid, :kill) end)
      assert_receive {:claimed, ^pid, {:ok, won}}
      {pid, won}
    end

    test "a claimed entry is neither purged nor deleted, and its claimant settles it once" do
      config = start_edge(quarantining(["q"]))
      inst = config.instance
      [{first_key, first} | _] = entries = hold_entries(inst, 3)
      first_hit = {first_key, first.size}

      assert {:ok, [^first_hit]} = Quarantine.claim(inst, :verification, [first_hit])
      # Held by this process: another claimant wins nothing.
      assert {_pid, []} = claimant(inst, [first_hit])
      assert claims(inst) == 1

      assert {:ok, %{deleted: 2}} = Quarantine.purge(inst, %{}, 10)

      assert {:ok, []} =
               Quarantine.delete(inst, :verification, hits(entries), nil, Context.system())

      assert {:ok, [%{id: id}]} = Quarantine.recent(inst, 10)
      assert id == first.id

      # The release's batch deleted it; settling gives its bytes and entry back.
      :ok = Store.write(inst, Quarantine.delete_ops(first_key), sync: true)
      :ok = Quarantine.settle(inst, :verification, [first_key])
      assert {:ok, %{entries: 0, bytes: 0, claims: 0}} = Quarantine.held(inst)
    end

    test "unclaim lets a delete take the entry; a page past the cap claims nothing" do
      config = start_edge(quarantining(["q"]))
      inst = config.instance
      [{key, entry}, {_key, kept}] = hold_entries(inst, 2)
      hit = {key, entry.size}

      assert {:ok, [^hit]} = Quarantine.claim(inst, :verification, [hit])
      assert {:ok, []} = Quarantine.delete(inst, :verification, [hit], nil, Context.system())
      :ok = Quarantine.unclaim(inst, [key])
      assert {:ok, [^hit]} = Quarantine.delete(inst, :verification, [hit], nil, Context.system())

      kept_size = kept.size
      assert {:ok, %{entries: 1, bytes: ^kept_size, claims: 0}} = Quarantine.held(inst)

      too_many = for i <- 1..10_001, do: {"key-#{i}", 1}
      assert {:error, :overload} = Quarantine.claim(inst, :verification, too_many)
      assert claims(inst) == 0

      # A pen that is not running has nothing to claim in.
      assert {:error, :store_unavailable} = Quarantine.claim(:no_such_pen, :verification, [hit])
      assert {:error, :store_unavailable} = Quarantine.held(:no_such_pen)
    end

    test "an erase's delete takes claimed entries and their claims; the claimant settles nothing" do
      config = start_edge(quarantining(["q"]))
      inst = config.instance
      [first, second, {_key, third}] = entries = hold_entries(inst, 3)
      [first_hit, second_hit, _third_hit] = hits(entries)

      assert {:ok, [^first_hit]} = Quarantine.claim(inst, :verification, [first_hit])

      erase = [claims: :override]

      assert {:ok, [^first_hit, ^second_hit]} =
               Quarantine.delete(
                 inst,
                 :verification,
                 hits([first, second]),
                 nil,
                 Context.system(),
                 erase
               )

      third_size = third.size
      assert {:ok, %{entries: 1, bytes: ^third_size, claims: 0}} = Quarantine.held(inst)

      # The erase took the claim: the claimant's settle gives nothing back twice.
      :ok = Quarantine.settle(inst, :verification, [elem(first_hit, 0)])
      assert {:ok, %{entries: 1, bytes: ^third_size}} = Quarantine.held(inst)

      assert_raise ArgumentError, fn ->
        Quarantine.delete(inst, :verification, [first_hit], nil, Context.system(), claims: :maybe)
      end
    end

    test "a claimant that exits is reconciled: a gone entry is settled, a held one keeps its count" do
      config = start_edge(quarantining(["q"]))
      inst = config.instance
      [{gone_key, _gone} = gone, held, {_key, other}] = hold_entries(inst, 3)

      {pid, won} = claimant(inst, hits([gone, held]))
      assert length(won) == 2

      # Its batch landed for one of the two, then it died before settling.
      :ok = Store.write(inst, Quarantine.delete_ops(gone_key), sync: true)
      Process.exit(pid, :kill)
      eventually(fn -> claims(inst) == 0 end)

      expected = elem(held, 1).size + other.size
      assert {:ok, %{entries: 2, bytes: ^expected}} = Quarantine.held(inst)
      assert {:ok, listed} = Quarantine.recent(inst, 10)
      assert length(listed) == 2
    end

    test "reconcile/2 from a live claimant settles what is gone and gives up what is held" do
      config = start_edge(quarantining(["q"]))
      inst = config.instance
      [{gone_key, _gone}, {held_key, held}] = entries = hold_entries(inst, 2)

      assert {:ok, [_, _]} = Quarantine.claim(inst, :verification, hits(entries))
      :ok = Store.write(inst, Quarantine.delete_ops(gone_key), sync: true)
      :ok = Quarantine.reconcile(inst, [gone_key, held_key])
      eventually(fn -> claims(inst) == 0 end)

      held_size = held.size
      assert {:ok, %{entries: 1, bytes: ^held_size}} = Quarantine.held(inst)
    end
  end

  defp held_envelope(received_at) do
    %Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: "q",
      tenant_id: "default",
      received_at: received_at,
      method: "POST",
      path: "/webhooks/q",
      headers: [],
      body: "old",
      size: 3
    }
  end

  test "load shed: a full batcher queue returns 503 with Retry-After" do
    # A batch that lingers a minute holds the one record max_queue allows, so
    # the next request is shed at once.
    config =
      test_config(
        roles: [:edge],
        source_store:
          {Ankusa.SourceStore.Static, sources: %{"demo" => [sinks: [{Ankusa.Sink.Log, []}]]}},
        batcher: %{partitions: 1, max_batch: 100_000, max_delay_ms: 60_000, max_queue: 1}
      )

    start_supervised!({Ankusa.Instance, config})
    held = Task.async(fn -> Ingest.ingest(config.instance, request("demo", "x")) end)
    batcher = Ankusa.whereis(config.instance, {:batcher, 0})
    eventually(fn -> :sys.get_state(batcher).count == 1 end)

    assert {:error, :overload} = Ingest.ingest(config.instance, request("demo", "x"))

    conn = route_through_edge(config, request("demo", "x"))
    assert conn.status == 503
    assert Plug.Conn.get_resp_header(conn, "retry-after") == ["1"]

    Task.shutdown(held, :brutal_kill)
  end

  test "sheds with 503 once the bodies held pass max_queue_bytes, in flight included" do
    config =
      test_config(
        roles: [:edge],
        source_store:
          {Ankusa.SourceStore.Static, sources: %{"demo" => [sinks: [{Ankusa.Sink.Log, []}]]}},
        batcher: %{partitions: 1, max_batch: 1, max_delay_ms: 0, max_queue_bytes: 10_000}
      )

    start_supervised!({Ankusa.Instance, config})
    inst = config.instance
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    body = String.duplicate("x", 8_000)
    first = Task.async(fn -> Ingest.ingest(inst, request("demo", body)) end)

    # The first 8 KB body is the commit in flight (stuck on the writer)...
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    eventually(fn -> map_size(:sys.get_state(batcher).inflight) > 0 end)

    # ...so a second one would hold 16 KB: refused, though one record is far
    # below `max_queue`.
    shed = route_through_edge(config, request("demo", body))
    assert shed.status == 503
    assert JSON.decode!(shed.resp_body) == %{"error" => "overload"}

    :ok = :sys.resume(writer)
    assert {:ok, _env} = Task.await(first, 30_000)

    # Once the commit is done the bytes are released.
    assert route_through_edge(config, request("demo", body)).status == 201
  end

  test "sheds with 503 once max_queue is reached while a commit is in flight" do
    # The queue writer is suspended, so the first commit blocks and the queue
    # fills behind it. Resuming it lets everything that was admitted commit.
    config =
      test_config(
        roles: [:edge],
        source_store:
          {Ankusa.SourceStore.Static, sources: %{"demo" => [sinks: [{Ankusa.Sink.Log, []}]]}},
        batcher: %{partitions: 1, max_batch: 2, max_queue: 4, max_delay_ms: 0}
      )

    start_supervised!({Ankusa.Instance, config})
    inst = config.instance

    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    tasks =
      Enum.map(1..20, fn _ -> Task.async(fn -> Ingest.ingest(inst, request("demo", "x")) end) end)

    # What is shed is answered at once, while the writer is still stuck; what
    # was admitted is still waiting on it.
    {done, pending} =
      tasks |> Task.yield_many(500) |> Enum.split_with(fn {_task, result} -> result != nil end)

    # The bound has to bite: with 20 concurrent callers and a queue that holds
    # 4, most of them never get in.
    assert Enum.count(done, &match?({_, {:ok, {:error, :overload}}}, &1)) >= 10

    :ok = :sys.resume(writer)

    results =
      Enum.map(done, fn {_task, {:ok, result}} -> result end) ++
        Enum.map(pending, fn {task, nil} -> Task.await(task, 30_000) end)

    overloads = Enum.count(results, &(&1 == {:error, :overload}))
    committed = for {:ok, env} <- results, do: env
    assert length(committed) + overloads == 20

    # ...and everything that *was* acked is durably stored.
    stored = inst |> stored_ids() |> MapSet.new()
    assert Enum.all?(committed, &MapSet.member?(stored, &1.id))
  end

  # ── a commit is never abandoned, only unstarted work expires ───────────────

  defp start_stalled_edge(batcher \\ %{}) do
    config =
      test_config(
        roles: [:edge],
        source_store:
          {Ankusa.SourceStore.Static, sources: %{"demo" => [sinks: [{Ankusa.Sink.Log, []}]]}},
        # one commit at a time: these tests stall the writer and watch what a
        # partition does with the records behind the commit that is stuck
        batcher:
          Map.merge(
            %{partitions: 1, max_batch: 1, max_commits: 1, max_delay_ms: 0, max_queue: 10_000},
            batcher
          )
      )

    start_supervised!({Ankusa.Instance, config})
    config.instance
  end

  defp entry(n, sinks \\ [{Ankusa.Sink.Log, []}]) do
    body = ~s({"n":#{n}})

    %{
      envelope: %Envelope{
        id: Ankusa.UUIDv7.generate(),
        source_id: "demo",
        tenant_id: "default",
        received_at: System.system_time(:millisecond),
        method: "POST",
        path: "/webhooks/demo",
        headers: [],
        body: body,
        size: byte_size(body)
      },
      sinks: sinks
    }
  end

  defp eventually(fun, tries \\ 200) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition never became true")

      true ->
        Process.sleep(10)
        eventually(fun, tries - 1)
    end
  end

  defp commit_in_task(inst, entry, timeout) do
    Task.async(fn -> Batcher.commit(inst, 0, entry, timeout) end)
  end

  defp inflight?(batcher), do: map_size(:sys.get_state(batcher).inflight) > 0

  @tag :capture_log
  test "a record still buffered at its deadline is answered 503 while the commit ahead of it is stuck" do
    inst = start_stalled_edge()
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    a = entry(1)
    b = entry(2)
    task_a = commit_in_task(inst, a, 10_000)
    eventually(fn -> inflight?(batcher) end)
    task_b = commit_in_task(inst, b, 200)

    # B waited behind A and ran out its deadline; the writer is still stuck.
    assert {:ok, {:error, :store_unavailable}} = Task.yield(task_b, 1_000)

    :ok = :sys.resume(writer)
    assert {:committed, _} = Task.await(task_a)

    stored = stored_ids(inst)
    assert a.envelope.id in stored
    refute b.envelope.id in stored
  end

  @tag :capture_log
  test "an :infinity timeout waits behind a stuck commit and never expires; a finite one beside it does" do
    inst = start_stalled_edge()
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    a = entry(1)
    b = entry(2)
    c = entry(3)
    task_a = commit_in_task(inst, a, :infinity)
    eventually(fn -> inflight?(batcher) end)
    task_b = commit_in_task(inst, b, :infinity)
    eventually(fn -> :sys.get_state(batcher).count == 1 end)
    task_c = commit_in_task(inst, c, 200)

    # C expires behind the stuck commit; B, with no deadline, keeps waiting.
    assert {:ok, {:error, :store_unavailable}} = Task.yield(task_c, 1_000)
    assert Task.yield(task_b, 0) == nil
    assert Ankusa.whereis(inst, {:batcher, 0}) == batcher

    :ok = :sys.resume(writer)
    assert {:committed, _} = Task.await(task_a)
    assert {:committed, _} = Task.await(task_b)

    stored = stored_ids(inst)
    assert a.envelope.id in stored
    assert b.envelope.id in stored
    refute c.envelope.id in stored
  end

  @tag :capture_log
  test "the writer refuses a batch whose deadline passed before it could start" do
    inst = start_stalled_edge()
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    e = entry(1)
    task = commit_in_task(inst, e, 200)
    Process.sleep(400)
    :ok = :sys.resume(writer)

    assert {:error, :store_unavailable} = Task.await(task)
    refute e.envelope.id in stored_ids(inst)
  end

  @tag timeout: 30_000
  test "a commit stuck longer than the old 5 s writer timeout is waited out, not 503'd" do
    inst = start_stalled_edge()
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    tasks =
      Enum.map(1..8, fn _ -> Task.async(fn -> Ingest.ingest(inst, request("demo", "x")) end) end)

    Process.sleep(5_500)
    :ok = :sys.resume(writer)

    results = Enum.map(tasks, &Task.await(&1, 10_000))
    assert Enum.all?(results, &match?({:ok, _env}, &1))

    stored = MapSet.new(stored_ids(inst))
    assert Enum.all?(results, fn {:ok, env} -> MapSet.member?(stored, env.id) end)
  end

  @tag :capture_log
  test "a commit task killed from outside fails its own batch only; the batcher and the buffer survive" do
    inst = start_stalled_edge()
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    a = entry(1)
    b = entry(2)
    task_a = commit_in_task(inst, a, 10_000)
    eventually(fn -> inflight?(batcher) end)
    # A's call has reached the writer's mailbox, not just started its task: the
    # kill below must land while it waits there.
    eventually(fn -> Process.info(writer, :message_queue_len) == {:message_queue_len, 1} end)
    task_b = commit_in_task(inst, b, 10_000)
    eventually(fn -> :sys.get_state(batcher).count == 1 end)

    task_sup = :sys.get_state(batcher).task_sup
    [commit_task] = Task.Supervisor.children(task_sup)
    Process.exit(commit_task, :kill)

    assert {:error, :store_unavailable} = Task.await(task_a)
    assert Ankusa.whereis(inst, {:batcher, 0}) == batcher

    :ok = :sys.resume(writer)
    assert {:committed, _} = Task.await(task_b)

    # A was answered 503, so it must not be stored behind the caller's back: the
    # writer found its caller gone and committed nothing.
    stored = stored_ids(inst)
    refute a.envelope.id in stored
    assert b.envelope.id in stored
  end

  @tag :capture_log
  test "the batcher's status shows how many records it holds, never their sinks or bodies" do
    inst = start_stalled_edge()
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    writer = Ankusa.whereis(inst, :queue_writer)
    :ok = :sys.suspend(writer)

    sinks = [{Ankusa.Sink.Log, [token: "s3cr3t-canary"]}]
    task_a = commit_in_task(inst, entry(1, sinks), 10_000)
    eventually(fn -> inflight?(batcher) end)
    task_b = commit_in_task(inst, entry(2, sinks), 10_000)
    eventually(fn -> :sys.get_state(batcher).count == 1 end)

    # The canary is in the state (one record in flight, one buffered): the
    # redaction is what keeps it out of the status.
    assert inspect(:sys.get_state(batcher), limit: :infinity) =~ "s3cr3t-canary"

    status = inspect(:sys.get_status(batcher), limit: :infinity, printable_limit: :infinity)
    refute status =~ "s3cr3t-canary"
    assert %{buffer: 1, inflight: 1} = status_state(batcher)

    :ok = :sys.resume(writer)
    assert {:committed, _} = Task.await(task_a)
    assert {:committed, _} = Task.await(task_b)
  end

  # The state `format_status/1` hands back, from `:sys.get_status/1`.
  defp status_state(pid) do
    {:status, _pid, _module, [_pdict, _sysstate, _parent, _dbg, misc]} = :sys.get_status(pid)
    [state] = for {:data, data} <- misc, {~c"State", state} <- data, do: state
    state
  end

  test "oversize payload is refused with 413" do
    config =
      test_config(
        roles: [:edge],
        max_body_bytes: 16,
        source_store: {Ankusa.SourceStore.Static, sources: %{"demo" => []}}
      )

    start_supervised!({Ankusa.Instance, config})
    conn = route_through_edge(config, request("demo", String.duplicate("x", 100)))
    assert conn.status == 413
  end

  # One request over a real socket: the request head, then `sent` bytes of a
  # body that claims to be `declared` long. The rest is never sent, so a reply
  # can only come from a server that did not wait for it.
  defp raw_post(port, path, declared, sent, extra_headers \\ []) do
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])
    extra = Enum.map_join(extra_headers, &"#{&1}\r\n")

    :ok =
      :gen_tcp.send(
        sock,
        "POST #{path} HTTP/1.1\r\nHost: localhost\r\n#{extra}Content-Length: #{declared}\r\n\r\n#{sent}"
      )

    reply = :gen_tcp.recv(sock, 0, 2_000)
    :ok = :gen_tcp.close(sock)
    reply
  end

  test "an oversize Content-Length is refused before any of the body is read" do
    config =
      start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]},
        max_body_bytes: 16,
        port: free_port()
      )

    assert {:ok, "HTTP/1.1 413" <> _} = raw_post(config.port, "/webhooks/demo", 100, "x")
    assert stored_ids(config.instance) == []
  end

  test "an unknown source is refused before the body is read" do
    config = start_edge(%{}, port: free_port())

    assert {:ok, "HTTP/1.1 404" <> _} = raw_post(config.port, "/webhooks/nope", 10, "")
    assert stored_ids(config.instance) == []
  end

  test "header bytes no sink can carry are refused before the body is read" do
    config = start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]}, port: free_port())

    for {line, header} <- [
          {"x-note: caf\xC3\xA9", "x-note"},
          {"content-type: text/plain; x=\xFF", "content-type"}
        ] do
      assert {:ok, "HTTP/1.1 400" <> _ = reply} =
               raw_post(config.port, "/webhooks/demo", 1_000, "", [line])

      assert reply =~ JSON.encode!(%{error: "invalid_header", header: header})
      assert stored_ids(config.instance) == []
    end
  end

  # The listener answers 408 on the way out or just closes: either way the
  # socket is gone within the timeout. Since Bandit 1.15 the 408 carries the
  # request's HTTP version rather than always HTTP/1.0.
  defp assert_closed(sock) do
    case :gen_tcp.recv(sock, 0, 3_000) do
      {:ok, <<"HTTP/1.", _minor, " 408", _::binary>>} ->
        assert {:error, :closed} = :gen_tcp.recv(sock, 0, 3_000)

      {:error, :closed} ->
        :ok

      other ->
        flunk("expected the connection to be closed, got #{inspect(other)}")
    end
  end

  test "closes idle header read" do
    config =
      start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]},
        port: free_port(),
        listener: %{read_timeout_ms: 200}
      )

    # A request head dribbled in and never finished.
    {:ok, slow} = :gen_tcp.connect({127, 0, 0, 1}, config.port, [:binary, active: false])
    :ok = :gen_tcp.send(slow, "POST /webhooks/demo HTTP/1.1\r\nHost: localhost\r\nX-Slow: ")
    assert_closed(slow)

    # A connection that never says anything at all.
    {:ok, silent} = :gen_tcp.connect({127, 0, 0, 1}, config.port, [:binary, active: false])
    assert_closed(silent)

    assert stored_ids(config.instance) == []
  end

  test "a body that has not arrived within request_deadline_ms is answered 408" do
    config =
      start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]},
        port: free_port(),
        listener: %{request_deadline_ms: 300, body_read_timeout_ms: 10_000}
      )

    # 1 of 100 promised bytes: without the deadline the 10 s read timeout
    # would hold the connection past `raw_post`'s 2 s wait.
    assert {:ok, "HTTP/1.1 408" <> _} = raw_post(config.port, "/webhooks/demo", 100, "x")
    assert stored_ids(config.instance) == []
  end

  test "a keep-alive connection is closed after max_requests_per_connection" do
    config = start_edge(%{}, port: free_port(), listener: %{max_requests_per_connection: 2})
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, config.port, [:binary, active: false])

    answered =
      Enum.count(1..5, fn _ ->
        with :ok <- :gen_tcp.send(sock, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"),
             {:ok, "HTTP/1.1 200" <> _} <- :gen_tcp.recv(sock, 0, 2_000) do
          true
        else
          _closed -> false
        end
      end)

    assert answered == 2
  end

  test "more headers than max_header_count are refused" do
    config =
      start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]},
        port: free_port(),
        listener: %{max_header_count: 5}
      )

    headers = Enum.map(1..10, &"X-H#{&1}: v")
    assert {:ok, "HTTP/1.1 431" <> _} = raw_post(config.port, "/webhooks/demo", 1, "x", headers)
    assert stored_ids(config.instance) == []
  end

  test "Ingest.ingest/2 refuses a header with an undeliverable byte" do
    config = start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]})
    req = request("demo", "x", [{"x-note", "caf\xC3\xA9"}])

    assert {:error, {:invalid_header, "x-note"}} = Ingest.ingest(config.instance, req)
    assert stored_ids(config.instance) == []
  end

  test "a pen that does not answer is a 503, not a crashed request" do
    config = start_edge(quarantining(["q"]))
    pen = Ankusa.whereis(config.instance, :quarantine)
    :ok = :sys.suspend(pen)
    on_exit(fn -> if Process.alive?(pen), do: :sys.resume(pen) end)

    conn = forged(config, "q")

    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
    assert Plug.Conn.get_resp_header(conn, "retry-after") == ["1"]
    :ok = :sys.resume(pen)
  end

  test "the envelope body is copied only when it is a sub-binary" do
    config = start_edge(%{"demo" => [verifier: {Ankusa.Verifier.None, []}]})

    # Over 64 bytes, or the VM copies the slice onto the heap itself and there is
    # no parent to pin.
    slice = :binary.part(String.duplicate("y", 2_000), 0, 100)
    assert :binary.referenced_byte_size(slice) == 2_000

    assert {:ok, env} = Ingest.ingest(config.instance, request("demo", slice))
    assert env.body == String.duplicate("y", 100)
    assert :binary.referenced_byte_size(env.body) == 100

    assert {:ok, env} = Ingest.ingest(config.instance, request("demo", "plain"))
    assert env.body == "plain"
  end

  describe "GET /ready" do
    defp get_edge(config, path) do
      Ankusa.Edge.Router.call(
        Plug.Test.conn(:get, path),
        Ankusa.Edge.Router.init(instance: config.instance)
      )
    end

    test "is 200 while the store takes writes, 503 without it, 200 again once it is back" do
      config = start_edge(%{})
      name = to_string(config.instance)

      ready = get_edge(config, "/ready")
      assert ready.status == 200

      assert JSON.decode!(ready.resp_body) == %{
               "status" => "ready",
               "instance" => name,
               "store" => "ok"
             }

      sup = Ankusa.whereis(config.instance, :instance)
      :ok = Supervisor.terminate_child(sup, {Ankusa.Store, config.instance})

      down = get_edge(config, "/ready")
      assert down.status == 503
      assert Plug.Conn.get_resp_header(down, "retry-after") == ["1"]

      assert JSON.decode!(down.resp_body) == %{
               "status" => "unavailable",
               "instance" => name,
               "store" => "failing",
               "reasons" => %{"store" => "not_running"}
             }

      # Liveness is unaffected.
      assert get_edge(config, "/health").status == 200

      {:ok, _pid} = Supervisor.restart_child(sup, {Ankusa.Store, config.instance})
      assert get_edge(config, "/ready").status == 200
    end
  end

  defmodule DownStore do
    @behaviour Ankusa.SourceStore

    @impl true
    def fetch(_instance, _source_id), do: {:error, :unavailable}

    @impl true
    def list(_instance), do: []
  end

  test "a source store that cannot answer is a 503 the provider retries, not a 404" do
    config = test_config(roles: [:edge], source_store: {DownStore, []})
    start_supervised!({Ankusa.Instance, config})

    ref = make_ref()
    me = self()

    :telemetry.attach(
      "refused-#{inspect(ref)}",
      [:ankusa, :ingest, :refused],
      fn _event, _measurements, meta, _ -> send(me, {:refused, meta.reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach("refused-#{inspect(ref)}") end)

    conn = route_through_edge(config, request("demo", "{}"))

    assert conn.status == 503
    assert JSON.decode!(conn.resp_body) == %{"error" => "store_unavailable"}
    assert Plug.Conn.get_resp_header(conn, "retry-after") == ["1"]
    assert_receive {:refused, :store_unavailable}
    assert stored_ids(config.instance) == []
  end

  describe "tenant binding" do
    defp tenant_post(config, tenant, source_id, body \\ "{}", headers \\ []) do
      req = %{request(source_id, body, headers) | path: "/webhooks/#{tenant}/#{source_id}"}
      route_through_edge(config, req)
    end

    test "a tenant's source answers only under its own tenant; a shared one under any" do
      config =
        start_edge(
          %{
            "billing" => [verifier: {Ankusa.Verifier.None, []}, tenant_id: "acme"],
            "shared" => [verifier: {Ankusa.Verifier.None, []}, trust_url_tenant: true]
          },
          route_resolver: {Ankusa.RouteResolver.TenantPath, []},
          rate_limits: %{default: %{rate: 1_000, burst: 1_000}}
        )

      other = tenant_post(config, "globex", "billing")
      assert other.status == 404
      assert JSON.decode!(other.resp_body) == %{"error" => "unknown_source"}

      assert tenant_post(config, "acme", "billing").status == 201
      assert tenant_post(config, "acme", "shared").status == 201
      assert tenant_post(config, "globex", "shared").status == 201

      {:ok, envs} = Ankusa.Queue.hooks(config.instance, 0, 10)

      assert Enum.map(envs, &{&1.source_id, &1.tenant_id}) ==
               [{"billing", "acme"}, {"shared", "acme"}, {"shared", "globex"}]
    end

    test "flag-accepted forgeries spend the source's quarantine bucket, never the tenant's budget" do
      config =
        start_edge(
          %{
            "flag" => [
              verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
              on_verify_failure: :accept_flag
            ]
          },
          quarantine: %{burst: 2, rate: 1},
          # One hook, then nothing for a very long time.
          rate_limits: %{default: %{rate: 0.001, burst: 1}}
        )

      assert forged(config, "flag").status == 201
      assert forged(config, "flag").status == 201

      limited = forged(config, "flag")
      assert limited.status == 429
      assert JSON.decode!(limited.resp_body) == %{"error" => "quarantine_rate_limited"}

      # The tenant's single token is still there for a genuine hook.
      body = ~s({"genuine":true})
      headers = standard_webhooks_headers("msg_genuine", body, @secret)
      assert route_through_edge(config, request("flag", body, headers)).status == 201
    end
  end

  describe "event type" do
    defp event_sources do
      %{
        "gh" => [verifier: {Ankusa.Verifier.None, []}, event_type: :github],
        "stripe" => [
          verifier: {Ankusa.Verifier.None, []},
          event_type: %{json: "type"},
          dedupe: %{json: "id", ttl_ms: 60_000}
        ],
        "flag" => [
          verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
          on_verify_failure: :accept_flag,
          event_type: :github,
          dedupe: %{header: "x-github-delivery", ttl_ms: 60_000}
        ],
        "plain" => [verifier: {Ankusa.Verifier.None, []}]
      }
    end

    test "event_type: a github source stores x-github-event, and the stored hook carries it" do
      config = start_edge(event_sources())
      req = request("gh", ~s({"zen":"x"}), [{"X-GitHub-Event", "push"}])

      assert {:ok, env} = Ingest.ingest(config.instance, req)
      assert env.event_type == "push"
      assert {:ok, [stored]} = Ankusa.Queue.hooks(config.instance, 0, 10)
      assert stored.event_type == "push"

      # The stored row is what the dispatcher reads back: it round-trips.
      assert {:ok, %Envelope{event_type: "push"}} =
               stored |> Envelope.to_binary() |> Envelope.from_binary()
    end

    test "event_type: a json event type shares the body decode with a json dedupe key" do
      config = start_edge(event_sources())
      req = request("stripe", ~s({"id":"evt_1","type":"invoice.paid"}))

      assert {:ok, env} = Ingest.ingest(config.instance, req)
      assert {env.event_type, env.dedupe_key} == {"invoice.paid", "evt_1"}
      assert {:duplicate, %Envelope{id: id}} = Ingest.ingest(config.instance, req)
      assert id == env.id
    end

    test "event_type: a hook without one stores nil and counts ankusa_ingest_event_type_missing" do
      handler = "edge-event-type-#{System.unique_integer([:positive])}"
      test = self()

      :telemetry.attach(
        handler,
        [:ankusa, :ingest, :event_type_missing],
        fn _event, _measurements, metadata, _config -> send(test, {:missing, metadata}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      config = start_edge(event_sources())
      inst = config.instance

      assert {:ok, env} = Ingest.ingest(inst, request("gh", "{}"))
      assert env.event_type == nil
      assert_receive {:missing, %{instance: ^inst, source_id: "gh", tenant_id: "default"}}

      assert {:ok, env} = Ingest.ingest(inst, request("stripe", ~s({"id":"e","type":5})))
      assert env.event_type == nil
      assert_receive {:missing, %{source_id: "stripe"}}

      # A source that reads no event type has nothing to miss.
      assert {:ok, %Envelope{event_type: nil}} = Ingest.ingest(inst, request("plain", "{}"))
      refute_receive {:missing, _}
    end

    test "event_type: a 129-byte value is stored as nil, a 128-byte one is kept" do
      config = start_edge(event_sources())
      long = String.duplicate("e", 129)
      kept = String.duplicate("e", 128)

      assert {:ok, %Envelope{event_type: nil}} =
               Ingest.ingest(config.instance, request("gh", "{}", [{"x-github-event", long}]))

      assert {:ok, %Envelope{event_type: ^kept}} =
               Ingest.ingest(config.instance, request("gh", "{}", [{"x-github-event", kept}]))
    end

    test "event_type: a flag-accepted hook gets its event type and still claims no dedupe key" do
      config = start_edge(event_sources())

      req =
        request("flag", "forged", [
          {"webhook-signature", "v1,nope"},
          {"x-github-delivery", "d-1"},
          {"x-github-event", "push"}
        ])

      assert {:ok, first} = Ingest.ingest(config.instance, req)
      assert first.verification.flagged
      assert first.event_type == "push"
      assert first.dedupe_key == nil

      # No claim was made, so the identical retry is a second hook, not a duplicate.
      assert {:ok, second} = Ingest.ingest(config.instance, req)
      assert second.id != first.id
    end
  end

  describe "filter" do
    alias Ankusa.Queue.Deliveries

    defp filter_sources do
      %{
        "fan" => [
          verifier: {Ankusa.Verifier.None, []},
          event_type: %{json: "type"},
          dedupe: %{json: "id", ttl_ms: 60_000},
          sinks: [
            {Ankusa.Sink.Log, filter: %{event_type: ["invoice.paid"]}},
            {Ankusa.Sink.Log, filter: %{"header.x-github-event" => "push"}}
          ]
        ],
        "big" => [
          verifier: {Ankusa.Verifier.None, []},
          sinks: [{Ankusa.Sink.Log, filter: %{"json.type" => "a"}}, {Ankusa.Sink.Log, []}]
        ],
        "flag" => [
          verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
          on_verify_failure: :accept_flag,
          event_type: :github,
          sinks: [{Ankusa.Sink.Log, filter: %{event_type: "push"}}]
        ]
      }
    end

    defp rows(instance, env) do
      assert {:ok, hooks} = Ankusa.Queue.hooks(instance, 0, 100)
      stored = Enum.find(hooks, &(&1.id == env.id))
      assert {:ok, rows} = Deliveries.existing_sinks(instance, stored.seq)
      rows
    end

    defp attach_filter_events(events) do
      test = self()
      handler = "edge-filter-#{System.unique_integer([:positive])}"

      :telemetry.attach_many(
        handler,
        events,
        fn event, _measurements, metadata, _config ->
          send(test, {List.last(event), metadata[:sink], metadata[:source_id]})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)
    end

    test "filter: a hook gets a delivery row for the sinks it selects, and only those" do
      config = start_edge(filter_sources())

      assert {:ok, env} =
               Ingest.ingest(
                 config.instance,
                 request("fan", ~s({"id":"1","type":"invoice.paid"}))
               )

      assert rows(config.instance, env) == MapSet.new([0])

      assert {:ok, env} =
               Ingest.ingest(
                 config.instance,
                 request("fan", ~s({"id":"2","type":"other"}), [{"x-github-event", "push"}])
               )

      assert rows(config.instance, env) == MapSet.new([1])

      assert {:ok, env} =
               Ingest.ingest(
                 config.instance,
                 request("fan", ~s({"id":"3","type":"invoice.paid"}), [
                   {"x-github-event", "push"}
                 ])
               )

      assert rows(config.instance, env) == MapSet.new([0, 1])
    end

    test "filter: a hook no sink selects is 201 filtered, stores nothing, and claims no dedupe key" do
      config = start_edge(filter_sources())
      attach_filter_events([[:ankusa, :dispatch, :filtered]])
      body = ~s({"id":"evt_1","type":"customer.created"})

      conn = route_through_edge(config, request("fan", body))
      assert conn.status == 201

      assert %{"status" => "accepted", "id" => id, "filtered" => true} =
               JSON.decode!(conn.resp_body)

      assert is_binary(id)
      assert stored_ids(config.instance) == []
      assert_receive {:filtered, Ankusa.Sink.Log, "fan"}
      assert_receive {:filtered, Ankusa.Sink.Log, "fan"}

      # The same hook again is filtered again, not a duplicate: nothing was claimed.
      conn = route_through_edge(config, request("fan", body))
      assert conn.status == 201
      assert %{"filtered" => true} = decoded = JSON.decode!(conn.resp_body)
      refute Map.has_key?(decoded, "duplicate")
      assert stored_ids(config.instance) == []

      # And once a hook that a sink selects carries that key, it is stored: the key was free.
      assert {:ok, _env} =
               Ingest.ingest(
                 config.instance,
                 request("fan", ~s({"id":"evt_1","type":"invoice.paid"}))
               )
    end

    test "filter: a filtered hook is a :filtered ingest outcome, carrying its event type" do
      config = start_edge(filter_sources())

      assert {:filtered, %Envelope{event_type: "customer.created", source_id: "fan"}} =
               Ingest.ingest(
                 config.instance,
                 request("fan", ~s({"id":"1","type":"customer.created"}))
               )
    end

    test "filter: a body over the cap is delivered to a json-filtered sink and counted unevaluable" do
      config = start_edge(filter_sources())
      attach_filter_events([[:ankusa, :dispatch, :filter_unevaluable]])

      big = ~s({"type":"other","pad":"#{String.duplicate("x", 2 * 1_048_576)}"})
      assert {:ok, env} = Ingest.ingest(config.instance, request("big", big))

      assert rows(config.instance, env) == MapSet.new([0, 1])
      assert_receive {:filter_unevaluable, Ankusa.Sink.Log, "big"}

      # A body under the cap that does not match is not delivered to that sink.
      assert {:ok, env} = Ingest.ingest(config.instance, request("big", ~s({"type":"b"})))
      assert rows(config.instance, env) == MapSet.new([1])
      refute_receive {:filter_unevaluable, _, _}
    end

    test "filter: a flag-accepted hook is filtered too, and still claims no dedupe key" do
      config = start_edge(filter_sources())
      forged = [{"webhook-signature", "v1,nope"}]

      assert {:filtered, %Envelope{event_type: "ping", dedupe_key: nil}} =
               Ingest.ingest(
                 config.instance,
                 request("flag", "forged", forged ++ [{"x-github-event", "ping"}])
               )

      assert stored_ids(config.instance) == []

      assert {:ok, %Envelope{event_type: "push"} = env} =
               Ingest.ingest(
                 config.instance,
                 request("flag", "forged", forged ++ [{"x-github-event", "push"}])
               )

      assert rows(config.instance, env) == MapSet.new([0])
    end

    test "filter: the ingest outcome is counted as filtered" do
      config = start_edge(filter_sources())
      test = self()
      handler = "edge-filter-outcome-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler,
        [:ankusa, :ingest, :stop],
        fn _event, _measurements, metadata, _config ->
          send(test, {:outcome, metadata.outcome})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      Ingest.ingest(config.instance, request("fan", ~s({"id":"1","type":"nope"})))
      assert_receive {:outcome, :filtered}
    end
  end

  describe "verifier breadth" do
    @tls_dir Path.expand("../fixtures/tls", __DIR__)

    defp cert_der(name) do
      [{:Certificate, der, _}] =
        @tls_dir |> Path.join(name) |> File.read!() |> :public_key.pem_decode()

      der
    end

    defp fingerprint(der), do: Base.encode16(:crypto.hash(:sha256, der), case: :lower)

    defp post(config, source_id, headers \\ [], path_suffix \\ "", extra \\ %{}) do
      req = %{
        request(source_id, ~s({"a":1}), headers)
        | path: "/webhooks/#{source_id}#{path_suffix}"
      }

      route_through_edge(config, Map.merge(req, extra))
    end

    defp stored_headers(config) do
      {:ok, hooks} = Ankusa.Queue.hooks(config.instance, 0, 10)
      Enum.flat_map(hooks, & &1.headers)
    end

    test "a token source: the right token is stored, a wrong or missing one is a 401, and the token is never stored" do
      config =
        start_edge(
          %{
            "bearer" => [verifier: {Ankusa.Verifier.Token, secret: "s3cret"}],
            "header" => [
              verifier:
                {Ankusa.Verifier.Token, secret: "s3cret", location: {:header, "x-hook-token"}}
            ],
            "query" => [
              verifier: {Ankusa.Verifier.Token, secret: "s3cret", location: {:query, "token"}}
            ]
          },
          # An instance policy that drops nothing: the token header is dropped anyway.
          store_headers: %{drop: []}
        )

      assert post(config, "bearer", [{"authorization", "Bearer s3cret"}, {"x-keep", "1"}]).status ==
               201

      assert post(config, "header", [{"x-hook-token", "s3cret"}, {"x-keep", "2"}]).status == 201
      assert post(config, "query", [{"x-keep", "3"}], "?token=s3cret").status == 201

      for {source, headers, suffix} <- [
            {"bearer", [{"authorization", "Bearer nope"}], ""},
            {"bearer", [], ""},
            {"header", [{"x-hook-token", "nope"}], ""},
            {"header", [{"authorization", "Bearer s3cret"}], ""},
            {"query", [], "?token=nope"},
            {"query", [{"x-hook-token", "s3cret"}], ""}
          ] do
        conn = post(config, source, headers, suffix)
        assert conn.status == 401, "#{source} #{inspect(headers)} #{suffix}"
        assert %{"error" => "verification_failed"} = JSON.decode!(conn.resp_body)
      end

      assert length(stored_ids(config.instance)) == 3

      stored = stored_headers(config)
      assert {"x-keep", "1"} in stored and {"x-keep", "2"} in stored and {"x-keep", "3"} in stored
      refute Enum.any?(stored, fn {name, _} -> name in ["authorization", "x-hook-token"] end)
      refute Enum.any?(stored, fn {_name, value} -> value =~ "s3cret" end)
    end

    test "an asymmetric source: a genuine Ed25519 signature is accepted; a wrong key, a stale timestamp and a tampered body are not" do
      {pub, priv} = :crypto.generate_key(:eddsa, :ed25519)
      {other_pub, _} = :crypto.generate_key(:eddsa, :ed25519)

      config =
        start_edge(%{
          "asym" => [
            verifier:
              {Ankusa.Verifier.Asymmetric,
               scheme: :standard_webhooks_asym, public_key: "whpk_" <> Base.encode64(pub)}
          ],
          "other" => [
            verifier:
              {Ankusa.Verifier.Asymmetric,
               scheme: :standard_webhooks_asym, public_key: "whpk_" <> Base.encode64(other_pub)}
          ]
        })

      body = ~s({"a":1})

      signed = fn ts, signed_body ->
        sig = :crypto.sign(:eddsa, :none, "msg_1.#{ts}.#{signed_body}", [priv, :ed25519])

        [
          {"webhook-id", "msg_1"},
          {"webhook-timestamp", to_string(ts)},
          {"webhook-signature", "v1a," <> Base.encode64(sig)}
        ]
      end

      now = System.system_time(:second)

      assert post(config, "asym", signed.(now, body)).status == 201
      assert post(config, "other", signed.(now, body)).status == 401
      assert post(config, "asym", signed.(now - 301, body)).status == 401
      assert post(config, "asym", signed.(now, ~s({"a":2}))).status == 401
      assert length(stored_ids(config.instance)) == 1
    end

    test "a client-certificate source rejects a request without the pinned certificate" do
      client = cert_der("client.pem")
      stranger = cert_der("stranger.pem")

      tls = [
        certfile: Path.join(@tls_dir, "server.pem"),
        keyfile: Path.join(@tls_dir, "server-key.pem"),
        cacertfile: Path.join(@tls_dir, "ca.pem"),
        verify: :verify_peer
      ]

      config =
        start_edge(
          %{
            "pinned" => [
              verifier: {Ankusa.Verifier.ClientCert, fingerprints: [fingerprint(client)]}
            ],
            "subject" => [
              verifier: {Ankusa.Verifier.ClientCert, subjects: ["cn:ankusa-test-client"]}
            ],
            "elsewhere" => [
              verifier: {Ankusa.Verifier.ClientCert, fingerprints: [String.duplicate("0", 64)]}
            ]
          },
          listener: %{tls: tls}
        )

      assert post(config, "pinned", [], "", %{peer_cert: client}).status == 201
      assert post(config, "subject", [], "", %{peer_cert: client}).status == 201

      # No certificate, another certificate, and a certificate pinned for a
      # different source: each a 401, nothing stored.
      assert post(config, "pinned").status == 401
      assert post(config, "pinned", [], "", %{peer_cert: stranger}).status == 401
      assert post(config, "subject", [], "", %{peer_cert: stranger}).status == 401
      assert post(config, "elsewhere", [], "", %{peer_cert: client}).status == 401

      # A header cannot stand in for the handshake.
      forged = [{"x-ssl-client-cert", Base.encode64(client)}, {"x-forwarded-client-cert", "x"}]
      assert post(config, "pinned", forged).status == 401

      assert length(stored_ids(config.instance)) == 2
    end
  end
end
