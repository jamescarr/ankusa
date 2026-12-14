defmodule Ankusa.Edge.RateLimitTest do
  @moduledoc """
  Ingest admission, end to end: a real edge instance, real POSTs through the
  router, and the store as the witness for "nothing was stored". The per-tenant
  rate limits, and (TEN-2) what runs before the body is read — per address, per
  node, per source — and the tenant's byte quota, body cap and queue share.

  Timing matters to one property only — that a bucket refills — so the limits
  here are chosen to make that observable in well under a second, and every
  other test asserts on a bucket that is deliberately far from refilling.
  """

  use ExUnit.Case, async: false

  import Ankusa.TestHelpers

  alias Ankusa.Edge.{Ingest, Quota, RateLimiter, Router}

  @secret "whsec_" <> Base.encode64("supersecret-key")

  # `TenantPath` refuses to boot without a default limit, and most of these
  # tests are about one tenant's limit, not the default: unless a test sets its
  # own default, every other tenant gets one that never bites.
  @open %{rate: 1_000_000, burst: 1_000_000}

  @demo %{
    "demo" => [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{Ankusa.Sink.Log, []}]
    ]
  }

  defp start_edge(rate_limits, sources \\ @demo, overrides \\ []) do
    config =
      test_config(
        [
          roles: [:edge],
          route_resolver: {Ankusa.RouteResolver.TenantPath, []},
          rate_limits: Map.put_new(rate_limits, :default, @open),
          source_store: {Ankusa.SourceStore.Static, sources: sources}
        ] ++ overrides
      )

    start_supervised!({Ankusa.Instance, config})
    config
  end

  defp post(config, path, body, headers \\ []) do
    conn =
      Plug.Test.conn(:post, path, body)
      |> then(fn c ->
        Enum.reduce(headers, c, fn {k, v}, c -> Plug.Conn.put_req_header(c, k, v) end)
      end)

    Router.call(conn, Router.init(instance: config.instance))
  end

  defp statuses(config, tenant, source_id, count) do
    for _ <- 1..count do
      post(config, "/webhooks/#{tenant}/#{source_id}", "{}").status
    end
  end

  test "over the limit is 429, stores nothing, and leaves other tenants alone" do
    config = start_edge(%{tenants: %{"acme" => %{rate: 0.001, burst: 2}}})

    :telemetry.attach(
      "rate-limit-rejected",
      [:ankusa, :rate_limit, :rejected],
      fn event, measurements, meta, pid -> send(pid, {event, measurements, meta}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("rate-limit-rejected") end)

    assert statuses(config, "acme", "demo", 3) == [201, 201, 429]

    # The 429 is a real denial, not a hint: the third hook never reached the log.
    assert length(stored_ids(config.instance)) == 2

    denied = post(config, "/webhooks/acme/demo", "{}")
    assert Plug.Conn.get_resp_header(denied, "retry-after") == ["1000"]
    assert JSON.decode!(denied.resp_body) == %{"error" => "rate_limited"}

    # A tenant with no limit of its own is untouched by acme's.
    assert post(config, "/webhooks/globex/demo", "{}").status == 201

    assert_receive {[:ankusa, :rate_limit, :rejected], %{},
                    %{tenant_id: "acme", source_id: "demo"}}
  end

  test "the default applies unless the tenant has its own limit" do
    config =
      start_edge(%{
        default: %{rate: 0.001, burst: 1},
        tenants: %{"vip" => %{rate: 0.001, burst: 3}}
      })

    assert statuses(config, "globex", "demo", 2) == [201, 429]
    assert statuses(config, "vip", "demo", 4) == [201, 201, 201, 429]
  end

  test "the bucket refills at the configured rate" do
    config = start_edge(%{tenants: %{"acme" => %{rate: 2, burst: 1}}})

    assert post(config, "/webhooks/acme/demo", "{}").status == 201
    assert post(config, "/webhooks/acme/demo", "{}").status == 429

    # rate: 2/s, burst: 1 — one half-second's worth of refill admits the next.
    Process.sleep(600)
    assert post(config, "/webhooks/acme/demo", "{}").status == 201
  end

  test "only hooks verification accepted spend the tenant's budget" do
    sources = %{
      "signed" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
        on_verify_failure: :reject
      ]
    }

    config = start_edge(%{tenants: %{"acme" => %{rate: 0.001, burst: 1}}}, sources)

    forged = [
      {"webhook-id", "msg_forged"},
      {"webhook-timestamp", to_string(System.system_time(:second))},
      {"webhook-signature", "v1,deadbeef"}
    ]

    # Two forgeries: both 401, neither charged, so a flood of them can never
    # exhaust the tenant's budget.
    assert post(config, "/webhooks/acme/signed", "{}", forged).status == 401
    assert post(config, "/webhooks/acme/signed", "{}", forged).status == 401

    body = ~s({"event":"real"})

    assert post(
             config,
             "/webhooks/acme/signed",
             body,
             standard_webhooks_headers("msg_1", body, @secret)
           ).status == 201

    signed_2 = standard_webhooks_headers("msg_2", body, @secret)
    assert post(config, "/webhooks/acme/signed", body, signed_2).status == 429
  end

  test "concurrent hits never overshoot the burst" do
    config = start_edge(%{tenants: %{"acme" => %{rate: 0.001, burst: 50}}})

    results =
      1..200
      |> Enum.map(fn _ -> Task.async(fn -> RateLimiter.hit(config.instance, "acme") end) end)
      |> Task.await_many(5_000)

    assert Enum.count(results, &(&1 == :ok)) == 50
    assert Enum.count(results, &match?({:error, {:rate_limited, _}}, &1)) == 150
  end

  test "an override applies at once, survives a restart, and can be deleted" do
    config = test_config(rate_limits: %{tenants: %{"acme" => %{rate: 0.001, burst: 1}}})
    put_config(config)
    start_store!(config)

    {:ok, pid} = start_limiter(config)
    inst = config.instance

    assert RateLimiter.hit(inst, "acme") == :ok
    assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "acme")

    assert {:ok, %{rate: 0.001, burst: 2}} =
             RateLimiter.put_override(inst, "acme", %{"rate" => 0.001, "burst" => 2})

    # The bucket was reset by the write: a raised limit is not held back by the
    # old limit's accumulated debt.
    assert RateLimiter.hit(inst, "acme") == :ok
    assert RateLimiter.hit(inst, "acme") == :ok
    assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "acme")

    assert {_, :override} = RateLimiter.effective(inst, "acme")

    # A full restart: the limiter and the store under it both stop.
    GenServer.stop(pid)
    stop_supervised!({Ankusa.Store, inst})
    start_store!(config)
    {:ok, _pid} = start_limiter(config)

    assert {_, :override} = RateLimiter.effective(inst, "acme")

    assert RateLimiter.delete_override(inst, "acme") == :ok
    assert RateLimiter.effective(inst, "acme") == {%{rate: 0.001, burst: 1}, :config}
    assert RateLimiter.delete_override(inst, "acme") == {:error, :not_found}
  end

  test "an override row that cannot be read back is skipped, not fatal" do
    config = test_config()
    put_config(config)
    inst = config.instance
    start_store!(config)

    :ok =
      Ankusa.Store.write(
        inst,
        [{:put, :default, Ankusa.Store.Keys.rate_limit("acme"), "not json"}],
        sync: true
      )

    start_limiter(config)

    assert RateLimiter.effective(inst, "acme") == {nil, :none}

    assert {:ok, %{rate: 1, burst: 2}} =
             RateLimiter.put_override(inst, "acme", %{"rate" => 1, "burst" => 2})
  end

  @tag :capture_log
  test "the limiter refuses to boot when the store cannot be read" do
    config = test_config()
    put_config(config)
    Process.flag(:trap_exit, true)

    assert {:error, {:rate_limits_load_failed, :store_unavailable}} =
             RateLimiter.start_link(instance: config.instance)
  end

  defp start_store!(config) do
    # a restart of the store restarts the audit process with it
    _ = stop_supervised({Ankusa.Audit, config.instance})
    store = start_supervised!({Ankusa.Store, instance: config.instance})
    start_supervised!({Ankusa.Audit, instance: config.instance})
    store
  end

  defp start_limiter(config) do
    {:ok, pid} = RateLimiter.start_link(instance: config.instance)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
    {:ok, pid}
  end

  # The router is one of several `Ingest.ingest/2` callers; this is the call
  # that says so, without a socket.
  test "Ingest.ingest/2 itself returns the denial" do
    config = start_edge(%{tenants: %{"acme" => %{rate: 0.001, burst: 1}}})

    req = Map.put(request("demo", "{}"), :tenant_id, "acme")

    assert {:ok, _env} = Ingest.ingest(config.instance, req)
    assert {:error, {:rate_limited, _}} = Ingest.ingest(config.instance, req)
  end

  # ── TEN-2: admission before the body, and the tenant's share of the node ────

  # One request over a real socket: the request head, then `sent` bytes of a
  # body that claims to be `declared` long. The rest is never sent, so a reply
  # can only come from a server that did not wait for it.
  defp raw_post(port, path, declared, sent) do
    {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])

    :ok =
      :gen_tcp.send(
        sock,
        "POST #{path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: #{declared}\r\n\r\n#{sent}"
      )

    reply = :gen_tcp.recv(sock, 0, 2_000)
    :ok = :gen_tcp.close(sock)
    reply
  end

  defp post_from(config, remote_ip, forwarded_for \\ nil) do
    conn = %{Plug.Test.conn(:post, "/webhooks/acme/demo", "{}") | remote_ip: remote_ip}

    conn =
      if forwarded_for,
        do: Plug.Conn.put_req_header(conn, "x-forwarded-for", forwarded_for),
        else: conn

    Router.call(conn, Router.init(instance: config.instance))
  end

  defp error(conn), do: JSON.decode!(conn.resp_body)["error"]

  defp attach_refused do
    :telemetry.attach(
      "admission-refused",
      [:ankusa, :ingest, :refused],
      fn _event, _measurements, meta, pid -> send(pid, {:refused, meta.reason}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("admission-refused") end)
  end

  defp held_by(batcher) do
    state = :sys.get_state(batcher)

    state.count +
      Enum.reduce(state.inflight, 0, fn {_ref, %{entries: entries}}, n -> n + length(entries) end)
  end

  defp wait_until(fun, tries \\ 200) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition never held")

      true ->
        Process.sleep(10)
        wait_until(fun, tries - 1)
    end
  end

  test "per ip pre-read: an address over its limit is 429 before its body is read" do
    attach_refused()
    config = start_edge(%{per_ip: %{rate: 0.001, burst: 1}}, @demo, port: free_port())

    assert {:ok, "HTTP/1.1 201" <> _} = raw_post(config.port, "/webhooks/acme/demo", 2, "{}")

    # Declares a 1 000 byte body and sends none of it: the 429 can only come
    # from a server that refused without waiting for it.
    assert {:ok, "HTTP/1.1 429" <> _ = reply} =
             raw_post(config.port, "/webhooks/acme/demo", 1_000, "")

    assert reply =~ ~r/retry-after: \d+/
    assert_receive {:refused, :ip_rate_limited}
    assert length(stored_ids(config.instance)) == 1
  end

  test "per ip pre-read: addresses are separate buckets, and X-Forwarded-For counts only behind a trusted proxy" do
    config =
      start_edge(%{per_ip: %{rate: 0.001, burst: 1}}, @demo,
        routes: %{trusted_proxies: ["10.0.0.0/8"]}
      )

    peer = {192, 0, 2, 1}
    assert post_from(config, peer).status == 201

    denied = post_from(config, peer)
    assert denied.status == 429
    assert error(denied) == "ip_rate_limited"
    assert [_] = Plug.Conn.get_resp_header(denied, "retry-after")

    # An untrusted peer's header is not read: it cannot choose its own bucket.
    assert post_from(config, peer, "198.51.100.9").status == 429
    assert post_from(config, {192, 0, 2, 2}).status == 201

    # Behind a trusted proxy the client is the address it forwarded.
    proxy = {10, 0, 0, 1}
    assert post_from(config, proxy, "198.51.100.7").status == 201
    assert post_from(config, proxy, "198.51.100.8").status == 201
    assert post_from(config, proxy, "198.51.100.7").status == 429
  end

  test "per ip pre-read: an IPv6 address counts as its /64" do
    config = start_edge(%{per_ip: %{rate: 0.001, burst: 1}})

    assert post_from(config, {0x2001, 0xDB8, 0, 1, 0, 0, 0, 1}).status == 201
    assert post_from(config, {0x2001, 0xDB8, 0, 1, 0, 0, 0, 2}).status == 429
    assert post_from(config, {0x2001, 0xDB8, 0, 2, 0, 0, 0, 1}).status == 201
  end

  test "a request with no per ip limit configured is never charged to an address" do
    config = start_edge(%{})
    assert for(_ <- 1..5, do: post_from(config, {192, 0, 2, 1}).status) == List.duplicate(201, 5)
  end

  test "node global: one bucket for every tenant and source, refused before the read" do
    attach_refused()
    config = start_edge(%{node: %{rate: 0.001, burst: 2}})

    assert post(config, "/webhooks/acme/demo", "{}").status == 201
    assert post(config, "/webhooks/globex/demo", "{}").status == 201

    denied = post(config, "/webhooks/initech/demo", "{}")
    assert denied.status == 429
    assert error(denied) == "node_rate_limited"
    assert Plug.Conn.get_resp_header(denied, "retry-after") == ["1000"]
    assert_receive {:refused, :node_rate_limited}
    assert length(stored_ids(config.instance)) == 2
  end

  test "an address refused by per ip has not spent the node's budget" do
    config = start_edge(%{per_ip: %{rate: 0.001, burst: 1}, node: %{rate: 0.001, burst: 2}})

    assert post_from(config, {192, 0, 2, 1}).status == 201
    assert post_from(config, {192, 0, 2, 1}).status == 429
    assert post_from(config, {192, 0, 2, 1}).status == 429

    # One of the node's two tokens is left for somebody else.
    assert post_from(config, {192, 0, 2, 2}).status == 201
    assert error(post_from(config, {192, 0, 2, 3})) == "node_rate_limited"
  end

  test "per source bytes: a declared length is charged before the read, an undeclared one after it" do
    attach_refused()
    sources = Map.put(@demo, "chunked", @demo["demo"])
    config = start_edge(%{sources: %{default: %{bytes_per_second: 1_000}}}, sources)

    body = String.duplicate("x", 600)
    declared = [{"content-length", "600"}]

    assert post(config, "/webhooks/acme/demo", body, declared).status == 201

    denied = post(config, "/webhooks/acme/demo", body, declared)
    assert denied.status == 429
    assert error(denied) == "source_rate_limited"
    assert [_] = Plug.Conn.get_resp_header(denied, "retry-after")
    assert_receive {:refused, :source_rate_limited}

    # Another source has its own bucket; no content-length means the bytes are
    # charged once they have been read.
    assert post(config, "/webhooks/acme/chunked", body).status == 201
    chunked = post(config, "/webhooks/acme/chunked", body)
    assert chunked.status == 429
    assert error(chunked) == "source_rate_limited"

    assert length(stored_ids(config.instance)) == 2
  end

  test "per source bytes: a body bigger than the bucket is admitted into a full one, not never" do
    config = start_edge(%{sources: %{default: %{bytes_per_second: 100, burst_bytes: 100}}})

    body = String.duplicate("x", 5_000)
    declared = [{"content-length", "5000"}]

    assert post(config, "/webhooks/acme/demo", body, declared).status == 201
    assert post(config, "/webhooks/acme/demo", body, declared).status == 429
  end

  test "the source ceiling can be switched off" do
    config = start_edge(%{sources: %{default: nil}})
    body = String.duplicate("x", 600)

    assert for(_ <- 1..3, do: post(config, "/webhooks/acme/demo", body).status) ==
             [201, 201, 201]
  end

  test "tenant bytes: bytes_per_second is a quota charged after verification, with the hook" do
    config =
      start_edge(%{
        tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, bytes_per_second: 1_000}}
      })

    :telemetry.attach(
      "bytes-rejected",
      [:ankusa, :rate_limit, :rejected],
      fn _event, _measurements, meta, pid -> send(pid, {:rejected, meta.tenant_id}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("bytes-rejected") end)

    body = String.duplicate("x", 600)
    assert post(config, "/webhooks/acme/demo", body).status == 201

    denied = post(config, "/webhooks/acme/demo", body)
    assert denied.status == 429
    assert error(denied) == "rate_limited"
    assert [_] = Plug.Conn.get_resp_header(denied, "retry-after")
    assert_receive {:rejected, "acme"}
    assert length(stored_ids(config.instance)) == 1

    # Another tenant's bytes are its own.
    assert post(config, "/webhooks/globex/demo", body).status == 201
    assert post(config, "/webhooks/globex/demo", body).status == 201
  end

  test "tenant bytes: a forged request spends none of the tenant's bytes" do
    sources = %{
      "signed" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
        on_verify_failure: :reject
      ]
    }

    config =
      start_edge(
        %{tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, bytes_per_second: 1_000}}},
        sources
      )

    body = String.duplicate("x", 900)

    forged = [
      {"webhook-id", "msg_forged"},
      {"webhook-timestamp", to_string(System.system_time(:second))},
      {"webhook-signature", "v1,deadbeef"}
    ]

    for _ <- 1..3, do: assert(post(config, "/webhooks/acme/signed", body, forged).status == 401)

    headers = standard_webhooks_headers("msg_1", body, @secret)
    assert post(config, "/webhooks/acme/signed", body, headers).status == 201
  end

  test "tenant body cap: a tenant's max_body_bytes is 413, before the read when declared" do
    attach_refused()

    config =
      start_edge(
        %{tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, max_body_bytes: 16}}},
        @demo,
        port: free_port()
      )

    big = String.duplicate("x", 100)

    # No declared length: the read itself stops at the tenant's cap.
    capped = post(config, "/webhooks/acme/demo", big)
    assert capped.status == 413
    assert JSON.decode!(capped.resp_body) == %{"error" => "payload_too_large", "limit" => 16}
    assert post(config, "/webhooks/acme/demo", "{}").status == 201

    # Another tenant is held to the instance's limit alone.
    assert post(config, "/webhooks/globex/demo", big).status == 201

    # Declared: refused on the header, so the body that never arrives is not waited for.
    assert {:ok, "HTTP/1.1 413" <> _} = raw_post(config.port, "/webhooks/acme/demo", 100, "x")
    assert_receive {:refused, :payload_too_large}

    assert length(stored_ids(config.instance)) == 2
  end

  test "tenant body cap: a refused body spends none of the pre-read budgets" do
    config =
      start_edge(
        %{
          node: %{rate: 0.001, burst: 1},
          tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, max_body_bytes: 16}}
        },
        @demo
      )

    declared = [{"content-length", "100"}]
    body = String.duplicate("x", 100)

    assert post(config, "/webhooks/acme/demo", body, declared).status == 413
    assert post(config, "/webhooks/acme/demo", body, declared).status == 413
    assert post(config, "/webhooks/globex/demo", "{}").status == 201
  end

  test "tenant overload isolates: a tenant past its queue share is 429 while another is 201" do
    attach_ingest_outcomes()

    config =
      start_edge(
        %{tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, max_queue: 2}}},
        @demo,
        batcher: %{partitions: 1, max_batch: 1, max_delay_ms: 0}
      )

    inst = config.instance
    writer = Ankusa.whereis(inst, :queue_writer)
    batcher = Ankusa.whereis(inst, {:batcher, 0})

    # Nothing commits while the writer is stuck, so what is admitted is held.
    :ok = :sys.suspend(writer)
    acme = for _ <- 1..2, do: Task.async(fn -> post(config, "/webhooks/acme/demo", "{}") end)
    wait_until(fn -> held_by(batcher) == 2 end)

    # Acme holds its whole share: its own 429, not the node's 503.
    over = post(config, "/webhooks/acme/demo", "{}")
    assert over.status == 429
    assert error(over) == "tenant_overload"
    assert Plug.Conn.get_resp_header(over, "retry-after") == ["1"]
    assert_receive {:outcome, :tenant_overload}

    # Globex is not in acme's queue share: it gets in behind it.
    globex = Task.async(fn -> post(config, "/webhooks/globex/demo", "{}") end)
    wait_until(fn -> held_by(batcher) == 3 end)

    :ok = :sys.resume(writer)
    assert Enum.map(Task.await_many(acme ++ [globex], 30_000), & &1.status) == [201, 201, 201]

    # What was committed gave its share back; the 429 was never stored.
    assert post(config, "/webhooks/acme/demo", "{}").status == 201
    assert length(stored_ids(inst)) == 4
  end

  test "tenant overload isolates: max_queue_bytes counts bodies, and a lone big hook still gets in" do
    config =
      start_edge(
        %{tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, max_queue_bytes: 1_000}}},
        @demo,
        batcher: %{partitions: 1, max_batch: 1, max_delay_ms: 0}
      )

    inst = config.instance
    writer = Ankusa.whereis(inst, :queue_writer)
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    :ok = :sys.suspend(writer)

    # Bigger than the share on its own, and the tenant holds nothing else.
    big = String.duplicate("x", 5_000)
    first = Task.async(fn -> post(config, "/webhooks/acme/demo", big) end)
    wait_until(fn -> held_by(batcher) == 1 end)

    assert error(post(config, "/webhooks/acme/demo", "{}")) == "tenant_overload"

    :ok = :sys.resume(writer)
    assert Task.await(first, 30_000).status == 201
    assert post(config, "/webhooks/acme/demo", "{}").status == 201
  end

  test "a tenant over its queue share does not turn into the node's load shed" do
    config =
      start_edge(
        %{tenants: %{"acme" => %{rate: 1_000_000, burst: 1_000_000, max_queue: 1}}},
        @demo,
        batcher: %{partitions: 1, max_batch: 1, max_delay_ms: 0, max_queue: 100}
      )

    inst = config.instance
    writer = Ankusa.whereis(inst, :queue_writer)
    batcher = Ankusa.whereis(inst, {:batcher, 0})
    :ok = :sys.suspend(writer)

    held = Task.async(fn -> post(config, "/webhooks/acme/demo", "{}") end)
    wait_until(fn -> held_by(batcher) == 1 end)

    statuses = for _ <- 1..20, do: post(config, "/webhooks/acme/demo", "{}").status
    assert Enum.uniq(statuses) == [429]

    :ok = :sys.resume(writer)
    assert Task.await(held, 30_000).status == 201
  end

  defp attach_ingest_outcomes do
    :telemetry.attach(
      "admission-outcomes",
      [:ankusa, :ingest, :stop],
      fn _event, _measurements, meta, pid -> send(pid, {:outcome, meta.outcome}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("admission-outcomes") end)
  end

  test "queue shares: counted per tenant, refused past the limit, given back, never negative" do
    config =
      start_edge(%{
        tenants: %{
          "acme" => %{rate: 1, burst: 1, max_queue: 2},
          "bulk" => %{rate: 1, burst: 1, max_queue_bytes: 100}
        }
      })

    inst = config.instance

    assert {:ok, first} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:ok, second} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:error, {:tenant_overload, 1_000}} = RateLimiter.acquire_queue(inst, "acme", 10)

    # The refusal counted nothing: one release makes room for exactly one more.
    assert :ok = RateLimiter.release_queue(inst, first)
    assert {:ok, third} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:error, {:tenant_overload, _}} = RateLimiter.acquire_queue(inst, "acme", 10)

    # Everything given back, and then some: a counter never goes below zero, so a
    # stray release (a limiter that restarted under in-flight hooks) cannot
    # grant the tenant more than its share afterwards.
    assert :ok = RateLimiter.release_queue(inst, second)
    assert :ok = RateLimiter.release_queue(inst, third)
    assert :ok = RateLimiter.release_queue(inst, first)
    assert {:ok, _} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:ok, _} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:error, {:tenant_overload, _}} = RateLimiter.acquire_queue(inst, "acme", 10)

    # A tenant with no queue limit of its own counts nothing at all.
    assert {:ok, nil} = RateLimiter.acquire_queue(inst, "globex", 10)
    assert :ok = RateLimiter.release_queue(inst, nil)

    # Bytes: a lone hook over the share is admitted; a second is not.
    assert {:ok, lone} = RateLimiter.acquire_queue(inst, "bulk", 500)
    assert {:error, {:tenant_overload, _}} = RateLimiter.acquire_queue(inst, "bulk", 10)
    assert :ok = RateLimiter.release_queue(inst, lone)
    assert {:ok, _} = RateLimiter.acquire_queue(inst, "bulk", 90)
    assert {:ok, _} = RateLimiter.acquire_queue(inst, "bulk", 10)
    assert {:error, {:tenant_overload, _}} = RateLimiter.acquire_queue(inst, "bulk", 1)
  end

  test "queue_held reads what the tenant's share counts, zeros without a row or a limiter" do
    config = start_edge(%{tenants: %{"acme" => %{rate: 1, burst: 1, max_queue: 5}}})
    inst = config.instance

    assert RateLimiter.queue_held(inst, "acme") == %{hooks: 0, bytes: 0}
    assert {:ok, first} = RateLimiter.acquire_queue(inst, "acme", 10)
    assert {:ok, second} = RateLimiter.acquire_queue(inst, "acme", 15)
    assert RateLimiter.queue_held(inst, "acme") == %{hooks: 2, bytes: 25}

    # A tenant with no queue limit of its own counts nothing, so it has no row.
    assert {:ok, nil} = RateLimiter.acquire_queue(inst, "globex", 10)
    assert RateLimiter.queue_held(inst, "globex") == %{hooks: 0, bytes: 0}

    assert :ok = RateLimiter.release_queue(inst, first)
    assert RateLimiter.queue_held(inst, "acme") == %{hooks: 1, bytes: 15}
    assert :ok = RateLimiter.release_queue(inst, second)
    assert RateLimiter.queue_held(inst, "acme") == %{hooks: 0, bytes: 0}

    assert RateLimiter.queue_held(:no_such_instance, "acme") == %{hooks: 0, bytes: 0}
  end

  test "concurrent queue charges never overshoot the share" do
    config =
      start_edge(%{tenants: %{"acme" => %{rate: 1, burst: 1, max_queue: 50}}})

    results =
      1..200
      |> Enum.map(fn _ ->
        Task.async(fn -> RateLimiter.acquire_queue(config.instance, "acme", 1) end)
      end)
      |> Task.await_many(5_000)

    assert Enum.count(results, &match?({:ok, _}, &1)) == 50
    assert Enum.count(results, &match?({:error, {:tenant_overload, _}}, &1)) == 150
  end

  test "an override carries the optional keys, replaces the limit whole, and survives a restart" do
    config = test_config(rate_limits: %{tenants: %{"acme" => %{rate: 1, burst: 1, max_queue: 5}}})
    put_config(config)
    start_store!(config)

    {:ok, pid} = start_limiter(config)
    inst = config.instance

    assert RateLimiter.body_limit(inst, "acme") == nil

    attrs = %{
      "rate" => 5,
      "burst" => 5,
      "bytes_per_second" => 1_000,
      "burst_bytes" => 2_000,
      "max_body_bytes" => 1_000,
      "max_queue" => 3,
      "max_queue_bytes" => 4_000
    }

    assert {:ok, limit} = RateLimiter.put_override(inst, "acme", attrs)
    assert limit.max_queue == 3 and limit.max_body_bytes == 1_000
    assert RateLimiter.body_limit(inst, "acme") == 1_000

    GenServer.stop(pid)
    stop_supervised!({Ankusa.Store, inst})
    start_store!(config)
    {:ok, _pid} = start_limiter(config)

    assert {^limit, :override} = RateLimiter.effective(inst, "acme")

    # The override replaced the tenant's limit whole: the config's max_queue is gone.
    assert RateLimiter.delete_override(inst, "acme") == :ok
    assert {%{max_queue: 5}, :config} = RateLimiter.effective(inst, "acme")
  end

  test "an override with a bad optional key is refused with the parser's message" do
    config = start_edge(%{})
    inst = config.instance
    base = %{"rate" => 1, "burst" => 1}

    for {extra, message} <- [
          {%{"max_queue" => 0}, "max_queue must be an integer of at least 1, got 0"},
          {%{"max_queue_bytes" => "big"},
           "max_queue_bytes must be an integer of at least 1, got \"big\""},
          {%{"bytes_per_second" => -1},
           "bytes_per_second must be a number greater than 0, got -1"},
          {%{"burst_bytes" => 10}, "burst_bytes needs bytes_per_second"},
          {%{"max_body_bytes" => 8_000_001},
           "max_body_bytes must be an integer of at least 1 and at most the instance's " <>
             "max_body_bytes (8000000), got 8000001"},
          {%{"per" => 1}, "unknown field \"per\""}
        ] do
      assert {:error, :invalid, ^message} =
               RateLimiter.put_override(inst, "acme", Map.merge(base, extra))
    end
  end

  # ── CP-2: limits at scale (ADR 0007 §8) ─────────────────────────────────────

  defp audit_rows(inst) do
    {:ok, %{entries: entries}} = Ankusa.Audit.list(inst, limit: 1_000)
    entries
  end

  test "a put of the override in force writes nothing and leaves a drained bucket drained" do
    config = start_edge(%{})
    inst = config.instance
    attrs = %{"rate" => 0.001, "burst" => 1}

    assert {:ok, limit} = RateLimiter.put_override(inst, "acme", attrs)
    assert RateLimiter.hit(inst, "acme") == :ok
    assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "acme")
    rows = audit_rows(inst)

    assert {:ok, ^limit} = RateLimiter.put_override(inst, "acme", attrs)
    assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "acme")
    assert audit_rows(inst) == rows

    # A changed limit is a write, and resets the bucket.
    assert {:ok, _} = RateLimiter.put_override(inst, "acme", %{"rate" => 0.001, "burst" => 2})
    assert RateLimiter.hit(inst, "acme") == :ok
    assert length(audit_rows(inst)) == length(rows) + 1
  end

  test "page/4 merges the overrides with the config's tenants in name order, a page at a time" do
    config =
      start_edge(%{tenants: %{"bravo" => %{rate: 1, burst: 1}, "delta" => %{rate: 2, burst: 2}}})

    inst = config.instance

    for tenant <- ["alpha", "charlie", "delta", "echo"],
        do:
          assert({:ok, _} = RateLimiter.put_override(inst, tenant, %{"rate" => 3, "burst" => 3}))

    walk = fn walk, cursor, acc ->
      %{tenants: page, next: next} = RateLimiter.page(inst, cursor, 2)
      assert length(page) <= 2
      if next, do: walk.(walk, next, acc ++ page), else: acc ++ page
    end

    assert Enum.map(walk.(walk, nil, []), fn {tenant, _limit, source} -> {tenant, source} end) ==
             [
               {"alpha", :override},
               {"bravo", :config},
               {"charlie", :override},
               {"delta", :override},
               {"echo", :override}
             ]

    assert %{default: @open, next: "bravo"} = RateLimiter.page(inst, nil, 2)
    assert %{next: nil} = RateLimiter.page(inst, "charlie", 2)

    # Limited to some tenants: those that have a limit, in name order, paged.
    assert %{tenants: [{"bravo", _, :config}, {"echo", _, :override}], next: nil} =
             RateLimiter.page(inst, nil, 5, ["echo", "bravo", "nobody", "bravo"])

    assert %{tenants: [{"bravo", _, :config}], next: "bravo"} =
             RateLimiter.page(inst, nil, 1, ["echo", "bravo"])

    # A cursor naming a tenant that is gone pages on from its place.
    assert RateLimiter.delete_override(inst, "charlie") == :ok
    assert %{tenants: [{"delta", %{rate: 3}, :override}]} = RateLimiter.page(inst, "charlie", 1)

    stop_supervised!({Ankusa.Instance, inst})
    start_supervised!({Ankusa.Instance, config})

    assert Enum.map(RateLimiter.page(inst, nil, 10).tenants, &elem(&1, 0)) ==
             ["alpha", "bravo", "delta", "echo"]
  end

  test "put_overrides/3 writes the changed tenants in one audited batch, all or nothing" do
    config = start_edge(%{})
    inst = config.instance
    slow = %{"rate" => 0.001, "burst" => 1}

    for tenant <- ["gone", "same", "acme"],
        do: assert({:ok, _} = RateLimiter.put_override(inst, tenant, slow))

    for tenant <- ["same", "acme"] do
      assert RateLimiter.hit(inst, tenant) == :ok
      assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, tenant)
    end

    rows = length(audit_rows(inst))
    quota = %{"period" => "day", "hooks" => 3}

    entries = [
      {"same", slow},
      {"acme", %{"rate" => 0.001, "burst" => 2, "quota" => quota}},
      {"gone", nil},
      {"never", nil}
    ]

    assert RateLimiter.put_overrides(inst, entries) ==
             {:ok, %{put: 1, deleted: 1, unchanged: 2}}

    assert [%{action: "rate_limit.bulk", tenant: nil, detail: detail} | _] = audit_rows(inst)

    assert detail == %{
             "put" => 1,
             "deleted" => 1,
             "tenants" => %{"put" => ["acme"], "deleted" => ["gone"]}
           }

    assert length(audit_rows(inst)) == rows + 1

    # The changed tenant's bucket was reset, the unchanged one's was not.
    assert RateLimiter.hit(inst, "acme") == :ok
    assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "same")
    assert RateLimiter.effective(inst, "gone") == {@open, :default}

    assert stored_json(config, Ankusa.Store.Keys.rate_limit("acme")) ==
             %{"rate" => 0.001, "burst" => 2}

    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{"quota" => quota}
    assert stored_json(config, Ankusa.Store.Keys.rate_limit("gone")) == :not_found

    # The same entries again change nothing and write nothing.
    assert RateLimiter.put_overrides(inst, entries) ==
             {:ok, %{put: 0, deleted: 0, unchanged: 4}}

    # One bad entry fails the call, named, with nothing applied.
    good = %{"rate" => 1, "burst" => 1}

    assert RateLimiter.put_overrides(inst, [
             {"ccc", good},
             {"bbb", %{"rate" => 0, "burst" => 1}},
             {"aaa", good}
           ]) == {:error, :invalid, "bbb", "rate must be a number greater than 0, got 0"}

    assert RateLimiter.effective(inst, "aaa") == {@open, :default}
    assert RateLimiter.effective(inst, "ccc") == {@open, :default}

    assert RateLimiter.put_overrides(inst, [{"x", nil}, {"x", good}]) ==
             {:error, :invalid, "x", "tenant appears more than once"}

    assert RateLimiter.put_overrides(inst, for(i <- 1..1001, do: {"t#{i}", nil})) ==
             {:error, :invalid, nil, "at most 1000 tenants per call"}

    assert length(audit_rows(inst)) == rows + 1
  end

  # ── QUO-2: a period quota on a configured limit (ADR 0007 §1, §2, §4) ───────

  @day_quota %{rate: 1_000_000, burst: 1_000_000, quota: %{period: :day, hooks: 3}}

  defp usage(config, tenant, quota \\ %{period: :day}),
    do: Quota.usage(config.instance, tenant, quota)

  defp retry_after_seconds(conn) do
    [value] = Plug.Conn.get_resp_header(conn, "retry-after")
    String.to_integer(value)
  end

  test "quota: past the quota is 429 quota_exceeded with Retry-After, stores nothing, and leaves other tenants alone" do
    config = start_edge(%{default: @day_quota})

    :telemetry.attach(
      "quota-exceeded",
      [:ankusa, :quota, :exceeded],
      fn _event, measurements, meta, pid -> send(pid, {:quota_exceeded, measurements, meta}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("quota-exceeded") end)

    conns = for _ <- 1..5, do: post(config, "/webhooks/acme/demo", "{}")
    assert Enum.map(conns, & &1.status) == [201, 201, 201, 429, 429]

    for conn <- Enum.drop(conns, 3) do
      assert JSON.decode!(conn.resp_body) == %{"error" => "quota_exceeded"}
      # The day's end, a day at most, plus the tenant's spread of up to 899 s.
      assert retry_after_seconds(conn) in 1..87_299
    end

    for _ <- 1..2 do
      assert_receive {:quota_exceeded, %{},
                      %{tenant_id: "acme", source_id: "demo", action: :rejected}}
    end

    refute_receive {:quota_exceeded, _, _}
    assert length(stored_ids(config.instance)) == 3
    assert usage(config, "acme").hooks == 3

    # Another tenant on the same default has a count of its own.
    assert post(config, "/webhooks/globex/demo", "{}").status == 201
  end

  test "quota: a byte quota counts body bytes" do
    config =
      start_edge(%{
        tenants: %{
          "bytes-co" => %{rate: 1_000_000, burst: 1_000_000, quota: %{period: :day, bytes: 10}}
        }
      })

    assert post(config, "/webhooks/bytes-co/demo", "123456").status == 201
    over = post(config, "/webhooks/bytes-co/demo", "123456")
    assert over.status == 429
    assert error(over) == "quota_exceeded"
    assert usage(config, "bytes-co").bytes == 6
  end

  test "quota: a forged hook spends none of the quota" do
    sources = %{
      "signed" => [
        verifier: {Ankusa.Verifier.Hmac, scheme: :standard_webhooks, secret: @secret},
        on_verify_failure: :reject
      ]
    }

    config = start_edge(%{default: @day_quota}, sources)
    body = ~s({"event":"real"})

    assert post(
             config,
             "/webhooks/acme/signed",
             body,
             standard_webhooks_headers("msg_1", body, @secret)
           ).status == 201

    forged = [
      {"webhook-id", "msg_forged"},
      {"webhook-timestamp", to_string(System.system_time(:second))},
      {"webhook-signature", "v1,deadbeef"}
    ]

    assert post(config, "/webhooks/acme/signed", body, forged).status == 401
    assert usage(config, "acme").hooks == 1
  end

  test "quota: a duplicate the writer found is given back" do
    sources = %{
      "deduped" => [
        verifier: {Ankusa.Verifier.None, []},
        trust_url_tenant: true,
        dedupe: %{header: "x-event-id"}
      ]
    }

    config = start_edge(%{default: @day_quota}, sources)
    headers = [{"x-event-id", "evt-1"}]

    first = post(config, "/webhooks/acme/deduped", "{}", headers)
    again = post(config, "/webhooks/acme/deduped", "{}", headers)

    assert first.status == 201
    assert again.status == 201
    assert %{"duplicate" => true} = JSON.decode!(again.resp_body)
    assert usage(config, "acme").hooks == 1
  end

  test "quota: a hook whose commit fails is given back" do
    config =
      start_edge(
        %{
          tenants: %{
            "acme" => %{
              rate: 1_000_000,
              burst: 1_000_000,
              max_queue: 1,
              quota: %{period: :day, hooks: 10}
            }
          }
        },
        @demo,
        batcher: %{partitions: 1, max_batch: 1, max_delay_ms: 0}
      )

    inst = config.instance
    writer = Ankusa.whereis(inst, :queue_writer)
    batcher = Ankusa.whereis(inst, {:batcher, 0})

    :ok = :sys.suspend(writer)
    held = Task.async(fn -> post(config, "/webhooks/acme/demo", "{}") end)
    wait_until(fn -> held_by(batcher) == 1 end)

    # Charged to the quota, then refused by the queue share: the charge is
    # given back with the refusal.
    over = post(config, "/webhooks/acme/demo", "{}")
    assert over.status == 429
    assert error(over) == "tenant_overload"
    assert usage(config, "acme").hooks == 1

    :ok = :sys.resume(writer)
    assert Task.await(held, 30_000).status == 201
    assert usage(config, "acme").hooks == 1
  end

  test "quota: the count survives a restart" do
    config = start_edge(%{default: @day_quota})

    assert statuses(config, "acme", "demo", 3) == [201, 201, 201]

    stop_supervised!({Ankusa.Instance, config.instance})
    start_supervised!({Ankusa.Instance, config})

    assert usage(config, "acme").hooks == 3
    assert post(config, "/webhooks/acme/demo", "{}").status == 429
  end

  test "quota: Ingest.ingest/2 itself returns the refusal" do
    config =
      start_edge(%{
        tenants: %{"acme" => %{rate: 1, burst: 1_000, quota: %{period: :manual, hooks: 1}}}
      })

    req = Map.put(request("demo", "{}"), :tenant_id, "acme")

    assert {:ok, _env} = Ingest.ingest(config.instance, req)
    # A manual quota has no window to wait for: an hour.
    assert {:error, {:quota_exceeded, 3_600_000}} = Ingest.ingest(config.instance, req)
  end

  test "quota: a config limit's quota is checked at boot with ADR 0007's messages" do
    limit = &%{rate: 1, burst: 1, quota: &1}

    for {rate_limits, message} <- [
          {%{default: limit.(%{period: :week, hooks: 3})},
           "rate_limits.default.quota.period must be one of day, month, manual, got :week"},
          {%{tenants: %{"acme" => limit.(period: :day)}},
           "rate_limits.tenants.acme.quota must be a map, got [period: :day]"},
          {%{default: limit.(%{period: :day, hooks: 3, per: :day})},
           "rate_limits.default.quota: unknown field \"per\""},
          {%{default: limit.(%{period: :day, hooks: 3, on_exceed: :hold})},
           "rate_limits.default.quota.on_exceed must be one of reject, quarantine, got :hold"},
          {%{tenants: %{"acme" => limit.(%{period: :day, hooks: 3, on_exceed: "quarantine"})}},
           "rate_limits.tenants.acme.quota.on_exceed must be one of reject, quarantine, " <>
             "got \"quarantine\""},
          {%{default: limit.(%{hooks: 3})},
           "rate_limits.default.quota.period must be one of day, month, manual, got nil"},
          {%{default: limit.(%{period: "day", hooks: 3})},
           "rate_limits.default.quota.period must be one of day, month, manual, got \"day\""},
          {%{default: limit.(%{period: :month})},
           "rate_limits.default.quota needs at least one of hooks and bytes"},
          {%{default: limit.(%{period: :day, hooks: 0})},
           "rate_limits.default.quota.hooks must be an integer of at least 1, got 0"},
          {%{tenants: %{"acme" => limit.(%{period: :manual, bytes: 1.5})}},
           "rate_limits.tenants.acme.quota.bytes must be an integer of at least 1, got 1.5"},
          {%{default: limit.(%{period: :day, hooks: 3, warn_percent: 0})},
           "rate_limits.default.quota.warn_percent must be an integer from 1 to 99, got 0"},
          {%{tenants: %{"acme" => limit.(%{period: :day, hooks: 3, warn_percent: 100})}},
           "rate_limits.tenants.acme.quota.warn_percent must be an integer from 1 to 99, got 100"}
        ] do
      error =
        assert_raise ArgumentError, fn ->
          RateLimiter.validate_config!(Ankusa.Config.new(rate_limits: rate_limits))
        end

      assert error.message == message
    end

    assert :ok =
             RateLimiter.validate_config!(
               Ankusa.Config.new(
                 rate_limits: %{
                   default:
                     limit.(%{period: :month, hooks: 100, bytes: 1_000, on_exceed: :reject}),
                   tenants: %{
                     "acme" => limit.(%{period: :manual, bytes: 10, warn_percent: 1}),
                     "globex" =>
                       limit.(%{period: :day, hooks: 1, on_exceed: :quarantine, warn_percent: 99})
                   }
                 }
               )
             )
  end

  test "quota: a quota boots under rate_limits.scope: fleet" do
    config =
      Ankusa.Config.new(
        fleet: %{store: {Ankusa.Edge.RateLimitTest, []}},
        rate_limits: %{scope: :fleet, default: @day_quota}
      )

    assert :ok = RateLimiter.validate_config!(config)
  end

  # ── QUO-3: a quota on an override (ADR 0007 §1, §7) ─────────────────────────

  # The keys 0.8's `parse_limit/2` accepts in `r:<tenant>`, frozen: any other
  # key there makes a rolled-back node drop the whole override.
  @rate_keys_0_8 ~w(rate burst bytes_per_second burst_bytes max_body_bytes max_queue max_queue_bytes)

  @json_quota %{"period" => "day", "hooks" => 3}

  defp stored_json(config, key) do
    case Ankusa.Store.get(config.instance, :default, key) do
      {:ok, value} -> JSON.decode!(value)
      :not_found -> :not_found
    end
  end

  test "quota: an override carries one, enforced at ingest, and both survive a restart" do
    config = start_edge(%{})
    inst = config.instance

    assert {:ok, %{rate: 1_000_000, burst: 1_000_000, quota: %{period: :day, hooks: 3}} = limit} =
             RateLimiter.put_override(inst, "acme", %{
               "rate" => 1_000_000,
               "burst" => 1_000_000,
               "quota" => @json_quota
             })

    assert statuses(config, "acme", "demo", 5) == [201, 201, 201, 429, 429]
    assert statuses(config, "globex", "demo", 1) == [201]

    stop_supervised!({Ankusa.Instance, inst})
    start_supervised!({Ankusa.Instance, config})

    assert RateLimiter.effective(inst, "acme") == {limit, :override}
    assert post(config, "/webhooks/acme/demo", "{}").status == 429
  end

  test "quota: an override's r: row keeps 0.8's rate keys, its quota is the p: row, and a delete removes both" do
    config = start_edge(%{})
    inst = config.instance

    attrs = %{
      "rate" => 5,
      "burst" => 5,
      "bytes_per_second" => 1_000,
      "burst_bytes" => 2_000,
      "max_body_bytes" => 1_000,
      "max_queue" => 3,
      "max_queue_bytes" => 4_000,
      "quota" => @json_quota
    }

    assert {:ok, _} = RateLimiter.put_override(inst, "acme", attrs)

    rate_row = stored_json(config, Ankusa.Store.Keys.rate_limit("acme"))
    assert Enum.sort(Map.keys(rate_row)) == Enum.sort(@rate_keys_0_8)
    assert rate_row == Map.delete(attrs, "quota")

    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{
             "quota" => @json_quota
           }

    # A limit without a quota has no p: row.
    assert {:ok, _} = RateLimiter.put_override(inst, "acme", %{"rate" => 5, "burst" => 5})
    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == :not_found

    assert {:ok, _} = RateLimiter.put_override(inst, "acme", attrs)
    assert RateLimiter.delete_override(inst, "acme") == :ok
    assert stored_json(config, Ankusa.Store.Keys.rate_limit("acme")) == :not_found
    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == :not_found
  end

  test "quota: a p: row without an r: row is skipped at boot, and one of later keys only is not an override" do
    config = test_config()
    put_config(config)
    inst = config.instance
    start_store!(config)

    :ok =
      Ankusa.Store.write(
        inst,
        [
          {:put, :default, Ankusa.Store.Keys.tenant_policy("acme"),
           JSON.encode!(%{"quota" => @json_quota})},
          {:put, :default, Ankusa.Store.Keys.tenant_policy("globex"),
           JSON.encode!(%{"later_key" => %{"mode" => "reject"}})}
        ],
        sync: true
      )

    log = ExUnit.CaptureLog.capture_log(fn -> start_limiter(config) end)

    assert log =~
             ~s(skipping persisted quota for tenant "acme": it has no rate-limit override)

    refute log =~ "globex"
    assert RateLimiter.effective(inst, "acme") == {nil, :none}
    assert RateLimiter.effective(inst, "globex") == {nil, :none}
  end

  test "quota: a stored quota this release cannot take is skipped, and the rate keys still apply" do
    config = test_config()
    put_config(config)
    inst = config.instance
    start_store!(config)

    :ok =
      Ankusa.Store.write(
        inst,
        [
          {:put, :default, Ankusa.Store.Keys.rate_limit("acme"),
           JSON.encode!(%{"rate" => 5, "burst" => 5})},
          {:put, :default, Ankusa.Store.Keys.tenant_policy("acme"),
           JSON.encode!(%{"quota" => %{"period" => "week", "hooks" => 3}})}
        ],
        sync: true
      )

    log = ExUnit.CaptureLog.capture_log(fn -> start_limiter(config) end)

    assert log =~
             ~s(skipping persisted quota for tenant "acme": ) <>
               ~s(quota.period must be one of day, month, manual, got "week")

    assert RateLimiter.effective(inst, "acme") == {%{rate: 5, burst: 5}, :override}
  end

  test "quota: a bad quota in an override is refused with ADR 0007's messages" do
    config = start_edge(%{})
    base = %{"rate" => 1, "burst" => 1}

    for {quota, message} <- [
          {%{"period" => "week", "hooks" => 3},
           ~s(quota.period must be one of day, month, manual, got "week")},
          {[1], "quota must be a map, got [1]"},
          {%{"period" => "day", "hooks" => 3, "per" => "day"}, ~s(quota: unknown field "per")},
          {%{"period" => "day", "hooks" => 3, "on_exceed" => "hold"},
           ~s(quota.on_exceed must be one of reject, quarantine, got "hold")},
          {%{"period" => "day", "hooks" => 3, "on_exceed" => 1},
           "quota.on_exceed must be one of reject, quarantine, got 1"},
          {%{"hooks" => 3}, "quota.period must be one of day, month, manual, got nil"},
          {%{"period" => "day"}, "quota needs at least one of hooks and bytes"},
          {%{"period" => "day", "hooks" => 0},
           "quota.hooks must be an integer of at least 1, got 0"},
          {%{"period" => "month", "bytes" => 1.5},
           "quota.bytes must be an integer of at least 1, got 1.5"},
          {%{"period" => "day", "hooks" => 3, "warn_percent" => 100},
           "quota.warn_percent must be an integer from 1 to 99, got 100"},
          {%{"period" => "day", "hooks" => 3, "warn_percent" => "80"},
           ~s(quota.warn_percent must be an integer from 1 to 99, got "80")}
        ] do
      assert {:error, :invalid, ^message} =
               RateLimiter.put_override(config.instance, "acme", Map.put(base, "quota", quota))
    end

    assert RateLimiter.effective(config.instance, "acme") == {@open, :default}
  end

  test "quota: an override's warn_percent is kept in the p: row and survives a restart" do
    config = start_edge(%{})
    quota = %{"period" => "day", "hooks" => 10, "warn_percent" => 50}

    assert {:ok, %{quota: %{period: :day, hooks: 10, warn_percent: 50}}} =
             RateLimiter.put_override(config.instance, "acme", %{
               "rate" => 1,
               "burst" => 1,
               "quota" => quota
             })

    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{"quota" => quota}

    stop_supervised!({Ankusa.Instance, config.instance})
    start_supervised!({Ankusa.Instance, config})

    assert {%{quota: %{period: :day, hooks: 10, warn_percent: 50}}, :override} =
             RateLimiter.effective(config.instance, "acme")
  end

  test "quota: under rate_limits.scope: fleet an override takes one, and fleet_quota/3 is its charge" do
    # The limiter alone: `fleet_quota/3` reads the effective limit and builds
    # what the fleet store is sent, and the store this config names is not one.
    config =
      test_config(
        fleet: %{store: {Ankusa.Edge.RateLimitTest, []}},
        rate_limits: %{scope: :fleet}
      )

    put_config(config)
    start_store!(config)
    start_limiter(config)
    inst = config.instance

    assert RateLimiter.fleet_quota(inst, "acme", 7) == nil

    month = %{"period" => "month", "bytes" => 100, "warn_percent" => 50}

    for {tenant, quota} <- [{"acme", @json_quota}, {"globex", month}, {"initech", manual()}] do
      assert {:ok, %{quota: _}} =
               RateLimiter.put_override(inst, tenant, %{
                 "rate" => 1,
                 "burst" => 1,
                 "quota" => quota
               })
    end

    now = System.system_time(:millisecond)

    assert {%{tenant: "acme", window: day, hooks: 3, bytes: nil, size: 7} = charge,
            %{period: :day, hooks: 3}} = RateLimiter.fleet_quota(inst, "acme", 7)

    assert day == "d#{div(now, 86_400_000)}"
    assert %{ttl_ms: 172_800_000, warn_percent: 80, lease_ms: 30_000} = charge

    assert {%{window: "m" <> _, hooks: nil, bytes: 100, ttl_ms: 2_764_800_000, warn_percent: 50},
            _quota} = RateLimiter.fleet_quota(inst, "globex", 0)

    assert {%{window: "manual", ttl_ms: nil}, %{period: :manual}} =
             RateLimiter.fleet_quota(inst, "initech", 0)
  end

  defp manual, do: %{"period" => "manual", "hooks" => 10}

  # ── HLD-6: past the quota, refuse or hold (ADR 0007 §1, §4, §5) ─────────────

  @hold_quota %{period: :day, hooks: 3, on_exceed: :quarantine}

  defp quota_actions do
    receive do
      {:quota_exceeded, %{}, %{action: action}} -> [action | quota_actions()]
    after
      0 -> []
    end
  end

  defp attach_quota_exceeded do
    :telemetry.attach(
      "quota-exceeded",
      [:ankusa, :quota, :exceeded],
      fn _event, measurements, meta, pid -> send(pid, {:quota_exceeded, measurements, meta}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach("quota-exceeded") end)
  end

  test "quota: on_exceed: quarantine holds a hook past the quota in the tenant's share and answers 202" do
    config =
      start_edge(%{
        tenants: %{
          "acme" => %{
            rate: 1_000_000,
            burst: 1_000_000,
            quota: @hold_quota,
            hold: %{max_hooks: 2}
          },
          "globex" => @day_quota
        }
      })

    inst = config.instance
    attach_quota_exceeded()

    conns = for _ <- 1..6, do: post(config, "/webhooks/acme/demo", "{}")
    assert Enum.map(conns, & &1.status) == [201, 201, 201, 202, 202, 429]

    for conn <- conns |> Enum.drop(3) |> Enum.take(2) do
      assert JSON.decode!(conn.resp_body) == %{
               "status" => "quarantined",
               "reason" => "quota_exceeded"
             }
    end

    # The share is full: the quota's own wait, as a rejected hook gets.
    refused = List.last(conns)
    assert JSON.decode!(refused.resp_body) == %{"error" => "quota_exceeded"}
    assert retry_after_seconds(refused) in 1..87_299

    assert quota_actions() == [:quarantined, :quarantined, :hold_full]
    assert length(stored_ids(inst)) == 3
    assert %{hooks: 2} = Ankusa.Edge.Hold.held(inst, "acme")
    # A held hook is not counted: a release charges nothing either.
    assert usage(config, "acme").hooks == 3

    # A tenant on `reject` beside it still gets 429s and holds nothing.
    assert statuses(config, "globex", "demo", 5) == [201, 201, 201, 429, 429]
    assert Ankusa.Edge.Hold.held(inst, "globex") == %{hooks: 0, bytes: 0}
  end

  test "quota: a hold its tenant's write bucket refuses is 429 quota_exceeded with the bucket's Retry-After" do
    hold_limit = %{
      rate: 1_000_000,
      burst: 1_000_000,
      quota: %{@hold_quota | hooks: 1},
      hold: %{rate: 0.001, burst: 1}
    }

    config = start_edge(%{tenants: %{"acme" => hold_limit}})
    attach_quota_exceeded()

    conns = for _ <- 1..3, do: post(config, "/webhooks/acme/demo", "{}")
    assert Enum.map(conns, & &1.status) == [201, 202, 429]

    limited = List.last(conns)
    assert JSON.decode!(limited.resp_body) == %{"error" => "quota_exceeded"}
    # One hold every 1 000 s: the bucket's wait, not the day's.
    assert retry_after_seconds(limited) in 999..1_000
    assert quota_actions() == [:quarantined, :hold_limited]
    assert %{hooks: 1} = Ankusa.Edge.Hold.held(config.instance, "acme")
  end

  test "quota: Ingest.ingest/2 itself returns {:quarantined, :quota_exceeded} for a held hook" do
    config =
      start_edge(%{
        tenants: %{
          "acme" => %{rate: 1, burst: 1_000, quota: %{@hold_quota | period: :manual, hooks: 1}}
        }
      })

    req = Map.put(request("demo", "{}"), :tenant_id, "acme")

    assert {:ok, _env} = Ingest.ingest(config.instance, req)
    assert {:quarantined, :quota_exceeded} = Ingest.ingest(config.instance, req)
  end

  test "quota: on_exceed in an override is stored in the p: row and survives a restart" do
    config = start_edge(%{})
    inst = config.instance
    quota = %{"period" => "day", "hooks" => 1, "on_exceed" => "quarantine"}

    assert {:ok, %{quota: %{period: :day, hooks: 1, on_exceed: :quarantine}} = limit} =
             RateLimiter.put_override(inst, "acme", %{"rate" => 5, "burst" => 5, "quota" => quota})

    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{"quota" => quota}

    assert stored_json(config, Ankusa.Store.Keys.rate_limit("acme")) == %{
             "rate" => 5,
             "burst" => 5
           }

    stop_supervised!({Ankusa.Instance, inst})
    start_supervised!({Ankusa.Instance, config})

    assert RateLimiter.effective(inst, "acme") == {limit, :override}
    assert statuses(config, "acme", "demo", 2) == [201, 202]
  end

  test "quota: on_exceed: quarantine needs wal.type disk or dual, at boot and at PUT" do
    limit = %{rate: 1, burst: 1, quota: %{period: :day, hooks: 1, on_exceed: :quarantine}}

    error =
      assert_raise ArgumentError, fn ->
        RateLimiter.validate_config!(
          Ankusa.Config.new(wal: :none, rate_limits: %{tenants: %{"acme" => limit}})
        )
      end

    assert error.message ==
             "rate_limits.tenants.acme.quota.on_exceed: quarantine needs wal.type disk or dual"

    # `reject`, the default, needs nothing a `wal: :none` node lacks.
    assert :ok =
             RateLimiter.validate_config!(
               Ankusa.Config.new(
                 wal: :none,
                 rate_limits: %{default: %{limit | quota: %{period: :day, hooks: 1}}}
               )
             )

    # Refused before it reaches the limiter's process.
    config = test_config(wal: :none, roles: [:edge])
    put_config(config)

    assert {:error, :invalid, "quota.on_exceed: quarantine needs wal.type disk or dual"} =
             RateLimiter.put_override(config.instance, "acme", %{
               "rate" => 1,
               "burst" => 1,
               "quota" => %{"period" => "day", "hooks" => 1, "on_exceed" => "quarantine"}
             })
  end

  # ── HLD-3: a hold share on a tenant limit (ADR 0007 §1, §7) ─────────────────

  @node_share %{max_hooks: 10_000, max_bytes: 67_108_864, days: 14, rate: 20, burst: 100}

  @full_hold %{max_hooks: 5, max_bytes: 1_000, days: 30, rate: 2.5, burst: 7}
  @json_full_hold %{
    "max_hooks" => 5,
    "max_bytes" => 1_000,
    "days" => 30,
    "rate" => 2.5,
    "burst" => 7
  }

  # Each bad hold, and the message ADR 0007 §1 gives it after the limit's name.
  @bad_holds [
    {[1], "hold must be a map, got [1]"},
    {%{"max_hooks" => 1, "per" => 1}, ~s(hold: unknown field "per")},
    {%{"max_hooks" => 0}, "hold.max_hooks must be an integer of at least 1, got 0"},
    {%{"max_bytes" => 1.5}, "hold.max_bytes must be an integer of at least 1, got 1.5"},
    {%{"days" => 0}, "hold.days must be an integer from 1 to 365, got 0"},
    {%{"days" => 366}, "hold.days must be an integer from 1 to 365, got 366"},
    {%{"days" => 1.5}, "hold.days must be an integer from 1 to 365, got 1.5"},
    {%{"rate" => 0}, "hold.rate must be a positive number, got 0"},
    {%{"rate" => "fast"}, ~s(hold.rate must be a positive number, got "fast")},
    {%{"burst" => 0}, "hold.burst must be an integer of at least 1, got 0"}
  ]

  defp atom_hold(hold) when is_map(hold),
    do: Map.new(hold, fn {key, value} -> {String.to_atom(key), value} end)

  defp atom_hold(hold), do: hold

  test "hold: every key, on a config limit and an override, and hold_share merges it over the node's values" do
    config =
      start_edge(
        %{
          tenants: %{
            "acme" => %{rate: 1, burst: 1, hold: @full_hold},
            "partial-co" => %{rate: 1, burst: 1, hold: %{days: 3}},
            "empty-co" => %{rate: 1, burst: 1, hold: %{}},
            "plain-co" => %{rate: 1, burst: 1}
          }
        },
        @demo,
        quarantine: %{
          retention_days: 9,
          hold_max_hooks: 40,
          hold_max_bytes: 4_000,
          hold_rate: 4,
          hold_burst: 8
        }
      )

    inst = config.instance
    node = %{max_hooks: 40, max_bytes: 4_000, days: 9, rate: 4, burst: 8}

    assert RateLimiter.hold_share(inst, "acme") == @full_hold
    assert RateLimiter.hold_share(inst, "partial-co") == %{node | days: 3}
    assert RateLimiter.hold_share(inst, "empty-co") == node
    assert RateLimiter.hold_share(inst, "plain-co") == node
    assert RateLimiter.hold_share(inst, "nobody") == node

    assert {:ok, %{rate: 1, burst: 1, hold: @full_hold}} =
             RateLimiter.put_override(inst, "globex", %{
               "rate" => 1,
               "burst" => 1,
               "hold" => @json_full_hold
             })

    assert RateLimiter.hold_share(inst, "globex") == @full_hold

    # An override replaces the limit whole: one without a hold is the node's.
    assert {:ok, _} = RateLimiter.put_override(inst, "acme", %{"rate" => 1, "burst" => 1})
    assert RateLimiter.hold_share(inst, "acme") == node
  end

  test "hold: a tenant with no limit at all gets the node's defaults" do
    config = test_config()
    put_config(config)
    start_store!(config)
    start_limiter(config)

    assert RateLimiter.effective(config.instance, "acme") == {nil, :none}
    assert RateLimiter.hold_share(config.instance, "acme") == @node_share
  end

  test "hold: a config limit's hold is checked at boot with ADR 0007's messages" do
    for {hold, message} <- @bad_holds,
        {rate_limits, name} <- [
          {%{default: %{rate: 1, burst: 1, hold: atom_hold(hold)}}, "rate_limits.default"},
          {%{tenants: %{"acme" => %{rate: 1, burst: 1, hold: atom_hold(hold)}}},
           "rate_limits.tenants.acme"}
        ] do
      error =
        assert_raise ArgumentError, fn ->
          RateLimiter.validate_config!(Ankusa.Config.new(rate_limits: rate_limits))
        end

      assert error.message == "#{name}.#{message}"
    end

    assert :ok =
             RateLimiter.validate_config!(
               Ankusa.Config.new(
                 rate_limits: %{
                   default: %{rate: 1, burst: 1, hold: @full_hold},
                   tenants: %{"acme" => %{rate: 1, burst: 1, hold: %{days: 365, rate: 0.5}}}
                 }
               )
             )
  end

  test "hold: a bad hold in an override is refused with ADR 0007's messages and changes nothing" do
    config = start_edge(%{})
    base = %{"rate" => 1, "burst" => 1}

    for {hold, message} <- @bad_holds do
      assert {:error, :invalid, ^message} =
               RateLimiter.put_override(config.instance, "acme", Map.put(base, "hold", hold))
    end

    assert RateLimiter.effective(config.instance, "acme") == {@open, :default}
    assert RateLimiter.hold_share(config.instance, "acme") == @node_share
  end

  test "hold: it joins the quota in the p: row, the r: row keeps 0.8's rate keys, and a delete removes both" do
    config = start_edge(%{})
    inst = config.instance
    rate = %{"rate" => 5, "burst" => 5, "max_queue" => 3}
    hold = %{"max_hooks" => 2, "days" => 7}

    assert {:ok, _} = RateLimiter.put_override(inst, "acme", Map.put(rate, "hold", hold))
    assert stored_json(config, Ankusa.Store.Keys.rate_limit("acme")) == rate
    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{"hold" => hold}

    with_quota = Map.merge(rate, %{"hold" => hold, "quota" => @json_quota})
    assert {:ok, _} = RateLimiter.put_override(inst, "acme", with_quota)

    rate_row = stored_json(config, Ankusa.Store.Keys.rate_limit("acme"))
    assert rate_row == rate
    assert Enum.all?(Map.keys(rate_row), &(&1 in @rate_keys_0_8))

    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == %{
             "hold" => hold,
             "quota" => @json_quota
           }

    # Neither: no p: row.
    assert {:ok, _} = RateLimiter.put_override(inst, "acme", rate)
    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == :not_found

    assert {:ok, _} = RateLimiter.put_override(inst, "acme", Map.put(rate, "hold", hold))
    assert RateLimiter.delete_override(inst, "acme") == :ok
    assert stored_json(config, Ankusa.Store.Keys.rate_limit("acme")) == :not_found
    assert stored_json(config, Ankusa.Store.Keys.tenant_policy("acme")) == :not_found
  end

  test "hold: an override's hold, and so its share, survive a restart" do
    config = start_edge(%{})
    inst = config.instance

    assert {:ok, limit} =
             RateLimiter.put_override(inst, "acme", %{
               "rate" => 10,
               "burst" => 10,
               "hold" => %{"max_hooks" => 2, "days" => 7}
             })

    assert limit == %{rate: 10, burst: 10, hold: %{max_hooks: 2, days: 7}}

    stop_supervised!({Ankusa.Instance, inst})
    start_supervised!({Ankusa.Instance, config})

    assert RateLimiter.effective(inst, "acme") == {limit, :override}
    assert RateLimiter.hold_share(inst, "acme") == %{@node_share | max_hooks: 2, days: 7}
  end

  test "hold: a stored hold this release cannot take is skipped, and the rate keys still apply" do
    config = test_config()
    put_config(config)
    inst = config.instance
    start_store!(config)

    :ok =
      Ankusa.Store.write(
        inst,
        [
          {:put, :default, Ankusa.Store.Keys.rate_limit("acme"),
           JSON.encode!(%{"rate" => 5, "burst" => 5})},
          {:put, :default, Ankusa.Store.Keys.tenant_policy("acme"),
           JSON.encode!(%{"hold" => %{"days" => 0}})}
        ],
        sync: true
      )

    log = ExUnit.CaptureLog.capture_log(fn -> start_limiter(config) end)

    assert log =~
             ~s(skipping persisted quota for tenant "acme": ) <>
               "hold.days must be an integer from 1 to 365, got 0"

    assert RateLimiter.effective(inst, "acme") == {%{rate: 5, burst: 5}, :override}
    assert RateLimiter.hold_share(inst, "acme") == @node_share
  end

  test "hold: a hold is allowed under rate_limits.scope: fleet" do
    hold = %{max_hooks: 2}

    assert :ok =
             RateLimiter.validate_config!(
               Ankusa.Config.new(
                 fleet: %{store: {Ankusa.Edge.RateLimitTest, []}},
                 rate_limits: %{scope: :fleet, default: %{rate: 1, burst: 1, hold: hold}}
               )
             )

    config =
      test_config(
        fleet: %{store: {Ankusa.Edge.RateLimitTest, []}},
        rate_limits: %{scope: :fleet}
      )

    put_config(config)
    start_store!(config)
    start_limiter(config)

    assert {:ok, %{hold: ^hold}} =
             RateLimiter.put_override(config.instance, "acme", %{
               "rate" => 1,
               "burst" => 1,
               "hold" => %{"max_hooks" => 2}
             })
  end

  describe "the bucket sweep (PERF-1)" do
    # Expired rows (a TAT in the past is a full bucket) in the shard each key
    # hashes to, as the limiter itself would have left them.
    defp seed_expired(instance, keys) do
      expired = System.monotonic_time() - System.convert_time_unit(10, :second, :native)

      for {shard, rows} <- Enum.group_by(keys, &RateLimiter.bucket_shard/1, &{&1, expired}) do
        :ets.insert(RateLimiter.bucket_table(instance, shard), rows)
      end

      :ok
    end

    defp shard_sizes(instance) do
      for shard <- 0..15, do: :ets.info(RateLimiter.bucket_table(instance, shard), :size)
    end

    test "a tenant's buckets hash to one shard, and the shards are spread" do
      assert RateLimiter.bucket_shard("acme") == RateLimiter.bucket_shard("acme")

      shards = for i <- 1..2_000, uniq: true, do: RateLimiter.bucket_shard("tenant-#{i}")
      assert Enum.sort(shards) == Enum.to_list(0..15)
    end

    test "a tick sweeps one shard, in turn, and leaves a live bucket alone" do
      config = start_edge(%{tenants: %{"acme" => %{rate: 0.001, burst: 1}}})
      inst = config.instance
      assert :ok = RateLimiter.hit(inst, "acme")

      seed_expired(inst, for(i <- 1..4_000, do: {:ip, i}))
      before = shard_sizes(inst)
      assert Enum.sum(before) == 4_000 + 1

      pid = GenServer.whereis(Ankusa.via(inst, :rate_limiter))
      send(pid, :sweep)
      _ = :sys.get_state(pid)
      after_one = shard_sizes(inst)

      live_shard = RateLimiter.bucket_shard("acme")
      assert hd(after_one) == if(live_shard == 0, do: 1, else: 0)
      assert tl(after_one) == tl(before)

      send(pid, :sweep)
      _ = :sys.get_state(pid)
      assert shard_sizes(inst) |> Enum.take(2) |> Enum.sum() == if(live_shard < 2, do: 1, else: 0)

      for _ <- 3..16, do: send(pid, :sweep)
      _ = :sys.get_state(pid)
      assert Enum.sum(shard_sizes(inst)) == 1
      assert {:error, {:rate_limited, _}} = RateLimiter.hit(inst, "acme")
    end

    test "a table of a million expired rows sweeps in 16 ticks, each under 50 ms" do
      config = start_edge(%{})
      inst = config.instance
      seed_expired(inst, for(i <- 1..1_000_000, do: {:ip, i}))
      assert Enum.sum(shard_sizes(inst)) == 1_000_000

      millis =
        for shard <- 0..15 do
          {micros, deleted} = :timer.tc(fn -> RateLimiter.sweep(inst, shard) end)
          assert deleted > 0
          micros / 1_000
        end

      assert Enum.max(millis) < 50
      assert Enum.sum(shard_sizes(inst)) == 0
    end
  end
end
