# API-1: the client against the real fleet. Node a's reads and a tenant's
# limit through `AnkusaConsole.Api.Admin`, and every kind of failure a request
# can meet: a wrong token, a token for another tenant, a limit the node
# refuses, a tenant name refused before any request, a closed port, and an
# address that drops packets. No token may show in `inspect/1` of what the
# client returned. The tenant is made up, and its override removed.

fn ->
  alias AnkusaConsole.{Config, Credential}
  alias AnkusaConsole.Api.{Admin, Error}

  a = Enum.find(Config.get().nodes, &(&1.label == "a"))
  service = Credential.service(Drill.token(:service))
  alice = Credential.operator(Drill.token(:alice))
  acme_only = Credential.operator(Drill.token(:acme_only))
  wrong = Credential.operator("not-a-token-" <> Drill.fresh("x"))
  tenant = Drill.fresh("api")

  # A port that was listened on and closed: nothing answers there.
  {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, closed_port} = :inet.port(socket)
  :gen_tcp.close(socket)

  # TEST-NET-1: routed nowhere, so a connection attempt is never answered.
  blackhole = %{label: "blackhole", scheme: "http", host: "192.0.2.1", port: 4002}
  refused_node = %{label: "refused", scheme: "http", host: "127.0.0.1", port: closed_port}

  expect = fn
    {:ok, %{status: status, body: body}}, what -> {status, body, what}
    {:error, error}, what -> raise "#{what}: #{inspect(error)}"
  end

  error! = fn
    {:error, %Error{} = error}, _what -> error
    other, what -> raise "#{what} answered #{inspect(other)}, not an error"
  end

  {200, health, _} = expect.(Admin.get_health(a, service), "GET /health")
  {200, ready, _} = expect.(Admin.get_ready(a, service), "GET /ready")
  {200, wal, _} = expect.(Admin.get_wal(a, service), "GET /v1/wal")
  {200, config, _} = expect.(Admin.get_config(a, service), "GET /v1/config")
  {200, usage, _} = expect.(Admin.get_tenant_usage(a, alice, tenant), "GET usage")

  {put_status, _, _} =
    expect.(Admin.put_tenant_rate_limit(a, alice, tenant, %{rate: 5, burst: 10}), "PUT limit")

  {200, limit, _} = expect.(Admin.get_tenant_rate_limit(a, alice, tenant), "GET limit")

  {delete_status, _, _} =
    expect.(Admin.delete_tenant_rate_limit(a, alice, tenant), "DELETE limit")

  {200, usage_after, _} = expect.(Admin.get_tenant_usage(a, alice, tenant), "GET usage again")

  unauthorized = error!.(Admin.get_config(a, wrong), "a wrong token")
  forbidden = error!.(Admin.get_tenant_rate_limit(a, acme_only, tenant), "acme-only on #{tenant}")

  invalid =
    error!.(Admin.put_tenant_rate_limit(a, alice, tenant, %{rate: -1, burst: 1}), "a bad limit")

  bad_tenant = error!.(Admin.get_tenant_usage(a, alice, "no/such"), "the tenant no/such")
  refused = error!.(Admin.get_health(refused_node, service), "a closed port")

  started = System.monotonic_time(:millisecond)
  dropped = error!.(Admin.get_health(blackhole, service), "192.0.2.1")
  dropped_ms = System.monotonic_time(:millisecond) - started

  checks = [
    {forbidden.scope == "tenant:" <> tenant,
     "acme-only's 403 names #{inspect(forbidden.scope)}, not tenant:#{tenant}"},
    {invalid.kind == :invalid and is_binary(invalid.message),
     "the bad limit's error has no server message: #{inspect(invalid)}"},
    {bad_tenant.status == nil, "the tenant no/such was sent: #{inspect(bad_tenant)}"},
    {dropped.kind == :unreachable, "192.0.2.1 answered #{inspect(dropped)}"}
  ]

  tokens = Enum.map([service, alice, acme_only, wrong], & &1.token)

  shown =
    [
      service,
      alice,
      acme_only,
      wrong,
      unauthorized,
      forbidden,
      invalid,
      bad_tenant,
      refused,
      dropped
    ]
    |> Enum.map_join(" ", &inspect/1)

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       health: health["status"],
       ready: ready["status"],
       wal: if(is_map(wal["wal"]), do: "ok", else: inspect(wal)),
       config_roles: length(config["roles"] || []),
       usage_source: get_in(usage, ["limit", "source"]),
       put_limit: put_status,
       limit_source: limit["source"],
       delete_limit: delete_status,
       usage_suspension: usage_after["suspension"],
       unauthorized: unauthorized.kind,
       forbidden: forbidden.kind,
       invalid: invalid.code,
       bad_tenant: bad_tenant.kind,
       refused: refused.kind,
       refused_not_sent: Error.not_sent?(refused),
       blackhole_under_3s: dropped_ms < 3_000,
       inspect_has_token: Enum.any?(tokens, &String.contains?(shown, &1))}

    {false, why} ->
      {:error, why}
  end
end
