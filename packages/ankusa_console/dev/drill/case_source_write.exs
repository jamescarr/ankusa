# SRC-2: a source written to every node. A source created for a tenant of the
# case's own is on both nodes and takes no hook until a route admits its path,
# then takes one on both. A second create of the same name is refused as
# existing. An hmac source read back from the nodes shows its secret as
# [REDACTED], and a save of that entry is refused without a request; saved
# without the secret it keeps the nodes' own, and the secret is in nothing
# read back. A save of a source only node a has creates it on node b. A spec
# the nodes refuse comes back in their words; a token without sources:write
# writes nothing. A source whose http sink names a host that does not resolve,
# and whose own retry waits a minute, holds one delivery on each node after a
# hook: its delete is refused with the counts until the deliveries are
# dead-lettered. Deleting a source removes it from both. Every source and
# route the case made is deleted whatever happens.

fn ->
  alias AnkusaConsole.{Api, Credential, Fleet, Sources}
  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Fleet.Facts
  alias AnkusaConsole.Sources.Changes

  alice = Credential.operator(Drill.token(:alice))
  bob = Credential.operator(Drill.token(:bob))
  tenant = Drill.fresh("sw")
  secret = Drill.fresh("secret")
  hooks_route = Drill.fresh("sw")
  held_route = Drill.fresh("sw")
  names = ~w(hooks signed aonly bad held denied)

  plain = %{"verify" => %{"type" => "none"}, "sinks" => [%{"type" => "log"}]}

  signed = %{
    "verify" => %{
      "type" => "hmac",
      "secret" => secret,
      "signature_header" => "X-Signature",
      "signed" => "{body}",
      "hash" => "sha256",
      "encoding" => "hex"
    },
    "sinks" => [%{"type" => "log"}]
  }

  held = %{
    "verify" => %{"type" => "none"},
    "sinks" => [
      %{"type" => "http", "url" => "https://console-drill.invalid/", "allow_unsigned" => true}
    ],
    "retry" => %{"base_ms" => 60_000, "max_ms" => 60_000, "jitter" => false}
  }

  Drill.eventually(
    fn ->
      Fleet.statuses() == %{"a" => :healthy, "b" => :healthy} and
        Enum.all?(~w(a b), &match?(%{facts: %Facts{}}, Fleet.snapshot(&1)))
    end,
    30_000
  )

  facts = Fleet.snapshot("a").facts
  source_id = &"#{tenant}.#{&1}"
  path = &Sources.ingest_path(facts, tenant, source_id.(&1))

  hooks = fn name ->
    Enum.map(Drill.nodes(), &Drill.post_hook(&1, tenant, source_id.(name), %{n: 1}).status)
  end

  codes = fn %{outcomes: outcomes} ->
    outcomes |> Enum.map(&(&1.error && &1.error.code)) |> Enum.uniq()
  end

  on = fn node_id, name -> Api.Admin.get_source(Fleet.node(node_id), alice, tenant, name) end

  route = fn id, name ->
    AnkusaConsole.Routes.Changes.put(alice, id, %{
      "tenant_id" => tenant,
      "source_id" => source_id.(name),
      "path" => path.(name),
      "methods" => ["POST"],
      "enabled" => true,
      "ip_rules" => [],
      "metadata" => %{}
    })
  end

  # Until both nodes' dry run of the source's path matches the route: a hook
  # is posted once per node after it, so no node queues a second delivery.
  live = fn route_id, name ->
    Drill.eventually(fn ->
      Enum.all?(Drill.nodes(), fn node ->
        match?(
          %{"reason" => "matched", "route_id" => ^route_id},
          Drill.routes(node, :alice, :post, "/admin/routes/test",
            json: %{method: "POST", path: path.(name), ip: "127.0.0.1"}
          ).body
        )
      end)
    end)
  end

  try do
    {:ok, create} = Changes.create(alice, tenant, "hooks", plain)
    hook_without_route = hooks.("hooks")
    route_result = route.(hooks_route, "hooks")
    live.(hooks_route, "hooks")
    hook = hooks.("hooks")

    {:ok, again} = Changes.create(alice, tenant, "hooks", plain)

    {:ok, denied} = Changes.create(bob, tenant, "denied", plain)

    denied_errors =
      denied.outcomes |> Enum.map(&"#{&1.error.kind}:#{&1.error.scope}") |> Enum.uniq()

    {:ok, %{status: :applied}} = Changes.create(alice, tenant, "signed", signed)
    {:ok, detail} = Sources.get(alice, tenant, "signed")
    shown = Changes.spec(detail.source)
    redacted = Changes.redacted_paths(shown)
    refused = Changes.save(alice, tenant, "signed", shown)

    redacted_blocked =
      redacted == ["verify.secret"] and match?({:error, %Error{code: "redacted_spec"}}, refused)

    without_secret =
      shown
      |> Map.update!("verify", &Map.delete(&1, "secret"))
      |> Map.put("on_verify_failure", "quarantine")

    {:ok, save} = Changes.save(alice, tenant, "signed", without_secret)

    saved =
      Enum.map(~w(a b), fn node_id ->
        {:ok, %{body: entry}} = on.(node_id, "signed")
        entry
      end)

    %{status: 201} =
      Drill.admin(:a, :alice, :post, "/v1/tenants/#{tenant}/sources",
        json: Map.put(plain, "name", "aonly")
      )

    {:ok, repair} = Changes.save(alice, tenant, "aonly", plain)
    aonly_on_b = on.("b", "aonly")

    {:ok, invalid} =
      Changes.create(alice, tenant, "bad", %{"verify" => %{"type" => "none"}, "sinks" => []})

    invalid_sentences =
      Enum.map(invalid.outcomes, fn %{error: error} ->
        Error.message(error) == error.body["message"] and is_binary(error.body["message"])
      end)

    {:ok, %{status: :applied}} = Changes.create(alice, tenant, "held", held)
    %{status: :applied} = route.(held_route, "held")
    live.(held_route, "held")
    [201, 201] = hooks.("held")

    has_deliveries =
      Drill.eventually(
        fn ->
          result = Changes.delete(alice, tenant, "held")

          Enum.all?(
            result.outcomes,
            &match?(%{error: %Error{code: "source_has_deliveries", pending: 1, inflight: 0}}, &1)
          ) and result
        end,
        15_000
      )

    pending = has_deliveries.outcomes |> Enum.map(& &1.error.pending) |> Enum.uniq()
    dead_letter = Changes.delete(alice, tenant, "held", deliveries: :dead_letter)

    delete = Changes.delete(alice, tenant, "hooks")

    after_delete =
      Enum.map(~w(a b), fn node_id ->
        case on.(node_id, "hooks") do
          {:error, %{kind: kind}} -> kind
          {:ok, _} -> :found
        end
      end)

    read_back = inspect({detail, saved}, limit: :infinity, printable_limit: :infinity)

    checks = [
      {denied.status == :failed and denied_errors == ["forbidden:sources:write"],
       "bob's create: #{inspect(denied.status)} #{inspect(denied_errors)}"},
      {redacted == ["verify.secret"], "the signed entry's redacted paths: #{inspect(redacted)}"},
      {Enum.map(saved, & &1["on_verify_failure"]) == ["quarantine", "quarantine"] and
         Enum.all?(saved, &(&1["verify"]["secret"] == "[REDACTED]")),
       "after the save the nodes hold #{inspect(saved)}"},
      {not String.contains?(read_back, secret), "the secret is in what the console read"},
      {match?({:ok, %{status: 200}}, aonly_on_b),
       "aonly on b after the save: #{inspect(aonly_on_b)}"},
      {invalid_sentences == [true, true], "the refused spec's sentences are not the nodes' own"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         create: create.status,
         hook_without_route: hook_without_route,
         route: route_result.status,
         hook: hook,
         exists: codes.(again),
         redacted_blocked: redacted_blocked,
         save: save.status,
         save_repairs_b: repair.status,
         invalid: codes.(invalid),
         has_deliveries: codes.(has_deliveries),
         pending: pending,
         dead_letter_delete: dead_letter.status,
         delete: delete.status,
         after: after_delete}

      {false, why} ->
        {:error, why}
    end
  after
    for node <- Drill.nodes() do
      for route_id <- [hooks_route, held_route],
          do: Drill.routes(node, :alice, :delete, "/admin/routes/#{route_id}")

      for name <- names do
        Drill.admin(node, :alice, :delete, "/v1/tenants/#{tenant}/sources/#{name}",
          params: [deliveries: "dead_letter"]
        )
      end
    end
  end
end
