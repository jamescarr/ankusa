# HLD-4: held hooks through the admin API, and a tenant erase. The case holds
# two hooks for `acme` and one for `globex` with `Hold.put/4` (nothing at
# ingest holds a hook before HLD-6), then over the real admin router:
# `GET /v1/quarantine?class=policy&tenant=acme` lists acme's two, newest
# first, as the policy class with the plain reason; `GET /v1/quarantine`
# without a class lists none of them; `DELETE ?class=policy&tenant=acme&limit=1`
# deletes the older one, gives its bytes back to the tenant's share and the
# class's counts, and writes one `quarantine.purge` row naming the class. A
# purge whose caller is killed while the pen holds its request still leaves
# every share and the class's counts equal to a fold of the holds. And after
# `DELETE /v1/tenants/acme?confirm=acme` acme's holds range is empty and
# globex's hold is intact.

alias Bench.TenantDrill, as: Drill
alias Ankusa.Edge.{Hold, Quarantine}
alias Ankusa.Store.Keys

share = %{max_hooks: 10, max_bytes: 1_000_000}

# `%{tenant => {hooks, bytes}}` of every hold the store has, by one fold of
# the family.
fold = fn config ->
  %{lo: lo, hi: hi} = Keys.family(:holds)

  {:ok, by_tenant} =
    Ankusa.Store.fold(config.instance, :holds, {lo, hi}, %{}, fn key, value, acc ->
      {tenant, _at, _id} = Keys.decode_hold_summary(key)
      size = :erlang.binary_to_term(value).size
      {:cont, Map.update(acc, tenant, {1, size}, fn {h, b} -> {h + 1, b + size} end)}
    end)

  by_tenant
end

# Whether the pen's shares and the class's counts are what the fold says.
agrees = fn config ->
  folded = fold.(config)

  shares =
    config.instance
    |> Quarantine.shares_table()
    |> :ets.tab2list()
    |> Map.new(fn {tenant, hooks, bytes, _full} -> {tenant, {hooks, bytes}} end)

  {:ok, pen} = Quarantine.held(config.instance)

  {hooks, bytes} =
    Enum.reduce(Map.values(folded), {0, 0}, fn {h, b}, {x, y} -> {x + h, y + b} end)

  {shares == folded and pen.held_hooks == hooks and pen.held_bytes == bytes,
   "shares #{inspect(shares)}, pen #{pen.held_hooks} hooks / #{pen.held_bytes} B, " <>
     "fold #{inspect(folded)}"}
end

hold = fn config, tenant, at ->
  env = %{Drill.envelope(tenant) | received_at: at}
  :ok = Hold.put(config.instance, env, :quota_exceeded, share)
  env
end

await = fn await, fun, deadline ->
  cond do
    fun.() -> :ok
    System.monotonic_time(:millisecond) > deadline -> :timeout
    true -> Process.sleep(20) && await.(await, fun, deadline)
  end
end

fn ->
  config = Drill.edge()
  inst = config.instance
  at = System.system_time(:millisecond) - 60_000

  older = hold.(config, "acme", at)
  newer = hold.(config, "acme", at + 1)
  _globex = hold.(config, "globex", at + 2)

  {200, %{"entries" => listed}, _} =
    Drill.admin(config, :get, "/v1/quarantine?class=policy&tenant=acme")

  {200, %{"entries" => default_class}, _} = Drill.admin(config, :get, "/v1/quarantine")

  %{bytes: acme_before} = Hold.held(inst, "acme")
  {:ok, %{held_bytes: class_before}} = Quarantine.held(inst)

  {purge_status, purged, _} =
    Drill.admin(config, :delete, "/v1/quarantine?class=policy&tenant=acme&limit=1")

  {200, %{"entries" => left}, _} =
    Drill.admin(config, :get, "/v1/quarantine?class=policy&tenant=acme")

  %{bytes: acme_after} = Hold.held(inst, "acme")
  {:ok, %{held_bytes: class_after}} = Quarantine.held(inst)
  {:ok, %{entries: purge_rows}} = Ankusa.Audit.list(inst, action: "quarantine.purge")
  {after_purge_ok?, after_purge} = agrees.(config)

  # A purge whose caller dies while the pen holds its request.
  for i <- 0..1, do: hold.(config, "initech", at + 10 + i)
  pen = Ankusa.whereis(inst, :quarantine)
  :ok = :sys.suspend(pen)

  caller = spawn(fn -> Hold.purge(inst, %{tenants: ["initech"]}, 10) end)

  queued =
    await.(
      await,
      fn ->
        match?({:message_queue_len, n} when n >= 1, Process.info(pen, :message_queue_len))
      end,
      System.monotonic_time(:millisecond) + 5_000
    )

  Process.exit(caller, :kill)
  :ok = :sys.resume(pen)
  _ = :sys.get_state(pen)
  {killed_ok?, killed} = agrees.(config)
  initech = Hold.held(inst, "initech")

  # The erase, through the admin API.
  {erase_status, _, _} = Drill.admin(config, :delete, "/v1/tenants/acme?confirm=acme")

  erase_done =
    await.(
      await,
      fn ->
        match?(
          {200, %{"state" => "erased"}, _},
          Drill.admin(config, :get, "/v1/tenants/acme/erase")
        )
      end,
      System.monotonic_time(:millisecond) + 30_000
    )

  folded = fold.(config)
  erased = folded |> Map.get("acme", {0, 0}) |> elem(0)
  neighbour = folded |> Map.get("globex", {0, 0}) |> elem(0)

  acme_left =
    Ankusa.Store.get(inst, :quarantine, Keys.hold_body("acme", newer.received_at, newer.id))

  {erased_ok?, after_erase} = agrees.(config)
  listed_ids = Enum.map(listed, & &1["id"])

  checks = [
    {length(listed) == 2 and listed_ids == [newer.id, older.id],
     "GET ?class=policy&tenant=acme listed #{inspect(listed)}"},
    {Enum.all?(listed, &(&1["class"] == "policy" and &1["reason"] == "quota_exceeded")),
     "the listed holds are #{inspect(listed)}"},
    {default_class == [], "GET /v1/quarantine without a class listed #{inspect(default_class)}"},
    {purge_status == 200 and match?(%{"deleted" => 1, "more" => false}, purged),
     "DELETE ?class=policy&tenant=acme&limit=1 answered #{purge_status} #{inspect(purged)}"},
    {Enum.map(left, & &1["id"]) == [newer.id], "after the purge acme lists #{inspect(left)}"},
    {acme_before - acme_after == purged["bytes"] and class_before - class_after == purged["bytes"],
     "the purge freed #{inspect(purged["bytes"])} B; acme's share went #{acme_before} -> " <>
       "#{acme_after}, the class #{class_before} -> #{class_after}"},
    {match?([%{detail: %{"class" => "policy", "deleted" => 1}}], purge_rows),
     "the purge's audit rows are #{inspect(purge_rows)}"},
    {after_purge_ok?, "after the purge: #{after_purge}"},
    {queued == :ok, "the killed caller's purge never reached the pen"},
    {killed_ok? and initech == %{hooks: 0, bytes: 0},
     "after the killed caller's purge initech holds #{inspect(initech)}: #{killed}"},
    {erase_status == 202 and erase_done == :ok,
     "the erase answered #{erase_status}, #{erase_done}"},
    {erased == 0 and acme_left == :not_found, "after the erase acme holds #{erased}"},
    {neighbour == 1 and Hold.held(inst, "globex").hooks == 1,
     "after the erase globex holds #{neighbour}"},
    {erased_ok?, "after the erase: #{after_erase}"}
  ]

  Drill.stop(config)

  case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
    nil ->
      {:ok,
       listed: length(listed),
       default_class: length(default_class),
       purged: purged["deleted"],
       left: length(left),
       erased: erased,
       neighbour: neighbour}

    {false, why} ->
      {:error, why}
  end
end
