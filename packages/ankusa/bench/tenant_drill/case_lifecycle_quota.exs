# EVT-1: a tenant's lifecycle events (ADR 0007 §3, §9), through the real
# routers with a lifecycle sink that records every CloudEvent. A tenant on
# `quota: {period: day, hooks: 5, warn_percent: 80, on_exceed: quarantine}`
# with `hold: {max_hooks: 1}` posts nine hooks: the fourth is announced as
# `io.ankusa.tenant.quota_warning`, the sixth (held, 202) as `quota_exceeded`,
# the seventh (its share full, 429) as `hold_full`, and nothing after that.
# The quota process is killed right after the warning, before any checkpoint:
# it comes back with the warning settled and the fifth hook announces nothing
# again. Both quota events carry the `counted_since` of the first hook. A
# suspension set and lifted is `suspended` then `resumed`, with a higher
# `revision`. A `kind: lifecycle` replay re-emits every event with its id. A
# quota reset begins a new count whose warning carries a later
# `counted_since`. `GET /asyncapi.json` lists the five types, and the tenant's
# erase removes the events' entities. A node without lifecycle sinks writes
# no `tenant.quota_*` row and still reads `warning` in the usage.

defmodule Bench.TenantDrill.LifecycleQuotaSink do
  @moduledoc false
  # Records each lifecycle event it is handed, decoded, under the case's own
  # key, and advertises a channel, so the AsyncAPI document carries the
  # lifecycle event's schema.
  @behaviour Ankusa.Sink

  @impl true
  def describe(_scope, _opts),
    do: %Ankusa.Sink.Description{
      protocol: "kafka",
      host: "drill:9092",
      address: "ankusa.lifecycle",
      ankusa_headers: false
    }

  @impl true
  def deliver(env, _ctx, opts) do
    key = {:lifecycle_event, Keyword.fetch!(opts, :key), System.unique_integer([:monotonic])}
    :ets.insert(Bench.TenantDrill, {key, JSON.decode!(env.body)})
    :ok
  end
end

alias Bench.TenantDrill, as: Drill
alias Ankusa.Audit
alias Ankusa.Edge.Quota

fn ->
  key = make_ref()
  quota = %{period: :day, hooks: 5, warn_percent: 80, on_exceed: :quarantine}
  limit = %{rate: 1000, burst: 1000, quota: quota, hold: %{max_hooks: 1}}
  types = ~w(quota_warning quota_exceeded hold_full suspended resumed)

  events = fn ->
    Drill
    |> :ets.match({{:lifecycle_event, key, :_}, :"$1"})
    |> Enum.map(fn [event] -> event end)
  end

  originals = fn -> Enum.reject(events.(), &Map.has_key?(&1, "replayid")) end

  of_type = fn type ->
    Enum.filter(originals.(), &(&1["type"] == "io.ankusa.tenant." <> type))
  end

  await = fn await, check, deadline ->
    case check.() do
      {:ok, value} ->
        value

      :retry ->
        if System.monotonic_time(:millisecond) > deadline,
          do: :timeout,
          else: Process.sleep(20) && await.(await, check, deadline)
    end
  end

  within = fn check, ms ->
    await.(
      await,
      fn ->
        case check.() do
          false -> :retry
          nil -> :retry
          value -> {:ok, value}
        end
      end,
      System.monotonic_time(:millisecond) + ms
    )
  end

  # Nothing more of `type` arrives within 300 ms.
  settled_count = fn type ->
    Process.sleep(300)
    length(of_type.(type))
  end

  status = fn config -> config |> Drill.post("acme") |> elem(0) end

  config =
    Drill.edge(
      lifecycle: %{sinks: [{Bench.TenantDrill.LifecycleQuotaSink, key: key}]},
      rate_limits: %{tenants: %{"acme" => limit}}
    )

  inst = config.instance

  try do
    first = status.(config)
    since = Quota.usage(inst, "acme", quota).counted_since
    early = for _ <- 2..3, do: status.(config)
    before_warning = settled_count.("quota_warning")
    fourth = status.(config)
    within.(fn -> of_type.("quota_warning") != [] end, 5_000)

    # Killed before any checkpoint: only the warning's own batch stored the count.
    old = Ankusa.whereis(inst, :quota)
    Process.exit(old, :kill)

    restarted =
      within.(
        fn ->
          pid = Ankusa.whereis(inst, :quota)
          edge = Ankusa.whereis(inst, :edge)

          pid != nil and pid != old and edge != nil and
            Enum.all?(Supervisor.which_children(edge), fn {_id, child, _, _} -> is_pid(child) end)
        end,
        10_000
      )

    states_after_kill = Quota.states(inst)
    fifth = status.(config)
    warning_after_kill = settled_count.("quota_warning")

    sixth = Drill.post(config, "acme")
    within.(fn -> of_type.("quota_exceeded") != [] end, 5_000)
    seventh = Drill.post(config, "acme")
    within.(fn -> of_type.("hold_full") != [] end, 5_000)
    later = for _ <- 8..9, do: status.(config)
    exceeded = settled_count.("quota_exceeded")
    hold_full = length(of_type.("hold_full"))

    [warning] = of_type.("quota_warning")
    [exceeded_event] = of_type.("quota_exceeded")
    iso_since = since |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

    # ── suspension ──────────────────────────────────────────────────────────
    {suspend_status, _, _} =
      Drill.admin(config, :put, "/v1/tenants/acme/suspension", %{
        "mode" => "reject",
        "reason" => "non-payment"
      })

    within.(fn -> of_type.("suspended") != [] end, 5_000)
    {resume_status, _, _} = Drill.admin(config, :delete, "/v1/tenants/acme/suspension")
    within.(fn -> of_type.("resumed") != [] end, 5_000)
    [suspended] = of_type.("suspended")
    [resumed] = of_type.("resumed")

    # ── what every event is ─────────────────────────────────────────────────
    quota_keys =
      ~w(tenant period window_start resets_at counted_since hooks bytes warn_percent on_exceed)

    shapes = [
      {warning, quota_keys},
      {exceeded_event, quota_keys},
      {hd(of_type.("hold_full")), ~w(tenant held max_hooks max_bytes)},
      {suspended, ~w(tenant mode reason since)},
      {resumed, ~w(tenant)}
    ]

    misshapen =
      for {event, keys} <- shapes,
          event["subject"] != "acme" or Enum.sort(Map.keys(event["data"])) != Enum.sort(keys),
          do: {event["type"], event["subject"], Map.keys(event["data"])}

    # ── a lifecycle replay re-emits the same ids ────────────────────────────
    ids = originals.() |> Enum.map(& &1["id"]) |> Enum.sort()

    {replay_status, %{"id" => job_id}, _} =
      Drill.admin(config, :post, "/v1/replays", %{"kind" => "lifecycle"})

    replayed =
      within.(
        fn ->
          match?(
            {200, %{"state" => "done"}, _},
            Drill.admin(config, :get, "/v1/replays/#{job_id}")
          ) and
            events.()
            |> Enum.filter(&(&1["replayid"] == job_id))
            |> Enum.map(& &1["id"])
            |> Enum.sort()
        end,
        30_000
      )

    # ── a reset begins a new count ──────────────────────────────────────────
    {reset_status, _, _} = Drill.admin(config, :post, "/v1/tenants/acme/quota/reset")
    Process.sleep(2)
    after_reset = for _ <- 1..4, do: status.(config)
    within.(fn -> length(of_type.("quota_warning")) > 1 end, 5_000)
    warnings = of_type.("quota_warning")
    warning_after_reset = length(warnings) - 1
    renewed = List.last(warnings)["data"]["counted_since"]

    # ── the document lists the five types ───────────────────────────────────
    {200, asyncapi, _} = Drill.admin(config, :get, "/asyncapi.json")
    document = JSON.encode!(asyncapi)
    listed = Enum.filter(types, &String.contains?(document, "io.ankusa.tenant." <> &1))

    # ── an erase deletes the events' entities ───────────────────────────────
    {:ok, page} = Audit.page(inst, 0, 1_000)

    published =
      for {seq, {:ok, %{tenant: "acme", publish: true}}} <- page, do: seq

    {erase_status, _, _} = Drill.admin(config, :delete, "/v1/tenants/acme?confirm=acme")

    erased =
      within.(
        fn ->
          match?(
            {200, %{"state" => "erased"}, _},
            Drill.admin(config, :get, "/v1/tenants/acme/erase")
          )
        end,
        30_000
      )

    entities_left = Enum.count(published, &match?({:ok, _}, Audit.entity(inst, &1)))
    Drill.stop(config)

    # ── a node without lifecycle sinks ──────────────────────────────────────
    quiet = Drill.edge(rate_limits: %{tenants: %{"acme" => limit}})
    quiet_statuses = for _ <- 1..4, do: status.(quiet)
    :ok = Quota.flush(quiet.instance)
    {:ok, quiet_page} = Audit.page(quiet.instance, 0, 1_000)

    quiet_rows =
      for {_seq, {:ok, %{action: "tenant.quota_" <> _}}} <- quiet_page, do: :row

    {200, %{"quota" => %{"state" => quiet_state}}, _} =
      Drill.admin(quiet, :get, "/v1/tenants/acme/usage")

    Drill.stop(quiet)

    {:ok, renewed_ms} = with({:ok, dt, 0} <- DateTime.from_iso8601(renewed), do: {:ok, dt})
    renewed? = DateTime.compare(renewed_ms, DateTime.from_unix!(since, :millisecond)) == :gt

    checks = [
      {[first | early] == [201, 201, 201] and before_warning == 0,
       "the first three hooks answered #{inspect([first | early])} with " <>
         "#{before_warning} warnings"},
      {fourth == 201 and of_type.("quota_warning") |> length() >= 1,
       "the fourth hook answered #{fourth}"},
      {restarted != :timeout and states_after_kill.warning == 1,
       "the killed quota process came back with states #{inspect(states_after_kill)}"},
      {fifth == 201 and warning_after_kill == 1,
       "after the kill the fifth hook answered #{fifth} and #{warning_after_kill} warnings exist"},
      {match?({202, %{"reason" => "quota_exceeded"}, _}, sixth) and exceeded == 1,
       "the sixth hook answered #{inspect(sixth)}, #{exceeded} quota_exceeded events"},
      {match?({429, %{"error" => "quota_exceeded"}, _}, seventh) and hold_full == 1,
       "the seventh hook answered #{inspect(seventh)}, #{hold_full} hold_full events"},
      {later == [429, 429], "hooks eight and nine answered #{inspect(later)}"},
      {warning["data"]["counted_since"] == iso_since and
         exceeded_event["data"]["counted_since"] == iso_since,
       "counted_since is #{warning["data"]["counted_since"]} and " <>
         "#{exceeded_event["data"]["counted_since"]}, the first hook's was #{iso_since}"},
      {warning["data"]["hooks"] == %{"limit" => 5, "used" => 4} and
         exceeded_event["data"]["hooks"] == %{"limit" => 5, "used" => 5},
       "the quota events count #{inspect(warning["data"]["hooks"])} and " <>
         "#{inspect(exceeded_event["data"]["hooks"])}"},
      {suspend_status == 200 and resume_status == 204 and
         resumed["revision"] > suspended["revision"],
       "the suspension answered #{suspend_status}, #{resume_status}, revisions " <>
         "#{inspect(suspended["revision"])} then #{inspect(resumed["revision"])}"},
      {misshapen == [],
       "events whose subject or data is not ADR 0007 §9's: #{inspect(misshapen)}"},
      {replay_status == 202 and replayed == ids,
       "the replay answered #{replay_status} and re-emitted #{inspect(replayed)} of #{inspect(ids)}"},
      {reset_status == 200 and after_reset == [201, 201, 201, 201] and
         warning_after_reset == 1 and renewed?,
       "after the reset (#{reset_status}) the hooks answered #{inspect(after_reset)}, " <>
         "#{warning_after_reset} new warnings, counted_since #{renewed}"},
      {listed == types, "GET /asyncapi.json lists #{inspect(listed)}"},
      {erase_status == 202 and erased != :timeout and published != [] and entities_left == 0,
       "the erase answered #{erase_status}; #{entities_left} of #{length(published)} entities left"},
      {quiet_statuses == [201, 201, 201, 201] and quiet_rows == [] and quiet_state == "warning",
       "without lifecycle sinks: #{inspect(quiet_statuses)}, #{length(quiet_rows)} " <>
         "tenant.quota_* rows, usage #{quiet_state}"}
    ]

    case Enum.find(checks, fn {ok?, _why} -> not ok? end) do
      nil ->
        {:ok,
         quota_warning: before_warning + 1,
         warning_after_kill: warning_after_kill,
         quota_exceeded: exceeded,
         hold_full: hold_full,
         suspended: length(of_type.("suspended")),
         resumed: length(of_type.("resumed")),
         revisions: "rising",
         warning_after_reset: warning_after_reset,
         counted_since: "kept,renewed"}

      {false, why} ->
        {:error, why}
    end
  after
    :ets.match_delete(Drill, {{:lifecycle_event, key, :_}, :_})
  end
end
