defmodule Bench.TenantDrill do
  @moduledoc """
  What every case of the tenant policy drill (`bench/tenant_policy_drill.exs`)
  shares: an edge node booted the way the plan's cases need it, and the reads a
  case asserts on, all through the real routers and the real store.

  `edge/1` boots an instance with:

    * a fresh temporary `data_dir`, removed when the case ends (`reap/0`) and
      again when the VM exits, a unique instance name and `port: 0`;
    * `route_resolver: {Ankusa.RouteResolver.TenantPath, []}`, so a hook is
      `POST /webhooks/<tenant>/<source>`;
    * the admin API (`admin: %{enabled: true, port: 0}`, `auth: none` on
      loopback), which also starts the metrics reporter `metric/3` reads;
    * one shared source `demo`: `Ankusa.Verifier.None`, `trust_url_tenant:
      true`, and one sink, `Bench.TenantDrill.Sink`, that records what it
      delivers (`delivered/1`);
    * roles `[:edge, :dispatch, :storage]` with `storage.interval_ms: 0`. The
      `:storage` role gives every hook an archive obligation, and a compactor
      that only runs when asked never clears it, so a delivered hook stays in
      the store and `stored/2` counts every hook ever accepted. Without it a
      hook is deleted as soon as its last delivery clears;
    * `rate_limits: %{default: %{rate: 1_000_000, burst: 1_000_000}}`: a
      `TenantPath` node does not boot without a default limit, and this one
      never bites.

  `opts` are merged over that: a map value (`admin`, `rate_limits`, `storage`,
  …) is merged one level deep into the base's, anything else replaces it, and
  `sources:` adds to `demo` rather than replacing it.

  Instances started here are not linked to the case: `reap/0`, which the
  runner calls after every case, stops whatever a case left running, so a
  case that fails half way leaves nothing behind for the next.
  """

  alias Ankusa.Store.Keys

  @table __MODULE__
  @open %{rate: 1_000_000, burst: 1_000_000}
  @quiet_ms 200
  @settle_ms 5_000

  defmodule Sink do
    @moduledoc false
    # Records `{tenant_id, hook_id, replay_id}` per instance, in delivery order.
    @behaviour Ankusa.Sink

    @impl true
    def deliver(env, ctx, _opts) do
      key = {:delivery, ctx.instance, System.unique_integer([:monotonic])}
      :ets.insert(Bench.TenantDrill, {key, {env.tenant_id, env.id, Map.get(ctx, :replay_id)}})
      :ok
    end
  end

  @doc "Creates the drill's table. The runner calls it once; the table is the caller's."
  def start do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, :ordered_set, write_concurrency: true])
    end

    :ok
  end

  @doc "Boots an edge node (see the moduledoc) and returns its config."
  def edge(opts \\ []) do
    {sources, opts} = Keyword.pop(opts, :sources, %{})
    instance = Keyword.get_lazy(opts, :instance, &unique_instance/0)

    dir =
      Path.join(
        System.tmp_dir!(),
        "ankusa_drill_#{instance}_" <> Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
      )

    File.mkdir_p!(dir)
    :ets.insert(@table, {{:dir, dir}, true})
    System.at_exit(fn _ -> File.rm_rf(dir) end)

    demo = [
      verifier: {Ankusa.Verifier.None, []},
      trust_url_tenant: true,
      sinks: [{Sink, []}]
    ]

    base = [
      instance: instance,
      data_dir: dir,
      port: 0,
      roles: [:edge, :dispatch, :storage],
      route_resolver: {Ankusa.RouteResolver.TenantPath, []},
      admin: %{enabled: true, port: 0},
      storage: %{interval_ms: 0},
      rate_limits: %{default: @open},
      source_store:
        {Ankusa.SourceStore.Static, sources: Map.merge(%{"demo" => demo}, Map.new(sources))}
    ]

    config =
      base
      |> Keyword.merge(opts, fn
        _key, base_value, value when is_map(base_value) and is_map(value) ->
          Map.merge(base_value, value)

        _key, _base_value, value ->
          value
      end)
      |> Ankusa.Config.new()

    start(config)
  end

  @doc """
  `POST /webhooks/<tenant>/<source>` through `Ankusa.Edge.Router.call/2`:
  `{status, decoded_body, headers}`.
  """
  def post(config, tenant, source \\ "demo", body \\ "{}", headers \\ []) do
    conn = conn(:post, "/webhooks/#{tenant}/#{source}", body, headers)
    respond(Ankusa.Edge.Router.call(conn, Ankusa.Edge.Router.init(instance: config.instance)))
  end

  @doc """
  One admin API request through `Ankusa.Admin.Router.call/2`:
  `{status, decoded_body, headers}`. A map or list `body` is sent as JSON.
  """
  def admin(config, method, path, body \\ nil, headers \\ []) do
    body =
      cond do
        is_nil(body) -> ""
        is_binary(body) -> body
        true -> JSON.encode!(body)
      end

    conn = conn(method, path, body, headers)
    respond(Ankusa.Admin.Router.call(conn, Ankusa.Admin.Router.init(instance: config.instance)))
  end

  @doc "An `%Ankusa.Envelope{}` as ingest builds it for a verified hook, not yet stored."
  def envelope(tenant, source \\ "demo", body \\ "{}") do
    %Ankusa.Envelope{
      id: Ankusa.UUIDv7.generate(),
      source_id: source,
      tenant_id: tenant,
      received_at: System.system_time(:millisecond),
      method: "POST",
      path: "/webhooks/#{tenant}/#{source}",
      headers: [{"content-type", "application/json"}],
      content_type: "application/json",
      body: body,
      size: byte_size(body),
      verification: %Ankusa.Verification{
        status: :ok,
        provider: Ankusa.Verifier.None,
        scheme: Ankusa.Verifier.scheme_name(Ankusa.Verifier.None, [])
      }
    }
  end

  @doc """
  The `{tenant_id, hook_id, replay_id}` the recording sink has delivered for
  this instance, in delivery order, once dispatch has been quiet for 200 ms
  (nothing pending or in flight, nothing new delivered). Raises when dispatch
  is not quiet within 5 s, so a case never asserts on a list still growing.
  """
  def delivered(config) do
    case settle(config.instance, System.monotonic_time(:millisecond) + @settle_ms, nil, nil) do
      :ok ->
        deliveries(config.instance)

      :timeout ->
        raise "dispatch was not quiet within #{@settle_ms} ms: queue counters " <>
                "#{inspect(queue_counters(config.instance))}, " <>
                "#{length(deliveries(config.instance))} delivered"
    end
  end

  @doc "How many of `tenant`'s hooks the store holds."
  def stored(config, tenant) do
    %{lo: lo, hi: hi} = Keys.family(:hooks)

    {:ok, count} =
      Ankusa.Store.fold(config.instance, :hooks, {lo, hi}, 0, fn _key, bin, n ->
        {:ok, env} = Ankusa.Envelope.from_binary(bin)
        {:cont, if(env.tenant_id == tenant, do: n + 1, else: n)}
      end)

    count
  end

  @doc """
  One sample of `Ankusa.Metrics.scrape/1`, after the gauges have been measured:
  the value of the series called `name` whose labels include `labels`, `nil`
  when none does. Raises when several do: the labels must pick one.
  """
  def metric(config, name, labels \\ []) do
    Ankusa.Metrics.Gauges.measure(config.instance)
    wanted = Map.new(labels, fn {k, v} -> {to_string(k), to_string(v)} end)

    matches =
      config.instance
      |> Ankusa.Metrics.scrape()
      |> String.split("\n", trim: true)
      |> Enum.reject(&String.starts_with?(&1, "#"))
      |> Enum.map(&parse_sample/1)
      |> Enum.filter(fn {sample, sample_labels, _value} ->
        sample == name and Map.take(sample_labels, Map.keys(wanted)) == wanted
      end)

    case matches do
      [] -> nil
      [{_name, _labels, value}] -> value
      many -> raise "#{length(many)} series of #{name} match #{inspect(labels)}"
    end
  end

  @doc "Stops the instance and starts it again on the same `data_dir`; returns the config."
  def restart(config) do
    stop(config)
    start(config)
  end

  @doc "Stops the instance, keeping its `data_dir`."
  def stop(config) do
    case :ets.take(@table, {:instance, config.instance}) do
      [{_key, pid}] -> if Process.alive?(pid), do: Supervisor.stop(pid, :normal, 60_000)
      [] -> :ok
    end

    :ok
  end

  @doc "Stops every instance a case left running, removes their data and forgets their deliveries."
  def reap do
    for [instance] <- :ets.match(@table, {{:instance, :"$1"}, :_}),
        do: stop(%{instance: instance})

    for [dir] <- :ets.match(@table, {{:dir, :"$1"}, :_}), do: File.rm_rf(dir)
    :ets.match_delete(@table, {{:dir, :_}, :_})
    :ets.match_delete(@table, {{:delivery, :_, :_}, :_})
    :ok
  end

  # ── internals ─────────────────────────────────────────────────────────────

  # Not linked to the case: `reap/0` owns the stop.
  defp start(config) do
    {:ok, pid} = Ankusa.Instance.start_link(config)
    Process.unlink(pid)
    :ets.insert(@table, {{:instance, config.instance}, pid})
    config
  end

  # The instance name is the drill's own, one atom per booted node.
  defp unique_instance, do: :"drill_#{System.unique_integer([:positive])}"

  defp conn(method, path, body, headers) do
    method
    |> Plug.Test.conn(path, body)
    |> Plug.Conn.put_req_header("content-type", "application/json")
    |> then(fn conn ->
      Enum.reduce(headers, conn, fn {k, v}, conn -> Plug.Conn.put_req_header(conn, k, v) end)
    end)
  end

  defp respond(%Plug.Conn{status: status, resp_body: body, resp_headers: headers}) do
    decoded =
      case JSON.decode(body || "") do
        {:ok, value} -> value
        {:error, _} -> if body in [nil, ""], do: nil, else: body
      end

    {status, decoded, headers}
  end

  defp deliveries(instance) do
    @table
    |> :ets.match({{:delivery, instance, :_}, :"$1"})
    |> Enum.map(fn [delivery] -> delivery end)
  end

  # Quiet: nothing pending or in flight in the queue, and the count of
  # deliveries unchanged for `@quiet_ms`.
  defp settle(instance, deadline, last_count, quiet_since) do
    now = System.monotonic_time(:millisecond)
    count = length(deliveries(instance))
    idle? = idle?(instance)

    quiet_since =
      if idle? and count == last_count, do: quiet_since || now, else: nil

    cond do
      quiet_since != nil and now - quiet_since >= @quiet_ms -> :ok
      now >= deadline -> :timeout
      true -> Process.sleep(20) && settle(instance, deadline, count, quiet_since)
    end
  end

  defp idle?(instance) do
    case queue_counters(instance) do
      %{pending: pending, inflight: inflight} -> pending <= 0 and inflight <= 0
      {:error, _} -> false
    end
  end

  defp queue_counters(instance) do
    case Ankusa.Queue.Deliveries.Counters.read(instance, 0) do
      {:ok, counters} -> Map.take(counters, [:pending, :inflight])
      {:error, _} = error -> error
    end
  end

  # `name{k="v",…} value`, label values possibly holding spaces and escapes.
  defp parse_sample(line) do
    [_, name, labels, value] =
      Regex.run(~r/^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)/, line, capture: :all)

    labels =
      ~r/([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"/
      |> Regex.scan(labels)
      |> Map.new(fn [_, k, v] -> {k, v} end)

    {name, labels, number(value)}
  end

  # An integral sample is an integer, so a fact prints `2`, not `2.0`;
  # `NaN` and `±Inf` stay strings.
  defp number(value) do
    case Float.parse(value) do
      {float, ""} -> if float == Float.round(float), do: trunc(float), else: float
      _ -> value
    end
  end
end
