defmodule AnkusaConsole.Fleet.Facts do
  @moduledoc """
  What a node is, and where its state lives: derived from its `/health` and
  `/v1/config` answers by `derive/2`, which keeps these fields and nothing
  else of either body (the config probe, `AnkusaConsole.Fleet.Probe.Config`,
  drops the body once they are derived).

    * `instance` (config), `version` and `roles` (`/health`; sorted, at most
      8);
    * `wal`: `:disk`, `:dual` or `:none` (`:unknown` for anything else);
    * `routes`: `:off` when route management is disabled, `{:shared, store}`
      on `Ankusa.Routes.Store.Redis`, else `:memory` (the node's own table,
      which it forgets on restart but for `routes.seed`);
    * `sources`: `:static` on `Ankusa.SourceStore.Static` (the API cannot
      change them), `{:shared, store}` on `Ankusa.SourceStore.Redis`, else
      `:node`;
    * `overrides` (`rate_limits.overrides`) and `quota_scope`
      (`rate_limits.scope`): `{:fleet, store}` when it is `fleet` and
      `fleet.store` is set, else `:node`;
    * `lifecycle_sinks`: `[%{type, address}]`, at most 16, in the node's
      order; `type` `:nats` (address: the subject), `:kafka` (the topic),
      `:redis` (the channel), or `:other` (the sink's module);
    * `metrics_detail`: `:tenant`, `:source`, `:none` or `:unknown`;
    * `routes_port`: `routes.admin.port`, the port the node's route-management
      listener binds (which the console may reach through another);
    * `routing`: `:path`, `:tenant_path` or `:custom`, from
      `route_resolver.module`, and its `prefix` (the path segments before the
      source, joined with `/`, `""` for none; `nil` under `:custom`);
    * `config_sources`: the ids of the sources the node's config file defines
      (`source_store.opts.sources`), sorted, the first 200, and
      `config_source_count`, how many there are.

  A `store` is `{module, url, namespace}`: the module, its URL as `/v1/config`
  shows it (a password redacted), and its namespace, or the namespace the node
  takes when it is not set (`ankusa:routes:<instance>`,
  `ankusa:sources:<instance>`, `ankusa:fleet:<instance>`). Two nodes share
  state only when their stores are equal.

  Nothing a node sends becomes an atom, and every binary kept is a copy, so a
  snapshot holds no reference into the body it came from.
  """

  @max_roles 8
  @max_sinks 16
  @max_config_sources 200
  @default_prefix "webhooks"

  # The namespace each Redis store takes when its opts give none, by module
  # (packages/ankusa_redis).
  @default_namespaces %{
    "Ankusa.Routes.Store.Redis" => "ankusa:routes:",
    "Ankusa.SourceStore.Redis" => "ankusa:sources:",
    "Ankusa.RateLimiter.Store.Redis" => "ankusa:fleet:"
  }

  defstruct instance: nil,
            version: nil,
            roles: [],
            wal: :unknown,
            routes: :off,
            sources: :node,
            overrides: :node,
            quota_scope: :node,
            lifecycle_sinks: [],
            metrics_detail: :unknown,
            routes_port: nil,
            routing: :custom,
            prefix: nil,
            config_sources: [],
            config_source_count: 0

  @type store :: {module :: String.t(), url :: String.t() | nil, namespace :: String.t() | nil}

  @type sink :: %{type: :nats | :kafka | :redis | :other, address: String.t() | nil}

  @type t :: %__MODULE__{
          instance: String.t() | nil,
          version: String.t() | nil,
          roles: [String.t()],
          wal: :disk | :dual | :none | :unknown,
          routes: :off | :memory | {:shared, store()},
          sources: :static | :node | {:shared, store()},
          overrides: :node | {:fleet, store()},
          quota_scope: :node | {:fleet, store()},
          lifecycle_sinks: [sink()],
          metrics_detail: :tenant | :source | :none | :unknown,
          routes_port: :inet.port_number() | nil,
          routing: :path | :tenant_path | :custom,
          prefix: String.t() | nil,
          config_sources: [String.t()],
          config_source_count: non_neg_integer()
        }

  @doc """
  The facts of a node from its `/health` body and its `/v1/config` body, both
  decoded JSON. A key that is missing or of another shape gives the field's
  default; nothing raises.
  """
  @spec derive(term(), term()) :: t()
  def derive(health, config) do
    health = map(health)
    config = map(config)
    instance = text(config["instance"])
    {routing, prefix} = routing(map(config["route_resolver"]))
    {config_sources, count} = config_sources(map(config["source_store"]))

    %__MODULE__{
      instance: instance,
      version: text(health["version"]),
      roles: roles(health["roles"]),
      wal: wal(config["wal"]),
      routes: routes(map(config["routes"]), instance),
      sources: sources(map(config["source_store"]), instance),
      overrides: fleet_scoped(get(config, ["rate_limits", "overrides"]), config, instance),
      quota_scope: fleet_scoped(get(config, ["rate_limits", "scope"]), config, instance),
      lifecycle_sinks: sinks(get(config, ["lifecycle", "sinks"])),
      metrics_detail: metrics_detail(get(config, ["metrics", "detail"])),
      routes_port: port(get(config, ["routes", "admin", "port"])),
      routing: routing,
      prefix: prefix,
      config_sources: config_sources,
      config_source_count: count
    }
  end

  defp roles(roles) when is_list(roles) do
    roles
    |> Enum.filter(&is_binary/1)
    |> Enum.take(@max_roles)
    |> Enum.map(&copy/1)
    |> Enum.sort()
  end

  defp roles(_roles), do: []

  defp wal("disk"), do: :disk
  defp wal("dual"), do: :dual
  defp wal("none"), do: :none
  defp wal(_wal), do: :unknown

  defp routes(%{"enabled" => true} = routes, instance) do
    case map(routes["store"]) do
      %{"module" => "Ankusa.Routes.Store.Redis"} = store -> {:shared, store(store, instance)}
      _memory -> :memory
    end
  end

  defp routes(_routes, _instance), do: :off

  defp sources(source_store, instance) do
    case source_store["module"] do
      "Ankusa.SourceStore.Static" -> :static
      "Ankusa.SourceStore.Redis" -> {:shared, store(source_store, instance)}
      _node -> :node
    end
  end

  defp fleet_scoped("fleet", config, instance) do
    case map(config["fleet"])["store"] do
      %{"module" => module} = store when is_binary(module) -> {:fleet, store(store, instance)}
      _none -> :node
    end
  end

  defp fleet_scoped(_scope, _config, _instance), do: :node

  defp store(%{"module" => module} = store, instance) do
    opts = map(store["opts"])
    {copy(module), text(opts["url"]), namespace(module, text(opts["namespace"]), instance)}
  end

  defp namespace(_module, namespace, _instance) when is_binary(namespace), do: namespace

  defp namespace(module, nil, instance) do
    case Map.fetch(@default_namespaces, module) do
      {:ok, base} when is_binary(instance) -> base <> instance
      _unknown -> nil
    end
  end

  defp sinks(sinks) when is_list(sinks) do
    sinks
    |> Enum.filter(&match?(%{"module" => module} when is_binary(module), &1))
    |> Enum.take(@max_sinks)
    |> Enum.map(&sink/1)
  end

  defp sinks(_sinks), do: []

  defp sink(%{"module" => module} = sink) do
    opts = map(sink["opts"])

    case module do
      "Ankusa.Sink.NATS" -> %{type: :nats, address: text(opts["subject"])}
      "Ankusa.Sink.Kafka" -> %{type: :kafka, address: text(opts["topic"])}
      "Ankusa.Sink.Redis" -> %{type: :redis, address: text(opts["channel"])}
      _other -> %{type: :other, address: copy(module)}
    end
  end

  defp metrics_detail("tenant"), do: :tenant
  defp metrics_detail("source"), do: :source
  defp metrics_detail("none"), do: :none
  defp metrics_detail(_detail), do: :unknown

  defp port(port) when is_integer(port) and port in 1..65_535, do: port
  defp port(_port), do: nil

  defp routing(%{"module" => "Ankusa.RouteResolver.Path"} = resolver),
    do: {:path, prefix(resolver)}

  defp routing(%{"module" => "Ankusa.RouteResolver.TenantPath"} = resolver),
    do: {:tenant_path, prefix(resolver)}

  defp routing(_resolver), do: {:custom, nil}

  defp prefix(resolver) do
    case map(resolver["opts"])["prefix"] do
      # `[]` is a prefix of its own: hooks are posted at the root.
      segments when is_list(segments) ->
        if Enum.all?(segments, &is_binary/1),
          do: Enum.join(segments, "/"),
          else: @default_prefix

      _default ->
        @default_prefix
    end
  end

  defp config_sources(source_store) do
    case map(source_store["opts"])["sources"] do
      %{} = sources ->
        ids = sources |> Map.keys() |> Enum.sort()
        {ids |> Enum.take(@max_config_sources) |> Enum.map(&copy/1), length(ids)}

      _none ->
        {[], 0}
    end
  end

  defp get(map, [key]), do: map(map)[key]
  defp get(map, [key | rest]), do: get(map(map)[key], rest)

  defp map(%{} = map), do: map
  defp map(_other), do: %{}

  defp text(value) when is_binary(value), do: copy(value)
  defp text(_value), do: nil

  # Facts outlive the response: keep no reference into its body.
  defp copy(binary), do: :binary.copy(binary)
end
