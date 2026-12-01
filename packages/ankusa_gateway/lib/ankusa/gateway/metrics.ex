defmodule Ankusa.Gateway.Metrics do
  @moduledoc """
  The gateway's Prometheus series.

  A standalone gateway serves them itself: with `metrics.enabled` its tree
  runs a reporter over `standalone/1` (this module's series, the claim
  engine's, and `ankusa_instance_subtree_down_total`) and a listener on
  `metrics.port` (`Ankusa.Gateway.Metrics.Router`). Embedded in a host that
  has its own Prometheus reporter, add `metrics/1`'s definitions to that
  reporter instead (an Ankusa node takes this module in `metrics.extra`).

    * `ankusa_gateway_requests_total{instance,api,status}` — authorized
      requests answered, by API and status.
    * `ankusa_gateway_request_duration_seconds{instance,api}` — their duration.
    * `ankusa_gateway_authn_total{instance,authenticator,result,cached}` —
      authentications, by the authenticator that decided.
    * `ankusa_gateway_authz_decisions_total{instance,policy,action,decision,cached}`
      and `ankusa_gateway_authz_duration_seconds{instance,policy}` — policy
      decisions.
    * `ankusa_gateway_calls_total{instance,caller,result}` and
      `ankusa_gateway_call_duration_seconds{instance,caller}` — runs of each
      remote backend's `Ankusa.Gateway.Caller`; `ankusa_gateway_caller_limit`,
      `_inflight`, `_queued` its state, and
      `ankusa_gateway_caller_breaker_transitions_total{instance,caller,state}`.
    * `ankusa_gateway_cache_entries` and `ankusa_gateway_cache_bytes`
      `{instance,cache}` — the `authn`, `authz` and `acl` caches.
    * `ankusa_gateway_objects_inflight_bytes{instance}` — object bytes the
      objects API holds in memory now.
    * `ankusa_gateway_shares_total{instance,action,result}` — sharing
      mutations (`grant_create`, `grant_revoke`, `link_create`, and
      `acl_cleanup` when a deleted object's ACL document could not be removed).
    * `ankusa_gateway_table_refreshes_total{instance,authorizer,result}` — a
      `table` authorizer's snapshot loads, by outcome, and
      `ankusa_gateway_table_rows` / `ankusa_gateway_table_bytes`
      `{instance,authorizer}` — the last published snapshot.

  Every label value is fixed or operator configuration: nothing a caller sends
  (a tenant, a claim id, a method) is a label.
  """

  alias Ankusa.Gateway.ClaimCheck

  import Telemetry.Metrics

  # The claims API answers at up to `claim_check.read_deadline_ms` (5 s by
  # default): the tail this histogram exists for sits past 2.5 s.
  @seconds_buckets [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]
  # A policy decision is microseconds from the cache, milliseconds from a
  # remote backend.
  @authz_buckets [
    0.00005,
    0.0001,
    0.00025,
    0.0005,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1
  ]

  @doc """
  The definitions of a standalone gateway's `/metrics`: the claim engine's
  (`Ankusa.Gateway.ClaimCheck.Metrics.metrics/1`), the gateway's own
  (`metrics/1`), and `ankusa_instance_subtree_down_total{instance,domain}`,
  the outages of its failure domains (`Ankusa.Gateway.Isolated`).
  """
  @spec standalone(atom()) :: [Telemetry.Metrics.t()]
  def standalone(instance) do
    ClaimCheck.Metrics.metrics(instance) ++
      metrics(instance) ++
      [
        counter(
          "ankusa.instance.subtree_down.total",
          scope(instance,
            event_name: [:ankusa, :instance, :subtree_down],
            tags: [:instance, :domain]
          )
        )
      ]
  end

  @doc "The registered name of `instance`'s standalone reporter."
  @spec reporter_name(atom()) :: atom()
  # The instance name is operator config: one atom per gateway, never request input.
  # sobelow_skip ["DOS.BinToAtom"]
  def reporter_name(instance), do: :"ankusa_gateway_metrics_#{instance}"

  @doc """
  The child spec of `instance`'s standalone reporter: a
  `TelemetryMetricsPrometheus.Core` over `standalone/1`, named
  `reporter_name/1`. Start `Ankusa.Gateway.Metrics.Scraper` beside it: it
  renders the reporter (`scrape/1`) and folds its histogram samples.
  """
  @spec reporter_child_spec(atom()) :: {module(), keyword()}
  def reporter_child_spec(instance) do
    {TelemetryMetricsPrometheus.Core,
     name: reporter_name(instance), metrics: standalone(instance), start_async: false}
  end

  @doc """
  The Prometheus text exposition of `instance`'s standalone reporter. Renders
  run one at a time, in `Ankusa.Gateway.Metrics.Scraper`.
  """
  @spec scrape(atom()) :: String.t()
  def scrape(instance), do: Ankusa.Gateway.Metrics.Scraper.scrape(instance)

  @doc """
  The gateway's own definitions, scoped to `instance`: what a host's reporter
  takes (an Ankusa node's `metrics.extra`).
  """
  @spec metrics(atom()) :: [Telemetry.Metrics.t()]
  def metrics(instance) do
    [
      counter(
        "ankusa.gateway.requests.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :request],
          tags: [:instance, :api, :status]
        )
      ),
      distribution(
        "ankusa.gateway.request.duration.seconds",
        scope(instance,
          event_name: [:ankusa, :gateway, :request],
          measurement: &duration_seconds/1,
          unit: :second,
          tags: [:instance, :api],
          reporter_options: [buckets: @seconds_buckets]
        )
      ),
      counter(
        "ankusa.gateway.authn.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :authn],
          tags: [:instance, :authenticator, :result, :cached]
        )
      ),
      counter(
        "ankusa.gateway.authz.decisions.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :authz],
          tags: [:instance, :policy, :action, :decision, :cached]
        )
      ),
      distribution(
        "ankusa.gateway.authz.duration.seconds",
        scope(instance,
          event_name: [:ankusa, :gateway, :authz],
          measurement: &duration_seconds/1,
          unit: :second,
          tags: [:instance, :policy],
          reporter_options: [buckets: @authz_buckets]
        )
      ),
      counter(
        "ankusa.gateway.calls.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :call],
          tags: [:instance, :caller, :result]
        )
      ),
      distribution(
        "ankusa.gateway.call.duration.seconds",
        scope(instance,
          event_name: [:ankusa, :gateway, :call],
          measurement: &duration_seconds/1,
          unit: :second,
          tags: [:instance, :caller],
          reporter_options: [buckets: @seconds_buckets]
        )
      ),
      counter(
        "ankusa.gateway.shares.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :share],
          tags: [:instance, :action, :result]
        )
      ),
      counter(
        "ankusa.gateway.caller.breaker.transitions.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :caller_breaker],
          tags: [:instance, :caller, :state]
        )
      )
    ] ++
      caller_gauges(instance) ++
      cache_gauges(instance) ++
      [
        last_value(
          "ankusa.gateway.objects.inflight.bytes",
          scope(instance,
            event_name: [:ankusa, :gateway, :objects_state],
            measurement: :inflight_bytes,
            tags: [:instance]
          )
        )
      ] ++ table_metrics(instance)
  end

  defp table_metrics(instance) do
    [
      counter(
        "ankusa.gateway.table.refreshes.total",
        scope(instance,
          event_name: [:ankusa, :gateway, :table_refresh],
          tags: [:instance, :authorizer, :result]
        )
      )
    ] ++
      for measurement <- [:rows, :bytes] do
        last_value(
          "ankusa.gateway.table.#{measurement}",
          scope(instance,
            event_name: [:ankusa, :gateway, :table_refresh],
            measurement: measurement,
            tags: [:instance, :authorizer]
          )
        )
      end
  end

  defp caller_gauges(instance) do
    for measurement <- [:limit, :inflight, :queued] do
      last_value(
        "ankusa.gateway.caller.#{measurement}",
        scope(instance,
          event_name: [:ankusa, :gateway, :caller_state],
          measurement: measurement,
          tags: [:instance, :caller]
        )
      )
    end
  end

  defp cache_gauges(instance) do
    for measurement <- [:entries, :bytes] do
      last_value(
        "ankusa.gateway.cache.#{measurement}",
        scope(instance,
          event_name: [:ankusa, :gateway, :cache_state],
          measurement: measurement,
          tags: [:instance, :cache]
        )
      )
    end
  end

  @doc """
  The options every definition of `instance` shares: only events whose
  `:instance` metadata is `instance` (ANDed with `opts[:keep]`), and label
  values normalized to bounded strings.
  """
  @spec scope(atom(), keyword()) :: keyword()
  def scope(instance, opts), do: scoped(&(&1[:instance] == instance), opts)

  # What every definition shares: only this instance's events (ANDed with a
  # metric's own `:keep`), and bounded label values.
  defp scoped(own, opts) do
    keep =
      case opts[:keep] do
        nil -> own
        keep -> &(own.(&1) and keep.(&1))
      end

    tags = Keyword.get(opts, :tags, [])
    Keyword.merge(opts, keep: keep, tag_values: &normalize(&1, tags))
  end

  # `Telemetry.Metrics` calls this with the whole metadata map; only the metric's
  # own `tags` are read from what it returns, so only those are normalized. A tag
  # the metadata lacks stays absent.
  defp normalize(meta, tags) do
    Enum.reduce(tags, %{}, fn tag, acc ->
      case meta do
        %{^tag => value} -> Map.put(acc, tag, normalize_value(value))
        _ -> acc
      end
    end)
  end

  defp normalize_value(v) when is_binary(v), do: v

  defp normalize_value(v) when is_atom(v) do
    case Atom.to_string(v) do
      "Elixir." <> _ -> inspect(v)
      _ -> v
    end
  end

  defp normalize_value({tag, _rest}), do: tag
  defp normalize_value(v) when is_integer(v), do: Integer.to_string(v)
  defp normalize_value(_other), do: :other

  @doc false
  def duration_seconds(%{duration: native}) when is_integer(native) do
    System.convert_time_unit(native, :native, :microsecond) / 1_000_000
  end
end
