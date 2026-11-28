defmodule Ankusa.Gateway.ClaimCheck.Metrics do
  @moduledoc """
  The claim engine's `Telemetry.Metrics` definitions for one instance: check-in
  and redeem outcomes, claim-store breaker transitions, store faults, reads by
  kind and source, object-store retries, and the reader's per-store limit,
  in-flight requests and queue.

  Every definition keeps only the instance's own events and bounds its label
  values (`Ankusa.Gateway.Metrics.scope/2`).
  """

  import Telemetry.Metrics

  import Ankusa.Gateway.Metrics, only: [scope: 2]

  @doc "The six claim-engine counters and the reader's gauges of `instance`."
  @spec metrics(atom()) :: [Telemetry.Metrics.t()]
  def metrics(instance) do
    [
      counter(
        "ankusa.claim_check.operations.total",
        scope(instance,
          event_name: [:ankusa, :claim_check, :check_in],
          tags: [:instance, :result]
        )
      ),
      counter(
        "ankusa.claim_check.redeems.total",
        scope(instance,
          event_name: [:ankusa, :claim_check, :redeem],
          tags: [:instance, :result]
        )
      ),
      counter(
        "ankusa.claim_check.store_breaker.transitions.total",
        scope(instance,
          event_name: [:ankusa, :claim_check, :store_breaker],
          tags: [:instance, :store, :state]
        )
      ),
      counter(
        "ankusa.claim_check.failures.total",
        scope(instance, event_name: [:ankusa, :claim_check, :failure], tags: [:instance, :op])
      ),
      counter(
        "ankusa.claim_check.reads.total",
        scope(instance,
          event_name: [:ankusa, :claim_check, :read],
          tags: [:instance, :kind, :source, :result]
        )
      ),
      counter(
        "ankusa.blob_store.retries.total",
        scope(instance,
          event_name: [:ankusa, :blob_store, :retry],
          tags: [:instance, :status]
        )
      )
    ] ++ read_gauges(instance)
  end

  @doc """
  The gateway reader's per-store state, every second
  (`[:ankusa, :claim_check, :read_state]`): its limit, store requests in
  flight and reads queued, tagged by instance and store.
  """
  @spec read_gauges(atom()) :: [Telemetry.Metrics.t()]
  def read_gauges(instance) do
    for measurement <- [:limit, :inflight, :queued] do
      last_value(
        "ankusa.claim_check.read.#{measurement}",
        scope(instance,
          event_name: [:ankusa, :claim_check, :read_state],
          measurement: measurement,
          unit: :unit,
          tags: [:instance, :store]
        )
      )
    end
  end
end
