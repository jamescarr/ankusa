# A node answers its fleet limits alone

Alerts: `AnkusaFleetLimiterDegraded`

## Symptom

A node with `rate_limits.scope: fleet` or `dedupe.scope: fleet` has not used `fleet.store` (Redis) for the alert's `kind` for 10 minutes. It answers from its own limiter, its own quota counts and its own dedupe index instead ([configuration](../configuration.md#fleet-scope)). The `kind` label says which: `rate_limit` (the tenants' per-second buckets, and with them their period quotas, which ride in the same call) or `dedupe` (the provider event keys).

No hook is refused for it: a store outage never costs an ingest. What is lost is the sharing. While it lasts:

- N nodes admit up to N × each tenant's limit, because every node counts only what it admitted itself.
- N nodes admit up to N × each tenant's period quota on top of what the fleet already counted: a node's own count holds only the hooks it admitted while Redis was gone. `GET /v1/tenants/{tenant}/usage` shows that node's count, with `"degraded": true`, and a quota reset is `503 store_unavailable` until Redis is back.
- A provider retry that lands on another node can be accepted as a second hook. Consumers collapse it on the `idempotency_key`.

One node degraded points at that node's path to Redis. Every node degraded points at Redis.

## Metric

- `ankusa_fleet_limiter_degraded{kind}`: `1` while the kind is answered on the node alone (the breaker is open, or the last call failed). Compare nodes.
- `ankusa_fleet_fallback_total{kind, reason}`: hooks answered alone, per kind: `rate_limit`, `quota` (a hook whose tenant has a period quota, counted on the node alone) and `dedupe`. `reason="error"` is a call that failed or ran over `fleet.timeout_ms`; `reason="breaker_open"` is a hook that made no call at all.
- `ankusa_fleet_breaker_transitions_total{state}`: the breaker opening and closing. Flapping means calls that sometimes fit the budget and sometimes do not.
- `ankusa_fleet_settle_dropped_total{reason}`: dedupe claims that could not be confirmed in the store. A drop costs a delay or a duplicate, never a hook.
- Redis's own latency and errors, from its exporter or `redis-cli --latency` run from the node's network.

## Action

1. Check that the node can reach Redis: DNS, TLS, the password, a network policy. Read the node's log for the warning it writes at most once a minute while degraded. If every node is degraded, look at Redis itself: down, failing over, out of memory, or refusing connections.
2. Check Redis's latency against `fleet.timeout_ms` (20 ms by default). A call over the budget counts as failed. When half (`breaker_failure_rate`) of at least 20 calls (`breaker_min_calls`) in a second (`breaker_window_ms`) fail, the breaker opens for 5 s (`breaker_open_ms`) and then lets one probe call through. Fix the latency before you raise the budget: the budget is what every hook can wait on Redis, it is read at boot, and raising it needs a restart.
3. Nothing needs doing for the hooks themselves. Tell the teams that own the consumers that limits are looser and that duplicates are possible until the alert clears.
4. Recovery is automatic: the first probe that succeeds closes the breaker and the node shares again. It needs no restart.

## Verification

- `ankusa_fleet_limiter_degraded` is `0` for every kind on every node.
- `rate(ankusa_fleet_fallback_total[5m])` is 0.
- The last `ankusa_fleet_breaker_transitions_total` change is `state="closed"`.
