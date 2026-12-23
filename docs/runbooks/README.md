# Runbooks

One page per alert family in [`deploy/monitoring/prometheus-rules.yaml`](https://github.com/jamescarr/ankusa/blob/main/deploy/monitoring/prometheus-rules.yaml). Every alert's `runbook_url` points at one of these, and every page lists its alerts on an `Alerts:` line. Each page has the same four sections: **Symptom** (what the operator or the provider sees), **Metric** (what to look at to tell causes apart), **Action** (what to do, cause by cause) and **Verification** (how to know it worked). `mise run check:monitoring` fails when an alert has no page, a page lacks a section, or the two disagree.

The dashboard is [`deploy/monitoring/grafana/ankusa.json`](https://github.com/jamescarr/ankusa/blob/main/deploy/monitoring/grafana/ankusa.json); its sections are named for the runbooks they lead to. The thresholds are the SLO table's ([architecture](../architecture.md#slis-and-slos)), and how to load all three is in [deployment](../deployment.md#monitoring).

| Runbook | Alerts | What it covers |
| --- | --- | --- |
| [ack-slo](ack-slo.md) | `AnkusaAckErrorRatioHigh`, `AnkusaAckLatencySLOBreach`, `AnkusaAckLatencyDegraded`, `AnkusaAckLatencyCritical`, `AnkusaIngestNearCapacity`, `AnkusaDrainBudgetAtRisk` | 503s, slow acks, capacity, the SIGTERM drain's commit budget |
| [backlog-age](backlog-age.md) | `AnkusaBacklogStale`, `AnkusaDeliveryLatencySLOBreach` | deliveries reaching their sinks late |
| [breaker-open](breaker-open.md) | `AnkusaBreakerOpen` | a sink's circuit breaker open |
| [dlq-growth](dlq-growth.md) | `AnkusaDLQGrowing`, `AnkusaDLQFull`, `AnkusaDLQTenantFull`, `AnkusaDLQOverflowFailing` | dead letters piling up; the DLQ ceiling refusing hooks; one tenant refused at its share with `503 dlq_tenant_full`; the DLQ's overflow sink failing |
| [disk-full](disk-full.md) | `AnkusaDiskLow` | the data volume running out |
| [backup-stale](backup-stale.md) | `AnkusaBackupStale` | the checkpoint upload failing or not running |
| [store-write-failed](store-write-failed.md) | `AnkusaStoreWriteFailures`, `AnkusaStoreUnavailable` | the store failing writes, or closed |
| [node-unready](node-unready.md) | `AnkusaSubtreeDown` | a failure domain out of restart budget; reading `/ready` |
| [intake-down](intake-down.md) | `AnkusaIntakeFailures`, `AnkusaIntakeNotReady`, `AnkusaIntakeReconcileStuck` | the intake log of `wal.type: dual` |
| [tenant-overload](tenant-overload.md) | `AnkusaTenantOverload`, `AnkusaRateLimitedRatioHigh` | one tenant refused with `429 tenant_overload`; a fifth of a node's hooks refused with `429 rate_limited` |
| [quarantine-full](quarantine-full.md) | `AnkusaQuarantineNearFull`, `AnkusaQuarantineRefusing` | the quarantine pen filling, or full and refusing with `503 quarantine_full` |
| [fleet-limiter](fleet-limiter.md) | `AnkusaFleetLimiterDegraded` | a node answering its fleet rate limits or dedupe alone, without `fleet.store` |
| [tenant-quota](tenant-quota.md) | `AnkusaTenantHoldFull`, `AnkusaHoldsNearFull`, `AnkusaQuotaCheckpointFailing` | a tenant's hooks past its quota refused for want of room to hold them; held hooks near `quarantine.hold_total_bytes`; quota counts not reaching the store |
| [memory-growth](memory-growth.md) | `AnkusaMemoryGrowth` | the VM's memory climbing |
| [metrics-cardinality](metrics-cardinality.md) | `AnkusaMetricsSeriesOverBudget` | more than 10 000 series on a node |
