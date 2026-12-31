# Configuration

The container reads one YAML file; the library takes an `%Ankusa.Config{}` and
per-source `%Ankusa.Source{}` structs. Both describe the same pipeline, and the
loader validates every key, range and cross-key rule before the node binds a
port.

This page is the reference: the YAML sections first, then the Elixir structs.
`packages/ankusa_server/config-examples/reference.yml` carries every YAML key
with its default and a comment, and `check-config` proves a file loads without
starting the node.

## Container configuration (YAML)

The image starts with a baked-in demo config at `/etc/ankusa/ankusa.yml`. Mount
yours over it:

```sh
-v "$PWD/ankusa.yml:/etc/ankusa/ankusa.yml:ro"
```

or point `ANKUSA_CONFIG` at another path.

`${VAR}` and `${VAR:-default}` are interpolated from the environment. A
`${VAR}` with no value and no default stops the container at startup and names
the field, so an empty secret can never quietly accept everything an attacker
signs. `${file:/abs/path}` reads a file and `${sm:<provider>:<ref>}` asks a
secret manager; see [Secret sources](#secret-sources). An invalid file exits
`78` (`EX_CONFIG`), a message, not a crash dump.
Check a file before you start the container:

```sh
docker run --rm -v "$PWD/ankusa.yml:/etc/ankusa/ankusa.yml:ro" \
  -e STRIPE_WHSEC jamescarr/ankusa:edge check-config
# => config OK: roles=[:edge, :dispatch, :storage] sources=demo,stripe \
#      wal=disk storage=Ankusa.BlobStore.LocalFS

docker run --rm -v "$PWD/ankusa.yml:/etc/ankusa/ankusa.yml:ro" \
  -e STRIPE_WHSEC jamescarr/ankusa:edge print-config
# => the effective config as JSON, with every secret redacted
```

`version` prints the server and core versions.

A minimal file, one open source and one HTTP sink. The worker here is plain
`http://` on a private network, which sinks may not reach unless the `egress`
block says so; a production sink is an `https://` URL on a public name and needs
no `egress` block (see [Egress](#egress)):

```yaml
egress:
  allow_insecure_http: true
  allow_hosts: [worker]

sources:
  demo:
    verify: {type: none}
    on_verify_failure: accept_flag
    sinks:
      - type: http
        url: http://worker:8080/hooks
        timeout_ms: 5000
        allow_unsigned: true      # demo only: this worker does not verify; see Sinks below
```

### Sections

The top-level map. Each row gives the keys you are most likely to change and
their defaults; the exhaustive list, including every nested key and its range,
is the [key reference](#ankusa-config) below.

| Section | Keys (default) |
| --- | --- |
| `node` | `roles` (`[edge, dispatch, storage]`; under `wal.type: none` the queue's readers — `dispatch`, `storage` — are dropped, so an all-role node becomes `[edge]`), `data_dir` (`/var/lib/ankusa`), `min_free_bytes` (unset = no check; the free bytes `data_dir`'s file system must keep, or `/ready` answers `503` with `disk: failing`; see [`/ready`](deployment.md#running-the-container)), `region` (unset; a non-empty string of at most 64 bytes, e.g. `eu-west-1`: stamped on every queue message as `region` and on the AsyncAPI document as `x-ankusa-region`; core's `dispatch.region`) |
| `config_version` | `2`: the version of the file format. Optional; a file without the key is version 1 and is migrated on load (`claim_check.port`/`ip`/`tls`/`auth`/`max_concurrent_reads`/`integrity_check` move under `gateway`), a newer one is refused. See [Reloading the config](#reloading-the-config) |
| `node` | `roles` (`[edge, dispatch, storage]`; under `wal.type: none` the queue's readers — `dispatch`, `storage` — are dropped, so an all-role node becomes `[edge]`), `data_dir` (`/var/lib/ankusa`), `min_free_bytes` (unset = no check; the free bytes `data_dir`'s file system must keep, or `/ready` answers `503` with `disk: failing`; see [`/ready`](deployment.md#running-the-container)) |
| `log` | `level` (`info`), `format` (`text` \| `json`; `text`), `banner` (`true`; the ASCII-art banner on start, never printed with `format: json`). See [Logs](#logs) |
| `http` | `port` (4000), `max_body_bytes` (8000000), `routing` (`path` \| `tenant_path`), `prefix` (`/webhooks`), `store_headers` (`drop`: `authorization`, `proxy-authorization`, `cookie`, `set-cookie`, `x-api-key`, `x-auth-token`; `hash`: none). See [Stored headers](#stored-headers) |
| `listener` | Limits for every HTTP listener, and the ingest port's TLS: `max_connections` (20000), `num_acceptors` (null = two per scheduler), `read_timeout_ms` (10000), `body_read_timeout_ms` (15000), `request_deadline_ms` (30000), `max_requests_per_connection` (1000), `max_header_count` (64), `max_header_length` (16384), `http2` (`false`), `drain_delay_ms` (5000) and `drain_timeout_ms` (30000: how a SIGTERM drains the node), `tls` (`certfile`, `keyfile`, `cacertfile`, `verify` = `verify_none` \| `verify_peer`, `versions`, `ciphers`). See [Listeners](#listeners-limits-tls-and-mtls) |
| `admin` | `enabled` (`true` in the image, `false` in core), `port` (4002), `ip` (`127.0.0.1`; `0.0.0.0` exposes it, and then needs `auth`), `gauge_interval_ms` (15000; how often the `/metrics` gauges are sampled), `tls` (a TLS block, like `listener.tls`), `auth` (who may call it: `mode` = `none` \| `token` \| `jwt` \| `mtls`, `allow_insecure`, `tokens`, `jwt`, `mtls`; see [Control-plane authentication](#control-plane-authentication)) |
| `metrics` | `enabled` (`false`), `port` (4004), `ip` (`127.0.0.1`), `tls`. A listener that serves only `/metrics`, `/health` and `/ready`. See [A separate metrics listener](#a-separate-metrics-listener) |
| `tracing` | `enabled` (`false`), `otlp_endpoint` (`http://localhost:4318`), `sample_ratio` (`1.0`; 0 to 1). Image only. Starts the OpenTelemetry SDK and the OTLP exporter. See [Tracing](#tracing) |
| `batcher` | `partitions` (4), `max_batch` (256), `max_commits` (64), `group_commit_max_bytes` (4194304), `group_commit_max_records` (1024), `group_commit_delay_ms` (1), `max_delay_ms` (0), `max_queue` (10000), `max_queue_bytes` (268435456) |
| `dispatch` | `batch` (128), `concurrency` (32), `max_inflight` (4096), `max_inflight_bytes` (134217728), `attempt_timeout_ms` (30000), `sink_concurrency` (8; null = only `concurrency`), `breaker_failures` (5; 0 disables breakers), `breaker_open_ms` (30000), `breaker_max_open_ms` (300000), `tenants` (`default` and one entry per tenant id, each any of `max_inflight` (1024), `max_inflight_bytes` (33554432), `concurrency` (16)), `max_retry_after_ms` (3600000; 1000 to 86400000), `retry.base_ms` (100), `retry.max_ms` (300000), `retry.max_attempts` (null: no attempt limit), `retry.jitter` (`true`), `retry.max_elapsed_ms` (86400000, 24 h; 1000 to 2592000000: the wall-clock horizon, see [Retry horizon](delivery.md#retry-horizon)). See [`delivery.md`](delivery.md#a-slow-or-dead-sink) and [Dispatch fairness between tenants](delivery.md#fairness-between-tenants) |
| `wal` | `type` (`disk` \| `dual` \| `none`; the queue's mode — the name is historical; `dual` also confirms every hook in the intake log, see `intake`), `publish_timeout_ms` (`8000`; `wal.type: none` only: the overall deadline every sink must confirm under — keep it below the provider's own timeout) |
| `intake` | The intake log behind `wal.type: dual` ([ADR 0002](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0002-dual-commit-intake-log.md)); read whatever `wal.type` is, required under `dual`. `type` (`kafka`; required under `dual`), `node_id` (required under `dual`; `[a-z0-9._-]{1,64}`, the node's **stable** identity, the same on a replacement; `ANKUSA_INTAKE_NODE_ID`), `fleet` (`default`), `topic` (`ankusa.intake.<fleet>`), `kafka` (`brokers`: a list of `host:port`, required; `tls`: bool; `sasl`: `mechanism` (`plain` \| `scram_sha_256` \| `scram_sha_512`), `username`, `password`; the same shape as a Kafka sink), `publish_timeout_ms` (`2000`; 100–60000, under the batcher's 15 s record deadline: the one publish attempt's deadline), `reconcile_deadline_ms` (`20000`; 1000–600000, and under `fleet.pending_ttl_ms` with `dedupe.scope: fleet`), `breaker_failures` (`3`; 1–100), `probe_ms` (`1000`; 100–60000), `retry_after_s` (`2`; 1–300), `offset_flush_ms` (`1000`; 100–60000), `pending.max_records` (`50000`; 1–10⁷), `pending.max_bytes` (`268435456`), `max_record_bytes` (`10000000`; at least `http.max_body_bytes` + 65536), `recover_on_boot` (`true`), `verify_topic` (`true`; `false` skips the boot check of the topic's settings and the startup line says `intake topic settings UNVERIFIED`). `kafka.sasl` is redacted in `GET /v1/config`. Boot refuses `dual` without `intake.type`, `intake.node_id`, `backup.enabled` and `backup.max_age_ms`. See [Host loss and the intake log](deployment.md#host-loss-and-the-intake-log) |
| `storage` | `type` (`local` \| `s3` \| `gcs`), `roll_bytes` (16777216), `roll_ms` (30000; a partial segment waits this long), `max_segments_per_tick` (16), `key_prefix` (`""`; `name/` parts prepended to every segment key, so nodes can share a bucket), `s3.*` (`bucket`, `region`, `endpoint`, `access_key_id`, `secret_access_key`, `session_token`), `gcs.*` (`bucket`, `endpoint`, `auth` = `metadata` \| `token` \| `none`; `token` is required when `auth: token`) |
| `storage.s3.sse`, `storage.gcs.sse` | `type` (`aes256` \| `kms`), `key_id` (the KMS key; required for `kms` on GCS, optional on S3). Server-side encryption sent on every object this store writes; the same `sse:` key is accepted by the `s3`/`gcs` block of `claim_check.store(s)` and `backup.store`. See [Encryption at rest](storage.md#encryption-at-rest) |
| `storage.s3.*`, `storage.gcs.*` transport options | `timeout_ms` (10000), `upload_timeout_ms` (60000), `op_deadline_ms` (120000), `multipart_threshold_bytes` (8388608), `multipart_part_bytes` (8388608), `retries` (2), `breaker_failures` (5; 0 = no breaker), `breaker_open_ms` (30000), `breaker_slow_ms` (5000), `pool_size` (32), `pool_count` (1), `pool_timeout` (5000). The same keys are accepted by the `s3`/`gcs` block of `claim_check.store(s)` and `backup.store`. Integers, range-checked when the instance starts. See [Conditional writes, retries, checksums, multipart, pools](storage.md#conditional-writes-retries-checksums-multipart-pools) |
| `archive` | `retention_days` (`nil` keeps segment objects; an integer deletes a segment object and its index through the blob store, with the catalogue row, once the newest hook in it is that old). See the key reference for its relation to `storage.catalogue_retention_days` |
| `claim_check` | `pack_max_bytes` (16777216), `retention_days` (null disables the sweeper; else ≥ 1), `store` (unset = the `storage` bucket; same shape as `storage` plus `root` for `type: local`), `stores` (a list of `store`-shaped entries, exclusive with `store`: failover between them), `placement` (`ordered` \| `hash`), `store_cooldown_ms` (30000), `key_layout` (`flat` \| `sharded`), and the claim read engine's tuning: `read_deadline_ms` (5000), `read_timeout_ms` (3000), `read_retries` (1), `read_max_inflight` (48), `read_queue_max` (256), `read_cache_bytes` (134217728; 0 = no cache), `read_cache_max_entry_bytes` (1048576), and signed refs: `ref_signing_keys` (`[]`; a list or a comma-separated string of `[current, previous…]`, each ≥ 16 bytes; use `${VAR}`), `ref_ttl_ms` (null = the retention, else 30 days), `accept_unsigned_refs` (null = only while no key is set). The listener's keys (`port`, `ip`, `tls`, `auth`, `max_concurrent_requests`, `claims.integrity_check`) are the [`gateway` section's](#the-gateway-config_version-2). See [`claim-check.md`](claim-check.md#a-dedicated-claim-store), [Under load](claim-check.md#under-load) and [The reference](claim-check.md#the-reference) |
| `gateway` | The claim-check listener, run by the `claim_check` role (or the `jamescarr/ankusa-gateway` image): `port` (4001), `ip` (`127.0.0.1`), `tls` (a TLS block), `max_concurrent_requests` (1024; 0 = no cap), `auth.allow_insecure` (`false`), `auth.authenticators` (`[]`: at most 8, at most one `mtls`; each `type` `token`, `jwt` or `mtls`), `auth.cache.*` (the authentication cache), `authz.deadline_ms` (250), `authz.cache.*` (the decision cache), `authz.authorizers` (`{name => {type: rules, ...}}` in YAML; a module in Elixir), `authz.policies` (`claims` defaults to the built-in `scopes` step), `claims.enabled` (`true`), `claims.policy` (`claims`), `claims.integrity_check` (`manifest`). See [The gateway](#the-gateway-config_version-2) |
| `backup` | `enabled` (`false`), `interval_ms` (60000), `keep` (3), `store` (unset = the `storage` bucket; same shape as `claim_check.store`), `secondary` (a second store of the same shape: every backup is written to both, restore falls back to it), `timeout_ms` (120000), `verify_interval_ms` (unset = never), `signing_key` (a string or a list, e.g. `["${BACKUP_SIGNING_KEY}"]`: the first signs, any verifies), `final_timeout_ms` (20000), `max_age_ms` (unset = no `/ready` label), `require_fresh` (`false`). Continuous backup of the node's store, restored at boot into an empty `data_dir`; keys go under `storage.key_prefix`. See [`storage.md`](storage.md#backup-and-restore) |
| `routes` | `enabled` (`false`), `max_routes` (1000000), `memory_budget_bytes` (8589934592), `store.type` (`ets` \| `redis`; `store.url`/`store.namespace`/`store.tick_ms`/`store.timeout_ms`/`store.load_timeout_ms` are Redis-only), `cache.*`, `trusted_proxies` (`[]`), `ip_rules.*`, `admin.port` (4003), `admin.ip` (`127.0.0.1`), `admin.tls` (a TLS block), `admin.auth` (like `admin.auth` of the operator API), `log_sample` (100), `ip_denied_status` (403), `seed` (`[]`; each entry takes `id`, `path`, `methods`, `enabled`, `ip_rules`, `metadata`, and any other key is a load error). See [Route management](#route-management) |
| `sources` | One entry per catch-URL source. See below |
| `source_store` | `type` (`static` \| `persistent` \| `redis`; `persistent` adds API-managed sources kept in this node's store, `redis` keeps them in Redis, shared by every node with the same namespace; a `url` with no `type` means `redis`), `url`, `namespace` (`ankusa:sources:<instance>`), `tick_ms` (30000), `timeout_ms` (5000), `load_timeout_ms` (300000) — the last five only with `type: redis`. See [`multi-tenancy.md#dynamic-sources`](multi-tenancy.md#dynamic-sources) |
| `secrets` | `kek` (a 32-byte key, base64, optionally `<id>:<base64>`; use `${VAR}`), `kek_previous` (a list, or one comma-separated string, of keys that may still decrypt). With a `kek`, the secrets of API-managed sources are encrypted before they are stored (`source_store.type: persistent` or `redis`); unset, they are stored as plain JSON. See [Encryption at rest](storage.md#encryption-at-rest). `providers.<name>` (`type: aws` or `vault`, and their settings) and `cache_ttl_ms` (`0`) name the secret managers `${sm:<name>:<ref>}` reads from; see [Secret sources](#secret-sources) |
| `rate_limits` | `default` (`null` = unlimited; **required** with `routing: tenant_path`), `tenants` (`{tenant_id: {rate, burst, ...}}`; a limit may add `bytes_per_second`, `burst_bytes`, `max_body_bytes`, `max_queue`, `max_queue_bytes`, `quota`: `{period: day \| month \| manual, hooks, bytes}`, a period quota, and `hold`: `{max_hooks, max_bytes, days, rate, burst}`, the tenant's share of the quarantine pen's policy class, each key defaulting to the node's `quarantine.*`), `per_ip` (`{rate, burst}` or `null`), `node` (`{rate, burst}` or `null`), `sources` (`default: {bytes_per_second, burst_bytes}`; 100 MB/s, `null` = off), `scope` (`node` \| `fleet`; default `node`), `overrides` (`node` \| `fleet`; default `node`: where the admin API's runtime overrides and suspensions live; `fleet` shares them through `fleet.store`, see [Fleet scope](#fleet-scope); not reloadable). Per node, except the tenant quota under `scope: fleet`. `per_ip`, `node` and `sources` are charged before the body is read; the tenant's after verification. See [Rate limits](#rate-limits) |
| `dedupe` | `scope` (`node` \| `fleet`; default `node`). Where a source's provider event key (its `dedupe:`) collapses: `fleet` claims it in `fleet.store` first. Needs `fleet.store`. See [Fleet scope](#fleet-scope). `max_entries` (100000000) and `max_entries_per_tenant` (30000000), integers ≥ 1: the most live dedupe keys the node, and one tenant, holds; past either a new key is `503 dedupe_quota`, `Retry-After: 60`. `max_json_bytes` (1048576), an integer ≥ 1: the biggest body the request path decodes as JSON, for a source's `json` dedupe, `event_type` or `ordering_key`; a larger body is stored with no dedupe key, no event type and a keyless lane |
| `fleet` | `store` (`{type: redis, url, namespace, pool_size}`; absent with `rate_limits.scope`, `rate_limits.overrides` and `dedupe.scope` all `node`), `timeout_ms` (20; 1–1000), `pending_ttl_ms` (30000), `breaker_window_ms` (1000), `breaker_min_calls` (20), `breaker_failure_rate` (0.5), `breaker_open_ms` (5000). The shared store behind `rate_limits.scope: fleet`, `rate_limits.overrides: fleet` and `dedupe.scope: fleet`. See [Fleet scope](#fleet-scope) |
| `quarantine` | `burst` (100), `rate` (20 per second), `max_bytes` (1 GiB), `retention_days` (14), `hold_total_bytes` (1 GiB), `hold_max_hooks` (10000), `hold_max_bytes` (64 MiB), `hold_rate` (20 per second), `hold_burst` (100). The pen for hooks whose source has `on_verify_failure: quarantine`: one token bucket per source (over it, `429 quarantine_rate_limited`), and a byte cap (a full pen answers `503 quarantine_full`; it never evicts). The `hold_*` keys bound its second class, verified hooks held for a tenant: a ceiling of its own, each tenant's default share of it and each tenant's default write bucket into it. At most 1 000 writes may wait for the pen's disk write at once, of which at most 500 holds (fixed, not keys; past them `503 overload` with `Retry-After: 1`; gauge `ankusa_quarantine_pending`). Per node. See [`delivery.md#quarantine`](delivery.md#quarantine) |
| `audit` | `retention_days` (365, an integer ≥ 1). How long the [audit trail](architecture.md#guarantees-by-component) keeps its rows: an hourly sweep deletes older ones, but never a row a lifecycle sink has not yet seen (`m:lifecycle_cursor`). Read with `GET /v1/audit` (scope `audit:read`). Per node |
| `tenants` | `max` (1000000, an integer from 1 to 4294967294). How many tenants the node's store hands a dense ordinal to ([ADR 0001](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0001-tenant-key-layout.md)); the hook of one past it is refused with `503 {"error":"tenant_limit"}` and `Retry-After: 300`. Tenants it already knows are never refused, and a tenant keeps its ordinal forever. Per node |
| `queue` | `dlq` (`retention_days` 30, `max_rows` 10000000, `max_bytes` 53687091200, and one tenant's share of it, `max_rows_per_tenant` 3000000 and `max_bytes_per_tenant` 16106127360, each at most the node's ceiling of its kind; see [`delivery.md`](delivery.md#retention-and-the-dlq-ceilings); and `overflow_sink`, unset or one sink shaped like a source's, any type, that the reaper publishes each row it evicts to as a dead letter: no `filter`, `{{ }}` template or `ordered`, an `http` one held to `egress` and taking `secret_file:`; see [`delivery.md`](delivery.md#the-overflow-sink)) and `rocksdb`: the RocksDB settings of the node's store, read at open: `block_cache_bytes` (67108864), `bloom_bits_per_key` (10; 0 = off), `max_open_files` (65536; -1 = no limit), `compaction_style` (`level` \| `universal`), `rate_limiter_bytes_per_sec` (0 = unlimited), `max_background_jobs` (4), `write_buffer_bytes` (a map of the column families `default`, `hooks`, `deliveries`, `index`, `archive`, `quarantine`, `audit`, `tenants`, `counters`, each at least 65536). See [`storage.md`](storage.md#rocksdb-tuning-and-the-index-filters) |
| `health` | `sink_error_window_ms` (5000, an integer ≥ 1). `wal.type: none` only: a sink whose last publish failed within this many ms makes `/ready` answer `503` with `sinks: failing`; a sink that publishes again clears itself at once. The other two readiness thresholds live beside the things they measure: `node.min_free_bytes` (the disk floor) and `queue.max_oldest_due_ms` (unset = no check; the oldest due delivery's wait, in ms, past which `/ready` carries `backlog: failing`, a label that never makes the node unready). See [`/ready`](deployment.md#running-the-container) |
| `lifecycle` | `sinks` (required and non-empty when the section is present; omit the section to turn events off). Sinks, shaped like a source's, that receive a CloudEvent when a source or route is created, updated, or deleted. See [AsyncAPI and lifecycle events](asyncapi.md) |
| `egress` | `allow_insecure_http` (`false`: `http` sink URLs fail the load), `deny_cidrs` (loopback, RFC 1918, carrier-grade NAT, link-local, unique-local IPv6 and the unspecified addresses; setting it replaces the list), `allow_cidrs` (`[]`), `allow_hosts` (`[]`), `deny_hosts` (`[metadata.google.internal]`), `pools` (`pool_size` (32), `pool_count` (1), `pool_timeout` (5000), `pool_max_idle_ms` (60000), `conn_max_idle_ms` (30000), `max_pools` (1024), `max_pools_per_tenant` (256), `protocols` (`[http1, http2]`)). Where `type: http` sinks may connect, checked on every attempt; and `egress.pools`, the outbound HTTP connection pools: one per receiver address, bounded in connections, count and idle time. See [Egress](#egress) and [Outbound connection pools](#outbound-connection-pools) |

`storage.s3`/`storage.gcs` are read only when the matching
`type` is set. See
[`config-examples/reference.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/reference.yml)
for every key with its comment and the alternatives.

![The hook's path from provider to sinks and blob store, each stage annotated with the YAML sections that configure it, plus the admin API on 4002 where reloadable keys change at runtime.](diagrams/configuration-map.png)

### The gateway (config_version 2)

The claim-check listener is `Ankusa.Gateway`, from the `ankusa_gateway`
package (Hex `ankusa_gateway`); core does not build it in. `jamescarr/ankusa`
runs it when `node.roles` lists `claim_check`, and the gateway's own image
(`jamescarr/ankusa-gateway`) runs nothing else. The YAML `gateway:` keys:

| Key | Default | Meaning |
| --- | --- | --- |
| `port` | `4001` | The gateway's Bandit port (`ANKUSA_CLAIM_CHECK_PORT`) |
| `ip` | `127.0.0.1` | The address it binds (`ANKUSA_CLAIM_CHECK_IP`): a strict IPv4/IPv6 literal, or an `:inet` tuple. `0.0.0.0` exposes it on every interface, which a container needs before a published port reaches it |
| `tls` | `nil` | A TLS block for the gateway listener, the same keys as `listener.tls` (see [Listeners](#listeners-limits-tls-and-mtls)); `auth` `mtls` needs `verify: verify_peer` and a `cacertfile` |
| `max_concurrent_requests` | `1024` | Requests one gateway serves at once, cache hits included; past it `503 overloaded` with `Retry-After` 1–3 before anything is read. `0` is no cap |
| `auth.allow_insecure` | `false` | Accept the empty chain off loopback: something in front of the listener authenticates every caller |
| `auth.authenticators` | `[]` | The chain, tried in order; at most 8 entries, at most one `mtls`, at most one `introspection` (with nothing that reads the bearer token after it). See below |
| `auth.enrichers` | `[]` | At most 4, in order: groups and claims added to a freshly authenticated principal before it is fingerprinted and cached. See [Enrichers](#enrichers) |
| `auth.cache.ttl_ms` | `60000` | How long an authenticated credential is remembered: a hit skips the chain, the signature check and the issuer peek. Never past the credential's own expiry; `0` = off |
| `auth.cache.negative_ttl_ms` | `5000` | How long a refusal is remembered, by an authenticator whose `cache_negative?/0` says so (one that calls out) |
| `auth.cache.max_entries`, `auth.cache.max_bytes` | `100000`, `33554432` | The authentication cache's bounds; an eviction only costs a re-authentication |
| `authz.deadline_ms` | `250` | The whole policy's budget per request (10–30000): a step past it is `503 authz_unavailable` under `on_unavailable: fail` |
| `authz.cache.max_entries`, `authz.cache.max_bytes` | `200000`, `67108864` | The decision cache's bounds |
| `authz.cache.allow_ttl_ms`, `authz.cache.deny_ttl_ms` | `5000`, `1000` | How long a `:cached`/`:remote` step's allow, and its deny or abstain, is reused (`0` = never) |
| `authz.cache.refresh_ahead` | `true` | A `:remote` decision in the last fifth of its TTL is refreshed in the background |
| `authz.cache.serve_stale_ms` | `0` | How long past its TTL a decision is kept, to answer with when its backend is unavailable (`0` = fail closed) |
| `authz.authorizers` | `%{}` | `%{name => {module, opts}}` in Elixir; in YAML `{type: rules, ...}` or `{type: table, ...}`. `"scopes"` is reserved and always defined |
| `authz.policies` | `%{}` | `%{name => %{mode, steps}}`; `claims` defaults to `%{mode: first, steps: [scopes]}` |
| `claims.enabled` | `true` | Serve `GET`/`HEAD /v1/claims/…`; `false` answers `404 not_found` on those routes |
| `claims.policy` | `claims` | The authorizer policy the claim routes evaluate |
| `claims.integrity_check` | `manifest` | `manifest`: check every whole-claim `GET` against the sha256 its pack's manifest records, and answer `502 integrity_mismatch` rather than send bytes that differ; `off` serves the store's bytes unchecked and sends no digest |
| `spaces` | `%{}` | The objects API's spaces: `%{name => space}`, at most 256. A name matches `[a-z0-9][a-z0-9_-]{0,62}`; `claims` is the claims API's. An empty map serves no space (`404`). See [The objects API](claim-check.md#the-objects-api) |
| `spaces.<name>.store` | required | `{module, opts}`, the store the space's objects live in. In YAML the `claim_check.store` shape: `type: local` (with `root`), `s3` or `gcs`; Azure and OCI stores are Elixir config only, exactly as for claim stores |
| `spaces.<name>.prefix` | `""` | `""` or ending in `/`, at most 512 bytes; a segment may not be empty, `.` or `..`, nor start with `.ankusa`. The store key of an object is this prefix plus its key. Two spaces on one store (equal `store` tuples) may not have overlapping prefixes; two stores that differ in options but name one bucket are the operator's to keep apart |
| `spaces.<name>.policy` | required | A policy of `authz.policies` (the default `claims` counts); every request in the space is decided by it, with `kind: :object` for one object and `kind: :prefix` for a listing |
| `spaces.<name>.max_object_bytes` | `67108864` | 1..4294967295: the largest object written or read whole (`413` on `PUT`, `422 object_too_large` on `GET`, past it) |
| `spaces.<name>.read_first_bytes` | `1048576` | 1024..`max_object_bytes`: the first store read of a `GET`, which also yields the size and the version |
| `spaces.<name>.read_only` | `false` | Refuse `PUT` and `DELETE` with `405 method_not_allowed` |
| `objects.max_inflight_bytes` | `536870912` | Object bytes held in memory at once across requests on one gateway; past it `503 overloaded`. Must be at least every space's `max_object_bytes` |
| `objects.op_deadline_ms` | `30000` | 1000..600000: one store operation's deadline, every attempt included; past it `503 store_unavailable` |
| `objects.timeout_ms` | `10000` | 1..600000: one store request, the store's own `timeout_ms` overridden |
| `objects.retries` | `1` | 0..10: extra attempts after a transient store failure, the store's own `retries` overridden |
| `sharing.enabled` | `false` | Serve the Sharing API (`/v1/spaces/…`), define the `grants` authorizer, append the `link` authenticator, and record ownership on `PUT`. See [Sharing](claim-check.md#sharing) |
| `sharing.signing_keys` | `[]` | The share-link HMAC-SHA256 keys, `[current, previous…]`, each at least 16 bytes; in YAML a list or one comma-separated string. Required non-empty when `enabled`: the first signs, any verifies. Redacted by `print-config` |
| `sharing.link_max_ttl_s` | `604800` | 1..31536000: the longest a share link may live (`expires_in_s` past it is `400 invalid_link`) |
| `sharing.acl_cache_ttl_ms` | `2000` | 0..60000: how long a node reuses an ACL document and an object's owner; the cross-node bound of a revocation and of a re-created object's old grants (`0` reads the store every time) |
| `sharing.acl_cache_max_entries`, `sharing.acl_cache_max_bytes` | `100000`, `67108864` | The ACL cache's bounds; an eviction only costs a store read |
| `sharing.max_grants_per_resource` | `256` | 1..1024: live grants one object or prefix may hold; past it `409 too_many_grants` |

An authenticator is one list entry with a `type` and a `name` (default
`"<type>-<index>"`, `[a-z][a-z0-9_-]{0,31}`, unique in the chain). A bearer
that matches no entry falls through to the next authenticator:

```yaml
gateway:
  port: 4001
  ip: 0.0.0.0
  auth:
    authenticators:
      - type: token
        tokens:
          - {id: worker, token: "${CLAIM_TOKEN}", scopes: [claims:read, "tenant:*"]}
      - type: jwt
        issuer: "https://login.example.com/"
        audience: ankusa
        jwks_url: "https://login.example.com/.well-known/jwks.json"
      - type: mtls
        subject_map:
          "cn:worker.internal": {scopes: [claims:read, "tenant:*"]}
```

- `token`: `tokens` is a list of `%{id, sha256 | token, scopes, groups, claims}`.
  The plaintext `token` is hashed at load (that is what `ANKUSA_CLAIM_CHECK_TOKEN`
  sets); prefer `sha256`.
- `jwt`: core's `admin.auth.jwt` keys (`issuer`, `audience`, `jwks_url`,
  `keys`, `refresh_ms`, `min_refresh_ms`, `leeway_s`, `scope_claim`,
  `tenants_claim`) plus `groups_claim` (`groups`), `header`
  (`authorization`) and `subject_prefix` (`""`, at most 64 bytes, prepended to
  `sub` to form the principal id). Several `jwt` authenticators may share one
  chain, one per issuer: a token is routed by its unverified `iss`.
- `mtls`: `subject_map` maps a certificate identity (`cn:…`, or a subject
  alternative name as `dns:`/`email:`/`uri:`/`ip:`) to a list of scopes or a
  map with `scopes` and `groups`.
- `okta`: Okta's issuer layout, expanded at boot into a `jwt` or an
  `introspection` authenticator — no network at boot. `domain` (required) and
  `authorization_server` (`default`) name the issuer:
  `https://<domain>/oauth2/<server>` with its `/v1/keys` as `jwks_url`, and
  `audience` is required. `authorization_server: org` selects Okta's org
  authorization server, whose access tokens are opaque: that form becomes an
  `introspection` authenticator for `https://<domain>/oauth2/v1/introspect`
  checking `iss: https://<domain>`, and needs `client_id` and `client_secret`.
  Any `jwt` or `introspection` option in the entry (`subject_prefix`,
  `groups_claim`, `keys`, `timeout_ms`, …) overrides what the expansion
  derives.
- `introspection`: RFC 7662 token introspection for identity providers whose
  access tokens are not JWTs. `url` (https, or http to loopback), `client_id`
  and `client_secret` are required; `issuer` and `audience` check the
  response's `iss`/`aud`; `subject_claim` (`sub`), `scope_claim`,
  `tenants_claim` and `groups_claim` name the principal's parts, and
  `subject_prefix` applies as for `jwt`. The response is the principal's
  claims; its `exp` is the expiry (a minute when absent). One call process per
  authenticator coalesces concurrent requests for one token, and an inactive
  token's refusal is cached for `auth.cache.negative_ttl_ms`.

In Elixir config (`Ankusa.Gateway.Config`) an entry's `type` may also be a
module implementing `Ankusa.Gateway.Authenticator`; YAML takes these five.
With `gateway.sharing.enabled` one more, `link`, is appended by the gateway
itself: it accepts a share link (`link`, `exp` and `sig` in the query of a
`GET`/`HEAD` of one object) and answers `410 link_expired` past its `exp`.

```yaml
gateway:
  auth:
    authenticators:
      - type: okta
        domain: acme.okta.com
        authorization_server: default
        audience: api://default
    enrichers:
      - type: okta_groups
        domain: acme.okta.com
        api_token: "${OKTA_API_TOKEN}"
        only: [okta]
```

An empty chain gives every request the anonymous operator principal, legal only
on loopback or with `allow_insecure: true`; the gateway logs a warning at start.
The authenticators answer `401` when a credential of their form is wrong, `503
auth_unavailable` when an identity provider that had to be asked does not
answer, and the policy engine answers `403 forbidden` or `503
authz_unavailable`. Authorization is the `authz` block: the cache below,
policies, the built-in `scopes` rule, the `rules` authorizer, and a module
when YAML is not enough.

#### Enrichers

`gateway.auth.enrichers` (at most 4, in order) runs after an authenticator
accepts a credential and before the principal is fingerprinted and cached: it
adds groups and claims, so a `rules` predicate can read groups the token does
not carry. An enricher that cannot answer is `503 auth_unavailable`, or — with
`on_unavailable: skip` — the principal is used unenriched and cached for
`auth.cache.negative_ttl_ms` instead of `auth.cache.ttl_ms`.

| Key | Default | Meaning |
| --- | --- | --- |
| `only` | `[]` | The authenticators it runs after; empty is every one |
| `on_unavailable` | `fail` | `fail`: `503 auth_unavailable`; `skip`: continue unenriched |
| `ttl_ms` | `60000` | How long the enricher's groups and claims are reused (1000..86400000) — `ttl_ms`, not `auth.cache.ttl_ms`, is how long a group removed at the source can still be seen |
| `timeout_ms` | `2000` | The enricher's budget per call (100..30000) |

Two ship:

- `okta_groups`: `GET https://<domain>/api/v1/users/<id>/groups` with an Okta
  API token (`api_token`, sent as `Authorization: SSWS`), paging through the
  `link` header while it stays on that host, up to `max_groups` (500). `user_id`
  is a template (`{{ claims.uid }}` by default) naming the user; one that does
  not render leaves the principal unchanged. A `404` leaves it unchanged too.
- `http`: `GET` a JSON API of your own. `url` is compiled with the origin
  literal (`https`, or `http` to loopback): only the path and query may be
  templated, and every substituted value is percent-encoded. `headers` (at most
  16, redacted in `print-config`); `groups_path` and `claims_path` are dotted
  paths into the response — a string or a list of strings added to the groups
  (1000 in total), and an object merged under the token's claims without
  overriding them. One of the two is required.

#### The authentication cache

Each authenticator's answer is kept under `{its index, sha256(credential)}`:
a hit ends the chain at the first authenticator that reads that credential —
no issuer peek, no signature check — restoring the principal, its
`principal_via` type and its subject key (the fingerprint the decision caches
key on). An entry lives `auth.cache.ttl_ms`, never past the credential's own
expiry; `0` turns the cache off. A refusal is kept
`auth.cache.negative_ttl_ms` only by an authenticator that calls out, and only
its hash is ever stored. A credential over 16 KiB is not one: that
authenticator is passed over.

#### Authorization

`gateway.authz` decides what a request may do. A **policy** is a mode and an
ordered list of steps over named authorizers; the claim routes evaluate
`gateway.claims.policy` (`claims` unless you define another):

| Mode | Decides |
| --- | --- |
| `first` (default) | steps in order; the first `allow` or `deny` wins |
| `all` | the first `deny` wins; allowed when at least one step allowed and none denied |
| `any` | the first `allow` wins; otherwise deny |

In every mode, every step abstaining is `deny`. A step is an authorizer name,
or `%{use: <name>, on_unavailable: fail \| abstain \| deny}`: `fail` (the
default) answers `503 authz_unavailable` when the step cannot decide, `abstain`
and `deny` stand in for its answer. A step that raises counts as unavailable.
The whole policy has `authz.deadline_ms`.

Besides the external decision points (`http`, `openfga`, below), the gateway
ships `scopes` (reserved, always defined: `claims:read` **and** the claim's
tenant, `tenant:<tenant_id>` or `tenant:*`), `rules`, which decides from the
token alone, and `table`, which decides from rows somebody else maintains. With
`gateway.sharing.enabled`, `grants` (reserved too) reads the native grants: a policy takes the grants into account only when
its steps list it ([Sharing](claim-check.md#sharing)). A `rules` example:

```yaml
gateway:
  authz:
    authorizers:
      teams:
        type: rules              # rules | http | openfga | table
        rules:                   # 1 to 256 entries; first match wins, no match abstains
          - effect: allow        # allow | deny
            actions: [read]      # read write delete list share, or ["*"]
            spaces: [claims]     # claims: a key is <tenant>/<claim_id>
            keys: ["{tenant}/**"] # the first matching pattern's captures are `vars`
            when:                # every listed predicate must hold
              groups_any: ["reader-{{ vars.tenant }}"]
    policies:
      claims: {mode: first, steps: [teams]}
```

| Rule field | Default | Meaning |
| --- | --- | --- |
| `effect` | required | `allow` or `deny` |
| `actions` | required | a non-empty list of `read write delete list share`, or `["*"]` (which names nothing else) |
| `spaces` | `["*"]` | space names; `claims` is the claims API |
| `keys` | `["**"]` | `Ankusa.Gateway.Pattern` patterns over the resource key |
| `when` | `%{}` | the predicates below; every present one must hold |

| Predicate | Compares |
| --- | --- |
| `groups_any`, `groups_all` | templates with `principal.groups` |
| `scopes_any`, `scopes_all` | templates with the principal's scopes plus the strings of its `claims["scope"]` and `claims["scp"]` (space-delimited or a list) |
| `tenants_any` | templates with `principal.tenants` (a principal with every tenant matches any template) |
| `principals` | exact principal ids |
| `claims` | `%{"dotted.claim.path" => template or [templates]}`: holds when the claim equals — or, as a list, contains — a rendered value |

A pattern is split on `/`: a segment is a literal, `{name}` (exactly one
segment, captured; `[a-z][a-z0-9_]*`), `*` (exactly one segment, not captured)
or `**` (zero or more, only as the last segment). A pattern has 1 to 32
segments and at most 512 bytes.

A predicate value is a **template**: `{{ var }}` or `{{ var ?? fallback }}`
(whitespace optional). The template surface (`Ankusa.Gateway.Template`) has
the roots `vars.<capture>`, `space`, `tenant`, `action`, `key`, `kind`,
`principal.{id,groups,tenants,scopes}` and `claims.<dotted.path>`; a `rules`
entry may use `vars`, `space`, `tenant` and `action`. A value is a
string, an integer or a boolean; a list-valued variable is several values, and
a variable that does not render — absent, `nil`, empty, a control character —
makes its predicate false, so a rule never matches on a value the caller did
not have. Everything is compiled at boot: a decision parses nothing.

A `:cached` or `:remote` step's answer goes through the decision cache: keyed
`{name, subject_key, action, scope}`, where `subject_key` fingerprints the
whole principal (via, id, scopes, tenants, groups, claims), so a changed group
or claim is a miss, and `scope` is the authorizer's `cache_scope/2` or
`{kind, space, tenant, key}`. An allow is reused `authz.cache.allow_ttl_ms`
(capped by `allow_ttl_max_ms`, 60 s, when the authorizer sets one), a deny or
abstain `deny_ttl_ms`; `0` is never cached and an error never is. A hit skips
the authorizer entirely — for a remote one, the network call. With
`refresh_ahead`, a `:remote` decision in the last fifth of its TTL is
refreshed in the background; `serve_stale_ms` keeps an entry that long past
its TTL, to answer with when its backend is unavailable (`0` fails closed).

An authorizer YAML cannot express — an ownership table, a policy service, a
customer API — is a module implementing `Ankusa.Gateway.Authorizer`, listed in
`authz.authorizers` (Elixir config, `%{name => {module, opts}}`; in YAML an
entry is `{type: <a known type>, ...}`).
`init!/2` compiles its options, `kind/1` says `:inline` (in the request
process), `:cached` (behind the decision cache) or `:remote` (behind the cache
and a caller), and `decide/3` answers `{:ok, :allow | :deny | :abstain, meta}`
(`meta.scope` is what a 403 names) or `{:error, {:unavailable, reason}}`.

#### The `table` authorizer

`table` turns permissions that already live somewhere — an NDJSON file in an
object store, an HTTP endpoint, a customer's Postgres database — into policies,
without a copy the gateway has to keep in step. A **row** names a `principal`,
an `action`, a `space`, a `prefix` and an `effect`:

```yaml
gateway:
  authz:
    authorizers:
      teamie:
        type: table
        mode: snapshot            # snapshot | lookup
        source:
          type: object
          store: {type: s3, s3: {bucket: perms, region: eu-west-1}}
          key: gateway/permissions.ndjson
        identities:               # templates; one identity per rendered value
          - "user:{{ principal.id }}"
          - "group:{{ principal.groups }}"
          - "tenant:{{ principal.tenants }}"
    policies:
      documents: {mode: first, steps: [teamie]}
```

A row matches when its `principal` is one of the caller's identities, its
`action` is the request's action or `*`, its `space` is the request's space or
`*`, and its `prefix` is the resource key or one of its ancestor directories
(`""`, `"a/"`, `"a/b/"`, …). Any matching deny denies, any matching allow
allows (`effect` absent is `allow`), and no match abstains. Every row is
validated when it is loaded; a bad row is counted and skipped, and a load with
more than 1 % bad rows is refused.

| Key | Default | Meaning |
| --- | --- | --- |
| `mode` | `snapshot` | `snapshot`: load the source into an ETS table at boot and every `refresh_ms`, so a decision is a bounded number of reads; `lookup`: ask the source once per cache miss (the common `:remote` options apply) |
| `source` | required | `{type: object \| http \| postgres, ...}`; `postgres` comes from `ankusa_gateway_postgres` |
| `columns` | `principal`, `action`, `space`, `prefix`, `effect` | the source's column names, when they differ |
| `identities` | `user:{{ principal.id }}`, `group:{{ principal.groups }}`, `tenant:{{ principal.tenants }}` | templates (`Ankusa.Gateway.Template`); a list-valued variable is one identity per element |
| `max_identities` | `256` | a caller with more is `503 authz_unavailable` (fail closed; raise it for that deployment) |
| `ready_timeout_ms` | `60000` | `/ready` is `503` (`authorizers: {name: not_ready}`) only while no load has ever succeeded and less than this has passed; `0` = never |
| `refresh_ms` | `30000` | a snapshot's reload period |
| `max_rows`, `max_bytes` | `1000000`, `268435456` | a larger load is refused and the previous snapshot kept |
| `stale_after_ms` | `300000` | a snapshot neither loaded nor confirmed unchanged (its `version/2` the same as the last load's) within this answers `503 authz_unavailable` (never a stale decision, cached or not); an unchanged version is trusted for this long at most, then the first refresh reads the rows again (and a read that fails confirms nothing) |

`source.type: object` reads NDJSON: exactly one of `key` (one object) or
`prefix` (every object under it, sorted, at most 1000), with `max_object_bytes`
(64 MiB). `source.type: http` pages `GET url` (`rows_path` `"rows"`,
`next_path` `"next"`, `cursor_param` `"cursor"`, `timeout_ms` 15000,
`max_pages` 10000); the URL must be `https://`, or `http://` to a loopback
host. `source.type: postgres` runs the operator's `query` (snapshot, with an
optional `version_query` that skips an unchanged load, for at most
`stale_after_ms`; it must change on every write to every table the query
reads, deletes included, as a trigger-maintained counter does, because a
`max(updated_at)` does not see a revoked row; one that returns
anything but one row of one column is logged on every refresh and the table
reloaded) or `lookup_query` (lookup; request data arrives as `$1..$4`, never as
SQL text) in a read-only transaction over TLS unless the host is loopback.
`timeout_ms` (15000) bounds each statement and the connection checkout; a
snapshot load's whole transaction may stream until the snapshot's 300 s load
deadline, so a table that takes longer than `2 × timeout_ms` to read still
loads.

A new snapshot orphans every decision cached from the old one, and a stale one
serves none of them (the cache key carries the snapshot's generation, and a
stale snapshot's key is never the same twice), so a refresh is visible at once
on this node; another node sees it on its own `refresh_ms`. Permission rows
must stay out of reach of the objects API: `Ankusa.Gateway.Config.new/2`
refuses a `type: object` source whose store and prefix overlap a
`gateway.spaces` space.

#### Remote authorizers

A `:remote` authorizer — one that asks a policy decision point — takes the
common options below beside its own, validated by
`Ankusa.Gateway.Authz.Remote` (a `:cached` one takes the three TTL keys
alone):

| Key | Default | Range |
| --- | --- | --- |
| `timeout_ms` | `200` | 10..30000 |
| `max_inflight` | `64` | 1..10000 |
| `queue_max` | `1024` | 0..100000 |
| `batch_max` | `50` | 1..1000 |
| `batch_window_ms` | `2` | 0..100 |
| `breaker_failures` | `5` | 0..1000 (`0` = off) |
| `breaker_open_ms` | `5000` | 100..600000 |
| `allow_ttl_ms`, `deny_ttl_ms` | unset: `authz.cache`'s | 0..3600000 |
| `allow_ttl_max_ms` | `60000` | 0..3600000 |

Each remote authorizer gets one `Ankusa.Gateway.Caller`: one run per key in
flight (coalesced), an adaptive in-flight limit, a bounded per-tenant queue,
batching through `decide_many/3` when the module exports it, a breaker, and
the policy deadline. An answer that arrives unavailable is handled by the
step's `on_unavailable`.

A remote backend's address is validated here too: `url` is a literal (a `{{`
is refused, so request data never chooses the origin) and must be `https://`,
or `http://` to a loopback host, or `http://` anywhere with
`allow_insecure_http: true`; `headers` is a map of at most 16 names to values
(redacted like every header value); `req_options` (Elixir config, tests) is
the transport subset `Ankusa.HttpClient` accepts. A non-`200` status is
`authz_unavailable` for that step, a transport failure too.

Two decision points ship:

**`type: http`** — the [OpenID AuthZEN](https://openid.net/wg/authzen/)
Access Evaluation API, or a bespoke permissions API through `protocol:
template`. AuthZEN is one `POST <url>/access/v1/evaluation` per check and
`/access/v1/evaluations` per batch; only a JSON `true` allows and a JSON
`false` denies — a missing or differently-typed verdict is unavailable, never
a default. A `cache-control: max-age=<s>` on the answer names how long the
allow stays fresh (capped by `allow_ttl_max_ms`). A `404`/`405`/`501` on the
bulk endpoint memoizes "no batching" for five minutes and the checks go one
by one.

```yaml
gateway:
  authz:
    authorizers:
      pdp:
        type: http
        url: https://pdp.example
        timeout_ms: 300
        actions: {read: can_read, write: can_write}   # read write delete list share
        subject: {type: user, id: "{{ principal.id }}"}   # defaults: id, groups, tenants
        resource: {type: "{{ kind }}", id: "{{ space }}/{{ key }}"}
      permissions:
        type: http
        protocol: template                            # your own API
        url: https://permissions.example/v1/check
        request: {user: "{{ principal.id }}", groups: "{{ principal.groups }}"}
        allow_path: data.allow                        # dotted, a digit indexes an array
        ttl_path: data.ttl                            # optional, integer seconds
    policies:
      docs: {mode: first, steps: [pdp]}
```

`subject` and `resource` are JSON shapes whose string leaves are templates
(roots `principal`, `claims`, `action`, `kind`, `space`, `key`, `tenant`); a
leaf that is one list-valued variable renders as a JSON array. A template that
cannot render — an absent claim, two lists — is `403` without a call. The
default `resource.id` is `{{ space }}/{{ key }}`, unique per resource (a
claim's key carries its tenant). `cache_scope/2` keys a decision by the
rendered resource's type and id, so **an operator who writes a coarser
`resource` shares decisions between every key that renders alike** — that is
the way to make one PDP call cover a folder, and it must be a deliberate one.
`forward_authorization: true` sends the caller's own `authorization` header
(the one case a remote authorizer reads the request's connection); the
decision is then also keyed by that credential.

**`type: openfga`** — a check against an [OpenFGA](https://openfga.dev/)
store:

```yaml
gateway:
  authz:
    authorizers:
      fga:
        type: openfga
        url: https://fga.example
        store_id: 01J...
        api_token: "${FGA_TOKEN}"          # sent as authorization: Bearer; redacted
        consistency: minimize_latency       # or higher_consistency
        user: "user:{{ principal.id }}"
        object: "object:{{ space }}/{{ key }}"
        resources:                          # first entry whose space and pattern match wins
          - {space: docs, match: "teams/{team}/**", object: "folder:{{ vars.team }}"}
        relations: {read: viewer, write: editor, delete: editor, list: viewer, share: owner}
        contextual_tuples:                  # one tuple per group, at most 100 per check
          - {user: "group:{{ principal.groups }}", relation: member, object: "folder:eng"}
    policies:
      docs: {mode: first, steps: [fga]}
```

`batch: true` (the default) rides `batch-check`; each check reads its own
correlation id, so one missing entry is unavailable for that request only. A
value the caller can influence must never be a wildcard (`*`), start a userset
(`#`) or carry whitespace: such a request denies without a call. Each key that
maps to one OpenFGA object shares one decision.

#### The file format

`config_version: 3` is the current format. A file without `config_version` is
version 1 and is migrated on load (a version-2 file is migrated to 3, see below): `claim_check.port`/`ip`/`tls` become
`gateway.port`/`ip`/`tls`, `claim_check.max_concurrent_reads` becomes
`gateway.max_concurrent_requests`, `claim_check.integrity_check` becomes
`gateway.claims.integrity_check`, and `claim_check.auth` (`mode`, plus
`tokens`/`jwt`/`mtls`) becomes `gateway.auth.authenticators` (one entry for
`token`, `jwt` or `mtls`; `mode: none` is `[]`). A version-2 file that still
carries one of the moved keys fails with `claim_check.<key>: moved to
<new key> (config_version 2)`. Environment variables keep their names:
`ANKUSA_CLAIM_CHECK_PORT` → `gateway.port`, `ANKUSA_CLAIM_CHECK_IP` →
`gateway.ip`, `ANKUSA_CLAIM_CHECK_TOKEN` → `gateway.auth.authenticators` (one
token authenticator holding `claims:read` and `tenant:*`; the rest of
`gateway.auth` is kept). Neither image reloads `gateway.*`: a change needs a
restart.

Version 3 gave the sinks one spelling of the options they share: `timeout_ms`,
`max_message_bytes` and `tls`. A file of version 1 or 2 (and a source spec in
the store or sent to the API) keeps loading: `kafka` `max_record_bytes` and
`ssl` become `max_message_bytes` and `tls`, `nats` and `redis`
`publish_timeout_ms` becomes `timeout_ms`, and `intake.kafka.ssl` becomes `tls`.
A version-3 file that uses an old name fails with `unknown key`; a sink that
sets both names fails with `<old> was renamed <new>`.

### Tracing

`tracing` (image only; not a key of `%Ankusa.Config{}`) turns on OpenTelemetry
tracing of every hook, from the provider's request to the consumer:

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Start the OpenTelemetry SDK and the OTLP/HTTP exporter before the instance. Off, the image runs only core's no-op `opentelemetry_api`. |
| `otlp_endpoint` | `http://localhost:4318` | The collector; spans go to `<otlp_endpoint>/v1/traces`. `http://` or `https://` with a host and **no** `user:password`: the load fails, without echoing the value. |
| `sample_ratio` | `1.0` | 0 to 1, else the load fails. The share of new traces kept; the sampler is parent-based, so a request that carries a sampled `traceparent` is always traced. |

With tracing off, a `traceparent` (and `tracestate`) sent to the edge still
reaches every consumer byte for byte: on `Sink.Http` as headers, in queue
messages as the `traceparent`/`tracestate` fields and the broker-native
`traceparent`/`tracestate` header or attribute, on lifecycle events as the
CloudEvents extension. Nothing is recorded. With it on, the hook stores the
`ankusa.ingest` span's context instead (same trace id, `tracestate` carried), and
these spans make it one trace: `ankusa.ingest` (a child of the provider's),
`ankusa.verify`, `ankusa.commit`, `ankusa.dispatch.attempt` (one per attempt,
a child of the stored context and linked to it), `ankusa.claim_check`,
`ankusa.replay`, `ankusa.lifecycle.event`.

The SDK's own `OTEL_*` environment variables take precedence over this section.
The collector's credentials are the standard `OTEL_EXPORTER_OTLP_HEADERS`: no
secret lives in this file, so the section needs no redaction and is not in
`GET /v1/config`.

### Logs

`log.format: text` (the default) writes `HH:MM:SS.mmm [level] message`, as before.
`log.format: json` writes **one JSON object per line** to stdout, for a log
pipeline that indexes fields instead of parsing text. A line has these keys, in
this order, and omits the ones it has no value for:

| Key | Value |
| --- | --- |
| `time` | RFC 3339, UTC, to the microsecond |
| `level` | `debug`, `info`, `warning`, `error`, ... |
| `msg` | the message, one string |
| `instance` | the instance's name |
| `hook_id`, `tenant_id`, `source_id` | the hook the line is about, and its tenant and source |
| `sink` | the sink module a delivery attempt, or the refusal of one, is about |
| `trace_id` | the 32-hex W3C trace id of the hook's `traceparent` (the same id `ankusa.ingest` and every later span carry, see [Tracing](#tracing)) |

Any other `Logger` metadata the line has follows, sorted by key: `attempt` and
`replay_id` on a delivery attempt of a replayed row. The correlation is set where
the work happens: `Ankusa.Edge.Router` clears it per request and
`Ankusa.Edge.Ingest` sets the hook's (so a sink that refuses a hook under
`wal.type: none`, or any line logged while one is ingested, names its source,
tenant and trace), `Ankusa.Sink.attempt/5` sets it for each delivery attempt
(dispatch, lifecycle events, `wal.type: none` publishes), and a replay step sets
`replay_id`. A line from a process that handles no hook (the store, a
supervisor) has `time`, `level`, `msg` and `instance` only.

The value of any key whose name contains `secret`, `token`, `password`,
`authorization` or `cookie` (any case) is printed as `"[REDACTED]"`, in the
metadata and inside a structured report's maps, keyword lists, `{key, value}`
pairs and structs, however deep. The text of a message is not scanned: Ankusa
never interpolates a secret into one.

`log.level` is the level the node **starts** at. It changes while the node runs,
without a restart, with the admin API:

```sh
curl -X PUT http://127.0.0.1:4002/v1/log-level \
  -H "authorization: Bearer $ADMIN_TOKEN" -d '{"level": "debug"}'
# {"level":"debug","previous":"info"}
```

The body is `{"level": ...}`, one of `debug`, `info`, `warning`, `error` (anything
else is `400 invalid_log_level`). The caller needs `config:write` and `tenant:*`
(the level is the node's, for every tenant): `401` without a credential, `403`
without them. The change takes effect at once and is node-local (call each node);
a restarted node logs at `log.level` again. It is audited like every
control-plane change: `action: log_level.put`, with the new `level` and the
`previous` one in `detail`. The row is committed first and the level changes once
it is durable, so a node whose store cannot take the row answers
`503 store_unavailable` (or `503 audit_backlog`) and keeps its level.

### Sources

One source per provider endpoint; the key is the catch-URL segment
(`POST /webhooks/stripe`).

| Key | Meaning |
| --- | --- |
| `tenant` | The storage/retention scope. With `routing: tenant_path` the URL wins. Default `default`. See [`multi-tenancy.md`](multi-tenancy.md). |
| `verify.type` | `none` \| `stripe` \| `github` \| `standard_webhooks` \| `shopify` \| `slack` \| `hmac` \| `standard_webhooks_asym` \| `asymmetric` \| `token` \| `client_cert`. The HMAC types (`stripe` through `hmac`) and `token` require `secret` (or `secret_file`): a non-empty string or a list of non-empty strings (at most 8), newest first — every key is tried, so a rotation is `secret: ["${NEW}", "${OLD}"]`. An empty key would verify whatever anyone signs with it, so an empty value (an unset `${VAR:-}` included) is a load error. `secret_file` is `secret` read from a file, a path or a list of paths, exclusive with `secret` ([Secret sources](#secret-sources)). `stripe`, `standard_webhooks`, and `slack` also take `tolerance_seconds` (default 300, at most 3600: see [Custom HMAC schemes](#custom-hmac-schemes)). `hmac` takes the descriptor keys below. `standard_webhooks_asym` and `asymmetric` (provider public key), `token` (static credential) and `client_cert` (mTLS certificate pin) have their own keys: see [Public-key, token and client-certificate verifiers](#public-key-token-and-client-certificate-verifiers). |
| `on_verify_failure` | `reject` \| `quarantine` \| `accept_flag`: what happens when verification fails. |
| `trust_url_tenant` | `true` \| `false` (default `false`). With `routing: tenant_path`, a source with `tenant: default` and `verify: {type: none}` files hooks under whatever tenant the URL names, unverified: boot, `check-config` and an admin API write refuse it unless it sets `trust_url_tenant: true`. See [`multi-tenancy.md`](multi-tenancy.md#tenant-scoping-what-tenant_id-actually-does). |
| `sinks` | At least one; every sink is tried on every delivered hook, unless its entry has a [`filter`](#sink-filters). |
| `dedupe` | Collapse provider retries at ingest. A preset name (`github`, `standard_webhooks`, `svix`, `shopify`, `stripe`, `salesforce`), or a mapping with exactly one of `preset` (same names), `header` (the event-id header, e.g. `X-GitHub-Delivery`) or `json` (a dot path into the body, e.g. `data.id`), plus an optional `ttl_seconds` (default 259 200 = 72 h). Hooks that share a key within the TTL get the same `201` and the original id, with `"duplicate": true` on the later ones. Keys are scoped to the tenant and the source, so two tenants behind one `tenant_path` source never collapse each other's events. The key travels into every delivery as `dedupe_key`. **`salesforce` is `json: id`, not a delivery id Salesforce documents** (unverified against Salesforce's documentation): Salesforce stamps no delivery-id header on any outbound mechanism, Outbound Messages are SOAP/XML (their `Notification/Id` is not a JSON path), and Flow/Apex HTTP callouts and Data 360 webhook targets send a body the org builds. The preset keys on the top-level `"id"` of a JSON body, which the callout must set to a value that is the same on every retry of one event; a body without it is never deduplicated, so use `json:` with your own path when the body is shaped otherwise. A source with no `dedupe` logs one `source <id> has no dedupe:` warning at boot (edge nodes), and the gauge `ankusa_sources_without_dedupe` counts the configured sources that have none. |
| `event_type` | Where the provider's event name (`push`, `invoice.paid`) is read from; it is stored on the hook and carried to every consumer (`x-ankusa-event-type`, the message's `event_type`, the `ankusa_event_type` header). A preset name (`github` = the `X-GitHub-Event` header, `shopify` = `X-Shopify-Topic`, `stripe`, `standard_webhooks` and `svix` = the body's `type`, `slack` = the body's `event.type`), or a mapping with exactly one of `preset` (same names), `header` (a request header, at most 128 bytes) or `json` (a dot path of 1 to 16 segments into the body, e.g. `data.kind`). Only a non-empty string of at most 128 bytes is an event type: an integer, an object, a missing path, a body that is not JSON or is over `dedupe.max_json_bytes`, or a longer value leaves it `null` and counts in `ankusa_ingest_event_type_missing_total`. Read once at ingest from the complete header list and the one JSON decode `dedupe` and `ordering_key` share; a hook accepted *flagged* (`accept_flag`) still gets its event type, and still claims no dedupe key. Absent: no event type. |
| `forward_headers` | Which provider request headers travel into sink messages (and `Sink.Http` requests): a list of names (lowercased; still minus the never-forwarded set below), or absent for the default set: every header except `authorization`, `proxy-authorization`, `cookie`, `x-api-key`, `host`, `content-length`, `content-type`, `connection`, `keep-alive`, `transfer-encoding`, `te`, `trailer`, `upgrade`, `expect`, and every `x-ankusa-*` header. (`:default` is the Elixir value only; YAML takes a list or nothing.) |
| `max_headers` | The most forwarded headers one sink message carries (default 64, a positive integer). Names are kept in order of arrival; one past the limit is dropped and counted (`ankusa_sink_headers_dropped_total{reason="count"}`). |
| `forward_headers_max_bytes` | The most bytes of forwarded header names plus values one sink message carries (default 16384, a positive integer). A header that would pass it is dropped whole, never truncated, and counted (`reason="bytes"`); later, smaller headers are still considered. The message then stays near `inline_max_bytes × 4/3` plus about 1 KiB plus this, however large the provider's headers are. |
| `store_headers` | `drop` / `hash` lists of header names that override `http.store_headers` for this source, key by key (an absent list inherits). See [Stored headers](#stored-headers). |
| `retry` | Overrides `dispatch.retry` for this source, key by key (an absent key inherits): `base_ms`, `max_ms`, `max_attempts`, `jitter`, and `max_elapsed_ms`, the horizon after which a delivery still failing since its first attempt is dead-lettered (default `86400000`, 24 h). Same ranges as `dispatch.retry`. A source that routes to a claim-checking sink in an object store cannot retry longer than `claim_check.bucket_expiry_days` allows: boot refuses it, and the admin API answers `422 retry_exceeds_claim_expiry`. See [Retry horizon](delivery.md#retry-horizon). |

#### Stored headers

A hook is stored with the request's headers, and the store, the archive
segments, the quarantine pen and every sink message all carry what was stored.
`store_headers` decides which headers survive, after the signature is verified
(the verifier and the source's `dedupe` read the complete list):

- `drop`: removed from the hook. Default: `authorization`, `proxy-authorization`,
  `cookie`, `set-cookie`, `x-api-key`, `x-auth-token`.
- `hash`: kept under the same name with the value replaced by `sha256:<hex>`,
  so a consumer can tell two requests carried the same value without being able
  to read it. Default: none.

Names are case-insensitive; a name in both lists is dropped. The count of
removed headers is `dropped_headers` on the `[:ankusa, :ingest]` telemetry
span. A source's `store_headers` overrides the `http` lists key by key, so a
source that sets only `hash` keeps the instance's `drop`. Do not drop a header a
source's verifier needs: a quarantine replay verifies the stored hook again.
Changing the policy affects hooks accepted afterwards; stored hooks are not
rewritten.

### Custom HMAC schemes

The five named verifier types (`stripe`, `github`, `standard_webhooks`, `shopify`,
`slack`) are presets for the same engine. Any other body-HMAC provider is
described inline with `type: hmac` and the descriptor keys:

```yaml
sources:
  acme:
    verify:
      type: hmac
      secret: "${ACME_WEBHOOK_SECRET}"
      signature_header: "X-Acme-Signature"   # required. Where the signature lives
      signed: "{body}"                        # template over {body}, {header:NAME}, {ts}
      hash: sha256                            # sha256 | sha512 | sha1
      encoding: hex                           # hex | base64
      sig_prefix: "sha256="                   # optional. Stripped from the header value
      timestamp_header: "X-Acme-Timestamp"    # optional. Also signs {ts} + replay window
      tolerance_seconds: 300
    sinks: [{type: log}]
```

| Key | Default | Meaning |
| --- | --- | --- |
| `signature_header` | none | Required. The header carrying the signature(s). |
| `signed` | `"{body}"` | Template over `{body}`, `{header:NAME}` (another header's value), and `{ts}` (the timestamp below). Quoted: `{...}` would otherwise parse as a YAML flow map. |
| `parse` | `whole` | `whole` (value is one signature) \| `csv_pairs` (`k=v,k=v`; `sig_key` names the signature pair) \| `space_versions` (space-separated `v1,<sig>` tokens; `version` is the token prefix). |
| `sig_prefix` | none | Literal prefix stripped from a `whole` header value, e.g. `sha256=`. |
| `sig_key` | none | With `parse: csv_pairs`, the key whose value is a signature, e.g. `v1`. |
| `version` | none | With `parse: space_versions`, the token prefix, e.g. `v1,`. |
| `hash` | `sha256` | `sha256` \| `sha512` \| `sha1`. `sha1` is no longer collision resistant: it works for a provider that still signs with it, but boot logs one warning naming the source and every verification counts toward `ankusa_verifier_weak_hash_total{instance,source_id,scheme}`. No named scheme uses it. |
| `encoding` | `hex` | `hex` (lowercase) \| `base64`. |
| `secret_decode` | `raw` | `raw` (use `secret` as the key) \| `whsec_base64` (strip `whsec_` then Base64-decode). |
| `timestamp_header` | none | Header carrying the Unix-seconds timestamp, both signed as `{ts}` and checked against `tolerance_seconds`. |
| `tolerance_seconds` | `300` | The replay window in seconds for `timestamp_header` (and for `stripe`, `standard_webhooks` and `slack`): a hook whose timestamp is further than this from the node's clock fails verification. `0` to `3600`; `3601` or a negative value is a load error naming `sources.<id>.verify.tolerance_seconds`, and the same bound is enforced when an embedded instance boots. A window longer than an hour leaves a captured signature replayable for just as long. |

Providers that are not body-HMAC, Twilio (SHA1 over the full request URL plus
sorted form params) and PayPal (RSA over a certificate fetched from a provider
URL), cannot be described by this engine. They need a bespoke
`Ankusa.Verifier` module.

### Public-key, token and client-certificate verifiers

A shared secret is the wrong tool when the provider can sign with a private key,
and the only tool when it can only send a static credential or present a
certificate. These four types cover those; each fails closed at load on a key,
token or pin it cannot use, naming the YAML key.

```yaml
listener:
  tls: {certfile: /etc/ankusa/tls/server.pem, keyfile: /etc/ankusa/tls/server-key.pem,
        cacertfile: /etc/ankusa/tls/providers-ca.pem, verify: verify_peer}  # for client_cert
sources:
  partner:                                  # Standard Webhooks v1a: Ed25519
    verify: {type: standard_webhooks_asym, public_key: "whpk_11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="}
    on_verify_failure: reject
    sinks: [{type: log}]
  signer:                                   # any Ed25519 or RSA provider, described inline
    verify:
      type: asymmetric
      algorithm: rsa_sha256                 # ed25519 (default) | rsa_sha256
      public_key: ["${SIGNER_KEY_NEW}", "${SIGNER_KEY_OLD}"]   # PEM, newest first
      signature_header: "X-Signature"
      encoding: hex                         # hex | base64 (default)
      timestamp_header: "X-Timestamp"       # optional: signed as {ts}, replay window
      signed: "{ts}.{body}"
    sinks: [{type: log}]
  internal:                                 # a static credential
    verify: {type: token, secret: "${INTERNAL_TOKEN}"}     # Authorization: Bearer <secret>
    on_verify_failure: reject
    sinks: [{type: log}]
  mesh:                                     # the client certificate of the mTLS handshake
    verify: {type: client_cert, fingerprints: ["${MESH_CERT_SHA256}"]}
    on_verify_failure: reject
    sinks: [{type: log}]
```

**`standard_webhooks_asym`** and **`asymmetric`** hold the provider's *public*
key, so a leaked config forges nothing. `public_key` is required: one key or a
list of at most 8, newest first, every one tried, so a rotation is
`public_key: ["${NEW}", "${OLD}"]`. A key is `whpk_<base64>` (the Standard
Webhooks form) or the bare base64 of the 32 raw bytes for Ed25519, a PEM
`PUBLIC KEY` block, or, for RSA, a PEM `RSA PUBLIC KEY` block or the bare base64
of either DER form; a key that is not a key of the scheme's algorithm is a load
error naming `sources.<id>.verify.public_key[<n>]`. `standard_webhooks_asym`
takes `public_key` and `tolerance_seconds` only (header `webhook-signature`,
entries `v1a,<base64>`, signed `<webhook-id>.<webhook-timestamp>.<body>`;
entries that are not `v1a,` are ignored, so a provider that signs both ways can
feed an HMAC and a public-key source). `asymmetric` takes the descriptor keys of
[Custom HMAC schemes](#custom-hmac-schemes) (`signature_header`, `parse`,
`sig_prefix`, `sig_key`, `version`, `signed`, `timestamp_header`,
`tolerance_seconds`, `encoding`) with `algorithm` in place of `hash` and
`secret_decode`.

| `algorithm` | Signature |
| --- | --- |
| `ed25519` | RFC 8032, 64 bytes. |
| `rsa_sha256` | RSASSA-PKCS1-v1_5 over SHA-256. A modulus under 2048 bits or an exponent under 65537 is refused. |

A forged flood is bounded: a signature whose decoded length no configured key
signs with is dropped before any public-key operation, and at most 8 are tried
per request.

**`token`** is for a provider that can only send a credential. It proves the
sender knows the secret, not what the body is, and a captured request replays:
prefer a signature whenever the provider has one. `secret` (or `secret_file`) is
required, as for HMAC (one, or a list of at most 8 for rotation; empty is a load error).
`location` is where it travels:

| `location` | The credential is | Extra key |
| --- | --- | --- |
| `bearer` (default) | `Authorization: Bearer <secret>` | none |
| `basic` | `Authorization: Basic base64(<secret>)`; the secret is `user:password` | none |
| `header` | the value of a header | `header: <name>` (required) |
| `query` | the value of a query parameter | `param: <name>` (required); URLs are logged by every proxy on the path, so this is the weakest form |

The comparison hashes both sides, so neither the secret nor its length shows in
timing. The credential is never stored: the header it travels in is added to the
source's `store_headers.drop` whatever the instance policy says, so it is in no
stored hook, archive segment, claim pack or sink message. A quarantined hook is
stored without it, so a quarantine replay cannot re-verify a token hook (it
stays in the pen): use `on_verify_failure: reject` here.

**`client_cert`** accepts a request whose mutual-TLS client certificate is
pinned: `fingerprints` (SHA-256 of the DER, 64 hex characters, any case,
optional `:` separators, as `openssl x509 -fingerprint -sha256` prints it)
and/or `subjects` (`dns:<name>`, `email:<address>`, `uri:<uri>`, `ip:<address>`
from the subject alternative names, or `cn:<common name>`); a list, or one
comma-separated string, and a certificate matching either is accepted. At least
one is required. A fingerprint pin holds whatever the CA bundle says; a subject
pin trusts `listener.tls.cacertfile` to have issued that identity only to the
party meant, so scope that bundle to a CA that does. The certificate is the one
the TLS handshake accepted, so the source only works on a listener with
`tls.verify: verify_peer`: boot and `check-config` refuse a `client_cert` source
otherwise, and a request with no certificate is `401`. Like a token source, use
`on_verify_failure: reject`: a quarantined hook keeps no certificate to re-verify.

The Elixir forms are `{Ankusa.Verifier.Asymmetric, scheme: :standard_webhooks_asym,
public_key: "whpk_…"}` (or `scheme: %Ankusa.Verifier.Asymmetric.Scheme{…}`),
`{Ankusa.Verifier.Token, secret: "…", location: :bearer | :basic | {:header, name} |
{:query, param}}` and `{Ankusa.Verifier.ClientCert, fingerprints: [...], subjects: [...]}`.
`/v1/config` shows `location`, `fingerprints` and `subjects`, and hides `secret`
and `public_key`.

### Sinks

![Dispatch gives every selected sink its own delivery row and sends Sink.Message v1 (for HTTP, the raw signed body) to a Kafka topic, RabbitMQ exchange, JetStream subject, SQS queue, Pub/Sub topic, Redis channel or HTTP receiver, counting it delivered only when the destination confirms.](diagrams/sinks.png)

| `type` | Keys |
| --- | --- |
| `log` | none |
| `http` | `url` (`https://` unless `egress.allow_insecure_http`), `method` (`post` \| `put` \| `patch`), `headers`, `timeout_ms` (5000), `secret` (**required** unless `allow_unsigned: true`: a `whsec_` secret, or a list while rotating, signs every delivery the Standard Webhooks way; `secret_file` reads it from a file instead, see [Secret sources](#secret-sources)), `allow_unsigned` (`false`; `true` sends deliveries with no signature, so any host that can reach the URL can inject hooks. A `secret` still signs when both are set. A sink with neither does not load, and the admin API answers `400 invalid_source` for a source that has one), `max_response_bytes` (65536; only the status is used), `cacertfile` (a PEM CA bundle to verify the receiver's certificate against, for a private CA; the file must exist at load), `allow_insecure_tls` (`false`; `true` skips certificate verification for this sink). `/v1/config` shows `allow_unsigned` (a boolean) and hides `secret`. Deliveries are not ordered; a consumer that needs order has to rebuild it from data it receives and tolerate redelivery. The receiver contract is in [`integrations.md#http-handoff-any-language`](integrations.md#http-handoff-any-language). |
| `rabbitmq` | `url`, `exchange`, `exchange_type` (`topic` \| `direct` \| `fanout` \| `headers`), `routing_key`, `inline_max_bytes` (65536), `max_message_bytes` (134217728, RabbitMQ's default `max_message_size`), `max_inflight` (256 unconfirmed publishes per connection; past it a publish fails fast and is retried), `timeout_ms` (5000; the publisher-confirm wait), `idle_timeout_ms` (600000; the connection closes after this long with no delivery, `0` never; at least 16000). |
| `kafka` | `brokers` (a list, or one comma-separated string), `topic` (a string, or a `{{ var }}` template), `key` (a string, or a template), `inline_max_bytes` (65536), `max_message_bytes` (1000000; a record over it is never produced: see below), `timeout_ms` (5000; the broker ack), `tls`, `sasl` (`mechanism` = `plain` \| `scram_sha_256` \| `scram_sha_512`, `username`, `password`), `idle_timeout_ms` (600000; the client closes after this long with no delivery, `0` never; at least the produce timeout plus 1000). |
| `nats` | `servers` (a list, or one comma-separated string; failover, one server at a time, picked at random per connect), `subject`, `inline_max_bytes` (65536), `max_message_bytes` (1048576, NATS's default `max_payload`; see below), `timeout_ms` (5000), `tls`, `auth` (one scheme: `username` + `password`, `token`, or `nkey_seed` + `jwt`), `idle_timeout_ms` (600000; the connection closes after this long with no delivery, `0` never; at least `timeout_ms` plus 1000). The stream must already exist. See [`delivery.md`](delivery.md#sinknats-subject-delivery). |
| `redis` | `url` (credentials and db go in it: `redis://:password@host:6379/0`, `rediss://` for TLS), `channel` (a string, or a `{{ var }}` template), `inline_max_bytes` (65536), `max_message_bytes` (536870912, Redis's bulk limit), `timeout_ms` (5000), `idle_timeout_ms` (600000; the connection closes after this long with no delivery, `0` never; at least `timeout_ms` plus 1000). Pub/sub keeps no copy, so a publish nobody is subscribed to is an error and the sink is never durable. See [`delivery.md`](delivery.md#sinkredis-pubsub-delivery). |
| `sqs` | `queue_url`, `region`, `endpoint` (default: the queue URL's origin; set it for a VPC endpoint or an emulator), `message_group_id` (a string, or a `{{ var }}` template), `inline_max_bytes` (65536), `max_message_bytes` (1048576, SQS's limit; body plus message attributes, a larger message is dead-lettered at once), `timeout_ms` (5000), `access_key_id` / `secret_access_key` / `session_token` (omit for the `AWS_*` env, IRSA, or the EC2 instance role). FIFO when `queue_url` ends `.fifo`: the group defaults to `tenant/source` and the deduplication id is the hook id (SQS dedupes for 5 minutes). The queue must already exist. See [`delivery.md`](delivery.md#sinksqs-queue-delivery). |
| `google_pubsub` | `project`, `topic` (the id, not `projects/…/topics/…`), `endpoint` (default `https://pubsub.googleapis.com`; set it for a regional endpoint or an emulator), `ordering_key` (a string, or a `{{ var }}` template; default none), `inline_max_bytes` (65536), `max_message_bytes` (10000000, Pub/Sub's limit; data plus attributes plus ordering key, a larger message is dead-lettered at once), `timeout_ms` (5000), `auth` = `metadata` \| `token` \| `none` (default `metadata`: the GCE/GKE metadata server; `token` is required when `auth: token`; `none` sends no credential, for an emulator). The topic must already exist, and a topic with no subscription drops the message. See [`delivery.md`](delivery.md#sinkgooglepubsub-google-cloud-pubsub-delivery). |

Every sink except `log` also takes `ordered` (default `false`) and `ordering_key`
(`{header: x-entity-id}` or `{json: data.object.customer}`), read by core, not by
the sink: with `ordered: true` the hooks of one lane (`tenant`, source, sink,
key) are delivered one at a time, in order. `ordering_key` without
`ordered: true` is an error, except on `google_pubsub`, where a plain string
keeps its meaning. `ordered: true` needs `wal.type` `disk` or `dual` and, on `sqs`,
a `.fifo` queue; a `header` key must survive `store_headers` (the key is shown in
`/v1/config`, it is not a secret). No instance key is added. See
[Ordering lanes](delivery.md#ordering-lanes).

Every sink, `log` included, also takes `filter`, read by core the same way: which
hooks the sink gets. See [Sink filters](#sink-filters).

The `sqs` and `google_pubsub` sinks batch what dispatch hands them: up to 10
(SQS) or 1 000 (Pub/Sub) deliveries to one queue or topic go out as one request.
Each takes these keys, all optional and range-checked when the first delivery
reaches the sink (a bad one fails that delivery with the key's name):

| Key | Default | Meaning |
| --- | --- | --- |
| `batch` | `true` | `false` sends every delivery as its own request, counted against `dispatch.sink_concurrency` |
| `batch_linger_ms` | `20` (1–60000) | how long a batch waits to fill |
| `batch_max_entries` | `10` (SQS, 1–10) / `1000` (Pub/Sub, 1–1000) | entries per request |
| `batch_max_bytes` | `262144` (SQS, ≤ 1048576) / `7500000` (Pub/Sub, data before base64) | bytes per request |
| `batch_queue_max` | `4096` | entries the batcher holds; a delivery past it is refused with a jittered retry |
| `batch_queue_max_bytes` | `134217728` | bytes the batcher holds |
| `batch_queue_tenant_max` | `1024` | entries one tenant may hold, so it cannot fill the queue |
| `batch_max_inflight` | `dispatch.sink_concurrency` (8) | requests in flight per queue or topic |

They are plain numbers and a boolean, so `/v1/config` shows them. A refusal is
`{:retry_after, ms, {:batch_queue_full, reason}}` and counted in
`ankusa_sink_batch_refused_total{sink,reason}`; the batchers' depth is the gauges
`ankusa_sink_batch_batchers`, `ankusa_sink_batch_queued` and
`ankusa_sink_batch_queued_bytes`. See
[`delivery.md`](delivery.md#sinksqs-queue-delivery).

Bodies above a sink's `inline_max_bytes` are checked in to the object store and
the message carries a claim reference. See [`claim-check.md`](claim-check.md).

A message is also checked against the sink's `max_message_bytes` before it is
published. An inline body whose base64 message
would not fit is checked in instead; a body that is over the limit by itself
(`inline_max_bytes` at least its size) is dead-lettered at once as
`{:message_too_large, size, max}`, with no broker call. Budget for an inline
message: `inline_max_bytes × 4/3` plus about 1 KiB of envelope plus the
forwarded headers (at most `forward_headers_max_bytes`, 16 KiB by default); the
64 KiB default is about 106 KiB, under every transport's limit.

Per-hook addresses are `{{ var }}` templates ([`delivery.md`](delivery.md#templated-addresses)),
on these keys and no others: `kafka` `topic` and `key`, `rabbitmq`
`routing_key`, `nats` `subject`, `redis` `channel`, `sqs` `message_group_id`,
`google_pubsub` `ordering_key`, and `http` `url` and every value of `headers`.
`{{ var }}` or `{{ var ?? fallback }}`, where `var` is `tenant`, `source`, `id`,
`event_type` or `header.<name>`: `topic: "events.{{ event_type ?? other }}"`,
`url: "https://hooks.example.com/t/{{ tenant }}"`. A `{{` on any other key
(`queue_url`, `exchange`, `brokers`, `servers`, a broker `url`, `secret`, …) is
an error naming the key, as is a malformed template. An `http` `url` takes
templates after its host only (`https://{{ tenant }}.example.com` is refused).
A hook whose variable has no value and no fallback is dead-lettered as
`permanent` (`{:template_missing, var}`) and delivers after the fix and a DLQ
replay. A `header.<name>` variable must name a header `store_headers` keeps.
No instance key is added, and `/v1/config` shows the string you wrote.

An embedding app can set the `http` sink's `url`, `headers` and `secret` to a
function of the envelope instead, to route a shared source's tenants to their
own receivers; those connect through a bounded per-instance pool that takes no
settings. See
[`delivery.md`](delivery.md#sinkhttp-per-tenant-destinations).

### Sink filters

![Ingest reads the event type once and each sink's filter decides whether it gets a delivery row; at delivery the Kafka topic is rendered from a template (events.invoice.paid, else events.other) and the filtered HTTP sink posts only invoice.paid hooks.](diagrams/content-routing.png)

Every sink also takes `filter`, read by core like `ordered`: a data predicate over
the hook that decides whether the sink gets a delivery row. A sink without a
`filter` gets every hook. A hook that no sink selects is answered
`201 {"status":"accepted","id":…,"filtered":true}` and not stored (nothing is
claimed, committed, archived or replayable; the provider's retry is `filtered`
again, not `duplicate`). See [Filters](delivery.md#filters).

```yaml
event_type: {json: type}
sinks:
  - type: kafka
    brokers: [redpanda:9092]
    topic: invoices
    filter: {event_type: [invoice.paid, invoice.failed]}
  - type: http
    url: https://hooks.example.com/pushes
    secret: whsec_…
    filter:
      all:
        - {header.x-github-event: push}
        - {not: {json.repository.private: "true"}}
```

A filter is a node: `all: [node, …]`, `any: [node, …]`, `not: node`, or one
`field: matcher`. A mapping node has exactly one key.

| Field | Reads |
| --- | --- |
| `event_type` | the hook's event type (the source's [`event_type`](#sources); a filter on it needs one) |
| `tenant` | the hook's tenant, `default` without one |
| `content_type` | the media type of `Content-Type` (before `;`, trimmed, lowercased) |
| `header.<name>` | the first value of that request header (case-insensitive) |
| `json.<a.b.c>` | the value at that dot path of the JSON body: a string, an integer as its decimal string, a boolean as `true`/`false`; anything else is absent |

A matcher is a string (equals), a list of strings (in), or a mapping with exactly
one operator: `eq`, `neq`, `in`, `not_in`, `prefix`, `suffix`, or `exists`
(`true`/`false`). Comparisons are byte-exact and on strings (quote a number:
`json.count: "5"`); there is no numeric comparison. On an absent value `eq`, `in`,
`prefix`, `suffix` and `exists: true` are false, and `neq`, `not_in` and
`exists: false` are true.

A filter with a `json.*` condition cannot be judged when the body is over
`dedupe.max_json_bytes` (1 MiB by default) or is not JSON: it selects the sink
(a filter never loses a hook) and counts
`ankusa_dispatch_filter_unevaluable_total{sink}`. A sink a filter did not select
counts `ankusa_dispatch_filtered_total{sink}`.

Ceilings, each a load error naming `sources.<id>.sinks[i].filter` when exceeded:
32 conditions per filter, 4 levels of `all`/`any`/`not`, a literal of 256 bytes,
64 values in an `in`/`not_in`, a header name of 128 bytes, a JSON path of 1 to 16
segments. A `header.<name>` condition must survive the source's `store_headers`
policy (a replay evaluates the filter on the stored hook), and an `event_type`
condition needs the source's `event_type`; both are refused when the file loads,
and by the admin API (`400`). The filter is shown as written in `/v1/config` and
in `GET /v1/tenants/:t/sources/:name` (it is not a secret). No instance key is
added. A `lifecycle.sinks` entry and `queue.dlq.overflow_sink` take no `filter`.

### Environment overrides

Anything you would normally read from the platform, so a container can be
reconfigured without a new file. Env wins over the file.

| Variable | Field |
| --- | --- |
| `ANKUSA_ROLES` | `node.roles`, comma-separated (`edge`, `dispatch`, `storage`, `claim_check`; the last one also starts the gateway on this node) |
| `ANKUSA_DATA_DIR` | `node.data_dir` |
| `ANKUSA_REGION` | `node.region` |
| `ANKUSA_LOG_LEVEL` | `log.level` |
| `ANKUSA_LOG_FORMAT` | `log.format` (`text` or `json`) |
| `ANKUSA_BANNER` | `log.banner` |
| `ANKUSA_HTTP_PORT`, else `PORT` | `http.port` |
| `ANKUSA_ADMIN_PORT` | `admin.port` |
| `ANKUSA_CLAIM_CHECK_PORT` | `gateway.port` |
| `ANKUSA_ADMIN_IP` | `admin.ip` |
| `ANKUSA_CLAIM_CHECK_IP` | `gateway.ip` |
| `ANKUSA_ADMIN_TOKEN` | `admin.auth`: one bearer token holding every scope and `tenant:*`; replaces the file's `admin.auth` block. Only its SHA-256 is kept. See [Control-plane authentication](#control-plane-authentication) |
| `ANKUSA_ROUTES_ADMIN_TOKEN` | `routes.admin.auth`: one token holding `routes:read`, `routes:write` and `tenant:*` |
| `ANKUSA_CLAIM_CHECK_TOKEN` | `gateway.auth.authenticators`: one token authenticator holding `claims:read` and `tenant:*` (the rest of `gateway.auth` is kept) |
| `ANKUSA_ROUTES_ENABLED` | `routes.enabled` |
| `ANKUSA_ROUTES_STORE_URL` | `routes.store.url` |
| `ANKUSA_SOURCE_STORE_URL` | `source_store.url` |
| `ANKUSA_WAL_TYPE` | `wal.type` (`disk`, `dual`, `none`; the queue's mode) |
| `ANKUSA_INTAKE_NODE_ID` | `intake.node_id` (`wal.type: dual`: the node's stable identity in the intake log) |
| `ANKUSA_STORAGE_TYPE` | `storage.type` (`local`, `s3`, `gcs`) |
| `ANKUSA_S3_BUCKET`, `ANKUSA_S3_REGION`, `ANKUSA_S3_ENDPOINT` | `storage.s3.bucket/region/endpoint` |
| `ANKUSA_GCS_BUCKET` | `storage.gcs.bucket` |
| `ANKUSA_STORAGE_KEY_PREFIX` | `storage.key_prefix` |
| `ANKUSA_BACKUP_ENABLED` | `backup.enabled` |
| `ANKUSA_METRICS_ENABLED`, `ANKUSA_METRICS_PORT`, `ANKUSA_METRICS_IP` | `metrics.enabled/port/ip` |

When the config names no static keys, the S3 adapter looks for credentials in
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (+ `AWS_SESSION_TOKEN`), then web
identity (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`, as IRSA sets them),
then the EC2 instance profile (IMDSv2), caching each until shortly before it
expires.

A `${VAR}` the loader cannot resolve (an unset variable without a `:-`
default, or a `${` that is not a variable, file or secret-manager reference) is
a load error naming the key, never a literal string.

Sources and sinks are not env-overridable: they carry behaviour, so they live in
the file, with secrets injected through `${VAR}`, `${file:…}` or `${sm:…}`.

### Secret sources

A secret reaches the file three ways, all resolved when the file is loaded and
again on a [reload](#rotating-without-a-redeploy):

| Form | Reads |
| --- | --- |
| `${VAR}` | the environment |
| `${file:/abs/path}` | the file, minus one trailing newline (what a Kubernetes secret volume or a Docker secret holds). Absolute path, at most 64 KiB. Anywhere a string goes |
| `secret_file: /abs/path` (or a list) | the same, as `secret:` of a `verify` block or an `http` sink (a source's, `lifecycle`'s or `queue.dlq.overflow_sink`). Exclusive with `secret`; a list is a rotation window. The path may use `${VAR}`; `${file:${VAR}/key}` is not a reference |
| `${sm:<provider>:<ref>}` | a secret manager, through the provider of that name under `secrets.providers` |

```yaml
secrets:
  cache_ttl_ms: 0                       # how long a ${sm:} value is reused by the next load (0..86400000)
  providers:
    prod-vault:
      type: vault
      address: https://vault.internal:8200   # https, or http on a loopback address
      token: "${file:/var/run/secrets/vault-token}"
      mount: secret                      # KV v2 mount (default secret)
      namespace: team-a                  # optional, Vault Enterprise
      timeout_ms: 5000
    aws:
      type: aws                          # AWS Secrets Manager
      region: us-east-1
      # endpoint, access_key_id, secret_access_key, session_token: optional; without keys
      # the usual chain is walked (environment, EKS web identity, EC2 instance profile)

sources:
  stripe:
    verify:
      type: stripe
      secret:
        - "${sm:prod-vault:ankusa/stripe#whsec}"   # field whsec of secret/ankusa/stripe
        - "${sm:aws:prod/stripe-old}"               # a whole secret
```

`#<field>` picks one field of a JSON secret (Vault KV v2 data, or an AWS
`SecretString` holding a JSON object). Vault with no `#` needs exactly one
field. A provider's own credentials come from `${VAR}` or `${file:…}`, never
from another `${sm:}`. Providers are `AnkusaGatewayServer.SecretProvider.Vault` and
`AnkusaGatewayServer.SecretProvider.AwsSecretsManager`, behind the
`AnkusaGatewayServer.SecretProvider` behaviour (`fetch(ref, opts)` returning
`{:ok, binary} | {:error, :not_found | :unavailable}`).

A reference that cannot be resolved at boot (a missing file, a manager that is
down, a secret that is not there) is a load error naming the key and the
reference, never a value. Secrets and tokens never appear in a message, and
`providers` (a token among its keys) is not part of the running config, so
`print-config` and `GET /v1/config` never show it. `secret_file` and `${file:}`
are read from the file of this host only: a source
an API client submits cannot use them.

#### Rotating without a redeploy

A [config reload](#reloading-the-config) (`SIGHUP`, or `POST /v1/config/reload`)
re-reads the file, resolves every reference again and republishes the sources the
file declares (`source_store.type: static`): a rotated secret takes effect
without a restart. Rotation is two reloads and a
list: put the new secret first and keep the old one second (`secret: [new,
old]`, or `secret_file: [/new, /old]`) until the provider has switched, reload,
then drop the old one and reload again. A hook that verifies with either secret
is accepted in between.

A reference that fails *on a reload* does not take verification down: it keeps
the value of the last good load, and the reload logs a warning naming the key
and the reference and returns it under `kept`. A reference that has no
previous value (a path you just added) is an error and nothing is applied, as
is a file that no longer parses or a source the instance would refuse to boot
with. `cache_ttl_ms` above `0` makes a reload reuse a `${sm:}` value fetched
within that many milliseconds (a manager with an API quota). With
`source_store.type: persistent` or `redis` the file's sources are seeds, which a
reload does not republish (it logs that it did not). A reload applies `sources`
only: a secret under `lifecycle`, `queue`, `storage` or any other key is read at boot
and changes with a restart: the reload that finds one changed is refused.

### Reloading the config

`config_version` is the version of the file format (`2`; a file without the key
is version 1). An image reads every version up to its own: a file written for an
older format is migrated as it loads (the loader's migration map, applied before
`${…}` is substituted — version 1 to 2 moves the claim-check listener's
`claim_check.*` keys under `gateway`, see [The gateway](#the-gateway-config_version-2)),
and a file that says a version newer than the image reads
is refused at boot with `config_version` named, so an older image never guesses
at a newer file.

A running node re-reads its file on `SIGHUP` (`kill -HUP 1` in the container,
`kubectl exec … -- kill -HUP 1`) or on

```sh
curl -X POST http://127.0.0.1:4002/v1/config/reload \
  -H "authorization: Bearer $ADMIN_TOKEN"
# {"status":"reloaded","keys":["log.level","rate_limits.tenants.acme.rate"],"sources":[],"kept":[]}
```

and applies the keys that may change while it runs: `log` (`level` and `format`,
and only when the file's value changed: a level set with `PUT /v1/log-level`
survives a reload that does not touch `log`), `rate_limits` (all but `scope`
and `overrides`; a tenant's `quota` included, and the counts already made are
kept),
static `sources` (a rotated secret, an added or removed source), the `routes`
seed, `dispatch.concurrency`, `dispatch.sink_concurrency`, `dispatch.tenants`,
`metrics.detail` (the metric definitions are rebuilt, so their counters restart
from zero) and `admin.gauge_interval_ms`. The seed is applied as a difference
through the routes API: a changed or new seed route is replaced, a route that left
the seed is deleted, a route created through the API is left alone, and every
seed route needs an `id`. A lowered dispatch limit never drops a delivery that is
running: it stops the next start until the count is below it.

Any other key that changed (`http.port`, `wal.type`, a listener's `tls`, any
`gateway.*` key, …) needs
a restart. The reload is then refused with nothing applied, over HTTP `409`:

```json
{"error": "not_reloadable", "keys": ["http.port"], "message": "…"}
```

The file's keys are compared with the document the running config was built from,
after the environment is substituted: an unchanged `ANKUSA_*` override is not a
change. Other answers: `422 invalid_config` (the file no longer loads, a
reference with no previous value cannot be resolved, a source or seed route the
node would refuse; `message` names the key, never a value), `503 audit_backlog`
or `503 store_unavailable` (the trail cannot record the reload, so it is not
made), `409 reload_unavailable` (an instance embedded in your own application
that never registered a reload with `Ankusa.Reload.register/2`). The caller needs
`config:write` and `tenant:*`. Each reload writes one audit row
(`action: config.reload`, the caller or `system` for a signal as the actor,
`detail.keys` the keys that changed, `result` `ok` or `failed`); a refused reload
writes none. Reloads on one node run one at a time, and are node-local: signal or
call every node.

### Starting points

All loadable as-is. Copy one, delete what you don't use, replace the `${VAR}`s:

| File | What it is |
| --- | --- |
| [`config-examples/reference.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/reference.yml) | every key, at its default, with the alternatives |
| [`config-examples/single-node.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/single-node.yml) | one box: a disk queue, Stripe + GitHub, HTTP sink |
| [`config-examples/kafka-fanout.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/kafka-fanout.yml), [`rabbitmq-fanout.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/rabbitmq-fanout.yml), [`nats-fanout.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/nats-fanout.yml) | queue fan-out, with the claim-check gateway (`claim_check` role included) |
| [`config-examples/multi-tenant.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/multi-tenant.yml) | one instance, many tenants, tenant in the URL |

## Library configuration (Elixir)

Two structs, both built once at boot and passed down the supervision tree.
Never `Application.get_env/2` scattered through call sites:

- **`%Ankusa.Config{}`**. Instance-wide: roles, ports, adapters, tuning.
- **`%Ankusa.Source{}`**. Per catch-URL: verification, sinks, tenant.

<a id="ankusa-config"></a>

### `%Ankusa.Config{}`

Built with `Ankusa.Config.new/1` from a keyword list; unknown keys raise
`ArgumentError` at boot (fail fast on a typo, not at 3am). Every map-valued
section is **deep-merged** over the defaults, so pass only the keys you want to
change: `:listener`, `:batcher`, `:dispatch`, `:storage`, `:claim_check`,
`:backup`, `:admin`, `:metrics`, `:routes`, `:rate_limits`, `:dedupe`,
`:fleet`, `:quarantine`, `:queue`, `:archive`, `:lifecycle`, `:audit`,
`:tenants`, `:egress` (`egress.pools` is merged one level down), `:secrets` and `:intake`.

The example lists the keys `Ankusa.Config.new/1` accepts, at their defaults. As `config :ankusa` app env, the autostarted default instance reads only `:autostart`, `:port`, `:data_dir`, `:roles` and `:sources`; pass the rest to `Ankusa.Config.new/1` or an `Ankusa.Instance` child spec.

```elixir
config :ankusa,
  instance: :default,
  port: 4000,
  data_dir: "./data",
  roles: [:edge, :dispatch, :storage],
  max_body_bytes: 8_000_000,
  store_headers: %{drop: ~w(authorization proxy-authorization cookie set-cookie x-api-key x-auth-token), hash: []},
  route_resolver: {Ankusa.RouteResolver.Path, []},
  source_store: {Ankusa.SourceStore.Static, sources: %{}},
  wal: :disk,
  direct_publish_timeout_ms: 8_000,
  batcher: %{
    partitions: 4,
    max_batch: 256,
    max_commits: 64,
    group_commit_max_bytes: 4_194_304,
    group_commit_max_records: 1_024,
    group_commit_delay_ms: 1,
    max_delay_ms: 0,
    max_queue: 10_000,
    max_queue_bytes: 268_435_456
  },
  dispatch: %{
    batch: 128,
    concurrency: 32,
    max_inflight: 4096,
    max_inflight_bytes: 134_217_728,
    attempt_timeout_ms: 30_000,
    sink_concurrency: 8,
    breaker_failures: 5,
    breaker_open_ms: 30_000,
    breaker_max_open_ms: 300_000,
    region: nil,
    tenants: %{
      default: %{max_inflight: 1024, max_inflight_bytes: 33_554_432, concurrency: 16},
      "acme" => %{max_inflight: 2048, concurrency: 24}
    },
    retry: {Ankusa.RetryPolicy.Exponential, []}
  },
  storage: %{
    blob_store: {Ankusa.BlobStore.LocalFS, []},
    key_prefix: "",
    codec: {Ankusa.Codec.Raw, []},
    roll_bytes: 16 * 1024 * 1024,
    roll_ms: 30_000,
    interval_ms: 1_000,
    max_segments_per_tick: 16
  },
  claim_check: %{
    pack_max_bytes: 16_777_216,
    retention_days: nil,
    sweep_interval_ms: 3_600_000,
    redeem_grace_ms: 86_400_000,
    sweep_max_objects: 10_000,
    bucket_expiry_days: nil,
    blob_stores: nil,
    placement: :ordered,
    store_cooldown_ms: 30_000,
    key_layout: :flat,
    read_deadline_ms: 5_000,
    read_timeout_ms: 3_000,
    read_retries: 1,
    read_max_inflight: 48,
    read_queue_max: 256,
    read_cache_bytes: 128 * 1024 * 1024,
    read_cache_max_entry_bytes: 1024 * 1024,
    ref_signing_keys: [],
    ref_ttl_ms: nil,
    accept_unsigned_refs: nil
  },
  backup: %{
    enabled: false,
    interval_ms: 60_000,
    keep: 3,
    blob_store: nil,
    secondary: nil,
    timeout_ms: 120_000,
    verify_interval_ms: nil,
    signing_key: [],
    final_timeout_ms: 20_000,
    max_age_ms: nil,
    require_fresh: false
  },
  admin: %{enabled: false, port: 4002, ip: "127.0.0.1", gauge_interval_ms: 15_000},
  routes: %{
    enabled: false,
    max_routes: 1_000_000,
    memory_budget_bytes: 8_589_934_592,
    store: {Ankusa.Routes.Store.ETS, []},
    cache: %{max_size: 50_000, ttl_ms: 30_000, negative_ttl_ms: 5_000, gc_interval_ms: 60_000},
    trusted_proxies: [],
    ip_rules: %{default: :allow, rules: []},
    admin: %{port: 4003, ip: "127.0.0.1"},
    log_sample: 100,
    ip_denied_status: 403,
    seed: []
  },
  rate_limits: %{
    default: nil,
    tenants: %{},
    per_ip: nil,
    node: nil,
    sources: %{default: %{bytes_per_second: 100_000_000}}
  },
  quarantine: %{
    burst: 100,
    rate: 20,
    max_bytes: 1_073_741_824,
    retention_days: 14,
    hold_total_bytes: 1_073_741_824,
    hold_max_hooks: 10_000,
    hold_max_bytes: 67_108_864,
    hold_rate: 20,
    hold_burst: 100
  },
  audit: %{retention_days: 365},
  tenants: %{max: 1_000_000},
  lifecycle: %{sinks: []},
  egress: %{
    allow_insecure_http: false,
    deny_cidrs: ~w(0.0.0.0/8 127.0.0.0/8 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16
                   100.64.0.0/10 169.254.0.0/16 ::/128 ::1/128 fc00::/7 fe80::/10),
    allow_cidrs: [],
    allow_hosts: [],
    deny_hosts: ["metadata.google.internal"],
    pools: %{
      pool_size: 32,
      pool_count: 1,
      pool_timeout: 5_000,
      pool_max_idle_ms: 60_000,
      conn_max_idle_ms: 30_000,
      max_pools: 1_024,
      max_pools_per_tenant: 256,
      protocols: [:http1, :http2]
    }
  }
```

The gateway's listener keys are not core's: `Ankusa.Gateway.Config.new/2`
(package `ankusa_gateway`) takes `instance`, `port`, `ip`, `tls`,
`max_concurrent_requests`, `auth`, `authz` and `claims`, and
`{Ankusa.Gateway, config}` starts beside the instance. See
[The gateway](#the-gateway-config_version-2) and
[`ankusa_gateway/README.md`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway/README.md).

| Key | Default | Meaning |
| --- | --- | --- |
| `instance` | `:default` | Registry namespace. See [`architecture.md#instance-model`](architecture.md#instance-model). Two instances with different names run independently in one VM. |
| `data_dir` | `"./data"` | Root for on-disk state; actual paths are `<data_dir>/<instance>/{store,segments}`: the node's RocksDB store and the LocalFS blob root. |
| `roles` | `[:edge, :dispatch, :storage]` | Which children boot. Core has three; the gateway is its own library, so a gateway-only node is `roles: []` with `{Ankusa.Gateway, config}` beside the instance (see [`claim-check.md`](claim-check.md)). `ANKUSA_ROLES=edge,dispatch` (comma-separated) overrides this at runtime in the default Ankusa.Application. The roles divide the hook's life: `:edge` accepts and commits it, `:dispatch` delivers it, `:storage` archives it, and the hook is deleted once its last obligation clears — so `edge,dispatch` and `edge,dispatch,storage` both reclaim delivered hooks, and an archive that is off or behind never holds up delivery. All the roles share one node-local store, so they run in one BEAM (see [`deployment.md`](deployment.md)). With `wal: :none` the roles that only read the queue (`:dispatch`, `:storage`) are dropped from this list rather than rejected, so an existing all-role deployment can flip `wal.type` with no other change; `GET /health` on the admin port reports the effective roles. `roles: []` is legal under any `wal`: the node does no queue work, which is what a gateway-only node runs on. |
| `port` | `4000` | Bandit HTTP port. `PORT` env var overrides in the default Ankusa.Application. |
| `listener.max_connections`, `listener.num_acceptors` | `20_000`, `nil` (two per scheduler) | Open connections per listener, spread over the acceptors; past it new connections are closed. Positive integers. |
| `listener.read_timeout_ms` | `10_000` | A connection that sends nothing for this long is closed (slowloris, idle keep-alive). |
| `listener.body_read_timeout_ms`, `listener.request_deadline_ms` | `15_000`, `30_000` | One read of the request body, and the whole body, must complete within these; the ingest port answers `408` past either. |
| `listener.max_requests_per_connection` | `1_000` | A keep-alive connection is closed after this many requests. |
| `listener.max_header_count`, `listener.max_header_length` | `64`, `16_384` | Request-head limits, enforced before any body is read. |
| `listener.http2` | `false` | Serve HTTP/2 (off: HTTP/1.1 only). |
| `listener.drain_delay_ms`, `listener.drain_timeout_ms` | `5_000`, `30_000` | A stop (SIGTERM) first answers `/ready` with `503` and `"status": "draining"`, keeps serving for `drain_delay_ms` (an integer >= 0) so a load balancer sees the flip, then closes the ingest listener, which waits for the requests it is serving (`Ankusa.Listener.ingress_shutdown_timeout_ms/1`: the batcher's 15 s record deadline, a 2 s store commit and a 5 s margin = 22 s; 13 s under `wal: :none`, 24 s under `wal: :dual`), and waits for every batcher to hold nothing, all within `drain_timeout_ms` (an integer >= 1). A node with the `:edge` role refuses a `drain_timeout_ms` below that wait. Set `terminationGracePeriodSeconds` to at least `(drain_delay_ms + drain_timeout_ms) / 1000 + 10`, plus `backup.final_timeout_ms` when the node backs up ([`deployment.md`](deployment.md)). Not secret: `/v1/config` shows both. |
| `listener.tls` | `nil` | The ingest listener's TLS block (`certfile`, `keyfile`, `cacertfile`, `verify`, `versions`, `ciphers`). The `listener` limits apply to every listener; this key is the ingest port's alone. See [Listeners](#listeners-limits-tls-and-mtls). |
| `max_body_bytes` | `8_000_000` | Hard cap on a request body. A `Content-Length` over it is `413` before any of the body is read; a body without one (chunked) is cut off at the cap while streaming. |
| `store_headers` | `%{drop: [...the six credential headers above], hash: []}` | Which request headers a hook is stored with (`Ankusa.Edge.StoredHeaders`), applied after verification. `drop` removes a header from the stored hook, `hash` keeps it with the value replaced by `"sha256:<hex>"`; names are case-insensitive and a name in both lists is dropped. An absent `drop` or `hash` keeps the default's list. See [Stored headers](#stored-headers). |
| `route_resolver` | `{Ankusa.RouteResolver.Path, []}` | `{module, opts}` implementing `Ankusa.RouteResolver`: catch-URL scheme. See [`multi-tenancy.md`](multi-tenancy.md). |
| `source_store` | `{Ankusa.SourceStore.Static, sources: %{}}` | `{module, opts}` implementing `Ankusa.SourceStore`. `SourceStore.Persistent` adds API-managed, tenant-scoped sources persisted in this node's store (the image's `source_store.type: persistent`); `Ankusa.SourceStore.Redis` (`ankusa_redis`, the image's `source_store.type: redis`) keeps them in Redis, shared across nodes; the rest is read-only. |
| `wal` | `:disk` | The queue's durability mode; the name is historical. `:disk` fsyncs every hook in this node's RocksDB store before the ack. `:dual` fsyncs it here **and** confirms it in a replicated intake log before the ack; it needs `intake.type`, `intake.node_id`, `backup.enabled` with `backup.max_age_ms`, and the `:edge` role, and boot refuses otherwise (see [ADR 0002](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0002-dual-commit-intake-log.md)). `:none` commits nothing: ingest acks on the sinks' confirm, every static source needs at least one sink whose `:ok` means durable (`c:Ankusa.Sink.durable?/1`), and the queue's reader roles (`:dispatch`, `:storage`) are dropped from `roles`. See [`delivery.md`](delivery.md#direct-mode). |
| `direct_publish_timeout_ms` | `8_000` | `wal: :none` only: the one deadline every sink must confirm under (YAML `wal.publish_timeout_ms`). Keep it below the provider's own timeout. |
| `intake.type` | `nil` | The adapter, under `wal: :dual`: an atom an installed adapter package declares under `:ankusa_intake_adapters` in its application env (`:kafka`, from the `ankusa_kafka` package, the only production adapter; `:memory` is a test double, `Ankusa.Intake.Memory`). An undeclared type is refused at boot, naming the declared ones. |
| `intake.node_id` | `nil` | This node's identity in the log, `[a-z0-9._-]{1,64}`, **stable across a replacement**: the replacement node starts with the lost node's id and replays its records. A store stamped with another id refuses to boot. |
| `intake.fleet`, `intake.topic` | `"default"`, `nil` | The log's name is `intake.topic`, else `ankusa.intake.<fleet>` (a Kafka topic). |
| `intake.options` | `[]` | The adapter's own options (a keyword list, passed through whole: `intake.options` of `:kafka` takes `brokers`, `tls`, `sasl`). The YAML image reads them from `intake.kafka`. Redacted in `GET /v1/config`: only their keys and non-secret identifiers show. |
| `intake.publish_timeout_ms` | `2_000` | The one publish attempt's deadline (100-60 000, and under the batcher's 15 s record deadline under `dual`). A timeout is a failure; the reconciler republishes. |
| `intake.reconcile_deadline_ms` | `20_000` | A half-persisted hook the reconciler has not completed within this is *stuck*: its fleet dedupe claim is released and `ankusa_intake_reconcile_stuck` rises (1 000-600 000; under `dedupe.scope: :fleet` it must be below `fleet.pending_ttl_ms`). |
| `intake.breaker_failures`, `intake.probe_ms`, `intake.retry_after_s` | `3`, `1_000`, `2` | The breaker opens after this many failed attempts in a row, lets one batch probe after `probe_ms`; while open every new hook is `503 intake_unavailable` with this `Retry-After` (1-100, 100-60 000, 1-300). |
| `intake.offset_flush_ms` | `1_000` | How often the watermark (`m:intake_seq`) and offset (`m:intake_offset`) are written without traffic (100-60 000). |
| `intake.pending.max_records`, `intake.pending.max_bytes` | `50_000`, `268_435_456` | The pending set (records not yet confirmed in both places) is bounded; a full set is `503 intake_unavailable` (`ankusa_intake_refused_total{reason="backlog"}`) before a seq is assigned. |
| `intake.max_record_bytes` | `10_000_000` | One intake record's ceiling; at least `max_body_bytes + 65 536` so a body the node accepts always fits. |
| `intake.recover_on_boot`, `intake.verify_topic` | `true`, `true` | Replay the log into the store at boot (`false`: run `mix ankusa.recover` by hand); verify the log's settings at boot (`false` says `intake topic settings UNVERIFIED` in the startup line). |
| `batcher.partitions` | `4` | One group-commit `GenServer` per partition: where request bodies are held, delivery rows encoded and dedupe keys read (a prefetch the writer re-validates). Partitions do not add commits: the queue writer merges every partition's queued batches into one group (`batcher.group_commit_*`), so the number buys parallel preparation and fault isolation, not fsyncs. |
| `batcher.max_batch` | `256` | Flush once this many envelopes have queued in one partition. |
| `batcher.max_commits` | `64` | Commits one partition keeps in flight. A batch is handed to the writer without waiting for the one ahead, so the writer finds every waiting caller in its mailbox and merges them into one group (and, under `wal.type: dual`, a publish overlaps the next local write); a caller waits for its own group, not for the commit ahead of it plus its own. The writer applies a group without an fsync and the queue's syncer (`Ankusa.Queue.Syncer`) fsyncs the WAL once for every group applied so far, so the next group is assembled while one syncs ([`storage.md`](storage.md)). Measured with 256 closed-loop clients, 10 KB bodies, 4 partitions and a 5 ms fsync (`bench/store_commit.exs`, `SWEEP=1`): 1 slot, 64 hooks per commit and 5.6 k hooks/s; 64 slots, 130 per commit and 10.7 k/s (before the pipelined fsync). `1` is the old one-at-a-time behaviour. Bounded by `batcher.max_queue` either way. |
| `batcher.group_commit_max_bytes` | `4_194_304` (4 MiB) | The most body bytes the writer merges into one group, across partitions: one store write, one fsync and, under `wal.type: dual`, one produce request. Every caller in a group waits for the whole group, so this bounds the ack latency a backlog adds (64 MiB at ~1 GB/s of WAL write is 65 ms before the fsync, which alone breaks the 50 ms p99); a single call larger than the cap is still committed alone. |
| `batcher.group_commit_max_records` | `1_024` | The most hooks in one group. A call that would pass either cap starts the next group. |
| `batcher.group_commit_delay_ms` | `1` | How long a saturated writer waits for the callers it just answered to call again, so they join the next group instead of forming the one after it (a closed loop of clients otherwise splits into two cohorts that commit alternately, each half the size it could be). Applies only when the writer's last group held 64 or more hooks, so it never delays a request at low concurrency (a wait there costs most of the throughput of a 32-client closed loop once the fsync is cheap); `0` disables it. |
| `batcher.max_delay_ms` | `0` | Commit immediately. The store commit runs in a task, so waiting is a scheduling hop rather than head-of-line blocking. Raise it to trade a little ack latency for larger batches. |
| `batcher.max_queue` | `10_000` | Bound per partition, counting buffered **and** in-flight records; full means `{:error, :overload}` → `503`. |
| `batcher.max_queue_bytes` | `268_435_456` (256 MiB) | The same bound in body bytes, buffered and in flight, so a burst of large hooks sheds load (`503`) before it exhausts memory. |
| `dispatch.batch` | `128` | Delivery rows claimed per store scan. |
| `dispatch.concurrency` | `32` | Max sink deliveries in flight at once. Keep Req's Finch pool (default 50) at least this large for `Sink.Http`. |
| `dispatch.max_inflight` | `4096` | Max claimed, unfinished deliveries. Bounds how much a stalled destination can hold. |
| `dispatch.max_inflight_bytes` | `134_217_728` (128 MiB) | ...and the max sum of their stored hook sizes. |
| `dispatch.attempt_timeout_ms` | `30_000` | A delivery attempt that has not returned after this is killed and counts as a failed attempt (`{:attempt_timeout, ms}`). Keep it above every sink's own timeout. |
| `dispatch.sink_concurrency` | `8` | Each sink of each source of each tenant (`{tenant_id, source_id, sink index, module}`) has its own queue and its own breaker; at most this many of its attempts run at once. `nil` leaves only the global `concurrency` cap. A value above `concurrency` is accepted: the global cap binds first. It is also a rate ceiling: one key delivers at most `sink_concurrency` ÷ the sink's latency per second (8 attempts of 5 ms is 1 600 a second, of 100 ms is 80), so raise it, or set `nil`, for a source whose volume needs more. |
| `dispatch.tenants.default` | `%{max_inflight: 1024, max_inflight_bytes: 33_554_432, concurrency: 16}` | A tenant's share of the three global limits above: the most claimed, unfinished deliveries it may hold, the most stored hook bytes in them, and the most of its attempts running at once. A tenant whose sink is slow fills its own window and nobody else's; the global limits still apply on top. A tenant is the hook's tenant id (`default` for a hook without one). Defaults are a quarter of the global window and half of `concurrency`: **a deployment whose hooks all share one tenant should raise them to the global values.** Each key is a positive integer. |
| `dispatch.tenants["acme"]` | _(none)_ | Overrides any of the three keys for the tenant with that id; a key it leaves out comes from `default`. In YAML the tenant id is the key under `dispatch.tenants` (`default` there is always the default entry, so a tenant named `default` takes it). `ankusa_dispatch_tenant_inflight{tenant}` reports the claimed rows of the 100 tenants holding the most. |
| `dispatch.breaker_failures` | `5` | Consecutive failures that open a sink's breaker; `0` never opens one. An open sink's rows wait without spending attempts. |
| `dispatch.breaker_open_ms`, `dispatch.breaker_max_open_ms` | `30_000`, `300_000` | How long a breaker stays open, doubling per consecutive open up to the max; one probe attempt then closes it or reopens it. In memory: a restart closes every breaker. |
| `dispatch.retry` | `{Ankusa.RetryPolicy.Exponential, []}` | `{module, opts}` implementing `Ankusa.RetryPolicy`: the instance's policy; a source's `retry:` lays options over `opts`. Whatever the module, `opts[:max_elapsed_ms]` (default `86_400_000`, 24 h; 1000 to 2 592 000 000) is the horizon: a delivery still failing that long after its first attempt is dead-lettered. The shipped policy's other options: `base_ms` (100), `max_ms` (300 000), `max_attempts` (`nil`: unlimited), `jitter` (`true`). |
| `dispatch.max_retry_after_ms` | `3_600_000` | The longest pause a sink's `Retry-After` or throttle answer (`{:retry_after, ms, _}`) can impose on one retry. 1000 to 86 400 000. The horizon still ends the delivery. |
| `dispatch.region` | `nil` | The region this deployment runs in (YAML `node.region`, `ANKUSA_REGION`): stamped on every queue message as `region`, beside `instance` (the instance's name), and on the AsyncAPI document as the `x-ankusa-region` extension. `nil` = none: `region` is `null` in messages and the extension is absent. `nil` or a non-empty string of at most 64 bytes. Not secret: `/v1/config` shows it. It lives in `dispatch` because `Ankusa.Config` has no field to spare. |
| `egress.pools.pool_size`, `egress.pools.pool_count` | `32`, `1` | HTTP/1 connections per pool, and shards per pool, of the pool each receiver address gets (`Ankusa.HttpClient.Pools`). Integers 1 to 1024 and 1 to 64. Several sinks posting to one receiver share one pool, so keep `pool_size * pool_count` at or above `dispatch.concurrency`: boot warns when it is not, and a pool smaller than the concurrency that can reach it caps that receiver's throughput at `pool_size ÷ latency` with nothing to say so. A sink overrides them with `pool: [pool_size:, pool_count:, pool_timeout:, protocols:]`. |
| `egress.pools.pool_timeout` | `5_000` | How long a request waits for a free connection of its pool; then that attempt fails as a transport error and is retried. 1 to 600000. |
| `egress.pools.pool_max_idle_ms`, `egress.pools.conn_max_idle_ms` | `60_000`, `30_000` | A pool with no request in flight for `pool_max_idle_ms` is closed by the sweep (every 30 s), and so is a deleted source's idle pool at once; a connection idle for `conn_max_idle_ms` is not reused. Positive integers. |
| `egress.pools.max_pools`, `egress.pools.max_pools_per_tenant` | `1_024`, `256` | The most live pools of the instance, and the most one tenant's deliveries opened. At a ceiling the least recently used idle pool (the tenant's own, for its ceiling) is closed to make room; when every pool in scope has a request in flight the request is refused as `{:error, {:unavailable, :pool_limit}}` and retried. `max_pools * pool_size * pool_count` is the most connections this can open: boot warns when it passes `ulimit -n`. Integers 1 to 65536. Gauge `ankusa_http_pools`, counters `ankusa_http_pool_closed_total{reason}` and `ankusa_http_pool_refused_total{scope}`. |
| `egress.pools.protocols` | `[:http1, :http2]` | The HTTP versions a pooled connection may negotiate (ALPN). `[:http2]` alone multiplexes one connection per shard (`pool_size` does not apply). |
| `storage.blob_store` | `{Ankusa.BlobStore.LocalFS, []}` | `{module, opts}` implementing `Ankusa.BlobStore`. See [`storage.md`](storage.md). |
| `storage.key_prefix` | `""` | Prepended to the key of every new segment: `""`, or one or more `name/` parts (`[A-Za-z0-9._-]`). Nodes sharing one bucket each take their own, or share the prefix and differ by `intake.node_id` (the dated layout puts the node in the key). The archive catalogue records each segment's full key, so changing the prefix moves only new segments; archived ones are still read where they were written. Claims are never prefixed. |
| `storage.codec` | `{Ankusa.Codec.Raw, []}` | `{module, opts}` implementing `Ankusa.Codec`: segment record framing. A module that exports `id/0` has that one-byte id written in the segment header (`Raw` is `1`). |
| `storage.roll_bytes` | `16 MiB` | Roll a new segment past this size: a backlog of this many bytes is written at once. |
| `storage.roll_ms` | `30_000` | ...and a smaller batch (a partial segment) is written once its oldest hook has waited this long. `0` writes every tick. An archive replay's `to` must be at least `roll_ms + interval_ms` old, so the compactor has written the window. |
| `storage.interval_ms` | `1_000` | Compactor tick interval. |
| `storage.max_segments_per_tick` | `16` | The most segments one compactor tick writes; the rest of a backlog waits for the next tick. A positive integer. |
| `storage.blob_store` `:sse` | not set | `sse: %{type: :aes256}` or `%{type: :kms, key_id: key}` in the options of `Ankusa.Gateway.BlobStore.S3`, `GCS`, `Azure` (`key_id` = the encryption scope) and `OCI`: server-side encryption, sent on every `put/4` of that store (segments, backups, claim packs: whichever are configured on it). Checked at boot; `LocalFS` refuses it. See [`Ankusa.Gateway.BlobStore.SSE`](storage.md#encryption-at-rest). |
| `secrets.kek` | `nil` | The key-encryption key for stored source secrets: 32 bytes, base64 (`openssl rand -base64 32`), optionally `"<id>:<base64>"` (the id is written into every value it encrypts; without one it is a digest of the key). Encrypts the secret-bearing fields (those `Ankusa.Admin.Redact` hides) of every spec `Ankusa.SourceStore.Persistent` or `Ankusa.SourceStore.Redis` stores, with AES-256-GCM. A stored source no configured key opens refuses the boot. `/v1/config` shows it as `[REDACTED]`. |
| `secrets.kek_previous` | `[]` | Keys that may still decrypt, never encrypt: the old key while a rotation is rolled out. Needs `kek` or `kek_provider`. |
| `secrets.kek_provider` | `nil` | `{module, fun, args}` instead of `kek`: called once when the source store starts, returning `{:ok, [kek \| previous]}` (each a `kek` string or `{id, key}`; the first is current). Exclusive with `kek`. A provider that fails refuses the boot. |
| `claim_check.pack_max_bytes` | `16_777_216` | Target size of one claim pack; a body larger than this still gets a pack of its own. Must be a positive integer. |
| `claim_check.retention_days` | `nil` | LocalFS-only sweeper retention; `nil` disables the retention pass. A pack a claim lease holds is never deleted, whatever its date. |
| `claim_check.sweep_interval_ms` | `3_600_000` | Sweeper tick interval: the lease pass and one tenant's claim partitions. A tick that left work behind in its tenant is followed by one after 5 s, and one that finished a tenant with more to visit by a step after 100 ms, so a pass over many tenants runs back to back and then waits this interval. |
| `claim_check.redeem_grace_ms` | `86_400_000` | How long after its hook is delivered, or evicted from the DLQ, a claim pack stays leased, so the consumer of a queue message that carries the ref can still redeem it. At least the longest a consumer can lag its broker; ≥ 1. See [`claim-check.md`](claim-check.md#claim-leases). |
| `claim_check.sweep_max_objects` | `10_000` | The most packs, and the most lease rows, one sweeper tick deletes; the rest is `ankusa_claim_check_sweep_backlog` and waits for the next tick. ≥ 1. |
| `claim_check.bucket_expiry_days` | `nil` | Object-store claims only: the age, in days, at which the bucket's lifecycle rule expires `claims/` objects. A rule cannot see claim leases, so boot refuses a value below the retry horizon + `queue.dlq.retention_days` + the redeem grace, each in whole days. The horizon is the longest of `dispatch.retry`'s `max_elapsed_ms` (24 h, so 1 day, by default) and the `retry.max_elapsed_ms` of every source that routes to a claim-checking sink; a source written later (the admin API, `Ankusa.SourceStore.put/6`) that would outlast the rule is refused with `422 retry_exceeds_claim_expiry`, and a stored source that does refuses boot. `nil` logs the minimum instead. `nil` or ≥ 1. |
| `claim_check.blob_stores` | `nil` | `[{module, opts}, ...]`, the stores claim packs are written to and read from; `nil` uses `[storage.blob_store]`. A `LocalFS` claim store takes `root:` (an absolute path). A failed write moves to the next store; a read searches every one. Removing a store makes its claims unreadable. See [`claim-check.md`](claim-check.md#several-stores-and-failover). |
| `storage.blob_store`, `backup.blob_store`, `backup.secondary`, `claim_check.blob_stores` transport options | see the row below | The HTTP stores (`S3`, `GCS`, `Azure`, `OCI`) take these adapter options besides their credentials: `:timeout_ms` (`10_000`, a request carrying at most 1 MiB), `:upload_timeout_ms` (`60_000`, one request carrying more), `:op_deadline_ms` (`120_000`, 1 000 to 3 600 000: **one absolute deadline per blob operation**, covering every attempt, multipart part and, for a claim check-in, pack-id retry; a `Retry-After` that does not fit it is `{:error, {:throttled, seconds}}` at once), `:multipart_threshold_bytes` (`8_388_608`) and `:multipart_part_bytes` (`8_388_608`; at least 5 MiB, a multiple of 256 KiB), `:retries` (`2`, 0 to 10), `:breaker_failures` (`5`; `0` turns the per-`{endpoint, bucket}` breaker off), `:breaker_open_ms` (`30_000`), `:breaker_slow_ms` (`5_000`: the breaker also opens when the p99 of recent requests passes it), `:pool_size` (`32`), `:pool_count` (`1`) and `:pool_timeout` (`5_000`) of the Finch pool the instance starts for the endpoint. A value out of range is a boot error naming the store. See [`storage.md`](storage.md#conditional-writes-retries-checksums-multipart-pools). |
| `claim_check.placement` | `:ordered` | Which store a new pack goes to: `:ordered` the first, the others only while it fails; `:hash` the pack id's random bits pick one, spreading packs over every store. |
| `claim_check.store_cooldown_ms` | `30_000` | A store that failed a write, or could not answer a read, is skipped by later writes and searched last by later reads for this long, then tried again. Positive integer. |
| `claim_check.key_layout` | `:flat` | `:flat` = `claims/tenant=<t>/dt=<d>/<pack>`; `:sharded` adds `shard=<c>/` under the tenant (32 prefixes per tenant, against per-prefix request limits like S3's `503 SlowDown`). Reads try both layouts. See [`claim-check.md`](claim-check.md#sharded-keys). |
| `claim_check.read_deadline_ms` | `5_000` | The gateway answers every claim request within this: past it, `503 store_unavailable`. A store read that outlives it still finishes and fills the cache. Also bounds `redeem/3` on a gateway-only node (core `roles: []` with `Ankusa.Gateway`). See [`claim-check.md`](claim-check.md#under-load). |
| `claim_check.read_timeout_ms`, `claim_check.read_retries` | `3_000`, `1` | Per store request while reading a claim, and the retries after a failed one. A claim store's own `timeout_ms`/`retries` options are for writes. |
| `claim_check.read_max_inflight` | `48` | Per store, the ceiling of the gateway's adaptive limit on concurrent store reads: it halves when the store throttles (`429`, `503`) or does not answer, and grows back by one per round of successes. The HTTP stores read through a client connection pool of 50 per host (claim reads get a pool of their own, keyed by `read_timeout_ms`), which is why the default sits under 50: a ceiling above it only queues reads inside the client, and one that waits past the client's 5 s checkout timeout fails as a transport error. Two claim stores on one host share that pool. |
| `claim_check.read_queue_max` | `256` | Per store, reads waiting for a free slot; past it a read is answered `503` at once. `0` never waits. |
| `claim_check.read_cache_bytes` | `134_217_728` | Memory for the gateway's cached pack indexes and claims; `0` turns the cache off. |
| `claim_check.read_cache_max_entry_bytes` | `1_048_576` | A claim larger than this is served but never cached. |
| `claim_check.ref_signing_keys` | `[]` | `[current \| previous]`: strings of at least 16 bytes. With a key, every claim a node checks in gets a **v2 ref**, `urn:ankusa:claim:v2:<tenant>:<claim_id>:<exp_unix>:<signature>`, an HMAC-SHA256 under the first key over the tenant, claim and expiry, and the gateway holds each request to it before it reads anything (`400 bad_signature`; `410 ref_expired`). A ref signed with any listed key is served, so a rotation is: put the new key first, drop the old one once every ref it signed has expired. Set the same keys on every claim-writing node, the gateway, and any node calling `redeem/3`. `/v1/config` shows each as `[REDACTED]`. `[]` mints v1 refs. See [`claim-check.md`](claim-check.md#the-reference). |
| `claim_check.ref_ttl_ms` | `nil` | How long a v2 ref is good for, from the moment it is minted; positive. `nil` is the retention (`claim_check.retention_days`), else 30 days. |
| `claim_check.accept_unsigned_refs` | `nil` | Whether the gateway (and `redeem/3`) still serves a v1 ref, which carries no expiry. `nil` means only while `ref_signing_keys` is empty, so setting keys refuses every v1 ref (`400 unsigned_ref`); `true` keeps the refs already in queues working while keys roll out. `false` with no keys is a boot error. |
| `backup.enabled` | `false` | Back the store up to an object store while it runs, and restore the latest backup at boot when the store directory holds no database. A backup location that can't be read then refuses the boot (`{:store_restore_failed, path, reason}`) instead of starting empty. See [`storage.md`](storage.md#backup-and-restore). |
| `backup.interval_ms` | `60_000` | How often a checkpoint is uploaded: the most a lost host loses. Only files the last backup doesn't already have are uploaded. |
| `backup.keep` | `3` | Backups kept; older ones, and the files only they used, are deleted after each successful backup. |
| `backup.blob_store` | `nil` | `{module, opts}` for backup objects; `nil` uses `storage.blob_store`. Keys are under `storage.key_prefix` either way: a backup is one node's, and a node whose prefix holds another store's backups refuses to back up. With `LocalFS` the backup shares the host's fate, and the node logs a warning saying so. |
| `backup.secondary` | `nil` | `{module, opts}` of a second object store (another region or provider), under the same `storage.key_prefix`. Every backup is written to the primary and then to it, with the same checks; a run succeeds only when both hold it (a failing secondary is retried with backoff, and the primary is not uploaded again meanwhile). At restore the primary is tried first; if it is unreachable, empty, or fails a check, the secondary is. Its `:sse` option is checked like every other store's. |
| `backup.timeout_ms` | `120_000` | The most one object-store call of a backup, a verify or a restore may take before it counts as failed. A positive integer. |
| `backup.verify_interval_ms` | `nil` | Every this often the latest backup of every store is read back and checked (manifest signature, every file's size and sha256) without writing anything; a failure is logged and counted by `ankusa_backup_verify_failed_total{target}`. `nil` = never. A positive integer. |
| `backup.signing_key` | `[]` | HMAC-SHA256 key(s), each a string of at least 32 bytes (`openssl rand -base64 32`), as a string or a list: the first signs every manifest, any of them verifies, so a rotation lists the new key first and keeps the old one until its backups have aged out. With keys configured a restore refuses an unsigned or mis-signed manifest (`{:manifest_invalid, id, :unsigned \| :bad_signature}`); with none it checks nothing. `/v1/config` shows each as `[REDACTED]`. |
| `backup.final_timeout_ms` | `20_000` | A clean stop (SIGTERM, `docker stop`) takes one last backup before the store closes, at most this long. A positive integer; the supervisor waits this plus 10 s. |
| `backup.max_age_ms` | `nil` | `/ready` carries `"backup": "ok"` or `"failing"` (reason `"stale"`) once the last successful backup is older than this (or the uploader is not running). `nil` = no `backup` key. At least `backup.interval_ms`. |
| `backup.require_fresh` | `false` | A stale backup makes `/ready` answer `503`. Needs `backup.max_age_ms`. |
| `listener.ready_sink_error_window_ms` | `5_000` | `wal: :none` only: a sink whose last publish failed within this many ms makes `/ready` `503` with `"sinks": "failing"` (reason `"publish_failed"`). A sink that publishes again clears its own entry at once, so the window only bounds how long a failure counts when nothing publishes. YAML `health.sink_error_window_ms`. An integer >= 1. Not secret: `/v1/config` shows it. |
| `listener.ready_min_free_bytes` | `nil` | The free bytes the file system holding `data_dir` must keep. Below it `/ready` is `503` with `"disk": "failing"` (reason `"below_floor"`), before the store hits `ENOSPC`. Measured by `:disksup` (`:os_mon`), which core does not start and the server image does (an embedding app adds `:os_mon` to its `extra_applications`): with a floor and no `:disksup`, or a `df` that takes over 2 s, the reason is `"unmeasured"` and the node is unready. YAML `node.min_free_bytes`. `nil` = no `disk` key. An integer >= 1. Not secret. |
| `queue.max_oldest_due_ms` | `nil` | `/ready` carries `"backlog": "failing"` (reason `"over_threshold"`) while the oldest due delivery has waited longer than this, read from the same counters as `ankusa_queue_oldest_due_age_seconds`. A label: the answer stays `200`, since taking a node that is behind out of the load balancer only moves the load. `nil` = no `backlog` key. An integer >= 1. Not secret. |
| `admin.enabled` | `false` | Start the admin API and `Ankusa.Metrics` on this instance. Off for embedded use; the `jamescarr/ankusa` image turns it on. |
| `admin.port` | `4002` | The admin API's Bandit port. |
| `admin.ip` | `"127.0.0.1"` | The address the admin API binds: a strict IPv4/IPv6 literal (or an `:inet` tuple). |
| `admin.gauge_interval_ms` | `15_000` | How often `Ankusa.Metrics.Gauges` samples store/queue/quarantine depth, disk free, dispatch in-flight and open breakers for `/metrics`. |
| `admin.tls` | `nil` | A TLS block for the admin listener; see [Listeners](#listeners-limits-tls-and-mtls). |
| `admin.auth` | `%{mode: :none}` | Who may call the admin API: `mode` (`:none`, `:token`, `:jwt`, `:mtls`), `allow_insecure`, `tokens`, `jwt`, `mtls`. `mode: :none` is accepted only when `admin.ip` is loopback (or `allow_insecure: true`). See [Control-plane authentication](#control-plane-authentication). |
| `metrics.enabled`, `metrics.port`, `metrics.ip` | `false`, `4004`, `"127.0.0.1"` | A listener serving only `/metrics`, `/health` and `/ready` (`Ankusa.Metrics.Router`); see [A separate metrics listener](#a-separate-metrics-listener). |
| `metrics.tls` | `nil` | A TLS block for the metrics listener. |
| `metrics.detail` | `:tenant` | Which identity labels the per-hook series carry: `:tenant` (`tenant_id`), `:source` (`tenant_id` and `source_id`) or `:none`. See [Metric cardinality](#metric-cardinality). |
| `metrics.max_series_per_metric` | `5000` | The most label sets one metric keeps; later tenants/sources are folded into an `"other"` series (one slot is reserved for it). A positive integer. |
| `metrics.extra` | `[]` | Modules exporting `metrics/1` (`instance -> [Telemetry.Metrics.t()]`) whose definitions join this node's scrape, under the same cardinality policy. How a library outside core (`ankusa_gateway`) adds its series; `Ankusa.Metrics.scope/2` keeps a definition to this instance's events. Elixir config only. |
| `routes.admin.tls` | `nil` | A TLS block for the route-management API. The gateway's own is `gateway.tls`, in `Ankusa.Gateway.Config` (see [The gateway](#the-gateway-config_version-2)). |
| `routes.admin.auth` | `%{mode: :none}` | The same block for the route-management API. The gateway's own is `gateway.auth`, in `Ankusa.Gateway.Config`. |
| `routes.enabled` | `false` | Enforce route management. Off captures every `POST`, as before; on is **deny by default** — see [Route management](#route-management). |
| `routes.max_routes` | `1_000_000` | Hard cap on definitions. Creating one past it is a `409`; nothing is ever evicted. The table is indexed (see [Route management](#route-management)), so a miss, a create and a list page cost the same at a million routes as at a thousand. |
| `routes.memory_budget_bytes` | `8_589_934_592` | What this node may spend on route definitions. At boot `max_routes` is multiplied by the per-route estimate (5 KiB: the snapshot rows plus the store's copy of the definition, measured by `bench/routes_bench.exs`; a million routes are about 5 GB of RAM) and a cap that does not fit is a config error naming both keys; a table that a Redis store loads that does not fit refuses the boot (or, on a reload, keeps the table the node is serving). Lower `max_routes` or raise the budget, never one without the other. |
| `routes.store` | `{Ankusa.Routes.Store.ETS, []}` | `{module, opts}` implementing `Ankusa.Routes.Store`. `Ankusa.Routes.Store.Redis` (package `ankusa_redis`) shares definitions across nodes. |
| `routes.cache.*` | `max_size: 50_000`, `ttl_ms: 30_000`, `negative_ttl_ms: 5_000`, `gc_interval_ms: 60_000` | The per-request decision cache. Entries are keyed by the published snapshot's `epoch`, so publishing a snapshot retires every earlier decision at once. Only short requests are cached — at most 16 path segments and 256 bytes of path — because the key is the sender's own path; a longer one is still decided correctly, but by a match against the table's index on every request, and its `[:ankusa, :routes, :match]` event carries `cacheable: false` so that cost is visible. `max_size` is approximate between the adapter's 1s memory checks, and an eviction only costs a re-match: it can never change a decision. `ttl_ms` must stay under `gc_interval_ms`. |
| `routes.trusted_proxies` | `[]` | CIDRs whose peers may set `X-Forwarded-For`. Empty means the header is never read. |
| `routes.ip_rules` | `%{default: :allow, rules: []}` | Ordered global rules, first match wins, plus the `default` when none match. |
| `routes.admin.port` | `4003` | The management API's own Bandit port. Authenticated by `routes.admin.auth`, like `admin.port`. |
| `routes.admin.ip` | `"127.0.0.1"` | The address the management API binds: a strict IPv4/IPv6 literal (or an `:inet` tuple). |
| `routes.log_sample` | `100` | 1 in N rejections is logged at `:debug`; `0` disables it. |
| `routes.ip_denied_status` | `403` | Status for an IP denial, or `404` for uniformity with a missing route. With `403` a sender can tell a route that has its own `ip_rules` (which denied it) from a path that does not exist (`404`); `404` removes that distinction. |
| `routes.seed` | `[]` | Route definitions loaded at boot (see below). With the ETS store they are loaded on **every** boot. |
| `rate_limits.default`, `rate_limits.tenants` | `nil`, `%{}` | Per-tenant ingest limits, `%{rate: hooks_per_second, burst: hooks}`; fractions are allowed (`0.5` is one every two seconds) and both keys are required. Optional: `bytes_per_second` (a number > 0) and `burst_bytes` (an integer ≥ 1, needs `bytes_per_second`; default one second's worth), `max_body_bytes` (an integer from 1 to the instance's `max_body_bytes`; `413` past it), `max_queue` and `max_queue_bytes` (integers ≥ 1: what the tenant may hold in this node's batchers at once; past either is `429 tenant_overload`), `quota` (`%{period: :day \| :month \| :manual, hooks: n, bytes: n, on_exceed: :reject \| :quarantine}`: a period quota, past it `429 quota_exceeded`, or under `on_exceed: :quarantine` (not with `wal: :none`) held in the tenant's `hold` share and answered `202`; see [Rate limits](#rate-limits)), `hold` (`%{max_hooks: n, max_bytes: n, days: 1..365, rate: number, burst: n}`, each optional: the tenant's share of the quarantine pen's policy class, a key left out being the node's `quarantine.hold_max_hooks`, `hold_max_bytes`, `retention_days`, `hold_rate` or `hold_burst`; `Ankusa.Edge.RateLimiter.hold_share/2` merges the two). Precedence is a runtime override, then the tenant's own entry, then `default`, and the first one found applies whole; no limit means unlimited. A `default` is required when the route resolver is `RouteResolver.TenantPath`. See [Rate limits](#rate-limits). |
| `rate_limits.per_ip`, `rate_limits.node` | `nil`, `nil` | `%{rate: hooks_per_second, burst: hooks}` charged before the body is read: per client address (`routes.trusted_proxies` decides whose `X-Forwarded-For` counts; an IPv6 address is its `/64`) and for the whole node. Over it: `429 ip_rate_limited` / `429 node_rate_limited`. `nil` is off. |
| `rate_limits.sources` | `%{default: %{bytes_per_second: 100_000_000}}` | Body bytes per second for each source, charged before the body is read with its declared `Content-Length` (a body with none is charged when read): `429 source_rate_limited`. `%{default: %{bytes_per_second: n, burst_bytes: n}}` (`burst_bytes` defaults to one second's worth); `%{default: nil}` switches it off. CPU protection, not a quota. |
| `rate_limits.scope` | `:node` | `:node` or `:fleet`. Where the tenant quota (`default`, `tenants`: hooks and bytes per second, and a limit's period `quota`) is counted. `:fleet` shares one bucket per tenant, and one count of its period quota, across every edge node through `fleet.store`; `per_ip`, `node` and `sources` stay per node. Needs `fleet.store`. See [Fleet scope](#fleet-scope). |
| `rate_limits.overrides` | `:node` | `:node` or `:fleet`. Where the runtime overrides and suspensions (admin API) live: `:node` in this node's store, `:fleet` in `fleet.store`, mirrored on every edge node about a second after a write. Needs a `fleet.store` that implements the policy callbacks of `Ankusa.RateLimiter.Store` (`rate_limits.overrides: :fleet needs a fleet.store that implements the policy callbacks of Ankusa.RateLimiter.Store` otherwise). Not reloadable. YAML: `rate_limits.overrides: node | fleet`; the Redis store (`ankusa_redis`) implements the callbacks. See [Fleet scope](#fleet-scope). |
| `dedupe.scope` | `:node` | `:node` or `:fleet`. `:fleet` claims a source's provider event key in `fleet.store` before the commit, so a retry on another node is `201 duplicate` (the first hook's id) or `409 dedupe_pending`, never a second hook. Needs `fleet.store`. See [Fleet scope](#fleet-scope). |
| `dedupe.max_entries` | `100_000_000` | The most live dedupe keys the node's index holds (about 200 B of disk each). A hook whose key would be a new one past it is refused with `503 dedupe_quota` and `Retry-After: 60` (`outcome="dedupe_quota"` on `ankusa_ingest_requests_total`); it is never stored without its key. Keys expire on their own after the source's ttl (72 h by default), swept by `Ankusa.Queue.DedupeSweeper`; `ankusa_dedupe_keys` is the live count. An integer ≥ 1. Per node. |
| `dedupe.max_entries_per_tenant` | `30_000_000` | The same bound for one tenant, so one tenant cannot fill the node's share: a tenant at 100 hooks/s with the 72 h ttl holds about 26 M keys. An integer ≥ 1. |
| `dedupe.max_json_bytes` | `1_048_576` | The biggest body a `json` dedupe source decodes on the request process. A body past it is stored with no dedupe key, as if the stamp were missing (a provider retry of it is a second hook), and is never decoded: decoding megabytes of JSON would hold a request process and its heap for the whole decode. An integer ≥ 1. A `header` source is not affected. |
| `fleet.store` | `nil` | `{module, opts}` implementing `Ankusa.RateLimiter.Store` and `Ankusa.Dedupe.Store`: `{Ankusa.RateLimiter.Store.Redis, url: "redis://…", namespace: "ankusa:fleet", pool_size: 4}` from `ankusa_redis`. Required by either `:fleet` scope; `nil` or `{module, keyword}`. |
| `fleet.timeout_ms` | `20` | The hard budget of one fleet-store call, an integer from 1 to 1000. A call that fails or runs out of it is answered from this node alone. |
| `fleet.pending_ttl_ms` | `30000` | How long a claimed dedupe key is "in flight" before another node may claim it; a positive integer, longer than the slowest commit. |
| `fleet.breaker_window_ms`, `fleet.breaker_min_calls`, `fleet.breaker_failure_rate`, `fleet.breaker_open_ms` | `1000`, `20`, `0.5`, `5000` | The fleet breaker: once `breaker_min_calls` calls in a `breaker_window_ms` window were made and `breaker_failure_rate` (a number above 0, at most 1) of them failed or timed out, every hook is answered from this node for `breaker_open_ms`, then one probe decides. Positive integers except the rate. |
| `quarantine.burst`, `quarantine.rate`, `quarantine.max_bytes` | `100`, `20`, `1_073_741_824` | The quarantine pen: one token bucket per source (`burst` hooks back to back, refilled `rate` per second; over it, `429 quarantine_rate_limited`) and a cap on the pen's total bytes (a hook that would cross it is `503 quarantine_full`; the pen never evicts). The bucket and the byte count are ETS compare-and-swap/counter updates in the request process; the writes are group-committed by the pen. See [`delivery.md#quarantine`](delivery.md#quarantine). |
| `audit.retention_days` | `365` | Days the audit trail keeps a row. An hourly sweep deletes older rows, oldest first, in bounded batches (`[:ankusa, :audit, :pruned]`). A positive integer. Every committed row emits `[:ankusa, :audit]`. While `lifecycle.sinks` is set, a row (and its lifecycle entity) at or above `m:lifecycle_cursor` is never deleted, however old: a lifecycle sink that is down longer than the retention keeps the events it has not seen, and the held rows are reported as `ankusa_audit_retention_blocked_by_cursor`. See [Architecture](architecture.md#guarantees-by-component). |
| `audit.max_rows`, `audit.max_bytes` | `10_000_000`, `5_368_709_120` | Ceilings on the audit trail, from counters kept in every batch. Before a change is accepted the trail is pruned to them, oldest first and never past `m:lifecycle_cursor`; a trail still over a ceiling refuses *new* control-plane changes with `503 audit_backlog` and `Retry-After: 60`. An unpublished row is never dropped. Positive integers. |
| `audit.outbox_max_backlog` | `100_000` | With `lifecycle.sinks` set, the most audit `seq`s (`m:audit_seq` minus the lifecycle cursor) no sink has confirmed before new changes are refused with `503 audit_backlog`. `ankusa_audit_outbox_backlog` is the gauge. A positive integer. |
| `queue.dlq.max_rows_per_tenant`, `queue.dlq.max_bytes_per_tenant` | `3_000_000`, `16_106_127_360` | One tenant's share of the dead-letter queue (ADR 0009 §1), compared with the tenant's own `dead` and `dead_bytes` counters; 30 % of the node's ceilings by default. A tenant over its share loses its oldest dead rows whose hooks are archived (`ankusa_dlq_evicted_total{reason="max_rows_per_tenant"\|"max_bytes_per_tenant"}`); a tenant still over it after a pass is refused `503 dlq_tenant_full` with `Retry-After: 60` (`ankusa_dlq_tenants_full`, `outcome="dlq_tenant_full"`), and no other tenant is. Hooks with no tenant are the tenant `default`'s, which has a share like any other: a node whose hooks all belong to one tenant sets both keys to `max_rows` and `max_bytes` to keep what 0.8 did. Each must be at most the node's ceiling of its kind, or the config does not load (`queue.dlq.max_rows_per_tenant must be at most queue.dlq.max_rows, got …`), so a node that lowers `max_rows` or `max_bytes` below the default share lowers the share too. Positive integers. |
| `queue.dlq.overflow_sink` | `nil` | One sink, `{module, opts}` (any `Ankusa.Sink`), that the DLQ reaper publishes every row it evicts on its own account to as a dead letter (ADR 0009 §3; [`delivery.md`](delivery.md#the-overflow-sink)): retention, a tenant's share, a node ceiling, archived or not; never an operator's `DELETE /v1/dlq`. A row the sink confirmed may go even when its hook is not archived, so a node without the `:storage` role can drain; a row it did not confirm falls back to the archived test. At most 8 attempts at a time, each under `dispatch.attempt_timeout_ms`; a round with no confirm ends the pass's publishing and the next pass waits 10 s, unless every failure in it was a refusal for good the reaper remembers (an hour, at most 10 000 rows), which it walks past. No source, so no template, filter or ordering; an `Ankusa.Sink.Http` is checked against `egress` at boot; `/v1/config` shows its module and redacts its opts. `ankusa_dlq_overflow_total{result}`, `ankusa_dlq_overflow_refused`. `nil` or a `{module, opts}` pair whose opts are a keyword list and whose module exports `deliver/3`; anything else fails boot. Not reloadable. |
| `queue.dlq.retention_days`, `queue.dlq.max_rows`, `queue.dlq.max_bytes` | `30`, `10_000_000`, `53_687_091_200` | The dead-letter queue's retention and ceilings (`Ankusa.Queue.DlqReaper`, every 10 s). A dead row is evicted when older than `retention_days`, and oldest first while the DLQ holds more than `max_rows` rows or `max_bytes` stored bytes, **only while its hook is archived and findable** (`Storage.fetch/2` answers). A DLQ still over a ceiling with nothing archived left to evict refuses new hooks with `503 dlq_full` and `Retry-After: 60` (`ankusa_dlq_full`); an acked hook is never deleted to make room. Every eviction is one audit row per tenant and batch (`dlq.evict`) and `ankusa_dlq_evicted_total{tenant, reason}`. Needs the `:storage` role to ever evict. Positive integers. |
| `quarantine.hold_total_bytes`, `quarantine.hold_max_hooks`, `quarantine.hold_max_bytes` | `1_073_741_824`, `10_000`, `67_108_864` | The pen's policy class, verified hooks held for a tenant ([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md) §5): `hold_total_bytes` is its ceiling on the node, of its own (`max_bytes` counts only hooks that failed verification, and neither class's bytes count against the other's), and `hold_max_hooks`/`hold_max_bytes` a tenant's default share of it (a hook bigger than the share's bytes on its own is held when the tenant holds nothing). Read at boot. Positive integers; a bad one fails boot with `quarantine.<key> must be a positive integer, got …`. See [`delivery.md#quarantine`](delivery.md#quarantine). |
| `quarantine.hold_rate`, `quarantine.hold_burst` | `20`, `100` | A tenant's default write bucket into the pen's policy class ([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md) §5): `hold_burst` holds back to back, refilled `hold_rate` per second (GCRA, one row per tenant, dropped once it is full again). A tenant flooding past its quota writes to the pen at that rate and no faster, whatever its own `rate` limit is; a hold past it is refused with the hook's reason's answer and spends nothing. Read at boot. `hold_rate` is a positive number and `hold_burst` a positive integer; a bad one fails boot with `quarantine.hold_rate must be a positive number, got …` or `quarantine.hold_burst must be a positive integer, got …`. Of the pen's 1 000 waiting writes at most 500 are holds (fixed), so hooks that failed verification always have the other half. |
| `quarantine.retention_days` | `14` | Days a quarantined hook is held; an hourly sweep deletes older entries (audit row `quarantine.retention`, `ankusa_quarantine_pruned_total`) unless a running or paused `kind: quarantine` replay job can still reach them. A positive integer. |
| `storage.catalogue_retention_days` | `365` | Days the archive catalogue keeps a segment's row (`?S`) after the newest hook in it, and a 0.3 import's `?L` row after its hook. Past it `Storage.fetch/2` stops finding the hook. A segment holding a hook that still has a delivery row, or one a live archive replay job can read, stays. A positive integer. |
| `archive.retention_days` | `nil` | `nil` keeps segment objects. An integer deletes the segment object and its index through the blob store's `delete/3` together with the catalogue row once the newest hook is that old. At most `storage.catalogue_retention_days`. On a node with the `:storage` role whose archive is its own disk (`storage.blob_store: LocalFS`, the default) nothing else bounds the archive, so `nil` there logs a warning at boot and `GET /ready` carries `"archive": "failing"` (reason `"no_retention"`): a label, the node stays ready (`200`). An object store's lifecycle rule bounds it instead, and such a node has no `archive` key. |
| `tenants.max` | `1_000_000` | The most tenants the store knows (each gets an ordinal at its first committed hook, none is ever reused). A hook of a tenant one past it is refused with `503 tenant_limit` and `Retry-After: 300`, tagged `outcome: :tenant_limit` on the ingest metrics; a known tenant is never refused. Not a secret, so `/v1/config` shows it. An integer from 1 to 4294967294; the store holds about 80 B per tenant plus seven counters of 40 B. |
| `queue.rocksdb.block_cache_bytes` | `67_108_864` (64 MiB) | The LRU block cache shared by every column family. The index and filter blocks of `index` and `deliveries` live in it (`cache_index_and_filter_blocks`), so a store with tens of millions of dedupe keys wants a cache that holds them: at the default 10 bits a dedupe key (a `?u` and a `?e` key) costs about 2.5 bytes of filter, plus its share of the index blocks. An integer ≥ 1. |
| `queue.rocksdb.bloom_bits_per_key` | `10` | Bloom filter on whole keys in the `index` family (dedupe keys, due/inflight/dead rows) and the `deliveries` family: a first-seen dedupe key costs one filter probe per file instead of an index and data block read. 10 bits is about a 1 % false-positive rate. `0` turns the filters off and restores the plain block-cache table options. A filter exists only in files written after it was turned on, so an upgraded store gains it as compaction rewrites its files; the store format does not change, so no migration runs. `0` or an integer from 1 to 32. |
| `queue.rocksdb.max_open_files` | `65_536` | Table-file handles RocksDB keeps open; `-1` keeps every file open. The process's file-descriptor limit still applies. `-1` or an integer ≥ 1. |
| `queue.rocksdb.compaction_style` | `:level` | `:level` or `:universal`, for every column family. |
| `queue.rocksdb.rate_limiter_bytes_per_sec` | `0` | Caps the bytes per second flushes and compactions write, so background I/O leaves room for the synced commits; `0` is unlimited. An integer ≥ 0. |
| `queue.rocksdb.max_background_jobs` | `4` | The flush and compaction thread budget. An integer ≥ 1. |
| `queue.rocksdb.write_buffer_bytes` | `%{hooks: 64 MiB, deliveries: 16 MiB, index: 16 MiB, counters: 1 MiB, default/archive/quarantine/audit/tenants: 4 MiB}` | The memtable of each column family, a map merged over the defaults (an unknown family fails the boot). Each at least 65536. `counters` stays small on purpose: a read applies every merge operand its memtable still holds. The whole database's memtable total (`db_write_buffer_size`, 256 MiB) and WAL ceiling (`max_total_wal_size`, 512 MiB) are fixed. Not secrets: `/v1/config` shows the whole `queue.rocksdb` section. |

Boot checks ranges, not only types, and fails with `"<dotted.key> must be
<constraint>, got <value>"`: every port is `0..65535`; `max_body_bytes`,
`direct_publish_timeout_ms`, the `batcher` and `dispatch` sizes and counts,
`storage.roll_bytes`, `claim_check.sweep_interval_ms`,
`claim_check.redeem_grace_ms`, `claim_check.sweep_max_objects`,
`claim_check.store_cooldown_ms`, `claim_check.read_deadline_ms`,
`claim_check.read_timeout_ms`, `claim_check.read_max_inflight`,
`claim_check.read_cache_max_entry_bytes`, `backup.interval_ms`,
`backup.keep`, `backup.timeout_ms`, `backup.final_timeout_ms`,
`admin.gauge_interval_ms`, `metrics.max_series_per_metric`,
`routes.max_routes`, `routes.memory_budget_bytes` and every
numeric `listener.*` key (`max_connections`, `num_acceptors`, the three
timeouts, `max_requests_per_connection`, `max_header_count`,
`max_header_length`) and `listener.drain_timeout_ms` must be positive (`listener.drain_delay_ms`, non-negative); `listener.http2` and `metrics.enabled`
are booleans, `metrics.ip` an IP address, and a `tls` block names existing
`certfile`/`keyfile`, a `verify` of `verify_none`/`verify_peer` (the latter
with a `cacertfile`), non-empty `versions` from `tlsv1.2`/`tlsv1.3` and known
`ciphers`;
`batcher.max_delay_ms`, `batcher.group_commit_delay_ms`, `storage.roll_ms`, `storage.interval_ms`,
`claim_check.read_retries`, `claim_check.read_queue_max` and
`claim_check.read_cache_bytes` may be
`0` (no linger, roll at once, a compactor that runs only when asked, no read
retry, no waiting for a slot, no claim cache);
`claim_check.ref_ttl_ms` is `nil` or ≥ 1, `claim_check.accept_unsigned_refs` is
`nil`, `true` or `false`, every `claim_check.ref_signing_keys` entry is at
least 16 bytes;
`claim_check.retention_days` and `claim_check.bucket_expiry_days` are `nil` or ≥ 1; `audit.retention_days` is ≥ 1; `tenants.max` is an integer from 1 to 4294967294; every `queue.rocksdb` key is in the range its row names (`write_buffer_bytes` per family, ≥ 65536, an unknown family refused); `storage.key_prefix` is `""` or
`name/` parts; `dispatch.sink_concurrency` is `nil` or ≥ 1,
every `dispatch.tenants.default` key and every key of a `dispatch.tenants` entry is
an integer ≥ 1 (a tenant entry holds only `max_inflight`, `max_inflight_bytes`,
`concurrency`, under a non-empty tenant id),
`dispatch.breaker_failures` ≥ 0, `breaker_open_ms` positive and
`breaker_max_open_ms` ≥ `breaker_open_ms`. An embedded source whose verifier secret is missing or
undecodable fails boot too (`source <id>: verifier secret is missing or
undecodable`), instead of rejecting every hook later. The gateway's own keys
are checked the same way by `Ankusa.Gateway.Config.new/2`, with messages that
name the dotted key: `gateway.port must be ...`.

#### Listeners: limits, TLS and mTLS

Bandit's own defaults suit a browser-facing app, not a webhook edge, so every
HTTP listener (ingest, admin, route management, metrics, and the gateway's own
4001, started by `Ankusa.Gateway.Supervisor`) is started with the `listener`
limits instead:

- **Idle and slow clients.** A connection that sends nothing for
  `listener.read_timeout_ms` (10 s) is closed: this bounds a request head
  dribbled in a byte at a time (slowloris) and an idle keep-alive. One read of
  a request body must complete within `body_read_timeout_ms` (15 s), and the
  whole body within `request_deadline_ms` (30 s) however it is chunked; the
  ingest port answers `408` past either.
- **Connections.** `max_connections` (20 000) is spread over `num_acceptors`
  (default: two per scheduler); past it new connections are closed, not queued.
  A keep-alive connection is closed after `max_requests_per_connection` (1 000)
  requests, so a load balancer re-spreads long-lived clients.
- **Request heads.** More than `max_header_count` (64) headers, or a header
  line over `max_header_length` (16 384 bytes), is refused before any body is
  read.
- **HTTP/2** is off (`http2: false`): the listeners speak HTTP/1.1, which is
  what webhook providers send.

`listener.tls` is the ingest listener's TLS block; `admin.tls`,
`routes.admin.tls` and `metrics.tls` give each of the other listeners its own,
and the gateway has `gateway.tls`, with the same keys:

| Key | Default | Meaning |
| --- | --- | --- |
| `certfile`, `keyfile` | required | PEM server certificate and its private key. Relative paths resolve against the working directory; both must exist at boot (`check-config` checks them too) |
| `cacertfile` | none | PEM bundle of the CAs that sign *client* certificates; required by `verify: verify_peer` |
| `verify` | `verify_none` | `verify_peer` is mutual TLS: a client without a certificate that chains to `cacertfile` is refused at the handshake, and the accepted certificate is the request's `Plug.Conn.get_peer_data/1` `:ssl_cert`, which `auth.mode: mtls` maps to a principal |
| `versions` | `[tlsv1.2, tlsv1.3]` | protocol versions offered |
| `ciphers` | Erlang/OTP defaults | cipher suites by OpenSSL name (`ECDHE-RSA-AES256-GCM-SHA384`) or TLS 1.3 name (`TLS_AES_256_GCM_SHA384`); an unknown name fails boot |

A listener with a `tls` block is HTTPS only (plain HTTP to it gets no answer);
one without is plain HTTP. The private key's file path is shown by
`GET /v1/config` (a path is not a secret); the key itself is never read into
the config. The boot log's "no authentication" warning for the admin and
route-management listeners, and the gateway's, is skipped when that listener
authenticates its callers (its `auth.mode` is not `none`; for the gateway, its
`auth.authenticators` is not empty), or when it demands client certificates.

```yaml
listener:
  tls:
    certfile: /etc/ankusa/tls/server.pem
    keyfile: /etc/ankusa/tls/server-key.pem
    cacertfile: /etc/ankusa/tls/ca.pem   # providers present a client cert
    verify: verify_peer
admin:
  tls: {certfile: /etc/ankusa/tls/server.pem, keyfile: /etc/ankusa/tls/server-key.pem,
        cacertfile: /etc/ankusa/tls/ops-ca.pem, verify: verify_peer}
```

Certificates are read when the listener starts: replacing one takes a restart.

#### A separate metrics listener

`GET /metrics` is also served by the admin API, which mutates sources, replays
and the quarantine pen. `metrics.enabled: true` starts one more listener
(`metrics.port`, default 4004, on `metrics.ip`, default `127.0.0.1`) that
serves **only** `GET /metrics`, `GET /health` and `GET /ready` and answers
`404` to everything else, so a Prometheus job or a kubelet probe can be given a
route to it and none to the operator API. It works with `admin.enabled: false`
(it then also starts the metrics reporter and the gauge poller), and the admin
listener keeps serving `/metrics` either way. `metrics.tls` secures it like any
other listener.

#### Metric cardinality

A scrape must not grow with the number of tenants or sources, so the per-hook
series carry an identity label only as far as `metrics.detail` says, and each
metric keeps a bounded number of them.

| `metrics.detail` | Labels on the ingest, verify-failure, quarantine, rate-limit and delivery counters | Also |
| --- | --- | --- |
| `:tenant` (default) | `tenant_id` | the top-100 `ankusa_tenant_pending` and `ankusa_dispatch_tenant_inflight` gauges (label `tenant`) |
| `:source` | `tenant_id` and `source_id` | the `ankusa_ingest_duration_seconds` and `ankusa_delivery_latency_seconds` histograms carry both, too |
| `:none` | neither | no per-tenant gauges: the series set is the same for one tenant and for a million |

`metrics.max_series_per_metric` (default `5000`) caps the label sets one metric
keeps. A metric admits its first `max_series_per_metric - 1` label sets that
carry an identity; every later one is counted in a series whose identity
labels (`tenant_id`, `source_id`, `tenant`) are `"other"`, with its other
labels (`outcome`, `sink`, …) intact, so nothing is lost from a total and
`sum without (tenant_id, source_id) (…)` is unchanged. The `"other"` series
uses the last of the slots (one per combination of the metric's other labels);
a tenant that is really named `other` shares it. The two per-tenant gauges
drop a tenant past the ceiling instead, since `"other"` would show whichever
tenant reported last. A series that was admitted is kept until the node
restarts. A request for a source that does not exist never carries a label
(`ankusa_ingest_refused_total{reason="unknown_source"}`), whatever the setting.

Worst case, a scrape has up to `max_series_per_metric` series for each of the
twelve identity-carrying counters (`ankusa_ingest_requests_total`,
`ankusa_ingest_event_type_missing_total`,
`ankusa_verify_failures_total`, `ankusa_verifier_weak_hash_total`,
`ankusa_quarantine_rate_limited_total`, `ankusa_quarantine_full_total`,
`ankusa_rate_limit_rejected_total`, `ankusa_quota_exceeded_total`,
`ankusa_dispatch_deliveries_total`,
`ankusa_dispatch_dead_lettered_total`, `ankusa_dispatch_filtered_total`,
`ankusa_dispatch_filter_unevaluable_total`) and each of the two gauges, whatever the
number of tenants. The platform's budget is 10 000 series per node: with many
active tenants, lower `max_series_per_metric` to fit it, or set `detail:
none`, which makes the series set independent of the tenant count (the number
of tenants is `ankusa_tenants`). The ingest and delivery counters are the ones
that fill first; the failure counters (`verify_failures`, `weak_hash`,
`quarantine_*`) only grow with tenants that have failures.

#### The admin API

With `admin.enabled: true`, every node serves `GET /health` (the process
answers), `GET /ready` (every readiness check that applies to this node, each
listed as `ok`, `failing` or `draining`: the store takes a synced write,
checked at most once a second, and no write failed in the last 5 s; plus the
intake log, the sinks, the disk floor, the backlog and the backup where
configured — see [Running the container](deployment.md#running-the-container); `503` with
`Retry-After: 1` when one that gates is not `ok` — the ingest
port serves the same `/ready`), `GET /metrics`
(Prometheus text), `GET /v1/config` (the effective config; adapter option
values are hidden unless on an allowlist of non-secret keys such as `region`,
`bucket` or `topic`, and URL passwords and query values are hidden),
`GET /v1/wal` (this node's store stats: `next_seq`, and the `hooks`,
`deliveries` and `disk_bytes` estimates; `{}` when the store cannot be read,
`409 wal_disabled` under `wal.type: none`), `GET /v1/dlq` (newest first, a page
of at most 1 000 entries and a `next_cursor`; filters `tenant`, `source_id`,
`sink`, `error_class`, `since`; [Listing the DLQ](delivery.md#listing-the-dlq)),
the replay jobs API
— `POST /v1/replays`, `GET /v1/replays`, `GET|PATCH /v1/replays/{id}`; `kind`
is `dlq`, `archive`, `quarantine` or `lifecycle`; a `dlq` job also takes `sink`
and `error_class`, a `quarantine` job `class` (`verification`, the default, or
`policy`: the hooks held for tenants, released without verifying them again)
and, with `policy`, `reason`, and every body a `job_id` — and `GET|DELETE /v1/quarantine` (`:edge`
role: list the pen, or purge entries by `source_id`, `id`, `since`/`until`,
`limit`; `class=policy` lists and purges the hooks held for tenants instead,
and takes `reason`, `quota_exceeded` or `suspended`, too; [Quarantine](delivery.md#quarantine))
on `admin.port`, independent of the node's roles. Replay jobs are per
node, so a fleet replay is one `POST /v1/replays` per dispatch node with one
`job_id`: `docker-entrypoint replay --nodes … --filter …` does that and follows
the jobs ([Replaying across a fleet](delivery.md#replaying-across-a-fleet)); a
`quarantine` job also needs the `:edge` role, since it releases this node's
pen into this node's queue, and a `lifecycle` job (`since`, `until`, `tenant`)
needs a [lifecycle sink](asyncapi.md#lifecycle-events) on this node: it
re-emits the node's own lifecycle events. Source management is
node-agnostic: `GET|POST /v1/tenants/{tenant}/sources` and
`GET|PUT|DELETE /v1/tenants/{tenant}/sources/{name}`, on a writable source
store (`409 source_store_read_only` otherwise; a write the store could not
persist, such as during a Redis outage, is `503 store_unavailable` with
`Retry-After: 1`). `DELETE` of a source that still has undelivered rows in
this node's queue (pending or in flight) is `409 source_has_deliveries`
(`{"pending": n, "inflight": m}`) and deletes nothing;
`?deliveries=dead_letter` dead-letters its pending rows as
`{:source_gone, source_id}` first (needs the `:dispatch` role,
`409 role_not_enabled` otherwise), then deletes; rows in flight settle on
their own. The check is this node's queue only, like the DLQ. The `:edge`
role also gets
`GET|PUT /v1/rate-limits` (a paged list, and up to 1 000 tenants' overrides in
one write) and `GET|PUT|DELETE /v1/tenants/{tenant}/rate-limit`,
which read and adjust this node's per-tenant ingest limits, and
`POST /v1/tenants/{tenant}/quota/reset`, which clears a tenant's quota count
([Rate limits](#rate-limits)), `GET /v1/tenants/{tenant}/usage`, one read of
where a tenant stands on this node (its limit, its quota count, what it holds
in the batchers and the pen, its suspension; `rate_limits:read`, no audit row:
[Reading a tenant's usage](multi-tenancy.md#reading-a-tenants-usage)), and `PUT|DELETE /v1/tenants/{tenant}/suspension`,
which suspends a tenant (every hook it sends refused with `403 tenant_suspended`,
or held, whatever its usage) and lifts it
([Suspending a tenant](multi-tenancy.md#suspending-a-tenant)); a store that cannot be read or written answers
`503 store_unavailable`. Every route but `GET /health` and `GET /ready` needs a
credential and a scope: see [Control-plane
authentication](#control-plane-authentication). The HTTP contract is
[`priv/openapi/admin.v1.yaml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa/priv/openapi/admin.v1.yaml).

With `admin.enabled: true` it also serves `GET /asyncapi.json`, the AsyncAPI
document of the channels this node publishes to ([AsyncAPI and lifecycle
events](asyncapi.md)).

![Operators drive one HTTP control bus on 4002 (health, DLQ, replays, config reload, log level), route definitions on 4003 and a metrics-only listener on 4004; SIGHUP also reloads the config, and telemetry is tapped to Prometheus and to an OpenTelemetry collector.](diagrams/control-plane.png)

#### Control-plane authentication

The admin API and the route-management API each carry
an `auth` block (`admin.auth`, `routes.admin.auth`); the claim-check gateway has
its own (`gateway.auth`: a chain of authenticators, see
[The gateway](#the-gateway-config_version-2)). A
request is authenticated into a principal (an id, a list of scopes, the
tenants it may act on, and — for the gateway — its groups and the token's
claims), and each route needs a scope: `401` when there is no
accepted credential (with `www-authenticate: Bearer realm="ankusa"`, the same
body whatever was wrong), `403` `{"error":"forbidden","scope":"…"}` when the
principal lacks the scope. Scopes are checked before anything else, so a caller
without them learns nothing about the node's roles or data. `GET /health` and
`GET /ready` need nothing; the [metrics listener](#a-separate-metrics-listener)
is the unauthenticated way to scrape.

| `mode` | Credential | Use it for |
| --- | --- | --- |
| `none` (default) | none | loopback only: `Ankusa.Config.new/1` refuses it on any other `ip` unless `allow_insecure: true` says a mesh or proxy in front of the port authenticates every caller (a `verify_peer` listener is not enough: use `mtls`) |
| `token` | `Authorization: Bearer <token>`, matched against SHA-256 hashes | development, CI and scripts. Hash a random 32-byte value, not a password |
| `jwt` | `Authorization: Bearer <access token>` from your OIDC provider | people and services that sign in through SSO; revocation is the provider's |
| `mtls` | the client certificate of a `verify_peer` listener | service-to-service inside your own PKI |

Scopes (`Ankusa.Principal`): `metrics:read` (`/metrics`, `/v1/wal`),
`config:read` (`/v1/config`, `/asyncapi.json`), `sources:read` and
`sources:write`, `dlq:read`, `replays:read` and `replays:write`,
`quarantine:read` and `quarantine:write`, `rate_limits:read` and
`rate_limits:write`, `routes:read` and `routes:write`, `claims:read`,
`tenants:write` (`DELETE /v1/tenants/{tenant}` and `GET /v1/tenants/{tenant}/erase`,
a [tenant erase](multi-tenancy.md#erasing-a-tenant), and `PUT|DELETE /v1/tenants/{tenant}/suspension`,
[suspending a tenant](multi-tenancy.md#suspending-a-tenant); it also needs `tenant:*`), and
`dlq:write`, which starting a `dlq` replay also needs (`quarantine:write` for a
`quarantine` replay). `config:write` (with `tenant:*`) changes the node's
[log level](#logs) (`PUT /v1/log-level`) and [reloads its config](#reloading-the-config)
(`POST /v1/config/reload`).
`audit:read` reads `GET /v1/audit`: every change to a source, route, IP rule,
rate-limit override (one row for a bulk write), quota reset, tenant suspension, quarantine purge, replay job, log-level change or config reload, newest first, with
`since`, `until` (ms), `actor`, `action`, `tenant`, `limit` and `cursor`
filters. The trail spans tenants, so a reader without `tenant:*` sees only its
own tenants' rows (none of the rows that belong to no tenant), and naming
another tenant is a `403`. Tenants are scopes too: `tenant:<id>` for one, `tenant:*` for all.
A tenant's resources (its sources and rate limit, its claims) need that tenant.
The DLQ, replay jobs, the quarantine pen and the rate-limit listing hold every
tenant's rows, so they are filtered by tenant instead: a token limited to some
`tenant:<id>` scopes gets only those tenants' rows (the filter is forced on the
server), `?tenant=<id>` narrows a read to one tenant (the `tenant` key of a
`POST /v1/replays` body), and naming a tenant the token does not hold is `403`.
`tenant:*` is what reads, purges or replays across tenants. A quarantine purge
or a replay started by a limited token touches only its tenants' rows, and a
replay job is visible to (and steerable by) a limited token only when it is
scoped to tenants that token holds. Route definitions and IP rules belong to no
tenant and still need `tenant:*`.

```yaml
admin:
  ip: 0.0.0.0
  auth:
    mode: token
    tokens:
      - id: ci
        token: "${CI_ADMIN_TOKEN}"        # hashed at load; or sha256: <hex>
        scopes: [dlq:read, replays:write, dlq:write, "tenant:*"]
      - id: acme-support
        sha256: "<64 hex characters: printf %s \"$TOKEN\" | shasum -a 256>"
        scopes: [sources:read, sources:write, "tenant:acme"]
```

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:4002/v1/dlq
```

**JWT.** `jwt.issuer` and `jwt.audience` (a string, or a list: any one is
accepted) are required, with `jwt.jwks_url` (https; http only to a loopback
host) and/or `jwt.keys` (public JWKs or PEM keys). A token is accepted when it
is signed with an asymmetric algorithm (`RS*`, `PS*`, `ES*`, `EdDSA`; never
`none` or `HS*`) by one of those keys, its `iss` and `aud` match, `exp` is in
the future and `nbf`, when present, is not (`jwt.leeway_s`, default 30,
forgives clock skew), and `sub` is set. The scopes come from the
`jwt.scope_claim` claim (default `scope`: a space-delimited string or a list;
scopes this system does not define, such as `openid`, are ignored) and the
tenants from `jwt.tenants_claim` (default `ankusa_tenants`: `["acme"]`, or
`["*"]` for all) together with any `tenant:<id>` scope. The JWKS is fetched
after boot (a slow provider does not delay it) and every `jwt.refresh_ms`
(default 5 minutes); a token naming an unknown `kid` refetches it, at most once
per `jwt.min_refresh_ms` (default 10 s). A failed fetch is a warning and keeps
the keys already loaded; until the first fetch succeeds every token is refused.

**mTLS.** `mode: mtls` needs the listener's `tls` block with `verify:
verify_peer`. `mtls.subject_map` maps a certificate identity to scopes:
`"cn:<common name>"`, or one of its subject alternative names
(`"dns:…"`, `"email:…"`, `"uri:…"`, `"ip:…"`). The first identity of the
certificate (SANs, then the common name) found in the map is the principal. A
valid certificate nobody mapped is `401`.

Tokens and keys are validated at load, and the redacted `GET /v1/config` shows
each token's `id` and scopes but never its hash. The claim-check gateway's
readers are your SDK clients: send the credential in `Authorization` (the
TypeScript `createClaimCheckClient({ baseUrl, headers })` and the Elixir SDK's
`:headers` option take it as is), or whatever header the gateway's `jwt`
authenticator names.

#### Route management

**Off by default, and off means "capture everything".** With `routes.enabled:
true` the edge becomes deny-by-default: a `POST` is captured only if it passes
the IP rules **and** its method and normalized path match an enabled route.
Anything else is answered `404` (`403` for an IP denial, unless
`ip_denied_status: 404`) and never reaches the queue — no record, no dispatch,
no delivery.

![An operator writes a route on port 4003; it is version-checked into the ETS store or Redis, a Redis write publishes a version nudge so every node reloads its snapshot, and the guard decides each incoming POST against that snapshot through a decision cache, denying unmatched paths.](diagrams/route-management.png)

Path patterns, no regex:

| Pattern | Matches |
| --- | --- |
| `/hooks/stripe` | exactly that path |
| `/hooks/:tenant/github` | one segment in the middle, any value |
| `/hooks/shopify/*` | one **or more** remaining segments (`/hooks/shopify` itself does not match) |

Requests are normalized before matching, and hardening is part of the contract:
a percent-encoded slash (`%2F`) and a `.`/`..` segment are rejections, not
segment boundaries or paths to resolve.

**IP rules.** `routes.ip_rules` is an ordered list (`%{action: :allow | :deny,
cidr: "10.0.0.0/8"}`) with a `default` for the unmatched case; the first match
wins. A route may declare its own `ip_rules`, which *replace* the global list for
that route — that is how one provider is pinned to its published ranges while a
global ban list still applies everywhere else. A global `deny` always wins. A
CIDR is written as IPv4 or IPv6; one inside `::ffff:0:0/96` (`::ffff:10.0.0.0/104`)
is refused when it is written, because client addresses are matched as IPv4 and
such a range could never match — as a `deny` rule it would silently let its own
traffic through. Write `10.0.0.0/8` instead.

Client addresses come from the socket peer. `X-Forwarded-For` is read **only**
when the peer is inside `routes.trusted_proxies`; from anyone else the header is
ignored, whatever it says. Every `x-forwarded-for` header value is joined in
order and the chain is walked right to left, because proxies append: the
rightmost entries are the ones this node's own proxies wrote. An entry is an
address with an optional port (`1.2.3.4`, `1.2.3.4:5678`, `::1`, `[::1]`,
`[::1]:443`), normalized so IPv4-mapped IPv6 (`::ffff:1.2.3.4`) is matched as
IPv4. The first entry not in the trusted set is the client, and the walk stops
there — entries to its left are never read. An entry the walk cannot read
before it finds the client denies the request rather than being skipped: a
chain that is partly unreadable is not evidence of anything. If every entry is
trusted, the chain's leftmost entry is the client; no header, or an empty one,
means the peer.

**Definitions.** `ankusa`'s default store keeps them in this node's memory, which
is enough for a single node — pair it with `routes.seed`. The in-memory store is
seeded on **every** boot, so a route deleted through the API returns after a
restart unless it is also removed from the seed: with `store.type: ets` the seed
is what the node comes up with, not a one-time import. To share definitions
across edge nodes, use the `ankusa_redis` package:

```yaml
routes:
  enabled: true
  store: {type: redis, url: redis://cache:6379, namespace: ankusa:routes}
```

`store.url`, `store.namespace`, `store.tick_ms`, `store.timeout_ms`, and
`store.load_timeout_ms` are Redis-store keys: with `type: ets` any of them is a
config error, not a silently ignored key (a `url` with no `type` at all still
means Redis). `timeout_ms` (default 5000) bounds every Redis command; a load
reads the definitions a page at a time (`HSCAN`, 1000 per page) so it applies
to each page, and `load_timeout_ms` (default 300000) is the deadline of the
whole load. A million definitions boot and reload without a command near
either.

Every node with the same `namespace` enforces the same routes: writes bump a
version counter and publish it, each node reloads on the broadcast, and a
periodic tick (`tick_ms`, default 30s) is the safety net for a missed one. A
write that arrives in step with the node's version is applied to its snapshot as
one row change; only a write that raced a peer's reloads the whole table. A
node keeps serving its in-memory snapshot through a Redis outage; only writes
report `503 store_unavailable`. The Redis store seeds a namespace once, on its
first boot, so a route deleted there is not resurrected by a restart.

**Matching at scale.** Routes are indexed by the literal segments their pattern
starts with (`/hooks/stripe/:id` under `hooks/stripe`, up to eight segments), so
a request is matched against the few routes that share its leading literals,
not the whole table: a miss with the decision cache out of the picture is
microseconds at a million routes (`bench/routes_bench.exs`). A pattern that
*starts* with a parameter or a wildcard (`/:tenant/hook`) has no literal to
index under and joins one shared list that every request is matched against,
so keep those few; put the literal first (`/hooks/:tenant/...`). Creating a
route checks for a conflicting enabled route by pattern and method in one
lookup, and the route list pages straight from the cursor, so neither slows as
the table grows. The same index answers "which existing patterns overlap this
one, and which tenant owns each" (`Ankusa.Routes.Snapshot.overlaps/4`, for a
future cross-tenant overlap check) by walking one prefix chain, not the table.

**Management API**, on `routes.admin.port` (its own listener, never the ingest
port), authenticated by `routes.admin.auth` like the operator admin API (see
[Control-plane authentication](#control-plane-authentication)): `routes:read`
for `GET` and the dry run, `routes:write` for everything else. It has two
surfaces over the same definitions. `/admin/routes` and `/admin/ip-rules` span
tenants (and the IP rules belong to none), so they need `tenant:*` as well.
`/v1/tenants/:tenant/routes` needs `tenant:<tenant>` instead and shows and
changes only that tenant's routes. The HTTP contract is the `routes` tag of
[`priv/openapi/admin.v1.yaml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa/priv/openapi/admin.v1.yaml),
examples included — and
[`test/ankusa/routes/router_openapi_test.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa/test/ankusa/routes/router_openapi_test.exs)
executes those examples against the implementation, so the document and the code
cannot drift apart:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/admin/routes?enabled=&limit=&cursor=` | list, id-ordered, cursor-paginated |
| `POST` / `PUT` / `PATCH` / `DELETE` | `/admin/routes[/:id]` | create, replace, update, delete |
| `GET` | `/v1/tenants/:tenant/routes?enabled=&limit=&cursor=` | the same list, for one tenant's routes |
| `POST` / `PUT` / `PATCH` / `DELETE` | `/v1/tenants/:tenant/routes[/:id]` | the same writes, for one tenant's routes |
| `GET` / `PUT` | `/admin/ip-rules` | the global rules and default |
| `POST` | `/admin/routes/test` | dry run: `{method, path, ip}` → decision, reason, route id, and the rule that decided it |
| `GET` | `/health` | `{status, routes}` |

A route is `{id, tenant_id, source_id, path, methods: [POST], enabled,
ip_rules, metadata, revision, inserted_at, updated_at}`. Ids are lowercase slugs
(one namespace across tenants), `id`/`path`/`tenant_id`/`source_id` are immutable
under `PATCH` (moving a route changes what it captures and where it files it —
that is a `PUT`), and two enabled routes may not share a path and method.
`POST /admin/routes/test` answers "why was this rejected" without capturing
anything and **without reading or writing the decision cache**, so a dry run can
never change what live requests decide, and a route change can be checked before
it goes live.

**A route is owned by a tenant and may be bound to a source.** `tenant_id`
(default `default`, the shared tenant) and `source_id` (default none) are held
against what the catch URL's resolver says (see
[Multi-tenancy](multi-tenancy.md#routes-are-owned-by-a-tenant-and-bound-to-a-source)):
a route owned by one tenant admits nothing into another tenant's source, and a
route bound to a source admits nothing for another one. A disagreement is the
`404` an unknown source gets. In a `routes.seed` entry both are plain keys.

**The tenant surface.** `POST /v1/tenants/acme/routes` creates a route owned by
`acme` (a body that names another tenant is `400 invalid_route`, field
`tenant_id`). Another tenant's route is `404` there, never listed, never
changed; an id or an enabled path and method that another tenant holds is
`409 duplicate_route` without `conflicting_id`, so the answer does not say whose
it is. Its delete is checked against the owner in the store itself (a Lua
script, for the Redis store), so a route that was re-created under another
tenant a moment ago is never removed by it. Route paths are one fleet-wide
namespace — a tenant that may write routes can claim any path nobody holds and
shadow a less specific pattern — so give `routes:write` with `tenant:<t>` only to
a principal you would trust with that. The Redis store keeps `tenant_id` and
`source_id` out of a definition that has none (so a node from before them still
reads a table with no tenant routes); once a route owned by a tenant is stored,
an older node refuses the reload and keeps serving what it had until it is
upgraded.

`PUT /admin/ip-rules` requires both `default` and `rules`. Omitting either is a
`400 invalid_ip_rules` that names the field, because an omitted `default` used
to mean `allow`, and a guard's default is not a value to infer.

Writes are serialized against each other: each one is validated against the
snapshot it read, and a write that keeps losing to a concurrent writer answers
`503 store_unavailable` instead of overwriting a definition it never saw. That
response is safe to retry.

> **Rejections are not retried by Ankusa.** Some providers retry any `4xx`, some
> give up, and some disable an endpoint after enough failures — the provider's
> own policy decides, and `403`/`404` are the only signals it gets. Dry-run the
> change first.

Rejections are logged at `:debug`, sampled at `routes.log_sample` (1 in N, `0`
for silent), and emit `[:ankusa, :routes, :reject]`; captures emit
`[:ankusa, :routes, :match]` with `%{instance, route_id, cached, cacheable}`.

#### Rate limits

Ingest admission. By default each edge node enforces it **in its own memory**: a
fleet of N edges admits up to N × the limit, so size the numbers per node, not
for the fleet — or set `rate_limits.scope: fleet` for the tenant quota (see
[Fleet scope](#fleet-scope)). It has two layers, in the order a request meets
them.

**Before the body is read** — CPU protection for the node, not a quota. These
are charged after the source is looked up and before a byte of the body is
read, so a forged flood costs neither a read nor an HMAC:

```yaml
rate_limits:
  per_ip: {rate: 20, burst: 40}     # hooks/s per client address; off by default
  node: {rate: 5000, burst: 10000}  # hooks/s for the whole node; off by default
  sources:
    default: {bytes_per_second: 100000000}   # body bytes/s per source; the default
```

Each answers `429` with its own error and a `Retry-After`: `ip_rate_limited`,
`node_rate_limited`, `source_rate_limited`. Each is counted on
`ankusa_ingest_refused_total{reason}` and nothing else, so none of them mints
a metric series per sender. The client address is the peer's, or, when the peer
is in `routes.trusted_proxies`, the client in `X-Forwarded-For` (the same rule
as the route guard's `ip_rules`); an IPv6 address counts as its `/64`. Addresses
hash into a fixed 2^20 buckets, so a flood from invented addresses cannot grow
the table. The source ceiling is charged with the request's declared
`Content-Length` (a chunked body is charged once it has been read); a source's
ceiling is generous by default (100 MB/s) and `default: null` switches it off.
An address refused by `per_ip` has not touched the node's bucket.

**After verification** — the tenant's quota. A catch-URL scheme that lets the
sender choose its tenant (`routing: tenant_path`) has as many budgets as there
are tenant names, so it **requires** a `default`: without one the boot is
refused, because every tenant the config does not list would be unlimited.

```yaml
rate_limits:
  default: {rate: 50, burst: 100}
  tenants:
    acme:
      rate: 500                   # hooks per second
      burst: 1000                 # the most admitted back to back
      bytes_per_second: 5000000   # body bytes per second (optional)
      burst_bytes: 10000000       # default: one second's worth
      max_body_bytes: 1000000     # at most http.max_body_bytes; 413 past it
      max_queue: 2000             # hooks held in this node's batchers at once
      max_queue_bytes: 67108864   # body bytes held there at once
      quota: {period: month, hooks: 1000000}   # a period quota (below)
      hold: {max_hooks: 1000, days: 30}        # its share of the pen (below)
```

`rate` and `burst` are required; the rest are optional, and a tenant's entry
replaces the `default` whole (its keys do not merge). A hook is charged **after
verification and before the durable write**, so only hooks verification
accepted spend a tenant's budget: a flood of forged requests is free and can
never lock a tenant out. Over `rate` or `bytes_per_second` the sender gets
`429 rate_limited` with a `Retry-After` header and nothing is stored — no hook
record, no dispatch, no claim. A body bigger than `burst_bytes` is admitted
into a full bucket and empties it, rather than never. `max_body_bytes` is
checked against the declared `Content-Length` before the body is read and
enforced on the bytes received otherwise: `413 payload_too_large`, with that
tenant's limit.

`max_queue` and `max_queue_bytes` are the tenant's share of the group-commit
batchers (`wal: disk`; `wal: none` publishes inside the request and has no
queue): the hooks and body bytes it may have buffered or in flight on this node
across partitions. Past either, the sender gets `429 tenant_overload` with
`Retry-After: 1`, **never** the global `503 overload`, so one tenant filling its
share does not shed the tenants still within theirs. The share is counted when
the hook is handed to the batcher and given back when the call returns, so a
batcher that crashes leaks nothing. Leave them unset and a tenant is bounded by
the partition's `batcher.max_queue` alone, which it can fill for everybody.

A limit may also carry a **period quota** on top of its rate: hooks and/or
body bytes per UTC day, per UTC month, or until it is reset
([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md) §1, §2). It is set on
`rate_limits.default` and `rate_limits.tenants`, or on a tenant's override
through the admin API (below):

```yaml
rate_limits:
  default: {rate: 50, burst: 100, quota: {period: month, hooks: 100000}}
  tenants:
    acme:
      rate: 500
      burst: 1000
      quota: {period: day, hooks: 50000, bytes: 5000000000}
```

`period` is `day`, `month` or `manual` and is required, with at least one of
`hooks` and `bytes` (integers of at least 1). `on_exceed` says what happens
past the quota: `reject` (the default) or `quarantine` (below).
`warn_percent` (an integer from 1 to 99, default 80) is the share of a capped
dimension at which the tenant's usage reads `warning` and, with lifecycle
sinks, the hook that reaches it is announced as
`io.ankusa.tenant.quota_warning` ([`asyncapi.md`](asyncapi.md#lifecycle-events));
the first hook past the quota is announced as `quota_exceeded`. A bad value
fails the load,
`check-config` included (exit `78`), naming the key:
`rate_limits.default.quota.period: unknown value "week"; expected one of day,
month, manual`, `rate_limits.default.quota: unknown key "per"`,
`rate_limits.default.quota needs at least one of hooks and bytes`,
`rate_limits.tenants.acme.quota.hooks must be an integer of at least 1, got
0`, `rate_limits.default.quota.on_exceed: unknown value "hold"; expected one
of reject, quarantine`, `rate_limits.default.quota.warn_percent must be an
integer from 1 to 99, got 100`. An application that embeds the library writes the same thing with atoms,
`quota: %{period: :month, hooks: 100_000}`, and gets the same messages for
the rules the image leaves to core (`rate_limits.default.quota.period must be
one of day, month, manual, got :week`).

One hook is one charge of 1 hook and its body's
bytes, made after the rate buckets admitted it, for a hook that verified
cleanly and that a sink selects: a forged hook, one accepted flagged, one
quarantined for verification, one no sink selects (`201 filtered`) and one the
rate refused are not counted. The charge is given back when the commit did
not make the hook durable, and for a duplicate. Past the quota, under
`on_exceed: reject`, the sender gets `429 quota_exceeded` and nothing is
stored; its `Retry-After` is the seconds to the window's end (a day at most)
plus 0 to 899 seconds of the tenant's own, so the senders of every capped
tenant do not all come back in the second the window turns, and 3 600 for a
`:manual` quota. Each refusal is counted on
`ankusa_quota_exceeded_total{tenant_id, action="rejected"}`.

Under `on_exceed: quarantine` a hook past the quota is not lost: it is held
for the tenant in its `hold` share of the quarantine pen's policy class
(below, and [`delivery.md`](delivery.md#quarantine)) and answered
`202 {"status":"quarantined","reason":"quota_exceeded"}` once it is on disk,
until a release (`POST /v1/replays` with `"kind": "quarantine", "class":
"policy"`) delivers it, a purge deletes it, or it is older than the tenant's
`hold.days`. A held hook is not counted against the quota, and neither is its
release. A hook that cannot be held is `429 quota_exceeded` like a rejected
one: with the quota's `Retry-After` when the tenant's share or the node's
`quarantine.hold_total_bytes` has no room (`action="hold_full"`), and with the
tenant's write bucket's (`hold.rate`), or one second when 500 holds already
wait for the pen's disk write, when there is room but not now
(`action="hold_limited"`). Each hold is counted with `action="quarantined"`.
A hold needs a queue writer to be released through, so `on_exceed:
quarantine` does not boot on a `wal.type: none` node
(`rate_limits.default.quota.on_exceed: quarantine needs wal.type disk or
dual`), and is `400` there through the admin API.

The count is this
node's (`Ankusa.Edge.Quota`), checkpointed to its store every second and on
stop, so it survives a restart. Under `rate_limits.scope: fleet` it is the
fleet store's instead, one count for every edge node (see
[Fleet scope](#fleet-scope)).

`rate_limits` is reloadable, quotas included: a [config
reload](#reloading-the-config) that changes a quota's `hooks` or `bytes`
applies at once, with no restart, and keeps the counts already made, so a
tenant that was refused gets in as soon as its raised quota has room. A reload
that changes a quota's `period` starts a new count.

An override carries a quota in JSON, with the period and `on_exceed` as
strings:

```sh
curl -X PUT http://127.0.0.1:4002/v1/tenants/acme/rate-limit \
  -H "authorization: Bearer $ADMIN_TOKEN" \
  -d '{"rate": 500, "burst": 1000, "quota": {"period": "month", "hooks": 100000, "on_exceed": "quarantine"}}'
# {"tenant":"acme","rate":500,"burst":1000,"quota":{"period":"month","hooks":100000,"on_exceed":"quarantine"},"source":"override"}
```

The answer, and every later `GET`, shows the quota beside the rate with
`"source": "override"`. A bad quota is `400 invalid_rate_limit` with the same
message as at boot, without the key's prefix (`quota.period must be one of
day, month, manual, got "week"`), and on a `wal.type: none` node one with
`on_exceed: quarantine` is `400` with `quota.on_exceed: quarantine needs
wal.type disk or dual`. An override replaces the tenant's limit whole, so an
override without a quota leaves the tenant with none, whatever its configured
limit says. The quota is stored beside the override's rate keys, not in their
row: a node rolled back to a release without quotas still reads the override's
rate and enforces no quota, and upgrading again restores it (ADR 0007 §7). The
count is kept when an override changes the quota's numbers and starts again
when it changes its `period`.

A tenant's count is cleared with `POST /v1/tenants/{tenant}/quota/reset`
(`rate_limits:write` and `tenant:<tenant>`, `:edge` role). It resets the
count in the current window of the quota the tenant's effective limit
carries, whichever of the override, `rate_limits.tenants` and
`rate_limits.default` it comes from, so the tenant's next hook begins a new
count:

```sh
curl -X POST http://127.0.0.1:4002/v1/tenants/acme/quota/reset \
  -H "authorization: Bearer $ADMIN_TOKEN"
# {"tenant":"acme","reset":true,"previous":{"hooks":100000,"bytes":20480000}}
```

`previous` is the count it cleared. A `:manual` quota ends only this way; a
`:day` or `:month` quota reset mid-window is how a billing cycle that is not a
calendar month is run. The count's stored row is deleted in the synced batch
of one `quota.reset` audit row (`detail`: the `period`, and the `hooks` and
`bytes` cleared), so the reset survives a restart; a count of nothing is
reset to nothing and writes no row. A tenant whose limit carries no quota is
`409 {"error":"no_quota"}`, a bad tenant `400 invalid_tenant`, and a reset the
store cannot record `503 store_unavailable` (or `503 audit_backlog` while the
audit trail is over its ceiling), with the count kept. The reset is this
node's, like the count.

A limit may also carry a **`hold`**: the tenant's share of the quarantine
pen's policy class, the verified hooks held for it on this node
([ADR 0007](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0007-tenant-quotas-and-policy-quarantine.md) §1, §5;
[`delivery.md`](delivery.md#quarantine)). Every key is optional, and one left
out is the node's:

| Key | What | Default |
| --- | --- | --- |
| `hold.max_hooks` | the most hooks held for the tenant at once, an integer ≥ 1 | `quarantine.hold_max_hooks` (10 000) |
| `hold.max_bytes` | the most bytes held for it at once, an integer ≥ 1 | `quarantine.hold_max_bytes` (64 MiB) |
| `hold.days` | how long a held hook is kept, an integer from 1 to 365 | `quarantine.retention_days` (14) |
| `hold.rate` | holds it may write per second after its burst, a number > 0 | `quarantine.hold_rate` (20) |
| `hold.burst` | holds it may write back to back, an integer ≥ 1 | `quarantine.hold_burst` (100) |

```yaml
rate_limits:
  default: {rate: 50, burst: 100, hold: {max_hooks: 100, days: 7}}
  tenants:
    acme: {rate: 500, burst: 1000, hold: {max_hooks: 100000, days: 30}}
```

A bad value fails the load, `check-config` included (exit `78`), naming the
key: `rate_limits.default.hold: unknown key "max"`,
`rate_limits.default.hold.days: expected an integer, got "week"`,
`rate_limits.default.hold.days must be an integer from 1 to 365, got 0`,
`rate_limits.tenants.acme.hold.rate must be a positive number, got 0`. An
override takes it in JSON, `{"rate": 500, "burst": 1000, "hold": {"max_hooks":
100000, "days": 30}}`, and answers a bad one with `400 invalid_rate_limit` and
the same message without the key's prefix (`hold.days must be an integer from
1 to 365, got 0`). The answer and every later `GET` show it beside the rate.
It is stored with the quota in the override's second row, never in its rate
keys, so a node rolled back to a release without it still reads the override's
rate. A `hold` is allowed under `rate_limits.scope: fleet`: the pen, and so
the share, is always this node's. A quota's `on_exceed: quarantine` is what
holds a hook in it, with the tenant's share.

The checks cost one ETS compare-and-swap per bucket per request, and a denial
writes nothing; the `[:ankusa, :rate_limit, :rejected]` event and its
`ankusa_rate_limit_rejected_total` counter (tagged by tenant) are the signal for
the tenant's own denials, so rejections are not logged. A hook that clears the
hook bucket and is then denied on bytes has spent its hook token.

Tenant limits can also be adjusted at runtime, with no restart:
`GET|PUT /v1/rate-limits` and `GET|PUT|DELETE /v1/tenants/{tenant}/rate-limit` on
`admin.port` (`:edge` role only, `409 role_not_enabled` elsewhere). The body of
a `PUT` takes every key above, `quota` included, and the override replaces the
tenant's limit whole. An override lives on **the node that accepted it** and is
persisted in this node's store (its rate keys in one key per tenant, its quota
and hold in another), the same node-local model as
`source_store.type: persistent`'s API-managed sources — put durable limits in
the config, or share the overrides with `rate_limits.overrides: :fleet` (see
[Fleet scope](#fleet-scope)). `PUT` and `DELETE` reset that tenant's buckets,
so a raised limit is not held back by the old limit's accumulated debt; a `PUT`
of the limit the tenant already has changes nothing at all (no store write, no
audit row, no reset), so a control plane may reconcile on a timer. There is no
"unlimited" value: to exempt a tenant from a `default`, give it a high limit of
its own.

`GET /v1/rate-limits` is paged: at most `limit` tenants (1 000, also the
default) in tenant id order, the configured ones and the overrides together,
and `next_cursor`, the page's last tenant, to pass as `cursor` for the next page
(`null` on the last one). A caller that ignores `next_cursor` sees the first
1 000 tenants only. `PUT /v1/rate-limits` (`rate_limits:write` and `tenant:*`)
sets or deletes up to 1 000 tenants' overrides in one write:

```sh
curl -X PUT http://127.0.0.1:4002/v1/rate-limits \
  -H "authorization: Bearer $ADMIN_TOKEN" \
  -d '{"tenants": {"acme": {"rate": 500, "burst": 1000}, "initech": null}}'
# {"put":1,"deleted":1,"unchanged":0}
```

Each value is a whole limit, as the single `PUT` takes it, or `null` to delete
the tenant's override; the body is at most 1 MiB. Every limit is checked first,
and the first one that is not valid (in tenant id order) is
`400 {"error":"invalid_rate_limit","tenant":…,"message":…}` with nothing
applied; more than 1 000 tenants is `400` with `at most 1000 tenants per call`.
The tenants whose limit changes are written in one synced batch with one
`rate_limit.bulk` audit row naming them, and only their buckets are reset; a
limit equal to the one in force, or a `null` for a tenant without an override,
counts as `unchanged`, and a write that changes nothing writes nothing. A store
that cannot take the write is `503 store_unavailable` (`503 audit_backlog` while
the audit trail is over its ceiling), and nothing changed.

#### Fleet scope

`rate_limits.scope: fleet` and `dedupe.scope: fleet` move two node-local things
into a store every edge node shares (`fleet.store`, Redis from `ankusa_redis`):
the **tenant quota** (hooks and bytes per second, `rate_limits.default` and
`tenants`, and a limit's period `quota`) and the **provider event key** (a
source's `dedupe:`).

```yaml
rate_limits:
  scope: fleet
  default: {rate: 10, burst: 20}
dedupe:
  scope: fleet
fleet:
  store: {type: redis, url: "${REDIS_URL}", namespace: ankusa:fleet}
  timeout_ms: 20
```

With it, two nodes enforce one tenant's `10` hooks per second *combined*, and the
same event posted to each node is one hook. Nodes share a bucket and a dedupe
window only on the same `namespace`, and the limit each applies is the one in its
own config (and its own runtime override, unless `rate_limits.overrides: :fleet`
shares those too, below; a `PUT` or `DELETE` resets that tenant's fleet bucket).
`per_ip`, `node` and `sources` are CPU protection for one node and stay per
node: a flood is refused before the body is read and must not cost Redis a
round trip.

**One round trip.** A hook costs one store call: the tenant's charges, its
period quota's charge and the dedupe claim are one script (`EVALSHA`, with
`EVAL` when Redis lost the script). A tenant with no limit and a source with no
dedupe key cost none. A hook that is a duplicate, or whose key is in flight
elsewhere, spends none of the tenant's budget.

**A quota is counted once.** With `scope: fleet` a limit's `quota` is counted in
Redis, in the same script, after the buckets and before the dedupe claim: N
nodes admit the quota once between them, not N times. The count is a hash per
tenant and window, `<namespace>:qt:{<tenant>}:<window>` (`d<day>`, `m<month>`
or `manual`), holding the hooks and bytes counted and when the count began; a
day's count expires after 2 days, a month's after 32, a `manual` one when it is
reset. A hook whose commit then fails is given back, in one more call, best
effort. `GET /v1/tenants/{tenant}/usage` reads the fleet's count (`"scope":
"fleet"`) and `POST /v1/tenants/{tenant}/quota/reset` deletes it, on any node
(`503 store_unavailable` when Redis cannot answer). The quota's lifecycle
events are announced once for the fleet: the node whose hook crossed the
warning or the cap takes it in the script, announces it, then tells Redis; a
node that dies or fails in between leaves it to be announced by the next hook
past it, on any node, 30 s later. The pen that holds a hook past an `on_exceed:
quarantine` quota stays per node.

**Overrides and suspensions are shared** with `rate_limits.overrides: fleet`
(`:fleet` in Elixir; not reloadable, so a node keeps the value it booted with).
Every tenant's runtime override and suspension is then one record in
`fleet.store`, and a control plane makes one call to any node instead of one
to each:

```yaml
rate_limits:
  scope: fleet          # the quota, counted once (optional: the two keys are independent)
  overrides: fleet      # the overrides and suspensions, shared
  default: {rate: 10, burst: 20}
fleet:
  store: {type: redis, url: "${REDIS_URL}", namespace: ankusa:fleet}
```

- A write (`PUT`/`DELETE …/rate-limit`, `PUT /v1/rate-limits`,
  `PUT`/`DELETE …/suspension`) goes to the store first, within 1 s, then to
  the node's own tables and its audit row. A write the store does not take is
  `503 store_unavailable`: nothing changed on any node and no audit row is
  written. A suspension's `revision` is the store's version of its write, so
  revisions keep rising whichever node a write went through.
- Every edge node reads the changes every second, a page of 1 000 at a time
  until it has them all, so a write made on one node is in force on the others
  about a second later, a burst of bulk writes included. A node that a change
  reaches resets the tenant's buckets, as the node that took it did.
- A node keeps what it mirrors in its own store as a cache. At boot it serves
  that cache and loads the whole store before its listener opens, for at most
  10 s; a store that does not answer leaves the cache in force,
  `ankusa_fleet_limiter_degraded{kind="policy"}` at 1, and the load retried
  every second.
- A node that meets a store it has not followed (the key was just switched on,
  or the store lost its data and came back with another id) first offers it its
  own overrides and suspensions, which the store takes only for tenants it has
  none for. A deployment that turns the key on keeps its overrides, and a store
  that lost its data is filled again from the nodes' caches; an override
  deleted just before the loss can come back from a node that had not yet
  seen the delete. With the store it followed, a node's boot drops what the
  store no longer holds.
- A tenant's record (its limit and its suspension) is written whole, from the
  writing node's own copy, so the store takes the write only if that copy is
  current: the tenant's last change in the store must not be above the
  version the node has read (its mirror's, or its own last write to the
  tenant in the last minute, when that is higher). A write that another
  node's change to the same tenant got in ahead of, in the second or so
  before this node read it, is retried once: the node applies the record the
  store answered, as it applies a read of the changes, and makes the write
  again over it, so a limit written on one node and a suspension written on
  another in the same second are both kept. A write that is by then in force
  (the other node wrote the same limit) is answered as unchanged, with no
  audit row. Only a write whose tenants changed again between the two
  attempts is `409 policy_conflict`:

  ```json
  {"error": "policy_conflict", "tenants": ["acme"],
   "message": "another node changed these tenants since this node read them; read them again and repeat the write"}
  ```

  Nothing changed on any node and no audit row is written; `tenants` is
  sorted and the node logs a warning naming them on each refused attempt.
  Read the tenants again and repeat the write: it is safe to repeat. A bulk
  `PUT /v1/rate-limits` is all or nothing, its retry too: one stale tenant
  makes the whole batch again, and one that changes again refuses it. Two
  writes in a row through one node never conflict with each other.
- A node that has not loaded the store yet (at boot with the store down, or
  while it loads one that lost its data) writes nothing: `503
  store_unavailable`.
- A node writes only what it has read whole. A tenant's record is written
  from the node's own copy, so a part of the stored record that the node did
  not take would be dropped by the write. A node therefore marks a tenant
  when a record it reads has a part it cannot take: a limit it cannot parse
  (a key of a later release) or cannot hold (a quota with `on_exceed:
  quarantine` on `wal.type: none`), a suspension it cannot parse or that
  carries a key other than `mode`, `reason`, `since` and `revision`, a key
  other than `limit` and `suspension`, or a record that is not a JSON object.
  It still enforces the parts it can take, and logs a warning naming the
  tenant, but refuses every write for the tenant (a limit or a suspension put
  or deleted, alone or in a bulk write) before calling the store:

  ```json
  {"error": "policy_unreadable", "tenants": ["acme"],
   "message": "this node cannot hold these tenants' stored records (a later release wrote them, or they hold a quota this node's wal.type cannot); send the write to a node that can, or upgrade or reconfigure this node"}
  ```

  Nothing is written and no audit row; a bulk write naming one such tenant
  writes none. Unlike `policy_conflict`, repeating the call against the same
  node cannot succeed. The remedy depends on the cause, which the node does
  not tell apart: a part a later release wrote needs a node of that release
  (or this node upgraded); a quarantine quota needs a node whose `wal.type` is
  `disk` or `dual`. During a rolling upgrade to a release that adds a part to
  the record, the tenants that upgraded nodes write can be written only
  through upgraded nodes until every node is upgraded. A `wal.type: none`
  node refuses writes for every tenant whose stored limit has a quarantine
  quota, where before it took the quota out of the record on its next write.
  The mark is cleared once the node reads the tenant's record whole (another
  node rewrites it, or deletes it), and a restart finds the same marks. A
  tenant's erase is not refused: it removes the record whole.
- A tenant erase deletes the tenant's override and suspension through the
  store and then removes its record there; a node that has not read the
  delete by then keeps the tenant's copy until it runs the erase itself (an
  erase is per node, as before) or restarts.
- The key is not reloadable: a node keeps the value it booted with, and a
  config reload that changes it is `409 not_reloadable`.

In Redis the records are four keys beside the quota's, under the namespace and
one hash tag (so every script stays valid on a Redis Cluster):

| Key | What |
| --- | --- |
| `<namespace>:{policy}:h` | hash: tenant → its record, the JSON of `{"limit": …, "suspension": …}` |
| `<namespace>:{policy}:v` | the version counter: created at Redis's clock in milliseconds, then one step per changed tenant |
| `<namespace>:{policy}:log` | sorted set: tenant → the version of its last change, one member per tenant, read in pages by version |
| `<namespace>:{policy}:id` | the store's id, a random value written with the counter |

A write of up to 1 000 tenants is one script that takes a version per tenant
from the counter; a node reads the changes above the version it has with one
script a page. A Redis that lost its data creates the counter again at its
clock, so its versions start above the ones it handed out before (unless it
had handed out more versions than milliseconds had passed), and a new id, which
tells every node to offer its copy and load again. The load is an `HSCAN` with
`ZMSCORE`: Redis 6.2 or later.

**The claim is two-phase.** The key is claimed *pending* ahead of the commit and
promoted to *committed* (with the hook's id, for the source's `dedupe.ttl_ms`)
only after the synced commit, off the request path, in batches. Another node
that meets a *committed* key answers `201` with the first hook's `id` and
`"duplicate": true`; one that meets a *pending* key answers
`409 dedupe_pending` with `Retry-After`, because "duplicate" is a `2xx`, and a
`2xx` for a hook whose commit then failed is a lost webhook. A commit that
fails releases the claim; a node that dies holding one leaves it to expire
after `fleet.pending_ttl_ms`. Pending answers are counted as
`outcome="dedupe_pending"` on `ankusa_ingest_requests_total`.

**A store outage never refuses a hook.** Every fleet call has a hard budget,
`fleet.timeout_ms`, so a Redis that answers in 300 ms costs each hook at most that
budget, not 300 ms (which at 10 000 requests per second would pile up 3 000
requests per node). A call that fails or times out is answered from this node's
own limiter, its own quota count and its own dedupe index
(`ankusa_fleet_fallback_total{kind="rate_limit"|"quota"|"dedupe"}`); the usage
read then shows that node's count with `"degraded": true`. When
`breaker_failure_rate` of at least `breaker_min_calls` calls in a
`breaker_window_ms` window failed, a breaker opens and hooks go to the node with no
call at all for `breaker_open_ms`; then one probe call decides whether it closes
(`ankusa_fleet_breaker_transitions_total{state}`). While the node is answering
alone, `ankusa_fleet_limiter_degraded{kind="rate_limit"|"dedupe"}` is `1` and a
warning is logged at most once a minute. In that mode N nodes admit N × the
limit, and up to N × the quota, again, and a retry on another node can be a second hook, which the consumer
collapses on the `idempotency_key`. After 10 minutes of it the shipped
`AnkusaFleetLimiterDegraded` alert fires
([runbook](https://github.com/jamescarr/ankusa/blob/main/docs/runbooks/fleet-limiter.md)).

Settling the claims is bounded too: at most 50 000 outcomes wait for the next
batch; one more is dropped (`ankusa_fleet_settle_dropped_total{reason}`), which
costs a delay or a duplicate, never a hook. Tests:
[`edge_fleet_test.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa/test/ankusa/edge_fleet_test.exs)
(the claim protocol, the breaker, fallback), and, against a real Redis,
[`rate_limiter/store/redis_test.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_redis/test/ankusa/rate_limiter/store/redis_test.exs)
(`fleet limiter`, `fleet dedupe`, `degrades without redis`, `fleet quota`,
`fleet policy`),
[`bench/fleet_quota_drill.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_redis/bench/fleet_quota_drill.exs)
(two nodes, one quota, through the routers) and
[`bench/fleet_policy_drill.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_redis/bench/fleet_policy_drill.exs)
(two nodes, one set of overrides and suspensions, through the routers).

#### Egress

An HTTP sink forwards the webhook body to a URL that an operator, or a tenant
through the admin API, chose. Left alone that URL could be Ankusa's own admin
listener (`http://127.0.0.1:4003/...`), the cloud metadata service
(`http://169.254.169.254/...`, which hands out the node's credentials) or any
service on the private network. The `egress` section decides where
`Sink.Http` may connect (`Ankusa.HttpClient.Egress`; source sinks and
`lifecycle.sinks` alike):

```yaml
egress:
  allow_insecure_http: false      # true also allows http:// sink URLs
  deny_cidrs: [...]               # the default list above; setting it replaces it
  allow_cidrs: ["10.20.0.0/16"]   # an internal range sinks may reach despite deny_cidrs
  allow_hosts: [jobs.internal]    # names exempt from the address check
  deny_hosts: [metadata.google.internal]   # names refused before any lookup
```

- **At load**, a `type: http` sink whose URL is not `https://` (or is not an
  absolute http(s) URL) fails the config load, naming the key, unless
  `allow_insecure_http` is on. The same rule applies when the admin API writes a
  source (`400`), because the image's source decoder runs the same check.
- **On every attempt**, the name is resolved for both address families
  (the OTP resolver, `:inet.getaddrs`) and the delivery is refused when *any* address is in
  `deny_cidrs` and not in `allow_cidrs`, or when the name is in `deny_hosts`
  (`allow_hosts` exempts a name from the address check, `deny_hosts` wins). A name
  with one public and one private record is refused as a rebinding setup.
  IPv4-mapped IPv6 (`::ffff:127.0.0.1`) is matched as the IPv4 address. A literal
  address, in any spelling inet parses (`http://2130706433/`), is checked as the
  address it is.
- **A denial is a dead letter**, not a retry: `{:permanent, {:egress_denied,
  reason}}`, like a `401`. Fix the policy or the URL, then replay. A name that
  does not resolve is retried. The reason names the host and the address, never
  the URL, which may carry credentials.
- **Pinning.** Every delivery connects to the address that was checked: the URL
  is rewritten to it, with the name in the `host` header, and for `https` the
  name is also the TLS `hostname`, so the certificate is still checked against
  the name (SNI included). The connection pool is keyed by that address and name,
  so every connection a pool opens goes to the validated address and nothing
  resolves the name again; a name that moves is checked on its next attempt,
  before a pool is touched, and one that moves to another public address gets a
  pool of its own. Tests: `sink/http_test.exs` (`every connection of a pool goes
  to the pinned address`, `a name that turns private between two deliveries
  through one pool is denied on the second`), `http_client/egress_test.exs`.

TLS verification is on for every outbound `https` connection (object stores, SQS,
Pub/Sub, HTTP sinks): the peer's chain and hostname, TLS 1.2 or 1.3, against the
system trust store with `castore`'s bundle behind it. A sink's `cacertfile` names a
private CA instead; `allow_insecure_tls: true` on one sink is the only way to turn
verification off, and a `verify: :verify_none` in `:req_options` fails the config
load without it. `/v1/config` shows the policy and whether a sink skips
verification, and hides a sink's `cacertfile` path like any other adapter option.

The policy covers `Sink.Http`. The queue sinks (`rabbitmq`, `kafka`, `nats`,
`redis`, `sqs`, `google_pubsub`) connect to the broker endpoints in their own
config, and the object stores, SQS credentials and the cloud metadata clients to
their configured endpoints; none of those URLs comes from a tenant.

#### Outbound connection pools

Every outbound HTTP request that does not name a transport of its own
(`Sink.Http` deliveries, SQS, Pub/Sub, JWKS and secret-provider fetches) goes
through `Ankusa.HttpClient.Pools`, not Req's default of one 50-connection pool per
origin that is never closed. A pool is started on demand for each receiver
address and TLS profile, per instance, and is bounded by `egress.pools`:

| | |
| --- | --- |
| Cap | `egress.pools.pool_size` × `pool_count` connections per pool (32 × 1); `max_pools` live pools per instance (1,024) and `max_pools_per_tenant` per tenant (256), so a tenant with a thousand receivers only ever churns its own pools |
| Sweep | every 30 s a pool with no request in flight for `pool_max_idle_ms` (60 s) is closed; a connection idle for `conn_max_idle_ms` (30 s) is not reused; a deleted source's idle pools are closed at once |
| Metric | gauge `ankusa_http_pools`; counters `ankusa_http_pool_closed_total{reason}` (`idle`, `evicted`, `source`) and `ankusa_http_pool_refused_total{scope}` (`tenant`, `instance`) |
| Refusal | at a ceiling the least recently used idle pool is closed to make room; with every pool in scope serving a request, `{:error, {:unavailable, :pool_limit}}`, retried after the retry policy's backoff. A request that cannot check a connection out within `pool_timeout` fails that attempt as a transport error, also retried |

Connections negotiate HTTP/2 where the receiver offers it (ALPN, `protocols`). Size
`pool_size` for the concurrency that can reach one receiver: several sinks posting
to one endpoint share a pool, up to `dispatch.concurrency` attempts at once, and a
pool of 8 against a 100 ms receiver tops out at 80 requests a second. Boot warns
when `pool_size * pool_count` is below `dispatch.concurrency`, or when `max_pools *
pool_size * pool_count` is more than `ulimit -n`. A sink can set its own
`pool: [pool_size:, pool_count:, pool_timeout:, protocols:]`; a request with its own
`req_options: [finch: [name: …]]` (the object stores' `Ankusa.Gateway.BlobStore.Pool`) or
`plug:` keeps that transport. Tests: `http_client_test.exs` (`pool reaped`,
`http2`, the two ceilings, the refusal), `bench/pools_bench.exs` (10⁵ origins).

### Configuring a source

Sources are what `Ankusa.SourceStore.Static` (the default store) returns for a
given `source_id`; every field has a default, so `%{"demo" => []}` is valid
(everything default: `Verifier.None`, `:reject`,
`Sink.Log`, tenant `"default"`).

```elixir
config :ankusa,
  sources: %{
    "stripe" => [
      tenant_id: "acme",                                       # default: "default"
      verifier: {Ankusa.Verifier.Hmac, scheme: :stripe, secret: System.get_env("STRIPE_WHSEC")},
      on_verify_failure: :quarantine,                           # :reject | :quarantine | :accept_flag
      sinks: [{Ankusa.Sink.Http, url: "https://example.internal/stripe", secret: System.get_env("SINK_WHSEC")}]
    ]
  }
```

| Field | Default | Meaning |
| --- | --- | --- |
| `tenant_id` | `"default"` | The storage/retention scope. See [`multi-tenancy.md`](multi-tenancy.md). |
| `verifier` | `{Ankusa.Verifier.None, []}` | `{module, opts}` implementing `Ankusa.Verifier`. `Ankusa.Verifier.Hmac`'s `:secret` is a binary or a list of binaries, newest first — every key is tried, so a rotation is `secret: [new, old]`. `Ankusa.Verifier.Asymmetric` takes `:public_key` (one or a list) and `:scheme` (`:standard_webhooks_asym` or a `%Ankusa.Verifier.Asymmetric.Scheme{}`), `Ankusa.Verifier.Token` a `:secret` and a `:location`, `Ankusa.Verifier.ClientCert` `:fingerprints` and/or `:subjects`: see [Public-key, token and client-certificate verifiers](#public-key-token-and-client-certificate-verifiers). Every one of them that cannot work (no usable key, secret or pin) refuses the instance's boot, naming the source. |
| `on_verify_failure` | `:reject` | `:reject` (`401`, nothing stored) / `:quarantine` (`202`, durable pen; see [`delivery.md#quarantine`](delivery.md#quarantine)) / `:accept_flag` (commits, envelope flagged). |
| `trust_url_tenant` | `false` | Under a `route_resolver` other than `Ankusa.RouteResolver.Path`, a source with `tenant_id: "default"` and `Ankusa.Verifier.None` must set it to `true` (`Ankusa.Verifier.validate_shared!/1`); see [`multi-tenancy.md`](multi-tenancy.md#tenant-scoping-what-tenant_id-actually-does). |
| `sinks` | `[{Ankusa.Sink.Log, []}]` | `[{module, opts}]` implementing `Ankusa.Sink`: one delivery per sink the hook selects, each retried independently. A sink entry's `filter:` (a map, see [Sink filters](#sink-filters)) decides which hooks it gets; core reads it off the opts, so the sink never sees it, and `%Ankusa.Source{}.filters` holds the parsed `Ankusa.Filter` of each sink (`nil` for one without). |
| `dedupe` | `nil` | Collapse provider retries at ingest: `:github \| :standard_webhooks \| :svix \| :shopify \| :stripe \| :salesforce` (`:salesforce` is `json: "id"`, a convention rather than a Salesforce-documented delivery id; see [Sources](#sources)), or `%{header: "X-Event-Id"}` / `%{json: "data.id"}`, each with an optional `ttl_ms` (default `259_200_000`). A source with `nil` logs one `source <id> has no dedupe:` warning at boot and counts in `ankusa_sources_without_dedupe`. |
| `event_type` | `nil` | Where the provider's event name is read from (`Ankusa.EventType`): `:github \| :shopify \| :stripe \| :standard_webhooks \| :svix \| :slack`, or `%{header: "X-Event"}` / `%{json: "data.kind"}`, exactly one of `preset`, `header`, `json`. Stored on the hook as `Ankusa.Envelope.event_type`; see [Sources](#sources). |
| `forward_headers` | `:default` | `:default` (every header except the never-forwarded set; see [Sources](#sources)) or a list of header names. |
| `max_headers` | `64` | The most forwarded headers one sink message carries; a name past it is dropped (`ankusa_sink_headers_dropped_total{reason="count"}`). A positive integer. |
| `forward_headers_max_bytes` | `16_384` | The most bytes of forwarded header names and values one sink message carries; a header that would pass it is dropped whole (`reason="bytes"`). A positive integer. |
| `store_headers` | `nil` | `nil` (the instance's `store_headers`) or `%{drop: [..], hash: [..]}` overriding it per key; an absent `drop`/`hash` inherits the instance's list. |
| `retry` | `nil` | `nil` (the instance's `dispatch.retry` as it is) or a keyword list of `base_ms`, `max_ms`, `max_attempts`, `jitter`, `max_elapsed_ms` laid over it: how long this source's deliveries retry (`max_elapsed_ms`, default 24 h) and how they back off. |

A source can lay options over the instance's retry policy with `retry:`; it
cannot swap the policy module. `Sink.Http`/`Sink.RabbitMQ`/`Sink.Kafka`/
`Sink.NATS`/`Sink.Redis` retries are all driven by `config.dispatch.retry`, with
the source's `retry:` laid over it, by `Ankusa.Dispatch.Pipeline`. The options
are `base_ms`, `max_ms`, `max_attempts`, `jitter` and `max_elapsed_ms`, with the
ranges of `dispatch.retry`; an unknown key or a value out of range fails boot
(or is a `400 invalid_source` through the admin API). A claim-checking source
whose `max_elapsed_ms` would outlast `claim_check.bucket_expiry_days` is refused
(see that key).

### Every behaviour, at a glance

Full detail (options, guarantees, how to write your own) lives in
[`storage.md`](storage.md) and [`delivery.md`](delivery.md); this table is
the map.

| Behaviour | Job | Default | Also shipped |
| --- | --- | --- | --- |
| `Ankusa.RouteResolver` | Catch-URL scheme → `%Route{tenant_id, source_id}` | `RouteResolver.Path` (`/webhooks/:source_id`) | `RouteResolver.TenantPath` (`/webhooks/:tenant/:source`) |
| `Ankusa.Queue` | Durable ack and seq assignment over this node's store | `wal: :disk` (one synced commit per batch) | `wal: :dual` (the same commit plus a confirmed intake-log publish), `wal: :none` (no queue: ingest acks on the sinks' confirm, see [`delivery.md`](delivery.md#direct-mode)) |
| `Ankusa.Verifier` | Signature/timestamp checks | `Verifier.None` | `Verifier.Hmac` (configurable HMAC engine; named schemes Stripe, GitHub, Standard Webhooks, Shopify, Slack), `Verifier.Asymmetric` (Ed25519 or RSA over the same wire templates; named scheme `standard_webhooks_asym`), `Verifier.Token` (bearer, basic, header or query credential), `Verifier.ClientCert` (mTLS client certificate pin) |
| `Ankusa.SourceStore` | Source config, secrets, policy | `SourceStore.Static` | `SourceStore.Persistent` (API-managed sources in this node's store) |
| `Ankusa.Sink` | What happens to a delivered hook | `Sink.Log` | `Sink.Http` (Req forward), `Sink.SQS` (`SendMessageBatch`, in core), `Sink.RabbitMQ` (exchange publish, `ankusa_rabbitmq` package), `Sink.Kafka` (topic produce, `ankusa_kafka` package), `Sink.NATS` (JetStream subject publish, `ankusa_nats` package), `Sink.Redis` (pub/sub channel publish, `ankusa_redis` package) |
| `Ankusa.RetryPolicy` | Backoff / give-up | `RetryPolicy.Exponential` (jitter) | none |
| `Ankusa.BlobStore` | Segment PUT / range GET / delete | `BlobStore.LocalFS` | `Ankusa.Gateway.BlobStore.S3` (+R2/MinIO), `.GCS`, `.Azure`, `.OCI` (the optional `ankusa_gateway` package) |
| `Ankusa.ClaimCheck` | Pack claims into the object store, redeem by reference | none without the optional `ankusa_gateway` package (`{:unavailable, :no_engine}`); with it, `Ankusa.Gateway.ClaimCheck` over the instance's `BlobStore` | none |
| `Ankusa.Codec` | Segment record framing | `Codec.Raw` (len-prefixed, CRC32) | none |

Swapping a behaviour is a one-line config change, `route_resolver:
{Ankusa.RouteResolver.TenantPath, []}`, because every pluggable layer is a
behaviour with `{module, opts}` config, resolved at the call site, never
hardcoded. The queue is the exception: its mode is `wal: :disk | :dual | :none`,
not a module.

### Runtime environment overrides

Ankusa.Application (the default OTP application boot path) reads two env
vars on top of whatever `config.exs` sets:

- `PORT`: overrides `config.port`.
- `ANKUSA_ROLES`: comma-separated, overrides `config.roles` (e.g.
  `ANKUSA_ROLES=edge,dispatch`). Parsed with `Ankusa.Config.parse_roles!/1`:
  an unknown role name (anything other than `edge`, `dispatch`, `storage`)
  raises `ArgumentError` and fails boot rather than silently
  starting with the wrong roles. `edge` commits hooks, `dispatch` delivers
  them, `storage` archives them, and a hook is deleted once its last
  obligation clears: `edge,dispatch` reclaims delivered hooks without the
  archive, so dropping `storage` no longer strands them.

The autostarted default instance reads only `:autostart`, `:port`, `:data_dir`, `:roles` and `:sources` from the application env; every other `Ankusa.Config` key takes effect only when passed to `Ankusa.Config.new/1` or an `Ankusa.Instance` child spec.

`autostart` (application env, default `false`) gates whether
Ankusa.Application boots its built-in default instance at all. A library
must not bind a port just because it's a dependency. Set `config :ankusa,
autostart: true` in a deployment that wants the zero-config default instance
(core's own `packages/ankusa/config/config.exs` does this outside `:test`).

This is deliberately the *only* place env vars are read inside `ankusa` core.
Everything else is `%Ankusa.Config{}` passed explicitly. A deployment wrapper
(like [`examples/rabbitmq-consumer/ingest_app`](https://github.com/jamescarr/ankusa/tree/main/examples/rabbitmq-consumer/ingest_app))
is free to read as many env vars as it wants and build the config struct
itself; that's the intended extension point, not a gap.
