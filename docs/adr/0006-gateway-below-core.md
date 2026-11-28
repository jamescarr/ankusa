# ADR 0006: The gateway below core

- Status: accepted, 2026-11-28
- New wire format: none
- Builds on: 0005 (supersedes its "Packages and dependency direction", "Core after the carve" and "Runtime shape")

## Context

The goal: `ankusa_gateway` as an object storage gateway product of its own, one that packs writes, serves reads cheaply and keeps object storage use efficient, with no dependency on `ankusa`. Core takes it as an optional dependency for claim checks. Three facts stand in the way:

- **The dependency runs the other way.** Under ADR 0005, `ankusa_gateway` path-depends on `ankusa` (and `async_api_spex` through it), and `Ankusa.Gateway.Supervisor.init/1` refuses to start unless a core instance of the same name is up (`packages/ankusa_gateway/lib/ankusa/gateway/supervisor.ex:39-51`, `"Ankusa.Gateway: start Ankusa.Instance <instance> first"`). The gateway reads its listener limits, its claim engine settings and its metrics port from `Ankusa.config/1`, and uses core's principal, JWT verifier and keys server, mTLS and token helpers, redaction, request context, telemetry and HTTP helpers.
- **The engine that makes object storage cheap lives in core.** Packs (many payloads in one conditional `PUT`), multi-store placement and write failover with a breaker, the read cache, per-key read coalescing and the adaptive per-store read limit are `packages/ankusa/lib/ankusa/claim_check.ex` and `claim_check/{pack,ref,stores,cache,reader}.ex`. The S3, GCS, Azure and OCI adapters, with their signing, pools, retries, checksums, SSE and token caches, are `packages/ankusa/lib/ankusa/blob_store/`.
- **Nothing released constrains the move.** `ankusa_gateway`, `ankusa_gateway_postgres` and `ankusa_gateway_server` are `@version "0.0.0"` and unpublished, and core's next release, `0.8.0`, is unpublished. The one released contract the change touches is the YAML of `jamescarr/ankusa`: `config_version` 1 and 2, `node.roles: [claim_check]` and the `ANKUSA_CLAIM_CHECK_*` variables must load unchanged.

## Decision

### Packages and dependency direction

```
ankusa_gateway (Hex, modules Ankusa.Gateway.*)  <-  ankusa_gateway_postgres (Hex)
      ^        ^        ^
      |        |        +--  ankusa_gateway_server (image jamescarr/ankusa-gateway)
      |        |                      ^
      |        +--(optional: true)--  ankusa (core)  <-  ankusa_rabbitmq / _kafka / _nats / _redis
      +-----------------------------  ankusa_server (image jamescarr/ankusa): core + adapters + the three gateway packages
async_api_spex  <-  ankusa only
```

Names do not change: `ankusa_gateway`, `Ankusa.Gateway.*`, `AnkusaGatewayServer.*`, `jamescarr/ankusa-gateway`, every wire literal. The product stays in this monorepo. The change is a carve: no new HTTP API. Core lists `{:ankusa_gateway, "~> 0.1", optional: true}` (a path dependency in `:dev`/`:test`); both images bundle it. `ankusa_redis` takes no gateway dependency and is the standing proof that core runs without it.

Four rules hold for the product's packages (`packages/ankusa_gateway*`):

- **N1 namespace.** Every `.ex`/`.exs` file under `lib`, `test` and `bench` names only `Ankusa.Gateway.*`, `AnkusaGatewayServer.*`, Elixir/OTP and Hex-dependency modules, moduledocs, comments and messages included. `mise run check:package` greps for a core module name and for an `{:ankusa,` or `{:async_api_spex,` entry in `mix.exs`, and fails on either.
- **N2 copy rule.** A core module `Ankusa.X` copied into the product becomes `Ankusa.Gateway.X` at `lib/ankusa/gateway/<same relative path>`; its tests become `Ankusa.Gateway.<…>Test` under `test/ankusa/gateway/`.
- **N3 runtime names.** A copied module's named ETS tables, `:persistent_term` keys and registered names written as `ankusa_…` literals become `ankusa_gateway_…` (`:ankusa_blob_store_breakers` → `:ankusa_gateway_blob_store_breakers`, `:"ankusa_claim_stores_#{instance}"` → `:"ankusa_gateway_claim_stores_#{instance}"`, `:ankusa_aws_credentials` → `:ankusa_gateway_aws_credentials`), so a fork and its original run side by side in one VM.
- **N4 wire literals do not change**: telemetry event names (`[:ankusa, …]`), metric names, `x-ankusa-*` headers, URNs, object key layouts, `.ankusa/` prefixes, the `[ankusa]` log prefix, YAML keys, environment variables, file paths, image names.

### Who owns what

|Owner|Modules|
|---|---|
|the product, moved|the object stores `Ankusa.Gateway.BlobStore.{S3,GCS,Azure,OCI}` with `HTTP`, `Options`, `Pool`, `Retry`, `Breaker`, `Checksum`, `SSE`, `TokenCache`, `Azure.ManagedIdentity`, `GCS.MetadataServer`, `OCI.{InstancePrincipal,Signer}`; the claim engine `Ankusa.Gateway.ClaimCheck` (`check_in/4`, `check_in_batch/3`, `redeem/3`, `locate/4`, `read_bytes/5`, `digest/3`, `verify_ref/2`) with `.Pack`, `.Ref` (parse, sign, verify, key layouts), `.Stores`, `.Cache`, `.Reader`, `.Config`, `.Metrics`|
|the product, forked (core keeps its own, byte-identical)|`Ankusa.Gateway.BlobStore` (the behaviour with its object callbacks, `same_object/5`, `validate_store!/3`), `.BlobStore.LocalFS` (with the object callbacks; root from `opts[:root]`), `.HttpClient` and `.HttpClient.Pools` (no source close, no fd-limit check, pool limits from the gateway config), `.AWS.Credentials`, `.Fsync`, `.Principal`, `.ULID`, `.UUIDv7`, `.Telemetry` (`emit/3`), `.Redact` (`closed_view/2`), `.Listener`, `.RequestContext`, `.Authn.JWT.Verifier`, `.Authn.JWT.Keys` (realms required), `.Isolated`, `.RegistryWatch`, `.Health` (drain), and additions to `.Authn` (`bearer/1`), `.Authn.MTLS` (`identities/1`), `.Authn.Token` (`hash/1`), `.Http`, `.Metrics`|
|core|`Ankusa.BlobStore` (the `:segments`/`:backup` facade and the six base callbacks), `Ankusa.BlobStore.LocalFS` (no object callbacks), `Ankusa.ClaimCheck` (the seam below, and Ankusa's lease and retry policy: `validate_config!/1`, bucket expiry, retry horizons), `Ankusa.ClaimCheck.Ref` (the struct alone), `Ankusa.ClaimCheck.Sweeper`|

Core's originals of every fork (`Ankusa.Principal`, `Ankusa.Admin.Auth*`, `Ankusa.Listener`, `Ankusa.Http`, `Ankusa.HttpClient*`, `Ankusa.AWS.Credentials`, `Ankusa.Telemetry`, `Ankusa.Trace`, `Ankusa.Instance.*`, `Ankusa.Health*`, `Ankusa.Audit.Context`, `Ankusa.Admin.Redact`, `Ankusa.Fsync`, `Ankusa.ULID`, `Ankusa.UUIDv7`) stay as they are.

### Configuration

`Ankusa.Gateway.ClaimCheck.Config` is the engine's configuration: `instance`, `blob_stores` (`[{module, keyword}]`, may be empty), `placement` (`:ordered`), `store_cooldown_ms` (`30_000`), `key_layout` (`:flat`), `pack_max_bytes` (16 MiB), `read_deadline_ms` (`5_000`), `read_timeout_ms` (`3_000`), `read_retries` (`1`), `read_max_inflight` (`48`), `read_queue_max` (`256`), `read_cache_bytes` (128 MiB), `read_cache_max_entry_bytes` (1 MiB), `ref_signing_keys` (`[]`), `ref_ttl_ms` (`nil`: 30 days), `accept_unsigned_refs` (`nil`). `new/2` raises an `ArgumentError` naming `claim_check.<key>`; the pack size, placement, key layout and ref-signing messages are core's, moved verbatim. `validate_stores: false` skips each store's own check. The engine reads it from `:persistent_term` key `{Ankusa.Gateway.ClaimCheck, :config, instance}` (`config/1`, `fetch_config/1`, `put_config/1`).

`Ankusa.Gateway.Config` gains four sections, each validated in `new/2` with messages that start with the YAML key:

- `listener`: `max_connections` (`20_000`), `num_acceptors` (`nil`), `read_timeout_ms` (`10_000`), `body_read_timeout_ms` (`15_000`), `request_deadline_ms` (`30_000`), `max_requests_per_connection` (`1_000`), `max_header_count` (`64`), `max_header_length` (`16_384`), `http2` (`false`), `drain_delay_ms` (`5_000`);
- `metrics`: `enabled` (`false`), `port` (`4004`), `ip` (`"127.0.0.1"`), `tls` (`nil`);
- `egress.pools`: `pool_size` (`32`), `pool_count` (`1`), `pool_timeout` (`5_000`), `pool_max_idle_ms` (`60_000`), `conn_max_idle_ms` (`30_000`), `max_pools` (`1_024`), `max_pools_per_tenant` (`256`), `protocols` (`[:http1, :http2]`), with core's ranges;
- `claim_check`: an owned `%Ankusa.Gateway.ClaimCheck.Config{}` (a keyword list or map is built with `instance` set to the gateway's), or `:external`, meaning the engine config of the gateway's instance is published by someone else (a core instance of that name). With `claims.enabled` and an owned config whose `blob_stores` is `[]`, `new/2` raises `"claim_check.blob_stores must name at least one store while gateway.claims.enabled is true"`.

`Ankusa.Gateway.child_spec/1` and `put_config/1` publish an owned engine config. `Ankusa.Gateway.Config.put_instance/2` renames the gateway and its owned engine config together.

### Runtime shape

`Ankusa.Gateway.Application` creates the forked modules' ETS tables (AWS credentials, Azure managed identity, breakers, token cache, HTTP pools) and supervises, `:rest_for_one`, the Finch pool, `Ankusa.Gateway.HttpClient.Pools` and `Ankusa.Gateway.Registry` (`Ankusa.Gateway.via/2`, `whereis/2`).

`Ankusa.Gateway.Supervisor` (`:rest_for_one`, `auto_shutdown: :any_significant`, registered `Ankusa.Gateway.via(instance, :gateway)`) clears the instance's drain flag and, when `claim_check` is `:external` and no engine config is published for the instance, raises `ArgumentError "Ankusa.Gateway: claim_check: :external needs the claim engine of <instance>: start the Ankusa instance of that name first, or give the gateway its own claim_check"`. Children:

1. `{Ankusa.Gateway.RegistryWatch, instance}` (significant; it watches `Ankusa.Gateway.Registry`);
2. with `metrics.enabled`: the `:metrics` domain, a Prometheus reporter of `Ankusa.Gateway.Metrics.standalone/1` (the claim engine's six counters and read gauges, the gateway's series, `ankusa_instance_subtree_down_total`);
3. the `:gateway` domain (`Ankusa.Gateway.Isolated`): ADR 0005's list, with the blob store pools of the claim stores and the spaces' stores in one `Pool.child_specs_for/2` call (an endpoint both use gets one pool), then `Ankusa.Gateway.ClaimCheck.Stores` unless `:external`, then `Ankusa.Gateway.ClaimCheck.Cache` when `claims.enabled` and `read_cache_bytes > 0`, then the reader, the gauges and the listener (Bandit with the gateway's own `listener` limits);
4. with `metrics.enabled`: the `:metrics_listener` domain, `Ankusa.Gateway.Metrics.Router` on `metrics.ip`/`metrics.port` (`GET /health`, `GET /ready`, `GET /metrics`).

`Ankusa.Gateway.drain/1` flips the gateway's `/ready` to `draining` and waits `listener.drain_delay_ms`. `GET /ready` reports the gateway alone: `{"status": "ready", "instance": …, "gateway": "ok", "authorizers": …}`.

### Core's seam

Two core modules name product modules, `Ankusa.ClaimCheck` and `Ankusa.BlobStore`; each lists them in `@compile {:no_warn_undefined, [...]}` and builds product structs with `struct!/2` (a struct literal would not compile without the dependency). `mix compile --no-optional-deps --warnings-as-errors` passes in core.

- `Ankusa.put_config/1` publishes the engine config: `Ankusa.ClaimCheck.publish/1` builds it from the instance's `claim_check` and `storage` (`ref_ttl_ms` defaulting to `retention_days` in milliseconds), so the engine's config is always a function of the instance's. `Ankusa.Instance` starts `Ankusa.Gateway.ClaimCheck.Stores` and the blob store pools through `Ankusa.ClaimCheck.child_specs/1` and `Ankusa.BlobStore.pool_child_specs/1`, both `[]` without the dependency.
- `Ankusa.ClaimCheck.check_in/4`, `check_in_batch/2` and `redeem/3` call the engine and wrap the pack write in core's trace span (the engine's `opts[:around]`). Without the dependency they answer `{:error, {:unavailable, :no_engine}}`, so a body over a sink's `inline_max_bytes` is a retried delivery failure (`{:claim_check, {:unavailable, :no_engine}}`, then the DLQ by the retry policy). `validate_config!/1` raises when `claim_check.blob_stores` is set without the dependency, and otherwise logs one warning at boot when a static source could need a claim; it never refuses to boot for a body that might not fit, because sources can be added at runtime.
- `Ankusa.ClaimCheck.Ref` stays in core as the struct alone: the `?k` index rows hold `:erlang.term_to_binary/1` of a map with a `%Ankusa.ClaimCheck.Ref{}` (`packages/ankusa/lib/ankusa/queue/deliveries.ex:1032`, read back by `queue/reclaim.ex` and `store/migrations/claim_leases.ex`). `check_in` rebuilds each ref the engine returns as core's struct, and the store format stays 8.
- `Ankusa.BlobStore.validate_config!/1` names the missing dependency for a store module under `Ankusa.Gateway.` that does not load: `"<key>: <module> is not available: add {:ankusa_gateway, \"~> 0.1\"} to your deps"`. `Ankusa.BlobStore.local_fs?/1` answers for both LocalFS modules, wherever core reads a local root (sweeper, tenant erase, backup warning).

The image loaders keep accepting today's YAML: the gateway image parses node-only keys for their type and does not pass them on; the full image's `roles: [claim_check]` gateway is configured `claim_check: :external` and reads the node's engine.

## Consequences

- **Elixir embedders** rename `Ankusa.BlobStore.{S3,GCS,Azure,OCI}` to `Ankusa.Gateway.BlobStore.…` and add `{:ankusa_gateway, "~> 0.1"}` for a cloud segment, backup or claim store, or for claim checks at all. A gateway embedded beside an instance is configured `claim_check: :external` and starts after it; a standalone gateway carries its own `claim_check`.
- **`GET /ready` on the gateway's port reports the gateway alone.** In `jamescarr/ankusa` with the `claim_check` role it no longer lists the node's store and disk checks; the ingress and metrics listeners still do.
- **Audit records and the request context take `remote_ip` from the peer address**; the gateway does not walk `X-Forwarded-For` (no trusted proxies are configurable in the gateway image, so the list was always empty there).
- **The standalone image's `/metrics`** carries the gateway and claim engine series and `ankusa_instance_subtree_down_total`, not core's node gauges.
- **A restart of `Ankusa.Gateway.Registry`** restarts a core instance's claim-store breaker process and what follows it in the instance's tree.
- **The gateway image no longer compiles RocksDB** or contains core.
- **Release order** becomes `async_api_spex` → `ankusa_gateway` `0.1.0` → `ankusa` `0.8.0` → the adapters, with `ankusa_gateway_postgres` after `ankusa_gateway`.
- **Later work must keep true**: no package under `packages/ankusa_gateway*` names a core module or depends on `ankusa`; core compiles and runs without the gateway; the struct in a `?k` row is core's `Ankusa.ClaimCheck.Ref`.

## Proof

- `mise run check:package ankusa_gateway`, `ankusa_gateway_postgres` and `ankusa_gateway_server`: the N1 guard and the dependency guard in the static lane, and their suites with the gateway started alone (`packages/ankusa_gateway/test/ankusa/gateway/supervisor_test.exs`: no `Ankusa.Instance`, `/ready` `200`, a claim read `200`, the metrics series on the gateway's own port, and both `claim_check: :external` cases).
- `mise run docker:smoke ankusa_gateway_server`: the image builds without `packages/ankusa`, `/ready` has `"gateway":"ok"`, a claim checked in over `rpc` reads back, and `version` prints `ankusa_gateway_server` and `ankusa_gateway` alone. `mise run docker:smoke ankusa_server`: a `roles: [claim_check]` node still serves claims.
- `mix compile --no-optional-deps --warnings-as-errors` in `packages/ankusa` (the last step of its static lane); `packages/ankusa_redis/test/ankusa/sink/redis_test.exs` (no gateway: a delivery over the inline limit fails with `{:claim_check, {:unavailable, :no_engine}}` and publishes nothing).
- `packages/ankusa/test/ankusa/claim_check_test.exs` (`check_in/4` and a claim read back from a `?k` row are `%Ankusa.ClaimCheck.Ref{}`; `Ankusa.put_config/1` republishes the engine config), `metrics_test.exs`, `store_upgrade_test.exs`.
- `mise run check` (`conformance/cases/producer.json` unchanged), `mise run test:integration` (the object store adapters, now in `packages/ankusa_gateway`), `mise run bench:gateway`, `mise run bench:gate`.
