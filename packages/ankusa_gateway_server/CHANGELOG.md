# Changelog

All notable changes to the Ankusa gateway image are documented here. It is the
`jamescarr/ankusa-gateway` Docker image, tagged `ankusa_gateway_server-vX.Y.Z`
([`docs/releasing.md`](../../docs/releasing.md)).

## [Unreleased]

### Changed

- Reads `config_version: 3` (the full image's format; a gateway file has no sinks
  or intake, so versions 1 and 2 load as before).

## [0.1.0] - 2026-12-04

### Changed

- **The image runs the gateway alone (ADR 0006).** No core instance starts
  and core is not in the image (no RocksDB build): `Ankusa.Gateway` owns its
  claim engine (`claim_check`, its stores defaulting to `storage`'s), its
  listener limits (`listener`), its metrics listener (`metrics`) and its
  connection pools (`egress.pools`). The YAML is unchanged: the keys only a
  node reads are still type-checked, then not used. `GET /ready` reports the
  gateway (`"gateway":"ok"`); SIGTERM drains it first (`Ankusa.Gateway.drain/1`).
  `print-config` prints `{"gateway": …}` alone, and `version` prints the
  image's and the gateway library's versions. Secret providers implement
  `AnkusaGatewayServer.SecretProvider`.

- The image ships `yaml_elixir 2.13.0` (2.12.2 and older are affected by
  EEF-CVE-2026-140436, Medium: aliases of nested anchors expanded
  exponentially while a document was read, exhausting memory). The image reads
  YAML only from its own config file.

### Added

- **`type: table` authorizers in `gateway.authz.authorizers`**, with a
  `source:` of `type: object` (NDJSON in a blob store), `type: http` (paged
  JSON) or `type: postgres` (the operator's own query; package
  `ankusa_gateway_postgres`, now a dependency of this image). The image
  carries the Postgres source, so a `gateway.yml` that names it loads.

- **The gateway image (ADR 0005).** `jamescarr/ankusa-gateway`: a core
  instance with no role and `Ankusa.Gateway` beside it, configured by
  `/etc/ankusa/gateway.yml` (`config_version: 2`, root keys `config_version
  node log listener metrics tracing secrets egress storage claim_check
  gateway`; a section only `jamescarr/ankusa` reads exits 78 naming it;
  `node.roles`, when set, is `[claim_check]`). The env overrides of the full
  image that apply (`ANKUSA_CLAIM_CHECK_PORT|IP|TOKEN`, `ANKUSA_DATA_DIR`,
  `ANKUSA_STORAGE_TYPE`, `ANKUSA_S3_*`, `ANKUSA_GCS_BUCKET`,
  `ANKUSA_METRICS_*`, `ANKUSA_LOG_*`, `ANKUSA_REGION`, `ANKUSA_ROLES`).
  Commands `start`, `check-config`, `print-config`, `version`, `healthcheck`,
  `remote`, `rpc`. Exposes 4001 (gateway) and 4004 (metrics).
- The YAML machinery both images share lives here: `AnkusaGatewayServer.Document`
  (locate, migrate, interpolate, env overrides), `AnkusaGatewayServer.Schema`
  (typed accessors), `AnkusaGatewayServer.Sections` (`log`, `tracing`,
  `listener`, `metrics`, `tls`, `auth`, `storage`, `secrets`, `claim_check`,
  `egress`), `AnkusaGatewayServer.GatewaySection` (`gateway:`), and the
  modules moved from `ankusa_server`: `ConfigError`, `Secrets` and its
  providers, `LogFormatter`, `Tracing` (now told the service it traces),
  `GcpToken`.
- **`type: http` and `type: openfga` authorizers in `gateway.yml`**
  (`gateway.authz.authorizers`): an AuthZEN or templated permissions API, and
  an OpenFGA store, with their action/relation maps checked against the five
  action names, `consistency` through a fixed map, and a bulk endpoint block
  for the template protocol. Commented examples are in
  `config-examples/reference.yml`.
- **`gateway.auth.cache` and `gateway.authz` in `gateway.yml`**: the
  authentication cache's `ttl_ms`, `negative_ttl_ms`, `max_entries` and
  `max_bytes`; `authz.deadline_ms`; `authz.cache` (`max_entries`,
  `max_bytes`, `allow_ttl_ms`, `deny_ttl_ms`, `refresh_ahead`,
  `serve_stale_ms`); `authz.authorizers` (`type: rules`, with its `rules` and
  `when` predicates) and `authz.policies` (`mode`, `steps` with `use` and
  `on_unavailable`). An unknown `type` names the known ones.
- **The objects API's `gateway.spaces` and `gateway.objects` in `gateway.yml`**:
  `spaces.<name>` with `store` (the `claim_check.store` shape: `type: local`
  with `root`, `s3`, `gcs`), `prefix`, `policy`, `max_object_bytes`,
  `read_first_bytes` and `read_only`; `objects` with `max_inflight_bytes`,
  `op_deadline_ms`, `timeout_ms` and `retries`. Every range and cross-space
  rule (`prefix` overlap on one store, `max_inflight_bytes` against every
  space's `max_object_bytes`) is `Ankusa.Gateway.Config`'s, and its message
  names the dotted key.
- **`gateway.sharing` in `gateway.yml`**: `enabled`, `signing_keys` (a list or
  one comma-separated string, each at least 16 bytes; required when enabled),
  `link_max_ttl_s`, `acl_cache_ttl_ms`, `acl_cache_max_entries`,
  `acl_cache_max_bytes` and `max_grants_per_resource`. On, the gateway serves
  the Sharing API, defines the `grants` authorizer, appends the `link`
  authenticator and records object ownership. A LocalFS space logs the
  one-node warning at boot. The key is parsed by
  `AnkusaGatewayServer.GatewaySection`; the ranges are
  `Ankusa.Gateway.Config`'s.
- **`gateway.auth` gains `okta` and `introspection` authenticators and
  `enrichers`** in `gateway.yml`, parsed by `AnkusaGatewayServer.GatewaySection`
  (`type: okta_groups` / `type: http` with their common `only`,
  `on_unavailable`, `ttl_ms` and `timeout_ms`). The secrets — a client secret,
  an Okta API token, an enricher's header value — are `[REDACTED]` in
  `print-config`.

[Unreleased]: https://github.com/jamescarr/ankusa/compare/ankusa_gateway_server-v0.1.0...HEAD
[0.1.0]: https://github.com/jamescarr/ankusa/releases/tag/ankusa_gateway_server-v0.1.0
