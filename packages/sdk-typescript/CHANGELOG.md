# Changelog

All notable changes to `ankusa` (the npm package) are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
this project follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- The generated admin types: `Readiness` gains `archive` (present on a
  storage node archiving to its own disk; a label that never makes it
  unready) and `reasons.archive` (`no_retention` or `error`); the `getReady`
  description and example name it.
- The generated admin types: `Error.error` gains `policy_unreadable` (under
  `rate_limits.overrides: fleet`, the node cannot read the stored records of
  the tenants in `tenants` whole and wrote nothing; send the write to another
  node rather than repeat it), and the descriptions of `putRateLimits`,
  `putTenantRateLimit`, `deleteTenantRateLimit`, `suspendTenant`,
  `resumeTenant`, `PolicyWriteConflict`, `Error.message` and `Error.tenants`
  name it.
- The generated admin types: `Error.error` gains `policy_conflict` and
  `Error` gains `tenants` (the tenants another node changed, sorted); the
  `409` of `putRateLimits`, `putTenantRateLimit`, `deleteTenantRateLimit`,
  `suspendTenant` and `resumeTenant` is `PolicyWriteConflict`
  (`role_not_enabled` or, under `rate_limits.overrides: fleet`,
  `policy_conflict`), and the `503` of the two single-tenant rate-limit
  operations is `PolicyStoreUnavailable`.
- The generated admin types' descriptions of those five operations and of
  `PolicyWriteConflict`: under `rate_limits.overrides: fleet` a node makes a
  conflicting write once more over the other node's change, and answers
  `policy_conflict` only when the tenants changed again meanwhile. No type
  changed.
- The generated admin types: `UsageQuota.scope` is `node` or `fleet` (the
  fleet's count, under `rate_limits.scope: fleet`), and `UsageQuota` gains
  `degraded`, `true` when the fleet store could not answer and the node's own
  count is shown.
- The generated admin types: `listRateLimits` takes `limit`, `cursor` and
  `tenant`, and `RateLimits` gains `next_cursor` (the list is paged, 1 000
  tenants at most); `putRateLimits` (`PUT /v1/rate-limits`) sets or deletes up
  to 1 000 tenants' overrides in one write (`RateLimitsBulk` in,
  `RateLimitsBulkResult` out: `put`, `deleted`, `unchanged`); `Error` gains
  `tenant`, the tenant a bulk write's `invalid_rate_limit` names.
- `Message.event_type`: the provider's event name (for example `invoice.paid`)
  from the message (`null` when none); a non-string value is `invalid_field`.
- The generated admin types: the `QuarantinePurge` result of
  `DELETE /v1/quarantine` gains `more`, `true` when the node's scan budget
  ended the purge before `limit` matches or the end of the range.
- The generated admin types: `RateLimit` and `TenantRateLimit` gain `quota`
  (`Quota`: `period` of `day`, `month` or `manual`, and `hooks` and/or
  `bytes`), a tenant's period quota.
- The generated admin types: `Quota` gains `on_exceed` (`reject`, the default,
  or `quarantine`: a hook past the quota is held for the tenant and answered
  `202`).
- The generated admin types: `GET /v1/tenants/{tenant}/usage`
  (`getTenantUsage`) and its `TenantUsage` result (`limit`, `quota` as
  `UsageQuota` with `UsageCount` per dimension, `queue`, `held` and
  `suspension`): one read of where a tenant stands on a node.
- The generated admin types: `Quota` gains `warn_percent` (1 to 99, default
  80), and `UsageQuota.state` gains `warning`: a capped dimension at or past
  that share of its cap.
- The generated admin types: `PUT` and `DELETE /v1/tenants/{tenant}/suspension`
  (`suspendTenant`, `resumeTenant`), with `SuspensionRequest` (`mode`:
  `reject` or `quarantine`, and an optional `reason`) and `Suspension` (the
  same, with `tenant`, `since` and `revision`): suspend a tenant, and lift it.
- The generated admin types: `RateLimit` and `TenantRateLimit` gain `hold`
  (`Hold`: `max_hooks`, `max_bytes`, `days`, `rate` and `burst`, each
  optional), a tenant's share of the quarantine pen's policy class.
- The generated admin types: `resetTenantQuota`
  (`POST /v1/tenants/{tenant}/quota/reset`) and its `QuotaReset` result
  (`tenant`, `reset`, and the `previous` count's `hooks` and `bytes`); `Error`
  codes gain `no_quota` and `audit_backlog`.
- The generated admin types: `listQuarantined` and `DELETE /v1/quarantine`
  take `class` (`verification`, the default, or `policy`, hooks held for a
  tenant) and `reason` (`quota_exceeded` or `suspended`), and the list takes
  `since` and `until`; `QuarantineEntry` gains `class`.
- The generated admin types: `ReplaySpec` gains `class` (`verification` or
  `policy`: a `quarantine` job that releases the hooks held for tenants) and
  `reason` (`quota_exceeded` or `suspended`).

## [0.6.0] - 2026-10-28

### Added

- `Message.traceparent` and `Message.tracestate`: the hook's W3C trace context
  from the message, verbatim (`null` when none); a non-string value is
  `invalid_field`.

- The generated claim-check types (`src/claim-check/claim-check-schema.d.ts`)
  follow the gateway's integrity check: `integrity_mismatch` is an `Error` code,
  the `502` response is in `readClaim`, and `200`/`206` list the
  `X-Ankusa-Sha256` header (the whole claim's sha256). `redeem` still checks the
  bytes against the message's `sha256`; a `502` is retried like any `5xx`.
- The generated admin types (`src/admin/admin-schema.d.ts`) follow the
  tenant-aware route API: `Route` has `tenant_id` and `source_id`, `RouteInput`
  takes them, and the tenant surface (`/v1/tenants/{tenant}/routes[/{id}]`) is in
  `paths`. The routes client still calls `/admin/routes`, which spans tenants and
  needs `tenant:*`; it has no methods for the tenant paths yet, so a principal
  limited to one tenant calls them with its own HTTP client.
- `AdminClient.listAudit(params?)`: `GET /v1/audit`, the audit trail (newest
  first, paged by `cursor`/`limit`, filtered by `since`, `until`, `actor`,
  `action`, `tenant`).
- `scope` on `AdminRejectedError` and `RoutesRejectedError`: the scope a `403
  forbidden` says the credential lacks (control planes require a credential
  since Ankusa 0.6).
- `HookHeaders.verification`, `Message.verification`, and `ReceivedDelivery.verification`
  carry how Ankusa verified the hook at ingest (`{status, flagged}`, `null`
  from a node that predates the field). `parseHeaders` reads it from
  `x-ankusa-verification`/`x-ankusa-verification-flagged`; `decodeMessage`
  reads the message's `verification` object and raises `InvalidMessageError`
  (`invalid_field`, field `verification`) when present but malformed.
- `parseClaimRef` and `redeem` accept signed, expiring v2 refs
  (`urn:ankusa:claim:v2:<tenant>:<claim_id>:<exp_unix>:<signature>`): the
  parsed `path` carries `?exp=&sig=`, `redeem` sends them as the query, and
  `ParsedClaimRef.proof` has the two values. The gateway's `400 bad_signature`
  and `410 ref_expired` are a `ClaimRejectedError`; its `503 overloaded` is a
  `ClaimCheckUnavailableError`. The SDK never checks the signature or the
  expiry.
- `receiveDelivery({ headers, body, secrets?, allowUnsigned?, toleranceSeconds?, now? })`,
  the receiver-side decision on one HTTP-sink delivery. The sink signs every
  delivery unless configured `allow_unsigned: true`, so a receiver is closed by
  default: with `secrets` the delivery must verify (as `verifySignature`); with
  none and no `allowUnsigned: true` it throws `InvalidSignatureError`
  (`invalid_secret`). The signature is judged before the hook id. Returns the
  parsed headers plus `verified`.
- **Delivery metadata (CON-4).** `HookHeaders.receivedAt` (when the edge accepted the hook, unix milliseconds, from `x-ankusa-received-at`) and `HookHeaders.bodySha256` (the lowercase hex SHA-256 of the body sent, from `x-ankusa-body-sha256`): `null` when the header is absent, empty or malformed, never an error.

- **Wire-format evolution path (CON-2).** `decodeMessage` accepts every `v`
  from `MIN_SUPPORTED_VERSION` to `MAX_SUPPORTED_VERSION` (1 and 2, both
  exported) into the one `Message`, with `v` as the wire said it (now `number`,
  not the literal `1`): a `v: 2` message is a `v: 1` message plus additive
  fields, so the keys it does not know are ignored. `Message.instance` and
  `Message.region`: the name of the Ankusa instance that published the message
  and the region it is configured with (`null` when null or absent).
  `decodeLifecycle(data)` and the `LifecycleEvent` type decode the CloudEvents
  lifecycle events of the instance's lifecycle sinks.

- `isTrusted(hook)`: `true` only when the node verified the hook at ingest
  (`status === "ok"`) and did not flag it (`flagged` false); works on a decoded
  `Message` or the `HookHeaders` of a delivery. A flagged, `failed` or
  `skipped` hook and one with no `verification` are untrusted. The
  `Verification` type is now exported.

### Changed

- Depends on `openapi-fetch ^0.17.0` (was `^0.13.0`).
- The generated admin types (`src/admin/admin-schema.d.ts`) follow the server's new
  `GET /ready` body (OPS-5): `Readiness` lists one `CheckState` (`ok`, `failing`
  or `draining`) per readiness check (`store`, `intake`, `sinks`, `disk`,
  `backlog`, `backup`) and `reasons`; `store` is no longer `none`,
  `store_unavailable` or `write_failed`, and `backup` no longer `fresh`/`stale`.
- The generated admin types follow the drain (OPS-4): `Readiness.status` may be
  `draining` while the node is being stopped, with a `drain` check state and
  `reasons.drain` (`shutting_down`).

## [0.5.0] - 2026-10-14

### Added

- `verifySignature({ headers, body, secrets, toleranceSeconds?, now? })`
  verifies the Standard Webhooks signature an HTTP sink with a `secret` adds
  (`webhook-id`, `webhook-timestamp`, `webhook-signature`), comparing in
  constant time and checking the timestamp window (default 300 s). Failures
  are `InvalidSignatureError` (`code`, `field`, `retryable: false`).
- `decodeMessage(data: string | Uint8Array)`, the queue-message decoder: parses
  the v1 envelope, checks the body forms and integrity (`size_mismatch`,
  `integrity`, `tenant_mismatch`), and ignores unknown keys. Every failure is
  an `InvalidMessageError` with `retryable: false`, a `code`, and the
  offending `field`. The decoded `Message` also carries the inline bytes as a
  non-enumerable `body`.
- `idempotencyKey(messageOrHeaders, { includeReplay? })`: returns the key
  Ankusa shipped (the message's `idempotency_key`, or the
  `x-ankusa-idempotency-key` header), and for a message or delivery that
  predates the field computes it: `tenant:source_id:dedupe_key` (tenant
  `default` when there is none) for a non-empty `dedupe_key`, else `id`, plus
  `#replay:<replay_id>` when `includeReplay` is set and the delivery is a
  replay. Accepts a decoded `Message` or the `HookHeaders` of an HTTP delivery.
- `Message` gains `idempotency_key` (`string | null`, validated like
  `replay_id`), and `HookHeaders` gains `dedupeKey` (from
  `x-ankusa-dedupe-key`), `replayId` (from `x-ankusa-replay-id`) and
  `idempotencyKey` (from `x-ankusa-idempotency-key`); each is `null` when the
  header is absent or empty.
- Admin replay jobs: `createReplay(spec)`, `getReplay(id)`, `listReplays()`,
  and `updateReplay(id, patch)`, with the `Replay`, `ReplayList`, `ReplaySpec`,
  and `ReplayPatch` types. A `404` is `AdminRejectedError` with code
  `replay_not_found`; a `409 replay_finished` is `AdminRejectedError` too.
- The generated admin types follow `admin.v1.yaml`: `ReplaySpec.kind` and
  `Replay.kind` accept `"quarantine"`, quarantine entries carry nullable
  `tenant_id` and `size`, and the schema gains `purgeQuarantined`
  (`DELETE /v1/quarantine`).

### Changed

- `redeem()` treats a gateway `408` or `429` as `ClaimCheckUnavailableError`
  (retryable) instead of `ClaimRejectedError`: a throttled or timed-out
  gateway is a reason to come back, not a missing claim.
- The generated admin types (`src/admin/admin-schema.d.ts`) are regenerated
  from the server's current OpenAPI document: the replay routes replace
  `/v1/dlq/replay`, and `GET /v1/wal`, `GET /v1/rate-limits` and
  `/v1/tenants/{tenant}/rate-limit` are now included. `/v1/wal` describes the
  node's store (`next_seq`, `hooks`, `deliveries`, `disk_bytes`), and the
  mutated routes type a `503` (`NodeStoreUnavailable`,
  `{"error": "store_unavailable"}`).

### Removed

- `replayDeadLetters()`, `ReplayFilter`, and `Replayed`: the server's
  `POST /v1/dlq/replay` is gone in favour of replay jobs.

## [0.3.0] - 2026-10-01

### Added

- `InvalidRouteIdError` (a `RoutesError`): `getRoute`, `replaceRoute`,
  `updateRoute`, and `deleteRoute` reject an id that is not a string, is
  empty, or is exactly `.` or `..` before making any request. A URL parser
  normalizes those away, so they used to address the collection endpoint and
  return the route list as if it were one route.

### Removed

- `HookHeaders.seq` and the `x-ankusa-seq` header. It was this node's WAL
  position, not a per-source sequence: in a fleet every node's log starts at
  1, so two nodes emit `1, 2, 3` for different hooks and any consumer ordering
  or deduping on it was wrong. Dedupe on `x-ankusa-id`.

### Fixed

- A `3xx` from the routes or admin listener is now
  `RoutesUnavailableError`/`AdminUnavailableError` (retryable), like a `5xx`,
  instead of `RoutesRejectedError`/`AdminRejectedError`. Redirects are not
  followed, so an unfollowed one means the caller never reached the listener;
  this matches the Python SDK.

## [0.2.4] - 2026-09-28

### Added

- `parseHeaders(headers)`, plus `HookHeaders`, `HeaderSource`, and
  `MissingHookIdError`, for receivers of Ankusa's HTTP sink: parses
  `x-ankusa-id`/`x-ankusa-source`/`x-ankusa-seq`/`x-ankusa-tenant`/
  `content-type` case-insensitively, raising `MissingHookIdError` when
  `x-ankusa-id` is absent or empty. Mirrors the Python SDK's `parse_headers`.
- `createClaimCheckClient({ timeoutMs })`: a per-request deadline in
  milliseconds (default `10_000`) covering connect through the last body
  byte; exceeding it rejects with `ClaimCheckUnavailableError`. Mirrors the
  Python client's `timeout=10.0`.
- `createRoutesClient({ baseUrl, headers?, timeoutMs?, fetch? })`: the
  route-management client (`routes.admin.port`) — `health`, `listRoutes`,
  `createRoute`, `getRoute`, `replaceRoute`, `updateRoute`, `deleteRoute`,
  `getIpRules`, `putIpRules`, `testRoute` — with a `RoutesError` hierarchy
  (`RouteNotFoundError`, `RoutesRejectedError`, `RoutesUnavailableError`).
- `createAdminClient({ baseUrl, headers?, timeoutMs?, fetch? })`: the operator
  client (`admin.port`) — `health`, `metrics`, `config`, `listDeadLetters`,
  `replayDeadLetters`, `listQuarantined` — with an `AdminError` hierarchy
  (`RoleNotEnabledError`, `AdminRejectedError`, `AdminUnavailableError`).

### Changed

- `redeem` accepts only a `200`: an unfollowed `3xx` (redirects are no longer
  followed), a `2xx` other than `200`, and any other non-`200` status now
  reject with `ClaimCheckUnavailableError`, matching the Python client.
- An empty `200` body is returned as empty bytes and verified against the
  expected sha256 instead of being rejected as a gateway error. An empty `4xx`
  body is reported as `ClaimRejectedError.body === ""` rather than
  `undefined`.
- `health()` requires exactly a `200`, like the Python client.

## [0.2.1] - 2026-09-28

### Changed

- Claim-check refs are now `urn:ankusa:claim:v1:<tenant>:<claim_id>`, where
  `claim_id` is a canonical uppercase ULID, redeemed via
  `GET /v1/claims/{tenant_id}/{claim_id}`. `parseClaimRef` returns
  `{ tenantId, claimId, path }`.
- `redeem(ref, sha256)` takes the expected digest (the queue message's
  `sha256` field, 64 lowercase hex chars) and verifies the fetched bytes
  against it; a malformed `sha256` raises `InvalidClaimRefError` before any
  request is made.

## [0.1.0] - 2026-09-27

### Added

- `createClaimCheckClient({ baseUrl, headers?, fetch? })`, the first client
  this package bundles: `.redeem(ref)` parses a claim-check ref, fetches its
  bytes from the gateway, and verifies them against the ref's own declared
  size and sha256 before returning them. `.health()` for a liveness probe.
  Generated from `priv/openapi/claim_check.v1.yaml` via `openapi-typescript`
  + `openapi-fetch`.
- `parseClaimRef`, exported standalone.
- A `ClaimCheckError` hierarchy (`InvalidClaimRefError`,
  `ClaimNotFoundError`, `ClaimRejectedError`, `ClaimIntegrityError`,
  `ClaimCheckUnavailableError`), each carrying a `retryable` boolean, so a
  consumer needs exactly one bit to route a failure to dead-letter or retry.

[Unreleased]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.6.0...HEAD
[0.6.0]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.5.0...sdk-typescript-v0.6.0
[0.5.0]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.3.0...sdk-typescript-v0.5.0
[0.3.0]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.2.4...sdk-typescript-v0.3.0
[0.2.4]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.2.1...sdk-typescript-v0.2.4
[0.2.1]: https://github.com/jamescarr/ankusa/compare/sdk-typescript-v0.1.0...sdk-typescript-v0.2.1
[0.1.0]: https://github.com/jamescarr/ankusa/releases/tag/sdk-typescript-v0.1.0
