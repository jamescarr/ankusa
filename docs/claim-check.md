# Claim check

Webhook bodies can be megabytes; queue messages shouldn't be. When a RabbitMQ,
Kafka, NATS, Redis, SQS or Google Cloud Pub/Sub sink gets a body larger than
its `inline_max_bytes` (64 KiB by default), Ankusa writes the body to the
object store and publishes a small **reference** in its place. Your worker turns the reference into an HTTP GET
and gets the exact bytes back, with an HTTP client and nothing else: no
Elixir, no cloud SDK, no object-store credentials.

![Dispatch writes any body over 64 KiB once into a pack in the first available claim store and publishes a claim reference plus sha256 instead of the body; the worker redeems it through your auth layer at the read-only gateway on 4001 and checks the sha256 itself.](diagrams/claim-check.png)

The machine-readable contract is
[`claim_check.v1.yaml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway/priv/openapi/claim_check.v1.yaml)
(OpenAPI 3.1). Generate your client from it; this page explains how to use it.

## The reference

A queue message carries either `body_base64` or a `claim` plus its `sha256`
([full message format](delivery.md#sinkrabbitmq-queue-delivery)):

```json
{"claim": "urn:ankusa:claim:v1:acme:01M39VMD8RA3C5HR4RBV67Y002",
 "sha256": "3bea8a9a07c1e8dcaa4c1b816815c35a29b4fb585ba6ecc70ea44840a794cfb3"}
```

```
urn:ankusa:claim:v1:acme:01M39VMD8RA3C5HR4RBV67Y002
                    └┬─┘ └─────────┬──────────────┘
                   tenant       claim id
```

| Field | Meaning |
| --- | --- |
| `tenant` | `[A-Za-z0-9_-]{1,64}`. The same string in the reference, the URL, and the storage key, no encoding anywhere. |
| `claim id` | A [ULID](https://github.com/ulid/spec) in canonical form: 26 uppercase Crockford base32 characters. The first 48 bits are the time the claim's pack was written; the last 16 are the claim's position in that pack. Several claims share one pack (see [Write cost](#write-cost)). |
| `sha256` | A message field next to `claim`, not part of the reference: the lowercase hex digest of the claim's bytes. The reader checks it. |

A reference names no bucket or URL, and the gateway wants a credential on top
of it ([Run the gateway](#run-the-gateway)). A v1 reference never expires, and
no secret binds it: a leaked message is good for every read its reader's
credential allows until the claim is swept. You turn it into a request by
dropping the prefix:

```
urn:ankusa:claim:v1:acme:01M39VMD8RA3C5HR4RBV67Y002
                    → GET /v1/claims/acme/01M39VMD8RA3C5HR4RBV67Y002
```

### Signed, expiring references (v2)

Set `claim_check.ref_signing_keys` and every claim written is handed back as a
**v2** reference, which expires and cannot be forged or retargeted at another
tenant:

```
urn:ankusa:claim:v2:acme:01M39VMD8RA3C5HR4RBV67Y002:1790345000:MAmydaNzNwA3sV38ggZG15ElUTajA8QtBkKevsaq1Ac
                    └┬─┘ └─────────┬──────────────┘ └───┬────┘ └────────────────────┬────────────────────┘
                   tenant       claim id          exp_unix            signature
```

| Field | Meaning |
| --- | --- |
| `exp_unix` | The Unix second the reference stops working: decimal, 1 to 12 digits, no leading zero. `claim_check.ref_ttl_ms` after the claim was written; unset, the retention window (`claim_check.retention_days`), else 30 days. |
| `signature` | 43 unpadded base64url characters: the HMAC-SHA256, under the first of `ref_signing_keys`, of `urn:ankusa:claim:v2:<tenant>:<claim_id>:<exp_unix>`. Changing the tenant, the claim id or the expiry breaks it. |

The signed proof rides the request as two query parameters, in this order:

```
urn:ankusa:claim:v2:acme:01M39VMD8RA3C5HR4RBV67Y002:1790345000:MAmydaNzNwA3sV38ggZG15ElUTajA8QtBkKevsaq1Ac
   → GET /v1/claims/acme/01M39VMD8RA3C5HR4RBV67Y002?exp=1790345000&sig=MAmydaNzNwA3sV38ggZG15ElUTajA8QtBkKevsaq1Ac
```

Every SDK's `parse_claim_ref` does that for you and hands `redeem` the path
with its query. SDKs never check the signature or the clock: only the
gateway (and `redeem/3` on a node that has the keys) holds the key. The
gateway answers, after it has authenticated and authorized the caller and
before it reads anything, `400 bad_signature` for a signature no listed key
produced (or an `exp` or `sig` missing one, or out of grammar) and `410
ref_expired` for a good signature past its `exp`. A tampered `exp` is
`bad_signature`, never `ref_expired`.

**Rotating a key.** `ref_signing_keys` is `[current, previous...]`: new
references are signed with the first, and one signed with any listed key is
served. Put the new key in front on every claim-writing node and on the
gateway, and drop the old key once every reference it signed has expired
(`ref_ttl_ms` after the last deploy of the old key). The same keys must be
configured on every claim-writing node and on every gateway.

**Turning signing on.** The gateway then refuses a v1 reference with `400
unsigned_ref`, because a v1 reference cannot be told from a forgery.
References already sitting in queues are v1: set
`claim_check.accept_unsigned_refs: true` while they drain, then remove it.
With no keys, nothing changes: references stay v1 and are served.

## Run the gateway

The gateway is `Ankusa.Gateway`, from the `ankusa_gateway` library
([README](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway/README.md)),
and it is read-only: no writes, no listing, no delete. It reads the same
`storage` block as the nodes that write claims, and needs no store of its own.
Three ways to run it:

- **In `jamescarr/ankusa`**, with `node.roles: [claim_check]`: the node runs the
  gateway beside its instance, and core gets the other roles. A node with only
  that role is a gateway-only node: core runs with `roles: []`, which is a legal
  instance with no queue and no store.
- **As `jamescarr/ankusa-gateway`**, the gateway's own image: nothing but the
  gateway runs. It reads `/etc/ankusa/gateway.yml` (`ANKUSA_CONFIG`), the full
  image's format restricted to the sections a gateway reads (`config_version
  node log listener metrics tracing secrets egress storage claim_check gateway`;
  a full-image section such as `sources:` exits 78 naming it), and `node.roles`,
  when present, must be `[claim_check]`. It serves 4001 and, with
  `metrics.enabled`, `/metrics` on 4004. Its environment variables are the full
  image's (`ANKUSA_CLAIM_CHECK_PORT`, `ANKUSA_CLAIM_CHECK_IP`,
  `ANKUSA_CLAIM_CHECK_TOKEN`, `ANKUSA_STORAGE_TYPE`, …).
- **Embedded** in your own Elixir application: add `ankusa_gateway` and start
  `{Ankusa.Gateway, Ankusa.Gateway.Config.new(instance: ..., ...)}` after
  `{Ankusa.Instance, config}` under a `:one_for_one` supervisor — the gateway
  refuses to start without it. See
  [`ankusa_gateway/README.md`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway/README.md).

```yaml
config_version: 2

node:
  roles: [claim_check]

storage:
  type: s3
  s3:
    bucket: "${S3_BUCKET}"
    region: "${S3_REGION}"

gateway:
  port: 4001            # [env ANKUSA_CLAIM_CHECK_PORT]
  ip: 0.0.0.0           # [env ANKUSA_CLAIM_CHECK_IP] default 127.0.0.1; consumers on other hosts need 0.0.0.0
  auth:
    authenticators:
      - type: token
        tokens:
          - {id: worker, token: "${CLAIM_TOKEN}", scopes: [claims:read, "tenant:*"]}

claim_check:
  pack_max_bytes: 16777216
```

```sh
docker run -p 127.0.0.1:4001:4001 \
  -v "$PWD/ankusa.yml:/etc/ankusa/ankusa.yml" \
  -e S3_BUCKET -e S3_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  jamescarr/ankusa:edge
curl localhost:4001/health    # {"status":"ok"}
curl localhost:4001/ready     # {"status":"ready","instance":"default",…,"gateway":"ok"}
```

The gateway image reads the same file minus the sections only the full image
reads (`node.roles` may be left out), mounted at its own path:

```sh
docker run -p 127.0.0.1:4001:4001 \
  -v "$PWD/gateway.yml:/etc/ankusa/gateway.yml:ro" \
  -e S3_BUCKET -e S3_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  jamescarr/ankusa-gateway:edge
```

`GET /health` is liveness; `GET /ready` needs no credential and answers `200`
while the gateway serves, or `503` with `Retry-After: 1` when it does not. It
carries `"gateway": "ok"`, plus `"authorizers": {name => "ok" | "not_ready"}`
for every authorizer that exports `ready?/3`; a `not_ready` one makes the
answer `503` — only an authorizer that cannot decide anything until it has
loaded says so, and only for a bounded time. A file without `config_version`
is version 1 and still loads: the loader moves
`claim_check.port`/`ip`/`tls`/`auth`/`max_concurrent_reads`/`integrity_check`
under `gateway` for you (see
[the gateway section](configuration.md#the-gateway-config_version-2)).

A single container can run it next to the other roles
(`roles: [edge, dispatch, storage, claim_check]`), as
[`rabbitmq-fanout.yml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/config-examples/rabbitmq-fanout.yml)
does. Either way, keep port 4001 on your internal network: it serves webhook
payloads.

**The gateway's credential needs read and list.** On S3 that is
`s3:GetObject` *and* `s3:ListBucket` on the bucket: without `ListBucket`, S3
answers a missing key with `403`, not `404`, and an expired claim would look
like a permission problem. A `403` from the store is answered
`503 store_forbidden` with `Retry-After: 60` — retryable, because a fixed
policy makes the same request succeed.

### A dedicated claim store

Claims go to the `storage` bucket by default. `claim_check.store` (same shape
as `storage`: `type: local|s3|gcs`, its `s3:`/`gcs:` block, plus `root` for
`local`) sends them somewhere else — a bucket with its own lifecycle rule and
its own read-only policy for the gateway:

```yaml
claim_check:
  store:
    type: s3
    s3:
      bucket: "${CLAIMS_BUCKET}"
      region: "${S3_REGION}"
```

Set it the same on every node that writes claims and on the gateway. Claim
keys never take `storage.key_prefix` (claim ids are already unique), so one
gateway serves claims written by every node of a fleet. A gateway-only node
whose claim store is `local` logs a warning at boot: it reads its own disk, and
other nodes' claims are only there if that directory is shared.

### Several stores, and failover

`claim_check.stores` lists claim stores in order, each in the `store` shape
(the two keys are exclusive). Buckets, regions and providers can mix:

```yaml
claim_check:
  stores:
    - type: s3
      s3: {bucket: "${CLAIMS_BUCKET}", region: us-east-1}
    - type: s3
      s3: {bucket: "${CLAIMS_BUCKET_WEST}", region: us-west-2}
  placement: ordered        # or hash
  store_cooldown_ms: 30000
```

- `placement: ordered` (default): every pack goes to the first store; the
  next ones take packs only while it fails.
- `placement: hash`: the pack id's random bits pick a store, so packs, and
  their request rate, spread evenly over all of them; the next stores take
  over while a pack's store fails.

A pack write that still fails after the store's own retries moves to the next
store at once, and later writes skip the failed store for
`store_cooldown_ms`, then try it again. Only when every store fails does the
write fail, and the delivery is retried under the sink's retry policy, the
same as with one store. The gateway searches every store, so a pack a failover
put elsewhere is still served. A store that can't answer a read is searched
last for `store_cooldown_ms` too, so on a gateway that never writes, a hung
store costs one read its timeout and the next reads go to the healthy stores
first. A claim no store has is `404` only when every store answered: if one
couldn't, the answer is `503 store_unavailable`, because the claim may be in
it.

Set the same list, in the same order, on every node that writes claims and on
the gateway. Adding a store is safe: with `hash` new packs spread onto it, and
older ones are still found. **Removing a store makes the claims in it
unreadable**; remove one only once its packs are past retention. Each store
needs its own lifecycle rule (see [Retention](#retention)).

**The gateway authenticates and authorizes every read.** `gateway.auth.authenticators`
is a chain, tried in order: an authenticator that finds no credential of its
form steps aside, and one whose form it is accepts or refuses (`401`). A bearer
that matches no `token` entry falls through to the next entry. The types:

- `token` — static bearer tokens by SHA-256 (`tokens`: `id`, `sha256` or a
  plaintext `token` hashed at load, `scopes`, `groups`, `claims`).
- `jwt` — an issuer's OIDC access tokens: `issuer`, `audience`, `jwks_url` or
  static `keys`, plus `groups_claim`, `header` and `subject_prefix`. Several
  `jwt` authenticators may share one chain, one per issuer; a token is routed
  to its issuer by the unverified `iss` before the signature is checked.
- `mtls` — client certificates on a listener with `tls.verify: verify_peer`,
  mapped by `subject_map` from a certificate identity (`cn:…`, `dns:…`,
  `email:…`, `uri:…`, `ip:…`) to scopes and groups.
- `okta` — Okta's issuer layout: `domain` plus `authorization_server` (or
  `authorization_server: org`), expanded at boot into a `jwt` authenticator for
  the custom authorization server, or an `introspection` one for the org server
  (whose access tokens are opaque and need `client_id`/`client_secret`). Any
  `jwt`/`introspection` option in the entry overrides what it derives.
- `introspection` — RFC 7662 introspection for opaque tokens: `url`,
  `client_id`, `client_secret`, optional `issuer`/`audience` checks. One call
  process per authenticator, so a hundred concurrent requests carrying one
  token make one call; an inactive token is `401` and remembered for
  `auth.cache.negative_ttl_ms`.

`gateway.auth.enrichers` (at most 4) then adds groups and claims to the
principal — `okta_groups` from Okta's Users API, `http` from an API of your own
— before it is fingerprinted and cached, so a `rules` predicate can decide on a
group the access token does not carry. An enricher's result is cached
`ttl_ms`; `on_unavailable: skip` uses the unenriched principal instead of
answering `503`.

An empty chain is the anonymous operator principal, and is accepted on loopback
only, or with `auth.allow_insecure: true` when a service mesh, Envoy or an API
gateway in front authenticates every caller; the gateway logs a warning at start
when it has no authentication of its own. Readers send the credential as
`Authorization: Bearer` (the TypeScript client's `headers` option, the Elixir
SDK's `:headers`), or in the header a `jwt` authenticator names with `header`.
Answers: `401 unauthenticated` with `www-authenticate: Bearer realm="ankusa"`
without an accepted credential, `503 auth_unavailable` when an identity provider
that had to be asked cannot answer.

### Authorization

![A claim read at the gateway: the authenticator chain (token, JWT, mTLS) names the principal, the policy runs its authorizers (scopes, rules, grants, an external PDP, a permissions table) inside one deadline, and an allowed read goes through the cache, the coalescing reader and the per-store adaptive limit to the claim stores.](diagrams/gateway-authz.png)

Authorization is a policy (`gateway.authz.policies`): a mode (`first`, `all`,
`any`) and steps over named authorizers. `first` takes the first allow or deny;
`all` allows when at least one step allowed and none denied; `any` takes the
first allow. Every step abstaining denies. A step that cannot decide is
`503 authz_unavailable` unless its `on_unavailable` is `abstain` or `deny`, and
the whole policy has `gateway.authz.deadline_ms` (250 ms).

The claim routes evaluate `gateway.claims.policy` (`claims` by default). Its
`scopes` step (the built-in, reserved authorizer) requires `claims:read` **and**
the claim's tenant (`tenant:<tenant_id>` or `tenant:*`), and answers
`403 {"error":"forbidden","scope":"…"}` naming the missing one.

The `rules` authorizer decides from the token alone. A claim's key is
`<tenant_id>/<claim_id>`, so `{tenant}` captures the tenant: this policy lets
the holders of a tenant's group read that tenant's claims, and nothing else:

```yaml
gateway:
  authz:
    authorizers:
      teams:
        type: rules
        rules:
          - effect: allow
            actions: [read]
            spaces: [claims]
            keys: ["{tenant}/**"]
            when:
              groups_any: ["reader-{{ vars.tenant }}"]
    policies:
      claims: {mode: first, steps: [teams]}
```

A policy that lists only `teams` replaces the scope rule; add `scopes` to the
steps to keep the tenant rule too (after `teams` in `first` mode it is only
reached when `teams` abstains; `mode: all` requires both).

Rules run in order and the first match decides; no match abstains, so a
policy's later steps still get their say. `keys` are patterns (`{name}`
captures a segment, `*` one, `**` the rest) and every listed `when` predicate
must hold: `groups_any`/`groups_all`, `scopes_any`/`scopes_all`, `tenants_any`,
`principals`, and `claims` (a dotted path against a rendered value). Predicate
values are templates — `{{ vars.team }}`, `{{ space }}`, `{{ tenant }}`,
`{{ action }}` — and a template that cannot render makes its predicate false.
Every rule field and predicate: [the gateway
section](configuration.md#the-gateway-config_version-2).

An external PDP takes over decisioning without leaving the gateway's cache and
breakers: `type: http` speaks the OpenID AuthZEN Access Evaluation API
(`/access/v1/evaluation`, batched through `/access/v1/evaluations`) or your own
API through `protocol: template`, and `type: openfga` checks an OpenFGA store
(`check`, `batch-check`, a relation per action, `contextual_tuples` expanded one
per group). Only the verdict is cached; the policy deadline, `on_unavailable`
and `serve_stale_ms` behave exactly as above, and the resource template decides
what shares a decision — the default `{{ space }}/{{ key }}` makes every object
its own, a coarser one (or an OpenFGA `resources` entry) makes a folder one
call.

The `table` authorizer takes permissions from tables somebody else maintains:
NDJSON objects in a store, a paged HTTP endpoint, or a customer's Postgres
database (`ankusa_gateway_postgres` and its `lookup_query`), reduced to rows of
`principal`, `action`, `space`, `prefix` and `effect`. A row matches the
caller's identities (by default `user:<id>`, each group, each tenant), the
action or `*`, the space or `*`, and the key or one of its ancestor
directories; any deny wins, any allow allows, and no match abstains. In
`mode: snapshot` the rows are loaded into an ETS table at boot and every
`refresh_ms`, so a decision never sits in the customer's database's latency;
`mode: lookup` asks the source once per cache miss. A snapshot that has not
loaded holds `/ready` at `503` for at most `ready_timeout_ms`, and one neither
loaded nor confirmed unchanged within `stale_after_ms` fails closed, cached
decisions included, and one whose source keeps answering the same version is
read again every `stale_after_ms`. Permission rows may not live under a
`gateway.spaces` space: the configuration refuses the overlap.

```yaml
gateway:
  authz:
    authorizers:
      teamie:
        type: table
        source: {type: object, store: {type: s3, s3: {bucket: perms, region: eu-west-1}}, key: gateway/permissions.ndjson}
    policies:
      documents: {mode: first, steps: [teamie]}
```

Every key, source and range: [the gateway
section](configuration.md#the-gateway-config_version-2).

Neither side re-derives the same answer for every request:

- **Authentication** is cached per credential (`auth.cache.*`): a hit ends the
  chain at the first authenticator that reads that credential — no signature
  check, no issuer peek — with the principal and subject key it had. `0` turns
  it off.
- **Decisions** are cached per `{authorizer, subject_key, action, scope}`
  (`authz.cache.*`), so a hit skips the authorizer — and, for one that calls
  out, the call. `subject_key` fingerprints the whole principal, so a changed
  group or claim is a miss. An allow lives `allow_ttl_ms` (5 s), a deny or
  abstain `deny_ttl_ms` (1 s); `refresh_ahead` refreshes a remote decision in
  its last fifth, and `serve_stale_ms` (0: fail closed) keeps an expired one to
  answer with while its backend is down.

An authorizer the YAML cannot express — an ownership table, a policy service —
is a module implementing `Ankusa.Gateway.Authorizer` in `authz.authorizers`
(Elixir config): `init!/2`, `kind/1` (`:inline`, `:cached` or `:remote`) and
`decide/3` returning `{:ok, :allow | :deny | :abstain, meta}` or
`{:error, {:unavailable, reason}}`.

### Under load

The gateway keeps answering fast while an object store throttles or hangs:

- **From memory.** Pack indexes and claims it has read are cached, up to
  `read_cache_bytes`; a claim over `read_cache_max_entry_bytes` is served and
  never cached, and partial ranges never are. A pack's first read covers its first
  1 024 claims, so the rest of the pack is located without the store. Claims
  never change, so nothing cached is wrong while the claim exists; a claim
  swept by retention can still answer `HEAD` for up to 10 minutes, and `GET`
  for up to 2.
- **One store read per claim.** Concurrent requests for one claim, one
  pack's index, or one pack's manifest share one store read.
- **An adaptive limit.** Per store, concurrent reads are capped at a limit
  that starts at `read_max_inflight`, halves when the store throttles (`429`,
  `503 SlowDown`) or doesn't answer, and grows back by one per round of
  successes. Reads past it wait in a queue of `read_queue_max`; past that,
  they get `503` at once.
- **A deadline.** Every request is answered within `read_deadline_ms`, well
  inside the SDKs' 10 s request timeout: past it, `503 store_unavailable`. A
  store read that outlives the deadline still finishes and fills the cache,
  so the client's retry is served from memory. Store requests use
  `read_timeout_ms` and `read_retries`, not the store's write timeouts, and a
  store that couldn't answer isn't asked again at the other key layout within
  the same read.
- **A cap on the node.** Past `gateway.max_concurrent_requests` (1024)
  requests in flight on one gateway, the next is `503 overloaded` with the same
  `Retry-After`, before it locates anything: cache hits count, so a flood of
  cheap reads can't starve the node. `0` is no cap.

```yaml
claim_check:
  read_deadline_ms: 5000
  read_timeout_ms: 3000
  read_retries: 1
  read_max_inflight: 48       # per store; under the HTTP client's 50 connections
  read_queue_max: 256         # per store; 0 = never wait
  read_cache_bytes: 134217728 # 0 = no cache
  read_cache_max_entry_bytes: 1048576
```

A throttling store never opens its breaker: it answered, and the limit is what
backs off. Every `503 store_unavailable` carries a `Retry-After` of 1 to 3
seconds, picked at random, so the clients one throttle turned away don't come
back together. On `/metrics` (the gateway's series join the node's scrape
through core's `metrics.extra`, which `jamescarr/ankusa` sets when it runs the
gateway; an embedding application passes `[Ankusa.Gateway.Metrics]`):
`ankusa_gateway_requests_total{api="claims",status}` and
`ankusa_gateway_request_duration_seconds{api="claims"}` (every gateway series
also carries `instance`; these carry no tenant, claim or method);
`ankusa_gateway_authn_total{authenticator,result,cached}`,
`ankusa_gateway_authz_decisions_total{policy,action,decision,cached}` and
`ankusa_gateway_authz_duration_seconds{policy}`; a remote backend's caller
(`ankusa_gateway_calls_total{caller,result}`,
`ankusa_gateway_call_duration_seconds{caller}`, the last-value gauges
`ankusa_gateway_caller_limit`, `ankusa_gateway_caller_inflight` and
`ankusa_gateway_caller_queued`, and
`ankusa_gateway_caller_breaker_transitions_total{caller,state}`); and the
caches (`ankusa_gateway_cache_entries` and `ankusa_gateway_cache_bytes`,
labelled `cache`), and with sharing on the mutations
(`ankusa_gateway_shares_total{action,result}`, from
`[:ankusa, :gateway, :share]`: `action` is `grant_create`, `grant_revoke`,
`link_create`, or `acl_cleanup` when a deleted object's ACL document could not
be removed; `result` is `ok`, `conflict` or `unavailable`); then the
claim-check reader's own:
`ankusa_claim_sweeps_total{deleted}`
(one per sweep tick, `deleted="true"` when it removed a partition, a pack or a
lease row); `ankusa_claim_check_reads_total{kind,source,result}`, where `kind` is
`index`, `manifest`, `bytes` or `range`, `source` is
`cache`, `store`, `coalesced`, `shed` or `direct` (a node reading without
the gateway's reader) and `result` tells `throttled`, `unavailable`,
`overloaded` (shed by the queue), `deadline` (shed at the deadline) and
`integrity_mismatch` apart; and
`ankusa_claim_check_read_limit`, `_read_inflight` and `_read_queued` per
store. The pre-carve names `ankusa_claim_gateway_requests_total` and
`ankusa_claim_gateway_duration_seconds` are gone; update dashboards and alerts
that name them.

### The objects API

The same gateway can put an object store behind the same permissioning: a
**space** is a store, a prefix in it and a policy, so a group reads what the
policy allows and nothing else. Spaces are `gateway.spaces` (every key is in
[the gateway section](configuration.md#the-gateway-config_version-2)):

```yaml
gateway:
  authz:
    authorizers:
      teams:
        type: rules
        rules:
          - effect: allow
            actions: [read, list]
            spaces: [docs]
            keys: ["teams/{team}/**"]
            when: {groups_any: ["team-{{ vars.team }}"]}
    policies:
      docs: {mode: first, steps: [teams]}
  spaces:
    docs:
      store: {type: s3, s3: {bucket: reports, region: us-east-1}}
      prefix: reports/
      policy: docs
      max_object_bytes: 16777216
```

```
GET    /v1/objects/{space}/{key...}                               read
HEAD   /v1/objects/{space}/{key...}                               read
PUT    /v1/objects/{space}/{key...}                               write
DELETE /v1/objects/{space}/{key...}                               delete
GET    /v1/objects/{space}?prefix=&delimiter=&cursor=&limit=      list
```

Every request takes the same road: authenticate, the space (`404` when the
name is not configured), the key (`400 invalid_key`), the space's policy
(`403 forbidden`, `503 authz_unavailable`), a slot among
`gateway.max_concurrent_requests` (`503 overloaded`), then the store. A `GET`
(and `HEAD`) is authorized as `read`, a listing as `list` on the prefix,
`PUT` as `write` and `DELETE` as `delete`.

**One key, however it arrives.** A key in the path is each raw segment
percent-decoded exactly once — a decoded `/` or `\` is refused, so `%2F` never
becomes a segment boundary — and a key in `?key=`, `?prefix=` or a JSON body
is taken as decoded. Both then pass one rule set: valid UTF-8, 1 to 1024
bytes, at most 32 segments, none empty, `.` or `..`, none containing `\` or a
control byte, and no segment starting with `.ankusa` (the ACL and audit
trees). `my%20file.txt` in a path and `key=my+file.txt` in a query name one
object. A malformed percent-escape is Plug's own bare `400`.

**`GET` and `HEAD`.** The first store read covers up to `read_first_bytes` from
the first byte asked for, which also yields the size and the version; the rest,
when there is more, is a second read held to that version — an object
overwritten in between restarts the read once, then `503 store_unavailable`.

| Answer | When |
| --- | --- |
| `200` | The stored `content-type`, `etag` (the store's version), `last-modified`, `accept-ranges: bytes` |
| `206` | One `bytes` range, with `content-range: bytes <from>-<to>/<size>` |
| `304` | `If-None-Match` equals the version |
| `416` | The range is past the object, with `content-range: bytes */<size>` |
| `422 object_too_large` | More than the space's `max_object_bytes` to send; the body carries `max_bytes` |
| `404 not_found` | No such object |
| `503 store_forbidden` | The store answered `403` (the credential needs `GetObject` **and** `ListBucket`, as for claims); `Retry-After: 60` |

Every object answer is `cache-control: private, no-cache`,
`x-content-type-options: nosniff`, `content-disposition: attachment` and
`content-security-policy: default-src 'none'; sandbox`, so a browser never runs
an uploaded file; the stored metadata rides out as `x-ankusa-meta-<name>`
(anything starting with `ankusa-` stays private). `HEAD` sends the same
headers and `content-length`, no body. An object of zero bytes on a plain
`GET` is `200` with an empty body.

**`PUT`.** `content-length` is required (`411 length_required`) and at most the
space's `max_object_bytes` (`413 too_large`, the body carrying `max_bytes`); the
body comes back bounded by the same number. `x-ankusa-meta-<name>` headers
become the object's metadata: at most 16 pairs, a name `[a-z0-9-]{1,64}` (not
starting with `ankusa-`) and a value of at most 1024 printable ASCII bytes, else
`400 invalid_metadata`.
`if-none-match: *` writes only if the object is absent, `if-match: "<version>"`
only over that version, and a failed condition is `412 precondition_failed`.
The answer is `200 {"space","key","size","version"}` with the new `etag`.
`DELETE` answers `204`. Both are `405 method_not_allowed` on a
`spaces.<name>.read_only` space.

**`LIST`.** `prefix` defaults to `""`; `delimiter` is absent or `/` (`400
invalid_delimiter`); `limit` is 1 to 1000, default 100 (`400 invalid_limit`);
`cursor` is the previous answer's `next_cursor`, passed to the store as it came,
at most 2048 bytes (`400 invalid_cursor`). The answer is
`{"objects":[{"key","size"}],"prefixes":[…],"next_cursor":<string or null>}`,
with each space's prefix stripped. Entries under `.ankusa/` never show. **A
principal allowed `list` on a prefix sees every key under it, whatever `read`
says about each**: grant listing only where reading the whole prefix is fine,
or make the policy's `list` rule as narrow as its `read` one.

**The byte budget.** Object bytes are held in memory while they are served or
written, so one gateway caps them at `gateway.objects.max_inflight_bytes`
(512 MiB by default, which must be at least every space's `max_object_bytes`).
A reservation past it is `503 overloaded` with `Retry-After` 1 to 3 before
anything is read. A write reserves its `content-length`; a read reserves
`read_first_bytes` and then the rest it has to send; the reservation is
released when the request ends, and a request process that dies leaves nothing
behind. The gauge `ankusa_gateway_objects_inflight_bytes` (from
`Ankusa.Gateway.Gauges`) tracks the total.

`Ankusa.Gateway.Objects` emits `[:ankusa, :gateway, :request]` with
`api: :objects` for every answer, so `ankusa_gateway_requests_total{api="objects"}`
counts them beside the claim routes.

### Sharing

With `gateway.sharing.enabled` the gateway keeps **native grants** — who may
read, write, delete, list or share one object or one prefix — in the space's
own store, and mints **share links**: a signed URL that reads one object until
it expires or its grant is revoked. The state lives beside the objects, so a
space needs no second database, and the `grants` authorizer reads it per
request instead of asking anyone.

```yaml
gateway:
  sharing:
    enabled: true
    # [current | previous…]: the first signs a link, any verifies one, so a
    # rotation is putting the new key first. Each at least 16 bytes.
    signing_keys: ["${LINK_SIGNING_KEY}"]
    link_max_ttl_s: 604800     # 7 days
    acl_cache_ttl_ms: 2000     # the cross-node bound of a revocation
    max_grants_per_resource: 256
  authz:
    authorizers:
      team:
        type: rules
        rules:
          - effect: allow
            actions: [read, write, share]   # share is what lets a member hand access on
            spaces: [docs]
            keys: ["teams/{team}/**"]
            when: {groups_any: ["{{ vars.team }}"]}
    policies:
      docs: {mode: first, steps: [grants, team]}
  spaces:
    docs: {store: {type: s3, s3: {bucket: reports, region: us-east-1}}, prefix: reports/, policy: docs}
```

**Ownership and incarnation.** With sharing on, a `PUT` that creates an object
records two reserved metadata pairs: `ankusa-owner` (the principal id; left out
for an anonymous caller) and `ankusa-incarnation` (a fresh ULID). An overwrite
carries both over unchanged, and an object written out of band or before
sharing was on has neither: **overwriting never makes anyone an owner**. Both
names are reserved — `x-ankusa-meta-ankusa-owner` is `400 invalid_metadata`,
and neither is ever returned by a `GET` or `HEAD`.

With sharing on, because the gateway holds the write to the version it just
read, two writers of one new key race on `if: :absent`: one wins, the other is
retried once and then gets `409 {"error":"conflict"}`. The same `409` answers a
revocation whose document lost five compare-and-swap rounds.

**The ACL document v1.** One JSON object per resource, in the space's own
store:

```
<space prefix>.ankusa/acl/v1/<o|p>/<lowercase hex sha256 of the key or prefix>
```

`o` is an object, `p` a prefix (`""`, or ending in `/`). The document:

```json
{"v": 1, "space": "reports", "resource": {"kind": "object", "key": "teams/eng/q3.pdf"},
 "incarnation": "01JD0Z2B7M3N4P5Q6R7S8T9V0W",
 "grants": [{"id": "o3f2…<64 hex>.01JD0Z3K9Q4W8X2Y7V6T5S4R3P", "subject": "group:eng",
             "actions": ["read"], "created_by": "alice",
             "created_at": 1790000000, "expires_at": null}],
 "updated_at": 1790000000}
```

A document has no owner; `created_by` records who made a grant and grants
nothing. Its `incarnation` is the `ankusa-incarnation` the object had when the
grants were made, and a document whose incarnation is not the object's current
one is **dead**: none of its grants apply, and the next update replaces it.
That is what keeps a deleted object's grants off a later object of the same
key, whatever the order of the delete and the writes racing it. Prefix
documents always carry `null`. A `DELETE` of the object deletes its document
too, best effort (a failure is logged and counted by
`ankusa_gateway_shares_total{action,result}`); the incarnation rule covers the
failure. An unknown `v` or malformed JSON is read as *unavailable* — the
authorizer fails closed, never open.

A grant's `id` is `<o|p><sha256 of the resource>.<ULID>`, and it is never
trusted alone: every route that takes one also names the resource and checks
the hash against it, so an id lifted from one object cannot revoke a grant on
another.

**Grants and subjects.** A grant is one entry: `subject`, `actions` (one or
more of `read write delete list share`), `expires_at` (`null` never expires).
A subject is one of:

| Subject | Matches |
| --- | --- |
| `user:<principal id>` | exactly that principal |
| `group:<name>` | a principal whose `groups` hold the name |
| `tenant:<id>` | a principal whose `tenants` hold the id, or hold every tenant |
| `anyone` | any authenticated principal — never an anonymous one, never a share link |
| `link` | the one share link whose principal is `link:<that grant's id>` |

**The `grants` step.** The authorizer `grants` is defined only while sharing is
on, and a policy has an effect only if it **lists it**: `steps: [grants, team]`.
For a request on an object or prefix it reads the object's head (an object
request), the object's document and the document of every ancestor prefix
(`a/b/`, `a/`, `""`: at most 33), from the ACL cache first and then from the
store, concurrently. Then, in order: the object's owner (any action on that
object, unless the request came by share link or anonymously), a live grant
carrying the action on the object (of its current incarnation) or on an ancestor
prefix, else abstain. A prefix grant is how a directory is shared once instead
of object by object. A lookup that fails is `503 authz_unavailable`, never a
guess.

`mode: first` is the usual shape: a grant widens what the other steps allow,
and a policy that omits `grants` ignores the native grants entirely.

**Share links v1.** A link is a `link` grant plus a signature over
`urn:ankusa:link:v1:<space>:<grant id>:<exp>` (unpadded base64url
HMAC-SHA256, 43 characters) under the first of `sharing.signing_keys` — the
`path` a `POST /v1/spaces/{space}/links` answers is the whole URL:

```
/v1/objects/<space>/<key>?link=<grant id>&exp=<unix seconds>&sig=<signature>
```

A link is a credential for `GET` and `HEAD` **of that one object and nothing
else**: it never authenticates a listing, a write, a delete or a sharing route,
and inside a policy only the `grants` step ever sees the principal
`link:<grant id>` (every other step is skipped, and any other action or
resource kind is denied before a step runs). Past `exp` a valid link is
`410 {"error":"link_expired"}`; tampered with, `401`. **A key rotation is
adding a new first key**: any configured key verifies a link, so the links
already out there keep working until they expire.

Revocation is a data matter, not an authentication one: a revoked link still
authenticates and is refused with `403` once the ACL cache ages out. That cache
lives `sharing.acl_cache_ttl_ms` (2 s by default), so a revocation is bounded
by that across nodes, and immediate on the node that made it.

**The Sharing API.** Every route names its resource (an object must exist:
`404`), authorizes `share` on it against the space's policy, and writes its
audit record before it changes anything. Nobody hands out what they do not
hold: a new grant or link also needs **every action it carries** on the same
resource, and the first missing one is named in the `403`
(`{"error":"forbidden","action":"write"}`). All four answer `404` unless
`gateway.sharing.enabled`.

| Route | Does |
| --- | --- |
| `GET /v1/spaces/{space}/acl?key=<k>` or `?prefix=<p>` | `200 {"owner": <string or null>, "grants": [...]}`; a dead document is `grants: []` |
| `POST /v1/spaces/{space}/grants` with `{"resource":{"key"\|"prefix"},"subject","actions","expires_in_s"}` | `201` the grant; `409 too_many_grants` past `max_grants_per_resource` live grants; `400 invalid_grant` |
| `DELETE /v1/spaces/{space}/grants/{id}?key=<k>` or `?prefix=<p>` | `204`, also for an id the document does not hold; `400 invalid_grant` when the id and the resource disagree |
| `POST /v1/spaces/{space}/links` with `{"key","expires_in_s"}` | `201 {"id","expires_at","path"}`, the grant carrying `["read"]` |

Bodies are at most 64 KiB (`413 too_large`); a body that is not a JSON object
is `400 invalid_json`. Each mutation answers `409 conflict` when the document's
compare-and-swap loses five rounds, and `503 audit_unavailable` when the audit
record cannot be written — in which case nothing changed.

**Audit records v1.** Before every mutation, one JSON object is written to

```
<space prefix>.ankusa/audit/v1/dt=<UTC date>/<ULID>.json
```

with `{"v":1,"id","at":<unix ms>,"actor":<principal id>,"remote_ip","request_id",
"action":"grant.create"|"grant.revoke"|"link.create","space","resource":{...},
"grant":{...}}`. A failed write is `503 audit_unavailable` and the change does
not happen; a failure of the change that follows writes a second, best-effort
record `{"action":"<action>.failed","ref":<first id>,"reason":...}`.

**On LocalFS, one node.** A space on `Ankusa.BlobStore.LocalFS` cannot do a real
compare-and-swap across nodes: the lock is `:global` within one node (or one
connected cluster), so two unclustered gateways writing grants for the same
resource can lose one. Share from one node, or use an S3, GCS, Azure or OCI
store, whose `if-match`/`if-none-match` is the store's own. The supervisor logs
a warning at boot for every such space.

`[:ankusa, :gateway, :share]` (with `action` and `result`) and
`ankusa_gateway_shares_total{action,result}` count every mutation.

## Redeem a claim

```
GET /v1/claims/{tenant}/{claim_id}
```

A `200` returns exactly the claim's bytes, as `application/octet-stream`,
with `cache-control: private, max-age=31536000, immutable` and
`accept-ranges: bytes`. Claims are written once and never rewritten, so a
client may cache them forever; `private` keeps a shared cache from storing one
tenant's payload. `HEAD` on the same path answers the same status and
`content-length` with no body, and reads only the pack's index.

A `Range` header with one byte range — `bytes=0-1023`, `bytes=1024-`, or
`bytes=-1024` for the last 1 KiB — gets `206` with those bytes and
`content-range: bytes 0-1023/<length>`, read from the object store as one
ranged read; an end past the claim is clamped to it. A range that starts at or
past the end is `416` with `content-range: bytes */<length>`. Several ranges,
another unit, a malformed spec, or any `If-Range` are ignored and get the
whole claim (`200`). The sha256 covers the whole claim, so check it once the
ranges are reassembled. Responses are not streamed: each is read into memory
whole, which a claim's `max_body_bytes` bound keeps finite.

### Integrity

Every pack carries a manifest with each claim's sha256, and the gateway
(`gateway.claims.integrity_check: manifest`, the default) holds what it serves
to it. A whole-claim `GET` whose bytes don't match is `502 integrity_mismatch`
and sends none of them; so is any `GET` from a pack whose manifest doesn't
parse or doesn't list exactly the pack's claims. `200` and `206` carry the
digest as `x-ankusa-sha256` (lowercase hex of the whole claim), so a client
that reassembles ranges can check what it assembled. A `Range` is not checked
by the gateway, only handed the digest; `HEAD` reads only the pack's index
and carries none.

The manifest is read once per pack, the first time one of its claims is
requested (one ranged read, a second for a manifest larger than the first
read guessed), shared by every concurrent request, and kept in the pack's
cache entry: 32 bytes a claim, inside `read_cache_bytes`, aging out with the
pack's index. With `read_cache_bytes: 0` there is nowhere to keep it, so
every `GET` reads it again; set `gateway.claims.integrity_check: off` there, which serves
the store's bytes unchecked and sends no digest.

The manifest is the store's own record of the bytes, so this catches
damage in the store or on the way back, not a body replaced together with
its manifest. The message's `sha256` is the writer's digest of the bytes and
covers that too: compare the bytes' sha256 against it before you use them,
and treat a mismatch as permanent.

```sh
curl -fsS http://claim-check:4001/v1/claims/acme/01M39VMD8RA3C5HR4RBV67Y002 -o body.bin
shasum -a 256 body.bin    # must equal the message's sha256 (and x-ankusa-sha256)
```

### Responses

Errors are JSON: `{"error": "not_found"}`.

| Status | `error` | Cause | Retry? |
| --- | --- | --- | --- |
| `200` |  | the bytes, cacheable forever by the client |  |
| `206` |  | the requested `Range` of the bytes |  |
| `400` | `invalid_tenant`, `invalid_id` | tenant outside `[A-Za-z0-9_-]{1,64}`; claim id not a canonical ULID | No, a bug |
| `400` | `bad_signature` | a [v2 reference](#signed-expiring-references-v2) whose `exp`/`sig` is missing one, out of grammar, or not what any `ref_signing_keys` entry signed for this tenant, claim and expiry | No, dead-letter |
| `400` | `unsigned_ref` | a v1 reference (no `exp`/`sig`) while the gateway refuses unsigned references | No: re-deliver the hook for a v2 one |
| `401` | `unauthenticated` | no credential, or one that is wrong or expired; `www-authenticate: Bearer realm="ankusa"` | After fixing the reader's credential |
| `403` | `forbidden` | the credential lacks `claims:read` or the path's tenant (`scope` names it), or a policy step refused it | After fixing the reader's credential or the policy |
| `503` | `auth_unavailable` | an identity provider the chain had to ask (an introspection or JWKS endpoint) did not answer; `Retry-After` 1–3, random | Yes |
| `503` | `authz_unavailable` | an authorizer of the claim policy did not answer (an external PDP, a breaker open, a deadline); `Retry-After` 1–3, random | Yes |
| `404` | `not_found` | no such claim: expired by retention, or never written | No, dead-letter |
| `410` | `ref_expired` | a v2 reference with a good signature, past its `exp` | No, dead-letter: re-deliver the hook for a fresh one |
| `416` |  | the `Range` starts past the claim's end; `content-range: bytes */<length>` | No, fix the range |
| `408`, `429` |  | a front layer (proxy, API gateway) timing out or throttling | Yes, retry |
| `503` | `store_unavailable` | the object store is unreachable, throttling, or slower than the gateway's deadline, or the gateway is shedding load; `Retry-After` 1–3, random | Yes |
| `503` | `overloaded` | this node already serves `gateway.max_concurrent_requests` requests; `Retry-After` 1–3, random | Yes |
| `503` | `store_forbidden` | the object store refused the gateway's credential; `Retry-After: 60` | Yes, after fixing the policy |
| `502` | `integrity_mismatch` | the bytes the store returned (or the pack's manifest) don't match the sha256 the pack's manifest records for this claim; see [Integrity](#integrity) | No, dead-letter: the claim is damaged in the store (the SDKs retry any `5xx` a few times before they give up) |
|  |  | bytes don't match the message's sha256 (your check) | No, dead-letter |

The `503` body is only the `error` code; the store's own error (which can name
the bucket) goes to the gateway's log.

Redeeming doesn't delete. Several consumers can redeem one claim, every queue
bound to a fanout exchange, say, and claims go away only through
[retention](#retention).

### Who may redeem

Reading a claim needs a credential of the gateway's chain (`gateway.auth`, see
[above](#run-the-gateway)) and an authorization decision. The default policy —
`claims` → the `scopes` step — holds `claims:read` **and** the tenant of the
path as `tenant:<tenant_id>` (or `tenant:*`): a tenant-A credential on a
tenant-B path is `403`, before anything is read. To decide differently (an
ownership table, a policy service), register a module implementing
`Ankusa.Gateway.Authorizer` in `authz.authorizers` and name it in the `claims`
policy's steps — that is Elixir config (`Ankusa.Gateway.Config`), replacing
the scope rule only when the policy lists only your step. The authorizer runs
after authentication and before the claim is located, with an
`Ankusa.Gateway.Authz.Request` carrying the principal, the action, and the
resource (`%{kind: :claim, space: "claims", key: "<tenant>/<claim_id>",
tenant: tenant_id}`). Keep it fast: an `:inline` authorizer runs in the request
process on every request, and a cached or remote one (`kind/1` returns
`:cached` or `:remote`) is consulted once per principal, action and resource
until its entry expires. A `:remote` authorizer that raises or does not answer
is `503 authz_unavailable` (or its step's `on_unavailable`).

### What a front layer needs

The whole integration surface for auth is one method and one path shape:

```
^/v1/claims/[A-Za-z0-9_-]{1,64}/[0-7][0-9A-HJKMNP-TV-Z]{25}(\?exp=[1-9][0-9]{0,11}&sig=[A-Za-z0-9_-]{43})?$
```

Anything else can be refused at the edge. The tenant is a path segment, so an
authorizer compares it to the caller's identity without reading a body. One
rule matters more than the rest: **a shared cache must sit behind the
authorizer, never in front of it**. A cache in front would serve one tenant's
payload to another tenant's request; the gateway's `cache-control: private`
tells a standards-following shared cache not to store claims at all.

### From TypeScript, with the SDK

[`packages/sdk-typescript`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-typescript)
(npm package `ankusa`) wraps a client generated from the spec with
`openapi-typescript` + `openapi-fetch`: it parses a ref, redeems it, and
verifies the bytes against the message's sha256 before returning them: the
gateway does not check this itself. It's the framework's own
umbrella client package: the claim-check client is the first piece in it.

```sh
npm install ankusa   # or, before its first npm release, a `file:` path
                      # dep, see the package README
```

```typescript
import { ClaimCheckError, createClaimCheckClient } from "ankusa";

const claimCheck = createClaimCheckClient({ baseUrl: process.env.CLAIM_CHECK_URL ?? "http://localhost:4001" });

// claim and sha256 are the queue message's fields.
async function redeemClaim(claim: string, sha256: string): Promise<Buffer> {
  return claimCheck.redeem(claim, sha256);
}
```

Every failure is a `ClaimCheckError` with a `retryable` boolean: `false` for
a malformed ref, `404`, other `4xx`, or an integrity mismatch; `true` for
`5xx`/`503` or an unreachable gateway. So sorting a redeem failure into
dead-letter vs. retry needs no status-code knowledge. The workers in
[`rabbitmq-consumer`](https://github.com/jamescarr/ankusa/tree/main/examples/rabbitmq-consumer/worker)
and
[`kafka-sqs-consumer`](https://github.com/jamescarr/ankusa/tree/main/examples/kafka-sqs-consumer/worker)
depend on it.

### From Python, with the SDK

[`packages/sdk-python`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-python)
(PyPI package `ankusa`) ships a `ClaimCheckClient` built on
[`httpx`](https://www.python-httpx.org/) against the same contract: it
parses a ref, redeems it, and verifies the bytes against the message's sha256
before returning them, the same end-to-end check the TypeScript client runs
and the gateway itself does not. It's the umbrella client
package for non-Elixir consumers: the claim-check client is the first piece
in it, alongside a webhook header-parsing helper for the HTTP-sink side.

```sh
pip install ankusa   # or, before its first PyPI release, a uv/pip local
                      # path dep, see the package README
```

```python
import os

from ankusa import ClaimCheckClient, ClaimCheckError

claim_check = ClaimCheckClient(os.environ.get("CLAIM_CHECK_URL", "http://localhost:4001"))

# claim and sha256 are the queue message's fields.
def redeem_claim(claim: str, sha256: str) -> bytes:
    return claim_check.redeem(claim, sha256)
```

Every failure is a `ClaimCheckError` subclass with a `retryable` attribute:
`False` for a malformed ref, `404`, other `4xx`, or an integrity mismatch;
`True` for `5xx`/`503` or an unreachable gateway, the same dead-letter vs.
retry split as the TypeScript client.

### From Rust, with the crate

[`packages/sdk-rust`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-rust)
(crates.io crate `ankusa`) ships the same client as an async crate on
[`reqwest`](https://docs.rs/reqwest) and Tokio (every request is bounded by
`tokio::time::timeout`): it parses a
ref, redeems it, and verifies the bytes against the message's sha256 before
returning them. It's the umbrella client crate for Rust consumers, alongside
the webhook header helper and the route-management and operator clients.

```sh
cargo add ankusa
```

```rust
use ankusa::ClaimCheckClient;

let claim_check = ClaimCheckClient::new("http://localhost:4001")?;

// `claim` and `sha256` are the queue message's fields.
let bytes = claim_check.redeem(claim, sha256).await?;
```

Every failure is a `ClaimCheckError`, and `is_retryable()` splits it the same
way: `false` for a malformed ref, `404`, other `4xx`, or an integrity
mismatch; `true` for `5xx`/`503`, an unfollowed redirect, or an unreachable
gateway.
### From PHP, with the SDK

[`packages/sdk-php`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-php)
(Packagist package `jamescarr/ankusa`) ships the same three pieces on top of
PSR-18 (`guzzlehttp/guzzle` by default, any PSR-18 client injected): a
`ClaimCheckClient` that parses a ref, redeems it, and verifies the bytes against
the message's sha256, a webhook header helper for the HTTP-sink side, and
clients for the routes, admin and source APIs.

```sh
composer require jamescarr/ankusa   # or, before its first Packagist release,
                                    # a path repository, see the package README
```

```php
use Ankusa\ClaimCheck\ClaimCheckClient;
use Ankusa\ClaimCheck\ClaimCheckError;

$claimCheck = new ClaimCheckClient(getenv('CLAIM_CHECK_URL') ?: 'http://localhost:4001');

// $claim and $sha256 are the queue message's fields.
$body = $claimCheck->redeem($claim, $sha256);
```

Every failure is a `ClaimCheckError` whose `isRetryable()` returns `false` for a
malformed ref, `404`, other `4xx` or an integrity mismatch, and `true` for
`5xx`/`503` or an unreachable gateway.

### From Ruby, with the SDK

[`packages/sdk-ruby`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-ruby)
(RubyGems gem `ankusa-sdk`) ships an `Ankusa::ClaimCheckClient` against the same
contract: it parses a ref, redeems it, and verifies the bytes against the
message's sha256 before returning them, the same end-to-end check the
TypeScript, Python, and Rust clients run and the gateway itself does not. It's
the umbrella client package for Ruby: the claim-check client sits alongside the
routes, admin, and sources clients and a webhook header-parsing helper.

```sh
gem install ankusa-sdk   # or, before its first RubyGems release, a path dep,
                          # see the package README
```

```ruby
require "ankusa/sdk"

CLAIM_CHECK = Ankusa::ClaimCheckClient.new(ENV.fetch("CLAIM_CHECK_URL", "http://localhost:4001"))

# claim and sha256 are the queue message's fields.
def redeem_claim(claim, sha256)
  CLAIM_CHECK.redeem(claim, sha256)
end
```

Every failure is a `ClaimCheckError` subclass with a `retryable?` method:
`false` for a malformed ref, `404`, other `4xx`, or an integrity mismatch;
`true` for `5xx`/`503` or an unreachable gateway, the same dead-letter vs.
retry split as the TypeScript and Python clients.

### From Elixir, with the SDK

[`packages/sdk-elixir`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-elixir)
(Hex package `ankusa_sdk`) ships an `Ankusa.SDK.ClaimCheck` against the same
contract: it parses a ref, redeems it, and verifies the bytes against the
message's sha256 before returning them, the same end-to-end check the other
clients run and the gateway itself does not. It is the umbrella package for
Elixir consumers: alongside the claim-check client sit `Ankusa.SDK.Receiver`
(the `Plug` for HTTP-sink deliveries) and the routes, admin, and sources
clients.

```elixir
# mix.exs: {:ankusa_sdk, "~> 0.7"}
claim_check = Ankusa.SDK.ClaimCheck.new(ENV.fetch("CLAIM_CHECK_URL", "http://localhost:4001"))

case Ankusa.SDK.ClaimCheck.redeem(claim_check, claim, sha256) do
  {:ok, body} -> handle(body)
  # bad ref/sha256, 404, or an integrity mismatch: dead-letter, don't requeue
  {:error, %{retryable: false} = error} -> dead_letter(error)
  # gateway unreachable or 5xx: safe to retry
  {:error, %{retryable: true} = error} -> requeue(error)
end
```

Every failure carries `retryable`: `false` for `InvalidClaimRefError`,
`ClaimNotFoundError`, `ClaimRejectedError` (other `4xx`, with `:status` and
`:body`) and `ClaimIntegrityError`; `true` for `ClaimCheckUnavailableError`
(`5xx`/`503` or unreachable).

### From Java, with the SDK

[`packages/sdk-java`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-java)
(Maven Central `io.github.jamescarr:ankusa-sdk`, Java 17+) ships a
`ClaimCheckClient` on the JDK's own `HttpClient` against the same contract: it
parses a ref, redeems it, and verifies the bytes against the message's sha256
before returning them. Alongside it sit a webhook header helper and the routes,
admin, and sources clients.

```java
import io.github.jamescarr.ankusa.claimcheck.ClaimCheckClient;

ClaimCheckClient claimCheck = new ClaimCheckClient("http://localhost:4001");

// claim and sha256 are the queue message's fields.
byte[] body = claimCheck.redeem(claim, sha256);
```

Every failure is an unchecked `ClaimCheckError` whose `retryable()` returns
`false` for a malformed ref, `404`, other `4xx` or an integrity mismatch, and
`true` for `5xx`/`503`, an unfollowed redirect, or an unreachable gateway.

### From Clojure, with the SDK

[`packages/sdk-clojure`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-clojure)
(Clojars `io.github.jamescarr/ankusa-clj`, Java 17+) ships an
`ankusa.sdk.claim-check` client on the JDK's own `HttpClient` against the same
contract: it parses a ref, redeems it, and verifies the bytes against the
message's sha256 before returning them. Alongside it sit a webhook header
helper, a queue-message decoder, and the routes, admin, and sources clients.

```clojure
(require '[ankusa.sdk.claim-check :as claim-check])

(def gateway (claim-check/client "http://localhost:4001"))

;; claim and sha256 are the queue message's fields.
(claim-check/redeem gateway claim sha256) ; => byte[]
```

Every failure is an `ex-info` whose `:retryable` (read it with
`ankusa.sdk.errors/retryable?`) is `false` for a malformed ref, `404`, other
`4xx` or an integrity mismatch, and `true` for `5xx`/`503`, an unfollowed
redirect, or an unreachable gateway.

### Any other language

Any OpenAPI generator, `openapi-generator`, `openapi-python-client`, works
against the same
[`claim_check.v1.yaml`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway/priv/openapi/claim_check.v1.yaml).

## Write cost

Object stores bill per write: S3 Standard and GCS regional Standard both charge
around $0.005 per 1,000 writes, and reads are $0.0004 per 1,000. Only bodies
over a sink's `inline_max_bytes` become claims at all, and dispatch writes them
**once per envelope** (it used to write per sink and per retry). Under
`wal.type: none` the request process is the writer (`Ankusa.Edge.Publish`) and
it keeps the same property: one check-in per envelope, before the first sink
runs, shared by every sink of that source. Two more levers keep writes cheap:

- **The threshold is configurable per sink.** The 64 KiB default is chosen so
  most webhook bodies ride inline: base64 turns it into about 88 KiB, under
  Kafka's 1 MiB `max.message.bytes` and SQS's 1 MiB. Raise or lower
  `inline_max_bytes` per sink; the cost moves to broker bytes.
- **Claims are packed.** Dispatch claims up to `dispatch.batch` (128) delivery
  rows per store scan, checks each batch's claims in per tenant as one object,
  and gives every hook a byte range inside it: one `PUT` per tenant per batch
  instead of one per hook, with no added latency (the batch is already in
  hand). A group bigger than `claim_check.pack_max_bytes` (16 MiB default)
  splits into several objects; a body bigger than that gets an object of its
  own. The `PUT` is **conditional** (`put_if_absent`: S3 and Azure
  `If-None-Match: *`, GCS `ifGenerationMatch=0`, OCI `if-none-match: *`): a pack id
  a store already holds an object under is refused, and the pack is written again
  under a fresh id (at most 3 attempts; each refusal emits `[:ankusa, :claim_check,
  :pack_collision]`), so a reused id can never overwrite claims that are already
  referenced. The whole check-in shares one deadline
  (`op_deadline_ms` of the claim stores, 120 s by default): a store that is slow
  or throttles with a `Retry-After` that does not fit costs a dispatch task at
  most that long, and the batch's items fail with
  `{:unavailable, {:throttled, seconds}}` for dispatch's own backoff.

Packs never mix tenants, so the write count is one per *tenant present* in a
batch. A tenant with thousands of distinct values, an account id say, keeps
every tenant's claims in objects of its own, which is what lets you delete
one tenant's data by deleting one prefix; the cost is that a batch spread
across 128 accounts is 128 writes, the "one object per claim" column below.

| Fat hooks/day | One object per claim | 32 claims per object |
| --- | --- | --- |
| 100k | ~$15/month | ~$0.47/month |
| 1M | ~$150/month | ~$4.69/month |
| 10M | ~$1,500/month | ~$46.88/month |

### Pack format

Every claim object is an uncompressed ZIP, in this order:

1. `index.bin`: one 8-byte row per claim, in position order: the byte offset
   of the claim's bytes in the pack and their length, each a big-endian
   unsigned 32-bit integer.
2. One entry per claim, named by its claim id.
3. `manifest.json`: each claim's claim id, hook id, offset, length, digest,
   content type, and receive time.

The gateway serves a claim with two ranged reads: the start of the pack
through the claim's index row, then the claim's bytes (or the requested range
of them; `HEAD` stops after the first). The index comes first
so no read needs the pack's size. `unzip`, Python's `zipfile`, Java, Go, and
Erlang all read the pack with no Ankusa code, through the ZIP central
directory at the end. Entries stay uncompressed because a compressed entry
has no raw byte range to serve.

## Storage layout

Claims live at

```
claims/tenant=acme/dt=2026-09-24/01M39VMD8RA3C5HR4RBV67Y000
```

in the claim store (the storage bucket unless `claim_check.store` or
`claim_check.stores` is set), beside the `archive/` segments and never under
`storage.key_prefix`. The last segment is the pack id: any of its claim ids
with the position bits (the last three characters, plus the lowest bit of the
fourth-from-last) zeroed. A pack id is the check-in time plus 64 random bits,
for a batch pack and a single-claim pack alike, so an id can't be derived from
a hook id. `dt` is the UTC date of the id's timestamp — the check-in date, not
the hook's receive date — so the key is computable from the reference.
Hive-style `key=value` folders are what Spark and Databricks partition
discovery, BigQuery, and Athena read without configuration.

### Sharded keys

With `claim_check.key_layout: sharded`, packs go one folder deeper:

```
claims/tenant=acme/shard=A/dt=2026-09-24/01M39VMD8RA3C5HR4RBV67Y000
```

`shard` is the pack id's eleventh character, the first 5 of its random bits:
one of 32 values, and computable from the reference like the rest of the key.
S3 takes about 3,500 writes and 5,500 reads per second per key prefix and
answers `503 SlowDown` past that until it splits the prefix, which can take
minutes. Under the default `flat` layout one tenant's packs all land on the
tail of one prefix; `sharded` spreads them over 32. `shard=` sits under
`tenant=`, so one tenant is still one prefix to delete, and above `dt=`, so a
prefix S3 has split for a shard stays split across days.

It is opt-in because readers of the bucket see the extra folder: Spark's
partition discovery calls a tenant with both flat and sharded folders a
conflict until the flat ones age out. The gateway reads both layouts whatever
`key_layout` says, so switching either way never strands a claim, and the
local sweeper sweeps both.

### Throttling

Each HTTP object store retries a throttled (`429`, `503`) or failed request
twice, after about 200 ms and then 1 s, each delay jittered so nodes throttled
together don't retry in step. Past that, the store's breaker and the failover
above take over, then the delivery's retry policy. The gateway's reads retry
once (`read_retries`) and back off on their own: see
[Under load](#under-load). On `/metrics`,
`ankusa_blob_store_retries_total{status}` counts the retries and
`ankusa_claim_check_store_breaker_transitions_total{store,state}` the
breakers opening and closing.

## Retention

**Retention has to outlast your slowest consumer.** A claim that expires before
it's redeemed is the one way a claim check loses data: the worker gets `404`.
Cover the longest a message can sit in any queue, plus however long you might
wait before replaying a dead letter. Retention counts from **check-in**, the
`dt=` date: a hook that sat in a backlog for a week before its first delivery
gets the full retention window from that delivery, not from its arrival.

- **S3 or GCS:** add a lifecycle rule on the `claims/` prefix, in every claim
  store. Ankusa doesn't expire these for you.

  ```sh
  aws s3api put-bucket-lifecycle-configuration --bucket "$S3_BUCKET" \
    --lifecycle-configuration '{"Rules":[{"ID":"ankusa-claims","Status":"Enabled",
      "Filter":{"Prefix":"claims/"},"Expiration":{"Days":14}}]}'
  ```

- **Local storage:** set `claim_check.retention_days` (≥ 1) on a node running
  the `storage` or `dispatch` role. Every hour (`claim_check.sweep_interval_ms`)
  it lists each `dt=` day directory past retention, under both key layouts and
  in every local claim store, and deletes the packs no **claim lease** still
  holds; a directory goes once it is empty. A pack that is leased survives
  its date cutoff, so a hook that waits out a long sink outage keeps its body.
  A directory it can't delete is logged and the sweep moves on. Setting
  `retention_days` with any non-local claim store is a boot error: the sweeper
  never touches a bucket.

### Claim leases

Each hook whose body was checked in leases the pack it points into
(`Keys.claim_lease/3`: tenant, pack id, hook seq), written with the claim in the
same batch. The lease is **held** while the hook is live, which includes a dead
letter. When the hook is reclaimed (delivered to every sink, or its dead row was
evicted from the DLQ, which only happens once the hook is archived) the lease is
not cleared but runs on for `claim_check.redeem_grace_ms` (24 h by default):
"delivered" to a queue sink means the broker took a message that carries the
ref, and its consumer redeems it later. Set the grace to at least the longest a
consumer can lag its broker. The sweeper deletes a lease once its grace is over,
or when its hook no longer names that pack, and the gauge `ankusa_claim_leases`
counts them.

A tick sweeps **one tenant**: it lists the tenants' directories once per pass, in
name order, and each tick takes the next tenant's day partitions (listed by
name, not globbed), so what a tick costs depends on one tenant's partitions and
not on how many tenants the node has. The tenant a pass last finished is kept in
the node's store (`m:claim_sweep_cursor`), so a restart resumes after it; while
tenants are left in the pass the next tick follows in 100 ms, and
`ankusa_claim_check_sweep_tenants_left` is how many there are. A pass holds the
tenant names in memory, one binary each. A tick deletes at most
`claim_check.sweep_max_objects` packs (default 10 000) and as many lease rows;
the names it did not examine in the partition it stopped in are
`ankusa_claim_check_sweep_backlog`, the expired partitions of that tenant it did
not reach `ankusa_claim_check_sweep_partitions_left`, and while either is
non-zero the next tick, on the same tenant, follows in 5 s. Listing a partition
is one `readdir` of that directory, so a single day of one tenant should stay
well under a million packs (`key_layout: sharded` spreads a tenant over 32
directories). A sweep whose lease lookups fail deletes nothing.
`ankusa_claim_check_pruned_total` counts packs deleted and
`ankusa_claim_check_leases_pruned_total` leases.

Leases live in the node's own store, so they protect the packs of the hooks this
node holds. A `LocalFS` root shared between nodes is swept by each of them
against its own leases: keep `retention_days` longer than any hook can wait, or
give every node its own root.

**Object-store claims have no lease.** A bucket lifecycle rule expires by age and
cannot see Ankusa's store, so its age is the real cutoff, and it has to outlast
the longest a claim can be needed: the retry horizon (the instance's
`dispatch.retry` `max_elapsed_ms`, 24 hours by default, or the longest
`retry.max_elapsed_ms` of a source that routes to a claim-checking sink; the
old 21-day figure assumed the 84-attempt policy that no longer exists), plus
`queue.dlq.retention_days`, plus `claim_check.redeem_grace_ms`, each rounded up
to whole days. Declare the rule's age in
`claim_check.bucket_expiry_days`: boot refuses a value below that sum
(`1 + 30 + 1 = 32` days by default) and, left undeclared, logs the minimum. A
source written later through the admin API whose horizon would outlast the
declared rule is refused with `422 retry_exceeds_claim_expiry`, and boot refuses
a stored one, so a source cannot quietly retry past the point its packs
expire. (Tagging leased objects so the rule skips them would need a
tag call in every provider's blob store and a lifecycle filter every provider
supports; it is not built.)

## Reading claims from a data platform

A claim is read two ways, and both work without Ankusa code on the reading
side:

- **Application services** use the gateway (above).
- **Databricks, Snowflake, BigQuery, Athena** read the bucket directly under
  their own governance: Unity Catalog external locations, Snowflake external
  stages, BigQuery object tables. Pulling each claim through an HTTP call per
  row from Spark executors is slow, and Databricks serverless compute needs
  private connectivity set up to reach an internal endpoint at all.

Those platforms need three things:

- **The key layout as a second, documented read contract**: Hive-style folders,
  no encoding.
- **Hex digests.** Spark and Snowflake `sha2(x, 256)`, `sha256sum`, and
  `hashlib.hexdigest()` all produce hex, so a reader compares directly.
- **A flat `claim` string** in the message whose claim id is also the claim's
  entry name in its pack (Spark's `binaryFile` source plus Python's
  `zipfile` in a UDF), and a `manifest.json` with each claim's offset and
  length to slice with `substring(content, offset + 1, length)`.

No connectors or per-platform guides ship with Ankusa; this is the contract they
read.

## Not supported yet

- **Presigned URLs.** Every redeemed byte passes through the gateway.
- **Bodies over `max_body_bytes`.** No streaming or multipart.
- **A write API.** Ankusa's dispatch nodes are the only writers. A standalone
  claim-check service with a `PUT` for other producers is possible, the
  reference, layout, and read route already don't depend on the webhook
  pipeline, but it's a separate piece of work.
- **Listing or deleting claims** over the API.

## From Elixir

Embedding the library? Claim checks need the optional `ankusa_gateway`
dependency (`{:ankusa_gateway, "~> 0.1"}`, the claim engine; without it every
call below answers `{:error, {:unavailable, :no_engine}}` and a body over a
sink's `inline_max_bytes` fails its delivery). `Ankusa.ClaimCheck.check_in/4`
checks a batch's claims in for one tenant, `check_in_batch/2` groups many
tenants and splits packs, and `redeem/3` fetches a reference's bytes and runs
the sha256 check for you:

```elixir
{:ok, claims} = Ankusa.ClaimCheck.check_in(:default, "acme", [%{id: id, body: body}])
%{ref: ref, sha256: sha256} = claims[id]
{:ok, ^body} = Ankusa.ClaimCheck.redeem(:default, ref, sha256)
```

Config keys: [`configuration.md`](configuration.md#library-configuration-elixir).
Callbacks, error reasons, and telemetry events: [HexDocs](https://hexdocs.pm/ankusa).
