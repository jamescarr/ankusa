# ankusa_gateway

An object storage gateway: packs many small writes into one object, serves
ranged reads through a cache with coalescing and adaptive limits, and fronts
S3, GCS, Azure Blob, OCI and the local filesystem with pluggable
authentication and authorization.

It stands alone: it depends on no part of Ankusa, and runs as its own image
(`jamescarr/ankusa-gateway`) or embedded in your Elixir application. Ankusa
takes it as an optional dependency for claim checks, and its full image
(`jamescarr/ankusa`) serves the gateway with the `claim_check` role.

Design and wire formats: [ADR 0005](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0005-standalone-gateway.md)
and [ADR 0006](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0006-gateway-below-core.md).
The claims API contract: `priv/openapi/claim_check.v1.yaml`.

## Quick start

```elixir
# mix.exs
{:ankusa_gateway, "~> 0.1"}
```

```elixir
children = [
  {Ankusa.Gateway,
   Ankusa.Gateway.Config.new(
     instance: :default,
     port: 4001,
     ip: "0.0.0.0",
     # the claim engine: where packs are written and read from
     claim_check: [
       blob_stores: [{Ankusa.Gateway.BlobStore.S3, bucket: "claims", region: "us-east-1"}]
     ],
     # the gateway's own /metrics, /health and /ready on port 4004
     metrics: [enabled: true],
     auth: %{
       authenticators: [
         %{type: :jwt, issuer: "https://login.example.com/", audience: "ankusa",
           jwks_url: "https://login.example.com/.well-known/jwks.json"}
       ]
     }
   )}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

Write claims with `Ankusa.Gateway.ClaimCheck.check_in/4` (one conditional
`PUT` per pack, however many payloads it holds); read them back over
`GET /v1/claims/:tenant_id/:claim_id`, or in process with
`Ankusa.Gateway.ClaimCheck.redeem/3`.

In your application's `prep_stop/1`, call `Ankusa.Gateway.drain/1`: `/ready`
answers `503 draining` for `listener.drain_delay_ms` before the listener
closes.

## Beside an Ankusa node

Embedded beside an Ankusa instance of the same name, the gateway can read
through that instance's claim engine instead of its own: give it
`claim_check: :external` and start it after the instance. It then starts no
claim stores of its own, and refuses to start while the instance's engine is
not configured.

## Moving from Ankusa's `:claim_check` role

| Ankusa, before | Here |
| --- | --- |
| `roles: [:claim_check]` | `{Ankusa.Gateway, config}` |
| `claim_check.port`, `ip`, `tls` | `Ankusa.Gateway.Config` `port`, `ip`, `tls` |
| `claim_check.auth` (`mode` + `tokens` / `jwt` / `mtls`) | `auth.authenticators`: one entry of `type: :token`, `:jwt` or `:mtls` carrying the same block; `mode: :none` is `[]` |
| `claim_check.authorize: {m, f, a}` | a module implementing `Ankusa.Gateway.Authorizer`, in `authz.authorizers`, named by the `claims` policy |
| `claim_check.max_concurrent_reads` | `max_concurrent_requests` |
| `claim_check.integrity_check` | `claims.integrity_check` |

Every other `claim_check.*` key (stores, placement, key layout, ref signing,
`read_*`) is the gateway's own `claim_check`
(`Ankusa.Gateway.ClaimCheck.Config`), or stays with the Ankusa instance when
the gateway runs with `claim_check: :external`. The YAML images migrate a
version-1 file for you.

## Authentication

`auth.authenticators` is tried in order. An authenticator that finds no
credential of its form steps aside; one whose form it is accepts or refuses
(`401`). An identity provider that does not answer is `503 auth_unavailable`.

* `token` — static bearer tokens, by SHA-256: `%{id, sha256, scopes, groups, claims}`.
* `jwt` — an issuer's access tokens. Several `jwt` authenticators can share a
  chain, one per issuer (a token is routed by its unverified `iss`). Two
  issuers that can both name an `alice` are two principals only when their
  `subject_prefix` differs: the principal id is what authorizers see.
* `mtls` — client certificates, mapped by identity to scopes and groups
  (needs `tls` with `verify: :verify_peer`).
* `okta` — Okta's layout: `domain` plus an `authorization_server`, expanded at
  boot into a `jwt` authenticator for it, or (`authorization_server: org`) an
  `introspection` one, since org-server access tokens are opaque.
* `introspection` — RFC 7662 introspection: `url`, `client_id`,
  `client_secret`, optional `issuer`/`audience`. One call process per
  authenticator, and an inactive token's refusal is cached.

An empty chain is accepted on loopback only, or with
`auth.allow_insecure: true` when something in front of the listener
authenticates every caller.

`auth.enrichers` (at most 4, in order) adds groups and claims to a freshly
authenticated principal, before it is fingerprinted and cached — so a `rules`
predicate decides on the groups the identity provider's API knows, not only
those in the token:

```elixir
auth: %{
  authenticators: [%{type: :okta, domain: "acme.okta.com", audience: "api://default"}],
  enrichers: [
    %{type: :okta_groups, domain: "acme.okta.com", api_token: System.fetch_env!("OKTA_API_TOKEN")},
    %{type: :http, url: "https://directory.internal/users/{{ claims.uid }}",
      headers: %{"authorization" => "Bearer ..."}, groups_path: "data.groups"}
  ]
}
```

`Ankusa.Gateway.Enricher.OktaGroups` pages Okta's Users API through its `link`
header; `Ankusa.Gateway.Enricher.Http` reads a JSON API of your own (a URL is
templated after a literal origin, and every substituted value is
percent-encoded). Each result is cached `ttl_ms` through its own
`Ankusa.Gateway.Caller`; `on_unavailable: :skip` uses the unenriched principal
instead of answering `503`.

## Authorization

A policy is a list of authorizer steps and a mode (`:first`, `:all`, `:any`).
The claims API's default policy is `[scopes]`: `claims:read` and the claim's
tenant (`tenant:<id>` or `tenant:*`). Replace or extend it:

```elixir
authz: %{
  authorizers: %{"mine" => {MyApp.ClaimPolicy, %{}}},
  policies: %{"claims" => %{mode: :first, steps: ["mine", "scopes"]}}
}
```

A step that cannot decide fails closed (`503 authz_unavailable`) unless its
`on_unavailable` is `:abstain` or `:deny`. The whole policy has
`authz.deadline_ms` (250 ms).

`Ankusa.Gateway.Authz.Rules` decides from the token alone: ordered rules over
actions, spaces, key patterns (`teams/{team}/**`) and the principal's groups,
scopes, tenants and claims, the first match wins:

```elixir
authorizers: %{
  "teams" =>
    {Ankusa.Gateway.Authz.Rules,
     %{rules: [%{effect: :allow, actions: [:read], spaces: ["claims"],
                 keys: ["{tenant}/**"], when: %{groups_any: ["tenant-{{ vars.tenant }}"]}}]}}
}
```

`Ankusa.Gateway.Authz.Http` asks an HTTP policy decision point: the OpenID
AuthZEN Access Evaluation API (`/access/v1/evaluation`, batched through
`/access/v1/evaluations`) or your own API (`protocol: :template` with
`request` and `allow_path`). `Ankusa.Gateway.Authz.OpenFGA` checks an OpenFGA
store (one `check` per decision, `batch-check` under load, a `relations` entry
per action, `contextual_tuples` one per group). Both are `:remote`:

```elixir
authorizers: %{
  "pdp" => {Ankusa.Gateway.Authz.Http, %{url: "https://pdp.example"}},
  "fga" => {Ankusa.Gateway.Authz.OpenFGA, %{url: "https://fga.example", store_id: "01J..."}}
}
```

`Ankusa.Gateway.Authz.Table` takes permissions from tables somebody else
maintains: rows of `principal`, `action`, `space`, `prefix` and `effect`, from
an NDJSON object in a store (`Ankusa.Gateway.Authz.Table.Source.Object`), a
paged HTTP endpoint (`Source.Http`), or a customer's Postgres database
(`ankusa_gateway_postgres`, its own package so `:postgrex` is opt-in). In
`mode: :snapshot` the rows load into an ETS table at boot and every
`refresh_ms`; a new snapshot orphans the decisions cached from the old one, so
a refresh is visible at once. `mode: :lookup` asks the source once per cache
miss instead.

```elixir
authorizers: %{
  "perms" =>
    {Ankusa.Gateway.Authz.Table,
     %{mode: :snapshot,
       source: {Ankusa.Gateway.Authz.Table.Source.Http,
                %{url: "https://permissions.internal.example/rows"}}}}
}
```

A row matches the caller's identities (`user:<id>`, each group, each tenant by
default), the action or `*`, the space or `*`, and the key or one of its
ancestor directories; any deny wins, any allow allows, and no match abstains.
A snapshot that has not loaded holds `/ready` at `503` for at most
`ready_timeout_ms`; one neither loaded nor confirmed unchanged within
`stale_after_ms` fails closed, cached decisions included; a source that keeps
answering the same version is trusted for `stale_after_ms` at most, then read
again.

An authorizer's `kind/1` says where it runs: `:inline` in the request,
`:cached` behind the decision cache, `:remote` behind the cache and one
`Ankusa.Gateway.Caller` per backend (coalesced, bounded, batched, behind a
breaker). Authentication is cached too, under the credential's SHA-256, never
past its expiry. Both caches are bounded (`auth.cache`, `authz.cache`).

A cached decision is keyed by what the subject and resource templates render,
not by the key the caller asked for: the default `resource.id` is
`{{ space }}/{{ key }}`, so every object is its own decision. A **coarser
resource template** — or an OpenFGA `resources` entry such as
`object: "folder:{{ vars.team }}"` — makes every key that renders alike share
one decision and one PDP call. That is deliberate: it is the only way a
folder-wide decision is one call, and it is also how one subject's decision
can cover keys they never asked about. `forward_authorization: true` adds the
caller's own credential to the key, because the PDP sees it.

## The objects API

A **space** (`spaces`) is an object store, a prefix in it and a policy: the
gateway then serves `GET`/`HEAD`/`PUT`/`DELETE` on
`/v1/objects/{space}/{key}` and one page of a listing on
`/v1/objects/{space}?prefix=&delimiter=&cursor=&limit=`, each authorized by
the space's policy. One space and one policy over it:

```elixir
Ankusa.Gateway.Config.new(
  instance: :default,
  # objects only: no claims API, so no claim engine to configure
  claims: %{enabled: false},
  authz: %{
    authorizers: %{
      "teams" =>
        {Ankusa.Gateway.Authz.Rules,
         %{
           rules: [
             %{effect: :allow, actions: [:read, :list], spaces: ["docs"],
               keys: ["teams/{team}/**"], when: %{groups_any: ["team-{{ vars.team }}"]}}
           ]
         }}
    },
    policies: %{"docs" => %{mode: :first, steps: ["teams"]}}
  },
  spaces: %{
    "docs" => %{
      store: {Ankusa.Gateway.BlobStore.S3, bucket: "reports", region: "us-east-1"},
      prefix: "docs/",
      policy: "docs",
      max_object_bytes: 16_777_216
    }
  },
  objects: %{max_inflight_bytes: 536_870_912}
)
```

* Keys: valid UTF-8, 1 to 1024 bytes, at most 32 segments, none empty, `.` or
  `..`, none starting with `.ankusa`; a path's segments are percent-decoded
  once and a decoded `/` or `\` is refused. `my%20file.txt` and
  `?key=my+file.txt` name one object.
* Sizes: `PUT` needs `content-length` and is refused past the space's
  `max_object_bytes` (`413`); a `GET` that would send more is `422
  object_too_large`. Buffered bytes are capped by
  `objects.max_inflight_bytes` (`503 overloaded` past it).
* One `bytes` range (`206`, `416`), `If-None-Match` (`304`) and, on `PUT`,
  `if-none-match: *` / `if-match: "<version>"` (`412`) are the conditions.
  Metadata is `x-ankusa-meta-<name>` in and out.
* `spaces.<name>.read_only` answers `405` on `PUT` and `DELETE`.
* Store scope: an `s3`, `gcs` or LocalFS store; two spaces on one store may
  not have overlapping prefixes.

Wire format: `priv/openapi/gateway.v1.yaml`. The operator's view, with the
statuses and headers: the
[objects API section](https://github.com/jamescarr/ankusa/blob/main/docs/claim-check.md#the-objects-api).

## Sharing

`sharing.enabled` turns on native grants, ownership and share links for the
spaces. It defines the `grants` authorizer (a policy must list it), appends the
`link` authenticator, and makes `PUT` record `ankusa-owner` and
`ankusa-incarnation` on a new object:

```elixir
Ankusa.Gateway.Config.new(
  instance: :default,
  claims: %{enabled: false},
  authz: %{
    authorizers: %{
      "team" =>
        {Ankusa.Gateway.Authz.Rules,
         %{
           rules: [
             %{effect: :allow, actions: [:read, :write, :share], spaces: ["docs"],
               keys: ["teams/{team}/**"], when: %{groups_any: ["{{ vars.team }}"]}}
           ]
         }}
    },
    policies: %{"docs" => %{mode: :first, steps: ["grants", "team"]}}
  },
  spaces: %{
    "docs" => %{store: {Ankusa.Gateway.BlobStore.S3, bucket: "reports", region: "us-east-1"},
                prefix: "docs/", policy: "docs"}
  },
  sharing: %{
    # [current | previous…], each at least 16 bytes; the first signs a link,
    # any verifies one (rotation = put the new key first).
    signing_keys: [System.get_env("LINK_SIGNING_KEY")],
    link_max_ttl_s: 604_800,
    acl_cache_ttl_ms: 2_000,
    max_grants_per_resource: 256
  }
)
```

Then, over `/v1/spaces/{space}`: `GET …/acl?key=` (`?prefix=`), `POST …/grants`,
`DELETE …/grants/{id}?key=`, `POST …/links` (a `link` grant plus a signed URL).
Every route authorizes `share` on the resource, and a new grant needs each of
its own actions on it too. Each mutation writes an audit record v1 under
`.ankusa/audit/v1/` first.

A share link is a credential for `GET` and `HEAD` of that one object and
nothing else, and only the `grants` step ever sees it. Its grant's revocation
is bounded by `acl_cache_ttl_ms` on other nodes. On a LocalFS space grant
updates are only safe from one gateway node (the compare-and-swap lock is
`:global`, not the filesystem's); use an object store whose conditions are.

## Metrics

With `metrics.enabled` the gateway serves its own `/metrics` on
`metrics.port` (`Ankusa.Gateway.Metrics.Router`), with the claim engine's
series and `ankusa_instance_subtree_down_total`; embedded in a host that has
its own Prometheus reporter, add `Ankusa.Gateway.Metrics.metrics/1` to it
instead (an Ankusa node's `metrics.extra`). The gateway's series:
`ankusa_gateway_requests_total{api,status}`,
`ankusa_gateway_request_duration_seconds{api}`, the authentication and policy
decisions (`ankusa_gateway_authn_total`, `ankusa_gateway_authz_decisions_total`,
`ankusa_gateway_authz_duration_seconds`), each remote backend's caller
(`ankusa_gateway_calls_total`, `ankusa_gateway_caller_{limit,inflight,queued}`,
`ankusa_gateway_caller_breaker_transitions_total`) and the caches
(`ankusa_gateway_cache_{entries,bytes}`); with sharing on,
`ankusa_gateway_shares_total{action,result}`.
