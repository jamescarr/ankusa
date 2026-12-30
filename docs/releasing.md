# Releasing

Every releasable artifact is a directory under `packages/`, versioned on its
own with its own `CHANGELOG.md`. Those changelogs are marked `merge=union` in
`.gitattributes`, so PRs that both append under `## [Unreleased]` merge
without a textual conflict (GitHub's mergeability check does not run merge
drivers, so a PR may still read CONFLICTING until its branch merges `main`
locally and pushes). The directory name is the git tag prefix, and
the files in it decide where it publishes:

| Package | Kind | Tag | Published by |
| --- | --- | --- | --- |
| `ankusa`, `ankusa_rabbitmq`, `ankusa_kafka`, `ankusa_nats`, `ankusa_redis`, `ankusa_gateway`, `ankusa_gateway_postgres`, `async_api_spex` | Hex (`mix.exs`) | `<pkg>-vX.Y.Z` | [`release.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release.yml) |
| `ankusa_server` | Docker image `jamescarr/ankusa` (`Dockerfile`, `IMAGE`) | `ankusa_server-vX.Y.Z` | [`docker.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/docker.yml) |
| `ankusa_gateway_server` | Docker image `jamescarr/ankusa-gateway` (`Dockerfile`, `IMAGE`) | `ankusa_gateway_server-vX.Y.Z` | [`docker.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/docker.yml) |
| `ankusa_console` | Docker image `jamescarr/ankusa-console` (`Dockerfile`, `IMAGE`) | `ankusa_console-vX.Y.Z` | [`docker.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/docker.yml) |
| `sdk-typescript` | npm package `ankusa` (`package.json`) | `sdk-typescript-vX.Y.Z` | [`release-npm.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-npm.yml) |
| `sdk-python` | PyPI package `ankusa` (`pyproject.toml`) | `sdk-python-vX.Y.Z` | [`release-python.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-python.yml) |
| `sdk-rust` | crates.io crate `ankusa` (`Cargo.toml`) | `sdk-rust-vX.Y.Z` | [`release-crates.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-crates.yml) |
| `sdk-ruby` | RubyGems gem `ankusa-sdk` (`ankusa-sdk.gemspec`) | `sdk-ruby-vX.Y.Z` | [`release-ruby.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-ruby.yml) |
| `sdk-go` | Go module `github.com/jamescarr/ankusa/packages/sdk-go` (`go.mod`) | `sdk-go-vX.Y.Z`, then `packages/sdk-go/vX.Y.Z` after CI | [`release-go.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-go.yml) |
| `sdk-php` | Packagist package `jamescarr/ankusa` (`composer.json`) | `sdk-php-vX.Y.Z` | [`release-php.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-php.yml) |
| `sdk-elixir` | Hex package `ankusa_sdk` (`mix.exs`) | `sdk-elixir-vX.Y.Z` | [`release.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release.yml) |
| `sdk-java` | Maven Central `io.github.jamescarr:ankusa-sdk` (`build.sbt`) | `sdk-java-vX.Y.Z` | [`release-maven.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-maven.yml) |
| `sdk-clojure` | Clojars `io.github.jamescarr/ankusa-clj` (`deps.edn`, `build.clj`) | `sdk-clojure-vX.Y.Z` | [`release-clojars.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-clojars.yml) |

A Docker package's image name is not written in the release tooling: its
`IMAGE` file holds the Docker Hub repository (one line) — `jamescarr/ankusa`
for `ankusa_server`, `jamescarr/ankusa-gateway` for `ankusa_gateway_server`,
`jamescarr/ankusa-console` for `ankusa_console` — which `pkg_docker_image` in
`.mise/lib/pkg.sh` reads, so `release:verify`,
`docker:build`, `docker:smoke` and `docker.yml` all agree on it.

The npm, PyPI, and crates.io packages are all named `ankusa`, the RubyGems gem
is `ankusa-sdk` because RubyGems' `ankusa` belongs to an unrelated project, the
Elixir SDK publishes as `ankusa_sdk` because Hex's `ankusa` is this repo's
core, the Java SDK publishes under the `io.github.jamescarr` group because
that is the namespace GitHub verifies for this account, and the Clojure SDK
is `ankusa-clj` because the Clojure CLI resolves from Maven Central and
Clojars together, so `ankusa-sdk` in the same group would collide with the Java
SDK's artifact; each one's tag prefix is its directory name, not the package
name, so none can be confused with the Hex core's `ankusa-vX.Y.Z` or with each
other.

## The flow

The same for every kind:

```sh
mise run status                                   # version, last tag, published?, commits since
mise run release:prepare minor ankusa_nats        # patch|minor|major|X.Y.Z, one or more packages
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag ankusa_nats
mise run release:watch ankusa_nats
mise run release:verify ankusa_nats
```

1. **`release:prepare <bump> <pkgs>…`** refuses a dirty tree or a `HEAD` that
   isn't `origin/main`, and refuses a package whose `CHANGELOG.md` has nothing
   under `[Unreleased]`. For each package it sets the version (`@version` in
   `mix.exs`, `[package] version` in `Cargo.toml`, `VERSION` in a gem's
   `lib/**/version.rb`, `const Version` in a Go module's `version.go`,
   `npm version` for npm, or `uv version` for Python),
   opens a dated `## [X.Y.Z]` heading
   under `[Unreleased]`, and points the footer compare links at the new tag.
   It commits all of them on `release/<tag>`, pushes, and opens a PR whose
   body is the release notes. `--no-pr` stops after the local commit.
2. **Merge the PR.** CI runs on it like any other.
3. **`release:tag <pkgs>…`** from the merged `main` runs `release:preflight`
   first: clean tree, `HEAD == origin/main`, a `## [X.Y.Z]` heading, the tag
   free locally and on `origin`, the version not yet on its registry, and the
   package's repo secrets present. Then it pushes one tag per package.
4. The tag triggers the package's workflow. It verifies the tag against the
   version and CHANGELOG rather than trusting it, runs the full test suite
   ([`ci.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/ci.yml)
   via `workflow_call`, so a core tag can't ship something that breaks an
   adapter), publishes, and cuts a GitHub release from the CHANGELOG section
   (`mise run release:notes <pkg> [version]` prints the same text).
5. **`release:watch <pkg>`** follows that run; **`release:verify <pkgs>…`**
   confirms the version is live on its registry.

Nobody runs the long drills locally to release
([`AGENTS.md`](https://github.com/jamescarr/ankusa/blob/main/AGENTS.md#long-drills-run-in-ci-not-here)).
The pre-tag gate is a green `ci.yml` on the commit being tagged. `e2e.yml` (the
kind + Oban end-to-end proof, and the compose fleet drills) runs on every tag
push, and the latest nightly `e2e.yml` and `soak.yml` runs on `main` are read
before tagging, not rerun. Tagging `ankusa` checks the power-loss crash drill
(`scripts/drills/flakey.sh`, [`testing.md`](testing.md#crash-consistency-drill-mise-run-testcrash))
from `release:preflight` by reading the `crash drill (power-loss cut,
device-mapper)` job of `ci.yml`'s push run for `HEAD`: it fails when that run
is missing, red, or skipped the drill (a runner without device-mapper), and then
the drill is a manual step, run on a privileged Docker host before tagging.

### Versions: the Elixir family shares major.minor

`ankusa`, `ankusa_kafka`, `ankusa_nats`, `ankusa_rabbitmq`, `ankusa_redis` and
the server image (`ankusa_server`) share their major.minor: the adapters
depend on core (`{:ankusa, "~> X.Y"}`) and the image bundles all of them, so
the shared number says which ones go together. A core minor or major release
bumps every one of them to the same `X.Y.0` in the same release PR, an adapter
with nothing else to say gets a one-line "version aligned with `ankusa` X.Y"
entry, and the adapters' `{:ankusa, "~> X.Y"}` follows. Patch versions are
each package's own: a fix to one is `X.Y.1` of that one alone.

`ankusa_gateway` (Hex), `ankusa_gateway_postgres` (Hex, which follows
`ankusa_gateway`'s SemVer and requires `{:ankusa_gateway, "~> 0.1"}`) and
`ankusa_gateway_server` (the `jamescarr/ankusa-gateway` image) keep their own
SemVer, starting at `0.1.0`.
`ankusa_gateway` names its core requirement (`{:ankusa, "~> 0.8"}`), which is
what pins a gateway release to the core releases it builds against; the image
bundles the two from this checkout. Neither is tied to `ankusa_server`'s
version.

The SDKs (`sdk-*`) and `async_api_spex` keep independent SemVer. No SDK
depends on any package here: they speak the wire format to a running server,
and their compatibility with a server is the queue message versions each one
accepts (`message.versions` in
[`conformance/features.json`](https://github.com/jamescarr/ankusa/blob/main/conformance/features.json)),
not a shared version number.

### Ordering: core first

Tag `ankusa` **alone** first, and wait for `release:watch ankusa` to finish
green before tagging any adapter. The adapters' `:prod` deps resolve `ankusa`
from Hex, not the path dep, so an adapter tag pushed before core is live
fails at `MIX_ENV=prod mix deps.get`. `release:preflight` enforces this: an
adapter's preflight fails until the core version in the tree is on Hex.
`release:prepare` can still bump core and adapters together in one PR.

`async_api_spex` comes before core: `ankusa` depends on it, and builds under
`:prod` resolve it from Hex, so a core tag pushed before `async_api_spex` is
live fails the same way. Tag `async_api_spex` alone first, wait for
`release:watch async_api_spex`, then continue as above;
`release:preflight` fails a core tag until the `async_api_spex` version in the
tree is on Hex.

`ankusa_gateway` comes before core too (ADR 0006): it depends on nothing here,
and `ankusa` names it as an optional dependency (`{:ankusa_gateway, "~> 0.1",
optional: true}`), so tag `ankusa_gateway` (0.1.0) first, then `ankusa` (0.8.0
or later), then the adapters; `ankusa_gateway_postgres` (whose `mix.exs`
requires the gateway) any time after `ankusa_gateway`. `release:preflight`
fails a Hex package whose `mix.exs`
names `{:ankusa_gateway, "~> …"}` until that version is on Hex. The gateway
image (`ankusa_gateway_server`) has no such constraint: it builds from this
checkout with path dependencies, like the server image.

The server image and the npm, Python, Rust, Ruby, and Go SDKs have no ordering
constraint: the images build from this checkout, and none of the SDKs depends
on anything here. `sdk-elixir` is a Hex package but has no `ankusa` dependency
either, so `release:preflight` skips the core-first check for it (the check
applies only to packages whose `mix.exs` depends on `ankusa`).

## The images

A push to `main` touching `packages/ankusa*/**`, `packages/async_api_spex/**`,
`packages/sdk-elixir/**`, `.dockerignore`, `scripts/ci/docker-packages.sh` or
`docker.yml` publishes the images its diff can change — `jamescarr/ankusa:edge`,
`jamescarr/ankusa-gateway:edge`, `jamescarr/ankusa-console:edge`, each with
`:sha-<short>` — for `linux/amd64` and `linux/arm64`. Pull requests touching
the same paths build and smoke-test the same images without pushing.
`scripts/ci/docker-packages.sh` chooses them from the diff: the console's image
for `packages/ankusa_console/**` and `packages/sdk-elixir/**`, the two node
images for every other `packages/ankusa*/**` and `packages/async_api_spex/**`,
and all three for `.dockerignore`, `docker.yml`, the script itself, or a diff
that cannot be read. `docker.yml`'s `build` and `merge` jobs run a matrix over
the packages: one package on a release tag, the chosen ones on a branch or a
pull request; the image each job builds comes from that package's `IMAGE`
file, never from a name in the workflow.

The tag run builds both architectures natively, runs the package's
`scripts/smoke.sh` against the built image (the same script as
`mise run docker:smoke <pkg>`: `ankusa_server`'s for `jamescarr/ankusa`,
`ankusa_gateway_server`'s for `jamescarr/ankusa-gateway`, `ankusa_console`'s
for `jamescarr/ankusa-console`), and only
then publishes `X.Y.Z`, `X.Y`, `latest` (plus `X` from 1.0 on). A prerelease
version publishes its exact tag only, so nobody can pull `latest` and get an rc.
The same job pushes the package's `README.md` as its Docker Hub
repository description. `release:verify <pkg>` also checks `latest` for a
non-prerelease and that the tag carries both architectures; the image it checks
is the package's `IMAGE`.

```sh
mise run docker:build                          # jamescarr/ankusa:dev
mise run docker:build ankusa_gateway_server    # jamescarr/ankusa-gateway:dev
mise run docker:smoke                          # build and smoke the server image
mise run docker:smoke ankusa_gateway_server    # build and smoke the gateway image
mise run docker:smoke ankusa_console           # build and smoke the console image
```

Both take the package directory under `packages/` (default `ankusa_server`).

The Helm chart ([`deploy/helm/ankusa`](https://github.com/jamescarr/ankusa/tree/main/deploy/helm/ankusa))
runs `jamescarr/ankusa:<appVersion>` unless `image.tag` says otherwise: set its
`appVersion` in `Chart.yaml` to the new `ankusa_server` version in the release PR, and
bump the chart's own `version` when its templates or values changed. Its
claim-check Deployment runs `claimCheck.image`
(`jamescarr/ankusa-gateway:<tag>`); `claimCheck.image.tag` is kept by hand, like
`appVersion` — set it to the new `ankusa_gateway_server` version in the release
PR (0.1.0 is its first, cut from `@version "0.0.0"` by
`mise run release:prepare minor ankusa_gateway_server`), or to an `edge`/`sha-`
tag until that release is published.

### Supply chain: pins, SBOM, provenance, signature

Nothing the image or its pipeline pulls is a moving name. `mise run lint:pins`
(in `mise run check` and the CI `lint` job) fails any GitHub action not pinned
to a 40-character commit SHA, the BuildKit and SBOM-scanner images `docker.yml`
builds with, and any `FROM` or `# syntax=` in a
`packages/*/Dockerfile` (the server, gateway and console images') not pinned
by digest. The tag or version each pin came from is the trailing
comment; bump the SHA and the comment together (the header of
`.mise/tasks/lint/pins` has the commands).

A push to `main` or an image tag then does, in `docker.yml`, for each package in
the matrix:

1. **`build`** pushes each architecture by digest with `provenance: mode=max`
   (SLSA provenance) and an SPDX SBOM from the digest-pinned BuildKit Syft
   scanner, both stored as attestation manifests next to the image.
2. **`merge`** creates the tags, then refuses the index unless
   `docker buildx imagetools inspect … --format '{{json .SBOM}}'` and `.Provenance`
   each have `linux/amd64` and `linux/arm64`; signs the index digest with
   `cosign sign --yes` (keyless: the job's OIDC token, `id-token: write`, is the
   identity); and runs the package's `smoke.sh` against
   `<image>@sha256:<index>`, whose first step is `cosign verify` with the
   identity of this workflow on `main` or that image's tag. A failure leaves the
   job red and no GitHub release.

`mise run docker:smoke [pkg]` builds locally and prints `cosign verify:
skipped` (a local build is unsigned); `SMOKE_COSIGN_IMAGE=jamescarr/ankusa:X.Y.Z
mise run docker:smoke`, or `smoke.sh jamescarr/ankusa@sha256:…`, verifies a
published one (needs `cosign`) — the gateway and console images take the same
two forms with their own names. How a consumer verifies is in each image's README
([`ankusa_server`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_server/README.md#verify-an-image),
[`ankusa_gateway_server`](https://github.com/jamescarr/ankusa/blob/main/packages/ankusa_gateway_server/README.md)).
Each CI package job also uploads `mix hex.audit`'s report as the
`hex-audit-<package>` artifact.

## Secrets

Repository secrets, under Settings → Secrets and variables → Actions.
`release:preflight` checks the ones the package needs before any tag exists.

- **Hex:** `HEX_API_KEY`, a Hex key scoped to `api:write`: generate one from
  the Hex.pm dashboard (Keys).
- **Docker Hub:** `DOCKERHUB_USERNAME`, and `DOCKERHUB_TOKEN`: a Docker Hub
  personal access token with Read & Write.
- **npm:** no repository secret while the repository **variable** `NPM_AUTH`
  (Settings → Secrets and variables → Actions → Variables) is `oidc`, as it
  is: `release-npm.yml` publishes through npm
  [Trusted Publishing](https://docs.npmjs.com/trusted-publishers/) (OIDC).
  The trusted publisher lives on npmjs.com (`ankusa` → Settings → Trusted
  publishing: GitHub Actions, user `jamescarr`, repo `ankusa`, workflow
  `release-npm.yml`, no environment) and must have **`npm publish`** ticked
  under Allowed actions. An entry created after 2026-09-03 allows only `npm
  stage publish` by default, and the job's direct `npm publish` then fails
  with `403 … OIDC permission denied for this action`. Entries can't be
  edited: delete and recreate one. A new entry must complete its first publish
  within 2 days or it expires. With `NPM_AUTH` unset (or any other value) the
  job falls back to an `NPM_TOKEN` secret, a granular token with publish rights
  on `ankusa` that bypasses 2FA; npm is restricting those for direct
  publishing, so treat it as a stopgap.
- **PyPI:** no repository secret — publishing uses
  [Trusted Publishing](https://docs.pypi.org/trusted-publishers/) (OIDC). The
  one-time setup lives on PyPI, not here: see
  [Python SDK (PyPI)](#python-sdk-pypi) below.
- **crates.io:** `CARGO_REGISTRY_TOKEN`, a crates.io API token carrying the
  `publish-new` and `publish-update` scopes, generated at
  <https://crates.io/settings/tokens> (Account Settings → API Tokens). See
  [Rust SDK (crates.io)](#rust-sdk-cratesio) below for why it is a token
  rather than OIDC.
- **RubyGems:** no repository secret — Trusted Publishing (OIDC); see
  [Ruby SDK (RubyGems)](#ruby-sdk-rubygems) below.
- **Go:** no repository secret — the module proxy reads the pushed git tag:
  see [Go module (proxy.golang.org)](#go-module-proxygolangorg) below.
- **Packagist (the PHP SDK):** `SDK_PHP_DEPLOY_KEY`, an SSH deploy key with
  **write access** to the read-only mirror `jamescarr/ankusa-php`;
  `PACKAGIST_USERNAME`, the Packagist account name; and `PACKAGIST_TOKEN`, that
  account's API token. Setup: see [PHP SDK (Packagist)](#php-sdk-packagist)
  below.
- **Maven Central (the Java SDK):** `SONATYPE_USERNAME` and
  `SONATYPE_PASSWORD`, a Central Portal user token's two halves, plus
  `PGP_SECRET` (base64 of the armored secret signing key) and
  `PGP_PASSPHRASE`. The Central Portal has no OIDC trusted publishing, so all
  four are repository secrets. Setup: see
  [Java SDK (Maven Central)](#java-sdk-maven-central) below.
- **Clojars (the Clojure SDK):** `CLOJARS_USERNAME`, the Clojars account that
  owns the group, and `CLOJARS_PASSWORD`, a deploy token for that account (not
  its password). Clojars has no OIDC trusted publishing, so both are
  repository secrets. Setup: see [Clojure SDK (Clojars)](#clojure-sdk-clojars)
  below.

## Python SDK (PyPI)

`sdk-python` publishes as the `ankusa` project on PyPI. There is no token to
store or rotate: [`release-python.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-python.yml)
authenticates with PyPI [Trusted Publishing](https://docs.pypi.org/trusted-publishers/)
(OIDC), so the only setup is on PyPI itself, and the only manual step in the
whole flow.

### One-time PyPI setup

`ankusa` does not exist on PyPI yet, so register a **pending** trusted
publisher: the first successful publish creates the project and binds the
name to this repo. From the PyPI account that will own the package:

1. Sign in at <https://pypi.org/account/login/>. PyPI requires 2FA before you
   can manage publishers.
2. Open <https://pypi.org/manage/account/publishing/> (**Publishing** under
   your account, not the project settings — there is no project yet).
3. Under **Add a new pending publisher**, fill in exactly:

   | Field | Value |
   | --- | --- |
   | PyPI Project Name | `ankusa` |
   | Owner | `jamescarr` |
   | Repository name | `ankusa` |
   | Workflow name | `release-python.yml` |
   | Environment name | `pypi` |

4. Save. Nothing else on PyPI is needed: the `pypi` GitHub environment is
   created on first use, and every later release publishes without further
   PyPI changes.

The project name has to be free, and PyPI names are first-come. Check before
the first tag:

```sh
curl -s -o /dev/null -w '%{http_code}\n' https://pypi.org/pypi/ankusa/json   # 404 = available
```

If it is taken, change `[project] name` in
[`packages/sdk-python/pyproject.toml`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-python/pyproject.toml)
(and this document) before tagging; `release:preflight` and
`release:verify` read that field, so nothing else changes.

Optionally add the `pypi` environment under Settings → Environments first if
you want to gate publishes behind a required reviewer; an environment with no
protection rules behaves like none.

### Release commands

Same flow as every other package ([above](#the-flow)); only the package name
differs. With no ordering constraint against the Hex packages:

```sh
mise run status                            # version, last tag, published?, commits since
mise run release:prepare minor sdk-python  # or patch | major | 0.2.1
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-python
mise run release:watch sdk-python          # the tag run builds and publishes
mise run release:verify sdk-python         # HTTP 200 for the version on PyPI
```

`release:prepare` runs `uv version`, which rewrites both `pyproject.toml` and
`uv.lock` (so the release PR keeps `uv sync --locked` passing);
`release:tag`'s preflight confirms the version is still unpublished on PyPI
and the tag is free; the tag run builds the sdist and wheel with `uv build`,
publishes through the pending publisher, and cuts the GitHub release from the
CHANGELOG section.

## Rust SDK (crates.io)

`sdk-rust` publishes as the `ankusa` crate on crates.io, from
[`release-crates.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-crates.yml),
authenticated with the `CARGO_REGISTRY_TOKEN` repository secret.

### One-time crates.io setup

The crate name has to be free, and crates.io names are first-come. Check
before the first tag:

```sh
curl -s -o /dev/null -w '%{http_code}\n' \
  -A 'ankusa-release (https://github.com/jamescarr/ankusa)' \
  https://crates.io/api/v1/crates/ankusa/0.1.0   # 404 = available
```

The `-A` is not optional: crates.io answers `403` to curl's own user agent.
`pkg_registry_code` in `.mise/lib/pkg.sh` (so `mise run status`,
`release:preflight`, and `release:verify`) sends the same one.

Then create the token at <https://crates.io/settings/tokens> (Account Settings
→ API Tokens) with two scopes. `publish-new` allows publishing a crate name
that does not exist yet, so it is needed for the first release only;
`publish-update` allows a new version of a crate you already own, so it covers
every release after that. Store it as the `CARGO_REGISTRY_TOKEN` secret.

This is a token rather than crates.io
[Trusted Publishing](https://crates.io/docs/trusted-publishing) because a
trusted publisher is configured on the crate's own settings page, so the crate
has to exist before the OIDC flow can be used — which is what the first
token-driven release creates. Switching to it afterwards is three changes, not
one:

1. Register the publisher, on the crate's settings page, for workflow
   `release-crates.yml`.
2. Give the `publish` job `id-token: write`, and add a step that fetches the
   short-lived token —
   [`rust-lang/crates-io-auth-action@v1`](https://github.com/rust-lang/crates-io-auth-action),
   whose `token` output becomes `CARGO_REGISTRY_TOKEN` for the `cargo publish`
   step.
3. Drop `cargo` from `pkg_secrets` in `.mise/lib/pkg.sh`, or
   `release:preflight` fails with "repo secret CARGO_REGISTRY_TOKEN is not
   set".

If the name is taken before the first release, change `[package] name` in
[`packages/sdk-rust/Cargo.toml`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-rust/Cargo.toml)
(and this document) before tagging; the directory and the tag prefix stay
`sdk-rust`.

### Release commands

Same flow as every other package ([above](#the-flow)); only the package name
differs. With no ordering constraint against the Hex packages:

```sh
mise run status                            # version, last tag, published?, commits since
mise run release:prepare minor sdk-rust    # or patch | major | 0.1.0
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-rust
mise run release:watch sdk-rust            # the tag run builds and publishes
mise run release:verify sdk-rust           # HTTP 200 for the version on crates.io
```

`release:prepare` sets `[package] version` in `Cargo.toml` and refreshes
`Cargo.lock` with `cargo update --workspace` (the lock records the crate's own
version, so `--locked` fails without it); `release:tag`'s preflight confirms
the version is still unpublished on crates.io and the tag is free; the tag run
publishes with `cargo publish --locked` on the same Rust toolchain
`.mise/conf.d/sdk-rust.toml` pins for `check:package sdk-rust`, and cuts the
GitHub release from the CHANGELOG section.

## Ruby SDK (RubyGems)

`sdk-ruby` publishes as the `ankusa-sdk` gem on RubyGems (RubyGems' `ankusa`
belongs to an unrelated project). There is no token to store or rotate:
[`release-ruby.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-ruby.yml)
authenticates with RubyGems [Trusted Publishing](https://guides.rubygems.org/trusted-publishing/)
(OIDC), so the only setup is on RubyGems itself, and the only manual step in the
whole flow.

### One-time RubyGems setup

`ankusa-sdk` does not exist on RubyGems yet, so register a **pending** trusted
publisher: the first successful publish creates the gem and binds the name to
this repo. From the RubyGems account that will own the gem:

1. Sign in at <https://rubygems.org/session/new>.
2. Open <https://rubygems.org/profile/oidc/pending_trusted_publishers>
   (**Trusted publishers** under your profile).
3. Under **Pending trusted publishers**, fill in exactly:

   | Field | Value |
   | --- | --- |
   | Gem name | `ankusa-sdk` |
   | Repository owner | `jamescarr` |
   | Repository name | `ankusa` |
   | Workflow filename | `release-ruby.yml` |
   | Environment | `rubygems` |

   Leave the Workflow Repository fields blank.

4. Save. Nothing else on RubyGems is needed: the `rubygems` GitHub environment
   is created on first use, and every later release publishes without further
   RubyGems changes.

The gem name has to be free, and RubyGems names are first-come. Check before
the first tag:

```sh
curl -s -o /dev/null -w '%{http_code}\n' https://rubygems.org/api/v1/gems/ankusa-sdk.json   # 404 = available
```

If it is taken, change `spec.name` in
[`packages/sdk-ruby/ankusa-sdk.gemspec`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-ruby/ankusa-sdk.gemspec)
(and this document) before tagging; `release:preflight` and `release:verify`
read that field, so nothing else changes.

Optionally add the `rubygems` environment under Settings → Environments first if
you want to gate publishes behind a required reviewer; an environment with no
protection rules behaves like none.

### Release commands

Same flow as every other package ([above](#the-flow)); only the package name
differs. With no ordering constraint against the Hex packages:

```sh
mise run status                             # version, last tag, published?, commits since
mise run release:prepare minor sdk-ruby     # or patch | major | 0.2.1
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-ruby
mise run release:watch sdk-ruby             # the tag run builds and publishes
mise run release:verify sdk-ruby            # HTTP 200 for the version on RubyGems
```

`release:prepare` rewrites `lib/ankusa/sdk/version.rb` (through
[`.mise/lib/release.exs`](https://github.com/jamescarr/ankusa/blob/main/.mise/lib/release.exs))
and runs `bundle lock`, so the release PR keeps the frozen `bundle install` in
CI passing; `release:tag`'s preflight confirms the version is still unpublished
on RubyGems and the tag is free; the tag run builds the gem with `gem build`,
pushes it through the trusted publisher, and cuts the GitHub release from the
CHANGELOG section.

## Go module (proxy.golang.org)

`sdk-go` publishes as the Go module
`github.com/jamescarr/ankusa/packages/sdk-go` (package name `ankusa`), with no
token to store: the module proxy reads the pushed git tag. A module in a
subdirectory needs a *second* tag, `packages/sdk-go/vX.Y.Z` — that is the one
`go get` resolves, while `sdk-go-vX.Y.Z` is the repo convention. `release-go.yml`
pushes the module tag only after the full test suite passes, because a proxy
and checksum-database version is immutable: it must never point at a commit CI
has not run on. The workflow then waits for the proxy to serve the version,
which is also what lists the module on pkg.go.dev.

Same flow as every other package ([above](#the-flow)); only the package name
differs:

```sh
mise run status                            # version, last tag, published?, commits since
mise run release:prepare minor sdk-go      # or patch | major | 0.1.0
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-go                # pushes sdk-go-vX.Y.Z
mise run release:watch sdk-go              # the tag run pushes packages/sdk-go/vX.Y.Z
mise run release:verify sdk-go             # HTTP 200 for the version on the proxy
```

`release:prepare` rewrites the `const Version` line in
[`packages/sdk-go/version.go`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-go/version.go);
`release:tag`'s preflight also refuses a run whose
`packages/sdk-go/vX.Y.Z` module tag already exists on `origin`, and
`release:verify` asks `proxy.golang.org` for the version.

Two steps treat Go differently from the other kinds. Preflight does not ask the
proxy about the version, because a request made before the module tag exists
caches a miss there for up to about 30 minutes (the mirror does not re-check on
every request) — exactly the state a release starts in. It checks the module
tag on `origin` instead, which is the same fact, and `release-go.yml` waits up
to 40 minutes for the proxy to serve the version. `release:verify` does ask the
proxy, but only after that wait has passed.

The repository has to be public for the proxy to fetch it. If it is private,
the module tag is still pushed, but consumers need
`GOPRIVATE=github.com/jamescarr/ankusa` and pkg.go.dev never lists the module.

## PHP SDK (Packagist)

`sdk-php` publishes as the `jamescarr/ankusa` package on
[Packagist](https://packagist.org/), which installs it with
`composer require jamescarr/ankusa`. Packagist reads `composer.json` at the
root of a repository, so it cannot be pointed at this monorepo —
[`release-php.yml`](https://github.com/jamescarr/ankusa/blob/main/.github/workflows/release-php.yml)
pushes the package to the **read-only split mirror**
[`jamescarr/ankusa-php`](https://github.com/jamescarr/ankusa-php) (tagged
`vX.Y.Z` there; the monorepo tag stays `sdk-php-vX.Y.Z`) and then asks
Packagist to re-crawl it. Development happens in `packages/sdk-php` only;
anything committed to the mirror is overwritten by the next release.

### One-time Packagist setup

Needed once, before the first `release:tag sdk-php`.

1. Create the public repository `jamescarr/ankusa-php` ("Read-only mirror of
   packages/sdk-php in jamescarr/ankusa"). Disable Issues, Wiki and Projects:
   every question about the code belongs in the main repo.
2. Give the release workflow write access to it:

   ```sh
   ssh-keygen -t ed25519 -N '' -C ankusa-php-mirror -f ankusa-php-deploy
   ```

   Add `ankusa-php-deploy.pub` as a **deploy key with write access** on
   `jamescarr/ankusa-php`, then store the private half on this repo and delete
   both files:

   ```sh
   gh secret set SDK_PHP_DEPLOY_KEY < ankusa-php-deploy
   rm ankusa-php-deploy ankusa-php-deploy.pub
   ```

3. Seed the mirror, so Packagist has something to import:

   ```sh
   git clone git@github.com:jamescarr/ankusa-php.git /tmp/ankusa-php
   cp -R packages/sdk-php/. /tmp/ankusa-php/
   (cd /tmp/ankusa-php && git add -A && git commit -m 'Seed from jamescarr/ankusa' && git push origin HEAD:main)
   ```

4. Submit <https://github.com/jamescarr/ankusa-php> at
   <https://packagist.org/packages/submit>. The package name comes from its
   `composer.json` (`jamescarr/ankusa`), and Packagist verifies the repository
   by reading that file.
5. From Packagist → Profile → API token, set the two remaining secrets:

   ```sh
   gh secret set PACKAGIST_USERNAME   # the Packagist account name
   gh secret set PACKAGIST_TOKEN      # the API token
   ```

   Use the account's **Safe** API token; if the `update-package` call in the
   workflow answers `403`, use the main API token instead.

Check the name is free before the first tag (Packagist names are
first-come):

```sh
curl -s -o /dev/null -w '%{http_code}\n' https://repo.packagist.org/p2/jamescarr/ankusa.json   # 404 = available
```

If `jamescarr/ankusa` is taken, change `name` in
[`packages/sdk-php/composer.json`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-php/composer.json)
(and this document) before tagging: `release:preflight`, `release:verify` and
the publish job all read that field, so nothing else changes.

### Release commands

Same flow as every other package ([above](#the-flow)); only the package name
differs. With no ordering constraint against the Hex packages:

```sh
mise run status                          # version, last tag, published?, commits since
mise run release:prepare minor sdk-php   # or patch | major | 0.2.1
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-php
mise run release:watch sdk-php           # the tag run pushes the mirror and updates Packagist
mise run release:verify sdk-php          # HTTP 200 for the version on Packagist
```

`release:prepare` rewrites `public const string VERSION` in
[`src/Version.php`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-php/src/Version.php)
(Composer locks don't record the root version, so nothing else needs
rewriting); `release:tag`'s preflight confirms the version is still
unpublished on Packagist and the tag is free; the tag run pushes the mirror,
triggers a Packagist update, polls `repo.packagist.org` until the version
appears, and cuts the GitHub release from the CHANGELOG section. Because
Packagist installs from the mirror's GitHub zipball, the archive carries
whatever `packages/sdk-php/.gitattributes` does *not* mark `export-ignore` —
tests and dev configs stay out of what users download.

## Elixir SDK (Hex)

`sdk-elixir` publishes as the `ankusa_sdk` package on Hex (Hex's `ankusa` is
this repo's core), from
[`packages/sdk-elixir/mix.exs`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-elixir/mix.exs),
using the same `HEX_API_KEY` secret as the core packages. It has **no ordering
constraint** against them: the SDK is a pure HTTP client and does not depend on
`ankusa` at all, so `release:preflight` does not wait for core to be live (and
its registry lookup reads the app name from `mix.exs`, since the Hex name and
the directory name differ).

The flow is the same as every other package ([above](#the-flow)):

```sh
mise run status                            # version, last tag, published?, commits since
mise run release:prepare minor sdk-elixir  # or patch | major | 0.4.0
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-elixir
mise run release:watch sdk-elixir          # the tag run builds and publishes to Hex
mise run release:verify sdk-elixir         # HTTP 200 for the version on hex.pm
```

`release:prepare` rewrites `@version` in `mix.exs`; `release:tag`'s preflight
confirms the tag is free and `ankusa_sdk` `@version` is still unpublished; the
tag run checks the tag against `mix.exs`, waits for the full CI suite, then
publishes with `MIX_ENV=prod mix hex.publish` and cuts the GitHub release from
the CHANGELOG section. `mix.lock` is committed so CI's
`mix deps.get --check-locked` gate pins CI to known versions, but it is not in
the package's `files`: Hex consumers resolve `req ~> 0.7` and `plug ~> 1.18`
themselves. Because the SDK has no `ankusa` dependency, the publish job's
`MIX_ENV=prod mix deps.get` resolves everything from Hex, with no core-first
wait.

## Java SDK (Maven Central)

`sdk-java` publishes as `io.github.jamescarr:ankusa-sdk` on Maven Central, from
[`packages/sdk-java/build.sbt`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-java/build.sbt),
whose `organization`, `name` and `version` are the coordinates — `pkg_version`
and `pkg_registry_code` read them with `sed` and
`release:prepare` rewrites `version`, exactly as they do for the other kinds.
The jar is built on JDK 25 but is Java 17 bytecode and Java 17 API
(`javacOptions` pins `--release 17`), carries
`Automatic-Module-Name: io.github.jamescarr.ankusa` in its manifest — sbt has no
JPMS descriptor support, so there is no `module-info.java` — and has no
`_3` suffix or Scala dependency (`crossPaths := false`,
`autoScalaLibrary := false`), which `mise run check:package sdk-java` asserts
along with the staged bundle's shape.

Publishing goes through the [Central
Portal](https://central.sonatype.com/), using sbt 2's built-in staging:
`publishSigned` stages the jar, sources, javadoc, POM and CycloneDX SBOM, each
with an armored `.asc` beside them, in
`packages/sdk-java/target/sona-staging`, and `sonaRelease` uploads that bundle
and waits for the portal to validate it. `mise run check:package sdk-java` runs
the unsigned `publish` and then checks the staged bundle, so the shape the
release signs is the shape CI gated on — including the SBOM, which sbt-sbom
attaches as the `cyclonedx` classifier artifact without any build.sbt setting.

Needed once, before the first `release:tag sdk-java`, all by the repository
owner:

1. Sign in to <https://central.sonatype.com/> with GitHub. That verifies
   `io.github.jamescarr` for the account, so no DNS TXT record is needed for
   this group id.
2. Generate a user token (Account → Generate User Token) and store its halves as
   the `SONATYPE_USERNAME` and `SONATYPE_PASSWORD` repository secrets. sbt 2
   reads both names out of the environment and appends them as a credential for
   `central.sonatype.com`; there is nothing to write to `~/.sbt`.
3. Create a PGP key pair, publish its public half to
   `keyserver.ubuntu.com`, and store the base64 of the armored secret key as
   `PGP_SECRET` and its passphrase as `PGP_PASSPHRASE`:

   ```sh
   gpg --quick-generate-key 'jamescarr <james.r.carr@gmail.com>' rsa4096 sign never
   gpg --keyserver keyserver.ubuntu.com --send-keys <key id>
   gpg --export-secret-keys --armor <key id> | base64 | tr -d '\n' | gh secret set PGP_SECRET
   ```

The flow is the same as every other package ([above](#the-flow)):

```sh
mise run status                            # version, last tag, published?, commits since
mise run release:prepare minor sdk-java    # or patch | major | 0.3.0
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-java
mise run release:watch sdk-java            # the tag run signs, uploads, and waits for repo1
mise run release:verify sdk-java           # HTTP 200 for the POM on repo1.maven.org
```

`release:verify` reads the POM at
`https://repo1.maven.org/maven2/io/github/jamescarr/ankusa-sdk/<version>/ankusa-sdk-<version>.pom`,
so it confirms the portal's publish reached the CDN, not just that the portal
accepted the bundle. The release workflow runs the same check in a loop for up
to an hour: the portal answers `PUBLISHED` before repo1 serves the POM.
`sonaRelease` cannot be exercised locally without the real token, so
`release-maven.yml` is only exercised by an actual tag.

## Clojure SDK (Clojars)

`sdk-clojure` publishes as `io.github.jamescarr/ankusa-clj` on Clojars, from
[`packages/sdk-clojure/build.clj`](https://github.com/jamescarr/ankusa/blob/main/packages/sdk-clojure/build.clj),
whose column-0 `(def lib '...)` and `(def version "...")` forms are the
coordinates — `pkg_version` and `pkg_registry_code` read them with `sed` and
`release:prepare` rewrites `version`, exactly as they do for the other kinds.
The artifact is `ankusa-clj`, not `ankusa-sdk`: the Clojure CLI resolves from
Maven Central and Clojars together, and Central already has
`io.github.jamescarr:ankusa-sdk` for the Java SDK.

The jar is built by tools.build (`clojure -T:build jar`) and holds only
`ankusa/sdk/**` sources plus `META-INF`; its POM lists `org.clojure/clojure` and
`org.clojure/data.json` and no build or test tool. `mise run check:package
sdk-clojure` builds it and asserts both, so the shape the release uploads is the
shape CI gated on. The `format`, `lint`, and `test` tools are `deps.edn`
aliases (cljfmt, clj-kondo, the Cognitect test runner); mise has no entries for
them.

Publishing is `clojure -T:build deploy`, which uploads the jar `jar` already
built with deps-deploy and never rebuilds, so the jar the workflow attested is
the jar Clojars serves.

Needed once, before the first `release:tag sdk-clojure`, all by the repository
owner:

1. Create a Clojars account and verify the `io.github.jamescarr` group through
   GitHub (<https://clojars.org/verify/group>). That is what lets the account
   deploy under the group.
2. Generate a deploy token (Dashboard → Deploy Tokens) and store the account
   name as the `CLOJARS_USERNAME` repository secret and the token as
   `CLOJARS_PASSWORD`. deps-deploy reads both names out of the environment.

The flow is the same as every other package ([above](#the-flow)):

```sh
mise run status                              # version, last tag, published?, commits since
mise run release:prepare minor sdk-clojure   # or patch | major | 0.3.0
# review and merge the PR it opens, then:
git switch main && git pull
mise run release:tag sdk-clojure
mise run release:watch sdk-clojure           # the tag run builds, uploads, and waits for Clojars
mise run release:verify sdk-clojure          # HTTP 200 for the POM on repo.clojars.org
```

`release:verify` reads the POM at
`https://repo.clojars.org/io/github/jamescarr/ankusa-clj/<version>/ankusa-clj-<version>.pom`.
`clojure -T:build deploy` cannot be exercised locally without the real token,
so `release-clojars.yml` is only exercised by an actual tag.
