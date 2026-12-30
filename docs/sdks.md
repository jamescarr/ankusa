# SDKs and API reference

This site documents the core system: the receiver, its configuration,
delivery, storage and operations. The API reference of an SDK is published
with its package, where that language looks for documentation, and is not
repeated here.

What every SDK implements is the same in each language: decoding a queue
message ([`delivery.md`](delivery.md)), redeeming a claim for a large body
([`claim-check.md`](claim-check.md#redeem-a-claim)), and verifying a signed
HTTP delivery ([`integrations.md`](integrations.md#signed-deliveries)). The
vectors each SDK must pass are in
[`conformance/`](https://github.com/jamescarr/ankusa/tree/main/conformance).

## Client SDKs

| Language | Package | Reference | Source |
| --- | --- | --- | --- |
| TypeScript | npm [`ankusa`](https://www.npmjs.com/package/ankusa) | [npmjs.com](https://www.npmjs.com/package/ankusa) | [`packages/sdk-typescript`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-typescript) |
| Python | PyPI [`ankusa`](https://pypi.org/project/ankusa/) | [pypi.org](https://pypi.org/project/ankusa/) | [`packages/sdk-python`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-python) |
| Rust | crates.io [`ankusa`](https://crates.io/crates/ankusa) | [docs.rs](https://docs.rs/ankusa) | [`packages/sdk-rust`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-rust) |
| Ruby | RubyGems [`ankusa-sdk`](https://rubygems.org/gems/ankusa-sdk) | [rubygems.org](https://rubygems.org/gems/ankusa-sdk) | [`packages/sdk-ruby`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-ruby) |
| Go | module `github.com/jamescarr/ankusa/packages/sdk-go` | [pkg.go.dev](https://pkg.go.dev/github.com/jamescarr/ankusa/packages/sdk-go) | [`packages/sdk-go`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-go) |
| PHP | Packagist [`jamescarr/ankusa`](https://packagist.org/packages/jamescarr/ankusa) | [packagist.org](https://packagist.org/packages/jamescarr/ankusa) | [`packages/sdk-php`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-php) |
| Elixir | Hex [`ankusa_sdk`](https://hex.pm/packages/ankusa_sdk) | [HexDocs](https://hexdocs.pm/ankusa_sdk) | [`packages/sdk-elixir`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-elixir) |
| Java | Maven Central [`io.github.jamescarr:ankusa-sdk`](https://central.sonatype.com/artifact/io.github.jamescarr/ankusa-sdk) | [javadoc.io](https://javadoc.io/doc/io.github.jamescarr/ankusa-sdk) | [`packages/sdk-java`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-java) |
| Clojure | Clojars [`io.github.jamescarr/ankusa-clj`](https://clojars.org/io.github.jamescarr/ankusa-clj) | [cljdoc](https://cljdoc.org/d/io.github.jamescarr/ankusa-clj) | [`packages/sdk-clojure`](https://github.com/jamescarr/ankusa/tree/main/packages/sdk-clojure) |

## Elixir packages

Module docs, callback signatures and options are on HexDocs. Embedding the
library in your own application starts at [`elixir.md`](elixir.md).

| Package | What it is | Module docs |
| --- | --- | --- |
| `ankusa` | the core: edge, store, dispatch, the built-in sinks | [hexdocs.pm/ankusa](https://hexdocs.pm/ankusa) |
| `ankusa_rabbitmq` | the RabbitMQ sink | [hexdocs.pm/ankusa_rabbitmq](https://hexdocs.pm/ankusa_rabbitmq) |
| `ankusa_kafka` | the Kafka sink, and the intake log of `wal.type: dual` | [hexdocs.pm/ankusa_kafka](https://hexdocs.pm/ankusa_kafka) |
| `ankusa_nats` | the NATS JetStream sink | [hexdocs.pm/ankusa_nats](https://hexdocs.pm/ankusa_nats) |
| `ankusa_redis` | the Redis route store and pub/sub sink | [hexdocs.pm/ankusa_redis](https://hexdocs.pm/ankusa_redis) |
| `ankusa_gateway` | the claim-check gateway library | [source](https://github.com/jamescarr/ankusa/tree/main/packages/ankusa_gateway) |
| `ankusa_gateway_postgres` | the gateway's Postgres permission source | [source](https://github.com/jamescarr/ankusa/tree/main/packages/ankusa_gateway_postgres) |
| `async_api_spex` | the AsyncAPI 3.0 library core builds its document with | [hexdocs.pm/async_api_spex](https://hexdocs.pm/async_api_spex) |

## Images and the chart

| Artifact | Where |
| --- | --- |
| `jamescarr/ankusa` | [Docker Hub](https://hub.docker.com/r/jamescarr/ankusa): core and every adapter, configured in YAML ([`configuration.md`](configuration.md)) |
| `jamescarr/ankusa-gateway` | [Docker Hub](https://hub.docker.com/r/jamescarr/ankusa-gateway): the claim-check gateway on its own ([`claim-check.md`](claim-check.md)) |
| `jamescarr/ankusa-console` | [Docker Hub](https://hub.docker.com/r/jamescarr/ankusa-console): the web console that operates a fleet over the nodes' APIs and lifecycle events ([`console.md`](console.md)) |
| Helm chart | [`deploy/helm/ankusa`](https://github.com/jamescarr/ankusa/tree/main/deploy/helm/ankusa) ([`deployment.md`](deployment.md#kubernetes-the-helm-chart)) |
