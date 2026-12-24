# ankusa_kafka

Kafka sink adapter for the Ankusa webhook ingestion framework.

This package exists so `ankusa` core stays free of the `:brod` dependency (and
the `crc32cer` NIF it pulls in). Only deployments that opt into a Kafka sink
need this package.

## Installation

```elixir
def deps do
  [
    {:ankusa, "~> 0.8"},
    {:ankusa_kafka, "~> 0.8"}
  ]
end
```

## Usage

See `Ankusa.Sink.Kafka` moduledoc for configuration and semantics.

```elixir
config :ankusa,
  sources: %{
    "orders" => [
      sinks: [
        {Ankusa.Sink.Kafka,
         brokers: ["localhost:9092"],
         topic: "ankusa.events"}
      ]
    ]
  }
```

![Dispatch encodes the hook, hands value, key and headers to one brod client and produces with acks=all to a topic it never creates; the delivery counts only once every in-sync replica has the record, and permanent produce errors dead-letter at once.](https://raw.githubusercontent.com/jamescarr/ankusa/main/docs/diagrams/sink-kafka.png)

Sinks belong to a source. `Ankusa.Config.new/1` takes the same `sources` for a
non-default instance.

`topic` (and `key`) may be per hook: a function of the `Ankusa.Envelope`, or a
`{{ var }}` template that a YAML or API-managed source can state, such as
`topic: "events.{{ event_type ?? other }}"` (`tenant`, `source`, `id`,
`event_type` and `header.<name>` are the variables; see
`Ankusa.Sink.Template`). The sink never creates a topic, so every topic a
template can render must already exist; a hook whose variable has no value and
no fallback is dead-lettered as permanent (`{:template_missing, var}`).

## The intake log of `wal.type: dual`

`Ankusa.Intake.Kafka` is the adapter of the dual-commit intake log
([ADR 0002](https://github.com/jamescarr/ankusa/blob/main/docs/adr/0002-dual-commit-intake-log.md)): a hook is acked only after it is fsynced on the node
**and** confirmed in a replicated topic, so a lost host loses nothing.

![Under wal.type: dual the writer runs a synced local write and an acks=all Kafka publish in parallel and the provider gets 201 only when both confirm; an open breaker refuses with 503 intake_unavailable, the reconciler completes half-persisted hooks, and recovery replays the log.](https://raw.githubusercontent.com/jamescarr/ankusa/main/docs/diagrams/dual-intake.png)

```elixir
config =
  Ankusa.Config.new(
    wal: :dual,
    intake: %{
      type: :kafka,
      node_id: "ankusa-a",
      options: [brokers: ["kafka-1:9092", "kafka-2:9092", "kafka-3:9092"]]
    },
    backup: %{
      enabled: true,
      max_age_ms: 300_000,
      blob_store: {Ankusa.Gateway.BlobStore.S3, bucket: "backups"}
    }
  )

{:ok, _pid} = Ankusa.Instance.start_link(config)
```

The autostarted default instance reads only `:autostart`, `:port`,
`:data_dir`, `:roles` and `:sources` from application env; everything else
takes effect through `Ankusa.Config.new/1` and `Ankusa.Instance`.

The topic (`ankusa.intake.<fleet>`) is the operator's, and the adapter never
creates one. `verify/1` refuses it at boot unless it has replication factor 3 or
more, `min.insync.replicas` 2 or more, `unclean.leader.election.enable=false`, a
`retention.ms` of at least twice `backup.max_age_ms` and a `max.message.bytes` of
at least `intake.max_record_bytes`:

```sh
kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic ankusa.intake.default \
  --partitions 3 --replication-factor 3 --config min.insync.replicas=2 \
  --config unclean.leader.election.enable=false --config retention.ms=3600000 \
  --config max.message.bytes=11000000
```

See [`docs/deployment.md`](https://github.com/jamescarr/ankusa/blob/main/docs/deployment.md#host-loss-and-the-intake-log) for sizing, the replacement
procedure and `recover`.

## Testing

The compose file has two clusters: a single Redpanda broker (the sink's tests) and
a three-broker KRaft cluster (the intake adapter's tests, which stop and restart
brokers with `docker compose`, so they need the docker CLI):

```sh
docker compose up -d --wait
mix test
docker compose down -v
```

`mix run bench/partition_bench.exs` measures what one partition of that cluster
carries at the plan's per-node rate.
