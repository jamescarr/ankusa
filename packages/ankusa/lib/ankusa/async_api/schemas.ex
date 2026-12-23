defmodule Ankusa.AsyncApi.SinkMessage do
  @moduledoc """
  The JSON body every queue-style sink publishes: `Ankusa.Sink.Message` version 1,
  as an AsyncAPI schema. Declared once; `Ankusa.AsyncApi` refers to it from every
  message.
  """

  use AsyncApiSpex.Schema,
    name: "SinkMessageV1",
    schema: %{
      "type" => "object",
      "description" =>
        "One delivered hook. A body of at most `inline_max_bytes` (default 64 KiB) rides " <>
          "inline as `body_base64`; a larger one is stored in the claim check and the message " <>
          "carries its reference as `claim` plus the lowercase hex `sha256` to check the " <>
          "redeemed bytes against. `v` is the wire format's major version: the producer writes " <>
          "`v: 1`, every SDK accepts 1 through 2 (`v: 2` is `v: 1` plus additive fields), and a " <>
          "field that changes meaning or disappears needs a new `v`. Adding a field keeps `v`, " <>
          "so consumers must ignore keys they do not know.",
      "required" => [
        "v",
        "id",
        "source_id",
        "received_at",
        "size",
        "sha256",
        "dedupe_key",
        "replay_id",
        "idempotency_key",
        "verification",
        "headers"
      ],
      "properties" => %{
        "v" => %{"const" => 1, "description" => "Wire format version."},
        "id" => %{
          "type" => "string",
          "description" =>
            "The hook's id (a UUIDv7). Delivery is at-least-once: dedupe on `idempotency_key`."
        },
        "source_id" => %{"type" => "string"},
        "tenant_id" => %{"type" => ["string", "null"]},
        "received_at" => %{
          "type" => "integer",
          "description" => "When Ankusa accepted the hook, Unix milliseconds."
        },
        "content_type" => %{
          "type" => ["string", "null"],
          "description" => "The content type the provider sent the hook with, not this message's."
        },
        "size" => %{
          "type" => "integer",
          "minimum" => 0,
          "description" => "Bytes in the hook body."
        },
        "dedupe_key" => %{
          "type" => ["string", "null"],
          "description" =>
            "The provider event key extracted at ingest, or `null`. Null does not mean no key: " <>
              "check whether the source is configured with one."
        },
        "event_type" => %{
          "type" => ["string", "null"],
          "description" =>
            "The provider's event name, read as the source's event_type says; null when the " <>
              "source has none or the hook carries none."
        },
        "replay_id" => %{
          "type" => ["string", "null"],
          "description" => "The replay job id when this delivery is a replay, else `null`."
        },
        "idempotency_key" => %{
          "type" => "string",
          "description" =>
            "The tenant-scoped key a consumer dedupes on: `tenant:source_id:dedupe_key` when a " <>
              "dedupe key was extracted, else `id`. Read this; do not rebuild it."
        },
        "verification" => %{
          "type" => "object",
          "required" => ["status", "flagged"],
          "properties" => %{
            "status" => %{"enum" => ["ok", "failed", "skipped"]},
            "flagged" => %{"type" => "boolean"}
          },
          "description" =>
            "How the hook was verified at ingest. `flagged: true` means the signature check " <>
              "failed and the source's `on_verify_failure: accept_flag` let it through: treat " <>
              "the hook, and the tenant it names, as unverified. `skipped` is a hook nothing " <>
              "checked: a source with no verifier, or a lifecycle event."
        },
        "traceparent" => %{
          "type" => ["string", "null"],
          "pattern" => "^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$",
          "description" =>
            "The hook's W3C `traceparent`: the provider's own, or the id of Ankusa's ingest " <>
              "span when tracing is enabled. Continue the trace from it. `null` when the hook " <>
              "carries none."
        },
        "tracestate" => %{
          "type" => ["string", "null"],
          "description" => "The W3C `tracestate` that travels with `traceparent`, else `null`."
        },
        "instance" => %{
          "type" => ["string", "null"],
          "description" =>
            "The name of the Ankusa instance that published the message, else `null`."
        },
        "region" => %{
          "type" => ["string", "null"],
          "description" =>
            "The region the publishing instance is configured with (`region`, YAML " <>
              "`node.region`), else `null`."
        },
        "headers" => %{
          "type" => "object",
          "description" =>
            "Forwarded provider request headers, lowercased; repeated names joined with `, `. " <>
              "`{}` when the source forwards none."
        },
        "body_base64" => %{
          "type" => "string",
          "contentEncoding" => "base64",
          "description" =>
            "The hook body, verbatim. Present when the body is small enough to inline."
        },
        "claim" => %{
          "type" => "string",
          "pattern" => "^urn:ankusa:claim:v[12]:[A-Za-z0-9_-]{1,64}:.+$",
          "description" => "Claim-check reference to the body, redeemable at the claim-check API."
        },
        "sha256" => %{
          "type" => "string",
          "pattern" => "^[0-9a-f]{64}$",
          "description" => "Hex SHA-256 of the body, on every message."
        },
        "dead_letter" => %{
          "type" => "object",
          "required" => ["sink", "error_class", "reason", "attempts", "dead_lettered_at"],
          "properties" => %{
            "sink" => %{
              "type" => "integer",
              "minimum" => 0,
              "description" => "The index of the sink in its source's list, as `GET /v1/dlq`."
            },
            "error_class" => %{
              "type" => ["string", "null"],
              "enum" => ["permanent", "throttled", "transient", nil],
              "description" =>
                "Why the delivery died; null for a row written before rows had one."
            },
            "reason" => %{
              "type" => "string",
              "description" =>
                "The row's error text, as `GET /v1/dlq` returns it, cut to 1 024 bytes on a " <>
                  "character boundary."
            },
            "attempts" => %{"type" => "integer", "minimum" => 0},
            "dead_lettered_at" => %{
              "type" => "integer",
              "description" => "When the delivery died, Unix milliseconds."
            }
          },
          "description" =>
            "Present only on a dead letter: the hook published because its delivery to `sink` " <>
              "died. One hook can die for two sinks, so dedupe dead letters on " <>
              "`idempotency_key` and `dead_letter.sink`."
        }
      },
      "oneOf" => [
        %{"required" => ["body_base64"]},
        %{"required" => ["claim"]}
      ]
    }
end

defmodule Ankusa.AsyncApi.SinkMessageHeaders do
  @moduledoc """
  The application headers a sink with transport headers carries beside a
  `SinkMessageV1` body: Kafka record headers, NATS headers, and the message
  attributes of SQS and Google Pub/Sub. They are `Ankusa.Sink.Message.headers/2`
  (Kafka, NATS) or `Ankusa.Sink.Message.attributes/2` (SQS, Pub/Sub), which
  differ in one name: `ankusa_tenant_id` is `""` on Kafka and NATS and absent on
  SQS and Pub/Sub (both refuse an empty value), so it is not required, and a
  consumer reads the tenant from the message body's `tenant_id` when the
  header is missing. Redis carries none; RabbitMQ sends only
  `ankusa_idempotency_key` and the optional dedupe, replay, ordering and event type keys as
  AMQP headers, which this schema does not describe for it. The document's
  description of each channel (`Ankusa.AsyncApi`) says which set it carries.
  """

  use AsyncApiSpex.Schema,
    name: "SinkMessageHeadersV1",
    schema: %{
      "type" => "object",
      "required" => [
        "ankusa_id",
        "ankusa_source_id",
        "ankusa_message_version",
        "ankusa_idempotency_key",
        "content_type"
      ],
      "properties" => %{
        "ankusa_id" => %{"type" => "string", "description" => "Same as the body's `id`."},
        "ankusa_source_id" => %{"type" => "string"},
        "ankusa_tenant_id" => %{
          "type" => "string",
          "description" =>
            "The tenant. Absent when the hook has none on SQS and Pub/Sub (their attributes " <>
              "cannot be empty); the empty string on Kafka and NATS. The message body's " <>
              "`tenant_id` is the same value, or null."
        },
        "ankusa_message_version" => %{"const" => "1"},
        "content_type" => %{"const" => "application/json"},
        "ankusa_idempotency_key" => %{
          "type" => "string",
          "description" => "Same value as the message's `idempotency_key`."
        },
        "ankusa_dedupe_key" => %{
          "type" => "string",
          "description" => "The provider event key, when the hook carries one."
        },
        "ankusa_replay_id" => %{
          "type" => "string",
          "description" => "The replay job id, when this delivery is a replay."
        },
        "ankusa_ordering_key" => %{
          "type" => "string",
          "description" => "The lane's key, on a hook of an ordered sink (ordering lanes)."
        },
        "ankusa_event_type" => %{
          "type" => "string",
          "description" => "The hook's event type, when the source reads one."
        },
        "traceparent" => %{
          "type" => "string",
          "description" => "Same value as the message's `traceparent`, when the hook has one."
        },
        "tracestate" => %{
          "type" => "string",
          "description" => "Same value as the message's `tracestate`, when the hook has one."
        },
        "Nats-Msg-Id" => %{
          "type" => "string",
          "description" =>
            "NATS only: `id`, or `id:replay:<replay_id>` on a replay, so JetStream's " <>
              "duplicate window collapses lost-ack retries of one delivery."
        }
      }
    }
end

defmodule Ankusa.AsyncApi.LifecycleEvent do
  @moduledoc """
  A lifecycle event (`Ankusa.Lifecycle`): a CloudEvents 1.0 structured-mode
  event. It is the decoded `body_base64` of a lifecycle channel's `SinkMessageV1`.
  """

  use AsyncApiSpex.Schema,
    name: "LifecycleEventV1",
    schema: %{
      "type" => "object",
      "description" =>
        "A webhook endpoint (source) or route was created, updated, or deleted, or a " <>
          "whole tenant was erased (`io.ankusa.tenant.deleted`, after the `deleted` event of each " <>
          "of its sources and routes), or a tenant was suspended or resumed " <>
          "(`io.ankusa.tenant.suspended`, `io.ankusa.tenant.resumed`, ordered by `revision`) or " <>
          "crossed a threshold of its quota or hold share (`io.ankusa.tenant.quota_warning`, " <>
          "`io.ankusa.tenant.quota_exceeded`, `io.ankusa.tenant.hold_full`; a receiver dedupes " <>
          "the two quota events on `subject`, `type` and `data.counted_since`). " <>
          "`data` is the entity as the admin API shows it, secrets " <>
          "redacted, as the change left it; for a deletion, as it was the moment before; for " <>
          "a tenant erase, just `{\"tenant\": <id>}`. Delivery is at least once and " <>
          "in commit order: `id` is derived from the change, so the same event always has " <>
          "the same id, and `revision` lets a consumer ignore a stale update. A store restored " <>
          "from a backup announces itself first with `io.ankusa.instance.restored` (`data`: " <>
          "`incarnation`, `restored_sequence`): `sequence` and `revision` restart after " <>
          "`restored_sequence`, so a consumer that tracks their highest values resets them " <>
          "for the instance.",
      "required" => [
        "specversion",
        "id",
        "source",
        "type",
        "subject",
        "time",
        "datacontenttype",
        "data"
      ],
      "properties" => %{
        "specversion" => %{"const" => "1.0"},
        "id" => %{"type" => "string"},
        "source" => %{"type" => "string", "pattern" => "^urn:ankusa:instance:"},
        "type" => %{
          "enum" => [
            "io.ankusa.source.created",
            "io.ankusa.source.updated",
            "io.ankusa.source.deleted",
            "io.ankusa.route.created",
            "io.ankusa.route.updated",
            "io.ankusa.route.deleted",
            "io.ankusa.tenant.deleted",
            "io.ankusa.tenant.suspended",
            "io.ankusa.tenant.resumed",
            "io.ankusa.tenant.quota_warning",
            "io.ankusa.tenant.quota_exceeded",
            "io.ankusa.tenant.hold_full",
            "io.ankusa.instance.restored"
          ]
        },
        "subject" => %{
          "type" => "string",
          "description" =>
            "The source id (`<tenant>.<name>`), the route id, or the tenant id of an " <>
              "`io.ankusa.tenant.*` event."
        },
        "time" => %{"type" => "string", "format" => "date-time"},
        "datacontenttype" => %{"const" => "application/json"},
        "data" => %{"type" => "object"},
        "revision" => %{
          "type" => "integer",
          "minimum" => 1,
          "description" =>
            "The subject's change counter, 1 at creation. Absent for a store that keeps none."
        },
        "actor" => %{
          "type" => "string",
          "description" => "The id of the principal that made the change (`system` for code)."
        },
        "instance" => %{"type" => "string", "description" => "The instance's name."},
        "sequence" => %{
          "type" => "string",
          "pattern" => "^[0-9]+$",
          "description" => "The instance's audit sequence number: events are ordered by it."
        },
        "replayid" => %{
          "type" => "string",
          "description" => "Present only on an event a replay job re-sent: the job's id."
        },
        "traceparent" => %{
          "type" => "string",
          "description" =>
            "CloudEvents distributed-tracing extension: the W3C `traceparent` of the span that " <>
              "emitted the event. Present only when tracing is enabled."
        },
        "tracestate" => %{
          "type" => "string",
          "description" => "The W3C `tracestate` that goes with `traceparent`, when it has one."
        }
      }
    }
end
