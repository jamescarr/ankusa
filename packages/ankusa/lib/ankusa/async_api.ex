defmodule Ankusa.AsyncApi do
  @moduledoc """
  The AsyncAPI 3.0 document for a running instance: every messaging channel it
  publishes to, built from what is configured right now.

  Served by the admin API at `GET /asyncapi.json` (`application/asyncapi+json`).
  A consumer fetches it to learn which topic, routing key, subject, or channel
  carries which source, and what the message looks like.

  ## What it is built from

  Each source in `Ankusa.SourceStore` contributes one entry per sink that
  implements `c:Ankusa.Sink.describe/2`: the Kafka, RabbitMQ, NATS, Redis, SQS,
  and Google Pub/Sub
  sinks. `Ankusa.Sink.Log` has no channel to advertise, and `Ankusa.Sink.Http`
  describes a destination that carries the provider's raw body (`payload:
  :body`), not the envelope this document describes: both are left out. When
  lifecycle events are on (`Ankusa.Lifecycle`), their
  sinks contribute entries too, carrying `LifecycleEventV1`. So does the DLQ's
  overflow sink (`queue.dlq.overflow_sink`, ADR 0009 §3): its message is
  `SinkMessageV1` with `dead_letter` required, under the source id
  `ankusa:dead-letters` (each dead letter's own `source_id` is its hook's).

  Entries become document parts like so:

    * a **server** per distinct broker (`protocol`, `host`, `pathname`);
    * a **channel** per distinct address on a server. Two sources publishing to
      one Kafka topic share one channel and have one message each, told apart by
      the record key. A sink whose address a configured function computes per
      hook has no address to advertise: it gets a channel of its own with a `null`
      address, and a description saying so;
    * a **message** per source in its channel, whose payload is `SinkMessageV1`
      narrowed to that source (and its tenant, when the route resolver fixes it);
    * an **operation** per channel, `send`: Ankusa is the publisher.

  The document describes the envelope, not the hook: the provider's own body is
  opaque bytes inside `body_base64`.

  ## Headers by transport

  Beside the JSON body every transport carries the same identity in its own
  metadata, so a consumer can dedupe or route without decoding the body. A
  message whose sink carries the `ankusa_*` set (`Ankusa.Sink.Description`'s
  `ankusa_headers`) references `SinkMessageHeadersV1`; the others have no
  `headers` object.

  | Transport | Metadata | `ankusa_tenant_id` without a tenant |
  | --- | --- | --- |
  | Kafka, NATS | record / message headers, `Ankusa.Sink.Message.headers/2` (NATS adds `Nats-Msg-Id`) | `""` |
  | SQS, Google Pub/Sub | message attributes, `Ankusa.Sink.Message.attributes/2` | absent (both refuse an empty value) |
  | RabbitMQ | AMQP `message_id` and the `ankusa_idempotency_key`, `ankusa_dedupe_key`, `ankusa_replay_id`, `ankusa_ordering_key`, `ankusa_event_type` headers; not described by the schema | not sent |
  | Redis pub/sub | none: the body is all there is | not sent |
  | HTTP | `x-ankusa-*` request headers (`Ankusa.Sink.Http`); not in this document, the body is the provider's | `x-ankusa-tenant` absent |

  `SinkMessageHeadersV1` requires only the names every described transport
  sends (`ankusa_id`, `ankusa_source_id`, `ankusa_message_version`,
  `ankusa_idempotency_key`, `content_type`); `ankusa_tenant_id` is optional, so a
  consumer reads `tenant_id` from the body when the header is missing or empty.

  An instance that sets `region` (YAML `node.region`) says so in the document's
  `x-ankusa-region` extension; each message's `region` and `instance` fields say
  the same per message.

  Nothing in the document is secret. Descriptions carry no userinfo and no
  credentials (`Ankusa.Sink.Description`).
  """

  alias Ankusa.AsyncApi.{LifecycleEvent, SinkMessage, SinkMessageHeaders}
  alias Ankusa.{Lifecycle, Sink, SourceStore}
  alias AsyncApiSpex.{Channel, Document, Info, Message, Operation, Reference, Server}

  # The name the overflow sink is described under: it has no source.
  @overflow_source_id "ankusa:dead-letters"

  @doc "Build the document for `instance` from its current configuration."
  @spec document(atom()) :: Document.t()
  def document(instance) do
    entries =
      (hook_entries(instance) ++ lifecycle_entries(instance) ++ overflow_entries(instance))
      |> Enum.with_index()
      |> Enum.map(fn {entry, index} -> Map.put(entry, :index, index) end)

    server_ids = unique_ids(entries |> Enum.map(&server_key/1) |> Enum.uniq(), &server_base/1)

    channels =
      entries
      |> Enum.group_by(&channel_key/1)
      |> then(fn groups ->
        ids = unique_ids(Map.keys(groups), &channel_base(&1, server_ids))

        for {key, group} <- groups,
            do: build_channel(Map.fetch!(ids, key), key, group, server_ids)
      end)

    %Document{
      id: "urn:ankusa:instance:#{instance}",
      default_content_type: "application/json",
      extensions: region_extension(Ankusa.config(instance).dispatch.region),
      info: %Info{
        title: "Ankusa",
        version: to_string(Application.spec(:ankusa, :vsn)),
        description:
          "Messaging channels instance #{instance} publishes to. Every message is an " <>
            "Ankusa.Sink.Message v1 envelope; hook bodies are the provider's bytes (base64 " <>
            "inline or claim-checked) and are not described here."
      },
      servers: servers(entries, server_ids),
      channels: Map.new(channels, fn {id, channel, _operation} -> {id, channel} end),
      operations:
        Map.new(channels, fn {id, _channel, operation} -> {"send-" <> id, operation} end)
    }
  end

  # The instance's region, when it declares one, as the document-level
  # `x-ankusa-region` extension: a consumer learns where the channels live.
  defp region_extension(region) when is_binary(region), do: %{"x-ankusa-region" => region}
  defp region_extension(nil), do: %{}

  # ── entries ───────────────────────────────────────────────────────────────

  # One entry per described sink of every source, in source-id order.
  defp hook_entries(instance) do
    resolver = Ankusa.config(instance).route_resolver

    instance
    |> SourceStore.list()
    |> Enum.sort()
    |> Enum.flat_map(fn source_id ->
      case SourceStore.fetch(instance, source_id) do
        {:ok, source} ->
          describe_all(
            source.sinks,
            source.filters,
            source_id,
            tenant_for(resolver, source),
            :hook
          )

        # A miss, or a store that cannot answer right now: nothing to describe.
        _error_or_unavailable ->
          []
      end
    end)
  end

  defp lifecycle_entries(instance) do
    case Lifecycle.source(instance) do
      {:ok, source} -> describe_all(source.sinks, nil, source.id, nil, :lifecycle)
      :error -> []
    end
  end

  defp overflow_entries(instance) do
    case Ankusa.config(instance).queue.dlq.overflow_sink do
      nil -> []
      sink -> describe_all([sink], nil, @overflow_source_id, nil, :overflow)
    end
  end

  # The path resolver takes the tenant from the source, so every hook of the
  # source carries it. Any other resolver reads the tenant from the URL, per hook.
  defp tenant_for({Ankusa.RouteResolver.Path, _opts}, source), do: source.tenant_id
  defp tenant_for(_resolver, _source), do: nil

  defp describe_all(sinks, filters, source_id, tenant_id, kind) do
    subject = %{source_id: source_id, tenant_id: tenant_id}
    filters = filters || List.duplicate(nil, length(sinks))

    for {{mod, opts}, filter} <- Enum.zip(sinks, filters),
        description = Sink.describe(mod, subject, opts),
        description != nil and description.payload == :message do
      %{
        source_id: source_id,
        tenant_id: tenant_id,
        kind: kind,
        d: description,
        filter: filter
      }
    end
  end

  # ── servers ───────────────────────────────────────────────────────────────

  defp server_key(%{d: d}), do: {d.protocol, d.host, d.pathname}

  defp server_base({protocol, host, pathname}) do
    [protocol, host, pathname] |> Enum.reject(&is_nil/1) |> Enum.join("-") |> sanitize()
  end

  defp servers(entries, server_ids) do
    entries
    |> Enum.map(&server_key/1)
    |> Enum.uniq()
    |> Map.new(fn {protocol, host, pathname} = key ->
      {Map.fetch!(server_ids, key), %Server{host: host, protocol: protocol, pathname: pathname}}
    end)
  end

  # ── channels ──────────────────────────────────────────────────────────────

  # Entries share a channel when they publish to the same address on the same
  # broker with the same protocol bindings. An address no one knows ahead of time
  # cannot be shared with anything.
  defp channel_key(%{d: %{address: nil}, index: index} = entry),
    do: {:dynamic, server_key(entry), entry.source_id, index}

  defp channel_key(%{d: d} = entry),
    do: {:shared, server_key(entry), d.address, d.channel_bindings}

  defp channel_base({:shared, server_key, address, _bindings}, server_ids),
    do: sanitize("#{Map.fetch!(server_ids, server_key)}-#{address}")

  defp channel_base({:dynamic, server_key, source_id, _index}, server_ids),
    do: sanitize("#{Map.fetch!(server_ids, server_key)}-#{source_id}-dynamic")

  defp build_channel(id, key, entries, server_ids) do
    entries = Enum.sort_by(entries, & &1.index)
    keys = unique_ids(Enum.map(entries, & &1.index), &message_base(entries, &1))

    messages =
      Map.new(entries, fn entry -> {Map.fetch!(keys, entry.index), message(entry)} end)

    {server_key, address, bindings} = channel_parts(key, entries)

    channel = %Channel{
      address: address,
      title: address || "Dynamic address (#{hd(entries).source_id})",
      description: description(entries),
      servers: [%Reference{ref: "#/servers/#{Map.fetch!(server_ids, server_key)}"}],
      messages: messages,
      bindings: nilify(bindings)
    }

    operation = %Operation{
      action: :send,
      channel: %Reference{ref: "#/channels/#{id}"},
      summary: "Ankusa publishes to this channel",
      messages:
        for(
          message_key <- messages |> Map.keys() |> Enum.sort(),
          do: message_ref(id, message_key)
        )
    }

    {id, channel, operation}
  end

  defp channel_parts({:shared, server_key, address, bindings}, _entries),
    do: {server_key, address, bindings}

  defp channel_parts({:dynamic, server_key, _source_id, _index}, [entry]),
    do: {server_key, nil, entry.d.channel_bindings}

  defp message_ref(channel_id, message_key),
    do: %Reference{ref: "#/channels/#{channel_id}/messages/#{message_key}"}

  defp description(entries) do
    hooks = Enum.filter(entries, &(&1.kind == :hook))

    [
      if(hooks != [], do: "Hooks from: " <> source_list(hooks)),
      if(Enum.any?(entries, &(&1.kind == :lifecycle)),
        do:
          "Ankusa lifecycle events (CloudEvents 1.0, structured), read from the audit trail: " <>
            "durable, in commit order, at least once, replayable"
      ),
      if(Enum.any?(entries, &(&1.kind == :overflow)),
        do:
          "Dead letters the DLQ reaper evicted (queue.dlq.overflow_sink): the hook with " <>
            "dead_letter, at least once; dedupe on idempotency_key and dead_letter.sink"
      ),
      if(Enum.any?(entries, &(&1.d.address == nil)),
        do:
          "The address is computed per hook (by a configured function or a template) and " <>
            "cannot be advertised."
      ),
      filter_text(hooks)
    ]
    |> Enum.reject(&is_nil/1)
    |> Enum.join(". ")
  end

  # The sink entries of this channel that select hooks by content (`Ankusa.Filter`).
  # One entry: `Filter: …`; several (a channel shared by sources) name their source.
  defp filter_text(entries) do
    case Enum.filter(entries, & &1.filter) do
      [] ->
        nil

      filtered ->
        shared? = length(entries) > 1

        Enum.map_join(filtered, ". ", fn entry ->
          prefix = if shared?, do: "Filter (#{entry.source_id}): ", else: "Filter: "
          prefix <> Ankusa.Filter.describe(entry.filter)
        end)
    end
  end

  defp source_list(entries),
    do: entries |> Enum.map(& &1.source_id) |> Enum.uniq() |> Enum.join(", ")

  # ── messages ──────────────────────────────────────────────────────────────

  defp message_base(entries, index) do
    entries |> Enum.find(&(&1.index == index)) |> Map.fetch!(:source_id) |> sanitize()
  end

  defp message(%{kind: kind, d: d} = entry) do
    %Message{
      name: entry.source_id,
      title: title(entry),
      content_type: "application/json",
      payload: %{"allOf" => [SinkMessage, narrowing(entry)]},
      headers: if(d.ankusa_headers, do: SinkMessageHeaders),
      bindings: nilify(d.message_bindings),
      extensions: if(kind == :lifecycle, do: lifecycle_extension(), else: %{})
    }
  end

  defp title(%{kind: :hook, source_id: source_id}), do: "Hook from source #{source_id}"
  defp title(%{kind: :lifecycle}), do: "Ankusa lifecycle event"
  defp title(%{kind: :overflow}), do: "Dead letter"

  # A dead letter carries its hook's source and tenant, and always `dead_letter`.
  defp narrowing(%{kind: :overflow}),
    do: %{"type" => "object", "required" => ["dead_letter"]}

  # What is fixed about this source's messages, beyond the envelope's shape.
  defp narrowing(%{source_id: source_id, tenant_id: tenant_id, kind: kind}) do
    properties =
      %{"source_id" => %{"const" => source_id}}
      |> put_if(is_binary(tenant_id), "tenant_id", %{"const" => tenant_id})
      |> put_if(kind == :lifecycle, "content_type", %{"const" => "application/cloudevents+json"})

    %{"type" => "object", "properties" => properties}
  end

  defp put_if(map, true, key, value), do: Map.put(map, key, value)
  defp put_if(map, false, _key, _value), do: map

  # The body of a lifecycle message is a CloudEvent inside `body_base64`; the
  # payload schema can only say "base64 string", so the decoded shape is named here.
  defp lifecycle_extension do
    %{
      "x-ankusa-body" => %{
        "contentType" => "application/cloudevents+json",
        "schema" => LifecycleEvent
      }
    }
  end

  # ── ids ───────────────────────────────────────────────────────────────────

  # Component, channel, and message ids are restricted to `[A-Za-z0-9_-]`; every
  # other character becomes `_`.
  defp sanitize(string), do: String.replace(string, ~r/[^A-Za-z0-9_-]/, "_")

  # An id per key: its base, or the base with `_2`, `_3`, … when sanitizing made
  # two keys collide. Keys are taken in base order (then by key) so the same
  # configuration always yields the same ids.
  defp unique_ids(keys, base_fun) do
    keys
    |> Enum.sort_by(&{base_fun.(&1), inspect(&1)})
    |> Enum.reduce({%{}, MapSet.new()}, fn key, {ids, used} ->
      id = first_free(base_fun.(key), used)
      {Map.put(ids, key, id), MapSet.put(used, id)}
    end)
    |> elem(0)
  end

  defp first_free(base, used), do: first_free(base, base, 2, used)

  defp first_free(candidate, base, n, used) do
    if MapSet.member?(used, candidate),
      do: first_free("#{base}_#{n}", base, n + 1, used),
      else: candidate
  end

  defp nilify(map) when map == %{}, do: nil
  defp nilify(map), do: map
end
