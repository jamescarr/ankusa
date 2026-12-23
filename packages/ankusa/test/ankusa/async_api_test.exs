defmodule Ankusa.AsyncApiTest do
  @moduledoc """
  The AsyncAPI document an instance builds from its sources: which channels it
  advertises, how sources share them, and that the result is a valid document.
  """

  use ExUnit.Case, async: true

  import Ankusa.TestHelpers

  alias Ankusa.Test.DescribedSink

  defp document_map(overrides) do
    config = test_config(overrides)
    put_config(config)

    document = Ankusa.AsyncApi.document(config.instance)
    assert AsyncApiSpex.validate(document) == :ok

    document |> AsyncApiSpex.encode!() |> JSON.decode!()
  end

  defp static(sources), do: {Ankusa.SourceStore.Static, sources: sources}

  defp source(opts), do: [sinks: [{DescribedSink, opts}]]

  test "two sources publishing to one address share one channel, one message each" do
    map =
      document_map(
        source_store:
          static(%{
            "stripe" => source(address: "ankusa.hooks", headers: true),
            "github" => source(address: "ankusa.hooks", headers: true)
          })
      )

    assert map["asyncapi"] == "3.0.0"

    assert [{server_id, %{"host" => "broker:9092", "protocol" => "kafka"}}] =
             Map.to_list(map["servers"])

    assert [{channel_id, channel}] = Map.to_list(map["channels"])
    assert channel["address"] == "ankusa.hooks"
    assert channel["servers"] == [%{"$ref" => "#/servers/#{server_id}"}]
    assert Map.keys(channel["messages"]) == ["github", "stripe"]
    assert channel["description"] == "Hooks from: github, stripe"

    # Ankusa publishes: one `send` operation, naming both messages.
    assert [{"send-" <> ^channel_id, operation}] = Map.to_list(map["operations"])
    assert operation["action"] == "send"
    assert operation["channel"] == %{"$ref" => "#/channels/#{channel_id}"}

    assert operation["messages"] == [
             %{"$ref" => "#/channels/#{channel_id}/messages/github"},
             %{"$ref" => "#/channels/#{channel_id}/messages/stripe"}
           ]

    message = channel["messages"]["stripe"]
    assert message["name"] == "stripe"
    assert message["contentType"] == "application/json"
    assert message["headers"] == %{"$ref" => "#/components/schemas/SinkMessageHeadersV1"}

    assert message["payload"] == %{
             "allOf" => [
               %{"$ref" => "#/components/schemas/SinkMessageV1"},
               %{
                 "type" => "object",
                 "properties" => %{
                   "source_id" => %{"const" => "stripe"},
                   "tenant_id" => %{"const" => "default"}
                 }
               }
             ]
           }

    assert %{"SinkMessageV1" => %{"required" => required}} = map["components"]["schemas"]
    assert "id" in required
    assert "verification" in required
  end

  test "the document names the instance's region in x-ankusa-region, and says nothing without one" do
    sources = static(%{"stripe" => source(address: "ankusa.hooks")})

    assert document_map(source_store: sources, dispatch: %{region: "eu-west-1"})[
             "x-ankusa-region"
           ] == "eu-west-1"

    refute Map.has_key?(document_map(source_store: sources), "x-ankusa-region")
  end

  test "SinkMessageV1 describes the origin fields" do
    map = document_map(source_store: static(%{"stripe" => source(address: "ankusa.hooks")}))

    assert %{"SinkMessageV1" => %{"properties" => properties}} = map["components"]["schemas"]
    assert properties["instance"]["type"] == ["string", "null"]
    assert properties["region"]["type"] == ["string", "null"]
  end

  test "event_type: SinkMessageV1 describes it as an optional string or null" do
    map = document_map(source_store: static(%{"stripe" => source(address: "ankusa.hooks")}))

    assert %{"SinkMessageV1" => %{"properties" => properties, "required" => required}} =
             map["components"]["schemas"]

    assert properties["event_type"]["type"] == ["string", "null"]
    refute "event_type" in required
  end

  test "filter: the channel description names a filtered sink's filter" do
    map =
      document_map(
        source_store:
          static(%{
            "stripe" => [
              event_type: :stripe,
              sinks: [
                {DescribedSink,
                 address: "ankusa.hooks",
                 filter: %{event_type: ["invoice.paid", "invoice.failed"]}}
              ]
            ],
            "plain" => source(address: "ankusa.plain")
          })
      )

    descriptions = map["channels"] |> Map.values() |> Map.new(&{&1["address"], &1["description"]})

    assert descriptions["ankusa.hooks"] ==
             "Hooks from: stripe. Filter: event_type in [invoice.paid, invoice.failed]"

    assert descriptions["ankusa.plain"] == "Hooks from: plain"
  end

  test "filter: sources sharing a channel name whose filter is whose" do
    map =
      document_map(
        source_store:
          static(%{
            "stripe" => [
              event_type: :stripe,
              sinks: [{DescribedSink, address: "ankusa.hooks", filter: %{event_type: "a"}}]
            ],
            "github" => source(address: "ankusa.hooks")
          })
      )

    assert [%{"description" => description}] = Map.values(map["channels"])
    assert description == "Hooks from: github, stripe. Filter (stripe): event_type = a"
  end

  test "different addresses, brokers, and bindings are different channels and servers" do
    map =
      document_map(
        source_store:
          static(%{
            "a" => source(address: "a.topic"),
            "b" => source(address: "b.topic"),
            "c" => source(address: "a.topic", host: "other:9092"),
            "d" =>
              source(address: "a.topic", channel_bindings: %{"kafka" => %{"topic" => "a.topic"}})
          })
      )

    assert map["channels"] |> Map.values() |> Enum.map(& &1["address"]) |> Enum.sort() ==
             ["a.topic", "a.topic", "a.topic", "b.topic"]

    assert map["servers"] |> Map.values() |> Enum.map(& &1["host"]) |> Enum.sort() ==
             ["broker:9092", "other:9092"]

    assert map["operations"] |> Map.keys() |> length() == 4
  end

  test "a source with no messaging sink is absent" do
    map =
      document_map(
        source_store:
          static(%{
            "quiet" => [sinks: [{Ankusa.Sink.Log, []}]],
            "relay" => [
              sinks: [{Ankusa.Sink.Http, url: "https://sink.invalid/hook", allow_unsigned: true}]
            ]
          })
      )

    refute Map.has_key?(map, "channels")
    refute Map.has_key?(map, "servers")
    refute Map.has_key?(map, "operations")
  end

  test "an SQS sink is an sqs server and a queue channel with the sqs binding" do
    queue_url = "https://sqs.us-east-1.amazonaws.com/1/hooks.fifo"

    map =
      document_map(
        source_store:
          static(%{
            "stripe" => [sinks: [{Ankusa.Sink.SQS, queue_url: queue_url, region: "us-east-1"}]]
          })
      )

    assert [{_server_id, %{"host" => "sqs.us-east-1.amazonaws.com", "protocol" => "sqs"}}] =
             Map.to_list(map["servers"])

    assert [{_channel_id, channel}] = Map.to_list(map["channels"])
    assert channel["address"] == "hooks.fifo"

    assert channel["bindings"] == %{
             "sqs" => %{
               "queue" => %{"name" => "hooks.fifo", "fifoQueue" => true},
               "bindingVersion" => "0.3.0"
             }
           }

    assert channel["messages"]["stripe"]["headers"] == %{
             "$ref" => "#/components/schemas/SinkMessageHeadersV1"
           }
  end

  test "a Google Pub/Sub sink is a googlepubsub server and a topic channel with the ordering key" do
    map =
      document_map(
        source_store:
          static(%{
            "stripe" => [
              sinks: [{Ankusa.Sink.GooglePubSub, project: "p", topic: "hooks", ordering_key: "k"}]
            ]
          })
      )

    assert [{_server_id, server}] = Map.to_list(map["servers"])

    assert Map.take(server, ["host", "protocol"]) == %{
             "host" => "pubsub.googleapis.com",
             "protocol" => "googlepubsub"
           }

    assert [{_channel_id, channel}] = Map.to_list(map["channels"])
    assert channel["address"] == "projects/p/topics/hooks"
    assert channel["bindings"] == %{"googlepubsub" => %{"bindingVersion" => "0.2.0"}}

    message = channel["messages"]["stripe"]

    assert message["bindings"] == %{
             "googlepubsub" => %{"orderingKey" => "k", "bindingVersion" => "0.2.0"}
           }

    assert message["headers"] == %{"$ref" => "#/components/schemas/SinkMessageHeadersV1"}
  end

  describe "SinkMessageHeadersV1" do
    alias Ankusa.{Envelope, Sink.Message}

    defp header_schema do
      map =
        document_map(
          source_store: static(%{"stripe" => source(address: "ankusa.hooks", headers: true)})
        )

      map["components"]["schemas"]["SinkMessageHeadersV1"]
    end

    defp hook(overrides) do
      struct(
        %Envelope{
          id: "01JABC",
          source_id: "stripe",
          tenant_id: nil,
          received_at: 1_737_500_000_000,
          method: "POST",
          path: "/hooks/stripe",
          headers: [],
          content_type: "application/json",
          body: "{}",
          size: 2
        },
        overrides
      )
    end

    test "ankusa_tenant_id is described but not required" do
      schema = header_schema()

      refute "ankusa_tenant_id" in schema["required"]
      assert schema["properties"]["ankusa_tenant_id"]["type"] == "string"
      assert schema["properties"]["ankusa_ordering_key"]["type"] == "string"
      assert schema["properties"]["ankusa_event_type"]["type"] == "string"
      refute "ankusa_event_type" in schema["required"]
    end

    test "every header set a described transport sends satisfies the required names" do
      schema = header_schema()

      for tenant_id <- [nil, "acme"],
          set <- [&Message.headers/2, &Message.attributes/2] do
        names = hook(%{tenant_id: tenant_id}) |> set.(%{}) |> Enum.map(&elem(&1, 0))

        assert schema["required"] -- names == [],
               "#{inspect(set)} with tenant #{inspect(tenant_id)} lacks #{inspect(schema["required"] -- names)}"

        assert names -- Map.keys(schema["properties"]) == []
      end
    end

    test "the tenantless attribute set leaves ankusa_tenant_id out, the header set sends it empty" do
      env = hook(%{})

      refute List.keymember?(Message.attributes(env, %{}), "ankusa_tenant_id", 0)
      assert {"ankusa_tenant_id", ""} in Message.headers(env, %{})
    end
  end

  test "an address a function computes per hook is a channel of its own, with no address" do
    map =
      document_map(
        source_store:
          static(%{
            "a" => source(address: nil),
            "b" => source(address: nil),
            "fixed" => source(address: "fixed.topic")
          })
      )

    channels = Map.values(map["channels"])
    {dynamic, fixed} = Enum.split_with(channels, &(not Map.has_key?(&1, "address")))

    assert length(dynamic) == 2

    assert Enum.map(dynamic, & &1["title"]) |> Enum.sort() == [
             "Dynamic address (a)",
             "Dynamic address (b)"
           ]

    assert Enum.all?(dynamic, &(&1["description"] =~ "computed per hook"))
    assert [%{"address" => "fixed.topic"}] = fixed
  end

  defmodule TemplatedSink do
    @moduledoc false
    @behaviour Ankusa.Sink

    @impl true
    def deliver(_env, _ctx, _opts), do: :ok

    # What `Sink.Kafka` does: the address is the topic when one string serves
    # every hook.
    @impl true
    def describe(_subject, opts) do
      %Ankusa.Sink.Description{
        protocol: "kafka",
        host: "broker:9092",
        address: Ankusa.Sink.Messaging.static(Keyword.fetch!(opts, :address)),
        ankusa_headers: true
      }
    end
  end

  test "template: a {{ var }} address is a dynamic channel, a static one keeps its address" do
    templated = Ankusa.Sink.Template.compile!("test", "events.{{ event_type ?? other }}")

    map =
      document_map(
        source_store:
          static(%{
            "a" => [sinks: [{TemplatedSink, address: templated}]],
            "fixed" => [sinks: [{TemplatedSink, address: "fixed.topic"}]]
          })
      )

    {dynamic, fixed} =
      map["channels"] |> Map.values() |> Enum.split_with(&(not Map.has_key?(&1, "address")))

    assert [%{"title" => "Dynamic address (a)", "description" => description}] = dynamic
    assert description =~ "computed per hook (by a configured function or a template)"
    assert [%{"address" => "fixed.topic"}] = fixed
  end

  test "the tenant is fixed in a message only when the route resolver takes it from the source" do
    sources = %{"a" => [tenant_id: "acme", sinks: [{DescribedSink, address: "t"}]]}

    path = document_map(source_store: static(sources))
    [%{"messages" => %{"a" => %{"payload" => path_payload}}}] = Map.values(path["channels"])

    assert get_in(path_payload, ["allOf", Access.at(1), "properties", "tenant_id"]) == %{
             "const" => "acme"
           }

    # `TenantPath` reads the tenant from the URL, so it varies per hook.
    url =
      document_map(
        source_store: static(sources),
        route_resolver: {Ankusa.RouteResolver.TenantPath, []}
      )

    [%{"messages" => %{"a" => %{"payload" => url_payload}}}] = Map.values(url["channels"])
    props = get_in(url_payload, ["allOf", Access.at(1), "properties"])
    assert props == %{"source_id" => %{"const" => "a"}}
  end

  test "ids that collide once sanitized stay distinct" do
    map =
      document_map(
        source_store:
          static(%{
            "acme.hooks" => source(address: "t"),
            "acme_hooks" => source(address: "t")
          })
      )

    [%{"messages" => messages}] = Map.values(map["channels"])
    assert Map.keys(messages) == ["acme_hooks", "acme_hooks_2"]
    assert Enum.sort(Enum.map(Map.values(messages), & &1["name"])) == ["acme.hooks", "acme_hooks"]
  end

  test "lifecycle sinks add a channel whose message names the CloudEvent" do
    map =
      document_map(
        source_store: static(%{"stripe" => source(address: "hooks")}),
        lifecycle: %{sinks: [{DescribedSink, address: "ankusa.lifecycle"}]}
      )

    channel = map["channels"] |> Map.values() |> Enum.find(&(&1["address"] == "ankusa.lifecycle"))

    assert channel["description"] ==
             "Ankusa lifecycle events (CloudEvents 1.0, structured), read from the audit trail: " <>
               "durable, in commit order, at least once, replayable"

    assert %{"ankusa_lifecycle" => message} = channel["messages"]
    assert message["name"] == "ankusa:lifecycle"

    assert message["x-ankusa-body"] == %{
             "contentType" => "application/cloudevents+json",
             "schema" => %{"$ref" => "#/components/schemas/LifecycleEventV1"}
           }

    props = get_in(message, ["payload", "allOf", Access.at(1), "properties"])
    assert props["content_type"] == %{"const" => "application/cloudevents+json"}
    # A lifecycle event's tenant varies per event.
    refute Map.has_key?(props, "tenant_id")

    assert %{"type" => %{"enum" => types}} =
             map["components"]["schemas"]["LifecycleEventV1"]["properties"]

    assert "io.ankusa.source.created" in types
  end

  test "the DLQ's overflow sink adds a channel whose message requires dead_letter" do
    map =
      document_map(
        source_store: static(%{"stripe" => source(address: "hooks")}),
        queue: %{dlq: %{overflow_sink: {DescribedSink, address: "ankusa.dead", secret: "s3cret"}}}
      )

    channel = map["channels"] |> Map.values() |> Enum.find(&(&1["address"] == "ankusa.dead"))

    assert channel["description"] ==
             "Dead letters the DLQ reaper evicted (queue.dlq.overflow_sink): the hook with " <>
               "dead_letter, at least once; dedupe on idempotency_key and dead_letter.sink"

    assert %{"ankusa_dead-letters" => message} = channel["messages"]
    assert message["name"] == "ankusa:dead-letters"
    assert message["title"] == "Dead letter"

    assert [%{"$ref" => "#/components/schemas/SinkMessageV1"}, narrowing] =
             message["payload"]["allOf"]

    # A dead letter carries its own hook's source and tenant.
    assert narrowing == %{"type" => "object", "required" => ["dead_letter"]}
    refute map |> JSON.encode!() |> String.contains?("s3cret")
  end

  test "lifecycle off adds nothing, and an instance with no sources is a valid empty document" do
    map = document_map([])

    assert map["asyncapi"] == "3.0.0"
    assert map["info"]["title"] == "Ankusa"
    refute Map.has_key?(map, "channels")
  end
end
