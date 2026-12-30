defmodule AnkusaConsole.Activity.IntakeTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Activity.Intake
  alias AnkusaConsole.Config
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  defp config(events) do
    %Config{
      nodes: [],
      auth: :token,
      ip: {127, 0, 0, 1},
      port: 4005,
      url: URI.parse("http://localhost:4005"),
      secret_key_base: String.duplicate("k", 64),
      events: events,
      nats: if(:nats in events, do: %{subject: "console.>", servers: [], tls: false}),
      kafka: if(:kafka in events, do: %{topic: "console.lifecycle", brokers: [], tls: false}),
      redis: if(:redis in events, do: %{channel: "console.lifecycle", url: "redis://r:6379"})
    }
  end

  defp snapshot(id, sinks, gauges \\ %{}) do
    %Snapshot{
      node_id: id,
      since_ms: 0,
      facts: %Facts{lifecycle_sinks: sinks},
      gauges: gauges
    }
  end

  @nats %{type: :nats, address: "console.lifecycle"}
  @kafka %{type: :kafka, address: "console.lifecycle"}
  @redis %{type: :redis, address: "console.lifecycle"}

  test "each configured source, in order, with its address, status and events" do
    reported = [
      %{
        source: :kafka,
        status: {:disconnected, :no_broker},
        since_ms: 5,
        counters: %{received: 9, accepted: 2, duplicate: 3, claimed: 1, ignored: 3},
        last_event_ms: 7
      },
      %{source: :gone, status: :connected, since_ms: 1, counters: %{}, last_event_ms: nil}
    ]

    assert Intake.sources(config([:nats, :kafka]), reported) == [
             %{
               source: :nats,
               address: "console.>",
               status: :connecting,
               since_ms: nil,
               events: 0,
               last_event_ms: nil
             },
             %{
               source: :kafka,
               address: "console.lifecycle",
               status: {:disconnected, :no_broker},
               since_ms: 5,
               events: 6,
               last_event_ms: 7
             }
           ]

    assert Intake.sources(config([]), reported) == []
  end

  test "a node is heard where a source listens, else read from its audit trail" do
    all = config([:nats, :kafka, :redis])

    assert %{known?: true, audit_only?: false, warning: nil, sinks: sinks} =
             Intake.node(all, snapshot("a", [@nats, @kafka]))

    assert Enum.map(sinks, & &1.heard?) == [true, true]

    none = config([])
    assert %{audit_only?: true, warning: nil} = Intake.node(none, snapshot("a", [@nats, @kafka]))

    assert %{audit_only?: true, sinks: [], warning: nil} = Intake.node(all, snapshot("q", []))

    other = %{type: :other, address: "My.Sink"}
    assert %{audit_only?: true} = Intake.node(all, snapshot("o", [other]))

    assert %{node_id: "u", known?: false, audit_only?: true, warning: nil} =
             Intake.node(all, %Snapshot{node_id: "u", since_ms: 0})
  end

  test "a Redis channel nobody here subscribes to is a warning with the outbox backlog" do
    assert %{warning: %{backlog: 42}, audit_only?: true} =
             Intake.node(config([:nats]), snapshot("b", [@redis], %{audit_outbox_backlog: 42}))

    assert %{warning: %{backlog: nil}} = Intake.node(config([]), snapshot("b", [@redis]))

    other_channel = %{type: :redis, address: "elsewhere"}
    assert %{warning: %{}} = Intake.node(config([:redis]), snapshot("b", [other_channel]))
    assert %{warning: nil} = Intake.node(config([:redis]), snapshot("b", [@redis]))

    assert [%{node_id: "a", warning: nil}, %{node_id: "b", warning: %{}}] =
             Intake.nodes(config([:nats]), [snapshot("a", [@nats]), snapshot("b", [@redis])])
  end

  test "a NATS subscription's wildcards" do
    assert Intake.subject_match?("console.lifecycle", "console.lifecycle")
    assert Intake.subject_match?("console.*", "console.lifecycle")
    assert Intake.subject_match?("console.>", "console.lifecycle.a")
    assert Intake.subject_match?(">", "console")
    refute Intake.subject_match?("console.>", "console")
    refute Intake.subject_match?("console.*", "console.a.b")
    refute Intake.subject_match?("console.lifecycle", "console.other")
  end
end
