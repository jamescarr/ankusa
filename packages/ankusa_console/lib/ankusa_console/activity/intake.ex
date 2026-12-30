defmodule AnkusaConsole.Activity.Intake do
  @moduledoc """
  How a node's lifecycle events reach this console, for the Activity page's
  Events tab: each configured source and how it fares (`sources/2`), and for
  each node where it publishes and whether a source here listens there
  (`node/2`). Pure: the caller passes the config, what the sources reported
  (`AnkusaConsole.Events.sources/1`) and the snapshots.

  A node whose lifecycle sinks no source here listens to still reaches the
  console: its audit trail is read every 2 s. A Redis sink nobody subscribes
  to is worse than unheard: the node retries each failed publish, and every
  later lifecycle event of that node waits behind it, so it is a warning
  with the node's audit outbox backlog.
  """

  alias AnkusaConsole.{Config, Events}
  alias AnkusaConsole.Fleet.{Facts, Snapshot}

  @typedoc "A configured source as the page shows it."
  @type source :: %{
          source: Events.source(),
          address: String.t() | nil,
          status: Events.status(),
          since_ms: integer() | nil,
          events: non_neg_integer(),
          last_event_ms: integer() | nil
        }

  @typedoc "Where a node publishes, as the page shows it."
  @type publisher :: %{
          node_id: String.t(),
          known?: boolean(),
          sinks: [%{type: atom(), address: String.t() | nil, heard?: boolean()}],
          audit_only?: boolean(),
          warning: %{backlog: number() | nil} | nil
        }

  @doc """
  One entry per source of `config.events`, in that order: the address it
  listens on (the NATS subject, Kafka topic or Redis channel), its reported
  status (`:connecting` before it reported one), the events it received
  (accepted, duplicates and claims) and its last event's arrival.
  """
  @spec sources(Config.t(), [map()]) :: [source()]
  def sources(%Config{} = config, reported) when is_list(reported) do
    by_source = Map.new(reported, &{&1.source, &1})

    for source <- config.events do
      report = Map.get(by_source, source, %{})
      counters = Map.get(report, :counters, %{})

      %{
        source: source,
        address: address(config, source),
        status: Map.get(report, :status) || :connecting,
        since_ms: Map.get(report, :since_ms),
        events:
          Map.get(counters, :accepted, 0) + Map.get(counters, :duplicate, 0) +
            Map.get(counters, :claimed, 0),
        last_event_ms: Map.get(report, :last_event_ms)
      }
    end
  end

  defp address(%Config{nats: %{subject: subject}}, :nats), do: subject
  defp address(%Config{kafka: %{topic: topic}}, :kafka), do: topic
  defp address(%Config{redis: %{channel: channel}}, :redis), do: channel
  defp address(_config, _source), do: nil

  @doc "`node/2` for each snapshot."
  @spec nodes(Config.t(), [Snapshot.t()]) :: [publisher()]
  def nodes(%Config{} = config, snapshots), do: Enum.map(snapshots, &node(config, &1))

  @doc """
  Where a node publishes its lifecycle events, from its facts, and whether a
  source of this console listens there; `known?` is false while its config is
  not known.
  """
  @spec node(Config.t(), Snapshot.t()) :: publisher()
  def node(%Config{} = config, %Snapshot{facts: %Facts{} = facts} = snapshot) do
    sinks = for sink <- facts.lifecycle_sinks, do: Map.put(sink, :heard?, heard?(config, sink))
    unheard_redis? = Enum.any?(sinks, &(&1.type == :redis and not &1.heard?))

    %{
      node_id: snapshot.node_id,
      known?: true,
      sinks: sinks,
      audit_only?: not Enum.any?(sinks, & &1.heard?),
      warning:
        if(unheard_redis?, do: %{backlog: Map.get(snapshot.gauges || %{}, :audit_outbox_backlog)})
    }
  end

  def node(%Config{}, %Snapshot{} = snapshot),
    do: %{node_id: snapshot.node_id, known?: false, sinks: [], audit_only?: true, warning: nil}

  defp heard?(%Config{nats: %{subject: pattern}}, %{type: :nats, address: subject})
       when is_binary(subject),
       do: subject_match?(pattern, subject)

  defp heard?(%Config{kafka: %{topic: topic}}, %{type: :kafka, address: topic})
       when is_binary(topic),
       do: true

  defp heard?(%Config{redis: %{channel: channel}}, %{type: :redis, address: channel})
       when is_binary(channel),
       do: true

  defp heard?(_config, _sink), do: false

  @doc """
  Whether the NATS subject `pattern` (a subscription: `*` is one token, a
  last `>` one or more) matches `subject`.
  """
  @spec subject_match?(String.t(), String.t()) :: boolean()
  def subject_match?(pattern, subject),
    do: tokens(String.split(pattern, "."), String.split(subject, "."))

  defp tokens([">"], [_one | _rest]), do: true
  defp tokens(["*" | pattern], [_token | subject]), do: tokens(pattern, subject)
  defp tokens([token | pattern], [token | subject]), do: tokens(pattern, subject)
  defp tokens([], []), do: true
  defp tokens(_pattern, _subject), do: false
end
