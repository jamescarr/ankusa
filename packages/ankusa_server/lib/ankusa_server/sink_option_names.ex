defmodule AnkusaServer.SinkOptionNames do
  @moduledoc """
  `config_version: 3` gave the sinks one vocabulary for the options they share:
  `timeout_ms` (the delivery deadline), `max_message_bytes` (the size ceiling)
  and `tls`. This module renames the old spellings in a YAML document, or in one
  source spec read from a store or an API call, so files and stored specs
  written before keep loading:

  | Sink type | Was | Is |
  |---|---|---|
  | `kafka` | `max_record_bytes`, `ssl` | `max_message_bytes`, `tls` |
  | `nats`, `redis` | `publish_timeout_ms` | `timeout_ms` |
  | `intake.kafka` | `ssl` | `tls` |

  Each function is a pure map to map walk. A value that does not have the
  expected shape (a section that is not a map, a `sinks` that is not a list, a
  sink with no string `type`, a type with no renames) is returned as it is, so
  the loader's own walk reports it with its usual message. A sink that sets both
  the old and the new name is an error: there is no telling which one was meant.
  """

  alias AnkusaGatewayServer.{ConfigError, Schema}

  @renames %{
    "kafka" => %{"max_record_bytes" => "max_message_bytes", "ssl" => "tls"},
    "nats" => %{"publish_timeout_ms" => "timeout_ms"},
    "redis" => %{"publish_timeout_ms" => "timeout_ms"}
  }

  @doc """
  A document of `config_version: 2` as one of version 3: the sinks of every
  source, of `lifecycle` and of the DLQ's overflow sink, and `intake.kafka`.
  """
  @spec migrate(map()) :: map()
  def migrate(doc) when is_map(doc) do
    doc
    |> update("sources", fn
      sources when is_map(sources) ->
        Map.new(sources, fn {id, spec} -> {id, source(spec, ["sources", id])} end)

      other ->
        other
    end)
    |> update("lifecycle", &sinks_of(&1, ["lifecycle"]))
    |> update("queue", fn
      %{"dlq" => %{"overflow_sink" => sink} = dlq} = queue ->
        path = ["queue", "dlq", "overflow_sink"]
        %{queue | "dlq" => %{dlq | "overflow_sink" => sink(sink, path)}}

      other ->
        other
    end)
    |> update("intake", fn
      %{"kafka" => %{} = kafka} = intake ->
        %{intake | "kafka" => rename(kafka, %{"ssl" => "tls"}, ["intake", "kafka"])}

      other ->
        other
    end)
  end

  def migrate(doc), do: doc

  @doc "One source spec, as written in YAML or submitted to the API: its `sinks` renamed."
  @spec source(term(), [term()]) :: term()
  def source(spec, path), do: sinks_of(spec, path)

  @doc "One sink map, renamed by its `type`."
  @spec sink(term(), [term()]) :: term()
  def sink(%{"type" => type} = sink, path) when is_binary(type) do
    case @renames do
      %{^type => renames} -> rename(sink, renames, path)
      _no_renames -> sink
    end
  end

  def sink(other, _path), do: other

  defp sinks_of(%{"sinks" => sinks} = holder, path) when is_list(sinks) do
    sinks =
      sinks
      |> Enum.with_index()
      |> Enum.map(fn {sink, index} -> sink(sink, path ++ ["sinks", index]) end)

    %{holder | "sinks" => sinks}
  end

  defp sinks_of(other, _path), do: other

  defp rename(map, renames, path) do
    Enum.reduce(renames, map, fn {old, new}, acc ->
      case acc do
        %{^old => _value, ^new => _other} ->
          raise ConfigError,
            message: "#{Schema.render_path(path)}: #{old} was renamed #{new}; set only #{new}"

        %{^old => value} ->
          acc |> Map.delete(old) |> Map.put(new, value)

        _absent ->
          acc
      end
    end)
  end

  defp update(map, key, fun) do
    case map do
      %{^key => value} -> %{map | key => fun.(value)}
      _absent -> map
    end
  end
end
