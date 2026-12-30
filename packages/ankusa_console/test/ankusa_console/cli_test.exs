defmodule AnkusaConsole.CLITest do
  @moduledoc """
  The lines the image's `check-config` and `version` commands print
  (`AnkusaConsole.CLI`), which its smoke test reads.
  """

  use ExUnit.Case, async: true

  alias AnkusaConsole.{CLI, Config}

  @secret String.duplicate("s", 64)

  defp config!(env) do
    assert {:ok, config} = Config.load(Map.put(env, "SECRET_KEY_BASE", @secret))
    config
  end

  test "check-config names the nodes, the sign-in mode and the event sources" do
    assert CLI.check_config_line(config!(%{"ANKUSA_CONSOLE_NODES" => "a=node-a,b=node-b"})) ==
             "config ok: 2 nodes, auth token, events none"

    assert CLI.check_config_line(
             config!(%{
               "ANKUSA_CONSOLE_NODES" => "node-a",
               "ANKUSA_CONSOLE_AUTH" => "none",
               "ANKUSA_CONSOLE_EVENTS" => "nats,kafka",
               "ANKUSA_CONSOLE_NATS_SERVERS" => "nats:4222",
               "ANKUSA_CONSOLE_NATS_SUBJECT" => "lifecycle",
               "ANKUSA_CONSOLE_KAFKA_BROKERS" => "kafka:9092",
               "ANKUSA_CONSOLE_KAFKA_TOPIC" => "lifecycle"
             })
           ) == "config ok: 1 node, auth none, events nats,kafka"
  end

  test "version is the package's" do
    assert CLI.version_line() == "ankusa_console " <> Mix.Project.config()[:version]
  end
end
