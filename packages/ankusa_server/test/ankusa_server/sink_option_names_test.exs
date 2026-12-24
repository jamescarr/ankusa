defmodule AnkusaServer.SinkOptionNamesTest do
  use ExUnit.Case, async: true

  alias AnkusaGatewayServer.ConfigError
  alias AnkusaServer.SinkOptionNames

  test "migrate/1 renames the sinks of every source, lifecycle, the overflow sink and intake.kafka" do
    doc = %{
      "config_version" => 2,
      "sources" => %{
        "demo" => %{
          "verify" => %{"type" => "none"},
          "sinks" => [
            %{"type" => "log"},
            %{
              "type" => "kafka",
              "topic" => "t",
              "max_record_bytes" => 1000,
              "ssl" => true,
              "idle_timeout_ms" => 5
            }
          ]
        }
      },
      "lifecycle" => %{
        "sinks" => [%{"type" => "nats", "subject" => "s", "publish_timeout_ms" => 9}]
      },
      "queue" => %{
        "dlq" => %{"overflow_sink" => %{"type" => "redis", "publish_timeout_ms" => 8}}
      },
      "intake" => %{"type" => "kafka", "kafka" => %{"brokers" => ["b:1"], "ssl" => false}}
    }

    assert SinkOptionNames.migrate(doc) == %{
             "config_version" => 2,
             "sources" => %{
               "demo" => %{
                 "verify" => %{"type" => "none"},
                 "sinks" => [
                   %{"type" => "log"},
                   %{
                     "type" => "kafka",
                     "topic" => "t",
                     "max_message_bytes" => 1000,
                     "tls" => true,
                     "idle_timeout_ms" => 5
                   }
                 ]
               }
             },
             "lifecycle" => %{
               "sinks" => [%{"type" => "nats", "subject" => "s", "timeout_ms" => 9}]
             },
             "queue" => %{"dlq" => %{"overflow_sink" => %{"type" => "redis", "timeout_ms" => 8}}},
             "intake" => %{"type" => "kafka", "kafka" => %{"brokers" => ["b:1"], "tls" => false}}
           }
  end

  test "both the old and the new name on one sink is refused, naming the sink" do
    doc = %{
      "sources" => %{
        "demo" => %{
          "sinks" => [%{"type" => "nats", "publish_timeout_ms" => 1, "timeout_ms" => 2}]
        }
      }
    }

    error = assert_raise ConfigError, fn -> SinkOptionNames.migrate(doc) end

    assert error.message ==
             "sources.demo.sinks[0]: publish_timeout_ms was renamed timeout_ms; set only timeout_ms"
  end

  test "a value of an unexpected shape passes through for the loader to report" do
    for doc <- [
          %{"sources" => 7},
          %{"sources" => %{"demo" => %{"sinks" => "nope"}}},
          %{"sources" => %{"demo" => %{"sinks" => [%{"publish_timeout_ms" => 1}]}}},
          %{"sources" => %{"demo" => %{"sinks" => [%{"type" => "http", "ssl" => 1}]}}},
          %{"lifecycle" => nil, "queue" => %{"dlq" => %{"overflow_sink" => nil}}},
          %{"intake" => %{"kafka" => nil}}
        ] do
      assert SinkOptionNames.migrate(doc) == doc
    end
  end
end
