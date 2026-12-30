defmodule AnkusaConsole.ConfigTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Config

  @secret String.duplicate("s", 64)
  @minimal %{"ANKUSA_CONSOLE_NODES" => "node-a", "SECRET_KEY_BASE" => @secret}
  @syntax "[label=][scheme://]host[:port[:routes-port]]"

  defp load(overrides), do: Config.load(Map.merge(@minimal, overrides))

  defp error(overrides) do
    assert {:error, message} = load(overrides)
    message
  end

  test "reads 25 variables" do
    assert length(Config.variables()) == 25
    assert length(Enum.uniq(Config.variables())) == 25
  end

  test "the defaults, from the two required variables" do
    assert {:ok, config} = Config.load(@minimal)

    assert config.nodes == [
             %{label: "node-a-4002", scheme: "http", host: "node-a", port: 4002, routes_port: nil}
           ]

    assert config.service_token == nil
    assert config.auth == :token
    assert config.allow_insecure == false
    assert config.ip == {127, 0, 0, 1}
    assert config.port == 4005
    assert config.url == %URI{scheme: "http", host: "localhost", port: 4005}
    assert config.secret_key_base == @secret
    assert config.session_ttl_s == 43_200
    assert config.cacertfile == nil
    assert config.events == []
    assert {config.nats, config.kafka, config.redis} == {nil, nil, nil}
  end

  test "a variable it does not read changes nothing" do
    assert Config.load(Map.put(@minimal, "PORT", "nope")) == Config.load(@minimal)
  end

  test "a blank value is unset, and values other than secrets are trimmed" do
    assert {:ok, config} =
             load(%{
               "ANKUSA_CONSOLE_PORT" => "  ",
               "ANKUSA_CONSOLE_AUTH" => " none ",
               "ANKUSA_CONSOLE_SERVICE_TOKEN" => " tok "
             })

    assert config.port == 4005
    assert config.auth == :none
    assert config.service_token == " tok "
  end

  describe "ANKUSA_CONSOLE_NODES" do
    test "every form of an entry" do
      assert {:ok, config} =
               load(%{
                 "ANKUSA_CONSOLE_NODES" =>
                   " a=127.0.0.1:4102:4103 , https://edge.example.com, b=http://node-b:4012,,"
               })

      assert config.nodes == [
               %{label: "a", scheme: "http", host: "127.0.0.1", port: 4102, routes_port: 4103},
               %{
                 label: "edge.example.com-4002",
                 scheme: "https",
                 host: "edge.example.com",
                 port: 4002,
                 routes_port: nil
               },
               %{label: "b", scheme: "http", host: "node-b", port: 4012, routes_port: nil}
             ]
    end

    test "is required" do
      message =
        "ANKUSA_CONSOLE_NODES is required: a comma-separated list of " <> @syntax

      assert Config.load(%{}) == {:error, message}
      assert error(%{"ANKUSA_CONSOLE_NODES" => " "}) == message
      assert error(%{"ANKUSA_CONSOLE_NODES" => " , ,"}) == message
    end

    test "an entry that is not one" do
      for entry <- [
            "a b",
            "ftp://host",
            "host:0",
            "host:65536",
            "host:4002:x",
            "host:1:2:3",
            "bad label=host",
            String.duplicate("l", 33) <> "=host",
            "=host",
            "host:"
          ] do
        assert error(%{"ANKUSA_CONSOLE_NODES" => "ok, " <> entry}) ==
                 "ANKUSA_CONSOLE_NODES: #{inspect(entry)} is not #{@syntax}"
      end
    end

    test "a label used twice, given or by default" do
      assert error(%{"ANKUSA_CONSOLE_NODES" => "a=h1,b=h2,a=h3"}) ==
               ~s(ANKUSA_CONSOLE_NODES: label "a" is used twice)

      assert error(%{"ANKUSA_CONSOLE_NODES" => "h1,h1:4002"}) ==
               ~s(ANKUSA_CONSOLE_NODES: label "h1-4002" is used twice)
    end
  end

  describe "ANKUSA_CONSOLE_AUTH and ANKUSA_CONSOLE_ALLOW_INSECURE" do
    test "must be token or none" do
      assert error(%{"ANKUSA_CONSOLE_AUTH" => "oidc"}) ==
               ~s(ANKUSA_CONSOLE_AUTH must be token or none, got "oidc")
    end

    test "none is refused on an address other than loopback" do
      message =
        "ANKUSA_CONSOLE_AUTH=none needs a loopback ANKUSA_CONSOLE_IP, or ANKUSA_CONSOLE_ALLOW_INSECURE=true"

      for ip <- ["0.0.0.0", "10.0.0.5", "::"] do
        assert error(%{"ANKUSA_CONSOLE_AUTH" => "none", "ANKUSA_CONSOLE_IP" => ip}) == message
      end
    end

    test "none is accepted on loopback, or with the override" do
      for ip <- ["127.0.0.1", "127.8.0.1", "::1", "::ffff:127.0.0.1"] do
        assert {:ok, %{auth: :none}} =
                 load(%{"ANKUSA_CONSOLE_AUTH" => "none", "ANKUSA_CONSOLE_IP" => ip})
      end

      assert {:ok, %{auth: :none, allow_insecure: true}} =
               load(%{
                 "ANKUSA_CONSOLE_AUTH" => "none",
                 "ANKUSA_CONSOLE_IP" => "0.0.0.0",
                 "ANKUSA_CONSOLE_ALLOW_INSECURE" => "true"
               })

      assert {:ok, %{auth: :token}} = load(%{"ANKUSA_CONSOLE_IP" => "0.0.0.0"})
    end

    test "the override must be true or false" do
      assert error(%{"ANKUSA_CONSOLE_ALLOW_INSECURE" => "yes"}) ==
               ~s(ANKUSA_CONSOLE_ALLOW_INSECURE must be true or false, got "yes")
    end
  end

  describe "the listener" do
    test "ANKUSA_CONSOLE_IP must be an address" do
      assert {:ok, %{ip: {0, 0, 0, 0, 0, 0, 0, 1}}} = load(%{"ANKUSA_CONSOLE_IP" => "::1"})

      assert error(%{"ANKUSA_CONSOLE_IP" => "localhost"}) ==
               ~s(ANKUSA_CONSOLE_IP: "localhost" is not an IP address)
    end

    test "ANKUSA_CONSOLE_PORT must be a port" do
      assert {:ok, %{port: 8080, url: %URI{port: 8080}}} =
               load(%{"ANKUSA_CONSOLE_PORT" => "8080"})

      for value <- ["0", "65536", "80a", "-1", "4005.0"] do
        assert error(%{"ANKUSA_CONSOLE_PORT" => value}) ==
                 "ANKUSA_CONSOLE_PORT must be a port, got #{inspect(value)}"
      end
    end

    test "ANKUSA_CONSOLE_URL must be an http(s) URL" do
      assert {:ok, %{url: url}} = load(%{"ANKUSA_CONSOLE_URL" => "https://console.example.com/"})
      assert url == %URI{scheme: "https", host: "console.example.com", port: 443}

      for value <- [
            "console.example.com",
            "ftp://console.example.com",
            "https://",
            "https://console.example.com/admin",
            "https://user:pw@console.example.com",
            "https://console.example.com?x=1",
            "https://console.example.com:99999"
          ] do
        assert error(%{"ANKUSA_CONSOLE_URL" => value}) ==
                 "ANKUSA_CONSOLE_URL: #{inspect(value)} is not an http(s) URL"
      end
    end

    test "SECRET_KEY_BASE is required, at least 64 bytes" do
      message = "SECRET_KEY_BASE is required (at least 64 bytes)"
      assert Config.load(%{"ANKUSA_CONSOLE_NODES" => "a"}) == {:error, message}
      assert error(%{"SECRET_KEY_BASE" => String.duplicate("s", 63)}) == message
    end

    test "ANKUSA_CONSOLE_SESSION_TTL_S is a number of seconds" do
      assert {:ok, %{session_ttl_s: 60}} = load(%{"ANKUSA_CONSOLE_SESSION_TTL_S" => "60"})

      for value <- ["0", "1h", "-5"] do
        assert error(%{"ANKUSA_CONSOLE_SESSION_TTL_S" => value}) ==
                 "ANKUSA_CONSOLE_SESSION_TTL_S must be a number of seconds above 0, got #{inspect(value)}"
      end
    end

    test "ANKUSA_CONSOLE_CACERTFILE must be readable" do
      readable = __ENV__.file
      assert {:ok, %{cacertfile: ^readable}} = load(%{"ANKUSA_CONSOLE_CACERTFILE" => readable})

      missing = Path.join(System.tmp_dir!(), "ankusa-console-no-such-ca.pem")

      assert error(%{"ANKUSA_CONSOLE_CACERTFILE" => missing}) ==
               "ANKUSA_CONSOLE_CACERTFILE: #{missing} cannot be read"
    end
  end

  describe "ANKUSA_CONSOLE_EVENTS" do
    @nats %{
      "ANKUSA_CONSOLE_NATS_SERVERS" => "nats-1:4222, nats-2:4222",
      "ANKUSA_CONSOLE_NATS_SUBJECT" => "console.lifecycle"
    }
    @kafka %{
      "ANKUSA_CONSOLE_KAFKA_BROKERS" => "redpanda:9092",
      "ANKUSA_CONSOLE_KAFKA_TOPIC" => "console.lifecycle"
    }
    @redis %{
      "ANKUSA_CONSOLE_REDIS_URL" => "redis://:pw@redis:6379",
      "ANKUSA_CONSOLE_REDIS_CHANNEL" => "console.lifecycle"
    }

    test "every source, configured" do
      env =
        @nats
        |> Map.merge(@kafka)
        |> Map.merge(@redis)
        |> Map.merge(%{
          "ANKUSA_CONSOLE_EVENTS" => "redis, nats,kafka,nats",
          "ANKUSA_CONSOLE_NATS_USERNAME" => "console",
          "ANKUSA_CONSOLE_NATS_PASSWORD" => "nats-pw",
          "ANKUSA_CONSOLE_NATS_TLS" => "true",
          "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM" => "scram_sha_512",
          "ANKUSA_CONSOLE_KAFKA_SASL_USERNAME" => "console",
          "ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD" => "kafka-pw"
        })

      assert {:ok, config} = load(env)
      assert config.events == [:redis, :nats, :kafka]

      assert config.nats == %{
               servers: [%{host: "nats-1", port: 4222}, %{host: "nats-2", port: 4222}],
               subject: "console.lifecycle",
               username: "console",
               password: "nats-pw",
               token: nil,
               tls: true
             }

      assert config.kafka == %{
               brokers: [{"redpanda", 9092}],
               topic: "console.lifecycle",
               tls: false,
               sasl: {:scram_sha_512, "console", "kafka-pw"}
             }

      assert config.redis == %{url: "redis://:pw@redis:6379", channel: "console.lifecycle"}
    end

    test "a source not listed is not read" do
      assert {:ok, %{nats: nil}} = load(%{"ANKUSA_CONSOLE_NATS_SERVERS" => "not a server"})
    end

    test "an unknown source" do
      assert error(%{"ANKUSA_CONSOLE_EVENTS" => "nats,rabbitmq"}) ==
               ~s[ANKUSA_CONSOLE_EVENTS: unknown source "rabbitmq" (nats, kafka, redis)]
    end

    test "nats needs its servers and subject, each host:port" do
      assert error(%{"ANKUSA_CONSOLE_EVENTS" => "nats"}) ==
               "ANKUSA_CONSOLE_EVENTS lists nats: ANKUSA_CONSOLE_NATS_SERVERS and ANKUSA_CONSOLE_NATS_SUBJECT are required"

      assert error(
               Map.merge(@nats, %{
                 "ANKUSA_CONSOLE_EVENTS" => "nats",
                 "ANKUSA_CONSOLE_NATS_SERVERS" => "nats-1"
               })
             ) == ~s(ANKUSA_CONSOLE_NATS_SERVERS: "nats-1" is not host:port)

      assert error(
               Map.merge(@nats, %{
                 "ANKUSA_CONSOLE_EVENTS" => "nats",
                 "ANKUSA_CONSOLE_NATS_TLS" => "1"
               })
             ) == ~s(ANKUSA_CONSOLE_NATS_TLS must be true or false, got "1")
    end

    test "kafka needs its brokers and topic, and SASL whole" do
      assert error(%{"ANKUSA_CONSOLE_EVENTS" => "kafka"}) ==
               "ANKUSA_CONSOLE_EVENTS lists kafka: ANKUSA_CONSOLE_KAFKA_BROKERS and ANKUSA_CONSOLE_KAFKA_TOPIC are required"

      kafka = Map.put(@kafka, "ANKUSA_CONSOLE_EVENTS", "kafka")

      assert error(Map.put(kafka, "ANKUSA_CONSOLE_KAFKA_BROKERS", ",")) ==
               ~s(ANKUSA_CONSOLE_KAFKA_BROKERS: "," is not host:port)

      assert error(Map.put(kafka, "ANKUSA_CONSOLE_KAFKA_TLS", "on")) ==
               ~s(ANKUSA_CONSOLE_KAFKA_TLS must be true or false, got "on")

      assert error(Map.put(kafka, "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM", "gssapi")) ==
               ~s(ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM must be plain, scram_sha_256 or scram_sha_512, got "gssapi")

      assert error(Map.put(kafka, "ANKUSA_CONSOLE_KAFKA_SASL_USERNAME", "console")) ==
               "ANKUSA_CONSOLE_KAFKA_SASL_MECHANISM, ANKUSA_CONSOLE_KAFKA_SASL_USERNAME and ANKUSA_CONSOLE_KAFKA_SASL_PASSWORD are set together or not at all"
    end

    test "redis needs its URL and channel, and never echoes the URL" do
      assert error(%{"ANKUSA_CONSOLE_EVENTS" => "redis"}) ==
               "ANKUSA_CONSOLE_EVENTS lists redis: ANKUSA_CONSOLE_REDIS_URL and ANKUSA_CONSOLE_REDIS_CHANNEL are required"

      assert error(
               Map.merge(@redis, %{
                 "ANKUSA_CONSOLE_EVENTS" => "redis",
                 "ANKUSA_CONSOLE_REDIS_URL" => "http://:secret-pw@redis:6379"
               })
             ) == "ANKUSA_CONSOLE_REDIS_URL is not a redis:// or rediss:// URL"
    end
  end

  test "inspect shows no token, password or secret" do
    assert {:ok, config} =
             load(%{
               "ANKUSA_CONSOLE_SERVICE_TOKEN" => "service-token-value",
               "ANKUSA_CONSOLE_EVENTS" => "redis",
               "ANKUSA_CONSOLE_REDIS_URL" => "redis://:redis-pw@redis:6379",
               "ANKUSA_CONSOLE_REDIS_CHANNEL" => "c"
             })

    text = inspect(config)
    assert text =~ "node-a"

    for secret <- ["service-token-value", @secret, "redis-pw"] do
      refute text =~ secret
    end
  end

  test "the endpoint's settings" do
    assert {:ok, config} =
             load(%{
               "ANKUSA_CONSOLE_IP" => "0.0.0.0",
               "ANKUSA_CONSOLE_PORT" => "4010",
               "ANKUSA_CONSOLE_URL" => "https://console.example.com"
             })

    assert Config.endpoint(config) == [
             http: [ip: {0, 0, 0, 0}, port: 4010],
             url: [scheme: "https", host: "console.example.com", port: 443],
             secret_key_base: @secret,
             check_origin: ["https://console.example.com"]
           ]

    assert {:ok, config} = Config.load(@minimal)
    assert Config.endpoint(config)[:check_origin] == ["http://localhost:4005"]
  end
end
